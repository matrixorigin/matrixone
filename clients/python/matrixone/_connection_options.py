# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Explicit connection security and timeout options shared by SDK clients."""

import json
import math
import ssl
import weakref

import pymysql
from pymysql.constants import CLIENT


def positive_timeout(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError('%s must be positive and finite' % name)
    return value


def redact_error(error, password):
    message = str(error)
    if not password:
        return message
    # DBAPI errors format their args with repr(), and SQLAlchemy embeds that
    # representation in its own message. Match escaped forms before the raw
    # password so replacing a raw substring cannot break the escaped match.
    quoted = repr(password)
    # Remove only the enclosing quote's escape, preserving escaped backslashes
    # and printable Unicode. The surrounding error can choose either quote.
    escaped = quoted[1:-1].replace('\\' + quoted[0], quoted[0])
    representations = {
        password,
        repr(password)[1:-1],
        ascii(password)[1:-1],
        escaped,
        escaped.replace("'", "\\'"),
        escaped.replace('"', '\\"'),
        json.dumps(password)[1:-1],
        json.dumps(password, ensure_ascii=False)[1:-1],
    }
    for value in sorted(representations, key=len, reverse=True):
        message = message.replace(value, '***')
    return message


def tls_options(params):
    mode = params.get('ssl_mode', 'preferred')
    if mode not in ('disabled', 'preferred', 'required'):
        raise ValueError('ssl_mode must be disabled, preferred or required')
    if mode == 'disabled':
        return {'ssl_disabled': True}
    if mode == 'required' or params.get('ssl_ca'):
        context = ssl.create_default_context(cafile=params.get('ssl_ca'))
        # Explicit context preserves hostname checking when system roots are
        # used; some driver versions disable it when no ca path is supplied.
        if params.get('ssl_cert'):
            context.load_cert_chain(params['ssl_cert'], params.get('ssl_key'))
        return {'ssl': context}
    if params.get('ssl_cert') or params.get('ssl_key'):
        raise ValueError('A client certificate requires ssl_ca or ssl_mode=required')
    return {}


class TLSRequiredConnection(pymysql.connections.Connection):
    """Fail before authentication when a peer cannot negotiate required TLS.

    Older supported PyMySQL versions otherwise silently fall back to plaintext.
    Certificate and hostname verification are handled by the SSLContext.
    """

    def _request_authentication(self):
        if not self.server_capabilities & CLIENT.SSL:
            raise pymysql.err.OperationalError(2026, 'TLS is required but the server does not advertise TLS')
        return super()._request_authentication()


def connect_required_tls(dialect, record, args, params):
    return TLSRequiredConnection(*args, **params)


# Execution option marking execute() checkouts that must run statements in
# server autocommit (standalone DDL, MERGE/PICK).
STATEMENT_AUTOCOMMIT = 'matrixone_statement_autocommit'

# Engines whose Sessions should emit a server BEGIN. The listener is on the
# Session class, not the Engine, so engine.connect() / create_table stay in
# statement autocommit.
_SDK_SESSION_POOLS = weakref.WeakSet()
_SESSION_BEGIN_INSTALLED = False

# MySQL SERVER_STATUS_IN_TRANS; PyMySQL and aiomysql expose this after BEGIN.
_SERVER_STATUS_IN_TRANS = 0x0001


def _sdk_pool(engine):
    return getattr(engine, 'sync_engine', engine).pool


def _driver_connection(connection):
    """Unwrap SQLAlchemy / asyncio / pool adapters to the DBAPI connection.

    SQLAlchemy 1.4's ``_ConnectionFairy`` exposes a non-live ``in_transaction``
    flag (always false here) and is not the sqlite3/PyMySQL object. Always
    descend through ``dbapi_connection`` / pool wrappers before inspecting
    transaction state.
    """
    current = connection
    seen = set()
    for _ in range(8):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        descended = False
        for name in ('dbapi_connection', 'driver_connection'):
            nxt = getattr(current, name, None)
            if nxt is not None and nxt is not current:
                current = nxt
                descended = True
                break
        if descended:
            continue
        module = getattr(type(current), '__module__', '') or ''
        if module.startswith('sqlalchemy'):
            for name in ('sync_connection', 'connection', '_connection'):
                nxt = getattr(current, name, None)
                if nxt is not None and nxt is not current:
                    current = nxt
                    descended = True
                    break
        if not descended:
            return current
    return current


def connection_has_server_transaction(connection):
    """True when the checkout already owns an active server transaction.

    SQLAlchemy's connection.in_transaction() is the logical transaction that
    has just begun when after_begin fires, so it cannot be used here. A sticky
    connection.info flag would also be wrong: after session.commit() the same
    checkout must be allowed to BEGIN again.
    """
    dbapi = _driver_connection(connection)
    if dbapi is None:
        return False
    in_txn = getattr(dbapi, 'in_transaction', None)
    if callable(in_txn):
        try:
            if in_txn():
                return True
        except Exception:
            pass
    elif in_txn:
        return True
    status = getattr(dbapi, 'server_status', None)
    if status is None:
        status = getattr(dbapi, '_server_status', None)
    return isinstance(status, int) and bool(status & _SERVER_STATUS_IN_TRANS)


def _session_owns_checkout(transaction, connection, session=None):
    """False when the Session joined a transaction the caller already had.

    A caller-owned Connection may already carry a server transaction whose
    driver status is stale (PyMySQL/aiomysql do not refresh server_status from
    result-set EOF packets). BEGIN there would make MatrixOne commit the
    caller's work. SessionTransaction keeps (conn, trans, should_commit,
    autoclose) per bind in SQLAlchemy 1.4 and 2.0; autoclose is False exactly
    when the bind was a Connection. For such a bind the Session started the
    transaction itself (conn.begin()) only when should_commit is True on a
    root transaction: joining an active caller transaction yields
    should_commit=False (1.4, and 2.0's default join mode) or a savepoint.
    2.0's join_transaction_mode="control_fully" also reports should_commit
    on a joined transaction, so that mode needs a fresh server status.
    """
    for entry in getattr(transaction, '_connections', {}).values():
        if isinstance(entry, tuple) and len(entry) >= 4 and entry[0] is connection:
            if entry[3]:
                return True
            if not entry[2]:
                return False
            if not getattr(entry[1], '_is_root', True):
                return False
            mode = getattr(session, 'join_transaction_mode', None)
            if mode != 'control_fully':
                return True
            driver = _driver_connection(connection)
            if connection.dialect.name in ('mysql', 'matrixone') and connection.dialect.driver in ('pymysql', 'aiomysql'):
                # COM_PING returns current transaction flags without changing
                # the server transaction. Never reconnect a borrowed checkout.
                adapter = connection.connection.dbapi_connection
                if hasattr(adapter, 'run_async'):
                    adapter.run_async(lambda raw: raw.ping(False))
                else:
                    driver.ping(False)
                return not connection_has_server_transaction(connection)
            return hasattr(driver, 'in_transaction') and not connection_has_server_transaction(connection)
    return True


def _begin_server_transaction(connection, sdk_pool, transaction=None, session=None):
    if getattr(connection, 'engine', None) is None or connection.engine.pool is not sdk_pool:
        return
    if transaction is not None and not _session_owns_checkout(transaction, connection, session):
        return
    if connection_has_server_transaction(connection):
        return
    connection.exec_driver_sql('BEGIN')


def _session_class_after_begin(_session, transaction, connection):
    if getattr(transaction, 'nested', False):
        return
    pool = getattr(getattr(connection, 'engine', None), 'pool', None)
    if pool not in _SDK_SESSION_POOLS:
        return
    # SDK-owned sessions enforce their own transaction contract in their listener.
    isolation = connection.get_execution_options().get('isolation_level')
    if isinstance(isolation, str) and isolation.upper() == 'AUTOCOMMIT':
        return
    _begin_server_transaction(connection, pool, transaction, _session)


def _track_pool_replacement(engine):
    """Register the replacement pool after engine.dispose().

    dispose() recreates the pool; Sessions on that engine (and its
    execution_options() views, which share the pool) must keep their server
    BEGIN instead of silently falling back to per-statement autocommit.
    """
    from sqlalchemy import event

    if getattr(engine, '_matrixone_pool_tracking', False):
        return

    def on_disposed(disposed):
        _SDK_SESSION_POOLS.add(disposed.pool)

    event.listen(engine, 'engine_disposed', on_disposed)
    engine._matrixone_pool_tracking = True


def install_engine_session_transactions(engine):
    """Send BEGIN for Sessions bound to this engine, including sessionmaker.

    The hook is Session-class scoped and filtered by pool, so it covers
    ``sessionmaker(bind=client.get_sqlalchemy_engine())`` and
    ``client.session()`` without restoring an engine-wide begin hook.
    Standalone ``engine.connect()`` and ``create_table`` are unchanged.
    """
    from sqlalchemy import event
    from sqlalchemy.orm import Session

    global _SESSION_BEGIN_INSTALLED
    _SDK_SESSION_POOLS.add(_sdk_pool(engine))
    _track_pool_replacement(getattr(engine, 'sync_engine', engine))
    if not _SESSION_BEGIN_INSTALLED:
        event.listen(Session, 'after_begin', _session_class_after_begin)
        _SESSION_BEGIN_INSTALLED = True


def start_server_transactions(session, engine):
    """Make every transaction of one SDK-owned session a real server transaction.

    With physical DBAPI autocommit on, SQLAlchemy's logical begin sends nothing
    to the server, so session writes would commit one by one and a later
    rollback could not undo them. ``install_engine_session_transactions`` covers
    every Session bound to the SDK engine, including ``sessionmaker``. This
    per-session helper remains for ``Client.session()`` / ``AsyncClient.session()``
    and for tests that hook one Session: each time that session starts a
    (non-nested) transaction on a connection of the SDK ``engine`` (or an
    ``execution_options()`` view of it), including again after a manual
    ``commit()``, ``BEGIN`` is sent first unless the connection already owns a
    server transaction. Other binds routed through the session are left alone.
    Engines are never hooked, so standalone checkouts (``engine.connect()``,
    SDK DDL such as ``create_table``) keep server statement autocommit.
    """
    from sqlalchemy import event

    target = getattr(session, 'sync_session', session)
    sdk_engine = getattr(engine, 'sync_engine', engine)

    def after_begin(_session, transaction, connection):
        if getattr(transaction, 'nested', False):
            return
        # Read the pool now: engine.dispose() replaces it.
        _begin_server_transaction(connection, sdk_engine.pool, transaction, _session)

    event.listen(target, 'after_begin', after_begin)


def connection_uses_mysql_autocommit(connection):
    """True when the checkout can answer SELECT @@autocommit (MySQL/MatrixOne)."""
    seen = [connection]
    sync = getattr(connection, 'sync_connection', None)
    if sync is not None:
        seen.append(sync)
    engine = getattr(connection, 'engine', None)
    if engine is not None:
        seen.append(engine)
    for obj in seen:
        name = getattr(getattr(obj, 'dialect', None), 'name', None)
        if isinstance(name, str) and (name.startswith('mysql') or name == 'matrixone'):
            return True
    return False


def commit_checkout(connection):
    """Commit a standalone checkout; return any awaitable for the async path."""
    commit = getattr(connection, 'commit', None)
    if not callable(commit):
        return None
    return commit()
