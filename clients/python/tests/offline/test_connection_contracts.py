# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

import asyncio
import ssl
from unittest.mock import AsyncMock, MagicMock, Mock

from inspect import signature
from sqlalchemy.orm import Session as OrmSession
import pytest

from matrixone import Client
from matrixone.async_client import AsyncClient
from matrixone._connection_options import TLSRequiredConnection, tls_options
from matrixone.exceptions import ConnectionError


def test_failed_probe_disposes_engine_and_clears_state(monkeypatch):
    client = Client(logger=Mock())
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value.exec_driver_sql.side_effect = RuntimeError('unreachable')
    monkeypatch.setattr(client, '_create_engine', lambda: engine)
    with pytest.raises(ConnectionError, match='unreachable'):
        client.connect(database='test', on_connect=[])
    assert not client.connected()
    engine.dispose.assert_called_once()
    assert not any(call.kwargs.get('success') is True for call in client.logger.log_connection.call_args_list)


def test_success_requires_authenticated_query(monkeypatch):
    client = Client(logger=Mock(), connection_timeout=17)
    engine = MagicMock()
    monkeypatch.setattr(client, '_create_engine', lambda: engine)
    monkeypatch.setattr(client, '_detect_backend_version', lambda: None)
    client.connect(database='test', on_connect=[])
    engine.connect.return_value.__enter__.return_value.exec_driver_sql.assert_called_once_with('SELECT 1')
    assert client._connection_params['connect_timeout'] == 17
    assert client.connected()
    client.disconnect()


@pytest.mark.parametrize('mode', ['disabled', 'preferred', 'required'])
def test_security_policy_context(mode):
    options = tls_options({'ssl_mode': mode})
    if mode == 'required':
        context = options['ssl']
        assert context.verify_mode == ssl.CERT_REQUIRED
        assert context.check_hostname
    elif mode == 'disabled':
        assert options == {'ssl_disabled': True}
    else:
        assert options == {}


def test_required_tls_refused_before_authentication():
    import pymysql

    connection = TLSRequiredConnection.__new__(TLSRequiredConnection)
    connection.server_capabilities = 0
    with pytest.raises(pymysql.err.OperationalError, match='does not advertise TLS'):
        connection._request_authentication()


def test_connection_error_redacts_password_and_suppresses_traceback_chain(monkeypatch):
    client = Client(logger=Mock())
    secret = 'synthetic-password-marker'
    monkeypatch.setattr(client, '_create_engine', Mock(side_effect=RuntimeError('1049 ' + secret)))
    with pytest.raises(ConnectionError) as result:
        client.connect(database='test', password=secret, on_connect=[])
    assert secret not in str(result.value)
    assert result.value.__suppress_context__
    assert secret not in str(client.logger.log_error.call_args)
    assert '-p ' in str(result.value)


@pytest.mark.parametrize('value', [0, -1, True, float('nan'), float('inf')])
def test_invalid_timeouts_rejected_without_engine(value, monkeypatch):
    client = Client(logger=Mock(), query_timeout=value)
    factory = Mock()
    monkeypatch.setattr(client, '_create_engine', factory)
    with pytest.raises(ValueError):
        client.connect(database='test', on_connect=[])
    factory.assert_not_called()


@pytest.mark.asyncio
async def test_async_deadline_cancels_the_operation():
    client = AsyncClient(logger=Mock(), query_timeout=0.02)
    finished = asyncio.Event()

    async def stalled(*args):
        try:
            await asyncio.Event().wait()
        finally:
            finished.set()

    client._execute = stalled
    with pytest.raises(asyncio.TimeoutError):
        await client.execute('SELECT 1')
    assert finished.is_set()


@pytest.mark.asyncio
async def test_async_explicit_cancellation_propagates():
    client = AsyncClient(logger=Mock(), query_timeout=10)
    started = asyncio.Event()

    async def stalled(*args):
        started.set()
        await asyncio.Event().wait()

    client._execute = stalled
    task = asyncio.create_task(client.execute('SELECT 1'))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_async_failed_probe_clears_engine(monkeypatch):
    client = AsyncClient(logger=Mock(), connection_timeout=0.02)
    engine = MagicMock()
    engine.dispose = AsyncMock()

    class Context:
        async def __aenter__(self):
            await asyncio.Event().wait()

        async def __aexit__(self, *args):
            pass

    engine.begin.return_value = Context()
    monkeypatch.setattr(client, '_create_async_engine', lambda: engine)
    with pytest.raises(ConnectionError):
        await client.connect(database='test', on_connect=[])
    assert not client.connected()
    engine.dispose.assert_awaited_once()


def test_constructor_forwards_auto_commit_to_auto_connect(monkeypatch):
    connect = Mock()
    monkeypatch.setattr(Client, 'connect', connect)

    Client(
        host='localhost',
        port=6001,
        user='test',
        password='synthetic',
        database='test',
        auto_commit=False,
        logger=Mock(),
    )

    assert connect.call_args.kwargs['auto_commit'] is False


@pytest.mark.parametrize('constructor_autocommit', [False, True])
def test_sync_connect_inherits_autocommit_and_honors_reconnect_overrides(monkeypatch, constructor_autocommit):
    import matrixone.client as module
    from sqlalchemy.engine import Engine

    client = Client(auto_commit=constructor_autocommit, logger=Mock())
    factory = Mock(wraps=module.create_engine)
    monkeypatch.setattr(module, 'create_engine', factory)
    monkeypatch.setattr(Engine, 'connect', MagicMock())
    monkeypatch.setattr(client, '_detect_backend_version', lambda: None)
    try:
        for options, expected in [
            ({}, constructor_autocommit),
            ({'auto_commit': False}, False),
            ({'auto_commit': True}, True),
            ({}, constructor_autocommit),
            ({'auto_commit': None}, constructor_autocommit),
        ]:
            client.connect(database='test', on_connect=[], **options)
            assert factory.call_args.kwargs['connect_args']['autocommit'] is expected
    finally:
        client.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize('constructor_autocommit', [False, True])
async def test_async_connect_inherits_autocommit_and_honors_reconnect_overrides(monkeypatch, constructor_autocommit):
    import matrixone.async_client as module
    from sqlalchemy.ext.asyncio import AsyncEngine

    client = AsyncClient(auto_commit=constructor_autocommit, logger=Mock())
    factory = Mock(wraps=module.create_async_engine)
    monkeypatch.setattr(module, 'create_async_engine', factory)
    monkeypatch.setattr(AsyncEngine, 'begin', MagicMock())
    try:
        for options, expected in [
            ({}, constructor_autocommit),
            ({'auto_commit': False}, False),
            ({'auto_commit': True}, True),
            ({}, constructor_autocommit),
            ({'auto_commit': None}, constructor_autocommit),
        ]:
            await client.connect(database='test', on_connect=[], **options)
            assert factory.call_args.kwargs['connect_args']['autocommit'] is expected
    finally:
        await client.disconnect()


@pytest.mark.parametrize('autocommit', [False, True])
def test_driver_receives_sync_timeout_charset_and_autocommit(monkeypatch, autocommit):
    import matrixone.client as module

    client = Client(logger=Mock(), connection_timeout=12, query_timeout=7)
    client._connection_params = {
        'host': 'localhost',
        'port': 6001,
        'user': 'test',
        'password': 'synthetic',
        'database': 'test',
        'autocommit': autocommit,
        'connect_timeout': 12,
        'charset': 'utf8mb4',
        'ssl_mode': 'disabled',
    }
    import sqlalchemy as sa

    engine = sa.create_engine('mysql+pymysql://unused@localhost/db')
    factory = Mock(return_value=engine)
    monkeypatch.setattr(module, 'create_engine', factory)
    client._create_engine()
    assert factory.call_args.kwargs['connect_args'] == {
        'autocommit': autocommit,
        'connect_timeout': 12,
        'read_timeout': 7,
        'write_timeout': 7,
        'local_infile': False,
        'client_flag': 128,
        'charset': 'utf8mb4',
        'ssl_disabled': True,
    }


@pytest.mark.parametrize('autocommit', [False, True])
def test_async_driver_receives_connect_timeout_and_autocommit(monkeypatch, autocommit):
    import matrixone.async_client as module

    client = AsyncClient(logger=Mock(), connection_timeout=13)
    client._connection_params = {
        'host': 'localhost',
        'port': 6001,
        'user': 'test',
        'password': 'synthetic',
        'database': 'test',
        'autocommit': autocommit,
        'connect_timeout': 13,
        'charset': 'utf8mb4',
    }
    factory = Mock(wraps=module.create_async_engine)
    monkeypatch.setattr(module, 'create_async_engine', factory)
    engine = client._create_async_engine()
    try:
        assert factory.call_args.kwargs['connect_args']['connect_timeout'] == 13
        assert factory.call_args.kwargs['connect_args']['autocommit'] is autocommit
    finally:
        import asyncio

        asyncio.run(engine.dispose())


def test_failed_disconnect_does_not_leave_connected_state():
    client = Client(logger=Mock())
    client._engine = Mock()
    client._engine.dispose.side_effect = RuntimeError('dispose failure')
    with pytest.raises(RuntimeError, match='dispose failure'):
        client.disconnect()
    assert not client.connected()


# ─── #30060 follow-up: successful probe is not initialization success ──────


def test_failed_manager_init_reports_no_success(monkeypatch):
    """#30060: the probe passing is not initialization success.

    _initialize_managers runs after the probe; when it fails the connect
    contract leaves no success record even though an authenticated query
    already succeeded.
    """
    client = Client(logger=Mock())
    engine = MagicMock()
    monkeypatch.setattr(client, '_create_engine', lambda: engine)
    monkeypatch.setattr(client, '_detect_backend_version', lambda: None)

    def fail():
        raise RuntimeError('manager init failed')

    monkeypatch.setattr(client, '_initialize_managers', fail)
    with pytest.raises(ConnectionError, match='manager init failed'):
        client.connect(database='test', on_connect=[])
    assert not client.connected()
    engine.dispose.assert_called_once()
    assert not any(call.kwargs.get('success') is True for call in client.logger.log_connection.call_args_list)
    assert any(call.kwargs.get('success') is False for call in client.logger.log_connection.call_args_list)


def test_unhandled_hook_wrapper_failure_reports_no_success(monkeypatch):
    """An unhandled initialization failure is fatal. This fault injection
    is not a claim that ordinary public callback errors propagate."""
    client = Client(logger=Mock())
    engine = MagicMock()
    monkeypatch.setattr(client, '_create_engine', lambda: engine)
    monkeypatch.setattr(client, '_detect_backend_version', lambda: None)
    monkeypatch.setattr(client, '_initialize_managers', lambda: None)
    monkeypatch.setattr(
        client,
        '_setup_connection_hook',
        Mock(side_effect=RuntimeError('hook failed')),
    )
    with pytest.raises(ConnectionError, match='hook failed'):
        client.connect(database='test', on_connect=[object()])
    assert not client.connected()
    engine.dispose.assert_called_once()
    assert not any(call.kwargs.get('success') is True for call in client.logger.log_connection.call_args_list)


@pytest.mark.asyncio
async def test_async_unhandled_hook_wrapper_failure_reports_no_success(monkeypatch):
    """Unhandled wrapper failures are fatal; real callback best-effort
    behavior is exercised separately without replacing the hook owner."""
    client = AsyncClient(logger=Mock())
    engine = MagicMock()
    engine.dispose = AsyncMock()

    async def begin_ctx():
        return MagicMock()

    class Context:
        async def __aenter__(self):
            conn = MagicMock()
            conn.execute = AsyncMock()
            return conn

        async def __aexit__(self, *args):
            return False

    engine.begin.return_value = Context()
    monkeypatch.setattr(client, '_create_async_engine', lambda: engine)

    from matrixone.connection_hooks import ConnectionAction

    def failing_hook(*args, **kwargs):
        raise RuntimeError('async hook failed')

    monkeypatch.setattr(client, '_setup_connection_hook', failing_hook)
    with pytest.raises(ConnectionError, match='async hook failed'):
        await client.connect(database='test', on_connect=[ConnectionAction.ENABLE_ALL])
    assert not client.connected()
    engine.dispose.assert_awaited_once()
    assert not any(call.kwargs.get('success') is True for call in client.logger.log_connection.call_args_list)
    assert any(call.kwargs.get('success') is False for call in client.logger.log_connection.call_args_list)


# ─── #30062 follow-up: create_table diagnostics must not carry the password ──


def _probe_model():
    from sqlalchemy import Column, Integer
    from sqlalchemy.orm import declarative_base

    base = declarative_base()

    class ProbeTable(base):
        __tablename__ = 'probe_table'
        id = Column(Integer, primary_key=True)

    return ProbeTable


def test_create_table_connection_diagnostics_redact_password(monkeypatch):
    """#30062: the create_table connection hint wraps driver text; any
    password echo must be redacted before the message is raised."""
    client = Client(logger=Mock())
    secret = 'synthetic-password-marker'
    client._engine = MagicMock()
    client._connection_params = {
        'host': '127.0.0.1',
        'port': 6001,
        'user': 'root',
        'password': secret,
        'database': 'probe',
    }

    class ExplodingEngine:
        def begin(self):
            raise RuntimeError('Access denied for root; echoed password: ' + secret)

    monkeypatch.setattr(client, 'get_sqlalchemy_engine', lambda: ExplodingEngine())
    with pytest.raises(ConnectionError) as result:
        client.create_table(_probe_model())
    assert secret not in str(result.value)
    assert '***' in str(result.value)
    assert 'Failed to connect to database' in str(result.value)
    assert result.value.__suppress_context__


def test_create_table_execution_diagnostics_redact_password(monkeypatch):
    """#30062: SQL-phase failures log and re-raise through QueryError;
    the echoed password must reach neither the log nor the raised text."""
    client = Client(logger=Mock())
    secret = 'synthetic-password-marker'
    client._engine = MagicMock()
    client._connection_params = {
        'host': '127.0.0.1',
        'port': 6001,
        'user': 'root',
        'password': secret,
        'database': 'probe',
    }

    from matrixone.exceptions import QueryError

    probe_conn = MagicMock()

    def explode(sql):
        raise RuntimeError('writer closed; echoed password: ' + secret)

    probe_conn.exec_driver_sql = explode

    class Context:
        def __enter__(self):
            return probe_conn

        def __exit__(self, *args):
            return False

    engine = MagicMock()
    engine.begin.return_value = Context()
    monkeypatch.setattr(client, 'get_sqlalchemy_engine', lambda: engine)
    with pytest.raises(QueryError) as result:
        client.create_table(_probe_model())
    assert secret not in str(result.value)
    assert '***' in str(result.value)
    logged = client.logger.log_error.call_args.args[0]
    assert secret not in str(logged)


# --- #32572 review: physical autocommit must not break logical transactions ---
#
# SQLite with ``isolation_level=None`` is a physical-autocommit DBAPI connection,
# like PyMySQL/aiomysql with ``autocommit=True``: SQLAlchemy's logical begin
# alone sends no server BEGIN, so a rollback cannot undo earlier writes.


def _autocommit_sqlite_engine(path):
    from sqlalchemy import create_engine as real_create_engine

    return real_create_engine('sqlite:///%s' % path, connect_args={'isolation_level': None})


def _connect_sync_autocommit_client(monkeypatch, tmp_path):
    import matrixone.client as client_module

    path = tmp_path / 'autocommit.db'
    monkeypatch.setattr(client_module, 'create_engine', lambda url, **kwargs: _autocommit_sqlite_engine(path))
    monkeypatch.setattr('matrixone._local_infile.configure_engine', lambda *args, **kwargs: None)
    monkeypatch.setattr('matrixone.sqlalchemy_ext.dialect.adapt_engine_dialect', lambda engine: None)
    client = Client(logger=Mock())
    monkeypatch.setattr(client, '_detect_backend_version', lambda: None)
    monkeypatch.setattr(client, '_initialize_managers', lambda: None)
    client.connect(database='test', on_connect=[])
    with client._engine.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    return client


def _count(engine):
    with engine.connect() as connection:
        return connection.exec_driver_sql('SELECT COUNT(*) FROM t').scalar()


def _record_statements(engine):
    from sqlalchemy import event

    seen = []
    target = getattr(engine, 'sync_engine', engine)
    event.listen(target, 'before_cursor_execute', lambda c, cur, statement, *a: seen.append(statement))
    return seen


def test_engine_has_no_connection_level_begin_hook(monkeypatch, tmp_path):
    """#32572 plan A: no engine-wide BEGIN listener; only client.session() begins."""
    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        assert len(client._engine.dispatch.begin) == 0
    finally:
        client.disconnect()


def test_implicit_checkout_keeps_statement_autocommit(monkeypatch, tmp_path):
    """#32572 P1: an implicit checkout must not be wrapped in a server transaction,
    so an auto_commit=True write is not rolled back when the checkout closes."""
    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        seen = _record_statements(client._engine)
        with client.get_sqlalchemy_engine().connect() as connection:
            connection.exec_driver_sql('INSERT INTO t VALUES (1)')
        with client.get_sqlalchemy_engine().begin() as connection:
            connection.exec_driver_sql('INSERT INTO t VALUES (2)')
        assert _count(client._engine) == 2
        assert not any(statement.strip().upper() == 'BEGIN' for statement in seen), seen
    finally:
        client.disconnect()


def test_create_table_sends_no_server_begin(monkeypatch, tmp_path):
    """#32572 P2: create_table() must not send BEGIN before CREATE TABLE."""
    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        seen = _record_statements(client._engine)
        client.create_table(_probe_model())
        assert any('CREATE TABLE' in statement.upper() for statement in seen), seen
        assert not any(statement.strip().upper() == 'BEGIN' for statement in seen), seen
    finally:
        client.disconnect()


def test_sync_session_write_after_manual_commit_rolls_back(monkeypatch, tmp_path):
    from sqlalchemy import text

    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        with pytest.raises(RuntimeError):
            with client.session() as session:
                session.execute(text('INSERT INTO t VALUES (1)'))
                session.commit()
                session.execute(text('INSERT INTO t VALUES (2)'))
                raise RuntimeError('abort')
        with client._engine.connect() as connection:
            rows = [row[0] for row in connection.exec_driver_sql('SELECT id FROM t ORDER BY id')]
        assert rows == [1]
    finally:
        client.disconnect()


def test_explicit_autocommit_isolation_keeps_statement_autocommit(monkeypatch, tmp_path):
    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        engine = client.get_sqlalchemy_engine().execution_options(isolation_level='AUTOCOMMIT')
        with engine.connect() as connection:
            connection.exec_driver_sql('INSERT INTO t VALUES (7)')
        assert _count(client._engine) == 1
    finally:
        client.disconnect()


@pytest.mark.asyncio
async def test_async_implicit_checkout_autocommits_and_session_rolls_back(monkeypatch, tmp_path):
    pytest.importorskip('aiosqlite')
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine as real_create_async_engine

    import matrixone.async_client as async_module

    path = tmp_path / 'async_autocommit.db'
    monkeypatch.setattr(
        async_module,
        'create_async_engine',
        lambda url, **kwargs: real_create_async_engine(
            'sqlite+aiosqlite:///%s' % path, connect_args={'isolation_level': None}
        ),
    )
    monkeypatch.setattr('matrixone._local_infile.configure_engine', lambda *args, **kwargs: None)
    monkeypatch.setattr('matrixone.sqlalchemy_ext.dialect.adapt_engine_dialect', lambda engine: None)
    client = AsyncClient(logger=Mock())
    monkeypatch.setattr(client, '_initialize_vector_managers', lambda: None)
    await client.connect(database='test', on_connect=[])
    try:
        async with client._engine.begin() as connection:
            await connection.exec_driver_sql('CREATE TABLE t (id INTEGER PRIMARY KEY)')
        assert len(client._engine.sync_engine.dispatch.begin) == 0
        seen = _record_statements(client._engine)
        # P1: implicit checkouts keep statement autocommit (no server BEGIN).
        async with client._engine.connect() as connection:
            await connection.exec_driver_sql('INSERT INTO t VALUES (1)')
        # P2: create_table() sends no BEGIN.
        await client.create_table(_probe_model())
        assert any('CREATE TABLE' in statement.upper() for statement in seen), seen
        assert not any(statement.strip().upper() == 'BEGIN' for statement in seen), seen
        async with client._engine.connect() as connection:
            await connection.exec_driver_sql('DELETE FROM t')
        with pytest.raises(RuntimeError):
            async with client.session() as session:
                await session.execute(text('INSERT INTO t VALUES (2)'))
                await session.commit()
                await session.execute(text('INSERT INTO t VALUES (3)'))
                raise RuntimeError('abort')
        async with client._engine.connect() as connection:
            rows = [row[0] for row in await connection.exec_driver_sql('SELECT id FROM t ORDER BY id')]
        assert rows == [2]
    finally:
        await client.disconnect()


def test_statement_autocommit_checkout_sends_no_server_begin(monkeypatch, tmp_path):
    from matrixone._connection_options import STATEMENT_AUTOCOMMIT

    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        engine = client.get_sqlalchemy_engine().execution_options(**{STATEMENT_AUTOCOMMIT: True})
        with engine.connect() as connection:
            # Standalone DDL / MERGE / PICK keep the physical autocommit mode.
            connection.exec_driver_sql('INSERT INTO t VALUES (5)')
        assert _count(client._engine) == 1
    finally:
        client.disconnect()


def test_sync_session_rolls_back_when_engine_isolation_is_autocommit(monkeypatch, tmp_path):
    """#32572: session() must BEGIN even when the engine isolation is AUTOCOMMIT."""
    from sqlalchemy import text

    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        client._engine.update_execution_options(isolation_level='AUTOCOMMIT')
        with pytest.raises(RuntimeError):
            with client.session() as session:
                session.execute(text('INSERT INTO t VALUES (1)'))
                raise RuntimeError('abort')
        assert _count(client._engine) == 0
    finally:
        client.disconnect()


@pytest.mark.asyncio
async def test_async_session_rolls_back_when_engine_isolation_is_autocommit(monkeypatch, tmp_path):
    """#32572 P1: same AUTOCOMMIT-isolation hole on AsyncClient.session()."""
    pytest.importorskip('aiosqlite')
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine as real_create_async_engine

    import matrixone.async_client as async_module

    path = tmp_path / 'async_isolation_autocommit.db'
    monkeypatch.setattr(
        async_module,
        'create_async_engine',
        lambda url, **kwargs: real_create_async_engine(
            'sqlite+aiosqlite:///%s' % path, connect_args={'isolation_level': None}
        ),
    )
    monkeypatch.setattr('matrixone._local_infile.configure_engine', lambda *args, **kwargs: None)
    monkeypatch.setattr('matrixone.sqlalchemy_ext.dialect.adapt_engine_dialect', lambda engine: None)
    client = AsyncClient(logger=Mock())
    monkeypatch.setattr(client, '_initialize_vector_managers', lambda: None)
    await client.connect(database='test', on_connect=[])
    try:
        async with client._engine.begin() as connection:
            await connection.exec_driver_sql('CREATE TABLE t (id INTEGER PRIMARY KEY)')
        client._engine.sync_engine.update_execution_options(isolation_level='AUTOCOMMIT')
        with pytest.raises(RuntimeError):
            async with client.session() as session:
                await session.execute(text('INSERT INTO t VALUES (1)'))
                raise RuntimeError('abort')
        async with client._engine.connect() as connection:
            assert (await connection.exec_driver_sql('SELECT COUNT(*) FROM t')).scalar() == 0
    finally:
        await client.disconnect()


def test_session_keeps_original_bind_and_isolation(monkeypatch, tmp_path):
    """session() must not switch isolation: MatrixOne rejects SERIALIZABLE (20105)
    and a SQLAlchemy isolation checkout can leak autocommit=False into the pool."""
    from sqlalchemy import text

    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        engine = client._engine
        engine.update_execution_options(isolation_level='AUTOCOMMIT')
        requested = []
        dialect = engine.dialect
        original = dialect.set_connection_execution_options

        def spy(connection, opts):
            requested.append(dict(opts))
            return original(connection, opts)

        dialect.set_connection_execution_options = spy
        try:
            with pytest.raises(RuntimeError):
                with client.session() as session:
                    bind = session.get_bind()
                    assert bind is engine
                    assert bind.get_execution_options().get('isolation_level') == 'AUTOCOMMIT'
                    session.execute(text('INSERT INTO t VALUES (1)'))
                    raise RuntimeError('abort')
        finally:
            dialect.set_connection_execution_options = original
        assert _count(engine) == 0
        assert engine.get_execution_options().get('isolation_level') == 'AUTOCOMMIT'
        assert all(opts.get('isolation_level') in (None, 'AUTOCOMMIT') for opts in requested)
    finally:
        client.disconnect()


def test_session_write_after_manual_commit_under_autocommit_isolation_rolls_back(monkeypatch, tmp_path):
    """client.session() sends BEGIN for every transaction it starts, so a write
    after a manual session.commit() rolls back even under AUTOCOMMIT isolation."""
    from sqlalchemy import text

    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        client._engine.update_execution_options(isolation_level='AUTOCOMMIT')
        with pytest.raises(RuntimeError):
            with client.session() as session:
                session.execute(text('INSERT INTO t VALUES (1)'))
                session.commit()
                session.execute(text('INSERT INTO t VALUES (2)'))
                raise RuntimeError('abort')
        with client._engine.connect() as connection:
            rows = [row[0] for row in connection.exec_driver_sql('SELECT id FROM t ORDER BY id')]
        assert rows == [1]
    finally:
        client.disconnect()


def test_session_begin_covers_sdk_engine_views_but_not_foreign_binds(tmp_path):
    """BEGIN follows the SDK engine (incl. execution_options() views) and skips other binds."""
    from sqlalchemy import create_engine, event, text
    from sqlalchemy.orm import Session

    from matrixone._connection_options import start_server_transactions

    sdk = create_engine('sqlite:///' + str(tmp_path / 'sdk.sqlite'), isolation_level=None)
    other = create_engine('sqlite:///' + str(tmp_path / 'other.sqlite'), isolation_level=None)
    seen = []
    for engine in (sdk, other):
        event.listen(
            engine, 'before_cursor_execute', lambda c, cur, statement, *a: seen.append((c.engine.pool, statement))
        )
    session = Session(bind=sdk)
    start_server_transactions(session, sdk)
    session.execute(text('SELECT 1'), bind_arguments={'bind': sdk.execution_options(marker=1)})
    session.execute(text('SELECT 2'), bind_arguments={'bind': other})
    session.begin_nested()
    session.execute(text('SELECT 3'))
    session.rollback()
    session.close()
    begins = [pool for pool, statement in seen if statement == 'BEGIN']
    # One BEGIN per SDK connection (the view's and the default bind's); none
    # for the foreign bind and none for the SAVEPOINT.
    assert begins == [sdk.pool, sdk.pool], seen
    sdk_statements = [statement for pool, statement in seen if pool is sdk.pool]
    at = sdk_statements.index('SAVEPOINT sa_savepoint_1')
    assert sdk_statements[at - 1 : at + 2] == ['BEGIN', 'SAVEPOINT sa_savepoint_1', 'SELECT 3'], seen


def test_sessionmaker_respects_explicit_autocommit_view(monkeypatch, tmp_path):
    from sqlalchemy import text
    from sqlalchemy.orm import Session

    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        engine = client.get_sqlalchemy_engine()
        with Session(bind=engine.execution_options(isolation_level='AUTOCOMMIT')) as session:
            session.execute(text('INSERT INTO t VALUES (1)'))
            session.rollback()
        assert _count(engine) == 1
    finally:
        client.disconnect()


def test_sessionmaker_flush_rollback_on_default_engine(monkeypatch, tmp_path):
    """#32572 P1: sessionmaker(bind=get_sqlalchemy_engine()) must undo a flush."""
    from sqlalchemy import text
    from sqlalchemy.orm import sessionmaker

    client = _connect_sync_autocommit_client(monkeypatch, tmp_path)
    try:
        engine = client.get_sqlalchemy_engine()
        session = sessionmaker(bind=engine)()
        session.execute(text('INSERT INTO t VALUES (1)'))
        session.flush()
        session.rollback()
        session.close()
        assert _count(engine) == 0
    finally:
        client.disconnect()


@pytest.mark.asyncio
async def test_async_sessionmaker_flush_rollback_on_default_engine(monkeypatch, tmp_path):
    """#32572 P1: the same sessionmaker rollback contract on the async engine."""
    pytest.importorskip('aiosqlite')
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine as real_create_async_engine

    import matrixone.async_client as async_module

    path = tmp_path / 'async_sessionmaker.db'
    monkeypatch.setattr(
        async_module,
        'create_async_engine',
        lambda url, **kwargs: real_create_async_engine(
            'sqlite+aiosqlite:///%s' % path, connect_args={'isolation_level': None}
        ),
    )
    monkeypatch.setattr('matrixone._local_infile.configure_engine', lambda *args, **kwargs: None)
    monkeypatch.setattr('matrixone.sqlalchemy_ext.dialect.adapt_engine_dialect', lambda engine: None)
    client = AsyncClient(logger=Mock())
    monkeypatch.setattr(client, '_initialize_vector_managers', lambda: None)
    await client.connect(database='test', on_connect=[])
    try:
        async with client._engine.begin() as connection:
            await connection.exec_driver_sql('CREATE TABLE t (id INTEGER PRIMARY KEY)')
        engine = client.get_sqlalchemy_engine()
        try:
            from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

            session = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)()
        except ImportError:
            from sqlalchemy.orm import sessionmaker
            from sqlalchemy.ext.asyncio import AsyncSession

            session = sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)()
        await session.execute(text('INSERT INTO t VALUES (1)'))
        await session.flush()
        await session.rollback()
        await session.close()
        async with engine.connect() as connection:
            assert (await connection.exec_driver_sql('SELECT COUNT(*) FROM t')).scalar() == 0
    finally:
        await client.disconnect()


def test_session_does_not_begin_over_caller_owned_connection(tmp_path):
    """#32572 P1: join a caller-owned server transaction; do not BEGIN again."""
    from sqlalchemy import create_engine, event, text
    from sqlalchemy.orm import Session

    from matrixone._connection_options import start_server_transactions

    sdk = create_engine('sqlite:///' + str(tmp_path / 'owned.sqlite'), isolation_level=None)
    seen = []
    event.listen(sdk, 'before_cursor_execute', lambda c, cur, statement, *a: seen.append(statement))
    with sdk.connect() as conn:
        conn.exec_driver_sql('CREATE TABLE t (id INTEGER PRIMARY KEY)')
        # SQLAlchemy 1.4 ends an explicit transaction after exec_driver_sql
        # DML, so leave the caller-owned BEGIN open and write through the
        # session bind instead.
        conn.exec_driver_sql('BEGIN')
        session = Session()
        start_server_transactions(session, sdk)
        view = conn.execution_options(marker=1)
        session.execute(text('INSERT INTO t VALUES (1)'), bind_arguments={'bind': view})
        begins = [statement for statement in seen if statement == 'BEGIN']
        assert begins == ['BEGIN'], seen
        session.rollback()
        session.close()
        remaining = [row[0] for row in conn.exec_driver_sql('SELECT id FROM t ORDER BY id')]
        assert remaining == [], remaining


@pytest.mark.parametrize('listener', ['session', 'session_class'])
@pytest.mark.parametrize('mode', [None, 'control_fully'] if 'join_transaction_mode' in signature(OrmSession).parameters else [None])
def test_session_begins_on_fresh_caller_bound_connection(tmp_path, listener, mode):
    """#32572 P1: a Session bound to an idle caller checkout must still BEGIN."""
    from sqlalchemy import create_engine, text
    from sqlalchemy.orm import Session

    from matrixone import _connection_options as options

    sdk = create_engine(
        'sqlite:///' + str(tmp_path / 'fresh.sqlite'), connect_args={'isolation_level': None}
    )
    with sdk.connect() as setup:
        setup.exec_driver_sql('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    if listener == 'session_class':
        options.install_engine_session_transactions(sdk)
    with sdk.connect() as conn:
        assert not conn.in_transaction()
        session = Session(bind=conn, **({'join_transaction_mode': mode} if mode else {}))
        if listener == 'session':
            options.start_server_transactions(session, sdk)
        session.execute(text('INSERT INTO t VALUES (1)'))
        session.rollback()
        session.close()
    with sdk.connect() as check:
        assert check.exec_driver_sql('SELECT COUNT(*) FROM t').scalar() == 0
