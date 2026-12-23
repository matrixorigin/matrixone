# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Keep rendered SDK literals on the authoritative Session execution path."""

from weakref import WeakKeyDictionary

from sqlalchemy import event
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import visitors
from sqlalchemy.sql.elements import TextClause


def guard_session_database(session, statement):
    """An unqualified mapper must keep its database through the last flush."""
    from sqlalchemy.schema import DDL
    from ._utils import _read_word, _skip_space_and_comments

    if isinstance(statement, TextClause):
        statement = statement.text
    elif isinstance(statement, DDL):
        statement = statement.statement
    if not isinstance(statement, str):
        return
    pos = _skip_space_and_comments(statement, 0)
    while statement.startswith(';', pos):
        pos = _skip_space_and_comments(statement, pos + 1)
    word, _ = _read_word(statement, pos)
    if word.upper() != 'USE':
        return
    if session.identity_map or session.new or session.deleted:
        raise ValueError(
            'USE requires a session without ORM objects. Select the database before loading or adding models.'
        )
    getattr(session, 'sync_session', session).__dict__.pop('_matrixone_database', None)


@event.listens_for(Engine, 'before_cursor_execute')
def _guard_enlisted_connection(connection, cursor, statement, parameters, context, many):
    # SQLAlchemy 1.4 OptionEngine connections cannot reliably register
    # per-connection listeners. Unrelated connections have no SDK owners.
    owners = getattr(connection, '_matrixone_session_owners', None)
    if owners:
        for session, valid in owners.items():
            if not valid:
                raise ValueError('Session database changed across transactions. Roll back and open a new session.')
            guard_session_database(session, statement)


def install_session_guard(session):
    """Track the SQLAlchemy Connection, never its pooled DBAPI connection."""
    connections = set()

    def remember_database(session):
        # Pin before opening a cursor. Querying during object materialization
        # would discard the remaining rows of an unbuffered MySQL result.
        if connections and hasattr(session, '_matrixone_database'):
            return
        if session.get_bind().dialect.name not in ('mysql', 'matrixone'):
            return
        connection = session.connection()
        if not hasattr(session, '_matrixone_database'):
            session._matrixone_database = connection.exec_driver_sql('SELECT DATABASE()').scalar()

    def before_orm_execute(state):
        if state.is_orm_statement or state.execution_options.get('_matrixone_load_entities'):
            remember_database(state.session)

    def before_flush(session, context, instances):
        if session.new:
            remember_database(session)

    def begin(session, transaction, connection):
        if isinstance(connection, Connection) and connection not in connections:
            owners = getattr(connection, '_matrixone_session_owners', None)
            if owners is None:
                owners = connection._matrixone_session_owners = WeakKeyDictionary()
            connections.add(connection)
            # A different pool borrower can issue USE between our transactions.
            # Keep failed checks blocked on retries until transaction cleanup.
            valid = False
            try:
                if not session.identity_map:
                    session.__dict__.pop('_matrixone_database', None)
                valid = not hasattr(session, '_matrixone_database') or (
                    connection.exec_driver_sql('SELECT DATABASE()').scalar() == session._matrixone_database
                )
            finally:
                owners[session] = valid

    def end(session, transaction):
        if transaction.parent is None:
            for connection in connections:
                owners = connection._matrixone_session_owners
                owners.pop(session, None)
                if not owners:
                    del connection._matrixone_session_owners
            connections.clear()

    event.listen(session, 'do_orm_execute', before_orm_execute)
    event.listen(session, 'before_flush', before_flush)
    event.listen(session, 'after_begin', begin)
    event.listen(session, 'after_transaction_end', end)


class _LiteralSQL(TextClause):
    inherit_cache = False

    def __init__(self, sql, client=None, params=None):
        super().__init__('')
        self.text = sql
        self._literal_client = client
        self._literal_params = params

    def _render_on_connection(self, connection, *, sql_mode=None):
        if self._literal_client is None:
            return self
        from ._sql_literals import connection_sql_mode

        return _LiteralSQL(
            self._literal_client._substitute_parameters(
                self.text,
                self._literal_params,
                sql_mode=connection_sql_mode(connection) if sql_mode is None else sql_mode,
            )
        )

    def _execute_on_connection(self, connection, *args):
        try:
            # Session has already applied its defaults. Connection dispatch in
            # both 1.4 and 2.x places per-call execution options last.
            effective = self._execution_options.union(connection.get_execution_options()).union(args[-1])
            sql = self._render_on_connection(connection).text
            if connection.dialect.paramstyle in ('format', 'pyformat') and not effective.get('no_parameters', False):
                sql = sql.replace('%', '%%')
            from ._local_infile import local_file_authority

            with local_file_authority(connection, effective.get('_matrixone_local_path')):
                return connection.exec_driver_sql(sql, execution_options=effective)
        except BaseException:
            # Only legacy autocommit connections are result-owned. Preparation
            # can fail before the driver gives that owner control.
            if getattr(connection, 'should_close_with_result', False) and not connection.closed:
                connection.close()
            raise


def deferred_literal_options(statement):
    """Keep connection-dependent rendering enabled across Session routing hooks."""
    if isinstance(statement, _LiteralSQL) and statement._literal_client is not None:
        return {'execution_options': {'_matrixone_deferred_literals': True}}
    return {}


@compiles(_LiteralSQL)
def _compile_literal_sql(statement, compiler, **kwargs):
    if statement._literal_client is not None:
        raise ValueError('Mode-sensitive SDK SQL must be executed on a connection before compilation')
    # Hooks can wrap this literal in a compiled statement. Protect standalone
    # bind-free representation without changing the outer compiler's binds or
    # result processing when this is a child expression.
    if compiler.statement is statement:
        compiler.isplaintext = True
        compiler.positional = False
        compiler._numeric_binds = False
    return compiler.post_process_text(statement.text)


@event.listens_for(Engine, 'before_execute', retval=True)
def _render_wrapped_literals(connection, statement, multiparams, params, execution_options):
    # Session supplies this option only for the current mode-sensitive SDK call.
    # Unrelated Core/ORM engines and cached queries must never walk their graph.
    if not execution_options.get('_matrixone_deferred_literals', False):
        return statement, multiparams, params
    try:
        pending, seen, deferred = [statement], set(), {}
        while pending:
            node = pending.pop()
            identity = id(node)
            if identity in seen:
                continue
            seen.add(identity)
            if isinstance(node, _LiteralSQL) and node._literal_client is not None:
                deferred[identity] = node
            else:
                # CTE/subquery references form a DAG. Discover each object once,
                # regardless of how many parent expressions refer to it.
                pending.extend(node.get_children())
        if not deferred:
            return statement, multiparams, params
        from ._sql_literals import connection_sql_mode

        mode = connection_sql_mode(connection)
        rendered = {
            identity: node._render_on_connection(connection, sql_mode=mode) for identity, node in deferred.items()
        }
        # SQLAlchemy memoizes its clones, retaining shared graph identities and
        # outer binds without revisiting the same subtree for every reference.
        statement = visitors.replacement_traverse(statement, {}, lambda node: rendered.get(id(node)))
        return statement, multiparams, params
    except BaseException:
        if getattr(connection, 'should_close_with_result', False) and not connection.closed:
            connection.close()
        raise


def session_literal(client, sql, params):
    """Build a literal once for both raw execution and ORM from_statement."""
    if client is not None and params is not None and '\\' in sql:
        # Resolve SQL mode only after the session has selected a connection.
        return _LiteralSQL(sql, client, params)
    return _LiteralSQL(client._substitute_parameters(sql, params) if client is not None else sql)


def execute_session_sql(
    parent_execute, sql, *, bind_arguments=None, execution_options=None, client=None, params=None, **kwargs
):
    statement = session_literal(client, sql, params)
    options = dict(execution_options or {})
    if statement._literal_client is not None:
        options['_matrixone_deferred_literals'] = True
    return parent_execute(
        statement,
        bind_arguments=dict(bind_arguments) if bind_arguments is not None else None,
        execution_options=options,
        **kwargs,
    )
