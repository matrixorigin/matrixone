# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""#30966: DATA BRANCH MERGE/PICK must execute in autocommit mode.

The server rejects these statements with "DATA BRANCH MERGE/PICK is not
supported in transactions" (pkg/frontend/data_branch.go). Pooled driver
connections run with autocommit=False, and SQLAlchemy's do_begin is a no-op,
so a plain engine.begin() puts them in an implicit, never-committed
transaction. Client.execute / AsyncClient._execute must run them on a
checked-out connection flipped to autocommit and restored afterwards, while
transactional DML (SELECT/INSERT/UPDATE/DELETE/REPLACE/LOAD/WITH) keeps the
begin() path. All other standalone statements use a no-BEGIN checkout, so
MatrixOne DDL/DCL is not rejected inside an explicit transaction. Do not
corrupt the baseline of caller-supplied engines (Client.from_engine).
"""

import sys
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
import sqlalchemy

from matrixone import Client
from matrixone._utils import is_non_transactional_statement
from matrixone.async_client import AsyncClient


@pytest.mark.parametrize(
    "sql",
    [
        # the exact shape _build_merge_table_sql produces
        "data branch merge src into dst when conflict skip",
        "data branch merge src into dst when conflict accept",
        "DATA BRANCH MERGE db.src INTO db.dst ON CONFLICT SKIP",
        "  data branch merge src into dst",
        # valid server PICK forms (see test/distributed/cases/git4data/branch/pick)
        "data branch pick t2 into t1 keys(4)",
        "data branch pick t2 into t1 keys(2) when conflict accept",
        "data branch pick t2 into t1 keys(select a from t2 where a > 3)",
        "data branch pick t1 into t0 between snapshot sp1 and sp2 keys(4)",
        "\n\tDATA BRANCH PICK t2 INTO t1 KEYS(4)",
        # leading comments
        "/* rebase */ data branch merge src into dst",
        "-- rebase note\ndata branch merge src into dst",
        "# rebase note\ndata branch pick t2 into t1 keys(4)",
        # MySQL comments are also accepted between the keywords by the server
        "data /* trace */ branch merge src into dst",
        "data branch /* trace */ merge src into dst",
        "data -- trace\nbranch pick t2 into t1 keys(4)",
        # MatrixOne's scanner skips // line comments unconditionally
        "// trace\ndata branch merge src into dst",
        "//x\ndata branch pick t2 into t1 keys(1)",
        # executable MySQL comments: the server runs their contents
        "/*! data branch merge src into dst */",
        "/*!30101 data branch merge src into dst */",
        "/*! data branch pick t2 into t1 keys(2) */",
        # repeated leading comments stay classified (and fast)
        ("/*c*/" * 32) + " data branch merge src into dst",
    ],
)
def test_merge_pick_statements_are_non_transactional(sql):
    assert is_non_transactional_statement(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "select * from merge_t1",
        "select 'data branch merge a into b' as note",
        "insert into log_t values ('data branch merge a into b')",
        "update t set note = 'data branch pick' where id = 1",
        "delete from t where id = 1",
        "replace into t values (1)",
        "load data infile 'f' into table t",
        "with x as (select 1) select * from x",
        "-- data branch merge src into dst\nSELECT 1",
        "/* data branch merge src into dst */ SELECT 1",
        "// data branch merge src into dst\nSELECT 1",
        # repeated leading comments followed by DML
        ("/*c*/" * 32) + " SELECT 1",
    ],
)
def test_transactional_dml_stays_on_begin_path(sql):
    assert not is_non_transactional_statement(sql)
    from matrixone._utils import is_transactional_dml

    assert is_transactional_dml(sql)


@pytest.mark.parametrize(
    "sql",
    [
        None,  # typed/unknown objects keep the SQLAlchemy path
        "explain data branch merge src into dst",
        "explain data branch pick t2 into t1 keys(4)",
        "data branch create dst from src",
        "set autocommit = 1; data branch merge src into dst",
        "data branch mergeability",  # not the MERGE verb, but also not DML
        "data branch pickerel",
        "create table dst as select * from src",
        "drop sequence bseq",
        "alter sequence bseq increment by 2",
        "create user bu1 identified by '111'",
        "drop user bu1",
        "create role br1",
        "drop role br1",
        "grant br1 to bu1",
        "revoke br1 from bu1",
        "alter user bu1 identified by '222'",
        "create snapshot bsn for account sys",
        "drop snapshot bsn",
        "create publication bpub database bpd account all",
        "drop publication bpub",
        "create stage bstg url='file:///tmp/'",
        "drop stage bstg",
        "create pitr bpitr for account sys range 1 \"d\"",
        "drop pitr bpitr",
        "--x data branch merge src into dst",  # bare -- is not a MySQL comment
        "data /*! trace */ branch merge src into dst",
    ],
)
def test_non_dml_statements_are_non_transactional(sql):
    assert is_non_transactional_statement(sql) or sql is None
    if sql is None:
        assert not is_non_transactional_statement(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "create sequence seq_01 as int start 30",
        "CREATE SEQUENCE seq_01 as int start 30",
        "/* hint */ create sequence seq_01 as int start 30",
        "drop account trans_acc1",
        "DROP ACCOUNT IF EXISTS trans_acc1",
        "create account trans_acc1 admin_name \"admin\" identified by \"111\"",
        "alter account trans_acc1 comment \"x\"",
    ],
)
def test_sequence_and_account_statements_are_non_transactional(sql):
    assert is_non_transactional_statement(sql)


def test_classification_handles_long_comment_prefix():
    prefix = "/* trace */" * 1024
    assert is_non_transactional_statement(prefix + "data branch merge src into dst")
    assert not is_non_transactional_statement(prefix + "select 1")


# ─── routing: mocked engines ─────────────────────────────────────────────────


def _result(commands, autocommit="0"):
    """exec_driver_sql side effect: answers the autocommit snapshot query."""

    def run(sql):
        commands.append(sql)
        r = MagicMock()
        if sql == "SELECT @@autocommit":
            r.scalar.return_value = autocommit
        else:
            r.returns_rows = False
            r.rowcount = 0
        return r

    return run


def _sync_engine():
    """Engine mock whose begin()/connect() contexts record which path ran."""
    engine = MagicMock()

    begin_conn = MagicMock()
    begin_conn.dialect.name = 'mysql'
    engine.begin.return_value.__enter__.return_value = begin_conn

    connect_conn = MagicMock()
    connect_conn.dialect.name = 'mysql'
    connect_conn.closed = False
    connect_conn.invalidated = False
    connect_cm = Mock()
    connect_cm.__enter__ = Mock(return_value=connect_conn)
    connect_cm.__exit__ = Mock(return_value=False)
    engine.connect.return_value = connect_cm
    return engine, begin_conn, connect_conn, connect_cm


def test_sync_merge_routes_flips_and_restores_autocommit():
    engine, begin_conn, connect_conn, _ = _sync_engine()
    commands = []
    connect_conn.exec_driver_sql.side_effect = _result(commands)
    client = Client(logger=Mock())
    client._engine = engine

    client.execute("data branch merge src into dst when conflict skip")

    engine.connect.assert_called_once_with()
    engine.begin.assert_not_called()
    begin_conn.exec_driver_sql.assert_not_called()
    assert commands == [
        "SELECT @@autocommit",
        "SET autocommit = 1",
        "data branch merge src into dst when conflict skip",
        "SET autocommit = 0",
    ]
    connect_conn.invalidate.assert_not_called()


def test_sync_pick_with_keys_routes_to_autocommit():
    engine, _, connect_conn, _ = _sync_engine()
    commands = []
    connect_conn.exec_driver_sql.side_effect = _result(commands)
    client = Client(logger=Mock())
    client._engine = engine

    client.execute("data branch pick t2 into t1 keys(4)")

    engine.connect.assert_called_once_with()
    assert commands[-2] == "data branch pick t2 into t1 keys(4)"
    assert commands[-1] == "SET autocommit = 0"


def test_sync_merge_preserves_existing_autocommit_baseline():
    # from_engine callers may pool autocommit=True connections; no flip and no
    # restore may happen then, or their baseline would be corrupted to False.
    engine, _, connect_conn, _ = _sync_engine()
    commands = []
    connect_conn.exec_driver_sql.side_effect = _result(commands, autocommit="1")
    client = Client(logger=Mock())
    client._engine = engine

    client.execute("data branch merge src into dst")

    assert "SET autocommit = 1" not in commands
    assert "SET autocommit = 0" not in commands
    assert commands == ["SELECT @@autocommit", "data branch merge src into dst"]


def test_sync_ordinary_sql_keeps_begin_transaction_path():
    engine, begin_conn, connect_conn, _ = _sync_engine()
    client = Client(logger=Mock())
    client._engine = engine

    client.execute("select 1")

    engine.begin.assert_called_once_with()
    engine.connect.assert_not_called()
    connect_conn.exec_driver_sql.assert_not_called()
    begin_conn.exec_driver_sql.assert_called_once_with("select 1")


def test_sync_flip_failure_releases_checkout_without_executing():
    # If SET autocommit itself fails, the failure happens inside the connection
    # context, so __exit__ still runs and the pooled checkout is released; the
    # protected section also attempts the restore before giving up the
    # connection.
    engine, begin_conn, connect_conn, connect_cm = _sync_engine()
    commands = []

    def failing(sql):
        commands.append(sql)
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        raise Exception("server gone")

    connect_conn.exec_driver_sql.side_effect = failing
    client = Client(logger=Mock())
    client._engine = engine

    with pytest.raises(Exception):
        client.execute("data branch merge src into dst")

    connect_cm.__exit__.assert_called_once()  # context exited -> checkout released
    assert "data branch merge src into dst" not in commands
    assert commands == ["SELECT @@autocommit", "SET autocommit = 1", "SET autocommit = 0"]
    connect_conn.invalidate.assert_called_once_with()
    engine.begin.assert_not_called()


def test_sync_flip_failure_after_server_applied_it_is_restored():
    # The SET can succeed server-side yet raise locally (dead result read,
    # raising driver hook). Restoration responsibility was recorded BEFORE the
    # flip, so the baseline is still restored and the original error surfaces.
    engine, _, connect_conn, _ = _sync_engine()
    applied = []

    def post_apply_failure(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 1":
            applied.append(sql)  # server applied the change...
            raise Exception("read died after apply")  # ...then the read died
        if sql == "SET autocommit = 0":
            applied.append(sql)
            return Mock(returns_rows=False, rowcount=0)
        raise AssertionError("merge must not run after a failed flip")

    connect_conn.exec_driver_sql.side_effect = post_apply_failure
    client = Client(logger=Mock())
    client._engine = engine

    with pytest.raises(Exception) as err:
        client.execute("data branch merge src into dst")

    assert "read died after apply" in str(err.value)
    assert applied == ["SET autocommit = 1", "SET autocommit = 0"]
    connect_conn.invalidate.assert_not_called()  # restore succeeded; conn healthy


def test_sync_restore_failure_invalidates_without_masking_success():
    # A failed restore drops the mutated connection instead of returning it to
    # the pool, but must not replace the statement's own outcome.
    engine, _, connect_conn, _ = _sync_engine()

    def failing_restore(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 0":
            raise Exception("restore failed")
        return Mock(returns_rows=False, rowcount=0)

    connect_conn.exec_driver_sql.side_effect = failing_restore
    client = Client(logger=Mock())
    client._engine = engine

    result = client.execute("data branch merge src into dst")

    assert result is not None  # merge outcome preserved
    connect_conn.invalidate.assert_called_once_with()


def test_sync_restore_keyboard_interrupt_discards_connection():
    # KeyboardInterrupt delivered during the restore is a BaseException: it
    # escapes `except Exception`, leaving the server-side autocommit state
    # unknown. The connection must still be discarded instead of returned to
    # the pool, and the interrupt must propagate unreplaced.
    engine, _, connect_conn, _ = _sync_engine()
    applied = []

    def interrupt_on_restore(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        applied.append(sql)
        if sql == "SET autocommit = 0":
            raise KeyboardInterrupt()
        return Mock(returns_rows=False, rowcount=0)

    connect_conn.exec_driver_sql.side_effect = interrupt_on_restore
    client = Client(logger=Mock())
    client._engine = engine

    with pytest.raises(KeyboardInterrupt):
        client.execute("data branch merge src into dst")

    connect_conn.invalidate.assert_called_once_with()
    assert applied == ["SET autocommit = 1", "data branch merge src into dst", "SET autocommit = 0"]


def test_sync_invalidate_failure_after_failed_restore_keeps_merge_success():
    # invalidate() itself can raise (ResourceClosedError on an already-closed
    # connection, a pool finalization error). That failure must not escape
    # the finally and replace the statement's successful outcome.
    engine, _, connect_conn, _ = _sync_engine()

    def failing_restore(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 0":
            raise Exception("restore failed")
        return Mock(returns_rows=False, rowcount=0)

    connect_conn.exec_driver_sql.side_effect = failing_restore
    connect_conn.invalidate.side_effect = RuntimeError("discard failed")
    client = Client(logger=Mock())
    client._engine = engine

    result = client.execute("data branch merge src into dst")

    assert result is not None  # merge outcome preserved despite both failures
    connect_conn.invalidate.assert_called_once_with()  # discard still attempted


def test_sync_invalidate_failure_keeps_original_statement_error():
    # Error-path twin: the original statement error must survive even when
    # both the restore and the invalidation fail.
    engine, _, connect_conn, _ = _sync_engine()

    def failing_everything(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 1":
            return Mock(returns_rows=False, rowcount=0)
        if sql == "SET autocommit = 0":
            raise Exception("restore failed")
        raise Exception("merge blew up")

    connect_conn.exec_driver_sql.side_effect = failing_everything
    connect_conn.invalidate.side_effect = RuntimeError("discard failed")
    client = Client(logger=Mock())
    client._engine = engine

    with pytest.raises(Exception) as err:
        client.execute("data branch merge src into dst")

    assert "merge blew up" in str(err.value)
    assert "restore failed" not in str(err.value)
    assert "discard failed" not in str(err.value)
    connect_conn.invalidate.assert_called_once_with()


def test_sync_keyboard_interrupt_survives_invalidate_failure():
    # The BaseException branch guards invalidate() so a discard failure can
    # never swallow an in-flight interrupt; pin that guarantee so the two
    # branches cannot drift apart.
    engine, _, connect_conn, _ = _sync_engine()

    def interrupt_on_restore(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 0":
            raise KeyboardInterrupt()
        return Mock(returns_rows=False, rowcount=0)

    connect_conn.exec_driver_sql.side_effect = interrupt_on_restore
    connect_conn.invalidate.side_effect = RuntimeError("discard failed")
    client = Client(logger=Mock())
    client._engine = engine

    with pytest.raises(KeyboardInterrupt):
        client.execute("data branch merge src into dst")

    connect_conn.invalidate.assert_called_once_with()


def _async_engine():
    engine = MagicMock()

    begin_conn = MagicMock()
    begin_conn.dialect.name = 'mysql'
    begin_cm = AsyncMock()
    begin_cm.__aenter__.return_value = begin_conn
    engine.begin.return_value = begin_cm

    connect_conn = MagicMock()
    connect_conn.dialect.name = 'mysql'
    connect_conn.closed = False
    connect_conn.invalidated = False
    connect_conn.sync_connection = connect_conn
    connect_cm = AsyncMock()
    connect_cm.__aenter__.return_value = connect_conn
    engine.connect.return_value = connect_cm
    return engine, begin_conn, connect_conn, connect_cm


def _async_result(commands):
    async def run(sql):
        commands.append(sql)
        r = MagicMock()
        if sql == "SELECT @@autocommit":
            r.scalar.return_value = "0"
        else:
            r.returns_rows = False
            r.rowcount = 0
        return r

    return run


@pytest.mark.asyncio
async def test_async_merge_routes_flips_and_restores_autocommit():
    engine, begin_conn, connect_conn, _ = _async_engine()
    commands = []
    connect_conn.exec_driver_sql = AsyncMock(side_effect=_async_result(commands))
    client = AsyncClient(logger=Mock())
    client._engine = engine

    await client._execute("data branch merge src into dst when conflict accept")

    engine.connect.assert_called_once_with()
    engine.begin.assert_not_called()
    begin_conn.exec_driver_sql.assert_not_called()
    assert commands == [
        "SELECT @@autocommit",
        "SET autocommit = 1",
        "data branch merge src into dst when conflict accept",
        "SET autocommit = 0",
    ]


@pytest.mark.asyncio
async def test_async_ordinary_sql_keeps_begin_transaction_path():
    engine, begin_conn, connect_conn, _ = _async_engine()
    begin_conn.exec_driver_sql = AsyncMock(return_value=MagicMock(returns_rows=False, rowcount=0))
    client = AsyncClient(logger=Mock())
    client._engine = engine

    await client._execute("select 1")

    engine.begin.assert_called_once_with()
    begin_conn.exec_driver_sql.assert_awaited_once_with("select 1")
    engine.connect.assert_not_called()


@pytest.mark.asyncio
async def test_async_flip_failure_releases_checkout_without_executing():
    engine, _, connect_conn, connect_cm = _async_engine()
    commands = []

    async def failing(sql):
        commands.append(sql)
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        raise Exception("server gone")

    connect_conn.exec_driver_sql = AsyncMock(side_effect=failing)
    client = AsyncClient(logger=Mock())
    client._engine = engine

    with pytest.raises(Exception):
        await client._execute("data branch merge src into dst")

    connect_cm.__aexit__.assert_awaited_once()  # checkout released
    assert "data branch merge src into dst" not in commands
    assert commands == ["SELECT @@autocommit", "SET autocommit = 1", "SET autocommit = 0"]


@pytest.mark.asyncio
async def test_async_cancellation_is_not_masked_by_restore():
    # SQLAlchemy invalidates the async connection on cancellation, so issuing
    # restore SQL raises (e.g. PendingRollbackError); that error must never
    # replace the original CancelledError.
    import asyncio as _asyncio

    from sqlalchemy.exc import PendingRollbackError

    engine, _, connect_conn, _ = _async_engine()

    async def cancel_on_merge(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 1":
            return Mock(returns_rows=False, rowcount=0)
        if sql == "SET autocommit = 0":
            raise PendingRollbackError("statements pending")
        raise _asyncio.CancelledError()

    connect_conn.exec_driver_sql = AsyncMock(side_effect=cancel_on_merge)
    connect_conn.invalidate = Mock()
    client = AsyncClient(logger=Mock())
    client._engine = engine

    with pytest.raises(_asyncio.CancelledError):
        await client._execute("data branch merge src into dst")

    connect_conn.invalidate.assert_called_once()


@pytest.mark.asyncio
async def test_async_wait_for_timeout_stays_timeout():
    # The reviewer's probe shape: a wrap in asyncio.wait_for must still surface
    # TimeoutError when the driver is blocked and restore SQL raises on the
    # invalidated connection.
    import asyncio as _asyncio

    from sqlalchemy.exc import PendingRollbackError

    engine, _, connect_conn, _ = _async_engine()

    async def hang_on_merge(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 1":
            return Mock(returns_rows=False, rowcount=0)
        if sql == "SET autocommit = 0":
            raise PendingRollbackError("statements pending")
        await _asyncio.sleep(30)

    connect_conn.exec_driver_sql = AsyncMock(side_effect=hang_on_merge)
    connect_conn.invalidate = Mock()
    client = AsyncClient(logger=Mock())
    client._engine = engine

    # asyncio.wait_for raises asyncio.TimeoutError, which is only an alias of
    # the builtin TimeoutError on Python 3.11+; the SDK supports >=3.8, so
    # spell it via the asyncio module (as test_connection_contracts.py does).
    with pytest.raises(_asyncio.TimeoutError):
        await _asyncio.wait_for(client._execute("data branch merge src into dst"), timeout=0.2)


@pytest.mark.asyncio
async def test_async_disconnect_during_merge_keeps_original_error():
    from sqlalchemy.exc import PendingRollbackError

    engine, _, connect_conn, _ = _async_engine()

    async def disconnect_on_merge(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 1":
            return Mock(returns_rows=False, rowcount=0)
        if sql == "SET autocommit = 0":
            raise PendingRollbackError("statements pending")
        raise Exception("server connection gone away")

    connect_conn.exec_driver_sql = AsyncMock(side_effect=disconnect_on_merge)
    connect_conn.invalidate = Mock()
    client = AsyncClient(logger=Mock())
    client._engine = engine

    with pytest.raises(Exception) as err:
        await client._execute("data branch merge src into dst")

    assert "server connection gone away" in str(err.value)
    assert "statements pending" not in str(err.value)


@pytest.mark.asyncio
async def test_async_cancellation_during_restore_discards_connection():
    # The restore can land server-side while its response is lost to a task
    # cancellation: the restore await then raises CancelledError, which is a
    # BaseException and escapes `except Exception`. Unlike the test above —
    # which cancels during the merge and sees the *restore* fail on the
    # already-invalidated connection — this cancels during the restore itself.
    # The connection in an unknown autocommit state must be discarded rather
    # than returned to the pool, and the cancellation must propagate
    # unreplaced.
    import asyncio as _asyncio

    engine, _, connect_conn, _ = _async_engine()
    applied = []

    async def cancel_on_restore(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        applied.append(sql)  # the server applies the statement...
        if sql == "SET autocommit = 0":
            raise _asyncio.CancelledError()  # ...then the response is lost to cancellation
        return Mock(returns_rows=False, rowcount=0)

    connect_conn.exec_driver_sql = AsyncMock(side_effect=cancel_on_restore)
    connect_conn.invalidate = Mock()
    client = AsyncClient(logger=Mock())
    client._engine = engine

    with pytest.raises(_asyncio.CancelledError):
        await client._execute("data branch merge src into dst")

    connect_conn.invalidate.assert_called_once()
    assert applied == ["SET autocommit = 1", "data branch merge src into dst", "SET autocommit = 0"]


@pytest.mark.asyncio
async def test_async_invalidate_failure_after_failed_restore_keeps_merge_success():
    # Async twin of the sync guard: an invalidate() that raises must not
    # escape the finally and replace the statement's successful outcome.
    from sqlalchemy.exc import PendingRollbackError

    engine, _, connect_conn, _ = _async_engine()

    async def failing_restore(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 0":
            raise PendingRollbackError("statements pending")
        return Mock(returns_rows=False, rowcount=0)

    connect_conn.exec_driver_sql = AsyncMock(side_effect=failing_restore)
    connect_conn.invalidate = Mock(side_effect=RuntimeError("discard failed"))
    client = AsyncClient(logger=Mock())
    client._engine = engine

    result = await client._execute("data branch merge src into dst")

    assert result is not None  # merge outcome preserved despite both failures
    connect_conn.invalidate.assert_called_once()  # discard still attempted


@pytest.mark.asyncio
async def test_async_invalidate_failure_keeps_original_statement_error():
    # Error-path twin: the original statement error must survive even when
    # both the restore and the invalidation fail.
    from sqlalchemy.exc import PendingRollbackError

    engine, _, connect_conn, _ = _async_engine()

    async def disconnect_on_merge(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 1":
            return Mock(returns_rows=False, rowcount=0)
        if sql == "SET autocommit = 0":
            raise PendingRollbackError("statements pending")
        raise Exception("server connection gone away")

    connect_conn.exec_driver_sql = AsyncMock(side_effect=disconnect_on_merge)
    connect_conn.invalidate = Mock(side_effect=RuntimeError("discard failed"))
    client = AsyncClient(logger=Mock())
    client._engine = engine

    with pytest.raises(Exception) as err:
        await client._execute("data branch merge src into dst")

    assert "server connection gone away" in str(err.value)
    assert "statements pending" not in str(err.value)
    assert "discard failed" not in str(err.value)
    connect_conn.invalidate.assert_called_once()


@pytest.mark.asyncio
async def test_async_cancellation_survives_invalidate_failure():
    # Cancellation during the merge, restore failing on the invalidated
    # connection, and invalidate() itself raising: the CancelledError must
    # still propagate unreplaced.
    import asyncio as _asyncio

    from sqlalchemy.exc import PendingRollbackError

    engine, _, connect_conn, _ = _async_engine()

    async def cancel_on_merge(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 1":
            return Mock(returns_rows=False, rowcount=0)
        if sql == "SET autocommit = 0":
            raise PendingRollbackError("statements pending")
        raise _asyncio.CancelledError()

    connect_conn.exec_driver_sql = AsyncMock(side_effect=cancel_on_merge)
    connect_conn.invalidate = Mock(side_effect=RuntimeError("discard failed"))
    client = AsyncClient(logger=Mock())
    client._engine = engine

    with pytest.raises(_asyncio.CancelledError):
        await client._execute("data branch merge src into dst")

    connect_conn.invalidate.assert_called_once()


@pytest.mark.asyncio
async def test_async_cancellation_during_restore_survives_invalidate_failure():
    # BaseException branch pin: cancellation delivered during the restore
    # await, then invalidate() itself failing — the cancellation still
    # propagates unreplaced.
    import asyncio as _asyncio

    engine, _, connect_conn, _ = _async_engine()

    async def cancel_on_restore(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 0":
            raise _asyncio.CancelledError()
        return Mock(returns_rows=False, rowcount=0)

    connect_conn.exec_driver_sql = AsyncMock(side_effect=cancel_on_restore)
    connect_conn.invalidate = Mock(side_effect=RuntimeError("discard failed"))
    client = AsyncClient(logger=Mock())
    client._engine = engine

    with pytest.raises(_asyncio.CancelledError):
        await client._execute("data branch merge src into dst")

    connect_conn.invalidate.assert_called_once()


@pytest.mark.parametrize(
    "sql",
    [
        "// trace\ndata branch merge src into dst",
        "/*! data branch merge src into dst */",
        "/*!30101 data branch merge src into dst */",
    ],
)
def test_sync_matrixone_comment_form_merges_route_to_autocommit(sql):
    engine, begin_conn, connect_conn, _ = _sync_engine()
    commands = []
    connect_conn.exec_driver_sql.side_effect = _result(commands)
    client = Client(logger=Mock())
    client._engine = engine

    client.execute(sql)

    engine.connect.assert_called_once_with()
    engine.begin.assert_not_called()
    begin_conn.exec_driver_sql.assert_not_called()
    assert commands[0] == "SELECT @@autocommit"
    assert commands[1] == "SET autocommit = 1"
    assert commands[2] == sql  # the whole statement reaches the server
    assert commands[3] == "SET autocommit = 0"


@pytest.mark.parametrize(
    "sql",
    [
        "// trace\ndata branch merge src into dst",
        "/*! data branch pick t2 into t1 keys(2) */",
    ],
)
@pytest.mark.asyncio
async def test_async_matrixone_comment_forms_route_to_autocommit(sql):
    engine, begin_conn, connect_conn, _ = _async_engine()
    commands = []
    connect_conn.exec_driver_sql = AsyncMock(side_effect=_async_result(commands))
    client = AsyncClient(logger=Mock())
    client._engine = engine

    await client._execute(sql)

    engine.connect.assert_called_once_with()
    engine.begin.assert_not_called()
    begin_conn.exec_driver_sql.assert_not_called()
    assert commands[0] == "SELECT @@autocommit"
    assert commands[1] == "SET autocommit = 1"
    assert commands[2] == sql
    assert commands[3] == "SET autocommit = 0"


@pytest.mark.parametrize(
    "sql",
    [
        "/* trace */ -- note\nselect 1",
        "// trace\nselect 1",
        "/* data branch merge src into dst */ select 1",
    ],
)
def test_inert_comment_ordinary_sql_keeps_begin_path(sql):
    engine, begin_conn, connect_conn, _ = _sync_engine()
    begin_conn.exec_driver_sql.return_value = MagicMock(returns_rows=False, rowcount=0)
    client = Client(logger=Mock())
    client._engine = engine

    client.execute(sql)

    engine.begin.assert_called_once_with()
    engine.connect.assert_not_called()


# ─── real QueuePool integration with a fake driver ───────────────────────────
# Exercises the actual SQLAlchemy pooling machinery the SDK relies on, proving
# that failed flips release the checkout and that pool baselines are preserved
# over forced reuse (pool_size=1 => the same physical connection must serve
# every statement).


class _FakeCursor:
    def __init__(self, conn):
        self._conn = conn
        self._rows = []
        self.description = None
        self.rowcount = 0

    def execute(self, sql, args=None):
        from pymysql.err import OperationalError

        normalized = " ".join(str(sql).split()).lower()
        self._conn.executed.append(str(sql))
        self._rows = []
        self.description = None
        self.rowcount = 0
        if "set autocommit" in normalized and self._conn.fail_set_autocommit:
            raise OperationalError(2006, "injected SET AUTOCOMMIT failure")
        if "set autocommit = 1" in normalized:
            self._conn.autocommit_state = "1"
            if self._conn.fail_flip_after_apply:
                # server applied the change, then the read died with an error
                # that must NOT disconnect-invalidate the connection, so the
                # restore path itself has to prove it can fix the baseline
                raise ValueError("read died after apply")
        elif "set autocommit = 0" in normalized:
            if self._conn.fail_restore:
                raise OperationalError(2006, "injected restore failure")
            if self._conn.fail_restore_soft:
                raise OperationalError(1105, "injected non-disconnect restore refusal")
            self._conn.autocommit_state = "0"
        elif "data branch merge" in normalized and self._conn.fail_merge:
            raise OperationalError(2006, "injected merge failure")
        elif "select @@autocommit" in normalized:
            self.description = (("@@autocommit", None, None, None, None, None, None),)
            self._rows = [(self._conn.autocommit_state,)]
        elif "version()" in normalized:
            self.description = (("VERSION()", None, None, None, None, None, None),)
            self._rows = [("8.0.30-MatrixOne-v1.3.0",)]
        elif "database()" in normalized:
            self.description = (("DATABASE()", None, None, None, None, None, None),)
            self._rows = [("test",)]
        elif "@@transaction_isolation" in normalized or "@@tx_isolation" in normalized:
            self.description = (("@@transaction_isolation", None, None, None, None, None, None),)
            self._rows = [("REPEATABLE READ",)]
        elif normalized.startswith("select") or normalized.startswith("show"):
            # generic single-cell answer for dialect initialize probes
            # (@@sql_mode, @@lower_case_table_names, ...)
            self.description = (("v", None, None, None, None, None, None),)
            self._rows = [("0",)]
        return self.rowcount

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def fetchmany(self, size=None):
        return self.fetchall()

    def close(self):
        pass


class _FakeDbapiConnection:
    def __init__(
        self,
        autocommit="0",
        fail_set_autocommit=False,
        fail_flip_after_apply=False,
        fail_restore=False,
        fail_restore_soft=False,
        fail_merge=False,
    ):
        self.autocommit_state = autocommit
        self.fail_set_autocommit = fail_set_autocommit
        self.fail_flip_after_apply = fail_flip_after_apply
        self.fail_restore = fail_restore
        self.fail_restore_soft = fail_restore_soft
        self.fail_merge = fail_merge
        self.executed = []
        self.rollback_calls = 0
        self.close_calls = 0

    def cursor(self):
        return _FakeCursor(self)

    def character_set_name(self):
        # required by the pymysql/mysqldb dialect's connect hook
        return "utf8mb4"

    def commit(self):
        pass

    def rollback(self):
        self.rollback_calls += 1

    def close(self):
        self.close_calls += 1


def _pool_engine(created, **conn_kwargs):
    def creator():
        conn = _FakeDbapiConnection(**conn_kwargs)
        created.append(conn)
        return conn

    engine = sqlalchemy.create_engine(
        "mysql+pymysql://root:pw@fake-host:6001/test",
        creator=creator,
        pool_size=1,
        max_overflow=0,
    )
    return engine


def test_real_pool_reuse_preserves_autocommit_baseline():
    created = []
    engine = _pool_engine(created, autocommit="0")
    client = Client(logger=Mock())
    client._engine = engine

    client.execute("data branch merge src into dst")
    client.execute("data branch merge src into dst")
    client.execute("select 1")

    assert len(created) == 1  # same physical connection served everything
    conn = created[0]
    assert conn.autocommit_state == "0"  # restored after every merge
    executed = conn.executed
    assert executed.count("SELECT @@autocommit") == 2
    assert executed.count("SET autocommit = 1") == 2
    assert executed.count("SET autocommit = 0") == 2
    # merge path never touches transaction isolation
    assert not any("ISOLATION LEVEL" in s for s in executed)
    engine.dispose()


def test_real_pool_autocommit_true_baseline_not_corrupted():
    # Client.from_engine() engines may pool autocommit=True connections (the
    # review's reported corruption). Nothing may flip them.
    created = []
    engine = _pool_engine(created, autocommit="1")
    client = Client(logger=Mock())
    client._engine = engine

    client.execute("data branch merge src into dst")
    client.execute("data branch merge src into dst")

    assert len(created) == 1
    conn = created[0]
    assert conn.autocommit_state == "1"
    assert "SET autocommit = 1" not in conn.executed
    assert "SET autocommit = 0" not in conn.executed
    engine.dispose()


def test_real_pool_flip_failure_releases_checkout():
    created = []
    engine = _pool_engine(created, autocommit="0", fail_set_autocommit=True)
    client = Client(logger=Mock())
    client._engine = engine

    with pytest.raises(Exception):
        client.execute("data branch merge src into dst")

    # The pool must not be exhausted by the failure: the next checkout either
    # reuses the connection or recreates it, without blocking.
    assert engine.pool.checkedout() == 0
    before = len(created)
    with engine.connect() as conn:
        conn.exec_driver_sql("SELECT 1")
    assert len(created) <= before + 1
    engine.dispose()


def test_real_pool_flip_applied_then_failed_restores_next_checkout_baseline():
    # The reviewer's gap: the SET succeeds server-side but raises locally.
    # Restoration responsibility was recorded before the flip, so the same
    # physical connection must come back with its original baseline.
    created = []
    engine = _pool_engine(created, autocommit="0", fail_flip_after_apply=True)
    client = Client(logger=Mock())
    client._engine = engine

    with pytest.raises(Exception):
        client.execute("data branch merge src into dst")

    assert len(created) == 1  # restore worked; connection stayed usable
    conn = created[0]
    assert conn.autocommit_state == "0"  # baseline restored after the failed flip
    assert engine.pool.checkedout() == 0
    with engine.connect() as checked:
        assert checked.exec_driver_sql("SELECT @@autocommit").scalar() == "0"
    engine.dispose()


def test_real_pool_restore_failure_replaces_connection_without_masking_success():
    created = []
    engine = _pool_engine(created, autocommit="0", fail_restore=True)
    client = Client(logger=Mock())
    client._engine = engine

    # merge itself succeeded; the failed restore must not change that outcome
    result = client.execute("data branch merge src into dst")
    assert result is not None

    # the mutated connection was invalidated, so the next checkout is recreated
    with engine.connect() as checked:
        assert checked.exec_driver_sql("SELECT 1") is not None
    assert len(created) == 2
    engine.dispose()


def test_real_pool_invalidate_failure_preserves_success_and_replaces_connection(monkeypatch):
    # Direct probe of the review's remaining edge with the real pool
    # machinery: every Connection.invalidate() call runs the genuine discard
    # and then raises. The code must (a) preserve the merge's successful
    # outcome despite the invalidate failure escaping from the engine, and
    # (b) still dispose of the mutated physical connection, which the next
    # checkout proves by being a fresh one.
    from sqlalchemy.engine.base import Connection as SAConnection

    created = []
    engine = _pool_engine(created, autocommit="0", fail_restore=True)
    client = Client(logger=Mock())
    client._engine = engine

    real_invalidate = SAConnection.invalidate
    discard_calls = []

    def raising_invalidate(self, exception=None):
        real_invalidate(self, exception)  # the genuine pool disposal still runs
        discard_calls.append(exception)
        raise RuntimeError("injected post-disposal invalidate failure")

    monkeypatch.setattr(SAConnection, "invalidate", raising_invalidate)

    result = client.execute("data branch merge src into dst")
    assert result is not None  # outcome preserved even though every invalidate raised
    assert discard_calls  # the engine's auto-invalidation ran through the wrapper

    # the mutated connection was discarded: the next checkout is recreated
    with engine.connect() as checked:
        assert checked.exec_driver_sql("SELECT 1") is not None
    assert len(created) == 2
    engine.dispose()


class _AsyncFakeCursor:
    """Only DBAPI IO is fake; SQLAlchemy's async adapter and pool are real."""

    def __init__(self, raw):
        self.cursor = _FakeCursor(raw)

    def __getattr__(self, name):
        return getattr(self.cursor, name)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        await self.close()

    def __await__(self):
        return self.__aenter__().__await__()

    async def execute(self, sql, args=None):
        return self.cursor.execute(sql, args)

    async def fetchone(self):
        return self.cursor.fetchone()

    async def fetchall(self):
        return self.cursor.fetchall()

    async def close(self):
        self.cursor.close()


class _AsyncFakeConnection(_FakeDbapiConnection):
    def cursor(self, *args):
        return _AsyncFakeCursor(self)

    async def autocommit(self, value):
        self.autocommit_state = "1" if value else "0"

    def get_autocommit(self):
        return self.autocommit_state == "1"

    async def commit(self):
        pass

    async def rollback(self):
        self.rollback_calls += 1

    async def ensure_closed(self):
        self.close()


@pytest.fixture(params=["legacy", "future", "async"])
def pooled_client(request, monkeypatch):
    """One-slot pools exercise real sync/future/async cleanup and next reuse."""
    import aiomysql
    from sqlalchemy.ext.asyncio import create_async_engine

    created = []
    mode = request.param
    baseline = "0"
    if mode == "async":

        async def connect(*args, **kwargs):
            raw = _AsyncFakeConnection(autocommit=baseline)
            created.append(raw)
            return raw

        monkeypatch.setattr(aiomysql, "connect", connect)
        engine = create_async_engine("mysql+aiomysql://root:pw@fake/test", pool_size=1, max_overflow=0)
        client = AsyncClient.from_engine(engine, logger=Mock())
    else:

        def connect():
            raw = _FakeDbapiConnection(autocommit=baseline)
            created.append(raw)
            return raw

        engine = sqlalchemy.create_engine(
            "mysql+pymysql://root:pw@fake/test",
            creator=connect,
            pool_size=1,
            max_overflow=0,
            **({"future": True} if mode == "future" else {}),
        )
        client = Client.from_engine(engine, logger=Mock())
    return client, engine, created


async def _pooled_execute(client, sql):
    if isinstance(client, AsyncClient):
        return await client.execute(sql)
    return client.execute(sql)


async def _dispose_pool(engine):
    from sqlalchemy.ext.asyncio import AsyncEngine

    if isinstance(engine, AsyncEngine):
        await engine.dispose()
    else:
        engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure_listener,outcome",
    [("invalidate", "success"), ("invalidate", "sql_error")]
    + [("detach", outcome) for outcome in ("success", "sql_error", "cancel_merge", "cancel_restore", "cancel_applied")],
)
async def test_unrestorable_pool_connection_is_terminated(pooled_client, outcome, failure_listener):
    import asyncio

    from sqlalchemy import event

    client, engine, created = pooled_client
    owner = getattr(engine, "sync_engine", engine)
    primary = RuntimeError("original statement failure")
    cancel = asyncio.CancelledError("original cancellation")

    def fail_restore(conn, cursor, statement, *args):
        if statement == "SET autocommit = 0":
            if outcome == "cancel_applied":
                created[0].autocommit_state = "0"
            if outcome in ("cancel_restore", "cancel_applied"):
                raise cancel
            raise RuntimeError("restore failed before applying SET")
        if statement.startswith("data branch"):
            if outcome == "sql_error":
                raise primary
            if outcome == "cancel_merge":
                raise cancel

    def fail_invalidate(*args):
        # Invalidate fails before removal on SA1.4; detach fails after removal.
        # Cancellation plus a raising engine-internal invalidate callback is
        # SQLAlchemy's outcome, before the SDK receives control (SA2.1).
        raise RuntimeError("pool listener failed")

    event.listen(owner, "before_cursor_execute", fail_restore)
    event.listen(owner, failure_listener, fail_invalidate)
    try:
        if outcome == "success":
            assert await _pooled_execute(client, "data branch merge src into dst") is not None
        elif outcome == "sql_error":
            with pytest.raises(Exception, match="original statement failure"):
                await _pooled_execute(client, "data branch merge src into dst")
        else:
            with pytest.raises(asyncio.CancelledError) as caught:
                await _pooled_execute(client, "data branch merge src into dst")
            if sys.version_info >= (3, 11):
                assert caught.value is cancel
            # On Python <3.11 asyncio converts a coroutine-raised
            # CancelledError into a fresh bare instance at the task
            # cancellation state, so instance identity and message are lost
            # below the SDK; the type and the pool contract below are the
            # portable guarantees.
        assert created[0].close_calls == 1
        assert owner.pool.checkedout() == 0
        result = await _pooled_execute(client, "SELECT @@autocommit")
        assert result.rows[0][0] == "0"
        assert len(created) == 2
    finally:
        event.remove(owner, failure_listener, fail_invalidate)
        await _dispose_pool(engine)


@pytest.mark.asyncio
@pytest.mark.parametrize("pooled_client", ["async"], indirect=True)
@pytest.mark.parametrize("applied", [False, True])
async def test_task_cancellation_during_real_restore(pooled_client, monkeypatch, applied):
    import asyncio

    client, engine, created = pooled_client
    restoring = asyncio.Event()
    release = asyncio.Event()
    execute = _AsyncFakeCursor.execute

    async def block_restore(self, sql, args=None):
        if sql == "SET autocommit = 0":
            if applied:
                await execute(self, sql, args)
            restoring.set()
            await release.wait()
        return await execute(self, sql, args)

    monkeypatch.setattr(_AsyncFakeCursor, "execute", block_restore)
    task = asyncio.create_task(_pooled_execute(client, "data branch merge src into dst"))
    try:
        await asyncio.wait_for(restoring.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert created[0].close_calls == 1
        assert engine.sync_engine.pool.checkedout() == 0
        result = await _pooled_execute(client, "SELECT @@autocommit")
        assert result.rows[0][0] == "0"
        assert len(created) == 2
    finally:
        release.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await _dispose_pool(engine)


@pytest.mark.asyncio
@pytest.mark.parametrize("baseline", ["0", "1"])
async def test_from_engine_branch_preserves_pool_baseline(pooled_client, baseline):
    client, engine, created = pooled_client
    try:
        # from_engine may already have connected for version detection.
        await _pooled_execute(client, "SELECT @@autocommit")
        created[0].autocommit_state = baseline
        assert await _pooled_execute(client, "data branch pick src into dst keys(1)") is not None
        assert await _pooled_execute(client, "data branch merge src into dst") is not None
        result = await _pooled_execute(client, "SELECT @@autocommit")
        assert result.rows[0][0] == baseline
        assert len(created) == 1
        assert created[0].close_calls == 0
        if baseline == "1":
            assert not any("SET autocommit" in sql for sql in created[0].executed)
        assert getattr(engine, "sync_engine", engine).pool.checkedout() == 0
    finally:
        await _dispose_pool(engine)


@pytest.mark.parametrize("statement_fails", [False, True])
@pytest.mark.parametrize("restore_interrupts", [False, True])
@pytest.mark.parametrize("discard_interrupts", [False, True])
def test_cleanup_preserves_primary_outcome(statement_fails, restore_interrupts, discard_interrupts):
    import asyncio

    engine, _, conn, _ = _sync_engine()
    primary = asyncio.CancelledError("statement cancelled")
    restore = asyncio.CancelledError("restore cancelled") if restore_interrupts else RuntimeError("restore failed")
    discard = BaseException("discard interrupted") if discard_interrupts else RuntimeError("detach listener failed")
    conn.detach.side_effect = discard

    def execute(sql):
        if sql == "SELECT @@autocommit":
            return Mock(scalar=Mock(return_value="0"))
        if sql == "SET autocommit = 0":
            raise restore
        if sql.startswith("data branch") and statement_fails:
            raise primary
        return Mock(returns_rows=False, rowcount=0)

    conn.exec_driver_sql.side_effect = execute
    client = Client(logger=Mock())
    client._engine = engine
    expected = (
        primary if statement_fails else restore if restore_interrupts else discard if discard_interrupts else None
    )
    if expected is None:
        assert client.execute("data branch merge src into dst") is not None
    else:
        with pytest.raises(type(expected)) as caught:
            client.execute("data branch merge src into dst")
        assert caught.value is expected
    conn.dialect.do_terminate.assert_called_once_with(conn.connection.dbapi_connection)
    conn.invalidate.assert_called_once_with()


def test_real_pool_restore_failure_with_raising_invalidate_listener_not_repooled():
    # Retain the author's DBAPI-level non-disconnect regression: unlike a
    # before-execute hook, error 1105 passes through engine error handling
    # without auto-invalidation. SDK cleanup must still remove and terminate
    # the connection despite an invalidate listener that would abort disposal.
    from sqlalchemy import event

    created = []
    engine = _pool_engine(created, autocommit="0", fail_restore_soft=True)

    @event.listens_for(engine, "invalidate")
    def raising_listener(dbapi_connection, connection_record, exception):
        raise RuntimeError("injected invalidate listener failure")

    client = Client(logger=Mock())
    client._engine = engine

    try:
        result = client.execute("data branch merge src into dst")
        assert result is not None
        assert created[0].close_calls == 1
        assert engine.pool.checkedout() == 0
        with engine.connect() as checked:
            assert checked.exec_driver_sql("SELECT @@autocommit").scalar() == "0"
        assert len(created) == 2
    finally:
        event.remove(engine, "invalidate", raising_listener)
        engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("probe_fails", [False, True])
async def test_mode_sensitive_pick_retains_execution_connection_and_autocommit(asynchronous, probe_fails, monkeypatch):
    from matrixone import _sql_literals
    from matrixone.exceptions import QueryError

    engine, _, connection, owner = _async_engine() if asynchronous else _sync_engine()
    commands = []
    if asynchronous:
        connection.exec_driver_sql = AsyncMock(side_effect=_async_result(commands))
        connection.run_sync = AsyncMock(side_effect=lambda fn: fn(connection.sync_connection))
    else:
        connection.exec_driver_sql.side_effect = _result(commands)

    def mode_probe(actual):
        assert actual is connection
        commands.append("mode probe")
        if probe_fails:
            raise RuntimeError("mode unavailable")
        return "NO_BACKSLASH_ESCAPES"

    monkeypatch.setattr(_sql_literals, "connection_sql_mode", mode_probe)
    client = AsyncClient(logger=Mock()) if asynchronous else Client(logger=Mock())
    client._engine = engine
    sql = "data branch pick src into dst keys('\\', ?)"

    async def execute():
        if asynchronous:
            return await client._execute(sql, (7,))
        return client.execute(sql, (7,))

    if probe_fails:
        with pytest.raises(QueryError, match="mode unavailable"):
            await execute()
        assert commands == ["SELECT @@autocommit", "mode probe"]
    else:
        await execute()
        assert commands == [
            "SELECT @@autocommit",
            "mode probe",
            "SET autocommit = 1",
            "data branch pick src into dst keys('\\', 7)",
            "SET autocommit = 0",
        ]
    engine.connect.assert_called_once_with()
    engine.begin.assert_not_called()
    if asynchronous:
        owner.__aexit__.assert_awaited_once()
    else:
        owner.__exit__.assert_called_once()


@pytest.mark.parametrize(
    'sql',
    [
        'ALTER TABLE t ADD COLUMN n INT',
        '/* trace */ ALTER /*x*/ TABLE t ADD COLUMN n INT',
        'TRUNCATE TABLE t',
        'TRUNCATE t',
        'TRUNCATE `quoted-table`',
    ],
)
def test_table_ddl_classification(sql):
    from sqlalchemy import text
    from sqlalchemy.schema import DDL

    assert is_non_transactional_statement(sql)
    assert is_non_transactional_statement(text(sql))
    assert is_non_transactional_statement(DDL(sql))


def test_typed_ddl_retains_sqlalchemy_execution_and_restores_autocommit():
    from sqlalchemy import text

    engine, _, connection, _ = _sync_engine()
    commands = []
    connection.exec_driver_sql.side_effect = _result(commands)
    result = Mock(returns_rows=False, rowcount=0)
    connection.execute.return_value = result
    client = Client()
    client._engine = engine
    stmt = text('ALTER TABLE t ADD COLUMN n INT DEFAULT :value')
    client.execute(stmt, {'value': 7})
    connection.execute.assert_called_once_with(stmt, {'value': 7})
    assert commands == ['SELECT @@autocommit', 'SET autocommit = 1', 'SET autocommit = 0']


@pytest.mark.asyncio
async def test_async_typed_ddl_keeps_binding_and_restores_autocommit():
    from sqlalchemy import text

    engine, _, connection, _ = _async_engine()
    commands = []
    connection.exec_driver_sql = AsyncMock(side_effect=_async_result(commands))
    connection.execute = AsyncMock(return_value=Mock(returns_rows=False, rowcount=0))
    client = AsyncClient()
    client._engine = engine
    stmt = text('ALTER TABLE t ADD COLUMN n INT DEFAULT :value')
    await client._execute(stmt, {'value': 7})
    connection.execute.assert_awaited_once_with(stmt, {'value': 7})
    assert commands == ['SELECT @@autocommit', 'SET autocommit = 1', 'SET autocommit = 0']


@pytest.mark.parametrize(
    "sql",
    [
        "create sequence seq_01 as int start 30",
        "drop account trans_acc1",
    ],
)
def test_sync_sequence_and_account_sql_use_connect_not_begin(sql):
    engine, begin_conn, connect_conn, _ = _sync_engine()
    commands = []
    connect_conn.exec_driver_sql.side_effect = _result(commands, autocommit="1")
    client = Client(logger=Mock())
    client._engine = engine

    client.execute(sql)

    engine.connect.assert_called_once_with()
    engine.begin.assert_not_called()
    assert sql in commands
    assert "BEGIN" not in commands


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "sql",
    [
        "create sequence seq_01 as int start 30",
        "data branch pick t2 into t1 keys(4)",
    ],
)
async def test_async_non_transactional_sql_awaits_execution_options(sql):
    """#32572 P2: execution_options is a coroutine and must be awaited before SQL."""
    from unittest.mock import AsyncMock, MagicMock

    applied = {}

    async def set_options(**kwargs):
        applied.update(kwargs)
        return conn

    engine = MagicMock()
    connect_cm = MagicMock()
    conn = MagicMock()
    conn.execution_options = set_options
    result = MagicMock()
    result.scalar = MagicMock(return_value="1")
    result.returns_rows = False
    result.rowcount = 0
    conn.exec_driver_sql = AsyncMock(return_value=result)
    connect_cm.__aenter__ = AsyncMock(return_value=conn)
    connect_cm.__aexit__ = AsyncMock(return_value=None)
    engine.connect.return_value = connect_cm
    engine.begin = MagicMock()
    client = AsyncClient(logger=Mock())
    client._engine = engine
    await client.execute(sql)
    from matrixone._connection_options import STATEMENT_AUTOCOMMIT

    assert applied.get(STATEMENT_AUTOCOMMIT) is True
    engine.begin.assert_not_called()
    # first real SQL after options must not be BEGIN
    calls = [c.args[0] for c in conn.exec_driver_sql.await_args_list]
    assert "BEGIN" not in calls
    assert sql in calls


# ─── #32572: standalone execute() must not BEGIN for admin/DDL ───────────────

_ADMIN_OR_DDL_SQL = [
    "DROP SEQUENCE IF EXISTS bseq",
    "ALTER SEQUENCE bseq INCREMENT BY 2",
    "DROP USER IF EXISTS bu1",
    "CREATE USER bu1 IDENTIFIED BY '111'",
    "DROP ROLE IF EXISTS br1",
    "CREATE ROLE br1",
    "GRANT br1 TO bu1",
    "REVOKE br1 FROM bu1",
    "ALTER USER bu1 IDENTIFIED BY '222'",
    "CREATE SNAPSHOT bsn FOR ACCOUNT sys",
    "DROP SNAPSHOT bsn",
    "CREATE PUBLICATION bpub DATABASE bpd ACCOUNT ALL",
    "DROP PUBLICATION bpub",
    "CREATE STAGE bstg URL='file:///tmp/'",
    "DROP STAGE bstg",
    "CREATE PITR bpitr FOR ACCOUNT sys RANGE 1 \"d\"",
    "DROP PITR bpitr",
    "CREATE TABLE bt1 (id INT)",
    "CREATE DATABASE bat_db",
]


@pytest.mark.parametrize("sql", _ADMIN_OR_DDL_SQL)
def test_sync_admin_ddl_uses_connect_not_begin(sql):
    """Default execute() must not start a server transaction for DDL/DCL."""
    engine, begin_conn, connect_conn, _ = _sync_engine()
    commands = []
    connect_conn.exec_driver_sql.side_effect = _result(commands, autocommit="1")
    client = Client(logger=Mock())
    client._engine = engine

    client.execute(sql)

    engine.connect.assert_called_once_with()
    engine.begin.assert_not_called()
    assert sql in commands
    assert "BEGIN" not in commands


@pytest.mark.asyncio
@pytest.mark.parametrize("sql", _ADMIN_OR_DDL_SQL[:6] + ["GRANT br1 TO bu1", "CREATE SNAPSHOT bsn FOR ACCOUNT sys"])
async def test_async_admin_ddl_uses_connect_not_begin(sql):
    engine, begin_conn, connect_conn, _ = _async_engine()
    commands = []
    connect_conn.exec_driver_sql = AsyncMock(side_effect=_async_result(commands))
    client = AsyncClient(logger=Mock())
    client._engine = engine

    await client.execute(sql)

    engine.connect.assert_called_once_with()
    engine.begin.assert_not_called()
    assert sql in commands
    assert "BEGIN" not in commands


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SET @probe = 1, autocommit = 1", True),
        ("set autocommit = 0, @probe = 1", True),
        ("SET NAMES utf8mb4, autocommit = 1", True),
        ("SET `autocommit` = 1", True),
        ("SET @@session.`AUTOCOMMIT` = 1", True),
        ("SET @x = (1, 2), @@session.autocommit := 1", True),
        ("SET @x = 1, /* c */ LOCAL autocommit = 1", True),
        ("SET @x = 'a, autocommit = 1'", False),
        ("SET @x = \"it\"\"s, autocommit = 1\"", False),
        ("SET @x = f(1, autocommit), @y = 2", False),
        ("SET GLOBAL autocommit = 1, @x = 1", False),
        ("SET @probe = 1, @autocommit = 1", False),
        ("SET @probe = 1; SET autocommit = 1", False),
    ],
)
def test_sets_session_autocommit_checks_every_assignment(sql, expected):
    """#32572 P2: SET lists may assign autocommit after other variables."""
    from matrixone._utils import sets_session_autocommit

    assert sets_session_autocommit(sql) is expected

@pytest.mark.asyncio
@pytest.mark.parametrize("pooled_client", ["sync", "async"], indirect=True)
async def test_show_variables_preserves_autocommit(pooled_client):
    client, engine, created = pooled_client
    try:
        await _pooled_execute(client, "SHOW VARIABLES LIKE 'autocommit'")
        assert "SET autocommit = 1" not in created[0].executed
    finally:
        await _dispose_pool(engine)
