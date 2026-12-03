"""Online regressions for the #32572 review on 596a7e76 (review 6143674081).

These run against a real MatrixOne frontend:
- a Session joining a caller-owned Connection must not send BEGIN over the
  caller's server transaction (MatrixOne would commit it);
- sessionmaker on the SDK engine keeps server transactions after dispose();
- an adopted AUTOCOMMIT engine keeps the caller's Session semantics;
- an explicit SET autocommit through Client.execute() is not undone.
"""

import uuid

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session, sessionmaker

from matrixone import AsyncClient, Client
from matrixone.config import get_connection_params

pytestmark = pytest.mark.online


def _params():
    host, port, user, password, _database = get_connection_params()
    return host, port, user, password


@pytest.fixture
def table():
    host, port, user, password = _params()
    database = "pr32572_" + uuid.uuid4().hex[:8]
    admin = Client()
    admin.connect(host=host, port=port, user=user, password=password, database="mo_catalog")
    admin.execute(f"CREATE DATABASE {database}")
    admin.disconnect()
    client = Client(pool_size=1, max_overflow=0)
    client.connect(host=host, port=port, user=user, password=password, database=database)
    client.execute("CREATE TABLE t (id INT PRIMARY KEY)")
    yield client, database
    client.execute(f"DROP DATABASE IF EXISTS {database}")
    client.disconnect()


def _count(client):
    return client.execute("SELECT COUNT(*) FROM t").fetchall()[0][0]


def test_session_joining_caller_transaction_does_not_commit_it(table):
    client, database = table
    host, port, user, password = _params()
    owner = Client(pool_size=1, max_overflow=0)
    owner.connect(host=host, port=port, user=user, password=password, database=database, auto_commit=False)
    try:
        engine = owner.get_sqlalchemy_engine()
        with engine.connect() as conn:
            trans = conn.begin()
            conn.exec_driver_sql("INSERT INTO t VALUES (1)")
            # A result set after the write leaves the driver's cached status stale.
            conn.exec_driver_sql("SELECT id FROM t").fetchall()
            session = Session(bind=conn)
            session.execute(text("INSERT INTO t VALUES (2)"))
            session.flush()
            trans.rollback()
            session.close()
    finally:
        owner.disconnect()
    assert _count(client) == 0


def test_sessionmaker_keeps_server_transactions_after_dispose(table):
    client, _ = table
    engine = client.get_sqlalchemy_engine()
    make_session = sessionmaker(bind=engine)
    engine.dispose()
    session = make_session()
    session.execute(text("INSERT INTO t VALUES (3)"))
    session.rollback()
    session.close()
    assert _count(client) == 0


def test_adopted_autocommit_engine_keeps_caller_session_semantics(table):
    # Plain SQLAlchemy on MatrixOne decides what happens to this write; the
    # SDK must not add a server BEGIN to Sessions of an engine it adopted.
    client, database = table
    host, port, user, password = _params()
    engine = create_engine(
        f"mysql+pymysql://{user}:{password}@{host}:{port}/{database}", isolation_level="AUTOCOMMIT"
    )
    sent = []
    event.listen(engine, "before_cursor_execute", lambda c, cur, stmt, *a: sent.append(stmt.strip().upper()))
    try:
        Client.from_engine(engine).get_sqlalchemy_engine()
        session = Session(bind=engine)
        session.execute(text("INSERT INTO t VALUES (4)"))
        session.close()
    finally:
        engine.dispose()
    assert "BEGIN" not in sent


@pytest.mark.parametrize("statement", ["SET autocommit = 1", "SET /* trace */ autocommit = 1", "SET `autocommit` = 1", text("SET autocommit = :mode")])
def test_explicit_set_autocommit_is_not_restored(table, statement):
    client, _ = table
    client.execute("SET autocommit = 0")
    assert str(client.execute("SELECT @@autocommit").fetchall()[0][0]) in ("0", "OFF", "off")
    assert str(client.execute("SHOW VARIABLES LIKE 'autocommit'").fetchall()[0][1]).lower() in ("0", "off")
    client.execute(statement, {"mode": 1} if not isinstance(statement, str) else None)
    assert str(client.execute("SELECT @@autocommit").fetchall()[0][0]) in ("1", "ON", "on")


@pytest.mark.asyncio
@pytest.mark.parametrize("statement", ["SET autocommit = 1", "SET /* trace */ autocommit = 1", "SET `autocommit` = 1", text("SET autocommit = :mode")])
async def test_async_explicit_set_autocommit_is_not_restored(table, statement):
    _, database = table
    host, port, user, password = _params()
    client = AsyncClient(pool_size=1, max_overflow=0)
    await client.connect(host=host, port=port, user=user, password=password, database=database)
    try:
        await client.execute("SET autocommit = 0")
        shown = await client.execute("SHOW SESSION VARIABLES LIKE 'autocommit'")
        assert str(shown.fetchall()[0][1]).lower() in ("0", "off")
        await client.execute(statement, {"mode": 1} if not isinstance(statement, str) else None)
        rows = (await client.execute("SELECT @@autocommit")).fetchall()
        assert str(rows[0][0]) in ("1", "ON", "on")
    finally:
        await client.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("active", [False, True])
async def test_async_borrowed_control_fully_rollback(table, active):
    from inspect import signature
    from sqlalchemy.ext.asyncio import AsyncSession

    if "join_transaction_mode" not in signature(Session).parameters:
        pytest.skip("join_transaction_mode requires SQLAlchemy 2")
    observer, database = table
    host, port, user, password = _params()
    client = AsyncClient(pool_size=1, max_overflow=0)
    await client.connect(host=host, port=port, user=user, password=password, database=database)
    try:
        engine = client.get_sqlalchemy_engine()
        async with engine.connect() as conn:
            if active:
                await conn.exec_driver_sql("BEGIN")
                await conn.exec_driver_sql("INSERT INTO t VALUES (1)")
                await conn.exec_driver_sql("SELECT id FROM t")
            async with AsyncSession(bind=conn, join_transaction_mode="control_fully") as session:
                await session.execute(text("INSERT INTO t VALUES (2)"))
                await session.rollback()
        async with engine.connect() as reused:
            assert (await reused.exec_driver_sql("SELECT COUNT(*) FROM t")).scalar() == 0
        assert _count(observer) == 0
    finally:
        await client.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True])
@pytest.mark.parametrize(
    "mode, statement",
    [
        ("ANSI_QUOTES", 'SET "autocommit" = 1'),
        ("NO_BACKSLASH_ESCAPES", r"SET @x='\', autocommit = 1"),
    ],
)
async def test_sql_mode_autocommit_assignment(table, async_api, mode, statement):
    client, database = table
    if async_api:
        host, port, user, password = _params()
        client = AsyncClient(pool_size=1, max_overflow=0)
        await client.connect(host=host, port=port, user=user, password=password, database=database)

    async def execute(sql):
        return await client.execute(sql) if async_api else client.execute(sql)

    try:
        await execute(f"SET SESSION sql_mode='{mode}'")
        await execute("SET autocommit = 0")
        await execute(statement)
        rows = (await execute("SELECT @@autocommit")).fetchall()
        assert str(rows[0][0]).lower() in ("1", "on")
    finally:
        if async_api:
            await client.disconnect()
