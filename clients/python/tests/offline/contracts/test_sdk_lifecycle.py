# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
import asyncio
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession as SAAsyncSession, create_async_engine
from sqlalchemy.orm import declarative_base

from matrixone import AsyncClient, Client
from matrixone.async_client import AsyncResultSet
from matrixone.client import ResultSet, Session as ClientSession
from matrixone.session import AsyncSession, Session


@pytest.mark.parametrize('result_type', [ResultSet, AsyncResultSet])
def test_cursor_consumers_share_position(result_type):
    rows = result_type(['id'], [(1,), (2,), (3,), (4,)])
    assert rows.fetchone() == (1,)
    iterator = iter(rows)
    assert next(iterator) == (2,)
    assert rows.fetchmany(1) == [(3,)]
    assert list(rows) == [(4,)]
    assert list(iterator) == rows.fetchall() == list(rows) == []


def model(base):
    class Item(base):
        __tablename__ = 'order'
        id = sa.Column(sa.Integer, primary_key=True)
        value = sa.Column('stored', sa.Integer)

    return Item


@pytest.mark.parametrize('explicit', [False, True])
def test_metadata_lifecycle(explicit):
    client = Client()
    client._engine = sa.create_engine('sqlite://')
    base = declarative_base() if explicit else client.Base
    model(base)
    args = (base,) if explicit else ()
    assert base is not Client().Base
    assert client.create_all(*args) is client
    assert sa.inspect(client._engine).has_table('order')
    assert client.drop_all(*args) is client
    assert not sa.inspect(client._engine).has_table('order')
    client.drop_all(*args)
    client._engine.dispose()


def test_drop_failure_is_visible():
    client = Client()
    client._engine = sa.create_engine('sqlite://')
    base = declarative_base()
    model(base)
    client.create_all(base)

    @sa.event.listens_for(client._engine, 'before_cursor_execute')
    def reject_drop(conn, cursor, statement, *args):
        if statement.strip().startswith('DROP'):
            raise RuntimeError('drop rejected')

    with pytest.raises(RuntimeError, match='drop rejected'):
        client.drop_all(base)
    client._engine.dispose()


def test_session_identity_and_commit():
    client = Client()
    client._engine = sa.create_engine('sqlite://')
    base = declarative_base()
    item = model(base)
    client.create_all(base)
    with client._engine.begin() as conn:
        conn.execute(item.__table__.insert(), {'id': 1, 'stored': 10})
    with client.session() as session:
        obj = session.query(item).filter_by(id=1).first()
        assert sa.inspect(obj).persistent and sa.orm.object_session(obj) is session
        obj.value = 77
        assert obj in session.dirty and session.identity_map[sa.inspect(obj).key] is obj
        assert session.query(item).one() is obj
        assert obj.value == 77
    with Session(bind=client._engine, client=client) as session:
        obj = session.query(item).all()[0]
        assert obj is session.execute(sa.select(item)).scalar_one()
        assert obj.value == 77
        assert session.query(item.value).first()[0] == 77
        obj.value = 99
        session.rollback()
        assert session.query(item).first().value == 77
    client._engine.dispose()


@pytest.mark.asyncio
async def test_async_lifecycle():
    client = AsyncClient()
    client._engine = create_async_engine('sqlite+aiosqlite://')
    try:
        item = model(client.Base)
        await client.create_all()
        async with client.session() as session:
            session.add(item(id=1, value=10))
        async with client.session() as session:
            obj = await session.query(item).filter_by(id=1).first()
            assert sa.inspect(obj).persistent
            assert sa.inspect(obj).session is session.sync_session
            obj.value = 77
            assert obj in session.dirty and session.identity_map[sa.inspect(obj).key] is obj
        async with client.session() as session:
            assert (await session.execute(sa.select(item.value))).scalar_one() == 77
        await client.drop_all()
        async with client._engine.connect() as conn:
            assert not await conn.run_sync(lambda c: sa.inspect(c).has_table('order'))
    finally:
        await client._engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize('statement', ['SELECT 1', sa.select(1), None])
async def test_async_session_deadline_cancels_operation(monkeypatch, statement):
    stopped = asyncio.Event()

    async def blocked(*args, **kwargs):
        try:
            await asyncio.sleep(1)
        finally:
            stopped.set()

    client = AsyncClient(query_timeout=0.03)
    async with AsyncSession(client=client) as session:
        monkeypatch.setattr(SAAsyncSession, 'execute', blocked)
        monkeypatch.setattr(session, 'connection', blocked)
        with pytest.raises(asyncio.TimeoutError):
            if statement is None:
                await session.execute_driver('SELECT 1')
            else:
                await session.execute(statement)
        assert stopped.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize('owner', ['client', 'session', 'driver'])
async def test_cancel_at_statement_completion_stops_caller(monkeypatch, owner):
    """A completed driver operation must not consume its caller's cancellation."""
    client = AsyncClient(query_timeout=10)

    async def complete(*args, **kwargs):
        caller.cancel()
        return SimpleNamespace(returns_rows=True)

    async with AsyncSession(client=client) as session:
        monkeypatch.setattr(client, '_execute', complete)
        monkeypatch.setattr(SAAsyncSession, 'execute', complete)

        async def connection():
            return SimpleNamespace(exec_driver_sql=complete)

        monkeypatch.setattr(session, 'connection', connection)

        async def run():
            execute = {'client': client.execute, 'session': session.execute, 'driver': session.execute_driver}[owner]
            await execute('SELECT 1')
            await asyncio.sleep(0)
            pytest.fail("caller continued after cancellation")

        caller = asyncio.create_task(run())
        with pytest.raises(asyncio.CancelledError):
            await caller


@pytest.mark.asyncio
@pytest.mark.parametrize("mixed", [False, True])
async def test_full_model_loads_deferred_columns_without_lazy_io(mixed):
    client = AsyncClient()
    client._engine = create_async_engine('sqlite+aiosqlite://')

    class Document(client.Base):
        __tablename__ = 'documents'
        id = sa.Column(sa.Integer, primary_key=True)
        body = sa.orm.deferred(sa.Column('content', sa.String))

    try:
        await client.create_all()
        async with client.session() as session:
            session.add(Document(id=1, body='original'))
        async with client.session() as session:
            obj = (await session.execute(sa.select(Document))).scalar_one()
            assert 'body' in sa.inspect(obj).unloaded
            if mixed:
                assert (await session.query("documents.*", Document).first())[-1] is obj
            else:
                assert await session.query(Document).first() is obj
            assert 'body' not in sa.inspect(obj).unloaded
            assert obj.body == 'original'
            obj.body = 'changed'
        async with client.session() as session:
            alias = sa.orm.aliased(Document)
            assert (await session.query(alias).first()).body == 'changed'
    finally:
        await client._engine.dispose()


@pytest.mark.asyncio
async def test_cancellation_at_last_write_prevents_context_commit(tmp_path):
    client = AsyncClient()
    client._engine = create_async_engine('sqlite+aiosqlite:///' + str(tmp_path / 'cancel.sqlite'))
    commits = []
    try:
        await client.execute('CREATE TABLE writes (id INTEGER PRIMARY KEY)')

        async def write():
            async with client.session() as session:
                sa.event.listen(session.sync_session, 'before_commit', commits.append)
                await session.execute('INSERT INTO writes VALUES (1)')
                asyncio.current_task().cancel()

        task = asyncio.create_task(write())
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not commits
        assert (await client.execute('SELECT count(*) FROM writes')).scalar() == 0
    finally:
        await client._engine.dispose()


@pytest.fixture(params=['model', 'alias', 'other_mapper', 'table', 'qualified', 'raw_alias'])
def bulk_target(request):
    def target(item):
        if request.param == 'alias':
            return sa.orm.aliased(item, name='target'), 'value'
        if request.param == 'other_mapper':
            return model(declarative_base()), 'value'
        if request.param == 'table':
            return '`order`', 'stored'
        if request.param == 'raw_alias':
            return '`order` AS dst', 'stored'
        if request.param == 'qualified':
            return 'main.`order`', 'stored'
        return item, 'value'

    return target


def test_session_bulk_write_order_and_rollback(bulk_target):
    client = Client()
    client._engine = sa.create_engine('sqlite://')
    item = model(client.Base)
    target, field = bulk_target(item)
    client.create_all()
    with client.session() as session:
        session.add_all([item(id=1, value=10), item(id=2, value=30)])
    with client.session() as session:
        obj = session.query(item).filter_by(id=1).one()
        other = session.query(item).filter_by(id=2).one()
        other.value = 31
        session.query(target).filter_by(id=1).update(**{field: 20}).execute()
        again = session.query(item).filter_by(id=1).one()
        assert again is obj and again.value == 20
        again.value += 1
    with client.session() as session:
        obj = session.get(item, 1)
        assert obj.value == 21 and session.get(item, 2).value == 31
        session.query(target).filter_by(id=1).delete()
        assert session.get(item, 1) is None
        session.rollback()
        assert session.get(item, 1).value == 21
    client._engine.dispose()


@pytest.mark.asyncio
async def test_async_session_bulk_write_order(bulk_target):
    client = AsyncClient()
    client._engine = create_async_engine('sqlite+aiosqlite://')
    item = model(client.Base)
    target, field = bulk_target(item)
    try:
        await client.create_all()
        async with client.session() as session:
            obj = item(id=1, value=10)
            session.add(obj)
            await session.query(target).filter_by(id=1).update(**{field: 20}).execute()
            again = await session.query(item).first()
            assert again is obj and again.value == 20
            again.value += 1
        async with client.session() as session:
            obj = await session.get(item, 1)
            assert obj.value == 21
            await session.query(target).filter_by(id=1).delete()
            assert await session.get(item, 1) is None
    finally:
        await client._engine.dispose()


def test_bulk_write_distinguishes_explicit_schemas():
    client = Client()
    client._engine = sa.create_engine('sqlite://')

    class Main(client.Base):
        __tablename__ = 'items'
        __table_args__ = {'schema': 'main'}
        id = sa.Column(sa.Integer, primary_key=True)
        value = sa.Column(sa.Integer)

    class Aux(client.Base):
        __tablename__ = 'items'
        __table_args__ = {'schema': 'aux'}
        id = sa.Column(sa.Integer, primary_key=True)
        value = sa.Column(sa.Integer)

    with client._engine.begin() as conn:
        conn.exec_driver_sql("ATTACH DATABASE ':memory:' AS aux")
    client.create_all()
    with client.session() as session:
        main, aux = Main(id=1, value=1), Aux(id=1, value=2)
        session.add_all([main, aux])
        session.query('aux.items').update(value=3).execute()
        assert not sa.inspect(main).expired
        assert sa.inspect(aux).expired
        assert (main.value, aux.value) == (1, 3)
    client._engine.dispose()


@pytest.mark.parametrize('factory', [Session, ClientSession])
def test_session_database_switch_guard(factory):
    client = Client()
    item = model(client.Base)
    engine = sa.create_engine('sqlite://')
    client.Base.metadata.create_all(engine)
    with factory(bind=engine, client=client) as session:
        obj = item(id=1, value=10)
        session.add(obj)
        with pytest.raises(ValueError, match='USE'):
            session.execute('/* comment */ uSe other')
        assert sa.inspect(obj).pending
        session.flush()
        with pytest.raises(ValueError, match='USE'):
            session.execute(sa.text('USE other'))
        with pytest.raises(ValueError, match='USE'):
            session.execute_driver('-- comment\n USE other')
        assert session.execute("SELECT 'USE other'").scalar() == 'USE other'
    engine.dispose()


@pytest.mark.parametrize('autoflush', [True, False])
def test_session_read_autoflush(autoflush):
    client = Client()
    client._engine = sa.create_engine('sqlite://')
    item = model(client.Base)
    client.create_all()
    with client.session() as session:
        obj = item(id=1, value=10)
        session.add(obj)
        session.flush()
        session.autoflush = autoflush
        obj.value = 73
        with session.no_autoflush:
            assert session.query(item.value).scalar() == 10
            assert session.query(item).filter_by(value=73).count() == 0
        assert session.query(item.value).scalar() == (73 if autoflush else 10)
        obj.value = 74
        assert session.query(item).filter_by(value=74).count() == int(autoflush)
        obj.value = 75
        assert session.query(item.value).first()[0] == (75 if autoflush else 10)
    client._engine.dispose()


@pytest.mark.asyncio
async def test_async_session_database_and_read_boundary():
    client = AsyncClient()
    client._engine = create_async_engine('sqlite+aiosqlite://')
    item = model(client.Base)
    try:
        await client.create_all()
        async with client.session() as session:
            obj = item(id=1, value=10)
            session.add(obj)
            with pytest.raises(ValueError, match='USE'):
                await session.execute('USE other')
            assert sa.inspect(obj).pending
            await session.flush()
            obj.value = 73
            with pytest.raises(ValueError, match='USE'):
                await session.execute_driver('USE other')
            with session.no_autoflush:
                assert await session.query(item.value).scalar() == 10
            assert await session.query(item.value).scalar() == 73
            obj.value = 74
            assert await session.query(item).filter_by(value=74).count() == 1
    finally:
        await client._engine.dispose()


def test_database_guard_follows_transaction_and_releases_borrowed_connection():
    client = Client()
    engine = sa.create_engine('sqlite://')
    item = model(client.Base)
    client.Base.metadata.create_all(engine)
    with engine.connect() as conn:
        with ClientSession(bind=conn, client=client) as session:
            for _ in range(2):
                session.connection()
                session.add(item(id=1, value=10))
                with pytest.raises(ValueError, match='USE'):
                    conn.exec_driver_sql('USE other')
                session.rollback()
                # SQLite itself rejects USE. The completed transaction's
                # listener must no longer intercept this borrowed connection.
                session.add(item(id=2, value=20))
                with pytest.raises(sa.exc.OperationalError):
                    conn.exec_driver_sql('USE other')
                session.rollback()
                if hasattr(conn, 'rollback'):
                    conn.rollback()
    engine.dispose()


@pytest.mark.parametrize('factory', [ClientSession, Session])
def test_query_during_flush_does_not_reenter_flush(factory):
    client = Client()
    engine = sa.create_engine('sqlite://')
    item = model(client.Base)
    client.Base.metadata.create_all(engine)
    with factory(bind=engine, client=client) as session:
        observed = []

        @sa.event.listens_for(session, 'before_flush')
        def validate(owner, context, instances):
            observed.append(owner.query(item).count())

        session.add(item(id=1, value=10))
        session.commit()
        assert observed == [0]
        assert session.query(item).count() == 1
    engine.dispose()


@pytest.mark.parametrize('operation', ['update', 'delete'])
def test_bulk_writes_explicitly_flush_even_inside_no_autoflush(operation):
    client = Client()
    client._engine = sa.create_engine('sqlite://')
    item = model(client.Base)
    client.create_all()
    with client.session() as session:
        kept = item(id=1, value=10)
        session.add(kept)
        session.flush()
        kept.value = 11
        with session.no_autoflush:
            session.add(item(id=2, value=50))
            query = session.query(item).filter_by(id=2)
            result = query.update(value=99).execute() if operation == 'update' else query.delete()
            assert result.rowcount == 1
            assert not session.new
    with client.session() as session:
        assert session.get(item, 1).value == 11
        changed = session.get(item, 2)
        assert (changed.value if changed else None) == (99 if operation == 'update' else None)
    client._engine.dispose()
