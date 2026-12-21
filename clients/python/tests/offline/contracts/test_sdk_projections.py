# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Exercise physical result slots against an actual SQL cursor."""

from contextlib import closing

import pytest
import sqlalchemy as sa
from sqlalchemy.orm import column_property, declarative_base, sessionmaker

from matrixone import AsyncClient, AsyncSession, Client, Session
from matrixone.client import Session as ClientSession
from matrixone.orm import Query
from matrixone.sqlalchemy_ext import VectorColumn, Vectorf32, most_similar, within_distance


class PlusOne(sa.TypeDecorator):
    impl = sa.Integer
    cache_ok = True

    def process_result_value(self, value, dialect):
        return value + 1


class Item(declarative_base()):
    __tablename__ = 'items'
    id = sa.Column(sa.Integer, primary_key=True)
    n = sa.Column(sa.Integer)
    text = sa.Column(sa.String)
    doubled = column_property(n * 2)
    description = column_property(sa.literal('foo'))


class Partial(declarative_base()):
    __table__ = Item.__table__
    __mapper_args__ = {'exclude_properties': ['n']}
    key = Item.__table__.c.id
    label = Item.__table__.c.text


@pytest.fixture
def client():
    engine = sa.create_engine('sqlite://')
    client = Client()
    client._engine = engine
    try:
        with engine.begin() as conn:
            Item.__table__.create(conn)
            conn.execute(Item.__table__.insert().values(id=1, n=4, text='red'))
        yield client
    finally:
        engine.dispose()


def test_legacy_query_skips_excluded_columns(client):
    query = Query(Partial, client).filter_by(key=1)
    for row in [query.first(), query.all()[0], query.select('text', 'id').one()]:
        assert (row.key, row.label) == (1, 'red')
        assert not hasattr(row, 'n')


@pytest.mark.asyncio
@pytest.mark.parametrize('asynchronous', [False, True])
async def test_mapped_projections_and_wildcard_slots(client, asynchronous):
    async def execute(*args, **kwargs):
        return client.execute(*args, **kwargs)

    owner = client
    if asynchronous:
        owner = AsyncClient()
        owner.execute = execute

    async def first(query):
        return await query.first() if asynchronous else query.first()

    item = await first(owner.query(Item))
    assert (item.id, item.n, item.doubled, item.description) == (1, 4, 8, 'foo')
    projected = await first(owner.query(Item.id, Item.doubled, Item.description.label('note')))
    assert projected.doubled == projected[1] == 8
    assert projected.note == 'foo'
    score = sa.type_coerce(Item.id + 10, PlusOne).label('score')
    for fields, slot in [(('items.*', score), 3), ((score, '*'), 0), ((Item.id.label('k'), '*', score), 4)]:
        row = await first(owner.query(Item).select(*fields))
        assert (row.id, row.n, row.text) == (1, 4, 'red')
        assert row.score == row[slot] == 12


@pytest.mark.parametrize('session_cls', [Session, ClientSession])
def test_expiration_settings_and_session_factory(session_cls):
    client = Client()
    with session_cls(client=client) as session:
        assert session.expire_on_commit is False
    for flag in (True, False):
        with sessionmaker(class_=session_cls, client=client, expire_on_commit=flag)() as session:
            assert session.expire_on_commit is flag
    with sessionmaker(class_=session_cls, client=client)() as session:
        assert session.expire_on_commit is True


@pytest.mark.asyncio
async def test_async_session_factory():
    client = AsyncClient()
    async with AsyncSession(client=client) as session:
        assert session.sync_session.expire_on_commit is False
    # SQLAlchemy 1.4 uses sessionmaker for both session types.
    factory = getattr(sa.ext.asyncio, 'async_sessionmaker', sessionmaker)
    for flag in (True, False):
        async with factory(class_=AsyncSession, client=client, expire_on_commit=flag)() as session:
            assert session.sync_session.expire_on_commit is flag


def test_inner_product_is_a_distance():
    import sqlite3

    table = sa.Table('docs', sa.MetaData(), sa.Column('id', sa.Integer), VectorColumn('v', Vectorf32(2)))
    v, q = table.c.v, [1, 0]
    with closing(sqlite3.connect(':memory:')) as db:
        # Negative dot product with [1, 0] depends only on the first coordinate.
        db.create_function('inner_product', 2, lambda x, _: -x)
        db.execute('CREATE TABLE docs(id INTEGER, v INTEGER)')
        db.execute('INSERT INTO docs VALUES (1,2),(2,1),(3,0),(4,-1)')
        for order in (v.most_similar(q, 'inner_product'), most_similar(v, q, 'inner_product')):
            stmt = sa.select(table.c.id).order_by(order).limit(2)
            assert db.execute(str(stmt.compile(compile_kwargs={'literal_binds': True}))).fetchall() == [(1,), (2,)]
        for pred in (v.within_distance(q, -1, 'inner_product'), within_distance(v, q, -1, 'inner_product')):
            stmt = sa.select(table.c.id).where(pred)
            assert db.execute(str(stmt.compile(compile_kwargs={'literal_binds': True}))).fetchall() == [(1,)]


@pytest.mark.parametrize('suffix', ['', ' -- availability'])
def test_distance_bound_applies_to_each_alternative(suffix):
    import sqlite3
    from matrixone.vector_manager import _VectorManagerBase

    with closing(sqlite3.connect(':memory:')) as db:
        db.create_function('l2_distance', 2, lambda x, _: abs(x))
        db.execute('CREATE TABLE docs(id INTEGER, v INTEGER)')
        db.execute('INSERT INTO docs VALUES (1,3),(2,1),(3,0)')
        sql = _VectorManagerBase._build_range_search_sql('docs', 'v', [0], 1, ['id'], 'id=1 OR id=2' + suffix)
        assert db.execute(sql).fetchall() == [(2, 1)]
