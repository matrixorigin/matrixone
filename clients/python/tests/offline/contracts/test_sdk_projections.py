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


def test_legacy_aliases_preserve_mapped_attribute_names(client):
    row = Query(Partial, client).select('id AS key', 'text AS label', 'n').one()
    assert (row.key, row.label) == (1, 'red')
    assert not hasattr(row, 'n')


class Colliding(declarative_base()):
    __tablename__ = 'items'
    id = sa.Column(sa.Integer, primary_key=True)
    value = sa.Column('n', sa.Integer)
    n = column_property(value * 2)


def test_computed_key_can_match_a_different_physical_column(client):
    for model in (Colliding, sa.orm.aliased(Colliding)):
        row = client.query(model).one()
        assert (row.id, row.value, row.n) == (1, 4, 8)
        fields = (model.id, model.value, model.n)
        for query in (client.query(model).select(*fields), client.query(*fields)):
            projected = query.one()
            assert (projected.id, projected.value, projected.n) == tuple(projected) == (1, 4, 8)
        row = client.query(model.value).one()
        assert row.value == 4 and not hasattr(row, 'n')


def test_join_wildcards_use_their_own_column_types(client):
    class Typed(declarative_base()):
        __tablename__ = 'items'
        id = sa.Column(sa.Integer, primary_key=True)
        n = sa.Column(PlusOne)
        text = sa.Column(sa.String)

    other = sa.orm.aliased(Item, name='other')
    q = client.query(Typed).join(other, Typed.id == other.id)
    score = sa.type_coerce(other.n * 2, PlusOne).label('score')
    assert tuple(q.select('other.*', score).one()) == (1, 4, 'red', 9)
    assert tuple(q.select('items.*', score).one()) == (1, 5, 'red', 9)
    assert tuple(q.select('ITEMS.*', score).one()) == (1, 5, 'red', 9)
    assert tuple(q.select('*', score).one()) == (1, 5, 'red', 1, 4, 'red', 9)
    assert tuple(q.select('other.*', score, 'items.*').one()) == (1, 4, 'red', 9, 1, 5, 'red')


def test_excluded_name_can_be_an_explicit_alias(client):
    class Renamed(declarative_base()):
        __table__ = Item.__table__
        __mapper_args__ = {
            'exclude_properties': [Item.__table__.c.text],
            'properties': {'text': Item.__table__.c.n},
        }

    for fields in [('*',), ('id', 'n AS text'), ('id', 'n as `text`', 'text'), ('*', 'n AS text')]:
        row = Query(Renamed, client).select(*fields).one()
        assert (row.id, row.text) == (1, 4)


def test_computed_predicate_groups_boolean_logic_before_mutating(client):
    class Flags(declarative_base()):
        __table__ = Item.__table__
        active = column_property(sa.or_(Item.__table__.c.n == 4, Item.__table__.c.text == 'blue'))

    client.execute("INSERT INTO items VALUES (2,0,'blue'), (3,0,'red'), (4,NULL,'red')")
    assert [row.id for row in client.query(Flags).filter_by(active=None).all()] == [4]
    assert [row.id for row in client.query(Flags).filter_by(active=False).all()] == [3]
    client.query(Flags).filter_by(active=False).update(text='edited').execute()
    assert client.execute("SELECT id FROM items WHERE text='edited'").rows == [(3,)]
    client.query(Flags).filter_by(active=False).delete()
    assert client.execute('SELECT id FROM items ORDER BY id').rows == [(1,), (2,), (4,)]


@pytest.mark.parametrize('fragment', [
    "id AS k, n AS num",
    "coalesce(NULL, id) AS k, n /* , */ AS num",
    "CASE WHEN text = 'a,b' THEN 0 ELSE id END AS k, n AS num",
    "id AS k, n AS num -- , ignored\n",
])
def test_raw_fields_do_not_shift_typed_results(client, fragment):
    score = sa.type_coerce(Item.id + 10, PlusOne).label('score')
    for fields, expected in [
        (('*', score, fragment), (1, 4, 'red', 12, 1, 4)),
        ((fragment, score, 'items.*'), (1, 4, 12, 1, 4, 'red')),
        ((fragment, score), (1, 4, 12)),
    ]:
        row = client.query(Item).select(*fields).one()
        assert tuple(row) == expected
        assert (row.k, row.num, row.score) == (1, 4, 12)


def test_joined_star_preserves_raw_and_unmapped_columns(client):
    class Typed(declarative_base()):
        __tablename__ = 'items'
        id = sa.Column(sa.Integer, primary_key=True)
        n = sa.Column(PlusOne)
        text = sa.Column(sa.String)

    class Brief(declarative_base()):
        __tablename__ = 'notes'
        other_id = sa.Column(sa.Integer, primary_key=True)

    client.execute('CREATE TABLE notes(other_id INT PRIMARY KEY, note TEXT)')
    client.execute("INSERT INTO notes VALUES (1, 'plain')")
    for target in ('notes', Brief):
        query = client.query(Typed).join(target, 'items.id = notes.other_id')
        assert tuple(query.select('*').one()) == (1, 5, 'red', 1, 'plain')


def test_raw_wildcard_with_comments_and_commas(client):
    score = sa.type_coerce(Item.id + 10, PlusOne).label('score')
    row = client.query(Item).select("items.* /* , */, 'a,b' AS note", score).one()
    assert tuple(row) == (1, 4, 'red', 'a,b', 12)
    assert (row.note, row.score) == ('a,b', 12)


def test_backslash_in_raw_projection_does_not_shift_processor(client):
    score = sa.type_coerce(Item.id + 10, PlusOne).label('score')
    row = client.query(Item).select('*', score, r"'\' AS path, id AS k").one()
    assert (row.score, row.path, row.k) == (12, chr(92), 1)


@pytest.mark.parametrize('star', ['items . *', 'items. /* comment */ *', 'DISTINCT *', 'ALL items.*'])
def test_wildcard_spelling_preserves_processor_position(client, star):
    score = sa.type_coerce(Item.id + 10, PlusOne).label('score')
    assert tuple(client.query(Item).select(star, score).one()) == (1, 4, 'red', 12)


def test_projection_preserves_quoted_names_and_executable_comment_fields():
    from matrixone._projection import projection_fields

    assert projection_fields('db . items . *') == ['db.items.*']
    assert projection_fields('"a . b" . "items" . *') == ['"a . b"."items".*']
    assert projection_fields('/*!40101 id, n, */ items.*') == ['id', 'n', 'items.*']
    assert projection_fields('/*! DISTINCT */ *') == ['*']
    assert projection_fields("'/*!99999 a, */', *") == ["'/*!99999 a, */'", '*']
    with pytest.raises(ValueError, match='Version-dependent'):
        projection_fields('/*!80031 id, */ items.*')


def test_legacy_explicit_computed_alias_is_readable(client):
    for fields in [('id', 'n * 2 AS doubled'), ('*', 'n * 2 AS doubled')]:
        row = Query(Item, client).select(*fields).one()
        assert (row.id, row.doubled) == (1, 8)
    row = Query(Colliding, client).select('*', 'n * 2 AS n').one()
    assert (row.value, row.n) == (4, 8)
    assert Query(Colliding, client).select('*').one().n is None


def test_unknown_projection_width_cannot_shift_processors(client):
    from types import SimpleNamespace

    score = sa.type_coerce(Item.id + 10, PlusOne).label('score')
    result = SimpleNamespace(columns=['id', 'n', 'score'], rows=[(1, 4, 11)])
    with pytest.raises(ValueError, match='width'):
        client.query(Item).select('unknown_expansion', score)._materialize(result)


@pytest.mark.parametrize('alias', ['n * 2 n', 'n * 2 AS n', 'n * 2 /* label */ "n"', 'CAST(n*2 AS INT) n'])
def test_legacy_alias_syntax_does_not_change_storage_slot(client, alias):
    for fields in [('*', alias), (alias, '*'), ('id, n, ' + alias,)]:
        row = Query(Colliding, client).select(*fields).one()
        assert (row.id, row.value, row.n) == (1, 4, 8)


@pytest.mark.parametrize('alias', ['n*2 AS typo', 'n*2 typo'])
def test_legacy_unknown_alias_raises_instead_of_discarding_value(client, alias):
    with pytest.raises(ValueError, match='typo'):
        Query(Item, client).select('*', alias).one()


def test_legacy_renamed_physical_alias_keeps_its_mapper_key(client):
    row = Query(Partial, client).select('id AS id', 'text AS text').one()
    assert (row.key, row.label) == (1, 'red')


@pytest.mark.parametrize('field', ['n', '(n)', 'N', 'items.N', '(( items . "N" ))', '(/* keep */ n)'])
def test_legacy_grouping_and_case_preserve_physical_identity(client, field):
    row = Query(Colliding, client).select('id', field).one()
    assert (row.id, row.value, row.n) == (1, 4, None)
    partial = Query(Partial, client).select('id', field).one()
    assert partial.key == 1 and not hasattr(partial, 'n')


def test_legacy_column_lookup_rejects_unknown_and_ambiguous_names(client):
    class Mixed(declarative_base()):
        __tablename__ = 'mixed'
        id = sa.Column(sa.Integer, primary_key=True)
        first = sa.Column('Code', sa.Integer)
        second = sa.Column('CODE', sa.Integer)

    query = Query(Mixed, client)
    for name in ('Code', 'CODE'):
        assert query.select(name)._projection.attributes([name], Mixed, query._mapped_columns()) == [
            'first' if name == 'Code' else 'second'
        ]
    for name in ('code', 'missing'):
        with pytest.raises(ValueError, match='physical column'):
            query.select(name)._projection.attributes([name], Mixed, query._mapped_columns())


def test_qualified_wildcard_keeps_unrelated_raw_join_separate(client):
    from types import SimpleNamespace

    class Typed(declarative_base()):
        __tablename__ = 'items'
        id = sa.Column(sa.Integer, primary_key=True)
        n = sa.Column(PlusOne)
        text = sa.Column(sa.String)

    def project(target, star):
        query = client.query(Typed).join(target, 'items.id=rhs.id').select(star)
        return tuple(query._materialize(SimpleNamespace(columns=['id', 'n', 'text'], rows=[(1, 4, 'red')]))[0])

    assert project('main.notes AS rhs', 'main.items.*') == (1, 5, 'red')
    assert project('main.notes AS rhs', 'rhs.*') == (1, 4, 'red')
    assert project('other.items', 'other.items.*') == (1, 4, 'red')
    assert project('other.items', 'main.items.*') == (1, 5, 'red')
    with pytest.raises(ValueError, match='Ambiguous'):
        project('(SELECT 1 AS id) rhs', 'main.items.*')


def test_projection_parsed_once_across_executions(client, monkeypatch):
    from matrixone import _projection

    original = _projection.projection_fields
    calls = []

    def track(sql):
        calls.append(sql)
        return original(sql)

    monkeypatch.setattr(_projection, 'projection_fields', track)
    fragment = 'CAST(id AS INTEGER) AS `a b`, n AS a_b'
    query = client.query(Item).select('*', sa.type_coerce(Item.n, PlusOne).label('score'), fragment)
    for row in (query.first(), query.all()[0]):
        assert (row.score, getattr(row, 'a b'), row.a_b) == (5, 1, 4)
    assert calls == ['*', fragment]
    assert query.select(sa.func.sum(Item.n)).first().sum == 4


def test_implicit_labels_resolve_the_whole_rename_chain(client):
    from itertools import permutations

    class Chain(declarative_base()):
        __tablename__ = 'items'
        other = sa.Column('id', sa.Integer, primary_key=True)
        id = sa.Column('n', sa.Integer)
        n = column_property(id * 2)

    for model in (Chain, sa.orm.aliased(Chain, name='c')):
        for fields in permutations([model.other, model.id, model.n]):
            for query in (client.query(*fields), client.query(model).select(*fields)):
                row = query.first()
                assert (row.other, row.id, row.n) == (1, 4, 8)
                assert tuple(row) == tuple(getattr(row, col.key) for col in fields)
        assert client.query(model.id).first().id == 4


def test_legacy_unverified_double_quotes_cannot_replace_model_keys(client):
    with pytest.raises(ValueError, match='unverified'):
        Query(Item, client).select('*', '(("ID"))').one()
    assert Query(Item, client).select('*', '`ID`').one().id == 1


def test_legacy_mapped_projection_compiles_storage_and_computed_keys(client):
    for fields in [(Colliding.id, Colliding.value, Colliding.n), ('id', Colliding.n, Colliding.value)]:
        row = Query(Colliding, client).select(*fields).one()
        assert (row.id, row.value, row.n) == (1, 4, 8)
    row = Query(Colliding, client).select(Colliding.value).one()
    assert row.value == 4 and row.n is None


def test_legacy_expressions_need_an_explicit_destination(client):
    for expression in (sa.literal('id'), sa.bindparam('v', 'id'), sa.literal_column("'id'"), "'id'"):
        with pytest.raises(ValueError, match='unverified'):
            Query(Item, client).select(Item.id, expression).one()
    row = Query(Item, client).select(Item.id, sa.literal('id').label('text')).one()
    assert (row.id, row.text) == (1, 'id')


def test_legacy_self_join_requires_root_fields_or_explicit_aliases(client):
    client.execute("INSERT INTO items VALUES (2, 7, 'blue')")

    def joined():
        return Query(Item, client).join('items rhs', 'items.id + 1 = rhs.id')

    assert joined().one().id == 1
    for field in ('*', 'rhs.*', 'items.*, rhs.ID', 'items.*, (rhs.n)'):
        with pytest.raises(ValueError, match='JOIN'):
            joined().select(field).one()
    other = sa.orm.aliased(Item, name='rhs')
    with pytest.raises(ValueError, match='JOIN'):
        joined().select(Item.id, other.id).one()
    for field in ('rhs.id AS n', other.id.label('n')):
        row = joined().select(Item.id, field).one()
        assert (row.id, row.n) == (1, 2)


@pytest.mark.parametrize('origin', [('', 'id()'), ('items', 'n'), ('other', 'id'), ('items', None)])
def test_legacy_cursor_label_alone_cannot_authorize_assignment(client, origin):
    from types import SimpleNamespace

    for field in ('id', Item.id, '*'):
        query = Query(Item, client).select(field)
        query._execute = lambda *args: SimpleNamespace(columns=['id'], rows=[(42,)], _matrixone_sources=[origin])
        with pytest.raises(ValueError, match='unverified'):
            query.one()


def test_row_space_aliases_never_replace_exact_labels(client):
    def read(*cols):
        return client.query(Item).select(*cols).one()

    label = Item.id.label('user id')
    row = read(label)
    assert getattr(row, 'user id') == row.user_id == row[0] == 1
    row = read(label, Item.n.label('user id'))
    assert tuple(row) == (1, 4)
    assert getattr(row, 'user id') == row.user_id == 1
    for fields in [(label, Item.n.label('user_id')), (Item.n.label('user_id'), label)]:
        row = read(*fields)
        assert (getattr(row, 'user id'), row.user_id) == (1, 4)
    row = read(Item.id.label('a_ b'), Item.n.label('a _b'))
    assert not hasattr(row, 'a__b')
    assert tuple(row) == (1, 4)
    assert read('id AS `user id`').user_id == 1


def test_legacy_join_allows_unambiguous_case_variant(client):
    client.execute("INSERT INTO items VALUES (2, 7, 'blue')")
    for field in ('ITEMS.id', 'Items.*'):
        query = Query(Item, client).join('items AS rhs', 'items.id + 1 = rhs.id')
        assert query.select(field).one().id == 1


@pytest.mark.parametrize('target', ['items AS ITEMS', '(SELECT * FROM items) AS ITEMS'])
def test_legacy_case_variant_requires_an_unambiguous_root(client, target):
    query = Query(Item, client).join(target, 'items.id + 1 = ITEMS.id').select('ITEMS.id')
    from types import SimpleNamespace

    # A derived alias can report the physical root table on both sides.
    query._execute = lambda *args: SimpleNamespace(columns=['id'], rows=[(2,)], _matrixone_sources=[('items', 'id')])
    with pytest.raises(ValueError, match='JOIN'):
        query.one()


@pytest.mark.asyncio
@pytest.mark.parametrize('asynchronous', [False, True])
async def test_declared_projection_names_and_explicit_aliases(client, asynchronous):
    async def execute(*args, **kwargs):
        return client.execute(*args, **kwargs)

    owner = client
    if asynchronous:
        owner = AsyncClient()
        owner.execute = execute
    for model in (Partial, sa.orm.aliased(Partial)):
        query = owner.query(model.key, model.label, model.label.label('alias'))
        row = await query.first() if asynchronous else query.first()
        assert (row.key, row.label, row.alias) == (1, 'red', 'red')
        assert not hasattr(row, 'id') and not hasattr(row, 'text')


def test_legacy_query_decodes_temporal_columns_after_nulls(client):
    from datetime import date, datetime, time

    class Event(declarative_base()):
        __tablename__ = 'events'
        id = sa.Column(sa.Integer, primary_key=True)
        event_day = sa.Column(sa.Date)
        start_time = sa.Column(sa.Time)
        recorded_at = sa.Column(sa.DateTime)

    # SQLite returns text to the untyped cursor used by Query.
    client.execute(
        "CREATE VIEW events AS "
        "SELECT 1 AS id, NULL AS event_day, NULL AS start_time, NULL AS recorded_at "
        "UNION ALL SELECT 2, '2024-02-29', '00:00:00.000001', '2024-02-29 23:59:59.123456'"
    )
    empty, event = Query(Event, client).order_by('id').all()
    assert not sa.inspect(empty).unloaded
    assert (empty.event_day, empty.start_time, empty.recorded_at) == (None, None, None)
    assert event.event_day == date(2024, 2, 29)
    assert event.start_time == time(0, 0, 0, 1)
    assert event.recorded_at == datetime(2024, 2, 29, 23, 59, 59, 123456)
