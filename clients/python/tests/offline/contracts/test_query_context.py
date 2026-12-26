# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Compare builder semantics with SQLAlchemy using one immutable SQLite fixture."""

import asyncio
from inspect import isawaitable, signature
from unittest.mock import Mock

import pytest
from sqlalchemy import (
    Column,
    ForeignKey,
    Integer,
    String,
    bindparam,
    create_engine,
    exists,
    func,
    literal,
    literal_column,
    select,
    text,
    tuple_,
)
from sqlalchemy.exc import CompileError, InvalidRequestError
from sqlalchemy.orm import aliased, column_property, declarative_base

from matrixone import AsyncClient, Client
from matrixone.client import ResultSet, Session as LegacySession
from matrixone.orm import LogicalIn, logical_in
from matrixone.session import AsyncSession, Session
from matrixone._query_compilation import compile_expression, statement_compilation

Base = declarative_base()


class Parent(Base):
    __tablename__ = 'context_parent'
    id = Column(Integer, primary_key=True)


class Child(Base):
    __tablename__ = 'context_child'
    id = Column(Integer, primary_key=True)
    parent_id = Column(Integer, ForeignKey('context_parent.id'))
    amount = Column(Integer)


class Detail(Base):
    __tablename__ = 'context_detail'
    id = Column(Integer, primary_key=True)
    child_id = Column(Integer, ForeignKey('context_child.id'))


@pytest.fixture(scope='module')
def rows():
    # SQLAlchemy versions can share cache keys for auto-correlation and
    # correlate(None); the reference must compile each intended statement.
    engine = create_engine('sqlite://').execution_options(compiled_cache=None)
    Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(Parent.__table__.insert(), [{'id': 1}, {'id': 2}, {'id': 3}])
        connection.execute(
            Child.__table__.insert(),
            [
                {'id': 10, 'parent_id': 1, 'amount': 2},
                {'id': 11, 'parent_id': 1, 'amount': 3},
                {'id': 12, 'parent_id': 2, 'amount': None},
                {'id': 13, 'parent_id': None, 'amount': 7},
            ],
        )
        connection.execute(Detail.__table__.insert(), [{'id': 100, 'child_id': 10}])
    try:
        with engine.connect() as connection:
            yield connection
    finally:
        engine.dispose()


@pytest.fixture(params=['client', 'async_client', 'session', 'async_session', 'legacy_session'])
def owner(request):
    if request.param == 'client':
        return Client()
    if request.param == 'async_client':
        return AsyncClient()
    if request.param == 'async_session':
        return AsyncSession(client=AsyncClient())
    cls = Session if request.param == 'session' else LegacySession
    return cls(client=Client())


def execute(rows, query):
    sql, parameters = query._build_sql()
    return rows.exec_driver_sql(sql, tuple(parameters)).all()


def connect_owner_to_rows(owner, rows):
    calls = []

    def dispatch(sql, parameters=None, **kwargs):
        calls.append(sql)
        if not isinstance(sql, str):
            # ORM loads need a real identity map, including for async callers
            # using this synchronous SQLite fixture.
            session = owner.sync_session if isinstance(owner, AsyncSession) else owner
            session.bind = rows
            return type(session).execute(session, sql)
        result = rows.exec_driver_sql(sql, tuple(parameters or ()))
        return ResultSet(list(result.keys()), result.all())

    async def async_dispatch(sql, parameters=None, **kwargs):
        return dispatch(sql, parameters, **kwargs)

    owner.execute = async_dispatch if isinstance(owner, (AsyncClient, AsyncSession)) else dispatch
    return calls


async def resolve(value):
    return await value if isawaitable(value) else value


@pytest.mark.asyncio
@pytest.mark.parametrize('alias_form', ['named', 'anonymous', 'realias'])
async def test_derived_alias_binds_are_deferred_and_refreshed_per_public_execution(rows, owner, alias_form):
    calls = []
    bound = bindparam('threshold', callable_=lambda: calls.append(len(calls) + 1) or calls[-1], type_=Integer)
    name = None if alias_form == 'anonymous' else 'derived'
    parent = aliased(Parent, select(Parent).where(Parent.id > bound).subquery(name))
    connect_owner_to_rows(owner, rows)
    query = owner.query(parent).order_by(parent.id)
    if alias_form == 'realias':
        query.alias('renamed')
    assert calls == []
    assert [row.id for row in await resolve(query.all())] == [2, 3]
    assert calls == [1]
    assert [row.id for row in await resolve(query.all())] == [3]
    assert calls == [1, 2]


@pytest.mark.asyncio
async def test_derived_alias_required_default_and_null_binds(rows, owner):
    calls = connect_owner_to_rows(owner, rows)

    def mapped_alias(bound):
        return aliased(Parent, select(Parent).where(Parent.id > bound).subquery('derived'))

    missing = mapped_alias(bindparam('threshold', required=True, type_=Integer))
    query = owner.query(missing)
    with pytest.raises(InvalidRequestError, match='threshold'):
        await resolve(query.all())
    assert calls == []
    for value, expected in ((1, [2, 3]), (None, [])):
        parent = mapped_alias(bindparam('threshold', value, type_=Integer))
        query = owner.query(parent).order_by(parent.id)
        assert [row.id for row in await resolve(query.all())] == expected
    assert len(calls) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', ['update', 'delete'])
@pytest.mark.parametrize(
    'build',
    [
        pytest.param(lambda db: db.query(Parent).select(Child), id='switched'),
        pytest.param(lambda db: db.query(Parent, Child), id='multiple'),
        pytest.param(lambda db: db.query(Parent, Child).select(Parent.id), id='hidden-entity'),
        pytest.param(lambda db: db.query(Parent.id + Line.parent).select(literal(1)), id='hidden-property'),
        pytest.param(lambda db: db.query(Parent, Child.id), id='mixed'),
        pytest.param(lambda db: db.query('context_parent').select(Child), id='named-entity'),
        pytest.param(lambda db: db.query('context_parent').select(Child.id), id='named-column'),
        pytest.param(lambda db: db.query(Parent).select(Parent.id, Line.parent), id='computed'),
    ],
)
async def test_mutation_rejects_foreign_projection_before_dispatch(owner, operation, build):
    owner.execute = Mock(side_effect=AssertionError('must reject before execution'))
    query = build(owner)
    with pytest.raises(ValueError, match='single target'):
        await resolve(query.update(id=9).execute() if operation == 'update' else query.delete())
    owner.execute.assert_not_called()


@pytest.mark.asyncio
async def test_mutation_rechecks_projection_at_compilation(owner):
    owner.execute = Mock(side_effect=AssertionError('must reject before execution'))
    query = owner.query(Parent).update(id=9).select(Child.id)
    with pytest.raises(ValueError, match='single target'):
        await resolve(query.explain_analyze())
    owner.execute.assert_not_called()


def test_mutation_accepts_original_entity_and_its_columns():
    client = Client()
    for root in (Parent, 'context_parent'):
        expected = client.query(root).filter_by(id=1).update(id=9).to_sql()
        for projection in [(Parent,), (Parent.id,), (Parent, Parent.id), (text('context_parent.id'),)]:
            assert client.query(root).select(*projection).filter_by(id=1).update(id=9).to_sql() == expected
    assert client.query(Line).select(Line.parent).update(id=9).to_sql() == client.query(Line).update(id=9).to_sql()


@pytest.mark.asyncio
async def test_derived_alias_mutations_reject_before_callable_or_dispatch(rows, owner):
    calls = []
    bound = bindparam('threshold', callable_=lambda: calls.append('bind') or 1, type_=Integer)
    parent = aliased(Parent, select(Parent).where(Parent.id > bound).subquery('derived'))
    owner.execute = Mock(side_effect=AssertionError('must reject before execution'))
    for operation in ('update', 'delete'):
        query = owner.query(parent)
        with pytest.raises(ValueError, match='Derived query sources'):
            await resolve(query.update(id=9).execute() if operation == 'update' else query.delete())
    assert calls == []
    owner.execute.assert_not_called()
    assert rows.exec_driver_sql('SELECT id FROM context_parent ORDER BY id').all() == [(1,), (2,), (3,)]


def test_derived_alias_shares_bind_and_isolates_reentrant_query(rows):
    client = Client()
    connect_owner_to_rows(client, rows)
    calls, inner_values = [], []

    def value():
        inner_values.append(client.query(Parent).select(bindparam('threshold', 9)).filter(Parent.id == 1).scalar())
        calls.append(len(calls) + 1)
        return calls[-1]

    shared = bindparam('threshold', callable_=value, type_=Integer)
    parent = aliased(Parent, select(Parent).where(Parent.id > shared).subquery('derived'))
    query = client.query(parent, shared.label('value')).order_by(parent.id)
    assert calls == inner_values == []
    assert [(obj.id, value) for obj, value in query.all()] == [(2, 1), (3, 1)]
    assert [(obj.id, value) for obj, value in query.all()] == [(3, 2)]
    assert calls == [1, 2] and inner_values == [9, 9]


def test_derived_alias_failed_callable_does_not_leak_scope(rows):
    client = Client()
    dispatches = connect_owner_to_rows(client, rows)
    calls = []

    def value():
        calls.append('called')
        if len(calls) == 1:
            raise RuntimeError('callable failed')
        return 1

    parent = aliased(Parent, select(Parent).where(Parent.id > bindparam('threshold', callable_=value)).subquery('s'))
    query = client.query(parent).order_by(parent.id)
    assert calls == []
    with pytest.raises(RuntimeError, match='callable failed'):
        query.all()
    assert dispatches == []
    assert [row.id for row in query.all()] == [2, 3]
    assert calls == ['called', 'called']
    assert len(dispatches) == 1


def test_derived_alias_logical_in_does_not_compile_list_source_twice(rows):
    calls = []
    bound = bindparam('threshold', callable_=lambda: calls.append(1) or 1, type_=Integer)
    parent = aliased(Parent, select(Parent).where(Parent.id > bound).subquery('derived'))
    query = Client().query(parent).logical_in(parent.id, [2, 3])
    assert calls == []
    assert execute(rows, query) == [(2,), (3,)]
    assert calls == [1]


def test_derived_alias_fulltext_source_uses_the_statement_bind_scope():
    from matrixone.sqlalchemy_ext.fulltext_search import boolean_match

    calls = []
    bound = bindparam('threshold', callable_=lambda: calls.append(len(calls) + 1) or calls[-1], type_=Integer)
    parent = aliased(Parent, select(Parent).where(Parent.id > bound).subquery('derived'))
    query = Client().query(parent).logical_in(parent.id, boolean_match('id').must('term'))
    assert calls == []
    sql, _ = query._build_sql()
    assert 'MATCH(`id`)' in sql and calls == [1]
    sql, _ = query._build_sql()
    assert 'MATCH(`id`)' in sql and calls == [1, 2]


def test_alias_fulltext_filter_attribute_is_checked_once():
    from matrixone.sqlalchemy_ext.fulltext_search import boolean_match

    class Filter:
        def __init__(self):
            self.filter = boolean_match('id').must('term')
            self.lookups = 0

        @property
        def query_builder(self):
            self.lookups += 1
            if self.lookups > 1:
                raise RuntimeError('query_builder accessed twice')
            return self.filter.query_builder

        def compile(self, **kwargs):
            return self.filter.compile(**kwargs)

    parent, value = aliased(Parent, name='p'), Filter()
    query = Client().query(parent).logical_in(parent.id, value)
    assert 'MATCH(`id`)' in query.to_sql()
    assert value.lookups == 1


@pytest.mark.parametrize('inferred', [False, True])
@pytest.mark.parametrize('method', ['logical_in', 'filter'])
@pytest.mark.parametrize('realias', [False, True])
@pytest.mark.parametrize('column_kind', ['expression', 'string'])
def test_logical_in_uses_current_derived_source(rows, inferred, method, realias, column_kind):
    class Predicate:
        query_builder = object()

        def compile(self, **kwargs):
            return 'id > 11'

    calls = []
    bound = bindparam('threshold', callable_=lambda: calls.append(len(calls) + 1) or calls[-1], type_=Integer)
    source = select((Parent.id + 10).label('id')).where(Parent.id > bound).subquery('derived')
    parent = aliased(Parent, source, adapt_on_names=True)
    query = Client().query(parent.id if inferred else parent).select(parent.id).order_by(parent.id)
    column = parent.id if column_kind == 'expression' else 'id'
    if method == 'logical_in':
        query.logical_in(column, Predicate())
    else:
        query.filter(logical_in(column, Predicate()))
    if realias:
        query.alias('renamed')
    assert calls == []
    assert execute(rows, query) == [(12,), (13,)] and calls == [1]
    assert execute(rows, query) == [(13,)] and calls == [1, 2]


def test_logical_in_fulltext_alias_rendering_and_extension_controls():
    from matrixone.sqlalchemy_ext.fulltext_search import boolean_match

    parent = aliased(Parent, name='p')
    for method in ('logical_in', 'filter'):
        query = Client().query(parent)
        condition = boolean_match('id').must('term')
        query = (
            query.logical_in('id', condition) if method == 'logical_in' else query.filter(logical_in('id', condition))
        )
        sql = query.to_sql()
        assert 'SELECT id FROM context_parent AS p WHERE MATCH(`id`)' in sql

    class CustomLogicalIn(LogicalIn):
        def compile_for_query(self, model, alias):
            return '1=1'

    assert 'WHERE 1=1' in Client().query(Parent).filter(CustomLogicalIn('id', [])).to_sql()
    with pytest.raises(ValueError, match='carry their own parameters'):
        Client().query(Parent).filter(logical_in('id', [1]), 1).to_sql()
    sql = Client().query('odd;table').logical_in('id', boolean_match('id').must('term')).to_sql()
    assert 'SELECT id FROM `odd;table` WHERE MATCH(`id`)' in sql


@pytest.mark.parametrize('method', ['logical_in', 'filter'])
def test_logical_in_retains_quoted_schema_and_table(rows, method):
    class Predicate:
        query_builder = object()

        def compile(self, **kwargs):
            return 'id > 1'

    base = declarative_base()

    class Dotted(base):
        __tablename__ = 'odd.table'
        __table_args__ = {'schema': 'main'}
        id = Column(Integer, primary_key=True)

    base.metadata.create_all(rows)
    try:
        rows.execute(Dotted.__table__.insert(), [{'id': 1}, {'id': 2}])
        source = aliased(Dotted, name='order')
        query = Client().query(source).select(source.id)
        if method == 'logical_in':
            query.logical_in(source.id, Predicate())
        else:
            query.filter(logical_in(source.id, Predicate()))
        sql, _ = query._build_sql()
        assert 'SELECT id FROM main.`odd.table` AS `order` WHERE' in sql
        assert execute(rows, query) == [(2,)]
    finally:
        base.metadata.drop_all(rows)


@pytest.mark.parametrize('alias_name', [None, 'named', 'order', 'name.with.dot'])
@pytest.mark.parametrize('realias', [False, True])
def test_async_explicit_database_renders_physical_alias_identity(rows, alias_name, realias):
    from matrixone.async_orm import AsyncMatrixOneQuery

    parent = aliased(Parent, name=alias_name)
    query = AsyncMatrixOneQuery(parent, AsyncClient(), database='main').select(parent.id).order_by(parent.id)
    if realias:
        query.alias('renamed')
    assert execute(rows, query) == [(1,), (2,), (3,)]


@pytest.mark.asyncio
async def test_async_explicit_database_anonymous_alias_public_result(rows):
    from matrixone.async_orm import AsyncMatrixOneQuery

    parent = aliased(Parent)
    client = AsyncClient()
    connect_owner_to_rows(client, rows)
    query = AsyncMatrixOneQuery(parent, client, database='main').order_by(parent.id)
    assert [row.id for row in await query.all()] == [1, 2, 3]


def test_async_explicit_database_quotes_reserved_physical_name(rows):
    from sqlalchemy.sql.elements import quoted_name
    from matrixone.async_orm import AsyncMatrixOneQuery

    base = declarative_base()

    class Reserved(base):
        __tablename__ = quoted_name('select', False)
        id = Column(Integer, primary_key=True)

    rows.exec_driver_sql('CREATE TABLE "select" (id INTEGER PRIMARY KEY)')
    try:
        rows.exec_driver_sql('INSERT INTO "select" VALUES (1)')
        for name in ('p', None):
            parent = aliased(Reserved, name=name)
            assert execute(rows, AsyncMatrixOneQuery(parent, AsyncClient(), database='main')) == [(1,)]
    finally:
        rows.exec_driver_sql('DROP TABLE "select"')


def test_async_explicit_database_keeps_explicit_alias_identifier_quoting(rows):
    from sqlalchemy.sql.elements import quoted_name
    from matrixone.async_orm import AsyncMatrixOneQuery

    parent = aliased(Parent, name=quoted_name('alias; select 1', False))
    query = AsyncMatrixOneQuery(parent, AsyncClient(), database='main').select('id')
    sql, _ = query._build_sql()
    assert 'AS `alias; select 1`' in sql
    assert execute(rows, query) == [(1,), (2,), (3,)]


def test_async_explicit_database_accepts_long_anonymous_source(rows):
    from matrixone.async_orm import AsyncMatrixOneQuery

    base = declarative_base()

    class LongName(base):
        __tablename__ = 't' * 64
        id = Column(Integer, primary_key=True)

    base.metadata.create_all(rows)
    try:
        rows.execute(LongName.__table__.insert(), [{'id': 1}])
        parent = aliased(LongName)
        query = AsyncMatrixOneQuery(parent, AsyncClient(), database='main').select(parent.id)
        assert execute(rows, query) == [(1,)]
        with pytest.raises(ValueError, match='1..64'):
            execute(rows, AsyncMatrixOneQuery(aliased(LongName, name='x' * 65), AsyncClient(), database='main'))
    finally:
        base.metadata.drop_all(rows)


def test_alias_root_target_chain_and_realias_share_one_identity(rows, owner):
    parent, child = aliased(Parent, name='p'), aliased(Child, name='c')
    query = owner.query(parent).select(parent.id, child.amount).filter(parent.id > 0).join(child)
    assert execute(rows, query.order_by(child.id)) == [(1, 2), (1, 3), (2, None)]
    assert execute(rows, query.alias('renamed')) == [(1, 2), (1, 3), (2, None)]
    chained = owner.query(parent).select(parent.id).join(child).join(Detail).order_by(parent.id)
    assert execute(rows, chained) == [(1,)]
    root = owner.query(Parent.id).filter(Parent.id == 2).alias('inferred')
    assert execute(rows, root) == [(2,)]


@pytest.mark.asyncio
async def test_filter_by_uses_the_current_mapped_join_target(rows, owner):
    connect_owner_to_rows(owner, rows)
    query = owner.query(Parent).join(Child, Parent.id == Child.parent_id).filter_by(id=10)
    assert [parent.id for parent in await resolve(query.all())] == [1]

    # Each filter keeps the namespace active when it was added.
    child = aliased(Child)
    chain = owner.query(Parent).filter_by(id=1).leftjoin(child).filter_by(id=10).join(Detail).filter_by(id=100)
    assert [parent.id for parent in await resolve(chain.all())] == [1]


def test_joined_filter_by_rejects_root_only_fields_without_partial_predicates(rows):
    query = Client().query(Child).join(Parent)
    with pytest.raises(ValueError, match='amount'):
        query.filter_by(id=2, amount=3)
    assert execute(rows, query.select(Child.id).filter_by(id=1).order_by(Child.id)) == [(10,), (11,)]


def test_filter_by_after_raw_join_does_not_keep_the_previous_mapped_target(rows):
    query = Client().query(Parent).join(Child).join('context_detail AS d', 'd.child_id = context_child.id')
    assert execute(rows, query.select(Parent.id).filter_by(id=1)) == [(1,)]


def test_scalar_exists_and_explicit_correlation_controls(rows, owner):
    parent = aliased(Parent, name='p')
    for correlation in ('auto', 'explicit', 'except', 'none'):
        scalar = select(func.sum(Child.amount)).where(Child.parent_id == parent.id)
        if correlation == 'explicit':
            scalar = scalar.correlate(parent)
        elif correlation == 'except':
            scalar = scalar.correlate_except(Child)
        elif correlation == 'none':
            scalar = scalar.correlate(None)
        value = scalar.scalar_subquery().label('total')
        reference = rows.execute(select(parent.id, value).order_by(parent.id)).all()
        expected = [(1, 5), (2, 5), (3, 5)] if correlation == 'none' else [(1, 5), (2, None), (3, None)]
        assert reference == expected
        query = owner.query(parent).select(parent.id, value).order_by(parent.id)
        assert execute(rows, query) == reference
        assert execute(rows, query.alias('changed')) == reference
    predicate = exists(select(Child.id).where(Child.parent_id == Parent.id, Child.amount > 0))
    assert execute(rows, owner.query(Parent).select(Parent.id).filter(predicate)) == [(1,)]
    assert execute(rows, owner.query(Parent).select(Parent.id).filter(~predicate).order_by(Parent.id)) == [(2,), (3,)]


@pytest.mark.asyncio
async def test_expression_select_uses_only_its_outer_sources(rows, owner):
    calls = connect_owner_to_rows(owner, rows)
    assert [tuple(row) for row in await resolve(owner.query(literal(1)).all())] == [(1,)]
    assert [tuple(row) for row in await resolve(owner.query(1).all())] == [(1,)]
    count = owner.query(func.count()).filter(Parent.id > 1)
    assert [tuple(row) for row in await resolve(count.all())] == [(2,)]
    nested = select(func.count(Child.id)).where(Child.parent_id == Parent.id).scalar_subquery()
    assert [tuple(row) for row in await resolve(owner.query(nested).filter(Parent.id == 1).all())] == [(2,)]
    assert len(calls) == 4


def test_inferred_select_uses_join_left_side_and_current_alias(rows):
    # The first column in the filter belongs to the JOIN target, not the FROM root.
    count = Client().query(func.count()).filter(Child.id <= 11).join(Child, Child.parent_id == Parent.id)
    assert execute(rows, count.alias('p')) == [(2,)]
    assert execute(rows, Client().query(func.count()).filter(Parent.id == 1).join(Child)) == [(2,)]
    with pytest.raises(ValueError, match='explicit JOIN'):
        Client().query(Parent).join(Child, Detail.child_id == Child.id).join(Detail).to_sql()


def test_mapped_scalar_keeps_its_owner_but_plain_subqueries_stay_local(rows):
    with pytest.raises(ValueError, match='explicit JOIN'):
        Client().query(Parent).select(Line.parent).to_sql()
    standalone = select(func.count(Child.id)).scalar_subquery().label('n')
    assert execute(rows, Client().query(standalone)) == [(4,)]
    assert execute(rows, Client().query(Parent).select(standalone)) == [(4,), (4,), (4,)]


def test_write_expressions_cannot_introduce_another_target():
    client = Client()
    client.execute = Mock(side_effect=AssertionError('must reject before execution'))
    with pytest.raises(ValueError, match='single target'):
        client.query(Parent).filter(Child.id == 10).delete()
    with pytest.raises(ValueError, match='single target'):
        client.query(Parent).update(id=Child.id).execute()
    client.execute.assert_not_called()


@pytest.mark.parametrize('root', ['mapped-column', 'named-table'])
@pytest.mark.parametrize('operation', ['update', 'delete'])
@pytest.mark.parametrize(
    'projection',
    [
        pytest.param(Child, id='mapped-entity'),
        pytest.param(Child.id, id='mapped-column'),
        pytest.param(aliased(Parent, select(Parent).where(Parent.id == 1).subquery()), id='derived'),
        'context_detail.id',
        'context_detail.*',
        'context_parent.id, context_detail.id',
        'context_parent.id, context_detail.id + 1',
        pytest.param(text('context_detail.id'), id='text'),
        pytest.param(text('context_detail.id + 1'), id='text-expression'),
        pytest.param(literal_column('context_detail.id'), id='literal-column'),
        pytest.param(literal_column('context_detail.id + 1'), id='literal-expression'),
    ],
)
def test_write_projection_cannot_change_or_hide_its_target(root, operation, projection):
    client = Client()
    client.execute = Mock(side_effect=AssertionError('must reject before execution'))
    query = client.query(Parent.id) if root == 'mapped-column' else client.query('context_parent')
    query.select(projection)
    with pytest.raises(ValueError, match='single target'):
        query.update(id=9).execute() if operation == 'update' else query.delete()
    client.execute.assert_not_called()


def test_write_projection_keeps_the_original_mapped_entity():
    client = Client()
    query = client.query(Parent.id).select(Parent.id)
    expected = client.query(Parent.id).filter(Parent.id == 1).update(id=9).to_sql()
    assert query.filter(Parent.id == 1).update(id=9).to_sql() == expected
    assert client.query(Parent.id).select(literal(1)).filter(Parent.id == 1).update(id=9).to_sql() == expected


@pytest.mark.asyncio
@pytest.mark.parametrize('clause', ['projection', 'predicate', 'unrelated-raw-join'])
async def test_cte_and_opaque_join_cannot_hide_missing_sources(rows, owner, clause):
    calls = connect_owner_to_rows(owner, rows)
    cte = owner.query(Parent).select(Parent.id).cte('context_parents')
    if clause == 'projection':
        query = owner.query(cte).select(Child.id)
    elif clause == 'predicate':
        query = owner.query(cte).filter(Child.id == 10)
    else:
        query = owner.query(Parent).select(Child.id).join('(SELECT 1 AS k) AS x', 'x.k = context_parent.id')
    with pytest.raises(ValueError, match='explicit JOIN'):
        await resolve(query.all())
    assert calls == []


@pytest.mark.asyncio
async def test_rootless_mapped_scalar_filter_infers_its_owner(rows, owner):
    connect_owner_to_rows(owner, rows)
    query = owner.query(func.count()).filter(Line.parent == 2)
    assert [tuple(row) for row in await resolve(query.all())] == [(1,)]


@pytest.mark.asyncio
async def test_typed_projection_infers_mapped_owner_without_hoisting_nested_select(rows, owner):
    connect_owner_to_rows(owner, rows)
    expression = func.coalesce(Line.parent, 0)
    for query in (owner.query(expression), owner.query(func.count()).select(expression)):
        assert sorted(row[0] for row in await resolve(query.all())) == [0, 0, 2, 3]
    assert [tuple(row) for row in await resolve(owner.query(func.count()).filter(expression == 2).all())] == [(1,)]
    reverse = func.coalesce(0, Line.parent)
    assert [tuple(row) for row in await resolve(owner.query(func.count()).filter(reverse == 2).all())] == [(0,)]

    standalone = select(func.count(Child.id)).scalar_subquery()
    wrapped = owner.query(func.coalesce(standalone, 0))
    assert [tuple(row) for row in await resolve(wrapped.all())] == [(4,)]


@pytest.mark.asyncio
@pytest.mark.parametrize('reverse', [False, True])
async def test_compound_property_requires_all_outer_owners(rows, owner, reverse):
    calls = connect_owner_to_rows(owner, rows)
    lookup = func.coalesce(Line.parent, 0)
    total = (lookup + Parent.id if reverse else Parent.id + lookup).label('total')
    query = owner.query(Parent).select(total)
    with pytest.raises(ValueError, match='explicit JOIN'):
        await resolve(query.all())
    with pytest.raises(ValueError, match='explicit JOIN'):
        await resolve(owner.query(total).all())
    with pytest.raises(ValueError, match='explicit JOIN'):
        await resolve(owner.query(func.count()).filter(total > 0).all())
    assert calls == []
    query.join(Line, Parent.id == Line.parent_id).order_by(Line.id)
    assert [row[0] for row in await resolve(query.all())] == [3, 4, 2]

    # An ordinary nested SELECT declares its own Line source.
    nested = select(func.max(Line.id)).scalar_subquery()
    query = owner.query(Parent).select(Parent.id + nested).order_by(Parent.id)
    assert [row[0] for row in await resolve(query.all())] == [14, 15, 16]


def test_two_scalar_properties_keep_their_distinct_outer_aliases(rows):
    client = Client()
    peer = aliased(Line, name='peer')
    total = func.coalesce(Line.parent, 0) + func.coalesce(peer.parent, 0)
    query = client.query(total)
    with pytest.raises(ValueError, match='explicit JOIN'):
        query.to_sql()
    query.join(peer, Line.id + 1 == peer.id).order_by(Line.id)
    assert [row[0] for row in execute(rows, query)] == [5, 3, 0]


@pytest.mark.parametrize('reverse', [False, True])
def test_compound_write_requires_all_outer_owners(reverse):
    client = Client()
    client.execute = Mock(side_effect=AssertionError('must reject before execution'))
    expression = Line.parent + Parent.id if reverse else Parent.id + Line.parent
    with pytest.raises(ValueError, match='single target'):
        client.query(Parent).select(expression).update(id=9).execute()
    with pytest.raises(ValueError, match='single target'):
        client.query(Parent).select(expression).delete()
    with pytest.raises(ValueError, match='single target'):
        client.query(Parent).update(id=expression).execute()
    with pytest.raises(ValueError, match='single target'):
        client.query(Parent).filter(expression > 0).delete()
    client.execute.assert_not_called()


def test_expression_sources_are_local_to_one_statement(rows):
    root = aliased(Parent)
    query = Client().query(literal(1)).order_by(root.id)
    assert execute(rows, query) == [(1,), (1,), (1,)]
    assert execute(rows, query.order_by(None)) == [(1,)]
    assert execute(rows, query.group_by(Child.parent_id)) == [(1,), (1,), (1,)]
    query.group_by(None).filter(Child.id == Parent.id)
    with pytest.raises(ValueError, match='explicit JOIN'):
        query.to_sql()


@pytest.mark.parametrize('operation', ['update', 'delete'])
def test_filter_alone_never_supplies_a_write_target(operation):
    client = Client()
    client.execute = Mock(side_effect=AssertionError('must reject before execution'))
    query = client.query(literal(1)).filter(Parent.id == 1)
    with pytest.raises(ValueError, match='target|Table name'):
        query.update(id=9).execute() if operation == 'update' else query.delete()
    client.execute.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('clause', ['projection', 'predicate', 'inferred'])
async def test_missing_mapped_source_rejects_before_dispatch_and_can_be_joined(rows, owner, clause):
    calls = connect_owner_to_rows(owner, rows)
    if clause == 'projection':
        query = owner.query(Parent).select(Child.amount)
    elif clause == 'predicate':
        query = owner.query(Parent).select(Parent.id).filter(Child.amount == 2)
    else:
        query = owner.query(Parent.id).filter(Child.amount == 2)
    with pytest.raises(ValueError, match='explicit JOIN'):
        await resolve(query.all())
    assert calls == []

    query.join(Child, Parent.id == Child.parent_id).order_by(Child.id)
    expected = [(2,), (3,), (None,)] if clause == 'projection' else [(1,)]
    assert [tuple(row) for row in await resolve(query.all())] == expected


def test_outer_source_check_distinguishes_aliases_and_nested_selects(rows):
    client = Client()
    child = aliased(Child, name='c')
    query = client.query(Parent).join(child).filter(Child.id == 10)
    with pytest.raises(ValueError, match='explicit JOIN'):
        query.to_sql()

    count = select(func.count(Detail.id)).where(Detail.child_id == child.id).scalar_subquery()
    joined = client.query(Parent).select(child.id, count).join(child).order_by(child.id)
    assert execute(rows, joined) == [(10, 1), (11, 0), (12, 0)]
    raw = client.query(Parent).select(child.id).join('context_child AS c', 'c.parent_id=context_parent.id')
    assert execute(rows, raw.filter(child.amount == 2)) == [(10,)]


@pytest.mark.parametrize('target', ['main.context_child', '(SELECT * FROM context_child) AS context_child'])
def test_outer_source_check_preserves_explicit_raw_sources(rows, target):
    query = Client().query(Parent).select(Child.id).join(target, Parent.id == Child.parent_id)
    assert execute(rows, query.order_by(Child.id)) == [(10,), (11,), (12,)]


def test_outer_source_check_accepts_a_cloned_join_reference(rows):
    from sqlalchemy.sql.visitors import cloned_traverse

    source = select(Child.id, Child.parent_id).where(Child.id <= 11).subquery('children')
    condition = cloned_traverse(source, {}, {}).c.id == 11
    query = Client().query(Parent).select(source.c.id).join(source).filter(condition)
    assert execute(rows, query) == [(11,)]


def test_filter_before_join_and_normalized_string_sources(rows):
    predicate = exists(select(Detail.id).where(Detail.child_id == Child.id))
    client = Client()
    for before in (True, False):
        query = client.query(Parent).select(Parent.id)
        if before:
            query.filter(predicate)
        query.join(Child)
        if not before:
            query.filter(predicate)
        assert execute(rows, query) == [(1,)]
    scalar = select(func.sum(Child.amount)).where(Child.parent_id == Parent.id).scalar_subquery().label('total')
    query = client.query('context_parent').select(Parent.id, scalar).order_by(Parent.id).alias('strings')
    assert execute(rows, query) == [(1, 5), (2, None), (3, None)]


def test_raw_join_correlation_rejects_opaque_context_without_rewriting_sql(rows):
    child = aliased(Child, name='c')
    predicate = exists(select(Detail.id).where(Detail.child_id == child.id))
    client = Client()
    client.execute = Mock(side_effect=AssertionError('must reject before execution'))
    query = client.query(Parent).select(Parent.id).join('context_child AS c', 'c.parent_id=context_parent.id')
    with pytest.raises(ValueError, match='raw JOIN'):
        query.filter(predicate).all()
    client.execute.assert_not_called()
    assert execute(rows, client.query(Parent).select(Parent.id).join(child).filter(predicate)) == [(1,)]
    raw = client.query(Parent).select(Parent.id).join('context_child AS c', 'c.parent_id=context_parent.id')
    assert execute(rows, raw.filter(predicate.correlate(None)).order_by(Parent.id)) == [(1,), (1,), (2,)]


def test_explicit_async_database_keeps_alias_and_cte_identity(rows):
    from matrixone.async_orm import AsyncMatrixOneQuery

    parent = aliased(Parent, name='p')
    query = AsyncMatrixOneQuery(parent, AsyncClient(), database='main').filter(parent.id == 2).alias('renamed')
    assert execute(rows, query) == [(2,)]
    cte = Client().query(Parent).select(Parent.id).filter(Parent.id == 3).cte('order')
    query = AsyncClient().query(cte)
    query.database = 'main'
    assert execute(rows, query) == [(3,)]


def test_missing_required_binds_reject_before_execution_and_reuse(rows, owner):
    required = bindparam('threshold', required=True, type_=Integer)
    queries = [
        owner.query(Parent).filter(Parent.id > required),
        owner.query(Parent).select(required.label('missing')),
        owner.query(Parent).group_by(Parent.id).having(func.count() > required),
        owner.query(Parent).update(id=required),
    ]
    owner.execute = Mock(side_effect=AssertionError('must not execute'))
    for query in queries:
        with pytest.raises(InvalidRequestError, match='threshold'):
            query._build_current_sql()
    owner.execute.assert_not_called()
    assert execute(rows, owner.query(Parent).filter(Parent.id > bindparam('threshold', None))) == []
    assert execute(rows, owner.query(Parent).filter(Parent.id > bindparam('threshold', 2))) == [(3,)]
    assert rows.exec_driver_sql('SELECT id FROM context_parent ORDER BY id').all() == [(1,), (2,), (3,)]


@pytest.mark.parametrize('unique', [False, True])
def test_callable_bind_has_one_value_per_statement_and_survives_alias(rows, unique):
    calls = []

    def value():
        calls.append(len(calls) + 1)
        return calls[-1]

    shared = bindparam('value', callable_=value, unique=unique, type_=Integer)
    query = Client().query(Parent).select(shared.label('a'), shared.label('b')).filter(Parent.id == shared).alias('p')
    assert execute(rows, query) == [(1, 1)] and calls == [1]
    assert execute(rows, query) == [(2, 2)] and calls == [1, 2]


def test_distinct_keys_and_explicit_unique_binds_stay_independent(rows):
    calls = []

    def value():
        calls.append(len(calls) + 1)
        return calls[-1]

    query = (
        Client()
        .query(Parent)
        .select(bindparam('first', callable_=value).label('a'), bindparam('second', callable_=value).label('b'))
        .filter(Parent.id == 1)
    )
    assert execute(rows, query) == [(1, 2)] and calls == [1, 2]
    shared = bindparam('value', callable_=value)
    query = (
        Client()
        .query(Parent)
        .select((shared + 0).unique_params().label('a'), (shared + 0).unique_params().label('b'))
        .filter(Parent.id == 1)
    )
    assert execute(rows, query) == [(3, 4)] and calls == [1, 2, 3, 4]


def test_callable_reentrant_query_owns_an_independent_statement_scope(rows):
    from matrixone.client import ResultSet

    client = Client()
    inner_values = []

    def dispatch(sql, parameters=None):
        result = rows.exec_driver_sql(sql, tuple(parameters or ()))
        return ResultSet(list(result.keys()), result.all())

    client.execute = dispatch

    def value():
        inner = client.query(Parent).select(bindparam('shared_name', 2)).filter(Parent.id == 1).scalar()
        inner_values.append(inner)
        return 3

    shared = bindparam('shared_name', callable_=value)
    outer = client.query(Parent).select(shared.label('a'), shared.label('b')).filter(Parent.id == 1)
    assert [tuple(row) for row in outer.all()] == [(3, 3)] and inner_values == [2]


def test_type_processor_reentrant_query_has_an_independent_scope(rows):
    from sqlalchemy import TypeDecorator
    from matrixone.client import ResultSet

    client = Client()
    inner_values = []

    def dispatch(sql, parameters=None):
        result = rows.exec_driver_sql(sql, tuple(parameters or ()))
        return ResultSet(list(result.keys()), result.all())

    client.execute = dispatch

    class Converted(TypeDecorator):
        impl = Integer
        cache_ok = True

        def process_bind_param(self, value, dialect):
            inner_values.append(
                client.query(Parent).select(bindparam('shared_name', 2)).filter(Parent.id == 1).scalar()
            )
            return value + 2

    value = bindparam('shared_name', 3, type_=Converted())
    query = client.query(Parent).select(value.label('value')).filter(Parent.id == 1)
    assert [tuple(row) for row in query.all()] == [(5,)] and inner_values == [2]


def test_string_query_cannot_silently_switch_to_a_same_named_derived_source(rows):
    source = select(Child.id).subquery('context_parent')
    query = Client().query('context_parent').select('id').filter(source.c.id > 0)
    for _ in range(2):
        with pytest.raises(ValueError, match='String table names cannot be replaced'):
            query._build_sql()
    physical = Client().query('context_parent').select('id').filter(Parent.id > 1)
    assert execute(rows, physical) == execute(rows, physical) == [(2,), (3,)]


def test_custom_clause_normalization_is_once_and_outside_parent_bind_scope(rows):
    from matrixone.client import ResultSet

    client = Client()
    inner_values = []

    def dispatch(sql, parameters=None):
        result = rows.exec_driver_sql(sql, tuple(parameters or ()))
        return ResultSet(list(result.keys()), result.all())

    client.execute = dispatch

    class Custom:
        name = 'value'
        type = Integer()

        def __clause_element__(self):
            inner_values.append(
                client.query(Parent).select(bindparam('shared_name', 2)).filter(Parent.id == 1).scalar()
            )
            return bindparam('shared_name', 3).label('value')

        def compile(self, **kwargs):
            return self.__clause_element__().compile(**kwargs)

    query = client.query('context_parent').select(Custom()).filter(Parent.id == 1)
    assert [tuple(row) for row in query.all()] == [(3,)] and inner_values == [2]


@pytest.mark.parametrize('distinct', [False, True])
def test_result_naming_does_not_evaluate_projected_callable_again(rows, distinct):
    from matrixone.client import ResultSet

    client = Client()
    calls = []

    def dispatch(sql, parameters=None):
        result = rows.exec_driver_sql(sql, tuple(parameters or ()))
        return ResultSet(list(result.keys()), result.all())

    client.execute = dispatch
    value = bindparam('value', callable_=lambda: calls.append(3) or 3)
    query = client.query(Parent).select(func.distinct(value) if distinct else value).filter(Parent.id == 1)
    assert [tuple(row) for row in query.all()] == [(3,)] and calls == [3]


@pytest.mark.parametrize(
    'second', [bindparam('value', 2), bindparam('value', None), bindparam('value', '1', type_=String)]
)
def test_conflicting_fragment_bind_definitions_reject_and_scope_is_reset(rows, second):
    client = Client()
    query = client.query(Parent).select(bindparam('value', 1).label('a'), second.label('b'))
    with pytest.raises(InvalidRequestError, match='Conflicting definitions'):
        query._build_sql()
    assert execute(rows, client.query(Parent).select(bindparam('value', 3)).filter(Parent.id == 1)) == [(3,)]


def test_expansion_tuple_types_and_wrapper_from_callable_isolation(rows):
    query = Client().query(Parent).filter(tuple_(Parent.id, Parent.id).in_([(1, 1), (3, 3)])).order_by(Parent.id)
    assert execute(rows, query) == [(1,), (3,)]
    calls = []
    source = (
        select(Parent.id).where(Parent.id > bindparam('source', callable_=lambda: calls.append(0) or 0)).subquery('s')
    )
    assert 's.id' in compile_expression(source.c.id, outer_froms=(source,))
    assert calls == []
    query = Client().query(source.c.id).filter(source.c.id < 3).alias('renamed')
    assert execute(rows, query) == [(1,), (2,)] and calls == [0]
    with pytest.raises(ValueError, match='Derived'):
        Client().query(source.c.id).update(id=1)._build_update_sql()


def test_query_backed_cte_does_not_cache_callables_between_statements(rows):
    calls = []
    shared = bindparam('value', callable_=lambda: calls.append(len(calls) + 1) or calls[-1])
    cte = Client().query(Parent).select(shared.label('value')).filter(Parent.id == 1).cte('generated')
    query = Client().query(cte)
    assert execute(rows, query) == [(1,)]
    assert execute(rows, query) == [(2,)] and calls == [1, 2]

    @statement_compilation
    def repeated():
        return cte.as_sql(), cte.as_sql()

    left, right = repeated()
    assert left == right and calls == [1, 2, 3]


@pytest.mark.asyncio
async def test_inherited_completed_compilation_scope_is_not_reused():
    calls, tasks = [], []
    release = asyncio.Event()
    query = None

    async def inherited():
        await release.wait()
        return query.to_sql()

    def value():
        calls.append(len(calls) + 1)
        if not tasks:
            tasks.append(asyncio.create_task(inherited()))
        return calls[-1]

    shared = bindparam('value', callable_=value)
    query = Client().query(Parent).select(shared.label('value'))
    assert 'SELECT 1 AS value' in query.to_sql()
    release.set()
    try:
        assert 'SELECT 2 AS value' in await asyncio.wait_for(tasks[0], 1)
    finally:
        await asyncio.gather(*tasks, return_exceptions=True)
    assert calls == [1, 2]


@pytest.mark.asyncio
async def test_entity_slots_keep_join_cardinality_and_identity(rows, owner):
    connect_owner_to_rows(owner, rows)
    mixed = owner.query(Child, Child.id).order_by(Child.id)
    child, extra = await resolve(mixed.first())
    assert isinstance(child, Child) and (child.id, child.amount, extra) == (10, 2, 10)
    other = aliased(Child, name='other')
    query = owner.query(Parent, other).outerjoin(other, Parent.id == other.parent_id).order_by(Parent.id, other.id)
    pairs = await resolve(query.all())
    assert [(p.id, c.id if c is not None else None) for p, c in pairs] == [(1, 10), (1, 11), (2, 12), (3, None)]
    assert isinstance(pairs[2][1], Child) and pairs[2][1].amount is None
    if isinstance(owner, (Session, AsyncSession)):
        assert pairs[0][0] is pairs[1][0]
        assert pairs[0][1] is child
        from sqlalchemy import text

        for expression in ('1 AS extra', text('1 AS extra')):
            obj, value = await resolve(owner.query(Child, expression).order_by(Child.id).first())
            assert obj is child and value == 1
    counts = owner.query(Parent, func.count(Child.id).label('n')).join(Child).group_by(Parent.id).order_by(Parent.id)
    assert [(parent.id, n) for parent, n in await resolve(counts.all())] == [(1, 2), (2, 1)]


@pytest.mark.asyncio
async def test_typed_cte_join_uses_only_declared_outputs(rows, owner):
    calls = connect_owner_to_rows(owner, rows)
    stats = owner.query(Child).filter(Child.amount >= 2).cte('order')
    assert stats.id is stats.c.id and isinstance(stats.c.id.type, Integer)
    assert calls == []
    query = owner.query(Parent.id, stats.c.amount).with_cte(stats).join(stats, Parent.id == stats.parent_id)
    assert [tuple(row) for row in await resolve(query.order_by(stats.id).all())] == [(1, 2), (1, 3)]
    totals = owner.query(Child.parent_id, func.sum(Child.amount).label('total')).group_by(Child.parent_id).cte('totals')
    with pytest.raises(AttributeError):
        _ = totals.id
    joined = owner.query(Parent).with_cte(totals).join(totals, Parent.id == totals.c.parent_id).filter(totals.total > 2)
    assert [obj.id for obj in await resolve(joined.all())] == [1]


@pytest.mark.asyncio
async def test_repeated_entity_and_cursor_dependent_projection(rows, owner):
    from sqlalchemy import inspect

    connect_owner_to_rows(owner, rows)
    query = owner.query('context_child.*', Child).filter(Child.id == 10)
    key, parent, amount, obj = await resolve(query.first())
    assert (key, parent, amount, obj.id, obj.amount) == (10, 1, 2, 10, 2)
    first, second, value = await resolve(owner.query(Child, Child, Child.amount).filter(Child.id == 10).first())
    assert (first.id, second.id, value) == (10, 10, 2)
    if isinstance(owner, (Session, AsyncSession, LegacySession)):
        assert inspect(obj).persistent and first is second is obj
        with owner.no_autoflush:
            obj.amount = 99
            assert (await resolve(query.first()))[-1] is obj
            assert obj.amount == 99
            for edit in (123, None):
                owner.expire(obj, ['amount', 'parent_id'])
                obj.amount = edit
                assert (await resolve(query.first()))[-1] is obj
                state = inspect(obj)
                assert state.attrs.amount.history.has_changes() and obj.amount == edit
                assert 'parent_id' not in state.unloaded and obj.parent_id == 1
        owner.expunge(obj)


@pytest.mark.asyncio
async def test_cte_function_outputs_have_real_sql_names(rows, owner):
    connect_owner_to_rows(owner, rows)
    query = owner.query(func.sum(Child.amount), func.sum(Child.id), func.max(Child.id).label('sum_1'))
    before = query._build_sql()
    stats = query.cte('stats')
    assert query._build_sql() == before
    result = (
        owner.query(Parent.id, stats.c.sum, stats.c.sum_2, stats.c.sum_1).with_cte(stats).join(stats, Parent.id == 1)
    )
    assert tuple(await resolve(result.first())) == (1, 12, 46, 13)


@pytest.mark.parametrize('source', ['table', 'cte', 'renamed_cte'])
def test_logical_in_keeps_outer_correlation(rows, source):
    # Child 10 matches parent 1. Losing correlation also admits parent 2 via child 12.
    root = Parent if source == 'table' else aliased(Parent, select(Parent.id).cte())
    sub = select(Child.parent_id).where(Child.id == root.id + 9)

    def ids(statement):
        query = Client().query(root.id)
        if source == 'renamed_cte':
            query.alias('parents')
        return execute(rows, query.logical_in(root.id, statement).order_by(root.id))

    assert ids(sub) == rows.execute(select(root.id).where(root.id.in_(sub))).all() == [(1,)]
    assert ids(sub.correlate(None)) == [(1,), (2,)]


@pytest.fixture
def bounded_children():
    from sqlalchemy import TypeDecorator

    processed = []

    class Bound(TypeDecorator):
        impl = Integer
        cache_ok = True

        def process_bind_param(self, value, dialect):
            processed.append(value)
            return value + 1

    limit = bindparam('limit_id', 10, type_=Bound())
    return select(Child.id, Child.amount).where(Child.id <= limit).cte(), processed


@pytest.mark.parametrize('alias', ['other', None])
def test_logical_in_keeps_cte_aliases_distinct(rows, alias, bounded_children):
    source, processed = bounded_children
    root, other = aliased(Child, source), aliased(Child, source.alias(alias))
    sub = select(other.id).where(other.amount != root.amount)

    def ids(statement):
        query = Client().query(root.id).logical_in(root.id, statement).order_by(root.id)
        return execute(rows, query)

    # Correlation compares a row to itself. An independent lookup can match
    # either ID using the other row's amount.
    assert ids(sub) == []
    assert ids(sub.correlate(root)) == []
    assert ids(sub.correlate(None)) == [(10,), (11,)]
    assert processed == [10, 10, 10]


@pytest.mark.parametrize('nesting', [False, True])
def test_cte_in_sibling_subqueries_keeps_bind_order(rows, nesting):
    source = select(Child.id, Child.amount).where(Child.id <= 11).cte(nesting=nesting)
    other = source.alias('first').alias('other')
    left = select(other.c.id).where(other.c.amount == 2)
    right = select(source.c.id).where(source.c.amount == 3)
    query = Client().query(Child.id).filter(Child.id.in_(left) | Child.id.in_(right))
    assert execute(rows, query.order_by(Child.id)) == [(10,), (11,)]


@pytest.mark.parametrize('alias', [False, True])
def test_cte_scope_follows_its_declaration(rows, alias):
    # A local WITH must not hide the outer table. The same definition used
    # without a local declaration intentionally shadows it at statement scope.
    definition = select(bindparam('inner_id', 99).label('id'))

    def lookup(source):
        ref = source.alias('lookup') if alias else source
        return select(ref.c.id)

    def check(statement, expected):
        native = select(Child.id).where(Child.id.in_(statement))
        query = Client().query(Child.id).logical_in(Child.id, statement)
        assert execute(rows, query) == rows.execute(native).all() == expected

    check(lookup(definition.cte(Child.__tablename__, nesting=True)), [])
    source = definition.cte(Child.__tablename__)
    ids = lookup(source)
    if 'nest_here' in signature(ids.add_cte).parameters:
        check(ids.add_cte(source, nest_here=True), [])
    check(ids, [(99,)])


def test_sibling_ctes_process_their_shared_input_once(rows, bounded_children):
    source, processed = bounded_children
    low = select(source.c.id).where(source.c.amount < 3).cte()
    high = select(source.c.id).where(source.c.amount >= 3).cte()
    either = Child.id.in_(select(low.c.id)) | Child.id.in_(select(high.c.id))
    query = Client().query(Child.id).filter(either).order_by(Child.id)
    assert execute(rows, query) == [(10,), (11,)]
    assert processed == [10]


def sibling_query(client, left, right):
    query = client.query(Parent.id)
    for name, statement in [('a', left), ('b', right)]:
        source = statement.cte(name)
        query = query.filter(Parent.id.in_(select(source.c.id)))
    return query


@pytest.mark.parametrize(
    'left, right',
    [
        (bindparam('k', 1), bindparam('k', 2)),
        (bindparam('k', 1), bindparam('k', 1, type_=String)),
        (bindparam('k', 1), bindparam('k', 1, literal_execute=True)),
        (bindparam('k', callable_=lambda: 1), bindparam('k', callable_=lambda: 1)),
        (bindparam('k', [1], expanding=True), bindparam('k', [2], expanding=True)),
    ],
)
def test_sibling_cte_conflicts_fail_before_dispatch(left, right):
    def ids(value):
        return select(Parent.id).where(Parent.id.in_(value) if value.expanding else Parent.id == value)

    client = Client()
    client.execute = Mock()
    with pytest.raises(InvalidRequestError, match='Conflicting definitions'):
        sibling_query(client, ids(left), ids(right)).all()
    client.execute.assert_not_called()


@pytest.mark.parametrize('compound', [False, True])
def test_sibling_ctes_compare_effective_values(rows, compound):
    def ids(value):
        statement = select(Parent.id).where(Parent.id == value)
        return statement.union_all(statement) if compound else statement

    client = Client()
    first = ids(bindparam('k', 1))
    second = ids(bindparam('k', 2))
    with pytest.raises(InvalidRequestError, match='Conflicting definitions'):
        sibling_query(client, first.params(k=1), first.params(k=2)).to_sql()
    with pytest.raises(InvalidRequestError, match='Conflicting definitions'):
        sibling_query(client, first.params(k=2), first).to_sql()
    assert execute(rows, sibling_query(client, first.params(k=2), second)) == [(2,)]
    assert execute(rows, sibling_query(client, first, ids(bindparam('k', 2, unique=True)))) == []


def test_public_names_cannot_alias_escaped_or_expanded_parameters(rows):
    for left, right in [
        (Parent.id == bindparam('k x', 1), Parent.id == bindparam('k_x', 2)),
        (Parent.id.in_(bindparam('k', [1], expanding=True)), Parent.id == bindparam('k_1', 2)),
    ]:
        assert execute(rows, Client().query(Parent.id).filter(left & right)) == []


def test_shared_expanding_bind_keeps_each_operators_empty_set_semantics(rows):
    values = Mock(return_value=[])
    shared = bindparam('ids', callable_=values, type_=Integer, expanding=True)
    query = Client().query(Parent.id).filter(Parent.id.in_(shared) | Parent.id.notin_(shared))
    assert execute(rows, query.order_by(Parent.id)) == [(1,), (2,), (3,)]
    values.assert_called_once_with()


def test_outer_override_reaches_hoisted_cte_dependency(rows):
    source = select(Parent.id).where(Parent.id == bindparam('k', 1)).params(k=2).cte()
    derived = select(source.c.id).cte()
    ids = select(derived.c.id)
    assert execute(rows, Client().query(Parent.id).filter(Parent.id.in_(ids.params(k=3)))) == [(3,)]
    assert execute(rows, Client().query(Parent.id).filter(Parent.id.in_(ids))) == [(2,)]


def test_recursive_cte_uses_sdk_source_in_the_same_with_clause(rows):
    start = Client().query(Child.id).filter(Child.id == 10).cte('starting_ids')
    seed = select(start.c.id).cte('sequence_ids', recursive=True)
    sequence = seed.union_all(select(seed.c.id + 1).where(seed.c.id < 12))
    query = Client().query(sequence.c.id).with_cte(start).order_by(sequence.c.id)
    assert execute(rows, query) == [(10,), (11,), (12,)]


def test_cte_parameter_overrides_are_shared_only_when_consistent(rows):
    source = select(Child.id).where(Child.id < bindparam('cutoff', 11)).cte()
    ids = select(source.c.id)
    first = ids.params(cutoff=12)
    query = Client().query(Child.id).logical_in(Child.id, first)
    assert execute(rows, query.logical_in(Child.id, ids.params(cutoff=12)).order_by(Child.id)) == [(10,), (11,)]
    with pytest.raises(CompileError, match='CTE'):
        query.logical_in(Child.id, ids.params(cutoff=13)).to_sql()
    assert execute(rows, Client().query(Child.id).logical_in(Child.id, ids)) == [(10,)]
    # Different parameters on consumers must not split their shared source.
    lower = ids.where(source.c.id >= bindparam('lo')).params(lo=10)
    upper = ids.where(source.c.id <= bindparam('hi')).params(hi=11)
    query = Client().query(Child.id).filter(Child.id.in_(lower) & Child.id.in_(upper))
    assert execute(rows, query) == [(10,)]


def test_mutations_cannot_discard_a_subquery_cte():
    source = select(Child.id).where(Child.id == 10).cte('restricted')
    client = Client()
    client.execute = Mock()

    def query():
        return client.query(Child).filter(Child.id.in_(select(source.c.id)))

    with pytest.raises(ValueError, match='CTE'):
        query().update(amount=0).execute()
    with pytest.raises(ValueError, match='CTE'):
        query().delete()
    client.execute.assert_not_called()


def test_logical_in_applies_column_processor_once(rows):
    from sqlalchemy import TypeDecorator, type_coerce

    class Offset(TypeDecorator):
        impl = Integer
        cache_ok = True

        def process_bind_param(self, value, dialect):
            return value + 1

    column = type_coerce(Parent.id, Offset())
    assert execute(rows, Client().query(Parent.id).logical_in(column, 1)) == [(2,)]
    assert execute(rows, Client().query(Parent.id).filter(LogicalIn(column, [0, 2])).order_by(Parent.id)) == [
        (1,),
        (3,),
    ]


def test_distinct_anonymous_self_join_sources(rows):
    left, right = aliased(Child), aliased(Child)
    query = (
        Client()
        .query(left.id.label('a'), right.id.label('b'))
        .join(right, (left.parent_id == right.parent_id) & (left.id < right.id))
        .order_by(left.id)
    )
    assert execute(rows, query) == [(10, 11)]
    with pytest.raises(ValueError):
        query.filter_by(id=10)


@pytest.mark.asyncio
async def test_projected_filter_namespace(rows, owner):
    connect_owner_to_rows(owner, rows)
    for source in (Child, aliased(Child)):
        query = owner.query(source.amount).filter_by(id=10)
        assert [tuple(row) for row in await resolve(query.all())] == [(2,)]
        with pytest.raises(ValueError):
            query.filter_by(missing=10)


def test_missing_projection_cannot_replace_a_restricted_alias_with_its_table():
    root = aliased(Child, select(Child.id).where(Child.id == 10).subquery())
    with pytest.raises(ValueError, match='source'):
        Client().query(root.amount.label('value')).alias('renamed').to_sql()
    with pytest.raises(ValueError, match='source'):
        Client().query(root.id, root.amount).join(Child, root.id + 1 == Child.id).to_sql()


def test_filter_by_cannot_borrow_a_missing_field_from_a_join(rows):
    root = aliased(Child, select(Child.id, Child.parent_id).subquery())
    query = Client().query(root.id).join(Child, root.id + 1 == Child.id)
    with pytest.raises(ValueError, match='amount'):
        query.filter_by(id=11, amount=3)

    # A failed call must not retain the id predicate. The joined amount
    # belongs to child 11, while the root's parent_id belongs to child 10.
    assert execute(rows, query.filter_by(parent_id=1).filter(Child.amount == 3)) == [(10,)]


class Line(declarative_base()):
    __table__ = Child.__table__
    total = column_property(Child.__table__.c.id + Child.__table__.c.amount)
    parent = column_property(
        select(Parent.id).where(Parent.id == Child.__table__.c.amount).correlate_except(Parent).scalar_subquery()
    )
    highest = column_property(select(func.max(Child.amount)).correlate(None).scalar_subquery())


Line.named_amount = column_property(Line.amount.label('original_amount'))
Line.raw_amount = column_property(Line.__table__.c.amount.label('raw_amount'))
Line.nested_parent = column_property(
    select(select(func.max(Parent.id)).where(Parent.id == Line.amount).correlate(Line).scalar_subquery())
    .correlate(None)
    .scalar_subquery()
)


@pytest.mark.parametrize('field', ['amount', 'named_amount', 'raw_amount'])
def test_relabeling_cannot_change_the_row_source(rows, field):
    partial = aliased(Line, select(Line.id).where(Line.id == 10).subquery())
    shown = getattr(partial, field).label('shown')
    client = Client()
    with pytest.raises(ValueError, match='source'):
        client.query(shown).filter_by(id=11).to_sql()
    with pytest.raises(ValueError, match='source'):
        client.query(func.abs(shown), Line.id).select(func.count()).to_sql()
    with pytest.raises(ValueError, match='source'):
        client.query(shown).filter(Line.id == 11).update(amount=0).to_sql()

    # The joined row supplies a valid SQL column, but only for the explicit right side.
    joined = client.query(partial.id).join(Line, partial.id + 1 == Line.id)
    with pytest.raises(ValueError, match='source'):
        joined.filter(shown == 3).to_sql()
    explicit = client.query(partial.id, Line.amount.label('shown')).join(Line, partial.id + 1 == Line.id)
    assert execute(rows, explicit) == [(10, 3)]

    full = aliased(Line, select(Line.id, Line.amount).where(Line.id == 10).cte())
    projected = client.query(getattr(full, field).label('shown'))
    assert execute(rows, projected) == [(2,)]
    assert execute(rows, projected.filter_by(id=11)) == []


@pytest.mark.parametrize('chained', [False, True])
def test_aliased_computed_fields_require_their_outer_columns(rows, chained):
    source = aliased(Line) if chained else Line

    def query(root, *columns):
        return Client().query(root.id, *columns).join(source, root.id + 1 == source.id)

    partial = aliased(source, select(source.id).where(source.id == 10).subquery())
    with pytest.raises(ValueError):
        query(partial).filter_by(total=13)
    with pytest.raises(ValueError):
        query(partial).filter_by(parent=3)
    with pytest.raises(ValueError):
        Client().query(partial.id).filter_by(parent=3)
    with pytest.raises(ValueError):
        query(partial).filter(partial.parent == 3).to_sql()
    with pytest.raises(ValueError):
        query(partial, partial.total.label('score')).to_sql()

    # The right row has amount 3. Only explicit references may use it.
    assert execute(rows, query(partial, (partial.id + source.amount).label('score'))) == [(10, 13)]
    assert execute(rows, query(partial, partial.highest)) == [(10, 7)]
    full = aliased(source, select(source.id, source.amount).where(source.id == 10).subquery())
    assert execute(rows, Client().query(full.total).filter_by(parent=2)) == [(12,)]
    assert execute(rows, query(full).filter_by(parent=3)) == []

    # A name match must not turn the lookup table's id into the outer id.
    by_name = aliased(source, select(source.id, source.amount).subquery(), adapt_on_names=True)
    # SQLAlchemy 1.4 itself rejects name adaptation of scalar properties.
    with pytest.raises((ValueError, AttributeError), match=r'parent is unavailable|AliasedClass_Line\.parent'):
        Client().query(by_name.id).filter_by(parent=2)


@pytest.mark.parametrize('kind', ['subquery', 'cte'])
def test_materialized_computed_fields_do_not_require_their_inputs(rows, kind):
    statement = select(Line.id, Line.total.label('total'), Line.parent.label('parent')).where(Line.id <= 11)
    root = aliased(Line, getattr(statement, kind)(), adapt_on_names=True)
    query = Client().query(root.id, root.total, root.parent)
    assert execute(rows, query.order_by(root.id)) == [(10, 12, 2), (11, 14, 3)]
    assert execute(rows, query.filter_by(total=14).filter(root.parent == 3)) == [(11, 14, 3)]


def test_computed_lookups_keep_each_cte_alias_in_scope(rows):
    source = select(Line.id, Line.amount).where(Line.id <= 11).cte()
    left, right = aliased(Line, source), aliased(Line, source.alias('other'))
    query = Client().query(left.id, left.parent, right.parent).join(right, left.id + 1 == right.id)
    assert execute(rows, query) == [(10, 2, 3)]


def test_computed_projection_preserves_its_owner_and_expression_scope(rows):
    root = aliased(Line)
    assert execute(rows, Client().query(Line.parent).filter_by(id=10)) == [(2,)]
    assert execute(rows, Client().query(root.parent.label('p')).filter_by(id=11)) == [(3,)]
    assert execute(rows, Client().query(root.total.label('t')).filter_by(id=10)) == [(12,)]
    wrapped = Client().query(root.total + 1, func.coalesce(root.parent, 0)).filter_by(id=13)
    assert execute(rows, wrapped) == [(21, 0)]


def test_nested_property_can_correlate_past_an_independent_select(rows):
    partial = aliased(Line, select(Line.id).where(Line.id == 10).cte())
    with pytest.raises(ValueError):
        Client().query(partial.id).filter_by(nested_parent=3)

    full = aliased(Line, select(Line.id, Line.amount).where(Line.id <= 11).cte())
    assert execute(rows, Client().query(full.id, full.nested_parent).order_by(full.id)) == [(10, 2), (11, 3)]

    # SQLAlchemy adapts amount to the final source but can leave correlate(Line)
    # on the intermediate alias. Both rows would then see the same maximum.
    source = aliased(Line)
    chained = aliased(source, select(source.id, source.amount).where(source.id <= 11).subquery())
    with pytest.raises(ValueError):
        Client().query(chained.id).filter_by(nested_parent=3)


@pytest.mark.asyncio
async def test_duplicate_labels_keep_first_attribute_and_both_positions(rows, owner):
    connect_owner_to_rows(owner, rows)
    query = owner.query(Child.id.label('dup'), Child.amount.label('dup')).filter(Child.id == 10)
    row = (await resolve(query.all()))[0]
    assert tuple(row) == (10, 2)
    assert row.dup == 10
