# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.orm import synonym

from matrixone import AsyncClient, Client
from matrixone.async_client import AsyncMoCtlManager
from matrixone.account import AccountManager, AsyncAccountManager
from matrixone.exceptions import AccountError, PubSubError
from matrixone.moctl import MoCtlManager, MoCtlError
from matrixone.orm import Query
from matrixone.pitr import PitrManager, PitrError
from matrixone.pubsub import PubSubManager, AsyncPubSubManager
from matrixone.search_vector_index import PineconeCompatibleIndex
from matrixone.sqlalchemy_ext.fulltext_index import FulltextSearchBuilder as SimpleSearch
from matrixone.sqlalchemy_ext.fulltext_search import FulltextSearchBuilder as AdvancedSearch
from matrixone.version import new_version_manager


@pytest.fixture
def people():
    client = Client()

    class CaseInsensitive(sa.orm.ColumnProperty.Comparator):
        def __eq__(self, other):
            return sa.func.lower(self.__clause_element__()) == other.lower()

    class Person(client.Base):
        __tablename__ = "people"
        id = sa.Column(sa.Integer, primary_key=True)
        name = sa.Column("display_name", sa.String)
        nickname = synonym("name", comparator_factory=CaseInsensitive)
        kind = sa.Column(sa.String)
        __mapper_args__ = {"polymorphic_on": kind, "polymorphic_identity": "person"}

        def __init__(self):
            raise AssertionError("database loads must bypass constructors")

    class Employee(Person):
        salary = sa.Column("employee_pay", sa.Integer)
        __mapper_args__ = {"polymorphic_identity": "employee"}

    class Contractor(Person):
        salary = sa.Column("fee", sa.Integer)
        __mapper_args__ = {"polymorphic_identity": "contractor"}

    engine = sa.create_engine("sqlite://")
    client.Base.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.exec_driver_sql("INSERT INTO people VALUES (1,'Ann','employee',100,NULL),(2,'Ben','person',NULL,NULL)")

        def execute(sql, params=None, **kw):
            if isinstance(sql, str):
                return conn.exec_driver_sql(sql, tuple(params or ()))
            return conn.execute(sql)

        client.execute = execute
        yield client, Person, Employee
    engine.dispose()


def test_mapped_rows_and_filter(people):
    client, person, employee = people
    rows = client.query(person).order_by(person.id).all()
    assert type(rows[0]) is employee and rows[0].salary == 100
    assert type(rows[1]) is person and not hasattr(rows[1], "salary")
    assert client.query(person).filter_by(nickname="ANN").first().id == 1


def test_single_table_sibling_properties_and_write_scope(people):
    client, person, employee = people
    client.execute("INSERT INTO people VALUES (3,'Cal','contractor',NULL,42)")
    with pytest.raises(ValueError, match="Unknown mapped"):
        client.query(person).update(salary=55)
    with pytest.raises(ValueError, match="Unknown model"):
        client.query(person).filter_by(salary=100)
    client.query(employee).update(name="updated").execute()
    assert [r.id for r in client.query(employee).all()] == [1]
    rows = client.query(person, person.id).order_by(person.id).all()
    assert [(r[0].name, getattr(r[0], "salary", None)) for r in rows] == [("updated", 100), ("Ben", None), ("Cal", 42)]
    assert client.query(person).filter_by(id=3).first().salary == 42


def test_subclass_projection_keeps_write_scope(people):
    client, person, employee = people
    assert [row[0] for row in client.query(employee.id).all()] == [1]
    assert client.query(sa.func.count(employee.id)).first()[0] == 1
    alias = sa.orm.aliased(employee, name="worker")
    assert [row[0] for row in client.query(alias.id.label("worker_id")).all()] == [1]
    assert [row[0].id for row in client.query(person, employee.salary).all()] == [1]
    joined = client.query(person, alias.id).outerjoin(alias, person.id == alias.id).order_by(person.id)
    assert [(row[0].id, row[1]) for row in joined.all()] == [(1, 1), (2, None)]
    client.query(employee.id).filter(employee.id == 2).update(display_name="wrong").execute()
    client.query(employee.id).filter(employee.id == 2).delete()
    assert client.query(person).filter_by(id=2).first().name == "Ben"


def test_late_subtype_scope_is_local_to_the_current_select(people):
    client, person, employee = people
    client.execute("INSERT INTO people VALUES (3,'Cal','contractor',NULL,42)")
    expected = client.execute(sa.select(employee.id).order_by(person.id)).all()
    assert expected == [(1,)]
    query = client.query(sa.func.count()).select(employee.id).order_by(person.id)
    assert [tuple(row) for row in query.all()] == expected
    assert [tuple(row) for row in query.order_by(None).all()] == expected
    sql = query.to_sql()
    assert query.to_sql() == sql
    assert query.select(sa.func.count()).one()[0] == 1
    assert [row[0] for row in query.select(person.id).order_by(person.id).all()] == [1, 2, 3]

    alias = sa.orm.aliased(employee, name="worker")
    late_alias = client.query(sa.func.count()).select(alias.id).alias("late_worker")
    assert [tuple(row) for row in late_alias.all()] == expected
    joined = client.query(sa.literal(1)).select(person.id, alias.id).outerjoin(alias, person.id == alias.id)
    assert [tuple(row) for row in joined.order_by(person.id).all()] == [(1, 1), (2, None), (3, None)]


def test_unmapped_projection_does_not_inherit_a_clause_subtype(people):
    client, person, employee = people
    client.execute("INSERT INTO people VALUES (3,'Cal','contractor',NULL,42)")
    column = person.__table__.c.id
    expected = client.execute(sa.select(column).where(person.id > 0).order_by(employee.id.desc())).all()
    assert expected == [(3,), (2,), (1,)]

    for query in (client.query(column), client.query(sa.literal(1)).select(column)):
        query.filter(person.id > 0).order_by(employee.id.desc())
        assert [tuple(row) for row in query.all()] == expected
        assert query.count() == 3
        query.order_by(None).group_by(employee.id).having(employee.id > 0).order_by(person.id)
        assert [tuple(row) for row in query.all()] == expected[::-1]


def test_only_the_source_can_constrain_a_scalar_projection(people):
    client, person, employee = people
    # Both filters refer to the same physical column. Only the second
    # declares a subtype as the source of an otherwise table-free query.
    for source, size in ((person, 2), (employee, 1)):
        query = client.query(sa.literal(1)).filter(source.id > 0)
        assert query.count() == size
        assert query.order_by(employee.id).count() == size
        assert query.order_by(None).order_by(person.id).count() == size

    peer = sa.orm.aliased(employee)
    joined = client.query(sa.literal(1)).filter(person.id > 0).outerjoin(peer, employee.id == peer.id)
    assert joined.count() == 2
    ordered = client.query(sa.literal(1)).order_by(employee.id)
    assert ordered.count() == 2
    assert ordered.order_by(None).count() == 1


def test_subtype_projection_distinguishes_the_declared_and_current_scope(people):
    client, person, employee = people
    for root in (person, person.id, person.__tablename__, person.__table__.c.id):
        query = client.query(root).select(employee).order_by(person.id)
        assert [row[0].id for row in query.all()] == [1]
        assert [row[0] for row in query.select(person.id).all()] == [1, 2]
    # Replacing a projection must not remove a restriction declared at query creation.
    assert [row[0] for row in client.query(employee.id).select(person.id).all()] == [1]
    for expression in (person.id + employee.id, employee.id + person.id):
        assert [row[0] for row in client.query(expression).all()] == [2]
        with pytest.raises(ValueError, match='single target'):
            client.query(person).select(expression).delete()


def test_column_and_named_roots_cannot_widen_subclass_writes(people):
    client, person, employee = people
    original = [(row.id, row.name) for row in client.query(person).order_by(person.id).all()]
    operations = (
        lambda query: query.update(display_name='changed').execute(),
        lambda query: query.delete(),
    )
    queries = (
        client.query(person.id).select(employee),
        client.query(person.__tablename__).select(employee.id),
    )
    for query in queries:
        for operation in operations:
            with pytest.raises(ValueError, match='single target'):
                operation(query)
            assert [(row.id, row.name) for row in client.query(person).order_by(person.id).all()] == original


def test_mapped_inserts_preserve_polymorphic_identity(people):
    client, person, employee = people
    client.insert(employee, {"id": 3, "salary": 200})
    client.batch_insert(person, [{"id": 4}, {"id": 5, "kind": "employee"}])
    Query(employee, client).insert(id=6, salary=300).execute()
    with pytest.raises(ValueError, match="polymorphic"):
        client.batch_insert(employee, [{"id": 7}, {"id": 8, "kind": "contractor"}])
    with pytest.raises(ValueError, match="polymorphic"):
        client.insert(person, {"id": 9, "kind": None})
    rows = client.query(person).order_by(person.id).all()
    assert [(r.id, type(r)) for r in rows] == [
        (1, employee),
        (2, person),
        (3, employee),
        (4, person),
        (5, employee),
        (6, employee),
    ]
    assert sorted(r.salary or 0 for r in Query(employee, client).all()) == [0, 100, 200, 300]
    assert {r.id: r.salary for r in Query(person, client).all() if isinstance(r, employee)} == {
        1: 100,
        3: 200,
        5: None,
        6: 300,
    }


def test_legacy_mapped_processors_run_once(people):
    client, _, _ = people

    class Tagged(sa.TypeDecorator):
        impl = sa.String
        cache_ok = True

        def process_bind_param(self, value, dialect):
            return "tag:" + value

        def process_result_value(self, value, dialect):
            return "read:" + value

    class Item(client.Base):
        __tablename__ = "items"
        id = sa.Column(sa.Integer, primary_key=True)
        name = sa.Column("stored_name", Tagged)

    client.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, stored_name TEXT)")
    client.insert(Item, {"id": 1, "name": "a"})
    Query(Item, client).insert(id=2, name="b").execute()
    Query(Item, client).bulk_insert([{"id": 3, "name": "c"}, {"id": 4, "stored_name": "d"}]).execute()
    assert client.execute("SELECT stored_name FROM items ORDER BY id").fetchall() == [
        ("tag:a",),
        ("tag:b",),
        ("tag:c",),
        ("tag:d",),
    ]
    assert Query(Item, client).filter_by(id=1).one().name == "read:tag:a"
    assert Query(Item, client).filter_by(name="b").one_or_none().id == 2
    Query(Item, client).filter_by(name="b").update(name="updated").execute()
    assert client.execute("SELECT stored_name FROM items WHERE id=2").scalar() == "tag:updated"
    assert Query(Item, client).select(Item.name).filter_by(id=2).first().name == "read:tag:updated"
    assert Query(Item, client).select(Item.name).filter_by(id=2).scalar() == "read:tag:updated"

    Query(Item, client).filter_by(id=1).update(name=sa.func.upper(Item.name)).execute()
    assert client.execute("SELECT stored_name FROM items WHERE id=1").scalar() == "TAG:A"
    assert Query(Item, client).select("id AS name").filter_by(id=1).one().name == 1

    alias = Query(Item, client).select("stored_name AS name").filter_by(id=2)
    assert alias.one().name == alias.scalar() == "read:tag:updated"
    assert Query(Item, client).select("upper(stored_name) AS name").filter_by(id=2).one().name == "TAG:UPDATED"

    # A typed executor already applied the result processor.
    typed = client.execute(sa.select(Item.__table__).where(Item.id == 2))
    client.execute = Mock(return_value=typed)
    assert Query(Item, client).one().name == "read:tag:updated"


def test_legacy_enum_and_json(people):
    from decimal import Decimal
    from enum import Enum

    client, _, _ = people

    class Status(Enum):
        ACTIVE = 1

    class Record(client.Base):
        __tablename__ = "records"
        id = sa.Column(sa.Integer, primary_key=True)
        status = sa.Column(sa.Enum(Status))
        payload = sa.Column(sa.JSON)
        amount = sa.Column(sa.Numeric(8, 2))

    client.execute("CREATE TABLE records (id INTEGER PRIMARY KEY, status TEXT, payload TEXT, amount NUMERIC)")
    Query(Record, client).insert(id=1, status=Status.ACTIVE, payload={"n": 3}, amount=2.75).execute()
    row = Query(Record, client).filter_by(status=Status.ACTIVE).one()
    assert row.status is Status.ACTIVE and row.payload == {"n": 3}
    assert Query(Record, client).select("id AS payload").one().payload == 1
    assert isinstance(row.amount, Decimal) and row.amount == Decimal("2.75")


@pytest.mark.parametrize("name", ["derived", None])
def test_cte_expression_identity(people, name):
    client, person, _ = people
    # Text is emitted in the definition but does not export a proxy in q.c.
    q = sa.select(sa.text("42 AS marker"), person.id + 1, person.id + 2).cte(name)
    second = list(q.c)[1]
    assert [tuple(r) for r in client.query(q).filter(second > 3).order_by(second).all()] == [(3, 4)]
    assert client.query(second).order_by(second).first()[0] == 3


@pytest.mark.parametrize("name", ["selected", None])
def test_sources_and_reset(people, name):
    client, person, _ = people
    table = person.__table__
    assert len(client.query(table).all()) == 2
    selected = sa.select(table.c.id).where(table.c.display_name == "Ann").cte(name)
    query = client.query(selected).filter(selected.c.id > 0)
    assert query.count() == 1
    assert query.first()[0] == 1
    assert client.query(person.id).join(selected, person.id == selected.c.id).all()[0][0] == 1
    query = client.query(selected.c.id).group_by(selected.c.id).order_by(selected.c.id)
    assert query.group_by(None).order_by(None).all()[0][0] == 1


def test_write_names(people):
    client, person, _ = people
    client.insert(person, {"display_name": "C"})
    client.batch_insert(person, [{"name": "D"}, {"display_name": "E"}])
    Query(person, client).insert(name="F").bulk_insert([{"name": "G"}]).execute()
    assert client.query(person.name).count() == 7
    with pytest.raises(ValueError):
        client.insert(person, {"name": "C", "display_name": "D"})
    client.execute("CREATE TABLE orders (`order` INT)")
    client.execute("INSERT INTO orders VALUES (1)")
    client.query("orders").update({"order": 7}).execute()
    assert client.execute("SELECT * FROM orders").scalar() == 7


def test_account_context_and_grants():
    client = Mock()
    client.get_login_info.return_value = {"account": "tenant"}
    client.execute.return_value.rows = [("alice@localhost",)]
    manager = AccountManager(client)
    user = manager.get_current_user()
    assert user.account == "tenant" and user.status is None
    altered = manager.alter_user("alice", password="updated")
    assert altered.account == "tenant" and altered.created_time is None and altered.status is None
    client.execute.return_value.rows = [
        ("grant create table on database * to dev,qa with grant option;",),
        ("unknown",),
    ]
    grant, raw = manager.list_grants()
    assert (grant.privilege, grant.object_type, grant.object_name, grant.user, grant.grant_option) == (
        "create table",
        "database",
        "*",
        "dev,qa",
        True,
    )
    assert raw.privilege is None and raw.grant_statement == "unknown"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "manager,method,args,error",
    [
        (AccountManager, "create_role", ("dev",), AccountError),
        (AccountManager, "alter_account", ("tenant", "admin"), AccountError),
        *[
            (cls, method, args, AccountError)
            for cls in (AccountManager, AsyncAccountManager)
            for method, args in (("create_account", ("tenant", "admin", "pw")), ("create_user", ("alice", "pw")))
        ],
        *[
            (cls, method, args, PubSubError)
            for cls in (PubSubManager, AsyncPubSubManager)
            for method, args in (
                ("create_subscription", ("sub", "pub", "tenant")),
                ("alter_publication", ("pub", "tenant")),
            )
        ],
    ],
)
async def test_acknowledged_write(manager, method, args, error):
    asynchronous = manager in (AsyncAccountManager, AsyncPubSubManager)
    client = AsyncClient() if asynchronous else Client()
    execute = AsyncMock if asynchronous else Mock
    failure = RuntimeError("readback")
    client.execute = execute(side_effect=[object(), failure])
    with pytest.raises(error) as raised:
        result = getattr(manager(client), method)(*args)
        if asynchronous:
            await result
    assert client.execute.call_count == 2
    assert raised.value.statement_acknowledged is True
    assert raised.value.committed is None
    assert raised.value.phase == "metadata_readback"
    assert "readback" in str(raised.value.__cause__)
    client.execute = execute(side_effect=failure)
    with pytest.raises(error) as rejected:
        result = getattr(manager(client), method)(*args)
        if asynchronous:
            await result
    assert not rejected.value.statement_acknowledged
    assert client.execute.call_count == 1


@pytest.mark.asyncio
async def test_later_tn_failure():
    client = Mock()
    response = SimpleNamespace(rows=[('{"result":[{"returnStr":"OK"},{"returnStr":"failed"}]}',)])
    client.execute.return_value = response
    with pytest.raises(MoCtlError, match="failed"):
        MoCtlManager(client).increment_checkpoint()
    client.execute = AsyncMock(return_value=response)
    with pytest.raises(MoCtlError, match="failed"):
        await AsyncMoCtlManager(client).increment_checkpoint()


@pytest.mark.asyncio
async def test_async_write_mapping(people):
    _, person, _ = people
    client = AsyncClient()
    client.execute = AsyncMock()
    await client.insert(person, {"display_name": "Ann"})
    await client.batch_insert(person, [{"name": "Ben"}])
    await client.query(person).update({"name": "Cara"}).where("id = ?", 1).execute()
    assert client.execute.await_count == 3
    for call in client.execute.await_args_list:
        assert "display_name" in str(call.args[0])


@pytest.mark.parametrize("kind,column", [("invalid", "embedding"), ("hnsw", "id"), ("ivfflat", "id")])
def test_preflight_before_ddl(kind, column):
    client = Client()
    client.get_sqlalchemy_engine = Mock()
    with pytest.raises(ValueError):
        client.create_table_with_index(
            "docs",
            {"id": "int", "embedding": "vecf32(3)"},
            [
                {"name": "first_idx", "column": "embedding", "type": "ivfflat"},
                {"name": "bad_idx", "column": column, "type": kind},
            ],
        )
    client.get_sqlalchemy_engine.assert_not_called()


def test_invalid_index_leaves_caller_metadata_reusable():
    client = Client()
    metadata = sa.MetaData()
    existing = sa.Table("existing", metadata, sa.Column("id", sa.Integer))
    engine = sa.create_engine("sqlite://")
    client.get_sqlalchemy_engine = Mock(return_value=engine)
    columns = {"id": "bigint", "v": "vecf32(3)"}
    with pytest.raises(ValueError, match="Unsupported index type"):
        client.create_table_with_index(
            "docs", columns, [{"name": "idx", "type": "bad", "column": "v"}], metadata=metadata
        )
    assert dict(metadata.tables) == {"existing": existing}
    client.get_sqlalchemy_engine.assert_not_called()
    client.create_table_with_index("docs", columns, metadata=metadata)
    assert sa.inspect(engine).has_table("docs") and "docs" in metadata.tables
    engine.dispose()


@pytest.mark.parametrize("primary", [None, "int", "bigint unsigned"])
def test_hnsw_requires_signed_bigint_key(primary):
    client = Client()
    client.get_sqlalchemy_engine = Mock()
    with pytest.raises(ValueError, match="BIGINT"):
        client.create_table_with_index(
            "docs",
            {"id": primary or "int", "v": "vecf32(3)"},
            [{"name": "idx", "column": "v", "type": "hnsw"}],
            primary_key="id" if primary else None,
        )
    client.get_sqlalchemy_engine.assert_not_called()


@pytest.mark.parametrize("value", [True, 1.5, -1])
def test_numeric_options(value):
    client = Mock()
    for builder in (SimpleSearch("docs", ["body"]), AdvancedSearch(client)):
        for method in (builder.limit, builder.offset):
            with pytest.raises(ValueError):
                method(value)
        order = builder.set_order_by if isinstance(builder, SimpleSearch) else builder.order_by
        with pytest.raises(ValueError):
            order("score", "SIDEWAYS")
    with pytest.raises(PitrError):
        PitrManager(client).alter("restore", value, "d")
    client.execute.assert_not_called()


def test_feature_versions():
    manager = new_version_manager()
    manager.set_backend_version("0.0.1")
    assert not manager.is_feature_available("vector_search")
    assert not manager.is_feature_available("fulltext_search")
    manager.set_backend_version("2.0.0")
    assert manager.is_feature_available("vector_search")
    assert manager.is_feature_available("fulltext_search")


@pytest.mark.asyncio
@pytest.mark.parametrize("precision", ["f32", "f64", "f16", "bf16", "int8", "uint8", "f8", "f4"])
async def test_vector_dimensions(precision):
    dtype = f"VEC{precision.upper()}(2)"
    schema = SimpleNamespace(rows=[("id", "bigint", "NO", "PRI"), ("embedding", dtype, "YES", "")])
    ddl = SimpleNamespace(
        rows=[("docs", f"CREATE TABLE docs (id BIGINT PRIMARY KEY, other vecf32(3), `embedding` {dtype} DEFAULT NULL)")]
    )
    for asynchronous in (False, True):
        client = Mock()
        mock = AsyncMock if asynchronous else Mock
        index = PineconeCompatibleIndex(client, "docs", "embedding")
        search = client.vector_ops.similarity_search = mock(return_value=[])
        invalid = [[], [1], [1, 2, 3]]
        if precision in ("int8", "uint8"):
            invalid.extend([[0.5, 1], [-129, 1], [256, 1], [-1, 1] if precision == "uint8" else [128, 1]])
        client.execute = mock(side_effect=[schema, ddl] * (len(invalid) + 1))
        for vector in invalid:
            with pytest.raises(ValueError, match="Vector"):
                if asynchronous:
                    await index.query_async(vector)
                else:
                    index.query(vector)
        search.assert_not_called()
        if asynchronous:
            await index.query_async([1.0, 2])
        else:
            index.query([1.0, 2])
        search.assert_called_once()
        values = search.call_args.kwargs["query_vector"]
        assert values == [1, 2]
        if precision in ("int8", "uint8"):
            assert all(type(v) is int for v in values)


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_joined_base_loads_subtype_state(asynchronous):
    client = AsyncClient() if asynchronous else Client()
    base = sa.orm.declarative_base()

    class Person(base):
        __tablename__ = "people"
        id = sa.Column(sa.Integer, primary_key=True)
        kind = sa.Column(sa.String)
        marker = sa.Column("_mo_subtype_0", sa.Integer, default=17)
        __mapper_args__ = {"polymorphic_on": kind, "polymorphic_identity": "person"}

    class Employee(Person):
        __tablename__ = "employees"
        id = sa.Column(sa.ForeignKey(Person.id), primary_key=True)
        salary = sa.Column(sa.Integer)
        __mapper_args__ = {"polymorphic_identity": "employee"}

    class Contractor(Person):
        __tablename__ = "contractors"
        id = sa.Column(sa.ForeignKey(Person.id), primary_key=True)
        salary = sa.Column(sa.Integer)
        __mapper_args__ = {"polymorphic_identity": "contractor"}

    engine = sa.create_engine("sqlite://")
    try:
        base.metadata.create_all(engine)
        with engine.begin() as conn:
            conn.execute(
                Person.__table__.insert(),
                [{"id": 1, "kind": "employee"}, {"id": 2, "kind": "person"}, {"id": 3, "kind": "contractor"}],
            )
            conn.execute(Contractor.__table__.insert(), {"id": 3, "salary": 300})
            conn.execute(Employee.__table__.insert(), {"id": 1, "salary": 100})

            def execute(sql, params=None, **kwargs):
                return conn.exec_driver_sql(sql, tuple(params or ()))

            client.execute = AsyncMock(side_effect=execute) if asynchronous else execute
            result = client.query(Person).order_by(Person.id).all()
            rows = await result if asynchronous else result
            assert [type(row) for row in rows] == [Employee, Person, Contractor]
            assert (rows[0].salary, rows[2].salary) == (100, 300)
            assert rows[0].marker == 17

            # The subclass already owns the JOIN to its base table. Neither
            # ordering by its base nor switching to entity output adds a source.
            query = client.query(sa.func.count()).select(Employee.salary).order_by(Person.id)
            result = query.all()
            rows = await result if asynchronous else result
            assert [row[0] for row in rows] == [100]
            result = query.select(Employee).all()
            rows = await result if asynchronous else result
            assert [(row[0].id, row[0].salary) for row in rows] == [(1, 100)]

            # A sort key must not silently replace a base table with an
            # inner join that discards rows belonging to sibling subclasses.
            base_ids = client.query(sa.literal(1)).select(Person.__table__.c.id)
            with pytest.raises(ValueError, match="explicit JOIN"):
                result = base_ids.order_by(Employee.salary).all()
                if asynchronous:
                    await result

            for target in (Person, sa.orm.aliased(Person, name="ap")):
                result = client.query(target).filter("id = ?", 1).first()
                employee = await result if asynchronous else result
                assert type(employee) is Employee and employee.salary == 100

            # The caller can still join the child table and reference its columns.
            child = Employee.__table__
            for predicate in [(child.c.salary == 100,), ("salary = ?", 100)]:
                joined = client.query(Person).join(child, Person.id == child.c.id).filter(*predicate)
                result = joined.all()
                rows = await result if asynchronous else result
                assert [(type(row), row.id, row.salary) for row in rows] == [(Employee, 1, 100)]

            mixed = client.query(Person, Person.kind).alias("p").order_by(Person.id)
            result = mixed.all()
            rows = await result if asynchronous else result
            assert rows[0].Person.salary == 100 and rows[0][1] == "employee"
            assert type(rows[1][0]) is Person
            assert "JOIN" not in client.query(Person).select(Person.id)._build_sql()[0]

            if not asynchronous:
                from matrixone.client import Session

                with Session(bind=conn, client=client) as session:
                    employee = session.query(Person).order_by(Person.id).first()
                    assert type(employee) is Employee and "salary" not in sa.inspect(employee).unloaded
                    assert employee.salary == 100
    finally:
        engine.dispose()
