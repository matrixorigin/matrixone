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

    class Person(client.Base):
        __tablename__ = "people"
        id = sa.Column(sa.Integer, primary_key=True)
        name = sa.Column("display_name", sa.String)
        nickname = synonym("name")
        kind = sa.Column(sa.String)
        __mapper_args__ = {"polymorphic_on": kind, "polymorphic_identity": "person"}

        def __init__(self):
            raise AssertionError("database loads must bypass constructors")

    class Employee(Person):
        salary = sa.Column(sa.Integer)
        __mapper_args__ = {"polymorphic_identity": "employee"}

    engine = sa.create_engine("sqlite://")
    client.Base.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.exec_driver_sql("INSERT INTO people VALUES (1,'Ann','employee',100),(2,'Ben','person',NULL)")
        client.execute = lambda sql, params=None, **kw: conn.exec_driver_sql(sql, tuple(params or ()))
        yield client, Person, Employee
    engine.dispose()


def test_mapped_rows_and_filter(people):
    client, person, employee = people
    rows = client.query(person).order_by(person.id).all()
    assert type(rows[0]) is employee and rows[0].salary == 100
    assert type(rows[1]) is person and not hasattr(rows[1], "salary")
    assert client.query(person).filter_by(nickname="Ann").first().id == 1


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


def test_preflight_before_ddl():
    client = Client()
    client.create_table = Mock()
    with pytest.raises(ValueError):
        client.create_table_with_index("docs", {"id": "int"}, [{"name": "idx", "column": "id", "type": "invalid"}])
    client.create_table.assert_not_called()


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
async def test_vector_dimensions():
    client = Mock()
    index = PineconeCompatibleIndex(client, "docs", "embedding")
    schema = SimpleNamespace(rows=[("id", "int", "NO", "PRI"), ("embedding", "vecf32(2)", "YES", "")])
    index._get_index_info = Mock(return_value={"dimensions": 2})
    index._get_index_info_async = AsyncMock(return_value={"dimensions": 2})
    for vector in ([], [1], [1, 2, 3]):
        client.execute = Mock(return_value=schema)
        with pytest.raises(ValueError, match="Vector"):
            index.query(vector)
        client.execute = AsyncMock(return_value=schema)
        with pytest.raises(ValueError, match="Vector"):
            await index.query_async(vector)
    client.vector_ops.similarity_search.assert_not_called()
