# Copyright 2021 - 2022 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import sqlalchemy as sa
from sqlalchemy.orm import declarative_base

from matrixone import AsyncClient, Client
from matrixone.client import ResultSet
from matrixone.exceptions import PubSubError, QueryError
from matrixone.metadata import MetadataManager
from matrixone.pubsub import AsyncPubSubManager, PubSubManager
from matrixone.search_vector_index import PineconeCompatibleIndex
from matrixone.vector_manager import AsyncVectorManager, VectorManager


def test_bulk_insert_commits_and_select_still_buffers():
    class Item(declarative_base()):
        __tablename__ = 'items'
        id = sa.Column(sa.Integer, primary_key=True)

    client = Client()
    client._engine = sa.create_engine('sqlite://')
    try:
        Item.metadata.create_all(client._engine)
        result = client.execute(sa.insert(Item), [{'id': 1}, {'id': 2}])
        assert result.affected_rows == 2
        assert client.execute(sa.select(Item.id).order_by(Item.id)).rows == [(1,), (2,)]
    finally:
        client._engine.dispose()


@pytest.mark.asyncio
async def test_disconnect_finishes_cleanup_after_multiple_errors():
    client = AsyncClient()
    analytics = client._analytics = AsyncMock()
    analytics.disconnect.side_effect = RuntimeError('analytics')
    pool = SimpleNamespace(close=Mock(side_effect=ValueError('pool')), wait_closed=AsyncMock())
    engine = client._engine = SimpleNamespace(_pool=pool, dispose=AsyncMock())
    client._connection = object()
    with pytest.raises(RuntimeError, match='analytics'):
        await client.disconnect()
    analytics.disconnect.side_effect = None
    await client.disconnect()
    pool.close.assert_called_once()
    pool.wait_closed.assert_awaited_once()
    engine.dispose.assert_awaited_once()
    assert client._engine is client._connection is None


@pytest.mark.asyncio
@pytest.mark.parametrize('asynchronous', [False, True])
async def test_drop_only_a_subscription(asynchronous):
    row = ('pub', 'account', 'db', '*', '', None, 'sub`db')
    execute = AsyncMock() if asynchronous else Mock()
    execute.side_effect = [SimpleNamespace(rows=[]), SimpleNamespace(rows=[row]), object()]
    manager = (AsyncPubSubManager if asynchronous else PubSubManager)(SimpleNamespace(execute=execute))
    with pytest.raises(PubSubError):
        if asynchronous:
            await manager.drop_subscription('ordinary')
        else:
            manager.drop_subscription('ordinary')
    if asynchronous:
        assert await manager.drop_subscription('sub`db')
    else:
        assert manager.drop_subscription('sub`db')
    assert [call.args[0] for call in execute.call_args_list] == [
        'SHOW SUBSCRIPTIONS',
        'SHOW SUBSCRIPTIONS',
        'DROP DATABASE `sub``db`',
    ]


def test_bad_projection_does_not_issue_a_scan():
    client = Mock()
    with pytest.raises(ValueError, match='rows_count'):
        MetadataManager(client).scan('db', 'items', columns=['rows_cnt', 'rows_count'])
    client.execute.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('kwargs', [dict(limit='1 OR 1=1'), dict(query_vector=['invalid'])])
async def test_rank_rejects_invalid_data_before_execution(kwargs):
    args = dict(table_name='items', vector_column='order', query_vector=[1.0])
    args.update(kwargs)
    executor = Mock()
    with pytest.raises(QueryError):
        VectorManager(executor).search_with_rank(**args)
    with pytest.raises(QueryError):
        await AsyncVectorManager(executor).search_with_rank(**args)
    executor.execute.assert_not_called()


def test_index_stats_uses_literal_names_and_quoted_table_components():
    client = Mock()
    client.execute.side_effect = [[('entries', 'internal`name')], ResultSet([], [])]
    VectorManager(client).get_ivf_stats("t's", "v's", "d'b")
    lookup, distribution = [call.args[0] for call in client.execute.call_args_list]
    assert all(value in lookup for value in ("'t''s'", "'v''s'", "'d''b'"))
    assert "`d'b`.`internal``name`" in distribution


@pytest.mark.asyncio
@pytest.mark.parametrize('asynchronous', [False, True])
async def test_pinecone_reserved_identifiers(asynchronous):
    client = Mock()
    client.vector_ops = (AsyncVectorManager if asynchronous else VectorManager)(client)
    schema = SimpleNamespace(rows=[('ilike', '', '', 'PRI'), ('minus',), ('v.x',)])
    ddl = ResultSet(
        [],
        [
            (
                'items',
                'CREATE TABLE items (`ilike` INT PRIMARY KEY, `minus` TEXT, `v.x` VECF32(1), KEY iv USING ivfflat (`v.x`) LISTS 1)',
            )
        ],
    )
    result = ResultSet(['ilike', 'minus', 'v.x', 'distance'], [('a', 'g', '[1]', 0)])
    client.execute = (AsyncMock if asynchronous else Mock)(side_effect=[schema, ddl, result, ddl, schema, None])
    index = PineconeCompatibleIndex(client, 'items', 'v.x')
    if asynchronous:
        response = await index.query_async([1.0], include_values=True)
        await index.delete_async(['a'])
    else:
        response = index.query([1.0], include_values=True)
        index.delete(['a'])
    assert response.matches[0].metadata == {'minus': 'g'}
    assert response.matches[0].values == [1.0]
    assert 'SELECT `ilike`, `minus`, `v.x`, l2_distance(`v.x`,' in client.execute.call_args_list[2].args[0]
    assert '`ilike` IN' in client.execute.call_args_list[-1].args[0]


def test_rank_preserves_identifier_and_mode():
    client = Mock()
    client.execute.return_value = ResultSet([], [])
    VectorManager(client).search_with_rank("items", "order", [1, 0], limit=2, rank_mode="post")
    sql = client.execute.call_args.args[0]
    assert "l2_distance(`order`, '[1,0]')" in sql
    assert sql.endswith("LIMIT 2 BY RANK WITH OPTION 'mode=post'")


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_pinecone_batch_and_stored_distance(asynchronous):
    client = AsyncClient() if asynchronous else Client()
    client._vector = (AsyncVectorManager if asynchronous else VectorManager)(client)
    schema = ResultSet([], [('ilike', '', '', 'PRI'), ('distance',), ('_distance_0',), ('v.x',)])
    result = ResultSet(['ilike', '_distance_1', '_distance_0', 'distance'], [('a', 'near', 9, 0.25)])
    ddl = ResultSet(
        [], [('items', 'CREATE TABLE items (`ilike` INT PRIMARY KEY, distance TEXT, _distance_0 INT, `v.x` VECF32(1))')]
    )
    client.execute = (AsyncMock if asynchronous else Mock)(side_effect=[schema, ResultSet([], []), schema, ddl, result])
    index = PineconeCompatibleIndex(client, 'items', 'v.x')
    data = [{'ilike': 'a', 'distance': 'near', '_distance_0': 9, 'v.x': [1.0]}]
    if asynchronous:
        await index.batch_insert_async(data)
        response = await index.query_async([1.0])
    else:
        index.batch_insert(data)
        response = index.query([1.0])
    calls = client.execute.call_args_list
    assert '(`ilike`, `distance`, `_distance_0`, `v.x`)' in calls[1].args[0]
    assert '`distance` AS `_distance_1`' in calls[-1].args[0]
    assert response.matches[0].metadata == {'distance': 'near', '_distance_0': 9}
    assert response.matches[0].score == 0.25


@pytest.mark.parametrize(
    'metric, distances, scores',
    [
        ('cosine', [0, 1, 2], [1, 0, -1]),
        ('ip', [-10, -1, 2], [10, 1, -2]),
        ('l2', [0, 1, 2], [0, 1, 2]),
    ],
)
def test_pinecone_metric_scores(metric, distances, scores):
    index = PineconeCompatibleIndex(None, 'items', 'v')
    rows = [{'id': i, 'distance': d} for i, d in enumerate(distances)]
    result = index._materialize_matches(rows, 'id', {'id': 'id'}, {'metric': metric}, '')
    assert [(m.id, m.score) for m in result.matches] == [(str(i), s) for i, s in enumerate(scores)]


def test_export_empty_stage_filename_never_writes_a_local_file():
    query = Client().query('items')
    query.export_to_file = Mock()
    with pytest.raises(ValueError, match='filename'):
        query.export_to('archive', '')
    query.export_to_file.assert_not_called()
    query.export_to('archive')
    query.export_to_file.assert_called_once_with('archive')


@pytest.mark.asyncio
@pytest.mark.parametrize('client_type', [Client, AsyncClient])
async def test_failed_connect_does_not_publish_login_info(client_type, monkeypatch):
    from matrixone.exceptions import ConnectionError

    client = client_type()
    factory = '_create_engine' if client_type is Client else '_create_async_engine'
    monkeypatch.setattr(client, factory, Mock(side_effect=RuntimeError('connection failed')))
    with pytest.raises(ConnectionError):
        if client_type is Client:
            client.connect(user='previous', database='test')
        else:
            await client.connect(user='previous', database='test')
    assert not client.connected()
    assert client.get_login_info() is None
