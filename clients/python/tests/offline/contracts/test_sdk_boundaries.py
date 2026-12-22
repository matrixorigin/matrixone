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


def test_pinecone_reserved_identifiers():
    client = Mock()
    client.vector_ops = VectorManager(client)
    schema = SimpleNamespace(rows=[('order', '', '', 'PRI'), ('group',), ('embedding',)])
    client.execute.side_effect = [schema, ResultSet([], []), schema, None]
    index = PineconeCompatibleIndex(client, 'items', 'embedding')
    index._get_index_info = lambda: {'algorithm': 'ivf', 'metric': 'l2'}
    index.query([1.0])
    index.delete(['a'])
    assert 'SELECT `order`, `group`,' in client.execute.call_args_list[1].args[0]
    assert '`order` IN' in client.execute.call_args_list[-1].args[0]


def test_rank_preserves_identifier_and_mode():
    client = Mock()
    client.execute.return_value = ResultSet([], [])
    VectorManager(client).search_with_rank("items", "order", [1, 0], limit=2, rank_mode="post")
    sql = client.execute.call_args.args[0]
    assert "l2_distance(`order`, '[1,0]')" in sql
    assert sql.endswith("LIMIT 2 BY RANK WITH OPTION 'mode=post'")
