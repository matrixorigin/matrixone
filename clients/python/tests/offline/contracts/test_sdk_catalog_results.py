# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""The async and sync managers interpret the same catalog rows."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from matrixone.metadata import AsyncMetadataManager, MetadataManager
from matrixone.pubsub import AsyncPubSubManager, PubSubManager
from matrixone.stage import AsyncStageManager, StageManager


@pytest.fixture(params=[False, True], ids=['sync', 'async'])
def manager(request):
    async_mode = request.param
    execute = AsyncMock() if async_mode else Mock()
    client = SimpleNamespace(execute=execute)

    async def call(sync, asynchronous, method, *args, **kwargs):
        instance = (asynchronous if async_mode else sync)(client)
        result = getattr(instance, method)(*args, **kwargs)
        return await result if async_mode else result

    return execute, call


@pytest.mark.asyncio
async def test_publications_match_whole_targets_and_all_accounts(manager):
    execute, call = manager
    execute.return_value = SimpleNamespace(
        rows=[
            ('prefix', 'db', '*', 'team2'),
            ('suffix', 'db', '*', 'other,xteam'),
            ('one', 'db', '*', 'team'),
            ('many', 'db', '*', 'a, team,z'),
            ('all', 'db', '*', '*'),
            ('other', 'elsewhere', '*', '*'),
        ]
    )
    pubs = await call(PubSubManager, AsyncPubSubManager, 'list_publications', account='team', database='db')
    assert [p.name for p in pubs] == ['one', 'many', 'all']


@pytest.mark.asyncio
async def test_subscription_status_and_legacy_shape(manager):
    execute, call = manager
    execute.return_value = SimpleNamespace(
        rows=[
            ('pub', 'owner', None, None, None, None, name, None) + status
            for name, status in [('legacy', ()), ('normal', (0,)), ('denied', (1,)), ('deleted', (2,))]
        ]
    )
    managers = PubSubManager, AsyncPubSubManager
    subscriptions = await call(*managers, 'list_subscriptions')
    assert [sub.status for sub in subscriptions] == [0, 0, 1, 2]
    assert (await call(*managers, 'get_subscription', 'denied')).status == 1


@pytest.mark.asyncio
async def test_stage_absence_is_distinct_from_catalog_errors(manager):
    execute, call = manager
    args = StageManager, AsyncStageManager, 'exists', 'archive'
    execute.return_value = SimpleNamespace(rows=[])
    assert await call(*args) is False
    execute.return_value = SimpleNamespace(rows=[('archive', 's3://bucket', 'enabled', None, None)])
    assert await call(*args) is True
    failure = ValueError('invalid timestamp')
    execute.return_value = SimpleNamespace(fetchall=Mock(side_effect=failure))
    with pytest.raises(ValueError) as caught:
        await call(*args)
    assert caught.value is failure


@pytest.mark.asyncio
@pytest.mark.parametrize('field, expected, queries', [('rows_cnt', 7, 1), ('min', 3, 2)])
async def test_metadata_single_column(manager, field, expected, queries):
    execute, call = manager
    row = dict(
        col_name='id',
        object_name='obj',
        is_hidden=False,
        obj_loc='loc',
        create_ts='1',
        delete_ts='0',
        rows_cnt=7,
        null_cnt=0,
        compress_size=10,
        origin_size=20,
        min=3,
    )
    execute.return_value = SimpleNamespace(fetchall=lambda: [SimpleNamespace(_mapping=row)])
    rows = await call(MetadataManager, AsyncMetadataManager, 'scan', 'db', 'items', columns=field)
    assert rows == [{field: expected}]
    assert execute.call_count == queries
