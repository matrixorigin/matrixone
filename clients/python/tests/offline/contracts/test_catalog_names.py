# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
from unittest.mock import AsyncMock, Mock

import pytest

from matrixone import AsyncClient, Client
from matrixone.client import ResultSet
from matrixone.exceptions import AccountError, PubSubError, QueryError


def catalog(sql):
    if sql == 'SHOW ACCOUNTS':
        return ResultSet(['account_name', 'admin_name'], [('tenant', 'admin')])
    if sql == 'SHOW ROLES':
        return ResultSet([], [('reader', 1)])
    if sql == 'SHOW SUBSCRIPTIONS':
        return ResultSet([], [('pub', 'owner', 'db', '*', None, None, sub) for sub in (None, 'localdb')])
    if 'mo_catalog.mo_cdc_' in sql:
        assert "task_name = 'job'" in sql
        raise QueryError('Object not found: mo_catalog.mo_cdc_task does not exist', errno=1146)
    if sql == 'SHOW CDC ALL':
        return ResultSet([], [(1, name, '', '', 'running', '', '', '') for name in ('other', 'job')])
    assert sql.startswith(('CREATE ', 'DROP DATABASE ')), sql
    return ResultSet([], [])


def test_create_and_lookup_normalized_names():
    client = Client()
    client._initialize_managers()
    client.execute = Mock(side_effect=catalog)
    assert client.account.create_account('Tenant', 'admin', 'pwd').name == 'tenant'
    assert client.account.create_role('Reader').name == 'reader'
    assert client.pubsub.create_subscription('LocalDB', 'pub', 'owner').sub_name == 'localdb'
    client.pubsub.drop_subscription('LocalDB')
    client.execute.assert_called_with('DROP DATABASE `localdb`')
    assert client.cdc.get('Job').task_name == 'job'
    assert client.cdc.exists('Job')
    assert [task.task_name for task in client.cdc.list('Job')] == ['job']


@pytest.mark.asyncio
async def test_async_catalog_names():
    client = AsyncClient()
    client.execute = AsyncMock(side_effect=catalog)
    assert (await client.account.create_account('Tenant', 'admin', 'pwd')).name == 'tenant'
    assert (await client.pubsub.create_subscription('LocalDB', 'pub', 'owner')).sub_name == 'localdb'
    assert (await client.cdc.get('Job')).task_name == 'job'
    assert await client.cdc.exists('Job')


@pytest.mark.parametrize(
    'name, expected',
    [
        ('db.order', '`db`.`order`'),
        ('`d.b`.`a``b`', '`d.b`.`a``b`'),
        ('plain', '`plain`'),
        ('*', '*'),
        ('*.*', '*.*'),
        ('db.*', '`db`.*'),
        ('`d.b`.*', '`d.b`.*'),
        ('db.`*`', '`db`.`*`'),
    ],
)
def test_privilege_targets(name, expected):
    client = Client()
    client._initialize_managers()
    client.execute = Mock()
    client.account.grant_privilege('SELECT', 'TABLE', name, to_role='reader')
    client.execute.assert_called_once_with(f'GRANT SELECT ON TABLE {expected} TO `reader`')
    client.account.revoke_privilege('SELECT', 'TABLE', name, from_role='reader')
    client.execute.assert_called_with(f'REVOKE SELECT ON TABLE {expected} FROM `reader`')


def test_no_partial_match_or_unverified_drop():
    client = Client()
    client._initialize_managers()
    client.execute = Mock(side_effect=catalog)
    with pytest.raises(AccountError, match='not found'):
        client.account.get_role('Read')
    with pytest.raises(PubSubError, match='not found'):
        client.pubsub.drop_subscription('Local')
    client.execute.assert_called_with('SHOW SUBSCRIPTIONS')
    with pytest.raises(AccountError):
        client.account.grant_privilege('SELECT', 'TABLE', 'db..order', to_role='reader')
    assert client.execute.call_count == 2
