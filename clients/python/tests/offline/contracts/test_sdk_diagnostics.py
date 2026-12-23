# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

import datetime as dt
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from prompt_toolkit.history import FileHistory

from matrixone import cdc, cli_tools
from matrixone.exceptions import QueryError
from matrixone.logger import MatrixOneLogger


def test_logger_update_validates_the_whole_request():
    logger = MatrixOneLogger(sql_log_mode='off', slow_query_threshold=1)
    with pytest.raises(ValueError):
        logger.update_config(sql_log_mode='full', slow_query_threshold=-1)
    assert logger.sql_log_mode == 'off'
    with pytest.raises(ValueError):
        logger.update_config(slow_query_threshold=3, max_sql_display_length=0)
    assert logger.slow_query_threshold == 1
    logger.update_config(sql_log_mode='full', slow_query_threshold=2)
    assert (logger.sql_log_mode, logger.slow_query_threshold) == ('full', 2)


def test_history_preserves_records(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    cli = cli_tools.MatrixOneCLI()
    history = FileHistory(str(tmp_path / 'history'))
    for command in ['sql SELECT 1', 'sql SELECT 2\nFROM orders', 'sql SELECT 1']:
        history.append_string(command)
    cli.session = SimpleNamespace(history=history)
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', True)
    cli.onecmd('history 1')
    out = capsys.readouterr().out
    assert '3. sql SELECT 1' in out and 'FROM orders' not in out
    cli.onecmd('history')
    out = capsys.readouterr().out
    assert out.count('sql SELECT 1') == 2 and 'sql SELECT 2\nFROM orders' in out
    cli.onecmd('history -1')
    assert 'Invalid number' in capsys.readouterr().out


@pytest.fixture
def clock(monkeypatch):
    class Fixed(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2025, 11, 6, 10, 45, tzinfo=tz)

    monkeypatch.setattr(cdc, 'datetime', SimpleNamespace(datetime=Fixed, timezone=dt.timezone, timedelta=dt.timedelta))


def test_show_cdc_fallback_respects_offsets_and_fractional_seconds(clock):
    checkpoint = """{
        "db.orders": 2025-11-06 10:35:00 +0000 UTC,
        "db.products": 2025-11-06 18:30:00.123456789 +0800 CST,
        "db.fresh": 2025-11-06 04:35:00.000001 -0600 CST,
        "db.invalid": 2025-11-06 10:20:00 +0860 CST,
    }"""

    def execute(sql):
        if sql == 'SHOW CDC ALL':
            return SimpleNamespace(rows=[('id', 'sync', None, None, 'running', None, checkpoint, None)])
        raise QueryError('permission denied', errno=1044)

    manager = cdc.CDCManager(SimpleNamespace(execute=execute))
    assert [mark.table for mark in manager.list_late_table_watermarks()] == ['orders', 'products']


@pytest.mark.parametrize(
    'option, late',
    [
        ('', False),
        ('10', True),
        ('--threshold=10m', True),
        ('--threshold=600s', True),
        ('--threshold=14m', False),
        ('--strict', True),
    ],
)
def test_health_distinguishes_explicit_duration_from_default(clock, option, late, capsys, monkeypatch):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    manager = cdc.CDCManager(None)
    task = SimpleNamespace(
        task_id='1', task_name='sync', state='running', err_msg=None, additional_config={'Frequency': '5m'}
    )
    mark = cdc.CDCWatermarkInfo('1', 'sync', 'db', 'items', '2025-11-06 10:32:00 +0000 UTC', None)
    manager.list = Mock(return_value=[task])
    manager._list_watermarks = Mock(return_value=[mark])
    cli_tools.MatrixOneCLI(SimpleNamespace(cdc=manager)).onecmd('cdc_health ' + option)
    out = capsys.readouterr().out
    assert 'failed' not in out.lower()
    assert ('sync.db.items' in out) is late


@pytest.mark.asyncio
async def test_unmanageable_cdc_name_is_rejected_before_create():
    client = Mock()
    args = ("team's task", 'mysql://src', 'mysql', 'mysql://sink', 'db.t:db.t')
    with pytest.raises(ValueError, match='apostrophe'):
        cdc.CDCManager(client).create(*args)
    with pytest.raises(ValueError, match='apostrophe'):
        await cdc.AsyncCDCManager(client).create(*args)
    client.execute.assert_not_called()


def test_cdc_rejects_names_that_cannot_be_managed():
    manager = cdc.BaseCDCManager(None)
    with pytest.raises(ValueError, match='apostrophe'):
        manager._build_create_sql("team's copy", 'source', 'mysql', 'sink', 'db.*')


@pytest.mark.asyncio
async def test_async_cdc_health_matches_sync_with_tenant_fallback(clock):
    checkpoint = '{\n"db.orders": 2025-11-06 10:30:00 +0000 UTC (Failed, error: sink),\n}'
    rows = [
        ('1', 'sync', None, None, 'running', 'failed', checkpoint, None),
        ('2', 'paused', None, None, 'paused', None, checkpoint, None),
    ]

    def execute(sql):
        if sql == 'SHOW CDC ALL':
            return SimpleNamespace(rows=rows)
        raise QueryError('permission denied', errno=1044)

    async def run(sql):
        return execute(sql)

    sync = cdc.CDCManager(SimpleNamespace(execute=execute))
    manager = cdc.AsyncCDCManager(SimpleNamespace(execute=run))
    for method in ('list_failing_tasks', 'list_stuck_tasks'):
        tasks = await getattr(manager, method)()
        assert tasks == getattr(sync, method)()
        assert [task.task_name for task in tasks] == ['sync']
    options = dict(task_name='Sync', default_threshold=dt.timedelta(hours=1))
    assert await manager.list_late_table_watermarks(**options) == []
    options['thresholds'] = {'sync.orders': dt.timedelta(minutes=15)}
    marks = await manager.list_late_table_watermarks(**options)
    assert marks == sync.list_late_table_watermarks(**options)
    assert [mark.table for mark in marks] == ['orders']


@pytest.mark.asyncio
async def test_stuck_tasks_ignore_unrelated_checkpoints_but_validate_running_tasks():
    checkpoint = '{\n  "db.order"items": 2025-11-06 10:30:00 +0000 UTC(Failed, error: sink),\n}'
    rows = [
        ('1', 'active', None, None, 'running', None, checkpoint, None),
        ('2', 'paused', None, None, 'paused', None, 'invalid checkpoint', None),
    ]
    calls = []

    def execute(sql):
        calls.append(sql)
        if sql == 'SHOW CDC ALL':
            return SimpleNamespace(rows=rows)
        raise QueryError('permission denied', errno=1044)

    async def run(sql):
        return execute(sql)

    sync = cdc.CDCManager(SimpleNamespace(execute=execute))
    manager = cdc.AsyncCDCManager(SimpleNamespace(execute=run))
    assert [task.task_name for task in sync.list_stuck_tasks()] == ['active']
    assert [task.task_name for task in await manager.list_stuck_tasks()] == ['active']
    assert calls.count('SHOW CDC ALL') == 4
    assert sync.list_watermarks('active')[0].table == 'order"items'
    with pytest.raises(ValueError, match='watermark payload'):
        await manager.list_watermarks()
    rows[1] = (*rows[1][:4], 'running', *rows[1][5:])
    with pytest.raises(ValueError, match='watermark payload'):
        sync.list_stuck_tasks()
    with pytest.raises(ValueError, match='watermark payload'):
        await manager.list_stuck_tasks()


@pytest.mark.asyncio
async def test_stuck_tasks_do_not_match_a_recreated_task_by_name():
    rows = iter(
        [
            [('old', 'sync', None, None, 'running', None, '{}', None)],
            [('new', 'sync', None, None, 'running', None, 'unrelated checkpoint', None)],
        ]
    )

    async def run(sql):
        if sql == 'SHOW CDC ALL':
            return SimpleNamespace(rows=next(rows))
        raise QueryError('permission denied', errno=1044)

    assert await cdc.AsyncCDCManager(SimpleNamespace(execute=run)).list_stuck_tasks() == []
