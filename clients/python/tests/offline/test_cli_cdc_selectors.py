# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Explicitly empty CDC selectors must not broaden inspections or allow actions."""

import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from matrixone import cli_tools
from matrixone.cdc import CDCWatermarkInfo


@pytest.fixture
def cli(monkeypatch):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    cdc = Mock()
    cdc.list.return_value = []
    cdc.list_failing_tasks.return_value = []
    cdc.list_stuck_tasks.return_value = []
    cdc.list_late_table_watermarks.return_value = []
    cdc.list_watermarks.return_value = [
        CDCWatermarkInfo('1', 'sales', 'shop', table, '2025-01-01T00:00:00Z', None)
        for table in ('orders', 'products')
    ]
    return cli_tools.MatrixOneCLI(SimpleNamespace(cdc=cdc))


@pytest.mark.parametrize(
    'command, option',
    [
        ('cdc_health --task=', '--task'),
        ('cdc_task sales --watermarks-only --table=', '--table'),
        ('cdc_task sales --pause --table=', '--table'),
        ('cdc_task sales --table --strict', '--table'),
    ],
)
def test_invalid_filter_stops_before_cdc_access(cli, capsys, command, option):
    assert not cli.onecmd(command)
    assert cli.client.cdc.mock_calls == []
    assert f'{option} requires a value' in capsys.readouterr().out


@pytest.mark.parametrize('args', [[''], ['   '], ['sales', '--table='], ['sales', '--table', '  ']])
def test_cdc_show_rejects_blank_selectors_before_connect(monkeypatch, capsys, args):
    connect = Mock()
    monkeypatch.setattr(cli_tools, '_create_connected_client', connect)
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    monkeypatch.setattr(sys, 'argv', ['mo-diag', 'cdc', 'show', *args])
    with pytest.raises(SystemExit) as exc:
        cli_tools.main_cli()
    assert exc.value.code == 2
    assert 'non-empty' in capsys.readouterr().err
    connect.assert_not_called()


@pytest.mark.parametrize('task', [None, 'sales'])
def test_health_preserves_omitted_and_named_task(cli, task):
    cli.onecmd('cdc_health' if task is None else f'cdc_health --task={task}')
    cli.client.cdc.list.assert_called_once_with(task)
    assert cli.client.cdc.list_late_table_watermarks.call_args.kwargs['task_name'] == task


@pytest.mark.parametrize('selector', ['', '--table orders', '--table=shop.orders'])
def test_table_filter_preserves_scope(cli, capsys, selector):
    cli.onecmd(f'cdc_task sales --watermarks-only {selector}')
    output = capsys.readouterr().out
    assert 'shop.orders' in output
    assert ('shop.products' in output) == (not selector)
