# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Public mo-diag CDC status reports must reflect the observations available."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from matrixone import cli_tools
from matrixone.cdc import CDCManager, CDCWatermarkInfo


@pytest.fixture
def cli(monkeypatch):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    cdc = CDCManager(None)
    cdc.get = Mock()
    cdc.list_watermarks = Mock()
    return cli_tools.MatrixOneCLI(SimpleNamespace(cdc=cdc))


def mark(value, table='orders', task='sales'):
    return CDCWatermarkInfo('1', task, 'db', table, value, None)


def test_health_counts_each_lagging_task_once(cli, capsys):
    cdc = cli.client.cdc
    cdc.list = Mock(
        return_value=[
            SimpleNamespace(task_name=name, err_msg=None, state='running', additional_config={}, table_mapping=None)
            for name in ['sales', 'inventory']
        ]
    )
    lagging = [mark('1700000000000000000-1'), mark('1700000000000000000-2', 'items')]
    cdc.list_watermarks.side_effect = lambda name: [] if name == 'inventory' else lagging

    cli.onecmd('cdc_health --strict')
    output = capsys.readouterr().out
    assert 'Tables lagging beyond threshold (2)' in output
    assert 'Healthy tasks (no reported issues): 1' in output


@pytest.mark.parametrize('unreadable', [None, 'not-a-timestamp', '1700000000000000000-invalid'])
def test_task_does_not_guess_an_unreadable_watermark(cli, capsys, unreadable):
    cli.client.cdc.list_watermarks.return_value = [mark(unreadable), mark('1700000000000000000-1', 'items')]
    cli.onecmd('cdc_task sales --watermarks-only')
    output = capsys.readouterr().out
    assert 'on schedule' not in output
    assert 'unknown lag' in output
    assert 'Tables exceeding threshold: 1' in output
    assert 'Tables with unknown lag: 1' in output


def test_task_unavailable_watermarks_are_not_a_zero_observation(cli, capsys):
    cdc = cli.client.cdc
    cdc.list_watermarks.side_effect = RuntimeError('catalog unavailable')
    cdc.show_task = Mock(return_value=SimpleNamespace(rows=[('sales',)], columns=['task']))
    cli.onecmd('cdc_task sales --watermarks-only --details')
    output = capsys.readouterr().out
    assert 'Failed to load watermarks: catalog unavailable' in output
    assert 'No watermarks found' not in output
    assert 'Tables exceeding threshold: 0' not in output
    assert 'SHOW CDC TASK output' in output


def test_task_skipped_vs_empty_watermarks(cli, capsys):
    cdc = cli.client.cdc
    cdc.list_watermarks.return_value = []
    cli.onecmd('cdc_task sales --no-watermarks')
    output = capsys.readouterr().out
    assert 'Watermark listing skipped' in output
    assert 'Tables exceeding threshold: 0' not in output
    assert 'Late tables detected: 0' not in output
    cdc.list_watermarks.assert_not_called()

    cli.onecmd('cdc_task sales --watermarks-only')
    output = capsys.readouterr().out
    assert 'No watermarks found' in output
    assert 'Tables exceeding threshold: 0' in output


def test_task_reports_valid_future_timestamp_after_filter(cli, capsys):
    cli.client.cdc.list_watermarks.return_value = [mark('2099-12-31T00:00:00Z'), mark(None, 'items')]
    cli.onecmd('cdc_task sales --watermarks-only --table=orders')
    output = capsys.readouterr().out
    assert 'on schedule' in output
    assert 'unknown lag' not in output
    assert 'Tables exceeding threshold: 0' in output
