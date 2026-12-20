# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Report the result of a CDC action separately from the subsequent status read."""

from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from matrixone import cli_tools
from matrixone.cdc import CDCManager


def task(state):
    row = ('id', 'sales', None, None, 'mysql', None, None, None, None, state, None, 0, None, None, None)
    return SimpleNamespace(rows=[row])


@pytest.fixture
def cli(monkeypatch):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    client = SimpleNamespace(execute=Mock())
    client.cdc = CDCManager(client)
    return cli_tools.MatrixOneCLI(client)


@pytest.mark.parametrize(
    'action, label, sql',
    [
        ('pause', 'paused', 'PAUSE CDC TASK sales'),
        ('resume', 'resumed', 'RESUME CDC TASK sales'),
        ('restart', 'restarted', "RESUME CDC TASK sales 'restart'"),
    ],
)
def test_successful_action_with_failed_refresh(cli, capsys, action, label, sql):
    execute = cli.client.execute
    execute.side_effect = [task('old_state'), None, RuntimeError('read unavailable')]
    cli.onecmd(f'cdc_task sales --{action} --details')
    output = capsys.readouterr().out
    assert output.count(f"'sales' {label} successfully") == 1
    assert f'Failed to {action}' not in output
    assert 'refresh' in output and 'read unavailable' in output
    assert 'old_state' not in output
    initial = execute.call_args_list[0]
    assert execute.call_args_list == [initial, call(sql), initial]


def test_failed_action_does_not_refresh(cli, capsys):
    execute = cli.client.execute
    execute.side_effect = [task('running'), RuntimeError('action rejected')]
    cli.onecmd('cdc_task sales --pause')
    output = capsys.readouterr().out
    assert "Failed to pause task 'sales': action rejected" in output
    assert 'successfully' not in output
    assert execute.call_args_list[1:] == [call('PAUSE CDC TASK sales')]


def test_successful_refresh_shows_current_state(cli, capsys):
    cli.client.execute.side_effect = [task('running'), None, task('paused')]
    cli.onecmd('cdc_task sales --pause --no-watermarks')
    output = capsys.readouterr().out
    assert "'sales' paused successfully" in output
    assert 'State: paused' in output
    assert 'State: running' not in output
