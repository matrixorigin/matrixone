# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Distinguish a CDC action's result from the subsequent status read."""

from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from matrixone import cli_tools


@pytest.mark.parametrize('action, label', [('pause', 'paused'), ('resume', 'resumed'), ('restart', 'restarted')])
def test_completed_action_with_failed_refresh(action, label, monkeypatch, capsys):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    cdc = Mock()
    cdc.get.side_effect = [SimpleNamespace(task_name='sales'), RuntimeError('read unavailable')]
    cli_tools.MatrixOneCLI(SimpleNamespace(cdc=cdc)).onecmd(f'cdc_task sales --{action}')
    output = capsys.readouterr().out
    assert f"'sales' {label} successfully" in output
    assert f'Failed to {action}' not in output
    assert 'refresh' in output and 'read unavailable' in output
    assert cdc.mock_calls == [call.get('sales'), getattr(call, action)('sales'), call.get('sales')]


def test_action_error_does_not_trigger_refresh(monkeypatch, capsys):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    cdc = Mock()
    cdc.pause.side_effect = RuntimeError('action rejected')
    cli_tools.MatrixOneCLI(SimpleNamespace(cdc=cdc)).onecmd('cdc_task sales --pause')
    output = capsys.readouterr().out
    assert "Failed to pause task 'sales': action rejected" in output
    assert 'successfully' not in output
    assert cdc.mock_calls == [call.get('sales'), call.pause('sales')]
