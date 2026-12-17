# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""mo-diag history should display whole commands in execution order."""

from types import SimpleNamespace

import pytest
from prompt_toolkit.history import FileHistory

from matrixone import cli_tools


@pytest.fixture
def cli(tmp_path, monkeypatch):
    monkeypatch.setattr(cli_tools.Path, 'home', lambda: tmp_path)
    history = FileHistory(str(tmp_path / '.mo_diag_history'))
    monkeypatch.setattr(cli_tools, 'PromptSession', lambda **kwargs: SimpleNamespace(history=kwargs['history']))
    for command in ['sql SELECT 1', 'sql SELECT 2\nFROM orders', 'sql SELECT 1']:
        history.append_string(command)
    return cli_tools.MatrixOneCLI()


def test_history_counts_repeated_and_multiline_commands(cli, capsys):
    cli.onecmd('history 2')
    output = capsys.readouterr().out
    assert '2. sql SELECT 2\nFROM orders' in output
    assert '3. sql SELECT 1' in output
    assert '3 commands in history' in output
    assert output.count('sql SELECT 1') == 1


def test_history_last_command_is_the_most_recent_occurrence(cli, capsys):
    cli.onecmd('history 1')
    output = capsys.readouterr().out
    assert 'sql SELECT 1' in output
    assert 'FROM orders' not in output


def test_history_rejects_negative_count(cli, capsys):
    cli.onecmd('history -1')
    assert 'Invalid number' in capsys.readouterr().out
