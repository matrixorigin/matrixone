# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""SQL errors fail one-shot diagnostics while interactive sessions remain usable."""

import logging
from pathlib import Path
import runpy
import sys
from unittest.mock import Mock

import pytest

import matrixone
from matrixone import cli_tools


@pytest.fixture
def sql_client(monkeypatch):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    client = Mock(spec=['connect', 'execute', 'disconnect'])
    client.execute.return_value.fetchall.return_value = [(42,)]
    return client


@pytest.fixture(params=['installed', 'script'])
def run_command(request, sql_client, monkeypatch):
    # Both entrypoints configure the SDK logger. Restore any existing levels.
    logger = logging.getLogger('matrixone')
    for target in [logger, *logger.handlers]:
        monkeypatch.setattr(target, 'level', target.level)
    monkeypatch.setattr(cli_tools, 'Client', Mock(return_value=sql_client))
    monkeypatch.setattr(matrixone, 'Client', Mock(return_value=sql_client))

    def run(command):
        monkeypatch.setattr(sys, 'argv', ['mo-diag', '-c', command])
        if request.param == 'installed':
            cli_tools.main_cli()
        else:
            runpy.run_path(str(Path(__file__).resolve().parents[2] / 'mo_diag.py'), run_name='__main__')

    return run


@pytest.mark.parametrize('failure', ['execute', 'fetch'])
def test_sql_failure_exits_once_and_disconnects(sql_client, run_command, capsys, failure):
    failing_call = sql_client.execute if failure == 'execute' else sql_client.execute.return_value.fetchall
    failing_call.side_effect = RuntimeError('query failed')
    with pytest.raises(SystemExit) as exc:
        run_command('sql SELECT 42')
    assert exc.value.code == 1
    assert capsys.readouterr().out.count('query failed') == 1
    sql_client.execute.assert_called_once_with('SELECT 42')
    sql_client.disconnect.assert_called_once_with()


def test_sql_missing_statement_fails_before_execution(sql_client, run_command, capsys):
    with pytest.raises(SystemExit) as exc:
        run_command('sql')
    assert exc.value.code == 1
    assert 'Usage: sql' in capsys.readouterr().out
    sql_client.execute.assert_not_called()
    sql_client.disconnect.assert_called_once_with()


def test_successful_sql_exits_normally(sql_client, run_command, capsys):
    run_command('sql SELECT 42')
    assert '42' in capsys.readouterr().out
    sql_client.execute.assert_called_once_with('SELECT 42')
    sql_client.disconnect.assert_called_once_with()


def test_interactive_sql_recovers_on_the_same_connection(sql_client, capsys):
    cli = cli_tools.MatrixOneCLI(sql_client)
    sql_client.execute.side_effect = RuntimeError('query failed')
    assert not cli.onecmd('sql SELECT * FROM')
    assert 'query failed' in capsys.readouterr().out
    sql_client.execute.side_effect = None
    assert not cli.onecmd('sql SELECT 42')
    assert '42' in capsys.readouterr().out
    sql_client.disconnect.assert_not_called()
