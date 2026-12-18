# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""CDC CLI duration parsing and threshold selection."""

import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from matrixone import cdc, cli_tools


@pytest.mark.parametrize('value', ['inf', 'infs', '1e309h', '1e20m', 'nan', '-1s'])
def test_invalid_duration_raises_value_error(value):
    with pytest.raises(ValueError):
        cli_tools._parse_duration(value)


@pytest.mark.parametrize(
    'value, expected',
    [
        ('0s', datetime.timedelta(0)),
        ('1.5h', datetime.timedelta(minutes=90)),
        ('30s', datetime.timedelta(seconds=30)),
        ('2', datetime.timedelta(minutes=2)),
        (' 5M ', datetime.timedelta(minutes=5)),
    ],
)
def test_valid_durations_keep_their_units(value, expected):
    assert cli_tools._parse_duration(value) == expected


@pytest.mark.parametrize('value', ['inf', '1e20'])
@pytest.mark.parametrize(
    'command',
    [
        'cdc_health --threshold={value}',
        'cdc_health {value}',
        'cdc_task example --threshold={value}',
        'cdc_task example --threshold {value}',
    ],
)
def test_cdc_commands_reject_overflow_without_exiting(command, value, monkeypatch, capsys):
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    cdc = Mock()
    cli = cli_tools.MatrixOneCLI(SimpleNamespace(cdc=cdc))
    assert not cli.onecmd(command.format(value=value))
    assert capsys.readouterr().out
    assert cdc.mock_calls == []
    # The same interpreter remains usable after rejecting the invalid input.
    cli.onecmd('help cdc_health')
    assert 'Check CDC task health' in capsys.readouterr().out


@pytest.mark.parametrize(
    'options, late',
    [
        ('', False),  # The task frequency plus the default buffer allows 15 minutes.
        ('10', True),
        ('--threshold=10m', True),
        ('--threshold=600s', True),
        ('--threshold=11m', True),
        ('--threshold=14m', False),
        ('--threshold=14m --strict', True),
    ],
)
def test_cdc_health_respects_explicit_threshold(options, late, monkeypatch, capsys):
    class FixedDateTime(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 1, 1, 12, 13, tzinfo=datetime.timezone.utc)

    def execute(sql):
        if 'FROM mo_catalog.mo_cdc_task' in sql:
            task = ('id', 'sales', None, None, 'mysql', None, None, None, None, 'running', None, 0, None, None)
            return SimpleNamespace(rows=[task + ('{"Frequency":"5m"}',)])
        assert 'FROM mo_catalog.mo_cdc_watermark' in sql
        return SimpleNamespace(rows=[('id', 'sales', 'db', 'orders', '2026-01-01T12:00:00+00:00', None)])

    monkeypatch.setattr(
        cdc,
        'datetime',
        SimpleNamespace(datetime=FixedDateTime, timezone=datetime.timezone, timedelta=datetime.timedelta),
    )
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    manager = cdc.CDCManager(SimpleNamespace(execute=execute))
    cli = cli_tools.MatrixOneCLI(SimpleNamespace(cdc=manager))
    cli.onecmd(f'cdc_health {options}')
    output = capsys.readouterr().out
    if late:
        assert 'Tables lagging beyond threshold (1)' in output
        assert 'sales.db.orders' in output
    else:
        assert 'All table watermarks are within the expected threshold.' in output
