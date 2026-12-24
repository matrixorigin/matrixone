# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Check the CDC task inspector's per-table verdict and late count."""

from contextlib import closing
import datetime
import sqlite3
from types import SimpleNamespace

import pytest

from matrixone import cdc, cli_tools


@pytest.mark.parametrize(
    'watermark, expected, late_count',
    [
        pytest.param(None, 'lag unknown', 0, id='null'),
        pytest.param('', 'lag unknown', 0, id='empty'),
        pytest.param('pending', 'lag unknown', 0, id='unparseable'),
        pytest.param('1735787045123456789-bad', 'lag unknown', 0, id='invalid-hlc-suffix'),
        pytest.param('1767268740000000000-7-extra', 'lag unknown', 0, id='invalid-hlc-extra-field'),
        pytest.param('1735787045123456789-7', 'late', 1, id='valid-hlc'),
        pytest.param('1767268740000000000', 'on schedule', 0, id='raw-nanoseconds'),
        pytest.param('2026-01-01T11:59:00Z', 'on schedule', 0, id='fresh'),
        pytest.param('2026-01-01T11:00:00Z', 'late', 1, id='at-threshold'),
        pytest.param('2025-12-31T12:00:00Z', 'late', 1, id='stale'),
    ],
)
def test_cdc_task_watermark_lag_status(monkeypatch, capsys, watermark, expected, late_count):
    class FixedDateTime(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 1, 1, 12, tzinfo=tz)

    monkeypatch.setattr(
        cli_tools,
        'datetime',
        SimpleNamespace(datetime=FixedDateTime, timezone=datetime.timezone, timedelta=datetime.timedelta),
    )
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)

    with closing(sqlite3.connect(':memory:')) as catalog:
        catalog.create_function('current_account_id', 0, lambda: 7)
        catalog.executescript(
            """
            ATTACH DATABASE ':memory:' AS mo_catalog;
            CREATE TABLE mo_catalog.mo_cdc_task (
                account_id, task_id, task_name, source_uri, sink_uri, sink_type, tables, filters,
                start_ts, end_ts, state, checkpoint, no_full, err_msg, task_create_time, additional_config
            );
            CREATE TABLE mo_catalog.mo_cdc_watermark (account_id, task_id, db_name, table_name, watermark, err_msg);
            INSERT INTO mo_catalog.mo_cdc_task (account_id, task_id, task_name, state)
            VALUES (7, 1, 'orders_sync', 'running');
            """
        )
        catalog.execute(
            "INSERT INTO mo_catalog.mo_cdc_watermark VALUES (7, 1, 'sales', 'orders', ?, NULL)", (watermark,)
        )

        def execute(sql):
            return SimpleNamespace(rows=catalog.execute(sql).fetchall())

        manager = cdc.CDCManager(SimpleNamespace(execute=execute))
        cli = cli_tools.MatrixOneCLI(SimpleNamespace(cdc=manager))
        cli.onecmd('cdc_task orders_sync --watermarks-only --threshold=1h')

    output = capsys.readouterr().out
    line = next(line for line in output.splitlines() if 'sales.orders' in line)
    assert (watermark or 'N/A') in line
    assert [status for status in ('lag unknown', 'on schedule', 'late') if status in line] == [expected], line
    assert ('Δ=' in line) is (expected != 'lag unknown')
    assert f'Tables exceeding threshold: {late_count}' in output
