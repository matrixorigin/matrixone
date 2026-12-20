# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Keep the CDC health overview consistent with its reported watermarks."""

from contextlib import closing
import datetime
import sqlite3
from types import SimpleNamespace

import pytest

from matrixone import cdc, cli_tools


@pytest.mark.parametrize(
    'lagging_tables, report_errors, task_filter, expected',
    [
        pytest.param(0, False, None, (2, 0, 2), id='all-fresh'),
        pytest.param(1, False, None, (2, 1, 1), id='one-late-table'),
        pytest.param(2, False, None, (2, 2, 1), id='several-late-tables-same-task'),
        pytest.param(2, True, None, (2, 2, 1), id='overlapping-errors-and-lag'),
        pytest.param(2, True, 'stock', (1, 0, 1), id='filter-fresh-task'),
        pytest.param(1, False, 'sales', (1, 1, 0), id='filter-late-task'),
        pytest.param(1, False, 'missing', (0, 0, 0), id='no-matching-task'),
    ],
)
def test_cdc_health_counts_only_tasks_without_reported_issues(
    lagging_tables, report_errors, task_filter, expected, monkeypatch, capsys
):
    class FixedDateTime(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 1, 1, 12, 13, tzinfo=tz)

    monkeypatch.setattr(
        cdc,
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
            """
        )
        for name in ('sales', 'stock'):
            task_error = 'task error' if name == 'sales' and report_errors else None
            catalog.execute(
                """
                INSERT INTO mo_catalog.mo_cdc_task (account_id, task_id, task_name, state, err_msg, additional_config)
                VALUES (7, ?, ?, 'running', ?, '{"Frequency":"5m"}')
                """,
                (name, name, task_error),
            )
        for name, tables in (('sales', ('orders', 'invoices')), ('stock', ('items',))):
            for index, table in enumerate(tables):
                lagging = name == 'sales' and index < lagging_tables
                checkpoint = '2026-01-01T12:00:00+00:00' if lagging else '2026-01-01T12:12:00+00:00'
                table_error = 'table error' if name == 'sales' and index == 0 and report_errors else None
                catalog.execute(
                    'INSERT INTO mo_catalog.mo_cdc_watermark VALUES (7, ?, ?, ?, ?, ?)',
                    (name, 'db', table, checkpoint, table_error),
                )

        def execute(sql):
            return SimpleNamespace(rows=catalog.execute(sql).fetchall())

        manager = cdc.CDCManager(SimpleNamespace(execute=execute))
        command = 'cdc_health --threshold=11m'
        if task_filter:
            command += f' --task={task_filter}'
        cli_tools.MatrixOneCLI(SimpleNamespace(cdc=manager)).onecmd(command)

    evaluated, late, healthy = expected
    output = capsys.readouterr().out
    assert f'Evaluated CDC tasks: {evaluated}' in output
    assert f'Healthy tasks (no reported issues): {healthy}' in output
    if late:
        assert f'Tables lagging beyond threshold ({late}):' in output
        assert 'sales.db.orders' in output
    else:
        assert 'Tables lagging beyond threshold' not in output
    if report_errors and task_filter is None:
        assert 'Tasks reporting errors (1):' in output
        assert 'Running tasks with per-table errors (1):' in output


def test_cdc_health_counts_only_tasks_in_the_initial_listing(monkeypatch, capsys):
    """A newly visible task in a later read cannot disqualify a healthy task."""
    monkeypatch.setattr(cli_tools, 'PROMPT_TOOLKIT_AVAILABLE', False)
    original = SimpleNamespace(task_name='stock')
    added = SimpleNamespace(task_name='sales', state='running', err_msg='task error')
    manager = SimpleNamespace(
        list=lambda _: [original],
        list_failing_tasks=lambda: [added],
        list_stuck_tasks=lambda: [],
        list_late_table_watermarks=lambda **kwargs: [],
    )
    cli_tools.MatrixOneCLI(SimpleNamespace(cdc=manager)).onecmd('cdc_health')
    output = capsys.readouterr().out
    assert 'Evaluated CDC tasks: 1' in output
    assert 'Tasks reporting errors (1):' in output
    assert 'Healthy tasks (no reported issues): 1' in output
