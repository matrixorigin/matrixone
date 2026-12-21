# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Exercise the public write paths with pandas scalars and no database."""

from datetime import timedelta, timezone
from unittest.mock import Mock

import pytest

from matrixone import Client
from matrixone._sql_literals import sql_literal
from matrixone.branch import BranchManager
from matrixone.exceptions import BranchError

pd = pytest.importorskip("pandas")


@pytest.mark.parametrize(
    'text',
    [
        '2025-07-08 11:22:33.123456999',
        '2025-07-08 11:22:33.000000001+08:00',
        '2025-07-08 11:22:33.123456',
        '2025-07-08 11:22:33',
    ],
)
def test_timestamp_preserves_precision_and_offset(text):
    assert sql_literal(pd.Timestamp(text)) == f"'{text}'"


@pytest.mark.parametrize(
    'offset, micros, nanos, suffix',
    [
        (29143, 123456, 789, '.123456789+08:05:43'),
        (-29143, 123456, 789, '.123456789-08:05:43'),
        (-1, 0, 1, '.000000001-00:00:01'),
        (29143, 123456, 0, '.123456+08:05:43'),
        (29100, 123456, 789, '.123456789+08:05'),
    ],
)
def test_pick_timestamp_keeps_nanoseconds_before_utc_offset(offset, micros, nanos, suffix):
    stamp = pd.Timestamp(
        year=1900,
        month=4,
        day=2,
        hour=3,
        minute=4,
        second=5,
        microsecond=micros,
        nanosecond=nanos,
        tz=timezone(timedelta(seconds=offset)),
    )
    # Do not derive the oracle from pandas: older versions misplace the
    # nanosecond digits when the UTC offset includes seconds.
    key = '1900-04-02 03:04:05' + suffix
    assert sql_literal(stamp) == f"'{key}'"
    client = Mock()
    BranchManager(client).pick('events', 'dst', [stamp], 'accept')
    client.execute.assert_called_once_with(f"data branch pick events into dst keys('{key}') when conflict accept")


@pytest.mark.parametrize(
    'ns, expected',
    [
        (-1, '-0:00:00.000000001'),
        (1000, '0:00:00.000001'),
        (1000000010, '0:00:01.000000010'),
    ],
)
def test_duration_preserves_signed_remainder(ns, expected):
    assert sql_literal(pd.Timedelta(ns, unit='ns')) == f"'{expected}'"


def test_pandas_write_keys_are_not_truncated_or_replaced_by_year_one():
    client = Client()
    client._engine = Mock()
    client.execute = Mock()
    branch = BranchManager(client)
    text = '2025-07-08 11:22:33.123456999'
    stamp = pd.Timestamp(text)
    writes = [
        lambda key: client.insert('events', {'k': key}),
        lambda key: client.batch_insert('events', [{'k': '2023-01-01'}, {'k': key}]),
        lambda key: client.query('events').filter_by(k=key).update(v=9).execute(),
        lambda key: client.query('events').filter_by(k=key).delete(),
        lambda key: branch.pick('events', 'dst', ['2023-01-01', key], 'accept'),
    ]
    for write in writes:
        client.execute.reset_mock()
        with pytest.raises((ValueError, BranchError), match='NaT'):
            write(pd.NaT)
        client.execute.assert_not_called()
        write(stamp)
        client.execute.assert_called_once()
        assert f"'{text}'" in client.execute.call_args[0][0]
