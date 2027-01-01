# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""File preparation is bounded and detached from database ownership."""

import os
import threading
from concurrent.futures import CancelledError
from datetime import date, datetime
from decimal import Decimal

import pytest

from matrixone.analytics import _plan_files, _stage_arrow

pa = pytest.importorskip('pyarrow', minversion='18.0.0')


@pytest.mark.asyncio
@pytest.mark.parametrize('asynchronous', [False, True])
@pytest.mark.parametrize('formats,rejected', [(('arrow', 'parquet'), True), (('parquet', 'arrow'), False)])
async def test_upload_requalifies_format_before_target_mutation(tmp_path, monkeypatch, asynchronous, formats, rejected):
    from contextlib import asynccontextmanager, contextmanager
    from types import SimpleNamespace

    from sqlalchemy.exc import OperationalError

    import matrixone.analytics as sync_module
    import matrixone.async_analytics as async_module
    from matrixone import AsyncClient, Client
    from matrixone.exceptions import QueryError

    probes = iter(formats)
    statements, loaded = [], []

    def execute(sql, params=None):
        statements.append(sql)
        if sql.startswith('EXPLAIN') and next(probes) == 'parquet':
            raise OperationalError(sql, {}, Exception(20300, "format 'arrow' is not supported"))
        if sql.startswith('LOAD'):
            import pyarrow.parquet as pq

            assert "'format'='parquet'" in sql
            loaded.append(pq.read_table(params[0]))
        return SimpleNamespace(close=lambda: None)

    async def execute_async(sql, params=None):
        return execute(sql, params)

    async def close_async():
        pass

    connection = SimpleNamespace(exec_driver_sql=execute_async if asynchronous else execute, close=close_async)

    @contextmanager
    def connect():
        yield connection

    async def connect_async():
        return connection

    @contextmanager
    def transaction(*args, **kwargs):
        yield connection

    @asynccontextmanager
    async def transaction_async(*args, **kwargs):
        yield connection

    client = AsyncClient() if asynchronous else Client()
    client._engine = SimpleNamespace(connect=connect_async if asynchronous else connect)
    manager = client.analytics
    monkeypatch.setattr(
        async_module if asynchronous else sync_module,
        '_write_transaction',
        transaction_async if asynchronous else transaction,
    )
    data = pa.table({'id': [1, 2]})
    try:

        async def upload():
            result = manager.upload_arrow('format_qualification', data, tmp_path)
            return await result if asynchronous else result

        if rejected:
            with pytest.raises(QueryError) as caught:
                await upload()
            assert caught.value.phase == 'capability' and caught.value.committed is False
            assert all(sql.startswith('EXPLAIN') for sql in statements)
            assert not loaded
        else:
            assert await upload() == 2
            assert len(loaded) == 1 and loaded[0].equals(data)
        assert len([sql for sql in statements if sql.startswith('EXPLAIN')]) == 2
        assert not list(tmp_path.glob('mo_py_arrow_*'))
    finally:
        if asynchronous:
            await manager.disconnect()
        client._engine = None


def stage(data, tmp_path, limit=1 << 20, cancelled=None, file_format='arrow', schema=None):
    paths = []
    try:
        result = _stage_arrow(data, tmp_path, schema, 2, limit, paths.append, cancelled, file_format=file_format)
        return result, paths
    except BaseException as error:
        error.test_owned_paths = paths
        raise


def assert_rejected_input(data, tmp_path, schema, column):
    with pytest.raises(ValueError, match='input column ' + column) as caught:
        stage(data, tmp_path, schema=schema)
    for path in caught.value.test_owned_paths:
        os.unlink(path)


@pytest.mark.parametrize(
    'values,target',
    [
        (pa.array([Decimal('9007199254740993')]).dictionary_encode(), pa.float64()),
        (pa.array([0.1]), pa.float32()),
        (pa.array([1.25]), pa.decimal128(8, 1)),
        (pa.array([0.1]), pa.decimal128(38, 6)),
        (pa.array([Decimal(2**64 - 1)], pa.decimal128(20, 0)), pa.decimal128(38, 30)),
        (pa.array(['1e500']), pa.float64()),
        (pa.array(['9007199254740993']), pa.dictionary(pa.int8(), pa.dictionary(pa.int16(), pa.float64()))),
        (pa.array([b'0.1']), pa.float32()),
        (pa.array([2]), pa.bool_()),
        (pa.array([1], pa.int64()), pa.date64()),
        (pa.array([-1], pa.time64('us')), pa.time64('us')),
    ],
)
def test_checked_staging_rejects_inexact_or_invalid_values(tmp_path, values, target):
    assert_rejected_input(pa.table({'v': values}), tmp_path, pa.schema([('v', target)]), 'v')


def test_checked_staging_normalizes_nested_dictionary_values(tmp_path):
    dtype = pa.dictionary(pa.int8(), pa.dictionary(pa.int16(), pa.decimal128(8, 2)))
    schema = pa.schema([('v', dtype)])
    staged, paths = stage(pa.table({'v': ['1.25', None]}), tmp_path, schema=schema)
    try:
        with pa.ipc.open_file(staged.path) as reader:
            assert reader.schema.types == [pa.decimal128(19, 2)]
            assert reader.read_all()['v'].to_pylist() == [Decimal('1.25'), None]
    finally:
        for path in paths:
            os.unlink(path)


def test_checked_staging_projects_pandas_before_casting(tmp_path):
    pd = pytest.importorskip('pandas')
    import numpy as np

    frame = pd.DataFrame(
        {
            'ignored': [object(), object(), object()],
            'amount': [Decimal('1.9'), 100, None],
            'whole': [1, 2, None],
            'id': [np.uint64(2**64 - 1), 1, None],
        },
        dtype=object,
    )
    assert_rejected_input(frame, tmp_path, pa.schema([('amount', pa.int64())]), 'amount')
    money = pa.decimal128(8, 2)
    target = pa.schema([('id', pa.uint64()), ('amount', money), ('whole', money)])
    staged, paths = stage(frame, tmp_path, schema=target)
    try:
        with pa.ipc.open_file(staged.path) as reader:
            assert reader.read_all().to_pydict() == {
                'id': [2**64 - 1, 1, None],
                'amount': [Decimal('1.90'), Decimal('100.00'), None],
                'whole': [Decimal('1.00'), Decimal('2.00'), None],
            }
    finally:
        for path in paths:
            os.unlink(path)


@pytest.mark.parametrize('values', [[Decimal('1.25'), 0.5], [0.5, Decimal('1.25')]])
def test_checked_staging_preserves_mixed_decimal_and_float(tmp_path, values):
    pd = pytest.importorskip('pandas')
    frame = pd.DataFrame({'amount': values + [pd.NA]}, dtype=object)
    schema = pa.schema([('amount', pa.decimal128(8, 2))])
    staged, paths = stage(frame, tmp_path, schema=schema)
    try:
        with pa.ipc.open_file(staged.path) as reader:
            assert reader.read_all()['amount'].to_pylist() == [Decimal(v) for v in values] + [None]
    finally:
        for path in paths:
            os.unlink(path)


@pytest.mark.parametrize(
    'values,target',
    [
        ([1, None, 1000000], pa.decimal128(8, 2)),
        (['0.125', '9007199254740993'], pa.float64()),
        ([Decimal('1.25'), 0.1], pa.decimal128(8, 2)),
        ([Decimal('1.25'), 1e100], pa.decimal128(8, 2)),
        ([Decimal('1.25'), '0.5'], pa.decimal128(8, 2)),
    ],
)
def test_checked_staging_rejects_lossy_pandas_numbers(tmp_path, values, target):
    pd = pytest.importorskip('pandas')
    frame = pd.DataFrame({'v': values}, dtype=object)
    assert_rejected_input(frame, tmp_path, pa.schema([('v', target)]), 'v')


@pytest.mark.parametrize('explicit', [False, True])
def test_checked_staging_rejects_lossy_pandas_time_inference(tmp_path, explicit):
    pd = pytest.importorskip('pandas')
    schema = pa.schema([('ts', pa.timestamp('ns'))]) if explicit else None
    mixed = [date(2024, 6, 7), datetime(2024, 6, 8, 23, 59)]
    for values in (mixed, mixed[::-1], [None, pd.Timestamp('2026-01-02 11:23:02.123456789')]):
        frame = pd.DataFrame({'ts': values}, dtype=object)
        assert_rejected_input(frame, tmp_path, schema, 'ts')


def test_checked_staging_keeps_reader_ownership_and_column_order(tmp_path):
    table = pa.table({'a': [1], 'b': [2]})
    with pytest.raises(ValueError, match='names/order'):
        stage(table, tmp_path, schema=pa.schema([('b', pa.int64()), ('a', pa.int64())]))
    with table.to_reader() as reader:
        with pytest.raises(ValueError, match='Reader schema'):
            stage(reader, tmp_path, schema=pa.schema([('a', pa.float64()), ('b', pa.int64())]))
        assert reader.read_all().equals(table)
    assert not list(tmp_path.glob('mo_py_arrow_*'))


@pytest.mark.parametrize('file_format', ['arrow', 'parquet'])
@pytest.mark.parametrize('explicit', [False, True])
def test_checked_staging_preserves_values_and_batch_bounds(tmp_path, file_format, explicit):
    table = pa.table({'id': [1, 2, None], 'value': ['a', '', 'b']})
    expected = table
    if explicit:
        decimals = pa.array([Decimal('0.125'), None, Decimal('2')], pa.decimal128(30, 11))
        floats = pa.array([0.125, None, 2.0])
        table = table.append_column('a', decimals.dictionary_encode()).append_column('b', floats)
        expected = expected.append_column('a', floats).append_column('b', decimals)
    staged, paths = stage(table, tmp_path, file_format=file_format, schema=expected.schema if explicit else None)
    try:
        assert staged.rows == 3
        assert paths == [staged.path]
        assert staged.path.endswith('.' + file_format)
        if file_format == 'arrow':
            with pa.ipc.open_file(staged.path) as reader:
                assert reader.read_all().equals(expected)
                assert reader.num_record_batches == 2
        else:
            import pyarrow.parquet as pq

            with pq.ParquetFile(staged.path) as reader:
                assert reader.read().equals(expected)
                assert reader.num_row_groups == 2
    finally:
        for path in paths:
            os.unlink(path)


@pytest.mark.parametrize('limit', [1, 100, 1024])
@pytest.mark.parametrize('file_format', ['arrow', 'parquet'])
def test_byte_budget_applies_before_large_value_or_footer_write(tmp_path, limit, file_format):
    with pytest.raises(ValueError, match='byte limit') as caught:
        stage(pa.table({'s': ['x' * 10000]}), tmp_path, limit, file_format=file_format)
    for path in caught.value.test_owned_paths:
        assert os.stat(path).st_size <= limit
        os.unlink(path)


@pytest.mark.parametrize('file_format', ['arrow', 'parquet'])
def test_empty_file_footer_cannot_exceed_budget(tmp_path, file_format):
    empty = pa.table({'id': pa.array([], type=pa.int64())})
    staged, paths = stage(empty, tmp_path, file_format=file_format)
    full_size = os.stat(staged.path).st_size
    os.unlink(staged.path)
    with pytest.raises(ValueError, match='byte limit') as caught:
        stage(empty, tmp_path, full_size - 1, file_format=file_format)
    assert caught.value.test_owned_paths
    for path in caught.value.test_owned_paths:
        assert os.stat(path).st_size < full_size
        os.unlink(path)


@pytest.mark.parametrize('file_format', ['arrow', 'parquet'])
def test_reader_error_remains_primary_and_reserved_file_is_closed(tmp_path, file_format):
    original = RuntimeError('reader failed')

    def batches():
        yield pa.record_batch({'id': [1]})
        raise original

    reader = pa.RecordBatchReader.from_batches(pa.schema([('id', pa.int64())]), batches())
    with pytest.raises(RuntimeError) as caught:
        stage(reader, tmp_path, file_format=file_format)
    assert caught.value is original
    for path in caught.value.test_owned_paths:
        os.unlink(path)
    reader.close()


def test_worker_cancellation_does_not_hide_primary(tmp_path):
    cancel = threading.Event()

    def batches():
        yield pa.record_batch({'id': [1]})
        cancel.set()
        yield pa.record_batch({'id': [2]})

    reader = pa.RecordBatchReader.from_batches(pa.schema([('id', pa.int64())]), batches())
    with pytest.raises(CancelledError) as caught:
        stage(reader, tmp_path, cancelled=cancel)
    assert len(caught.value.test_owned_paths) == 1
    for path in caught.value.test_owned_paths:
        os.unlink(path)
    reader.close()


def test_pre_cancelled_worker_does_not_reserve_file(tmp_path):
    cancel = threading.Event()
    cancel.set()
    with pytest.raises(CancelledError) as caught:
        stage(pa.table({'id': [1]}), tmp_path, cancelled=cancel)
    assert caught.value.test_owned_paths == []
    assert list(tmp_path.iterdir()) == []


def test_file_discovery_stops_at_limit_before_consuming_source(tmp_path):
    consumed = []

    def paths():
        for index in range(100):
            consumed.append(index)
            yield '/remote/%d.parquet' % index

    with pytest.raises(ValueError, match='1..2'):
        _plan_files(paths(), 'parquet', max_files=2, filesystem=object())
    assert consumed == [0, 1, 2]


def test_bounded_glob_preserves_sorted_unique_paths(tmp_path):
    import pyarrow.parquet as pq

    for name, value in [('b', 2), ('a', 1)]:
        pq.write_table(pa.table({'id': [value]}), tmp_path / (name + '.parquet'))
    plan = _plan_files([str(tmp_path / '*.parquet'), str(tmp_path / 'a.parquet')], 'parquet', max_files=2)
    assert [scan.params[0] for scan in plan.scans] == [str(tmp_path / 'a.parquet'), str(tmp_path / 'b.parquet')]
    assert plan.sources == (str(tmp_path / 'a.parquet'), str(tmp_path / 'b.parquet'))
    assert len(plan.checks) == 2
    with pytest.raises(ValueError, match='1..1'):
        _plan_files(str(tmp_path / '*.parquet'), 'parquet', max_files=1)


@pytest.mark.parametrize(
    'name,encoded',
    [
        ("two words", 'two%20words'),
        ("o'connor{v1}", 'o%27connor%7Bv1%7D'),
        ('part/name', 'part%2Fname'),
        ('literal%2F', 'literal%252F'),
    ],
)
def test_stage_path_authority_preserves_logical_name_and_file_mapping(name, encoded):
    from matrixone.analytics import _server_file_source, _server_staging_path

    uri = 'stage:///' + encoded + '/a%20b.csv'
    scan, check = _server_file_source(uri)
    assert scan == uri and check == uri + '?offset=0&size=1'
    assert _server_staging_path('stage:///' + encoded + '/shared%20dir', 'next.arrow') == (
        'stage:///' + encoded + '/shared%20dir/next.arrow'
    )


@pytest.mark.parametrize(
    'uri',
    [
        'stage:foo/bar',
        'stage:/foo/bar',
        'stage:///',
        'stage:///%ZZ/file',
        'stage:///%00/file',
        'stage:///%FF/file',
        'stage:///%2e%2e/file',
    ],
)
def test_invalid_stage_uri_never_retargets_a_file(uri):
    from matrixone.analytics import _server_file_source, _server_staging_path

    with pytest.raises((ValueError, UnicodeError)):
        _server_file_source(uri)
    with pytest.raises((ValueError, UnicodeError)):
        _server_staging_path(uri, 'file.arrow')
