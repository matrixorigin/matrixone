# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

import asyncio
from contextlib import asynccontextmanager, contextmanager
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from matrixone.analytics import AnalyticsManager
from matrixone.async_analytics import AsyncAnalyticsManager


def _data(file_format, value):
    if file_format == 'csv':
        return ('payload\n%s\n' % value).encode()
    sink = pa.BufferOutputStream()
    pq.write_table(pa.table({'payload': [value]}), sink)
    return sink.getvalue()


class Source:
    def __init__(self, file_format, changed):
        self.before = _data(file_format, 7)
        self.after = _data(file_format, 'replacement') if changed else self.before
        self.reads = 0

    def open_input_file(self, path):
        self.reads += 1
        return pa.BufferReader(self.before if self.reads == 1 else self.after)


class Engine:
    def __init__(self):
        self.statements = []

    def execute(self, sql, params=None):
        self.statements.append(sql)
        return SimpleNamespace(scalar=lambda: 'fixture', close=lambda: None)

    @contextmanager
    def begin(self):
        yield SimpleNamespace(exec_driver_sql=self.execute)

    connect = begin


class AsyncEngine(Engine):
    @asynccontextmanager
    async def begin(self):
        async def execute(sql, params=None):
            return self.execute(sql, params)

        yield SimpleNamespace(exec_driver_sql=execute)

    connect = begin


@pytest.mark.parametrize('file_format', ['csv', 'parquet'])
@pytest.mark.parametrize('explicit', [False, True])
@pytest.mark.parametrize('changed', [False, True])
@pytest.mark.parametrize('async_mode', [False, True])
def test_relation_validates_schema_used_to_plan_scan(file_format, explicit, changed, async_mode):
    source = Source(file_format, changed)
    engine = AsyncEngine() if async_mode else Engine()
    schema = pa.schema([('payload', pa.int64())]) if explicit else None
    kwargs = dict(schema=schema, filesystem=source)
    path = '/fixture/input.' + file_format
    expected = pa.schema([('payload', pa.int64())])

    def assert_cleanup():
        assert sum(sql.startswith('CREATE EXTERNAL TABLE') for sql in engine.statements) == 1
        assert sum(sql.startswith('DROP TABLE IF EXISTS') for sql in engine.statements) == 1

    if not async_mode:
        manager = AnalyticsManager(SimpleNamespace(_engine=engine))
        relation = getattr(manager, 'read_' + file_format)(path, **kwargs)
        try:
            assert relation.schema.equals(expected)
            before = len(engine.statements)
            if changed:
                with pytest.raises(ValueError, match='Source schema changed'):
                    _ = relation.sql
                assert len(engine.statements) == before
            else:
                assert 'SELECT' in relation.sql
        finally:
            relation.close()
        assert_cleanup()
        return

    async def run():
        manager = AsyncAnalyticsManager(SimpleNamespace(_engine=engine, query_timeout=10))
        try:
            relation = await getattr(manager, 'read_' + file_format)(path, **kwargs)
            try:
                assert relation.schema.equals(expected)
                before = len(engine.statements)
                if changed:
                    with pytest.raises(ValueError, match='Source schema changed'):
                        await relation.sql()
                    assert len(engine.statements) == before
                else:
                    assert 'SELECT' in await relation.sql()
            finally:
                await relation.close()
            assert_cleanup()
        finally:
            await manager.disconnect()

    asyncio.run(run())
