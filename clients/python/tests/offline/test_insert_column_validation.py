"""INSERT rows must not silently discard explicitly supplied fields."""

import sqlite3

import pytest

from matrixone.sql_builder import MatrixOneSQLBuilder


@pytest.mark.parametrize('explicit_columns', [False, True])
def test_extra_insert_column_is_rejected_without_changing_rows(explicit_columns):
    builder = MatrixOneSQLBuilder().insert_into('records')
    if explicit_columns:
        builder.insert_values(['id'], [[1]])
    else:
        builder.values(id=1)
    before = builder.build()

    with pytest.raises(ValueError, match='unexpected INSERT columns: payload'):
        builder.values(id=2, payload='must not disappear')

    assert builder.build() == before
    builder.values(id=3)
    sql, params = builder.build()
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE records (id INTEGER, payload TEXT)')
        db.execute(sql, params)
        assert db.execute('SELECT id, payload FROM records ORDER BY id').fetchall() == [
            (1, None),
            (3, None),
        ]


def test_insert_reordered_and_missing_columns_preserve_existing_null_behavior():
    builder = MatrixOneSQLBuilder().insert_into('records')
    builder.values(id=1, payload='first').values(payload='second', id=2).values(id=3)
    sql, params = builder.build()
    with sqlite3.connect(':memory:') as db:
        db.execute('CREATE TABLE records (id INTEGER, payload TEXT)')
        db.execute(sql, params)
        assert db.execute('SELECT id, payload FROM records ORDER BY id').fetchall() == [
            (1, 'first'),
            (2, 'second'),
            (3, None),
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize('asynchronous', [False, True])
async def test_public_batch_rejects_incomplete_rows_before_execution(asynchronous):
    from unittest.mock import AsyncMock, Mock
    from matrixone import AsyncClient, Client

    client = AsyncClient() if asynchronous else Client()
    client.execute = AsyncMock() if asynchronous else Mock()
    for row, error in [({'id': 2}, 'missing'), ({'id': 2, 'name': None, 'other': 3}, 'unexpected')]:
        with pytest.raises(ValueError, match=error + ' INSERT columns'):
            result = client.batch_insert('items', [{'id': 1, 'name': 'first'}, row])
            if asynchronous:
                await result
    client.execute.assert_not_called()
    result = client.batch_insert('items', [{'id': 1, 'name': 'first'}, {'name': None, 'id': 2}])
    if asynchronous:
        await result
    assert '(2, NULL)' in client.execute.call_args.args[0]
