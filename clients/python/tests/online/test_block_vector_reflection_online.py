# Copyright 2021 - 2022 Matrix Origin
# Licensed under the Apache License, Version 2.0.

"""Exercise vector reflection through a connected SDK engine."""

import ast
import os
import re
from uuid import uuid4

import pytest
from tests.release_contracts import assert_release_error, native_execute, release_428
import sqlalchemy as sa

from matrixone.sqlalchemy_ext.vector_type import VectorType
from matrixone.exceptions import QueryError


def _block_vector_limitation(client, kind):
    # VECF8/VECF4 are main features, outside the #32723 4.2 bug-fix backport.
    # Main, unknown targets and other vector types retain the positive checks.
    if kind not in ('vecf8', 'vecf4'):
        return None
    if release_428(client):
        return 'actionable'

    target = os.environ.get('MO_SDK_TARGET')
    if target == 'current-source' and os.environ.get('MO_SDK_SOURCE_LINE') == '4.2':
        return 'native'
    if target == '4.2.5':
        rows = client.execute('SELECT version()').rows
        banner = rows[0][0] if rows else None
        match = re.search(r'(?:^|-)MatrixOne-v([0-9]+\.[0-9]+\.[0-9]+)(?:$|[-+])', banner or '')
        if match and match.group(1) == target:
            return 'native'
    return None


def _assert_native_type_unavailable(client, sql, table, kind, record_property, limitation):
    with pytest.raises(QueryError) as caught:
        client.execute(sql)
    legacy = limitation == 'actionable'
    if legacy:
        import pymysql

        assert_release_error(caught.value, kind)
        with pytest.raises(pymysql.MySQLError) as native:
            native_execute(client, sql)
        assert native.value.args[0] == 1064 and 'syntax error' in str(native.value).lower()
    else:
        assert caught.value.errno == 1064 and 'syntax error' in str(caught.value).lower()
    assert client.execute(
        'SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?', (table,)
    ).rows == [(0,)]
    record_property(
        'matrixone.feature.' + kind,
        'unsupported-with-actionable-error;native-type-unavailable:1064' if legacy else 'native-type-unavailable:1064',
    )


@pytest.mark.parametrize(
    'target,version,kind,limitation',
    [
        ('4.2.5', '8.0.30-MatrixOne-v4.2.5', 'vecf8', 'native'),
        ('4.2.5', '8.0.30-MatrixOne-v4.2.5+build.1', 'vecf4', 'native'),
        ('4.2.5', '8.0.30-MatrixOne-v4.2.5-foo', 'vecf8', 'native'),
        ('4.2.5', '8.0.30-MatrixOne-v4.2.5', 'vecf16', None),
        ('4.2.5', '8.0.30-MatrixOne-v4.2.50', 'vecf8', None),
        ('4.2.5', '8.0.30-MatrixOne-v4.2.5dev', 'vecf8', None),
        ('4.2.5', None, 'vecf4', None),
        ('current-source', '8.0.30-MatrixOne-v4.2.8', 'vecf4', None),
        ('current-source', '8.0.30-MatrixOne-v4.2.5-current-source', 'vecf8', None),
        ('current-source', '8.0.30-MatrixOne-v4.2.5+build.1', 'vecf4', None),
        (None, '8.0.30-MatrixOne-v4.2.5', 'vecf8', None),
        ('unknown', '8.0.30-MatrixOne-v4.2.5', 'vecf4', None),
    ],
)
def test_block_vector_version_gate(monkeypatch, target, version, kind, limitation):
    from types import SimpleNamespace

    monkeypatch.delenv('MO_SDK_SOURCE_LINE', raising=False)
    monkeypatch.delenv('MO_SDK_EXPECT_VERSION', raising=False)
    if target is None:
        monkeypatch.delenv('MO_SDK_TARGET', raising=False)
    else:
        monkeypatch.setenv('MO_SDK_TARGET', target)
    client = SimpleNamespace(execute=lambda sql: SimpleNamespace(rows=[(version,)]))
    assert _block_vector_limitation(client, kind) == limitation


@pytest.mark.parametrize(
    'target,revision', [('4.2.8', '10d204b'), ('4.2.8-hotfix-20261114', 'c660300')]
)
@pytest.mark.parametrize('kind', ['vecf8', 'vecf4', 'vecf16', 'vecf32'])
def test_block_vector_exact_release_gate(monkeypatch, target, revision, kind):
    from types import SimpleNamespace
    from unittest.mock import Mock

    monkeypatch.setenv('MO_SDK_TARGET', target)
    banner = '8.0.30-MatrixOne-v' + target
    client = SimpleNamespace(execute=Mock(return_value=SimpleNamespace(rows=[(banner, revision)])))
    if kind in ('vecf8', 'vecf4'):
        assert _block_vector_limitation(client, kind) == 'actionable'
        client.execute.assert_called_once_with('SELECT version(),git_version()')
    else:
        assert _block_vector_limitation(client, kind) is None
        client.execute.assert_not_called()


@pytest.mark.parametrize('version,revision', [('4.2.8', 'c660300'), ('4.2.8-hotfix-20261114', '10d204b')])
def test_block_vector_release_gate_rejects_wrong_identity(monkeypatch, version, revision):
    from types import SimpleNamespace

    monkeypatch.setenv('MO_SDK_TARGET', '4.2.8-hotfix-20261114')
    client = SimpleNamespace(execute=lambda sql: SimpleNamespace(rows=[('8.0.30-MatrixOne-v' + version, revision)]))
    with pytest.raises(AssertionError):
        _block_vector_limitation(client, 'vecf4')


@pytest.mark.parametrize('line', ['4.2', 'main', 'unknown'])
@pytest.mark.parametrize('kind', ['vecf8', 'vecf4', 'vecf16'])
def test_block_vector_source_line_contract(monkeypatch, line, kind):
    monkeypatch.setenv('MO_SDK_TARGET', 'current-source')
    monkeypatch.setenv('MO_SDK_SOURCE_LINE', line)
    monkeypatch.delenv('MO_SDK_EXPECT_VERSION', raising=False)
    limitation = 'native' if line == '4.2' and kind in ('vecf8', 'vecf4') else None
    assert _block_vector_limitation(object(), kind) == limitation


@pytest.mark.online
@pytest.mark.parametrize('kind', ['vecf8', 'vecf4', 'vecf16', 'vecf32'])
def test_reflect_vector_table_and_views(test_client, kind, record_property):
    suffix = uuid4().hex[:12]
    table_name = f'test_vector_reflect_{suffix}'
    view_name = f'test_vector_view_{suffix}'
    nested_name = f'test_vector_nested_{suffix}'
    engine = test_client.get_sqlalchemy_engine()
    try:
        ddl = f'CREATE TABLE {table_name} (id INT PRIMARY KEY, v {kind}(4))'
        limitation = _block_vector_limitation(test_client, kind)
        if limitation:
            _assert_native_type_unavailable(test_client, ddl, table_name, kind, record_property, limitation)
            return
        test_client.execute(ddl)
        test_client.execute(f'CREATE VIEW {view_name} AS SELECT * FROM {table_name}')
        test_client.execute(f'CREATE VIEW {nested_name} AS SELECT * FROM {view_name}')
        table = sa.Table(table_name, sa.MetaData(), autoload_with=engine)
        # Bind through the reflected type; server, not SDK, quantizes values.
        with engine.begin() as conn:
            conn.execute(
                table.insert(),
                [
                    {'id': 1, 'v': [1, -3, 0, 6]},
                    {'id': 2, 'v': [1, -2.5, 0, 4]},
                    {'id': 3, 'v': None},
                ],
            )
        with engine.connect() as conn:
            raw = conn.execute(sa.text(f'SELECT id, v FROM {table_name} ORDER BY id')).fetchall()
            # Independent SQL literals bypass the reflected type's bind processor.
            literal_results = [
                conn.execute(sa.text(f"SELECT CAST('{value}' AS {kind}(4))")).scalar()
                for value in ('[1,-3,0,6]', '[1,-2.5,0,4]')
            ]
        expected = [(row[0], None if row[1] is None else ast.literal_eval(row[1])) for row in raw]
        for index, literal_result in enumerate(literal_results):
            assert expected[index][1] == pytest.approx(ast.literal_eval(literal_result))
        assert expected[2] == (3, None)
        for name in (table_name, view_name, nested_name):
            reflected = sa.Table(name, sa.MetaData(), autoload_with=engine)
            dtype = reflected.c.v.type
            assert isinstance(dtype, VectorType)
            assert (dtype.precision, dtype.dimension) == (kind[3:], 4)
            with engine.connect() as conn:
                rows = conn.execute(sa.select(reflected.c.id, reflected.c.v).order_by(reflected.c.id)).fetchall()
            assert [(row[0], row[1]) for row in rows] == expected
            scalar = sa.Table(name, sa.MetaData(), autoload_with=engine, include_columns=['id'])
            assert list(scalar.c.keys()) == ['id']
            with engine.connect() as conn:
                assert [row[0] for row in conn.execute(sa.select(scalar.c.id).order_by(scalar.c.id))] == [1, 2, 3]
        assert engine.pool.checkedout() == 0
    finally:
        test_client.execute(f'DROP VIEW IF EXISTS {nested_name}')
        test_client.execute(f'DROP VIEW IF EXISTS {view_name}')
        test_client.execute(f'DROP TABLE IF EXISTS {table_name}')


@pytest.mark.online
@pytest.mark.parametrize('kind', ['vecf8', 'vecf4', 'vecf16', 'vecf32'])
def test_adopt_engine_after_mysql_parser_was_used(test_client, kind, record_property):
    from matrixone import Client

    suffix = uuid4().hex[:12]
    plain = f'test_vector_plain_{suffix}'
    vectors = f'test_vector_warm_{suffix}'
    engine = sa.create_engine(test_client.get_sqlalchemy_engine().url)
    try:
        test_client.execute(f'CREATE TABLE {plain} (id INT PRIMARY KEY)')
        limitation = _block_vector_limitation(test_client, kind)
        ddl = f'CREATE TABLE {vectors} (id INT PRIMARY KEY, v {kind}(4))'
        if limitation:
            _assert_native_type_unavailable(test_client, ddl, vectors, kind, record_property, limitation)
        else:
            test_client.execute(ddl)
        # This creates and uses MySQL's memoized parser before SDK adoption.
        assert [col['name'] for col in sa.inspect(engine).get_columns(plain)] == ['id']
        parser = engine.dialect._tabledef_parser
        adopted = Client.from_engine(engine)
        assert adopted.get_sqlalchemy_engine().dialect._tabledef_parser is parser
        if limitation:
            assert [col['name'] for col in sa.inspect(adopted.get_sqlalchemy_engine()).get_columns(plain)] == ['id']
            return
        # A new inspector ensures any cached schema data cannot hide the result.
        columns = sa.inspect(adopted.get_sqlalchemy_engine()).get_columns(vectors)
        dtype = columns[1]['type']
        assert isinstance(dtype, VectorType)
        assert (dtype.precision, dtype.dimension) == (kind[3:], 4)
    finally:
        engine.dispose()
        test_client.execute(f'DROP TABLE IF EXISTS {vectors}')
        test_client.execute(f'DROP TABLE IF EXISTS {plain}')
