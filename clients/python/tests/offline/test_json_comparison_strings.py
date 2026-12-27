# Copyright 2026 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""JSON comparison binding contracts; no database server is involved."""

import json
import operator

import pytest
from sqlalchemy import Column, Integer, MetaData, Table, column, create_engine, select
from sqlalchemy.dialects import mysql

from matrixone.sqlalchemy_ext import JSON


@pytest.mark.parametrize('compare', [operator.eq, operator.ne], ids=['eq', 'ne'])
@pytest.mark.parametrize('value', ['plain', '中文', 'a"b', r'a\b', 'a\nb', 'a\tb', 'a\x00b'])
def test_json_comparison_string_roundtrip(compare, value):
    predicate = compare(column('payload', JSON)['name'], value)
    compiled = select(predicate).compile()
    # Decode the value actually bound by the public SQLAlchemy expression.
    encoded = compiled.params[compiled.bind_names[predicate.right]]
    assert json.loads(encoded) == value


@pytest.mark.parametrize('compare', [operator.eq, operator.ne], ids=['eq', 'ne'])
@pytest.mark.parametrize('value', ['"true"', '"false"', '"null"', '"already encoded"'])
def test_json_comparison_preserves_explicit_json(compare, value):
    predicate = compare(column('payload', JSON)['name'], value)
    compiled = select(predicate).compile()
    assert compiled.params[compiled.bind_names[predicate.right]] == value


@pytest.mark.parametrize('compare', [operator.eq, operator.ne], ids=['eq', 'ne'])
@pytest.mark.parametrize('value', ['true', 'false', 'null'])
def test_json_special_strings_compare_in_string_domain(compare, value):
    predicate = compare(column('payload', JSON)['name'], value)
    sql = str(select(predicate).compile(dialect=mysql.dialect(), compile_kwargs={'literal_binds': True}))
    assert "json_type(json_extract(" in sql
    assert "'STRING'" in sql
    assert "json_extract_string(" in sql
    assert (" = " if compare is operator.eq else " != ") + f"'{value}'" in sql
    assert (" AND " if compare is operator.eq else " OR ") in sql


@pytest.mark.parametrize('compare', [operator.eq, operator.ne], ids=['eq', 'ne'])
@pytest.mark.parametrize('value', [True, False], ids=['true', 'false'])
def test_json_boolean_comparison_avoids_json_to_bool_cast(compare, value):
    predicate = compare(column('payload', JSON)['name'], value)
    sql = str(select(predicate).compile(dialect=mysql.dialect(), compile_kwargs={'literal_binds': True}))
    assert "json_type(json_extract(" in sql
    assert "'BOOLEAN'" in sql
    assert "CAST(json_extract(" in sql
    assert " AS CHAR)" in sql
    assert (" = " if compare is operator.eq else " != ") + f"'{str(value).lower()}'" in sql
    assert (" AND " if compare is operator.eq else " OR ") in sql


@pytest.mark.parametrize(
    'value,matching',
    [(True, 1), (False, 2), ('true', 3), ('false', 4), ('null', 5)],
    ids=['boolean-true', 'boolean-false', 'string-true', 'string-false', 'string-null'],
)
@pytest.mark.parametrize('compare', [operator.eq, operator.ne], ids=['eq', 'ne'])
def test_json_keyword_comparison_keeps_scalar_domains_separate(value, matching, compare):
    """Exercise the public expression with real SQL execution and distinct JSON scalar types."""

    # SQLite's built-in json_extract returns a SQL integer for JSON booleans.
    # Supply MatrixOne-style serialized JSON and string extraction functions
    # for this single member so SQLite can evaluate the SDK's actual predicate.
    def extract(document, path):
        assert path == '$."name"'
        return json.loads(document).get('name', missing)

    def serialized(document, path):
        scalar = extract(document, path)
        return None if scalar is missing else json.dumps(scalar, ensure_ascii=False)

    def string_value(document, path):
        scalar = extract(document, path)
        return scalar if isinstance(scalar, str) else None

    def scalar_type(serialized_value):
        if serialized_value is None:
            return None
        scalar = json.loads(serialized_value)
        return {bool: 'BOOLEAN', str: 'STRING', int: 'INTEGER', type(None): 'NULL'}[type(scalar)]

    missing = object()
    metadata = MetaData()
    docs = Table('documents', metadata, Column('id', Integer, primary_key=True), Column('payload', JSON))
    payloads = [True, False, 'true', 'false', 'null', None, 1, 0, 'other']
    engine = create_engine('sqlite:///:memory:')
    try:
        with engine.begin() as connection:
            raw = connection.connection.driver_connection
            raw.create_function('json_extract', 2, serialized)
            raw.create_function('json_extract_string', 2, string_value)
            raw.create_function('json_type', 1, scalar_type)
            metadata.create_all(connection)
            connection.execute(
                docs.insert(),
                [{'id': i, 'payload': {'name': scalar}} for i, scalar in enumerate(payloads, start=1)]
                + [{'id': 10, 'payload': {}}],
            )
            predicate = compare(docs.c.payload['name'], value)
            statement = select(docs.c.id).where(predicate).order_by(docs.c.id)
            # Missing members are SQL NULL and do not satisfy either predicate;
            # a present JSON null is a distinct JSON scalar from the string "null".
            expected = [matching] if compare is operator.eq else [i for i in range(1, 10) if i != matching]
            assert connection.execute(statement).scalars().all() == expected
    finally:
        engine.dispose()
