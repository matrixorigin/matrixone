"""
Offline tests for all JSON functionality - verify SQL generation.

Tests cover:
- JSON functions (json_extract, json_set, json_insert, json_replace)
- SQLAlchemy standard syntax (column['key'], .astext, .cast())
- Boolean handling
"""

import json
import pytest
from sqlalchemy import (
    Boolean,
    Column,
    Integer,
    String,
    select,
    update,
    Numeric,
    create_engine,
    literal,
    MetaData,
    Table,
)
from sqlalchemy.dialects.mysql import JSON

from matrixone.orm import declarative_base
from matrixone.sqlalchemy_ext import (
    JSON,
    json_extract,
    json_extract_float64,
    json_extract_string,
    json_insert,
    json_replace,
    json_set,
)

Base = declarative_base()


class JsonModel(Base):
    """Unified test model with JSON column."""

    __tablename__ = 'test_json_all'
    id = Column(Integer, primary_key=True)
    name = Column(String(100))
    data = Column(JSON)  # MatrixOne JSON type with standard syntax support


class TestJSONExtract:
    """Test json_extract function SQL generation."""

    def test_single_path(self):
        """Test single path extraction."""
        stmt = select(JsonModel.name, json_extract(JsonModel.data, '$.field').label('value'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "json_extract(test_json_all.data, '$.field')" in sql
        assert ":json_extract" not in sql  # Path should be literal

    def test_multiple_paths(self):
        """Test multiple paths extraction."""
        stmt = select(json_extract(JsonModel.data, '$.field1', '$.field2').label('result'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "'$.field1', '$.field2'" in sql

    def test_nested_path(self):
        """Test nested path extraction."""
        stmt = select(json_extract(JsonModel.data, '$.user.address.city'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "'$.user.address.city'" in sql

    def test_array_index(self):
        """Test array index extraction."""
        stmt = select(json_extract(JsonModel.data, '$.items[0]'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "'$.items[0]'" in sql

    def test_wildcard_paths(self):
        """Test wildcard path extraction."""
        # Just verify statements can be created
        stmt1 = select(json_extract(JsonModel.data, '$[*]'))
        stmt2 = select(json_extract(JsonModel.data, '$.*'))
        stmt3 = select(json_extract(JsonModel.data, '$**.name'))
        assert stmt1 is not None
        assert stmt2 is not None
        assert stmt3 is not None


class TestJSONExtractTyped:
    """Test typed extraction functions."""

    def test_extract_string(self):
        """Test json_extract_string SQL generation."""
        stmt = select(json_extract_string(JsonModel.data, '$.name'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "json_extract_string" in sql
        assert "'$.name'" in sql

    def test_extract_float64(self):
        """Test json_extract_float64 SQL generation."""
        stmt = select(json_extract_float64(JsonModel.data, '$.price'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "json_extract_float64" in sql
        assert "'$.price'" in sql


class TestJSONModification:
    """Test json_set/insert/replace SQL generation."""

    def test_json_set(self):
        """Test json_set SQL generation."""
        stmt = update(JsonModel).values(data=json_set(JsonModel.data, '$.field', 'value'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "json_set(test_json_all.data, '$.field'" in sql
        assert "value" in sql

    def test_json_insert(self):
        """Test json_insert SQL generation."""
        stmt = update(JsonModel).values(data=json_insert(JsonModel.data, '$.new_field', 'value'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "json_insert(test_json_all.data, '$.new_field'" in sql

    def test_json_replace(self):
        """Test json_replace SQL generation."""
        stmt = update(JsonModel).values(data=json_replace(JsonModel.data, '$.field', 'new_value'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "json_replace(test_json_all.data, '$.field'" in sql

    def test_multiple_fields(self):
        """Test multiple field updates."""
        stmt = update(JsonModel).values(data=json_set(JsonModel.data, '$.field1', 'value1', '$.field2', 'value2'))
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "'$.field1'" in sql
        assert "'$.field2'" in sql


@pytest.mark.parametrize(
    'function',
    [
        json_extract,
        json_extract_string,
        json_extract_float64,
        json_set,
        json_insert,
        json_replace,
    ],
)
@pytest.mark.parametrize(
    'path',
    [
        '$.ordinary',
        '$."owner\'s"',
        '$."a\\\\b"',
        '$."中文"',
        "$.x'), 'different path') --",
    ],
)
def test_json_path_reaches_sql_function_unchanged(function, path):
    # A real SQL parser/DBAPI boundary, with only the JSON function replaced by
    # an echo receiver: paths must remain data, including on cached executions.
    engine = create_engine('sqlite://')
    try:
        with engine.connect() as connection:
            connection.connection.create_function(function.name, -1, lambda *args: args[1])
            for current_path in ('$.control', path):
                args = [literal('{}'), current_path]
                if function in (json_set, json_insert, json_replace):
                    args.append(42)
                assert connection.execute(select(function(*args))).scalar() == current_path
    finally:
        engine.dispose()


@pytest.mark.parametrize('function,expected', [(json_set, 42), (json_insert, 0), (json_replace, 42)])
def test_json_path_mutation_supports_executemany(function, expected):
    engine = create_engine('sqlite://')
    table = Table('json_path_batch', MetaData(), Column('id', Integer), Column('data', String))
    try:
        table.create(engine)
        with engine.begin() as connection:
            expression = function(literal(json.dumps({"owner's": 0})), '$."owner\'s"', 42)
            connection.execute(table.insert().values(data=expression), [{'id': 1}, {'id': 2}])
            rows = connection.execute(select(table.c.id, table.c.data).order_by(table.c.id)).all()
            assert [(row[0], json.loads(row[1])) for row in rows] == [
                (1, {"owner's": expected}),
                (2, {"owner's": expected}),
            ]
    finally:
        engine.dispose()


class TestStandardSyntax:
    """Test SQLAlchemy standard JSON syntax."""

    def test_dict_access_syntax(self):
        """Test column['key'] syntax exists."""
        expr = JsonModel.data['brand']
        assert expr is not None
        assert hasattr(expr, 'astext')
        assert hasattr(expr, 'cast')
        assert hasattr(expr, 'asbool')

    def test_nested_access(self):
        """Test nested access column['key1']['key2']."""
        expr = JsonModel.data['hardware']['processor']
        assert expr is not None
        assert hasattr(expr, 'astext')

    def test_astext_property(self):
        """Test .astext property."""
        expr = JsonModel.data['brand'].astext
        assert expr is not None

    def test_asbool_property(self):
        """Test .asbool property for booleans."""
        expr = JsonModel.data['active'].asbool
        assert expr is not None

    def test_cast_method(self):
        """Test .cast() method."""
        expr = JsonModel.data['price'].cast(Numeric)
        assert expr is not None

    @pytest.mark.parametrize(
        'key,path',
        [
            ('brand', '$."brand"'),
            ("owner's", '$."owner\'s"'),
            ('a"b', '$."a\\"b"'),
            ('a\\b', '$."a\\\\b"'),
            ('x.y', '$."x.y"'),
            ('', '$.""'),
            ('*', '$."*"'),
            ('items[0]', '$."items[0]"'),
            ('\n\t\r\b\f\x00', '$."\\n\\t\\r\\b\\f\\u0000"'),
            ('中文😀', '$."中文😀"'),
            ('42', '$."42"'),
            (42, '$[42]'),
        ],
    )
    def test_member_path_is_bound_data(self, key, path):
        compiled = select(JsonModel.data[key].astext).compile()
        assert list(compiled.params.values()) == [path]
        assert path not in str(compiled)

    @pytest.mark.parametrize(
        'convert,function',
        [
            (lambda value: value, 'json_extract'),
            (lambda value: value.astext, 'json_extract_string'),
            (lambda value: value.asbool, 'json_extract'),
            (lambda value: value.cast(Integer), 'json_extract'),
            (lambda value: value.cast(Numeric()), 'json_extract'),
            (lambda value: value.cast(String), 'json_extract_string'),
            (lambda value: value.cast(String()), 'json_extract_string'),
            (lambda value: value.cast(Boolean), 'json_extract'),
            (lambda value: value == 'value', 'json_extract'),
            (lambda value: value != 'value', 'json_extract'),
            (lambda value: value > 1, 'json_extract'),
            (lambda value: value < 1, 'json_extract'),
            (lambda value: value >= 1, 'json_extract'),
            (lambda value: value <= 1, 'json_extract'),
        ],
    )
    def test_consumers_preserve_nested_member_path(self, convert, function):
        expression = convert(JsonModel.data["owner's"]['x.y'])
        compiled = select(expression).compile()
        assert '$."owner\'s"."x.y"' in compiled.params.values()
        assert function + '(' in str(compiled)

    def test_nested_access_does_not_mutate_parent_or_sibling(self):
        parent = JsonModel.data['x.y']
        first = parent['a"b']
        second = parent['😀']
        compiled = select(parent.astext, first.astext, second.astext, parent.astext).compile()
        assert list(compiled.params.values()) == [
            '$."x.y"',
            '$."x.y"."a\\"b"',
            '$."x.y"."😀"',
            '$."x.y"',
        ]

    @pytest.mark.parametrize('source', ['orm', 'table', 'alias', 'literal'])
    def test_default_projection_uses_underlying_from_dependency(self, source):
        table = JsonModel.__table__.alias('json_alias') if source == 'alias' else JsonModel.__table__
        column = JsonModel.data if source == 'orm' else table.c.data
        if source == 'literal':
            column = literal({'x.y': {'value': 7}}, type_=JSON)
        statement = select(column['x.y']['value'])
        compiled = statement.compile()
        assert '$."x.y"."value"' in compiled.params.values()
        froms = statement.get_final_froms()
        if source == 'literal':
            assert froms == []
            assert 'FROM' not in str(compiled)
        else:
            assert len(froms) == 1
            assert froms[0] is table


class TestComplexQueries:
    """Test complex query SQL generation."""

    def test_multiple_json_functions(self):
        """Test multiple JSON functions in single query."""
        stmt = select(
            JsonModel.name,
            json_extract(JsonModel.data, '$.field1').label('f1'),
            json_extract_float64(JsonModel.data, '$.field2').label('f2'),
            json_extract_string(JsonModel.data, '$.field3').label('f3'),
        )
        sql = str(stmt.compile(compile_kwargs={"literal_binds": True}))
        assert "json_extract(test_json_all.data, '$.field1')" in sql
        assert "json_extract_float64(test_json_all.data, '$.field2')" in sql
        assert "json_extract_string(test_json_all.data, '$.field3')" in sql


@pytest.mark.parametrize(
    'function,expected',
    [
        (
            json_set,
            [
                {'existing': 11, 'keep': 1, 'new': 21},
                {'existing': 42, 'keep': 32},
            ],
        ),
        (
            json_insert,
            [
                {'existing': 0, 'keep': 1, 'new': 21},
                {'existing': 0, 'keep': 1},
            ],
        ),
        (
            json_replace,
            [
                {'existing': 11, 'keep': 1},
                {'existing': 42, 'keep': 32},
            ],
        ),
    ],
)
def test_json_multi_path_updates_rebind_every_pair_on_cached_execution(function, expected):
    engine = create_engine('sqlite://')
    table = Table('json_cache_updates', MetaData(), Column('id', Integer), Column('data', String))
    cache = {}
    try:
        table.create(engine)
        with engine.begin() as connection:
            initial = json.dumps({'existing': 0, 'keep': 1})
            connection.execute(table.insert(), [{'id': 1, 'data': initial}, {'id': 2, 'data': initial}])
            connection = connection.execution_options(compiled_cache=cache)
            updates = [
                (1, '$.existing', 11, '$.new', 21),
                (2, '$.keep', 32, '$.existing', 42),
            ]
            for row_id, first_path, first_value, second_path, second_value in updates:
                expression = function(table.c.data, first_path, first_value, second_path, second_value)
                connection.execute(update(table).where(table.c.id == row_id).values(data=expression))
                # Both UPDATEs must reuse the same shape; differing paths and
                # values must come from fresh bound parameters.
                assert len(cache) == 1

            rows = connection.execute(select(table.c.data).order_by(table.c.id)).scalars().all()
            assert [json.loads(row) for row in rows] == expected
    finally:
        engine.dispose()


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
