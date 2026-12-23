# Copyright 2021 - 2022 Matrix Origin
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

"""
MatrixOne SQLAlchemy dialect support.
"""

import sqlalchemy
from sqlalchemy import event
from sqlalchemy.dialects.mysql.reflection import MySQLTableDefinitionParser
import re

from sqlalchemy.sql.elements import ClauseElement
from sqlalchemy.dialects.mysql.base import (
    MySQLDDLCompiler,
    MySQLTypeCompiler,
    MySQLDialect,
    ischema_names as mysql_ischema_names,
)

from .vector_type import VectorType, VectorPrecision
from .._local_infile import _physical_driver
from .._sql_literals import INDEX_COLUMNS, index_columns, split_table_ddl


class _Vecf32Type(VectorType):
    """VectorType with f32 precision for ischema_names registration."""

    def __init__(self, dimension=None):
        super().__init__(dimension=dimension, precision=VectorPrecision.F32)


class _Vecf64Type(VectorType):
    """VectorType with f64 precision for ischema_names registration."""

    def __init__(self, dimension=None):
        super().__init__(dimension=dimension, precision=VectorPrecision.F64)


class _Vecf16Type(VectorType):
    def __init__(self, dimension=None):
        super().__init__(dimension=dimension, precision='f16')


class _Vecf8Type(VectorType):
    def __init__(self, dimension=None):
        super().__init__(dimension=dimension, precision='f8')


class _Vecf4Type(VectorType):
    def __init__(self, dimension=None):
        super().__init__(dimension=dimension, precision='f4')


class _Vecbf16Type(VectorType):
    def __init__(self, dimension=None):
        super().__init__(dimension=dimension, precision='bf16')


class _Vecint8Type(VectorType):
    def __init__(self, dimension=None):
        super().__init__(dimension=dimension, precision='int8')


class _Vecuint8Type(VectorType):
    def __init__(self, dimension=None):
        super().__init__(dimension=dimension, precision='uint8')


# Extend MySQL's ischema_names with MatrixOne-specific types
_mo_ischema_names = mysql_ischema_names.copy()
_mo_ischema_names["vecf32"] = _Vecf32Type
_mo_ischema_names["vecf64"] = _Vecf64Type
_mo_ischema_names["vecf16"] = _Vecf16Type
_mo_ischema_names["vecf8"] = _Vecf8Type
_mo_ischema_names["vecf4"] = _Vecf4Type
_mo_ischema_names["vecbf16"] = _Vecbf16Type
_mo_ischema_names["vecint8"] = _Vecint8Type
_mo_ischema_names["vecuint8"] = _Vecuint8Type
_mo_ischema_names["bool"] = mysql_ischema_names["boolean"]
# Older servers emit uppercase types when describing views. Keep MySQL's
# global registry untouched while accepting both server spellings.
_mo_ischema_names.update({name.upper(): value for name, value in tuple(_mo_ischema_names.items())})


class _MatrixOneTableDefinitionParser(MySQLTableDefinitionParser):
    """Handle MatrixOne's SHOW CREATE extensions before MySQL reflection."""

    def _parse_column(self, line, state):
        # MySQL strips doubled quotes but leaves MatrixOne's escaped slashes.
        if '\\\\' in line:
            match = self._re_column.match(line)
            if match and match['coltype'].lower() in ('enum', 'set') and match['arg']:
                start, end = match.span('arg')
                line = line[:start] + match['arg'].replace('\\\\', '\\') + line[end:]
        before = len(state.columns)
        super()._parse_column(line, state)
        if len(state.columns) > before:
            column = state.columns[-1]
            column['name'] = self.preparer._unescape_identifier(column['name'])

    def _parse_keyexprs(self, identifiers):
        # The MySQL parser leaves doubled identifier quotes in columns and keys.
        return [
            (self.preparer._unescape_identifier(name), length, modifiers)
            for name, length, modifiers in super()._parse_keyexprs(identifiers)
        ]

    def parse(self, show_create, charset):
        # Only top-level commas separate definitions. In particular the MySQL
        # line parser must never see continuation lines from a column comment.
        header, definitions, suffix = split_table_ddl(show_create)
        state = super().parse(header, charset)
        # Table options can also contain quoted newlines. Only dispatch
        # partition clauses outside those strings to the MySQL parser.
        lines = re.finditer(r"""(?:'[^']*'|"[^"]*"|`[^`]*`|[^'"`\r\n])+""", suffix)
        options = next(lines)[0]
        if options.startswith(') '):
            self._parse_table_options(options, state)
        for line in lines:
            if 'PARTITION' in line[0] and hasattr(self, '_parse_partition_options'):
                self._parse_partition_options(line[0], state)
        constraints = {'key': state.keys, 'fk_constraint': state.fk_constraints, 'ck_constraint': state.ck_constraints}
        for definition in definitions:
            line = '  ' + definition
            if definition.startswith(self.preparer.initial_quote):
                self._parse_column(line, state)
                continue
            kind, spec = self._parse_constraints(line)
            if kind in constraints:
                constraints[kind].append(spec)
            elif definition:
                sqlalchemy.util.warn(f'Unknown schema content: {definition!r}')
        return state

    def _parse_constraints(self, line):
        match = re.fullmatch(
            r'\s*(?:KEY\s+(?P<vector>`(?:``|[^`])+`)\s+USING\s+(?P<algo>ivfflat|hnsw)'
            rf'|FULLTEXT\s+(?P<text>`(?:``|[^`])+`))\s*\(\s*(?P<columns>{INDEX_COLUMNS})\s*\)'
            r'\s*(?P<options>.*?)\s*,?\s*',
            line,
            re.I | re.S,
        )
        if not match:
            kind, spec = super()._parse_constraints(line)
            if kind == 'key':
                if spec['name'] is not None:
                    spec['name'] = self.preparer._unescape_identifier(spec['name'])
                if spec.get('comment') is not None:
                    spec['comment'] = spec['comment'][1:-1].replace("''", "'")
            return kind, spec
        name = match['vector'] or match['text']
        spec = dict(
            name=name[1:-1].replace('``', '`'),
            columns=[(column, None, '') for column in index_columns(match['columns'])],
            type=None if match['algo'] else 'FULLTEXT',
            parser=None,
        )
        options = match['options']
        if match['algo']:
            from .._vector_options import vector_options

            algorithm = match['algo'].lower()
            spec['vector'] = dict(index_type=algorithm, **vector_options(options, algorithm))
        else:
            spec['parser'], spec['fulltext'] = self._fulltext_options(options)
        return 'key', spec

    def _fulltext_options(self, options):
        # SHOW CREATE emits options in canonical order. Consume the entire
        # suffix so words inside COMMENT can never become index options.
        match = re.fullmatch(
            rf'(?:INCLUDE\s*\(\s*(?P<include>{INDEX_COLUMNS})\s*\)\s*)?'
            r"(?:WITH\s+PARSER\s+(?P<quote>['`]?)(?P<parser>\w+)(?P=quote)(?=\s|$)\s*)?"
            r'(?:(?P<async>ASYNC)\b\s*)?(?:(?P<invisible>INVISIBLE)\b\s*)?'
            r"(?:COMMENT\s+'(?P<comment>(?:''|[^'])*)')?",
            options,
            re.I,
        )
        if not match:
            raise ValueError('Unsupported FULLTEXT index options')
        extra = {flag: True for flag in ('async', 'invisible') if match[flag]}
        if match['include']:
            extra['include'] = tuple(index_columns(match['include']))
        if match['comment'] is not None:
            extra['comment'] = match['comment'].replace("''", "'")
        return match['parser'], extra


def _decode_index_comment(comment, server_version, backslash_escapes):
    """Undo SHOW CREATE formatting after the quoted literal has been parsed."""
    from ..version import VersionInfo, VersionManager

    versions = VersionManager()
    version = versions._parse_matrixone_version(server_version)
    if version and versions.parse_version(version) <= VersionInfo(4, 2, 9):
        # Released formatStr doubles backticks but leaves backslashes raw.
        return comment.replace('``', '`')
    if not backslash_escapes:
        return comment
    escapes = {'n': '\n', 'r': '\r', '0': '\0', '\\': '\\'}
    return re.sub(r'\\([nr0\\])', lambda m: escapes[m[1]], comment)


class MatrixOneDialect(MySQLDialect):
    """
    MatrixOne dialect for SQLAlchemy.

    This dialect extends MySQL dialect to support MatrixOne-specific features
    including vector types (vecf32/vecf64), fulltext search, and other
    MatrixOne-specific SQL constructs.

    Key Features:

    - Full MySQL compatibility for standard operations
    - Support for MatrixOne vector types (vecf32, vecf64)
    - Fulltext search syntax support
    - MatrixOne-specific error handling
    - Connection charset configuration
    - Statement caching support

    Supported MatrixOne Features:
    - Vector data types and operations
    - Fulltext indexing and search
    - Snapshot and PITR operations
    - Account and user management
    - Vector similarity search functions

    Usage:

        # Create engine with MatrixOne dialect
        engine = create_engine(
            'matrixone://user:password@host:port/database',
            dialect=MatrixOneDialect()
        )

        # Or use the dialect name in connection string
        engine = create_engine('matrixone+mysql://user:password@host:port/database')

    Note: This dialect is automatically used when connecting to MatrixOne
    databases through the MatrixOne Python client.
    """

    name = "matrixone"
    driver = "pymysql"
    # Standalone compilation must preserve Decimal as PyMySQL/aiomysql do.
    supports_native_decimal = True

    ischema_names = _mo_ischema_names

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        # Initialize missing MySQL dialect attributes
        self._connection_charset = "utf8mb4"
        # Set MySQL dialect compatibility flags
        # This flag is used by MySQL dialect to handle foreign key reflection quirks
        # For MatrixOne, we set it to False as we don't have those specific MySQL bugs
        self._needs_correct_for_88718_96365 = False

    @classmethod
    def engine_created(cls, engine):
        _install_compiler_contract(engine)

    def _extract_error_code(self, exception):
        """Extract error code from MatrixOne exceptions."""
        if hasattr(exception, "args") and len(exception.args) > 0:
            if isinstance(exception.args[0], int):
                return exception.args[0]
        return None

    # MatrixOne supports MySQL-compatible syntax
    supports_statement_cache = True

    construct_arguments = [
        (cls, dict(options, vector=None, fulltext=None, comment=None) if cls is sqlalchemy.Index else options)
        for cls, options in MySQLDialect.construct_arguments
    ]

    @sqlalchemy.util.memoized_property
    def _tabledef_parser(self):
        return _MatrixOneTableDefinitionParser(self, self.identifier_preparer)

    def get_indexes(self, connection, table_name, schema=None, **kw):
        kw.setdefault("info_cache", {})
        state = self._parsed_state_or_create(connection, table_name, schema, **kw)
        keys = {key['name']: key for key in state.keys}
        indexes = super().get_indexes(connection, table_name, schema, **kw)
        for index in indexes:
            # Older MySQL DDL compilers read the parser under mysql even
            # when reflection and prefix compilation use the dialect name.
            options = index.get('dialect_options', {})
            if 'matrixone_with_parser' in options:
                options['mysql_with_parser'] = options['matrixone_with_parser']
            key = keys.get(index['name'], {})
            # Never mutate the cached parser state. All index kinds use the
            # same SHOW CREATE quoting and the same compiler for COMMENT.
            comment = key.get('comment')
            for kind in ('vector', 'fulltext'):
                if key.get(kind):
                    details = key[kind].copy()
                    comment = details.pop('comment', None)
                    if details:
                        index.setdefault('dialect_options', {})['matrixone_' + kind] = details
            if comment is not None:
                if '\\' in comment or '``' in comment:
                    driver = _physical_driver(connection.connection)
                    comment = _decode_index_comment(
                        comment, getattr(driver, 'server_version', ''), self._backslash_escapes
                    )
                index.setdefault('dialect_options', {})['matrixone_comment'] = comment
        return indexes

    def get_table_names(self, connection, schema=None, **kw):
        """Get table names from MatrixOne database."""
        # MatrixOne doesn't use schemas, use current database if schema is None
        if schema is None:
            try:
                result = connection.execute(sqlalchemy.text("SELECT DATABASE()"))
                schema = result.scalar()
            except Exception:
                raise ValueError("Failed to get current database. Use 'USE database_name' or specify schema parameter.")
            if not schema:
                raise ValueError("No database selected. Use 'USE database_name' or specify schema parameter.")

        return super().get_table_names(connection, schema, **kw)

    def has_table(self, connection, table_name, schema=None, **kw):
        """Check if table exists in MatrixOne database."""
        # MatrixOne doesn't use schemas, but MySQL dialect requires schema to be not None
        # Use current database name as schema to satisfy MySQL dialect requirements
        if schema is None:
            try:
                result = connection.execute(sqlalchemy.text("SELECT DATABASE()"))
                schema = result.scalar()
            except Exception:
                raise ValueError("Failed to get current database. Use 'USE database_name' or specify schema parameter.")
            if not schema:
                raise ValueError("No database selected. Use 'USE database_name' or specify schema parameter.")

        return super().has_table(connection, table_name, schema, **kw)

    def get_columns(self, connection, table_name, schema=None, **kw):
        """Get column information including vector types."""
        columns = super().get_columns(connection, table_name, schema, **kw)
        # Process vector columns (case-insensitive)
        for column in columns:
            if isinstance(column["type"], str):
                type_str_lower = column["type"].lower()
                if type_str_lower.startswith("vecf32"):
                    column["type"] = self._create_vector_type("f32", column["type"])
                elif type_str_lower.startswith("vecf64"):
                    column["type"] = self._create_vector_type("f64", column["type"])

        return columns

    def _describe_table(self, connection, table, charset=None, full_name=None):
        # MatrixOne DESCRIBE uses DATE(0) and may place widths after UNSIGNED;
        # SQLAlchemy's MySQL reflection parser expects DATE and width first.
        rows = super()._describe_table(connection, table, charset=charset, full_name=full_name)
        normalized = []
        for row in rows:
            spelling = row[1]
            if not any(quote in spelling for quote in ("'", '"', '`')):
                spelling = spelling.lower()
                spelling = re.sub(
                    r'^(tinyint|smallint|mediumint|int|integer|bigint) unsigned(\([0-9]+\))$',
                    r'\1\2 unsigned',
                    spelling,
                )
            if spelling == 'date(0)':
                spelling = 'date'
            normalized.append(tuple(row[:1]) + (spelling,) + tuple(row[2:]))
        return normalized

    def _create_vector_type(self, precision: str, type_str: str):
        """Create appropriate vector type from string."""
        # Extract dimension from vecf32(128), VECF32(128), vecf64(256), etc.
        # Handle case-insensitive matching
        import re

        from .vector_type import VectorType

        # Clean the input string and make it lowercase for pattern matching
        clean_type_str = type_str.strip().lower()

        # Build pattern dynamically to avoid f-string issues
        if precision == "f32":
            pattern = r"vecf32\((\d+)\)"
        elif precision == "f64":
            pattern = r"vecf64\((\d+)\)"
        else:
            pattern = rf"vecf{precision}\((\d+)\)"

        match = re.search(pattern, clean_type_str)

        if match:
            try:
                dimension = int(match.group(1))
                return VectorType(dimension=dimension, precision=precision)
            except ValueError:
                pass

        return VectorType(precision=precision)

    def type_descriptor(self, type_):
        """Handle MatrixOne specific types."""
        # Don't convert VectorType - let it pass through to the type compiler
        if hasattr(type_, "__visit_name__") and type_.__visit_name__ == "VECTOR":
            return type_  # Return the VectorType itself, don't convert to VARCHAR
        return super().type_descriptor(type_)


class MatrixOneCompiler(MySQLDialect.statement_compiler):
    """MatrixOne SQL compiler for handling vector types."""

    def visit_select(self, select_stmt, asfrom=False, **kwargs):
        snapshot = select_stmt._annotations.get('matrixone_snapshot')
        if snapshot is not None and (asfrom or self.stack or kwargs.get('visiting_cte') is not None):
            raise ValueError('Snapshot annotations on nested SELECTs or CTEs are unsupported')
        sql = super().visit_select(select_stmt, asfrom=asfrom, **kwargs)
        if snapshot is not None:
            from .._snapshot_sql import rewrite_snapshot

            # Defer the grammar value until positional/postcompile bind scanning
            # finishes, so bind-looking snapshot names remain data.
            occupied = set(self.binds).union(self.bind_names.values(), self.escaped_bind_names.values())
            index = 0
            name = '_matrixone_snapshot_0_value'
            while name in occupied:
                index += 1
                name = '_matrixone_snapshot_' + str(index) + '_value'
            # The fixed suffix cannot collide with expanding binds' numeric suffixes.
            self._matrixone_snapshot_binding = (name, snapshot)
            token = self.process(
                sqlalchemy.bindparam(name, snapshot, type_=sqlalchemy.String(), literal_execute=True),
                literal_binds=False,
                render_postcompile=bool(kwargs.get('render_postcompile') or kwargs.get('literal_binds')),
            )
            sql = rewrite_snapshot(sql, snapshot, snapshot_token=token)
        return sql

    def construct_params(self, *args, **kwargs):
        parameters = super().construct_params(*args, **kwargs)
        binding = getattr(self, '_matrixone_snapshot_binding', None)
        if binding is not None and binding[0] in parameters:
            # Execution parameters cannot replace immutable snapshot annotations.
            # Never re-add a value already consumed by eager postcompilation.
            parameters[binding[0]] = binding[1]
        return parameters

    def visit_user_defined_type(self, type_, **kw):
        """Handle user-defined vector types."""
        if hasattr(type_, "get_col_spec"):
            return type_.get_col_spec()
        return super().visit_user_defined_type(type_, **kw)


class MatrixOneTypeCompiler(MySQLTypeCompiler):
    """Compile MatrixOne types consistently across supported SQLAlchemy versions."""

    def _visit_enumerated_values(self, name, type_, enumerated_values):
        # Older MySQL type compilers omit backslash escaping in ENUM and SET.
        compiler = self.dialect.statement_compiler(self.dialect, None)
        values = (compiler.render_literal_value(value, sqlalchemy.String()) for value in enumerated_values)
        return self._extend_string(type_, {}, f"{name}({','.join(values)})")

    def visit_VECTOR(self, type_, **kw):
        return type_.get_col_spec() if hasattr(type_, 'get_col_spec') else 'VECTOR'


class MatrixOneDDLCompiler(MySQLDDLCompiler):
    """Render implicit AUTO_INCREMENT only for the type this dialect sees."""

    def visit_create_index(self, create, **kw):
        index = create.element
        vector = index.kwargs.get('matrixone_vector')
        if vector:
            from .vector_index import VectorIndex, _compile_vector_index
            from .._vector_options import pop_tuning_sql

            (column,) = index.columns
            options = dict(vector)
            quantization = options.pop('quantization', None)
            extra = {key: options.pop(key) for key in ('include', 'comment') if key in options}
            tuning = pop_tuning_sql(options)
            spec = VectorIndex(index.name, column.name, **options)
            spec.table = index.table
            ddl = _compile_vector_index(spec, self, getattr(create, 'if_not_exists', False))
            ddl += tuning
            if quantization is not None:
                ddl += ' QUANTIZATION ' + self.sql_compiler.render_literal_value(quantization, sqlalchemy.String())
        else:
            ddl = super().visit_create_index(create, **kw)
            extra = index.kwargs.get('matrixone_fulltext') or {}
        if extra.get('include'):
            ddl += ' INCLUDE (' + ', '.join(self.preparer.quote_identifier(name) for name in extra['include']) + ')'
        if extra.get('async'):
            ddl += ' ASYNC'
        if extra.get('invisible'):
            ddl += ' INVISIBLE'
        comment = extra.get('comment', index.kwargs.get('matrixone_comment'))
        if comment is not None:
            ddl += ' COMMENT ' + self.sql_compiler.render_literal_value(comment, sqlalchemy.String())
        return ddl

    def get_column_specification(self, column, **kw):
        specification = super().get_column_specification(column, **kw)
        resolved_type = column.type.dialect_impl(self.dialect)
        auto_increment = ' AUTO_INCREMENT'
        if (
            column.autoincrement == 'auto'
            and resolved_type._type_affinity is not sqlalchemy.Integer
            and specification.endswith(auto_increment)
        ):
            specification = specification[: -len(auto_increment)]
        return specification


# Register the dialect
MatrixOneDialect.statement_compiler = MatrixOneCompiler
MatrixOneDialect.type_compiler = MatrixOneTypeCompiler
MatrixOneDialect.type_compiler_cls = MatrixOneTypeCompiler
MatrixOneDialect.ddl_compiler = MatrixOneDDLCompiler


# MatrixOneVectorType removed - use VectorType from vector_type.py instead


class _AsyncBinaryEscape:
    """One instance-local adapter; all nonbinary values retain the driver owner."""

    def __init__(self, original):
        self.original = original

    def __call__(self, value):
        if isinstance(value, (bytes, bytearray, memoryview)):
            from .._sql_literals import sql_literal

            return sql_literal(value)
        return self.original(value)


def _prepare_async_binary(dbapi_connection, connection_record, connection_proxy):
    from aiomysql import Connection

    driver = _physical_driver(dbapi_connection)
    if isinstance(driver, Connection) and not isinstance(driver.escape, _AsyncBinaryEscape):
        driver.escape = _AsyncBinaryEscape(driver.escape)


def adapt_engine_dialect(engine):
    """Add MatrixOne traits without replacing the driver's initialization owner.

    SQLAlchemy's first-connect closure retains this object, even for a lazy
    engine. Keep its DBAPI, ping, server state and driver-specific overrides.
    """
    _install_compiler_contract(engine)
    if engine.dialect.driver == 'aiomysql':
        # Older dialects infer PyMySQL's signature, but aiomysql requires False.
        # Set it before pre-ping, which runs before checkout listeners.
        engine.dialect._send_false_to_ping = True
        # Separately constructed engines may share a pool with another dialect.
        # Pre-ping belongs to that pool, not necessarily this engine proxy.
        pool_dialect = getattr(engine.pool, '_dialect', None)
        if pool_dialect is not engine.dialect and getattr(pool_dialect, 'driver', None) == 'aiomysql':
            pool_dialect._send_false_to_ping = True
        if _prepare_async_binary not in engine.pool.dispatch.checkout:
            # Also covers pools warmed before explicit SDK adoption.
            event.listen(engine.pool, 'checkout', _prepare_async_binary, insert=True)
    dialect = engine.dialect
    if isinstance(dialect, MatrixOneDialect):
        return
    driver_type = type(dialect)
    dialect.__class__ = type(
        'MatrixOne_' + driver_type.__name__,
        (driver_type, MatrixOneDialect),
        {
            'supports_statement_cache': True,
            'statement_compiler': MatrixOneCompiler,
            'ddl_compiler': MatrixOneDDLCompiler,
        },
    )
    dialect.__dict__.pop("_tabledef_parser", None)
    dialect.ischema_names = dict(dialect.ischema_names, **_mo_ischema_names)
    compiler = MatrixOneTypeCompiler(dialect)
    dialect.type_compiler = compiler
    dialect.type_compiler_instance = compiler
    engine.clear_compiled_cache()


_COMPILER_CONTRACT = 'matrixone-snapshot-v1'
_PREPARED_ATTRIBUTE = '_matrixone_compiler_prepared'


def _prepare_compiler_statement(connection, statement, multiparams, params, execution_options):
    """Partition external caches without changing the caller's cache or dialect owner."""
    if not isinstance(statement, ClauseElement):
        return statement, multiparams, params
    if statement._annotations.get('matrixone_compiler_contract') == _COMPILER_CONTRACT:
        return statement, multiparams, params
    memo = getattr(statement, _PREPARED_ATTRIBUTE, None)
    # Generative SQLAlchemy copies may inherit __dict__; never reuse a parent's SQL.
    if memo is not None and memo[0] is statement and memo[1] == _COMPILER_CONTRACT:
        prepared = memo[2]
    else:
        prepared = statement._annotate({'matrixone_compiler_contract': _COMPILER_CONTRACT})
        prepared.__dict__.pop(_PREPARED_ATTRIBUTE, None)
        setattr(statement, _PREPARED_ATTRIBUTE, (statement, _COMPILER_CONTRACT, prepared))
    return prepared, multiparams, params


def _install_compiler_contract(engine):
    # OptionEngine inherits its base engine's listeners. contains() avoids duplicate
    # registration on an exact engine; duplicate inherited calls are harmless.
    if not event.contains(engine, 'before_execute', _prepare_compiler_statement):
        event.listen(engine, 'before_execute', _prepare_compiler_statement, retval=True)
