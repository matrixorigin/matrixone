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
Base client functionality for MatrixOne clients
"""

import operator
from functools import cached_property
from typing import Any, List, Optional, Tuple


def compile_mapped_insert(model, rows):
    """Resolve physical columns and ORM identity before SQLAlchemy applies bind processors."""
    from sqlalchemy import Column, insert, inspect
    from ._query_compilation import compile_expression

    mapper = inspect(model).mapper
    discriminator = mapper.polymorphic_on
    if not isinstance(discriminator, Column) or discriminator.table is not mapper.local_table:
        discriminator = None
    names = {}
    for prop in mapper.column_attrs:
        if len(prop.columns) == 1 and isinstance(prop.columns[0], Column):
            column = prop.columns[0]
            for key in (prop.key, column.name):
                if names.setdefault(key, column) is not column:
                    names[key] = None
    result = []
    for row in rows:
        values = {}
        for name, value in row.items():
            column = names.get(name)
            if column is None or column in values:
                raise ValueError(f"Unknown, ambiguous or duplicate INSERT column: {name}")
            values[column] = value
        if discriminator is not None:
            identity = values.setdefault(discriminator, mapper.polymorphic_identity)
            subtype = mapper.polymorphic_map.get(identity)
            if subtype is None or not subtype.isa(mapper):
                raise ValueError(f"Invalid polymorphic identity for {mapper.class_.__name__}")
        if result and values.keys() != result[0].keys():
            raise ValueError("All INSERT rows must have the same mapped columns")
        result.append(values)
    statement = insert(mapper.local_table).values(result[0] if len(result) == 1 else result)
    return compile_expression(statement)


def insert_row_values(row, columns, *, allow_missing=False):
    """Align rows by name. Only chained builder values allow implicit NULL."""
    unexpected = set(row) - set(columns)
    if unexpected:
        raise ValueError('unexpected INSERT columns: ' + ', '.join(sorted(unexpected)))
    if not allow_missing:
        missing = set(columns) - set(row)
        if missing:
            raise ValueError('missing INSERT columns: ' + ', '.join(sorted(missing)))
    return [row.get(column) for column in columns]


class BufferedResult:
    """One forward-only cursor over buffered rows for both client types."""

    def __init__(self, columns: List[str], rows: List[Tuple[Any, ...]], affected_rows: int = 0):
        self.columns = columns
        self.rows = rows
        self.affected_rows = affected_rows
        self._cursor = 0  # Track current position in result set

    def fetchall(self) -> List[Tuple[Any, ...]]:
        """Fetch all remaining rows"""
        remaining_rows = self.rows[self._cursor :]
        self._cursor = len(self.rows)
        return remaining_rows

    def fetchone(self) -> Optional[Tuple[Any, ...]]:
        """Fetch one row"""
        return next(self, None)

    def fetchmany(self, size: int = 1) -> List[Tuple[Any, ...]]:
        """Fetch many rows"""
        size = operator.index(size)
        if size < 0:
            raise ValueError('size must be non-negative')
        start = self._cursor
        end = min(start + size, len(self.rows))
        rows = self.rows[start:end]
        self._cursor = end
        return rows

    def scalar(self) -> Any:
        """Get scalar value (first column of first row)"""
        if self.rows and self.columns:
            return self.rows[0][0]
        return None

    def keys(self):
        """Get column names"""
        return iter(self.columns)

    def __iter__(self):
        return self

    def __next__(self):
        if self._cursor >= len(self.rows):
            raise StopIteration
        row = self.rows[self._cursor]
        self._cursor += 1
        return row

    def __len__(self):
        return len(self.rows)


class BaseMatrixOneClient:
    """
    Base class for MatrixOne clients with common SQL building logic.

    This abstract base class provides common functionality and SQL building
    logic that is shared between synchronous and asynchronous MatrixOne
    clients. It includes methods for constructing SQL statements, handling
    parameters, and managing common database operations.

    Key Features:

    - Common SQL building logic for INSERT, UPDATE, DELETE operations
    - Parameter substitution and SQL injection prevention
    - Batch operation support
    - Error handling and validation
    - Integration with MatrixOne's SQL syntax

    Supported Operations:

    - INSERT statement generation with parameter binding
    - UPDATE statement generation with WHERE conditions
    - DELETE statement generation with WHERE conditions
    - Batch INSERT operations for multiple rows
    - Parameter substitution and escaping

    Usage:

        This class is not intended to be used directly. It serves as a base
        class for Client and AsyncClient implementations, providing common
        functionality and reducing code duplication.

    Note: This is an internal base class. Use Client or AsyncClient for
    actual database operations.
    """

    @cached_property
    def Base(self):
        """Per-client declarative base used by create_all() and drop_all()."""
        from .orm import declarative_base

        return declarative_base()

    def _schema_metadata(self, base_class):
        return (self.Base if base_class is None else base_class).metadata

    def set_query_observer(self, observer=None):
        """Set a synchronous, optional callback receiving immutable QueryEvent.

        Events contain timings/outcomes, never SQL, binds or credentials.
        Missing phase measurements are None, not fabricated zero durations.
        """
        import inspect

        if observer is not None and (
            not callable(observer)
            or inspect.iscoroutinefunction(observer)
            or inspect.iscoroutinefunction(getattr(observer, '__call__', None))
        ):
            raise TypeError('query observer must be a synchronous callable or None')
        self._query_observer = observer
        return self

    def _reset_compatibility(self, overrides=None):
        from .capabilities import validate_overrides
        from .version import new_version_manager

        checked = validate_overrides(overrides)
        self._compatibility_generation = getattr(self, '_compatibility_generation', 0) + 1
        self._capability_cache_token = object()
        self._capability_overrides = checked
        self._version_manager = new_version_manager()
        self._backend_version = None

    def _build_insert_sql(self, table_name: str, data: dict) -> str:
        """
        Build INSERT SQL statement from data dictionary.

        Args:

            table_name: Name of the table
            data: Data to insert (dict with column names as keys)

        Returns:

            SQL INSERT statement string
        """
        from ._sql_literals import sql_identifier, sql_literal

        if hasattr(table_name, '__table__'):
            return compile_mapped_insert(table_name, [data])

        columns = list(data)
        return "INSERT INTO %s (%s) VALUES (%s)" % (
            sql_identifier(table_name, qualified=True),
            ", ".join(sql_identifier(column, force=True) for column in columns),
            ", ".join(sql_literal(data[column]) for column in columns),
        )

    def _build_batch_insert_sql(self, table_name: str, data_list: list) -> str:
        """Build checked literal values for the legacy batch SQL interface."""
        from ._sql_literals import sql_identifier, sql_literal

        if not data_list:
            return ""
        if hasattr(table_name, '__table__'):
            return compile_mapped_insert(table_name, data_list)
        columns = list(data_list[0])
        values = [
            "(" + ", ".join(sql_literal(value) for value in row) + ")"
            for row in (insert_row_values(record, columns) for record in data_list)
        ]
        return "INSERT INTO %s (%s) VALUES %s" % (
            sql_identifier(table_name, qualified=True),
            ", ".join(sql_identifier(column, force=True) for column in columns),
            ", ".join(values),
        )


class BaseMatrixOneExecutor:
    """
    Base class for MatrixOne executors with common insert/batch_insert logic.

    This abstract base class provides common execution logic for database
    operations that is shared between different executor implementations.
    It includes methods for data insertion, batch operations, and result
    handling that are common across synchronous and asynchronous executors.

    Key Features:

    - Common data insertion logic
    - Batch operation support
    - Result set handling
    - Error handling and validation
    - Integration with MatrixOne's data operations

    Supported Operations:

    - Single row insertion with parameter binding
    - Batch insertion for multiple rows
    - Result set creation and management
    - Error handling and exception management

    Usage:

        This class is not intended to be used directly. It serves as a base
        class for ClientExecutor and AsyncClientExecutor implementations,
        providing common functionality and reducing code duplication.

    Note: This is an internal base class. Use Client or AsyncClient for
    actual database operations.
    """

    def __init__(self, base_client: BaseMatrixOneClient):
        self.base_client = base_client

    def insert(self, table_name: str, data: dict):
        """
        Insert data into a table.

        Args:

            table_name: Name of the table
            data: Data to insert (dict with column names as keys)

        Returns:

            Result from execute method (implementation specific)
        """
        sql = self.base_client._build_insert_sql(table_name, data)
        return self._execute(sql)

    def batch_insert(self, table_name: str, data_list: list):
        """
        Batch insert data into a table.

        Args:

            table_name: Name of the table
            data_list: List of data dictionaries to insert

        Returns:

            Result from execute method (implementation specific)
        """
        if not data_list:
            # Return empty result based on the executor type
            return self._get_empty_result()

        sql = self.base_client._build_batch_insert_sql(table_name, data_list)
        return self._execute(sql)

    def _execute(self, sql: str):
        """Execute SQL - to be implemented by subclasses"""
        raise NotImplementedError("Subclasses must implement _execute method")

    def _get_empty_result(self):
        """Get empty result - to be implemented by subclasses"""
        raise NotImplementedError("Subclasses must implement _get_empty_result method")
