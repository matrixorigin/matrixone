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
MatrixOne ORM - SQLAlchemy-like interface for MatrixOne database

This module provides a SQLAlchemy-compatible ORM interface for MatrixOne.
It supports both custom MatrixOne models and full SQLAlchemy integration.

For aggregate functions (COUNT, SUM, AVG, etc.), we recommend using SQLAlchemy's func module:
    from sqlalchemy import func
    query.select(func.count("id"))
    query.select(func.sum("amount"))

This provides better type safety and integration with SQLAlchemy.
"""

from __future__ import annotations

import logging
from ._query_compilation import (
    adapt_expression,
    compile_expression,
    compile_predicate,
    conjoin_conditions,
    compile_from,
    selectable_of,
    statement_compilation,
    compile_cte,
    collect_native_ctes,
    mapped_label,
    normalize_expression,
    validate_alias_field,
)
from ._projection import EntitySlot, Projection, RowData, entity_columns, join_name, materialize
from ._utils import rows_from_result
from ._sql_literals import identifier_parts, sql_identifier, sql_literal, substitute_parameters
from .sql_builder import _validate_mutation_clauses
from copy import copy
from functools import cached_property
from itertools import chain
from typing import Any, Dict, Iterable, List, Optional, TypeVar

from sqlalchemy import Column
from sqlalchemy.sql.elements import ClauseElement, Label
from sqlalchemy.sql.selectable import CTE as NativeCTE, TableClause
from sqlalchemy.orm import ColumnProperty, InstrumentedAttribute

# SQLAlchemy compatibility import
try:
    from sqlalchemy.orm import declarative_base
except ImportError:
    from sqlalchemy.ext.declarative import declarative_base

logger = logging.getLogger(__name__)

T = TypeVar("T")

# Export declarative_base for direct import
__all__ = ["declarative_base", "Query", "MatrixOneQuery"]


def _first_query(query):
    """Cap a private copy at one row without widening an explicit LIMIT 0."""
    return copy(query).limit(0 if query._limit_count == 0 else 1)


def _count_sql(sql):
    """Count result rows, including projection, grouping and pagination."""
    return f"SELECT COUNT(*) FROM ({sql}) AS _mo_count"


# For SQL functions, we recommend using SQLAlchemy's func module for better integration:
#
# from sqlalchemy import func
#
# # For SQLAlchemy models:
# query.select(func.count(User.id))
# query.select(func.sum(Order.amount))
# query.select(func.avg(Product.price))
#
# # For MatrixOne models, you can use string column names:
# query.select(func.count("id"))
# query.select(func.sum("amount"))
# query.select(func.avg("price"))
#
# This provides better type safety, SQL generation, and integration with SQLAlchemy.


# Remove SimpleModel - use SQLAlchemy models directly


def _model_table_name(model, legacy=False):
    if isinstance(model, str):
        return model
    if legacy and getattr(model, '_table_name', None):
        return model._table_name
    from sqlalchemy import inspect

    inspected = inspect(model, raiseerr=False)
    if inspected is not None and getattr(inspected, 'is_aliased_class', False):
        return compile_from(model)
    table = getattr(model, '__table__', None)
    if table is not None:
        name = sql_identifier(table.name)
        return sql_identifier(table.schema) + '.' + name if table.schema else name
    return getattr(model, '__tablename__', None) or getattr(model, '_table_name', None) or model.__name__.lower()


def _computed_attribute(column):
    return (
        isinstance(column, InstrumentedAttribute)
        and isinstance(column.property, ColumnProperty)
        and not isinstance(column.property.expression, Column)
    )


def _project(column):
    if _computed_attribute(column):
        # Relabeling a column_property would otherwise discard its ORM namespace.
        return column.label(column.key)._annotate({'parententity': column.parent, 'proxy_key': column.key})
    return normalize_expression(column)


def _entity_info(target):
    from sqlalchemy import inspect

    info = inspect(target, raiseerr=False)
    if getattr(info, 'is_mapper', False) or getattr(info, 'is_aliased_class', False):
        return info
    return None


def _subtype_predicate(entity):
    """Constrain a single-table subclass and its descendants to their own rows."""
    inspected = _entity_info(entity)
    if inspected is None:
        return None
    mapper = inspected.mapper
    if not mapper.single or mapper.polymorphic_on is None:
        return None
    prop = mapper.get_property_by_column(mapper.polymorphic_on)
    identities = [m.polymorphic_identity for m in mapper.self_and_descendants if m.polymorphic_identity is not None]
    return getattr(entity, prop.key).in_(identities)


def _projection_entities(statement):
    entities = {}
    for desc in statement.column_descriptions:
        entity = desc.get('entity')
        # A relabeled property can describe its underlying table instead of
        # the alias that owns the expression.
        if isinstance(desc.get('expr'), Label):
            owner, mapped = mapped_label(desc['expr'])
            if mapped is not None:
                entity = owner.entity
        if entity is not None:
            entities[entity] = None
    return list(entities)


def _expression_owners(expression):
    """Find mapped owners exposed by an expression, not by nested SELECTs."""
    if type(expression) is LogicalIn:
        expression = normalize_expression(expression.column)
    if not isinstance(expression, ClauseElement):
        return ()
    from sqlalchemy import select

    return _projection_entities(select(expression))


def _outer_sources(expression):
    """A nested SELECT owns its FROMs. A mapped scalar can still need an outer row."""
    if not isinstance(expression, ClauseElement):
        return ()
    sources = list(expression._from_objects)
    # A column_property can compile to a scalar subquery with no outer FROM.
    # SQLAlchemy records its mapped owner through labels and typed functions.
    for entity in _expression_owners(expression):
        source = selectable_of(entity)
        if source is not None and all(source._deannotate() is not item._deannotate() for item in sources):
            sources.append(source)
    return sources


def _missing_sources(required, visible):
    from sqlalchemy.sql.base import _cloned_difference

    # A JOIN exposes its members, an alias hides the underlying table.
    known = [part._deannotate() for source in visible if source is not None for part in source._from_objects]
    return _cloned_difference([source._deannotate() for source in required], known)


def _projection_scope(entities, source, model=None):
    """Only constrain the root here. Joined subtypes belong in their ON clause."""
    for entity in entities:
        if entity is model:
            continue
        predicate = _subtype_predicate(entity)
        if predicate is not None and selectable_of(entity)._deannotate() is source._deannotate():
            yield predicate


def _project_columns(columns, query):
    projected, keys, entities = [], {}, {}
    for col in columns:
        if isinstance(col, (TableClause, NativeCTE)):
            projected.extend(col.c)
            continue
        inspected = _entity_info(col)
        if inspected is not None:
            target = query._read_entity if col is query.model_class else col
            entity = EntitySlot(target, _entity_info(target) if target is not col else inspected)
            if target is not col:
                entity.name = inspected.name if inspected.is_aliased_class else col.__name__
            entities[len(projected)] = entity
            projected.extend(_project(column) for column in entity.columns.values())
        else:
            if isinstance(col, InstrumentedAttribute) and isinstance(col.property, ColumnProperty):
                keys[len(projected)] = col.key
            projected.append(_project(col))
    return Projection(projected, result_keys=keys, entities=entities)


def create_query(query_type, client, columns, snapshot=None, transaction_wrapper=None):
    """Preserve the declared query source independently of later projections."""
    from sqlalchemy.sql import select

    if not columns:
        raise ValueError('query() requires a table, model or expression')
    first = columns[0]
    if len(columns) == 1 and isinstance(first, str):
        return query_type(first, client, transaction_wrapper=transaction_wrapper, snapshot=snapshot)
    if len(columns) == 1 and isinstance(first, CTE):
        query = query_type(None, client, transaction_wrapper=transaction_wrapper, snapshot=snapshot)
        query._table_name = sql_identifier(first.name)
        query._projection = Projection(['*'])
        query._ctes = [first]
        return query
    model = next((item for item in columns if _entity_info(item) is not None), None)
    query = query_type(model, client, transaction_wrapper=transaction_wrapper, snapshot=snapshot)
    if model is not None and len(columns) == 1:
        return query
    query.select(*columns)
    projection = query._projection.columns
    if model is None:
        expressions = [item for item in projection if not isinstance(item, str)]
        statement = select(*expressions) if expressions else None
        sources = statement.get_final_froms() if statement is not None else []
        entities = _projection_entities(statement) if statement is not None else []
        # A mapped scalar subquery can have no outer FROM of its own.
        if not sources and len(entities) == 1:
            sources = [selectable_of(entities[0])]
        if sources:
            query._source_selectable = query._root_selectable = sources[0]
            query._table_name = getattr(sources[0], 'name', None)
            if len(sources) == 1 and len(entities) == 1:
                query._filter_entity = entities[0]
            # Retain the original source scope even if select() later replaces the output.
            for predicate in _projection_scope(entities, sources[0]):
                query.filter(predicate)
        else:
            for item in projection:
                if isinstance(item, str) and '.' in item:
                    query._table_name = '.'.join(item.split('.')[:-1])
                    break
    return query


def _assignments(args, kwargs):
    from collections.abc import Mapping

    if not args:
        return kwargs
    if len(args) != 1 or not isinstance(args[0], Mapping) or kwargs:
        raise TypeError("Pass one UPDATE mapping or keyword assignments")
    return dict(args[0])


def _result_dialect(client, result=None):
    from sqlalchemy.engine.interfaces import Dialect
    from .sqlalchemy_ext.dialect import MatrixOneDialect

    dialect = getattr(result, '_matrixone_dialect', None)
    if not isinstance(dialect, Dialect):
        dialect = getattr(getattr(result, 'context', None), 'dialect', None)
    if not isinstance(dialect, Dialect):
        dialect = getattr(getattr(client, '_engine', None), 'dialect', None)
    return dialect if isinstance(dialect, Dialect) else MatrixOneDialect()


def _process_rows(result, rows, expressions, dialect):
    """Decode raw cursor values once. SQLAlchemy already decoded typed results."""
    compiled = getattr(getattr(result, 'context', None), 'compiled', None)
    if getattr(result, '_matrixone_typed', False) or getattr(compiled, '_result_columns', ()):
        return rows
    processors = []
    description = getattr(result, '_matrixone_description', None)
    if description is None:
        description = getattr(getattr(result, 'cursor', None), 'description', None)
    for position, expression in enumerate(expressions):
        dtype = getattr(expression, 'type', None)
        code = description[position][1] if description is not None and position < len(description) else None
        processors.append(dtype._cached_result_processor(dialect, code) if dtype is not None else None)
    if any(processor is not None for processor in processors):
        rows = [
            tuple(process(value) if process is not None else value for process, value in zip(processors, row))
            for row in rows
        ]
    return rows


class Query:
    """
    Query builder for ORM operations with SQLAlchemy-style interface.

    This class provides a fluent interface for building SQL queries in a way that
    mimics SQLAlchemy's query builder. It supports both SQLAlchemy models and
    custom MatrixOne models.

    Key Features:

    - Fluent method chaining for building complex queries
    - Support for SELECT, INSERT, UPDATE, DELETE operations
    - SQLAlchemy expression support in filter(), having(), and other methods
    - Automatic SQL generation and parameter binding
    - Snapshot support for point-in-time queries

    Usage::

        # Basic query building
        query = client.query(User)
        results = query.filter(User.age > 25).order_by(User.name).limit(10).all()

        # Complex queries with joins and aggregations
        query = client.query(User, func.count(Order.id).label('order_count'))
        results = (query
            .join(Order, User.id == Order.user_id)
            .group_by(User.id)
            .having(func.count(Order.id) > 5)
            .all())

    Note: This is the legacy query builder. For new code, consider using MatrixOneQuery which
    provides enhanced SQLAlchemy compatibility.
    """

    def __init__(self, model_class, client, snapshot_name: Optional[str] = None):
        self.model_class = model_class
        self.client = client
        self.snapshot_name = snapshot_name
        self._projection = Projection()
        self._where_conditions = []
        self._where_params = []
        self._joins = []
        self._join_names = []
        self._group_by_columns = []
        self._having_conditions = []
        self._having_params = []
        self._order_by_columns = []
        self._limit_count = None
        self._offset_count = None
        self._query_type = "SELECT"
        # For INSERT
        self._insert_values = []
        # For UPDATE
        self._update_values = {}
        predicate = _subtype_predicate(model_class)
        if predicate is not None:
            self.filter(compile_predicate(predicate))

    def _execute(self, sql, params=None):
        return self.client.execute(sql, params)

    def snapshot(self, snapshot_name: str) -> "Query":
        """Set snapshot for this query - SQLAlchemy style chaining"""
        self.snapshot_name = snapshot_name
        return self

    def select(self, *columns) -> "Query":
        """Select specific columns"""
        # Legacy queries assign physical slots directly. Do not turn a
        # foreign column into an apparent user alias during disambiguation.
        fields = []
        for col in columns:
            if _computed_attribute(col) and col.class_ is not self.model_class:
                raise ValueError('JOIN computed properties require an explicit alias')
            fields.append(_project(col))
        if not fields and hasattr(self.model_class, '__table__'):
            fields = list(self.model_class.__table__.columns)
        self._projection = Projection(fields)
        return self

    def filter(self, condition: str, *params) -> "Query":
        """Add WHERE condition"""
        self._where_conditions.append(condition)
        self._where_params.extend(params)
        return self

    def _mapped_columns(self):
        table = getattr(self.model_class, '__table__', None)
        mapper = getattr(self.model_class, '__mapper__', None)
        if table is None or mapper is None:
            return None
        return {
            prop.key: prop.columns[0].name
            for prop in mapper.column_attrs
            if len(prop.columns) == 1 and table.columns.contains_column(prop.columns[0])
        }

    def _bind_value(self, key, value):
        mapper = getattr(self.model_class, '__mapper__', None)
        if mapper is None:
            return value
        column = mapper.column_attrs[key].columns[0]
        processor = column.type._cached_bind_processor(_result_dialect(self.client))
        return processor(value) if processor else value

    def filter_by(self, **kwargs) -> "Query":
        """Add named predicates; reject unknown fields before modifying the query."""
        columns = self._mapped_columns()
        if columns is None and not isinstance(self.model_class, str):
            table = getattr(self.model_class, '__table__', None)
            columns = (
                {col.name: col.name for col in table.columns}
                if table is not None
                else getattr(self.model_class, '_columns', {})
            )

        predicates, values = [], []
        for key, value in kwargs.items():
            if columns is not None and key not in columns:
                raise ValueError(f'Unknown model field: {key}')
            column = key if columns is None else columns[key]
            column = getattr(column, 'name', column)
            if value is None:
                predicates.append(f'{sql_identifier(column)} IS NULL')
            else:
                predicates.append(f'{sql_identifier(column)} = ?')
                values.append(self._bind_value(key, value))
        self._where_conditions.extend(predicates)
        self._where_params.extend(values)
        return self

    def join(self, table: str, condition: str) -> "Query":
        """Add JOIN clause"""
        self._join_names.append(join_name(table))
        self._joins.append(f"JOIN {table} ON {condition}")
        return self

    def group_by(self, *columns) -> "Query":
        """
        Add GROUP BY clause to the query.

        The GROUP BY clause is used to group rows that have the same values in specified columns,
        typically used with aggregate functions like COUNT, SUM, AVG, etc.

        Args::

            *columns: Columns to group by as strings.
                    Can include column names, expressions, or functions.

        Returns::

            Query: Self for method chaining.

        Examples::

            # Basic GROUP BY
            query.group_by("department")
            query.group_by("department", "status")
            query.group_by("YEAR(created_at)")

            # Multiple columns
            query.group_by("department", "status", "category")

            # With expressions
            query.group_by("YEAR(created_at)", "MONTH(created_at)")

        Notes:
            - GROUP BY is typically used with aggregate functions (COUNT, SUM, AVG, etc.)
            - Multiple columns can be grouped together
            - For SQLAlchemy expression support, use MatrixOneQuery instead

        Raises::

            ValueError: If columns are not strings
        """
        if len(columns) == 1 and columns[0] is None:
            self._group_by_columns.clear()
            return self
        self._group_by_columns.extend(str(col) for col in columns)
        return self

    def having(self, condition: str, *params) -> "Query":
        """
        Add HAVING condition to the query.

        The HAVING clause is used to filter groups after GROUP BY operations,
        similar to WHERE clause but applied to aggregated results.

        Args::

            condition (str): The HAVING condition as a string.
                           Can include '?' placeholders for parameter substitution.
            *params: Parameters to replace '?' placeholders in the condition.

        Returns::

            Query: Self for method chaining.

        Examples::

            # Basic HAVING with placeholders
            query.group_by(User.department)
            query.having("COUNT(*) > ?", 5)
            query.having("AVG(age) > ?", 25)

            # HAVING without placeholders
            query.group_by(User.department)
            query.having("COUNT(*) > 5")
            query.having("AVG(age) > 25")

            # Multiple HAVING conditions
            query.group_by(User.department)
            query.having("COUNT(*) > ?", 5)
            query.having("AVG(age) > ?", 25)
            query.having("MAX(age) < ?", 65)

        Notes:
            - HAVING clauses are typically used with GROUP BY operations
            - Use '?' placeholders for safer parameter substitution
            - Multiple HAVING conditions are combined with AND logic
            - For SQLAlchemy expression support, use MatrixOneQuery instead

        Raises::

            ValueError: If condition is not a string
        """
        self._having_conditions.append(condition)
        self._having_params.extend(params)
        return self

    def order_by(self, *columns) -> "Query":
        """
        Add ORDER BY clause to the query.

        The ORDER BY clause is used to sort the result set by one or more columns,
        either in ascending (ASC) or descending (DESC) order.

        Args::

            *columns: Columns to order by as strings.
                    Can include column names with optional ASC/DESC keywords.

        Returns::

            Query: Self for method chaining.

        Examples::

            # Basic ORDER BY
            query.order_by("name")
            query.order_by("created_at DESC")
            query.order_by("department ASC", "name DESC")

            # Multiple columns
            query.order_by("department", "name", "age DESC")

            # With expressions
            query.order_by("COUNT(*) DESC")
            query.order_by("AVG(salary) ASC")

        Notes:
            - ORDER BY sorts the result set in ascending order by default
            - Use "DESC" for descending order, "ASC" for explicit ascending order
            - Multiple columns are ordered from left to right
            - For SQLAlchemy expression support, use MatrixOneQuery instead

        Raises::

            ValueError: If columns are not strings
        """
        if len(columns) == 1 and columns[0] is None:
            self._order_by_columns.clear()
            return self
        self._order_by_columns.extend(str(col) for col in columns)
        return self

    def limit(self, count: int) -> "Query":
        """Add LIMIT clause"""
        self._limit_count = count
        return self

    def offset(self, count: int) -> "Query":
        """Add OFFSET clause"""
        self._offset_count = count
        return self

    def _read_projection(self):
        if self._projection:
            return self._projection
        table = getattr(self.model_class, '__table__', None)
        if self._joins and table is not None:
            return Projection([sql_identifier(table.name) + '.*'])
        return Projection(['*'])

    @statement_compilation
    def _build_select_sql(self, projection=None) -> tuple[str, List[Any]]:
        """Build SELECT SQL query using unified SQL builder"""
        from .sql_builder import MatrixOneSQLBuilder

        builder = MatrixOneSQLBuilder()

        columns = (
            compile_expression(col, self.model_class, projection=True) if hasattr(col, 'compile') else str(col)
            for col in (projection or self._read_projection()).columns
        )
        builder.select(*columns)

        # Build FROM clause with snapshot
        builder.from_table(_model_table_name(self.model_class, legacy=True), self.snapshot_name)

        # Add JOIN clauses
        builder._joins = self._joins.copy()

        # Add WHERE conditions and parameters
        builder._where_conditions = self._where_conditions.copy()
        builder._where_params = self._where_params.copy()

        # Add GROUP BY columns
        if self._group_by_columns:
            builder.group_by(*self._group_by_columns)

        # Add HAVING conditions and parameters
        builder._having_conditions = self._having_conditions.copy()
        builder._having_params = self._having_params.copy()

        # Add ORDER BY columns
        if self._order_by_columns:
            builder.order_by(*self._order_by_columns)

        # Add LIMIT and OFFSET
        if self._limit_count is not None:
            builder.limit(self._limit_count)
        if self._offset_count is not None:
            builder.offset(self._offset_count)

        return builder.build()

    def all(self) -> List:
        """Execute query and return all results using mapped attribute names."""
        projection = self._read_projection()
        sql, params = self._build_select_sql(projection)
        result = self._execute(sql, params)
        if not hasattr(result, 'rows'):
            from .client import ResultSet
            from ._query_compilation import buffer_result

            result = buffer_result(ResultSet, result)
        columns = getattr(result, 'columns', None)
        table = getattr(self.model_class, '__table__', None)
        names = self._projection.columns or ([col.name for col in table.columns] if table is not None else [])
        columns = columns or names
        mapped = self._mapped_columns()
        if mapped is None:
            return [self.model_class(**dict(zip(columns, row))) for row in result.rows]
        dialect = _result_dialect(self.client, result)
        slots = projection.bind(columns, [table])
        attributes = projection.attributes(
            columns,
            self.model_class,
            mapped,
            getattr(result, '_matrixone_sources', None),
            joins=self._join_names,
            slots=slots,
            reserved=dialect.identifier_preparer.reserved_words,
        )
        mapper = self.model_class.__mapper__
        expressions = []
        for slot, key in zip(slots, attributes):
            expression = slot.source_expression(table, self._join_names) if slot.alias else slot.expression
            if key is not None and slot.alias is None and not hasattr(expression, 'type'):
                prop = mapper.column_attrs[key] if isinstance(key, str) else key
                expression = prop.columns[0]
            expressions.append(expression)
        rows = _process_rows(result, result.rows, expressions, dialect)
        return [materialize(mapper, attributes, row) for row in rows]

    def first(self) -> Optional:
        """Execute query and return first result"""
        results = _first_query(self).all()
        return results[0] if results else None

    def one(self):
        """
        Execute query and return exactly one result.

        This method executes the query and expects exactly one row to be returned.
        If no rows are found or multiple rows are found, it raises appropriate exceptions.

        Returns::
            Model instance: The single result row as a model instance.

        Raises::
            NoResultFound: If no results are found.
            MultipleResultsFound: If more than one result is found.

        Examples::

            # Get a user by unique ID
            user = client.query(User).filter(User.id == 1).one()

            # Get a user by unique email
            user = client.query(User).filter(User.email == "admin@example.com").one()

        Notes::
            - Use this method when you expect exactly one result
            - For cases where zero or one result is acceptable, use one_or_none()
            - For cases where multiple results are acceptable, use all() or first()
        """
        results = self.all()
        if len(results) == 0:
            from sqlalchemy.exc import NoResultFound

            raise NoResultFound("No row was found for one()")
        elif len(results) > 1:
            from sqlalchemy.exc import MultipleResultsFound

            raise MultipleResultsFound("Multiple rows were found for one()")
        return results[0]

    def one_or_none(self):
        """
        Execute query and return exactly one result or None.

        This method executes the query and returns exactly one row if found,
        or None if no rows are found. If multiple rows are found, it raises an exception.

        Returns::
            Model instance or None: The single result row as a model instance,
                                   or None if no results are found.

        Raises::
            MultipleResultsFound: If more than one result is found.

        Examples::

            # Get a user by ID, return None if not found
            user = client.query(User).filter(User.id == 999).one_or_none()
            if user:
                print(f"Found user: {user.name}")

            # Get a user by email, return None if not found
            user = client.query(User).filter(User.email == "nonexistent@example.com").one_or_none()
            if user is None:
                print("User not found")

        Notes::
            - Use this method when zero or one result is acceptable
            - For cases where exactly one result is required, use one()
            - For cases where multiple results are acceptable, use all() or first()
        """
        results = self.all()
        if len(results) == 0:
            return None
        elif len(results) > 1:
            from sqlalchemy.exc import MultipleResultsFound

            raise MultipleResultsFound("Multiple rows were found for one_or_none()")
        return results[0]

    def scalar(self):
        """
        Execute query and return the first column of the first result.

        This method executes the query and returns the value of the first column
        from the first row, or None if no results are found. This is useful for
        getting single values like counts, sums, or specific column values.

        Returns::
            Any or None: The value of the first column from the first row,
                        or None if no results are found.

        Examples::

            # Get the count of all users
            count = client.query(User).select(func.count(User.id)).scalar()

            # Get the name of the first user
            name = client.query(User).select(User.name).first().scalar()

            # Get the maximum age
            max_age = client.query(User).select(func.max(User.age)).scalar()

            # Get a specific user's name by ID
            name = client.query(User).select(User.name).filter(User.id == 1).scalar()

        Notes::
            - This method is particularly useful with aggregate functions
            - For custom select queries, returns the first selected column value
            - For model queries, returns the first column value from the model
            - Returns None if no results are found
        """
        if self._projection:
            # Explicit projections can reorder columns or repeat labels. Read
            # by position before model construction loses that distinction.
            query = _first_query(self)
            sql, params = query._build_select_sql()
            result = query._execute(sql, params)
            rows = rows_from_result(result)
            if not rows:
                return None
            table = getattr(self.model_class, '__table__', None)
            expression = self._projection.fields[0].source_expression(table, self._join_names)
            dialect = _result_dialect(self.client, result)
            return _process_rows(result, rows, [expression], dialect)[0][0]

        result = self.first()
        if result is None:
            return None

        # If result is a model instance, return the first column value
        if hasattr(result, '__dict__'):
            # Get the first column value from the model
            if hasattr(self.model_class, "__table__"):
                mapped = self._mapped_columns()
                attributes = {name: key for key, name in mapped.items()} if mapped is not None else None
                for column in self.model_class.__table__.columns:
                    if attributes is None or column.name in attributes:
                        return getattr(result, column.name if attributes is None else attributes[column.name])
                return None
            else:
                # For raw queries, return the first attribute
                attrs = [attr for attr in dir(result) if not attr.startswith('_')]
                if attrs:
                    return getattr(result, attrs[0])
                return None
        else:
            # For raw data, return the first element
            if isinstance(result, (list, tuple)) and len(result) > 0:
                return result[0]
            return result

    def count(self) -> int:
        """Execute query and return count of results"""
        sql, params = self._build_select_sql()
        rows = rows_from_result(self._execute(_count_sql(sql), params))
        return rows[0][0] if rows else 0

    def insert(self, **kwargs) -> "Query":
        """Start INSERT operation"""
        self._query_type = "INSERT"
        self._insert_values.append(kwargs)
        return self

    def bulk_insert(self, values_list: Iterable[Dict[str, Any]]) -> "Query":
        """Queue a shallow copy of each row only after the entire batch is read."""
        rows = [{**row} for row in values_list]
        self._query_type = "INSERT"
        self._insert_values.extend(rows)
        return self

    def _build_insert_sql(self) -> tuple[str, List[Any]]:
        """Build INSERT SQL query using unified SQL builder"""
        if self.snapshot_name:
            raise ValueError('Snapshot queries cannot mutate live data')
        from .sql_builder import build_insert_query

        if not self._insert_values:
            raise ValueError("No values provided for INSERT")

        if hasattr(self.model_class, "__mapper__"):
            from .base_client import compile_mapped_insert

            return compile_mapped_insert(self.model_class, self._insert_values), []
        return build_insert_query(
            table_name=_model_table_name(self.model_class, legacy=True), values=self._insert_values
        )

    def update(self, *args, **kwargs) -> "Query":
        """Use mapped attribute names for SQLAlchemy models, as in filter_by()."""
        kwargs = _assignments(args, kwargs)
        columns = self._mapped_columns()
        if columns is not None:
            for key in kwargs:
                if key not in columns:
                    raise ValueError(f'Unknown model field: {key}')
            from sqlalchemy.sql.elements import ClauseElement

            assignments = {}
            for key, value in kwargs.items():
                value = normalize_expression(value)
                if not isinstance(value, ClauseElement):
                    value = self._bind_value(key, value)
                assignments[sql_identifier(columns[key], force=True)] = value
            kwargs = assignments
        self._query_type = "UPDATE"
        self._update_values.update(kwargs)
        return self

    def _build_update_sql(self) -> tuple[str, List[Any]]:
        """Build UPDATE SQL query using unified SQL builder"""
        if self.snapshot_name:
            raise ValueError('Snapshot queries cannot mutate live data')
        _validate_mutation_clauses(self._joins, self._group_by_columns, self._having_conditions)
        from .sql_builder import build_update_query

        if not self._update_values:
            raise ValueError("No SET clauses provided for UPDATE")

        return build_update_query(
            table_name=_model_table_name(self.model_class, legacy=True),
            set_values=self._update_values,
            where_conditions=self._where_conditions,
            where_params=self._where_params,
            order_by=self._order_by_columns,
            limit=self._limit_count,
            offset=self._offset_count,
        )

    def delete(self) -> Any:
        """Execute DELETE operation"""
        self._query_type = "DELETE"
        sql, params = self._build_delete_sql()
        return self._execute(sql, params)

    def _build_delete_sql(self) -> tuple[str, List[Any]]:
        """Build DELETE SQL query using unified SQL builder"""
        if self.snapshot_name:
            raise ValueError('Snapshot queries cannot mutate live data')
        _validate_mutation_clauses(self._joins, self._group_by_columns, self._having_conditions)
        from .sql_builder import build_delete_query

        return build_delete_query(
            table_name=_model_table_name(self.model_class, legacy=True),
            where_conditions=self._where_conditions,
            where_params=self._where_params,
            order_by=self._order_by_columns,
            limit=self._limit_count,
            offset=self._offset_count,
        )

    def execute(self) -> Any:
        """Execute the query based on its type"""
        if self._query_type == "SELECT":
            return self.all()
        elif self._query_type == "INSERT":
            sql, params = self._build_insert_sql()
            return self._execute(sql, params)
        elif self._query_type == "UPDATE":
            sql, params = self._build_update_sql()
            return self._execute(sql, params)
        elif self._query_type == "DELETE":
            sql, params = self._build_delete_sql()
            return self._execute(sql, params)
        else:
            raise ValueError(f"Unknown query type: {self._query_type}")


# CTE (Common Table Expression) support
class CTE:
    """CTE (Common Table Expression) class for MatrixOne queries"""

    def __init__(self, name: str, query, recursive: bool = False):
        self.name = name
        if isinstance(query, BaseMatrixOneQuery) and query._projection:
            projection = query._projection.for_cte()
            if projection is not query._projection:
                query = copy(query)
                query._projection = projection
        self.query = query
        self.recursive = recursive

    @cached_property
    def _selectable(self):
        """Expose named outputs without compiling SQL or evaluating bind callables."""
        from sqlalchemy import table

        source = table(self.name)
        if not isinstance(self.query, BaseMatrixOneQuery):
            return source
        projection = self.query._projection
        if projection:
            fields = [
                (field.expression, field.result_key or field.alias, field.reference) for field in projection.fields
            ]
        else:
            fields = [(_project(col), key, None) for key, col in self.query._columns.items()]
        for expr, key, reference in fields:
            name = getattr(expr, 'name', None) or key or reference
            if name and (key or name) not in source.c:
                source.append_column(Column(name, getattr(expr, 'type', None), key=key or name))
        return source

    @property
    def c(self):
        """Typed CTE columns. Use c[name] for names shared with CTE attributes."""
        return self._selectable.c

    def __getattr__(self, name):
        if name.startswith('_'):
            raise AttributeError(name)
        try:
            return self.c[name]
        except KeyError:
            raise AttributeError(name) from None

    def _compile(self):
        """Compile the CTE query to SQL"""
        return compile_cte(self)

    @statement_compilation
    def as_sql(self) -> tuple[str, list]:
        """Get the compiled SQL and parameters for this CTE"""
        return self._compile()

    def __str__(self):
        return f"CTE({self.name})"


# Base Query Builder - SQLAlchemy style
class BaseMatrixOneQuery:
    """
    Base MatrixOne Query builder that contains common SQL building logic.

    This base class provides SQLAlchemy-compatible query building with:
    - Full SQLAlchemy expression support in having(), filter(), and other methods
    - Automatic SQL generation and parameter binding
    - Support for both SQLAlchemy expressions and string conditions
    - Method chaining for fluent query building

    Key Features:

    - SQLAlchemy expression support (e.g., func.count(User.id) > 5)
    - String condition support (e.g., "COUNT(*) > ?", 5)
    - Automatic column name resolution and SQL generation
    - Full compatibility with SQLAlchemy 1.4+ and 2.0+

    Note: This is a base class. For most use cases, use MatrixOneQuery instead.
    """

    def __init__(self, model_class, client, transaction_wrapper=None, snapshot=None):
        self.model_class = model_class
        self.client = client
        self.transaction_wrapper = transaction_wrapper
        self._snapshot_name = snapshot
        self._table_alias = None  # Add table alias support
        self._projection = Projection()
        self._joins = []
        self._where_conditions = []
        self._where_params = []
        self._group_by_columns = []
        self._source_selectable = selectable_of(model_class)
        self._root_selectable = self._source_selectable
        self._joined_selectables = []
        self._raw_join_names = []
        self._filter_entity = None
        self._having_conditions = []
        self._having_params = []
        self._order_by_columns = []
        self._limit_count = None
        self._offset_count = None
        self._ctes = []  # List of CTE definitions
        self._query_type = "SELECT"
        # For INSERT
        self._insert_values = []
        # For UPDATE
        self._update_set_columns = []
        self._update_set_values = []

        # Handle None model_class (for column-only queries)
        if model_class is None:
            self._is_sqlalchemy_model = False
            self._table_name = None  # Will be set later by query() method
            self._columns = {}
        else:
            # Detect if this is a SQLAlchemy model
            self._is_sqlalchemy_model = self._detect_sqlalchemy_model()

            # Get table name and columns based on model type
            if isinstance(model_class, str):
                # String table name
                self._table_name = model_class
                self._columns = {}
            elif self._is_sqlalchemy_model:
                from sqlalchemy import inspect

                inspected = inspect(model_class)
                # The selectable owns alias identity and is rendered only when
                # building a statement, inside its binding scope.
                self._filter_entity = model_class
                self._table_name = None if inspected.is_aliased_class else _model_table_name(model_class)
                mapper = inspected.mapper
                self._columns = {prop.key: getattr(model_class, prop.key) for prop in mapper.column_attrs}
                predicate = _subtype_predicate(model_class)
                if predicate is not None:
                    self.filter(predicate)
            else:
                # Fallback to class name for non-SQLAlchemy model objects.
                self._table_name = getattr(model_class, "_table_name", model_class.__name__.lower())
                self._columns = getattr(model_class, "_columns", {})

    def _qualified_table_name(self):
        if self._root_selectable is not None:
            return compile_from(self._root_selectable)
        return self._table_name

    @cached_property
    def _read_entity(self):
        """Let SQLAlchemy own joined inheritance conditions for buffered entity reads."""
        from itertools import count

        from sqlalchemy import select
        from sqlalchemy.orm import with_polymorphic
        from sqlalchemy.sql.selectable import Alias, Join

        inspected = _entity_info(self.model_class)
        mapper = inspected.mapper
        if mapper.polymorphic_on is None:
            return self.model_class
        source = inspected.selectable
        if inspected.is_aliased_class and not (isinstance(source, Alias) and source.element is mapper.local_table):
            return self.model_class
        children = [
            child.class_
            for child in mapper.self_and_descendants
            if not child.concrete and child.local_table is not mapper.local_table
        ]
        if not children:
            return self.model_class
        # Keep inheritance joins private to the entity. Child PKs must not
        # make formerly unambiguous names in outer SQL fragments ambiguous.
        joined = with_polymorphic(mapper.class_, children)
        if isinstance(source, Join):
            # An intermediate subclass already exposes multiple table qualifiers.
            return joined
        # Keep child names out of the caller's namespace even when the
        # caller explicitly joins a child. SELECT and FROM compile separately.
        columns = list(mapper.local_table.c)
        physical = {col.name.lower() for col in selectable_of(joined).c}
        labels = (f"_mo_subtype_{i}" for i in count())
        available = (name for name in labels if name not in physical)
        for key, column in entity_columns(joined, _entity_info(joined)).items():
            if isinstance(key, str) or column.table is mapper.local_table:
                continue
            columns.append(column.label(next(available)))
        derived = select(*columns).select_from(selectable_of(joined)).subquery(source.name)
        return with_polymorphic(mapper.class_, children, selectable=derived)

    @cached_property
    def _read_columns(self):
        return entity_columns(self.model_class, _entity_info(self._read_entity), self._columns)

    def _select_scope(self):
        """Only SELECT can infer a missing FROM from a later clause."""
        if self._root_selectable is not None or self._table_name is not None:
            return self

        # Derive a read scope for this build alone. Clearing ORDER BY or
        # replacing a projection must not retain its table or create a DML target.
        expressions = list(
            chain(
                self._projection.columns,
                self._where_conditions,
                self._group_by_columns,
                self._having_conditions,
                self._order_by_columns,
                (onclause for _, onclause, _ in self._joins),
            )
        )
        required = [source for expression in expressions for source in _outer_sources(expression)]
        if not required:
            return self
        roots = _missing_sources(required, self._joined_selectables)
        if not roots:
            return self
        root = roots.pop()
        if roots and _missing_sources(roots, [root]):
            raise ValueError('Ambiguous query sources. Provide an explicit JOIN')
        query = copy(self)
        query._source_selectable = query._root_selectable = root
        if self._table_alias:
            query.alias(self._table_alias)
        if self.model_class is None:
            owners = set()
            for expression in expressions:
                for entity in _expression_owners(expression):
                    source = selectable_of(entity)
                    if source is not None and source._deannotate() is root._deannotate():
                        owners.add(entity)
            if len(owners) == 1:
                predicate = _subtype_predicate(next(iter(owners)))
                if predicate is not None:
                    query._where_conditions.append(predicate)
        return query

    def _select_from(self):
        if self._root_selectable is None and self._table_name is None and not self._joins and not self._table_alias:
            if self._projection and not any(field.star for field in self._projection.fields):
                return None
        # Scalar projections and mutations keep their original physical source.
        if not self._is_sqlalchemy_model or self._read_entity is self.model_class:
            return self._table_target()
        if self._projection and not any(
            field.entity and field.entity.target is self._read_entity for field in self._projection.fields
        ):
            return self._table_target()
        source = selectable_of(self._read_entity)
        return compile_from(source.alias(self._table_alias) if self._table_alias else source)

    def _table_target(self):
        table = self._qualified_table_name()
        if not table:
            raise ValueError("Table name is required. Provide a model class or set table name manually.")
        if self._root_selectable is not None:
            return table
        return f"{table} AS {sql_identifier(self._table_alias)}" if self._table_alias else table

    def _clauses(self, attribute, *, predicate=False):
        # Retain expressions until the final alias, JOIN and correlation scope is known.
        def render(value):
            if hasattr(value, 'compile'):
                return self._compile(value, predicate=predicate)
            return value() if callable(value) else value

        return [render(value) for value in getattr(self, attribute)]

    def _check_sources(self, sources, *, projection=False, join_limit=None, root=None):
        if not sources or (len(sources) == 1 and sources[0] is self._source_selectable):
            return
        joins = self._joined_selectables[:join_limit]
        # Opaque raw JOINs admit no inferred source. Simple raw table names
        # and aliases remain available through their parsed (schema, name).
        raw = [name for name in self._raw_join_names[: joins.count(None)] if name is not None]
        admitted = [self._source_selectable, root if root is not None else self._root_selectable, *joins]
        if projection and self._is_sqlalchemy_model and self._read_entity is not self.model_class:
            admitted.append(selectable_of(self._read_entity))
        for source in _missing_sources(sources, admitted):
            schema, name = getattr(source, 'schema', None), getattr(source, 'name', None)
            if sum(n == name and (schema is None or db == schema) for db, n in raw) == 1:
                continue
            if self._query_type in ('UPDATE', 'DELETE'):
                raise ValueError(
                    'UPDATE/DELETE requires a single target. Use an explicit JOIN for a multi-table SELECT'
                )
            raise ValueError('Expression references an unavailable query source. Provide an explicit JOIN')

    def _projection_uses_only_target(self, field):
        """Resolve textual projection qualifiers against a single DML target."""
        if not field.qualifier:
            return True
        source = self._physical_source()
        if source is None:
            try:
                parts = identifier_parts(self._table_name, qualified=True)
            except (ValueError, TypeError):
                return False
            table_name = parts[-1]
            schema_name = parts[0] if len(parts) == 2 else None
        else:
            table_name, schema_name = source.name, source.schema
        tables = {str(table_name).casefold()}
        schemas = {str(schema_name).casefold()} if schema_name else set()
        if self._table_alias:
            tables.add(self._table_alias.casefold())
        if len(field.qualifier) == 1:
            return field.qualifier[0].casefold() in tables
        return field.qualifier[-1].casefold() in tables and field.qualifier[-2].casefold() in schemas

    def _entity_matches_write_target(self, entity):
        if self._is_sqlalchemy_model:
            return entity is self._read_entity
        if not isinstance(self.model_class, str):
            return False
        inspected = _entity_info(entity)
        if inspected is None or inspected.mapper.inherits is not None:
            return False
        try:
            parts = identifier_parts(self._table_name, qualified=True)
        except (TypeError, ValueError):
            return False
        target = parts[-1], parts[0] if len(parts) == 2 else None
        source = inspected.mapper.local_table
        return (source.name, source.schema) == target

    def _compile(self, expression, params=(), *, projection=False, predicate=False, join_limit=None, dialect=None):
        from sqlalchemy import table
        from sqlalchemy.sql import visitors
        from sqlalchemy.sql.selectable import FromClause, ScalarSelect, Select

        if not (predicate and hasattr(expression, 'compile_for_query')):
            expression = normalize_expression(expression)
        contextual_root = self._root_selectable
        if isinstance(self.model_class, str):
            nodes = list(visitors.iterate(expression)) if isinstance(expression, ClauseElement) else []
            try:
                parts = identifier_parts(self._table_name, qualified=True)
            except ValueError:
                if any(isinstance(node, ScalarSelect) for node in nodes):
                    raise ValueError('Correlated expressions require an unambiguous table or mapped source')
            else:
                candidates = {}
                for node in nodes:
                    candidate = node if isinstance(node, FromClause) else getattr(node, 'table', None)
                    if candidate is not None and getattr(candidate, 'name', None) == parts[-1]:
                        if getattr(candidate, 'schema', None) == (parts[0] if len(parts) == 2 else None):
                            if not isinstance(candidate, TableClause):
                                raise ValueError('String table names cannot be replaced by derived or aliased sources')
                            candidates[id(candidate._deannotate())] = candidate._deannotate()
                if len(candidates) > 1:
                    raise ValueError('Ambiguous SQLAlchemy source for string table')
                if candidates:
                    selected = next(iter(candidates.values()))
                    if self._source_selectable is not None and selected is not self._source_selectable:
                        raise ValueError('Ambiguous SQLAlchemy source for string table')
                    if self._source_selectable is None:
                        self._source_selectable = selected
                        self._root_selectable = selected.alias(self._table_alias) if self._table_alias else selected
                    contextual_root = self._root_selectable
                elif self._root_selectable is None:
                    contextual_root = table(parts[-1], schema=parts[0] if len(parts) == 2 else None)
                    if self._table_alias:
                        contextual_root = contextual_root.alias(self._table_alias)
        if contextual_root is None and self._table_name:
            cte = next(
                (
                    item
                    for item in self._ctes
                    if sql_identifier(item.name) == self._table_name and getattr(item, '_selectable', None) is not None
                ),
                None,
            )
            if cte is not None:
                contextual_root = cte._selectable
            else:
                parts = identifier_parts(self._table_name, qualified=True)
                contextual_root = table(parts[-1], schema=parts[0] if len(parts) == 2 else None)
        if isinstance(expression, ClauseElement) and contextual_root is not None:
            self._check_sources(
                _outer_sources(expression), projection=projection, join_limit=join_limit, root=contextual_root
            )
        if projection and self._table_alias and self._is_sqlalchemy_model and self._read_entity is not self.model_class:
            source = selectable_of(self._read_entity)
            expression = adapt_expression(expression, source, source.alias(self._table_alias))
        visible = ([] if contextual_root is None else [contextual_root]) + [
            source for source in self._joined_selectables[:join_limit] if source is not None
        ]
        if any(source is None for source in self._joined_selectables[:join_limit]):
            known = {
                id(source._deannotate())
                for source in visible + ([] if self._source_selectable is None else [self._source_selectable])
            }
            if isinstance(expression, ClauseElement):
                for node in visitors.iterate(expression):
                    if not isinstance(node, Select) or not node.get_final_froms():
                        continue
                    explicit = node._correlate
                    excluded = node._correlate_except
                    if node._auto_correlate:
                        unsafe = True
                    elif excluded is not None:
                        excluded_ids = {id(source._deannotate()) for source in excluded}
                        unsafe = any(
                            id(source._deannotate()) not in known | excluded_ids for source in node.get_final_froms()
                        )
                    else:
                        unsafe = any(id(source._deannotate()) not in known for source in explicit)
                    if unsafe:
                        raise ValueError('Correlated subqueries with raw JOIN sources require SQLAlchemy selectables')
        context = dict(
            outer_froms=visible,
            source=self._source_selectable,
            target=self._root_selectable,
            compiler_dialect=dialect,
        )
        if predicate:
            if type(expression) is LogicalIn:
                if params:
                    raise ValueError('SQLAlchemy expressions carry their own parameters')

                def source():
                    return self._table_target() if self._root_selectable is not None else None

                return expression.compile(
                    model=self.model_class,
                    alias=self._table_alias,
                    table=self._table_name,
                    _table_supplier=source,
                    _compiler=lambda expr: self._compile(expr, join_limit=join_limit),
                )
            return compile_predicate(expression, params, self.model_class, self._table_alias, **context)
        return compile_expression(expression, self.model_class, self._table_alias, projection, **context)

    def _validate_discarded_projection(self):
        # Normal SELECTs validate fields during compilation. When only the
        # inferred FROM survives, check its inputs without evaluating binds.
        if self.model_class is not None or self._source_selectable is None:
            return
        from sqlalchemy.sql import visitors
        from sqlalchemy.sql.elements import ColumnClause

        for column in self._projection.columns:
            if not isinstance(column, ClauseElement):
                continue
            for node in visitors.iterate(column):
                if isinstance(node, (ColumnClause, Label)):
                    validate_alias_field(node)

    def _check_mutation_source(self):
        _validate_mutation_clauses(self._joins, self._group_by_columns, self._having_conditions, self._ctes)
        self._validate_discarded_projection()
        source = self._physical_source()
        if source is not None and not isinstance(source, TableClause):
            raise ValueError('Derived query sources cannot mutate a physical table')
        if self._projection:
            self._check_write_projection()

    def _check_write_projection(self):
        """A replacement projection never retargets an UPDATE or DELETE."""
        from sqlalchemy import select

        error = 'UPDATE/DELETE requires a single target matching the original source'
        expressions = []
        for _, field in self._projection.result_slots(self._projection.fields):
            if field.entity:
                if not self._entity_matches_write_target(field.entity.target):
                    # Preserve the source diagnostic when a replacement also
                    # references an entity that was never joined.
                    self._check_sources([selectable_of(field.entity.target)], projection=True)
                    raise ValueError(error)
                continue
            if field.star or field.reference:
                if not self._projection_uses_only_target(field):
                    raise ValueError(error)
            elif isinstance(field.expression, str) and not field.reference:
                raise ValueError(error)
            expression = field.entity.target if field.entity else field.expression
            if expression is not None and not isinstance(expression, str):
                expressions.append(expression)
        if not expressions:
            return

        statement = select(*expressions)
        sources = list(statement.get_final_froms())
        # Mapped scalar subqueries have an owner even without an outer FROM.
        sources.extend(selectable_of(entity) for entity in _projection_entities(statement))
        if self._source_selectable is not None:
            self._check_sources(sources)
        elif sources and isinstance(self.model_class, str):
            parts = identifier_parts(self._table_name, qualified=True)
            target = parts if len(parts) == 2 else (None, parts[0])
            if any(not isinstance(t, TableClause) or (t.schema, t.name) != target for t in sources):
                raise ValueError(error)
        allowed_entities = (self._filter_entity,)
        if self._is_sqlalchemy_model:
            allowed_entities += (self._read_entity,)
        owners = {owner for expression in expressions for owner in _expression_owners(expression)}
        if any(owner not in allowed_entities and not self._entity_matches_write_target(owner) for owner in owners):
            raise ValueError(error)

    def _physical_source(self):
        from sqlalchemy.sql.selectable import AliasedReturnsRows

        source = self._source_selectable
        while isinstance(source, AliasedReturnsRows):
            source = source.element
        return source

    def _buffered_session(self):
        # Live entities with cursor-dependent projections are materialized
        # after raw execution. Historical snapshots must stay detached.
        if self._snapshot_name or not self._projection.has_entities:
            return None
        return getattr(self.transaction_wrapper, 'sync_session', self.transaction_wrapper)

    def _buffered_options(self):
        if self._buffered_session() is not None:
            return {'execution_options': {'_matrixone_load_entities': True}}
        return {}

    def _needs_flush(self, target):
        from sqlalchemy.ext.asyncio import AsyncSession
        from sqlalchemy.orm import Session

        # Textual reads lack ORM autoflush on SQLAlchemy 1.4 and 2.0.
        # Bulk writes must flush even in no_autoflush before expiring state.
        session = self.transaction_wrapper
        if isinstance(session, AsyncSession):
            session = session.sync_session
        if not isinstance(session, Session):
            return False
        # Match SQLAlchemy's autoflush guard for reads inside flush callbacks.
        return target is not None or (session.autoflush and not session._flushing)

    def _execute(self, sql, params=None, *, target=None):
        session = self.transaction_wrapper
        if session is None:
            return self.client.execute(sql, params)
        if not self._needs_flush(target):
            return session.execute(sql, params, **self._buffered_options())
        session.flush()
        result = session.execute(sql, params, **self._buffered_options())
        if target is not None:
            self._invalidate_target(target)
        return result

    def _mutation_target(self):
        """Resolve the physical write target independently of the query's mapper."""
        if self.transaction_wrapper is None or self._query_type not in ('UPDATE', 'DELETE'):
            return None
        database = getattr(self, 'database', None)
        source = self._physical_source()
        if source is not None:
            return database or source.schema, source.name
        # A string target can refer to the same table as any loaded model.
        try:
            parts = identifier_parts(self._table_name.strip(), qualified=True, preserve_quoting=True)
        except ValueError:
            return ()  # Opaque SQL source, e.g. a quoted table followed by AS.
        if any(not getattr(part, 'quote', False) and not part.replace('$', '_').isidentifier() for part in parts):
            return ()
        return (database, parts[0]) if len(parts) == 1 else parts

    def _invalidate_target(self, target):
        from sqlalchemy import inspect

        session = self.transaction_wrapper
        if not target:
            # Raw SQL table expressions have no reliable mapper boundary.
            # Pending edits were flushed before execution.
            session.expire_all()
            return
        schema, name = target

        def matches(table):
            # USE can change the default schema. Only exclude a same-named
            # table when both sides specify different databases.
            return table.name.casefold() == name.casefold() and (
                not schema or not table.schema or table.schema.casefold() == schema.casefold()
            )

        # Multiple registries can map a table, even with different Table objects.
        # Predicates, ORDER BY and LIMIT cannot be evaluated reliably in Python.
        for obj in session.identity_map.values():
            state = inspect(obj)
            if state.persistent and any(matches(table) for table in state.mapper.tables):
                session.expire(obj)

    def _execute_current(self, sql, params):
        return self._execute(sql, params, target=self._mutation_target())

    def _build_current_sql(self):
        builders = {
            'SELECT': '_build_sql',
            'INSERT': '_build_insert_sql',
            'UPDATE': '_build_update_sql',
            'DELETE': '_build_delete_sql',
        }
        if self._query_type not in builders:
            raise ValueError('Unknown query type: ' + self._query_type)
        if self._snapshot_name and self._query_type != 'SELECT':
            raise ValueError('Snapshot queries are read-only')
        return getattr(self, builders[self._query_type])()

    def _detect_sqlalchemy_model(self) -> bool:
        """Detect if the model class is a SQLAlchemy model"""
        return hasattr(self.model_class, "__mapper__") and hasattr(self.model_class, "__table__")

    def select(self, *columns) -> "BaseMatrixOneQuery":
        """Add SELECT columns - SQLAlchemy style"""
        self._validate_discarded_projection()
        self._projection = _project_columns(columns, self)
        return self

    def cte(self, name: str, recursive: bool = False) -> CTE:
        """Create a CTE (Common Table Expression) from this query - SQLAlchemy style

        Args::

            name: Name of the CTE
            recursive: Whether this is a recursive CTE

        Returns::

            CTE object that can be used in other queries

        Examples::

            # Create a CTE from a query
            user_stats = client.query(User).filter(User.active == True).cte("user_stats")

            # Use the CTE in another query
            result = client.query(user_stats).all()

            # Recursive CTE example
            hierarchy = client.query(Employee).filter(Employee.manager_id == None).cte("hierarchy", recursive=True)
        """
        return CTE(name, self, recursive)

    def with_cte(self, *ctes) -> "BaseMatrixOneQuery":
        """Add CTEs to this query - SQLAlchemy style

        Args::

            *ctes: CTE objects to add to the query

        Returns::

            Self for method chaining

        Examples::

            # Add a single CTE
            user_stats = client.query(User).filter(User.active == True).cte("user_stats")
            result = client.query(Article).with_cte(user_stats).join(user_stats, Article.user_id == user_stats.id).all()

            # Add multiple CTEs
            result = client.query(Article).with_cte(user_stats, category_stats).all()
        """
        for cte in ctes:
            if isinstance(cte, CTE):
                self._ctes.append(cte)
            else:
                raise ValueError("All arguments must be CTE objects")
        return self

    def join(self, target, onclause=None, isouter=False, full=False):
        kind = 'FULL OUTER JOIN' if full else 'LEFT OUTER JOIN' if isouter else 'INNER JOIN'
        return self._join(target, onclause, kind)

    def _join(self, target, onclause, kind):
        if onclause is not None and not hasattr(onclause, 'compile_for_query'):
            onclause = normalize_expression(onclause)
        right = target._selectable if isinstance(target, CTE) else selectable_of(target)
        index = len(self._joined_selectables)

        if onclause is None:
            # Reject invalid admission before changing the query.
            self._select_scope()._infer_join(target, right, index)
        self._joins.append((target, onclause, kind))
        self._joined_selectables.append(right)
        if right is None:
            self._raw_join_names.append(join_name(target))
        if self._is_sqlalchemy_model:
            # A mapped query follows its last JOIN. Column-only projections
            # retain their inferred namespace and restricted alias fields.
            self._filter_entity = target if _entity_info(target) is not None else self.model_class
        return self

    def _infer_join(self, target, right, index):
        from sqlalchemy import inspect
        from sqlalchemy.sql.util import join_condition
        from sqlalchemy.exc import NoForeignKeysError, AmbiguousForeignKeysError

        root = self._root_selectable
        root_info = inspect(self.model_class, raiseerr=False)
        target_info = inspect(target, raiseerr=False)
        if (
            root_info is not None
            and target_info is not None
            and getattr(root_info, 'mapper', None) is getattr(target_info, 'mapper', None)
            and getattr(root_info, 'mapper', None) is not None
        ):
            raise ValueError('Self JOIN inference requires an explicit ON clause')
        if root is None or right is None:
            raise ValueError('JOIN requires an explicit ON clause without mapped foreign keys')
        sources = [root] + [source for source in self._joined_selectables[:index] if source is not None]
        if any(right is source for source in sources):
            raise ValueError('Self JOIN inference requires distinct selectables and an explicit ON clause')
        candidates = []
        for left in sources:
            try:
                candidates.append(join_condition(left, right))
            except NoForeignKeysError:
                continue
            except AmbiguousForeignKeysError as error:
                raise ValueError('JOIN has ambiguous foreign keys; provide ON explicitly') from error
        if len(candidates) != 1:
            raise ValueError('JOIN requires one unambiguous foreign key relationship; provide ON explicitly')
        return candidates[0]

    def _render_join(self, index, target, onclause, kind):
        right = self._joined_selectables[index]
        if isinstance(target, CTE):
            source = sql_identifier(target.name)
        elif right is not None:
            source = compile_from(right)
        else:
            name = getattr(target, '_table_name', str(target))
            source = name if isinstance(target, str) else sql_identifier(name, qualified=True)
        clause = f'{kind} {source}'
        condition = self._infer_join(target, right, index) if onclause is None else onclause
        predicates = [self._compile(condition, predicate=True, join_limit=index + 1)]
        subtype = _subtype_predicate(target)
        if subtype is not None:
            predicates.append(self._compile(subtype, predicate=True, join_limit=index + 1))
        return clause + ' ON ' + conjoin_conditions(predicates)

    def innerjoin(self, target, onclause=None) -> "BaseMatrixOneQuery":
        """Add INNER JOIN clause - SQLAlchemy style (alias for join with isouter=False)"""
        return self.join(target, onclause, isouter=False)

    def leftjoin(self, target, onclause=None) -> "BaseMatrixOneQuery":
        """Add LEFT JOIN clause - SQLAlchemy style (alias for join with isouter=True)"""
        return self.join(target, onclause, isouter=True)

    def rightjoin(self, target, onclause=None):
        """Retain unmatched right rows using the server's native RIGHT JOIN."""
        return self._join(target, onclause, 'RIGHT JOIN')

    def fullouterjoin(self, target, onclause=None) -> "BaseMatrixOneQuery":
        """Add FULL OUTER JOIN clause - SQLAlchemy style (alias for join with full=True)"""
        return self.join(target, onclause, full=True)

    def outerjoin(self, target, onclause=None) -> "BaseMatrixOneQuery":
        """Add LEFT OUTER JOIN clause - SQLAlchemy style (alias for leftjoin)"""
        return self.leftjoin(target, onclause)

    def group_by(self, *columns):
        if len(columns) == 1 and columns[0] is None:
            self._group_by_columns.clear()
            return self
        for column in columns:
            column = normalize_expression(column)
            self._group_by_columns.append(column if hasattr(column, 'compile') else str(column))
        return self

    def having(self, condition, *params):
        """Append one validated predicate without consuming another clause's values."""
        if not hasattr(condition, 'compile_for_query'):
            condition = normalize_expression(condition)
        if hasattr(condition, 'compile'):
            if params:
                raise ValueError('SQLAlchemy expressions carry their own parameters')
            self._having_conditions.append(condition)
        else:
            self._having_conditions.append(compile_predicate(condition, params))
        return self

    def snapshot(self, snapshot_name: str) -> "BaseMatrixOneQuery":
        """Add snapshot support - SQLAlchemy style chaining"""
        self._snapshot_name = snapshot_name
        return self

    def alias(self, alias_name: str) -> "BaseMatrixOneQuery":
        """Set table alias for this query - SQLAlchemy style chaining"""
        self._table_alias = alias_name
        if self._source_selectable is not None:
            self._root_selectable = self._source_selectable.alias(alias_name)
        return self

    def subquery(self, alias_name: str = None) -> str:
        """Convert this query to a subquery with optional alias"""
        sql, params = self._build_sql()
        sql = substitute_parameters(sql, params)
        if alias_name:
            return f"({sql}) AS {sql_identifier(alias_name)}"
        else:
            return f"({sql})"

    def filter(self, condition, *params):
        """Conjoin typed predicates, or bind positional values to one SQL fragment."""
        if not hasattr(condition, 'compile_for_query'):
            condition = normalize_expression(condition)
        if hasattr(condition, 'compile'):
            conditions = [condition]
            for other in params:
                if not hasattr(other, 'compile_for_query'):
                    other = normalize_expression(other)
                if not hasattr(other, 'compile'):
                    raise ValueError('SQLAlchemy expressions carry their own parameters')
                conditions.append(other)
            # Validate the whole call before publishing any additional clause.
            # Rendering stays deferred until aliases and joins are known.
            self._where_conditions.extend(conditions)
        else:
            self._where_conditions.append(compile_predicate(condition, params))
        return self

    def filter_by(self, **kwargs):
        """Filter model queries by the latest JOIN target, or the root for an unmapped JOIN."""
        entity = self._filter_entity
        if entity is not None:
            info = _entity_info(entity)
            mapper = info.mapper
            predicates = []
            for key, value in kwargs.items():
                if key not in mapper.column_attrs and key not in mapper.synonyms:
                    raise ValueError(f'Unknown model field: {key}')
                field = getattr(entity, key)
                if info.is_aliased_class:
                    validate_alias_field(field.expression)
                predicates.append(field == value)
            return self.filter(*predicates) if predicates else self

        renders = []
        for key, value in kwargs.items():
            if not isinstance(self.model_class, str) and key not in self._columns:
                raise ValueError(f'Unknown model field: {key}')
            suffix = ' IS NULL' if value is None else ' = ' + sql_literal(value)

            def render(name=key, suffix=suffix):
                column = sql_identifier(name)
                if self._table_alias:
                    column = sql_identifier(self._table_alias) + '.' + column
                elif self._joins and not isinstance(self.model_class, str):
                    column = sql_identifier(self._table_name, qualified=True) + '.' + column
                return column + suffix

            renders.append(render)
        self._where_conditions.extend(renders)
        return self

    def where(self, condition: str, *params) -> "BaseMatrixOneQuery":
        """Add WHERE condition - alias for filter method"""
        return self.filter(condition, *params)

    def logical_in(self, column, values):
        return self.filter(LogicalIn(column, values))

    def order_by(self, *columns):
        if len(columns) == 1 and columns[0] is None:
            self._order_by_columns.clear()
            return self
        for column in columns:
            column = normalize_expression(column)
            self._order_by_columns.append(column if hasattr(column, 'compile') else str(column))
        return self

    def limit(self, count: int) -> "BaseMatrixOneQuery":
        """Add LIMIT clause - SQLAlchemy style"""
        self._limit_count = count
        return self

    def offset(self, count: int) -> "BaseMatrixOneQuery":
        """Add OFFSET clause - SQLAlchemy style"""
        self._offset_count = count
        return self

    def _where_sql(self):
        clauses = self._clauses('_where_conditions', predicate=True)
        if self._projection and self._is_sqlalchemy_model and self.model_class.__mapper__.polymorphic_on is not None:
            from sqlalchemy import select

            statement = select(*(col for col in self._projection.columns if not isinstance(col, str)))
            for predicate in _projection_scope(
                _projection_entities(statement), self._source_selectable, self.model_class
            ):
                clauses.append(self._compile(predicate, predicate=True))
        return clauses

    @statement_compilation
    def _build_sql(self) -> tuple[str, List[Any]]:
        """Build SQL in the final read scope without changing the original query."""
        return self._select_scope()._render_select()

    def _render_select(self):
        from .sql_builder import MatrixOneSQLBuilder

        builder = MatrixOneSQLBuilder()
        definitions = collect_native_ctes((self._root_selectable, *self._joined_selectables))
        for cte in self._ctes:
            cte_sql, cte_params = cte.as_sql()
            builder.with_cte(cte.name, cte_sql, *cte_params, recursive=cte.recursive)

        if self._projection:
            builder._select_columns = [
                (self._compile(col, projection=True) if hasattr(col, 'compile') else str(col))
                for col in self._projection.columns
            ]
        elif self._is_sqlalchemy_model:
            builder._select_columns = [
                self._compile(_project(column), projection=True) for column in self._read_columns.values()
            ]
        else:
            builder.select_all()

        # Build FROM clause with optional table alias and snapshot
        builder._from_table = self._select_from()

        builder._from_snapshot = None

        # Add JOIN clauses
        builder._joins = [self._render_join(i, *join) for i, join in enumerate(self._joins)]

        # Add WHERE conditions and parameters
        builder._where_conditions = self._where_sql()
        builder._where_params = self._where_params.copy()

        # Add GROUP BY columns
        if self._group_by_columns:
            builder.group_by(*self._clauses('_group_by_columns'))

        # Add HAVING conditions and parameters
        builder._having_conditions = self._clauses('_having_conditions', predicate=True)
        builder._having_params = self._having_params.copy()

        # Add ORDER BY columns
        if self._order_by_columns:
            builder.order_by(*self._clauses('_order_by_columns'))

        # Add LIMIT and OFFSET
        if self._limit_count is not None:
            builder.limit(self._limit_count)
        if self._offset_count is not None:
            builder.offset(self._offset_count)

        # Fragments such as scalar subqueries can contribute more definitions.
        native_with = compile_expression(definitions).rstrip() if definitions.sources else ''
        sql, params = builder._build_select(native_with)
        if self._snapshot_name:
            from ._snapshot_sql import rewrite_snapshot

            sql = rewrite_snapshot(sql, self._snapshot_name)

        return sql, params

    def update(self, *args, **kwargs) -> "BaseMatrixOneQuery":
        """
        Start UPDATE operation - SQLAlchemy style

        This method allows you to update records in the database using a fluent interface
        similar to SQLAlchemy's update() method. It supports both SQLAlchemy expressions
        and simple key-value pairs for setting column values.

        Args::

            *args: One mapping of assignments, mutually exclusive with keyword assignments.
            **kwargs: Column names and their new values to set

        Returns::

            Self for method chaining

        Examples::

            # Update with simple key-value pairs
            query = client.query(User)
            query.update(name="New Name", email="new@example.com").filter(User.id == 1).execute()

            # Update with SQLAlchemy expressions
            from sqlalchemy import func
            query = client.query(User)
            query.update(
                last_login=func.now(),
                login_count=User.login_count + 1
            ).filter(User.id == 1).execute()

            # Update multiple records with conditions
            query = client.query(User)
            query.update(status="inactive").filter(User.last_login < "2023-01-01").execute()

            # Update with complex conditions
            query = client.query(User)
            query.update(
                status="premium",
                premium_until=func.date_add(func.now(), func.interval(1, "YEAR"))
            ).filter(
                User.subscription_type == "paid",
                User.payment_status == "active"
            ).execute()
        """
        kwargs = _assignments(args, kwargs)
        if self._is_sqlalchemy_model:
            if any(_computed_attribute(self._columns.get(key)) for key in kwargs):
                raise ValueError('Computed properties cannot be updated')
            unknown = set(kwargs) - self._columns.keys()
            if unknown:
                raise ValueError('Unknown mapped UPDATE attributes: ' + ', '.join(sorted(unknown)))
        # A later bind processor can reject a value. Publish this call's
        # assignments only after the entire call has been validated.
        set_columns = []
        set_values = []
        for key, value in kwargs.items():
            value = normalize_expression(value)
            if hasattr(value, "compile"):  # SQLAlchemy expression
                physical_name = self._columns[key].name if self._is_sqlalchemy_model else key
                set_columns.append(
                    lambda key=physical_name, value=value: f"{sql_identifier(key)} = "
                    + self._compile(value, dialect=_result_dialect(self.client)),
                )
            elif self._is_sqlalchemy_model:
                from sqlalchemy import bindparam

                column = self._columns[key]
                set_columns.append(
                    sql_identifier(column.name)
                    + ' = '
                    + compile_expression(
                        bindparam(None, value, type_=column.type), compiler_dialect=_result_dialect(self.client)
                    )
                )
            else:  # Simple value
                set_columns.append(f"{sql_identifier(key)} = ?")
                set_values.append(value)

        self._update_set_columns.extend(set_columns)
        self._update_set_values.extend(set_values)
        self._query_type = "UPDATE"
        return self

    @statement_compilation
    def _build_update_sql(self) -> tuple[str, List[Any]]:
        """
        Build UPDATE SQL query directly to handle SQLAlchemy expressions

        Returns::

            Tuple of (SQL string, parameters list)

        Raises::

            ValueError: If no SET clauses are provided for UPDATE
        """
        if self._snapshot_name:
            raise ValueError('Snapshot queries are read-only')
        self._check_mutation_source()
        if not self._update_set_columns:
            raise ValueError("No SET clauses provided for UPDATE")

        from .sql_builder import MatrixOneSQLBuilder

        # Assignment SQL and bound values are already recorded at construction;
        # marker-looking text inside a compiled literal is never a placeholder.
        builder = MatrixOneSQLBuilder().update(self._table_target())
        builder._update_set_columns = self._clauses('_update_set_columns')
        builder._update_set_values = self._update_set_values.copy()
        builder._where_conditions = self._where_sql()
        builder._where_params = self._where_params.copy()
        builder.order_by(*self._clauses('_order_by_columns'))
        if self._limit_count is not None:
            builder.limit(self._limit_count)
        if self._offset_count is not None:
            builder.offset(self._offset_count)
        return builder.build()

    def delete(self) -> Any:
        """Execute DELETE operation"""
        self._query_type = "DELETE"
        return self.execute()

    @statement_compilation
    def _build_delete_sql(self) -> tuple[str, List[Any]]:
        """Build DELETE SQL query using unified SQL builder"""
        if self._snapshot_name:
            raise ValueError('Snapshot queries are read-only')
        self._check_mutation_source()
        from .sql_builder import build_delete_query

        return build_delete_query(
            table_name=self._table_target(),
            where_conditions=self._where_sql(),
            where_params=self._where_params,
            order_by=self._clauses('_order_by_columns'),
            limit=self._limit_count,
            offset=self._offset_count,
        )

    # MatrixOne Snapshot Query Builder - SQLAlchemy style
    def _scalar_from_result(self, result):
        rows = self._materialize(result)
        if not rows:
            return None
        if self._projection or isinstance(self.model_class, str):
            return rows[0][0]
        return getattr(rows[0], next(iter(self._columns)))

    def _session_statement(self, sql, params):
        # Historical rows must never populate the live session identity map.
        if self.transaction_wrapper is None or not self._is_sqlalchemy_model:
            return None
        if self._snapshot_name or (self._projection and not self._projection.has_entities):
            return None

        from sqlalchemy import select
        from sqlalchemy.orm import undefer
        from ._session_execution import session_literal, deferred_literal_options

        # Match the builder's SELECT list positionally, including renamed
        # attributes. SQLAlchemy owns loading, type conversion and identity.
        if self._projection.has_entities:
            projected = self._projection.session_columns()
            if projected is None:
                return None
            targets, columns = projected
        else:
            targets, columns = [self._read_entity], self._read_columns.values()
        literal = session_literal(self.client, sql, params)
        source = literal.columns(*columns)
        # The builder selected every mapped column. Consume deferred values
        # here as well, without implicit IO on later async attribute access.
        statement = select(*targets).options(undefer('*')).from_statement(source)
        return statement.execution_options(**deferred_literal_options(literal).get('execution_options', {}))

    def _materialize(self, result):
        rows = result.rows if hasattr(result, 'rows') else result.fetchall()
        if not rows:
            return []
        dialect = _result_dialect(self.client, result)
        mapped = not self._projection and self._is_sqlalchemy_model
        columns = self._read_columns if mapped else self._columns
        if mapped:
            # Keep one slot per projected property even when the label of a
            # computed property equals another property's physical column name.
            expected = [key if _computed_attribute(col) else col.name for key, col in columns.items()]
        names = getattr(result, 'columns', None)
        if names is None or callable(names):
            if hasattr(result, 'keys'):
                names = list(result.keys())
            elif self._projection:
                names = [
                    getattr(col, 'name', str(col) if isinstance(col, str) else '') for col in self._projection.columns
                ]
            else:
                names = expected if mapped else [col.name for col in columns.values()]
        if any(len(row) != len(names) for row in rows):
            raise ValueError('Query result column metadata does not match row width')
        if self._projection:
            slots = self._projection.bind(
                names, [self._root_selectable, *self._joined_selectables], self._raw_join_names, dialect
            )
            expressions = [slot.expression for slot in slots]
        else:
            if mapped and list(names) == expected:
                attributes = list(columns)
            else:
                # Raw or typed executors may reorder fields or return extra
                # columns. Match by name only if that mapping is unambiguous.
                by_name = dict(zip(expected, columns)) if mapped else {col.name: key for key, col in columns.items()}
                if mapped and (
                    len(by_name) != len(expected) or len(set(names)) != len(names) or not by_name.keys() <= set(names)
                ):
                    raise ValueError('Mapped query result is missing declared columns or has ambiguous labels')
                attributes = [by_name.get(name) for name in names]
            expressions = [columns.get(key) for key in attributes]
        rows = _process_rows(result, rows, expressions, dialect)
        if self._projection:
            return self._projection.rows(rows, slots, names, self._buffered_session())
        if isinstance(self.model_class, str):
            return RowData.from_rows(rows, names)

        from sqlalchemy import inspect

        if self._is_sqlalchemy_model:
            mapper = inspect(self.model_class).mapper
            return [materialize(mapper, attributes, row) for row in rows]
        constructor = self.model_class
        return [constructor(**{key: value for key, value in zip(attributes, row) if key is not None}) for row in rows]


class MatrixOneQuery(BaseMatrixOneQuery):
    """
    MatrixOne Query builder that mimics SQLAlchemy Query interface.

    This class provides full SQLAlchemy compatibility including:
    - SQLAlchemy expression support in having(), filter(), and other methods
    - Type-safe column references and function calls
    - Automatic SQL generation and parameter binding
    - Full integration with SQLAlchemy models and functions

    Key Features:

    - Supports SQLAlchemy expressions (e.g., func.count(User.id) > 5)
    - Supports traditional string conditions (e.g., "COUNT(*) > ?", 5)
    - Automatic column name resolution and SQL generation
    - Method chaining for fluent query building
    - Full compatibility with SQLAlchemy 1.4+ and 2.0+

    Examples
        # SQLAlchemy expression syntax (recommended)
        query = client.query(User)
        query.group_by(User.department)
        query.having(func.count(User.id) > 5)
        query.having(func.avg(User.age) > 25)

        # String-based syntax (also supported)
        query.having("COUNT(*) > ?", 5)
        query.having("AVG(age) > ?", 25)

        # Mixed syntax
        query.having(func.count(User.id) > 5)  # Expression
        query.having("AVG(age) > ?", 25)       # String
    """

    def __init__(self, model_class, client, transaction_wrapper=None, snapshot=None):
        super().__init__(model_class, client, transaction_wrapper, snapshot)

    def all(self) -> List:
        sql, params = self._build_sql()
        statement = self._session_statement(sql, params)
        if statement is not None:
            result = self.transaction_wrapper.execute(statement)
            return result.all() if self._projection.has_entities else result.scalars().all()
        return self._materialize(self._execute(sql, params))

    def first(self) -> Optional:
        """Execute query and return first result - SQLAlchemy style"""
        results = _first_query(self).all()
        return results[0] if results else None

    def one(self):
        """
        Execute query and return exactly one result - SQLAlchemy style.

        This method executes the query and expects exactly one row to be returned.
        If no rows are found or multiple rows are found, it raises appropriate exceptions.
        This method provides SQLAlchemy-compatible behavior for MatrixOne queries.

        Returns::
            Model instance: The single result row as a model instance.

        Raises::
            NoResultFound: If no results are found.
            MultipleResultsFound: If more than one result is found.

        Examples::

            # Get a user by unique ID using SQLAlchemy expressions
            from sqlalchemy import and_
            user = client.query(User).filter(and_(User.id == 1, User.active == True)).one()

            # Get a user by unique email with complex conditions
            user = client.query(User).filter(User.email == "admin@example.com").one()

        Notes::
            - Use this method when you expect exactly one result
            - For cases where zero or one result is acceptable, use one_or_none()
            - For cases where multiple results are acceptable, use all() or first()
            - This method supports SQLAlchemy expressions and operators
        """
        results = self.all()
        if len(results) == 0:
            from sqlalchemy.exc import NoResultFound

            raise NoResultFound("No row was found for one()")
        elif len(results) > 1:
            from sqlalchemy.exc import MultipleResultsFound

            raise MultipleResultsFound("Multiple rows were found for one()")
        return results[0]

    def one_or_none(self):
        """
        Execute query and return exactly one result or None - SQLAlchemy style.

        This method executes the query and returns exactly one row if found,
        or None if no rows are found. If multiple rows are found, it raises an exception.
        This method provides SQLAlchemy-compatible behavior for MatrixOne queries.

        Returns::
            Model instance or None: The single result row as a model instance,
                                   or None if no results are found.

        Raises::
            MultipleResultsFound: If more than one result is found.

        Examples::

            # Get a user by ID, return None if not found
            from sqlalchemy import and_
            user = client.query(User).filter(and_(User.id == 999, User.active == True)).one_or_none()
            if user:
                print(f"Found user: {user.name}")

            # Get a user by email with complex conditions
            user = client.query(User).filter(User.email == "nonexistent@example.com").one_or_none()
            if user is None:
                print("User not found")

        Notes::
            - Use this method when zero or one result is acceptable
            - For cases where exactly one result is required, use one()
            - For cases where multiple results are acceptable, use all() or first()
            - This method supports SQLAlchemy expressions and operators
        """
        results = self.all()
        if len(results) == 0:
            return None
        elif len(results) > 1:
            from sqlalchemy.exc import MultipleResultsFound

            raise MultipleResultsFound("Multiple rows were found for one_or_none()")
        return results[0]

    def scalar(self):
        """
        Execute query and return the first column of the first result - SQLAlchemy style.

        This method executes the query and returns the value of the first column
        from the first row, or None if no results are found. This is useful for
        getting single values like counts, sums, or specific column values.
        This method provides SQLAlchemy-compatible behavior for MatrixOne queries.

        Returns::
            Any or None: The value of the first column from the first row,
                        or None if no results are found.

        Examples::

            # Get the count of all users using SQLAlchemy functions
            from sqlalchemy import func
            count = client.query(User).select(func.count(User.id)).scalar()

            # Get the name of the first user
            name = client.query(User).select(User.name).first().scalar()

            # Get the maximum age with complex conditions
            max_age = client.query(User).select(func.max(User.age)).filter(User.active == True).scalar()

            # Get a specific user's name by ID
            name = client.query(User).select(User.name).filter(User.id == 1).scalar()

        Notes::
            - This method is particularly useful with aggregate functions
            - For custom select queries, returns the first selected column value
            - For model queries, returns the first column value from the model
            - Returns None if no results are found
            - This method supports SQLAlchemy expressions and operators
        """
        if self._projection.has_entities:
            row = self.first()
            return None if row is None else row[0]
        query = _first_query(self)
        sql, params = query._build_sql()
        result = query._execute(sql, params)
        return query._scalar_from_result(result)

    def count(self) -> int:
        """Execute query and return count of results - SQLAlchemy style"""
        sql, params = self._build_sql()
        result = self._execute(_count_sql(sql), params)

        # Handle both ResultSet and SQLAlchemy Result
        if hasattr(result, 'rows'):
            # ResultSet from client.execute()
            return result.rows[0][0] if result.rows else 0
        else:
            # SQLAlchemy Result from session.execute()
            rows = result.fetchall()
            return rows[0][0] if rows else 0

    def execute(self) -> Any:
        """Execute the query based on its type"""
        sql, params = self._build_current_sql()
        return self._execute_current(sql, params)

    def to_sql(self) -> str:
        """
            Generate the complete SQL statement for this query.

            Returns the SQL string that would be executed, with parameters
            properly substituted for better readability.

            Returns::

                str: The complete SQL statement as a string.

            Examples

        query = client.query(User).filter(User.age > 25).order_by(User.name)
                sql = query.to_sql()
                print(sql)  # "SELECT * FROM users WHERE age > 25 ORDER BY name"

                query = client.query(User).update(name="New Name").filter(User.id == 1)
                sql = query.to_sql()
                print(sql)  # "UPDATE users SET name = 'New Name' WHERE id = 1"

            Notes:
                - This method returns the SQL with parameters substituted
                - Use this for debugging or logging purposes
                - The returned SQL is ready to be executed directly
        """
        sql, params = self._build_current_sql()
        return substitute_parameters(sql, params)

    def explain(self, verbose: bool = False) -> Any:
        """
        Execute EXPLAIN statement for this query.

        Shows the query execution plan without actually executing the query.
        Useful for understanding how MatrixOne will execute the query and
        optimizing query performance.

        Args::

            verbose (bool): Whether to include verbose output.
                           Defaults to False.

        Returns::

            Any: The result set containing the execution plan.

        Examples::

            # Basic EXPLAIN
            plan = client.query(User).filter(User.age > 25).explain()

            # EXPLAIN with verbose output
            plan = client.query(User).filter(User.age > 25).explain(verbose=True)

            # EXPLAIN for complex queries
            plan = (client.query(User)
                   .filter(User.department == 'Engineering')
                   .order_by(User.salary.desc())
                   .explain(verbose=True))

        Notes:
            - EXPLAIN shows the execution plan without executing the query
            - Use verbose=True for more detailed information
            - Helpful for query optimization and performance tuning
        """
        sql, params = self._build_current_sql()

        # Build EXPLAIN statement
        if verbose:
            explain_sql = f"EXPLAIN VERBOSE {sql}"
        else:
            explain_sql = f"EXPLAIN {sql}"

        return self._execute(explain_sql, params)

    def explain_analyze(self, verbose: bool = False) -> Any:
        """
        Execute EXPLAIN ANALYZE statement for this query.

        Shows the query execution plan and actually executes the query,
        providing both the plan and actual execution statistics.
        Useful for understanding query performance with real data.

        Args::

            verbose (bool): Whether to include verbose output.
                           Defaults to False.

        Returns::

            Any: The result set containing the execution plan and statistics.

        Examples::

            # Basic EXPLAIN ANALYZE
            result = client.query(User).filter(User.age > 25).explain_analyze()

            # EXPLAIN ANALYZE with verbose output
            result = client.query(User).filter(User.age > 25).explain_analyze(verbose=True)

            # EXPLAIN ANALYZE for complex queries
            result = (client.query(User)
                    .filter(User.department == 'Engineering')
                    .order_by(User.salary.desc())
                    .explain_analyze(verbose=True))

        Notes:
            - EXPLAIN ANALYZE actually executes the query and shows statistics
            - Use verbose=True for more detailed information
            - Provides actual execution time and row counts
            - Use with caution on large datasets as it executes the full query
        """
        sql, params = self._build_current_sql()

        # Build EXPLAIN ANALYZE statement
        if verbose:
            explain_sql = f"EXPLAIN ANALYZE VERBOSE {sql}"
        else:
            explain_sql = f"EXPLAIN ANALYZE {sql}"

        return self._execute_current(explain_sql, params)

    def _get_export_manager(self):
        """Get the appropriate export manager for current context (sync/async, transaction/non-transaction)"""
        from .export import ExportManager

        return ExportManager(self.client if not self.transaction_wrapper else self.transaction_wrapper)

    def _parse_export_format(self, format: str):
        """Validate the formats supported by the current export manager."""
        if not isinstance(format, str) or format.lower() not in ('csv', 'jsonline'):
            raise ValueError("Export format must be 'csv' or 'jsonline'")
        return format.lower()

    def _export_to_path(
        self,
        path,
        format,
        fields_terminated_by,
        fields_enclosed_by,
        lines_terminated_by,
        header,
        max_file_size,
        force_quote,
    ):
        format = self._parse_export_format(format)
        if max_file_size is not None or force_quote is not None:
            raise ValueError('max_file_size and force_quote are not supported by the export manager')
        manager = self._get_export_manager()
        if format == 'csv':
            return manager.to_csv(
                path,
                self,
                sep=',' if fields_terminated_by is None else fields_terminated_by,
                quotechar=fields_enclosed_by,
                lineterminator='\n' if lines_terminated_by is None else lines_terminated_by,
                header=header,
            )
        if header or any(
            value is not None for value in (fields_terminated_by, fields_enclosed_by, lines_terminated_by)
        ):
            raise ValueError('CSV options require CSV export format')
        return manager.to_jsonl(path, self)

    def export_to_file(
        self,
        filepath: str,
        format: str = 'csv',
        fields_terminated_by: Optional[str] = None,
        fields_enclosed_by: Optional[str] = None,
        lines_terminated_by: Optional[str] = None,
        header: bool = False,
        max_file_size: Optional[int] = None,
        force_quote: Optional[list] = None,
    ) -> Any:
        """
        Export query results to a file using SELECT ... INTO OUTFILE.

        This is a convenience method that builds the SELECT query and exports it
        to a file on the MatrixOne server's filesystem.

        Args:
            filepath: Absolute path on server filesystem where file will be created
            format: Export file format ('csv' or 'jsonline')
            fields_terminated_by: Field delimiter (default: ',' for CSV)
            fields_enclosed_by: Field enclosure character (default: no enclosure)
            lines_terminated_by: Line terminator (default: '\\n')
            header: Defaults to False; True warns because headers are unsupported
            max_file_size: Reserved; non-None values raise ValueError
            force_quote: Reserved; non-None values raise ValueError

        Returns:
            ResultSet with export operation results

        Examples:
            >>> # Export filtered users to CSV
            >>> client.query(User).filter(User.age > 25).export_to_file(
            ...     filepath="/tmp/users_over_25.csv",
            ...     format='csv',
            ... )

            >>> # Export aggregated data
            >>> from sqlalchemy import func
            >>> client.query(Order, func.sum(Order.amount).label('total')) \\
            ...     .group_by(Order.customer_id) \\
            ...     .export_to_file("/tmp/customer_totals.csv", format='csv')

        Note:
            - The filepath must be on the MatrixOne server's filesystem
            - The MatrixOne server process must have write permissions
            - For more control, use client.export.to_csv() or client.export.to_jsonl()
        """
        return self._export_to_path(
            filepath,
            format,
            fields_terminated_by,
            fields_enclosed_by,
            lines_terminated_by,
            header,
            max_file_size,
            force_quote,
        )

    def export_to_stage(
        self,
        stage_name: str,
        filename: str,
        format: str = 'csv',
        fields_terminated_by: Optional[str] = None,
        fields_enclosed_by: Optional[str] = None,
        lines_terminated_by: Optional[str] = None,
        header: bool = False,
        max_file_size: Optional[int] = None,
        force_quote: Optional[list] = None,
        compression: Optional[str] = None,
    ) -> Any:
        """
        Export query results to a stage using SELECT ... INTO STAGE (Recommended).

        This is the recommended way to export query results. It builds the SELECT query
        and exports it to an external stage (S3, local filesystem, etc.).

        Args:
            stage_name: Name of the target stage
            filename: Filename to create in the stage
            format: Export file format ('csv' or 'jsonline')
            fields_terminated_by: Field delimiter (default: ',' for CSV)
            fields_enclosed_by: Field enclosure character (default: no enclosure)
            lines_terminated_by: Line terminator (default: '\\n')
            header: Defaults to False; True warns because headers are unsupported
            max_file_size: Reserved; non-None values raise ValueError
            force_quote: Reserved; non-None values raise ValueError
            compression: Reserved; non-None values raise ValueError

        Returns:
            ResultSet with export operation results

        Examples:
            >>> # Export users to an S3 stage
            >>> client.query(User).filter(User.active == True).export_to_stage(
            ...     stage_name='s3_backup',
            ...     filename='active_users.csv',
            ...     format='csv',
            ... )

            >>> # Export aggregated sales data
            >>> from sqlalchemy import func
            >>> client.query(Sale) \\
            ...     .select(Sale.product_id, func.sum(Sale.quantity).label('total_sold')) \\
            ...     .group_by(Sale.product_id) \\
            ...     .having(func.sum(Sale.quantity) > 100) \\
            ...     .export_to_stage('data_warehouse', 'sales_summary.csv')

            >>> # Export to JSONLINE format
            >>> client.query(Event).filter(Event.timestamp > '2025-01-01').export_to_stage(
            ...     stage_name='event_archive',
            ...     filename='events_2025.jsonl',
            ...     format='jsonline'
            ... )

        Note:
            - The stage must exist before exporting
            - The stage must have appropriate write permissions
            - Compression, max_file_size and force_quote are not supported
            - This is more flexible than export_to_file() as it supports cloud storage
        """
        from ._utils import stage_file_uri

        if compression is not None:
            raise ValueError('compression is not supported by the export manager')
        return self._export_to_path(
            stage_file_uri(stage_name, filename),
            format,
            fields_terminated_by,
            fields_enclosed_by,
            lines_terminated_by,
            header,
            max_file_size,
            force_quote,
        )

    def export_to(self, stage_or_filepath: str, filename: Optional[str] = None, **kwargs) -> Any:
        """
        Smart export method that automatically chooses between file or stage export.

        This is a convenience method that determines whether to export to a file or stage
        based on the arguments provided. If filename is provided, it exports to a stage.
        Otherwise, it exports to a file.

        Args:
            stage_or_filepath: Stage name (if filename provided) or file path (if filename not provided)
            filename: Optional filename for stage export. If provided, exports to stage.
            **kwargs: Additional export options (format, header, compression, etc.)

        Returns:
            ResultSet with export operation results

        Examples:
            >>> # Export to stage (recommended)
            >>> client.query(User).filter(User.age > 25).export_to(
            ...     'my_stage',
            ...     'users_over_25.csv',
            ...     format='csv',
            ... )

            >>> # Export to file
            >>> client.query(Order).filter(Order.status == 'completed').export_to(
            ...     '/tmp/completed_orders.csv',
            ...     format='csv',
            ... )

            >>> # Export events to a stage
            >>> client.query(Event).export_to(
            ...     'event_archive',
            ...     'events_2025.csv',
            ...     format='csv',
            ... )

        Note:
            - If filename is provided, exports to stage (more flexible, supports cloud storage)
            - If filename is not provided, exports to local file on server
            - For better clarity, consider using export_to_stage() or export_to_file() directly
        """
        if filename is None:
            return self.export_to_file(stage_or_filepath, **kwargs)
        return self.export_to_stage(stage_or_filepath, filename, **kwargs)


# Helper functions for ORDER BY
def desc(column: str) -> str:
    """Create descending order clause"""
    return f"{column} DESC"


def asc(column: str) -> str:
    """Create ascending order clause"""
    return f"{column} ASC"


class LogicalIn:
    """
    Helper class for creating IN conditions that can be used in filter() method.

    This class provides a way to create IN conditions with support for various
    value types including FulltextFilter objects, lists, and SQLAlchemy expressions.

    Usage
        # List of values
        query.filter(logical_in("city", ["北京", "上海", "广州"]))
        query.filter(logical_in(User.id, [1, 2, 3, 4]))

        # FulltextFilter
        query.filter(logical_in("id", boolean_match("title", "content").must("python")))

        # Subquery
        subquery = client.query(User).select(User.id).filter(User.active == True)
        query.filter(logical_in("author_id", subquery))
    """

    def __init__(self, column, values):
        self.column = column
        self.values = values

    def compile_for_query(self, model, alias):
        return self.compile(model=model, alias=alias, table=model if isinstance(model, str) else None)

    def compile(self, compile_kwargs=None, model=None, alias=None, table=None, _table_supplier=None, _compiler=None):
        from sqlalchemy import literal_column
        from sqlalchemy.sql.selectable import ScalarSelect, SelectBase

        def render(expr):
            return _compiler(expr) if _compiler else compile_expression(expr, model, alias)

        column, values = self.column, self.values
        # Keep native operands together. The enclosing compiler owns correlation,
        # expanding binds and the column's type processors.
        if isinstance(values, (SelectBase, ScalarSelect)):
            lhs = literal_column(column) if isinstance(column, str) else column
            return render(lhs.in_(values))
        if isinstance(values, (list, tuple)) and not values:
            return '1=0'
        if hasattr(column, 'in_') and not hasattr(values, 'compile') and not hasattr(values, '_build_sql'):
            return render(column.in_(values if isinstance(values, (list, tuple)) else [values]))

        column = render(column) if hasattr(column, 'compile') else str(column)
        if hasattr(values, 'query_builder'):
            source = _table_supplier() if _table_supplier is not None else None
            if source is None:
                source = sql_identifier(table or getattr(model, '__tablename__', None) or 'table', qualified=True)
            body = 'SELECT id FROM ' + source + ' WHERE ' + compile_expression(values)
        elif hasattr(values, '_build_sql'):
            sql, params = values._build_sql()
            body = substitute_parameters(sql, params)
        elif hasattr(values, 'compile'):
            body = compile_expression(values)
        elif isinstance(values, (list, tuple)):
            body = ','.join(sql_literal(value) for value in values)
        else:
            body = sql_literal(values)
        return f'{column} IN ({body})'


def logical_in(column, values):
    """
    Create a logical IN condition for use in filter() method.

    This function provides enhanced IN functionality that can handle various
    types of values and expressions, making it more flexible than standard
    SQLAlchemy IN operations. It automatically generates appropriate SQL
    based on the input type.

    Key Features:

    - Support for lists of values with automatic SQL generation
    - Integration with SQLAlchemy expressions
    - FulltextFilter support for complex search conditions
    - Subquery support for dynamic value sets
    - Automatic parameter binding and SQL injection prevention

    Args::

        column: Column to check against. Can be:
            - String column name: "user_id"
            - SQLAlchemy column: User.id
            - Column expression: func.upper(User.name)
        values: Values to check against. Can be:
            - List of values: [1, 2, 3, "a", "b"]
            - Single value: 42 or "test"
            - SQLAlchemy expression: func.count(User.id)
            - FulltextFilter object: boolean_match("title", "content").must("python")
            - Subquery object: client.query(User).select(User.id)
            - None: Creates "column IN (NULL)" condition

    Returns::

        LogicalIn: A logical IN condition object that can be used in filter().
                   The object automatically compiles to appropriate SQL when used.

    Examples
        # List of values - generates: WHERE city IN ('北京', '上海', '广州')
        query.filter(logical_in("city", ["北京", "上海", "广州"]))
        query.filter(logical_in(User.id, [1, 2, 3, 4]))

        # Single value - generates: WHERE id IN (42)
        query.filter(logical_in("id", 42))

        # SQLAlchemy expression - generates: WHERE id IN (SELECT COUNT(*) FROM users)
        query.filter(logical_in("id", func.count(User.id)))

        # FulltextFilter - generates: WHERE id IN (SELECT id FROM table WHERE MATCH(...))
        query.filter(logical_in(User.id, boolean_match("title", "content").must("python")))

        # Subquery - generates: WHERE user_id IN (SELECT id FROM active_users)
        active_user_ids = client.query(User).select(User.id).filter(User.active == True)
        query.filter(logical_in("user_id", active_user_ids))

        # NULL value - generates: WHERE id IN (NULL)
        query.filter(logical_in("id", None))

    Note: This function is designed to work seamlessly with MatrixOne's query
    builder and provides better integration than standard SQLAlchemy IN operations.
    """
    return LogicalIn(column, values)
