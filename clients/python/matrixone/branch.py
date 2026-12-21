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
MatrixOne Branch Management

Unified branch management supporting sync/async and client/session executors.
"""

from typing import Optional, Union, Any, Dict, List, Type, Iterable
from collections.abc import Mapping
from datetime import date
from decimal import Decimal, InvalidOperation
from enum import Enum
from numbers import Integral
from uuid import UUID
import re

from .exceptions import BranchError, ConnectionError
from ._sql_literals import sql_literal, sql_object_name, sql_string_token, string_grammar_token
from ._utils import get_table_name, rows_from_result


_TEMPORAL_TYPE = re.compile(r'(date|time|datetime|timestamp)(?:\(([0-6])\))?')
_CLOCK = re.compile(r'(-?)([0-9]{1,3}):([0-5][0-9]):([0-5][0-9])(?:\.([0-9]+))?')


def _temporal_literal(kind, scale, literal):
    """Validate the rendered token, including Python date/time and timedelta inputs."""
    day = ''
    if not literal.startswith("'") or not literal.endswith("'"):
        raise ValueError
    value = literal[1:-1]
    if kind != 'time':
        day, sep, value = value.partition(' ')
        if date.fromisoformat(day).isoformat() != day:
            raise ValueError
        if kind == 'date':
            if sep or scale:
                raise ValueError
            return literal
    clock = _CLOCK.fullmatch(value)
    if not clock:
        raise ValueError
    sign, hours, minutes, seconds, fraction = clock.groups()
    if kind != 'time' and (sign or len(hours) != 2 or int(hours) > 23):
        raise ValueError
    fraction = (fraction or '').rstrip('0')
    if len(fraction) > scale:
        raise ValueError
    prefix = '' if kind == 'time' else day + ' '
    suffix = '.' + fraction if fraction else ''
    return f"'{prefix}{sign}{hours.zfill(2)}:{minutes}:{seconds}{suffix}'"


# 4.2.9 reports storage bits (including INT(24) for MEDIUMINT), while
# current servers return SQL type names without display widths.
_INT_BITS = {'tinyint': 8, 'smallint': 16, 'mediumint': 24, 'int': 32, 'bigint': 64}
_INTEGER_TYPE = re.compile(r'(tinyint|smallint|mediumint|int|bigint|bit)( unsigned)?(?:\(([0-9]{1,2})\))?')


def _integer_literals(match, keys):
    name, unsigned, width = match.groups()
    if name == 'bit':
        bits = int(width or 0)
        unsigned = True
        if not 1 <= bits <= 64:
            raise BranchError('Invalid BIT primary key width for PICK')
    else:
        bits = _INT_BITS[name]
        if name == 'int' and width == '24':
            bits = 24
        elif width and int(width) != bits:
            raise BranchError('Invalid integer primary key width for PICK')
    bound = 1 << (bits if unsigned else bits - 1)
    lower = 0 if unsigned else -bound
    values = []
    for key in keys:
        if not isinstance(key, Integral):
            raise BranchError('PICK requires an integer primary key')
        value = int(key)
        if not lower <= value < bound:
            raise BranchError('PICK requires an in-range integer primary key')
        values.append(str(value))
    return values


def _pick_literals(result, keys, literals):
    """Validate the entire batch against the source PK before dispatch."""
    rows = rows_from_result(result)
    if len(rows) != 1 or len(rows[0]) < 2 or not isinstance(rows[0][1], str) or not rows[0][1].strip():
        raise BranchError('Cannot determine the scalar primary key type for PICK')
    kind = rows[0][1].strip().lower()
    # A valid SQL literal need not identify the same row in native PICK.
    # Admit only known key domains. In particular ENUM consumes ordinals
    # even for quoted labels, and BOOL treats every nonzero number as true.
    if kind in ('bool', 'boolean', 'bool(0)', 'boolean(0)'):
        if any(not isinstance(key, Integral) or int(key) not in (0, 1) for key in keys):
            raise BranchError('PICK requires a boolean or integer 0 or 1')
        return [str(int(key)) for key in keys]
    integer = _INTEGER_TYPE.fullmatch(kind)
    if integer:
        return _integer_literals(integer, keys)
    if re.fullmatch(r'(?:var)?char(?:\([0-9]+\))?', kind):
        if any(isinstance(key, bool) or not isinstance(key, (str, Integral)) for key in keys):
            raise BranchError('PICK text keys require strings or integers')
        return literals
    if kind in ('uuid', 'uuid(0)'):
        if not all(isinstance(key, (UUID, str)) for key in keys):
            raise BranchError('PICK requires a UUID or UUID string')
        try:
            return [f"'{UUID(str(key))}'" for key in keys]
        except ValueError as exc:
            raise BranchError('Invalid UUID primary key for PICK') from exc
    if kind.startswith(('date', 'time')):
        temporal = _TEMPORAL_TYPE.fullmatch(kind)
        if not temporal:
            raise BranchError('Invalid temporal primary key metadata for PICK')
        name, scale = temporal.groups()
        try:
            return [_temporal_literal(name, int(scale or 0), literal) for literal in literals]
        except ValueError as exc:
            raise BranchError(f'Invalid or lossy temporal PICK key for {name.upper()}') from exc
    if not kind.startswith(('decimal', 'numeric')):
        raise BranchError('Unsupported primary key type for PICK: ' + kind.split('(')[0])
    match = re.fullmatch(r'(?:decimal|numeric)\((\d+),\s*(\d+)\)(?: unsigned)?(?: zerofill)?', kind)
    if not match:
        raise BranchError('Cannot determine the DECIMAL primary key precision for PICK')
    precision, scale = map(int, match.groups())
    # Native PICK tolerates embedded spaces and plus signs, then rounds.
    # Admit a strict decimal spelling only. Decimal construction and tuple
    # inspection are exact even when the caller has lowered context precision.
    if not 0 <= scale <= precision <= 76:
        raise BranchError('Invalid DECIMAL primary key metadata for PICK')
    normalized = []
    for key, literal in zip(keys, literals):
        text = key.strip() if isinstance(key, str) else literal
        if not re.fullmatch(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?', text):
            raise BranchError('Invalid DECIMAL primary key for PICK')
        try:
            value = Decimal(text)
        except InvalidOperation as exc:
            raise BranchError('Invalid DECIMAL primary key for PICK') from exc
        if not value.is_finite():
            raise BranchError('Invalid DECIMAL primary key for PICK')
        if not value.is_zero():
            _, digits, exponent = value.as_tuple()
            excess = -scale - exponent
            if value.adjusted() >= precision - scale or (excess > 0 and any(digits[-excess:])):
                raise BranchError('PICK key cannot be represented exactly by the DECIMAL primary key')
        # Submit the validated value, never a second interpretation of
        # exponent notation, leading signs or whitespace by the server.
        normalized.append(format(value, f'.{scale}f') if value else '0')
    return normalized


class DiffOutput(str, Enum):
    """Diff output format options"""

    ROWS = 'rows'
    COUNT = 'count'


class MergeConflictStrategy(str, Enum):
    """Merge conflict resolution strategies"""

    SKIP = 'skip'
    ACCEPT = 'accept'


class BaseBranchManager:
    """
    Base branch manager with shared logic for sync and async implementations.

    This base class contains all the SQL building logic that is shared between
    sync and async implementations. Subclasses only need to implement the
    execution methods.
    """

    def __init__(self, client, executor=None):
        """
        Initialize base branch manager.

        Args:
            client: MatrixOne client instance
            executor: Optional executor (e.g., session) for executing SQL.
                     If None, uses client as executor
        """
        self.client = client
        self.executor = executor

    def _get_executor(self):
        """Get the executor for SQL execution (session or client)"""
        return self.executor if self.executor else self.client

    def _get_table_name(self, table: Union[str, Type]) -> str:
        """Extract table name from string or ORM model."""
        try:
            return get_table_name(table)
        except ValueError as e:
            raise BranchError(str(e)) from e

    def _build_create_table_branch_sql(
        self,
        target_table: str,
        source_table: str,
        snapshot_name: Optional[str] = None,
    ) -> str:
        """Build DATA BRANCH CREATE TABLE SQL statement"""
        if not target_table or not isinstance(target_table, str):
            raise BranchError("target_table must be a non-empty string")
        if not source_table or not isinstance(source_table, str):
            raise BranchError("source_table must be a non-empty string")
        if snapshot_name is not None and not isinstance(snapshot_name, str):
            raise BranchError("snapshot_name must be a string or None")

        sql = f"data branch create table {sql_object_name(target_table, qualified=True)} from {sql_object_name(source_table, qualified=True)}"
        if snapshot_name is not None:
            if not snapshot_name:
                raise BranchError('snapshot_name must be a nonempty string or None')
            sql += '{snapshot=' + sql_string_token(snapshot_name, context='Snapshot') + '}'
        return sql

    def _build_delete_table_branch_sql(self, table: str) -> str:
        """Build DATA BRANCH DELETE TABLE SQL statement"""
        if not table or not isinstance(table, str):
            raise BranchError("table must be a non-empty string")
        return f"data branch delete table {sql_object_name(table, qualified=True)}"

    def _build_create_database_branch_sql(
        self,
        target_database: str,
        source_database: str,
        snapshot_name: Optional[str] = None,
    ) -> str:
        """Build DATA BRANCH CREATE DATABASE SQL statement"""
        if not target_database or not isinstance(target_database, str):
            raise BranchError("target_database must be a non-empty string")
        if not source_database or not isinstance(source_database, str):
            raise BranchError("source_database must be a non-empty string")
        sql = f"data branch create database {sql_object_name(target_database)} from {sql_object_name(source_database)}"
        if snapshot_name is not None:
            if not isinstance(snapshot_name, str) or not snapshot_name:
                raise BranchError('snapshot_name must be a nonempty string or None')
            sql += '{snapshot=' + sql_string_token(snapshot_name, context='Snapshot') + '}'
        return sql

    def _build_delete_database_branch_sql(self, database: str) -> str:
        """Build DATA BRANCH DELETE DATABASE SQL statement"""
        if not database or not isinstance(database, str):
            raise BranchError("database must be a non-empty string")
        return f"data branch delete database {sql_object_name(database)}"

    def _build_diff_table_sql(
        self,
        table: str,
        against_table: str,
        snapshot_name: Optional[str] = None,
        output: DiffOutput = DiffOutput.ROWS,
    ) -> str:
        """Build DATA BRANCH DIFF SQL statement"""
        base_sql = f"data branch diff {sql_object_name(table, qualified=True)} against {sql_object_name(against_table, qualified=True)}"

        if snapshot_name is not None:
            if not snapshot_name:
                raise BranchError('snapshot_name must be a nonempty string or None')
            base_sql += '{snapshot=' + sql_string_token(snapshot_name, context='Snapshot') + '}'

        if output == DiffOutput.COUNT:
            base_sql += " output count"

        return base_sql

    def _build_merge_table_sql(
        self,
        source_table: str,
        target_table: str,
        on_conflict: Union[str, MergeConflictStrategy] = "skip",
    ) -> str:
        source, target, conflict = self._transfer_args(source_table, target_table, on_conflict)
        return f"data branch merge {source} into {target} when conflict {conflict}"

    def _prepare_pick(self, source_table, target_table, keys, on_conflict):
        from sqlalchemy.ext.asyncio import AsyncSession
        from sqlalchemy.orm import Session

        # Even the metadata read would autobegin a Session transaction.
        # Never switch executors or commit a caller's pending changes.
        if isinstance(self.executor, (Session, AsyncSession)):
            raise BranchError("PICK requires a client outside a session transaction")
        if isinstance(keys, (str, bytes, bytearray, memoryview, Mapping)):
            raise BranchError("keys must be a non-empty iterable of scalar primary keys")
        try:
            keys = list(keys)
        except TypeError as exc:
            raise BranchError("keys must be an iterable of scalar primary keys") from exc
        if not keys or any(key is None or isinstance(key, (tuple, list, Mapping)) for key in keys):
            raise BranchError("keys must contain non-null scalar primary keys")
        # PICK treats hex literals as their textual spelling on VARCHAR
        # keys. Without the PK type we cannot safely infer binary semantics.
        if any(isinstance(key, (bytes, bytearray, memoryview)) for key in keys):
            raise BranchError("PICK does not support binary keys; pass str for text primary keys")
        # PICK accepts literal keys, not the CONVERT expression used for
        # mode-independent backslashes in ordinary SQL predicates.
        try:
            literals = [
                string_grammar_token(key, context="PICK key") if isinstance(key, str) else sql_literal(key)
                for key in keys
            ]
        except (TypeError, ValueError) as exc:
            raise BranchError(str(exc)) from exc
        source, target, conflict = self._transfer_args(source_table, target_table, on_conflict)
        # Numeric tokens can also be interpreted as compact dates or times.
        metadata = f"SHOW COLUMNS FROM {source} WHERE `Key`='PRI'"

        def build_sql(result):
            values = _pick_literals(result, keys, literals)
            return f"data branch pick {source} into {target} keys({', '.join(values)}) when conflict {conflict}"

        return metadata, build_sql

    @staticmethod
    def _transfer_args(source_table, target_table, on_conflict):
        if not source_table or not isinstance(source_table, str):
            raise BranchError("source_table must be a non-empty string")
        if not target_table or not isinstance(target_table, str):
            raise BranchError("target_table must be a non-empty string")

        # Convert enum to string if needed
        if isinstance(on_conflict, MergeConflictStrategy):
            on_conflict = on_conflict.value

        if on_conflict not in ("skip", "accept"):
            raise BranchError(f"on_conflict must be 'skip' or 'accept', got '{on_conflict}'")
        source = sql_object_name(source_table, qualified=True)
        target = sql_object_name(target_table, qualified=True)
        return source, target, on_conflict


class BranchManager(BaseBranchManager):
    """
    Synchronous branch management for MatrixOne database operations.

    This class provides comprehensive branch functionality for Git-style version control,
    enabling table and database branching, diffing, and merging operations.

    **Version Requirement:** MatrixOne 3.0.5 or higher

    Key Features:

    - **Table branching**: Create branches from tables with optional snapshots
    - **Database branching**: Create branches from entire databases
    - **Diff operations**: Compare differences between tables
    - **Merge operations**: Merge branches with conflict resolution (skip/accept)
    - **Snapshot support**: Branch from specific point-in-time snapshots
    - **Transaction-aware**: Full integration with transaction contexts via executor pattern
    - **Flexible naming**: Support for database-qualified table names

    Executor Pattern:

    - If executor is None, uses self.client.execute (default client-level executor)
    - If executor is provided (e.g., session), uses executor.execute (transaction-aware)
    - This allows the same logic to work in both client and session contexts
    - All operations can participate in transactions when used via session

    Usage Examples::

        from matrixone import Client

        client = Client()
        client.connect(database='test')

        # Create table branch
        client.branch.create_table_branch(
            target_table='users_branch',
            source_table='users'
        )

        # Create table branch from snapshot
        client.branch.create_table_branch(
            target_table='users_historical',
            source_table='users',
            snapshot_name='daily_backup_2024_01_01'
        )

        # Create database branch
        client.branch.create_database_branch(
            target_database='dev_db',
            source_database='production'
        )

        # Simplified API (auto-detects table vs database)
        client.branch.create('users_branch', 'users')
        client.branch.create('dev_db', 'production', database=True)

        # Compare tables
        diffs = client.branch.diff_table(
            table='users_branch',
            against_table='users'
        )

        # Merge with conflict resolution
        client.branch.merge_table(
            source_table='users_branch',
            target_table='users',
            conflict_strategy='accept'
        )

        # Delete branches
        client.branch.delete_table_branch('users_branch')
        client.branch.delete_database_branch('dev_db')

        # Using within a transaction (all operations are atomic)
        with client.session() as session:
            session.branch.create_table_branch('branch1', 'source_table')
            session.branch.create_table_branch('branch2', 'source_table')
            # Both operations succeed or fail together

    See Also:

        - CloneManager: For table/database cloning
        - SnapshotManager: For creating snapshots before branching
    """

    def create_table_branch(
        self,
        target_table: str,
        source_table: str,
        snapshot_name: Optional[str] = None,
    ) -> None:
        """
        Create a table branch from another table.

        Args:
            target_table: Target table name (can include database: db.table)
            source_table: Source table name (can include database: db.table)
            snapshot_name: Optional snapshot name for point-in-time branch

        Raises:
            ConnectionError: If not connected to database
            BranchError: If branch creation fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_create_table_branch_sql(target_table, source_table, snapshot_name)

        try:
            self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to create table branch: {e}") from e

    def delete_table_branch(self, table: str) -> None:
        """
        Delete a table branch.

        Args:
            table: Table name to delete (can include database: db.table)

        Raises:
            ConnectionError: If not connected to database
            BranchError: If branch deletion fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_delete_table_branch_sql(table)

        try:
            self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to delete table branch: {e}") from e

    def create_database_branch(
        self,
        target_database: str,
        source_database: str,
        snapshot_name: Optional[str] = None,
    ) -> None:
        """
        Create a database branch from another database.

        Args:
            target_database: Target database name
            source_database: Source database name

        Raises:
            ConnectionError: If not connected to database
            BranchError: If branch creation fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_create_database_branch_sql(target_database, source_database, snapshot_name)

        try:
            self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to create database branch: {e}") from e

    def delete_database_branch(self, database: str) -> None:
        """
        Delete a database branch.

        Args:
            database: Database name to delete

        Raises:
            ConnectionError: If not connected to database
            BranchError: If branch deletion fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_delete_database_branch_sql(database)

        try:
            self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to delete database branch: {e}") from e

    def diff_table(
        self,
        table: str,
        against_table: str,
        snapshot_name: Optional[str] = None,
        output: DiffOutput = DiffOutput.ROWS,
    ) -> List[Dict[str, Any]]:
        """
        Compare differences between tables.

        Args:
            table: Source table name (can include database: db.table)
            against_table: Target table name for comparison (can include database: db.table)
            snapshot_name: Optional snapshot name for point-in-time comparison
            output: Output format - ROWS for detailed differences, COUNT for count only

        Returns:
            List of differences between tables

        Raises:
            ConnectionError: If not connected to database
            BranchError: If diff operation fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_diff_table_sql(table, against_table, snapshot_name, output)

        try:
            result = self._get_executor().execute(sql)
            return result.fetchall()
        except Exception as e:
            raise BranchError(f"Failed to diff tables: {e}") from e

    def merge_table(
        self,
        source_table: str,
        target_table: str,
        on_conflict: Union[str, MergeConflictStrategy] = "skip",
    ) -> None:
        """
        Merge one table into another with conflict resolution.

        Args:
            source_table: Source table name (can include database: db.table)
            target_table: Target table name (can include database: db.table)
            on_conflict: How to handle conflicts - "skip" to skip conflicting rows,
                        "accept" to accept source values

        Raises:
            ConnectionError: If not connected to database
            BranchError: If merge operation fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_merge_table_sql(source_table, target_table, on_conflict)

        try:
            self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to merge tables: {e}") from e

    def pick(
        self,
        source_table: str,
        target_table: str,
        keys: Iterable[Any],
        on_conflict: Union[str, MergeConflictStrategy] = "skip",
    ) -> None:
        """Copy selected scalar primary keys using client-level DATA BRANCH PICK.

        Like MERGE, PICK cannot run in an explicit transaction.
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")
        metadata, build_sql = self._prepare_pick(source_table, target_table, keys, on_conflict)
        execute = self._get_executor().execute
        try:
            result = execute(metadata)
            execute(build_sql(result))
        except BranchError:
            raise
        except Exception as e:
            raise BranchError(f"Failed to pick table rows: {e}") from e

    # Simplified API - Pythonic method names
    def create(
        self,
        target: Union[str, Type],
        source: Union[str, Type],
        snapshot: Optional[str] = None,
        database: bool = False,
    ) -> None:
        """
        Create a branch (table or database).

        Simplified API that auto-detects whether to create table or database branch.

        Args:
            target: Target name (string or ORM model)
            source: Source name (string or ORM model)
            snapshot: Optional snapshot name
            database: If True, create database branch; if False, create table branch

        Examples:
            # Table branch
            client.branch.create('new_table', 'source_table')
            client.branch.create('new_table', TableModel)
            client.branch.create('new_table', 'source', snapshot='snap1')

            # Database branch
            client.branch.create('new_db', 'source_db', database=True)
        """
        if database:
            self.create_database_branch(str(target), str(source), snapshot)
        else:
            target_name = self._get_table_name(target)
            source_name = self._get_table_name(source)
            self.create_table_branch(target_name, source_name, snapshot)

    def delete(self, name: Union[str, Type], database: bool = False) -> None:
        """
        Delete a branch (table or database).

        Args:
            name: Branch name (string or ORM model)
            database: If True, delete database branch; if False, delete table branch

        Examples:
            client.branch.delete('branch_table')
            client.branch.delete(BranchModel)
            client.branch.delete('branch_db', database=True)
        """
        if database:
            self.delete_database_branch(str(name))
        else:
            table_name = self._get_table_name(name)
            self.delete_table_branch(table_name)

    def diff(
        self,
        table: Union[str, Type],
        against: Union[str, Type],
        snapshot: Optional[str] = None,
        output: DiffOutput = DiffOutput.ROWS,
    ) -> List[Dict[str, Any]]:
        """
        Compare differences between two tables.

        Args:
            table: First table (string or ORM model)
            against: Second table to compare against (string or ORM model)
            snapshot: Optional snapshot name
            output: Output format - ROWS for detailed differences, COUNT for count only

        Returns:
            List of differences

        Examples:
            diffs = client.branch.diff('table1', 'table2')
            diffs = client.branch.diff(Model1, Model2)
            diffs = client.branch.diff('table1', 'table2', snapshot='snap1')
            count = client.branch.diff('table1', 'table2', output='count')
        """
        table_name = self._get_table_name(table)
        against_name = self._get_table_name(against)
        return self.diff_table(table_name, against_name, snapshot, output)

    def merge(
        self,
        source: Union[str, Type],
        target: Union[str, Type],
        on_conflict: Union[str, MergeConflictStrategy] = "skip",
    ) -> None:
        """
        Merge source table into target table.

        Args:
            source: Source table (string or ORM model)
            target: Target table (string or ORM model)
            on_conflict: Conflict resolution strategy: 'skip' or 'accept'

        Examples:
            client.branch.merge('source', 'target')
            client.branch.merge(SourceModel, TargetModel)
            client.branch.merge('source', 'target', on_conflict='accept')
        """
        source_name = self._get_table_name(source)
        target_name = self._get_table_name(target)
        self.merge_table(source_name, target_name, on_conflict)


class AsyncBranchManager(BaseBranchManager):
    """
    Asynchronous branch management for MatrixOne database operations.

    Provides the same comprehensive branch functionality as BranchManager but with
    full async/await support for non-blocking I/O operations. Ideal for high-concurrency
    applications and async web frameworks.

    **Version Requirement:** MatrixOne 3.0.5 or higher

    Key Features:

    - **Non-blocking operations**: All branch operations use async/await
    - **Table branching**: Asynchronously create branches from tables
    - **Database branching**: Asynchronously create branches from databases
    - **Diff operations**: Asynchronously compare differences between tables
    - **Merge operations**: Asynchronously merge branches with conflict resolution
    - **Concurrent operations**: Branch multiple tables/databases concurrently
    - **Transaction-aware**: Full integration with async transaction contexts

    Executor Pattern:

    - If executor is None, uses self.client.execute (default async client-level executor)
    - If executor is provided (e.g., async session), uses executor.execute (async transaction-aware)
    - All operations are non-blocking and use async/await
    - Enables concurrent branch operations when not in a transaction

    Usage Examples::

        from matrixone import AsyncClient
        import asyncio

        async def main():
            client = AsyncClient()
            await client.connect(database='test')

            # Create table branch asynchronously
            await client.branch.create_table_branch(
                target_table='users_branch',
                source_table='users'
            )

            # Create database branch asynchronously
            await client.branch.create_database_branch(
                target_database='dev_db',
                source_database='production'
            )

            # Diff tables asynchronously
            diffs = await client.branch.diff_table(
                table='users_branch',
                against_table='users'
            )

            # Merge with conflict resolution asynchronously
            await client.branch.merge_table(
                source_table='users_branch',
                target_table='users',
                conflict_strategy='accept'
            )

            # Concurrent branching of multiple tables
            await asyncio.gather(
                client.branch.create_table_branch('branch1', 'source_table'),
                client.branch.create_table_branch('branch2', 'source_table'),
                client.branch.create_table_branch('branch3', 'source_table')
            )

            # Using within async transaction
            async with client.session() as session:
                await session.branch.create_table_branch('branch1', 'source_table')
                await session.branch.create_table_branch('branch2', 'source_table')
                # Both operations commit atomically

            await client.disconnect()

        asyncio.run(main())

    See Also:

        - AsyncCloneManager: For async clone operations
        - AsyncSnapshotManager: For async snapshot operations
        - AsyncSession: For async transaction management
    """

    async def create_table_branch(
        self,
        target_table: str,
        source_table: str,
        snapshot_name: Optional[str] = None,
    ) -> None:
        """
        Create a table branch from another table asynchronously.

        Args:
            target_table: Target table name (can include database: db.table)
            source_table: Source table name (can include database: db.table)
            snapshot_name: Optional snapshot name for point-in-time branch

        Raises:
            ConnectionError: If not connected to database
            BranchError: If branch creation fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_create_table_branch_sql(target_table, source_table, snapshot_name)

        try:
            await self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to create table branch: {e}") from e

    async def delete_table_branch(self, table: str) -> None:
        """
        Delete a table branch asynchronously.

        Args:
            table: Table name to delete (can include database: db.table)

        Raises:
            ConnectionError: If not connected to database
            BranchError: If branch deletion fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_delete_table_branch_sql(table)

        try:
            await self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to delete table branch: {e}") from e

    async def create_database_branch(
        self,
        target_database: str,
        source_database: str,
        snapshot_name: Optional[str] = None,
    ) -> None:
        """
        Create a database branch from another database asynchronously.

        Args:
            target_database: Target database name
            source_database: Source database name

        Raises:
            ConnectionError: If not connected to database
            BranchError: If branch creation fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_create_database_branch_sql(target_database, source_database, snapshot_name)

        try:
            await self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to create database branch: {e}") from e

    async def delete_database_branch(self, database: str) -> None:
        """
        Delete a database branch asynchronously.

        Args:
            database: Database name to delete

        Raises:
            ConnectionError: If not connected to database
            BranchError: If branch deletion fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_delete_database_branch_sql(database)

        try:
            await self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to delete database branch: {e}") from e

    async def diff_table(
        self,
        table: str,
        against_table: str,
        snapshot_name: Optional[str] = None,
        output: DiffOutput = DiffOutput.ROWS,
    ) -> List[Dict[str, Any]]:
        """
        Compare differences between tables asynchronously.

        Args:
            table: Source table name (can include database: db.table)
            against_table: Target table name for comparison (can include database: db.table)
            snapshot_name: Optional snapshot name for point-in-time comparison
            output: Output format - ROWS for detailed differences, COUNT for count only

        Returns:
            List of differences between tables

        Raises:
            ConnectionError: If not connected to database
            BranchError: If diff operation fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_diff_table_sql(table, against_table, snapshot_name, output)

        try:
            result = await self._get_executor().execute(sql)
            return result.fetchall()
        except Exception as e:
            raise BranchError(f"Failed to diff tables: {e}") from e

    async def merge_table(
        self,
        source_table: str,
        target_table: str,
        on_conflict: Union[str, MergeConflictStrategy] = "skip",
    ) -> None:
        """
        Merge one table into another with conflict resolution asynchronously.

        Args:
            source_table: Source table name (can include database: db.table)
            target_table: Target table name (can include database: db.table)
            on_conflict: How to handle conflicts - "skip" to skip conflicting rows,
                        "accept" to accept source values

        Raises:
            ConnectionError: If not connected to database
            BranchError: If merge operation fails
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")

        sql = self._build_merge_table_sql(source_table, target_table, on_conflict)

        try:
            await self._get_executor().execute(sql)
        except Exception as e:
            raise BranchError(f"Failed to merge tables: {e}") from e

    async def pick(
        self,
        source_table: str,
        target_table: str,
        keys: Iterable[Any],
        on_conflict: Union[str, MergeConflictStrategy] = "skip",
    ) -> None:
        """Copy selected scalar primary keys using client-level DATA BRANCH PICK.

        Like MERGE, PICK cannot run in an explicit transaction.
        """
        if not self.client._engine:
            raise ConnectionError("Not connected to database")
        metadata, build_sql = self._prepare_pick(source_table, target_table, keys, on_conflict)
        execute = self._get_executor().execute
        try:
            result = await execute(metadata)
            await execute(build_sql(result))
        except BranchError:
            raise
        except Exception as e:
            raise BranchError(f"Failed to pick table rows: {e}") from e

    # Simplified API - Pythonic method names
    async def create(
        self,
        target: Union[str, Type],
        source: Union[str, Type],
        snapshot: Optional[str] = None,
        database: bool = False,
    ) -> None:
        """
        Create a branch (table or database) asynchronously.

        Args:
            target: Target name (string or ORM model)
            source: Source name (string or ORM model)
            snapshot: Optional snapshot name
            database: If True, create database branch; if False, create table branch
        """
        if database:
            await self.create_database_branch(str(target), str(source), snapshot)
        else:
            target_name = self._get_table_name(target)
            source_name = self._get_table_name(source)
            await self.create_table_branch(target_name, source_name, snapshot)

    async def delete(self, name: Union[str, Type], database: bool = False) -> None:
        """
        Delete a branch (table or database) asynchronously.

        Args:
            name: Branch name (string or ORM model)
            database: If True, delete database branch; if False, delete table branch
        """
        if database:
            await self.delete_database_branch(str(name))
        else:
            table_name = self._get_table_name(name)
            await self.delete_table_branch(table_name)

    async def diff(
        self,
        table: Union[str, Type],
        against: Union[str, Type],
        snapshot: Optional[str] = None,
        output: DiffOutput = DiffOutput.ROWS,
    ) -> List[Dict[str, Any]]:
        """
        Compare differences between two tables asynchronously.

        Args:
            table: First table (string or ORM model)
            against: Second table to compare against (string or ORM model)
            snapshot: Optional snapshot name
            output: Output format - ROWS for detailed differences, COUNT for count only

        Returns:
            List of differences
        """
        table_name = self._get_table_name(table)
        against_name = self._get_table_name(against)
        return await self.diff_table(table_name, against_name, snapshot, output)

    async def merge(
        self,
        source: Union[str, Type],
        target: Union[str, Type],
        on_conflict: Union[str, MergeConflictStrategy] = "skip",
    ) -> None:
        """
        Merge source table into target table asynchronously.

        Args:
            source: Source table (string or ORM model)
            target: Target table (string or ORM model)
            on_conflict: Conflict resolution strategy: 'skip' or 'accept'
        """
        source_name = self._get_table_name(source)
        target_name = self._get_table_name(target)
        await self.merge_table(source_name, target_name, on_conflict)
