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
MatrixOne Metadata Operations

This module provides metadata scanning capabilities for MatrixOne tables,
allowing users to analyze table statistics, column information, and data distribution.
"""

from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Optional, Union

from sqlalchemy.engine import Result
from ._sql_literals import sql_literal


class MetadataColumn(Enum):
    """Enumeration of available metadata columns"""

    COL_NAME = "col_name"
    OBJECT_NAME = "object_name"
    IS_HIDDEN = "is_hidden"
    OBJ_LOC = "obj_loc"
    CREATE_TS = "create_ts"
    DELETE_TS = "delete_ts"
    ROWS_CNT = "rows_cnt"
    NULL_CNT = "null_cnt"
    COMPRESS_SIZE = "compress_size"
    ORIGIN_SIZE = "origin_size"
    MIN = "min"
    MAX = "max"
    SUM = "sum"


def _metadata_boolean(value):
    if value is None:
        return False
    if isinstance(value, (bool, int)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.lower() in ('true', 'false', '0', '1'):
        return value.lower() in ('true', '1')
    raise ValueError('Unexpected metadata boolean representation')


@dataclass
class MetadataRow:
    """Structured representation of a metadata scan row"""

    col_name: str
    object_name: str
    is_hidden: bool
    obj_loc: str
    create_ts: str
    delete_ts: str
    rows_cnt: int
    null_cnt: int
    compress_size: int
    origin_size: int
    min: Optional[Any] = None
    max: Optional[Any] = None
    sum: Optional[Any] = None

    @classmethod
    def from_sqlalchemy_row(cls, row) -> "MetadataRow":
        """Create MetadataRow from SQLAlchemy Row object"""
        return cls(
            col_name=row._mapping['col_name'],
            object_name=row._mapping['object_name'],
            is_hidden=_metadata_boolean(row._mapping['is_hidden']),
            obj_loc=row._mapping['obj_loc'],
            create_ts=row._mapping['create_ts'],
            delete_ts=row._mapping['delete_ts'],
            rows_cnt=row._mapping['rows_cnt'],
            null_cnt=row._mapping['null_cnt'],
            compress_size=row._mapping['compress_size'],
            origin_size=row._mapping['origin_size'],
            min=row._mapping.get('min'),
            max=row._mapping.get('max'),
            sum=row._mapping.get('sum'),
        )


class BaseMetadataManager:
    """
    Base metadata manager with shared SQL building logic.
    Uses executor pattern to support both Client and Session contexts.
    """

    def __init__(self, client, executor=None):
        """
        Initialize base metadata manager.

        Args:
            client: MatrixOne client instance
            executor: Optional executor (Session). If None, uses client directly
        """
        self.client = client
        self.executor = executor if executor is not None else client

    def _get_executor(self):
        """Get the executor for SQL execution"""
        return self.executor

    def _build_metadata_scan_sql(
        self,
        dbname: str,
        tablename: str,
        is_tombstone: Optional[bool] = None,
        indexname: Optional[str] = None,
        distinct_object_name: Optional[bool] = None,
        source_column: Optional[str] = None,
        *,
        counts_only: bool = False,
    ) -> str:
        """
        Build metadata_scan SQL query.

        Args:

            dbname: Database name
            tablename: Table name
            is_tombstone: Optional tombstone flag (True or False)
            indexname: Optional index name

        Returns:

            SQL query string
        """
        # Build the metadata_scan SQL query based on MatrixOne syntax
        if is_tombstone and indexname:
            # Format: "db_name.table_name.?index_name.#"
            table_ref = f"{dbname}.{tablename}.?{indexname}.#"
        elif is_tombstone:
            # Format: "db_name.table_name.#"
            table_ref = f"{dbname}.{tablename}.#"
        elif indexname:
            # Format: "db_name.table_name.?index_name"
            table_ref = f"{dbname}.{tablename}.?{indexname}"
        else:
            # Format: "db_name.table_name"
            table_ref = f"{dbname}.{tablename}"

        if source_column is not None and (not isinstance(source_column, str) or not source_column):
            raise ValueError('source_column must be a nonempty column name')
        column_param = sql_literal(source_column if source_column is not None else '*')
        table_token = sql_literal(table_ref)

        # Build the SQL query
        if distinct_object_name:
            return f"SELECT DISTINCT object_name FROM metadata_scan({table_token}, {column_param}) g"
        projection = 'object_name, col_name, rows_cnt, null_cnt' if counts_only else '*'
        return f"SELECT {projection} FROM metadata_scan({table_token}, {column_param}) g"

    @staticmethod
    def _scan_columns(columns, distinct_object_name):
        if isinstance(columns, (str, MetadataColumn)) and columns != '*':
            columns = [columns]
        if columns and columns != '*':
            columns = [MetadataColumn(column).value for column in columns]
        if distinct_object_name and columns is not None:
            if columns != ['object_name']:
                raise ValueError('distinct_object_name permits only columns=["object_name"] or columns=None')
        return columns

    @staticmethod
    def _needs_column_statistics(columns, source_column, distinct):
        if source_column is not None or distinct or columns is None:
            return False
        if columns == '*' or columns == []:
            return True
        return any(column in ('min', 'max', 'sum') for column in columns)

    def _column_scan_sql(self, rows, dbname, tablename, is_tombstone, indexname):
        names = dict.fromkeys(row._mapping['col_name'] for row in rows)
        return [
            self._build_metadata_scan_sql(dbname, tablename, is_tombstone, indexname, source_column=name)
            for name in names
        ]

    @staticmethod
    def _object_rows(rows):
        """Wildcard sizes are per object; null counts are per-column null cells."""
        objects = {}
        common = ('rows_cnt', 'origin_size', 'compress_size', 'create_ts', 'delete_ts')
        for row in rows:
            values = row._mapping
            name = values['object_name']
            if name not in objects:
                objects[name] = dict(values)
            else:
                item = objects[name]
                if any(item.get(key) != values.get(key) for key in common):
                    raise ValueError('Inconsistent wildcard metadata for object ' + str(name))
                item['null_cnt'] = item.get('null_cnt', 0) + values.get('null_cnt', 0)
        return list(objects.values())

    def _process_scan_result(
        self, result: Result, columns: Optional[Union[List[Union[MetadataColumn, str]], str]] = None
    ) -> Union[Result, List[MetadataRow], List[Dict[str, Any]]]:
        """
        Process scan result based on columns parameter.

        Args:

            result: SQLAlchemy Result object
            columns: Optional list of columns to return

        Returns:

            Processed result based on columns parameter
        """
        # If columns are specified, return structured results
        if columns is not None:
            if columns == "*" or (isinstance(columns, list) and len(columns) == 0):
                # Return all columns as structured data
                return [MetadataRow.from_sqlalchemy_row(row) for row in result.fetchall()]
            else:
                # Return only specified columns as structured data
                rows = []
                for row in result.fetchall():
                    metadata_row = MetadataRow.from_sqlalchemy_row(row)
                    rows.append({name: getattr(metadata_row, name) for name in columns})
                return rows

        # Return raw SQLAlchemy Result
        return result

    def _format_size(self, size_bytes: int) -> str:
        """
        Format size in bytes to human-readable format.

        Args:

            size_bytes: Size in bytes

        Returns:

            Formatted size string (e.g., "1.5 MB", "500 KB")
        """
        if size_bytes == 0:
            return "0 B"

        units = ['B', 'KB', 'MB', 'GB', 'TB']
        unit_index = 0
        size = float(size_bytes)

        while size >= 1024 and unit_index < len(units) - 1:
            size /= 1024
            unit_index += 1

        # Format to 2 decimal places maximum
        if size == int(size):
            return f"{int(size)} {units[unit_index]}"
        else:
            return f"{size:.2f} {units[unit_index]}".rstrip('0').rstrip('.')

    def _prepare_stats_queries(
        self,
        dbname: str,
        tablename: str,
        is_tombstone: Optional[bool] = None,
        indexname: Optional[str] = None,
        include_tombstone: bool = False,
        include_indexes: Optional[List[str]] = None,
    ) -> List[tuple]:
        """
        Prepare scans for brief and detailed statistics without ambiguous result keys.

        Returns:
            List of (query_key, sql) tuples
        """
        queries = []

        # Main table query
        table_sql = self._build_metadata_scan_sql(dbname, tablename, is_tombstone, indexname)
        queries.append((tablename, table_sql))

        # Tombstone query
        if include_tombstone:
            tombstone_sql = self._build_metadata_scan_sql(dbname, tablename, is_tombstone=True)
            queries.append(("tombstone", tombstone_sql))

        # Index queries
        if include_indexes:
            for index_name in include_indexes:
                index_sql = self._build_metadata_scan_sql(dbname, tablename, indexname=index_name)
                queries.append((index_name, index_sql))

        # Repeating a scan is harmless, but distinct sources cannot share a result key.
        scans = {}
        for key, sql in queries:
            if key in scans and scans[key] != sql:
                raise ValueError(f"Ambiguous statistics key {key!r}. Request these sources separately.")
            scans[key] = sql

        return queries

    def _process_brief_stats_result(self, rows) -> Dict[str, Any]:
        """
        Process rows into brief statistics.

        Args:
            rows: Fetched rows from query result

        Returns:
            Dictionary with aggregated statistics
        """
        if not rows:
            return {}

        return self._summarize_objects(self._object_rows(rows))

    def _summarize_objects(self, objects):
        total_objects = len(objects)
        total_original_size = sum(row.get('origin_size', 0) for row in objects)
        total_compress_size = sum(row.get('compress_size', 0) for row in objects)
        total_row_cnt = sum(row.get('rows_cnt', 0) for row in objects)
        total_null_cnt = 0
        for row in objects:
            count = row.get('null_cnt', 0)
            if count is None:
                total_null_cnt = None
                break
            total_null_cnt += count

        return {
            "total_objects": total_objects,
            "original_size": self._format_size(total_original_size),
            "compress_size": self._format_size(total_compress_size),
            "row_cnt": total_row_cnt,
            "null_cnt": total_null_cnt,
        }

    def _process_detail_stats_result(self, rows) -> List[Dict[str, Any]]:
        """
        Process rows into detailed statistics.

        Args:
            rows: Fetched rows from query result

        Returns:
            List of detailed statistics dictionaries
        """
        details = []
        for row in self._object_rows(rows):
            details.append(
                {
                    "object_name": row['object_name'],
                    "create_ts": row['create_ts'],
                    "delete_ts": row['delete_ts'],
                    "row_cnt": row.get('rows_cnt', 0),
                    "null_cnt": row.get('null_cnt', 0),
                    "original_size": self._format_size(row.get('origin_size', 0)),
                    "compress_size": self._format_size(row.get('compress_size', 0)),
                }
            )
        return details


class MetadataManager(BaseMetadataManager):
    """
    Synchronous metadata manager for MatrixOne table metadata operations.

    This class provides comprehensive metadata scanning capabilities for analyzing
    table statistics, column information, data distribution, and storage details.
    It enables deep introspection of table structure and performance characteristics.

    Key Features:

    - **Metadata scanning**: Access detailed table and column metadata
    - **Column statistics**: Row counts, null counts, min/max values, sums
    - **Storage analysis**: Compression ratios, object sizes, data distribution
    - **Index metadata**: Scan index-specific metadata
    - **Tombstone inspection**: Analyze deleted data objects
    - **Performance insights**: Identify storage hotspots and optimization opportunities
    - **Transaction-aware**: Full integration with transaction contexts

    Executor Pattern:

    - If executor is None, uses self.client.execute (default client-level executor)
    - If executor is provided (e.g., session), uses executor.execute (transaction-aware)
    - All operations can participate in transactions when used via session

    Available Metadata Columns:

    - **COL_NAME**: Column name
    - **OBJECT_NAME**: Object/block name in storage
    - **IS_HIDDEN**: Whether object is hidden
    - **OBJ_LOC**: Object storage location
    - **CREATE_TS**: Creation timestamp
    - **DELETE_TS**: Deletion timestamp (for tombstones)
    - **ROWS_CNT**: Number of rows in the object
    - **NULL_CNT**: Number of null values
    - **COMPRESS_SIZE**: Compressed storage size
    - **ORIGIN_SIZE**: Original uncompressed size
    - **MIN**: Minimum value in column
    - **MAX**: Maximum value in column
    - **SUM**: Sum of values (for numeric columns)

    Usage Examples::

        from matrixone import Client
        from matrixone.metadata import MetadataColumn

        client = Client(host='localhost', port=6001, user='root', password='111', database='test')

        # Basic metadata scan (returns SQLAlchemy Result)
        result = client.metadata.scan('test_db', 'users')
        for row in result:
            print(f"Column: {row.col_name}, Rows: {row.rows_cnt}")

        # Scan specific columns with structured output
        rows = client.metadata.scan(
            'test_db', 'users',
            columns=[MetadataColumn.COL_NAME, MetadataColumn.ROWS_CNT, MetadataColumn.NULL_CNT]
        )
        for row in rows:
            print(f"{row['col_name']}: {row['rows_cnt']} rows, {row['null_cnt']} nulls")

        # Get all structured metadata
        metadata_rows = client.metadata.scan('test_db', 'users', columns='*')
        for row in metadata_rows:
            print(f"{row.col_name}: {row.rows_cnt} rows")

        # Scan index metadata
        index_result = client.metadata.scan(
            'test_db', 'users',
            indexname='idx_email'
        )

        # Scan tombstone (deleted) objects
        tombstone_result = client.metadata.scan(
            'test_db', 'users',
            is_tombstone=True
        )

        # Get table statistics summary
        stats = client.metadata.get_table_stats('test_db', 'users')
        print(f"Total rows: {stats['total_rows']}")
        print(f"Total size: {stats['total_size']}")
        print(f"Compression ratio: {stats['compression_ratio']}")

        # Get detailed statistics with indexes and tombstones
        detailed_stats = client.metadata.get_table_stats(
            'test_db', 'users',
            include_indexes=['idx_email', 'idx_name'],
            include_tombstone=True
        )
        print(f"Table data: {detailed_stats['table']}")
        print(f"Tombstone data: {detailed_stats['tombstone']}")
        for idx in detailed_stats['indexes']:
            print(f"Index {idx['name']}: {idx['size']}")

        # Using within a transaction
        with client.session() as session:
            # Scan metadata within transaction context
            result = session.metadata.scan('test_db', 'users')

    Use Cases:

    - **Performance analysis**: Identify tables with high null counts or poor compression
    - **Storage optimization**: Analyze object distribution and compression ratios
    - **Data quality**: Check for null values and data distribution
    - **Index analysis**: Evaluate index size and effectiveness
    - **Tombstone management**: Monitor deleted data objects
    - **Capacity planning**: Track table growth and storage usage

    See Also:

        - Client.create_table: For creating tables
        - VectorManager: For vector-specific metadata operations
        - LoadDataManager: For bulk data loading
    """

    def scan(
        self,
        dbname: str,
        tablename: str,
        is_tombstone: Optional[bool] = None,
        indexname: Optional[str] = None,
        columns: Optional[Union[List[Union[MetadataColumn, str]], str]] = None,
        distinct_object_name: Optional[bool] = None,
        source_column: Optional[str] = None,
    ) -> Union[Result, List[MetadataRow]]:
        """
        Scan table metadata using metadata_scan function.

        Args:

            dbname: Database name
            tablename: Table name
            is_tombstone: Optional tombstone flag (True or False)
            indexname: Optional index name
            columns: Optional list of columns to return. Can be MetadataColumn enum values or strings.
                If None, returns all columns as SQLAlchemy Result. If specified, returns List of MetadataRow.
            distinct_object_name: Optional flag to return distinct object names only.

        Returns:
            - If columns is None: SQLAlchemy Result object
            - If columns is specified: List of MetadataRow

        Example::

            # Scan all columns of a table (returns SQLAlchemy Result)
            result = client.metadata.scan("test_db", "users")

            # Scan specific column
            result = client.metadata.scan("test_db", "users", indexname="id")

            # Scan with tombstone filter
            result = client.metadata.scan("test_db", "users", is_tombstone=False)

            # Scan tombstone objects
            result = client.metadata.scan("test_db", "users", is_tombstone=True)

            # Scan specific index
            result = client.metadata.scan("test_db", "users", indexname="idx_name")

            # Get structured results with specific columns
            from matrixone.metadata import MetadataColumn
            rows = client.metadata.scan("test_db", "users",
                                         columns=[MetadataColumn.COL_NAME,
                                                  MetadataColumn.ROWS_CNT])
            for row in rows:
                print(f"Column: {row.col_name}, Rows: {row.rows_cnt}")

            # Get all structured results
            rows = client.metadata.scan("test_db", "users", columns="*")
        """
        columns = self._scan_columns(columns, distinct_object_name)
        # Build SQL query
        sql = self._build_metadata_scan_sql(
            dbname, tablename, is_tombstone, indexname, distinct_object_name, source_column
        )

        # Execute the query using executor
        result = self._get_executor().execute(sql)
        if self._needs_column_statistics(columns, source_column, distinct_object_name):
            rows = result.fetchall()
            if not rows:
                return []
            projected = []
            for sql in self._column_scan_sql(rows, dbname, tablename, is_tombstone, indexname):
                result = self._get_executor().execute(sql)
                projected.extend(self._process_scan_result(result, columns))
            return projected

        # Process result based on columns parameter
        if distinct_object_name and columns is not None:
            return [{'object_name': row[0]} for row in result.fetchall()]
        return self._process_scan_result(result, columns)

    def _diagnostic_objects(self, dbname, tablename, *, is_tombstone=False, indexname=None, count_nulls=True):
        """Read object sizes from the wildcard scan and NULL cells from named columns."""
        rows = self.scan(dbname, tablename, is_tombstone=is_tombstone, indexname=indexname).fetchall()
        objects = self._object_rows(rows)
        if not objects:
            return []

        # Ordinary wildcard scans can report zero NULLs without reading column
        # metadata. Named scans, in turn, report column sizes, not object sizes.
        # The second metadata_scan argument has no escape for the wildcard.
        # A literal '*' column cannot be addressed, even on a one-column table.
        if not count_nulls or any(row._mapping['col_name'] == '*' for row in rows):
            for obj in objects:
                obj['null_cnt'] = None
            return objects

        pending = {}
        for row in rows:
            values = row._mapping
            key = (values['object_name'], values['col_name'])
            if key in pending:
                raise ValueError(f'Duplicate object column in metadata scan: {key}')
            pending[key] = values['rows_cnt']
        del rows

        by_name = {obj['object_name']: obj for obj in objects}
        for obj in objects:
            obj['null_cnt'] = 0
        # Bound UNION size on wide tables without a round trip per column.
        batch_size = 32
        names = list(dict.fromkeys(column for _, column in pending))
        for start in range(0, len(names), batch_size):
            sql = ' UNION ALL '.join(
                self._build_metadata_scan_sql(
                    dbname, tablename, is_tombstone, indexname, source_column=name, counts_only=True
                )
                for name in names[start : start + batch_size]
            )
            for row in self._get_executor().execute(sql).fetchall():
                values = row._mapping
                key = (values['object_name'], values['col_name'])
                if key not in pending or pending.pop(key) != values['rows_cnt']:
                    raise ValueError(f'Metadata changed during statistics scan: {key}')
                by_name[key[0]]['null_cnt'] += values['null_cnt']
        if pending:
            raise ValueError(f'Missing object column during statistics scan: {next(iter(pending))}')
        return objects

    def get_table_brief_stats(
        self,
        dbname: str,
        tablename: str,
        is_tombstone: Optional[bool] = None,
        indexname: Optional[str] = None,
        include_tombstone: bool = False,
        include_indexes: Optional[List[str]] = None,
    ) -> Dict[str, Dict[str, Any]]:
        """
        Get brief statistics for a table, tombstone, and indexes.

        Args:

            dbname: Database name
            tablename: Table name
            is_tombstone: Optional tombstone flag (True or False)
            indexname: Optional index name
            include_tombstone: Whether to include tombstone statistics
            include_indexes: List of index names to include

        Returns:

            Dictionary with brief statistics for table, tombstone, and indexes

        Raises:
            ValueError: If different sources would share the same result key.
        """
        queries = self._prepare_stats_queries(
            dbname, tablename, is_tombstone, indexname, include_tombstone, include_indexes
        )

        result = {}
        for key, sql in queries:
            query_result = self._get_executor().execute(sql)
            rows = query_result.fetchall()
            stats = self._process_brief_stats_result(rows)
            if stats:
                result[key] = stats

        return result

    def get_table_detail_stats(
        self,
        dbname: str,
        tablename: str,
        is_tombstone: Optional[bool] = None,
        indexname: Optional[str] = None,
        include_tombstone: bool = False,
        include_indexes: Optional[List[str]] = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """
        Get detailed statistics for a table, tombstone, and indexes.

        Args:

            dbname: Database name
            tablename: Table name
            is_tombstone: Optional tombstone flag (True or False)
            indexname: Optional index name
            include_tombstone: Whether to include tombstone statistics
            include_indexes: List of index names to include

        Returns:

            Dictionary with detailed statistics for table, tombstone, and indexes

        Raises:
            ValueError: If different sources would share the same result key.
        """
        queries = self._prepare_stats_queries(
            dbname, tablename, is_tombstone, indexname, include_tombstone, include_indexes
        )

        result = {}
        for key, sql in queries:
            query_result = self._get_executor().execute(sql)
            rows = query_result.fetchall()
            details = self._process_detail_stats_result(rows)
            if details:
                result[key] = details

        return result


class AsyncMetadataManager(BaseMetadataManager):
    """
    Asynchronous metadata manager for MatrixOne table metadata operations.

    Provides the same comprehensive metadata scanning functionality as MetadataManager
    but with full async/await support for non-blocking I/O operations. Ideal for
    high-concurrency applications requiring metadata analysis.

    Key Features:

    - **Non-blocking operations**: All metadata operations use async/await
    - **Async metadata scanning**: Asynchronously access table and column metadata
    - **Concurrent analysis**: Scan multiple tables concurrently
    - **Async statistics**: Get table statistics without blocking
    - **Transaction-aware**: Full integration with async transaction contexts
    - **Executor pattern**: Works with both async client and async session

    Executor Pattern:

    - If executor is None, uses self.client.execute (default async client-level executor)
    - If executor is provided (e.g., async session), uses executor.execute (async transaction-aware)
    - All operations are non-blocking and use async/await
    - Enables concurrent metadata operations

    Usage Examples::

        from matrixone import AsyncClient
        from matrixone.metadata import MetadataColumn
        import asyncio

        async def main():
            client = AsyncClient()
            await client.connect(host='localhost', port=6001, user='root', password='111', database='test')

            # Basic async metadata scan
            result = await client.metadata.scan('test_db', 'users')
            async for row in result:
                print(f"Column: {row.col_name}, Rows: {row.rows_cnt}")

            # Scan specific columns with structured output
            rows = await client.metadata.scan(
                'test_db', 'users',
                columns=[MetadataColumn.COL_NAME, MetadataColumn.ROWS_CNT]
            )
            for row in rows:
                print(f"{row['col_name']}: {row['rows_cnt']} rows")

            # Get async table statistics
            stats = await client.metadata.get_table_stats('test_db', 'users')
            print(f"Total rows: {stats['total_rows']}")
            print(f"Compression ratio: {stats['compression_ratio']}")

            # Concurrent metadata scanning of multiple tables
            results = await asyncio.gather(
                client.metadata.scan('test_db', 'users'),
                client.metadata.scan('test_db', 'orders'),
                client.metadata.scan('test_db', 'products')
            )

            # Concurrent statistics for multiple tables
            stats_list = await asyncio.gather(
                client.metadata.get_table_stats('test_db', 'users'),
                client.metadata.get_table_stats('test_db', 'orders'),
                client.metadata.get_table_stats('test_db', 'products')
            )
            for table_stats in stats_list:
                print(f"Table: {table_stats['total_rows']} rows")

            # Scan index metadata asynchronously
            index_result = await client.metadata.scan(
                'test_db', 'users',
                indexname='idx_email'
            )

            # Using within async transaction
            async with client.session() as session:
                result = await session.metadata.scan('test_db', 'users')
                stats = await session.metadata.get_table_stats('test_db', 'orders')

            await client.disconnect()

        asyncio.run(main())

    Use Cases:

    - **Async performance monitoring**: Non-blocking metadata collection
    - **Concurrent analysis**: Analyze multiple tables simultaneously
    - **Real-time dashboards**: Update table statistics without blocking
    - **High-throughput applications**: Metadata operations in async web servers
    - **Batch metadata collection**: Gather stats from many tables efficiently

    See Also:

        - AsyncClient: For async database operations
        - AsyncSession: For async transaction management
        - MetadataManager: For synchronous metadata operations
    """

    async def scan(
        self,
        dbname: str,
        tablename: str,
        is_tombstone: Optional[bool] = None,
        indexname: Optional[str] = None,
        columns: Optional[Union[List[Union[MetadataColumn, str]], str]] = None,
        distinct_object_name: Optional[bool] = None,
        source_column: Optional[str] = None,
    ) -> Union[Result, List[MetadataRow]]:
        """
        Scan table metadata using metadata_scan function (async).

        Args:

            dbname: Database name
            tablename: Table name
            is_tombstone: Optional tombstone flag (True or False)
            indexname: Optional index name
            columns: Optional list of columns to return

        Returns:
            SQLAlchemy Result object

        Example::

            # Scan all columns of a table
            result = await client.metadata.scan("test_db", "users")

            # Scan specific column
            result = await client.metadata.scan("test_db", "users", indexname="id")

            # Scan with tombstone filter
            result = await client.metadata.scan("test_db", "users", is_tombstone=False)

            # Scan tombstone objects
            result = await client.metadata.scan("test_db", "users", is_tombstone=True)

            # Scan specific index
            result = await client.metadata.scan("test_db", "users", indexname="idx_name")
        """
        columns = self._scan_columns(columns, distinct_object_name)
        # Build SQL query
        sql = self._build_metadata_scan_sql(
            dbname, tablename, is_tombstone, indexname, distinct_object_name, source_column
        )

        # Execute the query using executor
        result = await self._get_executor().execute(sql)
        if self._needs_column_statistics(columns, source_column, distinct_object_name):
            rows = result.fetchall()
            if not rows:
                return []
            projected = []
            for sql in self._column_scan_sql(rows, dbname, tablename, is_tombstone, indexname):
                result = await self._get_executor().execute(sql)
                projected.extend(self._process_scan_result(result, columns))
            return projected

        # Process result based on columns parameter
        if distinct_object_name and columns is not None:
            return [{'object_name': row[0]} for row in result.fetchall()]
        return self._process_scan_result(result, columns)

    async def get_table_brief_stats(
        self,
        dbname: str,
        tablename: str,
        is_tombstone: Optional[bool] = None,
        indexname: Optional[str] = None,
        include_tombstone: bool = False,
        include_indexes: Optional[List[str]] = None,
    ) -> Dict[str, Dict[str, Any]]:
        """
        Get brief statistics for a table, tombstone, and indexes (async).

        Args:

            dbname: Database name
            tablename: Table name
            is_tombstone: Optional tombstone flag (True or False)
            indexname: Optional index name
            include_tombstone: Whether to include tombstone statistics
            include_indexes: List of index names to include

        Returns:

            Dictionary with brief statistics for table, tombstone, and indexes

        Raises:
            ValueError: If different sources would share the same result key.
        """
        queries = self._prepare_stats_queries(
            dbname, tablename, is_tombstone, indexname, include_tombstone, include_indexes
        )

        result = {}
        for key, sql in queries:
            query_result = await self._get_executor().execute(sql)
            rows = query_result.fetchall()
            stats = self._process_brief_stats_result(rows)
            if stats:
                result[key] = stats

        return result

    async def get_table_detail_stats(
        self,
        dbname: str,
        tablename: str,
        is_tombstone: Optional[bool] = None,
        indexname: Optional[str] = None,
        include_tombstone: bool = False,
        include_indexes: Optional[List[str]] = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """
        Get detailed statistics for a table, tombstone, and indexes (async).

        Args:

            dbname: Database name
            tablename: Table name
            is_tombstone: Optional tombstone flag (True or False)
            indexname: Optional index name
            include_tombstone: Whether to include tombstone statistics
            include_indexes: List of index names to include

        Returns:

            Dictionary with detailed statistics for table, tombstone, and indexes

        Raises:
            ValueError: If different sources would share the same result key.
        """
        queries = self._prepare_stats_queries(
            dbname, tablename, is_tombstone, indexname, include_tombstone, include_indexes
        )

        result = {}
        for key, sql in queries:
            query_result = await self._get_executor().execute(sql)
            rows = query_result.fetchall()
            details = self._process_detail_stats_result(rows)
            if details:
                result[key] = details

        return result
