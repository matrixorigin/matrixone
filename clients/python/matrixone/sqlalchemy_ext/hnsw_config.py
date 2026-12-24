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
HNSW index configuration management for MatrixOne.

This module provides utilities for managing HNSW index configuration
in MatrixOne, including enabling/disabling HNSW indexing and setting
search parameters.
"""

from typing import Optional

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine


def _decode_boolean_setting(value):
    if isinstance(value, bytes):
        value = value.decode('ascii')
    value = str(value).strip().lower()
    if value in ('1', 'on', 'true'):
        return True
    if value in ('0', 'off', 'false'):
        return False
    raise ValueError('Unrecognized server boolean setting: %r' % value)


def _exec_sql_safe(connection, sql: str):
    """Execute SQL safely, bypassing bind parameter parsing when possible."""
    if hasattr(connection, 'exec_driver_sql'):
        # Escape % to %% for pymysql's format string handling
        escaped_sql = sql.replace('%', '%%')
        return connection.exec_driver_sql(escaped_sql)
    else:
        return connection.execute(text(sql))


class HNSWConfig:
    """
    Configuration manager for HNSW indexing in MatrixOne.

    Provides methods to enable/disable HNSW indexing and manage
    HNSW-specific parameters.
    """

    def __init__(self, engine: Engine):
        """
        Initialize HNSWConfig.

        Args:

            engine: SQLAlchemy engine instance
        """
        self.engine = engine

    def enable_hnsw_indexing(self, connection: Optional[Connection] = None) -> bool:
        """
        Enable HNSW indexing in MatrixOne.

        Args:

            connection: Optional existing database connection

        Returns:

            bool: True if successful, False otherwise
        """
        from ..connection_hooks import configure_pool_settings

        try:
            if connection is not None:
                _exec_sql_safe(connection, 'SET experimental_hnsw_index = 1').close()
            else:
                configure_pool_settings(self.engine, experimental_hnsw_index=1)
            return True
        except Exception:
            return False

    def disable_hnsw_indexing(self, connection: Optional[Connection] = None) -> bool:
        """
        Disable HNSW indexing in MatrixOne.

        Args:

            connection: Optional existing database connection

        Returns:

            bool: True if successful, False otherwise
        """
        from ..connection_hooks import configure_pool_settings

        try:
            if connection is not None:
                _exec_sql_safe(connection, 'SET experimental_hnsw_index = 0').close()
            else:
                configure_pool_settings(self.engine, experimental_hnsw_index=0)
            return True
        except Exception:
            return False

    def get_hnsw_status(self, connection: Optional[Connection] = None) -> Optional[bool]:
        """
        Get the current HNSW indexing status.

        Args:

            connection: Optional existing database connection

        Returns:

            bool: True if HNSW indexing is enabled, False if disabled, None if error
        """
        try:
            if connection is not None:
                return self._read_status(connection)
            with self.engine.begin() as conn:
                return self._read_status(conn)
        except Exception as e:
            print(f"Failed to get HNSW status: {e}")
            return None

    @staticmethod
    def _read_status(connection: Connection) -> Optional[bool]:
        result = _exec_sql_safe(connection, "SHOW VARIABLES LIKE 'experimental_hnsw_index'")
        try:
            row = result.fetchone()
            return _decode_boolean_setting(row[1]) if row else None
        finally:
            result.close()


def create_hnsw_config(engine: Engine) -> HNSWConfig:
    """
    Create an HNSWConfig instance.

    Args:

        engine: SQLAlchemy engine instance

    Returns:

        HNSWConfig instance
    """
    return HNSWConfig(engine)


def enable_hnsw_indexing(engine: Engine, connection: Optional[Connection] = None) -> bool:
    """
    Enable HNSW indexing in MatrixOne.

    Args:

        engine: SQLAlchemy engine instance
        connection: Optional existing database connection

    Returns:

        bool: True if successful, False otherwise
    """
    config = create_hnsw_config(engine)
    return config.enable_hnsw_indexing(connection)


def disable_hnsw_indexing(engine: Engine, connection: Optional[Connection] = None) -> bool:
    """
    Disable HNSW indexing in MatrixOne.

    Args:

        engine: SQLAlchemy engine instance
        connection: Optional existing database connection

    Returns:

        bool: True if successful, False otherwise
    """
    config = create_hnsw_config(engine)
    return config.disable_hnsw_indexing(connection)


def get_hnsw_status(engine: Engine, connection: Optional[Connection] = None) -> Optional[bool]:
    """
    Get the current HNSW indexing status.

    Args:

        engine: SQLAlchemy engine instance
        connection: Optional existing database connection

    Returns:

        bool: True if HNSW indexing is enabled, False if disabled, None if error
    """
    config = create_hnsw_config(engine)
    return config.get_hnsw_status(connection)
