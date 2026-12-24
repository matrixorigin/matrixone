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
IVF (Inverted File) index configuration utilities for MatrixOne.
"""

from typing import Any, Dict, Optional

from sqlalchemy import text
from sqlalchemy.engine import Engine


def _exec_sql_safe(connection, sql: str):
    """Execute SQL safely, bypassing bind parameter parsing when possible."""
    if hasattr(connection, 'exec_driver_sql'):
        # Escape % to %% for pymysql's format string handling
        escaped_sql = sql.replace('%', '%%')
        return connection.exec_driver_sql(escaped_sql)
    else:
        return connection.execute(text(sql))


class IVFConfig:
    """
    Configuration manager for IVF indexing in MatrixOne.

    This class provides utilities to enable/disable IVF indexing
    and configure search parameters.
    """

    def __init__(self, engine: Engine):
        """
        Initialize IVF configuration manager.

        Args:

            engine: SQLAlchemy engine connected to MatrixOne
        """
        self.engine = engine

    def enable_ivf_indexing(self) -> bool:
        """
        Enable IVF indexing in MatrixOne.

        Returns:

            True if successful, False otherwise
        """
        from ..connection_hooks import configure_pool_settings

        try:
            configure_pool_settings(self.engine, experimental_ivf_index=1)
            return True
        except Exception:
            return False

    def disable_ivf_indexing(self) -> bool:
        """
        Disable IVF indexing in MatrixOne.

        Returns:

            True if successful, False otherwise
        """
        from ..connection_hooks import configure_pool_settings

        try:
            configure_pool_settings(self.engine, experimental_ivf_index=0)
            return True
        except Exception:
            return False

    def set_probe_limit(self, limit: int) -> bool:
        """
        Set the probe limit for IVF index search.

        Args:

            limit: Number of probes to use during search

        Returns:

            True if successful, False otherwise
        """
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError('probe limit must be a positive integer')
        from ..connection_hooks import configure_pool_settings

        try:
            configure_pool_settings(self.engine, probe_limit=limit)
            return True
        except Exception:
            return False

    def get_ivf_status(self) -> Dict[str, Any]:
        """
        Get current IVF configuration status.

        Returns:

            Dictionary with current IVF settings
        """
        status = {"ivf_enabled": None, "probe_limit": None, "error": None}

        try:
            with self.engine.begin() as conn:
                # Get IVF index setting
                result = _exec_sql_safe(conn, "SHOW VARIABLES LIKE 'experimental_ivf_index'")
                try:
                    ivf_setting = result.fetchone()
                finally:
                    result.close()
                if ivf_setting:
                    from .hnsw_config import _decode_boolean_setting

                    status["ivf_enabled"] = _decode_boolean_setting(ivf_setting[1])

                # Get probe limit setting
                result = _exec_sql_safe(conn, "SHOW VARIABLES LIKE 'probe_limit'")
                try:
                    probe_setting = result.fetchone()
                finally:
                    result.close()
                if probe_setting:
                    status["probe_limit"] = int(probe_setting[1])

        except Exception as e:
            status["error"] = str(e)

        return status

    def configure_ivf(self, enabled: bool = True, probe_limit: Optional[int] = None) -> bool:
        """
        Configure IVF indexing with multiple parameters.

        Args:

            enabled: Whether to enable IVF indexing
            probe_limit: Probe limit for search (optional)

        Returns:

            True if all operations successful, False otherwise
        """
        from ..connection_hooks import configure_pool_settings

        if not isinstance(enabled, bool):
            raise TypeError('enabled must be a boolean')
        if probe_limit is not None and (
            isinstance(probe_limit, bool) or not isinstance(probe_limit, int) or probe_limit <= 0
        ):
            raise ValueError('probe limit must be a positive integer')
        settings = {'experimental_ivf_index': int(enabled)}
        if probe_limit is not None:
            settings['probe_limit'] = probe_limit
        try:
            configure_pool_settings(self.engine, **settings)
            return True
        except Exception:
            return False

    def is_ivf_supported(self) -> bool:
        """
        Check if IVF indexing is supported in the current MatrixOne instance.

        Returns:

            True if IVF is supported, False otherwise
        """
        try:
            with self.engine.begin() as conn:
                result = _exec_sql_safe(conn, "SHOW VARIABLES LIKE 'experimental_ivf_index'")
                try:
                    return result.fetchone() is not None
                finally:
                    result.close()
        except Exception:
            return False


def create_ivf_config(engine: Engine) -> IVFConfig:
    """
    Create an IVF configuration manager.

    Args:

        engine: SQLAlchemy engine connected to MatrixOne

    Returns:

        IVFConfig instance
    """
    return IVFConfig(engine)


# Convenience functions for direct use
def enable_ivf_indexing(engine: Engine) -> bool:
    """
    Enable IVF indexing.

    Args:

        engine: SQLAlchemy engine

    Returns:

        True if successful, False otherwise
    """
    config = IVFConfig(engine)
    return config.enable_ivf_indexing()


def disable_ivf_indexing(engine: Engine) -> bool:
    """
    Disable IVF indexing.

    Args:

        engine: SQLAlchemy engine

    Returns:

        True if successful, False otherwise
    """
    config = IVFConfig(engine)
    return config.disable_ivf_indexing()


def set_probe_limit(engine: Engine, limit: int) -> bool:
    """
    Set probe limit for IVF search.

    Args:

        engine: SQLAlchemy engine
        limit: Probe limit value

    Returns:

        True if successful, False otherwise
    """
    config = IVFConfig(engine)
    return config.set_probe_limit(limit)


def get_ivf_status(engine: Engine) -> Dict[str, Any]:
    """
    Get current IVF configuration status.

    Args:

        engine: SQLAlchemy engine

    Returns:

        Dictionary with current IVF settings
    """
    config = IVFConfig(engine)
    return config.get_ivf_status()
