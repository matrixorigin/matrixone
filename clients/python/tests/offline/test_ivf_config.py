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
Offline tests for IVF configuration functionality.
"""

import pytest
from unittest.mock import Mock, patch, patch
from sqlalchemy import text

from matrixone.sqlalchemy_ext import (
    IVFConfig,
    create_ivf_config,
    enable_ivf_indexing,
    disable_ivf_indexing,
    set_probe_limit,
    get_ivf_status,
)


class TestIVFConfigOffline:
    """Test IVF configuration functionality using mocks."""

    def _create_mock_engine_with_conn(self, mock_conn):
        """Helper to create a mock engine with connection."""
        # Ensure mock_conn has exec_driver_sql if not already set
        # This allows individual tests to customize the mock before calling this helper
        if not hasattr(mock_conn, 'exec_driver_sql') or mock_conn.exec_driver_sql is None:
            mock_conn.exec_driver_sql = Mock(return_value=Mock(returns_rows=False, rowcount=0))

        mock_engine = Mock()
        mock_context = Mock()
        mock_context.__enter__ = Mock(return_value=mock_conn)
        mock_context.__exit__ = Mock(return_value=None)
        mock_engine.begin.return_value = mock_context
        return mock_engine

    def test_ivf_config_creation(self):
        """Test creating IVF configuration manager."""
        mock_engine = Mock()
        config = IVFConfig(mock_engine)

        assert config.engine == mock_engine

    def test_create_ivf_config_helper(self):
        """Test create_ivf_config helper function."""
        mock_engine = Mock()
        config = create_ivf_config(mock_engine)

        assert isinstance(config, IVFConfig)
        assert config.engine == mock_engine

    def test_enable_ivf_indexing(self):
        """Test enabling IVF indexing."""
        engine = Mock()
        with patch('matrixone.connection_hooks.configure_pool_settings') as configure:
            assert IVFConfig(engine).enable_ivf_indexing() is True
            configure.assert_called_once_with(engine, experimental_ivf_index=1)

    def test_disable_ivf_indexing(self):
        """Test disabling IVF indexing."""
        engine = Mock()
        with patch('matrixone.connection_hooks.configure_pool_settings') as configure:
            assert IVFConfig(engine).disable_ivf_indexing() is True
            configure.assert_called_once_with(engine, experimental_ivf_index=0)

    def test_set_probe_limit(self):
        """Test setting probe limit."""
        engine = Mock()
        with patch('matrixone.connection_hooks.configure_pool_settings') as configure:
            assert IVFConfig(engine).set_probe_limit(5) is True
            configure.assert_called_once_with(engine, probe_limit=5)

    def test_configure_ivf(self):
        """Test configuring IVF with multiple parameters."""
        engine = Mock()
        with patch('matrixone.connection_hooks.configure_pool_settings') as configure:
            assert IVFConfig(engine).configure_ivf(enabled=True, probe_limit=3) is True
            configure.assert_called_once_with(engine, experimental_ivf_index=1, probe_limit=3)

    def test_get_ivf_status(self):
        """Test getting IVF status."""
        mock_conn = Mock()
        mock_engine = self._create_mock_engine_with_conn(mock_conn)

        # Mock the SHOW VARIABLES results
        mock_result1 = Mock()
        mock_result1.fetchone.return_value = ("experimental_ivf_index", "1")
        mock_result2 = Mock()
        mock_result2.fetchone.return_value = ("probe_limit", "5")

        mock_conn.exec_driver_sql.side_effect = [mock_result1, mock_result2]

        config = IVFConfig(mock_engine)
        status = config.get_ivf_status()

        assert status["ivf_enabled"] is True
        assert status["probe_limit"] == 5
        assert status["error"] is None

    @pytest.mark.parametrize("row,expected", [
        (None, False),
        (("experimental_ivf_index", "0"), True),
        (("experimental_ivf_index", "1"), True),
    ])
    def test_is_ivf_supported(self, row, expected):
        """Test checking if IVF is supported."""
        mock_conn = Mock()
        mock_engine = self._create_mock_engine_with_conn(mock_conn)

        cursor = mock_conn.exec_driver_sql.return_value
        cursor.fetchone.return_value = row
        config = IVFConfig(mock_engine)
        result = config.is_ivf_supported()

        assert result is expected
        cursor.close.assert_called_once_with()
        # Check that execute was called with the correct SQL
        mock_conn.exec_driver_sql.assert_called_once()
        call_args = mock_conn.exec_driver_sql.call_args[0][0]
        assert call_args == "SHOW VARIABLES LIKE 'experimental_ivf_index'"

    def test_is_ivf_supported_fetch_failure(self):
        mock_conn = Mock()
        mock_engine = self._create_mock_engine_with_conn(mock_conn)
        cursor = mock_conn.exec_driver_sql.return_value
        cursor.fetchone.side_effect = RuntimeError("read failed")

        assert IVFConfig(mock_engine).is_ivf_supported() is False
        cursor.close.assert_called_once_with()

    def test_is_ivf_supported_failure(self):
        """Test checking if IVF is supported when it fails."""
        mock_engine = Mock()
        mock_engine.begin.side_effect = Exception("Not supported")

        config = IVFConfig(mock_engine)
        result = config.is_ivf_supported()

        assert result is False

    def test_enable_ivf_indexing_failure(self):
        """Test enabling IVF indexing when it fails."""
        mock_engine = Mock()
        mock_engine.begin.side_effect = Exception("Connection failed")

        config = IVFConfig(mock_engine)
        result = config.enable_ivf_indexing()

        assert result is False

    def test_disable_ivf_indexing_failure(self):
        """Test disabling IVF indexing when it fails."""
        mock_engine = Mock()
        mock_engine.begin.side_effect = Exception("Connection failed")

        config = IVFConfig(mock_engine)
        result = config.disable_ivf_indexing()

        assert result is False

    def test_set_probe_limit_failure(self):
        """Test setting probe limit when it fails."""
        mock_engine = Mock()
        mock_engine.begin.side_effect = Exception("Connection failed")

        config = IVFConfig(mock_engine)
        result = config.set_probe_limit(5)

        assert result is False

    def test_get_ivf_status_with_error(self):
        """Test getting IVF status when there's an error."""
        mock_engine = Mock()
        mock_engine.begin.side_effect = Exception("Connection failed")

        config = IVFConfig(mock_engine)
        status = config.get_ivf_status()

        assert status["ivf_enabled"] is None
        assert status["probe_limit"] is None
        assert status["error"] == "Connection failed"

    def test_configure_ivf_partial_failure(self):
        """Test configuring IVF when some operations fail."""
        # Actual partial SET + recovery is exercised through QueuePool in
        # contracts/test_pool_settings.py. This wrapper preserves False.
        with patch('matrixone.connection_hooks.configure_pool_settings', side_effect=RuntimeError('rejected')):
            assert IVFConfig(Mock()).configure_ivf(enabled=True, probe_limit=3) is False

    def test_convenience_functions(self):
        """Test convenience functions."""
        engine = Mock()
        with patch('matrixone.connection_hooks.configure_pool_settings') as configure:
            assert enable_ivf_indexing(engine)
            configure.assert_called_with(engine, experimental_ivf_index=1)
            assert disable_ivf_indexing(engine)
            configure.assert_called_with(engine, experimental_ivf_index=0)
            assert set_probe_limit(engine, 10)
            configure.assert_called_with(engine, probe_limit=10)
        connection = Mock()
        engine = self._create_mock_engine_with_conn(connection)
        enabled, probes = Mock(), Mock()
        enabled.fetchone.return_value = ('experimental_ivf_index', '0')
        probes.fetchone.return_value = ('probe_limit', '10')
        connection.exec_driver_sql.side_effect = [enabled, probes]
        assert get_ivf_status(engine)['probe_limit'] == 10


@pytest.mark.parametrize(
    "enabled,probe,expected_enabled,expected_probe,expected_error,expected_queries",
    [
        ("on", "5", True, 5, None, 2),
        ("off", "9", False, 9, None, 2),
        (None, None, None, None, None, 2),
        ("unknown", "5", None, None, "Unrecognized server boolean setting", 1),
        ("on", "unknown", True, None, "invalid literal for int", 2),
    ],
)
def test_ivf_status_closes_each_result_before_next_query(
    enabled, probe, expected_enabled, expected_probe, expected_error, expected_queries
):
    from contextlib import contextmanager
    from types import SimpleNamespace

    from sqlalchemy import create_engine

    engine = create_engine("sqlite://")
    results = []
    statements = {
        "SHOW VARIABLES LIKE 'experimental_ivf_index'": ("experimental_ivf_index", enabled),
        "SHOW VARIABLES LIKE 'probe_limit'": ("probe_limit", probe),
    }

    @contextmanager
    def begin():
        with engine.begin() as connection:
            def execute(sql):
                # Model a driver that requires the previous cursor to be
                # closed before issuing the next statement. Use real
                # SQLAlchemy CursorResults for the fixture rows/lifecycle.
                if results and not results[-1].closed:
                    raise RuntimeError("previous status cursor still open")
                key, value = statements[sql]
                query = "SELECT ?, ?" if value is not None else "SELECT ?, ? WHERE 0"
                result = connection.exec_driver_sql(query, (key, value))
                results.append(result)
                return result

            yield SimpleNamespace(exec_driver_sql=execute)

    try:
        status = IVFConfig(SimpleNamespace(begin=begin)).get_ivf_status()
        assert status["ivf_enabled"] is expected_enabled
        assert status["probe_limit"] == expected_probe
        if expected_error is None:
            assert status["error"] is None
        else:
            assert expected_error in status["error"]
        assert len(results) == expected_queries
        assert all(result.closed for result in results)
    finally:
        engine.dispose()


@pytest.mark.parametrize("fail_query", [0, 1])
def test_ivf_status_closes_result_after_fetch_failure(fail_query):
    from unittest.mock import MagicMock

    engine = MagicMock()
    connection = engine.begin.return_value.__enter__.return_value
    enabled, probe = Mock(), Mock()
    enabled.fetchone.return_value = ("experimental_ivf_index", "on")
    probe.fetchone.return_value = ("probe_limit", "5")
    results = [enabled, probe]
    results[fail_query].fetchone.side_effect = RuntimeError("status read failed")
    connection.exec_driver_sql.side_effect = results

    status = IVFConfig(engine).get_ivf_status()
    assert status["error"] == "status read failed"
    assert status["ivf_enabled"] is (True if fail_query == 1 else None)
    assert status["probe_limit"] is None
    for result in results[:fail_query + 1]:
        result.close.assert_called_once_with()
    for result in results[fail_query + 1:]:
        result.close.assert_not_called()
