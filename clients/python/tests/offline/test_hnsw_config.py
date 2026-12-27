"""Offline HNSW status result-lifetime contracts."""
from contextlib import contextmanager

import pytest

from matrixone.sqlalchemy_ext.hnsw_config import get_hnsw_status


class Result:
    def __init__(self, connection, row):
        self.connection = connection
        self.row = row
        self.closed = False

    def fetchone(self):
        assert self.connection.active, "result read after connection released"
        if isinstance(self.row, Exception):
            raise self.row
        return self.row

    def close(self):
        assert self.connection.active, "result closed after connection released"
        self.closed = True


class Connection:
    def __init__(self, row):
        self.active = True
        self.result = Result(self, row)

    def exec_driver_sql(self, sql):
        assert self.active
        assert sql == "SHOW VARIABLES LIKE 'experimental_hnsw_index'"
        return self.result


class Engine:
    def __init__(self, conn):
        self.conn = conn
        self.entered = False

    @contextmanager
    def begin(self):
        self.entered = True
        try:
            yield self.conn
        finally:
            self.conn.active = False


@pytest.mark.parametrize("owned", [True, False])
@pytest.mark.parametrize("row,expected", [
    (("experimental_hnsw_index", "ON"), True),
    (("experimental_hnsw_index", b"0"), False),
    (None, None),
    (("experimental_hnsw_index", "unknown"), None),
    (RuntimeError("fetch failed"), None),
])
def test_get_hnsw_status_consumes_and_closes_result_before_releasing(owned, row, expected):
    conn = Connection(row)
    engine = Engine(conn)
    assert get_hnsw_status(engine, None if owned else conn) is expected
    assert conn.result.closed
    assert engine.entered is owned
    assert conn.active is not owned
