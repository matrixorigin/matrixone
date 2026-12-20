# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

import sqlite3
from contextlib import closing

import pytest

from matrixone.sql_builder import MatrixOneSQLBuilder


@pytest.mark.parametrize("predicate", ["where_in", "where_nin"])
@pytest.mark.parametrize(
    "invalid", [None, False, 0, "", "12", b"", b"12", bytearray(b"12"), memoryview(b"12"), {}, {12: True}]
)
def test_invalid_membership_does_not_change_delete(predicate, invalid):
    builder = MatrixOneSQLBuilder().delete_from("records").where_eq("tenant", 7)
    with pytest.raises(TypeError):
        getattr(builder, predicate)("id", invalid)
    assert builder.build() == ("DELETE FROM records WHERE tenant = ?", [7])


@pytest.mark.parametrize("predicate, condition", [("where_in", "1=0"), ("where_nin", "1=1")])
@pytest.mark.parametrize("make_values", [list, tuple, iter])
def test_empty_membership_uses_constant_predicate(predicate, condition, make_values):
    builder = MatrixOneSQLBuilder().select_all().from_table("records")
    getattr(builder, predicate)("id", make_values([]))
    assert builder.build() == (f"SELECT * FROM records WHERE {condition}", [])


@pytest.mark.parametrize("predicate, remaining", [("where_in", [2, 13]), ("where_nin", [1, 12, 13])])
@pytest.mark.parametrize("make_values", [list, tuple, iter])
def test_membership_binds_values_once_in_order(predicate, remaining, make_values):
    builder = MatrixOneSQLBuilder().delete_from("records").where_eq("tenant", 7)
    getattr(builder, predicate)("id", make_values([12, 1]))
    sql, params = builder.where_gt("id", 0).build()
    assert params == [7, 12, 1, 0]

    with closing(sqlite3.connect(":memory:")) as connection:
        connection.execute("CREATE TABLE records(id INT, tenant INT)")
        connection.execute("INSERT INTO records VALUES (1, 7), (2, 7), (12, 7), (13, 8)")
        connection.execute(sql, params)
        assert [row[0] for row in connection.execute("SELECT id FROM records ORDER BY id")] == remaining


@pytest.mark.parametrize("predicate", ["where_in", "where_nin"])
def test_interrupted_membership_leaves_update_unchanged(predicate):
    def interrupted():
        yield 12
        raise RuntimeError("missing page")

    builder = MatrixOneSQLBuilder().update("records").set(marked=1).where_eq("tenant", 7)
    with pytest.raises(RuntimeError, match="missing page"):
        getattr(builder, predicate)("id", interrupted())
    assert builder.build() == ("UPDATE records SET marked = ? WHERE tenant = ?", [1, 7])
