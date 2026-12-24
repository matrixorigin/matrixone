# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

import sqlite3
from contextlib import closing

import pytest

from matrixone.sql_builder import MatrixOneSQLBuilder


def test_new_update_does_not_write_assignments_from_another_table():
    builder = MatrixOneSQLBuilder().update("archive").set(marked=1).where_eq("id", 2)
    original = builder.clone()
    sql, params = builder.update("items").set(price=10).set(label="new").build()

    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE items(id INTEGER, marked INTEGER, price INTEGER, label TEXT)")
        db.executemany("INSERT INTO items VALUES (?, 0, 5, 'old')", [(1,), (2,)])
        db.execute(sql, params)
        assert db.execute("SELECT * FROM items ORDER BY id").fetchall() == [
            (1, 0, 5, "old"),
            (2, 0, 10, "new"),
        ]

    assert original.build() == ("UPDATE archive SET marked = ? WHERE id = ?", [1, 2])


def test_restarting_update_on_same_table_requires_new_assignments():
    builder = MatrixOneSQLBuilder().update("items").set(marked=1).where_eq("id", 2)
    builder.build()
    with pytest.raises(ValueError, match="No SET clauses"):
        builder.update("items").build_with_parameter_substitution()
