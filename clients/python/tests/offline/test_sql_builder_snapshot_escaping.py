# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

import pytest

from matrixone.sql_builder import MatrixOneSQLBuilder


@pytest.mark.parametrize(
    "snapshot, expected",
    [
        ("daily_snapshot", "'daily_snapshot'"),
        ("release'1", "'release''1'"),
        ("s' OR '1'='1' -- ", "'s'' OR ''1''=''1'' -- '"),
    ],
)
def test_snapshot_name_is_rendered_as_a_safe_string_token(snapshot, expected):
    sql, params = MatrixOneSQLBuilder().select_all().from_table("records", snapshot=snapshot).build()

    assert sql == f"SELECT * FROM records{{snapshot = {expected}}}"
    assert params == []


@pytest.mark.parametrize("snapshot", ["snapshot\\name", "snapshot\x00name"])
def test_snapshot_name_rejects_sql_mode_dependent_characters(snapshot):
    builder = MatrixOneSQLBuilder().select_all().from_table("records", snapshot=snapshot)

    with pytest.raises(ValueError, match="Snapshot string tokens require text without NUL or backslashes"):
        builder.build()


@pytest.mark.parametrize("operation", ["insert", "update", "delete"])
def test_snapshot_builder_cannot_render_live_writes(operation):
    source = MatrixOneSQLBuilder().from_table("records", snapshot="daily_snapshot")
    write = source.clone()
    if operation == "insert":
        write.insert_into("records").values(id=1)
    elif operation == "update":
        write.update("records").set(value=2).where_eq("id", 1)
    else:
        write.delete_from("records").where_eq("id", 1)

    with pytest.raises(ValueError, match="Snapshot queries are read-only"):
        write.build()
    with pytest.raises(ValueError, match="Snapshot queries are read-only"):
        write.build_with_parameter_substitution()

    assert source.build() == ("SELECT * FROM records{snapshot = 'daily_snapshot'}", [])
    assert write.reset().delete_from("records").where_eq("id", 1).build() == (
        "DELETE FROM records WHERE id = ?",
        [1],
    )
