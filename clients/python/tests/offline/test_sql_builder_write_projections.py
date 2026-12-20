# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

import pytest

from matrixone.sql_builder import MatrixOneSQLBuilder


@pytest.mark.parametrize("operation", ["insert", "update", "delete"])
@pytest.mark.parametrize("projection", ["select", "select_all", "add_vector_distance"])
def test_select_projection_cannot_retarget_a_pending_write(operation, projection):
    builder = MatrixOneSQLBuilder()
    if operation == "insert":
        builder.insert_into("archive").values(id=3, marked=1)
    elif operation == "update":
        builder.update("archive").set(marked=1).where_eq("id", 2)
    else:
        builder.delete_from("archive").where_eq("id", 2)

    original = builder.build()
    preview = builder.clone()
    with pytest.raises(ValueError, match=rf"{operation.upper()}.*reset"):
        if projection == "select":
            preview.select(["id"], "marked")
        elif projection == "select_all":
            preview.select_all()
        else:
            preview.add_vector_distance("embedding", [0, 1])

    assert preview.build() == original
    assert preview.reset().select("id").select("marked").from_table("items").build() == (
        "SELECT id, marked FROM items",
        [],
    )
    assert builder.build() == original
