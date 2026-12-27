"""Case-insensitive result materialization through Pinecone query entry points."""
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from matrixone.exceptions import QueryError
from matrixone.search_vector_index import PineconeCompatibleIndex


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("vector_column", ["Embedding", "embedding", "EMBEDDING"])
@pytest.mark.parametrize("include_values", [False, True])
async def test_pinecone_query_accepts_physical_column_casing(asynchronous, vector_column, include_values):
    db = sqlite3.connect(":memory:")
    try:
        db.execute('CREATE TABLE items ("ItemId" INTEGER, "Embedding" TEXT, "Distance" TEXT, "_distance_0" INTEGER)')
        db.execute('INSERT INTO items VALUES (?, ?, ?, ?)', (7, "[1.0, 2.0]", "near", 9))
        schema = SimpleNamespace(rows=[
            ("ItemId", "int", "NO", "PRI"),
            ("Embedding", "vecf32(2)", "YES", ""),
            ("Distance", "varchar", "YES", ""),
            ("_distance_0", "int", "YES", ""),
        ])

        def similarity_search(table_name, **kwargs):
            projection = ", ".join(kwargs["select_columns"])
            result = db.execute(f"SELECT {projection}, 0.25 AS distance FROM items")
            return [dict(zip((col[0] for col in result.description), row)) for row in result.fetchall()]

        result_fn = AsyncMock(side_effect=similarity_search) if asynchronous else Mock(side_effect=similarity_search)
        client = SimpleNamespace(
            execute=AsyncMock(return_value=schema) if asynchronous else Mock(return_value=schema),
            vector_ops=SimpleNamespace(similarity_search=result_fn),
        )
        index = PineconeCompatibleIndex(client, "items", vector_column)
        info = index._parse_index_info("CREATE TABLE items (Embedding vecf32(2), KEY idx USING ivfflat (Embedding))")
        if asynchronous:
            index._get_index_info_async = AsyncMock(return_value=info)
            response = await index.query_async([1.0, 2.0], include_values=include_values)
        else:
            index._get_index_info = Mock(return_value=info)
            response = index.query([1.0, 2.0], include_values=include_values)

        assert len(response.matches) == 1
        match = response.matches[0]
        assert match.id == "7"
        assert match.score == 0.25
        assert match.metadata == {"Distance": "near", "_distance_0": 9}
        assert match.values == ([1.0, 2.0] if include_values else None)
    finally:
        db.close()


def test_ambiguous_response_labels_fail_instead_of_overwriting():
    index = PineconeCompatibleIndex(Mock(), "items", "Embedding")
    row = {"ItemId": 7, "itemid": 8, "distance": 0.25}
    with pytest.raises(QueryError, match="Ambiguous vector response column names"):
        index._materialize_matches([row], "ItemId", {"ItemId": "ItemId"}, {"dimensions": 2}, "")
