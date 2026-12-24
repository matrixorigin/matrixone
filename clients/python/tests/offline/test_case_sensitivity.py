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
Tests for case sensitivity handling in MatrixOne SQLAlchemy extensions.
"""

import pytest
from sqlalchemy.dialects.mysql.base import MySQLDialect
from matrixone.sqlalchemy_ext import MatrixOneDialect, VectorType, Vectorf32, Vectorf64

pytestmark = pytest.mark.vector

class TestCaseSensitivity:

    @pytest.mark.parametrize("precision", ["f32", "f64", "bf16", "f16", "f8", "f4", "int8", "uint8"])
    def test_vector_reflection(self, monkeypatch, precision):
        name = "Vec" + precision.upper()
        columns = [{"type": s} for s in (name, f" {name}(1) ", f"{name} ( 65535 )", "INTEGER")]
        monkeypatch.setattr(MySQLDialect, "get_columns", lambda *args, **kwargs: columns)
        reflected = MatrixOneDialect().get_columns(None, "docs")
        for col, dimension in zip(reflected, (None, 1, 65535)):
            assert isinstance(col["type"], VectorType)
            assert (col["type"].precision, col["type"].dimension) == (precision, dimension)
        assert reflected[-1]["type"] == "INTEGER"

    def test_vector_type_compiler_case_handling(self):
        """Test that the compiler handles case properly."""
        from matrixone.sqlalchemy_ext.dialect import MatrixOneCompiler

        # Create a compiler instance
        compiler = MatrixOneCompiler(MatrixOneDialect(), None)

        # Test vector type compilation
        vector_type = Vectorf32(dimension=128)
        result = compiler.visit_user_defined_type(vector_type)
        assert result == "vecf32(128)"

        vector_type = Vectorf64(dimension=256)
        result = compiler.visit_user_defined_type(vector_type)
        assert result == "vecf64(256)"

    def test_sql_generation_case_consistency(self):
        """Test that SQL generation produces consistent case."""
        from sqlalchemy import MetaData
        from sqlalchemy.schema import CreateTable
        from matrixone.sqlalchemy_ext import VectorTableBuilder

        metadata = MetaData()

        # Create table with vector columns
        builder = VectorTableBuilder("case_test_table", metadata)
        builder.add_int_column("id", primary_key=True)
        builder.add_vecf32_column("embedding_32", dimension=128)
        builder.add_vecf64_column("embedding_64", dimension=256)

        table = builder.build()

        # Generate SQL using MatrixOne dialect
        from matrixone.sqlalchemy_ext import MatrixOneDialect

        create_sql = str(CreateTable(table).compile(dialect=MatrixOneDialect(), compile_kwargs={"literal_binds": True}))

        # Check that vector types are in lowercase
        assert "vecf32(128)" in create_sql
        assert "vecf64(256)" in create_sql
        assert "VECF32" not in create_sql
        assert "VECF64" not in create_sql
