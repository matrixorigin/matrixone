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
Offline tests for VectorType SQLAlchemy integration.
"""

import numpy as np
import pytest
import sqlalchemy as sa

from matrixone.sqlalchemy_ext import VectorType, Vectorf32, Vectorf64, VectorTypeDecorator
from matrixone.sqlalchemy_ext.dialect import MatrixOneDialect

pytestmark = pytest.mark.vector


@pytest.mark.parametrize(
    'vector_type,expected',
    [(VectorType, 'vecf32(3)'), (Vectorf32, 'vecf32(3)'), (Vectorf64, 'vecf64(3)'), (VectorTypeDecorator, 'TEXT')],
)
def test_vector_dimension(vector_type, expected):
    class DisplayInt(int):
        def __format__(self, spec):
            return '99'

    assert vector_type().dimension is None
    dialect = MatrixOneDialect()
    for dimension in (np.int64(3), np.uint32(3), DisplayInt(3)):
        vector = vector_type(dimension)
        assert type(vector.dimension) is int and vector.dimension == 3
        column = sa.schema.CreateColumn(sa.Column('v', vector))
        assert str(column.compile(dialect=dialect)) == f'v {expected}'

    for dimension in (0, -1, np.int64(-1), 1.5, np.float64(3), True, False, np.bool_(True), '2'):
        with pytest.raises(ValueError, match='positive integer'):
            vector_type(dimension)


class TestVectorType:
    """Test VectorType functionality."""

    def test_vector_type_creation(self):
        """Test VectorType creation with different parameters."""
        # Test with dimension
        vec_type = VectorType(dimension=128, precision="f32")
        assert vec_type.dimension == 128
        assert vec_type.precision == "f32"

        # Test without dimension
        vec_type_no_dim = VectorType(precision="f64")
        assert vec_type_no_dim.dimension is None
        assert vec_type_no_dim.precision == "f64"

    def test_vector_type_column_spec(self):
        """Test VectorType column specification."""
        # Test with dimension
        vec_type = VectorType(dimension=64, precision="f32")
        spec = vec_type.get_col_spec()
        assert spec == "vecf32(64)"

        # Test without dimension
        vec_type_no_dim = VectorType(precision="f64")
        spec = vec_type_no_dim.get_col_spec()
        assert spec == "vecf64"

    def test_vector_type_bind_processor(self):
        """Test VectorType bind processor."""
        vec_type = VectorType(dimension=3, precision="f32")
        processor = vec_type.bind_processor(None)

        # Test with list
        result = processor([1.0, 2.0, 3.0])
        assert result == "[1.0,2.0,3.0]"

        # Test with string
        result = processor("[1.0,2.0,3.0]")
        assert result == "[1.0,2.0,3.0]"

        # Test with None
        result = processor(None)
        assert result is None

    def test_vector_type_result_processor(self):
        """Test VectorType result processor."""
        vec_type = VectorType(dimension=3, precision="f32")
        processor = vec_type.result_processor(None, None)

        # Test with vector string
        result = processor("[1.0,2.0,3.0]")
        assert result == [1.0, 2.0, 3.0]

        # Test with empty vector
        result = processor("[]")
        assert result == []

        # Test with None
        result = processor(None)
        assert result is None

    def test_vectorf32_convenience_class(self):
        """Test Vectorf32 convenience class."""
        vec32 = Vectorf32(dimension=64)
        assert vec32.dimension == 64
        assert vec32.precision == "f32"

        spec = vec32.get_col_spec()
        assert spec == "vecf32(64)"

    def test_vectorf64_convenience_class(self):
        """Test Vectorf64 convenience class."""
        vec64 = Vectorf64(dimension=128)
        assert vec64.dimension == 128
        assert vec64.precision == "f64"

        spec = vec64.get_col_spec()
        assert spec == "vecf64(128)"

    def test_vector_type_decorator(self):
        """Test VectorTypeDecorator functionality."""
        decorator = VectorTypeDecorator(dimension=256, precision="f32")
        assert decorator.dimension == 256
        assert decorator.precision == "f32"

    def test_vector_type_decorator_bind_processing(self):
        """Test VectorTypeDecorator bind parameter processing."""
        decorator = VectorTypeDecorator(dimension=3, precision="f32")

        # Test with list
        result = decorator.process_bind_param([1.0, 2.0, 3.0], None)
        assert result == "[1.0,2.0,3.0]"

        # Test with string
        result = decorator.process_bind_param("[1.0,2.0,3.0]", None)
        assert result == "[1.0,2.0,3.0]"

        # Test with None
        result = decorator.process_bind_param(None, None)
        assert result is None

    def test_vector_type_decorator_result_processing(self):
        """Test VectorTypeDecorator result processing."""
        decorator = VectorTypeDecorator(dimension=3, precision="f32")

        # Test with vector string
        result = decorator.process_result_value("[1.0,2.0,3.0]", None)
        assert result == [1.0, 2.0, 3.0]

        # Test with empty vector
        result = decorator.process_result_value("[]", None)
        assert result == []

        # Test with None
        result = decorator.process_result_value(None, None)
        assert result is None

    def test_vector_type_repr(self):
        """Test VectorType string representation."""
        # Test with dimension
        vec_type = VectorType(dimension=128, precision="f32")
        repr_str = repr(vec_type)
        assert "VectorType" in repr_str
        assert "dimension=128" in repr_str
        assert "precision='f32'" in repr_str

        # Test without dimension
        vec_type_no_dim = VectorType(precision="f64")
        repr_str = repr(vec_type_no_dim)
        assert "VectorType" in repr_str
        assert "precision='f64'" in repr_str

    def test_vector_type_decorator_repr(self):
        """Test VectorTypeDecorator string representation."""
        # Test with dimension
        decorator = VectorTypeDecorator(dimension=256, precision="f32")
        repr_str = repr(decorator)
        assert "VectorTypeDecorator" in repr_str
        assert "dimension=256" in repr_str
        assert "precision='f32'" in repr_str

        # Test without dimension
        decorator_no_dim = VectorTypeDecorator(precision="f64")
        repr_str = repr(decorator_no_dim)
        assert "VectorTypeDecorator" in repr_str
        assert "precision='f64'" in repr_str


@pytest.mark.parametrize('query', [[1.0, 0.0], '[1.0,0.0]'])
@pytest.mark.parametrize('api', ['column', 'function'])
@pytest.mark.parametrize(
    'metric,threshold,top_two,within',
    [
        ('l2', 1.0, [1, 6], [1]),
        ('cosine', 1.0, [1, 5], [1, 2, 5, 6]),
        ('inner_product', -1.0, [5, 2], [2, 5]),
    ],
)
def test_vector_similarity_order_and_strict_threshold(query, api, metric, threshold, top_two, within):
    import json
    import math

    from sqlalchemy import Column, Integer, MetaData, Table, create_engine, select

    from matrixone.sqlalchemy_ext import create_vector_column, most_similar, within_distance

    table = Table(
        'similarity_examples',
        MetaData(),
        Column('id', Integer, primary_key=True),
        create_vector_column(2, name='embedding'),
    )
    vectors = [[1, 0], [2, 1], [-3, 0], [0, 2], [10, 0], [1, 1]]

    def distance(left, right, kind):
        a, b = json.loads(left), json.loads(right)
        dot = sum(x * y for x, y in zip(a, b))
        if kind == 'l2':
            return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b)))
        if kind == 'cosine':
            return 1 - dot / math.sqrt(sum(x * x for x in a) * sum(y * y for y in b))
        # MatrixOne's inner-product distance is the negative dot product.
        return -dot

    engine = create_engine('sqlite://')
    try:
        with engine.begin() as connection:
            # The callbacks model the documented numeric distance functions;
            # real SQLAlchemy binds, ORDER BY, LIMIT and WHERE execute in SQLite.
            driver = connection.connection
            driver.create_function('l2_distance', 2, lambda a, b: distance(a, b, 'l2'))
            driver.create_function('cosine_distance', 2, lambda a, b: distance(a, b, 'cosine'))
            driver.create_function('inner_product', 2, lambda a, b: distance(a, b, 'inner_product'))
            table.create(connection)
            connection.execute(table.insert(), [{'id': i, 'embedding': value} for i, value in enumerate(vectors, 1)])

            embedding = table.c.embedding
            if api == 'column':
                order = embedding.most_similar(query, distance_type=metric)
                predicate = embedding.within_distance(query, threshold, distance_type=metric)
            else:
                order = most_similar(embedding, query, distance_type=metric)
                predicate = within_distance(embedding, query, threshold, distance_type=metric)

            ranked = connection.execute(select(table.c.id).order_by(order, table.c.id).limit(2)).scalars().all()
            accepted = connection.execute(select(table.c.id).where(predicate).order_by(table.c.id)).scalars().all()
            assert (ranked, accepted) == (top_two, within)
    finally:
        engine.dispose()
