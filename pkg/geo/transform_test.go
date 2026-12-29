// Copyright 2021 - 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package geo

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSwapXYNestedGeometry(t *testing.T) {
	// Use a nested collection with every multi-geometry family, a polygon
	// hole, and an empty member. Asymmetric coordinates make an accidentally
	// unswapped component observable.
	const input = "GEOMETRYCOLLECTION(MULTIPOINT(1 2,-3 4),MULTILINESTRING((5 6,7 8),(9 10,11 12)),GEOMETRYCOLLECTION(MULTIPOLYGON(((0 0,6 0,6 4,0 4,0 0),(1 1,1 2,3 2,3 1,1 1))),POINT EMPTY))"
	const expected = "GEOMETRYCOLLECTION(MULTIPOINT(2 1,4 -3),MULTILINESTRING((6 5,8 7),(10 9,12 11)),GEOMETRYCOLLECTION(MULTIPOLYGON(((0 0,0 6,4 6,4 0,0 0),(1 1,2 1,2 3,1 3,1 1))),POINT EMPTY))"

	original := wkt(t, input)
	swapped := SwapXY(original)
	require.Equal(t, wkt(t, expected), swapped)
	require.Equal(t, wkt(t, input), original)
	require.Equal(t, original, SwapXY(swapped))

	// The API promises a copy, so changing mutable parts of the result
	// cannot modify the input, including nested polygon rings.
	result := swapped.(GeometryCollection)
	result.Geometries[0].(MultiPoint).Points[0].X = 99
	result.Geometries[1].(MultiLineString).Lines[1].Points[0].Y = 98
	nested := result.Geometries[2].(GeometryCollection)
	nested.Geometries[0].(MultiPolygon).Polygons[0].Rings[1][1].X = 97
	nested.Geometries[1] = Point{X: 96, Y: 95}
	require.Equal(t, wkt(t, input), original)
}
