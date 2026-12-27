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
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

const delta = 1e-9

func TestCartesianArea(t *testing.T) {
	cases := []struct {
		wkt  string
		want float64
	}{
		{"POLYGON((0 0,4 0,4 4,0 4,0 0))", 16},
		{"POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))", 96},
		{"MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((10 10,13 10,13 10,10 13,10 10)))", 4 + 4.5},
		{"POINT(1 2)", 0},
		{"LINESTRING(0 0,1 1)", 0},
		{"GEOMETRYCOLLECTION(POLYGON((0 0,2 0,2 2,0 2,0 0)),POINT(9 9))", 4},
	}
	for _, c := range cases {
		require.InDelta(t, c.want, CartesianArea(mustParse(t, c.wkt)), delta, c.wkt)
	}
}

func TestCartesianLength(t *testing.T) {
	cases := []struct {
		wkt  string
		want float64
	}{
		{"LINESTRING(0 0,3 4)", 5},
		{"LINESTRING(0 0,3 0,3 4)", 7},
		{"MULTILINESTRING((0 0,0 1),(0 0,1 0))", 2},
		{"POINT(1 1)", 0},
		{"POLYGON((0 0,1 0,1 1,0 1,0 0))", 0},
	}
	for _, c := range cases {
		require.InDelta(t, c.want, CartesianLength(mustParse(t, c.wkt)), delta, c.wkt)
	}
}

func TestCartesianPerimeter(t *testing.T) {
	require.InDelta(t, 16.0, CartesianPerimeter(mustParse(t, "POLYGON((0 0,4 0,4 4,0 4,0 0))")), delta)
	require.InDelta(t, 0.0, CartesianPerimeter(mustParse(t, "LINESTRING(0 0,1 1)")), delta)
}

func TestEnvelope(t *testing.T) {
	bb, ok := Envelope(mustParse(t, "LINESTRING(1 2,3 4,0 5)"))
	require.True(t, ok)
	require.Equal(t, BBox{MinX: 0, MinY: 2, MaxX: 3, MaxY: 5}, bb)

	_, ok = Envelope(mustParse(t, "LINESTRING EMPTY"))
	require.False(t, ok)
}

func TestCartesianDistance(t *testing.T) {
	cases := []struct {
		a, b string
		want float64
	}{
		{"POINT(0 0)", "POINT(3 4)", 5},
		{"POINT(0 0)", "LINESTRING(1 0,1 1)", 1},
		{"LINESTRING(0 0,0 1)", "LINESTRING(2 0,2 1)", 2},
		{"POINT(5 5)", "POLYGON((0 0,10 0,10 10,0 10,0 0))", 0}, // inside
		{"POLYGON((0 0,2 0,2 2,0 2,0 0))", "POLYGON((5 0,7 0,7 2,5 2,5 0))", 3},
		{"LINESTRING(0 0,2 2)", "LINESTRING(0 2,2 0)", 0}, // crossing
	}
	for _, c := range cases {
		d, ok := CartesianDistance(mustParse(t, c.a), mustParse(t, c.b))
		require.True(t, ok)
		require.InDelta(t, c.want, d, delta, "%s <-> %s", c.a, c.b)
	}

	_, ok := CartesianDistance(mustParse(t, "POINT EMPTY"), mustParse(t, "POINT(0 0)"))
	require.False(t, ok)
}

func TestPointInPolygon(t *testing.T) {
	p := mustParse(t, "POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))").(Polygon)
	require.Equal(t, 1, PointInPolygon(Coord{5, 5}, p))   // interior
	require.Equal(t, 0, PointInPolygon(Coord{0, 5}, p))   // on boundary
	require.Equal(t, -1, PointInPolygon(Coord{20, 5}, p)) // exterior
	require.Equal(t, -1, PointInPolygon(Coord{3, 3}, p))  // inside the hole
}

func TestSegmentsIntersect(t *testing.T) {
	require.True(t, SegmentsIntersect(Coord{0, 0}, Coord{2, 2}, Coord{0, 2}, Coord{2, 0}))  // cross
	require.True(t, SegmentsIntersect(Coord{0, 0}, Coord{1, 1}, Coord{1, 1}, Coord{2, 0}))  // touch endpoint
	require.True(t, SegmentsIntersect(Coord{0, 0}, Coord{4, 0}, Coord{2, 0}, Coord{6, 0}))  // collinear overlap
	require.False(t, SegmentsIntersect(Coord{0, 0}, Coord{1, 0}, Coord{0, 1}, Coord{1, 1})) // parallel
	require.False(t, SegmentsIntersect(Coord{0, 0}, Coord{1, 0}, Coord{2, 0}, Coord{3, 0})) // collinear disjoint
}

func TestCentroid(t *testing.T) {
	cases := []struct {
		wkt    string
		wx, wy float64
	}{
		{"POLYGON((0 0,2 0,2 2,0 2,0 0))", 1, 1},
		{"POINT(3 4)", 3, 4},
		{"MULTIPOINT(0 0,2 0,2 2,0 2)", 1, 1},
		{"LINESTRING(0 0,2 0)", 1, 0},
		// Areal dominates the point in a mixed collection.
		{"GEOMETRYCOLLECTION(POLYGON((0 0,2 0,2 2,0 2,0 0)),POINT(100 100))", 1, 1},
	}
	for _, c := range cases {
		got, ok := Centroid(mustParse(t, c.wkt))
		require.True(t, ok, c.wkt)
		require.InDelta(t, c.wx, got.X, delta, c.wkt)
		require.InDelta(t, c.wy, got.Y, delta, c.wkt)
	}

	_, ok := Centroid(mustParse(t, "POINT EMPTY"))
	require.False(t, ok)
}

func TestLineIsSimple(t *testing.T) {
	require.True(t, LineIsSimple([]Coord{{0, 0}, {1, 1}, {2, 2}}))
	require.True(t, LineIsSimple([]Coord{{0, 0}, {1, 0}, {1, 1}, {0, 1}, {0, 0}})) // closed ring
	require.False(t, LineIsSimple([]Coord{{0, 0}, {2, 2}, {2, 0}, {0, 2}}))        // self-crossing
	require.False(t, LineIsSimple([]Coord{{0, 0}, {2, 0}, {1, 0}, {3, 0}}))        // collinear backtrack
}

func TestCartesianAreaAndCentroidTranslatedRings(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset float64
	}{{"origin", 0}, {"positive", 1e8}, {"negative", -1e8}, {"far", 1e9}} {
		t.Run(tc.name, func(t *testing.T) {
			o := tc.offset
			square := func(start, size float64) []Coord {
				lo, hi := o+start, o+start+size
				return []Coord{{lo, lo}, {hi, lo}, {hi, hi}, {lo, hi}, {lo, lo}}
			}
			reverse := func(r []Coord) []Coord {
				p := append([]Coord(nil), r...)
				for i, j := 0, len(p)-1; i < j; i, j = i+1, j-1 {
					p[i], p[j] = p[j], p[i]
				}
				return p
			}
			unit := square(0, 1)
			for _, shape := range []struct {
				name         string
				rings        [][]Coord
				area, center float64
			}{
				{"unit", [][]Coord{unit}, 1, o + 0.5},
				{"unit reversed", [][]Coord{reverse(unit)}, 1, o + 0.5},
				{"hole", [][]Coord{square(0, 4), reverse(square(1, 2))}, 12, o + 2},
			} {
				t.Run(shape.name, func(t *testing.T) {
					g := Polygon{Rings: shape.rings}
					require.InDelta(t, shape.area, CartesianArea(g), delta)
					got, ok := Centroid(g)
					require.True(t, ok)
					require.InDelta(t, shape.center, got.X, delta)
					require.InDelta(t, shape.center, got.Y, delta)
				})
			}
		})
	}
}

func TestSegmentDistanceAcrossScales(t *testing.T) {
	for _, tc := range []struct {
		a, b, c Coord
		want    float64
	}{
		{Coord{1e16, 0}, Coord{1, 0}, Coord{0.25, 0}, 0.75},
		{Coord{}, Coord{1e120, 0}, Coord{5e119, 1e200}, 1e200},
		{Coord{}, Coord{1e160, 0}, Coord{5e159, 2}, 2},
		{Coord{}, Coord{1e-200, 0}, Coord{5e-201, 1e-201}, 1e-201},
		{Coord{-1e16, -1e16}, Coord{1e16, 1e16}, Coord{0, 1}, 0.7071067811865476},
		{Coord{-1e308, -1e308}, Coord{1e308, 1e308}, Coord{0, 1}, 0.7071067811865476},
		{Coord{-1e308, 0}, Coord{1e308, 0}, Coord{0, 2}, 2},
	} {
		for _, ends := range [][]Coord{{tc.a, tc.b}, {tc.b, tc.a}} {
			d, ok := CartesianDistance(Point{X: tc.c.X, Y: tc.c.Y}, LineString{Points: ends})
			require.True(t, ok)
			require.InEpsilon(t, tc.want, d, 1e-14)
			line := LineString{Points: []Coord{ends[0], tc.c, ends[1]}}
			require.Equal(t, line, Simplify(line, tc.want/2))
		}
	}
}

func TestParallelSegmentsWithOverflowingSpan(t *testing.T) {
	a := LineString{Points: []Coord{{-1e308, 0}, {1e308, 0}}}
	b := LineString{Points: []Coord{{-1e308, 2}, {1e308, 2}}}
	d, ok := CartesianDistance(a, b)
	require.True(t, ok)
	require.Equal(t, 2.0, d)
}

func TestRingMeasureStartAndWinding(t *testing.T) {
	for _, tc := range []struct {
		name     string
		vertices []Coord
		area     float64
		center   Coord
	}{
		{"lost unit", []Coord{{1e16, 1}, {0, 0}, {1, 0}}, .5, Coord{1e16 / 3., 1. / 3}},
		{"nonzero rounding", []Coord{{1e16, 1}, {0, 0}, {3, 0}}, 1.5, Coord{(1e16 + 3) / 3., 1. / 3}},
		{"first moment cancellation", []Coord{{-1e16, 0}, {1e16, 0}, {1, 3}}, 3e16, Coord{1. / 3, 1}},
		{"overflowing difference", []Coord{{-1e308, 0}, {1e308, 0}, {0, 1e-308}}, 1, Coord{0, 1e-308 / 3.}},
		{"underflowing moments", []Coord{{0, 0}, {3e-150, 0}, {0, 2e-150}}, 3e-300, Coord{1e-150, 2e-150 / 3.}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for start := range tc.vertices {
				for _, step := range []int{1, -1} {
					var r []Coord
					for i := range tc.vertices {
						r = append(r, tc.vertices[(start+i*step+3)%3])
					}
					for _, ring := range [][]Coord{r, append(r, r[0])} {
						g := Polygon{Rings: [][]Coord{ring}}
						require.InEpsilon(t, tc.area*float64(step), ringSignedArea(ring), 1e-14)
						require.InEpsilon(t, tc.area, CartesianArea(g), 1e-14)
						c, ok := Centroid(g)
						require.True(t, ok)
						require.InDelta(t, tc.center.X, c.X, math.Abs(tc.center.X)*1e-14)
						require.InDelta(t, tc.center.Y, c.Y, math.Abs(tc.center.Y)*1e-14)
					}
				}
			}
		})
	}
}

func TestRingMeasuresThinShell(t *testing.T) {
	// The two large areas nearly cancel. Subtract before rounding.
	const n = 1 << 30
	outer := []Coord{{0, 0}, {n, 0}, {n, n}, {0, n}}
	hole := []Coord{{1, 1}, {n - 1, 1}, {n - 1, n - 1}, {1, n - 1}}
	g := Polygon{Rings: [][]Coord{outer, hole}}
	require.Equal(t, float64(4*n-4), CartesianArea(g))
	c, ok := Centroid(g)
	require.True(t, ok)
	require.Equal(t, Coord{n / 2, n / 2}, c)
}

// The squared scale estimates can overflow or underflow even though all
// determinants and first moments are ordinary finite numbers.
func TestRingScaleRange(t *testing.T) {
	for _, size := range []float64{1e-100, 1e-78, 1e-76, 1e-52, 1e-50, 1e50, 1e52, 1e76, 1e78, 1e100} {
		ring := []Coord{{0, 0}, {size, 0}, {0, size}, {0, 0}}
		var g Geometry = Polygon{Rings: [][]Coord{ring}}
		require.InEpsilon(t, size*size/2, CartesianArea(g), 1e-14)
		c, ok := Centroid(g)
		require.True(t, ok)
		require.InEpsilon(t, size/3, c.X, 1e-14)
		require.InEpsilon(t, size/3, c.Y, 1e-14)
		require.Zero(t, testing.AllocsPerRun(10, func() { CartesianArea(g); Centroid(g) }))
	}
}

func BenchmarkCartesianRingMeasures(b *testing.B) {
	for _, n := range []int{4, 32, 1024, 16384} {
		r := make([]Coord, n+1)
		for i := range n {
			sin, cos := math.Sincos(2 * math.Pi * float64(i) / float64(n))
			r[i] = Coord{1e8 + cos, 1e8 + sin}
		}
		r[n] = r[0]
		var g Geometry = Polygon{Rings: [][]Coord{r}}
		b.Run(fmt.Sprintf("area/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				CartesianArea(g)
			}
		})
		b.Run(fmt.Sprintf("centroid/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				Centroid(g)
			}
		})
	}
}
