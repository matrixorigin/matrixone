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
	"math"
	"math/big"
)

// A triangle contributes twice its signed area and six times its first
// moments. Keep these unnormalized until shells and holes have been combined.
type ringMeasures struct {
	area, x, y    float64
	scale, sx, sy float64
}

// Use a local triangle fan to avoid cancellation from a common translation.
// The sum of absolute products bounds the scale of the operands *before*
// determinant cancellation, including rounding in the coordinate differences.
func measureRing(r []Coord, moments bool) ringMeasures {
	if len(r) < 3 {
		return ringMeasures{}
	}
	o := r[0]
	var area, scale, x, y, sx, sy float64
	for i := 2; i < len(r); i++ {
		a, b := r[i-1], r[i]
		ax, ay := a.X-o.X, a.Y-o.Y
		// Use the edge itself as the second vector. Two long spokes
		// would nearly cancel on every short edge of a finely sampled ring.
		bx, by := b.X-a.X, b.Y-a.Y
		p, q := ax*by, bx*ay
		cross := p - q
		size := math.Abs(p) + math.Abs(q)
		area += cross
		scale += size
		if moments {
			tx, ty := a.X+b.X, a.Y+b.Y
			x += tx * cross
			y += ty * cross
			sx += math.Abs(tx) * size
			sy += math.Abs(ty) * size
		}
	}
	if moments {
		x += o.X * area
		y += o.Y * area
		sx += math.Abs(o.X) * scale
		sy += math.Abs(o.Y) * scale
	}
	return ringMeasures{area, x, y, scale, sx, sy}
}

// Fall back when cancellation costs ten or more bits, or when subnormal
// products, overflow or non-finite arithmetic invalidate relative estimates.
func reliableSum(sum, scale float64) bool {
	return math.Abs(sum) <= math.MaxFloat64 && math.Abs(sum) > scale/1024 && math.Abs(sum) >= 0x1p-1022
}

func ringSignedArea(r []Coord) float64 {
	m := measureRing(r, false)
	if reliableSum(m.area, m.scale) || len(r) < 3 {
		return m.area / 2
	}
	var exact exactMeasures
	exact.setRing(r, false)
	return exact.signedArea()
}

func (m *ringMeasures) addPolygon(p Polygon, moments bool) bool {
	for i, r := range p.Rings {
		if len(r) < 3 {
			continue
		}
		v := measureRing(r, moments)
		if !reliableSum(v.area, v.scale) {
			return false
		}
		if (v.area < 0) != (i > 0) {
			v.area, v.x, v.y = -v.area, -v.x, -v.y
		}
		m.area += v.area
		m.scale += v.scale
		if moments {
			m.x += v.x
			m.y += v.y
			m.sx += v.sx
			m.sy += v.sy
		}
	}
	return true
}

func polygonArea(p Polygon) float64 {
	var m ringMeasures
	if m.addPolygon(p, false) && reliableSum(m.area, m.scale) {
		return math.Max(0, m.area/2)
	}
	var exact exactMeasures
	exact.addPolygon(p, false)
	return math.Max(0, exact.signedArea())
}

func visitPolygons(g Geometry, visit func(Polygon) bool) bool {
	switch v := g.(type) {
	case Polygon:
		return visit(v)
	case MultiPolygon:
		for _, p := range v.Polygons {
			if !visit(p) {
				return false
			}
		}
	case GeometryCollection:
		for _, sub := range v.Geometries {
			if !visitPolygons(sub, visit) {
				return false
			}
		}
	}
	return true
}

// Near zero use absolute coordinate accuracy, as in the planar predicates.
// A well-scaled symmetric ring need not take the exact path solely because
// its centroid lies on an axis. Tiny products still need an underflow check.
func reliableMoment(sum, scale, area float64) bool {
	return reliableSum(sum, scale) || (math.Abs(sum) <= math.MaxFloat64 && scale >= 0x1p-1022 && scale/1024 <= math.Abs(area))
}

func surfaceCentroid(g Geometry) (Coord, bool) {
	var m ringMeasures
	if visitPolygons(g, func(p Polygon) bool { return m.addPolygon(p, true) }) {
		if m.scale == 0 {
			return Coord{}, false
		}
		if reliableSum(m.area, m.scale) && reliableMoment(m.x, m.sx, m.area) && reliableMoment(m.y, m.sy, m.area) && math.Abs(m.area) <= math.MaxFloat64/3 {
			return Coord{m.x / (3 * m.area), m.y / (3 * m.area)}, true
		}
	}
	var exact exactMeasures
	visitPolygons(g, func(p Polygon) bool { exact.addPolygon(p, true); return true })
	if exact.area.Sign() == 0 {
		return Coord{}, false
	}
	exact.area.Mul(&exact.area, big.NewFloat(3))
	x, _ := exact.x.Quo(&exact.x, &exact.area).Float64()
	y, _ := exact.y.Quo(&exact.y, &exact.area).Float64()
	return Coord{x, y}, true
}

// Finite binary64 coordinates are multiples of 2^-1074 with magnitude
// below 2^1024. Three factors span at most 6294 bits. Another 106 bits
// cover coefficient and summation growth for any in-memory vertex count.
const momentPrecision = 6400

type exactMeasures struct{ area, x, y big.Float }

func (m *exactMeasures) signedArea() float64 {
	area, _ := m.area.Quo(&m.area, big.NewFloat(2)).Float64()
	return area
}

func (m *exactMeasures) addPolygon(p Polygon, moments bool) {
	for i, r := range p.Rings {
		var v exactMeasures
		v.setRing(r, moments)
		if (v.area.Sign() < 0) != (i > 0) {
			v.area.Neg(&v.area)
			v.x.Neg(&v.x)
			v.y.Neg(&v.y)
		}
		m.area.Add(&m.area, &v.area)
		if moments {
			m.x.Add(&m.x, &v.x)
			m.y.Add(&m.y, &v.y)
		}
	}
}

// Re-read original coordinates. Higher precision on already translated
// differences cannot recover distinct vertices rounded to the same value.
func (m *exactMeasures) setRing(r []Coord, moments bool) {
	if len(r) < 3 {
		return
	}
	var ax, ay, bx, by, p, q, product big.Float
	product.SetPrec(momentPrecision)
	p.SetPrec(momentPrecision)
	q.SetPrec(momentPrecision)
	for _, c := range r {
		if !(math.Abs(c.X) <= math.MaxFloat64 && math.Abs(c.Y) <= math.MaxFloat64) {
			return
		}
	}
	a := r[len(r)-1]
	ax.SetFloat64(a.X)
	ay.SetFloat64(a.Y)
	for _, b := range r {
		bx.SetFloat64(b.X)
		by.SetFloat64(b.Y)
		p.Mul(&ax, &by)
		q.Mul(&bx, &ay)
		p.Sub(&p, &q)
		m.area.Add(&m.area, &p)
		if moments {
			q.Add(&ax, &bx)
			product.Mul(&q, &p)
			m.x.Add(&m.x, &product)
			q.Add(&ay, &by)
			product.Mul(&q, &p)
			m.y.Add(&m.y, &product)
		}
		ax.Set(&bx)
		ay.Set(&by)
	}
}
