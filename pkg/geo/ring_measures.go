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

// Use the edge itself as the second vector. Two long spokes would
// nearly cancel on every short edge of a finely sampled ring.
func fanProducts(o, a, b Coord) (float64, float64) {
	return (a.X - o.X) * (b.Y - a.Y), (a.Y - o.Y) * (b.X - a.X)
}

// The closing edge through the fan origin contributes no area or moment.
func openRing(r []Coord) []Coord {
	if len(r) > 0 && r[len(r)-1] == r[0] {
		return r[:len(r)-1]
	}
	return r
}

func ringProducts(r []Coord, moments bool) (area, x, y, products2, tx2, ty2 float64) {
	o := r[0]
	for i := 2; i < len(r); i++ {
		a, b := r[i-1], r[i]
		p, q := fanProducts(o, a, b)
		cross := p - q
		area += cross
		products2 += p*p + q*q
		if moments {
			tx, ty := a.X+b.X, a.Y+b.Y
			x += tx * cross
			y += ty * cross
			tx2 += tx * tx
			ty2 += ty * ty
		}
	}
	if moments {
		x += o.X * area
		y += o.Y * area
	}
	return
}

func measureRing(r []Coord, moments bool) ringMeasures {
	r = openRing(r)
	if len(r) < 3 {
		return ringMeasures{}
	}
	o := r[0]
	area, x, y, products2, tx2, ty2 := ringProducts(r, moments)
	// Cauchy-Schwarz bounds sum(|p|+|q|) by sqrt(2*n*sum(p²+q²)).
	// For moments replace n with sum(tx²) or sum(ty²). This keeps abs
	// and square roots out of the edge loop without ignoring cancellation.
	n := float64(len(r) - 2)
	norm := math.Sqrt(2 * products2)
	scale := norm * math.Sqrt(n)
	var sx, sy float64
	if moments {
		sx = norm * math.Sqrt(tx2)
		sy = norm * math.Sqrt(ty2)
	}
	// Squaring can overflow or underflow even when the unsquared
	// products are well scaled. Recover the tighter absolute sums in
	// float64 before considering high precision.
	if !(products2 >= 0x1p-1022 && norm < math.MaxFloat64) ||
		moments && !(tx2 >= 0x1p-1022 && ty2 >= 0x1p-1022 && sx+sy < math.MaxFloat64) {
		scale, sx, sy = absoluteScales(r, moments)
	}
	if moments {
		sx += math.Abs(o.X) * scale
		sy += math.Abs(o.Y) * scale
	}
	return ringMeasures{area, x, y, scale, sx, sy}
}

func absoluteScales(r []Coord, moments bool) (scale, sx, sy float64) {
	for i := 2; i < len(r); i++ {
		a, b := r[i-1], r[i]
		p, q := fanProducts(r[0], a, b)
		size := math.Abs(p) + math.Abs(q)
		scale += size
		if moments {
			sx += math.Abs(a.X+b.X) * size
			sy += math.Abs(a.Y+b.Y) * size
		}
	}
	return
}

const cancellationLimit = 1024

// Fall back when cancellation costs ten or more bits, or when subnormal
// products, overflow or non-finite arithmetic invalidate relative estimates.
func reliableSum(sum, scale float64) bool {
	return math.Abs(sum) <= math.MaxFloat64 && math.Abs(sum) > scale/cancellationLimit && math.Abs(sum) >= 0x1p-1022
}

// A single ring needs only the comparison, not the scale itself. Square
// the Cauchy-Schwarz bound and leave out-of-range cases to absoluteScales.
func wellScaledArea(area, size, n float64) bool {
	a2 := area * area
	return size >= 0x1p-1022 && a2 >= 0x1p-1022 && a2 <= math.MaxFloat64 && a2 > size*(n*(2.0/(cancellationLimit*cancellationLimit)))
}

func ringSignedArea(r []Coord) float64 {
	r = openRing(r)
	if len(r) < 3 {
		return 0
	}
	// Keep this common area-only loop independent of moment accumulators.
	var area, size float64
	o := r[0]
	for i := 2; i < len(r); i++ {
		p, q := fanProducts(o, r[i-1], r[i])
		area += p - q
		size += p*p + q*q
	}
	if wellScaledArea(area, size, float64(len(r)-2)) {
		return area / 2
	}
	scale, _, _ := absoluteScales(r, false)
	if reliableSum(area, scale) {
		return area / 2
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
	if len(p.Rings) == 1 {
		return math.Abs(ringSignedArea(p.Rings[0]))
	}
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
	return reliableSum(sum, scale) || (math.Abs(sum) <= math.MaxFloat64 && scale >= 0x1p-1022 && scale/cancellationLimit <= math.Abs(area))
}

func wellScaledMoment(sum, terms2, origin, area, n, limit float64) bool {
	bound := limit * (terms2 + n*origin*origin)
	return terms2 >= 0x1p-1022 && bound >= 0x1p-1022 && math.Abs(sum) <= math.MaxFloat64 &&
		(sum*sum > bound || area*area > bound)
}

func surfaceCentroid(g Geometry) (Coord, bool) {
	var m ringMeasures
	if p, ok := g.(Polygon); ok && len(p.Rings) == 1 {
		r := openRing(p.Rings[0])
		if len(r) < 3 {
			return Coord{}, false
		}
		area, x, y, size, tx, ty := ringProducts(r, true)
		o := r[0]
		n := float64(len(r) - 2)
		// Squaring the moment bound uses (a+b)² <= 2(a²+b²).
		// Compare against both absolute and relative accuracy as in reliableMoment.
		limit := size * (4.0 / (cancellationLimit * cancellationLimit))
		if wellScaledArea(area, size, n) &&
			wellScaledMoment(x, tx, o.X, area, n, limit) &&
			wellScaledMoment(y, ty, o.Y, area, n, limit) {
			return Coord{x / (3 * area), y / (3 * area)}, true
		}
		scale, sx, sy := absoluteScales(r, true)
		m = ringMeasures{area, x, y, scale, sx + math.Abs(o.X)*scale, sy + math.Abs(o.Y)*scale}
	} else {
		if !visitPolygons(g, func(p Polygon) bool { return m.addPolygon(p, true) }) {
			return preciseSurfaceCentroid(g)
		}
		if m.scale == 0 {
			return Coord{}, false
		}
	}
	if reliableSum(m.area, m.scale) && reliableMoment(m.x, m.sx, m.area) && reliableMoment(m.y, m.sy, m.area) && math.Abs(m.area) <= math.MaxFloat64/3 {
		return Coord{m.x / (3 * m.area), m.y / (3 * m.area)}, true
	}
	return preciseSurfaceCentroid(g)
}

func preciseSurfaceCentroid(g Geometry) (Coord, bool) {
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
