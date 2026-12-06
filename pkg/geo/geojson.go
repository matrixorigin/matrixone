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
	"bytes"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// WriteGeoJSON renders g as an RFC 7946 GeoJSON geometry object. When maxDec is
// >= 0 every coordinate is rounded to at most that many decimal places; a
// negative value keeps full round-trip precision.
func WriteGeoJSON(g Geometry, maxDec int) string {
	return WriteGeoJSONWithMaxDecimalDigits(g, int64(maxDec))
}

// WriteGeoJSONWithMaxDecimalDigits renders g as GeoJSON using the requested
// maximum number of fractional decimal digits. A negative value keeps full
// round-trip precision. Large values are handled without narrowing or
// allocating in proportion to maxDec.
func WriteGeoJSONWithMaxDecimalDigits(g Geometry, maxDec int64) string {
	var b strings.Builder
	writeGeoJSON(&b, g, maxDec)
	return b.String()
}

func writeGeoJSON(b *strings.Builder, g Geometry, maxDec int64) {
	switch v := g.(type) {
	case Point:
		b.WriteString(`{"type":"Point","coordinates":`)
		if v.IsEmpty {
			b.WriteString("[]")
		} else {
			gjWriteCoord(b, Coord{X: v.X, Y: v.Y}, maxDec)
		}
		b.WriteByte('}')
	case LineString:
		b.WriteString(`{"type":"LineString","coordinates":`)
		gjWriteCoordSeq(b, v.Points, maxDec)
		b.WriteByte('}')
	case Polygon:
		b.WriteString(`{"type":"Polygon","coordinates":`)
		gjWriteRings(b, v.Rings, maxDec)
		b.WriteByte('}')
	case MultiPoint:
		b.WriteString(`{"type":"MultiPoint","coordinates":`)
		b.WriteByte('[')
		for i, p := range v.Points {
			if i > 0 {
				b.WriteByte(',')
			}
			// An empty member must not be fabricated as [0,0]; emit an empty
			// position, mirroring how a standalone empty Point is written.
			if p.IsEmpty {
				b.WriteString("[]")
			} else {
				gjWriteCoord(b, Coord{X: p.X, Y: p.Y}, maxDec)
			}
		}
		b.WriteByte(']')
		b.WriteByte('}')
	case MultiLineString:
		b.WriteString(`{"type":"MultiLineString","coordinates":`)
		b.WriteByte('[')
		for i, l := range v.Lines {
			if i > 0 {
				b.WriteByte(',')
			}
			gjWriteCoordSeq(b, l.Points, maxDec)
		}
		b.WriteByte(']')
		b.WriteByte('}')
	case MultiPolygon:
		b.WriteString(`{"type":"MultiPolygon","coordinates":`)
		b.WriteByte('[')
		for i, p := range v.Polygons {
			if i > 0 {
				b.WriteByte(',')
			}
			gjWriteRings(b, p.Rings, maxDec)
		}
		b.WriteByte(']')
		b.WriteByte('}')
	case GeometryCollection:
		b.WriteString(`{"type":"GeometryCollection","geometries":[`)
		for i, sub := range v.Geometries {
			if i > 0 {
				b.WriteByte(',')
			}
			writeGeoJSON(b, sub, maxDec)
		}
		b.WriteString(`]}`)
	}
}

func gjWriteRings(b *strings.Builder, rings [][]Coord, maxDec int64) {
	b.WriteByte('[')
	for i, r := range rings {
		if i > 0 {
			b.WriteByte(',')
		}
		gjWriteCoordSeq(b, r, maxDec)
	}
	b.WriteByte(']')
}

func gjWriteCoordSeq(b *strings.Builder, cs []Coord, maxDec int64) {
	b.WriteByte('[')
	for i, c := range cs {
		if i > 0 {
			b.WriteByte(',')
		}
		gjWriteCoord(b, c, maxDec)
	}
	b.WriteByte(']')
}

func gjWriteCoord(b *strings.Builder, c Coord, maxDec int64) {
	b.WriteByte('[')
	b.WriteString(fmtGeoJSONNum(c.X, maxDec))
	b.WriteByte(',')
	b.WriteString(fmtGeoJSONNum(c.Y, maxDec))
	b.WriteByte(']')
}

func fmtGeoJSONNum(v float64, maxDec int64) string {
	if maxDec < 0 {
		return strconv.FormatFloat(v, 'f', -1, 64)
	}

	// Preserve the existing fast path and rounding behavior whenever scaling
	// remains finite. At maxDec=308, 10^maxDec is finite but multiplying a
	// coordinate such as 2 by it already overflows.
	if maxDec <= 308 {
		p := math.Pow(10, float64(maxDec))
		scaled := v * p
		if !math.IsInf(p, 0) && !math.IsInf(scaled, 0) {
			return strconv.FormatFloat(math.Round(scaled)/p, 'f', -1, 64)
		}
		// If a finite coordinate overflows while scaled, its floating-point
		// spacing is already much larger than the requested decimal unit, so
		// rounding at this precision cannot change its shortest representation.
		return strconv.FormatFloat(v, 'f', -1, 64)
	}

	// Do not construct 10^maxDec or pass an arbitrary SQL precision to
	// FormatFloat. For ordinary values the shortest fixed representation
	// already uses fewer fractional digits than requested.
	short := strconv.FormatFloat(v, 'f', -1, 64)
	fractionDigits := geoJSONFractionDigits(short)
	if maxDec >= int64(fractionDigits) {
		return short
	}

	// This conversion is bounded by the fractional length of the shortest
	// representation above; it cannot scale with an arbitrarily large input.
	rounded := strconv.FormatFloat(v, 'f', int(maxDec), 64)
	if strings.IndexByte(rounded, '.') >= 0 {
		rounded = strings.TrimRight(rounded, "0")
		rounded = strings.TrimSuffix(rounded, ".")
	}
	return rounded
}

func geoJSONFractionDigits(s string) int {
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		return len(s) - dot - 1
	}
	return 0
}

// ParseGeoJSON decodes an RFC 7946 GeoJSON geometry object. Feature and
// FeatureCollection objects are not geometries and are rejected. Every
// Geometry object must carry its type's required array member — coordinates
// for the coordinate-bearing types, geometries for a GeometryCollection — at
// the top level and in every child Geometry object. Members are matched by
// exact, case-sensitive name: a member that differs only in case is a
// foreign member, so it can never substitute the canonical value and can
// never turn a missing or null required member into a success.
func ParseGeoJSON(data []byte) (Geometry, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON: %v", err)
	}
	typ, coords, geoms, err := geoJSONExactMembers(obj)
	if err != nil {
		return nil, err
	}
	return parseGeoJSONObj(typ, coords, geoms)
}

// geoJSONExactMembers extracts the members every Geometry object is decoded
// from, using exact, case-sensitive member lookup. GeoJSON member names are
// the exact lowercase names, so differently-cased members such as "Type",
// "Coordinates" or "Geometries" are foreign members: like bbox or any other
// unrecognized member they are ignored, whatever their position in the
// object. An explicitly present geometries member keeps its typed shape check
// on every Geometry type. Duplicate exact member names follow the decoder's
// own duplicate-name handling; this reader adds no policy of its own.
func geoJSONExactMembers(obj map[string]json.RawMessage) (typ string, coords json.RawMessage, geoms []json.RawMessage, err error) {
	rawTyp, ok := obj["type"]
	if !ok {
		return "", nil, nil, moerr.NewInvalidInputNoCtx("invalid GeoJSON: missing type")
	}
	if err := json.Unmarshal(rawTyp, &typ); err != nil {
		return "", nil, nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON: %v", err)
	}
	if rawGeoms, ok := obj["geometries"]; ok {
		// Keep the typed shape check of an explicitly present geometries
		// member on every Geometry type, not only GeometryCollection.
		if err := json.Unmarshal(rawGeoms, &geoms); err != nil {
			return "", nil, nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON: %v", err)
		}
	}
	coords = obj["coordinates"]
	return typ, coords, geoms, nil
}

// geoJSONNull is the raw text of a JSON null member value.
var geoJSONNull = []byte("null")

// requireGeoJSONMemberArray enforces the RFC 7946 section-3.1 required-member
// rule for the raw coordinates member of a coordinate-bearing Geometry object:
// an absent member and a JSON null member are both invalid geometry, while any
// other value — an explicit empty array included — decodes normally so EMPTY
// geometry behavior is unchanged. A GeometryCollection's geometries member is
// validated from its typed decode instead: a malformed value fails the
// exact-member decode, and an absent or JSON null member yields a nil slice.
func requireGeoJSONMemberArray(member json.RawMessage, typ, name string) error {
	if len(member) == 0 {
		return moerr.NewInvalidInputNoCtxf("invalid GeoJSON %s: missing %s", typ, name)
	}
	if bytes.Equal(member, geoJSONNull) {
		return moerr.NewInvalidInputNoCtxf("invalid GeoJSON %s: %s is null", typ, name)
	}
	return nil
}

func parseGeoJSONObj(typ string, coords json.RawMessage, geoms []json.RawMessage) (Geometry, error) {
	// Validate the required member at the common parser boundary before any
	// member decoding; this covers the top level and every child dispatch. The
	// geometries member arrives already typed from exact-member extraction,
	// where a malformed value fails that member's unmarshal, and an absent or
	// JSON null member yields a nil slice while an explicit [] stays non-nil;
	// the raw coordinates member keeps its explicit absence/null guard here.
	switch typ {
	case "Point", "LineString", "Polygon", "MultiPoint", "MultiLineString", "MultiPolygon":
		if err := requireGeoJSONMemberArray(coords, typ, "coordinates"); err != nil {
			return nil, err
		}
	case "GeometryCollection":
		if geoms == nil {
			return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON %s: geometries is required", typ)
		}
	case "":
		return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON: missing type")
	default:
		return nil, moerr.NewInvalidInputNoCtxf("unsupported GeoJSON type %q", typ)
	}
	switch typ {
	case "Point":
		var c []float64
		if err := json.Unmarshal(coords, &c); err != nil {
			return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON Point: %v", err)
		}
		if len(c) == 0 {
			return Point{IsEmpty: true}, nil
		}
		// The engine is 2D only; reject (rather than silently truncate) 3D/4D
		// positions so coordinate data loss is explicit.
		if len(c) != 2 {
			return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON Point: a position must have exactly 2 coordinates")
		}
		return Point{X: c[0], Y: c[1]}, nil
	case "LineString":
		seq, err := parseCoordSeq(coords)
		if err != nil {
			return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON LineString: %v", err)
		}
		return LineString{Points: seq}, nil
	case "Polygon":
		rings, err := parseRings(coords)
		if err != nil {
			return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON Polygon: %v", err)
		}
		if err := validateGeoJSONPolygonRings(rings); err != nil {
			return nil, err
		}
		return Polygon{Rings: rings}, nil
	case "MultiPoint":
		var rows [][]float64
		if err := json.Unmarshal(coords, &rows); err != nil {
			return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON MultiPoint: %v", err)
		}
		pts := make([]Point, len(rows))
		for i, r := range rows {
			// An empty position denotes an empty point member; any other size
			// than 2 is rejected (the engine is 2D only).
			if len(r) == 0 {
				pts[i] = Point{IsEmpty: true}
				continue
			}
			if len(r) != 2 {
				return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON MultiPoint: a position must have exactly 2 coordinates")
			}
			pts[i] = Point{X: r[0], Y: r[1]}
		}
		return MultiPoint{Points: pts}, nil
	case "MultiLineString":
		rings, err := parseRings(coords)
		if err != nil {
			return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON MultiLineString: %v", err)
		}
		lines := make([]LineString, len(rings))
		for i, r := range rings {
			lines[i] = LineString{Points: r}
		}
		return MultiLineString{Lines: lines}, nil
	case "MultiPolygon":
		var rawPolys []json.RawMessage
		if err := json.Unmarshal(coords, &rawPolys); err != nil {
			return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON MultiPolygon: %v", err)
		}
		polys := make([]Polygon, len(rawPolys))
		for i, rp := range rawPolys {
			rings, err := parseRings(rp)
			if err != nil {
				return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON MultiPolygon: %v", err)
			}
			if err := validateGeoJSONPolygonRings(rings); err != nil {
				return nil, err
			}
			polys[i] = Polygon{Rings: rings}
		}
		return MultiPolygon{Polygons: polys}, nil
	case "GeometryCollection":
		// geoms was required as a present array above; apply the same
		// required-member rule to every child object, reading every child
		// with the same exact, case-sensitive member names.
		subs := make([]Geometry, 0, len(geoms))
		for _, rg := range geoms {
			var sub map[string]json.RawMessage
			if err := json.Unmarshal(rg, &sub); err != nil {
				return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON GeometryCollection: %v", err)
			}
			subTyp, subCoords, subGeoms, err := geoJSONExactMembers(sub)
			if err != nil {
				return nil, err
			}
			g, err := parseGeoJSONObj(subTyp, subCoords, subGeoms)
			if err != nil {
				return nil, err
			}
			subs = append(subs, g)
		}
		return GeometryCollection{Geometries: subs}, nil
	case "":
		return nil, moerr.NewInvalidInputNoCtxf("invalid GeoJSON: missing type")
	default:
		return nil, moerr.NewInvalidInputNoCtxf("unsupported GeoJSON type %q", typ)
	}
}

func parseCoordSeq(data json.RawMessage) ([]Coord, error) {
	var rows [][]float64
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, err
	}
	out := make([]Coord, len(rows))
	for i, r := range rows {
		// 2D engine: reject 3D/4D positions instead of silently dropping the
		// extra ordinates.
		if len(r) != 2 {
			return nil, moerr.NewInvalidInputNoCtxf("a position must have exactly 2 coordinates")
		}
		out[i] = Coord{X: r[0], Y: r[1]}
	}
	return out, nil
}

func parseRings(data json.RawMessage) ([][]Coord, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	rings := make([][]Coord, len(raw))
	for i, r := range raw {
		seq, err := parseCoordSeq(r)
		if err != nil {
			return nil, err
		}
		rings[i] = seq
	}
	return rings, nil
}

func validateGeoJSONPolygonRings(rings [][]Coord) error {
	for _, ring := range rings {
		if len(ring) == 0 {
			return ValidateLinearRingStructure(0, Coord{}, Coord{})
		}
		if err := ValidateLinearRingStructure(len(ring), ring[0], ring[len(ring)-1]); err != nil {
			return err
		}
	}
	return nil
}
