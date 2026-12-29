# Geometry storage and evaluation

## 1.1 Geometry codecs

The [geometry package](../../pkg/geo) parses and writes WKT and WKB.
The SQL layer carries the column or expression type alongside the bytes.
See [geometry columns](gis.md) for SQL examples.

## 1.2 Subtypes

The [subtype constants](../../pkg/geo/consts.go) match the WKB type codes.
Codes 1 through 7 represent Point, LineString, Polygon, MultiPoint,
MultiLineString, MultiPolygon and GeometryCollection. Code 0 allows any
of these kinds in a column. Each value still has its own concrete kind.

## 1.3 Varlena payload layout

A cell contains a little-endian WKB value. Its first byte is the WKB byte
order. There is no separate MatrixOne header or per-value SRID. The
[SQL encoder](../../pkg/sql/plan/function/func_unary.go) strips the SRID
prefix from extended WKT before encoding the geometry.

* [GEOMETRY](../../pkg/geo/wkb.go) stores standard WKB with float64 coordinates.
* [GEOMETRY32](../../pkg/geo/wkb_f32.go) uses the same structure with float32
  coordinates. Use `ST_AsWKB` to export standard WKB for interchange.

## 1.4 Type-system metadata

The [planner](../../pkg/sql/plan/build_util.go) selects `T_geometry` or
`T_geometry32` and records the subtype in `Scale`. The
[SRID helpers](../../pkg/sql/plan/mysql_special_types.go) encode the
declared SRID in `Width`. Preserve both fields when copying a type.

| Declaration | Scale | Width |
| --- | ---: | ---: |
| `GEOMETRY` | 0 | 0 |
| `POINT` | 1 | 0 |
| `POINT SRID 0` | 1 | 1 |
| `POINT SRID 4326` | 1 | 4327 |

An unspecified SRID leaves `Width` at zero. A declared SRID uses `SRID + 1`,
so an explicit zero remains distinguishable. The largest storable SRID
is `geo.MaxSRID` (2,147,483,646).

## 1.5 Measurements

For SRID 4326 the [geodetic kernel](../../pkg/geo/geodetic.go) uses S2 on
a sphere of radius 6,371,008.8 meters. Results can differ from ellipsoidal
measurements. The [spatial SQL tests](../../test/distributed/cases/geo/README.md)
cover SRID propagation, mismatched SRIDs, coordinate precision and I/O.
