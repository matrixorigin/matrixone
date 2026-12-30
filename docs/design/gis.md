# Geometry columns in MatrixOne

Use `GEOMETRY` for a column that accepts different geometry kinds. Use a
subtype such as `POINT` when every non-NULL value must have that kind.
Declare the spatial reference system with the `SRID` column attribute.

```sql
create table t_srid(g point srid 4326);
show create table t_srid;
```

Use `ST_GeomFromText` to read well-known text (WKT) and `ST_AsText` to
display it. This example stores two different kinds in the same column.

```sql
create table g1(id int, g geometry);
insert into g1 values (1, st_geomfromtext('POINT(1 2)'));
insert into g1 values (2, st_geomfromtext('LINESTRING(0 0,3 4)'));
select id, st_astext(g) as wkt from g1 order by id;
```

For SRID 4326, coordinates are longitude and latitude in degrees.
`ST_Length` and `ST_Distance` return meters and `ST_Area` returns square
meters. SRID 0 uses Cartesian coordinates. `GEOMETRY32` stores coordinates
with reduced precision.

See the [DDL and round-trip cases](../../test/distributed/cases/geo/geo_type_ddl.sql),
[measurement examples](../../test/distributed/cases/geo/geo_geodetic.sql)
and [storage format](gisimpl.md).
