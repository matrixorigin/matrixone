-- GEOMETRY and GEOMETRY32 columns, as payloads and keys, in ORDER BY, LIMIT,
-- PARTITION BY and a correlated LIMIT. Geometries are ordered by their bytes.
drop database if exists geometry_order;
create database geometry_order;
use geometry_order;

create table g(a int, g geometry32);
insert into g select result, st_geomfromtext(concat('POINT(', result, ' ', result % 7, ')')) from generate_series(1, 20000) t;
select a, st_astext(g) from g order by a desc limit 3;
select a, st_astext(g) from g order by a % 10, a limit 2;
select count(*) from (select g from g order by g limit 5) t;

create table p(v int, g geometry, g32 geometry32);
insert into p values
(5, st_geomfromtext('POINT(2 2)'), st_geomfromtext('POINT(2 2)')),
(10, st_geomfromtext('POINT(1 1)'), st_geomfromtext('POINT(1 1)')),
(20, st_geomfromtext('POINT(1 1)'), st_geomfromtext('POINT(1 1)')),
(30, st_geomfromtext('POINT(2 2)'), st_geomfromtext('POINT(2 2)')),
(40, null, null),
(50, st_geomfromtext('POINT(1 1)'), st_geomfromtext('POINT(1 1)'));
select v, count(*) over (partition by g) c from p order by v;
select v, count(*) over (partition by g32) c from p order by v;
select v, row_number() over (partition by g order by v desc) c from p order by v;
select v, row_number() over (partition by g32 order by v desc) c from p order by v;
select v, count(*) over (partition by g, v % 4) c from p order by v;
select * from (select v, row_number() over (partition by g32 order by v) r from p) t where r <= 1 order by v;
select v, dense_rank() over (order by g) r from p order by v;
select v, st_astext(g) from p order by g, v desc;
select v, st_astext(g32) from p order by g32 desc, v;
select v, st_astext(g32) from p order by g32, v limit 4;

create table o(id int, g geometry32);
insert into o values (1, st_geomfromtext('POINT(1 1)')), (2, st_geomfromtext('POINT(2 2)')), (3, null);
select o.id, (select p.v from p where p.g32 = o.g order by p.v desc limit 1) x from o order by o.id;

drop database geometry_order;
