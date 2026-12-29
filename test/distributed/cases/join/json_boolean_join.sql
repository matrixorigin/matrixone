-- JSON/BOOL equality is neither a hash key nor a transitive equality (#36516).
drop database if exists json_boolean_join;
create database json_boolean_join;
use json_boolean_join;
create table t (id int, f bool, x json, y json, ts datetime);
insert into t values (1, true, '1', '2', '2026-01-01 01:00:00');
select f=x as fx, f=y as fy, x=y as xy from t;
select b.f from t a left join t b on a.f=b.x;
select b.f from t a left join t b on b.y=a.f;
select b.f from t a left join t b on a.f=a.x and a.f=a.y and a.x=a.y;

-- Keep a usable integer key and evaluate the mixed equality on the matching rows.
insert into t values (2, false, '0', '1', '2026-01-01 02:00:00'), (3, true, '"true"', '1', '2026-01-01 03:00:00'), (4, false, 'null', '1', '2026-01-01 04:00:00');
select a.id, b.id as matched from t a left join t b on a.id=b.id and b.x=a.f order by a.id;
-- A nearer timestamp with an ineligible JSON value must not hide an earlier match.
select a.id, b.id as matched from t a asof left join t b on a.f=b.x and a.ts>=b.ts order by a.id;
drop database json_boolean_join;
