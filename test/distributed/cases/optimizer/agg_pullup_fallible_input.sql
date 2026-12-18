-- @suite
-- @case
-- @desc: Aggregate pull-up preserves errors from groups removed by a selective INNER JOIN (#34859)
-- @label:bvt

drop database if exists agg_pullup_fallible_input_bvt;
create database agg_pullup_fallible_input_bvt;
use agg_pullup_fallible_input_bvt;

create table a(k int, v int, minv bigint);
insert into a values (1, 1, 0), (2, 0, -9223372036854775808);
create table b(k int primary key, v int);
insert into b values (1, 1), (2, 0);
-- @ignore:7,8,10
analyze table a;
-- @ignore:7,8,10
analyze table b;

-- The filtered k=2 group must still evaluate ABS(BIGINT_MIN).
select d.k, d.s
from (
  select k, sum(abs(minv)) as s
  from a
  group by k
) d
join b on d.k = b.k
where b.v = 1;
show count(*) warnings;
show warnings;

-- Safe values retain the surviving group's ordinary result.
update a set minv = -7 where k = 2;
select d.k, d.s
from (
  select k, sum(abs(minv)) as s
  from a
  group by k
) d
join b on d.k = b.k
where b.v = 1;

drop database agg_pullup_fallible_input_bvt;
