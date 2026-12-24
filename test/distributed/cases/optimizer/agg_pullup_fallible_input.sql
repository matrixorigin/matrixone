-- @suite
-- @case
-- @desc: A selective join must preserve errors in discarded aggregate inputs (#34859, #35649)
-- @label:bvt

drop database if exists agg_pullup_input;
create database agg_pullup_input;
use agg_pullup_input;

create table a(k int, minv bigint);
insert into a values (1, -7), (2, -9223372036854775808);
-- The join key is the second scan column but the first grouping output.
create table b(v int, k int primary key);
insert into b values (1, 1), (0, 2);
-- Supply statistics for the selective join.
-- @ignore:0
select mo_ctl('dn', 'flush', 'agg_pullup_input.a');
-- @ignore:0
select mo_ctl('dn', 'flush', 'agg_pullup_input.b');
analyze table a;
analyze table b;

-- Group 2 must evaluate ABS(BIGINT_MIN) even though it does not match.
select d.k, d.s
from (select k, sum(abs(minv)) as s from a group by k) d
join b on d.k = b.k where b.v = 1;
show warnings;

-- A direct column remains eligible and returns the surviving group.
select d.k, d.s
from (select k, sum(minv) as s from a group by k) d
join b on d.k = b.k where b.v = 1;

update a set minv = -9 where k = 2;
select d.k, d.s
from (select k, sum(abs(minv)) as s from a group by k) d
join b on d.k = b.k where b.v = 1;
drop database agg_pullup_input;
