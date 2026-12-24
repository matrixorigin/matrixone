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
-- Even direct inputs can fail inside an aggregate. Only group 1 survives.
create table c(k int, object_key varchar(10), v bigint, amount decimal(38,0));
insert into c values (1, 'a', 7, 7),
                     (2, null, 9, 99999999999999999999999999999999999999),
                     (2, 'b', 8, 99999999999999999999999999999999999999);
-- @ignore:0
select mo_ctl('dn', 'flush', 'agg_pullup_input.c');
analyze table c;
select d.k, d.j
from (select k, json_objectagg(object_key, v) as j from c group by k) d
join b on d.k = b.k where b.v = 1;
show warnings;
-- A failed INSERT SELECT must leave the destination empty.
create table dst(k int, j json);
insert into dst
select d.k, d.j
from (select k, json_objectagg(object_key, v) as j from c group by k) d
join b on d.k = b.k where b.v = 1;
select count(*) from dst;
select d.k, d.s
from (select k, sum(amount) as s from c group by k) d
join b on d.k = b.k where b.v = 1;
select d.k, d.a
from (select k, avg(amount) as a from c group by k) d
join b on d.k = b.k where b.v = 1;

-- Repair the filtered group and retry the same insert.
update c set object_key = 'c', amount = 0 where object_key is null;
insert into dst
select d.k, d.j
from (select k, json_objectagg(object_key, v) as j from c group by k) d
join b on d.k = b.k where b.v = 1;
select * from dst order by k;
drop database agg_pullup_input;
