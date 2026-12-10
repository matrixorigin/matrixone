-- @suite
-- @case
-- @desc: implied anti joins preserve duplicates, NULLs and non-implied filters
-- @label:bvt
drop database if exists anti_join_containment;
create database anti_join_containment;
use anti_join_containment;
create table x(id int primary key, k int);
create table a(k int, v int);
insert into x values (1,1),(2,1),(3,2),(4,3),(5,null),(6,4),(7,5);
insert into a values (1,null),(1,null),(2,10),(3,10),(3,null),(5,10),(5,-20),(null,10),(null,-20);

-- The filtered witness is contained in the broad witness. Both logical
-- association orders must preserve the broad anti join exactly once.
select id from x where not exists (select 1 from a where a.k=x.k and a.v>0) and not exists (select 1 from a where a.k=x.k) order by id;
select id from x where not exists (select 1 from a where a.k=x.k) and not exists (select 1 from a where a.k=x.k and a.v>0) order by id;

-- Independent oracle for these rows.
select id from x where not exists (select 1 from a where a.k=x.k) order by id;

-- The two filters are independent. Removing either one would incorrectly
-- admit or reject rows; in particular ids 1 and 2 must survive here.
select id from x where not exists (select 1 from a where a.k=x.k and a.v>0) and not exists (select 1 from a where a.k=x.k and a.v<0) order by id;

-- Empty witnesses retain every input row, including duplicate and NULL keys.
delete from a;
select id from x where not exists (select 1 from a where a.k=x.k and a.v>0) and not exists (select 1 from a where a.k=x.k) order by id;

-- Projected witnesses bound to different columns must both survive: the
-- containment proof cannot equate their keys through the slot positions.
-- Row id=4 is the distinguishing row: its k matches a.v but not a.k, so a
-- merge that dropped the v-witness would wrongly admit it.
insert into a values (1,null),(null,3);
select id from x where not exists (select 1 from (select k from a) p where p.k=x.k) and not exists (select 1 from (select v from a) q where q.v=x.k) order by id;

-- Positive control: the same projection on both witnesses keeps the
-- implied containment and the unchanged result.
select id from x where not exists (select 1 from (select k from a) p where p.k=x.k and p.k>0) and not exists (select 1 from (select k from a) q where q.k=x.k) order by id;
drop database anti_join_containment;
