-- ORDER BY in a call of a CREATE AGGREGATE aggregate.
drop database if exists uda_order;
create database uda_order;
use uda_order;
create table t (g int, k int, s varchar(10));
insert into t values (1, 3, 'c'), (1, 1, 'a'), (1, 2, 'b'), (2, null, 'n'), (2, 5, 'e'), (2, 4, 'd'), (3, 7, 'q');
create aggregate cat (varchar) (sfunc = concat, stype = text, initcond = '');
create aggregate cat_c (varchar) (sfunc = concat, stype = text, initcond = '', combinefunc = concat);
create aggregate my_sum1 (bigint) (sfunc = '+', stype = bigint);

-- each group takes its rows in key order, whatever order they arrive in;
-- calls of one query sort by keys of their own
select g, cat(s order by k), cat(s order by k desc), cat_c(s order by s desc) from t group by g order by g;
-- NULL keys come first ascending and last descending
select cat(s order by k), cat(s order by k desc) from t;
-- an ordinal key is the argument; an expression key; several keys
select g, cat(s order by 1 desc) from t group by g order by g;
select cat(s order by -k), cat(s order by g desc, k) from t where k is not null;
-- a literal key orders nothing
select cat(s order by 'x') from t where g = 3;
-- an aggregate that does not depend on order gives the same result
select g, my_sum1(k order by s desc), sum(k) from t group by g order by g;
-- the plan shows the ORDER BY
explain select g, cat(s order by k desc) from t group by g;
-- errors
select cat(s order by 2) from t;
select abs(k order by s) from t;
select cat(s order by sum(k)) from t;

-- views and prepared statements keep the ORDER BY
create view v as select g, cat(s order by k desc) c from t group by g;
select * from v order by g;
prepare s1 from 'select cat(s order by k desc) from t where g = ?';
set @g = 1;
execute s1 using @g;
deallocate prepare s1;

-- many rows agree with GROUP_CONCAT's ORDER BY, in one stage, in two, and
-- when the group operator spills: an ordered call merges partial states
-- though its aggregate has no COMBINEFUNC
create table big (g int, v bigint);
insert into big select result % 100, result from generate_series(1, 10000) g;
select count(*), sum(c = gc), sum(d = gc) from (select g, cat(cast(v as varchar) order by v desc) c, cat_c(cast(v as varchar) order by v desc) d, group_concat(v order by v desc separator '') gc from big group by g) x;
set @saved_dop = @@max_dop;
set @saved_spill = @@agg_spill_mem;
set @@max_dop = 1;
set @@agg_spill_mem = 1000;
select count(*), sum(c = gc) from (select v % 5000 g, cat(cast(v as varchar) order by v desc) c, group_concat(v order by v desc separator '') gc from big group by v % 5000) x;
-- @regex("SpillRows=[1-9][0-9]*", true)
explain (analyze true) select v % 5000 g, cat(cast(v as varchar) order by v desc) from big group by v % 5000;
set @@max_dop = @saved_dop;
set @@agg_spill_mem = @saved_spill;

drop database uda_order;
