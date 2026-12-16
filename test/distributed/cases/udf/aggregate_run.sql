-- Execution of CREATE AGGREGATE aggregates.
drop database if exists uda_run;
create database uda_run;
use uda_run;
create table t (g int, a bigint, d double, s varchar(10));
insert into t values (1, 1, 1.5, 'x'), (1, 2, 2.5, 'y'), (2, 3, null, 'z'), (2, null, 4.0, null), (3, null, null, 'w');

-- a Starlark function is called on NULL input: avg_step skips it, lax_step does not
create function avg_step(s double, n bigint, x double) returns (s double, n bigint) language starlark as 'def main(s, n, x): return (s, n) if x == None else (s + x, n + 1)' handler 'main';
create function lax_step(s double, n bigint, x double) returns (s double, n bigint) language starlark as 'def main(s, n, x): return (s + x, n + 1)' handler 'main';
create function avg_combine(s double, n bigint, s2 double, n2 bigint) returns (s double, n bigint) language starlark as 'def main(s, n, s2, n2): return (s + s2, n + n2)' handler 'main';
create function add_one(x bigint) returns bigint language sql as '$1 + 1';
-- a builtin SFUNC with and without a COMBINEFUNC; '+' is strict and has no
-- INITCOND, so the first non-NULL input is the state
create aggregate my_sum (bigint) (sfunc = '+', stype = bigint, combinefunc = '+');
create aggregate my_sum1 (bigint) (sfunc = '+', stype = bigint);
-- a multi-value state, a FINALFUNC and an INITCOND
create aggregate my_avg (double) (sfunc = avg_step, stype = (double, bigint), combinefunc = avg_combine, finalfunc = '/', initcond = (0, 0));
create aggregate lax_avg (double) (sfunc = lax_step, stype = (double, bigint), finalfunc = '/', initcond = (0, 0));
create aggregate plus_one (bigint) (sfunc = '+', stype = bigint, finalfunc = add_one);
-- INITCOND literals: negative numbers and quoted strings
create aggregate from_minus (bigint) (sfunc = '+', stype = bigint, initcond = -5);
create aggregate cat (varchar) (sfunc = concat, stype = text, initcond = '');
create aggregate quoted (varchar) (sfunc = concat, stype = text, initcond = 'it''s:');

select g, my_sum(a), my_sum1(a), sum(a), my_avg(d), avg(d), plus_one(a) from t group by g order by g;
select my_sum(a), my_sum1(a), my_avg(d), plus_one(a), cat(s) from t;
select g, from_minus(a), quoted(s) from t group by g order by g;
-- a strict SFUNC skips NULL inputs, and a group of them only is NULL; a
-- SFUNC called on NULL input gets the NULL
select g, cat(s), my_sum(a) from t where g >= 2 group by g order by g;
select lax_avg(d) from t where g = 1;
select lax_avg(d) from t;
select g, my_sum(a) from t group by g having my_sum(a) > 2 order by my_sum(a);
-- without a COMBINEFUNC an aggregate is order-sensitive: it takes its rows
-- in the order of its input
create aggregate cat_in_order (varchar) (sfunc = concat, stype = text, initcond = '');
select cat_in_order(s) from (select s from t order by s desc) x;
-- no rows: the state of an empty input
select my_sum(a), my_avg(d), from_minus(a), quoted(s) from t where g > 3;
select g, my_sum(a) from t where g > 3 group by g;

-- views and prepared statements
create view v as select g, my_avg(d) m from t group by g;
select * from v order by g;
prepare s1 from 'select my_sum(a) from t where g = ?';
set @g = 1;
execute s1 using @g;
deallocate prepare s1;

-- many rows and groups agree with the builtin aggregates, in one stage, in
-- two and when the group operator spills
create table big (g int, v bigint);
insert into big select result % 1000, result from generate_series(1, 200000) g;
select count(*), sum(s1 = s), sum(s2 = s), sum(abs(m - a) < 1e-6), sum(l = n) from (select g, my_sum(v) s1, my_sum1(v) s2, sum(v) s, my_avg(v) m, avg(v) a, length(cat(cast(v % 10 as varchar))) l, count(v) n from big group by g) x;
select my_sum(v), my_sum1(v), sum(v), my_avg(v) from big;
set @saved_dop = @@max_dop;
set @saved_spill = @@agg_spill_mem;
set @@max_dop = 1;
set @@agg_spill_mem = 1000;
select count(*), sum(s1 = s), sum(abs(m - a) < 1e-6) from (select v % 50000 g, my_sum(v) s1, sum(v) s, my_avg(v) m, avg(v) a from big group by v % 50000) x;
-- @regex("SpillRows=[1-9][0-9]*", true)
explain (analyze true) select v % 50000 g, my_sum(v), my_avg(v) from big group by v % 50000;
-- an aggregate without a COMBINEFUNC is not spilled
select count(*), sum(s1 = s) from (select v % 50000 g, my_sum1(v) s1, sum(v) s from big group by v % 50000) x;
-- @regex("SpillRows=[1-9]", false)
explain (analyze true) select v % 50000 g, my_sum1(v) from big group by v % 50000;
set @@max_dop = @saved_dop;
set @@agg_spill_mem = @saved_spill;

drop database uda_run;
