-- Calls of CREATE AGGREGATE aggregates: binding, EXPLAIN, views.
drop database if exists uda_bind;
create database uda_bind;
use uda_bind;
create table t (g int, a int, d double);
insert into t values (1, 1, 1.5), (1, 2, 2.5), (2, 3, null), (2, null, 4.0);

create function avg_step(s double, n bigint, x double) returns (s double, n bigint) language starlark as 'def main(s, n, x): return (s + x, n + 1)' handler 'main';
create function add_one(x bigint) returns bigint language sql as '$1 + 1';
create function add_g(x bigint) returns bigint language sql as '$1 + g';
create aggregate my_sum (bigint) (sfunc = '+', stype = bigint, combinefunc = '+');
create aggregate my_avg (double) (sfunc = avg_step, stype = (double, bigint), finalfunc = '/', initcond = (0, 0));
create aggregate plus_one (bigint) (sfunc = '+', stype = bigint, finalfunc = add_one);
create aggregate leaks (bigint) (sfunc = '+', stype = bigint, finalfunc = add_g);

-- an argument is cast to the declared type; EXPLAIN shows the aggregate
-- @separator:table
explain select g, my_sum(a), my_avg(d), plus_one(a) from t group by g;
-- @separator:table
explain select my_sum(a) + 1 from t having my_sum(a) > 1;

-- a function of an aggregate reads only its arguments
explain select leaks(a) from t;
-- an aggregate is not allowed where aggregates are not, and does not nest
select g from t where my_sum(a) > 1;
select my_sum(sum(a)) from t;
select my_sum(a, a) from t;
-- the aggregate that runs a user-defined aggregate is not callable
select __mo_uda(a) from t;
-- a scalar UDF is still a scalar UDF
select add_one(a) from t where a = 1;

-- a view binds the aggregate of its database
create view v as select g, my_sum(a) s from t group by g;
desc v;
-- @separator:table
explain select * from v;
drop aggregate my_sum(bigint);
explain select * from v;

drop database uda_bind;
