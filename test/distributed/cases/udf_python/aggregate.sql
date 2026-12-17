-- CREATE AGGREGATE over Python functions.
drop database if exists udf_python_aggregate;
create database udf_python_aggregate;
use udf_python_aggregate;
create table t (g int, a bigint);
insert into t values (1, 1), (1, 2), (2, 3), (2, null), (3, null);

create function py_step(s bigint, n bigint, x bigint) returns (s bigint, n bigint) language python as 'def py_step(ctx, s, n, x): return (s + x, n + 1)' handler 'py_step' returns null on null input;
create function py_comb(s bigint, n bigint, s2 bigint, n2 bigint) returns (s bigint, n bigint) language python as 'def py_comb(ctx, s, n, s2, n2): return (s + s2, n + n2)' handler 'py_comb';
create function py_fin(s bigint, n bigint) returns double language python as 'def py_fin(ctx, s, n): return None if n == 0 else s / n' handler 'py_fin';
create aggregate py_avg (bigint) (sfunc = py_step, stype = (bigint, bigint), combinefunc = py_comb, finalfunc = py_fin, initcond = (0, 0));
-- the routine's NULL policy makes the aggregate strict
create function py_max(s bigint, x bigint) returns bigint language python as 'def py_max(ctx, s, x): return max(s, x)' handler 'py_max' returns null on null input;
create aggregate py_strict_max (bigint) (sfunc = py_max, stype = bigint, combinefunc = py_max);

select g, py_avg(a), avg(a), py_strict_max(a), max(a) from t group by g order by g;
select py_avg(a), py_strict_max(a) from t;

drop database udf_python_aggregate;
