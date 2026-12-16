-- Whole N-value results (RFC section 4.2): a whole call is a row value, and
-- f(x).* spreads its values.
drop database if exists udf_multi_value_whole;
create database udf_multi_value_whole;
use udf_multi_value_whole;
create table t (a int, b varchar(10));
insert into t values (1, 'x'), (2, 'yy'), (null, 'zzz'), (4, null);
create function pair(x int, s varchar(10)) returns (total bigint, label varchar(20)) language starlark as 'def pair(x, s): return None if x == None else [x * 2, (s or "") + "!"]' handler 'pair';
create function unnamed(x int) returns (int, int) language starlark as 'def main(x): return None if x == None else (x, x * x)' handler 'main';
create function sqlpair(x int) returns (lo int, hi int) language sql as 'select $1 - 1, $1 + 1';
create function combine(t bigint, l varchar(20), k int) returns varchar(40) language starlark as 'def main(t, l, k): return None if t == None else "%d:%s:%d" % (t, l, k)' handler 'main';

-- comparison with a row constructor and with another call
select a from t where pair(a, b) = (4, 'yy!') order by a;
select a from t where pair(a, b) <> (4, 'yy!') order by a;
select a, pair(a, b) <=> (null, null) as nullsafe from t order by a;
select a from t where unnamed(a) < (2, 0) order by a;
select a from t where unnamed(a) >= (2, 4) order by a;
select a from t where unnamed(a) = unnamed(a) order by a;
select a from t where sqlpair(a) = (0, 2) order by a;
-- IN with a list of rows and with a subquery
select a from t where unnamed(a) in ((1, 1), (4, 16)) order by a;
select a from t where pair(a, b) in (select a * 2, concat(b, '!') from t where a > 1) order by a;
-- NULL rules: a NULL value makes = NULL
select (1, null) = unnamed(1) as cmp;

-- .* in a select list, an argument list and a row constructor
select a, pair(a, b).* from t order by a;
select a, unnamed(a).* from t order by a;
select a, sqlpair(a).* from t order by a;
select a, combine(pair(a, b).*, a) as c from t order by a;
select a from t where (unnamed(a).*, a) = (2, 4, 2) order by a;
create view v as select a, pair(a, b).* from t;
select * from v order by a;
show create view v;
drop view v;
select x.total, x.label from (select pair(a, b).* from t) x order by x.total;

-- refused: arity, a whole call or .* where one value is needed
select a from t where unnamed(a) = (1, 1, 1);
select pair(a, b) from t;
select unnamed(a) + 1 from t;
select unnamed(a).* + 1 from t;
select a from t order by unnamed(a).*;
select abs(1).* from t;

drop database udf_multi_value_whole;
