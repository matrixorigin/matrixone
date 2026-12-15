-- Functions that return several values: RETURNS (t1, ..., tN), picked with
-- f(x).k or f(x).name (issue #34440).
drop database if exists udf_multi_value;
create database udf_multi_value;
use udf_multi_value;
create table t (a int, b varchar(10));
insert into t values (1, 'x'), (2, 'yy'), (null, 'zzz'), (4, null);

-- Starlark: a tuple or list of N values; named values.
create function sl_pair(x int, s varchar(10)) returns (total bigint, label varchar(20)) language starlark as 'def sl_pair(x, s): return None if x == None else [x * 2, (s or "") + "!"]' handler 'sl_pair';
select a, b, sl_pair(a, b).total, sl_pair(a, b).2, sl_pair(a, b).LABEL from t order by a;
-- None for the whole result is a row whose values are all NULL.
-- A space may follow the dot; a space before ".2" makes it a number, so
-- "f(x) .2" is an error, not a value index.
select sl_pair(3, 'q'). 1 as spaced;
select sl_pair(3, 'q') .2 as spaced_label;
select a from t where sl_pair(a, b).1 > 2 order by a;
select sl_pair(a, b).total % 4 as k, count(*) from t group by sl_pair(a, b).total % 4 order by k;
-- a value named `1` is not value 1, also as a GROUP BY key
create function num_name(x int) returns (lo int, `1` int) language starlark as 'def main(x): return (x, None if x == None else x + 100)' handler 'main';
select num_name(a).1 as pos, num_name(a).`1` as named from t group by num_name(a).1, num_name(a).`1` order by pos;

-- jq: one output, an array of N values; unnamed values.
create function jq_pair(x int) returns (bigint, varchar(10)) language jq as '[$x + 1, ($x | tostring)]';
select a, jq_pair(a).1, jq_pair(a).2 from t where a is not null order by a;

-- SQL: one row of expressions inlines; a query keeps its meaning.
create function sql_row(x int, s varchar(10)) returns (dbl bigint, msg varchar(20), half double) language sql as 'select $1 * 2, concat($2, "!"), $1 / 2';
select a, sql_row(a, b).dbl, sql_row(a, b).msg, sql_row(a, b).3 from t order by a;
create function sql_query(x int) returns (n bigint, c bigint) language sql as 'select $1, count(*) from t where a <= $1';
select a, sql_query(a).n, sql_query(a).c from t order by a;

-- Errors.
select sl_pair(1, 'a');
select sl_pair(1, 'a').3;
select sl_pair(1, 'a').0;
select sl_pair(1, 'a').sum;
select jq_pair(1).total;
select abs(1).1;
create function single(x int) returns int language starlark as 'def single(x): return x' handler 'single';
select single(1).1;
create function bad_len(x int) returns (bigint, bigint) language starlark as 'def bad_len(x): return (x,)' handler 'bad_len';
select bad_len(1).1;
create function bad_type(x int) returns (bigint, bigint) language starlark as 'def bad_type(x): return (x, "no")' handler 'bad_type';
select bad_type(1).1;
create function jq_bad(x int) returns (bigint, bigint) language jq as '$x';
select jq_bad(1).1;
create function sql_bad(x int) returns (bigint, bigint) language sql as '$1 + 1';
select sql_bad(1).1;
create function sql_bad2(x int) returns (bigint, bigint) language sql as 'select * from t';
select sql_bad2(1).1;
create function dup(x int) returns (v int, V int) language sql as 'select $1, $1';
create function mixed(x int) returns (v int, int) language sql as 'select $1, $1';
create function one(x int) returns (int) language sql as 'select $1';
select f(1).1e3;
select f(1).5.2;

-- Views keep the pick; a rename that removes the value breaks them.
create view v as select a, sl_pair(a, b).label as l, sql_row(a, b).2 as m from t;
show create view v;
select * from v order by a;
prepare s1 from 'select sl_pair(a, b).total from t order by a';
execute s1;
-- a second EXECUTE reuses the compiled plan: it still picks its value
execute s1;
prepare s2 from 'select jq_pair(a).2 from t where a is not null order by a';
execute s2;
execute s2;
deallocate prepare s2;
-- EXPLAIN shows the value picked
-- @regex("Output: __mo_jq_udf[(].*[)][.]2 ",true)
explain verbose select jq_pair(a).2 from t;
create or replace function sl_pair(x int, s varchar(10)) returns (sum bigint, label varchar(20)) language starlark as 'def sl_pair(x, s): return (x, s)' handler 'sl_pair';
execute s1;
select * from v order by a;
deallocate prepare s1;

-- Catalog: rettype TUPLE(N); the values live in the body.
select name, rettype from mo_catalog.mo_user_defined_function where db = 'udf_multi_value' and name in ('sl_pair', 'jq_pair', 'sql_row', 'sql_query') order by name;

-- Clone copies the functions with their values.
drop view v;
drop database if exists udf_multi_value_clone;
create database udf_multi_value_clone clone udf_multi_value;
use udf_multi_value_clone;
select sl_pair(3, 'z').sum, jq_pair(3).2, sql_row(3, 'z').msg, sql_query(2).c;
drop database udf_multi_value_clone;

-- Account restore brings the functions back with their values.
drop snapshot if exists udf_multi_value_snapshot;
drop account if exists udf_multi_value_target;
drop account if exists udf_multi_value_source;
create account udf_multi_value_source admin_name = 'udf_admin' identified by '111';
create account udf_multi_value_target admin_name = 'udf_admin' identified by '111';
-- @session:id=1&user=udf_multi_value_source:udf_admin&password=111
create database udf_restore;
use udf_restore;
create function r_pair(x int) returns (lo int, hi int) language starlark as 'def r_pair(x): return (x - 1, x + 1)' handler 'r_pair';
create function r_sql(x int) returns (lo int, hi int) language sql as 'select $1 - 10, $1 + 10';
create function r_jq(x int) returns (int, int) language jq as '[$x, $x]';
select r_pair(5).hi, r_sql(5).lo, r_jq(5).2;
-- @session
create snapshot udf_multi_value_snapshot for account udf_multi_value_source;
-- @session:id=1&user=udf_multi_value_source:udf_admin&password=111
use udf_restore;
create or replace function r_pair(x int) returns (lo int, hi int) language starlark as 'def r_pair(x): return (x - 100, x + 100)' handler 'r_pair';
select r_pair(5).hi as source_value;
-- @session
restore account udf_multi_value_source{snapshot="udf_multi_value_snapshot"} to account udf_multi_value_target;
-- @session:id=2&user=udf_multi_value_target:udf_admin&password=111
use udf_restore;
select r_pair(5).hi, r_pair(5).lo, r_sql(5).hi, r_jq(5).1;
-- @session
drop snapshot udf_multi_value_snapshot;
drop account udf_multi_value_target;
drop account udf_multi_value_source;

drop database udf_multi_value;
