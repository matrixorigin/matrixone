-- CREATE FUNCTION ... LANGUAGE starlark
drop database if exists udf_starlark;
create database udf_starlark;
use udf_starlark;

-- LANGUAGE takes an identifier or a string; the handler defaults to main.
-- mo-tester strips leading blanks from continuation lines, so multi-line
-- bodies are written with \n escapes.
create function sl_add(a int, b int) returns int language 'starlark' as 'def main(a, b):\n    if a == None or b == None:\n        return None\n    return a + b\n';
select sl_add(1, 2), sl_add(null, 2), sl_add(-5, 5);
create function sl_rep(s varchar(20), n int) returns text language starlark as 'def rep(s, n):\n    return None if s == None or n == None else s * n' handler 'rep';
create function sl_half(x double) returns double language starlark as 'def main(x): return None if x == None else x / 2';
create function sl_flag(b bool, s char(3)) returns varchar(10) language starlark as 'def main(b, s): return s + "!" if b else s';
create function sl_u(a bigint unsigned) returns bigint unsigned language starlark as 'def main(a): return a';

drop table if exists t;
create table t(a int, b varchar(20), c double, d bool);
insert into t values (1, 'x', 1.5, true), (2, null, 2.5, false), (null, 'zz', null, true), (3, 'yy', -4.0, false);
select a, b, sl_rep(b, a), sl_add(a, 10), sl_half(c), sl_flag(d, b) from t order by a;
select a from t where sl_add(a, a) > 3 order by a;
select sum(sl_add(a, 1)) from t;
select sl_u(18446744073709551615);
-- RETURNS NULL ON NULL INPUT: a NULL row never reaches the handler (None + 1
-- would fail) and is NULL.
create function sl_strict(a int) returns int language starlark as 'def main(a): return a + 1' returns null on null input;
select a, sl_strict(a) from t order by a;
show create function sl_strict;

-- Implicit casts to the declared argument types.
select sl_add('7', 8), sl_half(3);

-- Every row is evaluated; the handler sees each value.
create function sl_tri(n bigint) returns bigint language starlark as 'def main(n):\n    s = 0\n    for i in range(n % 10):\n        s += i\n    return s';
select count(*), sum(sl_tri(result)) from generate_series(1, 100000) g;
select count(*) from generate_series(1, 100000) g where sl_tri(result) = 36;

-- Module globals are frozen after the body runs.
create function sl_state(a int) returns int language starlark as 'seen = []\ndef main(a):\n    seen.append(a)\n    return len(seen)';
select sl_state(1);

-- Results must fit the declared return type.
select sl_add(2147483647, 1);
create function sl_str(a int) returns int language starlark as 'def main(a): return str(a)';
select sl_str(1);
create function sl_none(s varchar(10)) returns varchar(10) language starlark as 'def main(s): return None';
select sl_none('abc');
create function sl_div(a int) returns int language starlark as 'def main(a): return a // 0';
select sl_div(1);

-- CREATE checks the body, the handler and the types.
create function sl_bad1(a int) returns int language starlark as 'def main(a, b): return a';
create function sl_bad2(a int) returns int language starlark as 'def other(a): return a';
create function sl_bad3(a int) returns int language starlark as 'main = 1';
create function sl_bad4(a int) returns int language starlark as 'def main(a) return a';
create function sl_bad5(a int) returns int language starlark as 'x = 1 // 0';
create function sl_bad6(a decimal(10, 2)) returns int language starlark as 'def main(a): return 1';
create function sl_bad7(a int) returns date language starlark as 'def main(a): return 1';
create function sl_bad8(a int) returns int language starlark as 'def main(a): return a' handler 'not.valid';
create function sl_bad9(a int) returns int language starlark import 'lib.star';
select name from mo_catalog.mo_user_defined_function where db = 'udf_starlark' and name like 'sl_bad%';

-- REPLACE publishes a new revision; a prepared statement sees it.
prepare s1 from 'select sl_add(?, ?)';
set @a = 3;
set @b = 4;
execute s1 using @a, @b;
create or replace function sl_add(a int, b int) returns int language starlark as 'def main(a, b): return a * b';
execute s1 using @a, @b;
deallocate prepare s1;
-- FLOAT and DOUBLE results are finite and in range.
create function sl_big(a int) returns double language starlark as 'def main(a): return int("1" + "0" * 400) if a else float("inf")';
select sl_big(1);
select sl_big(0);

-- A handler must be a def or lambda, whose arity CREATE can check.
create function sl_len(s varchar(10)) returns int language starlark as 'main = len';
create function sl_lambda(s varchar(10)) returns int language starlark as 'main = lambda s: len(s)';
select sl_lambda('abc');

-- The built-in behind a Starlark function is not callable from SQL.
select __mo_starlark_udf('{"definition_schema_version":1,"handler":"main","source":"def main(): return 1"}', cast(null as bigint));

-- json and jq(query, json_text) are available; jq returns JSON text.
create function sl_jq(doc varchar(200), q varchar(50)) returns text language starlark as 'def main(doc, q): return None if doc == None else jq(q, doc)';
create function sl_total(doc varchar(200)) returns double language starlark as 'def main(doc):\n    d = json.decode(doc)\n    return d["price"] * d["qty"]';
create function sl_keys(doc varchar(200)) returns varchar(100) language starlark as 'def main(doc): return ",".join(json.decode(jq("keys", doc)))';
select sl_jq('{"a":[1,2,3]}', '.a | add'), sl_jq('{"a":[1,2]}', '.a[]'), sl_jq('{"a":[]}', '.a[]'), sl_jq(null, '.');
select sl_total('{"price": 2.5, "qty": 4}'), sl_keys('{"b": 1, "a": 2}');
select sl_jq('{}', '.a +');
select name, language from mo_catalog.mo_user_defined_function where db = 'udf_starlark' order by name;
select count(*) from mo_catalog.mo_function_revisions r join mo_catalog.mo_user_defined_function f on r.function_id = f.function_id
where f.db = 'udf_starlark' and f.name = 'sl_add' and r.language = 'starlark' and r.definition_schema_version = 1 and r.security_type = 'DEFINER';

-- A cloned database gets its own copy.
drop database if exists udf_starlark_clone;
create database udf_starlark_clone clone udf_starlark;
use udf_starlark_clone;
select sl_add(5, 6), sl_flag(true, 'ok');
drop database udf_starlark_clone;

use udf_starlark;
-- MODE VECTOR calls main(n, a, ...) once per batch with a frozen list of n
-- values per argument, NULL as None; it returns a list or tuple of n values.
create function sl_vec(a int, b varchar(20)) returns varchar(64) language starlark as 'def main(n, a, b):\n    return ["%d:%s:%s" % (n, a[i], b[i]) for i in range(n)]' mode vector;
select a, sl_vec(a, b) from t order by a;
select a, sl_vec(a, 'k') from t where a > 1 order by a;
select a from t where sl_vec(a, b) like '4:None%';
show create function sl_vec;
create function sl_vec_pair(a int) returns (lo int, hi varchar(10)) language starlark as 'def main(n, a):\n    return ([None if x == None else x * 10 for x in a], [None if x == None else str(x) for x in a])' mode vector;
select a, sl_vec_pair(a).lo, sl_vec_pair(a).hi from t order by a;
create function sl_vec_short(a int) returns int language starlark as 'def main(n, a): return a[:1]' mode vector;
select sl_vec_short(a) from t;
create function sl_vec_mutate(a int) returns int language starlark as 'def main(n, a):\n    a.append(1)\n    return a' mode vector;
select sl_vec_mutate(a) from t;
create function sl_vec_scalar(a int) returns int language starlark as 'def main(a): return a' mode vector;
create function sql_vec(a int) returns int language sql as '$1' mode vector;
-- As in MySQL, a partition expression calls built-in functions only.
create table sl_part(a int) partition by hash(sl_add(a, 1)) partitions 2;
create table sl_part(a int) partition by range(sl_add(a, 1)) (partition p0 values less than (10), partition p1 values less than maxvalue);

drop function sl_add(int, int);
select sl_add(1, 2);
drop database udf_starlark;
