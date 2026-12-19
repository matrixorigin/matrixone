-- CREATE FUNCTION ... LANGUAGE jq
drop database if exists udf_jq;
create database udf_jq;
use udf_jq;

-- The input "." is the array of all arguments; $ARGS is the same array,
-- and every argument is also $name.
create function jq_add(a int, b int) returns int language jq as '$a + $b';
create function jq_sum(a int, b int, c int) returns int language jq as 'add';
create function jq_args(a int, b varchar(5)) returns json language jq as '{input: ., args: $ARGS, same: ($ARGS == .), n: length, b: $b}';
select jq_sum(1, 2, 3), jq_args(1, 'x'), jq_args(null, null);
select jq_add(1, 2), jq_add(-5, 5);
-- The program sees NULL arguments as null: in jq, null + 1 is 1.
select jq_add(null, 2), jq_add(1, null), jq_add(null, null);
create function jq_or(a int, b int) returns int language 'jq' as 'if any(.[]; . == null) then null else .[0] + .[1] end';
select jq_or(null, 2), jq_or(3, 4);

drop table if exists t;
create table t(id int, doc json, k varchar(20));
insert into t values (1, '{"name":"ann","tags":["x","y"],"price":2.5,"qty":4}', 'name'), (2, '{"name":"bob","tags":[],"price":4,"qty":1}', 'price'), (3, null, 'name'), (4, '{"name":null}', 'name');

-- JSON in and out; a null result is SQL NULL.
create function jget(doc json, k varchar(20)) returns json language jq as '$doc[$k]';
create function ntags(doc json) returns int language jq as '$doc.tags | length';
create function total(doc json) returns double language jq as '.[0] | if .price == null then null else .price * .qty end';
create function label(doc json) returns varchar(40) language jq as '.[0] | "\\(.name):\\(.tags | join(","))"';
select id, jget(doc, k), ntags(doc), total(doc) from t order by id;
select id, label(doc) from t where id < 3 order by id;
select id from t where ntags(doc) > 1;

create function mk(name varchar(20), n int) returns json language jq as '{name: $name, n: $n, all: .}';
select mk('z', 3), mk(null, 1);

create function jq_u(a bigint unsigned) returns bigint unsigned language jq as '.[0]';
select jq_u(18446744073709551615);
create function jq_flag(b bool) returns bool language jq as '$b | not';
select jq_flag(true), jq_flag(false), jq_flag(null);

-- Implicit casts to the declared argument types.
select jq_add('7', 8);

-- Every row is evaluated.
create function jq_mod(n bigint) returns bigint language jq as '$n % 10';
select count(*), sum(jq_mod(result)) from generate_series(1, 100000) g;

-- No result is NULL; more than one is an error.
create function jq_none(a int) returns int language jq as 'empty';
select jq_none(1);
create function jq_two(a int) returns int language jq as '$a, $a';
select jq_two(1);
create function jq_all(a int) returns json language jq as '[$a, $a]';
select jq_all(1);

-- Results must fit the declared return type.
select jq_add(2147483647, 1);
create function jq_half(a int) returns int language jq as '$a / 2';
select jq_half(4);
select jq_half(3);
create function jq_str(a int) returns int language jq as '$a | tostring';
select jq_str(1);
create function jq_err(a int) returns int language jq as 'error("boom")';
select jq_err(1);

create function jq_inf(a int) returns double language jq as 'if $a == 0 then infinite else 1e308 * 10 end';
select jq_inf(0);
select jq_inf(1);

-- The built-in behind a jq function is not callable from SQL.
select __mo_jq_udf('{"definition_schema_version":1,"source":"1","arg_names":[]}', cast(null as bigint));

-- The body is checked at CREATE; a rejected CREATE writes nothing.
create function bad_syntax(a int) returns int language jq as '. +';
create function bad_var(a int) returns int language jq as '$nope';
create function bad_arg(a date) returns int language jq as '.';
create function bad_ret(a int) returns decimal(10, 2) language jq as '.';
create function bad_handler(a int) returns int language jq as '.' handler 'main';
create function bad_import(a int) returns int language jq import 'lib.jq';
select count(*) from mo_catalog.mo_user_defined_function where db = 'udf_jq' and name like 'bad%';

-- A cached plan sees REPLACE.
prepare s from select jq_add(3, 4);
execute s;
create or replace function jq_add(a int, b int) returns int language jq as '$a * $b';
execute s;
deallocate prepare s;

select name, language from mo_catalog.mo_user_defined_function where db = 'udf_jq' order by name;
select count(*) from mo_catalog.mo_function_revisions r join mo_catalog.mo_user_defined_function f on r.function_id = f.function_id
where f.db = 'udf_jq' and f.name = 'jq_add' and r.language = 'jq' and r.definition_schema_version = 1 and r.security_type = 'DEFINER';

-- A cloned database gets its own copy.
drop database if exists udf_jq_clone;
create database udf_jq_clone clone udf_jq;
use udf_jq_clone;
select jq_add(5, 6), jget(cast('{"a":1}' as json), 'a');
drop database udf_jq_clone;

use udf_jq;
-- MODE VECTOR runs the program once per batch: . and $ARGS are the array of
-- the rows, $name is a column, and the program emits one array of n results.
create function jq_vec(id int, k varchar(20)) returns varchar(64) language jq as '. as $rows | [range(length) as $i | "\\(length):\\($id[$i]):\\($rows[$i][1])"]' mode vector;
select id, jq_vec(id, k) from t order by id;
select id, jq_vec(id, 'c') from t where id > 2 order by id;
show create function jq_vec;
create function jq_vec_pair(id int) returns (lo int, hi varchar(10)) language jq as '$id | map([. * 10, tostring])' mode vector;
select id, jq_vec_pair(id).lo, jq_vec_pair(id).hi from t order by id;
create function jq_vec_short(id int) returns int language jq as '$id[:1]' mode vector;
select jq_vec_short(id) from t;
create function jq_vec_many(id int) returns int language jq as '$id[]' mode vector;
select jq_vec_many(id) from t;
-- RETURNS NULL ON NULL INPUT: NULL rows never reach the program (null * 2
-- would fail), and their result is NULL.
create function jq_vec_null(id int) returns int language jq as '$id | map(. * 2)' mode vector returns null on null input;
select id, jq_vec_null(nullif(id, 2)) from t order by id;
create function jq_strict(id int) returns int language jq as '$id * 2' returns null on null input;
select id, jq_strict(nullif(id, 3)) from t order by id;
show create function jq_strict;
-- As in MySQL, a partition expression calls built-in functions only.
create table jq_part(id int) partition by hash(jq_add(id, 1)) partitions 2;

drop function jq_add(int, int);
select jq_add(1, 2);
drop database udf_jq;
