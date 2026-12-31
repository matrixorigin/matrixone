create function sql_sum (a int, b int) returns int language sql as '$1 + $2';
select sql_sum(1, 1) as ret;
create or replace function sql_sum (a int, b int) returns int language sql as '$1 - $2';
select sql_sum(3, 2) as ret;
drop function sql_sum(int, int);
create function drop_if_exists (p_id int) returns int language sql as '$1';
create or replace function drop_if_exists (p_id int) returns int language sql as '$1 + 1';
select drop_if_exists(2) as ret;
drop function if exists drop_if_exists(p_id int);
drop function if exists drop_if_exists(p_id int);
drop database if exists udf_db1;
create database udf_db1;
use udf_db1;
select name, db from mo_catalog.mo_user_defined_function where db = 'udf_db1';
create function helloworld () returns int language sql as 'select id from tbl1 limit 1';
select name, db from mo_catalog.mo_user_defined_function where db = 'udf_db1';
drop database if exists udf_db1;
select name, db from mo_catalog.mo_user_defined_function where db = 'udf_db1';
create function udf_db1.helloworld5 () returns int language sql as 'select id from tbl1 limit 1';
create database udf_db1;
use udf_db1;
create function udf_db1.helloworld5 () returns int language sql as 'select id from tbl1 limit 1';
drop function udf_db1.helloworld5();
drop function db2.helloworld5();
create function sql_nl() returns varchar language sql as $$select '\n'$$;
select hex(body) as body_hex from mo_catalog.mo_user_defined_function where name = 'sql_nl' and db = 'udf_db1';

drop table if exists udf_sql_mode_t;
create table udf_sql_mode_t(v varchar(10));
insert into udf_sql_mode_t values ('ok');
set sql_mode = 'PIPES_AS_CONCAT';
create function sql_mode_pipe() returns varchar language sql as $$select 'a'||'b'$$;
set sql_mode = '';
select sql_mode_pipe();
set sql_mode = 'ANSI_QUOTES';
create function sql_mode_ansi() returns varchar language sql as $$select "v" from "udf_sql_mode_t" limit 1$$;
set sql_mode = '';
select sql_mode_ansi();
drop function sql_mode_pipe();
drop function sql_mode_ansi();
drop table udf_sql_mode_t;
set sql_mode = default;

drop table if exists udf_lookup_base;
drop function if exists udf_lookup(int);
create table udf_lookup_base (id int primary key, v int);
insert into udf_lookup_base values (1, 5), (2, 15), (3, 25), (4, null);
create function udf_lookup(p_id int) returns int language sql as 'select v from udf_lookup_base where id = $1';
select udf_lookup(2) as lookup_2;
select id, udf_lookup(id) as lookup_v from udf_lookup_base order by id;
select id from udf_lookup_base where udf_lookup(id) >= 15 order by id;
drop function if exists udf_keep_second(int, int);
drop function if exists udf_lookup_const(int);
create function udf_keep_second(x int, y int) returns int language sql as '$2';
create function udf_lookup_const(x int) returns int language sql as 'select v from udf_lookup_base where id = 1';
-- @regex("Subquery returns more than 1 row", true)
select udf_keep_second((select v from udf_lookup_base), 7);
-- @regex("Subquery returns more than 1 row", true)
select udf_lookup_const((select v from udf_lookup_base));
select udf_keep_second((select v from udf_lookup_base where id = 0), 7) as empty_arg, udf_lookup_const(null) as null_arg;
select exists(select udf_keep_second((select v from udf_lookup_base), 7) from udf_lookup_base) as has_rows;
select exists(select udf_lookup_const((select v from udf_lookup_base)) from udf_lookup_base where id = 0) as no_rows;
select if(id < 0, udf_keep_second((select v from udf_lookup_base), 7), id) as branch_value from udf_lookup_base where id <= 2 order by id;
-- @regex("Subquery returns more than 1 row", true)
select if(id = 1, udf_keep_second((select v from udf_lookup_base), 7), id) from udf_lookup_base;
-- @metacmp(true)
select iff(id < 0, udf_keep_second((select v from udf_lookup_base), 7), id) as branch_value from udf_lookup_base where id <= 2 order by id;
-- @regex("Subquery returns more than 1 row", true)
select iff(id = 1, udf_keep_second((select v from udf_lookup_base), 7), id) from udf_lookup_base;
-- Conditional expressions within an omitted argument have their own demand boundary.
-- @metacmp(true)
select udf_keep_second(if(id < 0, (select v from udf_lookup_base), id), id) as nested_if,
       udf_keep_second(iff(id < 0, (select v from udf_lookup_base), id), id) as nested_iff,
       udf_keep_second(case when id < 0 then (select v from udf_lookup_base) else id end, id) as nested_case,
       udf_keep_second(if(id = 1, (select v from udf_lookup_base where id = 0), id), id) as nested_empty,
       udf_keep_second(ifnull(v, (select v from udf_lookup_base)), id) as nested_ifnull
from udf_lookup_base where id <= 2 order by id;
-- @regex("Subquery returns more than 1 row", true)
select udf_keep_second(if(id = 1, (select v from udf_lookup_base), id), id) from udf_lookup_base;
-- @regex("Subquery returns more than 1 row", true)
select udf_keep_second(iff(id = 1, (select v from udf_lookup_base), id), id) from udf_lookup_base;
-- @regex("Subquery returns more than 1 row", true)
select udf_keep_second(case when id = 1 then (select v from udf_lookup_base) else id end, id) from udf_lookup_base;
-- @regex("Subquery returns more than 1 row", true)
select udf_keep_second(ifnull(v, (select v from udf_lookup_base)), id) from udf_lookup_base;
drop function if exists udf_arg_vec(int);
create function udf_arg_vec(x int) returns vecf32(2) language sql as $$cast('[1,2]' as vecf32(2))$$;
select udf_arg_vec((select v from udf_lookup_base limit 1)) as kept_vector;
drop function udf_arg_vec(int);
drop function if exists udf_arg_hex(int);
create function udf_arg_hex(x int) returns varchar language sql as $$X'31'$$;
select cast(udf_arg_hex((select v from udf_lookup_base limit 1)) as unsigned) as numeric_value,
       maketime(1, 1, udf_arg_hex((select v from udf_lookup_base limit 1))) as seconds_value;
drop function udf_arg_hex(int);
drop sequence if exists udf_arg_seq;
create sequence udf_arg_seq start with 1;
select udf_keep_second(nextval('udf_arg_seq'), id) as kept from udf_lookup_base where id <= 2 order by id;
select exists(select udf_keep_second(nextval('udf_arg_seq'), 7) from udf_lookup_base) as skipped;
select exists(select udf_keep_second(nextval('udf_arg_seq'), null) from udf_lookup_base) as skipped_null;
select nextval('udf_arg_seq') as after_calls;
-- The lowered IFNULL condition and result share the first scalar argument.
select udf_keep_second(ifnull((select nextval('udf_arg_seq')), 0), 7) as kept_once;
select nextval('udf_arg_seq') as after_ifnull;
drop sequence udf_arg_seq;
select if(false, udf_lookup_const((select v from udf_lookup_base)), 7) as skipped_query;
-- @regex("Subquery returns more than 1 row", true)
select exists(select distinct udf_keep_second((select v from udf_lookup_base), id) from udf_lookup_base limit 1 offset 1);
drop user if exists udf_arg_user;
drop role if exists udf_arg_role;
create role udf_arg_role;
grant connect on account * to udf_arg_role;
create user udf_arg_user identified by '111' default role udf_arg_role;
create table udf_arg_public(id int);
insert into udf_arg_public values (1);
grant select on table udf_db1.udf_arg_public to udf_arg_role;
-- @session:id=1&user=sys:udf_arg_user:udf_arg_role&password=111
use udf_db1;
select udf_keep_second(1, id) as allowed from udf_arg_public;
select udf_keep_second((select v from udf_lookup_base limit 1), 7);
select exists(select udf_keep_second((select v from udf_lookup_base), 7) from udf_arg_public);
-- @session
drop user udf_arg_user;
drop role udf_arg_role;
drop table udf_arg_public;
drop function udf_keep_second(int, int);
drop function udf_lookup_const(int);
drop function udf_lookup(int);
drop table udf_lookup_base;

drop table if exists udf_marker_collision_base;
drop function if exists udf_marker_collision(int);
create table udf_marker_collision_base (`__mo_sql_udf_1_arg_1` int);
insert into udf_marker_collision_base values (7);
create function udf_marker_collision(p_id int) returns int language sql as 'select __mo_sql_udf_1_arg_1 from udf_marker_collision_base where $1 = $1';
select udf_marker_collision(cast(5 as int)) as collision_safe;
drop function udf_marker_collision(int);
drop table udf_marker_collision_base;
