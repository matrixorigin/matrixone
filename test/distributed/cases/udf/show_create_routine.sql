-- SHOW CREATE FUNCTION and SHOW CREATE PROCEDURE (#9026): the statement each
-- routine's catalog row defines, which replays to the same routine.
drop database if exists show_create_routine;
create database show_create_routine;
use show_create_routine;
create table t_base (id int primary key, v int);
insert into t_base values (1, 5), (2, 15);

create function f_lookup(p_id int) returns int language sql as 'select v from t_base where id = $1';
show create function f_lookup;
show create function show_create_routine.f_lookup;
-- an overload: a row each; the catalog keeps VARCHAR without its width
create function f_lookup(p varchar(20)) returns varchar(30) language sql as 'concat($1, ''!'')';
show create function f_lookup;

-- values, script languages, table functions and aggregates
create function pair(a int) returns (s bigint, label varchar(10)) language sql as 'select $1 + 1, ''x''';
show create function pair;
create function inc(a bigint) returns bigint language starlark as 'def main(a): return a + 1' handler 'main';
show create function inc;
create function jx(a json) returns int language jq as '.[0].a';
show create function jx;
create function rows_of(n decimal(12,3)) returns table (id int, v varchar(5)) language sql as 'select 1, ''a''';
show create function rows_of;
create aggregate my_sum (int) (sfunc = '+', stype = bigint, combinefunc = '+', initcond = 0);
show create function my_sum;

-- a body with a quote and a backslash, under each escaping mode
create function quoted() returns varchar(10) language sql as 'concat(''it''''s'', ''\\\\'')';
show create function quoted;
select quoted();
set sql_mode = 'NO_BACKSLASH_ESCAPES';
create function quoted_nbe() returns varchar(10) language sql as 'concat(''a\b'', ''c'')';
show create function quoted_nbe;
set sql_mode = default;

create procedure p_dml(in p_id int, inout p_delta int, out p_v varchar(10))
'begin
update t_base set v = v + p_delta where id = p_id;
select id, v from t_base where id = p_id;
end';
show create procedure p_dml;
show create procedure show_create_routine.p_dml;

-- parameters whose names need quoting, next to an unnamed one: the shown
-- statement replays to the same routine
create function f_quoted(`unit price` int, `a``b` int, int) returns int language sql as '$1 + $2 + $3';
show create function f_quoted;
drop function f_quoted(int, int, int);
create function `f_quoted`(`unit price` int, `a``b` int, int) returns int language sql as '$1 + $2 + $3';
show create function f_quoted;
select f_quoted(1, 2, 3);
create procedure p_quoted(in `unit price` int, out `select` int)
'begin
set `select` = `unit price` * 2;
end';
show create procedure p_quoted;
drop procedure p_quoted;
create procedure `p_quoted`(IN `unit price` int, OUT `select` int) LANGUAGE 'sql' 'begin
set `select` = `unit price` * 2;
end';
show create procedure p_quoted;
call p_quoted(21, @doubled);
select @doubled;

show create function no_such_function;
show create procedure no_such_procedure;
show create function no_such_db.f_lookup;

drop database show_create_routine;
-- teardown: dropping the database removes its routines
select count(*) from mo_catalog.mo_user_defined_function where db = 'show_create_routine';
select count(*) from mo_catalog.mo_stored_procedure where db = 'show_create_routine';
