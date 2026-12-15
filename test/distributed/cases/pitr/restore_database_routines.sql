drop account if exists restore_pitr_routines_34637;
create account restore_pitr_routines_34637 admin_name 'root' identified by '111';
-- @session:id=1&user=restore_pitr_routines_34637:root&password=111
set time_zone = 'SYSTEM';
drop pitr if exists routine_p;
drop database if exists routine_db;
create database routine_db;
use routine_db;
create table t(id int primary key);
insert into t values (1);
create procedure p_before() 'begin select id from t order by id; end';
create function f_before() returns int language sql as 'select id from t limit 1';
create function f_rev() returns int language sql as 'select 1';
create pitr routine_p for database routine_db range 1 'h';
-- PITR accepts second precision; leave a second on each side of the recovery point.
-- @sleep:1
-- @capture:routine_recovery_point
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s');
-- @sleep:1
drop procedure p_before;
drop function f_before();
create procedure p_after() 'begin select 99 as id; end';
create function f_after() returns int language sql as 'select 99';
create or replace function f_rev() returns int language sql as 'select 99';
update t set id = 2;
restore database routine_db from pitr routine_p '{{routine_recovery_point}}';
use routine_db;
select id from t;
select name from mo_catalog.mo_stored_procedure where db = 'routine_db' order by name;
select name from mo_catalog.mo_user_defined_function where db = 'routine_db' order by name;
call p_before();
select f_before() as id;
select f_rev() as id;
call p_after();
select f_after() as id;
drop pitr routine_p;
drop database routine_db;
-- @session
drop account restore_pitr_routines_34637;
