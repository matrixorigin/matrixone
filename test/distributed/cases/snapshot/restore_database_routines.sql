-- RESTORE DATABASE brings back the database's functions and procedures, then
-- its views, which may call them.
drop snapshot if exists sn_rdr;
drop database if exists rdr;
create database rdr;
use rdr;
create table t(a int);
insert into t values (1),(2);
create function sf(x int) returns int language sql as '$1 + 1';
create function slf(x int) returns int language starlark as 'def main(x): return x * 10';
create function tf(n int) returns table(v int) language sql as 'select a + n from t';
create procedure sp() 'begin select 42 as answer; end';
create view v_sf as select a, sf(a) s, slf(a) l from t;
create view v_tf as select * from tf(10) q;
create snapshot sn_rdr for database rdr;

-- after DROP DATABASE
drop database rdr;
restore database rdr{snapshot="sn_rdr"};
use rdr;
select * from v_sf order by a;
select * from v_tf order by v;
call sp();

-- over the live database: routines are those of the snapshot
create or replace function sf(x int) returns int language sql as '$1 + 100';
create function extra(x int) returns int language sql as '$1';
drop procedure sp;
restore database rdr{snapshot="sn_rdr"};
use rdr;
select sf(1), slf(1);
select name from mo_catalog.mo_user_defined_function where db = 'rdr' order by name;
select * from v_sf order by a;
call sp();

drop snapshot sn_rdr;
drop database rdr;
