-- Never silently restore an explicit cross-account request into the source.
drop snapshot if exists restore_target_db;
drop snapshot if exists restore_target_table;
drop snapshot if exists restore_target_sys;
drop snapshot if exists restore_target_regular;
drop database if exists rt31995;
drop account if exists rt31995_target;
drop account if exists rt31995_source;
create account rt31995_target admin_name 'admin' identified by '111';
create account rt31995_source admin_name 'admin' identified by '111';
create database rt31995;
create table rt31995.t(id int primary key, v int);
insert into rt31995.t values(1,10);
create snapshot restore_target_db for database rt31995;
create snapshot restore_target_table for table rt31995 t;
create snapshot restore_target_sys for account sys;
insert into rt31995.t values(2,20);
-- @session:id=1&user=rt31995_target:admin&password=111
create database rt31995;
create table rt31995.t(id int primary key, v int);
insert into rt31995.t values(99,99);
-- @session
restore database rt31995 {snapshot='restore_target_db'} to account rt31995_target;
restore table rt31995.t {snapshot='restore_target_table'} to account rt31995_target;
restore account sys {snapshot='restore_target_sys'} to account rt31995_target;
restore database rt31995 {snapshot='restore_target_db'} to account rt31995_missing;
select count(*) from mo_catalog.mo_account where account_name='rt31995_missing';
select * from rt31995.t order by id;
-- @session:id=2&user=rt31995_target:admin&password=111
select * from rt31995.t order by id;
-- @session
restore database rt31995 {snapshot='restore_target_db'} to account sys;
select * from rt31995.t order by id;
insert into rt31995.t values(2,20);
restore table rt31995.t {snapshot='restore_target_table'} to account sys;
select * from rt31995.t order by id;
-- @session:id=3&user=rt31995_source:admin&password=111
create database rt31995;
create table rt31995.t(id int primary key, v int);
insert into rt31995.t values(3,30);
-- @session
create snapshot restore_target_regular for account rt31995_source;
-- @session:id=3&user=rt31995_source:admin&password=111
insert into rt31995.t values(4,40);
create snapshot restore_target_regular_local for database rt31995;
insert into rt31995.t values(5,50);
restore database rt31995 {snapshot='restore_target_regular_local'} to account rt31995_target;
restore table rt31995.t {snapshot='restore_target_regular_local'} to account rt31995_target;
select * from rt31995.t order by id;
restore database rt31995 {snapshot='restore_target_regular_local'} to account rt31995_source;
select * from rt31995.t order by id;
insert into rt31995.t values(5,50);
drop snapshot restore_target_regular_local;
select * from rt31995.t order by id;
-- @session
restore account rt31995_source {snapshot='restore_target_regular'} to account rt31995_target;
-- @session:id=4&user=rt31995_target:admin&password=111
select * from rt31995.t order by id;
-- @session
-- @session:id=5&user=rt31995_source:admin&password=111
select * from rt31995.t order by id;
-- @session
drop snapshot restore_target_db;
drop snapshot restore_target_table;
drop snapshot restore_target_sys;
drop snapshot restore_target_regular;
drop database rt31995;
drop account rt31995_target;
drop account rt31995_source;
