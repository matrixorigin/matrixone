drop account if exists ua_one;
drop account if exists `ua-two`;
create account ua_one admin_name 'dump' identified by 'uaPass123';
create account `ua-two` admin_name 'admin' identified by 'uaPass123';

drop user if exists ua_guest;
create user ua_guest identified by 'uaPass123';
-- @session:id=5&user=sys:ua_guest&password=uaPass123
use account ua_one;
select current_account_name();
-- @session
drop user ua_guest;

-- Create identical schemas through independent tenant logins.
-- @session:id=1&user=ua_one:dump&password=uaPass123
create database ua_db;
create table ua_db.t (id int primary key, v int);
use account sys;
select current_account_name();
-- @session
-- @session:id=2&user=ua-two:admin&password=uaPass123
create database ua_db;
create table ua_db.t (id int primary key, v int);
use account ua_one;
select current_account_name();
-- @session

-- @session:id=6{
select account_id into @ua_id from mo_catalog.mo_account where account_name='ua_one';
use account ua_one;
create snapshot ua_blocked for account;
create pitr ua_blocked for account range 1 'd';
set global max_connections = 777;
set @@global.max_connections = 777;
prepare ua_admin from 'set global max_connections = 777';
select current_account_name(), current_account_id() = @ua_id, current_user_name(), current_role_name();
use ua_db;
use account ua_one;
select database();
use account ua_missing;
select current_account_name(), database();
use account 42;
use account `ua-two`;
select current_account_name(), database();
use account sys;
select current_account_name(), current_account_id(), database();

-- Same keys must be independent even before commit.
begin;
use account ua_one;
insert into ua_db.t values (1, 10);
use account `ua-two`;
insert into ua_db.t values (1, 20);
select * from ua_db.t;
use account ua_one;
select * from ua_db.t;
create table ua_db.ua_denied (id int);
rollback;
select current_account_name(), count(*) from ua_db.t;
use account `ua-two`;
select count(*) from ua_db.t;

begin;
insert into ua_db.t values (1, 21);
use account ua_one;
insert into ua_db.t values (1, 11);
use account sys;
commit;
-- @session
-- @session:id=3&user=ua_one:dump&password=uaPass123
select * from ua_db.t;
-- @session
-- @session:id=4&user=ua-two:admin&password=uaPass123
select * from ua_db.t;
-- @session

-- @session:id=6{
use account ua_one;
use ua_db;
-- Returning to sys without a SELECT must still reset the planner account.
use account sys;
use account ua_one;
select current_account_name(), current_account_id() = @ua_id, database();
use ua_db;
create temporary table ua_tmp (id int);
use account sys;
select current_account_name(), database();
drop temporary table ua_tmp;
prepare ua_q from 'select v from ua_db.t';
execute ua_q;
use account `ua-two`;
execute ua_q;
select v from ua_db.t;
use account sys;
-- The second write fails. No compensation is needed in the first tenant.
begin;
use account ua_one;
insert into ua_db.t values (2, 12);
use account `ua-two`;
insert into ua_db.t values (1, 22);
rollback;
select id, v from ua_db.t order by id;
use account ua_one;
select id, v from ua_db.t order by id;
use account sys;

-- A pooled connection may start a transaction with autocommit disabled.
set autocommit=0;
use account ua_one;
update ua_db.t set v=12 where id=1;
use account `ua-two`;
delete from ua_db.t where id=1;
rollback;
select current_account_name(), v from ua_db.t;
use account ua_one;
select v from ua_db.t;
use account sys;
set autocommit=1;
alter account ua_one suspend;
use account ua_one;
select current_account_name();
alter account ua_one open;
use account ua_one;
select v from ua_db.t;

-- Suspended between transactions. Reopening does not revive the old selection.
-- @session
-- @session:id=7{
alter account ua_one suspend;
-- @session
-- @session:id=6{
insert into ua_db.t values (3, 31);
-- @session
-- @session:id=7{
alter account ua_one open;
-- @session
-- @session:id=6{
select v from ua_db.t;
use account sys;
-- @session

-- Invalidate an earlier participant after both writes, even after switching
-- back to sys. The caller must see failure even if A reopens before COMMIT.
-- @session:id=6{
begin;
use account ua_one;
insert into ua_db.t values (4, 41);
use account `ua-two`;
insert into ua_db.t values (4, 42);
use account sys;
-- @session
-- @session:id=7{
alter account ua_one suspend;
alter account ua_one open;
-- @session
-- @session:id=6{
commit;
select current_account_name();
-- @session
-- @session:id=8&user=ua_one:dump&password=uaPass123
select id, v from ua_db.t order by id;
-- @session
-- @session:id=4&user=ua-two:admin&password=uaPass123
select id, v from ua_db.t order by id;
-- @session

-- Only B participates. Suspending A cannot abort B's transaction.
-- @session:id=6{
use account `ua-two`;
begin;
insert into ua_db.t values (5, 52);
-- @session
-- @session:id=7{
alter account ua_one suspend;
-- @session
-- @session:id=6{
commit;
select id, v from ua_db.t order by id;

-- Reaching an already suspended target aborts the earlier B write.
begin;
insert into ua_db.t values (6, 62);
use account ua_one;
commit;
select current_account_name();
select id, v from ua_db.t order by id;
-- @session
-- @session:id=7{
alter account ua_one open;
-- @session

-- A successful DROP invalidates this transaction. The login catalog must
-- remain available for recovery even when the selected tenant has gone.
-- @session:id=6{
begin;
insert into ua_db.t values (7, 72);
use account ua_one;
-- @session
-- @session:id=7{
drop account ua_one;
-- @session
-- @session:id=6{
commit;
use account sys;
select current_account_name();
-- @session
-- @session:id=4&user=ua-two:admin&password=uaPass123
select id, v from ua_db.t order by id;
-- @session
drop account `ua-two`;
