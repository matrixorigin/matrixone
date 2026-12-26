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

select account_id into @ua_id from mo_catalog.mo_account where account_name='ua_one';
use account ua_one;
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
-- @session:id=3&user=ua_one:dump&password=uaPass123
select * from ua_db.t;
-- @session
-- @session:id=4&user=ua-two:admin&password=uaPass123
select * from ua_db.t;
-- @session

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
use account sys;
drop account ua_one;
drop account `ua-two`;
