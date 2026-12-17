-- Account restore rebinds existing subscriptions to restored data.
drop snapshot if exists account_restore_pub_sp;
drop account if exists account_restore_src;
drop account if exists account_restore_sub;
create account account_restore_src admin_name 'admin' identified by '111';
create account account_restore_sub admin_name 'admin' identified by '111';

-- @session:id=1&user=account_restore_src:admin&password=111
drop database if exists pub_db;
create database pub_db;
create table pub_db.t(id int primary key);
insert into pub_db.t values (1);
drop publication if exists p;
create publication p database pub_db account account_restore_sub;
-- @session

-- @session:id=2&user=account_restore_sub:admin&password=111
drop database if exists sd;
create database sd from account_restore_src publication p;
select id from sd.t;
-- @session

create snapshot account_restore_pub_sp for account account_restore_src;
-- @session:id=1&user=account_restore_src:admin&password=111
drop publication p;
update pub_db.t set id = 9;
-- @session

restore account account_restore_src{snapshot='account_restore_pub_sp'};
select count(*) as publications from mo_catalog.mo_pubs where account_name='account_restore_src' and pub_name='p';
-- @session:id=1&user=account_restore_src:admin&password=111
select id from pub_db.t;
-- @session
-- @session:id=2&user=account_restore_sub:admin&password=111
select id from sd.t;
drop database sd;
-- @session
-- @session:id=1&user=account_restore_src:admin&password=111
drop publication p;
drop database pub_db;
-- @session

drop snapshot account_restore_pub_sp;
drop account account_restore_sub;
drop account account_restore_src;
