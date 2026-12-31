-- Standalone DROP ACCOUNT succeeds while sys holds account-level recovery
-- objects: sys snapshots stay available to restore the dropped account, sys
-- account-level PITR policies are marked inactive, and restoring into a
-- same-name replacement account with a new identity is still rejected.
drop pitr if exists p31433;
drop snapshot if exists s31433;
drop account if exists acc31433;
create account acc31433 admin_name = 'admin' identified by '111' comment 'protected';
-- @session:id=1&user=acc31433:admin&password=111
create database db31433;
create table db31433.t (v int);
insert into db31433.t values (1);
-- @session
set @old_id = (select account_id from mo_catalog.mo_account where account_name = 'acc31433');
create snapshot s31433 for account acc31433;
create pitr p31433 for account acc31433 range 2 'h';
drop account acc31433;
select count(*) as remaining_accounts from mo_catalog.mo_account where account_name = 'acc31433';
select count(*) as retained_snapshots from mo_catalog.mo_snapshots where sname = 's31433' and obj_id = @old_id;
select pitr_status from mo_catalog.mo_pitr where pitr_name = 'p31433' and obj_id = @old_id;

restore account acc31433{snapshot='s31433'};
select count(*) as restored_accounts from mo_catalog.mo_account where account_name = 'acc31433';
-- @session:id=2&user=acc31433:admin&password=111
select v from db31433.t;
-- @session

drop account acc31433;
select count(*) as dropped_again from mo_catalog.mo_account where account_name = 'acc31433';
create account acc31433 admin_name = 'admin' identified by '111';
-- @session:id=3&user=acc31433:admin&password=111
create database db31433;
create table db31433.t (v int);
insert into db31433.t values (2);
-- @session
restore account acc31433{snapshot='s31433'};
restore account acc31433{snapshot='s31433'} to account acc31433;
-- @session:id=3&user=acc31433:admin&password=111
select v from db31433.t;
-- @session
drop account acc31433;
drop pitr p31433;
drop snapshot s31433;

-- A suspended tenant cannot log in to remove its own recovery objects.
drop account if exists owner31433;
create account owner31433 admin_name = 'admin' identified by '111';
-- @session:id=4&user=owner31433:admin&password=111
drop snapshot if exists own_s31433;
drop pitr if exists own_p31433;
create snapshot own_s31433 for account;
create pitr own_p31433 for account range 2 'h';
select count(*) as local_snapshots from mo_catalog.mo_snapshots where sname = 'own_s31433';
-- @session
set @owner_id = (select account_id from mo_catalog.mo_account where account_name = 'owner31433');
select count(*) as snapshot_catalog from mo_catalog.mo_tables where account_id = @owner_id and reldatabase = 'mo_catalog' and relname = 'mo_snapshots';
alter account owner31433 suspend;
drop snapshot own_s31433;
drop pitr own_p31433;
drop account owner31433;
select count(*) as remaining from mo_catalog.mo_pitr where create_account = @owner_id;
select count(*) as snapshot_catalog from mo_catalog.mo_tables where account_id = @owner_id and reldatabase = 'mo_catalog' and relname = 'mo_snapshots';
