drop pitr if exists p31433;
drop snapshot if exists s31433;
drop account if exists acc31433;
create account acc31433 admin_name = 'admin' identified by '111' comment 'protected';
create snapshot s31433 for account acc31433;
create pitr p31433 for account acc31433 range 2 'h';
drop account acc31433;
-- @ignore:2,4,5,6,7,8,9
show accounts like 'acc31433';
-- @session:id=1&user=acc31433:admin&password=111
-- @ignore:1
show snapshots where snapshot_name = 's31433';
-- @ignore:1,2
show pitr where pitr_name = 'p31433';
-- @session
drop pitr p31433;
drop account if exists acc31433;
drop snapshot s31433;
drop pitr if exists p31433;
create pitr p31433 for account acc31433 range 2 'h';
drop account if exists acc31433;
drop pitr p31433;
drop account acc31433;
select count(*) as remaining_accounts from mo_catalog.mo_account where account_name = 'acc31433';

-- A suspended tenant cannot log in to remove its own recovery objects.
drop account if exists owner31433;
create account owner31433 admin_name = 'admin' identified by '111';
-- @session:id=2&user=owner31433:admin&password=111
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
