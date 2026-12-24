-- System-owned protection follows the target account, not just its name.
drop snapshot if exists managed_snap;
drop snapshot if exists ccpr_hidden;
drop pitr if exists managed_policy;
drop account if exists protected_a;
drop account if exists protected_b;
create account protected_b admin_name 'adm' identified by '111';
-- Restore the pre-account cluster to retain a legacy sys-owned recovery source.
drop snapshot if exists before_protected_a;
create snapshot before_protected_a for cluster;
create account protected_a admin_name 'adm' identified by '111';
-- @session:id=1&user=protected_a:adm&password=111
drop database if exists protected_db;
create database protected_db;
create table protected_db.t (id int primary key);
insert into protected_db.t values (1);
-- @session
create pitr managed_policy for account protected_a range 2 'h';
create snapshot managed_snap for account protected_a;
create snapshot ccpr_hidden for account protected_a;

-- @session:id=2&user=protected_b:adm&password=111
show pitr;
show snapshots;
restore account protected_b {snapshot='managed_snap'};
-- @session

-- @session:id=3&user=protected_a:adm&password=111
-- Both creators use the same names. Only the tenant's copies are mutable here.
drop pitr if exists managed_policy;
create pitr managed_policy for account range 4 'h';
drop snapshot if exists managed_snap;
insert into protected_db.t values (2);
create snapshot managed_snap for account;
-- @ignore:1,2
-- @sortkey:9
show pitr;
-- @ignore:1
-- @sortkey:6
show snapshots;
alter pitr managed_policy range 3 'h';
-- @ignore:1,2
-- @sortkey:9
show pitr where pitr_name = 'managed_policy';
-- @ignore:1,2
show pitr where creator_account = 'sys';
-- @ignore:1
show snapshots where snapshot_name = 'managed_snap' and creator_account = 'protected_a';
insert into protected_db.t values (3);
-- The local snapshot wins until the tenant drops it.
restore account protected_a {snapshot='managed_snap'};
select id from protected_db.t order by id;
drop snapshot managed_snap;
drop pitr managed_policy;
-- @ignore:1
show snapshots where snapshot_name = 'managed_snap';
-- @ignore:1,2
show pitr where pitr_name = 'managed_policy';
drop snapshot managed_snap;
drop pitr managed_policy;
alter pitr managed_policy range 3 'h';
restore account protected_a {snapshot='ccpr_hidden'};
select id from protected_db.t order by id;
restore account protected_a {snapshot='managed_snap'};
select id from protected_db.t order by id;
drop database protected_db;
-- @session

restore cluster{snapshot='before_protected_a'};
drop snapshot before_protected_a;
create account protected_a admin_name 'adm' identified by '111';
-- @session:id=4&user=protected_a:adm&password=111
show pitr;
show snapshots;
restore account protected_a {snapshot='managed_snap'};
-- @session
drop snapshot ccpr_hidden;
drop snapshot managed_snap;
drop pitr managed_policy;
drop account protected_a;
drop account protected_b;
