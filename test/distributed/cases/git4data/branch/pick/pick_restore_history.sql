-- @testcase: Bounded PICK after restoring disconnected branch history
drop snapshot if exists pick_restore_state;
drop snapshot if exists pick_restore_lo;
drop snapshot if exists pick_restore_hi;
drop snapshot if exists pick_lost_state;
drop snapshot if exists pick_lost_lo;
drop snapshot if exists pick_lost_hi;
drop snapshot if exists pick_late_a;
drop snapshot if exists pick_late_b;
drop snapshot if exists pick_late_lo;
drop snapshot if exists pick_late_hi;
drop database if exists pick_restored;
drop database if exists pick_independent;
drop database if exists pick_lost_root;
drop database if exists pick_late_restore;
create database pick_independent;
create table pick_independent.old_fail(k int primary key,v int);
create table pick_independent.old_skip(k int primary key,v int);
create database pick_restored;
use pick_restored;
begin;
create table root(k int primary key,v int);
insert into root values(1,10),(2,20);
data branch create table src from root;
data branch create table dst from root;
delete from dst where k=2;
create table plain(k int primary key,v int);
insert into plain values(2,20);
commit;
data branch create table pick_independent.linked from root;
delete from pick_independent.linked where k=2;
create snapshot pick_restore_state for database pick_restored;
drop database pick_restored;
restore database pick_restored {snapshot=pick_restore_state};
use pick_restored;
create table ordinary_clone clone src;
-- Create the independent targets between two physical generations of src.
alter table src modify column v int, algorithm=copy;
create table fresh_fail(k int primary key,v int);
create table fresh_skip(k int primary key,v int);
-- A COPY before the first commit preserves the independent logical root.
begin;
create table independent_rebuilt(k int primary key,v int);
insert into independent_rebuilt values(9,90);
alter table independent_rebuilt modify column v int, algorithm=copy;
commit;
begin;
create table other_root(k int primary key,v int);
insert into other_root values(9,90);
data branch create table other_live from other_root;
data branch create table other_dropped from other_root;
commit;
alter table other_root modify column v int, algorithm=copy;
alter table src modify column v int, algorithm=copy;
create snapshot pick_restore_lo for account sys;
update src set v=52 where k=2;
insert into src values(3,80);
update plain set v=52 where k=2;
insert into plain values(3,80);
create snapshot pick_restore_hi for account sys;
-- @regex("branch history unavailable after restore", true)
data branch pick src into dst between snapshot pick_restore_lo and pick_restore_hi;
select k,v from dst order by k;
-- @regex("branch history unavailable after restore", true)
data branch pick src into dst between snapshot pick_restore_lo and pick_restore_hi when conflict fail;
select k,v from dst order by k;
-- @regex("branch history unavailable after restore", true)
data branch pick src into dst between snapshot pick_restore_lo and pick_restore_hi when conflict skip;
select k,v from dst order by k;
data branch pick src into pick_independent.old_fail between snapshot pick_restore_lo and pick_restore_hi;
select k,v from pick_independent.old_fail order by k;
data branch pick src into pick_independent.old_skip between snapshot pick_restore_lo and pick_restore_hi when conflict skip;
select k,v from pick_independent.old_skip order by k;
-- @regex("branch history unavailable after restore", true)
data branch pick src into pick_independent.linked between snapshot pick_restore_lo and pick_restore_hi when conflict skip;
select k,v from pick_independent.linked order by k;
data branch pick src into ordinary_clone between snapshot pick_restore_lo and pick_restore_hi when conflict skip;
select k,v from ordinary_clone order by k;
data branch pick src into fresh_fail between snapshot pick_restore_lo and pick_restore_hi;
select k,v from fresh_fail order by k;
data branch pick src into fresh_skip between snapshot pick_restore_lo and pick_restore_hi when conflict skip;
select k,v from fresh_skip order by k;
data branch pick src into independent_rebuilt between snapshot pick_restore_lo and pick_restore_hi when conflict skip;
select k,v from independent_rebuilt order by k;
-- The current physical generation still proves that the fork's root is live.
data branch pick plain into other_live between snapshot pick_restore_lo and pick_restore_hi;
select k,v from other_live order by k;
-- The independent fork's original root is visible at the child creation commit.
drop table other_root;
data branch pick plain into other_dropped between snapshot pick_restore_lo and pick_restore_hi when conflict skip;
select k,v from other_dropped order by k;
data branch pick src into dst between snapshot pick_restore_lo and pick_restore_hi when conflict accept;
select k,v from dst order by k;
drop snapshot pick_restore_hi;
drop snapshot pick_restore_lo;
drop snapshot pick_restore_state;
drop database pick_restored;
drop database pick_independent;

-- @testcase: Restore a surviving fork whose root was dropped, then rebuild it as an ordinary table
create database pick_lost_root;
use pick_lost_root;
begin;
create table root(k int primary key,v int);
insert into root values(1,10),(2,20);
data branch create table src from root;
data branch create table dst from root;
delete from dst where k=2;
create table other_root(k int primary key,v int);
insert into other_root values(9,90);
data branch create table other_child from other_root;
commit;
drop table root,other_root;
create snapshot pick_lost_state for database pick_lost_root;
drop database pick_lost_root;
restore database pick_lost_root {snapshot=pick_lost_state};
drop snapshot pick_lost_state;
use pick_lost_root;
select k,v from dst order by k;
alter table src drop column v, add column v int default 17, algorithm=copy;
alter table src modify column v int, algorithm=copy;
select k,v from src order by k;
select count(*) as retained from mo_catalog.mo_snapshots where kind='branch' and database_name='pick_lost_root' and table_name='src';
data branch create table child from src;
create table independent_fail(k int primary key,v int);
create table independent_skip(k int primary key,v int);
create snapshot pick_lost_lo for account sys;
-- Retained physical rebuild edges preserve the original creation evidence.
alter table independent_fail modify column v int, algorithm=copy;
alter table independent_fail comment='after copy';
truncate table independent_skip;
alter table independent_skip rename column v to restored_value;
alter table independent_skip rename column restored_value to v;
update src set v=52 where k=2;
insert into src values(3,80);
update child set v=62 where k=2;
create snapshot pick_lost_hi for account sys;
-- @regex("branch history unavailable after restore", true)
data branch pick src into dst between snapshot pick_lost_lo and pick_lost_hi;
select k,v from dst order by k;
-- @regex("branch history unavailable after restore", true)
data branch pick src into dst between snapshot pick_lost_lo and pick_lost_hi when conflict fail;
select k,v from dst order by k;
-- @regex("branch history unavailable after restore", true)
data branch pick src into dst between snapshot pick_lost_lo and pick_lost_hi when conflict skip;
select k,v from dst order by k;
-- @regex("branch history unavailable after restore", true)
data branch pick child into dst between snapshot pick_lost_lo and pick_lost_hi when conflict skip;
select k,v from dst order by k;
data branch pick src into independent_fail between snapshot pick_lost_lo and pick_lost_hi;
select k,v from independent_fail order by k;
data branch pick src into independent_skip between snapshot pick_lost_lo and pick_lost_hi when conflict skip;
select k,v from independent_skip order by k;
data branch pick src into other_child between snapshot pick_lost_lo and pick_lost_hi when conflict skip;
select k,v from other_child order by k;
truncate table dst;
-- @regex("branch history unavailable after restore", true)
data branch pick src into dst between snapshot pick_lost_lo and pick_lost_hi when conflict skip;
select k,v from dst order by k;
data branch pick src into dst between snapshot pick_lost_lo and pick_lost_hi when conflict accept;
select k,v from dst order by k;
drop snapshot pick_lost_hi;
drop snapshot pick_lost_lo;
drop database pick_lost_root;

-- @testcase: A branch taken from an older snapshot after restore retains the target's deletion
create database pick_late_restore;
use pick_late_restore;
create table root(k int primary key,v int);
insert into root values(1,10),(2,20);
create snapshot pick_late_a for database pick_late_restore;
delete from root where k=2;
create snapshot pick_late_b for database pick_late_restore;
drop database pick_late_restore;
restore database pick_late_restore {snapshot=pick_late_b};
use pick_late_restore;
alter table root modify column v int, algorithm=copy;
data branch create table src from root{snapshot='pick_late_a'};
create snapshot pick_late_lo for account sys;
update src set v=52 where k=2;
insert into src values(3,80);
create snapshot pick_late_hi for account sys;
-- @regex("branch history unavailable after restore", true)
data branch pick src into root between snapshot pick_late_lo and pick_late_hi;
select k,v from root order by k;
-- @regex("branch history unavailable after restore", true)
data branch pick src into root between snapshot pick_late_lo and pick_late_hi when conflict fail;
select k,v from root order by k;
-- @regex("branch history unavailable after restore", true)
data branch pick src into root between snapshot pick_late_lo and pick_late_hi when conflict skip;
select k,v from root order by k;
data branch pick src into root between snapshot pick_late_lo and pick_late_hi when conflict accept;
select k,v from root order by k;
drop table root;
create table root(k int primary key,v int);
insert into root values(1,10);
data branch pick src into root between snapshot pick_late_lo and pick_late_hi;
select k,v from root order by k;
drop snapshot pick_late_hi;
drop snapshot pick_late_lo;
drop snapshot pick_late_b;
drop snapshot pick_late_a;
drop database pick_late_restore;
select count(*) as remaining_fixture_databases from mo_catalog.mo_database where account_id=0 and datname in ('pick_restored','pick_independent','pick_lost_root','pick_late_restore');
select count(*) as remaining_fixture_snapshots from mo_catalog.mo_snapshots where sname in ('pick_restore_state','pick_restore_lo','pick_restore_hi','pick_lost_state','pick_lost_lo','pick_lost_hi','pick_late_a','pick_late_b','pick_late_lo','pick_late_hi');
