-- @testcase: Bounded PICK after restoring disconnected branch history
create database pick_restored;
use pick_restored;
begin;
create table root(k int primary key,v int);
insert into root values(1,10),(2,20);
data branch create table src from root;
data branch create table dst from root;
delete from dst where k=2;
commit;
create snapshot pick_restore_state for database pick_restored;
drop database pick_restored;
restore database pick_restored {snapshot=pick_restore_state};
use pick_restored;
create table fresh_fail(k int primary key,v int);
create table fresh_skip(k int primary key,v int);
create snapshot pick_restore_lo for account sys;
update src set v=52 where k=2;
insert into src values(3,80);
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
data branch pick src into fresh_fail between snapshot pick_restore_lo and pick_restore_hi;
select k,v from fresh_fail order by k;
data branch pick src into fresh_skip between snapshot pick_restore_lo and pick_restore_hi when conflict skip;
select k,v from fresh_skip order by k;
data branch pick src into dst between snapshot pick_restore_lo and pick_restore_hi when conflict accept;
select k,v from dst order by k;
drop snapshot pick_restore_hi;
drop snapshot pick_restore_lo;
drop snapshot pick_restore_state;
drop database pick_restored;
