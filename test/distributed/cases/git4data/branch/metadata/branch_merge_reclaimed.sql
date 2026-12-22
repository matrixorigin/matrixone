drop snapshot if exists sp_branch_merge_reclaimed_after;
drop snapshot if exists sp_branch_merge_reclaimed_reclaim;
-- A target rebuilt by predicate-free DELETE can merge an unrelated branch
-- once its last branch and the rebuild edge have been reclaimed.
drop database if exists branch_merge_reclaimed;
create database branch_merge_reclaimed;
use branch_merge_reclaimed;

create table t (id int primary key, v int);
insert into t values (1,1);
data branch create table b from t;
delete from t;
data branch delete table b;

create table u (id int primary key, v int);
insert into u values (3,3),(4,4);
data branch create table ub from u;

create table ordinary (id int primary key, v int);
data branch merge ub into ordinary;
select id, v from ordinary order by id;

-- An unrelated live branch can have a COPY ALTER generation as its root.
create table copy_root (id int primary key, v int);
insert into copy_root values (6,6);
alter table copy_root algorithm=copy, modify column v int default 0;
data branch create table copy_branch from copy_root;
select count(*) as detached_root from mo_catalog.mo_tables t where t.reldatabase = 'branch_merge_reclaimed' and t.relname = 'copy_root' and t.rel_id <> t.rel_logical_id and not exists (select 1 from mo_catalog.mo_branch_metadata b where b.table_id = t.rel_id);

select count(*) as reclaimed_target from mo_catalog.mo_tables t where t.reldatabase = 'branch_merge_reclaimed' and t.relname = 't' and t.rel_id <> t.rel_logical_id and not exists (select 1 from mo_catalog.mo_branch_metadata b where b.table_id = t.rel_id) and exists (select 1 from mo_catalog.mo_branch_metadata b where b.p_table_id = t.rel_logical_id and b.table_deleted);
select id, v from t order by id;
data branch merge ub into t;
select id, v from t order by id;
select id, v from ub order by id;
select id, v from u order by id;

-- Reclaim multiple physical target generations at once.
create table t_multi (id int primary key, v int);
insert into t_multi values (1,1);
data branch create table b_multi from t_multi;
delete from t_multi;
insert into t_multi values (2,2);
delete from t_multi;
data branch delete table b_multi;

select count(*) as reclaimed_target from mo_catalog.mo_tables t where t.reldatabase = 'branch_merge_reclaimed' and t.relname = 't_multi' and t.rel_id <> t.rel_logical_id and not exists (select 1 from mo_catalog.mo_branch_metadata b where b.table_id = t.rel_id) and exists (select 1 from mo_catalog.mo_branch_metadata b where b.p_table_id = t.rel_logical_id and b.table_deleted);
select id, v from t_multi order by id;
data branch merge ub into t_multi;
select id, v from t_multi order by id;
select id, v from ub order by id;
select id, v from u order by id;

-- The unrelated branch's parent can exist only at the fork snapshot.
create table historical_parent (id int primary key, v int);
insert into historical_parent values (5,5);
data branch create table historical_branch from historical_parent;
drop table historical_parent;
data branch merge historical_branch into t_multi;
select id, v from t_multi order by id;
select id, v from historical_branch order by id;

-- The same unrelated rebuilt branch can also be the MERGE source.
data branch merge copy_branch into t_multi;
select id, v from t_multi order by id;
select id, v from copy_branch order by id;

-- The source root is invisible at the fork when both tables commit together.
create table t_same_txn (id int primary key, v int);
insert into t_same_txn values (1,1);
data branch create table b_same_txn from t_same_txn;
delete from t_same_txn;
data branch delete table b_same_txn;

begin;
create table same_txn_root (id int primary key, v int);
data branch create table same_txn_branch from same_txn_root;
data branch create table same_txn_leaf from same_txn_branch;
commit;
insert into same_txn_branch values (7,7);

select id, v from t_same_txn order by id;
data branch merge same_txn_branch into t_same_txn;
select id, v from t_same_txn order by id;
select id, v from same_txn_branch order by id;

insert into same_txn_leaf values (8,8);
data branch merge same_txn_leaf into t_same_txn;
select id, v from t_same_txn order by id;
select id, v from same_txn_leaf order by id;

-- Path 2: reclaim the branch first, then rebuild the ordinary target.
create table t_path2 (id int primary key, v int);
insert into t_path2 values (1,1);
data branch create table b_path2 from t_path2;
data branch delete table b_path2;
delete from t_path2;
data branch merge ub into t_path2;
select id, v from t_path2 order by id;
data branch merge copy_root into t_path2;
select id, v from t_path2 order by id;

create snapshot sp_branch_merge_reclaimed_after for table branch_merge_reclaimed t_path2;
insert into t_path2 values (11,11);
data branch diff t_path2 against t_path2{snapshot = 'sp_branch_merge_reclaimed_after'};
drop snapshot sp_branch_merge_reclaimed_after;

-- Path 3: dropping the table snapshot releases the deferred compaction pin.
create table t_snap (id int primary key, v int);
data branch create table b_snap from t_snap;
create snapshot sp_branch_merge_reclaimed_reclaim for table branch_merge_reclaimed t_snap;
delete from t_snap;
data branch delete table b_snap;
drop snapshot sp_branch_merge_reclaimed_reclaim;
data branch merge ub into t_snap;
select id, v from t_snap order by id;

-- Several post-reclaim physical generations must remain usable.
create table t_rebuild (id int primary key, v int);
insert into t_rebuild values (1,1);
data branch create table b_rebuild from t_rebuild;
data branch delete table b_rebuild;
delete from t_rebuild;
truncate table t_rebuild;
alter table t_rebuild algorithm=copy, modify column v int;
insert into t_rebuild values (9,9);
data branch merge ub into t_rebuild;
select id, v from t_rebuild order by id;

-- Exercise both DIFF directions, MERGE into an ordinary table, PICK, and a
-- new branch created after the reclaimed target has been used.
data branch diff ub against t;
data branch diff t against ub;
create table ordinary_after (id int primary key, v int);
data branch merge t into ordinary_after;
insert into ub values (12,12);
data branch pick ub into t keys(12);
select id, v from t order by id;
data branch create table b2 from t;
select id, v from ordinary_after order by id;

-- A live branch from an unrelated COPY ALTER root remains independent.
create table x1 (id int primary key, v int);
insert into x1 values (6,6);
alter table x1 algorithm=copy, modify column v int;
data branch create table xb from x1;
data branch merge xb into t;
select id, v from t order by id;

-- Same-transaction root and branch creation must merge after the target was
-- reclaimed.
begin;
create table u2 (id int primary key, v int);
insert into u2 values (10,10);
data branch create table ub2 from u2;
commit;
data branch merge ub2 into t;
select id, v from t order by id;

-- A same-transaction chain also works when its intermediate table is dropped.
create table t_same_txn_drop (id int primary key, v int);
insert into t_same_txn_drop values (1,1);
data branch create table b_same_txn_drop from t_same_txn_drop;
delete from t_same_txn_drop;
data branch delete table b_same_txn_drop;
begin;
create table same_txn_root_drop (id int primary key, v int);
data branch create table same_txn_mid_drop from same_txn_root_drop;
data branch create table same_txn_leaf_drop from same_txn_mid_drop;
drop table same_txn_mid_drop;
commit;
truncate table same_txn_leaf_drop;
insert into same_txn_leaf_drop values (8,8);
data branch merge same_txn_leaf_drop into t_same_txn_drop;
select id, v from t_same_txn_drop order by id;
drop table same_txn_root_drop;
truncate table same_txn_leaf_drop;
insert into same_txn_leaf_drop values (9,9);
data branch merge same_txn_leaf_drop into t_same_txn_drop;
select id, v from t_same_txn_drop order by id;

-- As long as the branch is still live, retain the common ancestor.
create table docs (id int primary key, v int);
insert into docs values (1,1),(2,2);
data branch create table docs_dev from docs;
insert into docs_dev values (9,9);
delete from docs;
data branch merge docs_dev into docs;
select id, v from docs order by id;
select id, v from docs_dev order by id;

use mo_catalog;
drop database branch_merge_reclaimed;
show databases like 'branch_merge_reclaimed';
drop database if exists branch_merge_reclaimed;
drop snapshot if exists sp_branch_merge_reclaimed_after;
drop snapshot if exists sp_branch_merge_reclaimed_reclaim;
select count(*) as leftover_snapshots from mo_catalog.mo_snapshots where sname in ('sp_branch_merge_reclaimed_after', 'sp_branch_merge_reclaimed_reclaim');
