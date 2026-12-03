-- Verify branch metadata changes for create/delete table and delete database.

-- Case 1: data branch create/delete table.
drop database if exists br_meta_db;
create database br_meta_db;
use br_meta_db;

drop table if exists base_tbl;
create table base_tbl(a int primary key, b varchar(10));
insert into base_tbl values (1, 'a'), (2, 'b');

drop snapshot if exists sp_base_tbl;
create snapshot sp_base_tbl for table br_meta_db base_tbl;

drop table if exists branch_tbl;
data branch create table branch_tbl from base_tbl{snapshot="sp_base_tbl"};

set @branch_tbl_id = (
  select rel_id from mo_catalog.mo_tables
  where reldatabase = 'br_meta_db' and relname = 'branch_tbl'
);
select table_deleted from mo_catalog.mo_branch_metadata where table_id = @branch_tbl_id;

data branch delete table br_meta_db.branch_tbl;
select table_deleted from mo_catalog.mo_branch_metadata where table_id = @branch_tbl_id;

drop snapshot sp_base_tbl;
drop database br_meta_db;

-- Case 2: data branch create/delete database.
drop database if exists src_db;
drop database if exists dst_db;

create database src_db;
use src_db;

create table t1(a int primary key);
create table t2(a int primary key);
insert into t1 values (1);
insert into t2 values (2);

data branch create database dst_db from src_db;

-- Every cloned table retains its own matching lineage and protection edge.
select t.relname as branch_table, s.table_name as parent_table,
       b.level as branch_level, s.kind as snapshot_kind, s.level as snapshot_level,
       s.database_name as parent_database, s.obj_id = b.p_table_id as same_parent,
       s.ts = b.clone_ts as same_timestamp
from mo_catalog.mo_tables t
join mo_catalog.mo_branch_metadata b on b.table_id = t.rel_id
join mo_catalog.mo_snapshots s on s.sname = concat('__mo_branch_', t.rel_id)
where t.reldatabase = 'dst_db'
order by t.relname;


set @dst_t1_id = (
  select rel_id from mo_catalog.mo_tables
  where reldatabase = 'dst_db' and relname = 't1'
);
set @dst_t2_id = (
  select rel_id from mo_catalog.mo_tables
  where reldatabase = 'dst_db' and relname = 't2'
);

select table_deleted from mo_catalog.mo_branch_metadata
  where table_id in (@dst_t1_id, @dst_t2_id)
  order by table_id;

data branch delete database dst_db;

select table_deleted from mo_catalog.mo_branch_metadata
  where table_id in (@dst_t1_id, @dst_t2_id)
  order by table_id;

drop database if exists src_db;
