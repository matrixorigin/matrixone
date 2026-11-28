drop database if exists prepare_ddl_schema_change;
create database prepare_ddl_schema_change;
use prepare_ddl_schema_change;

create table prepared_t (
    id int primary key,
    v int
);

prepare add_column_stmt from
    'alter table prepared_t add column note varchar(20) default ''x''';
execute add_column_stmt;
execute add_column_stmt;
select column_name
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change' and table_name = 'prepared_t'
order by ordinal_position;
alter table prepared_t drop column note;
execute add_column_stmt;
select column_name
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change' and table_name = 'prepared_t'
order by ordinal_position;
deallocate prepare add_column_stmt;

create index idx_v on prepared_t(v);
prepare drop_column_stmt from 'alter table prepared_t drop column note';
execute drop_column_stmt;
execute drop_column_stmt;
select column_name
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change' and table_name = 'prepared_t'
order by ordinal_position;
deallocate prepare drop_column_stmt;

prepare create_index_stmt from 'create index idx_created on prepared_t(v)';
execute create_index_stmt;
execute create_index_stmt;
show index from prepared_t;
deallocate prepare create_index_stmt;

prepare drop_index_stmt from 'drop index idx_created on prepared_t';
execute drop_index_stmt;
execute drop_index_stmt;
show index from prepared_t;
deallocate prepare drop_index_stmt;

create table truncate_t (id int primary key, v int);
insert into truncate_t values (1, 10), (2, 20);
prepare truncate_stmt from 'truncate table truncate_t';
create index idx_truncate_v on truncate_t(v);
execute truncate_stmt;
select count(*) from truncate_t;
insert into truncate_t values (3, 30);
select id from truncate_t where v = 30;
deallocate prepare truncate_stmt;

create table drop_parent (id int primary key);
prepare drop_table_stmt from 'drop table drop_parent';
create table drop_child (
    id int primary key,
    parent_id int,
    constraint fk_drop_parent foreign key (parent_id) references drop_parent(id)
);
execute drop_table_stmt;
select column_name
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change' and table_name = 'drop_parent'
order by ordinal_position;
drop table drop_child;
execute drop_table_stmt;
deallocate prepare drop_table_stmt;

create table rename_t1 (a int);
create table rename_t2 (b int);
prepare rename_stmt from 'rename table rename_t1 to renamed_t1, rename_t2 to renamed_t2';
alter table rename_t2 add column c int;
execute rename_stmt;
select column_name
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change' and table_name = 'renamed_t2'
order by ordinal_position;
deallocate prepare rename_stmt;

create table like_src (a int);
prepare like_stmt from 'create table like_dst like like_src';
alter table like_src add column b int;
execute like_stmt;
select column_name
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change' and table_name = 'like_dst'
order by ordinal_position;
deallocate prepare like_stmt;

create table clone_src (a int);
insert into clone_src values (1);
prepare clone_stmt from 'create table clone_dst clone clone_src';
alter table clone_src add column b int default 2;
insert into clone_src values (3, 4);
execute clone_stmt;
select * from clone_dst order by a;
deallocate prepare clone_stmt;

create table fk_parent (id int primary key);
create table fk_child (pid int);
prepare alter_fk_stmt from
    'alter table fk_child add constraint fk_parent_ref foreign key (pid) references fk_parent(id)';
alter table fk_parent drop primary key;
execute alter_fk_stmt;
select count(*)
from information_schema.referential_constraints
where constraint_schema = 'prepare_ddl_schema_change' and constraint_name = 'fk_parent_ref';
deallocate prepare alter_fk_stmt;

set foreign_key_checks = 0;
prepare forward_fk_stmt from
    'create table forward_child (pid int, foreign key (pid) references forward_parent(id))';
create table forward_parent (id int primary key);
execute forward_fk_stmt;
select count(*)
from information_schema.referential_constraints
where constraint_schema = 'prepare_ddl_schema_change' and table_name = 'forward_child';
deallocate prepare forward_fk_stmt;

create table stale_forward_child (
    pid int,
    foreign key (pid) references stale_forward_parent(id)
);
prepare forward_parent_stmt from 'create table stale_forward_parent (id int primary key)';
drop table stale_forward_child;
create table stale_forward_child (new_pid bigint);
execute forward_parent_stmt;
select count(*)
from information_schema.referential_constraints
where constraint_schema = 'prepare_ddl_schema_change' and table_name = 'stale_forward_child';
deallocate prepare forward_parent_stmt;
set foreign_key_checks = 1;

create table view_src (a int, b int);
prepare view_stmt from 'create view prepared_view as select a from view_src';
alter table view_src drop column a;
execute view_stmt;
select count(*)
from information_schema.views
where table_schema = 'prepare_ddl_schema_change' and table_name = 'prepared_view';
deallocate prepare view_stmt;

prepare missing_drop_stmt from 'drop table if exists appears_later';
create table appears_later (a int);
execute missing_drop_stmt;
select count(*)
from information_schema.tables
where table_schema = 'prepare_ddl_schema_change' and table_name = 'appears_later';
deallocate prepare missing_drop_stmt;

create table pitr_target (a int);
prepare pitr_stmt from
    'create pitr prepared_pitr for table prepare_ddl_schema_change pitr_target range 1 ''d''';
drop table pitr_target;
create table pitr_target (b bigint);
execute pitr_stmt;
select count(*)
from mo_catalog.mo_pitr p
join mo_catalog.mo_tables t on p.obj_id = t.rel_id
where p.pitr_name = 'prepared_pitr'
  and t.reldatabase = 'prepare_ddl_schema_change'
  and t.relname = 'pitr_target';
deallocate prepare pitr_stmt;
drop pitr prepared_pitr;

create database prepared_drop_database;
prepare drop_database_stmt from 'drop database prepared_drop_database';
create publication prepared_publication database prepared_drop_database account all;
execute drop_database_stmt;
show databases like 'prepared_drop_database';
deallocate prepare drop_database_stmt;
drop publication prepared_publication;
drop database prepared_drop_database;

create database recreated_dependency_db;
prepare recreated_drop_stmt from 'drop table if exists recreated_dependency_db.t';
drop database recreated_dependency_db;
create database recreated_dependency_db;
create table recreated_dependency_db.t (a int);
execute recreated_drop_stmt;
select count(*)
from information_schema.tables
where table_schema = 'recreated_dependency_db' and table_name = 't';
deallocate prepare recreated_drop_stmt;
drop database recreated_dependency_db;

prepare temporary_stmt from 'create temporary table prepared_temporary (a int)';
execute temporary_stmt;
execute temporary_stmt;
show tables like 'prepared_temporary';
deallocate prepare temporary_stmt;

-- MySQL-compatible exception: foreign_key_checks = 0 does not permit dropping
-- a PRIMARY/UNIQUE key required by a child foreign key. The failed ALTER keeps
-- the parent key intact, so the prepared CREATE TABLE LIKE succeeds with its FK.
set foreign_key_checks = 0;
create table expanded_parent (id int primary key);
create table expanded_src (
    pid int,
    foreign key (pid) references expanded_parent(id)
);
prepare expanded_like_stmt from 'create table expanded_like like expanded_src';
alter table expanded_parent drop primary key;
execute expanded_like_stmt;
select count(*)
from information_schema.referential_constraints
where constraint_schema = 'prepare_ddl_schema_change' and table_name = 'expanded_like';
deallocate prepare expanded_like_stmt;
set foreign_key_checks = 1;

prepare missing_database_stmt from 'drop table if exists prepared_future_db.t';
create database prepared_future_db;
create table prepared_future_db.t (a int);
execute missing_database_stmt;
select count(*)
from information_schema.tables
where table_schema = 'prepared_future_db' and table_name = 't';
deallocate prepare missing_database_stmt;
drop database prepared_future_db;

set foreign_key_checks = 0;
prepare late_reverse_fk_stmt from 'create table late_reverse_parent (id int primary key)';
create database late_reverse_db;
create table late_reverse_db.late_reverse_child (
    pid int,
    foreign key (pid) references prepare_ddl_schema_change.late_reverse_parent(id)
);
execute late_reverse_fk_stmt;
select count(*)
from information_schema.referential_constraints
where constraint_schema = 'late_reverse_db' and table_name = 'late_reverse_child';
deallocate prepare late_reverse_fk_stmt;
drop database late_reverse_db;
set foreign_key_checks = 1;

create table snapshot_baseline (id int);
begin;
prepare snapshot_baseline_stmt from
    'alter table snapshot_baseline add column note int';
-- @session:id=1
use prepare_ddl_schema_change;
alter table snapshot_baseline add column note int;
-- @session
execute snapshot_baseline_stmt;
deallocate prepare snapshot_baseline_stmt;
rollback;

create table local_ddl_generation (id int);
begin;
prepare local_ddl_stmt from
    'alter table local_ddl_generation add column note int';
alter table local_ddl_generation add column note int;
execute local_ddl_stmt;
deallocate prepare local_ddl_stmt;
rollback;

create table rollback_prepared_schema (a int);
insert into rollback_prepared_schema values (1);
prepare rollback_schema_stmt from 'select * from rollback_prepared_schema';
begin;
alter table rollback_prepared_schema add column b int;
execute rollback_schema_stmt;
rollback;
execute rollback_schema_stmt;
deallocate prepare rollback_schema_stmt;

create table clone_generation_src (id int);
begin;
prepare clone_generation_stmt from
    'drop table if exists clone_generation_dst';
create table clone_generation_dst clone clone_generation_src;
execute clone_generation_stmt;
deallocate prepare clone_generation_stmt;
commit;
select count(*)
from information_schema.tables
where table_schema = 'prepare_ddl_schema_change'
  and table_name = 'clone_generation_dst';

create table prepared_view_t1 (a int);
create table prepared_view_t2 (b bigint);
create view prepared_source_view as select a from prepared_view_t1;
prepare prepared_view_dependency_stmt from
    'create view prepared_target_view as select * from prepared_source_view';
-- @session:id=1
use prepare_ddl_schema_change;
alter view prepared_source_view as select b from prepared_view_t2;
-- @session
execute prepared_view_dependency_stmt;
select column_name, data_type
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change'
  and table_name = 'prepared_target_view'
order by ordinal_position;
deallocate prepare prepared_view_dependency_stmt;

create table stale_view_base (a int);
create view stale_view_dependency as select * from stale_view_base;
select * from stale_view_dependency;
drop view stale_view_dependency;
prepare unrelated_after_view_stmt from 'drop table if exists unrelated_after_view';
execute unrelated_after_view_stmt;
deallocate prepare unrelated_after_view_stmt;

create view `prepared_view@snapshot=x` as select a from stale_view_base;
prepare special_view_name_stmt from 'select * from `prepared_view@snapshot=x`';
execute special_view_name_stmt;
deallocate prepare special_view_name_stmt;

set save_query_result = on;
/* save_result */ select 7 as prepared_result_scan_value;
prepare prepared_result_scan_stmt from
    'select * from result_scan(last_query_id(-1)) as r';
execute prepared_result_scan_stmt;
deallocate prepare prepared_result_scan_stmt;

create database `prepared#view_db`;
create table `prepared#view_db`.src (a int);
insert into `prepared#view_db`.src values (8);
create view `prepared#view_db`.v as select a from `prepared#view_db`.src;
prepare prepared_hash_database_view_stmt from
    'select * from `prepared#view_db`.v';
execute prepared_hash_database_view_stmt;
deallocate prepare prepared_hash_database_view_stmt;
drop database `prepared#view_db`;

drop snapshot if exists prepared_view_snapshot;
create table prepared_snapshot_base (a int);
insert into prepared_snapshot_base values (1);
create view prepared_snapshot_view as select * from prepared_snapshot_base;
create snapshot prepared_view_snapshot for account;
drop view prepared_snapshot_view;
prepare historical_view_stmt from
    'select * from prepared_snapshot_view {snapshot = ''prepared_view_snapshot''}';
execute historical_view_stmt;
deallocate prepare historical_view_stmt;
drop snapshot prepared_view_snapshot;

create external table prepared_external_source (a int)
infile{"filepath"='$resources/external_table_file/ex_table_number.csv'}
fields terminated by ',' enclosed by '\"' lines terminated by '\n';
prepare prepared_external_dependency_stmt from
    'create view prepared_external_view as select * from prepared_external_source';
-- @session:id=1
drop table prepared_external_source;
create external table prepared_external_source (b bigint)
infile{"filepath"='$resources/external_table_file/ex_table_number.csv'}
fields terminated by ',' enclosed by '\"' lines terminated by '\n';
-- @session
execute prepared_external_dependency_stmt;
select column_name, data_type
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change'
  and table_name = 'prepared_external_view'
order by ordinal_position;
deallocate prepare prepared_external_dependency_stmt;

create database clone_prepare_db1;
create database clone_prepare_db2;
create table clone_prepare_db1.src (a int);
create table clone_prepare_db2.src (b bigint);
use clone_prepare_db1;
prepare clone_default_db_stmt from 'create table dst clone src';
use clone_prepare_db2;
execute clone_default_db_stmt;
select column_name
from information_schema.columns
where table_schema = 'clone_prepare_db1' and table_name = 'dst'
order by ordinal_position;
select count(*)
from information_schema.tables
where table_schema = 'clone_prepare_db2' and table_name = 'dst';
drop table clone_prepare_db1.dst;
use prepare_ddl_schema_change;
execute clone_default_db_stmt;
select column_name
from information_schema.columns
where table_schema = 'clone_prepare_db1' and table_name = 'dst'
order by ordinal_position;
select count(*)
from information_schema.tables
where table_schema = 'prepare_ddl_schema_change' and table_name = 'dst';
deallocate prepare clone_default_db_stmt;
drop database clone_prepare_db1;
drop database clone_prepare_db2;

create table prepared_snapshot_lifecycle (a int);
insert into prepared_snapshot_lifecycle values (1);
create snapshot prepared_snapshot_lifecycle_snap for account;
prepare prepared_snapshot_lifecycle_stmt from
    'select * from prepared_snapshot_lifecycle
     {snapshot = ''prepared_snapshot_lifecycle_snap''} order by a';
execute prepared_snapshot_lifecycle_stmt;
drop snapshot prepared_snapshot_lifecycle_snap;
execute prepared_snapshot_lifecycle_stmt;
create snapshot prepared_snapshot_lifecycle_snap for account;
insert into prepared_snapshot_lifecycle values (2);
drop snapshot prepared_snapshot_lifecycle_snap;
create snapshot prepared_snapshot_lifecycle_snap for account;
execute prepared_snapshot_lifecycle_stmt;
deallocate prepare prepared_snapshot_lifecycle_stmt;
drop snapshot prepared_snapshot_lifecycle_snap;

create database prepared_rename_other_db;
create table prepared_rename_source (a int);
prepare prepared_rename_stmt from
    'rename table prepared_rename_source
     to prepare_ddl_schema_change.prepared_rename_target';
-- @session:id=1
create table prepare_ddl_schema_change.prepared_rename_target (a int);
-- @session
execute prepared_rename_stmt;
deallocate prepare prepared_rename_stmt;
drop table prepared_rename_source;
drop table prepared_rename_target;

create table prepared_alter_rename_source (a int);
prepare prepared_alter_rename_stmt from
    'alter table prepared_alter_rename_source
     rename to prepare_ddl_schema_change.prepared_alter_rename_target';
-- @session:id=1
create table prepare_ddl_schema_change.prepared_alter_rename_target (a int);
-- @session
execute prepared_alter_rename_stmt;
deallocate prepare prepared_alter_rename_stmt;
drop table prepared_alter_rename_source;
drop table prepared_alter_rename_target;

-- Cross-database targets are rejected independently at PREPARE time.
create table prepared_cross_db_rename_source (a int);
prepare prepared_cross_db_rename_stmt from
    'rename table prepared_cross_db_rename_source
     to prepared_rename_other_db.prepared_cross_db_rename_target';
drop table prepared_cross_db_rename_source;

create table prepared_cross_db_alter_source (a int);
prepare prepared_cross_db_alter_stmt from
    'alter table prepared_cross_db_alter_source
     rename to prepared_rename_other_db.prepared_cross_db_alter_target';
drop table prepared_cross_db_alter_source;
drop database prepared_rename_other_db;

prepare prepared_nested_proc_drop from
    'drop table if exists prepared_nested_proc_table';
create procedure prepared_inner_ddl()
    'begin create table prepared_nested_proc_table (a int); end';
create procedure prepared_outer_ddl()
    'begin call prepared_inner_ddl(); end';
call prepared_outer_ddl();
execute prepared_nested_proc_drop;
show tables like 'prepared_nested_proc_table';
deallocate prepare prepared_nested_proc_drop;
drop procedure prepared_outer_ddl;
drop procedure prepared_inner_ddl;

-- Prepared SHOW metadata invalidation across sessions (issues #33353/#33367):
-- a warmed handle must refresh after committed cross-session DDL, preserve the
-- refreshed definitions, and fail with the exact missing-table and
-- missing-snapshot errors after a cross-session DROP.
create table show_inval_target (id int primary key, v int, key idx_show_v(v));
prepare show_inval_create_stmt from 'show create table show_inval_target';
execute show_inval_create_stmt;
-- @session:id=1
use prepare_ddl_schema_change;
alter table show_inval_target algorithm=copy, add column note varchar(20) default 'x';
-- @session
execute show_inval_create_stmt;
select column_name
from information_schema.columns
where table_schema = 'prepare_ddl_schema_change'
  and table_name = 'show_inval_target'
order by ordinal_position;
deallocate prepare show_inval_create_stmt;

-- The whole lifecycle runs on ONE warmed SHOW INDEX handle. The actual
-- original handle is executed before the other session drops the table, so
-- its old index rows are asserted while warm; after the committed DROP the
-- same handle must report the exact missing-table error; and after the
-- recreate the SAME handle must serve the exact updated index rows.
prepare show_index_stmt from 'show index from show_inval_target';
execute show_index_stmt;
-- @session:id=1
use prepare_ddl_schema_change;
drop table show_inval_target;
-- @session
execute show_index_stmt;
show index from show_inval_target;
create table show_inval_target (id int primary key, v int, key idx_show_new(v));
execute show_index_stmt;
show index from show_inval_target;
deallocate prepare show_index_stmt;
drop table show_inval_target;

-- #33353: a warmed snapshot-qualified handle keeps the transaction's own
-- visibility policy inside a repeatable-read transaction, and after the commit
-- the same handle, the direct control, and a fresh PREPARE all report the
-- dropped snapshot.
create table show_snapshot_target (a int);
create snapshot show_inv_snapshot for database prepare_ddl_schema_change;
prepare show_snapshot_stmt from
    'show create table show_snapshot_target {snapshot = ''show_inv_snapshot''}';
execute show_snapshot_stmt;
set session transaction isolation level repeatable read;
begin;
select * from show_snapshot_target;
-- @session:id=1
use prepare_ddl_schema_change;
drop snapshot show_inv_snapshot;
-- @session
execute show_snapshot_stmt;
show create table show_snapshot_target {snapshot = 'show_inv_snapshot'};
commit;
execute show_snapshot_stmt;
execute show_snapshot_stmt;
show create table show_snapshot_target {snapshot = 'show_inv_snapshot'};
prepare show_snapshot_fresh from
    'show create table show_snapshot_target {snapshot = ''show_inv_snapshot''}';
deallocate prepare show_snapshot_stmt;
set session transaction isolation level read committed;
drop table show_snapshot_target;

-- Review 6098082745: SHOW CREATE TABLE renders each foreign-key parent's
-- current identity, so a warmed handle must refresh after the parent is
-- renamed in another session, exactly like the direct statement. Both
-- constraints reference the same parent, so the refreshed handle proves the
-- deduplicated parent identity reached the captured dependencies. The
-- earlier foreign-key-add case in this file keeps its own fk_parent and
-- fk_child alive until the database drop, so this section uses distinct
-- names.
create table fk_show_parent (id int primary key, v int, key idx_fk_p(v));
create table fk_show_child (id int primary key, pid int, mid int, constraint fk_show_a foreign key (pid) references fk_show_parent(id), constraint fk_show_b foreign key (mid) references fk_show_parent(id));
prepare fk_show_stmt from 'show create table fk_show_child';
execute fk_show_stmt;
-- @session:id=1
use prepare_ddl_schema_change;
alter table fk_show_parent rename to fk_show_parent_renamed;
-- @session
execute fk_show_stmt;
show create table fk_show_child;
prepare fk_show_fresh from 'show create table fk_show_child';
execute fk_show_fresh;
deallocate prepare fk_show_stmt;
deallocate prepare fk_show_fresh;
drop table fk_show_child;
drop table fk_show_parent_renamed;

-- Review 6099442104: SHOW CREATE TABLE omits the table-level collation only
-- while the target database's default still supplies utf8mb4_general_ci, so
-- a warmed handle must refresh after another session commits ALTER DATABASE
-- to a different default, exactly like the direct statement, flip back when
-- the supplying default is restored, keep an explicit column override, and
-- keep rendering through a default rewrite that does not change the
-- collation.
create database dd_show_defdb default character set utf8mb4 default collate utf8mb4_general_ci;
create table dd_show_defdb.dd_show_child (a varchar(10), b varchar(10) collate utf8mb4_bin);
prepare dd_show_stmt from 'show create table dd_show_defdb.dd_show_child';
execute dd_show_stmt;
-- @session:id=1
use prepare_ddl_schema_change;
alter database dd_show_defdb default collate utf8mb4_bin;
-- @session
execute dd_show_stmt;
show create table dd_show_defdb.dd_show_child;
alter database dd_show_defdb default collate utf8mb4_general_ci;
execute dd_show_stmt;
alter database dd_show_defdb default collate utf8mb4_general_ci;
execute dd_show_stmt;
deallocate prepare dd_show_stmt;
drop table dd_show_defdb.dd_show_child;
drop database dd_show_defdb;

drop database prepare_ddl_schema_change;
