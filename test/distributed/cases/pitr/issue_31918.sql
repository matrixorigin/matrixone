drop pitr if exists pq;
drop pitr if exists pp_ga;
drop pitr if exists dup31918;
drop database if exists gd;
create database gd;
create table gd.t(id int primary key, pad varchar(100));
create pitr pq for table gd t range 1 'h';
truncate table gd.t;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where p.database_name = 'gd' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.rel_id;
alter table gd.t add column z int, add index(z);
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where p.database_name = 'gd' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.rel_id;
insert into gd.t select result, repeat('x',100), 1 from generate_series(1,20000) g;
insert into gd.t values (999999,'marker',1);
select mo_ctl('dn','flush','gd.t') like '%OK%' as succeeded;
-- @sleep:1
-- @capture:i31918_gd_marker
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
delete from gd.t;
select mo_ctl('dn','flush','gd.t') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
restore database gd table t from pitr pq '{{i31918_gd_marker}}';
select count(*) as n, max(id) as last_id from gd.t;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where p.database_name = 'gd' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.rel_id;
create pitr dup31918 for table gd t range 1 'h';
alter pitr pq range 1 'h';
drop table gd.t;
create table gd.t (id int);
insert into gd.t values (42);
-- @sleep:1
-- @capture:i31918_recreated
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
restore database gd table t from pitr pq '{{i31918_recreated}}';
select id from gd.t;
create pitr dup31918 for table gd t range 1 'h';
drop pitr dup31918;
drop pitr pq;
drop database gd;
drop database if exists ga;
create database ga;
create pitr pp_ga for database ga range 1 'h';
create table ga.t(id int primary key, pad varchar(100));
insert into ga.t select result, repeat('x',100) from generate_series(1,20000) g;
select mo_ctl('dn','flush','ga.t') like '%OK%' as succeeded;
-- @sleep:1
-- @capture:i31918_ga_original
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
restore database ga from pitr pp_ga '{{i31918_ga_original}}';
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where p.database_name = 'ga' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.reldatabase_id;
truncate table ga.t;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where p.database_name = 'ga' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.reldatabase_id;
alter table ga.t add column z int, add index(z);
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where p.database_name = 'ga' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.reldatabase_id;
insert into ga.t select result, repeat('x',100), 1 from generate_series(1,20000) g;
insert into ga.t values (999999,'marker',1);
select mo_ctl('dn','flush','ga.t') like '%OK%' as succeeded;
-- @sleep:1
-- @capture:i31918_ga_marker
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
delete from ga.t;
select mo_ctl('dn','flush','ga.t') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
restore database ga from pitr pp_ga '{{i31918_ga_marker}}';
select count(*) as n, max(id) as last_id from ga.t;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where p.database_name = 'ga' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.reldatabase_id;
create pitr dup31918 for database ga range 1 'h';
select mo_ctl('dn','flush','mo_catalog.mo_pitr') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
restore database ga from pitr pp_ga '{{i31918_ga_original}}';
select count(*) as n, max(id) as last_id from ga.t;
-- @regex("database +¦ +sys +¦ +ga +¦ +t +¦ +.*'source_name':'pp_ga'.*'source_name':'pp_ga'.*",true)
show recovery_window for database ga;
drop pitr pp_ga;
drop database ga;

-- Recover a pre-TRUNCATE table generation after publishing two successors.
drop pitr if exists old31918;
drop database if exists old31918_db;
create database old31918_db;
create table old31918_db.t (id int primary key);
truncate table old31918_db.t;
create pitr old31918 for table old31918_db t range 1 'h';
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where p.pitr_name = 'old31918' and p.pitr_status = 1 and t.reldatabase = 'old31918_db' and t.relname = 't';
insert into old31918_db.t values (17);
select mo_ctl('dn','flush','old31918_db.t') like '%OK%' as succeeded;
-- @sleep:1
-- @capture:i31918_table_old
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
rename table old31918_db.t to old31918_db.u;
truncate table old31918_db.u;
alter table old31918_db.u add column z int, add index(z);
rename table old31918_db.u to old31918_db.t;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where p.pitr_name = 'old31918' and p.pitr_status = 1 and t.reldatabase = 'old31918_db' and t.relname = 't';
insert into old31918_db.t values (23,1);
select mo_ctl('dn','flush','old31918_db.t') like '%OK%' as succeeded;
-- @sleep:1
-- @capture:i31918_table_new
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
select mo_ctl('dn','flush','mo_catalog.mo_pitr') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
restore database old31918_db table t from pitr old31918 '{{i31918_table_old}}';
select id from old31918_db.t;
restore database old31918_db table t from pitr old31918 '{{i31918_table_new}}';
select id, z from old31918_db.t;
-- @regex("table +¦ +sys +¦ +old31918_db +¦ +t +¦ +.*'source_name':'old31918'.*'source_name':'old31918'.*",true)
show recovery_window for table old31918_db t;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where p.pitr_name = 'old31918' and p.pitr_status = 1 and t.reldatabase = 'old31918_db' and t.relname = 't';
drop pitr old31918;
drop database old31918_db;

-- INTERNAL policies created after a physical replacement must survive GC.
drop pitr if exists internal31918;
drop database if exists ic31918;
create database ic31918;
create table ic31918.t(id int primary key);
alter table ic31918.t add column z int, add index(z);
create pitr internal31918 for table ic31918 t range 1 'h' internal;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where p.pitr_name = 'internal31918' and p.pitr_status = 1 and t.reldatabase = 'ic31918' and t.relname = 't';
insert into ic31918.t values (31,7);
select mo_ctl('dn','flush','ic31918.t') like '%OK%' as succeeded;
-- @sleep:1
-- @capture:i31918_internal
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
delete from ic31918.t;
select mo_ctl('dn','flush','ic31918.t') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
select mo_ctl('dn','globalcheckpoint','') like '%OK%' as succeeded;
select mo_ctl('dn','diskcleaner','force_gc') like '%OK%' as succeeded;
restore database ic31918 table t from pitr internal31918 '{{i31918_internal}}';
select id, z from ic31918.t;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where p.pitr_name = 'internal31918' and p.pitr_status = 1 and t.reldatabase = 'ic31918' and t.relname = 't';
drop pitr internal31918;
drop database ic31918;

-- Repartitioning also replaces the physical parent.
drop pitr if exists p_part31918;
drop database if exists part31918;
create database part31918;
use part31918;
create table t(id int primary key) partition by range columns(id) (partition p0 values less than (10), partition p1 values less than (100));
insert into t values (7);
create pitr p_part31918 for table part31918 t range 1 'h';
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where t.reldatabase = 'part31918' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.rel_id;
alter table t partition by range columns(id) (partition q0 values less than (5), partition q1 values less than (100));
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.database_name = t.reldatabase where t.reldatabase = 'part31918' and t.relname = 't' and p.pitr_status = 1 and p.obj_id = t.rel_id;
select id from t;
drop pitr p_part31918;
drop database part31918;

-- Restoring the renamed table via PITR must not transfer its policy to the new t.
drop snapshot if exists rs31918;
drop pitr if exists rt31918;
drop pitr if exists rd31918;
drop database if exists rename31918;
create database rename31918;
create table rename31918.t(id int primary key);
insert into rename31918.t values (11);
create pitr rt31918 for table rename31918 t range 1 'h';
create pitr rd31918 for database rename31918 range 1 'h';
-- @capture:i31918_prior_id
select obj_id from mo_catalog.mo_pitr where pitr_name = 'rt31918';
rename table rename31918.t to rename31918.u;
create table rename31918.t(id int primary key);
insert into rename31918.t values (99);
-- @sleep:1
-- @capture:i31918_renamed
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
insert into rename31918.u values (12);
restore database rename31918 table u from pitr rd31918 '{{i31918_renamed}}';
select id from rename31918.u;
select id from rename31918.t;
select count(*) as retired from mo_catalog.mo_pitr where pitr_name = 'rt31918' and pitr_status = 0 and obj_id = {{i31918_prior_id}};
select count(*) as borrowed from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where p.pitr_name = 'rt31918' and t.reldatabase = 'rename31918';
drop pitr rt31918;
drop pitr rd31918;
drop database rename31918;

-- Restoring the renamed table via SNAPSHOT must not transfer its policy to the new t.
drop snapshot if exists rs31918;
drop pitr if exists rt31918;
drop pitr if exists rd31918;
drop database if exists rename31918;
create database rename31918;
create table rename31918.t(id int primary key);
insert into rename31918.t values (11);
create pitr rt31918 for table rename31918 t range 1 'h';
create pitr rd31918 for database rename31918 range 1 'h';
-- @capture:i31918_prior_snapshot_id
select obj_id from mo_catalog.mo_pitr where pitr_name = 'rt31918';
rename table rename31918.t to rename31918.u;
create table rename31918.t(id int primary key);
insert into rename31918.t values (99);
create snapshot rs31918 for account;
insert into rename31918.u values (12);
restore table rename31918.u{snapshot='rs31918'};
drop snapshot rs31918;
select id from rename31918.u;
select id from rename31918.t;
select count(*) as retired from mo_catalog.mo_pitr where pitr_name = 'rt31918' and pitr_status = 0 and obj_id = {{i31918_prior_snapshot_id}};
select count(*) as borrowed from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where p.pitr_name = 'rt31918' and t.reldatabase = 'rename31918';
drop pitr rt31918;
drop pitr rd31918;
drop database rename31918;

-- The snapshot predates the policy and its t is unrelated to the restored u.
create database rename31918;
create table rename31918.t(id int primary key);
insert into rename31918.t values (99);
create table rename31918.u(id int primary key);
insert into rename31918.u values (11);
create snapshot rs31918 for account;
rename table rename31918.t to rename31918.v;
rename table rename31918.u to rename31918.t;
create pitr rt31918 for table rename31918 t range 1 'h';
-- @capture:i31918_swap_id
select obj_id from mo_catalog.mo_pitr where pitr_name = 'rt31918';
rename table rename31918.t to rename31918.u;
rename table rename31918.v to rename31918.t;
insert into rename31918.u values (12);
restore table rename31918.u{snapshot='rs31918'};
drop snapshot rs31918;
select id from rename31918.u;
select id from rename31918.t;
select count(*) as retired from mo_catalog.mo_pitr where pitr_name = 'rt31918' and pitr_status = 0 and obj_id = {{i31918_swap_id}};
select count(*) as borrowed from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where p.pitr_name = 'rt31918' and t.reldatabase = 'rename31918';
drop pitr rt31918;
drop database rename31918;

-- Rename back before PITR restore. Only the sibling belongs to its source policy.
drop snapshot if exists back31918;
drop pitr if exists pt31918;
drop pitr if exists ps31918;
drop pitr if exists pd31918;
drop database if exists back31918;
create database back31918;
create table back31918.t (id int primary key);
create table back31918.s (id int primary key);
insert into back31918.t values (11);
insert into back31918.s values (33);
create pitr pt31918 for table back31918 t range 1 'h';
create pitr ps31918 for table back31918 s range 1 'h';
create pitr pd31918 for database back31918 range 1 'h';
-- @capture:i31918_old_pitr
select obj_id from mo_catalog.mo_pitr where pitr_name = 'pt31918';
rename table back31918.t to back31918.u;
create table back31918.t (id int primary key);
insert into back31918.t values (99);
-- @sleep:1
-- @capture:i31918_back
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
drop table back31918.t;
rename table back31918.u to back31918.t;
truncate table back31918.s;
restore database back31918 from pitr pd31918 '{{i31918_back}}';
select t.id as unrelated, u.id as original, s.id as sibling from back31918.t t cross join back31918.u u cross join back31918.s s;
select count(*) as retired from mo_catalog.mo_pitr where pitr_name = 'pt31918' and pitr_status = 0 and obj_id = {{i31918_old_pitr}};
select count(*) as protected_sibling from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where t.reldatabase = 'back31918' and t.relname = 's' and p.pitr_name = 'ps31918' and p.pitr_status = 1;
drop pitr pt31918;
drop pitr ps31918;
drop pitr pd31918;
drop database back31918;

-- Rename back before SNAPSHOT restore. Only the sibling belongs to its source policy.
drop snapshot if exists back31918;
drop pitr if exists pt31918;
drop pitr if exists ps31918;
drop pitr if exists pd31918;
drop database if exists back31918;
create database back31918;
create table back31918.t (id int primary key);
create table back31918.s (id int primary key);
insert into back31918.t values (11);
insert into back31918.s values (33);
create pitr pt31918 for table back31918 t range 1 'h';
create pitr ps31918 for table back31918 s range 1 'h';
create pitr pd31918 for database back31918 range 1 'h';
-- @capture:i31918_old_snapshot
select obj_id from mo_catalog.mo_pitr where pitr_name = 'pt31918';
rename table back31918.t to back31918.u;
create table back31918.t (id int primary key);
insert into back31918.t values (99);
create snapshot back31918 for account;
drop table back31918.t;
rename table back31918.u to back31918.t;
truncate table back31918.s;
restore database back31918{snapshot='back31918'};
drop snapshot back31918;
select t.id as unrelated, u.id as original, s.id as sibling from back31918.t t cross join back31918.u u cross join back31918.s s;
select count(*) as retired from mo_catalog.mo_pitr where pitr_name = 'pt31918' and pitr_status = 0 and obj_id = {{i31918_old_snapshot}};
select count(*) as protected_sibling from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.obj_id = t.rel_id where t.reldatabase = 'back31918' and t.relname = 's' and p.pitr_name = 'ps31918' and p.pitr_status = 1;
drop pitr pt31918;
drop pitr ps31918;
drop pitr pd31918;
drop database back31918;

-- Create policies between physical replacements, then restore an intermediate version.
drop pitr if exists ps31918;
drop pitr if exists pv31918;
drop database if exists sr31918;
create database sr31918;
use sr31918;
create sequence s start with 1;
alter sequence s start with 10;
create view v as select 1 as x;
alter view v as select 10 as x;
create pitr ps31918 for table sr31918 s range 1 'h';
create pitr pv31918 for table sr31918 v range 1 'h' internal;
alter sequence s start with 20;
alter view v as select 20 as x;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.account_id=t.account_id and p.database_name=t.reldatabase and p.table_name=t.relname and p.obj_id=t.rel_id where p.database_name='sr31918' and p.pitr_status=1;
-- @sleep:1
-- @capture:i31918_intermediate
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
alter sequence s start with 30;
create or replace view v as select 30 as x;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.account_id=t.account_id and p.database_name=t.reldatabase and p.table_name=t.relname and p.obj_id=t.rel_id where p.database_name='sr31918' and p.pitr_status=1;
-- @regex("table +¦ +sys +¦ +sr31918 +¦ +s +¦ +.*'source_name':'ps31918'.*'source_name':'ps31918'.*'source_name':'ps31918'.*",true)
show recovery_window for table sr31918 s;
restore database sr31918 table s from pitr ps31918 '{{i31918_intermediate}}';
-- @regex("table +¦ +sys +¦ +sr31918 +¦ +v +¦ +.*'source_name':'pv31918'.*'source_name':'pv31918'.*'source_name':'pv31918'.*",true)
show recovery_window for table sr31918 v;
restore database sr31918 table v from pitr pv31918 '{{i31918_intermediate}}';
select nextval('s') as n;
select x from v;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.account_id=t.account_id and p.database_name=t.reldatabase and p.table_name=t.relname and p.obj_id=t.rel_id where p.database_name='sr31918' and p.pitr_status=1;
drop sequence s;
drop view v;
create sequence s start with 42;
create view v as select 42 as x;
select count(*) as retired from mo_catalog.mo_pitr where database_name='sr31918' and pitr_status=0;
-- @sleep:1
-- @capture:i31918_unrelated
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
restore database sr31918 table s from pitr ps31918 '{{i31918_unrelated}}';
restore database sr31918 table v from pitr pv31918 '{{i31918_unrelated}}';
select nextval('s') as n;
select x from v;
drop pitr ps31918;
drop pitr pv31918;
drop database sr31918;

-- Bulk restore must rebind both policies before the next table-level restore.
drop snapshot if exists bulk31918;
drop pitr if exists pd31918;
drop pitr if exists ps31918;
drop pitr if exists pv31918;
drop database if exists bulk31918;
create database bulk31918;
use bulk31918;
create sequence s start with 10;
create view v as select 10 as x;
create pitr ps31918 for table bulk31918 s range 1 'h';
create pitr pv31918 for table bulk31918 v range 1 'h' internal;
create pitr pd31918 for database bulk31918 range 1 'h';
create snapshot bulk31918 for database bulk31918;
-- @sleep:1
-- @capture:i31918_bulk
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
alter sequence s start with 20;
alter view v as select 20 as x;
restore database bulk31918 from pitr pd31918 '{{i31918_bulk}}';
use bulk31918;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.account_id=t.account_id and p.database_name=t.reldatabase and p.table_name=t.relname and p.obj_id=t.rel_id where p.database_name='bulk31918' and p.pitr_status=1;
-- @sleep:1
-- @capture:i31918_after_pitr
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
alter sequence s start with 30;
create or replace view v as select 30 as x;
restore database bulk31918 table s from pitr ps31918 '{{i31918_after_pitr}}';
restore database bulk31918 table v from pitr pv31918 '{{i31918_after_pitr}}';
select nextval('s') as n;
select x from v;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.account_id=t.account_id and p.database_name=t.reldatabase and p.table_name=t.relname and p.obj_id=t.rel_id where p.database_name='bulk31918' and p.pitr_status=1;
restore database sys.bulk31918{snapshot='bulk31918'};
drop snapshot bulk31918;
use bulk31918;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.account_id=t.account_id and p.database_name=t.reldatabase and p.table_name=t.relname and p.obj_id=t.rel_id where p.database_name='bulk31918' and p.pitr_status=1;
-- @sleep:1
-- @capture:i31918_after_snapshot
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @sleep:1
alter sequence s start with 30;
create or replace view v as select 30 as x;
restore database bulk31918 table s from pitr ps31918 '{{i31918_after_snapshot}}';
restore database bulk31918 table v from pitr pv31918 '{{i31918_after_snapshot}}';
select nextval('s') as n;
select x from v;
select count(*) as bound from mo_catalog.mo_pitr p join mo_catalog.mo_tables t on p.account_id=t.account_id and p.database_name=t.reldatabase and p.table_name=t.relname and p.obj_id=t.rel_id where p.database_name='bulk31918' and p.pitr_status=1;
drop database bulk31918;
create database bulk31918;
use bulk31918;
create sequence s start with 42;
create view v as select 42 as x;
select count(*) as retired from mo_catalog.mo_pitr where database_name='bulk31918' and pitr_status=0;
drop pitr ps31918;
drop pitr pv31918;
drop pitr pd31918;
drop database bulk31918;
