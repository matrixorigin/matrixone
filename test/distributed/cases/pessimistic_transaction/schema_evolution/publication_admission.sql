drop snapshot if exists evolution_admission_snap;
drop publication if exists evolution_admission_pub;
drop database if exists evolution_admission_db;
drop account if exists evolution_admission_reader;
create account evolution_admission_reader admin_name = 'admin' identified by '111';
create database evolution_admission_db;
create table evolution_admission_db.src (id int primary key);
create table evolution_admission_db.writer_marker (id int primary key);

-- CREATE PUBLICATION must reach its catalog write without acquiring the
-- Snapshot lifecycle row. The first session keeps it locked throughout.
begin;
select feature_code from mo_catalog.mo_feature_registry where feature_code = 'SNAPSHOT' for update;
-- @session:id=1{
create publication evolution_admission_pub database evolution_admission_db account evolution_admission_reader;
select count(*) from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'evolution_admission_pub';
-- @session}
rollback;

-- A waiting ALTER PUBLICATION must commit after the exclusive holder commits
-- a write to an unrelated table.
begin;
select cast(rel_id > 0 as signed) as admission_row_exists from mo_catalog.mo_tables where account_id = 0 and reldatabase = 'mo_catalog' and relname = 'mo_pubs' for update;
insert into evolution_admission_db.writer_marker values (1);
-- @session:id=1{
-- @wait:0:commit
alter publication evolution_admission_pub table src;
select count(*) from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'evolution_admission_pub' and table_list = 'src';
-- @session}

create snapshot evolution_admission_snap for database evolution_admission_db;
drop publication evolution_admission_pub;
restore database evolution_admission_db {snapshot='evolution_admission_snap'};
select count(*) from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'evolution_admission_pub' and table_list = 'src';
drop snapshot evolution_admission_snap;

drop publication evolution_admission_pub;
drop database evolution_admission_db;
drop account evolution_admission_reader;
