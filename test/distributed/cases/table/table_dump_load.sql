drop database if exists table_dump_load_bvt;
create database table_dump_load_bvt;
use table_dump_load_bvt;
drop stage if exists table_dump_load_stage;
create stage table_dump_load_stage url = 'file:///tmp/mo-table-dump-load-bvt-25782-v3/';
remove files from stage if exists 'stage://table_dump_load_stage/full/*';
remove files from stage if exists 'stage://table_dump_load_stage/full/objects/*';
remove files from stage if exists 'stage://table_dump_load_stage/metadata/*';
remove files from stage if exists 'stage://table_dump_load_stage/auto/*';
remove files from stage if exists 'stage://table_dump_load_stage/auto/objects/*';
remove files from stage if exists 'stage://table_dump_load_stage/indexed/*';
remove files from stage if exists 'stage://table_dump_load_stage/schema/*';
remove files from stage if exists 'stage://table_dump_load_stage/altered/*';
remove files from stage if exists 'stage://table_dump_load_stage/named/*';
remove files from stage if exists 'stage://table_dump_load_stage/check_alias/*';
remove files from stage if exists 'stage://table_dump_load_stage/check_namespace/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding_reverse/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding_position/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding_nn/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding_nn/objects/*';
remove files from stage if exists 'stage://table_dump_load_stage/timestamp_precision/*';
remove files from stage if exists 'stage://table_dump_load_stage/current_clock/*';

create table src (id int primary key, value varchar(32));
insert into src values (1, 'one'), (2, 'two'), (3, 'three');
-- @separator:table
select mo_ctl('dn', 'flush', 'table_dump_load_bvt.src');
delete from src where id = 2;
-- @separator:table
select mo_ctl('dn', 'flush', 'table_dump_load_bvt.src');

dump table src to 'stage://table_dump_load_stage/full';
create table dst like src;
load table dst from 'stage://table_dump_load_stage/full';
select * from dst order by id;

dump table src to 'stage://table_dump_load_stage/metadata' metadata only;
create table metadata_dst like src;
load table metadata_dst from 'stage://table_dump_load_stage/metadata';
select * from metadata_dst order by id;

create table auto_src (hist_id int auto_increment primary key, value varchar(32));
insert into auto_src (value) values ('one'), ('two');
insert into auto_src (hist_id, value) values (100000, 'explicit');
-- @separator:table
select mo_ctl('dn', 'flush', 'table_dump_load_bvt.auto_src');
dump table auto_src to 'stage://table_dump_load_stage/auto';
create table auto_dst like auto_src;
load table auto_dst from 'stage://table_dump_load_stage/auto';
insert into auto_dst (value) values ('after-load');
select count(*) from auto_dst;
select hist_id > 100000 as auto_increment_restored from auto_dst where value = 'after-load';

-- An implicit table charset and its explicit server-default spelling create
-- storage-compatible secondary-index relations. Their internal table-default
-- metadata can differ even though the indexed column types are identical.
create table index_src (id varchar(255) primary key, value varchar(32), key idx_value (value));
dump table index_src to 'stage://table_dump_load_stage/indexed' metadata only;
create table index_dst (id varchar(255) primary key, value varchar(32), key idx_value (value)) collate=utf8mb4_general_ci;
load table index_dst from 'stage://table_dump_load_stage/indexed';
select count(*) from index_dst;

-- Replay the live schema after CREATE INDEX, with a renamed anonymous CHECK
-- and a default authored under a different SQL mode.
set @dump_sql_mode = @@sql_mode;
set sql_mode = 'NO_BACKSLASH_ESCAPES';
create table schema_src (id int primary key, n int, label varchar(8) default 'a\b', check (n > 0)) comment='path\bin''s';
create index ix_n on schema_src(n);
set sql_mode = '';
dump table schema_src to 'stage://table_dump_load_stage/schema' metadata only;
insert into schema_src(id,n) values (2,0);
load table schema_dst from 'stage://table_dump_load_stage/schema';
select column_name from information_schema.statistics
where table_schema = 'table_dump_load_bvt' and table_name = 'schema_dst' and index_name = 'ix_n';
select table_name, hex(table_comment) as comment_bytes
from information_schema.tables
where table_schema = 'table_dump_load_bvt' and table_name in ('schema_src', 'schema_dst')
order by table_name;
insert into schema_dst(id,n) values (1,2);
select hex(label) as default_bytes from schema_dst;
insert into schema_dst(id,n) values (2,0);
-- Historical zero dates and a surviving anonymous CHECK with a gap in its
-- numbering must replay under the caller's strict mode without changing it.
create table alter_src (id int, d date default '0000-00-00', check (id <> 0));
alter table alter_src add check (id > 0);
alter table alter_src drop check alter_src_chk_1;
dump table alter_src to 'stage://table_dump_load_stage/altered' metadata only;
set sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE';
load table alter_src from 'stage://table_dump_load_stage/altered';
load table alter_dst from 'stage://table_dump_load_stage/altered';
insert into alter_dst(id,d) values (-1,'2020-01-01');
create table strict_control (d date default '0000-00-00');
insert into alter_src(id) values (1);
insert into alter_dst(id) values (1);
set sql_mode = '';
insert into alter_dst(id) values (1);
select cast(d as char) as stored_default from alter_dst;

-- A user may explicitly choose a name that looks engine-generated.
create table named_src (id int);
alter table named_src add constraint named_src_chk_1 check (id > 0);
dump table named_src to 'stage://table_dump_load_stage/named' metadata only;
load table named_dst from 'stage://table_dump_load_stage/named';

-- The destination's generated name can collide with a source explicit symbol.
create database table_dump_load_check_alias_bvt;
create table check_alias_src (v int, constraint dst_chk_2 check (v > 0), check (v < 100), constraint renamed_dst_chk_2 check (v <> 50));
dump table check_alias_src to 'stage://table_dump_load_stage/check_alias' metadata only;
load table table_dump_load_check_alias_bvt.dst from 'stage://table_dump_load_stage/check_alias';
select constraint_name from information_schema.table_constraints
where table_schema = 'table_dump_load_check_alias_bvt' and table_name = 'dst'
order by constraint_name;
insert into table_dump_load_check_alias_bvt.dst values (1);
insert into table_dump_load_check_alias_bvt.dst values (101);
insert into table_dump_load_check_alias_bvt.dst values (0);
alter table table_dump_load_check_alias_bvt.dst rename to renamed_dst;
select constraint_name from information_schema.table_constraints
where table_schema = 'table_dump_load_check_alias_bvt' and table_name = 'renamed_dst'
order by constraint_name;
alter table table_dump_load_check_alias_bvt.renamed_dst rename column v to n;
alter table table_dump_load_check_alias_bvt.renamed_dst rename to final_dst, rename column n to amount;
select constraint_name from information_schema.table_constraints
where table_schema = 'table_dump_load_check_alias_bvt' and table_name = 'final_dst'
order by constraint_name;
insert into table_dump_load_check_alias_bvt.final_dst values (0);
-- The CHECK namespace is shared by sibling tables. Preserve the second
-- anonymous CHECK's preferred suffix when the first one's name is taken.
create table same_name (v int, check (v > 0), check (v < 100));
create table table_dump_load_check_alias_bvt.sibling (
    v int, constraint same_name_chk_1 check (v <> 7)
);
dump table same_name to 'stage://table_dump_load_stage/check_namespace' metadata only;
load table table_dump_load_check_alias_bvt.same_name from 'stage://table_dump_load_stage/check_namespace';
select table_name, constraint_name from information_schema.table_constraints
where table_schema = 'table_dump_load_check_alias_bvt' and table_name in ('same_name', 'sibling')
order by table_name, constraint_name;
insert into table_dump_load_check_alias_bvt.same_name values (0);
insert into table_dump_load_check_alias_bvt.same_name values (101);
insert into table_dump_load_check_alias_bvt.sibling values (7);
drop database table_dump_load_check_alias_bvt;
set sql_mode = @dump_sql_mode;

-- Persisted expressions may be authored under different division increments.
-- The restored table must evaluate future rows like the source, even when its
-- CREATE skeleton was parsed under a different session value.
set div_precision_increment = 10;
create table binding_src (
    a decimal(10,2), b decimal(10,2),
    q decimal(30,12) default (a / b)
);
set div_precision_increment = 4;
alter table binding_src add column r decimal(30,12)
    generated always as (a / b) stored;
insert into binding_src(a,b) values (1,3);
select q,r from binding_src;
-- @separator:table
select mo_ctl('dn', 'flush', 'table_dump_load_bvt.binding_src');
dump table binding_src to 'stage://table_dump_load_stage/binding' metadata only;
load table binding_dst from 'stage://table_dump_load_stage/binding';
insert into binding_dst(a,b) values (1,3);
select q,r from binding_dst order by q;
select count(distinct q) as distinct_default_values from binding_dst;
update binding_dst set a = 2;
select count(distinct r) as distinct_updated_generated_values from binding_dst;
select distinct r from binding_dst;

set div_precision_increment = 4;
create table binding_reverse_src (
    a decimal(10,2), b decimal(10,2),
    q decimal(30,12) default (a / b)
);
set div_precision_increment = 10;
alter table binding_reverse_src add column r decimal(30,12)
    generated always as (a / b) stored;
insert into binding_reverse_src(a,b) values (1,3);
-- @separator:table
select mo_ctl('dn', 'flush', 'table_dump_load_bvt.binding_reverse_src');
dump table binding_reverse_src to 'stage://table_dump_load_stage/binding_reverse' metadata only;
set div_precision_increment = 0;
create table binding_reverse_dst (
    a decimal(10,2), b decimal(10,2),
    q decimal(30,12) default (a / b),
    r decimal(30,12) generated always as (a / b) stored
);
load table binding_reverse_dst from 'stage://table_dump_load_stage/binding_reverse';
insert into binding_reverse_dst(a,b) values (1,3);
select q,r from binding_reverse_dst order by q;
select count(distinct q) as distinct_default_values,
       count(distinct r) as distinct_generated_values from binding_reverse_dst;
update binding_reverse_dst set a = 2;
select count(distinct r) as distinct_updated_generated_values from binding_reverse_dst;
select distinct r from binding_reverse_dst;

-- CREATE accepts base-column forward references in generated expressions.
-- DUMP/LOAD must bind those expressions using the same column positions.
set div_precision_increment = 10;
create table binding_position_src (
    q decimal(30,12) generated always as (a / b) stored,
    a decimal(10,2),
    r decimal(30,12) generated always as (a / b) stored,
    b decimal(10,2)
);
insert into binding_position_src(a,b) values (1,3);
-- @separator:table
select mo_ctl('dn', 'flush', 'table_dump_load_bvt.binding_position_src');
dump table binding_position_src to 'stage://table_dump_load_stage/binding_position' metadata only;
set div_precision_increment = 0;
create table binding_position_dst (
    q decimal(30,12) generated always as (a / b) stored,
    a decimal(10,2),
    r decimal(30,12) generated always as (a / b) stored,
    b decimal(10,2)
);
load table binding_position_dst from 'stage://table_dump_load_stage/binding_position';
select q,r from binding_position_dst;
insert into binding_position_dst(a,b) values (2,3);
select a,q,r from binding_position_dst order by a;

-- CREATE binds column references before catalog NOT NULL augmentation.
-- Preserve the complete original bindings through a full DUMP/LOAD, including
-- a generated expression subsequently authored by ALTER against the catalog.
create table binding_nn_src (
    id int primary key,
    data json not null,
    a bigint not null,
    b bigint default (a+1),
    j longtext collate utf8mb4_bin generated always as (data ->> '$.kind') stored,
    g bigint generated always as (a+a) stored,
    constraint ck check(a>=0)
);
alter table binding_nn_src add column h bigint generated always as (a+a) stored;
insert into binding_nn_src(id,data,a) values
    (1,'{"kind":"alpha"}',2), (2,'{}',0), (3,'{"kind":null}',4);
-- @separator:table
select mo_ctl('dn', 'flush', 'table_dump_load_bvt.binding_nn_src');
dump table binding_nn_src to 'stage://table_dump_load_stage/binding_nn';

create database table_dump_load_nn_restore_bvt;
create table table_dump_load_nn_restore_bvt.binding_nn_dst (
    id int primary key,
    data json not null,
    a bigint not null,
    b bigint default (a+1),
    j longtext collate utf8mb4_bin generated always as (data ->> '$.kind') stored,
    g bigint generated always as (a+a) stored,
    constraint ck check(a>=0)
);
alter table table_dump_load_nn_restore_bvt.binding_nn_dst add column h bigint generated always as (a+a) stored;
load table table_dump_load_nn_restore_bvt.binding_nn_dst from 'stage://table_dump_load_stage/binding_nn';
select id,data,a,b,j,g,h,j is null,hex(j) from table_dump_load_nn_restore_bvt.binding_nn_dst order by id;

insert into table_dump_load_nn_restore_bvt.binding_nn_dst(id,data,a) values (4,'{"kind":"beta"}',5);
select id,data,a,b,j,g,h,j is null,hex(j) from table_dump_load_nn_restore_bvt.binding_nn_dst order by id;
begin;
update table_dump_load_nn_restore_bvt.binding_nn_dst set a=3,data='{"kind":"gamma"}' where id=1;
select id,data,a,b,j,g,h,j is null,hex(j) from table_dump_load_nn_restore_bvt.binding_nn_dst where id=1;
rollback;
select id,data,a,b,j,g,h,j is null,hex(j) from table_dump_load_nn_restore_bvt.binding_nn_dst order by id;

begin;
insert into table_dump_load_nn_restore_bvt.binding_nn_dst(id,data,a) values (99,'{}',-1);
rollback;
select id,data,a,b,j,g,h,j is null,hex(j) from table_dump_load_nn_restore_bvt.binding_nn_dst order by id;
select id,data,a,b,j,g,h,j is null,hex(j) from binding_nn_src order by id;
drop database table_dump_load_nn_restore_bvt;

-- Recreate a missing target from an archive produced by the released writer.
create stage table_dump_legacy_random_stage url = 'file://$resources/table_dump_random_bytes_v429/';
begin;
load table restored_random_bytes from 'stage://table_dump_legacy_random_stage/';
rollback;
select count(*) as restored_tables from information_schema.tables
where table_schema = 'table_dump_load_bvt' and table_name = 'restored_random_bytes';
load table restored_random_bytes from 'stage://table_dump_legacy_random_stage/';
select id,n,hex(fingerprint) from restored_random_bytes order by id;
insert into restored_random_bytes(id,n) values (3,8);
select length(fingerprint) as bytes from restored_random_bytes where id=3;
insert into restored_random_bytes(id,n) values (-1,4);
create table new_random_check (n int, check(length(random_bytes(n)) = n));
truncate table restored_random_bytes;
load table restored_random_bytes from 'stage://table_dump_legacy_random_stage/';
select count(*) as restored_rows from restored_random_bytes;
load table restored_indexed_random from 'stage://table_dump_legacy_random_stage/indexed';
select id,hex(fingerprint) from restored_indexed_random force index (ix_legacy_n) where n=4;
-- This released archive needs NO_BACKSLASH_ESCAPES to reproduce its
-- fingerprint. The anonymous CHECK must be named for the new owner.
set @dump_sql_mode = @@sql_mode;
set sql_mode = '';
load table restored_anon from 'stage://table_dump_legacy_random_stage/anonymous';
select id,n from restored_anon;
select hex(table_comment) as comment_bytes from information_schema.tables
where table_schema = 'table_dump_load_bvt' and table_name = 'restored_anon';
insert into restored_anon values (2,5);
insert into restored_anon values (-1,4);
-- LIKE and TRUNCATE preserve generated CHECKs while retaining their SHOW
-- CREATE spelling. The unchanged released archive can populate those tables.
create table cloned_anon like restored_anon;
truncate table restored_anon;
load table restored_anon from 'stage://table_dump_legacy_random_stage/anonymous';
load table cloned_anon from 'stage://table_dump_legacy_random_stage/anonymous';
select id,n from restored_anon;
select id,n from cloned_anon;
insert into cloned_anon values (-1,4);
truncate table cloned_anon;
alter table cloned_anon rename to renamed_anon;
load table renamed_anon from 'stage://table_dump_legacy_random_stage/anonymous';
select id,n from renamed_anon;
load table historical_anon from 'stage://table_dump_legacy_random_stage/anonymous';
truncate table historical_anon;
load table historical_anon from 'stage://table_dump_legacy_random_stage/anonymous';
select id,n from historical_anon;
create table legacy_name_owner (v int, constraint restored_collision_chk_1 check (v > 0));
load table restored_collision from 'stage://table_dump_legacy_random_stage/anonymous';
select id,n from restored_collision;
insert into restored_collision values (-1,4);
truncate table restored_collision;
load table restored_collision from 'stage://table_dump_legacy_random_stage/anonymous';
select id,n from restored_collision;
-- A current re-dump of an upgraded table keeps the released name in the
-- bound expressions. It does not require the historical POWER expression era.
load table restored_bound_anon from 'stage://table_dump_legacy_random_stage/bound_anonymous';
select id,n from restored_bound_anon;
insert into restored_bound_anon values (-1,4);
truncate table restored_bound_anon;
load table restored_bound_anon from 'stage://table_dump_legacy_random_stage/bound_anonymous';
select id,n from restored_bound_anon;
set sql_mode = @dump_sql_mode;
drop stage table_dump_legacy_random_stage;

-- A released SQL-only archive can contain a narrower CHECK comparison.
create stage table_dump_narrow_random_stage url = 'file://$resources/table_dump_random_bytes_v428/';
load table restored_narrow from 'stage://table_dump_narrow_random_stage/';
select id, n, bytes from restored_narrow order by id;
insert into restored_narrow values (2, 1, 32);
insert into restored_narrow values (3, 1, 256);
select id, n, bytes from restored_narrow order by id;
drop stage table_dump_narrow_random_stage;

-- Empty-target archive replay preserves legacy implicit DEFAULT and ON UPDATE bindings.
set @dump_explicit_timestamp_defaults = @@explicit_defaults_for_timestamp;
set explicit_defaults_for_timestamp = off;
create table timestamp_src (id int primary key, v timestamp(3), payload int);
set explicit_defaults_for_timestamp = on;
dump table timestamp_src to 'stage://table_dump_load_stage/timestamp_precision' metadata only;
load table timestamp_dst from 'stage://table_dump_load_stage/timestamp_precision';
set timestamp = 1704888000.123456;
insert into timestamp_dst (id, payload) values (1, 10);
select id, payload, unix_timestamp(v) = 1704888000.123 as exact_time from timestamp_dst;
set timestamp = 1704888001.456789;
update timestamp_dst set payload = 20 where id = 1;
select id, payload, unix_timestamp(v) = 1704888001.457 as exact_time from timestamp_dst;
set timestamp = 0;
set explicit_defaults_for_timestamp = @dump_explicit_timestamp_defaults;

-- Producer-qualified v1 replay recovers the archived default.
create table current_clock_src (id int primary key, v timestamp null default current_timestamp() on update current_timestamp(), payload int);
dump table current_clock_src to 'stage://table_dump_load_stage/current_clock' metadata only;
load table current_clock_dst from 'stage://table_dump_load_stage/current_clock';
set timestamp = 1704888000.123456;
insert into current_clock_dst (id, payload) values (1, 10);
select id, unix_timestamp(v) = 1704888000 as exact_time from current_clock_dst;
set timestamp = 1704888001.456789;
update current_clock_dst set payload = 20 where id = 1;
select id, unix_timestamp(v) = 1704888001 as exact_time from current_clock_dst;
set timestamp = 0;

drop stage if exists table_dump_release_clock_stage;
create stage table_dump_release_clock_stage url = 'file://$resources/table_dump_timestamp_v429/';
set timestamp = 1704888000.123456;
load table ordinary_ts_nullable from 'stage://table_dump_release_clock_stage/ts_nullable';
load table ordinary_ts_nested from 'stage://table_dump_release_clock_stage/ts_nested';
load table ordinary_ts_combined from 'stage://table_dump_release_clock_stage/ts_combined';
select count(*) as restored_tables from information_schema.tables where table_schema = database() and table_name in ('ordinary_ts_nullable', 'ordinary_ts_nested', 'ordinary_ts_combined');
load table restored_ts_nullable from 'stage://table_dump_release_clock_stage/ts_nullable' with release 'v4.2.9' checksum '45d56ee0875c5ef5bfde119df8849a7a42e09f7f3b84336b85314c4a32537786';
insert into restored_ts_nullable(id) values (2);
select id, microsecond(v) = if(id = 1, 176436, 123456) as exact_time from restored_ts_nullable order by id;
load table restored_ts_nested from 'stage://table_dump_release_clock_stage/ts_nested' with release 'v4.2.9' checksum '1b9073c8541e9380f3612b29a75c5ce3753791f4da93b6f95b140ab964dc5b54';
insert into restored_ts_nested(id) values (2);
select id, microsecond(v) = if(id = 1, 705527, 123456) as exact_time from restored_ts_nested order by id;
load table restored_ts_explicit from 'stage://table_dump_release_clock_stage/ts_explicit' with release 'v4.2.9' checksum 'be38d37fe4698bacd7dff601fb6e5e8e8a3a04803f94557ff7c57c5b4ca23692';
insert into restored_ts_explicit(id) values (2);
select id, microsecond(v) = if(id = 1, 233000, 123000) as exact_time from restored_ts_explicit order by id;
load table ordinary_ts_explicit from 'stage://table_dump_release_clock_stage/ts_explicit';
insert into ordinary_ts_explicit(id) values (2);
select id, microsecond(v) = if(id = 1, 233000, 123000) as exact_time from ordinary_ts_explicit order by id;
set @dump_clock_zone = @@time_zone;
set time_zone = '+00:00';
load table restored_ts_combined from 'stage://table_dump_release_clock_stage/ts_combined' with release 'v4.2.9' checksum 'a14baef5ea510b682239ae87aa335f11ef06330681c9ddb43f879a1d939b195d';
insert into restored_ts_combined(id) values (2);
select id, mixed, epoch_value is null as pre_epoch_null, clock_value, seconds_value from restored_ts_combined order by id;
set time_zone = @dump_clock_zone;
set timestamp = 0;
drop stage table_dump_release_clock_stage;

drop database table_dump_load_bvt;
remove files from stage if exists 'stage://table_dump_load_stage/full/*';
remove files from stage if exists 'stage://table_dump_load_stage/full/objects/*';
remove files from stage if exists 'stage://table_dump_load_stage/metadata/*';
remove files from stage if exists 'stage://table_dump_load_stage/auto/*';
remove files from stage if exists 'stage://table_dump_load_stage/auto/objects/*';
remove files from stage if exists 'stage://table_dump_load_stage/indexed/*';
remove files from stage if exists 'stage://table_dump_load_stage/schema/*';
remove files from stage if exists 'stage://table_dump_load_stage/altered/*';
remove files from stage if exists 'stage://table_dump_load_stage/named/*';
remove files from stage if exists 'stage://table_dump_load_stage/check_alias/*';
remove files from stage if exists 'stage://table_dump_load_stage/check_namespace/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding_reverse/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding_position/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding_nn/*';
remove files from stage if exists 'stage://table_dump_load_stage/binding_nn/objects/*';
remove files from stage if exists 'stage://table_dump_load_stage/timestamp_precision/*';
remove files from stage if exists 'stage://table_dump_load_stage/current_clock/*';
drop stage table_dump_load_stage;
