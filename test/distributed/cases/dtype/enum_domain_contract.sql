-- Exercise newly authored ENUM definitions and stored values end to end.
drop database if exists enum_domain_contract;
create database enum_domain_contract;
use enum_domain_contract;
set @enum_saved_mode = @@session.sql_mode;
set sql_mode = '';

-- Numeric defaults are ordinals; a quoted non-member remains invalid.
create table defaults (a enum('T','E') default 1, b enum('T','E') default 2);
insert into defaults values (default, default);
select a, a+0, b, b+0 from defaults;
-- @regex("Invalid default value", true)
create table bad_default (e enum('T','E') default '1');

-- The label, ordinal, error member, empty member, and NULL have separate roles.
create table comparisons (id int primary key, e enum('Red','green','') collate utf8mb4_general_ci);
create table enum_metadata (b enum('x') collate utf8mb4_bin, c enum('x') collate utf8mb4_general_ci, u enum('x') collate utf8mb4_unicode_ci, n int);
select column_name,character_set_name,collation_name from information_schema.columns where table_schema='enum_domain_contract' and table_name='enum_metadata' order by ordinal_position;
insert into comparisons values (1,'red'),(2,'GREEN'),(3,''),(4,'bad'),(5,null);
select id,e,e+0,e='RED',e in ('GREEN',1),e in (1,null),e not in (1,null) from comparisons order by id;
select id,e in ('GREEN',1) from (select id,e from comparisons) d order by id;
select id,e+0,e in ('missing',1) from (select id,e from comparisons group by id,e) d order by id;
select (select e from comparisons where id=1)='RED';
select 'RED' in (select e from comparisons);
select count(*) from comparisons where e collate utf8mb4_general_ci='RED';
select count(*) from (select e collate utf8mb4_general_ci as e from comparisons) d where e='RED';
select count(*) from (select e collate utf8mb4_general_ci as e from comparisons union all select null) d where e='RED';
with d as (select e collate utf8mb4_general_ci as e, rand() as r from comparisons where id=1) select count(*) from d where e='RED';
select d.id from (select id,e from comparisons) d where exists (select 1 where d.e='RED') order by d.id;
prepare enum_mixed from 'select id from comparisons where e in (?,?) order by id';
set @enum_arg1=1,@enum_arg2='GREEN';
execute enum_mixed using @enum_arg1,@enum_arg2;
set @enum_arg1='RED',@enum_arg2=2;
execute enum_mixed using @enum_arg1,@enum_arg2;
deallocate prepare enum_mixed;

-- Tuple extraction is a physical ordinal. A same-domain assignment cannot
-- collapse either a non-strict duplicate or the error member.
create table source_values (id int primary key, e enum('a','A') collate utf8mb4_general_ci);
insert into source_values values (1,1),(2,2);
create table target_values like source_values;
insert into target_values select id, serial_extract(serial(e),0 as enum('a','A')) from source_values;
insert into target_values values (3,serial_extract(x'503d14',0 as enum('a','A')));
select id,e,e+0 from target_values order by id;
-- @regex("ENUM ordinal 3 outside", true)
insert into target_values values (4,serial_extract(x'503d1503',0 as enum('a','A')));
select count(*) from target_values;

-- Group identity uses collation while retaining ordinal zero and an empty
-- member as distinct values. Binary collation keeps case-distinct members.
create table grouped_values (id int primary key, e enum('a','A','') collate utf8mb4_general_ci, b enum('a','A','') collate utf8mb4_bin);
insert into grouped_values values (1,1,1),(2,2,2),(3,3,3),(4,'bad','bad'),(5,null,null);
select min(id),max(id),count(*) from grouped_values group by e order by min(id);
select min(id),max(id),count(*) from grouped_values group by b order by min(id);
select count(distinct e),count(distinct b),count(*) from grouped_values;
select count(*) from (select distinct e from grouped_values) d;
select count(*) from (select distinct b from grouped_values) d;
select lo,hi,n from (select min(id) lo,max(id) hi,count(*) n from grouped_values group by e with rollup) d order by n,lo,hi;

-- Preserve the two empty displays and NULL through a DISTINCT query boundary.
create table empty_values (id int primary key, e enum(''));
insert into empty_values values (1,1),(2,'bad'),(3,null);
select e+0 from (select distinct e from empty_values) d order by e+0;
select e+0 from (select distinct e from empty_values order by e desc limit 2) d order by e+0;
create table empty_copy (id int primary key, e enum(''));
insert into empty_copy select 20+(e+0),e from (select distinct e from empty_values where id in (1,2)) d;
select id,e+0 from empty_copy order by id;
-- @regex("Duplicate entry", true)
insert into empty_copy select 30,e from (select distinct e from empty_values where id in (1,2)) d;
select count(*) from empty_copy;

-- Same-domain UNION ALL writes retain the error ordinal, including pagination;
-- mixing an ENUM with a string exposes labels rather than physical ordinals.
create table union_copy (id int primary key,e enum(''));
insert into union_copy select id,e from (select id,e from empty_values where id=1 union all select id,e from empty_values where id in (2,3)) d;
select id,e+0 from union_copy order by id;
delete from union_copy;
insert into union_copy select id,e from (select id,e from empty_values where id=1 union all select id,e from empty_values where id in (2,3) order by id limit 2 offset 1) d;
select id,e+0 from union_copy order by id;
select concat('[',e,']') from (select distinct e from empty_values union all select 'ordinary') d order by 1;

-- Repeated labels retain stored ordinals across ordering and row limits.
create table duplicate_values (id int primary key, e enum('a','a','b'));
insert into duplicate_values values (1,1),(2,2),(3,3),(4,null);
select e+0 from (select e from duplicate_values order by id limit 3) d order by e+0;
select e,count(*) from duplicate_values group by e order by e;
select group_concat(e order by e) from (select e from duplicate_values) d;

-- A generated ENUM with a different member order converts by label, and a
-- CHECK uses the same label semantics as an ordinary query.
create table generated_values (id int primary key,n enum('x','y'),g enum('y','x') generated always as (n) stored);
insert into generated_values (id,n) values (1,'x'),(2,'y');
select id,n,n+0,g,g+0 from generated_values order by id;
create table checked_values (id int primary key,e enum('a','b'),constraint ck check (e='a'));
insert into checked_values values (1,'a');
-- @regex("constraint violation", true)
insert into checked_values values (2,'b');
select id,e,e+0 from checked_values order by id;

-- Backfill and later writes use the same physical ENUM primary key.
create table indexed (e enum('a,b','','blue') primary key, v int, s varchar(20));
insert into indexed values ('a,b',10,'first'),('',20,'empty');
create index idx_v on indexed(v);
update indexed set v=11,s='changed' where e='a,b';
insert into indexed values ('blue',30,'new');
select e,e+0,v,s from indexed order by e+0;
delete from indexed where e='';
select e,e+0,v,s from indexed order by e+0;

-- Backfilled ENUM unique indexes use the same ordinal as subsequent writes.
create table unique_enum (id int primary key,e enum('a','A','z') collate utf8mb4_bin);
insert into unique_enum values (1,1),(2,2);
create unique index uk_enum on unique_enum(e);
select id,e+0 from unique_enum force index (uk_enum) where e='A' order by id;
-- @regex("Duplicate entry", true)
insert into unique_enum values (3,2);
update unique_enum set e=3 where id=2;
insert into unique_enum values (3,2);
select id,e+0 from unique_enum order by id;

-- Case-equivalent labels have different ordinals; a literal predicate must
-- return both even when a unique index exists.
create table unique_enum_ci (id int primary key,e enum('a','A','z') collate utf8mb4_general_ci);
insert into unique_enum_ci values (1,1),(2,2);
create unique index uk_enum_ci on unique_enum_ci(e);
select id,e+0 from unique_enum_ci force index (uk_enum_ci) where e='A' order by id;
-- @regex("Duplicate entry", true)
insert into unique_enum_ci values (3,2);

-- Composite backfill must also distinguish ordinals, including the error
-- member and the declared empty member, but reject a repeated physical key.
create table unique_enum_composite (id int primary key,e enum('','a','A') collate utf8mb4_general_ci,v int);
insert into unique_enum_composite values (1,1,7),(2,2,7),(3,3,7);
insert ignore into unique_enum_composite values (4,'bad',7);
create unique index uk_enum_composite on unique_enum_composite(e,v);
select id,e+0,v from unique_enum_composite order by id;
-- @regex("Duplicate entry", true)
insert into unique_enum_composite values (5,3,7);
insert into unique_enum_composite values (5,3,8);
select id,e+0,v from unique_enum_composite order by id;

-- Precheck must still reject actual duplicate ordinals and leave the table
-- unchanged, while allowing repeated NULL components in a composite index.
create table unique_enum_duplicates (id int primary key,e enum('a','A') collate utf8mb4_general_ci,v int);
insert into unique_enum_duplicates values (1,1,7),(2,1,7),(3,1,null),(4,1,null);
-- @regex("Duplicate entry", true)
create unique index uk_dup on unique_enum_duplicates(e,v);
select count(*) from unique_enum_duplicates;
delete from unique_enum_duplicates where id=2;
create unique index uk_dup on unique_enum_duplicates(e,v);
select id,e+0,v from unique_enum_duplicates order by id;

-- Data Branch key identity is the stored ordinal, including zero and a
-- case-equivalent pair. Replaying an existing zero must work in strict mode.
create table branch_root (e enum('','a','A') collate utf8mb4_general_ci primary key, v int, data enum('','a'));
insert into branch_root values (1,10,1),(2,20,2),(3,40,1);
insert ignore into branch_root values ('bad',30,'bad');
data branch create table branch_src from branch_root;
data branch create table branch_dst from branch_root;
update branch_src set v=31 where e+0=0;
update branch_src set v=41 where e+0=3;
set sql_mode = 'STRICT_TRANS_TABLES';
data branch pick branch_src into branch_dst keys(0) when conflict accept;
data branch pick branch_src into branch_dst keys(3) when conflict accept;
select e+0,v,data+0 from branch_dst order by e+0;
delete from branch_src where e+0=0;
data branch pick branch_src into branch_dst keys(0) when conflict accept;
select e+0,v,data+0 from branch_dst order by e+0;
insert ignore into branch_src values ('bad',32,'bad');
data branch pick branch_src into branch_dst keys(0) when conflict accept;
select e+0,v,data+0 from branch_dst order by e+0;

-- DIFF OUTPUT AS preserves the column collation and can write an existing
-- zero ordinal even when the caller enables strict mode.
set sql_mode = '';
create table diff_root (id int primary key,e enum('a','A','') collate utf8mb4_bin,v int);
insert ignore into diff_root values (1,'bad',1);
data branch create table diff_src from diff_root;
update diff_src set v=2 where id=1;
set sql_mode = 'STRICT_TRANS_TABLES';
data branch diff diff_src against diff_root output as diff_result;
select collation_name from information_schema.columns where table_schema='enum_domain_contract' and table_name='diff_result' and column_name='e';
select id,e+0,v from diff_result order by id;

-- Internal replay uses the executor's parser mode for quotes and backslashes.
set sql_mode = 'NO_BACKSLASH_ESCAPES';
create table diff_mode_root (id int primary key,e enum('a\b','', 'O''Reilly') collate utf8mb4_bin,v int);
insert into diff_mode_root values (2,1,1),(3,3,1);
insert ignore into diff_mode_root values (1,'bad',1);
data branch create table diff_mode_src from diff_mode_root;
update diff_mode_src set v=2;
set sql_mode = 'STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES';
data branch diff diff_mode_src against diff_mode_root output as diff_mode_result;
select table_name,hex(column_type),collation_name from information_schema.columns where table_schema='enum_domain_contract' and table_name in ('diff_mode_root','diff_mode_result') and column_name='e' order by table_name;
select id,hex(cast(e as char)),e+0,v from diff_mode_result order by id;

set sql_mode = @enum_saved_mode;
drop database enum_domain_contract;
