-- MySQL diagnostics for issues 33361 and 33362.
drop database if exists meow_ddl_diagnostics;
create database meow_ddl_diagnostics;
use meow_ddl_diagnostics;

-- CHAR/BINARY declarations above 255 name the offending column and maximum.
create table create_char_over (id int primary key, CoDe char(256));
create table create_binary_over (id int primary key, Digest binary(300));
create table declaration_boundaries (Code char(255), Digest binary(255), Note varchar(255), Payload varbinary(255));
create table alter_target (id int primary key, OldName char(10), Keep varchar(20));
show create table alter_target;
alter table alter_target add column NoteChar char(256);
alter table alter_target add column NoteBinary binary(300);
alter table alter_target modify column OldName char(256);
alter table alter_target modify column OldName binary(300);
alter table alter_target change column OldName NewChar char(256);
alter table alter_target change column OldName NewBinary binary(300);
show create table alter_target;
alter table alter_target add column AddedChar char(255);
alter table alter_target add column AddedBinary binary(255);
alter table alter_target modify column OldName char(255);
alter table alter_target change column OldName RenamedBinary binary(255);

-- CAST and the separate VARCHAR/VARBINARY admission paths are unchanged.
select cast('abc' as char(256));
create table varchar_over_unchanged (VarcharOver varchar(65536));
create table varbinary_over_unchanged (VarbinaryOver varbinary(65536));

-- Missing ordinary and unique key parts use ER_KEY_COLUMN_DOES_NOT_EXIST.
create table index_target (a int primary key, b int, MixedCase varchar(16));
show create table index_target;
create table inline_regular (a int, b int, key (MissingRegular));
create table inline_unique (a int, b int, unique key uk (MissingUnique));
create table inline_regular_later (a int, b int, key (a, MissingLater));
create table inline_unique_later (a int, b int, unique key (a, MiXeDUniqueLater));
select count(*) from information_schema.tables where table_schema = 'meow_ddl_diagnostics' and table_name like 'inline_%';
create index idx_missing on index_target (MissingCreate);
create unique index idx_missing_unique on index_target (MissingCreateUnique);
create index idx_missing_later on index_target (a, MiXeDCreateLater);
alter table index_target add index idx_alter_missing (MissingAlter);
alter table index_target add unique index idx_alter_unique_missing (MissingAlterUnique);
alter table index_target add index idx_alter_later (b, MiXeDAlterLater);
show create table index_target;

-- Existing columns remain valid for every ordinary index entry point.
create table inline_valid (a int, b int, key(a), unique key(b));
create index idx_valid on index_target (a, b);
create unique index idx_valid_unique on index_target (MixedCase);
alter table index_target add index idx_alter_valid (b);

drop database meow_ddl_diagnostics;
select count(*) from information_schema.schemata where schema_name = 'meow_ddl_diagnostics';
