-- @suite
-- @case
-- @desc: #33035 restricted Instant ADD preserves historical NULLs, supports varlena widening and whitelisted indexes, and respects enable_instant_add_column
-- @label:bvt

drop database if exists instant_add_null_bvt;
create database instant_add_null_bvt;
use instant_add_null_bvt;
set session transaction_isolation = 'READ-COMMITTED';
set global enable_instant_add_column = 0;
create table source_t (id int primary key, s varchar(10));
insert into source_t values (1, 'a'), (2, 'b');
alter table source_t add column v int default null, algorithm=instant;

set global enable_instant_add_column = 1;
alter table source_t add column v int default null, algorithm=instant;
select count(*) as total, count(v) as non_null from source_t;
select id from source_t where v is null order by id;
alter table source_t modify column s varchar(30);
insert into source_t values (3, '0123456789abcdef', 20);
select id, s, v from source_t where id = 3;
create index idx_v on source_t(v);
create table child_t clone source_t;
alter table child_t add column child_only int, algorithm=instant;
insert into child_t values (4, 'child_wide_value', 30, 40);
select count(*) as total, count(v) as non_null, count(child_only) as child_values from child_t;

create table medium_t (id int primary key);
insert into medium_t values (1);
alter table medium_t add column m mediumint default null, algorithm=instant;
alter table medium_t add column u mediumint unsigned default null;
alter table medium_t add column n mediumint, algorithm=instant;
alter table medium_t add column bad mediumint default 1, algorithm=instant;
insert into medium_t (id) values (2);
insert into medium_t values (3, -8388608, 16777215, 1);
select id from medium_t where m is null and u is null and n is null order by id;
select id from medium_t where m = -8388608 and u = 16777215 and n = 1;

drop stage if exists instant_add_null_stage;
create stage instant_add_null_stage url = 'file:///tmp/mo-instant-add-null-bvt-33035/';
remove files from stage if exists 'stage://instant_add_null_stage/like_t/*';
remove files from stage if exists 'stage://instant_add_null_stage/copy_t/*';
create table medium_like like medium_t;
dump table medium_like to 'stage://instant_add_null_stage/like_t' metadata only;
load table like_restored from 'stage://instant_add_null_stage/like_t';
insert into like_restored (id) values (4);
select id from like_restored where m is null and u is null and n is null;
alter table medium_t add column d mediumint default 7, algorithm=copy;
-- @separator:table
select mo_ctl('dn', 'flush', 'instant_add_null_bvt.medium_t');
dump table medium_t to 'stage://instant_add_null_stage/copy_t' metadata only;
load table copy_restored from 'stage://instant_add_null_stage/copy_t';
insert into copy_restored (id) values (5);
select id from copy_restored where m is null and u is null and n is null and d = 7 order by id;
select id from copy_restored where m = -8388608 and u = 16777215 and n = 1 and d = 7;
remove files from stage if exists 'stage://instant_add_null_stage/like_t/*';
remove files from stage if exists 'stage://instant_add_null_stage/copy_t/*';
drop stage instant_add_null_stage;

alter table source_t alter column v set default 99;
insert into source_t (id, s) values (4, 'd');
alter table source_t alter column v drop default;
insert into source_t (id, s) values (5, 'e');
select id, v from source_t where v is not null order by v, id;
select id from source_t where v is null order by id;

set global enable_instant_add_column = 0;
alter table child_t add column stopped int, algorithm=instant;
select id, child_only from child_t where child_only is not null order by id;
alter table child_t add column copied int;
select count(*) as total, count(copied) as copied_values from child_t;
set session transaction_isolation = default;
drop database instant_add_null_bvt;
