-- @suite
-- @case
-- @desc: #33035 restricted Instant ADD preserves historical NULLs and respects the account switch
-- @label:bvt

drop database if exists instant_add_null_bvt;
create database instant_add_null_bvt;
use instant_add_null_bvt;
set session transaction_isolation = 'READ-COMMITTED';
set global enable_instant_add_column = 0;
create table source_t (id int primary key);
insert into source_t values (1), (2);
alter table source_t add column v int default null, algorithm=instant;

set global enable_instant_add_column = 1;
alter table source_t add column v int default null, algorithm=instant;
select count(*) as total, count(v) as non_null from source_t;
select id from source_t where v is null order by id;
insert into source_t values (3, 20);
create table child_t clone source_t;
alter table child_t add column child_only int, algorithm=instant;
insert into child_t values (4, 30, 40);
select count(*) as total, count(v) as non_null, count(child_only) as child_values from child_t;

alter table source_t alter column v set default 99;
insert into source_t (id) values (4);
alter table source_t alter column v drop default;
insert into source_t (id) values (5);
select id, v from source_t where v is not null order by v, id;
select id from source_t where v is null order by id;

set global enable_instant_add_column = 0;
alter table child_t add column stopped int, algorithm=instant;
select id, child_only from child_t where child_only is not null order by id;
alter table child_t add column copied int;
select count(*) as total, count(copied) as copied_values from child_t;
set session transaction_isolation = default;
drop database instant_add_null_bvt;
