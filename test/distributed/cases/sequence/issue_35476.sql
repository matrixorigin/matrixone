-- #35476: limited single-table UPDATE evaluates assignments only for admitted rows.
drop database if exists issue_35476_db;
create database issue_35476_db;
use issue_35476_db;

-- Exact three-row witness without indexes. Do not assume which row an unordered
-- LIMIT selects; assert its value and the exact number of updated rows instead.
create table t(v int primary key, n bigint);
insert into t values(1,null),(2,null),(3,null);
create sequence s as bigint start with 1 no cycle;
update t set n=nextval('s') limit 1;
select cast(row_count() as signed) as affected_rows;
select cast(count(*) as signed) as total_rows,cast(count(n) as signed) as updated_rows,cast(min(n) as signed) as min_value,cast(max(n) as signed) as max_value from t;
select last_seq_num,is_called from s;
select cast(nextval('s') as signed) as next_value;

-- One qualifying row is the nearest non-equivalent control, isolated from the
-- unordered witness so no unique-key value or victim identity is shared.
create table control_t(v int primary key, n bigint);
insert into control_t values(1,null),(2,null),(3,null);
create sequence s_control as bigint start with 1 no cycle;
update control_t set n=nextval('s_control') where v=2 limit 1;
select cast(row_count() as signed) as affected_rows;
select * from control_t order by v;
select last_seq_num,is_called from s_control;
select cast(nextval('s_control') as signed) as next_value;

-- Ordered updates also preserve primary, unique and secondary indexes.
create table indexed_t(v int primary key, n bigint, payload int, key idx_payload(payload), unique key uq_n(n));
insert into indexed_t values(1,null,10),(2,null,20),(3,null,30);
create sequence s_indexed as bigint start with 1 no cycle;
update indexed_t set n=nextval('s_indexed') order by v limit 1;
select cast(row_count() as signed) as affected_rows;
select * from indexed_t order by v;
select last_seq_num,is_called from s_indexed;
select cast(nextval('s_indexed') as signed) as next_value;
select index_name,non_unique,seq_in_index,column_name from information_schema.statistics where table_schema='issue_35476_db' and table_name='indexed_t' order by index_name,seq_in_index;

-- No matching row consumes nothing.
create sequence s_no_match as bigint start with 1 no cycle;
update t set n=nextval('s_no_match') where v=-1 limit 1;
select cast(row_count() as signed) as affected_rows;
select cast(nextval('s_no_match') as signed) as next_value;

-- LIMIT 0 consumes nothing.
create sequence s_limit_zero as bigint start with 1 no cycle;
update t set n=nextval('s_limit_zero') limit 0;
select cast(row_count() as signed) as affected_rows;
select cast(nextval('s_limit_zero') as signed) as next_value;

-- ORDER BY applies the selective WHERE before choosing the updated row.
create table ordered_t(v int primary key, n bigint);
insert into ordered_t values(1,null),(2,null),(3,null),(4,null),(5,null);
create sequence s_order as bigint start with 1 no cycle;
update ordered_t set n=nextval('s_order') where v>=2 and v<=4 order by v desc limit 1;
select cast(row_count() as signed) as affected_rows;
select * from ordered_t order by v;
select last_seq_num,is_called from s_order;
select cast(nextval('s_order') as signed) as next_value;

-- LIMIT greater than one evaluates once per admitted row.
create table limit_t(v int primary key, n bigint);
insert into limit_t values(1,null),(2,null),(3,null),(4,null);
create sequence s_limit_two as bigint start with 1 no cycle;
update limit_t set n=nextval('s_limit_two') order by v limit 2;
select cast(row_count() as signed) as affected_rows;
select * from limit_t order by v;
select last_seq_num,is_called from s_limit_two;
select cast(nextval('s_limit_two') as signed) as next_value;

-- Repeated prepared execution keeps the same per-execution scope.
create table prep_t(v int primary key, n bigint);
insert into prep_t values(1,null),(2,null),(3,null);
create sequence s_prep as bigint start with 1 no cycle;
prepare update_prep from 'update prep_t set n=nextval(''s_prep'') where n is null order by v limit 1';
execute update_prep;
select cast(row_count() as signed) as affected_rows;
execute update_prep;
select cast(row_count() as signed) as affected_rows;
deallocate prepare update_prep;
select * from prep_t order by v;
select last_seq_num,is_called from s_prep;
select cast(nextval('s_prep') as signed) as next_value;

-- More than one input batch does not widen the assignment scope.
create table batch_t(v bigint primary key, n bigint);
insert into batch_t select result,null from generate_series(1,9000) g;
create sequence s_batch as bigint start with 1 no cycle;
update batch_t set n=nextval('s_batch') limit 1;
select cast(row_count() as signed) as affected_rows;
select cast(count(*) as signed) as total_rows,cast(count(n) as signed) as updated_rows,cast(min(n) as signed) as min_value,cast(max(n) as signed) as max_value from batch_t;
select last_seq_num,is_called from s_batch;
select cast(nextval('s_batch') as signed) as next_value;

-- A nested volatile call is still evaluated only for the admitted row.
create table nested_t(v int primary key, n bigint);
insert into nested_t values(1,null),(2,null),(3,null);
create sequence s_nested as bigint start with 1 no cycle;
update nested_t set n=nextval('s_nested')+100 limit 1;
select cast(row_count() as signed) as affected_rows;
select cast(count(n) as signed) as updated_rows,cast(min(n) as signed) as min_value,cast(max(n) as signed) as max_value from nested_t;
select last_seq_num,is_called from s_nested;
select cast(nextval('s_nested') as signed) as next_value;

-- Left-to-right multi-assignment semantics share the limited row image.
create table multi_t(v int primary key, a bigint, b bigint, unique key uk_a(a), unique key uk_b(b));
insert into multi_t values(1,null,null),(2,null,null),(3,null,null);
create sequence s_multi_a as bigint start with 1 no cycle;
create sequence s_multi_b as bigint start with 1 no cycle;
update multi_t set a=nextval('s_multi_a'),b=a+nextval('s_multi_b') order by v limit 1;
select cast(row_count() as signed) as affected_rows;
select * from multi_t order by v;
select last_seq_num,is_called from s_multi_a;
select cast(nextval('s_multi_a') as signed) as next_value;
select last_seq_num,is_called from s_multi_b;
select cast(nextval('s_multi_b') as signed) as next_value;

-- Nonvolatile limited assignments use the same row scope, including DEFAULT,
-- casts and scalar subqueries in the post-LIMIT projection.
create table nonvolatile_t(v int primary key, a int default 7, b bigint, c varchar(16));
insert into nonvolatile_t values(1,10,100,'1'),(2,20,200,'2'),(3,30,300,'3');
update nonvolatile_t set a=a+1 order by v limit 1;
select cast(row_count() as signed) as affected_rows;
update nonvolatile_t set a=default where v=2 limit 1;
select cast(row_count() as signed) as affected_rows;
update nonvolatile_t set b=cast('401' as signed) where v=1 limit 1;
select cast(row_count() as signed) as affected_rows;
update nonvolatile_t set b=(select max(v) from ordered_t) where v=3 limit 1;
select cast(row_count() as signed) as affected_rows;
select * from nonvolatile_t order by v;

-- An invalid assignment cast and a non-scalar subquery are real post-LIMIT
-- projection errors. They must leave the stored row intact and the service usable.
update nonvolatile_t set b='not-a-bigint' where v=2 limit 1;
update nonvolatile_t set b=(select v from ordered_t) where v=2 limit 1;
select 1 as alive_after_projection_errors;
select * from nonvolatile_t order by v;

-- Multi-table UPDATE remains on its existing simultaneous-assignment path.
create table multi_src(v int primary key, n bigint);
create table multi_dst(v int primary key, n bigint);
insert into multi_src values(1,101),(2,102),(3,103);
insert into multi_dst values(1,null),(2,null),(3,null);
update multi_dst as d join multi_src as s on d.v=s.v set d.n=s.n where d.v=1;
select cast(row_count() as signed) as affected_rows;
select * from multi_dst order by v;

-- A real sequence exhaustion error remains an error; do not assert rollback of
-- sequence state. The successful row stays durable and the service stays usable.
create table error_t(v int primary key, n bigint);
insert into error_t values(1,null),(2,null);
create sequence s_error as bigint minvalue 0 maxvalue 1 start with 1 no cycle;
update error_t set n=nextval('s_error') where v=1 limit 1;
select cast(row_count() as signed) as affected_rows;
update error_t set n=nextval('s_error') where v=2 limit 1;
select 1 as alive_after_error;
select * from error_t order by v;

drop database issue_35476_db;
