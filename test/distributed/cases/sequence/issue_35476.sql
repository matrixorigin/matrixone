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

-- #36768: two matches for v=1 and one missing target still require only three values.
insert into multi_src values(4,101),(5,105);
create sequence s_join as bigint start with 1 maxvalue 3 no cycle;
update multi_src s left join multi_dst d on s.n=d.v+100 set d.n=nextval('s_join');
select cast(row_count() as signed) as affected_rows;
select n from multi_dst order by n;
select last_seq_num from s_join;

-- UPDATE FROM must evaluate the source-dependent expression only for the winner.
create sequence s_from as bigint start with 1 no cycle;
update multi_dst d set n=s.n+nextval('s_from') from multi_src s where d.v=1 and s.n=d.v+100;
select n from multi_dst where v=1;
select last_seq_num from s_from;

-- The IN probe runs once for the selected row, even with multiple RHS values.
create table mark_values(v bigint);
insert into mark_values values(2),(3);
create sequence s_mark as bigint start with 1 no cycle;
update multi_dst d join multi_src s on s.n=d.v+100 set d.n=if(cast(nextval('s_mark') as signed) in (select v from mark_values),11,10) where d.v=1;
select n from multi_dst where v=1;
select last_seq_num from s_mark;
-- Restrict the same join to a single match before choosing the source row.
update multi_dst d set n=if(cast(nextval('s_mark') as signed) in (select v from mark_values),21,0) from multi_src s where s.n=d.v+100 and s.v=4;
select n from multi_dst where v=1;
select last_seq_num from s_mark;

-- Only v=2 evaluates the correlated subquery in this CASE branch.
update multi_dst d join multi_src s on s.n=d.v+100 set d.n=case when d.v=2 then if(cast(nextval('s_mark') as signed) in (select v from mark_values where v>d.v),31,0) else 32 end where d.v<=2;
select n from multi_dst where v<=2 order by v;
select last_seq_num from s_mark;

-- A scalar build side must not call NEXTVAL when the joined target is absent.
create sequence s_scalar as bigint start with 1 maxvalue 2 no cycle;
update multi_src s left join multi_dst d on s.n=d.v+100 set d.n=(select cast(nextval('s_scalar') as signed) from mark_values where v=2) where s.v=5;
select last_seq_num,is_called from s_scalar;
-- Two selected targets use two values, including the target with two matches.
update multi_dst d join multi_src s on s.n=d.v+100 set d.n=(select cast(nextval('s_scalar') as signed) from mark_values where v=d.v+1) where d.v<=2;
select n from multi_dst where v<=2 order by n;
select last_seq_num,is_called from s_scalar;

-- Both targets keep their own winners. Update two destination and three source rows.
create sequence s_multi_probe as bigint start with 2 maxvalue 3 no cycle;
update multi_dst d join multi_src s on s.n=d.v+100 set d.n=if(cast(nextval('s_multi_probe') as signed) in (select v from mark_values),41,0),s.n=s.n+10 where d.v<=2;
select n from multi_dst where v<=2 order by v;
select n from multi_src where v in (1,2,4) order by n;
select last_seq_num from s_multi_probe;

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

-- A dependent STORED generated column consumes the materialized assignment,
-- not a second NEXTVAL call. The selected row and sequence each advance once.
create table generated_t(v int primary key, n bigint, g bigint generated always as (n+1) stored);
insert into generated_t(v,n) values(1,null),(2,null),(3,null);
create sequence s_generated as bigint start with 1 no cycle;
update generated_t set n=nextval('s_generated') order by v limit 1;
select cast(row_count() as signed) as affected_rows;
select v,n,g from generated_t order by v;
select last_seq_num,is_called from s_generated;
select cast(nextval('s_generated') as signed) as next_value;

-- An independent generated expression still reads the unchanged base image.
create table generated_independent_t(v int primary key, n bigint, g bigint generated always as (v+100) stored);
insert into generated_independent_t(v,n) values(1,null),(2,null),(3,null);
create sequence s_generated_independent as bigint start with 1 no cycle;
update generated_independent_t set n=nextval('s_generated_independent') order by v limit 1;
select v,n,g from generated_independent_t order by v;
select cast(nextval('s_generated_independent') as signed) as next_value;

-- Generated dependency order and generated assignment casts are preserved.
create table generated_chain_t(v int primary key, n bigint, g1 bigint generated always as (n+1) stored, g2 bigint generated always as (g1+1) stored);
insert into generated_chain_t(v,n) values(1,null),(2,null),(3,null);
create sequence s_generated_chain as bigint start with 1 no cycle;
update generated_chain_t set n=nextval('s_generated_chain') order by v limit 1;
select v,n,g1,g2 from generated_chain_t order by v;
select cast(nextval('s_generated_chain') as signed) as next_value;

-- #36772: without LIMIT the entire chain must still reuse one assignment.
update generated_chain_t set n=nextval('s_generated_chain') where v=2;
select n,g1,g2 from generated_chain_t where v=2;
select last_seq_num from s_generated_chain;

create table generated_cast_t(v int primary key, n bigint, g varchar(16) generated always as (cast(n as char)) stored);
insert into generated_cast_t(v,n) values(1,null),(2,null),(3,null);
create sequence s_generated_cast as bigint start with 1 no cycle;
update generated_cast_t set n=nextval('s_generated_cast') order by v limit 1;
select v,n,g from generated_cast_t order by v;
select cast(nextval('s_generated_cast') as signed) as next_value;

-- No admitted row means no assignment or generated-column evaluation.
create sequence s_generated_zero as bigint start with 1 no cycle;
update generated_t set n=nextval('s_generated_zero') where v=-1 limit 1;
select cast(row_count() as signed) as affected_rows;
update generated_t set n=nextval('s_generated_zero') limit 0;
select cast(row_count() as signed) as affected_rows;
select cast(nextval('s_generated_zero') as signed) as next_value;

-- Repeated prepared execution advances distinct rows while OLD/NEW values and
-- primary, unique and secondary indexes consume the same materialized image.
create table generated_prepared_t(v int primary key, n bigint, g bigint generated always as (n+1) stored, unique key uk_generated_g(g), key idx_generated_n(n));
insert into generated_prepared_t(v,n) values(1,null),(2,null),(3,null);
create sequence s_generated_prep as bigint start with 1 no cycle;
prepare generated_prep from 'update generated_prepared_t set n=nextval(''s_generated_prep'') where n is null order by v limit 1';
execute generated_prep;
select cast(row_count() as signed) as affected_rows;
execute generated_prep;
select cast(row_count() as signed) as affected_rows;
deallocate prepare generated_prep;
select v,n,g from generated_prepared_t order by v;
select last_seq_num,is_called from s_generated_prep;
select cast(nextval('s_generated_prep') as signed) as next_value;
select index_name,non_unique,seq_in_index,column_name from information_schema.statistics where table_schema='issue_35476_db' and table_name='generated_prepared_t' order by index_name,seq_in_index;

-- Existing ON UPDATE staging remains in effect beside a dependent generated column.
create table generated_on_update_t(v int primary key, n bigint, ts timestamp default current_timestamp on update current_timestamp, g bigint generated always as (n+1) stored);
insert into generated_on_update_t(v,n,ts) values(1,null,'2000-01-01 00:00:00'),(2,null,'2000-01-01 00:00:00'),(3,null,'2000-01-01 00:00:00');
create sequence s_generated_on_update as bigint start with 1 no cycle;
update generated_on_update_t set n=nextval('s_generated_on_update') order by v limit 1;
select v,n,g,cast(ts>'2000-01-01 00:00:00' as signed) as on_update_advanced from generated_on_update_t order by v;
select cast(nextval('s_generated_on_update') as signed) as next_value;

-- Joined and UPDATE FROM routes keep their existing nonsequential behavior.
create table generated_join_src(v int primary key, n bigint);
create table generated_join_dst(v int primary key, n bigint, g bigint generated always as (n+1) stored);
insert into generated_join_src values(1,101),(2,102),(3,103);
insert into generated_join_dst(v,n) values(1,null),(2,null),(3,null);
update generated_join_dst as d join generated_join_src as s on d.v=s.v set d.n=s.n where d.v=1;
select cast(row_count() as signed) as affected_rows;
select v,n,g from generated_join_dst order by v;

-- Both guarded SET readers share the statement's single CTE value.
create sequence s_join_cte as bigint start with 1 no cycle;
with once_per_stmt as (select cast(nextval('s_join_cte') as signed) x)
update generated_join_dst d join generated_join_src s on d.v=s.v
set d.n=(select x from once_per_stmt),s.n=(select x from once_per_stmt);
select v,n,g from generated_join_dst order by v;
select n from generated_join_src order by v;
select last_seq_num from s_join_cte;

-- A CTE declared inside a correlated scalar query belongs to each invocation.
update generated_join_dst d join generated_join_src s on d.v=s.v
set d.n=(with per_row as (select cast(nextval('s_join_cte') as signed) x)
select max(x) from per_row group by d.v);
select n,g from generated_join_dst order by n;
select last_seq_num from s_join_cte;

-- A nested row operand and the right side read the same statement CTE.
with once_per_stmt as (select cast(nextval('s_join_cte') as signed) x)
update generated_join_dst d join generated_join_src s on d.v=s.v
set d.n=if(((select x from once_per_stmt),1)=(select x,1 from once_per_stmt),17,23),s.n=3;
select n,g from generated_join_dst order by v;
select last_seq_num from s_join_cte;

-- Nested IFNULL reads a value once for v=1, uses its fallback for v=2, and skips the missing target for v=3.
create table ifnull_ref(k int);
insert into ifnull_ref values(1);
create sequence s_ifnull_value as bigint start with 10 no cycle;
create sequence s_ifnull_else as bigint start with 30 no cycle;
update generated_join_src s left join generated_join_dst d on d.v=s.v and s.v<3
set s.n=s.n+1,d.n=if((ifnull((select cast(nextval('s_ifnull_value') as signed) from ifnull_ref where k=s.v),
cast(nextval('s_ifnull_else') as signed)),1)=(select 10,1 from ifnull_ref),41,42);
select v,n,g from generated_join_dst order by v;
select last_seq_num,is_called from s_ifnull_value;
select last_seq_num,is_called from s_ifnull_else;

create table generated_from_src(v int primary key, n bigint);
create table generated_from_dst(v int primary key, n bigint, g bigint generated always as (n+1) stored);
insert into generated_from_src values(1,201),(2,202),(3,203);
insert into generated_from_dst(v,n) values(1,null),(2,null),(3,null);
update generated_from_dst as d set d.n=s.n from generated_from_src as s where d.v=s.v and d.v=1;
select cast(row_count() as signed) as affected_rows;
select v,n,g from generated_from_dst order by v;

-- A dependent generated column cannot hide a real sequence exhaustion error.
create table generated_error_t(v int primary key, n bigint, g bigint generated always as (n+1) stored);
insert into generated_error_t(v,n) values(1,null),(2,null);
create sequence s_generated_error as bigint minvalue 0 maxvalue 1 start with 1 no cycle;
update generated_error_t set n=nextval('s_generated_error') where v=1 limit 1;
select cast(row_count() as signed) as affected_rows;
update generated_error_t set n=nextval('s_generated_error') where v=2 limit 1;
select 1 as alive_after_generated_error;
select * from generated_error_t order by v;

drop database issue_35476_db;
