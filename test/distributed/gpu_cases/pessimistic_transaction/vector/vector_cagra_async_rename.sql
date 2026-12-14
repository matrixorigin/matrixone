-- =====================================================================
-- vector_cagra_async_rename.sql — an ASYNC CAGRA index whose first build has
-- not run yet keeps that build across a COPY ALTER and across renames of the
-- table and its columns (#33280 / #33278).
--
-- GPU REQUIRED. The fault point fj/cdc/executor 'processInitSQLNewTxn' fails
-- every InitSQL attempt while it is set, so each DDL below runs while the
-- build is pending. After the fault is removed:
--   * the ISCP job reaches stage 1;
--   * the hidden index table has a tag=0 base (the build ran);
--   * the row inserted after the DDL is the top-1 of an index-selected probe
--     (EXPLAIN shows the Vector Index Scan, mode=post), equal to mode=force;
--   * an exact-match probe returns a base row.
--
-- Data: id=i -> [i]*8, so an exact-match probe has a unique top-1.
-- =====================================================================

SET experimental_cagra_index = 1;
SET cagra_threads_build = 7;
SET cagra_max_index_capacity = 99999;
-- the cached index model is refreshed within 1s, so probes after a CDC write see it
select mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '1s') not like '%failed=[%' as all_cn_updated;

drop database if exists cagra_async_rename;
create database cagra_async_rename;
use cagra_async_rename;

-- t1: COPY ALTER (ADD COLUMN) while the build is pending (#33280)

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table t1 (id bigint primary key, v vecf32(8));
insert into t1 select result, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)) from generate_series(1,200) g;
create index ix1 using cagra on t1 (v) op_type 'vector_l2_ops' intermediate_graph_degree=8 graph_degree=4 ASYNC;
alter table t1 add column x int default 0;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't1';
select disable_fault_injection();
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't1';
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't1' and reldatabase = 'cagra_async_rename') and name = 'ix1' and algo_table_type = 'cagra_index');
set @q = concat('select count(*) > 0 as has_base from `', @stbl, '` where tag = 0');
prepare s from @q;
-- @wait_expect(2, 120)
execute s;
deallocate prepare s;
insert into t1(id, v, x) values (1000, '[1000,1000,1000,1000,1000,1000,1000,1000]', 7);
-- @regex("Vector Index Scan on ix1 ", true)
explain select id from t1 order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
-- @wait_expect(2, 120)
select id from t1 order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
select id from t1 order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=force';
select id from t1 order by l2_distance(v, '[77,77,77,77,77,77,77,77]') limit 1;

-- t2: RENAME TABLE and RENAME COLUMN while the build is pending (#33278)

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table t2 (id bigint primary key, v vecf32(8));
insert into t2 select result, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)) from generate_series(1,200) g;
create index ix2 using cagra on t2 (v) op_type 'vector_l2_ops' intermediate_graph_degree=8 graph_degree=4 ASYNC;
rename table t2 to t2_new;
alter table t2_new rename column v to v2;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't2_new';
select disable_fault_injection();
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't2_new';
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't2_new' and reldatabase = 'cagra_async_rename') and name = 'ix2' and algo_table_type = 'cagra_index');
set @q = concat('select count(*) > 0 as has_base from `', @stbl, '` where tag = 0');
prepare s from @q;
-- @wait_expect(2, 120)
execute s;
deallocate prepare s;
insert into t2_new values (1000, '[1000,1000,1000,1000,1000,1000,1000,1000]');
-- @regex("Vector Index Scan on ix2 ", true)
explain select id from t2_new order by l2_distance(v2, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
-- @wait_expect(2, 120)
select id from t2_new order by l2_distance(v2, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
select id from t2_new order by l2_distance(v2, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=force';
select id from t2_new order by l2_distance(v2, '[77,77,77,77,77,77,77,77]') limit 1;

-- t3: a clone renamed before its restore initializer runs, with a control clone (#33278)

create table t3 (id bigint primary key, v vecf32(8));
insert into t3 select result, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)) from generate_series(1,200) g;
create index ix3 using cagra on t3 (v) op_type 'vector_l2_ops' intermediate_graph_degree=8 graph_degree=4 ASYNC;
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't3';
select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table t3_ctl clone t3;
create table t3_ren clone t3;
alter table t3_ren rename to t3_new;
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) in ('t3_ctl', 't3_new') order by job;
select disable_fault_injection();
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) in ('t3_ctl', 't3_new') order by job;
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't3_new' and reldatabase = 'cagra_async_rename') and name = 'ix3' and algo_table_type = 'cagra_index');
set @q = concat('select count(*) > 0 as has_base from `', @stbl, '` where tag = 0');
prepare s from @q;
-- @wait_expect(2, 120)
execute s;
deallocate prepare s;
insert into t3_ctl values (1000, '[1000,1000,1000,1000,1000,1000,1000,1000]');
insert into t3_new values (1000, '[1000,1000,1000,1000,1000,1000,1000,1000]');
-- @regex("Vector Index Scan on ix3 ", true)
explain select id from t3_new order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
-- @wait_expect(2, 120)
select id from t3_new order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
select id from t3_new order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=force';
select id from t3_new order by l2_distance(v, '[77,77,77,77,77,77,77,77]') limit 1;
-- @regex("Vector Index Scan on ix3 ", true)
explain select id from t3_ctl order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
-- @wait_expect(2, 120)
select id from t3_ctl order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
select id from t3_ctl order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=force';

-- t4: the primary key, the vector column, an INCLUDE column and the table are
-- renamed before the build runs (#33278)

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table t4 (id bigint primary key, v vecf32(8), c int);
insert into t4 select result, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)), result % 2 from generate_series(1,200) g;
create index ix4 using cagra on t4 (v) op_type 'vector_l2_ops' intermediate_graph_degree=8 graph_degree=4 INCLUDE (c) ASYNC;
alter table t4 rename column id to pk2;
alter table t4 rename column v to v2;
alter table t4 rename column c to c2;
alter table t4 rename to t4_new;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't4_new';
select disable_fault_injection();
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'cagra_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't4_new';
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't4_new' and reldatabase = 'cagra_async_rename') and name = 'ix4' and algo_table_type = 'cagra_index');
set @q = concat('select count(*) > 0 as has_base from `', @stbl, '` where tag = 0');
prepare s from @q;
-- @wait_expect(2, 120)
execute s;
deallocate prepare s;
insert into t4_new values (1000, '[1000,1000,1000,1000,1000,1000,1000,1000]', 1);
-- @regex("Vector Index Scan on ix4 ", true)
explain select pk2 from t4_new order by l2_distance(v2, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
-- @wait_expect(2, 120)
select pk2 from t4_new order by l2_distance(v2, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=post';
select pk2 from t4_new order by l2_distance(v2, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 1 by rank with option 'mode=force';
select pk2 from t4_new order by l2_distance(v2, '[77,77,77,77,77,77,77,77]') limit 1;
-- the INCLUDE filter on the renamed column: c2 = pk2 % 2, probe 76.4 -> 76 (c2=0), 77 (c2=1)
select pk2 from t4_new where c2 = 0 order by l2_distance(v2, '[76.4,76.4,76.4,76.4,76.4,76.4,76.4,76.4]') limit 1;
select pk2 from t4_new where c2 = 1 order by l2_distance(v2, '[76.4,76.4,76.4,76.4,76.4,76.4,76.4,76.4]') limit 1;

set @freshness_restore = mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '0');
drop database cagra_async_rename;
