-- =====================================================================
-- vector_ivfpq_async_rename.sql — an ASYNC IVF-PQ index whose first build has
-- not run yet keeps that build across a COPY ALTER and across renames of the
-- table and its columns (#33280 / #33278).
--
-- GPU REQUIRED. The fault point fj/cdc/executor 'processInitSQLNewTxn' fails
-- every InitSQL attempt while it is set, so each DDL below runs while the
-- build is pending. After the fault is removed:
--   * the ISCP job reaches stage 1;
--   * the hidden index table has a tag=0 base (the build ran);
--   * the row inserted after the DDL (exact CDC tail) is the top-1 of an
--     index-selected probe (EXPLAIN shows the Vector Index Scan, mode=post),
--     equal to mode=force; probes of base rows assert a near neighbour,
--     because IVF-PQ codes (m=2, bits_per_code=8) are lossy.
--
-- Data: id=i -> [i]*8.
-- =====================================================================

SET experimental_ivfpq_index = 1;
-- the cached index model is refreshed within 1s, so probes after a CDC write see it
select mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '1s') not like '%failed=[%' as all_cn_updated;

drop database if exists ivfpq_async_rename;
create database ivfpq_async_rename;
use ivfpq_async_rename;

-- t1: COPY ALTER (ADD COLUMN) while the build is pending (#33280)

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table t1 (id bigint primary key, v vecf32(8));
insert into t1 select result, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)) from generate_series(1,200) g;
create index ix1 using ivfpq on t1 (v) op_type 'vector_l2_ops' lists=2 m=2 bits_per_code=8 ASYNC;
alter table t1 add column x int default 0;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't1';
select disable_fault_injection();
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't1';
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't1' and reldatabase = 'ivfpq_async_rename') and name = 'ix1' and algo_table_type = 'ivfpq_index');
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
select abs(id - 77) <= 5 as near from t1 order by l2_distance(v, '[77,77,77,77,77,77,77,77]') limit 1;

-- t2: RENAME TABLE and RENAME COLUMN while the build is pending (#33278)

select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table t2 (id bigint primary key, v vecf32(8));
insert into t2 select result, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)) from generate_series(1,200) g;
create index ix2 using ivfpq on t2 (v) op_type 'vector_l2_ops' lists=2 m=2 bits_per_code=8 ASYNC;
rename table t2 to t2_new;
alter table t2_new rename column v to v2;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't2_new';
select disable_fault_injection();
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't2_new';
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't2_new' and reldatabase = 'ivfpq_async_rename') and name = 'ix2' and algo_table_type = 'ivfpq_index');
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
select abs(id - 77) <= 5 as near from t2_new order by l2_distance(v2, '[77,77,77,77,77,77,77,77]') limit 1;

-- t3: a clone renamed before its restore initializer runs, with a control clone (#33278)

create table t3 (id bigint primary key, v vecf32(8));
insert into t3 select result, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)) from generate_series(1,200) g;
create index ix3 using ivfpq on t3 (v) op_type 'vector_l2_ops' lists=2 m=2 bits_per_code=8 ASYNC;
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't3';
select enable_fault_injection();
select add_fault_point('fj/cdc/executor', ':::', 'echo', 0, 'processInitSQLNewTxn');
create table t3_ctl clone t3;
create table t3_ren clone t3;
alter table t3_ren rename to t3_new;
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) in ('t3_ctl', 't3_new') order by job;
select disable_fault_injection();
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) in ('t3_ctl', 't3_new') order by job;
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't3_new' and reldatabase = 'ivfpq_async_rename') and name = 'ix3' and algo_table_type = 'ivfpq_index');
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
select abs(id - 77) <= 5 as near from t3_new order by l2_distance(v, '[77,77,77,77,77,77,77,77]') limit 1;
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
create index ix4 using ivfpq on t4 (v) op_type 'vector_l2_ops' lists=2 m=2 bits_per_code=8 INCLUDE (c) ASYNC;
alter table t4 rename column id to pk2;
alter table t4 rename column v to v2;
alter table t4 rename column c to c2;
alter table t4 rename to t4_new;
select json_extract(from_base64(json_unquote(json_extract(job_spec, '$.InitSQL'))), '$.vars') as vars from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't4_new';
select disable_fault_injection();
-- @wait_expect(2, 120)
select concat_ws(' ', json_unquote(json_extract(job_spec, '$.TableName')), json_extract(job_status, '$.Stage')) as job from mo_catalog.mo_iscp_log where drop_at is null and json_unquote(json_extract(job_spec, '$.DBName')) = 'ivfpq_async_rename' and json_unquote(json_extract(job_spec, '$.TableName')) = 't4_new';
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't4_new' and reldatabase = 'ivfpq_async_rename') and name = 'ix4' and algo_table_type = 'ivfpq_index');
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
select abs(pk2 - 77) <= 5 as near from t4_new order by l2_distance(v2, '[77,77,77,77,77,77,77,77]') limit 1;
-- the INCLUDE filter on the renamed column: c2 = pk2 % 2, probe 76.4 returns a near row of that parity
select pk2 % 2 = 0 and abs(pk2 - 76) <= 6 as near from t4_new where c2 = 0 order by l2_distance(v2, '[76.4,76.4,76.4,76.4,76.4,76.4,76.4,76.4]') limit 1;
select pk2 % 2 = 1 and abs(pk2 - 76) <= 6 as near from t4_new where c2 = 1 order by l2_distance(v2, '[76.4,76.4,76.4,76.4,76.4,76.4,76.4,76.4]') limit 1;

set @freshness_restore = mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '0');
drop database ivfpq_async_rename;
