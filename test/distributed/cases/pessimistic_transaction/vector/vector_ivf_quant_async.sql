-- ivfflat QUANTIZATION over the ASYNC (ISCP/CDC) maintenance path, for all four
-- narrow entry types:
--   * int8 / uint8 — the scaled quantizer: the CDC delta path (toIvfflatUpsert)
--                    must re-apply the trained [min,max] q(x)=x*mul+add (int8 ->
--                    [-128,127], uint8 -> [0,255]), not an identity cast;
--   * bf16 / float16 — lossless narrowing cast on the entry projection.
-- Every async index is built and maintained entirely by the CDC consumer (the
-- first iteration runs ALTER ... REINDEX ... FORCE_SYNC, later inserts/updates
-- ride the delta path). Shared barriers assert every independent consumer
-- together; readiness of one cannot hide another.
--
-- The queries are `ORDER BY l2_distance(v, q) LIMIT k` with NO secondary sort key,
-- so the ivfflat index pushdown fires (the VECTOR_INDEX_SCAN), actually
-- exercising the quantized re-rank. Two well-separated clusters [1..5]/[50..54]
-- and cluster-center query points keep every top-k distance distinct (no ties),
-- so the result is deterministic without a tiebreaker.
drop database if exists ivf_quant_async;
create database ivf_quant_async;
use ivf_quant_async;
SET probe_limit=10;

create table qi8(a int primary key, v vecf32(4));
insert into qi8 values (1,'[1,1,1,1]'),(2,'[3,3,3,3]'),(3,'[5,5,5,5]'),(4,'[50,50,50,50]'),(5,'[52,52,52,52]'),(6,'[54,54,54,54]');
create index xi8 using ivfflat on qi8(v) lists=2 op_type 'vector_l2_ops' quantization 'int8' ASYNC;

create table qu8(a int primary key, v vecf32(4));
insert into qu8 values (1,'[1,1,1,1]'),(2,'[3,3,3,3]'),(3,'[5,5,5,5]'),(4,'[50,50,50,50]'),(5,'[52,52,52,52]'),(6,'[54,54,54,54]');
create index xu8 using ivfflat on qu8(v) lists=2 op_type 'vector_l2_ops' quantization 'uint8' ASYNC;

create table qbf(a int primary key, v vecf32(4));
insert into qbf values (1,'[1,1,1,1]'),(2,'[3,3,3,3]'),(3,'[5,5,5,5]'),(4,'[50,50,50,50]'),(5,'[52,52,52,52]'),(6,'[54,54,54,54]');
create index xbf using ivfflat on qbf(v) lists=2 op_type 'vector_l2_ops' quantization 'bf16' ASYNC;

create table qf(a int primary key, v vecf32(4));
insert into qf values (1,'[1,1,1,1]'),(2,'[3,3,3,3]'),(3,'[5,5,5,5]'),(4,'[50,50,50,50]'),(5,'[52,52,52,52]'),(6,'[54,54,54,54]');
create index xf using ivfflat on qf(v) lists=2 op_type 'vector_l2_ops' quantization 'float16' ASYNC;

-- Resolve each index's active-version payload tables once. A nearest-neighbor
-- query can look correct while only one centroid list has landed, so build and
-- insert readiness must require the complete expected row count for every index.
set @qi8_entries = (select index_table_name from mo_catalog.mo_indexes where name = 'xi8' and algo = 'ivfflat' and algo_table_type = 'entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'qi8') limit 1);
set @qi8_metadata = (select index_table_name from mo_catalog.mo_indexes where name = 'xi8' and algo = 'ivfflat' and algo_table_type = 'metadata' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'qi8') limit 1);
set @qu8_entries = (select index_table_name from mo_catalog.mo_indexes where name = 'xu8' and algo = 'ivfflat' and algo_table_type = 'entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'qu8') limit 1);
set @qu8_metadata = (select index_table_name from mo_catalog.mo_indexes where name = 'xu8' and algo = 'ivfflat' and algo_table_type = 'metadata' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'qu8') limit 1);
set @qbf_entries = (select index_table_name from mo_catalog.mo_indexes where name = 'xbf' and algo = 'ivfflat' and algo_table_type = 'entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'qbf') limit 1);
set @qbf_metadata = (select index_table_name from mo_catalog.mo_indexes where name = 'xbf' and algo = 'ivfflat' and algo_table_type = 'metadata' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'qbf') limit 1);
set @qf_entries = (select index_table_name from mo_catalog.mo_indexes where name = 'xf' and algo = 'ivfflat' and algo_table_type = 'entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'qf') limit 1);
set @qf_metadata = (select index_table_name from mo_catalog.mo_indexes where name = 'xf' and algo = 'ivfflat' and algo_table_type = 'metadata' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'qf') limit 1);
set @wait_quant_entries_sql = concat(
    'select ',
    '(select count(*) from `', database(), '`.`', @qi8_entries, '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @qi8_metadata, '` where `__mo_index_key` = ''version'')) = @expected_ivf_entries as qi8_ready, ',
    '(select count(*) from `', database(), '`.`', @qu8_entries, '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @qu8_metadata, '` where `__mo_index_key` = ''version'')) = @expected_ivf_entries as qu8_ready, ',
    '(select count(*) from `', database(), '`.`', @qbf_entries, '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @qbf_metadata, '` where `__mo_index_key` = ''version'')) = @expected_ivf_entries as qbf_ready, ',
    '(select count(*) from `', database(), '`.`', @qf_entries, '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @qf_metadata, '` where `__mo_index_key` = ''version'')) = @expected_ivf_entries as qf_ready'
);
prepare wait_quant_entries from @wait_quant_entries_sql;

-- 1) initial async build (CDC reindex InitSQL). Low cluster -> 1,2,3 ; high -> 6,5,4.
set @expected_ivf_entries = 6;
-- @wait_expect(2, 30)
execute wait_quant_entries;
-- InitSQL can finish before the first nonempty snapshot watermark is published.
-- @wait_expect(2, 60)
select t.relname from mo_catalog.mo_iscp_log l join mo_catalog.mo_tables t on l.table_id = t.rel_id and l.account_id = t.account_id
where l.account_id = current_account_id() and t.reldatabase = database() and l.drop_at is null
and l.job_state = 3 and cast(json_extract(l.job_status, '$.ErrorCode') as unsigned) = 0
and cast(substring_index(l.watermark, '-', 1) as unsigned) > 0
and (t.relname, l.job_name) in (('qi8', 'index_xi8'), ('qu8', 'index_xu8'), ('qbf', 'index_xbf'), ('qf', 'index_xf')) order by t.relname;
select a from qi8 order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from qi8 order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from qu8 order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from qu8 order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from qbf order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from qbf order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from qf order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from qf order by l2_distance(v,'[54,54,54,54]') limit 3;

-- 2) incremental rows ride the CDC delta path (toIvfflatUpsert). Row 7=[2,2,2,2]
--    joins the low cluster (now 1,7,2) and row 8=[53,53,53,53] the high cluster
--    (now 6,8,5) -- their appearance proves the delta path indexed them.
set @before_dml = (select watermark from change_watermark() w);
insert into qi8 values (7,'[2,2,2,2]'),(8,'[53,53,53,53]');
insert into qu8 values (7,'[2,2,2,2]'),(8,'[53,53,53,53]');
insert into qbf values (7,'[2,2,2,2]'),(8,'[53,53,53,53]');
insert into qf values (7,'[2,2,2,2]'),(8,'[53,53,53,53]');
set @after_dml = (select watermark from change_watermark() w);
set @qi8_commit = (select commit_ts from table_changes('ivf_quant_async', 'qi8', @before_dml, @after_dml) c where change_type = 'insert' and a = 7);
set @qu8_commit = (select commit_ts from table_changes('ivf_quant_async', 'qu8', @before_dml, @after_dml) c where change_type = 'insert' and a = 7);
set @qbf_commit = (select commit_ts from table_changes('ivf_quant_async', 'qbf', @before_dml, @after_dml) c where change_type = 'insert' and a = 7);
set @qf_commit = (select commit_ts from table_changes('ivf_quant_async', 'qf', @before_dml, @after_dml) c where change_type = 'insert' and a = 7);
-- A visible index write can leave its job Running if the completion update matched zero rows.
-- @wait_expect(2, 60)
select relname from (
select t.relname, l.watermark, case
when t.relname = 'qi8' and l.job_name = 'index_xi8' then @qi8_commit
when t.relname = 'qu8' and l.job_name = 'index_xu8' then @qu8_commit
when t.relname = 'qbf' and l.job_name = 'index_xbf' then @qbf_commit
when t.relname = 'qf' and l.job_name = 'index_xf' then @qf_commit
end as target_ts
from mo_catalog.mo_iscp_log l join mo_catalog.mo_tables t on l.table_id = t.rel_id and l.account_id = t.account_id
where l.account_id = current_account_id() and t.reldatabase = database() and l.drop_at is null
and l.job_state = 3 and cast(json_extract(l.job_status, '$.ErrorCode') as unsigned) = 0
) jobs where (cast(substring_index(watermark, '-', 1) as unsigned), cast(substring_index(watermark, '-', -1) as unsigned))
>= (cast(substring_index(target_ts, '-', 1) as unsigned), cast(substring_index(target_ts, '-', -1) as unsigned))
order by relname;
set @expected_ivf_entries = 8;
-- @wait_expect(2, 30)
execute wait_quant_entries;
select a from qi8 order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from qi8 order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from qu8 order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from qu8 order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from qbf order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from qbf order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from qf order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from qf order by l2_distance(v,'[54,54,54,54]') limit 3;

-- 3) update row 1 across to the other cluster ([1,1,1,1] -> [55,55,55,55]); the
--    delta path must re-quantize + re-bucket it. Query the LOW cluster center
--    [1,1,1,1]: row 1 has LEFT it, so the top-3 is now 7,2,3 (row 1 absent) --
--    proving the delta UPDATE moved it. (Querying the high side instead would tie
--    under quantization: 55 clamps to the same code as 54.)
set @before_dml = (select watermark from change_watermark() w);
update qi8 set v = '[55,55,55,55]' where a = 1;
update qu8 set v = '[55,55,55,55]' where a = 1;
update qbf set v = '[55,55,55,55]' where a = 1;
update qf set v = '[55,55,55,55]' where a = 1;
set @after_dml = (select watermark from change_watermark() w);
set @qi8_commit = (select commit_ts from table_changes('ivf_quant_async', 'qi8', @before_dml, @after_dml) c where change_type = 'insert' and a = 1);
set @qu8_commit = (select commit_ts from table_changes('ivf_quant_async', 'qu8', @before_dml, @after_dml) c where change_type = 'insert' and a = 1);
set @qbf_commit = (select commit_ts from table_changes('ivf_quant_async', 'qbf', @before_dml, @after_dml) c where change_type = 'insert' and a = 1);
set @qf_commit = (select commit_ts from table_changes('ivf_quant_async', 'qf', @before_dml, @after_dml) c where change_type = 'insert' and a = 1);
-- @wait_expect(2, 60)
select relname from (
select t.relname, l.watermark, case
when t.relname = 'qi8' and l.job_name = 'index_xi8' then @qi8_commit
when t.relname = 'qu8' and l.job_name = 'index_xu8' then @qu8_commit
when t.relname = 'qbf' and l.job_name = 'index_xbf' then @qbf_commit
when t.relname = 'qf' and l.job_name = 'index_xf' then @qf_commit
end as target_ts
from mo_catalog.mo_iscp_log l join mo_catalog.mo_tables t on l.table_id = t.rel_id and l.account_id = t.account_id
where l.account_id = current_account_id() and t.reldatabase = database() and l.drop_at is null
and l.job_state = 3 and cast(json_extract(l.job_status, '$.ErrorCode') as unsigned) = 0
) jobs where (cast(substring_index(watermark, '-', 1) as unsigned), cast(substring_index(watermark, '-', -1) as unsigned))
>= (cast(substring_index(target_ts, '-', 1) as unsigned), cast(substring_index(target_ts, '-', -1) as unsigned))
order by relname;
-- One retry observes all four independent consumers while retaining each
-- quantizer's ordered top-3 oracle.
-- @wait_expect(2, 30)
select case_name, a from (select 'int8' as case_name, a, d from (select a, l2_distance(v,'[1,1,1,1]') as d from qi8 order by l2_distance(v,'[1,1,1,1]') limit 3) q union all select 'uint8', a, d from (select a, l2_distance(v,'[1,1,1,1]') as d from qu8 order by l2_distance(v,'[1,1,1,1]') limit 3) q union all select 'bf16', a, d from (select a, l2_distance(v,'[1,1,1,1]') as d from qbf order by l2_distance(v,'[1,1,1,1]') limit 3) q union all select 'float16', a, d from (select a, l2_distance(v,'[1,1,1,1]') as d from qf order by l2_distance(v,'[1,1,1,1]') limit 3) q) readiness order by case_name, d;

deallocate prepare wait_quant_entries;
drop table qi8;
drop table qu8;
drop table qbf;
drop table qf;
drop database ivf_quant_async;
