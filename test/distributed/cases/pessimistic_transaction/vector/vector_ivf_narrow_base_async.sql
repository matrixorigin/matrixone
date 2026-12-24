-- ivfflat NATIVE narrow base columns (vecbf16 / vecf16 / vecint8 / vecuint8) over the
-- ASYNC (ISCP/CDC) maintenance path. The synchronous CREATE INDEX on a narrow base
-- already works (vector_ivf_quantization.sql); this proves the ONGOING CDC delta path
-- carries a narrow base column too.
--
-- The fix this guards: the ISCP row pipeline (pkg/iscp/util.go) extracts a narrow base
-- column to its native Go slice ([]types.Float16 / []types.BF16 / []int8 / []uint8) and
-- serializes it back into the IvfflatSqlWriter VALUES tuple as CAST('[...]' as vecXXX(n)).
-- Before the fix only vecf32/vecf64 had extract + serialize cases, so any DML on a
-- narrow-base ivfflat index errored ("extractRowFromVector: unsupported type") and the
-- CDC consumer could never apply the delta.
--
-- Each index is built and maintained entirely by the CDC consumer (first iteration runs
-- the InitSQL build, later inserts/updates ride the delta path). Shared barriers assert
-- every independent consumer together; readiness of one cannot hide another.
--
-- Two well-separated clusters [1..5]/[50..54] and cluster-center query points keep every
-- top-k distance distinct (no ties) so the result is deterministic for every narrow type;
-- integer values 1..55 are exact in bf16/f16 and in int8/uint8 range, so the narrow base
-- stores them without ambiguity. Queries are `ORDER BY l2_distance LIMIT k` with no
-- secondary sort key so the ivfflat index pushdown (VECTOR_INDEX_SCAN) actually fires.
drop database if exists ivf_narrow_base_async;
create database ivf_narrow_base_async;
use ivf_narrow_base_async;
SET probe_limit=10;

create table nbf(a int primary key, v vecbf16(4));
insert into nbf values (1,'[1,1,1,1]'),(2,'[3,3,3,3]'),(3,'[5,5,5,5]'),(4,'[50,50,50,50]'),(5,'[52,52,52,52]'),(6,'[54,54,54,54]');
create index xbf using ivfflat on nbf(v) lists=2 op_type 'vector_l2_ops' ASYNC;

create table nhf(a int primary key, v vecf16(4));
insert into nhf values (1,'[1,1,1,1]'),(2,'[3,3,3,3]'),(3,'[5,5,5,5]'),(4,'[50,50,50,50]'),(5,'[52,52,52,52]'),(6,'[54,54,54,54]');
create index xhf using ivfflat on nhf(v) lists=2 op_type 'vector_l2_ops' ASYNC;

create table ni8(a int primary key, v vecint8(4));
insert into ni8 values (1,'[1,1,1,1]'),(2,'[3,3,3,3]'),(3,'[5,5,5,5]'),(4,'[50,50,50,50]'),(5,'[52,52,52,52]'),(6,'[54,54,54,54]');
create index xi8 using ivfflat on ni8(v) lists=2 op_type 'vector_l2_ops' ASYNC;

create table nu8(a int primary key, v vecuint8(4));
insert into nu8 values (1,'[1,1,1,1]'),(2,'[3,3,3,3]'),(3,'[5,5,5,5]'),(4,'[50,50,50,50]'),(5,'[52,52,52,52]'),(6,'[54,54,54,54]');
create index xu8 using ivfflat on nu8(v) lists=2 op_type 'vector_l2_ops' ASYNC;

-- Resolve each index's active-version payload tables once. A nearest-neighbor
-- query can look correct while only one centroid list has landed, so build and
-- insert readiness must require the complete expected row count for every index.
set @nbf_entries = (select index_table_name from mo_catalog.mo_indexes where name = 'xbf' and algo = 'ivfflat' and algo_table_type = 'entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'nbf') limit 1);
set @nbf_metadata = (select index_table_name from mo_catalog.mo_indexes where name = 'xbf' and algo = 'ivfflat' and algo_table_type = 'metadata' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'nbf') limit 1);
set @nhf_entries = (select index_table_name from mo_catalog.mo_indexes where name = 'xhf' and algo = 'ivfflat' and algo_table_type = 'entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'nhf') limit 1);
set @nhf_metadata = (select index_table_name from mo_catalog.mo_indexes where name = 'xhf' and algo = 'ivfflat' and algo_table_type = 'metadata' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'nhf') limit 1);
set @ni8_entries = (select index_table_name from mo_catalog.mo_indexes where name = 'xi8' and algo = 'ivfflat' and algo_table_type = 'entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ni8') limit 1);
set @ni8_metadata = (select index_table_name from mo_catalog.mo_indexes where name = 'xi8' and algo = 'ivfflat' and algo_table_type = 'metadata' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'ni8') limit 1);
set @nu8_entries = (select index_table_name from mo_catalog.mo_indexes where name = 'xu8' and algo = 'ivfflat' and algo_table_type = 'entries' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'nu8') limit 1);
set @nu8_metadata = (select index_table_name from mo_catalog.mo_indexes where name = 'xu8' and algo = 'ivfflat' and algo_table_type = 'metadata' and table_id in (select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'nu8') limit 1);
set @wait_narrow_entries_sql = concat(
    'select ',
    '(select count(*) from `', database(), '`.`', @nbf_entries, '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @nbf_metadata, '` where `__mo_index_key` = ''version'')) = @expected_ivf_entries as nbf_ready, ',
    '(select count(*) from `', database(), '`.`', @nhf_entries, '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @nhf_metadata, '` where `__mo_index_key` = ''version'')) = @expected_ivf_entries as nhf_ready, ',
    '(select count(*) from `', database(), '`.`', @ni8_entries, '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @ni8_metadata, '` where `__mo_index_key` = ''version'')) = @expected_ivf_entries as ni8_ready, ',
    '(select count(*) from `', database(), '`.`', @nu8_entries, '` where `__mo_index_centroid_fk_version` = (select cast(`__mo_index_val` as bigint) from `', database(), '`.`', @nu8_metadata, '` where `__mo_index_key` = ''version'')) = @expected_ivf_entries as nu8_ready'
);
prepare wait_narrow_entries from @wait_narrow_entries_sql;

-- 1) initial async build (CDC reindex InitSQL). Low cluster -> 1,2,3 ; high -> 6,5,4.
set @expected_ivf_entries = 6;
-- @metacmp(false)
-- @wait_expect(2, 30)
execute wait_narrow_entries;
-- InitSQL can finish before the first nonempty snapshot watermark is published.
-- @metacmp(false)
-- @wait_expect(2, 60)
select t.relname from mo_catalog.mo_iscp_log l join mo_catalog.mo_tables t on l.table_id = t.rel_id and l.account_id = t.account_id
where l.account_id = current_account_id() and t.reldatabase = database() and l.drop_at is null
and l.job_state = 3 and cast(json_extract(l.job_status, '$.ErrorCode') as unsigned) = 0
and cast(substring_index(l.watermark, '-', 1) as unsigned) > 0
and (t.relname, l.job_name) in (('nbf', 'index_xbf'), ('nhf', 'index_xhf'), ('ni8', 'index_xi8'), ('nu8', 'index_xu8')) order by t.relname;
select a from nbf order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from nbf order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from nhf order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from nhf order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from ni8 order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from ni8 order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from nu8 order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from nu8 order by l2_distance(v,'[54,54,54,54]') limit 3;

-- 2) incremental rows ride the CDC delta path through the narrow-base extract +
--    serialize. Row 7=[2,2,2,2] joins the low cluster (now 1,7,2) and row 8=[53,53,53,53]
--    the high cluster (now 6,8,5) -- their appearance proves the delta path indexed them.
set @before_dml = (select watermark from change_watermark() w);
insert into nbf values (7,'[2,2,2,2]'),(8,'[53,53,53,53]');
insert into nhf values (7,'[2,2,2,2]'),(8,'[53,53,53,53]');
insert into ni8 values (7,'[2,2,2,2]'),(8,'[53,53,53,53]');
insert into nu8 values (7,'[2,2,2,2]'),(8,'[53,53,53,53]');
set @after_dml = (select watermark from change_watermark() w);
set @nbf_commit = (select commit_ts from table_changes('ivf_narrow_base_async', 'nbf', @before_dml, @after_dml) c where change_type = 'insert' and a = 7);
set @nhf_commit = (select commit_ts from table_changes('ivf_narrow_base_async', 'nhf', @before_dml, @after_dml) c where change_type = 'insert' and a = 7);
set @ni8_commit = (select commit_ts from table_changes('ivf_narrow_base_async', 'ni8', @before_dml, @after_dml) c where change_type = 'insert' and a = 7);
set @nu8_commit = (select commit_ts from table_changes('ivf_narrow_base_async', 'nu8', @before_dml, @after_dml) c where change_type = 'insert' and a = 7);
-- A visible index write can leave its job Running if the completion update matched zero rows.
-- @metacmp(false)
-- @wait_expect(2, 60)
select relname from (
select t.relname, l.watermark, case
when t.relname = 'nbf' and l.job_name = 'index_xbf' then @nbf_commit
when t.relname = 'nhf' and l.job_name = 'index_xhf' then @nhf_commit
when t.relname = 'ni8' and l.job_name = 'index_xi8' then @ni8_commit
when t.relname = 'nu8' and l.job_name = 'index_xu8' then @nu8_commit
end as target_ts
from mo_catalog.mo_iscp_log l join mo_catalog.mo_tables t on l.table_id = t.rel_id and l.account_id = t.account_id
where l.account_id = current_account_id() and t.reldatabase = database() and l.drop_at is null
and l.job_state = 3 and cast(json_extract(l.job_status, '$.ErrorCode') as unsigned) = 0
) jobs where (cast(substring_index(watermark, '-', 1) as unsigned), cast(substring_index(watermark, '-', -1) as unsigned))
>= (cast(substring_index(target_ts, '-', 1) as unsigned), cast(substring_index(target_ts, '-', -1) as unsigned))
order by relname;
set @expected_ivf_entries = 8;
-- @metacmp(false)
-- @wait_expect(2, 30)
execute wait_narrow_entries;
select a from nbf order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from nbf order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from nhf order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from nhf order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from ni8 order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from ni8 order by l2_distance(v,'[54,54,54,54]') limit 3;
select a from nu8 order by l2_distance(v,'[1,1,1,1]') limit 3;
select a from nu8 order by l2_distance(v,'[54,54,54,54]') limit 3;

-- 3) update row 1 across to the other cluster ([1,1,1,1] -> [55,55,55,55]); the delta path
--    must re-extract + re-bucket the narrow vector. Query the LOW cluster center [1,1,1,1]:
--    row 1 has LEFT it, so the top-3 is now 7,2,3 (row 1 absent) -- proving the delta UPDATE
--    moved it.
set @before_dml = (select watermark from change_watermark() w);
update nbf set v = '[55,55,55,55]' where a = 1;
update nhf set v = '[55,55,55,55]' where a = 1;
update ni8 set v = '[55,55,55,55]' where a = 1;
update nu8 set v = '[55,55,55,55]' where a = 1;
set @after_dml = (select watermark from change_watermark() w);
set @nbf_commit = (select commit_ts from table_changes('ivf_narrow_base_async', 'nbf', @before_dml, @after_dml) c where change_type = 'insert' and a = 1);
set @nhf_commit = (select commit_ts from table_changes('ivf_narrow_base_async', 'nhf', @before_dml, @after_dml) c where change_type = 'insert' and a = 1);
set @ni8_commit = (select commit_ts from table_changes('ivf_narrow_base_async', 'ni8', @before_dml, @after_dml) c where change_type = 'insert' and a = 1);
set @nu8_commit = (select commit_ts from table_changes('ivf_narrow_base_async', 'nu8', @before_dml, @after_dml) c where change_type = 'insert' and a = 1);
-- @metacmp(false)
-- @wait_expect(2, 60)
select relname from (
select t.relname, l.watermark, case
when t.relname = 'nbf' and l.job_name = 'index_xbf' then @nbf_commit
when t.relname = 'nhf' and l.job_name = 'index_xhf' then @nhf_commit
when t.relname = 'ni8' and l.job_name = 'index_xi8' then @ni8_commit
when t.relname = 'nu8' and l.job_name = 'index_xu8' then @nu8_commit
end as target_ts
from mo_catalog.mo_iscp_log l join mo_catalog.mo_tables t on l.table_id = t.rel_id and l.account_id = t.account_id
where l.account_id = current_account_id() and t.reldatabase = database() and l.drop_at is null
and l.job_state = 3 and cast(json_extract(l.job_status, '$.ErrorCode') as unsigned) = 0
) jobs where (cast(substring_index(watermark, '-', 1) as unsigned), cast(substring_index(watermark, '-', -1) as unsigned))
>= (cast(substring_index(target_ts, '-', 1) as unsigned), cast(substring_index(target_ts, '-', -1) as unsigned))
order by relname;
-- One retry observes all four independent consumers while retaining each
-- type's ordered top-3 oracle.
-- @metacmp(false)
-- @wait_expect(2, 30)
select case_name, a from (select 'bf16' as case_name, a, d from (select a, l2_distance(v,'[1,1,1,1]') as d from nbf order by l2_distance(v,'[1,1,1,1]') limit 3) q union all select 'f16', a, d from (select a, l2_distance(v,'[1,1,1,1]') as d from nhf order by l2_distance(v,'[1,1,1,1]') limit 3) q union all select 'int8', a, d from (select a, l2_distance(v,'[1,1,1,1]') as d from ni8 order by l2_distance(v,'[1,1,1,1]') limit 3) q union all select 'uint8', a, d from (select a, l2_distance(v,'[1,1,1,1]') as d from nu8 order by l2_distance(v,'[1,1,1,1]') limit 3) q) readiness order by case_name, d;

deallocate prepare wait_narrow_entries;
drop table nbf;
drop table nhf;
drop table ni8;
drop table nu8;
drop database ivf_narrow_base_async;
