-- SQL procedure index DDL must preserve OP_TYPE as a string across execution.
-- Dedicated fixture: two vectors, no approximate search or async build waits.
drop database if exists procedure_hnsw_ddl;
create database procedure_hnsw_ddl;
use procedure_hnsw_ddl;
set @saved_hnsw = @@experimental_hnsw_index;
set @saved_ivf = @@experimental_ivf_index;
set experimental_hnsw_index = 1;
set experimental_ivf_index = 1;
create table vectors(id bigint primary key, v vecf32(4));
insert into vectors values (1, '[1,0,0,0]'), (2, '[0,1,0,0]');

-- Nearest control: the identical double-quoted HNSW DDL works directly.
create index ix using hnsw on vectors(v) op_type "vector_l2_ops" m=4 ef_construction=16 ef_search=16;
select distinct name, algo, algo_params from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
drop index ix on vectors;

-- Original CALL path, duplicate error, drop/recreate and same-session reuse.
create procedure p_create() 'begin create index ix using hnsw on vectors(v) op_type "vector_l2_ops" m=4 ef_construction=16 ef_search=16; end';
create procedure p_drop() 'begin drop index ix on vectors; end';
set experimental_hnsw_index = 0;
call p_create();
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
set experimental_hnsw_index = 1;
call p_create();
select distinct name, algo, algo_params from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
call p_create();
select count(distinct name) as logical_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
call p_drop();
call p_create();
call p_drop();
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';

-- All other supported operators, single quotes and minimum options.
create procedure p_l2sq() 'begin create index ix using hnsw on vectors(v) op_type ''vector_l2sq_ops'' m=2 ef_construction=1 ef_search=1; end';
call p_l2sq();
select distinct name, algo, algo_params from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
call p_drop();
create procedure p_ip() 'begin create index ix using hnsw on vectors(v) op_type ''vector_ip_ops''; end';
call p_ip();
select distinct name, algo, algo_params from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
call p_drop();
create procedure p_cosine() 'begin create index ix using hnsw on vectors(v) op_type "vector_cosine_ops"; end';
call p_cosine();
select distinct name, algo, algo_params from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
call p_drop();
create procedure p_defaults() 'begin create index ix using hnsw on vectors(v); end';
call p_defaults();
select distinct name, algo, algo_params from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
call p_drop();

-- Runtime operator lookup is case-sensitive on both direct and CALL paths.
create index ix using hnsw on vectors(v) op_type 'VECTOR_L2SQ_OPS' m=2 ef_construction=1 ef_search=1;
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
create procedure p_upper() 'begin create index ix using hnsw on vectors(v) op_type ''VECTOR_L2SQ_OPS'' m=2 ef_construction=1 ef_search=1; end';
call p_upper();
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';

-- The native connectivity lower bound applies equally to direct and CALL DDL.
create index ix using hnsw on vectors(v) op_type 'vector_l2_ops' m=1;
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
create procedure p_connectivity() 'begin create index ix using hnsw on vectors(v) op_type "vector_l2_ops" m=1; end';
call p_connectivity();
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';

-- Invalid operators stay semantic errors, with no partial index metadata.
create procedure p_invalid() 'begin create index ix using hnsw on vectors(v) op_type "invalid_operator"; end';
call p_invalid();
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
create procedure p_quote() 'begin create index ix using hnsw on vectors(v) op_type "bad''operator"; end';
call p_quote();
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';

-- Each numeric option must stay strictly positive; parse failures leave no index.
create procedure p_zero_m() 'begin create index ix using hnsw on vectors(v) op_type "vector_l2_ops" m=0; end';
call p_zero_m();
create procedure p_zero_construction() 'begin create index ix using hnsw on vectors(v) op_type "vector_l2_ops" ef_construction=0; end';
call p_zero_construction();
create procedure p_zero_search() 'begin create index ix using hnsw on vectors(v) op_type "vector_l2_ops" ef_search=0; end';
call p_zero_search();
create procedure p_negative() 'begin create index ix using hnsw on vectors(v) op_type "vector_l2_ops" m=-1; end';
call p_negative();
select count(*) as remaining_indexes from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
select count(*) as session_usable from vectors;
call p_create();
call p_drop();

-- Common IndexOption consumer: IVF-FLAT must also survive procedure formatting.
create procedure p_ivf() 'begin create index ix using ivfflat on vectors(v) lists=1 op_type ''vector_l2_ops''; end';
call p_ivf();
select distinct name, algo, algo_params from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors') and name = 'ix';
call p_drop();

-- #36320: async DDL rejects non-lowercase operators before creating any
-- index metadata, hidden model, or ISCP job on empty and populated tables.
create table empty_vectors(id bigint primary key, v vecf32(4));
set @populated_table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'vectors');
set @empty_table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'empty_vectors');

create index ix using hnsw on vectors(v) op_type 'VECTOR_L2_OPS' async;
create index ix using hnsw on vectors(v) op_type 'Vector_L2_OPS' async;
create index ix using hnsw on vectors(v) op_type 'VECTOR_IP_OPS' async;
create index ix using hnsw on vectors(v) op_type 'Vector_IP_OPS' async;
create index ix using hnsw on vectors(v) op_type 'VECTOR_COSINE_OPS' async;
create index ix using hnsw on vectors(v) op_type 'Vector_Cosine_OPS' async;
select (select count(*) from mo_catalog.mo_indexes where table_id = @populated_table_id and name = 'ix') as remaining_indexes,
       (select count(*) from mo_catalog.mo_indexes where table_id = @populated_table_id and name = 'ix' and algo_table_type = 'hnsw_meta') as remaining_models,
       (select count(*) from mo_catalog.mo_iscp_log where account_id = current_account_id() and table_id = @populated_table_id and job_name = 'index_ix' and drop_at is null) as remaining_tasks;

create index ix using hnsw on empty_vectors(v) op_type 'VECTOR_L2_OPS' async;
create index ix using hnsw on empty_vectors(v) op_type 'Vector_L2_OPS' async;
create index ix using hnsw on empty_vectors(v) op_type 'VECTOR_IP_OPS' async;
create index ix using hnsw on empty_vectors(v) op_type 'Vector_IP_OPS' async;
create index ix using hnsw on empty_vectors(v) op_type 'VECTOR_COSINE_OPS' async;
create index ix using hnsw on empty_vectors(v) op_type 'Vector_Cosine_OPS' async;
select (select count(*) from mo_catalog.mo_indexes where table_id = @empty_table_id and name = 'ix') as remaining_indexes,
       (select count(*) from mo_catalog.mo_indexes where table_id = @empty_table_id and name = 'ix' and algo_table_type = 'hnsw_meta') as remaining_models,
       (select count(*) from mo_catalog.mo_iscp_log where account_id = current_account_id() and table_id = @empty_table_id and job_name = 'index_ix' and drop_at is null) as remaining_tasks;

-- Ordinary CREATE INDEX and ALTER TABLE keep the same canonical-spelling rule.
create index create_mixed using hnsw on empty_vectors(v) op_type 'Vector_L2_OPS';
alter table empty_vectors add index ix_alter using hnsw(v) op_type 'Vector_Cosine_OPS';
select (select count(*) from mo_catalog.mo_indexes where table_id = @empty_table_id and name in ('create_mixed', 'ix_alter')) as remaining_indexes,
       (select count(*) from mo_catalog.mo_iscp_log where account_id = current_account_id() and table_id = @empty_table_id and drop_at is null) as remaining_tasks;

-- Inline KEY HNSW is asynchronous even without an explicit ASYNC option. Reject
-- non-canonical spellings before creating the table, index metadata, or ISCP job.
create table inline_upper(id bigint primary key, v vecf32(4), key ix_inline using hnsw(v) op_type 'VECTOR_L2_OPS');
select (select count(*) from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'inline_upper') as remaining_tables,
       (select count(*) from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on t.rel_id = i.table_id where t.reldatabase = 'procedure_hnsw_ddl' and t.relname = 'inline_upper') as remaining_indexes,
       (select count(*) from mo_catalog.mo_iscp_log j join mo_catalog.mo_tables t on t.rel_id = j.table_id where j.account_id = current_account_id() and t.reldatabase = 'procedure_hnsw_ddl' and t.relname = 'inline_upper' and j.job_name = 'index_ix_inline' and j.drop_at is null) as remaining_tasks;
create table inline_mixed(id bigint primary key, v vecf32(4), key ix_inline using hnsw(v) op_type 'Vector_IP_OPS');
select (select count(*) from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'inline_mixed') as remaining_tables,
       (select count(*) from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on t.rel_id = i.table_id where t.reldatabase = 'procedure_hnsw_ddl' and t.relname = 'inline_mixed') as remaining_indexes,
       (select count(*) from mo_catalog.mo_iscp_log j join mo_catalog.mo_tables t on t.rel_id = j.table_id where j.account_id = current_account_id() and t.reldatabase = 'procedure_hnsw_ddl' and t.relname = 'inline_mixed' and j.job_name = 'index_ix_inline' and j.drop_at is null) as remaining_tasks;

-- Canonical inline KEY creation builds and serves a real populated index.
create table inline_vectors(id bigint primary key, v vecf32(4), key ix_inline using hnsw(v) op_type 'vector_l2_ops');
insert into inline_vectors values (1,'[1,0,0,0]'),(2,'[0,1,0,0]'),(3,'[-1,0,0,0]');
set @inline_table_id = (select rel_id from mo_catalog.mo_tables where reldatabase = 'procedure_hnsw_ddl' and relname = 'inline_vectors');

-- The same index name is immediately reusable with the canonical lowercase value.
create index ix using hnsw on vectors(v) op_type 'vector_l2_ops' async;
create index ix using hnsw on empty_vectors(v) op_type 'vector_l2_ops' async;
set @populated_meta = (select index_table_name from mo_catalog.mo_indexes where table_id = @populated_table_id and name = 'ix' and algo_table_type = 'hnsw_meta');
set @empty_meta = (select index_table_name from mo_catalog.mo_indexes where table_id = @empty_table_id and name = 'ix' and algo_table_type = 'hnsw_meta');
set @inline_meta = (select index_table_name from mo_catalog.mo_indexes where table_id = @inline_table_id and name = 'ix_inline' and algo_table_type = 'hnsw_meta');
set @wait_models_sql = concat('select (select count(*) = 1 from `procedure_hnsw_ddl`.`', @populated_meta, '`) and (select count(*) = 0 from `procedure_hnsw_ddl`.`', @empty_meta, '`) and (select count(*) = 1 from `procedure_hnsw_ddl`.`', @inline_meta, '`) and (select count(distinct table_id) = 3 from mo_catalog.mo_iscp_log j where j.account_id = current_account_id() and j.table_id in (', @populated_table_id, ',', @empty_table_id, ',', @inline_table_id, ') and j.job_name in (''index_ix'',''index_ix_inline'') and j.drop_at is null and j.job_state = 3 and cast(json_unquote(json_extract(j.job_status,''$.ErrorCode'')) as signed) = 0 and cast(json_unquote(json_extract(j.job_status,''$.Stage'')) as signed) = 1 and cast(json_unquote(json_extract(j.job_status,''$.LSN'')) as signed) > 0) as models_ready');
prepare wait_models from @wait_models_sql;
-- @metacmp(false)
-- @wait_expect(1, 120)
execute wait_models;
deallocate prepare wait_models;

-- @ignore:1
-- @regex("op_type 'vector_l2_ops'", true)
show create table vectors;
-- @ignore:1
-- @regex("op_type 'vector_l2_ops'", true)
show create table empty_vectors;
-- @ignore:1
-- @regex("op_type 'vector_l2_ops'", true)
show create table inline_vectors;
select t.relname, i.algo, i.algo_params from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on t.rel_id = i.table_id where i.table_id in (@populated_table_id, @empty_table_id) and i.name = 'ix' and i.algo_table_type = 'hnsw_index' order by t.relname;
select t.relname, i.algo, i.algo_params from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on t.rel_id = i.table_id where i.table_id = @inline_table_id and i.name = 'ix_inline' and i.algo_table_type = 'hnsw_index';
-- @ignore:6
show index status from vectors;
-- @ignore:6
show index status from empty_vectors;
-- @ignore:6
show index status from inline_vectors;
alter table vectors alter reindex ix hnsw force_sync;
alter table empty_vectors alter reindex ix hnsw force_sync;
alter table inline_vectors alter reindex ix_inline hnsw force_sync;
-- @ignore:6
show index status from vectors;
select id from inline_vectors order by l2_distance(v, '[1,0,0,0]'), id limit 3;
-- @separator:table
-- @regex("Vector Index Scan on ix", true)
explain select id, l2_distance(v, '[1,0,0,0]') as d from vectors order by d limit 2;
-- @separator:table
-- @regex("Vector Index Scan on ix_inline", true)
explain select id, l2_distance(v, '[1,0,0,0]') as d from inline_vectors order by d limit 3;

set experimental_hnsw_index = @saved_hnsw;
set experimental_ivf_index = @saved_ivf;
drop database procedure_hnsw_ddl;
select count(*) as remaining_databases from mo_catalog.mo_database where datname = 'procedure_hnsw_ddl';
