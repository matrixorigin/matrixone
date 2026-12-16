-- A filtered CAGRA or IVF-PQ search on a table whose filter column has a secondary index:
-- the row fetch takes no INDEX join, probes the candidate runtime filter and reads at most
-- LIMIT rows (#34580). 2000 of 20000 rows have file_id = 3.
drop database if exists vector_gpu_rowfetch_secondary_index;
create database vector_gpu_rowfetch_secondary_index;
use vector_gpu_rowfetch_secondary_index;
set experimental_cagra_index = 1;
set experimental_ivfpq_index = 1;
create table t_cagra(id bigint primary key, file_id bigint, v vecf32(8), key idx_file(file_id));
create table t_ivfpq(id bigint primary key, file_id bigint, v vecf32(8), key idx_file(file_id));
insert into t_cagra select result, result % 10, cast(concat('[', result / 1000, ',', (result % 97) / 10, ',0,0,0,0,0,0]') as vecf32(8)) from generate_series(1, 20000, 1) g;
insert into t_ivfpq select * from t_cagra;
create index i_cagra using cagra on t_cagra(v) op_type 'vector_l2_ops' intermediate_graph_degree=16 graph_degree=8;
create index i_ivfpq using ivfpq on t_ivfpq(v) op_type 'vector_l2_ops' lists=16 m=8 bits_per_code=8;
select count(*) from t_cagra where file_id = 3;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_cagra\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_cagra[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra where file_id = 3 order by dist limit 10 by rank with option 'mode=post';
select count(*) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra where file_id = 3 order by dist limit 10 by rank with option 'mode=post') x where file_id <> 3;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_cagra\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_cagra[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra force index (idx_file) where file_id = 3 order by dist limit 10 by rank with option 'mode=post';
select count(*) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra force index (idx_file) where file_id = 3 order by dist limit 10 by rank with option 'mode=post') x where file_id <> 3;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_cagra\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_cagra[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra where file_id = 3 order by dist limit 10 by rank with option 'mode=pre';
select count(*), min(file_id), max(file_id) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra where file_id = 3 order by dist limit 10 by rank with option 'mode=pre') x;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_cagra\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_cagra[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra force index (idx_file) where file_id = 3 order by dist limit 10 by rank with option 'mode=pre';
select count(*), min(file_id), max(file_id) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra force index (idx_file) where file_id = 3 order by dist limit 10 by rank with option 'mode=pre') x;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_cagra\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_cagra[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra where file_id = 3 order by dist limit 10 by rank with option 'mode=iterative';
select count(*), min(file_id), max(file_id) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra where file_id = 3 order by dist limit 10 by rank with option 'mode=iterative') x;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_cagra\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_cagra[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra where file_id = 3 order by dist limit 10 by rank with option 'mode=auto';
select count(*), min(file_id), max(file_id) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_cagra where file_id = 3 order by dist limit 10 by rank with option 'mode=auto') x;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_ivfpq\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_ivfpq[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq where file_id = 3 order by dist limit 10 by rank with option 'mode=post';
select count(*) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq where file_id = 3 order by dist limit 10 by rank with option 'mode=post') x where file_id <> 3;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_ivfpq\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_ivfpq[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq force index (idx_file) where file_id = 3 order by dist limit 10 by rank with option 'mode=post';
select count(*) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq force index (idx_file) where file_id = 3 order by dist limit 10 by rank with option 'mode=post') x where file_id <> 3;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_ivfpq\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_ivfpq[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq where file_id = 3 order by dist limit 10 by rank with option 'mode=pre';
select count(*), min(file_id), max(file_id) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq where file_id = 3 order by dist limit 10 by rank with option 'mode=pre') x;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_ivfpq\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_ivfpq[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq force index (idx_file) where file_id = 3 order by dist limit 10 by rank with option 'mode=pre';
select count(*), min(file_id), max(file_id) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq force index (idx_file) where file_id = 3 order by dist limit 10 by rank with option 'mode=pre') x;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_ivfpq\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_ivfpq[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq where file_id = 3 order by dist limit 10 by rank with option 'mode=iterative';
select count(*), min(file_id), max(file_id) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq where file_id = 3 order by dist limit 10 by rank with option 'mode=iterative') x;
-- @separator:table
-- @ignore:0
-- @regex("Join Type: INDEX", false)
-- @regex("Runtime Filter Probe: t_ivfpq\.id", true)
-- @regex("Table Scan on vector_gpu_rowfetch_secondary_index\.t_ivfpq[^\n]*\n\s*Analyze: [^\n]*inputRows=(?:[0-9]|10) ", true)
explain analyze select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq where file_id = 3 order by dist limit 10 by rank with option 'mode=auto';
select count(*), min(file_id), max(file_id) from (select file_id, id, l2_distance(v, '[3,0,0,0,0,0,0,0]') as dist from t_ivfpq where file_id = 3 order by dist limit 10 by rank with option 'mode=auto') x;
drop database vector_gpu_rowfetch_secondary_index;
