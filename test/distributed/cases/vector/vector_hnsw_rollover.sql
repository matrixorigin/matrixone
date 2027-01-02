-- Force several full models and a short last model with concurrent adds.
drop database if exists hnsw_rollover;
create database hnsw_rollover;
use hnsw_rollover;
set experimental_hnsw_index = 1;
set hnsw_threads_build = 8;
set hnsw_max_index_capacity = 16;
create table t(id bigint primary key, v vecf32(4));
insert into t select result, cast(concat('[', result, ',1,2,3]') as vecf32(4)) from generate_series(1, 67, 1) g;
create index idx using hnsw on t(v) m 16 ef_construction 200 ef_search 100 op_type 'vector_l2_ops';
-- @regex("Vector Index Scan on idx", true)
explain select id from t order by l2_distance(v,'[16.25,1,2,3]') limit 3;
select id from t order by l2_distance(v,'[16.25,1,2,3]') limit 3;
select id from t order by l2_distance(v,'[67,1,2,3]') limit 3;
set hnsw_max_index_capacity = default;
set hnsw_threads_build = default;
set experimental_hnsw_index = default;
drop database hnsw_rollover;
