-- mode=iterative_filter (#34386): IVF-Flat rounds of nprobe lists that apply the filters
-- on INCLUDE columns to the entries of each round's lists, until LIMIT rows pass or every
-- list is probed. Points lie on a line, so the nearest rows to [0,0] are the lowest ids.
drop database if exists vector_ivf_iterative_filter;
create database vector_ivf_iterative_filter;
use vector_ivf_iterative_filter;

set experimental_ivf_index = 1;
set experimental_hnsw_index = 1;

create table t(id bigint primary key, category int, tag varchar(20), note int, v vecf32(2));
insert into t select result, result % 10, if(result in (5, 600, 990), 'RARE', concat('tag', result % 7)), result % 3, cast(concat('[', result, ',0]') as vecf32(2)) from generate_series(1, 1000, 1) g;
create index i_ivf using ivfflat on t(v) lists = 4 op_type 'vector_l2_ops' include(category, tag);

-- a filter on an INCLUDE column: the first list holds LIMIT passing rows, as the exact search
select group_concat(id order by id) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative_filter', 'nprobe=1') x;
select group_concat(id order by id) from (select id from t where category = 1 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=force') x;

-- LOCATE on an INCLUDE varchar column, with the primary key
select group_concat(id order by id) from (select id from t where locate('tag3', tag) > 0 and id > 20 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=iterative_filter', 'nprobe=1') x;
select group_concat(id order by id) from (select id from t where locate('tag3', tag) > 0 and id > 20 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=force') x;

-- three rows pass: the rounds probe every list and return them all
select group_concat(id order by id) from (select id from t where locate('RARE', tag) > 0 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative_filter', 'nprobe=1') x;
select group_concat(id order by id) from (select id from t where locate('RARE', tag) > 0 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=force') x;

-- each round probes one list and filters its entries: four rounds, no selection pass
-- @separator:table
-- @regex("Index Filter", true)
-- @regex("round_count=4 buckets_searched=4 bucket_windows=0:1, 1:2, 2:3, 3:4", true)
-- @regex("selection_rows=0", true)
-- @regex("Join Type: SEMI", false)
explain analyze select id from t where locate('RARE', tag) > 0 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative_filter', 'nprobe=1';

-- max_nprobe caps the lists the rounds probe: only the nearest list is searched
select group_concat(id order by id) from (select id from t where locate('RARE', tag) > 0 order by l2_distance(v, '[0,0]') limit 10 by rank with option 'mode=iterative_filter', 'nprobe=1', 'max_nprobe=1') x;

-- no filter
select group_concat(id order by id) from (select id from t order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=iterative_filter', 'nprobe=1') x;

-- a filter on a column outside the INCLUDE list is an error
select id from t where note = 1 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=iterative_filter';

-- an index without INCLUDE columns: every filter is outside the list
create table t_plain(id bigint primary key, category int, v vecf32(2));
insert into t_plain select id, category, v from t;
create index i_plain using ivfflat on t_plain(v) lists = 4 op_type 'vector_l2_ops';
select id from t_plain where category = 1 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=iterative_filter';
select group_concat(id order by id) from (select id from t_plain order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=iterative_filter') x;

-- only IVF-Flat supports the mode
create table t_hnsw(id bigint primary key, category int, v vecf32(2));
insert into t_hnsw select id, category, v from t;
create index i_hnsw using hnsw on t_hnsw(v) op_type 'vector_l2_ops';
select id from t_hnsw where category = 1 order by l2_distance(v, '[0,0]') limit 5 by rank with option 'mode=iterative_filter';

drop database vector_ivf_iterative_filter;
