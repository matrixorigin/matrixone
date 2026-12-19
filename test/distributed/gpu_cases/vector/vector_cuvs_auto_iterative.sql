-- =====================================================================
-- vector_cuvs_auto_iterative.sql — mode=auto, and the default while
-- enable_vector_auto_mode_by_default is on, runs iterative on cagra and ivfpq, with and
-- without a filter, and never force (2026-12-09, #34036). A filter outside the INCLUDE
-- columns reaches the GPU search as membership; a membership of 9800 primary keys in two
-- dense runs 10^9 apart is a paged bitmap. There is no exact search over a small filter.
--
-- GPU REQUIRED. Data: 10000 rows, k = 0..9999, v = [k]*8; id = k+1 for k < 5000, else
-- 1000000001 + (k-5000). category = k % 2 (INCLUDE); note = (k % 50 != 0) and
-- far = (k >= 9900) are not INCLUDE columns. Index-mode probes assert properties
-- (the filter holds, the page is full); exact ids only for cagra exact-match probes.
-- =====================================================================

set experimental_cagra_index = 1;
set experimental_ivfpq_index = 1;
set @saved_auto = @@enable_vector_auto_mode_by_default;
set session enable_vector_auto_mode_by_default = 1;

drop database if exists vector_cuvs_auto_iterative;
create database vector_cuvs_auto_iterative;
use vector_cuvs_auto_iterative;

-- ===================== cagra =====================

create table t_cagra (id bigint primary key, category int, note int, far int, v vecf32(8));
insert into t_cagra select if(result < 5000, result + 1, 1000000001 + result - 5000), result % 2, if(result % 50 != 0, 1, 0), if(result >= 9900, 1, 0), cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)) from generate_series(0, 9999) g;
create index ix using cagra on t_cagra (v) op_type 'vector_l2_ops' intermediate_graph_degree=16 graph_degree=8 INCLUDE (category);
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't_cagra' and reldatabase = 'vector_cuvs_auto_iterative') and name = 'ix' and algo_table_type = 'cagra_index');
set @q = concat('select count(*) > 0 as has_base from `', @stbl, '` where tag = 0');
prepare s from @q;
-- @wait_expect(2, 120)
execute s;
deallocate prepare s;

-- the default without a filter is iterative and fills the page
-- @regex("Iterative: true", true)
explain verbose select id from t_cagra order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 1000;
select count(*) from (select id from t_cagra order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 1000) q;

-- a filter outside the INCLUDE columns: the default reads it through membership and
-- returns qualifying rows; post searches the nearest rows, none of which qualifies
-- @regex("Join Type: SEMI", true)
-- @regex("Iterative: true", true)
explain verbose select id from t_cagra where far = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10;
select far = 1 as ok from t_cagra where far = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10;
select count(*) from (select id from t_cagra where far = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10 by rank with option 'mode=post') q;

-- 9800 keys in two dense runs 10^9 apart: a paged bitmap membership
select note = 1 as ok from t_cagra where note = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5;
select note = 1 as ok from t_cagra where note = 1 order by l2_distance(v, '[5000,5000,5000,5000,5000,5000,5000,5000]') limit 5;
-- the row at k = 5000 (id 1000000001) does not pass; it is never returned
select id != 1000000001 as excluded from t_cagra where note = 1 order by l2_distance(v, '[5000,5000,5000,5000,5000,5000,5000,5000]') limit 1;
select id != 1 as excluded from t_cagra where note = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 1;

-- ===================== ivfpq =====================

create table t_ivfpq (id bigint primary key, category int, note int, far int, v vecf32(8));
insert into t_ivfpq select if(result < 5000, result + 1, 1000000001 + result - 5000), result % 2, if(result % 50 != 0, 1, 0), if(result >= 9900, 1, 0), cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)) from generate_series(0, 9999) g;
create index ix using ivfpq on t_ivfpq (v) op_type 'vector_l2_ops' lists=16 m=2 bits_per_code=8 INCLUDE (category);
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 't_ivfpq' and reldatabase = 'vector_cuvs_auto_iterative') and name = 'ix' and algo_table_type = 'ivfpq_index');
set @q = concat('select count(*) > 0 as has_base from `', @stbl, '` where tag = 0');
prepare s from @q;
-- @wait_expect(2, 120)
execute s;
deallocate prepare s;

-- the default without a filter is iterative and fills the page
-- @regex("Iterative: true", true)
explain verbose select id from t_ivfpq order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 1000;
select count(*) from (select id from t_ivfpq order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 1000) q;
-- post searches the nprobe=1 list once and is short; auto widens
select count(*) < 1000 as post_short from (select id from t_ivfpq order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 1000 by rank with option 'mode=post', 'nprobe=1') q;
select count(*) from (select id from t_ivfpq order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 1000 by rank with option 'mode=auto', 'nprobe=1') q;

-- a filter outside the INCLUDE columns: the default reads it through membership and
-- returns qualifying rows; post searches the nearest rows, none of which qualifies
-- @regex("Join Type: SEMI", true)
-- @regex("Iterative: true", true)
explain verbose select id from t_ivfpq where far = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10;
select far = 1 as ok from t_ivfpq where far = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10;
select count(*) from (select id from t_ivfpq where far = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10 by rank with option 'mode=post') q;

-- 9800 keys in two dense runs 10^9 apart: a paged bitmap membership
select note = 1 as ok from t_ivfpq where note = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5;
select note = 1 as ok from t_ivfpq where note = 1 order by l2_distance(v, '[5000,5000,5000,5000,5000,5000,5000,5000]') limit 5;
-- the row at k = 5000 (id 1000000001) does not pass; it is never returned
select id != 1000000001 as excluded from t_ivfpq where note = 1 order by l2_distance(v, '[5000,5000,5000,5000,5000,5000,5000,5000]') limit 1;
select id != 1 as excluded from t_ivfpq where note = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 1;

set session enable_vector_auto_mode_by_default = @saved_auto;
drop database vector_cuvs_auto_iterative;
