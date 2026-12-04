-- =====================================================================
-- vector_ivfpq_null_vector_rank.sql — the NULL-vector rule (#33766 / #33769, PR #33770) on a
-- IVF-PQ index.
--
-- GPU REQUIRED. A NULL vector is never a nearest-neighbour candidate:
--   * BY RANK, any mode and direction: no row whose vector is NULL;
--   * no BY RANK, ascending distance first, LIMIT, on the indexed column with
--     the index metric: no row whose vector is NULL;
--   * no BY RANK otherwise (another metric, no LIMIT): rows with a NULL vector
--     are returned in SQL order.
--
-- Data: 300 rows; id <= 200 and id % 3 != 0 has v = [id]*8, every other row
-- has v NULL. category = id % 2 is an INCLUDE column.
-- IVF-PQ codes (m=2, bits_per_code=8) are lossy, so ANN probes print only
-- the NULL flag of each row; exact (mode=force) probes print ids.
-- =====================================================================

SET experimental_ivfpq_index = 1;
set @saved_pre = @@enable_vector_prefilter_by_default;
set @saved_auto = @@enable_vector_auto_mode_by_default;
set session enable_vector_prefilter_by_default = 0;
set session enable_vector_auto_mode_by_default = 0;

drop database if exists ivfpq_null_vector_rank;
create database ivfpq_null_vector_rank;
use ivfpq_null_vector_rank;

create table docs (id bigint primary key, category int, v vecf32(8));
insert into docs select result, result % 2, if(result <= 200 and result % 3 != 0, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)), null) from generate_series(1, 300) g;
create index ix using ivfpq on docs (v) op_type 'vector_l2_ops' lists=2 m=2 bits_per_code=8 INCLUDE (category);
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 'docs' and reldatabase = 'ivfpq_null_vector_rank') and name = 'ix' and algo_table_type = 'ivfpq_index');
set @q = concat('select count(*) > 0 as has_base from `', @stbl, '` where tag = 0');
prepare s from @q;
-- @wait_expect(2, 60)
execute s;
deallocate prepare s;

-- BY RANK never returns a row whose vector is NULL, in any mode.
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=auto';
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=post';
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre';
select id, v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=force';
select id, v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') desc limit 5 by rank with option 'mode=force';
select v is null as vnull from docs order by cosine_distance(v, '[1,1,1,1,1,1,1,1]') limit 5 by rank with option 'mode=force';
select id, v is null as vnull, l2_distance(v, '[0,0,0,0,0,0,0,0]') as d from docs order by d limit 5 by rank with option 'mode=force';

-- With an INCLUDE-column filter.
select v is null as vnull from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=auto';
select v is null as vnull from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=post';
select v is null as vnull from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=pre';
select id, v is null as vnull from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=force';

-- LIMIT and OFFSET count only rows whose vector is not NULL.
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 2 offset 2 by rank with option 'mode=post';
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 2 offset 2 by rank with option 'mode=pre';
select id, v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 2 offset 2 by rank with option 'mode=force';
select id, v is null as vnull from docs order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 3 offset 133 by rank with option 'mode=force';

-- Without BY RANK, the index that serves the query returns no NULL vector.
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5;
select v is null as vnull from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3;
set session enable_vector_prefilter_by_default = 1;
select v is null as vnull from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3;
set session enable_vector_prefilter_by_default = 0;
set session enable_vector_auto_mode_by_default = 1;
select v is null as vnull from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3;
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5;
set session enable_vector_auto_mode_by_default = 0;

-- Rows written after the build reach the index through CDC: a new NULL-vector row is
-- never a candidate, a vector set to NULL leaves the index, and a new vector is found.
insert into docs values (1001, 1, null), (1002, 1, '[0.5,0.5,0.5,0.5,0.5,0.5,0.5,0.5]');
update docs set v = null where id = 1;
-- @wait_expect(2, 60)
select id, v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=force';
-- @wait_expect(2, 60)
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=post';
select v is null as vnull from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=pre';
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3;

-- Without BY RANK and without an index that serves the query, NULL-vector rows stay.
select id, v is null as vnull from docs order by cosine_distance(v, '[1,1,1,1,1,1,1,1]'), id limit 3;
select count(*) from (select id from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]')) q;

set session enable_vector_prefilter_by_default = @saved_pre;
set session enable_vector_auto_mode_by_default = @saved_auto;
drop database ivfpq_null_vector_rank;
