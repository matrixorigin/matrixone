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
-- has v NULL. category = id % 2 is an INCLUDE column; tag = id is not.
--
-- Index-mode probes assert properties, not approximate ranks: the
-- NULL flag of each row, or that each row passes the filter. Exact ids are
-- asserted for mode=force and for the top-1 of the exact CDC tail.
-- IVF-PQ codes (m=2, bits_per_code=8) are lossy: the base-row control asserts
-- a near neighbour, not the exact-match id.
-- =====================================================================

SET experimental_ivfpq_index = 1;
set @saved_pre = @@enable_vector_prefilter_by_default;
set @saved_auto = @@enable_vector_auto_mode_by_default;
-- the cached index model is refreshed within 1s, so probes after a CDC write see it
select mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '1s') not like '%failed=[%' as all_cn_updated;
set session enable_vector_prefilter_by_default = 0;
set session enable_vector_auto_mode_by_default = 0;

drop database if exists ivfpq_null_vector_rank;
create database ivfpq_null_vector_rank;
use ivfpq_null_vector_rank;

create table docs (id bigint primary key, category int, tag int, v vecf32(8));
insert into docs select result, result % 2, result, if(result <= 200 and result % 3 != 0, cast(concat('[', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ',', result, ']') as vecf32(8)), null) from generate_series(1, 300) g;
create index ix using ivfpq on docs (v) op_type 'vector_l2_ops' lists=2 m=2 bits_per_code=8 INCLUDE (category);
set @stbl = (select index_table_name from mo_catalog.mo_indexes where table_id = (select rel_id from mo_catalog.mo_tables where relname = 'docs' and reldatabase = 'ivfpq_null_vector_rank') and name = 'ix' and algo_table_type = 'ivfpq_index');
set @q = concat('select count(*) > 0 as has_base from `', @stbl, '` where tag = 0');
prepare s from @q;
-- @wait_expect(2, 60)
execute s;
deallocate prepare s;

-- Base-row control: the index answers an exact-match probe.
select abs(id - 77) <= 5 as near from docs order by l2_distance(v, '[77,77,77,77,77,77,77,77]') limit 1 by rank with option 'mode=post';

-- BY RANK never returns a row whose vector is NULL, in any mode; each page is full.
-- @regex("Iterative: true", true)
-- @regex("Vector Index: ix", true)
explain verbose select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=auto';
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=auto';
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=post';
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=pre';
select id from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5 by rank with option 'mode=force';
select id from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') desc limit 5 by rank with option 'mode=force';
select v is null as vnull from docs order by cosine_distance(v, '[1,1,1,1,1,1,1,1]') limit 5 by rank with option 'mode=force';
select id, l2_distance(v, '[0,0,0,0,0,0,0,0]') as d from docs order by d limit 5 by rank with option 'mode=force';

-- An INCLUDE-column filter.
select category = 1 and v is not null as ok from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=auto';
-- post filters after the search and may return a short page.
select count(*) <= 3 and count(*) = count(case when ok then 1 end) as ok from (select category = 1 and v is not null as ok from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=post') x;
select category = 1 and v is not null as ok from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=pre';
select id from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=force';

-- A filter the index does not serve (tag): the post page is short (its candidates
-- near [0]*8 all have tag <= 150); mode=auto runs iterative, which reads the filter through
-- membership and returns a full page.
-- @regex("Iterative: true", true)
explain verbose select tag > 150 and v is not null as ok from docs where tag > 150 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=auto';
select id from docs where tag > 150 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=post';
select tag > 150 and v is not null as ok from docs where tag > 150 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=auto';
select id from docs where tag > 150 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3 by rank with option 'mode=force';

-- Fewer qualifying rows than LIMIT: tag > 190 keeps 110 rows but only 7 non-NULL
-- vectors. mode=auto runs iterative, which widens until it holds every member: the 7
-- rows of mode=force, with no NULL-vector row.
-- @regex("Iterative: true", true)
explain verbose select id from docs where tag > 190 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10 by rank with option 'mode=auto';
-- ivfpq ranks the members by PQ distance, so the set is asserted
select group_concat(id order by id) as ids from (select id from docs where tag > 190 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10 by rank with option 'mode=auto') x;
select id from docs where tag > 190 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 10 by rank with option 'mode=force';

-- LIMIT and OFFSET count only rows whose vector is not NULL.
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 2 offset 2 by rank with option 'mode=post';
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 2 offset 2 by rank with option 'mode=pre';
select id from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 2 offset 2 by rank with option 'mode=force';
select id from docs order by l2_distance(v, '[1000,1000,1000,1000,1000,1000,1000,1000]') limit 3 offset 133 by rank with option 'mode=force';

-- Without BY RANK, the index that serves the query returns no NULL vector.
-- @regex("Vector Index: ix", true)
explain select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5;
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5;
select category = 1 and v is not null as ok from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3;
set session enable_vector_prefilter_by_default = 1;
select category = 1 and v is not null as ok from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3;
set session enable_vector_prefilter_by_default = 0;
set session enable_vector_auto_mode_by_default = 1;
select v is null as vnull from docs order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 5;
-- The default runs auto (enable_vector_auto_mode_by_default): iterative reads the tag
-- filter through membership and returns a full page, where post's page would be empty.
select tag > 150 and v is not null as ok from docs where tag > 150 order by l2_distance(v, '[0,0,0,0,0,0,0,0]') limit 3;
set session enable_vector_auto_mode_by_default = 0;

-- Rows written after the build reach the index through CDC: a NULL row inserted
-- (1001) and a vector set to NULL (id 1, at distance 0 from [1]*8) are never
-- candidates, and the new vector (1002) is the exact top-1 of the CDC tail.
insert into docs values (1001, 1, 1001, null), (1002, 1, 1002, '[0.5,0.5,0.5,0.5,0.5,0.5,0.5,0.5]');
update docs set v = null where id = 1;
-- @wait_expect(2, 60)
select id from docs order by l2_distance(v, '[1,1,1,1,1,1,1,1]') limit 3 by rank with option 'mode=force';
-- @wait_expect(2, 60)
select id from docs order by l2_distance(v, '[1,1,1,1,1,1,1,1]') limit 1 by rank with option 'mode=post';
-- @wait_expect(2, 60)
select id from docs order by l2_distance(v, '[1,1,1,1,1,1,1,1]') limit 1 by rank with option 'mode=pre';
select id from docs where category = 1 order by l2_distance(v, '[1,1,1,1,1,1,1,1]') limit 1 by rank with option 'mode=pre';
select id from docs order by l2_distance(v, '[1,1,1,1,1,1,1,1]') limit 1;
select v is null as vnull from docs order by l2_distance(v, '[1,1,1,1,1,1,1,1]') limit 5 by rank with option 'mode=post';

-- Without BY RANK and without an index that serves the query, NULL-vector rows stay.
select id, v is null as vnull from docs order by cosine_distance(v, '[1,1,1,1,1,1,1,1]'), id limit 3;
select count(*) from (select id from docs where category = 1 order by l2_distance(v, '[0,0,0,0,0,0,0,0]')) q;

set session enable_vector_prefilter_by_default = @saved_pre;
set session enable_vector_auto_mode_by_default = @saved_auto;
set @freshness_restore = mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '0');
drop database ivfpq_null_vector_rank;
