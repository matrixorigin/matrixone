-- #33771 follow-up: ordinary IVFFlat Top-K must preserve relational boundaries.
drop database if exists ivfflat_relational_boundaries;
create database ivfflat_relational_boundaries;
use ivfflat_relational_boundaries;
set @saved_ivf = @@session.experimental_ivf_index;
set @saved_probe = @@session.probe_limit;
set @saved_pre = @@session.enable_vector_prefilter_by_default;
set @saved_auto = @@session.enable_vector_auto_mode_by_default;
set experimental_ivf_index = 1;
set probe_limit = 1;
set enable_vector_prefilter_by_default = 0;
set enable_vector_auto_mode_by_default = 0;

create table docs(id int primary key, v vecf32(2));
insert into docs values (1,'[5,0]'),(2,'[4,0]'),(3,'[3,0]'),(4,'[2,0]'),(5,'[1,0]');
create index docs_ivf using ivfflat on docs(v) lists=1 op_type 'vector_l2_ops';

-- Nested distance expressions must still have the source vector they need.
select id, round(l2_distance(v,'[0,0]'),6) as score
from docs order by l2_distance(v,'[0,0]') limit 5;
select id, case when id > 2 then l2_distance(v,'[0,0]') else -1 end as score
from docs order by l2_distance(v,'[0,0]') limit 5;

-- Negative zero and the smallest positive DOUBLE are distinct keys.
create table signed_docs(id double primary key, v vecf32(2) not null, tag int);
insert into signed_docs values
(bit_cast(unhex('0100000000000000') as double),'[7,0]',1),(cast('-0.0' as double),'[1,0]',2),(1,'[4,0]',3),(2,'[9,0]',4);
create index signed_docs_ivf using ivfflat on signed_docs(v) lists=1 op_type 'vector_l2_ops';
-- @regex("Table Function on ivf_search",true)
explain select tag, round(l2_distance(v,'[0,0]'),6) as score
from signed_docs order by l2_distance(v,'[0,0]') limit 1;
select tag, round(l2_distance(v,'[0,0]'),6) as score
from signed_docs order by l2_distance(v,'[0,0]') limit 1;
select tag, round(l2_distance(v,'[0,0]'),6) as score
from signed_docs order by l2_distance(v,'[0,0]') limit 4;

-- PRE must exclude the closer -0 before limiting candidates to one.
-- @regex("Table Function on ivf_search",true)
explain select tag, round(l2_distance(v,'[0,0]'),6) as score
from signed_docs where tag = 1
order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';
select tag, round(l2_distance(v,'[0,0]'),6) as score
from signed_docs where tag = 1
order by l2_distance(v,'[0,0]') limit 1 by rank with option 'mode=pre';

-- PRE and POST must skip NULL vectors before applying the page window.
create table nullable_docs(id double primary key, v vecf32(2), tag int);
insert into nullable_docs values (101,'[1,0]',11),(102,null,12),(103,'[3,0]',13),(104,null,14);
create index nullable_docs_ivf using ivfflat on nullable_docs(v) lists=1 op_type 'vector_l2_ops';

-- The first two distances round to 1. ID 5 crosses the F32 rounding boundary.
-- The NULL vector also exercises the nullable source plan.
create table precise(id int primary key, v vecf64(2));
insert into precise values (1,'[1.000000014,0]'),(2,'[1.00000003,0]'),(3,null),(4,'[3.00000001,0]'),(5,'[1.00000006,0]');
create index precise_ivf using ivfflat on precise(v) lists=1 op_type 'vector_l2_ops';
select id from (
select id from precise where l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10
) p order by id;
select id from precise where l2_distance(v,'[0,0]') > cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
select id from (
select id from precise where cast('1.00000002' as double) > l2_distance(v,'[0,0]')
order by l2_distance(v,'[0,0]') limit 10
) p order by id;
select id from (
select id from precise where l2_distance(v,'[0,0]') = 1
order by l2_distance(v,'[0,0]') limit 10
) p order by id;

-- The rounded tie follows the secondary key. NULL sorts first.
select id from precise order by l2_distance(v,'[0,0]'), id desc limit 8;

-- Check the CASE expression on both sides of the rounding boundary.
-- @regex("Table Function on ivf_search",true)
explain select id, case when l2_distance(v,'[0,0]') > cast('1.00000002' as double) then 1 else 0 end as flag
from precise order by l2_distance(v,'[0,0]') limit 10;
select id, flag from (
select id, case when l2_distance(v,'[0,0]') > cast('1.00000002' as double) then 1 else 0 end as flag
from precise order by l2_distance(v,'[0,0]') limit 10
) p where id in (2,5) order by id;

-- The indexed query returns both witnesses. Only squared L2 preserves the
-- F64 difference at these thresholds.
create table precise_metrics(id int primary key, v vecf64(2));
insert into precise_metrics values (1,'[1.000000014,1]'),(2,'[1.00000003,1]'),(3,null);
create index precise_metrics_ivf using ivfflat on precise_metrics(v) lists=1 op_type 'vector_l2_ops';
-- Check indexed score projections through the committed result tables.
create table precise_scores(id int primary key, v vecf64(2) not null);
insert into precise_scores select id,v from precise_metrics where v is not null;
create index precise_scores_ivf using ivfflat on precise_scores(v) lists=1 op_type 'vector_l2_ops';
create table saved_public_l2(id int, d double, flag int);
create table saved_public_sq(id int, d double);
-- @regex("Table Function on ivf_search",true)
explain insert into saved_public_l2
select id, l2_distance(v,'[0,0]') as d,
case when l2_distance(v,'[0,0]') > cast('1.414213578' as double) then 1 else 0 end as flag
from precise_scores where l2_distance(v,'[0,0]') < cast('1.414213578' as double)
order by d limit 8;
-- @regex("Table Function on ivf_search",true)
explain insert into saved_public_sq
select id, l2_distance_sq(v,'[0,0]') as d from precise_scores order by d limit 8;

create table saved_metric_flags(id int, cosine_flag int, similarity_flag int, squared_l2_flag int, ip_flag int);
-- @regex("Table Function on ivf_search",true)
explain insert into saved_metric_flags
select id,
case when cosine_distance(v,'[1,0]') > cast('0.292893210' as double) then 1 else 0 end,
case when cosine_similarity(v,'[1,0]') > cast('0.70710678' as double) then 1 else 0 end,
case when l2_distance_sq(v,'[0,0]') > cast('2.00000004' as double) then 1 else 0 end,
case when inner_product(v,'[1,0]') > cast('-1.00000002' as double) then 1 else 0 end
from precise_metrics order by l2_distance(v,'[0,0]') limit 8;

-- The outer Top-K may sort the inner page, but cannot enlarge it. OFFSET 4
-- leaves one row, so dropping just OFFSET also fails. Inner ids are unordered.
create table saved_limit(id int);
create table saved_offset(id int);
create table saved_probe_page(id int);
create table saved_probe_empty(id int);
create table saved_lt(id int);
create table saved_gt(id int);
create table saved_signed(tag int, score double);
create table saved_nullable_page(rank_mode varchar(4), id double, tag int);
create table saved_flag(id int, flag int);
create table saved_probe_flag(id int, flag int);
begin;
insert into saved_limit select id from (select id,v from docs limit 2) p
order by l2_distance(v,'[0,0]') limit 8;
insert into saved_offset select id from (select id,v from docs limit 2 offset 4) p
order by l2_distance(v,'[0,0]') limit 8;
-- An explicit probe count must preserve both the inner limit and its offset.
insert into saved_probe_page select id from (select id,v from docs limit 2) p
order by l2_distance(v,'[0,0]') limit 8 by rank with option 'nprobe=1';
insert into saved_probe_empty select id from (select id,v from docs limit 2 offset 5) p
order by l2_distance(v,'[0,0]') limit 8 by rank with option 'nprobe=1';
insert into saved_lt select id from precise where l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
insert into saved_gt select id from precise where l2_distance(v,'[0,0]') > cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
insert into saved_signed select tag, round(l2_distance(v,'[0,0]'),6) as score
from signed_docs order by l2_distance(v,'[0,0]') limit 4;
insert into saved_nullable_page
select 'pre', id, tag from nullable_docs order by l2_distance(v,'[0,0]') limit 1 offset 1 by rank with option 'mode=pre';
insert into saved_nullable_page
select 'post', id, tag from nullable_docs order by l2_distance(v,'[0,0]') limit 1 offset 1 by rank with option 'mode=post';
insert into saved_public_l2
select id, l2_distance(v,'[0,0]') as d,
case when l2_distance(v,'[0,0]') > cast('1.414213578' as double) then 1 else 0 end as flag
from precise_scores where l2_distance(v,'[0,0]') < cast('1.414213578' as double)
order by d limit 8;
insert into saved_public_sq
select id, l2_distance_sq(v,'[0,0]') as d from precise_scores order by d limit 8;
insert into saved_metric_flags
select id,
case when cosine_distance(v,'[1,0]') > cast('0.292893210' as double) then 1 else 0 end,
case when cosine_similarity(v,'[1,0]') > cast('0.70710678' as double) then 1 else 0 end,
case when l2_distance_sq(v,'[0,0]') > cast('2.00000004' as double) then 1 else 0 end,
case when inner_product(v,'[1,0]') > cast('-1.00000002' as double) then 1 else 0 end
from precise_metrics order by l2_distance(v,'[0,0]') limit 8;
insert into saved_flag
select id, case when l2_distance(v,'[0,0]') > cast('1.00000002' as double) then 1 else 0 end as flag
from precise order by l2_distance(v,'[0,0]') limit 10;
insert into saved_probe_flag
select id, case when l2_distance(v,'[0,0]') > cast('1.00000002' as double) then 1 else 0 end as flag
from precise order by l2_distance(v,'[0,0]') limit 10 by rank with option 'nprobe=1';
commit;
-- @session:id=1{
select count(*) as row_count, count(distinct id) as distinct_ids, count(case when id between 1 and 5 then 1 end) as source_ids
from ivfflat_relational_boundaries.saved_limit;
select count(*) as row_count, count(distinct id) as distinct_ids, count(case when id between 1 and 5 then 1 end) as source_ids
from ivfflat_relational_boundaries.saved_offset;
select count(*) as row_count, count(distinct id) as distinct_ids, count(case when id between 1 and 5 then 1 end) as source_ids
from ivfflat_relational_boundaries.saved_probe_page;
select count(*) as row_count from ivfflat_relational_boundaries.saved_probe_empty;
select id from ivfflat_relational_boundaries.saved_lt order by id;
select id from ivfflat_relational_boundaries.saved_gt order by id;
select tag, score from ivfflat_relational_boundaries.saved_signed order by tag;
select rank_mode, id, tag from ivfflat_relational_boundaries.saved_nullable_page order by rank_mode, id;
select id,d,flag,case when d = cast('1.4142135381698608' as double) then 1 else 0 end as rounded
from ivfflat_relational_boundaries.saved_public_l2 where id = 2;
select id,d,case when d > cast('2.00000004' as double) then 1 else 0 end as flag
from ivfflat_relational_boundaries.saved_public_sq where id = 2;
select id, cosine_flag, similarity_flag, squared_l2_flag, ip_flag from ivfflat_relational_boundaries.saved_metric_flags order by id;
select id, flag from ivfflat_relational_boundaries.saved_flag where id in (2,5) order by id;
select id, flag from ivfflat_relational_boundaries.saved_probe_flag where id in (2,5) order by id;
-- @session}

-- Ordinary Top-K must still use IVF and not spend a page slot on NULL.
insert into docs values (6,null);
-- @regex("Table Function on ivf_search",true)
explain select id from docs order by l2_distance(v,'[0,0]') limit 2;
select id from docs order by l2_distance(v,'[0,0]') limit 2;
select id from docs order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=force';

-- A lossy IVF index must leave the selective scalar index available for an exact range.
create table scalar_docs(id int primary key, category int, v vecf64(2));
insert into scalar_docs values
(81,7,'[1.000000014,0]'),(31,7,'[1.00000003,0]'),(61,7,null),(91,7,'[0.75,0]'),(51,8,'[0.25,0]');
insert into scalar_docs select 100+result,100+result,'[4,0]' from generate_series(1,128) s;
create index idx_category on scalar_docs(category);
create index scalar_docs_ivf using ivfflat on scalar_docs(v) lists=1 op_type 'vector_l2_ops' quantization 'bf16';
-- @regex("Index Table Scan on scalar_docs[.]idx_category",true)
-- @regex("Table Function on ivf_search",false)
explain select id from scalar_docs where category = 7 and l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
select id from (
select id, l2_distance(v,'[0,0]') as distance from scalar_docs
where category = 7 and l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by distance limit 10
) p order by distance, id;
select id from scalar_docs where category = 7 and l2_distance(v,'[0,0]') > cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
-- @regex("Table Function on ivf_search",true)
explain select id from scalar_docs order by l2_distance(v,'[0,0]') limit 2;
select id from scalar_docs order by l2_distance(v,'[0,0]') limit 2;

-- Reject an unrepresentable indexed score before a row can be committed.
create table extreme_scores(id int primary key, v vecf64(2) not null, allowed int);
insert into extreme_scores values (2,'[1e39,0]',0),(3,'[0.5,0]',1);
create index extreme_scores_ivf using ivfflat on extreme_scores(v) lists=1 op_type 'vector_ip_ops';
create table saved_extreme_scores(id int, d double);
-- @regex("Table Function on ivf_search",true)
explain insert into saved_extreme_scores
select id, inner_product(v,'[1,0]') as d from extreme_scores order by d limit 1;
insert into saved_extreme_scores
select id, inner_product(v,'[1,0]') as d from extreme_scores order by d limit 1;
-- @regex("Table Function on ivf_search",true)
explain insert into saved_extreme_scores
select id, inner_product(v,'[1,0]') as d from extreme_scores
where allowed >= 0 order by d limit 1 by rank with option 'mode=pre';
insert into saved_extreme_scores
select id, inner_product(v,'[1,0]') as d from extreme_scores
where allowed >= 0 order by d limit 1 by rank with option 'mode=pre';
-- @session:id=1{
select count(*) as row_count from ivfflat_relational_boundaries.saved_extreme_scores;
-- @session}
-- Publish the finite score when a POST filter or OFFSET discards the overflow.
create table saved_filtered_scores(selection varchar(6), id int, d double);
-- @regex("Table Function on ivf_search",true)
explain insert into saved_filtered_scores
select 'where', id, inner_product(v,'[1,0]') as d from extreme_scores
where allowed = 1 order by d limit 1 by rank with option 'mode=post';
-- @regex("Table Function on ivf_search",true)
explain insert into saved_filtered_scores
select 'offset', id, inner_product(v,'[1,0]') as d from extreme_scores
order by d limit 1 offset 1 by rank with option 'mode=post';
-- Both keys qualify for PRE. Only the finite score is exposed after OFFSET.
-- @regex("Table Function on ivf_search(?:(?!\x5cn)[^\r\n])*(?:\r?\n|\x5cn)[ \t]*Analyze:(?:(?!\x5cn)[^\r\n])*?\boutputRows=2\b",true)
-- @regex("Limit: 1, Offset: 1",true)
explain analyze select id, inner_product(v,'[1,0]') as d from extreme_scores
where allowed >= 0 order by d limit 1 offset 1 by rank with option 'mode=pre';
select id from extreme_scores where allowed >= 0
order by inner_product(v,'[1,0]') limit 1 offset 1 by rank with option 'mode=pre';
begin;
insert into saved_filtered_scores
select 'where', id, inner_product(v,'[1,0]') as d from extreme_scores
where allowed = 1 order by d limit 1 by rank with option 'mode=post';
insert into saved_filtered_scores
select 'offset', id, inner_product(v,'[1,0]') as d from extreme_scores
order by d limit 1 offset 1 by rank with option 'mode=post';
insert into saved_filtered_scores
select 'pre', id, inner_product(v,'[1,0]') as d from extreme_scores
where allowed >= 0 order by d limit 1 offset 1 by rank with option 'mode=pre';
commit;
-- @session:id=1{
select selection, id, d from ivfflat_relational_boundaries.saved_filtered_scores order by selection;
-- @session}
-- This neighbor above MaxFloat32 rounds to a finite negative score.
update extreme_scores set v = '[3.402823466385289e38,0]' where id = 2;
insert into saved_extreme_scores
select id, inner_product(v,'[1,0]') as d from extreme_scores order by d limit 1;
-- @session:id=1{
select id, case when d = cast('-3.4028234663852886e38' as double) then 1 else 0 end as rounded
from ivfflat_relational_boundaries.saved_extreme_scores;
-- @session}

set enable_vector_auto_mode_by_default = @saved_auto;
set enable_vector_prefilter_by_default = @saved_pre;
set probe_limit = @saved_probe;
set experimental_ivf_index = @saved_ivf;
drop database ivfflat_relational_boundaries;
