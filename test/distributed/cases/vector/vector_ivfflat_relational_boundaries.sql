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

-- Both signed-zero keys are stored. Tags distinguish their source rows.
create table signed_docs(id double primary key, v vecf32(2) not null, tag int);
insert into signed_docs values
(cast('0.0' as double),'[7,0]',1),(cast('-0.0' as double),'[1,0]',2),(1,'[4,0]',3),(2,'[9,0]',4);
create index signed_docs_ivf using ivfflat on signed_docs(v) lists=1 op_type 'vector_l2_ops';
select tag, round(l2_distance(v,'[0,0]'),6) as score
from signed_docs order by l2_distance(v,'[0,0]') limit 1;
select tag, round(l2_distance(v,'[0,0]'),6) as score
from signed_docs order by l2_distance(v,'[0,0]') limit 4;

-- The boundary separates two F64 distances that both round to 1 in F32.
-- The NULL vector also exercises the nullable source plan.
create table precise(id int primary key, v vecf64(2));
insert into precise values (1,'[1.000000014,0]'),(2,'[1.00000003,0]'),(3,null),(4,'[3.00000001,0]');
create index precise_ivf using ivfflat on precise(v) lists=1 op_type 'vector_l2_ops';
select id from precise where l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
select id from precise where l2_distance(v,'[0,0]') > cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
select id from precise where cast('1.00000002' as double) > l2_distance(v,'[0,0]')
order by l2_distance(v,'[0,0]') limit 10;
select id from precise where l2_distance(v,'[0,0]') = 1
order by l2_distance(v,'[0,0]') limit 10;

-- Check the precision-sensitive projection for the same source row.
-- @regex("Table Function on ivf_search",true)
explain select id, case when l2_distance(v,'[0,0]') > cast('1.00000002' as double) then 1 else 0 end as flag
from precise order by l2_distance(v,'[0,0]') limit 10;
select id, flag from (
select id, case when l2_distance(v,'[0,0]') > cast('1.00000002' as double) then 1 else 0 end as flag
from precise order by l2_distance(v,'[0,0]') limit 10
) p where id = 2;

-- The outer Top-K may sort the inner page, but cannot enlarge it. OFFSET 4
-- leaves one row, so dropping just OFFSET also fails. Inner ids are unordered.
create table saved_limit(id int);
create table saved_offset(id int);
create table saved_probe_page(id int);
create table saved_probe_empty(id int);
create table saved_lt(id int);
create table saved_gt(id int);
create table saved_signed(tag int, score double);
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
select id, flag from ivfflat_relational_boundaries.saved_flag where id = 2;
select id, flag from ivfflat_relational_boundaries.saved_probe_flag where id = 2;
-- @session}

-- Ordinary Top-K must still use IVF and not spend a page slot on NULL.
insert into docs values (6,null);
-- @regex("Table Function on ivf_search",true)
explain select id from docs order by l2_distance(v,'[0,0]') limit 2;
select id from docs order by l2_distance(v,'[0,0]') limit 2;
select id from docs order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=force';

-- An exact F64 bound must leave the selective scalar index available.
create table scalar_docs(id int primary key, category int, v vecf64(2));
insert into scalar_docs values
(81,7,'[1.000000014,0]'),(31,7,'[1.00000003,0]'),(61,7,null),(91,7,'[0.75,0]'),(51,8,'[0.25,0]');
insert into scalar_docs select 100+result,100+result,'[4,0]' from generate_series(1,128) s;
create index idx_category on scalar_docs(category);
create index scalar_docs_ivf using ivfflat on scalar_docs(v) lists=1 op_type 'vector_l2_ops';
-- @regex("Index Table Scan on scalar_docs[.]idx_category",true)
-- @regex("Table Function on ivf_search",false)
explain select id from scalar_docs where category = 7 and l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
select id from scalar_docs where category = 7 and l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
select id from scalar_docs where category = 7 and l2_distance(v,'[0,0]') > cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
-- @regex("Table Function on ivf_search",true)
explain select id from scalar_docs order by l2_distance(v,'[0,0]') limit 2;
select id from scalar_docs order by l2_distance(v,'[0,0]') limit 2;

set enable_vector_auto_mode_by_default = @saved_auto;
set enable_vector_prefilter_by_default = @saved_pre;
set probe_limit = @saved_probe;
set experimental_ivf_index = @saved_ivf;
drop database ivfflat_relational_boundaries;
