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

-- The boundary separates two F64 distances that both round to 1 in F32.
-- The NULL vector keeps the source SQL's nullable distance path observable.
create table precise(id int primary key, v vecf64(2));
insert into precise values (1,'[1.000000014,0]'),(2,'[1.00000003,0]'),(3,null),(4,'[3.00000001,0]');
create index precise_ivf using ivfflat on precise(v) lists=1 op_type 'vector_l2_ops';
select id from precise where l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
select id from precise where l2_distance(v,'[0,0]') > cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;

-- The outer Top-K may sort the inner page, but cannot enlarge it. OFFSET 4
-- leaves one row, so dropping just OFFSET also fails. Inner ids are unordered.
create table saved_limit(id int);
create table saved_offset(id int);
create table saved_lt(id int);
create table saved_gt(id int);
begin;
insert into saved_limit select id from (select id,v from docs limit 2) p
order by l2_distance(v,'[0,0]') limit 8;
insert into saved_offset select id from (select id,v from docs limit 2 offset 4) p
order by l2_distance(v,'[0,0]') limit 8;
insert into saved_lt select id from precise where l2_distance(v,'[0,0]') < cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
insert into saved_gt select id from precise where l2_distance(v,'[0,0]') > cast('1.00000002' as double)
order by l2_distance(v,'[0,0]') limit 10;
commit;
-- @session:id=1{
select count(*) as row_count, count(distinct id) as distinct_ids, count(case when id between 1 and 5 then 1 end) as source_ids
from ivfflat_relational_boundaries.saved_limit;
select count(*) as row_count, count(distinct id) as distinct_ids, count(case when id between 1 and 5 then 1 end) as source_ids
from ivfflat_relational_boundaries.saved_offset;
select id from ivfflat_relational_boundaries.saved_lt order by id;
select id from ivfflat_relational_boundaries.saved_gt order by id;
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
