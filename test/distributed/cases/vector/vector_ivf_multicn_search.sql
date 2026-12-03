-- IVF search should be correct when the index reader is partitioned across CNs.
drop database if exists vector_ivf_multicn_search;
create database vector_ivf_multicn_search;
use vector_ivf_multicn_search;

set ivf_preload_entries = 0;
set probe_limit = 4;

create table t_int(a bigint primary key, b vecf32(4) not null);
insert into t_int values
(1, '[0,0,0,0]'),(2, '[1,0,0,0]'),(3, '[2,0,0,0]'),(4, '[3,0,0,0]'),
(5, '[4,0,0,0]'),(6, '[5,0,0,0]'),(7, '[6,0,0,0]'),(8, '[7,0,0,0]'),
(9, '[8,0,0,0]'),(10, '[9,0,0,0]'),(11, '[10,0,0,0]'),(12, '[11,0,0,0]'),
(13, '[12,0,0,0]'),(14, '[13,0,0,0]'),(15, '[14,0,0,0]'),(16, '[15,0,0,0]');
create index idx_int_b using ivfflat on t_int(b) lists=4 op_type 'vector_l2_ops';

-- The production rewrite must select the Multi-CN FUNCTION_SCAN path.
-- @regex("(?i)ap query plan on multicn",true)
-- @regex("Table Function on ivf_search",true)
explain select a from t_int order by l2_distance(b, '[0,0,0,0]') limit 4;

-- EXPLAIN ANALYZE must retain one representative internal entries-scan plan.
-- Ignore the timing/statistics column values while asserting both plan layers.
-- @ignore:0
-- @regex("(?i)ap query plan on multicn",true)
-- @regex("Table Function on ivf_search",true)
-- @regex("Table Scan on vector_ivf_multicn_search.__mo_index_secondary_",true)
explain analyze select a from t_int order by l2_distance(b, '[0,0,0,0]') limit 4;

select group_concat(a order by a) as nearest_ids, count(*) as row_count, count(distinct a) as distinct_count
from (select a from t_int order by l2_distance(b, '[0,0,0,0]') limit 4) s;

select group_concat(a order by a) as exact_ids, count(*) as row_count, count(distinct a) as distinct_count
from (select a from t_int where a in (1,2,3,4,5,6) order by l2_distance(b, '[0,0,0,0]') limit 4) s;

-- A post-filter query must rank the complete IVF candidate budget before the
-- base-table filter. The keep rows are deliberately spread beyond the first
-- few table rows so an arrival-order FUNCTION_SCAN limit cannot define the
-- result. probe_limit=5 also exercises the customer's small-probe setting.
set probe_limit = 5;
create table t_post(a bigint primary key, b vecf32(4), category varchar(8));
insert into t_post values
(1, '[0,0,0,0]', 'drop'),(2, '[1,0,0,0]', 'drop'),(3, '[2,0,0,0]', 'drop'),(4, '[3,0,0,0]', 'keep'),
(5, '[4,0,0,0]', 'drop'),(6, '[5,0,0,0]', 'drop'),(7, '[6,0,0,0]', 'drop'),(8, '[7,0,0,0]', 'keep'),
(9, '[8,0,0,0]', 'drop'),(10, '[9,0,0,0]', 'drop'),(11, '[10,0,0,0]', 'drop'),(12, '[11,0,0,0]', 'keep'),
(13, '[12,0,0,0]', 'drop'),(14, '[13,0,0,0]', 'drop'),(15, '[14,0,0,0]', 'drop'),(16, '[15,0,0,0]', 'keep'),
(17, '[16,0,0,0]', 'drop'),(18, '[17,0,0,0]', 'drop'),(19, '[18,0,0,0]', 'drop'),(20, '[19,0,0,0]', 'drop');
create index idx_post_b using ivfflat on t_post(b) lists=4 op_type 'vector_l2_ops';

select group_concat(a order by a) as post_ids, count(*) as row_count, count(distinct a) as distinct_count
from (select a from t_post where category = 'keep'
      order by l2_distance(b, '[0,0,0,0]') limit 2 by rank with option 'mode=post') s;

drop table t_post;
set probe_limit = 4;

create table t_str(a varchar(8) primary key, b vecf32(4) not null);
insert into t_str values
('p01', '[0,0,0,0]'),('p02', '[1,0,0,0]'),('p03', '[2,0,0,0]'),('p04', '[3,0,0,0]'),
('p05', '[4,0,0,0]'),('p06', '[5,0,0,0]'),('p07', '[6,0,0,0]'),('p08', '[7,0,0,0]'),
('p09', '[8,0,0,0]'),('p10', '[9,0,0,0]'),('p11', '[10,0,0,0]'),('p12', '[11,0,0,0]'),
('p13', '[12,0,0,0]'),('p14', '[13,0,0,0]'),('p15', '[14,0,0,0]'),('p16', '[15,0,0,0]');
create index idx_str_b using ivfflat on t_str(b) lists=4 op_type 'vector_l2_ops';

select group_concat(a order by a) as str_ids, count(*) as row_count, count(distinct a) as distinct_count
from (select a from t_str order by l2_distance(b, '[0,0,0,0]') limit 4) s;

create table t_comp(a int, c varchar(8), b vecf32(4) not null, primary key(a, c));
insert into t_comp values
(1, 'c01', '[0,0,0,0]'),(2, 'c02', '[1,0,0,0]'),(3, 'c03', '[2,0,0,0]'),(4, 'c04', '[3,0,0,0]'),
(5, 'c05', '[4,0,0,0]'),(6, 'c06', '[5,0,0,0]'),(7, 'c07', '[6,0,0,0]'),(8, 'c08', '[7,0,0,0]'),
(9, 'c09', '[8,0,0,0]'),(10, 'c10', '[9,0,0,0]'),(11, 'c11', '[10,0,0,0]'),(12, 'c12', '[11,0,0,0]'),
(13, 'c13', '[12,0,0,0]'),(14, 'c14', '[13,0,0,0]'),(15, 'c15', '[14,0,0,0]'),(16, 'c16', '[15,0,0,0]');
create index idx_comp_b using ivfflat on t_comp(b) lists=4 op_type 'vector_l2_ops';

select group_concat(concat(a, ':', c) order by a) as comp_ids, count(*) as row_count, count(distinct concat(a, ':', c)) as distinct_count
from (select a, c from t_comp order by l2_distance(b, '[0,0,0,0]') limit 4) s;

-- More IVF lists than source rows creates uneven work and empty partitions.
-- A limit larger than every local partition must still return the complete,
-- duplicate-free global result.
create table t_sparse(a bigint primary key, b vecf32(4) not null);
insert into t_sparse values
(1, '[0,0,0,0]'),(2, '[1,0,0,0]'),(3, '[10,0,0,0]');
create index idx_sparse_b using ivfflat on t_sparse(b) lists=8 op_type 'vector_l2_ops';
set probe_limit = 8;

select group_concat(a order by a) as sparse_ids, count(*) as row_count, count(distinct a) as distinct_count
from (select a from t_sparse order by l2_distance(b, '[0,0,0,0]') limit 10) s;

-- Ordinary IVF L2 projection must expose the same scores as relational L2.
-- Row 3 uses 129 nonzero components to exercise rounding before the square root.
-- The scale makes differences in the exposed score visible to the SQL tester.
create table t_projected(id int primary key, g int, v vecf32(129));
insert into t_projected values
(1, 7, concat('[64,64', repeat(',0',127), ']')),
(2, 7, concat('[64', repeat(',0',128), ']')),
(3, 7, concat('[', repeat('32,',128), '44.8]')),
(4, 7, concat('[512', repeat(',0',128), ']')),
(5, 8, concat('[0', repeat(',0',128), ']'));
create index idx_projected using ivfflat on t_projected(v) lists=1 op_type 'vector_l2_ops';

-- @regex("Table Function on ivf_search",false)
explain select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=7 and v is not null order by distance limit 3 by rank with option 'mode=force';
select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=7 and v is not null order by distance limit 3 by rank with option 'mode=force';

-- @regex("(?i)ap query plan on multicn",true)
-- @regex("Table Function on ivf_search",true)
explain select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=7 and v is not null order by distance limit 3;
select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=7 and v is not null order by distance limit 3;

select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=7 and v is not null order by distance limit 1 offset 1;

-- The strict edge excludes the score of row 1. The inclusive edge exposes it.
select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=7 and v is not null and
l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129)))<cast('90.5096664428711' as double)
order by distance limit 3;

-- @regex("Table Function on ivf_search",true)
explain select * from (
    select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
    from t_projected where g=7 and v is not null and
    l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129)))<=cast('90.5096664428711' as double)
    order by distance limit 3
) page;
-- @sortkey:0
select * from (
    select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
    from t_projected where g=7 and v is not null and
    l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129)))<=cast('90.5096664428711' as double)
    order by distance limit 3
) page;

create table persisted_scores(id int primary key, distance double);
-- @regex("Table Function on ivf_search",true)
explain insert into persisted_scores
select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=7 and v is not null and
l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129)))<=cast('384' as double)
order by distance limit 3;
begin;
insert into persisted_scores
select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=7 and v is not null and
l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129)))<=cast('384' as double)
order by distance limit 3;
commit;
-- @session:id=1{
select p.id, p.distance=l2_distance(t.v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as exact_score
from vector_ivf_multicn_search.persisted_scores p join vector_ivf_multicn_search.t_projected t on p.id=t.id
order by p.distance;
-- @session}

-- The unrounded roots differ, while both public VECF32 scores equal 1.
-- The secondary sort key must therefore choose id 7.
insert into t_projected values
(6, 9, concat('[1', repeat(',0',128), ']')),
(7, 9, concat('[1,0.00034526698300124393', repeat(',0',127), ']'));
select id, l2_distance(v, cast(concat('[0', repeat(',0',128), ']') as vecf32(129))) as distance
from t_projected where g=9 and v is not null order by distance, id desc limit 1;

-- Exercise the physical PK and raw-score slots when the SQL result omits both.
create table t_projected_cover(id int primary key, v vecf32(2) not null, title varchar(24));
insert into t_projected_cover values(1, '[1,1]', 'closest'), (2, '[2,2]', 'other');
create index idx_projected_cover using ivfflat on t_projected_cover(v) lists=1 op_type 'vector_l2_ops' include(title);
-- @regex("Table Function on ivf_search",true)
explain select l2_distance(v, cast('[0,0]' as vecf32(2))) as distance
from t_projected_cover order by distance limit 1;
select l2_distance(v, cast('[0,0]' as vecf32(2))) as distance
from t_projected_cover order by distance limit 1;
select title, l2_distance(v, cast('[0,0]' as vecf32(2))) as distance
from t_projected_cover order by distance limit 1;

drop database vector_ivf_multicn_search;
