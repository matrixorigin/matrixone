drop database if exists ivf_post_l2_bound;
create database ivf_post_l2_bound;
use ivf_post_l2_bound;
create table docs(id bigint primary key, g int, v vecf32(2));
-- Train two well-separated lists. Rows 6 and 263 belong to different lists.
insert into docs select result, 0, if(result<=128,'[3,0]','[101,0]') from generate_series(7,262) gs;
insert into docs values (1,0,'[0.25,0]'),(2,7,'[0.5,0]'),(3,7,'[1,1]'),(4,7,'[1,2]'),(5,7,'[2.5,0]'),(6,8,'[3.5,0]'),(263,8,'[60,0]');
create index iv using ivfflat on docs(v) lists=2 op_type 'vector_l2_ops' quantization 'float32' kmeans_train_percent=100;

-- SQL rounds sqrt(2) down. The sort distance must qualify and project with the
-- same precision, and a projected distance to a different probe is independent.
select id, d=l2_distance(cast(if(id=2,'[0.5,0]','[1,1]') as vecf32(2)),'[0,0]') as exact,
       other=if(id=2,0.5,1) as other_exact
from (select id, l2_distance(v,'[0,0]') as d, l2_distance(v,'[1,0]') as other
      from docs where g=7 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double)
      order by d limit 4 by rank with option 'mode=post', 'nprobe=1') p
order by id;
-- The same rounded score can qualify and project from an index-only page.
select id, d=l2_distance(cast('[1,1]' as vecf32(2)),'[0,0]') as exact
from (select id, l2_distance(v,'[0,0]') as d
      from docs where l2_distance(v,'[0,0]')<=cast('1.41421353816986083984375' as double)
      order by d limit 1 offset 2 by rank with option 'mode=post', 'nprobe=1') p;
-- A strict bound at the rounded score excludes row 3. SQL rounds sqrt(5) up.
select id from docs where g=7 and l2_distance(v,'[0,0]')<cast('1.41421353816986083984375' as double)
order by l2_distance(v,'[0,0]') limit 4 by rank with option 'mode=post', 'nprobe=1';
select id from docs where g=7 and l2_distance(v,'[0,0]')<=cast('2.23606799' as double)
order by l2_distance(v,'[0,0]') limit 4 by rank with option 'mode=post', 'nprobe=1';
-- Row 1 fails the business predicate. Offset and limit count qualifying rows.
select id from docs where g=7 and l2_distance(v,'[0,0]')<=cast('3.5' as double)
order by l2_distance(v,'[0,0]') limit 2 offset 1 by rank with option 'mode=post', 'nprobe=1';
-- Large windows retain the original qualifying page after OFFSET.
select id from docs where g=7 and l2_distance(v,'[0,0]')<=cast('3.5' as double)
order by l2_distance(v,'[0,0]') limit 151 offset 1 by rank with option 'mode=post', 'nprobe=1';
-- The nearest list has row 6. Searching both lists finds the closer row 263.
select id from docs where g=8 and l2_distance(v,'[50,0]')<=cast('50' as double)
order by l2_distance(v,'[50,0]') limit 1 by rank with option 'mode=post', 'nprobe=1';
select id from docs where g=8 and l2_distance(v,'[50,0]')<=cast('50' as double)
order by l2_distance(v,'[50,0]') limit 1 by rank with option 'mode=post', 'nprobe=2';
-- The ordinary filtered query uses the session probe budget and SQL F32 distance.
drop index iv on docs;
create index iv using ivfflat on docs(v) lists=2 op_type 'vector_l2_ops' kmeans_train_percent=100;
select id from (
    select id, g, l2_distance(v,'[0,0]') as d from docs where v is not null
) p where g=7 and d<=cast('1.41421355' as double) order by d limit 4;
select id from (
    select id, g, l2_distance(v,'[0,0]') as d from docs where v is not null
) p where g=7 and d<cast('1.41421353816986083984375' as double) order by d limit 4;
-- #36775: implicit F32 POST keeps IVF search. CPU lifts the bound, GPU retains DistRange.
-- The embedded test checks the exact plan for each build. Score precision below targets the CPU BVT suite.
-- @regex("Table Function on ivf_search",true)
-- @regex("_ivf_f32_l2_score|DistRange:",true)
explain select id, l2_distance(v,'[0,0]') as d from docs where g=7 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double) order by d limit 4 by rank with option 'mode=post', 'nprobe=1';
select id, d=l2_distance(cast(if(id=2,'[0.5,0]','[1,1]') as vecf32(2)),'[0,0]') as exact from (select id, l2_distance(v,'[0,0]') as d from docs where g=7 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double) order by d limit 4 by rank with option 'mode=post', 'nprobe=1') p order by id;
select id from docs where g=7 and l2_distance(v,'[0,0]')<cast('1.41421353816986083984375' as double) order by l2_distance(v,'[0,0]') limit 4 by rank with option 'mode=post', 'nprobe=1';
-- Non-lifted bounded mode=post (large budget) must also project SQL F32-rounded distance.
select id, d=l2_distance(cast(if(id=2,'[0.5,0]','[1,1]') as vecf32(2)),'[0,0]') as exact from (select id, l2_distance(v,'[0,0]') as d from docs where g=7 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double) order by d limit 151 by rank with option 'mode=post', 'nprobe=1') p order by id;
-- Explicit mode=post ignores INCLUDE columns and keeps the same build-specific bound handling.
drop index iv on docs;
create index iv using ivfflat on docs(v) lists=2 op_type 'vector_l2_ops' include(g) kmeans_train_percent=100;
-- @regex("Table Function on ivf_search",true)
-- @regex("_ivf_f32_l2_score|DistRange:",true)
explain select id, l2_distance(v,'[0,0]') as d from docs where g=7 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double) order by d limit 4 by rank with option 'mode=post', 'nprobe=1';
select id, d=l2_distance(cast(if(id=2,'[0.5,0]','[1,1]') as vecf32(2)),'[0,0]') as exact from (select id, l2_distance(v,'[0,0]') as d from docs where g=7 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double) order by d limit 4 by rank with option 'mode=post', 'nprobe=1') p order by id;
drop database ivf_post_l2_bound;
