-- #36309: finite HNSW cosine scores stay in [0,2], including native-index self-search.
-- The forced exact path is the independent result control; EXPLAIN proves which path runs.
drop database if exists issue_36309_hnsw_cosine_bounds;
create database issue_36309_hnsw_cosine_bounds;
use issue_36309_hnsw_cosine_bounds;
set experimental_hnsw_index=1;

create table single_32(id bigint primary key,v vecf32(2));
insert into single_32 values (1,normalize_l2(cast('[1,2]' as vecf32(2))));
create index ix_32 using hnsw on single_32(v) op_type 'vector_cosine_ops';
-- vecf32, before_sync: native HNSW and forced exact search keep the cosine domain.
-- @separator:table
-- @regex("Vector Index Scan on ix_32 \[cosine_distance\]", true)
explain select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1;
-- @separator:table
-- @regex("Vector Index Scan on", false)
explain select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1 by rank with option 'mode=force';
select id,(d=0) as default_self_zero,(d>=0 and d<=2) as default_in_domain from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1) u;
select count(*) as default_d_ge_0 from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1) u where d>=0;
select (sqrt(d)=0) as default_sqrt_zero from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1) u;
select count(*) as default_equality_join from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1) u join single_32 t on u.id=t.id and u.d=cosine_distance(t.v,t.v);
select id,(d=0) as force_self_zero,(d>=0 and d<=2) as force_in_domain from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1 by rank with option 'mode=force') u;
select count(*) as force_d_ge_0 from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1 by rank with option 'mode=force') u where d>=0;
select (sqrt(d)=0) as force_sqrt_zero from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1 by rank with option 'mode=force') u;

alter table single_32 alter reindex ix_32 hnsw force_sync;
-- vecf32, after_sync: native HNSW and forced exact search keep the cosine domain.
-- @separator:table
-- @regex("Vector Index Scan on ix_32 \[cosine_distance\]", true)
explain select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1;
-- @separator:table
-- @regex("Vector Index Scan on", false)
explain select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1 by rank with option 'mode=force';
select id,(d=0) as default_self_zero,(d>=0 and d<=2) as default_in_domain from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1) u;
select count(*) as default_d_ge_0 from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1) u where d>=0;
select (sqrt(d)=0) as default_sqrt_zero from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1) u;
select count(*) as default_equality_join from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1) u join single_32 t on u.id=t.id and u.d=cosine_distance(t.v,t.v);
select id,(d=0) as force_self_zero,(d>=0 and d<=2) as force_in_domain from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1 by rank with option 'mode=force') u;
select count(*) as force_d_ge_0 from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1 by rank with option 'mode=force') u where d>=0;
select (sqrt(d)=0) as force_sqrt_zero from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf32(2)))) as d from single_32 order by d limit 1 by rank with option 'mode=force') u;

create table single_64(id bigint primary key,v vecf64(2));
insert into single_64 values (1,normalize_l2(cast('[1,2]' as vecf64(2))));
create index ix_64 using hnsw on single_64(v) op_type 'vector_cosine_ops';
-- vecf64, before_sync: native HNSW and forced exact search keep the cosine domain.
-- @separator:table
-- @regex("Vector Index Scan on ix_64 \[cosine_distance\]", true)
explain select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1;
-- @separator:table
-- @regex("Vector Index Scan on", false)
explain select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1 by rank with option 'mode=force';
select id,(d=0) as default_self_zero,(d>=0 and d<=2) as default_in_domain from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1) u;
select count(*) as default_d_ge_0 from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1) u where d>=0;
select (sqrt(d)=0) as default_sqrt_zero from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1) u;
select count(*) as default_equality_join from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1) u join single_64 t on u.id=t.id and u.d=cosine_distance(t.v,t.v);
select id,(d=0) as force_self_zero,(d>=0 and d<=2) as force_in_domain from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1 by rank with option 'mode=force') u;
select count(*) as force_d_ge_0 from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1 by rank with option 'mode=force') u where d>=0;
select (sqrt(d)=0) as force_sqrt_zero from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1 by rank with option 'mode=force') u;

alter table single_64 alter reindex ix_64 hnsw force_sync;
-- vecf64, after_sync: native HNSW and forced exact search keep the cosine domain.
-- @separator:table
-- @regex("Vector Index Scan on ix_64 \[cosine_distance\]", true)
explain select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1;
-- @separator:table
-- @regex("Vector Index Scan on", false)
explain select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1 by rank with option 'mode=force';
select id,(d=0) as default_self_zero,(d>=0 and d<=2) as default_in_domain from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1) u;
select count(*) as default_d_ge_0 from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1) u where d>=0;
select (sqrt(d)=0) as default_sqrt_zero from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1) u;
select count(*) as default_equality_join from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1) u join single_64 t on u.id=t.id and u.d=cosine_distance(t.v,t.v);
select id,(d=0) as force_self_zero,(d>=0 and d<=2) as force_in_domain from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1 by rank with option 'mode=force') u;
select count(*) as force_d_ge_0 from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1 by rank with option 'mode=force') u where d>=0;
select (sqrt(d)=0) as force_sqrt_zero from (select id,cosine_distance(v,normalize_l2(cast('[1,2]' as vecf64(2)))) as d from single_64 order by d limit 1 by rank with option 'mode=force') u;

create table three_rows(id bigint primary key,v vecf32(2));
insert into three_rows values (1,'[0.6891381,0.72463]'),(2,'[1,0]'),(3,'[0,1]');
create index ix_three using hnsw on three_rows(v) op_type 'vector_cosine_ops';
-- Three-row issue fixture, before_sync: every native mode retains the same rows as force.
-- @separator:table
-- @regex("Vector Index Scan on ix_three \[cosine_distance\]", true)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3;
select count(*) as default_n,sum(id) as default_id_sum,round(min(d),6) as default_min_d,round(max(d),6) as default_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1) u where d>=0;
select count(*) as default_n,sum(id) as default_id_sum,round(min(d),6) as default_min_d,round(max(d),6) as default_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3) u where d>=0;

-- @separator:table
-- @regex("Vector Index Scan on ix_three \[cosine_distance\]", true)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=auto';
select count(*) as auto_n,sum(id) as auto_id_sum,round(min(d),6) as auto_min_d,round(max(d),6) as auto_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1 by rank with option 'mode=auto') u where d>=0;
select count(*) as auto_n,sum(id) as auto_id_sum,round(min(d),6) as auto_min_d,round(max(d),6) as auto_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=auto') u where d>=0;

-- @separator:table
-- @regex("Vector Index Scan on ix_three \[cosine_distance\]", true)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=pre';
select count(*) as pre_n,sum(id) as pre_id_sum,round(min(d),6) as pre_min_d,round(max(d),6) as pre_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1 by rank with option 'mode=pre') u where d>=0;
select count(*) as pre_n,sum(id) as pre_id_sum,round(min(d),6) as pre_min_d,round(max(d),6) as pre_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=pre') u where d>=0;

-- @separator:table
-- @regex("Vector Index Scan on ix_three \[cosine_distance\]", true)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=iterative';
select count(*) as iterative_n,sum(id) as iterative_id_sum,round(min(d),6) as iterative_min_d,round(max(d),6) as iterative_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1 by rank with option 'mode=iterative') u where d>=0;
select count(*) as iterative_n,sum(id) as iterative_id_sum,round(min(d),6) as iterative_min_d,round(max(d),6) as iterative_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=iterative') u where d>=0;

-- @separator:table
-- @regex("Vector Index Scan on", false)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=force';
select count(*) as force_n,sum(id) as force_id_sum,round(min(d),6) as force_min_d,round(max(d),6) as force_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1 by rank with option 'mode=force') u where d>=0;
select count(*) as force_n,sum(id) as force_id_sum,round(min(d),6) as force_min_d,round(max(d),6) as force_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=force') u where d>=0;

alter table three_rows alter reindex ix_three hnsw force_sync;
-- Three-row issue fixture, after_sync: every native mode retains the same rows as force.
-- @separator:table
-- @regex("Vector Index Scan on ix_three \[cosine_distance\]", true)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3;
select count(*) as default_n,sum(id) as default_id_sum,round(min(d),6) as default_min_d,round(max(d),6) as default_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1) u where d>=0;
select count(*) as default_n,sum(id) as default_id_sum,round(min(d),6) as default_min_d,round(max(d),6) as default_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3) u where d>=0;

-- @separator:table
-- @regex("Vector Index Scan on ix_three \[cosine_distance\]", true)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=auto';
select count(*) as auto_n,sum(id) as auto_id_sum,round(min(d),6) as auto_min_d,round(max(d),6) as auto_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1 by rank with option 'mode=auto') u where d>=0;
select count(*) as auto_n,sum(id) as auto_id_sum,round(min(d),6) as auto_min_d,round(max(d),6) as auto_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=auto') u where d>=0;

-- @separator:table
-- @regex("Vector Index Scan on ix_three \[cosine_distance\]", true)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=pre';
select count(*) as pre_n,sum(id) as pre_id_sum,round(min(d),6) as pre_min_d,round(max(d),6) as pre_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1 by rank with option 'mode=pre') u where d>=0;
select count(*) as pre_n,sum(id) as pre_id_sum,round(min(d),6) as pre_min_d,round(max(d),6) as pre_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=pre') u where d>=0;

-- @separator:table
-- @regex("Vector Index Scan on ix_three \[cosine_distance\]", true)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=iterative';
select count(*) as iterative_n,sum(id) as iterative_id_sum,round(min(d),6) as iterative_min_d,round(max(d),6) as iterative_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1 by rank with option 'mode=iterative') u where d>=0;
select count(*) as iterative_n,sum(id) as iterative_id_sum,round(min(d),6) as iterative_min_d,round(max(d),6) as iterative_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=iterative') u where d>=0;

-- @separator:table
-- @regex("Vector Index Scan on", false)
explain select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=force';
select count(*) as force_n,sum(id) as force_id_sum,round(min(d),6) as force_min_d,round(max(d),6) as force_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 1 by rank with option 'mode=force') u where d>=0;
select count(*) as force_n,sum(id) as force_id_sum,round(min(d),6) as force_min_d,round(max(d),6) as force_max_d from (select id,cosine_distance(v,cast('[0.6891381,0.72463]' as vecf32(2))) as d from three_rows order by d limit 3 by rank with option 'mode=force') u where d>=0;

set experimental_hnsw_index=0;
drop database issue_36309_hnsw_cosine_bounds;
