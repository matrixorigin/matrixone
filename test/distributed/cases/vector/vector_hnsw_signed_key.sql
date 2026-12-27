-- #36285: BIGINT -1 must not disappear as a native free slot.
drop database if exists hnsw_signed_key;
create database hnsw_signed_key;
use hnsw_signed_key;
set experimental_hnsw_index = 1;
create table t(id bigint primary key, v vecf32(2));
insert into t values (-1,'[3,4]');
create index ix using hnsw on t(v) op_type 'vector_l2_ops';
select id from t order by l2_distance(v,'[3,4]') limit 1 by rank with option 'mode=auto';
select id from t where id = -1 order by l2_distance(v,'[3,4]') limit 1 by rank with option 'mode=auto';
select id from t order by l2_distance(v,'[3,4]') limit 1 by rank with option 'mode=force';
alter table t alter reindex ix hnsw force_sync;
select id from t order by l2_distance(v,'[3,4]') limit 1 by rank with option 'mode=auto';
-- A real 0 must not match the logical -1, or vice versa.
create table u(id bigint primary key, v vecf32(2));
insert into u values (-1,'[1,0]'),(-2,'[0,1]'),(0,'[-1,0]');
create index ix using hnsw on u(v) op_type 'vector_l2_ops';
select id from u order by l2_distance(v,'[1,0]') limit 1 by rank with option 'mode=auto';
select id from u order by l2_distance(v,'[1,0]') limit 3 by rank with option 'mode=auto';
select id from u order by l2_distance(v,'[1,0]') limit 3 by rank with option 'mode=force';
select id from u where id = 0 order by l2_distance(v,'[1,0]') limit 1 by rank with option 'mode=pre';
select id from u where id = -1 order by l2_distance(v,'[1,0]') limit 1 by rank with option 'mode=iterative';
alter table u alter reindex ix hnsw;
alter table u alter reindex ix hnsw force_sync;
select id from u order by l2_distance(v,'[1,0]') limit 3 by rank with option 'mode=auto';
set experimental_hnsw_index = 0;
drop database hnsw_signed_key;
