drop database if exists hnsw_integer_topk;
create database hnsw_integer_topk;
use hnsw_integer_topk;
set experimental_hnsw_index = 1;

-- #36316. The alternating row wins by 255 despite the smaller terms coming last in each pair.
create table ip(id bigint primary key, v vecuint8(8192));
insert into ip values (1, cast(concat('[',repeat('255,1,',4095),'255,1]') as vecuint8(8192))), (2, cast(concat('[254,',repeat('255,',4095),repeat('1,',4095),'1]') as vecuint8(8192)));
create index ix using hnsw on ip(v) op_type 'vector_ip_ops';
-- @separator:table
-- @regex("Vector Index Scan on ix", true)
explain select id, inner_product(v,cast(concat('[',repeat('255,',8191),'255]') as vecuint8(8192))) as d from ip order by d limit 2;
select id from ip order by inner_product(v,cast(concat('[',repeat('255,',8191),'255]') as vecuint8(8192))) limit 1;
select id from ip order by inner_product(v,cast(concat('[',repeat('255,',8191),'255]') as vecuint8(8192))) limit 2 by rank with option 'mode=force';
select id from (select id, inner_product(v,cast(concat('[',repeat('255,',8191),'255]') as vecuint8(8192))) as d from ip order by d limit 2) r where d = -267386880;
alter table ip alter reindex ix hnsw force_sync;
select id from ip order by inner_product(v,cast(concat('[',repeat('255,',8191),'255]') as vecuint8(8192))) limit 2;

-- #36418. The high integer scores differ by one. Test selection before
-- truncation, then retain all candidates and filter on the exact score.
create table wide_ip(id bigint primary key, v vecuint8(2048));
insert into wide_ip values (3,cast(concat('[',repeat('255,',2047),'1]') as vecuint8(2048))), (-1,cast(concat('[',repeat('255,',2047),'3]') as vecuint8(2048))), (2,cast(concat('[',repeat('255,',2047),'2]') as vecuint8(2048))), (4,cast(concat('[',repeat('255,',2047),'0]') as vecuint8(2048)));
create index ix using hnsw on wide_ip(v) op_type 'vector_ip_ops';
-- @separator:table
-- @regex("Vector Index Scan on ix", true)
explain select id from wide_ip order by inner_product(v,cast(concat('[',repeat('255,',2047),'1]') as vecuint8(2048))) limit 2;
select id from wide_ip order by inner_product(v,cast(concat('[',repeat('255,',2047),'1]') as vecuint8(2048))) limit 2;
select id from (select id, inner_product(v,cast(concat('[',repeat('255,',2047),'1]') as vecuint8(2048))) as d from wide_ip order by d limit 4) r where d = -133106178;
alter table wide_ip alter reindex ix hnsw force_sync;
select id from (select id, inner_product(v,cast(concat('[',repeat('255,',2047),'1]') as vecuint8(2048))) as d from wide_ip order by d limit 4) r where d = -133106177;

-- #36425. The four exact squared distances all round to the same float.
create table wide_l2(id bigint primary key, v vecuint8(8192));
insert into wide_l2 values (3,cast(concat('[',repeat('255,',8191),'3]') as vecuint8(8192))), (2,cast(concat('[',repeat('255,',8191),'2]') as vecuint8(8192))), (1,cast(concat('[',repeat('255,',8191),'1]') as vecuint8(8192))), (0,cast(concat('[',repeat('255,',8191),'0]') as vecuint8(8192)));
create index ix using hnsw on wide_l2(v) op_type 'vector_l2_ops';
-- @separator:table
-- @regex("Vector Index Scan on ix", true)
explain select id from wide_l2 order by l2_distance_sq(v,cast(concat('[',repeat('0,',8191),'0]') as vecuint8(8192))) limit 2;
select id from wide_l2 order by l2_distance_sq(v,cast(concat('[',repeat('0,',8191),'0]') as vecuint8(8192))) limit 2;
select id from (select id, l2_distance_sq(v,cast(concat('[',repeat('0,',8191),'0]') as vecuint8(8192))) as d from wide_l2 order by d limit 4) r where d = 532619775;
alter table wide_l2 alter reindex ix hnsw force_sync;
select id from (select id, l2_distance_sq(v,cast(concat('[',repeat('0,',8191),'0]') as vecuint8(8192))) as d from wide_l2 order by d limit 4) r where d = 532619779;

-- Even where the squared distance is exact, sqrt(2) must stay in DOUBLE.
create table short_l2(id bigint primary key, v vecint8(2));
insert into short_l2 values (1,'[1,-1]'), (2,'[2,1]');
create index ix using hnsw on short_l2(v) op_type 'vector_l2_ops';
select id from (select id, l2_distance(v,cast('[0,0]' as vecint8(2))) as d from short_l2 order by d limit 2) r where d > 1.41421355 and d < 1.41421357;

-- #36315. Only the self-match has zero cosine distance, for both byte types.
create table cu(id bigint primary key, v vecuint8(2));
insert into cu values (1,'[254,250]'), (2,'[255,251]');
create index ix using hnsw on cu(v) op_type 'vector_cosine_ops';
-- @separator:table
-- @regex("Vector Index Scan on ix", true)
explain select id, cosine_distance(v,cast('[255,251]' as vecuint8(2))) as d from cu order by d limit 2;
select id from cu order by cosine_distance(v,cast('[255,251]' as vecuint8(2))) limit 1;
select id from cu order by cosine_distance(v,cast('[255,251]' as vecuint8(2))) limit 2 by rank with option 'mode=force';
select id from (select id, cosine_distance(v,cast('[255,251]' as vecuint8(2))) as d from cu order by d limit 2) r where d > 0;
alter table cu alter reindex ix hnsw force_sync;
select id from cu order by cosine_distance(v,cast('[255,251]' as vecuint8(2))) limit 2;

create table ci(id bigint primary key, v vecint8(2));
insert into ci values (1,'[126,3]'), (2,'[127,3]');
create index ix using hnsw on ci(v) op_type 'vector_cosine_ops';
-- @separator:table
-- @regex("Vector Index Scan on ix", true)
explain select id, cosine_distance(v,cast('[127,3]' as vecint8(2))) as d from ci order by d limit 2;
select id from ci order by cosine_distance(v,cast('[127,3]' as vecint8(2))) limit 1;
select id from ci order by cosine_distance(v,cast('[127,3]' as vecint8(2))) limit 2 by rank with option 'mode=force';
select id from (select id, cosine_distance(v,cast('[127,3]' as vecint8(2))) as d from ci order by d limit 2) r where d > 0;
alter table ci alter reindex ix hnsw force_sync;
select id from ci order by cosine_distance(v,cast('[127,3]' as vecint8(2))) limit 2;

set experimental_hnsw_index = 0;
drop database hnsw_integer_topk;
