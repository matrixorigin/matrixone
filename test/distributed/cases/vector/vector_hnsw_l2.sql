drop database if exists hnsw_l2;
create database hnsw_l2;
use hnsw_l2;
set experimental_hnsw_index = 1;

-- #36312. Validate before the empty and async build shortcuts. A failed rebuild keeps M=2.
create table edges(id bigint primary key, v vecf32(2));
create index ix using hnsw on edges(v) m=1;
create index ix using hnsw on edges(v) m=1 async;
create index ix using hnsw on edges(v) m=2;
alter table edges alter reindex ix hnsw m=1 force_sync;
insert into edges values (1,'[1,0]'),(2,'[2,0]');
alter table edges alter reindex ix hnsw force_sync;
select id from edges order by l2_distance(v,'[1,0]') limit 2;

-- #36314. Two candidates, including an exact match. The far score used to wrap below zero.
create table si(id bigint primary key, v vecint8(33026), marker int default 0);
insert into si(id,v) values (1,cast(concat('[',repeat('-128,',33025),'-128]') as vecint8(33026))),(2,cast(concat('[',repeat('127,',33025),'127]') as vecint8(33026)));
create index ix using hnsw on si(v);
-- @separator:table
-- @regex("Vector Index Scan on ix", true)
explain select id from si order by l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecint8(33026))) limit 1;
select id from si order by l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecint8(33026))) limit 1;
select id from si order by l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecint8(33026))) limit 2 by rank with option 'mode=force';
alter table si alter reindex ix hnsw force_sync;
select id from si order by l2_distance(v,cast(concat('[',repeat('127,',33025),'127]') as vecint8(33026))) limit 2;
select id from (select id, l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecint8(33026))) as d from si order by d limit 2) ranked where d < 0;
begin;
update si set marker=1 where id = (select id from (select id from si order by l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecint8(33026))) limit 1) as nearest);
select id from si where marker=1;
rollback;
begin;
delete from si where id = (select id from (select id from si order by l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecint8(33026))) limit 1) as nearest);
select id from si;
rollback;
create table ui(id bigint primary key, v vecuint8(33026));
insert into ui(id,v) values (1,cast(concat('[',repeat('0,',33025),'0]') as vecuint8(33026))),(2,cast(concat('[',repeat('255,',33025),'255]') as vecuint8(33026)));
create index ix using hnsw on ui(v);
select id from ui order by l2_distance_sq(v,cast(concat('[',repeat('255,',33025),'255]') as vecuint8(33026))) limit 1;
select id from ui order by l2_distance_sq(v,cast(concat('[',repeat('255,',33025),'255]') as vecuint8(33026))) limit 2 by rank with option 'mode=force';
alter table ui alter reindex ix hnsw force_sync;
select id from ui order by l2_distance(v,cast(concat('[',repeat('255,',33025),'255]') as vecuint8(33026))) limit 2;
select id from (select id, l2_distance_sq(v,cast(concat('[',repeat('255,',33025),'255]') as vecuint8(33026))) as d from ui order by d limit 2) ranked where d < 0;
create table q32(id bigint primary key, v vecf32(33026));
insert into q32(id,v) values (1,cast(concat('[',repeat('-128,',33025),'-128]') as vecf32(33026))),(2,cast(concat('[',repeat('127,',33025),'127]') as vecf32(33026)));
create index ix using hnsw on q32(v) quantization 'int8';
select id from q32 order by l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecf32(33026))) limit 1;
select id from q32 order by l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecf32(33026))) limit 2 by rank with option 'mode=force';
alter table q32 alter reindex ix hnsw force_sync;
select id from q32 order by l2_distance(v,cast(concat('[',repeat('127,',33025),'127]') as vecf32(33026))) limit 2;
select id from (select id, l2_distance_sq(v,cast(concat('[',repeat('127,',33025),'127]') as vecf32(33026))) as d from q32 order by d limit 2) ranked where d < 0;
create table q64(id bigint primary key, v vecf64(33026));
insert into q64(id,v) values (1,cast(concat('[',repeat('0,',33025),'0]') as vecf64(33026))),(2,cast(concat('[',repeat('255,',33025),'255]') as vecf64(33026)));
create index ix using hnsw on q64(v) quantization 'uint8';
select id from q64 order by l2_distance_sq(v,cast(concat('[',repeat('255,',33025),'255]') as vecf64(33026))) limit 1;
select id from q64 order by l2_distance_sq(v,cast(concat('[',repeat('255,',33025),'255]') as vecf64(33026))) limit 2 by rank with option 'mode=force';
alter table q64 alter reindex ix hnsw force_sync;
select id from q64 order by l2_distance(v,cast(concat('[',repeat('255,',33025),'255]') as vecf64(33026))) limit 2;
select id from (select id, l2_distance_sq(v,cast(concat('[',repeat('255,',33025),'255]') as vecf64(33026))) as d from q64 order by d limit 2) ranked where d < 0;

-- #36310. Rounding the partial F16 sum used to put row 1 below the filter threshold.
create table half_l2(id bigint primary key, v vecf16(512));
insert into half_l2 values (1,cast(concat('[',repeat('0.99609375,',511),'0.99609375]') as vecf16(512))),(2,cast(concat('[',repeat('1,',508),'0.078125,0,0,0]') as vecf16(512)));
create index ix using hnsw on half_l2(v);
-- @separator:table
-- @regex("Vector Index Scan on ix", true)
explain select id from half_l2 order by l2_distance_sq(v,cast(concat('[',repeat('0,',511),'0]') as vecf16(512))) limit 1;
select id from half_l2 order by l2_distance_sq(v,cast(concat('[',repeat('0,',511),'0]') as vecf16(512))) limit 1;
select id from half_l2 order by l2_distance_sq(v,cast(concat('[',repeat('0,',511),'0]') as vecf16(512))) limit 1 by rank with option 'mode=force';
alter table half_l2 alter reindex ix hnsw force_sync;
select id from (select id, l2_distance_sq(v,cast(concat('[',repeat('0,',511),'0]') as vecf16(512))) as d from half_l2 order by d limit 1) ranked where d < 508.005;
select id from half_l2 order by l2_distance_sq(v,cast(concat('[',repeat('0,',511),'0]') as vecf16(512))) limit 2;
set experimental_hnsw_index = 0;
drop database hnsw_l2;
