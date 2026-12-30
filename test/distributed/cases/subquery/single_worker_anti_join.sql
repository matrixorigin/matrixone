drop database if exists single_worker_anti_join;
create database single_worker_anti_join;
use single_worker_anti_join;
create table fact (id bigint primary key, bucket int not null, amount bigint not null, dim_id int not null);
create table dimension (dim_key int primary key);
insert into dimension select result from generate_series(1, 16384) g;
insert into fact select result, result % 4, 10 * result, 1 + (result - 1) % 16384 from generate_series(1, 32768) g;
-- Persist multiple scan blocks so one AP worker can run parallel connectors.
-- @separator:table
select mo_ctl('dn','flush','single_worker_anti_join.fact');
-- @separator:table
select mo_ctl('dn','flush','single_worker_anti_join.dimension');
create view v1 as
select f.id, f.bucket, f.amount from fact f join dimension d on f.dim_id = d.dim_key where f.bucket < 3;
create view v2 as select id, bucket, amount from v1;

set @saved_optimizer_hints = @@optimizer_hints;
set @saved_query_max_workers = @@query_max_workers;
set session query_max_workers = 1;
set session optimizer_hints = 'execType=2';

-- Compare all unmatched rows, including multiplicity, after inline and nested view expansion.
-- @sortkey:0
select a.id, a.bucket, a.amount
from (select f.id, f.bucket, f.amount from fact f join dimension d on f.dim_id = d.dim_key where f.bucket < 3) a
left join (select f.id, f.bucket, f.amount from fact f join dimension d on f.dim_id = d.dim_key where f.bucket < 3) b
on a.id = b.id and b.id between 9 and 32768
where a.id between 1 and 24576 and b.id is null;
-- @sortkey:0
select a.id, a.bucket, a.amount
from v2 a left join v2 b on a.id = b.id and b.id between 9 and 32768
where a.id between 1 and 24576 and b.id is null;

-- Of the first 11999 ids, 8999 survive the bucket filter and the anti join.
select distinct a.bucket from v2 a
where a.id between 1 and 24576 and not exists (select 1 from v2 b where b.id = a.id and b.id between 12000 and 32768)
order by a.bucket;
select a.bucket, count(*), sum(a.id) from v2 a
where a.id between 1 and 24576 and not exists (select 1 from v2 b where b.id = a.id and b.id between 12000 and 32768)
group by a.bucket order by a.bucket;
select a.id from v2 a
where a.id between 1 and 24576 and not exists (select 1 from v2 b where b.id = a.id and b.id between 12000 and 32768)
order by a.id desc limit 10;
select a.id from v2 a
where a.id between 1 and 24576 and not exists (select 1 from v2 b where b.id = a.id and b.id between 12000 and 32768)
order by a.id limit 10 offset 8190;

set session optimizer_hints = @saved_optimizer_hints;
set session query_max_workers = @saved_query_max_workers;
drop database single_worker_anti_join;
