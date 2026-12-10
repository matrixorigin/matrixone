drop database if exists correlated_aggregate_input;
create database correlated_aggregate_input;
use correlated_aggregate_input;
-- d is unique on k; dup repeats every key twice. f.k is NULL for some rows and
-- has keys without a d row.
create table d (k int primary key, brand varchar(10), size int);
create table dup (k int, brand varchar(10));
create table f (id int primary key, k int, q int, v int, mode varchar(10));
insert into d select result, concat('B', result % 64), result % 7 from generate_series(1, 1024) g;
insert into dup select k, brand from d union all select k, brand from d;
insert into f select result, case when result % 97 = 0 then null else result % 1100 + 1 end, result % 47, result % 997, case when result % 3 = 0 then 'AIR' else 'RAIL' end from generate_series(1, 65536) g;
analyze table d;
analyze table dup;
analyze table f;

-- The aggregate reads the rows the outer query reads: f is computed once.
-- @regex("Sink Scan", true)
explain select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and q < (select 0.8 * avg(q) from f where f.k = d.k);
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and q < (select 0.8 * avg(q) from f where f.k = d.k);
-- The query returns both keys; X stores d.k apart from f.k.
-- @regex("Sink Scan", true)
explain select d.k, f.k, v from f, d where d.k = f.k and brand = 'B0' and q < (select 0.8 * avg(q) from f where f.k = d.k) order by v desc, d.k limit 5;
select d.k, f.k, v from f, d where d.k = f.k and brand = 'B0' and q < (select 0.8 * avg(q) from f where f.k = d.k) order by v desc, d.k limit 5;
-- @regex("Sink Scan", true)
explain select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and mode = 'AIR' and q < (select 0.8 * avg(q) from f where f.k = d.k and mode = 'AIR');
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and mode = 'AIR' and q < (select 0.8 * avg(q) from f where f.k = d.k and mode = 'AIR');
-- @regex("Sink Scan", true)
explain select size, count(*), sum(v) from f, d where f.k = d.k and brand = 'B0' and v * 5 > (select sum(v) / count(*) from f where d.k = f.k) group by size order by size;
select size, count(*), sum(v) from f, d where f.k = d.k and brand = 'B0' and v * 5 > (select sum(v) / count(*) from f where d.k = f.k) group by size order by size;
-- @regex("Sink Scan", true)
explain select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and q < (select avg(q) * size / 4 from f where f.k = d.k);
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and q < (select avg(q) * size / 4 from f where f.k = d.k);

-- Each query below breaks one premise of the rewrite. Sharing would give the
-- aggregate different groups, so f is read twice.
-- @regex("Sink Scan", false)
explain select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and mode = 'AIR' and q < (select 0.8 * avg(q) from f where f.k = d.k);
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and mode = 'AIR' and q < (select 0.8 * avg(q) from f where f.k = d.k);
-- @regex("Sink Scan", false)
explain select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and q < (select 0.8 * avg(q) from f where f.k = d.k and mode = 'AIR');
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and q < (select 0.8 * avg(q) from f where f.k = d.k and mode = 'AIR');
-- @regex("Sink Scan", false)
explain select sum(v), count(*) from f, dup where dup.k = f.k and brand = 'B0' and q * 30 < (select sum(q) from f where f.k = dup.k);
select sum(v), count(*) from f, dup where dup.k = f.k and brand = 'B0' and q * 30 < (select sum(q) from f where f.k = dup.k);
-- @regex("Sink Scan", false)
explain select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and size > q % 7 and q < (select 0.8 * avg(q) from f where f.k = d.k);
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and size > q % 7 and q < (select 0.8 * avg(q) from f where f.k = d.k);

-- The same answers without the rewrite.
set optimizer_hints = 'sharedComputation=1';
select d.k, f.k, v from f, d where d.k = f.k and brand = 'B0' and q < (select 0.8 * avg(q) from f where f.k = d.k) order by v desc, d.k limit 5;
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and q < (select 0.8 * avg(q) from f where f.k = d.k);
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and mode = 'AIR' and q < (select 0.8 * avg(q) from f where f.k = d.k and mode = 'AIR');
select size, count(*), sum(v) from f, d where f.k = d.k and brand = 'B0' and v * 5 > (select sum(v) / count(*) from f where d.k = f.k) group by size order by size;
select sum(v), count(*) from f, d where d.k = f.k and brand = 'B0' and q < (select avg(q) * size / 4 from f where f.k = d.k);
set optimizer_hints = '';
drop database correlated_aggregate_input;
