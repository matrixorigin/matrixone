-- Several workers read one shared CTE: every row must reach each reference once.
drop database if exists cte_parallel_readers;
create database cte_parallel_readers;
use cte_parallel_readers;
create table t (id int primary key, k int, v int, s varchar(60));
insert into t select result, result % 1000, result % 97, concat('value ', result % 5000, ' ', repeat('x', result % 40)) from generate_series(1, 1000000) g;
-- @ignore:6,7,8,10
analyze table t;

-- @regex("Sink Scan", true)
explain with x as (select id, k, v, s from t where v < 90) select count(*), sum(a.id), sum(b.c) from x a join (select k, count(*) c from x group by k) b on a.k = b.k;
-- Both references are read by several workers: only a Sink Scan pipeline is a Merge scope.
-- @regex("(?s)Magic: Merge, mcpu: ([2-9]|[1-9][0-9]+),.*Magic: Merge, mcpu: ([2-9]|[1-9][0-9]+),", true)
explain phyplan with x as (select id, k, v, s from t where v < 90) select count(*), sum(a.id), sum(b.c) from x a join (select k, count(*) c from x group by k) b on a.k = b.k;
with x as (select id, k, v, s from t where v < 90) select count(*), sum(a.id), sum(b.c) from x a join (select k, count(*) c from x group by k) b on a.k = b.k;
-- One reference filters, sorts and keeps long strings; the other is the hash side.
with x as (select id, k, v, s from t where v < 90) select a.id, a.s, b.m from x a join (select k, max(v) m from x group by k) b on a.k = b.k and a.v = b.m order by a.s desc, a.id limit 3;
-- The LIMIT stops its readers long before the last row.
with x as (select id, k, v, s from t where v < 90) select count(*) from (select id from x limit 10) a, (select count(*) c from x) b where b.c > 10;
-- Three references, one below an anti join.
with x as (select id, k, v, s from t where v < 90) select count(*) from x a where a.v = (select max(v) from x) and not exists (select 1 from x c where c.id = a.id + 97);
with x as (select k, v, count(*) c from t group by k, v) select count(*), sum(a.c), min(b.c), max(b.c) from x a join x b on a.k = b.k and a.v = b.v;
-- The build row matches nothing, so it appears once, not once for each reader. UUID() is there to share the CTE.
-- @regex("Sink Scan", true)
explain with x as (select id, uuid() u from t where v < 90) select count(*), count(a.id), count(b.m) from x a full outer join (select min(id) m from x) b on a.id < b.m;
with x as (select id, uuid() u from t where v < 90) select count(*), count(a.id), count(b.m), max(a.w) from (select id, sum(id) over () w from x) a full outer join (select min(id) m from x) b on a.id < b.m;
with x as (select id, uuid() u from t where v < 90) select count(*), count(a.id), count(b.m) from (select id, count(*) c from x group by id) a full outer join (select min(id) m from x) b on a.id < b.m;
with x as (select id, uuid() u from t where v < 90) select count(*), count(a.id), count(b.m) from x a full outer join (select min(id) m from x) b on a.id < b.m;
-- UUID() is there to share the CTE in a prepared statement too.
prepare p from 'with x as (select id, k, uuid() u from t where v < ?) select count(*), sum(a.id), sum(b.c) from x a join (select k, count(*) c from x group by k) b on a.k = b.k';
set @v = 90;
execute p using @v;
execute p using @v;
set @v = 3;
execute p using @v;
deallocate prepare p;
-- An error while the shared rows are computed reaches the client, and the next statement works.
-- @regex("Sink Scan", true)
explain with x as (select id, uuid() u, cast(if(id = 900000, 'x12', '12') as bigint) n from t) select count(*), sum(a.n), max(b.n) from x a join x b on a.id = b.id;
with x as (select id, uuid() u, cast(if(id = 900000, 'x12', '12') as bigint) n from t) select count(*), sum(a.n), max(b.n) from x a join x b on a.id = b.id;
with x as (select id, k, v, s from t where v < 90) select count(*), sum(a.id), sum(b.c) from x a join (select k, count(*) c from x group by k) b on a.k = b.k;

-- The same answers when each reference computes its own rows.
set optimizer_hints = 'sharedComputation=1';
with x as (select id, k, v, s from t where v < 90) select count(*), sum(a.id), sum(b.c) from x a join (select k, count(*) c from x group by k) b on a.k = b.k;
with x as (select id, k, v, s from t where v < 90) select a.id, a.s, b.m from x a join (select k, max(v) m from x group by k) b on a.k = b.k and a.v = b.m order by a.s desc, a.id limit 3;
with x as (select id, k, v, s from t where v < 90) select count(*) from (select id from x limit 10) a, (select count(*) c from x) b where b.c > 10;
with x as (select id, k, v, s from t where v < 90) select count(*) from x a where a.v = (select max(v) from x) and not exists (select 1 from x c where c.id = a.id + 97);
with x as (select k, v, count(*) c from t group by k, v) select count(*), sum(a.c), min(b.c), max(b.c) from x a join x b on a.k = b.k and a.v = b.v;
set optimizer_hints = '';
drop database cte_parallel_readers;
