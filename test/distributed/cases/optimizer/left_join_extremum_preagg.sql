drop database if exists left_join_extremum_preagg;
create database left_join_extremum_preagg;
use left_join_extremum_preagg;
create table t_8192(k bigint not null primary key);
insert into t_8192 select g.result from generate_series(1,8192) g;
create table o_8192(id bigint not null primary key, left_id bigint, v bigint null, s varchar(16) null, d decimal(10,2) null);
-- Keys 8191 and 8192 stay unmatched, NULL fact keys form a separate group, and
-- every preserved left_id that is a multiple of 11 has only NULL values in v, s and d.
insert into o_8192
select g.result,
  case when mod(g.result-1,8192+14)+1 <= 8192-2 then mod(g.result-1,8192+14)+1 else null end,
  case when g.result%11=0 then null else g.result%257 end,
  case when g.result%11=0 or g.result%13=0 then null
    else concat(substring('abcdefghijklmnopqrstuvwxyz', g.result%26+1, 1), cast(g.result%101 as char)) end,
  case when g.result%11=0 or g.result%7=0 then null else cast((g.result%1000-500)/100 as decimal(10,2)) end
from generate_series(1,4*8192) g;
-- Verify both inputs before ANALYZE. A first subscription can initialize
-- its replay watermark after the snapshot of the statement that opened it.
select count(*), min(k), max(k) from t_8192;
select count(*), count(left_id), min(left_id), max(left_id) from o_8192;
-- Block placement and read bytes can vary with background flushes.
-- @ignore:7,8
analyze table t_8192(k) fullscan;
-- @ignore:7,8
analyze table o_8192(left_id) fullscan;
-- The MIN is computed per left_id below the LEFT JOIN and no aggregate is
-- grouped by the preserved key.
-- @regex("Group Key: l[.]k", false)
-- @regex("Group Key: o[.]left_id", true)
-- @regex("Aggregate Functions: min[(]o[.]v[)]", true)
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select l.k, min(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k;
select count(*), sum(k), count(m), coalesce(sum(m),0) from (
  select l.k, min(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q;
select count(*), sum(k), count(m), coalesce(sum(m),0) from (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, min(o.v) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) q;
select count(*) as mismatches from (
  select l.k, min(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) a join (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, min(o.v) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) b on a.k=b.k
where a.m <> b.m or (a.m is null) <> (b.m is null);
-- An all-NULL matched group, ordinary groups and unmatched preserved rows.
select k, m from (
  select l.k, min(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q where k in (1, 2, 11, 22, 8190, 8191, 8192) order by k;
-- @regex("Group Key: l[.]k", false)
-- @regex("Group Key: o[.]left_id", true)
-- @regex("Aggregate Functions: max[(]o[.]v[)]", true)
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select l.k, max(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k;
select count(*), sum(k), count(m), coalesce(sum(m),0) from (
  select l.k, max(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q;
select count(*), sum(k), count(m), coalesce(sum(m),0) from (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, max(o.v) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) q;
select count(*) as mismatches from (
  select l.k, max(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) a join (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, max(o.v) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) b on a.k=b.k
where a.m <> b.m or (a.m is null) <> (b.m is null);
select k, m from (
  select l.k, max(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q where k in (1, 2, 11, 22, 8190, 8191, 8192) order by k;
-- A NOT NULL nullable-side column still yields NULL for unmatched rows.
select count(*), count(m), sum(m) from (
  select l.k, min(o.id) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q;
select count(*), count(m), sum(m) from (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, min(o.id) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) q;
select k, m from (
  select l.k, max(o.id) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q where k in (1, 8190, 8191, 8192) order by k;
-- The unfiltered key set cannot predict selectivity after an ON filter.
-- @regex("Group Key: l[.]k", true)
-- @regex("Group Key: o[.]left_id", false)
explain select l.k, min(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id and o.id > 100 group by l.k;
select count(*), sum(k), count(m), coalesce(sum(m),0) from (
  select l.k, min(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id and o.id > 100 group by l.k
) q;
select count(*), sum(k), count(m), coalesce(sum(m),0) from (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, min(o.v) as m from o_8192 o where o.id > 100 group by o.left_id) p on l.k=p.left_id
) q;
-- A varchar measure is computed below the LEFT JOIN as well.
-- @regex("Group Key: l[.]k", false)
-- @regex("Group Key: o[.]left_id", true)
-- @regex("Aggregate Functions: min[(]o[.]s[)]", true)
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select l.k, min(o.s) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k;
select count(*), count(m), sum(length(m)), min(m), max(m) from (
  select l.k, min(o.s) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q;
select count(*), count(m), sum(length(m)), min(m), max(m) from (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, min(o.s) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) q;
select count(*) as mismatches from (
  select l.k, min(o.s) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) a join (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, min(o.s) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) b on a.k=b.k
where a.m <> b.m or (a.m is null) <> (b.m is null);
-- @regex("Group Key: l[.]k", false)
-- @regex("Group Key: o[.]left_id", true)
-- @regex("Aggregate Functions: max[(]o[.]s[)]", true)
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select l.k, max(o.s) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k;
select count(*), count(m), sum(length(m)), min(m), max(m) from (
  select l.k, max(o.s) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q;
select count(*), count(m), sum(length(m)), min(m), max(m) from (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, max(o.s) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) q;
select count(*) as mismatches from (
  select l.k, max(o.s) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) a join (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, max(o.s) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) b on a.k=b.k
where a.m <> b.m or (a.m is null) <> (b.m is null);
select k, m from (
  select l.k, max(o.s) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q where k in (1, 2, 11, 13, 8190, 8191, 8192) order by k;
-- A decimal measure keeps its scale through the rewrite.
-- @regex("Group Key: l[.]k", false)
-- @regex("Group Key: o[.]left_id", true)
-- @regex("Aggregate Functions: max[(]o[.]d[)]", true)
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select l.k, max(o.d) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k;
select count(*), count(m), sum(m), min(m), max(m) from (
  select l.k, max(o.d) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) q;
select count(*), count(m), sum(m), min(m), max(m) from (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, max(o.d) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) q;
select count(*) as mismatches from (
  select l.k, max(o.d) as m from t_8192 l left join o_8192 o on l.k=o.left_id group by l.k
) a join (
  select l.k, p.m from t_8192 l
  left join (select o.left_id, max(o.d) as m from o_8192 o group by o.left_id) p on l.k=p.left_id
) b on a.k=b.k
where a.m <> b.m or (a.m is null) <> (b.m is null);
-- A selective preserved side keeps the aggregate above the join and exact
-- results (here the key filter also bounds the fact side below the size gate).
-- @regex("Group Key: l[.]k", true)
-- @regex("Group Key: o[.]left_id", false)
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select l.k, min(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id where l.k in (5, 11, 8191) group by l.k;
select k, m from (
  select l.k, min(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id where l.k in (5, 11, 8191) group by l.k
) q order by k;
select k, m from (
  select l.k, max(o.v) as m from t_8192 l left join o_8192 o on l.k=o.left_id where l.k % 2048 = 0 group by l.k
) q order by k;
-- Small edge tables stay below the rewrite size gate; this checks varchar
-- results only: no match, an all-NULL group and a single row.
create table l_edge(k bigint not null primary key);
create table o_edge(id bigint not null primary key, left_id bigint not null, v varchar(10));
insert into l_edge values (1),(2),(3),(4);
insert into o_edge values (1,1,'b'),(2,1,'a'),(3,1,null),(4,2,null),(5,2,null),(6,3,'z'),(7,9,'y');
select l.k, min(o.v), max(o.v) from l_edge l left join o_edge o on l.k=o.left_id group by l.k order by l.k;
-- Equal NDV and extrema hide different interior keys. Only two groups match.
create table sparse_l(k bigint primary key, payload int);
insert into sparse_l values (1,1),(2,2),(5,5),(8,8);
create table sparse_r(left_id bigint, v int);
insert into sparse_r select case g.result%4 when 0 then 1 when 1 then 3 when 2 then 6 else 8 end, g.result from generate_series(1,2048) g;
select count(*), count(distinct k), min(k), max(k) from sparse_l;
select count(*), count(distinct left_id), min(left_id), max(left_id) from sparse_r;
-- @ignore:7,8
analyze table sparse_l(k) fullscan;
-- @ignore:7,8
analyze table sparse_r(left_id) fullscan;
-- @regex("Group Key: l[.]k", true)
-- @regex("Group Key: o[.]left_id", false)
explain select l.k, max(o.v) from sparse_l l left join sparse_r o on l.k=o.left_id group by l.k;
select l.k, max(o.v) from sparse_l l left join sparse_r o on l.k=o.left_id group by l.k order by l.k;
-- Now every fact key matches. Analyzing only payload cannot establish this.
insert into sparse_l values (3,3),(6,6);
-- @ignore:7,8
analyze table sparse_l(payload) fullscan;
-- @regex("Group Key: l[.]k", true)
-- @regex("Group Key: o[.]left_id", false)
explain select l.k, max(o.v) from sparse_l l left join sparse_r o on l.k=o.left_id group by l.k;
-- @ignore:7,8
analyze table sparse_l(k) fullscan;
-- @regex("Group Key: l[.]k", false)
-- @regex("Group Key: o[.]left_id", true)
explain select l.k, max(o.v) from sparse_l l left join sparse_r o on l.k=o.left_id group by l.k;
select l.k, max(o.v) from sparse_l l left join sparse_r o on l.k=o.left_id group by l.k order by l.k;
-- Row-only DML leaves table size, key count and extrema unchanged. The
-- previously published membership is stale even on a session cache hit.
update sparse_r set left_id=4 where left_id=3;
-- @regex("Group Key: l[.]k", true)
-- @regex("Group Key: o[.]left_id", false)
explain select l.k, max(o.v) from sparse_l l left join sparse_r o on l.k=o.left_id group by l.k;
select l.k, max(o.v) from sparse_l l left join sparse_r o on l.k=o.left_id group by l.k order by l.k;
drop database left_join_extremum_preagg;
