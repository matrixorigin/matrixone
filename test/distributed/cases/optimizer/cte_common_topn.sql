drop database if exists cte_common_topn;
create database cte_common_topn;
use cte_common_topn;
create table t_8192(k bigint not null primary key, v bigint not null, d bigint);
insert into t_8192 select g.result, g.result, case when mod(g.result,11)=0 then null else mod(g.result,257) end from generate_series(1,8192) g;
-- every consumer applies the same TopN: the shared producer is bounded and still publishes every column the consumers read
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Sort Key:(?:(?!Plan 1:).)*Limit: 8\b(?:(?!Plan 1:).)*Plan 1:", true)
-- @regex("Sink Scan", true)
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Aggregate Functions: max\(t_8192\.k\), max\(t_8192\.v\)(?:(?!Plan 1:).)*Plan 1:", true)
explain with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select count(*), sum(k), sum(v), sum(d) from ((select k, v, d from c order by k+0, k limit 8) union all (select k, v, d from c order by k+0, k limit 8)) u;
with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select count(*), sum(k), sum(v), sum(d) from ((select k, v, d from c order by k+0, k limit 8) union all (select k, v, d from c order by k+0, k limit 8)) u;
-- control: the common TopN written in the producer
with c as (select max(k) as k, max(v) as v, d from t_8192 group by d order by max(k)+0, max(k) limit 8)
select count(*), sum(k), sum(v), sum(d) from (select k, v, d from c union all select k, v, d from c) u;
-- every consumer returns the same bounded rows
with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select * from ((select k, v, d from c order by k+0, k limit 8) union all (select k, v, d from c order by k+0, k limit 8)) u order by k, d;
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Sort Key:(?:(?!Plan 1:).)*DESC(?:(?!Plan 1:).)*Limit: 5\b(?:(?!Plan 1:).)*Plan 1:", true)
explain with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select * from ((select k, d from c order by k desc limit 5) union all (select k, d from c order by k desc limit 5)) u order by k desc, d;
with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select * from ((select k, d from c order by k desc limit 5) union all (select k, d from c order by k desc limit 5)) u order by k desc, d;
select * from ((select max(k) as k, d from t_8192 group by d order by k desc limit 5) union all (select max(k) as k, d from t_8192 group by d order by k desc limit 5)) u order by k desc, d;
-- different limits: the producer stays unbounded and each consumer applies its own TopN
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Limit:(?:(?!Plan 1:).)*Plan 1:", false)
explain with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select count(*), sum(k), sum(v), sum(d) from ((select k, v, d from c order by k+0, k limit 8) union all (select k, v, d from c order by k+0, k limit 9)) u;
with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select count(*), sum(k), sum(v), sum(d) from ((select k, v, d from c order by k+0, k limit 8) union all (select k, v, d from c order by k+0, k limit 9)) u;
select count(*), sum(k), sum(v), sum(d) from ((select max(k) as k, max(v) as v, d from t_8192 group by d order by max(k)+0, max(k) limit 8) union all (select max(k) as k, max(v) as v, d from t_8192 group by d order by max(k)+0, max(k) limit 9)) u;
-- one consumer without TopN: the producer stays unbounded
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Limit:(?:(?!Plan 1:).)*Plan 1:", false)
explain with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select count(*), sum(k), sum(v), sum(d) from ((select k, v, d from c order by k+0, k limit 8) union all (select k, v, d from c)) u;
with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select count(*), sum(k), sum(v), sum(d) from ((select k, v, d from c order by k+0, k limit 8) union all (select k, v, d from c)) u;
-- offset is not hoisted
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Limit:(?:(?!Plan 1:).)*Plan 1:", false)
explain with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select count(*), sum(k), sum(v), sum(d) from ((select k, v, d from c order by k+0, k limit 8 offset 2) union all (select k, v, d from c order by k+0, k limit 8 offset 2)) u;
with c as (select max(k) as k, max(v) as v, d from t_8192 group by d)
select count(*), sum(k), sum(v), sum(d) from ((select k, v, d from c order by k+0, k limit 8 offset 2) union all (select k, v, d from c order by k+0, k limit 8 offset 2)) u;
-- tie-heavy ordering: both consumers return the same top set
create table t_tie(k bigint not null, g bigint not null, p bigint not null);
insert into t_tie select g.result, g.result, g.result%2 from generate_series(1,300) g;
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Sort Key:(?:(?!Plan 1:).)*Limit: 8\b(?:(?!Plan 1:).)*Plan 1:", true)
explain with c as (select max(k) as k, max(p) as p, g from t_tie group by g)
select b, count(*), sum(k%2) from ((select 1 as b, k from c order by p limit 8) union all (select 2 as b, k from c order by p limit 8)) u group by b order by b;
with c as (select max(k) as k, max(p) as p, g from t_tie group by g)
select b, count(*), sum(k%2) from ((select 1 as b, k from c order by p limit 8) union all (select 2 as b, k from c order by p limit 8)) u group by b order by b;
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Sort Key:(?:(?!Plan 1:).)*Limit: 8\b(?:(?!Plan 1:).)*Plan 1:", true)
explain with c as (select max(k) as k, max(p) as p, g from t_tie group by g)
select count(*), count(distinct k) from ((select k from c order by p limit 8) union all (select k from c order by p limit 8)) u;
with c as (select max(k) as k, max(p) as p, g from t_tie group by g)
select count(*), count(distinct k) from ((select k from c order by p limit 8) union all (select k from c order by p limit 8)) u;
-- a reader projection that can fail keeps the producer unbounded: the bigint minimum sits in a group outside the page
create table t_div(k bigint not null, v bigint not null, d bigint);
insert into t_div select k, v, d from t_8192;
insert into t_div values (0, -9223372036854775808, 5);
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Limit:(?:(?!Plan 1:).)*Plan 1:", false)
-- @regex("Sink Scan", true)
explain with c as (select max(k) as k, min(v) as v, d from t_div group by d)
select count(*), sum(ord), sum(q) from ((select k+0 as ord, v div -1 as q from c order by ord limit 8) union all (select k+0 as ord, v div -1 as q from c order by ord limit 8)) u;
with c as (select max(k) as k, min(v) as v, d from t_div group by d)
select count(*), sum(ord), sum(q) from ((select k+0 as ord, v div -1 as q from c order by ord limit 8) union all (select k+0 as ord, v div -1 as q from c order by ord limit 8)) u;
-- without the overflowing value the same readers return the bounded rows
with c as (select max(k) as k, min(v) as v, d from t_8192 group by d)
select count(*), sum(ord), sum(q) from ((select k+0 as ord, v div -1 as q from c order by ord limit 8) union all (select k+0 as ord, v div -1 as q from c order by ord limit 8)) u;
select count(*), sum(ord), sum(q) from ((select max(k)+0 as ord, min(v) div -1 as q from t_8192 group by d order by ord limit 8) union all (select max(k)+0 as ord, min(v) div -1 as q from t_8192 group by d order by ord limit 8)) u;
-- pass-through readers of the same producer are still bounded
-- @regex("(?s)Plan 0:(?:(?!Plan 1:).)*Sort Key:(?:(?!Plan 1:).)*Limit: 8\b(?:(?!Plan 1:).)*Plan 1:", true)
explain with c as (select max(k) as k, min(v) as v, d from t_div group by d)
select count(*), sum(k), sum(v) from ((select k, v from c order by k+0, k limit 8) union all (select k, v from c order by k+0, k limit 8)) u;
with c as (select max(k) as k, min(v) as v, d from t_div group by d)
select count(*), sum(k), sum(v) from ((select k, v from c order by k+0, k limit 8) union all (select k, v from c order by k+0, k limit 8)) u;
drop database cte_common_topn;
