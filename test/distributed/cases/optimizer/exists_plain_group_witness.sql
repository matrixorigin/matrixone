drop database if exists exists_plain_group_witness;
create database exists_plain_group_witness;
use exists_plain_group_witness;
create table r_8192(k bigint not null primary key, v bigint not null);
insert into r_8192 select g.result, g.result from generate_series(1,8192) g;
create table t_8192(k bigint not null primary key, v bigint not null, d bigint null);
insert into t_8192 select g.result, g.result, case when mod(g.result,11)=0 then null else mod(g.result,257) end from generate_series(1,8192) g;
-- plain group by under a positive uncorrelated exists needs one input row
-- @regex("Group Key:", false)
-- @regex("Limit: 1", true)
explain select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 group by d);
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 group by d);
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192);
-- @regex("Group Key:", false)
-- @regex("Limit: 1", true)
explain select count(*), sum(q.k) from r_8192 as q where exists (select 1 from t_8192 group by d, v);
select count(*), sum(q.k) from r_8192 as q where exists (select 1 from t_8192 group by d, v);
-- a filtered witness keeps its grouping
-- @regex("Group Key:", true)
-- @regex("Limit: 1", false)
-- @regex("Filter Cond:", true)
explain select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 where v > 8000 group by d);
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 where v > 8000 group by d);
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 where v > 8192 group by d);
-- empty witness input
create table t_empty(k bigint not null primary key, d bigint null);
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_empty group by d);
select count(*), sum(q.k) from r_8192 as q where not exists (select d from t_empty group by d);
-- every group key is null
create table t_null(k bigint not null primary key, d bigint null);
insert into t_null select g.result, null from generate_series(1,100) g;
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_null group by d);
-- not exists keeps its grouping
-- @regex("Group Key:", true)
explain select count(*), sum(q.k) from r_8192 as q where not exists (select d from t_8192 group by d);
select count(*), sum(q.k) from r_8192 as q where not exists (select d from t_8192 group by d);
-- having keeps its grouping
-- @regex("Group Key:", true)
explain select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 group by d having d > 300);
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 group by d having d > 300);
-- rollup keeps its grouping
-- @regex("Group Key:", true)
explain select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 group by d with rollup);
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_8192 group by d with rollup);
select count(*), sum(q.k) from r_8192 as q where exists (select d from t_empty group by d with rollup);
-- a fallible grouping key keeps its grouping and still reports the error
-- @regex("Group Key:", true)
explain select count(*) from r_8192 as q where exists (select 1 from t_8192 group by v + 9223372036854775807);
select count(*) from r_8192 as q where exists (select 1 from t_8192 group by v + 9223372036854775807);
drop database exists_plain_group_witness;
