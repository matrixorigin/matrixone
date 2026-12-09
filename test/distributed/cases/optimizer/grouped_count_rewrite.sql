drop database if exists grouped_count_rewrite;
create database grouped_count_rewrite;
use grouped_count_rewrite;
create table t(k bigint not null primary key, d bigint);
insert into t select result, case when result%11=0 then null else result%257 end from generate_series(1,16384) g;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d) q;
-- @regex("Group Key:", true)
-- @regex("Filter Cond: [(]count", false)
explain select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d having count(*)>0) q;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d having count(*)>0) q;
-- @regex("Group Key:", true)
-- @regex("Filter Cond: [(]count", false)
explain select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d having count(*)>=1) q;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d having count(*)>=1) q;
-- @regex("Group Key:", true)
-- @regex("Filter Cond: [(]count", false)
explain select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d having count(1)>0) q;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d having count(1)>0) q;
-- @regex("Group Key:", true)
-- @regex("Filter Cond: [(]count", false)
explain select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d having count(1)>=1) q;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 8192 group by d having count(1)>=1) q;
-- @regex("Aggregate Functions: starcount", true)
-- @regex("Group Key:", false)
explain select coalesce(cast(sum(c) as bigint),cast(0 as bigint)) as total from (select d, count(*) as c from t where k between 1 and 8192 group by d) q;
select coalesce(cast(sum(c) as bigint),cast(0 as bigint)) as total from (select d, count(*) as c from t where k between 1 and 8192 group by d) q;
select count(*) as total from t where k between 1 and 8192;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d) q;
-- @regex("Group Key:", true)
-- @regex("Filter Cond: [(]count", false)
explain select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d having count(*)>0) q;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d having count(*)>0) q;
-- @regex("Group Key:", true)
-- @regex("Filter Cond: [(]count", false)
explain select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d having count(*)>=1) q;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d having count(*)>=1) q;
-- @regex("Group Key:", true)
-- @regex("Filter Cond: [(]count", false)
explain select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d having count(1)>0) q;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d having count(1)>0) q;
-- @regex("Group Key:", true)
-- @regex("Filter Cond: [(]count", false)
explain select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d having count(1)>=1) q;
select count(*) as groups_n, sum(c) as rows_n from (select d, count(*) as c from t where k between 1 and 16384 group by d having count(1)>=1) q;
-- @regex("Aggregate Functions: starcount", true)
-- @regex("Group Key:", false)
explain select coalesce(cast(sum(c) as bigint),cast(0 as bigint)) as total from (select d, count(*) as c from t where k between 1 and 16384 group by d) q;
select coalesce(cast(sum(c) as bigint),cast(0 as bigint)) as total from (select d, count(*) as c from t where k between 1 and 16384 group by d) q;
select count(*) as total from t where k between 1 and 16384;
create table t_edge(k bigint not null primary key, d bigint);
select d, count(*) as c from t_edge group by d having count(*)>0;
select count(*) as c from t_edge having count(*)>0;
select d, count(*) as c from t_edge group by grouping sets ((d), ()) having count(*)>0;
select d, count(*) as c from t_edge group by d with rollup having count(*)>0;
select coalesce(cast(sum(c) as bigint),cast(0 as bigint)) as total from (select d,count(*) as c from t_edge where k between 1 and 3 group by d) q;
select sum(c) as total from (select d,count(*) as c from t_edge where k between 1 and 3 group by d) q;
insert into t_edge values (1,null),(2,null),(3,1);
select d, count(*) as c from t_edge group by d having count(1)>=1 order by d;
select d, count(*) as c from t_edge group by d having count(d)>0 order by d;
select d, count(*) as c from t_edge group by d having count(distinct 1)>0 order by d;
select d, count(*) as c from t_edge group by d having count(*)>0 and count(*)<2 order by d;
select d, count(*) as c from t_edge group by d having count(*)>100;
prepare grouped_count_having from 'select d, count(*) as c from t_edge group by d having count(*)>? order by d';
set @count_threshold=0;
execute grouped_count_having using @count_threshold;
set @count_threshold=100;
execute grouped_count_having using @count_threshold;
deallocate prepare grouped_count_having;
prepare derived_count from 'select coalesce(cast(sum(c) as bigint),cast(0 as bigint)) as total from (select d,count(*) as c from t_edge where k between 1 and ? group by d) q';
set @count_bound=2;
execute derived_count using @count_bound;
set @count_bound=0;
execute derived_count using @count_bound;
deallocate prepare derived_count;
drop database grouped_count_rewrite;
