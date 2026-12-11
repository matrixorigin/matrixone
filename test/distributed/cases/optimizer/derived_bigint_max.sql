drop database if exists derived_bigint_max;
create database derived_bigint_max;
use derived_bigint_max;
create table t_8192(k bigint not null primary key, v bigint not null, d bigint);
create table t_16384(k bigint not null primary key, v bigint not null, d bigint);
insert into t_8192 select g.result, g.result, case when g.result%11=0 then null else g.result%257 end from generate_series(1,8192) g;
-- @regex("Group Key:", false)
-- @regex("Aggregate Functions: max", true)
-- @regex("Filter Cond:", true)
explain select max(m) as result from (select max(v) as m from t_8192 where k%2=0 group by d) q;
select max(m) as result from (select max(v) as m from t_8192 where k%2=0 group by d) q;
select max(v) as result from t_8192 where k%2=0;
insert into t_16384 select g.result, g.result, case when g.result%11=0 then null else g.result%257 end from generate_series(1,16384) g;
-- @regex("Group Key:", false)
-- @regex("Aggregate Functions: max", true)
-- @regex("Filter Cond:", true)
explain select max(m) as result from (select max(v) as m from t_16384 where k%2=0 group by d) q;
select max(m) as result from (select max(v) as m from t_16384 where k%2=0 group by d) q;
select max(v) as result from t_16384 where k%2=0;
create table t_edge(k bigint not null primary key, v bigint, d bigint);
select max(m) as result from (select max(v) as m from t_edge group by d) q;
insert into t_edge values (2,null,null),(4,null,-3);
select max(m) as result from (select max(v) as m from t_edge group by d) q;
insert into t_edge values (6,-9,null),(8,-4,null),(10,-4,null),(12,-6,-3),(13,-1,-3);
select max(m) as result from (select max(v) as m from t_edge group by d) q;
prepare max_by_parity from 'select max(m) as result from (select max(v) as m from t_edge where k%2=? group by d) q';
set @max_parity=0;
execute max_by_parity using @max_parity;
set @max_parity=1;
execute max_by_parity using @max_parity;
set @max_parity=2;
execute max_by_parity using @max_parity;
deallocate prepare max_by_parity;
-- @regex("Group Key:", true)
explain select max(m) as result from (select max(v) as m from t_edge group by d having max(v)<-2) q;
select max(m) as result from (select max(v) as m from t_edge group by d having max(v)<-2) q;
-- @regex("Group Key:", true)
explain select max(m) as result from (select min(v) as m from t_edge group by d) q;
select max(m) as result from (select min(v) as m from t_edge group by d) q;
drop database derived_bigint_max;
