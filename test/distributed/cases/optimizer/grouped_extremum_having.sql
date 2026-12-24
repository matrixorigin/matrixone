drop database if exists grouped_extremum_having;
create database grouped_extremum_having;
use grouped_extremum_having;
create table t(k bigint primary key, v bigint, d bigint);
insert into t values (1,-1,1),(2,1,1),(3,null,1),(4,0,2),(5,null,3),(6,-9223372036854775808,null),(7,9223372036854775807,null),(8,1,4),(9,1,4),(10,null,5);
-- @regex("Filter Cond: false", true)
-- @regex("Group Key:", true)
explain select count(*) n,coalesce(sum(d),0) total from (select d from t group by d having min(k)>max(k)) q;
select count(*) n,coalesce(sum(d),0) total from (select d from t group by d having min(k)>max(k)) q;
select d from t group by d having max(k)<min(k);
select d from t group by d having min(v)>max(v);
select count(*) n from (select d from t group by d having min(k)>=max(k)) q;
select count(*) n from (select d from t group by d having min(k)>max(v)) q;
select count(*) n from (select d from t group by d having min(k)>max(k) or count(*)>0) q;
with s as (select k,d from t where rand()<2) select a.n as observed,b.n as rejected from (select count(*) n from s) a cross join (select count(*) n from (select d from s group by d having min(k)>max(k)) q) b;
-- @regex("Filter Cond: [(]t.v > 0[)]", true)
-- @regex("Filter Cond: [(]max", false)
explain select d,m from (select d,max(v) m from t group by d having max(v)>0) q order by d;
select d,m from (select d,max(v) m from t group by d having max(v)>0) q order by d;
-- @regex("Filter Cond: [(]t.v <= 0[)]", true)
-- @regex("Filter Cond: [(]min", false)
explain select d,m from (select d,min(v) m from t group by d having 0>=min(v)) q order by d;
select d,m from (select d,min(v) m from t group by d having 0>=min(v)) q order by d;
select d,max(v) m,count(*) n,sum(v) total from t where d=1 group by d having max(v)>0;
prepare bound from 'select count(*) n from (select d,max(v) m from t group by d having max(v)>?) q';
set @edge=1;
execute bound using @edge;
set @edge=0;
execute bound using @edge;
set @edge=null;
execute bound using @edge;
set @edge=0;
execute bound using @edge;
deallocate prepare bound;
create table any_value_keys(k bigint primary key, d bigint);
select d from any_value_keys group by d having any_value(d) > 0 order by d;
insert into any_value_keys values (1,null),(2,null);
select d from any_value_keys group by d having any_value(d) > 0 order by d;
insert into any_value_keys values (3,-9223372036854775808),(4,-1),(5,0),(6,1),(7,1),(8,255),(9,256),(10,9223372036854775807);
select d from any_value_keys group by d having any_value(d) > 0 order by d;
select d from any_value_keys group by d having d > 0 order by d;
select count(*) n, coalesce(sum(d),0) total from (select d from any_value_keys group by d having any_value(d) > 256) q;

prepare any_value_bound from 'select d from any_value_keys group by d having any_value(d) > ? order by d';
set @edge=-1;
execute any_value_bound using @edge;
set @edge=0;
execute any_value_bound using @edge;
set @edge=255;
execute any_value_bound using @edge;
set @edge=256;
execute any_value_bound using @edge;
set @edge=null;
execute any_value_bound using @edge;
set @edge=0;
execute any_value_bound using @edge;

begin;
delete from any_value_keys where d = 255;
insert into any_value_keys values (11,2);
execute any_value_bound using @edge;
rollback;
execute any_value_bound using @edge;
deallocate prepare any_value_bound;

select d from t group by d with rollup having any_value(d) > 0 order by d;
select d from t group by d having any_value(d + 1) > 1 and d = 1;
drop database grouped_extremum_having;
