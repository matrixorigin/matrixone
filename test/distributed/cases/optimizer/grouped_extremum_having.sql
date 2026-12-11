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
drop database grouped_extremum_having;
