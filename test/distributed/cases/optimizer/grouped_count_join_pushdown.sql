drop database if exists grouped_count_join_pushdown;
create database grouped_count_join_pushdown;
use grouped_count_join_pushdown;
create table t_8192(k bigint not null primary key, v bigint not null, d bigint null);
create table r_8192(k bigint not null primary key, v bigint not null);
insert into t_8192 select g.result, g.result, case when g.result%11=0 then null else g.result%257 end from generate_series(1,8192) g;
insert into r_8192 select g.result, g.result from generate_series(1,8192) g;
create table t_16384(k bigint not null primary key, v bigint not null, d bigint null);
create table r_16384(k bigint not null primary key, v bigint not null);
insert into t_16384 select g.result, g.result, case when g.result%11=0 then null else g.result%257 end from generate_series(1,16384) g;
insert into r_16384 select g.result, g.result from generate_series(1,16384) g;
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'grouped_count_join_pushdown.t_8192');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'grouped_count_join_pushdown.r_8192');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'grouped_count_join_pushdown.t_16384');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'grouped_count_join_pushdown.r_16384');
-- @ignore:7,8,10
analyze table t_8192(d);
-- @ignore:7,8,10
analyze table r_8192(k, v);
-- @ignore:7,8,10
analyze table t_16384(d);
-- @ignore:7,8,10
analyze table r_16384(k, v);

-- partial COUNT per fact join key below the join, final SUM per dimension group
-- @regex("Group Key: t.d", true)
-- @regex("Aggregate Functions: starcount", true)
-- @regex("Aggregate Functions: sum", true)
explain select r.v, count(*) c from t_8192 t join r_8192 r on t.d=r.k group by r.v;
select count(*), sum(c), min(c), max(c) from (select r.v, count(*) c from t_8192 t join r_8192 r on t.d=r.k group by r.v) q;
select count(*), sum(c), min(c), max(c) from (select r.v, cast(sum(p.c) as bigint) c from (select d, count(*) c from t_8192 group by d) p join r_8192 r on p.d=r.k group by r.v) q;
select c, count(*) n from (select r.v, count(*) c from t_8192 t join r_8192 r on t.d=r.k group by r.v) q group by c order by c;
select c, count(*) n from (select r.v, cast(sum(p.c) as bigint) c from (select d, count(*) c from t_8192 group by d) p join r_8192 r on p.d=r.k group by r.v) q group by c order by c;
select r.v, count(*) c from t_8192 t join r_8192 r on t.d=r.k group by r.v order by r.v limit 5;
-- @regex("Group Key: t.d", true)
explain select r.v, count(*) c from t_16384 t join r_16384 r on t.d=r.k group by r.v;
select count(*), sum(c), min(c), max(c) from (select r.v, count(*) c from t_16384 t join r_16384 r on t.d=r.k group by r.v) q;
select count(*), sum(c), min(c), max(c) from (select r.v, cast(sum(p.c) as bigint) c from (select d, count(*) c from t_16384 group by d) p join r_16384 r on p.d=r.k group by r.v) q;

-- HAVING applies to the reconstructed count
-- @regex("Group Key: t.d", true)
explain select r.v, count(*) c from t_8192 t join r_8192 r on t.d=r.k group by r.v having count(*) > 29;
select count(*), sum(c), min(c), max(c) from (select r.v, count(*) c from t_8192 t join r_8192 r on t.d=r.k group by r.v having count(*) > 29) q;
select count(*), sum(c), min(c), max(c) from (select r.v, cast(sum(p.c) as bigint) c from (select d, count(*) c from t_8192 group by d) p join r_8192 r on p.d=r.k group by r.v having cast(sum(p.c) as bigint) > 29) q;
select count(*) from (select r.v from t_8192 t join r_8192 r on t.d=r.k group by r.v having count(*) > 30) q;

-- the result columns keep COUNT's BIGINT type, shown in the column headers
select r.v, count(*) c, count(*) + 9223372036854775777 big from t_8192 t join r_8192 r on t.d=r.k group by r.v order by r.v limit 2;
-- the rewritten counts stay NOT NULL, like the counts of the unrewritten left join
create table ctas_inner as select r.v, count(*) c, count(t.v) cv from t_8192 t join r_8192 r on t.d=r.k group by r.v;
create table ctas_left as select r.v, count(*) c, count(t.v) cv from t_8192 t left join r_8192 r on t.d=r.k group by r.v;
desc ctas_inner;
desc ctas_left;

-- not rewritten
-- @regex("Group Key: t.d", false)
explain select r.v, count(*) c from t_8192 t left join r_8192 r on t.d=r.k group by r.v;
select count(*), sum(c), min(c), max(c) from (select r.v, count(*) c from t_8192 t left join r_8192 r on t.d=r.k group by r.v) q;
-- @regex("Group Key: t.d", false)
explain select r.v, count(distinct t.v) c from t_8192 t join r_8192 r on t.d=r.k group by r.v;
select count(*), sum(c), min(c), max(c) from (select r.v, count(distinct t.v) c from t_8192 t join r_8192 r on t.d=r.k group by r.v) q;
-- @regex("Group Key: t.d", false)
explain select r.v, count(*) c from t_8192 t join r_8192 r on t.d=r.k group by r.v with rollup;
select count(*), sum(c), min(c), max(c) from (select r.v, count(*) c from t_8192 t join r_8192 r on t.d=r.k group by r.v with rollup) q;

-- NULL, zero and orphan fact keys, colliding and NULL dimension groups,
-- COUNT of a nullable fact column, and an unmatched dimension row
create table f(k bigint not null primary key, d bigint null, x bigint null);
create table g(k bigint not null primary key, w bigint null);
insert into f select s.result, case when s.result%13=0 then null when s.result%17=0 then 0 when s.result%19=0 then 1000+s.result%5 else s.result%6+1 end, case when s.result%3=0 then null when s.result%6=1 then null else s.result end from generate_series(1,8192) s;
update f set x=null where d=3;
insert into g values (1,10),(2,10),(3,20),(4,null),(5,null),(6,30),(7,40);
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'grouped_count_join_pushdown.f');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'grouped_count_join_pushdown.g');
-- @ignore:7,8,10
analyze table f(d, x);
-- @ignore:7,8,10
analyze table g(k, w);
-- @regex("Group Key: f.d", true)
explain select g.w, count(*) c, count(f.x) cx from f join g on f.d=g.k group by g.w;
select g.w, count(*) c, count(f.x) cx from f join g on f.d=g.k group by g.w order by g.w;
select g.w, cast(sum(p.c) as bigint) c, cast(sum(p.cx) as bigint) cx from (select d, count(*) c, count(x) cx from f group by d) p join g on p.d=g.k group by g.w order by g.w;
select g.w, count(f.x) cx from f join g on f.d=g.k group by g.w having count(f.x) = 0 order by g.w;
select g.w, cast(sum(p.cx) as bigint) cx from (select d, count(x) cx from f group by d) p join g on p.d=g.k group by g.w having cast(sum(p.cx) as bigint) = 0 order by g.w;
select g.w, count(*) c from f join g on f.d=g.k where f.k%2=0 group by g.w order by g.w;
select g.w, cast(sum(p.c) as bigint) c from (select d, count(*) c from f where k%2=0 group by d) p join g on p.d=g.k group by g.w order by g.w;
prepare count_by_parity from 'select g.w, count(*) c, count(f.x) cx from f join g on f.d=g.k where f.k%2=? group by g.w order by g.w';
set @parity=0;
execute count_by_parity using @parity;
set @parity=1;
execute count_by_parity using @parity;
set @parity=2;
execute count_by_parity using @parity;
deallocate prepare count_by_parity;
-- a prepared statement without parameters keeps the rewrite; this does not
-- show the plan of the parameterized count_by_parity above
prepare explain_counts from 'explain select g.w, count(*) c, count(f.x) cx from f join g on f.d=g.k group by g.w';
-- @regex("Group Key: f.d", true)
-- @regex("Aggregate Functions: starcount", true)
execute explain_counts;
deallocate prepare explain_counts;
-- NULL fact keys must not contribute to the group for the real key zero.
insert into g values (0,50);
select g.k, count(*) c from f join g on f.d=g.k group by g.k order by g.k;
delete from g;
select g.w, count(*) c from f join g on f.d=g.k group by g.w order by g.w;
drop database grouped_count_join_pushdown;
