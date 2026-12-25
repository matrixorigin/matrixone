drop database if exists unobserved_left_join;
create database unobserved_left_join;
use unobserved_left_join;
create table t_8192(k bigint not null primary key, v bigint not null, d bigint);
create table r_8192(k bigint not null primary key, v bigint not null);
insert into t_8192 select g.result, g.result, case when g.result%11=0 then null else g.result%257 end from generate_series(1,8192) g;
insert into r_8192 select g.result, g.result from generate_series(1,8192) g;
-- the nullable side is only joined under a duplicate-insensitive consumer
-- @regex("Join Type:", false)
explain select count(*), min(d), max(d) from (select distinct t.d from t_8192 t left join r_8192 r on r.k%257=t.k) q;
select count(*), min(d), max(d) from (select distinct t.d from t_8192 t left join r_8192 r on r.k%257=t.k) q;
select count(*), min(d), max(d) from (select distinct t.d from t_8192 t) q;
-- @regex("Join Type:", false)
explain select min(t.d), max(t.d) from t_8192 t left join r_8192 r on r.k%257=t.k;
select min(t.d), max(t.d) from t_8192 t left join r_8192 r on r.k%257=t.k;
select min(t.d), max(t.d) from t_8192 t;
-- @regex("Join Type:", false)
explain select count(*), min(d), max(d) from (select distinct t.d from t_8192 t left join r_8192 r on r.v=t.v) q;
select count(*), min(d), max(d) from (select distinct t.d from t_8192 t left join r_8192 r on r.v=t.v) q;
-- total projections and filters between the consumer and the join keep the context
-- @regex("Join Type:", false)
explain select count(*), min(x), max(x) from (select distinct q.d % 13 x from (select t.d from t_8192 t left join r_8192 r on r.k%257=t.k) q where q.d > 100) p;
select count(*), min(x), max(x) from (select distinct q.d % 13 x from (select t.d from t_8192 t left join r_8192 r on r.k%257=t.k) q where q.d > 100) p;
select count(*), min(x), max(x) from (select distinct t.d % 13 x from t_8192 t where t.d > 100) p;
-- BIGINT + 1 can overflow even when the fixture contains only small values
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select count(*), min(x), max(x) from (select distinct q.d + 1 x from (select t.d from t_8192 t left join r_8192 r on r.k%257=t.k) q where q.d > 100) p;
select count(*), min(x), max(x) from (select distinct q.d + 1 x from (select t.d from t_8192 t left join r_8192 r on r.k%257=t.k) q where q.d > 100) p;
select count(*), min(x), max(x) from (select distinct t.d + 1 x from t_8192 t where t.d > 100) p;
-- both joins of a nested left join chain are removable
-- @regex("Join Type:", false)
explain select count(*), min(d), max(d) from (select distinct t.d from (t_8192 t left join r_8192 r1 on r1.k%257=t.k) left join r_8192 r2 on r2.k%13=t.k) q;
select count(*), min(d), max(d) from (select distinct t.d from (t_8192 t left join r_8192 r1 on r1.k%257=t.k) left join r_8192 r2 on r2.k%13=t.k) q;
-- a parameterized divisor is not a fixed literal
prepare s_mod from 'select count(*), min(d), max(d) from (select distinct t.d from t_8192 t left join r_8192 r on r.k % ? = t.k) q';
set @divisor = 257;
execute s_mod using @divisor;
set @divisor = 3;
execute s_mod using @divisor;
-- a zero divisor does not raise an error
set @divisor = 0;
execute s_mod using @divisor;
deallocate prepare s_mod;
-- a multiplicity-sensitive consumer keeps the join
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select count(*), sum(c) from (select t.d, count(*) c from t_8192 t left join r_8192 r on r.k%257=t.k group by t.d) q;
select count(*), sum(c) from (select t.d, count(*) c from t_8192 t left join r_8192 r on r.k%257=t.k group by t.d) q;
-- an observed nullable-side value keeps the join
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select count(*), min(d), max(d) from (select distinct t.d, r.v from t_8192 t left join r_8192 r on r.k%257=t.k) q;
select count(*), min(d), max(d) from (select distinct t.d, r.v from t_8192 t left join r_8192 r on r.k%257=t.k) q;
-- a fallible join condition keeps the join
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select count(*), min(d), max(d) from (select distinct t.d from t_8192 t left join r_8192 r on r.k%(t.k-t.k)=t.k) q;
create table t_edge(k bigint not null primary key, d bigint);
create table r_edge(k bigint not null primary key, v bigint);
create table e_edge(k bigint not null primary key, d bigint);
insert into t_edge values (1,null),(2,null),(3,7),(4,7),(5,8),(6,null),(7,9);
insert into r_edge values (1,10),(4,40),(7,70),(10,100),(2,20),(5,50),(3,30);
select d from (select distinct t.d from t_edge t left join r_edge r on r.k%3=t.k) q order by d;
select d from (select distinct t.d from t_edge t) q order by d;
select count(*), min(d), max(d) from (select distinct t.d from t_edge t left join r_edge r on r.k%3=t.k) q;
select count(*), min(d), max(d) from (select distinct t.d from t_edge t left join r_edge r on r.k=t.k+100) q;
select count(*), min(d), max(d) from (select distinct t.d from e_edge t left join r_edge r on r.k%3=t.k) q;
select min(t.d), max(t.d) from e_edge t left join r_edge r on r.k%3=t.k;
select count(*), min(d), max(d) from (select distinct t.d from t_edge t left join e_edge r on r.k%3=t.k) q;
select t.d, count(*) from t_edge t left join r_edge r on r.k%3=t.k group by t.d order by t.d;
-- a scalar subquery in the nullable side keeps its more-than-one-row error
create table sj_l(k int);
create table sj_r(k int);
create table sj_s(k int, v int);
insert into sj_l values (1);
insert into sj_r values (1);
insert into sj_s values (1,1),(1,2);
-- @regex("Join Type: (LEFT|RIGHT)", true)
explain select distinct sj_l.k from sj_l left join (select (select sj_s.v from sj_s where sj_s.k = sj_r.k) as x from sj_r) d on d.x = sj_l.k;
select distinct sj_l.k from sj_l left join (select (select sj_s.v from sj_s where sj_s.k = sj_r.k) as x from sj_r) d on d.x = sj_l.k;
delete from sj_s where v = 2;
select distinct sj_l.k from sj_l left join (select (select sj_s.v from sj_s where sj_s.k = sj_r.k) as x from sj_r) d on d.x = sj_l.k;
drop database unobserved_left_join;
