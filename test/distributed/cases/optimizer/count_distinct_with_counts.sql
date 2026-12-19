drop database if exists count_distinct_with_counts;
create database count_distinct_with_counts;
use count_distinct_with_counts;
create table t(id int primary key, g int, x bigint, y int, s char(8), v varchar(8), d decimal(10,2));
insert into t select result, result%3, case when result%10=0 then null else result%100 end, case when result%7=0 then null else 1 end,
  case result%4 when 0 then 'a' when 1 then 'a ' when 2 then 'b' else null end,
  case result%4 when 0 then 'a' when 1 then 'a ' when 2 then 'A' else null end, result%5 + 0.25 from generate_series(1,20000) r;
-- the count is computed on the groups, not by a DISTINCT aggregate
-- @regex("DISTINCT", false)
explain select count(*), count(distinct x) from t;
select count(*), count(distinct x) from t;
select count(distinct x), count(*), count(y), count(x) from t;
select count(*), sum(distinct x), count(y) from t;
select count(*), avg(distinct d) from t;
select g, count(*), count(distinct x), count(y) from t group by g order by g;
select g, count(*) + 1 as n from t group by g having count(*) > 6666 and count(distinct x) > 5 order by count(*) desc, g;
select n, count(*) from (select g, count(*) as n, count(distinct x) as m from t group by g) q group by n order by n;
select count(*), count(distinct s) from t;
select count(*), count(distinct v) from t;
select g, count(*), count(distinct s) from t group by g order by g;
-- subtotals
select g, count(*), count(distinct x) from t group by g with rollup order by g;
select g, y, count(*), count(distinct x) from t group by cube(g, y) order by g, y, count(*);
-- no input: the counts are 0, not NULL
select count(*), count(distinct x), count(y) from t where id < 0;
select g, count(*), count(distinct x) from t where id < 0 group by g;
select count(*), count(distinct x) from t where x is null;
create table r as select count(*) as n, count(distinct x) as m from t;
desc r;
select * from r;
-- not rewritten: another aggregate, a second DISTINCT argument
-- @regex("DISTINCT", true)
explain select count(*), count(distinct x), max(y) from t;
select count(*), count(distinct x), max(y) from t;
select count(*), count(distinct x), count(distinct y) from t;
drop database count_distinct_with_counts;
