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
-- the counts of a row without a match are NULL, not 0
create table p(id int primary key, g int);
insert into p values (1, 1), (2, 2), (3, 99);
select p.id, s.n, s.m from p left join (select g, count(*) as n, count(distinct x) as m from t group by g) s on s.g = p.g order by p.id;
select p.id, s.n, s.m from p left join (select count(*) as n, count(distinct x) as m from t) s on p.id = 1 order by p.id;
select p.id from p left join (select g, count(*) as n, count(distinct x) as m from t group by g) s on s.g = p.g where s.n is null;
select p.id, ifnull(s.n, -1) as n, s.n is null as no_match from p left join (select g, count(*) as n, count(distinct x) as m from t group by g having count(*) > 6666) s on s.g = p.g order by p.id;
select p.id, (select count(*) + count(distinct x) from t where t.g = p.g) as c from p order by p.id;
select p.id, (select count(*) + count(distinct x) from t where t.g <= p.g) as c from p order by p.id;
with s as (select g, count(*) as n, count(distinct x) as m from t group by g) select a.g, a.n, b.n, b.m from s a left join s b on a.g = b.g + 1 order by a.g;
select n, count(*), count(distinct m) from (select g, y, count(*) as n, count(distinct x) as m from t group by g, y) q group by n having count(*) > 0 order by n;
-- a table function that reads the counts
select s.g, s.n, r.result from (select g, count(*) - 6660 as n, count(distinct x) - 85 as m from t group by g) s cross apply generate_series(s.m, s.n) r order by s.g, r.result;
select s.g, s.n, s.m, r.result from (select g, count(*) as n, count(distinct x) as m from t group by g) s cross apply generate_series(1, s.n) r where r.result > 6666 order by s.g, r.result;
select s.g, s.n, r.result from (select g, count(*) as n, count(distinct x) as m from t group by g) s outer apply generate_series(6667, s.n) r order by s.g, r.result;
select s.n, count(*) from (select count(*) as n, count(distinct x) as m from t) s cross apply generate_series(s.m, s.n) r group by s.n;
create table r as select count(*) as n, count(distinct x) as m from t;
desc r;
select * from r;
-- not rewritten: another aggregate, a second DISTINCT argument
-- @regex("DISTINCT", true)
explain select count(*), count(distinct x), max(y) from t;
select count(*), count(distinct x), max(y) from t;
select count(*), count(distinct x), count(distinct y) from t;
drop database count_distinct_with_counts;
