drop database if exists one_row_left_join;
create database one_row_left_join;
use one_row_left_join;
-- A scalar subquery over an aggregate without GROUP BY yields exactly one row,
-- NULL on empty input, so an equality with it may become an inner join
-- condition. HAVING, LIMIT and GROUP BY can leave it without a row: those keep
-- the outer join, and coalesce then matches the NULL it yields.
create table t (id int primary key, v decimal(10,2));
insert into t values (1, 0), (2, 5), (3, 5), (4, 7), (5, null), (6, 0);
select id from t where v = (select max(v) from t) order by id;
select id from t where (select max(v) from t) = v order by id;
select id from t where coalesce(v, -1) = coalesce((select max(v) from t where id > 100), -1) order by id;
select id from t where v = coalesce((select max(v) from t having max(v) < 0), 0) order by id;
select id from t where v = coalesce((select max(v) from t limit 0), 0) order by id;
select id from t where v = coalesce((select max(v) from t where id > 100 group by id limit 1), 0) order by id;
select id from t where v > (select avg(v) from t) order by id;
create view rev as select id, sum(v) as total from t group by id;
select r.id, r.total from rev r where r.total = (select max(total) from rev) order by r.id;
select r.id from rev r, t where r.total = (select min(total) from rev) and t.id = r.id order by r.id;
drop database one_row_left_join;
