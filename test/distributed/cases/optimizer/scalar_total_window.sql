drop database if exists scalar_total_window;
create database scalar_total_window;
use scalar_total_window;
create table t(id int primary key, g int, x int);
insert into t select result, result%4, result%100 from generate_series(1,20000) r;
create table p(id int primary key, g int);
insert into p values (1, 1), (2, 2), (3, 99);
-- the total comes from the groups
select g, sum(x) as v from t group by g having sum(x) > (select sum(x) * 0.2501 from t) order by g;
select g, count(*) as n, (select count(*) from t) as total from t group by g order by g;
-- an outer join that finds no match returns NULL for every output of the total, also for a constant
select p.id, q.v, s.total from p left join ((select g, sum(x) as v from t group by g) q cross join (select sum(x) as total, 1 as flag from t) s) on p.g = q.g order by p.id;
select p.id, q.v, s.total from p left join ((select g, sum(x) as v from t group by g) q cross join (select sum(x) as total, 1 as flag from t) s) on p.g = q.g where s.flag is null;
select count(*), count(s.total), count(s.flag) from p left join ((select g, sum(x) as v from t group by g) q cross join (select sum(x) as total, 1 as flag from t) s) on p.g = q.g;
select count(*), count(s.total), count(s.flag) from ((select g, sum(x) as v from t group by g) q cross join (select sum(x) as total, 1 as flag from t) s) right join p on p.g = q.g;
-- an expression over the total
select p.id, q.v from p left join ((select g, sum(x) as v from t group by g) q cross join (select sum(x) / 4 + 1 as total from t) s) on p.g = q.g where s.total is null;
select p.id, q.v from p left join ((select g, sum(x) as v from t group by g) q cross join (select sum(x) / 4 + 1 as total from t) s) on p.g = q.g where s.total > q.v order by p.id;
drop database scalar_total_window;
