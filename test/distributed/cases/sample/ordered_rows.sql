drop database if exists ordered_rows_12643;
create database ordered_rows_12643;
use ordered_rows_12643;
create table t(g int, a int, b int, c int);
select top_n(a,b,c,2 rows) from t;
insert into t values (1,2,0,4),(1,1,9,8),(2,1,8,1),(1,2,0,9);

-- Resolve ties on the first and second keys before applying the row count.
select top_n(a,b,c,1 rows) from t;
select bottom_n(a,b,c,1 rows) from t;
select top_n(a,b,c,2 rows) from t;
select bottom_n(a,b,c,2 rows) from t;

-- Each group has its own limit, including the singleton group.
select g, top_n(a,b,c,2 rows) from t group by g order by g,a,b,c;
select g, bottom_n(a,b,c,2 rows) from t group by g order by g,a,b,c;

-- Repeated rows count towards the limit.
insert into t values (1,2,0,9);
select top_n(a,b,c,2 rows) from t;
create table special_keys (g int, e enum('z','a'), s set('z','a'), payload int);
insert into special_keys values (1,'z','z',10),(1,'a','a',20);
select payload from special_keys order by e desc limit 1;
select payload from (select top_n(e,payload,1 rows) from special_keys) x;
select payload from (select top_n(e,payload,1 rows) from (select * from special_keys) d group by g) x;
select payload from special_keys order by e asc limit 1;
select payload from (select bottom_n(e,payload,1 rows) from special_keys) x;
select payload from (select bottom_n(e,payload,1 rows) from (select * from special_keys) d group by g) x;
select payload from special_keys order by s desc limit 1;
select payload from (select top_n(s,payload,1 rows) from special_keys) x;
select payload from (select top_n(s,payload,1 rows) from (select * from special_keys) d group by g) x;
select payload from special_keys order by s asc limit 1;
select payload from (select bottom_n(s,payload,1 rows) from special_keys) x;
select payload from (select bottom_n(s,payload,1 rows) from (select * from special_keys) d group by g) x;
select payload from (select top_n(cast(e as char),payload,1 rows) from special_keys) x;
select payload from (select top_n(e,payload,2 rows) from special_keys) d order by e desc limit 1;
select payload from (select top_n(e,payload,1 rows) from (select top_n(e,payload,2 rows) from special_keys) d) x;
select payload from (select top_n(e,payload,2 rows) from special_keys) d order by cast(e as char) desc limit 1;
select payload from (select top_n(cast(e as char),payload,1 rows) from (select top_n(e,payload,2 rows) from special_keys) d) x;
select payload from (select top_n(s,payload,2 rows) from special_keys) d order by s desc limit 1;
select payload from (select top_n(s,payload,1 rows) from (select top_n(s,payload,2 rows) from special_keys) d) x;
select payload from (select top_n(s,payload,2 rows) from special_keys) d order by cast(s as char) desc limit 1;
select payload from (select top_n(cast(s as char),payload,1 rows) from (select top_n(s,payload,2 rows) from special_keys) d) x;
select g, top_n(a,1 rows) from t group by g with rollup;
create table native_keys (k set('','z','a'), p int);
insert into native_keys values ('z',10),('a',20);
select p from (select top_n(k,p,2 rows) from native_keys order by 1 limit 1) x;
select p from (select top_n(k,p,2 rows) from native_keys order by cast(k as char) limit 1) x;
select p from (select top_n(k,p,1 rows) from (select k,p from native_keys) d) x;
select p from (select top_n(cast(k as char),p,1 rows) from (select k,p from native_keys) d) x;
select p from native_keys where k = (select top_n(k,1 rows) from native_keys) limit 1;
select p from (select top_n(k,p,1 rows) from native_keys union all select k,p from native_keys where p=10) x order by p limit 1;
select p from (select top_n(k,p,1 rows) from native_keys group by p div 10 order by p limit 2) d order by k limit 1;
select p from (select top_n(k,p,1 rows) from native_keys group by p div 10 order by p limit 2) d order by cast(k as char) limit 1;
insert into native_keys values ('a',30);
select p from (select top_n(k,p,1 rows) from native_keys group by p div 10) d order by k,p limit 1;
select p from (select top_n(k,p,1 rows) from native_keys group by p div 10) d order by cast(k as char),p limit 1;
select p from (select k,p from (select top_n(k,p,1 rows) from native_keys group by p div 10 order by p limit 2) winners) forwarded order by k limit 1;
select p from (select k,p from (select top_n(k,p,1 rows) from native_keys group by p div 10 order by p limit 2) winners) forwarded order by cast(k as char) limit 1;
select p from (select k,p from (select k,p from (select top_n(k,p,1 rows) from native_keys group by p div 10 order by p limit 2) winners) forwarded) forwarded_again order by k limit 1;
select p from (select k,p from (select k,p from (select top_n(k,p,1 rows) from native_keys group by p div 10 order by p limit 2) winners) forwarded) forwarded_again order by cast(k as char) limit 1;
drop database ordered_rows_12643;
