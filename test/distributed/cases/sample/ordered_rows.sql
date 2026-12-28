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
drop database ordered_rows_12643;
