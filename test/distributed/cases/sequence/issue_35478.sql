-- The outer observer must see only the final allocation, across batch boundaries.
drop database if exists issue35478;
create database issue35478;
use issue35478;
create table src (k bigint primary key);
insert into src select result from generate_series(1,10000) g;
create sequence s as bigint start with 1;
with d as (select k, nextval('s') as x from src)
select cast(x as signed) as n from d where x = currval('s');
select cast(nextval('s') as signed) as n;
select cast(x as signed) as n from (select nextval('s') as x from src) d where x = lastval();
select cast(nextval('s') as signed) as n;
drop database issue35478;
