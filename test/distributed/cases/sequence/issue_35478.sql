-- The outer observer must see only the final allocation, across batch boundaries.
drop database if exists issue35478_view;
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
create sequence branch_s start 1;
select cast(count(distinct currval('branch_s')) as signed) as n
from (select nextval('branch_s') x from src where k=1
union all select nextval('branch_s') x from src) d where x is not null;
select cast(nextval('branch_s') as signed) as n;
create sequence filter_s start 1;
select cast(count(distinct currval('filter_s')) as signed) as n
from (select k from src where nextval('filter_s') is not null) d;
create sequence small_s as bigint maxvalue 9000 start 1 no cycle;
select cast(currval('branch_s') as signed) as n
from (select nextval('small_s') x from src) d where x is not null limit 1;
create sequence unused_s start 1;
select cast(count(x) as signed) as n from (select nextval('unused_s') x from src) d
where currval('branch_s')='0';
select cast(nextval('unused_s') as signed) as n;
create database issue35478_view;
use issue35478_view;
create sequence s start 1;
create table src(k bigint primary key);
insert into src values (1);
create view v as select nextval('s') x from src;
use issue35478;
select cast(count(x) as signed) as n from issue35478_view.v where currval('s')='0';
set enable_remap_hint = 1;
/*+ {"remapdb":{"issue35478":"issue35478_view"}} */ select cast(count(x) as signed) as n from v where currval('s')='0';
set enable_remap_hint = 0;
use issue35478_view;
select cast(nextval('s') as signed) as n;
select cast(count(x) as signed) as n from (select setval('s','900',false) x from src) d where currval('s')='0';
select cast(count(x) as signed) as n from (select setval('s','700',0) x from src) d where lastval()='0';
select cast(nextval('s') as signed) as n;
create sequence untouched start 1;
select cast(count(x) + count(y) as signed) as n
from (select setval('s','900',null) x, nextval('untouched') y from src) d where currval('s')='0';
select cast(nextval('untouched') as signed) as n;
drop database issue35478_view;
drop database issue35478;
