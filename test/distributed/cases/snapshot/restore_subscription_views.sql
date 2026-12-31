drop snapshot if exists rv_cluster;
drop account if exists rv_reader;
drop publication if exists rv_orders;
drop database if exists rv_source;
create account rv_reader admin_name 'admin' identified by '111';
create database rv_source;
create table rv_source.rv_orders (id int primary key);
insert into rv_source.rv_orders values (1);
create publication rv_orders database rv_source table rv_orders account rv_reader;

-- @session:id=1&user=rv_reader:admin&password=111
create database rv_sub from sys publication rv_orders;
create database app;
create view app.proxy as select id from rv_sub.rv_orders;
create view app.report as select id from app.proxy;
create view app.cte_proxy as with chosen as (select id from rv_sub.rv_orders) select id from chosen;
create view app.cte_report as select id from app.cte_proxy;
create table app.local_rows(id int primary key);
insert into app.local_rows values(99);
create view app.ordinary as select id from app.local_rows;
select id from app.report;
select id from app.cte_report;
select id from app.ordinary;
-- @session
create snapshot rv_cluster for cluster;
-- @session:id=2&user=rv_reader:admin&password=111
drop view app.cte_report;
drop view app.cte_proxy;
drop view app.report;
drop view app.proxy;
drop database rv_sub;
drop view app.ordinary;
update app.local_rows set id=100;
-- @session
insert into rv_source.rv_orders values (2);
restore cluster {snapshot='rv_cluster'};
-- @session:id=3&user=rv_reader:admin&password=111
select id from rv_sub.rv_orders order by id;
select id from app.proxy order by id;
select id from app.report order by id;
select id from app.cte_report order by id;
select id from app.ordinary order by id;
-- @session
drop snapshot rv_cluster;
drop account rv_reader;
drop publication rv_orders;
drop database rv_source;
