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
select id from app.report;
-- @session
create snapshot rv_cluster for cluster;
-- @session:id=2&user=rv_reader:admin&password=111
drop view app.report;
drop view app.proxy;
drop database rv_sub;
-- @session
insert into rv_source.rv_orders values (2);
restore cluster {snapshot='rv_cluster'};
-- @session:id=3&user=rv_reader:admin&password=111
select id from rv_sub.rv_orders order by id;
select id from app.proxy order by id;
select id from app.report order by id;
-- @session
drop snapshot rv_cluster;
drop account rv_reader;
drop publication rv_orders;
drop database rv_source;
