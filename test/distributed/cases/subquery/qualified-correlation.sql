-- @case
-- @desc: Correlated references retain their database across nested scopes and writes
-- @label:bvt
drop database if exists corr_dst;
drop database if exists corr_src;
create database corr_dst;
create database corr_src;
use corr_dst;
create table orders(id int primary key, v int);
create table corr_src.orders(id int primary key, v int);
insert into orders values (1,10),(2,20),(3,30);
insert into corr_src.orders values (1,99),(4,44);
select id from orders where exists (select 1 from corr_src.orders where corr_dst.orders.id=corr_src.orders.id) order by id;
start transaction;
delete from orders where exists (select 1 from corr_src.orders where corr_dst.orders.id=corr_src.orders.id);
select id,v from orders order by id;
rollback;
select id,v from orders order by id;
update orders set v=v+1 where exists (select 1 from corr_src.orders where corr_dst.orders.id=corr_src.orders.id);
select id,v from orders order by id;
delete from corr_src.orders where id=1;
delete from orders where exists (select 1 from corr_src.orders where corr_dst.orders.id=corr_src.orders.id);
select id,v from orders order by id;
insert into corr_src.orders values (2,55);
create view order_view as select * from orders;
create view corr_src.order_view as select * from corr_src.orders;
select id from order_view where exists (select 1 from corr_src.order_view where corr_dst.order_view.id=corr_src.order_view.id) order by id;
select id from orders where exists (select 1 from (select id from corr_src.orders) orders where corr_dst.orders.id=orders.id) order by id;
drop database corr_src;
drop database corr_dst;
