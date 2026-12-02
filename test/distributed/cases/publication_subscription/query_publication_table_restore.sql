drop snapshot if exists qp_table_restore_snap;
drop snapshot if exists qp_table_restore_replaced;
drop publication if exists qp_table_restore_join;
drop publication if exists qp_table_restore_retired;
drop database if exists qp_table_restore;
drop account if exists qp_table_restore_reader;
drop account if exists qp_table_restore_revoked;
create account qp_table_restore_reader admin_name 'admin' identified by '111';
create account qp_table_restore_revoked admin_name 'admin' identified by '111';

create database qp_table_restore;
create table qp_table_restore.orders(id int primary key, customer_id int);
create table qp_table_restore.customers(id int primary key, label varchar(10));
insert into qp_table_restore.orders values (1,10);
insert into qp_table_restore.customers values (10,'old peer');
create publication qp_table_restore_join database qp_table_restore query
    (select o.id as order_id, c.label from orders o join customers c on o.customer_id = c.id)
    account qp_table_restore_reader, qp_table_restore_revoked;
create publication qp_table_restore_retired database qp_table_restore query
    (select id from orders) account qp_table_restore_reader;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
create database qp_table_sub from sys publication qp_table_restore_join;
select * from qp_table_sub.qp_table_restore_join;
-- @session
-- @session:id=2&user=qp_table_restore_revoked:admin&password=111
create database qp_table_sub from sys publication qp_table_restore_join;
select * from qp_table_sub.qp_table_restore_join;
-- @session

-- 恢复换过物理 ID 的源，JOIN 的另一边保留当前数据和绑定。
create snapshot qp_table_restore_snap for table qp_table_restore orders;
truncate table qp_table_restore.orders;
insert into qp_table_restore.orders values (2,10);
truncate table qp_table_restore.customers;
insert into qp_table_restore.customers values (10,'new peer');
alter publication qp_table_restore_join account drop qp_table_restore_revoked;
drop publication qp_table_restore_retired;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_sub.qp_table_restore_join;
-- @session
restore table qp_table_restore.orders{snapshot='qp_table_restore_snap'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_sub.qp_table_restore_join;
-- @session
-- @session:id=2&user=qp_table_restore_revoked:admin&password=111
select * from qp_table_sub.qp_table_restore_join;
-- @session
select pub_name, account_list from mo_catalog.mo_pubs
    where account_id = 0 and database_name = 'qp_table_restore' order by pub_name;

-- 再次恢复同一快照，使用同一发布的历史绑定核对已重建过的源表。
update qp_table_restore.orders set id=3 where id=1;
restore table qp_table_restore.orders{snapshot='qp_table_restore_snap'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_sub.qp_table_restore_join;
-- @session

-- 同名同型的替换列仍是不同的列，原有发布保持失效。
create snapshot qp_table_restore_replaced for table qp_table_restore orders;
alter table qp_table_restore.orders drop column customer_id;
alter table qp_table_restore.orders add column customer_id int;
restore table qp_table_restore.orders{snapshot='qp_table_restore_replaced'};
select * from qp_table_restore.orders;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_sub.qp_table_restore_join;
drop database qp_table_sub;
-- @session
-- @session:id=2&user=qp_table_restore_revoked:admin&password=111
drop database qp_table_sub;
-- @session

drop snapshot qp_table_restore_replaced;
drop snapshot qp_table_restore_snap;
drop publication qp_table_restore_join;
drop database qp_table_restore;
drop account qp_table_restore_reader;
drop account qp_table_restore_revoked;
