drop snapshot if exists qp_table_restore_before;
drop snapshot if exists qp_table_restore_between;
drop publication if exists qp_table_restore_join;
drop publication if exists qp_table_restore_after_copy;
drop publication if exists qp_table_restore_rows;
drop publication if exists qp_table_restore_live_stale;
drop publication if exists qp_table_restore_history_stale;
drop publication if exists qp_table_restore_replacement;
drop database if exists qp_table_restore;
drop account if exists qp_table_restore_reader;
create account qp_table_restore_reader admin_name 'admin' identified by '111';
create database qp_table_restore;
create table qp_table_restore.orders(id int primary key, customer_id int, flag int);
create table qp_table_restore.customers(id int primary key, label varchar(12));
insert into qp_table_restore.orders values (1, 10, 7);
insert into qp_table_restore.customers values (10, 'old peer');

-- 快照先于发布。恢复 orders 后，JOIN 仍读取 customers 的当前数据。
create snapshot qp_table_restore_before for table qp_table_restore orders;
create publication qp_table_restore_join database qp_table_restore query
    (select o.id as order_id, c.label from orders o join customers c on o.customer_id = c.id)
    account qp_table_restore_reader comment 'keep publication';
-- 一个发布依赖当前改名的列，另一个依赖快照之后新增的列。
alter table qp_table_restore.orders add column extra int default 8 first, algorithm=copy;
create publication qp_table_restore_live_stale database qp_table_restore query
    (select flag from orders) account qp_table_restore_reader;
create publication qp_table_restore_history_stale database qp_table_restore query
    (select extra from orders) account qp_table_restore_reader;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
create database qp_table_restore_sub from sys publication qp_table_restore_join;
create database qp_table_restore_live_sub from sys publication qp_table_restore_live_stale;
create database qp_table_restore_history_sub from sys publication qp_table_restore_history_stale;
select * from qp_table_restore_sub.qp_table_restore_join;
select * from qp_table_restore_live_sub.qp_table_restore_live_stale;
select * from qp_table_restore_history_sub.qp_table_restore_history_stale;
-- @session
-- 在首次恢复前保存第一次 COPY 的版本，再执行一次兼容 COPY。
update qp_table_restore.orders set id = 3;
create snapshot qp_table_restore_between for table qp_table_restore orders;
alter table qp_table_restore.orders add column second_extra int, algorithm=copy;
alter table qp_table_restore.orders rename column flag to renamed_flag, algorithm=inplace;
-- 两个快照都早于这条发布。COPY FIRST 改变所发布列的序号。
create publication qp_table_restore_after_copy database qp_table_restore query
    (select id, customer_id from orders) account qp_table_restore_reader;
create publication qp_table_restore_rows database qp_table_restore query
    (select 1 as marker from orders) account qp_table_restore_reader;
update qp_table_restore.orders set id = 2;
insert into qp_table_restore.orders(id, customer_id, renamed_flag) values (6, 10, 7);
update qp_table_restore.customers set label = 'live peer';
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
create database qp_table_restore_after_copy_sub from sys publication qp_table_restore_after_copy;
create database qp_table_restore_rows_sub from sys publication qp_table_restore_rows;
select * from qp_table_restore_after_copy_sub.qp_table_restore_after_copy order by id;
select count(*) from qp_table_restore_rows_sub.qp_table_restore_rows;
-- @session
restore table qp_table_restore.orders{snapshot='qp_table_restore_before'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_restore_sub.qp_table_restore_join;
select * from qp_table_restore_after_copy_sub.qp_table_restore_after_copy;
select count(*) from qp_table_restore_rows_sub.qp_table_restore_rows;
select * from qp_table_restore_live_sub.qp_table_restore_live_stale;
select * from qp_table_restore_history_sub.qp_table_restore_history_stale;
drop database qp_table_restore_live_sub;
drop database qp_table_restore_history_sub;
-- @session
drop publication qp_table_restore_live_stale;
drop publication qp_table_restore_history_stale;

-- 重复恢复较早快照，再恢复属于原始逻辑表的中间版本。
update qp_table_restore.orders set id = 5;
restore table qp_table_restore.orders{snapshot='qp_table_restore_before'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_restore_sub.qp_table_restore_join;
select * from qp_table_restore_after_copy_sub.qp_table_restore_after_copy;
-- @session
restore table qp_table_restore.orders{snapshot='qp_table_restore_between'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_restore_sub.qp_table_restore_join;
select * from qp_table_restore_after_copy_sub.qp_table_restore_after_copy;
drop database qp_table_restore_after_copy_sub;
drop database qp_table_restore_rows_sub;
-- @session
drop publication qp_table_restore_after_copy;
drop publication qp_table_restore_rows;
select pub_name, account_list, comment from mo_catalog.mo_pubs
    where account_id = 0 and database_name = 'qp_table_restore' order by pub_name;

-- 同名、同列定义的新表可以发布，恢复另一来源不能重绑新发布。
drop table qp_table_restore.orders;
create table qp_table_restore.orders(id int primary key, customer_id int);
insert into qp_table_restore.orders values (4, 10);
create publication qp_table_restore_replacement database qp_table_restore query
    (select id from orders) account qp_table_restore_reader;
create publication qp_table_restore_rows database qp_table_restore query
    (select 1 as marker from orders) account qp_table_restore_reader;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
create database qp_table_restore_new_sub from sys publication qp_table_restore_replacement;
create database qp_table_restore_rows_sub from sys publication qp_table_restore_rows;
select * from qp_table_restore_new_sub.qp_table_restore_replacement;
select count(*) from qp_table_restore_rows_sub.qp_table_restore_rows;
-- @session
restore table qp_table_restore.orders{snapshot='qp_table_restore_before'};
select id from qp_table_restore.orders;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_restore_new_sub.qp_table_restore_replacement;
select count(*) from qp_table_restore_rows_sub.qp_table_restore_rows;
select * from qp_table_restore_sub.qp_table_restore_join;
drop database qp_table_restore_new_sub;
drop database qp_table_restore_rows_sub;
drop database qp_table_restore_sub;
-- @session

drop snapshot qp_table_restore_before;
drop snapshot qp_table_restore_between;
drop publication qp_table_restore_join;
drop publication qp_table_restore_replacement;
drop publication qp_table_restore_rows;
drop database qp_table_restore;
drop account qp_table_restore_reader;
