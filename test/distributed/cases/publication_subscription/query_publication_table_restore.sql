drop snapshot if exists qp_table_restore_staging;
drop snapshot if exists qp_table_restore_snap;
drop snapshot if exists qp_table_restore_replaced;
drop snapshot if exists qp_table_restore_before;
drop snapshot if exists qp_table_restore_between;
drop snapshot if exists qp_table_restore_before_replacement;
drop snapshot if exists qp_table_restore_copy_before;
drop snapshot if exists qp_table_restore_copy_after;
drop publication if exists qp_table_restore_join;
drop publication if exists qp_table_restore_new;
drop publication if exists qp_table_restore_new_replacement;
drop publication if exists qp_table_restore_retired;
drop publication if exists qp_table_restore_copy_columns;
drop publication if exists qp_table_restore_copy_rows;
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

-- 同库未发布的 staging 表可恢复，已发布的 JOIN 保持当前绑定。
create table qp_table_restore.staging(id int primary key);
insert into qp_table_restore.staging values (9);
create snapshot qp_table_restore_staging for table qp_table_restore staging;
drop table qp_table_restore.staging;
restore table qp_table_restore.staging{snapshot='qp_table_restore_staging'};
select id from qp_table_restore.staging;
update qp_table_restore.staging set id = 8;
restore table qp_table_restore.staging{snapshot='qp_table_restore_staging'};
select id from qp_table_restore.staging;
drop snapshot qp_table_restore_staging;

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

-- 恢复注册前的两个物理版本，包括同名旧发布仍存在的快照。
create table qp_table_restore.before_registration(id int primary key, amount int);
insert into qp_table_restore.before_registration values (1,10);
create publication qp_table_restore_new database qp_table_restore query
    (select id, amount from before_registration) account qp_table_restore_revoked;
create snapshot qp_table_restore_before for table qp_table_restore before_registration;
drop publication qp_table_restore_new;
truncate table qp_table_restore.before_registration;
insert into qp_table_restore.before_registration values (2,20);
create snapshot qp_table_restore_between for table qp_table_restore before_registration;
truncate table qp_table_restore.before_registration;
insert into qp_table_restore.before_registration values (3,30);
create publication qp_table_restore_new database qp_table_restore query
    (select id, amount from before_registration) account qp_table_restore_reader;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
create database qp_table_sub from sys publication qp_table_restore_new;
select * from qp_table_sub.qp_table_restore_new;
-- @session
restore table qp_table_restore.before_registration{snapshot='qp_table_restore_before'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_sub.qp_table_restore_new;
-- @session
restore table qp_table_restore.before_registration{snapshot='qp_table_restore_between'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_sub.qp_table_restore_new;
-- @session
update qp_table_restore.before_registration set amount=40;
restore table qp_table_restore.before_registration{snapshot='qp_table_restore_between'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_sub.qp_table_restore_new;
drop database qp_table_sub;
-- @session

-- 注册之前的 COPY 改变列序号。两份快照都没有发布定义，恢复时使用实际继承的列。
create table qp_table_restore.copy_source(id int primary key, amount int, label varchar(10));
insert into qp_table_restore.copy_source values (1,10,'before');
create snapshot qp_table_restore_copy_before for table qp_table_restore copy_source;
alter table qp_table_restore.copy_source add column prefix int default 8 first, algorithm=copy;
update qp_table_restore.copy_source set amount=20, label='after';
insert into qp_table_restore.copy_source(id,amount,label) values (2,30,'second');
create snapshot qp_table_restore_copy_after for table qp_table_restore copy_source;
create publication qp_table_restore_copy_columns database qp_table_restore query
    (select id, amount, label from copy_source) account qp_table_restore_reader;
create publication qp_table_restore_copy_rows database qp_table_restore query
    (select 1 as marker from copy_source) account qp_table_restore_reader;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
create database qp_table_copy_columns_sub from sys publication qp_table_restore_copy_columns;
create database qp_table_copy_rows_sub from sys publication qp_table_restore_copy_rows;
select * from qp_table_copy_columns_sub.qp_table_restore_copy_columns order by id;
select count(*) from qp_table_copy_rows_sub.qp_table_restore_copy_rows;
-- @session
restore table qp_table_restore.copy_source{snapshot='qp_table_restore_copy_before'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_copy_columns_sub.qp_table_restore_copy_columns order by id;
select count(*) from qp_table_copy_rows_sub.qp_table_restore_copy_rows;
-- @session
restore table qp_table_restore.copy_source{snapshot='qp_table_restore_copy_after'};
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_copy_columns_sub.qp_table_restore_copy_columns order by id;
select count(*) from qp_table_copy_rows_sub.qp_table_restore_copy_rows;
drop database qp_table_copy_columns_sub;
drop database qp_table_copy_rows_sub;
-- @session
drop publication qp_table_restore_copy_columns;
drop publication qp_table_restore_copy_rows;
drop snapshot qp_table_restore_copy_before;
drop snapshot qp_table_restore_copy_after;

-- 同一事务中的列替换终止截断证明。随后截断可以重用列号。
create table qp_table_restore.before_replacement(id int primary key, amount int);
insert into qp_table_restore.before_replacement values (1,10);
create snapshot qp_table_restore_before_replacement for table qp_table_restore before_replacement;
begin;
truncate table qp_table_restore.before_replacement;
alter table qp_table_restore.before_replacement drop column amount;
alter table qp_table_restore.before_replacement add column amount int;
commit;
truncate table qp_table_restore.before_replacement;
insert into qp_table_restore.before_replacement values (2,20);
create publication qp_table_restore_new_replacement database qp_table_restore query
    (select id, amount from before_replacement) account qp_table_restore_reader;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
create database qp_table_sub from sys publication qp_table_restore_new_replacement;
select * from qp_table_sub.qp_table_restore_new_replacement;
-- @session
restore table qp_table_restore.before_replacement{snapshot='qp_table_restore_before_replacement'};
select * from qp_table_restore.before_replacement;
-- @session:id=1&user=qp_table_restore_reader:admin&password=111
select * from qp_table_sub.qp_table_restore_new_replacement;
drop database qp_table_sub;
-- @session

drop publication qp_table_restore_new_replacement;
drop publication qp_table_restore_new;
drop snapshot qp_table_restore_before_replacement;
drop snapshot qp_table_restore_between;
drop snapshot qp_table_restore_before;
drop snapshot qp_table_restore_replaced;
drop snapshot qp_table_restore_snap;
drop publication qp_table_restore_join;
drop database qp_table_restore;
drop account qp_table_restore_reader;
drop account qp_table_restore_revoked;
