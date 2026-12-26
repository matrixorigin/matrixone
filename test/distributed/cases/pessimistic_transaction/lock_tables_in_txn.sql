drop database if exists issue_23129;
create database issue_23129;
use issue_23129;

create table txn_lock_table (id int primary key, note varchar(20));
insert into txn_lock_table values (1, 'read');

start transaction;
lock tables txn_lock_table read;
select * from txn_lock_table order by id;
unlock tables;
commit;

start transaction;
lock tables txn_lock_table write;
insert into txn_lock_table values (2, 'write');
select * from txn_lock_table order by id;
unlock tables;
commit;

select * from txn_lock_table order by id;

start transaction;
insert into txn_lock_table values (3, 'before_lock');
lock tables txn_lock_table write;
rollback;
select * from txn_lock_table order by id;

start transaction;
lock tables txn_lock_table write;
insert into txn_lock_table values (4, 'before_unlock');
unlock tables;
rollback;
select * from txn_lock_table order by id;

set autocommit = 1;
lock tables txn_lock_table write;
update txn_lock_table set note = 'committed' where id = 1;
rollback;
select note from txn_lock_table where id = 1;
unlock tables;

set autocommit = 0;
lock tables txn_lock_table write;
update txn_lock_table set note = 'rolled back' where id = 1;
rollback;
select note from txn_lock_table where id = 1;
unlock tables;
set autocommit = 1;

lock tables txn_lock_table read;
truncate table txn_lock_table;
select * from txn_lock_table for update;
select note from txn_lock_table where id = 1;
unlock tables;

lock tables txn_lock_table write;
alter table txn_lock_table add column extra int default 0;
update txn_lock_table set extra = 10 where id = 1;
unlock tables;
select id from txn_lock_table where extra = 10;

drop database issue_23129;
