drop database if exists dml_guard_test;
create database dml_guard_test;
use dml_guard_test;

-- Reject explicit partition selection before modifying any rows.
create table pr(id int primary key,v int) partition by range(id)(partition p0 values less than (3),partition p1 values less than maxvalue);
insert into pr values(1,10),(4,40);
insert into pr partition(p0) values(2,20),(5,50);
replace into pr partition(p0) values(4,999);
delete from pr partition(p0);
select * from pr order by id;
-- Cross-table cascades must not orphan self-referencing children.
create table accounts(id int primary key);
create table comments(id int primary key,uid int,pid int,foreign key(uid) references accounts(id) on delete cascade,foreign key(pid) references comments(id) on delete cascade);
insert into accounts values(1),(2),(3);
insert into comments values(11,1,null),(12,2,11),(13,3,12);
delete from accounts where id=3;
delete from accounts where id=1;
select * from accounts order by id;
select * from comments order by id;
drop database dml_guard_test;
