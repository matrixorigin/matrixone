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
-- A cascade may delete a self-referencing chain when every dependent row is covered.
create table complete_accounts(id int primary key);
create table complete_comments(id int primary key,uid int,pid int,foreign key(uid) references complete_accounts(id) on delete cascade,foreign key(pid) references complete_comments(id) on delete cascade);
-- A surviving external RESTRICT reference to an indirect descendant must block the whole delete.
create table complete_refs(id int primary key,comment_id int,foreign key(comment_id) references complete_comments(id) on delete restrict);
create table complete_grandchildren(id int primary key,comment_id int,foreign key(comment_id) references complete_comments(id) on delete cascade);
insert into complete_accounts values(1),(2),(3);
insert into complete_comments values(11,1,null),(12,2,11),(13,3,12);
insert into complete_refs values(1,12);
insert into complete_grandchildren values(1,13);
delete from complete_accounts where id=1;
select * from complete_accounts order by id;
select * from complete_comments order by id;
select * from complete_grandchildren order by id;
delete from complete_refs where id=1;
delete from complete_accounts where id=1;
select * from complete_accounts order by id;
select * from complete_comments order by id;
select * from complete_grandchildren order by id;
-- REPLACE must remove a fully covered descendant set and leave the replacement parent.
insert into complete_accounts values(1);
insert into complete_comments values(31,1,null),(32,2,31);
replace into complete_accounts values(1);
select * from complete_accounts order by id;
select * from complete_comments order by id;
-- Direct self-referential DELETE must still remove the complete descendant set.
insert into complete_comments values(41,2,null),(42,3,41);
delete from complete_comments where id=41;
select * from complete_comments order by id;
drop database dml_guard_test;
