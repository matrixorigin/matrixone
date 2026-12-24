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

-- A filtered self-cascade checks for children. Leaves are safe to delete.
create table tree(id int primary key,parent_id int,constraint fk_self foreign key(parent_id) references tree(id) on delete cascade);
insert into tree values(1,null),(2,1),(3,2);
delete from tree where id=1;
delete from tree order by id limit 1;
select * from tree order by id;

-- A full delete covers every descendant but still has to check other tables.
create table leaf(id int primary key,tid int,foreign key(tid) references tree(id) on delete restrict);
insert into leaf values (1,3);
delete from tree;
select * from tree order by id;
drop table leaf;
delete from tree where id=3;
select * from tree order by id;
delete from tree;
select count(*) from tree;

-- A cascade from another table must check only the comments it would delete.
create table accounts(id int primary key);
create table comments(id int primary key,uid int,pid int,foreign key(uid) references accounts(id) on delete cascade,foreign key(pid) references comments(id) on delete cascade);
insert into accounts values(1),(2),(3);
insert into comments values(11,1,null),(12,2,11),(13,3,12);
delete from accounts where id=3;
delete from accounts where id=1;
select * from accounts order by id;
select * from comments order by id;

-- Reject unsafe operations on related tables and retain normal cascades.
create table p(id int primary key,v int);
create table t(id int primary key,pid int,constraint fk foreign key(pid) references p(id) on delete restrict on update cascade);
insert into p values(1,10),(2,20);
insert into t values(1,1),(2,1),(3,2);
delete t,p from p join t on t.pid=p.id and t.id=1 where p.id=1;
update ignore p set id=case id when 1 then 2 else 3 end,v=v+1 order by id;
select * from p order by id;
select * from t order by id;
update ignore p set v=v+1 where id=1;
update p set id=3 where id=2;
select * from p order by id;
select * from t order by id;

-- Each group matches 10 rows. The filter retains 19 of 40 residues.
create table a1(id int primary key,a int,b int);
create table a2(id int primary key,a int,b int);
insert into a1 select result,result%1000,result%40-8 from generate_series(1,30000) g;
insert into a2 select result,result%1000,result%7 from generate_series(1,10000) g;
select count(*),sum(z.c) from a1 x join (select a,count(*) c from a2 group by a) z on x.a=z.a where not (x.b between -4 and 15 or x.b between 1 and 3 or x.b=20);
drop database dml_guard_test;
