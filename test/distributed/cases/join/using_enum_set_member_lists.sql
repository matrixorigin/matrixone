-- JOIN USING and NATURAL JOIN compare the stored values of ENUM and SET columns.
-- Columns whose member lists number a label differently are an error (issue #35528).
drop database if exists using_enum_set;
create database using_enum_set;
use using_enum_set;
create table a (id int primary key, e enum('red','blue'), s set('x','y'));
create table b (id int primary key, e enum('blue','red'), s set('y','x'));
create table same_list (id int primary key, e enum('red','blue'), s set('x','y'));
create table appended (id int primary key, e enum('red','blue','green'), s set('x','y','z'));
create table other_case (id int primary key, e enum('Red','BLUE'), s set('X','Y'));
create table inserted (id int primary key, e enum('green','red','blue'));
create table numbers (id int primary key, e int);
insert into a values (1,'red','x'),(2,'blue','x,y'),(3,null,null);
insert into b values (1,'red','x'),(2,'blue','x,y'),(3,null,null);
insert into same_list select * from a;
insert into appended values (1,'red','x'),(2,'blue','x,y'),(4,'green','z');
insert into other_case values (1,'Red','X'),(2,'BLUE','X,Y');
insert into inserted values (1,'red'),(2,'blue');
insert into numbers values (1,1),(2,2);

-- different numbering
select a.id, b.id from a join b using (e);
select a.id, b.id from a join b using (s);
select a.id, b.id from b join a using (e);
select a.id from a join b using (id, e);
select id from a natural join b;
select a.id from a left join b using (e);
select a.id from a right join b using (e);
select e from a full join b using (e);
select id from a natural left join b;
select a.id from a join inserted using (e);
select count(*) from a full join appended using (e) join b using (e);
prepare p1 from 'select a.id from a join b using (e)';
-- the columns that two tables share by accident
create table orders (order_id int primary key, customer int, status enum('open','paid'));
create table customers (customer int primary key, status enum('active','closed'));
insert into orders values (1,7,'open');
insert into customers values (7,'active');
select order_id from orders natural join customers;
select order_id from orders join customers using (customer);
-- the way out
select a.id, b.id from a join b on a.e = b.e order by a.id;
select a.id, b.id from a join b on a.s = b.s order by a.id;
select a.id from a join b using (id) where a.e = b.e order by a.id;
select a.id from a join b on a.id = b.id and a.e = b.e and a.s = b.s order by a.id;

-- same numbering
select a.id, t.id from a join same_list t using (e) order by a.id;
select a.id, t.id from a join same_list t using (s) order by a.id;
select id, e, s from a natural join same_list order by id;
select a.id, t.id from a join appended t using (e) order by a.id;
select a.id, t.id from appended t join a using (s) order by a.id;
select e, a.id, t.id from a full join appended t using (e) order by e, a.id, t.id;
select a.id, t.id from a join other_case t using (e) order by a.id;
select a.id, t.id from a join numbers t using (e) order by a.id;
select x.id, y.id from (select * from a) x join (select * from b) y using (e) order by x.id;

-- ENUM against SET is not affected
create table set2 (id int primary key, e set('red','blue'));
insert into set2 values (1,'red'),(2,'blue'),(3,'red,blue');
select a.id, t.id from a join set2 t using (e) order by a.id;

-- a view keeps its definition; reading it is the error
create view v as select a.id, a.e from a join b using (e);
create view v2 as select id from v;
show create view v;
desc v;
select * from v;
select * from v2;
create or replace view v as select a.id, a.e from a join b on a.e = b.e;
select * from v2 order by id;

-- the binary collation tells the case apart
create table bin1 (id int, e enum('red','blue') collate utf8mb4_bin);
create table bin2 (id int, e enum('Red','BLUE') collate utf8mb4_bin);
insert into bin1 values (1,'red');
insert into bin2 values (1,'Red');
select count(*) from bin1 join bin2 using (e);
select count(*) from bin1 join bin2 on bin1.e = bin2.e;

-- a column merged by FULL JOIN stands for all its tables, also for the longer list
create table short1 (e enum('red'), s set(''));
create table blue2 (e enum('red','blue'), s set('','blue'));
create table green2 (e enum('red','green'), s set('','green'));
insert into blue2 values ('blue','blue');
insert into green2 values ('green','green');
select count(*) from short1 full join blue2 using (e) join green2 using (e);
select count(*) from blue2 full join short1 using (e) join green2 using (e);
select count(*) from short1 full join blue2 using (s) join green2 using (s);
select count(*) from blue2 full join short1 using (s) join green2 using (s);
select count(*) from short1 full join blue2 using (e) join blue2 x using (e);
select count(*) from short1 full join blue2 using (s) join blue2 x using (s);
drop database using_enum_set;
