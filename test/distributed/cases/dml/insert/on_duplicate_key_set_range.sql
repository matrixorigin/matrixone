-- ON DUPLICATE KEY UPDATE checks the numbers that it stores in SET columns (#35794).
drop database if exists odku_set_range;
create database odku_set_range;
use odku_set_range;
create table t (id int primary key, s set('a','b'), wide set('x','y','z','c'), n int, u bigint unsigned, d decimal(10,2), v varchar(10), key (s));
insert into t(id,s,wide,n,u,d,v) values (1,'b','c',9,9,9,'9');

-- numbers with bits that have no label
insert into t(id) values (1) on duplicate key update s = 9;
insert into t(id) values (1) on duplicate key update s = 4;
insert into t(id) values (1) on duplicate key update s = n;
insert into t(id) values (1) on duplicate key update s = u;
insert into t(id) values (1) on duplicate key update s = d;
insert into t(id) values (1) on duplicate key update s = v;
insert into t(id) values (1) on duplicate key update s = wide;
insert into t(id) values (1) on duplicate key update s = s | 4;
insert into t(id) values (1) on duplicate key update s = 1, s = 5;
insert into t(id) values (1) on duplicate key update n = 1, s = if(n = 1, 8, 1);
insert into t(id,n) values (3,1),(1,8) on duplicate key update s = values(n);
insert into t(id) select 1 on duplicate key update s = (select 9);
prepare p from 'insert into t(id) values (1) on duplicate key update s = ?';
set @nine = 9, @three = 3, @zero = 0;
execute p using @nine;
select id, s, s + 0, n from t;

-- only the number that is stored in the end counts
insert into t(id) values (1) on duplicate key update s = 9, s = 2;
select id, s, s + 0, n from t;
create table plain (id int primary key, s set('a','b'), n int, u bigint unsigned);
insert into plain values (1,'a',1,1);
insert into plain(id,n) values (1,9),(1,3) on duplicate key update s = values(n);
insert into plain(id,n) values (1,3),(1,9) on duplicate key update s = values(n);
insert into plain(id,s,n) values (2,'a',9),(2,'a',9),(2,'a',2) on duplicate key update s = values(n);
insert into plain(id,s,n) values (3,'a',2),(3,'a',2),(3,'a',9) on duplicate key update s = values(n);
insert into plain(id) values (1) on duplicate key update s = 9, u = s, s = 1;
select id, s, s + 0, n, u from plain order by id;

-- the same if a subquery is among the assignments
create table src (id int primary key, u bigint unsigned, n int);
insert into src values (1,9,9),(2,2,2);
insert into plain(id) values (1) on duplicate key update s = (select u from src where id = 1);
insert into plain(id) values (1) on duplicate key update s = (select n from src where id = 1);
insert into plain(id) values (1) on duplicate key update s = u, n = (select 1);
insert into plain(id) values (1) on duplicate key update s = 9, n = (select 1);
insert into plain(id) values (1) on duplicate key update s = 9, s = s;
insert into plain(id,n) values (1,9),(1,9) on duplicate key update s = values(n);
insert into plain(id,n) values (5,1),(5,2),(5,9) on duplicate key update s = values(n), u = (select 1);
insert into plain(id,u) values (1,9) on duplicate key update s = values(u), n = (select 1);
insert into plain(id,n) values (1,3),(1,9) on duplicate key update s = values(n), u = (select 1);
select id, s, s + 0, n, u from plain order by id;
insert into plain(id,n) values (1,9),(1,3) on duplicate key update s = values(n), u = (select 5);
insert into plain(id) values (2) on duplicate key update s = 9, u = s, s = 1, n = (select 6);
insert into plain(id) values (3) on duplicate key update s = (select u from src where id = 2);
insert into plain(id,n) values (4,1),(4,9),(4,2) on duplicate key update s = values(n), u = (select 1);
select id, s, s + 0, n, u from plain order by id;

-- a row without a conflict is not affected
insert into t(id,s) values (2,'a') on duplicate key update s = 9;
select id, s, s + 0 from t order by id;

-- numbers with labels, 0 and NULL
insert into t(id) values (1) on duplicate key update s = 3;
select s, s + 0 from t where id = 1;
insert into t(id) values (1) on duplicate key update s = n - 8;
select s, s + 0 from t where id = 1;
insert into t(id) values (1) on duplicate key update s = s | 2, u = s;
select s, s + 0, u from t where id = 1;
insert into t(id) values (1) on duplicate key update s = 0;
select s, s + 0 from t where id = 1;
insert into t(id) values (1) on duplicate key update s = null;
select s, s + 0 from t where id = 1;
execute p using @three;
select s, s + 0 from t where id = 1;
execute p using @zero;
select s, s + 0 from t where id = 1;
deallocate prepare p;
insert into t(id) values (1) on duplicate key update s = u;
select id from t where s = 'a,b';

-- a generated column reads the labels
create table gen (id int primary key, s set('a','b'), g varchar(20) generated always as (concat(s,'!')) stored);
insert into gen(id,s) values (1,'a');
insert into gen(id) values (1) on duplicate key update s = 9;
insert into gen(id) values (1) on duplicate key update s = 3;
select id, s, s + 0, g from gen;

-- an error that the statement had before is still the one that is reported
create table checked (id int primary key, s set('a','b'), n int not null, k int unique, check (n > 0));
insert into checked values (1,'a',1,1),(2,'a',1,2);
insert into checked(id,n) values (1,1) on duplicate key update s = 9, n = -1;
insert into checked(id,n) values (1,1) on duplicate key update s = 9, n = null;
insert into checked(id,n) values (1,1) on duplicate key update s = 9, k = 2;
insert ignore into checked(id,n) values (1,1),(2,1) on duplicate key update s = if(id = 1, 9, 2), n = if(id = 1, -1, 5);
select id, s, s + 0, n, k from checked order by id;
create table parent (id int primary key);
create table child (id int primary key, pid int, s set('a','b'), foreign key (pid) references parent(id));
insert into parent values (1);
insert into child values (1,1,'a');
insert into child(id,pid) values (1,1),(2,99) on duplicate key update s = 9;
insert into child(id) values (1) on duplicate key update s = 9, pid = 99;
insert into child(id) values (1) on duplicate key update s = 9;
select * from child;
set session group_concat_max_len = 4;
insert into plain(id,n) select 1, length(group_concat(n)) from (select 12345678 as n) as many on duplicate key update s = 9;
set session group_concat_max_len = default;

-- without strict mode it is an error too
create table loose (id int primary key, s set('a','b'), n int);
insert into loose values (1,'a',1),(2,'a',1),(3,'a',1);
prepare p from 'insert into loose(id) values (2) on duplicate key update s = ?';
prepare q from 'insert into loose(id, s) values (4, ?)';
set @old_sql_mode = @@sql_mode;
set session sql_mode = '';
insert into loose(id) values (3) on duplicate key update s = 10, n = s;
insert into loose(id) values (3) on duplicate key update s = 10, s = 2;
execute p using @nine;
execute q using @nine;
select id, s + 0, n from loose order by id;
-- with IGNORE everything is as before: such a number is stored
insert ignore into loose(id) values (1),(2) on duplicate key update s = 9;
insert ignore into loose(id) values (3) on duplicate key update s = 10, n = s;
select id, s + 0, n from loose order by id;
set session sql_mode = 'STRICT_TRANS_TABLES';
delete from loose where id = 4;
execute q using @nine;
set @eleven = 11;
execute p using @eleven;
-- a row that has such a number already may keep it, but not get another one
execute p using @nine;
insert into loose(id) values (1) on duplicate key update n = 5;
insert into loose(id) values (1) on duplicate key update s = s, n = 6;
insert into loose(id) values (1) on duplicate key update s = 1, s = 9, n = 7;
insert into loose(id) values (1) on duplicate key update s = s + 2;
select id, s + 0, n from loose order by id;
-- one statement with a row that has the number already (1) and one that gets it (3)
insert into loose(id) values (7),(1),(3) on duplicate key update s = 9;
insert into loose(id) values (7),(1) on duplicate key update s = 9;
select id, s + 0, n from loose order by id;
delete from loose where id = 7;
insert into loose(id) values (1),(2),(3) on duplicate key update s = s & 3;
select id, s, s + 0, n from loose order by id;
deallocate prepare p;
deallocate prepare q;
set session sql_mode = @old_sql_mode;

-- IGNORE counts in the same way in a procedure, for EXPLAIN ANALYZE and for a prepared statement, and the SQL mode does not
create table paths (id int primary key, s set('a','b'), n int);
insert into paths values (1,'a',1);
create procedure odku_set_plain() "begin insert into paths(id) values (1) on duplicate key update s = 9; end";
create procedure odku_set_ignore() "begin insert ignore into paths(id) values (1) on duplicate key update s = 9; end";
create procedure odku_set_repair() "begin insert ignore into paths(id) values (1) on duplicate key update s = 9; insert into paths(id) values (1) on duplicate key update s = 3, n = 2; end";
prepare p from 'insert into paths(id) values (1) on duplicate key update s = 10';
prepare q from 'insert ignore into paths(id) values (1) on duplicate key update s = 10';
call odku_set_plain();
select id, s + 0, n from paths;
call odku_set_ignore();
select id, s + 0, n from paths;
call odku_set_repair();
select * from paths;
explain analyze insert into paths(id) values (1) on duplicate key update s = 9;
select id, s + 0, n from paths;
-- @regex("Multi Update", true)
explain analyze insert ignore into paths(id) values (1) on duplicate key update s = 9;
select id, s + 0, n from paths;
execute p;
execute q;
select id, s + 0, n from paths;
update paths set s = 1;
explain analyze force execute p;
select id, s + 0, n from paths;
-- @regex("Multi Update", true)
explain analyze force execute q;
select id, s + 0, n from paths;
update paths set s = 1;
set session sql_mode = '';
call odku_set_plain();
select id, s + 0, n from paths;
update paths set s = 1;
call odku_set_repair();
select * from paths;
explain analyze insert into paths(id) values (1) on duplicate key update s = 9;
select id, s + 0, n from paths;
execute p;
select id, s + 0, n from paths;
set session sql_mode = @old_sql_mode;
deallocate prepare p;
deallocate prepare q;
drop procedure odku_set_plain;
drop procedure odku_set_ignore;
drop procedure odku_set_repair;

-- a prepared statement uses the labels that the column has when it runs
create table altered (id int primary key, s set('a','b'), n int);
insert into altered values (1,'a',1);
prepare p from 'insert into altered(id) values (1) on duplicate key update s = ?';
prepare q from 'insert into altered(id,n) values (1,?) on duplicate key update s = values(n), n = (select 1)';
set @one = 1, @four = 4;
execute p using @four;
execute q using @four;
alter table altered modify s set('a','b','c');
execute p using @four;
select s, s + 0 from altered;
execute p using @one;
execute q using @four;
select s, s + 0 from altered;
execute p using @one;
alter table altered modify s set('a');
execute p using @three;
execute q using @three;
select s, s + 0 from altered;
deallocate prepare p;
deallocate prepare q;
drop database odku_set_range;
