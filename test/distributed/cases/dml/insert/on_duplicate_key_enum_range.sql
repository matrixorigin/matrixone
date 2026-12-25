-- ON DUPLICATE KEY UPDATE checks the numbers that it stores in ENUM columns (#35794).
drop database if exists odku_enum_range;
create database odku_enum_range;
use odku_enum_range;
create table t (id int primary key, e enum('a','b','c'), other enum('w','x','y','b','a'), s set('p','q','r'), n int, u bigint unsigned, k bit(8), key (e));
insert into t values (1,'b','a','p,q,r',4,4,4),(2,'a','x','q',1,2,3);

-- numbers without a label, from every type that the assignment takes
insert into t(id) values (1) on duplicate key update e = 4;
insert into t(id) values (1) on duplicate key update e = 65535;
insert into t(id) values (1) on duplicate key update e = n + 0;
insert into t(id) values (1) on duplicate key update e = u;
insert into t(id) values (1) on duplicate key update e = k;
insert into t(id) values (1) on duplicate key update e = other;
insert into t(id) values (1) on duplicate key update e = s;
insert into t(id) values (1) on duplicate key update e = (select 4);
insert into t(id) values (1) on duplicate key update e = 1, e = 5;
insert into t(id) values (1) on duplicate key update n = 1, e = if(n = 1, 8, 1);
select * from t order by id;

-- numbers with a label, and NULL
insert into t(id) values (1) on duplicate key update e = 3;
select e, e + 0 from t where id = 1;
insert into t(id) values (1) on duplicate key update e = 4, e = 1;
select e, e + 0 from t where id = 1;
insert into t(id) values (2) on duplicate key update e = u;
select e, e + 0 from t where id = 2;
insert into t(id,e) values (1,'c') on duplicate key update e = values(e);
select id from t where e = 'c';
insert into t(id,e) values (1,null) on duplicate key update e = values(e);
select e, e + 0 from t where id = 1;
-- errors that these statements had before
insert into t(id) values (1) on duplicate key update e = 0;
insert into t(id) values (1) on duplicate key update e = -1;
insert into t(id) values (1) on duplicate key update e = 65537;
insert into t(id) values (1) on duplicate key update e = 'z';

-- several rows: one of them is enough, and nothing is stored
create table many (id int primary key, e enum('a','b'), n bigint);
insert into many values (1,'a',1),(2,'a',1);
insert into many(id,n) values (1,2),(2,3),(3,1) on duplicate key update e = values(n), n = 7;
insert into many(id,n) values (2,3),(1,2),(3,1) on duplicate key update e = values(n), n = 7;
insert into many(id,n) select result, if(result = 1, 3, 1) from generate_series(1, 20000) g on duplicate key update e = values(n);
select * from many order by id;
-- only the last value for a row counts
insert into many(id,n) values (1,3),(1,2),(4,3),(4,3),(4,1) on duplicate key update e = values(n);
insert into many(id,n) values (1,2),(1,3) on duplicate key update e = values(n);
select * from many order by id;
-- in a transaction the statements before it stay
begin;
insert into many values (5,'a',5);
insert into many(id,n) values (1,1),(2,3) on duplicate key update e = values(n), n = 8;
insert into many(id,n) values (2,2) on duplicate key update e = values(n);
commit;
select * from many order by id;

-- the same with NOT NULL columns, where each source row gives a result row of its own
create table strict_cols (id int primary key, e enum('a','b') not null, s set('a','b') not null, n bigint);
insert into strict_cols values (1,'a','a',1),(2,'a','a',1),(3,'a','a',1);
insert into strict_cols(id,e,s,n) values (1,1,1,3),(1,1,1,2),(3,1,1,1) on duplicate key update e = values(n);
insert into strict_cols(id,e,s,n) values (1,1,1,2),(3,1,1,2),(3,1,1,3) on duplicate key update e = values(n);
insert into strict_cols(id,e,s,n) values (2,1,1,4),(2,1,1,3) on duplicate key update s = values(n);
insert into strict_cols(id,e,s,n) values (2,1,1,3),(2,1,1,4) on duplicate key update s = values(n);
select * from strict_cols order by id;
insert into strict_cols(id,e,s,n) select if(result <= 20000, 1, 2), 1, 1, if(result = 20000, 1, 3) from generate_series(1, 20001) g order by result on duplicate key update e = if(values(id) = 2, 2, values(n));
insert into strict_cols(id,e,s,n) select if(result <= 20000, 1, 2), 1, 1, if(result = 20000, 3, 1) from generate_series(1, 20001) g order by result on duplicate key update e = if(values(id) = 2, 2, values(n));
insert into strict_cols(id,e,s,n) select if(result = 1, 1, 2), 1, 1, if(result = 20001, 3, 1) from generate_series(1, 20001) g order by result on duplicate key update e = values(n);
select * from strict_cols order by id;
insert ignore into strict_cols(id,e,s) values (2,1,1) on duplicate key update e = 3;
insert into strict_cols(id,e,s,n) values (1,1,1,2),(2,1,1,1),(2,1,1,3),(3,1,1,2) on duplicate key update e = values(n), n = 9;
insert into strict_cols(id,e,s,n) values (1,1,1,1),(2,1,1,4),(3,1,1,1) on duplicate key update e = values(n), n = 10;
select id, e + 0, s, n from strict_cols order by id;

-- one row among many that exist already
create table big (id int primary key, e enum('a','b'), s set('a','b'), n bigint);
insert into big select result, 'a', 'a', 1 from generate_series(1, 20000) g;
insert into big(id,n) select id, if(id = 15000, 3, 2) from big on duplicate key update e = values(n);
insert into big(id,n) select id, if(id = 15000, 4, 2) from big on duplicate key update s = values(n);
select e, s, count(*) from big group by e, s;
insert into big(id,n) select id, 2 from big on duplicate key update e = values(n), s = values(n);
select e, s, count(*) from big group by e, s;
insert ignore into big(id) values (15000) on duplicate key update e = 3, s = 4;
insert into big(id) select id from big on duplicate key update e = e, s = s, n = 5;
insert into big(id) select id from big on duplicate key update e = if(id = 15000, 3, 1), s = if(id = 15000, 4, 1);
insert into big(id) select id from big on duplicate key update e = if(id = 15001, 3, 1);
insert into big(id) select id from big on duplicate key update s = if(id = 15001, 4, 1);
select e + 0, s + 0, n, count(*) from big group by e + 0, s + 0, n order by 1;

-- errors of constraints come first
create table checked (id int primary key, e enum('a','b'), n int not null, check (n > 0));
insert into checked values (1,'a',1),(2,'a',1);
insert into checked values (1,'a',1) on duplicate key update e = 3, n = -1;
insert into checked values (1,'a',1) on duplicate key update e = 3, n = null;
create table parent (id int primary key);
create table child (id int primary key, pid int, e enum('a','b'), foreign key (pid) references parent(id));
insert into parent values (1);
insert into child values (1,1,'a');
insert into child(id) values (1) on duplicate key update e = 3, pid = 99;
insert into child(id) values (1) on duplicate key update e = 3;

-- without strict mode it is an error too, with IGNORE the number is stored as before
set @old_sql_mode = @@sql_mode;
set session sql_mode = '';
insert into checked values (1,'a',1) on duplicate key update e = 3, n = 5;
insert ignore into checked values (1,'a',1),(2,'a',1) on duplicate key update e = 3, n = if(id = 1, -1, 5);
select id, e + 0, n from checked order by id;
set session sql_mode = @old_sql_mode;
-- a row that has such a number already can keep it, but not get another one
insert into checked values (2,'a',1) on duplicate key update n = 6;
insert into checked values (2,'a',1) on duplicate key update e = e, n = 7;
insert into checked values (2,'a',1) on duplicate key update e = 1, e = 3, n = 8;
insert into checked values (2,'a',1) on duplicate key update e = 4, n = 9;
select id, e + 0, n from checked order by id;
insert into checked values (2,'a',1) on duplicate key update e = 2;
select id, e, n from checked order by id;

-- a generated column that reads the label
create table gen (id int primary key, e enum('a','b'), g varchar(20) generated always as (concat(e,'!')) stored);
insert into gen(id,e) values (1,'a');
insert into gen(id) values (1) on duplicate key update e = 3;
insert into gen(id) values (1) on duplicate key update e = 2;
select * from gen;

-- IGNORE counts in the same way in a procedure, for EXPLAIN ANALYZE and for a prepared statement
create table paths (id int primary key, e enum('a','b'), n int);
insert into paths values (1,'a',1);
create procedure odku_enum_plain() "begin insert into paths(id) values (1) on duplicate key update e = 5; end";
create procedure odku_enum_ignore() "begin insert ignore into paths(id) values (1) on duplicate key update e = 5; end";
create procedure odku_enum_repair() "begin insert ignore into paths(id) values (1) on duplicate key update e = 5; insert into paths(id) values (1) on duplicate key update e = 2, n = 2; end";
prepare p from 'insert into paths(id) values (1) on duplicate key update e = 6';
prepare q from 'insert ignore into paths(id) values (1) on duplicate key update e = 6';
call odku_enum_plain();
explain analyze insert into paths(id) values (1) on duplicate key update e = 5;
explain analyze force execute p;
execute p;
select id, e + 0, n from paths;
call odku_enum_ignore();
select id, e + 0, n from paths;
call odku_enum_repair();
select * from paths;
-- @regex("Multi Update", true)
explain analyze insert ignore into paths(id) values (1) on duplicate key update e = 5;
select id, e + 0, n from paths;
update paths set e = 1;
-- @regex("Multi Update", true)
explain analyze force execute q;
select id, e + 0, n from paths;
update paths set e = 1;
execute q;
select id, e + 0, n from paths;
deallocate prepare p;
deallocate prepare q;
drop procedure odku_enum_plain;
drop procedure odku_enum_ignore;
drop procedure odku_enum_repair;

-- a prepared statement uses the labels that the column has when it runs
create table altered (id int primary key, e enum('a','b'), n bigint);
insert into altered values (1,'a',1);
prepare p from 'insert into altered(id,n) values (1,3) on duplicate key update e = values(n)';
prepare q from 'insert into altered(id) values (1) on duplicate key update e = 3, n = (select 1)';
execute p;
execute q;
alter table altered modify e enum('a','b','c');
execute p;
select e, e + 0 from altered;
insert into altered(id) values (1) on duplicate key update e = 1;
execute q;
select e, e + 0 from altered;
insert into altered(id) values (1) on duplicate key update e = 1;
alter table altered modify e set('a','b');
execute p;
select e, e + 0 from altered;
insert into altered(id) values (1) on duplicate key update e = 1;
alter table altered modify e enum('a');
execute p;
execute q;
select e, e + 0 from altered;
deallocate prepare p;
deallocate prepare q;
drop database odku_enum_range;
