-- @suite
-- @case
-- @desc: INSERT IGNORE into NOT NULL ENUM, SET and CHAR columns read by generated columns (#35858)
-- @label:bvt

drop database if exists insert_ignore_enum_generated;
create database insert_ignore_enum_generated;
use insert_ignore_enum_generated;
create table te (id int primary key, x enum('red','green') not null default 'green', n int, gv varchar(20) as (concat(x,'!')) virtual, gs varchar(20) as (concat(x,'!')) stored, gl int as (length(x)), gi int as (x+0));
create table ts (id int primary key, x set('a','b') not null default 'b', n int, gv varchar(20) as (concat(x,'!')) virtual, gs varchar(20) as (concat(x,'!')) stored, gl int as (length(x)), gi int as (x+0));
create table tc (id int primary key, x char(5) not null default 'x', n int, gv varchar(20) as (concat(x,'!')) virtual, gs varchar(20) as (concat(x,'!')) stored, gl int as (length(x)), gi int as (length(concat(x,x))));
create table src (id int, xe varchar(10), xs varchar(10), xc varchar(10), n int);
insert into src values (21,'red','a','ab',1),(22,null,null,null,2),(23,'blue','z','abcdefgh',3);
insert ignore into te(id,n) values (1,1);
insert ignore into te(id,x,n) values (2,'red',2);
insert ignore into te(id,x,n) values (3,null,3);
insert ignore into te(id,x,n) values (4,'blue',4);
insert ignore into te(id,x,n) values (5,'red',5),(6,null,6),(7,'blue',7);
insert ignore into te(id,x,n) select id, xe, n from src;
insert ignore into te(id,x,n) values (2,'red',9) on duplicate key update n = 99;
insert ignore into te(id,x,n) values (8,'red',8) on duplicate key update n = 98;
prepare p from 'insert ignore into te(id,x,n) values (?,?,?)';
set @a=30, @b='red', @c=1;
execute p using @a, @b, @c;
set @a=31, @b=null;
execute p using @a, @b, @c;
deallocate prepare p;
insert into te(id,x,n) values (40,'red',1);
insert into te(id,n) values (41,1);
select id, x, n, gv, gs, gl, gi from te order by id;
insert ignore into ts(id,n) values (1,1);
insert ignore into ts(id,x,n) values (2,'a',2);
insert ignore into ts(id,x,n) values (3,null,3);
insert ignore into ts(id,x,n) values (4,'z',4);
insert ignore into ts(id,x,n) values (5,'a',5),(6,null,6),(7,'z',7);
insert ignore into ts(id,x,n) select id, xs, n from src;
insert ignore into ts(id,x,n) values (2,'a',9) on duplicate key update n = 99;
insert ignore into ts(id,x,n) values (3,'a',9) on duplicate key update x = null;
insert ignore into ts(id,x,n) values (8,'a',8) on duplicate key update n = 98;
prepare p from 'insert ignore into ts(id,x,n) values (?,?,?)';
set @a=30, @b='a', @c=1;
execute p using @a, @b, @c;
set @a=31, @b=null;
execute p using @a, @b, @c;
deallocate prepare p;
insert into ts(id,x,n) values (40,'a',1);
insert into ts(id,n) values (41,1);
select id, x, n, gv, gs, gl, gi from ts order by id;
insert ignore into tc(id,n) values (1,1);
insert ignore into tc(id,x,n) values (2,'ab',2);
insert ignore into tc(id,x,n) values (3,null,3);
insert ignore into tc(id,x,n) values (4,'abcdefgh',4);
insert ignore into tc(id,x,n) values (5,'ab',5),(6,null,6),(7,'abcdefgh',7);
insert ignore into tc(id,x,n) select id, xc, n from src;
insert ignore into tc(id,x,n) values (2,'ab',9) on duplicate key update n = 99;
insert ignore into tc(id,x,n) values (3,'ab',9) on duplicate key update x = null;
insert ignore into tc(id,x,n) values (8,'ab',8) on duplicate key update n = 98;
prepare p from 'insert ignore into tc(id,x,n) values (?,?,?)';
set @a=30, @b='ab', @c=1;
execute p using @a, @b, @c;
set @a=31, @b=null;
execute p using @a, @b, @c;
deallocate prepare p;
insert into tc(id,x,n) values (40,'ab',1);
insert into tc(id,n) values (41,1);
select id, x, n, gv, gs, gl, gi from tc order by id;
-- LOAD DATA LOCAL had the same panic. The stored empty value (index 0) loads
-- without IGNORE too; LOCAL IGNORE fills a NULL with it.
create table tl (id int primary key, e enum('red','green') not null, g varchar(20) as (concat(e,'!')), gi int as (e+0) stored);
load data local infile '$resources/load_data/enum_generated_zero.csv' into table tl fields terminated by ',';
load data local infile '$resources/load_data/enum_generated_multi.csv' into table tl fields terminated by ',';
select id, e, e+0, g, gi from tl order by id;
create table tli (id int primary key, e enum('red','green') not null, g varchar(20) as (concat(e,'!')), gi int as (e+0) stored);
load data local infile '$resources/load_data/enum_generated_null.csv' ignore into table tli fields terminated by ',';
load data local infile '$resources/load_data/enum_generated_multi.csv' ignore into table tli fields terminated by ',';
select id, e, e+0, g, gi from tli order by id;
drop database insert_ignore_enum_generated;
