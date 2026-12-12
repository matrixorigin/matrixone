-- CTAS SELECT * LIMIT 0 must resolve source columns in the internal executor.
drop database if exists ctas_select_star_limit;
create database ctas_select_star_limit;
use ctas_select_star_limit;

create table src (a int, b varchar(8));
insert into src values (1, 'x');
create table dst_empty as select * from src limit 0;
desc dst_empty;
select * from dst_empty;

create table dst_rows as select * from src;
select * from dst_rows;

create table src_key (id int primary key, v varchar(8), unique key(v));
insert into src_key values (1, 'k');
create table dst_key_empty as select * from src_key limit 0;
desc dst_key_empty;

create table dst_explicit as select a, b from src limit 0;
desc dst_explicit;

-- The inner page yields 3,4,5. Take 3,4 before the final sort.
-- Both CTAS targets must inherit the default for the omitted column.
create table page_src (a int default 7, b int);
insert into page_src values (5,50),(3,30),(4,40),(1,10),(2,20),(6,60);
create table direct_page as with pick as (select 2 as lo) ((select a, b from page_src where a >= (select lo from pick) order by a limit 3 offset 1) limit 2) order by a desc;
insert into direct_page (b) values (99);
select a, b from direct_page order by b;

-- Each comma limit binds its offset before its count. The outer
-- page asks for three rows but only two remain.
prepare p_page from 'create table prepared_page as (select a, b from page_src order by a limit ?, ?) order by a desc limit ?, ?';
set @inner_off = 1, @inner_n = 4, @outer_off = 2, @outer_n = 3;
execute p_page using @inner_off, @inner_n, @outer_off, @outer_n;
deallocate prepare p_page;
insert into prepared_page (b) values (99);
select a, b from prepared_page order by b;

-- A rejected CTAS must not create its target and must not poison the session.
create table dst_reserved as (select 1 as __mo_filepath, 2 as a limit 1) limit 1;
show tables like 'dst_reserved';
create table dst_missing as select * from missing_src limit 0;
show tables like 'dst_missing';
select count(*) from src;

drop database ctas_select_star_limit;
