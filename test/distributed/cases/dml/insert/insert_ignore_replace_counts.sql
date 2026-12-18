drop database if exists insert_ignore_replace_counts;
create database insert_ignore_replace_counts;
use insert_ignore_replace_counts;

-- Distinguish CHECK, parent lookup and duplicate-key rejections.
create table chk(v int, constraint positive_v check(v > 0));
insert ignore into chk select -1;
show warnings;
select count(*) as kept from chk;
create table parent(id int primary key);
insert into parent values(1);
create table child(id int primary key, pid int, foreign key(pid) references parent(id));
insert ignore into child select 1,2;
show warnings;
insert into child values(1,1);
insert ignore into child select 1,1;
show warnings;
select id,pid from child order by id;

-- Keep the NULL row and report one warning per skipped record.
create table mix(id int primary key, pid int, v int, check(v > 0), foreign key(pid) references parent(id));
insert into mix values(1,1,1);
insert ignore into mix values(2,1,-1),(3,2,1),(1,1,1),(4,null,null);
show warnings;
select id from mix order by id;

-- Retain the earliest conditions across all rejection stages.
set @saved_max_error_count=@@session.max_error_count;
set session max_error_count=1;
insert ignore into mix values(1,1,1),(5,1,-1);
show warnings;
set session max_error_count=@saved_max_error_count;
insert ignore into mix values(1,1,1),(6,2,1),(5,1,-1),(4,1,1);
show warnings;

-- A skipped self-referencing row cannot supply a parent or reserve a key.
create table self_child(id int primary key, pid int, foreign key(pid) references self_child(id));
insert ignore into self_child values(1,null),(2,99);
show warnings;
select id,pid from self_child order by id;
insert ignore into self_child values(2,1),(3,2),(4,99),(5,4),(4,3);
show warnings;
select id,pid from self_child order by id;

-- REPLACE reports logical insertions and deletions, including earlier inputs.
create table repl(id int primary key, v int);
replace into repl values(1,10),(1,20);
select row_count() as affected;
select * from repl order by id;
replace into repl values(1,30),(2,40);
select row_count() as affected;
create table src(id int, v int);
insert into src values(3,50),(3,60);
replace into repl select id,v from src order by v;
select row_count() as affected;
replace into repl select id,v from src order by v;
select row_count() as affected;
select * from repl order by id;
delete from repl where id=3;
replace into repl select id,v from src order by v;
show warnings;

-- Several incoming rows can match the same stored row on a secondary key.
create table uk(id int primary key, v int unique);
insert into uk values(1,10);
replace into uk values(2,10),(3,10);
select row_count() as affected;
select * from uk;
insert into uk values(4,20);
replace into uk values(3,20);
select row_count() as affected;

-- The middle input deletes the first by UNIQUE, then loses to the last by PK.
delete from uk;
replace into uk values(1,10),(2,10),(2,20);
select row_count() as affected;
select * from uk order by id;
delete from uk;
insert into uk values(1,30);
replace into uk values(1,10),(2,10),(2,20);
select row_count() as affected;
select * from uk order by id;

-- Use a deterministic SELECT order independent of source storage order.
create table chain(seq int primary key, id int, v int);
insert into chain values(3,2,20),(1,1,10),(2,2,10);
delete from uk;
replace into uk select id,v from chain order by seq;
select row_count() as affected;
select * from uk order by id;
delete from uk;
insert into uk values(1,30),(3,10),(4,20),(9,90);
replace into uk select id,v from chain order by seq;
select row_count() as affected;
select * from uk order by id;
drop database insert_ignore_replace_counts;
