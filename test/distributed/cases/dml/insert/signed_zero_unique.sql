-- #35809: SQL admission folds signed zero, storage and row targeting preserve it.
drop database if exists signed_zero_unique;
create database signed_zero_unique;
use signed_zero_unique;

create table p(k double primary key, v int);
insert into p values (-0.0,10),(0.0,20);
select count(*) from p;
insert into p values (-0.0,10),(42,20);
insert into p values (0.0,30);
load data inline format='csv', data=$XXX$0,30$XXX$ into table p fields terminated by ',';
update p a join p b on a.v=20 and b.v=10 set a.k=0,b.v=99;
insert ignore into p values (0.0,30),(1,40);
insert into p values (0.0,30) on duplicate key update v=v+1;
insert into p values (42,0) on duplicate key update k=0;
select hex(serial(k)),v from p order by v;

create table u(id int primary key, k float, unique key uk(k));
insert into u values (1,0.0),(2,null),(3,null);
insert into u values (4,-0.0) on duplicate key update id=id+10;
select id,hex(serial(k)) from u force index(uk) where k=0;
select count(*) from u where k is null;

create table c(a float, b double, g int, v int, primary key(a,b,g));
insert into c values (0.0,-0.0,1,10),(-0.0,0.0,2,20);
update c set g=1 where g=2;
insert into c values (-0.0,0.0,1,30) on duplicate key update v=v+1;
select g,v,hex(serial(a)),hex(serial(b)) from c order by g;

create table m(id int primary key, g int, k double, unique key uk(g,k));
insert into m values (1,7,-0.0),(2,7,42);
insert into m values (3,7,0.0);
insert into m values (3,7,0.0) on duplicate key update k=42;
-- PK and UNIQUE hit different old rows. Both conflicts must be removed.
begin;
replace into m values (2,7,0.0);
select id,g,hex(serial(k)) from m order by id;
rollback;
replace into m values (3,7,0.0),(4,7,-0.0);
select id,g,hex(serial(k)) from m order by id;
select id from m force index(uk) where g=7 and k=0;

-- IGNORE must not reserve any key of a rejected row, whether the other
-- conflict is with storage or an earlier accepted input row.
create table claims(id int primary key,k double,v int,unique key uk(k),unique key uv(v));
insert into claims values (1,55,40);
insert ignore into claims values (2,-0.0,40),(3,0.0,99),(4,42,99),(5,42,50),(6,null,null),(7,null,null);
select id,hex(serial(k)),v from claims order by id;
select id from claims force index(uk) where k=0;
begin;
delete from claims where id=3;
update ignore claims set k=if(id=1,-0.0,0.0),v=if(id=1,50,60) where id in (1,6) order by id;
select id,hex(serial(k)),v from claims where id in (1,6) order by id;
rollback;
-- A NULL drops the old index entry. The next row can take its key.
-- Probe both new owners with fresh inserts, not just a base-table SELECT.
begin;
update ignore claims set k=if(id=1,null,13),v=if(id=1,null,40) where id in (1,3) order by id;
insert ignore into claims values (8,13,80),(9,90,40);
select id,k,v from claims where id in (1,3,8,9) order by id;
rollback;
-- Skip the conflicting assignment and still update the other joined row.
create table changes(id int primary key,k double);
insert into changes values (1,-0.0),(5,88);
update ignore claims c join changes s on c.id=s.id set c.k=s.k,c.v=c.v+1;
select id,k,v from claims where id in (1,5) order by id;

-- Seed a pre-upgrade pair only. Restore normal admission before testing UPDATE.
create table legacy(id int primary key, g int, k double, v int, unique key uk(g,k));
insert into legacy values (1,7,-0.0,10);
set @saved_hints=@@optimizer_hints;
set session optimizer_hints='skipDedup=1';
insert into legacy values (2,7,0.0,20);
set session optimizer_hints=@saved_hints;
-- Reject the conflicting role only. The other role keeps its historical key.
begin;
update ignore legacy x join legacy y on x.id=1 and y.id=2 set x.k=0,x.v=11,y.v=22;
select id,hex(serial(k)),v from legacy order by id;
-- Moving one owner away does not release the other, nonparticipating owner.
insert into legacy values (3,7,42,30);
update ignore legacy x join legacy y on x.id=1 and y.id=3 set x.k=77,y.k=0,y.v=33;
select id,k,v from legacy order by id;
rollback;
update legacy set k=0 where id=1;
update ignore legacy set k=bit_cast(unhex('0000000000000080') as double) where id=2;
select id,hex(serial(k)) from legacy order by id;
update legacy set k=42 where id=1;
update legacy set k=bit_cast(unhex('0000000000000080') as double) where id=2;
select id,hex(serial(k)) from legacy order by id;
-- LOAD must enforce both the foreign key and SQL key equality.
create table parent_load(id int primary key);
insert into parent_load values (1);
-- An unrelated FK must not let a rejected row reserve another unique key.
create table fk_claims(id int primary key,k double not null,v int,pid int,unique key uk(pid,k),unique key uv(v),foreign key(pid) references parent_load(id));
insert into fk_claims values (1,41,10,1),(2,42,20,1),(3,43,30,1);
update ignore fk_claims set k=if(id=1,bit_cast(unhex('0000000000000080') as double),0),v=if(id=1,30,60) where id<3 order by id;
-- Re-enabling checks must not revalidate an unmodified orphan reference.
set foreign_key_checks=0;
insert into fk_claims values (4,44,70,2);
set foreign_key_checks=1;
update ignore fk_claims set k=45,v=71 where id=4;
select id,k,v from fk_claims order by id;
create table child_load(g int,k double,pid int,primary key(g,k),foreign key(pid) references parent_load(id));
insert into child_load values (7,-0.0,1);
load data inline format='csv', data=$XXX$7,0,1$XXX$ into table child_load fields terminated by ',';
load data inline format='csv', data=$XXX$8,0,1$XXX$ into table child_load fields terminated by ',';
load data inline format='csv', data=$XXX$9,0,2$XXX$ into table child_load fields terminated by ',';
load data inline format='csv', data=$XXX$10,-0.0,1
10,0,1$XXX$ into table child_load fields terminated by ',';
select g,hex(serial(k)),pid from child_load order by g;
drop database signed_zero_unique;
