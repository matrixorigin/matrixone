-- @suite
-- A delete and a propagated key change can reach the same physical row.
drop database if exists fk_delete_paths;
create database fk_delete_paths;
use fk_delete_paths;

-- An unreferenced column precedes both keys in the shared input.
create table p(payload varchar(30), id int primary key, k int unique);
create table b(id int primary key, pid int,
    foreign key(pid) references p(id) on delete cascade);
create table a(id int primary key, pid int, code varchar(10) unique,
    foreign key(pid) references p(id) on delete cascade);
create table a2(id int primary key, code varchar(10) unique,
    foreign key(code) references a(code) on delete set null);
create table g(id int primary key, bid int, x varchar(10), u int unique, key kx(x),
    foreign key(bid) references b(id) on delete cascade,
    foreign key(x) references a2(code) on update cascade);
create table twins(aid int, bid int,
    foreign key(aid) references a(id) on delete set null,
    foreign key(bid) references b(id) on delete set null);

insert into p values ('first',1,11),('second',2,22);
insert into b values (20,1),(30,2);
insert into a values (10,1,'A1');
insert into a2 values (100,'A1');
insert into g values (1,20,'A1',41),(2,30,'A1',42);
insert into twins values (10,20),(10,20),(10,30);

-- Keep the join inputs in their original order. Both writers must use
-- physical child columns after the optimizer binds the action.
set @old_hints=@@optimizer_hints;
set session optimizer_hints='joinOrdering=1';
begin;
delete from p where id=2;
select * from g order by id;
rollback;
begin;
replace into p values ('replacement',2,22);
select * from g order by id;
rollback;
set session optimizer_hints=@old_hints;

-- Several explicit writers cannot share one update image. Reject before writing.
create table z(pid int);
insert into z values (1),(1);
delete p,z from p join z on p.id=z.pid where p.id=1;
select count(*) as n from z;

-- b is visited before a. RESTRICT must still see the independent
-- CASCADE, and must reject a second, surviving reference to the same b.
create table guarded(aid int, bid int,
    foreign key(bid) references b(id) on delete restrict,
    foreign key(aid) references a(id) on delete cascade);
insert into guarded values (10,20),(null,20),(null,30);
delete from p where id=1;
select * from b order by id;
select * from guarded order by bid,aid;
delete from guarded where aid is null and bid=20;
begin;
replace into p values ('replacement',1,11);
select * from guarded;
rollback;

-- Both equal rows survive. Neither the old index entry nor row 1 can be written back.
begin;
delete p from p join z on p.id=z.pid where p.id=1;
select * from guarded;
select * from g order by id;
select aid,bid,count(*) as n from twins group by aid,bid order by bid;
select id from g force index(kx) where x='A1';
insert into g values (1,30,null,41);
insert into p values ('reused',1,11);
rollback;
select * from g order by id;
select id,k from p order by id;

-- A cached plan bound with checks off must track changes in both directions.
set foreign_key_checks=0;
prepare d from 'delete from p where id=?';
set @i=1;
begin;
execute d using @i;
select * from g order by id;
rollback;
set foreign_key_checks=1;
execute d using @i;
deallocate prepare d;
select * from g order by id;
select * from a2 order by id;
select aid,bid,count(*) as n from twins group by aid,bid order by bid;
drop database fk_delete_paths;
