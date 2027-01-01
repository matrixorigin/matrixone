-- @suit
-- @case
-- @desc: Clone and Data Branch commit preserve earlier DDL and DML statement order
-- @label:bvt
drop database if exists clone_commit_ddl_order;
create database clone_commit_ddl_order;
use clone_commit_ddl_order;

-- Reuse a vacated relation name in the same transaction.
create table a(k int);
begin;
alter table a rename to x;
create table a clone x;
commit;
select count(*) from a;
select count(*) from x;
drop table a,x;

create table a(k int);
insert into a values(10);
begin;
alter table a rename to x;
data branch create table a from x;
commit;
select k from a order by k;
select k from x order by k;
drop table a,x;

-- A row written before a column rename must be applied in its original
-- schema generation, not after the ALTER during commit.
create table src(id int primary key,k int);
insert into src values(1,10);
begin;
insert into src values(2,20);
alter table src rename column k to kk;
create table dst clone src;
commit;
select id,kk from src order by id;
select id,kk from dst order by id;
drop table src,dst;

create table src(id int primary key,k int);
insert into src values(1,10),(2,20);
begin;
update src set k=11 where id=1;
alter table src rename column k to kk;
data branch create table dst from src;
commit;
select id,kk from src order by id;
select id,kk from dst order by id;
drop table src,dst;

drop database clone_commit_ddl_order;
