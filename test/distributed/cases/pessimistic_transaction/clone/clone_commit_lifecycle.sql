-- Clone rewrites must preserve logical ownership through statement and DDL lifecycles.
drop database if exists clone_commit_lifecycle;
create database clone_commit_lifecycle;
use clone_commit_lifecycle;
set session transaction_isolation='READ-COMMITTED';

-- Two objects: consume one completely, retain an inherited delete in the other.
create table src(id int primary key, v int);
insert into src values (1,11),(2,22),(3,33),(4,44);
set @flush_result = (select mo_ctl('dn','flush','clone_commit_lifecycle.src'));
insert into src values (5,55),(6,66),(7,77),(8,88);
set @flush_result = (select mo_ctl('dn','flush','clone_commit_lifecycle.src'));
delete from src where id in (2,6);
begin;
data branch create table left_copy from src;
create table right_copy clone src;
delete from left_copy where id in (1,3,4);
delete from right_copy where id in (5,7,8);
select id,v from left_copy order by id;
select id,v from right_copy order by id;
commit;
select id,v from src order by id;
select id,v from left_copy order by id;
select id,v from right_copy order by id;

-- A clone of an already rewritten clone freezes its own row set.
begin;
create table chain clone left_copy;
delete from chain where id=7;
insert into left_copy values (2,222);
update left_copy set id=50,v=550 where id=5;
commit;
select id,v from chain order by id;
select id,v from left_copy order by id;
select id,v from right_copy order by id;

-- No primary key: duplicate values and NULL are distinct physical rows.
create table heap_src(a int, b varchar(20));
insert into heap_src values (1,'a'),(1,'a'),(2,NULL),(3,'c');
set @flush_result = (select mo_ctl('dn','flush','clone_commit_lifecycle.heap_src'));
delete from heap_src where a=2;
begin;
create table heap_copy clone heap_src;
delete from heap_copy where a=1;
insert into heap_copy values (4,NULL),(4,NULL);
update heap_copy set b='changed' where a=3;
commit;
select a,b from heap_src order by a,b;
select a,b from heap_copy order by a,b;

-- Composite/string PK plus unique and secondary indexes; reuse deleted keys.
create table keyed_src(k varchar(20), n int, u int unique, v int,
 primary key(k,n), key iv(v));
insert into keyed_src values ('a',1,11,10),('a',2,22,20),('b',1,33,NULL),('b',2,44,40);
set @flush_result = (select mo_ctl('dn','flush','clone_commit_lifecycle.keyed_src'));
delete from keyed_src where k='a' and n=2;
begin;
data branch create table keyed_copy from keyed_src;
delete from keyed_copy where k='a' and n=1;
insert into keyed_copy values ('a',1,11,100),('a',2,22,200);
update keyed_copy set k='c',n=3,u=55,v=500 where k='b' and n=1;
select k,n,u,v from keyed_copy order by k,n;
-- A rejected statement must not undo earlier clone DDL/DML or leak partial rows.
insert into keyed_copy values ('z',1,99,900),('a',1,77,700);
select k,n,u,v from keyed_copy order by k,n;
update keyed_copy set u=11 where k='b';
select k,n,u,v from keyed_copy order by k,n;
commit;
select k,n,u,v from keyed_src order by k,n;
select k,n,u,v from keyed_copy order by k,n;
select k,n,u,v from keyed_copy force index(iv) where v in (10,20,40,100,200,500,700,900) order by k,n;
select k,n,u,v from keyed_copy where u in (11,22,33,44,55,77,99) order by k,n;

-- Drop/recreate under the same name must not retain the retired table's deletes.
begin;
create table reused clone src;
delete from reused where id=3;
drop table reused;
create table reused clone src;
delete from reused where id=7;
alter table reused rename to renamed;
commit;
select id,v from renamed order by id;
select id,v from src order by id;
begin;
delete from renamed;
drop table renamed;
create table renamed clone left_copy;
select id,v from renamed order by id;
rollback;
select id,v from renamed order by id;
select id,v from left_copy order by id;

-- Deleting all visible rows and reinserting the inherited key must commit cleanly.
begin;
create table empty_copy clone src;
delete from empty_copy;
select id,v from empty_copy order by id;
insert into empty_copy values (2,2222);
commit;
select id,v from empty_copy order by id;
select id,v from src order by id;

-- Explicit BEGIN under autocommit=0 must retain the same clone ownership.
set autocommit=0;
begin;
create table implicit_copy clone src;
delete from implicit_copy where id=3;
rollback;
select relname from mo_catalog.mo_tables where reldatabase='clone_commit_lifecycle' and relname='implicit_copy';
begin;
create table implicit_copy clone src;
update implicit_copy set v=-33 where id=3;
commit;
select id,v from implicit_copy order by id;
select id,v from src order by id;
commit;
set autocommit=1;
set session transaction_isolation=default;
drop database clone_commit_lifecycle;
