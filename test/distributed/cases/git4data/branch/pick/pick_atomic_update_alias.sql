drop database if exists branch_pick_atomic_review;
create database branch_pick_atomic_review;
use branch_pick_atomic_review;

-- Both assignments must be checked as a complete final row, in either direction.
create table p(id int primary key, qty int, status enum('ready','done'), constraint ck_mixed check ((qty=1 and status is not null and status='ready') or (qty=0 and status is null)));
insert into p values (1,1,'ready'),(2,0,null);
data branch create table src from p;
update src set qty=0,status=null where id=1;
update src set qty=1,status='ready' where id=2;
data branch pick src into p keys(1,2) when conflict accept;
select id,qty,status from p order by id;
select id,qty,status from src order by id;
drop table src;
drop table p;

create table p(id int primary key, qty int, status set('ready','done'), constraint ck_mixed check ((qty=1 and status is not null and status='ready') or (qty=0 and status is null)));
insert into p values (1,1,'ready'),(2,0,null);
data branch create table src from p;
update src set qty=0,status=null where id=1;
update src set qty=1,status='ready' where id=2;
data branch pick src into p keys(1,2) when conflict accept;
select id,qty,status from p order by id;
select id,qty,status from src order by id;
drop table src;
drop table p;

-- Invalid final row: one valid and one invalid after-image in the same apply.
create table p(id int primary key,qty int,status enum('ready','done'));
insert into p values(1,1,'ready'),(2,1,'ready');
data branch create table src from p;
alter table p add constraint chk_qty_p check(qty > 0 or status is null);
update src set qty=0,status=null where id=1;
update src set qty=0 where id=2;
update p set qty=0 where id=2;
data branch pick src into p keys(1,2) when conflict accept;
select id,qty,status from p order by id;
select id,qty,status from src order by id;
drop table src;
drop table p;

-- Synthetic aliases must not collide with legal, case-insensitive payload names.
create table p(id int,k int,branch_apply_key_0 int,`Branch_Apply_Key_0_1` int,branch_apply_key_1 varchar(20),primary key(id,k));
insert into p values(1,2,100,200,'old'),(1,3,101,201,'old2');
data branch create table src from p;
update src set branch_apply_key_0=999,`Branch_Apply_Key_0_1`=888,branch_apply_key_1='new' where k=2;
data branch pick src into p keys((1,2)) when conflict accept;
select id,k,branch_apply_key_0,`Branch_Apply_Key_0_1`,branch_apply_key_1 from p order by id,k;
drop table src;
drop table p;

-- The unconstrained mixed-schema bulk path remains valid.
create table p(id int primary key,qty int,status enum('ready','done'));
insert into p values(1,1,'ready'),(2,2,'done');
data branch create table src from p;
update src set qty=qty+10,status='done';
data branch pick src into p keys(1,2) when conflict accept;
select id,qty,status from p order by id;
drop table src;
drop table p;

-- A generated UNIQUE column depends on the complete mixed update image.
create table p(id int primary key,qty int,status enum('ready','done'),g int generated always as (qty+if(status is null,0,1)) stored,unique key ug(g));
insert into p(id,qty,status) values(1,1,'ready'),(2,0,'ready');
data branch create table src from p;
update src set qty=0,status=null where id=1;
data branch pick src into p keys(1) when conflict accept;
select id,qty,status,g from p order by id;
drop table src;
drop table p;

-- Both components of a composite FK must be updated atomically.
create table ref(qty int,status enum('ready','done'),primary key(qty,status));
insert into ref values(1,'ready'),(2,'done');
create table p(id int primary key,qty int,status enum('ready','done'),foreign key(qty,status) references ref(qty,status));
insert into p values(1,1,'ready');
data branch create table src from p;
update src set qty=2,status='done' where id=1;
data branch pick src into p keys(1) when conflict accept;
select id,qty,status from p order by id;
select * from ref order by qty;
drop table src;
drop table p;
drop table ref;
drop database branch_pick_atomic_review;
