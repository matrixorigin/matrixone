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

-- A valid row chain can traverse the same two tables twice. Neither
-- statement may commit a survivor that needs another cascade round.
create table ca(id int primary key, bid int);
create table cb(id int primary key, aid int, foreign key(aid) references ca(id) on delete cascade);
alter table ca add constraint ab foreign key(bid) references cb(id) on delete cascade;
insert into ca values(1,null);
insert into cb values(1,1);
-- The old row is covered, but the new reference would lose its parent.
replace into ca values(1,1);
select * from ca;
select * from cb;
insert into ca values(2,1);
insert into cb values(2,2);
insert into ca values(3,2);
delete from ca where id=1;
replace into ca values(1,null);
delete ca,z from ca join z on ca.id=z.pid where ca.id=1;
select * from ca order by id;
select * from cb order by id;
-- All matching rows are now covered, including the back edge.
delete from ca;
select count(*) from cb;

-- Two different actions reach a parent of the replacement.
create table rp(id int primary key, rid int, grp int, u int unique);
create table rq(id int primary key, owner_id int unique, grp int, via int, aux int, unique key ug(grp,id),
    foreign key(owner_id) references rp(id) on delete set null,
    foreign key(via) references rp(id) on delete cascade,
    foreign key(aux) references rp(id) on delete set null);
alter table rp add constraint owner_ref foreign key(rid) references rq(owner_id);
alter table rp add constraint grp_ref foreign key(grp) references rq(grp);
insert into rp values(1,null,null,11),(2,null,null,22),(3,null,null,33);
insert into rq values(10,1,5,null,null),(20,2,5,1,null),(30,null,6,1,null),(40,3,null,null,1);
-- SET NULL removes the first reference. CASCADE removes the last witness for group 6.
replace into rp values(1,1,null,11);
replace into rp values(1,null,6,11);
select * from rp order by id;
select * from rq order by id;
-- The displaced input only deletes. Row 10 still provides group 5 and row 40
-- still provides owner 3 even though both rows were updated.
replace into rp values(1,1,null,11),(4,3,5,11);
select * from rp order by id;
select * from rq order by id;

-- Two self edges can alternate. Avoid independent recursive sources.
create table edge(id int primary key, x int, y int,
    foreign key(x) references edge(id) on delete cascade,
    foreign key(y) references edge(id) on delete cascade);
insert into edge values(1,null,null);
insert into edge values(2,1,null);
insert into edge values(3,null,2);
replace into edge values(1,null,null);
select * from edge order by id;
replace into edge values(1,null,null),(2,null,null),(3,null,null);
select * from edge order by id;

-- A prefix can have several parent witnesses. All proposed components
-- must come from the same mapping, even if only one changes per parent.
create table root(id int primary key);
create table src(id int primary key, i int, j int, s int, r int,
    g int generated always as (ifnull(i,s)) stored,
    h int generated always as (ifnull(j,r)) stored, unique key ug(g,h,id),
    foreign key(i) references root(id) on delete set null,
    foreign key(j) references root(id) on delete set null);
create table leaf(id int primary key,x int,y int,rid int,
    foreign key(rid) references root(id) on delete cascade,
    foreign key(x,y) references src(g,h) on update cascade);
insert into root values(1),(2);
insert into src(id,i,j,s,r) values(1,1,null,9,2),(2,null,2,1,10);
insert into leaf values(100,1,2,null),(101,1,2,1);
delete from root;
select * from root order by id;
select * from leaf order by id;
-- The ambiguity is irrelevant when the only matching child will be deleted.
delete from leaf where id=100;
begin;
delete from root;
select count(*) as n from leaf;
rollback;
delete from leaf;
delete from src;
insert into src(id,i,j,s,r) values(1,1,2,9,10),(2,1,2,9,10);
insert into leaf values(100,1,2,null),(101,1,2,1);
delete from root;
select id,g,h from src order by id;
select * from leaf order by id;

-- Both entry directions reach the same component. The first chain returns
-- to its own seed. Both directions also feed a downstream child.
create table entry_p(id int primary key);
create table left_c(id int primary key, pid int, rid int, foreign key(pid) references entry_p(id) on delete cascade);
create table right_c(id int primary key, pid int, lid int, foreign key(pid) references entry_p(id) on delete cascade);
alter table left_c add constraint lr foreign key(rid) references right_c(id) on delete cascade;
alter table right_c add constraint rl foreign key(lid) references left_c(id) on delete cascade;
create table tail_c(id int primary key, lid int, foreign key(lid) references left_c(id) on delete cascade);
insert into entry_p values(1),(2);
insert into right_c values(10,1,null);
insert into left_c values(20,null,10),(21,2,null);
insert into right_c values(30,null,20),(31,null,21);
insert into left_c values(40,null,30);
update right_c set lid=40 where id=10;
insert into tail_c values(50,40),(51,21);
begin;
delete from entry_p where id=1;
select id from left_c order by id;
select id from right_c order by id;
select id from tail_c order by id;
rollback;
-- Ordinary DELETE checks survivors. IGNORE protects roots up front,
-- even when a child references the same parent through both actions.
create table protected_c(pid int, did int, foreign key(pid) references entry_p(id) on delete restrict, foreign key(did) references entry_p(id) on delete cascade);
insert into protected_c values(1,1),(1,1),(null,null);
insert into entry_p values(3);
begin;
delete from entry_p where id=1;
select id from entry_p order by id;
select count(*) from protected_c;
rollback;
begin;
delete ignore from entry_p order by id limit 2;
show warnings;
select id from entry_p order by id;
select count(*) from protected_c;
select id from tail_c;
rollback;
replace into entry_p values(2);
select id from left_c order by id;
select id from right_c order by id;
select id from tail_c order by id;
delete from entry_p;
select count(*) from tail_c;

-- Prefixes may have duplicate witnesses. A key group cannot itself
-- delete a parent or coincide with the group of another constraint.
create table prefix_p(id int primary key);
create table prefix_a(id int primary key, pid int, x int, y int, back_id int, unique key ux(x,id), unique key uy(y,id),
    foreign key(pid) references prefix_p(id) on delete cascade);
create table prefix_b(id int primary key, x int, y int,
    foreign key(x) references prefix_a(x) on delete cascade,
    foreign key(y) references prefix_a(y) on delete cascade);
alter table prefix_a add constraint back_fk foreign key(back_id) references prefix_b(id) on delete cascade;
insert into prefix_p values(1),(2),(3);
insert into prefix_a values(1,1,1,10,null),(2,2,1,20,null),(3,2,2,20,null);
insert into prefix_b values(100,1,null),(101,1,null),(102,null,20),(103,2,null),(104,null,null),(105,null,10);
insert into prefix_a values(4,3,3,30,100);
insert into prefix_b values(106,3,null);
delete from prefix_p where id=1;
select id from prefix_a order by id;
select id from prefix_b order by id;
drop database fk_delete_paths;
