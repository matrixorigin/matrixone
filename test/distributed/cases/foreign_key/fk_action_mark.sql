-- @suite
drop database if exists fk_action_mark;
create database fk_action_mark;
use fk_action_mark;

-- Each child can match either, both or neither SET NULL path. Duplicate
-- witnesses must not duplicate a write or clear a partial NULL tuple.
create table parent_keys(u int,v int,w int,primary key(u,v,w));
insert into parent_keys values(-1,2,1),(-1,2,2),(3,4,1),(5,6,1);
create table refs(id int primary key,x int,y int,a int,b int,
    foreign key(x,y) references parent_keys(u,v) on delete set null,
    foreign key(a,b) references parent_keys(u,v) on delete set null);
insert into refs values(1,-1,2,3,4),(2,5,6,-1,2),(3,-1,2,-1,2),
    (4,-1,null,null,2),(5,3,4,5,6),(6,null,2,-1,2);
begin;
delete from parent_keys where u=-1;
select * from refs order by id;
rollback;
select count(*) as n,count(x) as nx,count(a) as na from refs;

-- The action changes x on the final row. Two parents can witness a
-- tuple, but separate hits for x and y cannot witness a missing pair.
create table p(id int primary key);
create table a(id int primary key,pid int,
    g int generated always as (ifnull(pid,id+10000)) stored,unique key ug(g),
    foreign key(pid) references p(id) on delete set null);
create table b(u int,v int,w int,primary key(u,v,w));
create table d(id int primary key,x int,y int,
    foreign key(x) references a(g) on update cascade,
    foreign key(x,y) references b(u,v));
insert into p select result from generate_series(1,67) t;
insert into a(id,pid) select id,id from p;
insert into b values(1,2,1),(2,3,1),(3,4,1),(10001,3,1),(10002,2,1),
    (10003,4,1),(10003,4,2);
insert into b select id,id+1,1 from p where id>3;
insert into b select id+10000,id+1,1 from p where id>3;
insert into d select id,id,if(id=2,null,id+1) from p;
delete from p where id<=67;
select * from p where id<=3 order by id;
select * from a where id<=3 order by id;
select count(*) as n,count(y) as ny,sum(x=id+10000) as changed from d;
select * from d where id<=3 order by id;
insert into b values(10001,2,1),(10001,2,2);
begin;
delete from p where id<=67;
select count(*) as n,count(y) as ny,sum(x=id+10000) as changed from d;
select * from d where id<=3 order by id;
rollback;
select count(*) as n,count(y) as ny,sum(x=id+10000) as changed from d;
select * from d where id<=3 order by id;
drop database fk_action_mark;
