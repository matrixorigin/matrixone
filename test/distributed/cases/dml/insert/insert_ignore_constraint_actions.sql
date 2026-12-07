drop database if exists insert_ignore_constraint_actions;
create database insert_ignore_constraint_actions;
use insert_ignore_constraint_actions;

-- An ignored CHECK failure must leave the preceding accepted image available
-- to the next assignment, including when the group began with a fresh insert.
create table ig_action(id int primary key, v int, key(v), constraint positive_v check(v > 0));
insert into ig_action values (1,3);
insert ignore into ig_action values (1,7),(1,1),(1,9),(2,3),(2,2),(2,7)
on duplicate key update v=values(v)-v;
show warnings;
select id,v from ig_action order by id;
-- CHECK is also evaluated on the offered row before duplicate resolution.
insert ignore into ig_action values (1,-1),(3,3) on duplicate key update v=10;
show warnings;
select id,v from ig_action order by id;
insert ignore into ig_action values (1,8),(1,1),(1,10)
on duplicate key update v=(select values(v)-ig_action.v);
show warnings;
select id,v from ig_action where id=1;
drop table ig_action;

-- A rejected UPDATE cannot supply the next action's old image. A rejected
-- INSERT cannot claim a unique key ahead of a later valid row.
create table pa(id int primary key);
insert into pa values(1),(2),(3);
create table childx(id int primary key, u int unique, pid int, v int, key(pid), foreign key(pid) references pa(id));
insert into childx values(1,11,1,0);
insert ignore into childx values(1,11,9,6),(1,11,1,1),(1,11,1,1),(2,22,2,0) on duplicate key update pid=pid+values(v),v=v+1;
show warnings;
select 'computed_fk',id,u,pid,v from childx order by id;
insert ignore into childx values(4,33,9,0),(5,33,1,0),(6,33,9,1) on duplicate key update v=v+1;
show warnings;
select 'fresh_conflict',id,u,pid,v from childx where u=33;
insert ignore into childx values(7,77,NULL,1);
select 'null_fk',id,pid,v from childx where id=7;
set foreign_key_checks=0;
insert into childx values(8,88,99,0);
set foreign_key_checks=1;
insert ignore into childx values(8,88,99,0) on duplicate key update pid=values(pid),v=v+1;
show warnings;
select 'historic',id,pid,v from childx where id=8;
insert into childx values(1,11,9,0),(9,99,2,0) on duplicate key update pid=values(pid);
select 'strict_sibling',count(*) from childx where id=9;
start transaction;
insert into pa values(10);
insert ignore into childx values(1,11,10,0) on duplicate key update pid=values(pid);
select 'uncommitted_parent',pid from childx where id=1;
rollback;
select 'after_rollback',pid from childx where id=1;
prepare s from 'insert ignore into childx values(1,11,?,0) on duplicate key update pid=values(pid)';
set @n=20;
execute s using @n;
show warnings;
insert into pa values(20);
execute s using @n;
select 'prepared_second',pid from childx where id=1;
deallocate prepare s;
insert ignore into childx values(2,22,1,1),(2,22,1,7),(2,22,1,-1),(12,112,2,0)
on duplicate key update pid=(select childx.pid+values(v)),v=v+1;
show warnings;
select id,pid,v from childx where id in (2,12) order by id;
-- An UPDATE arm with no conflict target still has bindable parameters.
create table keyless(pid int, v int, foreign key(pid) references pa(id));
prepare nk from 'insert ignore into keyless values(99,0),(?,1) on duplicate key update v=?';
set @fk=1, @unused=9;
execute nk using @fk,@unused;
show warnings;
select pid,v from keyless;
deallocate prepare nk;
-- Only an accepted insert may seed a previously unseen primary key. On an
-- existing key the offered FK is irrelevant when UPDATE changes only v.
create table pk_action(id int primary key, v int, pid int, foreign key(pid) references pa(id));
insert into pk_action values(1,1,1);
insert ignore into pk_action values(1,1,99),(2,4,99),(2,5,98),(2,10,1),(2,1,99),(3,1,99)
on duplicate key update v=v+values(v);
show warnings;
select id,v,pid from pk_action order by id;
insert ignore into pk_action values(4,7,99),(4,10,1),(4,1,99),(4,9,1),(4,1,1)
on duplicate key update pid=pid+values(v),v=v+1;
show warnings;
select id,v,pid from pk_action where id=4;
create table composite_parent(a int, b int, primary key(a,b));
insert into composite_parent values(1,2);
create table composite_child(id int primary key,a int,b int,foreign key(a,b) references composite_parent(a,b));
insert into composite_child values(1,1,2);
insert ignore into composite_child values(1,3,4),(2,3,NULL),(3,1,2) on duplicate key update a=values(a),b=values(b);
show warnings;
select 'composite',id,a,b from composite_child order by id;

-- All rows consume the shared reservation. Within it, only accepted rows
-- publish generated IDs, unique keys and LAST_INSERT_ID().
create table ai(id int auto_increment primary key,u int unique,v int check(v>0),pid int,foreign key(pid) references pa(id));
insert ignore into ai(u,v,pid) values(1,-2,9),(2,2,1),(1,1,9),(2,1,1),(4,1,2);
show warnings;
select 'ai_fks',id,u,v,pid from ai order by id;
select 'ai_last',last_insert_id();
insert into ai(u,v,pid) values(5,1,2);
select 'ai_next',id from ai where u=5;
create table ai_one(id int auto_increment primary key,v int check(v>0));
insert ignore into ai_one(v) values(-1),(5),(-2),(7);
show warnings;
select 'one',id,v from ai_one order by id;
drop database insert_ignore_constraint_actions;
