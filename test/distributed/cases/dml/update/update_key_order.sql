drop database if exists update_key_order;
create database update_key_order;
use update_key_order;

create table pk_t(id int primary key, v int);
insert into pk_t values (1,100),(2,200);
update pk_t set id=id+1,v=v+1 order by id;
select * from pk_t order by id;
update pk_t set id=id+1,v=v+1 order by id limit 2;
select * from pk_t order by id;
update pk_t set id=3-id,v=v+1;
select * from pk_t order by id;
update pk_t set id=3-id,v=v+1 order by id limit 2;
select * from pk_t order by id;
update pk_t set id=2,v=v+1 where id=1;
select * from pk_t order by id;
update pk_t set id=id+1,v=v+1 order by id desc;
select * from pk_t order by id;
update pk_t set id=id+10,v=v+1 order by id;
select * from pk_t order by id;

create table uk_t(id int primary key,u int unique,v int);
insert into uk_t values (1,10,0),(2,20,0),(3,null,0);
update uk_t set u=case id when 1 then 20 else 30 end,v=v+1 order by id limit 2;
select * from uk_t order by id;
update uk_t set u=case id when 1 then 20 else 10 end,v=v+1 where id<3 order by id;
select * from uk_t order by id;
update uk_t set u=case id when 1 then 30 when 2 then 10 else null end,v=v+1 order by id;
select * from uk_t order by id;

create table uk_default_t(id int primary key,u int unique default 7);
insert into uk_default_t values (1,20);
update uk_default_t set u=default where id=1;
select * from uk_default_t;
update uk_default_t set u=20 where id=1;
update uk_default_t set u=default where id=1 limit 1;
select * from uk_default_t;

create table generated_t(id int primary key,v int,g int generated always as (v+1) stored,unique key (g));
insert into generated_t(id,v) values (1,10),(2,20);
update generated_t set v=case id when 1 then 20 else 30 end order by id limit 2;
select * from generated_t order by id;
update generated_t set v=case id when 1 then 20 else 30 end order by id desc;
select * from generated_t order by id;

create table self_cascade_t(id int primary key, parent_id int, payload int, foreign key(parent_id) references self_cascade_t(id) on update cascade);
insert into self_cascade_t values (1,null,100);
insert into self_cascade_t values (2,1,200);
update self_cascade_t set id=id+1,payload=payload+1 order by id asc;
select * from self_cascade_t order by id;
update self_cascade_t set id=id+1,payload=payload+1 order by id desc;
select * from self_cascade_t order by id;

create table self_cascade_uk_t(id int primary key, parent_id int, slot int, unique key parent_slot(parent_id,slot), foreign key(parent_id) references self_cascade_uk_t(id) on update cascade);
insert into self_cascade_uk_t values (10,null,7),(20,null,7);
insert into self_cascade_uk_t values (1,10,7),(2,20,7);
update self_cascade_uk_t set id=case when id>=10 then id+10 else id end order by case id when 20 then 1 when 10 then 2 else id+2 end;
select * from self_cascade_uk_t order by id;
update self_cascade_uk_t set id=case when id>=10 then id+10 else id end order by id desc;
select * from self_cascade_uk_t order by id;
insert into self_cascade_uk_t values (3,30,7);
insert into self_cascade_uk_t values (10,null,7);
insert into self_cascade_uk_t values (3,10,7);
select * from self_cascade_uk_t order by id;

create table composite_t(a int,b int,v int,primary key(a,b));
insert into composite_t values (1,1,10),(1,2,20);
update composite_t set b=b+1,v=v+1 order by b;
select * from composite_t order by a,b;
update composite_t set b=b+1,v=v+1 order by b desc;
select * from composite_t order by a,b;

-- The target image spans multiple execution batches.
create table batch_t(id int primary key,v int);
insert into batch_t select result,result from generate_series(1,9000) g;
-- @pattern
update batch_t set id=id+1,v=v+1 order by id;
select count(*) as n,min(id) as first_id,max(id) as last_id,sum(id<>v) as changed_payload from batch_t;
update batch_t set id=id+1,v=v+1 order by id desc;
select count(*) as n,min(id) as first_id,max(id) as last_id,sum(id<>v) as changed_payload from batch_t;
drop database update_key_order;
