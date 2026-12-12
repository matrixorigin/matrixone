drop database if exists fk_time_precision;
create database fk_time_precision;
use fk_time_precision;
set foreign_key_checks = 1;

create table p(id time(0) primary key);
insert into p values('01:02:03');
create table c(id int primary key, pid time(3), foreign key(pid) references p(id));
insert into c values(1,'01:02:03');
insert into c values(2,'02:03:04');

create table same_precision(id int primary key, pid time(0), foreign key(pid) references p(id));
insert into same_precision values(1,'01:02:03');
insert into same_precision values(2,'02:03:04');
-- @session:id=1{
use fk_time_precision;
select id, cast(pid as char) as pid_text from c order by id;
select id, cast(pid as char) as pid_text from same_precision order by id;
select cast(id as char) as parent_text from p order by id;
-- @session}

-- NULL still exempts a row, including in IGNORE and duplicate-key handling.
insert ignore into c values(3,'01:02:03'),(4,null);
update c set pid='01:02:03' where id=4;
insert into c values(5,'01:02:03') on duplicate key update pid=values(pid);
insert into c values(4,'01:02:03') on duplicate key update pid=values(pid);
insert into c values(4,'01:02:03') on duplicate key update id=4;
replace into c values(6,'01:02:03');
select id, cast(pid as char) as pid_text from c order by id;

-- Differing declarations can use the same index representation.
create table p1(id time(1) primary key);
insert into p1 values('01:02:03.1');
create table c2(id int primary key, pid time(2), foreign key(pid) references p1(id));
insert into c2 values(1,'01:02:03.10');
insert into c2 values(2,'01:02:03.11');
select id, cast(pid as char) as pid_text from c2 order by id;
select cast('01:02:03' as time(0)) = cast('01:02:03' as time(3)) as time_values_equal;

-- With no candidate rows there is no foreign key violation.
create table c_not_null(id int primary key, pid time(3) not null, foreign key(pid) references p(id));
insert into c_not_null select 1, cast('01:02:03' as time(3)) where false;
select count(*) as child_count from c_not_null;

-- Validate only the rows surviving the source query.
create table composite_parent(k int, t time(0), primary key(k,t));
insert into composite_parent values(7,'01:02:03');
create table composite_child(id int primary key, k int, t time(3) default '01:02:03', foreign key(k,t) references composite_parent(k,t));
create table fk_source_a(id int, k int);
create table fk_source_b(id int, k int);
insert into fk_source_a values(1,null),(2,7);
insert into fk_source_b values(2,7);
insert into composite_child(id,k) select id,k from fk_source_a except select id,k from fk_source_b;
insert into composite_child(id,k) select id+10,k from fk_source_a intersect select id+10,k from fk_source_a where id=1;
insert into composite_child(id,k) select a.id+20,a.k from fk_source_a a join fk_source_b b on a.id+1=b.id;
insert into composite_child(id,k) select id+30,k from fk_source_b except select id+30,k from fk_source_b;
insert into composite_child(id,k) select id+40,k from fk_source_a;
update composite_child c join fk_source_b b on c.id=b.id set c.k=b.k;
update composite_child c join fk_source_b b on c.id+1=b.id set c.k=b.k;
select id,k,cast(t as char) as t_text from composite_child order by id;

-- Adding an external foreign key also checks the rows already in the child table.
create table existing_child(id int primary key, pid time(3));
insert into existing_child values(1,'01:02:03');
alter table existing_child add foreign key(pid) references p(id);
select id, cast(pid as char) as pid_text from existing_child order by id;

-- Preserve writes on self-referencing tables with existing mixed-precision rows.
create table self_child(id time(0) primary key, pid time(3), foreign key(pid) references self_child(id));
set foreign_key_checks = 0;
insert into self_child values('01:02:03',null),('02:03:04','01:02:03');
set foreign_key_checks = 1;
insert into self_child values('03:04:05',null);
select cast(id as char) as self_id, cast(pid as char) as pid_text from self_child order by id;

drop database fk_time_precision;
