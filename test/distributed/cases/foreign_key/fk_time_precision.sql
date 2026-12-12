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


-- A keyless duplicate-key INSERT still validates each foreign key independently.
create table int_parent(id int primary key);
insert into int_parent values(7);
create table keyless_child(id int, pid time(3), k int, foreign key(pid) references p(id), foreign key(k) references int_parent(id));
insert into keyless_child values(1,null,7);
insert into keyless_child values(2,null,null),(3,'01:02:03',null);
insert into keyless_child values(4,null,null),(5,'01:02:03',null) on duplicate key update id=values(id);
insert into keyless_child values(6,null,8) on duplicate key update id=values(id);
insert into keyless_child values(7,null,7),(8,null,null) on duplicate key update id=values(id);
select id, cast(pid as char) as pid_text, k from keyless_child order by id;

-- Both legacy FK checks must emit two validation rows despite three parent matches per key.
create table duplicate_parent(id int, seq int, primary key(id, seq));
insert into duplicate_parent values(7,1),(7,2),(7,3);
create table duplicate_child(id int, a int, b int, foreign key(a) references duplicate_parent(id), foreign key(b) references duplicate_parent(id));
-- @regex("(?s)(?:-> +Join[^\n]*\n +Analyze:[^\n]*outputRows=2 [^\n]*\n +Join Type: LEFT.*?){2}", true)
explain analyze insert into duplicate_child values(1,7,7),(2,7,7) on duplicate key update id=values(id);
insert into duplicate_child values(3,null,7),(4,7,8) on duplicate key update id=values(id);
select id, a, b from duplicate_child order by id;

-- A nullable, non-unique composite parent key still uses hash lookup on the legacy path.
create table composite_lookup_parent(k int, t time(3), seq int primary key, unique key lookup_key(k,t,seq));
insert into composite_lookup_parent values(7,'01:02:03.123',1),(7,'01:02:03.123',2),(7,null,3),(null,'01:02:03.123',4),(8,'02:03:04.234',5);
create table composite_lookup_child(id int, k int, t time(3), foreign key(k,t) references composite_lookup_parent(k,t));
-- @regex("(?s)^(?!.*loop join).*hash join.*", true)
explain phyplan insert into composite_lookup_child values(1,8,'02:03:04.234'),(2,7,'01:02:03.123'),(3,7,null),(4,null,'01:02:03.123') on duplicate key update id=values(id);
insert into composite_lookup_child values(5,8,'02:03:04.234'),(6,7,'02:03:04.234') on duplicate key update id=values(id);
select id,k,cast(t as char) as t_text from composite_lookup_child order by id;

-- Parent actions ignore old mixed-width rows and still act on a matching same-width child.
create table reverse_p(id time(0) primary key);
create table reverse_c(id int primary key, pid time(3), foreign key(pid) references reverse_p(id) on update cascade on delete cascade);
create table reverse_same(id int primary key, pid time(0), other_pid time(3), foreign key(pid) references reverse_p(id) on update cascade on delete set null, foreign key(other_pid) references reverse_p(id) on update set null on delete set null);
insert into reverse_p values('01:02:03'),('02:03:04');
set foreign_key_checks = 0;
insert into reverse_c values(1,'01:02:03'),(2,'02:03:04');
insert into reverse_same values(1,'01:02:03','01:02:03'),(2,'02:03:04','02:03:04');
set foreign_key_checks = 1;
update reverse_p set id='03:04:05' where id='01:02:03';
delete from reverse_p where id='02:03:04';
select cast(id as char) as parent_text from reverse_p order by id;
select id, cast(pid as char) as pid_text from reverse_c order by id;
select id, cast(pid as char) as pid_text, cast(other_pid as char) as other_text from reverse_same order by id;

-- Reverse width direction and RESTRICT, with a same-width parent-row control.
create table restrict_p(id time(3) primary key);
create table restrict_other(id int primary key, pid time(0), foreign key(pid) references restrict_p(id));
create table restrict_same(id int primary key, pid time(4), foreign key(pid) references restrict_p(id));
insert into restrict_p values('01:02:03'),('02:03:04'),('04:05:06');
insert into restrict_same values(1,'04:05:06');
set foreign_key_checks = 0;
insert into restrict_other values(1,'01:02:03'),(2,'02:03:04');
set foreign_key_checks = 1;
update restrict_p set id='03:04:05' where id='01:02:03';
delete from restrict_p where id='02:03:04';
update restrict_p set id='05:06:07' where id='04:05:06';
delete from restrict_p where id='04:05:06';
select cast(id as char) as parent_text from restrict_p order by id;
select id, cast(pid as char) as pid_text from restrict_other order by id;
select id, cast(pid as char) as pid_text from restrict_same order by id;

drop database fk_time_precision;
