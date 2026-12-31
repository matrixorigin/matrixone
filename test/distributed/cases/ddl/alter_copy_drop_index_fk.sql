-- Paired COPY retirement must preserve each surviving referenced UNIQUE binding.
drop database if exists alter_copy_drop_index_fk;
create database alter_copy_drop_index_fk;
use alter_copy_drop_index_fk;
create table p(id int primary key,a int not null,b int not null,d int not null,unique key uk_a_b(a,b));
create table c(id int primary key,k int,constraint fk foreign key(k) references p(a));
insert into p values(1,10,20,30),(2,11,21,31);
insert into c values(1,10),(2,11);
-- Neither removing the suffix nor recycling the key name can remove the last covering key.
alter table p drop index uk_a_b,drop column b;
alter table p drop column b,drop key uk_a_b,add unique key uk_a_b(d);
select id,a,b,d from p order by id;
select unique_constraint_name from information_schema.referential_constraints where constraint_schema=database() and constraint_name='fk';
insert into c values(3,999);
-- A covering replacement from the same statement is eligible.
alter table p drop column b,drop index uk_a_b,add unique key uk_z(a,d);
select id,a,d from p order by id;
select id,k from c order by id;
select unique_constraint_name from information_schema.referential_constraints where constraint_schema=database() and constraint_name='fk';
insert into c values(3,999);
drop table c;
drop table p;
-- Self-reference also persists the new key in the table definition and catalog.
create table p(id int primary key,a int not null,b int not null,d int not null,ref int,unique key uk_a_b(a,b),unique key uk_z(a),constraint fk foreign key(ref) references p(a));
insert into p values(1,10,20,30,null),(2,11,21,31,10);
alter table p drop index uk_a_b,drop column b;
select id,a,d,ref from p order by id;
select unique_constraint_name from information_schema.referential_constraints where constraint_schema=database() and constraint_name='fk';
insert into p values(3,12,32,999);
drop table p;
create table p(id int primary key,a int not null,b int not null,d int not null,ref int,unique key uk_a_b(a,b),constraint fk foreign key(ref) references p(a));
insert into p values(1,10,20,30,null),(2,11,21,31,10);
alter table p drop column b,drop key uk_a_b;
select id,a,b,d,ref from p order by id;
select unique_constraint_name from information_schema.referential_constraints where constraint_schema=database() and constraint_name='fk';
alter table p rename column b to bb,drop index uk_a_b,drop column bb,add unique key uk_a_b(a);
select id,a,d,ref from p order by id;
select unique_constraint_name from information_schema.referential_constraints where constraint_schema=database() and constraint_name='fk';
insert into p values(3,12,32,999);
drop table p;
drop database alter_copy_drop_index_fk;
