drop database if exists fk_delete_parent_identity;
create database fk_delete_parent_identity;
use fk_delete_parent_identity;

create table parent(id int primary key);
create table child(id int primary key, parent_id int,
    constraint fk_parent foreign key(parent_id) references parent(id) on delete restrict);
insert into parent values (1), (2);
insert into child values (10, 1);

set @@session.foreign_key_checks = 0;
delete from parent;
insert into parent values (1), (2);
set @@session.foreign_key_checks = 1;

insert into child values (20, 1);
select * from child order by id;
delete from parent where id = 1;
select * from parent order by id;

drop database fk_delete_parent_identity;
