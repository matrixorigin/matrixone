drop database if exists fk_issue_33437;
create database fk_issue_33437;
use fk_issue_33437;

create table parent (id varchar(16) primary key, version int);
create table child (p varchar(16), id varchar(16) primary key, foreign key (p) references parent(id) on delete cascade);
create table grandchild (id varchar(16) primary key, payload int, c varchar(16), foreign key (c) references child(id) on delete cascade);
insert into parent values ('a', 1), ('b', 1);
insert into child values ('a', 'x'), ('a', 'y'), ('b', 'z'), (null, 'w');
insert into grandchild values ('g1', 10, 'x'), ('g2', 20, 'y'), ('g3', 30, 'z'), ('g4', 40, 'w');

-- Rolling back the REPLACE must restore the original parent and both descendant branches.
begin;
replace into parent values ('a', 2);
rollback;
select parent.version, child.id as child_id, grandchild.id as grandchild_id from parent join child on child.p = parent.id join grandchild on grandchild.c = child.id where parent.id = 'a' order by child.id;

-- Replacing a conflict and inserting a new key must leave both unrelated branches intact.
replace into parent values ('a', 2), ('new', 1);
select id, version from parent order by id;
select id, p from child order by id;
select id, payload, c from grandchild order by id;

drop database fk_issue_33437;
