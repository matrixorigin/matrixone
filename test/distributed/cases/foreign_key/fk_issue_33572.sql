drop database if exists fk_issue_33572;
create database fk_issue_33572;
use fk_issue_33572;
set foreign_key_checks = 1;

-- RESTRICT ignores the explicitly deleted child row, but still sees its sibling.
create table parent_restrict (id int primary key, v int);
create table child_restrict (
    id int primary key,
    parent_id int,
    v int,
    key k_v (v),
    constraint fk_restrict foreign key (parent_id) references parent_restrict(id) on delete restrict
);
insert into parent_restrict values (1, 10), (2, 20);
insert into child_restrict values (1, 1, 100), (2, 1, 200), (3, 2, 300);
delete child_restrict, parent_restrict
from parent_restrict join child_restrict on child_restrict.parent_id = parent_restrict.id
where parent_restrict.id = 1 and child_restrict.id = 1;
-- @session:id=1{
use fk_issue_33572;
select id from parent_restrict order by id;
select id, parent_id, v from child_restrict order by id;
select count(*) as orphan_count
from child_restrict c left join parent_restrict p on c.parent_id = p.id
where p.id is null;
-- @session}

-- All referencing rows are explicit targets. An unmatched side contributes no row ID.
insert into parent_restrict values (4, 40);
delete p, c
from parent_restrict p left join child_restrict c on c.parent_id = p.id
where p.id in (1, 4);
select row_count();
select id from parent_restrict order by id;
select id, parent_id from child_restrict order by id;

-- CASCADE removes the surviving sibling after the direct child target is deleted.
create table parent_cascade (id int primary key, v int);
create table child_cascade (
    id int primary key,
    parent_id int,
    v int,
    key k_v (v),
    constraint fk_cascade foreign key (parent_id) references parent_cascade(id) on delete cascade
);
insert into parent_cascade values (1, 10), (2, 20);
insert into child_cascade values (1, 1, 100), (2, 1, 200), (3, 2, 300);
delete child_cascade, parent_cascade
from parent_cascade join child_cascade on child_cascade.parent_id = parent_cascade.id
where parent_cascade.id = 1 and child_cascade.id = 1;
select row_count();
select id from parent_cascade order by id;
select id, parent_id, v from child_cascade order by id;
select count(*) as orphan_count
from child_cascade c left join parent_cascade p on c.parent_id = p.id
where p.id is null;

drop database fk_issue_33572;
