drop database if exists fk_issue_33535;
create database fk_issue_33535;
use fk_issue_33535;
set foreign_key_checks = 1;

-- A duplicate-skipped parent PK update must not cascade to the child.
create table parent_cascade (id int primary key, v int);
create table child_cascade (
    id int primary key,
    parent_id int,
    constraint fk_cascade foreign key (parent_id) references parent_cascade(id) on update cascade
);
insert into parent_cascade values (1, 10), (2, 20);
insert into child_cascade values (1, 1), (2, 2);
update ignore parent_cascade
set id = case id when 1 then 2 else 3 end, v = v + 1
order by id;
select id, v from parent_cascade order by id;
select id, parent_id from child_cascade order by id;
select count(*) as orphan_count
from child_cascade c left join parent_cascade p on c.parent_id = p.id
where p.id is null;

-- The same acceptance rule applies to ON UPDATE SET NULL.
create table parent_set_null (id int primary key, v int);
create table child_set_null (
    id int primary key,
    parent_id int,
    constraint fk_set_null foreign key (parent_id) references parent_set_null(id) on update set null
);
insert into parent_set_null values (1, 10), (2, 20);
insert into child_set_null values (1, 1), (2, 2);
update ignore parent_set_null
set id = case id when 1 then 2 else 3 end, v = v + 1
order by id;
select id, v from parent_set_null order by id;
select id, parent_id from child_set_null order by id;

-- A unique referenced key follows the same accepted-row path.
create table parent_unique (
    id int primary key,
    k int unique,
    v int
);
create table child_unique (
    id int primary key,
    parent_key int,
    constraint fk_unique foreign key (parent_key) references parent_unique(k) on update cascade
);
insert into parent_unique values (1, 10, 10), (2, 20, 20);
insert into child_unique values (1, 10), (2, 20);
update ignore parent_unique
set k = case id when 1 then 20 else 30 end, v = v + 1
order by id;
select id, k, v from parent_unique order by id;
select id, parent_key from child_unique order by id;
select count(*) as orphan_count
from child_unique c left join parent_unique p on c.parent_key = p.k
where p.k is null;

-- With no duplicate, every accepted parent update still cascades.
update ignore parent_cascade set id = id + 10 order by id;
select id, parent_id from child_cascade order by id;

-- A candidate must survive both the composite primary and unique key checks.
create table parent_two_keys (
    tenant int, id int, k int, slot int,
    primary key (tenant, id), unique key uk (k, slot)
);
create table child_two_keys (
    id int primary key, k int, slot int,
    foreign key (k, slot) references parent_two_keys(k, slot) on update cascade
);
insert into parent_two_keys values (1, 1, 10, 1), (1, 2, 20, 1), (1, 3, 30, 1), (1, 4, 60, 1);
insert into child_two_keys values (1, 10, 1), (2, 20, 1), (3, 30, 1), (4, 60, 1);
update ignore parent_two_keys
set k = case id when 1 then 40 when 2 then 60 else 50 end,
    id = case id when 1 then 4 else id + 4 end
where id < 4 order by id;
select id, k, slot from parent_two_keys order by id;
select id, k, slot from child_two_keys order by id;

-- A read-only join source can appear before the sole writable target.
-- The skipped parent keeps its child. The accepted sibling still fires its FK.
create table joined_parent (id int primary key, k int unique);
create table joined_child (id int primary key, k int,
    foreign key (k) references joined_parent(k) on update set null);
create table changes (id int primary key, proposed int, slot int unique);
insert into joined_parent values (1, 10), (2, 20), (3, 30);
insert into joined_child values (1, 10), (2, 20), (3, 30);
insert into changes values (1, 20, 100), (3, 40, 300);
update ignore changes s join joined_parent p on p.id = s.id set p.k = s.proposed;
select id, k from joined_parent order by id;
select id, k from joined_child order by id;

-- Each target may accept a row that the other target skips.
-- The child follows only the accepted parent transition.
insert into changes values (2, 20, 200);
update joined_child set k = 40 where id = 3;
update ignore changes s join joined_parent p on p.id = s.id
set p.k = case p.id when 1 then 20 else 50 end,
    s.slot = case s.id when 1 then 110 else 200 end
where s.id in (1, 3);
select row_count();
select id, k from joined_parent order by id;
select id, k from joined_child order by id;
select id, slot from changes order by id;

drop database fk_issue_33535;
