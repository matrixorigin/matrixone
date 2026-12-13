drop database if exists fk_issue_33667;
create database fk_issue_33667;
use fk_issue_33667;
set session foreign_key_checks = 0;
create table a (id int primary key, b_id int, constraint fk_a_b foreign key (b_id) references b(id) on delete cascade);
create table b (id int primary key, a_id int, constraint fk_b_a foreign key (a_id) references a(id) on delete cascade);
insert into a values (1, null), (2, 1);
insert into b values (1, 1), (2, 2);
set session foreign_key_checks = 1;
-- A later replacement would cascade to an earlier replacement image.
replace into a values (3, 1), (1, null);
replace into a values (1, null), (1, null);
prepare cyclic_values from 'replace into a values (?, ?), (?, ?)';
set @new_id = 3, @parent_id = 1, @root_id = 1, @no_parent = null;
execute cyclic_values using @new_id, @parent_id, @root_id, @no_parent;
deallocate prepare cyclic_values;
create table offered (id int primary key, b_id int);
insert into offered values (1, null), (3, 1);
replace into a select * from offered order by id desc;
prepare cyclic_select from 'replace into a select * from offered where id <= ? order by id desc';
execute cyclic_select using @new_id;
set @empty_id = 0;
execute cyclic_select using @empty_id;
-- @session:id=1{
use fk_issue_33667;
select * from a order by id;
select * from b order by id;
-- @session}
execute cyclic_select using @root_id;
deallocate prepare cyclic_select;
-- @session:id=1{
use fk_issue_33667;
select * from a order by id;
select * from b order by id;
-- @session}
drop database fk_issue_33667;
create database fk_issue_33667;
use fk_issue_33667;
set session foreign_key_checks = 0;
create table a (id int primary key, b_id int, constraint fk_a_b foreign key (b_id) references b(id) on delete cascade);
create table b (id int primary key, a_id int, constraint fk_b_a foreign key (a_id) references a(id) on delete cascade);
insert into a values (1, null), (2, 1);
insert into b values (1, 1), (2, 2);
set session foreign_key_checks = 1;
replace into b values (2, 2);
replace into b values (1, 1);
-- @session:id=1{
use fk_issue_33667;
select * from a order by id;
select * from b order by id;
-- @session}
-- Reject a replacement that would reference the parent it cascades away.
replace into a values (1, 1);
-- @session:id=1{
use fk_issue_33667;
select * from a order by id;
select * from b order by id;
-- @session}
-- Traverse more than one schema cycle and terminate on a repeated row.
set session foreign_key_checks = 0;
insert into a values (2, 1), (3, 2), (4, 3), (9, null);
insert into b values (2, 2), (3, 3), (4, 4), (9, 9);
update a set b_id = 4 where id = 1;
set session foreign_key_checks = 1;
replace into a values (1, null);
-- @session:id=1{
use fk_issue_33667;
select * from a order by id;
select * from b order by id;
-- @session}
-- Acyclic CASCADE retains its existing behavior.
create table p (id int primary key, v int);
create table c (id int primary key, p_id int, foreign key (p_id) references p(id) on delete cascade);
insert into p values (1, 10), (2, 20);
insert into c values (1, 1), (2, 2);
replace into p values (1, 11), (3, 30);
-- @session:id=1{
use fk_issue_33667;
select * from p order by id;
select * from c order by id;
-- @session}

-- A different parent row can still cover a referenced primary-key prefix.
set session foreign_key_checks = 0;
create table x (id int primary key, y_key int, foreign key (y_key) references y(k) on delete cascade);
create table y (k int, seq int, x_id int, primary key (k, seq), foreign key (x_id) references x(id) on delete cascade);
insert into x values (1, null), (2, null);
insert into y values (7, 1, 1), (7, 2, 2);
set session foreign_key_checks = 1;
replace into x values (1, 7);
-- @session:id=1{
use fk_issue_33667;
select * from x order by id;
select * from y order by k, seq;
-- @session}
drop database fk_issue_33667;
