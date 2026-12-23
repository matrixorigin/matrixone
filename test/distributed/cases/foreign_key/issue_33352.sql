-- Issue #33352: COPY column renames keep FK catalog names current across case conventions.
drop database if exists issue_33352;
drop database if exists issue_33352_peer;
create database issue_33352;
create database issue_33352_peer;
use issue_33352_peer;
create table p(id int primary key, V int unique);
create table c(id int primary key, V int, constraint fk_mixed foreign key(V) references p(V));

use issue_33352;
create table p(id int, V1 int, v2 int, primary key(id), unique key uk_p(V1, v2));
create table c(id int primary key, C1 int, c2 int,
    constraint fk_mixed foreign key(C1, c2) references p(V1, v2));
insert into p values(1,10,100),(2,20,200);
insert into c values(1,10,100);

-- Child-only COPY RENAME updates only its ordinal positions in the catalog.
alter table c rename column `C1` to `ChildA`, algorithm=copy;
select constraint_name,constraint_id,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_mixed'
order by constraint_id;

-- Parent-only completion and repeated renames preserve composite positions and origin case.
alter table p rename column `V1` to `ParentA`, algorithm=copy;
alter table c rename column c2 to `ChildB`, algorithm=copy;
alter table p rename column v2 to `ParentB`, algorithm=copy;
alter table c rename column `ChildA` to `ChildFinal`, algorithm=copy;
alter table p rename column `ParentA` to `ParentFinal`, algorithm=copy;
select constraint_name,constraint_id,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_mixed'
order by constraint_id;
select constraint_name,ordinal_position,column_name,referenced_column_name
from information_schema.key_column_usage
where constraint_schema='issue_33352' and constraint_name='fk_mixed'
order by ordinal_position;
show create table c;
select id,`ChildFinal`,`ChildB` from c order by id;
insert into c values(2,20,200);
--ERROR 1452 (23000): Cannot add or update a child row: a foreign key constraint fails
insert into c values(3,999,999);
--ERROR 1451 (23000): Cannot delete or update a parent row: a foreign key constraint fails
delete from p where id=1;
select id,`ChildFinal`,`ChildB` from c order by id;

-- A lowercase declaration is the parent-only and lowercase RENAME control.
create table p_lower(id int primary key, v int unique);
create table c_lower(id int primary key, v int,
    constraint fk_lower foreign key(v) references p_lower(v));
alter table p_lower rename column v to pv, algorithm=copy;
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_lower';
alter table c_lower rename column v to cv, algorithm=copy;
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_lower';

-- CHANGE resolves a differently-cased reference to a lowercase declaration.
create table p_change(id int primary key, v int unique);
create table c_change(id int primary key, v int,
    constraint fk_change_lower foreign key(v) references p_change(v));
alter table c_change change V cv int, algorithm=copy;
alter table p_change change V pv int, algorithm=copy;
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_change_lower';

-- A genuinely mixed declaration and repeated CHANGE use the same catalog contract.
create table p_change_mixed(id int primary key, V int unique);
create table c_change_mixed(id int primary key, V int,
    constraint fk_change_mixed foreign key(V) references p_change_mixed(V));
alter table c_change_mixed change V `ChildChange` int, algorithm=copy;
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_change_mixed';
alter table p_change_mixed change V `ParentChange` int, algorithm=copy;
alter table c_change_mixed change `ChildChange` `ChildFinal` int, algorithm=copy;
alter table p_change_mixed change `ParentChange` `ParentFinal` int, algorithm=copy;
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_change_mixed';

-- Deferred parents bind after case-only INPLACE renames using normalized identity.
set foreign_key_checks=0;
create table fw_upper(id int primary key, MiX int,
    constraint fk_fw_upper foreign key(MiX) references fw_parent(id));
create table fw_lower(id int primary key, MiX int,
    constraint fk_fw_lower foreign key(MiX) references fw_parent(id));
alter table fw_upper rename column MiX to MIX, algorithm=inplace;
alter table fw_lower rename column MiX to mix, algorithm=inplace;
set foreign_key_checks=1;
create table fw_parent(id int primary key);
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name in ('fk_fw_upper','fk_fw_lower')
order by constraint_name;
insert into fw_parent values(1),(2);
insert into fw_upper values(1,1);
insert into fw_lower values(2,2);
--ERROR 1452 (23000): Cannot add or update a child row: a foreign key constraint fails
insert into fw_upper values(3,999);
--ERROR 1452 (23000): Cannot add or update a child row: a foreign key constraint fails
insert into fw_lower values(4,999);
--ERROR 1451 (23000): Cannot delete or update a parent row: a foreign key constraint fails
delete from fw_parent where id=1;
--ERROR 1451 (23000): Cannot delete or update a parent row: a foreign key constraint fails
delete from fw_parent where id=2;
select * from fw_upper order by id;
select * from fw_lower order by id;
drop table fw_upper;
drop table fw_lower;
drop table fw_parent;

-- Case-only parent renames survive DROP and recreation with incoming references.
create table rp_parent(id int primary key, MiX int unique);
create table rp_child(id int primary key, pid int,
    constraint fk_rp foreign key(pid) references rp_parent(MiX));
alter table rp_parent rename column MiX to MIX, algorithm=inplace;
set foreign_key_checks=0;
drop table rp_parent;
set foreign_key_checks=1;
create table rp_parent(id int primary key, MIX int unique);
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_rp';
show create table rp_child;
insert into rp_parent values(1,10),(2,20);
insert into rp_child values(1,10);
--ERROR 1452 (23000): Cannot add or update a child row: a foreign key constraint fails
insert into rp_child values(2,999);
--ERROR 1451 (23000): Cannot delete or update a parent row: a foreign key constraint fails
delete from rp_parent where id=1;
alter table rp_parent rename column MIX to mix, algorithm=inplace;
set foreign_key_checks=0;
drop table rp_parent;
set foreign_key_checks=1;
create table rp_parent(id int primary key, mix int unique);
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_rp';
insert into rp_parent values(1,10),(2,20);
insert into rp_child values(3,20);
--ERROR 1452 (23000): Cannot add or update a child row: a foreign key constraint fails
insert into rp_child values(4,999);
--ERROR 1451 (23000): Cannot delete or update a parent row: a foreign key constraint fails
delete from rp_parent where id=2;
select * from rp_child order by id;
drop table rp_child;
drop table rp_parent;

-- Differing-case recreation must not leave stale metadata after a later rename.
create table st_parent(id int primary key, MiX int unique);
create table st_child(id int primary key, pid int,
    constraint fk_st foreign key(pid) references st_parent(MiX));
alter table st_parent rename column MiX to MIX, algorithm=inplace;
set foreign_key_checks=0;
drop table st_parent;
set foreign_key_checks=1;
create table st_parent(id int primary key, mix int unique);
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_st';
select constraint_name,ordinal_position,column_name,referenced_column_name
from information_schema.key_column_usage
where constraint_schema='issue_33352' and constraint_name='fk_st'
order by ordinal_position;
show create table st_child;
insert into st_parent values(1,10),(2,20);
insert into st_child values(1,10);
alter table st_parent rename column mix to NextKey, algorithm=inplace;
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_st';
select constraint_name,ordinal_position,column_name,referenced_column_name
from information_schema.key_column_usage
where constraint_schema='issue_33352' and constraint_name='fk_st'
order by ordinal_position;
show create table st_child;
insert into st_child values(3,20);
--ERROR 1452 (23000): Cannot add or update a child row: a foreign key constraint fails
insert into st_child values(4,999);
--ERROR 1451 (23000): Cannot delete or update a parent row: a foreign key constraint fails
delete from st_parent where id=2;
drop table st_child;
drop table st_parent;

-- Same-case recreation is the passing control for the subsequent parent rename.
create table sc_parent(id int primary key, MiX int unique);
create table sc_child(id int primary key, pid int,
    constraint fk_sc foreign key(pid) references sc_parent(MiX));
alter table sc_parent rename column MiX to MIX, algorithm=inplace;
set foreign_key_checks=0;
drop table sc_parent;
set foreign_key_checks=1;
create table sc_parent(id int primary key, MIX int unique);
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_sc';
select constraint_name,ordinal_position,column_name,referenced_column_name
from information_schema.key_column_usage
where constraint_schema='issue_33352' and constraint_name='fk_sc'
order by ordinal_position;
alter table sc_parent rename column MIX to NextKey, algorithm=inplace;
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_sc';
select constraint_name,ordinal_position,column_name,referenced_column_name
from information_schema.key_column_usage
where constraint_schema='issue_33352' and constraint_name='fk_sc'
order by ordinal_position;
show create table sc_child;
insert into sc_parent values(1,10),(2,20);
insert into sc_child values(1,10);
--ERROR 1452 (23000): Cannot add or update a child row: a foreign key constraint fails
insert into sc_child values(2,999);
--ERROR 1451 (23000): Cannot delete or update a parent row: a foreign key constraint fails
delete from sc_parent where id=1;
drop table sc_child;
drop table sc_parent;

-- A failed COPY rolls back the rename, the new constraint, and prior FK metadata.
create table rb_p(id int primary key, V int unique);
create table rb_c(id int primary key, V int, orphan int,
    constraint fk_rb_keep foreign key(V) references rb_p(V));
insert into rb_p values(1,10);
insert into rb_c values(1,10,999);
--ERROR 1452 (23000): Cannot add or update a child row: a foreign key constraint fails
alter table rb_c rename column V to cv,
    add constraint fk_rb_bad foreign key(orphan) references rb_p(id), algorithm=copy;
select constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and table_name='rb_c'
order by constraint_name;
select count(*) as bad_constraint_count from mo_catalog.mo_foreign_keys
where db_name='issue_33352' and constraint_name='fk_rb_bad';
show create table rb_c;

-- The peer schema, table, and identically-named constraint remain untouched.
select db_name,table_name,constraint_name,column_name,refer_column_name
from mo_catalog.mo_foreign_keys
where db_name='issue_33352_peer' and table_name='c' and constraint_name='fk_mixed';

drop database issue_33352;
drop database issue_33352_peer;
select count(*) as remaining_fk_count from mo_catalog.mo_foreign_keys
where db_name in ('issue_33352','issue_33352_peer');
