drop snapshot if exists pub_member_restore_before;
drop publication if exists pub_member_restore_scope;
drop publication if exists pub_member_restore_single;
drop database if exists pub_member_restore;
drop account if exists pub_member_restore_reader;

create account pub_member_restore_reader admin_name 'admin' identified by '111';
create database pub_member_restore;
use pub_member_restore;
create table facts(id int primary key);
create table anchor(id int primary key);
create table child(id int primary key, anchor_id int, foreign key(anchor_id) references anchor(id));
create table private_base(id int primary key);
insert into facts values (10);
insert into anchor values (1);
insert into child values (20, 1);
insert into private_base values (1), (2);
create view published_v as select id from private_base where id = 1;
create publication pub_member_restore_scope database pub_member_restore
    table anchor,private_base account pub_member_restore_reader;
create snapshot pub_member_restore_before for database pub_member_restore;

-- Use the current membership, including an entirely new publication and a revoked member.
alter publication pub_member_restore_scope table anchor,child,published_v;
create publication pub_member_restore_single database pub_member_restore
    table facts account pub_member_restore_reader;
update facts set id = 11;
update child set id = 21;
alter view published_v as select id from private_base where id = 2;

-- @session:id=1&user=pub_member_restore_reader:admin&password=111
create database member_scope from sys publication pub_member_restore_scope;
create database member_single from sys publication pub_member_restore_single;
prepare read_member from 'select id from member_single.facts';
execute read_member;
select id, anchor_id from member_scope.child;
select id from member_scope.published_v;
-- @session

restore table pub_member_restore.facts{snapshot='pub_member_restore_before'};
restore table pub_member_restore.child{snapshot='pub_member_restore_before'};
restore table pub_member_restore.published_v{snapshot='pub_member_restore_before'};
restore table pub_member_restore.private_base{snapshot='pub_member_restore_before'};
update facts set id = 12;
restore table pub_member_restore.facts{snapshot='pub_member_restore_before'};

select pub_name, table_list from mo_catalog.mo_pubs
    where database_name = 'pub_member_restore' order by pub_name;
select pub_name, pub_tables, status from mo_catalog.mo_subs
    where pub_account_name = 'sys' and sub_name in ('member_scope', 'member_single') order by pub_name;

-- @session:id=1&user=pub_member_restore_reader:admin&password=111
execute read_member;
select id, anchor_id from member_scope.child;
select id from member_scope.published_v;
select id from member_scope.anchor;
select id from member_scope.private_base;
-- @session

-- A real DROP removes membership even when a new table reuses the name.
drop table facts;
create table facts(id int primary key);
insert into facts values (99);
select pub_name, length(table_list) as list_length from mo_catalog.mo_pubs
    where database_name = 'pub_member_restore' order by pub_name;
select pub_name, pub_tables, status from mo_catalog.mo_subs
    where pub_account_name = 'sys' and sub_name = 'member_single';

-- @session:id=1&user=pub_member_restore_reader:admin&password=111
execute read_member;
deallocate prepare read_member;
drop database member_single;
drop database member_scope;
-- @session

drop snapshot pub_member_restore_before;
drop publication pub_member_restore_single;
drop publication pub_member_restore_scope;
drop database pub_member_restore;
drop account pub_member_restore_reader;
