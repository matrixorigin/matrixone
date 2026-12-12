-- @suite
-- @setup
set @mode2_previous = @@global.lower_case_table_names;
set global lower_case_table_names = 2;

-- @session:id=1&user=sys:root&password=111
select @@session.lower_case_table_names;
drop publication if exists qa_mode2_issue29418_pub;
drop database if exists QaMode2Issue29418;
drop database if exists qamode2issue29418;
create database QaMode2Issue29418;

-- @session
-- @session:id=2&user=sys:root&password=111
select datname from mo_catalog.mo_database where account_id = 0 and datname = 'QaMode2Issue29418';
set @first_id = (select dat_id from mo_catalog.mo_database where account_id = 0 and datname = 'QaMode2Issue29418');
drop database QaMode2Issue29418;
select count(*) from mo_catalog.mo_database where account_id = 0 and dat_id = @first_id;

create database QaMode2Issue29418;
set @new_id = (select dat_id from mo_catalog.mo_database where account_id = 0 and datname = 'QaMode2Issue29418');
select @new_id <> @first_id as new_database;
create publication qa_mode2_issue29418_pub database QaMode2Issue29418 account all;
drop database if exists `QaMode2Issue29418`;
select d.dat_id = @new_id as same_target from mo_catalog.mo_pubs p join mo_catalog.mo_database d
on p.account_id = d.account_id and p.database_id = d.dat_id where p.account_id = 0 and p.pub_name = 'qa_mode2_issue29418_pub';
drop publication qa_mode2_issue29418_pub;
drop schema if exists `QaMode2Issue29418`;
select count(*) from mo_catalog.mo_database where account_id = 0 and dat_id = @new_id;

-- @session

-- An ordinary owner must be able to drop the database with its original name.
drop user if exists qa29418owner;
drop role if exists qa29418role;
-- Keep the sys owner's ID distinct from the other tenant's accountadmin.
drop role if exists qa29418spare;
create role qa29418spare;
create role qa29418role;
grant create database on account * to qa29418role;
create user qa29418owner identified by 'test123' default role qa29418role;

-- @session:id=3&user=sys:qa29418owner:qa29418role&password=test123
create database QaMode2Issue29418;
drop database QaMode2Issue29418;
-- @session

-- Existing catalogs may contain both spellings. Keep the other database and its ownership.
set global lower_case_table_names = 0;
-- @session:id=4&user=sys:qa29418owner:qa29418role&password=test123
create database qamode2issue29418;
create database QaMode2Issue29418;
-- @session
set @lower_id = (select dat_id from mo_catalog.mo_database where account_id = 0 and datname = 'qamode2issue29418');
select count(distinct d.dat_id) as owned_databases from mo_catalog.mo_database d join mo_catalog.mo_role_privs p on d.dat_id = p.obj_id
where d.account_id = 0 and lower(d.datname) = 'qamode2issue29418' and p.role_name = 'qa29418role' and p.privilege_name = 'database ownership';

set global lower_case_table_names = 2;
-- @session:id=5&user=sys:qa29418owner:qa29418role&password=test123
drop database QaMode2Issue29418;
-- @session
select count(*) from mo_catalog.mo_database where account_id = 0 and datname = 'QaMode2Issue29418';
-- @session:id=6&user=sys:root&password=111
drop schema if exists `QaMode2Issue29418`;
-- @session
select datname, dat_id = @lower_id as original_id from mo_catalog.mo_database where account_id = 0 and lower(datname) = 'qamode2issue29418';
select count(*) from mo_catalog.mo_role_privs where role_name = 'qa29418role' and privilege_name = 'database ownership' and obj_id = @lower_id;

-- A failed DROP must keep the current database. EXECUTE must clear it after a successful DROP.
-- @session:id=15&user=sys:root&password=111
use qamode2issue29418;
create publication qa_mode2_issue29418_pub database qamode2issue29418 account all;
drop database if exists qamode2issue29418;
select database() = 'qamode2issue29418' as still_selected;
drop publication qa_mode2_issue29418_pub;
use qamode2issue29418;
prepare qa_drop from 'drop schema qamode2issue29418';
execute qa_drop;
select database() is null as cleared;
deallocate prepare qa_drop;
-- @session

-- A same-named database in another tenant must not supply the owner's role.
drop account if exists qa29422acc;
create account qa29422acc admin_name 'admin' identified by 'test123';
-- @session:id=7&user=qa29422acc:admin&password=test123
set global lower_case_table_names = 2;
-- @session
-- @session:id=8&user=qa29422acc:admin&password=test123
create database QaShared29422;
create table QaShared29422.Marker(id int);
insert into QaShared29422.Marker values (71);
-- @session
-- @session:id=9&user=sys:qa29418owner:qa29418role&password=test123
create database QaShared29422;
create table QaShared29422.Marker(id int);
-- @session
select count(*) as owned_tables from mo_catalog.mo_role_privs p join mo_catalog.mo_tables t on t.rel_logical_id = p.obj_id
where t.account_id = 0 and t.reldatabase = 'QaShared29422' and t.relname = 'Marker' and p.role_name = 'qa29418role' and p.privilege_name = 'table ownership';
-- @session:id=10&user=sys:qa29418owner:qa29418role&password=test123
drop database QaShared29422;
-- @session
select count(*) as remaining_grants from mo_catalog.mo_role_privs where role_name = 'qa29418role' and privilege_name in ('database ownership', 'table ownership');
-- @session:id=11&user=qa29422acc:admin&password=test123
select id from QaShared29422.Marker;
drop database QaShared29422;
-- @session
drop account qa29422acc;

-- Conditional CREATE grants ownership only when an object was created.
-- @session:id=12&user=sys:root&password=111
drop database if exists QaExisting29422;
create database QaExisting29422;
create table QaExisting29422.ExistingT(id int);
grant create table on database QaExisting29422 to qa29418role;
-- @session
-- @session:id=13&user=sys:qa29418owner:qa29418role&password=test123
create database if not exists QaExisting29422;
create table if not exists QaExisting29422.ExistingT(id int);
create table if not exists QaExisting29422.NewT(id int);
-- @session
select p.privilege_name, t.relname from mo_catalog.mo_role_privs p left join mo_catalog.mo_tables t on t.account_id = 0 and t.rel_logical_id = p.obj_id
where p.role_name = 'qa29418role' and p.privilege_name in ('database ownership', 'table ownership') order by p.privilege_name, t.relname;
-- @session:id=14&user=sys:root&password=111
drop database QaExisting29422;
-- @session

drop user qa29418owner;
drop role qa29418role;
drop role qa29418spare;
set global lower_case_table_names = @mode2_previous;
