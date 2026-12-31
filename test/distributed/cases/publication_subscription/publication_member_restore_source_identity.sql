drop snapshot if exists pub_restore_foreign_sys_before;
drop snapshot if exists pub_restore_foreign_tenant_before;
drop publication if exists pub_restore_foreign;
drop database if exists pub_restore_foreign_db;
drop account if exists pub_restore_foreign_owner;

create account pub_restore_foreign_owner admin_name 'admin' identified by '111';

-- @session:id=1&user=pub_restore_foreign_owner:admin&password=111
set @saved_ft = @@session.experimental_fulltext_index;
set experimental_fulltext_index = 1;
create database pub_restore_foreign_db;
use pub_restore_foreign_db;
create table docs(id int primary key, body text);
insert into docs values (1, 'hello');
create fulltext index ft on docs(body);
create view v as select id from docs where match(body) against('hello');
create snapshot pub_restore_foreign_tenant_before for table pub_restore_foreign_db v;
alter view v as select id + 1 as id from docs;
drop index ft on docs;
-- @session

-- There is no local database when sys publishes the tenant's source.
create publication pub_restore_foreign database pub_restore_foreign_db table v account pub_restore_foreign_owner;

-- @session:id=1&user=pub_restore_foreign_owner:admin&password=111
create database pub_restore_foreign_sub from sys publication pub_restore_foreign;
select id from pub_restore_foreign_sub.v;
-- @session

set @saved_ft = @@session.experimental_fulltext_index;
set experimental_fulltext_index = 1;
create database pub_restore_foreign_db;
use pub_restore_foreign_db;
create table docs(id int primary key, body text);
insert into docs values (1, 'hello');
create fulltext index ft on docs(body);
create view v as select id from docs where match(body) against('hello');
create snapshot pub_restore_foreign_sys_before for table pub_restore_foreign_db v;
alter view v as select id + 2 as id from docs;
drop index ft on docs;
select id from v;

-- Historical planning sees the index. CREATE after DROP sees the live database without it.
-- The unpublished sys view retains the original tolerated failure.
restore table pub_restore_foreign_db.v{snapshot='pub_restore_foreign_sys_before'};
select id from pub_restore_foreign_db.v;
select table_list from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'pub_restore_foreign';

-- @session:id=1&user=pub_restore_foreign_owner:admin&password=111
select id from pub_restore_foreign_sub.v;
-- The actual source is published. Its failed replacement rolls back.
restore table pub_restore_foreign_db.v{snapshot='pub_restore_foreign_tenant_before'};
select id from pub_restore_foreign_db.v;
select id from pub_restore_foreign_sub.v;
drop database pub_restore_foreign_sub;
drop snapshot pub_restore_foreign_tenant_before;
set experimental_fulltext_index = @saved_ft;
-- @session

drop snapshot pub_restore_foreign_sys_before;
drop publication pub_restore_foreign;
drop database pub_restore_foreign_db;
drop account pub_restore_foreign_owner;
set experimental_fulltext_index = @saved_ft;
