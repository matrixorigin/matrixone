drop publication if exists qpc_catalog_switch;
drop publication if exists qpc_catalog_physical;
drop publication if exists qpc_catalog_empty;
drop publication if exists qpc_catalog_join;
drop account if exists qpc_catalog_reader;
drop database if exists qpc_catalog_source;

create account qpc_catalog_reader admin_name 'admin' identified by '111';
create database qpc_catalog_source;
create table qpc_catalog_source.base(id int primary key, label varchar(20));
insert into qpc_catalog_source.base values (1,'a'),(2,null),(3,'c');
create table qpc_catalog_source.to_drop(id int primary key);
create table qpc_catalog_source.labels(id int primary key, label varchar(20));
insert into qpc_catalog_source.labels values (1, 'joined');
create publication qpc_catalog_physical database qpc_catalog_source table base account qpc_catalog_reader;
create publication qpc_catalog_empty database qpc_catalog_source table to_drop account qpc_catalog_reader;

prepare qpc_initially_missing from 'show create publication qpc_catalog_switch';
execute qpc_initially_missing;
create publication qpc_catalog_switch database qpc_catalog_source table base, labels account qpc_catalog_reader;
prepare qpc_initially_table from 'show create publication qpc_catalog_switch';
execute qpc_initially_missing;
execute qpc_initially_table;
-- @session:id=1&user=qpc_catalog_reader:admin&password=111
create database qpc_catalog_query_sub from sys publication qpc_catalog_switch;
prepare qpc_table_count from 'show table_number from qpc_catalog_query_sub';
execute qpc_table_count;
-- @session

drop publication qpc_catalog_switch;
create publication qpc_catalog_switch database qpc_catalog_source query
    (select id as exported_id, label as exported_label from base) account qpc_catalog_reader;
create publication qpc_catalog_join database qpc_catalog_source query
    (select b.id as exported_id, l.label as exported_label
        from base b inner join labels l on b.id = l.id) account qpc_catalog_reader;
select v.exported_id as shown_id, v.exported_label
    from (select id as exported_id, label as exported_label from qpc_catalog_source.base) v
    where v.exported_id >= 2 order by shown_id;
show create publication qpc_catalog_switch;
execute qpc_initially_missing;
execute qpc_initially_table;
prepare qpc_initially_query from 'show create publication qpc_catalog_switch';
deallocate prepare qpc_initially_missing;
deallocate prepare qpc_initially_table;

-- @session:id=1&user=qpc_catalog_reader:admin&password=111
execute qpc_table_count;
show table_number from qpc_catalog_query_sub;
deallocate prepare qpc_table_count;
create database qpc_catalog_table_sub from sys publication qpc_catalog_physical;
create database qpc_catalog_empty_sub from sys publication qpc_catalog_empty;
-- Hold a plan for a local database across a same-name replacement by another session.
create database qpc_catalog_join_sub;
create table qpc_catalog_join_sub.local_a(id int primary key);
create table qpc_catalog_join_sub.local_b(id int primary key);
prepare qpc_local_table_count from 'show table_number from qpc_catalog_join_sub';
execute qpc_local_table_count;
-- @session

-- @session:id=2&user=qpc_catalog_reader:admin&password=111
drop database qpc_catalog_join_sub;
create database qpc_catalog_join_sub from sys publication qpc_catalog_join;
-- @session

-- @session:id=1&user=qpc_catalog_reader:admin&password=111
execute qpc_local_table_count;
show table_number from qpc_catalog_join_sub;
deallocate prepare qpc_local_table_count;
select v.exported_id as shown_id, v.exported_label
    from qpc_catalog_query_sub.qpc_catalog_switch v where v.exported_id >= 2 order by shown_id;
prepare qpc_projected_columns from 'select exported_label as shown_label
    from qpc_catalog_query_sub.qpc_catalog_switch where exported_id = ?';
set @qpc_id = 2;
execute qpc_projected_columns using @qpc_id;
deallocate prepare qpc_projected_columns;
select exported_id from qpc_catalog_query_sub.qpc_catalog_switch for iceberg snapshot 1;
select exported_id from qpc_catalog_query_sub.qpc_catalog_switch for iceberg timestamp as of '2026-01-01 00:00:00';
select exported_id from qpc_catalog_query_sub.qpc_catalog_switch for iceberg ref audit_branch;
show full tables from qpc_catalog_query_sub;
show columns from qpc_catalog_query_sub.qpc_catalog_switch;
show column_number from qpc_catalog_query_sub.qpc_catalog_switch;
show column_number from qpc_catalog_query_sub.base;
show full tables from qpc_catalog_table_sub;
show table_number from qpc_catalog_table_sub;
show columns from qpc_catalog_table_sub.base;
show column_number from qpc_catalog_table_sub.base;
show full columns from information_schema.columns like 'PRIVILEGES';
select table_schema, column_name, privileges from information_schema.columns
    where (table_schema = 'qpc_catalog_query_sub' and column_name = 'exported_id')
       or (table_schema = 'qpc_catalog_table_sub' and column_name = 'id')
    order by table_schema;
-- Pin the data snapshot while the joined export is available.
set session transaction isolation level repeatable read;
begin;
select * from qpc_catalog_join_sub.qpc_catalog_join;
show full tables from qpc_catalog_join_sub;
show columns from qpc_catalog_join_sub.qpc_catalog_join;
select table_schema, table_name from information_schema.tables
    where table_schema in ('qpc_catalog_join_sub', 'qpc_catalog_query_sub', 'qpc_catalog_table_sub')
    order by table_schema, table_name;
select table_schema, column_name from information_schema.columns
    where table_schema in ('qpc_catalog_join_sub', 'qpc_catalog_query_sub', 'qpc_catalog_table_sub')
    order by table_schema, ordinal_position;
-- @session

-- A rename on the second source invalidates the joined export in newer snapshots.
alter table qpc_catalog_source.labels rename column label to renamed_label, algorithm=inplace;
drop table qpc_catalog_source.to_drop;
-- @session:id=1&user=qpc_catalog_reader:admin&password=111
-- The original data snapshot still contains the exported source column.
select * from qpc_catalog_join_sub.qpc_catalog_join;
show full tables from qpc_catalog_join_sub;
show table_number from qpc_catalog_join_sub;
show columns from qpc_catalog_join_sub.qpc_catalog_join;
show column_number from qpc_catalog_join_sub.qpc_catalog_join;
select table_name, table_type from information_schema.tables
    where table_schema = 'qpc_catalog_join_sub';
select column_name, column_type from information_schema.columns
    where table_schema = 'qpc_catalog_join_sub' order by ordinal_position;
commit;
set session transaction_isolation = default;

-- The next statement sees the rename. Independent exports remain discoverable.
select * from qpc_catalog_join_sub.qpc_catalog_join;
show full tables from qpc_catalog_join_sub;
show table_number from qpc_catalog_join_sub;
show columns from qpc_catalog_join_sub.qpc_catalog_join;
show column_number from qpc_catalog_join_sub.qpc_catalog_join;
select table_schema, table_name from information_schema.tables
    where table_schema in ('qpc_catalog_join_sub', 'qpc_catalog_query_sub', 'qpc_catalog_table_sub')
    order by table_schema, table_name;
select table_schema, column_name from information_schema.columns
    where table_schema in ('qpc_catalog_join_sub', 'qpc_catalog_query_sub', 'qpc_catalog_table_sub')
    order by table_schema, ordinal_position;

-- Pin the QUERY subscription before the publisher replaces it with a TABLE publication.
set session transaction isolation level repeatable read;
begin;
select exported_id, exported_label from qpc_catalog_query_sub.qpc_catalog_switch order by exported_id;
-- @session

drop publication qpc_catalog_switch;
create publication qpc_catalog_switch database qpc_catalog_source table base account qpc_catalog_reader;

-- @session:id=1&user=qpc_catalog_reader:admin&password=111
-- Only the independent TABLE subscription can list the physical table in this snapshot.
select table_schema, table_name from information_schema.tables
    where table_schema in ('qpc_catalog_query_sub', 'qpc_catalog_table_sub') and table_name = 'base'
    order by table_schema;
select table_schema, column_name from information_schema.columns
    where table_schema in ('qpc_catalog_query_sub', 'qpc_catalog_table_sub') and table_name = 'base'
    order by table_schema, ordinal_position;
select id, label from qpc_catalog_table_sub.base order by id;
select id, label from qpc_catalog_query_sub.base order by id;
rollback;
set session transaction_isolation = default;

-- A fresh statement sees the replacement publication through the same subscription.
select table_schema, table_name from information_schema.tables
    where table_schema in ('qpc_catalog_query_sub', 'qpc_catalog_table_sub') and table_name = 'base'
    order by table_schema;
select table_schema, column_name from information_schema.columns
    where table_schema in ('qpc_catalog_query_sub', 'qpc_catalog_table_sub') and table_name = 'base'
    order by table_schema, ordinal_position;
select id, label from qpc_catalog_query_sub.base order by id;

drop database qpc_catalog_join_sub;
drop database qpc_catalog_query_sub;
drop database qpc_catalog_table_sub;
show full tables from qpc_catalog_empty_sub;
show table_number from qpc_catalog_empty_sub;
drop database qpc_catalog_empty_sub;
-- @session

execute qpc_initially_query;
deallocate prepare qpc_initially_query;
drop publication qpc_catalog_switch;
drop publication qpc_catalog_physical;
drop publication qpc_catalog_empty;
drop publication qpc_catalog_join;
drop database qpc_catalog_source;
drop account qpc_catalog_reader;
