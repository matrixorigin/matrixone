drop publication if exists qpc_catalog_switch;
drop publication if exists qpc_catalog_physical;
drop publication if exists qpc_catalog_empty;
drop account if exists qpc_catalog_reader;
drop database if exists qpc_catalog_source;

create account qpc_catalog_reader admin_name 'admin' identified by '111';
create database qpc_catalog_source;
create table qpc_catalog_source.base(id int primary key, label varchar(20));
insert into qpc_catalog_source.base values (1,'a'),(2,null),(3,'c');
create table qpc_catalog_source.to_drop(id int primary key);
create publication qpc_catalog_physical database qpc_catalog_source table base account qpc_catalog_reader;
create publication qpc_catalog_empty database qpc_catalog_source table to_drop account qpc_catalog_reader;

prepare qpc_initially_missing from 'show create publication qpc_catalog_switch';
execute qpc_initially_missing;
create publication qpc_catalog_switch database qpc_catalog_source table base account qpc_catalog_reader;
prepare qpc_initially_table from 'show create publication qpc_catalog_switch';
execute qpc_initially_missing;
execute qpc_initially_table;
drop publication qpc_catalog_switch;
create publication qpc_catalog_switch database qpc_catalog_source query
    (select id as exported_id, label as exported_label from base) account qpc_catalog_reader;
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
create database qpc_catalog_query_sub from sys publication qpc_catalog_switch;
create database qpc_catalog_table_sub from sys publication qpc_catalog_physical;
create database qpc_catalog_empty_sub from sys publication qpc_catalog_empty;
select v.exported_id as shown_id, v.exported_label
    from qpc_catalog_query_sub.qpc_catalog_switch v where v.exported_id >= 2 order by shown_id;
prepare qpc_projected_columns from 'select exported_label as shown_label
    from qpc_catalog_query_sub.qpc_catalog_switch where exported_id = ?';
set @qpc_id = 2;
execute qpc_projected_columns using @qpc_id;
deallocate prepare qpc_projected_columns;
show full tables from qpc_catalog_query_sub;
show table_number from qpc_catalog_query_sub;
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
drop database qpc_catalog_query_sub;
drop database qpc_catalog_table_sub;
-- @session

drop table qpc_catalog_source.to_drop;
-- @session:id=1&user=qpc_catalog_reader:admin&password=111
show full tables from qpc_catalog_empty_sub;
show table_number from qpc_catalog_empty_sub;
drop database qpc_catalog_empty_sub;
-- @session

drop publication qpc_catalog_switch;
create publication qpc_catalog_switch database qpc_catalog_source table base account qpc_catalog_reader;
execute qpc_initially_query;
deallocate prepare qpc_initially_query;
drop publication qpc_catalog_switch;
drop publication qpc_catalog_physical;
drop publication qpc_catalog_empty;
drop database qpc_catalog_source;
drop account qpc_catalog_reader;
