-- Graph privileges are table privileges on the graph's relation, as for a view.
drop database if exists pgq_privs;
drop user if exists pgq_privs_user;
drop role if exists pgq_privs_role;
create database pgq_privs;
use pgq_privs;
create table employee (id bigint primary key, name varchar(32), manager_id bigint);
create property graph org_graph vertex tables (employee as people key (id) label person properties (name));
create role pgq_privs_role;
create user pgq_privs_user identified by '123456' default role pgq_privs_role;
grant connect on account * to pgq_privs_role;

grant select on property graph pgq_privs.employee to pgq_privs_role;
grant select on property graph nosuch to pgq_privs_role;
grant insert on property graph org_graph to pgq_privs_role;
grant select on property graph pgq_privs.* to pgq_privs_role;
select count(*) from mo_catalog.mo_role_privs where role_name = 'pgq_privs_role' and obj_type = 'table';

-- without a privilege the graph is invisible and its DDL is refused
-- @session:id=1&user=sys:pgq_privs_user:pgq_privs_role&password=123456
select property_graph_name from information_schema.property_graphs where property_graph_schema = 'pgq_privs';
show property graphs from pgq_privs;
show create property graph pgq_privs.org_graph;
create property graph pgq_privs.mine vertex tables (employee as v key (id) label person no properties);
drop property graph pgq_privs.org_graph;
-- @session

grant select on property graph org_graph to pgq_privs_role with grant option;
select privilege_name, obj_type, privilege_level, with_grant_option from mo_catalog.mo_role_privs where role_name = 'pgq_privs_role' and obj_type = 'table';
show grants for role pgq_privs_role;
select grantor, grantee, property_graph_schema, property_graph_name, privilege_type, is_grantable
    from information_schema.pg_property_graph_privileges where property_graph_schema = 'pgq_privs';

-- @session:id=1&user=sys:pgq_privs_user:pgq_privs_role&password=123456
select property_graph_name, status from information_schema.property_graphs where property_graph_schema = 'pgq_privs';
select element_table_alias, table_name from information_schema.pg_element_tables where property_graph_schema = 'pgq_privs';
-- the base table is not visible to this role, so the property's type is unknown to it
select property_name, data_type from information_schema.pg_property_data_types where property_graph_schema = 'pgq_privs';
select grantee, property_graph_name, privilege_type, is_grantable from information_schema.pg_property_graph_privileges where property_graph_schema = 'pgq_privs';
select * from mo_property_graph_metadata('pgq_privs', 'create property graph g vertex tables (employee as m key (id) label l no properties)') m;
-- @session

revoke select on property graph pgq_privs.org_graph from pgq_privs_role;
select count(*) from mo_catalog.mo_role_privs where role_name = 'pgq_privs_role' and obj_type = 'table';
grant select on table pgq_privs.org_graph to pgq_privs_role;
select grantee, property_graph_name, privilege_type, is_grantable from information_schema.pg_property_graph_privileges where property_graph_schema = 'pgq_privs';

-- dropping the graph drops its grants; a new graph of that name has none
drop property graph org_graph;
create property graph org_graph vertex tables (employee as people key (id) label person properties (name));
select count(*) from mo_catalog.mo_role_privs where role_name = 'pgq_privs_role' and obj_type = 'table';

-- creating and dropping need the view privileges of the database
grant create view, drop view, show tables on database pgq_privs to pgq_privs_role;
-- @session:id=1&user=sys:pgq_privs_user:pgq_privs_role&password=123456
create property graph pgq_privs.mine vertex tables (employee as v key (id) label person no properties);
show property graphs from pgq_privs;
show create property graph pgq_privs.mine;
drop property graph pgq_privs.mine;
show property graphs from pgq_privs;
-- @session

drop user pgq_privs_user;
drop role pgq_privs_role;
drop database pgq_privs;
