-- Database clone and snapshot restore recreate tables with new IDs and carry
-- property graphs by replaying their declarations.
drop database if exists pgq_clone_src;
drop database if exists pgq_clone_dst;
drop role if exists pgq_clone_role;
drop snapshot if exists pgq_clone_snap;
create database pgq_clone_src;
use pgq_clone_src;
create table employee (id bigint primary key, name varchar(32), manager_id bigint);
insert into employee values (1, 'Robin', null), (2, 'Alice', 1);
create property graph org_graph
    vertex tables (employee as people key (id) label person properties (name))
    edge tables (employee as reports key (id)
        source key (id) references people (id)
        destination key (manager_id) references people (id)
        label reports_to no properties);
create view staff as select name from employee;
create role pgq_clone_role;
grant select on property graph org_graph to pgq_clone_role;

-- clone: the graph comes along, its grants do not
create database pgq_clone_dst clone pgq_clone_src;
show property graphs from pgq_clone_dst;
show create property graph pgq_clone_dst.org_graph;
show tables from pgq_clone_dst;
select count(*) from pgq_clone_dst.employee;
select property_graph_schema, property_graph_name from information_schema.pg_property_graph_privileges
    where property_graph_schema like 'pgq_clone%' order by property_graph_schema;
drop property graph pgq_clone_dst.org_graph;
show property graphs from pgq_clone_src;
drop database pgq_clone_dst;

-- snapshot restore of a database: the graph is replaced and keeps its grants
create snapshot pgq_clone_snap for database pgq_clone_src;
delete from employee;
restore database pgq_clone_src{snapshot="pgq_clone_snap"};
show property graphs from pgq_clone_src;
select count(*) from pgq_clone_src.employee;
select count(*) from pgq_clone_src.staff;
select property_graph_schema, property_graph_name, privilege_type from information_schema.pg_property_graph_privileges
    where property_graph_schema like 'pgq_clone%';

-- a dropped graph comes back; the grants dropped with it stay dropped
drop property graph pgq_clone_src.org_graph;
show property graphs from pgq_clone_src;
restore database pgq_clone_src{snapshot="pgq_clone_snap"};
show property graphs from pgq_clone_src;
show create property graph pgq_clone_src.org_graph;
select count(*) from information_schema.pg_property_graph_privileges where property_graph_schema like 'pgq_clone%';

-- a graph that is INVALID in the source is cloned and restored as it is
create table gone (id int primary key);
create property graph orphan vertex tables (gone as v key (id) label l no properties);
drop table gone;
show property graphs from pgq_clone_src;
create database pgq_clone_dst clone pgq_clone_src;
show property graphs from pgq_clone_dst;
show create property graph pgq_clone_dst.orphan;
create table pgq_clone_dst.gone (id int primary key);
show property graphs from pgq_clone_dst;
drop database pgq_clone_dst;
drop snapshot if exists pgq_clone_invalid;
create snapshot pgq_clone_invalid for database pgq_clone_src;
drop property graph pgq_clone_src.orphan;
restore database pgq_clone_src{snapshot="pgq_clone_invalid"};
show property graphs from pgq_clone_src;
drop snapshot pgq_clone_invalid;

drop snapshot pgq_clone_snap;
drop role pgq_clone_role;
drop database pgq_clone_src;
