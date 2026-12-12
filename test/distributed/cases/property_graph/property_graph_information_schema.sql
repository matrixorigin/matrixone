-- SQL/PGQ information schema views (ISO/IEC 9075-16 clause 15).
drop database if exists pgq_views;
create database pgq_views;
use pgq_views;
create table member (id int primary key, name varchar(8), age int);
create table dept (org int, id int, name varchar(8), primary key (org, id));
-- The graph declares the mixed-case physical column in lowercase.
create table assign (id int primary key, member_id int, org int, dept_id int, Since date);
select column_name, data_type from information_schema.columns where table_schema = 'pgq_views' and table_name = 'assign' and lower(column_name) = 'since';
create property graph staffing vertex tables (
        member as member key (id) label person properties (name, age) label named properties (name),
        dept as dept key (org, id) label named properties (name))
    edge tables (assign as works_in key (id)
        source key (member_id) references member (id)
        destination key (org, dept_id) references dept (org, id)
        label assigned properties (since));

select * from information_schema.property_graphs where property_graph_schema = 'pgq_views';
select * from information_schema.pg_element_tables where property_graph_schema = 'pgq_views' order by element_table_alias;
select * from information_schema.pg_element_table_key_columns where property_graph_schema = 'pgq_views' order by element_table_alias, ordinal_position;
select * from information_schema.pg_edge_table_components where property_graph_schema = 'pgq_views' order by edge_end, ordinal_position;
select * from information_schema.pg_element_table_labels where property_graph_schema = 'pgq_views' order by element_table_alias, label_name;
select * from information_schema.pg_labels where property_graph_schema = 'pgq_views' order by label_name;
select * from information_schema.pg_element_table_properties where property_graph_schema = 'pgq_views' order by element_table_alias, property_name;
select * from information_schema.pg_label_properties where property_graph_schema = 'pgq_views' order by label_name, property_name;
select property_graph_name, property_name, data_type, character_maximum_length, numeric_precision, numeric_scale, datetime_precision, dtd_identifier
    from information_schema.pg_property_data_types where property_graph_schema = 'pgq_views' order by property_name;
select * from information_schema.pg_property_graph_privileges where property_graph_schema = 'pgq_views';

-- the views follow the base tables, and an invalid graph is still described
alter table member modify column age bigint;
select property_name, data_type from information_schema.pg_property_data_types where property_graph_schema = 'pgq_views' order by property_name;
drop table assign;
select property_graph_name, status from information_schema.property_graphs where property_graph_schema = 'pgq_views';
select element_table_alias, element_table_kind, table_name from information_schema.pg_element_tables where property_graph_schema = 'pgq_views' order by element_table_alias;
select property_name, data_type from information_schema.pg_property_data_types where property_graph_schema = 'pgq_views' order by property_name;

-- the function behind the views is private to them
select * from mo_property_graph_metadata('pgq_views', 'create property graph g vertex tables (member as m key (id) label l no properties)') m;
create view leak as select * from mo_property_graph_metadata('pgq_views', 'x') m;

-- a clone of information_schema is created without the views that need that function
drop database if exists pgq_views_is_clone;
create database pgq_views_is_clone clone information_schema;
select relname from mo_catalog.mo_tables where reldatabase = 'pgq_views_is_clone' and (relname like 'pg\_%' or relname = 'property_graphs') order by relname;
select count(*) from mo_catalog.mo_tables where reldatabase = 'information_schema' and relkind = 'v' and (relname like 'pg\_%' or relname = 'property_graphs');
drop database pgq_views_is_clone;

drop property graph staffing;
select count(*) from information_schema.property_graphs where property_graph_schema = 'pgq_views';
select count(*) from information_schema.pg_element_tables where property_graph_schema = 'pgq_views';
drop database pgq_views;
