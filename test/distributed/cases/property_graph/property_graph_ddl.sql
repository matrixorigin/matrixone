-- CREATE / DROP / SHOW for SQL/PGQ property graphs. A graph is a relation
-- with relkind 'g': one catalog row, no columns and no data.
drop database if exists pgq_ddl;
drop database if exists pgq_ddl_other;
create database pgq_ddl;
create database pgq_ddl_other;
use pgq_ddl;
create table employee (id bigint primary key, name varchar(32), manager_id bigint);
insert into employee values (1, 'Robin', null), (2, 'Alice', 1);
create table dept (org int, id int, name varchar(32), primary key (org, id));
create table assign (id int primary key, member_id bigint, org int, dept_id int, `since year` int);

create property graph org_graph
    vertex tables (employee as people key (id) label person properties (name))
    edge tables (employee as reports key (id)
        source key (id) references people (id)
        destination key (manager_id) references people (id)
        label reports_to no properties);

-- one catalog row holding the quoted declaration, hidden from table listings
select relname, relkind, rel_createsql from mo_catalog.mo_tables where reldatabase = 'pgq_ddl' and relkind = 'g';
show property graphs;
show property graphs from pgq_ddl;
show property graphs from pgq_ddl_other;
show create property graph org_graph;
show create property graph pgq_ddl.org_graph;
show create table org_graph;
show tables;
select table_name from information_schema.tables where table_schema = 'pgq_ddl' order by table_name;

-- composite keys and identifiers that need quoting
create property graph `staff graph` vertex tables (
        employee as member key (id) label `select` properties (name),
        dept as dept key (org, id) label dept properties (name))
    edge tables (assign as `works in` key (id)
        source key (member_id) references member (id)
        destination key (org, dept_id) references dept (org, id)
        label assigned properties (`since year`));
show create property graph `staff graph`;
show property graphs;
drop property graph `staff graph`;

-- a graph shares the namespace of tables and views
create property graph org_graph vertex tables (employee as people key (id) label person no properties);
create table org_graph (a int);
create view org_graph as select 1;
create property graph employee vertex tables (employee as e key (id) label person no properties);
create property graph if not exists org_graph vertex tables (employee as people key (id) label person no properties);
show create property graph org_graph;

-- Reject 65-character element aliases and labels before publishing graph metadata.
create property graph g vertex tables (employee as v1234567890123456789012345678901234567890123456789012345678901234 key (id) label person no properties);
create property graph g vertex tables (employee as v key (id) label l1234567890123456789012345678901234567890123456789012345678901234 no properties);

-- the declaration is checked against the base tables
create property graph g vertex tables (nosuch as v key (id) label person no properties);
create property graph g vertex tables (employee as v key (name) label person no properties);
create property graph g vertex tables (dept as v key (id, org) label dept no properties);
create property graph g vertex tables (employee as v key (id) label person properties (nosuch));
create property graph g vertex tables (employee as v key (id) label person properties (name as full_name));
create property graph g vertex tables (employee as v key (id) label person no properties, employee as v key (id) label person no properties);
create property graph g vertex tables (employee as v key (id) label person no properties label person no properties);
create property graph g vertex tables (employee as v key (id));
create property graph g vertex tables (employee key (id) label person no properties);
create property graph g vertex tables (employee as v key (id) label person no properties)
    edge tables (employee as e key (id) source key (id) references w (id) destination key (manager_id) references v (id) label l no properties);
create property graph g vertex tables (employee as v key (id) label person no properties)
    edge tables (employee as e key (id) source key (name) references v (id) destination key (manager_id) references v (id) label l no properties);
create property graph g vertex tables (dept as v key (org, id) label dept no properties)
    edge tables (assign as e key (id) source key (org) references v (org, id) destination key (org, dept_id) references v (org, id) label l no properties);
create property graph pgq_ddl_other.g vertex tables (employee as v key (id) label person no properties);
show property graphs;

-- statements for tables and views refuse a graph
select * from org_graph;
insert into org_graph values (1);
update org_graph set a = 1;
delete from org_graph;
truncate table org_graph;
alter table org_graph add column a int;
create index i on org_graph (a);
drop table org_graph;
drop view org_graph;
drop table if exists org_graph;
drop view if exists org_graph;
drop property graph employee;
drop property graph if exists employee;
drop property graph nosuch;
drop property graph if exists nosuch;
show property graphs;
select count(*) from employee;

-- a qualified name addresses a graph of another database
create table pgq_ddl_other.employee (id bigint primary key, name varchar(32), manager_id bigint);
create property graph pgq_ddl_other.people vertex tables (employee as p key (id) label person properties (name));
show property graphs from pgq_ddl_other;
show create property graph pgq_ddl_other.people;
drop property graph pgq_ddl_other.people;
show property graphs from pgq_ddl_other;

-- creation is transactional
begin;
create property graph rolled vertex tables (employee as v key (id) label person no properties);
rollback;
show property graphs;
begin;
create property graph kept vertex tables (employee as v key (id) label person no properties);
commit;
show property graphs;
drop property graph kept;

-- like a view, a graph does not pin its base tables; its status follows them
create property graph members vertex tables (employee as v key (id) label person no properties);
alter table employee add column note varchar(8);
show property graphs;
alter table employee rename column name to full_name;
show property graphs;
alter table employee rename column full_name to name;
show property graphs;
alter table employee modify column manager_id varchar(20);
show property graphs;
drop table employee;
show property graphs;
show create property graph org_graph;
create table employee (id bigint primary key, name varchar(32), manager_id bigint);
show property graphs;

-- a prepared listing follows the catalog
prepare graphs from 'show property graphs from pgq_ddl';
execute graphs;
drop property graph members;
execute graphs;
drop table employee;
execute graphs;
deallocate prepare graphs;

-- IF NOT EXISTS leaves an existing graph alone even when its tables are gone
create property graph if not exists org_graph vertex tables (employee as people key (id) label person properties (name));
create property graph if not exists another vertex tables (employee as people key (id) label person properties (name));
show property graphs;

drop property graph org_graph;
drop property graph org_graph;
show property graphs;

-- a temporary table of the session never stands in for a graph or a base table
create table employee (id bigint primary key, name varchar(32), manager_id bigint);
create temporary table shadow (id int primary key);
create property graph if not exists shadow vertex tables (nosuch as v key (id) label l no properties);
create property graph if not exists neighbour vertex tables (nosuch as v key (id) label l no properties);
show property graphs;
create property graph if not exists shadow vertex tables (employee as v key (id) label l no properties);
show property graphs;
show create property graph shadow;
create temporary table employee (other int);
show property graphs;
create property graph beside vertex tables (employee as v key (id) label l no properties);
show property graphs;
drop property graph shadow;
drop property graph beside;
show property graphs;
drop table shadow;
drop table employee;
drop table employee;

-- dropping a database drops its graphs
create table employee (id bigint primary key, name varchar(32), manager_id bigint);
create property graph org_graph vertex tables (employee as people key (id) label person properties (name));
use pgq_ddl_other;
drop database pgq_ddl;
select count(*) from mo_catalog.mo_tables where reldatabase = 'pgq_ddl';
drop database pgq_ddl_other;
