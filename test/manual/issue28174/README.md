# Property graphs across a shutdown upgrade and cold restore

Use a disposable MatrixOne 4.2 deployment and two independent target data directories. The commands below were exercised with the v4.2.9 release. All sessions use the system account unless a reader is specified.

## Seed the old release

Run this SQL on the old binary. The composite key distinguishes people with the same ID in different sites. Two edges connect Alice to Robin.

```sql
create database pgq_release;
use pgq_release;
create table people(site int, id int, name varchar(30), primary key(site,id));
create table reports(id int primary key, emp_site int, emp_id int, mgr_site int, mgr_id int);
insert into people values (1,1,'Alice'),(2,1,'Robin'),(1,2,'Lee');
insert into reports values (10,1,1,2,1),(11,1,1,2,1),(12,2,1,1,2);
create role pgq_reader;
grant select on table pgq_release.people to pgq_reader;
grant select on table pgq_release.reports to pgq_reader;
create user pgq_reader_user identified by 'pgq_fixture' default role pgq_reader;
```

Follow the [4.2 preflight and shutdown procedure](../../../docs/guides/upgrade-4.2-to-main.md). For this empty fixture the CDC and snapshot inventories are empty. Preserve the complete stopped deployment before starting the target binary with the same service identities and file-service configuration.

## Create the graph after upgrade

Check that `SELECT count(*) FROM pgq_release.people` returns 3. Run the following in one new SQL client. Disconnect immediately after the UPDATE with the transaction still open.

```sql
use pgq_release;
create property graph reporting vertex tables(people as p key(site,id) label person properties(name))
 edge tables(reports as r key(id) source key(emp_site,emp_id) references p(site,id)
 destination key(mgr_site,mgr_id) references p(site,id) label reports_to no properties);
grant select on property graph reporting to pgq_reader;
begin;
create property graph unfinished vertex tables(people as p key(site,id) label person properties(name));
update people set name='Uncommitted' where site=1 and id=2;
```

## Compare the running target and the restored deployment

Run these readbacks in a new client. Save the batch output. Stop all services, take a physical copy of **all** data roots, including the logservice, and preserve the configuration. Restore into separate empty directories, point the services at the restored roots, and restart. Run the same readbacks and compare the complete outputs.

```sql
use pgq_release;
show create property graph reporting;
show grants for role pgq_reader;
select property_graph_name,grantee,privilege_type from information_schema.pg_property_graph_privileges where property_graph_name='reporting';
select count(*) from mo_catalog.mo_property_graphs where graph_name='unfinished';
select count(*) from mo_catalog.mo_property_graph_dependencies d join mo_catalog.mo_tables t on t.rel_id=d.relation_id where t.reldatabase='pgq_release';
select * from graph_table(reporting match (a is person where a.name='Alice')-[is reports_to]->(b)-[is reports_to]->(c) columns(c.name as manager_name)) order by manager_name;
```

The declaration references the ordered `(site,id)` key at both endpoints. The reader retains two base grants and one graph grant. The privilege view returns one row, the unfinished graph count is zero, the dependency count is two, and the walk returns Lee twice.

On the restored deployment, `DROP TABLE pgq_release.reports` must fail with a dependency on `reporting`. Log in as `pgq_reader_user` and run the following query in `pgq_release`. It returns 3. Revoke graph SELECT from `pgq_reader` as administrator and repeat as the reader to verify access is denied. Regrant and repeat to verify access returns.

```sql
SELECT count(*) FROM GRAPH_TABLE (
    reporting MATCH (a)-[IS reports_to]->(b) COLUMNS (a.name AS worker)
);
```
