-- A subscriber with VIEW SELECT can read the published definition's output,
-- without being granted the definition's input relations.
drop account if exists pv_subscriber;
drop account if exists pv_publisher;
drop database if exists pv_wild_source;
create account pv_publisher admin_name 'root' identified by '111';
create account pv_subscriber admin_name 'root' identified by '111';

-- @session:id=1&user=pv_publisher:root&password=111
create database pv_source;
create table pv_source.t(k int, ok int, note varchar(10));
insert into pv_source.t values (1,1,'a'),(2,0,'b');
create role pv_owner;
create user pv_creator identified by '111' default role pv_owner;
grant connect on account * to pv_owner;
grant create view on database pv_source to pv_owner;
grant alter view on database pv_source to pv_owner;
grant select on table pv_source.t to pv_owner;
-- @session

-- @session:id=2&user=pv_publisher:pv_creator:pv_owner&password=111
use pv_source;
set view_security_type = 'DEFINER';
create view inner_v as select k from t where ok = 1;
-- @session

-- @session:id=1&user=pv_publisher:root&password=111
grant select on view pv_source.inner_v to pv_owner;
-- @session

-- @session:id=2&user=pv_publisher:pv_creator:pv_owner&password=111
use pv_source;
set view_security_type = 'DEFINER';
create view v as select k as n from pv_source.inner_v;
-- @session

-- @session:id=1&user=pv_publisher:root&password=111
-- Compare the source's normal view result with the subscriber's first read.
select * from pv_source.v;
create publication pv_pub database pv_source table pv_source.v account pv_subscriber;
-- @session

-- @session:id=3&user=pv_subscriber:root&password=111
create database pv_alias from pv_publisher publication pv_pub;
create role pv_reader;
create user pv_client identified by '111' default role pv_reader;
grant connect on account * to pv_reader;
grant show tables on database pv_alias to pv_reader;
grant select on view pv_alias.* to pv_reader;
create database pv_local;
create table pv_local.outer_rows(k int);
create table pv_local.scalar_rows(k int);
insert into pv_local.outer_rows values (1);
insert into pv_local.scalar_rows values (2);
grant select on table pv_local.outer_rows to pv_reader;
grant select on table pv_local.scalar_rows to pv_reader;
-- A qualified dependency also has a same-named local table on the subscriber.
create database pv_source;
create table pv_source.inner_v(k int);
insert into pv_source.inner_v values (99);
grant select on table pv_source.inner_v to pv_reader;
-- The subscriber's own schema has the same meaning alone and in SHOW.
select exists (select 1 from mo_catalog.mo_database where datname = 'pv_local') as has_local_schema;
show full tables from pv_alias where exists (select 1 from mo_catalog.mo_database where datname = 'pv_local');
-- Create_time and the publisher's allocated Role_id vary; keep checking Role_name.
-- @ignore:10,17
show table status from pv_alias where exists (select 1 from mo_catalog.mo_database where datname = 'pv_local');
-- @session

-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select * from pv_alias.v;
select k from pv_source.inner_v;
-- The subscriber can read the output but cannot inspect the private inputs.
explain select n from pv_alias.v;
explain analyze select n from pv_alias.v;
explain phyplan select n from pv_alias.v;
explain phyplan analyze select n from pv_alias.v;
prepare pv_explain from 'explain select n from pv_alias.v';
select * from pv_alias.inner_v;
select * from pv_alias.v;
-- A normal LIMIT ends this consumer; a new statement on the same session
-- must still execute the definition and return its own result.
select n from pv_alias.v limit 1;
select count(*) from pv_alias.v;
select x.n + 10 from pv_alias.v as x where x.n = 1;
select x.n, y.n from pv_alias.v as x join pv_alias.v as y on x.n = y.n;
show tables from pv_alias;
show full tables from pv_alias;
show table_number from pv_alias;
show create view pv_alias.v;
show create table pv_alias.v;
select note from pv_alias.v;
select * from pv_alias.t;
update pv_alias.t set ok = 1 where k = 2;
select x.n from pv_alias.v as x join pv_alias.t as y on x.n = y.k;
use pv_alias;
prepare pv_read from 'select n from v where n >= ?';
use mo_catalog;
set @pv_min = 1;
execute pv_read using @pv_min;
explain execute pv_read;
execute pv_read using @pv_min;
execute pv_read;
select v.n, null + (select o.k from pv_local.scalar_rows s where s.k > o.k limit 0) as scalar_value from pv_local.outer_rows o cross join pv_alias.v v;
show full tables from pv_alias where exists (select 1 from pv_local.scalar_rows);
-- @ignore:10,17
show table status from pv_alias where exists (select 1 from pv_local.scalar_rows);
-- @session

-- A prepared EXPLAIN must recheck the current publication membership,
-- even when its old plan could bind a same-named local table.
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_pub database pv_source table v,inner_v,t;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
prepare pv_explain_cached from 'explain select n from pv_alias.v';
prepare pv_explain_physical from 'explain phyplan analyze select n from pv_alias.v';
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_pub database pv_source table v;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
execute pv_explain_cached;
execute pv_explain_physical;
select n from pv_alias.v;
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_pub database pv_source table v,inner_v,t;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
-- @regex("Table Scan",true)
execute pv_explain_cached;
deallocate prepare pv_explain_cached;
deallocate prepare pv_explain_physical;
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_pub database pv_source table v;
-- @session

-- @session:id=3&user=pv_subscriber:root&password=111
drop database pv_source;
revoke select on table pv_local.scalar_rows from pv_reader;
-- @session

-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select v.n, null + (select o.k from pv_local.scalar_rows s where s.k > o.k limit 0) as scalar_value from pv_local.outer_rows o cross join pv_alias.v v;
show full tables from pv_alias where exists (select 1 from pv_local.scalar_rows);
show table status from pv_alias where exists (select 1 from pv_local.scalar_rows);
-- @session

-- @session:id=3&user=pv_subscriber:root&password=111
grant select on table pv_local.scalar_rows to pv_reader;
-- @session

-- @session:id=2&user=pv_publisher:pv_creator:pv_owner&password=111
use pv_source;
set view_security_type = 'DEFINER';
alter view inner_v as select k from t where ok = 0;
-- @session

-- ALTER recreates the inner object. The existing grant names its old ID.
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
execute pv_read using @pv_min;
-- @session

-- @session:id=1&user=pv_publisher:root&password=111
grant select on view pv_source.inner_v to pv_owner;
-- @session

-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
execute pv_read using @pv_min;
-- @session

-- @session:id=3&user=pv_subscriber:root&password=111
revoke select on view pv_alias.* from pv_reader;
-- @session

-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
explain select n from pv_alias.v;
execute pv_read using @pv_min;
select v.n, null + (select o.k from pv_local.scalar_rows s where s.k > o.k limit 0) as scalar_value from pv_local.outer_rows o cross join pv_alias.v v;
deallocate prepare pv_read;
-- @session

-- The named base table needs the subscriber's ordinary TABLE privilege,
-- even when the same query still uses a private inner view.
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_pub database pv_source table v,t;
-- @session
-- @session:id=3&user=pv_subscriber:root&password=111
grant select on view pv_alias.* to pv_reader;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select n from pv_alias.v;
-- @session
-- @session:id=3&user=pv_subscriber:root&password=111
grant select on table pv_alias.* to pv_reader;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select k from pv_alias.t order by k;
select n from pv_alias.v;
show full tables from pv_alias;
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
use pv_source;
-- Keep mo-tester from grouping statements on an apostrophe in a quoted identifier.
create view `quoted'view` as select k as n from t /* ' */;
create view unlisted_v as select k from t;
alter publication pv_pub database pv_source table v,t,`quoted'view` /* ' */;
-- Rejected ALTERs must leave those three entries unchanged.
alter publication pv_pub database pv_source table pv_local.v;
alter publication pv_pub database pv_source table v{snapshot = prior};
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
show full tables from pv_alias;
show table_number from pv_alias;
-- Only Create_time varies across runs; compare the name and all other fields.
-- @ignore:10
show table status from pv_alias where name = 'quoted\'view';
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_pub database pv_source table v;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select k from pv_alias.t;
select n from pv_alias.v;
-- @session

-- @session:id=1&user=pv_publisher:root&password=111
use pv_source;
create table __mo_tmp_customer(k int);
insert into __mo_tmp_customer values (7);
create view customer_v as select k from __mo_tmp_customer;
create table domains(e enum('z','a'), s set('z','a'));
insert into domains values ('a','a'),('z','z');
create view domain_v as select e,s from domains;
select e,s from domain_v order by e;
select e,s from domain_v order by s;
create table enum_input(id int, e enum('z','','a') collate utf8mb4_bin);
insert into enum_input values (1,'a'),(2,''),(3,'z');
create view derived_enum_v as select d.id, d.e as member from (select id,e from enum_input) as d;
select * from derived_enum_v order by id;
alter publication pv_pub database pv_source table customer_v,__mo_tmp_customer,domain_v,derived_enum_v;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select k from pv_alias.customer_v;
select e,s from pv_alias.domain_v order by e;
select e,s from pv_alias.domain_v order by s;
prepare pv_domains from 'select e,s from pv_alias.domain_v order by e';
execute pv_domains;
deallocate prepare pv_domains;
select * from pv_alias.derived_enum_v order by id;
-- @session

-- Ordinary SELECT and SELECT ALL preserve the same duplicate rows.
-- @session:id=1&user=pv_publisher:root&password=111
use pv_source;
create table bag_input(k int, ok int);
insert into bag_input values (3,1),(3,1),(4,0);
create view bag_v as select k from bag_input where ok = 1;
create view bag_all_v as select all k from bag_input where ok = 1;
-- Compare the published projection with the source's catalog column name.
create view unicode_v as select k as `İ` from bag_input where ok = 0;
select * from unicode_v;
-- Numeric scalar arithmetic uses the definition's source columns in either mode.
create view numeric_v as select 1 + (select k from bag_input where ok = 0) as n;
select n from numeric_v;
alter publication pv_pub database pv_source table bag_v,bag_all_v,unicode_v,numeric_v;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select count(*), sum(k) from pv_alias.bag_v;
explain phyplan analyze select count(*), sum(k) from pv_alias.bag_v;
select k from pv_alias.bag_v;
select k from pv_alias.bag_all_v;
select * from pv_alias.unicode_v;
select n from pv_alias.numeric_v;
prepare pv_numeric from 'select n from pv_alias.numeric_v';
execute pv_numeric;
execute pv_numeric;
deallocate prepare pv_numeric;
select k from pv_alias.bag_input;
-- @session

-- Same filter and result under two SQL spellings, with private input.
-- @session:id=1&user=pv_publisher:root&password=111
use pv_source;
create view comparison_v as select k from t where k >= 1 and k <= 2 and ok = 1;
create view range_v as select k from t where k between 1 and 2 and (ok = 1) is true;
select k from comparison_v;
select k from range_v;
create external table pv_csv(id int, name varchar(50), v int) infile{"filepath"='$resources/load_data/glob/one/solo_0.csv'} fields terminated by ',' lines terminated by '\n' ignore 1 lines;
create view csv_v as select id from pv_csv;
create publication pv_csv_pub database pv_source table csv_v,pv_csv account sys;
alter publication pv_pub database pv_source table comparison_v,range_v;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select k from pv_alias.comparison_v;
select k from pv_alias.range_v;
select k from pv_alias.t;
-- @session

-- Only the existing sys moadmin file policy authorizes this local CSV.
-- Compare the explicit table and view before removing the table from the list.
create database pv_csv_alias from pv_publisher publication pv_csv_pub;
select id from pv_csv_alias.pv_csv order by id;
select id from pv_csv_alias.csv_v order by id;
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_csv_pub database pv_source table csv_v;
alter publication pv_pub database pv_source table comparison_v,v;
drop role pv_owner;
-- @session
select id from pv_csv_alias.csv_v order by id;
drop database pv_csv_alias;
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
-- @ignore:10,17
-- @sortkey:0
show table status from pv_alias where name in ('v','comparison_v');
-- @ignore:10,17
show table status from pv_alias where Role_name is null;
-- @ignore:10
show table status from pv_alias where Role_name = 'accountadmin' and Comment = 'VIEW';
select n from pv_alias.v;
select k from pv_alias.comparison_v;
-- @session

-- ALTER and drop maintenance preserve names in an explicit list.
-- @session:id=1&user=pv_publisher:root&password=111
use pv_source;
create view `spaced view` as select k from t where ok = 1;
create view `owner's view` as select k from t where ok = 1 /* ' */;
create table removable(k int);
alter publication pv_pub database pv_source table `spaced view`,`owner's view`,removable /* ' */;
create publication pv_drop database pv_source table `spaced view`,removable account pv_subscriber;
create publication pv_neighbor database pv_source table comparison_v account pv_subscriber;
drop table removable;
-- @session
-- Check the maintained publication and the subscriber's catalog copy.
select pub_name, table_list from mo_catalog.mo_pubs where account_name = 'pv_publisher' and pub_name in ('pv_drop','pv_neighbor') order by pub_name;
select pub_name, pub_tables from mo_catalog.mo_subs where pub_account_name = 'pv_publisher' and pub_name in ('pv_drop','pv_neighbor') order by pub_name;
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
-- @sortkey:0
show tables from pv_alias;
select k from pv_alias.`spaced view`;
-- @session

-- A QUERY subscription and a protected VIEW can share a statement and a
-- prepared parameter while retaining separate grants and data bindings.
create database pv_query_source;
create table pv_query_source.mixed_rows(id int primary key);
insert into pv_query_source.mixed_rows values (1),(2);
create publication pv_export database pv_query_source query (select id from mixed_rows) account pv_publisher,pv_subscriber;
-- @session:id=1&user=pv_publisher:root&password=111
create database pv_query_alias from sys publication pv_export;
use pv_source;
set view_security_type = 'INVOKER';
create view inner_public_v as select id from pv_query_alias.pv_export;
create view outer_public_v as select id from inner_public_v;
create table unrelated_rows(id int);
alter publication pv_pub database pv_source table `spaced view`,inner_public_v,outer_public_v,unrelated_rows;
-- @session
-- @session:id=3&user=pv_subscriber:root&password=111
create database pv_query_alias from sys publication pv_export;
grant select on table pv_query_alias.* to pv_reader;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select q.id, d.k from pv_query_alias.pv_export q join pv_alias.`spaced view` d on q.id = d.k;
prepare pv_mixed from 'select q.id, d.k from pv_query_alias.pv_export q join pv_alias.`spaced view` d on q.id = d.k where q.id = ?';
set @pv_key = '1';
execute pv_mixed using @pv_key;
set @pv_key = '2';
execute pv_mixed using @pv_key;
set @pv_key = '1';
show full tables from pv_alias where exists (select 1 from pv_query_alias.pv_export);
-- @session
-- @session:id=3&user=pv_subscriber:root&password=111
show table status from pv_query_alias where exists (select 1 from pv_local.outer_rows);
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
begin;
execute pv_mixed using @pv_key;
select id from pv_alias.outer_public_v order by id;
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_pub database pv_source table `spaced view`,inner_public_v,outer_public_v;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
execute pv_mixed using @pv_key;
select id from pv_alias.outer_public_v order by id;
rollback;
-- @session
-- @session:id=3&user=pv_subscriber:root&password=111
revoke select on table pv_query_alias.* from pv_reader;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
execute pv_mixed using @pv_key;
select id from pv_alias.outer_public_v order by id;
show full tables from pv_alias where exists (select 1 from pv_query_alias.pv_export);
-- Check ordinary EXPLAIN authorization before the QUERY publication guard.
explain select id from pv_query_alias.pv_export;
deallocate prepare pv_mixed;
-- @session
-- @session:id=3&user=pv_subscriber:root&password=111
drop database pv_query_alias;
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
drop database pv_query_alias;
-- @session
drop publication pv_export;

-- The publisher admin can expand private DEFINER views without explicit VIEW grants.
create table pv_query_source.fact_rows(id int primary key, bucket int not null, dim_id int not null, amount bigint not null);
insert into pv_query_source.fact_rows values (1,1,1,11),(2,200,2,22),(3,1,3,33);
set @pv_saved_view_security_type = @@session.view_security_type;
set view_security_type = 'DEFINER';
create view pv_query_source.v_layer_1 as
select f.id, f.amount from pv_query_source.fact_rows f
join pv_query_source.mixed_rows d on f.dim_id = d.id where f.bucket < 100;
create view pv_query_source.v_layer_2 as select id, amount from pv_query_source.v_layer_1;
create view pv_query_source.v_public as select id, amount from pv_query_source.v_layer_2;
set view_security_type = @pv_saved_view_security_type;
select count(*), sum(amount) from pv_query_source.v_public;
create publication pv_export database pv_query_source table v_public account pv_subscriber;
-- @session:id=3&user=pv_subscriber:root&password=111
create database pv_query_alias from sys publication pv_export;
select count(*), sum(amount) from pv_query_alias.v_public;
select id from pv_query_alias.v_layer_2;
select id from pv_query_alias.fact_rows;
select id from pv_query_alias.mixed_rows;
drop database pv_query_alias;
-- @session
drop publication pv_export;
drop database pv_query_source;

-- Branch databases keep the existing explicit-dependency path.
-- @session:id=1&user=pv_publisher:root&password=111
create database pv_branch_origin;
create table pv_branch_origin.input_rows(k int);
insert into pv_branch_origin.input_rows values (13);
data branch create database pv_branch from pv_branch_origin;
use pv_branch;
create view branch_v as select k from input_rows;
create publication pv_branch_pub database pv_branch table branch_v,input_rows account pv_subscriber;
-- @session
-- @session:id=3&user=pv_subscriber:root&password=111
create database pv_branch_alias from pv_publisher publication pv_branch_pub;
grant select on view pv_branch_alias.* to pv_reader;
grant select on table pv_branch_alias.* to pv_reader;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select k from pv_branch_alias.branch_v;
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
alter publication pv_branch_pub database pv_branch table branch_v;
-- @session
-- @session:id=4&user=pv_subscriber:pv_client:pv_reader&password=111
select k from pv_branch_alias.branch_v;
-- @session
-- @session:id=3&user=pv_subscriber:root&password=111
drop database pv_branch_alias;
drop database pv_alias;
-- @session
-- @session:id=1&user=pv_publisher:root&password=111
drop publication pv_pub;
drop publication pv_csv_pub;
drop publication pv_drop;
drop publication pv_neighbor;
drop publication pv_branch_pub;
drop database pv_branch;
drop database pv_branch_origin;
-- Independent wildcard control: this object belongs to the other account.
create database pv_wild_source;
create table pv_wild_source.`*`(k int);
-- @session
create database pv_wild_source;
create table pv_wild_source.listed(k int);
create publication pv_wild database pv_wild_source table `*` account pv_subscriber;
select table_list from mo_catalog.mo_pubs where account_name = 'sys' and pub_name = 'pv_wild';
alter publication pv_wild database pv_wild_source table listed;
create table pv_wild_source.`*`(k int);
alter publication pv_wild database pv_wild_source table `*`;
select table_list from mo_catalog.mo_pubs where account_name = 'sys' and pub_name = 'pv_wild';
drop publication pv_wild;
drop database pv_wild_source;
drop account pv_subscriber;
drop account pv_publisher;
