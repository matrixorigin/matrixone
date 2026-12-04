drop account if exists table_changes_acc;
drop database if exists table_changes_db;
create database table_changes_db;
use table_changes_db;

-- Ordinary tables: the interval is (after, until].
create table ordinary_single_pk (
    id bigint primary key,
    name varchar(32),
    amount decimal(12, 2),
    enabled bool,
    created_on date,
    payload json
);
insert into ordinary_single_pk values
    (1, 'before-update', 1.25, true, '2026-01-01', '{"phase":"before"}'),
    (2, 'before-delete', 2.50, false, '2026-01-02', '{"phase":"before"}');
set @ordinary_after = (select watermark from change_watermark() w);
update ordinary_single_pk
set name = 'after-update', amount = 3.75, payload = '{"phase":"after"}'
where id = 1;
delete from ordinary_single_pk where id = 2;
insert into ordinary_single_pk values
    (3, 'after-insert', 4.00, true, '2026-01-03', '{"phase":"after"}');
set @ordinary_until = (select watermark from change_watermark() w);
select change_type, id, name, amount, enabled, created_on, cast(payload as varchar)
from table_changes('table_changes_db', 'ordinary_single_pk', @ordinary_after, @ordinary_until) c
order by change_type, id, name;

-- An empty after reads the rows visible at until, including after an
-- in-place ALTER that only changes table metadata.
create table bootstrap_after_alter (id int primary key, value varchar(20));
insert into bootstrap_after_alter values (1, 'first'), (2, 'second');
set @bootstrap_until = (select watermark from change_watermark() w);
select change_type, id, value
from table_changes('table_changes_db', 'bootstrap_after_alter', '', @bootstrap_until) c
order by id;
alter table bootstrap_after_alter comment = 'in-place metadata change';
set @alter_until = (select watermark from change_watermark() w);
select change_type, id, value
from table_changes('table_changes_db', 'bootstrap_after_alter', '', @alter_until) c
order by id;
alter table bootstrap_after_alter add column extra int default 9;
set @column_until = (select watermark from change_watermark() w);
select change_type, id, value, extra
from table_changes('table_changes_db', 'bootstrap_after_alter', '', @column_until) c
order by id;

-- Composite primary keys exercise packed tombstone decoding.
create table ordinary_composite_pk (
    tenant_key int,
    object_key varchar(20),
    value text,
    primary key (tenant_key, object_key)
);
insert into ordinary_composite_pk values (1, 'old', 'delete-me');
set @composite_after = (select watermark from change_watermark() w);
delete from ordinary_composite_pk where tenant_key = 1 and object_key = 'old';
insert into ordinary_composite_pk values (2, 'new', 'insert-me');
set @composite_until = (select watermark from change_watermark() w);
select change_type, tenant_key, object_key, value
from table_changes('table_changes_db', 'ordinary_composite_pk', @composite_after, @composite_until) c
order by change_type, tenant_key, object_key;

-- The result schema preserves the supported scalar type families.
create table ordinary_type_families (
    id int primary key,
    signed_value bigint,
    unsigned_value bigint unsigned,
    floating_value double,
    decimal_value decimal(20, 6),
    char_value char(4),
    varchar_value varchar(32),
    binary_value varbinary(16),
    bool_value bool,
    date_value date,
    datetime_value datetime(6),
    timestamp_value timestamp(6),
    json_value json,
    uuid_value uuid
);
set @types_after = (select watermark from change_watermark() w);
insert into ordinary_type_families values (
    1, -2, 3, 4.5, 6.750000, 'mo', 'matrixone', hex('binary'), true,
    '2026-07-31', '2026-07-31 10:11:12.123456',
    '2026-07-31 10:11:12.123456', '{"ok":true}',
    '7b24d886-7ad7-4e67-a92b-03ec8b9d3c2d'
);
set @types_until = (select watermark from change_watermark() w);
select change_type, id, signed_value, unsigned_value, floating_value,
       decimal_value, char_value, varchar_value, hex(binary_value), bool_value,
       date_value, datetime_value, timestamp_value, cast(json_value as varchar),
       cast(uuid_value as varchar)
from table_changes('table_changes_db', 'ordinary_type_families', @types_after, @types_until) c;

-- System ordinary catalog tables are tenant-filtered by the table function.
set @catalog_after = (select watermark from change_watermark() w);
create database table_changes_catalog_marker;
create table table_changes_catalog_marker.marker (id int primary key);
set @catalog_until = (select watermark from change_watermark() w);
select change_type, datname
from table_changes('mo_catalog', 'mo_database', @catalog_after, @catalog_until) c
where datname = 'table_changes_catalog_marker'
order by change_type;
select change_type, reldatabase, relname
from table_changes('mo_catalog', 'mo_tables', @catalog_after, @catalog_until) c
where reldatabase = 'table_changes_catalog_marker' and relname = 'marker'
order by change_type;

-- Cluster tables are also tenant-filtered, including tombstones.
use mo_catalog;
drop table if exists table_changes_cluster;
create cluster table table_changes_cluster (
    id int,
    value varchar(20),
    primary key (id, account_id)
);
drop account if exists table_changes_acc;
create account table_changes_acc admin_name = 'admin' identified by '111';
-- @session:id=2&user=table_changes_acc:admin&password=111
use mo_catalog;
set @cluster_after = (select watermark from change_watermark() w);
-- @session
set @table_changes_account_id =
    (select account_id from mo_account where account_name = 'table_changes_acc');
insert into table_changes_cluster values (1, 'tenant-row', @table_changes_account_id);
insert into table_changes_cluster values (2, 'sys-row', 0);
-- @session:id=2&user=table_changes_acc:admin&password=111
set @cluster_until = (select watermark from change_watermark() w);
select change_type, id, value
from table_changes('mo_catalog', 'table_changes_cluster', @cluster_after, @cluster_until) c
order by change_type, id;
set @cluster_delete_after = @cluster_until;
-- @session
delete from table_changes_cluster
where (id = 1 and account_id = @table_changes_account_id)
   or (id = 2 and account_id = 0);
-- @session:id=2&user=table_changes_acc:admin&password=111
set @cluster_delete_until = (select watermark from change_watermark() w);
select change_type, id, value
from table_changes(
    'mo_catalog', 'table_changes_cluster',
    @cluster_delete_after, @cluster_delete_until
) c
order by change_type, id;
-- @session

-- Unsupported table kinds fail explicitly instead of returning incomplete data.
use table_changes_db;
create publication table_changes_pub
database table_changes_db account table_changes_acc;
-- @session:id=2&user=table_changes_acc:admin&password=111
create database table_changes_subscription
from sys publication table_changes_pub;
select * from table_changes(
    'table_changes_subscription', 'ordinary_single_pk', '', '1-0'
) c;
drop database table_changes_subscription;
-- @session
drop publication table_changes_pub;

use mo_catalog;
create cluster table unsupported_cluster_key (id int primary key);
select * from table_changes(
    'mo_catalog', 'unsupported_cluster_key', '', '1-0'
) c;
drop table unsupported_cluster_key;

use table_changes_db;
create table no_primary_key (id int);
select * from table_changes('table_changes_db', 'no_primary_key', '', '1-0') c;

create temporary table temporary_table (id int primary key);
select * from table_changes('table_changes_db', 'temporary_table', '', '1-0') c;

create table partitioned_table (
    id int primary key
) partition by key(id) partitions 2;
select * from table_changes('table_changes_db', 'partitioned_table', '', '1-0') c;

create view changes_view as select id from ordinary_single_pk;
select * from table_changes('table_changes_db', 'changes_view', '', '1-0') c;

create external table external_table (id int)
infile{"filepath"='$resources/external_table_file/cpk_table_1.csv'}
fields terminated by ',';
select * from table_changes('table_changes_db', 'external_table', '', '1-0') c;

-- Invalid intervals and non-literal relation names are rejected.
select * from table_changes('table_changes_missing_db', 'ordinary_single_pk', '', '1-0') c;
select * from table_changes('table_changes_db', 'missing_table', '', '1-0') c;
select * from table_changes('', 'ordinary_single_pk', '', '1-0') c;
select * from table_changes('table_changes_db', '', '', '1-0') c;
select * from table_changes(NULL, 'ordinary_single_pk', '', '1-0') c;
select * from table_changes('table_changes_db', NULL, '', '1-0') c;
select * from table_changes('table_changes_db', 'ordinary_single_pk', '2-0', '1-0') c;
select * from table_changes('table_changes_db', 'ordinary_single_pk', 'not-a-watermark', '1-0') c;
select * from table_changes('table_changes_db', 'ordinary_single_pk', '', 'not-a-watermark') c;
select * from table_changes('table_changes_db', 'ordinary_single_pk', NULL, '1-0') c;
select * from table_changes('table_changes_db', 'ordinary_single_pk', '', NULL) c;
select * from table_changes(
    'table_changes_db', 'ordinary_single_pk', @ordinary_after,
    '9223372036854775807-4294967295'
) c;
set @database_name = 'table_changes_db';
select * from table_changes(@database_name, 'ordinary_single_pk', '', '1-0') c;

-- Metadata names are reserved regardless of the source column's type.
create table reserved_change_type (id int primary key, change_type int);
select * from table_changes('table_changes_db', 'reserved_change_type', '', '1-0') c;
create table reserved_commit_ts (id int primary key, commit_ts bool);
select * from table_changes('table_changes_db', 'reserved_commit_ts', '', '1-0') c;
create table reserved_table_id (id int primary key, table_id varchar(20));
select * from table_changes('table_changes_db', 'reserved_table_id', '', '1-0') c;
create table reserved_schema_version (id int primary key, schema_version json);
select * from table_changes('table_changes_db', 'reserved_schema_version', '', '1-0') c;
drop table reserved_change_type;
drop table reserved_commit_ts;
drop table reserved_table_id;
drop table reserved_schema_version;

-- A change window must not cross ADD, DROP, or type-changing DDL.
create table schema_add (id int primary key, payload int);
set @schema_add_after = (select watermark from change_watermark() w);
insert into schema_add values (1, 10);
alter table schema_add add column added varchar(20);
set @schema_add_until = (select watermark from change_watermark() w);
select * from table_changes(
    'table_changes_db', 'schema_add', @schema_add_after, @schema_add_until
) c;

create table schema_drop (id int primary key, payload int, dropped bool);
set @schema_drop_after = (select watermark from change_watermark() w);
insert into schema_drop values (1, 10, true);
alter table schema_drop drop column dropped;
set @schema_drop_until = (select watermark from change_watermark() w);
select * from table_changes(
    'table_changes_db', 'schema_drop', @schema_drop_after, @schema_drop_until
) c;

create table schema_type (id int primary key, payload int);
set @schema_type_after = (select watermark from change_watermark() w);
insert into schema_type values (1, 10);
alter table schema_type modify column payload varchar(20);
set @schema_type_until = (select watermark from change_watermark() w);
select * from table_changes(
    'table_changes_db', 'schema_type', @schema_type_after, @schema_type_until
) c;
drop table schema_add;
drop table schema_drop;
drop table schema_type;

-- Prepared plans must rebuild their table_changes output schema after DDL.
create table prepared_schema (id int primary key, payload int);
prepare table_changes_prepared from
    'select id, payload from table_changes(''table_changes_db'', ''prepared_schema'', ?, ?) c';
alter table prepared_schema modify column payload varchar(20);
set @prepared_after = (select watermark from change_watermark() w);
insert into prepared_schema values (1, 'post-ddl');
set @prepared_until = (select watermark from change_watermark() w);
execute table_changes_prepared using @prepared_after, @prepared_until;
deallocate prepare table_changes_prepared;
drop table prepared_schema;

-- table_changes requires the source table's SELECT privilege just like a scan.
drop user if exists table_changes_priv_user;
drop role if exists table_changes_priv_role;
create role table_changes_priv_role;
create user table_changes_priv_user identified by '123456'
default role table_changes_priv_role;
grant connect on account * to table_changes_priv_role;
-- @session:id=3&user=sys:table_changes_priv_user:table_changes_priv_role&password=123456
set @privilege_until = (select watermark from change_watermark() w);
select payload from table_changes(
    'table_changes_db', 'ordinary_single_pk', '', @privilege_until
) c where id = 3;
-- @session
grant select on table table_changes_db.ordinary_single_pk
to table_changes_priv_role;
-- @session:id=3&user=sys:table_changes_priv_user:table_changes_priv_role&password=123456
set @privilege_until = (select watermark from change_watermark() w);
select cast(payload as varchar) as payload from table_changes(
    'table_changes_db', 'ordinary_single_pk', '', @privilege_until
) c where id = 3;
-- @session
drop user table_changes_priv_user;
drop role table_changes_priv_role;

-- Read failures leave the caller's fixed window replayable.
select enable_fault_injection();
select add_fault_point('fj/table-changes/read', ':::', 'echo', 0, 'collect');
select count(*) as change_count
from table_changes(
    'table_changes_db', 'ordinary_single_pk', @ordinary_after, @ordinary_until
) c;
select remove_fault_point('fj/table-changes/read');
select count(*) as change_count
from table_changes(
    'table_changes_db', 'ordinary_single_pk', @ordinary_after, @ordinary_until
) c;
select add_fault_point('fj/table-changes/read', ':::', 'echo', 0, 'next');
select count(*) as change_count
from table_changes(
    'table_changes_db', 'ordinary_single_pk', @ordinary_after, @ordinary_until
) c;
select remove_fault_point('fj/table-changes/read');
select count(*) as change_count
from table_changes(
    'table_changes_db', 'ordinary_single_pk', @ordinary_after, @ordinary_until
) c;
select disable_fault_injection();

-- Persisted data must retain logical column order after ADD FIRST/AFTER and
-- must skip dropped physical seqnums when table_changes reads a flushed object.
create table ddl_order_first (id int primary key, payload int);
alter table ddl_order_first add column added int first;
set @ddl_first_after = (select watermark from change_watermark() w);
insert into ddl_order_first values (7, 1, 99);
select json_extract(mo_ctl('dn', 'flush', 'table_changes_db.ddl_order_first'), '$.result[*].returnStr') as flush_status;
set @ddl_first_until = (select watermark from change_watermark() w);
select change_type, added, id, payload
from table_changes('table_changes_db', 'ddl_order_first', @ddl_first_after, @ddl_first_until) c;

create table ddl_order_after (id int primary key, payload int, tail int);
alter table ddl_order_after add column added int after id;
set @ddl_after_after = (select watermark from change_watermark() w);
insert into ddl_order_after values (1, 7, 99, 100);
select json_extract(mo_ctl('dn', 'flush', 'table_changes_db.ddl_order_after'), '$.result[*].returnStr') as flush_status;
set @ddl_after_until = (select watermark from change_watermark() w);
select change_type, id, added, payload, tail
from table_changes('table_changes_db', 'ddl_order_after', @ddl_after_after, @ddl_after_until) c;

create table ddl_order_drop (id int primary key, payload int, tail int);
alter table ddl_order_drop drop column payload;
set @ddl_drop_after = (select watermark from change_watermark() w);
insert into ddl_order_drop values (2, 100);
select json_extract(mo_ctl('dn', 'flush', 'table_changes_db.ddl_order_drop'), '$.result[*].returnStr') as flush_status;
set @ddl_drop_until = (select watermark from change_watermark() w);
select change_type, id, tail
from table_changes('table_changes_db', 'ddl_order_drop', @ddl_drop_after, @ddl_drop_until) c;

-- Both writes have flushed. Only the narrower window should report a delete.
delete from ddl_order_first where id = 1;
select json_extract(mo_ctl('dn', 'flush', 'table_changes_db.ddl_order_first'), '$.result[*].returnStr') as flush_status;
set @ddl_first_deleted = (select watermark from change_watermark() w);
select count(*) as net_changes
from table_changes('table_changes_db', 'ddl_order_first', @ddl_first_after, @ddl_first_deleted) c;
select change_type, id
from table_changes('table_changes_db', 'ddl_order_first', @ddl_first_until, @ddl_first_deleted) c;
select count(*) as visible_rows
from table_changes('table_changes_db', 'ddl_order_first', '', @ddl_first_deleted) c;

drop table ddl_order_first;
drop table ddl_order_after;
drop table ddl_order_drop;

-- More than four object blocks force bounded range replay to spill. Deletes
-- of rows inserted in this window cancel those inserts across spill runs.
create table bounded_many_rows (id bigint primary key, payload varchar(32));
set @bounded_many_after = (select watermark from change_watermark() w);
insert into bounded_many_rows
select result, 'row' from generate_series(1, 32769) g;
delete from bounded_many_rows where id in (1, 32769);
insert into bounded_many_rows values (32770, 'new');
set @bounded_many_until = (select watermark from change_watermark() w);
select count(*) as row_count, min(id) as first_id, max(id) as last_id
from table_changes(
    'table_changes_db', 'bounded_many_rows',
    @bounded_many_after, @bounded_many_until
) c;
drop table bounded_many_rows;

-- A persisted wide legacy column must return its full value through bounded
-- change replay.
create table legacy_wide_row (id bigint primary key, payload text);
set @legacy_wide_after = (select watermark from change_watermark() w);
-- repeat() caps a single result below this size, so grow one session value.
set @legacy_wide_payload = repeat('x', 32768);
set @legacy_wide_payload = concat(@legacy_wide_payload, @legacy_wide_payload, @legacy_wide_payload, @legacy_wide_payload);
set @legacy_wide_payload = concat(@legacy_wide_payload, @legacy_wide_payload, @legacy_wide_payload, @legacy_wide_payload);
set @legacy_wide_payload = concat(@legacy_wide_payload, @legacy_wide_payload, @legacy_wide_payload, @legacy_wide_payload);
set @legacy_wide_payload = concat(@legacy_wide_payload, @legacy_wide_payload, @legacy_wide_payload, @legacy_wide_payload);
set @legacy_wide_payload = concat(@legacy_wide_payload, @legacy_wide_payload);
insert into legacy_wide_row values (1, @legacy_wide_payload), (2, 'tiny'), (3, 'tiny');
select json_extract(mo_ctl('dn', 'flush', 'table_changes_db.legacy_wide_row'), '$.result[*].returnStr') as flush_status;
set @legacy_wide_until = (select watermark from change_watermark() w);
select count(*) as row_count, min(id) as first_id,
       max(length(payload)) as largest_payload, sum(length(payload)) as total_bytes
from table_changes(
    'table_changes_db', 'legacy_wide_row', @legacy_wide_after, @legacy_wide_until
) c;
drop table legacy_wide_row;
set @legacy_wide_payload = null;

drop database table_changes_catalog_marker;
drop database table_changes_db;
drop account table_changes_acc;
use mo_catalog;
drop table table_changes_cluster;
