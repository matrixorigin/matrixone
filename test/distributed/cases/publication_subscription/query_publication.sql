drop snapshot if exists query_publication_revoked_snapshot;
drop snapshot if exists query_publication_alias_snapshot;
drop snapshot if exists query_publication_invalid_snapshot;
drop snapshot if exists query_publication_snapshot;
drop publication if exists paid_orders;
drop publication if exists order_projection;
drop publication if exists query_legacy_control;
drop publication if exists query_set_projection;
drop publication if exists query_stale_export;
drop publication if exists query_renamed_export;
drop publication if exists query_copy_export;
drop publication if exists query_replaced_denied;
drop publication if exists query_replaced_allowed;
drop database if exists query_sales;
drop account if exists query_reader;
drop account if exists query_reader_two;
create account query_reader admin_name 'admin' identified by '111';
create account query_reader_two admin_name 'admin' identified by '111';

create database query_sales;
create table query_sales.orders(id int primary key, customer_id int, status varchar(12), amount int, private_note varchar(30));
create table query_sales.customers(id int primary key, region varchar(10));
create table query_sales.paid_orders(physical_only int primary key);
insert into query_sales.orders values (1,10,'paid',12,'first'),(2,20,'due',0,'hidden'),(3,30,'paid',4,'unmatched');
insert into query_sales.customers values (10,'west'),(20,'east');
insert into query_sales.paid_orders values (900);

create table query_sales.mode_sensitive(id int primary key, flag enum('no','yes') not null, flags set('no','yes') not null, text_number varchar(8), empty_label enum('') not null);
insert into query_sales.mode_sensitive values (1,'yes','yes','1','');
set @publication_old_sql_mode = @@sql_mode;
set sql_mode = '';
create publication mode_predicate database query_sales query
    (select id from mode_sensitive where flag) account query_reader;
create publication mode_not database query_sales query
    (select id from mode_sensitive where not flag) account query_reader;
create publication mode_numeric database query_sales query
    (select id from mode_sensitive where id = text_number) account query_reader;
create publication mode_set_not database query_sales query
    (select id from mode_sensitive where not flags) account query_reader;
create publication mode_set_bang database query_sales query
    (select id from mode_sensitive where !flags) account query_reader;
create publication mode_set_and database query_sales query
    (select id from mode_sensitive where flags and id=1) account query_reader;
create publication mode_bit_not database query_sales query
    (select id from mode_sensitive where not b'0') account query_reader;
create publication mode_hex_on database query_sales query
    (select d.id from mode_sensitive d join mode_sensitive r on (x'01')) account query_reader;
set sql_mode = 'MATRIXONE_NATIVE';
create publication mode_predicate_native database query_sales query
    (select id from mode_sensitive where flag) account query_reader;
create publication mode_not_native database query_sales query
    (select id from mode_sensitive where not flag) account query_reader;
create publication mode_numeric_native database query_sales query
    (select id from mode_sensitive where id = text_number) account query_reader;
create publication mode_set_not_native database query_sales query
    (select id from mode_sensitive where not flags) account query_reader;
create publication mode_set_bang_native database query_sales query
    (select id from mode_sensitive where !flags) account query_reader;
create publication mode_set_and_native database query_sales query
    (select id from mode_sensitive where flags and id=1) account query_reader;
create publication mode_bit_not_native database query_sales query
    (select id from mode_sensitive where not b'0') account query_reader;
create publication mode_hex_on_native database query_sales query
    (select d.id from mode_sensitive d join mode_sensitive r on (x'01')) account query_reader;
create publication query_set_projection database query_sales query
    (select d.flag, d.flags as named_flags, r.flag as nullable_flag, r.flags as nullable_flags,
        d.empty_label, x'01' as raw_payload
        from mode_sensitive d left join mode_sensitive r on d.id = r.id + 1
        where d.flags = 'yes' and d.flags = 2) account query_reader;
set sql_mode = @publication_old_sql_mode;
select pub_name from mo_catalog.mo_pubs where account_id = 0 and database_name = 'query_sales' order by pub_name;

-- 对照在源表的隐藏行执行同一表达式，非法 JSON 必须报错。
select id from query_sales.orders
    where json_extract(if(amount = 0, 'invalid json', '{"x": 1}'), '$.x') is not null;

create publication paid_orders database query_sales query
    (select o.id as order_id, c.region, c.id as matched_customer, o.amount from orders o left join query_sales.customers c
        on o.customer_id = c.id where o.status = 'paid') account query_reader, query_reader_two;
-- 保持发布 SELECT 和外层查询一致，比较重复匹配、未匹配行及排序后截断。
select p.order_id, m.label, p.region, p.amount + 1 as adjusted
    from (select o.id as order_id, c.region, c.id as matched_customer, o.amount
        from query_sales.orders o left join query_sales.customers c on o.customer_id = c.id where o.status = 'paid') p
    left join (select 1 as id, 'a' as label union all select 1, 'b' union all select 1, 'd' union all select 3, 'c') m on p.matched_customer = m.id * 10
    where p.amount >= 4 order by p.order_id desc, m.label limit 3;

-- 两种表达式分别在隐藏行和公开行上产生非法 JSON。
select order_id from (select o.id as order_id, c.region, c.id as matched_customer, o.amount
    from query_sales.orders o left join query_sales.customers c on o.customer_id = c.id where o.status = 'paid') p
    where json_extract(if(amount = 0, 'invalid json', '{"x": 1}'), '$.x') is not null order by order_id;
select order_id from (select o.id as order_id, c.region, c.id as matched_customer, o.amount
    from query_sales.orders o left join query_sales.customers c on o.customer_id = c.id where o.status = 'paid') p
    where json_extract(if(amount = 4, 'invalid json', '{"x": 1}'), '$.x') is not null order by order_id;
create publication order_projection database query_sales query
    (select * from paid_orders) account query_reader;
create publication query_legacy_control database query_sales table paid_orders account query_reader;
create publication if not exists paid_orders database missing_database query
    (select bad from missing_table) account query_reader;
create publication unsupported_query database query_sales query
    (select id from orders where 0 = 1 and rand() > 0) account query_reader;
create publication unsupported_query database query_sales query
    (select (select 1) from orders) account query_reader;
create publication unsupported_query database query_sales query
    (select o.id, c.id from orders o join customers c on c.id = o.customer_id) account query_reader;
show create publication paid_orders;
select pub_name, scope_kind, all_table, table_list, query_definition is not null
    from mo_catalog.mo_pubs where account_id = 0
    and pub_name in ('paid_orders','order_projection','query_legacy_control') order by pub_name;

-- @session:id=1&user=query_reader:admin&password=111
show publication coverage paid_orders;
show publication coverage query_legacy_control;
create snapshot query_publication_physical_table for table query_sales paid_orders from sys publication paid_orders;
create snapshot query_publication_physical_db for database query_sales from sys publication paid_orders;
create database query_sub from sys publication paid_orders;
create database query_sub_star from sys publication order_projection;
create database query_sub_legacy from sys publication query_legacy_control;
create database query_sub_set from sys publication query_set_projection;
select flag, named_flags, nullable_flag, nullable_flags, empty_label, hex(raw_payload) from query_sub_set.query_set_projection;
select flag, named_flags, flag + 1 as flag_number, named_flags + 1 as flags_number,
       nullable_flag + 1 as nullable_flag_number, nullable_flags + 1 as nullable_flags_number
    from query_sub_set.query_set_projection where flag = 2 and named_flags = 2;
desc query_sub_set.query_set_projection;
select column_name, data_type, column_type, character_maximum_length, is_nullable from information_schema.columns
    where table_schema = 'query_sub_set' order by ordinal_position;
select * from query_sub.paid_orders order by order_id;
select p.order_id, m.label, p.region, p.amount + 1 as adjusted
    from query_sub.paid_orders p
    left join (select 1 as id, 'a' as label union all select 1, 'b' union all select 1, 'd' union all select 3, 'c') m on p.matched_customer = m.id * 10
    where p.amount >= 4 order by p.order_id desc, m.label limit 3;
select order_id from query_sub.paid_orders
    where json_extract(if(amount = 0, 'invalid json', '{"x": 1}'), '$.x') is not null order by order_id;
select order_id from query_sub.paid_orders
    where json_extract(if(amount = 4, 'invalid json', '{"x": 1}'), '$.x') is not null order by order_id;
with orders as (select 99 as id)
select group_concat(order_id order by order_id) from query_sub.paid_orders;
select * from query_sub.orders;
select physical_only from query_sub.paid_orders;
insert into query_sub.paid_orders (order_id, amount) values (77, 555);
update query_sub.paid_orders set amount = 555 where order_id = 1;
delete from query_sub.paid_orders;
select order_id, amount from query_sub.paid_orders order by order_id;
select * from query_sub_legacy.paid_orders;
select * from query_sub_star.order_projection;
show full tables from query_sub like 'paid%';
show full tables from query_sub where Table_type = 'VIEW';
show columns from query_sub.paid_orders;
show full columns from query_sub.paid_orders like 'order_%';
desc query_sub.paid_orders region;
select table_name, table_type, engine, data_length from information_schema.tables
    where table_schema = 'query_sub' order by table_name;
select column_name, ordinal_position, column_type, is_nullable, column_key from information_schema.columns
    where table_schema = 'query_sub' order by ordinal_position;
select table_schema, column_name, privileges from information_schema.columns
    where (table_schema = 'query_sub' and column_name = 'order_id')
       or (table_schema = 'query_sub_legacy' and column_name = 'physical_only')
    order by table_schema;
select count(*) from information_schema.statistics where table_schema = 'query_sub';
show create table query_sub.paid_orders;
show create view query_sub.paid_orders;
explain select * from query_sub.paid_orders;
select * from query_sub.paid_orders for update;

create database query_local;
create table query_local.related(id int primary key);
insert into query_local.related values (3), (900);
select p.order_id from query_sub.paid_orders p join query_local.related l on p.order_id = l.id;
create view query_local.proxy as select order_id from query_sub.paid_orders;
select order_id from query_local.proxy order by order_id;
select order_id from query_local.proxy for update;
select order_id from (select order_id from query_sub.paid_orders) published_source for update;
select id from query_local.related order by id for update;
create table query_local.exported as select * from query_sub.paid_orders;
select order_id from query_local.exported order by order_id;
create table query_local.physical_like like query_sub.paid_orders;
create table query_local.physical_clone clone query_sub.paid_orders;
create database query_physical_database clone query_sub;
data branch create table query_local.physical_branch from query_sub.paid_orders;

create role query_allowed;
create role query_denied;
create user query_user identified by '111' default role query_denied;
grant query_allowed to query_user;
grant select on query_sub.* to query_allowed;
prepare cached_query from 'select order_id from query_sub.paid_orders order by order_id';
prepare cached_tables from "show full tables from query_sub where Table_type = 'VIEW'";
prepare cached_columns from "show columns from query_sub.paid_orders where Field != 'ignored'";
execute cached_query;
execute cached_tables;
execute cached_columns;
-- @session

-- @session:id=2&user=query_reader_two:admin&password=111
create database query_sub_two from sys publication paid_orders;
select count(*) from query_sub_two.paid_orders;
-- @session

-- @session:id=3&user=query_reader:query_user&password=111
select * from query_sub.paid_orders limit 0;
select count(*) from information_schema.tables where table_schema = 'query_sub';
set role query_allowed;
select count(*) from query_sub.paid_orders;
select p.order_id from query_sub.paid_orders p join query_local.related l on p.order_id = l.id;
prepare role_query from 'select * from query_sub.paid_orders limit 0';
execute role_query;
-- @session

-- @session:id=1&user=query_reader:admin&password=111
revoke select on query_sub.* from query_allowed;
begin;
execute cached_query;
-- @session

-- @session:id=3&user=query_reader:query_user&password=111
execute role_query;
deallocate prepare role_query;
-- @session

alter publication paid_orders account drop query_reader;
alter table query_sales.paid_orders add column newly_added int;
insert into query_sales.orders values (4,10,'paid',8,'new');
-- @session:id=1&user=query_reader:admin&password=111
execute cached_query;
execute cached_tables;
execute cached_columns;
select * from query_sub.paid_orders limit 0;
commit;
select * from query_sub_star.order_projection;
-- @session
-- @session:id=2&user=query_reader_two:admin&password=111
select order_id from query_sub_two.paid_orders order by order_id;
-- @session

alter publication paid_orders account add query_reader;
-- @session:id=1&user=query_reader:admin&password=111
execute cached_query;
-- @session

create snapshot query_publication_snapshot for database query_sales;
insert into query_sales.orders values (5,10,'paid',1,'after snapshot');
restore database query_sales{snapshot='query_publication_snapshot'};
-- @session:id=1&user=query_reader:admin&password=111
execute cached_query;
-- @session

create table query_sales.copy_source(id int primary key, label varchar(12));
insert into query_sales.copy_source values (1,'retained');
create table query_sales.stale_source(id int primary key, label varchar(12));
insert into query_sales.stale_source values (1,'original');
create table query_sales.renamed_source(id int primary key, label varchar(12));
insert into query_sales.renamed_source values (1,'renamed');
create publication query_renamed_export database query_sales query
    (select label from renamed_source) account query_reader;
create publication query_copy_export database query_sales query
    (select label from copy_source) account query_reader;
create publication query_stale_export database query_sales query
    (select label from stale_source) account query_reader, query_reader_two;
create publication query_replaced_denied database query_sales query
    (select label from stale_source) account query_reader_two;
create publication query_replaced_allowed database query_sales query
    (select label from stale_source) account query_reader_two;

-- 备份时保留已授权的 QUERY 别名和一行待恢复的普通表数据。
-- @session:id=2&user=query_reader_two:admin&password=111
create database query_sub_stale_two from sys publication query_stale_export;
select label from query_sub_stale_two.query_stale_export;
create database query_sub_replaced_denied from sys publication query_replaced_denied;
create database query_sub_replaced_allowed from sys publication query_replaced_allowed;
select label from query_sub_replaced_denied.query_replaced_denied;
select label from query_sub_replaced_allowed.query_replaced_allowed;
create database query_restore_local;
create table query_restore_local.marker (id int primary key);
insert into query_restore_local.marker values (17);
create snapshot query_publication_revoked_snapshot for account;
update query_restore_local.marker set id = 99;
-- @session

-- @session:id=1&user=query_reader:admin&password=111
create database query_sub_copy from sys publication query_copy_export;
create database query_sub_renamed from sys publication query_renamed_export;
select * from query_sub_renamed.query_renamed_export;
create database query_sub_stale from sys publication query_stale_export;
create snapshot query_publication_alias_snapshot for account;
select * from query_sub_copy.query_copy_export;
select * from query_sub_stale.query_stale_export;
set session transaction isolation level repeatable read;
begin;
select * from query_sub_copy.query_copy_export;
select table_name, table_type from information_schema.tables where table_schema = 'query_sub_copy';
select column_name, column_type from information_schema.columns where table_schema = 'query_sub_copy';
-- @session

alter table query_sales.copy_source rename to query_sales.copy_held;
alter table query_sales.copy_held add column marker int default 7 first, algorithm=copy;
alter table query_sales.copy_held drop column label, algorithm=copy;
alter table query_sales.copy_held rename to query_sales.copy_source;
-- @session:id=1&user=query_reader:admin&password=111
select * from query_sub_copy.query_copy_export;
select table_name, table_type from information_schema.tables where table_schema = 'query_sub_copy';
select column_name, column_type from information_schema.columns where table_schema = 'query_sub_copy';
commit;
set session transaction_isolation = default;
select * from query_sub_copy.query_copy_export;
-- @session
truncate table query_sales.copy_source;
insert into query_sales.copy_source (id, label) values (1,'retained');
alter table query_sales.renamed_source rename column label to archived_label, algorithm=inplace;
alter table query_sales.renamed_source add column audit_tag int default 0, algorithm=copy;
drop table query_sales.stale_source;
create snapshot query_publication_invalid_snapshot for database query_sales;
insert into query_sales.orders values (10,10,'paid',6,'after stale snapshot');
restore database query_sales{snapshot='query_publication_invalid_snapshot'};
select count(*) from query_sales.orders where id = 10;
select pub_name, scope_kind, json_extract(query_definition, '$.Unavailable') is not null as unavailable
    from mo_catalog.mo_pubs where pub_name in ('query_copy_export','query_renamed_export','query_stale_export') order by pub_name;
drop snapshot query_publication_invalid_snapshot;
-- @session:id=1&user=query_reader:admin&password=111
select * from query_sub_copy.query_copy_export;
select * from query_sub_stale.query_stale_export;
drop database query_sub_stale;
restore database query_sub_stale{snapshot='query_publication_alias_snapshot'};
show databases like 'query_sub_stale';
select * from query_sub_stale.query_stale_export;
create database query_sub_stale_new from sys publication query_stale_export;
drop snapshot query_publication_alias_snapshot;
select * from query_sub_renamed.query_renamed_export;
execute cached_query;
deallocate prepare cached_query;
drop database query_sub_copy;
drop database query_sub_stale;
drop database query_sub_renamed;
-- @session

-- 改变发布范围与收件人。恢复必须回滚普通表，跳过已撤权的别名，并重放仍授权的别名。
alter publication query_stale_export account drop query_reader_two;
drop publication query_replaced_denied;
create publication query_replaced_denied database query_sales table paid_orders account query_reader;
drop publication query_replaced_allowed;
create publication query_replaced_allowed database query_sales table paid_orders account query_reader_two;
-- @session:id=2&user=query_reader_two:admin&password=111
select id from query_restore_local.marker;
drop database query_sub_two;
drop database query_sub_replaced_allowed;
restore account query_reader_two{snapshot='query_publication_revoked_snapshot'};
select id from query_restore_local.marker;
show databases like 'query_sub_stale_two';
show databases like 'query_sub_replaced_denied';
select physical_only from query_sub_replaced_allowed.paid_orders;
create database query_sub_stale_two from sys publication query_stale_export;
show databases like 'query_sub_stale_two';
select order_id from query_sub_two.paid_orders order by order_id;
drop snapshot query_publication_revoked_snapshot;
drop database query_sub_two;
drop database query_sub_replaced_allowed;
drop database query_restore_local;
select count(*) as remaining_reader_two_databases from mo_catalog.mo_database
    where datname in ('query_sub_two', 'query_sub_stale_two', 'query_sub_replaced_denied',
        'query_sub_replaced_allowed', 'query_restore_local');
-- @session

alter publication paid_orders account drop query_reader;
alter publication paid_orders database query_sales table orders;
drop snapshot query_publication_snapshot;
drop publication paid_orders;
create publication paid_orders database query_sales query
    (select id as updated_id from orders) account query_reader;
-- @session:id=1&user=query_reader:admin&password=111
execute cached_tables;
execute cached_columns;
deallocate prepare cached_tables;
deallocate prepare cached_columns;
drop database query_sub_star;
drop database query_sub_set;
drop database query_sub_legacy;
drop database query_sub;
drop database query_local;
select count(*) as remaining_reader_databases from mo_catalog.mo_database
    where datname in ('query_sub', 'query_sub_star', 'query_sub_set', 'query_sub_legacy',
        'query_sub_copy', 'query_sub_stale', 'query_sub_stale_new', 'query_sub_renamed',
        'query_local', 'query_physical_database');
-- @session
drop publication paid_orders;
drop publication order_projection;
drop publication query_legacy_control;
drop publication query_set_projection;
drop publication query_copy_export;
drop publication query_stale_export;
drop publication query_renamed_export;
drop publication query_replaced_denied;
drop publication query_replaced_allowed;
drop database query_sales;
drop account query_reader;
drop account query_reader_two;

-- 清理断言只查本用例的对象，可在同一实例重复执行。
select count(*) as remaining_query_accounts from mo_catalog.mo_account
    where account_name in ('query_reader', 'query_reader_two');
select count(*) as remaining_query_snapshots from mo_catalog.mo_snapshots
    where sname in ('query_publication_snapshot', 'query_publication_alias_snapshot',
        'query_publication_invalid_snapshot', 'query_publication_revoked_snapshot',
        'query_publication_physical_table', 'query_publication_physical_db');
select count(*) as remaining_query_publications from mo_catalog.mo_pubs
    where account_id = 0 and (database_name = 'query_sales'
        or pub_name in ('paid_orders', 'order_projection', 'query_legacy_control', 'query_set_projection',
            'query_copy_export', 'query_stale_export', 'query_renamed_export', 'unsupported_query',
            'query_replaced_denied', 'query_replaced_allowed'));
select count(*) as remaining_query_subscriptions from mo_catalog.mo_subs
    where sub_account_name in ('query_reader', 'query_reader_two')
        or (pub_account_name = 'sys' and pub_name in ('paid_orders', 'order_projection', 'query_legacy_control',
            'query_set_projection', 'query_copy_export', 'query_stale_export', 'query_renamed_export',
            'query_replaced_denied', 'query_replaced_allowed'));
select count(*) as remaining_query_sales_databases from mo_catalog.mo_database
    where account_id = 0 and datname = 'query_sales';
