drop publication if exists paid_orders;
drop publication if exists projected_orders;
drop publication if exists order_projection;
drop publication if exists query_legacy_control;
drop publication if exists query_set_projection;
drop publication if exists query_copy_keep;
drop publication if exists query_copy_replace;
drop publication if exists query_geo_projection;
drop publication if exists query_decimal_division;
drop publication if exists query_prepared_show;
drop database if exists query_sales;
drop account if exists query_reader;
drop account if exists query_reader_two;
create account query_reader admin_name 'admin' identified by '111';
create account query_reader_two admin_name 'admin' identified by '111';

create database query_sales;
create table query_sales.orders(id int primary key, customer_id int, status varchar(12), amount int, private_note varchar(30), key orders_amount(amount));
create table query_sales.customers(id int primary key, region varchar(10));
create table query_sales.paid_orders(physical_only int primary key);
insert into query_sales.orders values (1,10,'paid',12,'first'),(2,20,'due',0,'hidden'),(3,30,'paid',4,'unmatched');
insert into query_sales.customers values (10,'west'),(20,'east');
insert into query_sales.paid_orders values (900);
create table query_sales.geo_publication_source(location point srid 4326);
create publication query_geo_projection database query_sales query
    (select location from geo_publication_source) account query_reader;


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
create publication projected_orders database query_sales query
    (select id as first_id, id as second_id, amount from orders) account query_reader;
select p.second_id as id, p.amount + 1 as adjusted
    from (select id as first_id, id as second_id, amount from query_sales.orders) p
    where p.amount >= 4 and p.first_id <= 3 order by id limit 2;
select p.order_id, m.label, p.region
    from (select o.id as order_id, c.region, o.amount from query_sales.orders o left join query_sales.customers c
        on o.customer_id = c.id where o.status = 'paid') p
    left join (select 1 as id, 'a' as label union all select 1, 'b') m on p.order_id = m.id
    where p.amount >= 4 order by p.order_id, m.label;
create table query_sales.copy_keep(unused int, id int not null, enabled int not null);
insert into query_sales.copy_keep values (9,1,1),(8,2,0);
create publication query_copy_keep database query_sales query
    (select id from copy_keep where enabled = 1) account query_reader;
select id from (select id from query_sales.copy_keep where enabled = 1) p where p.id >= 1 order by id;
create table query_sales.copy_replace(id int not null, marker int not null, padding int);
insert into query_sales.copy_replace values (3,4,5);
create publication query_copy_replace database query_sales query
    (select id, marker from copy_replace) account query_reader;

create publication order_projection database query_sales query
    (select paid_orders.* from paid_orders) account query_reader;
create publication query_legacy_control database query_sales table paid_orders account query_reader;
create publication if not exists paid_orders database missing_database query
    (select bad from missing_table) account query_reader;
create publication unsupported_query database query_sales query
    (select id from orders where 0 = 1 and rand() > 0) account query_reader;
create publication unsupported_query database query_sales query
    (select (select 1) from orders) account query_reader;
create publication unsupported_query database query_sales query
    (select o.id, c.id from orders o join customers c on c.id = o.customer_id) account query_reader;
create publication unsupported_query database query_sales query
    (select count(*) as n from orders) account query_reader;
create publication unsupported_query database query_sales query
    (select case when id = 1 then 1 else 0 end as flag from orders) account query_reader;
create publication unsupported_query database query_sales query
    (select id from orders where lower(status) = 'paid') account query_reader;
create publication unsupported_query database query_sales query
    (select json_extract(private_note, '$.key') as k from orders) account query_reader;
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
create database query_sub_direct from sys publication projected_orders;
create database query_sub_star from sys publication order_projection;
create database query_sub_legacy from sys publication query_legacy_control;
create database query_sub_set from sys publication query_set_projection;
create database query_sub_copy_keep from sys publication query_copy_keep;
create database query_sub_copy_replace from sys publication query_copy_replace;
create database query_sub_geo from sys publication query_geo_projection;
select data_type, column_type, srs_id from information_schema.columns
    where table_schema = 'query_sub_geo' and table_name = 'query_geo_projection' and column_name = 'location';

select * from query_sub_copy_keep.query_copy_keep;
select p.id from query_sub_copy_keep.query_copy_keep p where p.id >= 1 order by id;
select * from query_sub_copy_replace.query_copy_replace;
select flag, named_flags, nullable_flag, nullable_flags, empty_label, hex(raw_payload) from query_sub_set.query_set_projection;
desc query_sub_set.query_set_projection;
select column_name, data_type, column_type, character_maximum_length, is_nullable from information_schema.columns
    where table_schema = 'query_sub_set' order by ordinal_position;
select * from query_sub.paid_orders order by order_id;
select p.second_id as id, p.amount + 1 as adjusted
    from query_sub_direct.projected_orders p
    where p.amount >= 4 and p.first_id <= 3 order by id limit 2;
select p.order_id, m.label, p.region
    from query_sub.paid_orders p
    left join (select 1 as id, 'a' as label union all select 1, 'b') m on p.order_id = m.id
    where p.amount >= 4 order by p.order_id, m.label;
select p.second_id from query_sub_direct.projected_orders p where p.amount = 12;
prepare projected_order_slots from 'select ? as label, p.second_id from (select second_id, ? as unused from query_sub_direct.projected_orders where second_id = ?) p';
set @slot_label = 'first', @slot_unused = '2', @slot_key = '1';
execute projected_order_slots using @slot_label, @slot_unused, @slot_key;
set @slot_label = 'second', @slot_key = '3';
execute projected_order_slots using @slot_label, @slot_unused, @slot_key;
deallocate prepare projected_order_slots;
drop database query_sub_direct;

select order_id from query_sub.paid_orders
    where json_extract(if(amount = 0, 'invalid json', '{"x": 1}'), '$.x') is not null order by order_id;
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
select table_schema, table_name from information_schema.tables
    where table_schema = 'query_local' and table_name = 'related';
select table_schema, table_name from information_schema.tables
    where 'paid_orders' = table_name and table_schema = 'query_sub';
select count(*) from information_schema.columns
    where table_schema = 'query_sub' and table_name = 'related';
prepare targeted_columns from "select column_name from information_schema.columns where table_schema=? and table_name=? order by ordinal_position";
set @metadata_db = 'query_sub', @metadata_table = 'paid_orders';
execute targeted_columns using @metadata_db, @metadata_table;
set @metadata_db = 'query_local', @metadata_table = 'related';
execute targeted_columns using @metadata_db, @metadata_table;
deallocate prepare targeted_columns;
select p.order_id from query_sub.paid_orders p join query_local.related l on p.order_id = l.id;
create view query_local.proxy as select order_id from query_sub.paid_orders;
select order_id from query_local.proxy order by order_id;
select order_id from query_local.proxy for update;
select order_id from (select order_id from query_sub.paid_orders) published_source for update;
select id from query_local.related order by id for update;
create view query_local.proxy_chain as
    select p.order_id from query_local.proxy p join query_local.related l on l.id = p.order_id;
create snapshot query_local_restore for database query_local;
drop view query_local.proxy_chain;
drop view query_local.proxy;
delete from query_local.related where id = 3;
restore database query_local{snapshot='query_local_restore'};
select order_id from query_local.proxy_chain order by order_id;
select order_id from query_local.proxy_chain{snapshot='query_local_restore'} order by order_id;
drop snapshot query_local_restore;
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
grant select on table query_sub.* to query_allowed;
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
prepare role_metadata from "select count(*) from information_schema.tables where table_schema = 'query_sub'";
execute role_query;
execute role_metadata;
-- @session

-- @session:id=1&user=query_reader:admin&password=111
revoke select on table query_sub.* from query_allowed;
begin;
execute cached_query;
-- @session

-- @session:id=3&user=query_reader:query_user&password=111
execute role_query;
execute role_metadata;
deallocate prepare role_query;
deallocate prepare role_metadata;
-- @session

alter publication paid_orders account drop query_reader;
alter table query_sales.copy_keep drop column unused, algorithm=copy;
alter table query_sales.copy_replace drop column marker, add column marker int not null after id, algorithm=copy;
alter table query_sales.paid_orders add column newly_added int;
insert into query_sales.orders values (4,10,'paid',8,'new');
-- @session:id=1&user=query_reader:admin&password=111
execute cached_query;
execute cached_tables;
execute cached_columns;
select * from query_sub.paid_orders limit 0;
commit;
select * from query_sub_star.order_projection;
select * from query_sub_copy_keep.query_copy_keep;
select * from query_sub_copy_replace.query_copy_replace;
drop database query_sub_copy_keep;
drop database query_sub_copy_replace;
-- @session
-- @session:id=2&user=query_reader_two:admin&password=111
select order_id from query_sub_two.paid_orders order by order_id;
-- @session

alter publication paid_orders account add query_reader;
-- @session:id=1&user=query_reader:admin&password=111
execute cached_query;
-- @session

drop publication query_copy_keep;
drop publication query_copy_replace;
-- @session:id=1&user=query_reader:admin&password=111
select * from query_sub_legacy.paid_orders;
drop database query_sub_legacy;
-- @session
drop publication query_legacy_control;
create snapshot query_publication_snapshot for database query_sales;
insert into query_sales.orders values (5,10,'paid',1,'after snapshot');
restore database query_sales{snapshot='query_publication_snapshot'};
-- @session:id=1&user=query_reader:admin&password=111
execute cached_query;
-- @session

-- 快照中既有持久化的列失效标记，也有形状相同但身份不同的同名表。
alter table query_sales.orders drop column status;
alter table query_sales.orders add column status varchar(12);
drop table query_sales.paid_orders;
create table query_sales.paid_orders(physical_only int primary key, newly_added int);
insert into query_sales.paid_orders values (901, NULL);
create snapshot query_publication_invalid_snapshot for database query_sales;
insert into query_sales.orders values (10,10,6,'after invalid snapshot','paid');
restore database query_sales{snapshot='query_publication_invalid_snapshot'};
select count(*) from query_sales.orders where id = 10;
select physical_only from query_sales.paid_orders;
select pub_name, scope_kind, account_list
    from mo_catalog.mo_pubs where account_id = 0
    and pub_name in ('paid_orders','order_projection') order by pub_name;
drop snapshot query_publication_invalid_snapshot;
-- @session:id=1&user=query_reader:admin&password=111
execute cached_query;
select * from query_sub_star.order_projection;
create database query_sub_direct from sys publication projected_orders;
select first_id from query_sub_direct.projected_orders order by first_id;
drop database query_sub_direct;
deallocate prepare cached_query;
-- @session
-- @session:id=2&user=query_reader_two:admin&password=111
select order_id from query_sub_two.paid_orders order by order_id;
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
drop database query_sub_geo;
drop database query_sub;
drop database query_local;
-- @session
drop publication paid_orders;
drop publication order_projection;
drop publication projected_orders;
drop publication query_set_projection;
drop publication query_geo_projection;

create table query_sales.decimal_division(a decimal(4,0), b decimal(20,14));
insert into query_sales.decimal_division values (1,184467.44073709551615);
set @publication_old_div_precision = @@div_precision_increment;
set div_precision_increment = 4;
create publication query_decimal_division database query_sales query
    (select a / b as quotient from decimal_division) account query_reader;
set div_precision_increment = @publication_old_div_precision;
select count(*) from mo_catalog.mo_pubs where account_id = 0 and pub_name = 'query_decimal_division';

-- 另一连接替换同名发布后，EXECUTE 使用当前发布类型对应的列。
prepare show_missing_pub from 'show create publication query_prepared_show';
execute show_missing_pub;

-- @session:id=4&user=sys:dump&password=111
create publication query_prepared_show database query_sales table orders account query_reader;
-- @session

prepare show_table_pub from 'show create publication query_prepared_show';
execute show_table_pub;

-- @session:id=4&user=sys:dump&password=111
drop publication query_prepared_show;
create publication query_prepared_show database query_sales query
    (select id from orders) account query_reader;
-- @session

execute show_missing_pub;
execute show_table_pub;
prepare show_query_pub from 'show create publication query_prepared_show';
execute show_query_pub;

-- @session:id=4&user=sys:dump&password=111
drop publication query_prepared_show;
create publication query_prepared_show database query_sales table customers account query_reader;
-- @session

execute show_query_pub;

-- @session:id=4&user=sys:dump&password=111
drop publication query_prepared_show;
-- @session

execute show_query_pub;
deallocate prepare show_missing_pub;
deallocate prepare show_table_pub;
deallocate prepare show_query_pub;

drop database query_sales;
drop account query_reader;
drop account query_reader_two;
