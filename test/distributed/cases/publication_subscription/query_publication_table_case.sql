drop account if exists query_case_author;
drop account if exists query_case_reader;
create account query_case_author admin_name 'admin' identified by '111';
create account query_case_reader admin_name 'admin' identified by '111';

-- @session:id=1&user=query_case_author:admin&password=111
set global lower_case_table_names = 0;
-- @session

-- @session:id=2&user=query_case_author:admin&password=111
select @@lower_case_table_names;
create database case_source;
create table case_source.orders(id int primary key);
create table case_source.Rates(id int primary key, rate decimal(4,0), divisor decimal(4,0));
insert into case_source.orders values (1),(2);
insert into case_source.Rates values (1,10,3);

create publication wrong_case database case_source query
    (select orders.id as order_id, Rates.rate from orders join Rates on orders.id = rates.id)
    account query_case_reader;
set div_precision_increment = 8;
set sql_mode = 'ANSI_QUOTES';
create publication exact_case database case_source query
    (select orders.id as order_id, Rates.rate, Rates.rate / Rates.divisor as ratio
     from orders join Rates on orders.id = Rates.id) account query_case_reader;
set div_precision_increment = 4;
set sql_mode = '';
show create publication exact_case;
-- @session

-- @session:id=3&user=query_case_reader:admin&password=111
select @@lower_case_table_names;
create database case_sub from query_case_author publication exact_case;
select order_id, rate, ratio from case_sub.exact_case order by order_id;
show column_number from case_sub.EXACT_CASE;
set global lower_case_table_names = 0;
-- @session

-- @session:id=4&user=query_case_reader:admin&password=111
select @@lower_case_table_names;
show column_number from case_sub.exact_case;
show column_number from case_sub.EXACT_CASE;
show columns from case_sub.EXACT_CASE;
select * from case_sub.EXACT_CASE;
drop database case_sub;
-- @session

-- @session:id=2&user=query_case_author:admin&password=111
drop publication exact_case;
drop database case_source;
-- @session

drop account query_case_reader;
drop account query_case_author;
