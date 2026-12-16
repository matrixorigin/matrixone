drop database if exists udtf_bvt;
drop database if exists udtf_bvt_other;
drop database if exists udtf_bvt_clone;
create database udtf_bvt;
use udtf_bvt;
create table orders(id int, customer_name varchar(100), total decimal(12,2), status varchar(10));
insert into orders values (1,'Alice',150.00,'active'),(2,'Bob',50,'active'),(3,'Ann',300,'closed'),(4,'Al',120,'active');

-- a parameterized view: named argument, declared column names and types
create function get_active_orders(min_total decimal(12,2)) returns table(order_id int, customer_name varchar(100), total decimal(12,2)) language sql as 'select id, customer_name, total from orders where status = ''active'' and total >= min_total';
select * from get_active_orders(100) o where o.customer_name like 'A%' order by o.order_id;
select * from get_active_orders(0) order by order_id;
select get_active_orders.order_id from get_active_orders(120) order by 1;
select count(*), sum(total) from get_active_orders(100);
select o.order_id, x.status from get_active_orders(60) o join orders x on x.id = o.order_id order by 1;

-- positional arguments, arguments cast to the declared type, output cast
create function first_orders(n int) returns table(k bigint, name varchar(3)) language sql as 'select $1 + id, customer_name from orders where id <= n';
select * from first_orders('2') t order by k;

-- an argument hides a column of the same name
create function by_status(status varchar(10)) returns table(id int, st varchar(10)) language sql as 'select id, status from orders where id > 2';
select * from by_status('any') t order by id;

-- prepared statements and REPLACE
prepare s1 from 'select * from get_active_orders(?) o order by 1';
set @m = 140;
execute s1 using @m;
create or replace function get_active_orders(min_total decimal(12,2)) returns table(order_id int, customer_name varchar(100), total decimal(12,2)) language sql as 'select id, upper(customer_name), total from orders where total >= min_total';
execute s1 using @m;
deallocate prepare s1;

-- views and nested table functions resolve in the function's database
create view big_orders as select order_id, customer_name from get_active_orders(200) g;
create function order_ids(n int) returns table(i int) language sql as 'select order_id from get_active_orders(n) g';
create database udtf_bvt_other;
use udtf_bvt_other;
select * from udtf_bvt.big_orders;
select * from udtf_bvt.order_ids(100) t order by i;
create view other_ids as select i from udtf_bvt.order_ids(250) t;
select * from other_ids;
select * from order_ids(100) t;
use udtf_bvt;
select * from udtf_bvt_other.other_ids;

-- errors
select get_active_orders(1);
select * from orders o, get_active_orders(o.total) g;
create function bad_cnt(n int) returns table(a int) language sql as 'select id, total from orders';
select * from bad_cnt(1) t;
create function rec1(n int) returns table(a int) language sql as 'select a from rec1(n) r';
select * from rec1(1) t;
create function get_active_orders(x int) returns int language sql as '$1';
create function scalar_fn(x int) returns int language sql as '$1';
create function scalar_fn(x int, y int) returns table(a int) language sql as 'select 1';
select * from scalar_fn(1) t;
create function unnest(x int) returns table(a int) language sql as 'select 1';
create function not_query(x int) returns table(a int) language sql as '1 + 1';
create function two_cols(x int) returns table(a int, A int) language sql as 'select 1, 2';
create function no_such_lang(x int) returns table(a int) language starlark as 'def main(x): return x';

-- clone and drop
create database udtf_bvt_clone clone udtf_bvt;
use udtf_bvt_clone;
select * from get_active_orders(200) g;
select * from big_orders;
use udtf_bvt;
drop function first_orders(int);
select * from first_orders(2) t;
select * from no_such_function(1) t;

drop database udtf_bvt_clone;
drop database udtf_bvt_other;
drop database udtf_bvt;
