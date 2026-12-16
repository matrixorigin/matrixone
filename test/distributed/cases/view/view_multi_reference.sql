-- A view referenced more than once in a statement may be computed once and
-- read at each reference, as a CTE is (#30842). The results must not change.
drop database if exists view_multi_reference;
create database view_multi_reference;
use view_multi_reference;
create table sales (supp int, price decimal(15,2), discount decimal(15,2), shipdate date);
create table supp (id int primary key, name varchar(20));
insert into supp values (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four');
insert into sales values
  (1, 100.00, 0.10, '1996-01-05'), (2, 50.00, 0.00, '1996-01-10'),
  (2, 40.00, 0.00, '1996-02-01'), (3, 90.00, 0.00, '1996-02-11'),
  (4, 500.00, 0.00, '1997-01-01'), (null, 5.00, 0.00, '1996-01-01');
create view revenue (supplier_no, total_revenue) as
  select supp, sum(price * (1 - discount)) from sales
  where shipdate >= date '1996-01-01' and shipdate < date '1996-01-01' + interval '3' month
  group by supp;

-- the TPC-H Q15 shape: suppliers 1, 2 and 3 tie at 90
select id, name, total_revenue from supp, revenue
where id = supplier_no and total_revenue = (select max(total_revenue) from revenue)
order by id;

-- a self-join, IN and a scalar subquery over the same view
select a.supplier_no, a.total_revenue, b.total_revenue
from revenue a join revenue b on a.supplier_no = b.supplier_no order by 1;
select id from supp where id in (select supplier_no from revenue)
  and id not in (select supplier_no from revenue where total_revenue > 90) order by id;
select (select count(*) from revenue) c, (select sum(total_revenue) from revenue) s;

-- the group of a NULL key is a row of the view like any other
select count(*), count(supplier_no) from revenue
where total_revenue >= (select min(total_revenue) from revenue);

-- no rows in the window: every reference sees an empty view
delete from sales where shipdate < date '1997-01-01';
select id, name, total_revenue from supp, revenue
where id = supplier_no and total_revenue = (select max(total_revenue) from revenue);
select (select max(total_revenue) from revenue) m, (select count(*) from revenue) c;

-- the view reads the rows of the statement that references it
insert into sales values (3, 10.00, 0.50, '1996-03-31');
select a.supplier_no, a.total_revenue = b.total_revenue from revenue a, revenue b;

drop database view_multi_reference;
