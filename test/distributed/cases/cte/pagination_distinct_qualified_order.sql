-- Independent pages retain the bound identity of a DISTINCT output key.
drop database if exists cte_page_distinct_order;
create database cte_page_distinct_order;
use cte_page_distinct_order;
create table page_rows(a int,b int);
insert into page_rows values(1,2),(1,3),(2,1);

-- The shadowed CTE keeps the ORDER subquery in its authored outer scope.
with n as (select 1 as k), q as (((with n as (select 1 as k) select distinct page_rows.a from cte_page_distinct_order.page_rows) order by (select max(k) from n)+(select 1),a desc limit 2) limit 1) select a from q;
with n as (select 1 as k), q as (((with n as (select 1 as k) select distinct page_rows.a from cte_page_distinct_order.page_rows) order by (select max(k) from n)+(select 1),cte_page_distinct_order.page_rows.a desc limit 2) limit 1) select a from q;

-- A two-part qualification uses the same bound source identity.
with n as (select 1 as k), q as (((with n as (select 1 as k) select distinct page_rows.a from cte_page_distinct_order.page_rows) order by (select max(k) from n)+(select 1),page_rows.a desc limit 2) limit 1) select a from q;

-- An output alias does not erase the input identity inside a sort expression.
with n as (select 1 as k), q as (((with n as (select 1 as k) select distinct page_rows.a as shown from cte_page_distinct_order.page_rows) order by (select max(k) from n)+(select 1),(cte_page_distinct_order.page_rows.a+0) desc limit 2) limit 1) select shown from q;

-- Deduplication remains on a only, although the input b values differ.
with n as (select 1 as k), q as (((with n as (select 1 as k) select distinct page_rows.a from cte_page_distinct_order.page_rows) order by (select max(k) from n)+(select 1),cte_page_distinct_order.page_rows.a asc limit 2) limit 2) select a from q order by a;

-- Neither an unselected input nor the same basename in the wrong database can be substituted.
with n as (select 1 as k), q as (((with n as (select 1 as k) select distinct page_rows.a from cte_page_distinct_order.page_rows) order by (select max(k) from n)+(select 1),cte_page_distinct_order.page_rows.b asc limit 2) limit 1) select a from q;
with n as (select 1 as k), q as (((with n as (select 1 as k) select distinct page_rows.a from cte_page_distinct_order.page_rows) order by (select max(k) from n)+(select 1),cte_page_absent_scope.page_rows.a asc limit 2) limit 1) select a from q;

drop database cte_page_distinct_order;
