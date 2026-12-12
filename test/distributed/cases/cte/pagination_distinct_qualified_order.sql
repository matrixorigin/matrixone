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

-- An enclosing page keeps its scalar outside the WITH carrier's local scope.
(with page_rows as (select -1 as b) select distinct page_rows.a from cte_page_distinct_order.page_rows limit 2) order by cte_page_distinct_order.page_rows.a*(select max(b) from page_rows) desc limit 1;

-- A projected column can be referenced solely by the ORDER scalar.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct page_rows.a from cte_page_distinct_order.page_rows) order by (select cte_page_distinct_order.page_rows.a*k from n) desc,a asc limit 2) limit 1) select a from q;

-- The scalar's own relation still wins when it shadows the projected key.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct page_rows.a from cte_page_distinct_order.page_rows) order by (select page_rows.a*k from n)-(select page_rows.a from (select 7 as a) page_rows) desc,a asc limit 2) limit 1) select a from q;

-- A qualified source key is the control for an output label that shadows it.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct page_rows.a as shown,page_rows.b as a from cte_page_distinct_order.page_rows) order by (select cte_page_distinct_order.page_rows.a*k from n) desc,shown asc limit 2) limit 1) select shown from q;

-- The bare correlation still resolves the source column rather than the projected label.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct page_rows.a as shown,page_rows.b as a from cte_page_distinct_order.page_rows) order by (select a*k from n) desc,shown asc limit 2) limit 1) select shown from q;

-- An ORDER scalar's local column retains precedence over a projected source key.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct page_rows.a as shown,page_rows.b as a from cte_page_distinct_order.page_rows) order by (select a*k from n)-(select a from (select 7 as a) local_n) desc,shown asc limit 2) limit 1) select shown from q;

-- The qualified leaf is a control when every USING key matches.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct a as shown,x.a as source_a,x.b as a from cte_page_distinct_order.page_rows x full outer join (select distinct a from cte_page_distinct_order.page_rows) y using (a)) order by (select x.a*k from n) desc,shown asc limit 2) limit 1) select shown from q;

-- A merged USING key keeps its identity when an output alias shadows it.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct a as shown,x.a as source_a,x.b as a from cte_page_distinct_order.page_rows x full outer join (select distinct a from cte_page_distinct_order.page_rows) y using (a)) order by (select a*k from n) desc,shown asc limit 2) limit 1) select shown from q;

-- The ORDER scalar still binds an input from its own local relation.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct a as shown,x.a as source_a,x.b as a from cte_page_distinct_order.page_rows x full outer join (select distinct a from cte_page_distinct_order.page_rows) y using (a)) order by (select a*k from n)*(select case when a=7 then 1 else -1 end from (select 7 as a) local_n) desc,shown asc limit 2) limit 1) select shown from q;

-- A right-only row needs the merged value because the left arm is NULL.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct a as shown,x.a as source_a,x.b as a from cte_page_distinct_order.page_rows x full outer join (select distinct b as a from cte_page_distinct_order.page_rows) y using (a)) order by (select a*k from n) desc,shown asc limit 2) limit 1) select shown from q;

-- The unprojected merged key cannot reuse either a leaf or the colliding label.
with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct x.a as shown,x.b as a from cte_page_distinct_order.page_rows x full outer join (select distinct a from cte_page_distinct_order.page_rows) y using (a)) order by (select a*k from n) desc,shown asc limit 2) limit 1) select shown from q;

-- The recursive member bounds the stream before the enclosing page.
with recursive q(n) as (with x as (select 1 as a) ((select a from x union all (select n + 1 from q where n < 6 limit 4 offset 1)) limit 2 offset 1)) select count(*) as rows_seen,sum(n) as n_sum from q;
with recursive q(n) as (with x as (select 1 as a) (select a from x union all (select n + 1 from q where n < 6 limit 4 offset 1))) select count(*) as rows_seen,sum(n) as n_sum from (select n from q order by n limit 2 offset 1) p;

drop database cte_page_distinct_order;
