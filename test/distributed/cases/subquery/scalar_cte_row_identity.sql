-- @suite
-- @setup
drop database if exists test_scalar_cte_row_identity;
create database test_scalar_cte_row_identity;
use test_scalar_cte_row_identity;
create table bag_rows (k int, v int);
insert into bag_rows values (null, 7), (0, null), (2, 10), (2, 10);

-- @case
-- @desc:相关标量聚合保留 CTE 的重复行
-- @label:bvt
with q as (select * from bag_rows)
select b.*,
       cast(exists(select 1 from q x where x.k = b.k) as signed) as present,
       (select max(v) from q x where x.k <= b.k) as m,
       (select count(*) from q x where x.k <= b.k) as c,
       (select count(v) from q x where x.k <= b.k) as cv
from q b order by b.k, b.v;

-- Empty inner input must distinguish COUNT's zero from MAX's NULL.
with q as (select * from bag_rows where k < 0)
select b.k,
       (select max(v) from q x where x.k <= b.k) as m,
       (select count(*) from q x where x.k <= b.k) as c
from bag_rows b order by b.k, b.v;

-- UNION ALL 重复的外层行不能按物理行标识或可见列合并。
with q as (select k, v from bag_rows union all select k, v from bag_rows)
select b.k, b.v,
       (select max(v) from bag_rows x where x.k <= b.k) as m,
       (select count(*) from bag_rows x where x.k <= b.k) as c,
       (select count(v) from bag_rows x where x.k <= b.k) as cv
from q b order by b.k, b.v;

-- DISTINCT 外层仅保留其语义行数，而内层重复和 NULL 影响各类 COUNT。
with q as (select distinct k from bag_rows)
select b.k,
       (select count(*) from bag_rows x where x.k <= b.k) as c,
       (select count(v) from bag_rows x where x.k <= b.k) as cv,
       (select count(distinct v) from bag_rows x where x.k <= b.k) as cd
from q b order by b.k;

-- @case
-- @desc:a filter compares a CTE column with the correlated aggregate
-- @label:bvt
with q as (select * from bag_rows)
select b.k, b.v from q b
where b.v > (select avg(x.k) from bag_rows x where x.k <= b.k) order by b.k, b.v;
with a as (select * from bag_rows), q(val, id) as (select v, k from a)
select b.id from q b
where b.val > (select avg(x.k) from bag_rows x where x.k <= b.id)
  and b.id < (select count(*) from bag_rows x where x.k <= b.id) order by b.id;

-- @case
-- @desc:a derived table keeps its duplicate rows, like the table it reads (#35484)
-- @label:bvt
select b.k, b.v,
       (select max(v) from bag_rows x where x.k <= b.k) as m,
       (select count(*) from bag_rows x where x.k <= b.k) as c
from (select v, k from bag_rows) b order by b.k, b.v;
select b.k, b.v,
       (select max(v) from bag_rows x where x.k <= b.k) as m,
       (select count(*) from bag_rows x where x.k <= b.k) as c
from (select * from (select * from bag_rows where v > 0) d) b order by b.k, b.v;
select b.k, b.v,
       (select max(v) from bag_rows x where x.k <= b.k) as m,
       (select count(*) from bag_rows x where x.k <= b.k) as c
from (select k, v from bag_rows union all select k, v from bag_rows where k = 2) b order by b.k, b.v;
select b.k, b.v,
       (select max(v) from bag_rows x where x.k <= b.k) as m,
       (select count(*) from bag_rows x where x.k <= b.k) as c
from (select k, max(v) as v from bag_rows group by k) b order by b.k, b.v;
select b.k, b.v,
       (select max(v) from bag_rows x where x.k <= b.k) as m,
       (select count(*) from bag_rows x where x.k <= b.k) as c
from (select k, v from bag_rows order by k desc, v limit 2) b order by b.k, b.v;
select b.k, b.v from (select k, v from bag_rows) b
where (select max(v) from bag_rows x where x.k <= b.k) = 10 and b.v > (select avg(x.k) from bag_rows x where x.k <= b.k)
order by b.k, b.v;
select b.k, (select max(x.v) from (select v, k from bag_rows where k > 0) x where x.k <= b.k) as m from bag_rows b order by b.k;

-- @teardown
drop database test_scalar_cte_row_identity;
