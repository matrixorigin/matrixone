-- @case
-- @desc: aggregate functions over correlated scalar aggregate subqueries, issues #23073 and #23076
-- @label:bvt
drop table if exists nested_agg_outer;
drop table if exists nested_agg_inner;
create table nested_agg_outer (id int, grp int, name varchar(10));
create table nested_agg_inner (outer_id int, amount decimal(38,0));
insert into nested_agg_outer values (1, 1, 'c'), (2, 1, 'a'), (3, 2, 'b');
insert into nested_agg_inner values (1, 99999999999999999999999999999999999999), (1, 99999999999999999999999999999999999999), (2, 2);

select o.grp, cast(avg((select count(*) from nested_agg_inner i where i.outer_id = o.id)) as decimal(10, 2)) as avg_matches from nested_agg_outer o group by o.grp order by o.grp;

select o.grp, group_concat(o.name order by o.name) as names, cast(avg((select count(*) from nested_agg_inner i where i.outer_id = o.id)) as decimal(10, 2)) as avg_matches from nested_agg_outer o group by o.grp order by o.grp;

with stats as (select o.grp, cast(sum((select count(*) from nested_agg_inner i where i.outer_id = o.id)) as decimal(10, 0)) as total_matches from nested_agg_outer o group by o.grp) select * from stats order by grp;

-- The same outer key is read per input row inside SUM and per group in the projection.
select o.grp,
       sum((select count(*) from nested_agg_inner i where i.outer_id = o.grp)) as total,
       (select count(*) from nested_agg_inner i where i.outer_id = o.grp) as per_group
from nested_agg_outer o group by o.grp order by o.grp;

select o.grp from nested_agg_outer o group by o.grp
having sum((select count(*) from nested_agg_inner i where i.outer_id = o.grp)) > 1;

-- A missing key keeps the implicit aggregate row through ORDER BY.
insert into nested_agg_outer values (4, 3, 'd'), (5, 3, 'e');
select o.grp, sum((select coalesce(max(i.outer_id), 7) from nested_agg_inner i where i.outer_id = o.grp)) as plain_total
from nested_agg_outer o group by o.grp order by o.grp;
select o.grp, sum((select coalesce(max(i.outer_id), 7) from nested_agg_inner i where i.outer_id = o.grp order by 1)) as sorted_total
from nested_agg_outer o group by o.grp order by o.grp;
-- The skipped key overflows, and the missing key must still contribute NULL.
select o.grp, sum((select sum(i.amount) from nested_agg_inner i where i.outer_id = o.grp order by 1 limit 1)) as limited_sum
from nested_agg_outer o where o.grp > 1 group by o.grp order by o.grp;
-- HAVING can reject the implicit row. Without HAVING, COUNT returns zero.
select o.grp, sum((select count(*) from nested_agg_inner i where i.outer_id = o.grp having count(*) > 0 limit 1)) as filtered_count
from nested_agg_outer o group by o.grp order by o.grp;
select o.grp, sum((select count(*) from nested_agg_inner i where i.outer_id = o.grp order by 1 limit 2 offset 0)) as kept_count
from nested_agg_outer o group by o.grp order by o.grp;
select o.grp, sum((select count(*) from nested_agg_inner i where i.outer_id > o.grp order by count(*) + 1 limit 1)) as paged_total
from nested_agg_outer o group by o.grp order by o.grp;

-- COUNT on an absent explicit group is a NULL scalar. The implicit group supplies zero to IN.
select o.grp, sum((select count(*) from nested_agg_inner i where i.outer_id = o.grp group by i.outer_id)) as grouped_total
from nested_agg_outer o group by o.grp order by o.grp;
select o.grp, sum(case when 0 in (select count(*) from nested_agg_inner i where i.outer_id = o.grp) then 1 else 0 end) as empty_count
from nested_agg_outer o group by o.grp order by o.grp;

-- Rank only matching rows. Repeated parameters contribute once per outer row to SUM.
select o.grp, sum(case when o.grp in
    (select row_number() over (order by v.id) from nested_agg_outer v where v.id > o.grp)
    then 1 else 0 end) as ranked_total
from nested_agg_outer o group by o.grp order by o.grp;

-- Keep previously supported correlated SUM and AVG inputs, including partitioned windows.
select sum(case when o.grp in (select sum(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp) then 1 else 0 end) as sum_matches,
       sum(case when o.grp in (select avg(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp) then 1 else 0 end) as avg_matches
from nested_agg_outer o;
select sum(case when o.grp in
    (select sum(i.outer_id) over (partition by i.outer_id) from nested_agg_inner i where i.outer_id = o.grp)
    then 1 else 0 end) as window_matches
from nested_agg_outer o;

-- The unselected group would overflow SUM. Only grp = 2 demands a comparison.
select sum(case when o.grp = 2 then
    cast(o.grp in (select sum(i.amount) from nested_agg_inner i where i.outer_id = o.grp) as signed)
    else 0 end) as guarded_matches
from nested_agg_outer o group by o.grp order by o.grp;
-- A correlated guard must exclude the overflowing key, but selecting it must still fail.
select o.grp, sum(case when exists
    (select 1 from nested_agg_outer g where g.grp = o.grp and g.id = 3)
    then cast(o.grp in (select sum(i.amount) from nested_agg_inner i where i.outer_id = o.grp) as signed)
    else 0 end) as guarded_matches
from nested_agg_outer o group by o.grp order by o.grp;
select o.grp, sum(case when exists
    (select 1 from nested_agg_outer g where g.grp = o.grp and g.id = 1)
    then cast(o.grp in (select sum(i.amount) from nested_agg_inner i where i.outer_id = o.grp) as signed)
    else 0 end) as guarded_matches
from nested_agg_outer o group by o.grp order by o.grp;
-- The implicit row for grp = 3 contains NULL. NOT IN must stay UNKNOWN.
select sum(case when o.grp not in
    (select avg(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp order by 1 limit 1)
    then 1 else 0 end) as avg_misses
from nested_agg_outer o group by o.grp order by o.grp limit 1 offset 2;

-- A WHERE filter must protect the equivalent scalar comparison, too.
select sum(case when o.grp = (select sum(i.amount) from nested_agg_inner i where i.outer_id = o.grp)
    then 1 else 0 end) as filtered_matches
from nested_agg_outer o where o.grp = 2 group by o.grp;

-- The excluded grp = 1 would overflow. Neither filter is on the correlation key.
select o.grp, sum((select sum(i.amount) from nested_agg_inner i where i.outer_id = o.grp)) as kept_sum
from nested_agg_outer o where lower(o.name) = 'b' group by o.grp;
select o.grp, sum((select sum(i.amount) from nested_agg_inner i where i.outer_id = o.grp)) as derived_sum
from (select grp from nested_agg_outer where id = 3) o group by o.grp;

-- The outer page is applied to the result of SUM, not its input.
select sum(case when o.grp in (select sum(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp)
    then 1 else 0 end) as empty_page
from nested_agg_outer o limit 0;
select sum(case when o.grp in (select sum(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp)
    then 1 else 0 end) as skipped_group
from nested_agg_outer o limit 1 offset 1;

select o.grp, sum(case when o.id in
    (select sum(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp)
    then 1 else 0 end) as page_matches
from nested_agg_outer o group by o.grp order by o.grp limit 1;

-- Ordinary arguments can depend on an earlier membership result or a session variable.
select sum(case when o.grp in (select sum(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp)
    then case when o.grp in (select avg(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp)
    then 1 else 0 end else 0 end) as nested_matches
from nested_agg_outer o;
set @nested_agg_filter = 2;
select sum(case when o.grp in (select sum(i.outer_id) from nested_agg_inner i where i.outer_id = o.grp)
    then 1 else 0 end) as variable_matches
from nested_agg_outer o where o.grp = @nested_agg_filter;
-- Only the first subquery reads a grouping key, even within a single SUM.
select o.grp, sum((select count(*) from nested_agg_inner i where i.outer_id = o.grp)
    + case when o.id in (select sum(i.outer_id) from nested_agg_inner i where i.outer_id = o.id)
    then 1 else 0 end) as mixed_inputs
from nested_agg_outer o where o.id = @nested_agg_filter group by o.grp;
set @nested_agg_filter = null;

-- #34519: neither a rejected group nor a skipped row compares equal to zero.
update nested_agg_outer set name = 'wrong'
where (select count(*) from nested_agg_inner i where i.outer_id = nested_agg_outer.grp having count(*) > 0 limit 1) = 0;
delete from nested_agg_outer
where (select count(*) from nested_agg_inner i where i.outer_id = nested_agg_outer.grp having count(*) > 0 limit 1 offset 1) = 0;
select id, name from nested_agg_outer order by id;

-- A retained zero and a retained nonempty count must still select the correct keys.
begin;
update nested_agg_outer set name = 'zero'
where (select count(*) from nested_agg_inner i where i.outer_id = nested_agg_outer.grp having count(*) = 0 limit 1) = 0;
select id from nested_agg_outer where name = 'zero' order by id;
delete from nested_agg_outer
where (select count(*) from nested_agg_inner i where i.outer_id = nested_agg_outer.grp having count(*) > 0 limit 1) = 1;
select id from nested_agg_outer order by id;
rollback;
select id, name from nested_agg_outer order by id;

drop table nested_agg_inner;
drop table nested_agg_outer;
