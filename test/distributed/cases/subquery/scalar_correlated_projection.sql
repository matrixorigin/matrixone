-- @suite
-- @setup
drop database if exists test_subq_corr_project;
create database test_subq_corr_project;
use test_subq_corr_project;
create table t1 (a int, b int, c int);
create table t2 (d int);
insert into t1 values (1, 2, 3), (11, 22, 33);
create table parent_agg (id int primary key, corr_key int);
create table child_agg (corr_key int, v int);
insert into parent_agg values (1, 10), (2, 20), (3, 30), (4, 30);
insert into child_agg values (10, 5), (10, 7), (20, null);
create table `Author` (`id` int primary key, `name` varchar(32));
create table `Post` (`id` int primary key, `title` varchar(32), `authorId` int);
insert into `Author` values (1, 'Zero'), (2, 'One'), (3, 'Many');
insert into `Post` values (20, 'Only', 2), (30, 'First', 3), (31, null, 3);

-- @case
-- @desc:direct outer column projected by a correlated scalar subquery
-- @label:bvt
select t1.*, (select t1.a from t2 where t2.d > t1.a) as x from t1 order by t1.a;
select t1.*, (select distinct t1.a from t2) as x from t1 order by t1.a;
select t1.*, (select t1.a from t2 limit 1) as x from t1 order by t1.a;
insert into t2 values (99);
select t1.*, (select t1.a from t2 where t2.d > t1.a) as x from t1 order by t1.a;
select t1.*, (select distinct t1.a from t2) as x from t1 order by t1.a;
select t1.*, (select t1.a from t2 limit 1) as x from t1 order by t1.a;
insert into t2 values (100);
select t1.*, (select t1.a from t2 where t2.d > t1.a) from t1;
select t1.*, (select t1.a from t2 where t2.d > t1.a) as x from t1;
select t1.*, (select distinct t1.a from t2 where t2.d > t1.a) as x from t1 order by t1.a;

delete from t2;
insert into t2 values (5), (100);
select t1.*, (select t1.a from t2 where t2.d > t1.a order by t2.d limit 1) as x from t1 order by t1.a;
select (select t1.a from t2 where t2.d > t1.a limit 2) as x from t1 where t1.a = 11;
select (select t1.a from t2 where t2.d > t1.a limit 2) as x from t1 where t1.a = 1;

-- @case
-- @desc:wrapped outer references are evaluated after correlated scalar matching
-- @label:bvt
delete from t2;
insert into t2 values (50);
insert into t1 values (11, 23, 34);
select a, b, (select a + 1 from t2 where d > a limit 1) as arithmetic_wrap from t1 order by a, b;
select a, b, (select cast(a as signed) from t2 where d > a limit 1) as cast_wrap from t1 order by a, b;
select a, b, (select coalesce(a, 0) from t2 where d > a limit 1) as coalesce_wrap from t1 order by a, b;
select a, b, (select if(a > 0, a, 0) from t2 where d > a limit 1) as if_wrap from t1 order by a, b;
select a, b, (select case when a > 0 then a else 0 end from t2 where d > a limit 1) as case_wrap from t1 order by a, b;
select a, b, (select case when d > 0 then a else 0 end from t2 where d > a limit 1) as mixed_case_wrap from t1 order by a, b;
delete from t2;
select a, b, (select case when d > 0 then a else 0 end from t2 where d > a limit 1) as empty_mixed from t1 order by a, b;
insert into t2 values (50), (60), (70);
select a, b, (select case when d > 0 then a else 0 end from t2 where d > a limit 1) as multi_mixed from t1 order by a, b;
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
select a, (select case when x.d > 0 then a else 0 end from (select max(d) as d from t2) x where x.d > a limit 1) as derived_agg_mixed from t1;
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
select a, (select case when x.d > 0 then a else 0 end from (select d from t2 group by d) x where x.d > a limit 1) as grouped_agg_mixed from t1;
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
delete from t1 where (select case when d > 0 then a else 0 end from t2 where d > a limit 1) >= 0;
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
update t1 set b = (select case when d > 0 then a else 0 end from t2 where d > a limit 1);
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
select a, (select case when d > 0 then a else 0 end from t2 where d = a order by d limit 1) as ordered_eq_mixed from t1;
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
select a, (select case when x.d > 0 then a else 0 end from (select max(d) as d from t2) x where x.d = a limit 1) as derived_agg_eq_mixed from t1;
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
select a, (select case when d > 0 then a else 0 end from t2 where d = a group by d limit 1) as grouped_eq_mixed from t1;
select a, (select (select case when t1.a > 0 then t1.a else 0 end from t2 limit 1) from t2 as outer_t2 limit 1) as deep_mixed from t1;
-- @regex("wrapped correlated aggregate projection cannot be safely decorrelated",true)
select a, (select case when count(*) > 0 then t1.a else 0 end from t2) as aggregate_projection_only from t1;
-- @regex("wrapped correlated aggregate projection cannot be safely decorrelated",true)
select a, (select case when count(*) > 0 then t1.a else 0 end from t2 limit 1) as aggregate_limit from t1;
-- @regex("wrapped correlated aggregate projection cannot be safely decorrelated",true)
select a, (select case when count(*) > 0 then t1.a else 0 end from t2 limit 1 offset 1) as aggregate_offset from t1;
-- @regex("wrapped correlated aggregate projection cannot be safely decorrelated",true)
select a, (select distinct case when count(*) > 0 then t1.a else 0 end from t2) as aggregate_distinct from t1;
-- @regex("wrapped correlated aggregate projection cannot be safely decorrelated",true)
select a, (select case when count(*) > 0 then t1.a else 0 end from t2 having count(*) > 0) as aggregate_having from t1;
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
delete from t1 where (select case when d > 0 then a else 0 end from t2 where d = a limit 1) >= 0;
-- @regex("wrapped correlated scalar projection cannot be safely decorrelated",true)
update t1 set b = (select case when d > 0 then a else 0 end from t2 where d = a limit 1);
-- @regex("outer input without a stable row identity",true)
select a, (select case when d > 0 then a else 0 end from t2 where d > a limit 1) as grouped_mixed from t1 group by a;
-- @regex("outer input without a stable row identity",true)
select a from t1 group by a having (select case when d > 0 then a else 0 end from t2 where d > a limit 1) >= 0;
delete from t1 where b = 23;

-- @case
-- @desc:issue #25959 - evaluate the final scalar aggregate projection after LEFT JOIN null extension
-- @label:bvt
select p.id, (select coalesce(sum(c.v), 0) from child_agg c where c.corr_key = p.corr_key) as sum_value from parent_agg p order by p.id;
select p.id, (select ifnull(avg(c.v), 7) from child_agg c where c.corr_key = p.corr_key) as avg_value, (select ifnull(min(c.v), 8) from child_agg c where c.corr_key = p.corr_key) as min_value, (select ifnull(max(c.v), 9) from child_agg c where c.corr_key = p.corr_key) as max_value from parent_agg p order by p.id;
select p.id, (select sum(c.v) from child_agg c where c.corr_key = p.corr_key) as raw_sum from parent_agg p order by p.id;
select p.id, (select count(*) from child_agg c where c.corr_key = p.corr_key) as row_count, (select count(c.v) from child_agg c where c.corr_key = p.corr_key) as value_count from parent_agg p order by p.id;
select p.id, (select count(*) + 1 from child_agg c where c.corr_key = p.corr_key) as count_plus_one, (select coalesce(count(*), 5) from child_agg c where c.corr_key = p.corr_key) as count_fallback from parent_agg p order by p.id;
select p.id, (select coalesce(sum(c.v), 100) + count(*) from child_agg c where c.corr_key = p.corr_key) as mixed_value from parent_agg p order by p.id;
select p.id, (select case when count(*) = 0 then 42 else coalesce(sum(c.v), 0) end from child_agg c where c.corr_key = p.corr_key) as case_value from parent_agg p order by p.id;
select p.id, (select bit_and(c.v) from child_agg c where c.corr_key = p.corr_key) <=> (select bit_and(c.v) from child_agg c where false) as bit_and_matches, (select bit_or(c.v) from child_agg c where c.corr_key = p.corr_key) <=> (select bit_or(c.v) from child_agg c where false) as bit_or_matches, (select bit_xor(c.v) from child_agg c where c.corr_key = p.corr_key) <=> (select bit_xor(c.v) from child_agg c where false) as bit_xor_matches, (select approx_count_distinct(c.v) from child_agg c where c.corr_key = p.corr_key) <=> (select approx_count_distinct(c.v) from child_agg c where false) as approx_count_matches, (select sum(c.v) from child_agg c where c.corr_key = p.corr_key) <=> (select sum(c.v) from child_agg c where false) as sum_matches from parent_agg p where p.id = 3;
select p.id, (select coalesce(json_arrayagg(c.v), convert('[]', json)) from child_agg c where c.corr_key = p.corr_key) as json_value from parent_agg p order by p.id;
with correlated_input as (select corr_key, v from child_agg) select p.id, (select coalesce(sum(c.v), 0) from correlated_input c where c.corr_key = p.corr_key) as cte_sum from parent_agg p order by p.id;
select p.id, (with correlated_input as (select c.v from child_agg c where c.corr_key = p.corr_key) select coalesce(sum(v), 0) from correlated_input) as cte_correlated_sum from parent_agg p order by p.id;
select p.id, (select sum(c.v) from child_agg c where c.corr_key = p.corr_key group by c.corr_key) as grouped_sum from parent_agg p order by p.id;
select p.id, (select sum(c.v) from child_agg c where c.corr_key = p.corr_key having sum(c.v) > 100) as having_sum from parent_agg p order by p.id;

-- @case
-- @desc:issue #29412 - local CTE aggregate outputs retain their empty-input row through computed and nested consumers
-- @label:bvt
select p.id,
  (with x as (select count(*) as c from child_agg c where c.corr_key = p.corr_key) select c + 1 from x) as computed_count,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key), x as (select count(*) as c from a) select c from x) as nested_star_count,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key), x as (select count(m) as c from a) select c from x) as nested_value_count,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key), x as (select sum(m) as s from a) select s from x) as nested_sum,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key), x as (select sum(coalesce(m, 9) + 1) as s from a) select s from x) as computed_sum,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key), x as (select count(m) as c from a), y as (select sum(c) as s from x) select s from y) as triple_sum
from parent_agg p order by p.id;
select (with x as (select count(*) as c from child_agg c where c.corr_key = p.corr_key) select c + 1 from x) as null_key_count
from (select cast(null as signed) as corr_key) p;

-- A missing equality group is not an upper aggregate's singleton input.
-- Preserve COUNT(*)=0 after row removal, COUNT(value)=0 on a NULL singleton,
-- and the final NULLIF projection's NULL result.
select p.id,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key group by c.corr_key) select count(*) from a) as grouped_rows,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key having max(c.v) > 0) select count(*) from a) as accepted_rows,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key limit 0) select count(*) from a) as limited_rows,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key having max(c.v) is null) select count(m) from a) as null_values,
  (with a as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key group by c.corr_key) select nullif(count(*), 0) from a) as nullif_rows
from parent_agg p order by p.id;

-- Keep scalar CTE forms that were already correct on main: explicit grouping,
-- empty-row-rejecting HAVING/filter, and a final zero-row limit.
select p.id,
  (with x as (select count(*) as c from child_agg c where c.corr_key = p.corr_key group by c.corr_key) select c from x) as grouped_count,
  (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key having max(c.v) > 0) select m from x) as having_max,
  (with x as (select count(*) as c from child_agg c where c.corr_key = p.corr_key having count(*) > 0) select c from x) as having_count,
  (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key), y as (select m from x where m > 0) select m from y) as filtered_max,
  (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key) select m from x limit 0) as zero_limit,
  (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key having max(c.v) is null) select m from x) as retaining_null_having,
  (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key) select m from x limit 1) as one_limit,
  (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key) select m from x order by m) as ordered_max,
  (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key) select avg(m) from x) as nested_avg,
  (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key group by c.corr_key) select max(m) from x) as grouped_max
from parent_agg p order by p.id;
prepare scalar_cte_filter from 'select p.id, (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key) select m from x where m > ?) as m from parent_agg p order by p.id';
set @cutoff = 5;
execute scalar_cte_filter using @cutoff;
set @cutoff = 50;
execute scalar_cte_filter using @cutoff;
deallocate prepare scalar_cte_filter;
prepare scalar_cte_having from 'select p.id, (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key having max(c.v) is null or ? = 1) select m from x) as m from parent_agg p order by p.id';
set @retain = 0;
execute scalar_cte_having using @retain;
set @retain = 1;
execute scalar_cte_having using @retain;
deallocate prepare scalar_cte_having;
-- @regex("correlated aggregate spine cannot preserve empty-input rows", true)
select p.id, (with x as (select count(*) as c from child_agg c where c.corr_key = p.corr_key having count(*) >= 0) select c from x) as retaining_having
from parent_agg p order by p.id;
-- @regex("unsupported singleton aggregate in correlated CTE", true)
select p.id, (with x as (select count(*) as c from child_agg c where c.corr_key = p.corr_key) select avg(c) from x) as count_avg
from parent_agg p order by p.id;
select p.id, (with x as (select max(c.v) as m from child_agg c where c.corr_key > p.corr_key) select m from x) as non_equal_max
from parent_agg p order by p.id;
-- @regex("correlated aggregate spine cannot preserve empty-input rows", true)
select p.id, (with x as (select max(c.v) as m from child_agg c where c.corr_key = p.corr_key group by c.corr_key) select nullif(count(*), 0) from x limit 1) as grouped_count_nullif
from parent_agg p order by p.id;

-- @case
-- @desc:issue #35522 - an unmatched outer row returns NULL, not the projected constant
-- @label:bvt
create table null_ext_a (id bigint primary key, n bigint);
create table null_ext_b (id bigint primary key);
create table null_ext_o (id bigint primary key);
insert into null_ext_a values (1, 10), (2, null), (3, 30);
insert into null_ext_b values (1), (2);
insert into null_ext_o values (1), (2), (3), (4);
-- @bvt:issue#35522
select o.id, (select 5 from null_ext_a a join null_ext_b b on a.id = b.id where a.id = o.id) as v from null_ext_o o order by o.id;
select o.id, (select coalesce(a.n, 7) from null_ext_a a join null_ext_b b on a.id = b.id where a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue
-- A NULL-tolerant expression over one table is NULL for an unmatched row too.
-- @bvt:issue#35522
select o.id, (select coalesce(a.n, 7) from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue
-- A value that also reads the outer row is NULL for an unmatched row as well.
-- @bvt:issue#35522
select o.id, (select if(o.id = 1, a.id, 0) from null_ext_a a join null_ext_b b on a.id = b.id where a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue
-- The filter must see the NULL.
-- @bvt:issue#35522
select o.id from null_ext_o o where (select 5 from null_ext_a a join null_ext_b b on a.id = b.id where a.id = o.id) is null order by o.id;
-- @bvt:issue
-- No outer row selects the smallest id, so no expression may fail on it.
insert into null_ext_a values (-9223372036854775808, 0);
select o.id, (select a.id - 1 from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
select o.id, (select abs(a.id) from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue#35522
select o.id, (select coalesce(a.id - 1, 7) from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue
select o.id, (select abs(a.id) from null_ext_a a where a.id <=> o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue#35522
select o.id, (select coalesce(a.id - 1, 7) from null_ext_a a where a.id <=> o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue
-- The join key must not be computed for an unmatched row: it would overflow there.
select o.id, (select abs(a.id) from null_ext_a a where a.id + abs(coalesce(a.id, -9223372036854775807) - 1) = o.id and a.id > 0) as v from null_ext_o o order by o.id;
-- @bvt:issue#35522
select o.id, (select coalesce(a.n, 7) from null_ext_a a where coalesce(a.n, 7) > o.id and a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue
select o.id, (select abs(coalesce(b.id, a.id)) from null_ext_a a left join null_ext_b b on a.id = b.id where a.id <=> o.id) as v from null_ext_o o order by o.id;
select o.id, char_length((select cast(abs(a.id) as char(20)) from null_ext_a a where a.id <=> o.id)) as v from null_ext_o o order by o.id;
select o.id, (select abs(d.m) from (select n, min(id) as m from null_ext_a group by n) d where abs(d.n) = o.id * 10) as v from null_ext_o o order by o.id;
select o.id, (select abs(d.m) from (select n, min(id) as m from null_ext_a group by n) d where coalesce(d.n, 20) = o.id * 10) as v from null_ext_o o order by o.id;
select o.id, (select abs(coalesce(b.id, a.id)) from null_ext_a a full join null_ext_b b on a.id = b.id where a.id <=> o.id) as v from null_ext_o o order by o.id;
-- A CHAR value.
-- @bvt:issue#35522
select o.id, char_length((select date_add(cast('2024-01-01' as char(10)), interval coalesce(a.n, 1) day) from null_ext_a a where a.id = o.id)) as v from null_ext_o o order by o.id;
select o.id, char_length((select date_add(cast('2024-01-01' as char(10)), interval coalesce(a.n, 1) day) from null_ext_a a where a.id <=> o.id)) as v from null_ext_o o order by o.id;
-- @bvt:issue
-- Only matched rows reach it: abs() and - 1 overflow on the smallest id.
select o.id, (select date_add(cast('2024-01-01' as char(10)), interval abs(a.id) day) from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
select o.id, (select date_sub(cast('2024-01-01' as char(10)), interval abs(a.id) day) from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue#35522
select o.id, (select date_add(cast('2024-01-01' as char(10)), interval coalesce(a.id - 1, 1) day) from null_ext_a a where a.id <=> o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue
-- No argument of a CHAR value runs for an unmatched row.
-- @bvt:issue#35522
select o.id, (select date_add(cast('2024-01-01' as char(10)), interval abs(coalesce(a.id, -9223372036854775807) - 1) day) from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
select o.id, (select if(abs(a.id) > 0, cast('a' as char(3)), cast('b' as char(3))) from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue
-- A computed residual condition runs only for candidate matches (abs() overflows on the smallest id).
select o.id, (select a.id from null_ext_a a where a.id div 2 = o.id and abs(a.id) > o.id + 1) as v from null_ext_o o order by o.id;
-- @bvt:issue#35522
select o.id, (select coalesce(a.n, 7) from null_ext_a a where a.id div 2 = o.id and abs(a.id) > o.id + 1) as v from null_ext_o o order by o.id;
-- @bvt:issue
select o.id, (select a.id from null_ext_a a where a.id div 2 = o.id and abs(a.id) > o.id) as v from null_ext_o o where o.id < 0 order by o.id;
-- A GEOMETRY constant over a join is NULL for an unmatched row.
-- @bvt:issue#35522
select o.id, st_astext((select st_point(7, 2) from null_ext_a a join null_ext_b b on a.id = b.id where a.id = o.id)) as v from null_ext_o o order by o.id;
-- @bvt:issue
-- The second argument only gives the type: its NULL (id 2) must not look like a missing row.
select o.id, (select abs(a.id) from null_ext_a a where cast_strict(1, cast(a.n as char(10))) = o.id and a.id = 2) as v from null_ext_o o order by o.id;
-- @bvt:issue#35522
select o.id, (select cast_strict(7, cast(a.n as char(10))) from null_ext_a a where a.id = o.id) as v from null_ext_o o order by o.id;
-- @bvt:issue

-- @case
-- @desc:ONLY_FULL_GROUP_BY allows inner HAVING to reference an ungrouped outer row
-- @label:bvt
set @@sql_mode = 'ONLY_FULL_GROUP_BY';
select p.id, exists (select c.corr_key from child_agg c group by c.corr_key having count(*) >= p.id) as ex from parent_agg p order by p.id;
select p.id, exists (select 1 from child_agg c having count(*) >= p.id) as ex from parent_agg p order by p.id;
select p.id, exists (select corr_key from child_agg group by corr_key having corr_key >= p.id) as ex from parent_agg p order by p.id;
select p.id, exists (select c.corr_key from child_agg c group by c.corr_key having count(*) >= p.corr_key) as ex from parent_agg p group by p.id order by p.id;
select p.id from parent_agg p having exists (select c.corr_key from child_agg c group by c.corr_key having count(*) >= p.id) order by p.id;
-- @regex("must appear in the GROUP BY clause",true)
select sum(p.id), exists (select c.corr_key from child_agg c group by c.corr_key having count(*) >= p.corr_key) as ex from parent_agg p;
-- @regex("must appear in the GROUP BY clause",true)
select exists (select c.corr_key from child_agg c group by c.corr_key having count(*) >= p.corr_key) as ex, sum(p.id) from parent_agg p;
select count(*) as parent_count from parent_agg;
set @@sql_mode = default;

-- @case
-- @desc:issue #24737 - Prisma 7.9.1 to-many relation join through transparent derived tables
-- @label:bvt
-- @ignore:2
SELECT `t0`.`id`, `t0`.`name`, (SELECT COALESCE(JSON_ARRAYAGG(`__prisma_data__`), CONVERT('[]', JSON)) AS `__prisma_data__` FROM (SELECT `t3`.`__prisma_data__` FROM (SELECT JSON_OBJECT('id', `t2`.`id`, 'title', `t2`.`title`, 'authorId', `t2`.`authorId`) AS `__prisma_data__` FROM (SELECT `t1`.* FROM `Post` AS `t1` WHERE `t0`.`id` = `t1`.`authorId` /* root select */) AS `t2` /* inner select */) AS `t3` /* middle select */) AS `t4` /* outer select */) AS `posts` FROM `Author` AS `t0` ORDER BY `t0`.`id` ASC;
SELECT `q`.`id`, JSON_LENGTH(`q`.`posts`) AS `post_count` FROM (SELECT `t0`.`id`, (SELECT COALESCE(JSON_ARRAYAGG(`__prisma_data__`), CONVERT('[]', JSON)) FROM (SELECT `t3`.`__prisma_data__` FROM (SELECT JSON_OBJECT('id', `t2`.`id`, 'title', `t2`.`title`, 'authorId', `t2`.`authorId`) AS `__prisma_data__` FROM (SELECT `t1`.* FROM `Post` AS `t1` WHERE `t0`.`id` = `t1`.`authorId`) AS `t2`) AS `t3`) AS `t4`) AS `posts` FROM `Author` AS `t0`) AS `q` ORDER BY `q`.`id`;
-- @ignore:1
SELECT `t0`.`id`, (SELECT COALESCE(JSON_ARRAYAGG(`__prisma_data__`), CONVERT('[]', JSON)) FROM (SELECT JSON_OBJECT('id', `t2`.`id`, 'title', `t2`.`title`) AS `__prisma_data__` FROM (SELECT `t1`.* FROM `Post` AS `t1` WHERE `t0`.`id` = `t1`.`authorId` AND `t1`.`id` >= 30) AS `t2`) AS `t3`) AS `filtered_posts` FROM `Author` AS `t0` ORDER BY `t0`.`id`;
SELECT `q`.`id`, JSON_LENGTH(`q`.`filtered_posts`) AS `filtered_post_count` FROM (SELECT `t0`.`id`, (SELECT COALESCE(JSON_ARRAYAGG(`__prisma_data__`), CONVERT('[]', JSON)) FROM (SELECT JSON_OBJECT('id', `t2`.`id`, 'title', `t2`.`title`) AS `__prisma_data__` FROM (SELECT `t1`.* FROM `Post` AS `t1` WHERE `t0`.`id` = `t1`.`authorId` AND `t1`.`id` >= 30) AS `t2`) AS `t3`) AS `filtered_posts` FROM `Author` AS `t0`) AS `q` ORDER BY `q`.`id`;
SELECT `t0`.`id`, (SELECT COUNT(*) FROM (SELECT `t1`.`id` FROM `Post` AS `t1` WHERE `t0`.`id` = `t1`.`authorId`) AS `t2`) AS `post_count` FROM `Author` AS `t0` ORDER BY `t0`.`id`;
SELECT `t1`.`id`, (SELECT `t0`.`name` FROM `Author` AS `t0` WHERE `t0`.`id` = `t1`.`authorId`) AS `author_name` FROM `Post` AS `t1` ORDER BY `t1`.`id`;
SELECT JSON_LENGTH(COALESCE(JSON_ARRAYAGG(`__prisma_data__`), CONVERT('[]', JSON))) AS `post_count` FROM (SELECT JSON_OBJECT('id', `t2`.`id`, 'title', `t2`.`title`, 'authorId', `t2`.`authorId`) AS `__prisma_data__` FROM (SELECT `t1`.* FROM `Post` AS `t1` WHERE `t1`.`authorId` = 3) AS `t2`) AS `t3`;

-- Empty query blocks are real correlation levels even without FROM bindings.
SELECT `a`.`id` FROM `Author` AS `a` WHERE EXISTS (SELECT 1 WHERE EXISTS (SELECT 1 FROM (SELECT `p`.`id` FROM `Post` AS `p` WHERE `p`.`authorId` = `a`.`id`) AS `d`));
-- Mixed empty/non-empty ancestors retain the same lexical binding.
SELECT `a`.`id` FROM `Author` AS `a` WHERE EXISTS (SELECT 1 WHERE EXISTS (SELECT 1 FROM `Post` AS `p` WHERE EXISTS (SELECT 1 FROM (SELECT `a2`.`id` FROM `Author` AS `a2` WHERE `a2`.`id` = `a`.`id`) AS `d`)));
SELECT `a`.`id` FROM `Author` AS `a` WHERE EXISTS (SELECT 1 FROM `Post` AS `p` WHERE EXISTS (SELECT 1 WHERE EXISTS (SELECT 1 FROM (SELECT `a2`.`id` FROM `Author` AS `a2` WHERE `a2`.`id` = `p`.`authorId`) AS `d`)));

-- @teardown
drop database test_subq_corr_project;
