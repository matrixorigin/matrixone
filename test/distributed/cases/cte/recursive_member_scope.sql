-- Recursive-member discovery must resolve actual reference scope before
-- applying the recursive-member restrictions: a qualified name never binds
-- to a CTE, and a member-local WITH declaring the same name shadows the
-- outer declaration for the whole member. Physical tables sharing the
-- recursive CTE's name must not be counted as recursive self-references.
drop database if exists recursive_member_scope_a;
drop database if exists recursive_member_scope_b;
drop database if exists recursive_member_scope;
create database recursive_member_scope;
use recursive_member_scope;

create database recursive_member_scope_a;
create database recursive_member_scope_b;
create table recursive_member_scope_a.t(x int);
create table recursive_member_scope_b.t(x int);
insert into recursive_member_scope_a.t values (10),(20);
insert into recursive_member_scope_b.t values (10),(30);

-- A parenthesized member joining two qualified physical tables that share
-- the CTE's name binds them to the physical tables: plain union semantics,
-- no recursive-member rejection.
with recursive t(n) as (
  select 1
  union all
  (select a.x from recursive_member_scope_a.t a join recursive_member_scope_b.t b on a.x = b.x)
) select n from t order by n;

-- A single qualified physical reference is not a recursive member either.
with recursive t(n) as (
  select 1
  union all
  (select x from recursive_member_scope_a.t where x < 15)
) select n from t order by n;

-- Control: a genuine unqualified self-reference still recurses.
with recursive t(n) as (
  select 1
  union all
  (select n+1 from t where n < 3)
) select n from t order by n;

-- A member-local WITH declaring the same name shadows the outer CTE for the
-- whole member, so the inner reference resolves locally: plain union.
with recursive t(n) as (
  select 1
  union all
  (with t as (select 5 as n) select n from t)
) select n from t order by n;

-- A WITH on an outer parenthesized query wrapper still owns the inner names.
with recursive t(n) as (select 1 union all (with t as (select 5 as n) (select a.n from t a join t b on a.n=b.n) limit 1)) select n from t order by n;

-- An unrelated inner WITH must preserve the outer local t.
with recursive t(n) as (select 1 union all (with t as (select 5 as n) (with u as (select 1 as x) select n from t) limit 1)) select n from t order by n;

-- Inner declarations capture their own enclosing lexical frame.
with recursive t(n) as (select 1 union all (with t as (select 5 as n) (with u as (select n+2 as n from t) select n from u) limit 1)) select n from t order by n;

-- A nonrecursive same-name definition can read the preceding outer t.
with recursive t(n) as (select 1 union all (with t as (select 5 as n) (with t as (select n+1 as n from t) select n from t) limit 1)) select n from t order by n;

-- An inner same-name declaration still takes precedence.
with recursive t(n) as (select 1 union all (with t as (select 5 as n) (with t as (select 7 as n) select n from t) limit 1)) select n from t order by n;

-- The same lexical rule applies without recursion.
with t as (select 5 as n) (with u as (select 1 as x) select n from t) limit 1;

-- A member-local WITH declaring a different name composes with the genuine
-- self-reference: recursion proceeds alongside the local block.
with recursive t(n) as (
  select 1
  union all
  (with step as (select 2 as d) select n+d from t join step on true where n < 3)
) select n from t order by n;

-- Declaration-only WITH frames must not add correlated query depth.
set @scope_saved_sql_mode = @@session.sql_mode;
set @@session.sql_mode = 'ONLY_FULL_GROUP_BY';
select p.id, exists (with a as (select 1 as x) (with b as (select 1 as x) select 1 from b having count(*) >= p.id) limit 1) as ok from (select 1 as id union all select 2 as id) p order by p.id;
select p.id, exists (with a as (select 1 as x), b as (select 1 as x) select 1 from b having count(*) >= p.id limit 1) as ok from (select 1 as id union all select 2 as id) p order by p.id;
select p.id, exists (with a as (select 1 as x) (with b as (select 1 as x), c as (select x from a) select 1 from c having count(*) >= p.id) limit 1) as ok from (select 1 as id union all select 2 as id) p order by p.id;
-- A real outer aggregate still requires grouping its referenced columns.
-- @regex("must appear in the GROUP BY clause", true)
select p.id, exists (with a as (select 1 as x) (with b as (select 1 as x) select 1 from b having count(*) >= p.n) limit 1) as ok from (select 1 as id, 1 as n union all select 1 as id, 2 as n) p group by p.id;
set @@session.sql_mode = @scope_saved_sql_mode;

drop database if exists recursive_member_scope_a;
drop database if exists recursive_member_scope_b;
drop database if exists recursive_member_scope;
