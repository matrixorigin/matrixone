-- A failing recursive member returns its error at once, also when the CTE
-- has another member or the statement another recursive CTE (#35708).
with recursive r(n) as (select cast(1 as bigint)
  union all select n + 1 from r where n < 3
  union all select n + 9223372036854775807 from r where n = 2)
select count(*) from r;
with recursive a(n) as (select cast(1 as bigint) union all select n + 1 from a where n < 3),
  r(n) as (select count(*) - 2 from a
           union all select case when n = 2 then n + 9223372036854775807 else n + 1 end from r where n < 3)
select count(*) from r;
with recursive r(n) as (select cast(1 as bigint)
  union all select n + 9223372036854775807 from r where n = 1)
select count(*) from r;
-- the same shapes without the failure
with recursive r(n) as (select cast(1 as bigint)
  union all select n + 1 from r where n < 3
  union all select n + 10 from r where n = 2)
select n from r order by n;
with recursive a(n) as (select cast(1 as bigint) union all select n + 1 from a where n < 3),
  r(n) as (select count(*) - 2 from a
           union all select n + 1 from r where n < 3)
select n from r order by n;
