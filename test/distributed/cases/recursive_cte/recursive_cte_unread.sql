-- A LIMIT is met before a reader of a recursive CTE starts. The CTE still sends
-- its rows to that reader, so the query must not wait for them to be read.
set session cte_max_recursion_depth=5000;
with recursive r(n) as (select 1 union all select n+1 from r where n<500) select 'ok' as x union all select cast(n as char(36)) from r limit 1;
with recursive r(n) as (select 1 union all select n+1 from r where n<500) select 'ok' as x union all select cast(n as char(36)) from r union all select cast(n+1 as char(36)) from r limit 1;
-- the first reader starts, the others do not
with recursive r(n) as (select 1 union all select n+1 from r where n<500) select count(*) from (select n from r union all select n+1 from r union all select n+2 from r limit 1) t;
-- another reader needs all rows
with recursive r(n) as (select 1 union all select n+1 from r where n<500) select (select count(*) from r) as c, a.x from (select 'ok' as x union all select cast(n as char(36)) from r limit 1) a;
-- an error elsewhere in the query is reported, also while the CTE still runs
with recursive r(n) as (select 1 union all select n+1 from r where n<20 and sleep(0.1)=0) select * from (select 'ok' as x union all select cast(n as char(36)) from r limit 1) a union all select if(result>8192, extractvalue('<a/>','['),'ok') from generate_series(1,12288,1) g;
set session cte_max_recursion_depth=default;
