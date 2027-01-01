-- Only selected values are formatted. Keep the signed minimum and the entire unsigned range.
with mix as (
    select 1 as id, cast(3 as int) as n, cast(null as date) as d, cast(18446744073709551615 as unsigned) as u
    union all select 2, cast(4 as int), cast('2025-11-24' as date), cast(0 as unsigned)
    union all select 3, cast(-2147483648 as int), cast(null as date), cast(0 as unsigned)
    union all select 4, cast(null as int), cast(null as date), cast(null as unsigned)
)
select id,
       case when id in (1, 3) then n else d end as case_value,
       ifnull(d, n) as ifnull_value,
       case when id = 1 then u else d end as unsigned_value
from mix order by id;

-- The issue also affects text filters, even with an outer explicit CHAR cast.
select id from (
    select 1 as id, cast(3 as int) as n, cast('2025-11-24' as date) as d
    union all select 2, cast(4 as int), cast('2025-11-24' as date)
) as mix
where cast(case when id = 1 then n else d end as char) = '3'
order by id;

-- Neighboring conditional domains and the explicit cast retain their established behavior.
select case when id = 1 then d else d end as date_only,
       case when id = 1 then n else n end as int_only,
       case when id = 1 then 'fallback' else d end as date_text,
       case when id = 1 then cast('2025-11-23' as varbinary(10)) else d end as date_binary,
       cast(case when id = 1 then n else d end as char) = '3' as outer_cast_ok
from (select 1 as id, cast(3 as int) as n, cast('2025-11-24' as date) as d) as mix;

-- A low-precision WHEN condition uses the existing promotion to BOOL.
select case when cast(id as float16) then n else d end as narrow_integer,
       case when cast(id as float16) then d else n end as narrow_date
from (select 1 as id, cast(3 as int) as n, cast('2025-11-24' as date) as d
      union all select 0, cast(4 as int), cast('2025-11-23' as date)) as mix
order by id desc;

-- Native compatibility keeps its existing temporal interpretation.
set @issue_36441_sql_mode = @@session.sql_mode;

set session sql_mode = 'MATRIXONE_NATIVE';

select length(cast(case when id = 1 then d else n end as char)) = 19 as native_temporal
from (select 1 as id, cast(3 as int) as n, cast('2025-11-24' as date) as d) as mix;

set session sql_mode = @issue_36441_sql_mode;

-- Give the WHEN condition a parameter; the result arms remain concretely typed.
prepare issue_36441 from 'select case when ? then n else d end as prepared_value from (select cast(3 as int) as n, cast(''2025-11-24'' as date) as d) as mix';

set @issue_36441_when = 1;

execute issue_36441 using @issue_36441_when;

set @issue_36441_when = 0;

execute issue_36441 using @issue_36441_when;

deallocate prepare issue_36441;
