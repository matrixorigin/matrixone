-- #35686: LIMIT 0 over a reader of a recursive CTE. The literal LIMIT 0
-- shortcut drops the subtree below the LIMIT; what the CTE's step sends to a
-- reader in it must still be received, or the step blocks on an edge that
-- nobody reads and the query never returns. Nothing above the reader runs:
-- a failing sort key or join build below LIMIT 0 raises no error.
with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select count(*) from (select n from c limit 0) d;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select (select count(*) from (select n from c limit 0) d) z, (select count(*) from c) t;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select count(*) from (select a.n from c a join c b on a.n = b.n limit 0) d;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select n from c limit 0;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select count(*) from (select * from (select n from c limit 0) x limit 0) y;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select exists (select n from c limit 0) e;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select count(*) from ((select n from c limit 0) union all (select 7)) u;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select (select count(*) from (select n from c limit 0) d) z, (select max(n) from c) m;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select (select count(*) from (select n from c limit 0) d) z, (select count(*) from (select n from c limit 1) e) o;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 2)
select count(*) from (select n from c limit 0) d;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select count(*) from (select 7 union all select n from c limit 0) d;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 1)
select count(*) from (select n from c order by extractvalue(concat('<a>', n, '</a>'), '[') limit 0 offset 1) d;

with recursive c(n) as (select 1 union all select n + 1 from c where n < 90)
select count(*) from (select c.n from c left join (select extractvalue('<a>1</a>', '[') x) b on c.n = b.x limit 0) d;

prepare limit_zero_stmt from 'with recursive c(n) as (select 1 union all select n + 1 from c where n < 90) select count(*) from (select n from c limit ?) d';
set @zero = 0;
set @one = 1;
execute limit_zero_stmt using @zero;
execute limit_zero_stmt using @one;
execute limit_zero_stmt using @zero;
deallocate prepare limit_zero_stmt;
