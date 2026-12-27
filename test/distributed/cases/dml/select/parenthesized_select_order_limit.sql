-- Parenthesized SELECT with nested ORDER BY and LIMIT clauses (MySQL 8.0.31+ semantics)
drop table if exists psol_t;
create table psol_t(a int not null default 1, b int not null default 10, c varchar(10) default 'x');
insert into psol_t values (1, 30, 'a'), (2, 20, 'b'), (3, 10, 'c'), (4, 40, 'd');

-- 1. Inner ORDER BY + LIMIT with outer ORDER BY
(select a from psol_t order by a limit 2) order by a desc;
(select a, b from psol_t order by b asc limit 2) order by a asc;

-- 2. Transparent attachment with unprojected inner sort column
((select a from psol_t) order by b limit 2) order by a desc;

-- 3. Multi-level LIMIT, OFFSET, and empty-shell parentheses
((select a from psol_t order by a limit 3) limit 2) order by a desc;
(((select a from psol_t order by a limit 2))) order by a desc;
(select a from psol_t order by a) order by a desc;
select count(*) from ((select a from psol_t limit 2) limit 1) t;
select count(*) from ((select a from psol_t limit 1) limit 2) t;
(((select a from psol_t order by a limit 3 offset 1) limit 2 offset 1) order by a desc);

-- 4. Duplicate column names, positional ordinals, aliases, and unprojected outer sort error
(select a, a from psol_t order by 1 limit 2) order by 2 desc;
(select a as x from psol_t order by b limit 2) order by x desc;
(select a from psol_t order by a limit 2) order by b desc;

-- 5. UNION and VALUES inside parenthesized pagination
(select a from psol_t where a <= 2 union all select a from psol_t where a >= 3 order by a limit 3) order by a desc limit 2;
((values row(3), row(1), row(2)) order by column_0 limit 2) order by column_0 desc;

-- 6. WITH-bearing multi-stage pagination (outer ORDER BY must not merge into inner LIMIT 2)
with q as (select a from psol_t) ((select a from q order by a limit 3) limit 2) order by a desc;

-- 7. Subquery
select * from ((select a from psol_t order by a limit 2) order by a desc limit 1) sub;

-- 8. INSERT ... SELECT
drop table if exists psol_dst;
create table psol_dst(a int);
insert into psol_dst (select a from psol_t order by a limit 2) order by a desc limit 1;
select a from psol_dst order by a;
insert into psol_dst (select 1 union all select 2 limit 2) limit 0;
select count(*) from psol_dst;

-- 9. CREATE TABLE AS SELECT and DEFAULT inheritance
drop table if exists psol_ctas;
create table psol_ctas as (select a, b from psol_t order by a limit 2) order by a desc limit 1;
select a, b from psol_ctas order by a;
show create table psol_ctas;

-- 10. CREATE VIEW and star expansion preservation
drop view if exists psol_v;
drop view if exists psol_v_star;
create view psol_v as (select a from psol_t order by a limit 2) order by a desc;
select * from psol_v;
create view psol_v_star as (select * from psol_t order by a limit 2) order by a desc;
select * from psol_v_star;
show create view psol_v_star;

-- 11. Single-level parenthesized pagination preserves unprojected sort column
(select a from psol_t) order by b desc;
(select a from psol_t limit 2) order by psol_t.b desc;

-- 12. Same-level unparenthesized duplicates are still rejected
select a from psol_t order by a order by b;
select a from psol_t limit 1 limit 2;

drop view if exists psol_v_star;
drop view if exists psol_v;
drop table if exists psol_ctas;
drop table if exists psol_dst;
drop table if exists psol_t;
