-- EXPLAIN ANALYZE counts data rows at a CTE sink. Each recursive round ends
-- with a one-row control marker that the sink scan discards, so the sink must
-- report exactly the rows that its readers return.
drop database if exists recursive_cte_analyze_rows;
create database recursive_cte_analyze_rows;
use recursive_cte_analyze_rows;
create table t(n int);
insert into t select * from generate_series(1, 5) g;

-- Recursive CTE: 3 result rows, 2 of them from the recursive member, over
-- several rounds, each of which ends with a marker.
with recursive r(n) as (select 1 union all select n + 1 from r where n < 3) select n from r order by n;
-- The CTE sink reports the 3 result rows; the recursive member's sink reports
-- its 2, and the anchor's sink its 1. The CTE Scan's input is the rows of both
-- (1 + 2), and its output the 3 result rows.
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=3 outputRows=3 [^\n]*\n[^\n]*->  CTE Scan", true)
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=2 outputRows=2 [^\n]*\n[^\n]*->  Project[^\n]*\n[^\n]*\n[^\n]*->  Filter", true)
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=1 outputRows=1 [^\n]*\n[^\n]*->  Project[^\n]*\n[^\n]*\n[^\n]*->  Values Scan", true)
-- @regex("->  CTE Scan[^\n]*\n[^\n]*DataSource: Plan 0, Plan 1[^\n]*\n[^\n]*inputRows=3 outputRows=3 ", true)
explain (analyze true) with recursive r(n) as (select 1 union all select n + 1 from r where n < 3) select n from r order by n;

-- UNION DISTINCT: the recursive member produces 2 twice and the CTE keeps it
-- once, so the CTE Scan reads 1 + 2 rows but returns the 2 result rows.
with recursive r(n) as (select 1 union select least(n + 1, 2) from r) select n from r order by n;
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=2 outputRows=2 [^\n]*\n[^\n]*->  Project[^\n]*\n[^\n]*\n[^\n]*->  Recursive Scan", true)
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=1 outputRows=1 [^\n]*\n[^\n]*->  Project[^\n]*\n[^\n]*\n[^\n]*->  Values Scan", true)
-- @regex("->  CTE Scan[^\n]*\n[^\n]*DataSource: Plan 0, Plan 1[^\n]*\n[^\n]*inputRows=3 outputRows=2 ", true)
explain (analyze true) with recursive r(n) as (select 1 union select least(n + 1, 2) from r) select n from r order by n;

-- Dependent path: correlated with t.n, the CTE runs once per outer row inside
-- one dependent operator, and returns 3, 2 and 1 rows for n = 1, 2 and 3. Its
-- CTE Scan reads and returns 6 rows in all, as the uncorrelated CTE above
-- reports for its one run; the table scan and the count report theirs too.
select (with recursive x(k) as (select (select t.n) union all select k + 1 from x where k < 3) select count(*) from x) as c from t where n <= 3 order by c;
-- @regex("->  CTE Scan[^\n]*\n[^\n]*DataSource: Plan 0, Plan 1[^\n]*\n[^\n]*inputRows=6 outputRows=6 ", true)
-- @regex("->  Aggregate[^\n]*\n[^\n]*inputRows=6 outputRows=3 ", true)
-- @regex("->  Table Scan on recursive_cte_analyze_rows\.t[^\n]*\n[^\n]*inputRows=5 outputRows=5 ", true)
explain (analyze true) select (with recursive x(k) as (select (select t.n) union all select k + 1 from x where k < 3) select count(*) from x) as c from t where n <= 3 order by c;

-- Nonrecursive control: a CTE read twice is materialized by a sink with no
-- markers. Each reader returns all 3 CTE rows.
with c as (select n from t where n <= 3) select n from c union all select n from c order by n;
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=3 outputRows=3 [^\n]*\n[^\n]*->  Project", true)
explain (analyze true) with c as (select n from t where n <= 3) select n from c union all select n from c order by n;

drop database recursive_cte_analyze_rows;
