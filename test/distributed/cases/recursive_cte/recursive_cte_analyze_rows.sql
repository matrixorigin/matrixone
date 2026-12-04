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
-- The CTE sink reports the 3 result rows; the recursive member's sink reports its 2.
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=3 outputRows=3 [^\n]*\n[^\n]*->  CTE Scan", true)
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=2 outputRows=2 [^\n]*\n[^\n]*->  Project[^\n]*\n[^\n]*\n[^\n]*->  Filter", true)
explain (analyze true) with recursive r(n) as (select 1 union all select n + 1 from r where n < 3) select n from r order by n;

-- Nonrecursive control: a CTE read twice is materialized by a sink with no
-- markers. Each reader returns all 3 CTE rows.
with c as (select n from t where n <= 3) select n from c union all select n from c order by n;
-- @regex("(?m)^Sink [^\n]*\n[^\n]*inputRows=3 outputRows=3 [^\n]*\n[^\n]*->  Project", true)
explain (analyze true) with c as (select n from t where n <= 3) select n from c union all select n from c order by n;

drop database recursive_cte_analyze_rows;
