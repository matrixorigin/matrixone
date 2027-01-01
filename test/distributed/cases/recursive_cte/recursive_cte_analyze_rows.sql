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

-- Parallel edges, a cycle, a self-loop and a NULL destination. The anchor
-- wins even when a later round returns to it. NULL cannot join back to 4.
create table links(a bigint,b bigint);
insert into links values (1,1),(1,2),(1,2),(2,1),(2,3),(2,null),(null,4),(3,3);
set @saved_limit = @@cte_max_recursion_depth;
set cte_max_recursion_depth = 4;
prepare shortest from 'with recursive r(v,d) as (select cast(1 as bigint),0 union select b,d+1 from r join links on a=v where d<4) select v,min(d) as hops from r group by v order by v';
execute shortest;
-- The same plan must still raise the recursion error even when all
-- vertices were reached within two hops.
set cte_max_recursion_depth = 2;
execute shortest;
set cte_max_recursion_depth = 4;
execute shortest;
deallocate prepare shortest;
set cte_max_recursion_depth = @saved_limit;
-- Counting visits observes all five distinct depths for vertex 1.
with recursive r(v,d) as (select cast(1 as bigint),0 union select b,d+1 from r join links on a=v where d<4) select min(d) as hops,count(*) as visits from r where v=1;

-- The complete key (source, vertex) includes a NULL destination. On an
-- acyclic graph the lower limit allows all levels but disables first
-- visits. Vertex 3 and NULL occur at two depths and must be counted once.
create table paths(a bigint,b bigint);
insert into paths values (1,2),(1,3),(1,null),(2,3),(2,3),(2,null),(null,4);
set @saved_limit = @@cte_max_recursion_depth;
set cte_max_recursion_depth = 4;
-- Equal anchors contribute one zero-hop visit per source.
create table seeds(src bigint, start_id bigint);
insert into seeds values (1,1),(1,1);
prepare histogram from 'with recursive r(s,v,d) as (select src,start_id,0 from seeds union select s,b,d+1 from r join paths on a=v where d<4) select hops,count(*) as vertices from (select min(d) as hops from r group by s,v) f group by hops order by hops';
execute histogram;
set cte_max_recursion_depth = 2;
execute histogram;
set cte_max_recursion_depth = 4;
execute histogram;
-- A NULL source reaching the same vertices contributes its own minima.
-- Compare first visits with whole-row deduplication on the same statement.
insert into seeds values (null,1),(null,1);
execute histogram;
set cte_max_recursion_depth = 2;
execute histogram;
set cte_max_recursion_depth = 4;
deallocate prepare histogram;
-- A computed STARCOUNT argument must see the original group batch.
-- The invalid lock name in its second row prevents acquiring any lock.
with recursive r(s,v,d) as (select cast(1 as bigint),cast(1 as bigint),0 union select s,b,d+1 from r join paths on a=v where d<4) select hops,starcount(get_lock(if(hops=0,'gmin_bvt_lock',NULL),0)) from (select min(d) as hops from r group by s,v) f group by hops;
select is_free_lock('gmin_bvt_lock') as lock_free;
set cte_max_recursion_depth = @saved_limit;

drop database recursive_cte_analyze_rows;
