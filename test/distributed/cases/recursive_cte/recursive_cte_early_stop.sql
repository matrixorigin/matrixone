-- Test consumer-driven recursive CTE early stop across LIMIT, existence/IN/ANY joins, and multi-consumer topologies.
SET @saved_cte_max_recursion_depth = @@cte_max_recursion_depth;

-- 1. Streaming LIMIT stops recursive CTE at exact depth bound.
SET cte_max_recursion_depth = 2;
WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM r WHERE n < 10000
)
SELECT n FROM r LIMIT 3;

-- Exceeding the depth bound by one more row still reports recursion depth error.
WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM r WHERE n < 10000
)
SELECT n FROM r LIMIT 4;

-- 2. EXISTS / NOT EXISTS stop immediately on the anchor row.
SET cte_max_recursion_depth = 0;
WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM r WHERE n < 10000
)
SELECT EXISTS (SELECT 1 FROM r) AS has_row,
       NOT EXISTS (SELECT 1 FROM r) AS no_row;

-- 3. IN / NOT IN / ANY stop early on the first matching witness.
SET cte_max_recursion_depth = 2;
WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM r WHERE n < 10000
)
SELECT 3 IN (SELECT n FROM r) AS in_hit,
       3 NOT IN (SELECT n FROM r) AS not_in_hit,
       3 = ANY (SELECT n FROM r) AS any_hit;

-- Three-valued logic preservation for NOT IN with NULL and non-matching values.
SET cte_max_recursion_depth = 10;
WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT CASE WHEN n = 2 THEN NULL ELSE n + 1 END FROM r WHERE n < 4
)
SELECT 99 NOT IN (SELECT n FROM r) AS not_in_with_null;

WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM r WHERE n < 4
)
SELECT 99 NOT IN (SELECT n FROM r) AS not_in_without_null,
       99 IN (SELECT n FROM r) AS in_miss;

-- 4. Multi-consumer materialized CTE early stop and mixed demand.
SET cte_max_recursion_depth = 2;
WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM r WHERE n < 10000
),
shared AS (
    SELECT n, rand() AS rnd FROM r
)
SELECT a.n, b.n
FROM (SELECT n FROM shared LIMIT 2) a
JOIN (SELECT n FROM shared LIMIT 3) b ON a.n = b.n
ORDER BY a.n, b.n;

WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM r WHERE n < 10000
),
shared AS (
    SELECT n, rand() AS rnd FROM r
)
(SELECT n FROM shared LIMIT 2)
UNION ALL
(SELECT n FROM shared LIMIT 0)
ORDER BY n;

SET cte_max_recursion_depth = 10;
WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM r WHERE n < 5
),
shared AS (
    SELECT n, rand() AS rnd FROM r
)
SELECT (SELECT count(*) FROM (SELECT n FROM shared LIMIT 2) a) AS limited_cnt,
       (SELECT count(*) FROM shared) AS full_cnt;

-- 5. Shared anchor must remain readable even after recursive consumer stops early.
WITH RECURSIVE seed AS (
    SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3
),
r(n) AS (
    SELECT n FROM seed
    UNION ALL
    SELECT n + 10 FROM r WHERE n < 100
)
SELECT (SELECT 1 FROM r LIMIT 1) AS early_r,
       (SELECT count(*) FROM seed) AS full_seed;

-- 6. Prepared statement reuse across multiple executions.
SET cte_max_recursion_depth = 2;
PREPARE p_early_stop FROM 'WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT n FROM r LIMIT 3';
EXECUTE p_early_stop;
EXECUTE p_early_stop;
DEALLOCATE PREPARE p_early_stop;

SET cte_max_recursion_depth = @saved_cte_max_recursion_depth;
