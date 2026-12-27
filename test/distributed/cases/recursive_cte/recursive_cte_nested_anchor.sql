-- A nested anchor may have queued a prefix before its inner depth error.
SET @saved_cte_max_recursion_depth = @@cte_max_recursion_depth;
SET cte_max_recursion_depth = 2;
WITH RECURSIVE c1(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c1 WHERE n < 10000),
c2(n) AS (SELECT n FROM c1 UNION ALL SELECT n + 100 FROM c2 WHERE n < 300)
SELECT n FROM c2 LIMIT 2;

-- A reused statement must drain the prefix and still report a demanded error.
PREPARE nested_anchor FROM 'WITH RECURSIVE c1(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c1 WHERE n < 10000), c2(n) AS (SELECT n FROM c1 UNION ALL SELECT n + 100 FROM c2 WHERE n < 300) SELECT n FROM c2 LIMIT ?';
SET @row_count = 3;
EXECUTE nested_anchor USING @row_count;
SET @row_count = 4;
EXECUTE nested_anchor USING @row_count;
SET @row_count = 2;
EXECUTE nested_anchor USING @row_count;
DEALLOCATE PREPARE nested_anchor;
SET cte_max_recursion_depth = @saved_cte_max_recursion_depth;
