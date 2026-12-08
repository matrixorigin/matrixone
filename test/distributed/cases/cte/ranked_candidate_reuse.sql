-- Regression for issue #34091. Each detail aggregate joins the same ranked candidates.
DROP DATABASE IF EXISTS mo_issue_34091;
CREATE DATABASE mo_issue_34091;
USE mo_issue_34091;
CREATE TABLE rank_fixture (id INT PRIMARY KEY, bucket INT, body VARCHAR(3000));
INSERT INTO rank_fixture
SELECT result, MOD(result,8), RPAD(CAST(result AS CHAR), 1024+MOD(result,257),'x')
FROM generate_series(1,4096) g;

-- Preserve the result order by using the unique id as the comparison key.
-- @sortkey:0
WITH ranked AS (
  SELECT id,bucket,ROW_NUMBER() OVER (ORDER BY CHAR_LENGTH(body) DESC,id) AS rn
  FROM rank_fixture
), picked AS (
  SELECT id,bucket FROM ranked WHERE rn<=6
), counts AS (
  SELECT p.id, COUNT(*) AS n FROM picked p
  JOIN rank_fixture d ON d.bucket=p.bucket GROUP BY p.id
), totals AS (
  SELECT p.id,SUM(d.id) AS s FROM picked p
  JOIN rank_fixture d ON d.bucket=p.bucket GROUP BY p.id
)
SELECT p.id,c.n,t.s FROM picked p
JOIN counts c ON c.id=p.id JOIN totals t ON t.id=p.id ORDER BY p.id;

-- The ranking reads all 4096 rows and yields six candidates.
-- @regex("->[ \t]*Window[^\r\n]*\r?\n[ \t]*Analyze:[^\r\n]*\binputRows=4096\b[^\r\n]*\boutputRows=6\b[^\r\n]*\r?\n[ \t]*Window Function: row_number[(][)]", true)
-- Reject a second ranking, even if the query result is the same.
-- @regex("(?s)Window Function: row_number[(][)].*?Window Function: row_number[(][)]", false)
-- Expect exactly three fixture scans: one for ranking and one for each detail aggregate.
-- @regex("(?s)(?:Table Scan on mo_issue_34091[.]rank_fixture\b.*?){3}", true)
-- @regex("(?s)(?:Table Scan on mo_issue_34091[.]rank_fixture\b.*?){4}", false)
EXPLAIN ANALYZE
WITH ranked AS (
  SELECT id,bucket,ROW_NUMBER() OVER (ORDER BY CHAR_LENGTH(body) DESC,id) AS rn
  FROM rank_fixture
), picked AS (
  SELECT id,bucket FROM ranked WHERE rn<=6
), counts AS (
  SELECT p.id, COUNT(*) AS n FROM picked p
  JOIN rank_fixture d ON d.bucket=p.bucket GROUP BY p.id
), totals AS (
  SELECT p.id,SUM(d.id) AS s FROM picked p
  JOIN rank_fixture d ON d.bucket=p.bucket GROUP BY p.id
)
SELECT p.id,c.n,t.s FROM picked p
JOIN counts c ON c.id=p.id JOIN totals t ON t.id=p.id ORDER BY p.id;

DROP DATABASE mo_issue_34091;
