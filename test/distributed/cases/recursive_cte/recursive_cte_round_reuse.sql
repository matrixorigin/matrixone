-- Issue #35744: a recursive scan reuses the batches of the round before once
-- its member has read them. Joins above the scan, rounds of different sizes
-- and several members must still see every row of each round.
DROP TABLE IF EXISTS cte_35744_t;
DROP TABLE IF EXISTS cte_35744_s;
CREATE TABLE cte_35744_t(id INT PRIMARY KEY, v INT, pad VARCHAR(100));
INSERT INTO cte_35744_t SELECT result, result % 7, REPEAT('p', 50) FROM generate_series(1, 30000) g;
CREATE TABLE cte_35744_s(id INT PRIMARY KEY, v INT);
INSERT INTO cte_35744_s VALUES (1, 3), (2, 5), (3, 9);

-- Nested loop join, the recursive scan on either side.
WITH RECURSIVE x(id, k) AS (SELECT id, 1 FROM cte_35744_t UNION ALL SELECT x.id, x.k + 1 FROM x JOIN cte_35744_s s ON x.k < s.v WHERE x.k < 4) SELECT COUNT(*), SUM(id), SUM(k), MAX(k) FROM x;
WITH RECURSIVE x(id, k) AS (SELECT id, 1 FROM cte_35744_t UNION ALL SELECT x.id, x.k + 1 FROM cte_35744_s s JOIN x ON s.v > x.k WHERE x.k < 4) SELECT COUNT(*), SUM(id), SUM(k) FROM x;
-- Cross join.
WITH RECURSIVE x(id, k) AS (SELECT id, 1 FROM cte_35744_t UNION ALL SELECT x.id, x.k + 1 FROM x, cte_35744_s s WHERE x.k < 3 AND s.id <= 2) SELECT COUNT(*), SUM(id), SUM(k) FROM x;
-- Hash join, a small table against the recursive scan, and a self join to the base table.
WITH RECURSIVE x(id, k) AS (SELECT id, 1 FROM cte_35744_t UNION ALL SELECT x.id, x.k + 1 FROM cte_35744_s s JOIN x ON s.v = x.id % 7 WHERE x.k < 5) SELECT COUNT(*), SUM(id), SUM(k) FROM x;
WITH RECURSIVE x(id, k) AS (SELECT id, 1 FROM cte_35744_t UNION ALL SELECT x.id, x.k + 1 FROM x JOIN cte_35744_t t ON t.id = x.id + 1 WHERE x.k < 5) SELECT COUNT(*), SUM(id), SUM(k) FROM x;
-- One large round, then many small rounds.
WITH RECURSIVE x(id, k, pad) AS (SELECT id, 1, pad FROM cte_35744_t UNION ALL SELECT id, k + 1, pad FROM x WHERE k < 60 AND id <= 3) SELECT COUNT(*), SUM(id), SUM(k), MAX(k), MAX(pad) FROM x;
-- Rounds that shrink and then keep their size.
WITH RECURSIVE x(id, k) AS (SELECT id, 1 FROM cte_35744_t UNION ALL SELECT id, k + 1 FROM x WHERE k < 12 AND (k % 3 = 0 OR id <= 100)) SELECT COUNT(*), SUM(id), SUM(k), MAX(k) FROM x;
-- Several members, each with its own recursive scan.
WITH RECURSIVE x(id, k, pad) AS (SELECT id, 1, pad FROM cte_35744_t UNION ALL SELECT id, k + 1, pad FROM x WHERE k < 8 AND id % 3 = 0 UNION ALL SELECT id, k + 1, pad FROM x WHERE k < 8 AND id % 3 = 1 UNION ALL SELECT id, k + 2, pad FROM x WHERE k < 8 AND id % 3 = 2) SELECT COUNT(*), SUM(id), SUM(k), MAX(k) FROM x;
-- The rows themselves, not only aggregates.
WITH RECURSIVE x(id, k) AS (SELECT id, 1 FROM cte_35744_t WHERE id <= 2000 UNION ALL SELECT x.id, x.k + 1 FROM x JOIN cte_35744_s s ON x.k < s.v WHERE x.k < 3) SELECT id, k, COUNT(*) FROM x GROUP BY id, k ORDER BY id, k LIMIT 12 OFFSET 3000;

DROP TABLE cte_35744_t;
DROP TABLE cte_35744_s;
