-- #34127: a direct COUNT(*) > 0 filter only needs one qualifying row.
DROP DATABASE IF EXISTS scalar_count_witness_bvt;
CREATE DATABASE scalar_count_witness_bvt;
USE scalar_count_witness_bvt;
CREATE TABLE witnesses (k BIGINT NOT NULL PRIMARY KEY, v BIGINT NOT NULL, d BIGINT);
INSERT INTO witnesses SELECT g.result, g.result, CASE WHEN g.result%11=0 THEN NULL ELSE g.result%257 END FROM generate_series(1,8192) g;
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM witnesses WHERE k>4096)>0;
SELECT 42 AS answer WHERE EXISTS (SELECT 1 FROM witnesses WHERE k>4096 LIMIT 1);
-- @regex("loop join", true)
-- @regex("limit .*OutRows:1[^0-9]", true)
-- @regex("group ", false)
EXPLAIN PHYPLAN ANALYZE SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM witnesses WHERE k>4096)>0;
INSERT INTO witnesses SELECT g.result, g.result, CASE WHEN g.result%11=0 THEN NULL ELSE g.result%257 END FROM generate_series(8193,16384) g;
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM witnesses WHERE k>8192)>0;
SELECT 42 AS answer WHERE EXISTS (SELECT 1 FROM witnesses WHERE k>8192 LIMIT 1);
-- @regex("loop join", true)
-- @regex("limit .*OutRows:1[^0-9]", true)
-- @regex("group ", false)
EXPLAIN PHYPLAN ANALYZE SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM witnesses WHERE k>8192)>0;
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM witnesses WHERE k>16384)>0;
CREATE TABLE nullable_rows (d BIGINT);
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM nullable_rows WHERE d IS NULL)>0;
INSERT INTO nullable_rows VALUES (NULL), (NULL), (1);
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM nullable_rows WHERE d IS NULL)>0;
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM nullable_rows WHERE d>1)>0;
SELECT 42 AS answer WHERE (SELECT COUNT(d) FROM nullable_rows WHERE d IS NULL)>0;
SELECT 42 AS answer WHERE (SELECT COUNT(DISTINCT d) FROM nullable_rows WHERE d IS NULL)>0;
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM nullable_rows HAVING COUNT(*)>3)>0;
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM nullable_rows LIMIT 0)>0;
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM nullable_rows)>3;
SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM witnesses WHERE k+9223372036854775807>0)>0;
PREPARE witness_count FROM 'SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM witnesses WHERE k>?)>0';
SET @witness_threshold = 8192;
EXECUTE witness_count USING @witness_threshold;
SET @witness_threshold = 16384;
EXECUTE witness_count USING @witness_threshold;
SET @witness_threshold = 0;
EXECUTE witness_count USING @witness_threshold;
DEALLOCATE PREPARE witness_count;
PREPARE static_witness_count FROM 'SELECT 42 AS answer WHERE (SELECT COUNT(*) FROM nullable_rows WHERE d IS NULL)>0';
EXECUTE static_witness_count;
DELETE FROM nullable_rows WHERE d IS NULL;
EXECUTE static_witness_count;
INSERT INTO nullable_rows VALUES (NULL);
EXECUTE static_witness_count;
DEALLOCATE PREPARE static_witness_count;
DROP DATABASE scalar_count_witness_bvt;
