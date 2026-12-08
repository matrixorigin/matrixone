-- #34065 and #34064: scalar COUNT is always a witness; a nullable row is a witness only when present.
DROP USER IF EXISTS uncorrelated_exists_user;
DROP ROLE IF EXISTS uncorrelated_exists_reader;
DROP DATABASE IF EXISTS uncorrelated_exists_bvt;
CREATE DATABASE uncorrelated_exists_bvt;
USE uncorrelated_exists_bvt;
CREATE TABLE outer_rows (k BIGINT PRIMARY KEY);
CREATE TABLE witnesses (k BIGINT PRIMARY KEY, d BIGINT);
INSERT INTO outer_rows SELECT g.result FROM generate_series(1,8192) g;
INSERT INTO witnesses SELECT g.result, NULL FROM generate_series(1,8192) g;
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT COUNT(*) FROM witnesses);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses);
-- @regex("DataSource:.*outer_rows", true)
-- @regex("DataSource:.*witnesses", false)
-- @regex("hash build |loop join", false)
EXPLAIN PHYPLAN ANALYZE SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT COUNT(*) FROM witnesses);
-- @regex("loop join", true)
-- @regex("hash build .*InRows:1[^0-9]", true)
-- @regex("limit .*OutRows:1[^0-9]", true)
-- @regex("hash build .*InRows:[2-9]([^0-9]|$)|hash build .*InRows:[1-9][0-9]", false)
EXPLAIN PHYPLAN ANALYZE SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses);
INSERT INTO outer_rows SELECT g.result FROM generate_series(8193,16384) g;
INSERT INTO witnesses SELECT g.result, NULL FROM generate_series(8193,16384) g;
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT COUNT(*) FROM witnesses);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses);
-- @regex("DataSource:.*outer_rows", true)
-- @regex("DataSource:.*witnesses", false)
-- @regex("hash build |loop join", false)
EXPLAIN PHYPLAN ANALYZE SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT COUNT(*) FROM witnesses);
-- @regex("loop join", true)
-- @regex("hash build .*InRows:1[^0-9]", true)
-- @regex("limit .*OutRows:1[^0-9]", true)
-- @regex("hash build .*InRows:[2-9]([^0-9]|$)|hash build .*InRows:[1-9][0-9]", false)
EXPLAIN PHYPLAN ANALYZE SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses LIMIT 0);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses ORDER BY k LIMIT 5 OFFSET 16383);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses ORDER BY k LIMIT 5 OFFSET 16384);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses w WHERE w.k=o.k AND w.k=8192);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE NOT EXISTS (SELECT COUNT(*) FROM witnesses);
PREPARE scalar_count_exists FROM 'SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT COUNT(*) FROM witnesses)';
PREPARE witness_exists FROM 'SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT d FROM witnesses)';
EXECUTE scalar_count_exists;
EXECUTE witness_exists;
DELETE FROM witnesses;
EXECUTE scalar_count_exists;
EXECUTE witness_exists;
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT COUNT(*) FROM witnesses HAVING COUNT(*) > 0);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT COUNT(*) FROM witnesses LIMIT 0);
SELECT COUNT(*) AS n, SUM(o.k) AS s FROM outer_rows o WHERE EXISTS (SELECT COUNT(*) FROM witnesses GROUP BY d);
INSERT INTO witnesses VALUES (1,NULL);
EXECUTE witness_exists;
DELETE FROM outer_rows;
EXECUTE scalar_count_exists;
EXECUTE witness_exists;
DEALLOCATE PREPARE scalar_count_exists;
DEALLOCATE PREPARE witness_exists;
CREATE ROLE uncorrelated_exists_reader;
CREATE USER uncorrelated_exists_user IDENTIFIED BY '111' DEFAULT ROLE uncorrelated_exists_reader;
GRANT CONNECT ON ACCOUNT * TO uncorrelated_exists_reader;
GRANT SELECT ON TABLE uncorrelated_exists_bvt.outer_rows TO uncorrelated_exists_reader;
-- @session:id=1&user=uncorrelated_exists_user&password=111
USE uncorrelated_exists_bvt;
SELECT COUNT(*) FROM outer_rows WHERE EXISTS (SELECT COUNT(*) FROM witnesses);
-- @session
DROP USER uncorrelated_exists_user;
DROP ROLE uncorrelated_exists_reader;
DROP DATABASE uncorrelated_exists_bvt;
