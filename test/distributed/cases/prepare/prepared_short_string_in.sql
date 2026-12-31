-- @case
-- @desc: A prepared short string IN list takes the members of each execution
-- @label:bvt
DROP DATABASE IF EXISTS prepared_short_string_in;
CREATE DATABASE prepared_short_string_in;
USE prepared_short_string_in;

-- Enough rows for a batch above the short-list threshold; every tenth is NULL.
CREATE TABLE t (id INT, code VARCHAR(20), pad CHAR(20));
INSERT INTO t SELECT result, IF(result % 10 = 0, NULL, CONCAT(result % 7, '-', result)), CONCAT(result % 7, '  ')
FROM generate_series(1, 700) g;

PREPARE short_in FROM 'SELECT COUNT(*), SUM(id) FROM t WHERE SUBSTRING(code, 1, 2) IN (?, ?, ?)';
PREPARE short_not_in FROM 'SELECT COUNT(*), SUM(id) FROM t WHERE SUBSTRING(code, 1, 2) NOT IN (?, ?, ?)';
PREPARE pad_in FROM 'SELECT COUNT(*), SUM(id) FROM t WHERE pad IN (?, ?, ?)';

SET @a = '1-', @b = '2-', @c = '9-';
EXECUTE short_in USING @a, @b, @c;
EXECUTE short_not_in USING @a, @b, @c;
SET @a = '3-', @b = '3-', @c = '4';
EXECUTE short_in USING @a, @b, @c;
EXECUTE short_not_in USING @a, @b, @c;
SET @c = NULL;
EXECUTE short_in USING @a, @b, @c;
EXECUTE short_not_in USING @a, @b, @c;
SET @a = '1', @b = '2', @c = 'a member longer than the others';
EXECUTE pad_in USING @a, @b, @c;
SET @c = '3';
EXECUTE pad_in USING @a, @b, @c;

DEALLOCATE PREPARE short_in;
DEALLOCATE PREPARE short_not_in;
DEALLOCATE PREPARE pad_in;
DROP DATABASE prepared_short_string_in;
