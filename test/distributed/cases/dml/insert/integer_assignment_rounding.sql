DROP DATABASE IF EXISTS integer_assignment_rounding;
CREATE DATABASE integer_assignment_rounding;
USE integer_assignment_rounding;
CREATE TABLE dst(id INT PRIMARY KEY, v BIGINT);
-- Exact literals round half away from zero; approximate literals round ties to even.
INSERT INTO dst VALUES (1,2.5),(2,-2.5),(3,3.5),(4,-3.5);
SELECT * FROM dst ORDER BY id;
INSERT INTO dst VALUES (1,2.5E0),(2,-2.5E0),(3,3.5E0),(4,-3.5E0)
ON DUPLICATE KEY UPDATE v=VALUES(v);
SELECT * FROM dst ORDER BY id;
-- Parameter source types survive SQL text transport and repeated execution.
PREPARE p FROM 'INSERT INTO dst VALUES (5,?)';
SET @v=2.5;
EXECUTE p USING @v;
SELECT v FROM dst WHERE id=5;
DELETE FROM dst WHERE id=5;
SET @v=CAST(2.5 AS DOUBLE);
EXECUTE p USING @v;
SELECT v FROM dst WHERE id=5;
DELETE FROM dst WHERE id=5;
SET @v=CAST(-2.5 AS DECIMAL(5,1));
EXECUTE p USING @v;
SELECT v FROM dst WHERE id=5;
DELETE FROM dst WHERE id=5;
SET @v=7;
EXECUTE p USING @v;
SELECT v FROM dst WHERE id=5;
DEALLOCATE PREPARE p;
-- Existing typed assignments and explicit CAST remain independent controls.
INSERT INTO dst SELECT 6,CAST(2.5 AS DECIMAL(5,1));
UPDATE dst SET v=CAST(-2.5 AS DOUBLE) WHERE id=6;
SELECT v FROM dst WHERE id=6;
SELECT CAST(2.5 AS SIGNED),CAST(-2.5 AS SIGNED),CAST(2.5E0 AS SIGNED),CAST(-2.5E0 AS SIGNED);
-- Exact unsigned assignments round before destination range checks.
CREATE TABLE unsigned_dst(v BIGINT UNSIGNED);
INSERT INTO unsigned_dst VALUES (2.5),(CAST(2.5 AS DECIMAL(30,1))),(CAST(2.5 AS DECIMAL(65,1)));
SELECT v FROM unsigned_dst ORDER BY v;
CREATE TABLE tiny_unsigned_dst(v TINYINT UNSIGNED);
INSERT INTO tiny_unsigned_dst VALUES (2.5),(255.5);
SELECT COUNT(*) FROM tiny_unsigned_dst;
-- No-key ODKU uses the legacy VALUES binder; parentheses must not change types.
CREATE TABLE no_key_dst(v BIGINT);
INSERT INTO no_key_dst VALUES ((2.5)),((-2.5)) ON DUPLICATE KEY UPDATE v=VALUES(v);
SELECT v FROM no_key_dst ORDER BY v;
-- Temporal values round in the calendar/clock domain before packing (issue #33593).
CREATE TABLE temporal_dst(id INT PRIMARY KEY, a BIGINT);
INSERT INTO temporal_dst VALUES (1,CAST('2024-01-02 03:04:05.400' AS DATETIME(3))),(2,CAST('2024-01-02 03:04:05.500' AS DATETIME(3))),(3,CAST('12:34:56.500' AS TIME(3))),(4,CAST('2024-01-02 03:04:05.000' AS DATETIME(3)));
SELECT id,a FROM temporal_dst ORDER BY id;
CREATE TABLE temporal_generated(id INT PRIMARY KEY, x DATETIME(3), g BIGINT GENERATED ALWAYS AS(x) STORED);
INSERT INTO temporal_generated(id,x) VALUES (1,'2024-01-02 03:04:05.400'),(2,'2024-01-02 03:04:05.500');
SELECT id,x,g FROM temporal_generated ORDER BY id;
SELECT CAST(CAST('2024-01-02 03:04:05.500' AS DATETIME(3)) AS SIGNED) AS dt,CAST(CAST('12:34:56.500' AS TIME(3)) AS SIGNED) AS tm;
INSERT INTO temporal_dst SELECT id+4,x FROM temporal_generated;
UPDATE temporal_dst SET a=CAST('-12:34:59.500' AS TIME(3)) WHERE id=5;
UPDATE temporal_generated SET x='2024-01-02 03:04:59.500' WHERE id=1;
INSERT IGNORE INTO temporal_dst VALUES (7,CAST('12:34:59.500' AS TIME(3))),(8,CAST(NULL AS TIME(3)));
SELECT id,a FROM temporal_dst WHERE id>=5 ORDER BY id;
SELECT id,g FROM temporal_generated ORDER BY id;
SET @saved_time_zone = @@time_zone;
SET time_zone = '+00:00';
CREATE TABLE temporal_timestamp_generated(id INT PRIMARY KEY, ts TIMESTAMP(3), v BIGINT AS (CAST(ts AS DATETIME(3))) VIRTUAL, s BIGINT AS (CAST(ts AS DATETIME(3))) STORED);
INSERT INTO temporal_timestamp_generated(id,ts) VALUES (1,'2024-01-02 03:04:05.500');
SELECT id,v,s,CAST(CAST(ts AS DATETIME(3)) AS SIGNED) AS explicit_cast FROM temporal_timestamp_generated ORDER BY id;
SET time_zone = '+01:00';
SELECT id,v,s,CAST(CAST(ts AS DATETIME(3)) AS SIGNED) AS explicit_cast FROM temporal_timestamp_generated ORDER BY id;
SET time_zone = @saved_time_zone;
DROP DATABASE integer_assignment_rounding;
