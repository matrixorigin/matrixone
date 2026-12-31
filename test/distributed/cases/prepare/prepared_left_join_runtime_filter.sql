DROP DATABASE IF EXISTS prepared_left_join_runtime_filter;
CREATE DATABASE prepared_left_join_runtime_filter;
USE prepared_left_join_runtime_filter;
CREATE TABLE a(i INT PRIMARY KEY, k INT, v INT);
CREATE TABLE b(j INT PRIMARY KEY, l INT);
CREATE TABLE c(m INT);
CREATE TABLE dest(i INT,j INT,m INT);
INSERT INTO a VALUES (1,1,0),(5,2,0);
INSERT INTO b VALUES (2,1),(9,2);
INSERT INTO c VALUES (5),(6),(9);

-- Reuse one statement across matched, unmatched, and recovered inputs.
PREPARE st FROM 'SELECT a.i,b.j,c.m FROM a LEFT JOIN b ON a.k=b.l AND b.j>? LEFT JOIN c ON b.j=c.m ORDER BY a.i';
SET @x=0;
EXECUTE st USING @x;
SET @x=3;
EXECUTE st USING @x;
SET @x=3;
EXECUTE st USING @x;
SET @x=0;
EXECUTE st USING @x;
SET @x=9;
EXECUTE st USING @x;
SET @x=3;
EXECUTE st USING @x;
DEALLOCATE PREPARE st;
SELECT a.i,b.j,c.m FROM a LEFT JOIN b ON a.k=b.l AND b.j>3 LEFT JOIN c ON b.j=c.m ORDER BY a.i;
PREPARE st FROM 'SELECT a.i,b.j,c.m FROM a LEFT JOIN b ON a.k=b.l AND b.j>? LEFT JOIN c ON b.j=c.m ORDER BY a.i';
SET @x=3;
EXECUTE st USING @x;
DEALLOCATE PREPARE st;

-- Check the joined column through an independent aggregate.
PREPARE st FROM 'SELECT COUNT(c.m) FROM a LEFT JOIN b ON a.k=b.l AND b.j>? LEFT JOIN c ON b.j=c.m';
SET @x=0;
EXECUTE st USING @x;
SET @x=3;
EXECUTE st USING @x;
SET @x=3;
EXECUTE st USING @x;
SET @x=0;
EXECUTE st USING @x;
SET @x=9;
EXECUTE st USING @x;
SET @x=3;
EXECUTE st USING @x;
DEALLOCATE PREPARE st;

-- INSERT SELECT reuses the same statement after rollback. A separate session reads the results.
PREPARE st FROM 'INSERT INTO dest SELECT a.i,b.j,c.m FROM a LEFT JOIN b ON a.k=b.l AND b.j>? LEFT JOIN c ON b.j=c.m WHERE c.m IS NULL';
BEGIN;
SET @x=0;
EXECUTE st USING @x;
SELECT ROW_COUNT();
ROLLBACK;
-- @session:id=1{
USE prepared_left_join_runtime_filter;
SELECT * FROM a ORDER BY i;
SELECT * FROM dest ORDER BY i;
-- @session}
BEGIN;
SET @x=3;
EXECUTE st USING @x;
SELECT ROW_COUNT();
COMMIT;
DEALLOCATE PREPARE st;
-- @session:id=1{
USE prepared_left_join_runtime_filter;
SELECT * FROM dest ORDER BY i;
-- @session}

-- UPDATE reuses the same statement after rollback. A separate session reads the results.
PREPARE st FROM 'UPDATE a LEFT JOIN b ON a.k=b.l AND b.j>? LEFT JOIN c ON b.j=c.m SET a.v=a.v+1 WHERE c.m IS NULL';
BEGIN;
SET @x=0;
EXECUTE st USING @x;
SELECT ROW_COUNT();
ROLLBACK;
-- @session:id=2{
USE prepared_left_join_runtime_filter;
SELECT * FROM a ORDER BY i;
-- @session}
BEGIN;
SET @x=3;
EXECUTE st USING @x;
SELECT ROW_COUNT();
COMMIT;
DEALLOCATE PREPARE st;
-- @session:id=2{
USE prepared_left_join_runtime_filter;
SELECT * FROM a ORDER BY i;
-- @session}
UPDATE a SET v=0 WHERE i=1;

-- DELETE reuses the same statement after rollback. A separate session reads the results.
PREPARE st FROM 'DELETE a FROM a LEFT JOIN b ON a.k=b.l AND b.j>? LEFT JOIN c ON b.j=c.m WHERE c.m IS NULL';
BEGIN;
SET @x=0;
EXECUTE st USING @x;
SELECT ROW_COUNT();
ROLLBACK;
-- @session:id=3{
USE prepared_left_join_runtime_filter;
SELECT * FROM a ORDER BY i;
-- @session}
BEGIN;
SET @x=3;
EXECUTE st USING @x;
SELECT ROW_COUNT();
COMMIT;
DEALLOCATE PREPARE st;
-- @session:id=3{
USE prepared_left_join_runtime_filter;
SELECT * FROM a ORDER BY i;
-- @session}

DROP DATABASE prepared_left_join_runtime_filter;
