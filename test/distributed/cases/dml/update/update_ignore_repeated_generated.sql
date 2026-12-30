-- #36761: repeated writable aliases and a distinct table share a DML source.
DROP DATABASE IF EXISTS update_ignore_repeated_generated;
CREATE DATABASE update_ignore_repeated_generated;
USE update_ignore_repeated_generated;
CREATE TABLE t (x INT, g INT AS (1) VIRTUAL);
CREATE TABLE j (v INT);
UPDATE IGNORE t a, t b, j SET a.x=2, b.x=2, j.v=3;
SELECT ROW_COUNT();
INSERT INTO t (x) VALUES (1);
INSERT INTO j VALUES (1);
UPDATE IGNORE t a, t b, j SET a.x=2, b.x=2, j.v=3;
-- Nonempty alias affected-row counting is a separate compatibility issue.
SELECT x,g FROM t;
SELECT v FROM j;

-- The final generated value consumes assignments from both aliases.
CREATE TABLE s (id INT PRIMARY KEY, u INT, v INT, g INT AS (u+v) STORED);
INSERT INTO s (id,u,v) VALUES (1,1,2);
UPDATE IGNORE j, s b, s a SET j.v=4, b.v=20, a.u=10 WHERE a.id=b.id;
SELECT id,u,v,g FROM s;
SELECT v FROM j;
DROP DATABASE update_ignore_repeated_generated;
