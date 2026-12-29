-- @suit

-- @case
-- @desc: multi-target UPDATE uses independent physical-row selection
-- @label: bvt

DROP TABLE IF EXISTS multi_update_target_a;
DROP TABLE IF EXISTS multi_update_target_b;

CREATE TABLE multi_update_target_a (
    id INT PRIMARY KEY,
    grp INT,
    x INT,
    y INT,
    UNIQUE KEY ux_a (id, x),
    KEY iy_a (y)
);

CREATE TABLE multi_update_target_b (
    id INT PRIMARY KEY,
    grp INT,
    x INT,
    y INT,
    UNIQUE KEY ux_b (id, x),
    KEY iy_b (y)
);

INSERT INTO multi_update_target_a VALUES
    (1, 1, 0, 0),
    (2, 1, 0, 0),
    (3, 2, 0, 0);

INSERT INTO multi_update_target_b VALUES
    (10, 1, 0, 0),
    (20, 1, 0, 0),
    (30, 3, 0, 0);

UPDATE multi_update_target_a a
JOIN multi_update_target_b b ON a.grp = b.grp
SET
    a.x = b.id,
    a.y = b.id,
    b.x = a.id,
    b.y = a.id;

SELECT COUNT(*) FROM multi_update_target_a WHERE x <> y;
SELECT COUNT(*) FROM multi_update_target_b WHERE x <> y;
SELECT COUNT(*) FROM multi_update_target_a WHERE grp = 1 AND x = 0;
SELECT COUNT(*) FROM multi_update_target_b WHERE grp = 1 AND x = 0;

UPDATE multi_update_target_a a
LEFT JOIN multi_update_target_b b ON a.grp = b.grp
SET
    a.x = 7,
    b.x = 9;

UPDATE multi_update_target_a a
RIGHT JOIN multi_update_target_b b ON a.grp = b.grp
SET
    a.y = 11,
    b.y = 13;

SELECT id, x, y FROM multi_update_target_a ORDER BY id;
SELECT id, x, y FROM multi_update_target_b ORDER BY id;

-- #36768: group 2 has no b row. Only a.x is assigned there, so its two lookup rows are harmless.
CREATE TABLE multi_update_lookup (grp INT, v BIGINT);
INSERT INTO multi_update_lookup VALUES (1, 41), (2, 51), (2, 52);
UPDATE multi_update_target_a a
LEFT JOIN multi_update_target_b b ON a.grp = b.grp
SET a.x = a.x + 10,
    b.y = (SELECT v FROM multi_update_lookup l WHERE l.grp = a.grp);
SELECT id, x, y FROM multi_update_target_a ORDER BY id;
SELECT id, x, y FROM multi_update_target_b ORDER BY id;

-- The same lookup must raise 1242 once b has a target in group 2. Neither table may change.
UPDATE multi_update_target_b SET grp = 2 WHERE id = 30;
UPDATE multi_update_target_a a
LEFT JOIN multi_update_target_b b ON a.grp = b.grp
SET a.x = a.x + 10,
    b.y = (SELECT v FROM multi_update_lookup l WHERE l.grp = a.grp);
SELECT id, x, y FROM multi_update_target_a ORDER BY id;
SELECT id, x, y FROM multi_update_target_b ORDER BY id;

-- A skipped CASE branch also must not check scalar cardinality.
UPDATE multi_update_target_a a
JOIN multi_update_target_b b ON a.grp = b.grp
SET b.y = CASE WHEN a.grp = 1 THEN (SELECT v FROM multi_update_lookup l WHERE l.grp = a.grp) ELSE 61 END;
SELECT id, x, y FROM multi_update_target_b ORDER BY id;

-- A throwing EXISTS filter must run only when the assignment is needed.
UPDATE multi_update_lookup SET v = -9223372036854775808 WHERE grp = 2;
UPDATE multi_update_target_a a
LEFT JOIN multi_update_target_b b ON a.grp = b.grp AND b.id <> 30
SET a.y = a.y + 1,
    b.y = IF(EXISTS (SELECT 1 FROM multi_update_lookup l WHERE l.grp = a.grp AND ABS(l.v) > 0), 1, 0)
WHERE a.grp = 2;
UPDATE multi_update_target_a a
LEFT JOIN multi_update_target_b b ON a.grp = b.grp
SET a.y = a.y + 1,
    b.y = IF(EXISTS (SELECT 1 FROM multi_update_lookup l WHERE l.grp = a.grp AND ABS(l.v) > 0), 1, 0)
WHERE a.grp = 2;
SELECT a.y AS ay, b.y AS by_value FROM multi_update_target_a a JOIN multi_update_target_b b ON a.grp = b.grp WHERE a.grp = 2;
DROP TABLE multi_update_lookup;

-- The implicit comparison cast must run only for a selected b row.
CREATE TABLE multi_update_comparison (
    v VARCHAR(16), j JSON,
    ci_label ENUM('Red','Green') COLLATE utf8mb4_general_ci,
    bin_label ENUM('Red','Green') COLLATE utf8mb4_bin
);
INSERT INTO multi_update_comparison VALUES ('abc', '2', 'Red', 'Red');
UPDATE multi_update_target_a a
LEFT JOIN multi_update_target_b b ON a.grp = b.grp AND b.id <> 30
SET a.y = a.y + 1,
    b.y = IF(a.grp IN (SELECT v FROM multi_update_comparison), 1, 0)
WHERE a.grp = 2;
UPDATE multi_update_target_a a
LEFT JOIN multi_update_target_b b ON a.grp = b.grp
SET a.y = a.y + 2,
    b.y = IF(a.grp IN (SELECT v FROM multi_update_comparison), 1, 0)
WHERE a.grp = 2;
SELECT a.y AS ay, b.y AS by_value FROM multi_update_target_a a JOIN multi_update_target_b b ON a.grp = b.grp WHERE a.grp = 2;
UPDATE multi_update_comparison SET v = '2';
UPDATE multi_update_target_a a
LEFT JOIN multi_update_target_b b ON a.grp = b.grp
SET a.y = a.y + 3,
    b.y = IF(a.grp IN (SELECT v FROM multi_update_comparison), 1, 0)
WHERE a.grp = 2;
SELECT a.y AS ay, b.y AS by_value FROM multi_update_target_a a JOIN multi_update_target_b b ON a.grp = b.grp WHERE a.grp = 2;

-- BOOL = JSON compares true to a nonzero JSON number without an explicit cast.
CREATE TABLE multi_update_probe (flag BOOL, y INT, code CHAR(4));
INSERT INTO multi_update_probe VALUES (TRUE, 0, 'keep');
UPDATE multi_update_probe p
JOIN multi_update_target_b b ON b.id = 30
SET p.y = 9,
    b.y = IF(p.flag IN (SELECT j FROM multi_update_comparison), 2, 0);
SELECT p.y AS py, b.y AS by_value FROM multi_update_probe p JOIN multi_update_target_b b ON b.id = 30;

-- Only the general-ci ENUM label matches RED when SET uses a dependent comparison.
UPDATE multi_update_probe p
JOIN multi_update_target_b b ON b.id = 30
SET p.y = IF('RED' IN (SELECT ci_label FROM multi_update_comparison), 1, 0),
    b.y = IF('RED' IN (SELECT bin_label FROM multi_update_comparison), 1, 0);
SELECT p.y AS py, b.y AS by_value FROM multi_update_probe p JOIN multi_update_target_b b ON b.id = 30;

-- Explicit COLLATE must preserve the comparison slot types and the packed CHAR in the write.
UPDATE multi_update_probe p
JOIN multi_update_target_b b ON b.id = 30
SET p.y = IF('Red' COLLATE utf8mb4_bin IN (SELECT bin_label FROM multi_update_comparison), 2, 0),
    b.y = b.y + 1;
SELECT p.y AS py, b.y AS by_value FROM multi_update_probe p JOIN multi_update_target_b b ON b.id = 30 WHERE p.code = 'keep';
DROP TABLE multi_update_probe;
DROP TABLE multi_update_comparison;

DROP TABLE multi_update_target_a;
DROP TABLE multi_update_target_b;

DROP TABLE IF EXISTS multi_update_alias_target;
CREATE TABLE multi_update_alias_target (
    id INT PRIMARY KEY,
    x INT,
    y INT,
    z INT
);
INSERT INTO multi_update_alias_target VALUES (1, 0, 0, 0), (2, 0, 0, 0);

UPDATE multi_update_alias_target a
JOIN multi_update_alias_target b ON a.id = b.id
SET
    a.x = 1,
    b.y = 2;

SELECT ROW_COUNT();
SELECT id, x, y FROM multi_update_alias_target ORDER BY id;

UPDATE multi_update_alias_target a
JOIN multi_update_alias_target b ON a.id = 1 AND b.id = 1
SET
    a.x = 3,
    b.y = 4;

SELECT id, x, y FROM multi_update_alias_target ORDER BY id;

UPDATE multi_update_alias_target SET x = 0, y = 0;
UPDATE multi_update_alias_target a
JOIN multi_update_alias_target b ON a.id <> b.id
SET
    a.x = 1,
    b.y = 2;

SELECT ROW_COUNT();
SELECT id, x, y FROM multi_update_alias_target ORDER BY id;

CREATE TABLE multi_update_alias_source (
    target_id INT,
    source_x INT,
    source_y INT
);
INSERT INTO multi_update_alias_source VALUES
    (1, NULL, 1),
    (1, 2, 2),
    (2, NULL, 1),
    (2, 2, 2);

UPDATE multi_update_alias_target SET x = 0, y = 0;
UPDATE multi_update_alias_target a
JOIN multi_update_alias_target b ON a.id = b.id
JOIN multi_update_alias_source s ON s.target_id = a.id
SET
    a.x = s.source_x,
    a.y = s.source_y,
    b.z = b.z;

SELECT COUNT(*) AS mixed_source_rows
FROM multi_update_alias_target
WHERE NOT ((x IS NULL AND y = 1) OR (x = 2 AND y = 2));

CREATE TABLE multi_update_third_target (
    id INT PRIMARY KEY,
    z INT
);
INSERT INTO multi_update_third_target VALUES (1, 0), (2, 0);

UPDATE multi_update_alias_target SET x = 0, y = 0;
UPDATE multi_update_alias_target a
JOIN multi_update_alias_target b ON a.id <> b.id
JOIN multi_update_third_target u ON u.id = a.id
SET
    a.x = 1,
    b.y = 2,
    u.z = 3;

SELECT ROW_COUNT();
SELECT id, x, y FROM multi_update_alias_target ORDER BY id;
SELECT id, z FROM multi_update_third_target ORDER BY id;

DROP TABLE multi_update_third_target;
DROP TABLE multi_update_alias_source;
DROP TABLE multi_update_alias_target;

DROP TABLE IF EXISTS multi_update_three_alias;
CREATE TABLE multi_update_three_alias (
    id INT PRIMARY KEY,
    x INT,
    y INT
);
INSERT INTO multi_update_three_alias VALUES (1, 0, 0), (2, 0, 0), (3, 0, 0);
UPDATE multi_update_three_alias a
JOIN multi_update_three_alias b ON a.id = 1 AND b.id = 2
JOIN multi_update_three_alias c ON c.id = 3
SET
    a.x = 1,
    b.y = 2,
    c.x = 3;
SELECT ROW_COUNT();
SELECT * FROM multi_update_three_alias ORDER BY id;
DROP TABLE multi_update_three_alias;

DROP DATABASE IF EXISTS multi_update_db_a;
DROP DATABASE IF EXISTS multi_update_db_b;
CREATE DATABASE multi_update_db_a;
CREATE DATABASE multi_update_db_b;
CREATE TABLE multi_update_db_a.t (id INT PRIMARY KEY, v INT);
CREATE TABLE multi_update_db_b.t (id INT PRIMARY KEY, v INT);
INSERT INTO multi_update_db_a.t VALUES (1, 10);
INSERT INTO multi_update_db_b.t VALUES (1, 20);
UPDATE multi_update_db_a.t a
JOIN multi_update_db_b.t b ON a.id = b.id
SET
    a.v = 11,
    b.v = 21;
SELECT * FROM multi_update_db_a.t;
SELECT * FROM multi_update_db_b.t;
DROP DATABASE multi_update_db_a;
DROP DATABASE multi_update_db_b;

DROP TABLE IF EXISTS multi_update_ignore_a;
DROP TABLE IF EXISTS multi_update_ignore_b;
CREATE TABLE multi_update_ignore_a (
    id INT PRIMARY KEY,
    u INT UNIQUE
);
CREATE TABLE multi_update_ignore_b (
    id INT PRIMARY KEY,
    v INT
);
INSERT INTO multi_update_ignore_a VALUES (1, 1), (2, 2);
INSERT INTO multi_update_ignore_b VALUES (1, 0);
UPDATE IGNORE multi_update_ignore_a a
JOIN multi_update_ignore_b b ON a.id = b.id
SET
    a.u = 2,
    b.v = 9;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_a ORDER BY id;
SELECT * FROM multi_update_ignore_b ORDER BY id;
DROP TABLE multi_update_ignore_a;
DROP TABLE multi_update_ignore_b;

DROP TABLE IF EXISTS multi_update_ignore_alias;
CREATE TABLE multi_update_ignore_alias (
    id INT PRIMARY KEY,
    u INT UNIQUE,
    x INT,
    y INT
);
INSERT INTO multi_update_ignore_alias VALUES (1, 1, 0, 0), (2, 2, 0, 0);
UPDATE IGNORE multi_update_ignore_alias a
JOIN multi_update_ignore_alias b ON a.id = b.id
SET
    a.u = a.u + 1,
    b.x = 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_alias ORDER BY id;

TRUNCATE TABLE multi_update_ignore_alias;
INSERT INTO multi_update_ignore_alias VALUES (1, 1, 0, 0), (2, 2, 0, 0);
UPDATE IGNORE multi_update_ignore_alias a
JOIN multi_update_ignore_alias b ON a.id = b.id
SET
    a.x = 1,
    b.u = b.u + 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_alias ORDER BY id;

TRUNCATE TABLE multi_update_ignore_alias;
INSERT INTO multi_update_ignore_alias VALUES (1, 1, 0, 0), (2, 2, 0, 0);
UPDATE IGNORE multi_update_ignore_alias a
JOIN multi_update_ignore_alias b ON a.id = b.id
JOIN multi_update_ignore_alias c ON b.id = c.id
SET
    a.u = a.u + 1,
    b.x = 1,
    c.y = 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_alias ORDER BY id;

TRUNCATE TABLE multi_update_ignore_alias;
INSERT INTO multi_update_ignore_alias VALUES (1, 1, 0, 0), (2, 2, 0, 0);
PREPARE multi_update_ignore_stmt FROM
    'UPDATE IGNORE multi_update_ignore_alias a JOIN multi_update_ignore_alias b ON a.id = b.id SET a.u = a.u + 1, b.x = ?';
SET @multi_update_ignore_x = 1;
EXECUTE multi_update_ignore_stmt USING @multi_update_ignore_x;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_alias ORDER BY id;
DEALLOCATE PREPARE multi_update_ignore_stmt;
DROP TABLE multi_update_ignore_alias;

DROP TABLE IF EXISTS multi_update_ignore_composite;
CREATE TABLE multi_update_ignore_composite (
    id INT PRIMARY KEY,
    u INT,
    v INT,
    w INT,
    UNIQUE KEY uk_uv_w (u, v, w)
);
INSERT INTO multi_update_ignore_composite VALUES (1, 1, 1, 1), (2, 2, 2, 1);
UPDATE IGNORE multi_update_ignore_composite a
JOIN multi_update_ignore_composite b ON a.id = b.id
SET
    a.u = 2,
    b.v = 2
WHERE a.id = 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_composite ORDER BY id;

TRUNCATE TABLE multi_update_ignore_composite;
INSERT INTO multi_update_ignore_composite VALUES (1, 1, 1, 1), (2, 2, 1, 1);
UPDATE IGNORE multi_update_ignore_composite a
JOIN multi_update_ignore_composite b ON a.id = b.id
SET
    a.u = 2,
    b.v = 2
WHERE a.id = 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_composite ORDER BY id;

TRUNCATE TABLE multi_update_ignore_composite;
INSERT INTO multi_update_ignore_composite VALUES
    (1, 1, 1, 1),
    (2, 2, 1, 1),
    (3, 2, 2, 1);
UPDATE IGNORE multi_update_ignore_composite a
JOIN multi_update_ignore_composite b ON a.id = b.id
SET
    a.u = 2,
    b.v = 2
WHERE a.id = 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_composite ORDER BY id;

TRUNCATE TABLE multi_update_ignore_composite;
INSERT INTO multi_update_ignore_composite VALUES (1, 1, 1, 1), (2, 2, 2, 2);
UPDATE IGNORE multi_update_ignore_composite a
JOIN multi_update_ignore_composite b ON a.id = b.id
JOIN multi_update_ignore_composite c ON b.id = c.id
SET
    a.u = 2,
    b.v = 2,
    c.w = 2
WHERE a.id = 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_composite ORDER BY id;

TRUNCATE TABLE multi_update_ignore_composite;
INSERT INTO multi_update_ignore_composite VALUES (1, 1, 1, 1), (2, 2, 2, 1);
PREPARE multi_update_ignore_composite_stmt FROM
    'UPDATE IGNORE multi_update_ignore_composite a JOIN multi_update_ignore_composite b ON a.id = b.id SET a.u = ?, b.v = ? WHERE a.id = 1';
SET @multi_update_ignore_u = 2;
SET @multi_update_ignore_v = 2;
EXECUTE multi_update_ignore_composite_stmt USING @multi_update_ignore_u, @multi_update_ignore_v;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_composite ORDER BY id;
DEALLOCATE PREPARE multi_update_ignore_composite_stmt;
DROP TABLE multi_update_ignore_composite;

DROP TABLE IF EXISTS multi_update_ignore_generated;
CREATE TABLE multi_update_ignore_generated (
    id INT PRIMARY KEY,
    u INT,
    v INT,
    x INT,
    gv INT GENERATED ALWAYS AS (u + v) STORED,
    UNIQUE KEY uk_gv (gv)
);
INSERT INTO multi_update_ignore_generated (id, u, v, x) VALUES
    (1, 1, 1, 0),
    (2, 2, 2, 0);
UPDATE IGNORE multi_update_ignore_generated a
JOIN multi_update_ignore_generated b ON a.id = b.id
SET
    a.u = 10,
    b.x = 1
WHERE a.id = 1;
SELECT ROW_COUNT();
SELECT id, u, v, x, gv FROM multi_update_ignore_generated ORDER BY id;

TRUNCATE TABLE multi_update_ignore_generated;
INSERT INTO multi_update_ignore_generated (id, u, v, x) VALUES
    (1, 1, 1, 0),
    (2, 2, 2, 0);
UPDATE IGNORE multi_update_ignore_generated a
JOIN multi_update_ignore_generated b ON a.id = b.id
SET
    b.v = 20,
    a.u = 10
WHERE a.id = 1;
SELECT ROW_COUNT();
SELECT id, u, v, x, gv FROM multi_update_ignore_generated ORDER BY id;

TRUNCATE TABLE multi_update_ignore_generated;
INSERT INTO multi_update_ignore_generated (id, u, v, x) VALUES
    (1, 1, 1, 0),
    (2, 2, 2, 0);
UPDATE IGNORE multi_update_ignore_generated a
JOIN multi_update_ignore_generated b ON a.id = b.id
SET
    a.u = 2,
    b.v = 2
WHERE a.id = 1;
SELECT ROW_COUNT();
SELECT id, u, v, x, gv FROM multi_update_ignore_generated ORDER BY id;
DROP TABLE multi_update_ignore_generated;

DROP TABLE IF EXISTS multi_update_ignore_mixed_repeated;
DROP TABLE IF EXISTS multi_update_ignore_mixed_singleton;
CREATE TABLE multi_update_ignore_mixed_repeated (
    id INT PRIMARY KEY,
    u INT UNIQUE,
    x INT,
    y INT
);
CREATE TABLE multi_update_ignore_mixed_singleton (id INT PRIMARY KEY, v INT);
INSERT INTO multi_update_ignore_mixed_repeated VALUES (1, 1, 0, 0), (2, 2, 0, 0);
INSERT INTO multi_update_ignore_mixed_singleton VALUES (1, 0), (2, 0);
UPDATE IGNORE multi_update_ignore_mixed_repeated a
JOIN multi_update_ignore_mixed_repeated b ON a.id = b.id
JOIN multi_update_ignore_mixed_singleton c ON c.id = a.id
SET
    a.u = a.u + 1,
    b.x = b.x + 1,
    c.v = c.v + 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_mixed_repeated ORDER BY id;
SELECT * FROM multi_update_ignore_mixed_singleton ORDER BY id;

TRUNCATE TABLE multi_update_ignore_mixed_repeated;
TRUNCATE TABLE multi_update_ignore_mixed_singleton;
INSERT INTO multi_update_ignore_mixed_repeated VALUES (1, 1, 0, 0), (2, 2, 0, 0);
INSERT INTO multi_update_ignore_mixed_singleton VALUES (1, 0), (2, 0);
UPDATE IGNORE multi_update_ignore_mixed_repeated a
JOIN multi_update_ignore_mixed_repeated b ON a.id = b.id
JOIN multi_update_ignore_mixed_singleton c ON c.id = a.id
SET
    a.x = a.x + 1,
    b.u = b.u + 1,
    c.v = c.v + 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_mixed_repeated ORDER BY id;
SELECT * FROM multi_update_ignore_mixed_singleton ORDER BY id;

TRUNCATE TABLE multi_update_ignore_mixed_repeated;
TRUNCATE TABLE multi_update_ignore_mixed_singleton;
INSERT INTO multi_update_ignore_mixed_repeated VALUES (1, 1, 0, 0), (2, 2, 0, 0);
INSERT INTO multi_update_ignore_mixed_singleton VALUES (1, 0), (2, 0);
UPDATE IGNORE multi_update_ignore_mixed_repeated a
JOIN multi_update_ignore_mixed_repeated b ON a.id = b.id
JOIN multi_update_ignore_mixed_repeated c ON b.id = c.id
JOIN multi_update_ignore_mixed_singleton d ON d.id = a.id
SET
    a.u = a.u + 1,
    b.x = b.x + 1,
    c.y = c.y + 1,
    d.v = d.v + 1;
SELECT ROW_COUNT();
SELECT * FROM multi_update_ignore_mixed_repeated ORDER BY id;
SELECT * FROM multi_update_ignore_mixed_singleton ORDER BY id;
DROP TABLE multi_update_ignore_mixed_repeated;
DROP TABLE multi_update_ignore_mixed_singleton;

DROP TABLE IF EXISTS multi_update_auto_a;
DROP TABLE IF EXISTS multi_update_auto_b;
CREATE TABLE multi_update_auto_a (
    id INT PRIMARY KEY,
    seq INT AUTO_INCREMENT
);
CREATE TABLE multi_update_auto_b (
    id INT PRIMARY KEY,
    seq INT AUTO_INCREMENT
);
INSERT INTO multi_update_auto_a (id) VALUES (1);
INSERT INTO multi_update_auto_b (id) VALUES (1);
UPDATE multi_update_auto_a a
JOIN multi_update_auto_b b ON a.id = b.id
SET
    a.seq = DEFAULT,
    b.seq = DEFAULT;
SELECT * FROM multi_update_auto_a;
SELECT * FROM multi_update_auto_b;
DROP TABLE multi_update_auto_a;
DROP TABLE multi_update_auto_b;

DROP TABLE IF EXISTS multi_update_partition_target;
DROP TABLE IF EXISTS multi_update_plain_target;
CREATE TABLE multi_update_partition_target (
    id INT PRIMARY KEY,
    x INT,
    y INT
) PARTITION BY RANGE (id) (
    PARTITION p0 VALUES LESS THAN (2),
    PARTITION p1 VALUES LESS THAN (MAXVALUE)
);
CREATE TABLE multi_update_plain_target (
    id INT PRIMARY KEY,
    x INT
);
INSERT INTO multi_update_partition_target VALUES (1, 0, 0), (2, 0, 0);
INSERT INTO multi_update_plain_target VALUES (1, 0), (2, 0);

UPDATE multi_update_partition_target p
JOIN multi_update_plain_target n ON p.id = n.id
SET
    p.x = p.x + 1,
    n.x = n.x + 2;

SELECT id, x FROM multi_update_partition_target ORDER BY id;
SELECT id, x FROM multi_update_plain_target ORDER BY id;

UPDATE multi_update_plain_target n
JOIN multi_update_partition_target p ON n.id = p.id
SET
    n.x = n.x + 2,
    p.x = p.x + 1;

SELECT id, x FROM multi_update_partition_target ORDER BY id;
SELECT id, x FROM multi_update_plain_target ORDER BY id;

UPDATE multi_update_partition_target p
JOIN multi_update_plain_target n ON p.id = n.id
SET
    p.id = p.id + 10,
    n.x = 9
WHERE p.id = 1;

SELECT ROW_COUNT();
SELECT id, x FROM multi_update_partition_target ORDER BY id;
SELECT id, x FROM multi_update_plain_target ORDER BY id;

UPDATE multi_update_partition_target a
JOIN multi_update_partition_target b ON a.id = b.id
SET
    a.x = 7,
    b.y = 8;

SELECT ROW_COUNT();
SELECT id, x, y FROM multi_update_partition_target ORDER BY id;

DROP TABLE multi_update_partition_target;
DROP TABLE multi_update_plain_target;

DROP TABLE IF EXISTS multi_update_on_update;
CREATE TABLE multi_update_on_update (
    id INT PRIMARY KEY,
    x INT,
    y INT,
    updated_at TIMESTAMP DEFAULT '2000-01-01 00:00:00' ON UPDATE CURRENT_TIMESTAMP,
    KEY idx_updated_at (updated_at)
);
INSERT INTO multi_update_on_update (id, x, y) VALUES (1, 0, 0), (2, 0, 0);
UPDATE multi_update_on_update a
JOIN multi_update_on_update b ON a.id = b.id
SET
    a.x = 1,
    b.y = 2;
SELECT id, x, y FROM multi_update_on_update ORDER BY id;
SELECT COUNT(*) FROM multi_update_on_update WHERE updated_at = '2000-01-01 00:00:00';
SELECT COUNT(*) FROM multi_update_on_update WHERE updated_at IS NULL;
SELECT COUNT(*) FROM multi_update_on_update FORCE INDEX (idx_updated_at) WHERE updated_at IS NULL;
DROP TABLE multi_update_on_update;

DROP TABLE IF EXISTS multi_update_master_target;
DROP TABLE IF EXISTS multi_update_master_plain;
CREATE TABLE multi_update_master_target (
    id VARCHAR(30) PRIMARY KEY,
    a VARCHAR(30),
    b VARCHAR(30),
    c INT
);
CREATE INDEX idx_multi_update_master USING MASTER ON multi_update_master_target(a, b);
CREATE TABLE multi_update_master_plain (
    id VARCHAR(30) PRIMARY KEY,
    v VARCHAR(30)
);
INSERT INTO multi_update_master_target VALUES ('1', 'old', 'value', 0);
INSERT INTO multi_update_master_plain VALUES ('1', 'old');
UPDATE multi_update_master_target m1
JOIN multi_update_master_target m2 ON m1.id = m2.id
JOIN multi_update_master_plain p ON m1.id = p.id
SET
    m1.a = 'changed',
    m2.c = 1,
    p.v = 'z';
SELECT * FROM multi_update_master_target WHERE a = 'changed' AND b = 'value';
SELECT COUNT(*) FROM multi_update_master_target WHERE a = 'old' AND b = 'value';
SELECT * FROM multi_update_master_plain ORDER BY id;
SET @multi_update_master_table = (
    SELECT index_table_name
    FROM mo_catalog.mo_indexes
    WHERE name = 'idx_multi_update_master'
      AND table_id = (
          SELECT rel_id FROM mo_catalog.mo_tables
          WHERE relname = 'multi_update_master_target' AND reldatabase = DATABASE()
      )
    LIMIT 1
);
SET @multi_update_master_count_sql = CONCAT(
    'SELECT COUNT(*) FROM `', @multi_update_master_table, '`'
);
PREPARE multi_update_master_count FROM @multi_update_master_count_sql;
EXECUTE multi_update_master_count;
DEALLOCATE PREPARE multi_update_master_count;
UPDATE multi_update_master_target m
JOIN multi_update_master_plain p ON m.id = p.id
SET
    m.id = '2',
    p.v = 'pk-updated';
SELECT * FROM multi_update_master_target WHERE a = 'changed' AND b = 'value';
SELECT * FROM multi_update_master_plain ORDER BY id;
DROP TABLE multi_update_master_target;
DROP TABLE multi_update_master_plain;

DROP TABLE IF EXISTS multi_update_auto_child;
DROP TABLE IF EXISTS multi_update_auto_plain;
DROP TABLE IF EXISTS multi_update_auto_parent;
CREATE TABLE multi_update_auto_parent (pid INT PRIMARY KEY);
CREATE TABLE multi_update_auto_child (
    id INT PRIMARY KEY,
    pid INT AUTO_INCREMENT,
    FOREIGN KEY (pid) REFERENCES multi_update_auto_parent(pid)
);
CREATE TABLE multi_update_auto_plain (id INT PRIMARY KEY, v INT);
INSERT INTO multi_update_auto_parent VALUES (1), (2);
INSERT INTO multi_update_auto_child (id, pid) VALUES (1, 1);
INSERT INTO multi_update_auto_plain VALUES (1, 0);
-- DEFAULT writes zero. A missing parent rejects both target updates.
UPDATE multi_update_auto_child c
JOIN multi_update_auto_plain p ON c.id = p.id
SET
    c.pid = DEFAULT,
    p.v = 9;
SELECT id, pid FROM multi_update_auto_child;
SELECT id, v FROM multi_update_auto_plain;
INSERT INTO multi_update_auto_parent VALUES (0);
UPDATE multi_update_auto_child c
JOIN multi_update_auto_plain p ON c.id = p.id
SET
    c.pid = DEFAULT,
    p.v = 9;
SELECT id, pid FROM multi_update_auto_child;
SELECT id, v FROM multi_update_auto_plain;
DROP TABLE multi_update_auto_child;
DROP TABLE multi_update_auto_plain;
DROP TABLE multi_update_auto_parent;

DROP TABLE IF EXISTS multi_update_outer_auto_child;
DROP TABLE IF EXISTS multi_update_outer_auto_plain;
CREATE TABLE multi_update_outer_auto_child (
    id INT PRIMARY KEY,
    seq INT AUTO_INCREMENT,
    v INT NOT NULL
);
CREATE TABLE multi_update_outer_auto_plain (id INT PRIMARY KEY, v INT);
INSERT INTO multi_update_outer_auto_child (id, v) VALUES (1, 1);
INSERT INTO multi_update_outer_auto_plain VALUES (2, 0);
UPDATE multi_update_outer_auto_child c
RIGHT JOIN multi_update_outer_auto_plain p ON c.id = p.id
SET
    c.seq = DEFAULT,
    p.v = 9;
SELECT ROW_COUNT();
SELECT * FROM multi_update_outer_auto_plain;
INSERT INTO multi_update_outer_auto_child (id, v) VALUES (2, 2);
SELECT id, seq, v FROM multi_update_outer_auto_child ORDER BY id;
DROP TABLE multi_update_outer_auto_child;
DROP TABLE multi_update_outer_auto_plain;

DROP TABLE IF EXISTS multi_update_cascade_child;
DROP TABLE IF EXISTS multi_update_cascade_parent;
DROP TABLE IF EXISTS multi_update_cascade_plain;
DROP TABLE IF EXISTS multi_update_cascade_source;
CREATE TABLE multi_update_cascade_parent (id INT AUTO_INCREMENT PRIMARY KEY);
CREATE TABLE multi_update_cascade_child (
    id INT PRIMARY KEY,
    parent_id INT,
    FOREIGN KEY (parent_id) REFERENCES multi_update_cascade_parent(id) ON UPDATE CASCADE
);
CREATE TABLE multi_update_cascade_plain (id INT PRIMARY KEY, v INT);
CREATE TABLE multi_update_cascade_source (id INT);
INSERT INTO multi_update_cascade_parent VALUES (1);
INSERT INTO multi_update_cascade_child VALUES (1, 1);
INSERT INTO multi_update_cascade_plain VALUES (1, 0);
INSERT INTO multi_update_cascade_source VALUES (1), (1);
UPDATE multi_update_cascade_parent p
JOIN multi_update_cascade_source s ON p.id = s.id
JOIN multi_update_cascade_plain o ON o.id = s.id
SET
    p.id = 2,
    o.v = 8;
SELECT ROW_COUNT();
SELECT * FROM multi_update_cascade_parent;
SELECT * FROM multi_update_cascade_child;
SELECT * FROM multi_update_cascade_plain;
DROP TABLE multi_update_cascade_child;
DROP TABLE multi_update_cascade_parent;
DROP TABLE multi_update_cascade_plain;
DROP TABLE multi_update_cascade_source;

DROP TABLE IF EXISTS multi_update_fulltext_target;
DROP TABLE IF EXISTS multi_update_fulltext_source;
DROP TABLE IF EXISTS multi_update_fulltext_plain;
CREATE TABLE multi_update_fulltext_target (id INT PRIMARY KEY, body TEXT, v INT);
CREATE FULLTEXT INDEX idx_multi_update_fulltext ON multi_update_fulltext_target(body);
CREATE TABLE multi_update_fulltext_source (id INT);
CREATE TABLE multi_update_fulltext_plain (id INT PRIMARY KEY, v INT);
INSERT INTO multi_update_fulltext_target VALUES (1, 'old token', 0);
INSERT INTO multi_update_fulltext_source VALUES (1), (1);
INSERT INTO multi_update_fulltext_plain VALUES (1, 0);
UPDATE multi_update_fulltext_target f1
JOIN multi_update_fulltext_target f2 ON f1.id = f2.id
JOIN multi_update_fulltext_source s ON f1.id = s.id
JOIN multi_update_fulltext_plain p ON p.id = s.id
SET
    f1.body = 'new token',
    f2.v = 1,
    p.v = 7;
SELECT COUNT(*) FROM multi_update_fulltext_target
WHERE MATCH(body) AGAINST('new' IN NATURAL LANGUAGE MODE);
SELECT COUNT(*) FROM multi_update_fulltext_target
WHERE MATCH(body) AGAINST('old' IN NATURAL LANGUAGE MODE);
SET @multi_update_fulltext_table = (
    SELECT index_table_name
    FROM mo_catalog.mo_indexes
    WHERE name = 'idx_multi_update_fulltext'
      AND table_id = (
          SELECT rel_id FROM mo_catalog.mo_tables
          WHERE relname = 'multi_update_fulltext_target' AND reldatabase = DATABASE()
      )
    LIMIT 1
);
SET @multi_update_fulltext_count_sql = CONCAT(
    'SELECT COUNT(*) FROM `', @multi_update_fulltext_table, '`'
);
PREPARE multi_update_fulltext_count FROM @multi_update_fulltext_count_sql;
EXECUTE multi_update_fulltext_count;
DEALLOCATE PREPARE multi_update_fulltext_count;
DROP TABLE multi_update_fulltext_target;
DROP TABLE multi_update_fulltext_source;
DROP TABLE multi_update_fulltext_plain;

-- Repeated-target IGNORE arbitrates current ownership, independently of row order.
CREATE TABLE multi_update_ignore_reservation(id INT PRIMARY KEY, k INT, v INT, UNIQUE KEY uk(k));
INSERT INTO multi_update_ignore_reservation VALUES (1,20,200),(2,10,100);
UPDATE IGNORE multi_update_ignore_reservation x
JOIN multi_update_ignore_reservation y ON x.id=2 AND y.id=1
JOIN multi_update_ignore_reservation z ON z.id=x.id
SET x.k=30,y.k=10,z.k=10,z.v=999;
SHOW WARNINGS;
SELECT id,k,v FROM multi_update_ignore_reservation ORDER BY id;
SELECT id,k FROM multi_update_ignore_reservation FORCE INDEX(uk) WHERE k IS NOT NULL ORDER BY id;
SELECT COUNT(*),COUNT(DISTINCT k) FROM multi_update_ignore_reservation;

-- A legal later key and a current-key no-op must leave no stale duplicate warning.
TRUNCATE multi_update_ignore_reservation;
INSERT INTO multi_update_ignore_reservation VALUES (1,10,100),(2,20,200);
UPDATE IGNORE multi_update_ignore_reservation x
JOIN multi_update_ignore_reservation y ON x.id=1 AND y.id=2
JOIN multi_update_ignore_reservation z ON z.id=x.id
SET x.k=30,y.k=10,z.k=40,z.v=999;
SHOW WARNINGS;
SELECT id,k,v FROM multi_update_ignore_reservation ORDER BY id;
TRUNCATE multi_update_ignore_reservation;
INSERT INTO multi_update_ignore_reservation VALUES (1,10,100),(2,20,200);
UPDATE IGNORE multi_update_ignore_reservation x
JOIN multi_update_ignore_reservation y ON x.id=1 AND y.id=2
JOIN multi_update_ignore_reservation z ON z.id=x.id
SET x.k=30,y.k=10,z.k=30,z.v=999;
SHOW WARNINGS;
SELECT id,k,v FROM multi_update_ignore_reservation ORDER BY id;
DROP TABLE multi_update_ignore_reservation;

-- A CHECK-rejected candidate retains its preceding accepted key reservation.
CREATE TABLE multi_update_ignore_reservation_check(
    id INT PRIMARY KEY,k INT UNIQUE,u INT,v INT,CONSTRAINT ck_budget CHECK(u+v<150)
);
INSERT INTO multi_update_ignore_reservation_check VALUES (1,10,1,1),(2,20,1,1);
UPDATE IGNORE multi_update_ignore_reservation_check x
JOIN multi_update_ignore_reservation_check y ON x.id=1 AND y.id IN(1,2)
SET x.k=30,x.u=100,y.k=IF(y.id=1,40,30),y.v=IF(y.id=1,100,y.v);
SHOW WARNINGS;
SELECT id,k,u,v FROM multi_update_ignore_reservation_check ORDER BY id;
SELECT id,k FROM multi_update_ignore_reservation_check FORCE INDEX(k) WHERE k IS NOT NULL ORDER BY id;
SELECT COUNT(*),COUNT(DISTINCT k) FROM multi_update_ignore_reservation_check;
-- The second alias sees u=1 from the first accepted write.
UPDATE IGNORE multi_update_ignore_reservation_check x
JOIN multi_update_ignore_reservation_check y ON x.id=y.id AND x.id=1
SET x.u=1,y.k=40,y.v=100;
SHOW WARNINGS;
SELECT id,k,u,v FROM multi_update_ignore_reservation_check ORDER BY id;
DROP TABLE multi_update_ignore_reservation_check;

-- Indirect generated primary-key changes obey the repeated-target key guard.
CREATE TABLE multi_update_generated_pk_guard(
    a INT,n INT,m INT GENERATED ALWAYS AS(a*2) STORED,
    g INT GENERATED ALWAYS AS(m+1) STORED,PRIMARY KEY(g)
);
INSERT INTO multi_update_generated_pk_guard(a,n) VALUES(1,10),(2,20);
UPDATE IGNORE multi_update_generated_pk_guard x
JOIN multi_update_generated_pk_guard y ON x.g=y.g AND x.g=3
SET x.a=2,y.n=9;
UPDATE multi_update_generated_pk_guard x
JOIN multi_update_generated_pk_guard y ON x.g=y.g AND x.g=3
SET y.n=9,x.a=2;
SELECT a,n,g FROM multi_update_generated_pk_guard ORDER BY g;
-- Payload writes remain legal; generated DEFAULT does not create another writer.
UPDATE IGNORE multi_update_generated_pk_guard x
JOIN multi_update_generated_pk_guard y ON x.g=y.g AND x.g=3
SET x.n=11,y.n=9;
SELECT a,n,g FROM multi_update_generated_pk_guard ORDER BY g;
UPDATE IGNORE multi_update_generated_pk_guard x
JOIN multi_update_generated_pk_guard y ON x.g=y.g AND x.g=3
SET x.a=3,y.m=DEFAULT;
SELECT a,n,g FROM multi_update_generated_pk_guard ORDER BY g;
DROP TABLE multi_update_generated_pk_guard;

-- Generated partition roots share the same protected-key dependency guard.
CREATE TABLE multi_update_generated_partition_guard(
    a INT,n INT,m INT GENERATED ALWAYS AS(a*2) STORED,
    g INT GENERATED ALWAYS AS(m+1) STORED
) PARTITION BY HASH(g) PARTITIONS 2;
INSERT INTO multi_update_generated_partition_guard(a,n) VALUES(1,10),(2,20);
UPDATE IGNORE multi_update_generated_partition_guard x
JOIN multi_update_generated_partition_guard y ON x.g=y.g AND x.g=3
SET x.a=2,y.n=9;
SELECT a,n,g FROM multi_update_generated_partition_guard ORDER BY g;
UPDATE IGNORE multi_update_generated_partition_guard x
JOIN multi_update_generated_partition_guard y ON x.g=y.g AND x.g=3
SET x.n=11,y.n=9;
SELECT a,n,g FROM multi_update_generated_partition_guard ORDER BY g;
DROP TABLE multi_update_generated_partition_guard;

CREATE TABLE join_storage_source (id INT PRIMARY KEY, d DATE);
CREATE TABLE join_storage_enum (id INT PRIMARY KEY, v ENUM('a','b','c') NOT NULL);
CREATE TABLE join_storage_year (id INT PRIMARY KEY, v YEAR, d DATE, touched TIMESTAMP DEFAULT '2000-01-01 00:00:00' ON UPDATE CURRENT_TIMESTAMP);
CREATE TABLE join_storage_geometry (id INT PRIMARY KEY, v GEOMETRY);
INSERT INTO join_storage_source VALUES (1,'0069-01-01');
INSERT INTO join_storage_enum VALUES (1,'b');
INSERT INTO join_storage_year (id,v,d) VALUES (1,'2020','0069-01-01'),(2,NULL,NULL);
INSERT INTO join_storage_geometry VALUES (1,ST_GeomFromText('POINT(3 4)'));

-- #33394: compare and write the normalized assignment value.
-- mo-tester negotiates CLIENT_FOUND_ROWS, so ROW_COUNT() counts matched rows.
UPDATE join_storage_enum t JOIN join_storage_source s ON t.id=s.id SET t.v='a';
SELECT ROW_COUNT();
SELECT id,v,v+0 AS ordinal FROM join_storage_enum;
UPDATE join_storage_enum t JOIN join_storage_source s ON t.id=s.id SET t.v='a';
SELECT ROW_COUNT();

UPDATE join_storage_year t JOIN join_storage_source s ON t.id=s.id SET t.v='2020';
SELECT ROW_COUNT();
SELECT id,v+0 AS year_value,touched='2000-01-01 00:00:00' AS original_timestamp FROM join_storage_year ORDER BY id;
UPDATE join_storage_year t JOIN join_storage_source s ON t.id=s.id SET t.v='2026';
SELECT ROW_COUNT();
SELECT id,v+0 AS year_value,touched='2000-01-01 00:00:00' AS original_timestamp FROM join_storage_year ORDER BY id;
UPDATE join_storage_year t LEFT JOIN join_storage_source s ON t.id=s.id SET t.v=IF(s.id IS NULL,NULL,0);
SELECT ROW_COUNT();
SELECT id,v+0 AS year_value FROM join_storage_year ORDER BY id;
UPDATE join_storage_year t LEFT JOIN join_storage_source s ON t.id=s.id SET t.v=IF(s.id IS NULL,NULL,0);
SELECT ROW_COUNT();

SET @join_storage_sql_mode = @@session.sql_mode;
SET SESSION sql_mode = 'STRICT_TRANS_TABLES';
UPDATE join_storage_year t JOIN join_storage_source s ON t.id=s.id SET t.v='2156';
SELECT id,v+0 AS year_value FROM join_storage_year ORDER BY id;
SET SESSION sql_mode = @join_storage_sql_mode;

UPDATE join_storage_enum SET v='b' WHERE id=1;
UPDATE join_storage_year SET v='2026' WHERE id=1;
SELECT id,v,v+0 AS ordinal FROM join_storage_enum;
SELECT id,v+0 AS year_value FROM join_storage_year ORDER BY id;

-- The guard must preserve DATE-to-YEAR results without interpreting them as short numeric input.
UPDATE join_storage_year SET v=CAST(d AS YEAR) WHERE id=1;
SELECT id,v+0 AS year_value FROM join_storage_year ORDER BY id;
UPDATE join_storage_year SET v='2026' WHERE id=1;
UPDATE join_storage_year t JOIN join_storage_source s ON t.id=s.id SET t.v=CAST(s.d AS YEAR);
SELECT ROW_COUNT();
SELECT id,v+0 AS year_value FROM join_storage_year ORDER BY id;
UPDATE join_storage_year t JOIN join_storage_source s ON t.id=s.id SET t.v=CAST(s.d AS YEAR);
SELECT ROW_COUNT();

-- #33395: the internal guard must accept GEOMETRY for both join kinds.
UPDATE join_storage_geometry t JOIN join_storage_source s ON t.id=s.id SET t.v=ST_GeomFromText('POINT(1 2)');
SELECT id,ST_AsText(v) AS wkt FROM join_storage_geometry;
UPDATE join_storage_geometry t LEFT JOIN join_storage_source s ON t.id=s.id SET t.v=ST_GeomFromText('POINT(2 1)');
SELECT id,ST_AsText(v) AS wkt FROM join_storage_geometry;

DROP TABLE join_storage_geometry;
DROP TABLE join_storage_year;
DROP TABLE join_storage_enum;
DROP TABLE join_storage_source;
