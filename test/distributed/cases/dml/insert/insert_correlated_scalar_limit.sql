DROP DATABASE IF EXISTS insert_correlated_scalar_limit;
CREATE DATABASE insert_correlated_scalar_limit;
USE insert_correlated_scalar_limit;

CREATE TABLE src(id INT PRIMARY KEY);
INSERT INTO src VALUES (1),(2),(3);
CREATE TABLE ref(id INT PRIMARY KEY, b INT);
INSERT INTO ref VALUES (1,0),(2,7);
CREATE TABLE dst(id INT, tag INT);

INSERT INTO dst
SELECT s.id,0 FROM src s
WHERE CASE WHEN
  (SELECT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=1;

INSERT INTO dst
SELECT s.id,1 FROM src s
WHERE CASE WHEN
  (SELECT COALESCE(b,0) FROM ref WHERE ref.id=s.id ORDER BY b LIMIT 1)=0
  THEN 1 ELSE 0 END=0;

SELECT id, tag, COUNT(*) FROM dst GROUP BY id, tag ORDER BY id, tag;
SELECT COUNT(*) FROM dst;

-- Matched NULL evaluates COALESCE inside the subquery. An absent match
-- yields a NULL scalar and follows the other branch of CASE.
INSERT INTO src VALUES (4);
INSERT INTO ref VALUES (4,NULL);
TRUNCATE TABLE dst;
INSERT INTO dst
SELECT s.id,0 FROM src s
WHERE CASE WHEN
  (SELECT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=1;
INSERT INTO dst
SELECT s.id,1 FROM src s
WHERE CASE WHEN
  (SELECT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=0;
SELECT id, tag, COUNT(*) FROM dst GROUP BY id, tag ORDER BY id, tag;

TRUNCATE TABLE dst;
INSERT INTO dst
SELECT s.id,0 FROM src s
WHERE CASE WHEN
  (SELECT DISTINCT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=1;
INSERT INTO dst
SELECT s.id,1 FROM src s
WHERE CASE WHEN
  (SELECT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=0;
SELECT id, tag, COUNT(*) FROM dst GROUP BY id, tag ORDER BY id, tag;

TRUNCATE TABLE dst;
INSERT INTO dst
SELECT s.id,0 FROM src s
WHERE CASE WHEN
  (SELECT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=1;
INSERT INTO dst
SELECT s.id,1 FROM src s
WHERE CASE WHEN
  (SELECT DISTINCT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=0;
SELECT id, tag, COUNT(*) FROM dst GROUP BY id, tag ORDER BY id, tag;

-- The missing group yields NULL; the implicit aggregate still produces a row.
SELECT s.id,
       (SELECT COALESCE(MAX(r.b),0) FROM ref r WHERE r.id=s.id GROUP BY r.id LIMIT 1) AS grouped_max,
       (SELECT COALESCE(r.b,0) FROM ref r WHERE r.id=s.id GROUP BY r.b LIMIT 1) AS grouped_key,
       (SELECT COALESCE(MAX(r.b),0) FROM ref r WHERE r.id=s.id LIMIT 1) AS implicit_max,
       (SELECT COALESCE(MAX(r.b),0) FROM ref r WHERE r.id=s.id LIMIT 1 OFFSET 1) AS removed_agg,
       (0,1)=(SELECT COALESCE(r.b,0),COALESCE(r.b,1) FROM ref r WHERE r.id=s.id LIMIT 1) AS tuple_computed,
       (9,1)=(SELECT COALESCE(r.b,0),r.id FROM ref r WHERE r.id=s.id LIMIT 1) AS tuple_mixed
FROM src s ORDER BY s.id;

-- The overflow row has no outer match. Matched NULL and an absent scalar
-- can be distinguished even when the result expression uses COALESCE.
CREATE TABLE src_eval(id INT PRIMARY KEY, v INT DEFAULT 0);
CREATE TABLE ref_eval(id INT PRIMARY KEY, b DOUBLE);
INSERT INTO src_eval(id) VALUES (1),(2),(4);
INSERT INTO ref_eval VALUES (1,0),(3,1000),(4,NULL);
SELECT s.id,
       (SELECT COSH(b) FROM ref_eval r WHERE r.id=s.id LIMIT 1) AS strict_value,
       (SELECT COALESCE(COSH(b),0) FROM ref_eval r WHERE r.id=s.id LIMIT 1) AS scalar_value
FROM src_eval s ORDER BY s.id;

TRUNCATE TABLE dst;
INSERT INTO dst
SELECT s.id,0 FROM src_eval s
WHERE CASE WHEN
  (SELECT COALESCE(COSH(b),0) FROM ref_eval r WHERE r.id=s.id LIMIT 1)=1
  THEN 1 ELSE 0 END=1;
INSERT INTO dst
SELECT s.id,1 FROM src_eval s
WHERE CASE WHEN
  (SELECT COALESCE(COSH(b),0) FROM ref_eval r WHERE r.id=s.id LIMIT 1)=1
  THEN 1 ELSE 0 END=0;
SELECT id, tag FROM dst ORDER BY id, tag;

CREATE TABLE dst_geo(id INT, p GEOMETRY);
INSERT INTO dst_geo
SELECT s.id,
       (SELECT ST_POINT(COALESCE(COSH(b),0),0) FROM ref_eval r WHERE r.id=s.id LIMIT 1)
FROM src_eval s;
SELECT id, ST_ASTEXT(p) FROM dst_geo ORDER BY id;

DROP DATABASE insert_correlated_scalar_limit;
