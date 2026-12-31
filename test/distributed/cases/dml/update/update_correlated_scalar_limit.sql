DROP DATABASE IF EXISTS update_correlated_scalar_limit;
CREATE DATABASE update_correlated_scalar_limit;
USE update_correlated_scalar_limit;

CREATE TABLE src(id INT PRIMARY KEY, v INT DEFAULT 0);
CREATE TABLE ref(id INT PRIMARY KEY, b INT);
INSERT INTO src(id) SELECT result FROM generate_series(1,10000) g;
INSERT INTO ref
SELECT id, CASE WHEN id%4=1 THEN 0 WHEN id%4=2 THEN 7 ELSE NULL END
FROM src WHERE id%4<>0;

UPDATE src s SET v=v+1 WHERE CASE WHEN
  (SELECT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=1;
SELECT id%4 AS remainder, v, COUNT(*) FROM src GROUP BY id%4, v ORDER BY remainder, v;
UPDATE src s SET v=v+2 WHERE CASE WHEN
  (SELECT DISTINCT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=0;
SELECT v, COUNT(*) FROM src GROUP BY v ORDER BY v;
SELECT id%4 AS remainder, v, COUNT(*) FROM src GROUP BY id%4, v ORDER BY remainder, v;

-- Reverse the batch order on the same initial values.
UPDATE src SET v=0;
UPDATE src s SET v=v+2 WHERE CASE WHEN
  (SELECT DISTINCT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=0;
SELECT id%4 AS remainder, v, COUNT(*) FROM src GROUP BY id%4, v ORDER BY remainder, v;
UPDATE src s SET v=v+1 WHERE CASE WHEN
  (SELECT COALESCE(b,0) FROM ref WHERE ref.id=s.id LIMIT 1)=0
  THEN 1 ELSE 0 END=1;
SELECT v, COUNT(*) FROM src GROUP BY v ORDER BY v;
SELECT id%4 AS remainder, v, COUNT(*) FROM src GROUP BY id%4, v ORDER BY remainder, v;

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

UPDATE src_eval s SET v=v+1 WHERE CASE WHEN
  (SELECT COALESCE(COSH(b),0) FROM ref_eval r WHERE r.id=s.id LIMIT 1)=1
  THEN 1 ELSE 0 END=1;
UPDATE src_eval s SET v=v+2 WHERE CASE WHEN
  (SELECT COALESCE(COSH(b),0) FROM ref_eval r WHERE r.id=s.id LIMIT 1)=1
  THEN 1 ELSE 0 END=0;
SELECT id, v FROM src_eval ORDER BY id;

DROP DATABASE update_correlated_scalar_limit;
