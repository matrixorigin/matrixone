DROP DATABASE IF EXISTS hash_build_null_extended_keys;
CREATE DATABASE hash_build_null_extended_keys;
USE hash_build_null_extended_keys;

CREATE TABLE t(k INT PRIMARY KEY);
INSERT INTO t VALUES (1),(2);

SET @hash_build_saved_dop=@@session.max_dop;
SET @hash_build_saved_hints=@@session.optimizer_hints;
SET SESSION optimizer_hints='';
SET SESSION max_dop=1;
SELECT a.k FROM t a
WHERE a.k IN (
  SELECT c.k FROM t b LEFT JOIN t c ON b.k=c.k AND b.k>1
  WHERE a.k>b.k
) ORDER BY a.k;
SELECT a.k,b.k,c.k FROM t a
LEFT JOIN (t b LEFT JOIN t c ON b.k=c.k AND b.k>1)
  ON a.k=c.k
ORDER BY a.k;

SET SESSION max_dop=10;
SELECT a.k FROM t a
WHERE a.k IN (
  SELECT c.k FROM t b LEFT JOIN t c ON b.k=c.k AND b.k>1
  WHERE a.k>b.k
) ORDER BY a.k;
SELECT a.k,b.k,c.k FROM t a
LEFT JOIN (t b LEFT JOIN t c ON b.k=c.k AND b.k>1)
  ON a.k=c.k
ORDER BY a.k;

-- The first key remains unique, but the second key can still skip a build row.
SELECT a.k,b.k,c.k FROM t a
LEFT JOIN (t b LEFT JOIN t c ON b.k=c.k AND b.k>1)
  ON a.k=b.k AND a.k=c.k
ORDER BY a.k;

-- #36767: a NOT NULL key can be NULL after the first LEFT JOIN.
SELECT a.k,b.k,c.k FROM t a
LEFT JOIN t b ON a.k=b.k AND b.k>1
LEFT JOIN t c ON a.k=c.k AND b.k=b.k
ORDER BY a.k;

-- Compare with a non-column key and with the optimizer rule disabled.
SELECT a.k FROM t a
WHERE a.k IN (
  SELECT c.k+0 FROM t b LEFT JOIN t c ON b.k=c.k AND b.k>1
  WHERE a.k>b.k
) ORDER BY a.k;
SELECT a.k,b.k,c.k FROM t a
LEFT JOIN (t b LEFT JOIN t c ON b.k=c.k AND b.k>1)
  ON a.k=c.k+0
ORDER BY a.k;

SET SESSION optimizer_hints='determineHashOnPK=1';
SELECT a.k FROM t a
WHERE a.k IN (
  SELECT c.k FROM t b LEFT JOIN t c ON b.k=c.k AND b.k>1
  WHERE a.k>b.k
) ORDER BY a.k;
SELECT a.k,b.k,c.k FROM t a
LEFT JOIN (t b LEFT JOIN t c ON b.k=c.k AND b.k>1)
  ON a.k=c.k
ORDER BY a.k;
SELECT a.k,b.k,c.k FROM t a
LEFT JOIN (t b LEFT JOIN t c ON b.k=c.k AND b.k>1)
  ON a.k=b.k AND a.k=c.k
ORDER BY a.k;
SET SESSION optimizer_hints='';

CREATE TABLE aa(id INT PRIMARY KEY, k INT, v INT);
CREATE TABLE bb(id INT PRIMARY KEY, k INT, v INT);
CREATE TABLE cc(id INT PRIMARY KEY, k INT, v INT);
INSERT INTO aa VALUES
  (1,1,10),(2,1,10),(3,1,NULL),(4,2,20),(5,3,30),(6,4,NULL),
  (7,NULL,10),(8,5,50),(9,6,60),(10,NULL,NULL),(11,8,80);
INSERT INTO bb VALUES
  (11,1,10),(12,1,10),(13,1,NULL),(14,2,NULL),(15,3,31),(16,3,32),
  (17,NULL,10),(18,7,70),(19,5,50),(20,8,NULL),(21,8,81);
INSERT INTO cc VALUES
  (1,1,10),(2,1,11),(4,2,20),(5,3,NULL),(6,4,31),(7,NULL,30),
  (9,6,60),(12,1,10),(14,7,70),(19,8,81),(20,9,90);

-- A NULL on the preserved side must prevent a match on the primary key.
SELECT a.id,c.id FROM aa a LEFT JOIN aa c ON a.id=c.id AND a.v=a.v
WHERE a.id IN (1,3) ORDER BY a.id;

SELECT a.id,c.id
FROM aa a LEFT JOIN cc c ON a.k=c.k
WHERE c.v IN (
  SELECT d.id FROM bb b LEFT JOIN cc d ON d.id=b.id
  WHERE b.k=a.k
) ORDER BY a.id,c.id;

SET SESSION optimizer_hints='subqueryPredicatePlanning=1';
SELECT a.id,c.id
FROM aa a LEFT JOIN cc c ON a.k=c.k
WHERE c.v IN (
  SELECT d.id FROM bb b LEFT JOIN cc d ON d.id=b.id
  WHERE b.k=a.k
) ORDER BY a.id,c.id;

-- Equality hashing skips NaN even when the additional build key is NOT NULL.
SET SESSION optimizer_hints='';
SET SESSION max_dop=1;
CREATE TABLE nan_keys(k INT PRIMARY KEY, x DOUBLE NOT NULL, v INT NOT NULL);
INSERT INTO nan_keys VALUES
  (1,bit_cast(unhex('000000000000f87f') AS DOUBLE),11),(2,7,22);

-- Self-equality can also be false for a non-null NaN.
SELECT a.k,b.v FROM nan_keys a LEFT JOIN nan_keys b
  ON a.k=b.k AND a.x=a.x
ORDER BY a.k;
SELECT a.k,b.v FROM nan_keys a LEFT JOIN nan_keys b
  ON a.k=b.k AND a.x=b.x
ORDER BY a.k;
SELECT a.k,b.v,c.k FROM nan_keys a
LEFT JOIN (nan_keys b LEFT JOIN nan_keys c ON b.k=c.k AND b.k>1)
  ON a.k=b.k AND a.x=b.x
ORDER BY a.k;
SELECT a.k,b.v FROM nan_keys a LEFT JOIN nan_keys b
  ON a.k=b.k AND a.v=b.v
ORDER BY a.k;

SET SESSION optimizer_hints='determineHashOnPK=1';
SELECT a.k,b.v FROM nan_keys a LEFT JOIN nan_keys b
  ON a.k=b.k AND a.x=b.x
ORDER BY a.k;
SELECT a.k,b.v,c.k FROM nan_keys a
LEFT JOIN (nan_keys b LEFT JOIN nan_keys c ON b.k=c.k AND b.k>1)
  ON a.k=b.k AND a.x=b.x
ORDER BY a.k;

SET SESSION optimizer_hints=@hash_build_saved_hints;
SET SESSION max_dop=@hash_build_saved_dop;
DROP DATABASE hash_build_null_extended_keys;
