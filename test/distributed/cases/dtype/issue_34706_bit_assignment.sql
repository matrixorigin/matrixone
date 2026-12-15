-- @suite
-- @case
-- @desc:computed BIT values must obey the destination width on assignment
-- @label:bvt

DROP DATABASE IF EXISTS issue_34706;
CREATE DATABASE issue_34706;
USE issue_34706;

CREATE TABLE bit_src(a BIT(63), b BIT(32), c BIT(8), d BIT(64));
INSERT INTO bit_src VALUES (9223372036854775807,4294967295,255,18446744073709551615);
CREATE TABLE bit63_dst(a BIT(63));
CREATE TABLE bit32_dst(b BIT(32));
CREATE TABLE bit8_dst(c BIT(8));

-- Same-OID arithmetic retains the source metadata, but assignment must reject
-- values beyond each narrow destination and leave no rows behind.
INSERT INTO bit63_dst SELECT a+a FROM bit_src;
INSERT INTO bit32_dst SELECT b*b FROM bit_src;
INSERT INTO bit8_dst SELECT c+c FROM bit_src;
SELECT (SELECT COUNT(*) FROM bit63_dst),
       (SELECT COUNT(*) FROM bit32_dst),
       (SELECT COUNT(*) FROM bit8_dst);

-- The equivalent VALUES writes already reject the same values.
INSERT INTO bit63_dst VALUES (18446744073709551614);
INSERT INTO bit32_dst VALUES (18446744065119617025);
INSERT INTO bit8_dst VALUES (510);
SELECT (SELECT COUNT(*) FROM bit63_dst),
       (SELECT COUNT(*) FROM bit32_dst),
       (SELECT COUNT(*) FROM bit8_dst);

-- Assignment checking must not change SELECT arithmetic or explicit CAST.
SELECT c+c AS select_arithmetic FROM bit_src;
SELECT CAST(c+c AS UNSIGNED) AS select_arithmetic_unsigned FROM bit_src;
SELECT CAST(c+c AS BIT(8)) FROM bit_src;

-- Values immediately below the limits, direct stored BIT values, and the
-- full-width BIT(64) boundary remain valid.
CREATE TABLE safe_src(a BIT(63), b BIT(32), c BIT(8));
INSERT INTO safe_src VALUES (4611686018427387903,2147483647,127);
CREATE TABLE safe_dst(a BIT(63), b BIT(32), c BIT(8));
INSERT INTO safe_dst SELECT a+a,b+b,c+c FROM safe_src;
SELECT CAST(a AS UNSIGNED),CAST(b AS UNSIGNED),CAST(c AS UNSIGNED) FROM safe_dst;
CREATE TABLE direct_dst(a BIT(63), b BIT(32), c BIT(8), d BIT(64));
INSERT INTO direct_dst SELECT a,b,c,d FROM bit_src;
SELECT CAST(a AS UNSIGNED),CAST(b AS UNSIGNED),CAST(c AS UNSIGNED),CAST(d AS UNSIGNED) FROM direct_dst;
CREATE TABLE bit64_dst(d BIT(64));
INSERT INTO bit64_dst SELECT d+0 FROM bit_src;
SELECT CAST(d AS UNSIGNED) FROM bit64_dst;

-- NULL remains NULL through the newly routed assignment cast.
CREATE TABLE null_src(a BIT(63), b BIT(32), c BIT(8));
INSERT INTO null_src VALUES (NULL,NULL,NULL);
CREATE TABLE null_dst(a BIT(63), b BIT(32), c BIT(8));
INSERT INTO null_dst SELECT a+a,b+b,c+c FROM null_src;
SELECT a IS NULL,b IS NULL,c IS NULL FROM null_dst;

-- IGNORE retains the existing checker behavior and clamps to each width limit.
CREATE TABLE ignore_dst(a BIT(63), b BIT(32), c BIT(8));
INSERT IGNORE INTO ignore_dst SELECT a+a,b*b,c+c FROM bit_src;
SELECT CAST(a AS UNSIGNED),CAST(b AS UNSIGNED),CAST(c AS UNSIGNED) FROM ignore_dst;

-- A strict multi-row assignment is atomic, including when a row already exists.
CREATE TABLE atomic_src(id INT, a BIT(63), b BIT(32), c BIT(8));
INSERT INTO atomic_src VALUES
    (1,4611686018427387903,2147483647,127),
    (2,9223372036854775807,4294967295,255);
CREATE TABLE atomic_dst(a BIT(63), b BIT(32), c BIT(8));
INSERT INTO atomic_dst SELECT a+a,b*b,c+c FROM atomic_src ORDER BY id;
SELECT COUNT(*) FROM atomic_dst;
CREATE TABLE atomic_existing(id INT, a BIT(63), b BIT(32), c BIT(8));
INSERT INTO atomic_existing VALUES (1,1,1,1);
INSERT INTO atomic_existing(a,b,c) SELECT a+a,b*b,c+c FROM atomic_src ORDER BY id;
SELECT COUNT(*) FROM atomic_existing;
SELECT CAST(a AS UNSIGNED),CAST(b AS UNSIGNED),CAST(c AS UNSIGNED)
FROM atomic_existing WHERE id=1;

DROP DATABASE issue_34706;
