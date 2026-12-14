-- Finite extrema are rejected with a text pattern after an omitted-length BINARY cast.
SELECT REGEXP_LIKE(CAST(GREATEST('abc','x') AS BINARY),'a') AS v;
SELECT REGEXP_LIKE(CAST(LEAST('abc','x') AS BINARY),'a') AS v;
SELECT CAST(GREATEST('abc','x') AS BINARY) REGEXP 'a' AS v;
SELECT CAST(LEAST('abc','x') AS BINARY) NOT REGEXP 'a' AS v;
SELECT REGEXP_INSTR(CAST(GREATEST('abc','x') AS BINARY),'a') AS v;
SELECT REGEXP_SUBSTR(CAST(LEAST('abc','x') AS BINARY),'a') AS v;
SELECT REGEXP_REPLACE(CAST(GREATEST('abc','x') AS BINARY),'a','z') AS v;
SELECT REGEXP_LIKE('abc',CAST(LEAST('abc','x') AS BINARY)) AS v;

-- Explicit lengths and other finite declarations keep their existing behavior.
SELECT REGEXP_LIKE(CAST(GREATEST('abc','x') AS BINARY(3)),'a') AS v;
SELECT REGEXP_LIKE(CAST(LEAST('abc','x') AS BINARY(3)),'a') AS v;
SELECT REGEXP_LIKE(CAST(IF(TRUE,'abc','x') AS BINARY),'a') AS v;
SELECT REGEXP_LIKE(CAST(COALESCE(NULL,'abc','x') AS BINARY),'a') AS v;

-- Binary patterns, text expressions and CAST outside REGEXP still succeed.
SELECT REGEXP_LIKE(CAST(GREATEST('abc','x') AS BINARY),_binary'x') AS v;
SELECT REGEXP_LIKE(CAST(LEAST('abc','x') AS BINARY),_binary'a') AS v;
SELECT REGEXP_LIKE(GREATEST('abc','x'),'a') AS v;
SELECT REGEXP_LIKE(LEAST('abc','x'),'a') AS v;
SELECT GREATEST('abc','x') AS g, LEAST('abc','x') AS l, HEX(CAST(GREATEST('abc','x') AS BINARY)) AS gb, HEX(CAST(LEAST('abc','x') AS BINARY)) AS lb;

-- A slice can bring a wide, finite declaration back within the VARBINARY limit.
SELECT REGEXP_LIKE(CAST(LEAST('abc',REPEAT('z',16384)) AS BINARY),'a') AS v;
SELECT REGEXP_LIKE(CAST(SUBSTRING(LEAST('abc',REPEAT('z',16384)),2) AS BINARY),'b') AS v;

-- The maximum declaration comes from all inputs, including an unbounded TEXT input.
DROP DATABASE IF EXISTS regexp_extrema_34408;
CREATE DATABASE regexp_extrema_34408;
USE regexp_extrema_34408;
CREATE TABLE regexp_extrema_input (s VARCHAR(3), payload TEXT);
INSERT INTO regexp_extrema_input VALUES ('abc','abc');
SELECT REGEXP_LIKE(CAST(GREATEST(s,'x') AS BINARY),'a') AS v FROM regexp_extrema_input;
SELECT REGEXP_LIKE(CAST(GREATEST(payload,'x') AS BINARY),'a') AS v FROM regexp_extrema_input;
SELECT REGEXP_LIKE(CAST(LEAST('x',payload) AS BINARY),'a') AS v FROM regexp_extrema_input;

-- Preserve the BLOB family and the finite width used by a downstream slice.
CREATE TABLE regexp_extrema_blob_input (b TINYBLOB, wide_value MEDIUMBLOB);
INSERT INTO regexp_extrema_blob_input VALUES (_binary'a',_binary'a');
SELECT REGEXP_LIKE(GREATEST(b,CAST(b AS BINARY(1))),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(LEAST(CAST(b AS BINARY(1)),b),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(GREATEST(b,CAST(b AS BINARY(1))),_binary'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(CAST(SUBSTRING(wide_value,16711681) AS BINARY),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(CAST(SUBSTRING(GREATEST(wide_value,wide_value),16711681) AS BINARY),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(CAST(SUBSTRING(LEAST(wide_value,wide_value),16711680) AS BINARY),'a') AS v FROM regexp_extrema_blob_input;

-- Mixed operands can execute as VARCHAR while retaining their BLOB declaration.
SELECT REGEXP_LIKE(GREATEST(b,CAST(b AS BINARY(1)),'a'),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(LEAST(CAST(b AS BINARY(1)),CAST('a' AS CHAR(1)),b),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE('a',GREATEST('a',b,CAST(b AS BINARY(1)))) AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(LEAST('a',b,CAST(b AS BINARY(1))),_binary'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(GREATEST(CAST(b AS BINARY(1)),'a'),'a') AS v FROM regexp_extrema_blob_input;
PREPARE regexp_extrema_34408_stmt FROM 'SELECT REGEXP_LIKE(?,LEAST(CAST(b AS BINARY(1)),''a'',b)) AS v FROM regexp_extrema_blob_input';
SET @regexp_extrema_34408_pattern = 'a';
EXECUTE regexp_extrema_34408_stmt USING @regexp_extrema_34408_pattern;
DEALLOCATE PREPARE regexp_extrema_34408_stmt;

-- Bounded TEXT also keeps its large-object declaration in a binary extremum.
CREATE TABLE regexp_extrema_text_input (s TINYTEXT, v VARCHAR(3));
INSERT INTO regexp_extrema_text_input VALUES ('a','a');
SELECT REGEXP_LIKE(GREATEST(s,CAST(s AS BINARY(1))),'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE(LEAST(CAST(s AS BINARY(1)),s),'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE('a',GREATEST(CAST(s AS BINARY(1)),v,s)) AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE(LEAST(s,CAST('a' AS CHAR(1)),CAST(s AS BINARY(1))),_binary'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE(SUBSTRING(GREATEST(s,CAST(s AS BINARY(1))),1,1),_binary'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE(SUBSTRING(LEAST(CAST(s AS BINARY(1)),s),256),_binary'a') AS v FROM regexp_extrema_text_input;
PREPARE regexp_extrema_34408_text_stmt FROM 'SELECT REGEXP_LIKE(?,LEAST(s,CAST(s AS BINARY(1)),v)) AS v FROM regexp_extrema_text_input';
EXECUTE regexp_extrema_34408_text_stmt USING @regexp_extrema_34408_pattern;
DEALLOCATE PREPARE regexp_extrema_34408_text_stmt;

-- Preserve nested large-object declarations in both argument orders.
SELECT REGEXP_LIKE(GREATEST(LEAST(s,s),CAST(s AS BINARY(1))),'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE('a',LEAST(CAST(s AS BINARY(1)),GREATEST(v,s))) AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE(GREATEST(CAST(s AS BINARY(1)),LEAST(s,CAST('a' AS CHAR(1)))),'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE('a',LEAST(GREATEST(s,v),CAST(s AS BINARY(1)))) AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE(GREATEST(LEAST(b,b),CAST(b AS BINARY(1)),'a'),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE('a',LEAST(CAST(b AS BINARY(1)),GREATEST(b,b))) AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(LEAST(GREATEST(LEAST(s,s),CAST(s AS BINARY(1))),CAST(s AS BINARY(1))),'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE(LEFT(GREATEST(LEAST(s,s),CAST(s AS BINARY(1))),1),_binary'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE(SUBSTRING(LEAST(CAST(b AS BINARY(1)),GREATEST(b,b)),256),_binary'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(GREATEST(LEAST(v,v),CAST(v AS BINARY(1))),'a') AS v FROM regexp_extrema_text_input;
SELECT REGEXP_LIKE('a',LEAST(CAST(v AS BINARY(1)),GREATEST(v,v))) AS v FROM regexp_extrema_text_input;
PREPARE regexp_extrema_34408_nested_stmt FROM 'SELECT REGEXP_LIKE(?,LEAST(CAST(s AS BINARY(1)),GREATEST(s,v))) AS v FROM regexp_extrema_text_input';
EXECUTE regexp_extrema_34408_nested_stmt USING @regexp_extrema_34408_pattern;
DEALLOCATE PREPARE regexp_extrema_34408_nested_stmt;

-- Slices of bounded BLOB extrema retain the finite declaration through an outer BINARY cast.
UPDATE regexp_extrema_blob_input SET b = _binary'aa';
SELECT REGEXP_LIKE(CAST(SUBSTRING(GREATEST(b,CAST(b AS BINARY(1)),'a'),2) AS BINARY),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(CAST(SUBSTR(GREATEST(b,CAST(b AS BINARY(1)),'a'),2) AS BINARY),_binary'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE('a',CAST(MID(LEAST(CAST(b AS BINARY(1)),CAST('a' AS CHAR(1)),GREATEST(b,b)),1) AS BINARY)) AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(CAST(LEFT(GREATEST(b,CAST(b AS BINARY(1)),'a'),65536) AS BINARY),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(CAST(RIGHT(LEAST(CAST(b AS BINARY(1)),CAST('a' AS CHAR(1)),GREATEST(b,b)),65536) AS BINARY),'a') AS v FROM regexp_extrema_blob_input;
SELECT REGEXP_LIKE(CAST(LEFT(GREATEST(payload,CAST(payload AS BINARY(1)),'a'),65536) AS BINARY),'a') AS v FROM regexp_extrema_input;
PREPARE regexp_extrema_34408_slice_stmt FROM 'SELECT REGEXP_LIKE(CAST(SUBSTRING(GREATEST(b,CAST(b AS BINARY(1)),''a''),2) AS BINARY),?) AS v FROM regexp_extrema_blob_input';
EXECUTE regexp_extrema_34408_slice_stmt USING @regexp_extrema_34408_pattern;
SET @regexp_extrema_34408_binary_pattern = _binary'a';
EXECUTE regexp_extrema_34408_slice_stmt USING @regexp_extrema_34408_binary_pattern;
DEALLOCATE PREPARE regexp_extrema_34408_slice_stmt;

-- Mixed-domain projections retain their BLOB bound for subsequent slices.
CREATE TABLE regexp_extrema_projected_blob (id INT, b MEDIUMBLOB);
INSERT INTO regexp_extrema_projected_blob VALUES (1,_binary'aa'),(2,NULL);
SELECT id, REGEXP_LIKE(CAST(SUBSTRING(GREATEST(b,CAST(b AS BINARY(1)),'a'),2) AS BINARY),'a') AS v FROM regexp_extrema_projected_blob ORDER BY id;
SELECT id, REGEXP_LIKE(CAST(SUBSTRING(x,2) AS BINARY),'a') AS v FROM (SELECT id, GREATEST(b,CAST(b AS BINARY(1)),'a') AS x FROM regexp_extrema_projected_blob) AS d ORDER BY id;
WITH d AS (SELECT id, LEAST(CAST('z' AS CHAR(1)),CAST(b AS BINARY(2)),b) AS x FROM regexp_extrema_projected_blob) SELECT id, REGEXP_LIKE(CAST(SUBSTRING(x,2) AS BINARY),'a') AS v FROM d ORDER BY id;
SELECT REGEXP_LIKE(CAST(SUBSTRING(x,16711681) AS BINARY),'a') AS v FROM (SELECT GREATEST(b,CAST(b AS BINARY(1)),'a') AS x FROM regexp_extrema_projected_blob) AS d;
DROP DATABASE regexp_extrema_34408;
