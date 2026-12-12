-- An omitted BINARY length uses the REGEXP_REPLACE declaration for REGEXP compatibility.
SELECT REGEXP_LIKE(CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY),'a') AS v;
SELECT CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY) REGEXP 'a' AS v;
SELECT CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY) NOT REGEXP 'a' AS v;
SELECT REGEXP_INSTR(CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY),'x') AS v;
SELECT HEX(REGEXP_SUBSTR(CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY),'x')) AS v;
SELECT HEX(REGEXP_REPLACE(CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY),'x','z')) AS v;
SELECT REGEXP_LIKE('xybc',CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY)) AS v;

-- A finite declaration still rejects text patterns.
SELECT REGEXP_LIKE(CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY(11)),'a') AS v;
SELECT REGEXP_LIKE(CAST(REGEXP_SUBSTR('abc','a') AS BINARY),'a') AS v;
SELECT REGEXP_LIKE(CAST(LEFT(REGEXP_REPLACE('abc','a','xy'),1) AS BINARY),'x') AS v;
SELECT REGEXP_LIKE(CAST(REGEXP_REPLACE('abc','a','xy') AS BINARY),_binary'x') AS v;

DROP DATABASE IF EXISTS regexp_replace_34407;
CREATE DATABASE regexp_replace_34407;
USE regexp_replace_34407;
CREATE TABLE regexp_replace_binary_34407 (id INT PRIMARY KEY, s VARCHAR(3), payload TEXT);
INSERT INTO regexp_replace_binary_34407 VALUES (1,'abc','abc'),(2,'bbb','bbb'),(3,NULL,NULL);
SELECT id,REGEXP_LIKE(CAST(REGEXP_REPLACE(s,'a','xy') AS BINARY),'x') AS v FROM regexp_replace_binary_34407 ORDER BY id;
SELECT id,REGEXP_LIKE(CAST(replaced AS BINARY),'x') AS v FROM (SELECT id,REGEXP_REPLACE(s,'a','xy') AS replaced FROM regexp_replace_binary_34407) AS projected ORDER BY id;
SELECT id,REGEXP_LIKE(CAST(payload AS BINARY),'a') AS v FROM regexp_replace_binary_34407 ORDER BY id;
SELECT id,HEX(REGEXP_REPLACE(s,'^|$','xy')) AS v FROM regexp_replace_binary_34407 ORDER BY id;

PREPARE regexp_replace_34407 FROM 'SELECT REGEXP_LIKE(CAST(REGEXP_REPLACE(?,''a'',''xy'') AS BINARY),''x'') AS v';
SET @regexp_replace_34407 = 'abc';
EXECUTE regexp_replace_34407 USING @regexp_replace_34407;
SET @regexp_replace_34407 = 'bbb';
EXECUTE regexp_replace_34407 USING @regexp_replace_34407;
DEALLOCATE PREPARE regexp_replace_34407;

-- RuneX storage keeps the finite VARCHAR byte bound for an unsized BINARY cast.
SET @saved_map_short_char_type_34406 = @@session.map_short_char_type;
SET SESSION map_short_char_type = ON;
CREATE TABLE regexp_runex_34406 (s VARCHAR(3));
SET SESSION map_short_char_type = @saved_map_short_char_type_34406;
INSERT INTO regexp_runex_34406 VALUES ('abc');
SELECT REGEXP_LIKE(CAST(s AS BINARY),'a') AS v FROM regexp_runex_34406;
SELECT REGEXP_LIKE(CAST(s AS BINARY),_binary'a') AS v FROM regexp_runex_34406;
DROP DATABASE regexp_replace_34407;
