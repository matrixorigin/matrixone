SET @decimal_values_saved_mode = @@session.sql_mode;
SET @decimal_values_saved_div = @@session.div_precision_increment;
SET SESSION sql_mode = 'STRICT_TRANS_TABLES';
SET SESSION div_precision_increment = 4;
DROP DATABASE IF EXISTS decimal_values_expression;
CREATE DATABASE decimal_values_expression;
USE decimal_values_expression;
CREATE TABLE d (id INT PRIMARY KEY, v DECIMAL(5,4) DEFAULT 1.2345, KEY iv(v));

-- 输入先按源精度求值，列赋值再舍入。
INSERT INTO d VALUES (1, 0.00004 + 0.00004);
INSERT INTO d SELECT 2, 0.00004 + 0.00004;
INSERT INTO d VALUES (3,0.00005+0.00005),(4,-(0.00004+0.00004)),(5,(-0.00005)+(-0.00005)),(6,NULL),(7,DEFAULT);
-- @metacmp(true)
SELECT id,v FROM d ORDER BY id;

-- 覆盖已有键的 REPLACE、函数嵌套和非 VALUES 对照。
REPLACE INTO d VALUES (1,0.00004+0.00004),(3,0.00005+0.00005),(8,(0.00004+0.00004)*2);
REPLACE INTO d SELECT 9, 0.00005+0.00005;
UPDATE d SET v=0.00004+0.00004 WHERE id=7;
INSERT INTO d VALUES (10,MOD(0.00016,0.00010)),(11,ABS(0.00004+0.00004)),(12,ABS(0.00004)+0.00004);
REPLACE INTO d SET id=13,v=v+0.00004+0.00004;
SELECT id,v FROM d ORDER BY id;

-- 显式宽 CAST 保留输入精度，显式窄 CAST 按其声明舍入。
INSERT INTO d VALUES
    (14,CAST(0.00004 AS DECIMAL(10,5))+CAST(0.00004 AS DECIMAL(10,5))),
    (15,CAST(0.00004+0.00004 AS DECIMAL(10,5))),
    (16,CAST(0.00004 AS DECIMAL(5,4))+CAST(0.00004 AS DECIMAL(5,4))),
    (17,CAST(0.00005 AS DECIMAL(5,4))+CAST(0.00005 AS DECIMAL(5,4)));
INSERT INTO d VALUES (18,10.0/3),(19,10.0-9.0),(20,9.0/3),(21,10/3);
INSERT INTO d SELECT 22,10.0/3;
INSERT INTO d VALUES (23,18446744073709551617-18446744073709551616),(24,0.00004),(25,((0.00005)));
SELECT id,v FROM d WHERE id BETWEEN 14 AND 25 ORDER BY id;

-- 真正进位越界仍会拒绝整条写入，随后可用同一键写入。
INSERT INTO d VALUES (26,0.00004+0.00004),(27,9.99994+0.00001),(28,0.00005+0.00005);
SELECT id,v FROM d WHERE id BETWEEN 26 AND 28 ORDER BY id;
REPLACE INTO d VALUES (8,0.00004+0.00004),(27,9.9999+0.0001);
SELECT id,v FROM d WHERE id IN (8,27) ORDER BY id;
INSERT INTO d VALUES (26,9.99994+0.00000);
SELECT id,v FROM d WHERE id=26 ORDER BY id;

-- 显式 CAST 必须检查自己的范围，即使外层表达式的结果能存入目标列。
INSERT INTO d VALUES (27,CAST(10.0 AS DECIMAL(5,4))+0.0);
REPLACE INTO d VALUES (8,3.1),(28,CAST(-10.0 AS DECIMAL(5,4))+1.0);
INSERT INTO d SELECT 27,CAST(10 AS DECIMAL(5,4))+0.0;
SELECT id,v FROM d WHERE id IN (8,27,28) ORDER BY id;

-- 无唯一键的 ODKU 使用另一条 VALUES 绑定入口。
CREATE TABLE nk (v DECIMAL(5,4));
INSERT INTO nk(v) VALUES (0.00004+0.00004),(0.00005+0.00005) ON DUPLICATE KEY UPDATE v=VALUES(v);
SELECT v FROM nk ORDER BY v;

-- 分别执行只有字面量和带绑定参数的预处理语句。
PREPARE decimal_values_literal FROM 'REPLACE INTO d VALUES (29,0.00004+0.00004)';
EXECUTE decimal_values_literal;
EXECUTE decimal_values_literal;
DEALLOCATE PREPARE decimal_values_literal;
SELECT id,v FROM d WHERE id=29 ORDER BY id;
PREPARE decimal_values_bound FROM 'REPLACE INTO d VALUES (30,?+0.00004)';
SET @decimal_values_param=CAST(0.00004 AS DECIMAL(10,5));
EXECUTE decimal_values_bound USING @decimal_values_param;
SELECT id,v FROM d WHERE id=30 ORDER BY id;
SET @decimal_values_param=CAST(0.00011 AS DECIMAL(10,5));
EXECUTE decimal_values_bound USING @decimal_values_param;
SELECT id,v FROM d WHERE id=30 ORDER BY id;
SET @decimal_values_param=NULL;
EXECUTE decimal_values_bound USING @decimal_values_param;
SELECT id,v FROM d WHERE id=30 ORDER BY id;
DEALLOCATE PREPARE decimal_values_bound;

DROP DATABASE decimal_values_expression;
SET SESSION div_precision_increment = @decimal_values_saved_div;
SET SESSION sql_mode = @decimal_values_saved_mode;
SELECT @@session.sql_mode=@decimal_values_saved_mode AS mode_restored,
       @@session.div_precision_increment=@decimal_values_saved_div AS div_restored;
SET @decimal_values_param=NULL,@decimal_values_saved_mode=NULL,@decimal_values_saved_div=NULL;
