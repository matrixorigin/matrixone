drop database if exists db9;
create database db9;
use db9;

DROP TABLE IF EXISTS emp;
create table emp(
empno int unsigned auto_increment COMMENT '雇员编号',
ename varchar(15) COMMENT '雇员姓名',
job varchar(10) COMMENT '雇员职位',
mgr int unsigned COMMENT '雇员对应的领导的编号',
hiredate date COMMENT '雇员的雇佣日期',
sal decimal(7,2) COMMENT '雇员的基本工资',
comm decimal(7,2) COMMENT '奖金',
deptno int unsigned COMMENT '所在部门',
primary key(empno)
) COMMENT='雇员表';

desc emp;
show columns from emp;
show full columns from emp;
show columns from emp like 'e%';

create view v1 as select empno, ename, job from emp;
desc v1;
show columns from v1;
show full columns from v1;
show columns from v1 like 'e%';

CREATE TABLE collations (
  b1 TINYBLOB, b2 BLOB, b3 MEDIUMBLOB, b4 LONGBLOB,
  fixed_bytes BINARY(4), bytes VARBINARY(8), i INT, d DOUBLE,
  day_col DATE, dt DATETIME, doc JSON,
  `pct%s` VARCHAR(10) COLLATE utf8mb4_unicode_ci,
  explicit_general ENUM('a','b') COLLATE utf8mb4_general_ci,
  explicit_enum_bin ENUM('a','b') COLLATE utf8mb4_bin,
  explicit_set_general SET('a','b') COLLATE utf8mb4_general_ci,
  explicit_set SET('a','b') COLLATE utf8mb4_bin,
  explicit_0900 CHAR(4) COLLATE utf8mb4_0900_ai_ci,
  explicit_general_text TEXT COLLATE utf8mb4_general_ci,
  explicit_bin TEXT COLLATE utf8mb4_bin,
  t1 TINYTEXT, t2 TEXT, t3 MEDIUMTEXT, t4 LONGTEXT
) COLLATE utf8mb4_bin;
SHOW FULL COLUMNS FROM collations;
SELECT COLUMN_NAME, CHARACTER_SET_NAME, COLLATION_NAME FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = 'db9' AND TABLE_NAME = 'collations' AND COLUMN_NAME IN ('pct%s', 'b2')
ORDER BY COLUMN_NAME;
CREATE TABLE inherited_collation (v VARCHAR(10), t TEXT) COLLATE=utf8mb4_unicode_ci;
SHOW CREATE TABLE inherited_collation;
SHOW FULL COLUMNS FROM inherited_collation;
ALTER TABLE inherited_collation ADD COLUMN a VARCHAR(10) COLLATE utf8mb4_general_ci,
  ADD COLUMN u VARCHAR(10) COLLATE utf8mb4_unicode_ci;
ALTER TABLE inherited_collation MODIFY COLUMN v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci;
ALTER TABLE inherited_collation RENAME COLUMN u TO u_renamed;
SHOW FULL COLUMNS FROM inherited_collation;
CREATE TABLE copied_collation LIKE inherited_collation;
SHOW FULL COLUMNS FROM copied_collation;
CREATE TABLE inplace_collation (
  c1 VARCHAR(10) COLLATE utf8mb4_bin,
  e ENUM('a') CHARACTER SET utf8mb4,
  s SET('a') CHARACTER SET utf8mb4,
  d DATALINK
) COLLATE utf8mb4_general_ci;
INSERT INTO inplace_collation VALUES ('AbC', 'a', 'a', NULL);
ALTER TABLE inplace_collation RENAME COLUMN c1 TO c2, ALGORITHM=INPLACE;
SHOW FULL COLUMNS FROM inplace_collation;
ALTER TABLE inplace_collation MODIFY COLUMN c2 VARCHAR(10), ALGORITHM=INPLACE;
SHOW FULL COLUMNS FROM inplace_collation;
SELECT c2 FROM inplace_collation;

SET @show5_saved_sql_mode = @@sql_mode;
SET sql_mode = 'ANSI_QUOTES';
CREATE TABLE ansi_collation ("pct%s" VARCHAR(10) COLLATE utf8mb4_unicode_ci, plain VARCHAR(10));
SET sql_mode = '';
SHOW FULL COLUMNS FROM ansi_collation;
SHOW CREATE TABLE ansi_collation;
CREATE TABLE ansi_collation_replay (
  `pct%s` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `plain` varchar(10) DEFAULT NULL
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
SHOW FULL COLUMNS FROM ansi_collation_replay;

SET sql_mode = 'ANSI_QUOTES,NO_BACKSLASH_ESCAPES';
SET @ansi_comment_ddl = CONCAT('CREATE TABLE ansi_comment ("pct%s" VARCHAR(10) COLLATE utf8mb4_unicode_ci COMMENT ',
  CHAR(39), 'x', CHAR(92), CHAR(39), ')');
PREPARE ansi_comment_stmt FROM @ansi_comment_ddl;
EXECUTE ansi_comment_stmt;
DEALLOCATE PREPARE ansi_comment_stmt;
SET sql_mode = '';
SHOW FULL COLUMNS FROM ansi_comment;
SET sql_mode = @show5_saved_sql_mode;
CREATE TEMPORARY TABLE temp_floats (`pct%s` DOUBLE, f FLOAT, p FLOAT(16), s DOUBLE(8,2));
DESC temp_floats;
DROP TEMPORARY TABLE temp_floats;

DROP TABLE emp;
DROP database db9;
