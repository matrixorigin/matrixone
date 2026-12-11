-- @suite
-- @case
-- @desc: floating SUM and AVG over duplicate joins, NULLs and prepared inputs
-- @label:bvt

SET optimizer_hints='aggPushDown=1';
DROP DATABASE IF EXISTS float_sum_join;
CREATE DATABASE float_sum_join;
USE float_sum_join;
CREATE TABLE float_bulk_l (id INT PRIMARY KEY, k INT, vf FLOAT, vd DOUBLE);
CREATE TABLE float_bulk_r (id INT PRIMARY KEY, k INT);
INSERT INTO float_bulk_l SELECT result, MOD(result,4), CASE WHEN MOD(result,5)=0 THEN NULL ELSE 1.25 END, CASE WHEN MOD(result,5)=0 THEN NULL ELSE 1.25 END FROM generate_series(1,512) g;
INSERT INTO float_bulk_r SELECT result, MOD(result,4) FROM generate_series(1,3000) g;
SELECT COUNT(*), COUNT(l.vd), SUM(l.vf), AVG(l.vf), SUM(l.vd), AVG(l.vd) FROM float_bulk_l l JOIN float_bulk_r r ON l.k=r.k;
SELECT SUM(DISTINCT l.vd) FROM float_bulk_l l JOIN float_bulk_r r ON l.k=r.k;
SELECT SUM(l.vd) FROM float_bulk_l l LEFT JOIN float_bulk_r r ON l.k=r.k AND r.id<0;
SELECT SUM(l.vd) FROM float_bulk_l l JOIN float_bulk_r r ON l.k=r.k WHERE r.id<0;
PREPARE float_sum_stmt FROM 'SELECT SUM(l.vd) FROM float_bulk_l l JOIN float_bulk_r r ON l.k=r.k WHERE r.id <= ?';
SET @float_sum_limit=20;
EXECUTE float_sum_stmt USING @float_sum_limit;
DEALLOCATE PREPARE float_sum_stmt;
DROP DATABASE float_sum_join;
SET optimizer_hints='';
