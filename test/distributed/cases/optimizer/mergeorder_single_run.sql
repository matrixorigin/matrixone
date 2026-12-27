-- @suite

-- @case
-- @desc: single resident MergeOrder run preserves exact forwarded rows
-- @label:bvt

drop database if exists mergeorder_single_run_33699;
create database mergeorder_single_run_33699;
use mergeorder_single_run_33699;
set max_dop=1;

SELECT q.n,LENGTH(q.p) AS p_len FROM (
SELECT result AS n,REPEAT(LPAD(CAST(result AS CHAR),5,'0'),256) AS p
FROM generate_series(1,4) g ORDER BY result) q;

SELECT q.n,LENGTH(q.p) AS p_len FROM (
SELECT result AS n,REPEAT(LPAD(CAST(result AS CHAR),5,'0'),256) AS p
FROM generate_series(1,4) g) q;

drop database mergeorder_single_run_33699;
