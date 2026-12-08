-- Ordered UNION ALL TopN must not duplicate user-visible diagnostics.
SET SESSION sql_mode = 'ERROR_FOR_DIVISION_BY_ZERO';
SELECT v FROM (SELECT 0 AS v UNION ALL SELECT 1 AS v) u ORDER BY v, 1/v LIMIT 1;
SELECT @@session.warning_count;

-- Dynamic LIMIT expressions stay on the global TopN.
PREPARE p FROM 'SELECT a FROM (SELECT 0 AS a UNION ALL SELECT 1 AS a) u ORDER BY a LIMIT @page_size';
SET @page_size = '1';
EXECUTE p;
SELECT @@session.warning_count;
SET @page_size = '-1';
EXECUTE p;
DEALLOCATE PREPARE p;
