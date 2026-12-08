-- Ordered UNION ALL TopN must not duplicate user-visible diagnostics.
SET @union_all_topn_saved_sql_mode = @@session.sql_mode;
SET SESSION sql_mode = 'ERROR_FOR_DIVISION_BY_ZERO';
SELECT v FROM (SELECT 0 AS v UNION ALL SELECT 1 AS v) u ORDER BY v, 1/v LIMIT 1;
SELECT @@session.warning_count;

-- Dynamic LIMIT expressions stay on the global TopN.
PREPARE union_all_topn_stmt FROM 'SELECT a FROM (SELECT 0 AS a UNION ALL SELECT 1 AS a) u ORDER BY a LIMIT @union_all_topn_page_size';
SET @union_all_topn_page_size = '1';
EXECUTE union_all_topn_stmt;
SELECT @@session.warning_count;
SET @union_all_topn_page_size = '-1';
EXECUTE union_all_topn_stmt;
DEALLOCATE PREPARE union_all_topn_stmt;
SET SESSION sql_mode = @union_all_topn_saved_sql_mode;
SET @union_all_topn_saved_sql_mode = NULL;
SET @union_all_topn_page_size = NULL;
