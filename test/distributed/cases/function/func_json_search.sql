-- JSON_SEARCH one/all, real locations, case sensitivity and path traversal.
SET @old_sql_mode = @@sql_mode;
SET sql_mode = '';

SELECT JSON_SEARCH('{"a":"x"}', 'one', 'x') AS one_match;
SELECT JSON_SEARCH('{"a":"x"}', 'all', 'x') AS all_single_match;
SELECT JSON_SEARCH('{"a":["x","x"],"one potato":{"x":"x"},"nested":[{"x":"x"}]}', 'all', 'x') AS all_matches;
SELECT JSON_SEARCH('["abc","ABC"]', 'one', 'abc') AS case_exact;
SELECT JSON_SEARCH('["abc","ABC"]', 'one', 'aBc') AS case_mismatch;
SELECT JSON_SEARCH('["ABC"]', 'one', _utf8mb4'abc' COLLATE utf8mb4_general_ci) AS general_ci_match;
SELECT JSON_SEARCH('["É"]', 'one', _utf8mb4'e' COLLATE utf8mb4_unicode_ci) AS unicode_ci_match;
SELECT JSON_SEARCH(JSON_ARRAY(REPEAT(_utf8mb4'É', 4096)), 'one', CONCAT('%', REPEAT('e', 1024), 'z%') COLLATE utf8mb4_unicode_ci) AS unicode_interior_nonmatch;
SELECT JSON_SEARCH(JSON_ARRAY(CONCAT(REPEAT(_utf8mb4'É', 4096), 'z%界tail')), 'one', CONCAT('%', REPEAT('e', 1024), 'z!%%_tail') COLLATE utf8mb4_unicode_ci, '!') AS unicode_interior_match;
SELECT JSON_SEARCH(JSON_ARRAY(CONCAT(REPEAT(_utf8mb4'É', 4096), '界')), 'one', CONCAT('%', REPEAT('e', 1024), '_z!_%') COLLATE utf8mb4_unicode_ci, '!') AS unicode_mixed_nonmatch;
SELECT JSON_SEARCH(JSON_ARRAY(CONCAT(REPEAT(_utf8mb4'É', 4096), '界z_')), 'one', CONCAT('%', REPEAT('e', 1024), '_z!_%') COLLATE utf8mb4_unicode_ci, '!') AS unicode_mixed_match;
SELECT JSON_SEARCH(JSON_ARRAY(CONCAT(REPEAT(_utf8mb4'É', 65536), '界')), 'one', CONCAT('%', REPEAT('e', 1024), '_z!_%') COLLATE utf8mb4_unicode_ci, '!') AS unicode_long_mixed_nonmatch;
SELECT JSON_SEARCH(JSON_ARRAY(CONCAT(REPEAT(_utf8mb4'É', 65536), '界z_')), 'one', CONCAT('%', REPEAT('e', 1024), '_z!_%') COLLATE utf8mb4_unicode_ci, '!') AS unicode_long_mixed_match;
SELECT JSON_SEARCH('["ABC"]', 'one', _utf8mb4'abc' COLLATE utf8mb4_bin) AS binary_mismatch;
SELECT JSON_SEARCH('["ABC"]', 'one', _utf8mb4'abc') AS coercible_mismatch;
SELECT JSON_SEARCH('["ABC"]', 'one', _utf8mb4'abc', _utf8mb4'!' COLLATE utf8mb4_general_ci) AS escape_general_ci;
SELECT JSON_SEARCH('["É"]', 'one', _utf8mb4'e', _utf8mb4'!' COLLATE utf8mb4_unicode_ci) AS escape_unicode_ci;
SELECT JSON_SEARCH('["ABC"]', 'one', _utf8mb4'abc', _utf8mb4'!') AS escape_coercible;
SELECT JSON_SEARCH('[1,"1"]', 'all', 1) AS numeric_string_match;
SELECT JSON_SEARCH('[1]', 'one', 1) AS numeric_leaf_mismatch;
-- JSON patterns use MatrixOne's SQL JSON text, including its canonical object key order.
SELECT JSON_SEARCH('[1,"1"]', 'one', JSON_EXTRACT('1', '$')) AS json_number_pattern;
SELECT JSON_SEARCH(JSON_ARRAY('a', '"a"'), 'one', JSON_EXTRACT('"a"', '$')) AS json_string_pattern;
SELECT JSON_SEARCH(JSON_ARRAY('a', '"A"'), 'one', JSON_EXTRACT('"a"', '$') COLLATE utf8mb4_unicode_ci) AS collated_json_pattern;
SELECT JSON_SEARCH(JSON_ARRAY('{"b": 2, "aa": 1}', '{"aa": 1, "b": 2}'), 'one', JSON_EXTRACT('{"aa":1,"b":2}', '$')) AS json_object_pattern;
SELECT JSON_SEARCH('[null,"null"]', 'one', JSON_EXTRACT('null', '$')) AS json_null_pattern;
SELECT JSON_SEARCH('["null"]', 'one', JSON_EXTRACT('{}', '$.missing')) AS sql_null_pattern;
SELECT JSON_SEARCH('["X","x"]', 'one', _binary'x') AS binary_pattern;
SELECT JSON_SEARCH('["é","x"]', 'one', _binary'_') AS binary_one_byte;
SELECT JSON_SEARCH('["é"]', 'one', _binary'__') AS binary_two_bytes;
SELECT JSON_SEARCH('["é"]', 'one', X'FF') AS binary_non_utf8;
SELECT JSON_SEARCH('[true,"1"]', 'all', TRUE) AS true_pattern;
SELECT JSON_SEARCH('[false,"0"]', 'all', FALSE) AS false_pattern;
SELECT JSON_SEARCH('{"a":"x"}', 'all', 'no-match') IS NULL AS no_match;

-- Overlapping filters are deduplicated and explicit paths are evaluated in source order.
SELECT JSON_SEARCH('{"a":["x","x"]}', 'all', 'x', NULL, '$.a[*]', '$.a[1]') AS overlapping_paths;
SELECT JSON_SEARCH('{"a":{"b":"x"}}', 'one', 'x', NULL, '$.a') AS object_subtree;
SELECT JSON_SEARCH('{"a":[{"b":"x"},"x"]}', 'all', 'x', NULL, '$.a') AS array_subtree;
SELECT JSON_SEARCH('{"a":{"b":"x"}}', 'one', 'x', NULL, '$') AS root_subtree;
SELECT JSON_SEARCH('{"a":"x"}', 'one', 'x', NULL, '$.missing') IS NULL AS missing_path;
SELECT JSON_SEARCH('{"a":"x"}', 'one', 'x', NULL, 'not-a-path') AS invalid_path;
SELECT JSON_SEARCH('{"a":"x"}', 'one', 'x', NULL, '$[0]') IS NULL AS object_no_autowrap;
SELECT JSON_SEARCH('"x"', 'one', 'x', NULL, '$[0 to 1]') IS NULL AS scalar_no_autowrap;
SELECT JSON_UNQUOTE(JSON_EXTRACT('{"\\u0001":"x"}', JSON_UNQUOTE(JSON_SEARCH('{"\\u0001":"x"}', 'one', 'x')))) AS control_key_value;
SELECT JSON_UNQUOTE(JSON_SEARCH('{"🧪":"x"}', 'one', 'x')) = '$."🧪"' AS quoted_symbol_key;
SELECT JSON_UNQUOTE(JSON_EXTRACT('{"你":"x"}', JSON_UNQUOTE(JSON_SEARCH('{"你":"x"}', 'one', 'x')))) AS unicode_key_value;
SELECT JSON_UNQUOTE(JSON_EXTRACT('{"a":"plain","a ":"spaced"}', '$.a ')) AS legacy_spaced_key;
SELECT JSON_UNQUOTE(JSON_EXTRACT(JSON_SET('{"a":"plain","a ":"spaced"}', '$.a ', 'changed'), '$.a ')) AS legacy_updated_key;
SELECT JSON_UNQUOTE(JSON_EXTRACT(JSON_SET('{"a":"plain","a ":"spaced"}', '$.a ', 'changed'), '$.a')) AS legacy_neighbor_key;
SELECT JSON_UNQUOTE(JSON_EXTRACT('{"a ":"search","a�":"legacy"}', '$.a ')) = 'legacy' AS legacy_nbsp_path;
SELECT JSON_UNQUOTE(JSON_EXTRACT('{"a ":"search","a�":"legacy"}', JSON_UNQUOTE(JSON_SEARCH('{"a ":"search","a�":"legacy"}', 'one', 'search')))) = 'search' AS search_nbsp_roundtrip;
SELECT JSON_SEARCH('["x"]', 'one', 'x', NULL, JSON_EXTRACT('{}', '$.missing')) IS NULL AS json_path_sql_null;
SELECT JSON_SEARCH(NULL, 'one', 'x', NULL, JSON_EXTRACT('{"p":1}', '$.p')) IS NULL AS null_document_json_path;
SELECT JSON_SEARCH('["x"]', 'one', 'x', NULL, JSON_EXTRACT('{"p":1}', '$.p')) AS invalid_json_path;
SELECT JSON_SEARCH('{"℘":"x"}', 'one', 'x', NULL, '$.℘') AS identifier_start_path;
SELECT JSON_SEARCH('{"a·b":"x"}', 'one', 'x', NULL, '$.a·b') AS identifier_continue_path;
SELECT JSON_SEARCH('{"🧪":"x"}', 'one', 'x', NULL, '$.🧪') AS unquoted_symbol_key;
SELECT JSON_UNQUOTE(JSON_SEARCH('{"a/b":"x"}', 'one', 'x', NULL, '$."a\\/b"')) = '$."a/b"' AS escaped_slash_key;
SELECT JSON_UNQUOTE(JSON_SEARCH('{"🧪":"x"}', 'one', 'x', NULL, '$."\\ud83e\\uddea"')) = '$."🧪"' AS escaped_surrogate_key;
SELECT JSON_SEARCH('["x"]', 'one', 'x', NULL, '$[last]') AS last_concrete_location;
SELECT JSON_SEARCH('{"a":"x"}', 'one', NULL, NULL, 'not-a-path') AS null_term_bad_path;
SELECT JSON_SEARCH('{"a":"x"}', 'one', NULL, NULL, '$.a') IS NULL AS null_term_valid_path;

-- LIKE wildcards, default/custom escape and NO_BACKSLASH_ESCAPES.
SELECT JSON_SEARCH('["a_b","axb","a%b"]', 'all', 'a!_b', '!') AS custom_escape;
SELECT JSON_SEARCH('["x"]', _binary'one', 'x') AS binary_mode;
SELECT JSON_SEARCH('["a_b","axb"]', 'all', 'a!_b', _binary'!') AS binary_escape;
SELECT JSON_SEARCH('["%","x"]', 'all', X'FF25', CAST(X'FF' AS BINARY(1))) AS folded_binary_escape;
SELECT JSON_SEARCH('["é","x"]', 'one', '_', _binary'!') AS binary_escape_one_byte;
SELECT JSON_SEARCH('["x"]', 'one', _binary'x', _utf8mb4'é') AS binary_pattern_text_escape;
SELECT JSON_SEARCH('["%","x"]', 'all', X'C325', _utf8mb4'é') AS binary_pattern_escape_byte;
SELECT JSON_SEARCH('["ABC"]', 'one', _binary'abc', _utf8mb4'!' COLLATE utf8mb4_general_ci) AS escape_collation_over_binary_pattern;
SELECT JSON_SEARCH('["a_b","axb"]', 'all', 'a1_b', 1) AS numeric_escape;
SELECT JSON_SEARCH('["a_b","axb"]', 'all', _binary'a1_b', 2 - 1) AS folded_numeric_escape;
SELECT JSON_SEARCH('["a_b"]', 'one', 'a1_b', 11) AS long_numeric_escape;
SELECT JSON_SEARCH('["a_b"]', 'one', 'a!_b', CASE WHEN 1 = 1 THEN '!' ELSE JSON_UNQUOTE(JSON_EXTRACT('invalid JSON', '$.a')) END) AS case_escape;
SELECT JSON_SEARCH('["a_b"]', 'one', 'a!_b', LEFT(CONCAT('!', CAST('1x' AS DOUBLE)), 1)) AS warned_valid_escape;
SELECT JSON_SEARCH(NULL, 'one', 'a!_b', LEFT(CONCAT('!', CAST('1x' AS DOUBLE)), 1)) AS null_document_warned_escape;
SHOW WARNINGS;
SELECT JSON_SEARCH('["a_b","axb","a%b"]', 'all', 'a\%b') AS default_escape;
SELECT JSON_SEARCH('["a_b","axb","a%b"]', 'all', 'a\%b', NULL) AS explicit_null_escape;
SELECT JSON_SEARCH('["a_b","axb","a%b"]', 'all', 'a_b', '') AS empty_escape_disabled;

SET sql_mode = 'NO_BACKSLASH_ESCAPES';
SELECT JSON_SEARCH('["a_b","axb","a%b"]', 'all', 'a_b', '') AS empty_escape_nbe;
SELECT JSON_SEARCH('["a_b","axb","a%b"]', 'all', 'a_b', NULL) AS explicit_null_escape_nbe;
SELECT JSON_EXTRACT('{"�":"wrong"}', '$."\ud800"') AS extract_unpaired_high;
SELECT JSON_SEARCH('{"�":"wrong"}', 'one', 'wrong', NULL, '$."\ud800"') AS search_unpaired_high;
SELECT JSON_EXTRACT('{"�":"wrong"}', '$."\udfff"') AS extract_unpaired_low;
SELECT JSON_SEARCH('{"�":"wrong"}', 'one', 'wrong', NULL, '$."\udfff"') AS search_unpaired_low;
SET sql_mode = '';

-- NULL and malformed document/mode/path priority.
SELECT JSON_SEARCH(NULL, 'all', 'x') AS null_document;
SELECT JSON_SEARCH(NULL, 1, 'x') AS null_document_numeric_mode;
SELECT JSON_SEARCH(NULL, JSON_DEPTH('not-json'), 'x') AS null_document_skips_mode_error;
SELECT JSON_SEARCH(NULL, JSON_SEARCH('[]', 'bad', 'x'), 'x') AS null_document_skips_nested_search;
SELECT JSON_SEARCH('[]', JSON_DEPTH('[]'), 'x') AS invalid_computed_mode;
SELECT JSON_SEARCH(_binary'["x"]', JSON_DEPTH('not-json'), 'x') AS binary_document_precedes_mode;
SELECT JSON_SEARCH('["x"]', 1, 'x') AS invalid_numeric_mode;
SELECT JSON_SEARCH('not-json', 1, 'x') AS invalid_document_numeric_mode;
SELECT JSON_SEARCH(NULL, 'invalid-mode', 'x', '', 'not-a-path') IS NULL AS ordered_null;
SELECT JSON_SEARCH(NULL, 'one', 'x', NULL, _binary'$.a') AS null_document_binary_path;
SELECT JSON_SEARCH('{"a":"x"}', NULL, 'x', NULL, _binary'$.a') AS null_mode_binary_path;
SELECT JSON_SEARCH('not-json', 'one', 'x') AS invalid_document;
SELECT JSON_SEARCH(_binary'["x"]', 'one', 'x') AS binary_document;
-- Temporal patterns follow string matching; numeric paths are validated only if reached.
SELECT JSON_SEARCH('["2024-01-02"]', 'one', CAST('2024-01-02' AS DATE)) AS date_pattern;
SELECT JSON_SEARCH('["12:34:56.789"]', 'one', CAST('12:34:56.789' AS TIME(3))) AS time_pattern;
SELECT JSON_SEARCH('["2024-01-02 12:34:56.789"]', 'one', CAST('2024-01-02 12:34:56.789' AS DATETIME(3))) AS datetime_pattern;
SELECT JSON_SEARCH(NULL, 'one', 'x', NULL, 1) AS null_document_numeric_path;
SELECT JSON_SEARCH('["x"]', NULL, 'x', NULL, 1) AS null_mode_numeric_path;
SELECT JSON_SEARCH('["x"]', 'one', 'x', NULL, NULL, 1) AS earlier_null_path;
SELECT JSON_SEARCH('["x"]', 'one', 'x', NULL, 1) AS invalid_numeric_path;
SELECT JSON_SEARCH('["x"]', 'one', 'x', NULL, _binary'$[0]') AS binary_path;
SELECT JSON_SEARCH('{"a":"x"}', 'invalid-mode', 'x') AS invalid_mode;
SELECT JSON_SEARCH('{"a":"x"}', 'one', 'x', NULL, 'a_%_b') AS malformed_path;
SELECT JSON_SEARCH('{"a":"x"}', 'one', 'x', '界!') AS multirune_escape;

-- Resolve matching from the pattern column collation.
DROP TABLE IF EXISTS t_json_search;
CREATE TABLE t_json_search (id INT PRIMARY KEY, doc VARCHAR(1024), term VARCHAR(64) COLLATE utf8mb4_bin, term_ci VARCHAR(64) COLLATE utf8mb4_general_ci, term_unicode VARCHAR(64) COLLATE utf8mb4_unicode_ci);
INSERT INTO t_json_search VALUES
  (1, '{"a":["x","X"]}', 'x', 'x', 'x'),
  (2, '{"a":["x","X"]}', 'X', 'X', 'X'),
  (3, '{"a":["x","X"]}', 'missing', 'missing', 'missing');
SELECT JSON_SEARCH(doc, 'all', term) AS loc FROM t_json_search ORDER BY id;
SELECT JSON_SEARCH(doc, 'all', term_ci) AS ci_loc FROM t_json_search ORDER BY id;
SELECT JSON_SEARCH(doc, 'all', term_unicode COLLATE utf8mb4_unicode_ci) AS unicode_loc FROM t_json_search ORDER BY id;
SELECT JSON_SEARCH(doc, 'one', term_unicode, CAST('!' AS BINARY)) AS binary_tie FROM t_json_search WHERE id = 2;
SELECT JSON_SEARCH(doc, 'one', term_unicode COLLATE utf8mb4_unicode_ci, CAST('!' AS BINARY)) AS explicit_over_binary FROM t_json_search WHERE id = 2;
SELECT JSON_SEARCH(IF(id = 2, NULL, doc), IF(JSON_DEPTH(IF(id = 2, 'not-json', '[]')) = 1, 'one', 'all'), 'x') AS masked_mode FROM t_json_search WHERE id IN (1, 2) ORDER BY id;
SELECT JSON_SEARCH(doc, IF(id = 2, NULL, 'one'), 'x', NULL, CONCAT('$.a[', JSON_DEPTH(IF(id = 2, 'not-json', '[]')) - 1, ']')) AS masked_null_mode FROM t_json_search WHERE id IN (1, 2) ORDER BY id;
SELECT JSON_SEARCH(doc, 'one', 'x', NULL, IF(id = 2, NULL, '$.a'), CONCAT('$.a[', JSON_DEPTH(IF(id = 2, 'not-json', '[]')) - 1, ']')) AS masked_null_path FROM t_json_search WHERE id IN (1, 2) ORDER BY id;
SELECT JSON_SEARCH(doc, 'one', 'x', NULL, 'bad', JSON_DEPTH(IF(id = 2, 'not-json', '[]'))) AS invalid_first_path FROM t_json_search WHERE id = 2;
DROP TABLE t_json_search;
DROP TABLE IF EXISTS t_json_search_bit;
CREATE TABLE t_json_search_bit (id INT PRIMARY KEY, pattern BIT(16));
INSERT INTO t_json_search_bit VALUES (1, b'01111000');
SELECT JSON_SEARCH('["x","\\u0000x","\\u0000X"]', 'one', pattern) AS bit_pattern FROM t_json_search_bit;
DROP TABLE t_json_search_bit;

-- Views support JSON_SEARCH; generated columns and partition definitions reject it.
DROP VIEW IF EXISTS v_json_search;
CREATE VIEW v_json_search AS SELECT JSON_SEARCH('{"a":"x"}', 'one', 'x') AS loc;
SELECT loc FROM v_json_search;
DROP VIEW v_json_search;
DROP VIEW IF EXISTS v_json_search_bad_escape;
CREATE VIEW v_json_search_bad_escape AS SELECT JSON_SEARCH('["x"]', 'one', 'x', CONCAT('!!', CAST('1x' AS DOUBLE))) AS loc;
SELECT COUNT(*) AS invalid_view_residue FROM mo_catalog.mo_tables WHERE reldatabase = DATABASE() AND relname = 'v_json_search_bad_escape';
DROP VIEW IF EXISTS v_json_search_bad_escape;
DROP TABLE IF EXISTS t_json_search_generated;
CREATE TABLE t_json_search_generated (
  g JSON GENERATED ALWAYS AS (JSON_SEARCH('{"a":"x"}', 'one', 'x')) STORED
);
DROP TABLE IF EXISTS t_json_search_generated;
DROP TABLE IF EXISTS t_json_search_partition;
CREATE TABLE t_json_search_partition (doc VARCHAR(32), search_mode VARCHAR(8), term VARCHAR(32)) PARTITION BY HASH(JSON_LENGTH(JSON_SEARCH(doc, search_mode, term))) PARTITIONS 2;
DROP TABLE IF EXISTS t_json_search_partition;
CREATE TABLE t_json_search_partition (doc VARCHAR(32), search_mode VARCHAR(8), term VARCHAR(32)) PARTITION BY HASH(JSON_LENGTH(JSON_SEARCH(doc, search_mode, term)));
DROP TABLE IF EXISTS t_json_search_subhash;
CREATE TABLE t_json_search_subhash (id INT, doc VARCHAR(32)) PARTITION BY HASH(id) PARTITIONS 2 SUBPARTITION BY HASH(JSON_LENGTH(JSON_SEARCH(doc, 'one', 'x'))) SUBPARTITIONS 2;
DROP TABLE IF EXISTS t_json_search_subrange;
CREATE TABLE t_json_search_subrange (id INT, doc VARCHAR(32)) PARTITION BY RANGE(id) SUBPARTITION BY HASH(JSON_LENGTH(JSON_SEARCH(doc, 'one', 'x'))) SUBPARTITIONS 2 (PARTITION p0 VALUES LESS THAN (MAXVALUE));
DROP TABLE IF EXISTS t_json_search_range;
CREATE TABLE t_json_search_range (id INT) PARTITION BY RANGE COLUMNS(id) (PARTITION p1 VALUES LESS THAN (JSON_LENGTH(JSON_SEARCH('["x"]', 'one', 'x'))));
DROP TABLE IF EXISTS t_json_search_list;
CREATE TABLE t_json_search_list (id INT) PARTITION BY LIST COLUMNS(id) (PARTITION p1 VALUES IN (JSON_LENGTH(JSON_SEARCH('["x"]', 'one', 'x'))));
SELECT COUNT(*) AS partition_residue FROM mo_catalog.mo_tables WHERE reldatabase = DATABASE() AND relname IN ('t_json_search_partition', 't_json_search_subhash', 't_json_search_subrange', 't_json_search_range', 't_json_search_list');
DROP TABLE IF EXISTS t_json_search_partition;
DROP TABLE IF EXISTS t_json_search_subhash;
DROP TABLE IF EXISTS t_json_search_subrange;
DROP TABLE IF EXISTS t_json_search_range;
CREATE TABLE t_json_search_range (id INT) PARTITION BY RANGE COLUMNS(id) (PARTITION p0 VALUES LESS THAN (0));
ALTER TABLE t_json_search_range ADD PARTITION (PARTITION p1 VALUES LESS THAN (JSON_LENGTH(JSON_SEARCH('["x"]', 'one', 'x'))));
ALTER TABLE t_json_search_range ADD PARTITION (PARTITION p1 VALUES LESS THAN (1));
DROP TABLE IF EXISTS t_json_search_range;
DROP TABLE IF EXISTS t_json_search_list;
CREATE TABLE t_json_search_list (id INT) PARTITION BY LIST COLUMNS(id) (PARTITION p0 VALUES IN (0));
ALTER TABLE t_json_search_list ADD PARTITION (PARTITION p1 VALUES IN (JSON_LENGTH(JSON_SEARCH('["x"]', 'one', 'x'))));
ALTER TABLE t_json_search_list ADD PARTITION (PARTITION p1 VALUES IN (1));
DROP TABLE IF EXISTS t_json_search_list;

-- Prepared text, path, NULL, mismatch, error and same-statement reuse.
-- The same prepared expression uses the execution SQL mode.
PREPARE json_search_mode FROM 'SELECT JSON_SEARCH(''["a_b","axb"]'', ''all'', CONCAT(''a'', CAST(X''5C'' AS CHAR), ''_b'')) AS loc';
EXECUTE json_search_mode;
SET sql_mode = 'NO_BACKSLASH_ESCAPES';
EXECUTE json_search_mode;
SET sql_mode = '';
EXECUTE json_search_mode;
DEALLOCATE PREPARE json_search_mode;

SET @json_search_doc = '{"a":"x"}';
SET @json_search_term = 'x';
PREPARE json_search_text FROM 'SELECT JSON_SEARCH(?, ''one'', ?) AS loc';
EXECUTE json_search_text USING @json_search_doc, @json_search_term;
SET @json_search_term = 'X';
EXECUTE json_search_text USING @json_search_doc, @json_search_term;
SET @json_search_term = NULL;
EXECUTE json_search_text USING @json_search_doc, @json_search_term;
SET @json_search_term = 'x';
SET @json_search_path = '$.a';
PREPARE json_search_path FROM 'SELECT JSON_SEARCH(?, ''one'', ?, NULL, ?) AS loc';
EXECUTE json_search_path USING @json_search_doc, @json_search_term, @json_search_path;
SET @json_search_number = 1;
PREPARE json_search_number FROM 'SELECT JSON_SEARCH(''[1,"1"]'', ''all'', ?) AS loc';
EXECUTE json_search_number USING @json_search_number;
DEALLOCATE PREPARE json_search_number;
SET @json_search_number = NULL;
DEALLOCATE PREPARE json_search_text;
DEALLOCATE PREPARE json_search_path;

-- An explicitly supplied escape is compile-time constant.
PREPARE json_search_escape FROM 'SELECT JSON_SEARCH(''["a_b"]'', ''one'', ''a!_b'', ?) AS loc';

DROP TABLE IF EXISTS t_json_search_ctas;
CREATE TABLE t_json_search_ctas AS SELECT JSON_SEARCH('{"a":"x"}', 'one', 'x') AS loc;
INSERT INTO t_json_search_ctas SELECT JSON_SEARCH('{"a":"x"}', 'one', 'y');
SELECT loc FROM t_json_search_ctas ORDER BY loc IS NULL;
DROP TABLE t_json_search_ctas;
SELECT COUNT(*) AS residue
FROM information_schema.tables
WHERE table_schema = DATABASE() AND table_name = 't_json_search';
SET sql_mode = @old_sql_mode;
SET @old_sql_mode = NULL;
SET @json_search_doc = NULL;
SET @json_search_term = NULL;
SET @json_search_path = NULL;
