SELECT JSON_ARRAY_APPEND('{"arr":[1,2]}', '$.arr', 3) AS result;
SELECT JSON_ARRAY_APPEND('["a",["b","c"],"d"]', '$[0]', 2) AS result;
SELECT JSON_ARRAY_APPEND('["a",["b","c"],"d"]', '$[1][0]', 3) AS result;
SELECT JSON_ARRAY_APPEND('{"a":1,"b":[2,3],"c":4}', '$.c', 'y') AS result;
SELECT JSON_ARRAY_APPEND('{"a":1}', '$', 'z') AS result;
SELECT JSON_ARRAY_APPEND('{"a":[1]}', '$.missing', 2) AS result;
SELECT JSON_ARRAY_APPEND('{"a":[]}', '$.a', 1, '$.a', 2) AS result;
SELECT JSON_ARRAY_APPEND('{"a":[]}', '$.a', CAST('{"x":1}' AS JSON)) AS result;
SELECT JSON_ARRAY_APPEND(NULL, '$.a', 1) AS result;
SELECT JSON_ARRAY_APPEND('{"a":[]}', NULL, 1) AS result;
SELECT JSON_ARRAY_APPEND('{"a":[]}', '$.a', NULL) AS result;
SELECT JSON_ARRAY_APPEND('[]', '$', NULL) AS result;
SELECT JSON_ARRAY_APPEND('{"a":[]}', '$.*', 1) AS result;
SELECT JSON_ARRAY_APPEND('[]', '$[', 1) AS result;

DROP TABLE IF EXISTS json_array_append_docs;
CREATE TABLE json_array_append_docs (
    id INT PRIMARY KEY,
    doc JSON
);
INSERT INTO json_array_append_docs VALUES (1, '{"arr":[1,2]}');
UPDATE json_array_append_docs
SET doc = JSON_ARRAY_APPEND(doc, '$.arr', 3)
WHERE id = 1;
SELECT * FROM json_array_append_docs;

-- #36237: each value uses the type bound for the current execution.
SET @append_amount = CAST(12.30 AS DECIMAL(12,2));
SET @append_number = 12;
SET @append_text = '12.30';
SET @append_null = NULL;
PREPARE append_values FROM "UPDATE json_array_append_docs SET doc = JSON_ARRAY_APPEND(doc, '$.arr', ?, '$.arr', ?) WHERE id = 1";
EXECUTE append_values USING @append_amount, @append_number;
EXECUTE append_values USING @append_text, @append_null;
DEALLOCATE PREPARE append_values;
SELECT doc, JSON_TYPE(JSON_EXTRACT(doc, '$.arr[3]')) AS amount_type
FROM json_array_append_docs
WHERE JSON_CONTAINS(doc, '12.30', '$.arr') AND 12.30 MEMBER OF(JSON_EXTRACT(doc, '$.arr'));

-- #36509: use the same bindings in constructors and document edits.
SET @json_id = 2;
PREPARE json_values FROM "INSERT INTO json_array_append_docs VALUES (?, JSON_ARRAY(JSON_ARRAY(?), JSON_OBJECT('n', ?), JSON_SET('{}', '$.n', ?), JSON_INSERT('{}', '$.n', ?), JSON_REPLACE(JSON_OBJECT('n', 0), '$.n', ?)))";
EXECUTE json_values USING @json_id, @append_amount, @append_amount, @append_amount, @append_amount, @append_amount;
SET @json_id = 3;
EXECUTE json_values USING @json_id, @append_text, @append_text, @append_text, @append_text, @append_text;
SET @json_id = 4;
EXECUTE json_values USING @json_id, @append_null, @append_null, @append_null, @append_null, @append_null;
DEALLOCATE PREPARE json_values;
SELECT id, doc FROM json_array_append_docs WHERE id > 1 ORDER BY id;
SELECT id FROM json_array_append_docs WHERE id > 1 AND JSON_CONTAINS(doc, '12.30', '$[0]') AND JSON_CONTAINS(doc, '12.30', '$[4].n');
DROP TABLE json_array_append_docs;
