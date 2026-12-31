-- @case
-- @desc:Prepared constant projections preserve grouped result cardinality
-- @label:bvt
-- @metacmp(false)

DROP DATABASE IF EXISTS prepared_projection_cardinality;
CREATE DATABASE prepared_projection_cardinality;
USE prepared_projection_cardinality;

CREATE TABLE metric_rows(bucket VARCHAR(20), value_col INT);
INSERT INTO metric_rows VALUES ('a', 10), ('b', 20), ('c', 30);
SET save_query_result = ON;

-- A parameter-backed constant is physically one value, but represents every
-- logical row in the grouped output batch.
PREPARE parameter_first FROM
  'SELECT ? AS projection_value, SUM(value_col) AS total FROM metric_rows GROUP BY bucket ORDER BY total';
SET @projection_value = 7;
EXECUTE parameter_first USING @projection_value;
SELECT * FROM result_scan(last_query_id()) AS saved_parameter_first;

-- Reuse the same statement and cover const-null broadcast semantics.
SET @projection_value = NULL;
EXECUTE parameter_first USING @projection_value;
SELECT * FROM result_scan(last_query_id()) AS saved_parameter_null;
DEALLOCATE PREPARE parameter_first;

-- Moving the same parameter away from the first column must not affect row
-- cardinality.
PREPARE parameter_second FROM
  'SELECT bucket, ? AS projection_value, SUM(value_col) AS total FROM metric_rows GROUP BY bucket ORDER BY total';
SET @projection_value = 11;
EXECUTE parameter_second USING @projection_value;
SELECT * FROM result_scan(last_query_id()) AS saved_parameter_second;
DEALLOCATE PREPARE parameter_second;
SET save_query_result = OFF;

-- Nearest non-prepared representation control.
SELECT 7 AS projection_value, SUM(value_col) AS total
FROM metric_rows GROUP BY bucket ORDER BY total;

-- Preserve the broadcast hashmap path fixed by #26843.
PREPARE parameter_group FROM
  'SELECT ? AS projection_value, SUM(value_col) AS total FROM metric_rows GROUP BY ?';
SET @projection_value = 13, @group_value = 17;
EXECUTE parameter_group USING @projection_value, @group_value;
DEALLOCATE PREPARE parameter_group;

-- An ordered INSERT must materialize the prepared label for both rows.
CREATE TABLE pending_tasks (
  id BIGINT UNSIGNED NOT NULL PRIMARY KEY AUTO_INCREMENT,
  upgrade_id BIGINT UNSIGNED NOT NULL,
  INDEX by_upgrade (upgrade_id)
);
INSERT INTO pending_tasks (id, upgrade_id) VALUES (2, 42), (1, 42);
CREATE TABLE saved_events (
  id BIGINT UNSIGNED NOT NULL PRIMARY KEY AUTO_INCREMENT,
  task_id BIGINT UNSIGNED NOT NULL,
  label VARCHAR(32) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  INDEX by_task (task_id, created_at),
  INDEX by_label (label, created_at)
);
PREPARE capture_labels FROM
  'INSERT INTO saved_events (task_id, label, created_at)
   SELECT t.id, ?, CURRENT_TIMESTAMP() FROM pending_tasks t
   WHERE t.upgrade_id = ? AND NOT EXISTS (
     SELECT 1 FROM saved_events e WHERE e.task_id = t.id AND e.label = ?
   )
   ORDER BY t.id';
SET @projection_value = 'created', @upgrade_id = 42;
EXECUTE capture_labels USING @projection_value, @upgrade_id, @projection_value;
EXECUTE capture_labels USING @projection_value, @upgrade_id, @projection_value;
SELECT task_id, label FROM saved_events ORDER BY task_id;
DEALLOCATE PREPARE capture_labels;

-- The first execution broadcasts one value. NULL makes the same expression
-- read a distinct fallback from each row on the next execution.
CREATE TABLE fallback_rows(id INT PRIMARY KEY, d INT, hit INT);
INSERT INTO fallback_rows VALUES (1, 7, 0), (2, 8, 0);
PREPARE fill_hits FROM 'UPDATE fallback_rows SET hit = COALESCE(?, d)';
SET @p = 19;
EXECUTE fill_hits USING @p;
SELECT hit FROM fallback_rows ORDER BY id;
SET @p = NULL;
EXECUTE fill_hits USING @p;
SELECT hit FROM fallback_rows ORDER BY id;
DEALLOCATE PREPARE fill_hits;

DROP DATABASE prepared_projection_cardinality;
