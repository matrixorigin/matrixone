-- @suite
-- @case
-- Verify per-account view_metadata_version defaults, activation guardrails, and DERIVED metadata behavior.
DROP ACCOUNT IF EXISTS bvt_view_mode_acc;
CREATE ACCOUNT bvt_view_mode_acc ADMIN_NAME 'root' IDENTIFIED BY '111';
SELECT account_name, view_metadata_version FROM mo_catalog.mo_account WHERE account_name = 'bvt_view_mode_acc';

-- Reject activation inside an explicit transaction.
BEGIN;
ALTER ACCOUNT bvt_view_mode_acc SET VIEW_METADATA = 'DERIVED';
ROLLBACK;

-- Reject non-DERIVED mode value.
ALTER ACCOUNT bvt_view_mode_acc SET VIEW_METADATA = 'INVALID';

-- @session:id=1&user=bvt_view_mode_acc:root&password=111
CREATE DATABASE app;
USE app;
CREATE TABLE t (a INT, b VARCHAR(10));
INSERT INTO t VALUES (1, 'hello');
CREATE VIEW v AS SELECT a, b FROM t;
CREATE VIEW v_star AS SELECT * FROM t;

-- Non-sys tenant cannot activate DERIVED mode.
ALTER ACCOUNT bvt_view_mode_acc SET VIEW_METADATA = 'DERIVED';

-- @session
ALTER ACCOUNT bvt_view_mode_acc SET VIEW_METADATA = 'DERIVED';
ALTER ACCOUNT bvt_view_mode_acc SET VIEW_METADATA = 'DERIVED';
SELECT account_name, view_metadata_version FROM mo_catalog.mo_account WHERE account_name = 'bvt_view_mode_acc';

-- @session:id=1&user=bvt_view_mode_acc:root&password=111
USE app;
ALTER TABLE app.t MODIFY COLUMN b VARCHAR(50);
ALTER TABLE app.t ADD COLUMN c INT DEFAULT 7;

DESC app.v;
SHOW COLUMNS FROM app.v;
SELECT column_name, column_type FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'v' ORDER BY ordinal_position;
SELECT count(*) FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'v_star';

CREATE TABLE app.sink (a INT, b VARCHAR(50));
INSERT INTO app.sink SELECT a, b FROM app.v;
SELECT a, b FROM app.sink ORDER BY a;

CREATE VIEW app.v2 AS SELECT a, b FROM app.v;
SELECT column_name, column_type FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'v2' ORDER BY ordinal_position;

-- @session
DROP ACCOUNT bvt_view_mode_acc;
