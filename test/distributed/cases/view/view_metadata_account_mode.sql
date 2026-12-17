-- @suite
-- @case
-- Verify per-account view_metadata_version defaults, activation guardrails, and DERIVED metadata behavior.
DROP ACCOUNT IF EXISTS bvt_view_mode_acc;
DROP PUBLICATION IF EXISTS bvt_view_mode_pub;
DROP DATABASE IF EXISTS bvt_view_mode_pub_db;
CREATE ACCOUNT bvt_view_mode_acc ADMIN_NAME 'root' IDENTIFIED BY '111';
SELECT account_name, view_metadata_version FROM mo_catalog.mo_account WHERE account_name = 'bvt_view_mode_acc';

CREATE DATABASE bvt_view_mode_pub_db;
CREATE TABLE bvt_view_mode_pub_db.pub_t (id INT, note VARCHAR(10));
CREATE VIEW bvt_view_mode_pub_db.pub_v AS SELECT id, note FROM bvt_view_mode_pub_db.pub_t;
CREATE PUBLICATION bvt_view_mode_pub DATABASE bvt_view_mode_pub_db ACCOUNT bvt_view_mode_acc;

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

-- Compat-mode subscription and SHOW predicate control before DERIVED activation.
CREATE VIEW v_empty AS SELECT a, b FROM t WHERE a < 0;
SHOW TABLES FROM app WHERE EXISTS (SELECT 1 FROM app.v);
SHOW TABLES FROM app WHERE EXISTS (SELECT 1 FROM app.v_empty);
SHOW TABLE_VALUES FROM app.v;
CREATE DATABASE sub_app FROM sys PUBLICATION bvt_view_mode_pub;
SELECT column_name, column_type FROM information_schema.columns WHERE table_schema = 'sub_app' AND table_name = 'pub_v' ORDER BY ordinal_position;

-- Non-sys tenant cannot activate DERIVED mode.
ALTER ACCOUNT bvt_view_mode_acc SET VIEW_METADATA = 'DERIVED';

-- @session
ALTER ACCOUNT bvt_view_mode_acc SET VIEW_METADATA = 'DERIVED';
ALTER ACCOUNT bvt_view_mode_acc SET VIEW_METADATA = 'DERIVED';
SELECT account_name, view_metadata_version FROM mo_catalog.mo_account WHERE account_name = 'bvt_view_mode_acc';
ALTER TABLE bvt_view_mode_pub_db.pub_t MODIFY COLUMN note VARCHAR(40);

-- @session:id=1&user=bvt_view_mode_acc:root&password=111
USE app;
ALTER TABLE app.t MODIFY COLUMN b VARCHAR(50);
ALTER TABLE app.t ADD COLUMN c INT DEFAULT 7;

DESC app.v;
SHOW COLUMNS FROM app.v;
SELECT column_name, column_type FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'v' ORDER BY ordinal_position;
SELECT count(*) FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'v_star';
SELECT column_name, column_type FROM information_schema.columns WHERE table_schema = 'sub_app' AND table_name = 'pub_v' ORDER BY ordinal_position;

CREATE TABLE app.sink (a INT, b VARCHAR(50));
INSERT INTO app.sink SELECT a, b FROM app.v;
SELECT a, b FROM app.sink ORDER BY a;

CREATE VIEW app.v2 AS SELECT a, b FROM app.v;
SELECT column_name, column_type FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'v2' ORDER BY ordinal_position;
SHOW TABLES FROM app WHERE EXISTS (SELECT 1 FROM app.v);
SHOW TABLES FROM app WHERE EXISTS (SELECT 1 FROM app.v_empty);
SHOW TABLE_VALUES FROM app.v;
SHOW SNAPSHOTS WHERE EXISTS (SELECT 1 FROM app.v);

CREATE ROLE r_view_user;
CREATE USER u_view IDENTIFIED BY '111' DEFAULT ROLE r_view_user;
GRANT SHOW TABLES ON DATABASE app TO r_view_user;
GRANT SELECT ON VIEW app.v TO r_view_user;
GRANT ALL ON TABLE app.t TO r_view_user;

-- @session:id=2&user=bvt_view_mode_acc:u_view:r_view_user&password=111
SELECT t.a FROM app.t AS t JOIN app.v AS v ON t.a = v.a;
SHOW TABLES FROM app WHERE EXISTS (SELECT 1 FROM app.v);

-- @session:id=1&user=bvt_view_mode_acc:root&password=111
CREATE ROLE r_view_upd;
CREATE USER u_view_upd IDENTIFIED BY '111' DEFAULT ROLE r_view_upd;
GRANT UPDATE ON TABLE app.sink TO r_view_upd;
GRANT SELECT ON VIEW app.v TO r_view_upd;

-- @session:id=3&user=bvt_view_mode_acc:u_view_upd:r_view_upd&password=111
UPDATE app.sink SET a = 2 WHERE EXISTS (SELECT 1 FROM app.v);

-- @session:id=1&user=bvt_view_mode_acc:root&password=111
SELECT a, b FROM app.sink ORDER BY a;

CREATE ROLE r_view_del;
CREATE USER u_view_del IDENTIFIED BY '111' DEFAULT ROLE r_view_del;
GRANT DELETE ON TABLE app.sink TO r_view_del;
GRANT SELECT ON VIEW app.v TO r_view_del;

-- @session:id=4&user=bvt_view_mode_acc:u_view_del:r_view_del&password=111
DELETE s FROM app.sink AS s JOIN app.v AS v ON s.b = v.b;

-- @session:id=1&user=bvt_view_mode_acc:root&password=111
SELECT a, b FROM app.sink ORDER BY a;

-- @session
DROP ACCOUNT bvt_view_mode_acc;
DROP PUBLICATION bvt_view_mode_pub;
DROP DATABASE bvt_view_mode_pub_db;
