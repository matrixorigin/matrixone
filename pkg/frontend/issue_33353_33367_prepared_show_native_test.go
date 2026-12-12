//go:build integration

// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// Maintained native regression for issues #33353 and #33367: server-side SQL
// prepared SHOW statements must keep validating the target their EXECUTE
// depends on across committed cross-session DDL and named-snapshot lifecycle
// changes, while the same original prepared handle stays in use.
//
// Coverage beyond the issue reproductions, required by the dependency capture:
//   - origin: unqualified forms prepared in the FIRST database stay bound to
//     that database's object after the session USEs a SECOND database with a
//     same-name distinguishable table, agreeing with the pre-existing prepared
//     SHOW COLUMNS surface at the same boundary;
//   - authorization: a restricted role receives exactly its direct controls'
//     outcomes through its prepared handle at invalidation boundaries,
//     including an inaccessible target and a mid-test revoked grant, so the
//     invalidation rebuild can never out-authorize the direct route;
//   - metadata: SHOW CREATE TABLE over a view (the delegation route) refreshes
//     like the direct SHOW CREATE VIEW spelling after a committed view
//     redefinition.
//
// Every fixture is bounded (<=3 rows); ordering is explicit statements on
// separate sessions, no sleeps; cleanup runs on all exits via t.Cleanup.

func issue3335xExec(t *testing.T, ctx context.Context, db *sql.DB, query string) {
	t.Helper()
	_, err := db.ExecContext(ctx, query)
	require.NoError(t, err, "exec: %s", query)
}

// issue3335xBestEffort issues cleanup from deferred contexts. It never fails
// the test: an earlier failed step may already have removed the object.
func issue3335xBestEffort(ctx context.Context, db *sql.DB, query string) {
	_, _ = db.ExecContext(ctx, query)
}

// issue3335xRows renders every cell as text; every assertion here only compares
// strings, so equal results are equal text. "<nil>" keeps SQL NULL distinct
// from the empty string and SQL 'NULL' markers.
func issue3335xRows(t *testing.T, ctx context.Context, db *sql.DB, query string) [][]string {
	t.Helper()
	rows, err := db.QueryContext(ctx, query)
	require.NoError(t, err, "query: %s", query)
	defer func() { require.NoError(t, rows.Close()) }()
	cols, err := rows.Columns()
	require.NoError(t, err)
	var out [][]string
	for rows.Next() {
		raw := make([]any, len(cols))
		for i := range raw {
			raw[i] = new(any)
		}
		require.NoError(t, rows.Scan(raw...))
		row := make([]string, len(cols))
		for i, cellRaw := range raw {
			cell := cellRaw.(*any)
			switch value := (*cell).(type) {
			case nil:
				row[i] = "<nil>"
			case []byte:
				row[i] = string(value)
			default:
				row[i] = fmt.Sprintf("%v", value)
			}
		}
		out = append(out, row)
	}
	require.NoError(t, rows.Err(), "query: %s", query)
	return out
}

// issue3335xQueryErr runs a result-set statement and returns its error, so
// failure-path assertions compare the exact wire error a client observes while
// staying inside the subtest's bounded context.
func issue3335xQueryErr(ctx context.Context, db *sql.DB, query string) error {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	return rows.Err()
}

// issue3335xShowIndexKeys reduces SHOW INDEX rows to the Key_name column so
// assertions do not depend on how auxiliary metadata columns render.
func issue3335xShowIndexKeys(rows [][]string) []string {
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, row[2])
	}
	return out
}

func issue3335xText(rows [][]string) string {
	out := ""
	for i, row := range rows {
		if i > 0 {
			out += "\n"
		}
		out += fmt.Sprintf("%v", row)
	}
	return out
}

// issue3335xMysqlErrNo returns the wire error number behind a failed
// statement, pinning error-class comparisons to the protocol code.
func issue3335xMysqlErrNo(t *testing.T, err error) int {
	t.Helper()
	require.Error(t, err, "expected a failed statement")
	var mysqlErr *mysql.MySQLError
	require.True(t, errors.As(err, &mysqlErr),
		"expected a MySQL protocol error, got: %v", err)
	return int(mysqlErr.Number)
}

// issue3335xSession opens one independent mysql-protocol session. MaxOpenConns(1)
// keeps each SQL-level PREPARE/EXECUTE pair on one session, because SQL prepared
// statements are session state.
func issue3335xSession(t *testing.T, ctx context.Context, cn embed.ServiceOperator, credentials, database string) *sql.DB {
	t.Helper()
	db := openNativeViewSchemaSQL(t, ctx, cn, credentials, database)
	db.SetMaxOpenConns(1)
	return db
}

// TestIssue33353PreparedShowInvalidationNative drives SQL-prepared SHOW
// statements through committed cross-session catalog changes on a real CN.
func TestIssue33353PreparedShowInvalidationNative(t *testing.T) {
	runNativeViewSchemaCluster(t, func(cn embed.ServiceOperator, svc cnservice.Service) {
		t.Run("copy_alter_refreshes_same_original_handle", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin := issue3335xSession(t, ctx, cn, "dump:111", "")
			ddl := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() { issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_copy") }()

			issue3335xExec(t, ctx, admin, "create database e3335x_copy")
			issue3335xExec(t, ctx, admin, "create table e3335x_copy.t(a int, b int)")

			// The prepared-statement session adopts its database the same way
			// the issue reproduction does: an explicit USE after creation.
			prep := issue3335xSession(t, ctx, cn, "dump:111", "")
			issue3335xExec(t, ctx, prep, "use e3335x_copy")

			issue3335xExec(t, ctx, prep, "prepare p_create from 'SHOW CREATE TABLE t'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_create") }()
			issue3335xExec(t, ctx, prep, "prepare p_columns from 'SHOW COLUMNS FROM t'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_columns") }()
			warmCreate := issue3335xRows(t, ctx, prep, "execute p_create")
			require.Contains(t, issue3335xText(warmCreate), "`b` int")
			require.NotContains(t, issue3335xText(warmCreate), "`c` int",
				"fixture must not contain c before the ALTER")
			issue3335xExec(t, ctx, prep, "execute p_columns")

			issue3335xExec(t, ctx, ddl,
				"alter table e3335x_copy.t algorithm=copy, add column c int default 7")

			post := issue3335xRows(t, ctx, prep, "execute p_create")
			direct := issue3335xRows(t, ctx, prep, "show create table t")
			issue3335xExec(t, ctx, prep, "prepare f_create from 'SHOW CREATE TABLE t'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare f_create") }()
			fresh := issue3335xRows(t, ctx, prep, "execute f_create")
			columns := issue3335xRows(t, ctx, prep, "execute p_columns")
			require.Contains(t, issue3335xText(post), "`c` int DEFAULT 7",
				"the same original handle must show the committed COPY ADD definition")
			require.Equal(t, direct, post, "prepared SHOW CREATE must equal direct control after COPY ADD")
			require.Equal(t, fresh, post, "prepared SHOW CREATE must equal the fresh control after COPY ADD")
			require.Contains(t, issue3335xText(columns), "c", "prepared SHOW COLUMNS keeps the positive-control")

			issue3335xExec(t, ctx, ddl,
				"alter table e3335x_copy.t algorithm=copy, rename column c to c_renamed")

			postRename := issue3335xRows(t, ctx, prep, "execute p_create")
			directRename := issue3335xRows(t, ctx, prep, "show create table t")
			require.Equal(t, directRename, postRename,
				"prepared SHOW CREATE must equal direct control after COPY RENAME")
			require.Contains(t, issue3335xText(postRename), "`c_renamed` int DEFAULT 7")
			require.NotContains(t, issue3335xText(postRename), "`c` int",
				"renamed column spelling must leave the handle")
		})

		t.Run("unqualified_origin_survives_use_of_second_db", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin := issue3335xSession(t, ctx, cn, "dump:111", "")
			ddl := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() {
				issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_o1")
				issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_o2")
			}()

			issue3335xExec(t, ctx, admin, "create database e3335x_o1")
			issue3335xExec(t, ctx, admin,
				"create table e3335x_o1.t(a int, v int, key idx_o1(v))")
			issue3335xExec(t, ctx, admin, "create database e3335x_o2")
			issue3335xExec(t, ctx, admin,
				"create table e3335x_o2.t(a int, w int, key idx_o2(w))")

			// The unqualified forms are prepared in the FIRST database, adopted
			// through an explicit USE after the fixture exists.
			prep := issue3335xSession(t, ctx, cn, "dump:111", "")
			issue3335xExec(t, ctx, prep, "use e3335x_o1")

			// Unqualified forms are prepared in the FIRST database: one handle
			// per affected surface, plus the pre-existing SHOW COLUMNS control.
			issue3335xExec(t, ctx, prep, "prepare p_create from 'SHOW CREATE TABLE t'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_create") }()
			issue3335xExec(t, ctx, prep, "prepare p_idx from 'SHOW INDEX FROM t'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_idx") }()
			issue3335xExec(t, ctx, prep, "prepare p_cols from 'SHOW COLUMNS FROM t'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_cols") }()
			warmCreate := issue3335xRows(t, ctx, prep, "execute p_create")
			require.Contains(t, issue3335xText(warmCreate), "`v` int",
				"the unqualified SHOW CREATE handle must warm on the FIRST database's definition")
			require.NotContains(t, issue3335xText(warmCreate), "`w` int")
			warmIdx := issue3335xRows(t, ctx, prep, "execute p_idx")
			require.Equal(t, []string{"idx_o1"}, issue3335xShowIndexKeys(warmIdx))
			warmCols := issue3335xRows(t, ctx, prep, "execute p_cols")

			// The ORIGINAL session now defaults to the SECOND database, whose
			// same-name table is distinguishable by both its index and columns.
			issue3335xExec(t, ctx, prep, "use e3335x_o2")

			// Cross-session, committed, decisive first-table change while the
			// second same-name table exists: the original is dropped and
			// recreated with a different primary key and a new index, so the
			// captured dependency still tracks e3335x_o1.t after the USE and
			// every surface changes observably across the replan.
			issue3335xExec(t, ctx, ddl, "drop table e3335x_o1.t")
			issue3335xExec(t, ctx, ddl,
				"create table e3335x_o1.t(id int primary key, v int, key idx_o1b(v))")

			postCreate := issue3335xRows(t, ctx, prep, "execute p_create")
			postIdx := issue3335xRows(t, ctx, prep, "execute p_idx")
			postCols := issue3335xRows(t, ctx, prep, "execute p_cols")

			// The current qualified definitions of both same-name candidates
			// in the same session state after the USE.
			firstCreate := issue3335xRows(t, ctx, prep, "show create table e3335x_o1.t")
			secondCreate := issue3335xRows(t, ctx, prep, "show create table t")
			firstIdx := issue3335xRows(t, ctx, prep, "show index from e3335x_o1.t")
			secondIdx := issue3335xRows(t, ctx, prep, "show index from t")
			firstCols := issue3335xRows(t, ctx, prep, "show columns from e3335x_o1.t")
			secondCols := issue3335xRows(t, ctx, prep, "show columns from t")
			t.Logf("origin boundary: warm create=%v warm cols=%v post create=%v post idx=%v post cols=%v first create=%v second create=%v first idx=%v second idx=%v",
				warmCreate, warmCols, postCreate, postIdx, postCols, firstCreate, secondCreate, firstIdx, secondIdx)

			// The invalidation must fire through the FIRST database's binding:
			// the warmed generation cannot survive the committed recreate.
			require.NotEqual(t, warmCreate, postCreate,
				"the FIRST database's committed recreate must replan the unqualified SHOW CREATE handle")

			// Exact origin: after USE of the second database, each unqualified
			// handle prepared in the FIRST database returns the FIRST
			// database's current qualified result, byte for byte.
			require.Equal(t, firstCreate, postCreate,
				"prepared SHOW CREATE must equal the FIRST database's current qualified result after USE")
			require.Equal(t, firstIdx, postIdx,
				"prepared SHOW INDEX must equal the FIRST database's current qualified result after USE")
			require.Equal(t, firstCols, postCols,
				"prepared SHOW COLUMNS must equal the FIRST database's current qualified result after USE")

			// Exact second-DB controls: the same-name candidate stays
			// distinguishable on every surface, so a rebind could not pass
			// these equalities either.
			require.Equal(t, []string{"idx_o2"}, issue3335xShowIndexKeys(secondIdx),
				"the second database's control must expose its own index exactly")
			require.NotEqual(t, secondCreate, postCreate,
				"the second database's definition must differ from the captured origin result")
			require.NotEqual(t, issue3335xShowIndexKeys(secondIdx), issue3335xShowIndexKeys(postIdx),
				"the second database's keys must differ from the captured origin keys")
			require.NotEqual(t, secondCols, postCols,
				"the second database's columns must differ from the captured origin columns")

			// The index invalidation is observable: the recreated first table
			// carries PRIMARY and idx_o1b, keys the warm generation never saw
			// (it held only idx_o1) and the second table does not own.
			require.Equal(t, []string{"PRIMARY", "idx_o1b"}, issue3335xShowIndexKeys(postIdx),
				"the original handle must show exactly the recreated first-table keys")
			require.NotEqual(t, issue3335xShowIndexKeys(warmIdx), issue3335xShowIndexKeys(postIdx),
				"a stale cached index generation must no longer match")
			require.Contains(t, issue3335xText(postCreate), "idx_o1b",
				"the recreated index must appear in the captured SHOW CREATE result")
		})

		t.Run("named_snapshot_drop_invalidates_old_handle", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin := issue3335xSession(t, ctx, cn, "dump:111", "")
			prep := issue3335xSession(t, ctx, cn, "dump:111", "")
			ddl := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() { issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_snap") }()

			issue3335xExec(t, ctx, admin, "create database e3335x_snap")
			issue3335xExec(t, ctx, admin, "create table e3335x_snap.t2(a int, b int)")
			issue3335xExec(t, ctx, ddl, "create snapshot e3335x_sp for database e3335x_snap")
			defer func() { issue3335xBestEffort(ctx, ddl, "drop snapshot if exists e3335x_sp") }()

			issue3335xExec(t, ctx, prep,
				"prepare p_snap from 'SHOW CREATE TABLE e3335x_snap.t2 {snapshot = ''e3335x_sp''}'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_snap") }()
			issue3335xExec(t, ctx, prep,
				"prepare p_sel from 'SELECT * FROM e3335x_snap.t2 {snapshot = ''e3335x_sp''}'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_sel") }()

			warmSnap := issue3335xRows(t, ctx, prep, "execute p_snap")
			require.NotContains(t, issue3335xText(warmSnap), "`d` int")
			require.NoError(t, issue3335xQueryErr(ctx, prep, "execute p_sel"))

			issue3335xExec(t, ctx, ddl,
				"alter table e3335x_snap.t2 algorithm=copy, add column d int default 9")
			historyExecuted := issue3335xRows(t, ctx, prep, "execute p_snap")
			historyDirect := issue3335xRows(t, ctx, prep,
				"show create table e3335x_snap.t2 {snapshot = 'e3335x_sp'}")
			liveDirect := issue3335xRows(t, ctx, prep, "show create table e3335x_snap.t2")
			require.Equal(t, historyDirect, historyExecuted,
				"prepared historical SHOW CREATE must equal the direct control while the snapshot exists")
			require.NotContains(t, issue3335xText(historyExecuted), "`d` int",
				"the snapshot definition must exclude later live DDL")
			require.Contains(t, issue3335xText(liveDirect), "`d` int",
				"the live definition must include the live DDL")

			issue3335xExec(t, ctx, ddl, "drop snapshot e3335x_sp")

			execErr := issue3335xQueryErr(ctx, prep, "execute p_snap")
			reuseErr := issue3335xQueryErr(ctx, prep, "execute p_snap")
			directErr := issue3335xQueryErr(ctx, prep,
				"show create table e3335x_snap.t2 {snapshot = 'e3335x_sp'}")
			selectErr := issue3335xQueryErr(ctx, prep, "execute p_sel")
			_, freshPrepareErr := prep.ExecContext(ctx,
				"prepare f_snap from 'SHOW CREATE TABLE e3335x_snap.t2 {snapshot = ''e3335x_sp''}'")
			require.Error(t, execErr, "the old prepared SHOW CREATE must fail after the snapshot is dropped")
			require.Error(t, reuseErr, "post-failure reuse must keep failing identically")
			require.Error(t, directErr, "the direct control must fail after the snapshot is dropped")
			require.Error(t, selectErr, "the old prepared SELECT must fail after the snapshot is dropped")
			execNo := issue3335xMysqlErrNo(t, execErr)
			reuseNo := issue3335xMysqlErrNo(t, reuseErr)
			directNo := issue3335xMysqlErrNo(t, directErr)
			selectNo := issue3335xMysqlErrNo(t, selectErr)
			require.Equal(t, 20101, execNo,
				"the missing-snapshot error class must be exactly 20101 on the old prepared SHOW CREATE handle")
			require.Equal(t, execNo, reuseNo, "handle reuse must keep the same error class")
			require.Equal(t, 20101, directNo,
				"the direct missing-snapshot control must also report exactly 20101")
			require.Equal(t, execNo, selectNo,
				"missing-snapshot error class must agree with the prepared SELECT control")
			t.Logf("missing-snapshot error class=%d fresh-prepare-err=%v", execNo, freshPrepareErr)
		})

		t.Run("repeatable_read_boundary_revalidates_after_commit", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin := issue3335xSession(t, ctx, cn, "dump:111", "")
			prep := issue3335xSession(t, ctx, cn, "dump:111", "")
			ddl := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() { issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_rr") }()

			issue3335xExec(t, ctx, admin, "create database e3335x_rr")
			issue3335xExec(t, ctx, admin, "create table e3335x_rr.t2(a int, b int)")
			issue3335xExec(t, ctx, admin, "insert into e3335x_rr.t2 values (1, 2)")
			issue3335xExec(t, ctx, ddl, "create snapshot e3335x_sp for database e3335x_rr")
			defer func() { issue3335xBestEffort(ctx, ddl, "drop snapshot if exists e3335x_sp") }()

			// Warm one server-side prepared snapshot-qualified SHOW CREATE handle.
			issue3335xExec(t, ctx, prep,
				"prepare p_rr from 'SHOW CREATE TABLE e3335x_rr.t2 {snapshot = ''e3335x_sp''}'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_rr") }()
			warm := issue3335xRows(t, ctx, prep, "execute p_rr")
			require.NotEqual(t, "", issue3335xText(warm),
				"the snapshot-qualified handle must warm before the transaction")

			// Begin a repeatable-read transaction and pin its visibility with
			// an actual read through the same session.
			issue3335xExec(t, ctx, prep, "set session transaction isolation level repeatable read")
			issue3335xExec(t, ctx, prep, "begin")
			pinned := issue3335xRows(t, ctx, prep, "select * from e3335x_rr.t2")
			require.Equal(t, [][]string{{"1", "2"}}, pinned,
				"the pinning read must observe the row inside the old transaction")

			// A separate autocommit session drops the named snapshot while the
			// old transaction holds its visibility.
			issue3335xExec(t, ctx, ddl, "drop snapshot e3335x_sp")

			// During the old transaction the handle keeps that transaction's
			// actual visibility policy: it must agree with the direct
			// snapshot-qualified control issued in the same session state.
			inTxnErr := issue3335xQueryErr(ctx, prep, "execute p_rr")
			inTxnDirectErr := issue3335xQueryErr(ctx, prep,
				"show create table e3335x_rr.t2 {snapshot = 'e3335x_sp'}")
			require.Equal(t, inTxnDirectErr == nil, inTxnErr == nil,
				"inside the old transaction the prepared handle must keep the direct route's visibility policy")
			if inTxnErr != nil {
				require.Equal(t,
					issue3335xMysqlErrNo(t, inTxnErr),
					issue3335xMysqlErrNo(t, inTxnDirectErr),
					"inside the old transaction the prepared handle must keep the direct route's exact error class")
			} else {
				inTxnRows := issue3335xRows(t, ctx, prep, "execute p_rr")
				require.Equal(t, warm, inTxnRows,
					"a transaction that can still see the snapshot must keep serving its definition")
				t.Logf("repeatable-read in-transaction visibility kept the snapshot result")
			}

			issue3335xExec(t, ctx, prep, "commit")

			// No further metadata mutation: the same old handle must now carry
			// the exact missing-snapshot error, like direct and fresh.
			postErr := issue3335xQueryErr(ctx, prep, "execute p_rr")
			require.Error(t, postErr,
				"after commit the same old handle must report the dropped snapshot")
			require.Equal(t, 20101, issue3335xMysqlErrNo(t, postErr),
				"after commit the old handle must fail with the exact missing-snapshot error")
			reuseErr := issue3335xQueryErr(ctx, prep, "execute p_rr")
			require.Error(t, reuseErr, "post-failure reuse must keep failing")
			require.Equal(t, 20101, issue3335xMysqlErrNo(t, reuseErr),
				"post-failure reuse must keep the exact missing-snapshot error")
			directErr := issue3335xQueryErr(ctx, prep,
				"show create table e3335x_rr.t2 {snapshot = 'e3335x_sp'}")
			require.Error(t, directErr, "the direct control must report the dropped snapshot")
			require.Equal(t, 20101, issue3335xMysqlErrNo(t, directErr),
				"the direct control must fail with the exact missing-snapshot error")
			_, freshPrepareErr := prep.ExecContext(ctx,
				"prepare f_rr from 'SHOW CREATE TABLE e3335x_rr.t2 {snapshot = ''e3335x_sp''}'")
			require.Error(t, freshPrepareErr, "a fresh PREPARE must fail on the dropped snapshot")
			require.Equal(t, 20101, issue3335xMysqlErrNo(t, freshPrepareErr),
				"a fresh PREPARE must fail with the exact missing-snapshot error")
			issue3335xExec(t, ctx, prep, "set session transaction isolation level read committed")
		})

		t.Run("show_index_drop_recreate_qualified_target", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin := issue3335xSession(t, ctx, cn, "dump:111", "")
			ddl := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() {
				issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_home")
				issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_show")
			}()

			issue3335xExec(t, ctx, admin, "create database e3335x_home")
			issue3335xExec(t, ctx, admin, "create database e3335x_show")
			issue3335xExec(t, ctx, admin,
				"create table e3335x_show.t(id int primary key, v int, key idx_v(v))")

			// The prepare session keeps a different default database from the
			// fully qualified target, as in issue #33367.
			prep := issue3335xSession(t, ctx, cn, "dump:111", "")
			issue3335xExec(t, ctx, prep, "use e3335x_home")

			issue3335xExec(t, ctx, prep, "prepare p_idx from 'SHOW INDEX FROM e3335x_show.t'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_idx") }()
			warm := issue3335xRows(t, ctx, prep, "execute p_idx")
			require.Equal(t, []string{"PRIMARY", "idx_v"}, issue3335xShowIndexKeys(warm),
				"the original handle must warm on PRIMARY and idx_v")

			issue3335xExec(t, ctx, ddl, "drop table e3335x_show.t")

			execErr := issue3335xQueryErr(ctx, prep, "execute p_idx")
			reuseErr := issue3335xQueryErr(ctx, prep, "execute p_idx")
			directErr := issue3335xQueryErr(ctx, prep, "show index from e3335x_show.t")
			_, freshErr := prep.ExecContext(ctx, "prepare p_idx_new from 'SHOW INDEX FROM e3335x_show.t'")
			require.Error(t, execErr, "the old handle must not succeed after a committed cross-session DROP")
			require.Error(t, reuseErr, "post-failure handle reuse must keep failing")
			require.Error(t, directErr, "the direct control must fail after the DROP")
			require.Error(t, freshErr, "the fresh PREPARE control must fail after the DROP")
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, execErr),
				"the old handle must report exactly MySQL 1146")
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, reuseErr),
				"post-failure reuse must keep reporting exactly MySQL 1146")
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, directErr))
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, freshErr))

			issue3335xExec(t, ctx, ddl,
				"create table e3335x_show.t(id int primary key, v int, key idx_new(v))")
			post := issue3335xRows(t, ctx, prep, "execute p_idx")
			direct := issue3335xRows(t, ctx, prep, "show index from e3335x_show.t")
			require.Equal(t, []string{"PRIMARY", "idx_new"}, issue3335xShowIndexKeys(post),
				"the same original handle must show exactly the recreated PRIMARY and idx_new")
			require.Equal(t, []string{"PRIMARY", "idx_new"}, issue3335xShowIndexKeys(direct))
			require.Equal(t, direct, post, "prepared and direct SHOW INDEX must agree after recreate")
		})

		t.Run("restricted_role_matches_direct_at_boundaries", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() {
				issue3335xBestEffort(ctx, admin, "drop user if exists e3335x_reader")
				issue3335xBestEffort(ctx, admin, "drop role if exists e3335x_r")
				issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_show")
				issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_sec")
				issue3335xBestEffort(ctx, admin, "drop account if exists e3335x_acct")
			}()

			issue3335xExec(t, ctx, admin, "create database e3335x_sec")
			issue3335xExec(t, ctx, admin, "create database e3335x_show")
			issue3335xExec(t, ctx, admin,
				"create table e3335x_show.allowed_t(id int primary key, v int, key idx_v(v))")
			issue3335xExec(t, ctx, admin,
				"create table e3335x_sec.denied_t(a int, b int, key idx_d1(b))")
			issue3335xExec(t, ctx, admin, "create user e3335x_reader identified by 'e3335xpw'")
			issue3335xExec(t, ctx, admin, "create role e3335x_r")
			issue3335xExec(t, ctx, admin, "grant e3335x_r to e3335x_reader")
			issue3335xExec(t, ctx, admin, "grant select on table e3335x_show.allowed_t to e3335x_r")

			// The restricted session connects only after its user, role and
			// grant exist.
			const creds = "sys#e3335x_reader#e3335x_r:e3335xpw"
			reader := issue3335xSession(t, ctx, cn, creds, "")

			// Allowed target: prepared and direct must warm identically.
			issue3335xExec(t, ctx, reader, "prepare p_show from 'SHOW INDEX FROM e3335x_show.allowed_t'")
			defer func() { issue3335xBestEffort(ctx, reader, "deallocate prepare p_show") }()
			warm := issue3335xRows(t, ctx, reader, "execute p_show")
			require.Equal(t, []string{"PRIMARY", "idx_v"}, issue3335xShowIndexKeys(warm))
			require.Equal(t, issue3335xRows(t, ctx, reader, "show index from e3335x_show.allowed_t"), warm,
				"the allowed target must serve identical prepared and direct output")

			// Un-granted target within the same account: current policy serves
			// metadata SHOW statements without table-level SELECT grants. The
			// exact restricted-role outcome to preserve is therefore that
			// prepared and direct agree — the prepared route never exposes more
			// than the direct route, including across an invalidation boundary.
			issue3335xExec(t, ctx, reader, "prepare p_deny from 'SHOW INDEX FROM e3335x_sec.denied_t'")
			defer func() { issue3335xBestEffort(ctx, reader, "deallocate prepare p_deny") }()
			denyWarm := issue3335xRows(t, ctx, reader, "execute p_deny")
			require.Equal(t, []string{"idx_d1"}, issue3335xShowIndexKeys(denyWarm),
				"the un-granted target must warm with its own index rows")
			require.Equal(t, issue3335xRows(t, ctx, reader, "show index from e3335x_sec.denied_t"), denyWarm,
				"un-granted same-account target: prepared and direct outputs must agree")
			issue3335xExec(t, ctx, admin, "drop table e3335x_sec.denied_t")
			issue3335xExec(t, ctx, admin,
				"create table e3335x_sec.denied_t(a int, b int, key idx_d2(b))")
			denyPost := issue3335xRows(t, ctx, reader, "execute p_deny")
			require.Equal(t, []string{"idx_d2"}, issue3335xShowIndexKeys(denyPost),
				"the un-granted target's recreated index rows must replace the stale generation")
			require.Equal(t, issue3335xRows(t, ctx, reader, "show index from e3335x_sec.denied_t"), denyPost,
				"un-granted same-account target: prepared and direct must still agree across the invalidation boundary")
			require.NotEqual(t, issue3335xShowIndexKeys(denyWarm), issue3335xShowIndexKeys(denyPost),
				"the un-granted boundary must change observable index rows")

			// Truly inaccessible control: a table in ANOTHER account is
			// invisible to this account. Prepared and direct must fail with the
			// same error class.
			issue3335xExec(t, ctx, admin,
				"create account e3335x_acct admin_name 'root' identified by 'e3335xpw'")
			account := issue3335xSession(t, ctx, cn, "e3335x_acct#root#accountadmin:e3335xpw", "")
			issue3335xExec(t, ctx, account, "create database e3335x_acctdb")
			issue3335xExec(t, ctx, account,
				"create table e3335x_acctdb.t(id int primary key, k int, key idx_k(k))")
			_, crossPrepareErr := reader.ExecContext(ctx, "prepare p_cross from 'SHOW INDEX FROM e3335x_acctdb.t'")
			require.Error(t, crossPrepareErr, "a cross-account target must be inaccessible at fresh PREPARE")
			crossDirectErr := issue3335xQueryErr(ctx, reader, "show index from e3335x_acctdb.t")
			require.Error(t, crossDirectErr, "a cross-account target must be inaccessible directly")
			require.Equal(t,
				issue3335xMysqlErrNo(t, crossPrepareErr),
				issue3335xMysqlErrNo(t, crossDirectErr),
				"cross-account denial classes must agree between prepared and direct")

			// Invalidation boundary on the allowed target: the table is dropped
			// first, so the restricted handle must revalidate identity and
			// report the direct route's exact missing-table error while the
			// target is gone (a stale cached generation served that window as
			// an empty success — exactly what this boundary discriminates).
			issue3335xExec(t, ctx, admin, "drop table e3335x_show.allowed_t")
			droppedExecErr := issue3335xQueryErr(ctx, reader, "execute p_show")
			droppedDirectErr := issue3335xQueryErr(ctx, reader, "show index from e3335x_show.allowed_t")
			require.Error(t, droppedDirectErr,
				"the direct route must fail while the allowed target is missing")
			require.Error(t, droppedExecErr,
				"the restricted prepared handle must fail while the allowed target is missing")
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, droppedExecErr),
				"the restricted prepared handle must report the direct route's exact missing-table error")
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, droppedDirectErr),
				"the direct control must report exactly 1146")
			issue3335xExec(t, ctx, admin,
				"create table e3335x_show.allowed_t(id int primary key, v int, key idx_v2(v))")
			// Restore the grant precondition deterministically: the recreate
			// replaced the granted object identity.
			issue3335xExec(t, ctx, admin, "grant select on table e3335x_show.allowed_t to e3335x_r")
			post := issue3335xRows(t, ctx, reader, "execute p_show")
			require.Equal(t, []string{"PRIMARY", "idx_v2"}, issue3335xShowIndexKeys(post),
				"the restricted role's refreshed prepared handle shows exactly the recreated allowed-target keys")
			require.Equal(t, issue3335xRows(t, ctx, reader, "show index from e3335x_show.allowed_t"), post,
				"prepared and direct outputs must agree at the invalidation boundary")
			require.NotEqual(t, issue3335xShowIndexKeys(warm), issue3335xShowIndexKeys(post),
				"the allowed-target boundary must change observable index rows")

			// Revoked grant plus another forced replan: whatever the direct
			// route now reports, the prepared handle must report exactly that —
			// the prepared route can never carry a different authorization
			// outcome than the direct route at the same boundary. The recreate
			// makes this boundary's index rows decisive again.
			issue3335xExec(t, ctx, admin, "revoke select on table e3335x_show.allowed_t from e3335x_r")
			issue3335xExec(t, ctx, admin, "drop table e3335x_show.allowed_t")
			issue3335xExec(t, ctx, admin,
				"create table e3335x_show.allowed_t(id int primary key, v int, key idx_v3(v))")
			revokedExecErr := issue3335xQueryErr(ctx, reader, "execute p_show")
			revokedDirectErr := issue3335xQueryErr(ctx, reader, "show index from e3335x_show.allowed_t")
			require.Equal(t, revokedDirectErr == nil, revokedExecErr == nil,
				"after the revoke, prepared and direct must agree on whether the target is reachable")
			if revokedExecErr != nil {
				require.Equal(t,
					issue3335xMysqlErrNo(t, revokedExecErr),
					issue3335xMysqlErrNo(t, revokedDirectErr),
					"the prepared handle must carry exactly the direct route's denial class after the revoke")
				t.Logf("revoked-boundary denial class=%d", issue3335xMysqlErrNo(t, revokedExecErr))
			} else {
				revokedRows := issue3335xRows(t, ctx, reader, "execute p_show")
				require.Equal(t, []string{"PRIMARY", "idx_v3"}, issue3335xShowIndexKeys(revokedRows),
					"current policy keeps metadata SHOW reachable: the rebuilt handle serves exactly the recreated revoked-boundary rows")
				require.Equal(t, issue3335xRows(t, ctx, reader, "show index from e3335x_show.allowed_t"), revokedRows,
					"current policy keeps metadata SHOW reachable: prepared and direct outputs must stay equal after the revoke")
			}
		})

		t.Run("view_delegation_refreshes_like_direct_create_view", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() { issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_meta") }()

			issue3335xExec(t, ctx, admin, "create database e3335x_meta")
			issue3335xExec(t, ctx, admin, "create table e3335x_meta.base(a int, b int)")
			issue3335xExec(t, ctx, admin,
				"create view e3335x_meta.v as select a from e3335x_meta.base")

			prep := issue3335xSession(t, ctx, cn, "dump:111", "")
			issue3335xExec(t, ctx, prep, "use e3335x_meta")

			// SHOW CREATE TABLE over a view delegates to the view builder; both
			// spellings must render the same stored definition.
			issue3335xExec(t, ctx, prep, "prepare pv from 'SHOW CREATE TABLE e3335x_meta.v'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare pv") }()
			warm := issue3335xRows(t, ctx, prep, "execute pv")
			require.Contains(t, issue3335xText(warm), "create view")
			require.Contains(t, issue3335xText(warm), "select a from")
			require.Equal(t, issue3335xRows(t, ctx, prep, "show create table e3335x_meta.v"), warm,
				"the delegation spelling must render what its direct control renders")
			require.Equal(t, issue3335xRows(t, ctx, prep, "show create view e3335x_meta.v"), warm,
				"the direct SHOW CREATE VIEW spelling must render the same definition")

			issue3335xExec(t, ctx, admin,
				"create or replace view e3335x_meta.v as select a, b from e3335x_meta.base")
			post := issue3335xRows(t, ctx, prep, "execute pv")
			direct := issue3335xRows(t, ctx, prep, "show create view e3335x_meta.v")
			require.Equal(t, direct, post,
				"the delegated handle must refresh exactly like the direct SHOW CREATE VIEW spelling")
			require.NotEqual(t, warm, post, "the committed view redefinition must invalidate the delegated handle")
			require.Contains(t, issue3335xText(post), "select a, b from")
		})

		t.Run("fk_parent_rename_refreshes_same_original_handle", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin := issue3335xSession(t, ctx, cn, "dump:111", "")
			prep := issue3335xSession(t, ctx, cn, "dump:111", "")
			ddl := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() { issue3335xBestEffort(ctx, admin, "drop database if exists e3335x_fk") }()
			defer func() { issue3335xBestEffort(ctx, ddl, "drop snapshot if exists e3335x_fk_sp") }()

			issue3335xExec(t, ctx, admin, "create database e3335x_fk")
			issue3335xExec(t, ctx, admin, "create table e3335x_fk.parent(id int primary key, v int, key idx_p(v))")
			// Two constraints onto the same parent force the deduplicated parent
			// identity; renaming only the parent leaves the child's own captured
			// dependency untouched, so the refreshed handle must come from the
			// captured parent (review 6098082745).
			issue3335xExec(t, ctx, admin,
				"create table e3335x_fk.child(id int primary key, pid int, mid int, "+
					"constraint fk_a foreign key (pid) references e3335x_fk.parent(id), "+
					"constraint fk_b foreign key (mid) references e3335x_fk.parent(id))")
			issue3335xExec(t, ctx, ddl, "create snapshot e3335x_fk_sp for database e3335x_fk")

			issue3335xExec(t, ctx, prep, "prepare p_fk from 'SHOW CREATE TABLE e3335x_fk.child'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_fk") }()
			issue3335xExec(t, ctx, prep,
				"prepare p_fk_snap from 'SHOW CREATE TABLE e3335x_fk.child {snapshot = ''e3335x_fk_sp''}'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_fk_snap") }()
			warm := issue3335xRows(t, ctx, prep, "execute p_fk")
			require.Contains(t, issue3335xText(warm), "REFERENCES `parent` (`id`)")
			snapWarm := issue3335xRows(t, ctx, prep, "execute p_fk_snap")
			require.Contains(t, issue3335xText(snapWarm), "REFERENCES `parent` (`id`)",
				"the historical snapshot keeps the pre-rename parent identity while warming")

			issue3335xExec(t, ctx, ddl, "alter table e3335x_fk.parent rename to renamed_parent")
			post := issue3335xRows(t, ctx, prep, "execute p_fk")
			direct := issue3335xRows(t, ctx, prep, "show create table e3335x_fk.child")
			require.Equal(t, direct, post,
				"the same original handle must render the renamed parent exactly like the direct control")
			require.Contains(t, issue3335xText(post), "REFERENCES `renamed_parent` (`id`)")
			require.NotEqual(t, warm, post,
				"the committed cross-session parent rename must refresh the warmed handle (review 6098082745)")

			snapPost := issue3335xRows(t, ctx, prep, "execute p_fk_snap")
			snapDirect := issue3335xRows(t, ctx, prep,
				"show create table e3335x_fk.child {snapshot = 'e3335x_fk_sp'}")
			require.Contains(t, issue3335xText(snapPost), "REFERENCES `parent` (`id`)",
				"the historical snapshot must keep the pre-rename parent identity after the live rename")
			require.Equal(t, snapDirect, snapPost,
				"the prepared historical control must equal its direct spelling")

			issue3335xExec(t, ctx, prep, "prepare p_fk2 from 'SHOW CREATE TABLE e3335x_fk.child'")
			defer func() { issue3335xBestEffort(ctx, prep, "deallocate prepare p_fk2") }()
			require.Equal(t, issue3335xRows(t, ctx, prep, "execute p_fk2"), post,
				"a fresh prepared handle must agree with the refreshed original handle")
		})

		t.Run("published_fk_parent_rename_refreshes_subscriber_handle", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			publisher := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() {
				issue3335xBestEffort(ctx, publisher, "drop publication if exists e3335x_publ")
				issue3335xBestEffort(ctx, publisher, "drop publication if exists e3335x_publ_subset")
				issue3335xBestEffort(ctx, publisher, "drop database if exists e3335x_pub")
				issue3335xBestEffort(ctx, publisher, "drop account if exists glm_pub_acc")
			}()

			issue3335xExec(t, ctx, publisher, "create account glm_pub_acc admin_name 'root' identified by 'pubtest123'")
			issue3335xExec(t, ctx, publisher, "create database e3335x_pub")
			issue3335xExec(t, ctx, publisher, "create table e3335x_pub.fk_pub_parent(id int primary key)")
			// The child is published with its foreign key; through the subscription
			// alias the render resolves the parent on the publisher side, and the
			// capture must carry the subscription identity the revalidation
			// resolver expects (review 6098082745). The subscriber session only
			// authenticates after the account exists: opening it before the
			// CREATE ACCOUNT commits fails at login with "no such tenant".
			issue3335xExec(t, ctx, publisher,
				"create table e3335x_pub.fk_pub_child(id int primary key, pid int, "+
					"constraint fk_pub_a foreign key (pid) references e3335x_pub.fk_pub_parent(id))")
			issue3335xExec(t, ctx, publisher,
				"create publication e3335x_publ database e3335x_pub account glm_pub_acc")
			subscriber := issue3335xSession(t, ctx, cn, "glm_pub_acc#root#accountadmin:pubtest123", "")
			defer func() {
				issue3335xBestEffort(ctx, subscriber, "drop database if exists e3335x_subdb")
				issue3335xBestEffort(ctx, subscriber, "drop database if exists e3335x_subdb_subset")
			}()
			issue3335xExec(t, ctx, subscriber, "create database e3335x_subdb from sys publication e3335x_publ")

			issue3335xExec(t, ctx, subscriber, "prepare p_pub from 'show create table e3335x_subdb.fk_pub_child'")
			defer func() { issue3335xBestEffort(ctx, subscriber, "deallocate prepare p_pub") }()
			warm := issue3335xRows(t, ctx, subscriber, "execute p_pub")
			require.Contains(t, issue3335xText(warm), "fk_pub_parent",
				"the subscription render must show the published parent")
			require.Equal(t, issue3335xRows(t, ctx, subscriber, "show create table e3335x_subdb.fk_pub_child"), warm,
				"the warmed subscriber handle must equal its direct control")

			issue3335xExec(t, ctx, publisher, "alter table e3335x_pub.fk_pub_parent rename to fk_pub_parent_renamed")
			renamed := issue3335xRows(t, ctx, subscriber, "execute p_pub")
			direct := issue3335xRows(t, ctx, subscriber, "show create table e3335x_subdb.fk_pub_child")
			require.Equal(t, direct, renamed,
				"the same original subscriber handle must match the direct control after the publisher rename")
			require.Contains(t, issue3335xText(renamed), "fk_pub_parent_renamed",
				"the refreshed subscriber handle must render the parent's current publisher identity")
			require.NotEqual(t, warm, renamed,
				"the publisher-side rename must invalidate the warmed subscriber handle")
			issue3335xExec(t, ctx, subscriber, "prepare p_pub_fresh from 'show create table e3335x_subdb.fk_pub_child'")
			defer func() { issue3335xBestEffort(ctx, subscriber, "deallocate prepare p_pub_fresh") }()
			require.Equal(t, issue3335xRows(t, ctx, subscriber, "execute p_pub_fresh"), renamed,
				"a fresh subscriber prepare must agree with the refreshed original handle")

			// Through the full-database publication the parent is itself a
			// published, queryable table under the alias, exactly as the
			// fixture's other published relations are.
			require.NoError(t, issue3335xQueryErr(ctx, subscriber, "select * from e3335x_subdb.fk_pub_parent_renamed"),
				"a full-database publication exposes the parent itself as a published table")

			// Subset publication: only the child is published, the parent is
			// outside the selected tables. The originally allowed SHOW through
			// the full publication must stay reachable and keep agreeing with
			// its retained handle, and the subset alias must report the same
			// outcome through repeated direct observations, whatever the
			// engine's resolution is for the unpublished parent.
			issue3335xExec(t, ctx, publisher,
				"create publication e3335x_publ_subset database e3335x_pub table fk_pub_child account glm_pub_acc")
			retained := issue3335xRows(t, ctx, subscriber, "execute p_pub")
			require.Equal(t, issue3335xRows(t, ctx, subscriber, "show create table e3335x_subdb.fk_pub_child"), retained,
				"the addition of an unrelated subset publication must not reject the originally allowed SHOW")
			issue3335xExec(t, ctx, subscriber, "create database e3335x_subdb_subset from sys publication e3335x_publ_subset")
			// The subset alias publishes only the child: the parent stays
			// outside the selected tables and must not become an
			// independently queryable subscriber relation there.
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, issue3335xQueryErr(ctx, subscriber, "select * from e3335x_subdb_subset.fk_pub_parent_renamed")),
				"the subset publication must keep the unpublished parent the exact no-table error before the rename")
			require.NoError(t, issue3335xQueryErr(ctx, subscriber, "select * from e3335x_subdb_subset.fk_pub_child"),
				"the subset-published child remains a queryable subscriber table")
			// The formatter resolves the foreign-key parent by its physical
			// publisher ID (ResolveSubscriptionTableById opens the publisher's
			// tenant context): that metadata observation renders the REFERENCES
			// clause and does not require the parent to be a member of this
			// subset publication. Subscription membership bounds what the
			// subscriber can name and query, while the captured dependency
			// revalidates through the subscriber-side alias resolve. The
			// evidenced supported behavior: the child-only direct SHOW renders.
			// The real missing owner: a same original prepared handle on the
			// child-only alias itself, warmed here and kept alive across the
			// publisher's second parent rename (review 6098082745).
			subWarm := issue3335xRows(t, ctx, subscriber, "show create table e3335x_subdb_subset.fk_pub_child")
			require.Contains(t, issue3335xText(subWarm), "fk_pub_parent_renamed",
				"the child-only alias renders the parent's current publisher identity by ID")
			issue3335xExec(t, ctx, subscriber, "prepare p_sub from 'show create table e3335x_subdb_subset.fk_pub_child'")
			defer func() { issue3335xBestEffort(ctx, subscriber, "deallocate prepare p_sub") }()
			subWarmPrepared := issue3335xRows(t, ctx, subscriber, "execute p_sub")
			require.Equal(t, subWarm, subWarmPrepared,
				"the warmed child-only prepared handle equals its direct control before any further publisher change")
			require.Contains(t, issue3335xText(subWarmPrepared), "fk_pub_parent_renamed",
				"the child-only prepared handle warms on the parent's current identity")
			require.Equal(t, issue3335xRows(t, ctx, subscriber, "execute p_pub"),
				issue3335xRows(t, ctx, subscriber, "show create table e3335x_subdb.fk_pub_child"),
				"the full-publication handle and its direct control keep agreeing after the subset alias exists")

			// Named historical identity stays separate from the live
			// subscription authorization: the publisher-side snapshot keeps the
			// parent identity captured at snapshot time across later renames,
			// while the live alias keeps tracking the publisher's current
			// identity and the handle keeps agreeing with its direct control.
			issue3335xExec(t, ctx, publisher, "create snapshot e3335x_pub_snap for database e3335x_pub")
			defer func() { issue3335xBestEffort(ctx, publisher, "drop snapshot if exists e3335x_pub_snap") }()
			issue3335xExec(t, ctx, publisher,
				"prepare p_pub_snap from 'show create table e3335x_pub.fk_pub_child {snapshot = ''e3335x_pub_snap''}'")
			defer func() { issue3335xBestEffort(ctx, publisher, "deallocate prepare p_pub_snap") }()
			snapWarm := issue3335xRows(t, ctx, publisher, "execute p_pub_snap")
			require.Contains(t, issue3335xText(snapWarm), "fk_pub_parent_renamed",
				"the snapshot captures the parent identity at snapshot time")
			issue3335xExec(t, ctx, publisher, "alter table e3335x_pub.fk_pub_parent_renamed rename to fk_pub_parent_again")
			snapPost := issue3335xRows(t, ctx, publisher, "execute p_pub_snap")
			require.Equal(t, snapWarm, snapPost,
				"the named historical identity is immutable across later publisher renames")
			require.Contains(t, issue3335xText(snapPost), "fk_pub_parent_renamed",
				"the snapshot keeps the parent identity captured at snapshot time")
			liveAgain := issue3335xRows(t, ctx, publisher, "show create table e3335x_pub.fk_pub_child")
			require.Contains(t, issue3335xText(liveAgain), "fk_pub_parent_again",
				"the publisher's live control keeps tracking the current parent identity")
			liveSub := issue3335xRows(t, ctx, subscriber, "execute p_pub")
			require.Equal(t, issue3335xRows(t, ctx, subscriber, "show create table e3335x_subdb.fk_pub_child"), liveSub,
				"the live subscriber handle keeps agreeing with its direct control after the second rename")
			require.Contains(t, issue3335xText(liveSub), "fk_pub_parent_again",
				"the live alias keeps tracking the publisher's current parent identity")

			// The same child-only prepared handle, kept alive across the
			// publisher's second rename, must refresh to the new parent
			// identity exactly like its direct control and a fresh PREPARE
			// under the same alias (review 6098082745).
			subPost := issue3335xRows(t, ctx, subscriber, "execute p_sub")
			require.Contains(t, issue3335xText(subPost), "fk_pub_parent_again",
				"the child-only handle refreshes to the publisher's second rename")
			require.NotEqual(t, subWarmPrepared, subPost,
				"the publisher's second rename must invalidate the child-only warmed handle")
			require.Equal(t, issue3335xRows(t, ctx, subscriber, "show create table e3335x_subdb_subset.fk_pub_child"), subPost,
				"the refreshed child-only handle equals its direct control after the second rename")
			issue3335xExec(t, ctx, subscriber, "prepare p_sub_fresh from 'show create table e3335x_subdb_subset.fk_pub_child'")
			defer func() { issue3335xBestEffort(ctx, subscriber, "deallocate prepare p_sub_fresh") }()
			require.Equal(t, issue3335xRows(t, ctx, subscriber, "execute p_sub_fresh"), subPost,
				"a fresh child-only PREPARE agrees with the refreshed original handle")
			// The excluded parent stays unqueryable by name after the rename,
			// under both its current and its pre-rename spelling, while the
			// child-only alias keeps serving the published child.
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, issue3335xQueryErr(ctx, subscriber, "select * from e3335x_subdb_subset.fk_pub_parent_again")),
				"the renamed-but-unpublished parent must remain the exact no-table error")
			require.Equal(t, 1146, issue3335xMysqlErrNo(t, issue3335xQueryErr(ctx, subscriber, "select * from e3335x_subdb_subset.fk_pub_parent_renamed")),
				"the pre-rename parent spelling must also remain the exact no-table error")
			require.NoError(t, issue3335xQueryErr(ctx, subscriber, "select * from e3335x_subdb_subset.fk_pub_child"),
				"the child-only alias keeps the published child queryable after the second rename")
		})

		t.Run("db_default_change_refreshes_same_original_handle", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			preparer := issue3335xSession(t, ctx, cn, "dump:111", "")
			changer := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() { issue3335xBestEffort(ctx, changer, "drop database if exists e3335x_dd") }()

			issue3335xExec(t, ctx, changer, "create database e3335x_dd default character set utf8mb4 default collate utf8mb4_general_ci")
			issue3335xExec(t, ctx, changer, "create table e3335x_dd.t(a varchar(10), b varchar(10) collate utf8mb4_bin)")
			issue3335xExec(t, ctx, preparer, "prepare p_dd from 'show create table e3335x_dd.t'")
			defer func() { issue3335xBestEffort(ctx, preparer, "deallocate prepare p_dd") }()
			warm := issue3335xRows(t, ctx, preparer, "execute p_dd")
			require.Contains(t, issue3335xText(warm), "COLLATE utf8mb4_bin",
				"the explicit column override keeps its spelling under the supplying default")
			require.NotContains(t, issue3335xText(warm), "COLLATE=utf8mb4_general_ci",
				"a general_ci-matching default keeps the table-level collation omitted at warm time")

			// A different connection commits the default change; the same
			// original handle must refresh to agree with the direct and fresh
			// renders (review 6099442104). The captured dependency couples
			// reuse to the exact defaults row the renderer read.
			require.NoError(t, issue3335xQueryErr(ctx, changer, "alter database e3335x_dd default collate utf8mb4_bin"))
			stale := issue3335xRows(t, ctx, preparer, "execute p_dd")
			require.Contains(t, issue3335xText(stale), "COLLATE=utf8mb4_general_ci",
				"the same original handle renders the explicit table-level collation after the default change")
			require.Contains(t, issue3335xText(stale), "COLLATE utf8mb4_bin",
				"the explicit column override keeps its spelling after the default change")
			require.Equal(t, issue3335xRows(t, ctx, preparer, "show create table e3335x_dd.t"), stale,
				"the same original handle agrees with the direct render after the default change")
			require.NotEqual(t, warm, stale,
				"the committed cross-session default change must invalidate the warmed handle")
			issue3335xExec(t, ctx, preparer, "prepare p_dd_fresh from 'show create table e3335x_dd.t'")
			defer func() { issue3335xBestEffort(ctx, preparer, "deallocate prepare p_dd_fresh") }()
			require.Equal(t, stale, issue3335xRows(t, ctx, preparer, "execute p_dd_fresh"),
				"a fresh prepare agrees with the refreshed original handle")

			// The coupling must flip in both directions: restoring the
			// supplying default returns the same handle to the omitted
			// rendering, still agreeing with its direct control. Rewriting
			// the row without changing the collation keeps the class and the
			// rendering (no-op control).
			require.NoError(t, issue3335xQueryErr(ctx, changer, "alter database e3335x_dd default collate utf8mb4_general_ci"))
			back := issue3335xRows(t, ctx, preparer, "execute p_dd")
			require.Equal(t, issue3335xRows(t, ctx, preparer, "show create table e3335x_dd.t"), back,
				"the round-trip render agrees with its direct control")
			require.NotContains(t, issue3335xText(back), "COLLATE=utf8mb4_general_ci",
				"the restored supplying default returns the handle to the omitted rendering")
			require.NoError(t, issue3335xQueryErr(ctx, changer, "alter database e3335x_dd default collate utf8mb4_general_ci"))
			noop := issue3335xRows(t, ctx, preparer, "execute p_dd")
			require.Equal(t, back, noop,
				"a default rewrite that keeps the collation leaves the handle's rendering unchanged")
			require.Equal(t, issue3335xRows(t, ctx, preparer, "show create table e3335x_dd.t"), noop,
				"the no-op rewrite keeps agreement with the direct control")

			// Replaying the final warmed handle's emitted DDL under the changed
			// database default must keep the source column collations: the
			// refreshed text carries the explicit table-level collation and
			// replays with the inherited general_ci column and the explicit
			// bin column exactly like the direct render (review 6099442104).
			require.NoError(t, issue3335xQueryErr(ctx, changer, "alter database e3335x_dd default collate utf8mb4_bin"))
			finalWarm := issue3335xRows(t, ctx, preparer, "execute p_dd")
			direct := issue3335xRows(t, ctx, preparer, "show create table e3335x_dd.t")
			require.Equal(t, direct, finalWarm,
				"the final warmed handle agrees with the direct render before replay")
			defer func() {
				issue3335xBestEffort(ctx, changer, "drop table if exists e3335x_dd.t_replay_handle")
				issue3335xBestEffort(ctx, changer, "drop table if exists e3335x_dd.t_replay_direct")
				issue3335xBestEffort(ctx, changer, "drop database if exists e3335x_dd_other")
			}()
			handleCreate := strings.Replace(finalWarm[0][1], "CREATE TABLE `t`", "CREATE TABLE `e3335x_dd`.`t_replay_handle`", 1)
			directCreate := strings.Replace(direct[0][1], "CREATE TABLE `t`", "CREATE TABLE `e3335x_dd`.`t_replay_direct`", 1)
			issue3335xExec(t, ctx, changer, handleCreate)
			issue3335xExec(t, ctx, changer, directCreate)
			collations := issue3335xRows(t, ctx, preparer,
				"select column_name, collation_name from information_schema.columns where table_schema='e3335x_dd' and table_name in ('t','t_replay_handle','t_replay_direct') order by table_name, ordinal_position")
			require.Equal(t, [][]string{
				{"a", "utf8mb4_general_ci"}, {"b", "utf8mb4_bin"},
				{"a", "utf8mb4_general_ci"}, {"b", "utf8mb4_bin"},
				{"a", "utf8mb4_general_ci"}, {"b", "utf8mb4_bin"},
			}, collations,
				"the handle's replay and the direct replay keep the source column collations under the changed default")

			// An unrelated database's default change must not disturb the
			// handle, and after USE of a second database the captured
			// dependency stays pinned to the SHOW target's own database.
			issue3335xExec(t, ctx, changer, "create database e3335x_dd_other default character set utf8mb4 default collate utf8mb4_bin")
			require.NoError(t, issue3335xQueryErr(ctx, changer, "alter database e3335x_dd_other default collate utf8mb4_general_ci"))
			afterUnrelated := issue3335xRows(t, ctx, preparer, "execute p_dd")
			require.Equal(t, finalWarm, afterUnrelated,
				"an unrelated database's default change leaves the handle's rendering unchanged")
			issue3335xExec(t, ctx, preparer, "use e3335x_dd_other")
			require.NoError(t, issue3335xQueryErr(ctx, changer, "alter database e3335x_dd default collate utf8mb4_general_ci"))
			crossUse := issue3335xRows(t, ctx, preparer, "execute p_dd")
			require.Equal(t, issue3335xRows(t, ctx, preparer, "show create table e3335x_dd.t"), crossUse,
				"after USE of another database the handle still tracks its own database's default")
			require.NotContains(t, issue3335xText(crossUse), "COLLATE=utf8mb4_general_ci",
				"the origin database's restored default returns the rendering to the omission")
		})

		t.Run("named_relation_keeps_physical_and_default_dependencies", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			preparer := issue3335xSession(t, ctx, cn, "dump:111", "")
			changer := issue3335xSession(t, ctx, cn, "dump:111", "")
			defer func() { issue3335xBestEffort(ctx, changer, "drop database if exists e3335x_defs") }()

			// A permitted user relation carrying the mo_database_defaults
			// spelling must keep its physical identity: committed schema
			// changes and drop/recreate invalidate through CheckTableDefChange
			// while the synthetic database-default dependency stays separate
			// (review 6099442104 collision follow-up).
			issue3335xExec(t, ctx, changer, "create database e3335x_defs default character set utf8mb4 default collate utf8mb4_general_ci")
			issue3335xExec(t, ctx, changer, "create table e3335x_defs.mo_database_defaults(id int primary key, v varchar(10))")
			issue3335xExec(t, ctx, preparer, "prepare p_coll from 'show create table e3335x_defs.mo_database_defaults'")
			defer func() { issue3335xBestEffort(ctx, preparer, "deallocate prepare p_coll") }()
			warmColl := issue3335xRows(t, ctx, preparer, "execute p_coll")
			require.NotContains(t, issue3335xText(warmColl), "COLLATE=utf8mb4_general_ci",
				"the supplying default keeps the table-level collation omitted at warm time")
			require.NoError(t, issue3335xQueryErr(ctx, changer, "alter table e3335x_defs.mo_database_defaults add column w int"))
			altered := issue3335xRows(t, ctx, preparer, "execute p_coll")
			require.Contains(t, issue3335xText(altered), "`w` int",
				"a committed schema change on the physical relation invalidates the warmed handle")
			require.Equal(t, issue3335xRows(t, ctx, preparer, "show create table e3335x_defs.mo_database_defaults"), altered,
				"the refreshed handle agrees with the direct render after the schema change")
			require.NoError(t, issue3335xQueryErr(ctx, changer, "drop table e3335x_defs.mo_database_defaults"))
			issue3335xExec(t, ctx, changer, "create table e3335x_defs.mo_database_defaults(id int primary key, v varchar(10), x varchar(5) collate utf8mb4_bin)")
			recreated := issue3335xRows(t, ctx, preparer, "execute p_coll")
			require.Contains(t, issue3335xText(recreated), "`x` varchar(5) COLLATE utf8mb4_bin",
				"a drop/recreate invalidates through the physical table identity")
			require.Equal(t, issue3335xRows(t, ctx, preparer, "show create table e3335x_defs.mo_database_defaults"), recreated,
				"the refreshed handle agrees with the direct render after the drop/recreate")

			// The synthetic default dependency remains alongside the physical
			// ref: the database default change still refreshes this same handle
			// despite the name collision.
			require.NoError(t, issue3335xQueryErr(ctx, changer, "alter database e3335x_defs default collate utf8mb4_bin"))
			defaultsFlipped := issue3335xRows(t, ctx, preparer, "execute p_coll")
			require.Contains(t, issue3335xText(defaultsFlipped), "COLLATE=utf8mb4_general_ci",
				"the database default change still invalidates the same handle despite the name collision")
			require.Equal(t, issue3335xRows(t, ctx, preparer, "show create table e3335x_defs.mo_database_defaults"), defaultsFlipped,
				"the refreshed handle agrees with the direct render after the default change")
		})

		t.Run("unsupported_prepare_preserves_diagnostics", func(t *testing.T) {
			testUnsupportedPreparePreservesDiagnosticsNative(t, cn)
		})
	})
}
