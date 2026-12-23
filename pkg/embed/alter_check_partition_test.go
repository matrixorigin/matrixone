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

package embed

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestAlterCheckCopyPartitionRenameSameInstance(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		queryPairs := func(query string, args ...any) [][2]string {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query, args...)
			require.NoError(t, err, query)
			defer rows.Close()
			var out [][2]string
			for rows.Next() {
				var a, b string
				require.NoError(t, rows.Scan(&a, &b))
				out = append(out, [2]string{a, b})
			}
			require.NoError(t, rows.Err())
			return out
		}
		queryIntPairs := func(query string, args ...any) [][2]int {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query, args...)
			require.NoError(t, err, query)
			defer rows.Close()
			var out [][2]int
			for rows.Next() {
				var a, b int
				require.NoError(t, rows.Scan(&a, &b))
				out = append(out, [2]int{a, b})
			}
			require.NoError(t, rows.Err())
			return out
		}
		cleanupDB := func(database string) {
			t.Helper()
			cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer stop()
			_, err := db.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS "+database)
			require.NoError(t, err)
		}

		for round := 1; round <= 2; round++ {
			func(round int) {
				database := fmt.Sprintf("alter_check_partition_%d", round)
				exec := func(stmt string) {
					t.Helper()
					_, err := conn.ExecContext(ctx, stmt)
					require.NoError(t, err, stmt)
				}
				queryPartitionMeta := func() [][2]string {
					t.Helper()
					return queryPairs(`
						SELECT m.table_name, p.partition_table_name
						FROM mo_catalog.mo_partition_metadata m
						JOIN mo_catalog.mo_partition_tables p ON m.table_id = p.primary_table_id
						WHERE m.database_name = ?
						ORDER BY m.table_name, p.partition_table_name`, database)
				}

				exec("DROP DATABASE IF EXISTS " + database)
				exec("CREATE DATABASE " + database)
				defer cleanupDB(database)
				exec("USE " + database)

				// Partitioned COPY without RENAME TO must also rename temporary partition tables/metadata.
				exec("CREATE TABLE p_keep (id INT, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED) PARTITION BY HASH(id) PARTITIONS 2")
				exec("INSERT INTO p_keep VALUES (1, 1), (2, 1)")
				exec("ALTER TABLE p_keep ALTER CHECK c ENFORCED")
				require.Equal(t, [][2]string{
					{"p_keep", "%!%p0%!%p_keep"},
					{"p_keep", "%!%p1%!%p_keep"},
				}, queryPartitionMeta())
				require.Equal(t, [][2]int{{1, 1}, {2, 1}}, queryIntPairs("SELECT id, a FROM p_keep ORDER BY id"))
				_, err := conn.ExecContext(ctx, "INSERT INTO p_keep VALUES (3, -1)")
				require.ErrorContains(t, err, "Check constraint 'c' is violated")
				exec("INSERT INTO p_keep VALUES (3, 1)")
				exec("DROP TABLE p_keep")

				// Partitioned COPY with RENAME TO must move metadata and physical names to p2.
				exec("CREATE TABLE p (id INT, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED) PARTITION BY HASH(id) PARTITIONS 2")
				exec("INSERT INTO p VALUES (1, 1), (2, 1)")
				exec("ALTER TABLE p ALTER CHECK c ENFORCED, RENAME TO p2")
				require.Equal(t, [][2]string{
					{"p2", "%!%p0%!%p2"},
					{"p2", "%!%p1%!%p2"},
				}, queryPartitionMeta())
				require.Equal(t, [][2]string{{"p2", "p0"}, {"p2", "p1"}}, queryPairs(`
					SELECT table_name, partition_name
					FROM information_schema.partitions
					WHERE table_schema = ? AND table_name LIKE 'p%'
					ORDER BY table_name, partition_name`, database))
				require.Equal(t, [][2]int{{1, 1}, {2, 1}}, queryIntPairs("SELECT id, a FROM p2 ORDER BY id"))

				var shownName, createSQL string
				require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE p2").Scan(&shownName, &createSQL))
				require.Equal(t, "p2", shownName)
				require.Contains(t, createSQL, "CREATE TABLE `p2`")
				require.Contains(t, createSQL, "CONSTRAINT `c` CHECK (`a` > 0)")
				_, err = conn.ExecContext(ctx, "INSERT INTO p2 VALUES (3, -1)")
				require.ErrorContains(t, err, "Check constraint 'c' is violated")
				exec("INSERT INTO p2 VALUES (3, 1)")

				// Subsequent COPY DDL and partition redefine/schema replay must keep clean metadata.
				exec("ALTER TABLE p2 ADD COLUMN b INT")
				require.Equal(t, [][2]string{
					{"p2", "%!%p0%!%p2"},
					{"p2", "%!%p1%!%p2"},
				}, queryPartitionMeta())
				require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE p2").Scan(&shownName, &createSQL))
				require.Contains(t, createSQL, "`b` int DEFAULT NULL")
				exec("ALTER TABLE p2 PARTITION BY HASH(id) PARTITIONS 3")
				require.Equal(t, [][2]string{
					{"p2", "%!%p0%!%p2"},
					{"p2", "%!%p1%!%p2"},
					{"p2", "%!%p2%!%p2"},
				}, queryPartitionMeta())
				require.Equal(t, [][2]int{{1, 1}, {2, 1}, {3, 1}}, queryIntPairs("SELECT id, a FROM p2 ORDER BY id"))
				_, err = conn.ExecContext(ctx, "INSERT INTO p2 VALUES (4, -1, 1)")
				require.ErrorContains(t, err, "Check constraint 'c' is violated")
				exec("DROP TABLE p2")

				// Failed partitioned COPY with RENAME TO must roll back and preserve p_fail untouched.
				exec("CREATE TABLE p_fail (id INT, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED) PARTITION BY HASH(id) PARTITIONS 2")
				exec("INSERT INTO p_fail VALUES (1, -1)")
				_, err = conn.ExecContext(ctx, "ALTER TABLE p_fail ALTER CHECK c ENFORCED, RENAME TO p_fail2")
				require.ErrorContains(t, err, "Check constraint 'c' is violated")
				require.Equal(t, [][2]string{
					{"p_fail", "%!%p0%!%p_fail"},
					{"p_fail", "%!%p1%!%p_fail"},
				}, queryPartitionMeta())
				require.Equal(t, [][2]string{{"p_fail", "p0"}, {"p_fail", "p1"}}, queryPairs(`
					SELECT table_name, partition_name
					FROM information_schema.partitions
					WHERE table_schema = ? AND table_name LIKE 'p_fail%'
					ORDER BY table_name, partition_name`, database))

				var constraintTable, enforced string
				require.NoError(t, conn.QueryRowContext(ctx, `
					SELECT table_name, enforced FROM information_schema.table_constraints
					WHERE table_schema = ? AND table_name = 'p_fail' AND constraint_type = 'CHECK'`, database).
					Scan(&constraintTable, &enforced))
				require.Equal(t, "p_fail", constraintTable)
				require.Equal(t, "NO", enforced)
				exec("INSERT INTO p_fail VALUES (2, -1)")
				require.Equal(t, [][2]int{{1, -1}, {2, -1}}, queryIntPairs("SELECT id, a FROM p_fail ORDER BY id"))

				// COPY companion AUTO_INCREMENT must reconcile to the requested offset while enforcing CHECK.
				// Use a value above the default 10,000 pre-allocation step so the allocated ID proves
				// COPY propagated the requested offset rather than keeping the source catalog offset.
				exec("CREATE TABLE copy_option_boundaries (id INT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
				exec("ALTER TABLE copy_option_boundaries ALTER CHECK c ENFORCED, AUTO_INCREMENT = 20000")
				exec("INSERT INTO copy_option_boundaries (a) VALUES (1)")
				var id int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT id FROM copy_option_boundaries").Scan(&id))
				require.Equal(t, 20000, id)
				_, err = conn.ExecContext(ctx, "INSERT INTO copy_option_boundaries (a) VALUES (-1)")
				require.ErrorContains(t, err, "Check constraint 'c' is violated")

				// COPY companion COMMENT must enforce the same 2048-character boundary as INPLACE.
				exec("CREATE TABLE comment_copy (id INT, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
				_, err = conn.ExecContext(ctx, fmt.Sprintf(
					"ALTER TABLE comment_copy ALTER CHECK c ENFORCED, COMMENT = '%s'",
					strings.Repeat("x", 2049)))
				require.ErrorContains(t, err, "comment for field 'comment_copy' is too long")
				exec("INSERT INTO comment_copy VALUES (1, -1)")
				exec("DELETE FROM comment_copy")
				maxComment := strings.Repeat("x", 2048)
				exec(fmt.Sprintf("ALTER TABLE comment_copy ALTER CHECK c ENFORCED, COMMENT = '%s'", maxComment))
				var storedComment string
				require.NoError(t, conn.QueryRowContext(ctx, `
					SELECT table_comment FROM information_schema.tables
					WHERE table_schema = ? AND table_name = 'comment_copy'`, database).Scan(&storedComment))
				require.Equal(t, maxComment, storedComment)
				_, err = conn.ExecContext(ctx, "INSERT INTO comment_copy VALUES (2, -1)")
				require.ErrorContains(t, err, "Check constraint 'c' is violated")

				exec("DROP DATABASE " + database)
				var remaining int
				require.NoError(t, conn.QueryRowContext(ctx,
					"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?", database).Scan(&remaining))
				require.Zero(t, remaining)
				t.Logf("ROUND%d_PASS=true POST_RUN%d_CLEANUP_VERIFIED=true", round, round)
			}(round)
		}
		t.Log("SAME_INSTANCE_PASS=2/2")
	})
}

func TestAlterCheckTinyAutoIncrementInplace(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		queryIDAndState := func(table string) (int, string) {
			t.Helper()
			var id int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT id FROM "+table).Scan(&id))
			var enforced string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT enforced FROM information_schema.table_constraints
				WHERE table_schema = 'alter_check_tiny' AND table_name = ? AND constraint_name = 'c'`, table).Scan(&enforced))
			return id, enforced
		}
		queryCheckState := func(table string) string {
			t.Helper()
			var enforced string
			require.NoError(t, conn.QueryRowContext(ctx, `
				SELECT cc.enforced FROM mo_check_constraints() cc
				WHERE cc.constraint_schema = 'alter_check_tiny' AND cc.table_name = ? AND cc.constraint_name = 'c'`, table).
				Scan(&enforced))
			return enforced
		}

		exec("DROP DATABASE IF EXISTS alter_check_tiny")
		exec("CREATE DATABASE alter_check_tiny")
		defer func() {
			_, _ = conn.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS alter_check_tiny")
		}()
		exec("USE alter_check_tiny")

		// A compound INPLACE statement must publish both final CHECK states.
		for i, clauses := range []string{
			"ALTER CHECK qty_ok ENFORCED, ALTER CHECK cap_ok NOT ENFORCED",
			"ALTER CHECK cap_ok NOT ENFORCED, ALTER CHECK qty_ok ENFORCED",
		} {
			table := fmt.Sprintf("compound_%d", i)
			exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, qty INT, cap INT, CONSTRAINT qty_ok CHECK (qty >= 0) NOT ENFORCED, CONSTRAINT cap_ok CHECK (cap <= 10))")
			showCreate := func() string {
				t.Helper()
				var name, ddl string
				require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+table).Scan(&name, &ddl))
				return ddl
			}
			original := showCreate()
			exec("INSERT INTO " + table + " VALUES (1, -1, 5)")
			_, err := conn.ExecContext(ctx, "ALTER TABLE "+table+" "+clauses)
			require.ErrorContains(t, err, "Check constraint 'qty_ok' is violated")
			require.Equal(t, original, showCreate())
			_, err = conn.ExecContext(ctx, "INSERT INTO "+table+" VALUES (2, 1, 20)")
			require.ErrorContains(t, err, "Check constraint 'cap_ok' is violated")
			exec("INSERT INTO " + table + " VALUES (2, -2, 5)")
			exec("UPDATE " + table + " SET qty = 1")
			exec("ALTER TABLE " + table + " " + clauses)
			ddl := showCreate()
			require.Contains(t, ddl, "CONSTRAINT `qty_ok` CHECK (`qty` >= 0),")
			require.Contains(t, ddl, "CONSTRAINT `cap_ok` CHECK (`cap` <= 10) NOT ENFORCED")
			_, err = conn.ExecContext(ctx, "INSERT INTO "+table+" VALUES (3, -1, 5)")
			require.ErrorContains(t, err, "Check constraint 'qty_ok' is violated")
			exec("INSERT INTO " + table + " VALUES (3, 1, 20)")
		}

		// The compound AUTO_INCREMENT option uses COPY. Narrow columns
		// reserve generated IDs on demand, so an empty table can start at 20.
		exec("CREATE TABLE tiny_copy (id TINYINT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
		exec("ALTER TABLE tiny_copy ALTER CHECK c ENFORCED, AUTO_INCREMENT = 20")
		exec("INSERT INTO tiny_copy (a) VALUES (1)")
		copyID, copyState := queryIDAndState("tiny_copy")
		require.Equal(t, 20, copyID)
		require.Equal(t, "YES", copyState)
		_, err = conn.ExecContext(ctx, "INSERT INTO tiny_copy (a) VALUES (-1)")
		require.ErrorContains(t, err, "Check constraint 'c' is violated")

		exec("CREATE TABLE tiny_copy_populated (id TINYINT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
		exec("INSERT INTO tiny_copy_populated VALUES (40, 1), (60, 1)")
		exec("DELETE FROM tiny_copy_populated WHERE id = 60")
		exec("ALTER TABLE tiny_copy_populated ALTER CHECK c ENFORCED, AUTO_INCREMENT = 20")
		exec("INSERT INTO tiny_copy_populated (a) VALUES (2)")
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT id FROM tiny_copy_populated WHERE a = 2").Scan(&copyID))
		require.Equal(t, 61, copyID)
		require.Equal(t, "YES", queryCheckState("tiny_copy_populated"))

		exec("CREATE TABLE tiny_copy_fail (id TINYINT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
		exec("INSERT INTO tiny_copy_fail (a) VALUES (-1)")
		_, err = conn.ExecContext(ctx, "ALTER TABLE tiny_copy_fail ALTER CHECK c ENFORCED, AUTO_INCREMENT = 20")
		require.ErrorContains(t, err, "Check constraint 'c' is violated")
		require.Equal(t, "NO", queryCheckState("tiny_copy_fail"))
		exec("INSERT INTO tiny_copy_fail (a) VALUES (-2)")
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT id FROM tiny_copy_fail WHERE a = -2").Scan(&copyID))
		require.Equal(t, 2, copyID)

		// A signed empty TINYINT table can transition through both states and
		// still allocate a representable generated value without COPY.
		exec("CREATE TABLE tiny_signed (id TINYINT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0))")
		exec("ALTER TABLE tiny_signed ALTER CHECK c NOT ENFORCED")
		exec("ALTER TABLE tiny_signed ALTER CHECK c ENFORCED")
		exec("ALTER TABLE tiny_signed ALTER CHECK c ENFORCED")
		exec("INSERT INTO tiny_signed (a) VALUES (1)")
		id, enforced := queryIDAndState("tiny_signed")
		require.Equal(t, 1, id)
		require.Equal(t, "YES", enforced)
		require.Equal(t, "YES", queryCheckState("tiny_signed"))

		// The unsigned variant starts NOT ENFORCED, so ENFORCED is a genuine
		// empty-table INPLACE transition and the following insert must work.
		exec("CREATE TABLE tiny_unsigned (id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
		exec("ALTER TABLE tiny_unsigned ALTER CHECK c ENFORCED")
		exec("ALTER TABLE tiny_unsigned ALTER CHECK c ENFORCED")
		exec("INSERT INTO tiny_unsigned (a) VALUES (1)")
		id, enforced = queryIDAndState("tiny_unsigned")
		require.Equal(t, 1, id)
		require.Equal(t, "YES", enforced)

		// A violating row must reject re-enforcement with 3819 semantics and
		// leave the source CHECK state unchanged.
		exec("CREATE TABLE tiny_bad (id TINYINT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
		exec("INSERT INTO tiny_bad (a) VALUES (-1)")
		_, err = conn.ExecContext(ctx, "ALTER TABLE tiny_bad ALTER CHECK c ENFORCED")
		require.ErrorContains(t, err, "Check constraint 'c' is violated")
		var state string
		require.NoError(t, conn.QueryRowContext(ctx, `
			SELECT enforced FROM information_schema.table_constraints
			WHERE table_schema = 'alter_check_tiny' AND table_name = 'tiny_bad' AND constraint_name = 'c'`).Scan(&state))
		require.Equal(t, "NO", state)

		// A deleted highest issued ID remains reserved. Re-enabling an empty
		// table must not reset the allocator and reuse ID 1.
		exec("CREATE TABLE tiny_deleted (id TINYINT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
		exec("INSERT INTO tiny_deleted VALUES (127, -1)")
		exec("DELETE FROM tiny_deleted WHERE id = 127")
		exec("ALTER TABLE tiny_deleted ALTER CHECK c ENFORCED")
		_, err = conn.ExecContext(ctx, "INSERT INTO tiny_deleted (a) VALUES (1)")
		require.Error(t, err)
		require.NotContains(t, err.Error(), "Duplicate entry '1'")

		// SQL NULL passes a CHECK predicate during re-enablement.
		exec("CREATE TABLE tiny_null (id TINYINT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
		exec("INSERT INTO tiny_null (a) VALUES (NULL)")
		exec("ALTER TABLE tiny_null ALTER CHECK c ENFORCED")
		_, state = queryIDAndState("tiny_null")
		require.Equal(t, "YES", state)
		require.Equal(t, "YES", queryCheckState("tiny_null"))

		// Create a pre-upgrade catalog row with CHECK SQL only, without
		// the structured CHECK definitions supplied by today's CREATE planner.
		const legacySQL = "CREATE TABLE legacy (a INT PRIMARY KEY, CONSTRAINT c CHECK (a > 0))"
		legacy := &plan.TableDef{
			Name: "legacy",
			Cols: []*plan.ColDef{{Name: "a", OriginName: "a", Typ: plan.Type{Id: int32(types.T_int32)}, Primary: true}},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
			Defs: []*plan.TableDef_DefType{{Def: &plan.TableDef_DefType_Properties{Properties: &plan.PropertiesDef{Properties: []*plan.Property{
				{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemOrdinaryRel},
				{Key: catalog.SystemRelAttr_CreateSQL, Value: legacySQL},
			}}}}},
		}
		defs, _, err := engine.PlanDefsToExeDefs(legacy)
		require.NoError(t, err)
		svc := cn.RawService().(cnservice.Service)
		txnCtx := defines.AttachAccountId(ctx, 0)
		txn, err := svc.GetTxnClient().New(txnCtx, svc.GetTxnClient().GetLatestCommitTS())
		require.NoError(t, err)
		require.NoError(t, svc.GetEngine().New(txnCtx, txn))
		database, err := svc.GetEngine().Database(txnCtx, "alter_check_tiny", txn)
		require.NoError(t, err)
		require.NoError(t, database.Create(context.WithValue(txnCtx, defines.SqlKey{}, legacySQL), "legacy", append(engine.PlanColsToExeCols(legacy.Cols), defs...)))
		require.NoError(t, txn.Commit(txnCtx))
		_, err = svc.GetTxnClient().WaitLogTailAppliedAt(txnCtx, txn.Txn().CommitTS)
		require.NoError(t, err)
		readExtra := func() *api.SchemaExtra {
			t.Helper()
			var raw []byte
			require.NoError(t, conn.QueryRowContext(ctx, `SELECT extra_info FROM mo_catalog.mo_tables WHERE reldatabase = 'alter_check_tiny' AND relname = 'legacy'`).Scan(&raw))
			return api.MustUnmarshalTblExtra(raw)
		}
		require.Empty(t, readExtra().Checks)
		exec("ALTER TABLE legacy ALTER CHECK c NOT ENFORCED")
		stored := readExtra()
		require.Len(t, stored.Checks, 1)
		require.Equal(t, "c", stored.Checks[0].Name)
		require.Equal(t, []string{"c"}, stored.NotEnforcedChecks)
		var name, ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE legacy").Scan(&name, &ddl))
		require.Contains(t, ddl, "NOT ENFORCED")
		require.Equal(t, "NO", queryCheckState("legacy"))
	})
}

// Use the existing lock-operation hook to stop ALTER after its RC statement
// snapshot is fixed. The writer commits before the source table lock is
// requested, so the validation must use the ordered lock-held frontier.
func TestAlterCheckSnapshotVisibility(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		ddlCN, err := cluster.GetCNService(0)
		require.NoError(t, err)
		writerCN, err := cluster.GetCNService(1)
		require.NoError(t, err)
		ddl := alterCheckConnection(t, ctx, ddlCN)
		writer := alterCheckConnection(t, ctx, writerCN)
		const db = "alter_check_visibility"
		alterCheckExec(t, ctx, ddl, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, ddl, "CREATE DATABASE "+db)
		defer func() { _, _ = ddl.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		t.Run("stored_enum_truth", func(t *testing.T) {
			table := db + ".enum_truth"
			alterCheckExec(t, ctx, ddl, "CREATE TABLE "+table+" (e ENUM('0','1'), CONSTRAINT c CHECK (e) NOT ENFORCED)")
			alterCheckExec(t, ctx, ddl, "INSERT INTO "+table+" VALUES ('0'), (NULL)")
			alterCheckExec(t, ctx, ddl, "ALTER TABLE "+table+" ALTER CHECK c ENFORCED, ALGORITHM=INPLACE")
			alterCheckExec(t, ctx, ddl, "INSERT INTO "+table+" VALUES ('0'), (NULL)")
		})
		for _, tc := range []struct {
			name, clauses string
		}{
			{"single", "ALTER CHECK qty_ok ENFORCED"},
			{"enable_first", "ALTER CHECK qty_ok ENFORCED, ALTER CHECK cap_ok NOT ENFORCED"},
			{"disable_first", "ALTER CHECK cap_ok NOT ENFORCED, ALTER CHECK qty_ok ENFORCED"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := db + "." + tc.name
				alterCheckExec(t, ctx, ddl, "CREATE TABLE "+table+" (id INT PRIMARY KEY, qty INT, cap INT, CONSTRAINT qty_ok CHECK (qty >= 0) NOT ENFORCED, CONSTRAINT cap_ok CHECK (cap <= 10))")
				var tableID uint64
				require.NoError(t, ddl.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?", db, tc.name).Scan(&tableID))
				showCreate := func() string {
					var name, sql string
					require.NoError(t, ddl.QueryRowContext(ctx, "SHOW CREATE TABLE "+table).Scan(&name, &sql))
					return sql
				}
				original := showCreate()
				waitAlterCheckCommit(t, ctx, ddlCN, writerCN)
				hook := moruntime.MustGetTestingContext(ddlCN.ServiceID())
				paused, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				workCtx, stop := context.WithCancel(ctx)
				var first atomic.Bool
				var tookNoWait atomic.Bool
				var resumed sync.Once
				resume := func() { resumed.Do(func() { close(release) }) }
				before, adjust := hook.GetBeforeLockFunc(), hook.GetAdjustLockResultFunc()
				var alterErr error
				go func() {
					defer close(done)
					svc := ddlCN.RawService().(cnservice.Service)
					alterErr = svc.GetSQLExecutor().ExecTxn(workCtx, func(tx executor.TxnExecutor) error {
						txnID := bytes.Clone(tx.Txn().Txn().ID)
						defer hook.SetBeforeLockFunc(before)
						defer hook.SetAdjustLockResultFunc(adjust)
						hook.SetBeforeLockFunc(func(idTxn []byte, id uint64) {
							// DML also takes a shared catalog row lock. Pause before
							// ALTER acquires its exclusive metadata lock so the writer
							// can commit before either exclusive lock is requested.
							if bytes.Equal(idTxn, txnID) && id == catalog.MO_TABLES_ID && first.CompareAndSwap(false, true) {
								close(paused)
								select {
								case <-release:
								case <-workCtx.Done():
								}
							}
						})
						hook.SetAdjustLockResultFunc(func(idTxn []byte, id uint64, result *lock.Result) {
							if bytes.Equal(idTxn, txnID) && id == tableID {
								tookNoWait.Store(!result.HasConflict)
							}
						})

						res, err := tx.Exec("ALTER TABLE "+table+" "+tc.clauses, executor.StatementOption{})
						if err == nil {
							res.Close()
						}
						return err
					}, executor.Options{}.WithAccountID(catalog.System_Account).WithMinCommittedTS(svc.GetTxnClient().GetLatestCommitTS()))
				}()
				defer func() {
					stop()
					resume()
					<-done
				}()
				select {
				case <-paused:
				case <-done:
					t.Fatalf("ALTER exited before catalog lock: %v", alterErr)
				case <-workCtx.Done():
					t.Fatal(workCtx.Err())
				}
				writerCtx, cancelWriter := context.WithTimeout(ctx, 30*time.Second)
				defer cancelWriter()
				alterCheckExec(t, writerCtx, writer, "INSERT INTO "+table+" VALUES (1, -1, 5)")
				resume()
				<-done
				require.True(t, tookNoWait.Load(), "source table lock must take the no-wait path")
				require.ErrorContains(t, alterErr, "Check constraint 'qty_ok' is violated")
				require.Equal(t, original, showCreate())
				var count int
				require.NoError(t, ddl.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE id=1 AND qty=-1 AND cap=5").Scan(&count))
				require.Equal(t, 1, count)
				_, err := ddl.ExecContext(ctx, "INSERT INTO "+table+" VALUES (2, 1, 20)")
				require.ErrorContains(t, err, "Check constraint 'cap_ok' is violated")
				alterCheckExec(t, ctx, ddl, "INSERT INTO "+table+" VALUES (2, -2, 5)")
			})
		}
	})
}

// Independent sessions on different CNs do not share a commit frontier.
func waitAlterCheckCommit(t *testing.T, ctx context.Context, from, to ServiceOperator) {
	t.Helper()
	ts := from.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
	require.NoError(t, to.RawService().(cnservice.Service).GetTxnClient().SyncLatestCommitTS(ctx, ts))
}

func alterCheckConnection(t *testing.T, ctx context.Context, cn ServiceOperator) *sql.Conn {
	t.Helper()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func alterCheckExec(t *testing.T, ctx context.Context, conn *sql.Conn, stmt string) {
	t.Helper()
	_, err := conn.ExecContext(ctx, stmt)
	require.NoError(t, err, stmt)
}

func TestAlterCheckColdCN(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cnA, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cnB, err := cluster.GetCNService(1)
		require.NoError(t, err)
		a, b := alterCheckConnection(t, ctx, cnA), alterCheckConnection(t, ctx, cnB)
		const db = "alter_check_cold"
		alterCheckExec(t, ctx, a, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, a, "CREATE DATABASE "+db)
		defer func() { _, _ = a.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		for _, tc := range []struct {
			name, algorithm string
			target          *sql.Conn
			evict           bool
		}{
			{"warm_default", "", a, false},
			{"warm_copy", ", ALGORITHM=COPY", a, false},
			{"cold_default", "", b, false},
			{"cold_copy", ", ALGORITHM=COPY", b, false},
			{"evicted_default", "", a, true},
			{"evicted_copy", ", ALGORITHM=COPY", a, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := db + "." + tc.name
				alterCheckExec(t, ctx, a, "CREATE TABLE "+table+" (ID TINYINT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
				var tableID, offset uint64
				require.NoError(t, a.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?", db, tc.name).Scan(&tableID))
				require.NoError(t, a.QueryRowContext(ctx, "SELECT offset FROM mo_catalog.mo_increment_columns WHERE table_id=? AND col_name='id'", tableID).Scan(&offset))
				require.Zero(t, offset, "CREATE must not reserve narrow IDs")
				if tc.evict {
					require.NoError(t, incrservice.GetAutoIncrementService(cnA.ServiceID()).Reload(ctx, tableID))
				}
				if tc.target == b {
					waitAlterCheckCommit(t, ctx, cnA, cnB)
				}
				alterCheckExec(t, ctx, tc.target, "ALTER TABLE "+table+" ALTER CHECK c ENFORCED, AUTO_INCREMENT=20"+tc.algorithm)
				alterCheckExec(t, ctx, tc.target, "INSERT INTO "+table+" (a) VALUES (1)")
				var id int
				require.NoError(t, tc.target.QueryRowContext(ctx, "SELECT id FROM "+table).Scan(&id))
				require.Equal(t, 20, id)
				// Exercise a fresh allocator cache on the other CN after COPY.
				other := a
				if tc.target == a {
					waitAlterCheckCommit(t, ctx, cnA, cnB)
					other = b
				} else {
					waitAlterCheckCommit(t, ctx, cnB, cnA)
				}
				alterCheckExec(t, ctx, other, "INSERT INTO "+table+" (a) VALUES (2)")
				require.NoError(t, other.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE a=2").Scan(&id))
				require.Equal(t, 21, id)
				_, err := tc.target.ExecContext(ctx, "INSERT INTO "+table+" (a) VALUES (-1)")
				require.ErrorContains(t, err, "Check constraint 'c' is violated")
			})
		}
		for _, tc := range []struct {
			name, typ      string
			invalid, limit int
		}{{"signed", "TINYINT", 128, 127}, {"unsigned", "TINYINT UNSIGNED", 256, 255}} {
			t.Run(tc.name+"_range", func(t *testing.T) {
				table := db + "." + tc.name + "_range"
				alterCheckExec(t, ctx, a, "CREATE TABLE "+table+" (id "+tc.typ+" AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
				waitAlterCheckCommit(t, ctx, cnA, cnB)
				_, err := b.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ALTER CHECK c ENFORCED, AUTO_INCREMENT=%d, ALGORITHM=COPY", table, tc.invalid))
				require.ErrorContains(t, err, "out of range")
				alterCheckExec(t, ctx, b, fmt.Sprintf("INSERT INTO %s VALUES (%d, 1)", table, tc.limit))
				alterCheckExec(t, ctx, b, fmt.Sprintf("DELETE FROM %s WHERE id=%d", table, tc.limit))
				_, err = b.ExecContext(ctx, "INSERT INTO "+table+" (a) VALUES (1)")
				require.ErrorContains(t, err, "out of range")
				waitAlterCheckCommit(t, ctx, cnB, cnA)
				alterCheckExec(t, ctx, a, "ALTER TABLE "+table+" ALTER CHECK c ENFORCED, AUTO_INCREMENT=20, ALGORITHM=COPY")
				waitAlterCheckCommit(t, ctx, cnA, cnB)
				_, err = b.ExecContext(ctx, "INSERT INTO "+table+" (a) VALUES (1)")
				require.ErrorContains(t, err, "out of range")
			})
		}
	})
}

func TestAlterCheckTwoCNDeletedExplicitID(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cnA, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cnB, err := cluster.GetCNService(1)
		require.NoError(t, err)
		a, b := alterCheckConnection(t, ctx, cnA), alterCheckConnection(t, ctx, cnB)
		const db = "alter_check_two_cn"
		const table = db + ".t"
		const offsetSQL = "SELECT offset FROM mo_catalog.mo_increment_columns WHERE table_id=? AND col_name='id'"
		alterCheckExec(t, ctx, b, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, b, "CREATE DATABASE "+db)
		defer func() { _, _ = a.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		alterCheckExec(t, ctx, b, "CREATE TABLE "+table+" (id INT AUTO_INCREMENT PRIMARY KEY, a INT, CONSTRAINT c CHECK (a > 0) NOT ENFORCED)")
		var tableID, offset uint64
		require.NoError(t, b.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname='t'", db).Scan(&tableID))
		require.NoError(t, b.QueryRowContext(ctx, offsetSQL, tableID).Scan(&offset))
		require.Equal(t, uint64(10000), offset)
		waitAlterCheckCommit(t, ctx, cnB, cnA)
		alterCheckExec(t, ctx, a, "INSERT INTO "+table+" (a) VALUES (1)")
		var id int
		require.NoError(t, a.QueryRowContext(ctx, "SELECT id FROM "+table).Scan(&id))
		require.Equal(t, 10001, id)
		require.NoError(t, a.QueryRowContext(ctx, offsetSQL, tableID).Scan(&offset))
		require.Equal(t, uint64(20000), offset)
		waitAlterCheckCommit(t, ctx, cnA, cnB)

		// Exceed both CNs' reserved ranges so the explicit insert advances
		// the durable minimum and synchronously refills CN B's cache.
		alterCheckExec(t, ctx, b, "INSERT INTO "+table+" VALUES (25000, 2)")
		require.NoError(t, b.QueryRowContext(ctx, offsetSQL, tableID).Scan(&offset))
		require.Equal(t, uint64(35000), offset)
		res, err := b.ExecContext(ctx, "DELETE FROM "+table+" WHERE id=25000")
		require.NoError(t, err)
		deleted, err := res.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, deleted)
		waitAlterCheckCommit(t, ctx, cnB, cnA)
		require.NoError(t, a.QueryRowContext(ctx, "SELECT max(id) FROM "+table).Scan(&id))
		require.Equal(t, 10001, id)
		require.NoError(t, a.QueryRowContext(ctx, offsetSQL, tableID).Scan(&offset))
		require.Equal(t, uint64(35000), offset)
		alterCheckExec(t, ctx, a, "ALTER TABLE "+table+" ALTER CHECK c ENFORCED, AUTO_INCREMENT=20, ALGORITHM=COPY")
		alterCheckExec(t, ctx, a, "INSERT INTO "+table+" (a) VALUES (3)")
		require.NoError(t, a.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE a=3").Scan(&id))
		require.Greater(t, id, 35000, "COPY must retain the durable high-water mark")
	})
}

func TestAlterCheckNarrowMixedBatch(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cnA, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cnB, err := cluster.GetCNService(1)
		require.NoError(t, err)
		a, b := alterCheckConnection(t, ctx, cnA), alterCheckConnection(t, ctx, cnB)
		const db = "alter_check_mixed"
		alterCheckExec(t, ctx, a, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, a, "CREATE DATABASE "+db)
		defer func() { _, _ = a.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		for _, tc := range []struct {
			name, typ string
			limit     int
			cold      bool
		}{
			{"i8", "TINYINT", 127, false},
			{"i16", "SMALLINT", 32767, false},
			{"u8", "TINYINT UNSIGNED", 255, true},
			{"u16", "SMALLINT UNSIGNED", 65535, false},
		} {
			for _, endpoint := range []bool{false, true} {
				name := fmt.Sprintf("%s_%t", tc.name, endpoint)
				t.Run(name, func(t *testing.T) {
					table := db + "." + name
					alterCheckExec(t, ctx, a, "CREATE TABLE "+table+" (a "+tc.typ+" AUTO_INCREMENT)")
					// Use u8 for the cross-CN handoff and test the other widths locally.
					target := a
					if tc.cold {
						waitAlterCheckCommit(t, ctx, cnA, cnB)
						target = b
					}
					stmt := "INSERT INTO " + table + " VALUES (NULL),(3),(NULL)"
					want := "1,3,4"
					offset := 4
					if endpoint {
						stmt = fmt.Sprintf("INSERT INTO %s VALUES (NULL),(3),(NULL),(6),(NULL),(%d)", table, tc.limit)
						want = fmt.Sprintf("1,3,4,6,7,%d", tc.limit)
						offset = tc.limit
					}
					alterCheckExec(t, ctx, target, stmt)
					var first, durable int
					var values string
					require.NoError(t, target.QueryRowContext(ctx, "SELECT LAST_INSERT_ID()").Scan(&first))
					require.Equal(t, 1, first)
					require.NoError(t, target.QueryRowContext(ctx, "SELECT group_concat(a ORDER BY a) FROM "+table).Scan(&values))
					require.Equal(t, want, values)
					require.NoError(t, target.QueryRowContext(ctx, "SELECT offset FROM mo_catalog.mo_increment_columns WHERE table_id=(SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?) AND col_name='a'", db, name).Scan(&durable))
					require.Equal(t, offset, durable)
					if tc.cold {
						waitAlterCheckCommit(t, ctx, cnB, cnA)
					}
					if endpoint {
						_, err := a.ExecContext(ctx, "INSERT INTO "+table+" VALUES ()")
						require.ErrorContains(t, err, "out of range")
					} else {
						alterCheckExec(t, ctx, a, "INSERT INTO "+table+" VALUES ()")
						require.NoError(t, a.QueryRowContext(ctx, "SELECT max(a) FROM "+table).Scan(&durable))
						require.Equal(t, 5, durable)
						require.NoError(t, a.QueryRowContext(ctx, "SELECT LAST_INSERT_ID()").Scan(&first))
						require.Equal(t, 5, first)
					}
				})
			}
		}
	})
}

func TestAlterCheckAutoColumnRename(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cnA, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cnB, err := cluster.GetCNService(1)
		require.NoError(t, err)
		a, b := alterCheckConnection(t, ctx, cnA), alterCheckConnection(t, ctx, cnB)
		const db = "alter_check_rename_auto"
		alterCheckExec(t, ctx, a, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, a, "CREATE DATABASE "+db)
		defer func() { _, _ = a.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		for _, tc := range []struct{ name, typ string }{{"wide", "INT"}, {"tiny", "TINYINT"}, {"small", "SMALLINT UNSIGNED"}} {
			t.Run(tc.name, func(t *testing.T) {
				table := db + "." + tc.name
				alterCheckExec(t, ctx, a, "CREATE TABLE "+table+" (k INT PRIMARY KEY, old_id "+tc.typ+" AUTO_INCREMENT, other INT)")
				var tableID uint64
				require.NoError(t, a.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?", db, tc.name).Scan(&tableID))
				alterCheckExec(t, ctx, a, "ALTER TABLE "+table+" RENAME COLUMN old_id TO new_id, ALGORITHM=INPLACE")
				alterCheckExec(t, ctx, a, "ALTER TABLE "+table+" RENAME COLUMN new_id TO final_id, ALGORITHM=INPLACE")
				alterCheckExec(t, ctx, a, "ALTER TABLE "+table+" RENAME COLUMN other TO old_id, ALGORITHM=INPLACE")
				waitAlterCheckCommit(t, ctx, cnA, cnB)
				alterCheckExec(t, ctx, b, "INSERT INTO "+table+" (k,old_id) VALUES (1,99)")
				var id int
				require.NoError(t, b.QueryRowContext(ctx, "SELECT final_id FROM "+table+" WHERE k=1").Scan(&id))
				if tc.name != "wide" {
					require.Equal(t, 1, id)
				} else {
					require.Positive(t, id)
				}
				svc := incrservice.GetAutoIncrementService(cnB.ServiceID())
				accountCtx := defines.AttachAccountId(ctx, catalog.System_Account)
				warm := incrservice.GetAutoIncrementService(cnA.ServiceID())
				warmNext, err := warm.CurrentValue(accountCtx, tableID, "final_id")
				require.NoError(t, err)
				require.Positive(t, warmNext)
				next, err := svc.CurrentValue(accountCtx, tableID, "final_id")
				require.NoError(t, err)
				require.Equal(t, uint64(id+1), next)
				// SHOW CREATE reads by the visible name. A renamed allocator
				// must still resolve, while the reused name is not an allocator.
				var peek uint64
				var reused sql.NullInt64
				query := fmt.Sprintf("SELECT internal_auto_increment('%s','%s','final_id'), internal_auto_increment('%s','%s','old_id')", db, tc.name, db, tc.name)
				require.NoError(t, b.QueryRowContext(ctx, query).Scan(&peek, &reused))
				require.Equal(t, next, peek)
				require.False(t, reused.Valid)
				// The name reused by a non-auto column cannot resolve the allocator.
				next, err = svc.CurrentValue(accountCtx, tableID, "old_id")
				require.NoError(t, err)
				require.Zero(t, next)
				// A reset requested using the current SQL name must address the
				// original durable key. TRUNCATE then exercises replacement policy.
				require.NoError(t, svc.SetOffset(accountCtx, tableID, "final_id", 30, nil))
				require.NoError(t, incrservice.GetAutoIncrementService(cnA.ServiceID()).Reload(accountCtx, tableID))
				alterCheckExec(t, ctx, b, "INSERT INTO "+table+" (k) VALUES (2)")
				require.NoError(t, b.QueryRowContext(ctx, "SELECT final_id FROM "+table+" WHERE k=2").Scan(&id))
				require.Equal(t, 31, id)
				alterCheckExec(t, ctx, b, "TRUNCATE TABLE "+table)
				waitAlterCheckCommit(t, ctx, cnB, cnA)
				alterCheckExec(t, ctx, a, "INSERT INTO "+table+" (k) VALUES (3)")
				require.NoError(t, a.QueryRowContext(ctx, "SELECT final_id FROM "+table+" WHERE k=3").Scan(&id))
				require.Positive(t, id)
				if tc.name != "wide" {
					require.Equal(t, 1, id)
				}
			})
		}
	})
}

// Pause a real demand reservation after its durable commit, before the issuing
// CN consumes the returned ID. A different CN can then commit that explicit ID.
type demandCollisionStore struct {
	incrservice.IncrValueStore
	tableID  atomic.Uint64
	reserved chan uint64
	release  chan struct{}
	paused   atomic.Bool
}

func (s *demandCollisionStore) AllocateBatch(ctx context.Context, tableID uint64, name string, plan func(uint64, uint64) (uint64, error), txn client.TxnOperator) (timestamp.Timestamp, error) {
	var reserved uint64
	ts, err := s.IncrValueStore.AllocateBatch(ctx, tableID, name, func(offset, step uint64) (uint64, error) {
		next, err := plan(offset, step)
		reserved = next
		return next, err
	}, txn)
	if err == nil && tableID == s.tableID.Load() && name == "id" && s.paused.CompareAndSwap(false, true) {
		s.reserved <- reserved
		select {
		case <-s.release:
		case <-ctx.Done():
			return timestamp.Timestamp{}, ctx.Err()
		}
	}
	return ts, err
}

func TestAlterCheckDemandManualPKCollision(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cnA, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cnB, err := cluster.GetCNService(1)
		require.NoError(t, err)
		rawA, rawB := cnA.RawService().(cnservice.Service), cnB.RawService().(cnservice.Service)
		sid := cnB.ServiceID()
		sqlStore, err := incrservice.NewSQLStore(rawB.GetSQLExecutor(), lockservice.GetLockServiceByServiceID(sid), rawB.GetTxnClient().WaitLogTailAppliedAt)
		require.NoError(t, err)
		store := &demandCollisionStore{IncrValueStore: sqlStore, reserved: make(chan uint64, 1), release: make(chan struct{})}
		original := incrservice.GetAutoIncrementService(sid)
		replacement := incrservice.NewIncrService(sid, store, incrservice.Config{})
		incrservice.SetAutoIncrementServiceByID(sid, replacement)
		var released sync.Once
		release := func() { released.Do(func() { close(store.release) }) }
		defer func() {
			release()
			incrservice.SetAutoIncrementServiceByID(sid, original)
			replacement.Close()
		}()
		a, b := alterCheckConnection(t, ctx, cnA), alterCheckConnection(t, ctx, cnB)
		const db = "alter_check_demand_collision"
		const table = db + ".t"
		alterCheckExec(t, ctx, a, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, a, "CREATE DATABASE "+db)
		defer func() { _, _ = a.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		alterCheckExec(t, ctx, a, "CREATE TABLE "+table+" (id SMALLINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, k INT)")
		var tableID uint64
		require.NoError(t, a.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname='t'", db).Scan(&tableID))
		store.tableID.Store(tableID)
		waitAlterCheckCommit(t, ctx, cnA, cnB)
		done := make(chan error, 1)
		var inserting sync.WaitGroup
		inserting.Add(1)
		go func() {
			defer inserting.Done()
			_, err := b.ExecContext(ctx, "INSERT INTO "+table+" (k) VALUES (2)")
			done <- err
		}()
		defer func() { release(); inserting.Wait() }()
		select {
		case err := <-done:
			t.Fatalf("insert completed before reservation barrier: %v", err)
		case id := <-store.reserved:
			require.Equal(t, uint64(1), id)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		alterCheckExec(t, ctx, a, "INSERT INTO "+table+" VALUES (1,1)")
		commit := rawA.GetTxnClient().GetLatestCommitTS()
		require.False(t, commit.IsEmpty())
		_, err = rawB.GetTxnClient().WaitLogTailAppliedAt(ctx, commit)
		require.NoError(t, err)
		release()
		require.NoError(t, <-done)
		var id int
		require.NoError(t, b.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE k=2").Scan(&id))
		require.Equal(t, 2, id)
		require.NoError(t, b.QueryRowContext(ctx, "SELECT LAST_INSERT_ID()").Scan(&id))
		require.Equal(t, 2, id)
		alterCheckExec(t, ctx, b, "INSERT INTO "+table+" (k) VALUES (3)")
		require.NoError(t, b.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE k=3").Scan(&id))
		require.Equal(t, 3, id)
	})
}

// Pause the metadata read after it has resolved its table definition, before
// the allocator lookup. Intercept both lookup forms to exercise the R6 path
// with exactly the same phase barrier.
type pausedCurrentValueService struct {
	incrservice.AutoIncrementService
	tableID uint64
	started chan struct{}
	release chan struct{}
	paused  atomic.Bool
}

func (s *pausedCurrentValueService) pause(ctx context.Context, tableID uint64) error {
	if tableID == s.tableID && s.paused.CompareAndSwap(false, true) {
		close(s.started)
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (s *pausedCurrentValueService) CurrentValue(ctx context.Context, tableID uint64, name string) (uint64, error) {
	if err := s.pause(ctx, tableID); err != nil {
		return 0, err
	}
	return s.AutoIncrementService.CurrentValue(ctx, tableID, name)
}

func (s *pausedCurrentValueService) CurrentValueByIndex(ctx context.Context, tableID uint64, index int) (uint64, error) {
	if err := s.pause(ctx, tableID); err != nil {
		return 0, err
	}
	return s.AutoIncrementService.CurrentValueByIndex(ctx, tableID, index)
}

// The wrapper intercepts only metadata lookups. Forward rename lifecycle
// calls so the catalog epoch and allocator generation advance together.
func (s *pausedCurrentValueService) RenameColumn(ctx context.Context, tableID uint64, oldName, newName string, colIndex int, txn client.TxnOperator) error {
	return incrservice.RenameColumn(ctx, s.AutoIncrementService, tableID, oldName, newName, colIndex, txn)
}

func TestAlterCheckCurrentValueRenameSnapshot(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		a, b := alterCheckConnection(t, ctx, cn), alterCheckConnection(t, ctx, cn)
		sid := cn.ServiceID()
		original := incrservice.GetAutoIncrementService(sid)
		const db = "alter_check_current_rename"
		alterCheckExec(t, ctx, a, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, a, "CREATE DATABASE "+db)
		defer func() { _, _ = a.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		for _, tc := range []struct {
			name, typ string
			reuse     bool
		}{
			{"wide", "BIGINT", false},
			{"reuse_wide", "BIGINT", true},
			{"reuse_narrow", "SMALLINT UNSIGNED", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := db + "." + tc.name
				alterCheckExec(t, ctx, a, "CREATE TABLE "+table+" (k INT PRIMARY KEY, old_id "+tc.typ+" AUTO_INCREMENT, other SMALLINT AUTO_INCREMENT)")
				alterCheckExec(t, ctx, a, "INSERT INTO "+table+" (k,other) VALUES (1,60)")
				var tableID uint64
				require.NoError(t, a.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?", db, tc.name).Scan(&tableID))
				query := "SELECT internal_auto_increment('" + db + "','" + tc.name + "')"
				var before uint64
				require.NoError(t, a.QueryRowContext(ctx, query).Scan(&before))
				require.Equal(t, uint64(2), before)
				wrapped := &pausedCurrentValueService{AutoIncrementService: original, tableID: tableID, started: make(chan struct{}), release: make(chan struct{})}
				incrservice.SetAutoIncrementServiceByID(sid, wrapped)
				var released sync.Once
				release := func() { released.Do(func() { close(wrapped.release) }) }
				var worker sync.WaitGroup
				defer func() {
					release()
					worker.Wait()
					incrservice.SetAutoIncrementServiceByID(sid, original)
				}()
				type result struct {
					value uint64
					err   error
				}
				done := make(chan result, 1)
				worker.Add(1)
				go func() {
					defer worker.Done()
					var got result
					got.err = a.QueryRowContext(ctx, query).Scan(&got.value)
					done <- got
				}()
				select {
				case <-wrapped.started:
				case got := <-done:
					t.Fatalf("metadata read returned before allocator barrier: %+v", got)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				alterCheckExec(t, ctx, b, "ALTER TABLE "+table+" RENAME COLUMN old_id TO new_id, ALGORITHM=INPLACE")
				if tc.reuse {
					alterCheckExec(t, ctx, b, "ALTER TABLE "+table+" RENAME COLUMN other TO old_id, ALGORITHM=INPLACE")
					accountCtx := defines.AttachAccountId(ctx, catalog.System_Account)
					other, err := original.CurrentValue(accountCtx, tableID, "old_id")
					require.NoError(t, err)
					require.Equal(t, uint64(61), other)
				}
				raw := cn.RawService().(cnservice.Service)
				_, err = raw.GetTxnClient().WaitLogTailAppliedAt(ctx, raw.GetTxnClient().GetLatestCommitTS())
				require.NoError(t, err)
				release()
				got := <-done
				require.NoError(t, got.err)
				require.Equal(t, before, got.value)
				var after uint64
				require.NoError(t, b.QueryRowContext(ctx, "SELECT auto_increment FROM information_schema.tables WHERE table_schema=? AND table_name=?", db, tc.name).Scan(&after))
				require.Equal(t, before, after)
			})
		}
	})
}

type countingIncrSQLExecutor struct {
	executor.SQLExecutor
	transactions int
}

func (e *countingIncrSQLExecutor) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
	e.transactions++
	return e.SQLExecutor.ExecTxn(ctx, fn, opts)
}

// Exercise the real CN independent transaction executor, including rollback,
// from the normal mixed demand allocation path and the missing-counter path.
func TestAlterCheckSQLRollbackTypedErrors(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		raw := cn.RawService().(cnservice.Service)
		sid := cn.ServiceID()
		counted := &countingIncrSQLExecutor{SQLExecutor: raw.GetSQLExecutor()}
		store, err := incrservice.NewSQLStore(counted, lockservice.GetLockServiceByServiceID(sid), raw.GetTxnClient().WaitLogTailAppliedAt)
		require.NoError(t, err)
		conn := alterCheckConnection(t, ctx, cn)
		const db = "alter_check_rollback_types"
		alterCheckExec(t, ctx, conn, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, conn, "CREATE DATABASE "+db)
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()
		alterCheckExec(t, ctx, conn, "CREATE TABLE "+db+".t (id TINYINT AUTO_INCREMENT PRIMARY KEY)")
		var tableID uint64
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname='t'", db).Scan(&tableID))

		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := vector.NewVec(types.T_int8.ToType())
		defer vec.Free(mp)
		require.NoError(t, vector.AppendFixed(vec, int8(127), false, mp))
		require.NoError(t, vector.AppendFixed(vec, int8(0), true, mp))
		s := incrservice.GetAutoIncrementService(sid)
		_, err = s.InsertValues(ctx, tableID, 0, nil, []*vector.Vector{vec}, 2, 0)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
		var msg pipeline.Message
		msg.SetMoError(ctx, err)
		decoded, ok := msg.TryToGetMoErr()
		require.True(t, ok)
		require.True(t, moerr.IsMoErrCode(decoded, moerr.ErrOutOfRange), "%v", decoded)
		require.Equal(t, uint16(1690), decoded.(*moerr.Error).MySQLCode())
		require.Equal(t, "22003", decoded.(*moerr.Error).SqlState())

		// A successful rollback never published the explicit minimum.
		cols, err := store.GetColumns(ctx, tableID, nil)
		require.NoError(t, err)
		require.Len(t, cols, 1)
		require.Zero(t, cols[0].Offset)
		require.NoError(t, store.UpdateMinValue(ctx, tableID, "id", 5, nil))
		require.NoError(t, store.UpdateMinValue(ctx, tableID, "id", 3, nil))
		cols, err = store.GetColumns(ctx, tableID, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(5), cols[0].Offset)

		// Physical removal through the real SQL store deterministically
		// invalidates the old generation, independent of cache temperature.
		alterCheckExec(t, ctx, conn, "DROP TABLE "+db+".t")
		_, err = store.Delete(ctx, tableID, timestamp.Timestamp{})
		require.NoError(t, err)
		counted.transactions = 0
		_, err = store.AllocateBatch(ctx, tableID, "id", func(offset, step uint64) (uint64, error) {
			t.Error("planner called on a missing counter")
			return offset + step, nil
		}, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		require.Equal(t, 4, counted.transactions)
		require.True(t, moerr.IsMoErrCode(store.UpdateMinValue(ctx, tableID, "id", 5, nil), moerr.ErrTxnNeedRetryWithDefChanged))
	})
}

func TestAutoIncrementAlterSnapshotVisibility(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		ddlCN, err := cluster.GetCNService(0)
		require.NoError(t, err)
		writerCN, err := cluster.GetCNService(1)
		require.NoError(t, err)
		ddl := alterCheckConnection(t, ctx, ddlCN)
		writer := alterCheckConnection(t, ctx, writerCN)
		const db = "auto_increment_visibility"
		alterCheckExec(t, ctx, ddl, "DROP DATABASE IF EXISTS "+db)
		alterCheckExec(t, ctx, ddl, "CREATE DATABASE "+db)
		defer func() { _, _ = ddl.ExecContext(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+db) }()

		for _, tc := range []struct {
			name, clauses, insert string
		}{
			{"explicit", "AUTO_INCREMENT=1000", "1000"},
			{"implicit", "AUTO_INCREMENT=1000, ALGORITHM=INPLACE", "NULL"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := db + "." + tc.name
				waitAlterCheckCommit(t, ctx, ddlCN, writerCN)
				// CREATE on the writer gives it a pre-reserved range beginning
				// at 1000. Neither writer may update the allocator row, since
				// a write conflict during reset would refresh the stale snapshot.
				alterCheckExec(t, ctx, writer, "CREATE TABLE "+table+" (id INT AUTO_INCREMENT PRIMARY KEY) AUTO_INCREMENT=1000")
				waitAlterCheckCommit(t, ctx, writerCN, ddlCN)
				var tableID, writerOffset uint64
				require.NoError(t, ddl.QueryRowContext(ctx, "SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase=? AND relname=?", db, tc.name).Scan(&tableID))
				require.NoError(t, writer.QueryRowContext(ctx, "SELECT offset FROM mo_catalog.mo_increment_columns WHERE table_id=? AND col_index=0", tableID).Scan(&writerOffset))
				require.Greater(t, writerOffset, uint64(1000))
				hook := moruntime.MustGetTestingContext(ddlCN.ServiceID())
				paused, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
				workCtx, stop := context.WithCancel(ctx)
				var first atomic.Bool
				var tookNoWait atomic.Bool
				var resumed sync.Once
				resume := func() { resumed.Do(func() { close(release) }) }
				before, adjust := hook.GetBeforeLockFunc(), hook.GetAdjustLockResultFunc()
				var alterErr error
				go func() {
					defer close(done)
					svc := ddlCN.RawService().(cnservice.Service)
					alterErr = svc.GetSQLExecutor().ExecTxn(workCtx, func(tx executor.TxnExecutor) error {
						txnID := bytes.Clone(tx.Txn().Txn().ID)
						defer hook.SetBeforeLockFunc(before)
						defer hook.SetAdjustLockResultFunc(adjust)
						hook.SetBeforeLockFunc(func(idTxn []byte, id uint64) {
							// DML also takes a shared catalog row lock. Pause before
							// ALTER acquires its exclusive metadata lock so the writer
							// can commit before either exclusive lock is requested.
							if bytes.Equal(idTxn, txnID) && id == catalog.MO_TABLES_ID && first.CompareAndSwap(false, true) {
								close(paused)
								select {
								case <-release:
								case <-workCtx.Done():
								}
							}
						})
						hook.SetAdjustLockResultFunc(func(idTxn []byte, id uint64, result *lock.Result) {
							if bytes.Equal(idTxn, txnID) && id == tableID {
								tookNoWait.Store(!result.HasConflict)
							}
						})

						res, err := tx.Exec("ALTER TABLE "+table+" "+tc.clauses, executor.StatementOption{})
						if err == nil {
							res.Close()
						}
						return err
					}, executor.Options{}.WithAccountID(catalog.System_Account).WithMinCommittedTS(svc.GetTxnClient().GetLatestCommitTS()))
				}()
				defer func() {
					stop()
					resume()
					<-done
				}()
				select {
				case <-paused:
				case <-done:
					t.Fatalf("ALTER exited before catalog lock: %v", alterErr)
				case <-workCtx.Done():
					t.Fatal(workCtx.Err())
				}
				writerCtx, cancelWriter := context.WithTimeout(ctx, 30*time.Second)
				defer cancelWriter()
				alterCheckExec(t, writerCtx, writer, "INSERT INTO "+table+" VALUES ("+tc.insert+")")
				var writerMax uint64
				require.NoError(t, writer.QueryRowContext(writerCtx, "SELECT MAX(id) FROM "+table).Scan(&writerMax))
				require.Equal(t, uint64(1000), writerMax)
				var afterWriter uint64
				require.NoError(t, writer.QueryRowContext(writerCtx, "SELECT offset FROM mo_catalog.mo_increment_columns WHERE table_id=? AND col_index=0", tableID).Scan(&afterWriter))
				require.Equal(t, writerOffset, afterWriter, "writer must consume its reserved range without modifying the allocator row")
				resume()
				<-done
				require.True(t, tookNoWait.Load(), "source table lock must take the no-wait path")
				require.NoError(t, alterErr)
				var offset uint64
				require.NoError(t, ddl.QueryRowContext(ctx, "SELECT offset FROM mo_catalog.mo_increment_columns WHERE table_id=? AND col_index=0", tableID).Scan(&offset))
				require.Equal(t, uint64(1000), offset)
				alterCheckExec(t, ctx, ddl, "INSERT INTO "+table+" VALUES (NULL)")
				var maxID uint64
				require.NoError(t, ddl.QueryRowContext(ctx, "SELECT MAX(id) FROM "+table).Scan(&maxID))
				require.Equal(t, uint64(1001), maxID)
			})
		}
	})
}
