// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embed

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

type traditionalWireRow struct {
	id           sql.NullInt64
	selectType   string
	table        sql.NullString
	partitions   sql.NullString
	accessType   sql.NullString
	possibleKeys sql.NullString
	key          sql.NullString
	keyLen       sql.NullString
	ref          sql.NullString
	rows         sql.NullInt64
	filtered     sql.NullFloat64
	extra        sql.NullString
}

func TestExplainFormatTreeAndTraditional(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}

		querySingleExplain := func(t *testing.T, query string) (string, []string) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err, query)
			require.Len(t, cols, 1, query)
			var values []string
			for rows.Next() {
				var cell string
				require.NoError(t, rows.Scan(&cell))
				values = append(values, cell)
			}
			require.NoError(t, rows.Err())
			return cols[0], values
		}

		scanTraditionalRows := func(t *testing.T, rows *sql.Rows) ([]string, []traditionalWireRow) {
			t.Helper()
			cols, err := rows.Columns()
			require.NoError(t, err)
			wantCols := []string{
				"id", "select_type", "table", "partitions", "type",
				"possible_keys", "key", "key_len", "ref", "rows", "filtered", "Extra",
			}
			require.Equal(t, wantCols, cols)

			var out []traditionalWireRow
			for rows.Next() {
				var r traditionalWireRow
				require.NoError(t, rows.Scan(
					&r.id, &r.selectType, &r.table, &r.partitions, &r.accessType,
					&r.possibleKeys, &r.key, &r.keyLen, &r.ref, &r.rows, &r.filtered, &r.extra,
				))
				out = append(out, r)
			}
			require.NoError(t, rows.Err())
			return cols, out
		}

		queryTraditional := func(t *testing.T, query string) []traditionalWireRow {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			_, out := scanTraditionalRows(t, rows)
			require.NoError(t, rows.Err())
			return out
		}

		exec(t, "create database explain_fmt_31359")
		defer exec(t, "drop database if exists explain_fmt_31359")
		exec(t, "use explain_fmt_31359")

		exec(t, "create table t_users (id int primary key, email varchar(64), grp int, name varchar(64), unique key uk_email(email), key idx_grp(grp))")
		exec(t, "create table t_orders (oid int primary key, uid int, amount int, key idx_uid(uid))")
		exec(t, "insert into t_users values (1, 'a@ex.com', 10, 'alice'), (2, 'b@ex.com', 10, 'bob'), (3, 'c@ex.com', 20, 'carol')")
		exec(t, "insert into t_orders values (100, 1, 50), (101, 2, 75)")

		t.Run("default_explain_unchanged", func(t *testing.T) {
			col, rows := querySingleExplain(t, "EXPLAIN SELECT id FROM t_users WHERE id = 1")
			require.Equal(t, "TP QUERY PLAN", col)
			require.GreaterOrEqual(t, len(rows), 2)
		})

		t.Run("explain_format_json_control", func(t *testing.T) {
			col, rows := querySingleExplain(t, "EXPLAIN FORMAT=JSON SELECT id FROM t_users WHERE id = 1")
			require.Equal(t, "EXPLAIN", col)
			require.Len(t, rows, 1)
			var decoded map[string]any
			require.NoError(t, json.Unmarshal([]byte(rows[0]), &decoded))
			require.Contains(t, decoded, "query_block")
		})

		t.Run("explain_format_tree_and_analyze_tree", func(t *testing.T) {
			for _, q := range []string{
				"EXPLAIN FORMAT=TREE SELECT 1",
				"EXPLAIN (FORMAT TREE) SELECT id, name FROM t_users WHERE id = 1",
				"EXPLAIN FORMAT='tree' SELECT u.name, o.amount FROM t_users u JOIN t_orders o ON u.id = o.uid ORDER BY o.amount",
				"EXPLAIN FORMAT=TREE SELECT id FROM t_users UNION SELECT uid FROM t_orders",
				"EXPLAIN FORMAT=TREE INSERT INTO t_orders VALUES (102, 3, 10)",
				"EXPLAIN FORMAT=TREE UPDATE t_users SET name = 'z' WHERE id = 1",
				"EXPLAIN FORMAT=TREE DELETE FROM t_users WHERE id = 1",
			} {
				col, rows := querySingleExplain(t, q)
				require.Equal(t, "EXPLAIN", col, q)
				require.Len(t, rows, 1, q)
				require.Contains(t, rows[0], "->", q)
			}

			for _, q := range []string{
				"EXPLAIN ANALYZE FORMAT=TREE SELECT id, name FROM t_users WHERE id = 1",
				"EXPLAIN (ANALYZE, FORMAT TREE) SELECT COUNT(*) FROM t_users",
			} {
				col, rows := querySingleExplain(t, q)
				require.Equal(t, "EXPLAIN", col, q)
				require.Len(t, rows, 1, q)
				require.Contains(t, rows[0], "->", q)
				require.Contains(t, rows[0], "Analyze:", q)
			}
		})

		t.Run("explain_format_traditional_queries", func(t *testing.T) {
			// Tableless SELECT 1.
			res := queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT 1")
			require.Len(t, res, 1)
			require.True(t, res[0].id.Valid)
			require.Equal(t, int64(1), res[0].id.Int64)
			require.Equal(t, "SIMPLE", res[0].selectType)
			require.False(t, res[0].table.Valid)
			require.False(t, res[0].accessType.Valid)
			require.False(t, res[0].key.Valid)
			require.False(t, res[0].rows.Valid)
			require.False(t, res[0].filtered.Valid)
			require.True(t, res[0].extra.Valid)
			require.Equal(t, "No tables used", res[0].extra.String)

			// Parenthesized form + PK lookup.
			res = queryTraditional(t, "EXPLAIN (FORMAT TRADITIONAL) SELECT name FROM t_users WHERE id = 1")
			require.Len(t, res, 1)
			require.Equal(t, "SIMPLE", res[0].selectType)
			require.Equal(t, "t_users", res[0].table.String)
			require.Equal(t, "const", res[0].accessType.String)
			require.Equal(t, "PRIMARY", res[0].key.String)
			require.Equal(t, "const", res[0].ref.String)
			require.True(t, res[0].keyLen.Valid)
			require.Equal(t, int64(1), res[0].rows.Int64)

			// Secondary index lookup + ORDER BY.
			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT name FROM t_users WHERE grp = 10 ORDER BY name")
			require.Len(t, res, 1)
			require.Equal(t, "t_users", res[0].table.String)
			require.Contains(t, res[0].extra.String, "Using filesort")

			// Join.
			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT u.name, o.amount FROM t_users u JOIN t_orders o ON u.id = o.uid")
			require.Len(t, res, 2)
			require.Equal(t, "SIMPLE", res[0].selectType)
			require.Equal(t, "SIMPLE", res[1].selectType)

			// UNION distinct emits PRIMARY + UNION + UNION RESULT.
			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT id FROM t_users UNION SELECT uid FROM t_orders")
			require.Len(t, res, 3)
			require.Equal(t, "PRIMARY", res[0].selectType)
			require.Equal(t, "UNION", res[1].selectType)
			require.False(t, res[2].id.Valid)
			require.Equal(t, "UNION RESULT", res[2].selectType)
			require.Equal(t, "<union1,2>", res[2].table.String)

			// Subquery.
			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT name FROM t_users WHERE id = (SELECT MAX(uid) FROM t_orders)")
			require.GreaterOrEqual(t, len(res), 2)

			// Derived table / CTE.
			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL WITH c AS (SELECT grp, COUNT(*) AS cnt FROM t_users GROUP BY grp) SELECT c.grp, o.amount FROM c JOIN t_orders o ON c.grp = o.amount")
			require.GreaterOrEqual(t, len(res), 2)

			// DML INSERT / UPDATE / DELETE.
			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL INSERT INTO t_orders VALUES (200, 1, 99)")
			require.Len(t, res, 1)
			require.Equal(t, "INSERT", res[0].selectType)
			require.Equal(t, "t_orders", res[0].table.String)

			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL UPDATE t_users SET name = 'bob2' WHERE id = 2")
			require.GreaterOrEqual(t, len(res), 1)
			require.Equal(t, "UPDATE", res[0].selectType)

			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL DELETE FROM t_users WHERE id = 2")
			require.GreaterOrEqual(t, len(res), 1)
			require.Equal(t, "DELETE", res[0].selectType)

			// Aliased DML target identity (M2): UPDATE/DELETE join + self-join.
			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL UPDATE t_users u JOIN t_orders o ON u.id = o.uid SET u.name = 'upd'")
			require.Len(t, res, 2)
			byTbl := map[string]string{res[0].table.String: res[0].selectType, res[1].table.String: res[1].selectType}
			require.Equal(t, "UPDATE", byTbl["u"])
			require.Equal(t, "SIMPLE", byTbl["o"])

			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL DELETE u FROM t_users u JOIN t_orders o ON u.id = o.uid")
			require.Len(t, res, 2)
			byTbl = map[string]string{res[0].table.String: res[0].selectType, res[1].table.String: res[1].selectType}
			require.Equal(t, "DELETE", byTbl["u"])
			require.Equal(t, "SIMPLE", byTbl["o"])

			res = queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL UPDATE t_users u1 JOIN t_users u2 ON u1.grp = u2.id SET u1.name = 'self'")
			require.Len(t, res, 2)
			byTbl = map[string]string{res[0].table.String: res[0].selectType, res[1].table.String: res[1].selectType}
			require.Equal(t, "UPDATE", byTbl["u1"])
			require.Equal(t, "SIMPLE", byTbl["u2"])

			// Covering index-only vs forced back-lookup key_len/key/ref parity (M1).
			exec(t, "create table t_cov (id int primary key, email varchar(32) not null, a int not null, b varchar(32) not null, payload varchar(64), unique key uk_email(email), key idx_ab(a, b))")
			defer exec(t, "drop table if exists t_cov")
			exec(t, "insert into t_cov values (1, 'u1@ex.com', 1, 'b1', 'p1'), (2, 'u2@ex.com', 1, 'b2', 'p2'), (3, 'u3@ex.com', 2, 'b3', 'p3')")

			covRes := queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT email FROM t_cov FORCE INDEX(uk_email) WHERE email = 'u1@ex.com'")
			require.Len(t, covRes, 1)
			require.Equal(t, "uk_email", covRes[0].key.String)
			require.True(t, covRes[0].keyLen.Valid)
			require.Equal(t, "130", covRes[0].keyLen.String)
			require.Equal(t, "const", covRes[0].ref.String)

			backRes := queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT id, email, payload FROM t_cov FORCE INDEX(uk_email) WHERE email = 'u1@ex.com'")
			require.Len(t, backRes, 1)
			require.Equal(t, covRes[0].key.String, backRes[0].key.String)
			require.Equal(t, covRes[0].keyLen.String, backRes[0].keyLen.String)
			require.Equal(t, covRes[0].ref.String, backRes[0].ref.String)

			partialCov := queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT a, b FROM t_cov FORCE INDEX(idx_ab) WHERE a = 1")
			require.Len(t, partialCov, 1)
			require.Equal(t, "idx_ab", partialCov[0].key.String)
			require.True(t, partialCov[0].keyLen.Valid)
			require.Equal(t, "4", partialCov[0].keyLen.String)
			require.Equal(t, "const", partialCov[0].ref.String)

			fullCov := queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT a, b FROM t_cov FORCE INDEX(idx_ab) WHERE a = 1 AND b = 'b1'")
			require.Len(t, fullCov, 1)
			require.Equal(t, "idx_ab", fullCov[0].key.String)
			require.True(t, fullCov[0].keyLen.Valid)
			require.Equal(t, "134", fullCov[0].keyLen.String)
			require.Equal(t, "const,const", fullCov[0].ref.String)

			// Real WITH RECURSIVE CTE on both FORMAT=TRADITIONAL and FORMAT=TREE (M3 control).
			recTrad := queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 4) SELECT n FROM cte")
			require.GreaterOrEqual(t, len(recTrad), 2)
			require.Equal(t, "PRIMARY", recTrad[0].selectType)
			recCol, recTree := querySingleExplain(t, "EXPLAIN FORMAT=TREE WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 4) SELECT n FROM cte")
			require.Equal(t, "EXPLAIN", recCol)
			require.Len(t, recTree, 1)
			require.Contains(t, recTree[0], "->")
		})

		t.Run("native_prepared_statements_com_stmt_prepare_and_execute", func(t *testing.T) {
			runPreparedTree := func(t *testing.T, query string, args ...any) string {
				t.Helper()
				stmt, err := conn.PrepareContext(ctx, query)
				require.NoError(t, err, query)
				defer stmt.Close()

				rows, err := stmt.QueryContext(ctx, args...)
				require.NoError(t, err, query)
				defer rows.Close()

				cols, err := rows.Columns()
				require.NoError(t, err)
				require.Equal(t, []string{"EXPLAIN"}, cols)
				require.True(t, rows.Next())
				var planText string
				require.NoError(t, rows.Scan(&planText))
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
				return planText
			}

			treeText := runPreparedTree(t, "EXPLAIN FORMAT=TREE SELECT name FROM t_users WHERE id = ?", 1)
			require.Contains(t, treeText, "->")
			require.Contains(t, treeText, "t_users")

			analyzeTree := runPreparedTree(t, "EXPLAIN ANALYZE FORMAT=TREE SELECT name FROM t_users WHERE id = ?", 1)
			require.Contains(t, analyzeTree, "->")
			require.Contains(t, analyzeTree, "Analyze:")

			runPreparedTrad := func(t *testing.T, query string, args ...any) []traditionalWireRow {
				t.Helper()
				stmt, err := conn.PrepareContext(ctx, query)
				require.NoError(t, err, query)
				defer stmt.Close()

				rows, err := stmt.QueryContext(ctx, args...)
				require.NoError(t, err, query)
				defer rows.Close()

				_, out := scanTraditionalRows(t, rows)
				require.NoError(t, rows.Err())
				return out
			}

			tradRows := runPreparedTrad(t, "EXPLAIN FORMAT=TRADITIONAL SELECT name FROM t_users WHERE id = ?", 1)
			require.Len(t, tradRows, 1)
			require.Equal(t, int64(1), tradRows[0].id.Int64)
			require.Equal(t, "SIMPLE", tradRows[0].selectType)
			require.Equal(t, "t_users", tradRows[0].table.String)
			require.Equal(t, "const", tradRows[0].accessType.String)
			require.Equal(t, "PRIMARY", tradRows[0].key.String)

			tradTableless := runPreparedTrad(t, "EXPLAIN FORMAT=TRADITIONAL SELECT ?", 42)
			require.Len(t, tradTableless, 1)
			require.False(t, tradTableless[0].table.Valid)
			require.False(t, tradTableless[0].rows.Valid)
			require.False(t, tradTableless[0].filtered.Valid)
			require.Equal(t, "No tables used", tradTableless[0].extra.String)

			// Repeat EXECUTE on the same native prepared handle.
			reusedStmt, err := conn.PrepareContext(ctx, "EXPLAIN FORMAT=TRADITIONAL SELECT name FROM t_users WHERE id = ?")
			require.NoError(t, err)
			defer reusedStmt.Close()
			for _, arg := range []int{1, 2} {
				func(id int) {
					rows, err := reusedStmt.QueryContext(ctx, id)
					require.NoError(t, err)
					defer rows.Close()
					_, out := scanTraditionalRows(t, rows)
					require.NoError(t, rows.Err())
					require.Len(t, out, 1)
					require.Equal(t, "t_users", out[0].table.String)
					require.Equal(t, "PRIMARY", out[0].key.String)
				}(arg)
			}
		})

		t.Run("non_reserved_tree_and_traditional_identifiers", func(t *testing.T) {
			exec(t, "create table tree (traditional int primary key, tree varchar(20))")
			defer exec(t, "drop table if exists tree")
			exec(t, "insert into tree (traditional, tree) values (1, 'oak'), (2, 'pine')")

			var id int
			var val string
			err := conn.QueryRowContext(ctx,
				"with traditional as (select traditional, tree from tree where traditional = 1) select traditional, tree from traditional",
			).Scan(&id, &val)
			require.NoError(t, err)
			require.Equal(t, 1, id)
			require.Equal(t, "oak", val)

			// Direct ID-only role DDL contexts (H2): TREE/TRADITIONAL must not be global keywords.
			exec(t, "drop role if exists tree, traditional")
			exec(t, "create role tree")
			defer exec(t, "drop role if exists tree")
			exec(t, "create role traditional")
			defer exec(t, "drop role if exists traditional")
			exec(t, "drop role tree")
			exec(t, "drop role traditional")
		})

		t.Run("invalid_and_unsupported_combinations", func(t *testing.T) {
			checkErr := func(t *testing.T, query string, wantSubstr string) {
				t.Helper()
				rows, err := conn.QueryContext(ctx, query)
				if err == nil {
					defer rows.Close()
					require.NoError(t, rows.Err())
					t.Fatalf("expected error for %q, got nil", query)
				}
				require.Contains(t, strings.ToLower(err.Error()), strings.ToLower(wantSubstr), query)
			}

			checkErr(t, "EXPLAIN ANALYZE FORMAT=TRADITIONAL SELECT 1", "not supported")
			checkErr(t, "EXPLAIN (ANALYZE, FORMAT TRADITIONAL) SELECT 1", "not supported")
			checkErr(t, "EXPLAIN PHYPLAN FORMAT=TREE SELECT 1", "not supported")
			checkErr(t, "EXPLAIN PHYPLAN FORMAT=TRADITIONAL SELECT 1", "not supported")
			checkErr(t, "EXPLAIN FORMAT=XML SELECT 1", "sql syntax")
			checkErr(t, "EXPLAIN (FORMAT XML) SELECT 1", "sql syntax")
			checkErr(t, "EXPLAIN FORMAT='xml' SELECT 1", "invalid explain option")

			// Verify rejected EXPLAIN ANALYZE FORMAT=TRADITIONAL does not execute DML side effects.
			_, err := conn.ExecContext(ctx, "EXPLAIN ANALYZE FORMAT=TRADITIONAL INSERT INTO t_orders VALUES (999, 1, 999)")
			require.Error(t, err)
			var cnt int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t_orders WHERE oid = 999").Scan(&cnt))
			require.Zero(t, cnt)

			// H1 regression: malformed VERBOSE in EXPLAIN (ANALYZE, FORMAT TREE, VERBOSE 'invalid')
			// DELETE must be rejected before execution/commit (direct + native/SQL prepared),
			// while a valid EXPLAIN (ANALYZE, FORMAT TREE) DELETE executes as expected.
			exec(t, "create table explain_guard (id int primary key)")
			defer exec(t, "drop table if exists explain_guard")
			exec(t, "insert into explain_guard values (1)")

			checkErr(t, "EXPLAIN (ANALYZE, FORMAT TREE, VERBOSE 'invalid') DELETE FROM explain_guard WHERE id = 1", "invalid explain option")
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM explain_guard WHERE id = 1").Scan(&cnt))
			require.Equal(t, 1, cnt, "invalid EXPLAIN ANALYZE option must not delete row")

			badPrepStmt, err := conn.PrepareContext(ctx, "EXPLAIN (ANALYZE, FORMAT TREE, VERBOSE 'invalid') DELETE FROM explain_guard WHERE id = ?")
			if badPrepStmt != nil {
				defer badPrepStmt.Close()
			}
			require.Error(t, err)
			require.Contains(t, strings.ToLower(err.Error()), "invalid explain option")
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM explain_guard WHERE id = 1").Scan(&cnt))
			require.Equal(t, 1, cnt)

			_, err = conn.ExecContext(ctx, "PREPARE bad_explain_guard FROM 'EXPLAIN (ANALYZE, FORMAT TREE, VERBOSE ''invalid'') DELETE FROM explain_guard WHERE id = ?'")
			require.Error(t, err)
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM explain_guard WHERE id = 1").Scan(&cnt))
			require.Equal(t, 1, cnt)

			// CR 6508070769 regression: embedded/unbalanced quotes or whitespace inside SQL
			// string option values must never be stripped into valid FORMAT/boolean options,
			// and rejected statements must not execute or commit DML side effects.
			for _, badSQL := range []string{
				`EXPLAIN (ANALYZE, FORMAT 'TREE"') DELETE FROM explain_guard WHERE id = 1`,
				`EXPLAIN (ANALYZE, FORMAT '"TREE') DELETE FROM explain_guard WHERE id = 1`,
				`EXPLAIN (ANALYZE, FORMAT '"TREE"') DELETE FROM explain_guard WHERE id = 1`,
				`EXPLAIN (ANALYZE, FORMAT '''TREE''') DELETE FROM explain_guard WHERE id = 1`,
				`EXPLAIN (ANALYZE, FORMAT '""TREE""') DELETE FROM explain_guard WHERE id = 1`,
				`EXPLAIN (ANALYZE, FORMAT ' TREE ') DELETE FROM explain_guard WHERE id = 1`,
				`EXPLAIN (ANALYZE 'TRUE"', FORMAT TREE) DELETE FROM explain_guard WHERE id = 1`,
				`EXPLAIN (ANALYZE 'FALSE"', FORMAT TREE) DELETE FROM explain_guard WHERE id = 1`,
				`EXPLAIN (ANALYZE, FORMAT TREE, VERBOSE 'TRUE"') DELETE FROM explain_guard WHERE id = 1`,
			} {
				checkErr(t, badSQL, "invalid explain option")
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM explain_guard WHERE id = 1").Scan(&cnt))
				require.Equal(t, 1, cnt, "malformed quoted EXPLAIN option must not delete row: %s", badSQL)
			}
			checkErr(t, `EXPLAIN (VERBOSE 'TRUE"') SELECT 1`, "invalid explain option")

			badQuotePrep, err := conn.PrepareContext(ctx, `EXPLAIN (ANALYZE, FORMAT 'TREE"') DELETE FROM explain_guard WHERE id = ?`)
			if badQuotePrep != nil {
				defer badQuotePrep.Close()
			}
			require.Error(t, err)
			require.Contains(t, strings.ToLower(err.Error()), "invalid explain option")
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM explain_guard WHERE id = 1").Scan(&cnt))
			require.Equal(t, 1, cnt)

			// Positive controls: valid quoted SQL option literals continue to work cleanly.
			col, rows := querySingleExplain(t, "EXPLAIN (ANALYZE, FORMAT 'TREE') SELECT name FROM t_users WHERE id = 1")
			require.Equal(t, "EXPLAIN", col)
			require.Len(t, rows, 1)
			require.Contains(t, rows[0], "Analyze:")

			col, rows = querySingleExplain(t, `EXPLAIN (ANALYZE true, FORMAT "TREE") SELECT name FROM t_users WHERE id = 1`)
			require.Equal(t, "EXPLAIN", col)
			require.Len(t, rows, 1)
			require.Contains(t, rows[0], "Analyze:")

			tradCtrl := queryTraditional(t, "EXPLAIN FORMAT=TRADITIONAL SELECT name FROM t_users WHERE id = 1")
			require.Len(t, tradCtrl, 1)
			require.Equal(t, "t_users", tradCtrl[0].table.String)

			// R4-B1 regression: stored-procedure CALL formats parsed AST back to SQL before
			// re-parsing in the background runner. Malformed EXPLAIN options inside a procedure
			// body (direct or inline PREPARE) must survive formatting losslessly, fail with
			// invalid explain option BEFORE inner DML runs, and leave committed row id=1 intact
			// as observed from an independent connection.
			obsConn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer obsConn.Close()
			_, err = obsConn.ExecContext(ctx, "use explain_fmt_31359")
			require.NoError(t, err)

			assertGuardRowIntact := func(t *testing.T, label string) {
				t.Helper()
				var obsID int
				require.NoError(t, obsConn.QueryRowContext(ctx, "SELECT id FROM explain_guard WHERE id = 1").Scan(&obsID), label)
				require.Equal(t, 1, obsID, label)
			}

			for _, proc := range []struct {
				name    string
				ddl     string
				wantErr string
			}{
				{
					name:    "sp_bad_format_space",
					ddl:     "CREATE PROCEDURE sp_bad_format_space() 'BEGIN EXPLAIN (ANALYZE, FORMAT '' TREE '') DELETE FROM explain_guard WHERE id = 1; END'",
					wantErr: "invalid explain option",
				},
				{
					name:    "sp_bad_format_bal_dq",
					ddl:     `CREATE PROCEDURE sp_bad_format_bal_dq() 'BEGIN EXPLAIN (ANALYZE, FORMAT ''"TREE"'') DELETE FROM explain_guard WHERE id = 1; END'`,
					wantErr: "invalid explain option",
				},
				{
					name:    "sp_bad_format_bal_sq",
					ddl:     `CREATE PROCEDURE sp_bad_format_bal_sq() 'BEGIN EXPLAIN (ANALYZE, FORMAT ''''''TREE'''''') DELETE FROM explain_guard WHERE id = 1; END'`,
					wantErr: "invalid explain option",
				},
				{
					name:    "sp_bad_format_trail_dq",
					ddl:     `CREATE PROCEDURE sp_bad_format_trail_dq() 'BEGIN EXPLAIN (ANALYZE, FORMAT ''TREE"'') DELETE FROM explain_guard WHERE id = 1; END'`,
					wantErr: "invalid explain option",
				},
				{
					name:    "sp_bad_analyze_space",
					ddl:     "CREATE PROCEDURE sp_bad_analyze_space() 'BEGIN EXPLAIN (ANALYZE '' TRUE '', FORMAT TREE) DELETE FROM explain_guard WHERE id = 1; END'",
					wantErr: "backexec does not support",
				},
				{
					name:    "sp_bad_analyze_bal_dq",
					ddl:     `CREATE PROCEDURE sp_bad_analyze_bal_dq() 'BEGIN EXPLAIN (ANALYZE ''"TRUE"'', FORMAT TREE) DELETE FROM explain_guard WHERE id = 1; END'`,
					wantErr: "backexec does not support",
				},
				{
					name:    "sp_bad_verbose_space",
					ddl:     "CREATE PROCEDURE sp_bad_verbose_space() 'BEGIN EXPLAIN (ANALYZE, FORMAT TREE, VERBOSE '' TRUE '') DELETE FROM explain_guard WHERE id = 1; END'",
					wantErr: "invalid explain option",
				},
				{
					name:    "sp_bad_inline_prepare",
					ddl:     "CREATE PROCEDURE sp_bad_inline_prepare() 'BEGIN PREPARE sp_bad_exp FROM EXPLAIN (ANALYZE, FORMAT '' TREE '') DELETE FROM explain_guard WHERE id = 1; EXECUTE sp_bad_exp; DEALLOCATE PREPARE sp_bad_exp; END'",
					wantErr: "invalid explain option",
				},
			} {
				exec(t, "DROP PROCEDURE IF EXISTS "+proc.name)
				exec(t, proc.ddl)
				_, callErr := conn.ExecContext(ctx, "CALL "+proc.name+"()")
				require.Error(t, callErr, proc.name)
				require.Contains(t, strings.ToLower(callErr.Error()), proc.wantErr, proc.name)
				assertGuardRowIntact(t, proc.name)
				exec(t, "DROP PROCEDURE IF EXISTS "+proc.name)
			}

			// Positive stored-procedure CALL control: valid quoted FORMAT 'TREE' executes DML.
			exec(t, "INSERT INTO explain_guard VALUES (2)")
			exec(t, "DROP PROCEDURE IF EXISTS sp_good_explain_tree")
			exec(t, "CREATE PROCEDURE sp_good_explain_tree() 'BEGIN EXPLAIN (ANALYZE, FORMAT ''TREE'') DELETE FROM explain_guard WHERE id = 2; END'")
			exec(t, "CALL sp_good_explain_tree()")
			exec(t, "DROP PROCEDURE IF EXISTS sp_good_explain_tree")
			require.NoError(t, obsConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM explain_guard WHERE id = 2").Scan(&cnt))
			require.Zero(t, cnt, "valid CALL EXPLAIN (ANALYZE, FORMAT 'TREE') DELETE must delete id=2")
			assertGuardRowIntact(t, "after valid CALL control")

			// Valid ANALYZE FORMAT=TREE DELETE control.
			col, rows = querySingleExplain(t, "EXPLAIN (ANALYZE, FORMAT TREE) DELETE FROM explain_guard WHERE id = 1")
			require.Equal(t, "EXPLAIN", col)
			require.Len(t, rows, 1)
			require.Contains(t, rows[0], "Analyze:")
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM explain_guard WHERE id = 1").Scan(&cnt))
			require.Zero(t, cnt)
		})

		// Verify SQL PREPARE / EXECUTE works for both formats too.
		t.Run("sql_prepare_execute", func(t *testing.T) {
			exec(t, "PREPARE p_tree FROM 'EXPLAIN FORMAT=TREE SELECT name FROM t_users WHERE id = ?'")
			defer exec(t, "DEALLOCATE PREPARE p_tree")
			exec(t, "SET @uid = 1")
			col, rows := querySingleExplain(t, "EXECUTE p_tree USING @uid")
			require.Equal(t, "EXPLAIN", col)
			require.Len(t, rows, 1)
			require.Contains(t, rows[0], "->")

			exec(t, "PREPARE p_trad FROM 'EXPLAIN FORMAT=TRADITIONAL SELECT name FROM t_users WHERE id = ?'")
			defer exec(t, "DEALLOCATE PREPARE p_trad")
			tradRows := queryTraditional(t, "EXECUTE p_trad USING @uid")
			require.Len(t, tradRows, 1)
			require.Equal(t, "t_users", tradRows[0].table.String)
		})
	})
}
