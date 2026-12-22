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
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestRightJoinUsingLegacyViewUpgradeCompatibility(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const database = "issue_28258_view_upgrade"
		const cloneDatabase = "issue_28258_view_upgrade_clone"
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec("DROP DATABASE IF EXISTS " + cloneDatabase)
		exec("DROP DATABASE IF EXISTS " + database)
		exec("CREATE DATABASE " + database)
		defer func() {
			_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+cloneDatabase)
			_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+database)
		}()
		exec("USE " + database)

		exec("CREATE TABLE l (id INT PRIMARY KEY, left_value INT)")
		exec("CREATE TABLE r (id INT PRIMARY KEY, right_value INT)")
		exec("INSERT INTO l VALUES (1, 10)")
		exec("INSERT INTO r VALUES (1, 20), (2, 200)")

		// Persist v4.2.9 views whose ViewData JSON omits right_join_using_star_order
		// and whose catalog columns follow the released left-then-right expansion.
		seedLegacyView := func(viewName, createSQL string, colNames []string) {
			t.Helper()
			sqlMode := ""
			rawViewData, err := json.Marshal(sqlplan.ViewData{
				Stmt:            createSQL,
				DefaultDatabase: database,
				SQLMode:         &sqlMode,
				SecurityType:    "DEFINER",
			})
			require.NoError(t, err)
			require.NotContains(t, string(rawViewData), "right_join_using_star_order")

			intType := plan.Type{Id: int32(types.T_int32), Width: 32}
			cols := make([]*plan.ColDef, len(colNames))
			for i, name := range colNames {
				cols[i] = &plan.ColDef{
					Name: name,
					Alg:  plan.CompressType_Lz4,
					Typ:  intType,
					Default: &plan.Default{
						NullAbility: true,
					},
				}
			}
			createStoredTestView(t, ctx, cn, database, viewName, createSQL, rawViewData, cols)
		}

		seedLegacyView(
			"v_legacy",
			"CREATE VIEW v_legacy (id, left_value, right_value) AS SELECT * FROM l RIGHT JOIN r USING (id)",
			[]string{"id", "left_value", "right_value"},
		)
		seedLegacyView(
			"v_legacy_star",
			"CREATE VIEW v_legacy_star AS SELECT * FROM l RIGHT JOIN r USING (id)",
			[]string{"id", "left_value", "right_value"},
		)

		type threeIntRow struct {
			c1 int
			c2 sql.NullInt64
			c3 sql.NullInt64
		}
		queryThreeCols := func(query string) ([]string, []threeIntRow) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			colNames, err := rows.Columns()
			require.NoError(t, err)
			var out []threeIntRow
			for rows.Next() {
				var r threeIntRow
				require.NoError(t, rows.Scan(&r.c1, &r.c2, &r.c3))
				out = append(out, r)
			}
			require.NoError(t, rows.Err())
			return colNames, out
		}
		ni := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
		nullInt := sql.NullInt64{}

		// 1. Existing v4.2.9 aliased view keeps left_value mapped to l (10, NULL)
		// and right_value mapped to r (20, 200).
		wantLegacyRows := []threeIntRow{
			{c1: 1, c2: ni(10), c3: ni(20)},
			{c1: 2, c2: nullInt, c3: ni(200)},
		}
		cols, got := queryThreeCols("SELECT id, left_value, right_value FROM v_legacy ORDER BY id")
		require.Equal(t, []string{"id", "left_value", "right_value"}, cols)
		require.Equal(t, wantLegacyRows, got)

		cols, got = queryThreeCols("SELECT * FROM v_legacy ORDER BY id")
		require.Equal(t, []string{"id", "left_value", "right_value"}, cols)
		require.Equal(t, wantLegacyRows, got)

		// 2. Existing v4.2.9 unaliased view keeps its stored column order.
		cols, got = queryThreeCols("SELECT * FROM v_legacy_star ORDER BY id")
		require.Equal(t, []string{"id", "left_value", "right_value"}, cols)
		require.Equal(t, wantLegacyRows, got)

		// 3. Fresh query uses MySQL 8.0 RIGHT JOIN USING order (id, right_value, left_value).
		wantFreshRows := []threeIntRow{
			{c1: 1, c2: ni(20), c3: ni(10)},
			{c1: 2, c2: ni(200), c3: nullInt},
		}
		cols, got = queryThreeCols("SELECT * FROM l RIGHT JOIN r USING (id) ORDER BY id")
		require.Equal(t, []string{"id", "right_value", "left_value"}, cols)
		require.Equal(t, wantFreshRows, got)

		// 4. Fresh view created after upgrade records RightJoinUsingStarOrder and uses MySQL 8.0 order.
		exec("CREATE VIEW v_fresh (id, right_value, left_value) AS SELECT * FROM l RIGHT JOIN r USING (id)")
		cols, got = queryThreeCols("SELECT id, right_value, left_value FROM v_fresh ORDER BY id")
		require.Equal(t, []string{"id", "right_value", "left_value"}, cols)
		require.Equal(t, wantFreshRows, got)

		// 5. Outer fresh RIGHT JOIN USING over a legacy view does not leak legacy ordering outward.
		func() {
			rows, err := conn.QueryContext(ctx,
				"SELECT * FROM v_legacy RIGHT JOIN (SELECT 1 AS id, 30 AS extra_value UNION ALL SELECT 3 AS id, 300 AS extra_value) x USING (id) ORDER BY id")
			require.NoError(t, err)
			defer rows.Close()
			outerCols, err := rows.Columns()
			require.NoError(t, err)
			require.Equal(t, []string{"id", "extra_value", "left_value", "right_value"}, outerCols)
			type fourIntRow struct {
				c1 int
				c2 sql.NullInt64
				c3 sql.NullInt64
				c4 sql.NullInt64
			}
			var outerGot []fourIntRow
			for rows.Next() {
				var r fourIntRow
				require.NoError(t, rows.Scan(&r.c1, &r.c2, &r.c3, &r.c4))
				outerGot = append(outerGot, r)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []fourIntRow{
				{c1: 1, c2: ni(30), c3: ni(10), c4: ni(20)},
				{c1: 3, c2: ni(300), c3: nullInt, c4: nullInt},
			}, outerGot)
		}()

		// 6. Database clone preserves legacy semantics for v_legacy and fresh semantics for v_fresh.
		exec(fmt.Sprintf("DATA BRANCH CREATE DATABASE %s FROM %s", cloneDatabase, database))
		cols, got = queryThreeCols(fmt.Sprintf("SELECT id, left_value, right_value FROM %s.v_legacy ORDER BY id", cloneDatabase))
		require.Equal(t, []string{"id", "left_value", "right_value"}, cols)
		require.Equal(t, wantLegacyRows, got)
		cols, got = queryThreeCols(fmt.Sprintf("SELECT id, right_value, left_value FROM %s.v_fresh ORDER BY id", cloneDatabase))
		require.Equal(t, []string{"id", "right_value", "left_value"}, cols)
		require.Equal(t, wantFreshRows, got)

		// 7. Explicit ALTER VIEW migrates the definition to MySQL 8.0 order.
		exec("ALTER VIEW v_legacy (id, right_value, left_value) AS SELECT * FROM l RIGHT JOIN r USING (id)")
		cols, got = queryThreeCols("SELECT id, right_value, left_value FROM v_legacy ORDER BY id")
		require.Equal(t, []string{"id", "right_value", "left_value"}, cols)
		require.Equal(t, wantFreshRows, got)
	})
}

func createStoredTestView(t *testing.T, ctx context.Context, cn ServiceOperator, database, viewName, createSQL string, rawViewData []byte, cols []*plan.ColDef) {
	t.Helper()
	tableDef := &plan.TableDef{
		Name:    viewName,
		Cols:    cols,
		ViewSql: &plan.ViewDef{View: string(rawViewData)},
		Defs: []*plan.TableDef_DefType{
			{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemViewRel},
							{Key: catalog.SystemRelAttr_CreateSQL, Value: createSQL},
						},
					},
				},
			},
		},
	}
	exeCols := engine.PlanColsToExeCols(tableDef.Cols)
	exeDefs, _, err := engine.PlanDefsToExeDefs(tableDef)
	require.NoError(t, err)

	svc := cn.RawService().(cnservice.Service)
	txnCtx := defines.AttachAccountId(ctx, 0)
	txnOp, err := svc.GetTxnClient().New(txnCtx, svc.GetTxnClient().GetLatestCommitTS())
	require.NoError(t, err)
	committed := false
	defer func() {
		if !committed {
			_ = txnOp.Rollback(txnCtx)
		}
	}()
	require.NoError(t, svc.GetEngine().New(txnCtx, txnOp))
	dbHandle, err := svc.GetEngine().Database(txnCtx, database, txnOp)
	require.NoError(t, err)
	createCtx := context.WithValue(txnCtx, defines.SqlKey{}, createSQL)
	require.NoError(t, dbHandle.Create(createCtx, viewName, append(exeCols, exeDefs...)))
	require.NoError(t, txnOp.Commit(txnCtx))
	committed = true
	_, err = svc.GetTxnClient().WaitLogTailAppliedAt(txnCtx, txnOp.Txn().CommitTS)
	require.NoError(t, err)
}
