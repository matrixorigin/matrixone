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
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyWidensLegacyStrToDateGeneratedColumn(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const database = "str_to_date_widen_legacy"
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec("DROP DATABASE IF EXISTS " + database)
		exec("CREATE DATABASE " + database)
		defer func() {
			_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+database)
		}()
		exec("USE " + database)

		const ddlFmt = "CREATE TABLE %s (id INT PRIMARY KEY, raw VARCHAR(32), g DATE GENERATED ALWAYS AS (STR_TO_DATE(raw, '%%Y-%%m-%%d %%j')) STORED)"
		// Seed a table with a persisted v4.2.9 STR_TO_DATE(raw, '%Y-%m-%d %j') binding
		// (typed NULL third argument -> February 20 instead of February 29 for '2024-02-20 060').
		varchar32 := plan.Type{Id: int32(types.T_varchar), Width: 32}
		dateTyp := plan.Type{Id: int32(types.T_date)}
		strToDateLegacy := &plan.Expr{
			Typ: dateTyp,
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{
						ObjName: "str_to_date",
						Obj:     function.EncodeOverloadID(function.STR_TO_DATE, 1),
					},
					Args: []*plan.Expr{
						{Typ: varchar32, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1, Name: "raw"}}},
						{Typ: plan.Type{Id: int32(types.T_varchar), Width: 11}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "%Y-%m-%d %j"}}}},
						{Typ: dateTyp, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
					},
				},
			},
		}
		legacySource := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "raw", Typ: varchar32},
				{Name: "g", Typ: dateTyp, GeneratedCol: &plan.GeneratedCol{
					Expr:         strToDateLegacy,
					OriginString: "str_to_date(raw, '%Y-%m-%d %j')",
					IsStored:     true,
				}},
			},
		}

		internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
		res, err := internal.Exec(
			defines.AttachAccountId(ctx, 0),
			fmt.Sprintf(ddlFmt, "legacy_t"),
			executor.Options{}.
				WithDatabase(database).
				WithWaitCommittedLogApplied().
				WithStatementOption(executor.StatementOption{}.WithInheritedGenerated(tree.InheritedGenerated(legacySource))),
		)
		require.NoError(t, err)
		res.Close()

		queryDate := func(table string, id int) string {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST(g AS VARCHAR) FROM "+table+" WHERE id = ?", id).Scan(&got))
			return got
		}

		// Before widening: persisted legacy binding yields 2024-02-20.
		exec("INSERT INTO legacy_t (id, raw) VALUES (1, '2024-02-20 060')")
		require.Equal(t, "2024-02-20", queryDate("legacy_t", 1))

		// Same-name COPY CHANGE widens VARCHAR(32) -> VARCHAR(64) without redefining g:
		// existing row 1 and newly inserted row 2 must both preserve 2024-02-20.
		exec("ALTER TABLE legacy_t CHANGE COLUMN raw raw VARCHAR(64), ALGORITHM=COPY")
		require.Equal(t, "2024-02-20", queryDate("legacy_t", 1))
		exec("INSERT INTO legacy_t (id, raw) VALUES (2, '2024-02-20 060')")
		require.Equal(t, "2024-02-20", queryDate("legacy_t", 2))

		// Fresh-definition controls:
		// 1) Newly created table with the same DDL uses the fresh binding -> 2024-02-29.
		exec(fmt.Sprintf(ddlFmt, "fresh_t"))
		exec("INSERT INTO fresh_t (id, raw) VALUES (1, '2024-02-20 060')")
		require.Equal(t, "2024-02-29", queryDate("fresh_t", 1))

		// 2) Explicit redefinition of g switches to the fresh binding -> 2024-02-29.
		exec("ALTER TABLE legacy_t MODIFY COLUMN g DATE GENERATED ALWAYS AS (STR_TO_DATE(raw, '%Y-%m-%d %j')) STORED, ALGORITHM=COPY")
		require.Equal(t, "2024-02-29", queryDate("legacy_t", 1))
		require.Equal(t, "2024-02-29", queryDate("legacy_t", 2))
		exec("INSERT INTO legacy_t (id, raw) VALUES (3, '2024-02-20 060')")
		require.Equal(t, "2024-02-29", queryDate("legacy_t", 3))
	})
}
