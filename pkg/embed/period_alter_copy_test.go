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

func TestAlterCopyWidensLegacyPeriodCheckAndGeneratedColumn(t *testing.T) {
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

		const database = "issue_34586_period_alter_copy"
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

		const ddlFmt = "CREATE TABLE %s (id INT PRIMARY KEY, p INT, g BIGINT GENERATED ALWAYS AS (PERIOD_DIFF(p, 200001)) STORED, CONSTRAINT chk_period CHECK (PERIOD_DIFF(p, 200001) IS NOT NULL))"

		// Seed a table with persisted v4.2.9 PERIOD_DIFF legacy overload slot 0.
		int32Typ := plan.Type{Id: int32(types.T_int32), Width: 32}
		int64Typ := plan.Type{Id: int32(types.T_int64), Width: 64}
		boolTyp := plan.Type{Id: int32(types.T_bool)}
		castP := &plan.Expr{
			Typ: int64Typ,
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{
						ObjName: "cast",
						Obj:     function.EncodeOverloadID(function.CAST, 0),
					},
					Args: []*plan.Expr{
						{Typ: int32Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1, Name: "p"}}},
						{Typ: int64Typ, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
					},
				},
			},
		}
		periodDiffLegacy := &plan.Expr{
			Typ: int64Typ,
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{
						ObjName: "period_diff",
						Obj:     function.EncodeOverloadID(function.PERIOD_DIFF, 0),
					},
					Args: []*plan.Expr{
						castP,
						{Typ: int64Typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 200001}}}},
					},
				},
			},
		}
		checkLegacy := &plan.Expr{
			Typ: boolTyp,
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{
						ObjName: "isnotnull",
						Obj:     function.EncodeOverloadID(function.ISNOTNULL, 0),
					},
					Args: []*plan.Expr{periodDiffLegacy},
				},
			},
		}
		legacySource := &plan.TableDef{
			Cols: []*plan.ColDef{
				{Name: "id", Typ: int32Typ},
				{Name: "p", Typ: int32Typ},
				{Name: "g", Typ: int64Typ, GeneratedCol: &plan.GeneratedCol{
					Expr:         periodDiffLegacy,
					OriginString: "period_diff(p, 200001)",
					IsStored:     true,
				}},
			},
			Checks: []*plan.CheckDef{
				{
					Name:      "chk_period",
					OriginSql: "period_diff(p, 200001) is not null",
					Check:     checkLegacy,
				},
			},
		}

		internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
		res, err := internal.Exec(
			defines.AttachAccountId(ctx, 0),
			fmt.Sprintf(ddlFmt, "legacy_t"),
			executor.Options{}.
				WithDatabase(database).
				WithWaitCommittedLogApplied().
				WithStatementOption(executor.StatementOption{}.
					WithInheritedChecks(tree.InheritedChecks(legacySource)).
					WithInheritedGenerated(tree.InheritedGenerated(legacySource))),
		)
		require.NoError(t, err)
		res.Close()

		queryG := func(table string, id int) int64 {
			t.Helper()
			var got int64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT g FROM "+table+" WHERE id = ?", id).Scan(&got))
			return got
		}

		// Before widening: legacy PERIOD_DIFF(1, 200001) returns NULL, so CHECK rejects p=1.
		exec("INSERT INTO legacy_t (id, p) VALUES (1, 200002)")
		require.Equal(t, int64(1), queryG("legacy_t", 1))
		_, err = conn.ExecContext(ctx, "INSERT INTO legacy_t (id, p) VALUES (2, 1)")
		require.Error(t, err)

		// Same-name COPY widening INT -> BIGINT must keep legacy PERIOD_DIFF semantics.
		exec("ALTER TABLE legacy_t CHANGE COLUMN p p BIGINT, ALGORITHM=COPY")
		_, err = conn.ExecContext(ctx, "INSERT INTO legacy_t (id, p) VALUES (2, 1)")
		require.Error(t, err)
		exec("INSERT INTO legacy_t (id, p) VALUES (3, 200003)")
		require.Equal(t, int64(2), queryG("legacy_t", 3))

		// Signed-to-unsigned COPY change INT/BIGINT -> BIGINT UNSIGNED (legacy slot 0 -> 1)
		// must also preserve legacy PERIOD_DIFF semantics.
		exec("ALTER TABLE legacy_t CHANGE COLUMN p p BIGINT UNSIGNED, ALGORITHM=COPY")
		_, err = conn.ExecContext(ctx, "INSERT INTO legacy_t (id, p) VALUES (4, 1)")
		require.Error(t, err)
		exec("INSERT INTO legacy_t (id, p) VALUES (5, 200004)")
		require.Equal(t, int64(3), queryG("legacy_t", 5))

		// Fresh definition control: PERIOD_DIFF(1, 200001) = 0 (non-NULL) before and after widening.
		exec(fmt.Sprintf(ddlFmt, "fresh_t"))
		exec("INSERT INTO fresh_t (id, p) VALUES (1, 1)")
		require.Equal(t, int64(0), queryG("fresh_t", 1))
		exec("ALTER TABLE fresh_t CHANGE COLUMN p p BIGINT, ALGORITHM=COPY")
		exec("INSERT INTO fresh_t (id, p) VALUES (2, 1)")
		require.Equal(t, int64(0), queryG("fresh_t", 2))
	})
}
