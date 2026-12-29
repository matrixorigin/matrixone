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

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyWidensLegacyPeriodCheckAndGeneratedColumn(t *testing.T) {
	defer func() { require.NoError(t, CloseBaseClusterTests()) }()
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
			cleanupCtx, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			_, err := db.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS "+database)
			if err != nil {
				t.Errorf("cleanup %s: %v", database, err)
			}
		}()
		exec("USE " + database)

		// Exercise fresh SQL independently from the fixture that preserves the historical IDs.
		for _, tc := range []struct {
			query string
			want  sql.NullInt64
		}{
			{"SELECT PERIOD_DIFF(9912,0001)", sql.NullInt64{Int64: -1, Valid: true}},
			{"SELECT PERIOD_DIFF(0001,9912)", sql.NullInt64{Int64: 1, Valid: true}},
			{"SELECT PERIOD_ADD(0001,-1)", sql.NullInt64{Int64: 199912, Valid: true}},
			{"SELECT PERIOD_ADD(6912,1)", sql.NullInt64{Int64: 207001, Valid: true}},
			{"SELECT PERIOD_ADD(7001,-1)", sql.NullInt64{Int64: 196912, Valid: true}},
			{"SELECT PERIOD_ADD(999912,1)", sql.NullInt64{Int64: 1000001, Valid: true}},
			{"SELECT PERIOD_ADD(NULL,1)", sql.NullInt64{}},
			{"SELECT PERIOD_ADD(202413,1)", sql.NullInt64{}},
			{"SELECT PERIOD_DIFF(9912,NULL)", sql.NullInt64{}},
			{"SELECT PERIOD_DIFF(202400,200001)", sql.NullInt64{}},
		} {
			t.Run(tc.query, func(t *testing.T) {
				var got sql.NullInt64
				require.NoError(t, conn.QueryRowContext(ctx, tc.query).Scan(&got))
				require.Equal(t, tc.want, got)
			})
		}

		t.Run("invalid non-null column", func(t *testing.T) {
			exec("CREATE TABLE period_nn(p BIGINT NOT NULL)")
			exec("INSERT INTO period_nn VALUES (202400), (9912)")
			var count int64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM period_nn WHERE PERIOD_DIFF(p,1) IS NULL").Scan(&count))
			require.Equal(t, int64(1), count)
		})

		const ddlFmt = "CREATE TABLE %s (id INT PRIMARY KEY, p INT, g BIGINT GENERATED ALWAYS AS (PERIOD_DIFF(p, 200001)) STORED, CONSTRAINT %s CHECK (PERIOD_DIFF(p, 200001) IS NOT NULL))"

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
			Name: "legacy_t",
			Cols: []*plan.ColDef{
				{ColId: 1, Name: "id", Typ: int32Typ},
				{ColId: 2, Name: "p", Typ: int32Typ},
				{ColId: 3, Name: "g", Typ: int64Typ, GeneratedCol: &plan.GeneratedCol{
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
			plan2.WithPersistedDDLReplay(defines.AttachAccountId(ctx, 0), legacySource, legacySource),
			fmt.Sprintf(ddlFmt, "legacy_t", "chk_period"),
			executor.Options{}.
				WithDatabase(database).
				WithWaitCommittedLogApplied(),
		)
		require.NoError(t, err)
		res.Close()

		queryG := func(table string, id int) int64 {
			t.Helper()
			var got int64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT g FROM "+table+" WHERE id = ?", id).Scan(&got))
			return got
		}

		expectCheckRejection := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			var sqlErr *mysql.MySQLError
			if assert.ErrorAs(t, err, &sqlErr, query) {
				assert.EqualValues(t, 3819, sqlErr.Number, query)
			}
		}

		// Before widening: legacy PERIOD_DIFF(1, 200001) returns NULL, so CHECK rejects p=1.
		exec("INSERT INTO legacy_t (id, p) VALUES (1, 200002)")
		require.Equal(t, int64(1), queryG("legacy_t", 1))
		expectCheckRejection("INSERT INTO legacy_t (id, p) VALUES (2, 1)")

		// Same-name COPY widening INT -> BIGINT must keep legacy PERIOD_DIFF semantics.
		exec("ALTER TABLE legacy_t CHANGE COLUMN p p BIGINT, ALGORITHM=COPY")
		expectCheckRejection("INSERT INTO legacy_t (id, p) VALUES (2, 1)")
		exec("INSERT INTO legacy_t (id, p) VALUES (3, 200003)")
		require.Equal(t, int64(2), queryG("legacy_t", 3))

		// Signed-to-unsigned COPY change INT/BIGINT -> BIGINT UNSIGNED (legacy family)
		// must also preserve legacy PERIOD_DIFF semantics.
		exec("ALTER TABLE legacy_t CHANGE COLUMN p p BIGINT UNSIGNED, ALGORITHM=COPY")
		expectCheckRejection("INSERT INTO legacy_t (id, p) VALUES (4, 1)")
		exec("INSERT INTO legacy_t (id, p) VALUES (5, 200004)")
		require.Equal(t, int64(3), queryG("legacy_t", 5))

		// Fresh definition control: PERIOD_DIFF(1, 200001) = 0 (non-NULL) before and after widening.
		exec(fmt.Sprintf(ddlFmt, "fresh_t", "chk_period_fresh"))
		exec("INSERT INTO fresh_t (id, p) VALUES (1, 1)")
		require.Equal(t, int64(0), queryG("fresh_t", 1))
		exec("ALTER TABLE fresh_t CHANGE COLUMN p p BIGINT, ALGORITHM=COPY")
		exec("INSERT INTO fresh_t (id, p) VALUES (2, 1)")
		require.Equal(t, int64(0), queryG("fresh_t", 2))
	})
}
