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

package frontend

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func parseSingleSelectExpr(t *testing.T, sql string) tree.Expr {
	t.Helper()
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err, sql)
	t.Cleanup(func() { stmt.Free() })
	sel, ok := stmt.(*tree.Select)
	require.True(t, ok)
	clause, ok := sel.Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, clause.Exprs, 1)
	return clause.Exprs[0].Expr
}

func TestFrontendCollateExprTraversal(t *testing.T) {
	// Ensure parser preserved the CollateExpr (fails RED before fix, passes GREEN after).
	expr := parseSingleSelectExpr(t, "SELECT (SELECT a FROM old_db.t LIMIT 1) COLLATE utf8mb4_0900_ai_ci")
	require.Contains(t, strings.ToLower(tree.String(expr, dialect.MYSQL)), "collate utf8mb4_0900_ai_ci")

	// remapDbInExpr traverses CollateExpr into subqueries.
	remapDbInExpr(expr, map[string]string{"old_db": "new_db"})
	require.Contains(t, tree.String(expr, dialect.MYSQL), "new_db")

	// rewriteExprIsMergeSafe traverses CollateExpr.
	colExpr := parseSingleSelectExpr(t, "SELECT c COLLATE utf8mb4_0900_ai_ci FROM t")
	require.True(t, rewriteExprIsMergeSafe(colExpr))

	// walkExprForSubqueries traverses CollateExpr and rewrites inner TableName to tae_scan.
	sidecarExpr := parseSingleSelectExpr(t, "SELECT (SELECT a FROM old_db.t LIMIT 1) COLLATE utf8mb4_0900_ai_ci")
	walkExprForSubqueries(sidecarExpr, "default_db", "s3://manifest", map[string]bool{})
	require.Contains(t, tree.String(sidecarExpr, dialect.MYSQL), "tae_scan")

	// migrationReplayableSetValue traverses CollateExpr.
	varExpr := parseSingleSelectExpr(t, "SELECT @@session.sql_mode COLLATE utf8mb4_0900_ai_ci")
	require.True(t, migrationReplayableSetValue(varExpr))

	// rowLocalExpr traverses CollateExpr.
	require.True(t, rowLocalExpr(colExpr, false))
	require.False(t, rowLocalExpr(expr, false))

	// isStandaloneSleepDuration intentionally rejects CollateExpr because COLLATE coerces to text.
	sleepDur := parseSingleSelectExpr(t, "SELECT (1 COLLATE utf8mb4_0900_ai_ci)")
	require.False(t, isStandaloneSleepDuration(sleepDur))

	// R2-H1a: Direct scalar exits (BindSetVariableResultType + GetSimpleExprValue)
	// must lower planner-only UCA markers before vector evaluation/serialization.
	t.Run("scalar_exit_sanitizes_uca_collation", func(t *testing.T) {
		ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
		proc := testutil.NewProc(t)

		for _, sql := range []string{
			"SELECT ('a' COLLATE utf8mb4_0900_ai_ci)",
			"SELECT ('a' COLLATE utf8mb4_unicode_ci)",
		} {
			scalarExpr := parseSingleSelectExpr(t, sql)
			bound, err := plan.BindSetVariableResultType(scalarExpr, plan.NewEmptyCompilerContext(), false)
			require.NoError(t, err, sql)
			require.LessOrEqual(t, bound.Typ.EnumEncoding, uint32(types.CharsetUTF8), sql)

			vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, bound)
			require.NoError(t, err, sql)
			require.LessOrEqual(t, vec.GetType().Charset, uint8(types.CharsetUTF8), sql)
			pbVec, err := vector.VectorToProtoVector(vec)
			free()
			require.NoError(t, err, sql)
			restored, err := vector.ProtoVectorToVector(pbVec)
			require.NoError(t, err, sql)
			require.Equal(t, "a", restored.GetStringAt(0), sql)
		}

		// Exercise GetSimpleExprValue end-to-end on COLLATE expressions.
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		eng := mock_frontend.NewMockEngine(ctrl)
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		sv := &config.FrontendParameters{SessionTimeout: toml.Duration{Duration: 10 * time.Second}}
		setPu("", config.NewParameterUnit(sv, eng, txnClient, nil))
		ses := NewSession(ctx, "", &testMysqlWriter{}, proc.Mp())
		ses.SetDatabaseName("db")
		ec := newTestExecCtx(ctx, ctrl)
		ec.proc = proc
		ec.ses = ses
		ses.txnCompileCtx.execCtx = ec

		val, err := GetSimpleExprValue(ctx, parseSingleSelectExpr(t, "SELECT ('a' COLLATE utf8mb4_0900_ai_ci)"), ses)
		require.NoError(t, err)
		require.Equal(t, "a", val)
	})
}
