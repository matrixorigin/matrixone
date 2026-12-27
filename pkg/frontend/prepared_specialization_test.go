// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
)

func TestPreparedSpecializationCannotEscapeAttempt(t *testing.T) {
	for _, stage := range []string{"metadata", "lookup", "reset", "nil-compile", "compile-error", "success"} {
		t.Run(stage, func(t *testing.T) {
			ses, ps, cw, ec := newPreparedExecuteEnvForSQL(t, 36300, "select abs(?)")
			ps.proc = cw.proc
			t.Cleanup(func() {
				cw.releaseRuntimeCacheRetiredCompiles()
				cw.proc.SetPrepareParams(nil)
				ps.Close()
			})
			ps.ParamTypes = []byte{byte(defines.MYSQL_TYPE_DOUBLE), 0}
			ps.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
			ps.paramsMP = cw.proc.Mp()
			require.NoError(t, vector.AppendBytes(ps.params, []byte("-1.5"), false, cw.proc.Mp()))
			writer := ec.resper.MysqlRrWr().(*testMysqlWriter)
			if stage == "metadata" {
				writer.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) { return nil, context.Canceled }
			}
			_, _, _, _, _, err := initExecuteStmtParam(ec, ses, cw, nil, ps.Name)
			if stage == "metadata" {
				require.ErrorIs(t, err, context.Canceled)
				writer.makeColumnDefDataFunc = nil
			} else {
				require.NoError(t, err)
			}
			switch stage {
			case "lookup":
				_, _, _, _, _, err = initExecuteStmtParam(ec, ses, cw, nil, "unknown_handle")
				require.Error(t, err)
			case "reset":
				cw.ResetPlanAndStmt(nil)
			case "nil-compile":
				require.False(t, cw.completeRuntimeCacheCandidate(nil, nil))
			case "compile-error":
				require.False(t, cw.completeRuntimeCacheCandidate(nil, context.Canceled))
			}
			// Probe the same completion boundary after each aborted attempt.
			// Only a live candidate may take ownership of the supplied compile.
			c := compile.NewCompile("", "", ps.Sql, "", "", nil, cw.proc, ps.PrepareStmt, false, nil, time.Now())
			installed := cw.completeRuntimeCacheCandidate(c, nil)
			if !installed {
				ps.releaseRuntimeCompile(c)
			}
			require.Equal(t, stage == "success", installed)
			require.False(t, cw.completeRuntimeCacheCandidate(nil, nil))
		})
	}
}

// A compiler-context bind only supplies a plan for EXPLAIN. The underlying
// handle cannot adopt the EXPLAIN wrapper's physical topology.
func TestPreparedSpecializationExplainOnlyBinds(t *testing.T) {
	ses, ps, cw, _ := newPreparedExecuteEnvForSQL(t, 36301, "select abs(?)")
	ps.proc = cw.proc
	t.Cleanup(func() {
		cw.proc.SetPrepareParams(nil)
		ps.Close()
	})
	ps.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	ps.paramsMP = cw.proc.Mp()
	ps.ParamTypes = []byte{byte(defines.MYSQL_TYPE_DOUBLE), 0}
	require.NoError(t, vector.AppendBytes(ps.params, []byte("-1.5"), false, cw.proc.Mp()))
	compiler := ses.GetTxnCompileCtx()
	compiler.tcw = cw
	p, _, err := compiler.InitExecuteStmtParam(&plan.Execute{Name: ps.Name})
	require.NoError(t, err)
	require.NotNil(t, p)
	require.NotSame(t, ps.PreparePlan.GetDcl().GetPrepare().Plan, p)
	require.Zero(t, cw.pendingRuntime)
	require.Zero(t, ps.runtime)
}

func TestPreparedSpecializationMetadataFailureAndRetry(t *testing.T) {
	ses, ps, cw, ec := newPreparedExecuteEnvForSQL(t, 36302, "select ?")
	ps.proc = cw.proc
	t.Cleanup(func() {
		cw.releaseRuntimeCacheRetiredCompiles()
		cw.proc.SetPrepareParams(nil)
		ps.Close()
	})
	ps.ParamTypes = []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}
	ps.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	ps.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(ps.params, nil, false, cw.proc.Mp()))
	seedKey, extraKey := ses.optimizerStatsKey(3630001), ses.optimizerStatsKey(3630002)
	ps.statsDeps.versions = optimizerStatsVersionsForKeysTest(ses, seedKey)
	writer := ec.resper.MysqlRrWr().(*testMysqlWriter)
	encodings := 0
	reject := false
	writer.makeColumnDefDataFunc = func(_ context.Context, cols []*plan.ColDef) ([][]byte, error) {
		encodings++
		if reject {
			return nil, context.Canceled
		}
		require.Len(t, cols, 1)
		return [][]byte{{byte(cols[0].Typ.Scale)}}, nil
	}
	bind := func(raw string) (*compile.Compile, *plan.Plan, error) {
		t.Helper()
		require.NoError(t, vector.SetStringAt(ps.params, 0, raw, cw.proc.Mp()))
		c, p, st, _, owned, err := initExecuteStmtParam(ec, ses, cw, nil, ps.Name)
		if owned && st != nil {
			st.Free()
		}
		return c, p, err
	}
	newCompile := func() *compile.Compile {
		return compile.NewCompile("", "", ps.Sql, "", "", nil, cw.proc, ps.PrepareStmt, false, nil, time.Now())
	}
	_, first, err := bind("9.0")
	require.NoError(t, err)
	require.Same(t, first, cw.pendingRuntime.plan)
	require.Equal(t, [][]byte{{1}}, cw.pendingRuntime.colDefData)
	// Model an extra optimizer read without changing the seed dependencies.
	cw.pendingRuntime.stats.record(extraKey, currentOptimizerStatsVersion(ses.GetService(), extraKey))
	require.NotContains(t, ps.statsDeps.versions, extraKey)
	tp := newCompile()
	require.True(t, cw.completeRuntimeCacheCandidate(tp, nil))
	require.Contains(t, ps.runtime.stats.versions, extraKey)

	// Same canonical number, different visible scale. A rejected result
	// description must not displace the previous binding or any of its facts.
	reject = true
	_, _, err = bind("9.00")
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, cw.pendingRuntime)
	require.Same(t, tp, ps.runtime.compile)
	require.Contains(t, ps.runtime.stats.versions, extraKey)
	require.Empty(t, cw.runtimeCacheRetiredCompiles)
	cached, planHit, err := bind("8.0")
	require.NoError(t, err)
	require.Same(t, tp, cached)
	require.Same(t, first, planHit)
	require.Equal(t, [][]byte{{1}}, ec.prepareColDef)
	require.Equal(t, 2, encodings)

	reject = false
	cached, next, err := bind("9.00")
	require.NoError(t, err)
	require.Nil(t, cached)
	require.NotSame(t, first, next)
	require.Same(t, first, ps.runtime.plan)
	require.Equal(t, [][]byte{{2}}, cw.pendingRuntime.colDefData)
	replacement := newCompile()
	require.True(t, cw.completeRuntimeCacheCandidate(replacement, nil))
	require.False(t, cw.completeRuntimeCacheCandidate(replacement, nil))
	require.Equal(t, 3, encodings)
	require.Same(t, next, ps.runtime.plan)
	require.Same(t, replacement, ps.runtime.compile)
	require.Equal(t, [][]byte{{2}}, ps.runtime.colDefData)
	require.Contains(t, ps.runtime.stats.versions, seedKey)
	require.NotContains(t, ps.runtime.stats.versions, extraKey)
	require.Len(t, cw.runtimeCacheRetiredCompiles, 1)
	require.Same(t, tp, cw.runtimeCacheRetiredCompiles[0].compile)
	cw.releaseRuntimeCacheRetiredCompiles()
	cw.releaseRuntimeCacheRetiredCompiles()
	require.Empty(t, cw.runtimeCacheRetiredCompiles)
	require.Same(t, ps.params, cw.proc.GetPrepareParams())
	cached, planHit, err = bind("7.00")
	require.NoError(t, err)
	require.Same(t, replacement, cached)
	require.Same(t, next, planHit)
	require.Equal(t, 3, encodings)
}
