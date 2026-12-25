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

package compile

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func formatTestCell(vec *vector.Vector, row int) string {
	if vec.IsNull(uint64(row)) {
		return "NULL"
	}
	switch vec.GetType().Oid {
	case types.T_bool:
		return fmt.Sprintf("%v", vector.GetFixedAtWithTypeCheck[bool](vec, row))
	case types.T_int64:
		return fmt.Sprintf("%d", vector.GetFixedAtWithTypeCheck[int64](vec, row))
	case types.T_int32:
		return fmt.Sprintf("%d", vector.GetFixedAtWithTypeCheck[int32](vec, row))
	case types.T_uint64:
		return fmt.Sprintf("%d", vector.GetFixedAtWithTypeCheck[uint64](vec, row))
	case types.T_float64:
		return fmt.Sprintf("%v", vector.GetFixedAtWithTypeCheck[float64](vec, row))
	default:
		return vec.GetStringAt(row)
	}
}

func compileAndRunRecursiveSQL(
	t *testing.T,
	sql string,
	maxDepth int64,
) (rows []string, compiled *Compile, err error) {
	t.Helper()
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		switch name {
		case "cte_max_recursion_depth":
			return maxDepth, nil
		case "sql_mode":
			return "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO", nil
		}
		return nil, nil
	})

	compilerCtx := plan2.NewEmptyCompilerContext(newPlanTestProcess(t))
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()

	query, err := plan2.NewBaseOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)

	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(
		gomock.NewController(t), txn.TxnIsolation_RC,
	)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	defer c.Release()

	err = c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat == nil {
			return nil
		}
		for row := range bat.RowCount() {
			vals := make([]string, len(bat.Vecs))
			for col, vec := range bat.Vecs {
				vals[col] = formatTestCell(vec, row)
			}
			rows = append(rows, strings.Join(vals, ","))
		}
		return nil
	})
	if err != nil {
		return nil, c, err
	}
	_, err = c.Run(0)
	return rows, c, err
}

func TestRecursiveRetirementTopologyDiscovery(t *testing.T) {
	t.Run("non-recursive query returns nil state", func(t *testing.T) {
		qry := &plan.Query{
			Nodes: []*plan.Node{{NodeType: plan.Node_VALUE_SCAN}},
			Steps: []int32{0},
		}
		require.Nil(t, newRecursiveRetirementState(qry))
	})

	t.Run("shared anchor is not placed into recursive group", func(t *testing.T) {
		// Step 0: shared anchor SINK
		// Step 1: member SINK (RecursiveCte=true) reading step 2 via RECURSIVE_SCAN
		// Step 2: RecursiveSink SINK -> RECURSIVE_CTE(src=[0, 1])
		// Step 3: publish SINK -> SINK_SCAN(src=2)
		// Step 4: main output reading step 0 (shared anchor!) and step 3
		qry := &plan.Query{
			Nodes: []*plan.Node{
				{NodeType: plan.Node_SINK, Children: []int32{1}},                      // 0: step 0 root
				{NodeType: plan.Node_VALUE_SCAN},                                      // 1
				{NodeType: plan.Node_SINK, RecursiveCte: true, Children: []int32{3}},  // 2: step 1 root
				{NodeType: plan.Node_RECURSIVE_SCAN, SourceStep: []int32{2}},          // 3
				{NodeType: plan.Node_SINK, RecursiveSink: true, Children: []int32{5}}, // 4: step 2 root
				{NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{0, 1}},        // 5
				{NodeType: plan.Node_SINK, Children: []int32{7}},                      // 6: step 3 root
				{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{2}},               // 7
				{NodeType: plan.Node_JOIN, Children: []int32{9, 10}},                  // 8: step 4 root
				{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},               // 9: external ref to anchor step 0
				{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{3}},               // 10
			},
			Steps: []int32{0, 2, 4, 6, 8},
		}
		state := newRecursiveRetirementState(qry)
		require.NotNil(t, state)
		require.False(t, state.isRetirableStep(0), "shared anchor must not be retirable")
		require.True(t, state.isRetirableStep(1), "member step must be retirable")
		require.True(t, state.isRetirableStep(2), "recursive sink step must be retirable")
		require.True(t, state.isRetirableStep(3), "publish step must be retirable")
		require.True(t, state.publishSteps[3])
		require.False(t, state.isRetirableStep(4), "main output step must not be retirable")
	})

	t.Run("publish step containing DML or LockOp is excluded", func(t *testing.T) {
		qry := &plan.Query{
			Nodes: []*plan.Node{
				{NodeType: plan.Node_SINK, Children: []int32{1}},                      // 0: step 0 exclusive anchor
				{NodeType: plan.Node_VALUE_SCAN},                                      // 1
				{NodeType: plan.Node_SINK, RecursiveCte: true, Children: []int32{3}},  // 2: step 1 member
				{NodeType: plan.Node_RECURSIVE_SCAN, SourceStep: []int32{2}},          // 3
				{NodeType: plan.Node_SINK, RecursiveSink: true, Children: []int32{5}}, // 4: step 2 rec sink
				{NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{0, 1}},        // 5
				{NodeType: plan.Node_SINK, Children: []int32{7}},                      // 6: step 3 lock step
				{NodeType: plan.Node_LOCK_OP, Children: []int32{8}},                   // 7
				{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{2}},               // 8
			},
			Steps: []int32{0, 2, 4, 6},
		}
		state := newRecursiveRetirementState(qry)
		require.NotNil(t, state)
		require.True(t, state.isRetirableStep(0), "exclusive anchor is retirable")
		require.True(t, state.isRetirableStep(1))
		require.True(t, state.isRetirableStep(2))
		require.False(t, state.isRetirableStep(3), "step with LOCK_OP must not be retirable")
	})

	t.Run("materialized pruned readers release and multi-scope Limit(1) and right-col expr checks", func(t *testing.T) {
		c := NewMockCompile(t)
		c.anal = &AnalyzeModule{}
		src := materialized.NewSource(2)
		require.NoError(t, src.Begin(c.proc.Mp()))
		defer src.Close()

		targetScope := newScope(Normal)
		targetScope.Proc = c.proc.NewNoContextChildProc(0)
		targetScope.Proc.BuildPipelineContext(c.proc.GetTopContext())

		state := &recursiveRetirementState{
			stepToGroup:        make(map[int32]*recursiveGroup),
			publishSteps:       map[int32]bool{3: true},
			retirableSteps:     map[int32]bool{3: true},
			stepScopes:         map[int32][]*Scope{3: {targetScope}},
			scopeToGroup:       make(map[*Scope]*recursiveGroup),
			targets:            make(map[int32]*retirableTarget),
			compiledMatReaders: make(map[int32]map[int]bool),
			prunedMatReaders:   make(map[int32][]int),
		}
		state.recordCompiledMaterializedReader(3, 0)
		matSources := map[int32]*materialized.Source{3: src}
		matNodes := map[int32][]int32{3: {10, 11}}
		state.finalizeMaterializedBindings(matSources, matNodes)
		require.Equal(t, []int{1}, state.prunedMatReaders[3])
		state.releasePrunedReaders(matSources)
		require.NoError(t, targetScope.Proc.Ctx.Err(), "active reader 0 still holds source")
		src.ReleaseReader(0)
		require.Error(t, targetScope.Proc.Ctx.Err(), "releasing last active reader must cancel publish scope")
		src.Finish(nil)
		ReleaseScopes([]*Scope{targetScope})

		// Multi-scope installBuildSideLimit1
		s1 := newScope(Normal)
		s1.Proc = c.proc.NewNoContextChildProc(0)
		s2 := newScope(Normal)
		s2.Proc = c.proc.NewNoContextChildProc(0)
		merged := c.installBuildSideLimit1([]*Scope{s1, s2})
		require.Len(t, merged, 1)
		require.Equal(t, Merge, merged[0].Magic)
		_, isLim := merged[0].RootOp.(*limit.Limit)
		require.True(t, isLim)
		ReleaseScopes(merged)

		// exprOnlyReferencesRightCols & onListOnlyReferencesRightCols edge cases
		require.False(t, onListOnlyReferencesRightCols(nil))
		require.False(t, exprOnlyReferencesRightCols(&plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{}}}))
		require.False(t, exprOnlyReferencesRightCols(&plan.Expr{Expr: &plan.Expr_W{W: &plan.WindowSpec{}}}))
		require.False(t, exprOnlyReferencesRightCols(&plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}))
		require.True(t, exprOnlyReferencesRightCols(&plan.Expr{
			Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}}},
			}}},
		}))
		require.False(t, exprOnlyReferencesRightCols(&plan.Expr{
			Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
			}}},
		}))
	})
}

func TestRecursiveCTELimitStopsAtExactDepthStress(t *testing.T) {
	const sql = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT n FROM r LIMIT 3"
	for i := 0; i < 50; i++ {
		rows, _, err := compileAndRunRecursiveSQL(t, sql, 2)
		if err != nil {
			t.Fatalf("iteration %d failed: rows=%v err=%v", i, rows, err)
		}
		require.Equal(t, []string{"1", "2", "3"}, rows, "iteration %d rows mismatch", i)
	}
}

func TestRecursiveCTELimitBeyondMaxDepthStillErrors(t *testing.T) {
	const sql = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT n FROM r LIMIT 4"
	_, _, err := compileAndRunRecursiveSQL(t, sql, 2)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCheckRecursiveLevel), "expected 20819, got: %v", err)
}

func TestRecursiveCTEMultiConsumerEarlyStopAndMixedDemand(t *testing.T) {
	t.Run("both materialized consumers stop early under depth bound", func(t *testing.T) {
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000
)
SELECT * FROM (SELECT n FROM r LIMIT 2) a
JOIN (SELECT n FROM r LIMIT 3) b ON a.n = b.n`
		rows, _, err := compileAndRunRecursiveSQL(t, sql, 2)
		require.NoError(t, err)
		require.Equal(t, []string{"1,1", "2,2"}, rows)
	})

	t.Run("one early-stop consumer and one full consumer", func(t *testing.T) {
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5
)
SELECT (SELECT count(*) FROM (SELECT n FROM r LIMIT 2) a),
       (SELECT count(*) FROM r)`
		rows, _, err := compileAndRunRecursiveSQL(t, sql, 10)
		require.NoError(t, err)
		require.Equal(t, []string{"2,5"}, rows)
	})

	t.Run("one LIMIT 0 pruned consumer and one LIMIT 2 consumer", func(t *testing.T) {
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000
)
(SELECT n FROM r LIMIT 2)
UNION ALL
(SELECT n FROM r LIMIT 0)`
		rows, _, err := compileAndRunRecursiveSQL(t, sql, 1)
		require.NoError(t, err)
		require.Equal(t, []string{"1", "2"}, rows)
	})
}

func TestRecursiveCTEErrorsAndPanicPropagation(t *testing.T) {
	t.Run("division by zero inside recursive member cancels group without deadlock", func(t *testing.T) {
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT CAST(IF(n = 2, 'bad_int', n + 1) AS BIGINT) FROM r WHERE n < 5
)
SELECT n FROM r LIMIT 4`
		_, _, err := compileAndRunRecursiveSQL(t, sql, 10)
		require.Error(t, err)
	})

	t.Run("producer panic is never swallowed in runOnce", func(t *testing.T) {
		c := NewMockCompile(t)
		c.MessageBoard = message.NewMessageBoard()
		c.counterSet = &perfcounter.CounterSet{}

		primary := newScope(Normal)
		primary.Proc = c.proc.NewNoContextChildProc(0)
		producer := newScope(Normal)
		producer.Proc = c.proc.NewNoContextChildProc(0)

		c.scopes = []*Scope{primary, producer}
		c.recursiveProducerScopes = map[*Scope]bool{producer: true}
		producer.Magic = Merge
		producer.RootOp = &panicTestOp{}
		primary.Magic = Merge
		primary.RootOp = &waitCancelTestOp{}
		c.InitPipelineContextToExecuteQuery()

		_, err := c.runOnce()
		require.Error(t, err)
		require.Contains(t, err.Error(), "panic")
		ReleaseScopes(c.scopes)
	})
}

type panicTestOp struct {
	vm.OperatorBase
}

func (p *panicTestOp) OpType() vm.OpType                            { return vm.Limit }
func (p *panicTestOp) TypeName() string                             { return "panic_test" }
func (p *panicTestOp) Prepare(*process.Process) error               { return nil }
func (p *panicTestOp) Call(*process.Process) (vm.CallResult, error) { panic("boom panic") }
func (p *panicTestOp) Reset(*process.Process, bool, error)          {}
func (p *panicTestOp) Free(*process.Process, bool, error)           {}
func (p *panicTestOp) Release()                                     {}
func (p *panicTestOp) String(*bytes.Buffer)                         {}
func (p *panicTestOp) GetOperatorBase() *vm.OperatorBase            { return &p.OperatorBase }

type waitCancelTestOp struct {
	vm.OperatorBase
}

func (w *waitCancelTestOp) OpType() vm.OpType                   { return vm.Limit }
func (w *waitCancelTestOp) TypeName() string                    { return "wait_cancel_test" }
func (w *waitCancelTestOp) Prepare(*process.Process) error      { return nil }
func (w *waitCancelTestOp) Reset(*process.Process, bool, error) {}
func (w *waitCancelTestOp) Free(*process.Process, bool, error)  {}
func (w *waitCancelTestOp) Release()                            {}
func (w *waitCancelTestOp) String(*bytes.Buffer)                {}
func (w *waitCancelTestOp) GetOperatorBase() *vm.OperatorBase   { return &w.OperatorBase }
func (w *waitCancelTestOp) Call(proc *process.Process) (vm.CallResult, error) {
	<-proc.Ctx.Done()
	return vm.CancelResult, context.Cause(proc.Ctx)
}

func TestRecursiveCTEPreparedReuseAndEarlyStopJoins(t *testing.T) {
	t.Run("InitPipelineContext and retry reset retirement state for reuse", func(t *testing.T) {
		c := NewMockCompile(t)
		c.counterSet = &perfcounter.CounterSet{}

		targetScope := newScope(Normal)
		targetScope.Proc = c.proc.NewNoContextChildProc(0)
		c.scopes = []*Scope{targetScope}

		state := &recursiveRetirementState{
			stepToGroup:        make(map[int32]*recursiveGroup),
			publishSteps:       map[int32]bool{1: true},
			retirableSteps:     map[int32]bool{1: true},
			stepScopes:         map[int32][]*Scope{1: {targetScope}},
			scopeToGroup:       make(map[*Scope]*recursiveGroup),
			targets:            make(map[int32]*retirableTarget),
			compiledMatReaders: make(map[int32]map[int]bool),
			prunedMatReaders:   make(map[int32][]int),
		}
		c.recursiveRetirement = state
		retire1 := state.registerStreamingConsumer(1)
		retire2 := state.registerStreamingConsumer(1)

		// Run 1 via InitPipelineContextToExecuteQuery
		c.InitPipelineContextToExecuteQuery()
		retire1()
		require.NoError(t, targetScope.Proc.Ctx.Err(), "first retire must not cancel while second consumer is active")
		retire1() // idempotent
		require.NoError(t, targetScope.Proc.Ctx.Err())
		retire2()
		require.Error(t, targetScope.Proc.Ctx.Err(), "second retire must cancel publish step")

		// Run 2 via initPipelineContextToRetryQuery
		c.initPipelineContextToRetryQuery(true)
		require.NoError(t, targetScope.Proc.Ctx.Err(), "retry must reset context and retirement handles")
		retire2()
		require.NoError(t, targetScope.Proc.Ctx.Err(), "first retire in retry run must wait for peer")
		retire1()
		require.Error(t, targetScope.Proc.Ctx.Err(), "all consumers retired in retry run must cancel")
		ReleaseScopes(c.scopes)
	})

	t.Run("EXISTS / NOT EXISTS / IN / NOT IN / ANY stop recursive CTE early", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			sql      string
			maxDepth int64
			want     []string
		}{
			{
				name:     "EXISTS true",
				sql:      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT EXISTS (SELECT 1 FROM r)",
				maxDepth: 0,
				want:     []string{"true"},
			},
			{
				name:     "NOT EXISTS false",
				sql:      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT NOT EXISTS (SELECT 1 FROM r)",
				maxDepth: 0,
				want:     []string{"false"},
			},
			{
				name:     "IN hit early",
				sql:      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT 3 IN (SELECT n FROM r)",
				maxDepth: 2,
				want:     []string{"true"},
			},
			{
				name:     "NOT IN false early",
				sql:      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT 3 NOT IN (SELECT n FROM r)",
				maxDepth: 2,
				want:     []string{"false"},
			},
			{
				name:     "ANY true early",
				sql:      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT 3 = ANY (SELECT n FROM r)",
				maxDepth: 2,
				want:     []string{"true"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rows, _, err := compileAndRunRecursiveSQL(t, tc.sql, tc.maxDepth)
				require.NoError(t, err)
				require.Equal(t, tc.want, rows)
			})
		}
	})

	t.Run("compile installs Limit(1) on EXISTS and MarkWitnessCond on IN", func(t *testing.T) {
		hasLimit1 := func(scopes []*Scope) bool {
			found := false
			for _, sc := range scopes {
				var visit func(*Scope)
				visit = func(s *Scope) {
					if s == nil {
						return
					}
					if s.RootOp != nil {
						_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
							if _, ok := op.(*limit.Limit); ok {
								found = true
							}
							return nil
						})
					}
					for _, pre := range s.PreScopes {
						visit(pre)
					}
				}
				visit(sc)
			}
			return found
		}
		hasMarkWitness := func(scopes []*Scope) bool {
			found := false
			for _, sc := range scopes {
				var visit func(*Scope)
				visit = func(s *Scope) {
					if s == nil {
						return
					}
					if s.RootOp != nil {
						_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
							if hb, ok := op.(*hashbuild.HashBuild); ok && hb.MarkWitnessCond != nil {
								found = true
							}
							return nil
						})
					}
					for _, pre := range s.PreScopes {
						visit(pre)
					}
				}
				visit(sc)
			}
			return found
		}

		ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
		for _, tc := range []struct {
			sql         string
			wantLimit1  bool
			wantWitness bool
		}{
			{"WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10) SELECT EXISTS (SELECT 1 FROM r)", true, false},
			{"WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10) SELECT 3 IN (SELECT n FROM r)", false, true},
		} {
			proc := testutil.NewProcess(t)
			compilerCtx := plan2.NewEmptyCompilerContext(newPlanTestProcess(t))
			compilerCtx.SetContext(ctx)
			stmts, err := mysql.Parse(ctx, tc.sql, 1)
			require.NoError(t, err)
			query, err := plan2.NewBaseOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
			require.NoError(t, err)
			c := NewCompile("test", "test", tc.sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
			require.NoError(t, c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, func(*batch.Batch, *perfcounter.CounterSet) error { return nil }))
			require.Equal(t, tc.wantLimit1, hasLimit1(c.scopes))
			require.Equal(t, tc.wantWitness, hasMarkWitness(c.scopes))
			c.Release()
			stmts[0].Free()
			proc.Free()
		}
	})

	t.Run("no goroutine leak after early stop", func(t *testing.T) {
		before := runtime.NumGoroutine()
		const sql = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT n FROM r LIMIT 3"
		rows, _, err := compileAndRunRecursiveSQL(t, sql, 2)
		require.NoError(t, err)
		require.Equal(t, []string{"1", "2", "3"}, rows)
		time.Sleep(50 * time.Millisecond)
		after := runtime.NumGoroutine()
		require.LessOrEqual(t, after, before+4)
	})
}

func compileAndRunRecursiveSQLCheckMaterialized(
	t *testing.T,
	sql string,
	maxDepth int64,
	requireMaterialized bool,
) ([]string, error) {
	t.Helper()
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		switch name {
		case "cte_max_recursion_depth":
			return maxDepth, nil
		case "sql_mode":
			return "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO", nil
		}
		return nil, nil
	})
	compilerCtx := plan2.NewEmptyCompilerContext(newPlanTestProcess(t))
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	query, err := plan2.NewBaseOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(
		gomock.NewController(t), txn.TxnIsolation_RC,
	)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	var rows []string
	c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	defer c.Release()
	err = c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat == nil {
			return nil
		}
		for row := range bat.RowCount() {
			vals := make([]string, len(bat.Vecs))
			for col, vec := range bat.Vecs {
				vals[col] = formatTestCell(vec, row)
			}
			rows = append(rows, strings.Join(vals, ","))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if requireMaterialized {
		require.NotEmpty(t, c.materializedSources, "expected query to compile with materialized.Source")
	}
	_, err = c.Run(0)
	return rows, err
}

func TestRecursiveCTERealMaterializedSourceAndNestedAndEdgeCases(t *testing.T) {
	t.Run("real materialized.Source multi-consumer early stop stress", func(t *testing.T) {
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000
),
shared AS (
	SELECT n, rand() AS rnd FROM r
)
SELECT a.n, b.n
FROM (SELECT n FROM shared LIMIT 2) a
JOIN (SELECT n FROM shared LIMIT 3) b ON a.n = b.n`
		for i := 0; i < 20; i++ {
			rows, err := compileAndRunRecursiveSQLCheckMaterialized(t, sql, 2, true)
			require.NoError(t, err, "iteration %d failed", i)
			slices.Sort(rows)
			require.Equal(t, []string{"1,1", "2,2"}, rows)
		}
	})

	t.Run("real materialized.Source one early-stop and one full consumer", func(t *testing.T) {
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5
),
shared AS (
	SELECT n, rand() AS rnd FROM r
)
SELECT (SELECT count(*) FROM (SELECT n FROM shared LIMIT 2) a),
       (SELECT count(*) FROM shared)`
		rows, err := compileAndRunRecursiveSQLCheckMaterialized(t, sql, 10, true)
		require.NoError(t, err)
		require.Equal(t, []string{"2,5"}, rows)
	})

	t.Run("real materialized.Source with LIMIT 0 pruned consumer and LIMIT 2 consumer", func(t *testing.T) {
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000
),
shared AS (
	SELECT n, rand() AS rnd FROM r
)
(SELECT n FROM shared LIMIT 2)
UNION ALL
(SELECT n FROM shared LIMIT 0)`
		rows, err := compileAndRunRecursiveSQLCheckMaterialized(t, sql, 1, true)
		require.NoError(t, err)
		slices.Sort(rows)
		require.Equal(t, []string{"1", "2"}, rows)
	})

	t.Run("nested recursive CTE early stop and inner error cascade", func(t *testing.T) {
		const earlyStopSQL = `
WITH RECURSIVE
c1(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c1 WHERE n < 10000),
c2(n) AS (SELECT n FROM c1 UNION ALL SELECT n + 100 FROM c2 WHERE n < 300)
SELECT n FROM c2 LIMIT 2`
		rows, err := compileAndRunRecursiveSQLCheckMaterialized(t, earlyStopSQL, 2, false)
		require.NoError(t, err)
		require.Equal(t, []string{"1", "2"}, rows)

		const errCascadeSQL = `
WITH RECURSIVE
c1(n) AS (SELECT 1 UNION ALL SELECT CAST(IF(n = 2, 'bad', n + 1) AS BIGINT) FROM c1 WHERE n < 10),
c2(n) AS (SELECT n FROM c1 UNION ALL SELECT n + 100 FROM c2 WHERE n < 300)
SELECT n FROM c2 LIMIT 10`
		_, err = compileAndRunRecursiveSQLCheckMaterialized(t, errCascadeSQL, 10, false)
		require.Error(t, err)
	})

	t.Run("empty probe MARK join with failing OnList does not produce spurious error", func(t *testing.T) {
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5
)
SELECT CAST('bad' AS BIGINT) IN (SELECT n FROM r)
FROM (SELECT 1 AS k WHERE rand() < 0) t`
		ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
			switch name {
			case "cte_max_recursion_depth":
				return int64(5), nil
			case "sql_mode":
				return "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO", nil
			}
			return nil, nil
		})
		compilerCtx := plan2.NewEmptyCompilerContext(newPlanTestProcess(t))
		compilerCtx.SetContext(ctx)
		stmts, err := mysql.Parse(ctx, sql, 1)
		require.NoError(t, err)
		defer stmts[0].Free()
		query, err := plan2.NewBaseOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
		require.NoError(t, err)
		proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(
			gomock.NewController(t), txn.TxnIsolation_RC,
		)
		proc.Ctx = ctx
		proc.ReplaceTopCtx(ctx)

		var rows []string
		c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
		defer c.Release()
		require.NoError(t, c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
			if bat != nil {
				for row := range bat.RowCount() {
					rows = append(rows, formatTestCell(bat.Vecs[0], row))
				}
			}
			return nil
		}))

		foundMarkWitness := false
		for _, sc := range c.scopes {
			var visit func(*Scope)
			visit = func(s *Scope) {
				if s == nil {
					return
				}
				if s.RootOp != nil {
					_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
						if hb, ok := op.(*hashbuild.HashBuild); ok && hb.MarkWitnessCond != nil {
							foundMarkWitness = true
						}
						return nil
					})
				}
				for _, pre := range s.PreScopes {
					visit(pre)
				}
			}
			visit(sc)
		}
		require.True(t, foundMarkWitness, "expected HashBuild.MarkWitnessCond to be installed")

		_, err = c.Run(0)
		require.NoError(t, err)
		require.Empty(t, rows)
	})

	t.Run("newParallelScope inherits isRecursiveProducer and finalizeDeferredDispatches cleans parallelGenerations", func(t *testing.T) {
		c := NewMockCompile(t)
		c.counterSet = &perfcounter.CounterSet{}
		c.InitPipelineContextToExecuteQuery()

		root := newScope(Normal)
		root.NodeInfo.Mcpu = 2
		root.Proc = c.proc.NewNoContextChildProc(0)
		root.Proc.BuildPipelineContext(c.proc.GetTopContext())
		disp := dispatch.NewArgument()
		disp.PreserveQueuedPrefixOnError = true
		root.setRootOperator(disp)

		state := &recursiveRetirementState{
			stepToGroup:        make(map[int32]*recursiveGroup),
			publishSteps:       map[int32]bool{1: true},
			retirableSteps:     map[int32]bool{1: true},
			stepScopes:         make(map[int32][]*Scope),
			scopeToStep:        make(map[*Scope]int32),
			scopeToGroup:       make(map[*Scope]*recursiveGroup),
			targets:            make(map[int32]*retirableTarget),
			compiledMatReaders: make(map[int32]map[int]bool),
			prunedMatReaders:   make(map[int32][]int),
		}
		c.recursiveRetirement = state
		state.recordStepScopes(1, []*Scope{root}, &c.recursiveProducerScopes)

		rs, workers := newParallelScope(root)
		require.Len(t, workers, 2)
		require.True(t, isRecursiveProducerScope(c, rs))
		require.Same(t, root, rs.recursiveProducerOwner)
		for _, w := range workers {
			require.True(t, isRecursiveProducerScope(c, w))
			require.Same(t, root, w.recursiveProducerOwner)
			require.True(t, w.RootOp.(*dispatch.Dispatch).PreserveQueuedPrefixOnError)
		}

		// cleanUnstartedScopeTree must set SkipGlobalMarkFailed without polluting global Failed()
		testErr := moerr.NewInternalErrorNoCtx("unstarted fail")
		cleanUnstartedScopeTree(workers[0], testErr, false, nil)
		require.False(t, c.proc.Base.GetContextBase().Failed())

		// finalizeDeferredDispatches must traverse parallelGenerations without error
		state.finalizeDeferredDispatches()
		ReleaseScopes([]*Scope{root})
	})

	t.Run("single PreScope Connector with preserveParentPrefixOnError does not cancel parent", func(t *testing.T) {
		c := NewMockCompile(t)
		c.counterSet = &perfcounter.CounterSet{}
		c.InitPipelineContextToExecuteQuery()

		parent := newScope(Merge)
		parent.Proc = c.proc.NewNoContextChildProc(1)
		parent.Proc.BuildPipelineContext(c.proc.GetTopContext())
		child := newScope(Normal)
		child.Proc = parent.Proc.NewContextChildProc(0)
		child.Proc.BuildPipelineContext(parent.Proc.Ctx)
		conn := connector.NewArgument()
		conn.PreserveQueuedPrefixOnError = true
		child.setRootOperator(conn)
		parent.PreScopes = []*Scope{child}

		state := &recursiveRetirementState{
			stepToGroup:        make(map[int32]*recursiveGroup),
			publishSteps:       map[int32]bool{2: true},
			retirableSteps:     map[int32]bool{2: true},
			stepScopes:         make(map[int32][]*Scope),
			scopeToStep:        make(map[*Scope]int32),
			scopeToGroup:       make(map[*Scope]*recursiveGroup),
			targets:            make(map[int32]*retirableTarget),
			compiledMatReaders: make(map[int32]map[int]bool),
			prunedMatReaders:   make(map[int32][]int),
		}
		c.recursiveRetirement = state
		state.recordStepScopes(2, []*Scope{parent}, &c.recursiveProducerScopes)
		require.True(t, child.preserveParentPrefixOnError)

		parent.handlePreScopeError(c, child, true, moerr.NewCheckRecursiveLevel(c.proc.Ctx))
		require.Error(t, child.Proc.Ctx.Err(), "child must be canceled")
		require.NoError(t, parent.Proc.Ctx.Err(), "parent must not be canceled before draining FIFO prefix")
		ReleaseScopes([]*Scope{parent})
	})

	t.Run("PreScopes registration, cancelStepsOnError isolation, dupOperator, and Expr_Corr whitelist", func(t *testing.T) {
		c := NewMockCompile(t)
		c.counterSet = &perfcounter.CounterSet{}
		c.InitPipelineContextToExecuteQuery()

		top := newScope(Merge)
		top.Proc = c.proc.NewNoContextChildProc(0)
		child := newScope(Normal)
		child.Proc = c.proc.NewNoContextChildProc(0)
		top.PreScopes = []*Scope{child}

		primary := newScope(Normal)
		primary.Proc = c.proc.NewNoContextChildProc(0)
		c.scopes = []*Scope{top, primary}
		primary.Proc.BuildPipelineContext(c.proc.GetTopContext())
		top.Proc.BuildPipelineContext(c.proc.GetTopContext())
		child.Proc.BuildPipelineContext(top.Proc.Ctx)

		state := &recursiveRetirementState{
			stepToGroup:        make(map[int32]*recursiveGroup),
			publishSteps:       map[int32]bool{3: true},
			retirableSteps:     map[int32]bool{3: true},
			stepScopes:         make(map[int32][]*Scope),
			scopeToStep:        make(map[*Scope]int32),
			scopeToGroup:       make(map[*Scope]*recursiveGroup),
			targets:            make(map[int32]*retirableTarget),
			compiledMatReaders: make(map[int32]map[int]bool),
			prunedMatReaders:   make(map[int32][]int),
		}
		c.recursiveRetirement = state
		state.recordStepScopes(3, []*Scope{top}, &c.recursiveProducerScopes)
		require.True(t, c.recursiveProducerScopes[top])
		require.True(t, c.recursiveProducerScopes[child])

		// cancelStepsOnError on PreScope (even with readsSink=false) must cancel top/child
		// without setting global MarkFailed or canceling primary.
		testErr := moerr.NewInternalErrorNoCtx("subscope error")
		retErr := child.cancelStepsOnError(c, false, testErr)
		require.Same(t, testErr, retErr)
		require.False(t, c.proc.Base.GetContextBase().Failed(), "must not poison global Failed()")
		require.NoError(t, primary.Proc.Ctx.Err(), "must not cancel primary consumer")
		require.Error(t, top.Proc.Ctx.Err(), "must cancel publish top scope")
		require.Error(t, child.Proc.Ctx.Err(), "must cancel failing child scope")
		ReleaseScopes(c.scopes)

		// dupOperator copies MarkWitnessCond and PreserveQueuedPrefixOnError
		cond := plan2.MakePlan2BoolConstExprWithType(true)
		hb := hashbuild.NewArgument()
		hb.MarkWitnessCond = cond
		hbCopy := dupOperator(hb, 0, 1).(*hashbuild.HashBuild)
		require.Same(t, cond, hbCopy.MarkWitnessCond)
		hb.Release()
		hbCopy.Release()

		disp := dispatch.NewArgument()
		disp.PreserveQueuedPrefixOnError = true
		dispCopy := dupOperator(disp, 0, 1).(*dispatch.Dispatch)
		require.True(t, dispCopy.PreserveQueuedPrefixOnError)
		disp.Release()
		dispCopy.Release()

		// Expr_Corr whitelist rejection
		require.False(t, exprOnlyReferencesRightCols(&plan.Expr{
			Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{}},
		}))
	})

	t.Run("effectful or unproven functions like llm_chat and RoutineCall are rejected by MarkWitnessCond", func(t *testing.T) {
		ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
		rightColStr := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}},
		}
		emptyStr := plan2.MakePlan2StringConstExprWithType("")
		llmCall, err := plan2.BindFuncExprImplByPlanExpr(ctx, "llm_chat", []*plan.Expr{
			plan2.MakePlan2StringConstExprWithType("echo"),
			emptyStr,
			emptyStr,
			emptyStr,
			rightColStr,
		})
		require.NoError(t, err)
		eqLLM, err := plan2.BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
			plan2.MakePlan2StringConstExprWithType("ok"),
			llmCall,
		})
		require.NoError(t, err)

		// Negative-only checks (ContainsVolatileFunction / ContainsSequenceFunction)
		// do not catch llm_chat; positive purity proof (IsEffectFreeCall) must reject it.
		require.False(t, plan2.ContainsVolatileFunction(eqLLM))
		require.False(t, plan2.ContainsSequenceFunction(eqLLM))
		require.False(t, exprOnlyReferencesRightCols(eqLLM))

		// RoutineCall and unproven/invalid function IDs must also be rejected.
		routineExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func:        &plan.ObjectRef{ObjName: "user_proc"},
					RoutineCall: &plan.RoutineCall{},
				},
			},
		}
		require.False(t, exprOnlyReferencesRightCols(routineExpr))
		unprovenExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{Obj: -1, ObjName: "unproven_fn"},
				},
			},
		}
		require.False(t, exprOnlyReferencesRightCols(unprovenExpr))

		// End-to-end compile check: MARK join with llm_chat must NOT install MarkWitnessCond.
		const sql = `
WITH RECURSIVE r(n) AS (
	SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5
)
SELECT 'ok' IN (SELECT llm_chat('echo', '', '', '', CAST(n AS VARCHAR)) FROM r)`
		proc := testutil.NewProcess(t)
		defer proc.Free()
		compilerCtx := plan2.NewEmptyCompilerContext(newPlanTestProcess(t))
		compilerCtx.SetContext(ctx)
		stmts, err := mysql.Parse(ctx, sql, 1)
		require.NoError(t, err)
		defer stmts[0].Free()
		query, err := plan2.NewBaseOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
		require.NoError(t, err)
		c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
		defer c.Release()
		require.NoError(t, c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, func(*batch.Batch, *perfcounter.CounterSet) error { return nil }))

		foundMarkWithLLMChatInOnList := false
		var exprHasFunc func(*plan.Expr, string) bool
		exprHasFunc = func(e *plan.Expr, name string) bool {
			if e == nil {
				return false
			}
			switch t := e.Expr.(type) {
			case *plan.Expr_F:
				if t.F != nil {
					if t.F.Func != nil && t.F.Func.ObjName == name {
						return true
					}
					for _, arg := range t.F.Args {
						if exprHasFunc(arg, name) {
							return true
						}
					}
				}
			case *plan.Expr_List:
				if t.List != nil {
					for _, item := range t.List.List {
						if exprHasFunc(item, name) {
							return true
						}
					}
				}
			}
			return false
		}
		for _, n := range query.Nodes {
			if n != nil && n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_MARK {
				for _, onExpr := range n.OnList {
					if exprHasFunc(onExpr, "llm_chat") {
						foundMarkWithLLMChatInOnList = true
					}
				}
			}
		}
		require.True(t, foundMarkWithLLMChatInOnList, "expected llm_chat to be inlined into Node_MARK.OnList")

		foundMarkWitness := false
		foundPlainMarkHashBuild := false
		for _, sc := range c.scopes {
			var visit func(*Scope)
			visit = func(s *Scope) {
				if s == nil {
					return
				}
				if s.RootOp != nil {
					_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
						if hb, ok := op.(*hashbuild.HashBuild); ok {
							if hb.MarkWitnessCond != nil {
								foundMarkWitness = true
							}
							if hb.NeedBatches && !hb.NeedHashMap && hb.MarkWitnessCond == nil {
								foundPlainMarkHashBuild = true
							}
						}
						return nil
					})
				}
				for _, pre := range s.PreScopes {
					visit(pre)
				}
			}
			visit(sc)
		}
		require.False(t, foundMarkWitness, "MarkWitnessCond must not be installed when llm_chat is present")
		require.True(t, foundPlainMarkHashBuild, "expected plain HashBuild without MarkWitnessCond for MARK join")

		// Invalid oIndex on CAST must be rejected by exprOnlyReferencesRightCols.
		invalidCastExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: &plan.ObjectRef{
						Obj:     int64(function.CAST)<<32 | 0x7fffffff,
						ObjName: "cast",
					},
					Args: []*plan.Expr{
						rightColStr,
						{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
					},
				},
			},
		}
		require.False(t, exprOnlyReferencesRightCols(invalidCastExpr))

		// Direct tryInstallRecursiveJoinEarlyStop check with eqLLM in OnList.
		buildScope := newScope(Normal)
		buildScope.Proc = c.proc.NewNoContextChildProc(0)
		hb := hashbuild.NewArgument()
		hb.NeedBatches = true
		hb.NeedHashMap = false
		defer hb.Release()
		rs := newScope(Normal)
		markNode := &plan.Node{
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_MARK,
			OnList:   []*plan.Expr{eqLLM},
			Children: []int32{0, 0},
		}
		// Attach a SINK_SCAN child pointing to a retirable step.
		var retirableStep int32 = -1
		for step := range c.recursiveRetirement.retirableSteps {
			retirableStep = step
			break
		}
		require.GreaterOrEqual(t, retirableStep, int32(0))
		sinkScanNode := &plan.Node{
			NodeType:   plan.Node_SINK_SCAN,
			SourceStep: []int32{retirableStep},
		}
		origNodes := query.Nodes
		query.Nodes = append(origNodes, sinkScanNode)
		markNode.Children = []int32{0, int32(len(query.Nodes) - 1)}
		buildScopes := []*Scope{buildScope}
		installed := c.tryInstallRecursiveJoinEarlyStop(markNode, []*Scope{rs}, &buildScopes, hb)
		require.False(t, installed)
		require.Nil(t, hb.MarkWitnessCond)

		// Positive control on the same fixture with a pure CAST expression.
		rightColInt := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}},
		}
		castRight, err := plan2.BindFuncExprImplByPlanExpr(ctx, "cast", []*plan.Expr{
			rightColInt,
			{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		})
		require.NoError(t, err)
		eqPure, err := plan2.BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
			plan2.MakePlan2StringConstExprWithType("ok"),
			castRight,
		})
		require.NoError(t, err)
		markNode.OnList = []*plan.Expr{eqPure}
		installed = c.tryInstallRecursiveJoinEarlyStop(markNode, []*Scope{rs}, &buildScopes, hb)
		query.Nodes = origNodes
		require.True(t, installed)
		require.NotNil(t, hb.MarkWitnessCond)
		ReleaseScopes([]*Scope{buildScope, rs})
	})

	t.Run("end-to-end MARK join NULL three-valued logic with MarkWitnessCond", func(t *testing.T) {
		hasMarkWitness := func(scopes []*Scope) bool {
			found := false
			for _, sc := range scopes {
				var visit func(*Scope)
				visit = func(s *Scope) {
					if s == nil {
						return
					}
					if s.RootOp != nil {
						_ = vm.HandleAllOp(s.RootOp, func(_ vm.Operator, op vm.Operator) error {
							if hb, ok := op.(*hashbuild.HashBuild); ok && hb.MarkWitnessCond != nil {
								found = true
							}
							return nil
						})
					}
					for _, pre := range s.PreScopes {
						visit(pre)
					}
				}
				visit(sc)
			}
			return found
		}

		ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
		for _, tc := range []struct {
			name     string
			sql      string
			maxDepth int64
			want     []string
		}{
			{
				name:     "NOT IN with NULL returns NULL and installs MarkWitnessCond",
				sql:      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) SELECT 99 NOT IN (SELECT CASE WHEN n = 2 THEN NULL ELSE n + 1 END FROM r)",
				maxDepth: 10,
				want:     []string{"NULL"},
			},
			{
				name:     "IN with TRUE and NULL early-stops infinite recursion and returns true",
				sql:      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 10000) SELECT 3 IN (SELECT CASE WHEN n = 1 THEN NULL ELSE n END FROM r)",
				maxDepth: 2,
				want:     []string{"true"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				defer proc.Free()
				proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
					if name == "cte_max_recursion_depth" {
						return tc.maxDepth, nil
					}
					return nil, nil
				})
				compilerCtx := plan2.NewEmptyCompilerContext(newPlanTestProcess(t))
				compilerCtx.SetContext(ctx)
				stmts, err := mysql.Parse(ctx, tc.sql, 1)
				require.NoError(t, err)
				defer stmts[0].Free()
				query, err := plan2.NewBaseOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
				require.NoError(t, err)
				proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(
					gomock.NewController(t), txn.TxnIsolation_RC,
				)
				proc.Ctx = ctx
				proc.ReplaceTopCtx(ctx)

				var rows []string
				c := NewCompile("test", "test", tc.sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
				defer c.Release()
				require.NoError(t, c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
					if bat != nil {
						for row := range bat.RowCount() {
							rows = append(rows, formatTestCell(bat.Vecs[0], row))
						}
					}
					return nil
				}))
				require.True(t, hasMarkWitness(c.scopes), "expected MarkWitnessCond to be installed")

				_, err = c.Run(0)
				require.NoError(t, err)
				require.Equal(t, tc.want, rows)
			})
		}
	})
}
