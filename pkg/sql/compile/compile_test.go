// Copyright 2021 Matrix Origin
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
	"context"
	"errors"
	"fmt"
	"math"
	goruntime "runtime"
	godebug "runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/membershipcollect"

	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	statspb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	offsetop "github.com/matrixorigin/matrixone/pkg/sql/colexec/offset"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/output"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dependent"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	limitop "github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergerecursive"
	partitionop "github.com/matrixorigin/matrixone/pkg/sql/colexec/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	windowop "github.com/matrixorigin/matrixone/pkg/sql/colexec/window"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestBroadcastJoinUsesHashAfterPreparedDiagnosticProof(t *testing.T) {
	ctx := plan2.NewMockCompilerContext(true, testutil.NewPlanProcess(t))
	proc := ctx.GetProcess()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	defer func() { proc.SetPrepareParams(nil); params.Free(proc.Mp()) }()
	require.NoError(t, vector.AppendBytes(params, []byte("00:00:01"), false, proc.Mp()))
	proc.SetPrepareParams(params)

	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		expr, err := plan2.BindFuncExprImplByPlanExpr(ctx.GetContext(), name, args)
		require.NoError(t, err)
		return expr
	}
	intType := plan.Type{Id: int32(types.T_int64)}
	timeType := plan.Type{Id: int32(types.T_time)}
	leftID, rightID := plan2.GetColExpr(intType, 0, 0), plan2.GetColExpr(intType, 1, 0)
	leftTime, rightTime := plan2.GetColExpr(timeType, 0, 1), plan2.GetColExpr(timeType, 1, 1)
	param := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
	guard := bind("case", bind(">", rightID, plan2.MakePlan2Int64ConstExprWithType(0)),
		bind("time", param), rightTime)
	node := &plan.Node{JoinType: plan.Node_INNER, OnList: []*plan.Expr{
		bind("=", leftID, rightID), bind("=", leftTime, guard),
	}}
	c := &Compile{proc: proc}
	assertDependentAlgorithm := func(want vm.OpType) {
		children := []*plan.Node{
			{ProjectList: []*plan.Expr{leftID, leftTime}},
			{ProjectList: []*plan.Expr{rightID, rightTime}},
		}
		factory, err := c.compileDependentJoin(plan2.DeepCopyNode(node), children)
		require.NoError(t, err)
		op, err := factory(proc, []*dependent.DemandInput{{}, {}})
		require.NoError(t, err)
		root := op.(*dependent.JoinKernel)
		defer func() {
			root.Free(proc, false, nil)
			root.Join.Free(proc, false, nil)
			root.Build.Free(proc, false, nil)
			root.Join.Release()
			root.Build.Release()
		}()
		require.Equal(t, want, root.Join.OpType())
	}
	require.False(t, c.broadcastJoinUsesHash(node), "unproved guarded ON retains LoopJoin")
	assertDependentAlgorithm(vm.LoopJoin)
	c.SetPreparedJoinDiagnosticFree(true)
	require.True(t, c.broadcastJoinUsesHash(node), "current clean binding permits HashJoin")
	assertDependentAlgorithm(vm.HashJoin)
	c.SetPreparedJoinDiagnosticFree(false)
	require.False(t, c.broadcastJoinUsesHash(node), "a subsequent execution must not inherit proof")
	assertDependentAlgorithm(vm.LoopJoin)

	// A single nullable MARK key is otherwise hash eligible, but must retain
	// pair-local guarded diagnostics until this execution proves them clean.
	node.JoinType = plan.Node_MARK
	node.OnList = node.OnList[1:]
	assertDependentAlgorithm(vm.LoopJoin)
	c.SetPreparedJoinDiagnosticFree(true)
	assertDependentAlgorithm(vm.HashJoin)
	c.SetPreparedJoinDiagnosticFree(false)
	assertDependentAlgorithm(vm.LoopJoin)
}

func TestHasSingleStageAggregate(t *testing.T) {
	agg := func(name string, id int64, config *plan.AggregateConfig) *plan.Node {
		return &plan.Node{AggList: []*plan.Expr{{
			Expr: &plan.Expr_F{F: &plan.Function{
				Func:      &plan.ObjectRef{ObjName: name, Obj: id},
				AggConfig: config,
			}},
		}}}
	}
	var none *plan.AggregateConfig
	ordered := testOrderedGroupConcatConfig()
	unordered := &plan.AggregateConfig{Kind: &plan.AggregateConfig_GroupConcat{
		GroupConcat: &plan.GroupConcatConfig{Separator: ","},
	}}

	// GROUP_CONCAT is single-stage only with an ORDER BY.
	require.True(t, hasSingleStageAggregate(agg("group_concat", aggexec.AggIdOfGroupConcat, ordered)))
	require.False(t, hasSingleStageAggregate(agg("group_concat", aggexec.AggIdOfGroupConcat, none)))
	require.False(t, hasSingleStageAggregate(agg("group_concat", aggexec.AggIdOfGroupConcat, unordered)))
	// Ordered-set aggregates always are, in their DISTINCT form too.
	for _, id := range []int64{
		aggexec.AggIdOfPercentileCont, aggexec.AggIdOfPercentileDisc,
		aggexec.AggIdOfQuantileExactWeighted,
	} {
		require.True(t, hasSingleStageAggregate(agg("", id, none)), "aggregate %d", id)
		require.True(t, hasSingleStageAggregate(
			agg("", int64(uint64(id)|function.Distinct), none)), "aggregate %d", id)
	}
	require.False(t, hasSingleStageAggregate(agg("sum", aggexec.AggIdOfSum, none)))
	// The id decides, not the name.
	require.False(t, hasSingleStageAggregate(agg("percentile_cont", aggexec.AggIdOfSum, none)))
	require.True(t, hasSingleStageAggregate(agg("sum", aggexec.AggIdOfPercentileCont, none)))
	// An aggregate without traits, such as a UDA, runs in one stage.
	require.True(t, hasSingleStageAggregate(agg("my_agg", 9999<<32, none)))
	require.False(t, hasSingleStageAggregate(nil))
	require.False(t, hasSingleStageAggregate(&plan.Node{AggList: []*plan.Expr{{}}}))
}

func TestCompileResetRejectsAPTopology(t *testing.T) {
	for _, execType := range []plan2.ExecType{plan2.ExecTypeAP_ONECN, plan2.ExecTypeAP_MULTICN} {
		t.Run(fmt.Sprint(execType), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			c := NewCompile("ingress:6001", "", "select 1", "", "", nil, proc, nil, false, nil, time.Now())
			t.Cleanup(c.Release)
			c.execType = execType
			board := proc.GetMessageBoard()
			// Reject before resetting shared process state, even if a caller
			// accidentally admits an AP compile into a prepared cache.
			require.ErrorIs(t, c.Reset(proc, time.Now(), nil, "execute s"), cantCompileForPrepareErr)
			require.Same(t, board, proc.GetMessageBoard())
			require.Equal(t, "select 1", c.sql)
		})
	}
}

func TestCompileClearResetsExecutionType(t *testing.T) {
	// Exercise the pool reset directly, independent of which object sync.Pool
	// would choose for the next allocation.
	c := &Compile{
		proc:                   testutil.NewProcess(t),
		execType:               plan2.ExecTypeAP_MULTICN,
		MessageBoard:           message.NewMessageBoard(),
		affectRows:             new(atomic.Uint64),
		prePipelineLockTableID: 42,
	}
	c.clear()
	require.True(t, c.IsTpQuery())
	require.Zero(t, c.prePipelineLockTableID, "pooled compiles must not retain a backfill lock request")
}

func TestCompileClearResetsSkipIndexTaskRegistration(t *testing.T) {
	// The ALTER COPY private replica create opts out of index task
	// registration on its executor Compile. Exercise the pool reset directly,
	// independent of which object sync.Pool would choose for the next
	// allocation: a released Compile must not hand that suppression to an
	// unrelated frontend statement.
	c := &Compile{
		proc:                      testutil.NewProcess(t),
		MessageBoard:              message.NewMessageBoard(),
		affectRows:                new(atomic.Uint64),
		skipIndexTaskRegistration: true,
	}
	c.clear()
	require.False(t, c.skipIndexTaskRegistration,
		"a pooled compile must not retain the private index-registration policy")
}

func TestCompilePoolHandoffClearsPrivateIndexRegistrationPolicy(t *testing.T) {
	// Reproduce the frontend ownership boundary: the private ALTER COPY
	// executor releases its Compile, then an ordinary frontend statement
	// allocates the next generation from the global reuse pool. Two layers
	// hold that boundary: Release runs clear() before sync.Pool.Put, and
	// NewCompile re-initializes the flag after sync.Pool.Get.
	//
	// sync.Pool's documented contract permits Put to discard values and Get
	// to return an unrelated object, and the race runtime drops Put values
	// deliberately (runtime_randn(4) in sync/pool.go), so pointer identity
	// between the released and the reallocated compile cannot be required.
	// The oracle is the policy of every object the public constructor
	// returns: each round seeds the pool with the exact leak payload and
	// asserts the ordinary registration policy on the constructed frontend
	// compile. A leak can only travel through a Put that the pool kept, and
	// every kept Put is a round whose frontend object is unconditionally
	// checked, so drops never mask a leaked policy. The deterministic
	// clear() reset layer stays covered, pool-free, by
	// TestCompileClearResetsSkipIndexTaskRegistration.
	oldProcs := goruntime.GOMAXPROCS(1)
	defer goruntime.GOMAXPROCS(oldProcs)
	oldPercent := godebug.SetGCPercent(-1)
	defer godebug.SetGCPercent(oldPercent)

	const handoffs = 16
	sameObject := 0
	for round := 0; round < handoffs; round++ {
		private := NewCompile("test", "test", "create table __mo_alter_copy_replica", "", "",
			nil, testutil.NewProcess(t), nil, false, nil, time.Now())
		// txnExecutor.Exec sets this for the private replica create's nested
		// compiler (sql_executor.go), which Release returns to the pool.
		private.skipIndexTaskRegistration = true
		private.Release()

		frontend := NewCompile("test", "test", "create table ordinary", "", "",
			nil, testutil.NewProcess(t), nil, false, nil, time.Now())
		require.False(t, frontend.skipIndexTaskRegistration,
			"round %d: a frontend compile must not inherit the private preparation policy", round)
		frontend.Release()
		if frontend == private {
			sameObject++
		}
	}
	// Informational only: the race runtime drops Put values purposefully, so
	// zero reuse observations is a legitimate outcome, never a failure.
	t.Logf("pool handed back the released compile in %d/%d rounds", sameObject, handoffs)
}

func TestCompileMongoDBQueryDiagnosticsAreRedacted(t *testing.T) {
	for _, sql := range []string{
		`select * from mongo_events where __mo_query = '{"filter":{"password":"super-secret-value"}}'`,
		`select * from mongo_events where __MO_QUERY = '{"pipeline":[{"$match":{"api_key":"super-secret-value"}}]}'`,
	} {
		t.Run(sql[:20], func(t *testing.T) {
			proc := testutil.NewProcess(t)
			ctrl := gomock.NewController(t)
			_, txnOp := newTestTxnClientAndOp(ctrl)
			proc.Base.TxnOperator = txnOp
			compile := NewCompile("test", "test", sql, "", "", nil, proc, nil, false, nil, time.Now())
			t.Cleanup(compile.Release)

			compile.SetOriginSQL(sql)
			for _, diagnostic := range []string{compile.sql, compile.originSQL} {
				require.Equal(t, "<redacted MongoDB __mo_query statement>", diagnostic)
				require.NotContains(t, diagnostic, "password")
				require.NotContains(t, diagnostic, "api_key")
				require.NotContains(t, diagnostic, "super-secret-value")
			}

			info, err := proc.BuildProcessInfo(compile.sql)
			require.NoError(t, err)
			diagnostic := info.String()
			require.Contains(t, diagnostic, "redacted MongoDB")
			require.NotContains(t, diagnostic, "password")
			require.NotContains(t, diagnostic, "api_key")
			require.NotContains(t, diagnostic, "super-secret-value")

			require.NoError(t, compile.Reset(proc, time.Now(), nil, sql))
			require.Equal(t, "<redacted MongoDB __mo_query statement>", compile.sql)
		})
	}
}

func TestScalarReaderLimitRequiresStorageQualification(t *testing.T) {
	key := plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0)
	param := &plan.IndexReaderParam{OrderBy: []*plan.OrderBySpec{{Expr: key}}, Limit: plan2.MakePlan2Uint64ConstExprWithType(3)}
	rowFilter := plan2.MakePlan2BoolConstExprWithType(true)
	source := &Source{IndexReaderParam: param, node: &plan.Node{FilterList: []*plan.Expr{rowFilter}}}
	require.Nil(t, source.readerIndexParam())
	source.FilterExpr = rowFilter
	require.Same(t, param, source.readerIndexParam())
	source.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{}}
	require.Nil(t, source.readerIndexParam())
}

func TestFilterScanStorageExprsExcludesVolatilePredicates(t *testing.T) {
	randFn, err := function.GetFunctionByName(context.Background(), "rand", nil)
	require.NoError(t, err)
	volatile := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{
		Obj: randFn.GetEncodedOverloadID(), ObjName: "rand",
	}}}}
	stable := plan2.MakePlan2Int64ConstExprWithType(1)

	filters := filterScanStorageExprs(nil, []*plan.Expr{stable, volatile}, false)
	require.Equal(t, []*plan.Expr{stable}, filters)
}

func TestAppendTemporalStorageHintsKeepsRowFilterIndependent(t *testing.T) {
	row := plan2.MakePlan2Int64ConstExprWithType(1)
	unrelated := plan2.MakePlan2Int64ConstExprWithType(2)
	helper := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{
		Obj: function.EncodeOverloadID(function.TEMPORAL_DATETIME_BOUND, 0), ObjName: "__mo_temporal_datetime_bound",
	}, Args: []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(false)}}}}
	helper.CandidateFilter = true
	unmarked := plan2.DeepCopyExpr(helper)
	unmarked.CandidateFilter = false
	storage := make([]*plan.Expr, 1, 2)
	storage[0] = row
	result := appendCandidateStorageHints(storage, []*plan.Expr{unrelated, unmarked, helper})
	require.Equal(t, []*plan.Expr{row, helper}, result)
	require.Nil(t, storage[:2][1])
	require.Equal(t, []*plan.Expr{row}, appendCandidateStorageHints(storage, nil))
	staticHint := plan2.MakePlan2Int64ConstExprWithType(3)
	staticHint.CandidateFilter = true
	require.Equal(t, []*plan.Expr{row, staticHint}, appendCandidateStorageHints(storage, []*plan.Expr{staticHint}),
		"a proved hint does not require a runtime-only function")
	copy := plan2.DeepCopyExpr(helper)
	copy.Selectivity = 0.25
	copy.Ndv = 17
	copy.GetF().Args[0].Selectivity = 0.7
	require.Equal(t, []*plan.Expr{row, copy}, appendCandidateStorageHints([]*plan.Expr{row, copy}, []*plan.Expr{helper}),
		"statistics differences must not forward the same candidate twice")
	different := plan2.DeepCopyExpr(helper)
	different.GetF().Args = []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)}
	require.Len(t, appendCandidateStorageHints([]*plan.Expr{row, different}, []*plan.Expr{helper}), 3,
		"different values must not be deduplicated")
}

func TestCompileRunPreservesBinaryPrepareParamAcrossRetries(t *testing.T) {
	for _, tc := range []struct {
		name     string
		borrowed bool
		cause    error
	}{
		{"ordinary_rc", false, moerr.NewTxnNeedRetryNoCtx()},
		{"borrowed_rc", true, moerr.NewTxnNeedRetryNoCtx()},
		{"borrowed_definition", true, moerr.NewTxnNeedRetryWithDefChangedNoCtx()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			borrowed := tc.borrowed
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.ApplySQLSelectLimit = true
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == plan2.SQLSelectLimitVariable {
					return ^uint64(0), nil
				}
				return "STRICT_TRANS_TABLES", nil
			})
			compilerCtx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
			compilerCtx.SetContext(ctx)
			stmts, err := mysql.Parse(ctx, "select ?", 1)
			require.NoError(t, err)
			query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], true, nil)
			require.NoError(t, err)
			pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}, IsPrepare: true}
			_, _, err = plan2.ResetPreparePlan(compilerCtx, pn)
			require.NoError(t, err)

			ctrl := gomock.NewController(t)
			txnCli, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
			proc.Base.TxnClient = txnCli
			proc.Base.TxnOperator = txnOp
			proc.SetIncrStatementDisabled(borrowed)
			rollbacks := 0
			txnOp.GetWorkspace().(*Ws).rollbackLastStatement = func(context.Context) error { rollbacks++; return nil }
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)

			want := []byte{'A', 'B', 0, 0}
			params := vector.NewVec(types.T_text.ToType(), proc.Mp())
			require.NoError(t, vector.AppendBytes(params, want, false, proc.Mp()))
			proc.SetOwnedPrepareParamsWithIsBin(params, []bool{true})

			evaluations := 0
			fill := func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
				if bat == nil {
					return nil
				}
				require.Len(t, bat.Vecs, 1)
				// Vectors carry no binary flag; the consumer derives it from the
				// final projection and the execution's parameter metadata.
				query := pn.GetQuery()
				isBin, err := colexec.ExprIsBinLiteral(proc, query.Nodes[query.Steps[query.MainOutputStep()]].ProjectList[0])
				require.NoError(t, err)
				require.True(t, isBin, "binary semantics were lost on evaluation %d", evaluations+1)
				require.Equal(t, want, bat.Vecs[0].GetBytesAt(0))
				evaluations++
				if evaluations <= 2 {
					return tc.cause
				}
				return nil
			}

			c := NewCompile("test", "test", "select ?", "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
			require.NoError(t, c.Compile(ctx, pn, fill))
			_, err = c.Run(0)
			if borrowed {
				require.ErrorIs(t, err, tc.cause, "borrowed execution must return the original retry error")
				require.Equal(t, 1, evaluations)
				require.Zero(t, rollbacks, "child retry must not roll back caller writes")
			} else {
				require.NoError(t, err)
				require.Equal(t, 3, evaluations)
				require.Equal(t, 2, c.retryTimes)
				require.Equal(t, 2, rollbacks)
			}
			if !borrowed {
				require.Zero(t, params.Length())
				require.Nil(t, params.GetData())
				require.Nil(t, params.GetArea())
			}
			c.Release()
			proc.Free()

		})
	}
}

func TestCompileRunPartialAnalysisPreparedReuse(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	compilerCtx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
	compilerCtx.SetContext(ctx)

	const sql = "select 1"
	stmts, err := mysql.Parse(ctx, sql, 1)
	require.NoError(t, err)
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
	c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	defer func() {
		c.FreeOperator()
		c.SetIsPrepare(false)
		c.Release()
	}()
	c.SetIsPrepare(true)

	var outputErr error
	fill := func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat != nil {
			return outputErr
		}
		return nil
	}
	require.NoError(t, c.Compile(ctx, pn, fill))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.NotNil(t, c.anal.GetPhyPlan())
	require.False(t, c.anal.GetPhyPlan().Partial.Interrupted)

	require.NoError(t, c.Reset(proc, time.Now(), fill, sql))
	aborted, cancel := context.WithCancel(ctx)
	cancel()
	proc.ReplaceTopCtx(aborted)
	_, err = c.Run(0)
	require.Error(t, err)
	require.Nil(t, c.anal.GetPartialExecutionQuery())
	require.False(t, c.anal.GetPhyPlan().Partial.Interrupted)
	require.Nil(t, c.anal.GetPhyPlan().Resource)

	proc.ReplaceTopCtx(ctx)
	require.NoError(t, c.Reset(proc, time.Now(), fill, sql))
	outputErr = moerr.NewInvalidInputNoCtx("test output failure")
	_, err = c.Run(0)
	require.ErrorIs(t, err, outputErr)
	partial, observed := c.anal.GetPhyPlan(), c.anal.GetPartialExecutionQuery()
	require.NotNil(t, observed)
	require.True(t, partial.Partial.Interrupted)
	require.Zero(t, partial.Partial.Attempt)
	require.NotEmpty(t, partial.LocalScope)
	require.True(t, slices.ContainsFunc(observed.Nodes, func(n *plan.Node) bool {
		return n.AnalyzeInfo != nil && n.AnalyzeInfo.OutputRows > 0
	}))

	outputErr = nil
	require.NoError(t, c.Reset(proc, time.Now(), fill, sql))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Nil(t, c.anal.GetPartialExecutionQuery())
	require.False(t, c.anal.GetPhyPlan().Partial.Interrupted)
	require.True(t, partial.Partial.Interrupted)
	require.True(t, slices.ContainsFunc(observed.Nodes, func(n *plan.Node) bool {
		return n.AnalyzeInfo != nil && n.AnalyzeInfo.OutputRows > 0
	}))
}

func TestOrderedBitmapReturnedBeforeRecompiling(t *testing.T) {
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), catalog.System_Account), 30*time.Second)
	defer cancel()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Base.TxnClient, proc.Base.TxnOperator = newTier2AutocommitRCTxn(t)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	g, err := process.MustNewExecutionResourceBudget(256<<20, 256<<20).OpenGeneration(1)
	require.NoError(t, err)
	defer g.Close()
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(g))
	compilerCtx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
	compilerCtx.SetContext(ctx)
	const sql = "select 1"
	stmts, err := mysql.Parse(ctx, sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	build := func() (*plan.Plan, error) {
		q, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
		return &plan.Plan{Plan: &plan.Plan_Query{Query: q}}, err
	}
	initial, err := build()
	require.NoError(t, err)
	c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	defer c.Release()
	attempts := 0
	require.NoError(t, c.Compile(ctx, initial, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat != nil {
			attempts++
			if attempts < 3 {
				return moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
		}
		return nil
	}))
	// Exercise the real retry boundary with a first-attempt domain. The
	// original Compile remains alive until after both recompilations.
	d, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 2, 2, 1e6)
	defer d.Close()
	d.PlanOrderedBitmap(d.OrderedBitmapCost(1, 4096, 10e6, 1000, false))
	c.localRuntimeDomains = append(c.localRuntimeDomains, d)
	c.SetBuildPlanFunc(func(context.Context) (*plan.Plan, error) {
		require.Positive(t, d.Snapshot().Ordered.Charge)
		require.Empty(t, c.localRuntimeDomains)
		require.Zero(t, g.Used())
		return build()
	})
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, 3, attempts)
}

func TestCompileRunPartialAnalysisRetryGeneration(t *testing.T) {
	for _, rebuildFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("rebuild fails=%t", rebuildFails), func(t *testing.T) {
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.Base.TxnClient, proc.Base.TxnOperator = newTier2AutocommitRCTxn(t)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			compilerCtx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
			compilerCtx.SetContext(ctx)
			const sql = "select 1"
			stmts, err := mysql.Parse(ctx, sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			optimizer := plan2.NewPrepareOptimizer(compilerCtx)
			initial, err := optimizer.Optimize(stmts[0], false, nil)
			require.NoError(t, err)

			c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
			defer c.Release()
			terminalErr := moerr.NewInvalidInputNoCtx("terminal retry error")
			var values []int64
			require.NoError(t, c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: initial}}, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
				if bat == nil {
					return nil
				}
				value := vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])[0]
				values = append(values, value)
				if value == 1 {
					return moerr.NewTxnNeedRetryWithDefChanged(ctx)
				}
				return terminalErr
			}))
			var rebuilt *plan.Query
			c.SetBuildPlanFunc(func(context.Context) (*plan.Plan, error) {
				if rebuildFails {
					return nil, terminalErr
				}
				fresh, err := mysql.Parse(ctx, "select 2", 1)
				if err != nil {
					return nil, err
				}
				defer fresh[0].Free()
				rebuilt, err = plan2.NewPrepareOptimizer(compilerCtx).Optimize(fresh[0], false, nil)
				return &plan.Plan{Plan: &plan.Plan_Query{Query: rebuilt}}, err
			})

			_, err = c.Run(0)
			require.ErrorIs(t, err, terminalErr)
			observed := c.anal.GetPartialExecutionQuery()
			if rebuildFails {
				require.Equal(t, []int64{1}, values)
				require.Nil(t, observed, "retry build failure has no current-generation operators")
				return
			}
			require.Equal(t, []int64{1, 2}, values)
			require.NotNil(t, observed)
			require.True(t, c.anal.GetPhyPlan().Partial.Interrupted)
			require.EqualValues(t, 1, c.anal.GetPhyPlan().Partial.Attempt)
			root := observed.Steps[0]
			require.Equal(t, rebuilt.Nodes[root].ProjectList, observed.Nodes[root].ProjectList)
			require.NotEqual(t, initial.Nodes[initial.Steps[0]].ProjectList, observed.Nodes[root].ProjectList)
			require.EqualValues(t, 1, observed.Nodes[root].GetAnalyzeInfo().GetOutputRows())
		})
	}
}

func TestSQLSelectLimitIsResolvedForEachExecution(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.ApplySQLSelectLimit = true
	t.Cleanup(func() {
		proc.Free()
	})
	limitValue := uint64(1)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == plan2.SQLSelectLimitVariable {
			return limitValue, nil
		}
		return "STRICT_TRANS_TABLES", nil
	})

	compilerCtx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
	compilerCtx.SetContext(ctx)
	const sql = "select 1 union all select 2"
	stmts, err := mysql.Parse(ctx, sql, 1)
	require.NoError(t, err)
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}

	ctrl := gomock.NewController(t)
	txnCli, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	rows := 0
	fill := func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat != nil {
			rows += bat.RowCount()
		}
		return nil
	}
	c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	t.Cleanup(c.Release)
	c.SetIsPrepare(true)
	require.NoError(t, c.Compile(ctx, pn, fill))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, 1, rows)

	limitValue = 0
	rows = 0
	require.NoError(t, c.Reset(proc, time.Now(), fill, sql))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Zero(t, rows)

	// The same cached Compile must follow the current statement owner after
	// Reset, rather than retain a policy chosen when it was first constructed.
	limitValue = 1
	rows = 0
	rollbacks := 0
	txnOp.GetWorkspace().(*Ws).rollbackLastStatement = func(context.Context) error { rollbacks++; return nil }
	cause := moerr.NewTxnNeedRetryNoCtx()
	proc.SetIncrStatementDisabled(true)
	fill = func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat != nil {
			rows += bat.RowCount()
			return cause
		}
		return nil
	}
	require.NoError(t, c.Reset(proc, time.Now(), fill, sql))
	_, err = c.Run(0)
	require.ErrorIs(t, err, cause)
	require.Equal(t, 1, rows)
	require.Zero(t, rollbacks)

	proc.SetIncrStatementDisabled(false)
	rows = 0
	fill = func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat != nil {
			rows += bat.RowCount()
			if rows == 1 {
				return cause
			}
		}
		return nil
	}
	require.NoError(t, c.Reset(proc, time.Now(), fill, sql))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, 2, rows)
	require.Equal(t, 1, rollbacks)

}

func TestSQLSelectLimitOperatorSelection(t *testing.T) {
	resolverErr := errors.New("sql_select_limit resolver failed")
	tests := []struct {
		name       string
		limit      uint64
		resolveErr error
		isPrepare  bool
		wantLimit  bool
	}{
		{name: "ordinary default is a no-op", limit: ^uint64(0), wantLimit: false},
		{name: "ordinary finite value is enforced", limit: 1, wantLimit: true},
		{name: "prepared default remains dynamic", limit: ^uint64(0), isPrepare: true, wantLimit: true},
		{name: "resolver error fails compilation", resolveErr: resolverErr},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.ApplySQLSelectLimit = true
			t.Cleanup(func() {
				proc.Free()
			})
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == plan2.SQLSelectLimitVariable {
					return tc.limit, tc.resolveErr
				}
				return "STRICT_TRANS_TABLES", nil
			})

			compilerCtx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
			compilerCtx.SetContext(ctx)
			const sql = "select 1 union all select 2"
			stmts, err := mysql.Parse(ctx, sql, 1)
			require.NoError(t, err)
			query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
			require.NoError(t, err)
			pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}

			ctrl := gomock.NewController(t)
			txnCli, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
			proc.Base.TxnClient = txnCli
			proc.Base.TxnOperator = txnOp
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)

			c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
			t.Cleanup(c.Release)
			c.SetIsPrepare(tc.isPrepare)
			err = c.Compile(ctx, pn, func(*batch.Batch, *perfcounter.CounterSet) error {
				return nil
			})
			if tc.resolveErr != nil {
				require.ErrorIs(t, err, tc.resolveErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantLimit, compiledScopesContainOperator(c.scopes, vm.Limit))
		})
	}
}

func TestSQLSelectLimitIsResolvedForEachCachedPlanReuse(t *testing.T) {
	tests := []struct {
		name   string
		limits []uint64
	}{
		{name: "finite to finite", limits: []uint64{2, 4}},
		{name: "unlimited to finite", limits: []uint64{^uint64(0), 3}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.ApplySQLSelectLimit = true
			limitIndex := 0
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == plan2.SQLSelectLimitVariable {
					return tc.limits[limitIndex], nil
				}
				return "STRICT_TRANS_TABLES", nil
			})
			t.Cleanup(proc.Free)

			query := &plan.Query{
				StmtType:            plan.Query_SELECT,
				ApplySqlSelectLimit: true,
				Steps:               []int32{0},
				Nodes:               []*plan.Node{{NodeId: 0, NodeType: plan.Node_PROJECT}},
			}
			queryPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
			compiler := &Compile{proc: proc}

			for i, want := range tc.limits {
				limitIndex = i
				materialization, err := compiler.materializeSQLSelectLimit(queryPlan)
				require.NoError(t, err)
				require.False(t, query.ApplySqlSelectLimit)
				if want == ^uint64(0) {
					require.Nil(t, query.Nodes[0].Limit)
				} else {
					require.Equal(t, want, query.Nodes[0].Limit.GetLit().GetU64Val())
				}
				materialization.restore()
				require.True(t, query.ApplySqlSelectLimit)
				require.Nil(t, query.Nodes[0].Limit)
			}
		})
	}
}

type sqlSelectLimitReleaseOperator struct {
	*colexec.MockOperator
	released bool
}

func (op *sqlSelectLimitReleaseOperator) Release() {
	op.released = true
}

func TestSQLSelectLimitResolverFailureReleasesCompileStepsTree(t *testing.T) {
	resolverErr := errors.New("sql_select_limit resolver failed")
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.ApplySQLSelectLimit = true
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == plan2.SQLSelectLimitVariable {
			return nil, resolverErr
		}
		return "STRICT_TRANS_TABLES", nil
	})
	t.Cleanup(proc.Free)

	c := &Compile{
		proc: proc, anal: &AnalyzeModule{}, ncpu: 1,
		execType: plan2.ExecTypeAP_ONECN,
	}
	owners := []*sqlSelectLimitReleaseOperator{
		{MockOperator: colexec.NewMockOperator()},
		{MockOperator: colexec.NewMockOperator()},
	}
	scopes := make([]*Scope, len(owners))
	for i, owner := range owners {
		scope := newScope(Normal)
		scope.NodeInfo.Mcpu = 1
		scope.Proc = proc.NewNoContextChildProc(0)
		scope.RootOp = owner
		scopes[i] = scope
	}

	qry := &plan.Query{
		StmtType:            plan.Query_SELECT,
		ApplySqlSelectLimit: true,
		Steps:               []int32{0},
		Nodes:               []*plan.Node{{NodeId: 0, NodeType: plan.Node_PROJECT}},
	}
	compiled, err := c.compileSteps(qry, scopes, 0)
	require.ErrorIs(t, err, resolverErr)
	require.Nil(t, compiled)
	for _, owner := range owners {
		require.True(t, owner.released)
	}
}

func TestCompileStepsDoesNotGiveOutputAdaptiveRetryOwnership(t *testing.T) {
	c := NewMockCompile(t)
	c.anal = &AnalyzeModule{}
	input := newScope(Normal)
	input.NodeInfo.Mcpu = 1
	input.Proc = c.proc.NewNoContextChildProc(0)
	input.setRootOperator(projection.NewArgument())
	qry := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeId:     0,
			NodeType:   plan.Node_SORT,
			RankOption: &plan.RankOption{Mode: "auto"},
		}},
	}
	compiled, err := c.compileSteps(qry, []*Scope{input}, 0)
	require.NoError(t, err)
	require.Len(t, compiled, 1)
	_, ok := compiled[0].RootOp.(*output.Output)
	require.True(t, ok)
}

func TestCompileStepsKeepsOutputOnCurrentCNForSingleRemoteScope(t *testing.T) {
	c := NewMockCompile(t)
	c.addr = "local-cn:6001"
	c.execType = plan2.ExecTypeAP_ONECN
	c.anal = &AnalyzeModule{}

	remote := newScope(Remote)
	remote.NodeInfo = engine.Node{Addr: "remote-cn:6001", Mcpu: 1}
	remote.Proc = c.proc.NewNoContextChildProc(0)
	remote.setRootOperator(projection.NewArgument())

	qry := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeId:   0,
			NodeType: plan.Node_PROJECT,
		}},
	}
	compiled, err := c.compileSteps(qry, []*Scope{remote}, 0)
	require.NoError(t, err)
	require.Len(t, compiled, 1)
	t.Cleanup(func() { ReleaseScopes(compiled) })

	resultScope := compiled[0]
	require.Equal(t, Merge, resultScope.Magic)
	require.Equal(t, c.addr, resultScope.NodeInfo.Addr)
	require.Equal(t, vm.Output, resultScope.RootOp.OpType())
	require.Equal(t, vm.Merge, resultScope.RootOp.GetOperatorBase().GetChildren(0).OpType())
	require.Len(t, resultScope.PreScopes, 1)

	remote = resultScope.PreScopes[0]
	require.Equal(t, Remote, remote.Magic)
	require.Equal(t, vm.Connector, remote.RootOp.OpType())
	require.Equal(t, vm.Projection, remote.RootOp.GetOperatorBase().GetChildren(0).OpType())

	encodedScope, withoutOutput := getScopeForRemoteRunEncoding(remote)
	require.False(t, withoutOutput)
	require.Equal(t, vm.Projection, encodedScope.RootOp.OpType())
	_, err = encodeScope(encodedScope)
	require.NoError(t, err)
}

func TestCompileStepsReusesSingleScopeExecutingOnCurrentCNForOutput(t *testing.T) {
	c := NewMockCompile(t)
	c.addr = "local-cn:6001"
	c.execType = plan2.ExecTypeAP_ONECN
	c.anal = &AnalyzeModule{}

	local := newScope(Remote)
	local.NodeInfo = engine.Node{Addr: c.addr, Mcpu: 1}
	local.Proc = c.proc.NewNoContextChildProc(0)
	local.setRootOperator(projection.NewArgument())

	qry := &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{{
			NodeId:   0,
			NodeType: plan.Node_PROJECT,
		}},
	}
	compiled, err := c.compileSteps(qry, []*Scope{local}, 0)
	require.NoError(t, err)
	require.Len(t, compiled, 1)
	t.Cleanup(func() { ReleaseScopes(compiled) })

	require.Same(t, local, compiled[0])
	require.Empty(t, compiled[0].PreScopes)
	require.Equal(t, vm.Output, compiled[0].RootOp.OpType())
	require.Equal(t, vm.Projection, compiled[0].RootOp.GetOperatorBase().GetChildren(0).OpType())
}

func TestSQLCalcFoundRowsOwnsPreparedSQLSelectLimit(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	proc := c.proc
	proc.Base.SessionInfo.ApplySQLSelectLimit = true
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == plan2.SQLSelectLimitVariable {
			return uint64(1), nil
		}
		return nil, nil
	})
	c.stmt = sqlCalcFoundRowsTestStatement()
	c.isPrepare = true
	input := newLazyUnionAllLeaf(c, nil)
	nestedLimit := &plan.Node{
		NodeId:   1,
		NodeType: plan.Node_PROJECT,
		Limit:    plan2.MakePlan2Uint64ConstExprWithType(5),
	}
	query := &plan.Query{
		StmtType:            plan.Query_SELECT,
		ApplySqlSelectLimit: true,
		Steps:               []int32{0},
		Nodes: []*plan.Node{
			{NodeId: 0, NodeType: plan.Node_PROJECT, Children: []int32{1}},
			nestedLimit,
		},
	}
	// The nested LIMIT must not block the dynamic top-level sql_select_limit
	// added below for each prepared execution.
	c.foundRowsOwnerNode = c.selectFoundRowsOwnerNode(query)
	require.Nil(t, c.foundRowsOwnerNode)

	result, err := c.compileSteps(query, []*Scope{input}, 0)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.NotNil(t, c.foundRowsOwnerNode)

	foundOwner := false
	require.NoError(t, vm.HandleAllOp(result[0].RootOp, func(_ vm.Operator, op vm.Operator) error {
		if limitArg, ok := op.(*limitop.Limit); ok && limitArg.IsFoundRowsOwner() {
			foundOwner = true
		}
		return nil
	}))
	require.True(t, foundOwner)
	require.NotSame(t, nestedLimit, c.foundRowsOwnerNode)
	freeLazyUnionAllTestScope(c, result[0])
}

func TestPreparedSQLSelectLimitDrainsAboveFoundRowsOffsetOwner(t *testing.T) {
	c := newLazyUnionAllTestCompile(t)
	proc := c.proc
	proc.Base.SessionInfo.ApplySQLSelectLimit = true
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == plan2.SQLSelectLimitVariable {
			return uint64(1), nil
		}
		return nil, nil
	})

	stmts, err := mysql.Parse(proc.Ctx,
		"select sql_calc_found_rows id from t order by id offset 2", 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	c.stmt = stmts[0]
	c.isPrepare = true

	offsetNode := &plan.Node{
		NodeId:   0,
		NodeType: plan.Node_SORT,
		Offset:   plan2.MakePlan2Uint64ConstExprWithType(2),
	}
	query := &plan.Query{
		StmtType:            plan.Query_SELECT,
		ApplySqlSelectLimit: true,
		Steps:               []int32{0},
		Nodes:               []*plan.Node{offsetNode},
	}
	c.foundRowsOwnerNode = c.selectFoundRowsOwnerNode(query)
	require.Same(t, offsetNode, c.foundRowsOwnerNode)

	input := newLazyUnionAllLeaf(c, nil)
	withOffset := c.compileOffset(offsetNode, []*Scope{input})
	result, err := c.compileSteps(query, withOffset, 0)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Same(t, offsetNode, c.foundRowsOwnerNode)

	var dynamicLimit *limitop.Limit
	var countingOffset *offsetop.Offset
	var inspectScopes func([]*Scope)
	inspectScopes = func(scopes []*Scope) {
		for _, scope := range scopes {
			_ = vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
				switch arg := op.(type) {
				case *limitop.Limit:
					dynamicLimit = arg
				case *offsetop.Offset:
					countingOffset = arg
				}
				return nil
			})
			inspectScopes(scope.PreScopes)
		}
	}
	inspectScopes(result)

	require.NotNil(t, dynamicLimit)
	require.False(t, dynamicLimit.IsFoundRowsOwner())
	require.True(t, dynamicLimit.DrainsForFoundRows())
	require.NotNil(t, countingOffset)
	require.True(t, countingOffset.IsFoundRowsOwner())

	freeLazyUnionAllTestScope(c, result[0])
}

func compiledScopesContainOperator(scopes []*Scope, opType vm.OpType) bool {
	for _, scope := range scopes {
		found := false
		_ = vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
			found = found || op.OpType() == opType
			return nil
		})
		if found || compiledScopesContainOperator(scope.PreScopes, opType) {
			return true
		}
	}
	return false
}

type retryRecordingResultSink struct {
	events          []string
	rows            map[uint64]int
	proc            *process.Process
	warningsOnWrite bool
}

type generationCheckingResultSink struct {
	activeGeneration uint64
	events           []string
}

func (s *generationCheckingResultSink) BeginAttempt(_ context.Context, generation uint64, _ *process.Process) error {
	s.activeGeneration = generation
	s.events = append(s.events, fmt.Sprintf("begin:%d", generation))
	return nil
}

func (s *generationCheckingResultSink) Write(generation uint64, bat *batch.Batch, _ *perfcounter.CounterSet) error {
	if bat == nil {
		return nil
	}
	s.events = append(s.events, fmt.Sprintf("write:%d", generation))
	if generation != s.activeGeneration {
		return moerr.NewInternalErrorNoCtx(fmt.Sprintf("result sink generation mismatch: active=%d write=%d", s.activeGeneration, generation))
	}
	return nil
}

func (s *generationCheckingResultSink) SealAttempt(generation uint64) error {
	s.events = append(s.events, fmt.Sprintf("seal:%d", generation))
	return nil
}

func (s *generationCheckingResultSink) AbortAttempt(generation uint64, _ error) error {
	s.events = append(s.events, fmt.Sprintf("abort:%d", generation))
	return nil
}

func (s *retryRecordingResultSink) BeginAttempt(_ context.Context, generation uint64, proc *process.Process) error {
	s.events = append(s.events, fmt.Sprintf("begin:%d", generation))
	s.proc = proc
	if s.rows == nil {
		s.rows = make(map[uint64]int)
	}
	return nil
}

func (s *retryRecordingResultSink) Write(generation uint64, bat *batch.Batch, _ *perfcounter.CounterSet) error {
	if bat == nil {
		return nil
	}
	s.events = append(s.events, fmt.Sprintf("write:%d", generation))
	s.rows[generation] += bat.RowCount()
	if s.warningsOnWrite {
		// Model a warning-producing operator completing before a downstream
		// consumer asks Compile.Run to retry the execution generation.
		process.AppendWarningBatch(s.proc, 1, []uint16{1062}, []string{"duplicate"})
	}
	if generation < 2 {
		return moerr.NewTxnNeedRetryNoCtx()
	}
	return nil
}

func (s *retryRecordingResultSink) SealAttempt(generation uint64) error {
	s.events = append(s.events, fmt.Sprintf("seal:%d", generation))
	return nil
}

func (s *retryRecordingResultSink) AbortAttempt(generation uint64, _ error) error {
	s.events = append(s.events, fmt.Sprintf("abort:%d", generation))
	delete(s.rows, generation)
	return nil
}

func TestResultWriterCapturesExecutionGeneration(t *testing.T) {
	sink := &retryRecordingResultSink{rows: make(map[uint64]int)}
	c := &Compile{resultSink: sink, executionGeneration: 3}
	writer := c.resultWriter()
	c.executionGeneration = 4
	require.NoError(t, writer(batch.EmptyBatch, nil))
	require.Equal(t, []string{"write:3"}, sink.events)
}

func TestCompileResultSinkDiscardsRetriedGenerations(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == plan2.SQLSelectLimitVariable {
			return ^uint64(0), nil
		}
		return "STRICT_TRANS_TABLES", nil
	})
	compilerCtx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, "select 1", 1)
	require.NoError(t, err)
	query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}

	ctrl := gomock.NewController(t)
	txnCli, txnOp := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	c := NewCompile("test", "test", "select 1", "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	require.NoError(t, c.Compile(ctx, pn, func(*batch.Batch, *perfcounter.CounterSet) error {
		return errors.New("streaming callback must not be used when ResultSink is installed")
	}))
	proc.Session = &remoteWarningCollector{}
	sink := &retryRecordingResultSink{warningsOnWrite: true}
	c.SetResultSink(sink)
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, []string{
		"begin:0", "write:0", "abort:0",
		"begin:1", "write:1", "abort:1",
		"begin:2", "write:2", "seal:2",
	}, sink.events)
	require.Equal(t, map[uint64]int{2: 1}, sink.rows)
	require.Equal(t, uint64(2), c.executionGeneration)
	warningCount, warningDiagnostics := proc.Session.(*remoteWarningCollector).SnapshotWarnings()
	require.Equal(t, uint64(1), warningCount, "failed retry generations must not publish warnings")
	require.Equal(t, []remoteWarningDiagnostic{{Code: 1062, Message: "duplicate"}}, warningDiagnostics)

	// Compile.Reset is the prepared-statement reuse boundary. The next execution
	// must rebuild its output callback for generation zero even when the previous
	// execution succeeded after retries on a later generation.
	nextSink := &generationCheckingResultSink{}
	c.SetResultSink(nextSink)
	require.NoError(t, c.Reset(proc, time.Now(), func(*batch.Batch, *perfcounter.CounterSet) error {
		return errors.New("streaming callback must not be used when ResultSink is installed")
	}, "select 1"))
	_, err = c.Run(0)
	require.NoError(t, err)
	require.Equal(t, []string{"begin:0", "write:0", "seal:0"}, nextSink.events)

	c.Release()
	proc.Free()
}

func TestApplyExecutorLockWaitTimeout(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	proc := process.NewTopProcess(
		context.Background(),
		mpool.MustNewZero(),
		nil,
		txnOp,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil)

	applyExecutorLockWaitTimeout(proc, executor.Options{}.WithLockWaitTimeout(1500*time.Millisecond))
	require.Equal(t, int64(2), proc.Base.SessionInfo.LockWaitTimeout)
	require.True(t, proc.Base.SessionInfo.LockWaitTimeoutSet)

	clearOpts := executor.Options{}.WithTxn(txnOp).WithLockWaitTimeout(0)
	require.True(t, clearOpts.HasExistsTxn())
	applyExecutorLockWaitTimeout(proc, clearOpts)
	require.Zero(t, proc.Base.SessionInfo.LockWaitTimeout)
	require.True(t, proc.Base.SessionInfo.LockWaitTimeoutSet,
		"an explicit zero must be distinguishable from an absent override")
}

type Ws struct {
	rollbackLastStatement func(context.Context) error
	advanceSnapshot       func(context.Context, timestamp.Timestamp) error
}

func (w *Ws) SetCloneTxn(snapshot int64) {}

func (w *Ws) SetCCPRTxn() {}

func (w *Ws) IsCCPRTxn() bool { return false }

func (w *Ws) SetCCPRTaskID(taskID string) {}

func (w *Ws) GetCCPRTaskID() string { return "" }

func (w *Ws) SetSyncProtectionJobID(jobID string) {}

func (w *Ws) GetSyncProtectionJobID() string { return "" }

func (w *Ws) Readonly() bool {
	return false
}

func (w *Ws) Snapshot() bool {
	return false
}

func (w *Ws) IncrStatementID(ctx context.Context, commit bool) error {
	return nil
}

func (w *Ws) AdvanceSnapshot(ctx context.Context, ts timestamp.Timestamp) error {
	if w.advanceSnapshot != nil {
		return w.advanceSnapshot(ctx, ts)
	}
	return nil
}

func (w *Ws) RollbackLastStatement(ctx context.Context) error {
	if w.rollbackLastStatement != nil {
		return w.rollbackLastStatement(ctx)
	}
	return nil
}

func (w *Ws) Commit(ctx context.Context) ([]txn.TxnRequest, error) {
	return nil, nil
}

func (w *Ws) FinalizeCommit(ctx context.Context) {
}

func (w *Ws) FinalizeCommitWithUnknownResult(ctx context.Context) {
}

func (w *Ws) Rollback(ctx context.Context) error {
	return nil
}

func (w *Ws) UpdateSnapshotWriteOffset() {
}

func (w *Ws) GetSnapshotWriteOffset() int {
	return 0
}

func (w *Ws) WriteOffset() uint64 {
	return 0
}

func (w *Ws) Adjust(_ uint64) error {
	return nil
}

func (w *Ws) StartStatement()     {}
func (w *Ws) EndStatement()       {}
func (w *Ws) IncrSQLCount()       {}
func (w *Ws) GetSQLCount() uint64 { return 0 }

func (w *Ws) CloneSnapshotWS() client.Workspace {
	return nil
}

func (w *Ws) BindTxnOp(op client.TxnOperator) {
}

func (w *Ws) SetHaveDDL(flag bool) {
}

func (w *Ws) GetHaveDDL() bool {
	return false
}

func (w *Ws) PPString() string {
	return ""
}

func NewMockCompile(t testing.TB) *Compile {
	return &Compile{
		proc: testutil.NewProcess(t),
		ncpu: system.GoMaxProcs(),
	}
}

func TestShouldPrePipelineLockTable(t *testing.T) {
	c := NewMockCompile(t)
	target := &plan.LockTarget{LockTable: true}

	c.pn = &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{StmtType: plan.Query_INSERT},
		},
	}
	require.False(t, c.shouldPrePipelineLockTable(target))
	require.True(t, target.LockTableAtTheEnd)

	target = &plan.LockTarget{LockTable: true}
	c.pn = &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{StmtType: plan.Query_INSERT, LoadTag: true},
		},
	}
	require.True(t, c.shouldPrePipelineLockTable(target))
	require.False(t, target.LockTableAtTheEnd)

	target = &plan.LockTarget{LockTable: true}
	c.pn = &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{StmtType: plan.Query_UPDATE},
		},
	}
	require.True(t, c.shouldPrePipelineLockTable(target))
	require.False(t, target.LockTableAtTheEnd)

	target = &plan.LockTarget{LockTable: true}
	c.pn = &plan.Plan{}
	require.True(t, c.shouldPrePipelineLockTable(target))
	require.False(t, target.LockTableAtTheEnd)

	target = &plan.LockTarget{LockTable: false, LockTableAtTheEnd: true}
	require.False(t, c.shouldPrePipelineLockTable(target))
	require.False(t, target.LockTableAtTheEnd)
}

func TestCompileLockCandidateLoadKeepsCanonicalTableTarget(t *testing.T) {
	c := NewMockCompile(t)
	c.pn = &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{StmtType: plan.Query_INSERT, LoadTag: true},
		},
	}
	c.lockTables = make(map[uint64]*plan.LockTarget)
	c.loadUniqueIndexPromotion = &loadUniqueIndexPromotionState{
		phase: loadUniqueIndexPromotionEligible,
	}
	target := &plan.LockTarget{
		TableId:   42,
		LockTable: true,
	}
	node := &plan.Node{LockTargets: []*plan.LockTarget{target}}
	scopes := []*Scope{{}}

	got, err := c.compileLock(node, scopes)
	require.NoError(t, err)
	require.Equal(t, scopes, got)
	require.Equal(t, []*plan.LockTarget{target}, node.LockTargets,
		"physical compilation must not mutate the canonical plan")
	require.NotSame(t, target, c.lockTables[target.TableId])
	require.False(t, c.lockTables[target.TableId].LockTableAtTheEnd)
	require.False(t, target.LockTableAtTheEnd,
		"physical annotations must stay on the compiler-local copy")
}

func TestCompileLockNonCandidatePreservesExactMainMutation(t *testing.T) {
	c := NewMockCompile(t)
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_INSERT,
		LoadTag:  true,
	}}}
	c.lockTables = make(map[uint64]*plan.LockTarget)
	target := &plan.LockTarget{TableId: 42, LockTable: true}
	node := &plan.Node{LockTargets: []*plan.LockTarget{target}}

	got, err := c.compileLock(node, []*Scope{{}})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Empty(t, node.LockTargets)
	require.Same(t, target, c.lockTables[target.TableId])
}

func TestCompileLockPreservesExclusiveLockOverSharedTableLock(t *testing.T) {
	t.Run("shared_table_lock_does_not_drop_exclusive_row_lock", func(t *testing.T) {
		c := newPrePipelineLockTestCompile(t, plan.Query_DELETE)
		sharedTbl := &plan.LockTarget{
			TableId: 99, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Shared, LockTable: true,
		}
		exclRow := &plan.LockTarget{
			TableId: 99, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Exclusive, LockTable: false,
		}
		sharedRow := &plan.LockTarget{
			TableId: 99, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Shared, LockTable: false,
		}
		// Compile shared table lock first (mirrors reverse-step compilation where
		// a later FK check step compiles before the root DELETE lock step).
		tblNode := &plan.Node{LockTargets: []*plan.LockTarget{sharedTbl}}
		_, err := c.compileLock(tblNode, []*Scope{{}})
		require.NoError(t, err)
		require.Equal(t, []*plan.LockTarget{sharedTbl}, tblNode.LockTargets,
			"canonical shared table-lock target must not be stripped from the logical plan")
		require.Equal(t, lockpb.LockMode_Shared, c.lockTables[99].Mode)
		require.NotSame(t, sharedTbl, c.lockTables[99])

		// Exclusive row lock on the same table MUST be preserved in the compiled
		// LockOp, while a compatible Shared row lock is covered and omitted;
		// canonical rowNode.LockTargets stays immutable for retry recompilation.
		rowScope := newScope(Normal)
		rowScope.Proc = c.proc
		rowScope.setRootOperator(colexec.NewMockOperator())
		t.Cleanup(func() {
			rowScope.FreeOperator(c)
			rowScope.release()
		})
		rowNode := &plan.Node{LockTargets: []*plan.LockTarget{exclRow, sharedRow}}
		got, err := c.compileLock(rowNode, []*Scope{rowScope})
		require.NoError(t, err)
		require.Len(t, rowNode.LockTargets, 2, "canonical row targets must remain immutable")
		lockOp, ok := got[0].RootOp.(*lockop.LockOp)
		require.True(t, ok, "expected compiled LockOp for uncovered Exclusive row lock")
		compiledTargets := lockOp.CopyToPipelineTarget()
		require.Len(t, compiledTargets, 1)
		require.Equal(t, uint64(99), compiledTargets[0].TableId)
		require.Equal(t, lockpb.LockMode_Exclusive, compiledTargets[0].Mode)
		require.False(t, compiledTargets[0].LockTable)
	})

	t.Run("table_lock_merge_keeps_stronger_exclusive_mode_in_both_orders", func(t *testing.T) {
		for _, exclFirst := range []bool{true, false} {
			c := newPrePipelineLockTestCompile(t, plan.Query_DELETE)
			c.pn.GetQuery().HasForeignKeyAction = true
			sharedTbl := &plan.LockTarget{
				TableId: 100, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
				Mode: lockpb.LockMode_Shared, LockTable: true,
			}
			exclTbl := &plan.LockTarget{
				TableId: 100, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
				Mode: lockpb.LockMode_Exclusive, LockTable: true,
			}
			first, second := sharedTbl, exclTbl
			if exclFirst {
				first, second = exclTbl, sharedTbl
			}
			firstNode := &plan.Node{LockTargets: []*plan.LockTarget{first}}
			secondNode := &plan.Node{LockTargets: []*plan.LockTarget{second}}
			_, err := c.compileLock(firstNode, []*Scope{{}})
			require.NoError(t, err)
			_, err = c.compileLock(secondNode, []*Scope{{}})
			require.NoError(t, err)
			require.Equal(t, lockpb.LockMode_Exclusive, c.lockTables[100].Mode)
			require.Len(t, firstNode.LockTargets, 1)
			require.Len(t, secondNode.LockTargets, 1)

			// Once Exclusive table lock is recorded, both Shared and Exclusive row locks are covered.
			rowScope := newScope(Normal)
			rowScope.Proc = c.proc
			mockOp := colexec.NewMockOperator()
			rowScope.setRootOperator(mockOp)
			t.Cleanup(func() {
				rowScope.FreeOperator(c)
				rowScope.release()
			})
			rowNode := &plan.Node{LockTargets: []*plan.LockTarget{
				{TableId: 100, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)}, Mode: lockpb.LockMode_Exclusive},
				{TableId: 100, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)}, Mode: lockpb.LockMode_Shared},
			}}
			got, err := c.compileLock(rowNode, []*Scope{rowScope})
			require.NoError(t, err)
			require.Len(t, rowNode.LockTargets, 2, "canonical row targets must remain immutable")
			require.Same(t, mockOp, got[0].RootOp, "Exclusive table lock must cover all row locks without adding a LockOp")
		}
	})

	t.Run("ordinary_retry_recompilation_retains_all_pre_pipeline_table_locks", func(t *testing.T) {
		q1Tbl := &plan.LockTarget{
			TableId: 101, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Shared, LockTable: true,
		}
		q2Tbl := &plan.LockTarget{
			TableId: 102, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Shared, LockTable: true,
		}
		pExclRow := &plan.LockTarget{
			TableId: 101, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Exclusive, LockTable: false,
		}
		q1Node := &plan.Node{LockTargets: []*plan.LockTarget{q1Tbl}}
		q2Node := &plan.Node{LockTargets: []*plan.LockTarget{q2Tbl}}
		pRowNode := &plan.Node{LockTargets: []*plan.LockTarget{pExclRow}}

		// Compile the exact same canonical nodes across two independent Compile
		// instances, mirroring an ordinary RC retry (defChanged=false) where
		// attempt 1 hit a conflict on q1 before acquiring q2.
		for attempt := 0; attempt < 2; attempt++ {
			c := newPrePipelineLockTestCompile(t, plan.Query_DELETE)
			c.pn.GetQuery().HasForeignKeyAction = true
			_, err := c.compileLock(q1Node, []*Scope{{}})
			require.NoError(t, err)
			_, err = c.compileLock(q2Node, []*Scope{{}})
			require.NoError(t, err)
			require.Contains(t, c.lockTables, uint64(101), "attempt %d missing q1 table lock", attempt)
			require.Contains(t, c.lockTables, uint64(102), "attempt %d missing q2 table lock", attempt)
			require.Equal(t, lockpb.LockMode_Shared, c.lockTables[101].Mode)
			require.Equal(t, lockpb.LockMode_Shared, c.lockTables[102].Mode)

			rowScope := newScope(Normal)
			rowScope.Proc = c.proc
			rowScope.setRootOperator(colexec.NewMockOperator())
			t.Cleanup(func() {
				rowScope.FreeOperator(c)
				rowScope.release()
			})
			got, err := c.compileLock(pRowNode, []*Scope{rowScope})
			require.NoError(t, err)
			lockOp, ok := got[0].RootOp.(*lockop.LockOp)
			require.True(t, ok, "attempt %d must preserve Exclusive row lock on table 101", attempt)
			compiledTargets := lockOp.CopyToPipelineTarget()
			require.Len(t, compiledTargets, 1)
			require.Equal(t, uint64(101), compiledTargets[0].TableId)
			require.Equal(t, lockpb.LockMode_Exclusive, compiledTargets[0].Mode)
		}
	})

	t.Run("def_changed_retry_uses_rebuilt_plan_physical_table_ids", func(t *testing.T) {
		oldQ1 := &plan.Node{LockTargets: []*plan.LockTarget{{
			TableId: 101, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Shared, LockTable: true,
		}}}
		c1 := newPrePipelineLockTestCompile(t, plan.Query_DELETE)
		c1.pn.GetQuery().HasForeignKeyAction = true
		_, err := c1.compileLock(oldQ1, []*Scope{{}})
		require.NoError(t, err)
		require.Contains(t, c1.lockTables, uint64(101))

		// Definition-change retry rebuilds the plan with new physical TableIDs.
		newQ1 := &plan.Node{LockTargets: []*plan.LockTarget{{
			TableId: 201, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Shared, LockTable: true,
		}}}
		newQ2 := &plan.Node{LockTargets: []*plan.LockTarget{{
			TableId: 202, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
			Mode: lockpb.LockMode_Shared, LockTable: true,
		}}}
		c2 := newPrePipelineLockTestCompile(t, plan.Query_DELETE)
		c2.pn.GetQuery().HasForeignKeyAction = true
		_, err = c2.compileLock(newQ1, []*Scope{{}})
		require.NoError(t, err)
		_, err = c2.compileLock(newQ2, []*Scope{{}})
		require.NoError(t, err)
		require.NotContains(t, c2.lockTables, uint64(101), "stale TableID from prior generation must not leak")
		require.Contains(t, c2.lockTables, uint64(201))
		require.Contains(t, c2.lockTables, uint64(202))
	})
}

func TestCompileLockRejectsOptimisticNonBlockingBeforeScopeExecution(t *testing.T) {
	for _, tc := range []struct {
		name   string
		noWait bool
		skip   bool
	}{
		{name: "NOWAIT", noWait: true},
		{name: "SKIP LOCKED", skip: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newPrePipelineLockTestCompile(t, plan.Query_SELECT)
			ctrl := gomock.NewController(t)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Optimistic}).AnyTimes()
			c.proc.Base.TxnOperator = txnOp

			source := newScope(Normal)
			source.Proc = c.proc
			source.setRootOperator(colexec.NewMockOperator())
			t.Cleanup(func() {
				source.FreeOperator(c)
				source.release()
			})
			originalRoot := source.RootOp
			target := &plan.LockTarget{
				TableId: 42, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
				Mode: lockpb.LockMode_Shared, NoWait: tc.noWait, SkipLocked: tc.skip,
			}

			got, err := c.compileLock(&plan.Node{LockTargets: []*plan.LockTarget{target}}, []*Scope{source})
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.Nil(t, got)
			require.Same(t, originalRoot, source.RootOp,
				"optimistic nonblocking plans must fail while scopes are only being compiled")
			require.Empty(t, source.PreScopes)
		})
	}
}

func TestCompileRejectsOptimisticNonBlockingBeforeScopeConstruction(t *testing.T) {
	for _, mode := range []struct {
		name       string
		noWait     bool
		skipLocked bool
	}{{name: "NOWAIT", noWait: true},
		{name: "SKIP alone", skipLocked: true}} {
		for _, tc := range []struct {
			name                                    string
			optimistic, disabled, coarse, coarseEnd bool
			message                                 string
		}{
			{name: "optimistic", optimistic: true, message: "pessimistic transaction"},
			{name: "disabled", disabled: true, message: "physical lock admission"},
			{name: "coarse", coarse: true, message: "exact row lock targets"},
			{name: "coarse at EOF", coarseEnd: true, message: "exact row lock targets"},
		} {
			for _, correlated := range []bool{false, true} {
				shape := "ordinary"
				if correlated {
					shape = "dependent"
				}
				t.Run(mode.name+"/"+tc.name+"/"+shape, func(t *testing.T) {
					c := NewMockCompile(t)
					c.disableLock = tc.disabled
					ctrl := gomock.NewController(t)
					txnOp := mock_frontend.NewMockTxnOperator(ctrl)
					txnMode := txn.TxnMode_Pessimistic
					if tc.optimistic {
						txnMode = txn.TxnMode_Optimistic
					}
					txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txnMode}).AnyTimes()
					c.proc.Base.TxnOperator = txnOp
					target := &plan.LockTarget{TableId: 42, Mode: lockpb.LockMode_Shared, NoWait: mode.noWait, SkipLocked: mode.skipLocked, LockTable: tc.coarse, LockTableAtTheEnd: tc.coarseEnd}
					query := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{{NodeType: plan.Node_LOCK_OP, LockTargets: []*plan.LockTarget{target}}}}
					if correlated {
						query.Correlation = &plan.CorrelationSpec{Programs: []*plan.CorrelationProgram{{RootNode: 0}}}
					}
					queryPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}
					err := c.Compile(context.Background(), queryPlan, nil)
					require.Error(t, err)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
					require.ErrorContains(t, err, tc.message)
					require.Nil(t, c.scopes, "rejection must precede source construction")
					require.Nil(t, c.cnList, "rejection must precede remote scheduling")
					require.Empty(t, c.lockTables)
					require.Same(t, target, query.Nodes[0].LockTargets[0])
				})
			}
		}
	}
}

func TestCompileLockDisabledSkipsAllStatementLocks(t *testing.T) {
	c := NewMockCompile(t)
	c.disableLock = true
	target := &plan.LockTarget{TableId: 42, LockTable: true}
	node := &plan.Node{LockTargets: []*plan.LockTarget{target}}
	scope := &Scope{}

	got, err := c.compileLock(node, []*Scope{scope})
	require.NoError(t, err)
	require.Equal(t, []*Scope{scope}, got)
	require.Nil(t, scope.RootOp)
	require.Empty(t, c.lockTables)
	require.Equal(t, []*plan.LockTarget{target}, node.LockTargets)

	// A pessimistic transaction can still request an internal lock-free
	// statement; nonblocking SQL must not silently bypass physical admission.
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
	c.proc.Base.TxnOperator = txnOp
	target.LockTable = false
	target.NoWait = true
	got, err = c.compileLock(node, []*Scope{scope})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.Nil(t, got)
	require.Nil(t, scope.RootOp)
	require.Empty(t, c.lockTables)
	require.Equal(t, []*plan.LockTarget{target}, node.LockTargets)

	// SKIP alone must not pass just because NOWAIT is unset.
	target.NoWait = false
	target.SkipLocked = true
	got, err = c.compileLock(node, []*Scope{scope})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.Nil(t, got)
	require.Nil(t, scope.RootOp)
	require.Empty(t, c.lockTables)
	require.Equal(t, []*plan.LockTarget{target}, node.LockTargets)

}

func TestCompileLockPrePipelineTargetAdmission(t *testing.T) {
	for _, tc := range []struct {
		name      string
		requestID uint64
		statement plan.Query_StatementType
		keyType   types.T
		mode      lockpb.LockMode
		partition bool
		promote   bool
		load      bool
	}{
		{"integer backfill", 42, plan.Query_INSERT, types.T_int64, lockpb.LockMode_Exclusive, false, true, false},
		{"serialized composite backfill", 42, plan.Query_INSERT, types.T_varchar, lockpb.LockMode_Exclusive, false, true, false},
		{"ordinary insert", 0, plan.Query_INSERT, types.T_int64, lockpb.LockMode_Exclusive, false, false, false},
		{"different table", 99, plan.Query_INSERT, types.T_int64, lockpb.LockMode_Exclusive, false, false, false},
		{"update", 42, plan.Query_UPDATE, types.T_int64, lockpb.LockMode_Exclusive, false, false, false},
		{"delete", 42, plan.Query_DELETE, types.T_int64, lockpb.LockMode_Exclusive, false, false, false},
		{"shared ownership", 42, plan.Query_INSERT, types.T_int64, lockpb.LockMode_Shared, false, false, false},
		{"partitioned target", 42, plan.Query_INSERT, types.T_int64, lockpb.LockMode_Exclusive, true, false, false},
		{"no total key range", 42, plan.Query_INSERT, types.T_blob, lockpb.LockMode_Exclusive, false, false, false},
		{"load keeps its own admission", 42, plan.Query_INSERT, types.T_int64, lockpb.LockMode_Exclusive, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newPrePipelineLockTestCompile(t, tc.statement)
			c.prePipelineLockTableID = tc.requestID
			c.pn.GetQuery().LoadTag = tc.load
			target := &plan.LockTarget{
				TableId: 42, PrimaryColTyp: plan.Type{Id: int32(tc.keyType)},
				Mode: tc.mode, HasPartitionCol: tc.partition,
			}
			canonical := *target
			node := &plan.Node{LockTargets: []*plan.LockTarget{target}}
			scope := &Scope{}
			got, err := c.compileLock(node, []*Scope{scope})
			require.NoError(t, err)
			require.Equal(t, []*Scope{scope}, got)
			require.Equal(t, []*plan.LockTarget{target}, node.LockTargets)
			require.Equal(t, canonical, *target, "the request must not rewrite a reusable logical target")
			if tc.promote {
				require.Nil(t, scope.RootOp, "no row-key encoder is needed for the pre-locked target")
				require.Len(t, c.lockTables, 1)
				physical := c.lockTables[42]
				require.NotSame(t, target, physical)
				require.True(t, physical.LockTable)
				require.False(t, physical.LockTableAtTheEnd)
				require.Equal(t, tc.mode, physical.Mode)
			} else {
				require.Empty(t, c.lockTables)
				op, ok := scope.RootOp.(*lockop.LockOp)
				require.True(t, ok, "ineligible targets retain their row lock operator")
				t.Cleanup(func() { op.Free(c.proc, false, nil); op.Release() })
				physical := op.CopyToPipelineTarget()
				require.Len(t, physical, 1)
				require.Equal(t, uint64(42), physical[0].TableId)
				require.False(t, physical[0].LockTable)
				require.False(t, physical[0].LockTableAtTheEnd)
				require.Equal(t, tc.mode, physical[0].Mode)
			}
		})
	}
}

func TestCompileLockPrePipelineTargetPreservesOtherRowsAndPlanReuse(t *testing.T) {
	c := newPrePipelineLockTestCompile(t, plan.Query_INSERT)
	c.prePipelineLockTableID = 42
	backfill := &plan.LockTarget{TableId: 42, PrimaryColTyp: plan.Type{Id: int32(types.T_varchar)}}
	other := &plan.LockTarget{TableId: 43, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)}}
	node := &plan.Node{LockTargets: []*plan.LockTarget{backfill, other}}
	canonicalBackfill, canonicalOther := *backfill, *other

	compileRows := func() []*pipeline.LockTarget {
		t.Helper()
		scope := &Scope{}
		_, err := c.compileLock(node, []*Scope{scope})
		require.NoError(t, err)
		op, ok := scope.RootOp.(*lockop.LockOp)
		require.True(t, ok)
		t.Cleanup(func() { op.Free(c.proc, false, nil); op.Release() })
		return op.CopyToPipelineTarget()
	}
	physical := compileRows()
	require.Len(t, physical, 1)
	require.Equal(t, other.TableId, physical[0].TableId)
	require.False(t, physical[0].LockTable)
	require.Len(t, c.lockTables, 1)
	require.Contains(t, c.lockTables, backfill.TableId)
	require.Equal(t, []*plan.LockTarget{backfill, other}, node.LockTargets)
	require.Equal(t, canonicalBackfill, *backfill)
	require.Equal(t, canonicalOther, *other)

	// Recompiling the same logical node without the internal request must lock
	// both ordinary mutation targets, including the previously promoted one.
	c.prePipelineLockTableID = 0
	clear(c.lockTables)
	physical = compileRows()
	require.Len(t, physical, 2)
	require.Equal(t, backfill.TableId, physical[0].TableId)
	require.Equal(t, other.TableId, physical[1].TableId)
	require.False(t, physical[0].LockTable)
	require.False(t, physical[1].LockTable)
	require.Empty(t, c.lockTables)
}

func TestCompileLockPrePipelineTargetPreservesInputMerge(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tp     bool
		inputs int
		mcpu   int
	}{
		{name: "AP parallel input", inputs: 1, mcpu: 4},
		{name: "TP multiple inputs", tp: true, inputs: 2, mcpu: 1},
	} {
		for _, promoted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/promoted=%t", tc.name, promoted), func(t *testing.T) {
				c := newPrePipelineLockTestCompile(t, plan.Query_INSERT)
				c.addr = "cn1:6001"
				c.pn.GetQuery().Steps = []int32{0}
				if !tc.tp {
					c.execType = plan2.ExecTypeAP_ONECN
				}
				if promoted {
					c.prePipelineLockTableID = 42
				}
				inputs := make([]*Scope, tc.inputs)
				owned := inputs
				t.Cleanup(func() {
					for _, scope := range owned {
						if scope != nil {
							scope.FreeOperator(c)
							scope.release()
						}
					}
				})
				for i := range inputs {
					inputs[i] = newScope(Normal)
					inputs[i].NodeInfo = engine.Node{Addr: c.addr, Mcpu: tc.mcpu}
					inputs[i].Proc = c.proc.NewNoContextChildProc(0)
					inputs[i].setRootOperator(colexec.NewMockOperator())
				}
				node := &plan.Node{LockTargets: []*plan.LockTarget{{
					TableId: 42, PrimaryColTyp: plan.Type{Id: int32(types.T_varchar)},
					Mode: lockpb.LockMode_Exclusive,
				}}}
				got, err := c.compileLock(node, inputs)
				if err == nil {
					owned = got
				}
				require.NoError(t, err)
				require.Len(t, got, 1)
				root := got[0]
				require.Equal(t, Merge, root.Magic)
				require.Equal(t, c.addr, root.NodeInfo.Addr)
				require.Equal(t, 1, root.NodeInfo.Mcpu,
					"removing key preparation must preserve downstream writer placement and DOP")
				require.Len(t, root.PreScopes, len(inputs))
				require.Len(t, root.Proc.Reg.MergeReceivers, len(inputs))
				for i, input := range inputs {
					require.Same(t, input, root.PreScopes[i])
					require.Equal(t, tc.mcpu, input.NodeInfo.Mcpu)
					require.Equal(t, vm.Connector, input.RootOp.OpType())
					require.IsType(t, &colexec.MockOperator{}, input.RootOp.GetOperatorBase().GetChildren(0))
				}
				if promoted {
					require.IsType(t, &merge.Merge{}, root.RootOp)
					require.False(t, compiledScopesContainOperator(got, vm.LockOp))
				} else {
					require.IsType(t, &lockop.LockOp{}, root.RootOp)
					require.IsType(t, &merge.Merge{}, root.RootOp.GetOperatorBase().GetChildren(0))
				}
			})
		}
	}
}

func TestCompileLockPrePipelineTargetMustAcquireBeforeExecution(t *testing.T) {
	grantErr := errors.New("table lock refused")
	refreshErr := errors.New("snapshot refresh failed")
	for _, tc := range []struct {
		name       string
		grantErr   error
		cancel     bool
		refresh    bool
		refreshErr error
	}{
		{name: "granted"},
		{name: "grant refused", grantErr: grantErr},
		{name: "cancel while acquiring", cancel: true},
		{name: "refresh failed", refresh: true, refreshErr: refreshErr},
		{name: "definition refresh requires retry", refresh: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newPrePipelineLockTestCompile(t, plan.Query_INSERT)
			c.prePipelineLockTableID = 42
			c.lockMeta = NewLockMeta()
			ctx, cancel := context.WithCancel(c.proc.Ctx)
			t.Cleanup(cancel)
			c.proc.Ctx = ctx
			ctrl := gomock.NewController(t)
			snapshot := timestamp.Timestamp{PhysicalTime: 10}
			lockedTS := timestamp.Timestamp{PhysicalTime: 9}
			if tc.refresh {
				lockedTS = timestamp.Timestamp{PhysicalTime: 20}
			}
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{
				ID: []byte("index-backfill"), Mode: txn.TxnMode_Pessimistic,
				Isolation: txn.TxnIsolation_RC, SnapshotTS: snapshot,
			}).AnyTimes()
			txnOp.EXPECT().CreateTS().Return(snapshot).AnyTimes()
			txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			txnOp.EXPECT().AddWaitLock(uint64(42), gomock.Any(), gomock.Any()).Return(uint64(1))
			txnOp.EXPECT().RemoveWaitLock(uint64(1))
			c.proc.Base.TxnOperator = txnOp
			lockService := mock_lock.NewMockLockService(ctrl)
			lockService.EXPECT().GetConfig().Return(lockservice.Config{MaxLockRowCount: 10}).AnyTimes()
			lockService.EXPECT().GetServiceID().Return("").AnyTimes()
			c.proc.Base.LockService = lockService
			binding := lockpb.LockTable{Table: 42, Valid: true}
			granted := false
			lockService.EXPECT().Lock(gomock.Any(), uint64(42), gomock.Any(), []byte("index-backfill"), gomock.Any()).
				DoAndReturn(func(_ context.Context, _ uint64, rows [][]byte, _ []byte, opts lockpb.LockOptions) (lockpb.Result, error) {
					require.Equal(t, lockpb.Granularity_Range, opts.Granularity)
					require.Equal(t, lockpb.LockMode_Exclusive, opts.Mode)
					require.Len(t, rows, 2, "the new hidden table is protected by one complete range")
					if tc.cancel {
						cancel()
						return lockpb.Result{}, ctx.Err()
					}
					if tc.grantErr != nil {
						return lockpb.Result{}, tc.grantErr
					}
					granted = true
					return lockpb.Result{
						LockedOn: binding, NewLockAdd: true, Timestamp: lockedTS,
						HasPrevCommit: tc.refresh, TableDefChanged: tc.refresh,
					}, nil
				})
			if tc.grantErr == nil && !tc.cancel {
				txnOp.EXPECT().AddLockTable(binding).Return(nil)
				if tc.refresh {
					txnClient := mock_frontend.NewMockTxnClient(ctrl)
					txnClient.EXPECT().WaitLogTailAppliedAt(gomock.Any(), lockedTS).Return(lockedTS, tc.refreshErr)
					c.proc.Base.TxnClient = txnClient
					if tc.refreshErr == nil {
						txnOp.EXPECT().UpdateSnapshot(gomock.Any(), lockedTS).Return(nil)
					}
				}
			}
			target := &plan.LockTarget{
				TableId: 42, PrimaryColTyp: plan.Type{Id: int32(types.T_varchar)},
				Mode: lockpb.LockMode_Exclusive,
			}
			scope := &Scope{}
			_, err := c.compileLock(&plan.Node{LockTargets: []*plan.LockTarget{target}}, []*Scope{scope})
			require.NoError(t, err)
			require.Nil(t, scope.RootOp)
			started := false
			err = c.runPipelineAttempt(func() error {
				require.True(t, granted, "no pipeline may run before the normal lock grant")
				started = true
				return nil
			})
			switch {
			case tc.cancel:
				require.ErrorIs(t, err, context.Canceled)
			case tc.grantErr != nil:
				require.ErrorIs(t, err, tc.grantErr)
			case tc.refreshErr != nil:
				require.ErrorIs(t, err, tc.refreshErr)
			case tc.refresh:
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			default:
				require.NoError(t, err)
			}
			require.Equal(t, tc.grantErr == nil && !tc.cancel && !tc.refresh, started)
		})
	}
}

func newPrePipelineLockTestCompile(t *testing.T, statement plan.Query_StatementType) *Compile {
	t.Helper()
	c := NewMockCompile(t)
	t.Cleanup(c.proc.Free)
	c.execType = plan2.ExecTypeTP
	c.anal = &AnalyzeModule{}
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: statement}}}
	c.lockTables = make(map[uint64]*plan.LockTarget)
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
	c.proc.Base.TxnOperator = txnOp
	return c
}

func TestConstructLockOpPreservesSharedTableMode(t *testing.T) {
	for _, lockTable := range []bool{false, true} {
		t.Run(fmt.Sprintf("table=%t", lockTable), func(t *testing.T) {
			node := &plan.Node{LockTargets: []*plan.LockTarget{{
				TableId: 42, PrimaryColTyp: plan.Type{Id: int32(types.T_int64)},
				Mode: lockpb.LockMode_Shared, LockTable: lockTable,
			}}}

			op, err := constructLockOp(node, nil)
			require.NoError(t, err)
			targets := op.CopyToPipelineTarget()
			require.Len(t, targets, 1)
			assert.Equal(t, lockTable, targets[0].LockTable)
			assert.Equal(t, lockpb.LockMode_Shared, targets[0].Mode)
		})
	}
}

func TestValidateForeignKeyParentTxnMode(t *testing.T) {
	ctx := context.Background()
	query := &plan.Query{DetectSqls: []string{"REPLACE_PARENT_LOCK:select 1 for update"}}

	require.NoError(t, validateForeignKeyParentTxnMode(ctx, query, true))
	require.ErrorContains(t, validateForeignKeyParentTxnMode(ctx, query, false),
		"optimistic transaction mode")
	query.DetectSqls = []string{"REPLACE_PARENT_PLAN:"}
	require.NoError(t, validateForeignKeyParentTxnMode(ctx, query, true))
	require.ErrorContains(t, validateForeignKeyParentTxnMode(ctx, query, false),
		"optimistic transaction mode")
	query.DetectSqls = []string{"UPDATE_PARENT_PLAN:"}
	require.NoError(t, validateForeignKeyParentTxnMode(ctx, query, true))
	require.ErrorContains(t, validateForeignKeyParentTxnMode(ctx, query, false),
		"UPDATE on a referenced parent table")
	require.NoError(t, validateForeignKeyParentTxnMode(ctx,
		&plan.Query{DetectSqls: []string{"select true"}}, false))
	require.NoError(t, validateForeignKeyParentTxnMode(ctx, nil, false))
}

func TestLockTableLocksAllPrePipelineTargets(t *testing.T) {
	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			runtime.SetupServiceBasedRuntime("s1", rt)
			lockservice.RunLockServicesForTest(
				zap.DebugLevel,
				[]string{"s1"},
				time.Second,
				func(_ lockservice.LockTableAllocator, services []lockservice.LockService) {
					rt.SetGlobalVariables(runtime.LockService, services[0])

					ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
					defer cancel()

					sender, err := rpc.NewSender(rpc.Config{}, rt)
					require.NoError(t, err)

					txnClient := client.NewTxnClient("", sender, client.WithLockService(services[0]))
					txnClient.Resume()
					defer func() {
						require.NoError(t, txnClient.Close())
					}()

					txnOp, err := txnClient.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer func() {
						require.NoError(t, txnOp.Rollback(ctx))
					}()

					proc := process.NewTopProcess(
						ctx,
						mpool.MustNewZero(),
						txnClient,
						txnOp,
						nil,
						services[0],
						nil,
						nil,
						nil,
						nil,
						nil)
					c := &Compile{
						proc: proc,
						lockTables: map[uint64]*plan.LockTarget{
							10: {TableId: 10, PrimaryColTyp: plan.Type{Id: int32(types.T_int32)},
								Mode: lockpb.LockMode_Shared},
							11: {TableId: 11, PrimaryColTyp: plan.Type{Id: int32(types.T_int32)}},
						},
					}

					require.NoError(t, c.lockTable())
					require.True(t, txnOp.HasLockTable(10))
					require.True(t, txnOp.HasLockTable(11))

					sharedTxn, err := txnClient.New(ctx, timestamp.Timestamp{})
					require.NoError(t, err)
					defer func() { require.NoError(t, sharedTxn.Rollback(ctx)) }()
					sharedProc := process.NewTopProcess(ctx, mpool.MustNewZero(), txnClient, sharedTxn,
						nil, services[0], nil, nil, nil, nil, nil)
					require.NoError(t, lockop.LockTableWithMode(nil, sharedProc, 10,
						types.T_int32.ToType(), lockpb.LockMode_Shared, false))
				},
				nil,
			)
		},
	)
}
func newTestTxnClientAndOp(
	ctrl *gomock.Controller,
	workspaces ...client.Workspace,
) (client.TxnClient, client.TxnOperator) {
	return newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_SI, workspaces...)
}

func newTestTxnClientAndOpWithIsolation(
	ctrl *gomock.Controller,
	isolation txn.TxnIsolation,
	workspaces ...client.Workspace,
) (client.TxnClient, client.TxnOperator) {
	return newTestTxnClientAndOpWithModeIsolation(
		ctrl, txn.TxnMode_Optimistic, isolation, workspaces...,
	)
}

func newTestTxnClientAndOpWithModeIsolation(
	ctrl *gomock.Controller,
	mode txn.TxnMode,
	isolation txn.TxnIsolation,
	workspaces ...client.Workspace,
) (client.TxnClient, client.TxnOperator) {
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	workspace := client.Workspace(&Ws{})
	if len(workspaces) > 0 {
		workspace = workspaces[0]
	}
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{Mode: mode, Isolation: isolation}).AnyTimes()
	txnOperator.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()

	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
	txnOperator.EXPECT().CheckLockTableBinds(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()
	return txnClient, txnOperator
}

func TestPlanSnapshotGenerationCaptureAndScopeReuse(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	currentSnapshot := timestamp.Timestamp{PhysicalTime: 10}
	txnOperator.EXPECT().Txn().DoAndReturn(func() txn.TxnMeta {
		return txn.TxnMeta{SnapshotTS: currentSnapshot}
	}).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()

	proc := testutil.NewProcess(t)
	serviceRuntime := runtime.ServiceRuntime(proc.GetService())
	originalProtocolVersion, hadProtocolVersion := serviceRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
	t.Cleanup(func() {
		if hadProtocolVersion {
			serviceRuntime.SetGlobalVariables(runtime.MOProtocolVersion, originalProtocolVersion)
		} else {
			serviceRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})
	serviceRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion33)
	c := NewCompile("", "", "", "", "", nil, proc, nil, false, nil, time.Now())
	defer func() {
		c.SetIsPrepare(false)
		c.Release()
	}()
	proc.Base.TxnOperator = txnOperator
	c.capturePlanSnapshot()
	c.captureStringShuffleHashAlgorithm()
	require.Equal(t, process.StringShuffleHashComplete, proc.StringShuffleHashAlgorithm())

	child := proc.NewNoContextChildProc(0)
	got, ok := child.GetPlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, currentSnapshot, got)
	require.Equal(t, process.StringShuffleHashComplete, child.StringShuffleHashAlgorithm())

	// Prepared execution reuses the same compiled-plan generation. Applying the
	// binding to a newer transaction process must not recapture its snapshot.
	c.SetPlanGenerationReused(true)
	currentSnapshot = timestamp.Timestamp{PhysicalTime: 20}
	require.NoError(t, c.Reset(proc, time.Now(), nil, "execute prepared_stmt"))
	got, ok = proc.GetPlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, timestamp.Timestamp{PhysicalTime: 10}, got)
	require.True(t, proc.PlanGenerationReused())
	require.Equal(t, process.StringShuffleHashComplete, proc.StringShuffleHashAlgorithm())
	// The prior execution's already-created child remains immutable until the
	// prepared scope is explicitly reset for the next execution.
	require.Equal(t, process.StringShuffleHashComplete, child.StringShuffleHashAlgorithm())
	scope := &Scope{Proc: child}
	require.NoError(t, scope.resetForReuse(c))
	got, ok = child.GetPlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, timestamp.Timestamp{PhysicalTime: 10}, got)
	require.True(t, child.PlanGenerationReused())
	require.Equal(t, process.StringShuffleHashComplete, child.StringShuffleHashAlgorithm())

	// A data-only retry recompiles pipelines from the same logical plan. It
	// retains the original binding even after the transaction snapshot moves.
	retry := &Compile{proc: proc}
	c.bindRetryPlanGeneration(retry, false)
	retry.bindPlanSnapshotForCompile()
	retry.bindStringShuffleHashAlgorithmForCompile()
	got, ok = proc.GetPlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, timestamp.Timestamp{PhysicalTime: 10}, got)
	require.True(t, proc.PlanGenerationReused())
	require.Equal(t, process.StringShuffleHashComplete, proc.StringShuffleHashAlgorithm())

	// A definition-change retry rebuilds the logical plan and starts a new plan
	// generation at the transaction's refreshed snapshot. The old prepared
	// physical topology becomes ineligible for another execution.
	c.SetIsPrepare(true)
	rebuilt := &Compile{proc: proc}
	c.bindRetryPlanGeneration(rebuilt, true)
	require.True(t, c.PlanGenerationRebuilt())
	rebuilt.bindPlanSnapshotForCompile()
	got, ok = proc.GetPlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, currentSnapshot, got)
	require.False(t, proc.PlanGenerationReused())
	c.inheritPlanSnapshot(rebuilt)

	// A later data-only retry of that rebuilt plan inherits the new generation,
	// not the stale generation that originally encountered the DDL fence.
	currentSnapshot = timestamp.Timestamp{PhysicalTime: 30}
	postRebuildRetry := &Compile{proc: proc}
	c.bindRetryPlanGeneration(postRebuildRetry, false)
	postRebuildRetry.bindPlanSnapshotForCompile()
	got, ok = proc.GetPlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, timestamp.Timestamp{PhysicalTime: 20}, got)
	require.False(t, proc.PlanGenerationReused())

	// The same signal is required when EXECUTE compiles an old prepared logical
	// plan without a cached physical topology.
	uncachedPrepared := &Compile{proc: proc}
	uncachedPrepared.bindRetryPlanGeneration(&Compile{proc: proc}, true)
	require.True(t, uncachedPrepared.PlanGenerationRebuilt())

	// A prepared logical plan without a cached physical pipeline must also keep
	// its original generation when it is compiled inside a newer transaction.
	preparedWithoutCache := &Compile{proc: proc}
	preparedWithoutCache.SetPlanSnapshotTS(timestamp.Timestamp{PhysicalTime: 5})
	preparedWithoutCache.bindPlanSnapshotForCompile()
	got, ok = proc.GetPlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, timestamp.Timestamp{PhysicalTime: 5}, got)
}

func TestShuffleConstructionMarksOnlyStringHashKeys(t *testing.T) {
	for _, test := range []struct {
		name       string
		typ        types.T
		stringHash bool
	}{
		{name: "varchar", typ: types.T_varchar, stringHash: true},
		{name: "text", typ: types.T_text, stringHash: true},
		{name: "char", typ: types.T_char, stringHash: true},
		{name: "int64", typ: types.T_int64},
		{name: "binary", typ: types.T_binary},
	} {
		t.Run(test.name, func(t *testing.T) {
			left := &plan.Expr{Typ: plan.Type{Id: int32(test.typ)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}}}
			right := &plan.Expr{Typ: plan.Type{Id: int32(test.typ)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 2, ColPos: 0}}}
			stats := &plan.Stats{HashmapStats: &plan.HashMapStats{
				ShuffleColIdx: 0,
				ShuffleType:   plan.ShuffleType_Hash,
			}}

			groupArg := constructShuffleArgForGroup(8, &plan.Node{
				Stats: stats, GroupBy: []*plan.Expr{left},
			})
			require.Equal(t, test.stringHash, groupArg.StringHashKey)
			groupArg.Release()

			joinArg := constructShuffleOperatorForJoin(8, &plan.Node{
				Stats: stats,
				OnList: []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{
					Args: []*plan.Expr{left, right},
				}}}},
			}, true)
			require.Equal(t, test.stringHash, joinArg.StringHashKey)
			joinArg.Release()
		})
	}
}

func TestFrozenResultMetadataRejectsIncompatibleDefinitionRetry(t *testing.T) {
	makeResultPlan := func(name string, typ types.T) *plan.Plan {
		return &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0},
			Headings: []string{name},
			Nodes: []*plan.Node{{
				ProjectList: []*plan.Expr{{Typ: plan.Type{Id: int32(typ)}}},
			}},
		}}}
	}

	original := makeResultPlan("v", types.T_int64)
	c := &Compile{pn: original}
	// Before a consumer materializes metadata, a definition retry may change
	// the output schema and the caller can derive metadata from the new plan.
	require.NoError(t, c.validateRetryResultMetadata(
		context.Background(), makeResultPlan("renamed", types.T_varchar)))

	c.FreezeResultMetadata()
	require.NoError(t, c.validateRetryResultMetadata(
		context.Background(), makeResultPlan("v", types.T_int64)))
	for _, rebuilt := range []*plan.Plan{
		makeResultPlan("renamed", types.T_int64),
		makeResultPlan("v", types.T_varchar),
	} {
		err := c.validateRetryResultMetadata(context.Background(), rebuilt)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	}
}

func TestFrozenResultMetadataAcceptsEquivalentVectorAccessPath(t *testing.T) {
	sourceTable := &plan.TableDef{
		Name:         "source_alias",
		OriginalName: "source_table",
		DbName:       "source_db",
		Pkey:         &plan.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
		Cols: []*plan.ColDef{
			{Name: "embedding", Typ: plan.Type{Id: int32(types.T_array_float32)}},
			{Name: "payload", Typ: plan.Type{Id: int32(types.T_varchar), Width: 64}},
			{
				Name:    "id",
				Primary: true,
				Typ: plan.Type{
					Id:          int32(types.T_int64),
					NotNullable: true,
					AutoIncr:    true,
				},
			},
			{Name: "category", NotNull: true, Typ: plan.Type{Id: int32(types.T_varchar), Width: 32}},
		},
		Name2ColIndex: map[string]int32{
			"embedding": 0,
			"payload":   1,
			"id":        2,
			"category":  3,
		},
		Indexes: []*plan.IndexDef{{Parts: []string{"category"}, Unique: true}},
	}
	scoreType := plan.Type{Id: int32(types.T_float64), Width: 8}
	colExpr := func(tag, pos int32, typ plan.Type, name string) *plan.Expr {
		return plan.NewColExpr(typ, tag, pos, name)
	}
	makeTablePlan := func() *plan.Plan {
		const scanTag = int32(20)
		scanProjectList := []*plan.Expr{
			colExpr(scanTag, 0, sourceTable.Cols[0].Typ, "embedding"),
			colExpr(scanTag, 1, sourceTable.Cols[1].Typ, "payload"),
			colExpr(scanTag, 2, sourceTable.Cols[2].Typ, "id"),
			colExpr(scanTag, 3, sourceTable.Cols[3].Typ, "category"),
		}
		resultProjectList := []*plan.Expr{
			colExpr(scanTag, 2, sourceTable.Cols[2].Typ, "id"),
			colExpr(scanTag, 3, sourceTable.Cols[3].Typ, "category"),
			{Typ: scoreType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}},
			colExpr(scanTag, 1, sourceTable.Cols[1].Typ, "payload"),
		}
		return &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{1},
			Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{scanTag}, TableDef: sourceTable, ProjectList: scanProjectList},
				{NodeId: 1, NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: resultProjectList},
			},
			Headings: []string{"id", "category", "score", "payload"},
		}}}
	}
	makeVectorPlan := func() *plan.Plan {
		const vectorTag = int32(10)
		vectorSpec := &plan.IndexSearchScan{
			SourceTable:    &plan.ObjectRef{SchemaName: "source_db", ObjName: "source_table"},
			SourceTableDef: sourceTable,
			Index:          &plan.IndexDef{IndexAlgo: catalog.MoIndexIvfFlatAlgo.ToString()},
			IncludedColumns: []string{
				"category",
				"payload",
			},
		}
		vectorProjectList := []*plan.Expr{
			colExpr(vectorTag, 1, scoreType, "score"),
			colExpr(vectorTag, 2, sourceTable.Cols[3].Typ, "category"),
			colExpr(vectorTag, 0, sourceTable.Cols[2].Typ, "pkid"),
			colExpr(vectorTag, 3, sourceTable.Cols[1].Typ, "payload"),
		}
		resultProjectList := []*plan.Expr{
			colExpr(vectorTag, 0, sourceTable.Cols[2].Typ, "pkid"),
			colExpr(vectorTag, 2, sourceTable.Cols[3].Typ, "category"),
			colExpr(vectorTag, 1, scoreType, "score"),
			colExpr(vectorTag, 3, sourceTable.Cols[1].Typ, "payload"),
		}
		return &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{1},
			Nodes: []*plan.Node{
				{
					NodeId:      0,
					NodeType:    plan.Node_INDEX_SEARCH_SCAN,
					BindingTags: []int32{vectorTag},
					TableDef: &plan.TableDef{Cols: []*plan.ColDef{
						{Name: "pkid", Typ: sourceTable.Cols[2].Typ},
						{Name: "score", Typ: scoreType},
						{Name: "__mo_index_include_category", Typ: sourceTable.Cols[3].Typ},
						{Name: "__mo_index_include_payload", Typ: sourceTable.Cols[1].Typ},
					}},
					ProjectList:     vectorProjectList,
					IndexSearchScan: vectorSpec,
				},
				{NodeId: 1, NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: resultProjectList},
			},
			Headings: []string{"id", "category", "score", "payload"},
		}}}
	}

	original := makeTablePlan()
	equivalent := makeVectorPlan()
	require.True(t, sameResultMetadata(original, equivalent))

	c := &Compile{pn: original}
	c.FreezeResultMetadata()
	require.NoError(t, c.validateRetryResultMetadata(context.Background(), equivalent))

	changed := makeVectorPlan()
	changed.GetQuery().Nodes[1].ProjectList[0].Typ.Id = int32(types.T_varchar)
	err := c.validateRetryResultMetadata(context.Background(), changed)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
}

func TestSelectIntoRetryRevalidatesResultArity(t *testing.T) {
	makeResultPlan := func(columnTypes ...types.T) *plan.Plan {
		projectList := make([]*plan.Expr, len(columnTypes))
		headings := make([]string, len(columnTypes))
		for i, typ := range columnTypes {
			projectList[i] = &plan.Expr{Typ: plan.Type{Id: int32(typ)}}
			headings[i] = fmt.Sprintf("c%d", i)
		}
		return &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
			StmtType: plan.Query_SELECT,
			Steps:    []int32{0},
			Headings: headings,
			Nodes: []*plan.Node{{
				ProjectList: projectList,
			}},
		}}}
	}

	c := &Compile{
		pn: makeResultPlan(types.T_int64, types.T_int64),
		stmt: &tree.Select{IntoVars: []*tree.VarExpr{
			{Name: "a"},
			{Name: "b"},
		}},
	}

	// SELECT INTO consumes values rather than client result metadata, so a
	// same-arity retry may adopt compatible type changes.
	require.NoError(t, c.validateRetryResultMetadata(
		context.Background(), makeResultPlan(types.T_varchar, types.T_int64)))

	// Arity is checked before the first attempt. A definition retry must repeat
	// that check because an empty rebuilt result never invokes the row callback.
	err := c.validateRetryResultMetadata(
		context.Background(), makeResultPlan(types.T_int64, types.T_int64, types.T_int64))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrWrongNumberOfColumnsInSelect), err)
}

func TestCompileReleaseClearsPlanSnapshotTransport(t *testing.T) {
	proc := testutil.NewProcess(t)
	c := NewCompile("", "", "", "", "", nil, proc, nil, false, nil, time.Now())
	c.SetIsPrepare(true)
	planSnapshot := timestamp.Timestamp{PhysicalTime: 10}
	c.SetPlanSnapshotTS(planSnapshot)

	c.Release()
	_, ok := proc.GetPlanSnapshotTS()
	require.False(t, ok)

	// A cached Compile retains ownership and can bind the same generation to a
	// later execution even though the Process transport was cleared.
	c.applyPlanSnapshot()
	got, ok := proc.GetPlanSnapshotTS()
	require.True(t, ok)
	require.Equal(t, planSnapshot, got)

	c.SetIsPrepare(false)
	c.Release()
}

var (
	_ func(*Compile, client.TxnOperator)       = MarkQueryRunning
	_ func(*Compile, client.TxnOperator) error = TryMarkQueryRunning
)

func TestMarkQueryRunningPreservesLegacyContract(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().EnterRunSqlWithTokenAndSQL(gomock.Any(), "select 1").Return(uint64(0))
	txnOperator.EXPECT().ExitRunSqlWithToken(uint64(0))

	c := &Compile{
		proc:      testutil.NewProcess(t),
		originSQL: "select 1",
	}
	MarkQueryRunning(c, txnOperator)
	require.True(t, c.proc.GetBaseProcessRunningStatus())
	require.Zero(t, c.runSqlToken)

	MarkQueryDone(c, txnOperator)
	require.False(t, c.proc.GetBaseProcessRunningStatus())
}

func TestFinishQueryObservesLateFence(t *testing.T) {
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		op, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer op.Rollback(ctx)
		trigger, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		c := &Compile{proc: testutil.NewProcess(t), originSQL: "select 1"}
		c.proc.Base.GetContextBase().BuildQueryCtx(ctx)
		require.NoError(t, TryMarkQueryRunning(c, op))
		query, _ := process.GetQueryCtxCauseCancelFromProc(c.proc)
		require.NoError(t, query.Err())
		reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
		trigger.(client.DeferredTxnRollback).RollbackAfterRunningSQL(reason)
		<-query.Done()
		finishQuery(c, op, &err)
		require.ErrorIs(t, err, reason)
		require.True(t, moerr.MustRollbackTxn(err))
		require.False(t, c.proc.GetBaseProcessRunningStatus())
		require.Zero(t, c.runSqlToken)
	})
}

type blockingSiriusExecution struct {
	started chan struct{}
	ctxErr  error
}

func (e *blockingSiriusExecution) Run(
	ctx context.Context,
	_ *mpool.MPool,
	_ *perfcounter.CounterSet,
	_ func(*batch.Batch, *perfcounter.CounterSet) error,
) error {
	close(e.started)
	<-ctx.Done()
	e.ctxErr = context.Cause(ctx)
	return e.ctxErr
}

func (e *blockingSiriusExecution) Cleanup(context.Context) error                { return nil }
func (e *blockingSiriusExecution) CleanupAfterRun(context.Context, error) error { return nil }

func TestCompileRunRetryAndSiriusCancelOnTxnFence(t *testing.T) {
	t.Run("rc retry attempt cancels promptly on fence", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			baseCtx, baseCancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer baseCancel()
			op, err := tc.New(baseCtx, timestamp.Timestamp{}, client.WithTxnIsolation(txn.TxnIsolation_RC))
			require.NoError(t, err)
			defer op.Rollback(baseCtx)
			op.AddWorkspace(&Ws{})

			trigger, err := tc.New(baseCtx, timestamp.Timestamp{})
			require.NoError(t, err)

			proc := testutil.NewProcess(t)
			proc.Base.TxnClient = tc
			proc.Base.TxnOperator = op
			proc.Ctx = baseCtx
			proc.ReplaceTopCtx(baseCtx)

			compilerCtx := plan2.NewMockCompilerContext(true, proc)
			stmts, err := mysql.Parse(baseCtx, "select 1", 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
			require.NoError(t, err)
			pn := &plan.Plan{Plan: &plan.Plan_Query{Query: query}}

			attempt2Entered := make(chan struct{})
			var attempt2Cause atomic.Value
			var attempts atomic.Int32

			c := NewCompile("test", "test", "select 1", "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
			var runWG sync.WaitGroup
			defer func() {
				baseCancel()
				runWG.Wait()
				c.Release()
			}()
			require.NoError(t, c.Compile(baseCtx, pn, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
				if bat == nil {
					return nil
				}
				if attempts.Add(1) == 1 {
					return moerr.NewTxnNeedRetryNoCtx()
				}
				close(attempt2Entered)
				qCtx, _ := process.GetQueryCtxFromProc(proc)
				<-qCtx.Done()
				attempt2Cause.Store(context.Cause(qCtx))
				return context.Cause(qCtx)
			}))

			runDone := make(chan error, 1)
			runWG.Add(1)
			go func() {
				defer runWG.Done()
				_, runErr := c.Run(0)
				runDone <- runErr
			}()

			select {
			case <-attempt2Entered:
			case <-time.After(2 * time.Second):
				t.Fatal("retry attempt 2 did not start")
			}

			reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
			trigger.(client.DeferredTxnRollback).RollbackAfterRunningSQL(reason)

			select {
			case runErr := <-runDone:
				require.True(t, moerr.IsMoErrCode(runErr, moerr.ErrCannotCommitOnInvalidCN))
			case <-time.After(2 * time.Second):
				t.Fatal("retry attempt 2 did not cancel promptly on CN fence")
			}
			cause, ok := attempt2Cause.Load().(error)
			require.True(t, ok)
			require.True(t, moerr.IsMoErrCode(cause, moerr.ErrCannotCommitOnInvalidCN))
			require.Equal(t, int32(2), attempts.Load())
			require.Equal(t, 1, c.retryTimes)
			require.NoError(t, proc.GetTopContext().Err(), "restored top context must remain live after Run")
		})
	})

	t.Run("sirius read cancels promptly on fence", func(t *testing.T) {
		client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
			baseCtx, baseCancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer baseCancel()
			op, err := tc.New(baseCtx, timestamp.Timestamp{})
			require.NoError(t, err)
			defer op.Rollback(baseCtx)
			op.AddWorkspace(&Ws{})

			trigger, err := tc.New(baseCtx, timestamp.Timestamp{})
			require.NoError(t, err)

			proc := testutil.NewProcess(t)
			proc.Base.TxnClient = tc
			proc.Base.TxnOperator = op
			proc.Ctx = baseCtx
			proc.ReplaceTopCtx(baseCtx)

			exec := &blockingSiriusExecution{started: make(chan struct{})}
			c := NewCompile("test", "test", "select 1", "", "", newStubEngine(), proc, &tree.Select{}, false, nil, time.Now())
			var runWG sync.WaitGroup
			defer func() {
				baseCancel()
				runWG.Wait()
				c.Release()
			}()
			c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{}}}
			c.siriusRead = newSiriusReadOwner(exec, &SiriusRuntime{CleanupTimeout: time.Second})

			runDone := make(chan error, 1)
			runWG.Add(1)
			go func() {
				defer runWG.Done()
				_, runErr := c.Run(0)
				runDone <- runErr
			}()

			select {
			case <-exec.started:
			case <-time.After(2 * time.Second):
				t.Fatal("sirius read did not start")
			}

			reason := moerr.NewCannotCommitOnInvalidCNNoCtx()
			trigger.(client.DeferredTxnRollback).RollbackAfterRunningSQL(reason)

			select {
			case runErr := <-runDone:
				require.ErrorIs(t, runErr, reason)
				require.True(t, moerr.MustRollbackTxn(runErr))
			case <-time.After(2 * time.Second):
				t.Fatal("sirius read did not cancel promptly on CN fence")
			}
			require.True(t, moerr.IsMoErrCode(exec.ctxErr, moerr.ErrCannotCommitOnInvalidCN))
			require.NoError(t, proc.GetTopContext().Err(), "restored top context must remain live after Run")
		})
	})
}

func TestTryMarkQueryRunningRejectsSealedTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	expectedErr := moerr.NewTxnClosedNoCtx([]byte("sealed"))
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), "select 1").
		Return(uint64(0), expectedErr)

	c := &Compile{
		proc:      testutil.NewProcess(t),
		originSQL: "select 1",
	}
	err := TryMarkQueryRunning(c, txnOperator)
	require.ErrorIs(t, err, expectedErr)
	require.Zero(t, c.runSqlToken)
	require.False(t, c.proc.GetBaseProcessRunningStatus())
}

func newTestTxnClientAndOpWithPessimistic(ctrl *gomock.Controller) (client.TxnClient, client.TxnOperator) {
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{
		Mode: txn.TxnMode_Pessimistic,
	}).AnyTimes()
	txnOperator.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()

	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
	txnOperator.EXPECT().CheckLockTableBinds(gomock.Any()).Return(nil).AnyTimes()
	txnOperator.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
	txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()
	return txnClient, txnOperator
}

func TestDebugLogFor19288(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		bsql      string
		originSQL string
	}{
		{
			name:      "Retry Error",
			err:       moerr.NewTxnNeedRetryNoCtx(),
			bsql:      "SELECT * FROM test_table",
			originSQL: "INSERT INTO test_table VALUES (1, 'test')",
		},
		{
			name:      "Non-Retry Error",
			err:       moerr.NewInternalErrorNoCtx("internal error"),
			bsql:      "SELECT * FROM test_table",
			originSQL: "INSERT INTO test_table VALUES (1, 'test')",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			c := NewMockCompile(t)
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			txnOperator.EXPECT().Txn().Return(txn.TxnMeta{
				Isolation: txn.TxnIsolation_RC,
			}).AnyTimes()
			c.proc.Base.TxnOperator = txnOperator
			c.originSQL = tt.originSQL
			c.debugLogFor19288(tt.err, tt.bsql)
		})
	}
}

func TestPreferPrimaryScopeResult(t *testing.T) {
	c := NewMockCompile(t)
	cleanupErr := process.ErrPipelineEndSignalDeliveryFailed
	executionErr := moerr.NewDuplicateEntryNoCtx("1000000", "")
	joinedExecutionErr := errors.Join(executionErr, context.Canceled)
	joinedDeadlineErr := errors.Join(context.DeadlineExceeded, context.Canceled)
	queryInterrupted := moerr.NewQueryInterrupted(context.Background())
	joinedCancellationErr := errors.Join(context.Canceled, queryInterrupted)
	joinMapCancellationErr := message.NewJoinMapBuildError(context.Canceled).AsError()
	joinMapDeadlineErr := message.NewJoinMapBuildError(context.DeadlineExceeded).AsError()
	internalCancelCtx, cancelInternal := context.WithCancelCause(context.Background())
	cancelInternal(executionErr)
	internalNormalCancelCtx, cancelInternalNormal := context.WithCancelCause(context.Background())
	cancelInternalNormal(process.ErrPipelineStopped)
	activeQueryCtx := context.Background()
	externalCancelCtx, cancelExternal := context.WithCancel(context.Background())
	cancelExternal()
	externalDeadlineCtx, cancelExternalDeadline := context.WithTimeout(context.Background(), 0)
	defer cancelExternalDeadline()
	queryDeadlineCauseCtx, cancelQueryDeadlineCause := context.WithTimeoutCause(
		context.Background(), 0, moerr.CauseInternalExecutorExec)
	defer cancelQueryDeadlineCause()
	pipelineDeadlineCauseCtx, cancelPipelineDeadlineCause := context.WithCancelCause(queryDeadlineCauseCtx)
	defer cancelPipelineDeadlineCause(nil)
	externalCause := moerr.NewInternalErrorNoCtx("client canceled query")
	externalCauseCtx, cancelExternalCause := context.WithCancelCause(context.Background())
	cancelExternalCause(externalCause)
	remoteQueryCtx, cancelRemoteQuery := context.WithCancel(
		context.WithValue(context.Background(), defines.RemoteRunContext{}, true))
	remotePipelineCtx, cancelRemotePipeline := context.WithCancelCause(remoteQueryCtx)
	cancelRemoteQuery()
	defer cancelRemotePipeline(nil)

	// A reader's cancellation, wrapped by its library, as it reaches the
	// scheduler converted locally or after crossing RPC from a remote scope
	// (CI flake in load_data_parquet, #29315).
	readerCanceled := fmt.Errorf("reading magic footer of parquet file: %w (read: 0)", context.Canceled)
	convertedReaderCanceled := moerr.ConvertGoError(context.Background(), readerCanceled)
	remoteMsg := &pipeline.Message{Err: pipeline.EncodedMessageError(context.Background(), readerCanceled)}
	remoteReaderCanceled, ok := remoteMsg.TryToGetMoErr()
	require.True(t, ok)

	tests := []struct {
		name      string
		current   scopeRunResult
		candidate scopeRunResult
		want      error
	}{
		{name: "converted reader cancellation resolves to execution error", current: newScopeRunResultForContext(convertedReaderCanceled, internalCancelCtx, nil), candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "remote reader cancellation resolves to execution error", current: newScopeRunResultForContext(remoteReaderCanceled, internalCancelCtx, nil), candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "first error", candidate: scopeRunResult{err: cleanupErr}, want: cleanupErr},
		{name: "execution error replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "joined execution error replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: joinedExecutionErr}, want: joinedExecutionErr},
		{name: "joined independent deadline replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: joinedDeadlineErr}, want: context.DeadlineExceeded},
		{name: "causal cancellation replaces cleanup fallback with execution error", current: scopeRunResult{err: cleanupErr}, candidate: newScopeRunResultForContext(context.Canceled, internalCancelCtx, nil), want: executionErr},
		{name: "external cancellation replaces cleanup fallback with external cause", current: scopeRunResult{err: cleanupErr}, candidate: newScopeRunResultForContext(context.Canceled, externalCauseCtx, nil), want: externalCause},
		{name: "cleanup fallback does not replace execution error", current: scopeRunResult{err: executionErr}, candidate: scopeRunResult{err: cleanupErr}, want: executionErr},
		{name: "independent canceled failure replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: newScopeRunResultForProcess(context.Canceled, nil), want: context.Canceled},
		{name: "independent interruption replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: queryInterrupted}, want: queryInterrupted},
		{name: "joined independent interruption replaces cleanup fallback", current: scopeRunResult{err: cleanupErr}, candidate: scopeRunResult{err: joinedCancellationErr}, want: joinedCancellationErr},
		{name: "internally canceled sibling resolves to execution error", current: newScopeRunResultForContext(context.Canceled, internalCancelCtx, nil), candidate: scopeRunResult{err: executionErr}, want: executionErr},
		// A reader library's wrapped cancellation (as external readers now
		// return it, see convertReaderError) is still the sibling's cancellation.
		{name: "wrapped reader cancellation resolves to execution error", current: newScopeRunResultForContext(fmt.Errorf("reading magic footer of parquet file: %w (read: 0)", context.Canceled), internalCancelCtx, nil), candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "join map cancellation resolves to execution error", current: newScopeRunResultForContext(joinMapCancellationErr, internalCancelCtx, nil), candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "normal internal cancellation is secondary", current: newScopeRunResultForContext(context.Canceled, internalNormalCancelCtx, activeQueryCtx), candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "internally interrupted sibling resolves to execution error", current: newScopeRunResultForContext(moerr.ConvertGoError(context.Background(), context.Canceled), internalCancelCtx, nil), candidate: scopeRunResult{err: executionErr}, want: executionErr},
		{name: "remote query cancellation remains primary", current: newScopeRunResultForContext(context.Canceled, remotePipelineCtx, remoteQueryCtx), want: context.Canceled},
		{name: "plain external cancellation remains primary", current: newScopeRunResultForContext(context.Canceled, externalCancelCtx, externalCancelCtx), candidate: scopeRunResult{err: executionErr}, want: context.Canceled},
		{name: "external deadline remains primary", current: newScopeRunResultForContext(context.DeadlineExceeded, externalDeadlineCtx, externalDeadlineCtx), candidate: scopeRunResult{err: executionErr}, want: context.DeadlineExceeded},
		{name: "join map deadline remains primary", current: newScopeRunResultForContext(joinMapDeadlineErr, externalDeadlineCtx, externalDeadlineCtx), candidate: scopeRunResult{err: executionErr}, want: context.DeadlineExceeded},
		{name: "query deadline classification survives custom timeout cause", current: newScopeRunResultForContext(context.DeadlineExceeded, pipelineDeadlineCauseCtx, queryDeadlineCauseCtx), candidate: scopeRunResult{err: executionErr}, want: context.DeadlineExceeded},
		{name: "external cancellation cause remains primary", current: newScopeRunResultForContext(context.Canceled, externalCauseCtx, externalCauseCtx), candidate: scopeRunResult{err: executionErr}, want: externalCause},
		{name: "join map external cancellation cause remains primary", current: newScopeRunResultForContext(joinMapCancellationErr, externalCauseCtx, externalCauseCtx), candidate: scopeRunResult{err: executionErr}, want: externalCause},
		{name: "first substantive error remains", current: scopeRunResult{err: executionErr}, candidate: scopeRunResult{err: moerr.NewInternalErrorNoCtx("later")}, want: executionErr},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := c.preferPrimaryScopeResult(tt.current, tt.candidate)
			if errors.Is(tt.want, context.Canceled) || errors.Is(tt.want, context.DeadlineExceeded) {
				require.ErrorIs(t, got.err, tt.want)
			} else {
				require.Same(t, tt.want, got.err)
			}
		})
	}
}

type scopeRunCancelErrorOperator struct {
	*colexec.MockOperator
	cancelCause error
	runErr      error
}

func (op *scopeRunCancelErrorOperator) Call(proc *process.Process) (vm.CallResult, error) {
	proc.Cancel(op.cancelCause)
	return vm.NewCallResult(), op.runErr
}

func TestScopeRunPreservesPrimaryErrorAcrossCancellation(t *testing.T) {
	primaryErr := moerr.NewInternalErrorNoCtx("hash build memory budget exceeded")
	tests := []struct {
		name        string
		cancelCause error
		runErr      error
		want        error
	}{
		{
			name:        "substantive execution error survives normal sibling cancellation",
			cancelCause: process.ErrPipelineStopped,
			runErr:      primaryErr,
			want:        primaryErr,
		},
		{
			name:        "joined execution error survives normal sibling cancellation",
			cancelCause: process.ErrPipelineStopped,
			runErr:      errors.Join(primaryErr, context.Canceled),
			want:        primaryErr,
		},
		{
			name:        "cancellation resolves to substantive pipeline cause",
			cancelCause: primaryErr,
			runErr:      context.Canceled,
			want:        primaryErr,
		},
		{
			name:        "normal internal cancellation remains secondary",
			cancelCause: process.ErrPipelineStopped,
			runErr:      context.Canceled,
			want:        nil,
		},
		{
			name:        "independent operator deadline survives normal cancellation",
			cancelCause: process.ErrPipelineStopped,
			runErr:      context.DeadlineExceeded,
			want:        context.DeadlineExceeded,
		},
		{
			name:        "joined independent deadline survives normal cancellation",
			cancelCause: process.ErrPipelineStopped,
			runErr:      errors.Join(context.DeadlineExceeded, context.Canceled),
			want:        context.DeadlineExceeded,
		},
		{
			name:        "joined cancellation fallout remains secondary",
			cancelCause: process.ErrPipelineStopped,
			runErr: errors.Join(
				context.Canceled,
				moerr.ConvertGoError(context.Background(), context.Canceled)),
			want: nil,
		},
		{
			name:        "joined cancellation fallout resolves to substantive cause",
			cancelCause: primaryErr,
			runErr: errors.Join(
				context.Canceled,
				moerr.ConvertGoError(context.Background(), context.Canceled)),
			want: primaryErr,
		},
		{
			name:        "joined independent deadline survives substantive cancellation cause",
			cancelCause: primaryErr,
			runErr:      errors.Join(context.DeadlineExceeded, context.Canceled),
			want:        context.DeadlineExceeded,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.BuildPipelineContext(context.Background())
			op := &scopeRunCancelErrorOperator{
				MockOperator: colexec.NewMockOperator(),
				cancelCause:  test.cancelCause,
				runErr:       test.runErr,
			}
			scope := &Scope{RootOp: op, Proc: proc}
			compile := &Compile{proc: proc}

			got := scope.Run(compile)
			if test.want == nil {
				require.NoError(t, got)
			} else {
				require.ErrorIs(t, got, test.want)
			}
		})
	}
}

func TestScopeRunPreservesQueryDeadlineClassification(t *testing.T) {
	tests := []struct {
		name   string
		runErr error
	}{
		{name: "deadline", runErr: context.DeadlineExceeded},
		{name: "canceled child", runErr: context.Canceled},
		{name: "query interrupted", runErr: moerr.NewQueryInterrupted(context.Background())},
		{name: "joined deadline and cancellation", runErr: errors.Join(context.DeadlineExceeded, context.Canceled)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			deadlineCtx, cancelDeadline := context.WithTimeoutCause(
				context.Background(), 0, moerr.CauseInternalExecutorExec)
			defer cancelDeadline()
			queryCtx := proc.Base.GetContextBase().BuildQueryCtx(deadlineCtx)
			proc.BuildPipelineContext(queryCtx)

			op := &scopeRunCancelErrorOperator{
				MockOperator: colexec.NewMockOperator(),
				runErr:       test.runErr,
			}
			got := (&Scope{RootOp: op, Proc: proc}).Run(&Compile{proc: proc})
			require.ErrorIs(t, got, context.DeadlineExceeded)
			require.NotErrorIs(t, got, moerr.CauseInternalExecutorExec)

			attached := moerr.AttachCause(deadlineCtx, got)
			require.ErrorIs(t, attached, context.DeadlineExceeded)
			require.ErrorIs(t, attached, moerr.CauseInternalExecutorExec)
		})
	}
}

func TestLockMeta_doLock(t *testing.T) {
	lm := &LockMeta{
		database_table_id: 11230,
		table_table_id:    123123,
		metaTables: map[string]struct{}{
			"test1": {},
		},
		lockDbExe:    nil,
		lockTableExe: nil,
		lockMetaVecs: nil,
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Ctx = context.Background()
	eng := mock_frontend.NewMockEngine(ctrl)

	assert.Error(t, lm.doLock(eng, proc))
}

func TestLockMetaInitRetriesAfterPartialFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(context.Background(), catalog.System_Account)
	eng := mock_frontend.NewMockEngine(ctrl)
	database := mock_frontend.NewMockDatabase(ctrl)
	databaseRel := mock_frontend.NewMockRelation(ctrl)
	tableRel := mock_frontend.NewMockRelation(ctrl)
	lookupErr := moerr.NewInternalErrorNoCtx("lookup mo_tables")

	eng.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, gomock.Any()).Return(database, nil).Times(2)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_DATABASE, gomock.Any()).Return(databaseRel, nil).Times(2)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_TABLES, gomock.Any()).Return(nil, lookupErr).Times(1)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_TABLES, gomock.Any()).Return(tableRel, nil).Times(1)
	databaseRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).Times(1)
	tableRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(2)).Times(1)
	tableRel.EXPECT().Reset(gomock.Any()).Return(nil).Times(1)
	databaseRel.EXPECT().Reset(gomock.Any()).Return(nil).Times(1)

	lm := NewLockMeta()
	require.ErrorIs(t, lm.initLockExe(eng, proc), lookupErr)
	require.Nil(t, lm.lockDbExe)
	require.Nil(t, lm.lockTableExe)
	require.Nil(t, lm.database_rel)
	require.Nil(t, lm.table_rel)

	require.NoError(t, lm.initLockExe(eng, proc))
	require.NotNil(t, lm.lockDbExe)
	require.NotNil(t, lm.lockTableExe)
	require.Same(t, databaseRel, lm.database_rel)
	require.Same(t, tableRel, lm.table_rel)
	require.NoError(t, lm.initLockExe(eng, proc))

	lm.clear(proc)
	proc.Free()
}

func TestCompileClearReleasesLockMetaBeforeProcess(t *testing.T) {
	proc := testutil.NewProcess(t)
	c := allocateNewCompile(proc)
	c.lockMeta = NewLockMeta()
	c.lockMeta.lockMetaVecs = []*vector.Vector{vector.NewVec(types.T_uint32.ToType(), proc.Mp())}

	require.NotPanics(t, c.clear)
	require.Nil(t, c.proc)
	require.Nil(t, c.lockMeta)
}

func TestCompilePreparedApproxPercentilePreflightsBeforeChildScope(t *testing.T) {
	for _, test := range []struct {
		name       string
		descending bool
	}{
		{name: "ordinary"},
		{name: "ordered descending", descending: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := newCompileForShuffleGroupTest(t)
			value := plan.NewColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0, "")
			percentile := &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_text)},
				Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
			}
			bound, err := plan2.BindFuncExprImplByPlanExpr(
				context.Background(), plan2.NameApproxPercentile,
				[]*plan.Expr{value, percentile})
			require.NoError(t, err)
			percentileConfigOf(bound.GetF()).Descending = test.descending

			child := &plan.Node{
				NodeType:    plan.Node_VALUE_SCAN,
				Stats:       &plan.Stats{Dop: 1},
				ProjectList: []*plan.Expr{value},
				TableDef: &plan.TableDef{Cols: []*plan.ColDef{{
					Typ: plan.Type{Id: int32(types.T_int64)},
				}}},
				RowsetData: &plan.RowsetData{Cols: []*plan.ColData{{Data: []*plan.RowsetExpr{{
					Expr: plan2.MakePlan2Int64ConstExprWithType(1),
				}}}}},
			}
			aggregate := &plan.Node{
				NodeType: plan.Node_AGG,
				Children: []int32{0},
				Stats:    &plan.Stats{Dop: 1},
				AggList:  []*plan.Expr{bound},
			}
			nodes := []*plan.Node{child, aggregate}

			compileWithParam := func(param []byte, isNull bool) ([]*Scope, error) {
				params := vector.NewVec(types.T_text.ToType(), c.proc.Mp())
				require.NoError(t, vector.AppendBytes(params, param, isNull, c.proc.Mp()))
				c.proc.SetPrepareParams(params)
				baseline := c.proc.Mp().CurrNB()
				scopes, compileErr := c.compilePlanScope(0, 1, nodes)
				if compileErr != nil {
					// A rejected compile owns nothing; a compiled scope retains
					// its value-scan batch until ReleaseScopes.
					require.Equal(t, baseline, c.proc.Mp().CurrNB())
				}
				c.proc.SetPrepareParams(nil)
				params.Free(c.proc.Mp())
				return scopes, compileErr
			}

			scopes, err := compileWithParam([]byte("1.5"), false)
			require.Nil(t, scopes)
			require.ErrorContains(t, err, "must be finite and in [0,1]")
			require.Empty(t, c.scopes,
				"preflight rejection must happen before any child scope becomes owned")

			scopes, err = compileWithParam(nil, true)
			require.Nil(t, scopes)
			require.ErrorContains(t, err, "cannot be NULL")
			require.Empty(t, c.scopes)

			scopes, err = compileWithParam([]byte("0.25"), false)
			require.NoError(t, err,
				"the same prepared plan must compile after invalid and NULL executions")
			require.NotEmpty(t, scopes)
			ReleaseScopes(scopes)
		})
	}
}

func TestCompileShuffleGroupUsesDistributedPathWhenScopeMcpuDiffersFromDop(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope := newShuffleGroupInputScope(t, 1)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 16)
	for _, resultScope := range result {
		require.IsType(t, &group.Group{}, resultScope.RootOp)
	}
	require.Len(t, result[0].PreScopes, 1)
	require.IsType(t, &shuffle.Shuffle{}, result[0].PreScopes[0].RootOp.GetOperatorBase().GetChildren(0))
}

func TestCompileShuffleGroupSkipsNormalShuffleWithSingleOwner(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(1)
	scope := newShuffleGroupInputScope(t, 1)
	input := scope.RootOp

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	require.Same(t, scope, result[0])
	groupOp, ok := result[0].RootOp.(*group.Group)
	require.True(t, ok)
	require.Same(t, input, groupOp.GetOperatorBase().GetChildren(0),
		"one physical owner must not pay for a one-bucket shuffle and dispatch")
}

func TestCompileShuffleGroupSkipsSingleOwnerWithoutDroppingInputs(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(1)
	inputs := []*Scope{
		newShuffleGroupInputScope(t, 1),
		newShuffleGroupInputScope(t, 1),
	}

	result := c.compileShuffleGroup(aggNode, inputs, nodes)

	require.Len(t, result, 1)
	require.IsType(t, &group.MergeGroup{}, result[0].RootOp)
	require.Len(t, result[0].PreScopes, len(inputs))
	for _, input := range result[0].PreScopes {
		require.IsType(t, &group.Group{},
			input.RootOp.GetOperatorBase().GetChildren(0))
	}
}

func TestCompileShuffleGroupKeepsOrderedSingleOwnerSingleStage(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	c.proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		require.Equal(t, "group_concat_max_len", name)
		require.True(t, system)
		require.False(t, global)
		return int64(1024), nil
	})
	aggNode, nodes := newShuffleGroupTestNodes(1)
	aggNode.AggList = []*plan.Expr{{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{
				ObjName: plan2.NameGroupConcat,
			},
			AggConfig: testOrderedGroupConcatConfig(),
		}},
	}}
	scope := newShuffleGroupInputScope(t, 1)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	groupOp, ok := result[0].RootOp.(*group.Group)
	require.True(t, ok)
	require.True(t, groupOp.NeedEval)
	require.Len(t, result[0].PreScopes, 1)
	require.Same(t, scope, result[0].PreScopes[0])
}

func TestCompileShuffleGroupKeepsNormalShuffleAcrossCNsAtDopOne(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	c.addr = "cn-1:6001"
	c.cnList = engine.Nodes{
		{Id: "cn-1", Addr: "cn-1:6001", Mcpu: 1},
		{Id: "cn-2", Addr: "cn-2:6001", Mcpu: 1},
	}
	aggNode, nodes := newShuffleGroupTestNodes(1)
	scope := newShuffleGroupInputScope(t, 1)
	scope.NodeInfo = c.cnList[0]

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 2,
		"DOP one on each CN still exposes two physical aggregate owners")
	for _, resultScope := range result {
		require.IsType(t, &group.Group{}, resultScope.RootOp)
	}
	require.Len(t, result[0].PreScopes, 1)
	require.IsType(t, &shuffle.Shuffle{},
		result[0].PreScopes[0].RootOp.GetOperatorBase().GetChildren(0))
}

// Remote CNs rebuild the session without coordinator-only state such as
// FOUND_ROWS(), so a group that needs the coordinator must not place its
// owners on other CNs after ensureCoordinatorOnlyFunctions merged its input.
func TestCompileShuffleGroupKeepsCoordinatorOnlyGroupOnCoordinator(t *testing.T) {
	for _, tc := range []struct {
		name  string
		place func(t *testing.T, c *Compile, agg *plan.Node)
		local bool
	}{
		{name: "plain group keeps the distributed shuffle", place: func(*testing.T, *Compile, *plan.Node) {}},
		{name: "aggregate argument", local: true, place: func(t *testing.T, c *Compile, agg *plan.Node) {
			foundRows, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "found_rows", nil)
			require.NoError(t, err)
			maxFn, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "max", []*plan.Expr{foundRows})
			require.NoError(t, err)
			agg.AggList = []*plan.Expr{maxFn}
		}},
		{name: "grouping key", local: true, place: func(t *testing.T, c *Compile, agg *plan.Node) {
			foundRows, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "found_rows", nil)
			require.NoError(t, err)
			agg.GroupBy = append(agg.GroupBy, foundRows)
		}},
		// compileProjection and compileRestrict move these to the coordinator
		// after the group, so the owners keep the distributed shuffle.
		{name: "projection after the group", place: func(t *testing.T, c *Compile, agg *plan.Node) {
			foundRows, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "found_rows", nil)
			require.NoError(t, err)
			agg.ProjectList = []*plan.Expr{plan2.DeepCopyExpr(agg.GroupBy[0]), foundRows}
		}},
		{name: "having after the group", place: func(t *testing.T, c *Compile, agg *plan.Node) {
			foundRows, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "found_rows", nil)
			require.NoError(t, err)
			zero := plan2.MakePlan2Int64ConstExprWithType(0)
			positive, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, ">", []*plan.Expr{foundRows, zero})
			require.NoError(t, err)
			agg.FilterList = []*plan.Expr{positive}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleGroupTest(t)
			c.addr = "cn-1:6001"
			c.execType = plan2.ExecTypeAP_MULTICN
			c.cnList = engine.Nodes{
				{Id: "cn-1", Addr: "cn-1:6001", Mcpu: 4},
				{Id: "cn-2", Addr: "cn-2:6001", Mcpu: 4},
			}
			aggNode, nodes := newShuffleGroupTestNodes(4)
			tc.place(t, c, aggNode)
			scope := newShuffleGroupInputScope(t, 1)
			scope.NodeInfo = c.cnList[1]
			scope.NodeInfo.Mcpu = 1

			inputs := c.ensureCoordinatorOnlyFunctions(aggNode, []*Scope{scope})
			result := c.compileShuffleGroup(aggNode, inputs, nodes)

			owners := map[string]int{}
			all := requireConnectedScopes(t, result)
			require.Contains(t, all, scope, "the input must stay attached below the owners")
			for _, s := range all {
				if g, ok := s.RootOp.(*group.Group); ok && g.NeedEval {
					owners[s.NodeInfo.Addr]++
				}
			}
			if !tc.local {
				require.Len(t, owners, 2,
					"a group without coordinator-only functions keeps one owner per CN")
				return
			}
			require.Equal(t, map[string]int{c.addr: int(aggNode.Stats.Dop)}, owners,
				"every aggregate owner runs on the coordinator, which keeps the DOP")
			for _, s := range result {
				require.Equal(t, c.addr, s.NodeInfo.Addr)
			}
		})
	}
}

func TestCompileShuffleGroupSupportsOrderedGroupConcat(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	c.proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		require.Equal(t, "group_concat_max_len", name)
		require.True(t, system)
		require.False(t, global)
		return int64(1024), nil
	})
	aggNode, nodes := newShuffleGroupTestNodes(16)
	aggNode.AggList = []*plan.Expr{{
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{
				ObjName: plan2.NameGroupConcat,
				Obj:     aggexec.AggIdOfGroupConcat,
			},
			AggConfig: testOrderedGroupConcatConfig(),
		}},
	}}
	scope := newShuffleGroupInputScope(t, 1)

	require.True(t, hasSingleStageAggregate(aggNode))
	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 16)
	for _, resultScope := range result {
		groupOp, ok := resultScope.RootOp.(*group.Group)
		require.True(t, ok)
		require.True(t, groupOp.NeedEval)
	}
	require.IsType(t, &shuffle.Shuffle{}, result[0].PreScopes[0].RootOp.GetOperatorBase().GetChildren(0))
}

func TestMaterializedViewReadValidationGuards(t *testing.T) {
	c := NewMockCompile(t)

	// A compile without a query plan is a valid path for utility/internal
	// statements and must not attempt MV catalog validation.
	require.NoError(t, c.validateMaterializedViewReads())
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{}}}
	require.NoError(t, c.validateMaterializedViewReads())

}

func TestCompilePartitionTopNPhysicalTopology(t *testing.T) {
	newNode := func() *plan.Node {
		return &plan.Node{
			NodeType: plan.Node_PARTITION,
			OrderBy: []*plan.OrderBySpec{
				{Expr: &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}},
				{Expr: &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}},
			},
			Limit:            plan2.MakePlan2Uint64ConstExprWithType(1),
			PartitionByCount: 1,
		}
	}

	t.Run("v18 coalesces candidates for window", func(t *testing.T) {
		c := newCompileForShuffleGroupTest(t)
		rt := runtime.ServiceRuntime(c.proc.GetService())
		defer rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion19)

		partitionScopes := c.compilePartition(newNode(), []*Scope{newShuffleGroupInputScope(t, 1)})
		require.Len(t, partitionScopes, 1)
		physicalPartition := partitionScopes[0].RootOp.(*partitionop.Partition)
		require.NotNil(t, physicalPartition.Limit)
		require.True(t, physicalPartition.PreReduce)
		partitionScopes[0].setRootOperator(projection.NewArgument())

		windowScopes := c.compileWin(&plan.Node{}, partitionScopes)
		physicalWindow := windowScopes[0].RootOp.(*windowop.Window)
		require.True(t, physicalWindow.PartitionTopN)
	})

}

func TestCompileHashPartitionPhysicalTopology(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	node := &plan.Node{
		NodeType:           plan.Node_PARTITION,
		PartitionAlgorithm: plan.Node_PARTITION_ALGORITHM_HASH,
		SpillMem:           4096,
		OrderBy: []*plan.OrderBySpec{{
			Expr: &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}},
		}},
	}
	left := newShuffleGroupInputScope(t, 1)
	right := newShuffleGroupInputScope(t, 1)

	result := c.compilePartition(node, []*Scope{left, right})

	require.Len(t, result, 1)
	physical, ok := result[0].RootOp.(*partitionop.Partition)
	require.True(t, ok)
	require.Equal(t, plan.Node_PARTITION_ALGORITHM_HASH, physical.Algorithm)
	require.Equal(t, int64(4096), physical.SpillMem)
	require.Len(t, result[0].PreScopes, 2)
	for _, input := range result[0].PreScopes {
		// newMergeScope adds a Connector over the previous input root. HASH must
		// leave that previous root untouched instead of adding local Order.
		require.IsType(t, &colexec.MockOperator{}, input.RootOp.GetOperatorBase().GetChildren(0))
	}
}

func TestCompileOrderedSetPercentileUsesSingleStageForNonShuffleMerge(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	aggNode.Stats.HashmapStats = nil
	aggNode.AggList = []*plan.Expr{plan.NewFunctionExpr(plan.Type{}, &plan.ObjectRef{ObjName: plan2.NamePercentileCont, Obj: aggexec.AggIdOfPercentileCont}, []*plan.Expr{
		aggNode.GroupBy[0],
		plan2.MakePlan2Float64ConstExprWithType(0.5),
	})}
	scope1 := newShuffleGroupInputScope(t, 1)
	scope2 := newShuffleGroupInputScope(t, 1)

	require.True(t, hasSingleStageAggregate(aggNode))
	result := c.compileOrderedAggregateSingleStage(aggNode, []*Scope{scope1, scope2}, nodes)

	require.Len(t, result, 1)
	groupOp, ok := result[0].RootOp.(*group.Group)
	require.True(t, ok)
	require.True(t, groupOp.NeedEval)
	require.Len(t, result[0].PreScopes, 2)
	require.Contains(t, result[0].PreScopes, scope1)
	require.Contains(t, result[0].PreScopes, scope2)
}

func TestCompileShuffleGroupUsesDistributedPathWhenInputScopesNotSingle(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope1 := newShuffleGroupInputScope(t, 1)
	scope2 := newShuffleGroupInputScope(t, 1)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope1, scope2}, nodes)

	require.Len(t, result, 16)
	for _, resultScope := range result {
		require.IsType(t, &group.Group{}, resultScope.RootOp)
	}
	require.Len(t, result[0].PreScopes, 1)
	for _, input := range result[0].PreScopes {
		require.IsType(t, &shuffle.Shuffle{}, input.RootOp.GetOperatorBase().GetChildren(0))
	}
}

func TestCompileShuffleGroupUsesLocalPathWhenScopeMcpuMatchesDop(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope := newShuffleGroupInputScope(t, 16)

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	require.Same(t, scope, result[0])
	require.IsType(t, &group.Group{}, result[0].RootOp)
	shuffleOp, ok := result[0].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
	require.True(t, ok)
	require.Equal(t, int32(16), shuffleOp.BucketNum)
	require.Equal(t, int32(0), shuffleOp.CurrentShuffleIdx)
}

func TestCompileShuffleGroupKeepsNestedShuffleLocal(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	aggNode, nodes := newShuffleGroupTestNodes(16)
	scope := newShuffleGroupInputScope(t, 16)
	inner := shuffle.NewArgument()
	inner.BucketNum = 16
	scope.setRootOperator(inner)
	scope.setRootOperator(colexec.NewMockOperator())

	result := c.compileShuffleGroup(aggNode, []*Scope{scope}, nodes)

	require.Len(t, result, 1)
	require.Same(t, scope, result[0])
	require.IsType(t, &group.Group{}, result[0].RootOp)
	outer, ok := result[0].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
	require.True(t, ok)
	require.False(t, outer.DrainAllBuckets)
	middle := outer.GetOperatorBase().GetChildren(0)
	nestedInner, ok := middle.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
	require.True(t, ok)
	require.False(t, nestedInner.DrainAllBuckets)
}

func TestCompileShuffleJoinKeepsNestedShuffleLocal(t *testing.T) {
	const dop = int32(16)
	for _, nestedSide := range []string{"probe", "build"} {
		t.Run(nestedSide, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: int(dop)}})
			node := newShuffleJoinTestNode(dop)
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			probe := newShuffleJoinTestScope(t, c.cnList[0], int(dop))
			build := newShuffleJoinTestScope(t, c.cnList[0], int(dop))

			inner := shuffle.NewArgument()
			inner.BucketNum = dop
			if nestedSide == "probe" {
				probe.setRootOperator(inner)
				probe.setRootOperator(colexec.NewMockOperator())
			} else {
				build.setRootOperator(inner)
				build.setRootOperator(colexec.NewMockOperator())
			}

			result := c.compileShuffleJoin(node, left, right, []*Scope{probe}, []*Scope{build})

			require.Len(t, result, 1,
				"the asynchronous local exchange permits nested fixed-bucket shuffles")
			require.Same(t, probe, result[0])
			_, probeIsDispatch := probe.RootOp.(*dispatch.Dispatch)
			_, buildIsDispatch := build.RootOp.(*dispatch.Dispatch)
			require.False(t, probeIsDispatch)
			require.False(t, buildIsDispatch)
		})
	}
}

func TestCompileShuffleJoinKeepsReusableLocalShuffle(t *testing.T) {
	const dop = int32(4)
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: int(dop)}})
	node := newShuffleJoinTestNode(dop)
	left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
	right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
	probe := newShuffleJoinTestScope(t, c.cnList[0], int(dop))
	build := newShuffleJoinTestScope(t, c.cnList[0], int(dop))
	inner := shuffle.NewArgument()
	inner.BucketNum = dop
	probe.setRootOperator(inner)

	result := c.compileShuffleJoin(node, left, right, []*Scope{probe}, []*Scope{build})

	require.Len(t, result, 1,
		"reusing an existing probe partition must keep the single local fast path")
}

func TestCompileRecursiveProbeJoinUsesUnshuffledBroadcast(t *testing.T) {
	nodes := engine.Nodes{
		{Addr: "cn1:6001", Mcpu: 1},
		{Addr: "cn2:6001", Mcpu: 1},
	}
	c := newCompileForShuffleJoinTest(t, nodes)
	c.execType = plan2.ExecTypeAP_MULTICN

	node := newShuffleJoinTestNode(1)
	node.Stats.HashmapStats.Shuffle = false
	node.Stats.HashmapStats.ShuffleColIdx = -1
	left := &plan.Node{Stats: &plan.Stats{Outcnt: 10}}
	right := &plan.Node{Stats: &plan.Stats{Outcnt: 20}}

	probe := newShuffleJoinTestScope(t, nodes[0], 1)
	probe.setRootOperator(mergerecursive.NewArgument())
	build := newShuffleJoinTestScope(t, nodes[1], 1)

	result := c.compileJoin(node, left, right, []*Scope{probe}, []*Scope{build})
	t.Cleanup(func() { ReleaseScopes(result) })

	require.Len(t, result, 1)
	require.Same(t, probe, result[0], "broadcast join keeps the recursive probe scope")
	require.True(t, scopesContainOperator(result, vm.MergeRecursive))
	require.False(t, scopesContainOperator(result, vm.Shuffle))
}

func TestCompileLocalShuffleJoinOnlySkipsProvenProbeShuffle(t *testing.T) {
	const dop = int32(4)
	tests := []struct {
		name             string
		method           plan.ShuffleMethod
		shuffleType      plan.ShuffleType
		wantProbeShuffle bool
	}{
		{
			name:             "normal strategy repartitions probe",
			method:           plan.ShuffleMethod_Normal,
			wantProbeShuffle: true,
		},
		{
			name:             "normal range strategy repartitions probe",
			method:           plan.ShuffleMethod_Normal,
			shuffleType:      plan.ShuffleType_Range,
			wantProbeShuffle: true,
		},
		{
			name:   "proved reuse keeps probe partition",
			method: plan.ShuffleMethod_Reuse,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cn := engine.Node{Addr: "cn1:6001", Mcpu: int(dop)}
			c := newCompileForShuffleJoinTest(t, engine.Nodes{cn})
			node := newShuffleJoinTestNode(dop)
			node.Stats.HashmapStats.ShuffleMethod = tt.method
			node.Stats.HashmapStats.ShuffleType = tt.shuffleType
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			probe := newShuffleJoinTestScope(t, cn, int(dop))
			build := newShuffleJoinTestScope(t, cn, int(dop))
			originalProbeRoot := probe.RootOp

			result := c.compileLocalShuffleJoin(
				node, left, right, []*Scope{probe}, []*Scope{build},
			)

			require.Len(t, result, 1)
			probeInput := result[0].RootOp.GetOperatorBase().GetChildren(0)
			if tt.wantProbeShuffle {
				require.IsType(t, &shuffle.Shuffle{}, probeInput)
				probeShuffle := probeInput.(*shuffle.Shuffle)
				require.Equal(t, int32(tt.shuffleType), probeShuffle.ShuffleType)
				require.Same(t, originalProbeRoot, probeInput.GetOperatorBase().GetChildren(0))
			} else {
				require.Same(t, originalProbeRoot, probeInput)
			}
		})
	}
}

func TestCompileShuffleJoinDistributesSinkScanHashbuild(t *testing.T) {
	const dop = int32(2)
	tests := []struct {
		name        string
		joinType    plan.Node_JoinType
		isRightJoin bool
		sinkOnBuild bool
	}{
		{
			name:     "probe-side sink inner join",
			joinType: plan.Node_INNER,
		},
		{
			name:        "build-side sink right dedup join",
			joinType:    plan.Node_DEDUP,
			isRightJoin: true,
			sinkOnBuild: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			nodes := engine.Nodes{
				{Id: "cn-local", Addr: "cn-local:6001", Mcpu: int(dop)},
				{Id: "cn-remote", Addr: "cn-remote:6001", Mcpu: int(dop)},
			}
			c := newCompileForShuffleJoinTest(t, nodes)
			c.execType = plan2.ExecTypeAP_MULTICN
			node := newShuffleJoinTestNode(dop)
			node.JoinType = test.joinType
			node.IsRightJoin = test.isRightJoin
			if test.joinType == plan.Node_DEDUP {
				node.DedupJoinCtx = &plan.DedupJoinCtx{}
			}
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}

			sinkMerge := merge.NewArgument().WithSinkScan(true)
			sinkRoot := projection.NewArgument()
			sinkRoot.AppendChild(sinkMerge)
			probe := newShuffleJoinTestScope(t, nodes[1], 1)
			build := newShuffleJoinTestScope(t, nodes[1], 1)
			var sinkScope *Scope
			if test.sinkOnBuild {
				build = newShuffleJoinTestScope(t, nodes[0], 1)
				sinkScope = build
			} else {
				probe = newShuffleJoinTestScope(t, nodes[0], 1)
				sinkScope = probe
			}
			sinkScope.RootOp = sinkRoot

			result := c.compileShuffleJoin(node, left, right, []*Scope{probe}, []*Scope{build})

			require.Len(t, result, len(nodes)*int(dop))
			hashbuildByCN := make(map[string]int)
			for _, scope := range result {
				require.NotNil(t, scope)
				require.NotEmpty(t, scope.PreScopes)
				require.IsType(t, &hashbuild.HashBuild{}, scope.PreScopes[0].RootOp)
				hashbuildByCN[scope.NodeInfo.Addr]++
				if scope.NodeInfo.Addr == nodes[1].Addr {
					_, hasSinkScan := sinkScanDependencyNode([]*Scope{scope})
					require.False(t, hasSinkScan,
						"the in-process SINK_SCAN dependency must never enter a remote scope tree")
				}
			}
			require.Equal(t, int(dop), hashbuildByCN[nodes[0].Addr])
			require.Equal(t, int(dop), hashbuildByCN[nodes[1].Addr])

			sinkDispatch, ok := sinkScope.RootOp.(*dispatch.Dispatch)
			require.True(t, ok)
			require.Len(t, sinkDispatch.LocalRegs, int(dop))
			require.Len(t, sinkDispatch.RemoteRegs, int(dop))

			localSinkOwners := 0
			for _, scope := range result {
				_, hasSinkScan := sinkScanDependencyNode([]*Scope{scope})
				if hasSinkScan {
					localSinkOwners++
					require.Equal(t, nodes[0].Addr, scope.NodeInfo.Addr)
				}
			}
			require.Equal(t, 1, localSinkOwners,
				"the local SINK_SCAN producer must be started by exactly one receiver tree")

			grouped := c.groupShuffleBucketsByCNIfNeeded(result)
			require.Len(t, grouped, len(nodes))
			for _, scope := range grouped {
				if scope.NodeInfo.Addr == nodes[1].Addr {
					require.True(t, checkPipelineStandaloneExecutableAtRemote(scope),
						"the remote CN bucket group must own every local receiver targeted by its dispatch")
				}
			}
		})
	}
}

// A join whose ON list needs the coordinator must not shuffle its inputs back
// out to the query workers after ensureCoordinatorOnlyFunctions merged them.
func TestCompileJoinKeepsCoordinatorOnlyJoinOnCoordinator(t *testing.T) {
	for _, tc := range []struct {
		dop             int32
		coordinatorOnly bool
		lazyProbe       bool
		lazyBuild       bool
	}{{2, false, false, false}, {2, true, false, false}, {1, true, false, false},
		{1, true, true, false}, {1, true, false, true}} {
		dop, coordinatorOnly, lazyProbe, lazyBuild := tc.dop, tc.coordinatorOnly, tc.lazyProbe, tc.lazyBuild
		t.Run(fmt.Sprintf("dop %d coordinator only %v lazy probe %v lazy build %v",
			dop, coordinatorOnly, lazyProbe, lazyBuild), func(t *testing.T) {
			workers := engine.Nodes{
				{Id: "cn-1", Addr: "cn-1:6001", Mcpu: int(dop)},
				{Id: "cn-2", Addr: "cn-2:6001", Mcpu: int(dop)},
			}
			c := newCompileForShuffleJoinTest(t, workers)
			c.execType = plan2.ExecTypeAP_MULTICN
			node := newShuffleJoinTestNode(dop)
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			if coordinatorOnly {
				foundRows, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "found_rows", nil)
				require.NoError(t, err)
				zero := plan2.MakePlan2Int64ConstExprWithType(0)
				positive, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, ">", []*plan.Expr{foundRows, zero})
				require.NoError(t, err)
				node.OnList = append(node.OnList, positive)
			}
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			probe := c.ensureCoordinatorOnlyFunctions(node,
				[]*Scope{newShuffleJoinTestScope(t, workers[1], 1)})
			if lazyProbe {
				// A LIMIT over UNION ALL starts only its own branches.
				probe[0].LazyPreScopes = true
			}
			probePreScopes := len(probe[0].PreScopes)
			build := c.ensureCoordinatorOnlyFunctions(node,
				[]*Scope{newShuffleJoinTestScope(t, workers[1], 1)})
			// A lazy build owner is started by the join itself.
			build[0].LazyPreScopes = lazyBuild

			result := c.compileJoin(node, left, right, probe, build)

			joinCNs := map[string]bool{}
			shuffleBuilds := 0
			for _, s := range requireConnectedScopes(t, result) {
				if s.RootOp == nil {
					continue
				}
				switch s.RootOp.OpType() {
				case vm.HashJoin:
					joinCNs[s.NodeInfo.Addr] = true
				case vm.HashBuild:
					if s.RootOp.(*hashbuild.HashBuild).IsShuffle {
						shuffleBuilds++
					}
				}
			}
			require.Equal(t, int(dop)*len(joinCNs), shuffleBuilds,
				"each bucket keeps a shuffle build, which can spill")
			var shuffles []*shuffle.Shuffle
			var collect func(vm.Operator)
			collect = func(op vm.Operator) {
				if sh, ok := op.(*shuffle.Shuffle); ok {
					shuffles = append(shuffles, sh)
				}
				for _, child := range op.GetOperatorBase().Children {
					collect(child)
				}
			}
			for _, s := range requireConnectedScopes(t, result) {
				if s.RootOp != nil {
					collect(s.RootOp)
				}
			}
			require.NotEmpty(t, shuffles)
			for _, sh := range shuffles {
				require.Equal(t, int32(int(dop)*len(joinCNs)), sh.BucketNum,
					"every shuffle bucket must have a join owner")
			}
			if !coordinatorOnly {
				require.Len(t, joinCNs, 2, "an ordinary join keeps its shuffle across CNs")
				return
			}
			require.Equal(t, map[string]bool{c.addr: true}, joinCNs,
				"every join owner must run on the coordinator")
			require.True(t, node.Stats.HashmapStats.Shuffle,
				"the plan keeps its shuffle; only the placement changes")
			if lazyProbe {
				require.Len(t, probe[0].PreScopes, probePreScopes,
					"a lazy UNION ALL owner must not receive the build it never starts")
			} else if dop == 1 {
				require.False(t, scopesContainOperator(result, vm.Dispatch),
					"inputs that already match the DOP keep the local shuffle")
			}
		})
	}
}

func TestCompileJoinGroupsExternalSinkScanOwner(t *testing.T) {
	const dop = int32(2)
	for _, workerCount := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d scheduled workers", workerCount), func(t *testing.T) {
			workers := make(engine.Nodes, workerCount)
			for i := range workers {
				workers[i] = engine.Node{
					Id:   fmt.Sprintf("cn-remote-%d", i),
					Addr: fmt.Sprintf("cn-remote-%d:6001", i),
					Mcpu: int(dop),
				}
			}
			owner := engine.Node{
				Id:   "cn-sink-owner",
				Addr: "cn-sink-owner:6001",
				Mcpu: int(dop),
			}
			c := newCompileForShuffleJoinTest(t, workers)
			c.addr = owner.Addr
			c.execType = plan2.ExecTypeAP_MULTICN

			node := newShuffleJoinTestNode(dop)
			node.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
			left := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			right := &plan.Node{Stats: &plan.Stats{Dop: dop}}
			sinkMerge := merge.NewArgument().WithSinkScan(true)
			sinkRoot := projection.NewArgument()
			sinkRoot.AppendChild(sinkMerge)
			probe := newShuffleJoinTestScope(t, owner, 1)
			probe.RootOp = sinkRoot
			build := newShuffleJoinTestScope(t, workers[0], 1)

			buckets := c.compileJoin(node, left, right, []*Scope{probe}, []*Scope{build})
			require.Len(t, buckets, (workerCount+1)*int(dop))

			grouped := c.groupShuffleBucketsByCNIfNeeded(buckets)
			require.Len(t, grouped, workerCount+1)

			groupedByCN := make(map[string]*Scope, len(grouped))
			sinkOwnerGroups := 0
			for _, scope := range grouped {
				groupedByCN[scope.NodeInfo.Addr] = scope
				_, hasSinkScan := sinkScanDependencyNode([]*Scope{scope})
				if hasSinkScan {
					sinkOwnerGroups++
					require.Equal(t, owner.Addr, scope.NodeInfo.Addr)
				}
			}
			require.Equal(t, 1, sinkOwnerGroups)
			require.Contains(t, groupedByCN, owner.Addr)
			for _, worker := range workers {
				remoteGroup, ok := groupedByCN[worker.Addr]
				require.True(t, ok)
				require.True(t, checkPipelineStandaloneExecutableAtRemote(remoteGroup),
					"each remote CN group must own every receiver targeted by its local dispatches")
			}
		})
	}
}

func TestCompileMergeGroupDistinctTopology(t *testing.T) {
	var containsGroup func(vm.Operator) bool
	containsGroup = func(op vm.Operator) bool {
		if _, ok := op.(*group.Group); ok {
			return true
		}
		for _, child := range op.GetOperatorBase().Children {
			if containsGroup(child) {
				return true
			}
		}
		return false
	}
	makeAgg := func(name string, id int32, distinct bool, arg *plan.Expr) *plan.Expr {
		encoded := function.EncodeOverloadID(id, 0)
		if distinct {
			encoded = int64(uint64(encoded) | uint64(function.Distinct))
		}
		return plan.NewFunctionExpr(plan.Type{Id: int32(types.T_int64)}, &plan.ObjectRef{Obj: encoded, ObjName: name}, []*plan.Expr{arg})
	}

	t.Run("mixed count distinct uses local parallel groups", func(t *testing.T) {
		c := newCompileForShuffleGroupTest(t)
		node, nodes := newShuffleGroupTestNodes(2)
		arg := nodes[0].ProjectList[0]
		node.AggList = []*plan.Expr{
			makeAgg("count", function.COUNT, false, arg),
			makeAgg("count", function.COUNT, true, arg),
		}
		scopes := []*Scope{
			newShuffleGroupInputScope(t, 1),
			newShuffleGroupInputScope(t, 1),
		}

		requiresSingleStage := plan2.RequiresSingleStageDistinctAgg(node)
		require.False(t, requiresSingleStage)
		result := c.compileMergeGroup(node, scopes, nodes, requiresSingleStage)

		require.Len(t, result, 1)
		for _, scope := range scopes {
			require.True(t, containsGroup(scope.RootOp),
				"each input worker should aggregate before MergeGroup")
		}
	})

	t.Run("unsupported distinct keeps one group", func(t *testing.T) {
		c := newCompileForShuffleGroupTest(t)
		node, nodes := newShuffleGroupTestNodes(2)
		arg := nodes[0].ProjectList[0]
		node.AggList = []*plan.Expr{makeAgg("avg", function.AVG, true, arg)}
		scopes := []*Scope{
			newShuffleGroupInputScope(t, 1),
			newShuffleGroupInputScope(t, 1),
		}

		requiresSingleStage := plan2.RequiresSingleStageDistinctAgg(node)
		require.True(t, requiresSingleStage)
		result := c.compileMergeGroup(node, scopes, nodes, requiresSingleStage)

		require.Len(t, result, 1)
		for _, scope := range scopes {
			require.False(t, containsGroup(scope.RootOp))
		}
		require.Len(t, result[0].PreScopes, 1)
		require.True(t, containsGroup(result[0].PreScopes[0].RootOp),
			"non-mergeable DISTINCT states must share one Group operator")
	})
}

func TestCompileLocalPreAggregationKeepsEveryInputScope(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	local, nodes := newShuffleGroupTestNodes(4)
	local.Stats.HashmapStats.Shuffle = false
	local.ProjectList = []*plan.Expr{plan.NewColExpr(plan.Type{}, -1, 0, "")}
	final := &plan.Node{
		NodeType: plan.Node_AGG,
		Stats: &plan.Stats{Dop: 4, HashmapStats: &plan.HashMapStats{
			Shuffle:       true,
			ShuffleColIdx: 0,
			ShuffleType:   plan.ShuffleType_Hash,
		}},
		Children: []int32{1},
		GroupBy:  []*plan.Expr{plan.NewColExpr(plan.Type{}, 0, 0, "")},
	}
	require.True(t, isLocalPreAggregationGroup(final, local))
	final.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Reuse
	require.False(t, isLocalPreAggregationGroup(final, local),
		"reusing the child's partition must preserve the child's complete aggregation")
	final.Stats.HashmapStats.ShuffleMethod = plan.ShuffleMethod_Normal
	final.Stats.HashmapStats.Shuffle = false
	require.False(t, isLocalPreAggregationGroup(final, local),
		"a downstream complete Group is required before localizing its child")
	final.Stats.HashmapStats.Shuffle = true
	final.GroupBy[0].GetCol().ColPos = 1
	require.False(t, isLocalPreAggregationGroup(final, local),
		"the downstream Group must reproduce every child key position exactly")
	final.GroupBy[0].GetCol().ColPos = 0
	inputs := []*Scope{
		newShuffleGroupInputScope(t, 1),
		newShuffleGroupInputScope(t, 1),
		newShuffleGroupInputScope(t, 1),
		newShuffleGroupInputScope(t, 1),
	}
	inputRoots := make([]vm.Operator, len(inputs))
	for i := range inputs {
		inputRoots[i] = inputs[i].RootOp
	}

	result := c.compileLocalGroupBy(local, final, inputs, nodes)

	require.Len(t, result, 4,
		"local pre-dedup output must remain parallel for the parent exchange")
	for i := range result {
		require.Same(t, inputs[i], result[i])
		groupOp, ok := result[i].RootOp.(*group.Group)
		require.True(t, ok)
		require.False(t, groupOp.NeedEval)
		require.Same(t, inputRoots[i], groupOp.GetOperatorBase().GetChildren(0))
		require.Empty(t, result[i].PreScopes,
			"a local-only Group must not introduce a MergeGroup scope")
	}

	nodes = append(nodes, local)
	owners := c.compileShuffleGroup(final, result, nodes)
	require.Len(t, owners, 4)
	for _, owner := range owners {
		require.IsType(t, &group.Group{}, owner.RootOp,
			"the parent exchange must retain four final pair owners")
	}
}

func newLocalPreAggregationTestNodes() (*plan.Node, *plan.Node, []*plan.Node) {
	local, nodes := newShuffleGroupTestNodes(4)
	input := nodes[0]
	input.Stats.Outcnt = 8_000_000
	key := plan2.DeepCopyExpr(local.GroupBy[0])
	key.GetCol().ColPos = 1
	input.ProjectList = []*plan.Expr{
		{Typ: plan.Type{Id: int32(types.T_int32)}},
		plan2.DeepCopyExpr(key),
	}
	local.NodeId = 1
	local.GroupBy = []*plan.Expr{key}
	local.ProjectList = []*plan.Expr{plan.NewColExpr(key.Typ, -1, 0, "")}
	local.Stats.Outcnt = 2_000_000
	local.Stats.HashmapStats.Shuffle = false
	final := &plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{1},
		Stats: &plan.Stats{Dop: 4, HashmapStats: &plan.HashMapStats{
			Shuffle: true, ShuffleColIdx: 0, ShuffleType: plan.ShuffleType_Hash,
		}},
		GroupBy: []*plan.Expr{plan.NewColExpr(key.Typ, 0, 0, "")},
	}
	return local, final, append(nodes, local)
}

func TestCompileLocalPreAggregationPhysicalSelection(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mcpu         int
		sources      int
		targets      int
		remoteSource bool
		partial      bool
		dop          int32
		coordinator  bool
		wantOmit     bool
	}{
		{name: "packed local shuffle", mcpu: 4, sources: 1, targets: 1, dop: 4, wantOmit: true},
		{name: "parallel local sources", mcpu: 1, sources: 4, targets: 1, dop: 4, wantOmit: true},
		{name: "local dispatch fallback", mcpu: 1, sources: 1, targets: 1, dop: 4, wantOmit: true},
		{name: "distributed targets", mcpu: 1, sources: 1, targets: 2, dop: 4},
		{name: "remote source to local target", mcpu: 1, sources: 1, targets: 1, remoteSource: true, dop: 4},
		{name: "single owner", mcpu: 1, sources: 1, targets: 1, dop: 1},
		{name: "one worker on each of two CNs", mcpu: 1, sources: 1, targets: 2, dop: 1},
		{name: "metadata partial results", mcpu: 4, sources: 1, targets: 1, dop: 4, partial: true},
		{name: "parent coordinator projection", mcpu: 4, sources: 1, targets: 1, dop: 4, coordinator: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleGroupTest(t)
			c.addr = "127.0.0.1:18000"
			// Placement, rather than this nominal classification, owns selection.
			c.execType = plan2.ExecTypeAP_MULTICN
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 4}}
			if tc.targets == 2 {
				c.cnList = append(c.cnList, engine.Node{Addr: "127.0.0.1:18001", Mcpu: 4})
			}
			local, final, nodes := newLocalPreAggregationTestNodes()
			local.Stats.Dop, final.Stats.Dop = tc.dop, tc.dop
			if tc.coordinator {
				c.addr = "127.0.0.1:18002"
				fn, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "found_rows", nil)
				require.NoError(t, err)
				final.ProjectList = []*plan.Expr{plan2.DeepCopyExpr(local.ProjectList[0]), fn}
			}
			beforeLocal, err := local.Marshal()
			require.NoError(t, err)
			beforeFinal, err := final.Marshal()
			require.NoError(t, err)
			inputs := make([]*Scope, tc.sources)
			for i := range inputs {
				inputs[i] = newShuffleGroupInputScope(t, tc.mcpu)
				inputs[i].HasPartialResults = tc.partial
				if tc.remoteSource {
					inputs[i].NodeInfo.Addr = "127.0.0.1:18001"
				}
			}
			result := c.compileLocalGroupBy(local, final, inputs, nodes)
			require.Len(t, result, tc.sources)
			for i, source := range result {
				require.Same(t, inputs[i], source)
				if tc.wantOmit {
					proj, ok := source.RootOp.(*projection.Projection)
					require.True(t, ok)
					require.Equal(t, local.GroupBy, proj.ProjectList)
					require.NotSame(t, local.GroupBy[0], proj.ProjectList[0])
					require.Equal(t, int32(1), proj.ProjectList[0].GetCol().ColPos,
						"raw key slot 1 must be projected into final key slot 0")
				} else {
					op, ok := source.RootOp.(*group.Group)
					require.True(t, ok)
					require.False(t, op.NeedEval)
				}
			}
			if tc.coordinator {
				relocated := c.ensureCoordinatorOnlyFunctions(final, result)
				require.Len(t, relocated, 1)
				require.NotSame(t, result[0], relocated[0])
				require.Equal(t, c.addr, relocated[0].NodeInfo.Addr)
				require.IsType(t, &group.Group{}, result[0].RootOp.GetOperatorBase().GetChildren(0),
					"local reduction must precede the parent coordinator transfer")
			}
			if tc.wantOmit || tc.targets == 2 || tc.remoteSource {
				owners := c.compileShuffleGroup(final, result, nodes)
				ownerSlots := 0
				for _, owner := range owners {
					ownerSlots += owner.NodeInfo.Mcpu
					op, ok := owner.RootOp.(*group.Group)
					require.True(t, ok)
					require.True(t, op.NeedEval)
					require.Equal(t, int32(0), op.GroupBy[0].GetCol().ColPos)
				}
				targets := tc.targets
				if tc.remoteSource {
					targets++ // a source only starts below an owner on its own CN
				}
				require.Equal(t, targets*int(tc.dop), ownerSlots)
				all := requireConnectedScopes(t, owners)
				for _, input := range inputs {
					require.Contains(t, all, input)
				}
			}
			afterLocal, err := local.Marshal()
			require.NoError(t, err)
			afterFinal, err := final.Marshal()
			require.NoError(t, err)
			require.Equal(t, beforeLocal, afterLocal, "physical selection must not mutate a reusable plan")
			require.Equal(t, beforeFinal, afterFinal)
		})
	}
}

func TestLocalPreAggregationOmissionGuards(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(local, final, input *plan.Node, source *Scope)
		want   bool
	}{
		{name: "inclusive size and ratio", want: true},
		{name: "below size", change: func(l, _, _ *plan.Node, _ *Scope) { l.Stats.Outcnt-- }},
		{name: "below ratio", change: func(_, _, in *plan.Node, _ *Scope) { in.Stats.Outcnt++ }},
		{name: "missing input stats", change: func(_, _, in *plan.Node, _ *Scope) { in.Stats = nil }},
		{name: "missing group stats", change: func(l, _, _ *plan.Node, _ *Scope) { l.Stats = nil }},
		{name: "zero input", change: func(_, _, in *plan.Node, _ *Scope) { in.Stats.Outcnt = 0 }},
		{name: "unknown groups", change: func(l, _, _ *plan.Node, _ *Scope) { l.Stats.Outcnt = -1 }},
		{name: "NaN groups", change: func(l, _, _ *plan.Node, _ *Scope) { l.Stats.Outcnt = math.NaN() }},
		{name: "infinite input", change: func(_, _, in *plan.Node, _ *Scope) { in.Stats.Outcnt = math.Inf(1) }},
		{name: "inconsistent cardinality", change: func(l, _, in *plan.Node, _ *Scope) { l.Stats.Outcnt = in.Stats.Outcnt + 1 }},
		{name: "computed key", change: func(l, _, _ *plan.Node, _ *Scope) { l.GroupBy[0] = plan2.MakePlan2Int64ConstExprWithType(7) }},
		{name: "PAD SPACE key", change: func(l, _, _ *plan.Node, _ *Scope) { l.GroupBy[0].Typ.PadSpace = true }},
		{name: "multiple keys", change: func(l, f, _ *plan.Node, _ *Scope) {
			l.GroupBy = append(l.GroupBy, l.GroupBy[0])
			f.GroupBy = append(f.GroupBy, f.GroupBy[0])
		}},
		{name: "physical key transform", change: func(l, _, _ *plan.Node, _ *Scope) { l.GroupByHashKey = []int32{1} }},
		{name: "final key transform", change: func(_, f, _ *plan.Node, _ *Scope) { f.GroupByHashKey = []int32{1} }},
		{name: "local shuffle", change: func(l, _, _ *plan.Node, _ *Scope) { l.Stats.HashmapStats.Shuffle = true }},
		{name: "transformed output", change: func(l, _, _ *plan.Node, _ *Scope) { l.ProjectList[0].GetCol().ColPos = 1 }},
		{name: "order", change: func(l, _, _ *plan.Node, _ *Scope) { l.OrderBy = []*plan.OrderBySpec{{Expr: l.GroupBy[0]}} }},
		{name: "limit", change: func(l, _, _ *plan.Node, _ *Scope) { l.Limit = plan2.MakePlan2Int64ConstExprWithType(1) }},
		{name: "filter", change: func(l, _, _ *plan.Node, _ *Scope) {
			l.FilterList = []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)}
		}},
		{name: "runtime filter", change: func(l, _, _ *plan.Node, _ *Scope) { l.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{}} }},
		{name: "parent filter", change: func(_, f, _ *plan.Node, _ *Scope) {
			f.FilterList = []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)}
		}},
		{name: "raw grouping expansion", change: func(_, _, in *plan.Node, _ *Scope) { in.ExtraOptions = "grouping_set_expand:2" }},
		{name: "physical equality transform", change: func(l, _, _ *plan.Node, _ *Scope) { l.PhysicalEqualityKeyList = l.GroupBy }},
		{name: "grouping option", change: func(l, _, _ *plan.Node, _ *Scope) { l.ExtraOptions = "nonempty" }},
		{name: "invalid input key", change: func(l, _, _ *plan.Node, _ *Scope) { l.GroupBy[0].GetCol().ColPos = 2 }},
		{name: "input type mismatch", change: func(_, _, in *plan.Node, _ *Scope) { in.ProjectList[1].Typ.Id = int32(types.T_int32) }},
		{name: "unsupported key", change: func(l, _, in *plan.Node, _ *Scope) {
			l.GroupBy[0].Typ.Id = int32(types.T_float64)
			in.ProjectList[1].Typ.Id = int32(types.T_float64)
		}},
		{name: "unknown placement", change: func(_, _, _ *plan.Node, s *Scope) { s.NodeInfo = engine.Node{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleGroupTest(t)
			local, final, nodes := newLocalPreAggregationTestNodes()
			source := newShuffleGroupInputScope(t, 4)
			if tc.change != nil {
				tc.change(local, final, nodes[0], source)
			}
			require.Equal(t, tc.want, c.canOmitLocalPreAggregation(final, local, nodes[0], []*Scope{source}))
		})
	}
}

func TestLocalPreAggregationOmissionProjectsRawKey(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	local, final, nodes := newLocalPreAggregationTestNodes()
	source := newShuffleGroupInputScope(t, 4)
	proc := source.Proc
	baseline := proc.Mp().CurrNB()
	in := batch.NewWithSize(2)
	in.Vecs[0] = testutil.MakeInt32Vector([]int32{100, 200, 300, 400}, nil, proc.Mp())
	in.Vecs[1] = testutil.MakeInt64Vector([]int64{7, 0, 7, 8}, []uint64{1}, proc.Mp())
	in.SetRowCount(4)
	mock := source.RootOp.(*colexec.MockOperator).WithBatchs([]*batch.Batch{in})
	result := c.compileLocalGroupBy(local, final, []*Scope{source}, nodes)
	proj := result[0].RootOp.(*projection.Projection)
	t.Cleanup(func() {
		proj.Free(proc, false, nil)
		mock.Free(proc, false, nil)
		require.Equal(t, baseline, proc.Mp().CurrNB())
	})
	require.NoError(t, mock.Prepare(proc))
	require.NoError(t, proj.Prepare(proc))
	out, err := vm.Exec(proj, proc)
	require.NoError(t, err)
	require.Len(t, out.Batch.Vecs, 1)
	require.Equal(t, []int64{7, 0, 7, 8}, vector.MustFixedColWithTypeCheck[int64](out.Batch.Vecs[0]))
	require.True(t, out.Batch.Vecs[0].GetNulls().Contains(1))
}

type distinctPreAggregationCompilerContext struct {
	*plan2.MockCompilerContext
	stats *statspb.StatsInfo
	cache *plan2.StatsCache
}

func (c *distinctPreAggregationCompilerContext) Stats(
	_ *plan.ObjectRef,
	_ *plan.Snapshot,
) (*statspb.StatsInfo, error) {
	return c.stats, nil
}

func (c *distinctPreAggregationCompilerContext) GetStatsCache() *plan2.StatsCache {
	return c.cache
}

func newDistinctPreAggregationCompilerContext(t *testing.T) *distinctPreAggregationCompilerContext {
	base := plan2.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
	base.SetContext(context.Background())
	stats := plan2.NewStatsInfo()
	stats.TableCnt = 6_000_000
	stats.BlockNumber = 1_000
	stats.NdvMap["l_returnflag"] = 3
	stats.NdvMap["l_orderkey"] = 1_500_000
	stats.NdvMap["l_suppkey"] = 10_000
	cache := plan2.NewStatsCache()
	for _, name := range []string{"lineitem", "returning_bool"} {
		_, tableDef, err := base.Resolve("tpch", name, nil, nil)
		require.NoError(t, err)
		require.NotNil(t, tableDef)
		cache.Set(tableDef.TblId, stats)
	}
	return &distinctPreAggregationCompilerContext{
		MockCompilerContext: base,
		stats:               stats,
		cache:               cache,
	}
}

// One worker without an exchange must build one hash table for the DISTINCT
// key; parallel owners need the reduction on both sides of the exchange.
func TestSingleOwnerDeduplicatesDistinctKeyOnce(t *testing.T) {
	compilerCtx := newDistinctPreAggregationCompilerContext(t)
	for _, tc := range []struct{ name, sql string }{
		{name: "global", sql: "select count(distinct l_orderkey) from lineitem"},
		{name: "grouped", sql: "select l_returnflag, count(distinct l_orderkey) from lineitem group by l_returnflag"},
		{name: "computed grouping key", sql: "select count(distinct l_orderkey) from lineitem group by length(l_returnflag)"},
		{name: "tuple", sql: "select l_returnflag, count(distinct l_suppkey, l_orderkey) from lineitem group by l_returnflag"},
	} {
		for _, layout := range []struct{ dop, cns, dedups int }{
			{dop: 1, cns: 1, dedups: 1},
			{dop: 1, cns: 2, dedups: 2},
			{dop: 4, cns: 1, dedups: 2},
		} {
			t.Run(fmt.Sprintf("%s/dop-%d/cns-%d", tc.name, layout.dop, layout.cns), func(t *testing.T) {
				statements, err := mysql.Parse(context.Background(), tc.sql, 1)
				require.NoError(t, err)
				query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(statements[0], false, nil)
				require.NoError(t, err)
				plan2.CalcQueryDOP(&plan.Plan{Plan: &plan.Plan_Query{Query: query}},
					int32(layout.dop), layout.cns, plan2.ExecTypeAP_ONECN)
				var final *plan.Node
				for _, node := range query.Nodes {
					if len(node.Children) == 1 && isLocalPreAggregationGroup(node, query.Nodes[node.Children[0]]) {
						final = node
					}
					if node.NodeType == plan.Node_TABLE_SCAN {
						node.NodeType = plan.Node_VALUE_SCAN // replace only storage access
					}
				}
				require.NotNil(t, final, "the planner must emit the pair for this NDV")

				c := newCompileForShuffleGroupTest(t)
				c.addr = "127.0.0.1:18000"
				for i := range layout.cns {
					c.cnList = append(c.cnList, engine.Node{Addr: fmt.Sprintf("127.0.0.1:1800%d", i), Mcpu: layout.dop})
				}
				scopes, err := c.compilePlanScope(0, final.NodeId, query.Nodes)
				require.NoError(t, err)
				t.Cleanup(func() { ReleaseScopes(scopes) })
				local := query.Nodes[final.Children[0]]
				dedups := map[int]struct{}{}
				for _, scope := range requireConnectedScopes(t, scopes) {
					require.NoError(t, vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
						if g, ok := op.(*group.Group); ok {
							dedups[g.GetIdx()] = struct{}{}
							if layout.dedups == 1 {
								require.Equal(t, local.GroupBy, g.GroupBy,
									"the Group, not an unaccounted Projection, evaluates computed keys")
								require.Equal(t, local.GroupByHashKey, g.GroupByHashKey)
								require.True(t, g.NeedEval)
							}
						}
						if layout.dedups == 1 {
							require.NotEqual(t, vm.Projection, op.OpType())
						}
						return nil
					}))
				}
				require.Len(t, dedups, layout.dedups)
				require.Contains(t, dedups, int(final.NodeId))
			})
		}
	}
}

func TestMergeSingleOwnerPreAggregationGuards(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(local, final, input *plan.Node, source *Scope)
		want   bool
	}{
		{name: "weak reduction estimate is irrelevant", want: true, change: func(l, _, _ *plan.Node, _ *Scope) { l.Stats.Outcnt = 1 }},
		{name: "PAD SPACE key of the local side", want: true, change: func(l, f, _ *plan.Node, _ *Scope) {
			// (group key, visible value, canonical value), as the planner emits it
			for i := int32(1); i < 3; i++ {
				l.GroupBy = append(l.GroupBy, plan2.DeepCopyExpr(l.GroupBy[0]))
				l.ProjectList = append(l.ProjectList, plan2.DeepCopyExpr(l.ProjectList[0]))
				l.ProjectList[i].GetCol().ColPos = i
				f.GroupBy = append(f.GroupBy, plan2.DeepCopyExpr(f.GroupBy[0]))
				f.GroupBy[i].GetCol().ColPos = i
			}
			l.GroupByHashKey = []int32{0, 2}
		}},
		{name: "parallel owners", change: func(_, f, _ *plan.Node, _ *Scope) { f.Stats.Dop = 4 }},
		{name: "remote source", change: func(_, _, _ *plan.Node, s *Scope) { s.NodeInfo.Addr = "127.0.0.1:18001" }},
		{name: "partial results", change: func(_, _, _ *plan.Node, s *Scope) { s.HasPartialResults = true }},
		{name: "grouping expansion", change: func(_, _, in *plan.Node, _ *Scope) { in.ExtraOptions = "grouping_set_expand:2" }},
		{name: "order", change: func(l, _, _ *plan.Node, _ *Scope) { l.OrderBy = []*plan.OrderBySpec{{Expr: l.GroupBy[0]}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleGroupTest(t)
			c.addr = "127.0.0.1:18000"
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 1}}
			local, final, nodes := newLocalPreAggregationTestNodes()
			local.Stats.Dop, final.Stats.Dop = 1, 1
			source := newShuffleGroupInputScope(t, 1)
			tc.change(local, final, nodes[0], source)
			before := plan2.DeepCopyNode(final)
			merged := c.mergeSingleOwnerPreAggregation(final, local, nodes[0], []*Scope{source})
			require.Equal(t, tc.want, merged != nil)
			require.Equal(t, before.GroupBy, final.GroupBy, "a reusable plan must not change")
			require.Equal(t, before.Children, final.Children)
			if tc.want {
				require.Equal(t, local.Children, merged.Children)
				require.Equal(t, local.GroupBy, merged.GroupBy)
				require.Equal(t, local.GroupByHashKey, merged.GroupByHashKey)
			}
		})
	}

	t.Run("coordinator-only parent", func(t *testing.T) {
		c := newCompileForShuffleGroupTest(t)
		c.addr = "127.0.0.1:18000"
		c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 1}}
		local, final, nodes := newLocalPreAggregationTestNodes()
		final.Stats.Dop = 1
		fn, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "found_rows", nil)
		require.NoError(t, err)
		final.ProjectList = []*plan.Expr{fn}
		source := newShuffleGroupInputScope(t, 1)
		require.NotNil(t, c.mergeSingleOwnerPreAggregation(final, local, nodes[0], []*Scope{source}))
		c.addr = "127.0.0.1:18002"
		require.Nil(t, c.mergeSingleOwnerPreAggregation(final, local, nodes[0], []*Scope{source}),
			"reduce before the input moves to the coordinator")
	})
}

func TestLocalPreAggregationCompileShapeIsReachableFromSQL(t *testing.T) {
	compilerCtx := newDistinctPreAggregationCompilerContext(t)
	stats := compilerCtx.stats
	for _, tc := range []struct {
		name     string
		sql      string
		ndv      float64
		wantOmit bool
		reuse    bool
	}{
		{name: "grouped fallback", sql: "select l_returnflag, count(distinct l_orderkey) from lineitem group by l_returnflag", ndv: 1_500_000},
		{name: "large global key", sql: "select count(distinct l_orderkey) from lineitem", ndv: 5_000_000, wantOmit: true},
		{name: "filtered nullable key", sql: "select count(distinct n) from returning_bool where n is not null", ndv: 5_000_000, wantOmit: true},
		{name: "grouped tuple", sql: "select l_returnflag, count(distinct l_suppkey,l_orderkey) from lineitem group by l_returnflag", ndv: 1_500_000},
		{name: "global tuple spelling", sql: "select count(distinct (l_orderkey,l_suppkey)) from lineitem", ndv: 1_500_000},
		{name: "nested distinct preserves complete owner", sql: "select distinct l_orderkey from (select distinct l_orderkey from lineitem) q", ndv: 5_000_000, reuse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats.NdvMap["l_orderkey"] = tc.ndv
			stats.NdvMap["n"] = tc.ndv
			statements, err := mysql.Parse(context.Background(), tc.sql, 1)
			require.NoError(t, err)
			query, err := plan2.NewPrepareOptimizer(compilerCtx).Optimize(statements[0], false, nil)
			require.NoError(t, err)
			plan2.CalcQueryDOP(&plan.Plan{Plan: &plan.Plan_Query{Query: query}}, 4, 1, plan2.ExecTypeAP_ONECN)
			for _, parent := range query.Nodes {
				if len(parent.Children) != 1 {
					continue
				}
				local := query.Nodes[parent.Children[0]]
				if tc.reuse {
					if parent.NodeType != plan.Node_AGG || local.NodeType != plan.Node_AGG ||
						parent.Stats.HashmapStats.ShuffleMethod != plan.ShuffleMethod_Reuse {
						continue
					}
					require.True(t, local.Stats.HashmapStats.Shuffle)
					require.False(t, isLocalPreAggregationGroup(parent, local),
						"the compiler must preserve the distribution the finalized SQL plan reuses")
					for _, targets := range []int{1, 2} {
						t.Run(fmt.Sprintf("targets-%d", targets), func(t *testing.T) {
							c := newCompileForShuffleGroupTest(t)
							c.addr = "127.0.0.1:18000"
							c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 4}}
							if targets == 2 {
								c.cnList = append(c.cnList, engine.Node{Addr: "127.0.0.1:18001", Mcpu: 4})
							}
							// Keep the finalized aggregate plan and replace only storage
							// access. Public SQL separately verifies cross-worker results.
							nodes := plan2.DeepCopyQuery(query).Nodes
							for i, node := range nodes {
								// DeepCopyStats omits the physical DOP computed above.
								node.Stats.Dop = query.Nodes[i].Stats.Dop
								if node.NodeType == plan.Node_TABLE_SCAN {
									node.NodeType = plan.Node_VALUE_SCAN
								}
							}
							scopes, err := c.compilePlanScope(0, parent.NodeId, nodes)
							require.NoError(t, err)
							t.Cleanup(func() { ReleaseScopes(scopes) })
							childGroups, parentGroups, exchanges, mergeGroups := 0, 0, 0, 0
							var visit func(*Scope)
							visit = func(scope *Scope) {
								require.NoError(t, vm.HandleAllOp(scope.RootOp, func(_ vm.Operator, op vm.Operator) error {
									switch op.OpType() {
									case vm.Group:
										if op.GetOperatorBase().GetIdx() == int(local.NodeId) {
											childGroups++
										} else if op.GetOperatorBase().GetIdx() == int(parent.NodeId) {
											parentGroups++
										}
									case vm.Shuffle:
										exchanges++
									case vm.MergeGroup:
										mergeGroups++
									}
									return nil
								}))
								for _, child := range scope.PreScopes {
									visit(child)
								}
							}
							for _, scope := range scopes {
								visit(scope)
							}
							require.Equal(t, 1, exchanges, "preserve the child exchange without adding a second one")
							require.Equal(t, 4*targets, childGroups)
							require.Equal(t, childGroups, parentGroups)
							require.Zero(t, mergeGroups, "complete owners can still be reused")
						})
					}
					return
				}
				if !isLocalPreAggregationGroup(parent, local) {
					continue
				}
				c := newCompileForShuffleGroupTest(t)
				source := newShuffleGroupInputScope(t, 4)
				require.Equal(t, tc.wantOmit,
					c.canOmitLocalPreAggregation(parent, local, query.Nodes[local.Children[0]], []*Scope{source}))
				result := c.compileLocalGroupBy(local, parent, []*Scope{source}, query.Nodes)
				if tc.wantOmit {
					require.IsType(t, &projection.Projection{}, result[0].RootOp)
				} else {
					require.IsType(t, &group.Group{}, result[0].RootOp)
				}
				return
			}
			t.Fatal("finalized SQL plan did not retain the local-pair compile contract")
		})
	}
}

func newCompileForShuffleGroupTest(t *testing.T) *Compile {
	c := NewMockCompile(t)
	c.execType = plan2.ExecTypeAP_ONECN
	c.anal = &AnalyzeModule{}
	return c
}

func newShuffleGroupInputScope(t *testing.T, mcpu int) *Scope {
	scope := newScope(Merge)
	scope.NodeInfo = engine.Node{Addr: "127.0.0.1:18000", Mcpu: mcpu}
	scope.Proc = testutil.NewProcess(t)
	scope.setRootOperator(colexec.NewMockOperator())
	return scope
}

func TestCompilePreInsertUkMergesParallelOrderedArbitrationInput(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctx  *plan.PreInsertUkCtx
	}{
		{name: "multi-key INSERT IGNORE", ctx: &plan.PreInsertUkCtx{InsertIgnoreMultiDedup: true}},
		{name: "ODKU target arbitration", ctx: &plan.PreInsertUkCtx{OdkuTargetArbitration: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			c.anal = &AnalyzeModule{}
			input := newScope(Merge)
			input.NodeInfo = engine.Node{Addr: "127.0.0.1:18000", Mcpu: 4}
			input.Proc = c.proc.NewNoContextChildProc(0)
			input.setRootOperator(colexec.NewMockOperator())

			result := c.compilePreInsertUk(&plan.Node{PreInsertUkCtx: tc.ctx}, []*Scope{input})

			require.Len(t, result, 1)
			require.NotSame(t, input, result[0])
			require.Equal(t, 1, result[0].NodeInfo.Mcpu)
			require.Contains(t, result[0].PreScopes, input)
		})
	}
}

func newShuffleGroupTestNodes(dop int32) (*plan.Node, []*plan.Node) {
	col := plan.NewColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0, "")
	child := &plan.Node{
		NodeId:   3,
		NodeType: plan.Node_SORT,
		Stats:    &plan.Stats{Dop: dop},
		ProjectList: []*plan.Expr{
			col,
		},
	}
	agg := &plan.Node{
		NodeId:   4,
		NodeType: plan.Node_AGG,
		Stats: &plan.Stats{
			Dop: dop,
			HashmapStats: &plan.HashMapStats{
				Shuffle:       true,
				ShuffleColIdx: 0,
				ShuffleType:   plan.ShuffleType_Range,
				ShuffleMethod: plan.ShuffleMethod_Normal,
			},
		},
		Children: []int32{0},
		GroupBy:  []*plan.Expr{col},
	}
	return agg, []*plan.Node{child}
}

func TestDistributedShuffleJoinFallsBackFromPackedReuse(t *testing.T) {
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: 4}})
	node := newShuffleJoinTestNode(4)
	probe := newShuffleJoinTestScope(t, c.cnList[0], 4)
	build := newShuffleJoinTestScope(t, c.cnList[0], 4)

	result := c.newShuffleJoinScopeList([]*Scope{probe}, []*Scope{build}, node)

	require.Len(t, result, 4)
	require.Equal(t, plan.ShuffleMethod_Reuse, node.Stats.HashmapStats.ShuffleMethod,
		"the physical fallback must not mutate reusable plan metadata")
	probeDispatch, ok := probe.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, probeDispatch.LocalRegs, 4)
	require.Equal(t, []int{0, 1, 2, 3}, probeDispatch.ShuffleRegIdxLocal)
	require.IsType(t, &shuffle.Shuffle{}, probeDispatch.GetOperatorBase().GetChildren(0))
	buildDispatch, ok := build.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, buildDispatch.LocalRegs, 4)
	require.Equal(t, []int{0, 1, 2, 3}, buildDispatch.ShuffleRegIdxLocal)
}

func TestDistributedShuffleJoinKeepsMaterializedReuse(t *testing.T) {
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: 4}})
	node := newShuffleJoinTestNode(4)
	probes := make([]*Scope, 4)
	probeRoots := make([]vm.Operator, 4)
	for i := range probes {
		probes[i] = newShuffleJoinTestScope(t, c.cnList[0], 1)
		probeRoots[i] = probes[i].RootOp
	}
	build := newShuffleJoinTestScope(t, c.cnList[0], 4)

	result := c.newShuffleJoinScopeList(probes, []*Scope{build}, node)

	require.Len(t, result, 4)
	for i := range probes {
		require.Same(t, probes[i], result[i])
		require.Same(t, probeRoots[i], probes[i].RootOp,
			"valid reuse must not add a probe shuffle")
	}
	buildDispatch, ok := build.RootOp.(*dispatch.Dispatch)
	require.True(t, ok)
	require.Len(t, buildDispatch.LocalRegs, 4)
}

func TestDistributedShuffleJoinRejectsMisorderedReuse(t *testing.T) {
	nodes := engine.Nodes{
		{Addr: "cn1:6001", Mcpu: 2},
		{Addr: "cn2:6001", Mcpu: 2},
	}
	c := newCompileForShuffleJoinTest(t, nodes)
	c.execType = plan2.ExecTypeAP_MULTICN
	node := newShuffleJoinTestNode(2)
	probes := []*Scope{
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
	}
	builds := []*Scope{
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
	}

	result := c.newShuffleJoinScopeList(probes, builds, node)

	require.Len(t, result, 4)
	require.NotSame(t, probes[0], result[0],
		"noncanonical bucket order must materialize a new distributed shuffle layout")
}

func TestDistributedShuffleJoinRejectsMultiCNDedupReuse(t *testing.T) {
	nodes := engine.Nodes{
		{Addr: "cn1:6001", Mcpu: 2},
		{Addr: "cn2:6001", Mcpu: 2},
	}
	c := newCompileForShuffleJoinTest(t, nodes)
	c.execType = plan2.ExecTypeAP_MULTICN
	node := newShuffleJoinTestNode(2)
	node.JoinType = plan.Node_DEDUP
	probes := []*Scope{
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
	}
	builds := []*Scope{
		newShuffleJoinTestScope(t, nodes[0], 1),
		newShuffleJoinTestScope(t, nodes[1], 1),
	}

	result := c.newShuffleJoinScopeList(probes, builds, node)

	require.Len(t, result, 4,
		"multi-CN DEDUP normalization must force a physical reshuffle")
}

func newCompileForShuffleJoinTest(t *testing.T, nodes engine.Nodes) *Compile {
	c := NewMockCompile(t)
	c.addr = nodes[0].Addr
	c.cnList = nodes
	c.execType = plan2.ExecTypeAP_ONECN
	c.anal = &AnalyzeModule{}
	return c
}

func newShuffleJoinTestScope(t *testing.T, node engine.Node, mcpu int) *Scope {
	scope := newScope(Remote)
	scope.NodeInfo = scopeNodeWithMcpu(node, mcpu)
	scope.Proc = testutil.NewProcess(t)
	scope.setRootOperator(colexec.NewMockOperator())
	return scope
}

func newShuffleJoinTestNode(dop int32) *plan.Node {
	leftCol := plan.NewColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0, "")
	rightCol := plan.NewColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0, "")
	return &plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_INNER,
		Stats: &plan.Stats{
			Dop:      dop,
			TableCnt: 1000,
			HashmapStats: &plan.HashMapStats{
				Shuffle:       true,
				ShuffleColIdx: 0,
				ShuffleType:   plan.ShuffleType_Hash,
				ShuffleMethod: plan.ShuffleMethod_Reuse,
			},
		},
		OnList: []*plan.Expr{plan.NewFunctionExpr(
			plan.Type{Id: int32(types.T_bool)},
			&plan.ObjectRef{Obj: function.EncodeOverloadID(function.EQUAL, 0), ObjName: "="},
			[]*plan.Expr{leftCol, rightCol},
		)},
		SendMsgList: []plan.MsgHeader{{
			MsgType: int32(message.MsgJoinMap),
			MsgTag:  1,
		}},
	}
}

// TestNewCompileTxnOffsetForInternalSql verifies the statement-boundary
// contract of NewCompile and Compile.Reset (issue #25557): a compile of a
// user statement advances the workspace snapshot write offset, while an
// internal sub-sql compile (DisableIncrStatement, marked on the process)
// must not touch the shared boundary — it captures the current end of the
// workspace as its own TxnOffset instead.
func TestNewCompileTxnOffsetForInternalSql(t *testing.T) {
	t.Run("user statement advances the boundary", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ws := mock_frontend.NewMockWorkspace(ctrl)
		ws.EXPECT().UpdateSnapshotWriteOffset().Times(1)
		ws.EXPECT().GetSnapshotWriteOffset().Return(3).Times(1)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()

		proc := testutil.NewProcess(t)
		proc.Base.TxnOperator = txnOp

		c := NewCompile("test", "test", "select 1", "", "", nil, proc, nil, false, nil, time.Now())
		require.Equal(t, 3, c.TxnOffset)
	})

	t.Run("internal sub-sql must not advance the boundary", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ws := mock_frontend.NewMockWorkspace(ctrl)
		// no UpdateSnapshotWriteOffset expectation: the mock controller
		// fails the test if the internal compile advances the boundary
		ws.EXPECT().WriteOffset().Return(uint64(7)).Times(1)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()

		proc := testutil.NewProcess(t)
		proc.Base.TxnOperator = txnOp
		proc.SetIncrStatementDisabled(true)

		c := NewCompile("test", "test", "select 1", "", "", nil, proc, nil, false, nil, time.Now())
		require.Equal(t, 7, c.TxnOffset)
	})
}

func TestCompileODKUPreInsertSingleInputStream(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tracked bool
		options string
	}{
		{name: "ordinary"},
		{name: "ordered ODKU", tracked: true},
		{name: "REPLACE partition validation", options: plan2.ValidatePartitionOption},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewMockCompile(t)
			c.addr = "local-cn:6001"
			c.anal = &AnalyzeModule{qry: &plan.Query{}}
			inputs := make([]*Scope, 0, 2)
			for range 2 {
				input := newScope(Remote)
				input.NodeInfo = engine.Node{Addr: "remote-cn:6001", Mcpu: 2}
				input.Proc = c.proc.NewNoContextChildProc(0)
				input.setRootOperator(projection.NewArgument())
				inputs = append(inputs, input)
			}
			node := &plan.Node{ExtraOptions: tc.options, PreInsertCtx: &plan.PreInsertCtx{
				Ref: &plan.ObjectRef{}, TableDef: &plan.TableDef{}, TrackOdkuResult: tc.tracked}}
			out, err := c.compilePreInsert(nil, node, inputs)
			require.NoError(t, err)
			t.Cleanup(func() { ReleaseScopes(out) })
			if tc.tracked || tc.options != "" {
				require.Len(t, out, 1)
				require.Equal(t, 1, out[0].NodeInfo.Mcpu)
				require.Len(t, out[0].PreScopes, 2)
				require.Same(t, c.proc.Base, out[0].Proc.Base)
			} else {
				require.Len(t, out, 2)
				require.Equal(t, 2, out[0].NodeInfo.Mcpu)
			}
		})
	}
}

func TestWindowIntervalValidationPrecedesSourceInitialization(t *testing.T) {
	c := newPrePipelineLockTestCompile(t, plan.Query_SELECT)
	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	// Source initialization must never acquire the table for an invalid bound.
	eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	c.e = eng
	c.scopes = []*Scope{{Proc: c.proc, DataSource: &Source{node: &plan.Node{
		ObjRef: &plan.ObjectRef{SchemaName: "test"}, TableDef: &plan.TableDef{Name: "d"},
	}}}}
	bound := &plan.Expr{Typ: plan.Type{Id: int32(types.T_interval)}, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
		plan2.MakePlan2StringConstExprWithType("-1"), plan2.MakePlan2StringConstExprWithType("second"),
	}}}}
	c.pn.GetQuery().Steps = []int32{1}
	c.pn.GetQuery().Nodes = []*plan.Node{
		{WinSpecList: []*plan.Expr{{Expr: &plan.Expr_W{W: &plan.WindowSpec{Frame: &plan.FrameClause{
			Type: plan.FrameClause_RANGE, Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, Val: bound}, End: &plan.FrameBound{Type: plan.FrameBound_CURRENT_ROW},
		}}}}}},
		{Children: []int32{0}, Limit: plan2.MakePlan2Uint64ConstExprWithType(0)},
	}
	started := false
	err := c.runPipelineAttempt(func() error { started = true; return nil })
	require.ErrorContains(t, err, "frame start or end is negative, NULL")
	require.False(t, started)
	require.Nil(t, c.scopes[0].DataSource.R)
}

func TestCompileODKUSourceOrderBoundaries(t *testing.T) {
	c := NewMockCompile(t)
	c.addr = "local-cn:6001"
	c.execType = plan2.ExecTypeAP_MULTICN
	c.anal = &AnalyzeModule{}
	t.Cleanup(c.proc.Free)
	input := func(addr string, mcpu int) *Scope {
		s := newScope(Remote)
		s.NodeInfo = engine.Node{Addr: addr, Mcpu: mcpu}
		s.Proc = c.proc.NewNoContextChildProc(0)
		s.setRootOperator(colexec.NewMockOperator())
		return s
	}
	numbered := c.compileWin(newRowNumberWindowNodeForTest(), []*Scope{input("remote-cn-a:6001", 2), input("remote-cn-b:6001", 2)})
	t.Cleanup(func() { ReleaseScopes(numbered) })
	require.Len(t, numbered, 1)
	require.Equal(t, 1, numbered[0].NodeInfo.Mcpu)
	require.Equal(t, vm.Window, numbered[0].RootOp.OpType())
	// Lookup joins may repartition the numbered input. The following global
	// order must merge every such scope before the stateful arbiter is attached.
	key := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
	ordered := c.compileSort(&plan.Node{NodeType: plan.Node_SORT, OrderBy: []*plan.OrderBySpec{{Expr: key, Flag: plan.OrderBySpec_ASC}}}, []*Scope{input("remote-cn-a:6001", 2), input("remote-cn-b:6001", 2)})
	require.Len(t, ordered, 1)
	require.Equal(t, 1, ordered[0].NodeInfo.Mcpu)
	require.Equal(t, vm.MergeOrder, ordered[0].RootOp.OpType())
	sorted := ordered[0].RootOp
	result := c.compilePreInsertUk(&plan.Node{PreInsertUkCtx: &plan.PreInsertUkCtx{OdkuTargetArbitration: true}}, ordered)
	t.Cleanup(func() { ReleaseScopes(result) })
	require.Len(t, result, 1)
	require.Same(t, ordered[0], result[0])
	require.Equal(t, vm.PreInsertUnique, result[0].RootOp.OpType())
	require.Same(t, sorted, result[0].RootOp.GetOperatorBase().GetChildren(0))
}

func TestReplaceBatchKeys(t *testing.T) {
	sink := &plan.Node{
		ObjRef: &plan.ObjectRef{SchemaName: "db"},
		TableDef: &plan.TableDef{
			Name:          "branch",
			Cols:          []*plan.ColDef{{Name: "i", ColId: 9}, {Name: "u", ColId: 4}, {Name: "p", ColId: 7}},
			Name2ColIndex: map[string]int32{"i": 0, "u": 1, "p": 2},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "i"},
			Indexes:       []*plan.IndexDef{{Unique: true, Parts: []string{"u"}}},
			Fkeys:         []*plan.ForeignKeyDef{{Cols: []uint64{7}, ForeignCols: []uint64{9}}},
		},
		ProjectList: make([]*plan.Expr, 3),
	}
	refs, err := newReplaceReferences(sink)
	require.NoError(t, err)
	keys := refs.batchKeys
	require.Equal(t, []replaceBatchKey{{pos: 0, children: []replaceDependent{{table: "`db`.`branch`", column: "`p`", input: 2}}}, {pos: 1}}, keys)

	mp := mpool.MustNewZero()
	typ := types.T_int64.ToType()
	for _, tc := range []struct {
		name              string
		i, u, p           []int64
		uNull             []bool
		replay, displaces bool
		victims, lookup   string
	}{
		{
			name: "earlier parent", i: []int64{2, 3}, u: []int64{10, 20}, p: []int64{1, 2}, lookup: "1",
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 20",
		},
		{
			name: "only supplied parents", i: []int64{2, 3}, u: []int64{10, 20}, p: []int64{2, 2},
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 20",
		},
		{
			name: "later parent", replay: true, i: []int64{2, 3}, u: []int64{10, 20}, p: []int64{3, 1},
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 20",
		},
		{
			name: "duplicate unique", replay: true, i: []int64{2, 3}, u: []int64{10, 10}, p: []int64{1, 2},
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 10",
		},
		{
			name: "stable parent", displaces: true, i: []int64{2, 3}, u: []int64{10, 10}, p: []int64{1, 1}, lookup: "1",
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 10",
		},
		{
			name: "parent in input", i: []int64{2, 3}, u: []int64{20, 10}, p: []int64{2, 2},
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 20",
		},
		{
			name: "displaced child", displaces: true, i: []int64{2, 3}, u: []int64{10, 10}, p: []int64{0, 1}, lookup: "0,1",
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 10",
		},
		{
			name: "duplicate primary key", displaces: true, i: []int64{2, 2}, u: []int64{10, 20}, p: []int64{0, 1}, lookup: "0,1",
			victims: "v.`i` between 2 and 2 or v.`u` between 10 and 20",
		},
		{
			name: "descending parents with outside children", i: []int64{3, 2}, u: []int64{10, 20}, p: []int64{1, 1}, lookup: "1",
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 20",
		},
		{
			name: "children above parent range", i: []int64{2, 3}, u: []int64{10, 20}, p: []int64{4, 5}, lookup: "4,5",
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 20",
		},
		{
			name: "null unique key", i: []int64{2, 3}, u: []int64{0, 0}, p: []int64{1, 1}, lookup: "1",
			uNull:   []bool{true, true},
			victims: "v.`i` between 2 and 3",
		},
		{
			name: "leading null unique key", i: []int64{2, 3}, u: []int64{0, 11}, p: []int64{1, 1}, lookup: "1",
			uNull:   []bool{true, false},
			victims: "v.`i` between 2 and 3 or v.`u` between 11 and 11",
		},
		{
			name: "trailing null unique key", i: []int64{2, 3}, u: []int64{10, 0}, p: []int64{1, 1}, lookup: "1",
			uNull:   []bool{false, true},
			victims: "v.`i` between 2 and 3 or v.`u` between 10 and 10",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := batch.NewWithTypes([]types.Type{typ, typ, typ}, mp)
			defer rows.Clean(mp)
			for i, values := range [][]int64{tc.i, tc.u, tc.p} {
				var nulls []bool
				if i == 1 {
					nulls = tc.uNull
				}
				require.NoError(t, vector.AppendFixedList(rows.Vecs[i], values, nulls, mp))
			}
			rows.SetRowCount(2)
			resolved, err := refs.resolveBatch(rows)
			require.NoError(t, err)
			if tc.replay {
				require.Nil(t, resolved)
				return
			}
			require.NotNil(t, resolved)
			require.Empty(t, resolved.survivors)
			checks := resolved.guards
			if tc.displaces {
				require.Len(t, checks, 2)
				require.Contains(t, checks[0], "c.`p` between 2 and ")
				checks = checks[1:]
			}
			require.Len(t, checks, 1)
			require.Contains(t, checks[0], tc.victims)
			require.Contains(t, checks[0], "c.`p` is not null or v.`i` between ")
			if tc.lookup == "" {
				require.Empty(t, resolved.checks)
			} else {
				require.Len(t, resolved.checks, 1)
				require.Contains(t, resolved.checks[0], "in ("+tc.lookup+")")
			}
		})
	}

	rows := batch.NewWithTypes([]types.Type{typ, typ}, mp)
	defer rows.Clean(mp)
	require.NoError(t, vector.AppendFixedList(rows.Vecs[0], []int64{0, 11}, []bool{true, false}, mp))
	require.NoError(t, vector.AppendFixedList(rows.Vecs[1], []int64{11, 0}, []bool{false, true}, mp))
	rows.SetRowCount(2)
	refs.batchKeys = []replaceBatchKey{{pos: 0, children: []replaceDependent{{input: 1}}}}
	resolved, err := refs.resolveBatch(rows)
	require.NoError(t, err)
	require.Nil(t, resolved, "a child cannot use a parent offered by a later row")
}

func TestReplaceBatchLifetimes(t *testing.T) {
	refs := &replaceReferences{
		target: "`t`", cascadeOnly: true,
		cols: []*plan.ColDef{{Name: "i"}, {Name: "u"}, {Name: "p"}},
		batchKeys: []replaceBatchKey{
			{pos: 0, children: []replaceDependent{{table: "`t`", column: "`p`", input: 2}}},
			{pos: 1},
		},
	}
	mp := mpool.MustNewZero()
	typ := types.T_int64.ToType()
	// Use zero only in the parent column to denote SQL NULL.
	batchOf := func(data ...[3]int64) *batch.Batch {
		t.Helper()
		b := batch.NewWithTypes([]types.Type{typ, typ, typ}, mp)
		t.Cleanup(func() { b.Clean(mp) })
		for _, row := range data {
			for i, v := range row {
				require.NoError(t, vector.AppendFixed(b.Vecs[i], v, i == 2 && v == 0, mp))
			}
		}
		b.SetRowCount(len(data))
		return b
	}
	parent, child, grandchild := [3]int64{1, 10, 0}, [3]int64{2, 20, 1}, [3]int64{3, 30, 2}
	for _, tc := range []struct {
		name    string
		input   [][3]int64
		live    []int64
		omitted uint64
		replay  bool
	}{
		{name: "descending siblings", input: [][3]int64{parent, {3, 30, 1}, child}},
		{name: "cascade before unique match", input: [][3]int64{parent, child, grandchild, {1, 20, 0}}, live: []int64{3}, omitted: 4},
		{name: "child primary match before parent unique match", input: [][3]int64{parent, child, {2, 10, 0}}},
		{name: "self reference and reinsertion", input: [][3]int64{{1, 10, 1}, child, parent, child}, live: []int64{2, 3}, omitted: 3},
		{name: "parent already cascaded", input: [][3]int64{parent, child, parent, grandchild}, replay: true},
		{name: "late parent", input: [][3]int64{child, parent}, replay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolved, err := refs.resolveBatch(batchOf(tc.input...))
			require.NoError(t, err)
			if tc.replay {
				require.Nil(t, resolved)
				return
			}
			require.NotNil(t, resolved)
			require.Empty(t, resolved.checks)
			require.Equal(t, tc.live, resolved.survivors)
			require.Equal(t, tc.omitted, resolved.omitted)
			require.NotEmpty(t, resolved.stored)
		})
	}

	// Physical order, including the boundary between result batches,
	// cannot decide whether a stored match is a direct delete.
	stored := []*batch.Batch{batchOf(grandchild), batchOf(parent, child)}
	for _, tc := range []struct {
		input     [][3]int64
		survivors []int64
		indirect  uint64
		replay    bool
	}{
		{input: [][3]int64{parent, child, grandchild}, indirect: 2},
		{input: [][3]int64{{2, 10, 0}, {3, 30, 2}, parent}, indirect: 1},
		{input: [][3]int64{{3, 30, 0}, {2, 20, 0}, parent}},
		{input: [][3]int64{parent, child, grandchild, parent}, survivors: []int64{3}, replay: true},
		{input: [][3]int64{parent, child}, replay: true},
	} {
		indirect, ok := refs.storedCascades(batchOf(tc.input...), tc.survivors, stored)
		require.Equal(t, !tc.replay, ok, tc.input)
		if ok {
			require.Equal(t, tc.indirect, indirect, tc.input)
		}
	}
	_, ok := refs.storedCascades(batchOf(parent, child), nil, []*batch.Batch{batchOf(child)})
	require.False(t, ok, "a missing stored parent could be an orphan")
	refs.cascadeOnly = false
	resolved, err := refs.resolveBatch(batchOf(parent, child, parent))
	require.NoError(t, err)
	require.Nil(t, resolved, "a live SET NULL or RESTRICT action requires ordered execution")
}

func TestReplaceExternalChildDependencies(t *testing.T) {
	parent := &plan.TableDef{
		Name: "p", TblId: 1, RefChildTbls: []uint64{2},
		Cols:          []*plan.ColDef{{Name: "id", ColId: 7}},
		Name2ColIndex: map[string]int32{"id": 0},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id"},
	}
	sink := &plan.Node{ObjRef: &plan.ObjectRef{SchemaName: "db"}, TableDef: parent, ProjectList: make([]*plan.Expr, 1)}
	child := &plan.TableDef{
		Name: "c", TblId: 2, Cols: []*plan.ColDef{{Name: "pid", ColId: 9}},
		Fkeys: []*plan.ForeignKeyDef{{ForeignTbl: 1, Cols: []uint64{9}, ForeignCols: []uint64{7}, OnDelete: plan.ForeignKeyDef_CASCADE}},
	}
	mp := mpool.MustNewZero()
	check := func(ids ...int64) *replaceBatchPlan {
		t.Helper()
		refs, err := newReplaceReferences(sink)
		require.NoError(t, err)
		require.NoError(t, refs.addChildTable(parent, child, "`db`.`c`"))
		require.Empty(t, refs.keys)
		rows := batch.NewWithTypes([]types.Type{types.T_int64.ToType()}, mp)
		defer rows.Clean(mp)
		require.NoError(t, vector.AppendFixedList(rows.Vecs[0], ids, nil, mp))
		rows.SetRowCount(len(ids))
		resolved, err := refs.resolveBatch(rows)
		require.NoError(t, err)
		require.NotNil(t, resolved)
		return resolved
	}
	// An independent leaf has one action per existing parent. Displacing
	// an offered parent also requires ruling out a pre-existing orphan.
	require.Empty(t, check(1, 2).guards)
	queries := check(3, 3).guards
	require.Len(t, queries, 1)
	require.Contains(t, queries[0], "c.`pid` between 3 and 3 and not exists")
	require.Contains(t, queries[0], "v.`id` = c.`pid`")

	// A second edge can change what the next parent action observes.
	child.Fkeys = append(child.Fkeys, &plan.ForeignKeyDef{
		ForeignTbl: 1, Cols: []uint64{9}, ForeignCols: []uint64{7}, OnDelete: plan.ForeignKeyDef_RESTRICT,
	})
	resolved := check(2, 6)
	require.Len(t, resolved.guards, 2)
	require.Contains(t, resolved.guards[0], "select v.`id` from `db`.`p` v join `db`.`c` c")
	candidate := func(id int64) *batch.Batch {
		b := batch.NewWithTypes([]types.Type{types.T_int64.ToType()}, mp)
		t.Cleanup(func() { b.Clean(mp) })
		require.NoError(t, vector.AppendFixed(b.Vecs[0], id, false, mp))
		b.SetRowCount(1)
		return b
	}
	gap, hit := candidate(3), candidate(6)
	require.False(t, resolved.blocked([]*batch.Batch{gap, gap}, 2))
	require.True(t, resolved.blocked([]*batch.Batch{gap, hit}, 2))
	require.True(t, resolved.blocked([]*batch.Batch{gap, gap, gap}, 2), "truncated result")
	require.True(t, check(2, 2).blocked([]*batch.Batch{gap}, 2), "displacement needs ordered actions")
}

func TestReplaceActionStream(t *testing.T) {
	id := plan.Type{Id: int32(types.T_Rowid)}
	actions := &plan.Node{NodeType: plan.Node_SINK, ExtraOptions: plan2.ReplaceFKActions,
		ProjectList: []*plan.Expr{plan2.GetColExpr(plan.Type{Id: int32(types.T_int64)}, 0, 0), plan2.GetColExpr(id, 0, 1)}}
	scan := &plan.Node{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{2}, ProjectList: []*plan.Expr{plan2.GetColExpr(id, 0, 1)}}
	main := &plan.Node{NodeType: plan.Node_MULTI_UPDATE, Children: []int32{4}, UpdateCtxList: []*plan.UpdateCtx{{DeleteCols: []plan.ColRef{{ColPos: 0}}}}}
	q := &plan.Query{StmtType: plan.Query_INSERT, HasForeignKeyAction: true, Steps: []int32{0, 1, 2, 3, 5},
		Nodes: []*plan.Node{{NodeType: plan.Node_SINK, ExtraOptions: plan2.ReplaceFKInput}, actions, {NodeType: plan.Node_SINK}, {NodeType: plan.Node_DELETE}, scan, main}}
	step, col, ok := replaceActionStream(q)
	require.True(t, ok)
	require.Equal(t, 1, step)
	require.Equal(t, int32(1), col)

	// Intermediate lookup steps (e.g. multi-key + upstream FK) shift actionStep past fkStep+1.
	qMulti := &plan.Query{StmtType: plan.Query_INSERT, HasForeignKeyAction: true, Steps: []int32{0, 6, 1, 2, 3, 5},
		Nodes: []*plan.Node{{NodeType: plan.Node_SINK, ExtraOptions: plan2.ReplaceFKInput}, actions, {NodeType: plan.Node_SINK}, {NodeType: plan.Node_DELETE},
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{3}, ProjectList: []*plan.Expr{plan2.GetColExpr(id, 0, 1)}}, main, {NodeType: plan.Node_SINK}}}
	step, col, ok = replaceActionStream(qMulti)
	require.True(t, ok)
	require.Equal(t, 2, step)
	require.Equal(t, int32(1), col)

	scan.SourceStep[0] = 3
	_, _, ok = replaceActionStream(q)
	require.False(t, ok, "keep intermediate writer dependencies")
	scan.SourceStep[0] = 2
	scan.ProjectList[0].GetCol().ColPos = 0
	_, _, ok = replaceActionStream(q)
	require.False(t, ok, "never infer a miss from a nullable payload")
}

func TestReplaceIndependentDeletes(t *testing.T) {
	parent := &plan.TableDef{
		Name: "parent", TblId: 1, RefChildTbls: []uint64{2, 3},
		Cols:          []*plan.ColDef{{Name: "k", ColId: 7, Typ: plan.Type{Id: int32(types.T_varchar)}}, {Name: "u", ColId: 8, Typ: plan.Type{Id: int32(types.T_int64)}}},
		Name2ColIndex: map[string]int32{"k": 0, "u": 1},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "k"},
		Indexes:       []*plan.IndexDef{{Unique: true, Parts: []string{"u"}}},
	}
	sink := &plan.Node{ObjRef: &plan.ObjectRef{SchemaName: "db"}, TableDef: parent, ProjectList: make([]*plan.Expr, 2)}
	child := func(id uint64, action plan.ForeignKeyDef_RefAction) *plan.TableDef {
		return &plan.TableDef{TblId: id, Cols: []*plan.ColDef{{Name: "p", ColId: 9, Typ: parent.Cols[0].Typ}},
			Fkeys: []*plan.ForeignKeyDef{{ForeignTbl: 1, Cols: []uint64{9}, ForeignCols: []uint64{7}, OnDelete: action}}}
	}
	a, b := child(2, plan.ForeignKeyDef_CASCADE), child(3, plan.ForeignKeyDef_RESTRICT)

	// Separate leaf CASCADE + RESTRICT children are mutually independent.
	refs, err := newReplaceReferences(sink)
	require.NoError(t, err)
	require.NoError(t, refs.addChildTable(parent, a, "`a`"))
	require.NoError(t, refs.addChildTable(parent, b, "`b`"))
	require.True(t, refs.independentDeletes)
	require.Len(t, refs.dependencyChecks, 2)

	// Read-only RESTRICT remains independent even with grandchildren and upstream FKs.
	b.RefChildTbls = []uint64{99}
	parent.Fkeys = []*plan.ForeignKeyDef{{ForeignTbl: 4, Cols: []uint64{8}, ForeignCols: []uint64{10}}}
	refs, err = newReplaceReferences(sink)
	require.NoError(t, err)
	require.NoError(t, refs.addChildTable(parent, b, "`b`"))
	require.True(t, refs.independentDeletes)
	require.Contains(t, refs.dependencyChecks[0], "not exists")

	// A mutating child with an upstream parent FK cannot commute stored deletes.
	require.NoError(t, refs.addChildTable(parent, a, "`a`"))
	require.False(t, refs.independentDeletes)
	parent.Fkeys = nil
	b.RefChildTbls = nil

	// A single shared child with CASCADE + RESTRICT interacts regardless of order.
	a.Fkeys = append(a.Fkeys, b.Fkeys[0])
	for _, tables := range [][]*plan.TableDef{{a, b}, {b, a}} {
		refs, err := newReplaceReferences(sink)
		require.NoError(t, err)
		for _, tbl := range tables {
			require.NoError(t, refs.addChildTable(parent, tbl, "`child`"))
		}
		require.False(t, refs.independentDeletes)
	}
}

func TestReplaceChildCheckKeepsAssignedTimePrecision(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.New(types.T_time, 0, 6)
	rows := batch.NewWithTypes([]types.Type{typ}, mp)
	defer rows.Clean(mp)
	tm, err := types.ParseTime("12:12:01.000001", typ.Scale)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed(rows.Vecs[0], tm, false, mp))
	rows.SetRowCount(1)

	refs := replaceReferences{target: "`t`", cols: []*plan.ColDef{{Name: "p"}, {Name: "u"}}}
	key := replaceReference{children: []int{0}, parents: []int{1}}
	query, err := refs.childCheck(key, rows, 0)
	require.NoError(t, err)
	require.Contains(t, query, "`u` = cast('12:12:01.000001' as time(6))")
}

func TestReplaceSelfFKReferencePrefix(t *testing.T) {
	sink := &plan.Node{
		ObjRef: &plan.ObjectRef{SchemaName: "db"},
		TableDef: &plan.TableDef{
			Name: "branch",
			Cols: []*plan.ColDef{{Name: "i", ColId: 42}, {Name: "a", ColId: 7}, {Name: "b", ColId: 9}},
			Fkeys: []*plan.ForeignKeyDef{
				{ForeignTbl: 23, Cols: []uint64{42}},
				{Cols: []uint64{9, 7}, ForeignCols: []uint64{42, 7}},
			},
		},
		ProjectList: make([]*plan.Expr, 3),
	}
	refs, err := newReplaceReferences(sink)
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	typ := types.T_int32.ToType()
	rows := batch.NewWithTypes([]types.Type{typ, typ, typ}, mp)
	defer rows.Clean(mp)
	for i, missing := range [][]bool{{false, false, false}, {true, false, false}, {false, true, false}} {
		require.NoError(t, vector.AppendFixedList(rows.Vecs[i], []int32{1, 2, 3}, missing, mp))
	}
	rows.SetRowCount(3)

	// A previous batch proved the table has no participating child.
	// Either NULL component exempts the first two rows. Row 3 invalidates
	// that proof for the following batch.
	refs.workspaceClear = true
	prefixEnd, err := refs.bulkPrefix(nil, rows)
	require.NoError(t, err)
	require.Equal(t, 2, prefixEnd)
	require.False(t, refs.workspaceClear)

	check := func(row int) string {
		query, err := refs.childCheck(refs.keys[0], rows, row)
		require.NoError(t, err)
		return query
	}
	require.Empty(t, check(0))
	require.Empty(t, check(1))
	require.Contains(t, check(2), "`i` = 3 and `a` = 3")

	sink.ProjectList = sink.ProjectList[:2]
	_, err = newReplaceReferences(sink)
	require.Error(t, err)
}

// A hash build that merges several pipelines reads all of them before any
// probe: each pipeline merges its small batches first. A single build pipeline
// has no merge, and the probe side keeps its batches.
func TestBroadcastBuildInputsMergeSmallBatches(t *testing.T) {
	node := engine.Node{Id: "local", Addr: "127.0.0.1:6101", Mcpu: 2}
	for _, workers := range [][]int{{1}, {4}, {1, 2}} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, engine.Nodes{node})
			col := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
			join := hashjoin.NewArgument()
			join.EqConds = [][]*plan.Expr{{col}, {col}}
			probe := newShuffleJoinTestScope(t, node, 2)
			probe.setRootOperator(join)
			builds := make([]*Scope, len(workers))
			for i, mcpu := range workers {
				builds[i] = newShuffleJoinTestScope(t, node, mcpu)
			}
			probes := c.compileBuildSideForBroadcastJoin(&plan.Node{}, []*Scope{probe}, builds)
			require.Len(t, probes, 1)
			require.Same(t, join, probes[0].RootOp)
			for _, build := range builds {
				conn, ok := build.RootOp.(*connector.Connector)
				if len(workers) == 1 && workers[0] == 1 {
					require.False(t, ok, "one pipeline builds without a merge")
					continue
				}
				require.True(t, ok)
				require.True(t, conn.MergeSmallBatches)
			}
		})
	}
}

func TestMembershipCollectorsOnlyOnTheHashBuildNode(t *testing.T) {
	nodes := engine.Nodes{{Id: "local", Addr: "127.0.0.1:6101", Mcpu: 2}, {Id: "remote", Addr: "127.0.0.1:6102", Mcpu: 2}}
	for _, tc := range []struct {
		name string
		node int
	}{{"local-control", 0}, {"remote-build-and-probe", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, nodes)
			col := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
			join := hashjoin.NewArgument()
			join.EqConds = [][]*plan.Expr{{col}, {col}}
			spec := &plan.RuntimeFilterSpec{UseMembershipFilter: true, MustApply: true, Expr: col}
			join.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{spec}
			probe := newShuffleJoinTestScope(t, nodes[tc.node], 1)
			probe.setRootOperator(join)
			builds := []*Scope{newShuffleJoinTestScope(t, nodes[tc.node], 1), newShuffleJoinTestScope(t, nodes[tc.node], 1)}
			node := &plan.Node{RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{spec}}
			c.compileBuildSideForBroadcastJoin(node, []*Scope{probe}, builds)
			merged := probe.PreScopes[len(probe.PreScopes)-1]
			hb := merged.RootOp.(*hashbuild.HashBuild)
			if tc.node == 0 {
				require.NotNil(t, hb.MembershipGroup)
				require.IsType(t, &membershipcollect.MembershipCollect{}, builds[0].RootOp.GetOperatorBase().GetChildren(0))
			} else {
				require.True(t, sameExecutionNode(merged.NodeInfo, nodes[0]), "the hash build runs on the coordinator")
				if hb.MembershipGroup != nil {
					collector := builds[0].RootOp.GetOperatorBase().GetChildren(0)
					_, _, err := convertToPipelineInstruction(collector, c.proc, &scopeContext{}, 1)
					require.NoError(t, err, "a remote build input must be executable on its CN")
				}
				require.Nil(t, hb.MembershipGroup, "remote inputs must not collect into the coordinator's local group")
			}
		})
	}
}

func TestLocalGroupHashEligibility(t *testing.T) {
	varchar := plan.Type{Id: int32(types.T_varchar)}
	padded := varchar
	padded.PadSpace = true
	unicodeKey := varchar
	unicodeKey.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
	unicodeKey.CollationVersion = uint32(types.CollationVersionV1)
	for _, tc := range []struct {
		name      string
		typ       plan.Type
		groups    float64
		composite bool
		want      int
	}{
		{"full", varchar, 90, false, 1},
		{"low NDV", varchar, 1, false, 0},
		{"fixed", plan.Type{Id: int32(types.T_int64)}, 90, false, 0},
		{"subset", varchar, 90, true, 0},
		{"collation", unicodeKey, 90, false, 0},
		{"pad space", padded, 90, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCompileForShuffleGroupTest(t)
			node, nodes := newShuffleGroupTestNodes(4)
			nodes[0].Stats.Outcnt = 100
			node.Stats.Outcnt = tc.groups
			node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Hash
			node.GroupBy[0].Typ = tc.typ
			if tc.composite {
				node.GroupBy = append(node.GroupBy, node.GroupBy[0])
			}
			scope := newShuffleGroupInputScope(t, 4)
			result := c.compileShuffleGroup(node, []*Scope{scope}, nodes)
			s := result[0].RootOp.GetOperatorBase().GetChildren(0).(*shuffle.Shuffle)
			require.Equal(t, tc.want, s.GroupInputCols)
		})
	}
}
