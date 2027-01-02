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

package frontend

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	util2 "github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type preparedTestCompiler struct {
	plan2.CompilerContext
	proc *process.Process
}

func (c *preparedTestCompiler) GetProcess() *process.Process { return c.proc }

type mockCompile struct {
	runFunc               func(uint64) (*util2.RunResult, error)
	getPlanFunc           func() *plan.Plan
	releaseFunc           func()
	planGenerationRebuilt bool
	planSnapshotTS        timestamp.Timestamp
	hasPlanSnapshotTS     bool
}

func TestResourceAttemptOwnerEligible(t *testing.T) {
	require.True(t, resourceAttemptOwnerEligible(&Session{}))
	require.False(t, resourceAttemptOwnerEligible(&backSession{}))
	derived := &Session{}
	derived.ReplaceDerivedStmt(true)
	require.False(t, resourceAttemptOwnerEligible(derived))
}

func (m *mockCompile) Run(ts uint64) (*util2.RunResult, error) { return m.runFunc(ts) }
func (m *mockCompile) GetPlan() *plan.Plan                     { return m.getPlanFunc() }
func (m *mockCompile) PlanGenerationRebuilt() bool             { return m.planGenerationRebuilt }
func (m *mockCompile) PlanSnapshotTS() (timestamp.Timestamp, bool) {
	return m.planSnapshotTS, m.hasPlanSnapshotTS
}
func (m *mockCompile) Release()              { m.releaseFunc() }
func (m *mockCompile) SetOriginSQL(s string) {}

func TestTxnComputationWrapper_Run(t *testing.T) {
	expectedResult := &util2.RunResult{AffectRows: 10}
	expectedPlan := &plan.Plan{}

	mockComp := &mockCompile{
		runFunc: func(ts uint64) (*util2.RunResult, error) {
			return expectedResult, nil
		},
		getPlanFunc: func() *plan.Plan {
			return expectedPlan
		},
		releaseFunc: func() {},
	}

	cwft := &TxnComputationWrapper{
		compile: mockComp,
	}

	// Test successful run
	res, err := cwft.Run(100)
	assert.NoError(t, err)
	assert.Equal(t, expectedResult, res)
	assert.Equal(t, expectedPlan, cwft.plan)
	assert.Equal(t, expectedResult, cwft.runResult)
	assert.Nil(t, cwft.compile) // Should be cleared after Run
}

func TestTxnComputationWrapper_Run_Error(t *testing.T) {
	expectedErr := assert.AnError
	expectedPlan := &plan.Plan{}

	mockComp := &mockCompile{
		runFunc: func(ts uint64) (*util2.RunResult, error) {
			return nil, expectedErr
		},
		getPlanFunc: func() *plan.Plan {
			return expectedPlan
		},
		releaseFunc: func() {},
	}

	cwft := &TxnComputationWrapper{
		compile: mockComp,
	}

	// Test error run
	res, err := cwft.Run(100)
	assert.Error(t, err)
	assert.Equal(t, expectedErr, err)
	assert.Nil(t, res)
	assert.Equal(t, expectedPlan, cwft.plan)
	assert.Nil(t, cwft.compile)
}

func TestTxnComputationWrapperRunMarksInvalidPreparedPlanForRebuild(t *testing.T) {
	prepared := &PrepareStmt{}
	mockComp := &mockCompile{
		runFunc: func(uint64) (*util2.RunResult, error) {
			return &util2.RunResult{}, nil
		},
		getPlanFunc:           func() *plan.Plan { return &plan.Plan{} },
		releaseFunc:           func() {},
		planGenerationRebuilt: true,
	}
	cwft := &TxnComputationWrapper{
		compile:      mockComp,
		preparedStmt: prepared,
	}

	_, err := cwft.Run(100)
	require.NoError(t, err)
	require.True(t, prepared.needsRebuild)
	require.True(t, prepared.compileNeedsRebuild)
}

func TestCompleteCompileExecutionFromProductionRunnerKeepsTerminalOwnership(t *testing.T) {
	prepared := &PrepareStmt{}
	newPlan := &plan.Plan{}
	newTS := timestamp.Timestamp{PhysicalTime: 20}
	released := 0
	running := &mockCompile{
		runFunc:               func(uint64) (*util2.RunResult, error) { return &util2.RunResult{}, nil },
		getPlanFunc:           func() *plan.Plan { return newPlan },
		releaseFunc:           func() { released++ },
		planGenerationRebuilt: true,
		planSnapshotTS:        newTS,
		hasPlanSnapshotTS:     true,
	}
	cwft := &TxnComputationWrapper{preparedStmt: prepared}

	// Production runs the returned Compile directly, then invokes the terminal
	// generation hook from executeStmt/executeStmtInBack before their sole
	// Release. The hook must update frontend state without taking that owner.
	_, err := running.Run(0)
	require.NoError(t, err)
	cwft.completeCompileExecution(running, err)
	require.Same(t, newPlan, cwft.plan)
	require.Equal(t, newTS, cwft.planSnapshotTS)
	require.True(t, prepared.needsRebuild)
	require.True(t, prepared.compileNeedsRebuild)
	require.Zero(t, released)

	running.Release()
	require.Equal(t, 1, released)
}

func TestTxnComputationWrapperRunPublishesRebuiltSessionCachedPlan(t *testing.T) {
	ses := &Session{planCache: newPlanCache(1)}
	stmt := &trackedStatement{}
	oldPlan := &plan.Plan{}
	newPlan := &plan.Plan{}
	oldTS := timestamp.Timestamp{PhysicalTime: 10}
	newTS := timestamp.Timestamp{PhysicalTime: 20}
	ses.cachePlanWithSnapshots(
		"cached", []tree.Statement{stmt}, []*plan.Plan{oldPlan},
		[]timestamp.Timestamp{oldTS})

	released := 0
	cwft := &TxnComputationWrapper{
		stmt:                 stmt,
		stmtBorrowed:         true,
		plan:                 oldPlan,
		ses:                  ses,
		cachedPlanSQL:        "cached",
		cachedPlanGeneration: oldPlan,
		compile: &mockCompile{
			runFunc: func(uint64) (*util2.RunResult, error) {
				return &util2.RunResult{}, nil
			},
			getPlanFunc:           func() *plan.Plan { return newPlan },
			releaseFunc:           func() { released++ },
			planGenerationRebuilt: true,
			planSnapshotTS:        newTS,
			hasPlanSnapshotTS:     true,
		},
	}

	_, err := cwft.Run(100)
	require.NoError(t, err)
	require.Equal(t, 1, released)
	require.Same(t, newPlan, ses.planCache.get("cached").plans[0])
	require.Equal(t, newTS, ses.planCache.get("cached").planSnapshotTS[0])
	require.Zero(t, stmt.freed)

	cwft.Free()
	ses.cleanCache()
	require.Equal(t, 1, stmt.freed)
}

func TestTxnComputationWrapperRunLazilyInvalidatesFailedRebuild(t *testing.T) {
	ses := &Session{planCache: newPlanCache(1)}
	stmt := &trackedStatement{}
	oldPlan := &plan.Plan{}
	ses.cachePlanWithSnapshots(
		"cached", []tree.Statement{stmt}, []*plan.Plan{oldPlan},
		[]timestamp.Timestamp{{PhysicalTime: 10}})

	cwft := &TxnComputationWrapper{
		stmt:                 stmt,
		stmtBorrowed:         true,
		plan:                 oldPlan,
		ses:                  ses,
		cachedPlanSQL:        "cached",
		cachedPlanGeneration: oldPlan,
		compile: &mockCompile{
			runFunc:               func(uint64) (*util2.RunResult, error) { return nil, assert.AnError },
			getPlanFunc:           func() *plan.Plan { return oldPlan },
			releaseFunc:           func() {},
			planGenerationRebuilt: true,
		},
	}

	_, err := cwft.Run(100)
	require.ErrorIs(t, err, assert.AnError)
	require.False(t, ses.isCached("cached"))
	require.Zero(t, stmt.freed, "the running wrapper still borrows the cached AST")

	cwft.Free()
	require.Nil(t, ses.getCachedPlan("cached"))
	require.Equal(t, 1, stmt.freed)
}

func TestPrepareStmtInvalidatesCachedCompileWithoutDoubleRelease(t *testing.T) {
	proc := testutil.NewProcess(t)
	cached := compile.NewCompile("", "", "", "", "", nil, proc, nil, false, nil, time.Now())
	cached.SetIsPrepare(true)
	prepared := &PrepareStmt{compiles: preparedCompiles{first: cached}}

	invalidated := prepared.invalidateCachedCompile()
	require.Len(t, invalidated, 1)
	require.Same(t, cached, invalidated[0])
	require.Nil(t, prepared.compiles.first)
	require.True(t, prepared.needsRebuild)
	require.True(t, prepared.compileNeedsRebuild)

	// The execution wrapper remains the sole owner of the matching release.
	cached.Release()
}

// newPreparedExecuteEnv sets up a session holding a prepared "select 1" and a
// computation wrapper that executes it through the binary protocol, so tests
// can drive cw.Compile through initExecuteStmtParam.
func newPreparedExecuteEnv(t testing.TB, stmtID uint32) (*Session, *PrepareStmt, *TxnComputationWrapper, *ExecCtx) {
	return newPreparedExecuteEnvForSQL(t, stmtID, "select 1")
}

func newPreparedExecuteEnvForSQL(t testing.TB, stmtID uint32, sql string) (*Session, *PrepareStmt, *TxnComputationWrapper, *ExecCtx) {
	return newPreparedExecuteEnvForSQLWithCompilerContext(
		t, stmtID, sql, plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t)))
}

func newPreparedExecuteEnvForSQLWithCompilerContext(
	t testing.TB,
	stmtID uint32,
	sql string,
	compilerContext plan2.CompilerContext,
	beforePrepare ...func(context.Context, *Session),
) (*Session, *PrepareStmt, *TxnComputationWrapper, *ExecCtx) {
	ctx := statistic.ContextWithStatsInfo(context.Background(), statistic.NewStatsInfo())
	ctx = defines.AttachAccount(ctx, sysAccountID, rootID, moAdminRoleID)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	for _, setup := range beforePrepare {
		setup(ctx, ses)
	}
	proc := ses.GetProc()
	require.NotNil(t, proc)
	proc.Base.SessionInfo.StorageEngine = &disttae.Engine{}

	stmtName := getPrepareStmtName(stmtID)
	prepareString := tree.NewPrepareString(tree.Identifier(stmtName), sql)
	stmts, err := mysql.Parse(ctx, prepareString.Sql, 1)
	require.NoError(t, err)
	preparePlan, err := buildPlan(ctx, nil, compilerContext, prepareString)
	require.NoError(t, err)

	prepareStmt := &PrepareStmt{
		Name:                       stmtName,
		Sql:                        prepareString.Sql,
		PreparePlan:                preparePlan,
		PrepareStmt:                stmts[0],
		NativeMode:                 ses.sqlModeHasMatrixOneNative(),
		OnlyFullGroupBy:            ses.sqlModeHasOnlyFullGroupBy(),
		BoolSumAvg:                 ses.sqlModeHasEnableBoolSumAvg(),
		divPrecisionIncrement:      ses.currentDivPrecisionIncrement(),
		sqlModeFlagsSet:            true,
		divPrecisionIncrementSet:   true,
		getFromSendLongData:        make(map[int]struct{}),
		protocolVersion:            currentProtocolVersion(proc),
		directResultParamPositions: plan2.PreparedPlanDirectResultParamPositions(preparePlan.GetDcl().GetPrepare().Plan),
		inetNtoaParamPositions:     plan2.PreparedPlanInetNtoaParamPositions(preparePlan.GetDcl().GetPrepare().Plan),
		jsonComparisonParamPositions: plan2.PreparedJSONComparisonParamPositions(
			preparePlan.GetDcl().GetPrepare().Plan),
		jsonMemberOfParamPositions: plan2.PreparedJSONMemberOfParamPositions(
			preparePlan.GetDcl().GetPrepare().Plan),
		bitCountOverloadParamPositions: plan2.PreparedPlanBitCountFallbackParamPositions(
			preparePlan.GetDcl().GetPrepare().Plan),
	}
	prepareStmt.refreshOffsetMetadata(preparePlan.GetDcl().GetPrepare().Plan)
	prepareStmt.refreshGenerateSeriesParamMetadata(preparePlan.GetDcl().GetPrepare().Plan)
	require.NoError(t, ses.SetPrepareStmt(ctx, stmtName, prepareStmt))

	cw := InitTxnComputationWrapper(ses, stmts[0], proc)
	cw.plan = preparePlan.GetDcl().GetPrepare().Plan
	cw.binaryPrepare = true
	cw.stmtBorrowed = true
	execCtx := &ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		proc:   proc,
		resper: ses.GetResponser(),
		input: &UserInput{
			stmtName:            stmtName,
			isBinaryProtExecute: true,
		},
	}
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)
	proc.SetResolveVariableFunc(ses.txnCompileCtx.ResolveVariable)
	proc.SetResolveVariableTypeFunc(ses.txnCompileCtx.ResolveVariableType)
	proc.SetResolveVariableIsBinFunc(ses.txnCompileCtx.ResolveVariableIsBin)
	proc.SetResolveVariableStringDomainFunc(ses.txnCompileCtx.ResolveVariableStringDomain)
	return ses, prepareStmt, cw, execCtx
}

func TestInitExecuteStmtParamPreservesStaticBinarySourceType(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 102, "select ?, ?")
	defer prepareStmt.Close()

	require.NoError(t, ses.setUserDefinedVarWithType(
		"binary_param", "AB\x00\x00", "", false,
		plan.Type{Id: int32(types.T_varbinary), Charset: uint32(types.CharsetBinary)}))
	require.NoError(t, ses.SetUserDefinedVar("text_param", "text", ""))
	isBin, err := ses.txnCompileCtx.ResolveVariableIsBin("binary_param", false, false)
	require.NoError(t, err)
	require.False(t, isBin)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("text_param", false, false)
	require.NoError(t, err)
	require.False(t, isBin)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("system_var", true, false)
	require.NoError(t, err)
	require.False(t, isBin)
	value, err := ses.txnCompileCtx.ResolveVariable("missing", false, false)
	require.NoError(t, err)
	require.Nil(t, value)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("missing", false, false)
	require.NoError(t, err)
	require.False(t, isBin)
	cw.proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		variable, err := ses.GetUserDefinedVar(name)
		if err != nil {
			return nil, err
		}
		return variable.Value, nil
	})
	execPlan := &plan.Execute{
		Name: prepareStmt.Name,
		Args: []*plan.Expr{
			{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "binary_param"}}},
			{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "text_param"}}},
		},
	}

	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, execPlan, "")
	require.NoError(t, err)
	require.False(t, cw.proc.GetPrepareParamIsBin(0))
	require.False(t, cw.proc.GetPrepareParamIsBin(1))
	require.Equal(t, plan2.ParamValue{
		Value: "AB\x00\x00", IsBin: false, EnableNumericPrefix: true,
		SourceType: types.NewWithCharset(types.T_varbinary, 0, 0, types.CharsetBinary), HasSourceType: true,
	}, mustParamValue(cw.paramVals[0]))
	require.Equal(t, plan2.ParamValue{
		Value: "text", IsBin: false, EnableNumericPrefix: true,
		SourceType: types.NewWithCharset(types.T_text, 0, 0, types.CharsetLegacy), HasSourceType: true,
	}, mustParamValue(cw.paramVals[1]))

	params := cw.proc.GetPrepareParams()
	require.Equal(t, types.StringSourceSQLPrepare, cw.proc.GetPrepareParamsStringSource())
	require.NoError(t, ses.SetUserDefinedVar("binary_param", "now-text", ""))
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, execPlan, "")
	require.NoError(t, err)
	// The statement owns its parameter storage and every execution rewrites it.
	require.Same(t, params, cw.proc.GetPrepareParams(), "the statement's parameter storage is reused")
	require.False(t, cw.proc.GetPrepareParamIsBin(0))
	require.Equal(t, "now-text", cw.proc.GetPrepareParams().GetStringAt(0))
	require.Equal(t, types.StringSourceSQLPrepare, cw.proc.GetPrepareParamsStringSource())

	current := cw.proc.GetPrepareParams()
	cw.proc.SetPrepareParams(vector.NewVec(types.T_text.ToType(), cw.proc.Mp()))
	// The process only borrowed them: installing other parameters frees nothing
	// of the statement's, which releases its storage when it is closed.
	require.Equal(t, "now-text", current.GetStringAt(0))
	require.False(t, cw.proc.GetPrepareParamIsBin(0), "binary metadata must not leak into the next execution")
	cw.proc.GetPrepareParams().Free(cw.proc.Mp())
	cw.proc.SetPrepareParams(nil)
}

func TestBinaryProtocolPreparedParamRebindsStringDomain(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 103, "select ?")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	install := func(mysqlType defines.MysqlType) *vector.Vector {
		params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte("中中"), false, cw.proc.Mp()))
		prepareStmt.params = params
		prepareStmt.paramsMP = cw.proc.Mp()
		prepareStmt.ParamTypes = []byte{byte(mysqlType), 0}
		return params
	}

	previous := install(defines.MYSQL_TYPE_BLOB)
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.True(t, preparedParamValueIsBinaryString(cw, 0))

	cw.proc.SetPrepareParams(nil)
	current := install(defines.MYSQL_TYPE_VAR_STRING)
	previous.Free(cw.proc.Mp())
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.False(t, preparedParamValueIsBinaryString(cw, 0),
		"a text rebind must clear the previous binary domain")

	cw.proc.SetPrepareParams(nil)
	next := install(defines.MYSQL_TYPE_LONG_BLOB)
	current.Free(cw.proc.Mp())
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.True(t, preparedParamValueIsBinaryString(cw, 0),
		"a later binary rebind must not reuse the text domain")
	cw.proc.SetPrepareParams(nil)
	next.Free(cw.proc.Mp())
	prepareStmt.params = nil
}

func TestCOMStmtJsonUnquoteRebindExecutesWithWireStringDomain(t *testing.T) {
	const query = "select json_unquote(?)"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 122, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	cachedPlan, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
	require.NoError(t, err)
	for _, tc := range []struct {
		name       string
		mysqlType  defines.MysqlType
		wantBinary bool
		wantErr    bool
	}{
		{name: "text rebind", mysqlType: defines.MYSQL_TYPE_VAR_STRING},
		{name: "binary rebind", mysqlType: defines.MYSQL_TYPE_LONG_BLOB, wantBinary: true, wantErr: true},
		{name: "text rebind after binary", mysqlType: defines.MYSQL_TYPE_VAR_STRING},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, proto.ParseExecuteData(
				execCtx.reqCtx, cw.proc, prepareStmt,
				buildStringExecutePacket(proto, tc.mysqlType, "plain"), 0))

			_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			if owned && executionStmt != nil {
				defer executionStmt.Free()
			}
			require.Equal(t, tc.wantBinary, preparedParamValueIsBinaryString(cw, 0))

			queryPlan := runtimePlan.GetQuery()
			projects := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]].ProjectList
			require.Len(t, projects, 1)
			executor, err := colexec.NewExpressionExecutor(cw.proc, projects[0])
			require.NoError(t, err)
			defer executor.Free()
			input := batch.EmptyForConstFoldBatch
			result, err := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, result.Length())
			require.Equal(t, "plain", result.GetStringAt(0))
			require.Equal(t, types.StringDomainText, types.StaticStringDomain(*result.GetType()))

			after, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
			require.NoError(t, err)
			require.Equal(t, cachedPlan, after, "execute-time rebinding must not mutate the cached plan")
		})
	}
}

func TestCOMStmtJsonQuoteRebindExecutesWithWireStringDomain(t *testing.T) {
	const query = "select json_quote(?)"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 123, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	cachedPlan, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
	require.NoError(t, err)
	for _, tc := range []struct {
		name       string
		mysqlType  defines.MysqlType
		wantBinary bool
		wantErr    bool
	}{
		{name: "text rebind", mysqlType: defines.MYSQL_TYPE_VAR_STRING},
		{name: "binary rebind", mysqlType: defines.MYSQL_TYPE_LONG_BLOB, wantBinary: true, wantErr: true},
		{name: "text rebind after binary", mysqlType: defines.MYSQL_TYPE_VAR_STRING},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, proto.ParseExecuteData(
				execCtx.reqCtx, cw.proc, prepareStmt,
				buildStringExecutePacket(proto, tc.mysqlType, "plain"), 0))

			_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			if owned && executionStmt != nil {
				defer executionStmt.Free()
			}
			require.Equal(t, tc.wantBinary, preparedParamValueIsBinaryString(cw, 0))

			queryPlan := runtimePlan.GetQuery()
			projects := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]].ProjectList
			require.Len(t, projects, 1)
			executor, err := colexec.NewExpressionExecutor(cw.proc, projects[0])
			require.NoError(t, err)
			defer executor.Free()
			input := batch.EmptyForConstFoldBatch
			result, err := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, result.Length())
			require.Equal(t, `"plain"`, result.GetStringAt(0))
			require.Equal(t, types.StringDomainText, types.StaticStringDomain(*result.GetType()))

			after, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
			require.NoError(t, err)
			require.Equal(t, cachedPlan, after, "execute-time rebinding must not mutate the cached plan")
		})
	}
}

func evaluatePreparedIntervalProjection(
	t *testing.T,
	cw *TxnComputationWrapper,
	runtimePlan *plan.Plan,
) (int64, bool) {
	t.Helper()
	query := runtimePlan.GetQuery()
	require.NotNil(t, query)
	require.NotEmpty(t, query.Steps)
	project := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Len(t, project.ProjectList, 1)
	executor, err := colexec.NewExpressionExecutor(cw.proc, project.ProjectList[0])
	require.NoError(t, err)
	defer executor.Free()
	result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_int64, result.GetType().Oid)
	if result.GetNulls().Contains(0) {
		return 0, true
	}
	return vector.GetFixedAtNoTypeCheck[int64](result, 0), false
}

func TestSQLPreparedDateIntervalMarkerExecutesAcrossValues(t *testing.T) {
	type execution struct {
		value    any
		want     int64
		wantNull bool
	}
	for scenarioIndex, scenario := range []struct {
		name       string
		query      string
		executions []execution
	}{
		{
			name:  "date add second switches numeric text null and invalid",
			query: "select timestampdiff(second, '2026-01-01', date_add('2026-01-01', interval ? second))",
			executions: []execution{
				{value: int64(3), want: 3},
				{value: int64(-3), want: -3},
				{value: nil, wantNull: true},
				{value: "4", want: 4},
				{value: "not-an-interval", wantNull: true},
				{value: int64(5), want: 5},
			},
		},
		{
			name:  "date sub day second composite and invalid",
			query: "select timestampdiff(second, '2026-01-01', date_sub('2026-01-01', interval ? day_second))",
			executions: []execution{
				{value: "1 02:03:04", want: -93784},
				{value: "1 02:03:04:05", wantNull: true},
				{value: "0 00:00:01", want: -1},
			},
		},
		{
			name:  "date add year month composite and invalid",
			query: "select timestampdiff(month, '2026-01-01', date_add('2026-01-01', interval ? year_month))",
			executions: []execution{
				{value: "1-2", want: 14},
				{value: "1-2-3", wantNull: true},
				{value: "0-1", want: 1},
			},
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
				t, uint32(27320+scenarioIndex), scenario.query)
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()
			execCtx.input.isBinaryProtExecute = false
			cw.binaryPrepare = false
			execPlan := &plan.Execute{
				Name: prepareStmt.Name,
				Args: []*plan.Expr{{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "interval_value"}}}},
			}
			cachedPlan, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
			require.NoError(t, err)

			for executionIndex, execution := range scenario.executions {
				require.NoError(t, ses.SetUserDefinedVar("interval_value", execution.value, ""))
				_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
					execCtx, ses, cw, execPlan, "")
				require.NoError(t, err, "execution %d", executionIndex)
				got, gotNull := evaluatePreparedIntervalProjection(t, cw, runtimePlan)
				require.Equal(t, execution.wantNull, gotNull, "execution %d", executionIndex)
				if !gotNull {
					require.Equal(t, execution.want, got, "execution %d", executionIndex)
				}
				if owned && executionStmt != nil {
					executionStmt.Free()
				}
				after, marshalErr := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
				require.NoError(t, marshalErr)
				require.Equal(t, cachedPlan, after, "execution %d mutated the cached plan", executionIndex)
			}
		})
	}
}

func TestCOMStmtPreparedDateIntervalMarkerExecutesAcrossWireTypes(t *testing.T) {
	type execution struct {
		packet    func(*MysqlProtocolImpl) []byte
		want      int64
		wantNull  bool
		paramNull bool
	}
	for scenarioIndex, scenario := range []struct {
		name       string
		query      string
		executions []execution
	}{
		{
			name:  "date sub second switches integer text null and invalid",
			query: "select timestampdiff(second, '2026-01-01', date_sub('2026-01-01', interval ? second))",
			executions: []execution{
				{packet: func(*MysqlProtocolImpl) []byte { return buildLongLongExecutePacket(3, false) }, want: -3},
				{packet: func(*MysqlProtocolImpl) []byte { return buildLongLongExecutePacket(^uint64(2), false) }, want: 3},
				{packet: func(*MysqlProtocolImpl) []byte { return buildNullExecutePacket(defines.MYSQL_TYPE_NULL) }, wantNull: true, paramNull: true},
				{packet: func(proto *MysqlProtocolImpl) []byte {
					return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "4")
				}, want: -4},
				{packet: func(proto *MysqlProtocolImpl) []byte {
					return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "not-an-interval")
				}, wantNull: true},
				{packet: func(*MysqlProtocolImpl) []byte { return buildLongLongExecutePacket(5, false) }, want: -5},
			},
		},
		{
			name:  "date add day second composite and invalid",
			query: "select timestampdiff(second, '2026-01-01', date_add('2026-01-01', interval ? day_second))",
			executions: []execution{
				{packet: func(proto *MysqlProtocolImpl) []byte {
					return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "1 02:03:04")
				}, want: 93784},
				{packet: func(proto *MysqlProtocolImpl) []byte {
					return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "1 02:03:04:05")
				}, wantNull: true},
				{packet: func(proto *MysqlProtocolImpl) []byte {
					return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "0 00:00:01")
				}, want: 1},
			},
		},
		{
			name:  "date sub year month composite and invalid",
			query: "select timestampdiff(month, '2026-01-01', date_sub('2026-01-01', interval ? year_month))",
			executions: []execution{
				{packet: func(proto *MysqlProtocolImpl) []byte {
					return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "1-2")
				}, want: -14},
				{packet: func(proto *MysqlProtocolImpl) []byte {
					return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "1-2-3")
				}, wantNull: true},
				{packet: func(proto *MysqlProtocolImpl) []byte {
					return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "0-1")
				}, want: -1},
			},
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
				t, uint32(27330+scenarioIndex), scenario.query)
			proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, scenario.query)
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
				scratchPrepare.Close()
			}()
			cachedPlan, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
			require.NoError(t, err)

			for executionIndex, execution := range scenario.executions {
				require.NoError(t, proto.ParseExecuteData(
					execCtx.reqCtx, cw.proc, prepareStmt, execution.packet(proto), 0))
				require.Equal(t, execution.paramNull, prepareStmt.params.GetNulls().Contains(0),
					"execution %d protocol NULL state", executionIndex)
				_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
					execCtx, ses, cw, nil, prepareStmt.Name)
				require.NoError(t, err, "execution %d", executionIndex)
				got, gotNull := evaluatePreparedIntervalProjection(t, cw, runtimePlan)
				require.Equal(t, execution.wantNull, gotNull, "execution %d", executionIndex)
				if !gotNull {
					require.Equal(t, execution.want, got, "execution %d", executionIndex)
				}
				if owned && executionStmt != nil {
					executionStmt.Free()
				}
				after, marshalErr := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
				require.NoError(t, marshalErr)
				require.Equal(t, cachedPlan, after, "execution %d mutated the cached plan", executionIndex)
				prepareStmt.clearBinaryParamState(cw.proc)
			}
		})
	}
}

func TestCOMStmtPreparedConversionPreservesBitWireDomain(t *testing.T) {
	const query = "select conv(?, 2, 10)"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 27340, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	// MYSQL_TYPE_BIT is encoded as an unsigned integer on the wire, but its
	// logical domain is a bit string.  The unsigned flag must therefore not
	// make the prepared plan take the UINT64 CONV path.  A LONGLONG rebind is
	// included to prove that changing the wire type still changes the logical
	// plan and that a later BIT bind does not inherit the numeric domain.
	makePacket := func(tp defines.MysqlType, value uint64, unsigned bool) []byte {
		packet := buildLongLongExecutePacket(value, unsigned)
		packet[7] = byte(tp)
		return packet
	}

	evaluate := func(runtimePlan *plan.Plan) string {
		t.Helper()
		queryPlan := runtimePlan.GetQuery()
		require.NotNil(t, queryPlan)
		require.NotEmpty(t, queryPlan.Steps)
		project := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]]
		require.Len(t, project.ProjectList, 1)
		executor, err := colexec.NewExpressionExecutor(cw.proc, project.ProjectList[0])
		require.NoError(t, err)
		defer executor.Free()
		result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
		require.Equal(t, types.T_varchar, result.GetType().Oid)
		require.False(t, result.GetNulls().Contains(0))
		return result.GetStringAt(0)
	}

	for _, tc := range []struct {
		name       string
		tp         defines.MysqlType
		value      uint64
		unsigned   bool
		wantType   types.T
		wantResult string
	}{
		{name: "signed bit", tp: defines.MYSQL_TYPE_BIT, value: 15, wantType: types.T_bit, wantResult: "15"},
		{name: "unsigned bit", tp: defines.MYSQL_TYPE_BIT, value: 16, unsigned: true, wantType: types.T_bit, wantResult: "16"},
		{name: "ordinary signed integer", tp: defines.MYSQL_TYPE_LONGLONG, value: 15, wantType: types.T_int64, wantResult: "1"},
		{name: "ordinary unsigned integer", tp: defines.MYSQL_TYPE_LONGLONG, value: 15, unsigned: true, wantType: types.T_uint64, wantResult: "1"},
		{name: "bit after integer rebind", tp: defines.MYSQL_TYPE_BIT, value: 15, unsigned: true, wantType: types.T_bit, wantResult: "15"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, proto.ParseExecuteData(
				execCtx.reqCtx, cw.proc, prepareStmt,
				makePacket(tc.tp, tc.value, tc.unsigned), 0))
			_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			if owned && executionStmt != nil {
				defer executionStmt.Free()
			}
			require.Len(t, cw.paramVals, 1)
			paramValue, ok := plan2.AsParamValue(cw.paramVals[0])
			require.True(t, ok)
			require.True(t, paramValue.HasRuntimeType)
			require.Equal(t, tc.wantType, paramValue.RuntimeType.Oid,
				"wire type %v unsigned=%v", tc.tp, tc.unsigned)
			require.Equal(t, tc.wantResult, evaluate(runtimePlan))
			prepareStmt.clearBinaryParamState(cw.proc)
		})
	}
}

func TestCOMStmtRegexpRebindExecutesWithWireStringDomain(t *testing.T) {
	const query = "select regexp_instr(?, ?, 2), regexp_replace(?, ?, ?, 1, 0), " +
		"regexp_instr(regexp_substr(?, ?), ?, 1)"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 104, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	buildPacket := func(mysqlTypes []defines.MysqlType, values []string) []byte {
		require.Len(t, values, len(mysqlTypes))
		headerSize := 5 + (len(values)+7)/8 + 1 + 2*len(values)
		totalSize := headerSize
		for _, value := range values {
			totalSize += 9 + len(value)
		}
		data := make([]byte, totalSize)
		pos := 5 + (len(values)+7)/8
		data[pos] = 1 // new-params-bound flag
		pos++
		for _, mysqlType := range mysqlTypes {
			data[pos] = byte(mysqlType)
			pos += 2 // leave the unsigned flag clear
		}
		for _, value := range values {
			pos = proto.writeStringLenEnc(data, pos, value)
		}
		return data[:pos]
	}

	values := []string{"中中", "中", "中", ".", "X", "中中", "中", "."}
	cachedPlan, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
	require.NoError(t, err)
	typesWithBinary := func(binary ...int) []defines.MysqlType {
		mysqlTypes := make([]defines.MysqlType, len(values))
		for i := range mysqlTypes {
			mysqlTypes[i] = defines.MYSQL_TYPE_VAR_STRING
		}
		for _, i := range binary {
			mysqlTypes[i] = defines.MYSQL_TYPE_LONG_BLOB
		}
		return mysqlTypes
	}

	for _, tc := range []struct {
		name              string
		mysqlTypes        []defines.MysqlType
		replacement       string
		wantInstr         int64
		wantReplace       string
		wantReplaceBinary bool
	}{
		{
			name:       "all text",
			mysqlTypes: typesWithBinary(),
			wantInstr:  2, wantReplace: "X",
		},
		{
			name:       "all binary rebind",
			mysqlTypes: typesWithBinary(0, 1, 2, 3, 4, 5, 6, 7),
			wantInstr:  4, wantReplace: "XXX", wantReplaceBinary: true,
		},
		{
			name:       "binary direct instr subject marker with text pattern marker",
			mysqlTypes: typesWithBinary(0),
			wantInstr:  4, wantReplace: "X",
		},
		{
			name:       "binary direct instr pattern marker with text subject marker",
			mysqlTypes: typesWithBinary(1),
			wantInstr:  4, wantReplace: "X",
		},
		{
			name:       "binary direct replacement subject marker with text peers",
			mysqlTypes: typesWithBinary(2),
			wantInstr:  2, wantReplace: "XXX", wantReplaceBinary: true,
		},
		{
			name:       "binary direct replacement pattern marker with text peers",
			mysqlTypes: typesWithBinary(3),
			wantInstr:  2, wantReplace: "XXX", wantReplaceBinary: true,
		},
		{
			name:       "binary direct replacement match pair with text replacement",
			mysqlTypes: typesWithBinary(2, 3),
			wantInstr:  2, wantReplace: "XXX", wantReplaceBinary: true,
		},
		{
			name:        "binary direct replacement latin1 byte with text peer markers",
			mysqlTypes:  typesWithBinary(4),
			replacement: "\xff",
			wantInstr:   2, wantReplace: "ÿ",
		},
		{
			name:        "binary direct replacement cp1252 byte with text peer markers",
			mysqlTypes:  typesWithBinary(4),
			replacement: "\x80",
			wantInstr:   2, wantReplace: "€",
		},
		{
			name:        "binary direct replacement utf8 looking bytes with text peer markers",
			mysqlTypes:  typesWithBinary(4),
			replacement: "中",
			wantInstr:   2, wantReplace: "ä¸\u00ad",
		},
		{
			name:       "binary direct outer pattern marker with text nested result",
			mysqlTypes: typesWithBinary(7),
			wantInstr:  2, wantReplace: "X",
		},
		{
			name:       "binary nested result with binary direct outer pattern marker",
			mysqlTypes: typesWithBinary(5, 7),
			wantInstr:  2, wantReplace: "X",
		},
		{
			// A binary pattern makes the inner result byte-domain, but its
			// unbounded text subject gives that result BLOB width. BLOB is
			// binary-compatible without being a MySQL 3995 trigger.
			name:       "blob nested pattern result with text outer pattern marker",
			mysqlTypes: typesWithBinary(6),
			wantInstr:  2, wantReplace: "X",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caseValues := append([]string(nil), values...)
			if tc.replacement != "" {
				caseValues[4] = tc.replacement
			}
			require.NoError(t, proto.ParseExecuteData(
				execCtx.reqCtx, cw.proc, prepareStmt,
				buildPacket(tc.mysqlTypes, caseValues), 0))

			_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			if owned {
				defer executionStmt.Free()
			}
			for parameter, mysqlType := range tc.mysqlTypes {
				require.Equal(t, mysqlType == defines.MYSQL_TYPE_LONG_BLOB,
					preparedParamValueIsBinaryString(cw, parameter))
			}
			require.Equal(t, types.StringSourceCOMStmt, cw.proc.GetPrepareParamsStringSource())

			queryPlan := runtimePlan.GetQuery()
			projects := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]].ProjectList
			require.Len(t, projects, 3)
			instrExecutor, err := colexec.NewExpressionExecutor(cw.proc, projects[0])
			require.NoError(t, err)
			defer instrExecutor.Free()
			input := batch.NewWithSize(0)
			input.SetRowCount(1)
			instrResult, err := instrExecutor.Eval(cw.proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.wantInstr, vector.GetFixedAtNoTypeCheck[int64](instrResult, 0))

			replaceExecutor, err := colexec.NewExpressionExecutor(cw.proc, projects[1])
			require.NoError(t, err)
			defer replaceExecutor.Free()
			replaceResult, err := replaceExecutor.Eval(cw.proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.wantReplace, replaceResult.GetStringAt(0))
			require.Equal(t, tc.wantReplaceBinary,
				types.StaticStringDomain(*replaceResult.GetType()) == types.StringDomainBinary)

			nestedExecutor, err := colexec.NewExpressionExecutor(cw.proc, projects[2])
			require.NoError(t, err)
			defer nestedExecutor.Free()
			nestedResult, err := nestedExecutor.Eval(cw.proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](nestedResult, 0))

			after, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
			require.NoError(t, err)
			require.Equal(t, cachedPlan, after, "execute-time rebinding must not mutate the cached plan")
		})
	}

	for _, tc := range []struct {
		name   string
		binary []int
	}{
		{name: "binary nested subject result with text outer pattern marker", binary: []int{5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mysqlTypes := typesWithBinary(tc.binary...)
			require.NoError(t, proto.ParseExecuteData(
				execCtx.reqCtx, cw.proc, prepareStmt, buildPacket(mysqlTypes, values), 0))

			_, _, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			if owned && executionStmt != nil {
				executionStmt.Free()
			}
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(moerr.ER_CHARACTER_SET_MISMATCH), moErr.MySQLCode())

			after, marshalErr := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
			require.NoError(t, marshalErr)
			require.Equal(t, cachedPlan, after, "failed rebinding must leave the cached plan reusable")
		})
	}
}

func TestBuildPlanRegexpStaticStringDomainMatrix(t *testing.T) {
	ctx := defines.AttachAccount(context.Background(), sysAccountID, rootID, moAdminRoleID)
	for _, sql := range []string{
		"select _binary'abc' regexp 'a'",
		"select 'abc' not regexp _binary'a'",
		"select regexp_like(_binary'abc', 'a')",
		"select regexp_instr('abc', _binary'b')",
		"select regexp_substr(_binary'abc123', '[0-9]+')",
		"select regexp_replace(_binary'abc123', _binary'[0-9]+', 'X')",
		"select regexp_replace('abc123', '[0-9]+', _binary'X')",
		"select cast(null as binary) regexp 'a'",
		"select 'a' not regexp cast(null as binary(3))",
		"select regexp_like(cast(null as binary), 'a')",
		"select regexp_instr('abc', cast(null as binary))",
		"select regexp_substr(cast(null as binary), 'a')",
		"select regexp_replace('abc', 'a', cast(null as binary))",
		"select cast('abc' as binary) regexp 'a'",
		"select 'abc' regexp cast('a' as binary(1))",
		"select regexp_like(cast('abc' as binary(3)), 'a')",
		"select regexp_instr('abc', cast('b' as binary))",
		"select regexp_substr(cast('abc' as binary), 'a')",
		"select regexp_replace(cast('abc' as binary), 'a', 'X')",
		"select regexp_like(cast(@v as binary(3)), 'a')",
		"select regexp_like(cast(@int_var as binary), 'a')",
		"select regexp_like(cast(@unset_var as binary), 'a')",
		"select regexp_like(cast(@v as binary(0)), 'a')",
		"select regexp_like((select cast('a' as binary)), 'a')",
		"select regexp_like(v, 'a') from (select cast('a' as binary) v) s",
		"select regexp_like((select cast(null as binary)), 'a')",
		"select regexp_like(v, 'a') from (select cast(null as binary) v) s",
		"select regexp_like(v, 'a') from (select cast(@v as binary(3)) v) s",
		"select regexp_like(v, 'a') from (select v from (select cast('a' as binary) v) s) t",
		"select regexp_instr('abc', (select cast('a' as binary)))",
		"select regexp_instr(regexp_substr((select 'a'), 'a'), _binary'a')",
		"select regexp_replace('abc', 'a', (select cast(null as binary)))",
	} {
		t.Run(sql, func(t *testing.T) {
			statements, err := mysql.Parse(ctx, sql, 1)
			require.NoError(t, err)
			require.Len(t, statements, 1)
			_, err = buildPlan(ctx, nil, plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t)), statements[0])
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(moerr.ER_CHARACTER_SET_MISMATCH), moErr.MySQLCode())
		})
	}

	for _, sql := range []string{
		"select _binary'abc' regexp _binary'a'",
		"select regexp_like(null, 'a')",
		"select regexp_instr(123, _binary'2')",
		"select cast(null as binary) regexp _binary'a'",
		"select cast('abc' as binary(3)) regexp _binary'a'",
		"select regexp_substr(_binary'abc', cast('a' as binary))",
		"select regexp_replace(cast('abc' as binary), _binary'a', _binary'X')",
		"select regexp_like(cast(@v as binary), 'a')",
		"select regexp_like((select cast(@v as binary)), 'a')",
		"select regexp_like(v, 'a') from (select cast(@v as binary) v) s",
		"select regexp_like(v, 'a') from (select v from (select cast(@v as binary) v) s) t",
		"select regexp_like((select cast('a' as binary)), _binary'a')",
		"select regexp_like(v, _binary'a') from (select cast('a' as binary) v) s",
	} {
		t.Run("accepted_"+sql, func(t *testing.T) {
			statements, err := mysql.Parse(ctx, sql, 1)
			require.NoError(t, err)
			compiler := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
			compiler.ResolveVariableTypeFunc = func(name string, _, _ bool) (plan2.Type, error) {
				if name == "v" {
					return plan2.Type{Id: int32(types.T_text)}, nil
				}
				return plan2.Type{}, nil
			}
			_, err = buildPlan(ctx, nil, compiler, statements[0])
			require.NoError(t, err)
		})
	}
}

func TestBuildPlanRegexpUserVariableNullHistory(t *testing.T) {
	ctx := defines.AttachAccount(context.Background(), sysAccountID, rootID, moAdminRoleID)
	for _, tc := range []struct {
		name     string
		assigned bool
		previous any
		wantErr  bool
	}{
		{"unassigned", false, nil, true},
		{"first NULL assignment", true, nil, false},
		{"string then NULL", true, "abc", false},
		{"numeric then NULL", true, int64(123), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := &Session{userDefinedVars: make(map[string]*UserDefinedVar)}
			if tc.previous != nil {
				require.NoError(t, ses.SetUserDefinedVar("history", tc.previous, ""))
			}
			if tc.assigned {
				require.NoError(t, ses.SetUserDefinedVar("history", nil, ""))
			}
			resolver := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: ctx, ses: ses}}
			compiler := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
			compiler.ResolveVariableTypeFunc = resolver.ResolveVariableType
			compiler.ResolveVariableRegexpStringResultFunc = resolver.ResolveVariableRegexpStringResult
			for migration := 0; migration < 2; migration++ {
				if migration != 0 {
					snapshot, err := ses.snapshotUserDefinedVars(ctx)
					require.NoError(t, err)
					restored, err := decodeUserDefinedVars(ctx, snapshot, false)
					require.NoError(t, err)
					ses.installUserDefinedVars(restored)
				}
				for _, sql := range []string{
					"select regexp_like(cast(@history as binary), 'a')",
					"select regexp_like(cast((select @history) as binary), 'a')",
					"select regexp_like(cast(v as binary), 'a') from (select @history v) s",
					"select regexp_like(cast(v as binary), 'a') from (select v from (select @history v) s) t",
				} {
					for _, prepare := range []bool{false, true} {
						statements, err := mysql.Parse(ctx, sql, 1)
						require.NoError(t, err)
						var stmt tree.Statement = statements[0]
						if prepare {
							stmt = tree.NewPrepareString(tree.Identifier("history_cast"), sql)
						}
						_, err = buildPlan(ctx, nil, compiler, stmt)
						if prepare {
							stmt.Free()
						}
						statements[0].Free()
						if tc.wantErr {
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrCharacterSetMismatch), err, sql)
						} else {
							require.NoError(t, err, sql)
						}
					}
				}
			}
		})
	}
}

func TestUserVariableNullTypeDoesNotLeakHistoryToExecuteParams(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnv(t, 106)
	defer prepareStmt.Close()
	for _, previous := range []any{int64(1), "abc", nil} {
		if previous != nil {
			require.NoError(t, ses.SetUserDefinedVar("parameter", previous, ""))
		}
		require.NoError(t, ses.SetUserDefinedVar("parameter", nil, ""))
		func() {
			params, values, _, _, _, _, err := buildExecuteUserParamsWithMemberOfPositions(cw.proc, ses.txnCompileCtx.ResolveVariablePrepareParamKind,
				[]*plan.Expr{{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "parameter"}}}}, nil, nil)
			require.NoError(t, err)
			defer params.Free(cw.proc.Mp())
			value, _ := plan2.AsParamValue(values[0])
			require.Nil(t, value.Value)
			require.False(t, value.HasSourceType, "literal NULL has no current conversion type, regardless of history")
			require.Equal(t, types.StringConversionString, plan2.ParamValueKind(value))
		}()
	}
}

// SET @v = @@x copies a Boolean or DOUBLE system variable, which the
// synthetic SELECT projects as TEXT, with its numeric value and type, so a
// prepared LIMIT accepts SET @lim = @@autocommit as it accepts SET @lim = 1.
// A string system variable and a literal string stay TEXT and are rejected.
func TestSetUserVarFromSystemVarKeepsNumericType(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 107, "select 1 limit ?")
	defer prepareStmt.Close()
	ctx := execCtx.reqCtx
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)
	require.NoError(t, ses.SetSessionSysVar(ctx, "autocommit", int64(1)))
	textType := plan.Type{Id: int32(types.T_text)}
	preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan

	for _, tc := range []struct {
		name      string
		expr      string
		projected any
		want      any
		wantType  types.T
		limitOK   bool
	}{
		{"autocommit", "@@autocommit", "1", int64(1), types.T_int64, true},
		{"parenthesized", "((@@session.autocommit))", "1", int64(1), types.T_int64, true},
		{"double", "@@long_query_time", "10", float64(10), types.T_float64, false},
		{"string", "@@sql_mode", "x", "x", types.T_text, false},
		{"literal string", "'1'", "1", "1", types.T_text, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := mysql.Parse(ctx, "set @lim = "+tc.expr, 1)
			require.NoError(t, err)
			source := stmts[0].(*tree.SetVar).Assignments[0].Value
			value, valueType, err := systemVariableNumericCopy(ses, source, tc.projected, textType)
			require.NoError(t, err)
			require.Equal(t, tc.want, value)
			require.Equal(t, tc.wantType, types.T(valueType.Id))

			require.NoError(t, ses.setUserDefinedVarWithTypeAndReplayability(
				"lim", value, "", false, valueType, false))
			params, values, _, _, _, _, err := buildExecuteUserParamsWithMemberOfPositions(
				cw.proc, ses.txnCompileCtx.ResolveVariablePrepareParamKind,
				[]*plan.Expr{{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "lim"}}}}, nil, nil)
			require.NoError(t, err)
			defer params.Free(cw.proc.Mp())
			err = plan2.ValidatePreparedPaginationParams(ctx, preparePlan, values)
			if tc.limitOK {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestBuildPlanRegexpDefersOnlyRuntimeStringDomains(t *testing.T) {
	ctx := defines.AttachAccount(context.Background(), sysAccountID, rootID, moAdminRoleID)
	for _, sql := range []string{
		"select regexp_instr(?, cast(_binary'中' as varbinary(3)), 2)",
		"select regexp_replace(?, cast(_binary'中' as varbinary(3)), cast(_binary'X' as varbinary(1)))",
		"select regexp_instr(concat(?, ''), cast(_binary'中' as varbinary(3)), 2)",
		"select regexp_instr(concat(concat(?, ''), ''), cast(_binary'中' as varbinary(3)), 2)",
		"select regexp_instr(regexp_substr(?, ?), cast(_binary'.' as varbinary(1)), 1)",
		"select regexp_instr(regexp_replace('a', 'a', ?), 'a', 1)",
		"select regexp_instr(regexp_replace(cast(_binary'a' as varbinary(1)), cast(_binary'a' as varbinary(1)), ?), cast(_binary'a' as varbinary(1)), 1)",
	} {
		t.Run("accepted_"+sql, func(t *testing.T) {
			prepare := tree.NewPrepareString(tree.Identifier("regexp_dynamic"), sql)
			_, err := buildPlan(ctx, nil, plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t)), prepare)
			require.NoError(t, err)
		})
	}

	for _, sql := range []string{
		"select regexp_instr(cast(? as binary), 'a')",
		"select regexp_like((select cast('a' as binary)), 'a')",
		"select regexp_like((select cast(null as binary)), 'a')",
		"select regexp_like((select cast(? as binary)), 'a')",
		"select regexp_like(v, 'a') from (select cast(? as binary) v) s",
		"select regexp_instr('abc', cast(? as binary(1)))",
		"select regexp_replace('abc', 'a', cast(? as binary))",
		"select regexp_instr(cast(? as char), cast(_binary'中' as varbinary(3)), 2)",
		"select regexp_instr(hex(?), cast(_binary'中' as varbinary(3)), 2)",
		"select regexp_instr(concat(hex(?), ''), cast(_binary'中' as varbinary(3)), 2)",
		"select regexp_replace(?, '中', cast(_binary'X' as varbinary(1)))",
		"select regexp_instr(regexp_substr(cast(_binary'abc' as varbinary(3)), ?), 'a', 1)",
		"select regexp_instr(regexp_replace('a', 'a', ?), cast(_binary'a' as varbinary(1)), 1)",
		"select regexp_instr(regexp_replace('a', 'a', ?, 1), cast(_binary'a' as varbinary(1)), 1)",
		"select regexp_instr(regexp_replace('a', 'a', ?, 1, 0), cast(_binary'a' as varbinary(1)), 1)",
	} {
		t.Run("rejected_"+sql, func(t *testing.T) {
			prepare := tree.NewPrepareString(tree.Identifier("regexp_static"), sql)
			_, err := buildPlan(ctx, nil, plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t)), prepare)
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(moerr.ER_CHARACTER_SET_MISMATCH), moErr.MySQLCode())
		})
	}
}

func TestPreparedRegexpDynamicStringDomainValidatedAtExecuteRebind(t *testing.T) {
	const query = "select regexp_instr(?, cast(_binary'中' as varbinary(3)), 2)"
	_, prepareStmt, _, _ := newPreparedExecuteEnvForSQL(t, 118, query)
	defer prepareStmt.Close()
	preparedPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	cached, err := preparedPlan.Marshal()
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		value   plan2.ParamValue
		wantErr bool
	}{
		{
			name: "binary protocol binary string",
			value: plan2.ParamValue{Value: "中中", IsBin: true, IsBinaryProtocol: true,
				RuntimeType: types.T_varbinary.ToType(), HasRuntimeType: true},
		},
		{
			name: "sql execute text variable",
			value: plan2.ParamValue{Value: "中中", SourceType: types.T_text.ToType(),
				HasSourceType: true},
			wantErr: true,
		},
		{name: "null retains prepared text domain", value: plan2.ParamValue{}, wantErr: true},
		{
			name: "later binary execution remains valid",
			value: plan2.ParamValue{Value: "中中", IsBin: true, IsBinaryProtocol: true,
				RuntimeType: types.T_blob.ToType(), HasRuntimeType: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := plan2.FillValuesOfParamsInPlanWithSpecialization(
				context.Background(), preparedPlan, []any{tc.value})
			if tc.wantErr {
				require.Error(t, err)
				var moErr *moerr.Error
				require.ErrorAs(t, err, &moErr)
				require.Equal(t, uint16(moerr.ER_CHARACTER_SET_MISMATCH), moErr.MySQLCode())
			} else {
				require.NoError(t, err)
			}
			after, err := preparedPlan.Marshal()
			require.NoError(t, err)
			require.Equal(t, cached, after, "execute-time rebinding must not mutate the cached plan")
		})
	}
}

func TestPreparedRegexpNestedNullResultRetainsPreparedDomainAtExecuteRebind(t *testing.T) {
	const query = "select regexp_instr(regexp_substr(?, ?), cast(_binary'.' as varbinary(1)), 1)"
	_, prepareStmt, _, _ := newPreparedExecuteEnvForSQL(t, 119, query)
	defer prepareStmt.Close()
	preparedPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	cached, err := preparedPlan.Marshal()
	require.NoError(t, err)

	_, _, err = plan2.FillValuesOfParamsInPlanWithSpecialization(
		context.Background(), preparedPlan,
		[]any{plan2.ParamValue{}, plan2.ParamValue{}})
	require.Error(t, err)
	var moErr *moerr.Error
	require.ErrorAs(t, err, &moErr)
	require.Equal(t, uint16(moerr.ER_CHARACTER_SET_MISMATCH), moErr.MySQLCode())
	after, err := preparedPlan.Marshal()
	require.NoError(t, err)
	require.Equal(t, cached, after, "nested NULL rebinding must not mutate the cached plan")
}

func TestPreparedRegexpBareNullRemainsDomainlessAtExecuteRebind(t *testing.T) {
	const query = "select regexp_instr(NULL, ?)"
	_, prepareStmt, _, _ := newPreparedExecuteEnvForSQL(t, 120, query)
	defer prepareStmt.Close()
	preparedPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan

	_, _, err := plan2.FillValuesOfParamsInPlanWithSpecialization(
		context.Background(), preparedPlan,
		[]any{plan2.ParamValue{
			Value: "a", IsBinaryString: true, IsBinaryProtocol: true,
		}})
	require.NoError(t, err)
}

func TestPreparedRegexpTypedNullRetainsStaticDomainAtExecuteRebind(t *testing.T) {
	for i, tc := range []struct {
		name    string
		query   string
		value   plan2.ParamValue
		wantErr bool
	}{
		{
			name:  "text null with binary direct marker",
			query: "select regexp_instr(cast(NULL as char), ?)",
			value: plan2.ParamValue{Value: "a", IsBinaryString: true, IsBinaryProtocol: true},
		},
		{
			name:  "text null with text direct marker",
			query: "select regexp_instr(cast(NULL as char), ?)",
			value: plan2.ParamValue{Value: "a", IsBinaryProtocol: true},
		},
		{
			name:    "binary null with text direct marker",
			query:   "select regexp_instr(cast(NULL as binary), ?)",
			value:   plan2.ParamValue{Value: "a", IsBinaryProtocol: true},
			wantErr: true,
		},
		{
			name:  "binary null with binary direct marker",
			query: "select regexp_instr(cast(NULL as binary), ?)",
			value: plan2.ParamValue{Value: "a", IsBinaryString: true, IsBinaryProtocol: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, prepareStmt, _, _ := newPreparedExecuteEnvForSQL(t, uint32(121+i), tc.query)
			defer prepareStmt.Close()
			preparedPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
			cached, err := preparedPlan.Marshal()
			require.NoError(t, err)

			_, _, err = plan2.FillValuesOfParamsInPlanWithSpecialization(
				context.Background(), preparedPlan, []any{tc.value})
			if tc.wantErr {
				require.Error(t, err)
				var moErr *moerr.Error
				require.ErrorAs(t, err, &moErr)
				require.Equal(t, uint16(moerr.ER_CHARACTER_SET_MISMATCH), moErr.MySQLCode())
			} else {
				require.NoError(t, err)
			}
			after, marshalErr := preparedPlan.Marshal()
			require.NoError(t, marshalErr)
			require.Equal(t, cached, after)
		})
	}
}

func TestPreparedParamValuesPreservesNullProtocolProvenance(t *testing.T) {
	_, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 112, "select ?")
	defer prepareStmt.Close()

	params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	require.NoError(t, vector.AppendBytes(params, nil, true, cw.proc.Mp()))
	cw.proc.SetPrepareParamsWithIsBin(params, []bool{false})
	defer func() {
		cw.proc.SetPrepareParams(nil)
		params.Free(cw.proc.Mp())
	}()

	values, err := preparedParamValues(cw.proc, nil, []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}, []types.StringConversionKind{types.StringConversionDecimal})
	require.NoError(t, err)
	// A NULL carries no type: like MySQL, it does not decide how the
	// parameter is planned, whatever type the packet names.
	require.Equal(t, []any{plan2.ParamValue{
		IsBinaryProtocol:    true,
		EnableNumericPrefix: true,
	}}, paramValuesOf(values))
}

func TestIssue27640InitExecuteStmtParamAcceptsODBCIntegerTextPagination(t *testing.T) {
	for index, test := range []struct {
		name       string
		sql        string
		values     []string
		mysqlTypes []defines.MysqlType
		pagination []int32
		prefix     []bool
	}{
		{name: "limit", sql: "select 1 limit ?", values: []string{"2"}},
		{name: "limit offset", sql: "select 1 limit ? offset ?", values: []string{"2", "1"}},
		{name: "offset", sql: "select 1 offset ?", values: []string{"1"}},
		{
			name: "having and limit", sql: "select sum(1) having sum(1) > ? limit ?",
			values: []string{"0", "1"},
			mysqlTypes: []defines.MysqlType{
				defines.MYSQL_TYPE_BLOB,
				defines.MYSQL_TYPE_STRING,
			},
			pagination: []int32{1},
			prefix:     []bool{false, false},
		},
		{
			name: "having and limit offset", sql: "select sum(1) having sum(1) > ? limit ? offset ?",
			values: []string{"0", "1", "0"},
			mysqlTypes: []defines.MysqlType{
				defines.MYSQL_TYPE_BLOB,
				defines.MYSQL_TYPE_STRING,
				defines.MYSQL_TYPE_STRING,
			},
			pagination: []int32{1, 2},
			prefix:     []bool{false, false, false},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
				t, uint32(113+index), test.sql)
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()
			if test.pagination != nil {
				require.Equal(t, test.pagination, plan2.PreparedPaginationParamPositions(
					prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan))
				require.Equal(t, test.pagination, prepareStmt.fixedIntegerParamPositions,
					"prepared-plan installation must cache fixed integer parameter positions")
			}

			// Connector/ODBC sends integer bindings as MYSQL_TYPE_STRING in
			// COM_STMT_EXECUTE, so reproduce that wire representation directly.
			prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
			prepareStmt.paramsMP = cw.proc.Mp()
			prepareStmt.ParamTypes = make([]byte, 0, len(test.values)*2)
			wantParamVals := make([]any, 0, len(test.values))
			for valueIndex, value := range test.values {
				require.NoError(t, vector.AppendBytes(
					prepareStmt.params, []byte(value), false, cw.proc.Mp()))
				mysqlType := defines.MYSQL_TYPE_STRING
				if valueIndex < len(test.mysqlTypes) {
					mysqlType = test.mysqlTypes[valueIndex]
				}
				prepareStmt.ParamTypes = append(prepareStmt.ParamTypes,
					byte(mysqlType), 0)
				expectedParam := plan2.ParamValue{
					Value: value, IsBinaryProtocol: true, EnableNumericPrefix: true,
				}
				if mysqlType == defines.MYSQL_TYPE_BLOB {
					expectedParam.IsBinaryString = true
					expectedParam.RuntimeType = types.T_blob.ToType()
					expectedParam.HasRuntimeType = true
				}
				wantParamVals = append(wantParamVals, expectedParam)
			}

			retComp, _, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			require.Nil(t, retComp, "pagination parameters must not reuse a value-filled compile")
			require.Equal(t, wantParamVals, paramValuesOf(cw.paramVals))
			if owned {
				executionStmt.Free()
			}
		})
	}
}

func TestInitExecuteStmtParamDirectResultSpecializationUsesBoundedCache(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 212, "select ? as result")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	require.Equal(t, []int32{0}, prepareStmt.directResultParamPositions)

	ordinaryPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	resultExpr := func(queryPlan *plan.Plan) *plan.Expr {
		query := queryPlan.GetQuery()
		return query.Nodes[query.Steps[len(query.Steps)-1]].ProjectList[0]
	}
	ordinaryCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compiles.first = ordinaryCompile
	ordinaryColDef := [][]byte{[]byte("prepare-time-text")}
	prepareStmt.ColDefData = ordinaryColDef

	var metadataTypes []plan.Type
	writer := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	protocol := &MysqlProtocolImpl{io: gIO}
	writer.makeColumnDefDataFunc = func(ctx context.Context, columns []*plan.ColDef) ([][]byte, error) {
		require.Len(t, columns, 1)
		metadataTypes = append(metadataTypes, columns[0].Typ)
		return protocol.MakeColumnDefData(ctx, columns, directIntegerResultLengths(prepareStmt.PrepareStmt, columns)...)
	}

	install := func(value string, mysqlType defines.MysqlType, isNull bool) {
		t.Helper()
		cw.proc.SetPrepareParams(nil)
		if prepareStmt.params != nil {
			prepareStmt.params.Free(cw.proc.Mp())
		}
		prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		prepareStmt.paramsMP = cw.proc.Mp()
		require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte(value), isNull, cw.proc.Mp()))
		prepareStmt.ParamTypes = []byte{byte(mysqlType), 0}
		execCtx.prepareColDef = ordinaryColDef
	}

	install("-42", defines.MYSQL_TYPE_LONGLONG, false)
	retComp, runtimePlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Equal(t, types.StringSourceCOMStmt, cw.proc.GetPrepareParamsStringSource())
	require.Nil(t, retComp)
	require.NotSame(t, ordinaryPlan, runtimePlan)
	require.Equal(t, int32(types.T_int64), resultExpr(runtimePlan).Typ.Id)
	require.Equal(t, int32(types.T_int64), metadataTypes[len(metadataTypes)-1].Id)
	require.NotEqual(t, ordinaryColDef, execCtx.prepareColDef)
	require.Equal(t, ordinaryColDef, prepareStmt.ColDefData, "execution metadata must not mutate PREPARE metadata")

	runtimeCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(runtimeCompile, nil))
	install("-43", defines.MYSQL_TYPE_LONGLONG, false)
	retComp, reusedPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Same(t, runtimeCompile, retComp)
	require.Same(t, runtimePlan, reusedPlan)
	require.Len(t, metadataTypes, 1, "an admitted generation must reuse its result metadata")
	require.Equal(t, prepareStmt.runtime.colDefData, execCtx.prepareColDef)
	freshColumns := getPreparedResultColumnsForWithGroupConcatMaxLen(prepareStmt.PrepareStmt, reusedPlan, false, prepareStmt.groupConcatMaxLenFloor)
	freshMetadata, metadataErr := protocol.MakeColumnDefData(execCtx.reqCtx, freshColumns, directIntegerResultLengths(prepareStmt.PrepareStmt, freshColumns)...)
	require.NoError(t, metadataErr)
	require.Equal(t, freshMetadata, execCtx.prepareColDef, "cached payload must match the uncached protocol builder")

	executor, err := colexec.NewExpressionExecutor(cw.proc, resultExpr(reusedPlan))
	require.NoError(t, err)
	defer executor.Free()
	input := batch.NewWithSize(0)
	input.SetRowCount(1)
	result, err := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_int64, result.GetType().Oid)
	require.Equal(t, int64(-43), vector.GetFixedAtNoTypeCheck[int64](result, 0),
		"cached direct-result plan must read the current parameter value")

	decimalText := "-12345678901234567890.123456789"
	install(decimalText, defines.MYSQL_TYPE_NEWDECIMAL, false)
	metadataFactory := writer.makeColumnDefDataFunc
	writer.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) {
		return nil, assert.AnError
	}
	oldMetadata := prepareStmt.runtime.colDefData
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.ErrorIs(t, err, assert.AnError)
	require.Same(t, runtimePlan, prepareStmt.runtime.plan)
	require.Same(t, runtimeCompile, prepareStmt.runtime.compile)
	require.Equal(t, oldMetadata, prepareStmt.runtime.colDefData)
	require.Nil(t, cw.pendingRuntime.colDefData)
	cw.discardRuntimeCacheCandidate()
	writer.makeColumnDefDataFunc = metadataFactory
	install(decimalText, defines.MYSQL_TYPE_NEWDECIMAL, false)
	retComp, decimalPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, runtimePlan, decimalPlan)
	decimalType := resultExpr(decimalPlan).Typ
	require.Equal(t, int32(types.T_decimal128), decimalType.Id)
	require.Equal(t, int32(29), decimalType.Width)
	require.Equal(t, int32(9), decimalType.Scale)
	require.Equal(t, decimalType, metadataTypes[len(metadataTypes)-1])
	require.Same(t, runtimeCompile, prepareStmt.runtime.compile,
		"a category miss must retain the preceding live cache until compile succeeds")

	decimalCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(decimalCompile, nil))

	// NULL gets its own bound domain and must not execute the preceding DECIMAL plan.
	install("", defines.MYSQL_TYPE_NULL, true)
	retComp, nullPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, ordinaryPlan, nullPlan)
	require.Equal(t, int32(types.T_text), resultExpr(nullPlan).Typ.Id,
		"a visible NULL needs a concrete transport column")
	require.Equal(t, ordinaryColDef, prepareStmt.ColDefData)
	require.Same(t, decimalCompile, prepareStmt.runtime.compile,
		"an untyped NULL execution may leave the bounded numeric cache dormant")
}

func TestPreparedInetNtoaReusesDecimalRuntimePlan(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 28892, "select inet_ntoa(?)")
	t.Cleanup(func() {
		cw.releaseRuntimeCacheRetiredCompiles()
		cw.proc.SetPrepareParams(nil)
		if prepareStmt.params != nil {
			prepareStmt.params.Free(cw.proc.Mp())
		}
		prepareStmt.Close()
	})

	preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	findInetNtoa := func(queryPlan *plan.Plan) *plan.Expr {
		t.Helper()
		var found *plan.Expr
		require.NoError(t, plan.VisitExpressionsInOwner(queryPlan, func(expr *plan.Expr) error {
			if found == nil && expr.GetF() != nil &&
				expr.GetF().GetFunc().GetObjName() == "inet_ntoa" {
				found = expr
			}
			return nil
		}))
		return found
	}

	install := func(value string) {
		t.Helper()
		if prepareStmt.params != nil {
			if cw.proc.GetPrepareParams() == prepareStmt.params {
				cw.proc.SetPrepareParams(nil)
			}
			prepareStmt.params.Free(cw.proc.Mp())
		}
		prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		prepareStmt.paramsMP = cw.proc.Mp()
		require.NoError(t, vector.AppendBytes(
			prepareStmt.params, []byte(value), false, cw.proc.Mp()))
		prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}
	}

	execute := func(value string) (*compile.Compile, *plan.Plan) {
		t.Helper()
		install(value)
		retComp, runtimePlan, _, _, _, err := initExecuteStmtParam(
			execCtx, ses, cw, nil, prepareStmt.Name)
		require.NoError(t, err)
		return retComp, runtimePlan
	}

	evaluate := func(runtimePlan *plan.Plan) string {
		t.Helper()
		inetNtoa := findInetNtoa(runtimePlan)
		require.NotNil(t, inetNtoa)
		require.Equal(t, int32(types.T_decimal64), inetNtoa.GetF().GetArgs()[0].Typ.Id,
			inetNtoa.String())
		executor, err := colexec.NewExpressionExecutor(cw.proc, inetNtoa)
		require.NoError(t, err)
		defer executor.Free()
		input := batch.NewWithSize(0)
		input.SetRowCount(1)
		defer input.Clean(cw.proc.Mp())
		result, err := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.False(t, result.IsNull(0), inetNtoa.String())
		got := string(result.GetBytesAt(0))
		result.Free(cw.proc.Mp())
		return got
	}

	firstCompile, firstPlan := execute("2.5")
	require.Nil(t, firstCompile)
	require.NotSame(t, preparePlan, firstPlan)
	require.Equal(t, "0.0.0.3", evaluate(firstPlan))
	require.Same(t, firstPlan, cw.pendingRuntime.plan)

	runtimeCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(runtimeCompile, nil))
	require.Same(t, firstPlan, prepareStmt.runtime.plan)

	retComp, reusedPlan := execute("3.5")
	require.Same(t, runtimeCompile, retComp)
	require.Same(t, firstPlan, reusedPlan,
		"same DECIMAL source domain must reuse the restored runtime plan")
	require.Equal(t, "0.0.0.4", evaluate(reusedPlan))

	retComp, reusedPlan = execute("2.5")
	require.Same(t, runtimeCompile, retComp)
	require.Same(t, firstPlan, reusedPlan)
	require.Equal(t, "0.0.0.3", evaluate(reusedPlan),
		"reusing the cached plan must read the current DECIMAL value")

	inetNtoa := findInetNtoa(preparePlan)
	require.NotNil(t, inetNtoa)
	require.Equal(t, int32(types.T_varchar), inetNtoa.GetTyp().Id)
}

func TestInitExecuteStmtParamDirectTextIgnoresNestedNumericMarker(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 213, "select ? as direct_value, abs(?) as nested_value")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	require.Equal(t, []int32{0}, prepareStmt.directResultParamPositions)

	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("text"), false, cw.proc.Mp()))
	require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("42"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_LONG), 0,
	}
	ordinaryPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	prepareStmt.compiles.first = compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())

	retComp, runtimePlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp, "the nested ABS marker uses main's regular runtime specialization")
	require.NotSame(t, ordinaryPlan, runtimePlan)

	root := runtimePlan.GetQuery().Nodes[runtimePlan.GetQuery().Steps[len(runtimePlan.GetQuery().Steps)-1]]
	require.Equal(t, int32(types.T_text), root.ProjectList[0].Typ.Id,
		"the direct VAR_STRING result must retain TEXT metadata")
}

func TestSQLPreparedBooleanDirectResultIsIndependentOfNumericSibling(t *testing.T) {
	tests := []struct {
		name        string
		sql         string
		paramCount  int
		directIndex int
		numeric     []int
	}{
		{name: "direct_before_numeric", sql: "select ?, round(?)", paramCount: 2, directIndex: 0, numeric: []int{1}},
		{name: "direct_after_numeric", sql: "select round(?), ?", paramCount: 2, directIndex: 1, numeric: []int{0}},
		{name: "direct_between_numeric", sql: "select round(?), ?, sign(?)", paramCount: 3, directIndex: 1, numeric: []int{0, 2}},
	}
	for testIndex, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
				t, uint32(215+testIndex), test.sql)
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()
			execCtx.input.isBinaryProtExecute = false
			cw.binaryPrepare = false
			execPlan := &plan.Execute{Name: prepareStmt.Name, Args: make([]*plan.Expr, test.paramCount)}
			for i := range execPlan.Args {
				execPlan.Args[i] = &plan.Expr{Expr: &plan.Expr_V{V: &plan.VarRef{
					Name: fmt.Sprintf("bool_param_%d", i),
				}}}
			}
			cachedPlan, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
			require.NoError(t, err)
			require.Len(t, prepareStmt.directResultParamPositions, 1)
			require.Equal(t, int32(test.directIndex), prepareStmt.directResultParamPositions[0])

			type execution struct {
				value    any
				wantText string
				wantNum  int64
			}
			for index, execution := range []execution{
				{value: true, wantText: "true", wantNum: 1},
				{value: false, wantText: "false"},
				{value: true, wantText: "true", wantNum: 1},
			} {
				t.Run(fmt.Sprintf("execution-%d", index), func(t *testing.T) {
					for i := range execPlan.Args {
						require.NoError(t, ses.SetUserDefinedVar(
							fmt.Sprintf("bool_param_%d", i), execution.value, ""))
					}
					_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
						execCtx, ses, cw, execPlan, "")
					require.NoError(t, err)
					if owned && executionStmt != nil {
						defer executionStmt.Free()
					}

					query := runtimePlan.GetQuery()
					root := query.Nodes[query.Steps[len(query.Steps)-1]]
					require.Len(t, root.ProjectList, test.paramCount)
					controlStmt, parseErr := mysql.ParseOne(execCtx.reqCtx, "select ?", 1)
					require.NoError(t, parseErr)
					defer controlStmt.Free()
					control, bindErr := buildPreparedBoundQuery(execCtx.reqCtx, ses, ses.GetTxnCompileCtx(), controlStmt, []plan2.PreparedSourceBinding{cw.paramBindings[test.directIndex]}, cw.paramVals)
					require.NoError(t, bindErr)
					controlQuery := control.Plan.GetQuery()
					controlExpr := controlQuery.Nodes[controlQuery.Steps[0]].ProjectList[0]
					require.Equal(t, controlExpr.Typ, root.ProjectList[test.directIndex].Typ,
						"adding numeric siblings must not change the independent projection type")
					for _, numericIndex := range test.numeric {
						require.True(t, types.T(root.ProjectList[numericIndex].Typ.Id).IsInteger(),
							"numeric consumer %d must use an integer overload", numericIndex)
					}

					evaluate := func(expr *plan.Expr) (*vector.Vector, colexec.ExpressionExecutor, *batch.Batch) {
						t.Helper()
						executor, err := colexec.NewExpressionExecutor(cw.proc, expr)
						require.NoError(t, err)
						input := batch.NewWithSize(0)
						input.SetRowCount(1)
						result, err := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
						require.NoError(t, err)
						return result, executor, input
					}
					direct, directExecutor, directInput := evaluate(root.ProjectList[test.directIndex])
					t.Cleanup(func() {
						direct.Free(cw.proc.Mp())
						directExecutor.Free()
						directInput.Clean(cw.proc.Mp())
					})
					require.Equal(t, types.T_text, direct.GetType().Oid,
						"SQL EXECUTE presents a bare marker as TEXT")
					require.False(t, direct.GetNulls().Contains(0))
					require.Equal(t, execution.wantText, direct.GetStringAt(0))
					for _, numericIndex := range test.numeric {
						numeric, numericExecutor, numericInput := evaluate(root.ProjectList[numericIndex])
						t.Cleanup(func() {
							numeric.Free(cw.proc.Mp())
							numericExecutor.Free()
							numericInput.Clean(cw.proc.Mp())
						})
						require.True(t, numeric.GetType().Oid.IsInteger())
						require.False(t, numeric.GetNulls().Contains(0))
						switch numeric.GetType().Oid {
						case types.T_uint64:
							require.Equal(t, uint64(execution.wantNum), vector.GetFixedAtNoTypeCheck[uint64](numeric, 0))
						case types.T_int64:
							require.Equal(t, execution.wantNum, vector.GetFixedAtNoTypeCheck[int64](numeric, 0))
						default:
							require.Failf(t, "unexpected numeric result type", "%s", numeric.GetType().Oid)
						}
					}
					after, err := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan.Marshal()
					require.NoError(t, err)
					require.Equal(t, cachedPlan, after, "SQL EXECUTE must not mutate the cached plan")
				})
			}
		})
	}
}

func TestInitExecuteStmtParamDirectNumericPreservesTextSibling(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 214, "select ? as direct_number, ? as direct_text")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	require.Equal(t, []int32{0, 1}, prepareStmt.directResultParamPositions)

	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("42"), false, cw.proc.Mp()))
	require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("text"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{
		byte(defines.MYSQL_TYPE_LONGLONG), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
	}

	originalPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	originalRoot := originalPlan.GetQuery().Nodes[originalPlan.GetQuery().Steps[len(originalPlan.GetQuery().Steps)-1]]
	require.Len(t, originalRoot.ProjectList, 2)
	originalTextType := originalRoot.ProjectList[1].Typ

	retComp, runtimePlan, _, _, _, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	runtimeRoot := runtimePlan.GetQuery().Nodes[runtimePlan.GetQuery().Steps[len(runtimePlan.GetQuery().Steps)-1]]
	require.Equal(t, int32(types.T_int64), runtimeRoot.ProjectList[0].Typ.Id)
	require.Equal(t, originalTextType, runtimeRoot.ProjectList[1].Typ,
		"a nonnumeric direct sibling must keep its prepare-time charset and type")
}

func TestInitExecuteStmtParamRestoresBooleanRuntimeType(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 105, "select ?")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("1"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_TINY), 0}
	prepareStmt.directResultParamPositions = []int32{0}

	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Len(t, cw.paramVals, 1)
	param, ok := plan2.AsParamValue(cw.paramVals[0])
	require.True(t, ok)
	require.Equal(t, types.StringConversionBoolean, plan2.ParamValueKind(param))
	require.True(t, param.HasRuntimeType)
	require.Equal(t, types.T_bool.ToType(), param.RuntimeType)
}

func TestInitExecuteStmtParamValidatesCachedLagLeadOffsets(t *testing.T) {
	binaryParam := func(value string, mysqlType defines.MysqlType) func(
		*testing.T, *Session, *PrepareStmt, *TxnComputationWrapper,
	) *plan.Execute {
		return func(t *testing.T, _ *Session, prepareStmt *PrepareStmt, cw *TxnComputationWrapper) *plan.Execute {
			prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
			prepareStmt.paramsMP = cw.proc.Mp()
			require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte(value), false, cw.proc.Mp()))
			prepareStmt.ParamTypes = []byte{byte(mysqlType), 0}
			return nil
		}
	}
	textBooleanParam := func(value bool) func(
		*testing.T, *Session, *PrepareStmt, *TxnComputationWrapper,
	) *plan.Execute {
		return func(t *testing.T, ses *Session, prepareStmt *PrepareStmt, _ *TxnComputationWrapper) *plan.Execute {
			require.NoError(t, ses.SetUserDefinedVar("offset_value", value, ""))
			return &plan.Execute{
				Name: prepareStmt.Name,
				Args: []*plan.Expr{{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "offset_value"}}}},
			}
		}
	}

	tests := []struct {
		name      string
		sql       string
		wantParam string
		wantError bool
		configure func(*testing.T, *Session, *PrepareStmt, *TxnComputationWrapper) *plan.Execute
	}{
		{name: "binary float", sql: "select lag(1, ?) over ()", wantError: true, configure: binaryParam("1", defines.MYSQL_TYPE_DOUBLE)},
		{name: "binary signed tiny zero lag", sql: "select lag(1, ?) over ()", wantParam: "0", configure: binaryParam("0", defines.MYSQL_TYPE_TINY)},
		{name: "binary signed tiny one lag", sql: "select lag(1, ?) over ()", wantParam: "1", configure: binaryParam("1", defines.MYSQL_TYPE_TINY)},
		{name: "binary signed tiny zero lead", sql: "select lead(1, ?) over ()", wantParam: "0", configure: binaryParam("0", defines.MYSQL_TYPE_TINY)},
		{name: "binary signed tiny one lead", sql: "select lead(1, ?) over ()", wantParam: "1", configure: binaryParam("1", defines.MYSQL_TYPE_TINY)},
		{name: "text boolean false lag", sql: "select lag(1, ?) over ()", wantParam: "0", configure: textBooleanParam(false)},
		{name: "text boolean true lag", sql: "select lag(1, ?) over ()", wantParam: "1", configure: textBooleanParam(true)},
		{name: "text boolean false lead", sql: "select lead(1, ?) over ()", wantParam: "0", configure: textBooleanParam(false)},
		{name: "text boolean true lead", sql: "select lead(1, ?) over ()", wantParam: "1", configure: textBooleanParam(true)},
		{name: "binary integer control", sql: "select lag(1, ?) over ()", wantParam: "1", configure: binaryParam("1", defines.MYSQL_TYPE_LONGLONG)},
	}

	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, uint32(120+i), test.sql)
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()

			execPlan := test.configure(t, ses, prepareStmt, cw)

			retComp, _, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, execPlan, prepareStmt.Name)
			if test.wantError {
				require.Error(t, err)
				moErr, ok := err.(*moerr.Error)
				require.True(t, ok)
				require.Equal(t, moerr.ER_WRONG_ARGUMENTS, moErr.MySQLCode())
				require.Nil(t, cw.pendingRuntime.plan)
				require.Nil(t, prepareStmt.runtime.plan)
				return
			}

			require.NoError(t, err)
			require.Nil(t, retComp)
			sentinel := compile.NewCompile("", "", prepareStmt.Sql, "", "", nil, cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
			require.True(t, cw.completeRuntimeCacheCandidate(sentinel, nil))
			repeated, _, _, _, _, repeatErr := initExecuteStmtParam(execCtx, ses, cw, execPlan, prepareStmt.Name)
			require.NoError(t, repeatErr)
			require.Same(t, sentinel, repeated)
			require.Equal(t, test.wantParam, cw.proc.GetPrepareParams().GetStringAt(0))
			if owned {
				executionStmt.Free()
			}
		})
	}
}

func TestBinaryProtocolPrepareParamKind(t *testing.T) {
	for _, test := range []struct {
		mysqlType  defines.MysqlType
		isUnsigned bool
		value      string
		want       types.StringConversionKind
	}{
		{defines.MYSQL_TYPE_TINY, false, "0", types.StringConversionBoolean},
		{defines.MYSQL_TYPE_TINY, false, "1", types.StringConversionBoolean},
		{defines.MYSQL_TYPE_TINY, true, "1", types.StringConversionInteger},
		{defines.MYSQL_TYPE_TINY, false, "2", types.StringConversionInteger},
		{defines.MYSQL_TYPE_TINY, false, "-1", types.StringConversionInteger},
		{defines.MYSQL_TYPE_SHORT, false, "1", types.StringConversionInteger},
		{defines.MYSQL_TYPE_INT24, false, "1", types.StringConversionInteger},
		{defines.MYSQL_TYPE_LONG, false, "1", types.StringConversionInteger},
		{defines.MYSQL_TYPE_LONGLONG, false, "1", types.StringConversionInteger},
		{defines.MYSQL_TYPE_YEAR, false, "2024", types.StringConversionInteger},
		{defines.MYSQL_TYPE_FLOAT, false, "1.5", types.StringConversionFloat},
		{defines.MYSQL_TYPE_DOUBLE, false, "1.5", types.StringConversionFloat},
		{defines.MYSQL_TYPE_DECIMAL, false, "1.5", types.StringConversionDecimal},
		{defines.MYSQL_TYPE_NEWDECIMAL, false, "1.5", types.StringConversionDecimal},
		{defines.MYSQL_TYPE_BIT, false, "1", types.StringConversionInteger},
		{defines.MYSQL_TYPE_VAR_STRING, false, "1", types.StringConversionString},
	} {
		require.Equal(t, test.want,
			binaryProtocolPrepareParamKind(test.mysqlType, test.isUnsigned, []byte(test.value)),
			"type %v unsigned %t value %q", test.mysqlType, test.isUnsigned, test.value)
	}
}

func TestBinaryProtocolPrepareParamType(t *testing.T) {
	decimal, ok := binaryProtocolPrepareParamType(
		defines.MYSQL_TYPE_NEWDECIMAL,
		false,
		[]byte("-12345678901234567890.123456789"),
	)
	require.True(t, ok)
	require.Equal(t, types.T_decimal128, decimal.Oid)
	require.Equal(t, int32(29), decimal.Width)
	require.Equal(t, int32(9), decimal.Scale)
	exponentDecimal, ok := binaryProtocolPrepareParamType(
		defines.MYSQL_TYPE_NEWDECIMAL,
		false,
		[]byte("1e3"),
	)
	require.True(t, ok)
	require.Equal(t, types.T_decimal64, exponentDecimal.Oid)

	for _, test := range []struct {
		name       string
		mysqlType  defines.MysqlType
		isUnsigned bool
		want       types.T
	}{
		{name: "signed integer", mysqlType: defines.MYSQL_TYPE_LONG, want: types.T_int32},
		{name: "unsigned integer", mysqlType: defines.MYSQL_TYPE_LONGLONG, isUnsigned: true, want: types.T_uint64},
		{name: "double", mysqlType: defines.MYSQL_TYPE_DOUBLE, want: types.T_float64},
		{name: "string", mysqlType: defines.MYSQL_TYPE_VAR_STRING, want: types.T_text},
		{name: "enum", mysqlType: defines.MYSQL_TYPE_ENUM, want: types.T_enum},
		{name: "json keeps generic text category", mysqlType: defines.MYSQL_TYPE_JSON, want: types.T_text},
		{name: "date keeps generic text category", mysqlType: defines.MYSQL_TYPE_DATE, want: types.T_text},
		{name: "time keeps generic text category", mysqlType: defines.MYSQL_TYPE_TIME, want: types.T_text},
		{name: "datetime keeps generic text category", mysqlType: defines.MYSQL_TYPE_DATETIME, want: types.T_text},
		{name: "timestamp keeps generic text category", mysqlType: defines.MYSQL_TYPE_TIMESTAMP, want: types.T_text},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, ok := binaryProtocolPrepareParamType(test.mysqlType, test.isUnsigned, []byte("5"))
			require.True(t, ok)
			require.Equal(t, test.want, got.Oid)
		})
	}

	for _, test := range []struct {
		value     string
		wantWidth int32
		wantScale int32
	}{
		{value: "123", wantWidth: 3},
		{value: "0.00", wantWidth: 1, wantScale: 0},
		{value: "0e-30", wantWidth: 1, wantScale: 0},
		{value: "1e-30", wantWidth: 30, wantScale: 30},
	} {
		got, ok := binaryProtocolPrepareParamType(
			defines.MYSQL_TYPE_NEWDECIMAL, false, []byte(test.value))
		require.True(t, ok, test.value)
		require.Equal(t, test.wantWidth, got.Width, test.value)
		require.Equal(t, test.wantScale, got.Scale, test.value)
	}

	decimal256, ok := binaryProtocolPrepareParamType(
		defines.MYSQL_TYPE_NEWDECIMAL, false, []byte(strings.Repeat("9", 65)))
	require.True(t, ok)
	require.Equal(t, types.T_decimal256, decimal256.Oid)
	require.Equal(t, int32(65), decimal256.Width)
	_, ok = binaryProtocolPrepareParamType(
		defines.MYSQL_TYPE_NEWDECIMAL, false, []byte(strings.Repeat("9", 77)))
	require.False(t, ok)

	_, ok = binaryProtocolPrepareParamType(defines.MYSQL_TYPE_NULL, false, nil)
	require.False(t, ok)

	for _, test := range []struct {
		name      string
		mysqlType defines.MysqlType
		value     string
		wantScale int32
	}{
		{name: "time fractional scale", mysqlType: defines.MYSQL_TYPE_TIME, value: "00:00:02.654321", wantScale: 6},
		{name: "datetime fractional scale", mysqlType: defines.MYSQL_TYPE_DATETIME, value: "2024-01-02 03:04:05.654321", wantScale: 6},
		{name: "timestamp fractional scale", mysqlType: defines.MYSQL_TYPE_TIMESTAMP, value: "2024-01-02 03:04:05.654321", wantScale: 6},
		{name: "time without fraction", mysqlType: defines.MYSQL_TYPE_TIME, value: "00:00:02", wantScale: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, ok := binaryProtocolInetNtoaSourceType(test.mysqlType, test.value)
			require.True(t, ok)
			require.Equal(t, test.wantScale, got.Scale)
		})
	}
}

func TestPreparedParamValuesCarriesBothDecimalDomains(t *testing.T) {
	_, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 214, "select ?")
	defer prepareStmt.Close()

	for _, test := range []struct {
		name       string
		mysqlType  defines.MysqlType
		value      string
		normalized types.Type
		visible    types.Type
		canonical  string
	}{
		{
			name: "zero with huge positive exponent", mysqlType: defines.MYSQL_TYPE_NEWDECIMAL,
			value: "0e+77", normalized: types.New(types.T_decimal64, 1, 0),
			visible: types.New(types.T_decimal64, 1, 0), canonical: "0",
		},
		{
			name: "newdecimal trailing zeroes", mysqlType: defines.MYSQL_TYPE_NEWDECIMAL,
			value:      "1.200000000000000000000000000000",
			normalized: types.New(types.T_decimal64, 2, 1),
			visible:    types.New(types.T_decimal128, 31, 30), canonical: "12e-1",
		},
		{
			name: "decimal trailing zeroes", mysqlType: defines.MYSQL_TYPE_DECIMAL,
			value:      "1.200000000000000000000000000000",
			normalized: types.New(types.T_decimal64, 2, 1),
			visible:    types.New(types.T_decimal128, 31, 30), canonical: "12e-1",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
			require.NoError(t, vector.AppendBytes(params, []byte(test.value), false, cw.proc.Mp()))
			cw.proc.SetPrepareParamsWithIsBin(params, []bool{false})
			t.Cleanup(func() {
				cw.proc.SetPrepareParams(nil)
				params.Free(cw.proc.Mp())
			})
			values, err := preparedParamValues(cw.proc, nil, []byte{byte(test.mysqlType), 0}, []types.StringConversionKind{types.StringConversionDecimal})
			require.NoError(t, err)
			require.Len(t, values, 1)
			value, _ := plan2.AsParamValue(values[0])
			// The packet spelling is decoded once: the planner sees the
			// canonical lexeme, and the visible scale survives in DirectResultType.
			require.Equal(t, test.canonical, value.Value)
			require.Equal(t, test.normalized, value.RuntimeType)
			require.True(t, value.HasRuntimeType)
			require.Equal(t, test.visible, value.DirectResultType)
			require.True(t, value.HasDirectResultType)
			require.Equal(t, test.canonical, cw.proc.GetPrepareParams().GetStringAt(0),
				"the restored typed ParamRef must execute against the bounded canonical lexeme")
		})
	}
}

func TestPreparedParamValuesPreservesTemporalScale(t *testing.T) {
	_, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 216, "select ?")
	defer prepareStmt.Close()

	for _, test := range []struct {
		name      string
		mysqlType defines.MysqlType
		value     string
		want      types.Type
	}{
		{
			name:      "time",
			mysqlType: defines.MYSQL_TYPE_TIME,
			value:     "00:00:02.654321",
			want:      types.New(types.T_time, 0, 6),
		},
		{
			name:      "datetime",
			mysqlType: defines.MYSQL_TYPE_DATETIME,
			value:     "2024-01-02 03:04:05.654321",
			want:      types.New(types.T_datetime, 0, 6),
		},
		{
			name:      "timestamp",
			mysqlType: defines.MYSQL_TYPE_TIMESTAMP,
			value:     "2024-01-02 03:04:05.654321",
			want:      types.New(types.T_timestamp, 0, 6),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
			require.NoError(t, vector.AppendBytes(params, []byte(test.value), false, cw.proc.Mp()))
			cw.proc.SetPrepareParamsWithIsBin(params, []bool{false})
			t.Cleanup(func() {
				cw.proc.SetPrepareParams(nil)
				params.Free(cw.proc.Mp())
			})

			values, err := preparedParamValues(cw.proc, nil, []byte{byte(test.mysqlType), 0}, []types.StringConversionKind{types.StringConversionString}, []int32{0})
			require.NoError(t, err)
			require.Len(t, values, 1)
			param, _ := plan2.AsParamValue(values[0])
			require.False(t, param.HasRuntimeType,
				"the temporal source hint must not become a statement-wide runtime type")
			require.True(t, param.HasInetNtoaSourceType)
			require.Equal(t, test.want, param.InetNtoaSourceType)
		})
	}
}

func TestPreparedParamValuesScopesTemporalRuntimeToConsumer(t *testing.T) {
	_, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 222, "select ?, ?")
	defer prepareStmt.Close()

	params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("2024-01-02"), false, cw.proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("2024-01-03"), false, cw.proc.Mp()))
	cw.proc.SetPrepareParamsWithIsBin(params, []bool{false, false})
	defer func() {
		cw.proc.SetPrepareParams(nil)
		params.Free(cw.proc.Mp())
	}()

	values, err := preparedParamValues(
		cw.proc, nil,
		[]byte{
			byte(defines.MYSQL_TYPE_DATE), 0,
			byte(defines.MYSQL_TYPE_DATE), 0,
		},
		[]types.StringConversionKind{types.StringConversionString, types.StringConversionString},
		[]int32{0}, // only parameter 0 is consumed by INET_NTOA
		[]int32{1}, // only parameter 1 needs the temporal numeric domain
	)
	require.NoError(t, err)
	require.Len(t, values, 2)

	inetParam, _ := plan2.AsParamValue(values[0])
	require.True(t, inetParam.HasInetNtoaSourceType)
	require.Equal(t, types.T_date.ToType(), inetParam.InetNtoaSourceType)
	require.False(t, inetParam.HasRuntimeType)

	numericParam, _ := plan2.AsParamValue(values[1])
	require.False(t, numericParam.HasInetNtoaSourceType)
	require.True(t, numericParam.HasRuntimeType)
	require.Equal(t, types.T_date.ToType(), numericParam.RuntimeType)
}

func TestCOMStmtGenerateSeriesDatePacketKeepsResultDomain(t *testing.T) {
	const query = "select result from generate_series(?, '2024-01-03', '1 day') g"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 29369, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()
	require.Equal(t, []int32{0}, prepareStmt.temporalRuntimeParamPositions)
	require.NoError(t, proto.ParseExecuteData(
		execCtx.reqCtx, cw.proc, prepareStmt,
		buildDateExecutePacketForParams([]defines.MysqlType{defines.MYSQL_TYPE_DATE}, 2024, 1, 1), 0))
	_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned && executionStmt != nil {
		defer executionStmt.Free()
	}
	require.Len(t, cw.paramVals, 1)
	param, _ := plan2.AsParamValue(cw.paramVals[0])
	require.True(t, param.HasRuntimeType)
	require.Equal(t, types.T_date, param.RuntimeType.Oid)
	columns := plan2.GetResultColumnsFromPlan(runtimePlan)
	require.Len(t, columns, 1)
	require.Equal(t, int32(types.T_datetime), columns[0].Typ.Id)
}

func TestCOMStmtGenerateSeriesDatetimePacketKeepsFractionalScale(t *testing.T) {
	const query = "select result from generate_series(?, '2024-01-01 00:00:01', '1 second') g"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 29370, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()
	require.Equal(t, []int32{0}, prepareStmt.temporalRuntimeParamPositions)

	packet := make([]byte, 21)
	copy(packet, []byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_DATETIME), 0})
	packet[9] = 11
	binary.LittleEndian.PutUint16(packet[10:12], 2024)
	packet[12] = 1
	packet[13] = 1
	binary.LittleEndian.PutUint32(packet[17:21], 654321)
	require.NoError(t, proto.ParseExecuteData(execCtx.reqCtx, cw.proc, prepareStmt, packet, 0))
	_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned && executionStmt != nil {
		defer executionStmt.Free()
	}
	require.Len(t, cw.paramVals, 1)
	param, _ := plan2.AsParamValue(cw.paramVals[0])
	require.True(t, param.HasRuntimeType)
	require.Equal(t, types.T_datetime, param.RuntimeType.Oid)
	require.Equal(t, int32(6), param.RuntimeType.Scale)
	columns := plan2.GetResultColumnsFromPlan(runtimePlan)
	require.Len(t, columns, 1)
	require.Equal(t, int32(types.T_datetime), columns[0].Typ.Id)
	require.Equal(t, int32(6), columns[0].Typ.Scale)
}

func TestCOMStmtInetNtoaPreservesTemporalScale(t *testing.T) {
	const query = "select inet_ntoa(?)"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 217, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	// COM_STMT_EXECUTE encodes TIME(6) as a 12-byte payload.  Keep the
	// fractional part non-zero so this test covers both protocol decoding and
	// the execute-time type rebinding used by INET_NTOA.
	packet := make([]byte, 22)
	copy(packet, []byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_TIME), 0})
	packet[9] = 12
	packet[10] = 0 // non-negative
	binary.LittleEndian.PutUint32(packet[11:15], 0)
	packet[15] = 0
	packet[16] = 0
	packet[17] = 2
	binary.LittleEndian.PutUint32(packet[18:22], 654321)
	require.NoError(t, proto.ParseExecuteData(
		execCtx.reqCtx, cw.proc, prepareStmt, packet, 0))

	_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned && executionStmt != nil {
		defer executionStmt.Free()
	}
	require.Len(t, cw.paramVals, 1)
	param, ok := plan2.AsParamValue(cw.paramVals[0])
	require.True(t, ok)
	require.False(t, param.HasRuntimeType,
		"COM_STMT must not publish TIME as the runtime type for unrelated consumers")
	require.True(t, param.HasInetNtoaSourceType)
	require.Equal(t, types.New(types.T_time, 0, 6), param.InetNtoaSourceType)

	queryPlan := runtimePlan.GetQuery()
	require.NotNil(t, queryPlan)
	require.NotEmpty(t, queryPlan.Steps)
	project := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]]
	require.Len(t, project.ProjectList, 1)
	executor, err := colexec.NewExpressionExecutor(cw.proc, project.ProjectList[0])
	require.NoError(t, err)
	defer executor.Free()
	result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_varchar, result.GetType().Oid)
	require.False(t, result.GetNulls().Contains(0))
	require.Equal(t, "0.0.0.3", result.GetStringAt(0))
}

func TestCOMStmtInetNtoaDomainHintDoesNotLeakIntoConcat(t *testing.T) {
	const query = "select inet_ntoa(?), concat(?, 'x')"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 218, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	require.NoError(t, proto.ParseExecuteData(
		execCtx.reqCtx, cw.proc, prepareStmt,
		buildStringExecutePacketForParams(
			proto,
			[]defines.MysqlType{defines.MYSQL_TYPE_JSON, defines.MYSQL_TYPE_JSON},
			[]string{"1.6", "1.6"}), 0))

	_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned && executionStmt != nil {
		defer executionStmt.Free()
	}
	require.Len(t, cw.paramVals, 2)
	inetParam, _ := plan2.AsParamValue(cw.paramVals[0])
	concatParam, _ := plan2.AsParamValue(cw.paramVals[1])
	require.True(t, inetParam.HasInetNtoaSourceType)
	require.Equal(t, types.T_json.ToType(), inetParam.InetNtoaSourceType)
	require.False(t, inetParam.HasRuntimeType)
	require.False(t, concatParam.HasInetNtoaSourceType)
	require.False(t, concatParam.HasRuntimeType,
		"JSON metadata for INET_NTOA must not change CONCAT's parameter domain")

	queryPlan := runtimePlan.GetQuery()
	require.NotNil(t, queryPlan)
	project := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]]
	require.Len(t, project.ProjectList, 2)
	for i, want := range []string{"0.0.0.2", "1.6x"} {
		executor, execErr := colexec.NewExpressionExecutor(cw.proc, project.ProjectList[i])
		require.NoError(t, execErr)
		result, evalErr := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, evalErr)
		require.Equal(t, 1, result.Length(), "project %d type=%s", i, result.GetType().Oid)
		require.Equal(t, want, result.GetStringAt(0))
		executor.Free()
	}
}

func TestCOMStmtInetNtoaDomainHintDoesNotLeakIntoComparison(t *testing.T) {
	const query = "select inet_ntoa(?), ? = 2024"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 219, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	require.NoError(t, proto.ParseExecuteData(
		execCtx.reqCtx, cw.proc, prepareStmt,
		buildDateExecutePacketForParams(
			[]defines.MysqlType{defines.MYSQL_TYPE_DATE, defines.MYSQL_TYPE_DATE},
			2024, 1, 2), 0))

	_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned && executionStmt != nil {
		defer executionStmt.Free()
	}
	require.Len(t, cw.paramVals, 2)
	inetParam, _ := plan2.AsParamValue(cw.paramVals[0])
	comparisonParam, _ := plan2.AsParamValue(cw.paramVals[1])
	require.True(t, inetParam.HasInetNtoaSourceType)
	require.Equal(t, types.T_date.ToType(), inetParam.InetNtoaSourceType)
	require.False(t, inetParam.HasRuntimeType)
	require.False(t, comparisonParam.HasInetNtoaSourceType)
	require.False(t, comparisonParam.HasRuntimeType,
		"DATE metadata for INET_NTOA must not change comparison coercion")

	queryPlan := runtimePlan.GetQuery()
	require.NotNil(t, queryPlan)
	project := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]]
	require.Len(t, project.ProjectList, 2)
	inetExecutor, err := colexec.NewExpressionExecutor(cw.proc, project.ProjectList[0])
	require.NoError(t, err)
	inetResult, err := inetExecutor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, inetResult.Length())
	require.Equal(t, "1.52.214.230", inetResult.GetStringAt(0))
	inetExecutor.Free()

	comparisonExecutor, err := colexec.NewExpressionExecutor(cw.proc, project.ProjectList[1])
	require.NoError(t, err)
	comparisonResult, err := comparisonExecutor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, comparisonResult.Length())
	require.Equal(t, types.T_bool, comparisonResult.GetType().Oid)
	require.False(t, vector.GetFixedAtNoTypeCheck[bool](comparisonResult, 0),
		"the DATE value 2024-01-02 has numeric value 20240102")
	comparisonExecutor.Free()
}

func TestCOMStmtJSONDomainHintDoesNotChangeArithmetic(t *testing.T) {
	const query = "select ? + 0"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 220, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	require.NoError(t, proto.ParseExecuteData(
		execCtx.reqCtx, cw.proc, prepareStmt,
		buildStringExecutePacket(proto, defines.MYSQL_TYPE_JSON, "1.6"), 0))

	_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned && executionStmt != nil {
		defer executionStmt.Free()
	}
	require.Len(t, cw.paramVals, 1)
	param, _ := plan2.AsParamValue(cw.paramVals[0])
	require.False(t, param.HasRuntimeType,
		"JSON protocol metadata must not become a statement-wide integer runtime type")

	queryPlan := runtimePlan.GetQuery()
	require.NotNil(t, queryPlan)
	project := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]]
	require.Len(t, project.ProjectList, 1)
	executor, err := colexec.NewExpressionExecutor(cw.proc, project.ProjectList[0])
	require.NoError(t, err)
	result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, result.Length())
	require.Equal(t, types.T_float64, result.GetType().Oid)
	require.Equal(t, 1.6, vector.GetFixedAtNoTypeCheck[float64](result, 0))
	executor.Free()
}

func TestCOMStmtInetNtoaRebindsAcrossSourceDomains(t *testing.T) {
	const query = "select inet_ntoa(?)"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 221, query)
	proto, _, scratchPrepare := newBinaryPrepareProtocolTestCase(t, query)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
		scratchPrepare.Close()
	}()

	timePacket := func() []byte {
		packet := make([]byte, 22)
		copy(packet, []byte{0, 1, 0, 0, 0, 0, 1, byte(defines.MYSQL_TYPE_TIME), 0})
		packet[9] = 12
		packet[10] = 0
		binary.LittleEndian.PutUint32(packet[11:15], 0)
		packet[17] = 2
		binary.LittleEndian.PutUint32(packet[18:22], 654321)
		return packet
	}

	for _, test := range []struct {
		name       string
		packet     func() []byte
		want       string
		wantSource types.Type
	}{
		{
			name: "json",
			packet: func() []byte {
				return buildStringExecutePacket(proto, defines.MYSQL_TYPE_JSON, "1.6")
			},
			want:       "0.0.0.2",
			wantSource: types.T_json.ToType(),
		},
		{
			name: "date",
			packet: func() []byte {
				return buildDateExecutePacketForParams(
					[]defines.MysqlType{defines.MYSQL_TYPE_DATE}, 2024, 1, 2)
			},
			want:       "1.52.214.230",
			wantSource: types.T_date.ToType(),
		},
		{
			name:       "time with fraction",
			packet:     timePacket,
			want:       "0.0.0.3",
			wantSource: types.New(types.T_time, 0, 6),
		},
		{
			name: "text",
			packet: func() []byte {
				return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "1.6")
			},
			want: "0.0.0.1",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, proto.ParseExecuteData(
				execCtx.reqCtx, cw.proc, prepareStmt, test.packet(), 0))
			_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			if owned && executionStmt != nil {
				defer executionStmt.Free()
			}
			require.Len(t, cw.paramVals, 1)
			param, _ := plan2.AsParamValue(cw.paramVals[0])
			if test.wantSource.Oid == types.T_any {
				require.False(t, param.HasInetNtoaSourceType)
			} else {
				require.True(t, param.HasInetNtoaSourceType)
				require.Equal(t, test.wantSource, param.InetNtoaSourceType)
			}
			require.False(t, param.HasRuntimeType)

			queryPlan := runtimePlan.GetQuery()
			require.NotNil(t, queryPlan)
			project := queryPlan.Nodes[queryPlan.Steps[len(queryPlan.Steps)-1]]
			require.Len(t, project.ProjectList, 1)
			executor, err := colexec.NewExpressionExecutor(cw.proc, project.ProjectList[0])
			require.NoError(t, err)
			result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, 1, result.Length())
			require.Equal(t, test.want, result.GetStringAt(0))
			executor.Free()
		})
	}
}

func TestPreparedParamValuesBoundsInvalidDecimalError(t *testing.T) {
	_, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 215, "select ?")
	defer prepareStmt.Close()

	payload := strings.Repeat("x", 1<<20)
	params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte(payload), false, cw.proc.Mp()))
	cw.proc.SetPrepareParamsWithIsBin(params, []bool{false})
	defer func() {
		cw.proc.SetPrepareParams(nil)
		params.Free(cw.proc.Mp())
	}()

	_, err := preparedParamValues(cw.proc, nil, []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}, []types.StringConversionKind{types.StringConversionDecimal})
	require.Error(t, err)
	require.NotContains(t, err.Error(), payload[:128])
	require.Contains(t, err.Error(), "1048576 bytes")
	require.Less(t, len(err.Error()), 160)
}

func TestBinaryProtocolDecimalRebindPreservesExactAbsDomain(t *testing.T) {
	_, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 113, "select abs(?)")
	defer prepareStmt.Close()

	value := "12345678901234567890123456789012345.6789"
	params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte(value), false, cw.proc.Mp()))
	defer func() {
		cw.proc.SetPrepareParams(nil)
		params.Free(cw.proc.Mp())
	}()
	cw.proc.SetPrepareParamsWithIsBin(params, []bool{false})
	paramTypes := []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}
	values, err := preparedParamValues(cw.proc, nil, paramTypes, []types.StringConversionKind{types.StringConversionDecimal})
	require.NoError(t, err)
	require.Len(t, values, 1)
	param, ok := plan2.AsParamValue(values[0])
	require.True(t, ok)
	// The packet spelling is decoded once into its canonical lexeme.
	_, _, canonical, ok := plan2.PreparedDecimalRuntimeDomains(value)
	require.True(t, ok)
	require.Equal(t, canonical, param.Value)
	require.Equal(t, types.StringConversionDecimal, plan2.ParamValueKind(param))
	require.True(t, param.HasRuntimeType)
	require.Equal(t, types.T_decimal256, param.RuntimeType.Oid)
	require.Equal(t, int32(39), param.RuntimeType.Width)
	require.Equal(t, int32(4), param.RuntimeType.Scale)

	runtimePlan, specialized, err := plan2.FillValuesOfParamsInPlanWithPreparedNumericOverload(
		context.Background(), prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan, values)
	require.NoError(t, err)
	require.True(t, specialized)
	var abs *plan.Expr
	for _, node := range runtimePlan.GetQuery().Nodes {
		if node == nil {
			continue
		}
		for _, projection := range node.ProjectList {
			if projection.GetF() != nil && projection.GetF().Func.GetObjName() == "abs" {
				abs = projection
				break
			}
		}
		if abs != nil {
			break
		}
	}
	require.NotNil(t, abs)
	require.Equal(t, int32(types.T_decimal256), abs.Typ.Id)
	require.Equal(t, int32(types.T_decimal256), abs.GetF().Args[0].Typ.Id)
	require.Equal(t, "cast", abs.GetF().Args[0].GetF().Func.GetObjName())
	require.Equal(t, canonical, abs.GetF().Args[0].GetF().Args[0].GetLit().GetSval())
}

func TestInitExecuteStmtParamSpecializesBinaryRuntimePlan(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 110, "select ?")
	defer prepareStmt.Close()

	originalPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	require.NoError(t, vector.AppendBytes(
		params,
		[]byte("-12345678901234567890.123456789"),
		false,
		cw.proc.Mp(),
	))
	prepareStmt.params = params
	prepareStmt.paramsMP = cw.proc.Mp()
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}
	prepareStmt.directResultParamPositions = []int32{0}

	var resultColumns []*plan.ColDef
	writer := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	writer.makeColumnDefDataFunc = func(_ context.Context, columns []*plan.ColDef) ([][]byte, error) {
		resultColumns = columns
		return [][]byte{[]byte("runtime-decimal")}, nil
	}

	_, runtimePlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.NotNil(t, runtimePlan)
	require.NotSame(t, originalPlan, runtimePlan)
	projectNode := runtimePlan.GetQuery().Nodes[runtimePlan.GetQuery().Steps[len(runtimePlan.GetQuery().Steps)-1]]
	require.Equal(t, int32(types.T_decimal128), projectNode.ProjectList[0].Typ.Id)
	require.Equal(t, int32(29), projectNode.ProjectList[0].Typ.Width)
	require.Equal(t, int32(9), projectNode.ProjectList[0].Typ.Scale)
	require.Len(t, resultColumns, 1)
	require.Equal(t, int32(types.T_decimal128), resultColumns[0].Typ.Id)
	require.Equal(t, [][]byte{[]byte("runtime-decimal")}, execCtx.prepareColDef)
	value, parseErr := types.ParseDecimal128("-12345678901234567890.123456789", 29, 9)
	require.NoError(t, parseErr)
	executor, execErr := colexec.NewExpressionExecutor(cw.proc, projectNode.ProjectList[0])
	require.NoError(t, execErr)
	defer executor.Free()
	input := batch.NewWithSize(0)
	input.SetRowCount(1)
	vec, evalErr := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
	require.NoError(t, evalErr)
	require.Equal(t, types.T_decimal128, vec.GetType().Oid)
	require.Equal(t, value, vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, 0))
	originalProjectNode := originalPlan.GetQuery().Nodes[originalPlan.GetQuery().Steps[len(originalPlan.GetQuery().Steps)-1]]
	require.Equal(t, int32(types.T_text), originalProjectNode.ProjectList[0].Typ.Id)
}

func TestInitExecuteStmtParamAcceptsPaddedBinaryDecimal(t *testing.T) {
	const value = "1.200000000000000000000000000000"
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 28771, "select ? + cast(0 as decimal(65, 30))")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	setSessionAlloc("", NewLeakCheckAllocator())
	ioses, err := NewIOSession(&testConn{}, getPu(""), "")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ioses.Close()) })
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
	proto.SetSession(ses)
	require.NoError(t, proto.ParseExecuteData(
		execCtx.reqCtx, cw.proc, prepareStmt,
		buildStringExecutePacket(proto, defines.MYSQL_TYPE_NEWDECIMAL, value), 0))

	_, runtimePlan, stmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	if owned && stmt != nil {
		defer stmt.Free()
	}
	require.NoError(t, err)
	require.NotNil(t, runtimePlan)

	query := runtimePlan.GetQuery()
	projectNode := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Len(t, projectNode.ProjectList, 1)
	project := projectNode.ProjectList[0]
	executor, err := colexec.NewExpressionExecutor(cw.proc, project)
	require.NoError(t, err)
	defer executor.Free()
	input := batch.NewWithSize(0)
	input.SetRowCount(1)
	result, err := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.False(t, result.IsNull(0))
	require.Equal(t, types.T_decimal256, result.GetType().Oid)
	want, err := types.ParseDecimal256(value, result.GetType().Width, result.GetType().Scale)
	require.NoError(t, err)
	require.Equal(t, want, vector.GetFixedAtNoTypeCheck[types.Decimal256](result, 0))
	require.Equal(t, "12e-1", cw.proc.GetPrepareParams().GetStringAt(0),
		"binary DECIMAL execution must use the bounded normalized canonical lexeme")
}

func TestCOMStmtPreparedBitwiseAggregateDecimal256HighScale(t *testing.T) {
	// Binary-protocol DECIMAL parameters retain the complete physical
	// DECIMAL256 scale domain.  This value has 66 fractional digits and remains
	// just above 0.5 after conversion; it must not take the old scale>65
	// round-to-zero shortcut.
	value := "0.9" + strings.Repeat("0", 64) + "1"

	for index, aggregateName := range []string{"bit_and", "bit_or", "bit_xor"} {
		t.Run(aggregateName, func(t *testing.T) {
			// Keep the test independent of a selected database/table while still
			// exercising COM_STMT_EXECUTE parameter decoding and aggregate
			// expression specialization.
			query := fmt.Sprintf("select %s(?)", aggregateName)
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
				t, uint32(28779+index), query)
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()

			setSessionAlloc("", NewLeakCheckAllocator())
			ioses, err := NewIOSession(&testConn{}, getPu(""), "")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, ioses.Close()) })
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
			proto.SetSession(ses)
			require.NoError(t, proto.ParseExecuteData(
				execCtx.reqCtx,
				cw.proc,
				prepareStmt,
				buildStringExecutePacket(proto, defines.MYSQL_TYPE_NEWDECIMAL, value),
				0,
			))

			_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			if owned && executionStmt != nil {
				defer executionStmt.Free()
			}
			require.NoError(t, err)
			require.NotNil(t, runtimePlan)

			var aggregate *plan.Expr
			for _, node := range runtimePlan.GetQuery().Nodes {
				if node == nil {
					continue
				}
				for _, candidate := range node.AggList {
					if fn := candidate.GetF(); fn != nil && fn.Func != nil &&
						fn.Func.GetObjName() == aggregateName {
						aggregate = candidate
						break
					}
				}
				if aggregate != nil {
					break
				}
			}
			require.NotNil(t, aggregate, "prepared plan must retain %s aggregate", aggregateName)
			require.Len(t, aggregate.GetF().Args, 1)
			conversion := aggregate.GetF().Args[0]
			require.Equal(t, int32(types.T_int64), conversion.Typ.Id,
				"bitwise aggregate must execute through its numeric conversion")
			require.NotNil(t, conversion.GetF())
			require.Len(t, conversion.GetF().Args, 2)
			require.Equal(t, int32(types.T_decimal256), conversion.GetF().Args[0].Typ.Id)
			require.Equal(t, int32(66), conversion.GetF().Args[0].Typ.Width)
			require.Equal(t, int32(66), conversion.GetF().Args[0].Typ.Scale)
			require.Equal(t, int32(types.T_int64), conversion.GetF().Args[1].Typ.Id)

			executor, err := colexec.NewExpressionExecutor(cw.proc, conversion)
			require.NoError(t, err)
			defer executor.Free()
			result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, types.T_int64, result.GetType().Oid)
			require.False(t, result.GetNulls().Contains(0))
			require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](result, 0),
				"DECIMAL256(66,66) value above 0.5 must round to one")
		})
	}
}

func TestInitExecuteStmtParamKeepsDirectResultSpecializationAcrossNoOpPlanScan(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 114, "select ?, ? = ?")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	originalPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	for _, value := range []string{"7", "same", "same"} {
		require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte(value), false, cw.proc.Mp()))
	}
	prepareStmt.ParamTypes = []byte{
		byte(defines.MYSQL_TYPE_LONGLONG), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
	}
	prepareStmt.directResultParamPositions = []int32{0}
	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compiles.first = sentinel

	retComp, runtimePlan, stmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned && stmt != nil {
		defer stmt.Free()
	}
	require.Nil(t, retComp, "the TEXT compile must not execute the INT64 direct-result plan")
	require.NotSame(t, originalPlan, runtimePlan)
	projectNode := runtimePlan.GetQuery().Nodes[runtimePlan.GetQuery().Steps[len(runtimePlan.GetQuery().Steps)-1]]
	require.Equal(t, int32(types.T_int64), projectNode.ProjectList[0].Typ.Id)
	require.Equal(t, int32(types.T_text), originalPlan.GetQuery().Nodes[originalPlan.GetQuery().Steps[len(originalPlan.GetQuery().Steps)-1]].ProjectList[0].Typ.Id)
}

func TestInitExecuteStmtParamSpecializesSQLExecuteCommonTypePlan(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 111, "select coalesce(?, cast(1.25 as decimal(10,2)))")
	defer func() { cw.proc.SetPrepareParams(nil); prepareStmt.Close() }()
	require.NoError(t, ses.SetUserDefinedVar("numeric_text", "12.5tail", ""))
	execCtx.input.isBinaryProtExecute = false
	execPlan := &plan.Execute{
		Name: prepareStmt.Name,
		Args: []*plan.Expr{{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "numeric_text"}}}},
	}
	originalPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compiles.first = sentinel
	writer := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	writer.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) {
		return nil, errors.New("SQL EXECUTE must not build binary-protocol column definitions")
	}

	retComp, runtimePlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, execPlan, "")
	require.NoError(t, err)
	require.Nil(t, retComp,
		"the prepare-time compile cannot execute a common-type-specialized plan: plan=%s params=%#v",
		runtimePlan.String(), cw.paramVals)
	require.Same(t, sentinel, prepareStmt.compiles.first, "specialization must not replace the cached compile")
	require.NotSame(t, originalPlan, runtimePlan)
	require.Len(t, cw.paramVals, 1)
	paramValue, ok := plan2.AsParamValue(cw.paramVals[0])
	require.True(t, ok)
	require.False(t, paramValue.IsBinaryProtocol)
	require.True(t, paramValue.EnableNumericPrefix)
	require.Nil(t, prepareStmt.runtime.plan, "candidate plan must remain outside the live cache")
	require.Empty(t, prepareStmt.runtime.key)
	require.Nil(t, cw.pendingRuntime.plan, "numeric prefix metadata depends on the current spelling")
	require.NoError(t, ses.SetUserDefinedVar("numeric_text", "12.50tail", ""))
	retComp, secondRuntimePlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, execPlan, "")
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, runtimePlan, secondRuntimePlan)
	require.Nil(t, cw.pendingRuntime.plan)

	projectNode := secondRuntimePlan.GetQuery().Nodes[secondRuntimePlan.GetQuery().Steps[len(secondRuntimePlan.GetQuery().Steps)-1]]
	project := projectNode.ProjectList[0]
	require.True(t, types.T(project.Typ.Id).IsDecimal(), project.String())
	requiresV26, scanErr := plan.RequiresMORPCVersion30NumericPrefix(project)
	require.NoError(t, scanErr)
	require.True(t, requiresV26, project.String())

	executor, execErr := colexec.NewExpressionExecutor(cw.proc, project)
	require.NoError(t, execErr)
	defer executor.Free()
	input := batch.NewWithSize(0)
	input.SetRowCount(1)
	vec, evalErr := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
	require.NoError(t, evalErr)
	require.Equal(t, types.T_decimal64, vec.GetType().Oid)
	want, parseErr := types.ParseDecimal64("12.50", project.Typ.Width, project.Typ.Scale)
	require.NoError(t, parseErr)
	require.Equal(t, want, vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, 0))

	originalProjectNode := originalPlan.GetQuery().Nodes[originalPlan.GetQuery().Steps[len(originalPlan.GetQuery().Steps)-1]]
	requiresV26, scanErr = plan.RequiresMORPCVersion30NumericPrefix(originalProjectNode.ProjectList[0])
	require.NoError(t, scanErr)
	require.False(t, requiresV26)
}

func TestBinaryDecimalIntegerConsumerSpecializesAndReusesSemanticCategory(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 206, "select ?")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	predicate, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "=", []*plan.Expr{
		{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
		{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}},
	})
	require.NoError(t, err)
	manualPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{{
			NodeType: plan.Node_VALUE_SCAN, FilterList: []*plan.Expr{predicate},
		}},
	}}, IsPrepare: true}
	prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan = manualPlan
	prepareStmt.directResultParamPositions = plan2.PreparedPlanDirectResultParamPositions(manualPlan)

	install := func(value string) *vector.Vector {
		params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, cw.proc.Mp()))
		prepareStmt.params = params
		prepareStmt.paramsMP = cw.proc.Mp()
		prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}
		return params
	}
	firstParams := install("9.0")
	retComp, firstPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, manualPlan, firstPlan)
	require.Empty(t, prepareStmt.runtime.key)
	require.Nil(t, prepareStmt.runtime.colDefData)
	require.Nil(t, prepareStmt.runtime.plan)
	require.Same(t, firstPlan, cw.pendingRuntime.plan)
	require.NotNil(t, cw.paramVals)

	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(sentinel, nil))
	cw.proc.SetPrepareParams(nil)
	secondParams := install("8.0")
	firstParams.Free(cw.proc.Mp())
	retComp, secondPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Same(t, sentinel, retComp)
	require.Same(t, firstPlan, secondPlan)
	require.Same(t, secondParams, cw.proc.GetPrepareParams())

	oldKey := prepareStmt.runtime.key
	cw.proc.SetPrepareParams(nil)
	thirdParams := install("99.0")
	secondParams.Free(cw.proc.Mp())
	retComp, thirdPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, firstPlan, thirdPlan)
	require.Equal(t, oldKey, prepareStmt.runtime.key,
		"a category miss must retain the preceding live key until compile succeeds")
	require.Same(t, firstPlan, prepareStmt.runtime.plan)
	require.Same(t, sentinel, prepareStmt.runtime.compile)
	require.NotEqual(t, oldKey, cw.pendingRuntime.key)
	require.Same(t, thirdPlan, cw.pendingRuntime.plan)

	replacement := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(replacement, nil))
	// Evicting the previous semantic-category compile must not clear the
	// parameter vector borrowed by the execution that installs its replacement.
	require.Same(t, thirdParams, cw.proc.GetPrepareParams())
	require.Same(t, thirdPlan, prepareStmt.runtime.plan)
	require.Same(t, replacement, prepareStmt.runtime.compile)
	require.NotEqual(t, oldKey, prepareStmt.runtime.key)

	cw.proc.SetPrepareParams(nil)
	prepareStmt.clearRuntimeSpecializationCache()
	textParams := install("9.0")
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_VAR_STRING), 0}
	thirdParams.Free(cw.proc.Mp())
	retComp, textPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, manualPlan, textPlan)
	require.Same(t, textParams, cw.proc.GetPrepareParams())
}

func TestPreparedNumericOverloadSpecializationReusesRuntimeCategory(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 209, "select abs(?)")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	prepareStmt.numericOverloadParamPositions = plan2.PreparedPlanNumericFallbackParamPositions(preparePlan)
	require.Equal(t, []int32{0}, prepareStmt.numericOverloadParamPositions)

	install := func(value string, mysqlType defines.MysqlType) *vector.Vector {
		params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, cw.proc.Mp()))
		prepareStmt.params = params
		prepareStmt.paramsMP = cw.proc.Mp()
		prepareStmt.ParamTypes = []byte{byte(mysqlType), 0}
		return params
	}

	firstParams := install("-9007199254740993", defines.MYSQL_TYPE_LONGLONG)
	retComp, firstPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, preparePlan, firstPlan)
	require.Same(t, firstPlan, cw.pendingRuntime.plan)

	runtimeCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(runtimeCompile, nil))

	cw.proc.SetPrepareParams(nil)
	secondParams := install("-7", defines.MYSQL_TYPE_LONGLONG)
	firstParams.Free(cw.proc.Mp())
	retComp, secondPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Same(t, runtimeCompile, retComp,
		"a repeated INT64 execution must reuse the specialized compile")
	require.Same(t, firstPlan, secondPlan,
		"a repeated INT64 execution must reuse the specialized plan")

	cw.proc.SetPrepareParams(nil)
	floatParams := install("-1.5", defines.MYSQL_TYPE_DOUBLE)
	secondParams.Free(cw.proc.Mp())
	retComp, floatPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, firstPlan, floatPlan,
		"changing the runtime numeric category must build a new bounded variant")
	cw.proc.SetPrepareParams(nil)
	floatParams.Free(cw.proc.Mp())
}

func TestPreparedBitCountPreservesRepreparedNumericProtocolType(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 217, "select bit_count(?)")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	require.Equal(t, []int32{0}, prepareStmt.bitCountOverloadParamPositions)
	findBitCount := func(queryPlan *plan.Plan) *plan.Expr {
		var found *plan.Expr
		require.NoError(t, plan.VisitExpressionsInOwner(queryPlan, func(expr *plan.Expr) error {
			if fn := expr.GetF(); found == nil && fn != nil && fn.Func.GetObjName() == "bit_count" {
				found = expr
			}
			return nil
		}))
		return found
	}
	evalBitCount := func(queryPlan *plan.Plan) uint64 {
		projectNode := queryPlan.GetQuery().Nodes[queryPlan.GetQuery().Steps[len(queryPlan.GetQuery().Steps)-1]]
		executor, execErr := colexec.NewExpressionExecutor(cw.proc, projectNode.ProjectList[0])
		require.NoError(t, execErr)
		defer executor.Free()
		input := batch.NewWithSize(0)
		input.SetRowCount(1)
		result, evalErr := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
		require.NoError(t, evalErr)
		return vector.GetFixedAtNoTypeCheck[uint64](result, 0)
	}

	install := func(value string, mysqlType defines.MysqlType, kind types.StringConversionKind) *vector.Vector {
		params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, cw.proc.Mp()))
		prepareStmt.params = params
		prepareStmt.paramsMP = cw.proc.Mp()
		prepareStmt.ParamTypes = []byte{byte(mysqlType), 0}
		return params
	}

	stringParams := install("64", defines.MYSQL_TYPE_VAR_STRING, types.StringConversionString)
	_, stringPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.NotSame(t, preparePlan, stringPlan)
	require.Equal(t, uint64(7), evalBitCount(stringPlan))
	fn := findBitCount(stringPlan)
	require.NotNil(t, fn)
	require.Equal(t, int32(types.T_varbinary), fn.GetF().Args[0].Typ.Id)

	cw.proc.SetPrepareParams(nil)
	integerParams := install("127", defines.MYSQL_TYPE_TINY, types.StringConversionInteger)
	stringParams.Free(cw.proc.Mp())
	_, integerPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.NotSame(t, preparePlan, integerPlan)
	fn = findBitCount(integerPlan)
	require.NotNil(t, fn)
	require.Equal(t, int32(types.T_int64), fn.GetF().Args[0].Typ.Id)

	cw.proc.SetPrepareParams(nil)
	blobParams := install("128", defines.MYSQL_TYPE_BLOB, types.StringConversionString)
	integerParams.Free(cw.proc.Mp())
	_, blobPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.NotSame(t, preparePlan, blobPlan)
	fn = findBitCount(blobPlan)
	require.NotNil(t, fn)
	require.Equal(t, int32(types.T_int64), fn.GetF().Args[0].Typ.Id,
		"numeric-to-BLOB must retain MySQL's widened integer parameter category")
	require.Equal(t, uint64(1), evalBitCount(blobPlan),
		"the later value must not overflow the source TINYINT width")

	cw.proc.SetPrepareParams(nil)
	decimalParams := install("64.5", defines.MYSQL_TYPE_NEWDECIMAL, types.StringConversionDecimal)
	blobParams.Free(cw.proc.Mp())
	_, decimalPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	fn = findBitCount(decimalPlan)
	require.NotNil(t, fn)
	require.Equal(t, int32(types.T_decimal256), fn.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(65), fn.GetF().Args[0].Typ.Width)
	require.Equal(t, int32(30), fn.GetF().Args[0].Typ.Scale)

	cw.proc.SetPrepareParams(nil)
	expandedDecimalParams := install("1000", defines.MYSQL_TYPE_BLOB, types.StringConversionString)
	decimalParams.Free(cw.proc.Mp())
	_, expandedDecimalPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	fn = findBitCount(expandedDecimalPlan)
	require.NotNil(t, fn)
	require.Equal(t, int32(types.T_decimal256), fn.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(65), fn.GetF().Args[0].Typ.Width)
	require.Equal(t, int32(30), fn.GetF().Args[0].Typ.Scale)
	require.Equal(t, uint64(6), evalBitCount(expandedDecimalPlan),
		"the later value must not retain the first DECIMAL(3,1) envelope")
	cw.proc.SetPrepareParams(nil)
	expandedDecimalParams.Free(cw.proc.Mp())
}

func TestPreparedBitCountHistoryRebuildFailure(t *testing.T) {
	ses, prepared, cw, ec := newPreparedExecuteEnvForSQL(t, 36300, "select bit_count(?)")
	prepared.proc = cw.proc
	defer ses.Close()
	defer cw.proc.SetPrepareParams(nil)
	prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepared.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(prepared.params, []byte("64"), false, cw.proc.Mp()))
	bind := func(typ defines.MysqlType) (*plan.Plan, error) {
		cw.discardRuntimeCacheCandidate()
		prepared.ParamTypes = []byte{byte(typ), 0}
		_, p, stmt, _, owned, err := initExecuteStmtParam(ec, ses, cw, nil, prepared.Name)
		if owned && stmt != nil {
			stmt.Free()
		}
		return p, err
	}
	check := func(typ defines.MysqlType, want uint64) {
		t.Helper()
		p, err := bind(typ)
		require.NoError(t, err)
		q := p.GetQuery()
		value, free, err := colexec.GetReadonlyResultFromExpression(cw.proc, q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList[0], []*batch.Batch{batch.EmptyForConstFoldBatch})
		require.NoError(t, err)
		defer free()
		require.Equal(t, want, vector.GetFixedAtNoTypeCheck[uint64](value, 0))
	}
	check(defines.MYSQL_TYPE_VAR_STRING, 7)
	// Let the new template install, then reject the numeric specialization.
	// Its type must not leak into the following text execution.
	writer := ec.resper.MysqlRrWr().(*testMysqlWriter)
	prior := prepared.PreparePlan
	prepared.needsRebuild = true
	writer.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) {
		if prepared.PreparePlan != prior {
			return nil, errors.New("specialization metadata rejected")
		}
		return nil, nil
	}
	_, err := bind(defines.MYSQL_TYPE_TINY)
	writer.makeColumnDefDataFunc = nil
	require.ErrorContains(t, err, "specialization metadata rejected")
	require.True(t, prepared.needsRebuild)
	check(defines.MYSQL_TYPE_VAR_STRING, 7)
	check(defines.MYSQL_TYPE_TINY, 1)
	ses.advanceDDLVersion()
	check(defines.MYSQL_TYPE_BLOB, 1)
	prepared.NativeMode = !prepared.NativeMode
	check(defines.MYSQL_TYPE_BLOB, 7)
}

func TestPreparedBitCountMarkerReplacement(t *testing.T) {
	integer, decimal := types.T_int64.ToType(), types.T_decimal256.ToType()
	prepared := &PrepareStmt{
		bitCountOverloadParamPositions: []int32{0, 2},
		bitCountNumericParamTypes:      []types.Type{integer, {}, decimal},
	}
	prepared.refreshBitCountMarkers([]int32{1, 2}, false)
	prepared.refreshBitCountMarkers([]int32{0, 2}, false)
	require.Equal(t, []types.Type{{}, {}, decimal}, prepared.bitCountNumericParamTypes)
	prepared.refreshBitCountMarkers([]int32{0, 2}, true)
	require.Empty(t, prepared.bitCountNumericParamTypes)
}

func TestPreparedBitCountNumericRuntimeTypesArePerPosition(t *testing.T) {
	prepareStmt := &PrepareStmt{bitCountOverloadParamPositions: []int32{0, 1}}
	decimalType := types.New(types.T_decimal128, 5, 1)
	wideDecimalType := types.New(types.T_decimal256, 65, 30)

	values := []any{
		plan2.ParamValue{Value: "64", RuntimeType: types.T_int32.ToType(), HasRuntimeType: true},
		plan2.ParamValue{Value: "64", SourceType: types.T_varbinary.ToType(), HasSourceType: true},
	}
	require.True(t, prepareStmt.applyBitCountNumericRuntimeTypes(values))
	require.Equal(t, types.T_int64, prepareStmt.bitCountNumericParamTypes[0].Oid)
	require.Equal(t, types.T_int64, mustParamValue(values[0]).RuntimeType.Oid)
	require.Equal(t, types.T_any, prepareStmt.bitCountNumericParamTypes[1].Oid)

	values = []any{
		plan2.ParamValue{Value: "7", SourceType: types.T_varchar.ToType(), HasSourceType: true},
		plan2.ParamValue{Value: "64.5", SourceType: decimalType, HasSourceType: true},
	}
	require.True(t, prepareStmt.applyBitCountNumericRuntimeTypes(values))
	require.Equal(t, types.T_int64, mustParamValue(values[0]).RuntimeType.Oid)
	require.Equal(t, wideDecimalType, prepareStmt.bitCountNumericParamTypes[1])

	values = []any{
		plan2.ParamValue{},
		plan2.ParamValue{Value: "64", SourceType: types.T_varbinary.ToType(), HasSourceType: true},
	}
	require.True(t, prepareStmt.applyBitCountNumericRuntimeTypes(values))
	require.False(t, mustParamValue(values[0]).HasRuntimeType,
		"NULL must not need specialization for its current execution")
	require.Equal(t, wideDecimalType, mustParamValue(values[1]).RuntimeType)
	require.Equal(t, types.T_int64, prepareStmt.bitCountNumericParamTypes[0].Oid,
		"NULL must not clear the position's remembered numeric type")

	values = []any{
		plan2.ParamValue{Value: "8", SourceType: types.T_varbinary.ToType(), HasSourceType: true},
		plan2.ParamValue{},
	}
	require.True(t, prepareStmt.applyBitCountNumericRuntimeTypes(values))
	require.Equal(t, types.T_int64, mustParamValue(values[0]).RuntimeType.Oid)

	values = []any{
		plan2.ParamValue{Value: "8.5", RuntimeType: decimalType, HasRuntimeType: true},
		plan2.ParamValue{},
	}
	require.True(t, prepareStmt.applyBitCountNumericRuntimeTypes(values))
	require.Equal(t, wideDecimalType, prepareStmt.bitCountNumericParamTypes[0],
		"a newer numeric domain must replace the preceding one")
	values[0] = plan2.ParamValue{Value: "8", SourceType: types.T_varbinary.ToType(), HasSourceType: true}
	require.True(t, prepareStmt.applyBitCountNumericRuntimeTypes(values))
	require.Equal(t, wideDecimalType, mustParamValue(values[0]).RuntimeType)
}

func TestApplyPreparedConversionRuntimeTypes(t *testing.T) {
	values := []any{
		plan2.ParamValue{Value: true},
		plan2.ParamValue{Value: int64(15)},
		plan2.ParamValue{Value: types.Date(1)},
		plan2.ParamValue{Value: []byte("15abc")},
		plan2.ParamValue{Value: "15abc"},
		plan2.ParamValue{Value: nil},
		plan2.ParamValue{Value: false, RuntimeType: types.T_int8.ToType(), HasRuntimeType: true},
		plan2.ParamValue{
			Value: "15.5", SourceType: types.New(types.T_decimal64, 4, 1), HasSourceType: true,
		},
		plan2.ParamValue{Value: "binary", SourceType: types.T_varbinary.ToType(), HasSourceType: true},
		plan2.ParamValue{Value: uint64(15)},
		plan2.ParamValue{Value: float32(15.5)},
		plan2.ParamValue{Value: float64(15.5)},
		plan2.ParamValue{Value: types.Decimal64(15)},
		plan2.ParamValue{Value: types.Decimal128{}},
		plan2.ParamValue{Value: types.Decimal256{}},
		plan2.ParamValue{Value: types.Datetime(0)},
		plan2.ParamValue{Value: types.Timestamp(0)},
		plan2.ParamValue{Value: types.Time(0)},
		plan2.ParamValue{Value: types.MoYear(2024)},
		plan2.ParamValue{Value: "json", SourceType: types.T_json.ToType(), HasSourceType: true},
	}

	applyPreparedConversionRuntimeTypes(values, []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 99})

	assertRuntimeType := func(position int, want types.T) {
		param, ok := plan2.AsParamValue(values[position])
		require.True(t, ok)
		require.True(t, param.HasRuntimeType)
		require.Equal(t, want, param.RuntimeType.Oid)
	}
	assertRuntimeType(0, types.T_bool)
	assertRuntimeType(1, types.T_int64)
	assertRuntimeType(2, types.T_date)
	assertRuntimeType(3, types.T_varbinary)
	assertRuntimeType(4, types.T_text)

	nullParam, _ := plan2.AsParamValue(values[5])
	require.False(t, nullParam.HasRuntimeType)
	retainedParam, _ := plan2.AsParamValue(values[6])
	require.Equal(t, types.T_int8, retainedParam.RuntimeType.Oid)
	assertRuntimeType(7, types.T_decimal64)
	require.Equal(t, int32(4), mustParamValue(values[7]).RuntimeType.Width)
	require.Equal(t, int32(1), mustParamValue(values[7]).RuntimeType.Scale)
	assertRuntimeType(8, types.T_varbinary)
	assertRuntimeType(9, types.T_uint64)
	assertRuntimeType(10, types.T_float32)
	assertRuntimeType(11, types.T_float64)
	assertRuntimeType(12, types.T_decimal64)
	assertRuntimeType(13, types.T_decimal128)
	assertRuntimeType(14, types.T_decimal256)
	assertRuntimeType(15, types.T_datetime)
	assertRuntimeType(16, types.T_timestamp)
	assertRuntimeType(17, types.T_time)
	assertRuntimeType(18, types.T_year)
	// An unsupported source annotation falls back to the concrete value kind.
	assertRuntimeType(19, types.T_text)
}

func TestPreparedBitCountNumericRuntimeTypesUseReprepareCategories(t *testing.T) {
	prepareStmt := &PrepareStmt{bitCountOverloadParamPositions: []int32{0}}

	for _, test := range []struct {
		name  string
		first plan2.ParamValue
		later string
		want  types.Type
	}{
		{
			name:  "tiny then value outside tiny range",
			first: plan2.ParamValue{Value: "127", RuntimeType: types.T_int8.ToType(), HasRuntimeType: true},
			later: "128",
			want:  types.T_int64.ToType(),
		},
		{
			name:  "unsigned tiny preserves unsigned category",
			first: plan2.ParamValue{Value: "255", RuntimeType: types.T_uint8.ToType(), HasRuntimeType: true},
			later: "256",
			want:  types.T_uint64.ToType(),
		},
		{
			name:  "boolean follows mysql integer parameter semantics",
			first: plan2.ParamValue{Value: "1", RuntimeType: types.T_bool.ToType(), HasRuntimeType: true},
			later: "3",
			want:  types.T_int64.ToType(),
		},
		{
			name:  "float widens to double",
			first: plan2.ParamValue{Value: "1.5", RuntimeType: types.T_float32.ToType(), HasRuntimeType: true},
			later: "3.4028236e38",
			want:  types.T_float64.ToType(),
		},
		{
			name:  "decimal does not retain first value precision",
			first: plan2.ParamValue{Value: "64.5", RuntimeType: types.New(types.T_decimal64, 3, 1), HasRuntimeType: true},
			later: "1000",
			want:  types.New(types.T_decimal256, 65, 30),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			values := []any{test.first}
			require.True(t, prepareStmt.applyBitCountNumericRuntimeTypes(values))
			require.Equal(t, test.want, prepareStmt.bitCountNumericParamTypes[0])
			require.Equal(t, test.want, mustParamValue(values[0]).RuntimeType)

			values[0] = plan2.ParamValue{
				Value: test.later, SourceType: types.T_varchar.ToType(), HasSourceType: true,
			}
			require.True(t, prepareStmt.applyBitCountNumericRuntimeTypes(values))
			require.Equal(t, test.want, mustParamValue(values[0]).RuntimeType)
		})
	}
}

func TestPreparedBitCountStateAdvancesAlongsideOtherNumericOverloads(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 218, "select abs(?), bit_count(?)")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	prepareStmt.numericOverloadParamPositions = plan2.PreparedPlanNumericFallbackParamPositions(preparePlan)
	require.Equal(t, []int32{0}, prepareStmt.numericOverloadParamPositions)
	require.Equal(t, []int32{1}, prepareStmt.bitCountOverloadParamPositions)
	prepareStmt.refreshGenerateSeriesParamMetadata(preparePlan)
	require.Equal(t, []int32{0, 1}, prepareStmt.temporalRuntimeParamPositions,
		"separate fallback ownership must retain both native temporal packet domains")

	install := func(absValue, bitCountValue string, bitCountType defines.MysqlType) *vector.Vector {
		params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte(absValue), false, cw.proc.Mp()))
		require.NoError(t, vector.AppendBytes(params, []byte(bitCountValue), false, cw.proc.Mp()))
		prepareStmt.params = params
		prepareStmt.paramsMP = cw.proc.Mp()
		prepareStmt.ParamTypes = []byte{
			byte(defines.MYSQL_TYPE_LONGLONG), 0, byte(bitCountType), 0,
		}
		return params
	}

	firstParams := install("-1", "127", defines.MYSQL_TYPE_TINY)
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Equal(t, types.T_int64, prepareStmt.bitCountNumericParamTypes[1].Oid,
		"ABS specialization must not short-circuit BIT_COUNT's independent state transition")

	cw.proc.SetPrepareParams(nil)
	secondParams := install("-2", "128", defines.MYSQL_TYPE_BLOB)
	firstParams.Free(cw.proc.Mp())
	_, secondPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	projectNode := secondPlan.GetQuery().Nodes[secondPlan.GetQuery().Steps[len(secondPlan.GetQuery().Steps)-1]]
	require.Len(t, projectNode.ProjectList, 2)
	bitCount := projectNode.ProjectList[1].GetF()
	require.NotNil(t, bitCount)
	require.Equal(t, int32(types.T_int64), bitCount.Args[0].Typ.Id)

	executor, execErr := colexec.NewExpressionExecutor(cw.proc, projectNode.ProjectList[1])
	require.NoError(t, execErr)
	defer executor.Free()
	input := batch.NewWithSize(0)
	input.SetRowCount(1)
	result, evalErr := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
	require.NoError(t, evalErr)
	require.Equal(t, uint64(1), vector.GetFixedAtNoTypeCheck[uint64](result, 0))

	cw.proc.SetPrepareParams(nil)
	secondParams.Free(cw.proc.Mp())
}

func TestPreparedExplicitDoubleAbsReusesBoundCompile(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 228, "select abs(cast(? as double))")
	defer func() { cw.proc.SetPrepareParams(nil); prepared.Close() }()
	var priorPlan *plan.Plan
	var priorCompile *compile.Compile
	for i, tc := range []struct {
		value string
		typ   defines.MysqlType
		want  float64
	}{
		{"-9007199254740993", defines.MYSQL_TYPE_LONGLONG, 9007199254740992},
		{"-1.5", defines.MYSQL_TYPE_DOUBLE, 1.5},
		{"-2.5", defines.MYSQL_TYPE_DOUBLE, 2.5},
	} {
		cw.proc.SetPrepareParams(nil)
		if prepared.params != nil {
			prepared.params.Free(cw.proc.Mp())
		}
		prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		prepared.paramsMP = cw.proc.Mp()
		require.NoError(t, vector.AppendBytes(prepared.params, []byte(tc.value), false, cw.proc.Mp()))
		prepared.ParamTypes = []byte{byte(tc.typ), 0}
		comp, p, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
		require.NoError(t, err)
		if i == 2 {
			require.Same(t, priorCompile, comp)
			require.Same(t, priorPlan, p)
		} else {
			require.Nil(t, comp)
			require.NotSame(t, priorPlan, p)
			next := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
			require.True(t, cw.completeRuntimeCacheCandidate(next, nil))
			cw.releaseRuntimeCacheRetiredCompiles()
			priorPlan, priorCompile = p, next
		}
		q := p.GetQuery()
		func() {
			result, free, err := colexec.GetReadonlyResultFromExpression(cw.proc, q.Nodes[q.Steps[0]].ProjectList[0], []*batch.Batch{batch.EmptyForConstFoldBatch})
			require.NoError(t, err)
			defer free()
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[float64](result, 0))
		}()
	}
}

func TestPreparedDiagnosticFreeFilterReusesPlan(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 229, "select n_nationkey from (select 1 as n_nationkey) t where n_nationkey = ?")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	conservative := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	require.True(t, plan2.PreparedPlanHasJoinParameterDiagnostic(conservative))
	install := func(value string, mysqlType defines.MysqlType) {
		old := prepareStmt.params
		if old != nil {
			if cw.proc.GetPrepareParams() == old {
				cw.proc.SetPrepareParams(nil)
			}
			old.Free(cw.proc.Mp())
		}
		params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, cw.proc.Mp()))
		prepareStmt.params = params
		prepareStmt.paramsMP = cw.proc.Mp()
		prepareStmt.ParamTypes = []byte{byte(mysqlType), 0}
	}
	execute := func() (*compile.Compile, *plan.Plan) {
		comp, p, stmt, _, owned, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
		if owned && stmt != nil {
			stmt.Free()
		}
		require.NoError(t, err)
		return comp, p
	}
	install("7", defines.MYSQL_TYPE_LONGLONG)
	_, selective := execute()
	require.NotSame(t, conservative, selective)
	require.Same(t, selective, cw.pendingRuntime.plan)
	cachedCompile := compile.NewCompile("", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.Nil(t, prepareStmt.runtime.plan, "logical build cannot publish before physical compile succeeds")
	require.True(t, cw.completeRuntimeCacheCandidate(cachedCompile, nil))
	install("8", defines.MYSQL_TYPE_LONGLONG)
	comp, p := execute()
	require.Same(t, cachedCompile, comp)
	require.Same(t, selective, p)
	install("invalid", defines.MYSQL_TYPE_VAR_STRING)
	_, p = execute()
	require.NotSame(t, selective, p)
	install("9", defines.MYSQL_TYPE_LONGLONG)
	comp, p = execute()
	require.Same(t, cachedCompile, comp)
	require.Same(t, selective, p)
}

func TestPreparedArithmeticDMLReusesStableRuntimeCategory(t *testing.T) {
	optimizer := plan2.NewMockOptimizer(testutil.NewPlanProcess(t))
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(
		t,
		216,
		"update nation set n_regionkey = n_regionkey + ? where n_nationkey = ?",
		optimizer.CurrentContext(),
	)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan

	install := func(values []string, nulls []bool, mysqlTypes []defines.MysqlType) {
		require.Len(t, values, len(mysqlTypes))
		require.Len(t, nulls, len(values))
		oldParams := prepareStmt.params
		if oldParams != nil {
			if cw.proc.GetPrepareParams() == oldParams {
				cw.proc.SetPrepareParams(nil)
			}
			oldParams.Free(cw.proc.Mp())
		}
		params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		paramTypes := make([]byte, 0, len(mysqlTypes)*2)
		for i, value := range values {
			require.NoError(t, vector.AppendBytes(params, []byte(value), nulls[i], cw.proc.Mp()))
			paramTypes = append(paramTypes, byte(mysqlTypes[i]), 0)
		}
		prepareStmt.params = params
		prepareStmt.paramsMP = cw.proc.Mp()
		prepareStmt.ParamTypes = paramTypes
	}
	freeStmt := func(stmt tree.Statement, owned bool) {
		if owned && stmt != nil {
			stmt.Free()
		}
	}

	install(
		[]string{"1", "7"},
		[]bool{false, false},
		[]defines.MysqlType{defines.MYSQL_TYPE_LONGLONG, defines.MYSQL_TYPE_LONGLONG},
	)
	retComp, runtimePlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
	freeStmt(stmt, owned)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, preparePlan, runtimePlan)
	require.Same(t, runtimePlan, cw.pendingRuntime.plan,
		"the first stable runtime category must stage one reusable plan")

	runtimeCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(runtimeCompile, nil))
	positions := make(map[int32]struct{})
	require.NoError(t, plan.VisitExpressionsInOwner(runtimePlan, func(expr *plan.Expr) error {
		return plan.VisitExprTree(expr, func(candidate *plan.Expr) error {
			if param := candidate.GetP(); param != nil {
				positions[param.Pos] = struct{}{}
			}
			return nil
		})
	}))
	require.Contains(t, positions, int32(0))
	require.Contains(t, positions, int32(1))

	install(
		[]string{"2", "8"},
		[]bool{false, false},
		[]defines.MysqlType{defines.MYSQL_TYPE_LONGLONG, defines.MYSQL_TYPE_LONGLONG},
	)
	retComp, secondPlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
	freeStmt(stmt, owned)
	require.NoError(t, err)
	require.Same(t, runtimeCompile, retComp,
		"same-domain values must reuse the specialized compile")
	require.Same(t, runtimePlan, secondPlan,
		"same-domain values must not deep-copy the plan again")
	require.Equal(t, "2", cw.proc.GetPrepareParams().GetStringAt(0))
	require.Equal(t, "8", cw.proc.GetPrepareParams().GetStringAt(1))

	install(
		[]string{"1.5", "8"},
		[]bool{false, false},
		[]defines.MysqlType{defines.MYSQL_TYPE_DOUBLE, defines.MYSQL_TYPE_LONGLONG},
	)
	retComp, floatPlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
	freeStmt(stmt, owned)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, runtimePlan, floatPlan,
		"a runtime-domain switch must not reuse the integer plan")
	require.Same(t, floatPlan, cw.pendingRuntime.plan)
	require.Same(t, runtimeCompile, prepareStmt.runtime.compile,
		"the old category remains live until the replacement compile succeeds")
	floatCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(floatCompile, nil))

	install(
		[]string{"4", "8"},
		[]bool{false, false},
		[]defines.MysqlType{defines.MYSQL_TYPE_LONGLONG, defines.MYSQL_TYPE_LONGLONG},
	)
	retComp, integerPlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
	freeStmt(stmt, owned)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, floatPlan, integerPlan,
		"the bounded cache must miss when execution returns to the integer domain")
	require.Same(t, integerPlan, cw.pendingRuntime.plan)
	require.Same(t, floatCompile, prepareStmt.runtime.compile)
	integerCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(integerCompile, nil))

	install(
		[]string{"", "8"},
		[]bool{true, false},
		[]defines.MysqlType{defines.MYSQL_TYPE_LONGLONG, defines.MYSQL_TYPE_LONGLONG},
	)
	retComp, _, stmt, _, owned, err = initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
	freeStmt(stmt, owned)
	require.NoError(t, err)
	require.NotSame(t, integerCompile, retComp,
		"NULL must not reuse the integer compile")
	require.Same(t, integerCompile, prepareStmt.runtime.compile,
		"binding a new category must not evict the last valid category before compile")
	require.NotNil(t, cw.pendingRuntime.plan)
}

func TestPreparedSignedNarrowingCacheGuard(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		values    []string
		keys      []int
	}{
		{"update", "update nation set n_regionkey = ? where n_nationkey = ?", []string{"1", "7"}, []int{1}},
		{"delete", "delete from nation where n_nationkey = ?", []string{"7"}, []int{0}},
		{"multiple predicates", "update nation set n_name = 'updated' where n_nationkey = ? and n_regionkey = ?", []string{"7", "1"}, []int{0, 1}},
		{"SELECT comparison", "select n_name from nation where n_nationkey=?", []string{"7"}, []int{0}},
		{"BETWEEN", "select n_name from nation where n_nationkey between ? and ?", []string{"1", "127"}, []int{0, 1}},
		{"OR BETWEEN", "select n_name from nation where n_nationkey between ? and ? or n_nationkey between ? and ?", []string{"1", "127", "8", "9"}, []int{0, 1, 2, 3}},
		{"IN", "select n_name from nation where n_nationkey in (?,?)", []string{"127", "1"}, []int{0, 1}},
		{"NOT IN", "select n_name from nation where n_nationkey not in (?,?)", []string{"127", "1"}, []int{0, 1}},
		{"no narrowing", "select ?", []string{"127"}, nil},
		{"unrelated projection", "select ?, n_name from nation where n_nationkey in (?,?)", []string{"127", "7", "8"}, []int{1, 2}},
		{"projected IN", "select n_nationkey in (?,?) from nation", []string{"127", "1"}, []int{0, 1}},
		{"unused projection", "select n_name from (select n_name, n_nationkey in (?,?) as unused from nation) derived", []string{"127", "1"}, []int{0, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := plan2.NewMockOptimizer(testutil.NewPlanProcess(t))
			ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(
				t, 231, tc.sql, optimizer.CurrentContext())
			t.Cleanup(func() {
				cw.proc.SetPrepareParams(nil)
				cw.releaseRuntimeCacheRetiredCompiles()
				prepared.Close()
			})
			compiler := &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc}
			bind := func(values []string, nullAt, longAt int) {
				t.Helper()
				cw.proc.SetPrepareParams(nil)
				if prepared.params != nil {
					prepared.params.Free(cw.proc.Mp())
				}
				prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
				prepared.paramsMP = cw.proc.Mp()
				prepared.ParamTypes = nil
				for i, value := range values {
					require.NoError(t, vector.AppendBytes(prepared.params, []byte(value), i == nullAt, cw.proc.Mp()))
					mysqlType := defines.MYSQL_TYPE_LONGLONG
					if i == longAt {
						mysqlType = defines.MYSQL_TYPE_LONG
					}
					prepared.ParamTypes = append(prepared.ParamTypes, byte(mysqlType), 0)
				}
			}
			execute := func() (*compile.Compile, *plan.Plan) {
				t.Helper()
				// Match the real Compile entry when reusing this test wrapper.
				cw.discardRuntimeCacheCandidate()
				comp, p, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, compiler.Resolve, compiler)
				if owned && stmt != nil {
					stmt.Free()
				}
				require.NoError(t, err)
				return comp, p
			}
			bind(tc.values, -1, -1)
			comp, narrowPlan := execute()
			require.Nil(t, comp)
			require.Same(t, narrowPlan, cw.pendingRuntime.plan,
				"a proven key domain must remain cacheable, not replan each value")
			guards := make(map[int32]bool)
			for _, candidate := range cw.pendingRuntime.diagnostics {
				fn := candidate.GetF()
				if fn == nil || len(fn.Args) != 2 || candidate.Typ.Id != int32(types.T_int32) {
					continue
				}
				id, _ := function.DecodeOverloadID(fn.Func.Obj)
				if id == function.CAST && fn.Args[0].GetP() != nil && fn.Args[0].Typ.Id == int32(types.T_int64) {
					guards[fn.Args[0].GetP().Pos] = true
				}
			}
			for _, pos := range tc.keys {
				require.True(t, guards[int32(pos)], "parameter %d needs its complete narrowing guard", pos)
			}
			if tc.name == "unused projection" {
				q := narrowPlan.GetQuery()
				pending := append([]int32(nil), q.Steps...)
				for len(pending) > 0 {
					node := q.Nodes[pending[0]]
					pending = append(pending[1:], node.Children...)
					for _, expr := range append(append([]*plan.Expr(nil), node.FilterList...), node.ProjectList...) {
						require.False(t, function.ContainsParameter(expr), "unused IN consumer must be removed")
					}
				}
			}
			cached := compile.NewCompile("", "", prepared.Sql, "", "", nil,
				cw.proc, prepared.PrepareStmt, false, nil, time.Now())
			installed := false
			t.Cleanup(func() {
				if !installed {
					cached.FreeOperator()
					cached.Release()
				}
			})
			installed = cw.completeRuntimeCacheCandidate(cached, nil)
			require.True(t, installed)
			assertReused := func() {
				t.Helper()
				gotCompile, gotPlan := execute()
				require.Same(t, cached, gotCompile)
				require.Same(t, narrowPlan, gotPlan)
				require.Nil(t, cw.pendingRuntime.owner)
			}
			for _, pos := range tc.keys {
				// Planner tests own the limits. Here every ordinal must observe
				// a new safe packet and recover after a guard miss.
				values := append([]string(nil), tc.values...)
				for _, value := range []string{"128", "32768", "2147483647"} {
					values[pos] = value
					bind(values, -1, -1)
					assertReused()
				}
				values[pos] = "2147483648"
				bind(values, -1, -1)
				gotCompile, fallback := execute()
				require.Nil(t, gotCompile, "out-of-domain keys cannot reuse a narrow compile")
				require.NotSame(t, narrowPlan, fallback)
				require.Nil(t, cw.pendingRuntime.owner, "a value-dependent fallback must not replace the good cache")
				require.Same(t, narrowPlan, prepared.runtime.plan)
				require.Same(t, cached, prepared.runtime.compile)
				bind(tc.values, -1, -1)
				assertReused()
			}
			if tc.name == "unrelated projection" || tc.name == "no narrowing" {
				values := append([]string(nil), tc.values...)
				values[0] = "2147483648"
				bind(values, -1, -1)
				assertReused()
			}
			if tc.name == "IN" {
				bind(tc.values, -1, -1)
				prepared.ParamTypes[1] = 0x80
				gotCompile, other := execute()
				require.Nil(t, gotCompile, "signedness changes the semantic cache category")
				require.NotSame(t, narrowPlan, other)
				require.Same(t, narrowPlan, prepared.runtime.plan)
				bind(tc.values, -1, -1)
				assertReused()
			}
			if tc.name == "update" {
				// The preceding recovery established a safe cache hit. Cover
				// negative overflow once at the cached admission boundary.
				values := append([]string(nil), tc.values...)
				values[tc.keys[0]] = "-2147483649"
				bind(values, -1, -1)
				gotCompile, fallback := execute()
				require.Nil(t, gotCompile, "negative overflow cannot reuse a narrow compile")
				require.NotSame(t, narrowPlan, fallback)
				require.Nil(t, cw.pendingRuntime.owner, "a value-dependent fallback must not replace the good cache")
				require.Same(t, narrowPlan, prepared.runtime.plan)
				require.Same(t, cached, prepared.runtime.compile)
				bind(tc.values, -1, -1)
				assertReused()

				// NULL and a different binary source width are different categories.
				// A category miss must not evict the live plan before compile succeeds.
				for _, nullBinding := range []bool{true, false} {
					nullAt, longAt := -1, tc.keys[0]
					if nullBinding {
						nullAt, longAt = tc.keys[0], -1
					}
					bind(tc.values, nullAt, longAt)
					gotCompile, other := execute()
					require.Nil(t, gotCompile)
					require.NotSame(t, narrowPlan, other)
					require.Same(t, narrowPlan, prepared.runtime.plan)
					bind(tc.values, -1, -1)
					assertReused()
				}
				// The key guard must not erase the independent assignment cast.
				// Public protocol tests own the error, unchanged data and recovery.
				bind([]string{"2147483648", "7"}, -1, -1)
				assertReused()
				var assignment *plan.Expr
				require.NoError(t, plan.VisitExpressionsInOwner(narrowPlan, func(expr *plan.Expr) error {
					return plan.VisitExprTree(expr, func(candidate *plan.Expr) error {
						fn := candidate.GetF()
						if assignment != nil || fn == nil || len(fn.Args) != 2 || candidate.Typ.Id != int32(types.T_int32) {
							return nil
						}
						id, _ := function.DecodeOverloadID(fn.Func.Obj)
						if id != function.CAST_ASSIGN || !function.IsStatementConstantInput(fn.Args[0]) {
							return nil
						}
						_ = plan.VisitExprTree(candidate, func(child *plan.Expr) error {
							if param := child.GetP(); param != nil && param.Pos == 0 {
								assignment = candidate
							}
							return nil
						})
						return nil
					})
				}))
				require.NotNil(t, assignment, "assignment plan: %s", narrowPlan.GetQuery().String())
			}
		})
	}
}

func TestPreparedDecimalIntegerConsumerCacheGuard(t *testing.T) {
	for _, predicate := range []string{
		"n_nationkey in (?, ?)",
		"n_nationkey between ? and ?",
		"n_nationkey = cast(? as signed)",
	} {
		t.Run(predicate, func(t *testing.T) {
			base := plan2.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
			_, table, err := base.Resolve("tpch", "nation", nil, nil)
			require.NoError(t, err)
			for _, col := range table.Cols {
				if col.Name == "n_nationkey" {
					col.Typ.Id, col.Typ.Width, col.Typ.Scale = int32(types.T_decimal64), 12, 2
				}
			}
			ctx := &preparedStatsTestCompiler{preparedTestCompiler: &preparedTestCompiler{CompilerContext: base, proc: base.GetProcess()}, table: table}
			ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(
				t, 233, "select n_name from nation where "+predicate, ctx)
			ctx.proc = cw.proc
			t.Cleanup(func() {
				cw.proc.SetPrepareParams(nil)
				cw.releaseRuntimeCacheRetiredCompiles()
				prepared.Close()
			})
			bind := func(values []string, nullAt int) {
				t.Helper()
				cw.proc.SetPrepareParams(nil)
				if prepared.params != nil {
					prepared.params.Free(cw.proc.Mp())
				}
				prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
				prepared.paramsMP = cw.proc.Mp()
				prepared.ParamTypes = nil
				for i, value := range values {
					require.NoError(t, vector.AppendBytes(prepared.params, []byte(value), i == nullAt, cw.proc.Mp()))
					prepared.ParamTypes = append(prepared.ParamTypes, byte(defines.MYSQL_TYPE_LONGLONG), 0)
				}
			}
			execute := func() (*compile.Compile, *plan.Plan) {
				t.Helper()
				cw.discardRuntimeCacheCandidate()
				comp, p, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, ctx.Resolve, ctx)
				if owned && stmt != nil {
					stmt.Free()
				}
				require.NoError(t, err)
				return comp, p
			}
			values := []string{"7"}
			if strings.Count(predicate, "?") == 2 {
				values = append(values, "8")
			}
			bind(values, -1)
			_, nativePlan := execute()
			require.Same(t, nativePlan, cw.pendingRuntime.plan)
			require.NotEmpty(t, cw.pendingRuntime.diagnostics)
			cached := compile.NewCompile("", "", prepared.Sql, "", "", nil,
				cw.proc, prepared.PrepareStmt, false, nil, time.Now())
			installed := false
			t.Cleanup(func() {
				if !installed {
					cached.FreeOperator()
					cached.Release()
				}
			})
			installed = cw.completeRuntimeCacheCandidate(cached, nil)
			require.True(t, installed)
			for pos := range values {
				for _, value := range []string{"9", "10000000000", "-10000000000", "7"} {
					current := append([]string(nil), values...)
					current[pos] = value
					bind(current, -1)
					comp, p := execute()
					if len(value) < 10 {
						require.Same(t, cached, comp)
						require.Same(t, nativePlan, p)
					} else {
						require.Nil(t, comp)
						require.NotSame(t, nativePlan, p)
						require.Nil(t, cw.pendingRuntime.owner, "wide values must not replace an admitted domain")
					}
					require.Same(t, cached, prepared.runtime.compile)
					require.Same(t, nativePlan, prepared.runtime.plan)
				}
				bind(values, pos)
				comp, _ := execute()
				require.Nil(t, comp, "NULL is a different source category")
				require.Same(t, nativePlan, prepared.runtime.plan)
				bind(values, -1)
				comp, p := execute()
				require.Same(t, cached, comp)
				require.Same(t, nativePlan, p)
			}
		})
	}
}

func BenchmarkInitExecuteStmtParamRepeatedTPCCArithmeticUpdate(b *testing.B) {
	optimizer := plan2.NewMockOptimizer(testutil.NewPlanProcess(b))
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(
		b,
		217,
		"update nation set n_regionkey = n_regionkey + ? where n_nationkey = ?",
		optimizer.CurrentContext(),
	)
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	for _, value := range []string{"1", "7"} {
		require.NoError(b, vector.AppendBytes(
			prepareStmt.params, []byte(value), false, cw.proc.Mp()))
	}
	prepareStmt.ParamTypes = []byte{
		byte(defines.MYSQL_TYPE_LONGLONG), 0,
		byte(defines.MYSQL_TYPE_LONGLONG), 0,
	}
	_, runtimePlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
	require.NoError(b, err)
	if owned && stmt != nil {
		stmt.Free()
	}
	cacheCandidate := cw.pendingRuntime.plan != nil
	var runtimeCompile *compile.Compile
	if cacheCandidate {
		runtimeCompile = compile.NewCompile(
			"", "", prepareStmt.Sql, "", "", nil,
			cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
		require.True(b, cw.completeRuntimeCacheCandidate(runtimeCompile, nil))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		retComp, currentPlan, currentStmt, _, currentOwned, runErr := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
		if runErr != nil {
			b.Fatal(runErr)
		}
		if cacheCandidate && (retComp != runtimeCompile || currentPlan != runtimePlan) {
			b.Fatalf("runtime cache miss: comp=%p plan=%p", retComp, currentPlan)
		}
		if currentOwned && currentStmt != nil {
			currentStmt.Free()
		}
	}
}

func BenchmarkPreparedNarrowingCacheAdmission(b *testing.B) {
	for _, tc := range []struct {
		name, sql string
		mysqlType defines.MysqlType
	}{
		{"point_select_LONG", "select n_name from nation where n_nationkey=?", defines.MYSQL_TYPE_LONG},
		{"point_select_LONGLONG", "select n_name from nation where n_nationkey=?", defines.MYSQL_TYPE_LONGLONG},
		{"direct_result", "select ?", defines.MYSQL_TYPE_LONG},
		{"same_width", "update nation set n_regionkey=1 where n_nationkey=?", defines.MYSQL_TYPE_LONG},
		{"guarded_narrowing", "update nation set n_regionkey=1 where n_nationkey=?", defines.MYSQL_TYPE_LONGLONG},
		{"IN_same_width", "select n_name from nation where n_nationkey in (?,?)", defines.MYSQL_TYPE_LONG},
		{"IN_guarded_narrowing", "select n_name from nation where n_nationkey in (?,?)", defines.MYSQL_TYPE_LONGLONG},
		{"ranges_guarded_narrowing", "select count(n_nationkey) from nation where " + strings.TrimSuffix(strings.Repeat("n_nationkey between ? and ? or ", 10), " or "), defines.MYSQL_TYPE_LONGLONG},
	} {
		b.Run(tc.name, func(b *testing.B) {
			optimizer := plan2.NewMockOptimizer(testutil.NewPlanProcess(b))
			ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(
				b, 232, tc.sql, optimizer.CurrentContext())
			b.Cleanup(func() {
				cw.proc.SetPrepareParams(nil)
				prepared.Close()
			})
			if strings.HasPrefix(tc.name, "point_select") {
				writer := ses.GetResponser().MysqlRrWr().(*testMysqlWriter)
				protocol := &MysqlProtocolImpl{io: gIO}
				writer.makeColumnDefDataFunc = func(ctx context.Context, cols []*plan.ColDef) ([][]byte, error) {
					return protocol.MakeColumnDefData(ctx, cols)
				}
			}
			prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
			prepared.paramsMP = cw.proc.Mp()
			for range strings.Count(tc.sql, "?") {
				require.NoError(b, vector.AppendBytes(prepared.params, []byte("7"), false, cw.proc.Mp()))
				prepared.ParamTypes = append(prepared.ParamTypes, byte(tc.mysqlType), 0)
			}
			compiler := &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc}
			execute := func() (*compile.Compile, *plan.Plan) {
				comp, p, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, compiler.Resolve, compiler)
				if owned && stmt != nil {
					stmt.Free()
				}
				if err != nil {
					b.Fatal(err)
				}
				return comp, p
			}
			_, first := execute()
			cached := compile.NewCompile("", "", prepared.Sql, "", "", nil,
				cw.proc, prepared.PrepareStmt, false, nil, time.Now())
			installed := false
			b.Cleanup(func() {
				if !installed {
					cached.FreeOperator()
					cached.Release()
				}
			})
			installed = cw.completeRuntimeCacheCandidate(cached, nil)
			require.True(b, installed)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				comp, p := execute()
				if comp != cached || p != first {
					b.Fatal("same-domain execution did not reuse its cached plan")
				}
			}
			b.ReportMetric(float64(len(prepared.runtime.diagnostics)), "guards")
		})
	}
}

func TestPreparedIntegerAssignmentReusesBoundCompile(t *testing.T) {
	for _, query := range []struct {
		sql         string
		assignment  bool
		nullSibling bool
		longData    bool
	}{
		{"update nation set n_regionkey = ? where n_nationkey = ?", false, false, false},
		{"insert into nation(n_regionkey,n_nationkey,n_name,n_comment) values (?,?,'','')", true, false, false},
		{"insert ignore into nation(n_regionkey,n_nationkey,n_name,n_comment) values (?,?,'','')", true, false, false},
		{"insert into nation(n_regionkey,n_nationkey,n_name,n_comment) values (?,?,'',?)", true, true, false},
		{"insert into nation(n_regionkey,n_nationkey,n_name,n_comment) values (?,?,'','')", true, false, true},
	} {
		t.Run(fmt.Sprintf("%s/long_data=%t", query.sql, query.longData), func(t *testing.T) {
			optimizer := plan2.NewMockOptimizer(testutil.NewPlanProcess(t))
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(
				t, 222, query.sql, optimizer.CurrentContext())
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()
			preparePlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
			if query.longData {
				prepareStmt.getFromSendLongData[0] = struct{}{}
			}
			for _, tc := range []struct {
				value     string
				mysqlType defines.MysqlType
				fast      bool
			}{
				{"1", defines.MYSQL_TYPE_LONGLONG, true},
				{"2", defines.MYSQL_TYPE_LONG, true},
				{"2.5", defines.MYSQL_TYPE_DOUBLE, false},
				{"3.5", defines.MYSQL_TYPE_DOUBLE, false},
				{"7", defines.MYSQL_TYPE_LONGLONG, true},
				{"2.5", defines.MYSQL_TYPE_NEWDECIMAL, false},
				{"-1", defines.MYSQL_TYPE_LONGLONG, false},
				{"8", defines.MYSQL_TYPE_LONGLONG, true},
			} {
				if (!query.assignment || query.longData) && !tc.fast {
					continue
				}
				if old := prepareStmt.params; old != nil {
					cw.proc.SetPrepareParams(nil)
					old.Free(cw.proc.Mp())
				}
				prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
				prepareStmt.paramsMP = cw.proc.Mp()
				require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte(tc.value), false, cw.proc.Mp()))
				require.NoError(t, vector.AppendBytes(prepareStmt.params, []byte("7"), false, cw.proc.Mp()))
				prepareStmt.ParamTypes = []byte{byte(tc.mysqlType), 0, byte(defines.MYSQL_TYPE_LONGLONG), 0}
				if query.nullSibling {
					require.NoError(t, vector.AppendBytes(prepareStmt.params, nil, true, cw.proc.Mp()))
					prepareStmt.ParamTypes = append(prepareStmt.ParamTypes, byte(defines.MYSQL_TYPE_NULL), 0)
				}
				comp, currentPlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
				if owned && stmt != nil {
					stmt.Free()
				}
				require.NoError(t, err)
				wantTransport := tc.value
				if tc.mysqlType == defines.MYSQL_TYPE_NEWDECIMAL {
					wantTransport = "25e-1"
				}
				require.Equal(t, wantTransport, cw.proc.GetPrepareParams().GetStringAt(0))
				require.NotSame(t, preparePlan, currentPlan)
				if comp == nil {
					require.Same(t, currentPlan, cw.pendingRuntime.plan)
					comp = compile.NewCompile(
						"", "", prepareStmt.Sql, "", "", nil,
						cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
					require.True(t, cw.completeRuntimeCacheCandidate(comp, nil))
				}
				repeated, repeatedPlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
				if owned && stmt != nil {
					stmt.Free()
				}
				require.NoError(t, err)
				require.Same(t, comp, repeated)
				require.Same(t, currentPlan, repeatedPlan)
				require.Equal(t, wantTransport, cw.proc.GetPrepareParams().GetStringAt(0))
			}
		})
	}
}

func BenchmarkInitExecuteStmtParamRepeatedIntegerAssignment(b *testing.B) {
	for _, tc := range []struct {
		name, sql string
		values    []string
	}{
		{"update", "update nation set n_regionkey = ? where n_nationkey = ?", []string{"1", "7"}},
		{"insert", "insert into nation(n_nationkey,n_name,n_regionkey,n_comment) values (?,'',?,'')", []string{"7", "1"}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			optimizer := plan2.NewMockOptimizer(testutil.NewPlanProcess(b))
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(
				b, 221, tc.sql, optimizer.CurrentContext())
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()
			prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
			prepareStmt.paramsMP = cw.proc.Mp()
			for _, value := range tc.values {
				require.NoError(b, vector.AppendBytes(prepareStmt.params, []byte(value), false, cw.proc.Mp()))
				prepareStmt.ParamTypes = append(prepareStmt.ParamTypes, byte(defines.MYSQL_TYPE_LONGLONG), 0)
			}
			prepareStmt.compiles.first = compile.NewCompile(
				"", "", prepareStmt.Sql, "", "", nil,
				cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
			_, firstPlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
			require.NoError(b, err)
			if owned && stmt != nil {
				stmt.Free()
			}
			cachedCompile := prepareStmt.compiles.first
			if cw.pendingRuntime.plan != nil {
				cachedCompile = compile.NewCompile(
					"", "", prepareStmt.Sql, "", "", nil,
					cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
				require.True(b, cw.completeRuntimeCacheCandidate(cachedCompile, nil))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				comp, currentPlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
				if err != nil || comp != cachedCompile || currentPlan != firstPlan {
					b.Fatalf("unexpected prepared cache miss: %v", err)
				}
				if owned && stmt != nil {
					stmt.Free()
				}
			}
		})
	}
}

func BenchmarkInitExecuteStmtParamRepeatedNonConsumerDecimal(b *testing.B) {
	optimizer := plan2.NewMockOptimizer(testutil.NewPlanProcess(b))
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(
		b, 220, "update nation set n_name = ? where n_nationkey = 1", optimizer.CurrentContext())
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(b, vector.AppendBytes(
		prepareStmt.params, []byte("9.0"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}
	_, preparePlan, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
	require.NoError(b, err)
	if owned && stmt != nil {
		stmt.Free()
	}
	cachedCompile := compile.NewCompile("", "", prepareStmt.Sql, "", "", nil, cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(b, cw.completeRuntimeCacheCandidate(cachedCompile, nil))

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		// Each COM_STMT_EXECUTE supplies the original scale. Binding replaces
		// the transport spelling with its canonical value ("9").
		if err := vector.SetStringAt(prepareStmt.params, 0, "9.0", cw.proc.Mp()); err != nil {
			b.Fatal(err)
		}
		_, currentPlan, currentStmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, optimizer.CurrentContext().Resolve, &preparedTestCompiler{CompilerContext: optimizer.CurrentContext(), proc: cw.proc})
		if err != nil || currentPlan != preparePlan {
			b.Fatalf("unexpected execution result: plan=%p want=%p err=%v",
				currentPlan, preparePlan, err)
		}
		if owned && currentStmt != nil {
			currentStmt.Free()
		}
	}
}

func TestPreparedOrdinaryFloatRuntimeCacheReusesCompile(t *testing.T) {
	ses, prepared, cw, ec := newPreparedExecuteEnvForSQL(t, 29428, "select abs(?)")
	t.Cleanup(func() {
		cw.releaseRuntimeCacheRetiredCompiles()
		cw.proc.SetPrepareParams(nil)
		prepared.Close()
	})
	prepared.ParamTypes = []byte{byte(defines.MYSQL_TYPE_DOUBLE), 0}
	execute := func(value string) (*plan.Plan, *compile.Compile) {
		cw.proc.SetPrepareParams(nil)
		if prepared.params != nil {
			prepared.params.Free(cw.proc.Mp())
		}
		prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		prepared.paramsMP = cw.proc.Mp()
		require.NoError(t, vector.AppendBytes(prepared.params, []byte(value), false, cw.proc.Mp()))
		cached, executionPlan, _, _, _, err := initExecuteStmtParam(ec, ses, cw, nil, prepared.Name)
		require.NoError(t, err)
		return executionPlan, cached
	}
	first, _ := execute("-1.5")
	require.Same(t, first, cw.pendingRuntime.plan)
	cached := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(cached, nil))
	second, reused := execute("-2.5")
	require.Same(t, first, second)
	require.Same(t, cached, reused)
}

func TestCOMStmtCharRuntimeCacheReusesTextSourceAcrossSignedness(t *testing.T) {
	for i, scenario := range []struct {
		name   string
		first  string
		second string
	}{
		{name: "signed to unsigned", first: "-9223372036854775808", second: "9223372036854775809"},
		{name: "unsigned to signed", first: "9223372036854775809", second: "-9223372036854775808"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
				t, uint32(230+i), "select char(?)")
			prepareStmt.numericOverloadParamPositions = plan2.PreparedPlanNumericFallbackParamPositions(
				prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan)
			require.Equal(t, []int32{0}, prepareStmt.numericOverloadParamPositions)
			defer func() {
				cw.proc.SetPrepareParams(nil)
				prepareStmt.Close()
			}()

			install := func(value string) {
				cw.proc.SetPrepareParams(nil)
				if prepareStmt.params != nil {
					prepareStmt.params.Free(cw.proc.Mp())
				}
				params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
				require.NoError(t, vector.AppendBytes(params, []byte(value), false, cw.proc.Mp()))
				prepareStmt.params = params
				prepareStmt.paramsMP = cw.proc.Mp()
				// VAR_STRING is the real COM_STMT text shape: it has no numeric
				// RuntimeType. CHAR keeps it as text and
				// evaluates its signed/unsigned prefix through private CAST7.
				prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_VAR_STRING), 0}
			}
			evaluate := func(runtimePlan *plan.Plan) []byte {
				query := runtimePlan.GetQuery()
				require.NotNil(t, query)
				root := query.Nodes[query.Steps[len(query.Steps)-1]]
				require.Len(t, root.ProjectList, 1)
				executor, err := colexec.NewExpressionExecutor(cw.proc, root.ProjectList[0])
				require.NoError(t, err)
				defer executor.Free()
				result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
				require.NoError(t, err)
				require.Equal(t, 1, result.Length())
				return append([]byte(nil), result.GetBytesAt(0)...)
			}
			execute := func() (*plan.Plan, []byte) {
				_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
					execCtx, ses, cw, nil, prepareStmt.Name)
				require.NoError(t, err)
				if owned && executionStmt != nil {
					executionStmt.Free()
				}
				return runtimePlan, evaluate(runtimePlan)
			}

			install(scenario.first)
			firstPlan, firstValue := execute()
			require.Same(t, firstPlan, cw.pendingRuntime.plan)
			cachedCompile := compile.NewCompile(
				"", "", prepareStmt.Sql, "", "", nil,
				cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
			require.True(t, cw.completeRuntimeCacheCandidate(cachedCompile, nil))

			install(scenario.second)
			secondPlan, freshValue := execute()
			require.Same(t, firstPlan, secondPlan,
				"the binary string source domain reuses one value-independent plan")
			require.NotEqual(t, firstValue, freshValue,
				"cached CHAR must consume this execution's source bytes")
			require.Nil(t, cw.pendingRuntime.plan)

			install(scenario.second)
			retComp, cachedPlan, _, _, _, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			require.Same(t, cachedCompile, retComp)
			require.Same(t, secondPlan, cachedPlan)
			require.Nil(t, cw.pendingRuntime.plan)
			require.Equal(t, freshValue, evaluate(cachedPlan),
				"repeated binding must use the same CHAR conversion domain")
		})
	}
}

func TestPreparedExecutionBindingKeyPreservesIdentity(t *testing.T) {
	bindings := []plan2.PreparedSourceBinding{
		{Position: 0, Type: types.T_int32.ToType(), NumericType: types.New(types.T_decimal128, 38, 9)},
		{Position: 12, Type: types.New(types.T_varchar, 123, -1), BitCountType: types.T_uint64.ToType()},
	}
	bindings[1].Type.Charset = 255
	for flags := range 32 {
		param := plan2.ParamValue{
			Value: "17", SourceType: types.T_int64.ToType(), HasSourceType: true,
			IsBinaryProtocol: flags&1 != 0, IsBin: flags&2 != 0,
			IsBinaryString: flags&4 != 0, EnableNumericPrefix: flags&8 != 0,
			RuntimeStringDomain: types.RuntimeStringDomain(flags % 3),
		}
		if flags&16 != 0 {
			param.Value = nil
		}
		values := []any{param, "ordinary value"}
		// The legacy framing is a compatibility oracle independent of the new encoder.
		var expected strings.Builder
		for i, binding := range bindings {
			fmt.Fprintf(&expected, "%d;", binding.Position)
			for _, typ := range []types.Type{binding.Type, binding.NumericType, binding.BitCountType} {
				fmt.Fprintf(&expected, "%d:%d:%d:%d;", typ.Oid, typ.Charset, typ.Width, typ.Scale)
			}
			if p, ok := plan2.AsParamValue(values[i]); ok {
				fmt.Fprintf(&expected, "%d:%t:%t:%t:%d:%t:%t;", plan2.ParamValueKind(p),
					p.IsBinaryProtocol, p.IsBin, p.IsBinaryString, p.RuntimeStringDomain,
					p.EnableNumericPrefix, p.Value == nil)
			}
		}
		key := preparedExecutionBindingKey(bindings, values)
		require.Equal(t, expected.String(), key)
		if param.Value != nil {
			param.Value = "18"
			values[0] = param
			require.Equal(t, key, preparedExecutionBindingKey(bindings, values), "values do not identify a generation")
		}
	}
}

func TestSQLSelectLimitChangeExpiresOnlyStaticPreparedSpecialization(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnv(t, 219)
	t.Cleanup(ses.Close)
	t.Cleanup(cw.releaseRuntimeCacheRetiredCompiles)
	ctx := execCtx.reqCtx
	const variable = plan2.SQLSelectLimitVariable
	require.NoError(t, ses.SetSessionSysVar(ctx, variable, uint64(3)))
	preparePlan := prepared.PreparePlan
	newCompile := func(stmt *PrepareStmt) *compile.Compile {
		return compile.NewCompile("", "", stmt.Sql, "", "", nil, cw.proc, stmt.PrepareStmt, false, nil, time.Now())
	}
	newRuntimePlan := func(sessionLimit bool) *plan.Plan {
		root := &plan.Node{NodeType: plan.Node_VALUE_SCAN}
		if !sessionLimit {
			root.Limit = plan2.MakePlan2Uint64ConstExprWithType(1)
		}
		return &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
			StmtType: plan.Query_SELECT, ApplySqlSelectLimit: sessionLimit, Steps: []int32{0}, Nodes: []*plan.Node{root},
		}}}
	}
	entries := []struct {
		stmt                   *PrepareStmt
		key                    string
		sessionLimit, physical bool
		plan                   *plan.Plan
		compile                *compile.Compile
	}{
		{stmt: prepared, key: "static", sessionLimit: true, physical: true},
		{stmt: &PrepareStmt{Name: "explicit", Sql: "select 1 limit 1"}, key: "explicit", physical: true},
		{stmt: &PrepareStmt{Name: "logical", Sql: "select 1"}, key: "logical", sessionLimit: true},
	}
	metadata := [][]byte{[]byte("cached column payload")}
	for i := range entries {
		entry := &entries[i]
		if entry.stmt != prepared {
			require.NoError(t, ses.SetPrepareStmt(ctx, entry.stmt.Name, entry.stmt))
		}
		entry.plan = newRuntimePlan(entry.sessionLimit)
		if entry.physical {
			entry.compile = newCompile(entry.stmt)
		}
		require.Nil(t, entry.stmt.installRuntimeSpecializationCache(preparedSpecialization{key: entry.key, plan: entry.plan, colDefData: metadata}, entry.compile))
	}
	board := cw.proc.GetMessageBoard()
	require.NotNil(t, board)
	checkCache := func(expired bool, wantLimit uint64) {
		t.Helper()
		value, err := ses.GetSessionSysVar(variable)
		require.NoError(t, err)
		require.Equal(t, wantLimit, value)
		for _, entry := range entries {
			stmt, err := ses.GetPrepareStmt(ctx, entry.stmt.Name)
			require.NoError(t, err)
			require.Same(t, entry.stmt, stmt)
			key := entry.key
			if expired && stmt == prepared {
				key = ""
			}
			require.Equal(t, key, stmt.runtime.key, entry.key)
			require.Same(t, entry.plan, stmt.runtime.plan, entry.key)
			require.Same(t, entry.compile, stmt.runtime.compile, entry.key)
			require.Equal(t, metadata, stmt.runtime.colDefData, entry.key)
			require.False(t, stmt.needsRebuild || stmt.compileNeedsRebuild, entry.key)
		}
		require.Same(t, preparePlan, prepared.PreparePlan)
		require.Same(t, board, cw.proc.GetMessageBoard(), "SET must not release the shared process state")
	}

	require.NoError(t, ses.SetSessionSysVar(ctx, variable, int64(3)))
	checkCache(false, 3)
	require.Error(t, ses.SetSessionSysVar(ctx, variable, 3.5))
	checkCache(false, 3)
	require.NoError(t, ses.SetSessionSysVar(ctx, variable, uint64(4)))
	checkCache(true, 4)
	require.Empty(t, cw.runtimeCacheRetiredCompiles, "only normal replacement retires the cached compile")

	replacement := newCompile(prepared)
	newPlan := newRuntimePlan(true)
	cw.pendingRuntime = pendingSpecialization{owner: prepared, preparedSpecialization: preparedSpecialization{key: "replacement", plan: newPlan}}
	require.True(t, cw.completeRuntimeCacheCandidate(replacement, nil))
	stmt, err := ses.GetPrepareStmt(ctx, prepared.Name)
	require.NoError(t, err)
	require.Same(t, prepared, stmt)
	require.Equal(t, "replacement", stmt.runtime.key)
	require.Same(t, newPlan, stmt.runtime.plan)
	require.Same(t, replacement, stmt.runtime.compile)
	require.Len(t, cw.runtimeCacheRetiredCompiles, 1)
	require.Same(t, entries[0].compile, cw.runtimeCacheRetiredCompiles[0].compile)
}

func TestRuntimeSpecializationReplacementCommitsOnlyAfterCompileSuccess(t *testing.T) {
	_, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 208, "select ?")
	defer prepareStmt.Close()

	oldPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT}}}
	oldCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	oldMetadata := [][]byte{[]byte("old column payload")}
	oldDiagnostics := []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}}
	statsKey := optimizerStatsTableKey{tableID: 42}
	specialization := func(key string, p *plan.Plan, version uint64, metadata [][]byte) preparedSpecialization {
		return preparedSpecialization{key: key, plan: p, colDefData: metadata,
			stats: planStatsDependencies{versions: map[optimizerStatsTableKey]uint64{statsKey: version}},
		}
	}
	old := specialization("old", oldPlan, 1, oldMetadata)
	old.diagnostics = oldDiagnostics
	require.Nil(t, prepareStmt.installRuntimeSpecializationCache(old, oldCompile))
	require.Nil(t, prepareStmt.installRuntimeSpecializationCache(old, oldCompile), "reinstalling the live compile must not retire it")

	for _, compileErr := range []error{assert.AnError, context.Canceled} {
		failedPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT}}}
		cw.pendingRuntime = pendingSpecialization{owner: prepareStmt, preparedSpecialization: specialization("failed", failedPlan, 2, [][]byte{[]byte("unpublished payload")})}
		require.False(t, cw.completeRuntimeCacheCandidate(nil, compileErr))
		require.Equal(t, "old", prepareStmt.runtime.key)
		require.Same(t, oldPlan, prepareStmt.runtime.plan)
		require.Equal(t, uint64(1), prepareStmt.runtime.stats.versions[statsKey])
		require.Zero(t, cw.pendingRuntime.stats)
		require.Same(t, oldCompile, prepareStmt.runtime.compile)
		require.Same(t, oldDiagnostics[0], prepareStmt.runtime.diagnostics[0])
		require.Equal(t, oldMetadata, prepareStmt.runtime.colDefData)
		require.Nil(t, cw.pendingRuntime.colDefData)
		require.Nil(t, cw.pendingRuntime.owner)
		require.Nil(t, cw.pendingRuntime.plan)

	}

	newPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{StmtType: plan.Query_SELECT}}}
	newCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	newMessageBoard := cw.proc.GetMessageBoard()
	require.NotNil(t, newMessageBoard)
	newMetadata := [][]byte{[]byte("new column payload")}
	cw.pendingRuntime = pendingSpecialization{owner: prepareStmt, preparedSpecialization: specialization("new", newPlan, 3, newMetadata)}
	require.True(t, cw.completeRuntimeCacheCandidate(newCompile, nil))
	require.Equal(t, "new", prepareStmt.runtime.key)
	require.Same(t, newPlan, prepareStmt.runtime.plan)
	require.Equal(t, uint64(3), prepareStmt.runtime.stats.versions[statsKey])
	require.Zero(t, cw.pendingRuntime.stats)
	require.Same(t, newCompile, prepareStmt.runtime.compile)
	require.Equal(t, newMetadata, prepareStmt.runtime.colDefData)
	require.Nil(t, cw.pendingRuntime.colDefData)
	require.Nil(t, cw.pendingRuntime.owner)
	require.Nil(t, cw.pendingRuntime.plan)
	require.Same(t, newMessageBoard, cw.proc.GetMessageBoard(),
		"publishing the replacement must not release the old compile into the shared Process")
	require.Len(t, cw.runtimeCacheRetiredCompiles, 1)
	require.Same(t, oldCompile, cw.runtimeCacheRetiredCompiles[0].compile)

	cw.releaseRuntimeCacheRetiredCompiles()
	require.Empty(t, cw.runtimeCacheRetiredCompiles)
	require.Nil(t, cw.proc.GetMessageBoard(),
		"the displaced compile is released only after the candidate statement finishes")

	prepareStmt.clearRuntimeSpecializationCache()
	require.Empty(t, prepareStmt.runtime.key)
	require.Nil(t, prepareStmt.runtime.plan)
	require.Zero(t, prepareStmt.runtime.stats)
	require.Nil(t, prepareStmt.runtime.compile)
}

func BenchmarkInitExecuteStmtParamRepeatedDecimalSemanticCategoryNoPagination(b *testing.B) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(b, 207, "select ?")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	predicate, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "=", []*plan.Expr{
		{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
		{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}},
	})
	require.NoError(b, err)
	manualPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{{
			NodeType: plan.Node_VALUE_SCAN, FilterList: []*plan.Expr{predicate},
		}},
	}}, IsPrepare: true}
	prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan = manualPlan
	prepareStmt.directResultParamPositions = plan2.PreparedPlanDirectResultParamPositions(manualPlan)
	prepareStmt.refreshOffsetMetadata(manualPlan)
	require.Empty(b, prepareStmt.fixedIntegerParamPositions,
		"the no-pagination hot path must reuse empty fixed-position metadata")
	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(b, vector.AppendBytes(prepareStmt.params, []byte("9.0"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}
	_, runtimePlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(b, err)
	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	sentinel.SetIsPrepare(true)
	require.True(b, cw.completeRuntimeCacheCandidate(sentinel, nil))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Each COM_STMT_EXECUTE supplies the original scale. Binding replaces
		// the transport spelling with its canonical value ("9").
		if err := vector.SetStringAt(prepareStmt.params, 0, "9.0", cw.proc.Mp()); err != nil {
			b.Fatal(err)
		}
		retComp, currentPlan, stmt, _, owned, runErr := initExecuteStmtParam(
			execCtx, ses, cw, nil, prepareStmt.Name)
		if runErr != nil || retComp != sentinel || currentPlan != runtimePlan {
			b.Fatalf("runtime cache miss: comp=%p plan=%p err=%v", retComp, currentPlan, runErr)
		}
		if owned && stmt != nil {
			stmt.Free()
		}
	}
}

func TestSQLVariablePrepareParamKind(t *testing.T) {
	for _, test := range []struct {
		oid  types.T
		want types.StringConversionKind
	}{
		{types.T_bool, types.StringConversionBoolean},
		{types.T_bit, types.StringConversionInteger},
		{types.T_int64, types.StringConversionInteger},
		{types.T_uint64, types.StringConversionInteger},
		{types.T_year, types.StringConversionInteger},
		{types.T_float64, types.StringConversionFloat},
		{types.T_decimal128, types.StringConversionDecimal},
		{types.T_varchar, types.StringConversionString},
	} {
		require.Equal(t, test.want, prepareParamKindFromType(test.oid), "type %v", test.oid)
	}
	require.Equal(t, types.StringConversionBoolean, prepareParamKindFromValue(true))
	require.Equal(t, types.StringConversionInteger, prepareParamKindFromValue(uint64(5)))
	require.Equal(t, types.StringConversionFloat, prepareParamKindFromValue(float64(5)))
	require.Equal(t, types.StringConversionString, prepareParamKindFromValue("5"))
}

func TestUserDefinedVarPrepareParamKindFollowsType(t *testing.T) {
	for _, test := range []struct {
		name     string
		variable UserDefinedVar
		want     types.StringConversionKind
	}{
		{"decimal", UserDefinedVar{Value: "5.9", Type: plan.Type{Id: int32(types.T_decimal64), Width: 2, Scale: 1}}, types.StringConversionDecimal},
		{"float", UserDefinedVar{Value: float64(5), Type: plan.Type{Id: int32(types.T_float64)}}, types.StringConversionFloat},
		// A copy of a numeric system variable holds its text: it is a string.
		{"text", UserDefinedVar{Value: "1", Type: plan.Type{Id: int32(types.T_text)}}, types.StringConversionString},
		{"untyped value", UserDefinedVar{Value: int64(5)}, types.StringConversionInteger},
		{"untyped NULL", UserDefinedVar{}, types.StringConversionString},
	} {
		t.Run(test.name, func(t *testing.T) { require.Equal(t, test.want, test.variable.prepareParamKind()) })
	}
}

func TestPreparedSetExpressionParamsAfterInit(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 108, "set @prepared_set_value = ? + 1")
	defer prepareStmt.Close()

	install := func(value string) *vector.Vector {
		params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, cw.proc.Mp()))
		prepareStmt.params = params
		prepareStmt.paramsMP = cw.proc.Mp()

		_, _, stmt, _, _, err := initExecuteStmtParam(
			execCtx, ses, cw, nil, prepareStmt.Name)
		require.NoError(t, err)
		require.IsType(t, &tree.SetVar{}, stmt)
		require.Equal(t, value, cw.proc.GetPrepareParams().GetStringAt(0))
		return params
	}

	first := install("41")
	second := install("9")
	first.Free(cw.proc.Mp())
	require.Equal(t, "9", cw.proc.GetPrepareParams().GetStringAt(0))
	require.Same(t, second, prepareStmt.params)

	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_NEWDECIMAL), 0}
	wide := strings.Repeat("9", 65)
	third := install(wide)
	second.Free(cw.proc.Mp())
	require.Same(t, third, prepareStmt.params)
	require.Len(t, cw.paramVals, 1)
	param, _ := plan2.AsParamValue(cw.paramVals[0])
	require.Equal(t, types.T_decimal256, param.RuntimeType.Oid)
	require.Equal(t, int32(65), param.RuntimeType.Width)

	overflow := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	require.NoError(t, vector.AppendBytes(overflow, []byte(strings.Repeat("9", 77)), false, cw.proc.Mp()))
	prepareStmt.params = overflow
	prepareStmt.paramsMP = cw.proc.Mp()
	third.Free(cw.proc.Mp())
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.ErrorContains(t, err, "exceeds DECIMAL(76)")
}

func TestPreparedAnalyzeSkipsEngineCompile(t *testing.T) {
	_, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 109, "select 1")
	defer prepareStmt.Close()

	prepareStmt.PrepareStmt.Free()
	prepareStmt.PrepareStmt = tree.NewAnalyzeStmt(nil)
	innerPlan := &plan.Plan{IsPrepare: true}
	prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan = innerPlan
	cw.plan = innerPlan

	compiled, err := cw.Compile(execCtx, nil)
	require.NoError(t, err)
	require.Nil(t, compiled)
	require.Nil(t, cw.compile)
}

func TestInitExecuteStmtParamFreesParamsOnResolveError(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 103, "select ?, ?")
	defer prepareStmt.Close()
	require.NoError(t, ses.SetUserDefinedVar("first", "allocated", ""))
	cw.proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "second" {
			return nil, assert.AnError
		}
		variable, err := ses.GetUserDefinedVar(name)
		if err != nil {
			return nil, err
		}
		return variable.Value, nil
	})
	execPlan := &plan.Execute{
		Name: prepareStmt.Name,
		Args: []*plan.Expr{
			{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "first"}}},
			{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "second"}}},
		},
	}
	params, _, _, _, _, _, err := buildExecuteUserParamsWithMemberOfPositions(cw.proc, ses.txnCompileCtx.ResolveVariablePrepareParamKind, execPlan.Args, nil, nil)
	require.ErrorIs(t, err, assert.AnError)
	require.Zero(t, params.Length())
	require.Nil(t, params.GetData())
	require.Nil(t, params.GetArea())
}

func TestInitExecuteStmtParamKeepsConcreteTypeOnlyForJSONComparison(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 117, "select json_extract('18446744073709551615', '$') = ?")
	defer prepareStmt.Close()

	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(
		prepareStmt.params, []byte("9223372036854775807"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_LONGLONG), 0}

	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	requireTypedParamOid(t, cw.proc, 0, types.T_int64)

	require.NoError(t, vector.SetStringAt(
		prepareStmt.params, 0, "16777216", cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_FLOAT), 0}
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	requireTypedParamOid(t, cw.proc, 0, types.T_float32)
}

func TestExecuteUserParamConcreteTypePreservesMemberOfDomains(t *testing.T) {
	proc := testutil.NewProcess(t)
	memberOfArg := func(typ types.T) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(typ)}}
	}

	got, err := executeUserParamConcreteType(
		proc, memberOfArg(types.T_array_float32), []float32{1, 2}, types.StringConversionString, 0, true)
	require.NoError(t, err)
	require.Equal(t, types.T_array_float32, got)

	got, err = executeUserParamConcreteType(
		proc, memberOfArg(types.T_geometry32), "POINT(1 2)", types.StringConversionString, 0, true)
	require.NoError(t, err)
	require.Equal(t, types.T_geometry32, got)

	got, err = executeUserParamConcreteType(
		proc, memberOfArg(types.T_bit), uint64(1), types.StringConversionInteger, 0, true)
	require.NoError(t, err)
	require.Equal(t, types.T_bit, got)

	got, err = executeUserParamConcreteType(
		proc, memberOfArg(types.T_array_float32), []float32{1, 2}, types.StringConversionString, 0, false)
	require.NoError(t, err)
	require.Equal(t, types.T_any, got)
}

func TestNormalizeMemberOfUserParamUsesEnumLabel(t *testing.T) {
	arg := &plan.Expr{Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "red,blue"}}
	value, err := normalizeMemberOfUserParam(arg, types.Enum(2))
	require.NoError(t, err)
	require.Equal(t, "blue", value)
}

func TestInitExecuteStmtParamPreservesPreparedBitMemberOf(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 126, "select ? member of ('[1]')")
	defer prepareStmt.Close()

	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(
		prepareStmt.params, []byte("1"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_BIT), 0}

	// A protocol BIT has no width, so MEMBER OF rejects it when the statement
	// is bound to the parameter's source type. (A NULL parameter has no
	// source type and is not rejected.)
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.ErrorContains(t, err, "argument 1")
}

func TestPreparedMemberOfBitFailureThenRebind(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 127, "select ? member of ('[1]')")
	defer prepared.Close()
	setSessionAlloc("", NewLeakCheckAllocator())
	ioses, err := NewIOSession(&testConn{}, getPu(""), "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ioses.Close() })
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
	proto.SetSession(ses)
	for i := 0; i < 3; i++ {
		packet := buildLongLongExecutePacket(1, false)
		packet[1] = 1 // iteration-count, excluding the statement ID
		packet[7] = byte(defines.MYSQL_TYPE_BIT)
		if i == 1 {
			packet[8] = 0x80 // unsigned BIT must not masquerade as uint64
		}
		_, err := runPreparedMemberOfPacket(t, ses, prepared, cw, execCtx, proto, packet)
		require.ErrorContains(t, err, "argument 1")
		packet[7] = byte(defines.MYSQL_TYPE_LONGLONG)
		packet[8] = 0
		got, err := runPreparedMemberOfPacket(t, ses, prepared, cw, execCtx, proto, packet)
		require.NoError(t, err)
		require.Equal(t, int64(1), got)
		requireTypedParamOid(t, cw.proc, 0, types.T_int64)
	}
}

func TestBuildExecuteUserParamsPreservesBoundConcreteTypes(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnv(t, 118)
	defer prepareStmt.Close()

	tests := []struct {
		name  string
		typ   types.T
		value any
	}{
		{name: "int8", typ: types.T_int8, value: int8(1)},
		{name: "int16", typ: types.T_int16, value: int16(1)},
		{name: "int32", typ: types.T_int32, value: int32(1)},
		{name: "int64", typ: types.T_int64, value: int64(1)},
		{name: "uint8", typ: types.T_uint8, value: uint8(1)},
		{name: "uint16", typ: types.T_uint16, value: uint16(1)},
		{name: "uint32", typ: types.T_uint32, value: uint32(1)},
		{name: "uint64", typ: types.T_uint64, value: uint64(1)},
		{name: "float32", typ: types.T_float32, value: float32(1)},
		{name: "typed null", typ: types.T_int8, value: nil},
	}
	args := make([]*plan.Expr, 0, len(tests))
	typedPositions := make([]int32, 0, len(tests))
	wantTypes := make([]types.T, 0, len(tests))
	for i, test := range tests {
		require.NoError(t, ses.setUserDefinedVarWithType(
			test.name, test.value, "", false, plan.Type{Id: int32(test.typ)}))
		args = append(args, &plan.Expr{
			Typ:  plan.Type{Id: int32(test.typ)},
			Expr: &plan.Expr_V{V: &plan.VarRef{Name: test.name}},
		})
		typedPositions = append(typedPositions, int32(i))
		wantTypes = append(wantTypes, test.typ)
	}

	params, _, _, _, paramKinds, paramTypes, err := buildExecuteUserParamsWithMemberOfPositions(
		cw.proc, ses.txnCompileCtx.ResolveVariablePrepareParamKind, args, typedPositions, nil)
	require.NoError(t, err)
	defer params.Free(cw.proc.Mp())
	require.Equal(t, wantTypes, paramTypes)
	for i, test := range tests {
		wantKind := types.StringConversionInteger
		if test.typ == types.T_float32 {
			wantKind = types.StringConversionFloat
		}
		require.Equal(t, wantKind, paramKinds[i], test.name)
	}
	require.True(t, params.IsNull(uint64(len(tests)-1)))
}

func TestBuildExecuteUserParamsRejectsBoundTypeKindMismatch(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnv(t, 119)
	defer prepareStmt.Close()
	// The variable was reassigned a FLOAT after EXECUTE bound it as TINYINT.
	require.NoError(t, ses.setUserDefinedVarWithType(
		"mismatched", float32(1), "", false, plan.Type{Id: int32(types.T_float32)}))

	params, _, _, _, _, _, err := buildExecuteUserParamsWithMemberOfPositions(cw.proc, ses.txnCompileCtx.ResolveVariablePrepareParamKind, []*plan.Expr{{
		Typ:  plan.Type{Id: int32(types.T_int8)},
		Expr: &plan.Expr_V{V: &plan.VarRef{Name: "mismatched"}},
	}}, []int32{0}, nil)
	require.ErrorContains(t, err, "EXECUTE parameter type TINYINT does not match kind")
	require.Zero(t, params.Length())
	require.Nil(t, params.GetData())
	require.Nil(t, params.GetArea())
}

func TestResolveVariableIsBinHonorsStoredProcedureScope(t *testing.T) {
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnv(t, 104)
	defer prepareStmt.Close()
	require.NoError(t, ses.setUserDefinedVar("v1", "session-binary", "", true))
	require.NoError(t, ses.setUserDefinedVar("session_only", "session-binary", "", true))
	scopes := []map[string]interface{}{
		{"v1": int64(10), "declared_only_outer": "5.0"},
		{
			"v1":                  int64(20),
			"inner":               int64(30),
			"decimal_value":       "5.00",
			"year_value":          "2024",
			"string_value":        "5",
			"declared_only_outer": "5.0",
		},
	}
	typeScopes := []map[string]plan.Type{
		{"declared_only_outer": {Id: int32(types.T_decimal64)}},
		{
			"v1":            {Id: int32(types.T_int64)},
			"decimal_value": {Id: int32(types.T_decimal64)},
			"year_value":    {Id: int32(types.T_year)},
			"string_value":  {Id: int32(types.T_varchar)},
		},
	}
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.VarScopeKey{}, &scopes)
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.VarScopeTypeKey{}, &typeScopes)
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.InSp{}, true)

	value, err := ses.txnCompileCtx.ResolveVariable("V1", false, false)
	require.NoError(t, err)
	require.Equal(t, int64(20), value)
	isBin, err := ses.txnCompileCtx.ResolveVariableIsBin("V1", false, false)
	require.NoError(t, err)
	require.False(t, isBin)
	kind, err := ses.txnCompileCtx.ResolveVariablePrepareParamKind("V1", false, false)
	require.NoError(t, err)
	require.Equal(t, types.StringConversionInteger, kind)

	for _, test := range []struct {
		name     string
		expected types.StringConversionKind
	}{
		{name: "decimal_value", expected: types.StringConversionDecimal},
		{name: "year_value", expected: types.StringConversionInteger},
		{name: "string_value", expected: types.StringConversionString},
		{name: "declared_only_outer", expected: types.StringConversionString},
	} {
		kind, err = ses.txnCompileCtx.ResolveVariablePrepareParamKind(test.name, false, false)
		require.NoError(t, err)
		require.Equal(t, test.expected, kind, test.name)
	}

	t.Run("DO scope separates bare locals from explicit user variables", func(t *testing.T) {
		prevReqCtx := execCtx.reqCtx
		execCtx.reqCtx = withDoExplicitUserVarScope(prevReqCtx)
		defer func() { execCtx.reqCtx = prevReqCtx }()

		const localV1 = plan2.StoredProcedureVariablePrefix + "V1"
		value, err := ses.txnCompileCtx.ResolveVariable(localV1, false, false)
		require.NoError(t, err)
		require.Equal(t, int64(20), value)
		isBin, err := ses.txnCompileCtx.ResolveVariableIsBin(localV1, false, false)
		require.NoError(t, err)
		require.False(t, isBin)
		kind, err := ses.txnCompileCtx.ResolveVariablePrepareParamKind(localV1, false, false)
		require.NoError(t, err)
		require.Equal(t, types.StringConversionInteger, kind)

		value, err = ses.txnCompileCtx.ResolveVariable("V1", false, false)
		require.NoError(t, err)
		require.Equal(t, "session-binary", value)
		isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("V1", false, false)
		require.NoError(t, err)
		require.True(t, isBin)
		kind, err = ses.txnCompileCtx.ResolveVariablePrepareParamKind("V1", false, false)
		require.NoError(t, err)
		require.Equal(t, types.StringConversionString, kind)
	})

	value, err = ses.txnCompileCtx.ResolveVariable("session_only", false, false)
	require.NoError(t, err)
	require.Equal(t, "session-binary", value)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("session_only", false, false)
	require.NoError(t, err)
	require.True(t, isBin)
	kind, err = ses.txnCompileCtx.ResolveVariablePrepareParamKind("session_only", false, false)
	require.NoError(t, err)
	require.Equal(t, types.StringConversionString, kind)

	value, err = ses.txnCompileCtx.ResolveVariable("missing_user_var", false, false)
	require.NoError(t, err)
	require.Nil(t, value)
	isBin, err = ses.txnCompileCtx.ResolveVariableIsBin("missing_user_var", false, false)
	require.NoError(t, err)
	require.False(t, isBin)
	kind, err = ses.txnCompileCtx.ResolveVariablePrepareParamKind("missing_user_var", false, false)
	require.NoError(t, err)
	require.Equal(t, types.StringConversionString, kind)

	t.Run("system variables keep their namespace", func(t *testing.T) {
		for _, local := range []interface{}{nil, int64(0), int64(1)} {
			scopes[1]["mo_pk_check_by_cn"] = local
			value, err := ses.txnCompileCtx.ResolveVariable("MO_PK_CHECK_BY_CN", false, false)
			require.NoError(t, err)
			require.Equal(t, local, value, "ordinary local resolution stays intact")
			for _, enabled := range []int8{0, 1} {
				require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "mo_pk_check_by_cn", enabled))
				value, err := ses.txnCompileCtx.ResolveVariable("MO_PK_CHECK_BY_CN", true, false)
				require.NoError(t, err)
				require.Equal(t, enabled, value, "system reads use the current owning session")
			}
		}
		scopes[1]["autocommit"] = nil
		want, err := ses.GetGlobalSysVar("autocommit")
		require.NoError(t, err)
		value, err := ses.txnCompileCtx.ResolveVariable("AUTOCOMMIT", true, true)
		require.NoError(t, err)
		require.Equal(t, want, value, "system global reads also bypass procedure locals")
	})
}

func TestBuildExecuteUserParamsHonorsStoredProcedureScope(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 105)
	defer prepareStmt.Close()
	require.NoError(t, ses.setUserDefinedVar("local_shadow", "session-binary", "", true))
	require.NoError(t, ses.setUserDefinedVar("session_only", "session-binary", "", true))
	scopes := []map[string]interface{}{
		{"local_only": int64(10), "local_shadow": int64(20)},
	}
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.VarScopeKey{}, &scopes)
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.InSp{}, true)

	args := []*plan.Expr{
		{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "local_only"}}},
		{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "local_shadow"}}},
		{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "session_only"}}},
	}
	params, paramVals, paramIsBin, _, paramKinds, paramTypes, err := buildExecuteUserParamsWithMemberOfPositions(
		cw.proc, ses.txnCompileCtx.ResolveVariablePrepareParamKind, args, []int32{0, 1, 2}, nil)
	require.NoError(t, err)
	defer params.Free(cw.proc.Mp())

	require.Equal(t, []bool{false, false, true}, paramIsBin)
	require.Equal(t, []types.StringConversionKind{
		types.StringConversionInteger,
		types.StringConversionInteger,
		types.StringConversionString,
	}, paramKinds)
	require.Equal(t, []types.T{types.T_int64, types.T_int64, types.T_any}, paramTypes)
	require.Equal(t, []any{
		plan2.ParamValue{
			Value: int64(10), IsBin: false, EnableNumericPrefix: true,
			SourceType: types.T_int64.ToType(), HasSourceType: true,
		},
		plan2.ParamValue{
			Value: int64(20), IsBin: false, EnableNumericPrefix: true,
			SourceType: types.T_int64.ToType(), HasSourceType: true,
		},
		plan2.ParamValue{
			Value: "session-binary", IsBin: true, EnableNumericPrefix: true,
			SourceType: types.T_varbinary.ToType(), HasSourceType: true,
		},
	}, paramValuesOf(paramVals))
	require.Equal(t, "10", params.GetStringAt(0))
	require.Equal(t, "20", params.GetStringAt(1))
	require.Equal(t, "session-binary", params.GetStringAt(2))
}

func TestBuildExecuteUserParamsRetainsExecuteArgumentSourceType(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnv(t, 106)
	defer prepareStmt.Close()

	decimalType := plan.Type{Id: int32(types.T_decimal128), Width: 12, Scale: 3}
	require.NoError(t, ses.setUserDefinedVarWithType(
		"runtime_decimal", "2.500", "", false, decimalType))
	require.NoError(t, ses.SetUserDefinedVar("runtime_text", "2.500", ""))
	require.NoError(t, ses.SetUserDefinedVar("runtime_bool", true, ""))
	binaryTextType := plan.Type{
		Id: int32(types.T_varchar), Width: 8, Charset: uint32(types.CharsetBinary),
	}
	require.NoError(t, ses.setUserDefinedVarWithType(
		"runtime_binary", "12.5tail", "", false, binaryTextType))
	dateType := plan.Type{Id: int32(types.T_date)}
	timeType := plan.Type{Id: int32(types.T_time), Scale: 6}
	jsonType := plan.Type{Id: int32(types.T_json)}
	require.NoError(t, ses.setUserDefinedVarWithType(
		"runtime_date", "2024-01-02", "", false, dateType))
	require.NoError(t, ses.setUserDefinedVarWithType(
		"runtime_time", "00:00:02.654321", "", false, timeType))
	require.NoError(t, ses.setUserDefinedVarWithType(
		"runtime_json", "1.6", "", false, jsonType))

	args := []*plan.Expr{
		{
			Typ:  decimalType,
			Expr: &plan.Expr_V{V: &plan.VarRef{Name: "runtime_decimal"}},
		},
		{
			Expr: &plan.Expr_V{V: &plan.VarRef{Name: "runtime_text"}},
		},
		{
			Typ:  binaryTextType,
			Expr: &plan.Expr_V{V: &plan.VarRef{Name: "runtime_binary"}},
		},
		{
			Typ:  plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_V{V: &plan.VarRef{Name: "runtime_bool"}},
		},
		{
			Typ:  plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_V{V: &plan.VarRef{Name: "runtime_date"}},
		},
		{
			Typ:  plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_V{V: &plan.VarRef{Name: "runtime_time"}},
		},
		{
			Typ:  plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_V{V: &plan.VarRef{Name: "runtime_json"}},
		},
	}
	params, paramVals, _, _, _, _, err := buildExecuteUserParamsWithMemberOfPositions(
		cw.proc, ses.txnCompileCtx.ResolveVariablePrepareParamKind, args, nil, nil, []int32{4, 5, 6})
	require.NoError(t, err)
	defer params.Free(cw.proc.Mp())

	require.Equal(t, "2.500", params.GetStringAt(0))
	decimalParam, ok := plan2.AsParamValue(paramVals[0])
	require.True(t, ok)
	require.True(t, decimalParam.HasSourceType)
	require.Equal(t, types.New(types.T_decimal128, 12, 3), decimalParam.SourceType)
	require.Equal(t, types.StringConversionDecimal, plan2.ParamValueKind(decimalParam))

	textParam, ok := plan2.AsParamValue(paramVals[1])
	require.True(t, ok)
	require.True(t, textParam.HasSourceType)
	require.Equal(t, types.T_text, textParam.SourceType.Oid, "the resolved user variable supplies its source domain")

	binaryParam, ok := plan2.AsParamValue(paramVals[2])
	require.True(t, ok)
	require.True(t, binaryParam.HasSourceType)
	require.Equal(t, types.NewWithCharset(types.T_varbinary, 8, 0, types.CharsetBinary), binaryParam.SourceType)
	boolParam, _ := plan2.AsParamValue(paramVals[3])
	require.Equal(t, "true", params.GetStringAt(3), "do not rewrite the transport value")
	require.Equal(t, types.StringConversionBoolean, plan2.ParamValueKind(boolParam))
	require.True(t, boolParam.HasSourceType)
	require.Equal(t, types.T_bool.ToType(), boolParam.SourceType)
	require.False(t, boolParam.HasRuntimeType,
		"SQL EXECUTE keeps a bare direct parameter's text result domain")
	for _, test := range []struct {
		name string
		pos  int
		want types.Type
	}{
		{name: "date", pos: 4, want: types.T_date.ToType()},
		{name: "time", pos: 5, want: types.New(types.T_time, 0, 6)},
		{name: "json", pos: 6, want: types.T_json.ToType()},
	} {
		t.Run(test.name, func(t *testing.T) {
			param, _ := plan2.AsParamValue(paramVals[test.pos])
			require.True(t, param.HasInetNtoaSourceType)
			require.Equal(t, test.want, param.InetNtoaSourceType)
			require.Equal(t, test.want, param.SourceType,
				"source type must describe the SQL variable independently of its TEXT transport")
		})
	}
}

// A nil cached compile means the statement was rejected for prepare-time
// compile (e.g. AP query hitting ErrCantCompileForPrepare). Execute must not
// retry that doomed compile on every run; the cache stays nil and the regular
// compile path (isPrepare=false) takes over.
func TestPreparedDDLNeedsCatalogRefresh(t *testing.T) {
	testCases := []struct {
		sql      string
		expected bool
	}{
		{sql: "create pitr p for account range 1 'd'", expected: true},
		{sql: "create database db", expected: false},
		{sql: "create database sub from pub publication p", expected: true},
		{sql: "drop database db", expected: true},
		{sql: "create table dst clone src", expected: true},
		{sql: "truncate table t", expected: false},
		{sql: "show index status from t", expected: true},
		{sql: "show index ignored from t", expected: true},
		{sql: "show index from t", expected: false},
	}
	for _, testCase := range testCases {
		statements, err := mysql.Parse(context.Background(), testCase.sql, 1)
		require.NoError(t, err)
		require.Len(t, statements, 1)
		require.Equal(t, testCase.expected, preparedDDLNeedsCatalogRefresh(statements[0]))
		statements[0].Free()
	}
}

func TestPrepareSchemaAccountID(t *testing.T) {
	require.Equal(t, uint32(7), prepareSchemaAccountID(7, &plan.ObjectRef{SchemaName: "db", ObjName: "t"}))
	require.Equal(t, uint32(11), prepareSchemaAccountID(7, &plan.ObjectRef{
		SchemaName: "db", ObjName: "t", PubInfo: &plan.PubInfo{TenantId: 11},
	}))
	require.Equal(t, uint32(sysAccountID), prepareSchemaAccountID(7, &plan.ObjectRef{
		SchemaName: catalog.MO_SYSTEM, ObjName: catalog.MO_STATEMENT,
	}))
}

func TestValidateCapturedPrepareSchemasSkipsPlansRebuiltEveryExecute(t *testing.T) {
	schemas := []*plan.ObjectRef{{
		Server:           4,
		Db:               2,
		Obj:              3,
		SchemaName:       "publisher_db",
		ObjName:          "src",
		SubscriptionName: "sub",
		PubInfo:          &plan.PubInfo{TenantId: 11},
	}}
	metadataPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{{
		ViewPath: []*plan.ViewStep{{DatabaseName: "information_schema", ViewName: "statistics", Snapshot: &plan.Snapshot{Tenant: &plan.SnapshotTenant{}}}},
	}}}}}
	rebuildEveryExecute := !planReuse(false, metadataPlan, preparedLogicalPlan).reusable
	require.True(t, rebuildEveryExecute)

	resolveCalls := 0
	resolve := func(
		_, _ string,
		_ *plan.Snapshot, borrowOutput *plan2.TableResolution,
	) (*plan.ObjectRef, *plan.TableDef, error) {
		resolveCalls++
		return nil, nil, assert.AnError
	}
	changed, validated, err := validateCapturedPrepareSchemas(
		7, schemas, resolve, nil, nil, timestamp.Timestamp{}, true, rebuildEveryExecute)
	require.NoError(t, err)
	require.False(t, changed)
	require.False(t, validated)
	require.Zero(t, resolveCalls,
		"a guaranteed rebuild must not resolve stale subscription ObjectRefs")

	changed, validated, err = validateCapturedPrepareSchemas(
		7, schemas, resolve, nil, nil, timestamp.Timestamp{}, true, false)
	require.ErrorIs(t, err, assert.AnError)
	require.False(t, changed)
	require.True(t, validated)
	require.Equal(t, 1, resolveCalls)
}

func TestPreparedSubscriptionSchemaChanged(t *testing.T) {
	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	resolve := func(
		ref *plan.ObjectRef,
		def *plan.TableDef,
		err error,
	) preparedSchemaResolver {
		return func(databaseName, tableName string, _ *plan.Snapshot, borrowOutput *plan2.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
			require.Equal(t, "sub", databaseName)
			require.Equal(t, "src", tableName)
			return ref, def, err
		}
	}
	stableRef := &plan.ObjectRef{
		Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	stableDef := &plan.TableDef{DbId: 2, TblId: 3, Version: 4}
	stableResolver := resolve(stableRef, stableDef, nil)

	changed, err := preparedSubscriptionSchemaChanged(stableResolver, expected)
	require.NoError(t, err)
	require.False(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(stableResolver, &plan.ObjectRef{
		SubscriptionName: "sub",
		ObjName:          "src",
	})
	require.NoError(t, err)
	require.True(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(resolve(nil, nil, nil), expected)
	require.NoError(t, err)
	require.True(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(resolve(
		&plan.ObjectRef{
			Obj: 3, SchemaName: "publisher_db", ObjName: "src",
			SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 12},
		},
		stableDef,
		nil,
	), expected)
	require.NoError(t, err)
	require.True(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(resolve(
		stableRef,
		&plan.TableDef{DbId: 2, TblId: 3, Version: 5},
		nil,
	), expected)
	require.NoError(t, err)
	require.True(t, changed)

	changed, err = preparedSubscriptionSchemaChanged(resolve(
		nil,
		nil,
		assert.AnError,
	), expected)
	require.ErrorIs(t, err, assert.AnError)
	require.False(t, changed)
}

func TestPreparedSubscriptionSchemaChangedUsesLogicalName(t *testing.T) {
	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	changed, err := preparedSubscriptionSchemaChanged(func(
		databaseName, tableName string, _ *plan.Snapshot, borrowOutput *plan2.TableResolution,
	) (*plan.ObjectRef, *plan.TableDef, error) {
		require.Equal(t, "sub", databaseName)
		require.Equal(t, "src", tableName)
		return &plan.ObjectRef{
				Obj: 3, SchemaName: "publisher_db", ObjName: "src",
				SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
			},
			&plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil
	}, expected)
	require.NoError(t, err)
	require.False(t, changed)
}

func TestPreparedSubscriptionSchemaChangedUsesDependencySnapshot(t *testing.T) {
	snapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42, LogicalTime: 7},
	}
	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
		Snapshot: snapshot,
	}
	calls := 0
	changed, err := preparedSubscriptionSchemaChanged(func(
		databaseName, tableName string, gotSnapshot *plan.Snapshot, borrowOutput *plan2.TableResolution,
	) (*plan.ObjectRef, *plan.TableDef, error) {
		calls++
		require.Same(t, snapshot, gotSnapshot)
		return &plan.ObjectRef{
				Obj: 3, SchemaName: "publisher_db", ObjName: "src",
				SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
			},
			&plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil
	}, expected)
	require.NoError(t, err)
	require.False(t, changed)
	require.Equal(t, 1, calls)
}

func TestValidateHistoricalSubscriptionUsesCapturedAlias(t *testing.T) {
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11}, Snapshot: snapshot,
	}
	stableRef := &plan.ObjectRef{
		Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	for _, tc := range []struct {
		name    string
		ref     *plan.ObjectRef
		def     *plan.TableDef
		err     error
		changed bool
	}{
		{"current alias is unrelated and denied", stableRef, &plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil, false},
		{"historical publication is withdrawn", nil, nil, assert.AnError, false},
		{"historical relation is missing", nil, nil, nil, true},
		{"admitted historical source changed", stableRef, &plan.TableDef{DbId: 2, TblId: 5, Version: 4}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			changed, validated, err := validateCapturedPrepareSchemas(7, []*plan.ObjectRef{expected},
				func(database, table string, got *plan.Snapshot, borrowOutput *plan2.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
					calls++
					require.Equal(t, "sub", database)
					require.Equal(t, "src", table)
					require.Nil(t, borrowOutput)
					if got == nil {
						return nil, nil, moerr.NewInternalError(t.Context(), "unrelated current publication is denied")
					}
					require.Same(t, snapshot, got)
					return tc.ref, tc.def, tc.err
				}, nil, nil, timestamp.Timestamp{}, true, false)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err, "captured T must not bypass the corresponding publication's current authorization")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.changed, changed)
			require.True(t, validated)
			require.Equal(t, 1, calls)
			require.Equal(t, int64(42), snapshot.TS.PhysicalTime, "borrowed snapshot must remain unchanged")
		})
	}
}

func TestPreparedSubscriptionsNeedValidation(t *testing.T) {
	require.False(t, preparedSubscriptionsNeedValidation(
		timestamp.Timestamp{PhysicalTime: 100},
		timestamp.Timestamp{PhysicalTime: 100},
		timestamp.Timestamp{},
	))
	require.True(t, preparedSubscriptionsNeedValidation(
		timestamp.Timestamp{PhysicalTime: 200},
		timestamp.Timestamp{PhysicalTime: 100},
		timestamp.Timestamp{},
	))
	require.False(t, preparedSubscriptionsNeedValidation(
		timestamp.Timestamp{PhysicalTime: 200},
		timestamp.Timestamp{PhysicalTime: 100},
		timestamp.Timestamp{PhysicalTime: 200},
	))
}

func TestPreparedNamedSnapshotsNeedValidation(t *testing.T) {
	namedSnapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
		ExtraInfo: &plan.SnapshotExtraInfo{
			Name: "snap",
		},
	}
	unnamedSnapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
	}
	metadataTS := timestamp.Timestamp{PhysicalTime: 200}
	prepareTS := timestamp.Timestamp{PhysicalTime: 100}

	require.True(t, preparedNamedSnapshotsNeedValidation(
		[]*plan.ObjectRef{{Snapshot: namedSnapshot}},
		metadataTS,
		prepareTS,
		timestamp.Timestamp{},
	))
	require.False(t, preparedNamedSnapshotsNeedValidation(
		[]*plan.ObjectRef{{Snapshot: unnamedSnapshot}},
		metadataTS,
		prepareTS,
		timestamp.Timestamp{},
	))
	require.False(t, preparedNamedSnapshotsNeedValidation(
		[]*plan.ObjectRef{{Snapshot: namedSnapshot}},
		metadataTS,
		prepareTS,
		metadataTS,
	))
}

func TestCurrentTxnSnapshotTS(t *testing.T) {
	ses, prepareStmt, _, _ := newPreparedExecuteEnv(t, 100)
	defer prepareStmt.Close()

	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 7}
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().SnapshotTS().Return(snapshot)
	ses.proc.Base.TxnOperator = txnOperator

	require.Equal(t, snapshot, currentTxnSnapshotTSForProcess(ses.GetProc()))
}

func TestInitExecuteStmtParamUsesTxnSnapshotAfterRebuild(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	snapshot := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 7}
	ctrl := gomock.NewController(t)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().SnapshotTS().Return(snapshot)

	ses.proc.Base.TxnOperator = txnOperator
	ses.advanceDDLVersion()

	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Equal(t, snapshot, prepareStmt.Ts)
	require.Equal(t, ses.getDDLVersion(), prepareStmt.ddlVersion)
}

func TestInitExecuteStmtParamSkipsPrepareCompileWithoutCache(t *testing.T) {
	_, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 100)
	defer prepareStmt.Close()

	ret, err := cw.Compile(execCtx, nil)
	require.NoError(t, err)
	require.NotNil(t, ret)
	require.Nil(t, prepareStmt.compiles.first)
}

// Without a schema change the cached compile must be reused as-is instead of
// being released and rebuilt on every execute: the per-execution recompilation
// regressed TPCC by 25%. Stale pipeline state is cleared by Compile.Reset
// (see Scope.resetForReuse) before the reused compile runs.
// See https://github.com/matrixorigin/matrixone/issues/25614.
func TestInitExecuteStmtParamReusesCachedCompileWhenNoSchemaChange(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	// The sentinel cached compile carries no plan; a recompilation would
	// replace it with a freshly built compile.
	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compiles.first = sentinel

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Same(t, sentinel, retComp)
	require.Same(t, sentinel, prepareStmt.compiles.first)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
}

func TestInitExecuteStmtParamReusesCachedCompileForTextParameter(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 111, "select ?")
	defer func() { cw.proc.SetPrepareParams(nil); prepared.Close() }()
	prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepared.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(prepared.params, []byte("plain text"), false, cw.proc.Mp()))
	prepared.ParamTypes = []byte{byte(defines.MYSQL_TYPE_VAR_STRING), 0}
	comp, first, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.NoError(t, err)
	require.Nil(t, comp)
	sentinel := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(sentinel, nil))
	require.NoError(t, vector.SetStringAt(prepared.params, 0, "next text", cw.proc.Mp()))
	comp, second, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
	require.NoError(t, err)
	require.Same(t, sentinel, comp)
	require.Same(t, first, second)
	q := second.GetQuery()
	result, free, err := colexec.GetReadonlyResultFromExpression(cw.proc, q.Nodes[q.Steps[0]].ProjectList[0], []*batch.Batch{batch.EmptyForConstFoldBatch})
	require.NoError(t, err)
	defer free()
	require.Equal(t, "next text", result.GetStringAt(0))
}

func TestInitExecuteStmtParamTransfersFreshCloneOwnership(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	clone := &tree.CloneTable{}
	clone.SrcTable.ObjectName = "src"
	clone.CreateTable.Table.ObjectName = "dst"
	prepareStmt.cloneSQL = preparedCloneSQL(clone, "prepare_db")

	_, _, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.True(t, owned)

	executionClone := executionStmt.(*tree.CloneTable)
	require.Equal(t, tree.Identifier("prepare_db"), executionClone.SrcTable.SchemaName)
	cw.stmt = executionStmt
	cw.stmtBorrowed = !owned
	cw.Free()

	require.Empty(t, executionClone.SrcTable.SchemaName)
	require.Empty(t, executionClone.SrcTable.ObjectName)
	require.Empty(t, executionClone.CreateTable.Table.SchemaName)
	require.Empty(t, executionClone.CreateTable.Table.ObjectName)
}

func TestTxnComputationWrapperKeepsSharedPreparedStatement(t *testing.T) {
	stmt := &trackedStatement{}
	cw := &TxnComputationWrapper{
		stmt:         stmt,
		stmtBorrowed: true,
	}

	cw.Free()
	require.Zero(t, stmt.freed)
}

func TestGetComputationWrapperMarksBinaryPreparedStatementBorrowed(t *testing.T) {
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	stmt := &trackedStatement{}
	execCtx.input.stmt = stmt
	execCtx.input.preparePlan = prepareStmt.PreparePlan

	wrappers, err := GetComputationWrapper(execCtx, "", "root", nil, execCtx.proc, ses)
	require.NoError(t, err)
	require.Len(t, wrappers, 1)

	wrapper := wrappers[0].(*TxnComputationWrapper)
	require.True(t, wrapper.stmtBorrowed)
	wrapper.Free()
	require.Zero(t, stmt.freed, "an early binary EXECUTE error must not free the shared prepared AST")
}

func TestTxnComputationWrapperResetTransfersStatementOwnership(t *testing.T) {
	borrowed := &trackedStatement{}
	replanned := &trackedStatement{}
	wrapper := &TxnComputationWrapper{
		stmt:         borrowed,
		stmtBorrowed: true,
	}

	wrapper.ResetPlanAndStmt(replanned)
	require.Zero(t, borrowed.freed)
	require.False(t, wrapper.stmtBorrowed)

	wrapper.Free()
	require.Equal(t, 1, replanned.freed)
}

func TestCompilerContextReleasesFreshCloneForExplainExecute(t *testing.T) {
	ses, prepareStmt, cw, _ := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()
	ses.GetTxnCompileCtx().tcw = cw

	clone := &tree.CloneTable{}
	clone.SrcTable.ObjectName = "src"
	clone.CreateTable.Table.ObjectName = "dst"
	prepareStmt.cloneSQL = preparedCloneSQL(clone, "prepare_db")

	_, stmt, err := ses.GetTxnCompileCtx().InitExecuteStmtParam(
		&plan.Execute{Name: prepareStmt.Name},
	)
	require.NoError(t, err)
	require.Nil(t, stmt, "EXPLAIN consumes only the prepared plan and must release its fresh CLONE AST")
}

func TestInitExecuteStmtParamReusesStableSubscriptionSelect(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 101)
	defer prepareStmt.Close()

	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	prepareStmt.PreparePlan.GetDcl().GetPrepare().Schemas = []*plan.ObjectRef{expected}
	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compiles.first = sentinel

	retComp, _, _, _, _, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, func(string, string, *plan.Snapshot, *plan2.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
		return &plan.ObjectRef{
				Obj: 3, SchemaName: "publisher_db", ObjName: "src",
				SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
			},
			&plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil
	}, ses.GetTxnCompileCtx())
	require.NoError(t, err)
	require.Same(t, sentinel, retComp)
	require.Same(t, sentinel, prepareStmt.compiles.first)
}

func BenchmarkInitExecuteStmtParamReusesStableSubscriptionSelect(b *testing.B) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(b, 101)
	defer prepareStmt.Close()

	expected := &plan.ObjectRef{
		Server: 4, Db: 2, Obj: 3, SchemaName: "publisher_db", ObjName: "src",
		SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
	}
	prepareStmt.PreparePlan.GetDcl().GetPrepare().Schemas = []*plan.ObjectRef{expected}
	resolve := func(string, string, *plan.Snapshot, *plan2.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
		return &plan.ObjectRef{
				Obj: 3, SchemaName: "publisher_db", ObjName: "src",
				SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 11},
			},
			&plan.TableDef{DbId: 2, TblId: 3, Version: 4}, nil
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _, _, _, _, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepareStmt.Name, resolve, ses.GetTxnCompileCtx())
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestInitExecuteStmtParamRebuildsWhenTempTableMappingChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 102)
	defer prepareStmt.Close()

	oldColDefData := [][]byte{[]byte("old-int-column")}
	newColDefData := [][]byte{[]byte("new-varchar-column")}
	prepareStmt.ColDefData = oldColDefData
	execCtx.prepareColDef = oldColDefData
	w := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	w.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) {
		return newColDefData, nil
	}

	oldPlan := prepareStmt.PreparePlan
	ses.AddTempTable("db1", "unrelated", "temp-unrelated")

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, oldPlan, prepareStmt.PreparePlan)
	require.Same(t, prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan, retPlan)
	require.NotNil(t, retStmt)
	require.Equal(t, ses.GetTempTableVersion(), prepareStmt.tempTableVersion)
	require.Equal(t, newColDefData, prepareStmt.ColDefData)
	require.Equal(t, newColDefData, execCtx.prepareColDef)
}

func TestInitExecuteStmtParamRebuildsWhenProtocolVersionChanges(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)

	for i, test := range []struct {
		name string
		from int64
		to   int64
	}{
		{name: "existing upgrade", from: defines.MORPCVersion4, to: defines.MORPCVersion5},
		{name: "existing rollback", from: defines.MORPCVersion5, to: defines.MORPCVersion4},
		{name: "upgrade", from: defines.MORPCVersion7, to: defines.MORPCVersion8},
		{name: "rollback", from: defines.MORPCVersion8, to: defines.MORPCVersion7},
		{name: "numeric prefix upgrade", from: defines.MORPCVersion25, to: defines.MORPCVersion30},
		{name: "numeric prefix rollback", from: defines.MORPCVersion30, to: defines.MORPCVersion25},
		{name: "fractional interval upgrade", from: defines.MORPCVersion123, to: defines.MORPCVersion124},
		{name: "fractional interval rollback", from: defines.MORPCVersion124, to: defines.MORPCVersion123},
	} {
		t.Run(test.name, func(t *testing.T) {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.from)
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, uint32(107+i))
			defer prepareStmt.Close()
			require.Equal(t, test.from, prepareStmt.protocolVersion)
			oldPlan := prepareStmt.PreparePlan

			rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.to)
			retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepareStmt.Name)
			require.NoError(t, err)
			require.Nil(t, retComp)
			require.NotNil(t, retPlan)
			require.NotNil(t, retStmt)
			require.NotSame(t, oldPlan, prepareStmt.PreparePlan)
			require.Equal(t, test.to, prepareStmt.protocolVersion)
		})
	}
}

func TestInitExecuteStmtParamRebuildsUntilPlanSnapshotProtocolIsActive(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion31)

	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 115)
	defer prepareStmt.Close()
	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compiles.first = sentinel
	for range 2 {
		oldPlan := prepareStmt.PreparePlan
		oldCompile := prepareStmt.compiles.first
		oldCompiledPlan := oldCompile.GetPlan()
		retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
			execCtx, ses, cw, nil, prepareStmt.Name)
		require.NoError(t, err)
		require.NotNil(t, retPlan)
		require.NotNil(t, retStmt)
		require.NotSame(t, oldPlan, prepareStmt.PreparePlan)
		require.Equal(t, defines.MORPCVersion31, prepareStmt.protocolVersion)
		require.NotSame(t, oldCompiledPlan, retComp.GetPlan())
		require.Same(t, retPlan, retComp.GetPlan())
		require.Same(t, retComp, prepareStmt.compiles.first)
		require.False(t, cw.planGenerationReused)
	}

	// The protocol transition itself rebuilds once. Only the following v32
	// execution admits that generation as reusable.
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion32)
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.False(t, cw.planGenerationReused)
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.True(t, cw.planGenerationReused)
}

func TestInitExecuteStmtParamKeepsOldStateWhenColumnMetadataRefreshFails(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 103)
	defer prepareStmt.Close()

	oldPlan := prepareStmt.PreparePlan
	oldColDefData := [][]byte{[]byte("old-int-column")}
	prepareStmt.ColDefData = oldColDefData
	execCtx.prepareColDef = oldColDefData
	w := execCtx.resper.MysqlRrWr().(*testMysqlWriter)
	w.makeColumnDefDataFunc = func(context.Context, []*plan.ColDef) ([][]byte, error) {
		return nil, errors.New("column metadata refresh failed")
	}

	ses.AddTempTable("db1", "unrelated", "temp-unrelated")
	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.EqualError(t, err, "column metadata refresh failed")
	require.Same(t, oldPlan, prepareStmt.PreparePlan)
	require.Equal(t, oldColDefData, prepareStmt.ColDefData)
	require.Equal(t, oldColDefData, execCtx.prepareColDef)
	require.NotEqual(t, ses.GetTempTableVersion(), prepareStmt.tempTableVersion)
}

func TestInitExecuteStmtParamRebuildsPreparedPlanWhenSQLModePresenceChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 106)
	defer prepareStmt.Close()

	originalPlan := prepareStmt.PreparePlan
	require.False(t, prepareStmt.NativeMode)

	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "MATRIXONE_NATIVE"))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.True(t, prepareStmt.NativeMode)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)
}

func TestInitExecuteStmtParamRebuildsPreparedPlanWhenOnlyFullGroupByChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 109)
	defer prepareStmt.Close()

	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", ""))
	prepareStmt.OnlyFullGroupBy = false
	prepareStmt.sqlModeFlagsSet = true
	originalPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY"))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.True(t, prepareStmt.OnlyFullGroupBy)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)
}

// ENABLE_BOOL_SUMAVG is captured at PREPARE like ONLY_FULL_GROUP_BY, so an
// EXECUTE after the token changes rebuilds the plan under the current mode in
// both directions.
func TestInitExecuteStmtParamRebuildsPreparedPlanWhenBoolSumAvgChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 111)
	defer prepareStmt.Close()

	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY"))
	prepareStmt.OnlyFullGroupBy = true
	prepareStmt.BoolSumAvg = false
	prepareStmt.sqlModeFlagsSet = true
	originalPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY,ENABLE_BOOL_SUMAVG"))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.True(t, prepareStmt.BoolSumAvg)
	require.True(t, prepareStmt.OnlyFullGroupBy)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)

	// Dropping the token rebuilds again; an unchanged mode reuses the plan.
	rebuiltPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY"))
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.False(t, prepareStmt.BoolSumAvg)
	require.NotSame(t, rebuiltPlan, prepareStmt.PreparePlan)
}

func TestInitExecuteStmtParamRebuildsPreparedPlanWhenNoUnsignedSubtractionChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 112)
	defer prepareStmt.Close()

	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY"))
	prepareStmt.OnlyFullGroupBy = true
	prepareStmt.NoUnsignedSubtraction = false
	prepareStmt.sqlModeFlagsSet = true
	originalPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY,NO_UNSIGNED_SUBTRACTION"))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.True(t, prepareStmt.NoUnsignedSubtraction)
	require.True(t, prepareStmt.OnlyFullGroupBy)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)

	// Dropping the token rebuilds again; an unchanged mode reuses the plan.
	rebuiltPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "ONLY_FULL_GROUP_BY"))
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.False(t, prepareStmt.NoUnsignedSubtraction)
	require.NotSame(t, rebuiltPlan, prepareStmt.PreparePlan)
}

func TestInitExecuteStmtParamRebuildsPreparedPlanWhenDivPrecisionIncrementChanges(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 113)
	defer prepareStmt.Close()

	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.Equal(t, int64(function.DefaultDivPrecisionIncrement), prepareStmt.divPrecisionIncrement)
	originalPlan := prepareStmt.PreparePlan
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "div_precision_increment", int64(10)))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.Equal(t, int64(10), prepareStmt.divPrecisionIncrement)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)
}

func TestInitExecuteStmtParamRebuildsPlanInvalidatedDuringRun(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 110)
	defer prepareStmt.Close()

	originalPlan := prepareStmt.PreparePlan
	prepareStmt.needsRebuild = true
	prepareStmt.compileNeedsRebuild = true

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
	require.NotSame(t, originalPlan, prepareStmt.PreparePlan)
	require.False(t, prepareStmt.needsRebuild)
	require.False(t, prepareStmt.compileNeedsRebuild)
	require.Equal(t, prepareStmt.compiles.first, retComp)
}

func TestInitExecuteStmtParamBypassesButRetainsCachedTopologyForExplicitSchedulingIntent(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnv(t, 102)
	defer prepareStmt.Close()

	sentinel := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	prepareStmt.compiles.first = sentinel
	require.NoError(t, ses.SetSessionSysVar(context.Background(), queryMaxWorkers, int64(2)))

	retComp, retPlan, retStmt, _, _, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.Same(t, sentinel, prepareStmt.compiles.first)
	require.NotNil(t, retPlan)
	require.NotNil(t, retStmt)
}

func TestInitExecuteStmtParamBypassesCachedTopologyForPreparedSiriusExecution(t *testing.T) {
	for _, protocol := range []struct {
		name     string
		execPlan func(string) *plan.Execute
		stmtName func(string) string
	}{
		{
			name:     "binary",
			execPlan: func(string) *plan.Execute { return nil },
			stmtName: func(name string) string { return name },
		},
		{
			name:     "text",
			execPlan: func(name string) *plan.Execute { return &plan.Execute{Name: name} },
			stmtName: func(string) string { return "" },
		},
	} {
		t.Run(protocol.name, func(t *testing.T) {
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
				t, 110, "/*+ SIDECAR */ select 1")
			defer prepareStmt.Close()

			sentinel := compile.NewCompile(
				"", "", prepareStmt.Sql, "", "", nil,
				cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
			prepareStmt.compiles.first = sentinel

			for range 2 {
				retComp, retPlan, retStmt, originSQL, _, err := initExecuteStmtParam(
					execCtx,
					ses,
					cw,
					protocol.execPlan(prepareStmt.Name),
					protocol.stmtName(prepareStmt.Name),
				)
				require.NoError(t, err)
				require.Nil(t, retComp)
				require.Same(t, sentinel, prepareStmt.compiles.first)
				require.NotNil(t, retPlan)
				require.NotNil(t, retStmt)
				require.True(t, siriusStatementSelected(originSQL, retStmt))
			}
		})
	}
}

func TestCompileStatementContextsPreserveCounterWithoutLeakingSelection(t *testing.T) {
	for _, test := range []struct {
		name          string
		sql           string
		separateChild bool
	}{
		{name: "selected", sql: "/*+ SIDECAR */ select 1", separateChild: true},
		{name: "unselected", sql: "select 1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			counter := new(perfcounter.CounterSet)
			requestCtx, compileCtx := compileStatementContexts(
				context.Background(), test.sql, &tree.Select{}, counter)

			attached, ok := compileCtx.Value(perfcounter.CompilePlanMarkKey{}).(*perfcounter.CounterSet)
			require.True(t, ok)
			require.Same(t, counter, attached)
			require.Equal(t, test.separateChild, requestCtx != compileCtx)
			perfcounter.Update(compileCtx, func(set *perfcounter.CounterSet) {
				set.FileService.S3.Get.Add(1)
			})
			require.Equal(t, int64(1), counter.FileService.S3.Get.Load())
		})
	}

	requestCtx, _ := compileStatementContexts(
		context.Background(), "/*+ SIDECAR */ select 1", &tree.Select{}, new(perfcounter.CounterSet))
	requestCtx, unselectedCompileCtx := compileStatementContexts(
		requestCtx, "select 2", &tree.Select{}, new(perfcounter.CounterSet))
	require.True(t, requestCtx == unselectedCompileCtx,
		"the selected statement's Sirius marker must not enter its sibling's request context")
}

func TestRebuildPreparePlanUsesPreparedRootSQL(t *testing.T) {
	const preparedSQL = "create view v as select 1"
	const executeSQL = "execute prepared_view"
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnvForSQL(t, 106, preparedSQL)
	defer prepareStmt.Close()
	prepareStmt.Name = "prepared_view"
	ses.SetSql(executeSQL)

	rebuilt, err := rebuildPreparePlan(execCtx, ses, prepareStmt, func(_ context.Context, _ FeSession, compilerCtx plan2.CompilerContext, stmt tree.Statement) (*plan2.Plan, error) {
		return plan2.BuildPlan(&preparedViewCompilerContext{CompilerContext: compilerCtx}, stmt, false, nil)
	})
	require.NoError(t, err)
	prepareStmt.PreparePlan = rebuilt
	requirePreparedViewRootSQL(t, prepareStmt, preparedSQL)
	require.Equal(t, executeSQL, ses.GetSql())
	require.Equal(t, executeSQL, ses.GetTxnCompileCtx().GetRootSql())
}

func TestRebuildPreparePlanUsesFreshCloneStatement(t *testing.T) {
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnv(t, 108)
	defer prepareStmt.Close()
	prepareStmt.PrepareStmt.Free()
	clone := &tree.CloneTable{}
	clone.SrcTable.ObjectName = "src"
	clone.CreateTable.Table.ObjectName = "dst"
	prepareStmt.PrepareStmt = clone
	prepareStmt.cloneSQL = preparedCloneSQL(clone, "prepare_db")
	prepareStmt.defaultDatabase = "prepare_db"

	buildCount := 0
	buildFn := func(
		_ context.Context,
		_ FeSession,
		_ plan2.CompilerContext,
		stmt tree.Statement,
	) (*plan2.Plan, error) {
		buildCount++
		inner := stmt.(*tree.PrepareStmt).Stmt.(*tree.CloneTable)
		require.Equal(t, tree.Identifier("prepare_db"), inner.SrcTable.SchemaName)
		require.Equal(t, tree.Identifier("prepare_db"), inner.CreateTable.Table.SchemaName)
		inner.SrcTable.SchemaName = "planner_mutation"
		inner.CreateTable.Table.SchemaName = "planner_mutation"
		return &plan2.Plan{}, nil
	}

	_, err := rebuildPreparePlan(execCtx, ses, prepareStmt, buildFn)
	require.NoError(t, err)
	_, err = rebuildPreparePlan(execCtx, ses, prepareStmt, buildFn)
	require.NoError(t, err)
	require.Equal(t, 2, buildCount)
	require.Empty(t, clone.SrcTable.SchemaName)
	require.Empty(t, clone.CreateTable.Table.SchemaName)
}

func TestModeMismatchRebuildsPreparedViewWithPreparedRootSQL(t *testing.T) {
	const preparedSQL = "create view v as select 1"
	const executeSQL = "execute prepared_view"
	ses, prepareStmt, _, execCtx := newPreparedExecuteEnvForSQL(t, 107, preparedSQL)
	defer prepareStmt.Close()
	ses.SetSql(executeSQL)
	execCtx.reqCtx = defines.AttachAccountId(execCtx.reqCtx, catalog.System_Account)
	require.NoError(t, ses.SetSessionSysVar(execCtx.reqCtx, "sql_mode", "MATRIXONE_NATIVE"))
	modeMismatch := prepareStmt.NativeMode != ses.sqlModeHasMatrixOneNative()
	require.True(t, modeMismatch)
	require.True(t, preparePlanNeedsRebuild(false, modeMismatch, false))
	require.True(t, preparePlanNeedsRebuild(false, false, true))

	rebuilt, err := rebuildPreparePlan(execCtx, ses, prepareStmt, func(_ context.Context, _ FeSession, compilerCtx plan2.CompilerContext, stmt tree.Statement) (*plan2.Plan, error) {
		return plan2.BuildPlan(&preparedViewCompilerContext{CompilerContext: compilerCtx}, stmt, false, nil)
	})
	require.NoError(t, err)
	prepareStmt.PreparePlan = rebuilt
	requirePreparedViewRootSQL(t, prepareStmt, preparedSQL)
	require.Equal(t, executeSQL, ses.GetSql())
	require.Equal(t, executeSQL, ses.GetTxnCompileCtx().GetRootSql())
}

func TestTxnComputationWrapperRunPanicStillReleases(t *testing.T) {
	var released bool
	mockComp := &mockCompile{
		runFunc: func(uint64) (*util2.RunResult, error) {
			panic("run panic")
		},
		getPlanFunc: func() *plan.Plan {
			return nil
		},
		releaseFunc: func() {
			released = true
		},
	}
	cwft := &TxnComputationWrapper{compile: mockComp}

	assert.PanicsWithValue(t, "run panic", func() {
		_, _ = cwft.Run(100)
	})
	assert.True(t, released)
	assert.Nil(t, cwft.compile)
}

func TestTxnComputationWrapperPreservesSchedulingTraceOnCompileError(t *testing.T) {
	const failureCategory = "candidate-discovery"
	stmt := &motrace.StatementInfo{
		RequestAt:     time.Now(),
		Status:        motrace.StatementStatusSuccess,
		StatementType: "Select",
		SqlSourceType: "external_sql",
	}
	assert.True(t, motrace.StatementInfoFilter(stmt))
	ses := &Session{}
	ses.SetTStmt(stmt)
	cwft := &TxnComputationWrapper{ses: ses}
	attempt := cwft.schedulingTrace.StartAttempt()
	cwft.schedulingTrace.RecordFailure(attempt, failureCategory, schedule.Worker{})

	cwft.recordSchedulingTraceOnCompileError(context.Background())
	if assert.NotNil(t, stmt.ExecPlan) {
		defer stmt.ExecPlan.Free()
		jsonBytes := stmt.ExecPlan.Marshal(context.Background())
		var payload struct {
			Scheduling schedule.Trace `json:"scheduling"`
		}
		assert.NoError(t, json.Unmarshal(jsonBytes, &payload))
		assert.Equal(t, failureCategory, payload.Scheduling.Attempts[0].Failures[0].Category)
		assert.Nil(t, payload.Scheduling.Attempts[0].Failures[0].Worker)
	}
	assert.True(t, stmt.ResponseAt.IsZero())
	assert.False(t, motrace.StatementInfoFilter(stmt))
}

func TestTxnComputationWrapperDoesNotPersistNormalLocalTraceOnCompileError(t *testing.T) {
	stmt := &motrace.StatementInfo{
		RequestAt:     time.Now(),
		Status:        motrace.StatementStatusSuccess,
		StatementType: "Select",
		SqlSourceType: "external_sql",
	}
	assert.True(t, motrace.StatementInfoFilter(stmt))
	ses := &Session{}
	ses.SetTStmt(stmt)
	cwft := &TxnComputationWrapper{ses: ses}
	attempt := cwft.schedulingTrace.StartAttempt()
	cwft.schedulingTrace.RecordQuery(attempt, schedule.QueryDecision{
		ExecKind:  schedule.QueryExecTP,
		CurrentCN: schedule.Worker{ID: "local"},
		Workers:   schedule.Workers{{ID: "local"}},
		Reason:    schedule.ReasonLocalExecType,
		CandidateResolution: schedule.CandidateResolution{
			DiscoverySource: schedule.CandidateSourceNotRequired,
			PoolResolution:  schedule.PoolResolutionNotRequired,
		},
		CurrentCNPolicy: schedule.CurrentCNAllowed,
		Satisfied:       true,
	})

	cwft.recordSchedulingTraceOnCompileError(context.Background())
	assert.Nil(t, stmt.ExecPlan)
	assert.True(t, motrace.StatementInfoFilter(stmt))
}

func TestInitExecuteStmtParamUsesBinaryMemberOfTypeAndFilter(t *testing.T) {
	const query = `select 1 where ? member of ('[0.10000000149011612]')`
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 118, query)
	defer prepareStmt.Close()

	setSessionAlloc("", NewLeakCheckAllocator())
	ioses, err := NewIOSession(&testConn{}, getPu(""), "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ioses.Close() })
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
	proto.SetSession(ses)
	require.NoError(t, proto.ParseExecuteData(
		execCtx.reqCtx, cw.proc, prepareStmt, buildFloat32ExecutePacket(float32(0.1)), 0))

	retComp, runtimePlan, stmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	if owned && stmt != nil {
		defer stmt.Free()
	}
	require.NoError(t, err)
	require.Nil(t, retComp)
	requireTypedParamOid(t, cw.proc, 0, types.T_float32)
	require.Equal(t, []int32{0}, prepareStmt.jsonComparisonParamPositions)

	var predicate *plan.Expr
	for _, node := range runtimePlan.GetQuery().Nodes {
		for _, candidate := range node.FilterList {
			if candidate.GetF() != nil &&
				candidate.GetF().Func.GetObjName() == "cast" {
				require.GreaterOrEqual(t, len(candidate.GetF().Args), 1)
				require.NotNil(t, candidate.GetF().Args[0].GetF())
				require.Equal(t, "member of", candidate.GetF().Args[0].GetF().Func.GetObjName())
				predicate = candidate
				break
			}
		}
		if predicate != nil {
			break
		}
	}
	require.NotNil(t, predicate, "prepared MEMBER OF must remain a production filter predicate")

	executor, err := colexec.NewExpressionExecutor(cw.proc, predicate)
	require.NoError(t, err)
	defer executor.Free()
	result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_bool, result.GetType().Oid)
	require.True(t, vector.GetFixedAtNoTypeCheck[bool](result, 0))
}

func findPreparedMemberOfExpr(expr *plan.Expr) *plan.Expr {
	if expr == nil {
		return nil
	}
	if fn := expr.GetF(); fn != nil {
		if fn.Func != nil && fn.Func.GetObjName() == "member of" {
			return expr
		}
		for _, arg := range fn.Args {
			if memberOf := findPreparedMemberOfExpr(arg); memberOf != nil {
				return memberOf
			}
		}
	}
	return nil
}

func evalPreparedMemberOf(t testing.TB, cw *TxnComputationWrapper, runtimePlan *plan.Plan) (int64, error) {
	t.Helper()
	if runtimePlan == nil || runtimePlan.GetQuery() == nil {
		return 0, fmt.Errorf("prepared MEMBER OF query plan is missing")
	}
	var memberOf *plan.Expr
	for _, node := range runtimePlan.GetQuery().Nodes {
		for _, root := range node.ProjectList {
			if memberOf = findPreparedMemberOfExpr(root); memberOf != nil {
				break
			}
		}
		if memberOf == nil {
			for _, root := range node.FilterList {
				if memberOf = findPreparedMemberOfExpr(root); memberOf != nil {
					break
				}
			}
		}
		if memberOf != nil {
			break
		}
	}
	if memberOf == nil {
		return 0, fmt.Errorf("prepared MEMBER OF expression is missing")
	}
	executor, err := colexec.NewExpressionExecutor(cw.proc, memberOf)
	if err != nil {
		return 0, err
	}
	defer executor.Free()
	result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return 0, err
	}
	if result.GetType().Oid != types.T_int64 {
		return 0, fmt.Errorf("prepared MEMBER OF result type is %s", result.GetType().Oid)
	}
	return vector.GetFixedAtNoTypeCheck[int64](result, 0), nil
}

func runPreparedMemberOfPacket(
	t testing.TB,
	ses *Session,
	prepareStmt *PrepareStmt,
	cw *TxnComputationWrapper,
	execCtx *ExecCtx,
	proto *MysqlProtocolImpl,
	packet []byte,
) (int64, error) {
	t.Helper()
	if err := proto.ParseExecuteData(execCtx.reqCtx, cw.proc, prepareStmt, packet, 0); err != nil {
		return 0, err
	}
	retComp, runtimePlan, stmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	if owned && stmt != nil {
		defer stmt.Free()
	}
	if err != nil {
		return 0, err
	}
	if retComp != nil {
		return 0, fmt.Errorf("unexpected runtime compile for prepared MEMBER OF")
	}
	return evalPreparedMemberOf(t, cw, runtimePlan)
}

func TestInitExecuteStmtParamRejectsNonTextMemberOfRHS(t *testing.T) {
	const wantErr = "Invalid data type for JSON data in argument 2 to function member of; a JSON string or JSON type is required."
	tests := []struct {
		name   string
		packet func(*MysqlProtocolImpl) []byte
		want   int64
	}{
		{
			name: "integer",
			packet: func(*MysqlProtocolImpl) []byte {
				return buildLongLongExecutePacket(1, false)
			},
		},
		{
			name: "float",
			packet: func(*MysqlProtocolImpl) []byte {
				return buildFloat32ExecutePacket(1)
			},
		},
		{
			name: "boolean",
			packet: func(*MysqlProtocolImpl) []byte {
				return buildTinyExecutePacket(1, false)
			},
		},
		{
			name: "text",
			packet: func(proto *MysqlProtocolImpl) []byte {
				return buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "[1]")
			},
			want: 1,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
				t, uint32(121+i), "select 1 where 1 member of (?)")
			defer prepareStmt.Close()

			setSessionAlloc("", NewLeakCheckAllocator())
			ioses, err := NewIOSession(&testConn{}, getPu(""), "")
			require.NoError(t, err)
			t.Cleanup(func() { _ = ioses.Close() })
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
			proto.SetSession(ses)

			got, err := runPreparedMemberOfPacket(
				t, ses, prepareStmt, cw, execCtx, proto, tt.packet(proto))
			require.Equal(t, []int32{0}, prepareStmt.jsonComparisonParamPositions)
			if tt.name == "text" {
				require.NoError(t, err)
				require.Equal(t, tt.want, got)
				return
			}
			require.EqualError(t, err, wantErr)
		})
	}
}

func TestInitExecuteStmtParamRebindsMemberOfRHSRuntimeDomain(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 125, "select 1 where 1 member of (?)")
	defer prepareStmt.Close()

	setSessionAlloc("", NewLeakCheckAllocator())
	ioses, err := NewIOSession(&testConn{}, getPu(""), "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ioses.Close() })
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
	proto.SetSession(ses)

	got, err := runPreparedMemberOfPacket(
		t, ses, prepareStmt, cw, execCtx, proto,
		buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "[1]"))
	require.NoError(t, err)
	require.Equal(t, int64(1), got)

	_, err = runPreparedMemberOfPacket(
		t, ses, prepareStmt, cw, execCtx, proto,
		buildLongLongExecutePacket(1, false))
	require.EqualError(t, err,
		"Invalid data type for JSON data in argument 2 to function member of; a JSON string or JSON type is required.")

	got, err = runPreparedMemberOfPacket(
		t, ses, prepareStmt, cw, execCtx, proto,
		buildStringExecutePacket(proto, defines.MYSQL_TYPE_VAR_STRING, "[1]"))
	require.NoError(t, err)
	require.Equal(t, int64(1), got)
}

func TestBinaryProtocolPrepareParamConcreteType(t *testing.T) {
	for _, test := range []struct {
		name       string
		mysqlType  defines.MysqlType
		isUnsigned bool
		want       types.T
		supported  bool
	}{
		{name: "signed tiny", mysqlType: defines.MYSQL_TYPE_TINY, want: types.T_int8, supported: true},
		{name: "unsigned tiny", mysqlType: defines.MYSQL_TYPE_TINY, isUnsigned: true, want: types.T_uint8, supported: true},
		{name: "signed bit", mysqlType: defines.MYSQL_TYPE_BIT, want: types.T_bit, supported: true},
		{name: "unsigned bit", mysqlType: defines.MYSQL_TYPE_BIT, isUnsigned: true, want: types.T_bit, supported: true},
		{name: "year", mysqlType: defines.MYSQL_TYPE_YEAR, want: types.T_year, supported: true},
		{name: "float", mysqlType: defines.MYSQL_TYPE_FLOAT, want: types.T_float32, supported: true},
		{name: "double", mysqlType: defines.MYSQL_TYPE_DOUBLE, want: types.T_float64, supported: true},
		{name: "decimal", mysqlType: defines.MYSQL_TYPE_NEWDECIMAL, want: types.T_decimal256, supported: true},
		{name: "text", mysqlType: defines.MYSQL_TYPE_VAR_STRING, want: types.T_text, supported: true},
		{name: "blob", mysqlType: defines.MYSQL_TYPE_BLOB, want: types.T_blob, supported: true},
		{name: "json", mysqlType: defines.MYSQL_TYPE_JSON, want: types.T_json, supported: true},
		{name: "date", mysqlType: defines.MYSQL_TYPE_DATE, want: types.T_date, supported: true},
		{name: "time", mysqlType: defines.MYSQL_TYPE_TIME, want: types.T_time, supported: true},
		{name: "datetime", mysqlType: defines.MYSQL_TYPE_DATETIME, want: types.T_datetime, supported: true},
		{name: "timestamp", mysqlType: defines.MYSQL_TYPE_TIMESTAMP, want: types.T_timestamp, supported: true},
		{name: "enum", mysqlType: defines.MYSQL_TYPE_ENUM, want: types.T_enum, supported: true},
		{name: "geometry", mysqlType: defines.MYSQL_TYPE_GEOMETRY, want: types.T_geometry, supported: true},
		{name: "uuid", mysqlType: defines.MYSQL_TYPE_UUID, want: types.T_uuid, supported: true},
		{name: "unknown", mysqlType: defines.MYSQL_TYPE_NULL, want: types.T_any},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, supported := binaryProtocolPrepareParamConcreteType(test.mysqlType, test.isUnsigned)
			require.Equal(t, test.want, got)
			require.Equal(t, test.supported, supported)
		})
	}
}

func TestBinaryProtocolPrepareParamTemporalDomains(t *testing.T) {
	for _, test := range []struct {
		name      string
		mysqlType defines.MysqlType
		value     string
		want      types.T
		wantScale int32
	}{
		{name: "date", mysqlType: defines.MYSQL_TYPE_DATE, value: "2024-01-02", want: types.T_date},
		{name: "time", mysqlType: defines.MYSQL_TYPE_TIME, value: "11:22:33", want: types.T_time},
		{name: "time microseconds", mysqlType: defines.MYSQL_TYPE_TIME, value: "11:22:33.500000", want: types.T_time, wantScale: 6},
		{name: "datetime", mysqlType: defines.MYSQL_TYPE_DATETIME, value: "2024-01-02 11:22:33", want: types.T_datetime},
		{name: "datetime microseconds", mysqlType: defines.MYSQL_TYPE_DATETIME, value: "2024-01-02 11:22:33.499999", want: types.T_datetime, wantScale: 6},
		{name: "timestamp", mysqlType: defines.MYSQL_TYPE_TIMESTAMP, value: "2024-01-02 11:22:33", want: types.T_timestamp},
		{name: "timestamp microseconds", mysqlType: defines.MYSQL_TYPE_TIMESTAMP, value: "2024-01-02 23:59:59.500000", want: types.T_timestamp, wantScale: 6},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtimeType, _, materialized, hasDirect, ok := binaryProtocolPrepareParamDomains(
				test.mysqlType, false, test.value)
			require.True(t, ok)
			require.Equal(t, test.want, runtimeType.Oid)
			require.Equal(t, test.wantScale, runtimeType.Scale)
			require.False(t, hasDirect)
			require.Empty(t, materialized)
		})
	}
}

func TestInitExecuteStmtParamRebindsBinaryStringPerExecution(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 126, "select ?")
	defer prepareStmt.Close()

	setSessionAlloc("", NewLeakCheckAllocator())
	ioses, err := NewIOSession(&testConn{}, getPu(""), "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ioses.Close() })
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
	proto.SetSession(ses)

	run := func(tp defines.MysqlType, payload string) {
		require.NoError(t, proto.ParseExecuteData(
			execCtx.reqCtx, cw.proc, prepareStmt,
			buildStringExecutePacket(proto, tp, payload), 0))
		_, _, stmt, _, owned, err := initExecuteStmtParam(
			execCtx, ses, cw, nil, prepareStmt.Name)
		if owned && stmt != nil {
			stmt.Free()
		}
		require.NoError(t, err)
	}

	// The binary-string bit is derived from each execution's wire type.
	run(defines.MYSQL_TYPE_BLOB, "blob-one")
	require.True(t, preparedParamValueIsBinaryString(cw, 0))

	run(defines.MYSQL_TYPE_VAR_STRING, "text")
	require.False(t, preparedParamValueIsBinaryString(cw, 0))

	run(defines.MYSQL_TYPE_BLOB, "blob-two")
	require.True(t, preparedParamValueIsBinaryString(cw, 0))
}

// preparedParamValueIsBinaryString reports whether the current execution's
// parameter i was bound as a binary string (derived from its COM_STMT wire type).
func preparedParamValueIsBinaryString(cw *TxnComputationWrapper, i int) bool {
	if i >= len(cw.paramVals) {
		return false
	}
	value, ok := plan2.AsParamValue(cw.paramVals[i])
	return ok && value.IsBinaryString
}

func TestInitExecuteStmtParamBinaryConstructorMemberOf(t *testing.T) {
	for i, tc := range []struct {
		name, query string
	}{
		{"binary", "select cast(? as binary(3)) member of (json_array(cast(x'000102' as binary(3))))"},
		{"varbinary", "select cast(? as varbinary(3)) member of (json_array(cast(x'000102' as varbinary(3))))"},
		{"binary_filter", "select 1 where cast(? as binary(3)) member of (json_array(cast(x'000102' as binary(3))))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, uint32(170+i), tc.query)
			defer prepared.Close()
			setSessionAlloc("", NewLeakCheckAllocator())
			ioses, err := NewIOSession(&testConn{}, getPu(""), "")
			require.NoError(t, err)
			t.Cleanup(func() { _ = ioses.Close() })
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
			proto.SetSession(ses)
			// Decode a real binary EXECUTE and use production execute-time
			// metadata preparation, rather than installing vector sidecars.
			// Rebinding the same prepared plan must not retain the first value.
			for _, input := range []struct {
				value string
				want  int64
			}{{string([]byte{0, 1, 2}), 1}, {string([]byte{0, 1, 3}), 0}, {string([]byte{0, 1, 2}), 1}} {
				got, err := runPreparedMemberOfPacket(t, ses, prepared, cw, execCtx, proto,
					buildStringExecutePacket(proto, defines.MYSQL_TYPE_BLOB, input.value))
				require.NoError(t, err)
				require.Equal(t, input.want, got)
			}
		})
	}
}

func TestInitExecuteStmtParamDirectBinaryConstructor(t *testing.T) {
	for _, constructor := range []string{"json_array(?)", "json_object('k', ?)", "json_set('{}', '$.k', ?)", "json_insert('{}', '$.k', ?)", "json_replace('{\"k\":0}', '$.k', ?)", "json_array_append('[]', '$', ?)", "json_array_insert('[0]', '$[0]', ?)"} {
		t.Run(constructor, func(t *testing.T) {
			for _, version := range []int64{defines.MORPCVersion51, defines.MORPCVersion52} {
				t.Run(fmt.Sprint(version), func(t *testing.T) {
					rt := moruntime.ServiceRuntime("")
					old, _ := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
					rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
					defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, old)
					ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 180, "select "+constructor)
					defer prepared.Close()
					setSessionAlloc("", NewLeakCheckAllocator())
					ioses, err := NewIOSession(&testConn{}, getPu(""), "")
					require.NoError(t, err)
					defer ioses.Close()
					proto := NewMysqlClientProtocol("", 0, ioses, 1024, getPu("").SV)
					proto.SetSession(ses)
					for _, input := range []struct {
						value string
						null  bool
					}{{value: "ab"}, {value: "cd"}, {null: true}, {value: "ab"}} {
						packet := buildStringExecutePacket(proto, defines.MYSQL_TYPE_BLOB, input.value)
						if input.null {
							packet = buildNullExecutePacket(defines.MYSQL_TYPE_BLOB)
						}
						require.NoError(t, proto.ParseExecuteData(execCtx.reqCtx, cw.proc, prepared, packet, 0))
						_, runtimePlan, stmt, _, owned, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepared.Name)
						if owned && stmt != nil {
							defer stmt.Free()
						}
						require.NoError(t, err)
						query := runtimePlan.GetQuery()
						expr := query.Nodes[query.Steps[len(query.Steps)-1]].ProjectList[0]
						executor, err := colexec.NewExpressionExecutor(cw.proc, expr)
						require.NoError(t, err)
						result, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
						if version == defines.MORPCVersion51 && !input.null {
							require.ErrorContains(t, err, "MORPC protocol version 52")
						} else {
							require.NoError(t, err)
							if constructor == "json_array_append('[]', '$', ?)" && input.null {
								require.True(t, result.IsNull(0), "ARRAY_APPEND keeps its SQL NULL value contract")
								executor.Free()
								prepared.clearBinaryParamState(cw.proc)
								continue
							}
							require.False(t, result.IsNull(0))
							want := "[\"base64:type252:YWI=\"]"
							if input.value == "cd" {
								want = "[\"base64:type252:Y2Q=\"]"
							}
							if input.null {
								want = "[null]"
							}
							if constructor == "json_array_insert('[0]', '$[0]', ?)" {
								want = want[:len(want)-1] + ", 0]"
							}
							if constructor != "json_array(?)" && constructor != "json_array_append('[]', '$', ?)" &&
								constructor != "json_array_insert('[0]', '$[0]', ?)" {
								want = "{\"k\": " + want[1:len(want)-1] + "}"
							}
							require.Equal(t, want, types.DecodeJson(result.GetBytesAt(0)).String())
						}
						executor.Free()
						// ExecRequest clears the binary parameter vector after each
						// COM_STMT_EXECUTE, including execution errors. Mirror that
						// production boundary before testing the next NULL rebind.
						prepared.clearBinaryParamState(cw.proc)
					}
				})
			}
		})
	}
}

func TestInitExecuteStmtParamKeepsConcreteTypeForMemberOf(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 117, "select ? member of ('[18446744073709551615]')")
	defer prepareStmt.Close()

	prepareStmt.jsonComparisonParamPositions = plan2.PreparedJSONComparisonParamPositions(
		prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan)
	require.Equal(t, []int32{0}, prepareStmt.jsonComparisonParamPositions)
	prepareStmt.jsonMemberOfParamPositions = plan2.PreparedJSONMemberOfParamPositions(
		prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan)
	require.Equal(t, []int32{0}, prepareStmt.jsonMemberOfParamPositions)
	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(
		prepareStmt.params, []byte("9223372036854775807"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_LONGLONG), 0}

	_, _, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	requireTypedParamOid(t, cw.proc, 0, types.T_int64)

	require.NoError(t, vector.SetStringAt(
		prepareStmt.params, 0, "16777216", cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_FLOAT), 0}
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	requireTypedParamOid(t, cw.proc, 0, types.T_float32)
}

func TestPreparedViewMetadataUdfRebuildsEveryExecute(t *testing.T) {
	udfPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{ViewMetadataDependsOnUdf: true}}}
	require.True(t, !planReuse(false, udfPlan, preparedLogicalPlan).reusable)
	ordinaryPlan := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{}}}
	require.False(t, !planReuse(false, ordinaryPlan, preparedLogicalPlan).reusable)
}

func TestPreparedTemporaryDDLRebuildsEveryExecute(t *testing.T) {
	for _, temporary := range []bool{false, true} {
		create := &plan.Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
			Definition: &plan.DataDefinition_CreateTable{CreateTable: &plan.CreateTable{Temporary: temporary}},
		}}}
		alter := &plan.Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
			Definition: &plan.DataDefinition_AlterTable{AlterTable: &plan.AlterTable{TableDef: &plan.TableDef{IsTemporary: temporary}}},
		}}}
		require.Equal(t, temporary, !planReuse(false, create, preparedLogicalPlan).reusable)
		require.Equal(t, temporary, !planReuse(false, alter, preparedLogicalPlan).reusable)
	}
}

func TestPreparedNullBlobRetainsBinaryProtocolType(t *testing.T) {
	_, prepareStmt, cw, _ := newPreparedExecuteEnvForSQL(t, 122, "select ?")
	defer prepareStmt.Close()

	params := vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	require.NoError(t, vector.AppendBytes(params, nil, true, cw.proc.Mp()))
	cw.proc.SetPrepareParamsWithIsBin(params, []bool{false})
	defer func() {
		cw.proc.SetPrepareParams(nil)
		params.Free(cw.proc.Mp())
	}()
	paramTypes := []byte{byte(defines.MYSQL_TYPE_BLOB), 0}

	values, err := preparedParamValues(cw.proc, nil, paramTypes, []types.StringConversionKind{types.StringConversionString})
	require.NoError(t, err)
	require.Equal(t, []any{plan2.ParamValue{
		IsBinaryString:      true, // derived from the BLOB wire type
		IsBinaryProtocol:    true,
		RuntimeType:         types.T_blob.ToType(),
		HasRuntimeType:      true,
		EnableNumericPrefix: true,
	}}, paramValuesOf(values))
	bindings, err := preparedExecutionBindings(context.Background(), values, paramTypes, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_blob, bindings[0].Type.Oid)
}

func TestInitExecuteStmtParamSpecializesDirectTypedNullBlob(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(t, 223, "select ?")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()
	require.Equal(t, []int32{0}, prepareStmt.directResultParamPositions)
	ordinaryPlan := prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan
	prepareStmt.compiles.first = compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())

	installNullBlob := func(setPacketType bool) {
		cw.proc.SetPrepareParams(nil)
		if prepareStmt.params != nil {
			prepareStmt.params.Free(cw.proc.Mp())
		}
		prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
		prepareStmt.paramsMP = cw.proc.Mp()
		require.NoError(t, vector.AppendBytes(prepareStmt.params, nil, true, cw.proc.Mp()))
		if setPacketType {
			prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_BLOB), 0}
		}
	}
	resultType := func(queryPlan *plan.Plan) plan.Type {
		query := queryPlan.GetQuery()
		return query.Nodes[query.Steps[len(query.Steps)-1]].ProjectList[0].Typ
	}

	installNullBlob(true)
	retComp, runtimePlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Nil(t, retComp)
	require.NotSame(t, ordinaryPlan, runtimePlan)
	require.Equal(t, int32(types.T_blob), resultType(runtimePlan).Id)

	runtimeCompile := compile.NewCompile(
		"", "", prepareStmt.Sql, "", "", nil,
		cw.proc, prepareStmt.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(runtimeCompile, nil))
	installNullBlob(false)
	retComp, reusedPlan, _, _, _, err := initExecuteStmtParam(execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	require.Same(t, runtimeCompile, retComp)
	require.Same(t, runtimePlan, reusedPlan)
	require.Equal(t, int32(types.T_blob), resultType(reusedPlan).Id)
}

func TestInitExecuteStmtParamSetsCOMStmtBinaryStringMetadata(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 120, "select char_length(?), char_length(?)")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(
		prepareStmt.params, []byte("\xe4\xbd\xa0"), false, cw.proc.Mp()))
	require.NoError(t, vector.AppendBytes(
		prepareStmt.params, []byte("\xe4\xbd\xa0"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{
		byte(defines.MYSQL_TYPE_BLOB), 0,
		byte(defines.MYSQL_TYPE_VAR_STRING), 0,
	}

	_, _, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned {
		executionStmt.Free()
	}
	require.True(t, preparedParamValueIsBinaryString(cw, 0))
	require.False(t, preparedParamValueIsBinaryString(cw, 1))
	require.Equal(t, types.StringSourceCOMStmt, cw.proc.GetPrepareParamsStringSource())
}

func TestInitExecuteStmtParamSpecializesCOMStmtBinaryFunction(t *testing.T) {
	ses, prepareStmt, cw, execCtx := newPreparedExecuteEnvForSQL(
		t, 121, "select left(?, 1) as binary_left")
	defer func() {
		cw.proc.SetPrepareParams(nil)
		prepareStmt.Close()
	}()

	prepareStmt.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
	prepareStmt.paramsMP = cw.proc.Mp()
	require.NoError(t, vector.AppendBytes(
		prepareStmt.params, []byte("\xe4\xbd\xa0"), false, cw.proc.Mp()))
	prepareStmt.ParamTypes = []byte{byte(defines.MYSQL_TYPE_BLOB), 0}

	_, runtimePlan, executionStmt, _, owned, err := initExecuteStmtParam(
		execCtx, ses, cw, nil, prepareStmt.Name)
	require.NoError(t, err)
	if owned {
		executionStmt.Free()
	}
	require.NotSame(t, prepareStmt.PreparePlan.GetDcl().GetPrepare().Plan, runtimePlan)
	root := runtimePlan.GetQuery().Nodes[runtimePlan.GetQuery().Steps[len(runtimePlan.GetQuery().Steps)-1]]
	require.Len(t, root.ProjectList, 1)
	require.Equal(t, int32(types.T_blob), root.ProjectList[0].Typ.Id)
	require.Equal(t, uint32(types.CharsetBinary), root.ProjectList[0].Typ.Charset)

	executor, err := colexec.NewExpressionExecutor(cw.proc, root.ProjectList[0])
	require.NoError(t, err)
	defer executor.Free()
	input := batch.NewWithSize(0)
	input.SetRowCount(1)
	value, err := executor.Eval(cw.proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.Equal(t, []byte{0xe4}, value.GetBytesAt(0))
	require.Equal(t, types.StringDomainBinary, types.StaticStringDomain(*value.GetType()))
}

func TestPreparedUserVariableStringDomainIsBoundPerStatement(t *testing.T) {
	for _, tc := range []struct {
		name   string
		typ    types.Type
		domain types.RuntimeStringDomain
		binary bool
	}{
		{"text", types.T_text.ToType(), types.RuntimeStringInherit, false},
		{"binary", types.T_blob.ToType(), types.RuntimeStringInherit, true},
		{"binary varchar", types.NewWithCharset(types.T_varchar, 8, 0, types.CharsetBinary), types.RuntimeStringInherit, true},
		{"text collation varchar", types.NewWithCharset(types.T_varchar, 8, 0, types.CharsetUTF8MB4Bin), types.RuntimeStringInherit, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, scratch, cw, execCtx := newPreparedExecuteEnv(t, 124)
			t.Cleanup(func() {
				cw.proc.SetPrepareParams(nil)
				scratch.Close()
				ses.Close()
			})
			assign := func(typ types.Type, domain types.RuntimeStringDomain, value any) {
				t.Helper()
				require.NoError(t, ses.setUserDefinedVarWithTypeAndReplayability(
					"bound_s", value, "", false,
					plan.Type{Id: int32(typ.Oid), Charset: uint32(typ.Charset)}, false, domain))
			}
			bind := func() *plan.Plan {
				t.Helper()
				stmt := tree.NewPrepareString("bound_variable", "select char_length(@bound_s), hex(left(@bound_s,1)), ord(@bound_s), @bound_s+0, "+
					"char_length(coalesce(@bound_s,NULL)), hex(left(case when @bound_s is null then null else @bound_s end,1)), "+
					"charset(@bound_s), collation(@bound_s), "+
					"hex(left(coalesce(case when @bound_s is null then null else @bound_s end,NULL),1)), "+
					"hex(left(if(@bound_s is null,NULL,@bound_s),1)), "+
					"hex(left(case when @bound_s is null then null else left(@bound_s,1) end,1)), "+
					"hex(left(nullif(@bound_s,''),1)), "+
					"hex(left(case when @bound_s is null then null else nullif(@bound_s,'') end,1))")
				defer stmt.Free()
				prepared, err := buildPlan(execCtx.reqCtx, ses, ses.txnCompileCtx, stmt)
				require.NoError(t, err)
				return prepared.GetDcl().GetPrepare().Plan
			}
			check := func(p *plan.Plan, staticType types.Type, binary, isNull bool) {
				t.Helper()
				q := p.GetQuery()
				projects := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList
				require.Len(t, projects, 13)
				for i, project := range projects {
					func() {
						executor, err := colexec.NewExpressionExecutor(cw.proc, project)
						require.NoError(t, err)
						defer executor.Free()
						value, err := executor.Eval(cw.proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
						require.NoError(t, err)
						isValue := i < 6 || i >= 8
						require.Equal(t, isNull && isValue, value.GetNulls().Contains(0), "project %d: %s", i, project.String())
						if isNull && isValue {
							return
						}
						switch i {
						case 0, 4:
							want := int64(1)
							if binary {
								want = 3
							}
							require.Equal(t, want, vector.GetFixedAtNoTypeCheck[int64](value, 0))
						case 1, 5, 8, 9, 10, 11, 12:
							want := "E4BDA0"
							if binary {
								want = "E4"
							}
							require.Equal(t, want, value.GetStringAt(0), "project %d: %s", i, project.String())
						case 2:
							want := int64(0xe4bda0)
							if binary {
								want = 0xe4
							}
							require.Equal(t, want, vector.GetFixedAtNoTypeCheck[int64](value, 0))
						case 3:
							require.Equal(t, float64(0), vector.GetFixedAtNoTypeCheck[float64](value, 0))
						case 6, 7:
							want := "binary"
							if types.StaticStringDomain(staticType) == types.StringDomainText {
								want = "utf8mb4"
								if i == 7 {
									want = "utf8mb4_general_ci"
									if staticType.Charset == types.CharsetUTF8MB4Bin {
										want = "utf8mb4_bin"
									}
								}
							}
							require.Equal(t, want, value.GetStringAt(0))
						}
					}()
				}
			}

			assign(tc.typ, tc.domain, "你")
			first := bind()
			original := first.String()
			check(first, tc.typ, tc.binary, false)
			opposite := types.T_blob.ToType()
			if tc.binary {
				opposite = types.T_text.ToType()
			}
			assign(opposite, types.RuntimeStringInherit, "你")
			check(first, tc.typ, tc.binary, false)
			second := bind()
			check(second, opposite, !tc.binary, false)
			check(first, tc.typ, tc.binary, false)
			require.Equal(t, original, first.String())
			current, err := ses.GetUserDefinedVar("bound_s")
			require.NoError(t, err)
			require.Equal(t, int32(opposite.Oid), current.Type.Id)
			require.Equal(t, uint32(opposite.Charset), current.Type.Charset)
			require.Equal(t, types.RuntimeStringInherit, current.RuntimeStringDomain)
			assign(opposite, types.RuntimeStringInherit, nil)
			check(first, tc.typ, tc.binary, true)
			check(second, opposite, !tc.binary, true)
			assign(tc.typ, tc.domain, "你")
			check(first, tc.typ, tc.binary, false)
			check(second, opposite, !tc.binary, false)
		})
	}
}

func TestPreparedBinaryIntegerCastDiagnosticProofBoundary(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		name      string
		value     string
		mysqlType defines.MysqlType
		unsigned  bool
		target    types.T
		null      bool
		longData  bool
		binary    bool
		want      bool
	}{
		{"short max", "32767", defines.MYSQL_TYPE_SHORT, false, types.T_int16, false, false, true, true},
		{"short min widening", "-32768", defines.MYSQL_TYPE_SHORT, false, types.T_int32, false, false, true, true},
		{"long min widening", "-2147483648", defines.MYSQL_TYPE_LONG, false, types.T_int64, false, false, true, true},
		{"long max", "2147483647", defines.MYSQL_TYPE_LONG, false, types.T_int32, false, false, true, true},
		{"unsigned long widening", "4294967295", defines.MYSQL_TYPE_LONG, true, types.T_uint64, false, false, true, true},
		{"unsigned long long max", "18446744073709551615", defines.MYSQL_TYPE_LONGLONG, true, types.T_uint64, false, false, true, true},
		{"sign mismatch", "1", defines.MYSQL_TYPE_LONG, false, types.T_uint32, false, false, true, false},
		{"narrowing", "1", defines.MYSQL_TYPE_LONG, false, types.T_int16, false, false, true, true},
		{"narrow min", "-2147483648", defines.MYSQL_TYPE_LONGLONG, false, types.T_int32, false, false, true, true},
		{"narrow max", "2147483647", defines.MYSQL_TYPE_LONGLONG, false, types.T_int32, false, false, true, true},
		{"narrow underflow", "-2147483649", defines.MYSQL_TYPE_LONGLONG, false, types.T_int32, false, false, true, false},
		{"narrow overflow", "2147483648", defines.MYSQL_TYPE_LONGLONG, false, types.T_int32, false, false, true, false},
		{"narrow invalid bytes", "invalid", defines.MYSQL_TYPE_LONGLONG, false, types.T_int32, false, false, true, false},
		{"narrow NULL", "", defines.MYSQL_TYPE_LONGLONG, false, types.T_int32, true, false, true, true},
		{"narrow long data", "1", defines.MYSQL_TYPE_LONGLONG, false, types.T_int32, false, true, true, false},
		{"unsigned narrow stays probed", "1", defines.MYSQL_TYPE_LONGLONG, true, types.T_uint32, false, false, true, false},
		{"tiny bool heuristic", "1", defines.MYSQL_TYPE_TINY, false, types.T_int32, false, false, true, false},
		{"long data", "1", defines.MYSQL_TYPE_LONG, false, types.T_int32, false, true, true, false},
		{"sql prepare", "1", defines.MYSQL_TYPE_LONG, false, types.T_int32, false, false, false, false},
		{"null", "", defines.MYSQL_TYPE_LONG, false, types.T_int32, true, false, true, true},
		{"null unknown packet source", "", defines.MYSQL_TYPE_VAR_STRING, false, types.T_int32, true, false, true, false},
		{"null noninteger target", "", defines.MYSQL_TYPE_LONG, false, types.T_date, true, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			param := &plan.Expr{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
			target := &plan.Expr{Typ: plan.Type{Id: int32(tc.target)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
			cast, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{param, target})
			require.NoError(t, err)
			params := vector.NewVec(types.T_text.ToType(), proc.Mp())
			require.NoError(t, vector.AppendBytes(params, []byte(tc.value), tc.null, proc.Mp()))
			defer params.Free(proc.Mp())
			flag := byte(0)
			if tc.unsigned {
				flag = 0x80
			}
			prepared := &PrepareStmt{params: params, paramsMP: proc.Mp(), ParamTypes: []byte{byte(tc.mysqlType), flag}}
			if tc.longData {
				prepared.getFromSendLongData = map[int]struct{}{0: {}}
			}
			require.Equal(t, tc.want, preparedBinaryIntegerCastDiagnosticFree(prepared, cast, tc.binary))
			if tc.mysqlType == defines.MYSQL_TYPE_LONGLONG && !tc.unsigned && tc.target == types.T_int32 {
				// This is the actual signed admission shape: a semantic BIGINT
				// marker cast to INT, not just the text transport conversion.
				param.Typ.Id = int32(types.T_int64)
				typed, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{param, target})
				require.NoError(t, err)
				require.Equal(t, tc.want, preparedBinaryIntegerCastDiagnosticFree(prepared, typed, tc.binary))
				typed.GetF().SyntaxExplicitCast = true
				require.False(t, preparedBinaryIntegerCastDiagnosticFree(prepared, typed, tc.binary))
				// Certifying the outer INT must never hide an inner TINYINT
				// conversion: its smaller source domain remains independently probed.
				param.Typ.Id = int32(types.T_int8)
				inner, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{param, target})
				require.NoError(t, err)
				require.False(t, preparedBinaryIntegerCastDiagnosticFree(prepared, inner, tc.binary))
			}
		})
	}
}

func TestPreparedBinaryIntegerSerialDiagnosticProofBoundary(t *testing.T) {
	proc := testutil.NewProcess(t)
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("1"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(params, []byte("2"), false, proc.Mp()))
	t.Cleanup(func() { params.Free(proc.Mp()) })
	prepared := &PrepareStmt{
		params:   params,
		paramsMP: proc.Mp(),
		ParamTypes: []byte{
			byte(defines.MYSQL_TYPE_LONG), 0,
			byte(defines.MYSQL_TYPE_LONG), 0,
		},
	}
	castAt := func(position int32, targetType types.T) *plan.Expr {
		param := &plan.Expr{Typ: plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: position}}}
		target := &plan.Expr{Typ: plan.Type{Id: int32(targetType)},
			Expr: &plan.Expr_T{T: &plan.TargetType{}}}
		cast, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{param, target})
		require.NoError(t, err)
		return cast
	}
	for _, name := range []string{"serial", "serial_full"} {
		t.Run(name, func(t *testing.T) {
			first, second := castAt(0, types.T_int32), castAt(1, types.T_int32)
			serial, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), name, []*plan.Expr{first, second})
			require.NoError(t, err)
			check := func(want bool) {
				require.Equal(t, want, preparedBinaryIntegerCastDiagnosticFree(prepared, serial, true))
			}
			check(true)
			require.NoError(t, vector.SetStringAt(params, 1, "invalid", proc.Mp()))
			prepared.ParamTypes[2] = byte(defines.MYSQL_TYPE_VAR_STRING)
			check(false)
			prepared.ParamTypes[2] = byte(defines.MYSQL_TYPE_LONG)
			require.NoError(t, vector.SetStringAt(params, 1, "2", proc.Mp()))
			prepared.getFromSendLongData = map[int]struct{}{1: {}}
			check(false)
			prepared.getFromSendLongData = nil
			params.GetNulls().Add(1)
			check(true)
			serial.GetF().Args[1] = castAt(1, types.T_date)
			check(false)
			serial.GetF().Args[1] = second
			prepared.ParamTypes[2] = byte(defines.MYSQL_TYPE_VAR_STRING)
			check(false)
			prepared.ParamTypes[2] = byte(defines.MYSQL_TYPE_LONG)
			params.GetNulls().Del(1)
			check(true)
			prepared.ParamTypes[3] = 0x80
			check(false)
			prepared.ParamTypes[3] = 0
			serial.GetF().Args[0].GetF().SyntaxExplicitCast = true
			check(false)
			serial.GetF().Args[0] = first.GetF().Args[0]
			check(false)
			serial.GetF().Args[0] = castAt(0, types.T_int16)
			check(true)
			serial.GetF().Args[0] = first
			serial.GetF().Args[0].GetF().SyntaxExplicitCast = false
			check(true)
		})
	}
}

func TestPreparedCompositeIntegerDiagnosticProofUsesDecodedBinaryBinding(t *testing.T) {
	const query = "select ?, ?"
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 29432, query)
	proto, _, scratch := newBinaryPrepareProtocolTestCase(t, query)
	t.Cleanup(func() {
		cw.proc.SetPrepareParams(nil)
		prepared.Close()
		scratch.Close()
	})
	castAt := func(position int32) *plan.Expr {
		param := &plan.Expr{Typ: plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: position}}}
		target := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)},
			Expr: &plan.Expr_T{T: &plan.TargetType{}}}
		cast, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{param, target})
		require.NoError(t, err)
		return cast
	}
	serial, err := plan2.BindFuncExprImplByPlanExpr(
		context.Background(), "serial", []*plan.Expr{castAt(0), castAt(1)})
	require.NoError(t, err)

	packet := func(secondType defines.MysqlType, secondValue uint32, textValue string, isNull bool) []byte {
		data := make([]byte, 11+4+9+len(textValue))
		copy(data, []byte{
			0, 1, 0, 0, 0, // cursor and iteration count
			0, 1, // NULL bitmap and fresh parameter types
			byte(defines.MYSQL_TYPE_LONG), 0, byte(secondType), 0,
		})
		if isNull {
			data[5] = 0x02
		}
		binary.LittleEndian.PutUint32(data[11:15], 1)
		pos := 15
		if !isNull {
			if secondType == defines.MYSQL_TYPE_LONG {
				binary.LittleEndian.PutUint32(data[pos:pos+4], secondValue)
				pos += 4
			} else {
				pos = proto.writeStringLenEnc(data, pos, textValue)
			}
		}
		return data[:pos]
	}
	for _, tc := range []struct {
		name       string
		packet     []byte
		wantProof  bool
		wantProbe  bool
		wantSecond string
	}{
		{"safe first", packet(defines.MYSQL_TYPE_LONG, 2, "", false), true, true, "2"},
		{"text warning", packet(defines.MYSQL_TYPE_VAR_STRING, 0, "invalid", false), false, false, "invalid"},
		{"unknown NULL", packet(defines.MYSQL_TYPE_NULL, 0, "", true), false, true, ""},
		{"safe after fallback", packet(defines.MYSQL_TYPE_LONG, 3, "", false), true, true, "3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, proto.ParseExecuteData(execCtx.reqCtx, cw.proc, prepared, tc.packet, 0))
			defer prepared.clearBinaryParamState(cw.proc)
			require.Equal(t, tc.wantSecond, prepared.params.GetStringAt(1))
			_, executionPlan, stmt, _, owned, err := initExecuteStmtParam(
				execCtx, ses, cw, nil, prepared.Name)
			if owned && stmt != nil {
				defer stmt.Free()
			}
			require.NoError(t, err)
			require.NotNil(t, executionPlan)
			require.Equal(t, tc.wantProof,
				preparedBinaryIntegerCastDiagnosticFree(prepared, serial, true))
			free, err := plan2.ProbePreparedDiagnosticCandidatesWithProof(
				cw.proc, []*plan.Expr{serial},
				func(expr *plan.Expr) bool {
					return preparedBinaryIntegerCastDiagnosticFree(prepared, expr, true)
				})
			require.NoError(t, err)
			require.Equal(t, tc.wantProbe, free)
		})
	}
}

type preparedStatsTestCompiler struct {
	*preparedTestCompiler
	stats *pbstats.StatsInfo
	err   error
	table *plan.TableDef
}

func (c *preparedStatsTestCompiler) StatsWithTableDef(_ *plan.ObjectRef, _ *plan.TableDef, _ *plan.Snapshot) (*pbstats.StatsInfo, error) {
	return c.stats, c.err
}

func (c *preparedStatsTestCompiler) Resolve(dbName, tableName string, snapshot *plan2.Snapshot, borrowOutput *plan2.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	obj, table, err := c.CompilerContext.Resolve(dbName, tableName, snapshot, nil)
	if err == nil && c.table != nil && tableName == c.table.Name {
		table = plan2.DeepCopyTableDef(c.table, true)
	}
	return obj, table, err
}

func TestPreparedStatsAdmissionPreservesStableCompileAndRejectsError(t *testing.T) {
	base := plan2.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
	ctx := &preparedStatsTestCompiler{preparedTestCompiler: &preparedTestCompiler{CompilerContext: base, proc: base.GetProcess()},
		stats: &pbstats.StatsInfo{TableCnt: 5}}
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(t, 225, "select n_nationkey from nation", ctx)
	defer prepared.Close()
	ctx.proc = cw.proc
	sentinel := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
	prepared.compiles.first = sentinel
	for range 2 {
		ret, _, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, base.Resolve, ctx)
		if owned && stmt != nil {
			stmt.Free()
		}
		require.NoError(t, err)
		require.Same(t, sentinel, ret, "stable transient counts reuse the existing compile generation")
		require.True(t, cw.planGenerationReused)
	}
	ctx.err = fmt.Errorf("statistics admission failed")
	_, _, _, _, _, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, base.Resolve, ctx)
	require.ErrorIs(t, err, ctx.err)
	require.True(t, prepared.needsRebuild, "a rejected generation must not be admitted on a later execute")
	require.Same(t, sentinel, prepared.compiles.first, "existing rebuild/Close owns exactly-once compile cleanup")
}

// Replace storage observations only; admission, binding and rebuild use their
// real frontend owners. The fixtures are sequential and restore the global PU.
func installStatsAdmissionStorage(t testing.TB, ses *Session, table *plan.TableDef, stats func() *pbstats.StatsInfo) {
	t.Helper()
	ctrl := gomock.NewController(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Nodes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(engine.Nodes{{Id: "stats-cn", Addr: "stats-cn:6001", Mcpu: 1}}, nil).AnyTimes()
	db := mock_frontend.NewMockDatabase(ctrl)
	relation := mock_frontend.NewMockRelation(ctrl)
	eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(db, nil).AnyTimes()
	db.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(relation, nil).AnyTimes()
	db.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
	relation.EXPECT().GetTableDef(gomock.Any()).Return(table).AnyTimes()
	relation.EXPECT().GetTableID(gomock.Any()).Return(table.TblId).AnyTimes()
	relation.EXPECT().Stats(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, bool) (*pbstats.StatsInfo, error) { return stats(), nil }).AnyTimes()
	ses.txnHandler.storage = eng
	oldEngine := getPu("").StorageEngine
	getPu("").StorageEngine = eng
	t.Cleanup(func() { getPu("").StorageEngine = oldEngine })
}

// A successful publication can change NDV without changing the scan count.
// Keep the real PREPARE, admission and rebuild owners and control only storage.
func TestPreparedStatsPublicationAtSameCardinality(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		binary    bool
	}{
		{"sql", "select n_name from nation", false},
		{"binary_specialization", "select n_name, bit_count(?) from nation where n_nationkey > ?", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses, existing, cw, ec := newPreparedExecuteEnvForSQL(t, 231, "select 1")
			defer existing.Close()
			compiler := ses.GetTxnCompileCtx()
			defer compiler.Close()
			compiler.SetDatabase("tpch")
			base := plan2.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
			_, table, err := base.Resolve("tpch", "nation", nil, nil)
			require.NoError(t, err)
			observation := func(ndv float64) *pbstats.StatsInfo {
				stats := plan2.NewStatsInfo()
				stats.TableCnt, stats.BlockNumber, stats.AccurateObjectNumber = 128, 1, 1
				stats.NdvMap["n_nationkey"] = ndv
				return stats
			}
			stats := observation(4)
			installStatsAdmissionStorage(t, ses, table, func() *pbstats.StatsInfo { return stats })
			writer := &Session{}
			isolateOptimizerStatsTest(t, ses, writer)
			setPu(ses.GetService(), getPu(""))
			ec.input.isBinaryProtExecute = tc.binary
			prepare := tree.NewPrepareString("stats_test", tc.sql)
			defer prepare.Free()
			prepared, err := handlePrepareString(ses, ec, prepare)
			require.NoError(t, err)
			defer prepared.Close()
			var execute *plan.Execute
			if tc.binary {
				prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
				prepared.paramsMP = cw.proc.Mp()
				// A numeric bind makes later "64" mean the number 64 (one set
				// bit), not the two bytes 0x36 0x34 (seven set bits).
				require.NoError(t, vector.AppendBytes(prepared.params, []byte("64"), false, cw.proc.Mp()))
				require.NoError(t, vector.AppendBytes(prepared.params, []byte("1"), false, cw.proc.Mp()))
				prepared.ParamTypes = []byte{byte(defines.MYSQL_TYPE_TINY), 0, byte(defines.MYSQL_TYPE_LONG), 0}
			} else {
				execute = &plan.Execute{Name: prepared.Name}
			}
			run := func(reuse bool) *plan.Plan {
				t.Helper()
				ret, p, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(
					ec, ses, ses, cw, execute, prepared.Name, base.Resolve, compiler)
				if owned && stmt != nil {
					stmt.Free()
				}
				require.NoError(t, err)
				require.Equal(t, reuse, cw.planGenerationReused)
				if tc.binary {
					q := p.GetQuery()
					expr := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList[1]
					value, free, err := colexec.GetReadonlyResultFromExpression(cw.proc, expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
					require.NoError(t, err)
					defer free()
					require.Equal(t, uint64(1), vector.GetFixedAtNoTypeCheck[uint64](value, 0),
						"reoptimization must preserve BIT_COUNT's numeric binding")
				}
				if tc.binary && ret == nil {
					c := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
					if !cw.completeRuntimeCacheCandidate(c, nil) {
						c.Release()
						t.Fatal("expected a reusable specialization")
					}
				}
				return p
			}
			if tc.binary {
				defer cw.releaseRuntimeCacheRetiredCompiles()
				run(true)
				prepared.ParamTypes[0] = byte(defines.MYSQL_TYPE_VAR_STRING)
			}
			first := run(true)
			key := ses.optimizerStatsKey(table.TblId)
			advanceOptimizerStatsVersion(ses.GetService(), optimizerStatsTableKey{tableID: key.tableID + 1})
			advanceOptimizerStatsVersion(ses.GetService(), optimizerStatsTableKey{accountID: key.accountID + 1, tableID: key.tableID})
			require.Same(t, first, run(true))
			publish := func(fresh *pbstats.StatsInfo, failure error) error {
				return publishCollectedAnalyzeStats(writer, ec.reqCtx,
					pbstats.StatsInfoKey{AccId: key.accountID, TableID: key.tableID}, table.Version, fresh,
					analyzedStatsPublisherFunc(func(context.Context, pbstats.StatsInfoKey, uint32, *pbstats.StatsInfo) (*pbstats.StatsInfo, error) {
						if failure != nil {
							return nil, failure
						}
						stats = fresh
						return fresh, nil
					}))
			}
			require.ErrorIs(t, publish(observation(128), context.Canceled), context.Canceled)
			require.Same(t, first, run(true))
			for _, ndv := range []float64{128, 4} {
				require.NoError(t, publish(observation(ndv), nil))
				fresh := run(false)
				require.NotSame(t, first, fresh)
				require.Same(t, fresh, run(true))
				first = fresh
			}
		})
	}
}

func TestPreparedStatsGrowthRebuildsExecutionStrategy(t *testing.T) {
	base := plan2.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
	ctx := &preparedStatsTestCompiler{preparedTestCompiler: &preparedTestCompiler{CompilerContext: base, proc: base.GetProcess()}, stats: &pbstats.StatsInfo{TableCnt: 5, BlockNumber: 1}}
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(t, 227, "select n_name from nation", ctx)
	defer prepared.Close()
	ctx.proc = cw.proc
	prepared.defaultDatabase = "tpch"
	original := prepared.PreparePlan.GetDcl().GetPrepare().Plan
	require.Equal(t, plan2.ExecTypeTP, plan2.GetExecType(original.GetQuery(), false, true))
	sentinel := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
	prepared.compiles.first = sentinel
	// Keep the real session compiler/rebuild owner, replacing only storage
	// observations so the distribution threshold needs no large physical data.
	_, table, err := base.Resolve("tpch", "nation", nil, nil)
	require.NoError(t, err)
	installStatsAdmissionStorage(t, ses, table, func() *pbstats.StatsInfo { return ctx.stats })
	defer ses.GetTxnCompileCtx().Close()
	for _, node := range original.GetQuery().Nodes {
		if node.NodeType == plan.Node_TABLE_SCAN {
			node.Stats.TableCnt = 128
		}
	}
	// A material change installs a new baseline. Rolling back by the same
	// factor must replan from that new generation rather than slide the old one.
	for _, rows := range []float64{256, 128} {
		ctx.stats = &pbstats.StatsInfo{TableCnt: rows, BlockNumber: 1, AccurateObjectNumber: 1}
		_, fresh, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, base.Resolve, ctx)
		if owned && stmt != nil {
			stmt.Free()
		}
		require.NoError(t, err)
		require.False(t, cw.planGenerationReused)
		require.NotSame(t, original, fresh)
		for _, node := range fresh.GetQuery().Nodes {
			if node.NodeType == plan.Node_TABLE_SCAN {
				require.Equal(t, rows, node.Stats.TableCnt)
			}
		}
		original = fresh
	}
	ctx.stats = &pbstats.StatsInfo{TableCnt: 1e9, BlockNumber: 1e6, AccurateObjectNumber: 1}
	ret, fresh, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, base.Resolve, ctx)
	if owned && stmt != nil {
		stmt.Free()
	}
	require.NoError(t, err)
	require.Nil(t, ret, "the old compiled strategy cannot survive growth")
	require.False(t, cw.planGenerationReused)
	require.NotSame(t, original, fresh)
	require.Equal(t, plan2.ExecTypeAP_MULTICN, plan2.GetExecType(fresh.GetQuery(), false, true))
	require.Same(t, fresh, prepared.PreparePlan.GetDcl().GetPrepare().Plan)
}

// Assert the installed generation, not a process-wide planning metric: other
// sessions and background tasks may plan while this statement is executing.
func TestPreparedGenerationSurvivesSmallStatsDrift(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		params    int
	}{
		{"single", "update nation set n_regionkey=n_regionkey+1 where n_nationkey=?", 1},
		{"locking_read", "select n_name from nation where n_nationkey=? for update", 1},
		{"point_delete", "delete from nation where n_nationkey=?", 1},
		{"range_read", "select n_name from nation where n_nationkey>?", 1},
		{"range_aggregate", "select sum(n_regionkey) from nation where n_nationkey>?", 1},
		{"range_update", "update nation set n_regionkey=n_regionkey+1 where n_nationkey>?", 1},
		{"ordered_range", "select n_nationkey from nation where n_nationkey>? order by n_nationkey", 1},
		{"connected_join", "select n_name from nation join region on n_regionkey=r_regionkey where n_nationkey=?", 1},
		{"insert", "insert into nation(n_nationkey,n_name,n_regionkey,n_comment) values(?,'a',1,'')", 1},
		{"composite", "update partsupp set ps_availqty=ps_availqty+1 where ps_partkey=? and ps_suppkey=?", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := plan2.NewMockCompilerContext(true, testutil.NewPlanProcess(t))
			ctx := &preparedStatsTestCompiler{preparedTestCompiler: &preparedTestCompiler{CompilerContext: base, proc: base.GetProcess()}, stats: &pbstats.StatsInfo{TableCnt: 128}}
			if tc.params == 2 {
				_, table, err := base.Resolve("tpch", "partsupp", nil, nil)
				require.NoError(t, err)
				hidden := plan2.MakeHiddenColDefByName(catalog.CPrimaryKeyColName)
				table.Pkey = &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"ps_partkey", "ps_suppkey"}, CompPkeyCol: hidden}
				table.ClusterBy = nil
				rowID := table.Cols[len(table.Cols)-1]
				table.Cols[len(table.Cols)-1] = hidden
				table.Cols = append(table.Cols, rowID)
				table.Name2ColIndex = make(map[string]int32)
				for i, col := range table.Cols {
					table.Name2ColIndex[col.Name] = int32(i)
				}
				ctx.table = table
			}
			ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQLWithCompilerContext(t, 228, tc.sql, ctx)
			defer prepared.Close()
			ctx.proc = cw.proc
			defer ses.GetTxnCompileCtx().Close()
			prepared.defaultDatabase = "tpch"
			tableName := "nation"
			if tc.params == 2 {
				tableName = "partsupp"
			}
			_, table, err := ctx.Resolve("tpch", tableName, nil, nil)
			require.NoError(t, err)
			installStatsAdmissionStorage(t, ses, table, func() *pbstats.StatsInfo { return ctx.stats })
			for _, node := range prepared.PreparePlan.GetDcl().GetPrepare().Plan.GetQuery().Nodes {
				if node.NodeType == plan.Node_TABLE_SCAN {
					node.Stats.TableCnt = 128
				}
			}
			bind := func(value int) {
				t.Helper()
				cw.proc.SetPrepareParams(nil)
				if prepared.params != nil {
					prepared.params.Free(cw.proc.Mp())
				}
				prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
				prepared.paramsMP = cw.proc.Mp()
				prepared.ParamTypes = nil
				for i := 0; i < tc.params; i++ {
					v := 1
					if i == 0 {
						v = value
					}
					require.NoError(t, vector.AppendBytes(prepared.params, []byte(fmt.Sprintf("%d", v)), false, cw.proc.Mp()))
					prepared.ParamTypes = append(prepared.ParamTypes, byte(defines.MYSQL_TYPE_LONG), 0)
				}
			}
			bind(1)
			ret, runtimePlan, _, _, _, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, ctx.Resolve, ctx)
			require.NoError(t, err)
			require.Nil(t, ret)
			for _, node := range runtimePlan.GetQuery().Nodes {
				if node.NodeType == plan.Node_TABLE_SCAN {
					node.Stats.TableCnt = 128
				}
			}
			sentinel := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
			require.True(t, cw.completeRuntimeCacheCandidate(sentinel, nil))
			// PREPARE and first specialization can capture different estimates.
			// Admission must compare with the installed runtime generation.
			for _, node := range prepared.PreparePlan.GetDcl().GetPrepare().Plan.GetQuery().Nodes {
				if node.NodeType == plan.Node_TABLE_SCAN {
					node.Stats.TableCnt = 1
				}
			}
			for i := 2; i <= 21; i++ {
				ctx.stats.TableCnt = float64(127 + i)
				bind(i)
				ret, reused, _, _, _, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, ctx.Resolve, ctx)
				require.NoError(t, err)
				require.Same(t, sentinel, ret)
				require.Same(t, runtimePlan, reused)
				require.Same(t, runtimePlan, prepared.runtime.plan)
				require.True(t, cw.planGenerationReused)
				require.Nil(t, cw.pendingRuntime.owner, "reuse must not stage a replacement")
			}
			ctx.stats.TableCnt = 128 // rollback returns to the original observation
			bind(1)
			ret, reused, _, _, _, err := initExecuteStmtParamWithResolverInSession(execCtx, ses, ses, cw, nil, prepared.Name, ctx.Resolve, ctx)
			require.NoError(t, err)
			require.Same(t, sentinel, ret)
			require.Same(t, runtimePlan, reused)
		})
	}
}

// Benchmark the real admission/binding/rebuild owner under small observation
// drift. Storage is controlled; SQL execution and network time are excluded.
func BenchmarkPreparedStatsDrift(b *testing.B) {
	for _, tc := range []struct{ name, sql string }{
		{"locking_read", "select n_name from nation where n_nationkey=? for update"},
		{"point_delete", "delete from nation where n_nationkey=?"},
		{"range_read", "select n_name from nation where n_nationkey>?"},
		{"range_aggregate", "select sum(n_regionkey) from nation where n_nationkey>?"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			base := plan2.NewMockCompilerContext(true, testutil.NewPlanProcess(b))
			ctx := &preparedStatsTestCompiler{preparedTestCompiler: &preparedTestCompiler{CompilerContext: base, proc: base.GetProcess()}, stats: &pbstats.StatsInfo{TableCnt: 128}}
			ses, prepared, cw, ec := newPreparedExecuteEnvForSQLWithCompilerContext(b, 230, tc.sql, ctx)
			defer prepared.Close()
			defer ses.GetTxnCompileCtx().Close()
			ctx.proc = cw.proc
			prepared.defaultDatabase = "tpch"
			_, table, err := base.Resolve("tpch", "nation", nil, nil)
			require.NoError(b, err)
			installStatsAdmissionStorage(b, ses, table, func() *pbstats.StatsInfo { return ctx.stats })
			prepared.params = vector.NewVec(types.T_text.ToType(), cw.proc.Mp())
			prepared.paramsMP = cw.proc.Mp()
			require.NoError(b, vector.AppendBytes(prepared.params, []byte("1"), false, cw.proc.Mp()))
			prepared.ParamTypes = []byte{byte(defines.MYSQL_TYPE_LONG), 0}
			execute := func() {
				ret, _, stmt, _, owned, err := initExecuteStmtParamWithResolverInSession(ec, ses, ses, cw, nil, prepared.Name, base.Resolve, ctx)
				if owned && stmt != nil {
					stmt.Free()
				}
				if err != nil {
					b.Fatal(err)
				}
				if ret == nil {
					candidate := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
					if !cw.completeRuntimeCacheCandidate(candidate, nil) {
						b.Fatal("no reusable specialization")
					}
				}
			}
			execute()
			for _, node := range prepared.runtime.plan.GetQuery().Nodes {
				if node.NodeType == plan.Node_TABLE_SCAN {
					node.Stats.TableCnt = 128
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ctx.stats.TableCnt = float64(129 + i%20)
				execute()
			}
		})
	}
}

// requireTypedParamOid checks the typed value installed for parameter
// i; T_any means the position keeps only the TEXT transport.
func requireTypedParamOid(t *testing.T, proc *process.Process, i int, want types.T) {
	t.Helper()
	typed := proc.GetTypedPrepareParam(i)
	if want == types.T_any {
		require.Nil(t, typed, "parameter %d must not carry a typed value", i)
		return
	}
	require.NotNil(t, typed, "parameter %d must carry a typed value", i)
	require.Equal(t, want, typed.GetType().Oid)
}

// SQL EXECUTE ... USING binds into storage the statement owns: after the first
// execution it allocates only when a value needs more room than before.
func TestBuildExecuteUserParamsReusesStatementStorage(t *testing.T) {
	proc := testutil.NewProcess(t)
	values := map[string]any{}
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) { return values[name], nil })
	args := []*plan.Expr{
		{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "n"}}},
		{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "s"}}},
	}
	var store executeUserParams
	t.Cleanup(store.release)
	bind := func(n int64, s string) *vector.Vector {
		values["n"], values["s"] = n, s
		params, vals, _, _, _, _, err := buildExecuteUserParamsInto(&store, proc, nil, args, nil, nil)
		require.NoError(t, err)
		require.Len(t, vals, 2)
		proc.SetPrepareParamsWithIsBin(params, store.isBin)
		store.lend(proc)
		return params
	}
	long := func(c byte, n int) string { return strings.Repeat(string(c), n) }

	first := bind(1, long('a', 40))
	allocs := proc.Mp().Stats().NumAlloc.Load()
	for i, c := range []byte("bcd") {
		params := bind(int64(i+2), long(c, 40))
		require.Same(t, first, params)
		require.Equal(t, strconv.Itoa(i+2), params.GetStringAt(0))
		require.Equal(t, long(c, 40), params.GetStringAt(1))
	}
	require.Equal(t, allocs, proc.Mp().Stats().NumAlloc.Load(), "re-executing must not allocate")

	// A longer value grows the storage; the same vector is still used.
	require.Same(t, first, bind(9, long('x', 200)))
	require.Equal(t, long('x', 200), first.GetStringAt(1))

	// Releasing the statement detaches the process that borrowed it.
	store.release()
	require.Nil(t, proc.GetPrepareParams())
	require.Zero(t, proc.Mp().CurrNB())
}

// mustParamValue unwraps a prepared parameter value held by value or by
// pointer into the statement's storage.
func mustParamValue(v any) plan2.ParamValue {
	param, ok := plan2.AsParamValue(v)
	if !ok {
		panic(fmt.Sprintf("not a prepared parameter value: %T", v))
	}
	return param
}

// paramValuesOf unwraps every prepared parameter value of an execution.
func paramValuesOf(values []any) []any {
	out := make([]any, len(values))
	for i, v := range values {
		if param, ok := plan2.AsParamValue(v); ok {
			out[i] = param
		} else {
			out[i] = v
		}
	}
	return out
}

// A stored procedure can run the same EXECUTE ... USING many times, each on a
// fresh process over the same session pool. The statement storage must not
// retain every process it ever lent to: a finished process is forgotten.
func TestExecuteUserParamsForgetsFinishedProcesses(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	values := map[string]any{"s": "value"}
	args := []*plan.Expr{{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "s"}}}}
	var store executeUserParams
	t.Cleanup(store.release)

	var first *vector.Vector
	for i := range 32 {
		proc := testutil.NewProcessWithMPool(t, "", mp)
		proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) { return values[name], nil })
		params, _, _, _, _, _, err := buildExecuteUserParamsInto(&store, proc, nil, args, nil, nil)
		require.NoError(t, err)
		if i == 0 {
			first = params
		}
		require.Same(t, first, params, "the storage is reused on the same pool")
		proc.SetPrepareParamsWithIsBin(params, store.isBin)
		store.lend(proc)
		require.Len(t, store.borrowers, 1, "only the current execution's process is retained")
		require.Same(t, proc, store.borrowers[0])
		proc.Free()
		require.Nil(t, proc.GetPrepareParams())
	}

	// A process that still borrows the storage is kept, and released with it.
	live := testutil.NewProcessWithMPool(t, "", mp)
	live.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) { return values[name], nil })
	params, _, _, _, _, _, err := buildExecuteUserParamsInto(&store, live, nil, args, nil, nil)
	require.NoError(t, err)
	live.SetPrepareParamsWithIsBin(params, store.isBin)
	store.lend(live)
	other := testutil.NewProcessWithMPool(t, "", mp)
	other.SetPrepareParamsWithIsBin(params, store.isBin)
	store.lend(other)
	require.ElementsMatch(t, []*process.Process{live, other}, store.borrowers)
	store.release()
	require.Nil(t, live.GetPrepareParams())
	require.Nil(t, other.GetPrepareParams())
	require.Zero(t, mp.CurrNB())
}

func TestDatabaseDefaultDependencyDispatchIsMarkerBased(t *testing.T) {
	// Dispatch must key on the disjoint identity marker, never on the
	// mo_database_defaults spelling that a permitted user relation can carry
	// (review 6099442104 collision follow-up).
	require.False(t, plan2.IsDatabaseDefaultDependency(
		&plan.ObjectRef{ObjName: "mo_database_defaults", Obj: 27, Server: 3}))
	require.False(t, plan2.IsDatabaseDefaultDependency(&plan.ObjectRef{ObjName: "mo_database_defaults"}))
	require.True(t, plan2.IsDatabaseDefaultDependency(
		&plan.ObjectRef{ObjName: "mo_database_defaults", Obj: plan2.DatabaseDefaultDependencyObjID}))
}

func TestSQLExecuteUnknownStatement(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 104, "select 1")
	defer prepared.Close()
	name := "missing_stmt"
	_, err := ses.GetPrepareStmt(execCtx.reqCtx, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))

	check := func(err error) {
		t.Helper()
		var sqlErr *moerr.Error
		require.ErrorAs(t, err, &sqlErr)
		require.Equal(t, moerr.ErrUnknownStmtHandler, sqlErr.ErrorCode())
		require.Equal(t, moerr.ER_UNKNOWN_STMT_HANDLER, sqlErr.MySQLCode())
		require.Equal(t, "HY000", sqlErr.SqlState())
	}
	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, &plan.Execute{Name: name}, "")
	check(err)
	can, err := statementCanBeExecutedInUncommittedTransaction(execCtx.reqCtx, ses, tree.NewExecute(tree.Identifier(name)))
	require.False(t, can)
	check(err)

	_, _, _, _, _, err = initExecuteStmtParam(execCtx, ses, cw, nil, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))
}

func TestRebuildPreparePlanRetainsRadixBinding(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprint(legacy), func(t *testing.T) {
			ses, prepared, _, execCtx := newPreparedExecuteEnv(t, 121)
			defer prepared.Close()
			prepared.legacyRadixBinding = legacy
			prepared.legacyJSONDecimalBinding = legacy
			caller := function.WithPersistedJSONDecimalBinding(function.WithPersistedRadixBinding(execCtx.reqCtx, !legacy), !legacy)
			ses.GetTxnCompileCtx().SetContext(caller)
			for _, reject := range []bool{false, true} {
				_, err := rebuildPreparePlan(execCtx, ses, prepared, func(ctx context.Context, _ FeSession, compiler plan2.CompilerContext, _ tree.Statement) (*plan2.Plan, error) {
					require.Equal(t, legacy, function.LegacyPersistedRadixBinding(ctx))
					require.Equal(t, legacy, function.LegacyPersistedRadixBinding(compiler.GetContext()))
					require.Equal(t, legacy, function.LegacyPersistedJSONDecimalBinding(ctx))
					require.Equal(t, legacy, function.LegacyPersistedJSONDecimalBinding(compiler.GetContext()))
					if reject {
						return nil, moerr.NewInternalErrorNoCtx("rebuild rejected")
					}
					return &plan2.Plan{}, nil
				})
				if reject {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				require.Same(t, caller, execCtx.reqCtx)
				require.Same(t, caller, ses.GetTxnCompileCtx().GetContext())
			}
		})
	}
}

func TestPreparedCompileRetryRetainsRadixBinding(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprint(legacy), func(t *testing.T) {
			ses, prepared, _, execCtx := newPreparedExecuteEnvForSQL(t, 122, "select cast(0x41 as decimal(6,4))")
			defer prepared.Close()
			caller := function.WithPersistedRadixBinding(execCtx.reqCtx, !legacy)
			ses.GetTxnCompileCtx().SetContext(caller)
			owner := preparedPersistedBindings{legacyRadix: legacy}
			retry := preparedExecutionBuildPlanFunc(ses, prepared.PrepareStmt, false, nil, "", false, nil, &owner)
			owner.legacyRadix = !legacy // the callback captured a value, not a retained handle
			p, err := retry(caller)
			require.NoError(t, err)
			var coeffs []int64
			for _, n := range p.GetQuery().GetNodes() {
				for _, e := range n.ProjectList {
					if d := e.GetLit().GetDecimal64Val(); d != nil {
						coeffs = append(coeffs, d.A)
					}
				}
			}
			expected := int64(650000)
			if legacy {
				expected = 65
			}
			require.Contains(t, coeffs, expected)
			require.Same(t, caller, execCtx.reqCtx)
		})
	}
}

func TestPreparedCompileRetryRetainsJSONDecimalBinding(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprint(legacy), func(t *testing.T) {
			ses, prepared, _, execCtx := newPreparedExecuteEnvForSQL(t, 123, `select cast(cast('"1000000000000000.01"' as json) as decimal(18,2))`)
			defer prepared.Close()
			caller := function.WithPersistedJSONDecimalBinding(execCtx.reqCtx, !legacy)
			ses.GetTxnCompileCtx().SetContext(caller)
			owner := preparedPersistedBindings{legacyJSONDecimal: legacy}
			retry := preparedExecutionBuildPlanFunc(ses, prepared.PrepareStmt, false, nil, "", false, nil, &owner)
			owner.legacyJSONDecimal = !legacy // callback captured by value
			p, err := retry(caller)
			require.NoError(t, err)
			var vals []string
			for _, n := range p.GetQuery().GetNodes() {
				for _, e := range n.ProjectList {
					if d := e.GetLit().GetDecimal64Val(); d != nil {
						vals = append(vals, types.Decimal64(d.A).Format(2))
					} else if d := e.GetLit().GetDecimal128Val(); d != nil {
						vals = append(vals, types.Decimal128{B0_63: uint64(d.A), B64_127: uint64(d.B)}.Format(2))
					}
				}
			}
			expected := "1000000000000000.01"
			if legacy {
				expected = "1000000000000000.00"
			}
			require.Contains(t, vals, expected)
			require.Same(t, caller, execCtx.reqCtx)
		})
	}
}

func TestPreparedWindowRangeCache(t *testing.T) {
	const sql = "select count(*) over (order by cast(1 as decimal(6,2)) range between ? preceding and ? preceding)"
	ses, prepared, cw, ec := newPreparedExecuteEnvForSQL(t, 36417, sql)
	t.Cleanup(func() {
		cw.releaseRuntimeCacheRetiredCompiles()
		cw.proc.SetPrepareParams(nil)
		prepared.Close()
	})
	execute := func(start, end string) *plan.Plan {
		t.Helper()
		cw.discardRuntimeCacheCandidate()
		setPreparedCompositePointParams(t, prepared, cw, start, end)
		_, p, stmt, _, owned, err := initExecuteStmtParam(ec, ses, cw, nil, prepared.Name)
		if owned && stmt != nil {
			stmt.Free()
		}
		require.NoError(t, err)
		return p
	}
	first := execute("0.01", "0.001")
	require.Len(t, cw.pendingRuntime.rangeProofs, 2)
	cached := compile.NewCompile("", "", prepared.Sql, "", "", nil, cw.proc, prepared.PrepareStmt, false, nil, time.Now())
	require.True(t, cw.completeRuntimeCacheCandidate(cached, nil))
	require.Same(t, first, execute("1.25", "0.1"))
	require.NotSame(t, first, execute("1.25", "1e-67"))
	require.False(t, cw.completeRuntimeCacheCandidate(nil, context.Canceled))
	require.Same(t, first, execute("0.99", "0.02"))
}
