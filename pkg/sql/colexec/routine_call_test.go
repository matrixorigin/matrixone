// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package colexec

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
	"github.com/stretchr/testify/require"
)

type routineCallTestExecutor struct {
	vector   *vector.Vector
	evalSeen *int
	err      error
}

func (e *routineCallTestExecutor) Eval(_ *process.Process, _ []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	if e.evalSeen != nil {
		*e.evalSeen++
	}
	return e.vector, e.err
}

func (e *routineCallTestExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error) {
	return e.Eval(proc, batches, selectList)
}

func (e *routineCallTestExecutor) ResetForNextQuery() {}
func (e *routineCallTestExecutor) Free()              {}
func (e *routineCallTestExecutor) IsColumnExpr() bool { return true }
func (e *routineCallTestExecutor) TypeName() string   { return "test input" }

type routineCallCaptureRuntime struct {
	invocation  *udf.Invocation
	invocations []udf.Invocation
	// outputs are the vectors the runtime wrote, one per call.
	outputs []*vector.Vector
	// closed is the groups CloseGroup named, in order.
	closed []string
	// sized is the result's allocated bytes when each call began: the
	// runtime, not the executor, sizes it.
	sized []int
}

func (r *routineCallCaptureRuntime) CloseGroup(language string, _ uint64, groupID string) {
	r.closed = append(r.closed, language+":"+groupID)
}

type routineCallEmptySuccessRuntime struct{}

type routineCallErrorRuntime struct{ err error }

func (r *routineCallEmptySuccessRuntime) Language() string { return udf.LanguagePython }

// Execute sizes the result, as a runtime does, and writes no row.
func (r *routineCallEmptySuccessRuntime) Execute(_ context.Context, invocation *udf.Invocation, result vector.FunctionResultWrapper, _ *mpool.MPool) error {
	return result.PreExtendAndReset(invocation.Length)
}

func (r *routineCallErrorRuntime) Language() string { return udf.LanguagePython }

func (r *routineCallErrorRuntime) Execute(_ context.Context, _ *udf.Invocation, _ vector.FunctionResultWrapper, _ *mpool.MPool) error {
	return r.err
}

func (r *routineCallCaptureRuntime) Language() string { return udf.LanguagePython }

func (r *routineCallCaptureRuntime) Execute(_ context.Context, invocation *udf.Invocation, result vector.FunctionResultWrapper, mp *mpool.MPool) error {
	r.invocation = invocation
	r.invocations = append(r.invocations, *invocation)
	sized := 0
	if v := result.GetResultVector(); v != nil {
		sized = v.Allocated()
	}
	r.sized = append(r.sized, sized)
	// As the remote runtime does once the call is admitted.
	if err := result.PreExtendAndReset(invocation.Length); err != nil {
		return err
	}
	output := result.(*vector.FunctionResult[int64])
	input := invocation.Inputs[0]
	values := vector.MustFixedColNoTypeCheck[int64](input)
	for row, value := range values[:invocation.Length] {
		if err := output.Append(value+1, input.IsNull(uint64(row))); err != nil {
			return err
		}
	}
	r.outputs = append(r.outputs, result.GetResultVector())
	return nil
}

// newTestRoutineEval binds call, yielding values, to a builtin executor over
// the given argument executors.
func newTestRoutineEval(
	proc *process.Process,
	values routineValues,
	call *planpb.RoutineCall,
	parameters []ExpressionExecutor,
	allocation *mpool.MPool,
) (*FunctionExpressionExecutor, error) {
	f := &planpb.Function{RoutineCall: call, ValueIndex: int32(values.index)}
	for _, typ := range values.types {
		f.ReturnTypes = append(f.ReturnTypes, &planpb.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale, Charset: uint32(typ.Charset)})
	}
	for _, typ := range call.ArgumentTypes {
		f.Args = append(f.Args, &planpb.Expr{Typ: *typ})
	}
	executor, err := newRoutineCallExecutor(proc, f, call, planTypeToSQL(call.ReturnType), allocation)
	if err != nil {
		return nil, err
	}
	for i, parameter := range parameters {
		executor.SetParameter(i, parameter)
	}
	return executor, nil
}

func TestRoutineCallEvalReusesGroupWithNewEpoch(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, present := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if present {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
		}
	})
	rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, previous)

	proc.SetQueryId("reentry-runtime-query")
	proc.GetSessionInfo().TimeZone = time.FixedZone("FixedZone", 8*60*60)
	proc.GetSessionInfo().User = "root"
	proc.Base.StmtProfile = &process.StmtProfile{}
	proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 10, 1, 2, 3, 4000, time.UTC))

	input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer input.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(input, int64(1), false, proc.Mp()))
	inputBatch := batch.NewWithSize(0)
	inputBatch.SetRowCount(1)

	runtime := &routineCallCaptureRuntime{}
	proc.Base.UdfService = runtime
	evaluator, err := newTestRoutineEval(proc, routineValues{}, testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler), []ExpressionExecutor{
		&routineCallTestExecutor{vector: input},
	}, nil)
	require.NoError(t, err)

	_, err = evaluator.Eval(proc, []*batch.Batch{inputBatch}, boolSelection([]bool{true}))
	require.NoError(t, err)
	_, err = evaluator.Eval(proc, []*batch.Batch{inputBatch}, boolSelection([]bool{true}))
	require.NoError(t, err)
	require.Len(t, runtime.invocations, 2)
	require.Equal(t, runtime.invocations[0].Tuple.GroupID, runtime.invocations[1].Tuple.GroupID)
	require.Equal(t, uint64(1), runtime.invocations[0].Tuple.GroupEpoch)
	require.Equal(t, uint64(2), runtime.invocations[1].Tuple.GroupEpoch)
	require.NotEqual(t, runtime.invocations[0].Tuple.InvocationID, runtime.invocations[1].Tuple.InvocationID)

	require.Empty(t, runtime.closed)

	// Reset ends the statement's group, and tells the runtime.
	evaluator.ResetForNextQuery()
	group := func(i int) string { return udf.LanguagePython + ":" + runtime.invocations[i].Tuple.GroupID }
	require.Equal(t, []string{group(1)}, runtime.closed)
	_, err = evaluator.Eval(proc, []*batch.Batch{inputBatch}, boolSelection([]bool{true}))
	require.NoError(t, err)
	require.Len(t, runtime.invocations, 3)
	require.NotEqual(t, runtime.invocations[1].Tuple.GroupID, runtime.invocations[2].Tuple.GroupID)
	require.Equal(t, uint64(1), runtime.invocations[2].Tuple.GroupEpoch)

	// A new statement on the evaluator without a Reset ends the old group.
	proc.SetQueryId("reentry-runtime-query-2")
	_, err = evaluator.Eval(proc, []*batch.Batch{inputBatch}, boolSelection([]bool{true}))
	require.NoError(t, err)
	require.Equal(t, []string{group(1), group(2)}, runtime.closed)

	// Free ends the last group.
	evaluator.Free()
	require.Equal(t, []string{group(1), group(2), group(3)}, runtime.closed)
}

func TestRoutineCallEvalOwnsSelectionAndStrictNullGuard(t *testing.T) {
	proc, allocation, account := dependentTestAllocation(t)
	proc.SetQueryId("runtime-query")
	proc.GetSessionInfo().TimeZone = time.FixedZone("FixedZone", 8*60*60)
	proc.GetSessionInfo().User = "alice"
	proc.GetSessionInfo().Database = "app"
	proc.GetSessionInfo().Role = "writer"
	proc.GetSessionInfo().SqlMode = "STRICT_TRANS_TABLES,ANSI"
	proc.Base.StmtProfile = &process.StmtProfile{}
	proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 10, 1, 2, 3, 4000, time.FixedZone("input", 8*60*60)))

	mp := proc.Mp()
	input := vector.NewVec(types.T_int64.ToType(), mp)
	defer input.Free(mp)
	require.NoError(t, vector.AppendFixed(input, int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(input, int64(0), true, mp))
	require.NoError(t, vector.AppendFixed(input, int64(3), false, mp))
	require.NoError(t, vector.AppendFixed(input, int64(99), false, mp))

	runtime := &routineCallCaptureRuntime{}
	proc.Base.UdfService = runtime
	call := testExternalRoutineCall(t, "SCALAR", udf.NullReturnNull)
	evaluator, err := newTestRoutineEval(proc, routineValues{}, call, []ExpressionExecutor{
		&ColumnExpressionExecutor{typ: types.T_int64.ToType()},
	}, allocation)
	require.NoError(t, err)
	defer evaluator.Free()

	inputBatch := batch.NewWithSize(1)
	inputBatch.Vecs[0] = input
	inputBatch.SetRowCount(4)
	// Selection-aware operators supply a physical batch and the survivor mask.
	result, err := evaluator.Eval(proc, []*batch.Batch{inputBatch}, boolSelection([]bool{true, true, true, false}))
	require.NoError(t, err)
	require.Equal(t, 2, runtime.invocation.Length, "only selected non-NULL rows reach the worker")
	require.Equal(t, []int{0}, runtime.sized, "the call is not sized before the runtime admits it")
	require.Equal(t, []int64{2, 0, 4, 0}, vector.MustFixedColNoTypeCheck[int64](result))
	require.True(t, result.IsNull(1), "the skipped row is scattered back as NULL")
	require.True(t, result.IsNull(3), "the masked row is scattered back as NULL")
	require.Positive(t, account.Snapshot().Used, "the evaluator owns the result through the allocation pool")
	require.Equal(t, "runtime-query", runtime.invocation.Context["statement_id"])
	require.Equal(t, "[\"ANSI\",\"STRICT_TRANS_TABLES\"]", runtime.invocation.Context["sql_mode"])
	require.Equal(t, "+480", runtime.invocation.Context["session_timezone_offset_minutes"])
	require.Equal(t, "alice", runtime.invocation.Context["current_user"])
}

func TestCoalesceKeepsSelectionInBatchRowDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetQueryId("coalesce-row-domain")
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.GetSessionInfo().User = "root"
	proc.Base.StmtProfile = &process.StmtProfile{}
	proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 10, 1, 2, 3, 4000, time.UTC))

	runtime := &routineCallCaptureRuntime{}
	proc.Base.UdfService = runtime
	column := func(pos int32) *planpb.Expr {
		return &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_int64)},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: pos}},
		}
	}
	first := bindTestFunction(t, proc, "+", column(0), makePlan2Int64ConstExprWithType(1))
	call := testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler)
	fallback := &planpb.Expr{
		Typ: call.ReturnType,
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Args:        []*planpb.Expr{column(1)},
			RoutineCall: call,
		}},
	}
	executor, err := NewExpressionExecutor(proc, bindTestFunction(t, proc, "coalesce", first, fallback))
	require.NoError(t, err)
	defer executor.Free()

	const largeRows = 128
	a, b := make([]int64, largeRows), make([]int64, largeRows)
	for i := range a {
		a[i] = int64(i + 1)
		b[i] = 10 * a[i]
	}
	makeBatch := func(rows int, nullRows []uint64) *batch.Batch {
		input := batch.NewWithSize(2)
		input.Vecs[0] = testutil.MakeInt64Vector(a[:rows], nullRows, proc.Mp())
		input.Vecs[1] = testutil.MakeInt64Vector(b[:rows], nil, proc.Mp())
		input.SetRowCount(rows)
		return input
	}

	small := makeBatch(3, []uint64{1})
	defer small.Clean(proc.Mp())
	// The late NULL extends the reusable arithmetic result's NULL bitmap.
	large := makeBatch(largeRows, []uint64{1, largeRows - 1})
	defer large.Clean(proc.Mp())
	for _, input := range []*batch.Batch{small, large, small} {
		result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.Equal(t, input.RowCount(), result.Length())
		if input == small {
			require.True(t, result.GetNulls().IsEmpty())
			require.Equal(t, []int64{2, 21, 4}, vector.MustFixedColNoTypeCheck[int64](result))
		}
	}
	require.Len(t, runtime.invocations, 3)
	require.Equal(t, 1, runtime.invocations[0].Length)
	require.Equal(t, 2, runtime.invocations[1].Length)
	require.Equal(t, 1, runtime.invocations[2].Length)
}

func TestNewExpressionExecutorDispatchesTypedRoutineCall(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetQueryId("physical-external-routine-query")
	proc.GetSessionInfo().TimeZone = time.FixedZone("FixedZone", 8*60*60)
	proc.GetSessionInfo().User = "root"
	proc.Base.StmtProfile = &process.StmtProfile{}
	proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 10, 1, 2, 3, 4000, time.UTC))

	input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	for _, value := range []int64{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(input, value, false, proc.Mp()))
	}
	inputBatch := batch.NewWithSize(1)
	inputBatch.Vecs[0] = input
	inputBatch.SetRowCount(3)
	defer inputBatch.Clean(proc.Mp())

	runtime := &routineCallCaptureRuntime{}
	proc.Base.UdfService = runtime
	call := testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler)
	expression := &planpb.Expr{
		Typ: call.ReturnType,
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Args: []*planpb.Expr{{
				Typ:  *call.ArgumentTypes[0],
				Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0}},
			}},
			RoutineCall: call,
		}},
	}

	executor, err := NewExpressionExecutor(proc, expression)
	require.NoError(t, err)
	defer executor.Free()
	result, err := executor.Eval(proc, []*batch.Batch{inputBatch}, boolSelection([]bool{true, false, true}))
	require.NoError(t, err)
	require.Len(t, runtime.invocations, 1)
	require.Equal(t, 2, runtime.invocation.Length)
	require.Equal(t, []int64{2, 0, 4}, vector.MustFixedColNoTypeCheck[int64](result))
	require.True(t, result.IsNull(1))
}

func TestRoutineCallEvalRejectsMissingReturnDescriptor(t *testing.T) {
	call := testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler)
	call.ReturnType = planpb.Type{}

	require.NotPanics(t, func() {
		err := validateRoutineCall(call)
		require.ErrorContains(t, err, "no return descriptor")
	})
}

func TestRoutineCallEvalRejectsUnsupportedTypeBeforeResultAllocation(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	call := testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler)
	call.ReturnType = planpb.Type{Id: int32(types.T_decimal256), Width: 76, Scale: 2}
	input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer input.Free(proc.Mp())

	require.NotPanics(t, func() {
		_, err := newTestRoutineEval(proc, routineValues{}, call, []ExpressionExecutor{
			&routineCallTestExecutor{vector: input},
		}, nil)
		require.ErrorContains(t, err, "typed Python return descriptor is unsupported")
	})
}

func TestRoutineCallEvalRejectsExecutionContextInPlan(t *testing.T) {
	call := testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler)
	call.Context = map[string]string{"current_user": "attacker"}

	err := validateRoutineCall(call)
	require.ErrorContains(t, err, "contains execution context")
}

func TestRoutineCallEvalRejectsAccountBeforeEvaluatingParameters(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	call := testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler)
	call.FunctionRef.AccountId = 99
	_, err := newTestRoutineEval(proc, routineValues{}, call, nil, nil)
	require.ErrorContains(t, err, "FunctionRef account does not match")
}

func TestMaskedNestedRoutineCallIsCompactedBeforeOuterEval(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetQueryId("nested-runtime-query")
	proc.GetSessionInfo().TimeZone = time.FixedZone("FixedZone", 8*60*60)
	proc.GetSessionInfo().User = "alice"
	proc.GetSessionInfo().Database = "app"
	proc.GetSessionInfo().SqlMode = "STRICT_TRANS_TABLES"
	proc.Base.StmtProfile = &process.StmtProfile{}
	proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 10, 1, 2, 3, 4000, time.FixedZone("input", 8*60*60)))

	input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	for _, value := range []int64{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(input, value, false, proc.Mp()))
	}
	inputBatch := batch.NewWithSize(1)
	inputBatch.Vecs[0] = input
	inputBatch.SetRowCount(3)
	defer inputBatch.Clean(proc.Mp())

	runtime := &routineCallCaptureRuntime{}
	proc.Base.UdfService = runtime
	external, err := newTestRoutineEval(proc, routineValues{}, testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler), []ExpressionExecutor{
		&ColumnExpressionExecutor{typ: types.T_int64.ToType()},
	}, nil)
	require.NoError(t, err)

	outer := NewFunctionExpressionExecutor()
	require.NoError(t, outer.Init(proc, 1, types.T_int64.ToType()))
	defer outer.Free()
	outer.evalFn = func(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int) error {
		values := vector.GenerateFunctionFixedTypeParameter[int64](parameters[0])
		output := vector.MustFunctionResult[int64](result)
		for row := 0; row < length; row++ {
			value, isNull := values.GetValue(uint64(row))
			if err := output.Append(value, isNull); err != nil {
				return err
			}
		}
		return nil
	}
	outer.SetParameter(0, external)

	result, err := outer.Eval(proc, []*batch.Batch{inputBatch}, boolSelection([]bool{false, true, true}))
	require.NoError(t, err)
	require.Equal(t, []int64{0, 3, 4}, vector.MustFixedColNoTypeCheck[int64](result))
	require.True(t, result.IsNull(0))
}

func TestBuildRoutineContextRejectsUnstableTimezone(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.Local
	_, err := buildRoutineContext(proc)
	if time.Local.String() == "Local" {
		if _, _, resolveErr := resolveSystemTimezone(); resolveErr != nil {
			require.ErrorContains(t, err, "stable IANA identity")
		} else {
			require.NoError(t, err)
		}
	} else {
		require.NoError(t, err)
	}
}

func TestBuildRoutineContextRejectsSubMinuteFixedTimezone(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.FixedZone("FixedZone", 8*60*60+30)

	_, err := buildRoutineContext(proc)
	require.ErrorContains(t, err, "whole number of minutes")
}

func TestBuildRoutineContextRejectsMissingStatementInputs(t *testing.T) {
	if _, err := buildRoutineContext(nil); err == nil {
		t.Fatal("nil process must not produce an invocation context")
	}
	if _, err := buildRoutineContext(&process.Process{}); err == nil {
		t.Fatal("process without Base must not produce an invocation context")
	}
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Base.StmtProfile = &process.StmtProfile{}
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.Base.UnixTime = 0
	_, err := buildRoutineContext(proc)
	require.ErrorContains(t, err, "statement timestamp is unavailable")

	proc.Base.UnixTime = time.Now().UnixNano()
	proc.GetSessionInfo().TimeZone = nil
	_, err = buildRoutineContext(proc)
	require.ErrorContains(t, err, "session timezone is unavailable")
}

func TestResolveSystemTimezoneUsesExplicitStableZone(t *testing.T) {
	t.Setenv("TZ", "posix/UTC")
	name, location, err := resolveSystemTimezone()
	require.NoError(t, err)
	require.Equal(t, "UTC", name)
	require.Equal(t, "UTC", location.String())
}

func TestBuildRoutineContextUsesStableStatementAndSessionSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sessionMode string
		resolve     func() (interface{}, error)
		wantMode    string
	}{
		{
			name:        "resolved SQL mode overrides session fallback",
			sessionMode: "ANSI",
			resolve:     func() (interface{}, error) { return "strict_trans_tables, ansi,STRICT_TRANS_TABLES", nil },
			wantMode:    `["ANSI","STRICT_TRANS_TABLES"]`,
		},
		{
			name:        "resolver error keeps session SQL mode",
			sessionMode: "ansi, strict_trans_tables",
			resolve:     func() (interface{}, error) { return nil, errors.New("variable unavailable") },
			wantMode:    `["ANSI","STRICT_TRANS_TABLES"]`,
		},
		{
			name:        "non-string resolution keeps session SQL mode",
			sessionMode: "ANSI",
			resolve:     func() (interface{}, error) { return int64(1), nil },
			wantMode:    `["ANSI"]`,
		},
		{
			name:        "empty sentinel becomes empty mode list",
			sessionMode: process.EmptySqlModeSentinel,
			wantMode:    `[]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.SetQueryId("")
			proc.GetSessionInfo().TimeZone = time.UTC
			proc.GetSessionInfo().User = "root"
			proc.GetSessionInfo().Database = ""
			proc.GetSessionInfo().Role = ""
			proc.GetSessionInfo().SqlMode = tc.sessionMode
			proc.Base.StmtProfile = &process.StmtProfile{}
			proc.Base.UnixTime = time.Date(2026, 9, 23, 1, 2, 3, 4000, time.UTC).UnixNano()
			if tc.resolve != nil {
				proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
					require.Equal(t, "sql_mode", name)
					require.True(t, system)
					require.False(t, global)
					return tc.resolve()
				})
			}

			values, err := buildRoutineContext(proc)
			require.NoError(t, err)
			require.NotContains(t, values, "statement_id")
			require.Equal(t, strconv.FormatInt(time.Unix(0, proc.Base.UnixTime).UTC().UnixMicro(), 10), values["statement_timestamp_utc"])
			require.Equal(t, "IANA", values["session_timezone_kind"])
			require.Equal(t, "UTC", values["session_timezone_name"])
			require.NotEmpty(t, values["session_timezone_tzdb_version"])
			require.Equal(t, tc.wantMode, values["sql_mode"])
			require.NotContains(t, values, "current_database")
			require.NotContains(t, values, "current_role")
		})
	}
}

func testExternalRoutineCall(t *testing.T, mode, nullPolicy string) *planpb.RoutineCall {
	t.Helper()
	descriptor, err := function.NewPythonTypeDescriptor(types.T_int64.ToType())
	require.NoError(t, err)
	body, err := json.Marshal(function.PythonRoutineBody{
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		Handler:                 "add",
		Source:                  "def add(ctx, value): return value + 1",
		Mode:                    mode,
		NullPolicy:              nullPolicy,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		ArtifactDigest:          udf.PythonInlineArtifactDigest("add", "def add(ctx, value): return value + 1"),
		EnvironmentDigest:       func() string { digest, _ := udf.PythonEnvironmentDigest(); return digest }(),
		SDKVersion:              udf.PythonSDKVersion,
		ArgTypes:                []function.PythonTypeDescriptor{descriptor},
		ReturnType:              &descriptor,
	})
	require.NoError(t, err)
	routine := &function.Udf{
		FunctionID:       100,
		AccountID:        0,
		DatabaseID:       2,
		Revision:         7,
		NamespaceVersion: 9,
		Language:         udf.LanguagePython,
		Body:             string(body),
		PythonArgTypes:   []function.PythonTypeDescriptor{descriptor},
		PythonReturnType: &descriptor,
	}
	call, err := routine.GetRoutineCall()
	require.NoError(t, err)
	call.CallsiteId = "python/test"
	return call
}

func TestRoutineCallEvalRejectsSourceInExecutablePlan(t *testing.T) {
	call := testExternalRoutineCall(t, python.ModeScalar, udf.NullCallHandler)
	call.GetPython().Source = "def add(ctx, value): return value + 1"
	require.ErrorContains(t, validateRoutineCall(call), "plan contains source")
}

func TestRoutineCallEvalRequiresCanonicalLanguage(t *testing.T) {
	call := testExternalRoutineCall(t, python.ModeScalar, udf.NullCallHandler)
	call.Language = "PYTHON"
	require.ErrorContains(t, validateRoutineCall(call), "unsupported typed routine call contract")
}

func TestRoutineCallEvalRejectsSuccessfulRuntimeWithoutResultRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetQueryId("missing-result-query")
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.GetSessionInfo().User = "root"
	proc.Base.StmtProfile = &process.StmtProfile{}
	proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC))

	input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer input.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(input, int64(10), false, proc.Mp()))
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)
	proc.Base.UdfService = &routineCallEmptySuccessRuntime{}
	evaluator, err := newTestRoutineEval(proc, routineValues{}, testExternalRoutineCall(t, python.ModeScalar, udf.NullCallHandler),
		[]ExpressionExecutor{&routineCallTestExecutor{vector: input}},
		nil,
	)
	require.NoError(t, err)
	defer evaluator.Free()

	_, err = evaluator.Eval(proc, []*batch.Batch{bat}, boolSelection([]bool{true}))
	require.ErrorContains(t, err, "runtime produced 0 result rows, expected 1")
}

func TestRoutineCallEvalPropagatesParameterAndRuntimeFailures(t *testing.T) {
	for _, tc := range []struct {
		name             string
		parameterFailure bool
		runtimeFailure   bool
		want             string
	}{
		{name: "parameter evaluation fails", parameterFailure: true, want: "parameter expression failed"},
		{name: "runtime is disabled", want: "runtime is not enabled"},
		{name: "runtime execution fails", runtimeFailure: true, want: "handler process was cancelled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.SetQueryId("error-path-query")
			proc.GetSessionInfo().TimeZone = time.UTC
			proc.GetSessionInfo().User = "root"
			proc.Base.StmtProfile = &process.StmtProfile{}
			proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 23, 0, 0, 0, 0, time.UTC))
			input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
			defer input.Free(proc.Mp())
			require.NoError(t, vector.AppendFixed(input, int64(10), false, proc.Mp()))
			parameter := &routineCallTestExecutor{vector: input}
			if tc.parameterFailure {
				parameter.err = errors.New(tc.want)
			} else if tc.runtimeFailure {
				proc.Base.UdfService = &routineCallErrorRuntime{err: errors.New(tc.want)}
			}
			evaluator, err := newTestRoutineEval(proc, routineValues{}, testExternalRoutineCall(t, python.ModeScalar, udf.NullCallHandler),
				[]ExpressionExecutor{parameter}, nil,
			)
			require.NoError(t, err)
			defer evaluator.Free()
			bat := batch.NewWithSize(0)
			bat.SetRowCount(1)
			_, err = evaluator.Eval(proc, []*batch.Batch{bat}, boolSelection([]bool{true}))
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// A call over every row returns the vector the runtime wrote, without a
// copy, and EvalWithoutResultReusing hands that vector over: the next call
// writes a new one.
func TestRoutineCallResultIsTheRuntimeOutput(t *testing.T) {
	for _, mode := range []string{"SCALAR", "VECTOR"} {
		t.Run(mode, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.SetQueryId("result-ownership")
			proc.GetSessionInfo().TimeZone = time.UTC
			proc.GetSessionInfo().User = "root"
			proc.Base.StmtProfile = &process.StmtProfile{}
			proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC))
			input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
			defer input.Free(proc.Mp())
			require.NoError(t, vector.AppendFixed(input, int64(10), false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(input, int64(20), false, proc.Mp()))
			bat := batch.NewWithSize(0)
			bat.SetRowCount(2)
			runtime := &routineCallCaptureRuntime{}
			proc.Base.UdfService = runtime
			evaluator, err := newTestRoutineEval(proc, routineValues{}, testExternalRoutineCall(t, mode, udf.NullCallHandler), []ExpressionExecutor{&routineCallTestExecutor{vector: input}}, nil)
			require.NoError(t, err)
			// The executor is pooled: Free it exactly once, here or below.
			freed := false
			defer func() {
				if !freed {
					evaluator.Free()
				}
			}()

			vec, err := evaluator.Eval(proc, []*batch.Batch{bat}, nil)
			require.NoError(t, err)
			require.Same(t, runtime.outputs[0], vec, "the result is the runtime's output")

			owned, err := evaluator.EvalWithoutResultReusing(proc, []*batch.Batch{bat}, nil)
			require.NoError(t, err)
			defer owned.Free(proc.Mp())
			require.Same(t, runtime.outputs[1], owned, "the runtime's output is handed over")

			next, err := evaluator.Eval(proc, []*batch.Batch{bat}, nil)
			require.NoError(t, err)
			require.NotSame(t, owned, next)
			evaluator.Free()
			freed = true
			require.Equal(t, []int64{11, 21}, vector.MustFixedColNoTypeCheck[int64](owned))
		})
	}
}

func TestRoutineCallRejectsDamagedDefinitionBeforeArguments(t *testing.T) {
	for _, damage := range []string{"precision", "fingerprint", "argument-type"} {
		t.Run(damage, func(t *testing.T) {
			call := testExternalRoutineCall(t, "SCALAR", udf.NullCallHandler)
			switch damage {
			case "precision":
				call.ReturnType = planpb.Type{Id: int32(types.T_decimal64), Width: 19, Scale: 2}
			case "fingerprint":
				call.GetPython().DefinitionFingerprint = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			case "argument-type":
				call.ArgumentTypes[0].Id = int32(types.T_int32)
			}
			require.Error(t, validateRoutineCall(call))
		})
	}
}

func TestValidateRoutineCallRejectsIncompleteTypedContracts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*planpb.RoutineCall)
		want   string
	}{
		{name: "missing FunctionRef", mutate: func(call *planpb.RoutineCall) { call.FunctionRef = nil }, want: "no exact FunctionRef"},
		{name: "zero function identity", mutate: func(call *planpb.RoutineCall) { call.FunctionRef.FunctionId = 0 }, want: "no exact FunctionRef"},
		{name: "missing return descriptor", mutate: func(call *planpb.RoutineCall) { call.ReturnType.Id = int32(types.T_any) }, want: "no return descriptor"},
		{name: "unsupported contract version", mutate: func(call *planpb.RoutineCall) { call.ContractVersion++ }, want: "unsupported typed routine call contract"},
		{name: "non-volatile function", mutate: func(call *planpb.RoutineCall) { call.Volatility = "IMMUTABLE" }, want: "must be VOLATILE"},
		{name: "function cannot error", mutate: func(call *planpb.RoutineCall) { call.MayError = false }, want: "semantic contract is not supported"},
		{name: "unsupported security contract", mutate: func(call *planpb.RoutineCall) { call.SecurityMode = "DEFINER" }, want: "semantic contract is not supported"},
		{name: "leakproof function", mutate: func(call *planpb.RoutineCall) { call.Leakproof = true }, want: "semantic contract is not supported"},
		{name: "invalid callsite newline", mutate: func(call *planpb.RoutineCall) { call.CallsiteId = "python/test\nother" }, want: "valid callsite id"},
		{name: "execution context in plan", mutate: func(call *planpb.RoutineCall) { call.Context = map[string]string{"statement_id": "stale"} }, want: "contains execution context"},
		{name: "missing Python implementation", mutate: func(call *planpb.RoutineCall) { call.Implementation = nil }, want: "no Python implementation"},
		{name: "source in plan", mutate: func(call *planpb.RoutineCall) { call.GetPython().Source = "def add(ctx, value): return value" }, want: "plan contains source"},
		{name: "unsupported SDK contract", mutate: func(call *planpb.RoutineCall) { call.GetPython().SdkVersion = "future" }, want: "implementation contract is not supported"},
		{name: "unsupported mode", mutate: func(call *planpb.RoutineCall) { call.GetPython().Mode = "BATCH" }, want: "unsupported typed call mode"},
		{name: "unsupported NULL policy", mutate: func(call *planpb.RoutineCall) { call.GetPython().NullPolicy = "DEFAULT" }, want: "unsupported typed NULL policy"},
		{name: "NULL policy mismatch", mutate: func(call *planpb.RoutineCall) { call.NullPolicy = udf.NullReturnNull }, want: "NULL policy does not match"},
		{name: "malformed artifact digest", mutate: func(call *planpb.RoutineCall) { call.GetPython().ArtifactDigest = "not-a-digest" }, want: "invalid artifact/environment digest"},
		{name: "malformed definition fingerprint", mutate: func(call *planpb.RoutineCall) { call.GetPython().DefinitionFingerprint = "not-a-digest" }, want: "invalid definition fingerprint"},
		{name: "nil argument descriptor", mutate: func(call *planpb.RoutineCall) { call.ArgumentTypes[0] = nil }, want: "argument 0 is nil"},
		{name: "unsupported argument type", mutate: func(call *planpb.RoutineCall) { call.ArgumentTypes[0].Id = int32(types.T_any) }, want: "argument 0 is unsupported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := testExternalRoutineCall(t, python.ModeScalar, udf.NullCallHandler)
			tc.mutate(call)
			require.ErrorContains(t, validateRoutineCall(call), tc.want)
		})
	}
}

func TestValidateRoutineInputsChecksTypeContracts(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	int64Rows := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer int64Rows.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(int64Rows, int64(1), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(int64Rows, int64(2), false, proc.Mp()))
	int32Rows := vector.NewVec(types.T_int32.ToType(), proc.Mp())
	defer int32Rows.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(int32Rows, int32(1), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(int32Rows, int32(2), false, proc.Mp()))

	for _, tc := range []struct {
		name    string
		inputs  []*vector.Vector
		mutate  func(*planpb.RoutineCall)
		wantErr string
	}{
		{name: "valid aligned input", inputs: []*vector.Vector{int64Rows}},
		{name: "argument count mismatch", inputs: nil, wantErr: "evaluated input count 0"},
		{name: "missing input vector", inputs: []*vector.Vector{nil}, wantErr: "has no type"},
		{name: "physical SQL type mismatch", inputs: []*vector.Vector{int32Rows}, wantErr: "does not match the frozen descriptor"},
		{name: "unsupported frozen descriptor", inputs: []*vector.Vector{int64Rows}, mutate: func(call *planpb.RoutineCall) { call.ArgumentTypes[0].Id = int32(types.T_enum) }, wantErr: "invalid argument descriptor 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := testExternalRoutineCall(t, python.ModeScalar, udf.NullCallHandler)
			if tc.mutate != nil {
				tc.mutate(call)
			}
			err := validateRoutineInputs(tc.inputs, call)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestRoutineCallSkipsArgumentsForEmptySelection(t *testing.T) {
	for _, mode := range []string{"SCALAR", "VECTOR"} {
		t.Run(mode, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
			defer input.Free(proc.Mp())
			require.NoError(t, vector.AppendFixed(input, int64(1), false, proc.Mp()))
			seen := 0
			evaluator, err := newTestRoutineEval(proc, routineValues{}, testExternalRoutineCall(t, mode, udf.NullCallHandler), []ExpressionExecutor{&routineCallTestExecutor{vector: input, evalSeen: &seen}}, nil)
			require.NoError(t, err)
			defer evaluator.Free()
			bat := batch.NewWithSize(0)
			bat.SetRowCount(1)
			result, err := evaluator.Eval(proc, []*batch.Batch{bat}, boolSelection([]bool{false}))
			require.NoError(t, err)
			require.True(t, result.IsNull(0))
			require.Zero(t, seen, "an unselected call must not evaluate any arguments")
		})
	}
}

func TestRoutineCallEvalRenewsExpiringGroup(t *testing.T) {
	r := &routineCall{statementID: "statement", context: make(map[string]string)}
	now := protocol.GroupNow()
	require.NoError(t, r.nextEpoch(now))
	first := r.context["group_id"]
	require.Equal(t, "1", r.context["group_epoch"])
	require.NoError(t, r.nextEpoch(now.Add(time.Minute)))
	require.Equal(t, first, r.context["group_id"])
	require.Equal(t, "2", r.context["group_epoch"])
	require.NoError(t, r.nextEpoch(now.Add(6*time.Minute)))
	renewed := r.context["group_id"]
	require.NotEqual(t, first, renewed)
	require.Equal(t, "1", r.context["group_epoch"])
	// a call without a statement id gets a group of its own
	r.statementID = ""
	require.NoError(t, r.nextEpoch(now))
	require.NotEqual(t, renewed, r.context["group_id"])
	require.Equal(t, "1", r.context["group_epoch"])
	_, err := protocol.GroupIdentityDeadline(r.context["group_id"])
	require.NoError(t, err)
}

// testMultiValueRoutineCall is a call of value k (1-based) of a Python routine
// that returns (bigint, varchar(20)), with the values the plan function holds.
func testMultiValueRoutineCall(t *testing.T, k int) (*planpb.RoutineCall, *planpb.Function) {
	t.Helper()
	argument, err := function.NewPythonTypeDescriptor(types.T_int64.ToType())
	require.NoError(t, err)
	values := []function.ReturnValue{
		function.NewReturnValue("", types.T_int64.ToType()),
		function.NewReturnValue("", types.New(types.T_varchar, 20, 0)),
	}
	source := "def add(ctx, value): return (value, str(value))"
	body := function.PythonRoutineBody{
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		Handler:                 "add",
		Source:                  source,
		Mode:                    python.ModeScalar,
		NullPolicy:              udf.NullCallHandler,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		ArtifactDigest:          udf.PythonInlineArtifactDigest("add", source),
		EnvironmentDigest:       func() string { digest, _ := udf.PythonEnvironmentDigest(); return digest }(),
		SDKVersion:              udf.PythonSDKVersion,
		ArgTypes:                []function.PythonTypeDescriptor{argument},
	}
	require.NoError(t, body.SetReturnValues(values))
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	routine := &function.Udf{
		FunctionID: 100, DatabaseID: 2, Revision: 7, NamespaceVersion: 9,
		Language: udf.LanguagePython, Body: string(raw),
	}
	call, err := routine.GetRoutineCall()
	require.NoError(t, err)
	call.CallsiteId = "python/test"
	f := &planpb.Function{ValueIndex: int32(k)}
	for _, v := range values {
		typ := v.Type()
		f.ReturnTypes = append(f.ReturnTypes, &planpb.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale, Charset: uint32(typ.Charset)})
	}
	selected := f.ReturnTypes[k-1]
	call.ReturnType = *selected
	return call, f
}

func TestRoutineCallValueCall(t *testing.T) {
	for _, k := range []int{1, 2} {
		call, f := testMultiValueRoutineCall(t, k)
		values := routineValuesOf(f)
		require.Equal(t, k, values.index)
		require.Len(t, values.types, 2)
		require.NoError(t, validateRoutineValueCall(call, values))
		// the fingerprint covers every value: a single-value reading fails
		require.ErrorContains(t, validateRoutineCall(call), "fingerprint mismatch")
	}
	call, f := testMultiValueRoutineCall(t, 1)
	values := routineValuesOf(f)
	values.index = 3
	require.ErrorContains(t, validateRoutineValueCall(call, values), "selects no value")
	values = routineValuesOf(f)
	call.ReturnType = *f.ReturnTypes[1]
	require.ErrorContains(t, validateRoutineValueCall(call, values), "selects no value")
	require.Equal(t, routineValues{}, routineValuesOf(&planpb.Function{}))

	proc := testutil.NewProcess(t)
	call, f = testMultiValueRoutineCall(t, 2)
	evaluator, err := newTestRoutineEval(proc, routineValuesOf(f), call, []ExpressionExecutor{
		&routineCallTestExecutor{vector: vector.NewVec(types.T_int64.ToType(), proc.Mp())},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_varchar, evaluator.resultType.Oid)
	evaluator.Free()
}

// A STRICT routine sees only the selected rows whose arguments are all
// non-NULL, in order, across word boundaries; the other rows are NULL.
func TestRoutineCallSkipsNullRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetQueryId("strict-rows")
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.GetSessionInfo().User = "root"
	proc.Base.StmtProfile = &process.StmtProfile{}
	proc.GetStmtProfile().SetQueryStart(time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC))
	runtime := &routineCallCaptureRuntime{}
	proc.Base.UdfService = runtime

	const rows = 130
	values := make([]int64, rows)
	for i := range values {
		values[i] = int64(i)
	}
	nullRows := []uint64{0, 63, 64, 129}
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt64Vector(values, nullRows, proc.Mp())
	input.SetRowCount(rows)
	defer input.Clean(proc.Mp())

	evaluator, err := newTestRoutineEval(proc, routineValues{}, testExternalRoutineCall(t, "VECTOR", udf.NullReturnNull),
		[]ExpressionExecutor{&ColumnExpressionExecutor{typ: types.T_int64.ToType()}}, nil)
	require.NoError(t, err)
	defer evaluator.Free()

	unselected := map[int]bool{5: true, 70: true, 128: true}
	selection := make([]bool, rows)
	for i := range selection {
		selection[i] = !unselected[i]
	}
	isNullRow := func(i int) bool {
		for _, n := range nullRows {
			if int(n) == i {
				return true
			}
		}
		return false
	}
	for _, tc := range []struct {
		name string
		sel  *bitmap.Bitmap
	}{{"every row", nil}, {"a selection", boolSelection(selection)}} {
		t.Run(tc.name, func(t *testing.T) {
			runtime.invocations = runtime.invocations[:0]
			result, err := evaluator.Eval(proc, []*batch.Batch{input}, tc.sel)
			require.NoError(t, err)
			require.Len(t, runtime.invocations, 1)
			var want []int64
			for i := 0; i < rows; i++ {
				called := !isNullRow(i) && (tc.sel == nil || selection[i])
				if called {
					want = append(want, int64(i))
					require.False(t, result.IsNull(uint64(i)), "row %d", i)
					require.Equal(t, int64(i+1), vector.GetFixedAtNoTypeCheck[int64](result, i))
				} else {
					require.True(t, result.IsNull(uint64(i)), "row %d", i)
				}
			}
			seen := runtime.invocations[0].Inputs[0]
			require.Equal(t, len(want), runtime.invocations[0].Length)
			require.Equal(t, want, vector.MustFixedColNoTypeCheck[int64](seen)[:len(want)])
			require.False(t, seen.GetNulls().Any(), "no NULL reaches the runtime")
		})
	}

	// No NULL argument: every row reaches the runtime and the result is its
	// output, without a copy.
	full := batch.NewWithSize(1)
	full.Vecs[0] = testutil.MakeInt64Vector(values, nil, proc.Mp())
	full.SetRowCount(rows)
	defer full.Clean(proc.Mp())
	runtime.invocations, runtime.outputs = runtime.invocations[:0], runtime.outputs[:0]
	result, err := evaluator.Eval(proc, []*batch.Batch{full}, nil)
	require.NoError(t, err)
	require.Equal(t, rows, runtime.invocations[0].Length)
	require.Same(t, runtime.outputs[0], result)

	// A constant NULL argument: no call, every row NULL.
	constNull := batch.NewWithSize(1)
	constNull.Vecs[0] = vector.NewConstNull(types.T_int64.ToType(), rows, proc.Mp())
	constNull.SetRowCount(rows)
	defer constNull.Clean(proc.Mp())
	runtime.invocations = runtime.invocations[:0]
	result, err = evaluator.Eval(proc, []*batch.Batch{constNull}, nil)
	require.NoError(t, err)
	require.Empty(t, runtime.invocations)
	require.Equal(t, rows, result.Length())
	for i := 0; i < rows; i++ {
		require.True(t, result.IsNull(uint64(i)))
	}

	// A routine called on NULL input sees them.
	callsNull, err := newTestRoutineEval(proc, routineValues{}, testExternalRoutineCall(t, "VECTOR", udf.NullCallHandler),
		[]ExpressionExecutor{&ColumnExpressionExecutor{typ: types.T_int64.ToType()}}, nil)
	require.NoError(t, err)
	defer callsNull.Free()
	runtime.invocations = runtime.invocations[:0]
	_, err = callsNull.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.Equal(t, rows, runtime.invocations[0].Length)
}
