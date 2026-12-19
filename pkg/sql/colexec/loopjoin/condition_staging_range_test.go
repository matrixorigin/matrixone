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

package loopjoin

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

func loopJoinIssueColumn(typ types.Type, rel, col int) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: int32(rel), ColPos: int32(col),
		}},
	}
}

func loopJoinIssuePredicate(
	t testing.TB, name string, argTypes []types.Type, args ...*plan.Expr,
) *plan.Expr {
	t.Helper()
	fr, err := function.GetFunctionByName(context.Background(), name, argTypes)
	require.NoError(t, err)
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Args: args,
			Func: &plan.ObjectRef{Obj: fr.GetEncodedOverloadID(), ObjName: name},
		}},
	}
}

func TestLoopJoinConditionStagesOnlyReferencedProbeColumns(t *testing.T) {
	int32Type := types.T_int32.ToType()
	varcharType := types.T_varchar.ToType()
	for _, tc := range []struct {
		name      string
		condition func(testing.TB) *plan.Expr
		expected  []int
	}{
		{
			name: "nested and duplicate references",
			condition: func(t testing.TB) *plan.Expr {
				return loopJoinIssuePredicate(t, "and", []types.Type{types.T_bool.ToType(), types.T_bool.ToType()},
					loopJoinIssuePredicate(t, "=", []types.Type{int32Type, int32Type},
						loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0)),
					loopJoinIssuePredicate(t, "=", []types.Type{int32Type, int32Type},
						loopJoinIssueColumn(int32Type, 0, 2), loopJoinIssueColumn(int32Type, 0, 2)))
			},
			expected: []int{1, 0, 1, 0},
		},
		{
			name: "constant without probe references",
			condition: func(testing.TB) *plan.Expr {
				return &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_bool)},
					Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: true}}},
				}
			},
			expected: make([]int, 4),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			probe := batch.NewWithSize(4)
			probe.Vecs[0] = testutil.MakeInt32Vector([]int32{7}, nil, proc.Mp())
			probe.Vecs[1] = testutil.MakeVarcharVector([]string{strings.Repeat("x", 256)}, nil, proc.Mp())
			probe.Vecs[2] = testutil.MakeInt32Vector([]int32{9}, nil, proc.Mp())
			probe.Vecs[3] = testutil.MakeVarcharVector([]string{strings.Repeat("y", 256)}, nil, proc.Mp())
			probe.SetRowCount(1)
			build := makeInt32LoopJoinBatch(proc.Mp(), []int32{7, 7, 7})
			join := &LoopJoin{
				NonEqCond:  tc.condition(t),
				LeftTypes:  []types.Type{int32Type, varcharType, int32Type, varcharType},
				RightTypes: []types.Type{int32Type},
			}
			account := installLoopJoinTestAllocation(t, join)
			require.NoError(t, join.Prepare(proc))
			join.ctr.joinBat, join.ctr.cfs = colexec.NewJoinBatch(probe, proc.Mp())
			calls := make([]int, len(join.ctr.cfs))
			for i, cf := range join.ctr.cfs {
				join.ctr.cfs[i] = func(dst, src *vector.Vector, row int64, count int) error {
					calls[i]++
					return cf(dst, src, row, count)
				}
			}

			vec, window, end, err := join.ctr.evalConditionWindow(join, proc, probe, 0, build, 0)
			require.NoError(t, err)
			require.Nil(t, window)
			require.Equal(t, build.RowCount(), end)
			require.NotNil(t, vec)
			require.Equal(t, build.RowCount(), join.ctr.joinBat.RowCount())
			require.Len(t, join.ctr.joinBat.Vecs, len(probe.Vecs))
			require.Equal(t, tc.expected, calls)
			for col, expectedCalls := range tc.expected {
				if expectedCalls > 0 {
					require.Equal(t, build.RowCount(), join.ctr.joinBat.Vecs[col].Length())
				} else {
					require.Zero(t, join.ctr.joinBat.Vecs[col].Length())
				}
			}

			join.Free(proc, false, nil)
			probe.Clean(proc.Mp())
			build.Clean(proc.Mp())
			require.Zero(t, account.Snapshot().Used)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestConditionProbeColumnsAndFallback(t *testing.T) {
	int32Type := types.T_int32.ToType()
	varcharType := types.T_varchar.ToType()
	functionExpr := func(args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: args}}}
	}
	literal := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}}
	nested := functionExpr(
		functionExpr(loopJoinIssueColumn(varcharType, 0, 2), literal),
		&plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0),
		}}}},
	)
	columns, safe := conditionProbeColumns(nested, 4, 1)
	require.True(t, safe)
	require.Equal(t, []int{0, 2}, columns, "nested cast-like functions and lists retain all probe refs")
	columns, safe = conditionProbeColumns(functionExpr(literal, loopJoinIssueColumn(int32Type, 1, 0)), 4, 1)
	require.True(t, safe)
	require.NotNil(t, columns)
	require.Empty(t, columns, "constants and build-only refs need no probe staging")
	for _, expr := range []*plan.Expr{
		nil,
		{Expr: &plan.Expr_Raw{Raw: &plan.RawColRef{}}},
		loopJoinIssueColumn(int32Type, 0, 4),
		loopJoinIssueColumn(int32Type, 1, -1),
		functionExpr(nil),
		{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 2}}},
	} {
		columns, safe = conditionProbeColumns(expr, 4, 1)
		require.False(t, safe)
		require.Nil(t, columns)
	}

	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	probe := batch.NewWithSize(2)
	probe.Vecs[0] = testutil.MakeInt32Vector([]int32{7}, nil, proc.Mp())
	probe.Vecs[1] = testutil.MakeVarcharVector([]string{"wide"}, nil, proc.Mp())
	probe.SetRowCount(1)
	join := &LoopJoin{}
	join.ctr.joinBat, join.ctr.cfs = colexec.NewJoinBatch(probe, proc.Mp())
	calls := make([]int, 2)
	for i, cf := range join.ctr.cfs {
		join.ctr.cfs[i] = func(dst, src *vector.Vector, row int64, count int) error {
			calls[i]++
			return cf(dst, src, row, count)
		}
	}
	require.NoError(t, join.ctr.setConditionBatchValues(probe, 0, 3))
	require.Equal(t, []int{1, 1}, calls, "unsafe or unknown metadata must use full staging")
	require.Equal(t, 3, join.ctr.joinBat.RowCount())
	join.Free(proc, false, nil)
	probe.Clean(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

type countingConditionParameter struct {
	vector.FunctionParameterWrapper[bool]
	reads int
}

func (p *countingConditionParameter) GetValue(idx uint64) (bool, bool) {
	p.reads++
	return p.FunctionParameterWrapper.GetValue(idx)
}

func TestLoopJoinConditionedInnerAdmissionHasLinearInspection(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7})
	const rowCount = 64
	buildValues := make([]int32, rowCount)
	for i := range buildValues {
		buildValues[i] = int32(8 + i)
	}
	build := makeInt32LoopJoinBatch(proc.Mp(), buildValues)
	condition := vector.NewVec(types.T_bool.ToType(), proc.Mp())
	require.NoError(t, vector.AppendMultiFixed(condition, true, false, rowCount, proc.Mp()))
	parameter := &countingConditionParameter{
		FunctionParameterWrapper: vector.GenerateFunctionFixedTypeParameter[bool](condition),
	}
	join := &LoopJoin{
		ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
		LeftTypes:  []types.Type{int32Type}, RightTypes: []types.Type{int32Type},
		JoinType: plan.Node_INNER,
	}
	account := installLoopJoinTestAllocation(t, join)
	join.ctr.resultBatchByteLimit = 1
	join.ctr.setProbeBatch(probe)
	require.NoError(t, join.resetResultBat(proc))

	var actual []int32
	for row := 0; row < rowCount; {
		admitted, matches, next := join.ctr.admittedConditionedInnerRun(
			join, probe, 0, build, parameter, 0, rowCount, row, 0)
		require.Equal(t, 1, admitted)
		require.Equal(t, row+1, next)
		if matches == 1 {
			require.NoError(t, join.ctr.appendJoinedRow(join, proc, probe, 0, build, row))
		} else {
			require.NoError(t, join.ctr.appendJoinedRange(join, proc, probe, 0, build, row, admitted))
		}
		join.ctr.resBat.SetRowCount(admitted)
		actual = append(actual, vector.GetFixedAtNoTypeCheck[int32](join.ctr.resBat.Vecs[1], 0))
		row = next
		require.NoError(t, join.resetResultBat(proc))
	}
	require.Equal(t, buildValues, actual)
	require.Equal(t, 2*rowCount-1, parameter.reads,
		"each tiny-cap admission may inspect only its row and one unadmitted successor")

	join.Free(proc, false, nil)
	condition.Free(proc.Mp())
	probe.Clean(proc.Mp())
	build.Clean(proc.Mp())
	require.Zero(t, account.Snapshot().Used)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestLoopJoinConditionedInnerUnmatchedNeedsNoResultBatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		null bool
	}{
		{name: "false"},
		{name: "NULL", null: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			condition := vector.NewVec(types.T_bool.ToType(), proc.Mp())
			t.Cleanup(func() {
				condition.Free(proc.Mp())
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			const rowCount = 8
			require.NoError(t, vector.AppendMultiFixed(condition, false, tc.null, rowCount, proc.Mp()))
			parameter := vector.GenerateFunctionFixedTypeParameter[bool](condition)
			ctr := &container{}
			for row := 0; row < rowCount; row++ {
				var admitted, matches, next int
				require.NotPanics(t, func() {
					admitted, matches, next = ctr.admittedConditionedInnerRun(
						nil, nil, 0, nil, parameter, 0, rowCount, row, 0)
				}, "false and NULL candidates must not inspect a result batch")
				require.Zero(t, admitted)
				require.Zero(t, matches)
				require.Equal(t, row+1, next)
			}
		})
	}
}

func TestLoopJoinConditionedInnerMaterializesDenseRuns(t *testing.T) {
	int32Type := types.T_int32.ToType()
	for _, tc := range []struct {
		name           string
		build          []int32
		nulls          []uint64
		expected       []int32
		expectedRanges int
	}{
		{name: "dense", build: []int32{8, 9, 10, 11}, expected: []int32{8, 9, 10, 11}, expectedRanges: 1},
		{name: "sparse runs", build: []int32{8, 1, 9, 10, 2, 11}, expected: []int32{8, 9, 10, 11}, expectedRanges: 1},
		{name: "null fallback", build: []int32{8, 9, 10, 11}, nulls: []uint64{1}, expected: []int32{8, 10, 11}, expectedRanges: 1},
		{name: "unmatched control", build: []int32{1, 2}, expectedRanges: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7})
			build := batch.NewWithSize(1)
			build.Vecs[0] = testutil.MakeInt32Vector(tc.build, tc.nulls, proc.Mp())
			build.SetRowCount(len(tc.build))
			join := &LoopJoin{
				NonEqCond: loopJoinIssuePredicate(t, "<", []types.Type{int32Type, int32Type},
					loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0)),
				ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
				LeftTypes:  []types.Type{int32Type},
				RightTypes: []types.Type{int32Type},
				JoinType:   plan.Node_INNER,
			}
			account := installLoopJoinTestAllocation(t, join)
			join.ctr.state = Probe
			join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
			join.ctr.mp.IncRef(1)
			join.AppendChild(colexec.NewMockOperator())
			require.NoError(t, join.Prepare(proc))
			join.ctr.setProbeBatch(probe)

			probeRanges, buildRanges := 0, 0
			probeCopy := join.ctr.probeCopy
			join.ctr.probeCopy = func(dst, src *vector.Vector, row int64, count int, mp *mpool.MPool) error {
				probeRanges++
				return probeCopy(dst, src, row, count, mp)
			}
			buildCopy := vector.GetUnionBatchFunction(build.Vecs)
			join.ctr.buildCopyBatch = build
			join.ctr.buildCopy = func(dst, src *vector.Vector, row int64, count int, flags []uint8, mp *mpool.MPool) error {
				buildRanges++
				return buildCopy(dst, src, row, count, flags, mp)
			}

			result, err := join.Call(proc)
			require.NoError(t, err)
			require.NotNil(t, result.Batch)
			require.Equal(t, len(tc.expected), result.Batch.RowCount())
			require.Equal(t, tc.expectedRanges, probeRanges)
			require.Equal(t, tc.expectedRanges, buildRanges)
			for row, expected := range tc.expected {
				require.Equal(t, int32(7), vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[0], row))
				require.Equal(t, expected, vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[1], row))
			}

			join.Free(proc, false, nil)
			freeTestChildren(join)
			probe.Clean(proc.Mp())
			require.Zero(t, account.Snapshot().Used)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestLoopJoinConditionedInnerRangeResumeMatchesRowOracle(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7})
	buildBatches := []*batch.Batch{
		makeInt32LoopJoinBatch(proc.Mp(), []int32{8, 1, 9, 10}),
		batch.NewWithSize(1),
	}
	buildBatches[1].Vecs[0] = testutil.MakeInt32Vector([]int32{2, 11, 12, 13}, []uint64{3}, proc.Mp())
	buildBatches[1].SetRowCount(4)
	join := &LoopJoin{
		NonEqCond: loopJoinIssuePredicate(t, "<", []types.Type{int32Type, int32Type},
			loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0)),
		ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
		LeftTypes:  []types.Type{int32Type}, RightTypes: []types.Type{int32Type},
		JoinType: plan.Node_INNER,
	}
	account := installLoopJoinTestAllocation(t, join)
	join.ctr.state = Probe
	join.ctr.resultBatchByteLimit = 1
	join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, buildBatches, proc.Mp())
	join.ctr.mp.IncRef(1)
	join.AppendChild(colexec.NewMockOperator())
	require.NoError(t, join.Prepare(proc))
	counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
	join.ctr.expr = counter
	join.ctr.setProbeBatch(probe)
	probeRanges := 0
	probeCopy := join.ctr.probeCopy
	join.ctr.probeCopy = func(dst, src *vector.Vector, row int64, count int, mp *mpool.MPool) error {
		probeRanges++
		return probeCopy(dst, src, row, count, mp)
	}

	var actual []int32
	for {
		result, err := join.Call(proc)
		require.NoError(t, err)
		if result.Batch == nil {
			break
		}
		require.Equal(t, 1, result.Batch.RowCount(), "the tiny byte cap must admit one row and resume")
		actual = append(actual, vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[1], 0))
	}
	require.Equal(t, []int32{8, 9, 10, 11, 12}, actual)
	require.Equal(t, 2, counter.evals, "each build-batch condition window is evaluated once across yields")
	require.Equal(t, 2, probeRanges, "only the first row of each two-row run needs a partial range")
	require.Nil(t, join.ctr.condVec)
	require.Nil(t, join.ctr.condWindow)
	require.Nil(t, join.ctr.probeCopy)

	join.Free(proc, false, nil)
	freeTestChildren(join)
	probe.Clean(proc.Mp())
	require.Zero(t, account.Snapshot().Used)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestLoopJoinConditionedInnerRangesAcrossConditionWindows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7})
	values := make([]int32, loopJoinConditionMaxWindowRows+2)
	for i := range values {
		values[i] = 1
	}
	copy(values[loopJoinConditionMaxWindowRows-2:], []int32{8, 9, 10, 11})
	build := makeInt32LoopJoinBatch(proc.Mp(), values)
	join := &LoopJoin{
		NonEqCond: loopJoinIssuePredicate(t, "<", []types.Type{int32Type, int32Type},
			loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0)),
		ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
		LeftTypes:  []types.Type{int32Type}, RightTypes: []types.Type{int32Type},
		JoinType: plan.Node_INNER,
	}
	account := installLoopJoinTestAllocation(t, join)
	join.ctr.state = Probe
	join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
	join.ctr.mp.IncRef(1)
	join.AppendChild(colexec.NewMockOperator())
	require.NoError(t, join.Prepare(proc))
	counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
	join.ctr.expr = counter
	join.ctr.setProbeBatch(probe)
	probeRanges := 0
	probeCopy := join.ctr.probeCopy
	join.ctr.probeCopy = func(dst, src *vector.Vector, row int64, count int, mp *mpool.MPool) error {
		probeRanges++
		return probeCopy(dst, src, row, count, mp)
	}
	result, err := join.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 4, result.Batch.RowCount())
	for row, expected := range []int32{8, 9, 10, 11} {
		require.Equal(t, expected, vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[1], row))
	}
	require.Equal(t, 2, counter.evals)
	require.Equal(t, 2, probeRanges, "each condition window owns an independent dense run")
	require.Nil(t, join.ctr.condVec)
	require.Nil(t, join.ctr.condWindow)

	join.Free(proc, false, nil)
	freeTestChildren(join)
	probe.Clean(proc.Mp())
	require.Zero(t, account.Snapshot().Used)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestLoopJoinConditionedInnerRangeCopyErrorCleansResume(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7})
	build := makeInt32LoopJoinBatch(proc.Mp(), []int32{8, 9, 10})
	join := &LoopJoin{
		NonEqCond: loopJoinIssuePredicate(t, "<", []types.Type{int32Type, int32Type},
			loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0)),
		ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
		LeftTypes:  []types.Type{int32Type}, RightTypes: []types.Type{int32Type},
		JoinType: plan.Node_INNER,
	}
	account := installLoopJoinTestAllocation(t, join)
	join.ctr.state = Probe
	join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
	join.ctr.mp.IncRef(1)
	join.AppendChild(colexec.NewMockOperator())
	require.NoError(t, join.Prepare(proc))
	join.ctr.setProbeBatch(probe)
	join.ctr.probeCopy = func(*vector.Vector, *vector.Vector, int64, int, *mpool.MPool) error {
		return moerr.NewInternalErrorNoCtx("injected range copy failure")
	}
	result, err := join.Call(proc)
	require.ErrorContains(t, err, "injected range copy failure")
	require.Nil(t, result.Batch)
	require.Nil(t, join.ctr.condVec)
	require.Nil(t, join.ctr.condWindow)
	require.False(t, join.ctr.conditionPending)
	require.False(t, join.ctr.probeMatched)
	require.Nil(t, join.ctr.probeCopy)
	require.Nil(t, join.ctr.buildCopy)

	join.Free(proc, true, err)
	freeTestChildren(join)
	probe.Clean(proc.Mp())
	require.Zero(t, account.Snapshot().Used)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func benchmarkLoopJoinConditionedInner(b *testing.B, probeColumns int) {
	benchmarkLoopJoinConditionedInnerBuild(b, probeColumns, 128, 128*32)
}

func benchmarkLoopJoinConditionedInnerBuild(
	b *testing.B, probeColumns, buildStart, expectedRows int,
) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	varcharType := types.T_varchar.ToType()
	condition := loopJoinIssuePredicate(b, "<", []types.Type{int32Type, int32Type},
		loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0))
	leftTypes := make([]types.Type, probeColumns)
	leftTypes[0] = int32Type
	for i := 1; i < probeColumns; i++ {
		leftTypes[i] = varcharType
	}
	resultCols := make([]colexec.ResultPos, probeColumns+1)
	for i := range probeColumns {
		resultCols[i] = colexec.NewResultPos(0, int32(i))
	}
	resultCols[probeColumns] = colexec.NewResultPos(1, 0)
	payload := strings.Repeat("p", 256)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		probe := batch.NewWithSize(probeColumns)
		ids := make([]int32, 128)
		for i := range ids {
			ids[i] = int32(i)
		}
		probe.Vecs[0] = testutil.MakeInt32Vector(ids, nil, proc.Mp())
		payloads := make([]string, len(ids))
		for i := range payloads {
			payloads[i] = payload
		}
		for i := 1; i < probeColumns; i++ {
			probe.Vecs[i] = testutil.MakeVarcharVector(payloads, nil, proc.Mp())
		}
		probe.SetRowCount(len(ids))
		buildIDs := make([]int32, 32)
		for i := range buildIDs {
			buildIDs[i] = int32(buildStart + i)
		}
		build := makeInt32LoopJoinBatch(proc.Mp(), buildIDs)
		join := &LoopJoin{
			NonEqCond: condition, ResultCols: resultCols,
			LeftTypes: leftTypes, RightTypes: []types.Type{int32Type}, JoinType: plan.Node_INNER,
		}
		account := installLoopJoinTestAllocation(b, join)
		join.ctr.state = Probe
		join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
		join.ctr.mp.IncRef(1)
		join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))
		require.NoError(b, join.Prepare(proc))
		rows := 0
		for {
			result, err := join.Call(proc)
			require.NoError(b, err)
			if result.Batch == nil {
				break
			}
			rows += result.Batch.RowCount()
		}
		require.Equal(b, expectedRows, rows)
		join.Free(proc, false, nil)
		freeTestChildren(join)
		require.NoError(b, join.ClearAllocationAccount(account))
	}
	b.StopTimer()
	proc.Free()
	require.Zero(b, proc.Mp().CurrNB())
}

func BenchmarkLoopJoinConditionStagingWide(b *testing.B) {
	benchmarkLoopJoinConditionedInner(b, 10)
}

func BenchmarkLoopJoinResultMaterializationNarrow(b *testing.B) {
	benchmarkLoopJoinConditionedInner(b, 1)
}

func BenchmarkLoopJoinConditionedInnerAllMissWide(b *testing.B) {
	benchmarkLoopJoinConditionedInnerBuild(b, 10, -32, 0)
}
