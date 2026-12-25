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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func verifyConditionMatcherAgainstOracle(t *testing.T, vec *vector.Vector, m conditionMatcher, length int) {
	t.Helper()
	if length == 0 {
		return
	}
	oracle := vector.GenerateFunctionFixedTypeParameter[bool](vec)
	for row := range length {
		match, isNull := m.matchAt(row)
		oracleVal, oracleNull := oracle.GetValue(uint64(row))
		require.Equal(t, !oracleNull && oracleVal, match, "row %d match mismatch", row)
		require.Equal(t, oracleNull, isNull, "row %d isNull mismatch", row)
	}
}

func TestConditionMatcherAllVectorForms(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer func() {
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}()

	t.Run("const true", func(t *testing.T) {
		vec, err := vector.NewConstFixed(types.T_bool.ToType(), true, 6, proc.Mp())
		require.NoError(t, err)
		defer vec.Free(proc.Mp())

		m := newConditionMatcher(vec)
		require.True(t, m.isConst)
		require.True(t, m.constVal)
		require.False(t, m.constNull)
		verifyConditionMatcherAgainstOracle(t, vec, m, 6)
	})

	t.Run("const false", func(t *testing.T) {
		vec, err := vector.NewConstFixed(types.T_bool.ToType(), false, 6, proc.Mp())
		require.NoError(t, err)
		defer vec.Free(proc.Mp())

		m := newConditionMatcher(vec)
		require.True(t, m.isConst)
		require.False(t, m.constVal)
		require.False(t, m.constNull)
		verifyConditionMatcherAgainstOracle(t, vec, m, 6)
	})

	t.Run("const null T_bool and T_any", func(t *testing.T) {
		for _, typ := range []types.Type{types.T_bool.ToType(), types.T_any.ToType()} {
			vec := vector.NewConstNull(typ, 6, proc.Mp())
			m := newConditionMatcher(vec)
			require.True(t, m.isConst)
			require.False(t, m.constVal)
			require.True(t, m.constNull)
			for row := range 6 {
				match, isNull := m.matchAt(row)
				require.False(t, match)
				require.True(t, isNull)
			}
			if typ.Oid == types.T_bool {
				verifyConditionMatcherAgainstOracle(t, vec, m, 6)
			}
			vec.Free(proc.Mp())
		}
	})

	t.Run("const with data[0]=true and nsp.Contains(0)", func(t *testing.T) {
		vec, err := vector.NewConstFixed(types.T_bool.ToType(), true, 6, proc.Mp())
		require.NoError(t, err)
		defer vec.Free(proc.Mp())
		vec.GetNulls().Add(0)
		require.True(t, vec.IsConstNull())

		m := newConditionMatcher(vec)
		require.True(t, m.isConst)
		require.False(t, m.constVal)
		require.True(t, m.constNull)
		verifyConditionMatcherAgainstOracle(t, vec, m, 6)
	})

	t.Run("empty flat vector", func(t *testing.T) {
		vec := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		defer vec.Free(proc.Mp())
		m := newConditionMatcher(vec)
		require.False(t, m.isConst)
		require.Nil(t, m.nulls)
		require.Empty(t, m.values)
	})

	t.Run("flat without nulls", func(t *testing.T) {
		vec := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		defer vec.Free(proc.Mp())
		expected := []bool{true, false, true, false, true}
		for _, v := range expected {
			require.NoError(t, vector.AppendFixed(vec, v, false, proc.Mp()))
		}
		m := newConditionMatcher(vec)
		require.False(t, m.isConst)
		require.Nil(t, m.nulls)
		verifyConditionMatcherAgainstOracle(t, vec, m, len(expected))
	})

	t.Run("flat with nulls masks dirty true bits", func(t *testing.T) {
		vec := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		defer vec.Free(proc.Mp())
		require.NoError(t, vector.AppendMultiFixed(vec, true, false, 6, proc.Mp()))
		vec.GetNulls().Add(1)
		vec.GetNulls().Add(4)
		cols := vector.MustFixedColWithTypeCheck[bool](vec)
		cols[2] = false

		m := newConditionMatcher(vec)
		require.False(t, m.isConst)
		require.NotNil(t, m.nulls)
		verifyConditionMatcherAgainstOracle(t, vec, m, 6)
	})

	t.Run("flat with shifted read-only Window nulls across 64-bit word boundary", func(t *testing.T) {
		vec := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		defer vec.Free(proc.Mp())
		const total = 140
		require.NoError(t, vector.AppendMultiFixed(vec, true, false, total, proc.Mp()))
		cols := vector.MustFixedColWithTypeCheck[bool](vec)
		// Set nulls before, at, and across the 64-bit word boundary (63, 64, 65, 127, 128, 129)
		for _, idx := range []uint64{10, 63, 64, 65, 100, 127, 128, 129} {
			vec.GetNulls().Add(idx)
		}
		cols[66] = false
		cols[130] = false

		win, err := vec.Window(65, 135)
		require.NoError(t, err)
		defer win.Free(proc.Mp())

		m := newConditionMatcher(win)
		require.False(t, m.isConst)
		require.NotNil(t, m.nulls)
		verifyConditionMatcherAgainstOracle(t, win, m, win.Length())
	})

	t.Run("flat Window with nulls only outside window uses nil nulls fast path", func(t *testing.T) {
		vec := vector.NewVec(types.T_bool.ToType(), proc.Mp())
		defer vec.Free(proc.Mp())
		const total = 140
		require.NoError(t, vector.AppendMultiFixed(vec, true, false, total, proc.Mp()))
		vec.GetNulls().Add(2)
		vec.GetNulls().Add(138)
		cols := vector.MustFixedColWithTypeCheck[bool](vec)
		cols[20] = false

		win, err := vec.Window(10, 130)
		require.NoError(t, err)
		defer win.Free(proc.Mp())

		m := newConditionMatcher(win)
		require.False(t, m.isConst)
		require.Nil(t, m.nulls)
		verifyConditionMatcherAgainstOracle(t, win, m, win.Length())
	})
}

func TestConditionMatcherReusedAcrossResumeAndClearedOnLifecycle(t *testing.T) {
	int32Type := types.T_int32.ToType()
	for _, joinType := range []plan.Node_JoinType{
		plan.Node_INNER,
		plan.Node_LEFT,
		plan.Node_OUTER,
	} {
		t.Run(joinType.String(), func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7})
			build := batch.NewWithSize(1)
			build.Vecs[0] = testutil.MakeInt32Vector([]int32{8, 1, 9, 10, 2}, []uint64{4}, proc.Mp())
			build.SetRowCount(5)

			join := &LoopJoin{
				NonEqCond: loopJoinIssuePredicate(t, "<", []types.Type{int32Type, int32Type},
					loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0)),
				ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
				LeftTypes:  []types.Type{int32Type},
				RightTypes: []types.Type{int32Type},
				JoinType:   joinType,
			}
			account := installLoopJoinTestAllocation(t, join)
			join.ctr.state = Probe
			join.ctr.resultBatchByteLimit = 1
			join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
			join.ctr.mp.IncRef(1)
			join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))
			require.NoError(t, join.Prepare(proc))
			if joinType == plan.Node_OUTER {
				require.NoError(t, join.ctr.initRightMatchedBitmap(join, proc))
			}
			counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
			join.ctr.expr = counter

			var actualRight []int32
			var actualRightNull []bool
			var cachedVec *vector.Vector
			var cachedMatcher conditionMatcher
			yields := 0

			for {
				result, err := join.Call(proc)
				require.NoError(t, err)
				if result.Batch == nil {
					break
				}
				for r := 0; r < result.Batch.RowCount(); r++ {
					isNull := result.Batch.Vecs[1].IsNull(uint64(r))
					actualRightNull = append(actualRightNull, isNull)
					if isNull {
						actualRight = append(actualRight, 0)
					} else {
						actualRight = append(actualRight, vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[1], r))
					}
				}
				if join.ctr.condVec != nil {
					yields++
					if cachedVec == nil {
						cachedVec = join.ctr.condVec
						cachedMatcher = join.ctr.condMatcher
						require.NotNil(t, cachedMatcher.nulls)
						require.NotEmpty(t, cachedMatcher.values)
					} else {
						require.Same(t, cachedVec, join.ctr.condVec)
						require.Same(t, cachedMatcher.nulls, join.ctr.condMatcher.nulls)
						require.Len(t, join.ctr.condMatcher.values, len(cachedMatcher.values))
						require.Same(t, &cachedMatcher.values[0], &join.ctr.condMatcher.values[0])
						require.Equal(t, cachedMatcher.isConst, join.ctr.condMatcher.isConst)
						require.Equal(t, cachedMatcher.constVal, join.ctr.condMatcher.constVal)
						require.Equal(t, cachedMatcher.constNull, join.ctr.condMatcher.constNull)
					}
				}
			}

			require.Equal(t, 1, counter.evals, "single window must be evaluated once across yields")
			require.GreaterOrEqual(t, yields, 2, "must yield multiple times within the same window")
			require.Nil(t, join.ctr.condVec)
			require.Zero(t, join.ctr.condMatcher)

			switch joinType {
			case plan.Node_INNER, plan.Node_LEFT:
				require.Equal(t, []int32{8, 9, 10}, actualRight)
				require.Equal(t, []bool{false, false, false}, actualRightNull)
			case plan.Node_OUTER:
				require.Equal(t, []int32{8, 9, 10, 1, 0}, actualRight)
				require.Equal(t, []bool{false, false, false, false, true}, actualRightNull)
			}

			join.Reset(proc, false, nil)
			require.Zero(t, join.ctr.condMatcher)
			join.Free(proc, false, nil)
			require.Zero(t, join.ctr.condMatcher)
			freeTestChildren(join)
			require.NoError(t, join.ClearAllocationAccount(account))
			require.Zero(t, account.Snapshot().Used)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestConditionMatcherClearedOnCancelAndError(t *testing.T) {
	int32Type := types.T_int32.ToType()
	t.Run("cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		proc.Ctx = ctx
		probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7})
		build := makeInt32LoopJoinBatch(proc.Mp(), []int32{8, 9, 10})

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
		join.ctr.resultBatchByteLimit = 1
		join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
		join.ctr.mp.IncRef(1)
		join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))
		require.NoError(t, join.Prepare(proc))

		res, err := join.Call(proc)
		require.NoError(t, err)
		require.NotNil(t, res.Batch)
		require.NotNil(t, join.ctr.condVec)
		require.NotZero(t, join.ctr.condMatcher)

		cancel()
		res, err = join.Call(proc)
		require.Error(t, err)
		require.Nil(t, res.Batch)
		require.Nil(t, join.ctr.condVec)
		require.Zero(t, join.ctr.condMatcher)

		join.Free(proc, true, err)
		freeTestChildren(join)
		require.NoError(t, join.ClearAllocationAccount(account))
		require.Zero(t, account.Snapshot().Used)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	t.Run("eval error", func(t *testing.T) {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7, 8})
		build := makeInt32LoopJoinBatch(proc.Mp(), []int32{9, 10})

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
		join.ctr.resultBatchByteLimit = 1
		join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
		join.ctr.mp.IncRef(1)
		join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))
		require.NoError(t, join.Prepare(proc))
		join.ctr.expr = &failingLoopJoinExpression{delegate: join.ctr.expr, failAt: 2}

		res, err := join.Call(proc)
		require.NoError(t, err)
		require.NotNil(t, res.Batch)
		require.NotNil(t, join.ctr.condVec)
		require.NotZero(t, join.ctr.condMatcher)

		res, err = join.Call(proc)
		require.NoError(t, err)
		require.NotNil(t, res.Batch)

		res, err = join.Call(proc)
		require.ErrorContains(t, err, "injected loop join eval failure")
		require.Nil(t, res.Batch)
		require.Nil(t, join.ctr.condVec)
		require.Zero(t, join.ctr.condMatcher)

		join.Free(proc, true, err)
		freeTestChildren(join)
		require.NoError(t, join.ClearAllocationAccount(account))
		require.Zero(t, account.Snapshot().Used)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	t.Run("error while condMatcher is active clears state", func(t *testing.T) {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{7})
		build := makeInt32LoopJoinBatch(proc.Mp(), []int32{8, 9, 10})

		join := &LoopJoin{
			NonEqCond: loopJoinIssuePredicate(t, "<", []types.Type{int32Type, int32Type},
				loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0)),
			ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
			LeftTypes:  []types.Type{int32Type},
			RightTypes: []types.Type{int32Type},
			JoinType:   plan.Node_LEFT,
		}
		account := installLoopJoinTestAllocation(t, join)
		join.ctr.state = Probe
		join.ctr.resultBatchByteLimit = 1
		join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
		join.ctr.mp.IncRef(1)
		join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))
		require.NoError(t, join.Prepare(proc))

		res, err := join.Call(proc)
		require.NoError(t, err)
		require.NotNil(t, res.Batch)
		require.NotNil(t, join.ctr.condVec)
		require.NotZero(t, join.ctr.condMatcher)

		// Corrupt condProbeIdx to simulate stale resume error while condMatcher is active.
		join.ctr.condProbeIdx = -1
		res, err = join.Call(proc)
		require.ErrorContains(t, err, "stale condition resume state")
		require.Nil(t, res.Batch)
		require.Nil(t, join.ctr.condVec)
		require.Zero(t, join.ctr.condMatcher)

		join.Free(proc, true, err)
		freeTestChildren(join)
		require.NoError(t, join.ClearAllocationAccount(account))
		require.Zero(t, account.Snapshot().Used)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
}

func TestConditionMatcherPairConditionSuspendResume(t *testing.T) {
	int32Type := types.T_int32.ToType()
	for _, tc := range []struct {
		name      string
		joinType  plan.Node_JoinType
		nullAware bool
		byteLimit int
	}{
		{name: "INNER", joinType: plan.Node_INNER},
		{name: "LEFT", joinType: plan.Node_LEFT},
		{name: "LEFT_ByteLimitYield", joinType: plan.Node_LEFT, byteLimit: 1},
		{name: "MARK", joinType: plan.Node_MARK},
		{name: "ANTI_NullAware", joinType: plan.Node_ANTI, nullAware: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{1, 2, 3})
			build := makeInt32LoopJoinBatch(proc.Mp(), []int32{10, 20})

			var resVec *vector.Vector
			defer func() {
				if resVec != nil {
					resVec.Free(proc.Mp())
				}
			}()

			pairCalls := 0
			resultCols := []colexec.ResultPos{colexec.NewResultPos(0, 0)}
			switch tc.joinType {
			case plan.Node_INNER, plan.Node_LEFT:
				resultCols = append(resultCols, colexec.NewResultPos(1, 0))
			case plan.Node_MARK:
				resultCols = append(resultCols, colexec.NewResultPos(-1, 0))
			}

			join := &LoopJoin{
				JoinType:   tc.joinType,
				NullAware:  tc.nullAware,
				ResultCols: resultCols,
				LeftTypes:  []types.Type{int32Type},
				RightTypes: []types.Type{int32Type},
				PairCondition: func(p *process.Process, inBat *batch.Batch, probeRow int, buildBat *batch.Batch, buildRow int) (*vector.Vector, error) {
					pairCalls++
					if pairCalls%2 == 1 {
						return nil, nil
					}
					if resVec != nil {
						resVec.Free(p.Mp())
						resVec = nil
					}
					pVal := vector.GetFixedAtNoTypeCheck[int32](inBat.Vecs[0], probeRow)
					bVal := vector.GetFixedAtNoTypeCheck[int32](buildBat.Vecs[0], buildRow)
					switch pVal {
					case 1:
						var err error
						resVec, err = vector.NewConstFixed(types.T_bool.ToType(), bVal == 10, 1, p.Mp())
						return resVec, err
					case 2:
						if bVal == 10 {
							resVec = vector.NewConstNull(types.T_bool.ToType(), 1, p.Mp())
							return resVec, nil
						}
						var err error
						resVec, err = vector.NewConstFixed(types.T_bool.ToType(), false, 1, p.Mp())
						return resVec, err
					default:
						var err error
						resVec, err = vector.NewConstFixed(types.T_bool.ToType(), false, 1, p.Mp())
						return resVec, err
					}
				},
			}
			account := installLoopJoinTestAllocation(t, join)
			join.ctr.state = Probe
			if tc.byteLimit > 0 {
				join.ctr.resultBatchByteLimit = tc.byteLimit
			}
			join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
			join.ctr.mp.IncRef(1)
			join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))
			require.NoError(t, join.Prepare(proc))

			var gotProbe []int32
			var gotSecond []int32
			var gotSecondNull []bool
			var gotMark []bool
			yieldCount := 0
			batchYields := 0
			for {
				res, err := join.Call(proc)
				require.NoError(t, err)
				if res.Status == vm.ExecYield {
					yieldCount++
					continue
				}
				if res.Batch == nil {
					break
				}
				if tc.byteLimit > 0 {
					batchYields++
				}
				for r := 0; r < res.Batch.RowCount(); r++ {
					gotProbe = append(gotProbe, vector.GetFixedAtNoTypeCheck[int32](res.Batch.Vecs[0], r))
					switch tc.joinType {
					case plan.Node_INNER, plan.Node_LEFT:
						isNull := res.Batch.Vecs[1].IsNull(uint64(r))
						gotSecondNull = append(gotSecondNull, isNull)
						if isNull {
							gotSecond = append(gotSecond, 0)
						} else {
							gotSecond = append(gotSecond, vector.GetFixedAtNoTypeCheck[int32](res.Batch.Vecs[1], r))
						}
					case plan.Node_MARK:
						isNull := res.Batch.Vecs[1].IsNull(uint64(r))
						gotSecondNull = append(gotSecondNull, isNull)
						if isNull {
							gotMark = append(gotMark, false)
						} else {
							gotMark = append(gotMark, vector.GetFixedAtNoTypeCheck[bool](res.Batch.Vecs[1], r))
						}
					}
				}
			}

			require.Positive(t, yieldCount)
			// INNER/LEFT scan all 3*2=6 pairs (12 calls with 1 suspend each);
			// MARK/ANTI stopAfter=1 short-circuit probe 1 on buildRow 0 (10 calls).
			expectedPairCalls := 12
			if tc.joinType == plan.Node_MARK || tc.joinType == plan.Node_ANTI {
				expectedPairCalls = 10
			}
			require.Equal(t, expectedPairCalls, pairCalls)
			if tc.byteLimit > 0 {
				require.GreaterOrEqual(t, batchYields, 3)
			}
			require.Zero(t, join.ctr.condMatcher)
			require.Nil(t, join.ctr.condVec)

			switch tc.joinType {
			case plan.Node_INNER:
				require.Equal(t, []int32{1}, gotProbe)
				require.Equal(t, []int32{10}, gotSecond)
			case plan.Node_LEFT:
				require.Equal(t, []int32{1, 2, 3}, gotProbe)
				require.Equal(t, []int32{10, 0, 0}, gotSecond)
				require.Equal(t, []bool{false, true, true}, gotSecondNull)
			case plan.Node_MARK:
				require.Equal(t, []int32{1, 2, 3}, gotProbe)
				require.Equal(t, []bool{true, false, false}, gotMark)
				require.Equal(t, []bool{false, true, false}, gotSecondNull)
			case plan.Node_ANTI:
				require.Equal(t, []int32{3}, gotProbe)
			}

			if resVec != nil {
				resVec.Free(proc.Mp())
				resVec = nil
			}
			join.Free(proc, false, nil)
			freeTestChildren(join)
			require.NoError(t, join.ClearAllocationAccount(account))
			require.Zero(t, account.Snapshot().Used)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestConditionMatcherAllJoinTypesSemantics(t *testing.T) {
	int32Type := types.T_int32.ToType()
	boolLit := func(val bool) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: val}}},
		}
	}
	boolNullLit := func() *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		}
	}
	nullableEqCond := func(t testing.TB) *plan.Expr {
		return loopJoinIssuePredicate(t, "=", []types.Type{int32Type, int32Type},
			loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0))
	}

	type outputRow struct {
		left      int32
		leftNull  bool
		right     int32
		rightNull bool
		mark      bool
		markNull  bool
	}
	collectRows := func(t *testing.T, join *LoopJoin, proc *process.Process, joinType plan.Node_JoinType) []outputRow {
		t.Helper()
		var rows []outputRow
		for {
			res, err := join.Call(proc)
			require.NoError(t, err)
			if res.Batch == nil {
				break
			}
			for r := 0; r < res.Batch.RowCount(); r++ {
				var row outputRow
				row.leftNull = res.Batch.Vecs[0].IsNull(uint64(r))
				if !row.leftNull {
					row.left = vector.GetFixedAtNoTypeCheck[int32](res.Batch.Vecs[0], r)
				}
				switch joinType {
				case plan.Node_INNER, plan.Node_LEFT, plan.Node_OUTER, plan.Node_SINGLE:
					row.rightNull = res.Batch.Vecs[1].IsNull(uint64(r))
					if !row.rightNull {
						row.right = vector.GetFixedAtNoTypeCheck[int32](res.Batch.Vecs[1], r)
					}
				case plan.Node_MARK:
					row.markNull = res.Batch.Vecs[1].IsNull(uint64(r))
					if !row.markNull {
						row.mark = vector.GetFixedAtNoTypeCheck[bool](res.Batch.Vecs[1], r)
					}
				}
				rows = append(rows, row)
			}
		}
		return rows
	}

	type joinSpec struct {
		name      string
		joinType  plan.Node_JoinType
		nullAware bool
	}
	specs := []joinSpec{
		{name: "INNER", joinType: plan.Node_INNER},
		{name: "LEFT", joinType: plan.Node_LEFT},
		{name: "OUTER", joinType: plan.Node_OUTER},
		{name: "SEMI", joinType: plan.Node_SEMI},
		{name: "ANTI", joinType: plan.Node_ANTI},
		{name: "ANTI_NullAware", joinType: plan.Node_ANTI, nullAware: true},
		{name: "MARK", joinType: plan.Node_MARK},
		{name: "SINGLE", joinType: plan.Node_SINGLE},
	}

	for _, condMode := range []string{"unconditional", "const_true", "const_false", "const_null", "nullable_bool"} {
		for _, spec := range specs {
			t.Run(condMode+"/"+spec.name, func(t *testing.T) {
				if spec.joinType == plan.Node_SINGLE && (condMode == "const_true" || condMode == "unconditional") {
					proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
					probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{1})
					build := makeInt32LoopJoinBatch(proc.Mp(), []int32{1, 2})
					var cond *plan.Expr
					if condMode == "const_true" {
						cond = boolLit(true)
					}
					join := &LoopJoin{
						NonEqCond:  cond,
						ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
						LeftTypes:  []types.Type{int32Type},
						RightTypes: []types.Type{int32Type},
						JoinType:   plan.Node_SINGLE,
					}
					account := installLoopJoinTestAllocation(t, join)
					join.ctr.state = Probe
					join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
					join.ctr.mp.IncRef(1)
					join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))
					require.NoError(t, join.Prepare(proc))
					_, err := join.Call(proc)
					require.Error(t, err)
					require.Nil(t, join.ctr.condVec)
					require.Zero(t, join.ctr.condMatcher)
					join.Free(proc, true, err)
					freeTestChildren(join)
					require.NoError(t, join.ClearAllocationAccount(account))
					require.Zero(t, account.Snapshot().Used)
					proc.Free()
					require.Zero(t, proc.Mp().CurrNB())
					return
				}

				proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
				var probeVals, buildVals []int32
				var probeNulls, buildNulls []uint64
				var cond *plan.Expr
				switch condMode {
				case "unconditional":
					probeVals = []int32{1}
					buildVals = []int32{10, 20}
					cond = nil
				case "const_true":
					probeVals = []int32{1}
					buildVals = []int32{10, 20}
					cond = boolLit(true)
				case "const_false":
					probeVals = []int32{1}
					buildVals = []int32{10, 20}
					cond = boolLit(false)
				case "const_null":
					probeVals = []int32{1}
					buildVals = []int32{10, 20}
					cond = boolNullLit()
				case "nullable_bool":
					probeVals = []int32{1, 2, 3}
					probeNulls = []uint64{2}
					buildVals = []int32{1, 9}
					buildNulls = []uint64{1}
					cond = nullableEqCond(t)
				}

				probe := batch.NewWithSize(1)
				probe.Vecs[0] = testutil.MakeInt32Vector(probeVals, probeNulls, proc.Mp())
				probe.SetRowCount(len(probeVals))
				build := batch.NewWithSize(1)
				build.Vecs[0] = testutil.MakeInt32Vector(buildVals, buildNulls, proc.Mp())
				build.SetRowCount(len(buildVals))

				resultCols := []colexec.ResultPos{colexec.NewResultPos(0, 0)}
				switch spec.joinType {
				case plan.Node_INNER, plan.Node_LEFT, plan.Node_OUTER, plan.Node_SINGLE:
					resultCols = append(resultCols, colexec.NewResultPos(1, 0))
				case plan.Node_MARK:
					resultCols = append(resultCols, colexec.NewResultPos(-1, 0))
				}

				join := &LoopJoin{
					NonEqCond:  cond,
					ResultCols: resultCols,
					LeftTypes:  []types.Type{int32Type},
					RightTypes: []types.Type{int32Type},
					JoinType:   spec.joinType,
					NullAware:  spec.nullAware,
				}
				account := installLoopJoinTestAllocation(t, join)
				join.ctr.state = Probe
				join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
				join.ctr.mp.IncRef(1)
				join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))
				require.NoError(t, join.Prepare(proc))
				if spec.joinType == plan.Node_OUTER {
					require.NoError(t, join.ctr.initRightMatchedBitmap(join, proc))
				}

				got := collectRows(t, join, proc, spec.joinType)

				switch condMode {
				case "unconditional", "const_true":
					switch spec.joinType {
					case plan.Node_INNER, plan.Node_LEFT, plan.Node_OUTER:
						require.Equal(t, []outputRow{
							{left: 1, right: 10},
							{left: 1, right: 20},
						}, got)
					case plan.Node_SEMI:
						require.Equal(t, []outputRow{{left: 1}}, got)
					case plan.Node_MARK:
						require.Equal(t, []outputRow{{left: 1, mark: true}}, got)
					case plan.Node_ANTI:
						require.Empty(t, got)
					}
				case "const_false":
					switch spec.joinType {
					case plan.Node_INNER, plan.Node_SEMI:
						require.Empty(t, got)
					case plan.Node_LEFT, plan.Node_SINGLE:
						require.Equal(t, []outputRow{{left: 1, rightNull: true}}, got)
					case plan.Node_ANTI:
						require.Equal(t, []outputRow{{left: 1}}, got)
					case plan.Node_MARK:
						require.Equal(t, []outputRow{{left: 1, mark: false}}, got)
					case plan.Node_OUTER:
						require.Equal(t, []outputRow{
							{left: 1, rightNull: true},
							{leftNull: true, right: 10},
							{leftNull: true, right: 20},
						}, got)
					}
				case "const_null":
					switch spec.joinType {
					case plan.Node_INNER, plan.Node_SEMI:
						require.Empty(t, got)
					case plan.Node_LEFT, plan.Node_SINGLE:
						require.Equal(t, []outputRow{{left: 1, rightNull: true}}, got)
					case plan.Node_MARK:
						require.Equal(t, []outputRow{{left: 1, markNull: true}}, got)
					case plan.Node_OUTER:
						require.Equal(t, []outputRow{
							{left: 1, rightNull: true},
							{leftNull: true, right: 10},
							{leftNull: true, right: 20},
						}, got)
					case plan.Node_ANTI:
						if spec.nullAware {
							require.Empty(t, got)
						} else {
							require.Equal(t, []outputRow{{left: 1}}, got)
						}
					}
				case "nullable_bool":
					switch spec.joinType {
					case plan.Node_INNER:
						require.Equal(t, []outputRow{{left: 1, right: 1}}, got)
					case plan.Node_LEFT, plan.Node_SINGLE:
						require.Equal(t, []outputRow{
							{left: 1, right: 1},
							{left: 2, rightNull: true},
							{leftNull: true, rightNull: true},
						}, got)
					case plan.Node_OUTER:
						require.Equal(t, []outputRow{
							{left: 1, right: 1},
							{left: 2, rightNull: true},
							{leftNull: true, rightNull: true},
							{leftNull: true, rightNull: true},
						}, got)
					case plan.Node_SEMI:
						require.Equal(t, []outputRow{{left: 1}}, got)
					case plan.Node_MARK:
						require.Equal(t, []outputRow{
							{left: 1, mark: true},
							{left: 2, markNull: true},
							{leftNull: true, markNull: true},
						}, got)
					case plan.Node_ANTI:
						if spec.nullAware {
							require.Empty(t, got)
						} else {
							require.Equal(t, []outputRow{
								{left: 2},
								{leftNull: true},
							}, got)
						}
					}
				}

				require.Nil(t, join.ctr.condVec)
				require.Zero(t, join.ctr.condMatcher)
				join.Free(proc, false, nil)
				freeTestChildren(join)
				require.NoError(t, join.ClearAllocationAccount(account))
				require.Zero(t, account.Snapshot().Used)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
		}
	}
}

func benchmarkConditionMatcherInnerSize(b *testing.B, probeRows, buildRows int) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	condition := loopJoinIssuePredicate(b, "<", []types.Type{int32Type, int32Type},
		loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0))
	probeIDs := make([]int32, probeRows)
	for i := range probeIDs {
		probeIDs[i] = int32(i)
	}
	buildIDs := make([]int32, buildRows)
	for i := range buildIDs {
		if i%2 == 0 {
			buildIDs[i] = int32(probeRows + i)
		} else {
			buildIDs[i] = -1
		}
	}
	probe := makeInt32LoopJoinBatch(proc.Mp(), probeIDs)
	build := makeInt32LoopJoinBatch(proc.Mp(), buildIDs)
	defer func() {
		probe.Clean(proc.Mp())
		proc.Free()
		require.Zero(b, proc.Mp().CurrNB())
	}()

	join := &LoopJoin{
		NonEqCond:  condition,
		ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
		LeftTypes:  []types.Type{int32Type},
		RightTypes: []types.Type{int32Type},
		JoinType:   plan.Node_INNER,
	}
	account := installLoopJoinTestAllocation(b, join)
	join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
	join.ctr.mp.IncRef(1)
	defer func() {
		join.Free(proc, false, nil)
		require.NoError(b, join.ClearAllocationAccount(account))
	}()
	require.NoError(b, join.Prepare(proc))

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		join.ctr.state = Probe
		join.ctr.probeIdx = 0
		join.ctr.batIdx = 0
		join.ctr.batRowIdx = 0
		join.ctr.clearProbeResume()
		join.ctr.setProbeBatch(probe)
		rows := 0
		for {
			require.NoError(b, join.resetResultBat(proc))
			var res vm.CallResult
			err := join.ctr.probe(join, proc, &res)
			require.NoError(b, err)
			if res.Batch == nil {
				break
			}
			rows += res.Batch.RowCount()
			if join.ctr.inBat == nil {
				break
			}
		}
		require.Equal(b, probeRows*(buildRows/2), rows)
	}
	b.StopTimer()
}

func BenchmarkLoopJoinConditionMatcherInner(b *testing.B) {
	b.Run("64x8192", func(b *testing.B) {
		benchmarkConditionMatcherInnerSize(b, 64, 8192)
	})
	b.Run("64x16384", func(b *testing.B) {
		benchmarkConditionMatcherInnerSize(b, 64, 16384)
	})
}

func BenchmarkLoopJoinConditionMatcherResumeYield(b *testing.B) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	condition := loopJoinIssuePredicate(b, "<", []types.Type{int32Type, int32Type},
		loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0))
	probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{1, 2, 3, 4})
	buildIDs := make([]int32, 256)
	for i := range buildIDs {
		buildIDs[i] = int32(10 + i)
	}
	build := makeInt32LoopJoinBatch(proc.Mp(), buildIDs)
	defer func() {
		probe.Clean(proc.Mp())
		proc.Free()
		require.Zero(b, proc.Mp().CurrNB())
	}()

	join := &LoopJoin{
		NonEqCond:  condition,
		ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
		LeftTypes:  []types.Type{int32Type},
		RightTypes: []types.Type{int32Type},
		JoinType:   plan.Node_INNER,
	}
	account := installLoopJoinTestAllocation(b, join)
	join.ctr.resultBatchByteLimit = 1
	join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
	join.ctr.mp.IncRef(1)
	defer func() {
		join.Free(proc, false, nil)
		require.NoError(b, join.ClearAllocationAccount(account))
	}()
	require.NoError(b, join.Prepare(proc))

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		join.ctr.state = Probe
		join.ctr.probeIdx = 0
		join.ctr.batIdx = 0
		join.ctr.batRowIdx = 0
		join.ctr.clearProbeResume()
		join.ctr.setProbeBatch(probe)
		rows := 0
		for {
			require.NoError(b, join.resetResultBat(proc))
			var res vm.CallResult
			err := join.ctr.probe(join, proc, &res)
			require.NoError(b, err)
			if res.Batch == nil {
				break
			}
			rows += res.Batch.RowCount()
			if join.ctr.inBat == nil {
				break
			}
		}
		require.Equal(b, 4*256, rows)
	}
	b.StopTimer()
}

func BenchmarkLoopJoinConditionMatcherPairCondition(b *testing.B) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	probe := makeInt32LoopJoinBatch(proc.Mp(), []int32{1, 2, 3, 4, 5, 6, 7, 8})
	build := makeInt32LoopJoinBatch(proc.Mp(), []int32{1, 2, 3, 4, 5, 6, 7, 8})
	pairVec, err := vector.NewConstFixed(types.T_bool.ToType(), true, 1, proc.Mp())
	require.NoError(b, err)
	defer func() {
		pairVec.Free(proc.Mp())
		probe.Clean(proc.Mp())
		proc.Free()
		require.Zero(b, proc.Mp().CurrNB())
	}()

	join := &LoopJoin{
		JoinType:   plan.Node_INNER,
		ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
		LeftTypes:  []types.Type{int32Type},
		RightTypes: []types.Type{int32Type},
		PairCondition: func(*process.Process, *batch.Batch, int, *batch.Batch, int) (*vector.Vector, error) {
			return pairVec, nil
		},
	}
	account := installLoopJoinTestAllocation(b, join)
	join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
	join.ctr.mp.IncRef(1)
	defer func() {
		join.Free(proc, false, nil)
		require.NoError(b, join.ClearAllocationAccount(account))
	}()
	require.NoError(b, join.Prepare(proc))

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		join.ctr.state = Probe
		join.ctr.probeIdx = 0
		join.ctr.batIdx = 0
		join.ctr.batRowIdx = 0
		join.ctr.clearProbeResume()
		join.ctr.setProbeBatch(probe)
		require.NoError(b, join.resetResultBat(proc))
		var res vm.CallResult
		require.NoError(b, join.ctr.probe(join, proc, &res))
		require.Equal(b, 64, res.Batch.RowCount())
	}
	b.StopTimer()
}

func BenchmarkLoopJoinConditionMatcherScanProbe(b *testing.B) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	int32Type := types.T_int32.ToType()
	condition := loopJoinIssuePredicate(b, "<", []types.Type{int32Type, int32Type},
		loopJoinIssueColumn(int32Type, 0, 0), loopJoinIssueColumn(int32Type, 1, 0))
	probeIDs := make([]int32, 64)
	for i := range probeIDs {
		probeIDs[i] = int32(1000 + i)
	}
	buildIDs := make([]int32, 512)
	for i := range buildIDs {
		buildIDs[i] = int32(i)
	}
	probe := makeInt32LoopJoinBatch(proc.Mp(), probeIDs)
	build := makeInt32LoopJoinBatch(proc.Mp(), buildIDs)
	defer func() {
		probe.Clean(proc.Mp())
		proc.Free()
		require.Zero(b, proc.Mp().CurrNB())
	}()

	join := &LoopJoin{
		NonEqCond:  condition,
		ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0)},
		LeftTypes:  []types.Type{int32Type},
		RightTypes: []types.Type{int32Type},
		JoinType:   plan.Node_SEMI,
	}
	account := installLoopJoinTestAllocation(b, join)
	join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, proc.Mp())
	join.ctr.mp.IncRef(1)
	defer func() {
		join.Free(proc, false, nil)
		require.NoError(b, join.ClearAllocationAccount(account))
	}()
	require.NoError(b, join.Prepare(proc))

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		join.ctr.state = Probe
		join.ctr.probeIdx = 0
		join.ctr.batIdx = 0
		join.ctr.batRowIdx = 0
		join.ctr.clearProbeResume()
		join.ctr.setProbeBatch(probe)
		require.NoError(b, join.resetResultBat(proc))
		var res vm.CallResult
		require.NoError(b, join.ctr.probe(join, proc, &res))
		require.Zero(b, res.Batch.RowCount())
	}
	b.StopTimer()
}
