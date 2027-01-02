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

package timewin

import (
	"bytes"
	"math"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	planner "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// add unit tests for cases
type timeWinTestCase struct {
	arg  *TimeWin
	proc *process.Process
}

func makeTestCases(t *testing.T) []timeWinTestCase {
	return []timeWinTestCase{
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			arg: &TimeWin{
				WStart: true,
				WEnd:   true,
				Types: []types.Type{
					types.T_int32.ToType(),
				},
				Aggs: []aggexec.AggFuncExecExpression{
					aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
				},
				TsType:   plan.Type{Id: int32(types.T_datetime)},
				Ts:       newExpression(0),
				EndExpr:  newExpression(0),
				Interval: makeInterval(),
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			arg: &TimeWin{
				WStart: true,
				WEnd:   false,
				Types: []types.Type{
					types.T_int32.ToType(),
				},
				Aggs: []aggexec.AggFuncExecExpression{
					aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
				},
				TsType:   plan.Type{Id: int32(types.T_datetime)},
				Ts:       newExpression(0),
				EndExpr:  newExpression(0),
				Interval: makeInterval(),
			},
		},
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			arg: &TimeWin{
				WStart: false,
				WEnd:   false,
				Types: []types.Type{
					types.T_int32.ToType(),
				},
				Aggs: []aggexec.AggFuncExecExpression{
					aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
				},
				TsType:   plan.Type{Id: int32(types.T_datetime)},
				Ts:       newExpression(0),
				EndExpr:  newExpression(0),
				Interval: makeInterval(),
			},
		},
	}
}

func makePrepareErrorCases(t *testing.T) []timeWinTestCase {
	return []timeWinTestCase{
		{
			proc: testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
			arg: &TimeWin{
				WStart: true,
				WEnd:   true,
				Types: []types.Type{
					types.T_int32.ToType(),
				},
				Aggs: []aggexec.AggFuncExecExpression{
					aggexec.MakeAggFunctionExpression(
						-9999,
						false,
						[]*plan.Expr{newExpression(1)},
						nil,
					),
				},
				TsType:   plan.Type{Id: int32(types.T_datetime)},
				Ts:       newExpression(0),
				EndExpr:  newExpression(0),
				Interval: makeInterval(),
			},
		},
	}
}

func TestPrepareError(t *testing.T) {
	for _, tc := range makePrepareErrorCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.Error(t, err)
	}
}

func TestPrepare(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
	}
}

func TestString(t *testing.T) {
	var buf bytes.Buffer
	arg := &TimeWin{}
	arg.String(&buf)
	require.Equal(t, "time_window: time window", buf.String())
}

func TestTimeWin(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		resetChildren(tc.arg, tc.proc.Mp())
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, _ = vm.Exec(tc.arg, tc.proc)

		tc.arg.Reset(tc.proc, false, nil)

		resetChildren(tc.arg, tc.proc.Mp())
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, _ = vm.Exec(tc.arg, tc.proc)
		tc.arg.Free(tc.proc, false, nil)
		colexec.FreeMockChildren(tc.arg)
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func TestIntervalResultPreservesAccountedInputVectors(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, err := mpool.NewAllocationAccountRegistry(1, 8)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	view, err := mp.WithAccount(
		account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	value := vector.NewVec(types.T_int64.ToType(), view)
	require.NoError(t, vector.AppendFixed(value, int64(42), false, view))
	require.Positive(t, account.Snapshot().Used)
	ctr := container{
		colCnt: 1,
		i:      1,
		aggVec: [][][]*vector.Vector{{{value}}},
	}
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	require.NoError(t, ctr.calResForInterval(&TimeWin{}, proc))
	require.Same(t, value, ctr.bat.Vecs[0])
	require.Equal(t, []int64{42}, vector.MustFixedColWithTypeCheck[int64](ctr.bat.Vecs[0]))

	// The interval buffer, not the forwarding batch, owns the vector.
	ctr.bat = nil
	value.Free(view)
	snapshot := account.Seal()
	require.Zero(t, snapshot.Used)
	_, err = registry.Finalize(account)
	require.NoError(t, err)
	require.Zero(t, mp.CurrNB())
}

func TestTimeWinResetReleasesAccountedInputCaches(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	shared := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	budget, err := shared.OpenGeneration(1)
	require.NoError(t, err)
	defer shared.Close()
	defer budget.Close()
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(budget))
	registry, err := mpool.NewAllocationAccountRegistry(1, 8)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<20, budget)
	require.NoError(t, err)

	ts := vector.NewVec(types.T_datetime.ToType(), mp)
	require.NoError(t, vector.AppendFixed(ts, types.Datetime(1), false, mp))
	value := vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixed(value, int32(42), false, mp))
	input := batch.NewWithSize(2)
	input.SetVector(0, ts)
	input.SetVector(1, value)
	input.SetRowCount(1)

	arg := &TimeWin{
		Types:    []types.Type{types.T_int32.ToType()},
		Aggs:     []aggexec.AggFuncExecExpression{aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil)},
		TsType:   plan.Type{Id: int32(types.T_datetime)},
		Ts:       newExpression(0),
		EndExpr:  newExpression(0),
		Interval: makeInterval(),
	}
	require.NoError(t, arg.SetAllocationAccount(account))
	require.NoError(t, arg.Prepare(proc))
	ok, err := arg.ctr.evalVector(input, proc)
	require.NoError(t, err)
	require.True(t, ok)

	// The input owner is unaccounted; the buffered duplicates are charged to
	// TimeWin's own account through its view.
	input.Clean(mp)
	require.Positive(t, account.Snapshot().Used)
	arg.Reset(proc, false, nil)
	require.Zero(t, account.Snapshot().Used)

	require.NoError(t, arg.Prepare(proc))
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	require.NoError(t, arg.ClearAllocationAccount(account))
	snapshot := account.Seal()
	require.Zero(t, snapshot.Used)
	_, err = registry.Finalize(account)
	require.NoError(t, err)
	proc.Free()
	require.Zero(t, mp.CurrNB())
}

func TestEvalVectorSkipsNullTimeRows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &TimeWin{
		Types: []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_datetime)},
		Ts:       newExpression(0),
		EndExpr:  newExpression(0),
		Interval: makeInterval(),
	}
	require.NoError(t, arg.Prepare(proc))

	bat := batch.NewWithSize(2)
	bat.Vecs = []*vector.Vector{
		testutil.MakeDatetimeVector([]string{
			"2026-01-01 00:01:00",
			"2026-01-01 00:02:00",
			"2026-01-01 00:03:00",
		}, []uint64{1}, proc.Mp()),
		testutil.MakeInt32Vector([]int32{10, 20, 30}, nil, proc.Mp()),
	}
	bat.SetRowCount(3)

	ok, err := arg.ctr.evalVector(bat, proc)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 2, bat.RowCount())
	require.Equal(t, 2, arg.ctr.tsVec[0].Length())
	require.Equal(t, []int32{10, 30}, vector.MustFixedColWithTypeCheck[int32](arg.ctr.aggVec[0][0][0]))

	bat.Clean(proc.Mp())
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimeWinCallSkipsAllNullTimeBatch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &TimeWin{
		WStart: true,
		WEnd:   true,
		Types:  []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_datetime)},
		Ts:       newExpression(0),
		EndExpr:  nil,
		Interval: types.Datetime(types.SecsPerMinute * types.MicroSecsPerSec),
		Sliding:  types.Datetime(types.SecsPerMinute * types.MicroSecsPerSec),
	}

	nullBatch := batch.NewWithSize(2)
	nullBatch.Vecs = []*vector.Vector{
		testutil.MakeDatetimeVector([]string{
			"2026-01-01 00:00:00",
			"2026-01-01 00:01:00",
		}, []uint64{0, 1}, proc.Mp()),
		testutil.MakeInt32Vector([]int32{999, 999}, nil, proc.Mp()),
	}
	nullBatch.SetRowCount(2)

	validBatch := batch.NewWithSize(2)
	validBatch.Vecs = []*vector.Vector{
		testutil.MakeDatetimeVector([]string{
			"2026-01-01 00:01:00",
			"2026-01-01 00:02:00",
		}, nil, proc.Mp()),
		testutil.MakeInt32Vector([]int32{10, 20}, nil, proc.Mp()),
	}
	validBatch.SetRowCount(2)

	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{nullBatch, validBatch})
	arg.AppendChild(op)
	require.NoError(t, arg.Prepare(proc))

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, []int64{10, 20}, decimalSumValues(t, result.Batch.Vecs[0]))
	first, err := types.ParseDatetime("2026-01-01 00:01:00", 6)
	require.NoError(t, err)
	second, err := types.ParseDatetime("2026-01-01 00:02:00", 6)
	require.NoError(t, err)
	require.Equal(t, []types.Datetime{
		first,
		second,
	}, vector.MustFixedColWithTypeCheck[types.Datetime](result.Batch.Vecs[1]))

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimeWinApproxPercentileEndpointConfigs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config string
		want   float64
	}{
		{name: "lower endpoint", config: "0", want: 1},
		{name: "upper endpoint", config: "1", want: 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			input := testutil.MakeInt32Vector([]int32{1, 4, 5, 1000}, nil, proc.Mp())
			arg := &TimeWin{
				Types: []types.Type{types.T_int32.ToType()},
				Aggs: []aggexec.AggFuncExecExpression{
					aggexec.MakeAggFunctionExpression(
						aggexec.AggIdOfApproxPercentile,
						false,
						[]*plan.Expr{newExpression(1)},
						[]byte(tc.config)),
				},
			}

			aggs, err := makeAggExecutors(arg, proc, false)
			require.NoError(t, err)
			require.Len(t, aggs, 1)
			require.NoError(t, aggs[0].GroupGrow(1))
			require.NoError(t, aggs[0].BatchFill(0, []uint64{1, 1, 1, 1}, []*vector.Vector{input}))
			results, err := aggs[0].Flush()
			require.NoError(t, err)
			require.Equal(t, []float64{tc.want}, vector.MustFixedColWithTypeCheck[float64](results[0]))

			results[0].Free(proc.Mp())
			aggs[0].Free()
			input.Free(proc.Mp())
			proc.Free()
			require.Equal(t, int64(0), proc.Mp().CurrNB())
		})
	}
}

func TestTimeWinApproxPercentileRejectsInvalidExecutorConfig(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &TimeWin{
		Types: []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(
				aggexec.AggIdOfApproxPercentile,
				false,
				[]*plan.Expr{newExpression(1)},
				[]byte("1.01")),
		},
	}

	_, err := makeAggExecutors(arg, proc, false)
	require.ErrorContains(t, err, "percentile must be in [0,1]")
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

// TestTimeWinSplitDistinctResultAndReplace verifies the complete non-final
// flush transition: split physical results are materialized as one logical
// batch, and the flushed DISTINCT executor is freed before its replacement is
// installed.
func TestTimeWinSplitDistinctResultAndReplace(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	rows := aggexec.AggBatchSize + 17
	values := make([]int32, rows)
	groups := make([]uint64, rows)
	for i := range values {
		values[i] = int32(i + 1)
		groups[i] = uint64(i + 1)
	}
	input := testutil.MakeInt32Vector(values, nil, proc.Mp())

	agg, err := aggexec.MakeAgg(proc.Mp(), function.AggSumOverloadID, true, types.T_int32.ToType())
	require.NoError(t, err)
	require.NoError(t, agg.GroupGrow(rows))
	require.NoError(t, agg.BatchFill(0, groups, []*vector.Vector{input}))

	arg := &TimeWin{
		Types: []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(
				function.AggSumOverloadID, true, []*plan.Expr{newExpression(0)}, nil),
		},
	}
	arg.ctr.status = flush
	arg.ctr.colCnt = 1
	arg.ctr.aggs = []aggexec.AggFuncExec{agg}
	arg.ctr.wStart = make([]types.Datetime, rows)
	arg.ctr.wEnd = make([]types.Datetime, rows)
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Empty(t, arg.ctr.wStart)
	require.Empty(t, arg.ctr.wEnd)
	resultValues := decimalSumValues(t, result.Batch.Vecs[0])
	require.Len(t, resultValues, rows)
	for _, idx := range []int{0, aggexec.AggBatchSize - 1, aggexec.AggBatchSize, rows - 1} {
		require.Equal(t, int64(values[idx]), resultValues[idx], "row %d", idx)
	}

	require.Equal(t, int32(resumeAfterFlush), arg.ctr.status)
	require.Len(t, arg.ctr.aggs, 1)
	require.NotSame(t, agg, arg.ctr.aggs[0])

	// A second intermediate flush verifies both generations: the first output
	// batch is released on the next Call, and the first replacement executor is
	// released when the second replacement is installed.
	require.NoError(t, arg.ctr.aggs[0].Fill(0, 0, []*vector.Vector{input}))
	arg.ctr.status = flush
	arg.ctr.wStart = make([]types.Datetime, maxTimeWindowRows+1)
	arg.ctr.wEnd = make([]types.Datetime, maxTimeWindowRows+1)
	secondResult, err := arg.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, secondResult.Batch)
	require.Equal(t, []int64{1}, decimalSumValues(t, secondResult.Batch.Vecs[0]))
	require.Empty(t, arg.ctr.wStart)
	require.Empty(t, arg.ctr.wEnd)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	input.Free(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimeWinReplacementFailurePreservesOwnership(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	input := testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())

	agg, err := aggexec.MakeAgg(proc.Mp(), function.AggSumOverloadID, true, types.T_int32.ToType())
	require.NoError(t, err)
	require.NoError(t, agg.GroupGrow(1))
	require.NoError(t, agg.Fill(0, 0, []*vector.Vector{input}))

	arg := &TimeWin{
		Types: []types.Type{types.T_int32.ToType(), types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(
				function.AggSumOverloadID, true, []*plan.Expr{newExpression(0)}, nil),
			aggexec.MakeAggFunctionExpression(-9999, false, []*plan.Expr{newExpression(0)}, nil),
		},
	}
	arg.ctr.status = flush
	arg.ctr.colCnt = 1
	arg.ctr.aggs = []aggexec.AggFuncExec{agg}

	_, err = arg.Call(proc)
	require.Error(t, err)
	require.Len(t, arg.ctr.aggs, 1)
	require.Same(t, agg, arg.ctr.aggs[0], "failed replacement must not overwrite the owned executor")

	arg.Free(proc, true, err)
	colexec.FreeMockChildren(arg)
	input.Free(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func resetChildren(arg *TimeWin, m *mpool.MPool) {
	colexec.FreeMockChildren(arg)
	bat := testbatch.TimeWindow(m)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	arg.Children = nil
	arg.AppendChild(op)
}

func newExpression(pos int32) *plan.Expr {
	return plan.NewColExpr(plan.Type{}, 0, pos, "")
}

func makeInterval() types.Datetime {
	t, _ := calcDatetime(5, 2)
	return t
}

func TestFirstWindowKeepsZeroDatetimeDistinctFromEpoch(t *testing.T) {
	proc := testutil.NewProcess(t)
	ts := vector.NewVec(types.T_datetime.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(ts, []types.Datetime{types.ZeroDatetime}, nil, proc.Mp()))
	ts.SetLength(1)
	defer ts.Free(proc.Mp())

	window := &TimeWin{Interval: types.Datetime(types.MicroSecsPerSec), Sliding: types.Datetime(types.MicroSecsPerSec)}
	ctr := container{tsVec: []*vector.Vector{ts}}
	require.NoError(t, ctr.firstWindow(window, proc))

	require.Equal(t, types.ZeroDatetime, ctr.left)
	require.Equal(t, types.ZeroDatetime, ctr.right)
	require.Equal(t, types.ZeroDatetime, ctr.nextLeft)
	require.Equal(t, types.ZeroDatetime, ctr.nextRight)
}

func TestTimestampWindowStartAlignsSlidingKeyInSessionTimezone(t *testing.T) {
	proc := testutil.NewProcess(t)
	zone := time.FixedZone("UTC+8", 8*60*60)
	proc.GetSessionInfo().TimeZone = zone
	key, err := types.ParseTimestamp(zone, "2020-01-11 00:00:00", 6)
	require.NoError(t, err)

	ctr := container{tsOid: types.T_timestamp}
	start := ctr.windowStart(
		types.Datetime(key),
		types.Datetime(100*types.SecsPerDay*types.MicroSecsPerSec),
		proc,
	)

	require.Equal(t, mustDatetime(t, "2019-12-08 00:00:00"), types.Timestamp(start).ToDatetime(zone))

	zone, err = time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone
	key, err = types.ParseTimestamp(zone, "2026-03-20 00:00:00", 6)
	require.NoError(t, err)
	start = ctr.windowStart(
		types.Datetime(key),
		types.Datetime(100*types.SecsPerDay*types.MicroSecsPerSec),
		proc,
	)
	require.Equal(t, mustDatetime(t, "2025-12-16 00:00:00"), types.Timestamp(start).ToDatetime(zone))

	key, err = types.ParseTimestamp(zone, "2026-03-08 03:30:00", 6)
	require.NoError(t, err)
	interval := types.Datetime(2 * types.SecsPerHour * types.MicroSecsPerSec)
	start = ctr.windowStart(types.Datetime(key), interval, proc)
	require.Equal(t, mustDatetime(t, "2026-03-08 03:00:00"), types.Timestamp(start).ToDatetime(zone))
	require.Equal(t, start, ctr.windowStart(start, interval, proc))
}

func TestTimeWinTimestampDSTBoundariesPreserveInstantIdentity(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone
	hour := types.Datetime(types.SecsPerHour * types.MicroSecsPerSec)
	arg := &TimeWin{
		WStart: true,
		WEnd:   true,
		Types:  []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_timestamp), Scale: 6},
		Ts:       newExpression(0),
		Interval: hour,
		Sliding:  hour,
	}

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	// The planner's mo_win_truncate expression supplies pre-aligned TIMESTAMP
	// keys. This operator-level test verifies that their distinct instants pass
	// through unchanged across DST gaps and folds.
	inputTs := []types.Timestamp{
		types.UnixMicroToTimestamp(time.Date(2026, 3, 8, 6, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC).UnixMicro()),
	}
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], inputTs, nil, proc.Mp()))
	bat.Vecs[0].SetLength(len(inputTs))
	bat.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 2, 3, 4}, nil, proc.Mp())
	bat.SetRowCount(len(inputTs))

	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	require.NoError(t, arg.Prepare(proc))

	var starts, ends []types.Timestamp
	var sums []int64
	for {
		res, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		if res.Batch == nil {
			break
		}
		n := res.Batch.Vecs[0].Length()
		sums = append(sums, decimalSumValues(t, res.Batch.Vecs[0])[:n]...)
		starts = append(starts, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[1])[:n]...)
		ends = append(ends, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[2])[:n]...)
		if res.Status == vm.ExecStop {
			break
		}
	}

	wantStarts := []types.Timestamp{
		types.UnixMicroToTimestamp(time.Date(2026, 3, 8, 6, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC).UnixMicro()),
	}
	wantEnds := []types.Timestamp{
		types.UnixMicroToTimestamp(time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 3, 8, 8, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 7, 0, 0, 0, time.UTC).UnixMicro()),
	}
	require.Equal(t, []int64{1, 2, 3, 4}, sums)
	require.Equal(t, wantStarts, starts)
	require.Equal(t, wantEnds, ends)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	bat.Clean(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimeWinTimestampSubHourFoldBoundariesAdvanceForward(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone
	halfHour := types.Datetime(30 * types.SecsPerMinute * types.MicroSecsPerSec)
	arg := &TimeWin{
		WStart: true,
		WEnd:   true,
		Types:  []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_timestamp), Scale: 6},
		Ts:       newExpression(0),
		Interval: halfHour,
		Sliding:  halfHour,
	}
	firstFoldLast := types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC).UnixMicro())
	secondFold := types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC).UnixMicro())
	secondFoldHalfHour := types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).UnixMicro())

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], []types.Timestamp{firstFoldLast, secondFold}, nil, proc.Mp()))
	bat.Vecs[0].SetLength(2)
	bat.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	bat.SetRowCount(2)
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	require.NoError(t, arg.Prepare(proc))

	var starts, ends []types.Timestamp
	var sums []int64
	for {
		res, execErr := vm.Exec(arg, proc)
		require.NoError(t, execErr)
		if res.Batch == nil {
			break
		}
		n := res.Batch.Vecs[0].Length()
		sums = append(sums, decimalSumValues(t, res.Batch.Vecs[0])[:n]...)
		starts = append(starts, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[1])[:n]...)
		ends = append(ends, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[2])[:n]...)
		if res.Status == vm.ExecStop {
			break
		}
	}

	require.Equal(t, []int64{1, 2}, sums)
	require.Equal(t, []types.Timestamp{firstFoldLast, secondFold}, starts)
	require.Equal(t, []types.Timestamp{secondFold, secondFoldHalfHour}, ends)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	bat.Clean(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimeWinTimestampNonDivisorFoldBoundary(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone
	ninetyMinutes := types.Datetime(90 * types.SecsPerMinute * types.MicroSecsPerSec)
	arg := &TimeWin{
		WStart: true,
		WEnd:   true,
		Types:  []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_timestamp), Scale: 6},
		Ts:       newExpression(0),
		Interval: ninetyMinutes,
		Sliding:  ninetyMinutes,
	}
	first := types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC).UnixMicro())
	second := types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).UnixMicro())
	afterSecond := types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC).UnixMicro())

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], []types.Timestamp{first, second}, nil, proc.Mp()))
	bat.Vecs[0].SetLength(2)
	bat.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	bat.SetRowCount(2)
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	require.NoError(t, arg.Prepare(proc))

	var starts, ends []types.Timestamp
	var sums []int64
	for {
		res, execErr := vm.Exec(arg, proc)
		require.NoError(t, execErr)
		if res.Batch == nil {
			break
		}
		n := res.Batch.Vecs[0].Length()
		sums = append(sums, decimalSumValues(t, res.Batch.Vecs[0])[:n]...)
		starts = append(starts, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[1])[:n]...)
		ends = append(ends, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[2])[:n]...)
		if res.Status == vm.ExecStop {
			break
		}
	}

	require.Equal(t, []int64{1, 2}, sums)
	require.Equal(t, []types.Timestamp{first, second}, starts)
	require.Equal(t, []types.Timestamp{second, afterSecond}, ends)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	bat.Clean(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimeWinTimestampFoldInteriorNormalization(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone
	interval := types.Datetime(45 * types.SecsPerMinute * types.MicroSecsPerSec)
	arg := &TimeWin{
		WStart: true,
		WEnd:   true,
		Types:  []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_timestamp), Scale: 6},
		Ts:       newExpression(0),
		Interval: interval,
		Sliding:  interval,
	}
	raw := []types.Timestamp{
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).UnixMicro()),
	}
	keys := []types.Timestamp{
		function.NormalizeTimestampWindowStart(raw[0], int64(interval), zone),
		function.NormalizeTimestampWindowStart(raw[1], int64(interval), zone),
	}
	wantStarts := []types.Timestamp{
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).UnixMicro()),
	}
	require.Equal(t, wantStarts, keys)

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], keys, nil, proc.Mp()))
	bat.Vecs[0].SetLength(len(keys))
	bat.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	bat.SetRowCount(len(keys))
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	require.NoError(t, arg.Prepare(proc))
	defer func() {
		arg.Free(proc, false, nil)
		colexec.FreeMockChildren(arg)
		bat.Clean(proc.Mp())
		proc.Free()
	}()

	var starts, ends []types.Timestamp
	var sums []int64
	for {
		res, execErr := vm.Exec(arg, proc)
		require.NoError(t, execErr)
		if res.Batch == nil {
			break
		}
		n := res.Batch.Vecs[0].Length()
		sums = append(sums, decimalSumValues(t, res.Batch.Vecs[0])[:n]...)
		starts = append(starts, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[1])[:n]...)
		ends = append(ends, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[2])[:n]...)
		if res.Status == vm.ExecStop {
			break
		}
	}

	require.Equal(t, []int64{1, 2}, sums)
	require.Equal(t, wantStarts, starts)
	require.Equal(t, []types.Timestamp{
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).UnixMicro()),
		types.UnixMicroToTimestamp(time.Date(2026, 11, 1, 7, 15, 0, 0, time.UTC).UnixMicro()),
	}, ends)
}

func TestTimeWinTimestampLordHoweFoldKeepsFirstOccurrence(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	zone, err := time.LoadLocation("Australia/Lord_Howe")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone
	fiveMinutes := types.Datetime(5 * types.SecsPerMinute * types.MicroSecsPerSec)
	arg := &TimeWin{
		WStart: true,
		WEnd:   true,
		Types:  []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_timestamp), Scale: 6},
		Ts:       newExpression(0),
		Interval: fiveMinutes,
		Sliding:  fiveMinutes,
	}
	first := types.UnixMicroToTimestamp(time.Date(2026, 4, 4, 14, 30, 0, 0, time.UTC).UnixMicro())
	firstNext := types.UnixMicroToTimestamp(time.Date(2026, 4, 4, 14, 35, 0, 0, time.UTC).UnixMicro())
	firstAfterNext := types.UnixMicroToTimestamp(time.Date(2026, 4, 4, 14, 40, 0, 0, time.UTC).UnixMicro())

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], []types.Timestamp{first, firstNext}, nil, proc.Mp()))
	bat.Vecs[0].SetLength(2)
	bat.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	bat.SetRowCount(2)
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	require.NoError(t, arg.Prepare(proc))

	var starts, ends []types.Timestamp
	var sums []int64
	for {
		res, execErr := vm.Exec(arg, proc)
		require.NoError(t, execErr)
		if res.Batch == nil {
			break
		}
		n := res.Batch.Vecs[0].Length()
		sums = append(sums, decimalSumValues(t, res.Batch.Vecs[0])[:n]...)
		starts = append(starts, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[1])[:n]...)
		ends = append(ends, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[2])[:n]...)
		if res.Status == vm.ExecStop {
			break
		}
	}

	require.Equal(t, []int64{1, 2}, sums)
	require.Equal(t, []types.Timestamp{first, firstNext}, starts)
	require.Equal(t, []types.Timestamp{firstNext, firstAfterNext}, ends)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	bat.Clean(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimeWinTimestampDSTSpringGapKeepsCivilGridPhase(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = zone
	interval := types.Datetime(2 * types.SecsPerHour * types.MicroSecsPerSec)
	arg := &TimeWin{
		WStart: true,
		WEnd:   true,
		Types:  []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_timestamp), Scale: 6},
		Ts:       newExpression(0),
		Interval: interval,
		Sliding:  interval,
	}
	parse := func(s string) types.Timestamp {
		value, parseErr := types.ParseTimestamp(zone, s, 6)
		require.NoError(t, parseErr)
		return value
	}
	first := batch.NewWithSize(2)
	first.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	require.NoError(t, vector.AppendFixed(first.Vecs[0], parse("2026-03-08 03:00:00"), false, proc.Mp()))
	first.Vecs[1] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
	first.SetRowCount(1)
	second := batch.NewWithSize(2)
	second.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	require.NoError(t, vector.AppendFixed(second.Vecs[0], parse("2026-03-08 04:00:00"), false, proc.Mp()))
	second.Vecs[1] = testutil.MakeInt32Vector([]int32{2}, nil, proc.Mp())
	second.SetRowCount(1)
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second}))
	require.NoError(t, arg.Prepare(proc))

	var starts, ends []types.Timestamp
	var sums []int64
	for {
		res, execErr := vm.Exec(arg, proc)
		require.NoError(t, execErr)
		if res.Batch == nil {
			break
		}
		n := res.Batch.Vecs[0].Length()
		sums = append(sums, decimalSumValues(t, res.Batch.Vecs[0])[:n]...)
		starts = append(starts, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[1])[:n]...)
		ends = append(ends, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[2])[:n]...)
		if res.Status == vm.ExecStop {
			break
		}
	}
	require.Equal(t, []int64{1, 2}, sums)
	require.Equal(t, []types.Timestamp{parse("2026-03-08 03:00:00"), parse("2026-03-08 04:00:00")}, starts)
	require.Equal(t, []types.Timestamp{parse("2026-03-08 04:00:00"), parse("2026-03-08 06:00:00")}, ends)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	first.Clean(proc.Mp())
	second.Clean(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimestampIntervalBoundaryVectorPreservesZeroTimestamp(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	hour := types.Datetime(types.SecsPerHour * types.MicroSecsPerSec)
	typ := plan.Type{Id: int32(types.T_timestamp), Scale: 6}
	normalStart := types.UnixMicroToTimestamp(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())

	starts := vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	require.NoError(t, vector.AppendFixedList(starts, []types.Timestamp{
		types.ZeroTimestamp,
		normalStart,
	}, nil, proc.Mp()))

	wstarts, err := appendTimestampIntervalBoundaryVector(starts, 0, false, typ, proc)
	require.NoError(t, err)
	wends, err := appendTimestampIntervalBoundaryVector(starts, hour, true, typ, proc)
	require.NoError(t, err)

	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		normalStart,
	}, vector.MustFixedColNoTypeCheck[types.Timestamp](wstarts))
	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		types.Timestamp(int64(normalStart) + int64(hour)),
	}, vector.MustFixedColNoTypeCheck[types.Timestamp](wends))

	starts.Free(proc.Mp())
	wstarts.Free(proc.Mp())
	wends.Free(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimestampIntervalBoundaryVectorUsesCivilDayGrid(t *testing.T) {
	zone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.GetSessionInfo().TimeZone = zone
	day := types.Datetime(types.SecsPerDay * types.MicroSecsPerSec)
	typ := plan.Type{Id: int32(types.T_timestamp), Scale: 6}

	for _, tc := range []struct {
		name  string
		start string
		end   string
	}{
		{name: "spring-forward", start: "2026-03-08 00:00:00", end: "2026-03-09 00:00:00"},
		{name: "fall-back", start: "2026-11-01 00:00:00", end: "2026-11-02 00:00:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start, parseErr := types.ParseTimestamp(zone, tc.start, 6)
			require.NoError(t, parseErr)
			end, parseErr := types.ParseTimestamp(zone, tc.end, 6)
			require.NoError(t, parseErr)
			starts := vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
			require.NoError(t, vector.AppendFixed(starts, start, false, proc.Mp()))

			ends, callErr := appendTimestampIntervalBoundaryVector(starts, day, true, typ, proc)
			require.NoError(t, callErr)
			require.Equal(t, []types.Timestamp{end}, vector.MustFixedColNoTypeCheck[types.Timestamp](ends))

			starts.Free(proc.Mp())
			ends.Free(proc.Mp())
		})
	}

	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimestampIntervalBoundaryVectorRejectsOutOfDomainBoundaries(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	hour := types.Datetime(types.SecsPerHour * types.MicroSecsPerSec)
	typ := plan.Type{Id: int32(types.T_timestamp), Scale: 6}
	beforeMin := types.Timestamp(int64(types.TimestampMinValue) - int64(types.MicroSecsPerSec))
	maxHourStart := types.FromClockUTC(9999, 12, 31, 23, 0, 0, 0)

	starts := vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	require.NoError(t, vector.AppendFixedList(starts, []types.Timestamp{
		types.ZeroTimestamp,
		beforeMin,
		types.TimestampMinValue,
		maxHourStart,
	}, nil, proc.Mp()))

	wstarts, err := appendTimestampIntervalBoundaryVector(starts, 0, false, typ, proc)
	require.NoError(t, err)
	wends, err := appendTimestampIntervalBoundaryVector(starts, hour, true, typ, proc)
	require.NoError(t, err)

	require.False(t, wstarts.IsNull(0))
	require.True(t, wstarts.IsNull(1))
	require.False(t, wstarts.IsNull(2))
	require.False(t, wstarts.IsNull(3))
	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		0,
		types.TimestampMinValue,
		maxHourStart,
	}, vector.MustFixedColNoTypeCheck[types.Timestamp](wstarts))

	require.False(t, wends.IsNull(0))
	require.False(t, wends.IsNull(1))
	require.False(t, wends.IsNull(2))
	require.True(t, wends.IsNull(3))
	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		types.Timestamp(int64(beforeMin) + int64(hour)),
		types.Timestamp(int64(types.TimestampMinValue) + int64(hour)),
		0,
	}, vector.MustFixedColNoTypeCheck[types.Timestamp](wends))

	starts.Free(proc.Mp())
	wstarts.Free(proc.Mp())
	wends.Free(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimestampWindowEndUsesTargetOffset(t *testing.T) {
	// Both zones start at UTC-4. Only Santiago switches to UTC-3 before
	// the end, putting the resolved instant one hour inside year 9999.
	const width = 3979 * types.SecsPerHour * types.MicroSecsPerSec
	start := types.FromClockUTC(9999, 7, 19, 5, 0, 0, 0)
	want := types.FromClockUTC(9999, 12, 31, 23, 0, 0, 0)
	proc := testutil.NewProcess(t)
	ctr := container{tsOid: types.T_timestamp}
	typ := plan.Type{Id: int32(types.T_timestamp), Scale: 6}
	starts := vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
	defer starts.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(starts, start, false, proc.Mp()))

	for _, tc := range []struct {
		zone string
		null bool
	}{
		{"America/Santiago", false},
		{"America/Puerto_Rico", true},
	} {
		t.Run(tc.zone, func(t *testing.T) {
			loc, err := time.LoadLocation(tc.zone)
			require.NoError(t, err)
			proc.GetSessionInfo().TimeZone = loc
			sliding := ctr.advanceWindowBoundary(types.Datetime(start), width, proc)
			ends, err := appendTimestampIntervalBoundaryVector(starts, width, true, typ, proc)
			require.NoError(t, err)
			defer ends.Free(proc.Mp())
			require.Equal(t, tc.null, ends.IsNull(0))
			if tc.null {
				require.Greater(t, sliding, types.Datetime(types.TimestampMaxValue))
				return
			}
			require.Equal(t, want, types.Timestamp(sliding))
			require.Equal(t, want, vector.GetFixedAtNoTypeCheck[types.Timestamp](ends, 0))
		})
	}
}

func TestSlidingWindowEndStaysAboveInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	const day = types.Datetime(types.SecsPerDay * types.MicroSecsPerSec)
	const width = (math.MaxInt64 / day) * day
	maxBoundary := types.Datetime(types.TimestampMaxValue)
	for _, oid := range []types.T{types.T_datetime, types.T_timestamp} {
		ctr := container{tsOid: oid}
		require.Equal(t, maxBoundary, ctr.advanceWindowBoundary(maxBoundary-day, day, proc))
		require.Greater(t, ctr.advanceWindowBoundary(day, width, proc), maxBoundary)
	}
}

func TestTimestampBoundaryVectorRejectsOutOfDomainBoundaries(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	typ := plan.Type{Id: int32(types.T_timestamp), Scale: 6}
	beforeMin := types.Datetime(int64(types.TimestampMinValue) - int64(types.MicroSecsPerSec))
	afterMax := types.Datetime(int64(types.TimestampMaxValue) + 1)
	values := []types.Datetime{
		types.ZeroDatetime,
		beforeMin,
		types.Datetime(types.TimestampMinValue),
		types.Datetime(types.TimestampMaxValue),
		afterMax,
	}

	vec, err := appendTimestampBoundaryVector(values, typ, proc)
	require.NoError(t, err)
	require.False(t, vec.IsNull(0))
	require.True(t, vec.IsNull(1))
	require.False(t, vec.IsNull(2))
	require.False(t, vec.IsNull(3))
	require.True(t, vec.IsNull(4))
	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		0,
		types.TimestampMinValue,
		types.TimestampMaxValue,
		0,
	}, vector.MustFixedColNoTypeCheck[types.Timestamp](vec))

	vec.Free(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestTimestampBoundaryVectorsFreeOnAppendFailure(t *testing.T) {
	const rows = 200_000
	typ := plan.Type{Id: int32(types.T_timestamp), Scale: 6}

	limited, err := mpool.NewMPool("timestamp-boundary-failure", 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithMPool(t, "", limited)
	values := make([]types.Datetime, rows)
	for i := range values {
		values[i] = types.Datetime(types.TimestampMinValue)
	}
	_, err = appendTimestampBoundaryVector(values, typ, proc)
	require.Error(t, err)
	require.Zero(t, limited.CurrNB())
	proc.Free()
	mpool.DeleteMPool(limited)

	startsMP := mpool.MustNewZero()
	starts := vector.NewVec(types.T_timestamp.ToTypeWithScale(6), startsMP)
	startValues := make([]types.Timestamp, rows)
	for i := range startValues {
		startValues[i] = types.TimestampMinValue
	}
	require.NoError(t, vector.AppendFixedList(starts, startValues, nil, startsMP))

	limited, err = mpool.NewMPool("timestamp-interval-boundary-failure", 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	proc = testutil.NewProcessWithMPool(t, "", limited)
	_, err = appendTimestampIntervalBoundaryVector(
		starts,
		types.Datetime(types.MicroSecsPerSec),
		true,
		typ,
		proc,
	)
	require.Error(t, err)
	require.Zero(t, limited.CurrNB())
	proc.Free()
	mpool.DeleteMPool(limited)

	starts.Free(startsMP)
	mpool.DeleteMPool(startsMP)
}

func TestTimeWinTimestampIntervalPathBoundaryVectorsAcrossBatchesAndReset(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	hour := types.Datetime(types.SecsPerHour * types.MicroSecsPerSec)
	base := types.UnixMicroToTimestamp(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())

	arg := &TimeWin{
		WStart: true,
		WEnd:   true,
		Types:  []types.Type{types.T_int32.ToType()},
		Aggs: []aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(function.AggSumOverloadID, false, []*plan.Expr{newExpression(1)}, nil),
		},
		TsType:   plan.Type{Id: int32(types.T_timestamp), Scale: 6},
		Ts:       newExpression(0),
		EndExpr:  newExpression(0),
		Interval: hour,
		Sliding:  hour,
	}

	makeInput := func(values []types.Timestamp, measures []int32) *batch.Batch {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_timestamp.ToTypeWithScale(6), proc.Mp())
		require.NoError(t, vector.AppendFixedList(bat.Vecs[0], values, nil, proc.Mp()))
		bat.Vecs[1] = testutil.MakeInt32Vector(measures, nil, proc.Mp())
		bat.SetRowCount(len(values))
		return bat
	}
	run := func(bats []*batch.Batch) (vals []int32, starts []types.Timestamp, ends []types.Timestamp) {
		arg.Children = nil
		arg.AppendChild(colexec.NewMockOperator().WithBatchs(bats))
		require.NoError(t, arg.Prepare(proc))
		for {
			res, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			if res.Batch == nil {
				break
			}
			n := res.Batch.Vecs[0].Length()
			vals = append(vals, vector.MustFixedColNoTypeCheck[int32](res.Batch.Vecs[0])[:n]...)
			starts = append(starts, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[1])[:n]...)
			ends = append(ends, vector.MustFixedColNoTypeCheck[types.Timestamp](res.Batch.Vecs[2])[:n]...)
		}
		return vals, starts, ends
	}

	first := makeInput([]types.Timestamp{
		types.ZeroTimestamp,
		base,
	}, []int32{7, 11})
	second := makeInput([]types.Timestamp{
		types.Timestamp(int64(base) + int64(hour)),
	}, []int32{13})
	vals, starts, ends := run([]*batch.Batch{first, second})
	require.Equal(t, []int32{7, 11, 13}, vals)
	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		base,
		types.Timestamp(int64(base) + int64(hour)),
	}, starts)
	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		types.Timestamp(int64(base) + int64(hour)),
		types.Timestamp(int64(base) + int64(2*hour)),
	}, ends)

	arg.Reset(proc, false, nil)

	third := makeInput([]types.Timestamp{
		types.ZeroTimestamp,
		types.Timestamp(int64(base) + int64(2*hour)),
	}, []int32{17, 19})
	vals, starts, ends = run([]*batch.Batch{third})
	require.Equal(t, []int32{17, 19}, vals)
	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		types.Timestamp(int64(base) + int64(2*hour)),
	}, starts)
	require.Equal(t, []types.Timestamp{
		types.ZeroTimestamp,
		types.Timestamp(int64(base) + int64(3*hour)),
	}, ends)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	first.Clean(proc.Mp())
	second.Clean(proc.Mp())
	third.Clean(proc.Mp())
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestAvgTwCache(t *testing.T) {
	mg := mpool.MustNewZeroNoFixed()

	inputType := types.T_int32.ToType()
	executor, err := aggexec.MakeAgg(mg, function.AggAvgTwCacheOverloadID, false, inputType)
	require.Nil(t, err)

	inputs := make([]*vector.Vector, 5)
	{
		// prepare the input data.
		var err error

		vec := vector.NewVec(inputType, mg)
		require.NoError(t, vector.AppendFixedList[int32](vec, []int32{3, 0, 4, 5}, []bool{false, true, false, false}, mg))
		inputs[0] = vec
		inputs[1] = vec
		inputs[2] = vector.NewConstNull(inputType, 2, mg)
		inputs[3], err = vector.NewConstFixed[int32](inputType, 1, 3, mg)
		require.NoError(t, err)
		inputs[4] = vector.NewVec(inputType, mg)
		require.NoError(t, vector.AppendFixedList[int32](inputs[4], []int32{1, 2, 3, 4}, nil, mg))
	}
	{
		require.NoError(t, executor.GroupGrow(1))
		// data Fill.
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[0]}))
		require.NoError(t, executor.BatchFill(1, []uint64{1}, []*vector.Vector{inputs[1]}))
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[2]}))
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[3]}))
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[4]}))
	}
	{
		// result check.
		v, err := executor.Flush()
		require.NoError(t, err)
		{
			require.NotNil(t, v)
		}
		v[0].Free(mg)
	}
	{
		executor.Free()
		// memory check.
		for i := 1; i < len(inputs); i++ {
			inputs[i].Free(mg)
		}
		require.Equal(t, int64(0), mg.CurrNB())
	}
}

func TestAvgTwCacheDecimal64(t *testing.T) {
	mg := mpool.MustNewZeroNoFixed()

	inputType := types.T_decimal64.ToType()
	executor, err := aggexec.MakeAgg(mg, function.AggAvgTwCacheOverloadID, false, inputType)
	require.Nil(t, err)

	inputs := make([]*vector.Vector, 3)
	{
		vs := make([]types.Decimal64, 4)
		vec := vector.NewVec(types.T_decimal64.ToType(), mg)
		require.NoError(t, vector.AppendFixedList(vec, vs, nil, mg))
		inputs[0] = vec
		inputs[1] = vec
		inputs[2] = vec
	}
	{
		require.NoError(t, executor.GroupGrow(1))
		// data Fill.
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[0]}))
		require.NoError(t, executor.BatchFill(1, []uint64{1}, []*vector.Vector{inputs[1]}))
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[2]}))
	}
	{
		// result check.
		v, err := executor.Flush()
		require.NoError(t, err)
		{
			require.NotNil(t, v)
		}
		v[0].Free(mg)
	}
	{
		executor.Free()
		// memory check.
		for i := 1; i < len(inputs); i++ {
			inputs[i].Free(mg)
		}
		require.Equal(t, int64(0), mg.CurrNB())
	}
}

func TestAvgTwCacheDecimal128(t *testing.T) {
	mg := mpool.MustNewZeroNoFixed()

	inputType := types.T_decimal128.ToType()
	executor, err := aggexec.MakeAgg(mg, function.AggAvgTwCacheOverloadID, false, inputType)
	require.Nil(t, err)

	inputs := make([]*vector.Vector, 3)
	{
		vs := make([]types.Decimal128, 4)
		vec := vector.NewVec(types.T_decimal128.ToType(), mg)
		require.NoError(t, vector.AppendFixedList(vec, vs, nil, mg))
		inputs[0] = vec
		inputs[1] = vec
		inputs[2] = vec
	}
	{
		require.NoError(t, executor.GroupGrow(1))
		// data Fill.
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[0]}))
		require.NoError(t, executor.BatchFill(1, []uint64{1}, []*vector.Vector{inputs[1]}))
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[2]}))
	}
	{
		// result check.
		v, err := executor.Flush()
		require.NoError(t, err)
		{
			require.NotNil(t, v)
		}
		v[0].Free(mg)
	}
	{
		executor.Free()
		// memory check.
		for i := 1; i < len(inputs); i++ {
			inputs[i].Free(mg)
		}
		require.Equal(t, int64(0), mg.CurrNB())
	}
}

func TestAvgTwResult(t *testing.T) {
	mg := mpool.MustNewZeroNoFixed()

	inputType := types.T_char.ToType()
	executor, err := aggexec.MakeAgg(mg, function.AggAvgTwResultOverloadID, false, inputType)
	require.Nil(t, err)

	inputs := make([]*vector.Vector, 5)
	{
		// prepare the input data.
		var err error

		vec := vector.NewVec(inputType, mg)
		require.NoError(t, vector.AppendStringList(vec, []string{"sdfasdfsadfasdfadf", "sdfasdfsadfasdfadf", "sdfasdfsadfasdfadf", "sdfasdfsadfasdfadf"}, []bool{false, true, false, false}, mg))
		inputs[0] = vec
		inputs[1] = vec
		inputs[2] = vector.NewConstNull(inputType, 2, mg)
		inputs[3], err = vector.NewConstBytes(inputType, []byte("sdfasdfsadfasdfadf"), 3, mg)
		require.NoError(t, err)
		inputs[4] = vector.NewVec(inputType, mg)
		require.NoError(t, vector.AppendStringList(inputs[4], []string{"sdfasdfsadfasdfadf", "sdfasdfsadfasdfadf", "sdfasdfsadfasdfadf", "sdfasdfsadfasdfadf"}, nil, mg))
	}
	{
		require.NoError(t, executor.GroupGrow(1))
		// data Fill.
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[0]}))
		require.NoError(t, executor.BatchFill(1, []uint64{1}, []*vector.Vector{inputs[1]}))
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[2]}))
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[3]}))
		require.NoError(t, executor.BatchFill(0, []uint64{1}, []*vector.Vector{inputs[4]}))
	}
	{
		// result check.
		v, err := executor.Flush()
		require.NoError(t, err)
		{
			require.NotNil(t, v)
		}
		v[0].Free(mg)
	}
	{
		executor.Free()
		// memory check.
		for i := 1; i < len(inputs); i++ {
			inputs[i].Free(mg)
		}
		require.Equal(t, int64(0), mg.CurrNB())
	}
}

type timeWindowWarningSink struct{ total uint64 }

func (s *timeWindowWarningSink) AppendWarningBatch(total uint64, _ []uint16, _ []string) {
	s.total += total
}

func TestTimeWinGroupConcatTruncationDiagnostic(t *testing.T) {
	proc := testutil.NewProcess(t)
	sink := &timeWindowWarningSink{}
	proc.WarningSink = sink
	input := testutil.MakeVarlenaVector([][]byte{[]byte("abc"), []byte("def")}, nil, types.T_varchar.ToType(), proc.Mp())
	defer input.Free(proc.Mp())
	agg, err := aggexec.MakeAgg(proc.Mp(), aggexec.AggIdOfGroupConcat, false, types.T_varchar.ToType())
	require.NoError(t, err)
	require.NoError(t, agg.Configure(aggexec.EncodeGroupConcatConfig("", 5)))
	require.NoError(t, agg.GroupGrow(1))
	require.NoError(t, agg.BatchFill(0, []uint64{1, 1}, []*vector.Vector{input}))
	arg := &TimeWin{}
	arg.ctr.colCnt = 1
	arg.ctr.aggs = []aggexec.AggFuncExec{agg}
	require.NoError(t, arg.ctr.calRes(arg, proc))
	require.Equal(t, "abcde", string(arg.ctr.bat.Vecs[0].GetBytesAt(0)))
	require.Equal(t, uint64(1), sink.total)
	aggexec.ReportGroupConcatWarnings(agg, sink)
	require.Equal(t, uint64(1), sink.total)
	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
}

func TestTimeWindowBoundsBudgetFailureAndReuse(t *testing.T) {
	op := NewArgument()
	defer op.Release()
	for _, limit := range []uint64{8, 1 << 20, 1 << 20} {
		func() {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			shared := process.MustNewExecutionResourceBudget(limit, limit)
			budget, err := shared.OpenGeneration(1)
			require.NoError(t, err)
			defer shared.Close()
			defer budget.Close()
			require.NoError(t, proc.SetExecutionResourceBudgetForTesting(budget))
			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.OpenWithController(1<<20, budget)
			require.NoError(t, err)
			require.NoError(t, op.SetAllocationAccount(account))
			defer func() {
				op.Reset(proc, false, nil)
				op.Free(proc, false, nil)
				colexec.FreeMockChildren(op)
				require.NoError(t, op.ClearAllocationAccount(account))
				require.Zero(t, budget.Used())
				require.Zero(t, account.Snapshot().Used)
			}()
			err = op.ctr.appendWindowBounds(proc, 1, 2)
			if limit == 8 {
				require.Error(t, err)
				require.Equal(t, uint64(8), budget.Used())
				require.Nil(t, op.ctr.wEnd)
				return
			}
			require.NoError(t, err)
			require.NoError(t, op.ctr.appendWindowBounds(proc, 3, 4))
			require.Equal(t, []types.Datetime{1, 3}, op.ctr.wStart)
			require.Equal(t, []types.Datetime{2, 4}, op.ctr.wEnd)
			require.Equal(t, uint64(32), budget.Used())
		}()
	}
}

func TestMakeIntervalAndSlidingConversion(t *testing.T) {
	const day = types.SecsPerDay * types.MicroSecsPerSec
	const maxDays = math.MaxInt64 / day
	valid := planner.MakeIntervalExpr(maxDays, "day")
	overflow := planner.MakeIntervalExpr(maxDays+1, "day")
	arg := NewArgument()
	defer arg.Release()

	err := arg.MakeIntervalAndSliding(overflow, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), "%v", err)
	require.Zero(t, arg.Interval)
	err = arg.MakeIntervalAndSliding(valid, overflow)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg), "%v", err)
	require.Zero(t, arg.Sliding)

	require.NoError(t, arg.MakeIntervalAndSliding(valid, planner.MakeIntervalExpr(1, "day")))
	require.Equal(t, types.Datetime(maxDays*day), arg.Interval)
	require.Equal(t, types.Datetime(day), arg.Sliding)
}
