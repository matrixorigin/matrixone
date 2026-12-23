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

package table_scan

import (
	"context"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type keyRunTestReader struct {
	engine.Reader
	runs bool
}

func (r *keyRunTestReader) LastReadHasKeyRuns() bool { return r.runs }
func (r *keyRunTestReader) Close() error             { return nil }

func havingCol(rel, pos int32, typ types.Type) *pbplan.Expr {
	return &pbplan.Expr{Typ: plan.MakePlan2Type(&typ), Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{RelPos: rel, ColPos: pos}}}
}

func havingCall(t *testing.T, name string, args []types.Type, exprs ...*pbplan.Expr) *pbplan.Expr {
	fn, err := function.GetFunctionByName(context.Background(), name, args)
	require.NoError(t, err)
	typ := fn.GetReturnType()
	return &pbplan.Expr{Typ: plan.MakePlan2Type(&typ), Expr: &pbplan.Expr_F{F: &pbplan.Function{
		Func: &pbplan.ObjectRef{ObjName: name, Obj: fn.GetEncodedOverloadID()}, Args: exprs}}}
}

// newHavingScan groups (k bigint, v bigint) by k with HAVING max(v) > limit.
func newHavingScan(t *testing.T, proc *process.Process, limit int64) *TableScan {
	typ := types.T_int64.ToType()
	agg, ok := NewRunAggregate(RunMax, 1, typ, typ)
	require.True(t, ok)
	lit := &pbplan.Expr{Typ: plan.MakePlan2Type(&typ), Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{
		Value: &pbplan.Literal_I64Val{I64Val: limit}}}}
	scan := NewArgument()
	scan.Types = []pbplan.Type{plan.MakePlan2Type(&typ), plan.MakePlan2Type(&typ)}
	scan.Reader = &keyRunTestReader{runs: true}
	scan.GroupHaving = &GroupHaving{
		Aggs:   []RunAggregate{agg},
		Having: []*pbplan.Expr{havingCall(t, ">", []types.Type{typ, typ}, havingCol(-2, 1, typ), lit)},
	}
	t.Cleanup(func() {
		scan.ctr.having.free(proc)
		if scan.ctr.buf != nil {
			scan.ctr.buf.Clean(proc.Mp())
			scan.ctr.buf = nil
		}
		scan.Release()
	})
	return scan
}

func (tableScan *TableScan) setHavingInput(t *testing.T, proc *process.Process, keys, values []int64, nullKey int) {
	if tableScan.ctr.buf != nil {
		tableScan.ctr.buf.Clean(proc.Mp())
	}
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	for i, k := range keys {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], k, i == nullKey, proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], values[i], false, proc.Mp()))
	}
	bat.SetRowCount(len(keys))
	tableScan.ctr.buf = bat
}

func (tableScan *TableScan) havingRows() [][2]int64 {
	rows := make([][2]int64, 0, tableScan.ctr.buf.RowCount())
	keys := vector.MustFixedColNoTypeCheck[int64](tableScan.ctr.buf.Vecs[0])
	values := vector.MustFixedColNoTypeCheck[int64](tableScan.ctr.buf.Vecs[1])
	for i := range tableScan.ctr.buf.RowCount() {
		rows = append(rows, [2]int64{keys[i], values[i]})
	}
	return rows
}

func TestGroupHavingKeepsExactlyTheOpenAndPassingGroups(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	rnd := rand.New(rand.NewPCG(3, 4))
	scan := newHavingScan(t, proc, 90)
	dropped := 0
	for range 400 {
		n := 1 + rnd.IntN(300)
		keys, values := make([]int64, n), make([]int64, n)
		best := map[int64]int64{}
		k := int64(-50)
		for i := range keys {
			if rnd.IntN(3) == 0 {
				k += 1 + rnd.Int64N(3)
			}
			keys[i], values[i] = k, rnd.Int64N(100)
			best[k] = max(best[k], values[i])
		}
		var want [][2]int64
		for i, k := range keys {
			if k == keys[0] || k == keys[n-1] || best[k] > 90 {
				want = append(want, [2]int64{k, values[i]})
			}
		}
		// Look at every batch, whatever the last one dropped.
		scan.ctr.having.skip, scan.ctr.having.active = 0, true
		scan.setHavingInput(t, proc, keys, values, -1)
		require.NoError(t, scan.applyGroupHaving(proc))
		require.Equal(t, want, scan.havingRows())
		dropped += n - len(want)
	}
	require.Positive(t, dropped)
	require.Equal(t, int64(dropped), scan.ctr.having.dropped)
}

func TestGroupHavingLeavesUnprovenBatches(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	keys, values := []int64{1, 2, 3, 4}, []int64{0, 0, 0, 0}
	for name, tc := range map[string]struct {
		keys    []int64
		nullKey int
		reader  engine.Reader
		want    int
	}{
		"complete groups fail": {keys, -1, &keyRunTestReader{runs: true}, 2},
		"no claim":             {keys, -1, &keyRunTestReader{}, 4},
		"other reader":         {keys, -1, &localDomainTestReader{}, 4},
		"unordered keys":       {[]int64{1, 3, 2, 4}, -1, &keyRunTestReader{runs: true}, 4},
		"null key":             {keys, 1, &keyRunTestReader{runs: true}, 4},
		"two groups":           {[]int64{1, 1, 2, 2}, -1, &keyRunTestReader{runs: true}, 4},
	} {
		t.Run(name, func(t *testing.T) {
			scan := newHavingScan(t, proc, 90)
			scan.Reader = tc.reader
			scan.setHavingInput(t, proc, tc.keys, values, tc.nullKey)
			require.NoError(t, scan.applyGroupHaving(proc))
			require.Equal(t, tc.want, scan.ctr.buf.RowCount())
		})
	}
}

// Batches that lose too little make the step pause for longer and longer, at
// the cost of a short trial; one that loses enough ends the pauses.
func TestGroupHavingPausesWithoutGain(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	scan := newHavingScan(t, proc, 90)
	const rows, batches = 4096, 1000
	keys, values := make([]int64, rows), make([]int64, rows)
	// drop of ten groups fail HAVING.
	apply := func(drop int) (dropped int) {
		for i := range keys {
			keys[i], values[i] = int64(i/2), 99
			if i/2%10 < drop {
				values[i] = 0
			}
		}
		scan.setHavingInput(t, proc, keys, values, -1)
		require.NoError(t, scan.applyGroupHaving(proc))
		return rows - scan.ctr.buf.RowCount()
	}
	for _, drop := range []int{0, 1, 7} {
		scan.resetGroupHaving()
		for range batches {
			require.Zero(t, apply(drop))
		}
		require.Positive(t, scan.ctr.having.tested)
		require.LessOrEqual(t, scan.ctr.having.tested, int64(10*groupHavingTrialRows))
		require.Equal(t, groupHavingMaxPause, scan.ctr.having.pause)
	}
	for range groupHavingMaxPause {
		apply(9)
	}
	require.Positive(t, apply(9))
	require.True(t, scan.ctr.having.active)
	require.Zero(t, scan.ctr.having.pause)
	// One batch that drops too little still loses its rows, then the step rests.
	require.Positive(t, apply(1))
	require.Zero(t, apply(9))

	// The next execution starts afresh.
	scan.resetGroupHaving()
	require.Positive(t, apply(9))
}

// Groups longer than the trial are decided on the whole batch.
func TestGroupHavingTrialWithLongGroups(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	scan := newHavingScan(t, proc, 90)
	keys, values := make([]int64, 8192), make([]int64, 8192)
	for i := range keys {
		keys[i] = int64(i / 700)
	}
	scan.setHavingInput(t, proc, keys, values, -1)
	require.NoError(t, scan.applyGroupHaving(proc))
	require.Equal(t, 700+8192%700, scan.ctr.buf.RowCount())
}

// An error in HAVING ends the step and keeps the batch: the aggregation reports
// it if it gets that far.
func TestGroupHavingKeepsBatchOnError(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	scan := newHavingScan(t, proc, 90)
	typ := types.T_int64.ToType()
	having := scan.GroupHaving.Having[0].GetF()
	having.Args[0] = havingCall(t, "+", []types.Type{typ, typ}, havingCol(-2, 1, typ), havingCol(-2, 1, typ))
	keys := []int64{1, 2, 3, 4}
	for range 2 {
		scan.setHavingInput(t, proc, keys, []int64{0, math.MaxInt64, 0, 0}, -1)
		require.NoError(t, scan.applyGroupHaving(proc))
		require.Equal(t, 4, scan.ctr.buf.RowCount())
		require.True(t, scan.ctr.having.off)
	}
}

// The scan's aggregates must equal those of the executors in value and type.
func TestRunAggregatesMatchExecutors(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	mp := proc.Mp()
	rnd := rand.New(rand.NewPCG(5, 6))
	const rows = 3000
	starts, groups := []int{0}, make([]uint64, rows)
	for i := range groups {
		if i > 0 && rnd.IntN(4) == 0 {
			starts = append(starts, i)
		}
		groups[i] = uint64(len(starts))
	}
	for _, typ := range []types.Type{
		types.T_int8.ToType(), types.T_int16.ToType(), types.T_int32.ToType(), types.T_int64.ToType(),
		types.T_uint8.ToType(), types.T_uint16.ToType(), types.T_uint32.ToType(), types.T_uint64.ToType(),
		types.New(types.T_decimal64, 15, 2), types.T_date.ToType(), types.T_datetime.ToType(),
		types.T_timestamp.ToType(), types.T_time.ToType(),
	} {
		arg := vector.NewVec(typ, mp)
		require.NoError(t, arg.PreExtend(rows, mp))
		arg.SetLength(rows)
		data := vector.MustFixedColAsSlice[byte](arg, rows*typ.TypeSize())
		for i := range data {
			data[i] = byte(rnd.Uint32())
		}
		for op, name := range map[RunAggregateOp]string{RunCount: "count", RunSum: "sum", RunMin: "min", RunMax: "max"} {
			if name == "sum" && !typ.Oid.IsInteger() && !typ.Oid.IsDecimal() {
				_, ok := NewRunAggregate(op, 0, typ, typ)
				require.False(t, ok)
				continue
			}
			fn := havingCall(t, name, []types.Type{typ}, havingCol(0, 0, typ))
			result := types.MustTypeFromPlan(fn.Typ)
			agg, ok := NewRunAggregate(op, 0, typ, result)
			require.True(t, ok, "%s(%s)", name, typ)

			exec, err := aggexec.MakeGroupAgg(mp, fn.GetF().Func.Obj, false, nil, nil, typ)
			require.NoError(t, err)
			require.NoError(t, exec.GroupGrow(len(starts)))
			require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{arg}))
			want, err := exec.Flush()
			require.NoError(t, err)
			require.Len(t, want, 1)

			got := vector.NewVec(result, mp)
			require.NoError(t, got.PreExtend(len(starts), mp))
			got.SetLength(len(starts))
			require.True(t, agg.fill(got, arg, starts, rows))
			require.Equal(t, want[0].GetType().Oid, got.GetType().Oid)
			for run := range starts {
				require.Equal(t, want[0].GetRawBytesAt(run), got.GetRawBytesAt(run), "%s(%s) run %d", name, typ, run)
			}
			want[0].Free(mp)
			got.Free(mp)
			exec.Free()
		}
		arg.GetNulls().Add(7)
		count, _ := NewRunAggregate(RunCount, 0, typ, types.T_int64.ToType())
		require.False(t, count.fill(nil, arg, starts, rows), "NULLs are left to the aggregation")
		arg.Free(mp)
	}
}
