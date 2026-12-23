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

// newHavingScan groups (k bigint, d decimal(38,0)) by k with HAVING max(d) > limit;
// sum(d) is computed as well, because its error must not get lost.
func newHavingScan(t *testing.T, proc *process.Process, limit int64) *TableScan {
	key, dec := types.T_int64.ToType(), types.New(types.T_decimal128, 38, 0)
	agg := func(name string) aggexec.AggFuncExecExpression {
		fn := havingCall(t, name, []types.Type{dec}, havingCol(0, 1, dec))
		return aggexec.MakeAggFunctionExpression(fn.GetF().Func.Obj, false, fn.GetF().Args, nil)
	}
	lit := &pbplan.Expr{Typ: plan.MakePlan2Type(&dec), Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{
		Value: &pbplan.Literal_Decimal128Val{Decimal128Val: &pbplan.Decimal128{A: limit}}}}}
	scan := NewArgument()
	scan.Types = []pbplan.Type{plan.MakePlan2Type(&key), plan.MakePlan2Type(&dec)}
	scan.Reader = &keyRunTestReader{runs: true}
	scan.GroupHaving = &GroupHaving{
		Aggs:   []aggexec.AggFuncExecExpression{agg("max"), agg("sum")},
		Having: []*pbplan.Expr{havingCall(t, ">", []types.Type{dec, dec}, havingCol(-2, 1, dec), lit)},
	}
	t.Cleanup(func() {
		scan.ctr.having.free()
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
	bat.Vecs[1] = vector.NewVec(types.New(types.T_decimal128, 38, 0), proc.Mp())
	for i, k := range keys {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], k, i == nullKey, proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.Decimal128{B0_63: uint64(values[i])}, false, proc.Mp()))
	}
	bat.SetRowCount(len(keys))
	tableScan.ctr.buf = bat
}

func (tableScan *TableScan) havingRows() [][2]int64 {
	rows := make([][2]int64, 0, tableScan.ctr.buf.RowCount())
	keys := vector.MustFixedColNoTypeCheck[int64](tableScan.ctr.buf.Vecs[0])
	values := vector.MustFixedColNoTypeCheck[types.Decimal128](tableScan.ctr.buf.Vecs[1])
	for i := range tableScan.ctr.buf.RowCount() {
		rows = append(rows, [2]int64{keys[i], int64(values[i].B0_63)})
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
		scan.ctr.having.skip = 0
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

// Batches that lose nothing make the step pause for longer and longer; one that
// loses rows ends the pauses.
func TestGroupHavingPausesWithoutGain(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	scan := newHavingScan(t, proc, 90)
	keys := []int64{1, 2, 3, 4}
	apply := func(value int64) {
		scan.setHavingInput(t, proc, keys, []int64{value, value, value, value}, -1)
		require.NoError(t, scan.applyGroupHaving(proc))
	}
	for range 2000 {
		apply(99)
	}
	tests := scan.ctr.having.tested / int64(len(keys))
	require.Less(t, tests, int64(16))
	require.Equal(t, 1<<groupHavingMaxBackoff, 1<<scan.ctr.having.backoff)
	for range 1<<groupHavingMaxBackoff + 1 {
		apply(0)
	}
	require.Equal(t, 2, scan.ctr.buf.RowCount())
	require.Zero(t, scan.ctr.having.backoff)
	apply(0)
	require.Equal(t, 2, scan.ctr.buf.RowCount())

	scan.resetGroupHaving()
	apply(0)
	require.Equal(t, 2, scan.ctr.buf.RowCount())
}

// A group whose aggregate cannot be computed must reach the aggregation, which
// reports the error, although HAVING would drop it.
func TestGroupHavingKeepsBatchOnError(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	scan := newHavingScan(t, proc, 90)
	bad := havingCall(t, "sum", []types.Type{types.T_int64.ToType()}, havingCol(0, 5, types.T_int64.ToType()))
	bad.GetF().Args[0].Expr = &pbplan.Expr_F{F: &pbplan.Function{Func: &pbplan.ObjectRef{Obj: -1}}}
	scan.GroupHaving.Aggs[1] = aggexec.MakeAggFunctionExpression(bad.GetF().Func.Obj, false, bad.GetF().Args, nil)
	keys, values := []int64{1, 2, 3, 4}, []int64{0, 0, 0, 0}
	for range 2 {
		scan.setHavingInput(t, proc, keys, values, -1)
		require.NoError(t, scan.applyGroupHaving(proc))
		require.Equal(t, 4, scan.ctr.buf.RowCount())
		require.True(t, scan.ctr.having.off)
	}
}
