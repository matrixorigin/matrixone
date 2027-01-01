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
	"math"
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
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func markTerm(t *testing.T, pos int32, qualified bool) *plan.Expr {
	t.Helper()
	return markComparisonTerm(t, "=", pos, qualified)
}

func markCall(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
	t.Helper()
	inputs := make([]types.Type, len(args))
	for i, a := range args {
		inputs[i] = types.T(a.Typ.Id).ToType()
	}
	fn, err := function.GetFunctionByName(context.Background(), name, inputs)
	require.NoError(t, err)
	return &plan.Expr{
		Typ: plan.Type{Id: int32(fn.GetReturnType().Oid), NotNullable: name == "istrue"},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name, Obj: fn.GetEncodedOverloadID()},
			Args: args,
		}},
	}
}

func markComparisonTerm(t *testing.T, op string, pos int32, qualified bool) *plan.Expr {
	t.Helper()
	col := func(side int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: side, ColPos: pos}}}
	}
	term := markCall(t, op, col(pos%2), col(1-pos%2))
	if qualified {
		return markCall(t, "istrue", term)
	}
	return term
}

func markProbeFixture(t *testing.T, values []int32, qualified bool) (*LoopJoin, *process.Process, *mpool.AllocationAccount) {
	t.Helper()
	return markProbeWithBuild(t, values, qualified, [][]int32{{7, 7, 0}, {-1, 9}})
}

func markProbeWithBuild(t *testing.T, values []int32, qualified bool, build [][]int32) (*LoopJoin, *process.Process, *mpool.AllocationAccount) {
	t.Helper()
	join, proc, account := newLoopJoinCancellationFixture(t, plan.Node_MARK, build)
	join.NonEqCond = markTerm(t, 0, qualified)
	probe := join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
	probe.Vecs[0].Free(proc.Mp())
	probe.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
	probe.SetRowCount(len(values))
	return join, proc, account
}

func TestMarkProbeTupleWindows(t *testing.T) {
	for _, tc := range []struct {
		name      string
		qualified bool
		slack     int
	}{
		{"bare/exact", false, 0},
		{"bare/one-byte-left", false, 1},
		{"bare/four-bytes-left", false, 4},
		{"is-true/exact", true, 0},
		{"is-true/one-byte-left", true, 1},
		{"is-true/four-bytes-left", true, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qualified := tc.qualified
			const window = 300
			n := window * 3
			x, y, want := make([]int32, n), make([]int32, n), make([]bool, n)
			for i := range x {
				x[i] = []int32{7, -1, 0, 9, 7, -1}[i%6]
				y[i] = []int32{8, 8, 0, 8, 0, 0}[i%6]
				want[i] = i%6 < 4
			}
			join, proc, account := markProbeFixture(t, x, qualified)
			join.NonEqCond = colexec.RewriteFilterExprList([]*plan.Expr{join.NonEqCond, markTerm(t, 1, qualified)})
			join.LeftTypes = append(join.LeftTypes, types.T_int32.ToType())
			join.RightTypes = append(join.RightTypes, types.T_int32.ToType())
			probe := join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
			probe.Vecs = append(probe.Vecs, testutil.MakeInt32Vector(y, nil, proc.Mp()))
			build := join.ctr.mp.GetBatches()
			build[0].Vecs = append(build[0].Vecs, testutil.MakeInt32Vector([]int32{8, 8, 0}, nil, proc.Mp()))
			constant, err := vector.NewConstFixed(types.T_int32.ToType(), int32(8), 2, proc.Mp())
			require.NoError(t, err)
			build[1].Vecs = append(build[1].Vecs, constant)
			if qualified {
				// A NULL component must not match a zero with identical bytes.
				probe.Vecs[1].GetNulls().Add(2)
				build[1].Vecs[0].GetNulls().Add(1)
				want[2] = false
				for i := 3; i < n; i += 6 {
					want[i] = false
				}
			}
			// A row is an int32 plus a boolean. All limits admit the same window.
			join.ctr.resultBatchByteLimit = window*5 + tc.slack
			require.NoError(t, join.Prepare(proc))
			counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
			join.ctr.expr = counter
			for start := 0; start < n; start += window {
				res, err := vm.Exec(join, proc)
				require.NoError(t, err)
				require.NotNil(t, res.Batch)
				require.Equal(t, window, res.Batch.RowCount())
				require.Equal(t, x[start:start+window], vector.MustFixedColNoTypeCheck[int32](res.Batch.Vecs[0]))
				require.Equal(t, want[start:start+window], vector.MustFixedColNoTypeCheck[bool](res.Batch.Vecs[1]))
				require.False(t, res.Batch.Vecs[1].HasNull())
			}
			t.Logf("byte limit %d, condition evaluations %d", join.ctr.resultBatchByteLimit, counter.evals)
			res, err := vm.Exec(join, proc)
			require.NoError(t, err)
			require.Nil(t, res.Batch)
			join.Reset(proc, false, nil)
			join.Free(proc, false, nil)
			require.Zero(t, account.Snapshot().Used)
			require.Zero(t, counter.evals, "an indexed window must yield before scanning the next row")
		})
	}
}

func TestMarkProbeFallback(t *testing.T) {
	for _, test := range []struct {
		name      string
		n         int
		qualified bool
		eval      bool
	}{
		{"point", 1, true, true}, {"short", 32, true, true}, {"threshold", 33, true, false},
		{"raw-late-null", 65, false, true}, {"raw-probe-null", 65, false, true},
		{"oversize", colexec.DefaultBatchSize + 65, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			values := make([]int32, test.n)
			values[0] = 8
			join, proc, _ := markProbeFixture(t, values, test.qualified)
			switch test.name {
			case "raw-late-null":
				join.ctr.mp.GetBatches()[1].Vecs[0].GetNulls().Add(1)
			case "raw-probe-null":
				join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0].Vecs[0].GetNulls().Add(0)
			}
			require.NoError(t, join.Prepare(proc))
			counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
			join.ctr.expr = counter
			count := 0
			for {
				res, err := vm.Exec(join, proc)
				require.NoError(t, err)
				if res.Batch == nil {
					break
				}
				require.LessOrEqual(t, res.Batch.RowCount(), colexec.DefaultBatchSize)
				for i, v := range vector.MustFixedColNoTypeCheck[bool](res.Batch.Vecs[1]) {
					require.Equal(t, !test.qualified && count == 0, res.Batch.Vecs[1].IsNull(uint64(i)))
					if test.qualified || count != 0 {
						require.Equal(t, count != 0, v)
					}
					count++
				}
			}
			require.Equal(t, test.n, count)
			require.Equal(t, test.eval, counter.evals > 0)
		})
	}
}

func TestMarkProbeTupleWitness(t *testing.T) {
	join, _, _ := markProbeFixture(t, []int32{1, 7, 9, 8}, false)
	ctr := &join.ctr
	ctr.inBat = join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
	ctr.probeIdx = 1
	keys := markColumns(join.NonEqCond)
	build := ctr.mp.GetBatches()[1].Vecs
	// A hash group alone cannot establish a match.
	require.False(t, ctr.sameMarkTuple(keys, 1, build, 1))
	require.True(t, ctr.sameMarkTuple(keys, 2, build, 1))
	require.False(t, ctr.sameMarkTuple(keys, 2, build, 0))
}

func TestMarkProbeScratch(t *testing.T) {
	join, proc, account := markProbeFixture(t, make([]int32, 96), true)
	require.NoError(t, join.Prepare(proc))
	ctr := &join.ctr
	ctr.inBat = join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
	require.NoError(t, join.resetResultBat())
	before := account.Snapshot().Used
	ctx, cancel := context.WithCancel(proc.Ctx)
	old := proc.Ctx
	proc.Ctx = ctx
	cancel()
	slots, err := ctr.indexMarkProbe(join, proc, ctr.mp.GetBatches())
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, slots)
	require.Equal(t, before, account.Snapshot().Used)
	proc.Ctx = old
	registry, err := mpool.NewAllocationAccountRegistry(1, 8)
	require.NoError(t, err)
	tiny, err := registry.Open(1)
	require.NoError(t, err)
	join.allocationAccount = tiny
	slots, err = ctr.indexMarkProbe(join, proc, ctr.mp.GetBatches())
	join.allocationAccount = account
	require.NoError(t, err)
	require.Nil(t, slots)
	require.Zero(t, tiny.Snapshot().Used)
	require.Zero(t, registry.LiveAllocationMetadata())
}

func TestMarkProbeKeyProof(t *testing.T) {
	original := markTerm(t, 0, false)
	require.Len(t, markColumns(original), 1)
	for _, tc := range []struct {
		name   string
		modify func(left, right *plan.Expr)
	}{
		{"same side", func(l, r *plan.Expr) { r.GetCol().RelPos = l.GetCol().RelPos }},
		{"mixed", func(l, r *plan.Expr) { r.Typ.Id = int32(types.T_uint32) }},
		{"float", func(l, r *plan.Expr) { l.Typ.Id = int32(types.T_float32); r.Typ.Id = l.Typ.Id }},
		{"computed", func(l, r *plan.Expr) { r.Expr = original.Expr }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			term := markTerm(t, 0, false)
			args := term.GetF().Args
			tc.modify(args[0], args[1])
			require.Nil(t, markColumns(term))
		})
	}
	require.Nil(t, markColumns(colexec.RewriteFilterExprList([]*plan.Expr{original, original, original})))
}

func TestRangeMarkProbe(t *testing.T) {
	// Build values are [7, 7, NULL], [-1, 9]. A later batch can both
	// resolve an earlier UNKNOWN to TRUE and extend the running bound.
	for _, tc := range []struct {
		op        string
		qualified bool
		want      []bool
	}{
		{"<", false, []bool{true, true, false, false, true, true, true, false}},
		{"<=", true, []bool{true, true, true, false, true, true, true, false}},
		{">", false, []bool{true, true, true, true, true, false, false, false}},
		{">=", true, []bool{true, true, true, true, true, true, false, false}},
	} {
		t.Run(tc.op, func(t *testing.T) {
			values := []int32{6, 8, 9, 10, 0, -1, -2, 0}
			join, proc, _ := markProbeFixture(t, values, tc.qualified)
			join.NonEqCond = markComparisonTerm(t, tc.op, 0, tc.qualified)
			probe := join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
			probe.Vecs[0].GetNulls().Add(7)
			join.ctr.mp.GetBatches()[0].Vecs[0].GetNulls().Add(2)
			// Leave space in the result batch, but not enough for the next row.
			join.ctr.resultBatchByteLimit = 3*5 + 1
			require.NoError(t, join.Prepare(proc))
			counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
			join.ctr.expr = counter
			seen := 0
			for {
				res, err := vm.Exec(join, proc)
				require.NoError(t, err)
				if res.Batch == nil {
					break
				}
				require.LessOrEqual(t, res.Batch.RowCount(), 3)
				marker := res.Batch.Vecs[1]
				for i, v := range vector.MustFixedColNoTypeCheck[bool](marker) {
					require.Less(t, seen, len(tc.want))
					unknown := !tc.qualified && !tc.want[seen]
					require.Equal(t, unknown, marker.IsNull(uint64(i)))
					if !unknown {
						require.Equal(t, tc.want[seen], v)
					}
					seen++
				}
			}
			require.Equal(t, len(values), seen)
			require.Zero(t, counter.evals)
		})
	}
}

func TestRangeMarkScanBoundary(t *testing.T) {
	// Successive probes need the last value before the boundary, the
	// first value after it, then the NULL at the end of the vector.
	const n = colexec.DefaultBatchSize
	values := make([]int32, n+2)
	values[n-1], values[n], values[n+1] = 8, 9, 10
	join, proc, _ := newLoopJoinCancellationFixture(t, plan.Node_MARK, [][]int32{{}, values})
	build := join.ctr.mp.GetBatches()
	build[1].Vecs[0].GetNulls().Add(n + 1)
	probe := join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
	probe.Vecs[0].Free(proc.Mp())
	probe.Vecs[0] = testutil.MakeInt32Vector([]int32{7, 8, 9, 8}, nil, proc.Mp())
	probe.SetRowCount(4)
	fn, err := join.ctr.newRangeProbe(proc, markComparisonTerm(t, "<", 0, false), probe)
	require.NoError(t, err)
	require.NotNil(t, fn)
	for row, want := range []bool{true, true, false, true} {
		match, unknown, err := fn(row)
		require.NoError(t, err)
		require.Equal(t, want, match)
		require.Equal(t, !want, unknown)
	}
}

func TestRangeMarkEligibilityAndCancel(t *testing.T) {
	join, proc, _ := markProbeFixture(t, []int32{8, 6}, false)
	probe := join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
	term := markComparisonTerm(t, ">", 0, false)
	args := term.GetF().Args
	args[0], args[1] = args[1], args[0]
	// build > probe. The first build batch alone cannot match 8.
	probeFn, err := join.ctr.newRangeProbe(proc, term, probe)
	require.NoError(t, err)
	require.NotNil(t, probeFn)
	matched, unknown, err := probeFn(0)
	require.NoError(t, err)
	require.True(t, matched)
	require.False(t, unknown)
	for _, expr := range []*plan.Expr{join.NonEqCond, colexec.RewriteFilterExprList([]*plan.Expr{term, join.NonEqCond})} {
		fn, err := join.ctr.newRangeProbe(proc, expr, probe)
		require.NoError(t, err)
		require.Nil(t, fn)
	}
	// Check cancellation inside the scan, after binding the inputs.
	probeFn, err = join.ctr.newRangeProbe(proc, term, probe)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(proc.Ctx)
	proc.Ctx = ctx
	cancel()
	_, _, err = probeFn(0)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRangeMarkBuildLifetime(t *testing.T) {
	join, proc, account := markProbeFixture(t, []int32{6, 10}, true)
	join.NonEqCond = markComparisonTerm(t, "<", 0, true)
	child := join.GetChildren(0).(*colexec.MockOperator)
	// An unsupported probe batch must still fall back after a fast batch.
	grouped := makeInt32LoopJoinBatch(proc.Mp(), []int32{6, 10})
	grouped.Vecs[0].GetGrouping().Add(0)
	child.WithBatchs([]*batch.Batch{grouped})

	run := func(want []bool, fallback bool) {
		t.Helper()
		counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
		join.ctr.expr = counter
		res, err := vm.Exec(join, proc)
		join.ctr.expr = counter.delegate
		require.NoError(t, err)
		require.NotNil(t, res.Batch)
		require.Equal(t, want, vector.MustFixedColNoTypeCheck[bool](res.Batch.Vecs[1]))
		require.False(t, res.Batch.Vecs[1].HasNull())
		require.Equal(t, fallback, counter.evals > 0)
	}
	require.NoError(t, join.Prepare(proc))
	run([]bool{true, false}, false)
	run([]bool{true, false}, true)
	join.Reset(proc, false, nil)
	require.Zero(t, account.Snapshot().Used)

	// A new build has a supported first batch and an unsupported last one.
	// The expression must handle the entire input, even the early match.
	child.Free(proc, false, nil)
	child.WithBatchs([]*batch.Batch{makeInt32LoopJoinBatch(proc.Mp(), []int32{1, 5, 10})})
	build := []*batch.Batch{
		makeInt32LoopJoinBatch(proc.Mp(), []int32{2}),
		makeInt32LoopJoinBatch(proc.Mp(), []int32{7}),
	}
	build[1].Vecs[0].GetGrouping().Add(0)
	join.ctr.mp = message.NewJoinMap(message.GroupSels{}, nil, nil, nil, build, proc.Mp())
	join.ctr.mp.IncRef(1)
	join.ctr.state = Probe
	require.NoError(t, join.Prepare(proc))
	run([]bool{true, true, false}, true)
	res, err := vm.Exec(join, proc)
	require.NoError(t, err)
	require.Nil(t, res.Batch)
}

func TestRangeMarkConstantBuild(t *testing.T) {
	join, proc, _ := markProbeFixture(t, []int32{-2, 3, 4, 0}, false)
	probe := join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
	probe.Vecs[0].GetNulls().Add(3)
	build := join.ctr.mp.GetBatches()
	for _, b := range build {
		v, err := vector.NewConstFixed(types.T_int32.ToType(), int32(3), b.RowCount(), proc.Mp())
		require.NoError(t, err)
		b.Vecs[0].Free(proc.Mp())
		b.Vecs[0] = v
	}
	term := markComparisonTerm(t, "<=", 0, false)
	fn, err := join.ctr.newRangeProbe(proc, term, probe)
	require.NoError(t, err)
	require.NotNil(t, fn)
	for row, want := range []bool{true, true, false, false} {
		match, unknown, err := fn(row)
		require.NoError(t, err)
		require.Equal(t, want, match)
		require.Equal(t, row == 3, unknown)
	}
	// A later NULL changes a miss into UNKNOWN, but cannot undo a match.
	last := build[1]
	last.Vecs[0].Free(proc.Mp())
	last.Vecs[0] = vector.NewConstNull(types.T_int32.ToType(), last.RowCount(), proc.Mp())
	fn, err = join.ctr.newRangeProbe(proc, term, probe)
	require.NoError(t, err)
	require.NotNil(t, fn)
	for _, row := range []int{2, 0} {
		match, unknown, err := fn(row)
		require.NoError(t, err)
		require.Equal(t, row == 0, match)
		require.Equal(t, row == 2, unknown)
	}
}

func TestMarkProbeFallibleResiduals(t *testing.T) {
	keys := make([]int32, 33)
	for i := range keys {
		keys[i] = int32(i + 1)
	}
	col := func(pos int32) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: true},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: pos}},
		}
	}
	zero := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: true},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}},
	}
	for _, op := range []struct {
		name        string
		left, right int64
	}{
		{"+", math.MaxInt64, 1},
		{"-", math.MinInt64, 1},
		{"*", math.MaxInt64, 2},
		{"time", math.MaxInt64, 0},
	} {
		for _, tc := range []struct {
			name     string
			window   int
			buildKey int32
			valid    bool
		}{
			{"indexed/excluded", 33, 99, false},
			{"split/excluded", 32, 99, false},
			{"indexed/matched", 33, 33, false},
			{"split/matched", 32, 33, false},
			{"indexed/valid", 33, 33, true},
			{"split/valid", 32, 33, true},
		} {
			t.Run(op.name+"/"+tc.name, func(t *testing.T) {
				join, proc, _ := markProbeWithBuild(t, keys, true, [][]int32{{1, tc.buildKey}})
				build := join.ctr.mp.GetBatches()[0]
				left, right := op.left, op.right
				if tc.valid {
					left, right = 3, 2
				}
				build.Vecs = append(build.Vecs,
					testutil.MakeInt64Vector([]int64{3, left}, nil, proc.Mp()),
					testutil.MakeInt64Vector([]int64{2, right}, nil, proc.Mp()))
				join.RightTypes = append(join.RightTypes, types.T_int64.ToType(), types.T_int64.ToType())
				var lhs, rhs *plan.Expr
				if op.name == "time" {
					lhs, rhs = markCall(t, "time", col(1)), markCall(t, "time", col(2))
				} else {
					lhs, rhs = markCall(t, op.name, col(1), col(2)), zero
				}
				residual := markCall(t, "istrue", markCall(t, ">", lhs, rhs))
				want := make([]bool, len(keys))
				want[0], want[32] = true, tc.valid
				join.NonEqCond = colexec.RewriteFilterExprList([]*plan.Expr{join.NonEqCond, residual})
				// One INT key and one boolean marker per output row.
				join.ctr.resultBatchByteLimit = tc.window * 5
				require.NoError(t, join.Prepare(proc))
				counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
				join.ctr.expr = counter
				for start := 0; start < len(keys); start += tc.window {
					end := min(start+tc.window, len(keys))
					res, err := vm.Exec(join, proc)
					require.Equal(t, tc.window == 33, counter.evals == 0, "unexpected probe path")
					if !tc.valid && tc.buildKey == 33 && end == len(keys) {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "got %v", err)
						return
					}
					require.NoError(t, err)
					require.NotNil(t, res.Batch)
					require.Equal(t, end-start, res.Batch.RowCount())
					require.False(t, res.Batch.Vecs[1].HasNull())
					require.Equal(t, want[start:end], vector.MustFixedColNoTypeCheck[bool](res.Batch.Vecs[1]))
				}
			})
		}
	}
}

func TestMarkProbeIndexedResidualCast(t *testing.T) {
	makeResidual := func(t *testing.T, explicit bool) *plan.Expr {
		t.Helper()
		castExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func:               &plan.ObjectRef{ObjName: "cast", Obj: function.EncodeOverloadID(function.CAST, 1)},
				SyntaxExplicitCast: explicit,
				Args: []*plan.Expr{
					{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}},
					{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
				},
			}},
		}
		zero := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: true},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}},
		}
		return markCall(t, "istrue", markCall(t, ">", castExpr, zero))
	}

	buildIndexedFixture := func(
		t *testing.T, residual *plan.Expr, probeVals []int32, probeNulls []uint64,
		buildKeys []int32, buildStrs []string, buildNulls []uint64,
	) (*LoopJoin, *process.Process, *mpool.AllocationAccount) {
		t.Helper()
		join, proc, account := markProbeWithBuild(t, probeVals, true, [][]int32{buildKeys})
		probe := join.GetChildren(0).(*colexec.MockOperator).GetBatchs()[0]
		for _, r := range probeNulls {
			probe.Vecs[0].GetNulls().Add(r)
		}
		build := join.ctr.mp.GetBatches()[0]
		for _, r := range buildNulls {
			build.Vecs[0].GetNulls().Add(r)
		}
		build.Vecs = append(build.Vecs, testutil.MakeVarcharVector(buildStrs, nil, proc.Mp()))
		join.RightTypes = append(join.RightTypes, types.T_varchar.ToType())
		join.NonEqCond = colexec.RewriteFilterExprList([]*plan.Expr{join.NonEqCond, residual})
		return join, proc, account
	}

	for _, tc := range []struct {
		name     string
		explicit bool
	}{
		{"explicit cast on unique keys", true},
		{"non-diagnostic cast on repeated keys", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const n = 64
			probeVals := make([]int32, n)
			want := make([]bool, n)
			for i := range probeVals {
				probeVals[i] = int32(i + 2)
				if !tc.explicit {
					probeVals[i] = int32(i%4 + 2)
				}
				want[i] = probeVals[i] == 2
			}
			// Unmatched key 1 and NULL key have "bad" strings and must never be cast.
			join, proc, account := buildIndexedFixture(t, makeResidual(t, tc.explicit), probeVals, []uint64{3, 7},
				[]int32{1, 2, 3, 0}, []string{"bad", "5", "-1", "bad"}, []uint64{3})
			require.NoError(t, join.Prepare(proc))
			counter := &countingLoopJoinExpression{delegate: join.ctr.expr}
			join.ctr.expr = counter

			res, err := vm.Exec(join, proc)
			require.NoError(t, err)
			require.NotNil(t, res.Batch)
			require.Equal(t, n, res.Batch.RowCount())
			require.Equal(t, want, vector.MustFixedColNoTypeCheck[bool](res.Batch.Vecs[1]))
			require.False(t, res.Batch.Vecs[1].HasNull())
			require.Zero(t, counter.evals, "indexed mark probe with build-only residual must avoid nested-loop fallback")

			res, err = vm.Exec(join, proc)
			require.NoError(t, err)
			require.Nil(t, res.Batch)
			join.Reset(proc, false, nil)
			join.Free(proc, false, nil)
			require.Zero(t, account.Snapshot().Used)
		})
	}

	t.Run("matching warnings are independent of probe window size", func(t *testing.T) {
		countWarnings := func(n int) uint64 {
			t.Helper()
			keys := make([]int32, n)
			for i := range keys {
				keys[i] = 2
			}
			join, proc, _ := buildIndexedFixture(t, makeResidual(t, true), keys, nil,
				[]int32{1, 2}, []string{"9tail", "5tail"}, nil)
			warnings := process.NewWarningDiagnosticBatch(4, true, process.NewWarningDiagnosticBudget(4096))
			defer warnings.Discard()
			proc.SetWarningDiagnosticBatch(warnings)
			defer proc.SetWarningDiagnosticBatch(nil)
			require.NoError(t, join.Prepare(proc))
			res, err := vm.Exec(join, proc)
			require.NoError(t, err)
			require.NotNil(t, res.Batch)
			require.Equal(t, n, res.Batch.RowCount())
			require.False(t, res.Batch.Vecs[1].HasNull())
			for _, found := range vector.MustFixedColNoTypeCheck[bool](res.Batch.Vecs[1]) {
				require.True(t, found)
			}
			total, records, budget, charge, _ := warnings.Take()
			budget.Release(charge)
			for _, record := range records {
				require.Contains(t, record.Message, "5tail")
			}
			return uint64(total)
		}

		// 33 rows cross the indexing threshold. Two short windows do not.
		whole := countWarnings(33)
		require.EqualValues(t, 33, whole)
		require.Equal(t, whole, countWarnings(32)+countWarnings(1))
	})

	t.Run("raises invalid arg when matched build row has bad string", func(t *testing.T) {
		probeVals := make([]int32, 40)
		for i := range probeVals {
			probeVals[i] = int32(i + 2)
		}
		join, proc, account := buildIndexedFixture(t, makeResidual(t, true), probeVals, nil,
			[]int32{1, 2}, []string{"10", "bad"}, nil)
		require.NoError(t, join.Prepare(proc))
		_, err := vm.Exec(join, proc)
		require.Error(t, err)
		require.Contains(t, err.Error(), "cast to int")
		join.Reset(proc, false, nil)
		join.Free(proc, false, nil)
		require.Zero(t, account.Snapshot().Used)
	})
}
