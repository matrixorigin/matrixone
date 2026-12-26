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

package hashjoin

import (
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func residentExtremumJoin() *HashJoin {
	typ := types.T_int64.ToType()
	return &HashJoin{
		JoinType:    plan.Node_RIGHT,
		IsRightJoin: true,
		HashOnPK:    true,
		EqConds:     [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}},
		ResultCols: []colexec.ResultPos{
			colexec.NewResultPos(1, 0),
			colexec.NewResultPos(0, 1),
		},
	}
}

func TestResidentExtremumEligibility(t *testing.T) {
	typ := types.T_int64.ToType()
	key := newExpr(0, typ)
	arg := newExpr(1, typ)

	tests := []struct {
		name   string
		mutate func(*HashJoin, *plan.Expr, *plan.Expr)
	}{
		{name: "inner", mutate: func(j *HashJoin, _, _ *plan.Expr) { j.JoinType = plan.Node_INNER }},
		{name: "not-right-join", mutate: func(j *HashJoin, _, _ *plan.Expr) { j.IsRightJoin = false }},
		{name: "not-unique-key", mutate: func(j *HashJoin, _, _ *plan.Expr) { j.HashOnPK = false }},
		{name: "residual-condition", mutate: func(j *HashJoin, _, _ *plan.Expr) { j.NonEqCond = newExpr(0, typ) }},
		{name: "shuffle", mutate: func(j *HashJoin, _, _ *plan.Expr) { j.IsShuffle = true }},
		{name: "recursive-probe", mutate: func(j *HashJoin, _, _ *plan.Expr) { j.recursiveProbe = true }},
		{name: "can-skip-probe", mutate: func(j *HashJoin, _, _ *plan.Expr) { j.CanSkipProbe = true }},
		{name: "one-sided-equality", mutate: func(j *HashJoin, _, _ *plan.Expr) { j.EqConds = j.EqConds[:1] }},
		{name: "wrong-group-result", mutate: func(j *HashJoin, _, _ *plan.Expr) {
			j.ResultCols[0] = colexec.NewResultPos(0, 0)
		}},
		{name: "wrong-value-relation", mutate: func(j *HashJoin, _, _ *plan.Expr) {
			j.ResultCols[1] = colexec.NewResultPos(1, 1)
		}},
		{name: "non-integer-key", mutate: func(j *HashJoin, k, _ *plan.Expr) {
			*k = *newExpr(0, types.T_varchar.ToType())
		}},
		{name: "mismatched-equality-type", mutate: func(j *HashJoin, _, _ *plan.Expr) {
			j.EqConds[0][0] = newExpr(0, types.T_int32.ToType())
		}},
		{name: "key-result-out-of-range", mutate: func(j *HashJoin, k, _ *plan.Expr) {
			*k = *newExpr(2, typ)
		}},
		{name: "value-result-out-of-range", mutate: func(j *HashJoin, _, a *plan.Expr) {
			*a = *newExpr(2, typ)
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			j := residentExtremumJoin()
			k, a := *key, *arg
			tc.mutate(j, &k, &a)
			_, ok := j.extremumColumn(&k, &a)
			require.False(t, ok)
		})
	}

	j := residentExtremumJoin()
	value, ok := j.extremumColumn(key, arg)
	require.True(t, ok)
	require.Equal(t, int32(1), value)

	missingColumn := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}}
	_, ok = j.extremumColumn(missingColumn, arg)
	require.False(t, ok)
}

// The Group integration test exercises real aggregate states. Inject errors
// only on the second unit here, after a committed prefix.
type extremumFault struct {
	aggexec.GroupAggFuncExec
	preflight, fill error
	calls           int
}

func (a *extremumFault) PreflightBatchFill(offset int, _ []uint64, _ []*vector.Vector) error {
	if offset == 0 {
		return nil
	}
	return a.preflight
}

func (a *extremumFault) BatchFill(offset int, _ []uint64, _ []*vector.Vector) error {
	a.calls++
	if offset == 0 {
		return nil
	}
	return a.fill
}

func TestResidentExtremumCursor(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	groups, err := hashmap.NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer groups.Free()
	build, err := hashmap.NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer build.Free()
	seed := testutil.MakeInt64Vector([]int64{1, 2}, nil, mp)
	defer seed.Free(mp)
	_, _, err = groups.NewIterator().Insert(0, 1, []*vector.Vector{seed})
	require.NoError(t, err)
	_, _, err = build.NewIterator().Insert(0, 2, []*vector.Vector{seed})
	require.NoError(t, err)
	const n = hashmap.UnitLimit
	fatal := errors.New("extremum failure")
	for _, tc := range []struct {
		name                     string
		tail                     []int64
		preflight, fill, wantErr error
		consumed, calls          int
	}{
		{"two units", []int64{1}, nil, nil, nil, n + 1, 2},
		{"first match", []int64{1, 2}, nil, nil, nil, n, 1},
		{"sparse", []int64{1, 3, 4}, nil, nil, nil, n, 1},
		{"retry before fill", []int64{1}, mpool.ErrAllocationAccountCapacity, nil, nil, n, 1},
		{"preflight failure", []int64{1}, fatal, nil, fatal, n, 1},
		{"capacity during fill", []int64{1}, nil, mpool.ErrAllocationAccountCapacity, mpool.ErrAllocationAccountCapacity, n, 2},
		{"oversize", make([]int64, colexec.DefaultBatchSize+1-n), nil, nil, nil, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := make([]int64, n, n+len(tc.tail))
			for i := range keys {
				keys[i] = 1
			}
			keys = append(keys, tc.tail...)
			b := batch.NewWithSize(2)
			defer b.Clean(mp)
			b.Vecs[0] = testutil.MakeInt64Vector(keys, nil, mp)
			b.Vecs[1] = testutil.MakeInt64Vector(keys, nil, mp)
			b.SetRowCount(len(keys))
			j := residentExtremumJoin()
			j.ctr.leftBat, j.ctr.eqCondVecs = b, b.Vecs[:1]
			j.ctr.probeHashOnPK, j.ctr.probeState = true, psNextBatch
			j.ctr.itr = build.NewIterator()
			agg := &extremumFault{preflight: tc.preflight, fill: tc.fill}
			j.extremum = residentExtremum{groups: groups.NewTransactionalIterator(), agg: agg, value: 1}
			require.ErrorIs(t, j.probeExtremum(&vm.CallResult{}), tc.wantErr)
			require.Equal(t, tc.consumed, j.ctr.lastIdx)
			require.Equal(t, tc.consumed, j.extremum.rows)
			require.Equal(t, tc.calls, agg.calls)
		})
	}
	j := residentExtremumJoin()
	j.ctr.state = End
	j.OpAnalyzer = process.NewAnalyzer(0, false, false, "resident-extremum-test")
	typ := types.T_int64.ToType()
	result, rows, err := j.CallWithExtremum(proc, j.OpAnalyzer, newExpr(0, typ), newExpr(1, typ), groups.NewTransactionalIterator(), &extremumFault{})
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)
	require.Zero(t, rows)
	require.Zero(t, j.extremum)
}

func TestResidentExtremumWholeBatch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	build, err := hashmap.NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer build.Free()
	seed := testutil.MakeInt64Vector([]int64{-1, 0, 3}, nil, mp)
	defer seed.Free(mp)
	_, _, err = build.NewIterator().Insert(0, 3, []*vector.Vector{seed})
	require.NoError(t, err)
	for _, tc := range []struct {
		name                 string
		runs                 int
		miss, null, accepted bool
	}{
		{"single", 1, false, false, true},
		{"at limit", hashmap.UnitLimit, false, false, true},
		{"over limit", hashmap.UnitLimit + 1, false, false, false},
		{"last run absent", 2, true, false, false},
		{"NULL key", 2, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const n = 2 * hashmap.UnitLimit
			keys := make([]int64, n)
			for i := range keys {
				keys[i] = -int64(i * tc.runs / n % 2)
			}
			if tc.miss {
				keys[n-1] = 4
			}
			b := batch.NewWithSize(2)
			defer b.Clean(mp)
			b.Vecs[0] = testutil.MakeInt64Vector(keys, nil, mp)
			b.Vecs[1] = testutil.MakeInt64Vector(make([]int64, n), nil, mp)
			if tc.null {
				b.Vecs[0].GetNulls().Add(n - 1)
			}
			b.SetRowCount(n)
			j := residentExtremumJoin()
			j.ResultCols[0], j.ResultCols[1] = j.ResultCols[1], j.ResultCols[0]
			j.ctr.leftBat, j.ctr.eqCondVecs = b, b.Vecs[:1]
			j.ctr.probeHashOnPK, j.ctr.probeTrackBuildMatches, j.ctr.probeState = true, true, psNextBatch
			j.ctr.itr = build.NewIterator()
			j.ctr.rightRowsMatched = new(bitmap.Bitmap)
			require.NoError(t, j.ctr.rightRowsMatched.InitWithSize(3, mp))
			defer j.ctr.rightRowsMatched.Free()
			j.extremum = residentExtremum{value: 1}
			var result vm.CallResult
			if tc.accepted {
				// Equal endpoints do not prove a constant block.
				k := vector.MustFixedColWithTypeCheck[int64](b.Vecs[0])
				saved := k[1]
				k[1] = 4
				require.NoError(t, j.probeExtremum(&result))
				require.Nil(t, result.Batch)
				require.Zero(t, j.ctr.rightRowsMatched.Count())
				k[1] = saved

				// A prefix cannot prove matches for the trailing physical rows.
				b.SetRowCount(n - 1)
				require.NoError(t, j.probeExtremum(&result))
				require.Nil(t, result.Batch)
				require.Zero(t, j.ctr.rightRowsMatched.Count())
				b.SetRowCount(n)
				sel, err := b.OwnSelection(mp, n)
				require.NoError(t, err)
				sel.Add(0)
				b.SetSelection(sel)
				require.NoError(t, j.probeExtremum(&result))
				require.Nil(t, result.Batch)
				require.Zero(t, j.ctr.rightRowsMatched.Count())
				b.ClearSelection()
			}
			require.NoError(t, j.probeExtremum(&result))
			if !tc.accepted {
				require.Nil(t, result.Batch)
				require.Same(t, b, j.ctr.leftBat)
				require.Zero(t, j.ctr.rightRowsMatched.Count())
				return
			}
			require.Nil(t, j.ctr.leftBat)
			require.NotNil(t, result.Batch)
			require.Equal(t, n, result.Batch.RowCount())
			require.Same(t, b.Vecs[1], result.Batch.Vecs[0])
			require.Same(t, b.Vecs[0], result.Batch.Vecs[1])
			require.True(t, j.ctr.rightRowsMatched.Contains(1))
			require.Equal(t, tc.runs > 1, j.ctr.rightRowsMatched.Contains(0))
			require.False(t, j.ctr.rightRowsMatched.Contains(2))
		})
	}
}
