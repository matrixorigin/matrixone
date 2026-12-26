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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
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

func TestJoinExtremumHandoff(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	build, err := hashmap.NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer build.Free()
	keys := make([]int64, hashmap.UnitLimit*2)
	keys[1] = 1
	for i := 2; i < len(keys); i++ {
		keys[i] = int64(i % 2)
	}
	keys[len(keys)-1] = 4
	k := testutil.MakeInt64Vector(keys, nil, mp)
	defer k.Free(mp)
	v := testutil.MakeInt64Vector(keys, nil, mp)
	defer v.Free(mp)
	itr := build.NewIterator()
	_, _, err = itr.Insert(0, 2, []*vector.Vector{k})
	require.NoError(t, err)
	j := residentExtremumJoin()
	ctr := &j.ctr
	ctr.itr = itr
	ctr.leftBat = batch.NewWithSize(2)
	ctr.leftBat.Vecs[0], ctr.leftBat.Vecs[1] = k, v
	ctr.leftBat.SetRowCount(len(keys))
	ctr.eqCondVecs = []*vector.Vector{k}
	ctr.rightRowsMatched = &bitmap.Bitmap{}
	require.NoError(t, ctr.rightRowsMatched.InitWithSize(2, mp))
	defer ctr.rightRowsMatched.Free()
	ctr.probeState = psNextBatch
	ctr.probeHashOnPK = true
	ctr.probeTrackBuildMatches = true
	ctr.resBat = batch.NewWithSize(2)
	j.extremum = &ExtremumProbe{value: 1}
	input := ctr.leftBat
	var result vm.CallResult
	// A continuation or a NULL probe key cannot be handed off.
	ctr.lastIdx = 1
	require.NoError(t, j.offerExtremum(&result))
	require.Same(t, input, ctr.leftBat)
	ctr.lastIdx = 0
	k.GetNulls().Add(3)
	require.NoError(t, j.offerExtremum(&result))
	require.Same(t, input, ctr.leftBat)
	k.GetNulls().Del(3)
	require.NoError(t, j.offerExtremum(&result))
	require.Nil(t, ctr.leftBat)
	require.Same(t, ctr.resBat, result.Batch)
	require.True(t, result.Batch.IsEmpty())
	require.Same(t, k, j.extremum.Input.Vecs[0])
	require.Same(t, v, j.extremum.Input.Vecs[1])
	require.True(t, ctr.rightRowsMatched.IsEmpty())
}
