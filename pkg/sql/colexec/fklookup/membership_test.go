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

package fklookup

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestMembershipLifetime(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(32 << 20)
	require.NoError(t, err)
	row := batch.NewWithSize(1)
	row.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
	defer row.Clean(proc.Mp())
	require.NoError(t, vector.AppendFixed(row.Vecs[0], int32(7), false, proc.Mp()))
	row.SetRowCount(1)
	key := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	opens := 0
	p := Membership{account: account, allocation: proc.Mp(), Constraint: &Constraint{
		Cols: []int32{0}, ParentKeys: []*plan.Expr{key}, ChildKeys: []*plan.Expr{key},
		Visit: func(_ *process.Process, _ *mpool.MPool, _ *mpool.AllocationAccount, _ *vector.Vector, visit func(*batch.Batch) error) error {
			opens++
			if err := visit(row); err != nil {
				return err
			}
			if opens == 1 {
				return context.Canceled
			}
			return nil
		},
	}}
	_, err = p.Lookup(proc, row, 0, p.Cols)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, account.Snapshot().Used)
	ok, err := p.Lookup(proc, row, 0, p.Cols)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, vector.SetFixedAtNoTypeCheck(row.Vecs[0], 0, int32(9)))
	ok, err = p.Lookup(proc, row, 0, p.Cols)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, 2, opens)
	p.Free()
	require.Zero(t, account.Snapshot().Used)

	// Sparse demand must cache both hits and misses. A dense stream gets
	// one parent scan, and a failed point read must not publish a result.
	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
	defer input.Clean(proc.Mp())
	for n := int32(0); n < 140; n++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], n, false, proc.Mp()))
	}
	input.SetRowCount(140)
	points, scans := 0, 0
	p.PointLookup = true
	p.Visit = func(_ *process.Process, _ *mpool.MPool, _ *mpool.AllocationAccount, key *vector.Vector, visit func(*batch.Batch) error) error {
		if key == nil {
			scans++
			return visit(row)
		}
		points++
		if points == 1 {
			return context.Canceled
		}
		if vector.GetFixedAtNoTypeCheck[int32](key, 0) == 9 {
			return visit(row)
		}
		return nil
	}
	defer p.Free()
	_, err = p.Lookup(proc, input, 9, []int32{0})
	require.ErrorIs(t, err, context.Canceled)
	check := func(n int) {
		got, err := p.Lookup(proc, input, n, []int32{0})
		require.NoError(t, err)
		require.Equal(t, n == 9, got)
	}
	for range 4 {
		check(9)
		check(3)
	}
	require.Equal(t, 3, points)
	require.Zero(t, scans)
	for i := 0; i < input.RowCount(); i++ {
		check(i)
	}
	require.Equal(t, 1, scans)
	require.Less(t, points, input.RowCount())
}

func TestFloatMembershipUsesJoinEquality(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(32 << 20)
	require.NoError(t, err)

	parent := batch.NewWithSize(1)
	parent.Vecs[0] = testutil.MakeFloat64Vector([]float64{0, math.NaN()}, nil, proc.Mp())
	parent.SetRowCount(2)
	defer parent.Clean(proc.Mp())
	child := batch.NewWithSize(1)
	child.Vecs[0] = testutil.MakeFloat64Vector([]float64{math.Copysign(0, -1), math.NaN()}, nil, proc.Mp())
	child.SetRowCount(2)
	defer child.Clean(proc.Mp())

	key := &plan.Expr{Typ: plan.Type{Id: int32(types.T_float64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	cols := []int32{0}
	p := Membership{account: account, allocation: proc.Mp(), Constraint: &Constraint{
		ParentKeys: []*plan.Expr{key}, ChildKeys: []*plan.Expr{key},
		Visit: func(_ *process.Process, _ *mpool.MPool, _ *mpool.AllocationAccount, _ *vector.Vector, visit func(*batch.Batch) error) error {
			return visit(parent)
		},
	}}
	defer p.Free()
	found, err := p.Lookup(proc, child, 0, cols)
	require.NoError(t, err)
	require.True(t, found, "-0 must match +0")
	found, err = p.Lookup(proc, child, 1, cols)
	require.NoError(t, err)
	require.False(t, found, "NaN must not match itself")
}

func TestPointFilterCarriesOnlyTheRequestedString(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	rows := batch.NewWithSize(1)
	rows.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer rows.Clean(proc.Mp())
	value := bytes.Repeat([]byte("x"), 1024)
	for i := range 128 {
		value[0] = byte(i)
		require.NoError(t, vector.AppendBytes(rows.Vecs[0], value, false, proc.Mp()))
	}
	rows.SetRowCount(128)
	check := Membership{allocation: proc.Mp(), Constraint: &Constraint{PointLookup: true, OfferedCols: []int32{0}}}
	check.Visit = func(_ *process.Process, _ *mpool.MPool, _ *mpool.AllocationAccount, key *vector.Vector, _ func(*batch.Batch) error) error {
		require.Equal(t, rows.Vecs[0].GetBytesAt(42), key.GetBytesAt(0))
		size, err := key.MarshalBinarySize()
		require.NoError(t, err)
		require.Less(t, size, 2*len(value))
		return nil
	}
	defer check.Free()
	found, err := check.Lookup(proc, rows, 42, check.OfferedCols)
	require.NoError(t, err)
	require.False(t, found)
}
