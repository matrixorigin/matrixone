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

package membershipcollect

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func int64Vec(t *testing.T, mp *mpool.MPool, keys []int64) *vector.Vector {
	v := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(v, keys, nil, mp))
	return v
}

func collect(t *testing.T, mp *mpool.MPool, keys []int64) *KeyCollector {
	c, err := NewKeyCollector(types.T_int64, BloomSize{}, nil)
	require.NoError(t, err)
	v := int64Vec(t, mp, keys)
	defer v.Free(mp)
	require.NoError(t, c.Add(v))
	return c
}

func requireMembers(t *testing.T, c *KeyCollector, want []int64) {
	f, card, err := c.Build(context.Background(), nil)
	require.NoError(t, err)
	defer f.Free()
	distinct := map[int64]bool{}
	for _, k := range want {
		distinct[k] = true
		require.True(t, f.Test(types.EncodeFixed(k)), k)
	}
	require.EqualValues(t, len(distinct), card)
}

func TestKeyCollectorMerge(t *testing.T) {
	mp := mpool.MustNewZero()
	dense := func(from, n int64) []int64 {
		keys := make([]int64, n)
		for i := range keys {
			keys[i] = from + int64(i)
		}
		return keys
	}
	sparse := make([]int64, 300)
	for i := range sparse {
		sparse[i] = int64(i) << 24
	}
	for _, tc := range []struct {
		name  string
		parts [][]int64
	}{
		{"pages", [][]int64{dense(0, 5000), dense(3000, 5000), dense(1<<40, 100)}},
		{"pages and keys", [][]int64{dense(0, 5000), sparse}},
		{"keys and pages", [][]int64{sparse, dense(7, 70000)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parts := make([]*KeyCollector, len(tc.parts))
			var all []int64
			for i, keys := range tc.parts {
				parts[i] = collect(t, mp, keys)
				all = append(all, keys...)
			}
			require.NoError(t, parts[0].Merge(parts[1:]))
			requireMembers(t, parts[0], all)
			parts[0].Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestGroupTake(t *testing.T) {
	mp := mpool.MustNewZero()
	g := NewGroup(0, false)
	g.Register()
	g.Register()
	g.Publish(collect(t, mp, []int64{1}), nil)
	_, err := g.Take()
	require.ErrorContains(t, err, "published 1 of 2")
	g.Reset()

	g.Register()
	g.Register()
	g.Publish(collect(t, mp, []int64{1}), nil)
	g.Publish(nil, context.Canceled)
	_, err = g.Take()
	require.ErrorIs(t, err, context.Canceled)
	g.Reset()

	g.Register()
	g.Publish(collect(t, mp, []int64{1, 2}), nil)
	parts, err := g.Take()
	require.NoError(t, err)
	require.Len(t, parts, 1)
	parts[0].Free()

	g.Free()
	g.Publish(collect(t, mp, []int64{3}), nil)
	require.Zero(t, mp.CurrNB(), "keys published after Free are freed")
}

func TestMembershipCollectPassesBatchesAndPublishes(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	g := NewGroup(0, false)
	op := NewArgument(1, types.T_int64, true, g)
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = int64Vec(t, mp, []int64{7, 8, 9})
	bat.Vecs[1] = int64Vec(t, mp, []int64{10, 20, 30})
	bat.SetRowCount(3)
	defer bat.Clean(mp)
	op.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	require.NoError(t, op.Prepare(proc))
	res, err := vm.Exec(op, proc)
	require.NoError(t, err)
	require.Equal(t, 3, res.Batch.RowCount())
	require.Equal(t, int64(7), vector.GetFixedAtNoTypeCheck[int64](res.Batch.Vecs[0], 0))
	res, err = vm.Exec(op, proc)
	require.NoError(t, err)
	require.Nil(t, res.Batch)
	parts, err := g.Take()
	require.NoError(t, err)
	require.Len(t, parts, 1)
	requireMembers(t, parts[0], []int64{10, 20, 30})
	parts[0].Free()
	op.Free(proc, false, nil)
}

// A collector of a consuming group keeps its input batches and counts their rows; varchar
// keys go to a bloom filter of the group's size and seed.
func TestMembershipCollectConsumesBatches(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	g := NewGroup(100, true)
	require.True(t, g.Consumes())
	op := NewArgument(0, types.T_varchar, true, g)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeVarcharVector([]string{"k1", "k2", "k3"}, nil, mp)
	bat.SetRowCount(3)
	defer bat.Clean(mp)
	op.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
	require.NoError(t, op.Prepare(proc))
	res, err := vm.Exec(op, proc)
	require.NoError(t, err)
	require.True(t, res.Batch.IsEmpty(), "the batch is kept")
	res, err = vm.Exec(op, proc)
	require.NoError(t, err)
	require.Nil(t, res.Batch)
	parts, err := g.Take()
	require.NoError(t, err)
	require.Len(t, parts, 1)
	require.EqualValues(t, 3, parts[0].Rows())
	f, n, err := parts[0].Build(context.Background(), nil)
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
	for _, k := range []string{"k1", "k2", "k3"} {
		require.True(t, f.Test([]byte(k)))
	}
	f.Free()
	parts[0].Free()
	op.Free(proc, false, nil)

	g.PassBatches()
	require.False(t, g.Consumes())
}

func TestMembershipCollectKeyTypeMismatch(t *testing.T) {
	for _, required := range []bool{true, false} {
		proc := testutil.NewProcess(t)
		mp := proc.Mp()
		g := NewGroup(0, false)
		op := NewArgument(0, types.T_int32, required, g)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = int64Vec(t, mp, []int64{1})
		bat.SetRowCount(1)
		op.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
		require.NoError(t, op.Prepare(proc))
		_, err := vm.Exec(op, proc)
		if required {
			require.ErrorContains(t, err, "type mismatch")
		} else {
			require.NoError(t, err)
			_, err = g.Take()
			require.ErrorContains(t, err, "type mismatch", "the hash build publishes no membership")
		}
		op.Free(proc, false, nil)
		bat.Clean(mp)
	}
}

var _ docfilter.MembershipFilter = (*docfilter.CPagedBitmapFilter)(nil)
