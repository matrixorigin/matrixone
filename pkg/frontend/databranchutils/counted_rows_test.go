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

package databranchutils

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestPutCountedRowsInputAndCancellation(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	one := vector.NewVec(types.T_int64.ToType(), mp)
	two := vector.NewVec(types.T_int64.ToType(), mp)
	empty := vector.NewVec(types.T_int64.ToType(), mp)
	defer one.Free(mp)
	defer two.Free(mp)
	defer empty.Free(mp)
	require.NoError(t, vector.AppendFixed(one, int64(1), false, mp))
	require.NoError(t, vector.AppendFixedList(two, []int64{1, 2}, nil, mp))
	for _, tc := range []struct {
		name string
		vecs []*vector.Vector
		cols []int
		want string
	}{
		{"no key columns", []*vector.Vector{one}, nil, "require a visible row key"},
		{"negative key column", []*vector.Vector{one}, []int{-1}, "invalid counted row key column"},
		{"missing key column", []*vector.Vector{one}, []int{1}, "invalid counted row key column"},
		{"nil vector", []*vector.Vector{nil}, []int{0}, "invalid counted row key column"},
		{"different lengths", []*vector.Vector{one, two}, []int{0, 1}, "length mismatch"},
		{"reverse lengths", []*vector.Vector{two, one}, []int{0, 1}, "length mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bag, err := NewBranchHashmap()
			require.NoError(t, err)
			defer func() { require.NoError(t, bag.Close()) }()
			require.ErrorContains(t, PutCountedRows(t.Context(), bag, tc.vecs, tc.cols, mp), tc.want)
			require.Zero(t, bag.ItemCount())
		})
	}
	for _, vec := range []*vector.Vector{empty, one} {
		bag, err := NewBranchHashmap()
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, PutCountedRows(ctx, bag, []*vector.Vector{vec}, []int{0}, mp), context.Canceled)
		require.Zero(t, bag.ItemCount())
		require.NoError(t, bag.Close())
	}
	bag, err := NewBranchHashmap()
	require.NoError(t, err)
	require.NoError(t, PutCountedRows(t.Context(), bag, []*vector.Vector{empty}, []int{0}, mp))
	require.Zero(t, bag.ItemCount())
	require.NoError(t, bag.Close())
	// A closed destination must fail both the final flush and an earlier
	// bounded flush, without pretending that rows were accepted.
	many := vector.NewVec(types.T_int64.ToType(), mp)
	defer many.Free(mp)
	for i := range 2049 {
		require.NoError(t, vector.AppendFixed(many, int64(i), false, mp))
	}
	for _, vec := range []*vector.Vector{one, many} {
		require.ErrorContains(t, PutCountedRows(t.Context(), bag, []*vector.Vector{vec}, []int{0}, mp), "closed")
	}
}

func TestPutCountedRowsByteBoundAndExactCounts(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	v := vector.NewVec(types.T_blob.ToType(), mp)
	defer v.Free(mp)
	// Each distinct encoded key is more than half the byte budget. Repeated
	// values within a window aggregate, and a value recurring after flush
	// produces another partial count for the exact same binary tuple.
	a := strings.Repeat("a", 600*1024)
	b := strings.Repeat("b", 600*1024)
	for _, value := range []string{a, a, b, a, a} {
		require.NoError(t, vector.AppendBytes(v, []byte(value), false, mp))
	}
	bag, err := NewBranchHashmap(WithBranchHashmapShardCount(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, bag.Close()) }()
	require.NoError(t, PutCountedRows(t.Context(), bag, []*vector.Vector{v}, []int{0}, mp))
	require.Equal(t, int64(3), bag.ItemCount())
	counts := make(map[string]uint64)
	packer := types.NewPacker()
	defer packer.Close()
	require.NoError(t, bag.ForEachShardParallel(func(cursor ShardCursor) error {
		return cursor.ForEach(t.Context(), func(_, row []byte) error {
			tuple, _, err := bag.DecodeRow(row)
			if err != nil {
				return err
			}
			counts[string(tuple[0].([]byte))] += tuple[1].(uint64)
			return nil
		})
	}, 1))
	require.Len(t, counts, 2)
	for _, row := range []int{0, 2} {
		packer.Reset()
		require.NoError(t, encodeRow(packer, []*vector.Vector{v}, []int{0}, row))
		want := uint64(4)
		if row == 2 {
			want = 1
		}
		require.Equal(t, want, counts[string(packer.GetBuf())])
	}
}
