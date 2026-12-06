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

package mergeutil

import (
	"slices"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestMergeSortBatchesRune merges sorted RuneX batches, interleaved and
// disjoint, into the keys' byte order, carrying each key's payload.
func TestMergeSortBatchesRune(t *testing.T) {
	mp := mpool.MustNewZero()
	keyType, _ := types.NewRuneType(2, true, types.CharsetUTF8)
	appendText, err := vector.TextAppender(keyType, types.TextParseOptions{Loc: time.UTC})
	require.NoError(t, err)
	newBatch := func(keys []string) *batch.Batch {
		bat := batch.NewWithTypes([]types.Type{keyType, types.T_int32.ToType()}, mp)
		for _, k := range keys {
			require.NoError(t, appendText(bat.Vecs[0], k, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32(len(k)), false, mp))
		}
		bat.SetRowCount(len(keys))
		return bat
	}
	for _, groups := range [][][]string{
		{{"a", "é", "中"}, {"", "ab", "z"}, {"B", "a ", "😀"}}, // interleaved
		{{"", "A"}, {"a", "b"}, {"é", "中😀"}},                 // disjoint
	} {
		var want []string
		batches := make([]*batch.Batch, 0, len(groups))
		for _, g := range groups {
			require.True(t, slices.IsSorted(g))
			want = append(want, g...)
			batches = append(batches, newBatch(g))
		}
		slices.Sort(want)
		newBuffer := func() *batch.Batch {
			return batch.NewWithTypes([]types.Type{keyType, types.T_int32.ToType()}, mp)
		}
		var got []string
		buffer, err := MergeSortBatches(batches, 0, newBuffer(), func(out *batch.Batch) (*batch.Batch, error) {
			for i := 0; i < out.RowCount(); i++ {
				k := types.ValueText(keyType, vector.GetAny(out.Vecs[0], i, false))
				require.Equal(t, int32(len(k)), vector.GetFixedAtNoTypeCheck[int32](out.Vecs[1], i))
				got = append(got, k)
			}
			out.Clean(mp)
			return newBuffer(), nil
		}, mp, nil)
		require.NoError(t, err)
		buffer.Clean(mp)
		for _, bat := range batches {
			bat.Clean(mp)
		}
		require.Equal(t, want, got)
	}
	require.Zero(t, mp.CurrNB())
}
