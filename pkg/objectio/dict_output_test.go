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

package objectio

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

// TestExactScanDictOutput: under WithDictOutput the exact scan passes a DICT
// column up coded, its kept rows' codes and its dictionary, with the rows of
// the FLAT read; without it the column comes out FLAT. It covers selections
// of most rows (the column's NULL rows fail the predicate), some rows and no
// row, with and without an input row mask.
func TestExactScanDictOutput(t *testing.T) {
	mp := newDictTestPool(t)
	typ := types.T_int64.ToType()
	src := newDictTestColumn(t, mp, types.T_int64, 50)
	coded := fileservice.IOEntry{CachedData: dictCacheData(t, src, compress.Lz4)}
	flat := exactEntry(t, src)
	for _, inputs := range []*bitmap.Bitmap{nil, rowsMask(t, []int64{0, 1, 2, 26, 27, 5000, dictTestRows - 1})} {
		for _, bound := range []int64{-1000, 13, 1000} {
			predicates := []ExactScanPredicate{{Column: 0, Type: typ, Op: ExactScanGE, Value: uint64(bound)}}
			run := func(entry fileservice.IOEntry, keep bool) *vector.Vector {
				ctx := t.Context()
				if keep {
					ctx = WithDictOutput(ctx)
				}
				state := NewExactScanState(NewExactScanFilter(predicates))
				defer state.Close()
				dst := vector.NewVec(typ, mp)
				stats, err := MaterializeExactScan(ctx, []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, inputs, state, nil, mp)
				require.NoError(t, err)
				require.True(t, stats.Applied)
				return dst
			}
			want := run(flat, true)
			got := run(coded, true)
			plain := run(coded, false)
			require.Equal(t, want.Length() > 0, got.IsDict(), "bound %d", bound)
			require.False(t, plain.IsDict())
			require.Equal(t, want.Length(), got.Length())
			for i := 0; i < want.Length(); i++ {
				require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "row %d", i)
			}
			require.Equal(t, vector.MustFixedColNoTypeCheck[int64](want), vector.MustFixedColNoTypeCheck[int64](plain))
			want.Free(mp)
			got.Free(mp)
			plain.Free(mp)
		}
	}
}
