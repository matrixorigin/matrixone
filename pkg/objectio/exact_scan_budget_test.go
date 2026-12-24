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
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

// TestExactScanLongerStringsFitTheBudget: a scan reuses its output columns
// from block to block. When a later block holds longer strings, the budget
// only has to fit that block, not the storage of the earlier one as well.
func TestExactScanLongerStringsFitTheBudget(t *testing.T) {
	const rows = 4096
	i32, str := types.T_int32.ToType(), types.New(types.T_varchar, 200, 0)
	typs := []types.Type{i32, str, str}
	value := func(block, col, row, size int) string {
		return fmt.Sprintf("%d-%d-%05d-", block, col, row) + strings.Repeat("x", size-10)
	}
	for _, tc := range []struct {
		name    string
		sizes   [2][2]int // string sizes of the two blocks' columns
		publish bool
		limit   uint64
		fits    bool
	}{
		{name: "compact", sizes: [2][2]int{{64, 40}, {80, 40}}, limit: 900 << 10, fits: true},
		{name: "publish", sizes: [2][2]int{{64, 40}, {80, 40}}, publish: true, limit: 900 << 10, fits: true},
		{name: "one shorter, one longer", sizes: [2][2]int{{120, 30}, {30, 120}}, limit: 900 << 10, fits: true},
		{name: "too long", sizes: [2][2]int{{64, 40}, {200, 100}}, limit: 900 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
			registry, err := mpool.NewAllocationAccountRegistry(1, 64)
			require.NoError(t, err)
			account, err := registry.Open(tc.limit)
			require.NoError(t, err)
			budget, err := mp.WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)
			dsts := make([]*vector.Vector, len(typs))
			for i, typ := range typs {
				dsts[i] = vector.NewVec(typ, budget)
			}
			defer func() {
				for _, dst := range dsts {
					dst.Free(budget)
				}
				require.Zero(t, account.Seal().Used)
				_, err := registry.Finalize(account)
				require.NoError(t, err)
			}()
			state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: i32, Op: ExactScanGE, Value: 1}}))
			defer state.Close()
			var selection bitmap.Bitmap
			require.NoError(t, selection.InitWithSize(rows, mp))
			defer selection.Free()
			selection.AddRange(0, rows)
			selection.Remove(7) // a deleted row

			for block, sizes := range tc.sizes {
				entries := make([]fileservice.IOEntry, len(typs))
				for col, typ := range typs {
					src := vector.NewVec(typ, mp)
					for row := range rows {
						if col == 0 {
							err = vector.AppendFixed(src, int32(row), false, mp)
						} else {
							err = vector.AppendBytes(src, []byte(value(block, col, row, sizes[col-1])), false, mp)
						}
						require.NoError(t, err)
					}
					entries[col] = exactEntry(t, src)
					src.Free(mp)
					dsts[col].CleanOnlyData()
				}
				stats, err := MaterializeExactScan(t.Context(), entries, typs, dsts, &selection, state,
					&ExactScanOutput{Publish: tc.publish}, budget)
				if block == 1 && !tc.fits {
					require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.publish, stats.Published)
				require.Equal(t, rows-2, stats.OutputRows)
				var want []int
				for row := range rows {
					if tc.publish || row != 0 && row != 7 {
						want = append(want, row)
					}
				}
				for i, dst := range dsts {
					require.Equal(t, len(want), dst.Length())
					for at, row := range want {
						if i == 0 {
							require.Equal(t, int32(row), vector.GetFixedAtNoTypeCheck[int32](dst, at))
						} else {
							require.Equal(t, value(block, i, row, sizes[i-1]), dst.GetStringAt(at))
						}
					}
				}
			}
		})
	}
}
