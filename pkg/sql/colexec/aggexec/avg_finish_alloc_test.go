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

package aggexec

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestAvgFromSumNullBitmapRefused: a group with no values is NULL, and
// marking it can need a larger NULL bitmap. When the pool refuses that
// allocation, AvgFromSum returns the error, never panics, and leaves nothing
// behind: a new result is freed, a reused SUM vector stays the caller's. The
// SUM vector nearly fills a 1 MiB pool, and the pool's cap grows in steps
// until the bitmap fits, so the steps cover a refused bitmap after the values
// were placed.
func TestAvgFromSumNullBitmapRefused(t *testing.T) {
	const capacity = 1 << 20
	arg := types.T_float64.ToType()
	for _, reuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reuse=%v", reuse), func(t *testing.T) {
			// float64 values, 8 bytes a row, leave 4 KiB of the pool for the
			// NULL bitmap, which needs 1 bit a row. AVG is as wide as SUM, so
			// with reuse it is written over the sums.
			rows := (capacity - 4096) / 8
			counts := make([]int64, rows)
			for i := range counts {
				if i%2 == 1 {
					counts[i] = 1
				}
			}
			refused, finished := 0, 0
			for extra := int64(0); extra <= 64<<10 && finished == 0; extra += 256 {
				pool, err := mpool.NewMPool("avg-null-bitmap", capacity+extra, mpool.NoFixed)
				require.NoError(t, err)
				// Without reuse, the SUM vector comes from another pool and
				// only the result is allocated from the capped one.
				sumPool := mpool.MustNewZeroNoFixed()
				if reuse {
					sumPool = pool
				}
				sums := vector.NewVec(arg, sumPool)
				if err := sums.PreExtend(rows, sumPool); err != nil {
					mpool.DeleteMPool(pool)
					continue
				}
				sums.SetLength(rows)
				resultPool := pool
				if reuse {
					resultPool = sumPool
				}
				var avg *vector.Vector
				require.NotPanics(t, func() {
					avg, err = AvgFromSum(resultPool, arg, sums, counts, reuse)
				})
				if err != nil {
					refused++
					// The caller still owns sums; nothing else is left.
					sums.Free(sumPool)
					require.Zero(t, pool.CurrNB(), "cap +%d", extra)
				} else {
					finished++
					require.Equal(t, rows, avg.Length())
					require.True(t, avg.IsNull(0))
					require.False(t, avg.IsNull(1))
					avg.Free(resultPool)
					if !reuse {
						sums.Free(sumPool)
					}
					require.Zero(t, pool.CurrNB())
				}
				if !reuse {
					require.Zero(t, sumPool.CurrNB())
					mpool.DeleteMPool(sumPool)
				}
				mpool.DeleteMPool(pool)
			}
			// Some caps refused the bitmap after placing the values, and a
			// larger one finished.
			require.Positive(t, refused)
			require.Positive(t, finished)
		})
	}
}
