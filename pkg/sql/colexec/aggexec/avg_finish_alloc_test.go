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

const (
	avgNullBitmapPool    = "avg-null-bitmap"
	avgNullBitmapSumPool = "avg-null-bitmap-sums"
)

// TestAvgFromSumNullBitmapRefused: a group with no values is NULL, and
// marking it can need a larger NULL bitmap. When the pool refuses that
// allocation, AvgFromSum returns the error, never panics, and leaves nothing
// behind: a new result is freed, a reused SUM vector stays the caller's. The
// SUM vector nearly fills a 1 MiB pool, and the pool's cap grows in steps
// until the bitmap fits, so the steps cover a refused bitmap after the values
// were placed.
//
// The pools are NoLock pools, whose deletion frees every block still
// allocated from them and returns it to the global accounting. A panic or a
// failed assertion therefore leaks nothing past the step, while the CurrNB
// checks, made before the pools are deleted, still catch a leak in AvgFromSum.
func TestAvgFromSumNullBitmapRefused(t *testing.T) {
	const capacity = 1 << 20
	// Every pool the test makes is deleted again.
	defer func() {
		for _, tag := range []string{avgNullBitmapPool, avgNullBitmapSumPool} {
			require.Equal(t, "[]", mpool.ReportMemUsage(tag), "pools tagged %s left behind", tag)
		}
	}()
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
			// step runs one cap. Its pools are deleted on every exit, a panic
			// or an assertion failure included, and deleting them frees what
			// is still allocated.
			step := func(extra int64) {
				// The capped pool takes the result, and with reuse the SUM
				// vector too. Without reuse the SUM vector comes from a pool
				// of its own, made only for that case.
				pool, err := mpool.NewMPool(avgNullBitmapPool, capacity+extra, mpool.NoLock)
				require.NoError(t, err)
				defer mpool.DeleteMPool(pool)
				sumPool := pool
				if !reuse {
					sumPool, err = mpool.NewMPool(avgNullBitmapSumPool, 0, mpool.NoLock)
					require.NoError(t, err)
					defer mpool.DeleteMPool(sumPool)
				}
				sums := vector.NewVec(arg, sumPool)
				if err := sums.PreExtend(rows, sumPool); err != nil {
					sums.Free(sumPool)
					return
				}
				sums.SetLength(rows)
				var avg *vector.Vector
				require.NotPanics(t, func() {
					avg, err = AvgFromSum(pool, arg, sums, counts, reuse)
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
					avg.Free(pool)
					if !reuse {
						sums.Free(sumPool)
					}
					require.Zero(t, pool.CurrNB())
				}
				require.Zero(t, sumPool.CurrNB())
			}
			for extra := int64(0); extra <= 64<<10 && finished == 0; extra += 256 {
				step(extra)
			}
			// Some caps refused the bitmap after placing the values, and a
			// larger one finished.
			require.Positive(t, refused)
			require.Positive(t, finished)
		})
	}
}
