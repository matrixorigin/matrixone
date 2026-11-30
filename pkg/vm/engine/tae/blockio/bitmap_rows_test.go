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

package blockio

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/stretchr/testify/require"
)

// rowsMask returns a bitmap of n rows (grown to cover the largest row) with
// rows set, or nil for nil rows. It is allocated from its own pool, so tests
// that check their pool's balance are unaffected, and freed at cleanup.
func rowsMask(t testing.TB, rows []int64, n int) *bitmap.Bitmap {
	t.Helper()
	if rows == nil {
		return nil
	}
	for _, row := range rows {
		require.GreaterOrEqual(t, row, int64(0))
		if int(row) >= n {
			n = int(row) + 1
		}
	}
	mp := mpool.MustNewZero()
	bm := new(bitmap.Bitmap)
	require.NoError(t, bm.InitWithRows(int64(n), rows, mp))
	t.Cleanup(func() {
		bm.Free()
		require.Zero(t, mp.CurrNB())
	})
	return bm
}

// maskRows lists the rows set in bm, ascending: nil for a nil bm, and an
// empty non-nil slice for an empty one.
func maskRows(bm *bitmap.Bitmap) []int64 {
	if bm == nil {
		return nil
	}
	return bitmap.AppendRows[int64](bm, []int64{})
}

// setRows sets rows in a search's pre-sized result out.
func setRows(out *bitmap.Bitmap, rows ...int64) {
	for _, row := range rows {
		out.Add(uint64(row))
	}
}
