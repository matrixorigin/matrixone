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

package disttae

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/stretchr/testify/require"
)

// rowsMask builds an n-bit row selection with rows set, freed at test
// cleanup. A nil rows gives a nil selection. n <= 0 means
// objectio.BlockMaxRows, or one past the largest row if that is larger.
func rowsMask(t testing.TB, rows []int64, n int) *bitmap.Bitmap {
	t.Helper()
	if rows == nil {
		return nil
	}
	if n <= 0 {
		n = objectio.BlockMaxRows
		for _, r := range rows {
			if int(r) >= n {
				n = int(r) + 1
			}
		}
	}
	bm := new(bitmap.Bitmap)
	require.NoError(t, bm.InitWithRows(int64(n), rows, mpool.MustNewZero()))
	t.Cleanup(bm.Free)
	return bm
}

// maskRows lists the rows set in bm in ascending order, or nil when bm is
// nil or empty.
func maskRows(bm *bitmap.Bitmap) []int64 {
	if bm == nil || bm.IsEmpty() {
		return nil
	}
	return bitmap.AppendRows[int64](bm, nil)
}

// applyWSEntryDeletes applies the workspace entry deletes of bid to the
// selection rows and returns the rows left.
func applyWSEntryDeletes(
	t testing.TB, ls *LocalDisttaeDataSource, bid *objectio.Blockid, rows []int64,
) []int64 {
	t.Helper()
	bm := rowsMask(t, rows, 0)
	ls.applyWorkspaceEntryDeletes(bid, bm, nil)
	return maskRows(bm)
}

// runSearch runs fn over vec into a selection sized to vec and returns the
// rows it set.
func runSearch(t testing.TB, fn vector.SearchFunc, vec *vector.Vector) []int64 {
	t.Helper()
	out := rowsMask(t, []int64{}, vec.Length())
	fn(vec, out)
	return maskRows(out)
}
