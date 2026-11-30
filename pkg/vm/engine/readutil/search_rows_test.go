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

package readutil

import (
	"math/rand"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/stretchr/testify/require"
)

// rowsOf returns the rows set in bm, ascending, or nil when none is set.
func rowsOf(bm *bitmap.Bitmap) []int64 {
	if bm == nil || bm.IsEmpty() {
		return nil
	}
	return bitmap.AppendRows[int64](bm, nil)
}

// searchRows runs search over vec into a cleared bitmap of vec's rows and
// returns the rows it set, ascending, or nil when it set none.
func searchRows(search vector.SearchFunc, vec *vector.Vector) []int64 {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var out bitmap.Bitmap
	defer out.Free()
	if err := out.InitWithSize(int64(vec.Length()), mp); err != nil {
		panic(err)
	}
	search(vec, &out)
	return rowsOf(&out)
}

// readSearchRows runs a read-filter search over vecs into a cleared bitmap of
// vecs[0]'s rows (0 when vecs is empty) and returns the rows it set,
// ascending, or nil when it set none.
func readSearchRows(search objectio.ReadFilterSearchFuncType, vecs containers.Vectors) []int64 {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	n := 0
	if len(vecs) > 0 {
		n = vecs[0].Length()
	}
	var out bitmap.Bitmap
	defer out.Free()
	if err := out.InitWithSize(int64(n), mp); err != nil {
		panic(err)
	}
	search(vecs, &out)
	return rowsOf(&out)
}

// rowsMask returns a bitmap of n rows with rows set, freed when t ends, or nil
// for nil rows.
func rowsMask(t testing.TB, rows []int64, n int) *bitmap.Bitmap {
	if rows == nil {
		return nil
	}
	mp := mpool.MustNewZero()
	bm := &bitmap.Bitmap{}
	require.NoError(t, bm.InitWithRows(int64(n), rows, mp))
	t.Cleanup(func() {
		bm.Free()
		mpool.DeleteMPool(mp)
	})
	return bm
}

// rowsSpan returns the bitmap length that covers rows: max(rows)+1.
func rowsSpan(rows []int64) int {
	n := 0
	for _, r := range rows {
		if int(r)+1 > n {
			n = int(r) + 1
		}
	}
	return n
}

// applyToRows runs apply on a bitmap holding rows (nil for nil rows) and
// returns the rows left in it, ascending, or nil when none is left.
func applyToRows(t testing.TB, rows []int64, apply func(*bitmap.Bitmap)) []int64 {
	bm := rowsMask(t, rows, rowsSpan(rows))
	apply(bm)
	return rowsOf(bm)
}

// searchCount re-initializes out to vec's rows, runs search into it and
// returns the number of rows it set. Benchmarks reuse out across iterations.
func searchCount(tb testing.TB, search vector.SearchFunc, vec *vector.Vector, out *bitmap.Bitmap, mp *mpool.MPool) int {
	if err := out.InitWithSize(int64(vec.Length()), mp); err != nil {
		tb.Fatal(err)
	}
	search(vec, out)
	return out.Count()
}

// readSearchCount is searchCount for a read-filter search over vecs.
func readSearchCount(tb testing.TB, search objectio.ReadFilterSearchFuncType, vecs containers.Vectors, out *bitmap.Bitmap, mp *mpool.MPool) int {
	n := 0
	if len(vecs) > 0 {
		n = vecs[0].Length()
	}
	if err := out.InitWithSize(int64(n), mp); err != nil {
		tb.Fatal(err)
	}
	search(vecs, out)
	return out.Count()
}

// cachedSearchRows runs objectio.SearchCachedVector into a bitmap of its own
// pool and returns the rows it set, ascending, or nil when it set none.
func cachedSearchRows(entry fileservice.IOEntry, search *objectio.ReadFilterSearch, sorted bool) ([]int64, error) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var out bitmap.Bitmap
	defer out.Free()
	if err := objectio.SearchCachedVector(entry, search, sorted, &out, mp); err != nil {
		return nil, err
	}
	return rowsOf(&out), nil
}

// FastApplyDeletesByRowIds removes exactly the selected rows that the block
// has deleted, whichever path it takes: walking the block's deletes, or (for
// a selection smaller than them) the galloping merge. Other blocks' rowids in
// the sorted list never apply.
func TestFastApplyDeletesByRowIdsMatchesModel(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	var bid, before, after objectio.Blockid
	bid[0], before[0], after[0] = 2, 1, 3
	for iter := 0; iter < 400; iter++ {
		n := 1 + r.Intn(3000)
		deleted := map[int64]bool{}
		var rowids []objectio.Rowid
		for i := 0; i < r.Intn(40); i++ {
			rowids = append(rowids, objectio.NewRowid(&before, uint32(r.Intn(n))))
		}
		density := r.Float64()
		for row := 0; row < n; row++ {
			if r.Float64() < density {
				deleted[int64(row)] = true
				rowids = append(rowids, objectio.NewRowid(&bid, uint32(row)))
			}
		}
		for i := 0; i < r.Intn(40); i++ {
			rowids = append(rowids, objectio.NewRowid(&after, uint32(r.Intn(n))))
		}
		slices.SortFunc(rowids, func(a, b objectio.Rowid) int { return a.Compare(&b) })
		var sels []int64
		k := r.Intn(8)
		for row := 0; row < n; row++ {
			if k == 0 && r.Intn(n) == 0 || k > 0 && r.Intn(8) < k {
				sels = append(sels, int64(row))
			}
		}
		var want []int64
		for _, row := range sels {
			if !deleted[row] {
				want = append(want, row)
			}
		}
		for _, sorted := range []bool{true, false} {
			got := applyToRows(t, sels, func(rows *bitmap.Bitmap) {
				FastApplyDeletesByRowIds(&bid, rows, nil, rowids, sorted)
			})
			require.Equal(t, want, got, "iter %d sorted %v", iter, sorted)
		}
	}
}
