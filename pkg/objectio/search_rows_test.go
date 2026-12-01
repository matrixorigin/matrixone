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

package objectio

import (
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

// testRowsMP backs the short-lived row bitmaps the test helpers build. It is
// separate from the pools tests assert on, and every helper frees its bitmaps.
var testRowsMP = mpool.MustNewZero()

// bitmapRows returns bm's set rows, ascending, or nil when none is set.
func bitmapRows(bm *bitmap.Bitmap) []int64 {
	if bm == nil || bm.IsEmpty() {
		return nil
	}
	return bitmap.AppendRows[int64](bm, nil)
}

// searchRows runs search over vec into a cleared bitmap of vec's rows and
// returns the rows it set, ascending, or nil when it set none.
func searchRows(search vector.SearchFunc, vec *vector.Vector) []int64 {
	var out bitmap.Bitmap
	defer out.Free()
	if err := out.InitWithSize(int64(vec.Length()), testRowsMP); err != nil {
		panic(err)
	}
	search(vec, &out)
	return bitmapRows(&out)
}

// filterSearchRows runs a ReadFilterSearch over vec and returns its rows.
func filterSearchRows(s *ReadFilterSearch, vec *vector.Vector, sorted bool) []int64 {
	var out bitmap.Bitmap
	defer out.Free()
	if err := out.InitWithSize(int64(vec.Length()), testRowsMP); err != nil {
		panic(err)
	}
	s.search(vec, sorted, &out)
	return bitmapRows(&out)
}

// membershipSearchRows runs a ReadFilterMembership over vectors and returns
// its rows.
func membershipSearchRows(s *ReadFilterMembership, vectors []*vector.Vector, sorted bool) []int64 {
	var out bitmap.Bitmap
	defer out.Free()
	if err := out.InitWithSize(int64(vectors[0].Length()), testRowsMP); err != nil {
		panic(err)
	}
	s.search(vectors, sorted, &out)
	return bitmapRows(&out)
}

// searchCachedRows runs SearchCachedVector and returns the rows it set.
func searchCachedRows(entry fileservice.IOEntry, search *ReadFilterSearch, sorted bool) ([]int64, error) {
	var out bitmap.Bitmap
	defer out.Free()
	if err := SearchCachedVector(entry, search, sorted, &out, testRowsMP); err != nil {
		return nil, err
	}
	return bitmapRows(&out), nil
}

// newRowsMask builds a bitmap of length max(row)+1 with rows set: nil for nil
// rows and a zero-length bitmap for an empty non-nil slice. The caller frees
// it.
func newRowsMask(rows []int64) *bitmap.Bitmap {
	if rows == nil {
		return nil
	}
	var length int64
	if len(rows) > 0 {
		length = slices.Max(rows) + 1
	}
	bm := &bitmap.Bitmap{}
	if err := bm.InitWithRows(length, rows, testRowsMP); err != nil {
		panic(err)
	}
	return bm
}

// rowsMask is newRowsMask freed when t ends.
func rowsMask(t testing.TB, rows []int64) *bitmap.Bitmap {
	t.Helper()
	bm := newRowsMask(rows)
	if bm != nil {
		t.Cleanup(bm.Free)
	}
	return bm
}

// setRows sets rows in out, the selection callback's cleared bitmap.
func setRows(out *bitmap.Bitmap, rows []int64) {
	for _, row := range rows {
		out.Add(uint64(row))
	}
}

// filterCommitRows runs FilterCachedRowsByCommitTS[AndAbort] over rows and
// returns the rows it kept.
func filterCommitRows(t testing.TB, rows []int64, filter func(*bitmap.Bitmap) error) ([]int64, error) {
	t.Helper()
	bm := newRowsMask(rows)
	require.NotNil(t, bm)
	defer bm.Free()
	if err := filter(bm); err != nil {
		return nil, err
	}
	return bitmapRows(bm), nil
}
