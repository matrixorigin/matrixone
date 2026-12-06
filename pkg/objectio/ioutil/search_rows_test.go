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

package ioutil

import (
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// testRowsMP backs the row masks the test helpers build. It is separate from
// the pools tests assert on, and every helper frees its bitmaps.
var testRowsMP = mpool.MustNewZero()

// bitmapRows returns bm's set rows, ascending, or nil when none is set.
func bitmapRows(bm *bitmap.Bitmap) []int64 {
	if bm == nil || bm.IsEmpty() {
		return nil
	}
	return bitmap.AppendRows[int64](bm, nil)
}

// rowsMask returns nil for nil rows and otherwise a bitmap of length
// max(row)+1 with rows set (zero-length for an empty slice), freed when t
// ends.
func rowsMask(t testing.TB, rows []int64) *bitmap.Bitmap {
	t.Helper()
	if rows == nil {
		return nil
	}
	var length int64
	if len(rows) > 0 {
		length = slices.Max(rows) + 1
	}
	bm := &bitmap.Bitmap{}
	if err := bm.InitWithRows(length, rows, testRowsMP); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bm.Free)
	return bm
}

// selectRowsInto adapts a row-list selector to a selection callback that sets
// the rows in the cleared bitmap it is given.
func selectRowsInto(selector func() ([]int64, error)) func(*bitmap.Bitmap) error {
	return func(out *bitmap.Bitmap) error {
		rows, err := selector()
		if err != nil {
			return err
		}
		for _, row := range rows {
			out.Add(uint64(row))
		}
		return nil
	}
}
