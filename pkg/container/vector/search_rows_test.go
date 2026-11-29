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

package vector

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// searchRows runs search over vec into a cleared bitmap of vec's rows and
// returns the rows it set, ascending, or nil when it set none.
func searchRows(search SearchFunc, vec *Vector) []int64 {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var out bitmap.Bitmap
	defer out.Free()
	if err := out.InitWithSize(int64(vec.Length()), mp); err != nil {
		panic(err)
	}
	search(vec, &out)
	if out.IsEmpty() {
		return nil
	}
	return bitmap.AppendRows[int64](&out, nil)
}
