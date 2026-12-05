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

package vector

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// constSetFixedFunc is getConstSetFunction for a fixed-size element type T:
// it sets v to a constant holding row sel of w.
func constSetFixedFunc[T types.FixedSizeT](mp *mpool.MPool) func(v, w *Vector, sel int64, length int) error {
	return func(v, w *Vector, sel int64, length int) error {
		if w.IsConstNull() || w.nsp.Contains(uint64(sel)) {
			return SetConstNull(v, length, mp)
		}
		ws := MustFixedColNoTypeCheck[T](w)
		if w.IsConst() {
			return SetConstFixed(v, ws[0], length, mp)
		}
		return SetConstFixed(v, ws[sel], length, mp)
	}
}

// minMaxCompared returns the encoded min and max of the non-null rows of v,
// whose elements are T ordered by compare. v has at least one non-null row.
func minMaxCompared[T types.FixedSizeT](v *Vector, compare func(a, b T) int) (minv, maxv []byte) {
	col := MustFixedColNoTypeCheck[T](v)
	var minVal, maxVal T
	first := true
	hasNull := v.HasNull()
	for i := range col {
		if hasNull && v.IsNull(uint64(i)) {
			continue
		}
		if first {
			minVal, maxVal = col[i], col[i]
			first = false
			continue
		}
		if compare(col[i], minVal) < 0 {
			minVal = col[i]
		}
		if compare(maxVal, col[i]) < 0 {
			maxVal = col[i]
		}
	}
	return types.EncodeFixed(minVal), types.EncodeFixed(maxVal)
}
