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

package mergesort

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sort"
)

// rawFixedDataFetcher fetches the sort keys of a fixed-size type with no
// typed fetcher (a RuneX, ...) by position: a key is its source column and
// row, and its order is the type's raw order (types.RawComparator), the order
// the objects were sorted in. A merger holds one key per source, the current
// row of the column loaded for it, so a position names the same value until
// it is popped.
type rawFixedDataFetcher struct {
	width   int
	scale   int32
	compare types.RawCompareFunc
	cols    [][]byte
}

// newRawFixedDataFetcher returns a fetcher of size sources for typ, or false
// when typ has no raw order.
func newRawFixedDataFetcher(typ types.Type, size int) (*rawFixedDataFetcher, bool) {
	if typ.IsVarlen() || !types.HasRawComparator(typ.Oid) {
		return nil, false
	}
	return &rawFixedDataFetcher{
		width:   typ.Oid.FixedLength(),
		scale:   typ.Scale,
		compare: types.RawComparator(typ.Oid),
		cols:    make([][]byte, size),
	}, true
}

func (f *rawFixedDataFetcher) mustToCol(v *vector.Vector, i uint32) {
	f.cols[i] = v.GetData()[:v.Length()*f.width]
}

func (f *rawFixedDataFetcher) length(i uint32) int {
	return len(f.cols[i]) / f.width
}

func (f *rawFixedDataFetcher) at(i, j uint32) uint64 {
	return uint64(i)<<32 | uint64(j)
}

func (f *rawFixedDataFetcher) raw(key uint64) []byte {
	off := int(uint32(key)) * f.width
	return f.cols[key>>32][off : off+f.width]
}

func (f *rawFixedDataFetcher) less() sort.LessFunc[uint64] {
	return func(a, b uint64) bool {
		return f.compare(f.raw(a), f.raw(b), f.scale, f.scale) < 0
	}
}
