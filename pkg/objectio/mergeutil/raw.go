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

package mergeutil

import (
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sort"
)

// rawFixedDataSlice holds the sort keys of a fixed-size type with no typed
// slice (a RuneX, ...) as their raw bytes. A key is its batch and row, and
// its order is the type's raw order (types.RawComparator).
type rawFixedDataSlice struct {
	width   int
	scale   int32
	compare types.RawCompareFunc
	cols    [][]byte
}

// newRawFixedDataSlice returns the keys of column idx of bats, or false when
// its type has no raw order.
func newRawFixedDataSlice(bats []*batch.Batch, idx int) (*rawFixedDataSlice, bool) {
	typ := bats[0].Vecs[idx].GetType()
	if typ.IsVarlen() || !types.HasRawComparator(typ.Oid) {
		return nil, false
	}
	ds := &rawFixedDataSlice{
		width:   typ.Oid.FixedLength(),
		scale:   typ.Scale,
		compare: types.RawComparator(typ.Oid),
		cols:    make([][]byte, len(bats)),
	}
	for i, bat := range bats {
		vec := bat.Vecs[idx]
		ds.cols[i] = vec.GetData()[:vec.Length()*ds.width]
	}
	return ds, true
}

func (f *rawFixedDataSlice) at(i, j int) uint64 {
	return uint64(i)<<32 | uint64(uint32(j))
}

func (f *rawFixedDataSlice) length(i int) int {
	return len(f.cols[i]) / f.width
}

func (f *rawFixedDataSlice) size() int {
	return len(f.cols)
}

func (f *rawFixedDataSlice) raw(key uint64) []byte {
	off := int(uint32(key)) * f.width
	return f.cols[key>>32][off : off+f.width]
}

func (f *rawFixedDataSlice) less() sort.LessFunc[uint64] {
	return func(a, b uint64) bool {
		return f.compare(f.raw(a), f.raw(b), f.scale, f.scale) < 0
	}
}
