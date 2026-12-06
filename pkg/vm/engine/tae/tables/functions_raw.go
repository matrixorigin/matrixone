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

package tables

import (
	"bytes"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

// A fixed-size key type with no typed dedup probe (a RuneX, ...) is probed by
// its raw bytes: a sorted block is searched in the type's raw order, the order
// it was sorted in, and an appendable block is scanned for an equal encoding.
func init() {
	for _, oid := range types.AllOids() {
		if !types.HasRawComparator(oid) || oid.FixedLength() <= 0 {
			continue
		}
		if _, ok := getDuplicatedRowIDNABlkFunctions[oid]; !ok {
			getDuplicatedRowIDNABlkFunctions[oid] = onRawFixed(getDuplicatedRowIDsNABlkRawFunc)
		}
		if _, ok := getRowIDAlkFunctions[oid]; !ok {
			getRowIDAlkFunctions[oid] = onRawFixed(getDuplicatedRowIDABlkRawFunc)
		}
	}
}

// onRawFixed probes the keys, or those in a non-empty sels, by their raw
// bytes.
func onRawFixed(probe func(args ...any) func([]byte, bool, int) error) dedupOpFactory {
	return func(args ...any) dedupOp {
		op := probe(args...)
		return func(keys *vector.Vector, sels *nulls.Nulls) error {
			visit := func(row int) error {
				if keys.IsConstNull() {
					return op(nil, true, row)
				}
				return op(keys.GetRawBytesAt(row), keys.IsNull(uint64(row)), row)
			}
			length := keys.Length()
			if sels.IsEmpty() {
				for row := 0; row < length; row++ {
					if err := visit(row); err != nil {
						return err
					}
				}
				return nil
			}
			for it := sels.GetBitmap().Iterator(); it.HasNext(); {
				row := int(it.Next())
				if row >= length {
					return nil
				}
				if err := visit(row); err != nil {
					return err
				}
			}
			return nil
		}
	}
}

func getDuplicatedRowIDsNABlkRawFunc(args ...any) func([]byte, bool, int) error {
	vec, rowIDs, blkID := parseNAGetDuplicatedArgs(args...)
	compare := types.RawComparator(vec.GetType().Oid)
	scale := vec.GetType().Scale
	n := vec.Length()
	return func(v []byte, _ bool, row int) error {
		if !rowIDs.IsNull(uint64(row)) {
			return nil
		}
		offset := sort.Search(n, func(i int) bool {
			return compare(vec.GetRawBytesAt(i), v, scale, scale) >= 0
		})
		if offset < n && compare(vec.GetRawBytesAt(offset), v, scale, scale) == 0 {
			rowID := objectio.NewRowid(&blkID, uint32(offset))
			return vector.UpdateFixedAt(rowIDs, row, rowID)
		}
		return nil
	}
}

func getDuplicatedRowIDABlkRawFunc(args ...any) func([]byte, bool, int) error {
	vec, matches := parseAGetDuplicateRowIDsArgs(args...)
	rowIDs := matches.rowIDs
	blockRows := vec.Length()
	return func(v []byte, _ bool, rowOffset int) error {
		if !rowIDs.IsNull(uint64(rowOffset)) || vec.IsConstNull() {
			return nil
		}
		for row := blockRows - 1; row >= 0; row-- {
			if !bytes.Equal(vec.GetRawBytesAt(row), v) {
				continue
			}
			if err := matches.visit(row, rowOffset); err != nil {
				return err
			}
			if !rowIDs.IsNull(uint64(rowOffset)) {
				return nil
			}
		}
		return nil
	}
}
