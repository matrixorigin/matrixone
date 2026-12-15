// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"bytes"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// exactStringSet is the member set of an ExactScanIn predicate. It owns its
// keys; padSpace removes trailing spaces from members and probes alike.
type exactStringSet struct {
	keys     map[string]struct{}
	padSpace bool
}

func newExactStringSet(values [][]byte, padSpace bool) *exactStringSet {
	set := &exactStringSet{keys: make(map[string]struct{}, len(values)), padSpace: padSpace}
	for _, value := range values {
		set.keys[string(set.key(value))] = struct{}{}
	}
	return set
}

func (s *exactStringSet) key(value []byte) []byte {
	if s.padSpace {
		return bytes.TrimRight(value, " ")
	}
	return value
}

func (s *exactStringSet) contains(value []byte) bool {
	_, ok := s.keys[string(s.key(value))]
	return ok
}

// andExactStringIn clears in words every row of the block's n rows whose
// value is not in set. NULL never passes. A dictionary-coded column tests
// each dictionary entry once and each row by its code.
func andExactStringIn(v *vector.Vector, set *exactStringSet, words []uint64, n int) {
	if v.IsConstNull() {
		clear(words)
		return
	}
	if v.IsConst() {
		if !set.contains(v.GetBytesAt(0)) {
			clear(words)
		}
		return
	}
	if v.IsDict() {
		var dict vector.Vector
		v.DictEntries(&dict)
		entries, area := vector.MustVarlenaRawData(&dict)
		var pass [256]bool // the NULL code stays false
		for c := range entries {
			pass[c] = set.contains(entries[c].GetByteSlice(area))
		}
		codes := v.DictCodes()[:n]
		for w, word := range words {
			if word == 0 {
				continue
			}
			rows := codes[w*64 : min(w*64+64, n)]
			var keep uint64
			for b, code := range rows {
				keep |= b2u(pass[code]) << uint(b)
			}
			words[w] = word & keep
		}
		return
	}
	col, area := vector.MustVarlenaRawData(v)
	for w, word := range words {
		for m := word; m != 0; m &= m - 1 {
			i := bits.TrailingZeros64(m)
			if !set.contains(col[w*64+i].GetByteSlice(area)) {
				word &^= 1 << uint(i)
			}
		}
		words[w] = word
	}
	if nulls := v.GetNulls(); !nulls.IsEmpty() {
		nb := nulls.GetBitmap()
		for i := range words {
			words[i] &^= nb.Word(i)
		}
	}
}
