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

package function

import (
	"math/bits"

	"golang.org/x/exp/constraints"
)

// integerSet is the membership set of an integer IN list that is too long to
// compare against and too sparse for a bitmap. It is an open-addressing table
// with linear probing, at most half full, so a probe is one multiply, one
// shift and usually one load; a Go map lookup goes through its hash function
// and group metadata for every row.
//
// The zero value of T marks an empty slot; whether zero itself is a member is
// kept in hasZero.
type integerSet[T constraints.Integer] struct {
	slots   []T
	shift   uint8
	hasZero bool
}

// fibonacci is 2^64 divided by the golden ratio. Multiplying by it spreads
// consecutive keys over the table's high bits.
const fibonacci = 0x9E3779B97F4A7C15

// minIntegerSetSlots keeps tiny tables from probing past their only slots.
const minIntegerSetSlots = 16

func newIntegerSet[T constraints.Integer](capacity int) *integerSet[T] {
	slots := minIntegerSetSlots
	if want := 2 * capacity; want > slots {
		slots = 1 << bits.Len(uint(want-1))
	}
	return &integerSet[T]{
		slots: make([]T, slots),
		shift: uint8(64 - bits.TrailingZeros(uint(slots))),
	}
}

func (s *integerSet[T]) home(v T) int {
	return int((uint64(v) * fibonacci) >> s.shift)
}

// add inserts v. The table is sized for every member up front, so it never
// grows.
func (s *integerSet[T]) add(v T) {
	if v == 0 {
		s.hasZero = true
		return
	}
	mask := len(s.slots) - 1
	for i := s.home(v); ; i = (i + 1) & mask {
		switch s.slots[i] {
		case 0:
			s.slots[i] = v
			return
		case v:
			return
		}
	}
}

func (s *integerSet[T]) contains(v T) bool {
	if v == 0 {
		return s.hasZero
	}
	mask := len(s.slots) - 1
	for i := s.home(v); ; i = (i + 1) & mask {
		switch s.slots[i] {
		case v:
			return true
		case 0:
			return false
		}
	}
}
