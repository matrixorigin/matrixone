// Copyright 2022 Matrix Origin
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

package updates

import (
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// RowSelection describes selected rows in [MinRow, MaxRow). Holes contains
// absolute row offsets inside that range. MaxRow <= MinRow means empty.
// Holes is allocated from TAE's small allocator; whoever receives a
// RowSelection calls Release once, and copies share the same Holes.
type RowSelection struct {
	MinRow uint32
	MaxRow uint32
	Holes  *nulls.Nulls
}

func (s RowSelection) IsEmpty() bool { return s.MaxRow <= s.MinRow }

// Release frees Holes.
func (s *RowSelection) Release() {
	s.Holes.Free()
	s.Holes = nil
}

func (s *RowSelection) ensureHoles() {
	if s.Holes == nil {
		s.Holes = &nulls.Nulls{}
		s.Holes.Init(engine.SmallAllocator)
	}
}

func (s RowSelection) Contains(row uint32) bool {
	return row >= s.MinRow && row < s.MaxRow &&
		(s.Holes == nil || !s.Holes.Contains(uint64(row)))
}

// AddRange adds an ascending, non-overlapping selected range.
func (s *RowSelection) AddRange(start, end uint32) {
	if start >= end {
		return
	}
	if s.IsEmpty() {
		s.MinRow, s.MaxRow = start, end
		return
	}
	if start > s.MaxRow {
		s.ensureHoles()
		s.Holes.AddRange(uint64(s.MaxRow), uint64(start))
	}
	if end > s.MaxRow {
		s.MaxRow = end
	}
}

func (s *RowSelection) MakePrefix() {
	if s.IsEmpty() || s.MinRow == 0 {
		return
	}
	s.ensureHoles()
	s.Holes.AddRange(0, uint64(s.MinRow))
	s.MinRow = 0
}

func (s RowSelection) ForEachRange(fn func(start, end uint32) bool) {
	for row := s.MinRow; row < s.MaxRow; {
		for row < s.MaxRow && !s.Contains(row) {
			row++
		}
		start := row
		for row < s.MaxRow && s.Contains(row) {
			row++
		}
		if start < row && !fn(start, row) {
			return
		}
	}
}
