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

package process

import (
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
)

// Allocation and conflict resolution can be separated by a sort or join.
// Track generated values, not row positions or a min/max approximation
// that could count an explicit value between two generated ones.
type conflictInsertIDs struct {
	generated          *roaring64.Bitmap
	lastExplicit       uint64
	maxWrittenExplicit uint64
}

// SetTrackConflictIDs is called before starting the execution scopes.
// A remote scope without an AST conservatively tracks the write.
func (proc *Process) SetTrackConflictIDs(track bool) {
	proc.Base.skipConflictIDs = !track
}

func (proc *Process) TracksConflictIDs() bool {
	return proc.Base != nil && !proc.Base.skipConflictIDs
}

// RecordInsertCandidates receives the original NULL positions for a mixed
// batch. A nil mask means all rows or no rows were generated.
func (proc *Process) RecordInsertCandidates(ids *vector.Vector, positions *nulls.Nulls, generated incrservice.GeneratedIDs) {
	n := ids.Length()
	if n == 0 {
		return
	}
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	c := &proc.Base.conflictIDs
	c.lastExplicit = 0
	if generated.First == 0 || positions != nil && !positions.Contains(uint64(n-1)) {
		c.lastExplicit = autoIncrementID(ids, n-1)
	}
	if generated.First == 0 {
		return
	}
	if c.generated == nil {
		c.generated = roaring64.New()
	}
	if positions == nil && generated.Last != ^uint64(0) && generated.Last-generated.First == uint64(n-1) {
		c.generated.AddRange(generated.First, generated.Last+1)
		return
	}
	for row := 0; row < n; row++ {
		if positions == nil || positions.Contains(uint64(row)) {
			c.generated.Add(autoIncrementID(ids, row))
		}
	}
}

// RecordWrittenInsertIDs reduces the final, non-deletion image of a batch.
// An old row ID distinguishes a changed duplicate from a newly inserted row.
func (proc *Process) RecordWrittenInsertIDs(ids, oldRows *vector.Vector, rows int) {
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	c := &proc.Base.conflictIDs
	w := &proc.Base.statementWrittenIDs
	for row := 0; row < rows; row++ {
		if ids.IsNull(uint64(row)) {
			continue
		}
		id := autoIncrementID(ids, row)
		if oldRows != nil && !oldRows.IsNull(uint64(row)) {
			w.Changed = id
			continue
		}
		w.Explicit = c.lastExplicit
		if c.generated != nil && c.generated.Contains(id) {
			if w.Inserted == 0 || id < w.Inserted {
				w.Inserted = id
			}
		} else if id > c.maxWrittenExplicit {
			c.maxWrittenExplicit = id
		}
	}
}

func autoIncrementID(ids *vector.Vector, row int) uint64 {
	switch ids.GetType().Oid {
	case types.T_int8:
		return uint64(vector.GetFixedAtNoTypeCheck[int8](ids, row))
	case types.T_int16:
		return uint64(vector.GetFixedAtNoTypeCheck[int16](ids, row))
	case types.T_int32:
		return uint64(vector.GetFixedAtNoTypeCheck[int32](ids, row))
	case types.T_int64:
		return uint64(vector.GetFixedAtNoTypeCheck[int64](ids, row))
	case types.T_uint8:
		return uint64(vector.GetFixedAtNoTypeCheck[uint8](ids, row))
	case types.T_uint16:
		return uint64(vector.GetFixedAtNoTypeCheck[uint16](ids, row))
	case types.T_uint32:
		return uint64(vector.GetFixedAtNoTypeCheck[uint32](ids, row))
	case types.T_uint64:
		return uint64(vector.GetFixedAtNoTypeCheck[uint64](ids, row))
	default:
		return 0
	}
}

// WrittenInsertIDs describes final user rows after IGNORE/ODKU arbitration.
// Changed is an OK-packet fallback only. It never advances LAST_INSERT_ID().
type WrittenInsertIDs struct {
	Inserted uint64 `json:"inserted,omitempty"`
	Explicit uint64 `json:"explicit,omitempty"`
	Changed  uint64 `json:"changed,omitempty"`
}

func (proc *Process) PublishWrittenInsertIDs(ids WrittenInsertIDs) {
	if proc.Base == nil || ids == (WrittenInsertIDs{}) {
		return
	}
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	current := &proc.Base.statementWrittenIDs
	if ids.Inserted != 0 && (current.Inserted == 0 || ids.Inserted < current.Inserted) {
		current.Inserted = ids.Inserted
	}
	if ids.Explicit != 0 {
		current.Explicit = ids.Explicit
	}
	if ids.Changed != 0 {
		current.Changed = ids.Changed
	}
}

func (proc *Process) GetWrittenInsertIDs() WrittenInsertIDs {
	if proc.Base == nil {
		return WrittenInsertIDs{}
	}
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	return proc.Base.statementWrittenIDs
}

// PlainInsertIDs reports the last supplied visible auto-increment value
// when the statement generated none. It is only an OK-packet fallback.
func (proc *Process) PlainInsertIDs() (packet, generated uint64) {
	if first := proc.GetStatementFirstGeneratedID(); first != 0 {
		return first, first
	}
	if proc.Base == nil {
		return 0, 0
	}
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	if explicit := proc.Base.conflictIDs.lastExplicit; explicit != 0 {
		return explicit, 0
	}
	return proc.Base.statementWrittenIDs.Explicit, 0
}

// IgnoreInsertIDs reports the first generated value actually inserted.
// If only explicit rows survived, a discarded tail affects the OK packet
// but never advances the session register.
func (proc *Process) IgnoreInsertIDs(affected uint64) (packet, generated uint64) {
	if affected == 0 || proc.Base == nil {
		return 0, 0
	}
	proc.Base.statementInsertIDMu.Lock()
	defer proc.Base.statementInsertIDMu.Unlock()
	written := proc.Base.statementWrittenIDs
	if written.Inserted != 0 {
		return written.Inserted, written.Inserted
	}
	c := &proc.Base.conflictIDs
	if c.lastExplicit != 0 {
		return c.lastExplicit, 0
	}
	if c.generated != nil && c.maxWrittenExplicit < ^uint64(0) {
		// MySQL can reuse an ignored candidate. For a generated tail,
		// find the first allocation above the surviving explicit IDs.
		// A rejected high explicit ID must not move this boundary.
		it := c.generated.Iterator()
		it.AdvanceIfNeeded(c.maxWrittenExplicit + 1)
		if it.HasNext() {
			return it.Next(), 0
		}
	}
	if written.Explicit != 0 {
		return written.Explicit, 0
	}
	return proc.GetStatementFirstGeneratedID(), 0
}

// ConflictInsertIDs separates the OK packet from the session register.
// Allocated candidates can be discarded even when the statement succeeds.
func (proc *Process) ConflictInsertIDs(replace bool) (packet, generated uint64) {
	written := proc.GetWrittenInsertIDs()
	if replace {
		if first := proc.GetStatementFirstGeneratedID(); first != 0 {
			return first, first
		}
	}
	if written.Inserted != 0 {
		return written.Inserted, written.Inserted
	}
	if written.Explicit != 0 {
		return written.Explicit, 0
	}
	return written.Changed, 0
}
