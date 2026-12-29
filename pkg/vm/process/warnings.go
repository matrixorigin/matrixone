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

package process

import (
	"math/bits"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	WarningDiagnosticMaxMessageBytes = 4 << 10
	WarningDiagnosticMaxBytes        = 256 << 10
	WarningDiagnosticRecordOverhead  = 96
)

// WarningDiagnostic is one retained condition in statement order.
type WarningDiagnostic struct {
	Level        string `json:"level"`
	Code         uint16 `json:"code"`
	Message      string `json:"message"`
	ExpressionID uint32 `json:"expression_id,omitempty"`
	// assignmentRow is local to the attempt; zero denotes an unordered condition.
	assignmentRow    uint64
	assignmentGroup  uint64
	assignmentColumn uint32
}

// WarningDiagnosticBudget accounts for retained Go-heap diagnostic payloads.
// Ownership may move from an execution attempt to the frontend session.
type WarningDiagnosticBudget struct {
	mu    sync.Mutex
	limit uint64
	used  uint64
}

func NewWarningDiagnosticBudget(limit uint64) *WarningDiagnosticBudget {
	return &WarningDiagnosticBudget{limit: limit}
}

func (b *WarningDiagnosticBudget) Used() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

func (b *WarningDiagnosticBudget) Reserve(size uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.used > b.limit || size > b.limit-b.used {
		return false
	}
	b.used += size
	return true
}

func (b *WarningDiagnosticBudget) Release(size uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if size > b.used {
		panic("warning diagnostic budget release underflow")
	}
	b.used -= size
}

func WarningDiagnosticRecordBytes(message string) uint64 {
	return uint64(len(message)) + WarningDiagnosticRecordOverhead
}

// BoundWarningMessage truncates at a UTF-8 boundary while bounding the stored
// message. The condition count is independent of retained message detail.
func BoundWarningMessage(message string) string {
	if len(message) <= WarningDiagnosticMaxMessageBytes {
		return strings.Clone(message)
	}
	end := WarningDiagnosticMaxMessageBytes
	for end > 0 && !utf8.RuneStart(message[end]) {
		end--
	}
	// A substring otherwise keeps the entire original allocation alive.
	return strings.Clone(message[:end])
}

// WarningDiagnosticSink is an optional frontend session capability. Internal
// executions without a client sink need not retain warning details.
type WarningDiagnosticSink interface {
	NewWarningDiagnosticBatch() *WarningDiagnosticBatch
	PublishWarningDiagnosticBatch(*WarningDiagnosticBatch)
}

// WarningDiagnosticBatch belongs to one execution attempt. A failed attempt
// can be discarded without publishing diagnostics from a later retry.
type WarningDiagnosticBatch struct {
	mu               sync.Mutex
	budget           *WarningDiagnosticBudget
	maxCount         int
	notes            bool
	total            uint64
	groupConcatCuts  uint64
	charge           uint64
	records          []WarningDiagnostic
	sealed           bool
	closed           bool
	expressionCount  uint32
	expressions      []uint64
	assignmentGroups uint64
}

func NewWarningDiagnosticBatch(maxCount int, notes bool, budget *WarningDiagnosticBudget) *WarningDiagnosticBatch {
	return &WarningDiagnosticBatch{budget: budget, maxCount: maxCount, notes: notes}
}

// NewWarningProbe returns an isolated zero-retention batch that only tracks
// whether speculative evaluation emitted any diagnostic.
func NewWarningProbe() *WarningDiagnosticBatch {
	return NewWarningDiagnosticBatch(0, false, nil)
}

// Warned reports whether any diagnostic was recorded in this batch.
func (b *WarningDiagnosticBatch) Warned() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.total > 0
}

// AddNote avoids formatting messages once the retention limit is reached.
func (b *WarningDiagnosticBatch) AddNote(code uint16, message func() string) {
	b.add("Note", code, message)
}

func (b *WarningDiagnosticBatch) AddWarning(code uint16, message func() string) {
	b.add("Warning", code, message)
}

// NewAssignmentColumnGroup identifies one synchronous projection evaluation.
// Ordinary column-major and already row-major writers do not need a group.
func (b *WarningDiagnosticBatch) NewAssignmentColumnGroup() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.assignmentGroups++
	return b.assignmentGroups
}

func assignmentWarningBefore(row, group uint64, column uint32, record WarningDiagnostic) bool {
	return row < record.assignmentRow || (row == record.assignmentRow && group != 0 && group == record.assignmentGroup && column < record.assignmentColumn)
}

// AddIntegerAssignmentWarning retains the earliest offered rows even when a
// vectorized projection visits later rows in one column before earlier rows in
// another. Equal rows retain column order within a reordered projection and
// evaluation order between write stages.
// Retention is bounded by the same count and byte budget as other conditions.
func (b *WarningDiagnosticBatch) AddIntegerAssignmentWarning(row, group uint64, column uint32, message func() string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	if b.total != ^uint64(0) {
		b.total++
	}
	if b.maxCount <= 0 {
		return
	}
	last := len(b.records) - 1
	for last >= 0 && b.records[last].assignmentRow == 0 {
		last--
	}
	full := b.sealed || len(b.records) >= b.maxCount
	if full && (last < 0 || !assignmentWarningBefore(row, group, column, b.records[last])) {
		return
	}
	msg := BoundWarningMessage(message())
	charge := WarningDiagnosticRecordBytes(msg)
	if !full && b.budget.Reserve(charge) {
		b.records = append(b.records, WarningDiagnostic{})
		b.charge += charge
		last = len(b.records) - 1
	} else {
		if !full {
			b.sealed = true
		}
		// Replace later retained assignments when the earlier condition
		// would otherwise be lost at the count or byte limit. Reserve only
		// the additional charge so another producer cannot take the old
		// reservation between release and replacement.
		var reclaim uint64
		tail := last
		for last >= 0 && assignmentWarningBefore(row, group, column, b.records[last]) {
			reclaim += WarningDiagnosticRecordBytes(b.records[last].Message)
			// Reserve the net increase while all existing records are still
			// charged. If no eligible suffix can fund the new warning, leave
			// both the retained records and their reservations intact.
			if charge <= reclaim || b.budget.Reserve(charge-reclaim) {
				break
			}
			last--
			for last >= 0 && b.records[last].assignmentRow == 0 {
				last--
			}
		}
		if last < 0 || !assignmentWarningBefore(row, group, column, b.records[last]) {
			return
		}
		if charge < reclaim {
			b.budget.Release(reclaim - charge)
		}
		b.charge = b.charge - reclaim + charge
		if last != tail {
			b.sealed = true
			// Keep unrelated records, compacting only the later assignments
			// whose reservations funded the replacement.
			keep := last + 1
			for _, existing := range b.records[keep:] {
				if existing.assignmentRow == 0 {
					b.records[keep] = existing
					keep++
				}
			}
			clear(b.records[keep:])
			b.records = b.records[:keep]
		}
	}
	// Shift only assignment records: unrelated diagnostics keep their slots.
	record := WarningDiagnostic{Level: "Warning", Code: moerr.ER_WARN_DATA_OUT_OF_RANGE, Message: msg, assignmentRow: row, assignmentGroup: group, assignmentColumn: column}
	b.records[last] = record
	for previous := last - 1; previous >= 0; previous-- {
		if b.records[previous].assignmentRow == 0 {
			continue
		}
		if !assignmentWarningBefore(row, group, column, b.records[previous]) {
			break
		}
		b.records[last], b.records[previous] = b.records[previous], record
		last = previous
	}
}

func (b *WarningDiagnosticBatch) SetExpressionCount(count uint32) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expressionCount = count
}

func (b *WarningDiagnosticBatch) ExpressionCount() uint32 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.expressionCount
}

// AddExpressionWarning records one condition for a logical expression in
// this attempt, even when several batches or pipelines evaluate it.
func (b *WarningDiagnosticBatch) AddExpressionWarning(id uint32, code uint16, message func() string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || id == 0 || id > b.expressionCount || b.expressionSeen(id) {
		return
	}
	word := int((id - 1) / 64)
	b.growExpressions(word + 1)
	b.expressions[word] |= 1 << ((id - 1) % 64)
	b.addLocked("Warning", id, code, message)
}

func (b *WarningDiagnosticBatch) add(level string, code uint16, message func() string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || (level == "Note" && !b.notes) {
		return
	}
	if code == moerr.ER_CUT_VALUE_GROUP_CONCAT && b.groupConcatCuts != ^uint64(0) {
		b.groupConcatCuts++
	}
	b.addLocked(level, 0, code, message)
}

func (b *WarningDiagnosticBatch) addLocked(level string, id uint32, code uint16, message func() string) {
	if b.total != ^uint64(0) {
		b.total++
	}
	if b.sealed || len(b.records) >= b.maxCount {
		return
	}
	msg := BoundWarningMessage(message())
	charge := WarningDiagnosticRecordBytes(msg)
	if !b.budget.Reserve(charge) {
		b.sealed = true
		return
	}
	b.charge += charge
	b.records = append(b.records, WarningDiagnostic{Level: level, Code: code, Message: msg, ExpressionID: id})
}

func (b *WarningDiagnosticBatch) expressionSeen(id uint32) bool {
	word := int((id - 1) / 64)
	return word < len(b.expressions) && b.expressions[word]&(1<<((id-1)%64)) != 0
}

func (b *WarningDiagnosticBatch) growExpressions(words int) {
	if words > len(b.expressions) {
		b.expressions = append(b.expressions, make([]uint64, words-len(b.expressions))...)
	}
}

// AppendBatch retains a bounded prefix while counting all remote conditions.
// The caller must verify that records is a prefix of total conditions.
func (b *WarningDiagnosticBatch) AppendBatch(total uint64, records []WarningDiagnostic) {
	b.AppendRemoteBatch(total, records, nil)
}

// AppendRemoteBatch merges a fragment's conditions. Expression occurrences
// are sent independently of retained details so max_error_count can be zero.
// The caller receives false for inconsistent fragment metadata.
func (b *WarningDiagnosticBatch) AppendRemoteBatch(total uint64, records []WarningDiagnostic, expressions []uint64) bool {
	return b.AppendRemoteWarnings(total, records, expressions, 0)
}

// AppendRemoteWarnings carries the exact number of execution-only cuts
// even when retention or the RPC frame budget drops their messages.
func (b *WarningDiagnosticBatch) AppendRemoteWarnings(total uint64, records []WarningDiagnostic, expressions []uint64, cuts uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return true
	}
	wordLimit := int((uint64(b.expressionCount) + 63) / 64)
	if len(expressions) > wordLimit || (len(expressions) == wordLimit && b.expressionCount%64 != 0 &&
		expressions[wordLimit-1]>>(b.expressionCount%64) != 0) {
		return false
	}
	var seen, duplicates uint64
	for i, word := range expressions {
		seen += uint64(bits.OnesCount64(word))
		if i < len(b.expressions) {
			duplicates += uint64(bits.OnesCount64(word & b.expressions[i]))
		}
	}
	if seen > total || cuts > total-seen {
		return false
	}
	var retainedCuts uint64
	for _, record := range records {
		if record.Code == moerr.ER_CUT_VALUE_GROUP_CONCAT {
			retainedCuts++
		}
		if id := record.ExpressionID; id != 0 {
			word := int((id - 1) / 64)
			if word >= len(expressions) || expressions[word]&(1<<((id-1)%64)) == 0 {
				return false
			}
		}
	}
	// A legacy terminal can carry retained cuts without a subtotal.
	if retainedCuts > total-seen {
		return false
	}
	cuts = max(cuts, retainedCuts)
	total -= duplicates
	b.groupConcatCuts += min(cuts, ^uint64(0)-b.groupConcatCuts)
	if ^uint64(0)-b.total < total {
		b.total = ^uint64(0)
	} else {
		b.total += total
	}
	b.growExpressions(len(expressions))
	for _, record := range records {
		if b.sealed || len(b.records) >= b.maxCount {
			break
		}
		if record.Level == "Note" && !b.notes {
			continue
		}
		if id := record.ExpressionID; id != 0 {
			if b.expressionSeen(id) {
				continue
			}
			b.expressions[(id-1)/64] |= 1 << ((id - 1) % 64)
		}
		msg := BoundWarningMessage(record.Message)
		charge := WarningDiagnosticRecordBytes(msg)
		if !b.budget.Reserve(charge) {
			b.sealed = true
			break
		}
		b.charge += charge
		record.Message = msg
		b.records = append(b.records, record)
	}
	for i, word := range expressions {
		b.expressions[i] |= word
	}
	return true
}

// RetentionLimit is the statement's maximum number of retained conditions;
// the condition count remains independent of this limit.
func (b *WarningDiagnosticBatch) RetentionLimit() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxCount
}

// NewWarningDiagnosticBatch gives a nested statement its own generation on
// the same memory budget. Its result is published back to this batch.
func (b *WarningDiagnosticBatch) NewWarningDiagnosticBatch() *WarningDiagnosticBatch {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	return NewWarningDiagnosticBatch(b.maxCount, b.notes, b.budget)
}

// PublishWarningDiagnosticBatch transfers a completed child generation into
// its parent. Messages already charged to the same budget are moved without
// reserving them a second time.
func (b *WarningDiagnosticBatch) PublishWarningDiagnosticBatch(child *WarningDiagnosticBatch) {
	if child == nil || child == b {
		return
	}
	total, records, _, source, charge, sealed, cuts := child.TakeRemoteWithCuts()
	for i := range records {
		records[i].ExpressionID = 0
	}
	if source != b.budget {
		if charge != 0 {
			source.Release(charge)
		}
		b.AppendRemoteWarnings(total, records, nil, cuts)
		return
	}
	b.mu.Lock()
	if !b.closed {
		b.groupConcatCuts += min(cuts, ^uint64(0)-b.groupConcatCuts)
		if ^uint64(0)-b.total < total {
			b.total = ^uint64(0)
		} else {
			b.total += total
		}
		for _, record := range records {
			if b.sealed || len(b.records) >= b.maxCount {
				break
			}
			if record.Level == "Note" && !b.notes {
				continue
			}
			used := WarningDiagnosticRecordBytes(record.Message)
			if used > charge {
				break
			}
			charge -= used
			b.charge += used
			b.records = append(b.records, record)
		}
		b.sealed = b.sealed || sealed
	}
	b.mu.Unlock()
	if charge != 0 {
		source.Release(charge)
	}
}

// Take transfers retained records and their budget charge to the caller.
func (b *WarningDiagnosticBatch) Take() (uint64, []WarningDiagnostic, *WarningDiagnosticBudget, uint64, bool) {
	total, records, _, budget, charge, sealed := b.TakeRemote()
	for i := range records {
		records[i].ExpressionID = 0
	}
	return total, records, budget, charge, sealed
}

func (b *WarningDiagnosticBatch) TakeRemote() (uint64, []WarningDiagnostic, []uint64, *WarningDiagnosticBudget, uint64, bool) {
	total, records, expressions, budget, charge, sealed, _ := b.TakeRemoteWithCuts()
	return total, records, expressions, budget, charge, sealed
}

// TakeRemoteWithCuts transfers the execution-only subtotal atomically with
// the records and charges. A second take must transfer nothing.
func (b *WarningDiagnosticBatch) TakeRemoteWithCuts() (uint64, []WarningDiagnostic, []uint64, *WarningDiagnosticBudget, uint64, bool, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cuts := b.groupConcatCuts
	b.groupConcatCuts = 0
	total, records, budget, charge, sealed := b.total, b.records, b.budget, b.charge, b.sealed
	expressions := b.expressions
	b.expressions = nil
	b.total, b.records, b.charge = 0, nil, 0
	b.closed = true
	for i := range records {
		records[i].assignmentRow = 0
		records[i].assignmentGroup = 0
		records[i].assignmentColumn = 0
	}
	return total, records, expressions, budget, charge, sealed, cuts
}

// CloseForWrites prevents late producers from joining a finished attempt;
// Take still transfers the conditions accumulated before this boundary.
func (b *WarningDiagnosticBatch) CloseForWrites() {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
}

// SealFailure preserves the branch's terminal DDL notes and conversion
// warnings. A GROUP_CONCAT condition is visible only on successful Run.
func (b *WarningDiagnosticBatch) SealFailure() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	if b.groupConcatCuts == 0 {
		return b.total > 0
	}
	retained := b.records[:0]
	for _, record := range b.records {
		if record.Code == moerr.ER_CUT_VALUE_GROUP_CONCAT {
			charge := WarningDiagnosticRecordBytes(record.Message)
			b.budget.Release(charge)
			b.charge -= charge
		} else {
			retained = append(retained, record)
		}
	}
	clear(b.records[len(retained):])
	b.records = retained
	b.total -= min(b.groupConcatCuts, b.total)
	b.groupConcatCuts = 0
	return b.total > 0
}

func (b *WarningDiagnosticBatch) Discard() {
	_, _, budget, charge, _ := b.Take()
	if charge != 0 {
		budget.Release(charge)
	}
}
