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
	"sort"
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
	Constraint   bool   `json:"constraint,omitempty"`
	Ordinal      uint64 `json:"ordinal,omitempty"`
	// ConversionCutoff is carried only on the remote cutoff key, independently
	// of the constraint key (which is discarded if the statement fails).
	ConversionCutoff uint64 `json:"conversion_cutoff,omitempty"`
	// Assignment grouping is local to the attempt. Ordinal is the common
	// source-row key; zero denotes an unordered conversion.
	assignmentGroup  uint64
	assignmentColumn uint32
}

// WarningDiagnosticBudget accounts for retained Go-heap diagnostic payloads.
// Ownership may move from an execution attempt to the frontend session.
type WarningDiagnosticBudget struct {
	mu              sync.Mutex
	limit           uint64
	used            uint64
	constraintUsed  uint64
	constraintLimit uint64
}

func NewWarningDiagnosticBudget(limit uint64) *WarningDiagnosticBudget {
	return NewWarningDiagnosticBudgetWithConstraintLimit(limit, limit)
}

// Remote fragments may share the ordinary diagnostic allowance, but each
// must retain a prefix under the full statement constraint allowance.
func NewWarningDiagnosticBudgetWithConstraintLimit(limit, constraintLimit uint64) *WarningDiagnosticBudget {
	return &WarningDiagnosticBudget{limit: limit, constraintLimit: constraintLimit}
}

func (b *WarningDiagnosticBudget) Used() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used + b.constraintUsed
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

// Constraint allocations have their own retention cap. Account for their
// lifetime without allowing them to consume the ordinary diagnostic budget.
func (b *WarningDiagnosticBudget) changeConstraintUsage(old, new uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.constraintUsed -= old
	b.constraintUsed += new
}

func WarningDiagnosticRecordBytes(message string) uint64 {
	return uint64(len(message)) + WarningDiagnosticRecordOverhead
}

// BoundWarningMessage truncates at a UTF-8 boundary while bounding the stored
// message. The condition count is independent of retained message detail.
func BoundWarningMessage(message string) string {
	if len(message) <= WarningDiagnosticMaxMessageBytes {
		return strings.Clone(strings.ToValidUTF8(message, "?"))
	}
	end := WarningDiagnosticMaxMessageBytes
	for end > 0 && !utf8.RuneStart(message[end]) {
		end--
	}
	// A substring otherwise keeps the entire original allocation alive.
	return strings.Clone(strings.ToValidUTF8(message[:end], "?"))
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
	constraints      []WarningDiagnostic
	constraintTotal  uint64
	constraintBytes  uint64
	constraintCutoff *WarningDiagnostic
	conversionCutoff WarningDiagnostic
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

// AddRepeatedWarning reports a constant conversion once per selected row.
// Format the message only if the batch can retain at least one copy.
func (b *WarningDiagnosticBatch) AddRepeatedWarning(code uint16, count uint64, message func() string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || count == 0 {
		return
	}
	b.total += min(count, ^uint64(0)-b.total)
	if code == moerr.ER_CUT_VALUE_GROUP_CONCAT {
		b.groupConcatCuts += min(count, ^uint64(0)-b.groupConcatCuts)
	}
	if b.sealed || len(b.records) >= b.maxCount {
		return
	}
	msg := message()
	for count > 0 && !b.sealed && len(b.records) < b.maxCount {
		b.retainLocked("Warning", 0, code, msg)
		count--
	}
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
	return row < record.Ordinal || (row == record.Ordinal && group != 0 && group == record.assignmentGroup && column < record.assignmentColumn)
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
	if row != 0 && b.conversionCutoff.Ordinal == row && !assignmentWarningBefore(row, group, column, b.conversionCutoff) {
		return
	}
	b.retainIntegerAssignmentWarningLocked(row, group, column, 0, message)
}

// Remember a byte-omitted assignment's ordering key without retaining its
// payload or consuming another diagnostic reservation.
func (b *WarningDiagnosticBatch) noteConversionCutoffLocked(row, group uint64, column uint32) {
	if row != 0 && (b.conversionCutoff.Ordinal == 0 || assignmentWarningBefore(row, group, column, b.conversionCutoff)) {
		b.conversionCutoff = WarningDiagnostic{Ordinal: row, assignmentGroup: group, assignmentColumn: column}
	}
}

func (b *WarningDiagnosticBatch) retainIntegerAssignmentWarningLocked(row, group uint64, column uint32, reserved uint64, message func() string) {
	if reserved != 0 {
		defer func() {
			if reserved != 0 {
				b.budget.Release(reserved)
			}
		}()
	}
	if b.maxCount <= 0 || b.conversionCutoff.Ordinal != 0 && row > b.conversionCutoff.Ordinal {
		return
	}
	last := len(b.records) - 1
	for last >= 0 && b.records[last].Ordinal == 0 {
		last--
	}
	beforeCutoff := row != 0 && b.conversionCutoff.Ordinal != 0 && assignmentWarningBefore(row, group, column, b.conversionCutoff)
	full := len(b.records) >= b.maxCount || b.sealed && !beforeCutoff
	if full && (last < 0 || !assignmentWarningBefore(row, group, column, b.records[last])) {
		if b.sealed {
			b.noteConversionCutoffLocked(row, group, column)
		}
		return
	}
	msg := BoundWarningMessage(message())
	charge := WarningDiagnosticRecordBytes(msg)
	needed := charge - reserved
	if !full && (needed == 0 || b.budget.Reserve(needed)) {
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
			if needed <= reclaim || b.budget.Reserve(needed-reclaim) {
				break
			}
			last--
			for last >= 0 && b.records[last].Ordinal == 0 {
				last--
			}
		}
		if last < 0 || !assignmentWarningBefore(row, group, column, b.records[last]) {
			b.sealed = true
			b.noteConversionCutoffLocked(row, group, column)
			return
		}
		if needed < reclaim {
			b.budget.Release(reclaim - needed)
		}
		b.charge = b.charge - reclaim + charge
		if b.sealed || last != tail {
			evicted := b.records[last]
			b.noteConversionCutoffLocked(evicted.Ordinal, evicted.assignmentGroup, evicted.assignmentColumn)
		}
		if last != tail {
			b.sealed = true
			// Keep unrelated records, compacting only the later assignments
			// whose reservations funded the replacement.
			keep := last + 1
			for _, existing := range b.records[keep:] {
				if existing.Ordinal == 0 {
					b.records[keep] = existing
					keep++
				}
			}
			clear(b.records[keep:])
			b.records = b.records[:keep]
		}
	}
	reserved = 0 // the batch now owns the transferred charge.
	// Shift only assignment records: unrelated diagnostics keep their slots.
	record := WarningDiagnostic{Level: "Warning", Code: moerr.ER_WARN_DATA_OUT_OF_RANGE, Message: msg, Ordinal: row, assignmentGroup: group, assignmentColumn: column}
	b.records[last] = record
	for previous := last - 1; previous >= 0; previous-- {
		if b.records[previous].Ordinal == 0 {
			continue
		}
		if !assignmentWarningBefore(row, group, column, b.records[previous]) {
			break
		}
		b.records[last], b.records[previous] = b.records[previous], record
		last = previous
	}
}

// AddConstraintWarning counts a rejected row and retains the earliest
// diagnostics independently of the conversion warning budget. An explicit
// ordinal is the input-row number, before any constraint filters or joins.
func (b *WarningDiagnosticBatch) AddConstraintWarning(code uint16, message func() (string, bool), ordinal ...uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.total += min(uint64(1), ^uint64(0)-b.total)
	b.constraintTotal += min(uint64(1), ^uint64(0)-b.constraintTotal)
	row := b.constraintTotal
	if len(ordinal) != 0 {
		row = ordinal[0]
	}
	limit := min(b.maxCount, 64)
	if limit <= 0 || b.budget == nil || b.budget.constraintLimit < WarningDiagnosticRecordOverhead || b.constraintCutoff != nil && row > b.constraintCutoff.Ordinal {
		return
	}
	// The ordinal alone can rule out rows beyond the retained prefix.
	if len(b.constraints) != 0 && row > b.constraints[len(b.constraints)-1].Ordinal &&
		len(b.constraints) >= limit {
		return
	}
	msg, ok := message()
	if ok {
		b.retainConstraintLocked(WarningDiagnostic{Level: "Warning", Code: code, Message: msg, Constraint: true, Ordinal: row})
	}
}

func constraintBefore(a, b WarningDiagnostic) bool {
	if a.Ordinal != b.Ordinal {
		return a.Ordinal < b.Ordinal
	}
	if a.Code != b.Code {
		return a.Code < b.Code
	}
	return a.Message < b.Message
}

// A prefix must stop at the first record that cannot fit. Its full ordering
// key is retained separately from details, so a smaller record arriving later
// can still compete. Equal keys have equal byte costs and are interchangeable.
// A fragment's discarded suffix cannot precede the global prefix when all
// fragments use the same limits: the fragment alone already exhausted them.
func (b *WarningDiagnosticBatch) retainConstraintLocked(record WarningDiagnostic) {
	if b.budget == nil || b.maxCount <= 0 || b.budget.constraintLimit < WarningDiagnosticRecordOverhead {
		return
	}
	record.Message = BoundWarningMessage(record.Message)
	if b.constraintCutoff != nil && constraintBefore(*b.constraintCutoff, record) {
		return
	}
	old := b.constraintUsageLocked()
	limit := min(b.maxCount, 64)
	pos := sort.Search(len(b.constraints), func(i int) bool { return constraintBefore(record, b.constraints[i]) })
	if pos >= limit {
		return
	}
	b.constraints = append(b.constraints, WarningDiagnostic{})
	copy(b.constraints[pos+1:], b.constraints[pos:])
	b.constraints[pos] = record
	b.constraintBytes += WarningDiagnosticRecordBytes(record.Message)
	for len(b.constraints) > limit {
		b.removeLastConstraintLocked()
	}
	for b.constraintBytes > b.budget.constraintLimit {
		last := b.constraints[len(b.constraints)-1]
		b.constraintCutoff = &last
		b.removeLastConstraintLocked()
	}
	// Once the count bound is full, every omitted key is at or after the
	// last retained key. The byte cutoff can no longer affect a merge.
	if len(b.constraints) == limit {
		b.constraintCutoff = nil
	}
	b.budget.changeConstraintUsage(old, b.constraintUsageLocked())
}

func (b *WarningDiagnosticBatch) constraintUsageLocked() uint64 {
	if b.constraintCutoff != nil {
		return b.constraintBytes + WarningDiagnosticRecordBytes(b.constraintCutoff.Message)
	}
	return b.constraintBytes
}

func (b *WarningDiagnosticBatch) removeLastConstraintLocked() {
	last := len(b.constraints) - 1
	b.constraintBytes -= WarningDiagnosticRecordBytes(b.constraints[last].Message)
	b.constraints[last] = WarningDiagnostic{}
	b.constraints = b.constraints[:last]
}

func (b *WarningDiagnosticBatch) applyWarningCutoffLocked(cutoff *WarningDiagnostic) {
	if cutoff == nil {
		return
	}
	b.noteConversionCutoffLocked(cutoff.ConversionCutoff, 0, 0)
	if !cutoff.Constraint || b.budget == nil || b.maxCount <= 0 || b.budget.constraintLimit < WarningDiagnosticRecordOverhead ||
		b.constraintCutoff != nil && !constraintBefore(*cutoff, *b.constraintCutoff) {
		return
	}
	if len(b.constraints) == min(b.maxCount, 64) && !constraintBefore(*cutoff, b.constraints[len(b.constraints)-1]) {
		return
	}
	old := b.constraintUsageLocked()
	b.constraintCutoff = cutoff
	for len(b.constraints) != 0 && constraintBefore(*cutoff, b.constraints[len(b.constraints)-1]) {
		b.removeLastConstraintLocked()
	}
	b.budget.changeConstraintUsage(old, b.constraintUsageLocked())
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
	b.retainLocked(level, id, code, message())
}

func (b *WarningDiagnosticBatch) retainLocked(level string, id uint32, code uint16, message string) {
	msg := BoundWarningMessage(message)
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

func validConstraintCode(code uint16) bool {
	return code == moerr.ER_DUP_ENTRY || code == moerr.ER_CHECK_CONSTRAINT_VIOLATED || code == moerr.ER_NO_REFERENCED_ROW_2
}

// AppendRemoteBatch merges a fragment's conditions. Expression occurrences
// are sent independently of retained details so max_error_count can be zero.
// The caller receives false for inconsistent fragment metadata.
func (b *WarningDiagnosticBatch) AppendRemoteBatch(total uint64, records []WarningDiagnostic, expressions []uint64) bool {
	return b.AppendRemoteWarnings(total, records, expressions, 0)
}

// WarningConstraintSummary carries the constraint subtotal and omitted
// ordering keys independently of retained warning details.
type WarningConstraintSummary struct {
	Count  uint64
	Cutoff *WarningDiagnostic
}

// AppendRemoteWarnings carries the exact number of execution-only cuts
// even when retention or the RPC frame budget drops their messages.
func (b *WarningDiagnosticBatch) AppendRemoteWarnings(total uint64, records []WarningDiagnostic, expressions []uint64, cuts uint64, summaries ...WarningConstraintSummary) bool {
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
	var retainedCuts, retainedConstraints, constraintCount uint64
	var cutoff *WarningDiagnostic
	if len(summaries) != 0 {
		constraintCount = summaries[0].Count
		cutoff = summaries[0].Cutoff
		if cutoff != nil {
			if cutoff.Constraint {
				if cutoff.Ordinal == 0 || cutoff.ExpressionID != 0 ||
					cutoff.Level != "Warning" || len(cutoff.Message) > WarningDiagnosticMaxMessageBytes ||
					!validConstraintCode(cutoff.Code) {
					return false
				}
				key := *cutoff
				key.Message = BoundWarningMessage(key.Message)
				cutoff = &key
			} else if cutoff.ConversionCutoff == 0 || *cutoff != (WarningDiagnostic{ConversionCutoff: cutoff.ConversionCutoff}) {
				return false
			}
		}
	}
	for _, record := range records {
		if record.ConversionCutoff != 0 {
			return false
		}
		if record.Constraint {
			if record.Ordinal == 0 || record.ExpressionID != 0 || !validConstraintCode(record.Code) {
				return false
			}
			retainedConstraints++
		}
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
	if len(summaries) == 0 {
		constraintCount = retainedConstraints
	} else if retainedConstraints > constraintCount {
		return false
	}
	if constraintCount > total-seen-cuts || cutoff != nil &&
		(cutoff.Constraint && constraintCount == 0 || cutoff.ConversionCutoff != 0 && total-seen-cuts-constraintCount == 0) {
		return false
	}
	b.constraintTotal += min(constraintCount, ^uint64(0)-b.constraintTotal)
	b.applyWarningCutoffLocked(cutoff)
	total -= duplicates
	b.groupConcatCuts += min(cuts, ^uint64(0)-b.groupConcatCuts)
	if ^uint64(0)-b.total < total {
		b.total = ^uint64(0)
	} else {
		b.total += total
	}
	b.growExpressions(len(expressions))
	for _, record := range records {
		if record.Constraint {
			b.retainConstraintLocked(record)
			continue
		}
		if record.Code == moerr.ER_WARN_DATA_OUT_OF_RANGE && record.Ordinal != 0 && record.ExpressionID == 0 {
			b.retainIntegerAssignmentWarningLocked(record.Ordinal, 0, 0, 0, func() string { return record.Message })
			continue
		}
		if b.sealed || len(b.records) >= b.maxCount {
			continue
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
			continue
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
	total, records, _, source, charge, sealed, cuts, constraints, cutoff := child.TakeRemoteWithConstraints()
	for i := range records {
		records[i].ExpressionID = 0
	}
	if source != b.budget {
		if charge != 0 {
			source.Release(charge)
		}
		b.AppendRemoteWarnings(total, records, nil, cuts, WarningConstraintSummary{Count: constraints, Cutoff: cutoff})
		return
	}
	b.mu.Lock()
	if !b.closed {
		b.groupConcatCuts += min(cuts, ^uint64(0)-b.groupConcatCuts)
		b.constraintTotal += min(constraints, ^uint64(0)-b.constraintTotal)
		b.applyWarningCutoffLocked(cutoff)
		if ^uint64(0)-b.total < total {
			b.total = ^uint64(0)
		} else {
			b.total += total
		}
		for _, record := range records {
			if record.Constraint {
				b.retainConstraintLocked(record)
				continue
			}
			if record.Code == moerr.ER_WARN_DATA_OUT_OF_RANGE && record.Ordinal != 0 {
				used := WarningDiagnosticRecordBytes(record.Message)
				if used > charge {
					break
				}
				charge -= used
				b.retainIntegerAssignmentWarningLocked(record.Ordinal, 0, 0, used, func() string { return record.Message })
				continue
			}
			if b.sealed || len(b.records) >= b.maxCount {
				continue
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
	total, records, _, budget, charge, sealed, _, _, cutoff := b.TakeRemoteWithConstraints()
	// The conversion and constraint categories each retain a bounded
	// prefix. Reconcile their reservations atomically after ordering the
	// combined prefix, so an earlier constraint can displace a conversion.
	if len(records) != 0 {
		budget.mu.Lock()
		available := budget.limit - (budget.used - charge)
		var retainedCharge uint64
		retained := records[:0]
		for _, record := range records {
			if len(retained) >= b.maxCount {
				break
			}
			// Either category's first omitted key bounds the combined prefix.
			// Conversions precede constraint warnings on the same row.
			if cutoff != nil && (cutoff.Constraint && record.Ordinal > cutoff.Ordinal ||
				cutoff.ConversionCutoff != 0 && (record.Ordinal > cutoff.ConversionCutoff ||
					record.Ordinal == cutoff.ConversionCutoff && record.Constraint)) {
				sealed = true
				break
			}
			size := WarningDiagnosticRecordBytes(record.Message)
			if size > available-retainedCharge {
				sealed = true
				break
			}
			retainedCharge += size
			record.Constraint, record.Ordinal, record.ExpressionID = false, 0, 0
			retained = append(retained, record)
		}
		budget.used = budget.used - charge + retainedCharge
		budget.mu.Unlock()
		charge = retainedCharge
		clear(records[len(retained):])
		records = retained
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
	total, records, expressions, budget, charge, sealed, cuts, _, _ := b.TakeRemoteWithConstraints()
	return total, records, expressions, budget, charge, sealed, cuts
}

func (b *WarningDiagnosticBatch) TakeRemoteWithConstraints() (uint64, []WarningDiagnostic, []uint64, *WarningDiagnosticBudget, uint64, bool, uint64, uint64, *WarningDiagnostic) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cuts := b.groupConcatCuts
	b.groupConcatCuts = 0
	total, records, budget, charge, sealed := b.total, b.records, b.budget, b.charge, b.sealed
	expressions := b.expressions
	// Assignment rows use the same one-based statement ordinal as rejected
	// CHECK and duplicate-key rows. Keep it in the already serialized
	// Ordinal field until the final consumer. Unordered conversion warnings
	// retain their existing position; within a row conversion precedes
	// constraint checks, whose own ordering is already deterministic.
	// Apply the local column-order key before clearing attempt-local metadata.
	// Other fragments can compare the omitted row and conversion precedence.
	retained := records[:0]
	cut := b.conversionCutoff
	for _, record := range records {
		if cut.Ordinal != 0 && record.Ordinal != 0 && assignmentWarningBefore(cut.Ordinal, cut.assignmentGroup, cut.assignmentColumn, record) {
			charge -= WarningDiagnosticRecordBytes(record.Message)
			continue
		}
		record.assignmentGroup, record.assignmentColumn = 0, 0
		retained = append(retained, record)
	}
	clear(records[len(retained):])
	records = retained
	if charge != b.charge {
		budget.Release(b.charge - charge)
	}
	if len(b.constraints) != 0 {
		merged := make([]WarningDiagnostic, 0, len(records)+len(b.constraints))
		next := 0
		for _, record := range records {
			if record.Ordinal != 0 {
				for next < len(b.constraints) && b.constraints[next].Ordinal < record.Ordinal {
					merged = append(merged, b.constraints[next])
					next++
				}
			}
			merged = append(merged, record)
		}
		records = append(merged, b.constraints[next:]...)
	}
	constraintCount, cutoff := b.constraintTotal, b.constraintCutoff
	if b.conversionCutoff.Ordinal != 0 {
		key := WarningDiagnostic{}
		if cutoff != nil {
			key = *cutoff
		}
		key.ConversionCutoff = b.conversionCutoff.Ordinal
		cutoff = &key
		sealed = true
	}
	b.conversionCutoff = WarningDiagnostic{}
	if usage := b.constraintUsageLocked(); usage != 0 {
		b.budget.changeConstraintUsage(usage, 0)
	}
	b.constraints, b.constraintTotal, b.constraintBytes, b.constraintCutoff = nil, 0, 0, nil
	b.expressions = nil
	b.total, b.records, b.charge = 0, nil, 0
	b.closed = true
	return total, records, expressions, budget, charge, sealed, cuts, constraintCount, cutoff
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
	b.total -= min(b.constraintTotal, b.total)
	if usage := b.constraintUsageLocked(); usage != 0 {
		b.budget.changeConstraintUsage(usage, 0)
	}
	b.constraints, b.constraintTotal, b.constraintBytes, b.constraintCutoff = nil, 0, 0, nil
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
	_, _, _, budget, charge, _, _, _, _ := b.TakeRemoteWithConstraints()
	if charge != 0 {
		budget.Release(charge)
	}
}
