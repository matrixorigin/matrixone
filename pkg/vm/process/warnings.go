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
	"container/heap"
	"math/bits"
	"strings"
	"sync"
	"unicode/utf8"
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
	mu              sync.Mutex
	budget          *WarningDiagnosticBudget
	maxCount        int
	notes           bool
	total           uint64
	charge          uint64
	records         []WarningDiagnostic
	sealed          bool
	closed          bool
	expressionCount uint32
	expressions     []uint64
	ordered         *rowWarningHeap
	firstOmitted    warningPosition
}

func NewWarningDiagnosticBatch(maxCount int, notes bool, budget *WarningDiagnosticBudget) *WarningDiagnosticBatch {
	return &WarningDiagnosticBatch{budget: budget, maxCount: maxCount, notes: notes}
}

// AddNote avoids formatting messages once the retention limit is reached.
func (b *WarningDiagnosticBatch) AddNote(code uint16, message func() string) {
	b.add("Note", code, message)
}

func (b *WarningDiagnosticBatch) AddWarning(code uint16, message func() string) {
	b.add("Warning", code, message)
}

// OrderByInsertRow enables ordered retention for a fresh INSERT IGNORE attempt.
func (b *WarningDiagnosticBatch) OrderByInsertRow() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ordered == nil && b.total == 0 {
		b.ordered = &rowWarningHeap{}
	}
}

// AddInsertWarning counts a warning and retains it in source-row order.
// Untagged conditions (row zero) precede the per-row diagnostics.
func (b *WarningDiagnosticBatch) AddInsertWarning(row uint64, rejection bool, code uint16, message func() string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.countWarning()
		b.retainLocked("Warning", 0, code, message, row, rejection)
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
	b.addLocked(level, 0, code, message)
}

func (b *WarningDiagnosticBatch) addLocked(level string, id uint32, code uint16, message func() string) {
	b.countWarning()
	b.retainLocked(level, id, code, message, 0, false)
}

func (b *WarningDiagnosticBatch) countWarning() {
	if b.total != ^uint64(0) {
		b.total++
	}
}

func (b *WarningDiagnosticBatch) retainLocked(level string, id uint32, code uint16, message func() string, row uint64, rejection bool) {
	if b.ordered != nil {
		b.retainByRow(WarningDiagnostic{Level: level, Code: code, ExpressionID: id}, message,
			warningPosition{row: row, rejection: rejection, sequence: b.total})
		return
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

type warningPosition struct {
	row       uint64
	rejection bool
	sequence  uint64
}

func (p warningPosition) before(other warningPosition) bool {
	if p.row != other.row {
		return p.row < other.row
	}
	if p.rejection != other.rejection {
		return !p.rejection
	}
	return p.sequence < other.sequence
}

type rowWarning struct {
	position warningPosition
	record   WarningDiagnostic
}

// The latest retained condition is at the root, so a rejection discovered
// after conversion can displace a later conversion without growing the queue.
type rowWarningHeap []rowWarning

func (h rowWarningHeap) Len() int           { return len(h) }
func (h rowWarningHeap) Less(i, j int) bool { return h[j].position.before(h[i].position) }
func (h rowWarningHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *rowWarningHeap) Push(x any)        { *h = append(*h, x.(rowWarning)) }
func (h *rowWarningHeap) Pop() any {
	last := len(*h) - 1
	entry := (*h)[last]
	(*h)[last] = rowWarning{}
	*h = (*h)[:last]
	return entry
}

func (b *WarningDiagnosticBatch) omitByRow(position warningPosition) {
	if !b.sealed || position.before(b.firstOmitted) {
		b.firstOmitted = position
		b.sealed = true
	}
}

func (b *WarningDiagnosticBatch) retainByRow(record WarningDiagnostic, message func() string, position warningPosition) {
	h := b.ordered
	if b.maxCount <= 0 || (b.sealed && !position.before(b.firstOmitted)) {
		return
	}
	if h.Len() >= b.maxCount && !position.before((*h)[0].position) {
		return
	}
	evict := func() rowWarning {
		removed := heap.Pop(h).(rowWarning)
		size := WarningDiagnosticRecordBytes(removed.record.Message)
		b.budget.Release(size)
		b.charge -= size
		return removed
	}
	if h.Len() >= b.maxCount {
		evict()
	}
	record.Message = BoundWarningMessage(message())
	size := WarningDiagnosticRecordBytes(record.Message)
	for !b.budget.Reserve(size) {
		if h.Len() == 0 || !position.before((*h)[0].position) {
			b.omitByRow(position)
			return
		}
		b.omitByRow(evict().position)
	}
	b.charge += size
	heap.Push(h, rowWarning{position: position, record: record})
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
	return b.appendDiagnosticBatch(total, records, expressions, false)
}

func (b *WarningDiagnosticBatch) appendDiagnosticBatch(total uint64, records []WarningDiagnostic, expressions []uint64, sealed bool) bool {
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
	if seen > total {
		return false
	}
	for _, record := range records {
		if id := record.ExpressionID; id != 0 {
			word := int((id - 1) / 64)
			if word >= len(expressions) || expressions[word]&(1<<((id-1)%64)) == 0 {
				return false
			}
		}
	}
	total -= duplicates
	if ^uint64(0)-b.total < total {
		b.total = ^uint64(0)
	} else {
		b.total += total
	}
	b.growExpressions(len(expressions))
	for i, record := range records {
		if b.ordered == nil && (b.sealed || len(b.records) >= b.maxCount) {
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
		if b.ordered != nil {
			sequence := b.total - min(b.total, uint64(len(records)-i-1))
			b.retainByRow(record, func() string { return record.Message }, warningPosition{sequence: sequence})
			continue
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
	if b.ordered != nil && sealed {
		b.omitByRow(warningPosition{sequence: b.total})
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
	total, records, source, charge, sealed := child.Take()
	if source != b.budget {
		if charge != 0 {
			source.Release(charge)
		}
		b.AppendBatch(total, records)
		return
	}
	b.mu.Lock()
	if b.ordered != nil {
		b.mu.Unlock()
		if charge != 0 {
			source.Release(charge)
		}
		b.appendDiagnosticBatch(total, records, nil, sealed)
		return
	}
	if !b.closed {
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
	b.mu.Lock()
	defer b.mu.Unlock()
	total, records, budget, charge, sealed := b.total, b.records, b.budget, b.charge, b.sealed
	if b.ordered != nil {
		records = make([]WarningDiagnostic, b.ordered.Len())
		for i := len(records) - 1; i >= 0; i-- {
			records[i] = heap.Pop(b.ordered).(rowWarning).record
		}
		b.ordered = nil
	}
	expressions := b.expressions
	b.expressions = nil
	b.total, b.records, b.charge = 0, nil, 0
	b.closed = true
	return total, records, expressions, budget, charge, sealed
}

// CloseForWrites prevents late producers from joining a finished attempt;
// Take still transfers the conditions accumulated before this boundary.
func (b *WarningDiagnosticBatch) CloseForWrites() {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
}

func (b *WarningDiagnosticBatch) Discard() {
	_, _, budget, charge, _ := b.Take()
	if charge != 0 {
		budget.Release(charge)
	}
}
