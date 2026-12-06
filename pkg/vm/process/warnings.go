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
	Level   string `json:"level"`
	Code    uint16 `json:"code"`
	Message string `json:"message"`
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
	mu       sync.Mutex
	budget   *WarningDiagnosticBudget
	maxCount int
	notes    bool
	total    uint64
	charge   uint64
	records  []WarningDiagnostic
	sealed   bool
	closed   bool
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

func (b *WarningDiagnosticBatch) add(level string, code uint16, message func() string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || (level == "Note" && !b.notes) {
		return
	}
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
	b.records = append(b.records, WarningDiagnostic{Level: level, Code: code, Message: msg})
}

// AppendBatch retains a bounded prefix while counting all remote conditions.
// The caller must verify that records is a prefix of total conditions.
func (b *WarningDiagnosticBatch) AppendBatch(total uint64, records []WarningDiagnostic) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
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
		msg := BoundWarningMessage(record.Message)
		charge := WarningDiagnosticRecordBytes(msg)
		if !b.budget.Reserve(charge) {
			b.sealed = true
			break
		}
		b.charge += charge
		b.records = append(b.records, WarningDiagnostic{Level: record.Level, Code: record.Code, Message: msg})
	}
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
	b.mu.Lock()
	defer b.mu.Unlock()
	total, records, budget, charge, sealed := b.total, b.records, b.budget, b.charge, b.sealed
	b.total, b.records, b.charge = 0, nil, 0
	b.closed = true
	return total, records, budget, charge, sealed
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
