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
	"context"
	"maps"
	"slices"
	"sync"
)

// SequenceState belongs to the process base shared by local pipelines.
// A multi-statement COM_QUERY reuses it across statements. Its zero
// value is usable, including by background processes.
type SequenceState struct {
	mu      sync.RWMutex
	current map[uint64]string
	added   map[uint64]string
	ddl     []SequenceDDL
	last    string

	// A metadata read/modify/write may block in SQL, so it cannot hold mu.
	// The gate serializes those operations within the shared transaction and
	// lets a canceled sibling stop waiting independently of the holder.
	gateOnce sync.Once
	gate     chan struct{}
}

// Sequence returns the state shared by this process and its local children.
func (proc *Process) Sequence() *SequenceState {
	return &proc.Base.sequence
}

// InitSeq snapshots session values for a new request.
func (proc *Process) InitSeq(current map[uint64]string, last string) {
	s := proc.Sequence()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current = maps.Clone(current)
	s.added = nil
	s.ddl = nil
	s.last = last
}

// SequenceCheckpoint is the state at the start of one statement. The
// session snapshot in current stays immutable during a statement, so
// only changes from earlier statements in the request need to be copied.
type SequenceCheckpoint struct {
	added map[uint64]string
	ddl   []SequenceDDL
	last  string
}

func (s *SequenceState) Checkpoint() SequenceCheckpoint {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return SequenceCheckpoint{added: maps.Clone(s.added), ddl: slices.Clone(s.ddl), last: s.last}
}

// Restore runs after the failed attempt's workers have stopped. Keep the
// checkpoint independent of future writes in case the statement retries again.
func (s *SequenceState) Restore(checkpoint SequenceCheckpoint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.added = maps.Clone(checkpoint.added)
	s.ddl = slices.Clone(checkpoint.ddl)
	s.last = checkpoint.last
}

// AcquireSequence serializes a complete sequence operation among sibling
// pipelines. The caller must release the returned permit exactly once.
func (proc *Process) AcquireSequence(ctx context.Context) (func(), error) {
	if proc.holdsSequenceGate {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return func() {}, nil
	}
	s := proc.Sequence()
	if ctx == nil {
		ctx = context.Background()
	}
	s.gateOnce.Do(func() {
		s.gate = make(chan struct{}, 1)
		s.gate <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.gate:
	}
	if err := ctx.Err(); err != nil {
		s.gate <- struct{}{}
		return nil, err
	}
	return func() { s.gate <- struct{}{} }, nil
}

func (s *SequenceState) RecordValue(tableID uint64, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.added == nil {
		s.added = make(map[uint64]string)
	}
	s.added[tableID] = value
}

// Value prefers the latest value in this request over the session baseline.
func (s *SequenceState) Value(tableID uint64) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if value, ok := s.added[tableID]; ok {
		return value, true
	}
	value, ok := s.current[tableID]
	return value, ok
}

func (s *SequenceState) SetLastValue(value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.last = value
}

func (s *SequenceState) LastValue() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.last
}

// SequenceDDL identifies the relation retired on commit and its replacement
// retired on rollback. DROP has no replacement.
type SequenceDDL struct {
	OldID, NewID uint64
}

func (s *SequenceState) RecordDDL(oldID, newID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ddl = append(s.ddl, SequenceDDL{oldID, newID})
}

// TakeDDL transfers successful statement changes to the enclosing transaction.
func (s *SequenceState) TakeDDL() []SequenceDDL {
	s.mu.Lock()
	defer s.mu.Unlock()
	changes := s.ddl
	s.ddl = nil
	return changes
}

func (s *SequenceState) AddedValues() map[uint64]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.added)
}

// Forget prevents a later statement in the same COM_QUERY from publishing
// a value for a relation that no longer exists.
func (s *SequenceState) Forget(tableID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.current, tableID)
	delete(s.added, tableID)
}

// WithSequenceGate keeps sibling pipelines from changing the sequence state
// between a row's writes and reads. Only the synchronous callback may use
// child. Its own children still acquire the gate normally.
func (proc *Process) WithSequenceGate(eval func(child *Process) error) error {
	release, err := proc.AcquireSequence(proc.Ctx)
	if err != nil {
		return err
	}
	defer release()
	child := proc.NewNoContextChildProc(0)
	child.Ctx, child.Cancel = proc.Ctx, proc.Cancel
	child.holdsSequenceGate = true
	return eval(child)
}
