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

package morpc

import (
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// These are local wall-clock stages, not proof of CPU or network causality.
// No SQL, payload, credentials, or error text is retained. The tiny lock is
// never held across factory/socket I/O, backend locks, or logging.
type backendCreateStage uint8

const (
	createQueued backendCreateStage = iota
	createInitialize
	createCloseConnection
	createConnect
	createRetryBackoff
	createReadLoop
	createWriteLoop
	createFinalize
	createComplete
)

var createStageNames = [...]string{
	"queue", "initialize", "close_connection", "connect", "retry_backoff",
	"read_loop", "write_loop", "finalize", "complete",
}

var backendCreateSequence atomic.Uint64

type backendCreateDiagnostics struct {
	mu        sync.Mutex
	id        uint64
	changed   time.Time
	stage     backendCreateStage
	durations [createComplete]time.Duration
	attempts  uint32
}

func newBackendCreateDiagnostics(now time.Time) *backendCreateDiagnostics {
	return &backendCreateDiagnostics{id: backendCreateSequence.Add(1), changed: now}
}

func (d *backendCreateDiagnostics) enter(stage backendCreateStage) {
	if d != nil {
		d.enterAt(stage, time.Now())
	}
}

func (d *backendCreateDiagnostics) enterAt(stage backendCreateStage, now time.Time) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stage == createComplete {
		return
	} // reconnects are not new factory work
	if now.Before(d.changed) {
		now = d.changed // another recorder acquired the lock first
	}
	d.durations[d.stage] += now.Sub(d.changed)
	d.changed, d.stage = now, stage
	if stage == createConnect {
		d.attempts++
	}
}

func (d *backendCreateDiagnostics) fields(now time.Time) []zap.Field {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	id, stage, attempts := d.id, d.stage, d.attempts
	durations := d.durations
	current := time.Duration(0)
	if stage != createComplete {
		current = now.Sub(d.changed)
		if current < 0 {
			current = 0
		} // snapshot raced a later transition
		durations[stage] += current
	}
	d.mu.Unlock()
	fields := []zap.Field{zap.Uint64("create_id", id), zap.String("create_stage", createStageNames[stage]),
		zap.Duration("stage_elapsed", current), zap.Uint32("connect_attempts", attempts)}
	var total time.Duration
	for i, duration := range durations {
		total += duration
		fields = append(fields, zap.Duration("create_"+createStageNames[i]+"_elapsed", duration))
	}
	return append(fields, zap.Duration("create_total_elapsed", total))
}

func withBackendCreateDiagnostics(d *backendCreateDiagnostics) BackendOption {
	return func(rb *remoteBackend) { rb.createDiagnostics = d }
}
