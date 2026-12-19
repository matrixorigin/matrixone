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

package spillutil

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// PendingSpillCleanup owns only the removal and disk accounting for failed
// JOIN spill deletions. Its zero value is usable by a retained operator.
type PendingSpillCleanup struct {
	files []*message.SpillFile
}

func (p *PendingSpillCleanup) closeFile(file *message.SpillFile) {
	if pending, _ := file.CloseAndReportPending(); pending && p != nil {
		p.files = append(p.files, file)
	}
}

func (p *PendingSpillCleanup) closeWriter(w *BucketWriter) {
	w.Close()
	if !w.created {
		return
	}
	// Close already tried removal. Move only the remaining ownership, not
	// the writer's allocation, cache, or interior pointer into the engine.
	fs, name, disk := w.fileFS, w.Name, w.diskReservation
	p.files = append(p.files, message.NewReopenableSpillFile(
		nil, func() error { return fs.RemoveFile(context.Background(), name) },
		0, 0, func() { disk.Release() },
	))
	w.created = false
	w.fileFS = nil
	w.diskReservation = nil
}

func (p *PendingSpillCleanup) retry() {
	keep := p.files[:0]
	for _, f := range p.files {
		if pending, _ := f.CloseAndReportPending(); pending {
			keep = append(keep, f)
		}
	}
	clear(p.files[len(keep):])
	p.files = keep
	if len(keep) == 0 {
		p.files = nil
	}
}

// CleanupPayload closes a payload rejected before an engine can take ownership.
func (p *PendingSpillCleanup) CleanupPayload(payload message.SpillBuildPayload) {
	_ = payload.Close()
	for _, f := range payload.Files {
		if f != nil {
			p.files = append(p.files, f)
		}
	}
}

// CleanupEngine retries previous deletions and releases the active engine.
// Failures from the active engine move to the operator for its next teardown,
// not another immediate retry in the same teardown.
func (p *PendingSpillCleanup) CleanupEngine(proc *process.Process, engine **SpillEngine) {
	p.retry()
	if *engine == nil {
		return
	}
	e := *engine
	e.Cleanup(proc)
	p.files = append(p.files, e.cleanup.files...)
	e.cleanup.files = nil
	*engine = nil
}
