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

package compile

import (
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func (c *Compile) needsWriteWarnings() bool {
	if c == nil || c.proc == nil {
		return false
	}
	switch c.stmt.(type) {
	case *tree.Insert, *tree.Replace, *tree.Update, *tree.Load, *tree.CreateTable, *tree.AlterTable:
	default:
		return false
	}
	if load, ok := c.stmt.(*tree.Load); ok && load.Local {
		return true
	}
	if profile := c.proc.GetStmtProfile(); profile != nil && profile.GetStatementIgnore() {
		return true
	}
	mode := process.ResolveSQLMode(c.proc)
	return mode != "" && (mode == process.EmptySqlModeSentinel || !process.IsStrictMode(mode))
}

func (c *Compile) ensureWarningBatch() *process.WarningDiagnosticBatch {
	batch := c.warningBatch.Load()
	if batch != nil {
		return batch
	}
	c.warningMu.Lock()
	batch = c.warningBatch.Load()
	proc, generation, closed := c.proc, c.warningGeneration, c.warningClosed
	c.warningMu.Unlock()
	if batch != nil || proc == nil || closed {
		return batch
	}
	var sink process.WarningDiagnosticSink
	if parent := proc.GetWarningDiagnosticBatch(); parent != nil {
		sink = parent
	} else {
		sink, _ = proc.GetSession().(process.WarningDiagnosticSink)
	}
	if sink == nil {
		return nil
	}
	candidate := sink.NewWarningDiagnosticBatch()
	if candidate == nil {
		return nil
	}
	// A prepared Compile can be closed while the frontend session lock is held.
	// Do not hold warningMu while requesting a batch from that session.
	c.warningMu.Lock()
	if c.warningGeneration != generation || c.warningClosed {
		c.warningMu.Unlock()
		candidate.Discard()
		return nil
	}
	batch = c.warningBatch.Load()
	if batch == nil {
		batch = candidate
		c.warningDestination = sink
		c.warningBatch.Store(batch)
	} else {
		candidate.Discard()
	}
	c.warningMu.Unlock()
	return batch
}

func (c *Compile) addNote(code uint16, message func() string) {
	if batch := c.ensureWarningBatch(); batch != nil {
		batch.AddNote(code, message)
	}
}

// Bind each scope to the immutable attempt batch before any pipeline starts.
func (c *Compile) bindWarningBatch(batch *process.WarningDiagnosticBatch) {
	if batch == nil {
		return
	}
	if c.warningBindings == nil {
		c.warningBindings = make(map[*process.Process]*process.WarningDiagnosticBatch)
	}
	bind := func(proc *process.Process) {
		if proc == nil {
			return
		}
		if _, exists := c.warningBindings[proc]; !exists {
			c.warningBindings[proc] = proc.GetWarningDiagnosticBatch()
		}
		proc.SetWarningDiagnosticBatch(batch)
	}
	bind(c.proc)
	seen := make(map[*Scope]bool)
	var visit func(*Scope)
	visit = func(scope *Scope) {
		if scope == nil || seen[scope] {
			return
		}
		seen[scope] = true
		bind(scope.Proc)
		for _, child := range scope.PreScopes {
			visit(child)
		}
	}
	for _, scope := range c.scopes {
		visit(scope)
	}
}

func (c *Compile) restoreWarningBindings() {
	for proc, previous := range c.warningBindings {
		proc.SetWarningDiagnosticBatch(previous)
	}
	clear(c.warningBindings)
}

func (c *Compile) finishWarnings(publish bool) {
	c.warningMu.Lock()
	c.warningGeneration++
	c.warningClosed = true
	batch := c.warningBatch.Swap(nil)
	sink := c.warningDestination
	c.warningDestination = nil
	if batch != nil {
		batch.CloseForWrites()
	}
	c.warningMu.Unlock()
	if batch == nil {
		return
	}
	if publish && sink != nil {
		sink.PublishWarningDiagnosticBatch(batch)
		return
	}
	batch.Discard()
}
