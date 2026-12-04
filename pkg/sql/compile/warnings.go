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

import "github.com/matrixorigin/matrixone/pkg/vm/process"

func (c *Compile) addNote(code uint16, message func() string) {
	batch := c.warningBatch.Load()
	if batch == nil {
		if c.proc == nil {
			return
		}
		sink, ok := c.proc.GetSession().(process.WarningDiagnosticSink)
		if !ok {
			return
		}
		candidate := sink.NewWarningDiagnosticBatch()
		if candidate == nil {
			return
		}
		// Do not hold warningMu while acquiring the frontend session lock:
		// closing a prepared statement can release this compile under that lock.
		c.warningMu.Lock()
		batch = c.warningBatch.Load()
		if batch == nil {
			batch = candidate
			c.warningBatch.Store(batch)
		} else {
			candidate.Discard()
		}
		batch.AddNote(code, message)
		c.warningMu.Unlock()
		return
	}
	c.warningMu.Lock()
	defer c.warningMu.Unlock()
	if batch = c.warningBatch.Load(); batch != nil {
		batch.AddNote(code, message)
	}
}

func (c *Compile) finishWarnings(publish bool) {
	if c.warningBatch.Load() == nil {
		return
	}
	c.warningMu.Lock()
	batch := c.warningBatch.Swap(nil)
	c.warningMu.Unlock()
	if batch == nil {
		return
	}
	if publish && c.proc != nil {
		if sink, ok := c.proc.GetSession().(process.WarningDiagnosticSink); ok {
			sink.PublishWarningDiagnosticBatch(batch)
			return
		}
	}
	batch.Discard()
}
