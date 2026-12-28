// Copyright 2022 Matrix Origin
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

package disttae

import (
	"context"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"slices"
	"strings"
)

// A marker belongs to one workspace. Do not reuse offsets across compaction,
// spill or DDL. These paths need their own undo state before they can safely
// participate in partial rollback.
type workspaceSavepoint struct {
	name                       string
	statement, writes, pkCount int
	invalid                    bool
}

func (txn *Transaction) findSavepointLocked(name string) int {
	return slices.IndexFunc(txn.savepoints, func(s workspaceSavepoint) bool { return strings.EqualFold(name, s.name) })
}

func (txn *Transaction) HasSavepoints() bool {
	txn.Lock()
	defer txn.Unlock()
	return len(txn.savepoints) > 0
}

func (txn *Transaction) CreateSavepoint(name string) {
	txn.Lock()
	defer txn.Unlock()
	if i := txn.findSavepointLocked(name); i >= 0 {
		txn.savepoints = slices.Delete(txn.savepoints, i, i+1)
	}
	txn.savepoints = append(txn.savepoints, workspaceSavepoint{name: strings.Clone(name), statement: txn.statementID, writes: len(txn.writes), pkCount: txn.pkCount, invalid: len(txn.batchSelectList) > 0})
}

func (txn *Transaction) ReleaseSavepoint(name string) bool {
	txn.Lock()
	defer txn.Unlock()
	i := txn.findSavepointLocked(name)
	if i < 0 {
		return false
	}
	txn.savepoints = slices.Delete(txn.savepoints, i, i+1)
	return true
}

func (txn *Transaction) savepointTarget(ctx context.Context, name string) (workspaceSavepoint, int, bool, error) {
	txn.Lock()
	defer txn.Unlock()
	i := txn.findSavepointLocked(name)
	if i < 0 {
		return workspaceSavepoint{}, 0, false, nil
	}
	m := txn.savepoints[i]
	count := txn.statementID - m.statement
	if m.invalid || txn.GetHaveDDL() || txn.hasS3Op.Load() || txn.compactionErr != nil ||
		len(txn.batchSelectList) > 0 || txn.deletedBlocks.size() > 0 || count < 0 || len(txn.offsets) != txn.statementID ||
		m.writes > len(txn.writes) || (count > 0 && txn.offsets[m.statement] != m.writes) {
		return m, 0, true, moerr.NewNotSupported(ctx, "savepoint rollback across rewritten workspace entries")
	}
	for _, entry := range txn.writes[m.writes:] {
		// A delete of persisted rows appends a tombstone batch. The
		// offset rollback drops it just like an insert. Deletes rewriting
		// earlier batches are still rejected by the marker checks above.
		if (entry.typ != INSERT && !(entry.typ == DELETE && entry.bat != nil)) || entry.fileName != "" {
			return m, 0, true, moerr.NewNotSupported(ctx, "savepoint rollback requires in-memory inserts or tombstones")
		}
	}
	return m, count, true, nil
}

// RollbackToSavepoint returns whether a marker was found and whether an
// error requires the caller to abort the whole transaction. The session
// serializes statements, and RollbackLastStatement acquires its own locks.
func (txn *Transaction) RollbackToSavepoint(ctx context.Context, name string) (bool, bool, error) {
	m, count, found, err := txn.savepointTarget(ctx, name)
	if err != nil || !found {
		// Preflight did not undo any writes. Keep the transaction open for
		// explicit rollback, but never let a later commit publish them.
		if found && err != nil {
			txn.savepointRollbackFailed.Store(true)
		}
		return found, false, err
	}
	for j := 0; j < count; j++ {
		if err := txn.RollbackLastStatement(ctx); err != nil {
			return true, true, err
		}
	}
	txn.Lock()
	defer txn.Unlock()
	if len(txn.writes) != m.writes || txn.statementID != m.statement {
		return true, true, moerr.NewInternalError(ctx, "invalid workspace savepoint boundary")
	}
	txn.snapshotWriteOffset.Store(int64(m.writes))
	txn.pkCount = m.pkCount
	txn.savepoints = slices.Delete(txn.savepoints, txn.findSavepointLocked(name)+1, len(txn.savepoints))
	return true, false, nil
}
