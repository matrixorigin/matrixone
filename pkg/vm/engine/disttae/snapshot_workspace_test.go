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

package disttae

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/stretchr/testify/require"
)

// A source snapshot may be opened by a clone worker while another worker
// spills mutable rows and releases the shared transaction's extra quota.
func TestCloneSnapshotWorkspaceDuringQuotaRelease(t *testing.T) {
	colexec.NewServer("")
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	issue25590InitDumpableFixture(t, txn)
	t.Cleanup(func() {
		for i := range txn.writes {
			txn.releaseWorkspaceEntryBatchLocked(i)
		}
		txn.closeWorkspaceAllocation()
	})
	txn.writeWorkspaceThreshold = 1
	txn.engine.config.writeWorkspaceThreshold = 1
	txn.engine.config.extraWorkspaceThreshold = 1 << 20
	quota := rscthrottler.NewMemThrottler("snapshot-workspace", 1, rscthrottler.WithConstLimit(1<<20))
	txn.engine.config.memThrottler = quota
	available := quota.Available()
	ctx := defines.AttachAccountId(t.Context(), 1)
	issue25590AppendInsertEntry(t, txn, 1, 2)
	require.NoError(t, txn.dumpBatch(ctx, 0))
	require.Positive(t, txn.extraWriteWorkspaceThreshold)
	control := txn.CloneSnapshotWS().(*Transaction)
	require.Equal(t, txn.writeWorkspaceThreshold, control.writeWorkspaceThreshold)
	require.True(t, control.readOnly.Load())
	control.closeWorkspaceAllocation()

	// The next dump must persist instead of obtaining more quota. Start the
	// snapshot at the storage boundary while dumpBatch still owns txn.Lock.
	issue25590AppendInsertEntry(t, txn, 3, 4)
	txn.engine.config.extraWorkspaceThreshold = 0
	fs := issue25590SwapProcSharedFS(t, txn)
	ready := make(chan struct{})
	result := make(chan *Transaction, 1)
	var once sync.Once
	started, joined := false, false
	defer func() {
		if started && !joined {
			(<-result).closeWorkspaceAllocation()
		}
	}()
	fs.writeHook = func(_ context.Context) error {
		once.Do(func() {
			started = true
			go func() {
				close(ready)
				result <- txn.CloneSnapshotWS().(*Transaction)
			}()
			<-ready
		})
		return nil
	}
	require.NoError(t, txn.dumpBatch(ctx, 0))
	require.True(t, started, "the dump must reach storage before the snapshot is opened")
	cloned := <-result
	joined = true
	defer cloned.closeWorkspaceAllocation()
	require.True(t, cloned.readOnly.Load())
	require.Equal(t, txn.engine.config.writeWorkspaceThreshold, cloned.writeWorkspaceThreshold)
	require.Equal(t, txn.commitWorkspaceThreshold, cloned.commitWorkspaceThreshold)
	require.Zero(t, txn.extraWriteWorkspaceThreshold)
	require.Equal(t, available, quota.Available())
	require.NoError(t, txn.checkWorkspaceAccountingLocked())
}
