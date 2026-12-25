// Copyright 2024 Matrix Origin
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

package gc

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

// createMockCheckpointEntry creates a mock checkpoint entry for testing
func createMockCheckpointEntry(start, end int64) *checkpoint.CheckpointEntry {
	entry := checkpoint.NewCheckpointEntry(
		"test-sid",
		types.BuildTS(start, 0),
		types.BuildTS(end, 0),
		checkpoint.ET_Incremental,
		checkpoint.WithStateEntryOption(checkpoint.ST_Finished),
	)
	return entry
}

// createTestCheckpointCleaner creates a minimal checkpointCleaner for testing
func createTestCheckpointCleaner(t *testing.T) *checkpointCleaner {
	ctx := context.Background()
	dir := InitTestEnv(ModuleName, t.Name())
	t.Cleanup(func() {
		RemoveDefaultTestPath(ModuleName, t.Name())
	})

	fs, err := fileservice.NewFileService(
		ctx,
		fileservice.Config{
			Name:    "test-fs",
			Backend: "DISK",
			DataDir: dir,
			Cache:   fileservice.DisabledCacheConfig,
		},
		nil,
	)
	require.NoError(t, err)

	cleaner := &checkpointCleaner{
		ctx: ctx,
		sid: "test-sid",
		fs:  fs,
		mp:  mpool.MustNewZeroNoFixed(),
	}
	cleaner.deleter = NewDeleter(fs)
	cleaner.checker.extras = make(map[string]func(item any) bool)
	cleaner.mutation.metaFiles = make(map[string]ioutil.TSRangeFile)
	cleaner.mutation.snapshotMeta = logtail.NewSnapshotMeta()

	t.Cleanup(func() {
		fs.Close(ctx)
		mpool.DeleteMPool(cleaner.mp)
	})
	return cleaner
}

// TestBackupProtectionBasicOperations tests basic backup protection operations
func TestBackupProtectionBasicOperations(t *testing.T) {
	cleaner := createTestCheckpointCleaner(t)

	for _, marker := range []types.TS{types.BuildTS(100, 0), types.BuildTS(200, 0)} {
		require.NoError(t, cleaner.SetBackupProtection(marker))
		ts, lastUpdate, active := cleaner.GetBackupProtection()
		require.True(t, active)
		require.True(t, ts.Equal(&marker))
		require.False(t, lastUpdate.IsZero())
	}
	cleaner.RemoveBackupProtection()
	ts, _, isActive := cleaner.GetBackupProtection()
	require.False(t, isActive)
	require.True(t, ts.IsEmpty())
}

// The high-water filter cuts the sorted checkpoint list at an inclusive
// boundary. The backup lease predicate is checked separately by the cleaner.
func TestFilterCheckpointsHighWater(t *testing.T) {
	c := new(checkpointCleaner)
	entries := []*checkpoint.CheckpointEntry{
		createMockCheckpointEntry(0, 50),
		createMockCheckpointEntry(50, 100),
		createMockCheckpointEntry(100, 150),
	}
	for _, tc := range []struct {
		end   int64
		count int
	}{{49, 0}, {99, 1}, {100, 2}, {150, 3}} {
		watermark := types.BuildTS(tc.end, 0)
		got, err := c.filterCheckpoints(&watermark, entries)
		require.NoError(t, err)
		require.Equal(t, entries[:tc.count], got)
	}
}

// TestBackupProtectionExpiration tests backup protection expiration
func TestBackupProtectionExpiration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := new(checkpointCleaner)
		a, b := types.Uuid{1}, types.Uuid{2}
		require.NoError(t, c.RegisterBackupLease(a))
		// Both leases can have exactly the same marker.
		require.NoError(t, c.RegisterBackupLease(b))
		marker, _, _ := c.GetBackupProtection()
		time.Sleep(15 * time.Minute)
		require.NoError(t, c.RenewBackupLease(b))
		time.Sleep(6 * time.Minute)
		require.Error(t, c.RenewBackupLease(a))
		snap := c.backupProtection.snapshot()
		require.Equal(t, []types.TS{marker}, snap.points)
		require.Error(t, c.RenewBackupLease(a))
		require.NoError(t, c.RenewBackupLease(b))
		c.RemoveBackupLease(a)
		time.Sleep(backupLeaseTTL + time.Second)
		_, _, active := c.GetBackupProtection()
		require.False(t, active)
		require.Empty(t, c.backupProtection.byOwner)
	})
}

func TestBackupProtectionLeaseSnapshot(t *testing.T) {
	c := createTestCheckpointCleaner(t)
	a, b := types.Uuid{1}, types.Uuid{2}
	first, second := types.BuildTS(100, 0), types.BuildTS(200, 0)
	require.NoError(t, c.setBackupProtection(a, first))
	require.NoError(t, c.setBackupProtection(b, second))
	require.NoError(t, c.RegisterBackupLease(a))
	require.NoError(t, c.RenewBackupLease(a))
	// Legacy commands and repeated removal must leave named leases untouched.
	require.NoError(t, c.SetBackupProtection(types.BuildTS(1, 0)))
	require.NoError(t, c.SetBackupProtection(types.BuildTS(2, 0)))
	c.RemoveBackupProtection()
	c.RemoveBackupProtection()
	live, err := c.GetSnapshots()
	require.NoError(t, err)
	require.ElementsMatch(t, []types.TS{first, second}, live.ToTsList())
	func() {
		c.StartMutationTask("gc-process")
		defer c.StopMutationTask()
		require.True(t, moerr.IsMoErrCode(c.RegisterBackupLease(types.Uuid{3}), moerr.ErrGCIsRunning))
		c.RemoveBackupLease(b)
		c.RemoveBackupLease(b)
		require.Error(t, c.RenewBackupLease(b))
		frozen, err := c.GetSnapshotsLocked()
		require.NoError(t, err)
		require.ElementsMatch(t, []types.TS{first, second}, frozen.ToTsList())
		require.False(t, c.checkBackupProtection(createMockCheckpointEntry(0, second.Physical())))
	}()
	live, err = c.GetSnapshots()
	require.NoError(t, err)
	require.Equal(t, []types.TS{first}, live.ToTsList())
	c.RemoveBackupLease(a)
	require.Error(t, c.RenewBackupLease(a))
	_, _, active := c.GetBackupProtection()
	require.False(t, active)
}

func TestBackupProtectionConcurrentAccess(t *testing.T) {
	c := new(checkpointCleaner)
	owners := []types.Uuid{{1}, {2}, {3}, {4}}
	for _, owner := range owners {
		require.NoError(t, c.RegisterBackupLease(owner))
	}
	var wg sync.WaitGroup
	for i, owner := range owners {
		wg.Go(func() {
			if i%2 == 0 {
				c.RemoveBackupLease(owner)
			} else if err := c.RenewBackupLease(owner); err != nil {
				t.Errorf("renew %v: %v", owner, err)
			}
		})
	}
	wg.Wait()
	for i, owner := range owners {
		err := c.RenewBackupLease(owner)
		if i%2 == 0 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
}

// TestBackupProtectionCheckpointEdgeCases tests edge cases for checkpoint protection
func TestBackupProtectionCheckpointEdgeCases(t *testing.T) {
	cleaner := createTestCheckpointCleaner(t)

	protectedTS := types.BuildTS(100, 0)
	require.NoError(t, cleaner.SetBackupProtection(protectedTS))

	cleaner.StartMutationTask("gc-process")
	defer cleaner.StopMutationTask()

	// Test with empty checkpoint (should not panic)
	emptyCkp := &checkpoint.CheckpointEntry{}
	// Empty checkpoint should be allowed (return true means can GC)
	require.True(t, cleaner.checkBackupProtection(emptyCkp))

	// Test with non-checkpoint item (should allow GC)
	require.True(t, cleaner.checkBackupProtection("not-a-checkpoint"))

	// Test with checkpoint exactly at protected TS
	exactCkp := createMockCheckpointEntry(50, 100)            // end == protectedTS
	require.False(t, cleaner.checkBackupProtection(exactCkp)) // Should be protected

	// Test with checkpoint just before protected TS
	beforeCkp := createMockCheckpointEntry(50, 99)             // end < protectedTS
	require.False(t, cleaner.checkBackupProtection(beforeCkp)) // Should be protected

	// Test with checkpoint just after protected TS
	afterCkp := createMockCheckpointEntry(100, 101)          // end > protectedTS
	require.True(t, cleaner.checkBackupProtection(afterCkp)) // Should NOT be protected
}

// TestBackupProtectionNoProtectionActive tests behavior when no protection is active
func TestBackupProtectionNoProtectionActive(t *testing.T) {
	cleaner := createTestCheckpointCleaner(t)

	// Don't set protection
	cleaner.StartMutationTask("gc-process")
	defer cleaner.StopMutationTask()

	// All checkpoints should be allowed to GC
	ckp1 := createMockCheckpointEntry(0, 50)
	ckp2 := createMockCheckpointEntry(50, 100)
	ckp3 := createMockCheckpointEntry(100, 150)

	require.True(t, cleaner.checkBackupProtection(ckp1))
	require.True(t, cleaner.checkBackupProtection(ckp2))
	require.True(t, cleaner.checkBackupProtection(ckp3))
}

type pausedBackupDeleteFS struct {
	fileservice.FileService
	started, release chan struct{}
}

func (fs *pausedBackupDeleteFS) Delete(ctx context.Context, paths ...string) error {
	close(fs.started)
	<-fs.release
	return fs.FileService.Delete(ctx, paths...)
}

func TestBackupProtectionMutationBarrier(t *testing.T) {
	c := createTestCheckpointCleaner(t)
	c.syncProtection = NewSyncProtectionManager()
	c.options.gcEnabled.Store(true)
	ts := types.BuildTS(100, 0)
	fs := &pausedBackupDeleteFS{c.fs, make(chan struct{}), make(chan struct{})}
	for _, name := range []string{"live", "dropped"} {
		require.NoError(t, fs.Write(t.Context(), fileservice.IOVector{FilePath: name, Entries: []fileservice.IOEntry{{Size: 1, Data: []byte("x")}}}))
	}
	// Pause the old deletion plan after selection but before the file disappears.
	done := make(chan error, 1)
	go func() {
		c.StartMutationTask("gc-process")
		err := NewDeleter(fs).DeleteMany(t.Context(), c.TaskNameLocked(), []string{"dropped"})
		c.StopMutationTask()
		done <- err
	}()
	<-fs.started
	err := c.SetBackupProtection(ts)
	_, _, active := c.GetBackupProtection()
	close(fs.release)
	require.NoError(t, <-done)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrGCIsRunning), "%v", err)
	require.False(t, active)
	_, err = fs.StatFile(t.Context(), "dropped")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
	_, err = fs.StatFile(t.Context(), "live")
	require.NoError(t, err)

	// Retry after the old plan drains. The next GC must see the lease.
	require.NoError(t, c.SetBackupProtection(ts))
	require.NoError(t, c.Process(t.Context(), nil))
	got, active := c.getBackupProtectionSnapshot()
	require.True(t, active)
	require.Equal(t, ts, got)

	c.StartMutationTask("gc-process")
	err = c.SetBackupProtection(types.BuildTS(200, 0))
	c.StopMutationTask()
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrGCIsRunning), "%v", err)
	got, _, active = c.GetBackupProtection()
	require.True(t, active)
	require.Equal(t, ts, got)
	c.RemoveBackupProtection()
	_, _, active = c.GetBackupProtection()
	require.False(t, active)
}
