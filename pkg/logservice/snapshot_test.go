// Copyright 2021 - 2022 Matrix Origin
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

package logservice

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/lni/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnapshotItemValid(t *testing.T) {
	si := &snapshotItem{
		fs:    vfs.NewStrictMem(),
		index: 100,
		dir:   "/tmp/exported",
	}
	err := si.fs.MkdirAll(si.dir, defaultExportedDirMode)
	assert.NoError(t, err)

	_, err = si.fs.Create(si.dir + "/snapshot.metadata")
	assert.NoError(t, err)
	_, err = si.fs.Create(si.dir + "/snapshot-0000000000000064.gbsnap")
	assert.NoError(t, err)

	v, err := si.Valid()
	assert.Equal(t, true, v)
	assert.NoError(t, err)
}

func TestSnapshotItemInValid(t *testing.T) {
	si := &snapshotItem{
		fs:    vfs.NewStrictMem(),
		index: 100,
		dir:   "/tmp/exported",
	}
	err := si.fs.MkdirAll(si.dir, defaultExportedDirMode)
	assert.NoError(t, err)

	_, err = si.fs.Create(si.dir + "/snapshot.m")
	assert.NoError(t, err)
	_, err = si.fs.Create(si.dir + "/snapshot-0000000000000064.gbsnap")
	assert.NoError(t, err)

	v, err := si.Valid()
	assert.Equal(t, false, v)
	assert.Error(t, err)
}

func testPrepareSnapshot(
	t *testing.T, mgr *snapshotManager, nid nodeID, index snapshotIndex,
) {
	metadataFile := "/snapshot.metadata"
	err := mgr.cfg.FS.MkdirAll(mgr.snapshotPath(nid, index), defaultExportedDirMode)
	assert.NoError(t, err)
	f, err := mgr.cfg.FS.Create(mgr.snapshotPath(nid, index) + metadataFile)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	f, err = mgr.cfg.FS.Create(
		fmt.Sprintf("%s/snapshot-%016X.gbsnap", mgr.snapshotPath(nid, index), index))
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

func TestInitSnapshotMgr(t *testing.T) {
	var (
		shardID   uint64 = 1
		replicaID uint64 = 1
	)
	cfg := &Config{
		FS:                vfs.NewStrictMem(),
		SnapshotExportDir: "/tmp/exported",
	}
	mgr := newSnapshotManager(cfg)
	err := mgr.cfg.FS.MkdirAll(mgr.exportPath(shardID, replicaID), defaultExportedDirMode)
	assert.NoError(t, err)

	nid := nodeID{shardID: shardID, replicaID: replicaID}
	indexes := []snapshotIndex{
		snapshotIndex(310),
		snapshotIndex(1324),
		snapshotIndex(1211),
		snapshotIndex(1203),
	}
	for _, index := range indexes {
		testPrepareSnapshot(t, mgr, nid, index)
	}
	// add a bad dir
	err = mgr.cfg.FS.MkdirAll(mgr.exportPath(shardID, replicaID)+"/bad-dir", defaultExportedDirMode)
	assert.NoError(t, err)

	err = mgr.Init(shardID, replicaID)
	assert.NoError(t, err)
	assert.Equal(t, 4, mgr.Count(shardID, replicaID))
	assert.Equal(t, mgr.snapshots[nid].items[0].index, snapshotIndex(310))
	assert.Equal(t, mgr.snapshots[nid].items[1].index, snapshotIndex(1203))
	assert.Equal(t, mgr.snapshots[nid].items[2].index, snapshotIndex(1211))
	assert.Equal(t, mgr.snapshots[nid].items[3].index, snapshotIndex(1324))
}

func TestSnapshotManagerFreshDisk(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(2)
	mgr := newSnapshotManager(&Config{
		FS:                vfs.Default,
		SnapshotExportDir: t.TempDir(),
	})

	// A new replica has no export directory yet. Startup must create it.
	require.NoError(t, mgr.Init(shardID, replicaID))
	require.Zero(t, mgr.Count(shardID, replicaID))
	_, err := mgr.cfg.FS.Stat(mgr.exportPath(shardID, replicaID))
	require.NoError(t, err)

	// A complete snapshot without an interruption marker must survive startup.
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	testPrepareSnapshot(t, mgr, nid, 100)
	require.NoError(t, mgr.ReconcileInterruptedExport(shardID, replicaID))
	require.NoError(t, mgr.Init(shardID, replicaID))
	require.Equal(t, 1, mgr.Count(shardID, replicaID))
}

func TestReconcileInterruptedExport(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(2)
	mgr := newSnapshotManager(&Config{
		FS:                vfs.NewStrictMem(),
		SnapshotExportDir: "/tmp/exported",
	})
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	good := snapshotIndex(100)
	interrupted := snapshotIndex(200)
	testPrepareSnapshot(t, mgr, nid, good)
	testPrepareSnapshot(t, mgr, nid, interrupted)
	flag := mgr.cfg.FS.PathJoin(mgr.snapshotPath(nid, interrupted), "dragonboat.snapshot.message")
	f, err := mgr.cfg.FS.Create(flag)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// A crash may leave a partially written temporary export. Startup owns
	// cleanup before this replica is allowed to export again.
	temporary := mgr.snapshotPath(nid, snapshotIndex(300)) + "-2.generating"
	require.NoError(t, mgr.cfg.FS.MkdirAll(temporary, defaultExportedDirMode))
	f, err = mgr.cfg.FS.Create(mgr.cfg.FS.PathJoin(temporary, "dragonboat.snapshot.message"))
	require.NoError(t, err)
	require.NoError(t, f.Close())
	emptyTemporary := mgr.snapshotPath(nid, snapshotIndex(304)) + "-2.generating"
	require.NoError(t, mgr.cfg.FS.MkdirAll(emptyTemporary, defaultExportedDirMode))
	otherReplica := mgr.snapshotPath(nid, snapshotIndex(301)) + "-3.generating"
	unrelated := mgr.snapshotPath(nid, snapshotIndex(302)) + "-2.receiving"
	malformed := mgr.snapshotPath(nid, snapshotIndex(303)) + "-2.generating.old"
	for _, dir := range []string{otherReplica, unrelated, malformed} {
		require.NoError(t, mgr.cfg.FS.MkdirAll(dir, defaultExportedDirMode))
	}

	require.NoError(t, mgr.ReconcileInterruptedExport(shardID, replicaID))
	require.NoError(t, mgr.ReconcileInterruptedExport(shardID, replicaID))
	_, err = mgr.cfg.FS.Stat(mgr.snapshotPath(nid, interrupted))
	require.True(t, os.IsNotExist(err), "the final directory must not block same-index export")
	_, err = mgr.cfg.FS.Stat(mgr.snapshotPath(nid, good))
	require.NoError(t, err)
	_, err = mgr.cfg.FS.Stat(temporary)
	require.True(t, os.IsNotExist(err), "a crashed export must not accumulate on restart")
	_, err = mgr.cfg.FS.Stat(emptyTemporary)
	require.True(t, os.IsNotExist(err), "an empty generating directory must be removed")
	for _, dir := range []string{otherReplica, unrelated, malformed} {
		_, err = mgr.cfg.FS.Stat(dir)
		require.NoError(t, err)
	}

	require.NoError(t, mgr.Init(shardID, replicaID))
	require.Equal(t, 1, mgr.Count(shardID, replicaID))
	dir, index := mgr.EvalImportSnapshot(shardID, replicaID, uint64(good))
	require.Equal(t, mgr.snapshotPath(nid, good), dir)
	require.Equal(t, uint64(good), index)

	// The next export can claim the same final path and become importable.
	testPrepareSnapshot(t, mgr, nid, interrupted)
	require.NoError(t, mgr.Add(shardID, replicaID, uint64(interrupted)))
	require.Equal(t, 2, mgr.Count(shardID, replicaID))
}

// Install a new generation immediately before the first recursive removal.
type replaceGeneratingExportFS struct {
	vfs.FS
	generating string
	batch      string
	injected   bool
	failures   int
}

func (fs *replaceGeneratingExportFS) RemoveAll(path string) error {
	if !fs.injected && (path == fs.generating || path == fs.batch) {
		fs.injected = true
		if path == fs.generating {
			if err := fs.FS.Rename(path, path+".old"); err != nil {
				return err
			}
		}
		if err := fs.FS.MkdirAll(fs.generating, defaultExportedDirMode); err != nil {
			return err
		}
		f, err := fs.FS.Create(fs.PathJoin(fs.generating, "generation.txt"))
		if err != nil {
			return err
		}
		_, err = f.Write([]byte("new-generation"))
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	if fs.failures > 0 && (path == fs.generating || path == fs.batch) {
		fs.failures--
		return os.ErrPermission
	}
	return fs.FS.RemoveAll(path)
}

func TestReconcileInterruptedExportPreservesNewGeneration(t *testing.T) {
	for _, failures := range []int{0, 2} {
		t.Run(fmt.Sprintf("failures=%d", failures), func(t *testing.T) {
			const shardID, replicaID = uint64(1), uint64(2)
			fs := &replaceGeneratingExportFS{FS: vfs.Default, failures: failures}
			mgr := newSnapshotManager(&Config{FS: fs, SnapshotExportDir: t.TempDir()})
			nid := nodeID{shardID: shardID, replicaID: replicaID}
			fs.generating = mgr.snapshotPath(nid, 300) + "-2.generating"
			fs.batch = fs.PathJoin(mgr.exportPath(shardID, replicaID), ".generating-cleanup-removing")
			otherAbandoned := mgr.snapshotPath(nid, 301) + "-2.generating"
			for _, path := range []string{fs.generating, otherAbandoned} {
				require.NoError(t, fs.MkdirAll(path, defaultExportedDirMode))
			}
			require.NoError(t, os.WriteFile(fs.PathJoin(fs.generating, "abandoned"), nil, 0600))

			err := mgr.ReconcileInterruptedExport(shardID, replicaID)
			require.True(t, fs.injected, "the replacement must happen during production cleanup")
			sentinel := fs.PathJoin(fs.generating, "generation.txt")
			for range failures {
				require.ErrorIs(t, err, os.ErrPermission)
				contents, readErr := os.ReadFile(sentinel)
				require.NoError(t, readErr)
				require.Equal(t, "new-generation", string(contents))
				// Restart with no in-memory state before retrying the old removal.
				mgr = newSnapshotManager(mgr.cfg)
				err = mgr.ReconcileInterruptedExport(shardID, replicaID)
			}
			require.NoError(t, err)
			contents, err := os.ReadFile(sentinel)
			require.NoError(t, err, "cleanup removed the new generation")
			require.Equal(t, "new-generation", string(contents))
			for _, path := range []string{fs.batch, otherAbandoned, fs.PathJoin(fs.generating, "abandoned")} {
				_, err = fs.Stat(path)
				require.ErrorIs(t, err, os.ErrNotExist)
			}

			// An admitted writer owns the canonical path. A stale cleanup
			// call must leave it alone even after the old tombstone is gone.
			require.True(t, mgr.BeginExport(shardID, replicaID))
			defer mgr.FinishExport(shardID, replicaID, false)
			require.ErrorIs(t, mgr.ReconcileInterruptedExport(shardID, replicaID), errSnapshotExportPending)
			contents, err = os.ReadFile(sentinel)
			require.NoError(t, err)
			require.Equal(t, "new-generation", string(contents))
		})
	}
}

type removeErrorFS struct{ vfs.FS }

func (fs removeErrorFS) RemoveAll(string) error { return os.ErrPermission }

type partialSnapshotRemovalFS struct {
	vfs.FS
	failed bool
}

type retryParentSyncFS struct {
	vfs.FS
	syncCalls int
}

type retryParentSyncDir struct {
	vfs.File
	fs *retryParentSyncFS
}

func (dir *retryParentSyncDir) Sync() error {
	dir.fs.syncCalls++
	if dir.fs.syncCalls == 1 {
		return os.ErrPermission
	}
	return dir.File.Sync()
}

func (fs *retryParentSyncFS) OpenDir(path string) (vfs.File, error) {
	dir, err := fs.FS.OpenDir(path)
	if err != nil {
		return nil, err
	}
	return &retryParentSyncDir{File: dir, fs: fs}, nil
}

func (fs *retryParentSyncFS) RemoveAll(path string) error {
	if strings.HasSuffix(path, ".removing") && fs.syncCalls < 2 {
		return os.ErrInvalid
	}
	return fs.FS.RemoveAll(path)
}

func TestReconcileInterruptedExportSyncsTombstoneOnRetry(t *testing.T) {
	fs := &retryParentSyncFS{FS: vfs.NewStrictMem()}
	mgr := newSnapshotManager(&Config{FS: fs, SnapshotExportDir: "/tmp/exported"})
	nid := nodeID{shardID: 1, replicaID: 2}
	testPrepareSnapshot(t, mgr, nid, 100)
	final := mgr.snapshotPath(nid, 100)
	flag, err := fs.Create(fs.PathJoin(final, "dragonboat.snapshot.message"))
	require.NoError(t, err)
	require.NoError(t, flag.Close())

	require.ErrorIs(t, mgr.ReconcileInterruptedExport(nid.shardID, nid.replicaID), os.ErrPermission)
	_, err = fs.Stat(final + "-2.removing")
	require.NoError(t, err)
	require.NoError(t, mgr.ReconcileInterruptedExport(nid.shardID, nid.replicaID))
	require.Equal(t, 2, fs.syncCalls)
	_, err = fs.Stat(final + "-2.removing")
	require.ErrorIs(t, err, os.ErrNotExist)
}

func (fs *partialSnapshotRemovalFS) RemoveAll(path string) error {
	if strings.HasSuffix(path, ".removing") && !fs.failed {
		fs.failed = true
		if err := fs.FS.Remove(fs.FS.PathJoin(path, "dragonboat.snapshot.message")); err != nil {
			return err
		}
		if err := fs.FS.Remove(fs.FS.PathJoin(path, "snapshot.metadata")); err != nil {
			return err
		}
		return os.ErrPermission
	}
	return fs.FS.RemoveAll(path)
}

func TestReconcileInterruptedExportAfterPartialRemovalAndRestart(t *testing.T) {
	fs := &partialSnapshotRemovalFS{FS: vfs.NewStrictMem()}
	cfg := &Config{FS: fs, SnapshotExportDir: "/tmp/exported"}
	mgr := newSnapshotManager(cfg)
	nid := nodeID{shardID: 1, replicaID: 2}
	testPrepareSnapshot(t, mgr, nid, 100)
	testPrepareSnapshot(t, mgr, nid, 200)
	final := mgr.snapshotPath(nid, 200)
	flag, err := fs.Create(fs.PathJoin(final, "dragonboat.snapshot.message"))
	require.NoError(t, err)
	require.NoError(t, flag.Close())

	require.ErrorIs(t, mgr.ReconcileInterruptedExport(nid.shardID, nid.replicaID), os.ErrPermission)
	removing := final + "-2.removing"
	_, err = fs.Stat(final)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = fs.Stat(removing)
	require.NoError(t, err)
	_, err = fs.Stat(fs.PathJoin(removing, "snapshot.metadata"))
	require.ErrorIs(t, err, os.ErrNotExist)

	// A new manager has no in-memory cleanup marker. The directory name alone
	// must make the remainder discoverable after a process restart.
	restarted := newSnapshotManager(cfg)
	require.NoError(t, restarted.ReconcileInterruptedExport(nid.shardID, nid.replicaID))
	require.NoError(t, restarted.Init(nid.shardID, nid.replicaID))
	require.Equal(t, 1, restarted.Count(nid.shardID, nid.replicaID))
	_, err = fs.Stat(removing)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = fs.Stat(mgr.snapshotPath(nid, 100))
	require.NoError(t, err)
}

type selectiveRenameErrorFS struct {
	vfs.FS
	blockedPath string
	blockedErr  error
}

func (fs *selectiveRenameErrorFS) Rename(oldname, newname string) error {
	if oldname == fs.blockedPath {
		if fs.blockedErr != nil {
			return fs.blockedErr
		}
		return os.ErrPermission
	}
	return fs.FS.Rename(oldname, newname)
}

func TestReconcileInterruptedExportRetriesUnsealedBatch(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(2)
	fs := &selectiveRenameErrorFS{FS: vfs.Default}
	cfg := &Config{FS: fs, SnapshotExportDir: t.TempDir()}
	mgr := newSnapshotManager(cfg)
	path := mgr.exportPath(shardID, replicaID)
	generating := mgr.snapshotPath(nodeID{shardID: shardID, replicaID: replicaID}, 300) + "-2.generating"
	require.NoError(t, fs.MkdirAll(generating, defaultExportedDirMode))

	// All candidates were staged, but the batch had not been sealed.
	staging := fs.PathJoin(path, generatingCleanupStage)
	fs.blockedPath = staging
	require.ErrorIs(t, mgr.ReconcileInterruptedExport(shardID, replicaID), os.ErrPermission)
	_, err := fs.Stat(fs.PathJoin(staging, fs.PathBase(generating)))
	require.NoError(t, err)

	fs.blockedPath = ""
	restarted := newSnapshotManager(cfg)
	require.NoError(t, restarted.ReconcileInterruptedExport(shardID, replicaID))
	for _, removed := range []string{generating, staging, fs.PathJoin(path, generatingCleanupBatch)} {
		_, err := fs.Stat(removed)
		require.ErrorIs(t, err, os.ErrNotExist)
	}
}

func TestDropInvalidRetainsCandidateUntilRemovalSucceeds(t *testing.T) {
	fs := &selectiveRenameErrorFS{FS: vfs.NewStrictMem()}
	mgr := newSnapshotManager(&Config{FS: fs, SnapshotExportDir: "/tmp/exported"})
	nid := nodeID{shardID: 1, replicaID: 2}
	for _, index := range []snapshotIndex{100, 200, 300} {
		testPrepareSnapshot(t, mgr, nid, index)
	}
	require.NoError(t, mgr.Init(nid.shardID, nid.replicaID))
	fs.blockedPath = mgr.snapshotPath(nid, 200)
	removed, err := mgr.DropInvalid(nid.shardID, nid.replicaID, 200)
	require.False(t, removed)
	require.ErrorIs(t, err, os.ErrPermission)
	require.Equal(t, 3, mgr.Count(nid.shardID, nid.replicaID))
	_, err = fs.Stat(fs.blockedPath)
	require.NoError(t, err)
	fs.blockedErr = os.ErrNotExist
	removed, err = mgr.DropInvalid(nid.shardID, nid.replicaID, 200)
	require.False(t, removed)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Equal(t, 3, mgr.Count(nid.shardID, nid.replicaID))
	_, err = fs.Stat(fs.blockedPath)
	require.NoError(t, err)

	fs.blockedPath = ""
	removed, err = mgr.DropInvalid(nid.shardID, nid.replicaID, 200)
	require.NoError(t, err)
	require.True(t, removed)
	require.Equal(t, 2, mgr.Count(nid.shardID, nid.replicaID))
	_, err = fs.Stat(mgr.snapshotPath(nid, 200))
	require.ErrorIs(t, err, os.ErrNotExist)
	dir, index := mgr.EvalImportSnapshot(nid.shardID, nid.replicaID, 200)
	require.Equal(t, mgr.snapshotPath(nid, 100), dir)
	require.Equal(t, uint64(100), index)
	removed, err = mgr.DropInvalid(nid.shardID, nid.replicaID, 200)
	require.NoError(t, err)
	require.False(t, removed)
	removed, err = mgr.DropInvalid(nid.shardID, 99, 200)
	require.NoError(t, err)
	require.False(t, removed)
}

type partialCompletedRemovalFS struct {
	vfs.FS
	failPath string
}

func (fs *partialCompletedRemovalFS) RemoveAll(path string) error {
	if path == fs.failPath {
		fs.failPath = ""
		if err := fs.FS.Remove(fs.FS.PathJoin(path, "snapshot.metadata")); err != nil {
			return err
		}
		return os.ErrPermission
	}
	return fs.FS.RemoveAll(path)
}

func TestCompletedSnapshotRemovalRecoversAfterPartialDeleteAndRestart(t *testing.T) {
	for _, tc := range []struct {
		name          string
		remove        func(*snapshotManager, nodeID) error
		failIndex     snapshotIndex
		remaining     int
		preserveOlder bool
	}{
		{
			name: "invalid candidate",
			remove: func(mgr *snapshotManager, nid nodeID) error {
				_, err := mgr.DropInvalid(nid.shardID, nid.replicaID, 200)
				return err
			},
			failIndex:     200,
			remaining:     1,
			preserveOlder: true,
		},
		{
			name: "post import cleanup",
			remove: func(mgr *snapshotManager, nid nodeID) error {
				return mgr.Remove(nid.shardID, nid.replicaID, 200)
			},
			failIndex: 100,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := &partialCompletedRemovalFS{FS: vfs.NewStrictMem()}
			cfg := &Config{FS: fs, SnapshotExportDir: "/tmp/exported"}
			mgr := newSnapshotManager(cfg)
			nid := nodeID{shardID: 1, replicaID: 2}
			testPrepareSnapshot(t, mgr, nid, 100)
			testPrepareSnapshot(t, mgr, nid, 200)
			require.NoError(t, mgr.Init(nid.shardID, nid.replicaID))
			final := mgr.snapshotPath(nid, tc.failIndex)
			removing := final + "-2.removing"
			fs.failPath = removing

			require.ErrorIs(t, tc.remove(mgr, nid), os.ErrPermission)
			require.True(t, mgr.NeedsFailedExportCleanup(nid.shardID, nid.replicaID))
			require.Equal(t, tc.remaining, mgr.Count(nid.shardID, nid.replicaID))
			_, err := fs.Stat(final)
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = fs.Stat(removing)
			require.NoError(t, err)
			if !tc.preserveOlder {
				_, err = fs.Stat(mgr.snapshotPath(nid, 200))
				require.ErrorIs(t, err, os.ErrNotExist)
			}
			_, err = fs.Stat(fs.PathJoin(removing, "snapshot.metadata"))
			require.ErrorIs(t, err, os.ErrNotExist)

			// A new manager has no in-memory retry flag. The tombstone name
			// alone must make the partial deletion discoverable.
			restarted := newSnapshotManager(cfg)
			require.NoError(t, restarted.ReconcileInterruptedExport(nid.shardID, nid.replicaID))
			require.NoError(t, restarted.Init(nid.shardID, nid.replicaID))
			require.Equal(t, tc.remaining, restarted.Count(nid.shardID, nid.replicaID))
			_, err = fs.Stat(removing)
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = fs.Stat(mgr.snapshotPath(nid, 100))
			if tc.preserveOlder {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, os.ErrNotExist)
			}
		})
	}
}

type listErrorFS struct {
	vfs.FS
	path string
}

func (fs listErrorFS) List(path string) ([]string, error) {
	if path == fs.path {
		return nil, os.ErrPermission
	}
	return fs.FS.List(path)
}

type secondListErrorFS struct {
	vfs.FS
	path  string
	lists int
}

func (fs *secondListErrorFS) List(path string) ([]string, error) {
	if path == fs.path {
		fs.lists++
		if fs.lists == 2 {
			return nil, os.ErrPermission
		}
	}
	return fs.FS.List(path)
}

func TestStartReplicaReturnsSnapshotInventoryError(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start func(*store, uint64, uint64) error
	}{
		{"voting", func(l *store, shardID, replicaID uint64) error {
			return l.startReplica(shardID, replicaID, nil, false)
		}},
		{"nonvoting", func(l *store, shardID, replicaID uint64) error {
			return l.startNonVotingReplica(shardID, replicaID, nil, false)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := &secondListErrorFS{FS: vfs.NewStrictMem()}
			mgr := newSnapshotManager(&Config{FS: fs, SnapshotExportDir: "/tmp/exported"})
			const shardID, replicaID = uint64(1), uint64(2)
			fs.path = mgr.exportPath(shardID, replicaID)
			require.NoError(t, mgr.ReconcileInterruptedExport(shardID, replicaID))
			require.ErrorIs(t, tc.start(&store{snapshotMgr: mgr}, shardID, replicaID), os.ErrPermission)
			require.Equal(t, 2, fs.lists)
		})
	}
}

func TestReconcileFailedExportRealignsSnapshotIndex(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(2)
	mgr := newSnapshotManager(&Config{
		FS:                vfs.NewStrictMem(),
		SnapshotExportDir: "/tmp/exported",
	})
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	testPrepareSnapshot(t, mgr, nid, 100)
	require.NoError(t, mgr.Init(shardID, replicaID))
	l := &store{snapshotMgr: mgr, shardSnapshotInfo: newShardSnapshotInfo()}
	l.shardSnapshotInfo.setSnapshotIndex(shardID, 200)

	// A failed rename leaves only a generating directory. The local high
	// watermark must move back so a quiescent shard can export index 200 again.
	temporary := mgr.snapshotPath(nid, 200) + "-2.generating"
	require.NoError(t, mgr.cfg.FS.MkdirAll(temporary, defaultExportedDirMode))
	require.NoError(t, l.reconcileFailedExport(shardID, replicaID))
	_, err := mgr.cfg.FS.Stat(temporary)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Equal(t, uint64(100), l.shardSnapshotInfo.getSnapshotIndex(shardID))

	// A commit can also finish the final directory before reporting an I/O
	// error. Reload it rather than issuing a duplicate export at that index.
	testPrepareSnapshot(t, mgr, nid, 300)
	require.NoError(t, l.reconcileFailedExport(shardID, replicaID))
	require.Equal(t, uint64(300), l.shardSnapshotInfo.getSnapshotIndex(shardID))
	require.Equal(t, 2, mgr.Count(shardID, replicaID))
}

func TestReconcileInterruptedExportPreservesFailedRemoval(t *testing.T) {
	for _, tc := range []struct {
		name string
		dir  string
	}{
		{"final", "snapshot-0000000000000064"},
		{"generating", "snapshot-0000000000000064-2.generating"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := vfs.NewStrictMem()
			mgr := newSnapshotManager(&Config{
				FS:                removeErrorFS{FS: fs},
				SnapshotExportDir: "/tmp/exported",
			})
			nid := nodeID{shardID: 1, replicaID: 2}
			dir := fs.PathJoin(mgr.exportPath(nid.shardID, nid.replicaID), tc.dir)
			require.NoError(t, fs.MkdirAll(dir, defaultExportedDirMode))
			f, err := fs.Create(fs.PathJoin(dir, "dragonboat.snapshot.message"))
			require.NoError(t, err)
			require.NoError(t, f.Close())

			err = mgr.ReconcileInterruptedExport(nid.shardID, nid.replicaID)
			require.ErrorIs(t, err, os.ErrPermission)
			remaining := dir
			if tc.name == "final" {
				remaining += "-2.removing"
			} else {
				remaining = fs.PathJoin(mgr.exportPath(nid.shardID, nid.replicaID), ".generating-cleanup-removing", tc.dir)
			}
			_, err = fs.Stat(dir)
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = fs.Stat(remaining)
			require.NoError(t, err, "a failed cleanup must leave the tombstone visible")

			mgr.cfg.FS = fs
			require.NoError(t, mgr.ReconcileInterruptedExport(nid.shardID, nid.replicaID))
			_, err = fs.Stat(remaining)
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

func TestReconcileUncertainExportsRetriesFailedQuotaCleanup(t *testing.T) {
	fs := vfs.NewStrictMem()
	mgr := newSnapshotManager(&Config{
		FS:                removeErrorFS{FS: fs},
		SnapshotExportDir: "/tmp/exported",
	})
	nid := nodeID{shardID: 1, replicaID: 2}
	testPrepareSnapshot(t, mgr, nid, 100)
	testPrepareSnapshot(t, mgr, nid, 200)
	require.NoError(t, mgr.Init(nid.shardID, nid.replicaID))
	mgr.MarkExportUncertain(nid.shardID, nid.replicaID)

	_, _, err := mgr.ReconcileUncertainExports(nid.shardID, nid.replicaID, 1)
	require.ErrorIs(t, err, os.ErrPermission)
	require.Equal(t, 2, mgr.Count(nid.shardID, nid.replicaID))
	require.True(t, mgr.NeedsFailedExportCleanup(nid.shardID, nid.replicaID))
	_, err = fs.Stat(mgr.snapshotPath(nid, 200))
	require.ErrorIs(t, err, os.ErrNotExist)
	removing := mgr.snapshotPath(nid, 200) + "-2.removing"
	_, err = fs.Stat(removing)
	require.NoError(t, err)

	mgr.cfg.FS = fs
	require.NoError(t, mgr.ReconcileInterruptedExport(nid.shardID, nid.replicaID))
	require.NoError(t, mgr.Init(nid.shardID, nid.replicaID))
	mgr.ClearFailedExportCleanup(nid.shardID, nid.replicaID)
	newest, trimmed, err := mgr.ReconcileUncertainExports(nid.shardID, nid.replicaID, 1)
	require.NoError(t, err)
	require.False(t, trimmed)
	require.Equal(t, uint64(100), newest)
	require.Equal(t, 1, mgr.Count(nid.shardID, nid.replicaID))
	_, err = fs.Stat(removing)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestReconcileUncertainExportsPreservesViewOnScanError(t *testing.T) {
	fs := vfs.NewStrictMem()
	mgr := newSnapshotManager(&Config{FS: fs, SnapshotExportDir: "/tmp/exported"})
	nid := nodeID{shardID: 1, replicaID: 2}
	testPrepareSnapshot(t, mgr, nid, 100)
	require.NoError(t, mgr.Init(nid.shardID, nid.replicaID))
	testPrepareSnapshot(t, mgr, nid, 200)
	mgr.MarkExportUncertain(nid.shardID, nid.replicaID)

	mgr.cfg.FS = listErrorFS{FS: fs, path: mgr.snapshotPath(nid, 200)}
	_, _, err := mgr.ReconcileUncertainExports(nid.shardID, nid.replicaID, 2)
	require.ErrorIs(t, err, os.ErrPermission)
	require.Equal(t, 1, mgr.Count(nid.shardID, nid.replicaID))
	dir, index := mgr.EvalImportSnapshot(nid.shardID, nid.replicaID, 200)
	require.Equal(t, mgr.snapshotPath(nid, 100), dir)
	require.Equal(t, uint64(100), index)

	mgr.cfg.FS = fs
	newest, _, err := mgr.ReconcileUncertainExports(nid.shardID, nid.replicaID, 2)
	require.NoError(t, err)
	require.Equal(t, uint64(200), newest)
	require.Equal(t, 2, mgr.Count(nid.shardID, nid.replicaID))
}

func TestReconcileUncertainExportsSkipsIncompleteFinal(t *testing.T) {
	fs := vfs.NewStrictMem()
	mgr := newSnapshotManager(&Config{FS: fs, SnapshotExportDir: "/tmp/exported"})
	nid := nodeID{shardID: 1, replicaID: 2}
	require.NoError(t, mgr.Init(nid.shardID, nid.replicaID))
	testPrepareSnapshot(t, mgr, nid, 100)
	flag := fs.PathJoin(mgr.snapshotPath(nid, 100), "dragonboat.snapshot.message")
	f, err := fs.Create(flag)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	mgr.MarkExportUncertain(nid.shardID, nid.replicaID)

	_, _, err = mgr.ReconcileUncertainExports(nid.shardID, nid.replicaID, 2)
	require.NoError(t, err)
	require.Zero(t, mgr.Count(nid.shardID, nid.replicaID))
	require.NoError(t, fs.Remove(flag))
	newest, _, err := mgr.ReconcileUncertainExports(nid.shardID, nid.replicaID, 2)
	require.NoError(t, err)
	require.Equal(t, uint64(100), newest)
	require.Equal(t, 1, mgr.Count(nid.shardID, nid.replicaID))
}

func TestInitSnapshotMgrReplacesInMemoryView(t *testing.T) {
	const (
		shardID   uint64 = 1
		replicaID uint64 = 1
	)
	cfg := &Config{
		FS:                vfs.NewStrictMem(),
		SnapshotExportDir: "/tmp/exported",
	}
	mgr := newSnapshotManager(cfg)
	nid := nodeID{shardID: shardID, replicaID: replicaID}

	testPrepareSnapshot(t, mgr, nid, snapshotIndex(100))
	testPrepareSnapshot(t, mgr, nid, snapshotIndex(200))
	assert.NoError(t, mgr.Init(shardID, replicaID))
	assert.Equal(t, 2, mgr.Count(shardID, replicaID))

	// An export can finish writing its directory before Add runs. If a retrying
	// replica start initializes the manager in that window, the later Add of
	// the same index must remain idempotent.
	require.NoError(t, mgr.Add(shardID, replicaID, 200))
	require.Equal(t, 2, mgr.Count(shardID, replicaID))

	// Retrying initialization enough times to fill the default quota must not
	// append the same on-disk snapshots.
	for range defaultMaxExportedSnapshot {
		require.NoError(t, mgr.Init(shardID, replicaID))
	}
	require.Equal(t, 2, mgr.Count(shardID, replicaID))

	// Initialization reloads the current disk state rather than retaining a
	// snapshot directory that disappeared between attempts.
	assert.NoError(t, mgr.cfg.FS.RemoveAll(mgr.snapshotPath(nid, snapshotIndex(100))))
	testPrepareSnapshot(t, mgr, nid, snapshotIndex(300))
	require.NoError(t, mgr.Init(shardID, replicaID))
	require.Equal(t, 2, mgr.Count(shardID, replicaID))
	assert.Equal(t, snapshotIndex(200), mgr.snapshots[nid].items[0].index)
	assert.Equal(t, snapshotIndex(300), mgr.snapshots[nid].items[1].index)

	// An empty disk view must clear all previously loaded snapshots.
	require.NoError(t, mgr.cfg.FS.RemoveAll(mgr.snapshotPath(nid, snapshotIndex(200))))
	require.NoError(t, mgr.cfg.FS.RemoveAll(mgr.snapshotPath(nid, snapshotIndex(300))))
	require.NoError(t, mgr.Init(shardID, replicaID))
	assert.Equal(t, 0, mgr.Count(shardID, replicaID))
}

func TestAddSnapshot(t *testing.T) {
	var (
		shardID   uint64 = 1
		replicaID uint64 = 1
	)
	cfg := &Config{
		FS:                vfs.NewStrictMem(),
		SnapshotExportDir: "",
	}
	mgr := newSnapshotManager(cfg)
	err := mgr.cfg.FS.MkdirAll(mgr.exportPath(shardID, replicaID), defaultExportedDirMode)
	assert.NoError(t, err)

	err = mgr.Init(shardID, replicaID)
	assert.NoError(t, err)
	assert.Equal(t, 0, mgr.Count(shardID, replicaID))

	// add one
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	index := snapshotIndex(621)
	testPrepareSnapshot(t, mgr, nid, index)
	err = mgr.Add(shardID, replicaID, uint64(index))
	assert.NoError(t, err)
	assert.Equal(t, 1, mgr.Count(shardID, replicaID))

	// add another one, but smaller index, should get an error
	index = snapshotIndex(96)
	testPrepareSnapshot(t, mgr, nid, index)
	err = mgr.Add(shardID, replicaID, uint64(index))
	assert.Error(t, err)
	assert.Equal(t, 1, mgr.Count(shardID, replicaID))

	// add another one
	index = snapshotIndex(794)
	testPrepareSnapshot(t, mgr, nid, index)
	err = mgr.Add(shardID, replicaID, uint64(index))
	assert.NoError(t, err)
	assert.Equal(t, 2, mgr.Count(shardID, replicaID))

	// add an invalid one
	index = snapshotIndex(795)
	metadataFile := "/snapshot.bad"
	err = mgr.cfg.FS.MkdirAll(mgr.snapshotPath(nid, index), defaultExportedDirMode)
	assert.NoError(t, err)
	_, err = mgr.cfg.FS.Create(mgr.snapshotPath(nid, index) + metadataFile)
	assert.NoError(t, err)
	_, err = mgr.cfg.FS.Create(
		fmt.Sprintf("%s/snapshot-%016X.gbsnap", mgr.snapshotPath(nid, index), index))
	assert.NoError(t, err)
	err = mgr.Add(shardID, replicaID, uint64(index))
	assert.Error(t, err)
	assert.Equal(t, 2, mgr.Count(shardID, replicaID))

	// add an invalid one
	index = snapshotIndex(797)
	metadataFile = "/snapshot.metadata"
	err = mgr.cfg.FS.MkdirAll(mgr.snapshotPath(nid, index), defaultExportedDirMode)
	assert.NoError(t, err)
	_, err = mgr.cfg.FS.Create(mgr.snapshotPath(nid, index) + metadataFile)
	assert.NoError(t, err)
	_, err = mgr.cfg.FS.Create(
		fmt.Sprintf("%s/snapshot.gbsnap", mgr.snapshotPath(nid, index)))
	assert.NoError(t, err)
	err = mgr.Add(shardID, replicaID, uint64(index))
	assert.Error(t, err)
	assert.Equal(t, 2, mgr.Count(shardID, replicaID))
}

func getInitializedMgr(t *testing.T, shardID uint64, replicaID uint64) *snapshotManager {
	cfg := &Config{
		FS:                vfs.NewStrictMem(),
		SnapshotExportDir: "",
	}
	mgr := newSnapshotManager(cfg)
	err := mgr.Init(shardID, replicaID)
	assert.NoError(t, err)
	assert.Equal(t, 0, mgr.Count(shardID, replicaID))

	nid := nodeID{shardID: shardID, replicaID: replicaID}
	index := snapshotIndex(100)
	testPrepareSnapshot(t, mgr, nid, index)
	err = mgr.Add(shardID, replicaID, uint64(index))
	assert.NoError(t, err)
	assert.Equal(t, 1, mgr.Count(shardID, replicaID))
	assert.Equal(t, mgr.snapshots[nid].items[0].index, index)

	index = snapshotIndex(200)
	testPrepareSnapshot(t, mgr, nid, index)
	err = mgr.Add(shardID, replicaID, uint64(index))
	assert.NoError(t, err)
	assert.Equal(t, 2, mgr.Count(shardID, replicaID))
	assert.Equal(t, mgr.snapshots[nid].items[1].index, index)

	index = snapshotIndex(300)
	testPrepareSnapshot(t, mgr, nid, index)
	err = mgr.Add(shardID, replicaID, uint64(index))
	assert.NoError(t, err)
	assert.Equal(t, 3, mgr.Count(shardID, replicaID))
	assert.Equal(t, mgr.snapshots[nid].items[2].index, index)

	return mgr
}

func TestRemoveSnapshot(t *testing.T) {
	var (
		shardID   uint64 = 1
		replicaID uint64 = 1
	)
	mgr := getInitializedMgr(t, shardID, replicaID)
	err := mgr.Remove(shardID, replicaID, 200)
	nid := nodeID{shardID: shardID, replicaID: replicaID}
	assert.NoError(t, err)
	assert.Equal(t, 1, mgr.Count(shardID, replicaID))
	assert.Equal(t, mgr.snapshots[nid].items[0].index, snapshotIndex(300))
}

func TestDropNewest(t *testing.T) {
	var (
		shardID   uint64 = 1
		replicaID uint64 = 1
	)
	mgr := getInitializedMgr(t, shardID, replicaID)
	nid := nodeID{shardID: shardID, replicaID: replicaID}

	// Manager holds items 100, 200, 300. DropNewest must remove 300
	// and leave 100 (the oldest -- which EvalImportSnapshot would
	// pick) untouched.
	idx, err := mgr.DropNewest(shardID, replicaID)
	assert.NoError(t, err)
	assert.Equal(t, uint64(300), idx)
	assert.Equal(t, 2, mgr.Count(shardID, replicaID))
	assert.Equal(t, snapshotIndex(100), mgr.snapshots[nid].items[0].index)
	assert.Equal(t, snapshotIndex(200), mgr.snapshots[nid].items[1].index)

	idx, err = mgr.DropNewest(shardID, replicaID)
	assert.NoError(t, err)
	assert.Equal(t, uint64(200), idx)
	assert.Equal(t, 1, mgr.Count(shardID, replicaID))
	assert.Equal(t, snapshotIndex(100), mgr.snapshots[nid].items[0].index)

	idx, err = mgr.DropNewest(shardID, replicaID)
	assert.NoError(t, err)
	assert.Equal(t, uint64(100), idx)
	assert.Equal(t, 0, mgr.Count(shardID, replicaID))

	// Empty manager: no-op, returns 0.
	idx, err = mgr.DropNewest(shardID, replicaID)
	assert.NoError(t, err)
	assert.Equal(t, uint64(0), idx)

	// Unknown (shardID, replicaID): also a no-op.
	idx, err = mgr.DropNewest(999, 999)
	assert.NoError(t, err)
	assert.Equal(t, uint64(0), idx)
}

func TestNewestIndex(t *testing.T) {
	var (
		shardID   uint64 = 1
		replicaID uint64 = 1
	)
	mgr := getInitializedMgr(t, shardID, replicaID)

	assert.Equal(t, uint64(300), mgr.NewestIndex(shardID, replicaID))

	_, err := mgr.DropNewest(shardID, replicaID)
	assert.NoError(t, err)
	assert.Equal(t, uint64(200), mgr.NewestIndex(shardID, replicaID))

	// Remove all items.
	assert.NoError(t, mgr.Remove(shardID, replicaID, 9999))
	assert.Equal(t, uint64(0), mgr.NewestIndex(shardID, replicaID))

	// Unknown pair: 0.
	assert.Equal(t, uint64(0), mgr.NewestIndex(999, 999))
}

func TestEvalImportSnapshot(t *testing.T) {
	var (
		shardID   uint64 = 1
		replicaID uint64 = 1
	)
	mgr := getInitializedMgr(t, shardID, replicaID)

	dir, index := mgr.EvalImportSnapshot(shardID, replicaID, 50)
	assert.Equal(t, "", dir)
	assert.Equal(t, uint64(0), index)

	dir, index = mgr.EvalImportSnapshot(shardID, replicaID, 110)
	assert.Equal(t, "shard-1/replica-1/snapshot-0000000000000064", dir)
	assert.Equal(t, uint64(100), index)

	dir, index = mgr.EvalImportSnapshot(shardID, replicaID, 210)
	assert.Equal(t, "shard-1/replica-1/snapshot-00000000000000C8", dir)
	assert.Equal(t, uint64(200), index)

	err := mgr.Remove(shardID, replicaID, 150)
	assert.NoError(t, err)

	dir, index = mgr.EvalImportSnapshot(shardID, replicaID, 110)
	assert.Equal(t, "", dir)
	assert.Equal(t, uint64(0), index)

	dir, index = mgr.EvalImportSnapshot(shardID, replicaID, 210)
	assert.Equal(t, "shard-1/replica-1/snapshot-00000000000000C8", dir)
	assert.Equal(t, uint64(200), index)

	dir, index = mgr.EvalImportSnapshot(shardID, replicaID, 10000)
	assert.Equal(t, "shard-1/replica-1/snapshot-000000000000012C", dir)
	assert.Equal(t, uint64(300), index)
}
