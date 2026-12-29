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
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
	"github.com/lni/dragonboat/v4/raftpb"
	"github.com/lni/vfs"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTruncationFallsBackFromCorruptExport(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt func(*testing.T, vfs.FS, string, uint64)
	}{
		{"missing image", func(t *testing.T, fs vfs.FS, dir string, index uint64) {
			require.NoError(t, fs.Remove(fs.PathJoin(dir, fmt.Sprintf(snapshotPathPattern+".gbsnap", index))))
		}},
		{"canonical path is a file", func(t *testing.T, fs vfs.FS, dir string, _ uint64) {
			require.NoError(t, fs.RemoveAll(dir))
			file, err := fs.Create(dir)
			require.NoError(t, err)
			require.NoError(t, file.Close())
		}},
		{"empty image", func(t *testing.T, fs vfs.FS, dir string, index uint64) {
			file := fs.PathJoin(dir, fmt.Sprintf(snapshotPathPattern+".gbsnap", index))
			f, err := fs.Create(file)
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}},
		{"missing metadata", func(t *testing.T, fs vfs.FS, dir string, _ uint64) {
			require.NoError(t, fs.Remove(fs.PathJoin(dir, "snapshot.metadata")))
		}},
		{"metadata directory", func(t *testing.T, fs vfs.FS, dir string, _ uint64) {
			path := fs.PathJoin(dir, "snapshot.metadata")
			require.NoError(t, fs.Remove(path))
			require.NoError(t, fs.MkdirAll(path, defaultExportedDirMode))
		}},
		{"truncated metadata", func(t *testing.T, fs vfs.FS, dir string, _ uint64) {
			f, err := fs.Create(fs.PathJoin(dir, "snapshot.metadata"))
			require.NoError(t, err)
			_, err = f.Write([]byte{1, 2, 3})
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}},
		{"bad metadata hash", func(t *testing.T, fs vfs.FS, dir string, _ uint64) {
			f, err := fs.Create(fs.PathJoin(dir, "snapshot.metadata"))
			require.NoError(t, err)
			_, err = f.Write([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0xff})
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}},
		{"invalid image header", func(t *testing.T, fs vfs.FS, dir string, index uint64) {
			file := fs.PathJoin(dir, fmt.Sprintf(snapshotPathPattern+".gbsnap", index))
			f, err := fs.Open(file)
			require.NoError(t, err)
			data, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			require.GreaterOrEqual(t, len(data), 8)
			clear(data[:8])
			f, err = fs.Create(file)
			require.NoError(t, err)
			_, err = f.Write(data)
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}},
		{"embedded header checksum", func(t *testing.T, fs vfs.FS, dir string, index uint64) {
			path := fs.PathJoin(dir, fmt.Sprintf(snapshotPathPattern+".gbsnap", index))
			f, err := fs.Open(path)
			require.NoError(t, err)
			data, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			raw := data[8 : 8+binary.LittleEndian.Uint64(data[:8])]
			var header raftpb.SnapshotHeader
			require.NoError(t, header.Unmarshal(raw))
			header.CompressionType ^= 1
			encoded, err := header.Marshal()
			require.NoError(t, err)
			require.Len(t, encoded, len(raw))
			copy(raw, encoded)
			f, err = fs.Create(path)
			require.NoError(t, err)
			_, err = f.Write(data)
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}},
		{"damaged payload block", func(t *testing.T, fs vfs.FS, dir string, index uint64) {
			file := fs.PathJoin(dir, fmt.Sprintf(snapshotPathPattern+".gbsnap", index))
			f, err := fs.Open(file)
			require.NoError(t, err)
			data, err := io.ReadAll(f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			require.Greater(t, len(data), 1024+4+16)
			data[1024] ^= 1
			f, err = fs.Create(file)
			require.NoError(t, err)
			_, err = f.Write(data)
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTruncationFallsBackFromCorruptExport(t, tc.corrupt, false, tc.name != "empty image")
		})
	}
}

func TestTruncationFallsBackWhenWholeExportIsMissing(t *testing.T) {
	testTruncationFallsBackFromCorruptExport(t,
		func(t *testing.T, fs vfs.FS, dir string, _ uint64) {
			require.NoError(t, fs.RemoveAll(dir))
		}, true, true)
}

func testTruncationFallsBackFromCorruptExport(
	t *testing.T, corrupt func(*testing.T, vfs.FS, string, uint64), repeatTicks, gateNewer bool,
) {
	runServiceTest(t, false, true, func(t *testing.T, s *Service) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		peers := map[uint64]dragonboat.Target{1: s.ID()}
		require.NoError(t, s.store.startHAKeeperReplica(1, peers, false))

		const shardID, replicaID, tnID = uint64(1), uint64(1), uint64(100)
		resp := s.handleConnect(ctx, pb.Request{
			Method:     pb.CONNECT_RO,
			LogRequest: pb.LogRequest{ShardID: shardID, TNID: tnID},
		})
		require.Equal(t, uint32(moerr.Ok), resp.ErrorCode)
		appendRecords := func(count int) {
			for i := 0; i < count; i++ {
				resp := s.handleAppend(ctx, pb.Request{
					Method:     pb.APPEND,
					LogRequest: pb.LogRequest{ShardID: shardID},
				}, getTestAppendCmd(tnID, make([]byte, 8)))
				require.Equal(t, uint32(moerr.Ok), resp.ErrorCode)
			}
		}
		truncate := func(lsn uint64) {
			resp := s.handleTruncate(ctx, pb.Request{
				Method:     pb.TRUNCATE,
				LogRequest: pb.LogRequest{ShardID: shardID, TNID: tnID, Lsn: lsn},
			})
			require.Equal(t, uint32(moerr.Ok), resp.ErrorCode)
		}

		appendRecords(10)
		truncate(4)
		require.NoError(t, s.store.processShardTruncateLog(ctx, shardID))
		older := s.store.snapshotMgr.NewestIndex(shardID, replicaID)
		require.NotZero(t, older)

		appendRecords(10)
		require.NoError(t, s.store.processShardTruncateLog(ctx, shardID))
		newer := s.store.snapshotMgr.NewestIndex(shardID, replicaID)
		require.Greater(t, newer, older)
		require.Equal(t, 2, s.store.snapshotMgr.Count(shardID, replicaID))
		var middle uint64
		if gateNewer {
			middle = newer
			appendRecords(10)
			require.NoError(t, s.store.exportSnapshot(ctx, shardID, replicaID))
			newer = s.store.snapshotMgr.NewestIndex(shardID, replicaID)
			require.Greater(t, newer, middle)
			_, err := s.store.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{
				UUID: "follower", ReplayedLsn: older,
			})
			require.NoError(t, err)
		}

		truncate(newer)
		marker := []byte("wal-after-watermark")
		markerIndex, err := s.store.append(ctx, shardID, getTestAppendCmd(tnID, marker))
		require.NoError(t, err)
		nid := nodeID{shardID: shardID, replicaID: replicaID}
		newerDir := s.store.snapshotMgr.snapshotPath(nid, snapshotIndex(newer))
		corrupt(t, s.store.cfg.FS, newerDir, newer)

		require.NoError(t, s.store.processShardTruncateLog(ctx, shardID))
		require.Equal(t, older, s.store.shardSnapshotInfo.getTruncatedLsn(shardID))
		installed := older
		if gateNewer {
			// The newer exports are outside the follower's replay watermark.
			// Once it advances, discard the damaged export and install the middle one.
			require.Equal(t, 2, s.store.snapshotMgr.Count(shardID, replicaID))
			require.Equal(t, newer, s.store.snapshotMgr.NewestIndex(shardID, replicaID))
			_, err := s.store.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{
				UUID: "follower", ReplayedLsn: newer,
			})
			require.NoError(t, err)
			require.NoError(t, s.store.processShardTruncateLog(ctx, shardID))
			require.Equal(t, middle, s.store.shardSnapshotInfo.getTruncatedLsn(shardID))
			installed = middle
		}
		require.Zero(t, s.store.snapshotMgr.Count(shardID, replicaID))
		_, err = s.store.cfg.FS.Stat(newerDir)
		require.ErrorIs(t, err, os.ErrNotExist)
		records, _, err := s.store.queryLog(ctx, shardID, markerIndex, 1<<20)
		require.NoError(t, err)
		require.NotEmpty(t, records)
		require.Equal(t, markerIndex, records[0].Lsn)
		require.Contains(t, string(records[0].Data), string(marker))
		if repeatTicks {
			for range 2 {
				require.NoError(t, s.store.processShardTruncateLog(ctx, shardID))
				require.Equal(t, installed, s.store.shardSnapshotInfo.getTruncatedLsn(shardID))
			}
		}
	})
}

type partialCompletedRemovalFS struct {
	vfs.FS
	failPath atomic.Value // string
}

func (fs *partialCompletedRemovalFS) RemoveAll(path string) error {
	if path == fs.failPath.Load() {
		if err := fs.FS.Remove(fs.FS.PathJoin(path, "snapshot.metadata")); err != nil {
			return err
		}
		return os.ErrPermission
	}
	return fs.FS.RemoveAll(path)
}

func TestPartialSnapshotRemovalRetry(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			fs := &partialCompletedRemovalFS{FS: vfs.NewStrictMem()}
			cfg := &Config{FS: fs, SnapshotExportDir: "/exported"}
			mgr := newSnapshotManager(cfg)
			nid := nodeID{shardID: 1, replicaID: 2}
			for _, idx := range []snapshotIndex{100, 200, 300} {
				testPrepareSnapshot(t, mgr, nid, idx)
			}
			require.NoError(t, mgr.Init(1, 2))
			dir := mgr.snapshotPath(nid, 200)
			removing := dir + "-2.removing"
			fs.failPath.Store(removing)
			dropped, err := mgr.DropInvalid(1, 2, 200)
			require.NoError(t, err)
			require.True(t, dropped)
			_, err = fs.Stat(fs.PathJoin(removing, "snapshot-00000000000000C8.gbsnap"))
			require.NoError(t, err)
			if restart {
				mgr = newSnapshotManager(cfg)
				require.NoError(t, mgr.Init(1, 2))
			}
			require.Error(t, mgr.RetryRemovals(1, 2))
			require.Equal(t, 2, mgr.Count(1, 2))
			_, candidate := mgr.EvalImportSnapshot(1, 2, 200)
			require.Equal(t, uint64(100), candidate)
			require.Equal(t, 3, mgr.ExportSlotsUsed(1, 2))
			fs.failPath.Store("")
			require.NoError(t, mgr.RetryRemovals(1, 2))
			require.Equal(t, 2, mgr.ExportSlotsUsed(1, 2))
			_, err = fs.Stat(removing)
			require.ErrorIs(t, err, os.ErrNotExist)
			require.Equal(t, 2, mgr.Count(1, 2))
			_, idx := mgr.EvalImportSnapshot(1, 2, 200)
			require.Equal(t, uint64(100), idx)
			require.Equal(t, uint64(300), mgr.NewestIndex(1, 2))
		})
	}
}

type transientSnapshotReadFS struct {
	vfs.FS
	failList string
	failOpen string
}

func (fs *transientSnapshotReadFS) List(path string) ([]string, error) {
	if path == fs.failList {
		return nil, os.ErrPermission
	}
	return fs.FS.List(path)
}

func (fs *transientSnapshotReadFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	if name == fs.failOpen {
		return nil, os.ErrPermission
	}
	return fs.FS.Open(name, opts...)
}

func TestImportCandidateRetainsExportOnTransientReadError(t *testing.T) {
	cfg := getStoreTestConfig()
	cfg.TruncateInterval.Duration = time.Hour
	cfg.HAKeeperTruncateInterval.Duration = time.Hour
	l, err := getTestStore(func() Config { return cfg }, true, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, l.close())
		vfs.ReportLeakedFD(cfg.FS, t)
	})
	require.NoError(t, l.startHAKeeperReplica(1,
		map[uint64]dragonboat.Target{1: l.nh.ID()}, false))
	const shardID, replicaID = uint64(1), uint64(2)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.NoError(t, l.getOrExtendTNLease(ctx, shardID, 100))
	_, err = l.append(ctx, shardID, getTestUserEntry())
	require.NoError(t, err)
	require.NoError(t, l.exportSnapshot(ctx, shardID, replicaID))
	index := l.snapshotMgr.NewestIndex(shardID, replicaID)
	require.NotZero(t, index)
	dir := l.snapshotMgr.snapshotPath(nodeID{shardID: shardID, replicaID: replicaID}, snapshotIndex(index))
	fs := &transientSnapshotReadFS{FS: l.cfg.FS}
	candidate := &store{cfg: Config{FS: fs}}

	for _, tc := range []struct {
		name string
		list string
		open string
	}{
		{name: "list image", list: dir},
		{name: "read metadata", open: fs.PathJoin(dir, "snapshot.metadata")},
		{name: "read image", open: fs.PathJoin(dir, fmt.Sprintf(snapshotPathPattern+".gbsnap", index))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs.failList, fs.failOpen = tc.list, tc.open
			valid, err := candidate.importCandidateValid(ctx, dir, shardID, index)
			require.False(t, valid)
			require.ErrorIs(t, err, os.ErrPermission)
			require.Equal(t, 1, l.snapshotMgr.Count(shardID, replicaID))
			_, err = fs.Stat(dir)
			require.NoError(t, err)
		})
	}
	fs.failList, fs.failOpen = "", ""
	valid, err := candidate.importCandidateValid(ctx, dir, shardID, index)
	require.NoError(t, err)
	require.True(t, valid)
	for _, identity := range []struct{ shard, index uint64 }{{shardID, index + 1}, {shardID + 1, index}} {
		valid, err := candidate.importCandidateValid(ctx, dir, identity.shard, identity.index)
		require.NoError(t, err)
		require.False(t, valid)
	}
	canceled, cancelValidation := context.WithCancel(ctx)
	cancelValidation()
	valid, err = candidate.importCandidateValid(canceled, dir, shardID, index)
	require.False(t, valid)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, l.snapshotMgr.Count(shardID, replicaID))
}

func TestTruncationProgressWithQuarantinedExport(t *testing.T) {
	cfg := getStoreTestConfig()
	fs := &partialCompletedRemovalFS{FS: cfg.FS}
	cfg.FS = fs
	cfg.TruncateInterval.Duration = time.Hour
	cfg.HAKeeperTruncateInterval.Duration = time.Hour
	l, err := getTestStore(func() Config { return cfg }, true, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.close()); vfs.ReportLeakedFD(fs.FS, t) })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.NoError(t, l.startHAKeeperReplica(1, map[uint64]dragonboat.Target{1: l.id()}, false))
	require.NoError(t, l.getOrExtendTNLease(ctx, 1, 100))
	export := func() uint64 {
		for range 10 {
			_, err := l.append(ctx, 1, getTestUserEntry())
			require.NoError(t, err)
		}
		require.NoError(t, l.processShardTruncateLog(ctx, 1))
		return l.snapshotMgr.NewestIndex(1, 2)
	}
	require.NoError(t, l.truncateLog(ctx, 1, 4))
	older := export()
	newer := export()
	require.Greater(t, newer, older)
	dir := l.snapshotMgr.snapshotPath(nodeID{1, 2}, snapshotIndex(newer))
	require.NoError(t, fs.Remove(fs.PathJoin(dir, fmt.Sprintf(snapshotPathPattern+".gbsnap", newer))))
	removing := dir + "-2.removing"
	fs.failPath.Store(removing)
	require.NoError(t, l.truncateLog(ctx, 1, newer))
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	require.Equal(t, older, l.shardSnapshotInfo.getTruncatedLsn(1))
	require.NoError(t, l.snapshotMgr.Init(1, 2))
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	_, err = fs.Stat(removing)
	require.NoError(t, err)
	fs.failPath.Store("")
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	_, err = fs.Stat(dir + "-2.removing")
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestSnapshotInitRecoversPartialCanonicalDirectories(t *testing.T) {
	fs := &transientSnapshotReadFS{FS: vfs.NewStrictMem()}
	cfg := &Config{FS: fs, SnapshotExportDir: "/exported"}
	mgr := newSnapshotManager(cfg)
	nid := nodeID{1, 2}
	for _, idx := range []snapshotIndex{100, 200, 300} {
		testPrepareSnapshot(t, mgr, nid, idx)
	}
	require.NoError(t, mgr.Init(1, 2))
	fs.failList = mgr.snapshotPath(nid, 200)
	require.ErrorIs(t, mgr.Init(1, 2), os.ErrPermission)
	require.Equal(t, 3, mgr.Count(1, 2))
	fs.failList = ""
	for _, idx := range []snapshotIndex{200, 300} {
		name := "snapshot.metadata"
		if idx == 300 {
			name = fmt.Sprintf(snapshotPathPattern+".gbsnap", idx)
		}
		dir := mgr.snapshotPath(nid, idx)
		require.NoError(t, fs.Remove(fs.PathJoin(dir, name)))
		if idx == 200 {
			flag, err := fs.Create(fs.PathJoin(dir, "dragonboat.snapshot.message"))
			require.NoError(t, err)
			require.NoError(t, flag.Close())
		}
	}
	require.NoError(t, mgr.Init(1, 2))
	require.Equal(t, 3, mgr.ExportSlotsUsed(1, 2))
	require.Equal(t, 1, mgr.Count(1, 2))
	mgr = newSnapshotManager(cfg)
	require.NoError(t, mgr.Init(1, 2))
	require.Equal(t, 1, mgr.Count(1, 2))
	require.Equal(t, 3, mgr.ExportSlotsUsed(1, 2))
	require.NoError(t, mgr.RetryRemovals(1, 2))
	require.Equal(t, 1, mgr.ExportSlotsUsed(1, 2))
	names, err := fs.List(mgr.exportPath(1, 2))
	require.NoError(t, err)
	require.Equal(t, []string{fmt.Sprintf(snapshotPathPattern, 100)}, names)
}

type importedSnapshotRenameFS struct {
	vfs.FS
	blocked atomic.Value // canonical source directory
}

func (fs *importedSnapshotRenameFS) Rename(from, to string) error {
	if fs.blocked.Load() == from {
		return os.ErrPermission
	}
	return fs.FS.Rename(from, to)
}

func TestImportedSnapshotCleanupWithNewerReplayGatedCandidate(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		t.Run(fmt.Sprintf("rename_still_blocked=%t", blocked), func(t *testing.T) {
			testImportedSnapshotCleanup(t, blocked)
		})
	}
}

func testImportedSnapshotCleanup(t *testing.T, keepBlocked bool) {
	cfg := getStoreTestConfig()
	reads := &snapshotRecoveryFS{FS: cfg.FS}
	fs := &importedSnapshotRenameFS{FS: reads}
	cfg.FS = fs
	cfg.TruncateInterval.Duration = time.Hour
	cfg.HAKeeperTruncateInterval.Duration = time.Hour
	cfg.MaxExportedSnapshot = 2
	l, err := getTestStore(func() Config { return cfg }, true, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		if l != nil {
			require.NoError(t, l.close())
		}
		vfs.ReportLeakedFD(fs, t)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, l.startHAKeeperReplica(1, map[uint64]dragonboat.Target{1: l.id()}, false))
	require.NoError(t, l.getOrExtendTNLease(ctx, 1, 100))
	export := func() uint64 {
		for range 10 {
			_, err := l.append(ctx, 1, getTestUserEntry())
			require.NoError(t, err)
		}
		require.NoError(t, l.exportSnapshot(ctx, 1, 2))
		return l.snapshotMgr.NewestIndex(1, 2)
	}
	older, newer := export(), export()
	_, err = l.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{UUID: "follower", ReplayedLsn: older})
	require.NoError(t, err)
	dir := l.snapshotMgr.snapshotPath(nodeID{1, 2}, snapshotIndex(older))
	fs.blocked.Store(dir)
	// A read error on the replay-gated export must not block the older import.
	reads.unreadable.Store(l.snapshotMgr.snapshotPath(nodeID{1, 2}, snapshotIndex(newer)))
	require.NoError(t, l.truncateLog(ctx, 1, newer))
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	require.Equal(t, older, l.shardSnapshotInfo.getTruncatedLsn(1))
	reads.unreadable.Store("")
	// Recover the candidate inventory and watermarks solely from disk.
	require.NoError(t, l.close())
	l, err = getTestStore(func() Config { return cfg }, false, nil)
	require.NoError(t, err)
	require.NoError(t, l.loadMetadata())
	require.NoError(t, l.startReplicas(ctx))
	readback, err := l.getTruncatedLsn(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, newer, readback)
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	require.NoError(t, l.processShardTruncateLog(expired, 1))
	require.Equal(t, newer, l.snapshotMgr.NewestIndex(1, 2))
	require.Equal(t, older, l.shardSnapshotInfo.getTruncatedLsn(1))
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	require.Equal(t, newer, l.snapshotMgr.NewestIndex(1, 2))
	if keepBlocked {
		_, err := l.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{UUID: "follower", ReplayedLsn: newer})
		require.NoError(t, err)
		require.NoError(t, l.processShardTruncateLog(ctx, 1))
		require.Equal(t, newer, l.shardSnapshotInfo.getTruncatedLsn(1))
		_, err = fs.Stat(dir)
		require.NoError(t, err)
		require.Zero(t, l.snapshotMgr.Count(1, 2))
		require.Equal(t, 1, l.snapshotMgr.ExportSlotsUsed(1, 2))
		return
	}
	fs.blocked.Store("")
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	_, err = fs.Stat(dir)
	require.ErrorIs(t, err, os.ErrNotExist)
	path, index := l.snapshotMgr.EvalImportSnapshot(1, 2, newer)
	require.NotEmpty(t, path)
	require.Equal(t, newer, index)
	require.Equal(t, older, l.shardSnapshotInfo.getTruncatedLsn(1))
}

func TestTruncationTimeoutCountsQuarantinedSlots(t *testing.T) {
	cfg := getStoreTestConfig()
	fs := &partialCompletedRemovalFS{FS: cfg.FS}
	cfg.FS = fs
	cfg.TruncateInterval.Duration = time.Hour
	cfg.HAKeeperTruncateInterval.Duration = time.Hour
	cfg.MaxExportedSnapshot = 3
	l, err := getTestStore(func() Config { return cfg }, true, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, l.close())
		vfs.ReportLeakedFD(fs, t)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, l.getOrExtendTNLease(ctx, 1, 100))
	var indexes [3]uint64
	for i := range indexes {
		_, err := l.append(ctx, 1, getTestUserEntry())
		require.NoError(t, err)
		require.NoError(t, l.exportSnapshot(ctx, 1, 2))
		indexes[i] = l.snapshotMgr.NewestIndex(1, 2)
	}
	dir := l.snapshotMgr.snapshotPath(nodeID{1, 2}, snapshotIndex(indexes[2]))
	fs.failPath.Store(dir + "-2.removing")
	dropped, err := l.snapshotMgr.DropInvalid(1, 2, indexes[2])
	require.NoError(t, err)
	require.True(t, dropped)
	require.Equal(t, 3, l.snapshotMgr.ExportSlotsUsed(1, 2))
	// An expired read deadline exercises the ordinary tick's timeout branch.
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	require.NoError(t, l.processShardTruncateLog(expired, 1))
	require.Equal(t, indexes[0], l.snapshotMgr.NewestIndex(1, 2))
	require.Equal(t, 2, l.snapshotMgr.ExportSlotsUsed(1, 2))
}

type snapshotRecoveryFS struct {
	vfs.FS
	unreadable atomic.Value // exported directory
	finalName  atomic.Value // Raft snapshot basename to fault after rename
	syncPath   atomic.Value // parent of that final directory
}

func (fs *snapshotRecoveryFS) List(path string) ([]string, error) {
	if fs.unreadable.Load() == path {
		return nil, os.ErrPermission
	}
	return fs.FS.List(path)
}

func (fs *snapshotRecoveryFS) Rename(from, to string) error {
	if err := fs.FS.Rename(from, to); err != nil {
		return err
	}
	if fs.finalName.CompareAndSwap(fs.PathBase(to), "") {
		fs.syncPath.Store(fs.PathDir(to))
	}
	return nil
}

type snapshotRecoveryDir struct {
	vfs.File
	fs   *snapshotRecoveryFS
	path string
}

func (d *snapshotRecoveryDir) Sync() error {
	if d.fs.syncPath.CompareAndSwap(d.path, "") {
		return os.ErrPermission
	}
	return d.File.Sync()
}

func (fs *snapshotRecoveryFS) OpenDir(path string) (vfs.File, error) {
	f, err := fs.FS.OpenDir(path)
	if err != nil || fs.syncPath.Load() != path {
		return f, err
	}
	return &snapshotRecoveryDir{File: f, fs: fs, path: path}, nil
}

func TestTruncationRestartsWithUnreadableMarkedExport(t *testing.T) {
	cfg := getServiceTestConfig()
	useTestRPCSocket(t, &cfg)
	fs := &snapshotRecoveryFS{FS: cfg.FS}
	cfg.FS = fs
	cfg.DisableWorkers = true
	cfg.TruncateInterval.Duration = time.Hour
	cfg.HAKeeperTruncateInterval.Duration = time.Hour
	s, err := NewService(cfg, newFS(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		if s != nil {
			require.NoError(t, s.Close())
		}
		vfs.ReportLeakedFD(fs, t)
	})
	members := map[uint64]string{1: s.ID()}
	require.NoError(t, s.store.startHAKeeperReplica(1, members, false))
	require.NoError(t, s.store.startReplica(1, 1, members, false))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, s.store.getOrExtendTNLease(ctx, 1, 100))
	_, err = s.store.append(ctx, 1, getTestUserEntry())
	require.NoError(t, err)
	require.NoError(t, s.store.exportSnapshot(ctx, 1, 1))
	idx := s.store.snapshotMgr.NewestIndex(1, 1)
	require.NotZero(t, idx)
	dir := s.store.snapshotMgr.snapshotPath(nodeID{1, 1}, snapshotIndex(idx))
	require.NoError(t, s.store.truncateLog(ctx, 1, idx))
	require.NoError(t, s.Close())
	s = nil
	// The exporter was interrupted between final rename and flag removal.
	flag, err := fs.Create(fs.PathJoin(dir, "dragonboat.snapshot.message"))
	require.NoError(t, err)
	require.NoError(t, flag.Close())
	fs.unreadable.Store(dir)
	s, err = NewService(cfg, newFS(), nil)
	require.NoError(t, err)
	require.Zero(t, s.store.snapshotMgr.Count(1, 1))
	require.Equal(t, 1, s.store.snapshotMgr.ExportSlotsUsed(1, 1))
	_, err = s.store.append(ctx, 1, getTestUserEntry())
	require.NoError(t, err)
	fs.unreadable.Store("")
	require.NoError(t, s.store.processShardTruncateLog(ctx, 1))
	require.Equal(t, idx, s.store.shardSnapshotInfo.getTruncatedLsn(1))
	require.Zero(t, s.store.snapshotMgr.ExportSlotsUsed(1, 1))
	_, err = fs.Stat(dir)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestTruncationRetainsExportUntilRaftInstallsIt(t *testing.T) {
	for _, limit := range []int{1, 2} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) { testUnconfirmedImport(t, limit) })
	}
}

func testUnconfirmedImport(t *testing.T, limit int) {
	cfg := getStoreTestConfig()
	cfg.MaxExportedSnapshot = limit
	fs := &snapshotRecoveryFS{FS: cfg.FS}
	cfg.FS = fs
	cfg.TruncateInterval.Duration = time.Hour
	cfg.HAKeeperTruncateInterval.Duration = time.Hour
	l, err := getTestStore(func() Config { return cfg }, true, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.close()); vfs.ReportLeakedFD(fs, t) })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, l.startHAKeeperReplica(1, map[uint64]string{1: l.id()}, false))
	require.NoError(t, l.getOrExtendTNLease(ctx, 1, 100))
	_, err = l.append(ctx, 1, getTestUserEntry())
	require.NoError(t, err)
	require.NoError(t, l.exportSnapshot(ctx, 1, 2))
	index := l.snapshotMgr.NewestIndex(1, 2)
	require.NotZero(t, index)
	require.NoError(t, l.truncateLog(ctx, 1, index))
	fs.finalName.Store(fmt.Sprintf(snapshotPathPattern, index))
	require.ErrorIs(t, l.processShardTruncateLog(ctx, 1), os.ErrPermission)
	// The retry encounters the existing Raft directory, but LogDB still
	// has no installed snapshot. The valid source must remain available.
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	require.Zero(t, l.shardSnapshotInfo.getTruncatedLsn(1))
	dir, retained := l.snapshotMgr.EvalImportSnapshot(1, 2, index)
	require.NotEmpty(t, dir)
	require.Equal(t, index, retained)
	if limit == 1 {
		// The sole export must survive while a follower still needs this index.
		_, err := l.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{UUID: "slow", ReplayedLsn: index})
		require.NoError(t, err)
		lsn, err := l.append(ctx, 1, getTestUserEntry())
		require.NoError(t, err)
		require.NoError(t, l.truncateLog(ctx, 1, lsn))
		require.NoError(t, l.processShardTruncateLog(ctx, 1))
		require.Equal(t, index, l.snapshotMgr.NewestIndex(1, 2))
		_, err = l.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{UUID: "slow", ReplayedLsn: lsn})
		require.NoError(t, err)
		require.NoError(t, l.processShardTruncateLog(ctx, 1))
	}
	replacement := l.snapshotMgr.NewestIndex(1, 2)
	require.Greater(t, replacement, index)
	require.NoError(t, l.truncateLog(ctx, 1, replacement))
	if limit == 1 {
		_, err = l.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{UUID: "slow", ReplayedLsn: replacement})
		require.NoError(t, err)
	}
	marker, err := l.append(ctx, 1, getTestUserEntry())
	require.NoError(t, err)
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	installed, err := l.installedSnapshotIndex(1, 2)
	require.NoError(t, err)
	require.Equal(t, replacement, installed)
	records, _, err := l.queryLog(ctx, 1, marker, 1<<20)
	require.NoError(t, err)
	require.NotEmpty(t, records)
	require.Equal(t, marker, records[0].Lsn)
}

func TestTruncationKeepsExportAfterReceivingRaftSnapshot(t *testing.T) {
	logger, _ := captureLogger()
	s1, s2, s3, c1, c2, c3 := buildZombieCluster(t, logger)
	t.Cleanup(func() {
		for _, s := range []*Service{s1, s2, s3} {
			if s != nil {
				require.NoError(t, s.Close())
			}
		}
		for _, c := range []Config{c1, c2, c3} {
			vfs.ReportLeakedFD(c.FS, t)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	members := map[uint64]string{1: s1.ID(), 2: s2.ID(), 3: s3.ID()}
	for i, s := range []*Service{s1, s2, s3} {
		require.NoError(t, s.store.startReplica(1, uint64(i+1), members, false))
	}
	require.NoError(t, s1.store.getOrExtendTNLease(ctx, 1, 100))
	appendRecords := func() {
		for range 10 {
			_, err := s1.store.append(ctx, 1, getTestUserEntry())
			require.NoError(t, err)
		}
	}
	appendRecords()
	require.NoError(t, s3.store.exportSnapshot(ctx, 1, 3))
	a := s3.store.snapshotMgr.NewestIndex(1, 3)
	require.NotZero(t, a)
	require.NoError(t, s3.Close())
	s3 = nil
	appendRecords()
	// Both possible leaders compact past the stopped replica's last entry.
	for _, s := range []*Service{s1, s2} {
		_, err := s.store.getTruncatedLsn(ctx, 1)
		require.NoError(t, err)
		c, err := s.store.nh.SyncRequestSnapshot(ctx, 1, dragonboat.SnapshotOption{OverrideCompactionOverhead: true})
		require.NoError(t, err)
		require.Greater(t, c, a)
		reader, err := s.store.nh.GetLogReader(1)
		require.NoError(t, err)
		require.Eventually(t, func() bool { first, _ := reader.GetRange(); return first > a+1 }, 5*time.Second, 20*time.Millisecond)
	}
	c3.MaxExportedSnapshot = 2
	s3 = restartService3(t, c3, logger)
	var received uint64
	require.Eventually(t, func() bool {
		idx, err := s3.store.installedSnapshotIndex(1, 3)
		if err == nil {
			received = idx
		}
		return received > a
	}, 10*time.Second, 20*time.Millisecond)
	// Raft transport may still be reconnecting after restart. A read-index
	// request issued during that transition can time out even after the
	// replica is ready to serve the next request.
	waitForRead := func(s *Service) {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			probe, cancelProbe := context.WithTimeout(ctx, time.Second)
			defer cancelProbe()
			_, err := s.store.getTruncatedLsn(probe, 1)
			assert.NoError(c, err)
		}, 15*time.Second, 100*time.Millisecond)
	}
	appendRecords()
	waitForRead(s3)
	require.NoError(t, s3.store.exportSnapshot(ctx, 1, 3))
	b := s3.store.snapshotMgr.NewestIndex(1, 3)
	require.Greater(t, b, received)
	require.NoError(t, s3.Close())
	s3 = nil
	s3 = restartService3(t, c3, logger)
	waitForRead(s3)
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	require.NoError(t, s3.store.processShardTruncateLog(expired, 1))
	require.Equal(t, received, s3.store.shardSnapshotInfo.getTruncatedLsn(1))
	require.Equal(t, b, s3.store.snapshotMgr.NewestIndex(1, 3))
	require.Equal(t, 1, s3.store.snapshotMgr.ExportSlotsUsed(1, 3))
}

func TestTimeoutDropRetriesParentSync(t *testing.T) {
	cfg := getStoreTestConfig()
	fs := &snapshotRecoveryFS{FS: cfg.FS}
	cfg.FS = fs
	cfg.TruncateInterval.Duration = time.Hour
	l, err := getTestStore(func() Config { return cfg }, true, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.close()); vfs.ReportLeakedFD(fs, t) })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, l.getOrExtendTNLease(ctx, 1, 100))
	var indexes [2]uint64
	for i := range indexes {
		_, err := l.append(ctx, 1, getTestUserEntry())
		require.NoError(t, err)
		require.NoError(t, l.exportSnapshot(ctx, 1, 2))
		indexes[i] = l.snapshotMgr.NewestIndex(1, 2)
	}
	fs.finalName.Store(fmt.Sprintf(snapshotPathPattern+"-2.removing", indexes[1]))
	l.dropNewestOnTimeout(1, 2)
	require.Equal(t, indexes[0], l.shardSnapshotInfo.getSnapshotIndex(1))
	require.Equal(t, 2, l.snapshotMgr.ExportSlotsUsed(1, 2))
	l.dropNewestOnTimeout(1, 2)
	require.Equal(t, indexes[0], l.snapshotMgr.NewestIndex(1, 2))
	require.NoError(t, l.snapshotMgr.RetryRemovals(1, 2))
	require.Equal(t, 1, l.snapshotMgr.ExportSlotsUsed(1, 2))
}

type watermarkChangeFS struct {
	vfs.FS
	image  atomic.Value
	onOpen func()
}

func (fs *watermarkChangeFS) Open(path string, opts ...vfs.OpenOption) (vfs.File, error) {
	if fs.image.CompareAndSwap(path, "") {
		fs.onOpen()
	}
	return fs.FS.Open(path, opts...)
}

func TestTruncationRechecksReplayLimitAfterImageValidation(t *testing.T) {
	cfg := getStoreTestConfig()
	fs := &watermarkChangeFS{FS: cfg.FS}
	cfg.FS = fs
	cfg.TruncateInterval.Duration = time.Hour
	cfg.HAKeeperTruncateInterval.Duration = time.Hour
	l, err := getTestStore(func() Config { return cfg }, true, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.close()) })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, l.startHAKeeperReplica(1, map[uint64]string{1: l.id()}, false))
	require.NoError(t, l.getOrExtendTNLease(ctx, 1, 100))
	low, err := l.append(ctx, 1, getTestUserEntry())
	require.NoError(t, err)
	needed, err := l.append(ctx, 1, getTestUserEntry())
	require.NoError(t, err)
	_, err = l.append(ctx, 1, getTestUserEntry())
	require.NoError(t, err)
	require.NoError(t, l.exportSnapshot(ctx, 1, 2))
	high := l.snapshotMgr.NewestIndex(1, 2)
	require.NoError(t, l.truncateLog(ctx, 1, high))
	dir := l.snapshotMgr.snapshotPath(nodeID{1, 2}, snapshotIndex(high))
	fs.onOpen = func() {
		_, err := l.addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{UUID: "slow", ReplayedLsn: low})
		require.NoError(t, err)
	}
	fs.image.Store(fs.PathJoin(dir, fmt.Sprintf(snapshotPathPattern+".gbsnap", high)))
	require.NoError(t, l.processShardTruncateLog(ctx, 1))
	require.Equal(t, "", fs.image.Load())
	installed, err := l.installedSnapshotIndex(1, 2)
	require.NoError(t, err)
	require.LessOrEqual(t, installed, low)
	records, _, err := l.queryLog(ctx, 1, needed, 1<<20)
	require.NoError(t, err)
	require.NotEmpty(t, records)
	require.Equal(t, needed, records[0].Lsn)
}

func TestExportRegistrationRetriesDirectoryRead(t *testing.T) {
	fs := &transientSnapshotReadFS{FS: vfs.NewStrictMem()}
	mgr := newSnapshotManager(&Config{FS: fs, SnapshotExportDir: "/exported"})
	nid := nodeID{1, 2}
	require.NoError(t, mgr.Init(1, 2))
	testPrepareSnapshot(t, mgr, nid, 10)
	fs.failList = mgr.snapshotPath(nid, 10)
	require.ErrorIs(t, mgr.Add(1, 2, 10), os.ErrPermission)
	require.Equal(t, 1, mgr.ExportSlotsUsed(1, 2))
	fs.failList = ""
	require.NoError(t, mgr.RetryRemovals(1, 2))
	require.Equal(t, uint64(10), mgr.NewestIndex(1, 2))
	require.Equal(t, 1, mgr.ExportSlotsUsed(1, 2))
}
