// Copyright 2021 - 2024 Matrix Origin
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

package rpc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

type checkpointRunnerWithMax struct {
	checkpoint.Runner
	entry   *checkpoint.CheckpointEntry
	entries []*checkpoint.CheckpointEntry
}

func (r *checkpointRunnerWithMax) MaxCheckpoint() *checkpoint.CheckpointEntry {
	return r.entry
}

func (r *checkpointRunnerWithMax) GetAllCheckpoints() []*checkpoint.CheckpointEntry {
	if r.entries != nil {
		return r.entries
	}
	return r.Runner.GetAllCheckpoints()
}

type checkpointDataFailingFileService struct {
	fileservice.FileService
	failPath string
	err      error
	failures atomic.Int64
}

func (fs *checkpointDataFailingFileService) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if vector.FilePath == fs.failPath {
		fs.failures.Add(1)
		return fs.err
	}
	return fs.FileService.Read(ctx, vector)
}

// TestHandleTTLChecker exercises the disk-cleaner TTL checker predicate built
// by HandleDiskCleaner: a checkpoint within the TTL window is protected
// (returns false), an older one is consumable (returns true). The cutoff is
// derived from the engine's HLC clock.
func TestHandleTTLChecker(t *testing.T) {
	h := mockTAEHandle(context.Background(), t, &options.Options{})

	chk := h.ttlChecker(time.Hour)

	// endTS within the TTL window (just now) -> protected.
	recent := checkpoint.NewCheckpointEntry("", types.TS{}, h.db.TxnMgr.Now(), checkpoint.ET_Incremental)
	require.False(t, chk(recent))

	// endTS far older than the TTL cutoff -> consumable.
	old := checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(1, 0), checkpoint.ET_Incremental)
	require.True(t, chk(old))
}

func TestHandleBackup(t *testing.T) {
	h := mockTAEHandle(context.Background(), t, &options.Options{})

	// The success path must not encode a machine-speed assumption as the
	// request's flush deadline. The outer context bounds the test itself while
	// HandleBackup remains responsible for completing all checkpoint phases.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	req := &cmd_util.Checkpoint{}
	resp := &api.SyncLogTailResp{}

	cb, err := h.HandleBackup(ctx, txn.TxnMeta{}, req, resp)
	require.NoError(t, err)
	require.NotEmpty(t, resp.CkpLocation)
	if cb != nil {
		cb()
	}
}

func TestContextForBackupCheckpoint(t *testing.T) {
	t.Run("inherit caller cancellation without an explicit timeout", func(t *testing.T) {
		parent, cancelParent := context.WithCancel(context.Background())
		ctx, cancel := contextForBackupCheckpoint(parent, 0)
		defer cancel()

		_, hasDeadline := ctx.Deadline()
		require.False(t, hasDeadline)

		cancelParent()
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	})

	t.Run("honor an explicit timeout", func(t *testing.T) {
		ctx, cancel := contextForBackupCheckpoint(context.Background(), time.Minute)
		defer cancel()

		deadline, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline)
		require.WithinDuration(t, time.Now().Add(time.Minute), deadline, time.Second)
	})
}

func TestTryGetChangedListFromTableIDBatchReadsCompleteIndex(t *testing.T) {
	h := mockTAEHandle(context.Background(), t, &options.Options{})

	end := h.db.TxnMgr.Now()
	start := types.BuildTS(end.Physical()-time.Hour.Nanoseconds(), 0)
	rowCount := logtail.BatchRowCountThreshold + 17
	locations, err := logtail.MockTableIDBatch(
		context.Background(),
		start,
		end,
		64,
		rowCount,
		h.m,
		h.db.Runtime.Fs,
	)
	require.NoError(t, err)

	historyStart, historyEnd, historyKnown, err := logtail.ReadTableIDHistoryRange(
		context.Background(), locations, h.m, h.db.Runtime.Fs,
	)
	require.NoError(t, err)
	require.True(t, historyKnown)
	require.Equal(t, start, historyStart)
	require.Equal(t, end, historyEnd)

	acceptAll := func([]uint64, uint64, types.TS, types.TS) bool { return true }
	_, _, _, _, ok := tryGetChangedListFromTableIDBatch(
		context.Background(), start.Prev(), end, locations, h.Handle, acceptAll,
	)
	require.False(t, ok, "an index must not be trusted before its declared history range")
	_, _, _, _, ok = tryGetChangedListFromTableIDBatch(
		context.Background(), start, end.Next(), locations, h.Handle, acceptAll,
	)
	require.False(t, ok, "an index must not be trusted past its declared history range")

	accIDs, dbIDs, tableIDs, oldest, ok := tryGetChangedListFromTableIDBatch(
		context.Background(), start, end, locations, h.Handle, acceptAll,
	)
	require.True(t, ok)
	require.Equal(t, start, oldest)
	require.Len(t, accIDs, rowCount)
	require.Len(t, dbIDs, rowCount)
	require.Len(t, tableIDs, rowCount)
	require.Equal(t, uint64(1000), tableIDs[0])
	require.Equal(t, uint64(1000+rowCount-1), tableIDs[rowCount-1])
}

func TestTableIDRangeIntersectsWindow(t *testing.T) {
	from := types.BuildTS(100, 0)
	to := types.BuildTS(200, 0)
	tests := []struct {
		name       string
		start, end types.TS
		want       bool
	}{
		{"historical range", types.BuildTS(10, 0), types.BuildTS(99, 0), false},
		{"ends at lower bound", types.BuildTS(10, 0), from, true},
		{"spans the window", types.BuildTS(10, 0), types.BuildTS(210, 0), true},
		{"within the window", types.BuildTS(120, 0), types.BuildTS(180, 0), true},
		{"starts at upper bound", to, types.BuildTS(210, 0), true},
		{"future range", types.BuildTS(201, 0), types.BuildTS(210, 0), false},
		{"invalid range", types.BuildTS(150, 0), types.BuildTS(140, 0), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, tableIDRangeIntersectsWindow(tt.start, tt.end, from, to))
		})
	}
}

func TestHandleGetChangedTableListCollectChangedUsesIndexWindow(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, &options.Options{})

	historyEnd := h.db.TxnMgr.Now()
	historyStart := types.BuildTS(historyEnd.Physical()-time.Hour.Nanoseconds(), 0)
	locations, err := logtail.MockTableIDBatch(ctx, historyStart, historyEnd, 64, 1, h.m, h.db.Runtime.Fs)
	require.NoError(t, err)

	entry := checkpoint.NewCheckpointEntry("", types.TS{}, historyEnd.Next(), checkpoint.ET_Global)
	entry.SetTableIDLocation(locations)
	h.db.BGCheckpointRunner = &checkpointRunnerWithMax{Runner: h.db.BGCheckpointRunner, entry: entry}

	from := historyStart.Next().ToTimestamp()
	to := historyEnd.ToTimestamp()
	req := &cmd_util.GetChangedTableListReq{
		Type: cmd_util.CollectChanged,
		TS:   []*timestamp.Timestamp{&from, &to},
	}
	resp := &cmd_util.GetChangedTableListResp{}
	_, err = h.HandleGetChangedTableList(ctx, txn.TxnMeta{}, req, resp)
	require.NoError(t, err)
	require.Equal(t, historyStart.ToTimestamp(), *resp.Oldest)
	require.Contains(t, resp.TableIds, uint64(1000))
}

// A legacy checkpoint has no table-ID index, so its data must be read before
// the handler can publish a complete changed-table list.
func TestHandleGetChangedTableListLegacyCheckpointReadError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	fs := h.db.Runtime.Fs

	cat := catalog.MockCatalog(nil)
	t.Cleanup(func() { require.NoError(t, cat.Close()) })
	dbEntry, err := cat.CreateDBEntry("checkpoint_read_error", "", "", nil)
	require.NoError(t, err)
	// Database resolution belongs to the live handle; the checkpoint fixture
	// itself needs no table storage or background merge work.
	liveDB, err := h.db.Catalog.CreateDBEntry("checkpoint_read_error", "", "", nil)
	require.NoError(t, err)
	require.Equal(t, dbEntry.ID, liveDB.ID)
	table, err := dbEntry.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)
	addObject := func(ts types.TS) {
		stats := objectio.NewObjectStats()
		require.NoError(t, objectio.SetObjectStatsObjectName(stats, objectio.MockObjectName()))
		_, err := table.CreateCommittedObject(ts, &objectio.CreateObjOpt{Stats: stats}, nil)
		require.NoError(t, err)
	}
	writeCheckpoint := func(start, end types.TS) (*checkpoint.CheckpointEntry, string) {
		collector := logtail.NewBaseCollector_V2(start, end, 0, fs)
		defer collector.Close()
		require.NoError(t, collector.Collect(cat))
		data := collector.OrphanData()
		defer data.Close()
		location, _, err := data.Sync(ctx, fs)
		require.NoError(t, err)
		reader, err := logtail.GetCheckpointReader(ctx, h.db.Runtime.SID(), fs, location, logtail.CheckpointCurrentVersion)
		require.NoError(t, err)
		require.Len(t, reader.GetLocations(), 1)
		entry := checkpoint.NewCheckpointEntry(h.db.Runtime.SID(), start, end, checkpoint.ET_Incremental,
			checkpoint.WithStateEntryOption(checkpoint.ST_Finished))
		entry.SetLocation(location, objectio.Location{})
		indexLocations := entry.GetTableIDLocation()
		require.Zero(t, indexLocations.Len(), "exercise the legacy data fallback")
		return entry, reader.GetLocations()[0].Name().UnsafeString()
	}

	from, middle, to := types.BuildTS(1, 0), types.BuildTS(2, 0), types.BuildTS(3, 0)
	addObject(from)
	first, firstPath := writeCheckpoint(from, middle)
	addObject(middle)
	second, secondPath := writeCheckpoint(middle, to)
	originalRunner := h.db.BGCheckpointRunner
	h.db.BGCheckpointRunner = &checkpointRunnerWithMax{
		Runner: originalRunner, entry: second, entries: []*checkpoint.CheckpointEntry{first, second},
	}
	t.Cleanup(func() { h.db.BGCheckpointRunner = originalRunner })

	readErr := errors.New("checkpoint data read failure")
	for _, test := range []struct {
		name        string
		failPath    string
		wantPartial bool
	}{
		{name: "successful complete list"},
		{name: "first data read fails", failPath: firstPath},
		{name: "data read fails after partial list", failPath: secondPath, wantPartial: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			failingFS := &checkpointDataFailingFileService{FileService: fs, failPath: test.failPath, err: readErr}
			h.db.Runtime.Fs = failingFS
			t.Cleanup(func() { h.db.Runtime.Fs = fs })
			_, _, tableIDs, _, checkpointErr := getChangedListFromCheckpoints(ctx, from, to, h.Handle,
				func(existing []uint64, tableID uint64, _ types.TS) bool {
					return len(existing) == 0 && tableID == table.ID
				},
				func([]uint64, uint64, types.TS, types.TS) bool { return false })

			fromTS, toTS := from.ToTimestamp(), to.ToTimestamp()
			resp := &cmd_util.GetChangedTableListResp{}
			failuresBefore := failingFS.failures.Load()
			_, err := h.HandleGetChangedTableList(ctx, txn.TxnMeta{}, &cmd_util.GetChangedTableListReq{
				Type: cmd_util.CollectChanged, TS: []*timestamp.Timestamp{&fromTS, &toTS},
			}, resp)
			if test.failPath == "" {
				require.NoError(t, err)
				require.Equal(t, []uint64{table.ID}, resp.TableIds)
				require.Equal(t, []uint64{dbEntry.ID}, resp.DatabaseIds)
			} else {
				require.ErrorIs(t, err, readErr)
				require.Greater(t, failingFS.failures.Load(), failuresBefore, "the handler reached the failing data read")
				require.Empty(t, resp.TableIds, "a failed read must not publish an empty or partial list as success")
				require.Empty(t, resp.DatabaseIds)
				require.Empty(t, resp.AccIds)
				require.Nil(t, resp.Oldest)
			}

			if test.failPath == "" {
				require.NoError(t, checkpointErr)
				require.Equal(t, []uint64{table.ID}, tableIDs)
			} else {
				require.ErrorIs(t, checkpointErr, readErr)
				if test.wantPartial {
					require.Equal(t, []uint64{table.ID}, tableIDs, "a previous checkpoint was read before the error")
				} else {
					require.Empty(t, tableIDs)
				}
			}
		})
	}
}

func TestHandleDiskCleanerStartGC(t *testing.T) {
	ioutil.Start("")
	for _, tc := range []struct {
		name     string
		disabled bool
	}{{"enabled", false}, {"disabled", true}} {
		t.Run(tc.name, func(t *testing.T) {
			opts := &options.Options{GCCfg: &options.GCCfg{DisableGC: tc.disabled}}
			engine, err := db.Open(t.Context(), t.TempDir(), opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, engine.Close()) }()
			h := &Handle{db: engine}
			diskJob := func() *tasks.CancelableJob { return engine.CronJobs.GetJob(db.CronJobs_Name_GCDisk) }
			checkpointJob := engine.CronJobs.GetJob(db.CronJobs_Name_GCCheckpoint)
			require.NotNil(t, checkpointJob)
			runCommand := func(op string) error {
				t.Helper()
				resp := &api.TNStringResponse{}
				done := make(chan error, 1)
				go func() {
					cb, err := h.HandleDiskCleaner(t.Context(), txn.TxnMeta{}, &cmd_util.DiskCleaner{Op: op}, resp)
					if cb != nil {
						cb()
					}
					done <- err
				}()
				select {
				case err := <-done:
					if err == nil {
						require.Equal(t, "OK", resp.ReturnStr)
					}
					return err
				case <-time.After(5 * time.Second):
					t.Fatalf("%s did not complete", op)
					return nil
				}
			}
			require.Equal(t, !tc.disabled, diskJob() != nil)
			require.NoError(t, runCommand(cmd_util.StopGC))
			require.Nil(t, diskJob())
			require.NoError(t, runCommand(cmd_util.StartGC))
			if tc.disabled {
				require.NoError(t, runCommand(cmd_util.StartGC))
				require.Nil(t, diskJob())
			} else {
				job := diskJob()
				require.NotNil(t, job)
				require.ErrorIs(t, runCommand(cmd_util.StartGC), tasks.DuplicateJobErr)
				require.Same(t, job, diskJob())
			}
			require.Same(t, checkpointJob, engine.CronJobs.GetJob(db.CronJobs_Name_GCCheckpoint))
			require.NoError(t, db.CheckCronJobs(engine, db.DBTxnMode_Write))
		})
	}
}

func TestHandleDiskCleaner_AddCheckerTTL(t *testing.T) {
	h := mockTAEHandle(context.Background(), t, &options.Options{})

	resp := &api.TNStringResponse{}

	// valid ttl
	req := &cmd_util.DiskCleaner{
		Op:    cmd_util.AddChecker,
		Key:   cmd_util.CheckerKeyTTL,
		Value: "2h",
	}
	cb, err := h.HandleDiskCleaner(context.Background(), txn.TxnMeta{}, req, resp)
	require.NoError(t, err)
	if cb != nil {
		cb()
	}

	// invalid ttl
	req.Value = "invalid"
	_, err = h.HandleDiskCleaner(context.Background(), txn.TxnMeta{}, req, resp)
	require.Error(t, err)

	// less than 1 hour
	req.Value = "30m"
	_, err = h.HandleDiskCleaner(context.Background(), txn.TxnMeta{}, req, resp)
	require.Error(t, err)
}

func TestHandleDiskCleaner_AddCheckerMinTS(t *testing.T) {
	h := mockTAEHandle(context.Background(), t, &options.Options{})

	resp := &api.TNStringResponse{}

	// valid minTS
	req := &cmd_util.DiskCleaner{
		Op:    cmd_util.AddChecker,
		Key:   cmd_util.CheckerKeyMinTS,
		Value: "1234567890-1",
	}
	cb, err := h.HandleDiskCleaner(context.Background(), txn.TxnMeta{}, req, resp)
	require.NoError(t, err)
	if cb != nil {
		cb()
	}

	// invalid format
	req.Value = "1234567890"
	_, err = h.HandleDiskCleaner(context.Background(), txn.TxnMeta{}, req, resp)
	require.Error(t, err)

	// invalid time
	req.Value = "invalid-1"
	_, err = h.HandleDiskCleaner(context.Background(), txn.TxnMeta{}, req, resp)
	require.Error(t, err)

	// invalid logic time
	req.Value = "1234567890-invalid"
	_, err = h.HandleDiskCleaner(context.Background(), txn.TxnMeta{}, req, resp)
	require.Error(t, err)
}

func TestHandleBackupProtectionBusy(t *testing.T) {
	h := mockTAEHandle(t.Context(), t, &options.Options{})
	require.NoError(t, h.db.DiskCleaner.FlushQueue(t.Context()))
	c := h.db.DiskCleaner.GetCleaner()
	ts := types.BuildTS(100, 0)
	require.NoError(t, c.SetBackupProtection(ts))
	defer c.RemoveBackupProtection()

	// An active lease must not let add_checker bypass the mutation barrier.
	tasks := c.(interface {
		StartMutationTask(string)
		StopMutationTask()
	})
	tasks.StartMutationTask("gc-process")
	defer tasks.StopMutationTask()
	req := &cmd_util.DiskCleaner{Op: cmd_util.AddChecker, Key: cmd_util.CheckerKeyBackup, Value: "200-0"}
	_, err := h.HandleDiskCleaner(t.Context(), txn.TxnMeta{}, req, &api.TNStringResponse{})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrGCIsRunning), "%v", err)
	got, _, active := c.GetBackupProtection()
	require.True(t, active)
	require.Equal(t, ts, got)
}

func TestHandleBackupProtectionOwnership(t *testing.T) {
	h := mockTAEHandle(t.Context(), t, &options.Options{})
	require.NoError(t, h.db.DiskCleaner.FlushQueue(t.Context()))
	cleaner := h.db.DiskCleaner.GetCleaner()
	send := func(op, key, value string) error {
		resp := &api.TNStringResponse{}
		_, err := h.HandleDiskCleaner(t.Context(), txn.TxnMeta{}, &cmd_util.DiskCleaner{Op: op, Key: key, Value: value}, resp)
		if err == nil {
			require.Equal(t, "OK", resp.ReturnStr)
		} else {
			require.NotEqual(t, "OK", resp.ReturnStr)
		}
		return err
	}
	// Keep the historical command pair usable without allowing it to release
	// a named lease, or a malformed owner to alias the legacy entry.
	require.NoError(t, send(cmd_util.AddChecker, cmd_util.CheckerKeyBackup, "100-0"))
	for _, op := range []string{cmd_util.RegisterBackupProtection, cmd_util.RenewBackupProtection, cmd_util.UnregisterBackupProtection} {
		for _, bad := range []string{"", "invalid", types.Uuid{}.String()} {
			require.Error(t, send(op, "", bad))
		}
	}
	ts, _, active := cleaner.GetBackupProtection()
	require.True(t, active)
	require.Equal(t, types.BuildTS(100, 0), ts)
	owner := types.Uuid{1}.String()
	require.Error(t, send(cmd_util.RenewBackupProtection, "", owner))
	require.NoError(t, send(cmd_util.RegisterBackupProtection, "", owner))
	require.NoError(t, send(cmd_util.RemoveChecker, cmd_util.CheckerKeyBackup, ""))
	require.NoError(t, send(cmd_util.RenewBackupProtection, "", owner))
	require.NoError(t, send(cmd_util.UnregisterBackupProtection, "", owner))
	require.NoError(t, send(cmd_util.UnregisterBackupProtection, "", owner))
	require.Error(t, send(cmd_util.RenewBackupProtection, "", owner))
	_, _, active = cleaner.GetBackupProtection()
	require.False(t, active)
}

type manualGCFlusher struct {
	checkpoint.Flusher
	calls []types.TS
	err   error
}

func (f *manualGCFlusher) ForceFlush(_ context.Context, ts types.TS) error {
	f.calls = append(f.calls, ts)
	return f.err
}

func TestManualGCObservesReadersWithoutFencing(t *testing.T) {
	ctx := t.Context()
	oldest := types.BuildTS(time.Now().Add(-time.Second).UnixNano(), 17)
	incomplete := errors.New("incomplete reader set")
	flushErr := errors.New("checkpoint flush failed")
	for _, tc := range []struct {
		name string
		ts   types.TS
		err  error
	}{
		{"all idle", types.TS{}, nil},
		{"partial result", oldest, incomplete},
		{"oldest reader", oldest, nil},
		{"invalid", types.BuildTS(-1, 0), nil},
		{"future", types.MaxTs(), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &manualGCFlusher{err: flushErr}
			calls := 0
			opts := &options.Options{
				MinActiveSnapshot: func(context.Context, types.TS) (types.TS, error) {
					t.Fatal("manual target selection must not fence remote readers")
					return types.TS{}, nil
				},
				ObserveGCReaders: func(got context.Context) (types.TS, error) {
					calls++
					require.Equal(t, ctx, got)
					return tc.ts, tc.err
				},
			}
			h := &Handle{db: &db.DB{Opts: opts, BGFlusher: f}}
			resp := &api.TNStringResponse{}
			_, err := h.HandleDiskCleaner(ctx, txn.TxnMeta{}, &cmd_util.DiskCleaner{Op: cmd_util.ForceGC}, resp)
			require.Equal(t, 1, calls)
			switch {
			case tc.err != nil:
				require.ErrorIs(t, err, tc.err)
				require.Empty(t, f.calls)
				require.Contains(t, resp.ReturnStr, incomplete.Error())
			case tc.ts.IsEmpty():
				require.NoError(t, err)
				require.Empty(t, f.calls)
				require.Equal(t, "OK", resp.ReturnStr)
			case tc.ts != oldest:
				require.ErrorContains(t, err, "invalid manual GC snapshot")
				require.Empty(t, f.calls)
			default:
				require.ErrorIs(t, err, flushErr)
				require.Equal(t, []types.TS{oldest}, f.calls)
			}
		})
	}
	for _, opts := range []*options.Options{
		nil, {},
		{ObserveGCReaders: func(context.Context) (types.TS, error) { return oldest, nil }},
		{MinActiveSnapshot: func(context.Context, types.TS) (types.TS, error) { return oldest, nil }},
	} {
		h := &Handle{db: &db.DB{Opts: opts}}
		_, err := h.HandleDiskCleaner(ctx, txn.TxnMeta{}, &cmd_util.DiskCleaner{Op: cmd_util.ForceGC}, &api.TNStringResponse{})
		require.ErrorContains(t, err, "requires TN reader protection")
	}
}
