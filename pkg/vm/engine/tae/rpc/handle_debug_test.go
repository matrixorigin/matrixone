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
	"testing"
	"time"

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
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/stretchr/testify/require"
)

type checkpointRunnerWithMax struct {
	checkpoint.Runner
	entry *checkpoint.CheckpointEntry
}

func (r *checkpointRunnerWithMax) MaxCheckpoint() *checkpoint.CheckpointEntry {
	return r.entry
}

func (r *checkpointRunnerWithMax) GetAllCheckpoints() []*checkpoint.CheckpointEntry {
	if r.entry != nil {
		return []*checkpoint.CheckpointEntry{r.entry}
	}
	return r.Runner.GetAllCheckpoints()
}

type checkpointDataFailingFileService struct {
	fileservice.FileService
	failPath string
}

func (fs *checkpointDataFailingFileService) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if vector.FilePath == fs.failPath {
		return errors.New("checkpoint data read failure")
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
	defer func() { require.NoError(t, h.HandleClose(context.Background())) }()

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
	defer func() { require.NoError(t, h.HandleClose(ctx)) }()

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

func TestGetChangedListFromCheckpointsPropagatesDataReadError(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, &options.Options{})
	defer func() { require.NoError(t, h.HandleClose(ctx)) }()

	fs := h.db.Runtime.Fs
	cat := catalog.MockCatalog(nil)
	defer cat.Close()
	dbEntry, err := cat.CreateDBEntry("debug_test", "", "", nil)
	require.NoError(t, err)
	table, err := dbEntry.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)
	stats := objectio.NewObjectStats()
	require.NoError(t, objectio.SetObjectStatsObjectName(stats, objectio.MockObjectName()))
	_, err = table.CreateCommittedObject(
		types.BuildTS(1, 0),
		&objectio.CreateObjOpt{Stats: stats},
		nil,
	)
	require.NoError(t, err)

	collector := logtail.NewBaseCollector_V2(types.TS{}, types.BuildTS(3, 0), 0, fs)
	defer collector.Close()
	require.NoError(t, collector.Collect(cat))
	data := collector.OrphanData()
	defer data.Close()
	location, _, err := data.Sync(ctx, fs)
	require.NoError(t, err)
	reader, err := logtail.GetCheckpointReader(
		ctx, h.db.Runtime.SID(), fs, location, logtail.CheckpointCurrentVersion,
	)
	require.NoError(t, err)
	require.NotEmpty(t, reader.GetLocations())

	entry := checkpoint.NewCheckpointEntry(
		h.db.Runtime.SID(),
		types.BuildTS(1, 0),
		types.BuildTS(3, 0),
		checkpoint.ET_Incremental,
		checkpoint.WithStateEntryOption(checkpoint.ST_Finished),
	)
	entry.SetLocation(location, objectio.Location{})
	h.db.BGCheckpointRunner = &checkpointRunnerWithMax{
		Runner: h.db.BGCheckpointRunner,
		entry:  entry,
	}
	h.db.Runtime.Fs = &checkpointDataFailingFileService{
		FileService: fs,
		failPath:    reader.GetLocations()[0].Name().UnsafeString(),
	}

	_, _, _, _, err = getChangedListFromCheckpoints(
		ctx,
		types.BuildTS(1, 0),
		types.BuildTS(3, 0),
		h.Handle,
		func([]uint64, uint64, types.TS) bool { return true },
		func([]uint64, uint64, types.TS, types.TS) bool { return false },
	)
	require.ErrorContains(t, err, "checkpoint data read failure")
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
	defer h.HandleClose(context.Background())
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
	require.ErrorContains(t, err, "retry backup")
	got, _, active := c.GetBackupProtection()
	require.True(t, active)
	require.Equal(t, ts, got)
}

func TestHandleBackupProtectionOwnership(t *testing.T) {
	h := mockTAEHandle(t.Context(), t, &options.Options{})
	defer h.HandleClose(context.Background())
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

func TestManualGCUsesMinActiveSnapshot(t *testing.T) {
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &manualGCFlusher{err: flushErr}
			calls := 0
			opts := &options.Options{MinActiveSnapshot: func(got context.Context) (types.TS, error) {
				calls++
				require.Equal(t, ctx, got)
				return tc.ts, tc.err
			}}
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
			default:
				require.ErrorIs(t, err, flushErr)
				require.Equal(t, []types.TS{oldest}, f.calls)
			}
		})
	}
	h := &Handle{db: &db.DB{Opts: &options.Options{}}}
	_, err := h.HandleDiskCleaner(ctx, txn.TxnMeta{}, &cmd_util.DiskCleaner{Op: cmd_util.ForceGC}, &api.TNStringResponse{})
	require.ErrorContains(t, err, "snapshot collector")
}

// Every account in the request gets an answer, so that the CN can cache it.
func TestHandleStorageUsageAnswersEveryAccount(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, &options.Options{})
	defer h.HandleClose(ctx)

	const account = 7
	schema := catalog.MockSchemaAll(3, 1)
	data := testutils.MockSchemaBatch(schema, 10)
	defer data.Close()
	tx, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	tx.BindAccessInfo(account, 0, 0)
	database, err := testutil.CreateDatabase2(ctx, tx, "db")
	require.NoError(t, err)
	rel, err := testutil.CreateRelation2(ctx, tx, database, schema)
	require.NoError(t, err)
	require.NoError(t, rel.Append(ctx, data))
	require.NoError(t, tx.Commit(ctx))
	testutil.CompactBlocks(t, account, h.db, "db", schema, false)

	var resp cmd_util.StorageUsageResp_V3
	_, err = h.HandleStorageUsage(ctx, txn.TxnMeta{}, &cmd_util.StorageUsageReq{AccIds: []int64{account, 8}}, &resp)
	require.NoError(t, err)
	require.True(t, resp.Succeed)
	require.Equal(t, []int64{account, 8}, resp.AccIds)
	require.NotZero(t, resp.Sizes[0])
	require.Zero(t, resp.Sizes[1])
	require.Equal(t, []uint64{0, 0}, resp.SnapshotSizes)
	require.Len(t, resp.ObjCnts, 2)
}
