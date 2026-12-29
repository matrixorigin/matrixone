// Copyright 2023 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backup

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prashantv/gostub"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ModuleName = "Backup"
)

func appendBatchesConcurrently(
	t *testing.T,
	batches []*batch.BatchWithDeletes,
	relation string,
	engine *db.DB,
) {
	t.Helper()

	// The fixture bounds batches to a small finite set. One goroutine per batch
	// preserves concurrent-append coverage without a worker pool and its
	// purge/ticktock goroutines.
	var wg sync.WaitGroup
	wg.Add(len(batches))
	start := make(chan struct{})
	for _, data := range batches {
		go func() {
			<-start
			testutil.AppendClosure(t, data, relation, engine, &wg)()
		}()
	}
	close(start)
	wg.Wait()
}

func TestGetBackupFileNames(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		want    []string
	}{
		{"valid", `{"result":["checkpoint-one;;checkpoint-two;","checkpoint-three"]}`, []string{"checkpoint-one", "checkpoint-two", "checkpoint-three"}},
		{"malformed JSON", `{"result":`, nil},
		{"invalid result element", `{"result":[123]}`, nil},
		{"missing result", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
				require.Equal(t, "select mo_ctl('dn','Backup','')", sql)
				res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mp)
				if tc.payload != "" {
					res.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendStringRows(res, 0, []string{tc.payload}))
				}
				return res.GetResult(), nil
			})
			names, err := getBackupFileNames(context.Background(), exec, executor.Options{})
			require.Zero(t, mp.CurrNB())
			if tc.want == nil {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, names)
		})
	}
}

const protectionOK = `{"method":"DiskCleaner","result":[{"returnStr":"OK"}]}`

func protectionResponse(mp *mpool.MPool, payload string) (executor.Result, error) {
	res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mp)
	res.NewBatchWithRowCount(1)
	err := executor.AppendStringRows(res, 0, []string{payload})
	return res.GetResult(), err
}

func TestBackupDataProtectionOrder(t *testing.T) {
	queryErr := errors.New("backup control query failed")
	busy := errors.New("checkpoint cleaner busy")
	for _, tc := range []struct {
		name, payload          string
		registerErr, errorWant error
	}{
		{"busy", "", busy, busy},
		{"no TN", `{"result":[]}`, nil, nil},
		{"malformed", `{"result":`, nil, nil},
		{"rejected", `{"result":[{"returnStr":"busy"}]}`, nil, nil},
		{"one TN rejected", `{"result":[{"returnStr":"OK"},{"returnStr":"busy"}]}`, nil, nil},
		{"checkpoint failed", protectionOK, nil, queryErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sid := t.Name()
			rt := runtime.DefaultRuntime()
			runtime.SetupServiceBasedRuntime(sid, rt)
			t.Cleanup(func() { runtime.CompareAndDeleteServiceBasedRuntime(sid, rt) })
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			var calls []string
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
				switch {
				case sql == "select mo_ctl('dn','Backup','')":
					calls = append(calls, "checkpoint")
					return executor.Result{}, queryErr
				case strings.Contains(sql, "unregister_backup_protection."):
					calls = append(calls, "remove")
					return protectionResponse(mp, protectionOK)
				default:
					require.Contains(t, sql, "'register_backup_protection.")
					calls = append(calls, "register")
					if tc.registerErr != nil {
						return executor.Result{}, tc.registerErr
					}
					return protectionResponse(mp, tc.payload)
				}
			}))
			err := BackupData(t.Context(), sid, nil, nil, "", &Config{}, nil)
			require.Error(t, err)
			if tc.errorWant != nil {
				require.ErrorIs(t, err, tc.errorWant)
			}
			want := []string{"register"}
			if tc.errorWant == queryErr {
				want = append(want, "checkpoint")
			}
			want = append(want, "remove")
			require.Equal(t, want, calls)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestBackupProtectionRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		lost := errors.New("renewal failed")
		var calls []string
		exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			calls = append(calls, sql)
			if len(calls) == 2 {
				return executor.Result{}, lost
			}
			return protectionResponse(mp, protectionOK)
		})
		err := withBackupProtection(t.Context(), exec, executor.Options{}, func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
		require.ErrorIs(t, err, lost)
		require.Len(t, calls, 3)
		require.Contains(t, calls[0], "'register_backup_protection.")
		require.Equal(t, strings.Replace(calls[0], "register_backup_protection.", "renew_backup_protection.", 1), calls[1])
		require.Equal(t, strings.Replace(calls[0], "register_backup_protection.", "unregister_backup_protection.", 1), calls[2])
		require.Zero(t, mp.CurrNB())
	})
}

func TestBackupProtectionDeadline(t *testing.T) {
	for _, tc := range []struct {
		name          string
		parent, delay time.Duration
		cancel        bool
		want          error
	}{
		{"timely", time.Hour, 5*time.Minute - time.Nanosecond, false, nil},
		{"boundary", time.Hour, 5 * time.Minute, false, context.DeadlineExceeded},
		{"late OK", time.Hour, 21 * time.Minute, false, context.DeadlineExceeded},
		{"short parent", time.Minute, 2 * time.Minute, false, context.DeadlineExceeded},
		{"parent canceled", time.Hour, 0, true, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				ctx, cancel := context.WithTimeout(t.Context(), tc.parent)
				defer cancel()
				var calls []string
				var budget time.Duration
				exec := &mockSQLExecutor{execFunc: func(req context.Context, sql string, _ executor.Options) (executor.Result, error) {
					calls = append(calls, sql)
					deadline, ok := req.Deadline()
					require.True(t, ok)
					if len(calls) == 1 {
						budget = time.Until(deadline)
						if tc.cancel {
							cancel()
						}
						// A transport can deliver a successful result despite cancellation.
						time.Sleep(tc.delay)
					} else {
						require.NoError(t, req.Err())
						require.Equal(t, 30*time.Second, time.Until(deadline))
					}
					return protectionResponse(mp, protectionOK)
				}}
				started := false
				err := withBackupProtection(ctx, exec, executor.Options{}, func(context.Context) error {
					started = true
					return nil
				})
				require.ErrorIs(t, err, tc.want)
				require.Equal(t, tc.want == nil, started)
				require.Equal(t, min(tc.parent, 5*time.Minute), budget)
				require.Len(t, calls, 2)
				require.Contains(t, calls[0], "'register_backup_protection.")
				require.Equal(t, strings.Replace(calls[0], "'register_", "'unregister_", 1), calls[1])
				require.Zero(t, mp.CurrNB())
			})
		})
	}
}

func TestBackupProtectionLateRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		begin := time.Now()
		var calls []string
		var released time.Duration
		exec := &mockSQLExecutor{execFunc: func(ctx context.Context, sql string, _ executor.Options) (executor.Result, error) {
			calls = append(calls, sql)
			switch {
			case strings.Contains(sql, "'renew_"):
				// Keep the request in flight past its deadline, then return OK.
				time.Sleep(6 * time.Minute)
			case strings.Contains(sql, "'unregister_"):
				released = time.Since(begin)
			}
			return protectionResponse(mp, protectionOK)
		}}
		var stopped time.Duration
		err := withBackupProtection(t.Context(), exec, executor.Options{}, func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				stopped = time.Since(begin)
				return ctx.Err()
			case <-time.After(12 * time.Minute):
				return nil
			}
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 10*time.Minute, stopped, "cancel the copy at the renewal deadline")
		require.Equal(t, 11*time.Minute, released, "join the late renewal before removing the lease")
		require.Len(t, calls, 3)
		require.Equal(t, strings.Replace(calls[0], "'register_", "'renew_", 1), calls[1])
		require.Equal(t, strings.Replace(calls[0], "'register_", "'unregister_", 1), calls[2])
		require.Zero(t, mp.CurrNB())
	})
}

func TestBackupProtectionRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		busy := errors.New("busy")
		var calls []string
		exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			calls = append(calls, sql)
			if len(calls) == 1 {
				return executor.Result{}, busy
			}
			return protectionResponse(mp, `{"result":[{"returnStr":"OK"},{"returnStr":"OK"}]}`)
		})
		run := func() error {
			return withBackupProtection(t.Context(), exec, executor.Options{}, func(ctx context.Context) error {
				time.Sleep(11 * time.Minute) // Two timely renewals must leave the copy running.
				return context.Cause(ctx)
			})
		}
		require.ErrorIs(t, run(), busy)
		require.NoError(t, run())
		require.Len(t, calls, 6)
		require.NotEqual(t, calls[0], calls[2], "a retry must use a fresh owner")
		require.Equal(t, strings.Replace(calls[0], "'register_", "'unregister_", 1), calls[1])
		require.Equal(t, strings.Replace(calls[2], "'register_", "'renew_", 1), calls[3])
		require.Equal(t, calls[3], calls[4])
		require.Equal(t, strings.Replace(calls[2], "'register_", "'unregister_", 1), calls[5])
		require.Zero(t, mp.CurrNB())
	})
}

func TestBackupControlShape(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		batches, rows, values int
		null                  bool
	}{
		{"multiple batches", 2, 1, 1, false},
		{"multiple rows", 1, 2, 2, false},
		{"inconsistent length", 1, 1, 2, false},
		{"null", 1, 1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
				res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mp)
				for range tc.batches {
					res.NewBatchWithRowCount(tc.rows)
					require.NoError(t, executor.AppendStringRows(res, 0, []string{`{"result":["cp"]}`, "extra"}[:tc.values]))
				}
				out := res.GetResult()
				if tc.null {
					out.Batches[0].Vecs[0].SetNull(0)
				}
				return out, nil
			})
			names, err := getBackupFileNames(t.Context(), exec, executor.Options{})
			require.Error(t, err)
			require.Empty(t, names)
			require.Zero(t, mp.CurrNB())
		})
	}
	t.Run("nil batch alongside owned data", func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			out, err := protectionResponse(mp, `{"result":["cp"]}`)
			out.Batches = append(out.Batches, nil)
			return out, err
		})
		_, err := getBackupFileNames(t.Context(), exec, executor.Options{})
		require.Error(t, err)
		require.Zero(t, mp.CurrNB())
	})
}

func TestExecBackupRejectsIncompleteCheckpointResponse(t *testing.T) {
	testCases := []struct {
		name      string
		locations []string
		want      string
	}{
		{
			name: "empty response",
			want: "expected backup time and checkpoint location, got 0 field(s)",
		},
		{
			name:      "checkpoint timeout response",
			locations: []string{"2026-06-27 06:01:22"},
			want:      "expected backup time and checkpoint location, got 1 field(s)",
		},
		{
			name:      "empty backup time",
			locations: []string{"", "checkpoint"},
			want:      "backup time is empty",
		},
		{
			name:      "empty checkpoint location",
			locations: []string{"2026-06-27 06:01:22", ""},
			want:      "checkpoint location is empty",
		},
		{
			name:      "malformed checkpoint location",
			locations: []string{"2026-06-27 06:01:22", "Failed"},
			want:      "invalid checkpoint string",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := execBackup(
				context.Background(),
				"",
				nil,
				nil,
				testCase.locations,
				1,
				types.TS{},
				"full",
				nil,
				nil,
				backupFileCopier{},
			)
			require.ErrorContains(t, err, testCase.want)
		})
	}
}

func TestExecBackupKeepsObjectDeletedAfterRestoreTimestamp(t *testing.T) {
	ctx := t.Context()
	src := newBackupMemoryFS(t, "backup-soft-deleted-src")
	dst := newBackupMemoryFS(t, "backup-soft-deleted-dst")

	objectID := objectio.NewObjectid()
	objectName := objectio.BuildObjectNameWithObjectID(&objectID)
	objectStats := objectio.NewObjectStatsWithObjectID(&objectID, false, false, false)
	require.NoError(t, objectio.SetObjectStatsLocation(
		objectStats,
		objectio.BuildLocation(objectName, objectio.NewExtent(0, 0, 1, 1), 1, 0),
	))
	require.NoError(t, objectio.SetObjectStatsBlkCnt(objectStats, 1))
	require.NoError(t, objectio.SetObjectStatsRowCnt(objectStats, 1))
	require.NoError(t, writeFile(ctx, src, objectName.String(), []byte("deleted object")))

	cat := catalog.MockCatalog(nil)
	defer cat.Close()
	dbEntry, err := cat.CreateDBEntry("backup_test", "", "", nil)
	require.NoError(t, err)
	table, err := dbEntry.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)

	createTS := types.BuildTS(5, 0)
	checkpointStart := types.BuildTS(15, 0)
	checkpointEnd := types.BuildTS(30, 0)
	entry, err := table.CreateCommittedObject(
		createTS,
		&objectio.CreateObjOpt{Stats: objectStats},
		nil,
	)
	require.NoError(t, err)
	catalog.MockDroppedObjectEntry2List(entry, checkpointEnd)

	checkpointData, err := logtail.BackupCheckpointDataFactory(
		checkpointStart,
		checkpointEnd,
		src,
	)(cat)
	require.NoError(t, err)
	defer checkpointData.Close()
	checkpointLocation, _, err := checkpointData.Sync(ctx, src)
	require.NoError(t, err)

	objects, reader, err := logtail.LoadCheckpointEntriesFromKey(
		ctx,
		"backup-test",
		src,
		checkpointLocation,
		logtail.CheckpointCurrentVersion,
		nil,
		&types.TS{},
	)
	require.NoError(t, err)

	// DropTS is after the restore timestamp. ReWriteCheckpointAndBlockFromKey
	// clears this DeleteTS and retains the non-appendable object, so its physical
	// file must be present in the backup.
	files := selectBackupObjects(objects, checkpointStart, nil, nil)
	require.Contains(t, files, objectName.String())
	_, err = (backupFileCopier{}).parallelCopyData(ctx, src, dst, files, 1, nil)
	require.NoError(t, err)
	var restoredLive bool
	rewrittenLocation, _, _, err := logtail.ReWriteCheckpointAndBlockFromKey(
		ctx,
		"backup-test",
		src,
		dst,
		checkpointLocation,
		reader,
		logtail.CheckpointCurrentVersion,
		checkpointStart,
	)
	require.NoError(t, err)
	rewrittenReader, err := logtail.GetCheckpointReader(
		ctx,
		"backup-test",
		dst,
		rewrittenLocation,
		logtail.CheckpointCurrentVersion,
	)
	require.NoError(t, err)
	require.NoError(t, rewrittenReader.ForEachRow(
		ctx,
		func(
			_ uint32,
			_, _ uint64,
			_ int8,
			stats objectio.ObjectStats,
			_ types.TS,
			deleteTS types.TS,
			_ types.Rowid,
		) error {
			if stats.ObjectName().String() == objectName.String() && deleteTS.IsEmpty() {
				restoredLive = true
			}
			return nil
		},
	))
	require.True(t, restoredLive)
	_, err = dst.StatFile(ctx, objectName.String())
	require.NoError(t, err)
}

func TestSelectBackupObjectsOnlySkipsObjectsDeletedBeforeRestoreTimestamp(t *testing.T) {
	newObject := func(dropTS types.TS) *objectio.BackupObject {
		objectID := objectio.NewObjectid()
		objectName := objectio.BuildObjectNameWithObjectID(&objectID)
		objectStats := objectio.NewObjectStatsWithObjectID(&objectID, false, false, false)
		require.NoError(t, objectio.SetObjectStatsLocation(
			objectStats,
			objectio.BuildLocation(objectName, objectio.NewExtent(0, 0, 1, 1), 1, 0),
		))
		return &objectio.BackupObject{
			Location: objectStats.ObjectLocation(),
			CrateTS:  types.BuildTS(5, 0),
			DropTS:   dropTS,
			NeedCopy: true,
		}
	}

	before := newObject(types.BuildTS(10, 0))
	at := newObject(types.BuildTS(15, 0))
	after := newObject(types.BuildTS(30, 0))
	files := selectBackupObjects(
		[]*objectio.BackupObject{before, at, after},
		types.BuildTS(15, 0),
		nil,
		nil,
	)
	require.NotContains(t, files, before.Location.Name().String())
	require.Contains(t, files, at.Location.Name().String())
	require.Contains(t, files, after.Location.Name().String())
}

func TestBackupData(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOptsAndQuickGC(nil)
	db := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer db.Close()
	defer opts.Fs.Close(ctx)

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	db.BindSchema(schema)
	{
		txn, err := db.DB.StartTxn(nil)
		require.NoError(t, err)
		dbH, err := testutil.CreateDatabase2(ctx, txn, "db")
		require.NoError(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, dbH, schema)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
	}

	totalRows := uint64(schema.Extra.BlockMaxRows * 30)
	bat := testutils.MockSchemaBatch(schema, int(totalRows))
	defer bat.Close()
	// Eight competing appends keep all 300 typed rows, multiple blocks,
	// and full/partial block boundaries in this backup/restore fixture.
	bats := bat.Split(8)

	start := time.Now()
	appendBatchesConcurrently(t, bats, schema.Name, db.DB)
	t.Logf("Append %d rows takes: %s", totalRows, time.Since(start))

	deletedRows := 0
	{
		txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
		testutil.CheckAllColRowsByScan(t, rel, int(totalRows), false)

		obj := testutil.GetOneBlockMeta(rel)
		id := obj.AsCommonID()
		err := rel.RangeDelete(id, 0, 0, handle.DT_Normal)
		require.NoError(t, err)
		deletedRows = 1
		testutil.CompactBlocks(t, 0, db.DB, "db", schema, false)

		assert.NoError(t, txn.Commit(context.Background()))
	}
	t.Log(db.Catalog.SimplePPString(model.PPL1))

	dir := path.Join(db.Dir, "/local")
	c := fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: dir,
	}
	service, err := fileservice.NewFileService(ctx, c, nil)
	assert.Nil(t, err)
	defer service.Close(ctx)
	for _, data := range bats {
		txn, rel := db.GetRelation()
		v := testutil.GetSingleSortKeyValue(data, schema, 2)
		filter := handle.NewEQFilter(v)
		err := rel.DeleteByFilter(context.Background(), filter)
		assert.NoError(t, err, v)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	backupTime := time.Now().UTC()
	currTs := types.BuildTS(backupTime.UnixNano(), 0)
	location, err := db.ForceCheckpointForBackup(ctx, currTs)
	assert.Nil(t, err)
	_, err = db.BGCheckpointRunner.DisableCheckpoint(ctx)
	assert.NoError(t, err)
	checkpoints := db.BGCheckpointRunner.GetAllCheckpoints()
	files := make(map[string]string, 0)
	for _, candidate := range checkpoints {
		if files[candidate.GetLocation().Name().String()] == "" {
			var loc string
			loc = candidate.GetLocation().String()
			loc += ":"
			loc += fmt.Sprintf("%d", candidate.GetVersion())
			files[candidate.GetLocation().Name().String()] = loc
		}
	}
	locations := make([]string, 0, 2+len(files))
	locations = append(locations, backupTime.Format(time.DateTime))
	locations = append(locations, location)
	for _, location := range files {
		locations = append(locations, location)
	}
	fileList := make([]*taeFile, 0)
	err = execBackup(ctx, "", db.Opts.Fs, service, locations, 1, types.TS{}, "full", &fileList, nil, backupFileCopier{})
	assert.Nil(t, err)
	fileMap := make(map[string]struct{})
	for _, file := range fileList {
		_, ok := fileMap[file.path]
		assert.True(t, !ok)
		fileMap[file.path] = struct{}{}
	}
	db.Opts.Fs = service
	db.Restart(ctx)
	txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, int(totalRows)-len(bats)-deletedRows, true)
	assert.NoError(t, txn.Commit(context.Background()))

}

// A committed appendable carrier is not a durable file until its first
// append is flushed. Checkpointing before that append must leave WAL replay
// responsible for the later payload, including after a backup checkpoint.
func TestBackupCheckpointBeforeFirstAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	opts := config.WithLongScanAndCKPOpts(nil)
	engine := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer opts.Fs.Close(context.Background())
	defer engine.Close()
	schema := catalog.MockSchemaAll(2, 0)
	schema.Extra.BlockMaxRows = 2
	schema.Extra.ObjectMaxBlocks = 2
	engine.BindSchema(schema)
	txn, err := engine.StartTxn(nil)
	require.NoError(t, err)
	db, err := testutil.CreateDatabase2(ctx, txn, "db")
	require.NoError(t, err)
	_, err = testutil.CreateRelation2(ctx, txn, db, schema)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(ctx))
	txn, rel := engine.GetRelation()
	carrier, err := rel.CreateObject(false)
	require.NoError(t, err)
	carrierID := *carrier.GetID()
	require.NoError(t, carrier.Close())
	require.NoError(t, txn.Commit(ctx))
	_, err = engine.ForceCheckpointForBackup(ctx, engine.TxnMgr.Now())
	require.NoError(t, err)
	data := testutils.MockSchemaBatch(schema, 1)
	defer data.Close()
	txn, rel = engine.GetRelation()
	require.NoError(t, rel.Append(ctx, data))
	require.NoError(t, txn.Commit(ctx))
	txn, rel = engine.GetRelation()
	metas := testutil.GetAllAppendableMetas(rel, false)
	require.Len(t, metas, 1)
	require.Equal(t, carrierID, *metas[0].ID(), "the append must reuse the pre-checkpoint carrier")
	require.NoError(t, txn.Commit(ctx))
	engine.Restart(ctx)
	txn, rel = engine.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 1, true)
	require.NoError(t, txn.Commit(ctx))
}

func TestBackupData2(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	opts := config.WithQuickScanAndCKPOpts(nil)
	db := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer db.Close()
	defer opts.Fs.Close(ctx)

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	db.BindSchema(schema)
	{
		txn, err := db.DB.StartTxn(nil)
		require.NoError(t, err)
		dbH, err := testutil.CreateDatabase2(ctx, txn, "db")
		require.NoError(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, dbH, schema)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
	}

	totalRows := uint64(schema.Extra.BlockMaxRows * 30)
	bat := testutils.MockSchemaBatch(schema, int(totalRows))
	defer bat.Close()
	// Eight competing appends keep all 300 typed rows, multiple blocks,
	// and full/partial block boundaries in this backup/restore fixture.
	bats := bat.Split(8)

	start := time.Now()
	appendBatchesConcurrently(t, bats, schema.Name, db.DB)
	opts = config.WithLongScanAndCKPOpts(nil)
	// Restart only after the quick-checkpoint generation has been observed.
	// Use a generous outer guard for loaded race builders; successful runs
	// return on the first observed watermark.
	require.Eventually(t, func() bool {
		return db.DiskCleaner.GetCleaner().GetScanWaterMark() != nil
	}, 30*time.Second, 50*time.Millisecond, "scan watermark was not produced before restart")
	db.Restart(ctx, opts)
	t.Logf("Append %d rows takes: %s", totalRows, time.Since(start))
	deletedRows := 0
	t.Log(db.Catalog.SimplePPString(model.PPL1))

	dir := path.Join(db.Dir, "/local")
	c := fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: dir,
	}
	service, err := fileservice.NewFileService(ctx, c, nil)
	require.NoError(t, err)
	defer service.Close(ctx)
	for _, data := range bats {
		func() {
			txn, rel := db.GetRelation()
			defer func() {
				if txn.GetTxnState(false) == txnif.TxnStateActive {
					require.NoError(t, txn.Rollback(context.Background()))
				}
			}()
			v := testutil.GetSingleSortKeyValue(data, schema, 2)
			filter := handle.NewEQFilter(v)
			require.NoError(t, rel.DeleteByFilter(ctx, filter))
			require.NoError(t, txn.Commit(ctx))
		}()
	}
	backupTime := time.Now().UTC()
	currTs := types.BuildTS(backupTime.UnixNano(), 0)
	location, err := db.ForceCheckpointForBackup(ctx, currTs)
	require.NoError(t, err)
	_, err = db.BGCheckpointRunner.DisableCheckpoint(ctx)
	require.NoError(t, err)
	compacted := db.BGCheckpointRunner.GetCompacted()
	checkpoints := db.BGCheckpointRunner.GetAllCheckpointsForBackup(compacted)
	files := make(map[string]string, 0)
	for _, candidate := range checkpoints {
		if files[candidate.GetLocation().Name().String()] == "" {
			var loc string
			loc = candidate.GetLocation().String()
			loc += ":"
			loc += fmt.Sprintf("%d", candidate.GetVersion())
			files[candidate.GetLocation().Name().String()] = loc
		}
	}
	locations := make([]string, 0, 2+len(files))
	locations = append(locations, backupTime.Format(time.DateTime))
	locations = append(locations, location)
	for _, location := range files {
		locations = append(locations, location)
	}
	fileList := make([]*taeFile, 0)
	err = execBackup(ctx, "", db.Opts.Fs, service, locations, 1, types.TS{}, "full", &fileList, nil, backupFileCopier{})
	require.NoError(t, err)
	fileMap := make(map[string]struct{})
	for _, file := range fileList {
		_, ok := fileMap[file.path]
		assert.True(t, !ok)
		fileMap[file.path] = struct{}{}
	}
	db.Opts.Fs = service
	db.Restart(ctx)
	txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, int(totalRows)-len(bats)-deletedRows, true)
	assert.NoError(t, txn.Commit(context.Background()))

}

func TestBackupData3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	db := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer db.Close()
	defer opts.Fs.Close(ctx)

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	db.BindSchema(schema)

	totalRows := 20
	bat := testutils.MockSchemaBatch(schema, int(totalRows))
	defer bat.Close()
	db.CreateRelAndAppend2(bat, true)
	t.Log(db.Catalog.SimplePPString(model.PPL1))

	dir := path.Join(db.Dir, "/local")
	c := fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: dir,
	}
	service, err := fileservice.NewFileService(ctx, c, nil)
	assert.Nil(t, err)
	defer service.Close(ctx)
	backupTime := time.Now().UTC()
	currTs := types.BuildTS(backupTime.UnixNano(), 0)
	location, err := db.ForceCheckpointForBackup(ctx, currTs)
	assert.Nil(t, err)
	_, err = db.BGCheckpointRunner.DisableCheckpoint(ctx)
	assert.NoError(t, err)
	compacted := db.BGCheckpointRunner.GetCompacted()
	checkpoints := db.BGCheckpointRunner.GetAllCheckpointsForBackup(compacted)
	files := make(map[string]string, 0)
	for _, candidate := range checkpoints {
		if files[candidate.GetLocation().Name().String()] == "" {
			var loc string
			loc = candidate.GetLocation().String()
			loc += ":"
			loc += fmt.Sprintf("%d", candidate.GetVersion())
			files[candidate.GetLocation().Name().String()] = loc
		}
	}
	locations := make([]string, 0, 2+len(files))
	locations = append(locations, backupTime.Format(time.DateTime))
	locations = append(locations, location)
	for _, location := range files {
		locations = append(locations, location)
	}
	fileList := make([]*taeFile, 0)
	err = execBackup(ctx, "", db.Opts.Fs, service, locations, 1, types.TS{}, "full", &fileList, nil, backupFileCopier{})
	assert.Nil(t, err)
	fileMap := make(map[string]struct{})
	for _, file := range fileList {
		_, ok := fileMap[file.path]
		assert.True(t, !ok)
		fileMap[file.path] = struct{}{}
	}
	db.Opts.Fs = service
	db.Restart(ctx)
	t.Log(db.Catalog.SimplePPString(3))
	txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, int(totalRows), true)
	assert.NoError(t, txn.Commit(context.Background()))
	db.MergeBlocks(true)
	require.NoError(t, db.ForceGlobalCheckpoint(ctx, db.TxnMgr.Now(), time.Second))
	t.Log(db.Catalog.SimplePPString(3))
	db.Restart(ctx)

}

func TestCopyPythonArtifactFilesReusesOnlyIdenticalObjects(t *testing.T) {
	ctx := t.Context()
	src := newBackupMemoryFS(t, "source")
	dst := newBackupMemoryFS(t, "destination")
	slot := path.Join(udf.PythonArtifactAdmissionDirectory, "0001")
	require.NoError(t, writeFile(ctx, src, slot, []byte("reservation")))
	require.NoError(t, writeFile(ctx, src, udf.PythonArtifactDirectory+"-other/7/digest", []byte("unrelated")))
	// A neighboring namespace and an unknown admission version are outside v1.
	require.NoError(t, writeFile(ctx, src, "udf-artifact-admission/v10/0001", []byte("another version")))
	copier := backupFileCopier{}
	first, err := copier.copyPythonArtifactFiles(ctx, src, dst, types.TS{})
	require.NoError(t, err)
	require.Equal(t, []string{slot}, taeFilePaths(first))
	second, err := copier.copyPythonArtifactFiles(ctx, src, dst, types.TS{})
	require.NoError(t, err)
	require.Equal(t, first, second)

	require.NoError(t, dst.Delete(ctx, slot))
	require.NoError(t, writeFile(ctx, dst, slot, []byte("different reservation")))
	_, err = copier.copyPythonArtifactFiles(ctx, src, dst, types.TS{})
	require.ErrorContains(t, err, "admission checksum mismatch")
	value, err := readFile(ctx, dst, slot)
	require.NoError(t, err)
	require.Equal(t, "different reservation", string(value))
}

func TestBackupExcludesGlobalPublishedAfterSelection(t *testing.T) {
	ctx := t.Context()
	dst, err := fileservice.NewFileService(ctx, fileservice.Config{
		Name: defines.LocalFileServiceName, Backend: "DISK", DataDir: t.TempDir(),
	}, nil)
	require.NoError(t, err)
	defer dst.Close(context.Background())
	schema := catalog.MockSchemaAll(2, 0)
	const rows = 10
	func() {
		opts := config.WithLongScanAndCKPOpts(nil)
		source := testutil.NewTestEngine(ctx, ModuleName, t, opts)
		defer opts.Fs.Close(context.Background())
		defer func() { require.NoError(t, source.Close()) }()
		source.BindSchema(schema)
		data := testutils.MockSchemaBatch(schema, rows)
		defer data.Close()
		source.CreateRelAndAppend2(data, true)

		special, err := source.ForceCheckpointForBackup(ctx, source.TxnMgr.Now())
		require.NoError(t, err)
		entries := source.BGCheckpointRunner.GetAllCheckpointsForBackup(nil)
		locations := make([]string, 0, len(entries)+2)
		locations = append(locations, time.Now().UTC().Format(time.DateTime), special)
		for _, entry := range entries {
			locations = append(locations, fmt.Sprintf("%s:%d", entry.GetLocation(), entry.GetVersion()))
		}
		// A GCKP over the same ICKP has an exclusive end exactly at the
		// special checkpoint's start, but its objects are not in locations.
		start := types.StringToTS(strings.Split(special, ":")[4])
		require.NoError(t, source.ForceGlobalCheckpoint(ctx, start.Prev(), time.Second))
		global := source.BGCheckpointRunner.MaxGlobalCheckpoint()
		require.NotNil(t, global)
		require.Equal(t, start, global.GetEnd())
		late := path.Clean(ioutil.EncodeCKPMetadataFullName(types.TS{}, start))
		t.Run("cannot read root", func(t *testing.T) {
			fault := errors.New("read checkpoint metadata")
			src := &backupHistoryFaultFS{FileService: opts.Fs, failPath: late, readErr: fault}
			_, _, err := (backupFileCopier{}).copyCheckpointDir(
				ctx, "", src, dst, "ckp", start, map[string]*objectio.BackupObject{},
			)
			require.ErrorIs(t, err, fault)
		})
		t.Run("resume with unselected metadata", func(t *testing.T) {
			resume := newBackupMemoryFS(t, "resume")
			defer resume.Close(context.Background())
			require.NoError(t, writeFile(ctx, resume, late, []byte("stale")))
			copied, _, err := (backupFileCopier{}).copyCheckpointDir(
				ctx, "", opts.Fs, resume, "ckp", start, map[string]*objectio.BackupObject{},
			)
			require.NoError(t, err)
			_, _, err = (backupFileCopier{}).copyBackupTableIDHistory(ctx, "", opts.Fs, resume, start, copied)
			require.ErrorContains(t, err, "unselected checkpoint")
			got, err := readFile(ctx, resume, late)
			require.NoError(t, err)
			require.Equal(t, "stale", string(got))
		})
		t.Run("already backed up global", func(t *testing.T) {
			resume := newBackupMemoryFS(t, "existing")
			defer resume.Close(context.Background())
			loc := global.GetLocation()
			selected := map[string]*objectio.BackupObject{loc.Name().String(): {Location: loc, NeedCopy: false}}
			files, minTS, err := (backupFileCopier{}).copyCheckpointDir(ctx, "", opts.Fs, resume, "ckp", start, selected)
			require.NoError(t, err)
			require.Equal(t, start, minTS)
			require.Contains(t, taeFilePaths(files), late)
		})

		var files []*taeFile
		require.NoError(t, execBackup(ctx, "", opts.Fs, dst, locations, 1, types.TS{}, "full", &files, nil, backupFileCopier{}))
		require.NotContains(t, taeFilePaths(files), late)
		_, err = dst.StatFile(ctx, late)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "unexpected stat error: %v", err)
	}()

	opts := config.WithLongScanAndCKPOpts(nil)
	opts.Fs = dst
	restored := testutil.NewTestEngineWithDir(ctx, t.TempDir(), t, opts)
	defer func() { require.NoError(t, restored.Close()) }()
	txn, rel := testutil.GetDefaultRelation(t, restored.DB, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, rows, true)
	require.NoError(t, txn.Commit(ctx))
}

func TestBackupRestoreGlobalCheckpointWithFreshWAL(t *testing.T) {
	t.Run("at-global", func(t *testing.T) { testRestoreFreshWAL(t, false) })
	t.Run("after-global", func(t *testing.T) { testRestoreFreshWAL(t, true) })
}

func checkpointCatalogDDL(
	t *testing.T, ctx context.Context, source *testutil.TestEngine, schema *catalog.Schema, sourceGlobalEnd types.TS,
) (types.TS, []string) {
	t.Helper()
	txn, err := source.StartTxn(nil)
	require.NoError(t, err)
	dbH, err := testutil.CreateDatabase2(ctx, txn, "after_global")
	require.NoError(t, err)
	_, err = testutil.CreateRelation2(ctx, txn, dbH, schema.Clone())
	require.NoError(t, err)
	require.NoError(t, txn.Commit(ctx))
	require.NoError(t, source.BGFlusher.ForceFlush(ctx, source.TxnMgr.Now()))
	txn, err = source.StartTxn(nil)
	require.NoError(t, err)
	dbH, err = txn.GetDatabase("after_global")
	require.NoError(t, err)
	require.NoError(t, testutil.DropRelation2(ctx, txn, dbH, schema.Name))
	require.NoError(t, txn.Commit(ctx))
	require.NoError(t, source.BGFlusher.ForceFlush(ctx, source.TxnMgr.Now()))
	// Capture the checkpoint timestamp after the flush commits both retirements.
	require.NoError(t, source.DB.ForceCheckpoint(ctx, source.TxnMgr.Now()))
	inc := source.BGCheckpointRunner.MaxIncrementalCheckpoint()
	boundary := inc.GetEnd()
	require.True(t, boundary.GT(&sourceGlobalEnd))
	retired := make(map[int8][]string)
	reader, err := logtail.GetCheckpointReader(ctx, "", source.Opts.Fs, inc.GetLocation(), inc.GetVersion())
	require.NoError(t, err)
	require.NoError(t, reader.ForEachRow(ctx, func(
		_ uint32, _, tid uint64, kind int8, stats objectio.ObjectStats, _, drop types.TS, _ types.Rowid,
	) error {
		if logtail.IsMoTable(tid) && stats.GetAppendable() && drop.GT(&sourceGlobalEnd) {
			retired[kind] = append(retired[kind], stats.ObjectName().String())
		}
		return nil
	}))
	require.NotEmpty(t, retired[ckputil.ObjectType_Data])
	require.NotEmpty(t, retired[ckputil.ObjectType_Tombstone])
	return boundary, append(retired[ckputil.ObjectType_Data], retired[ckputil.ObjectType_Tombstone]...)
}

func testRestoreFreshWAL(t *testing.T, postGlobalDDL bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	schema := catalog.MockSchemaAll(2, 0)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	const (
		sourceRows    = 20
		historyWindow = 24 * time.Hour
	)
	data := testutils.MockSchemaBatch(schema, sourceRows+1)
	defer data.Close()
	dstFs, err := fileservice.NewFileService(ctx, fileservice.Config{
		Name: defines.LocalFileServiceName, Backend: "DISK", DataDir: t.TempDir(),
	}, nil)
	require.NoError(t, err)
	defer dstFs.Close(context.Background())

	var sourceGlobalLSN uint64
	var sourceGlobalEnd, scannedEnd, backupStart types.TS
	allowScan := func(*checkpoint.CheckpointEntry) bool { return true }
	const udfSource = "def f(ctx): return 1"
	digest := udf.PythonInlineArtifactDigest("f", udfSource)
	artifact := path.Join(udf.PythonArtifactDirectory, "7", digest)
	quota := path.Join(udf.PythonArtifactAdmissionDirectory, "0000")
	abandoned := path.Join(udf.PythonArtifactAdmissionDirectory, "0001")
	pythonObjects := map[string]string{
		artifact:  udfSource,
		quota:     "7/" + digest,
		abandoned: "7/" + udf.PythonInlineArtifactDigest("f", "def f(ctx): return 2"),
	}
	func() {
		opts := config.WithLongScanAndCKPOpts(nil)
		source := testutil.NewTestEngineWithDir(ctx, t.TempDir(), t, opts)
		defer opts.Fs.Close(context.Background())
		defer func() { require.NoError(t, source.Close()) }()
		source.BindSchema(schema)
		for name, value := range pythonObjects {
			require.NoError(t, writeFile(ctx, opts.Fs, name, []byte(value)))
		}
		// Four small commits make the source WAL generation observably newer
		// than the single post-restore append/delete transaction below.
		for offset := 0; offset < sourceRows; offset += 5 {
			func() {
				txn, err := source.StartTxn(nil)
				require.NoError(t, err)
				defer func() {
					if txn.GetTxnState(false) == txnif.TxnStateActive {
						require.NoError(t, txn.Rollback(context.Background()))
					}
				}()
				var rel handle.Relation
				if offset == 0 {
					dbH, err := testutil.CreateDatabase2(ctx, txn, "db")
					require.NoError(t, err)
					rel, err = testutil.CreateRelation2(ctx, txn, dbH, schema.Clone())
					require.NoError(t, err)
				} else {
					rel = source.GetRelationWithTxn(txn)
				}
				rows := data.CloneWindow(offset, 5, engine.DefaultAllocator)
				defer rows.Close()
				require.NoError(t, rel.Append(ctx, rows))
				require.NoError(t, txn.Commit(ctx))
			}()
			// Leave disk GC one incremental behind the global at backup time.
			if offset == 0 {
				require.NoError(t, source.DB.ForceCheckpoint(ctx, source.TxnMgr.Now()))
				cleaner := source.DiskCleaner.GetCleaner()
				cleaner.EnableGC()
				require.NoError(t, cleaner.Process(ctx, allowScan))
				require.NotNil(t, cleaner.GetScanWaterMark())
				scannedEnd = cleaner.GetScanWaterMark().GetEnd()
			}
		}
		require.NoError(t, source.ForceGlobalCheckpoint(ctx, source.TxnMgr.Now(), time.Second))
		global := source.BGCheckpointRunner.MaxGlobalCheckpoint()
		require.NotNil(t, global)
		require.NotEmpty(t, global.GetTableIDLocation())
		sourceGlobalLSN, sourceGlobalEnd = global.LSN(), global.GetEnd()
		require.Positive(t, sourceGlobalLSN)
		// A global already ends at the next data timestamp. An incremental
		// after it instead contributes its successor as the backup start.
		boundary := sourceGlobalEnd.Prev()
		backupStart = sourceGlobalEnd
		var retired []string
		if postGlobalDDL {
			boundary, retired = checkpointCatalogDDL(t, ctx, source, schema, sourceGlobalEnd)
			backupStart = boundary.Next()
		}
		globalBackup, err := source.ForceCheckpointForBackup(ctx, boundary)
		require.NoError(t, err)
		globalBackupParts := strings.Split(globalBackup, ":")
		require.Len(t, globalBackupParts, 5)
		require.Equal(t, backupStart, types.StringToTS(globalBackupParts[4]))

		backupTime := time.Now().UTC()
		_, err = source.BGCheckpointRunner.DisableCheckpoint(ctx)
		require.NoError(t, err)
		locations := []string{backupTime.Format(time.DateTime), globalBackup}
		seen := make(map[string]bool)
		compacted := source.BGCheckpointRunner.GetCompacted()
		require.Nil(t, compacted)
		for _, entry := range source.BGCheckpointRunner.GetAllCheckpointsForBackup(compacted) {
			name := entry.GetLocation().Name().String()
			if !seen[name] {
				locations = append(locations, fmt.Sprintf("%s:%d", entry.GetLocation(), entry.GetVersion()))
				seen[name] = true
			}
		}
		var files []*taeFile
		require.NoError(t, execBackup(ctx, "", opts.Fs, dstFs, locations, 1, types.TS{}, "full", &files, nil, backupFileCopier{}))
		var backup *checkpoint.CheckpointEntry
		metadataFiles, err := fileservice.SortedList(dstFs.List(ctx, ioutil.GetCheckpointDir()))
		require.NoError(t, err)
		for _, file := range metadataFiles {
			entries, err := checkpoint.ReadEntriesFromMeta(ctx, "", ioutil.GetCheckpointDir(), file.Name, 0, nil, engine.CheckpointAllocator, dstFs)
			require.NoError(t, err)
			for _, entry := range entries {
				if entry.IsBackup() {
					backup = entry
				}
			}
		}
		require.NotNil(t, backup)
		indexLocations := backup.GetTableIDLocation()
		require.NotEmpty(t, indexLocations)
		manifest, err := readFile(ctx, dstFs, taeList)
		require.NoError(t, err)
		manifestRows, err := fromCsvBytes(manifest)
		require.NoError(t, err)
		for _, name := range retired {
			checksum, err := checksumFile(ctx, opts.Fs, name)
			require.NoError(t, err)
			got, err := checksumFile(ctx, dstFs, name)
			require.NoError(t, err, "retired mo_tables object %s", name)
			require.Equal(t, checksum, got)
			require.Equal(t, fmt.Sprintf("%x", checksum), csvFieldForPath(t, manifestRows, name, 2))
		}
		// The source scan needs the suffix, while checkpoint merge also
		// reads the first incremental. Both must survive a manifest restore.
		incrementals := source.BGCheckpointRunner.GetAllIncrementalCheckpoints()
		require.GreaterOrEqual(t, len(incrementals), 2)
		for _, entry := range incrementals {
			name := entry.GetLocation().Name().String()
			checksum, err := checksumFile(ctx, opts.Fs, name)
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("%x", checksum), csvFieldForPath(t, manifestRows, name, 2))
		}
		for name, value := range pythonObjects {
			checksum, err := checksumFile(ctx, opts.Fs, name)
			require.NoError(t, err)
			require.Equal(t, strconv.Itoa(len(value)), csvFieldForPath(t, manifestRows, name, 1))
			require.Equal(t, fmt.Sprintf("%x", checksum), csvFieldForPath(t, manifestRows, name, 2))
			require.Equal(t, "true", csvFieldForPath(t, manifestRows, name, 3))
		}
		for index := 0; index < indexLocations.Len(); index++ {
			name := indexLocations.Get(index).Name().String()
			stat, err := dstFs.StatFile(ctx, name)
			require.NoError(t, err)
			checksum, err := checksumFile(ctx, dstFs, name)
			require.NoError(t, err)
			require.Equal(t, stat.Size, taeFileSize(t, files, name))
			require.Equal(t, strconv.FormatInt(stat.Size, 10), csvFieldForPath(t, manifestRows, name, 1))
			require.Equal(t, fmt.Sprintf("%x", checksum), csvFieldForPath(t, manifestRows, name, 2))
		}
	}()

	// A physical restore has the copied file service, not the source's local
	// WAL directory. Reusing source.Restart would hide LSN-generation mistakes.
	opts := config.WithLongScanAndCKPOpts(nil)
	opts.Fs = dstFs
	restored := testutil.NewTestEngineWithDir(ctx, t.TempDir(), t, opts)
	defer func() { require.NoError(t, restored.Close()) }()
	for name, value := range pythonObjects {
		got, err := readFile(ctx, dstFs, name)
		require.NoError(t, err)
		require.Equal(t, value, string(got))
	}
	restored.BindSchema(schema)
	cleaner := restored.DiskCleaner.GetCleaner()
	cleaner.EnableGC()
	require.Eventually(t, func() bool { return cleaner.GetScanWaterMark() != nil }, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, scannedEnd, cleaner.GetScanWaterMark().GetEnd())
	require.NoError(t, cleaner.Process(ctx, allowScan))
	after := cleaner.GetScanWaterMark().GetEnd()
	require.True(t, after.GE(&backupStart))
	require.NotNil(t, cleaner.GetCheckpointGCWaterMark())
	require.NoError(t, restored.ForceGlobalCheckpoint(ctx, restored.TxnMgr.Now(), time.Second))
	global := restored.BGCheckpointRunner.MaxGlobalCheckpoint()
	predecessor := restored.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, global)
	require.NotNil(t, predecessor)
	globalEnd, globalLSN := global.GetEnd(), global.LSN()
	require.True(t, globalEnd.GT(&sourceGlobalEnd))
	predecessorEnd := predecessor.GetEnd()
	require.Equal(t, predecessorEnd.Next(), globalEnd)
	require.Equal(t, predecessor.LSN(), globalLSN)

	// Read durable metadata and its real history objects before any new data
	// commits; an in-memory location or a successful scan is not this oracle.
	var durableGlobal *checkpoint.CheckpointEntry
	for name := range restored.BGCheckpointRunner.GetCheckpointMetaFiles() {
		entries, err := checkpoint.ReadEntriesFromMeta(ctx, "", ioutil.GetCheckpointDir(), name, 0, nil, engine.CheckpointAllocator, dstFs)
		require.NoError(t, err)
		for _, entry := range entries {
			if entry.IsGlobal() && entry.GetEnd() == globalEnd {
				durableGlobal = entry
			}
		}
	}
	require.NotNil(t, durableGlobal)
	require.Equal(t, globalLSN, durableGlobal.LSN())
	require.NotEmpty(t, durableGlobal.GetTableIDLocation())
	historyStart, historyEnd, known, err := logtail.ReadTableIDHistoryRange(
		ctx, durableGlobal.GetTableIDLocation(), engine.CheckpointAllocator, dstFs,
	)
	require.NoError(t, err)
	require.True(t, known)
	requiredStart := types.BuildTS(globalEnd.Physical()-historyWindow.Nanoseconds(), 0)
	requiredEnd := globalEnd.Prev()
	require.False(t, historyStart.GT(&requiredStart))
	require.False(t, historyEnd.LT(&requiredEnd))

	func() {
		txn, rel := restored.GetRelation()
		defer func() {
			if txn.GetTxnState(false) == txnif.TxnStateActive {
				require.NoError(t, txn.Rollback(context.Background()))
			}
		}()
		require.NoError(t, rel.DeleteByFilter(ctx, handle.NewEQFilter(data.Vecs[0].GetValue(0))))
		row := data.CloneWindow(sourceRows, 1, engine.DefaultAllocator)
		defer row.Close()
		require.NoError(t, rel.Append(ctx, row))
		require.NoError(t, txn.Commit(ctx))
	}()
	require.NoError(t, restored.DB.ForceCheckpoint(ctx, restored.TxnMgr.Now()))
	incremental := restored.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, incremental)
	incrementalEnd, incrementalLSN := incremental.GetEnd(), incremental.LSN()
	require.Equal(t, globalEnd, incremental.GetStart())
	require.Positive(t, incrementalLSN)
	require.GreaterOrEqual(t, incrementalLSN, globalLSN)
	require.Less(t, incrementalLSN, sourceGlobalLSN, "the regression must cross distinct WAL generations")
	t.Logf("source global LSN=%d, restored global LSN=%d, restored incremental LSN=%d", sourceGlobalLSN, globalLSN, incrementalLSN)

	restored.Restart(ctx)
	global = restored.BGCheckpointRunner.MaxGlobalCheckpoint()
	incremental = restored.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, global)
	require.NotNil(t, incremental)
	require.Equal(t, globalEnd, global.GetEnd())
	require.Equal(t, globalLSN, global.LSN())
	require.NotEmpty(t, global.GetTableIDLocation())
	require.Equal(t, globalEnd, incremental.GetStart())
	require.Equal(t, incrementalEnd, incremental.GetEnd())
	require.Equal(t, incrementalLSN, incremental.LSN())
	txn, rel := restored.GetRelation()
	readComplete := false
	defer func() {
		if !readComplete && txn.GetTxnState(false) == txnif.TxnStateActive {
			require.NoError(t, txn.Rollback(context.Background()))
		}
	}()
	testutil.CheckAllColRowsByScan(t, rel, sourceRows, true)
	_, _, err = rel.GetByFilter(ctx, handle.NewEQFilter(data.Vecs[0].GetValue(0)))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
	for row := 1; row <= sourceRows; row++ {
		value, isNull, err := rel.GetValueByFilter(ctx, handle.NewEQFilter(data.Vecs[0].GetValue(row)), 1)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, data.Vecs[1].GetValue(row), value)
	}
	require.NoError(t, txn.Commit(ctx))
	readComplete = true
}

func TestBackupData4(t *testing.T) {
	ctx := context.Background()

	fault.Enable()
	defer fault.Disable()
	fault.AddFaultPoint(ctx, "back up UT", ":::", "echo", 0, "debug", false)
	defer fault.RemoveFaultPoint(ctx, "back up UT")

	opts := config.WithLongScanAndCKPOpts(nil)
	db := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer db.Close()
	defer opts.Fs.Close(ctx)

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	db.BindSchema(schema)

	totalRows := 20
	bat := testutils.MockSchemaBatch(schema, int(totalRows))
	defer bat.Close()
	db.CreateRelAndAppend2(bat, true)
	t.Log(db.Catalog.SimplePPString(model.PPL1))

	dir := path.Join(db.Dir, "/local")
	c := fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: dir,
	}
	service, err := fileservice.NewFileService(ctx, c, nil)
	assert.Nil(t, err)
	defer service.Close(ctx)
	backupTime := time.Now().UTC()
	currTs := types.BuildTS(backupTime.UnixNano(), 0)
	location, err := db.ForceCheckpointForBackup(ctx, currTs)
	assert.Nil(t, err)
	_, err = db.BGCheckpointRunner.DisableCheckpoint(ctx)
	assert.NoError(t, err)
	compacted := db.BGCheckpointRunner.GetCompacted()
	checkpoints := db.BGCheckpointRunner.GetAllCheckpointsForBackup(compacted)
	files := make(map[string]string, 0)
	for _, candidate := range checkpoints {
		if files[candidate.GetLocation().Name().String()] == "" {
			var loc string
			loc = candidate.GetLocation().String()
			loc += ":"
			loc += fmt.Sprintf("%d", candidate.GetVersion())
			files[candidate.GetLocation().Name().String()] = loc
		}
	}
	locations := make([]string, 0, 2+len(files))
	locations = append(locations, backupTime.Format(time.DateTime))
	locations = append(locations, location)
	for _, location := range files {
		locations = append(locations, location)
	}
	fileList := make([]*taeFile, 0)
	err = execBackup(ctx, "", db.Opts.Fs, service, locations, 1, types.TS{}, "full", &fileList, nil, backupFileCopier{})
	assert.Nil(t, err)
	fileMap := make(map[string]struct{})
	for _, file := range fileList {
		_, ok := fileMap[file.path]
		assert.True(t, !ok)
		fileMap[file.path] = struct{}{}
	}
	db.Opts.Fs = service
	db.Restart(ctx)
	t.Log(db.Catalog.SimplePPString(3))
	txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, int(totalRows), true)
	assert.NoError(t, txn.Commit(context.Background()))
	db.MergeBlocks(true)
	require.NoError(t, db.ForceGlobalCheckpoint(ctx, db.TxnMgr.Now(), time.Second))
	t.Log(db.Catalog.SimplePPString(3))
	db.Restart(ctx)

}

func TestBackupData5(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOptsAndQuickGC(nil)
	db := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer db.Close()
	defer opts.Fs.Close(ctx)

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	db.BindSchema(schema)
	{
		txn, err := db.DB.StartTxn(nil)
		require.NoError(t, err)
		dbH, err := testutil.CreateDatabase2(ctx, txn, "db")
		require.NoError(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, dbH, schema)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
	}

	totalRows := uint64(schema.Extra.BlockMaxRows * 30)
	bat := testutils.MockSchemaBatch(schema, int(totalRows))
	defer bat.Close()
	// Eight competing appends keep all 300 typed rows, multiple blocks,
	// and full/partial block boundaries in this backup/restore fixture.
	bats := bat.Split(8)

	start := time.Now()
	appendBatchesConcurrently(t, bats, schema.Name, db.DB)
	t.Logf("Append %d rows takes: %s", totalRows, time.Since(start))

	deletedRows := 0
	{
		txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
		testutil.CheckAllColRowsByScan(t, rel, int(totalRows), false)

		obj := testutil.GetOneBlockMeta(rel)
		id := obj.AsCommonID()
		err := rel.RangeDelete(id, 0, 0, handle.DT_Normal)
		require.NoError(t, err)
		deletedRows = 1
		testutil.CompactBlocks(t, 0, db.DB, "db", schema, false)

		assert.NoError(t, txn.Commit(context.Background()))
	}
	t.Log(db.Catalog.SimplePPString(model.PPL1))

	dir := path.Join(db.Dir, "/local")
	c := fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: dir,
	}
	service, err := fileservice.NewFileService(ctx, c, nil)
	assert.Nil(t, err)
	defer service.Close(ctx)
	for _, data := range bats {
		txn, rel := db.GetRelation()
		v := testutil.GetSingleSortKeyValue(data, schema, 2)
		filter := handle.NewEQFilter(v)
		err := rel.DeleteByFilter(context.Background(), filter)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	backupTime := time.Now().UTC()
	currTs := types.BuildTS(backupTime.UnixNano(), 0)
	location, err := db.ForceCheckpointForBackup(ctx, currTs)
	assert.Nil(t, err)
	_, err = db.BGCheckpointRunner.DisableCheckpoint(ctx)
	assert.NoError(t, err)
	checkpoints := db.BGCheckpointRunner.GetAllCheckpoints()
	files := make(map[string]string, 0)
	for _, candidate := range checkpoints {
		if files[candidate.GetLocation().Name().String()] == "" {
			var loc string
			loc = candidate.GetLocation().String()
			loc += ":"
			loc += fmt.Sprintf("%d", candidate.GetVersion())
			files[candidate.GetLocation().Name().String()] = loc
		}
	}
	locations := make([]string, 0, 2+len(files))
	locations = append(locations, backupTime.Format(time.DateTime))
	locations = append(locations, location)
	for _, location := range files {
		locations = append(locations, location)
	}
	fileList := make([]*taeFile, 0)
	dstObj, err := fileservice.SortedList(db.Opts.Fs.List(ctx, ""))
	assert.NoError(t, err)
	data := []byte(dstObj[0].Name)
	data = append(data, []byte("\n")...)
	service.Write(ctx, fileservice.IOVector{
		FilePath: "file_list",
		Entries: []fileservice.IOEntry{
			{
				Offset: 0,
				Size:   int64(len(data)),
				Data:   data,
			},
		},
	})
	err = execBackup(ctx, "", db.Opts.Fs, service, locations, 1, types.TS{}, "full", &fileList, nil, backupFileCopier{})
	assert.Nil(t, err)
	fileMap := make(map[string]struct{})
	for _, file := range fileList {
		_, ok := fileMap[file.path]
		assert.True(t, !ok)
		fileMap[file.path] = struct{}{}
	}
	db.Opts.Fs = service
	db.Restart(ctx)
	txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, int(totalRows)-len(bats)-deletedRows, true)
	assert.NoError(t, txn.Commit(context.Background()))

}

func Test_saveTaeFilesList(t *testing.T) {
	type args struct {
		ctx        context.Context
		Fs         fileservice.FileService
		taeFiles   []*taeFile
		backupTime string
	}

	Fs := getTestFs(t, true)
	Fs2 := getTestFs(t, true)
	ts := time.Now().Format(time.DateTime)
	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx:        context.Background(),
				Fs:         Fs,
				taeFiles:   nil,
				backupTime: "",
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.Error(t, err)
				return true
			},
		},
		{
			name: "t2",
			args: args{
				ctx:        context.Background(),
				Fs:         Fs,
				taeFiles:   nil,
				backupTime: ts,
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.NoError(t, err)
				//check file
				check, err2 := readFileAndCheck(context.Background(), Fs, taeList)
				assert.NoError(t, err2)
				assert.Equal(t, check, []byte(""))
				check, err2 = readFileAndCheck(context.Background(), Fs, taeSum)
				assert.NoError(t, err2)
				lines, err2 := fromCsvBytes(check)
				assert.NoError(t, err2)
				assert.Equal(t, lines[0][0], ts)
				assert.Equal(t, lines[0][1], "0")
				return false
			},
		},
		{
			name: "t3",
			args: args{
				ctx:        context.Background(),
				Fs:         nil,
				taeFiles:   nil,
				backupTime: "",
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.Error(t, err)
				return true
			},
		},
		{
			name: "t4",
			args: args{
				ctx: context.Background(),
				Fs:  Fs2,
				taeFiles: []*taeFile{
					{
						path:     "t1",
						size:     1,
						checksum: []byte{1},
					},
				},
				backupTime: ts,
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.NoError(t, err)
				//check file
				check, err2 := readFileAndCheck(context.Background(), Fs2, taeList)
				assert.NoError(t, err2)
				lines, err2 := fromCsvBytes(check)
				assert.NoError(t, err2)
				assert.Equal(t, lines[0][0], "t1")
				assert.Equal(t, lines[0][1], "1")
				assert.Equal(t, lines[0][2], hexStr([]byte{1}))
				check, err2 = readFileAndCheck(context.Background(), Fs2, taeSum)
				assert.NoError(t, err2)
				lines, err2 = fromCsvBytes(check)
				assert.NoError(t, err2)
				assert.Equal(t, lines[0][0], ts)
				assert.Equal(t, lines[0][1], "1")
				return false
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.wantErr(t, saveTaeFilesList(tt.args.ctx, tt.args.Fs, tt.args.taeFiles, tt.args.backupTime, tt.args.backupTime, ""), fmt.Sprintf("saveTaeFilesList(%v, %v, %v, %v)", tt.args.ctx, tt.args.Fs, tt.args.taeFiles, tt.args.backupTime))
		})
	}
}

func Test_saveMetas(t *testing.T) {
	type args struct {
		ctx context.Context
		cfg *Config
	}

	Fs := getTestFs(t, true)

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx: context.Background(),
				cfg: nil,
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.Error(t, err)
				return false
			},
		},
		{
			name: "t2",
			args: args{
				ctx: context.Background(),
				cfg: &Config{
					Timestamp:  types.TS{},
					GeneralDir: Fs,
					SharedFs:   nil,
					TaeDir:     nil,
					HAkeeper:   nil,
					Metas: &Metas{
						metas: []*Meta{
							{
								Typ:     TypeVersion,
								Version: "version",
							},
							{
								Typ:       TypeBuildinfo,
								Buildinfo: "build_info",
							},
							{
								Typ:              TypeLaunchconfig,
								LaunchConfigFile: "launch_conf",
							},
							{
								Typ:              TypeLaunchconfig,
								SubTyp:           CnConfig,
								LaunchConfigFile: "launch_cn_conf",
							},
						},
					},
				},
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.NoError(t, err)
				check, err2 := readFileAndCheck(context.Background(), Fs, moMeta)
				assert.NoError(t, err2)
				lines, err2 := fromCsvBytes(check)
				assert.NoError(t, err2)
				assert.Equal(t, lines[0][0], "version")
				assert.Equal(t, lines[0][1], "version")
				assert.Equal(t, lines[1][0], "buildinfo")
				assert.Equal(t, lines[1][1], "build_info")
				assert.Equal(t, lines[2][0], "launchconfig")
				assert.Equal(t, lines[2][1], "")
				assert.Equal(t, lines[2][2], "launch_conf")
				assert.Equal(t, lines[3][0], "launchconfig")
				assert.Equal(t, lines[3][1], CnConfig)
				assert.Equal(t, lines[3][2], "launch_cn_conf")
				return false
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.wantErr(t, saveMetas(tt.args.ctx, tt.args.cfg), fmt.Sprintf("saveMetas(%v, %v)", tt.args.ctx, tt.args.cfg))
		})
	}
}

func Test_backupConfigFile(t *testing.T) {
	type args struct {
		ctx        context.Context
		typ        string
		configPath string
		cfg        *Config
	}

	Fs := getTestFs(t, true)
	file := getTempFile(t, "", "t1", "test_t1")

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx:        context.Background(),
				typ:        "",
				configPath: "",
				cfg:        nil,
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.Error(t, err)
				return true
			},
		},
		{
			name: "t2",
			args: args{
				ctx:        context.Background(),
				typ:        CnConfig,
				configPath: file.Name(),
				cfg: &Config{
					Timestamp:  types.TS{},
					GeneralDir: Fs,
					SharedFs:   nil,
					TaeDir:     nil,
					HAkeeper:   nil,
					Metas:      &Metas{},
				},
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.NoError(t, err)
				list, err2 := fileservice.SortedList(Fs.List(context.Background(), configDir))
				assert.NoError(t, err2)
				var configFile string
				for _, entry := range list {
					if entry.IsDir {
						continue
					}
					configFile = entry.Name
					break
				}
				check, err2 := readFileAndCheck(context.Background(), Fs, configDir+"/"+configFile)
				assert.NoError(t, err2)
				assert.Equal(t, check, []byte("test_t1"))
				return true
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.wantErr(t, backupConfigFile(tt.args.ctx, tt.args.typ, tt.args.configPath, tt.args.cfg), fmt.Sprintf("backupConfigFile(%v, %v, %v, %v)", tt.args.ctx, tt.args.typ, tt.args.configPath, tt.args.cfg))
		})
	}
}

var _ logservice.BRHAKeeperClient = new(dumpHakeeper)

const (
	backupData = "backup_data"
)

type dumpHakeeper struct {
}

func (d *dumpHakeeper) Close() error {
	//TODO implement me
	panic("implement me")
}

func (d *dumpHakeeper) GetBackupData(ctx context.Context) ([]byte, error) {
	return []byte(backupData), nil
}

func Test_backupHakeeper(t *testing.T) {
	type args struct {
		ctx    context.Context
		config *Config
	}
	etlFs := getTestFs(t, true)
	taeFs := getTestFs(t, false)

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx:    context.Background(),
				config: nil,
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.Error(t, err)
				return false
			},
		},
		{
			name: "t2",
			args: args{
				ctx: context.Background(),
				config: &Config{
					Timestamp:  types.TS{},
					GeneralDir: nil,
					SharedFs:   nil,
					TaeDir:     nil,
					HAkeeper:   nil,
					Metas:      &Metas{},
				},
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.Error(t, err)
				return false
			},
		},
		{
			name: "t3",
			args: args{
				ctx: context.Background(),
				config: &Config{
					Timestamp:  types.TS{},
					GeneralDir: etlFs,
					SharedFs:   nil,
					TaeDir:     etlFs,
					HAkeeper:   &dumpHakeeper{},
					Metas:      &Metas{},
				},
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.NoError(t, err)
				check, err2 := readFileAndCheck(context.Background(), etlFs, hakeeperDir+"/"+HakeeperFile)
				assert.NoError(t, err2)
				assert.Equal(t, check, []byte(backupData))
				return false
			},
		},
		{
			name: "t4",
			args: args{
				ctx: context.Background(),
				config: &Config{
					Timestamp:  types.TS{},
					GeneralDir: etlFs,
					SharedFs:   nil,
					TaeDir:     taeFs,
					HAkeeper:   &dumpHakeeper{},
					Metas:      &Metas{},
				},
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.NoError(t, err)
				check, err2 := readFileAndCheck(context.Background(), taeFs, hakeeperDir+"/"+HakeeperFile)
				assert.NoError(t, err2)
				assert.Equal(t, check, []byte(backupData))
				return false
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.wantErr(t, backupHakeeper(tt.args.ctx, tt.args.config), fmt.Sprintf("backupHakeeper(%v, %v)", tt.args.ctx, tt.args.config))
		})
	}
}

func TestBackup(t *testing.T) {
	type args struct {
		ctx context.Context
		bs  *tree.BackupStart
		cfg *Config
	}

	stubs := gostub.StubFunc(&backupTae, nil)
	defer stubs.Reset()

	tDir := getTempDir(t, "test")
	tf1 := getTempFile(t, "", "t1", "test_t1")

	bs := &tree.BackupStart{
		IsS3:        false,
		Dir:         tDir,
		Parallelism: "10",
	}

	//backup configs
	SaveLaunchConfigPath(CnConfig, []string{tf1.Name()})

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "t1",
			args: args{
				ctx: nil,
				bs:  bs,
				cfg: nil,
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				assert.Error(t, err)
				return false
			},
		},
		{
			name: "t2",
			args: args{
				ctx: fileservice.WithSQLFileAccess(context.Background(), "sys", "moadmin"),
				bs:  bs,
				cfg: &Config{
					Timestamp:  types.TS{},
					GeneralDir: nil,
					SharedFs:   nil,
					TaeDir:     nil,
					HAkeeper:   &dumpHakeeper{},
					Metas:      NewMetas(),
					copyFiles:  backupFileCopier{statSource: true},
				},
			},
			wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
				cfg := i[0].(*Config)
				assert.NoError(t, err)
				assert.NotNil(t, cfg)
				assert.False(t, cfg.copyFiles.statSource, "local backup must reset MinIO-only copy policy")

				//checkup config files
				list, err2 := fileservice.SortedList(cfg.GeneralDir.List(context.Background(), configDir))
				assert.NoError(t, err2)
				var configFile string
				for _, entry := range list {
					if entry.IsDir {
						continue
					}
					configFile = entry.Name
					break
				}
				check, err2 := readFileAndCheck(context.Background(), cfg.GeneralDir, configDir+"/"+configFile)
				assert.NoError(t, err2)
				assert.Equal(t, check, []byte("test_t1"))

				//check hakeeper files
				check, err2 = readFileAndCheck(context.Background(), cfg.TaeDir, hakeeperDir+"/"+HakeeperFile)
				assert.NoError(t, err2)
				assert.Equal(t, check, []byte(backupData))

				//check metas
				check, err2 = readFileAndCheck(context.Background(), cfg.GeneralDir, moMeta)
				assert.NoError(t, err2)
				lines, err2 := fromCsvBytes(check)
				assert.NoError(t, err2)
				assert.Equal(t, lines[0][0], "version")
				assert.Equal(t, lines[0][1], Version)
				assert.Equal(t, lines[1][0], "buildinfo")
				assert.Equal(t, lines[1][1], buildInfo())
				assert.Equal(t, lines[2][0], "launchconfig")
				assert.Equal(t, lines[2][1], CnConfig)
				assert.Equal(t, lines[2][2], cfg.Metas.metas[2].LaunchConfigFile)
				return false
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime.RunTest(
				"",
				func(rt runtime.Runtime) {
					tt.wantErr(t, Backup(tt.args.ctx, "", tt.args.bs, tt.args.cfg), tt.args.cfg, fmt.Sprintf("Backup(%v, %v, %v)", tt.args.ctx, tt.args.bs, tt.args.cfg))
				},
			)
		})
	}
}

func TestBackupProtectionCleanup(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"success", nil}, {"missing source", moerr.NewFileNotFoundNoCtx("required")}, {"canceled", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mp := mpool.MustNewZero()
				defer mpool.DeleteMPool(mp)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				renewing := make(chan struct{})
				stopped := make(chan struct{})
				registered, removed := false, false
				exec := &mockSQLExecutor{execFunc: func(ctx context.Context, sql string, _ executor.Options) (executor.Result, error) {
					if strings.Contains(sql, "unregister_backup_protection.") {
						require.NoError(t, ctx.Err())
						_, bounded := ctx.Deadline()
						require.True(t, bounded)
						select {
						case <-stopped:
						default:
							t.Fatal("removed protection before renewal stopped")
						}
						removed = true
					} else if registered {
						close(renewing)
						<-ctx.Done()
						close(stopped)
						return executor.Result{}, ctx.Err()
					} else {
						registered = true
					}
					return protectionResponse(mp, protectionOK)
				}}
				err := withBackupProtection(ctx, exec, executor.Options{}, func(ctx context.Context) error {
					<-renewing
					if tc.err == context.Canceled {
						cancel()
					}
					return tc.err
				})
				require.ErrorIs(t, err, tc.err)
				require.True(t, removed)
				require.Zero(t, mp.CurrNB())
			})
		})
	}
}
