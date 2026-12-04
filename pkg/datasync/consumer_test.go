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

package datasync

import (
	"context"
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestFS() fileservice.FileService {
	shared, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName,
		fileservice.DisabledCacheConfig,
		nil,
	)
	if err != nil {
		panic(err)
	}
	standby, err := fileservice.NewMemoryFS(
		defines.StandbyFileServiceName,
		fileservice.DisabledCacheConfig,
		nil,
	)
	if err != nil {
		panic(err)
	}
	fs, err := fileservice.NewFileServices(
		defines.SharedFileServiceName,
		shared,
		standby,
	)
	if err != nil {
		panic(err)
	}
	return fs
}

func createTestConsumer(fs fileservice.FileService, db *testutil.TestEngine) *consumer {
	if fs == nil {
		fs = newTestFS()
	}
	rt := runtime.DefaultRuntime()
	var writeLsn, syncedLsn atomic.Uint64
	ms := newMockServer()
	w := newConsumer(
		*newCommon().withLog(rt.Logger()).withRuntime(rt),
		fs,
		&writeLsn,
		&syncedLsn,
		withLogClient(newMockLogClient(ms, logShardID)),
		withUpstreamLogClient(newMockLogClient(ms, upstreamLogShardID)),
		withTxnClient(newMockTxnClient(db)),
		withWaitPermissionInterval(time.Millisecond*10),
	)
	return w.(*consumer)
}

func TestCopyFile(t *testing.T) {
	defer leaktest.AfterTest(t)()

	c := createTestConsumer(nil, nil)
	assert.NotNil(t, c)
	defer c.Close()

	ctx := context.Background()
	fileName := "name1"
	fileContent := "test content"
	vec := fileservice.IOVector{
		FilePath: fileName,
		Entries: []fileservice.IOEntry{
			{
				Offset: 0,
				Size:   int64(len(fileContent)),
				Data:   []byte(fileContent),
			},
		},
	}
	assert.NoError(t, c.srcFS.Write(ctx, vec))
	assert.NoError(t, c.copyFile(ctx, fileName, ""))
	e, err := c.dstFS.StatFile(ctx, fileName)
	assert.NoError(t, err)
	assert.NotNil(t, e)
	assert.Equal(t, fileName, e.Name)
	assert.Equal(t, int64(len(fileContent)), e.Size)
	assert.False(t, e.IsDir)
	// already exists.
	assert.NoError(t, c.copyFile(ctx, fileName, ""))
	// directory not exists.
	assert.Error(t, c.copyFile(ctx, fileName, "/test"))
}

func TestCopyFiles(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("wrong location format", func(t *testing.T) {
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		ctx := context.Background()
		locations := make([]string, 0, 1)
		// invalid file name
		fileName := fmt.Sprintf("%s_aaa", uuid.New().String())
		location := fmt.Sprintf("%s_0_1_1_1_0_0", fileName)
		locations = append(locations, location)
		fileContent := "test content"
		vec := fileservice.IOVector{
			FilePath: fileName,
			Entries: []fileservice.IOEntry{
				{
					Offset: 0,
					Size:   int64(len(fileContent)),
					Data:   []byte(fileContent),
				},
			},
		}
		assert.NoError(t, c.srcFS.Write(ctx, vec))
		assert.Error(t, c.copyFiles(ctx, locations, ""))
		entries, err := fileservice.SortedList(c.dstFS.List(ctx, ""))
		assert.NoError(t, err)
		assert.Equal(t, 0, len(entries))
	})

	t.Run("failed to copy", func(t *testing.T) {
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		ctx := context.Background()
		locations := make([]string, 0, 1)
		fileName := fmt.Sprintf("%s_00000", uuid.New().String())
		location := fmt.Sprintf("%s_0_1_1_1_0_0", fileName)
		locations = append(locations, location)
		fileContent := "test content"
		vec := fileservice.IOVector{
			FilePath: fileName,
			Entries: []fileservice.IOEntry{
				{
					Offset: 0,
					Size:   int64(len(fileContent)),
					Data:   []byte(fileContent),
				},
			},
		}
		assert.NoError(t, c.srcFS.Write(ctx, vec))
		assert.Error(t, c.copyFiles(ctx, locations, "/nodir"))
		entries, err := fileservice.SortedList(c.dstFS.List(ctx, ""))
		assert.NoError(t, err)
		assert.Equal(t, 0, len(entries))
	})

	t.Run("ok", func(t *testing.T) {
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		ctx := context.Background()
		var locations []string
		for i := 0; i < 100; i++ {
			fileName := fmt.Sprintf("%s_%05d", uuid.New().String(), i)
			location := fmt.Sprintf("%s_0_1_1_1_0_0", fileName)
			locations = append(locations, location)
			fileContent := "test content"
			vec := fileservice.IOVector{
				FilePath: fileName,
				Entries: []fileservice.IOEntry{
					{
						Offset: 0,
						Size:   int64(len(fileContent)),
						Data:   []byte(fileContent),
					},
				},
			}
			assert.NoError(t, c.srcFS.Write(ctx, vec))
		}
		assert.NoError(t, c.copyFiles(ctx, locations, ""))
		entries, err := fileservice.SortedList(c.dstFS.List(ctx, ""))
		assert.NoError(t, err)
		assert.Equal(t, 100, len(entries))
	})
}

func withCheckpointData(t *testing.T, f func(
	ctx context.Context,
	fs fileservice.FileService,
	db *testutil.TestEngine,
)) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts := config.WithLongScanAndCKPOptsAndQuickGC(nil)
	opts.Fs = newTestFS()
	db := testutil.NewTestEngine(ctx, "datasync", t, opts)
	defer func() {
		opts.Fs.Close(ctx)
		_ = db.Close()
	}()

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	db.BindSchema(schema)
	testutil.CreateRelation(t, db.DB, "db", schema, true)

	totalRows := uint64(schema.Extra.BlockMaxRows * 30)
	bat := testutils.MockSchemaBatch(schema, int(totalRows))
	defer bat.Close()
	bats := bat.Split(100)

	var wg sync.WaitGroup
	pool, _ := ants.NewPool(80)
	defer pool.Release()

	for _, data := range bats {
		wg.Add(1)
		err := pool.Submit(testutil.AppendClosure(t, data, schema.Name, db.DB, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()
	{
		txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
		testutil.CheckAllColRowsByScan(t, rel, int(totalRows), false)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	db.ForceLongCheckpointTruncate()
	db.ForceLongCheckpointTruncate()

	f(ctx, opts.Fs, db)
}

func TestParseCheckpointLocations(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("empty", func(t *testing.T) {
		var c consumer
		locations, err := c.parseCheckpointLocations(context.Background(), "")
		assert.NoError(t, err)
		assert.Equal(t, 0, len(locations))
	})

	t.Run("wrong format 1", func(t *testing.T) {
		var c consumer
		locations, err := c.parseCheckpointLocations(context.Background(), "1:2:3")
		assert.NoError(t, err)
		assert.Equal(t, 0, len(locations))
	})

	t.Run("wrong format 2", func(t *testing.T) {
		var c consumer
		locations, err := c.parseCheckpointLocations(context.Background(), "1:aaa")
		assert.Error(t, err)
		assert.Equal(t, 0, len(locations))
	})

	t.Run("wrong format 3", func(t *testing.T) {
		var c consumer
		locations, err := c.parseCheckpointLocations(context.Background(),
			"0191b752-b7af-76d9-af25-e702423dc08a_00a00_1_2364_1046_9541_0_0:12")
		assert.Error(t, err)
		assert.Equal(t, 0, len(locations))
	})

	t.Run("not eixsts", func(t *testing.T) {
		var c consumer
		c.srcFS = newTestFS()
		locations, err := c.parseCheckpointLocations(context.Background(),
			"0191b752-b7af-76d9-af25-e702423dc08a_00000_1_2364_1046_9541_0_0:12")
		assert.Error(t, err)
		assert.Equal(t, 0, len(locations))
	})

	t.Run("ok", func(t *testing.T) {
		withCheckpointData(t, func(ctx context.Context, fs fileservice.FileService, db *testutil.TestEngine) {
			c := createTestConsumer(fs, db)
			assert.NotNil(t, c)
			defer c.Close()
			ckp, err := c.txnClient.getLatestCheckpoint(ctx)
			assert.NoError(t, err)
			assert.NotNil(t, ckp)
			locations, err := c.parseCheckpointLocations(ctx, ckp.Location)
			assert.NoError(t, err)
			assert.Equal(t, 35, len(locations))
		})
	})
}

func TestFullSync(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("error", func(t *testing.T) {
		var c consumer
		err := c.fullSync(context.Background(), "1:aaa")
		assert.Error(t, err)
	})

	t.Run("ok", func(t *testing.T) {
		withCheckpointData(t, func(ctx context.Context, fs fileservice.FileService, db *testutil.TestEngine) {
			c := createTestConsumer(fs, db)
			assert.NotNil(t, c)
			defer c.Close()
			ckp, err := c.txnClient.getLatestCheckpoint(ctx)
			assert.NoError(t, err)
			assert.NotNil(t, ckp)
			err = c.fullSync(ctx, ckp.Location)
			assert.NoError(t, err)
			files, err := fileservice.SortedList(c.dstFS.List(ctx, ""))
			assert.NoError(t, err)
			assert.Equal(t, 35, len(files))
		})
	})
}

func TestConsume(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("already consumed", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		assert.NoError(t, c.consume(ctx, logservice.LogRecord{
			Lsn: 6,
		}, false))
		assert.Equal(t, initSyncedLsn, c.syncedLsn.Load())
	})

	t.Run("empty data", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		assert.NoError(t, c.consume(ctx, logservice.LogRecord{
			Lsn: 10,
		}, false))
		assert.Equal(t, initSyncedLsn, c.syncedLsn.Load())
	})

	t.Run("invalid location", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		assert.NoError(t, c.consume(ctx, logservice.LogRecord{
			Lsn:  10,
			Data: []byte("invalid"),
		}, false))
		assert.Equal(t, initSyncedLsn, c.syncedLsn.Load())
	})

	t.Run("file not found", func(t *testing.T) {
		rec, fileName, err := genRecordWithLocation(8, 0)
		assert.NoError(t, err)
		assert.Equal(t,
			[]string{fmt.Sprintf("%s_0_0_0_0_0_0", fileName)},
			getLocations(rec, ""),
		)

		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		assert.Error(t, c.consume(ctx, logservice.LogRecord{
			Lsn:  10,
			Data: rec.Data,
		}, false))
		assert.Equal(t, initSyncedLsn, c.syncedLsn.Load())
	})

	t.Run("ok", func(t *testing.T) {
		rec, fileName, err := genRecordWithLocation(8, 0)
		assert.NoError(t, err)
		assert.Equal(t,
			[]string{fmt.Sprintf("%s_0_0_0_0_0_0", fileName)},
			getLocations(rec, ""),
		)

		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		assert.NoError(t, c.srcFS.Write(ctx, fileservice.IOVector{
			FilePath: fileName,
			Entries: []fileservice.IOEntry{
				{
					Offset: 0,
					Size:   4,
					Data:   []byte("test"),
				},
			},
		}))
		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		assert.NoError(t, c.consume(ctx, logservice.LogRecord{
			Lsn:  10,
			Data: rec.Data,
		}, false))
		assert.Equal(t, uint64(10), c.syncedLsn.Load())
	})
}

func TestConsumeEntries(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("not upstream, failed", func(t *testing.T) {
		var upstreamLsn uint64 = 100
		rec, fileName, err := genRecordWithLocation(8, upstreamLsn)
		assert.NoError(t, err)
		assert.Equal(t,
			[]string{fmt.Sprintf("%s_0_0_0_0_0_0", fileName)},
			getLocations(rec, ""),
		)

		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		err = c.consumeEntries(ctx, []logservice.LogRecord{
			{
				Lsn:  10,
				Data: rec.Data,
			},
		}, false)
		assert.Error(t, err)
		assert.Equal(t, uint64(8), c.syncedLsn.Load())
		assert.Equal(t, uint64(0), c.lastRequiredLsn)
	})

	t.Run("not upstream, log api error", func(t *testing.T) {
		var upstreamLsn uint64 = 100
		rec, fileName, err := genRecordWithLocation(8, upstreamLsn)
		assert.NoError(t, err)
		assert.Equal(t,
			[]string{fmt.Sprintf("%s_0_0_0_0_0_0", fileName)},
			getLocations(rec, ""),
		)

		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		assert.NoError(t, c.srcFS.Write(ctx, fileservice.IOVector{
			FilePath: fileName,
			Entries: []fileservice.IOEntry{
				{
					Offset: 0,
					Size:   4,
					Data:   []byte("test"),
				},
			},
		}))
		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		lc := c.logClient.(*mockLogClient)
		lc.fakeError("setRequiredLsn")
		defer lc.clearFakeError("setRequiredLsn")
		err = c.consumeEntries(ctx, []logservice.LogRecord{
			{
				Lsn:  10,
				Data: rec.Data,
			},
		}, false)
		assert.Error(t, err)
		assert.Equal(t, uint64(10), c.syncedLsn.Load())
		assert.Equal(t, uint64(0), c.lastRequiredLsn)
	})

	t.Run("not upstream, ok", func(t *testing.T) {
		var upstreamLsn uint64 = 100
		rec, fileName, err := genRecordWithLocation(8, upstreamLsn)
		assert.NoError(t, err)
		assert.Equal(t,
			[]string{fmt.Sprintf("%s_0_0_0_0_0_0", fileName)},
			getLocations(rec, ""),
		)

		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		assert.NoError(t, c.srcFS.Write(ctx, fileservice.IOVector{
			FilePath: fileName,
			Entries: []fileservice.IOEntry{
				{
					Offset: 0,
					Size:   4,
					Data:   []byte("test"),
				},
			},
		}))
		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		err = c.consumeEntries(ctx, []logservice.LogRecord{
			{
				Lsn:  10,
				Data: rec.Data,
			},
		}, false)
		assert.NoError(t, err)
		assert.Equal(t, uint64(10), c.syncedLsn.Load())
		assert.Equal(t, upstreamLsn+1, c.lastRequiredLsn)
	})

	t.Run("not upstream, not location entry", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		err := c.consumeEntries(ctx, []logservice.LogRecord{
			{
				Lsn:  10,
				Data: dataWithValidVersion(make([]byte, 100)),
			},
		}, false)
		assert.NoError(t, err)
		assert.Equal(t, uint64(8), c.syncedLsn.Load())
		assert.Equal(t, uint64(0), c.lastRequiredLsn)
	})

	t.Run("upstream, log api error", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		lc := c.logClient.(*mockLogClient)
		lc.fakeError("setRequiredLsn")
		defer lc.clearFakeError("setRequiredLsn")
		err := c.consumeEntries(ctx, []logservice.LogRecord{
			{
				Lsn:  10,
				Data: dataWithValidVersion(make([]byte, 100)),
			},
		}, true)
		assert.Error(t, err)
		assert.Equal(t, uint64(8), c.syncedLsn.Load())
		assert.Equal(t, uint64(0), c.lastRequiredLsn)
	})

	t.Run("upstream, ok", func(t *testing.T) {
		var upstreamLsn uint64 = 100
		rec, fileName, err := genRecordWithLocation(8, upstreamLsn)
		assert.NoError(t, err)
		assert.Equal(t,
			[]string{fmt.Sprintf("%s_0_0_0_0_0_0", fileName)},
			getLocations(rec, ""),
		)

		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		assert.NoError(t, c.srcFS.Write(ctx, fileservice.IOVector{
			FilePath: fileName,
			Entries: []fileservice.IOEntry{
				{
					Offset: 0,
					Size:   4,
					Data:   []byte("test"),
				},
			},
		}))
		var initSyncedLsn uint64 = 8
		c.syncedLsn.Store(initSyncedLsn)
		err = c.consumeEntries(ctx, []logservice.LogRecord{
			{
				Lsn:  10,
				Data: rec.Data,
			},
		}, true)
		assert.NoError(t, err)
		assert.Equal(t, uint64(8), c.syncedLsn.Load())
		assert.Equal(t, uint64(10+1), c.lastRequiredLsn)
	})
}

func TestCheckRole(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("no leader ID", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		c.common.setShardReplicaID(logShardID, 10)
		assert.Equal(t, false, c.checkRole(ctx))
	})

	t.Run("shard not start", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)
		assert.Equal(t, false, c.checkRole(ctx))
	})

	t.Run("log api error", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		lc := c.logClient.(*mockLogClient)
		lc.fakeError("getLeaderID")
		defer lc.clearFakeError("getLeaderID")
		assert.Equal(t, false, c.checkRole(ctx))
	})

	t.Run("ok", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)
		assert.Equal(t, true, c.checkRole(ctx))
	})
}

func TestCleanState(t *testing.T) {
	defer leaktest.AfterTest(t)()
	makeLeader := func(t *testing.T, c *consumer) {
		t.Helper()
		c.logClient.(*mockLogClient).setLeaderID(2)
		c.common.setShardReplicaID(logShardID, 2)
		require.True(t, c.checkRole(context.Background()))
	}

	t.Run("log api error", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		makeLeader(t, c)
		count := 10
		for i := 0; i < count; i++ {
			lsn, err := c.logClient.write(ctx, nil)
			assert.NoError(t, err)
			assert.Equal(t, uint64(i)+1, lsn)
		}
		lc := c.logClient.(*mockLogClient)
		lc.failNext("getLatestLsn", 5)
		c.cleanState(ctx, time.Millisecond)
		calls, failures := lc.callStats("getLatestLsn")
		assert.Equal(t, 6, calls)
		assert.Equal(t, 5, failures)
		assert.Equal(t, uint64(count), c.syncedLsn.Load())
		requiredLsn, err := c.upstreamLogClient.getRequiredLsnWithRetry(ctx)
		assert.NoError(t, err)
		assert.Equal(t, uint64(0), requiredLsn)
	})

	t.Run("upstream log api error", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		makeLeader(t, c)
		count := 10
		for i := 0; i < count; i++ {
			lsn, err := c.logClient.write(ctx, nil)
			assert.NoError(t, err)
			assert.Equal(t, uint64(i)+1, lsn)
		}
		lc := c.logClient.(*mockLogClient)
		lc.failNext("setRequiredLsn", 5)
		c.cleanState(ctx, time.Millisecond)
		calls, failures := lc.callStats("setRequiredLsn")
		assert.Equal(t, 6, calls)
		assert.Equal(t, 5, failures)
		assert.Equal(t, uint64(count), c.syncedLsn.Load())
		requiredLsn, err := c.logClient.getRequiredLsnWithRetry(ctx)
		assert.NoError(t, err)
		assert.Equal(t, uint64(0), requiredLsn)
	})

	t.Run("ok", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		makeLeader(t, c)
		count := 10
		for i := 0; i < count; i++ {
			lsn, err := c.logClient.write(ctx, nil)
			assert.NoError(t, err)
			assert.Equal(t, uint64(i)+1, lsn)
		}
		c.cleanState(ctx, time.Millisecond)
		assert.Equal(t, uint64(count), c.syncedLsn.Load())
		requiredLsn, err := c.logClient.getRequiredLsnWithRetry(ctx)
		assert.NoError(t, err)
		assert.Equal(t, uint64(0), requiredLsn)
	})
	t.Run("stale required LSN owner", func(t *testing.T) {
		c := createTestConsumer(nil, nil)
		defer c.Close()
		makeLeader(t, c)
		lc := c.logClient.(*mockLogClient)
		require.NoError(t, lc.setRequiredLsn(context.Background(), 99))
		lc.s.mu.Lock()
		lc.s.values[logShardID].requiredOwner++
		lc.s.values[logShardID].requiredRevision++
		lc.s.mu.Unlock()
		c.syncedLsn.Store(7)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c.cleanState(ctx, time.Millisecond)
		require.NoError(t, ctx.Err(), "a stale owner must stop cleanup without retrying")
		require.Equal(t, uint64(7), c.syncedLsn.Load())
		required, err := lc.getRequiredLsn(context.Background())
		require.NoError(t, err)
		require.Equal(t, uint64(99), required)
	})
	t.Run("canceled before cleanup", func(t *testing.T) {
		c := createTestConsumer(nil, nil)
		defer c.Close()
		lc := c.logClient.(*mockLogClient)
		c.syncedLsn.Store(7)
		require.NoError(t, lc.setRequiredLsn(context.Background(), 99))
		lc.failNext("getLatestLsn", 0)
		lc.failNext("setRequiredLsn", 0)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		c.cleanState(ctx, time.Millisecond)
		latestCalls, _ := lc.callStats("getLatestLsn")
		requiredCalls, _ := lc.callStats("setRequiredLsn")
		require.Zero(t, latestCalls)
		require.Zero(t, requiredCalls)
		require.Equal(t, uint64(7), c.syncedLsn.Load())
		required, err := lc.getRequiredLsn(context.Background())
		require.NoError(t, err)
		require.Equal(t, uint64(99), required)
	})

	t.Run("canceled during cleanup backoff", func(t *testing.T) {
		for _, fault := range []string{"getLatestLsn", "setRequiredLsn"} {
			t.Run(fault, func(t *testing.T) {
				c := createTestConsumer(nil, nil)
				makeLeader(t, c)
				parent, cancel := context.WithCancel(context.Background())
				ctx := &cleanupWaitContext{Context: parent, waiting: make(chan struct{})}
				var done chan struct{}
				defer func() {
					cancel()
					if done == nil {
						c.Close()
						return
					}
					select {
					case <-done:
						c.Close()
					case <-time.After(35 * time.Second):
						t.Error("cleanup did not stop; retaining live dependencies")
					}
				}()
				lc := c.logClient.(*mockLogClient)
				_, err := lc.write(context.Background(), nil)
				require.NoError(t, err)
				require.NoError(t, lc.setRequiredLsn(context.Background(), 99))
				lc.failNext("getLatestLsn", 0)
				lc.failNext("setRequiredLsn", 0)
				lc.fakeError(fault)
				c.logClient = &cancellationLogClient{
					LogClient: lc,
					getLatest: func(ctxArg context.Context) (uint64, error) {
						lsn, err := lc.getLatestLsnWithRetry(ctxArg)
						if err != nil {
							ctx.armed.Store(true)
						}
						return lsn, err
					},
					setRequired: func(ctxArg context.Context, lsn uint64) error {
						err := lc.setRequiredLsnWithRetry(ctxArg, lsn)
						if err != nil {
							ctx.armed.Store(true)
						}
						return err
					},
				}
				done = make(chan struct{})
				go func() {
					c.cleanState(ctx, 30*time.Second)
					close(done)
				}()
				select {
				case <-ctx.waiting:
				case <-done:
					t.Fatal("cleanup returned before entering retry wait")
				case <-time.After(time.Second):
					t.Fatal("cleanup did not enter retry wait")
				}
				require.NoError(t, parent.Err())
				select {
				case <-done:
					t.Fatal("cleanup returned before cancellation")
				default:
				}
				cancel()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("cleanup wait ignored cancellation")
				}
				latestCalls, _ := lc.callStats("getLatestLsn")
				requiredCalls, _ := lc.callStats("setRequiredLsn")
				require.Equal(t, 1, latestCalls)
				wantRequired := 0
				var wantSynced uint64
				if fault == "setRequiredLsn" {
					wantRequired = 1
				}
				require.Equal(t, wantRequired, requiredCalls)
				require.Equal(t, wantSynced, c.syncedLsn.Load())
				required, err := lc.getRequiredLsn(context.Background())
				require.NoError(t, err)
				require.Equal(t, uint64(99), required)
			})
		}
	})
}

func TestInitSyncedLsn(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("log api error", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		lc := c.logClient.(*mockLogClient)
		lc.fakeError("getTruncatedLsn")
		defer lc.clearFakeError("getTruncatedLsn")
		assert.Error(t, c.initSyncedLsn(ctx))
	})

	t.Run("ok", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		count := 10
		for i := 0; i < count; i++ {
			lsn, err := c.logClient.write(ctx, nil)
			assert.NoError(t, err)
			assert.Equal(t, uint64(i)+1, lsn)
		}
		assert.NoError(t, c.logClient.truncate(ctx, 5))
		assert.NoError(t, c.initSyncedLsn(ctx))
		assert.Equal(t, uint64(5), c.syncedLsn.Load())
	})
}

func TestWaitPermission(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("context canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		cancel()
		assert.Error(t, c.waitPermission(ctx, time.Millisecond*10))
	})

	t.Run("ok", func(t *testing.T) {
		ctx := context.Background()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)
		assert.NoError(t, c.waitPermission(ctx, time.Millisecond*10))
	})
}

func TestLoopWork(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("context canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		cancel()
		assert.Equal(t, context.Canceled, c.loop(ctx, time.Second))
	})

	t.Run("wrong role", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		assert.NoError(t, c.loop(ctx, time.Second))
	})

	t.Run("empty entries", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		// set role
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)

		c.syncedLsn.Store(10)
		c.writeLsn.Store(20)
		readEntries := make(chan struct{}, 1)
		lc.readEntriesEvent = readEntries
		loopDone := make(chan struct{})
		var loopErr error
		go func() {
			loopErr = c.loop(ctx, time.Millisecond)
			close(loopDone)
		}()
		defer func() {
			cancel()
			select {
			case <-loopDone:
				c.Close()
			case <-time.After(time.Second):
				t.Error("consumer loop did not stop")
			}
		}()
		select {
		case <-readEntries:
		case <-loopDone:
			t.Fatal("consumer exited before reading")
		case <-time.After(time.Second):
			t.Fatal("consumer did not read")
		}
		cancel()
		select {
		case <-loopDone:
			assert.Equal(t, context.Canceled, loopErr)
		case <-time.After(time.Second):
			t.Fatal("consumer loop did not stop after cancellation")
		}
	})

	t.Run("file not found entries", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		// set role
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)

		for i := 1; i <= 30; i++ {
			rec, _, err := genRecordWithLocation(0, uint64(i))
			assert.NoError(t, err)
			lsn, err := c.logClient.write(ctx, rec.Data)
			assert.NoError(t, err)
			assert.Equal(t, uint64(i), lsn)
		}

		c.syncedLsn.Store(10)
		c.writeLsn.Store(20)
		assert.True(t, moerr.IsMoErrCode(c.loop(ctx, time.Millisecond), moerr.ErrFileNotFound))
		assert.Equal(t, uint64(10), c.syncedLsn.Load())
		requiredLsn, err := c.logClient.getRequiredLsn(ctx)
		assert.NoError(t, err)
		assert.Equal(t, uint64(0), requiredLsn)
	})

	t.Run("log api error, then context canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		// set role
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)

		c.syncedLsn.Store(10)
		lc.fakeError("readEntries")
		defer lc.clearFakeError("readEntries")
		c.writeLsn.Store(20)
		readEntries := make(chan struct{}, 1)
		lc.readEntriesEvent = readEntries
		loopDone := make(chan struct{})
		var loopErr error
		go func() {
			loopErr = c.loop(ctx, time.Millisecond)
			close(loopDone)
		}()
		defer func() {
			cancel()
			select {
			case <-loopDone:
				c.Close()
			case <-time.After(time.Second):
				t.Error("consumer loop did not stop")
			}
		}()
		select {
		case <-readEntries:
		case <-loopDone:
			t.Fatal("consumer exited before reading")
		case <-time.After(time.Second):
			t.Fatal("consumer did not read")
		}
		cancel()
		select {
		case <-loopDone:
			assert.Equal(t, context.Canceled, loopErr)
		case <-time.After(time.Second):
			t.Fatal("consumer loop did not stop after cancellation")
		}
		assert.Equal(t, uint64(10), c.syncedLsn.Load())
		requiredLsn, err := c.logClient.getRequiredLsn(ctx)
		assert.NoError(t, err)
		assert.Equal(t, uint64(0), requiredLsn)
	})

	t.Run("valid entries", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		// set role
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)

		for i := 1; i <= 30; i++ {
			rec, fileName, err := genRecordWithLocation(0, uint64(i))
			assert.NoError(t, err)
			assert.NoError(t, c.srcFS.Write(ctx, fileservice.IOVector{
				FilePath: fileName,
				Entries: []fileservice.IOEntry{
					{
						Offset: 0,
						Size:   4,
						Data:   []byte("test"),
					},
				},
			}))
			lsn, err := c.logClient.write(ctx, rec.Data)
			assert.NoError(t, err)
			assert.Equal(t, uint64(i), lsn)
		}

		c.syncedLsn.Store(10)
		c.writeLsn.Store(30)
		loopDone := make(chan error, 1)
		go func() {
			loopDone <- c.loop(ctx, time.Millisecond)
		}()
		joined := false
		defer func() {
			if !joined {
				cancel()
				<-loopDone
			}
		}()
		// The required-LSN update is the completion event for the batch. Waiting
		// on it keeps this test independent of scheduler throughput and still
		// verifies the consumer's externally visible protection state.
		require.Eventually(t, func() bool {
			requiredLsn, err := c.logClient.getRequiredLsn(ctx)
			return err == nil && requiredLsn == 31
		}, 5*time.Second, time.Millisecond)
		cancel()
		assert.Equal(t, context.Canceled, <-loopDone)
		joined = true
		assert.Equal(t, uint64(30), c.syncedLsn.Load())
		requiredLsn, err := c.logClient.getRequiredLsn(ctx)
		assert.NoError(t, err)
		assert.Equal(t, uint64(31), requiredLsn)
	})
}

func TestCompleteData(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("upstream log api error1", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		lc := c.upstreamLogClient.(*mockLogClient)
		lc.fakeError("getLatestLsn")
		defer lc.clearFakeError("getLatestLsn")
		assert.Error(t, c.completeData(ctx))
	})

	t.Run("log api error2", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		lc := c.logClient.(*mockLogClient)
		lc.fakeError("getRequiredLsn")
		defer lc.clearFakeError("getRequiredLsn")
		assert.Error(t, c.completeData(ctx))
	})

	t.Run("log api error3", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		lc := c.logClient.(*mockLogClient)
		lc.fakeError("setRequiredLsn")
		defer lc.clearFakeError("setRequiredLsn")
		assert.Error(t, c.completeData(ctx))
	})

	t.Run("txn api error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()

		tc := c.txnClient.(*mockTxnClient)
		tc.fakeError()
		defer tc.clearFakeError()
		assert.Error(t, c.completeData(ctx))
	})

	t.Run("no checkpoint", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		// set role
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)
		err := c.completeData(ctx)
		assert.NoError(t, err)
		files, err := fileservice.SortedList(c.dstFS.List(ctx, ""))
		assert.NoError(t, err)
		assert.Equal(t, 0, len(files))
		requiredLsn, err := c.logClient.getRequiredLsn(ctx)
		assert.NoError(t, err)
		assert.Equal(t, uint64(1), requiredLsn)
	})

	t.Run("ok, but no entries", func(t *testing.T) {
		withCheckpointData(t, func(ctx context.Context, fs fileservice.FileService, db *testutil.TestEngine) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			c := createTestConsumer(fs, db)
			assert.NotNil(t, c)
			defer c.Close()
			// set role
			c.common.setShardReplicaID(logShardID, 10)
			lc := c.logClient.(*mockLogClient)
			lc.setLeaderID(10)
			err := c.completeData(ctx)
			assert.NoError(t, err)
			files, err := fileservice.SortedList(c.dstFS.List(ctx, ""))
			assert.NoError(t, err)
			assert.Equal(t, 35, len(files))
			requiredLsn, err := c.logClient.getRequiredLsn(ctx)
			assert.NoError(t, err)
			assert.Equal(t, uint64(103), requiredLsn)
		})
	})

	t.Run("ok, there are entries", func(t *testing.T) {
		withCheckpointData(t, func(ctx context.Context, fs fileservice.FileService, db *testutil.TestEngine) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			c := createTestConsumer(fs, db)
			assert.NotNil(t, c)
			defer c.Close()
			// set role
			c.common.setShardReplicaID(logShardID, 10)
			lc := c.logClient.(*mockLogClient)
			lc.setLeaderID(10)

			// write entries
			for i := 1; i <= 150; i++ {
				rec, fileName, err := genRecordWithLocation(0, uint64(i))
				assert.NoError(t, err)
				assert.NoError(t, c.srcFS.Write(ctx, fileservice.IOVector{
					FilePath: fileName,
					Entries: []fileservice.IOEntry{
						{
							Offset: 0,
							Size:   4,
							Data:   []byte("test"),
						},
					},
				}))
				lsn, err := c.upstreamLogClient.write(ctx, rec.Data)
				assert.NoError(t, err)
				assert.Equal(t, uint64(i), lsn)
			}

			err := c.completeData(ctx)
			assert.NoError(t, err)
			files, err := fileservice.SortedList(c.dstFS.List(ctx, ""))
			var count int
			for i := range files {
				if !files[i].IsDir && files[i].Size < 10 {
					count++
				}
			}
			assert.NoError(t, err)
			assert.Equal(t, 150-102, count)
			requiredLsn, err := c.logClient.getRequiredLsn(ctx)
			assert.NoError(t, err)
			assert.Equal(t, uint64(103+(150-102)-1), requiredLsn)
			// don't update synced Lsn.
			assert.Equal(t, uint64(0), c.syncedLsn.Load())
		})
	})
}

func TestInit(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("log api error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		lc := c.logClient.(*mockLogClient)
		lc.fakeError("getTruncatedLsn")
		defer lc.clearFakeError("getTruncatedLsn")
		assert.Error(t, c.init(ctx))
	})

	t.Run("upstream log api error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		lc := c.upstreamLogClient.(*mockLogClient)
		lc.fakeError("getLatestLsn")
		defer lc.clearFakeError("getLatestLsn")
		assert.Error(t, c.init(ctx))
	})

	t.Run("ok", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		assert.NoError(t, c.init(ctx))
	})
}

func TestConsumerStart(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("cannot wait permission", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		defer c.Close()
		cancel()
		c.Start(ctx)
	})

	t.Run("context canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		// set role
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)
		c.writeLsn.Store(1)
		c.loopWorkInterval = time.Millisecond
		readEntries := make(chan struct{}, 1)
		lc.readEntriesEvent = readEntries
		done := make(chan struct{})
		go func() {
			c.Start(ctx)
			close(done)
		}()
		defer func() {
			cancel()
			select {
			case <-done:
				c.Close()
			case <-time.After(time.Second):
				t.Error("consumer did not stop")
			}
		}()
		select {
		case <-readEntries:
		case <-done:
			t.Fatal("consumer exited before phase notification")
		case <-time.After(time.Second):
			t.Fatal("consumer phase notification missing")
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("consumer did not stop after cancellation")
		}
	})

	t.Run("init failed", func(t *testing.T) {
		for _, phase := range []string{"initialization", "latest LSN", "required LSN"} {
			t.Run(phase, func(t *testing.T) {
				c := createTestConsumer(nil, nil)
				st := stopper.NewStopper("failed-consumer", stopper.WithLogger(c.log.RawLogger()))
				workerDone, stopped := make(chan struct{}), make(chan struct{})
				stopStarted := false
				stop := func() {
					stopStarted = true
					go func() {
						st.Stop()
						close(stopped)
					}()
				}
				defer func() {
					if !stopStarted {
						stop()
					}
					select {
					case <-stopped:
						c.Close()
					case <-time.After(time.Second):
						t.Error("consumer task did not drain; retaining live dependencies")
					}
				}()
				c.cleanStateInterval = 30 * time.Second
				c.common.setShardReplicaID(logShardID, 10)
				lc := c.logClient.(*mockLogClient)
				lc.setLeaderID(10)
				_, err := lc.write(context.Background(), nil)
				require.NoError(t, err)
				require.NoError(t, lc.setRequiredLsn(context.Background(), 99))
				entered := make(chan struct{}, 1)
				var initCalls, latestCalls, requiredCalls int
				waitCanceled := func(ctx context.Context) error {
					select {
					case entered <- struct{}{}:
					default:
					}
					<-ctx.Done()
					return ctx.Err()
				}
				c.logClient = &cancellationLogClient{
					LogClient: lc,
					getTruncated: func(ctx context.Context) (uint64, error) {
						initCalls++
						if phase == "initialization" {
							return 0, waitCanceled(ctx)
						}
						return 0, fakeError
					},
					getLatest: func(ctx context.Context) (uint64, error) {
						latestCalls++
						if phase == "latest LSN" {
							return 0, waitCanceled(ctx)
						}
						return lc.getLatestLsnWithRetry(ctx)
					},
					setRequired: func(ctx context.Context, lsn uint64) error {
						requiredCalls++
						if phase == "required LSN" {
							return waitCanceled(ctx)
						}
						return lc.setRequiredLsnWithRetry(ctx, lsn)
					},
				}
				require.NoError(t, st.RunNamedTask("consumer", func(ctx context.Context) {
					c.Start(ctx)
					close(workerDone)
				}))
				select {
				case <-entered:
				case <-workerDone:
					t.Fatal("consumer returned before the failing RPC")
				case <-time.After(time.Second):
					t.Fatal("consumer did not enter the failing RPC")
				}
				stop()
				select {
				case <-stopped:
				case <-time.After(time.Second):
					t.Fatal("Stopper did not drain after RPC cancellation")
				}
				select {
				case <-workerDone:
				default:
					t.Fatal("Stopper returned before its consumer worker")
				}
				require.Equal(t, 1, initCalls)
				wantLatest, wantRequired := 0, 0
				var wantSynced uint64
				if phase != "initialization" {
					wantLatest = 1
				}
				if phase == "required LSN" {
					wantRequired = 1
				}
				require.Equal(t, wantLatest, latestCalls)
				require.Equal(t, wantRequired, requiredCalls)
				require.Equal(t, wantSynced, c.syncedLsn.Load())
				required, err := lc.getRequiredLsn(context.Background())
				require.NoError(t, err)
				require.Equal(t, uint64(99), required)
			})
		}
	})

	t.Run("role changed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := createTestConsumer(nil, nil)
		assert.NotNil(t, c)
		// set role
		c.common.setShardReplicaID(logShardID, 10)
		lc := c.logClient.(*mockLogClient)
		lc.setLeaderID(10)
		c.writeLsn.Store(1)
		c.loopWorkInterval = time.Millisecond
		leaderChecks := make(chan uint64, 16)
		lc.getLeaderIDEvent = leaderChecks
		readEntries := make(chan struct{}, 1)
		lc.readEntriesEvent = readEntries
		initialized := make(chan struct{}, 1)
		lc.getTruncatedLsnEvent = initialized
		done := make(chan struct{})
		go func() {
			c.Start(ctx)
			close(done)
		}()
		defer func() {
			cancel()
			select {
			case <-done:
				c.Close()
			case <-time.After(time.Second):
				t.Error("consumer did not stop")
			}
		}()
		waitLeader := func(want uint64) {
			t.Helper()
			timer := time.NewTimer(time.Second)
			defer timer.Stop()
			for {
				select {
				case leader := <-leaderChecks:
					if leader == want {
						return
					}
				case <-done:
					t.Fatal("consumer exited before observing leader")
				case <-timer.C:
					t.Fatalf("consumer did not observe leader %d", want)
				}
			}
		}
		waitPhase := func(event <-chan struct{}) {
			t.Helper()
			select {
			case <-event:
			case <-done:
				t.Fatal("consumer exited before phase notification")
			case <-time.After(time.Second):
				t.Fatal("consumer phase notification missing")
			}
		}
		waitLeader(10) // permission granted
		waitPhase(initialized)
		waitLeader(10) // consuming loop entered
		waitPhase(readEntries)
		lc.setLeaderID(20)
		waitLeader(20)
		lc.setLeaderID(10)
		waitLeader(10)         // permission regained
		waitPhase(initialized) // proves demotion actually left the old loop
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("consumer did not stop after role change")
		}
	})
}

type termFencedLogClient struct {
	LogClient
	term, ownerTerm uint64
	claims          int
	elected         bool
	conflicted      chan struct{}
	updated         chan struct{}
}

func (c *termFencedLogClient) claimRequiredLsn(ctx context.Context) error {
	if err := c.LogClient.claimRequiredLsn(ctx); err != nil {
		return err
	}
	c.ownerTerm = c.term
	c.claims++
	return nil
}

func (c *termFencedLogClient) setRequiredLsn(ctx context.Context, lsn uint64) error {
	if !c.elected {
		// The same replica wins a new term after the role check but before
		// the required-LSN proposal commits.
		c.term++
		c.elected = true
		close(c.conflicted)
	}
	if c.ownerTerm != c.term {
		return errRequiredLsnConflict
	}
	if err := c.LogClient.setRequiredLsn(ctx, lsn); err != nil {
		return err
	}
	select {
	case c.updated <- struct{}{}:
	default:
	}
	return nil
}

func (c *termFencedLogClient) setRequiredLsnWithRetry(ctx context.Context, lsn uint64) error {
	return c.setRequiredLsn(ctx, lsn)
}

func (c *termFencedLogClient) resetRequiredLsn(ctx context.Context) error {
	return c.setRequiredLsn(ctx, 0)
}

func TestConsumerReclaimsAfterSameLeaderReelection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := createTestConsumer(nil, nil)
	require.NotNil(t, c)
	c.common.setShardReplicaID(logShardID, 10)
	base := c.logClient.(*mockLogClient)
	base.setLeaderID(10)
	require.NoError(t, base.setRequiredLsn(ctx, 1))
	rec, fileName, err := genRecordWithLocation(0, 10)
	require.NoError(t, err)
	require.NoError(t, c.srcFS.Write(ctx, fileservice.IOVector{
		FilePath: fileName,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: 4, Data: []byte("test")}},
	}))
	_, err = base.write(ctx, rec.Data)
	require.NoError(t, err)
	c.writeLsn.Store(1)
	c.loopWorkInterval = time.Millisecond
	fenced := &termFencedLogClient{
		LogClient: base, term: 1,
		conflicted: make(chan struct{}), updated: make(chan struct{}, 1),
	}
	c.logClient = fenced
	done := make(chan struct{})
	go func() {
		c.Start(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
			c.Close()
		case <-time.After(5 * time.Second):
			t.Error("consumer did not stop")
		}
	}()
	select {
	case <-fenced.conflicted:
	case <-done:
		t.Fatal("consumer exited before ownership conflict")
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not reach the ownership conflict")
	}
	select {
	case <-fenced.updated:
	case <-done:
		t.Fatal("consumer exited before reclaiming ownership")
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not reclaim ownership")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not stop after cancellation")
	}
	require.Equal(t, uint64(2), fenced.ownerTerm)
	require.Equal(t, 2, fenced.claims)
	leaderID, err := base.getLeaderID(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(10), leaderID)
	required, err := base.getRequiredLsn(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint64(11), required)
}

func TestCreateConsumer(t *testing.T) {
	defer leaktest.AfterTest(t)()
	fs := newTestFS()
	rt := runtime.DefaultRuntime()
	var writeLsn, syncedLsn atomic.Uint64
	w := newConsumer(
		*newCommon().withLog(rt.Logger()).withRuntime(rt),
		fs,
		&writeLsn,
		&syncedLsn,
	)
	assert.NotNil(t, w)
	w.Close()
}

// cancellationLogClient adds fault boundaries without changing shared mock behavior.
type cancellationLogClient struct {
	LogClient
	getTruncated func(context.Context) (uint64, error)
	getLatest    func(context.Context) (uint64, error)
	setRequired  func(context.Context, uint64) error
}

func (c *cancellationLogClient) getTruncatedLsnWithRetry(ctx context.Context) (uint64, error) {
	return c.getTruncated(ctx)
}

func (c *cancellationLogClient) getLatestLsnWithRetry(ctx context.Context) (uint64, error) {
	return c.getLatest(ctx)
}

func (c *cancellationLogClient) setRequiredLsnWithRetry(ctx context.Context, lsn uint64) error {
	return c.setRequired(ctx, lsn)
}

func (c *cancellationLogClient) resetRequiredLsn(ctx context.Context) error {
	return c.setRequired(ctx, 0)
}

// The mock RPCs do not observe Done. Arming after their error makes the next
// observation belong to cleanState's retry delay, not permission or RPC setup.
type cleanupWaitContext struct {
	context.Context
	armed   atomic.Bool
	waiting chan struct{}
	once    sync.Once
}

func (c *cleanupWaitContext) Done() <-chan struct{} {
	done := c.Context.Done()
	if c.armed.Load() {
		c.once.Do(func() { close(c.waiting) })
	}
	return done
}
