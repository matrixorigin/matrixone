// Copyright 2021 Matrix Origin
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

package test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"path"
	"reflect"
	goruntime "runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/merge"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/wal"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/jobs"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/updates"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	ops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/worker"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnimpl"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ModuleName                     = "TAEDB"
	smallCheckpointBlockRows       = 10
	smallCheckpointSize            = 1024
	defaultGlobalCheckpointTimeout = 10 * time.Second
)

func snapshotFileService(t testing.TB, fs fileservice.FileService) []string {
	t.Helper()
	entries, err := fileservice.SortedList(fs.List(context.Background(), ""))
	require.NoError(t, err)
	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		files = append(files, fmt.Sprintf("%s:%t:%d", entry.Name, entry.IsDir, entry.Size))
	}
	return files
}

func snapshotObjectFiles(t testing.TB, fs fileservice.FileService) []string {
	t.Helper()
	entries, err := fileservice.SortedList(fs.List(context.Background(), ""))
	require.NoError(t, err)
	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir {
			files = append(files, fmt.Sprintf("%s:%d", entry.Name, entry.Size))
		}
	}
	return files
}

func requireNoUnpublishedCleanupMarkers(
	t testing.TB,
	fs fileservice.FileService,
) {
	t.Helper()
	entries, err := fileservice.SortedList(fs.List(
		context.Background(), "gc/unpublished/"))
	require.NoError(t, err)
	for _, entry := range entries {
		require.Truef(t, entry.IsDir,
			"unreleased cleanup marker %s", entry.Name)
	}
}

func TestCancelableJob(t *testing.T) {

	var v1 atomic.Int32
	jobName := "job"
	job := tasks.NewCancelableJob(
		jobName,
		func(ctx context.Context) {
			time.Sleep(time.Millisecond * 2)
			v1.Store(int32(10))
		},
		1,
	)
	assert.True(t, strings.Contains(job.Name(), jobName))
	job.Start()
	job.Stop()
	assert.Equal(t, int32(10), v1.Load())

	v1.Store(0)

	job = tasks.NewCancelableCronJob(
		jobName,
		time.Millisecond*1,
		func(ctx context.Context) {
			if v := v1.Add(1); v == 3 {
				panic("panic-test")
			}
		},
		true,
		1,
	)
	job.Start()

	testutils.WaitExpect(5000, func() bool {
		return v1.Load() > 5
	})
	assert.Truef(t, v1.Load() > 5, "v1=%d", v1.Load())
	job.Stop()

	jobs := tasks.NewCancelableJobs()

	err := jobs.AddJob(
		"job1",
		time.Millisecond*1,
		func(ctx context.Context) {
		},
		1,
	)
	assert.NoError(t, err)

	v1.Store(0)
	var v2 atomic.Int32
	err = jobs.AddJob(
		"job1",
		time.Millisecond*1,
		func(ctx context.Context) {
			if v := v1.Add(1); v == 3 {
				panic("panic-job1-test")
			}
		},
		1,
	)
	assert.Equal(t, tasks.DuplicateJobErr, err)
	err = jobs.AddJob(
		"job2",
		time.Millisecond*1,
		func(ctx context.Context) {
			if v := v2.Add(1); v == 3 {
				panic("panic-job2-test")
			}
		},
		1,
	)
	assert.NoError(t, err)
	assert.Equal(t, 2, jobs.JobCount())

	require.Eventually(t, func() bool {
		return v2.Load() > 5
	}, time.Second, time.Millisecond)
	// The duplicate job1 registration above must not replace or start the
	// rejected callback.
	assert.Zero(t, v1.Load())

	jobs.Reset()
	assert.Equal(t, 0, jobs.JobCount())
	vv1, vv2 := v1.Load(), v2.Load()
	time.Sleep(time.Millisecond * 5)
	assert.Equal(t, vv1, v1.Load())
	assert.Equal(t, vv2, v2.Load())
}

func TestPrintVector(t *testing.T) {

	mp, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	assert.NoError(t, err)
	vec1 := vector.NewVec(types.T_uint32.ToType(), mp)
	defer vec1.Free(mp)
	for i := 0; i < 10; i++ {
		err = vector.AppendFixed[uint32](vec1, math.MaxUint32, false, mp)
		assert.NoError(t, err)
	}

	vec1.Reset(types.T_varchar.ToType())
	err = vector.AppendBytes(vec1, nil, true, mp)
	require.NoError(t, err)
	s := vector.MoVectorToString(vec1, 10)
	t.Log(s)
}

func TestAppend1(t *testing.T) {
	ctx := context.Background()

	tae := testutil.NewTestEngine(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(14, 3)
	schema.Extra.BlockMaxRows = objectio.BlockMaxRows
	schema.Extra.ObjectMaxBlocks = uint32(options.DefaultBlocksPerObject)
	tae.BindSchema(schema)
	data := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*2))
	defer data.Close()
	bats := data.Split(4)
	now := time.Now()
	tae.CreateRelAndAppend(bats[0], true)
	t.Log(time.Since(now))
	tae.CheckRowsByScan(bats[0].Length(), false)

	txn, rel := tae.GetRelation()
	err := rel.Append(context.Background(), bats[1])
	assert.NoError(t, err)
	// FIXME
	// testutil.CheckAllColRowsByScan(t, rel, bats[0].Length()+bats[1].Length(), false)
	err = rel.Append(context.Background(), bats[2])
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(bats[0].Length()+bats[1].Length()+bats[2].Length(), false)
	{
		offlineTxn := tae.DB.TxnMgr.OpenOfflineTxn(tae.DB.TxnMgr.Now())
		_, err := offlineTxn.DropDatabase(testutil.DefaultTestDB)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		_, err = offlineTxn.GetStore().CreateObject(0, 0, false)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		_, err = offlineTxn.GetStore().CreateNonAppendableObject(0, 0, false, nil)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		err = offlineTxn.GetStore().SoftDeleteObject(false, nil)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		database, err := offlineTxn.GetDatabase(testutil.DefaultTestDB)
		assert.NoError(t, err)
		dbId := database.GetID()
		_, err = offlineTxn.DropDatabaseByID(dbId)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		_, err = offlineTxn.CreateDatabaseWithCtx(context.Background(), "", "", "", 0)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		_, err = database.TruncateByName("")
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)
		_, err = database.TruncateByID(0, 0)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		relation, err := database.GetRelationByName(schema.Name)
		assert.NoError(t, err)
		err = relation.Append(context.Background(), bats[0])
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		_, err = database.CreateRelation(nil)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)
		_, err = database.CreateRelationWithID(nil, 0)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)
		_, err = database.DropRelationByName("")
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		err = relation.AlterTable(context.Background(), nil)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		err = relation.DeleteByFilter(context.Background(), nil)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)
		err = relation.DeleteByPhyAddrKey(nil)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)
		err = relation.DeleteByPhyAddrKeys(nil, nil, handle.DT_Normal)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)
		_, err = relation.AddPersistedTombstoneFile(nil, objectio.ObjectStats{})
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)
		err = relation.AddDataFiles(context.Background(), nil)
		assert.Error(t, err)
		assert.Truef(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite), "err: %v", err)

		assert.True(t, offlineTxn.GetStore().IsOffline())
		assert.True(t, offlineTxn.GetStore().IsReadonly())
		assert.NoError(t, offlineTxn.Commit(context.Background()))
	}
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
}

func TestAppend2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanCKPAndLongGCOpts(nil)
	db := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer db.Close()

	// this task won't affect logic of TestAppend2, it just prints logs about dirty count
	// forest := logtail.NewDirtyCollector(db.LogtailMgr, opts.Clock, db.Catalog, new(catalog.LoopProcessor))
	// hb := ops.NewHeartBeaterWithFunc(5*time.Millisecond, func() {
	// 	forest.Run()
	// 	t.Log(forest.String())
	// }, nil)
	// hb.Start()
	// defer hb.Stop()

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	testutil.CreateRelation(t, db.DB, "db", schema, true)

	totalRows := uint64(schema.Extra.BlockMaxRows * 30)
	bat := testutils.MockSchemaBatch(schema, int(totalRows))
	defer bat.Close()
	bats := bat.Split(100)

	var wg sync.WaitGroup
	pool, _ := ants.NewPool(80)
	defer pool.Release()

	start := time.Now()
	for _, data := range bats {
		wg.Add(1)
		err := pool.Submit(testutil.AppendClosure(t, data, schema.Name, db.DB, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()
	t.Logf("Append %d rows takes: %s", totalRows, time.Since(start))
	{
		txn, rel := testutil.GetDefaultRelation(t, db.DB, schema.Name)
		testutil.CheckAllColRowsByScan(t, rel, int(totalRows), false)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	t.Log(db.Catalog.SimplePPString(model.PPL1))

	now := time.Now()
	db.WaitAllCheckpointsFinished()
	t.Log(time.Since(now))
	t.Logf("Checkpointed: %d", db.Runtime.Scheduler.GetCheckpointedLSN())
	t.Logf("GetPenddingLSNCnt: %d", db.Runtime.Scheduler.GetPenddingLSNCnt())
	t.Log(db.Catalog.SimplePPString(model.PPL1))
	wg.Add(1)
	testutil.AppendFailClosure(t, bats[0], schema.Name, db.DB, &wg)()
	wg.Wait()
}

func TestTruncate1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	db := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer db.Close()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	schema := catalog.MockSchemaAll(1, -1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	db.BindSchema(schema)

	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()

	db.CreateRelAndAppend(bat, true)

	now := time.Now()
	db.WaitAllCheckpointsFinished()
	t.Log(time.Since(now))
	t.Logf("Checkpointed: %d", db.Runtime.Scheduler.GetCheckpointedLSN())
	t.Logf("GetPenddingLSNCnt: %d", db.Runtime.Scheduler.GetPenddingLSNCnt())
	t.Log(db.Catalog.SimplePPString(model.PPL1))
	db.DoAppend(bat)

	now = time.Now()
	db.WaitAllCheckpointsFinished()
	t.Log(time.Since(now))
	t.Logf("Checkpointed: %d", db.Runtime.Scheduler.GetCheckpointedLSN())
	t.Logf("GetPenddingLSNCnt: %d", db.Runtime.Scheduler.GetPenddingLSNCnt())
	t.Log(db.Catalog.SimplePPString(model.PPL1))

	testutils.WaitExpect(20000, func() bool {
		return db.Wal.GetTruncated() >= 4
	})
	assert.GreaterOrEqual(t, db.Wal.GetTruncated(), uint64(4))
}
func TestAppend3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.InitTestDB(ctx, ModuleName, t, opts)
	defer tae.Close()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	testutil.CreateRelation(t, tae, "db", schema, true)
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows))
	defer bat.Close()
	var wg sync.WaitGroup
	wg.Add(1)
	testutil.AppendClosure(t, bat, schema.Name, tae, &wg)()
	wg.Wait()
	testutils.WaitExpect(2000, func() bool {
		if tae.Wal.GetPenddingCnt() != 0 {
			return false
		}
		ckp := tae.BGCheckpointRunner.GetICKPIntentOnlyForTest()
		if ckp == nil {
			return true
		}
		return ckp.IsFinished()
	})
	// t.Log(tae.Catalog.SimplePPString(common.PPL3))
	wg.Add(1)
	testutil.AppendFailClosure(t, bat, schema.Name, tae, &wg)()
	wg.Wait()
}

func TestAppend4(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.InitTestDB(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema1 := catalog.MockSchemaAll(18, 14)
	schema2 := catalog.MockSchemaAll(18, 15)
	schema3 := catalog.MockSchemaAll(18, 16)
	schema4 := catalog.MockSchemaAll(18, 11)
	schema1.Extra.BlockMaxRows = 10
	schema2.Extra.BlockMaxRows = 10
	schema3.Extra.BlockMaxRows = 10
	schema4.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2
	schema2.Extra.ObjectMaxBlocks = 2
	schema3.Extra.ObjectMaxBlocks = 2
	schema4.Extra.ObjectMaxBlocks = 2
	schemas := []*catalog.Schema{schema1, schema2, schema3, schema4}
	testutil.CreateDB(t, tae, testutil.DefaultTestDB)
	for _, schema := range schemas {
		bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*3-1))
		defer bat.Close()
		bats := bat.Split(1)
		testutil.CreateRelation(t, tae, testutil.DefaultTestDB, schema, false)
		for i := range bats {
			txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
			err := rel.Append(context.Background(), bats[i])
			assert.NoError(t, err)
			err = txn.Commit(context.Background())
			assert.NoError(t, err)
		}
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		testutil.CheckAllColRowsByScan(t, rel, bat.Length(), false)

		v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
		filter := handle.NewEQFilter(v)
		err := rel.DeleteByFilter(context.Background(), filter)
		assert.NoError(t, err)
		err = txn.Commit(context.Background())
		assert.NoError(t, err)

		txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
		testutil.CheckAllColRowsByScan(t, rel, bat.Length()-1, true)
		err = txn.Commit(context.Background())
		assert.NoError(t, err)
		testutil.CompactBlocks(t, 0, tae, testutil.DefaultTestDB, schema, false)
		txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
		testutil.CheckAllColRowsByScan(t, rel, bat.Length()-1, false)
		err = txn.Commit(context.Background())
		assert.NoError(t, err)
	}
}

func testCRUD(t *testing.T, tae *db.DB, schema *catalog.Schema) {
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*(uint32(schema.Extra.ObjectMaxBlocks)+1)-1))
	defer bat.Close()
	bats := bat.Split(4)

	var updateColIdx int
	if schema.GetSingleSortKeyIdx() >= 17 {
		updateColIdx = 0
	} else {
		updateColIdx = schema.GetSingleSortKeyIdx() + 1
	}

	testutil.CreateRelationAndAppend(t, 0, tae, testutil.DefaultTestDB, schema, bats[0], false)

	txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
	err := rel.Append(context.Background(), bats[0])
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	testutil.CheckAllColRowsByScan(t, rel, bats[0].Length(), false)
	v := bats[0].Vecs[schema.GetSingleSortKeyIdx()].GetValue(2)
	filter := handle.NewEQFilter(v)
	err = rel.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)

	oldv := bats[0].Vecs[updateColIdx].GetValue(5)
	oldvIsNull := bats[0].Vecs[updateColIdx].IsNull(5)

	v = bats[0].Vecs[schema.GetSingleSortKeyIdx()].GetValue(5)
	ufilter := handle.NewEQFilter(v)
	{
		ot := reflect.ValueOf(&oldv).Elem()
		nv := reflect.ValueOf(int8(99))
		if nv.CanConvert(reflect.TypeOf(oldv)) {
			ot.Set(nv.Convert(reflect.TypeOf(oldv)))
		}
	}
	err = rel.UpdateByFilter(context.Background(), ufilter, uint16(updateColIdx), oldv, oldvIsNull)
	assert.NoError(t, err)

	testutil.CheckAllColRowsByScan(t, rel, bats[0].Length()-1, true)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, bats[0].Length()-1, true)
	for _, b := range bats[1:] {
		err = rel.Append(context.Background(), b)
		assert.NoError(t, err)
	}
	testutil.CheckAllColRowsByScan(t, rel, bat.Length()-1, true)
	assert.NoError(t, txn.Commit(context.Background()))

	testutil.CompactBlocks(t, 0, tae, testutil.DefaultTestDB, schema, false)

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, bat.Length()-1, false)
	v = bats[0].Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
	filter = handle.NewEQFilter(v)
	err = rel.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, rel, bat.Length()-2, true)
	assert.NoError(t, txn.Commit(context.Background()))

	// After merging blocks, the logic of read data is modified
	//compactObjs(t, tae, schema)

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	//testutil.CheckAllColRowsByScan(t, rel, bat.Length()-2, false)
	testutil.CheckAllColRowsByScan(t, rel, bat.Length()-1, false)
	assert.NoError(t, txn.Commit(context.Background()))

	// t.Log(rel.GetMeta().(*catalog.TableEntry).PPString(common.PPL1, 0, ""))
	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	db, err := txn.GetDatabase(testutil.DefaultTestDB)
	assert.NoError(t, err)
	_, err = db.DropRelationByName(schema.Name)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	_, err = tae.GetTxnByID([]byte("not exist"))
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNotFound))
}

func TestCRUD(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.InitTestDB(ctx, ModuleName, t, opts)
	defer tae.Close()
	testutil.CreateDB(t, tae, testutil.DefaultTestDB)
	testutil.WithTestAllPKType(t, tae, testCRUD)
}

func TestTableHandle(t *testing.T) {
	ctx := context.Background()

	db := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer db.Close()

	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 1000
	schema.Extra.ObjectMaxBlocks = 2

	txn, _ := db.StartTxn(nil)
	database, _ := txn.CreateDatabase("db", "", "")
	rel, _ := database.CreateRelation(schema)

	tableMeta := rel.GetMeta().(*catalog.TableEntry)
	t.Log(tableMeta.String())
	table := tableMeta.GetTableData()

	handle := table.GetHandle(false)
	appender, err := handle.GetAppender()
	assert.Nil(t, appender)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrAppendableObjectNotFound))
}

func TestCreateBlock(t *testing.T) {
	ctx := context.Background()

	db := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer db.Close()

	txn, _ := db.StartTxn(nil)
	database, _ := txn.CreateDatabase("db", "", "")
	schema := catalog.MockSchemaAll(13, 12)
	rel, err := database.CreateRelation(schema)
	assert.Nil(t, err)
	_, err = rel.CreateObject(false)
	assert.Nil(t, err)

	t.Log(db.Catalog.SimplePPString(model.PPL1))
	assert.Nil(t, txn.Commit(context.Background()))
	t.Log(db.Catalog.SimplePPString(model.PPL1))
}

func TestNonAppendableBlock(t *testing.T) {
	ctx := context.Background()

	db := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer db.Close()
	schema := catalog.MockSchemaAll(13, 1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2

	bat := testutils.MockSchemaBatch(schema, 8)
	defer bat.Close()

	testutil.CreateRelation(t, db, "db", schema, true)

	{
		txn, _ := db.StartTxn(nil)
		database, err := txn.GetDatabase("db")
		assert.Nil(t, err)
		rel, err := database.GetRelationByName(schema.Name)
		readSchema := rel.Schema(false)
		assert.Nil(t, err)
		obj, err := rel.CreateNonAppendableObject(false, nil)
		assert.Nil(t, err)
		dataBlk := obj.GetMeta().(*catalog.ObjectEntry).GetObjectData()
		name := objectio.BuildObjectNameWithObjectID(obj.GetID())
		writer, err := ioutil.NewBlockWriterNew(dataBlk.GetFs(), name, 0, nil, false)
		assert.Nil(t, err)
		_, err = writer.WriteBatch(bat.AsBatch())
		assert.Nil(t, err)
		_, _, err = writer.Sync(context.Background())
		assert.Nil(t, err)
		obj.UpdateStats(writer.Stats())
		v, _, err := dataBlk.GetValue(context.Background(), txn, readSchema, 0, 4, 2, false, engine.DefaultAllocator)
		assert.Nil(t, err)
		expectVal := bat.Vecs[2].GetValue(4)
		assert.Equal(t, expectVal, v)

		var view *batch.BatchWithDeletes
		tbl := rel.GetMeta().(*catalog.TableEntry)
		blkID := objectio.NewBlockidWithObjectID(obj.GetID(), 0)
		err = tables.HybridScanByBlock(context.Background(), tbl, txn, &view, schema, []int{2}, &blkID, engine.DefaultAllocator)
		assert.Nil(t, err)
		assert.Nil(t, view.Deletes)
		assert.Equal(t, bat.Vecs[2].Length(), view.Length())
		view.Close()
		view = nil

		pkDef := schema.GetPrimaryKey()
		pkVec := vector.NewVec(pkDef.Type, engine.DefaultAllocator)
		val1, _, err := dataBlk.GetValue(ctx, txn, schema, 0, 1, pkDef.Idx, false, engine.DefaultAllocator)
		assert.NoError(t, err)
		pkVec.MustAppendValue(val1, false)
		val2, _, err := dataBlk.GetValue(ctx, txn, schema, 0, 2, pkDef.Idx, false, engine.DefaultAllocator)
		assert.NoError(t, err)
		pkVec.MustAppendValue(val2, false)
		err = rel.RangeDelete(obj.Fingerprint(), 1, 2, handle.DT_Normal)
		assert.Nil(t, err)

		err = tables.HybridScanByBlock(ctx, tbl, txn, &view, schema, []int{2}, &blkID, engine.DefaultAllocator)
		assert.Nil(t, err)
		assert.True(t, view.Deletes.Contains(1))
		assert.True(t, view.Deletes.Contains(2))
		assert.Equal(t, bat.Vecs[2].Length(), view.Length())
		view.Close()
		view = nil

		// _, err = dataBlk.Update(txn, 3, 2, int32(999))
		// assert.Nil(t, err)

		err = tables.HybridScanByBlock(ctx, tbl, txn, &view, schema, []int{2}, &blkID, engine.DefaultAllocator)
		assert.Nil(t, err)
		assert.True(t, view.Deletes.Contains(1))
		assert.True(t, view.Deletes.Contains(2))
		assert.Equal(t, bat.Vecs[2].Length(), view.Length())
		// v = view.Vecs[0].Get(3)
		// assert.Equal(t, int32(999), v)
		view.Close()

		assert.Nil(t, txn.Commit(context.Background()))
	}
}

func TestCreateObject(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	txn, _ := tae.StartTxn(nil)
	db, err := txn.CreateDatabase("db", "", "")
	assert.Nil(t, err)
	_, err = db.CreateRelation(schema)
	assert.Nil(t, err)
	assert.Nil(t, txn.Commit(context.Background()))

	bat := testutils.MockSchemaBatch(schema, 5)
	defer bat.Close()
	testutil.AppendClosure(t, bat, schema.Name, tae, nil)()

	txn, _ = tae.StartTxn(nil)
	db, _ = txn.GetDatabase("db")
	rel, _ := db.GetRelationByName(schema.Name)
	obj, err := rel.CreateNonAppendableObject(false, nil)
	assert.Nil(t, err)
	testutil.MockObjectStats(t, obj)
	assert.Nil(t, txn.Commit(context.Background()))

	objCnt := 0
	processor := new(catalog.LoopProcessor)
	processor.ObjectFn = func(Object *catalog.ObjectEntry) error {
		objCnt++
		return nil
	}
	err = tae.Catalog.RecurLoop(processor)
	assert.Nil(t, err)
	assert.Equal(t, 2, objCnt)
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
}

func TestAddObjsWithMetaLoc(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	db := testutil.InitTestDB(ctx, ModuleName, t, opts)
	defer db.Close()

	worker := ops.NewOpWorker(context.Background(), "xx")
	worker.Start()
	defer worker.Stop()
	schema := catalog.MockSchemaAll(13, 2)
	schema.Name = "tb-0"
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 2
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*4))
	defer bat.Close()
	bats := bat.Split(4)
	{
		txn, _, rel := testutil.CreateRelationNoCommit(t, db, "db", schema, true)
		err := rel.Append(context.Background(), bats[0])
		assert.NoError(t, err)
		err = rel.Append(context.Background(), bats[1])
		assert.NoError(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}
	//compact blocks
	var newBlockFp1 *model.ID
	var stats1 objectio.ObjectStats
	var newBlockFp2 *model.ID
	var stats2 objectio.ObjectStats
	var metaLoc1 objectio.Location
	{
		txn, rel := testutil.GetRelation(t, 0, db, "db", schema.Name)
		it := rel.MakeObjectIt(false)
		it.Next()
		blkMeta1 := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		it.Next()
		blkMeta2 := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		it.Close()

		task1, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, []*catalog.ObjectEntry{blkMeta1, blkMeta2}, nil, db.Runtime)
		assert.NoError(t, err)
		worker.SendOp(task1)
		err = task1.WaitDone(context.Background())
		assert.NoError(t, err)
		newBlockFp1 = task1.GetCreatedObjects().Fingerprint()
		stats1 = *task1.GetCreatedObjects().GetMeta().(*catalog.ObjectEntry).GetLatestNode().GetObjectStats()
		metaLoc1 = task1.GetCreatedObjects().GetMeta().(*catalog.ObjectEntry).GetLocation()
		metaLoc1.SetID(0)
		metaLoc1.SetRows(schema.Extra.BlockMaxRows)
		newBlockFp2 = task1.GetCreatedObjects().Fingerprint()
		newBlockFp2.SetBlockOffset(1)
		stats2 = *task1.GetCreatedObjects().GetMeta().(*catalog.ObjectEntry).GetLatestNode().GetObjectStats()
		assert.Nil(t, txn.Commit(context.Background()))
	}
	//read new non-appendable block data and check
	{
		txn, rel := testutil.GetRelation(t, 0, db, "db", schema.Name)
		assert.True(t, newBlockFp2.ObjectID().EQ(newBlockFp1.ObjectID()))
		obj, err := rel.GetObject(newBlockFp1.ObjectID(), false)
		assert.Nil(t, err)
		var view *batch.BatchWithDeletes
		err = obj.Scan(ctx, &view, 0, []int{2}, engine.DefaultAllocator)
		assert.NoError(t, err)
		assert.True(t, view.Vecs[0].Equal(bats[0].Vecs[2]))
		view.Close()
		view = nil

		err = obj.Scan(ctx, &view, 1, []int{2}, engine.DefaultAllocator)
		assert.NoError(t, err)
		assert.True(t, view.Vecs[0].Equal(bats[1].Vecs[2]))
		view.Close()
		assert.Nil(t, txn.Commit(context.Background()))
	}

	{

		schema = catalog.MockSchemaAll(13, 2)
		schema.Name = "tb-1"
		schema.Extra.BlockMaxRows = 20
		schema.Extra.ObjectMaxBlocks = 2
		txn, _, rel := testutil.CreateRelationNoCommit(t, db, "db", schema, false)
		txn.SetDedupType(txnif.DedupPolicy_SkipWorkspace)
		vec1 := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
		vec1.MustAppendValue(stats1[:], false)
		defer vector.ReleaseVector(vec1)
		err := rel.AddDataFiles(context.Background(), vec1)
		assert.Nil(t, err)
		err = rel.Append(context.Background(), bats[0])
		assert.Nil(t, err)

		vec2 := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
		vec2.MustAppendValue(stats2[:], false)
		defer vector.ReleaseVector(vec1)
		err = rel.AddDataFiles(context.Background(), vec2)
		assert.Nil(t, err)
		err = rel.Append(context.Background(), bats[1])
		assert.Nil(t, err)
		//err = rel.RangeDeleteLocal(start, end)
		//assert.Nil(t, err)
		//assert.True(t, rel.IsLocalDeleted(start, end))
		err = txn.Commit(context.Background())
		assert.Nil(t, err)

		//"tb-1" table now has one committed non-appendable Object which contains
		//two non-appendable block, and one committed appendable Object which contains two appendable block.

		//do deduplication check against sanpshot data.
		txn, rel = testutil.GetRelation(t, 0, db, "db", schema.Name)
		txn.SetDedupType(txnif.DedupPolicy_SkipWorkspace)
		err = rel.Append(context.Background(), bats[0])
		assert.NotNil(t, err)
		err = rel.Append(context.Background(), bats[1])
		assert.NotNil(t, err)

		vec3 := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
		vec3.MustAppendValue(stats1[:], false)
		vec3.MustAppendValue(stats2[:], false)
		defer vector.ReleaseVector(vec1)
		err = rel.AddDataFiles(context.Background(), vec3)
		assert.NotNil(t, err)

		//check blk count.
		t.Log(db.Catalog.SimplePPString(3))
		cntOfAblk := 0
		cntOfblk := 0
		testutil.ForEachObject(t, rel, func(blk handle.Object) (err error) {
			var view *batch.BatchWithDeletes
			if blk.IsAppendable() {
				err := blk.Scan(ctx, &view, 0, []int{3}, engine.DefaultAllocator)
				assert.NoError(t, err)
				view.Close()
				cntOfAblk += blk.BlkCnt()
				return nil
			}
			metaLoc := blk.GetMeta().(*catalog.ObjectEntry).GetLocation()
			metaLoc.SetID(0)
			metaLoc.SetRows(schema.Extra.BlockMaxRows)
			assert.True(t, !metaLoc.IsEmpty())
			if bytes.Equal(metaLoc, metaLoc1) {
				err := blk.Scan(ctx, &view, 0, []int{2}, engine.DefaultAllocator)
				assert.NoError(t, err)
				assert.True(t, view.Vecs[0].Equal(bats[0].Vecs[2]))
				view.Close()
			} else {
				err := blk.Scan(ctx, &view, 1, []int{3}, engine.DefaultAllocator)
				assert.NoError(t, err)
				assert.True(t, view.Vecs[0].Equal(bats[1].Vecs[3]))
				view.Close()

			}
			cntOfblk += blk.BlkCnt()
			return
		})
		assert.Equal(t, 2, cntOfblk)
		assert.Equal(t, 2, cntOfAblk)
		assert.Nil(t, txn.Commit(context.Background()))

		//check count of committed Objects.
		cntOfAobj := 0
		cntOfobj := 0
		txn, rel = testutil.GetRelation(t, 0, db, "db", schema.Name)
		testutil.ForEachObject(t, rel, func(obj handle.Object) (err error) {
			if obj.IsAppendable() {
				cntOfAobj++
				return
			}
			cntOfobj++
			return
		})
		assert.True(t, cntOfobj == 1)
		assert.True(t, cntOfAobj == 2)
		assert.Nil(t, txn.Commit(context.Background()))
	}
}

func TestCompactMemAlter(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	db := testutil.InitTestDB(ctx, ModuleName, t, opts)
	defer db.Close()

	worker := ops.NewOpWorker(context.Background(), "xx")
	worker.Start()
	defer worker.Stop()
	schema := catalog.MockSchemaAll(5, 2)
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 2
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows))
	defer bat.Close()
	testutil.CreateRelationAndAppend(t, 0, db, "db", schema, bat, true)

	// Alter: add a column to the last
	{
		txn, rel := testutil.GetDefaultRelation(t, db, schema.Name)
		err := rel.AlterTable(context.TODO(), api.NewAddColumnReq(0, 0, "xyz", types.NewProtoType(types.T_char), 5))
		assert.NoError(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}
	var newBlockFp *model.ID
	{
		txn, rel := testutil.GetDefaultRelation(t, db, schema.Name)
		blkMeta := testutil.GetOneBlockMeta(rel)
		// ablk-0 & nablk-1
		task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, []*catalog.ObjectEntry{blkMeta}, nil, db.Runtime)
		assert.NoError(t, err)
		worker.SendOp(task)
		err = task.WaitDone(ctx)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
		newBlockFp = task.GetCreatedObjects().Fingerprint()
	}
	{
		txn, rel := testutil.GetDefaultRelation(t, db, schema.Name)
		obj, err := rel.GetObject(newBlockFp.ObjectID(), false)
		assert.Nil(t, err)
		for i := 0; i <= 5; i++ {
			var view *batch.BatchWithDeletes
			err := obj.Scan(ctx, &view, 0, []int{i}, engine.DefaultAllocator)
			assert.NoError(t, err)
			if i < 5 {
				assert.Equal(t, bat.Vecs[i].GetType().Oid, view.Vecs[0].GetType().Oid)
			} else {
				assert.Equal(t, types.T_char.ToType().Oid, view.Vecs[0].GetType().Oid)
			}
			if i == 3 {
				assert.True(t, view.Vecs[0].Equal(bat.Vecs[3]))
			}
			view.Close()
		}
		assert.NoError(t, txn.Commit(context.Background()))
	}
}

func TestFlushTableMergeOrder(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	worker := ops.NewOpWorker(context.Background(), "xx")
	worker.Start()
	defer worker.Stop()

	schema := catalog.NewEmptySchema("test")
	schema.AppendCol("aa", types.T_int64.ToType())
	schema.AppendCol("bb", types.T_int32.ToType())
	schema.AppendFakePKCol()
	schema.Extra.BlockMaxRows = 78
	schema.Extra.ObjectMaxBlocks = 256
	assert.NoError(t, schema.Finalize(false))
	tae.BindSchema(schema)

	// new bacth for aa and bb vector, and fill aa and bb with some random values
	bat := batch.NewBatchWithDeletes(0)
	bat.AddVector(vector.NewVec(types.T_int64.ToType(), engine.DefaultAllocator))
	bat.AddVector(vector.NewVec(types.T_int32.ToType(), engine.DefaultAllocator))

	dedup := make(map[int32]bool)

	rows := 500

	for i := 0; i < rows; i++ {
		bb := int32(rand.Intn(100000))
		if _, ok := dedup[bb]; ok {
			continue
		} else {
			dedup[bb] = true
		}
		aa := int64(20000000 + bb)
		bat.Vecs[0].MustAppendValue(aa, false)
		bat.Vecs[1].MustAppendValue(bb, false)
	}

	defer bat.Close()
	testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat, true)

	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		it := rel.MakeObjectIt(false)
		for it.Next() {
			blk := it.GetObject()
			id := blk.Fingerprint()
			for i := 0; i < blk.BlkCnt(); i++ {
				id.SetBlockOffset(uint16(i))
				rel.RangeDelete(id, 0, 0, handle.DT_Normal)
				rel.RangeDelete(id, 3, 3, handle.DT_Normal)

			}
		}
		it.Close()
		assert.NoError(t, txn.Commit(context.Background()))
	}

	txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
	blkMetas := testutil.GetAllBlockMetas(rel, false)
	tombstoneMetas := testutil.GetAllBlockMetas(rel, true)
	task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.DB.Runtime)
	assert.NoError(t, err)
	worker.SendOp(task)
	err = task.WaitDone(ctx)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestFlushTableMergeOrderPK(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	worker := ops.NewOpWorker(context.Background(), "xx")
	worker.Start()
	defer worker.Stop()

	schema := catalog.NewEmptySchema("test")
	schema.AppendPKCol("aa", types.T_int64.ToType(), 0)
	schema.AppendCol("bb", types.T_int32.ToType())
	schema.Extra.BlockMaxRows = 78
	schema.Extra.ObjectMaxBlocks = 256
	assert.NoError(t, schema.Finalize(false))
	tae.BindSchema(schema)

	// new bacth for aa and bb vector, and fill aa and bb with some random values
	bat := batch.NewBatchWithDeletes(0)
	bat.AddVector(vector.NewVec(types.T_int64.ToType(), engine.DefaultAllocator))
	bat.AddVector(vector.NewVec(types.T_int32.ToType(), engine.DefaultAllocator))

	dedup := make(map[int32]bool)

	target := 500
	rows := 0

	for i := 0; i < target; i++ {
		bb := int32(rand.Intn(100000))
		if _, ok := dedup[bb]; ok {
			continue
		} else {
			dedup[bb] = true
		}
		rows++
		aa := int64(20000000 + bb)
		bat.Vecs[0].MustAppendValue(aa, false)
		bat.Vecs[1].MustAppendValue(bb, false)
	}

	defer bat.Close()
	testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat, true)

	deleted := 0
	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		for x := range dedup {
			err := rel.DeleteByFilter(context.Background(), handle.NewEQFilter(int64(x+20000000)))
			assert.NoError(t, err)
			deleted++
			if deleted > rows/2 {
				break
			}
		}
		assert.NoError(t, txn.Commit(context.Background()))
	}

	txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
	blkMetas := testutil.GetAllBlockMetas(rel, false)
	tombstoneMetas := testutil.GetAllBlockMetas(rel, true)
	task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.DB.Runtime)
	assert.NoError(t, err)
	worker.SendOp(task)
	err = task.WaitDone(ctx)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.Restart(ctx)
	tae.CheckRowsByScan(rows-deleted, true)
}

func TestFlushTableNoPk(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	// db := initDB(ctx, t, opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	worker := ops.NewOpWorker(context.Background(), "xx")
	worker.Start()
	defer worker.Stop()
	schema := catalog.MockSchemaAll(13, -1)
	schema.Name = "table"
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 2*(int(schema.Extra.BlockMaxRows)*2+int(schema.Extra.BlockMaxRows/2)))
	defer bat.Close()
	testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat, true)

	txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
	blkMetas := testutil.GetAllBlockMetas(rel, false)
	tombstoneMetas := testutil.GetAllBlockMetas(rel, true)
	task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.DB.Runtime)
	assert.NoError(t, err)
	worker.SendOp(task)
	err = task.WaitDone(ctx)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.Restart(ctx)
	tae.CheckRowsByScan(100, true)
}

func TestFlushTableDroppedEntry(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	// db := initDB(ctx, t, opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	worker := ops.NewOpWorker(context.Background(), "xx")
	worker.Start()
	defer worker.Stop()
	schema := catalog.MockSchemaAll(3, 1)
	schema.Name = "table"
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 50)
	defer bat.Close()
	testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat, true)

	var did, tid uint64
	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		dbH, _ := rel.GetDB()
		did, tid = dbH.GetID(), rel.ID()
		rel.DeleteByFilter(ctx, handle.NewEQFilter(bat.Vecs[1].GetValue(1)))
		require.NoError(t, txn.Commit(ctx))
	}

	var blkMetas, tombstoneMetas []*catalog.ObjectEntry

	{ // flush all
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		blkMetas = testutil.GetAllBlockMetas(rel, false)
		tombstoneMetas = testutil.GetAllBlockMetas(rel, true)
		task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.DB.Runtime)
		assert.NoError(t, err)
		worker.SendOp(task)
		err = task.WaitDone(ctx)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))

		testutils.WaitExpect(10000, func() bool {
			d, _ := tae.Catalog.GetDatabaseByID(did)
			r, _ := d.GetTableEntryByID(tid)
			o, _ := r.GetObjectByID(blkMetas[0].ID(), false)
			return o.HasDropCommitted()
		})
	}

	{ // flush again, skip dropped
		d, _ := tae.Catalog.GetDatabaseByID(did)
		r, _ := d.GetTableEntryByID(tid)
		blkMetas[0], _ = r.GetObjectByID(blkMetas[0].ID(), false)
		tombstoneMetas[0], _ = r.GetObjectByID(tombstoneMetas[0].ID(), true)
		txn, _ := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.DB.Runtime)
		assert.NoError(t, err)
		worker.SendOp(task)
		err = task.WaitDone(ctx)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}

	tae.CheckRowsByScan(49, true)
}

func TestFlushTableErrorHandle(t *testing.T) {
	ctx := context.WithValue(context.Background(), jobs.TestFlushBailoutPos1{}, "bail")

	opts := config.WithLongScanAndCKPOpts(nil)
	opts.Ctx = ctx

	tae := testutil.NewTestEngine(context.Background(), ModuleName, t, opts)
	defer tae.Close()

	worker := ops.NewOpWorker(ctx, "xx")
	worker.Start()
	defer worker.Stop()
	schema := catalog.MockSchemaAll(13, 2)
	schema.Name = "table"
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 10
	bat := testutils.MockSchemaBatch(schema, (int(schema.Extra.BlockMaxRows)*2 + int(schema.Extra.BlockMaxRows/2)))
	defer bat.Close()

	txn, _ := tae.StartTxn(nil)
	txn.CreateDatabase("db", "", "")
	txn.Commit(ctx)

	createAndInsert := func() {
		testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat, false)
	}

	droptable := func() {
		txn, _ := tae.StartTxn(nil)
		d, _ := txn.GetDatabase("db")
		d.DropRelationByName(schema.Name)
		txn.Commit(ctx)
	}

	flushTable := func() {
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		blkMetas := testutil.GetAllBlockMetas(rel, false)
		tombstoneMetas := testutil.GetAllBlockMetas(rel, true)
		task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.Runtime)
		assert.NoError(t, err)
		worker.SendOp(task)
		err = task.WaitDone(ctx)
		assert.Error(t, err)
		assert.NoError(t, txn.Rollback(context.Background()))
	}
	iterations := 20
	if testing.Short() {
		// CI runs the race suite in short mode. Keep representative create,
		// flush-failure, and drop cycles while leaving the full stress count
		// for explicit non-short runs.
		iterations = 3
	}
	for i := 0; i < iterations; i++ {
		createAndInsert()
		flushTable()
		droptable()
	}
}

func TestFlushTableErrorHandle2(t *testing.T) {
	ctx := context.WithValue(context.Background(), jobs.TestFlushBailoutPos2{}, "bail")

	opts := config.WithLongScanAndCKPOpts(nil)
	opts.Ctx = ctx

	tae := testutil.NewTestEngine(context.Background(), ModuleName, t, opts)
	defer tae.Close()

	worker := ops.NewOpWorker(ctx, "xx")
	worker.Start()
	defer worker.Stop()
	goodworker := ops.NewOpWorker(context.Background(), "goodworker")
	goodworker.Start()
	defer goodworker.Stop()
	schema := catalog.MockSchemaAll(13, 2)
	schema.Name = "table"
	schema.Extra.BlockMaxRows = 20
	bats := testutils.MockSchemaBatch(schema, (int(schema.Extra.BlockMaxRows)*2 + int(schema.Extra.BlockMaxRows/2))).Split(2)
	bat1, bat2 := bats[0], bats[1]
	defer bat1.Close()
	defer bat2.Close()
	flushTable := func(worker *ops.OpWorker) {
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		blkMetas := testutil.GetAllAppendableMetas(rel, false)
		tombstoneMetas := testutil.GetAllAppendableMetas(rel, true)
		task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.Runtime)
		assert.NoError(t, err)
		worker.SendOp(task)
		err = task.WaitDone(ctx)
		if err != nil {
			t.Logf("flush task outter wait %v", err)
		}
		assert.NoError(t, txn.Commit(context.Background()))
	}
	testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat1, true)
	flushTable(goodworker)

	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat1.Vecs[2].GetValue(1))))
		assert.NoError(t, rel.Append(ctx, bat2))
		assert.NoError(t, txn.Commit(context.Background()))
	}

	flushTable(worker)
	t.Log(tae.Catalog.SimplePPString(model.PPL0))
}

func TestFlushTabletail(t *testing.T) {
	// TODO
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	// db := initDB(ctx, t, opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	worker := ops.NewOpWorker(context.Background(), "xx")
	worker.Start()
	defer worker.Stop()
	schema := catalog.MockSchemaAll(13, 2)
	schema.Name = "table"
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 10
	bats := testutils.MockSchemaBatch(schema, 2*(int(schema.Extra.BlockMaxRows)*2+int(schema.Extra.BlockMaxRows/2))).Split(2)
	bat := bats[0]  // 50 rows
	bat2 := bats[1] // 50 rows

	defer bat.Close()
	defer bat2.Close()
	testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat, true)

	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(1))))
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(19)))) // ab0 has 2
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(21)))) // ab1 has 1
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(45)))) // ab2 has 1

		assert.NoError(t, txn.Commit(context.Background()))
	}

	var commitDeleteAfterFlush txnif.AsyncTxn
	{
		var rel handle.Relation
		commitDeleteAfterFlush, rel = testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(42)))) // expect to transfer to nablk1
	}

	flushTable := func() {
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		blkMetas := testutil.GetAllAppendableMetas(rel, false)
		tombstoneMetas := testutil.GetAllAppendableMetas(rel, true)
		task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.Runtime)
		assert.NoError(t, err)
		worker.SendOp(task)
		err = task.WaitDone(ctx)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}

	flushTable()

	{
		assert.NoError(t, commitDeleteAfterFlush.Commit(context.Background()))
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		_, _, err := rel.GetByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(42)))
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))

		assert.NoError(t, rel.Append(context.Background(), bat2))
		assert.NoError(t, txn.Commit(context.Background()))
	}
	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(15))))
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(20)))) // nab0 has 2
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(27)))) // nab1 has 2
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat2.Vecs[2].GetValue(11))))
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat2.Vecs[2].GetValue(15)))) // ab3 has 2, ab4 and ab5 has 0
		assert.NoError(t, txn.Commit(context.Background()))
	}

	flushTable()

	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[2].GetValue(10)))) // nab0 has 2+1, nab1 has 2
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat2.Vecs[2].GetValue(44))))
		assert.NoError(t, rel.DeleteByFilter(context.Background(), handle.NewEQFilter(bat2.Vecs[2].GetValue(45)))) // nab5 has 2
		assert.NoError(t, txn.Commit(context.Background()))
	}

	flushTable()

	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		it := rel.MakeObjectIt(false)
		// 6 nablks has 87 rows
		dels := []int{0, 0, 2, 3, 2, 0}
		total := 0
		i := 0
		for it.Next() {
			obj := it.GetObject()
			for j := uint16(0); j < uint16(obj.BlkCnt()); j++ {
				var view *batch.BatchWithDeletes
				err := obj.HybridScan(ctx, &view, j, []int{2}, engine.DefaultAllocator)
				assert.NoError(t, err)
				defer view.Close()
				viewDel := 0
				if view.Deletes != nil {
					viewDel = view.Deletes.Count()
				}
				assert.Equal(t, dels[i], viewDel)
				view.Compact()
				total += view.Length()
				i++
			}
		}
		it.Close()
		assert.Equal(t, 87, total)
		assert.NoError(t, txn.Commit(context.Background()))
	}

	t.Log(tae.Catalog.SimplePPString(model.PPL2))

	tae.Restart(ctx)
	{
		txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
		it := rel.MakeObjectIt(false)
		// 6 nablks has 87 rows
		dels := []int{0, 0, 2, 3, 2, 0}
		total := 0
		idxs := make([]int, 0, len(schema.ColDefs)-1)
		for i := 0; i < len(schema.ColDefs)-1; i++ {
			idxs = append(idxs, i)
		}
		i := 0
		tblEntry := rel.GetMeta().(*catalog.TableEntry)
		for it.Next() {
			obj := it.GetObject()
			var views *batch.BatchWithDeletes
			for j := uint16(0); j < uint16(obj.BlkCnt()); j++ {
				blkID := objectio.NewBlockidWithObjectID(obj.GetID(), j)
				err := tables.HybridScanByBlock(ctx, tblEntry, txn, &views, schema, idxs, &blkID, engine.DefaultAllocator)
				assert.NoError(t, err)
				defer views.Close()
				for j, view := range views.Vecs {
					assert.Equal(t, schema.ColDefs[j].Type.Oid, view.GetType().Oid)
				}

				viewDel := 0
				if views.Deletes != nil {
					viewDel = views.Deletes.Count()
				}
				assert.Equal(t, dels[i], viewDel)
				views.Compact()
				i++
			}
			total += views.Length()
		}
		it.Close()
		assert.Equal(t, 87, total)
		assert.NoError(t, txn.Commit(context.Background()))
	}
}

func TestRollback1(t *testing.T) {
	ctx := context.Background()

	db := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer db.Close()
	schema := catalog.MockSchema(2, 0)

	testutil.CreateRelation(t, db, "db", schema, true)

	objCnt := 0
	onSegFn := func(object *catalog.ObjectEntry) error {
		objCnt++
		return nil
	}
	processor := new(catalog.LoopProcessor)
	processor.ObjectFn = onSegFn
	txn, rel := testutil.GetDefaultRelation(t, db, schema.Name)
	_, err := rel.CreateObject(false)
	assert.Nil(t, err)

	tableMeta := rel.GetMeta().(*catalog.TableEntry)
	err = tableMeta.RecurLoop(processor)
	assert.Nil(t, err)
	assert.Equal(t, 1, objCnt)

	assert.Nil(t, txn.Rollback(context.Background()))
	objCnt = 0
	err = tableMeta.RecurLoop(processor)
	assert.Nil(t, err)
	assert.Equal(t, 1, objCnt)

	txn, rel = testutil.GetDefaultRelation(t, db, schema.Name)
	obj, err := rel.CreateObject(false)
	assert.Nil(t, err)
	objMeta := obj.GetMeta().(*catalog.ObjectEntry)
	assert.Nil(t, txn.Commit(context.Background()))
	objCnt = 0
	err = tableMeta.RecurLoop(processor)
	assert.Nil(t, err)
	assert.Equal(t, 2, objCnt)

	txn, rel = testutil.GetDefaultRelation(t, db, schema.Name)
	_, err = rel.GetObject(objMeta.ID(), false)
	assert.Nil(t, err)
	err = tableMeta.RecurLoop(processor)
	assert.Nil(t, err)

	err = txn.Rollback(context.Background())
	assert.Nil(t, err)
	err = tableMeta.RecurLoop(processor)
	assert.Nil(t, err)

	t.Log(db.Catalog.SimplePPString(model.PPL1))
}

func TestFlushEmptyAppendableObjectReplay(t *testing.T) {
	for _, tc := range []struct {
		name       string
		checkpoint bool
	}{
		{name: "wal"},
		{name: "checkpoint-collect", checkpoint: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			opts := config.WithLongScanAndCKPOpts(nil)
			tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
			defer tae.Close()
			schema := catalog.MockSchema(2, 0)
			tae.BindSchema(schema)
			setupTxn, err := tae.StartTxn(nil)
			require.NoError(t, err)
			setupDB, err := testutil.CreateDatabase2(ctx, setupTxn, testutil.DefaultTestDB)
			require.NoError(t, err)
			_, err = testutil.CreateRelation2(ctx, setupTxn, setupDB, schema)
			require.NoError(t, err)
			require.NoError(t, setupTxn.Commit(ctx))

			txn, rel := tae.GetRelation()
			obj, err := rel.CreateObject(false)
			require.NoError(t, err)
			meta := obj.GetMeta().(*catalog.ObjectEntry)
			objectID := *meta.ID()
			createTS := meta.GetCreatedAt()
			require.NoError(t, obj.Close())
			require.NoError(t, txn.Commit(ctx))
			require.True(t, meta.GetObjectData().PrepareCompact())

			beforeFlushTxn, beforeFlushRel := tae.GetRelation()
			beforeFlushTS := beforeFlushTxn.GetStartTS()
			flushTxn, _ := tae.GetRelation()
			require.Zero(t, tae.Runtime.TransferTable.Len())
			flushStart := flushTxn.GetStartTS()
			require.Truef(t, flushStart.GE(&createTS), "flush txn %s starts before object create %s", flushStart.ToString(), createTS.ToString())
			task, err := jobs.NewFlushTableTailTask(
				nil, flushTxn, []*catalog.ObjectEntry{meta}, nil, tae.Runtime,
			)
			require.NoError(t, err)
			require.NoError(t, task.OnExec(ctx))
			require.Nil(t, task.GetCreatedObjects())
			require.NoError(t, flushTxn.Commit(ctx))
			require.Zero(t, tae.Runtime.TransferTable.Len())
			testutil.CheckAllColRowsByScan(t, beforeFlushRel, 0, true)

			dedupBat := testutils.MockSchemaBatch(schema, 1)
			beforeFlushIt := beforeFlushRel.MakeObjectIt(false)
			require.True(t, beforeFlushIt.Next())
			require.False(t, beforeFlushIt.Next())
			beforeFlushIt.Close()
			require.NoError(t, beforeFlushRel.Append(ctx, dedupBat))
			require.NoError(t, beforeFlushTxn.Rollback(ctx))
			afterFlushTxn, afterFlushRel := tae.GetRelation()
			afterFlushIt := afterFlushRel.MakeObjectIt(false)
			require.False(t, afterFlushIt.Next())
			afterFlushIt.Close()
			require.NoError(t, afterFlushRel.Append(ctx, dedupBat))
			require.NoError(t, afterFlushTxn.Rollback(ctx))
			dedupBat.Close()

			if tc.checkpoint {
				anchor := testutils.MockSchemaBatch(schema, 1)
				txn, rel = tae.GetRelation()
				require.NoError(t, rel.Append(ctx, anchor))
				require.NoError(t, txn.Commit(ctx))
				anchor.Close()
				tae.CompactBlocks(true)
				tae.ForceCheckpoint()
				tae.Restart(ctx)
				txn, rel = tae.GetRelation()
				checkpointed, err := rel.GetMeta().(*catalog.TableEntry).GetObjectByID(&objectID, false)
				require.NoError(t, err)
				require.True(t, checkpointed.HasDropCommitted())
				require.Equal(t, createTS, checkpointed.GetCreatedAt())
				require.NoError(t, txn.Commit(ctx))
				checkRowsAtSnapshot(t, ctx, tae, beforeFlushTS, 0)
				return
			}
			tae.Restart(ctx)
			txn, rel = tae.GetRelation()
			replayed, err := rel.GetMeta().(*catalog.TableEntry).GetObjectByID(&objectID, false)
			require.NoError(t, err)
			require.True(t, replayed.HasDropCommitted())
			require.Equal(t, createTS, replayed.GetCreatedAt())
			require.NoError(t, txn.Commit(ctx))
			checkRowsAtSnapshot(t, ctx, tae, beforeFlushTS, 0)
		})
	}
}

func TestMVCC1(t *testing.T) {
	ctx := context.Background()

	db := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer db.Close()
	schema := catalog.MockSchemaAll(13, 2)
	schema.Extra.BlockMaxRows = 40
	schema.Extra.ObjectMaxBlocks = 2
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*10))
	defer bat.Close()
	bats := bat.Split(40)

	txn, _, rel := testutil.CreateRelationNoCommit(t, db, "db", schema, true)
	err := rel.Append(context.Background(), bats[0])
	assert.NoError(t, err)

	row := 5
	expectVal := bats[0].Vecs[schema.GetSingleSortKeyIdx()].GetValue(row)
	filter := handle.NewEQFilter(expectVal)
	actualVal, _, err := rel.GetValueByFilter(context.Background(), filter, schema.GetSingleSortKeyIdx())
	assert.NoError(t, err)
	assert.Equal(t, expectVal, actualVal)
	assert.NoError(t, txn.Commit(context.Background()))

	_, rel = testutil.GetDefaultRelation(t, db, schema.Name)
	actualVal, _, err = rel.GetValueByFilter(context.Background(), filter, schema.GetSingleSortKeyIdx())
	assert.NoError(t, err)
	assert.Equal(t, expectVal, actualVal)

	txn2, rel2 := testutil.GetDefaultRelation(t, db, schema.Name)
	err = rel2.Append(context.Background(), bats[1])
	assert.NoError(t, err)

	val2 := bats[1].Vecs[schema.GetSingleSortKeyIdx()].GetValue(row)
	filter.Val = val2
	actualVal, _, err = rel2.GetValueByFilter(context.Background(), filter, schema.GetSingleSortKeyIdx())
	assert.NoError(t, err)
	assert.Equal(t, val2, actualVal)

	assert.NoError(t, txn2.Commit(context.Background()))

	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)
	var id *model.ID

	{
		txn, rel := testutil.GetDefaultRelation(t, db, schema.Name)
		id, _, err = rel.GetByFilter(context.Background(), filter)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}

	it := rel.MakeObjectIt(false)
	for it.Next() {
		block := it.GetObject()
		bid := block.Fingerprint()
		_, targetBlkOffset := id.BlockID.Offsets()
		if bid.ObjectID() == id.ObjectID() {
			var view *batch.BatchWithDeletes
			err := block.HybridScan(ctx, &view, targetBlkOffset, []int{schema.GetSingleSortKeyIdx()}, engine.DefaultAllocator)
			assert.Nil(t, err)
			defer view.Close()
			assert.Nil(t, view.Deletes)
			assert.NotNil(t, view)
			t.Log(view.Vecs[0].String())
			assert.Equal(t, bats[0].Vecs[0].Length(), view.Length())
		}
	}
	it.Close()
}

// 1. Txn1 create db, relation and append 10 rows. committed -- PASS
// 2. Txn2 append 10 rows. Get the 5th append row value -- PASS
// 3. Txn2 delete the 5th row value in uncommitted state -- PASS
// 4. Txn2 get the 5th row value -- NotFound
func TestMVCC2(t *testing.T) {
	ctx := context.Background()

	db := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer db.Close()
	schema := catalog.MockSchemaAll(13, 2)
	schema.Extra.BlockMaxRows = 100
	schema.Extra.ObjectMaxBlocks = 2
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows))
	defer bat.Close()
	bats := bat.Split(10)
	{
		txn, _, rel := testutil.CreateRelationNoCommit(t, db, "db", schema, true)
		err := rel.Append(context.Background(), bats[0])
		assert.NoError(t, err)
		val := bats[0].Vecs[schema.GetSingleSortKeyIdx()].GetValue(5)
		filter := handle.NewEQFilter(val)
		_, _, err = rel.GetByFilter(context.Background(), filter)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	{
		txn, rel := testutil.GetDefaultRelation(t, db, schema.Name)
		err := rel.Append(context.Background(), bats[1])
		assert.NoError(t, err)
		val := bats[1].Vecs[schema.GetSingleSortKeyIdx()].GetValue(5)
		filter := handle.NewEQFilter(val)
		err = rel.DeleteByFilter(context.Background(), filter)
		assert.NoError(t, err)

		_, _, err = rel.GetByFilter(context.Background(), filter)
		assert.Error(t, err)
		t.Log(err)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	{
		txn, rel := testutil.GetDefaultRelation(t, db, schema.Name)
		it := rel.MakeObjectIt(false)
		for it.Next() {
			obj := it.GetObject()
			var view *batch.BatchWithDeletes
			err := obj.HybridScan(ctx, &view, 0, []int{schema.GetSingleSortKey().Idx}, engine.DefaultAllocator)
			assert.Nil(t, err)
			assert.Nil(t, view.Deletes)
			assert.Equal(t, bats[1].Vecs[0].Length()*2-1, view.Length())
			// TODO: exclude deleted rows when apply appends
			view.Close()
		}
		assert.NoError(t, txn.Commit(context.Background()))
	}
}

func TestUnload1(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	db := testutil.InitTestDB(ctx, ModuleName, t, opts)
	defer db.Close()

	schema := catalog.MockSchemaAll(13, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2

	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*2))
	defer bat.Close()
	bats := bat.Split(int(schema.Extra.BlockMaxRows))
	testutil.CreateRelation(t, db, "db", schema, true)
	var wg sync.WaitGroup
	pool, err := ants.NewPool(1)
	assert.Nil(t, err)
	defer pool.Release()
	for _, data := range bats {
		wg.Add(1)
		err := pool.Submit(testutil.AppendClosure(t, data, schema.Name, db, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()
	{
		txn, rel := testutil.GetDefaultRelation(t, db, schema.Name)
		for i := 0; i < 10; i++ {
			it := rel.MakeObjectIt(false)
			for it.Next() {
				blk := it.GetObject()
				for j := 0; j < blk.BlkCnt(); j++ {
					var view *batch.BatchWithDeletes
					err := blk.Scan(ctx, &view, uint16(j), []int{schema.GetSingleSortKey().Idx}, engine.DefaultAllocator)
					assert.Nil(t, err)
					defer view.Close()
					assert.Equal(t, int(schema.Extra.BlockMaxRows), view.Length())
				}
			}
		}
		_ = txn.Commit(context.Background())
	}
}

func TestUnload2(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	db := testutil.InitTestDB(ctx, ModuleName, t, opts)
	defer db.Close()

	schema1 := catalog.MockSchemaAll(13, 2)
	schema1.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2

	schema2 := catalog.MockSchemaAll(13, 2)
	schema2.Extra.BlockMaxRows = 10
	schema2.Extra.ObjectMaxBlocks = 2
	{
		txn, _ := db.StartTxn(nil)
		database, err := txn.CreateDatabase("db", "", "")
		assert.Nil(t, err)
		_, err = database.CreateRelation(schema1)
		assert.Nil(t, err)
		_, err = database.CreateRelation(schema2)
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}

	bat := testutils.MockSchemaBatch(schema1, int(schema1.Extra.BlockMaxRows*5+5))
	defer bat.Close()
	bats := bat.Split(bat.Length())

	p, err := ants.NewPool(10)
	assert.Nil(t, err)
	defer p.Release()
	var wg sync.WaitGroup
	for i, data := range bats {
		wg.Add(1)
		name := schema1.Name
		if i%2 == 1 {
			name = schema2.Name
		}
		err := p.Submit(testutil.AppendClosure(t, data, name, db, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()

	{
		txn, rel := testutil.GetDefaultRelation(t, db, schema1.Name)
		for i := 0; i < len(bats); i += 2 {
			data := bats[i]
			v := data.Vecs[schema1.GetSingleSortKeyIdx()].GetValue(0)
			filter := handle.NewEQFilter(v)
			_, _, err := rel.GetByFilter(context.Background(), filter)
			assert.NoError(t, err)
		}
		database, _ := txn.GetDatabase("db")
		rel, err = database.GetRelationByName(schema2.Name)
		assert.Nil(t, err)
		for i := 1; i < len(bats); i += 2 {
			data := bats[i]
			v := data.Vecs[schema1.GetSingleSortKeyIdx()].GetValue(0)
			filter := handle.NewEQFilter(v)
			_, _, err := rel.GetByFilter(context.Background(), filter)
			assert.NoError(t, err)
		}
		_ = txn.Commit(context.Background())
	}
}

func TestDelete1(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()

	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows))
	defer bat.Close()
	testutil.CreateRelationAndAppend(t, 0, tae, "db", schema, bat, true)
	var id *model.ID
	var row uint32
	{
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		pkCol := bat.Vecs[schema.GetSingleSortKeyIdx()]
		pkVal := pkCol.GetValue(5)
		filter := handle.NewEQFilter(pkVal)
		var err error
		id, row, err = rel.GetByFilter(context.Background(), filter)
		assert.NoError(t, err)
		err = rel.RangeDelete(id, row, row, handle.DT_Normal)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	{
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		pkCol := bat.Vecs[schema.GetSingleSortKeyIdx()]
		pkVal := pkCol.GetValue(5)
		filter := handle.NewEQFilter(pkVal)
		_, _, err := rel.GetByFilter(context.Background(), filter)
		assert.Error(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	{
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		blkMeta := testutil.GetOneBlockMeta(rel)
		task, err := jobs.NewFlushTableTailTask(nil, txn, []*catalog.ObjectEntry{blkMeta}, nil, tae.Runtime)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	{
		var view *batch.BatchWithDeletes
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		blk := testutil.GetOneObject(rel)
		err := blk.HybridScan(ctx, &view, 0, []int{schema.GetSingleSortKeyIdx()}, engine.DefaultAllocator)
		assert.NoError(t, err)
		assert.Nil(t, view.Deletes)
		assert.Equal(t, bat.Vecs[0].Length()-1, view.Length())
		view.Close()
		view = nil

		err = rel.RangeDelete(blk.Fingerprint(), 0, 0, handle.DT_Normal)
		assert.NoError(t, err)
		err = blk.HybridScan(ctx, &view, 0, []int{schema.GetSingleSortKeyIdx()}, engine.DefaultAllocator)
		assert.NoError(t, err)
		assert.True(t, view.Deletes.Contains(0))
		view.Close()
		v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
		filter := handle.NewEQFilter(v)
		_, _, err = rel.GetByFilter(context.Background(), filter)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
		assert.NoError(t, txn.Commit(context.Background()))
	}
	{
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		blk := testutil.GetOneObject(rel)
		var view *batch.BatchWithDeletes
		err := blk.HybridScan(ctx, &view, 0, []int{schema.GetSingleSortKeyIdx()}, engine.DefaultAllocator)
		assert.NoError(t, err)
		defer view.Close()
		assert.True(t, view.Deletes.Contains(0))
		assert.Equal(t, bat.Vecs[0].Length()-1, view.Length())
		v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
		filter := handle.NewEQFilter(v)
		_, _, err = rel.GetByFilter(context.Background(), filter)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
		_ = txn.Rollback(context.Background())
	}
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
}

func TestLogIndex1(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, 0)
	schema.Extra.BlockMaxRows = 10
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows))
	defer bat.Close()
	bats := bat.Split(int(schema.Extra.BlockMaxRows))
	testutil.CreateRelation(t, tae, "db", schema, true)
	txns := make([]txnif.AsyncTxn, 0)
	doAppend := func(data *batch.BatchWithDeletes) func() {
		return func() {
			txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
			err := rel.Append(context.Background(), data)
			assert.NoError(t, err)
			assert.NoError(t, txn.Commit(context.Background()))
			txns = append(txns, txn)
		}
	}
	for _, data := range bats {
		doAppend(data)()
	}
	var id *model.ID
	var offset uint32
	var err error
	{
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
		filter := handle.NewEQFilter(v)
		id, offset, err = rel.GetByFilter(context.Background(), filter)
		assert.Nil(t, err)
		err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}
	{
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		blk := testutil.GetOneObject(rel)
		meta := blk.GetMeta().(*catalog.ObjectEntry)

		var view *batch.BatchWithDeletes
		err := blk.HybridScan(ctx, &view, 0, []int{schema.GetSingleSortKeyIdx()}, engine.DefaultAllocator)
		assert.Nil(t, err)
		defer view.Close()
		assert.True(t, view.Deletes.Contains(uint64(offset)))
		task, err := jobs.NewFlushTableTailTask(nil, txn, []*catalog.ObjectEntry{meta}, nil, tae.Runtime)
		assert.Nil(t, err)
		err = task.OnExec(context.Background())
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}
}

func TestCrossDBTxn(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()

	txn, _ := tae.StartTxn(nil)
	db1, err := txn.CreateDatabase("db1", "", "")
	assert.Nil(t, err)
	db2, err := txn.CreateDatabase("db2", "", "")
	assert.Nil(t, err)
	assert.NotNil(t, db1)
	assert.NotNil(t, db2)
	assert.Nil(t, txn.Commit(context.Background()))

	schema1 := catalog.MockSchema(2, 0)
	schema1.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2
	schema2 := catalog.MockSchema(4, 0)
	schema2.Extra.BlockMaxRows = 10
	schema2.Extra.ObjectMaxBlocks = 2

	rows1 := schema1.Extra.BlockMaxRows * 5 / 2
	rows2 := schema1.Extra.BlockMaxRows * 3 / 2
	bat1 := testutils.MockSchemaBatch(schema1, int(rows1))
	bat2 := testutils.MockSchemaBatch(schema2, int(rows2))
	defer bat1.Close()
	defer bat2.Close()

	txn, _ = tae.StartTxn(nil)
	db1, err = txn.GetDatabase("db1")
	assert.Nil(t, err)
	db2, err = txn.GetDatabase("db2")
	assert.Nil(t, err)
	rel1, err := db1.CreateRelation(schema1)
	assert.Nil(t, err)
	rel2, err := db2.CreateRelation(schema2)
	assert.Nil(t, err)
	err = rel1.Append(context.Background(), bat1)
	assert.Nil(t, err)
	err = rel2.Append(context.Background(), bat2)
	assert.Nil(t, err)

	assert.Nil(t, txn.Commit(context.Background()))

	txn, _ = tae.StartTxn(nil)
	db1, err = txn.GetDatabase("db1")
	assert.NoError(t, err)
	db2, err = txn.GetDatabase("db2")
	assert.NoError(t, err)
	rel1, err = db1.GetRelationByName(schema1.Name)
	assert.NoError(t, err)
	rel2, err = db2.GetRelationByName(schema2.Name)
	assert.NoError(t, err)

	testutil.CheckAllColRowsByScan(t, rel1, int(rows1), false)
	testutil.CheckAllColRowsByScan(t, rel2, int(rows2), false)

	t.Log(tae.Catalog.SimplePPString(model.PPL1))
}

func TestSystemDB2(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()

	txn, _ := tae.StartTxn(nil)
	sysDB, err := txn.GetDatabase(pkgcatalog.MO_CATALOG)
	assert.NoError(t, err)
	_, err = sysDB.DropRelationByName(pkgcatalog.MO_DATABASE)
	assert.Error(t, err)
	_, err = sysDB.DropRelationByName(pkgcatalog.MO_TABLES)
	assert.Error(t, err)
	_, err = sysDB.DropRelationByName(pkgcatalog.MO_COLUMNS)
	assert.Error(t, err)

	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 100
	schema.Extra.ObjectMaxBlocks = 2
	bat := testutils.MockSchemaBatch(schema, 1000)
	defer bat.Close()

	rel, err := sysDB.CreateRelation(schema)
	assert.NoError(t, err)
	assert.NotNil(t, rel)
	err = rel.Append(context.Background(), bat)
	assert.Nil(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, _ = tae.StartTxn(nil)
	sysDB, err = txn.GetDatabase(pkgcatalog.MO_CATALOG)
	assert.NoError(t, err)
	rel, err = sysDB.GetRelationByName(schema.Name)
	assert.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, rel, 1000, false)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestSystemDB3(t *testing.T) {
	ctx := context.Background()
	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	txn, _ := tae.StartTxn(nil)
	schema := catalog.MockSchemaAll(13, 12)
	schema.Extra.BlockMaxRows = 100
	schema.Extra.ObjectMaxBlocks = 2
	bat := testutils.MockSchemaBatch(schema, 20)
	defer bat.Close()
	db, err := txn.GetDatabase(pkgcatalog.MO_CATALOG)
	assert.NoError(t, err)
	rel, err := db.CreateRelation(schema)
	assert.NoError(t, err)
	err = rel.Append(context.Background(), bat)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestScan1(t *testing.T) {
	ctx := context.Background()
	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()

	schema := catalog.MockSchemaAll(13, 2)
	schema.Extra.BlockMaxRows = 100
	schema.Extra.ObjectMaxBlocks = 2

	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows-1))
	defer bat.Close()
	txn, _, rel := testutil.CreateRelationNoCommit(t, tae, testutil.DefaultTestDB, schema, true)
	err := rel.Append(context.Background(), bat)
	assert.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, rel, bat.Length(), false)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestDedup(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()

	schema := catalog.MockSchemaAll(13, 2)
	schema.Extra.BlockMaxRows = 100
	schema.Extra.ObjectMaxBlocks = 2

	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	txn, _, rel := testutil.CreateRelationNoCommit(t, tae, testutil.DefaultTestDB, schema, true)
	err := rel.Append(context.Background(), bat)
	assert.NoError(t, err)
	err = rel.Append(context.Background(), bat)
	t.Log(err)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	testutil.CheckAllColRowsByScan(t, rel, 10, false)
	err = txn.Rollback(context.Background())
	assert.NoError(t, err)
}

func TestScan2(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, 12)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	rows := schema.Extra.BlockMaxRows * 5 / 2
	bat := testutils.MockSchemaBatch(schema, int(rows))
	defer bat.Close()
	bats := bat.Split(2)

	txn, _, rel := testutil.CreateRelationNoCommit(t, tae, testutil.DefaultTestDB, schema, true)
	err := rel.Append(context.Background(), bats[0])
	assert.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, rel, bats[0].Length(), false)

	err = rel.Append(context.Background(), bats[0])
	assert.Error(t, err)
	err = rel.Append(context.Background(), bats[1])
	assert.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, rel, int(rows), false)

	pkv := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(5)
	filter := handle.NewEQFilter(pkv)
	err = rel.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, rel, int(rows)-1, true)

	pkv = bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(8)
	filter = handle.NewEQFilter(pkv)
	updateV := int64(999)
	err = rel.UpdateByFilter(context.Background(), filter, 3, updateV, false)
	assert.NoError(t, err)

	v, _, err := rel.GetValueByFilter(context.Background(), filter, 3)
	assert.NoError(t, err)
	assert.Equal(t, updateV, v.(int64))
	testutil.CheckAllColRowsByScan(t, rel, int(rows)-1, true)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestADA(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 1000
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()

	// Append to a block
	testutil.CreateRelationAndAppend(t, 0, tae, "db", schema, bat, true)

	// Delete a row from the block
	txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
	v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	filter := handle.NewEQFilter(v)
	id, row, err := rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = rel.RangeDelete(id, row, row, handle.DT_Normal)
	assert.NoError(t, err)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	// Append a row with the same primary key
	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)
	err = rel.Append(context.Background(), bat)
	assert.NoError(t, err)
	id, row, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, rel, 1, true)

	err = rel.RangeDelete(id, row, row, handle.DT_Normal)
	assert.NoError(t, err)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)

	err = rel.Append(context.Background(), bat)
	assert.NoError(t, err)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, rel, 1, true)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	err = rel.Append(context.Background(), bat)
	assert.Error(t, err)
	id, row, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = rel.RangeDelete(id, row, row, handle.DT_Normal)
	assert.NoError(t, err)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)

	err = rel.Append(context.Background(), bat)
	assert.NoError(t, err)

	id, row, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)

	err = rel.Append(context.Background(), bat)
	assert.Error(t, err)

	err = rel.RangeDelete(id, row, row, handle.DT_Normal)
	assert.NoError(t, err)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)
	err = rel.Append(context.Background(), bat)
	assert.NoError(t, err)

	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	err = rel.Append(context.Background(), bat)
	assert.Error(t, err)
	id, row, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = rel.RangeDelete(id, row, row, handle.DT_Normal)
	assert.NoError(t, err)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)

	err = rel.Append(context.Background(), bat)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	it := rel.MakeObjectIt(false)
	for it.Next() {
		blk := it.GetObject()
		for j := 0; j < blk.BlkCnt(); j++ {
			var view *batch.BatchWithDeletes
			err := blk.HybridScan(ctx, &view, uint16(j), []int{schema.GetSingleSortKeyIdx()}, engine.DefaultAllocator)
			assert.NoError(t, err)
			assert.Equal(t, 4, view.Length())
			assert.Equal(t, 3, view.Deletes.Count())
			view.Close()

		}
	}
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestUpdateByFilter(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, 3)
	bat := testutils.MockSchemaBatch(schema, 100)
	defer bat.Close()

	testutil.CreateRelationAndAppend(t, 0, tae, "db", schema, bat, true)

	txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
	v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(2)
	filter := handle.NewEQFilter(v)
	err := rel.UpdateByFilter(context.Background(), filter, 2, int32(2222), false)
	assert.NoError(t, err)

	id, row, err := rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	cv, _, err := rel.GetValue(id, row, 2, false)
	assert.NoError(t, err)
	assert.Equal(t, int32(2222), cv.(int32))

	v = bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
	filter = handle.NewEQFilter(v)

	err = rel.UpdateByFilter(context.Background(), filter, uint16(schema.GetSingleSortKeyIdx()), int64(333333), false)
	assert.NoError(t, err)

	assert.NoError(t, txn.Commit(context.Background()))
}

// Test Steps
// 1. Create DB|Relation and append 10 rows. Commit
// 2. Make a equal filter with value of the pk of the second inserted row
// 3. Start Txn1. GetByFilter return PASS
// 4. Start Txn2. Delete row 2. Commit.
// 5. Txn1 call GetByFilter and should return PASS
func TestGetByFilter(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, 12)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()

	// Step 1
	testutil.CreateRelationAndAppend(t, 0, tae, "db", schema, bat, true)

	// Step 2
	v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(2)
	filter := handle.NewEQFilter(v)

	// Step 3
	txn1, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
	id, row, err := rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)

	// Step 4
	{
		txn2, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		err := rel.RangeDelete(id, row, row, handle.DT_Normal)
		assert.NoError(t, err)
		assert.NoError(t, txn2.Commit(context.Background()))
	}

	// Step 5
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	assert.NoError(t, txn1.Commit(context.Background()))
}

//  1. Set a big BlockMaxRows
//  2. Mock one row batch
//  3. Start tones of workers. Each work execute below routines:
//     3.1 GetByFilter a pk val
//     3.1.1 If found, go to 3.5
//     3.2 Append a row
//     3.3 err should not be duplicated(TODO: now is duplicated, should be W-W conflict)
//     (why not duplicated: previous GetByFilter had checked that there was no duplicate key)
//     3.4 If no error. try commit. If commit ok, inc appendedcnt. If error, rollback
//     3.5 Delete the row
//     3.5.1 If no error. try commit. commit should always pass
//     3.5.2 If error, should always be w-w conflict
//  4. Wait done all workers. Check the raw row count of table, should be same with appendedcnt.
func TestChaos1(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, 12)
	schema.Extra.BlockMaxRows = 100000
	schema.Extra.ObjectMaxBlocks = 2
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()

	testutil.CreateRelation(t, tae, "db", schema, true)

	v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	filter := handle.NewEQFilter(v)
	var wg sync.WaitGroup
	appendCnt := uint32(0)
	deleteCnt := uint32(0)
	worker := func() {
		defer wg.Done()
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		id, row, err := rel.GetByFilter(context.Background(), filter)
		// logutil.Infof("id=%v,row=%d,err=%v", id, row, err)
		if err == nil {
			err = rel.RangeDelete(id, row, row, handle.DT_Normal)
			if err != nil {
				t.Logf("delete: %v", err)
				// assert.Equal(t, txnif.ErrTxnWWConflict, err)
				assert.NoError(t, txn.Rollback(context.Background()))
				return
			}
			err := txn.Commit(context.Background())
			if err == nil {
				atomic.AddUint32(&deleteCnt, uint32(1))
			}
			return
		}
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
		err = rel.Append(context.Background(), bat)
		// TODO: enable below check later
		// assert.NotEqual(t, data.ErrDuplicate, err)
		if err == nil {
			err = txn.Commit(context.Background())
			// TODO: enable below check later
			// assert.NotEqual(t, data.ErrDuplicate, err)
			if err == nil {
				atomic.AddUint32(&appendCnt, uint32(1))
			} else {
				t.Logf("commit: %v", err)
			}
			return
		}
		_ = txn.Rollback(context.Background())
	}
	pool, _ := ants.NewPool(10)
	defer pool.Release()
	for i := 0; i < 50; i++ {
		wg.Add(1)
		err := pool.Submit(worker)
		assert.Nil(t, err)
	}
	wg.Wait()
	t.Logf("AppendCnt: %d", appendCnt)
	t.Logf("DeleteCnt: %d", deleteCnt)
	assert.True(t, appendCnt-deleteCnt <= 1)
	_, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
	blk := testutil.GetOneObject(rel)
	var view *batch.BatchWithDeletes
	err := blk.HybridScan(ctx, &view, 0, []int{schema.GetSingleSortKeyIdx()}, engine.DefaultAllocator)
	assert.NoError(t, err)
	defer view.Close()
	assert.Equal(t, int(appendCnt), view.Length())
	// Compact releases the deletes bitmap, so count it first.
	assert.Equal(t, int(deleteCnt), view.Deletes.Count())
	view.Compact()
	t.Log(view.String())
}

// Testing Steps
// 1. Append 10 rows
// 2. Start txn1
// 3. Start txn2. Update the 3rd row 3rd col to int64(2222) and commit. -- PASS
// 4. Txn1 try to update the 3rd row 3rd col to int64(1111). -- W-W Conflict.
// 5. Txn1 try to delete the 3rd row. W-W Conflict. Rollback
// 6. Start txn3 and try to update th3 3rd row 3rd col to int64(3333). -- PASS
func TestSnapshotIsolation1(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, 12)
	schema.Extra.BlockMaxRows = 100
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
	filter := handle.NewEQFilter(v)

	// Step 1
	testutil.CreateRelationAndAppend(t, 0, tae, "db", schema, bat, true)

	// Step 2
	txn1, rel1 := testutil.GetDefaultRelation(t, tae, schema.Name)

	// Step 3
	txn2, rel2 := testutil.GetDefaultRelation(t, tae, schema.Name)
	err := rel2.UpdateByFilter(context.Background(), filter, 3, int64(2222), false)
	assert.NoError(t, err)
	assert.NoError(t, txn2.Commit(context.Background()))

	// Step 4
	err = rel1.UpdateByFilter(context.Background(), filter, 3, int64(1111), false)
	t.Log(err)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
	_ = txn1.Rollback(context.Background())

	// Step 5
	txn1, rel1 = testutil.GetDefaultRelation(t, tae, schema.Name)
	id, row, err := rel1.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = rel1.RangeDelete(id, row, row, handle.DT_Normal)
	assert.NoError(t, err)
	_ = txn1.Rollback(context.Background())

	// Step 6
	txn3, rel3 := testutil.GetDefaultRelation(t, tae, schema.Name)
	err = rel3.UpdateByFilter(context.Background(), filter, 3, int64(3333), false)
	assert.NoError(t, err)
	assert.NoError(t, txn3.Commit(context.Background()))

	txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
	v, _, err = rel.GetValueByFilter(context.Background(), filter, 3)
	assert.NoError(t, err)
	assert.Equal(t, int64(3333), v.(int64))
	err = rel.RangeDelete(id, row, row, handle.DT_Normal)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
}

// Testing Steps
// 1. Start txn1
// 2. Start txn2 and append one row and commit
// 3. Start txn3 and delete the row and commit
// 4. Txn1 try to append the row. (W-W). Rollback
func TestSnapshotIsolation2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.InitTestDB(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, 12)
	schema.Extra.BlockMaxRows = 100
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	filter := handle.NewEQFilter(v)

	testutil.CreateRelation(t, tae, "db", schema, true)

	// Step 1
	txn1, rel1 := testutil.GetDefaultRelation(t, tae, schema.Name)

	// Step 2
	txn2, rel2 := testutil.GetDefaultRelation(t, tae, schema.Name)
	err := rel2.Append(context.Background(), bat)
	assert.NoError(t, err)
	assert.NoError(t, txn2.Commit(context.Background()))

	// Step 3
	txn3, rel3 := testutil.GetDefaultRelation(t, tae, schema.Name)
	err = rel3.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)
	assert.NoError(t, txn3.Commit(context.Background()))

	// Step 4
	err = rel1.Append(context.Background(), bat)
	assert.NoError(t, err)
	err = txn1.Commit(context.Background())
	t.Log(err)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict))
}

// Same as TestMergeBlocks
// no pkRow in schema, so merge will run reshape.
func TestReshapeBlocks(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, -1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 3
	bat := testutils.MockSchemaBatch(schema, 30)
	defer bat.Close()

	testutil.CreateRelationAndAppend(t, 0, tae, "db", schema, bat, true)

	txn, err := tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err := txn.GetDatabase("db")
	assert.Nil(t, err)
	rel, err := db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	it := rel.MakeObjectIt(false)
	it.Next()
	blkID := it.GetObject().Fingerprint()
	err = rel.RangeDelete(blkID, 5, 9, handle.DT_Normal)
	assert.Nil(t, err)
	assert.Nil(t, txn.Commit(context.Background()))

	txn, err = tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err = txn.GetDatabase("db")
	assert.Nil(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	it = rel.MakeObjectIt(false)
	for it.Next() {
		testutil.CheckAllColRowsByScan(t, rel, bat.Length(), false)
		obj := it.GetObject()
		var view *batch.BatchWithDeletes
		for j := 0; j < obj.BlkCnt(); j++ {
			err := obj.Scan(ctx, &view, uint16(j), []int{0}, engine.DefaultAllocator)
			assert.NoError(t, err)
		}
		t.Log(view)
		view.Close()
	}
	assert.Nil(t, txn.Commit(context.Background()))

	testutil.CompactBlocks(t, 0, tae, "db", schema, false)
	testutil.MergeBlocks(t, 0, tae, "db", schema, false)

	txn, err = tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err = txn.GetDatabase("db")
	assert.Nil(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	assert.Equal(t, uint64(25), rel.GetMeta().(*catalog.TableEntry).GetRows())
	it = rel.MakeObjectIt(false)
	for it.Next() {
		testutil.CheckAllColRowsByScan(t, rel, bat.Length()-5, false)
		obj := it.GetObject()
		var view *batch.BatchWithDeletes
		for j := 0; j < obj.BlkCnt(); j++ {
			err := obj.Scan(ctx, &view, uint16(j), []int{0}, engine.DefaultAllocator)
			assert.NoError(t, err)
		}
		t.Log(view)
		view.Close()
	}
	assert.Nil(t, txn.Commit(context.Background()))
}

// 1. Append 3 blocks and delete last 5 rows of the 1st block
// 2. Merge blocks
// 3. Check rows and col[0]
func TestMergeBlocks(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, nil)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 3
	bat := testutils.MockSchemaBatch(schema, 30)
	defer bat.Close()

	testutil.CreateRelationAndAppend(t, 0, tae, "db", schema, bat, true)

	txn, err := tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err := txn.GetDatabase("db")
	assert.Nil(t, err)
	rel, err := db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	blkID := testutil.GetOneObject(rel).Fingerprint()
	err = rel.RangeDelete(blkID, 5, 9, handle.DT_Normal)
	assert.Nil(t, err)
	assert.Nil(t, txn.Commit(context.Background()))

	txn, err = tae.StartTxn(nil)
	it := rel.MakeObjectIt(false)
	assert.Nil(t, err)
	db, err = txn.GetDatabase("db")
	assert.Nil(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	for it.Next() {
		testutil.CheckAllColRowsByScan(t, rel, bat.Length(), false)
		obj := it.GetObject()
		var view *batch.BatchWithDeletes
		for j := 0; j < obj.BlkCnt(); j++ {
			err := obj.Scan(ctx, &view, uint16(j), []int{0}, engine.DefaultAllocator)
			assert.NoError(t, err)
		}
		t.Log(view)
		view.Close()
	}
	assert.Nil(t, txn.Commit(context.Background()))

	testutil.CompactBlocks(t, 0, tae, "db", schema, false)
	testutil.MergeBlocks(t, 0, tae, "db", schema, false)

	txn, err = tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err = txn.GetDatabase("db")
	assert.Nil(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	assert.Equal(t, uint64(25), rel.GetMeta().(*catalog.TableEntry).GetRows())
	it = rel.MakeObjectIt(false)
	for it.Next() {
		testutil.CheckAllColRowsByScan(t, rel, bat.Length()-5, false)
		obj := it.GetObject()
		var view *batch.BatchWithDeletes
		for j := 0; j < obj.BlkCnt(); j++ {
			err := obj.Scan(ctx, &view, uint16(j), []int{0}, engine.DefaultAllocator)
			assert.NoError(t, err)
		}
		t.Log(view)
		view.Close()
	}
	assert.Nil(t, txn.Commit(context.Background()))
}

type dummyCpkGetter struct{}

func (c *dummyCpkGetter) CollectCheckpointsInRange(ctx context.Context, start, end types.TS) (ckpLoc string, lastEnd types.TS, err error) {
	return "", types.TS{}, nil
}

func (c *dummyCpkGetter) FlushTable(ctx context.Context, accoutID uint32, dbID, tableID uint64, ts types.TS) error {
	return nil
}

func totsp(ts types.TS) *timestamp.Timestamp {
	x := ts.ToTimestamp()
	return &x
}

// A property graph has no primary key, not even a fake one. The TN must refuse
// its logtail with the error a subscriber understands, not panic.
func TestLogtailOfRelationWithoutPrimaryKey(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	schema := catalog.NewEmptySchema("graph")
	schema.Relkind = pkgcatalog.SystemGraphRel
	require.NoError(t, schema.AppendCol("a", types.T_int64.ToType()))
	require.NoError(t, schema.Finalize(false))
	require.False(t, schema.HasPKOrFakePK())
	db, rel := testutil.CreateRelation(t, tae.DB, "db", schema, true)

	_, closeCB, err := logtail.HandleSyncLogTailReq(ctx, new(dummyCpkGetter), tae.LogtailMgr, tae.Catalog, api.SyncLogTailReq{
		CnHave: totsp(types.TS{}),
		CnWant: totsp(types.MaxTs()),
		Table:  &api.TableID{DbId: db.GetID(), TbId: rel.ID()},
	}, true)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "%v", err)
	require.Nil(t, closeCB)
}

func TestSegDelLogtail(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(13, -1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 3
	bat := testutils.MockSchemaBatch(schema, 30)
	defer bat.Close()

	testutil.CreateRelationAndAppend2(t, 0, tae.DB, "db", schema, bat, true)

	txn, err := tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err := txn.GetDatabase("db")
	did := db.GetID()
	assert.Nil(t, err)
	rel, err := db.GetRelationByName(schema.Name)
	tid := rel.ID()
	assert.Nil(t, err)
	blkID := testutil.GetOneObject(rel).Fingerprint()
	err = rel.RangeDelete(blkID, 5, 9, handle.DT_Normal)
	assert.Nil(t, err)
	assert.Nil(t, txn.Commit(context.Background()))

	testutil.CompactBlocks(t, 0, tae.DB, "db", schema, false)
	testutil.MergeBlocks(t, 0, tae.DB, "db", schema, false)

	t.Log(tae.Catalog.SimplePPString(model.PPL3))
	resp, close, err := logtail.HandleSyncLogTailReq(context.TODO(), new(dummyCpkGetter), tae.LogtailMgr, tae.Catalog, api.SyncLogTailReq{
		CnHave: totsp(types.TS{}),
		CnWant: totsp(types.MaxTs()),
		Table:  &api.TableID{DbId: did, TbId: tid},
	}, false)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(resp.Commands)) // data object + tombstone object

	assert.Equal(t, api.Entry_DataObject, resp.Commands[0].EntryType)
	dataObjectBat, err := batch.ViewBinary(resp.Commands[0].Bat.Bytes())
	require.NoError(t, err)
	assert.Equal(t, 9, dataObjectBat.Vecs[0].Length()) /* 5 create + 4 delete */
	// start ts should not be empty
	cnStartVec := dataObjectBat.Vecs[9]
	startTSs := vector.MustFixedColWithTypeCheck[types.TS](cnStartVec)
	for _, ts := range startTSs {
		assert.False(t, ts.IsEmpty())
	}

	assert.Equal(t, api.Entry_TombstoneObject, resp.Commands[1].EntryType)
	tombstoneObjectBat, err := batch.ViewBinary(resp.Commands[1].Bat.Bytes())
	require.NoError(t, err)
	assert.Equal(t, 4, tombstoneObjectBat.Vecs[0].Length()) /* 2 create + 2 delete */
	// start ts should not be empty
	cnStartVec = tombstoneObjectBat.Vecs[9]
	startTSs = vector.MustFixedColWithTypeCheck[types.TS](cnStartVec)
	for _, ts := range startTSs {
		assert.False(t, ts.IsEmpty())
	}

	close()

	txn, err = tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err = txn.GetDatabase("db")
	assert.Nil(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	assert.Equal(t, uint64(25), rel.GetMeta().(*catalog.TableEntry).GetRows())
	testutil.CheckAllColRowsByScan(t, rel, bat.Length()-5, false)
	assert.Nil(t, txn.Commit(context.Background()))

	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemDBSchema, false)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemTableSchema, false)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemColumnSchema, false)
	ts := tae.TxnMgr.Now()
	err = tae.BGCheckpointRunner.ForceICKP(ctx, &ts)
	assert.NoError(t, err)

	check := func() {
		ckpEntries := tae.BGCheckpointRunner.GetAllIncrementalCheckpoints()
		assert.Equal(t, 1, len(ckpEntries))
		entry := ckpEntries[0]
		data, err := entry.GetTableByID(context.Background(), tae.Runtime.Fs, tid, engine.CheckpointAllocator)
		assert.NoError(t, err)
		assert.Equal(t, 13, data.RowCount()) // data: 5 create + 4 delete, tombstone: 2 create + 2 delete
	}
	check()

	tae.Restart(ctx)

	txn, err = tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err = txn.GetDatabase("db")
	assert.Nil(t, err)
	rel, err = db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	assert.Equal(t, uint64(25), rel.GetMeta().(*catalog.TableEntry).GetRows())
	testutil.CheckAllColRowsByScan(t, rel, bat.Length()-5, false)
	assert.Nil(t, txn.Commit(context.Background()))

	check()

}

// delete
// merge but not commit
// delete
// commit merge
func TestMergeblocks2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 3
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 6)
	bats := bat.Split(2)
	defer bat.Close()

	tae.CreateRelAndAppend(bats[0], true)

	txn, rel := tae.GetRelation()
	_ = rel.Append(context.Background(), bats[1])
	assert.Nil(t, txn.Commit(context.Background()))

	// flush to nblk
	{
		tae.CompactBlocks(false)
	}

	{
		v := testutil.GetSingleSortKeyValue(bat, schema, 1)
		filter := handle.NewEQFilter(v)
		txn2, rel := tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, rel, 6, true)
		_ = rel.DeleteByFilter(context.Background(), filter)
		assert.Nil(t, txn2.Commit(context.Background()))
	}

	_, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 5, true)

	{
		txn, rel = tae.GetRelation()

		obj := testutil.GetOneObject(rel).GetMeta().(*catalog.ObjectEntry)
		objHandle, err := rel.GetObject(obj.ID(), false)
		assert.NoError(t, err)

		objsToMerge := []*catalog.ObjectEntry{objHandle.GetMeta().(*catalog.ObjectEntry)}
		task, err := jobs.NewMergeObjectsTask(nil, txn, objsToMerge, tae.Runtime, 0, false)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)

		{
			v := testutil.GetSingleSortKeyValue(bat, schema, 2)
			filter := handle.NewEQFilter(v)
			txn2, rel := tae.GetRelation()
			testutil.CheckAllColRowsByScan(t, rel, 5, true)
			_ = rel.DeleteByFilter(context.Background(), filter)
			assert.Nil(t, txn2.Commit(context.Background()))
		}
		err = txn.Commit(context.Background())

		{ // skip emtpy merge task
			txn, rel := tae.GetRelation()
			objHandle, err := rel.GetObject(obj.ID(), false)
			assert.NoError(t, err)
			objsToMerge := []*catalog.ObjectEntry{objHandle.GetMeta().(*catalog.ObjectEntry)}
			_, err = jobs.NewMergeObjectsTask(nil, txn, objsToMerge, tae.Runtime, 0, false)
			assert.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.OkStopCurrRecur))
		}

		assert.NoError(t, err)
	}

	_, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 4, true)

	v := testutil.GetSingleSortKeyValue(bat, schema, 1)
	filter := handle.NewEQFilter(v)
	_, _, err := rel.GetByFilter(context.Background(), filter)
	assert.NotNil(t, err)

	v = testutil.GetSingleSortKeyValue(bat, schema, 2)
	filter = handle.NewEQFilter(v)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.NotNil(t, err)
}

// Object1: 1, 2, 3 | 4, 5, 6
// Object2: 7, 8, 9 | 10, 11, 12
// Now delete 1 and 10, then after merge:
// Object1: 2, 3, 4 | 5, 6, 7
// Object2: 8, 9, 11 | 12
// Delete map not nil on: [obj1, blk1] and [obj2, blk2]
func TestMergeBlocksIntoMultipleObjects(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 3
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 12)
	bats := bat.Split(2)
	defer bat.Close()

	tae.CreateRelAndAppend(bats[0], true)

	txn, rel := tae.GetRelation()
	_ = rel.Append(context.Background(), bats[1])
	assert.Nil(t, txn.Commit(context.Background()))

	// flush to nblk
	{
		txn, rel := tae.GetRelation()
		blkMetas := testutil.GetAllBlockMetas(rel, false)
		task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, nil, tae.DB.Runtime)
		assert.NoError(t, err)
		assert.NoError(t, task.OnExec(context.Background()))
		assert.NoError(t, txn.Commit(context.Background()))

		txn, rel = tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, rel, 12, true)
		assert.NoError(t, txn.Commit(context.Background()))
	}

	var original *catalog.ObjectEntry
	{
		t.Log("************split one object into two objects************")

		txn, rel = tae.GetRelation()
		original = testutil.GetOneObject(rel).GetMeta().(*catalog.ObjectEntry)
		objHandle, err := rel.GetObject(original.ID(), false)
		assert.NoError(t, err)

		objsToMerge := []*catalog.ObjectEntry{objHandle.GetMeta().(*catalog.ObjectEntry)}
		task, err := jobs.NewMergeObjectsTask(nil, txn, objsToMerge, tae.Runtime, 0, false)
		assert.NoError(t, err)
		assert.NoError(t, task.OnExec(context.Background()))
		assert.NoError(t, txn.Commit(context.Background()))
	}

	{
		t.Log("************check del map************")
		it := rel.MakeObjectIt(false)
		for it.Next() {
			obj := it.GetObject()
			assert.Nil(t, tae.Runtime.TransferDelsMap.GetDelsForBlk(objectio.NewBlockidWithObjectID(obj.GetID(), 0)))
			assert.Nil(t, tae.Runtime.TransferDelsMap.GetDelsForBlk(objectio.NewBlockidWithObjectID(obj.GetID(), 1)))
		}
	}

	{
		t.Log("************delete during merge************")

		txn, rel = tae.GetRelation()
		objIt := rel.MakeObjectIt(false)
		objIt.Next()
		obj1 := objIt.GetObject().GetMeta().(*catalog.ObjectEntry)
		objHandle1, err := rel.GetObject(obj1.ID(), false)
		assert.NoError(t, err)
		objIt.Next()
		obj2 := objIt.GetObject().GetMeta().(*catalog.ObjectEntry)
		objHandle2, err := rel.GetObject(obj2.ID(), false)
		assert.NoError(t, err)
		objIt.Close()

		v := testutil.GetSingleSortKeyValue(bat, schema, 1)
		filter := handle.NewEQFilter(v)
		txn2, rel := tae.GetRelation()
		_ = rel.DeleteByFilter(context.Background(), filter)
		assert.NoError(t, txn2.Commit(context.Background()))
		_, rel = tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, rel, 11, true)

		v = testutil.GetSingleSortKeyValue(bat, schema, 10)
		filter = handle.NewEQFilter(v)
		txn2, rel = tae.GetRelation()
		_ = rel.DeleteByFilter(context.Background(), filter)
		assert.NoError(t, txn2.Commit(context.Background()))
		_, rel = tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, rel, 10, true)

		objsToMerge := []*catalog.ObjectEntry{objHandle1.GetMeta().(*catalog.ObjectEntry), objHandle2.GetMeta().(*catalog.ObjectEntry)}
		// The split retired the original entry after it was captured. A named
		// merge must reject the whole set even when its first input is live.
		stale := []*catalog.ObjectEntry{objsToMerge[0], original}
		task, err := jobs.NewMergeObjectsTaskExact(nil, txn, stale, tae.Runtime, 0, false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
		require.Nil(t, task)

		task, err = jobs.NewMergeObjectsTaskExact(nil, txn, objsToMerge, tae.Runtime, 0, false)
		require.NoError(t, err)
		assert.NoError(t, task.OnExec(context.Background()))
		assert.NoError(t, txn.Commit(context.Background()))
		{
			t.Log("************check del map again************")
			_, rel = tae.GetRelation()
			objCnt := 0
			for it := rel.MakeObjectIt(false); it.Next(); {
				obj := it.GetObject()
				if objCnt == 1 {
					assert.NotNil(t, tae.Runtime.TransferDelsMap.GetDelsForBlk(objectio.NewBlockidWithObjectID(obj.GetID(), 0)))
				} else {
					assert.NotNil(t, tae.Runtime.TransferDelsMap.GetDelsForBlk(objectio.NewBlockidWithObjectID(obj.GetID(), 1)))
				}
				objCnt++
			}
			assert.Equal(t, 2, objCnt)
		}
	}
}

func TestMergeEmptyBlocks(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 3
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 6)
	bats := bat.Split(2)
	defer bat.Close()

	tae.CreateRelAndAppend(bats[0], true)

	// flush to nblk
	{
		tae.CompactBlocks(false)
	}

	assert.NoError(t, tae.DeleteAll(true))

	{
		txn, rel := tae.GetRelation()
		assert.NoError(t, rel.Append(context.Background(), bats[1]))
		assert.NoError(t, txn.Commit(context.Background()))
	}

	{
		txn, rel := tae.GetRelation()

		obj := testutil.GetOneBlockMeta(rel)

		objsToMerge := []*catalog.ObjectEntry{obj}
		task, err := jobs.NewMergeObjectsTask(nil, txn, objsToMerge, tae.Runtime, 0, false)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)

		{
			v := testutil.GetSingleSortKeyValue(bat, schema, 4)
			filter := handle.NewEQFilter(v)
			txn2, rel := tae.GetRelation()
			assert.NoError(t, rel.DeleteByFilter(context.Background(), filter))
			assert.Nil(t, txn2.Commit(context.Background()))
		}
		err = txn.Commit(context.Background())
		assert.NoError(t, err)
	}
}
func TestDelete2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(18, 11)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	txn, rel := tae.GetRelation()
	v := testutil.GetSingleSortKeyValue(bat, schema, 2)
	filter := handle.NewEQFilter(v)
	err := rel.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.CompactBlocks(false)
}

func TestNull1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(18, 9)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)

	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*3+1))
	defer bat.Close()
	bats := bat.Split(4)
	// bats are windows of bat: update a copy
	nullable, err := bats[0].Vecs[3].Dup(bat.Vecs[3].MPool())
	assert.NoError(t, err)
	defer vector.ReleaseVector(nullable)
	bats[0].Vecs[3] = nullable
	require.NoError(t, vector.UpdateAny(nullable, 2, nil, true, nullable.MPool()))
	tae.CreateRelAndAppend(bats[0], true)

	txn, rel := tae.GetRelation()
	blk := testutil.GetOneObject(rel)
	var view *batch.BatchWithDeletes
	err = blk.Scan(ctx, &view, 0, []int{3}, engine.DefaultAllocator)
	assert.NoError(t, err)
	//v := view.GetData().Get(2)
	assert.True(t, view.Vecs[0].IsNull(2))
	testutil.CheckAllColRowsByScan(t, rel, bats[0].Length(), false)
	assert.NoError(t, txn.Commit(context.Background()))
	view.Close()
	view = nil

	tae.Restart(ctx)
	txn, rel = tae.GetRelation()
	blk = testutil.GetOneObject(rel)
	blk.Scan(ctx, &view, 0, []int{3}, engine.DefaultAllocator)
	assert.NoError(t, err)
	defer view.Close()
	//v = view.GetData().Get(2)
	assert.True(t, view.Vecs[0].IsNull(2))
	testutil.CheckAllColRowsByScan(t, rel, bats[0].Length(), false)

	v := testutil.GetSingleSortKeyValue(bats[0], schema, 2)
	filter_2 := handle.NewEQFilter(v)
	_, uv0_2_isNull, err := rel.GetValueByFilter(context.Background(), filter_2, 3)
	assert.NoError(t, err)
	assert.True(t, uv0_2_isNull)

	v0_4 := testutil.GetSingleSortKeyValue(bats[0], schema, 4)
	filter_4 := handle.NewEQFilter(v0_4)
	err = rel.UpdateByFilter(context.Background(), filter_4, 3, nil, true)
	assert.NoError(t, err)
	_, uv_isNull, err := rel.GetValueByFilter(context.Background(), filter_4, 3)
	assert.NoError(t, err)
	assert.True(t, uv_isNull)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, bats[0].Length(), true)
	_, uv_isNull, err = rel.GetValueByFilter(context.Background(), filter_4, 3)
	assert.NoError(t, err)
	assert.True(t, uv_isNull)

	err = rel.Append(context.Background(), bats[1])
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.CompactBlocks(false)
	txn, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, testutil.LenOfBats(bats[:2]), false)
	_, uv_isNull, err = rel.GetValueByFilter(context.Background(), filter_4, 3)
	assert.NoError(t, err)
	assert.True(t, uv_isNull)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.Restart(ctx)
	txn, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, testutil.LenOfBats(bats[:2]), false)
	_, uv_isNull, err = rel.GetValueByFilter(context.Background(), filter_4, 3)
	assert.NoError(t, err)
	assert.True(t, uv_isNull)

	v0_1 := testutil.GetSingleSortKeyValue(bats[0], schema, 1)
	filter0_1 := handle.NewEQFilter(v0_1)
	err = rel.UpdateByFilter(context.Background(), filter0_1, 12, nil, true)
	assert.NoError(t, err)
	_, uv0_1_isNull, err := rel.GetValueByFilter(context.Background(), filter0_1, 12)
	assert.NoError(t, err)
	assert.True(t, uv0_1_isNull)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	_, uv0_1_isNull, err = rel.GetValueByFilter(context.Background(), filter0_1, 12)
	assert.NoError(t, err)
	assert.True(t, uv0_1_isNull)
	err = rel.Append(context.Background(), bats[2])
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.CompactBlocks(false)
	tae.MergeBlocks(false)

	txn, rel = tae.GetRelation()
	_, uv0_1_isNull, err = rel.GetValueByFilter(context.Background(), filter0_1, 12)
	assert.NoError(t, err)
	assert.True(t, uv0_1_isNull)
	_, uv0_2_isNull, err = rel.GetValueByFilter(context.Background(), filter_2, 3)
	assert.NoError(t, err)
	assert.True(t, uv0_2_isNull)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.Restart(ctx)

	txn, rel = tae.GetRelation()
	_, uv0_1_isNull, err = rel.GetValueByFilter(context.Background(), filter0_1, 12)
	assert.NoError(t, err)
	assert.True(t, uv0_1_isNull)
	_, uv0_2_isNull, err = rel.GetValueByFilter(context.Background(), filter_2, 3)
	assert.NoError(t, err)
	assert.True(t, uv0_2_isNull)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestTruncate(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(18, 15)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*5+1))
	defer bat.Close()
	bats := bat.Split(20)
	tae.CreateRelAndAppend(bats[0], true)

	var wg sync.WaitGroup
	p, _ := ants.NewPool(10)
	defer p.Release()
	tryAppend := func(i int) func() {
		return func() {
			defer wg.Done()
			tae.TryAppend(bats[1+i])
		}
	}

	for i := range bats[1:] {
		if i == 10 {
			wg.Add(1)
			_ = p.Submit(func() {
				defer wg.Done()
				tae.Truncate()
				t.Log(tae.Catalog.SimplePPString(model.PPL1))
			})
		}
		wg.Add(1)
		_ = p.Submit(tryAppend(i))
		time.Sleep(time.Millisecond * 2)
	}
	wg.Wait()
	txn, _ := tae.GetRelation()
	assert.NoError(t, txn.Commit(context.Background()))
	tae.Truncate()
	txn, _ = tae.GetRelation()
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestGetColumnData(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(18, 13)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 39)
	bats := bat.Split(4)
	defer bat.Close()
	tae.CreateRelAndAppend(bats[0], true)
	txn, rel := tae.GetRelation()
	blk := testutil.GetOneObject(rel)
	var view *batch.BatchWithDeletes
	blk.Scan(ctx, &view, 0, []int{2}, engine.DefaultAllocator)
	assert.Equal(t, bats[0].Length(), view.Length())
	assert.NotZero(t, view.Vecs[0].Allocated())
	view.Close()
	view = nil

	blk.Scan(ctx, &view, 0, []int{2}, engine.DefaultAllocator)
	assert.Equal(t, bats[0].Length(), view.Length())
	assert.NotZero(t, view.Vecs[0].Allocated())
	assert.NoError(t, txn.Commit(context.Background()))
	view.Close()
	view = nil

	tae.CompactBlocks(false)
	txn, rel = tae.GetRelation()
	blk = testutil.GetOneObject(rel)
	blk.Scan(ctx, &view, 0, []int{2}, engine.DefaultAllocator)
	assert.Equal(t, bats[0].Length(), view.Length())
	assert.NotZero(t, view.Vecs[0].Allocated())
	view.Close()
	view = nil

	blk.Scan(ctx, &view, 0, []int{2}, engine.DefaultAllocator)
	assert.Equal(t, bats[0].Length(), view.Length())
	assert.NotZero(t, view.Vecs[0].Allocated())
	assert.NoError(t, txn.Commit(context.Background()))
	view.Close()
	view = nil

	txn, rel = tae.GetRelation()
	err := rel.Append(context.Background(), bats[1])
	assert.NoError(t, err)
	blk = testutil.GetOneObject(rel)
	blk.Scan(ctx, &view, 0, []int{2}, engine.DefaultAllocator)
	assert.NoError(t, err)
	assert.True(t, view.Vecs[0].Equal(bats[1].Vecs[2]))
	assert.NotZero(t, view.Vecs[0].Allocated())
	view.Close()
	view = nil
	blk.Scan(ctx, &view, 0, []int{2}, engine.DefaultAllocator)
	assert.NoError(t, err)
	assert.True(t, view.Vecs[0].Equal(bats[1].Vecs[2]))
	assert.NotZero(t, view.Vecs[0].Allocated())
	view.Close()
	view = nil

	assert.NoError(t, txn.Commit(context.Background()))
}

func TestCompactBlk1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	bats := bat.Split(5)
	defer bat.Close()

	tae.CreateRelAndAppend(bats[2], true)

	txn, rel := tae.GetRelation()
	_ = rel.Append(context.Background(), bats[1])
	assert.Nil(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[3])
	assert.Nil(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[4])
	assert.Nil(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[0])
	assert.Nil(t, txn.Commit(context.Background()))

	{
		v := testutil.GetSingleSortKeyValue(bat, schema, 1)
		t.Logf("v is %v**********", v)
		filter := handle.NewEQFilter(v)
		txn2, rel := tae.GetRelation()
		t.Log("********before delete******************")
		testutil.CheckAllColRowsByScan(t, rel, 5, true)
		_ = rel.DeleteByFilter(context.Background(), filter)
		assert.Nil(t, txn2.Commit(context.Background()))
	}

	_, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 4, true)

	{
		t.Log("************compact************")
		txn, rel = tae.GetRelation()
		blk := testutil.GetOneObject(rel)
		meta := blk.GetMeta().(*catalog.ObjectEntry)
		task, err := jobs.NewFlushTableTailTask(nil, txn, []*catalog.ObjectEntry{meta}, nil, tae.DB.Runtime)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)

		{
			v := testutil.GetSingleSortKeyValue(bat, schema, 2)
			t.Logf("v is %v**********", v)
			filter := handle.NewEQFilter(v)
			txn2, rel := tae.GetRelation()
			t.Log("********before delete******************")
			testutil.CheckAllColRowsByScan(t, rel, 4, true)
			_ = rel.DeleteByFilter(context.Background(), filter)
			assert.Nil(t, txn2.Commit(context.Background()))
		}

		err = txn.Commit(context.Background())
		assert.NoError(t, err)
	}

	_, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 3, true)

	tae.Restart(ctx)
	_, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 3, true)
}

func TestCompactBlk2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	bats := bat.Split(5)
	defer bat.Close()

	tae.CreateRelAndAppend(bats[2], true)

	txn, rel := tae.GetRelation()
	_ = rel.Append(context.Background(), bats[1])
	assert.Nil(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[3])
	assert.Nil(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[4])
	assert.Nil(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[0])
	assert.Nil(t, txn.Commit(context.Background()))

	v := testutil.GetSingleSortKeyValue(bat, schema, 1)
	filter := handle.NewEQFilter(v)
	txn2, rel1 := tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel1, 5, true)
	_ = rel1.DeleteByFilter(context.Background(), filter)
	assert.Nil(t, txn2.Commit(context.Background()))
	txn3, rel1 := tae.GetRelation()

	txn4, rel2 := tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel2, 4, true)

	txn, rel = tae.GetRelation()
	blk := testutil.GetOneObject(rel)
	meta := blk.GetMeta().(*catalog.ObjectEntry)
	task, err := jobs.NewFlushTableTailTask(nil, txn, []*catalog.ObjectEntry{meta}, nil, tae.DB.Runtime)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	err = txn.Commit(context.Background())
	assert.NoError(t, err)

	v = testutil.GetSingleSortKeyValue(bat, schema, 2)
	filter = handle.NewEQFilter(v)
	txn2, rel3 := tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel3, 4, true)
	_ = rel3.DeleteByFilter(context.Background(), filter)
	assert.Nil(t, txn2.Commit(context.Background()))

	v = testutil.GetSingleSortKeyValue(bat, schema, 4)
	filter = handle.NewEQFilter(v)
	txn2, rel4 := tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel4, 3, true)
	_ = rel4.DeleteByFilter(context.Background(), filter)
	assert.Nil(t, txn2.Commit(context.Background()))

	testutil.CheckAllColRowsByScan(t, rel1, 4, true)
	assert.Nil(t, txn3.Commit(context.Background()))
	testutil.CheckAllColRowsByScan(t, rel2, 4, true)
	assert.Nil(t, txn4.Commit(context.Background()))

	_, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 2, true)

	v = testutil.GetSingleSortKeyValue(bat, schema, 2)
	filter = handle.NewEQFilter(v)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.NotNil(t, err)

	v = testutil.GetSingleSortKeyValue(bat, schema, 4)
	filter = handle.NewEQFilter(v)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.NotNil(t, err)

	tae.Restart(ctx)
}

func TestCompactblk3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 3)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	v := testutil.GetSingleSortKeyValue(bat, schema, 1)
	filter := handle.NewEQFilter(v)
	txn2, rel1 := tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel1, 3, true)
	_ = rel1.DeleteByFilter(context.Background(), filter)
	assert.Nil(t, txn2.Commit(context.Background()))

	_, rel2 := tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel2, 2, true)

	txn, rel := tae.GetRelation()
	blk := testutil.GetOneObject(rel)
	meta := blk.GetMeta().(*catalog.ObjectEntry)
	task, err := jobs.NewFlushTableTailTask(nil, txn, []*catalog.ObjectEntry{meta}, nil, tae.DB.Runtime)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	err = txn.Commit(context.Background())
	assert.NoError(t, err)

	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	processor := &catalog.LoopProcessor{}
	processor.ObjectFn = func(be *catalog.ObjectEntry) error {
		if be.GetTable().GetDB().IsSystemDB() {
			return nil
		}
		tblEntry := be.GetTable()
		for j := 0; j < be.BlockCnt(); j++ {
			var view *batch.BatchWithDeletes
			blkID := objectio.NewBlockidWithObjectID(be.ID(), uint16(j))
			err := tables.HybridScanByBlock(ctx, tblEntry, txn, &view, schema, []int{0}, &blkID, engine.DefaultAllocator)
			assert.NoError(t, err)
			view.Compact()
			assert.Equal(t, 2, view.Length())
			view.Close()
		}
		return nil
	}
	err = tae.Catalog.RecurLoop(processor)
	assert.NoError(t, err)
}

func TestImmutableIndexInAblk(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	bats := bat.Split(5)
	defer bat.Close()

	tae.CreateRelAndAppend(bats[2], true)
	txn, rel := tae.GetRelation()
	_ = rel.Append(context.Background(), bats[1])
	assert.Nil(t, txn.Commit(context.Background()))
	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[3])
	assert.Nil(t, txn.Commit(context.Background()))
	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[4])
	assert.Nil(t, txn.Commit(context.Background()))
	txn, rel = tae.GetRelation()
	_ = rel.Append(context.Background(), bats[0])
	assert.Nil(t, txn.Commit(context.Background()))

	v := testutil.GetSingleSortKeyValue(bat, schema, 1)
	filter := handle.NewEQFilter(v)
	txn2, rel := tae.GetRelation()
	_ = rel.DeleteByFilter(context.Background(), filter)
	assert.Nil(t, txn2.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	blk := testutil.GetOneObject(rel)
	meta := blk.GetMeta().(*catalog.ObjectEntry)
	task, err := jobs.NewFlushTableTailTask(nil, txn, []*catalog.ObjectEntry{meta}, nil, tae.DB.Runtime)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	err = txn.Commit(context.Background())
	assert.NoError(t, err)

	txn, rel = tae.GetRelation()
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)
	v = testutil.GetSingleSortKeyValue(bat, schema, 2)
	filter = handle.NewEQFilter(v)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)

	rowIDs := vector.NewVec(types.T_Rowid.ToType(), engine.DefaultAllocator)
	for i := 0; i < bat.Length(); i++ {
		rowIDs.MustAppendValue(nil, true)
	}
	err = meta.GetObjectData().GetDuplicatedRows(
		context.Background(), txn, bat.Vecs[1], nil, types.TS{}, types.MaxTs(), rowIDs, engine.DefaultAllocator,
	)
	assert.NoError(t, err)
	nulls := rowIDs.NullCount()
	tombstone := testutil.GetOneTombstoneMeta(rel)
	err = tombstone.GetObjectData().Contains(context.Background(), txn, rowIDs, nil, engine.DebugAllocator)
	assert.NoError(t, err)
	// the one deleted row is in the tombstone
	assert.Equal(t, nulls+1, rowIDs.NullCount())
	duplicate := false
	require.NoError(t, vector.ForeachFixed(rowIDs, nil, func(_ types.Rowid, isNull bool, _ int) error {
		if !isNull {
			duplicate = true
		}
		return nil
	}))

	assert.True(t, duplicate)
}

func TestDelete3(t *testing.T) {
	// t.Skip(any("This case crashes occasionally, is being fixed, skip it for now"))
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	// this task won't affect logic of TestAppend2, it just prints logs about dirty count
	forest := logtail.NewDirtyCollector(tae.LogtailMgr, opts.Clock, tae.Catalog, new(catalog.LoopProcessor))
	hb := ops.NewHeartBeaterWithFunc(5*time.Millisecond, func() {
		forest.Run(0)
		t.Log(forest.String())
	}, nil)
	hb.Start()
	defer hb.Stop()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	// rows := int(schema.Extra.BlockMaxRows * 1)
	rows := int(schema.Extra.BlockMaxRows*3) + 1
	bat := testutils.MockSchemaBatch(schema, rows)

	tae.CreateRelAndAppend(bat, true)
	tae.CheckRowsByScan(rows, false)
	deleted := false
	for i := 0; i < 10; i++ {
		if deleted {
			tae.CheckRowsByScan(0, true)
			tae.DoAppend(bat)
			deleted = false
			tae.CheckRowsByScan(rows, true)
		} else {
			tae.CheckRowsByScan(rows, true)
			err := tae.DeleteAll(true)
			if err == nil {
				deleted = true
				tae.CheckRowsByScan(0, true)
				// assert.Zero(t, tae.getRows())
			} else {
				tae.CheckRowsByScan(rows, true)
				// assert.Equal(t, tae.getRows(), rows)
			}
		}
	}
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
}

type flushPrepareBarrier struct {
	reached chan struct{}
	release chan struct{}
}

func (entry *flushPrepareBarrier) PrepareCommit() error {
	close(entry.reached)
	<-entry.release
	return nil
}

func (*flushPrepareBarrier) PrepareRollback() error { return nil }
func (*flushPrepareBarrier) ApplyCommit(string) error {
	return nil
}
func (*flushPrepareBarrier) ApplyRollback() error { return nil }
func (*flushPrepareBarrier) MakeCommand(uint32) (txnif.TxnCmd, error) {
	return txnbase.NewTxnStateCmd(
		"flush-prepare-barrier",
		txnif.TxnStateCommitted,
		types.TS{},
	), nil
}

type txnEntryLogger interface {
	LogTxnEntry(txnif.TxnEntry, []*model.ID, []*model.ID) error
}

type rejectingWriteFileService struct {
	fileservice.FileService
	err    error
	writes atomic.Int64
}

func (fs *rejectingWriteFileService) Write(
	context.Context,
	fileservice.IOVector,
) error {
	fs.writes.Add(1)
	return fs.err
}

func newFlushTransferScenario(
	t *testing.T, ctx context.Context, beforeFlush txnif.TxnEntry,
) (*testutil.TestEngine, txnif.AsyncTxn, map[types.Objectid]struct{}) {
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	t.Cleanup(func() { require.NoError(t, tae.Close()) })

	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 31)
	tae.CreateRelAndAppend(bat, true)
	bat.Close()

	flushTxn, flushRel := tae.GetRelation()
	var metas []*catalog.ObjectEntry
	it := flushRel.MakeObjectIt(false)
	for it.Next() {
		obj := it.GetObject()
		metas = append(metas, obj.GetMeta().(*catalog.ObjectEntry))
		require.NoError(t, obj.Close())
	}
	require.NoError(t, it.Close())
	if beforeFlush != nil {
		logger, ok := flushRel.(txnEntryLogger)
		require.True(t, ok)
		require.NoError(t, logger.LogTxnEntry(beforeFlush, nil, nil))
	}
	task, err := jobs.NewFlushTableTailTask(nil, flushTxn, metas, nil, tae.Runtime)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))

	require.NoError(t, tae.DeleteAll(true))
	beforeTxn, relBeforeTransfer := tae.GetRelation()
	oldTombstoneIDs := make(map[types.Objectid]struct{})
	tombstoneIt := relBeforeTransfer.MakeObjectIt(true)
	for tombstoneIt.Next() {
		obj := tombstoneIt.GetObject()
		meta := obj.GetMeta().(*catalog.ObjectEntry)
		oldTombstoneIDs[*meta.ID()] = struct{}{}
		require.NoError(t, obj.Close())
	}
	require.NoError(t, tombstoneIt.Close())
	require.NoError(t, beforeTxn.Commit(ctx))
	return tae, flushTxn, oldTombstoneIDs
}

func collectNewTombstones(
	t *testing.T,
	ctx context.Context,
	tae *testutil.TestEngine,
	oldTombstoneIDs map[types.Objectid]struct{},
) []*catalog.ObjectEntry {
	afterTxn, relAfterTransfer := tae.GetRelation()
	var newTombstones []*catalog.ObjectEntry
	tombstoneIt := relAfterTransfer.MakeObjectIt(true)
	for tombstoneIt.Next() {
		obj := tombstoneIt.GetObject()
		meta := obj.GetMeta().(*catalog.ObjectEntry)
		if _, existed := oldTombstoneIDs[*meta.ID()]; !existed {
			newTombstones = append(newTombstones, meta)
		}
		require.NoError(t, obj.Close())
	}
	require.NoError(t, tombstoneIt.Close())
	require.NoError(t, afterTxn.Commit(ctx))
	sort.Slice(newTombstones, func(i, j int) bool {
		left, right := newTombstones[i].GetCreatedAt(), newTombstones[j].GetCreatedAt()
		return left.LT(&right)
	})
	return newTombstones
}

func checkRowsAtSnapshot(
	t *testing.T,
	ctx context.Context,
	tae *testutil.TestEngine,
	snapshotTS types.TS,
	rows int,
) {
	snapshotTxn, err := tae.StartTxnWithStartTSAndSnapshotTS(nil, snapshotTS)
	require.NoError(t, err)
	snapshotTxn.BindAccessInfo(0, 0, 0)
	snapshotRel := tae.GetRelationWithTxn(snapshotTxn)
	testutil.CheckAllColRowsByScan(t, snapshotRel, rows, true)
	require.NoError(t, snapshotTxn.Commit(ctx))
}

func TestFlushTransferTombstonesVisibleAtParentCommit(t *testing.T) {
	ctx := context.Background()
	tae, flushTxn, oldTombstoneIDs := newFlushTransferScenario(t, ctx, nil)

	require.NoError(t, flushTxn.Commit(ctx))
	newTombstones := collectNewTombstones(t, ctx, tae, oldTombstoneIDs)
	require.GreaterOrEqual(t, len(newTombstones), 2)

	// The rewritten data and every transferred delete form one visibility
	// unit. Check every timestamp where that result could change, rather than
	// relying only on the latest snapshot.
	flushCommitTS := flushTxn.GetCommitTS()
	snapshotTSs := make([]types.TS, 0, 2+len(newTombstones)+1)
	snapshotTSs = append(snapshotTSs, flushCommitTS.Prev(), flushCommitTS)
	for _, tombstone := range newTombstones {
		createdAt := tombstone.GetCreatedAt()
		require.False(t, flushCommitTS.LT(&createdAt))
		snapshotTSs = append(snapshotTSs, createdAt)
	}
	lastCreatedAt := newTombstones[len(newTombstones)-1].GetCreatedAt()
	snapshotTSs = append(snapshotTSs, lastCreatedAt.Next())
	checked := make(map[types.TS]struct{}, len(snapshotTSs))
	for _, snapshotTS := range snapshotTSs {
		if _, ok := checked[snapshotTS]; ok {
			continue
		}
		checked[snapshotTS] = struct{}{}
		checkRowsAtSnapshot(t, ctx, tae, snapshotTS, 0)
	}

	tae.Restart(ctx)
	tae.CheckRowsByScan(0, true)
}

func TestFlushTransferTombstonesVisibleToSnapshotStartedWhilePreparing(t *testing.T) {
	ctx := context.Background()
	barrier := &flushPrepareBarrier{
		reached: make(chan struct{}),
		release: make(chan struct{}),
	}
	tae, flushTxn, _ := newFlushTransferScenario(t, ctx, barrier)

	commitDone := make(chan error, 1)
	go func() {
		defer close(commitDone)
		commitDone <- flushTxn.Commit(ctx)
	}()
	releaseParent := sync.OnceFunc(func() {
		close(barrier.release)
	})
	t.Cleanup(func() {
		releaseParent()
		select {
		case <-commitDone:
		case <-time.After(5 * time.Second):
			t.Error("flush transaction did not exit after releasing PrepareCommit")
		}
	})
	select {
	case <-barrier.reached:
	case <-time.After(5 * time.Second):
		t.Fatal("flush transaction did not reach PrepareCommit")
	}

	parentPrepareTS := flushTxn.GetPrepareTS()
	readerSnapshotTS := tae.TxnMgr.Now()
	require.Truef(
		t,
		parentPrepareTS.LT(&readerSnapshotTS),
		"reader snapshot %s must cross parent prepare timestamp %s",
		readerSnapshotTS.ToString(),
		parentPrepareTS.ToString(),
	)
	// Fix a reader snapshot beyond the parent visibility boundary while the
	// barrier still guarantees that no late transfer object has been created.
	snapshotTxn, err := tae.StartTxnWithStartTSAndSnapshotTS(nil, readerSnapshotTS)
	require.NoError(t, err)
	snapshotTxn.BindAccessInfo(0, 0, 0)
	snapshotRel := tae.GetRelationWithTxn(snapshotTxn)
	releaseParent()
	require.NoError(t, <-commitDone)
	testutil.CheckAllColRowsByScan(t, snapshotRel, 0, true)
	require.NoError(t, snapshotTxn.Commit(ctx))
}

func TestFlushTransferTombstonesRollback(t *testing.T) {
	ctx := context.Background()
	tae, flushTxn, oldTombstoneIDs := newFlushTransferScenario(t, ctx, nil)

	injectedErr := errors.New("rollback after late tombstone transfer")
	flushTxn.SetPrepareCommitFn(func(txn txnif.AsyncTxn) error {
		if err := txn.GetStore().PrepareCommit(); err != nil {
			return err
		}
		return injectedErr
	})
	require.ErrorIs(t, flushTxn.Commit(ctx), injectedErr)

	// The catalog may retain empty committed aobj shells, but transferred rows
	// owned by the rolled-back parent must never become visible.
	newTombstones := collectNewTombstones(t, ctx, tae, oldTombstoneIDs)
	require.NotEmpty(t, newTombstones)
	tae.CheckRowsByScan(0, true)
	tae.Restart(ctx)
	tae.CheckRowsByScan(0, true)
}

func TestTombstoneMergeKeepsTargetDroppedAfterSnapshot(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	rows := testutils.MockSchemaBatch(schema, 10)
	defer rows.Close()
	tae.CreateRelAndAppend(rows, true)

	deleteTxn, deleteRel := tae.GetRelation()
	key := rows.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	targetID, targetRow, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(key))
	require.NoError(t, err)
	require.NoError(t, deleteRel.RangeDelete(
		targetID, targetRow, targetRow, handle.DT_Normal,
	))
	require.NoError(t, deleteTxn.Commit(ctx))

	flushTxn, flushRel := tae.GetRelation()
	tombstoneMetas := testutil.GetAllAppendableMetas(flushRel, true)
	require.NotEmpty(t, tombstoneMetas)
	flushTask, err := jobs.NewFlushTableTailTask(
		nil, flushTxn, nil, tombstoneMetas, tae.Runtime,
	)
	require.NoError(t, err)
	require.NoError(t, flushTask.OnExec(ctx))
	require.NoError(t, flushTxn.Commit(ctx))

	mergeTxn, mergeRel := tae.GetRelation()
	var persistedTombstones []*catalog.ObjectEntry
	it := mergeRel.MakeObjectIt(true)
	for it.Next() {
		meta := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !meta.IsAppendable() {
			persistedTombstones = append(persistedTombstones, meta)
		}
	}
	require.NoError(t, it.Close())
	require.NotEmpty(t, persistedTombstones)

	// The merge snapshot predates this object drop. Pruning against the latest
	// catalog state would make the compaction erase a tombstone that belongs to
	// the concurrent data-object generation.
	dropTxn, dropRel := tae.GetRelation()
	require.NoError(t, dropRel.SoftDeleteObject(targetID.ObjectID(), false))
	require.NoError(t, dropTxn.Commit(ctx))
	mergeStartTS, dropCommitTS := mergeTxn.GetStartTS(), dropTxn.GetCommitTS()
	require.True(t, mergeStartTS.LT(&dropCommitTS))

	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, persistedTombstones, tae.Runtime, 0, true,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))
	require.Len(t, mergeTask.GetCommitEntry().CreatedObjs, 1)
	created := objectio.ObjectStats(mergeTask.GetCommitEntry().CreatedObjs[0])
	require.Equal(t, uint32(1), created.Rows())
	require.NoError(t, mergeTxn.Commit(ctx))

	// The next merge starts after the target drop, so it must reclaim the now
	// obsolete tombstone instead of retaining it indefinitely.
	pruneTxn, pruneRel := tae.GetRelation()
	persistedTombstones = persistedTombstones[:0]
	it = pruneRel.MakeObjectIt(true)
	for it.Next() {
		meta := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !meta.IsAppendable() {
			persistedTombstones = append(persistedTombstones, meta)
		}
	}
	require.NoError(t, it.Close())
	require.NotEmpty(t, persistedTombstones)
	pruneTask, err := jobs.NewMergeObjectsTask(
		nil, pruneTxn, persistedTombstones, tae.Runtime, 0, true,
	)
	require.NoError(t, err)
	require.NoError(t, pruneTask.OnExec(ctx))
	require.Empty(t, pruneTask.GetCommitEntry().CreatedObjs)
	require.NoError(t, pruneTxn.Commit(ctx))
}

func TestTransferredTombstonesSyncFailureRollsBack(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 100
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	deleteTxn, deleteRel := tae.GetRelation()
	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	filter := handle.NewEQFilter(pk)
	id, offset, err := deleteRel.GetByFilter(ctx, filter)
	require.NoError(t, err)
	rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(
		*id.ObjectID(), id.BlockID.Sequence(), offset,
	)
	stats := func() objectio.ObjectStats {
		pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
		defer vector.ReleaseVector(pkVec)
		pkVec.MustAppendValue(pk, false)
		rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
		defer vector.ReleaseVector(rowIDVec)
		rowIDVec.MustAppendValue(rowID, false)
		stats, writeErr := testutil.MockCNDeleteInS3(
			tae.Runtime.Fs, rowIDVec, pkVec, schema, deleteTxn,
		)
		require.NoError(t, writeErr)
		require.False(t, stats.IsZero())
		return stats
	}()
	require.Zero(t, engine.DebugAllocator.CurrNB())

	// Moving the data object after the delete transaction has materialized a
	// persisted tombstone forces TransferDeletes to rewrite that tombstone to
	// the new object generation during commit.
	tae.MergeBlocks(true)
	ok, err := deleteRel.AddPersistedTombstoneFile(id, stats)
	require.NoError(t, err)
	require.True(t, ok)

	baseFS := tae.Runtime.Fs
	filesBeforeCommit := snapshotObjectFiles(t, baseFS)
	injectedErr := moerr.NewFileNotFoundNoCtx("injected transferred tombstone object")
	rejectingFS := &rejectingWriteFileService{
		FileService: baseFS,
		err:         injectedErr,
	}

	// Reads of the persisted source tombstones still use the real file
	// service. Reject only the rewritten tombstone object's Sync write so the
	// test crosses the real remap and sink lifecycle before failing.
	func() {
		tae.Runtime.Fs = rejectingFS
		defer func() { tae.Runtime.Fs = baseFS }()
		err = deleteTxn.Commit(ctx)
	}()

	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound),
		"cleanup must preserve the object-store error class")
	require.Positive(t, rejectingFS.writes.Load(),
		"the test must reach the transferred tombstone object write")
	require.Equal(t, filesBeforeCommit, snapshotObjectFiles(t, baseFS),
		"a failed Sync must not leave an unreachable object")
	requireNoUnpublishedCleanupMarkers(t, tae.Runtime.LocalFs)
	require.Empty(t, collectNewTombstones(t, ctx, tae, nil),
		"failed transferred tombstones must not enter the transaction workspace")
	tae.CheckRowsByScan(rows, true)

	// Restart closes the catalog/replay boundary. Retrying the same persisted
	// delete afterwards verifies that rollback did not leave stale dedup,
	// object, or tombstone state behind.
	tae.Restart(ctx)
	tae.CheckRowsByScan(rows, true)
	ok, err = tae.TryDeleteByDeltaloc([]any{pk})
	require.NoError(t, err)
	require.True(t, ok)
	tae.CheckRowsByScan(rows-1, true)
}

func TestTransferredTombstonesPublishedBeforeConflictRollBack(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	base := testutils.MockBatchWithOffset(schema.Types(), 100, 0)
	defer base.Close()
	candidate := testutils.MockBatchWithOffset(schema.Types(), 1, 100)
	defer candidate.Close()
	tae.CreateRelAndAppend(base, true)
	tae.CompactBlocks(true)

	// This transaction must transfer a persisted tombstone after the source
	// object is merged. Its appended row is made duplicate by a later commit,
	// so the transfer publishes first and incremental dedup then aborts it.
	txn, rel := tae.GetRelation()
	txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	require.NoError(t, rel.Append(ctx, candidate))

	pk := base.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	id, offset, err := rel.GetByFilter(ctx, handle.NewEQFilter(pk))
	require.NoError(t, err)
	rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(
		*id.ObjectID(), id.BlockID.Sequence(), offset,
	)
	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	pkVec.MustAppendValue(pk, false)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	rowIDVec.MustAppendValue(rowID, false)
	stats, err := testutil.MockCNDeleteInS3(tae.Runtime.Fs, rowIDVec, pkVec, schema, txn)
	require.NoError(t, err)
	vector.ReleaseVector(pkVec)
	vector.ReleaseVector(rowIDVec)
	require.False(t, stats.IsZero())

	tae.MergeBlocks(true)
	ok, err := rel.AddPersistedTombstoneFile(id, stats)
	require.NoError(t, err)
	require.True(t, ok)
	tae.DoAppend(candidate)
	filesBeforeFailedCommit := snapshotObjectFiles(t, tae.Runtime.Fs)

	err = txn.Commit(ctx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), err)
	require.Equal(t, filesBeforeFailedCommit, snapshotObjectFiles(t, tae.Runtime.Fs),
		"rollback must remove the transferred TN tombstone object")
	requireNoUnpublishedCleanupMarkers(t, tae.Runtime.LocalFs)
	require.Zero(t, engine.DebugAllocator.CurrNB())
	tae.CheckRowsByScan(101, true)

	tae.Restart(ctx)
	tae.CheckRowsByScan(101, true)
}

func TestV9FlushPreservesRowIDAcrossAbortHole(t *testing.T) {
	ctx := context.Background()
	serviceRuntime := runtime.ServiceRuntime("")
	originalVersion, hadVersion := serviceRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
	serviceRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion9)
	defer func() {
		if hadVersion {
			serviceRuntime.SetGlobalVariables(runtime.MOProtocolVersion, originalVersion)
		} else {
			serviceRuntime.CompareAndDeleteGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion9)
		}
	}()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	rows := testutils.MockSchemaBatch(schema, 4)
	defer rows.Close()
	first := rows.CloneWindow(0, 1, engine.DefaultAllocator)
	defer first.Close()
	aborted := rows.CloneWindow(1, 1, engine.DefaultAllocator)
	defer aborted.Close()
	tail := rows.CloneWindow(2, 2, engine.DefaultAllocator)
	defer tail.Close()

	tae.CreateRelAndAppend(first, true)
	abortTxn, abortRel := tae.GetRelation()
	require.NoError(t, abortRel.Append(ctx, aborted))
	// Drive the append through the same prepare/apply boundary used before WAL
	// publication, then roll it back to leave a physical MVCC-owned hole.
	require.NoError(t, abortTxn.PrePrepare(ctx))
	require.NoError(t, abortTxn.PreApplyCommit())
	require.NoError(t, abortTxn.Rollback(ctx))

	// Insert a terminal reservation with no prepare timestamp. Unlike the
	// rollback above, the range collector omits this slot entirely. The
	// following ordinary append still uses the next physical offset.
	gapTxn, gapRel := tae.GetRelation()
	metas := testutil.GetAllAppendableMetas(gapRel, false)
	require.Len(t, metas, 1)
	gap := updates.NewAppendNode(nil, 2, 3, false, nil)
	gap.Start, gap.End, gap.Aborted = abortTxn.GetStartTS(), abortTxn.GetCommitTS(), true
	require.NoError(t, metas[0].GetObjectData().OnReplayAppend(gap))
	require.NoError(t, gapTxn.Rollback(ctx))
	tae.DoAppend(tail)

	deleteTxn, deleteRel := tae.GetRelation()
	sortKeyIdx := schema.GetSingleSortKeyIdx()
	key := tail.Vecs[sortKeyIdx].GetValue(0)
	id, offset, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(key))
	require.NoError(t, err)
	require.Equal(t, uint32(3), offset, "both holes must retain their physical slots")
	oldBlockID := id.BlockID
	require.NoError(t, deleteRel.RangeDelete(id, offset, offset, handle.DT_Normal))
	require.NoError(t, deleteTxn.Commit(ctx))
	deleteTS := deleteTxn.GetCommitTS()
	snapshotTxn, err := tae.StartTxnWithStartTSAndSnapshotTS(nil, deleteTS)
	require.NoError(t, err)
	snapshotTxn.BindAccessInfo(0, 0, 0)
	snapshotRel := tae.GetRelationWithTxn(snapshotTxn)

	flushTxn, flushRel := tae.GetRelation()
	dataMetas := testutil.GetAllAppendableMetas(flushRel, false)
	tombstoneMetas := testutil.GetAllAppendableMetas(flushRel, true)
	require.NotEmpty(t, dataMetas)
	task, err := jobs.NewFlushTableTailTask(
		nil, flushTxn, dataMetas, tombstoneMetas, tae.Runtime,
	)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))
	require.NoError(t, flushTxn.Commit(ctx))

	// The historical snapshot is held open while the aobject location is
	// replaced, so it cannot use tombstones transferred by the later flush.
	// Its tombstone targets physical offset 3 and the surviving value is still
	// at offset 4 in both point-read paths.
	for _, skipDeleteCheck := range []bool{false, true} {
		value, isNull, err := snapshotRel.GetValue(id, 4, uint16(sortKeyIdx), skipDeleteCheck)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, rows.Vecs[sortKeyIdx].GetValue(3), value)
	}
	var view *batch.BatchWithDeletes
	err = tables.HybridScanByBlock(
		ctx,
		snapshotRel.GetMeta().(*catalog.TableEntry),
		snapshotTxn,
		&view,
		schema,
		[]int{sortKeyIdx},
		&oldBlockID,
		engine.DefaultAllocator,
	)
	require.NoError(t, err)
	require.NotNil(t, view)
	defer view.Close()
	view.Compact()
	require.Equal(t, 2, view.Length())
	require.Equal(t, rows.Vecs[sortKeyIdx].GetValue(0), view.Vecs[0].GetValue(0))
	require.Equal(t, rows.Vecs[sortKeyIdx].GetValue(3), view.Vecs[0].GetValue(1))
	require.NoError(t, snapshotTxn.Commit(ctx))
}

func TestV9PersistedTombstoneContainsSkipsRollback(t *testing.T) {
	ctx := context.Background()
	serviceRuntime := runtime.ServiceRuntime("")
	originalVersion, hadVersion := serviceRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
	serviceRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion9)
	defer func() {
		if hadVersion {
			serviceRuntime.SetGlobalVariables(runtime.MOProtocolVersion, originalVersion)
		} else {
			serviceRuntime.CompareAndDeleteGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion9)
		}
	}()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	rows := testutils.MockSchemaBatch(schema, 2)
	defer rows.Close()
	tae.CreateRelAndAppend(rows, true)

	abortTxn, abortRel := tae.GetRelation()
	key := rows.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	id, offset, err := abortRel.GetByFilter(ctx, handle.NewEQFilter(key))
	require.NoError(t, err)
	target := objectio.NewRowid(&id.BlockID, offset)
	require.NoError(t, abortRel.RangeDelete(id, offset, offset, handle.DT_Normal))
	require.NoError(t, abortTxn.PrePrepare(ctx))
	require.NoError(t, abortTxn.PreApplyCommit())
	require.NoError(t, abortTxn.Rollback(ctx))

	deleteTxn, deleteRel := tae.GetRelation()
	committedKey := rows.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	committedID, committedOffset, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(committedKey))
	require.NoError(t, err)
	require.NoError(t, deleteRel.RangeDelete(committedID, committedOffset, committedOffset, handle.DT_Normal))
	require.NoError(t, deleteTxn.Commit(ctx))

	flushTxn, flushRel := tae.GetRelation()
	tombstones := testutil.GetAllAppendableMetas(flushRel, true)
	require.NotEmpty(t, tombstones)
	task, err := jobs.NewFlushTableTailTask(nil, flushTxn, nil, tombstones, tae.Runtime)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))
	require.NoError(t, flushTxn.Commit(ctx))

	readTxn, readRel := tae.GetRelation()
	var persisted *catalog.ObjectEntry
	it := readRel.MakeObjectIt(true)
	for it.Next() {
		candidate := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !candidate.IsAppendable() && !candidate.HasDropCommitted() {
			persisted = candidate
			break
		}
	}
	it.Close()
	require.NotNil(t, persisted)

	rowIDs := vector.NewVec(types.T_Rowid.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(rowIDs)
	rowIDs.MustAppendValue(target, false)
	require.NoError(t, persisted.GetObjectData().Contains(ctx, readTxn, rowIDs, nil, engine.DebugAllocator))
	require.False(t, rowIDs.IsNull(0), "a rolled-back v9 tombstone must not hide its data row")
	require.NoError(t, readTxn.Commit(ctx))
}

func TestIncrementalDedupIgnoresOldRowsInTNRewrite(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*3)+1)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	// The rows predate insertTxn, but a later TN flush gives their physical
	// object a new CreatedAt timestamp. Row commit timestamps, rather than the
	// rewrite timestamp, must keep them outside the incremental window.
	insertTxn, insertRel := tae.GetRelation()
	insertTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	require.NoError(t, insertRel.Append(ctx, bat))

	flushTxn, flushRel := tae.GetRelation()
	var metas []*catalog.ObjectEntry
	it := flushRel.MakeObjectIt(false)
	for it.Next() {
		metas = append(metas, it.GetObject().GetMeta().(*catalog.ObjectEntry))
	}
	it.Close()
	task, err := jobs.NewFlushTableTailTask(nil, flushTxn, metas, nil, tae.Runtime)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))
	rewritten := task.GetCreatedObjects().GetMeta().(*catalog.ObjectEntry)
	require.Greater(t, rewritten.BlkCnt(), uint32(1))
	require.False(t, rewritten.GetObjectStats().GetCNCreated())
	require.NoError(t, flushTxn.Commit(ctx))

	require.NoError(t, insertTxn.GetStore().Freeze(ctx))
	require.NoError(t, insertTxn.Rollback(ctx))
}

func TestIncrementalDedupChecksCNCreatedObject(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	testutil.CreateRelation(t, tae.DB, "db", schema, true)

	bat := testutils.MockSchemaBatch(schema, 31)
	defer bat.Close()

	objectID := objectio.NewObjectid()
	name := objectio.BuildObjectNameWithObjectID(&objectID)
	writer, err := ioutil.NewBlockWriterNew(tae.Runtime.Fs, name, 0, nil, false)
	require.NoError(t, err)
	writer.SetPrimaryKey(uint16(schema.GetSingleSortKeyIdx()))
	_, err = writer.WriteBatch(bat.AsBatch())
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats(objectio.WithCNCreated())
	require.True(t, stats.GetCNCreated())
	statsVec := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(statsVec)
	statsVec.MustAppendValue(stats[:], false)

	insertTxn, insertRel := tae.GetRelation()
	insertTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	require.NoError(t, insertRel.Append(ctx, bat))

	cnTxn, cnRel := tae.GetRelation()
	require.NoError(t, cnRel.AddDataFiles(ctx, statsVec))
	require.NoError(t, cnTxn.Commit(ctx))

	err = insertTxn.GetStore().Freeze(ctx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry), err)
	require.NoError(t, insertTxn.Rollback(ctx))
}

func TestStrictDedupIgnoresOldRowsInTNRewrite(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*3)+1)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	insertTxn, insertRel := tae.GetRelation()
	// Stage without the snapshot check so this test isolates the strict
	// pre-prepare window check.
	insertTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	require.NoError(t, insertRel.Append(ctx, bat))
	insertTxn.SetDedupType(txnif.DedupPolicy_CheckAll)

	flushTxn, flushRel := tae.GetRelation()
	var metas []*catalog.ObjectEntry
	it := flushRel.MakeObjectIt(false)
	for it.Next() {
		metas = append(metas, it.GetObject().GetMeta().(*catalog.ObjectEntry))
	}
	it.Close()
	task, err := jobs.NewFlushTableTailTask(nil, flushTxn, metas, nil, tae.Runtime)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))
	rewritten := task.GetCreatedObjects().GetMeta().(*catalog.ObjectEntry)
	require.Greater(t, rewritten.BlkCnt(), uint32(1))
	require.False(t, rewritten.GetObjectStats().GetCNCreated())
	require.NoError(t, flushTxn.Commit(ctx))

	require.NoError(t, insertTxn.PrePrepare(ctx))
	require.NoError(t, insertTxn.Rollback(ctx))
}

func TestDedupDetectsConcurrentRowAfterTNRewrite(t *testing.T) {
	for _, test := range []struct {
		name   string
		policy txnif.DedupPolicy
	}{
		{name: "strict", policy: txnif.DedupPolicy_CheckAll},
		{name: "incremental", policy: txnif.DedupPolicy_CheckIncremental},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()

			opts := config.WithLongScanAndCKPOpts(nil)
			tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
			defer tae.Close()

			schema := catalog.MockSchemaAll(3, 2)
			schema.Extra.BlockMaxRows = 10
			schema.Extra.ObjectMaxBlocks = 2
			tae.BindSchema(schema)
			bat := testutils.MockSchemaBatch(schema, 64)
			defer bat.Close()
			oldRows := bat.CloneWindow(0, 31, engine.DefaultAllocator)
			defer oldRows.Close()
			concurrentRow := bat.CloneWindow(63, 1, engine.DefaultAllocator)
			defer concurrentRow.Close()

			tae.CreateRelAndAppend(oldRows, true)

			insertTxn, insertRel := tae.GetRelation()
			insertTxn.SetDedupType(test.policy)
			require.NoError(t, insertRel.Append(ctx, concurrentRow))

			tae.DoAppend(concurrentRow)

			flushTxn, flushRel := tae.GetRelation()
			var metas []*catalog.ObjectEntry
			it := flushRel.MakeObjectIt(false)
			for it.Next() {
				metas = append(metas, it.GetObject().GetMeta().(*catalog.ObjectEntry))
			}
			it.Close()
			task, err := jobs.NewFlushTableTailTask(nil, flushTxn, metas, nil, tae.Runtime)
			require.NoError(t, err)
			require.NoError(t, task.OnExec(ctx))
			rewritten := task.GetCreatedObjects().GetMeta().(*catalog.ObjectEntry)
			require.Greater(t, rewritten.BlkCnt(), uint32(1))
			require.False(t, rewritten.GetObjectStats().GetCNCreated())
			require.NoError(t, flushTxn.Commit(ctx))

			err = insertTxn.PrePrepare(ctx)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), err)
			require.NoError(t, insertTxn.Rollback(ctx))
		})
	}
}

func TestDropCreated1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	txn, err := tae.StartTxn(nil)
	assert.Nil(t, err)
	_, err = txn.CreateDatabase("db", "", "")
	assert.Nil(t, err)
	db, err := txn.DropDatabase("db")
	assert.Nil(t, err)
	assert.Nil(t, txn.Commit(context.Background()))

	assert.Equal(t, txn.GetCommitTS(), db.GetMeta().(*catalog.DBEntry).GetCreatedAtLocked())
	assert.Equal(t, txn.GetCommitTS(), db.GetMeta().(*catalog.DBEntry).GetCreatedAtLocked())

	tae.Restart(ctx)
}

func TestDropCreated2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	schema := catalog.MockSchemaAll(1, -1)
	defer tae.Close()

	txn, err := tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err := testutil.CreateDatabase2(ctx, txn, "db")
	assert.Nil(t, err)
	rel, err := testutil.CreateRelation2(ctx, txn, db, schema)
	assert.Nil(t, err)
	err = testutil.DropRelation2(ctx, txn, db, schema.Name)
	assert.Nil(t, err)
	assert.Nil(t, txn.Commit(context.Background()))

	assert.Equal(t, txn.GetCommitTS(), rel.GetMeta().(*catalog.TableEntry).GetCreatedAtLocked())
	assert.Equal(t, txn.GetCommitTS(), rel.GetMeta().(*catalog.TableEntry).GetCreatedAtLocked())

	tae.Restart(ctx)
}

func TestDropCreated3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	txn, err := tae.StartTxn(nil)
	assert.Nil(t, err)
	_, err = testutil.CreateDatabase2(ctx, txn, "db")
	assert.Nil(t, err)
	err = testutil.DropDatabase2(ctx, txn, "db")
	assert.Nil(t, err)
	assert.Nil(t, txn.Commit(context.Background()))

	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemDBSchema, false)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemTableSchema, false)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemColumnSchema, false)
	ts := tae.TxnMgr.Now()
	err = tae.BGCheckpointRunner.ForceICKP(ctx, &ts)
	assert.Nil(t, err)

	tae.Restart(ctx)
}

func TestRollbackCreateTable(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	schema := catalog.MockSchemaAll(1, -1)
	defer tae.Close()

	txn, _ := tae.StartTxn(nil)
	db, _ := txn.CreateDatabase("db", "sql", "")
	db.CreateRelationWithID(schema.Clone(), uint64(27200))
	txn.Commit(ctx)

	for i := 0; i < 10; i += 2 {
		tae.Catalog.GCByTS(ctx, tae.TxnMgr.Now())
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("db")
		db.DropRelationByID(uint64(i + 27200))
		db.CreateRelationWithID(schema.Clone(), uint64(i+27200+1))
		txn.Commit(ctx)

		txn, _ = tae.StartTxn(nil)
		db, _ = txn.GetDatabase("db")
		db.DropRelationByID(uint64(i + 27200 + 1))
		db.CreateRelationWithID(schema.Clone(), uint64(i+27200+2))
		txn.Rollback(ctx)
	}

	t.Log(tae.Catalog.SimplePPString(3))
}

func TestDropCreated4(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	schema := catalog.MockSchemaAll(1, -1)
	defer tae.Close()

	txn, err := tae.StartTxn(nil)
	assert.Nil(t, err)
	db, err := txn.CreateDatabase("db", "", "")
	assert.Nil(t, err)
	_, err = db.CreateRelation(schema)
	assert.Nil(t, err)
	_, err = db.DropRelationByName(schema.Name)
	assert.Nil(t, err)
	assert.Nil(t, txn.Commit(context.Background()))

	ts := tae.TxnMgr.Now()
	err = tae.BGCheckpointRunner.ForceICKP(ctx, &ts)
	assert.Nil(t, err)

	tae.Restart(ctx)
}

func TestTruncateZonemap(t *testing.T) {
	ctx := context.Background()

	type Mod struct {
		offset int
		v      byte
	}
	mockBytes := func(init byte, size int, mods ...Mod) []byte {
		ret := make([]byte, size)
		for i := 0; i < size; i++ {
			ret[i] = init
		}
		for _, m := range mods {
			ret[m.offset] = m.v
		}
		return ret
	}
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(13, 12) // set varchar PK
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)

	bat := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*2+9)) // 2.9 blocks
	minv := mockBytes(0, 35)                                                     // 0x00000000
	trickyMinv := mockBytes(0, 33)                                               // smaller than minv, not in mut index but in immut index
	maxv := mockBytes(0xff, 35, Mod{0, 0x61}, Mod{1, 0x62}, Mod{2, 0x63})        // abc0xff0xff...
	trickyMaxv := []byte("abd")                                                  // bigger than maxv, not in mut index but in immut index
	require.NoError(t, vector.UpdateAny(bat.Vecs[12], 8, maxv, false, bat.Vecs[12].MPool()))
	require.NoError(t, vector.UpdateAny(bat.Vecs[12], 11, minv, false, bat.Vecs[12].MPool()))
	require.NoError(t, vector.UpdateAny(bat.Vecs[12], 22, []byte("abcc"), false, bat.Vecs[12].MPool()))
	defer bat.Close()

	checkMinMax := func(rel handle.Relation, minvOffset, maxvOffset uint32) {
		_, _, err := rel.GetByFilter(context.Background(), handle.NewEQFilter(trickyMinv))
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
		_, _, err = rel.GetByFilter(context.Background(), handle.NewEQFilter(trickyMaxv))
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
		_, row, err := rel.GetByFilter(context.Background(), handle.NewEQFilter(minv))
		assert.NoError(t, err)
		assert.Equal(t, minvOffset, row)
		_, row, err = rel.GetByFilter(context.Background(), handle.NewEQFilter(maxv))
		assert.NoError(t, err)
		assert.Equal(t, maxvOffset, row)
	}

	tae.CreateRelAndAppend(bat, true)

	// runtime check
	txn, rel := tae.GetRelation()
	checkMinMax(rel, 1, 8)
	assert.NoError(t, txn.Commit(context.Background()))

	// restart without compact
	tae.Restart(ctx)
	txn, rel = tae.GetRelation()
	checkMinMax(rel, 1, 8)
	assert.NoError(t, txn.Commit(context.Background()))

	// restart with compact
	tae.CompactBlocks(false)
	tae.MergeBlocks(false)
	tae.Restart(ctx)
	txn, rel = tae.GetRelation()
	checkMinMax(rel, 0, 8)
	assert.NoError(t, txn.Commit(context.Background()))

	// 3 NonAppendable Blocks
	txn, rel = tae.GetRelation()
	rel.UpdateByFilter(context.Background(), handle.NewEQFilter(maxv), 12, mockBytes(0xff, 35), false)
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CompactBlocks(false)
	tae.MergeBlocks(false)
	tae.Restart(ctx)

	txn, rel = tae.GetRelation()
	_, row, err := rel.GetByFilter(context.Background(), handle.NewEQFilter(mockBytes(0xff, 35)))
	assert.NoError(t, err)
	assert.Equal(t, uint32(8), row)
	assert.NoError(t, txn.Commit(context.Background()))
}

func mustStartTxn(t *testing.T, tae *testutil.TestEngine, tenantID uint32) txnif.AsyncTxn {
	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	txn.BindAccessInfo(tenantID, 0, 0)
	return txn
}

func TestMultiTenantDBOps(t *testing.T) {
	ctx := context.Background()

	var err error
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	txn11 := mustStartTxn(t, tae, 1)
	_, err = txn11.CreateDatabase("db", "", "")
	assert.NoError(t, err)
	txn12 := mustStartTxn(t, tae, 1)
	_, err = txn11.CreateDatabase("db", "", "")
	assert.Error(t, err)

	txn21 := mustStartTxn(t, tae, 2)
	_, err = txn21.CreateDatabase("db", "", "")
	assert.NoError(t, err)

	assert.NoError(t, txn11.Commit(context.Background()))
	assert.NoError(t, txn12.Commit(context.Background()))
	assert.NoError(t, txn21.Commit(context.Background()))

	txn22 := mustStartTxn(t, tae, 2)
	_, _ = txn22.CreateDatabase("db2", "", "")

	txn23 := mustStartTxn(t, tae, 2)
	// [mo_catalog, db]
	assert.Equal(t, 2, len(txn23.DatabaseNames()))
	assert.NoError(t, txn23.Commit(context.Background()))

	txn22.Commit(context.Background())
	tae.Restart(ctx)

	txn24 := mustStartTxn(t, tae, 2)
	// [mo_catalog, db, db2]
	assert.Equal(t, 3, len(txn24.DatabaseNames()))
	assert.NoError(t, txn24.Commit(context.Background()))

	txn13 := mustStartTxn(t, tae, 1)
	// [mo_catalog, db]
	assert.Equal(t, 2, len(txn13.DatabaseNames()))

	_, err = txn13.GetDatabase("db2")
	assert.Error(t, err)
	dbHdl, err := txn13.GetDatabase("db")
	assert.NoError(t, err)
	assert.Equal(t, uint32(1), dbHdl.GetMeta().(*catalog.DBEntry).GetTenantID())

	_, err = txn13.DropDatabase("db2")
	assert.Error(t, err)
	_, err = txn13.DropDatabase("db")
	assert.NoError(t, err)
	assert.NoError(t, txn13.Commit(context.Background()))

	txn14 := mustStartTxn(t, tae, 1)
	// [mo_catalog]
	assert.Equal(t, 1, len(txn14.DatabaseNames()))
	assert.NoError(t, txn14.Commit(context.Background()))
}

func TestMultiTenantMoCatalogOps(t *testing.T) {
	ctx := context.Background()

	var err error
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	s := catalog.MockSchemaAll(1, 0)
	s.Name = "mo_accounts"
	txn0, sysDB := tae.GetDB(pkgcatalog.MO_CATALOG)
	_, err = sysDB.CreateRelation(s)
	assert.NoError(t, err)
	assert.NoError(t, txn0.Commit(context.Background()))

	schema11 := catalog.MockSchemaAll(3, 0)
	schema11.Extra.BlockMaxRows = 10
	schema11.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema11)
	tae.BindTenantID(1)

	bat1 := testutils.MockSchemaBatch(schema11, int(schema11.Extra.BlockMaxRows*2+9))
	tae.CreateRelAndAppend(bat1, true)
	// pretend 'mo_users'
	s = catalog.MockSchemaAll(1, 0)
	s.Name = "mo_users"
	txn11, sysDB := tae.GetDB(pkgcatalog.MO_CATALOG)
	_, err = sysDB.CreateRelation(s)
	assert.NoError(t, err)
	assert.NoError(t, txn11.Commit(context.Background()))

	tae.CompactBlocks(false)
	tae.MergeBlocks(false)

	schema21 := catalog.MockSchemaAll(2, 1)
	schema21.Extra.BlockMaxRows = 10
	schema21.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema21)
	tae.BindTenantID(2)

	bat2 := testutils.MockSchemaBatch(schema21, int(schema21.Extra.BlockMaxRows*3+5))
	tae.CreateRelAndAppend(bat2, true)
	txn21, sysDB := tae.GetDB(pkgcatalog.MO_CATALOG)
	s = catalog.MockSchemaAll(1, 0)
	s.Name = "mo_users"
	_, err = sysDB.CreateRelation(s)
	assert.NoError(t, err)
	assert.NoError(t, txn21.Commit(context.Background()))

	tae.CompactBlocks(false)
	tae.MergeBlocks(false)

	tae.Restart(ctx)

	{
		// account 2
		// check data for good
		_, tbl := tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, tbl, 35, false)
	}
	{
		// account 1
		tae.BindSchema(schema11)
		tae.BindTenantID(1)
		// check data for good
		_, tbl := tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, tbl, 29, false)
	}
	{
		// sys account
		tae.BindSchema(nil)
		tae.BindTenantID(0)
		// [mo_catalog]
		assert.Equal(t, 1, len(mustStartTxn(t, tae, 0).DatabaseNames()))
	}

}

// txn1: create relation and append, half blk
// txn2: compact
// txn3: append, shouldn't get rw
func TestGetLastAppender(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, -1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 14)
	bats := bat.Split(2)

	tae.CreateRelAndAppend(bats[0], true)
	t.Log(tae.Catalog.SimplePPString(3))

	tae.CompactBlocks(false)
	t.Log(tae.Catalog.SimplePPString(3))

	tae.Restart(ctx)

	txn, rel := tae.GetRelation()
	rel.Append(context.Background(), bats[1])
	assert.NoError(t, txn.Commit(context.Background()))
}

// txn1[s1,p1,e1] append1
// txn2[s2,p2,e2] append2
// txn3[s3,p3,e3] append3
// collect [0,p1] [0,p2] [p1+1,p2] [p1+1,p3]
// check data, row count, commit ts
// TODO 1. in2pc committs!=preparets; 2. abort
func TestCollectInsert(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, -1)
	schema.Extra.BlockMaxRows = 20
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 12)
	bats := bat.Split(4)

	tae.CreateRelAndAppend(bats[0], true)

	txn1, rel := tae.GetRelation()
	assert.NoError(t, rel.Append(context.Background(), bats[1]))
	assert.NoError(t, txn1.Commit(context.Background()))

	p1 := txn1.GetPrepareTS()
	t.Logf("p1= %v", p1.ToString())

	txn2, rel := tae.GetRelation()
	assert.NoError(t, rel.Append(context.Background(), bats[2]))
	assert.NoError(t, txn2.Commit(context.Background()))

	p2 := txn2.GetPrepareTS()
	t.Logf("p2= %v", p2.ToString())

	txn3, rel := tae.GetRelation()
	assert.NoError(t, rel.Append(context.Background(), bats[3]))
	assert.NoError(t, txn3.Commit(context.Background()))

	p3 := txn3.GetPrepareTS()
	t.Logf("p3= %v", p3.ToString())

	_, rel = tae.GetRelation()
	objEntry := testutil.GetOneObject(rel).GetMeta().(*catalog.ObjectEntry)

	batches := make(map[uint32]*batch.BatchWithDeletes)
	err := tables.RangeScanInMemoryByObject(ctx, objEntry, batches, types.TS{}, p1, engine.DefaultAllocator)
	assert.NoError(t, err)
	t.Log(len(batches[schema.Version].Vecs))
	for _, vec := range batches[schema.Version].Vecs {
		t.Log(vec)
		assert.Equal(t, 6, vec.Length())
	}
	batches[schema.Version].Close()

	batches = make(map[uint32]*batch.BatchWithDeletes)
	err = tables.RangeScanInMemoryByObject(ctx, objEntry, batches, types.TS{}, p2, engine.DefaultAllocator)
	assert.NoError(t, err)
	t.Log(len(batches[schema.Version].Vecs))
	for _, vec := range batches[schema.Version].Vecs {
		t.Log(vec)
		assert.Equal(t, 9, vec.Length())
	}
	batches[schema.Version].Close()

	batches = make(map[uint32]*batch.BatchWithDeletes)
	err = tables.RangeScanInMemoryByObject(ctx, objEntry, batches, p1.Next(), p2, engine.DefaultAllocator)
	assert.NoError(t, err)
	t.Log(len(batches[schema.Version].Vecs))
	for _, vec := range batches[schema.Version].Vecs {
		t.Log(vec)
		assert.Equal(t, 3, vec.Length())
	}
	batches[schema.Version].Close()

	batches = make(map[uint32]*batch.BatchWithDeletes)
	err = tables.RangeScanInMemoryByObject(ctx, objEntry, batches, p1.Next(), p3, engine.DefaultAllocator)
	assert.NoError(t, err)
	t.Log(len(batches[schema.Version].Vecs))
	for _, vec := range batches[schema.Version].Vecs {
		t.Log(vec)
		assert.Equal(t, 6, vec.Length())
	}
	batches[schema.Version].Close()
}

// Historical logtail windows must preserve both inserts and deletes when
// their appendable objects are flushed after the requested snapshot.
func TestCollectChangesAfterFlush(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	worker := ops.NewOpWorker(ctx, "flush-for-scan-range")
	worker.Start()
	defer worker.Stop()

	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 20
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 12)
	defer bat.Close()
	bats := bat.Split(4)

	tae.CreateRelAndAppend(bats[0], true)

	txn1, rel := tae.GetRelation()
	assert.NoError(t, rel.Append(ctx, bats[1]))
	assert.NoError(t, txn1.Commit(ctx))
	p1 := txn1.GetPrepareTS()

	txn2, rel := tae.GetRelation()
	assert.NoError(t, rel.Append(ctx, bats[2]))
	assert.NoError(t, txn2.Commit(ctx))
	p2 := txn2.GetPrepareTS()

	txn3, rel := tae.GetRelation()
	assert.NoError(t, rel.Append(ctx, bats[3]))
	assert.NoError(t, txn3.Commit(ctx))
	p3 := txn3.GetPrepareTS()

	deleteTSs := make([]types.TS, 3)
	for row := range deleteTSs {
		txn, deleteRel := tae.GetRelation()
		require.NoError(t, deleteRel.DeleteByFilter(ctx,
			handle.NewEQFilter(bat.Vecs[0].GetValue(row))))
		require.NoError(t, txn.Commit(ctx))
		deleteTSs[row] = txn.GetCommitTS()
	}

	readTxn, rel := tae.GetRelation()
	defer readTxn.Rollback(ctx)
	objEntry := testutil.GetOneObject(rel).GetMeta().(*catalog.ObjectEntry)
	require.True(t, objEntry.IsAppendable(), "expected appendable object before flush")
	tombstone := testutil.GetOneTombstoneMeta(rel)
	tombstoneSchema := rel.GetMeta().(*catalog.TableEntry).GetLastestSchema(true)
	checkDeletes := func(name string, start, end types.TS, first, count int) {
		t.Helper()
		batches := make(map[uint32]*batch.BatchWithDeletes)
		defer func() {
			for _, batch := range batches {
				batch.Close()
			}
		}()
		require.NoError(t, tables.RangeScanInMemoryByObject(
			ctx, tombstone, batches, start, end, engine.DefaultAllocator))
		changes := batches[tombstoneSchema.Version]
		if count == 0 {
			require.Nil(t, changes, name)
			return
		}
		require.NotNil(t, changes, name)
		wire := logtail.TombstoneChangeToLogtailBatch(changes)
		require.Equal(t, count, wire.Length(), name)
		for row := range count {
			offset := uint32(first + row)
			require.Equal(t, types.NewRowIDWithObjectIDBlkNumAndRowID(*objEntry.ID(), 0, offset), wire.Vecs[0].GetValue(row), name)
			require.Equal(t, deleteTSs[first+row], wire.Vecs[1].GetValue(row), name)
			require.Equal(t, bat.Vecs[0].GetValue(first+row), wire.Vecs[2].GetValue(row), name)
			require.Equal(t, types.NewRowIDWithObjectIDBlkNumAndRowID(*tombstone.ID(), 0, offset), wire.Vecs[3].GetValue(row), name)
		}
	}
	checkDeletes("before flush", types.TS{}, deleteTSs[2], 0, 3)

	flushTxn, _ := tae.GetRelation()
	task, err := jobs.NewFlushTableTailTask(
		tasks.WaitableCtx, flushTxn,
		[]*catalog.ObjectEntry{objEntry},
		[]*catalog.ObjectEntry{tombstone},
		tae.DB.Runtime,
	)
	assert.NoError(t, err)
	worker.SendOp(task)
	assert.NoError(t, task.WaitDone(ctx))
	assert.NoError(t, flushTxn.Commit(ctx))

	flushedEntry, err := rel.GetMeta().(*catalog.TableEntry).GetObjectByID(objEntry.ID(), false)
	assert.NoError(t, err)
	require.True(t, flushedEntry.IsAppendable(),
		"flushed aobj should still be marked appendable")
	deleteAt := flushedEntry.GetDeleteAt()
	require.False(t, (&deleteAt).IsEmpty(),
		"flushed aobj should carry a non-empty DeleteAt")
	tombstone, err = rel.GetMeta().(*catalog.TableEntry).GetObjectByID(tombstone.ID(), true)
	require.NoError(t, err)
	checkDeletes("after flush [0,d1]", types.TS{}, deleteTSs[0], 0, 1)
	checkDeletes("after flush [d1,d2]", deleteTSs[0], deleteTSs[1], 0, 2)
	checkDeletes("after flush (d1,d3]", deleteTSs[0].Next(), deleteTSs[2], 1, 2)
	checkDeletes("after flush empty", deleteTSs[2].Next(), flushTxn.GetStartTS(), 0, 0)

	check := func(name string, start, end types.TS, expectedRows int) {
		t.Helper()
		batches := make(map[uint32]*batch.BatchWithDeletes)
		err := tables.RangeScanInMemoryByObject(
			ctx, flushedEntry, batches, start, end, engine.DefaultAllocator,
		)
		assert.NoErrorf(t, err, "%s: scan error", name)
		bwv := batches[schema.Version]
		require.NotNilf(t, bwv, "%s: expected batch at schema version %d", name, schema.Version)
		for i, vec := range bwv.Vecs {
			assert.Equalf(t, expectedRows, vec.Length(),
				"%s: unexpected row count for column %d", name, i)
		}
		bwv.Close()
	}

	check("[0,p1]", types.TS{}, p1, 6)
	check("[0,p2]", types.TS{}, p2, 9)
	check("(p1,p2]", p1.Next(), p2, 3)
	check("(p1,p3]", p1.Next(), p3, 6)
	alterTxn, altered := tae.GetRelation()
	col := schema.ColDefs[0]
	require.NoError(t, altered.AlterTable(ctx, api.NewRenameColumnReq(0, altered.ID(), col.Name, "renamed", uint32(col.SeqNum))))
	require.NoError(t, alterTxn.Commit(ctx))
	require.Greater(t, flushedEntry.GetTable().GetLastestSchema(false).Version, schema.Version)
	check("same historical rows after ALTER", p1.Next(), p2, 3)
}

func TestAppendnode(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 10000
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	appendCnt := 20
	bat := testutils.MockSchemaBatch(schema, appendCnt)
	bats := bat.Split(appendCnt)

	tae.CreateRelAndAppend(bats[0], true)
	tae.CheckRowsByScan(1, false)

	var wg sync.WaitGroup
	pool, _ := ants.NewPool(5)
	defer pool.Release()
	worker := func(i int) func() {
		return func() {
			txn, rel := tae.GetRelation()
			row := testutil.GetColumnRowsByScan(t, rel, 0, true)
			err := tae.DoAppendWithTxn(bats[i], txn, true)
			assert.NoError(t, err)
			row2 := testutil.GetColumnRowsByScan(t, rel, 0, true)
			assert.Equal(t, row+1, row2)
			assert.NoError(t, txn.Commit(context.Background()))
			wg.Done()
		}
	}
	for i := 1; i < appendCnt; i++ {
		wg.Add(1)
		pool.Submit(worker(i))
	}
	wg.Wait()
	tae.CheckRowsByScan(appendCnt, true)

	tae.Restart(ctx)
	tae.CheckRowsByScan(appendCnt, true)
}

func TestTxnIdempotent(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 10000
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	appendCnt := 20
	bat := testutils.MockSchemaBatch(schema, appendCnt)
	bats := bat.Split(appendCnt)

	var wg sync.WaitGroup

	tae.CreateRelAndAppend(bats[0], true)
	for i := 0; i < 10; i++ {
		txn, _ := tae.GetRelation()
		wg.Add(1)
		assert.NoError(t, txn.Rollback(context.Background()))
		go func() {
			defer wg.Done()
			assert.True(t, moerr.IsMoErrCode(txn.Commit(context.Background()), moerr.ErrTxnNotFound))
			// txn.Commit(context.Background())
		}()
		wg.Wait()
	}
}

// insert 200 rows and do quick compaction
// expect that there are some dirty tables at first and then zero dirty table found
func TestWatchDirty(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	logMgr := tae.LogtailMgr

	visitor := &catalog.LoopProcessor{}
	watcher := logtail.NewDirtyCollector(logMgr, opts.Clock, tae.Catalog, visitor)

	tbl := watcher.DirtyCount()
	assert.Zero(t, tbl)

	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 50
	schema.Extra.ObjectMaxBlocks = 2
	schema.Name = "testtest"
	tae.BindSchema(schema)
	appendCnt := 200
	bat := testutils.MockSchemaBatch(schema, appendCnt)
	bats := bat.Split(appendCnt)

	tae.CreateRelAndAppend(bats[0], true)
	tae.CheckRowsByScan(1, false)

	wg := &sync.WaitGroup{}
	pool, _ := ants.NewPool(3)
	defer pool.Release()
	worker := func(i int) func() {
		return func() {
			txn, _ := tae.GetRelation()
			err := tae.DoAppendWithTxn(bats[i], txn, true)
			assert.NoError(t, err)
			assert.NoError(t, txn.Commit(context.Background()))
			wg.Done()
		}
	}
	for i := 1; i < appendCnt; i++ {
		wg.Add(1)
		pool.Submit(worker(i))
	}
	wg.Wait()

	timer := time.After(20 * time.Second)
	for {
		select {
		case <-timer:
			t.Errorf("timeout to wait zero")
			return
		default:
			watcher.Run(0)
			time.Sleep(5 * time.Millisecond)
			tbl := watcher.DirtyCount()
			// find block zero
			if tbl == 0 {
				return
			}
		}
	}
}

func TestDirtyWatchRace(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(2, -1)
	schema.Name = "test"
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)

	tae.CreateRelAndAppend(testutils.MockSchemaBatch(schema, 1), true)

	visitor := &catalog.LoopProcessor{}
	watcher := logtail.NewDirtyCollector(tae.LogtailMgr, opts.Clock, tae.Catalog, visitor)

	wg := &sync.WaitGroup{}

	addRow := func() {
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("db")
		tbl, _ := db.GetRelationByName("test")
		tbl.Append(context.Background(), testutils.MockSchemaBatch(schema, 1))
		assert.NoError(t, txn.Commit(context.Background()))
		wg.Done()
	}

	pool, _ := ants.NewPool(5)
	defer pool.Release()

	for i := 0; i < 50; i++ {
		wg.Add(1)
		pool.Submit(addRow)
	}

	// test race
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(i int) {
			for j := 0; j < 300; j++ {
				time.Sleep(5 * time.Millisecond)
				watcher.Run(0)
			}
			wg.Done()
		}(i)
	}

	wg.Wait()
}

func TestBlockRead(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctx := context.Background()

			opts := config.WithLongScanAndCKPOpts(nil)
			tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
			tsAlloc := types.NewTsAlloctor(opts.Clock)
			defer tae.Close()
			schema := catalog.MockSchemaAll(2, 1)
			schema.Extra.BlockMaxRows = 20
			schema.Extra.ObjectMaxBlocks = 2
			tae.BindSchema(schema)
			bat := testutils.MockSchemaBatch(schema, 40)

			tae.CreateRelAndAppend(bat, true)

			_, rel := tae.GetRelation()
			blkEntry := testutil.GetOneObject(rel).GetMeta().(*catalog.ObjectEntry)
			blkID := blkEntry.AsCommonID()

			beforeDel := tsAlloc.Alloc()
			txn1, rel := tae.GetRelation()
			assert.NoError(t, rel.RangeDelete(blkID, 0, 0, handle.DT_Normal))
			assert.NoError(t, txn1.Commit(context.Background()))

			afterFirstDel := tsAlloc.Alloc()
			txn2, rel := tae.GetRelation()
			assert.NoError(t, rel.RangeDelete(blkID, 1, 3, handle.DT_Normal))
			assert.NoError(t, txn2.Commit(context.Background()))

			afterSecondDel := tsAlloc.Alloc()

			tae.CompactBlocks(false)
			_, rel = tae.GetRelation()
			tombstoneObjectEntry := testutil.GetOneTombstoneMeta(rel)
			objectEntry := testutil.GetOneBlockMeta(rel)
			objStats := tombstoneObjectEntry.ObjectMVCCNode
			ds := logtail.NewSnapshotDataSource(ctx, tae.DB.Runtime.Fs, beforeDel, []objectio.ObjectStats{objStats.ObjectStats})
			bid, _ := blkEntry.ID(), blkEntry.ID()

			info := &objectio.BlockInfo{
				BlockID: objectio.NewBlockidWithObjectID(bid, 0),
			}
			metaloc := objectEntry.ObjectLocation()
			metaloc.SetRows(schema.Extra.BlockMaxRows)
			info.SetMetaLocation(metaloc)

			defs := schema.ColDefs[:]
			columns := make([]string, 0, len(defs))
			colIdxs := make([]uint16, 0, len(defs))
			colTyps := make([]types.Type, 0, len(defs))
			rand.Shuffle(len(defs), func(i, j int) { defs[i], defs[j] = defs[j], defs[i] })
			for _, col := range defs {
				columns = append(columns, col.Name)
				colIdxs = append(colIdxs, uint16(col.Idx))
				colTyps = append(colTyps, col.Type)
			}
			t.Log("read columns: ", columns)
			fs := tae.DB.Runtime.Fs
			pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			assert.NoError(t, err)
			infos := make([]*objectio.BlockInfo, 0, 1)
			infos = append(infos, info)
			err = ioutil.Prefetch("", fs, infos[0].MetaLocation())
			assert.NoError(t, err)

			buildBatch := func(typs []types.Type) *batch.Batch {
				bat := batch.NewWithSize(len(typs))
				//bat.Attrs = append(bat.Attrs, cols...)

				for i := 0; i < len(typs); i++ {
					bat.Vecs[i] = vector.NewVec(typs[i], pool)
				}
				return bat
			}
			b1 := buildBatch(colTyps)
			phyAddrColumnPos := -1
			cacheBat := batch.NewWithVectors(len(colIdxs) + 2)
			err = blockio.BlockDataReadInner(
				context.Background(), info, ds, colIdxs, colTyps, phyAddrColumnPos,
				beforeDel, nil, nil, fileservice.Policy(0), b1, cacheBat, pool, fs,
			)
			assert.NoError(t, err)
			assert.Equal(t, len(columns), len(b1.Vecs))
			assert.Equal(t, 20, b1.Vecs[0].Length())

			ds.SetTS(afterFirstDel)

			b2 := buildBatch(colTyps)
			err = blockio.BlockDataReadInner(
				context.Background(), info, ds, colIdxs, colTyps, phyAddrColumnPos,
				afterFirstDel, nil, nil, fileservice.Policy(0), b2, cacheBat, pool, fs,
			)
			assert.NoError(t, err)
			assert.Equal(t, 19, b2.Vecs[0].Length())

			ds.SetTS(afterSecondDel)

			b3 := buildBatch(colTyps)
			err = blockio.BlockDataReadInner(
				context.Background(), info, ds, colIdxs, colTyps, phyAddrColumnPos,
				afterSecondDel, nil, nil, fileservice.Policy(0), b3, cacheBat, pool, fs,
			)
			assert.NoError(t, err)
			assert.Equal(t, len(columns), len(b2.Vecs))
			assert.Equal(t, 16, b3.Vecs[0].Length())
			// read rowid column only
			b4 := buildBatch([]types.Type{types.T_Rowid.ToType()})
			err = blockio.BlockDataReadInner(
				context.Background(), info,
				ds,
				[]uint16{2},
				[]types.Type{types.T_Rowid.ToType()},
				0,
				afterSecondDel, nil, nil, fileservice.Policy(0), b4, cacheBat, pool, fs,
			)
			assert.NoError(t, err)
			assert.Equal(t, 1, len(b4.Vecs))
			assert.Equal(t, 16, b4.Vecs[0].Length())

			// read rowid column only
			//info.Appendable = false
			b5 := buildBatch([]types.Type{types.T_Rowid.ToType()})
			err = blockio.BlockDataReadInner(
				context.Background(), info,
				ds, []uint16{2},
				[]types.Type{types.T_Rowid.ToType()},
				0,
				afterSecondDel, nil, nil, fileservice.Policy(0), b5, cacheBat, pool, fs,
			)
			assert.NoError(t, err)
			assert.Equal(t, 1, len(b5.Vecs))
			assert.Equal(t, 16, b5.Vecs[0].Length())
		},
	)
}

func TestBlockRead2(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctx := context.Background()

			opts := config.WithLongScanAndCKPOpts(nil)
			tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
			tsAlloc := types.NewTsAlloctor(opts.Clock)
			defer tae.Close()
			schema := catalog.MockSchemaAll(2, 1)
			schema.Extra.BlockMaxRows = 20
			schema.Extra.ObjectMaxBlocks = 2
			tae.BindSchema(schema)
			bat := testutils.MockSchemaBatch(schema, 40)

			tae.CreateRelAndAppend(bat, true)
			tae.CompactBlocks(false)

			_, rel := tae.GetRelation()
			blkEntry := testutil.GetOneObject(rel).GetMeta().(*catalog.ObjectEntry)

			beforeDel := tsAlloc.Alloc()
			txn1, rel := tae.GetRelation()
			for i := 0; i < blkEntry.GetNonAppendableBlockCnt(); i++ {
				commonID := blkEntry.AsCommonID()
				commonID.SetBlockOffset(uint16(i))
				assert.NoError(t, rel.RangeDelete(commonID, 0, 12, handle.DT_Normal))
			}
			assert.NoError(t, txn1.Commit(context.Background()))

			afterFirstDel := tsAlloc.Alloc()
			txn2, rel := tae.GetRelation()
			for i := 0; i < blkEntry.GetNonAppendableBlockCnt(); i++ {
				commonID := blkEntry.AsCommonID()
				commonID.SetBlockOffset(uint16(i))
				assert.NoError(t, rel.RangeDelete(commonID, 13, 15, handle.DT_Normal))
			}
			assert.NoError(t, txn2.Commit(context.Background()))

			afterSecondDel := tsAlloc.Alloc()

			tae.CompactBlocks(false)
			_, rel = tae.GetRelation()
			tombstoneObjectEntry := testutil.GetOneTombstoneMeta(rel)
			objectEntry := testutil.GetOneBlockMeta(rel)
			objStats := tombstoneObjectEntry.ObjectMVCCNode
			ds := logtail.NewSnapshotDataSource(ctx, tae.DB.Runtime.Fs, beforeDel, []objectio.ObjectStats{objStats.ObjectStats})
			bid, _ := blkEntry.ID(), blkEntry.ID()

			info := &objectio.BlockInfo{
				BlockID: objectio.NewBlockidWithObjectID(bid, 0),
			}
			metaloc := objectEntry.ObjectLocation()
			metaloc.SetRows(schema.Extra.BlockMaxRows)
			info.SetMetaLocation(metaloc)

			defs := schema.ColDefs[:]
			columns := make([]string, 0, len(defs))
			colIdxs := make([]uint16, 0, len(defs))
			colTyps := make([]types.Type, 0, len(defs))
			rand.Shuffle(len(defs), func(i, j int) { defs[i], defs[j] = defs[j], defs[i] })
			for _, col := range defs {
				columns = append(columns, col.Name)
				colIdxs = append(colIdxs, uint16(col.Idx))
				colTyps = append(colTyps, col.Type)
			}
			t.Log("read columns: ", columns)
			fs := tae.DB.Runtime.Fs
			pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			assert.NoError(t, err)
			infos := make([]*objectio.BlockInfo, 0, 1)
			infos = append(infos, info)
			err = ioutil.Prefetch("", fs, infos[0].MetaLocation())
			assert.NoError(t, err)
			buildBatch := func(typs []types.Type) *batch.Batch {
				bat := batch.NewWithSize(len(typs))
				//bat.Attrs = append(bat.Attrs, cols...)

				for i := 0; i < len(typs); i++ {
					bat.Vecs[i] = vector.NewVec(typs[i], pool)
				}
				return bat
			}
			for i := 0; i < 2; i++ {
				info.MetaLocation().SetID(uint16(i))
				b1 := buildBatch(colTyps)
				phyAddrColumnPos := -1
				cacheBat := batch.NewWithVectors(len(colIdxs) + 2)
				ds.SetTS(beforeDel)
				err = blockio.BlockDataReadInner(
					context.Background(), info, ds, colIdxs, colTyps, phyAddrColumnPos,
					beforeDel, nil, nil, fileservice.Policy(0), b1, cacheBat, pool, fs,
				)
				assert.NoError(t, err)
				assert.Equal(t, len(columns), len(b1.Vecs))
				assert.Equal(t, 20, b1.Vecs[0].Length())

				ds.SetTS(afterFirstDel)

				b2 := buildBatch(colTyps)
				logutil.Infof("meta location: %v", info.MetaLocation().String())
				err = blockio.BlockDataReadInner(
					context.Background(), info, ds, colIdxs, colTyps, phyAddrColumnPos,
					afterFirstDel, nil, nil, fileservice.Policy(0), b2, cacheBat, pool, fs,
				)
				assert.NoError(t, err)
				assert.Equal(t, 7, b2.Vecs[0].Length())

				ds.SetTS(afterSecondDel)

				b3 := buildBatch(colTyps)
				err = blockio.BlockDataReadInner(
					context.Background(), info, ds, colIdxs, colTyps, phyAddrColumnPos,
					afterSecondDel, nil, nil, fileservice.Policy(0), b3, cacheBat, pool, fs,
				)
				assert.NoError(t, err)
				assert.Equal(t, len(columns), len(b2.Vecs))
				assert.Equal(t, 4, b3.Vecs[0].Length())
				// read rowid column only
				b4 := buildBatch([]types.Type{types.T_Rowid.ToType()})
				err = blockio.BlockDataReadInner(
					context.Background(), info,
					ds,
					[]uint16{2},
					[]types.Type{types.T_Rowid.ToType()},
					0,
					afterSecondDel, nil, nil, fileservice.Policy(0), b4, cacheBat, pool, fs,
				)
				assert.NoError(t, err)
				assert.Equal(t, 1, len(b4.Vecs))
				assert.Equal(t, 4, b4.Vecs[0].Length())

				// read rowid column only
				//info.Appendable = false
				b5 := buildBatch([]types.Type{types.T_Rowid.ToType()})
				err = blockio.BlockDataReadInner(
					context.Background(), info,
					ds, []uint16{2},
					[]types.Type{types.T_Rowid.ToType()},
					0,
					afterSecondDel, nil, nil, fileservice.Policy(0), b5, cacheBat, pool, fs,
				)
				assert.NoError(t, err)
				assert.Equal(t, 1, len(b5.Vecs))
				assert.Equal(t, 4, b5.Vecs[0].Length())
			}
		},
	)
}

func TestCompactDeltaBlk(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 6
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)

	tae.CreateRelAndAppend(bat, true)

	{
		v := testutil.GetSingleSortKeyValue(bat, schema, 1)
		filter := handle.NewEQFilter(v)
		txn2, rel := tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, rel, 5, true)
		_ = rel.DeleteByFilter(context.Background(), filter)
		assert.Nil(t, txn2.Commit(context.Background()))
	}

	_, rel := tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 4, true)

	{
		txn, rel := tae.GetRelation()
		blk := testutil.GetOneObject(rel)
		meta := blk.GetMeta().(*catalog.ObjectEntry)
		task, err := jobs.NewFlushTableTailTask(nil, txn, []*catalog.ObjectEntry{meta}, nil, tae.DB.Runtime)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)
		assert.False(t, meta.GetLatestNode().IsEmpty())
		created := task.GetCreatedObjects().GetMeta().(*catalog.ObjectEntry)
		assert.False(t, created.GetLatestNode().IsEmpty())
		err = txn.Commit(context.Background())
		assert.Nil(t, err)
		err = meta.GetTable().RemoveEntry(meta)
		assert.Nil(t, err)
	}
	{
		v := testutil.GetSingleSortKeyValue(bat, schema, 2)
		filter := handle.NewEQFilter(v)
		txn2, rel := tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, rel, 4, true)
		_ = rel.DeleteByFilter(context.Background(), filter)
		assert.Nil(t, txn2.Commit(context.Background()))
	}
	{
		txn, rel := tae.GetRelation()
		blk := testutil.GetOneObject(rel)
		meta := blk.GetMeta().(*catalog.ObjectEntry)
		tombstone := testutil.GetOneTombstoneMeta(rel)
		assert.False(t, meta.IsAppendable())
		task2, err := jobs.NewFlushTableTailTask(nil, txn, nil, []*catalog.ObjectEntry{tombstone}, tae.DB.Runtime)
		assert.NoError(t, err)
		err = task2.OnExec(context.Background())
		assert.NoError(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
		t.Log(tae.Catalog.SimplePPString(3))

		txn, _ = tae.GetRelation()
		task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{meta}, tae.Runtime, 0, false)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)
		t.Log(tae.Catalog.SimplePPString(3))
		assert.True(t, !meta.IsEmpty())
		created := task.GetCreatedObjects()[0]
		assert.False(t, created.IsEmpty())
		err = txn.Commit(context.Background())
		assert.Nil(t, err)
	}

	_, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 3, true)

	tae.Restart(ctx)
	_, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 3, true)
}

func TestFlushTable(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	tae.BGFlusher.ChangeForceCheckInterval(time.Millisecond * 5)

	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 21)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	_, rel := tae.GetRelation()
	db, err := rel.GetDB()
	assert.Nil(t, err)
	table, err := db.GetRelationByName(schema.Name)
	assert.Nil(t, err)
	err = tae.FlushTable(
		context.Background(),
		0,
		db.GetID(),
		table.ID(),
		types.BuildTS(time.Now().UTC().UnixNano(), 0))
	assert.NoError(t, err)
	t.Log(tae.Catalog.SimplePPString(model.PPL1))

	txn, rel := tae.GetRelation()
	it := rel.MakeObjectIt(false)
	for it.Next() {
		blk := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		assert.True(t, blk.HasPersistedData())
	}
	it.Close()
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestReadCheckpoint(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 21)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)
	tids := []uint64{
		pkgcatalog.MO_DATABASE_ID,
		pkgcatalog.MO_TABLES_ID,
		pkgcatalog.MO_COLUMNS_ID,
		1000,
	}

	checkpointTarget := tae.TxnMgr.Now()
	checkpointCtx, cancelCheckpoint := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
	require.NoError(t, tae.DB.ForceGlobalCheckpoint(checkpointCtx, checkpointTarget, 0))
	cancelCheckpoint()
	global := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, global)
	require.True(t, global.IsFinished())
	globalEnd := global.GetEnd()
	require.Truef(t, globalEnd.GE(&checkpointTarget),
		"global checkpoint end %s does not cover target %s",
		globalEnd.ToString(), checkpointTarget.ToString())

	gcTS := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	require.NoError(t, tae.BGCheckpointRunner.GCByTS(context.Background(), gcTS))
	require.Eventually(t, func() bool {
		return !tae.BGCheckpointRunner.GCNeeded()
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond,
		"checkpoint GC did not consume intent through %s", gcTS.ToString())

	readCheckpoint := func(entry *checkpoint.CheckpointEntry) {
		t.Helper()
		ranges, err := entry.GetTableRanges(ctx, engine.CheckpointAllocator, tae.Runtime.Fs)
		require.NoError(t, err)
		rangeJSON, err := json.Marshal(ranges)
		require.NoError(t, err)
		t.Log(string(rangeJSON))

		ranges, err = entry.GetTableRangesByID(ctx, 1000, engine.CheckpointAllocator, tae.Runtime.Fs)
		require.NoError(t, err)
		rangeJSON, err = json.Marshal(ranges)
		require.NoError(t, err)
		t.Log(string(rangeJSON))

		for _, tid := range tids {
			_, err := entry.GetTableByID(ctx, tae.Runtime.Fs, tid, engine.CheckpointAllocator)
			require.NoError(t, err)
			t.Logf("table %d", tid)
		}
	}

	entries := tae.BGCheckpointRunner.GetAllGlobalCheckpoints()
	require.NotEmpty(t, entries)
	finishedReadCount := 0
	for _, entry := range entries {
		if !entry.IsFinished() {
			t.Logf("skipping unfinished checkpoint entry: %s", entry.String())
			continue
		}
		t.Log(entry.String())
		t.Log(entry.JsonString())
		readCheckpoint(entry)
		finishedReadCount++
	}
	require.Positive(t, finishedReadCount, "no finished checkpoint entry was read")

	tae.Restart(ctx)
	replayed := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, replayed)
	require.True(t, replayed.IsFinished())
	replayedEnd := replayed.GetEnd()
	require.True(t, replayedEnd.GE(&globalEnd))
	readCheckpoint(replayed)
}

func TestICKPPreservesTableIDHistoryWhileGCKPIntentIsPending(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testutil.TestCheckpointTimeout)
	t.Cleanup(cancel)

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	t.Cleanup(func() {
		require.NoError(t, tae.Close())
	})

	schema := catalog.MockSchemaAll(2, 1)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 4)
	t.Cleanup(bat.Close)
	tae.CreateRelAndAppend2(bat, true)

	require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
	firstICKP := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, firstICKP)
	require.True(t, firstICKP.IsFinished())

	require.True(t, fault.Enable())
	t.Cleanup(func() {
		require.True(t, fault.Disable())
	})

	rmWait, err := objectio.InjectWait(objectio.FJ_GCKPWaitAfterIntent)
	require.NoError(t, err)
	t.Cleanup(func() { rmWait() })

	waiterProbe := t.Name() + "/gckp-waiters"
	require.NoError(t, fault.AddFaultPoint(
		ctx, waiterProbe, ":::", "getwaiters", 0,
		objectio.FJ_GCKPWaitAfterIntent, false,
	))
	t.Cleanup(func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), waiterProbe)
	})

	notify := t.Name() + "/gckp-notify"
	rmNotify, err := objectio.InjectNotify(notify, objectio.FJ_GCKPWaitAfterIntent)
	require.NoError(t, err)
	t.Cleanup(func() { rmNotify() })

	gckpErrC := make(chan error, 1)
	gckpDone := false
	go func() {
		gckpErrC <- tae.DB.ForceGlobalCheckpoint(ctx, firstICKP.GetEnd(), 0)
	}()
	t.Cleanup(func() {
		if gckpDone {
			return
		}
		objectio.NotifyInjected(notify)
		select {
		case <-gckpErrC:
		case <-time.After(testutil.TestCheckpointTimeout):
			t.Errorf("pending global checkpoint did not terminate during cleanup")
		}
	})

	// Observe the actual waiter: the GCKP intent is now published, while its
	// table-ID location is intentionally still unset.
	require.Eventually(t, func() bool {
		waiters, _, ok := fault.TriggerFault(waiterProbe)
		return ok && waiters == 1
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond)

	secondBat := testutils.MockSchemaBatch(schema, 4)
	for i := 0; i < secondBat.Length(); i++ {
		require.NoError(t, vector.UpdateAny(secondBat.Vecs[1], i, int16(i+10), false, secondBat.Vecs[1].MPool()))
	}
	t.Cleanup(secondBat.Close)
	secondCommit := testutil.AppendWithCommitTS(
		t, 0, tae.DB, testutil.DefaultTestDB, schema.Name, secondBat,
	)
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, secondCommit))
	secondICKP := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, secondICKP)
	require.NotSame(t, firstICKP, secondICKP)
	require.True(t, secondICKP.IsFinished())

	historyStart, _, historyKnown, err := logtail.ReadTableIDHistoryRange(
		ctx,
		secondICKP.GetTableIDLocation(),
		engine.CheckpointAllocator,
		tae.Runtime.Fs,
	)
	require.NoError(t, err)
	require.True(t, historyKnown)
	requiredStart := types.BuildTS(
		secondICKP.GetEnd().Physical()-opts.CheckpointCfg.TableIDHistoryDuration.Nanoseconds(),
		0,
	)
	require.False(t, historyStart.GT(&requiredStart),
		"ICKP history starts at %s, after required boundary %s",
		historyStart.ToString(), requiredStart.ToString())

	objectio.NotifyInjected(notify)
	select {
	case err = <-gckpErrC:
		require.NoError(t, err)
		gckpDone = true
	case <-ctx.Done():
		t.Fatalf("pending global checkpoint did not finish: %v", context.Cause(ctx))
	}

	// Remove the barrier before proving that the preserved history can be used
	// to publish the following GCKP.
	rmWait()
	rmWait = func() {}
	rmNotify()
	rmNotify = func() {}
	require.NoError(t, tae.DB.ForceGlobalCheckpoint(ctx, secondICKP.GetEnd(), 0))
	global := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, global)
	globalEnd := global.GetEnd()
	secondICKPEnd := secondICKP.GetEnd()
	require.True(t, globalEnd.GT(&secondICKPEnd))
}

func TestReplacementChecksConcurrentDestinationKey(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	schema := catalog.NewEmptySchema("replacement_destination")
	schema.AppendPKCol("name", types.T_varchar.ToType(), 0)
	schema.AppendCol("offset", types.T_uint32.ToType())
	schema.Finalize(false)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 2)
	defer bat.Close()
	old := bat.CloneWindow(0, 1, engine.DefaultAllocator)
	defer old.Close()
	fresh := bat.CloneWindow(1, 1, engine.DefaultAllocator)
	defer fresh.Close()
	tae.CreateRelAndAppend2(old, true)
	updateTxn, updateRel := tae.GetRelation()
	defer updateTxn.Rollback(ctx)
	id, offset, err := updateRel.GetByFilter(ctx, handle.NewEQFilter(old.Vecs[0].GetValue(0)))
	require.NoError(t, err)
	require.NoError(t, updateRel.RangeDelete(id, offset, offset, handle.DT_Normal))
	require.NoError(t, updateRel.Append(ctx, fresh))
	tae.DoAppend(fresh)
	err = updateTxn.Commit(ctx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) || moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry), "unexpected commit result: %v", err)
	_ = updateTxn.Rollback(ctx)
	readTxn, readRel := tae.GetRelation()
	defer readTxn.Rollback(ctx)
	for _, row := range []*batch.BatchWithDeletes{old, fresh} {
		value, _, err := readRel.GetValueByFilter(ctx, handle.NewEQFilter(row.Vecs[0].GetValue(0)), 1)
		require.NoError(t, err)
		require.Equal(t, row.Vecs[1].GetValue(0), value)
	}
	require.NoError(t, readTxn.Commit(ctx))
}

func TestReplacementRejectsCompetingPredecessor(t *testing.T) {
	for _, transferred := range []bool{false, true} {
		name := "ordinary"
		if transferred {
			name = "transferred-delete"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
			defer tae.Close()
			schema := catalog.NewEmptySchema("replacement")
			schema.AppendPKCol("name", types.T_varchar.ToType(), 0)
			schema.AppendCol("offset", types.T_uint32.ToType())
			schema.Finalize(false)
			tae.BindSchema(schema)
			bat := testutils.MockSchemaBatch(schema, 1)
			defer bat.Close()
			require.NoError(t, vector.UpdateAny(bat.Vecs[1], 0, uint32(0), false, bat.Vecs[1].MPool()))
			tae.CreateRelAndAppend2(bat, true)
			if transferred {
				tae.CompactBlocks(false)
			}
			filter := handle.NewEQFilter(bat.Vecs[0].GetValue(0))
			first, firstRel := tae.GetRelation()
			defer first.Rollback(ctx)
			second, secondRel := tae.GetRelation()
			defer second.Rollback(ctx)
			stage := func(rel handle.Relation) {
				id, offset, err := rel.GetByFilter(ctx, filter)
				require.NoError(t, err)
				value, _, err := rel.GetValue(id, offset, 1, false)
				require.NoError(t, err)
				require.Equal(t, uint32(0), value)
				require.NoError(t, rel.RangeDelete(id, offset, offset, handle.DT_Normal))
				clone := bat.CloneWindow(0, 1, engine.DefaultAllocator)
				defer clone.Close()
				require.NoError(t, vector.UpdateAny(clone.Vecs[1], 0, uint32(1), false, clone.Vecs[1].MPool()))
				require.NoError(t, rel.Append(ctx, clone))
			}
			stage(firstRel)
			stage(secondRel)

			var mergeTxn txnif.AsyncTxn
			if transferred {
				var mergeRel handle.Relation
				mergeTxn, mergeRel = tae.GetRelation()
				defer mergeTxn.Rollback(ctx)
				metas := testutil.GetAllBlockMetas(mergeRel, false)
				require.Len(t, metas, 1)
				task, err := jobs.NewMergeObjectsTask(nil, mergeTxn, metas, tae.Runtime, 0, false)
				require.NoError(t, err)
				require.NoError(t, task.OnExec(ctx))
			}
			require.NoError(t, first.Commit(ctx))
			if transferred {
				// Flush the winner, then publish the rewrite carrying its predecessor delete.
				tae.CompactBlocks(false)
				require.NoError(t, mergeTxn.Commit(ctx))
			}
			err := second.Commit(ctx)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) || moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry), "unexpected commit result: %v", err)
			_ = second.Rollback(ctx)
			for i := 0; i < 2; i++ {
				func() {
					txn, rel := tae.GetRelation()
					defer txn.Rollback(ctx)
					value, _, err := rel.GetValueByFilter(ctx, filter, 1)
					require.NoError(t, err)
					require.Equal(t, uint32(1), value)

					// A point lookup can hide duplicate PK rows; count the independent scan.
					require.Equal(t, 1, testutil.GetColumnRowsByScan(t, rel, 0, true))
					require.NoError(t, txn.Commit(ctx))
				}()
				if i == 0 {
					tae.Restart(ctx)
				}
			}
		})
	}
}

func TestDelete4(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.NewEmptySchema("xx")
	schema.AppendPKCol("name", types.T_varchar.ToType(), 0)
	schema.AppendCol("offset", types.T_uint32.ToType())
	schema.Finalize(false)
	schema.Extra.BlockMaxRows = 50
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	require.NoError(t, vector.UpdateAny(bat.Vecs[1], 0, uint32(0), false, bat.Vecs[1].MPool()))
	defer bat.Close()
	// Persist the system-catalog rows as well as the user row. Without them a
	// restart cannot resolve the table and the replay test exercises an invalid
	// fixture rather than the delete/append lifecycle.
	tae.CreateRelAndAppend2(bat, true)

	filter := handle.NewEQFilter(bat.Vecs[0].GetValue(0))
	var wg sync.WaitGroup
	var count atomic.Uint32
	const (
		workerCount    = 20
		updatesPerWork = 5
	)

	run := func(start <-chan struct{}, updates int) func() {
		return func() {
			defer wg.Done()
			<-start
			for i := 0; i < updates; i++ {
				cloneBat := bat.CloneWindow(0, 1, engine.DefaultAllocator)
				txn, rel := tae.GetRelation()
				id, offset, err := rel.GetByFilter(context.Background(), filter)
				if err != nil {
					_ = txn.Rollback(context.Background())
					cloneBat.Close()
					continue
				}
				v, _, err := rel.GetValue(id, offset, 1, false)
				if err != nil {
					_ = txn.Rollback(context.Background())
					cloneBat.Close()
					continue
				}
				oldV := v.(uint32)
				newV := oldV + 1
				if err := rel.RangeDelete(id, offset, offset, handle.DT_Normal); err != nil {
					_ = txn.Rollback(context.Background())
					cloneBat.Close()
					continue
				}
				require.NoError(t, vector.UpdateAny(cloneBat.Vecs[1], 0, newV, false, cloneBat.Vecs[1].MPool()))
				if err := rel.Append(context.Background(), cloneBat); err != nil {
					_ = txn.Rollback(context.Background())
					cloneBat.Close()
					continue
				}
				if err := txn.Commit(context.Background()); err == nil {
					count.Add(1)
				} else {
					_ = txn.Rollback(context.Background())
				}
				cloneBat.Close()
			}
		}
	}

	p, err := ants.NewPool(workerCount)
	require.NoError(t, err)
	defer p.Release()
	submit := func(n int, start <-chan struct{}) {
		for i := 0; i < n; i++ {
			wg.Add(1)
			if err := p.Submit(run(start, updatesPerWork)); err != nil {
				wg.Done()
				t.Fatalf("submit update: %v", err)
			}
		}
	}
	start := make(chan struct{})
	submit(workerCount, start)
	close(start)
	wg.Wait()
	require.NotZero(t, count.Load())

	t.Logf("count=%v", count.Load())

	getValueFn := func() {
		txn, rel := tae.GetRelation()
		defer txn.Rollback(ctx)
		v, _, err := rel.GetValueByFilter(context.Background(), filter, 1)
		require.NoError(t, err)
		got, ok := v.(uint32)
		require.True(t, ok)
		require.Equal(t, count.Load(), got)
		require.NoError(t, txn.Commit(context.Background()))
		t.Logf("GetV=%v, %s", v, txn.GetStartTS().ToString())
	}
	scanFn := func() {
		txn, rel := tae.GetRelation()
		defer txn.Rollback(ctx)
		it := rel.MakeObjectIt(false)
		defer it.Close()
		for it.Next() {
			blk := it.GetObject()
			for j := 0; j < blk.BlkCnt(); j++ {
				func() {
					var view *batch.BatchWithDeletes
					defer func() {
						if view != nil {
							view.Close()
						}
					}()
					err := blk.HybridScan(ctx, &view, uint16(j), []int{0}, engine.DefaultAllocator)
					require.NoError(t, err)
					// A block with no rows visible to this transaction is a valid
					// HybridScan result and does not allocate a batch.
					if view == nil {
						return
					}
					view.Compact()
					if view.Length() != 0 {
						t.Logf("block-%d, data=%s", j, vector.MoVectorToString(view.Vecs[0], view.Vecs[0].Length()))
					}
				}()
			}
		}
		require.NoError(t, txn.Commit(context.Background()))
	}

	for i := 0; i < 20; i++ {
		getValueFn()
		scanFn()

		tae.Restart(ctx)

		getValueFn()
		scanFn()
		start := make(chan struct{})
		submit(workerCount, start)
		close(start)
		wg.Wait()
	}
	getValueFn()
	scanFn()
	tae.Restart(ctx)
	getValueFn()
	scanFn()
	t.Log(tae.Catalog.SimplePPString(model.PPL3))
}

// append, delete, apppend, get start ts, compact, get active row
func TestGetActiveRow(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	txn, rel := tae.GetRelation()
	v := testutil.GetSingleSortKeyValue(bat, schema, 0)
	filter := handle.NewEQFilter(v)
	id, row, err := rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = rel.RangeDelete(id, row, row, handle.DT_Normal)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	assert.NoError(t, rel.Append(context.Background(), bat))
	assert.NoError(t, txn.Commit(context.Background()))

	_, rel = tae.GetRelation()
	{
		txn2, rel2 := tae.GetRelation()
		blk := testutil.GetOneObject(rel2).GetMeta().(*catalog.ObjectEntry)
		task, err := jobs.NewFlushTableTailTask(nil, txn2, []*catalog.ObjectEntry{blk}, nil, tae.Runtime)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)
		assert.NoError(t, txn2.Commit(context.Background()))
	}
	filter = handle.NewEQFilter(v)
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
}
func TestTransfer(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(5, 3)
	schema.Extra.BlockMaxRows = 100
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)

	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	filter := handle.NewEQFilter(bat.Vecs[3].GetValue(3))

	txn1, rel1 := tae.GetRelation()
	err := rel1.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)

	meta := rel1.GetMeta().(*catalog.TableEntry)
	err = tae.FlushTable(context.Background(), 0, meta.GetDB().ID, meta.ID,
		types.BuildTS(time.Now().UTC().UnixNano(), 0))
	assert.NoError(t, err)

	err = txn1.Commit(context.Background())
	// assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnRWConflict))
	assert.NoError(t, err)

	txn2, rel2 := tae.GetRelation()
	_, _, err = rel2.GetValueByFilter(context.Background(), filter, 3)
	t.Log(err)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
	v, _, err := rel2.GetValueByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[3].GetValue(4)), 2)
	expectV := bat.Vecs[2].GetValue(4)
	assert.Equal(t, expectV, v)
	assert.NoError(t, err)
	_ = txn2.Commit(context.Background())
}

func TestTransfer2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(5, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)

	bat := testutils.MockSchemaBatch(schema, 200)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	filter := handle.NewEQFilter(bat.Vecs[3].GetValue(3))

	txn1, rel1 := tae.GetRelation()
	err := rel1.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)

	tae.CompactBlocks(false)
	tae.MergeBlocks(false)

	err = txn1.Commit(context.Background())
	// assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnRWConflict))
	assert.NoError(t, err)

	txn2, rel2 := tae.GetRelation()
	_, _, err = rel2.GetValueByFilter(context.Background(), filter, 3)
	t.Log(err)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
	v, _, err := rel2.GetValueByFilter(context.Background(), handle.NewEQFilter(bat.Vecs[3].GetValue(4)), 2)
	expectV := bat.Vecs[2].GetValue(4)
	assert.Equal(t, expectV, v)
	assert.NoError(t, err)
	_ = txn2.Commit(context.Background())
}

func TestMergeBlocks3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(5, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 100)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	// flush to nblk
	{
		txn, rel := tae.GetRelation()
		blkMetas := testutil.GetAllBlockMetas(rel, false)
		tombstoneMetas := testutil.GetAllBlockMetas(rel, true)
		task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, tombstoneMetas, tae.DB.Runtime)
		assert.NoError(t, err)
		assert.NoError(t, task.OnExec(context.Background()))
		assert.NoError(t, txn.Commit(context.Background()))
	}

	filter15 := handle.NewEQFilter(bat.Vecs[3].GetValue(15))
	filter19 := handle.NewEQFilter(bat.Vecs[3].GetValue(19))
	filter18 := handle.NewEQFilter(bat.Vecs[3].GetValue(18))
	filter17 := handle.NewEQFilter(bat.Vecs[3].GetValue(17))
	// delete all rows in first blk in obj1 and the 5th,9th rows in blk2
	{
		txn, rel := tae.GetRelation()
		obj1 := testutil.GetOneObject(rel).GetMeta().(*catalog.ObjectEntry)
		objHandle, err := rel.GetObject(obj1.ID(), false)
		assert.NoError(t, err)

		var view *batch.BatchWithDeletes
		err = objHandle.Scan(ctx, &view, 0, []int{schema.GetColIdx(catalog.PhyAddrColumnName)}, engine.DefaultAllocator)
		assert.NoError(t, err)
		assert.NotNil(t, *view)
		pkDef := schema.GetPrimaryKey()
		var pkView *batch.BatchWithDeletes
		err = objHandle.Scan(ctx, &pkView, 0, []int{pkDef.Idx}, engine.DefaultAllocator)
		assert.NoError(t, err)
		err = rel.DeleteByPhyAddrKeys(view.Vecs[0], pkView.Vecs[0], handle.DT_Normal)
		assert.NoError(t, err)

		assert.NoError(t, rel.DeleteByFilter(context.Background(), filter15))
		assert.NoError(t, rel.DeleteByFilter(context.Background(), filter19))
		assert.NoError(t, txn.Commit(context.Background()))
	}

	// 1. merge first Object
	// 2. delete 7th row in blk2 during executing merge task
	// 3. delete 8th row in blk2 and commit that after merging, test transfer
	{
		del8txn, rel8 := tae.GetRelation()
		valrow8, null, err := rel8.GetValueByFilter(context.Background(), filter18, schema.GetColIdx(catalog.PhyAddrColumnName))
		assert.NoError(t, err)
		assert.False(t, null)

		del7txn, rel7 := tae.GetRelation()
		mergetxn, relm := tae.GetRelation()

		// merge first Object
		obj1 := testutil.GetOneObject(relm).GetMeta().(*catalog.ObjectEntry)
		assert.NoError(t, err)

		objsToMerge := []*catalog.ObjectEntry{obj1}
		task, err := jobs.NewMergeObjectsTask(nil, mergetxn, objsToMerge, tae.Runtime, 0, false)
		assert.NoError(t, err)
		assert.NoError(t, task.OnExec(context.Background()))

		// delete del7 after starting merge txn
		assert.NoError(t, rel7.DeleteByFilter(context.Background(), filter17))
		assert.NoError(t, del7txn.Commit(context.Background()))

		// commit merge, and it will carry del7 to the new block
		assert.NoError(t, mergetxn.Commit(context.Background()))

		// delete 8 row and it is expected to be transfered correctly
		rel8.DeleteByPhyAddrKey(valrow8)
		assert.NoError(t, del8txn.Commit(context.Background()))
	}

	// consistency check
	{
		var err error
		txn, rel := tae.GetRelation()
		_, _, err = rel.GetValueByFilter(context.Background(), filter15, 3)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
		_, _, err = rel.GetValueByFilter(context.Background(), filter17, 3)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
		_, _, err = rel.GetValueByFilter(context.Background(), filter18, 3)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
		_, _, err = rel.GetValueByFilter(context.Background(), filter19, 3)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))

		testutil.CheckAllColRowsByScan(t, rel, 86, true)
		assert.NoError(t, txn.Commit(context.Background()))
	}
}

func TestTransfer3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(5, 3)
	schema.Extra.BlockMaxRows = 100
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)

	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	filter := handle.NewEQFilter(bat.Vecs[3].GetValue(3))

	txn1, rel1 := tae.GetRelation()

	var err error
	err = rel1.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)

	meta := rel1.GetMeta().(*catalog.TableEntry)
	err = tae.FlushTable(context.Background(), 0, meta.GetDB().ID, meta.ID,
		types.BuildTS(time.Now().UTC().UnixNano(), 0))
	assert.NoError(t, err)

	err = rel1.Append(context.Background(), bat.Window(3, 1))
	assert.NoError(t, err)
	err = txn1.Commit(context.Background())
	assert.NoError(t, err)
}

func TestUpdate(t *testing.T) {
	t.Skip(any("This case crashes occasionally, is being fixed, skip it for now"))
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts2(nil, 5)
	// opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(5, 3)
	schema.Extra.BlockMaxRows = 100
	schema.Extra.ObjectMaxBlocks = 4
	tae.BindSchema(schema)

	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	require.NoError(t, vector.UpdateAny(bat.Vecs[2], 0, int32(0), false, bat.Vecs[2].MPool()))

	tae.CreateRelAndAppend(bat, true)

	var wg sync.WaitGroup

	var expectV atomic.Int32
	expectV.Store(bat.Vecs[2].GetValue(0).(int32))
	filter := handle.NewEQFilter(bat.Vecs[3].GetValue(0))
	updateFn := func() {
		defer wg.Done()
		txn, rel := tae.GetRelation()
		id, offset, err := rel.GetByFilter(context.Background(), filter)
		assert.NoError(t, err)
		v, _, err := rel.GetValue(id, offset, 2, false)
		assert.NoError(t, err)
		err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
		if err != nil {
			t.Logf("range delete %v, rollbacking", err)
			_ = txn.Rollback(context.Background())
			return
		}
		tuples := bat.CloneWindow(0, 1, engine.DefaultAllocator)
		defer tuples.Close()
		updatedV := v.(int32) + 1
		require.NoError(t, vector.UpdateAny(tuples.Vecs[2], 0, updatedV, false, tuples.Vecs[2].MPool()))
		err = rel.Append(context.Background(), tuples)
		assert.NoError(t, err)

		err = txn.Commit(context.Background())
		if err != nil {
			t.Logf("commit update %v", err)
		} else {
			expectV.CompareAndSwap(v.(int32), updatedV)
			t.Logf("%v committed", updatedV)
		}
	}
	p, _ := ants.NewPool(5)
	defer p.Release()
	loop := 1000
	for i := 0; i < loop; i++ {
		wg.Add(1)
		// updateFn()
		_ = p.Submit(updateFn)
	}
	wg.Wait()
	t.Logf("Final: %v", expectV.Load())
	{
		txn, rel := tae.GetRelation()
		v, _, err := rel.GetValueByFilter(context.Background(), filter, 2)
		assert.NoError(t, err)
		assert.Equal(t, v.(int32), expectV.Load())
		testutil.CheckAllColRowsByScan(t, rel, 1, true)
		assert.NoError(t, txn.Commit(context.Background()))
	}
}

func TestCollectDeletesAfterCKP(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(5, 3)
	schema.Name = "testupdate"
	schema.Extra.BlockMaxRows = 8192
	schema.Extra.ObjectMaxBlocks = 20
	tae.BindSchema(schema)

	bat := testutils.MockSchemaBatch(schema, 400)
	// write only one block by apply metaloc
	nobjid := objectio.NewObjectid()
	objName1 := objectio.BuildObjectNameWithObjectID(&nobjid)
	writer, err := ioutil.NewBlockWriterNew(tae.Runtime.Fs, objName1, 0, nil, false)
	assert.Nil(t, err)
	writer.SetPrimaryKey(3)
	_, err = writer.WriteBatch(bat.AsBatch())
	assert.Nil(t, err)
	blocks, _, err := writer.Sync(context.Background())
	assert.Nil(t, err)
	assert.Equal(t, 1, len(blocks))
	statsVec := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
	ss := writer.GetObjectStats()
	statsVec.MustAppendValue(ss[:], false)
	defer vector.ReleaseVector(statsVec)
	{
		txn, _ := tae.StartTxn(nil)
		txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
		db, err := testutil.CreateDatabase2(ctx, txn, "db")
		assert.NoError(t, err)
		tbl, err := testutil.CreateRelation2(ctx, txn, db, schema)
		assert.NoError(t, err)
		assert.NoError(t, tbl.AddDataFiles(context.Background(), statsVec))
		assert.NoError(t, txn.Commit(context.Background()))
	}

	updateFn := func(round, i, j int) {
		tuples := bat.CloneWindow(0, 1, engine.DefaultAllocator)
		defer tuples.Close()
		for x := i; x < j; x++ {
			txn, rel := tae.GetRelation()
			filter := handle.NewEQFilter(int64(x))
			id, offset, err := rel.GetByFilter(context.Background(), filter)
			assert.NoError(t, err)
			_, _, err = rel.GetValue(id, offset, 2, false)
			assert.NoError(t, err)
			err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
			if err != nil {
				t.Logf("range delete %v, rollbacking", err)
				_ = txn.Rollback(context.Background())
				return
			}
			require.NoError(t, vector.UpdateAny(tuples.Vecs[3], 0, int64(x), false, tuples.Vecs[3].MPool()))
			err = rel.Append(context.Background(), tuples)
			assert.NoError(t, err)
			assert.NoError(t, txn.Commit(context.Background()))
		}
		t.Logf("(%d, %d, %d) done", round, i, j)
	}
	updateFn(1, 100, 110)
	{
		txn, rel := tae.GetRelation()
		meta := testutil.GetOneTombstoneMeta(rel)
		batches := make(map[uint32]*batch.BatchWithDeletes)
		err := tables.RangeScanInMemoryByObject(ctx, meta, batches, types.TS{}, types.MaxTs(), engine.DefaultAllocator)
		assert.NoError(t, err)
		bat = batches[schema.Version]
		assert.Equal(t, 10, bat.Length())
		bat.Close()
		assert.NoError(t, txn.Commit(ctx))
	}
	logutil.Info(tae.Catalog.SimplePPString(3))
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemDBSchema, false)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemTableSchema, false)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemColumnSchema, false)
	tae.ForceLongCheckpoint()
	{
		txn, rel := tae.GetRelation()
		meta := testutil.GetOneTombstoneMeta(rel)
		assert.Equal(t, 10, int(meta.Rows()))
		assert.NoError(t, txn.Commit(ctx))
	}
	logutil.Info(tae.Catalog.SimplePPString(3))
	tae.Restart(ctx)
	logutil.Info(tae.Catalog.SimplePPString(3))
	{
		txn, rel := tae.GetRelation()
		meta := testutil.GetOneTombstoneMeta(rel)
		assert.Equal(t, 10, int(meta.Rows()))
		assert.NoError(t, txn.Commit(ctx))
	}
}

func TestAppendBat(t *testing.T) {
	p, _ := ants.NewPool(100)
	defer p.Release()
	var wg sync.WaitGroup

	schema := catalog.MockSchema(7, 2)
	bat := testutils.MockSchemaBatch(schema, 1000)
	defer bat.Close()

	run := func() {
		defer wg.Done()
		b := batch.NewBatchWithDeletesTypes(schema.Types(), engine.DefaultAllocator)
		defer b.Close()
		for i := 0; i < bat.Length(); i++ {
			w := bat.Window(i, 1)
			b.Extend(w)
		}
	}

	for i := 0; i < 200; i++ {
		wg.Add(1)
		_ = p.Submit(run)
	}
	wg.Wait()
}

func TestAlterRenameTbl(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(2, -1)
	schema.Name = "test"
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	schema.Constraint = []byte("start version")
	schema.Comment = "comment version"

	{
		var err error
		txn, _ := tae.StartTxn(nil)
		txn.CreateDatabase("xx", "", "")
		assert.NoError(t, txn.Commit(context.Background()))
		txn1, _ := tae.StartTxn(nil)
		txn2, _ := tae.StartTxn(nil)

		db, _ := txn1.GetDatabase("xx")
		_, err = db.CreateRelation(schema)
		assert.NoError(t, err)

		db1, _ := txn2.GetDatabase("xx")
		_, err = db1.CreateRelation(schema)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict))
		assert.NoError(t, txn1.Rollback(context.Background()))
		assert.NoError(t, txn2.Rollback(context.Background()))
	}

	txn, _ := tae.StartTxn(nil)
	db, _ := txn.CreateDatabase("db", "", "")
	created, _ := db.CreateRelation(schema)
	tid := created.ID()
	txn.Commit(context.Background())

	// concurrent create and in txn alter check
	txn0, _ := tae.StartTxn(nil)
	txn, _ = tae.StartTxn(nil)
	db, _ = txn.GetDatabase("db")
	tbl, _ := db.GetRelationByName("test") // 1002
	assert.NoError(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "test", "ultra-test")))
	_, err := db.GetRelationByName("test")
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	tbl, err = db.GetRelationByName("ultra-test")
	assert.NoError(t, err)
	assert.Equal(t, tid, tbl.ID())

	assert.NoError(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "ultra-test", "ultraman-test")))
	_, err = db.GetRelationByName("test")
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	_, err = db.GetRelationByName("ultra-test")
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	tbl, err = db.GetRelationByName("ultraman-test")
	assert.NoError(t, err)
	assert.Equal(t, tid, tbl.ID())

	// concurrent txn should see test
	txn1, _ := tae.StartTxn(nil)
	db, err = txn1.GetDatabase("db")
	assert.NoError(t, err)
	tbl, err = db.GetRelationByName("test")
	assert.NoError(t, err)
	assert.Equal(t, tid, tbl.ID())
	_, err = db.GetRelationByName("ultraman-test")
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	assert.NoError(t, txn1.Commit(context.Background()))

	assert.NoError(t, txn.Commit(context.Background()))

	txn2, _ := tae.StartTxn(nil)
	db, err = txn2.GetDatabase("db")
	assert.NoError(t, err)
	_, err = db.GetRelationByName("test")
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	_, err = db.GetRelationByName("ultra-test")
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	tbl, err = db.GetRelationByName("ultraman-test")
	assert.NoError(t, err)
	assert.Equal(t, tid, tbl.ID())

	assert.NoError(t, txn2.Commit(context.Background()))

	// should see test, not newest name
	db, err = txn0.GetDatabase("db")
	assert.NoError(t, err)
	_, err = db.GetRelationByName("ultraman-test")
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	_, err = db.GetRelationByName("ultra-test")
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	tbl, err = db.GetRelationByName("test")
	assert.NoError(t, err)
	assert.Equal(t, tid, tbl.ID())

	txn3, _ := tae.StartTxn(nil)
	db, _ = txn3.GetDatabase("db")
	rel, err := db.CreateRelation(schema)
	assert.NoError(t, err)
	assert.NotEqual(t, rel.ID(), tid)
	assert.NoError(t, txn3.Commit(context.Background()))

	t.Log(1, db.GetMeta().(*catalog.DBEntry).PrettyNameIndex())
	{
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("db")
		tbl, _ := db.GetRelationByName("test")
		assert.Error(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "unmatch", "yyyy")))
		assert.NoError(t, txn.Rollback(context.Background()))
	}
	// alter back to original schema
	{
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("db")
		tbl, _ := db.GetRelationByName("test")
		assert.NoError(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "test", "xx")))
		assert.NoError(t, txn.Commit(context.Background()))

		t.Log(2, db.GetMeta().(*catalog.DBEntry).PrettyNameIndex())
		txn, _ = tae.StartTxn(nil)
		db, _ = txn.GetDatabase("db")
		tbl, _ = db.GetRelationByName("xx")
		assert.NoError(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "xx", "test")))
		assert.NoError(t, txn.Commit(context.Background()))

		t.Log(3, db.GetMeta().(*catalog.DBEntry).PrettyNameIndex())
	}

	// rename duplicate and rollback
	{
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("db")
		schema.Name = "other"
		_, err := db.CreateRelation(schema)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))

		t.Log(4, db.GetMeta().(*catalog.DBEntry).PrettyNameIndex())
		txn, _ = tae.StartTxn(nil)
		db, _ = txn.GetDatabase("db")
		tbl, _ = db.GetRelationByName("test")
		assert.NoError(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "test", "toBeRollback1")))
		assert.NoError(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "toBeRollback1", "toBeRollback2")))
		assert.Error(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "toBeRollback2", "other"))) // duplicate
		assert.NoError(t, txn.Rollback(context.Background()))

		t.Log(5, db.GetMeta().(*catalog.DBEntry).PrettyNameIndex())
	}

	// test checkpoint replay with txn nil
	{
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("db")
		tbl, _ := db.GetRelationByName("test")
		assert.NoError(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "test", "newtest"))) // make test nodelist has no active node
		assert.NoError(t, txn.Commit(context.Background()))

		txn, _ = tae.StartTxn(nil)
		db, _ = txn.GetDatabase("db")
		tbl, _ = db.GetRelationByName("other")
		assert.NoError(t, tbl.AlterTable(context.TODO(), api.NewRenameTableReq(0, 0, "other", "test"))) // rename other to test, success
		assert.NoError(t, txn.Commit(context.Background()))
	}

	tae.Restart(ctx)

	txn, _ = tae.StartTxn(nil)
	db, _ = txn.GetDatabase("db")
	dbentry := db.GetMeta().(*catalog.DBEntry)
	t.Log(dbentry.PrettyNameIndex())
	assert.NoError(t, txn.Commit(context.Background()))

}

func TestAlterRenameTbl2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(2, -1)
	schema.Name = "t1"
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	schema.Constraint = []byte("start version")
	schema.Comment = "comment version"

	schema2 := schema.Clone()
	schema2.Name = "t1-copy-fefsfwafe"

	schema3 := schema.Clone()
	schema3.Name = "t1-copy-igmgibjtm"

	var oldId, newId uint64
	{
		var err error
		txn, _ := tae.StartTxn(nil)
		txn.CreateDatabase("xx", "", "")

		db, _ := txn.GetDatabase("xx")

		hdl, err := db.CreateRelation(schema)
		assert.NoError(t, err)
		oldId = hdl.ID()
		assert.NoError(t, txn.Commit(context.Background()))
	}

	{
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("xx")
		hdl, err := db.CreateRelation(schema2)
		assert.NoError(t, err)
		newId = hdl.ID()

		_, err = db.DropRelationByID(oldId)
		assert.NoError(t, err)

		newhdl, _ := db.GetRelationByID(newId)
		assert.NoError(t, newhdl.AlterTable(ctx, api.NewRenameTableReq(0, 0, "t1-copy-fefsfwafe", "t1")))
		assert.NoError(t, txn.Commit(context.Background()))

		dbentry := db.GetMeta().(*catalog.DBEntry)
		t.Log(dbentry.PrettyNameIndex())
	}

	{
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("xx")
		hdl, err := db.CreateRelation(schema3)
		assert.NoError(t, err)
		newId2 := hdl.ID()

		_, err = db.DropRelationByID(newId)
		assert.NoError(t, err)

		newhdl, _ := db.GetRelationByID(newId2)
		assert.NoError(t, newhdl.AlterTable(ctx, api.NewRenameTableReq(0, 0, "t1-copy-igmgibjtm", "t1")))
		assert.NoError(t, txn.Commit(context.Background()))

		dbentry := db.GetMeta().(*catalog.DBEntry)
		t.Log(dbentry.PrettyNameIndex())
		newId = newId2
	}

	tae.Restart(ctx)
	{
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("xx")
		dbentry := db.GetMeta().(*catalog.DBEntry)
		t.Log(dbentry.PrettyNameIndex())
		assert.NoError(t, txn.Commit(context.Background()))
	}

	{
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("xx")

		newhdl, _ := db.GetRelationByID(newId)
		assert.NoError(t, newhdl.AlterTable(ctx, api.NewRenameTableReq(0, 0, "t1", "t2")))
		assert.NoError(t, txn.Commit(context.Background()))

		dbentry := db.GetMeta().(*catalog.DBEntry)
		t.Log(dbentry.PrettyNameIndex())
	}
}

func TestAlterFakePk(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, -1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bats := testutils.MockSchemaBatch(schema, 12).Split(3)
	tae.CreateRelAndAppend(bats[0], true)

	var did, tid uint64
	var blkFp *model.ID
	{
		// add two cloumns
		txn, rel := tae.GetRelation()
		tid = rel.ID()
		d, _ := rel.GetDB()
		did = d.GetID()
		blkFp = testutil.GetOneObject(rel).Fingerprint()
		tblEntry := rel.GetMeta().(*catalog.TableEntry)
		err := rel.AlterTable(context.TODO(), api.NewAddColumnReq(0, 0, "add1", types.NewProtoType(types.T_int32), 1))
		assert.NoError(t, err)
		err = rel.AlterTable(context.TODO(), api.NewAddColumnReq(0, 0, "add2", types.NewProtoType(types.T_int64), 2))
		assert.NoError(t, err)
		t.Log(tblEntry.StringWithLevel(model.PPL2))
		assert.NoError(t, txn.Commit(context.Background()))
		assert.Equal(t, 2, tblEntry.MVCC.Depth())
	}

	{
		txn, rel := tae.GetRelation()
		obj, err := rel.GetObject(blkFp.ObjectID(), false)
		assert.NoError(t, err)
		err = rel.RangeDelete(obj.Fingerprint(), 1, 1, handle.DT_Normal)
		assert.NoError(t, err)
		err = rel.RangeDelete(obj.Fingerprint(), 3, 3, handle.DT_Normal)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}

	{
		txn, rel := tae.GetRelation()
		obj, err := rel.GetObject(blkFp.ObjectID(), false)
		assert.NoError(t, err)
		// check non-exist column foreach
		newSchema := obj.GetRelation().Schema(false)
		sels := &nulls.Nulls{}
		sels.Init(engine.DefaultAllocator)
		defer sels.Free()
		sels.Add(1)
		sels.Add(3)
		rows := make([]int, 0, 4)
		tbl := rel.GetMeta().(*catalog.TableEntry)
		var view *batch.BatchWithDeletes
		blkID := objectio.NewBlockidWithObjectID(obj.GetID(), 0)
		err = tables.HybridScanByBlock(ctx, tbl, txn, &view, newSchema.(*catalog.Schema), []int{1}, &blkID, engine.DefaultAllocator)
		require.NoError(t, err)
		require.NotNil(t, view)
		defer view.Close()
		require.Len(t, view.Vecs, 1)
		err = vector.ForeachRaw(view.Vecs[0], 0, view.Vecs[0].Length(), func(_ []byte, isNull bool, row int) error {
			if !sels.Contains(uint64(row)) {
				return nil
			}
			assert.True(t, isNull)
			rows = append(rows, row)
			return nil
		})

		require.NoError(t, err)
		assert.Equal(t, []int{1, 3}, rows)
		assert.NoError(t, txn.Commit(context.Background()))
	}

	t.Log(tae.Catalog.SimplePPString(3))
	resp, close, _ := logtail.HandleSyncLogTailReq(context.TODO(), new(dummyCpkGetter), tae.LogtailMgr, tae.Catalog, api.SyncLogTailReq{
		CnHave: totsp(types.BuildTS(0, 0)),
		CnWant: totsp(types.MaxTs()),
		Table:  &api.TableID{DbId: did, TbId: tid},
	}, true)

	defer close()
	assert.Equal(t, 4, len(resp.Commands)) // data object, tombstone object, date insert, data delete
	for i, cmd := range resp.Commands {
		t.Logf("command %d, table name %v, type %d", i, cmd.TableName, cmd.EntryType)
	}
	assert.Equal(t, api.Entry_DataObject, resp.Commands[0].EntryType)      // data insert
	assert.Equal(t, api.Entry_TombstoneObject, resp.Commands[1].EntryType) // data insert
	assert.Equal(t, api.Entry_Insert, resp.Commands[2].EntryType)          // data insert
	assert.Equal(t, api.Entry_Delete, resp.Commands[3].EntryType)          // data delete

	dataObjectBat, err := batch.ViewBinary(resp.Commands[0].Bat.Bytes())
	assert.NoError(t, err)
	tnDataObjectBat := batch.NewBatchWithDeletesOf(dataObjectBat)
	t.Log(resp.Commands[0].Attrs)
	assert.Equal(t, 10, len(tnDataObjectBat.Vecs))
	for _, v := range tnDataObjectBat.Vecs {
		assert.Equal(t, 1, v.Length())
	}

	tombstoneObjectBat, err := batch.ViewBinary(resp.Commands[1].Bat.Bytes())
	assert.NoError(t, err)
	tnTombstoneObjectBat := batch.NewBatchWithDeletesOf(tombstoneObjectBat)
	t.Log(resp.Commands[1].Attrs)
	assert.Equal(t, 10, len(tnTombstoneObjectBat.Vecs)) // 1 fake pk + 1 rowid + 1 committs
	for _, v := range tnTombstoneObjectBat.Vecs {
		assert.Equal(t, 1, v.Length())
	}

	insBat, err := batch.ViewBinary(resp.Commands[2].Bat.Bytes())
	assert.NoError(t, err)
	tnInsBat := batch.NewBatchWithDeletesOf(insBat)
	t.Log(resp.Commands[2].Attrs)
	assert.Equal(t, len(tnInsBat.Vecs), len(resp.Commands[2].Attrs))
	assert.Equal(t, 6, len(tnInsBat.Vecs)) // 3 col + 1 fake pk + 1 rowid + 1 committs
	for _, v := range tnInsBat.Vecs {
		assert.Equal(t, 4, v.Length())
	}
	t.Log(vector.MoVectorToString(tnInsBat.Vecs[slices.Index(resp.Commands[2].Attrs, pkgcatalog.FakePrimaryKeyColName)], 10))

	delBat, err := batch.ViewBinary(resp.Commands[3].Bat.Bytes())
	assert.NoError(t, err)
	tnDelBat := batch.NewBatchWithDeletesOf(delBat)
	assert.Equal(t, []string{
		objectio.TombstoneAttr_Rowid_Attr, objectio.TombstoneAttr_CommitTs_Attr,
		objectio.TombstoneAttr_PK_Attr, pkgcatalog.Row_ID,
	}, resp.Commands[3].Attrs)
	assert.Equal(t, 4, len(tnDelBat.Vecs)) // 1 fake pk + 1 rowid + 1 committs + tombstone rowID
	for _, v := range tnDelBat.Vecs {
		assert.Equal(t, 2, v.Length())
	}
	t.Log(vector.MoVectorToString(tnDelBat.Vecs[2], 10))

}

func TestAlterAutoIncrementSchemaCommitAndRollback(t *testing.T) {
	ctx := context.Background()

	tae := testutil.InitTestDB(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.AutoIncrOffset = 10
	testutil.CreateRelation(t, tae, testutil.DefaultTestDB, schema, true)

	txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
	initial := rel.Schema(false).(*catalog.Schema)
	require.Equal(t, uint64(10), initial.Extra.AutoIncrOffset)
	require.NoError(t, rel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, rel.ID(), 99, 1)))
	altered := rel.Schema(false).(*catalog.Schema)
	require.Equal(t, initial.Version+1, altered.Version)
	require.Equal(t, uint64(99), altered.Extra.AutoIncrOffset)
	require.NoError(t, txn.Commit(ctx))

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	committed := rel.Schema(false).(*catalog.Schema)
	committedVersion := committed.Version
	require.Equal(t, initial.Version+1, committedVersion)
	require.Equal(t, uint64(99), committed.Extra.AutoIncrOffset)
	require.NoError(t, txn.Commit(ctx))

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	require.NoError(t, rel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, rel.ID(), 123, 2)))
	uncommitted := rel.Schema(false).(*catalog.Schema)
	require.Equal(t, committedVersion+1, uncommitted.Version)
	require.Equal(t, uint64(123), uncommitted.Extra.AutoIncrOffset)
	require.NoError(t, txn.Rollback(ctx))

	txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
	afterRollback := rel.Schema(false).(*catalog.Schema)
	require.Equal(t, committedVersion, afterRollback.Version)
	require.Equal(t, uint64(99), afterRollback.Extra.AutoIncrOffset)
	require.NoError(t, txn.Commit(ctx))
}

type autoIncrEpochSetter interface {
	SetAutoIncrEpoch(uint32) error
}

func waitAutoIncrEpochBarrier(t *testing.T, ch <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}

func TestAutoIncrEpochCommitFence(t *testing.T) {
	ctx := context.Background()

	newEpochTable := func(t *testing.T) (*db.DB, *catalog.Schema, uint32) {
		t.Helper()
		tae := testutil.InitTestDB(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
		schema := catalog.MockSchemaAll(3, 1)
		testutil.CreateRelation(t, tae, testutil.DefaultTestDB, schema, true)

		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, rel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, rel.ID(), 10, 1)))
		require.NoError(t, txn.Commit(ctx))

		txn, rel = testutil.GetDefaultRelation(t, tae, schema.Name)
		version := rel.Schema(false).(*catalog.Schema).Extra.AutoIncrEpoch
		require.NotZero(t, version)
		require.NoError(t, txn.Commit(ctx))
		return tae, schema, version
	}

	appendWithEpoch := func(t *testing.T, tae *db.DB, schema *catalog.Schema, version uint32) txnif.AsyncTxn {
		t.Helper()
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, rel.(autoIncrEpochSetter).SetAutoIncrEpoch(version))
		bat := testutils.MockSchemaBatch(schema, 1)
		t.Cleanup(bat.Close)
		require.NoError(t, rel.Append(ctx, bat))
		return txn
	}

	t.Run("known initial zero retries after first alter", func(t *testing.T) {
		tae := testutil.InitTestDB(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
		defer tae.Close()
		schema := catalog.MockSchemaAll(3, 1)
		testutil.CreateRelation(t, tae, testutil.DefaultTestDB, schema, true)
		dmlTxn := appendWithEpoch(t, tae, schema, 0)

		alterTxn, alterRel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, alterRel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, alterRel.ID(), 10, 1)))
		require.NoError(t, alterTxn.Commit(ctx))
		err := dmlTxn.Commit(ctx)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	})

	t.Run("unknown initial zero fails closed after first alter", func(t *testing.T) {
		tae := testutil.InitTestDB(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
		defer tae.Close()
		schema := catalog.MockSchemaAll(3, 1)
		testutil.CreateRelation(t, tae, testutil.DefaultTestDB, schema, true)
		unknownTxn, unknownRel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, unknownRel.(autoIncrEpochSetter).SetAutoIncrEpoch(0))
		require.NoError(t, unknownTxn.MockIncWriteCnt())

		alterTxn, alterRel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, alterRel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, alterRel.ID(), 10, 1)))
		require.NoError(t, alterTxn.Commit(ctx))
		err := unknownTxn.Commit(ctx)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	})

	t.Run("matching version", func(t *testing.T) {
		tae, schema, version := newEpochTable(t)
		defer tae.Close()
		require.NoError(t, appendWithEpoch(t, tae, schema, version).Commit(ctx))
	})

	t.Run("same txn dml then alter", func(t *testing.T) {
		tae, schema, version := newEpochTable(t)
		defer tae.Close()
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, rel.(autoIncrEpochSetter).SetAutoIncrEpoch(version))
		bat := testutils.MockBatchWithOffset(schema.Types(), 1, 0)
		defer bat.Close()
		require.NoError(t, rel.Append(ctx, bat))
		_, _, err := rel.GetByFilter(ctx, handle.NewEQFilter(bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)))
		require.NoError(t, err)
		require.NoError(t, rel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, rel.ID(), 20, version+1)))
		require.NoError(t, txn.Commit(ctx))
	})

	t.Run("same txn alter then dml", func(t *testing.T) {
		tae, schema, version := newEpochTable(t)
		defer tae.Close()
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, rel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, rel.ID(), 20, version+1)))
		localEpoch := rel.Schema(false).(*catalog.Schema).Extra.AutoIncrEpoch
		require.Equal(t, version+1, localEpoch)
		require.NoError(t, rel.(autoIncrEpochSetter).SetAutoIncrEpoch(localEpoch))
		bat := testutils.MockBatchWithOffset(schema.Types(), 1, 0)
		defer bat.Close()
		require.NoError(t, rel.Append(ctx, bat))
		_, _, err := rel.GetByFilter(ctx, handle.NewEQFilter(bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)))
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
	})

	t.Run("same txn dml alter dml", func(t *testing.T) {
		tae, schema, version := newEpochTable(t)
		defer tae.Close()
		txn, rel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, rel.(autoIncrEpochSetter).SetAutoIncrEpoch(version))
		before := testutils.MockBatchWithOffset(schema.Types(), 1, 0)
		defer before.Close()
		require.NoError(t, rel.Append(ctx, before))
		require.NoError(t, rel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, rel.ID(), 20, version+1)))
		localEpoch := rel.Schema(false).(*catalog.Schema).Extra.AutoIncrEpoch
		require.Equal(t, version+1, localEpoch)
		require.NoError(t, rel.(autoIncrEpochSetter).SetAutoIncrEpoch(localEpoch))
		after := testutils.MockBatchWithOffset(schema.Types(), 1, 10)
		defer after.Close()
		require.NoError(t, rel.Append(ctx, after))
		_, _, err := rel.GetByFilter(ctx, handle.NewEQFilter(before.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)))
		require.NoError(t, err)
		_, _, err = rel.GetByFilter(ctx, handle.NewEQFilter(after.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)))
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
	})

	t.Run("committed newer schema retries", func(t *testing.T) {
		tae, schema, version := newEpochTable(t)
		defer tae.Close()
		dmlTxn := appendWithEpoch(t, tae, schema, version)

		alterTxn, alterRel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, alterRel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, alterRel.ID(), 20, version+1)))
		require.NoError(t, alterTxn.Commit(ctx))

		err := dmlTxn.Commit(ctx)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	})

	t.Run("alter prepared first is ordered before dml", func(t *testing.T) {
		tae, schema, version := newEpochTable(t)
		defer tae.Close()
		dmlTxn := appendWithEpoch(t, tae, schema, version)

		alterTxn, alterRel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, alterRel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, alterRel.ID(), 20, version+1)))
		alterPrepared, releaseAlter := make(chan struct{}), make(chan struct{})
		alterTxn.SetPrepareCommitFn(func(txn txnif.AsyncTxn) error {
			close(alterPrepared)
			<-releaseAlter
			return txn.GetStore().PrepareCommit()
		})
		alterResult := make(chan error, 1)
		go func() { alterResult <- alterTxn.Commit(ctx) }()
		waitAutoIncrEpochBarrier(t, alterPrepared, "ALTER prepare")

		dmlStarted := make(chan struct{})
		dmlResult := make(chan error, 1)
		go func() {
			close(dmlStarted)
			dmlResult <- dmlTxn.Commit(ctx)
		}()
		waitAutoIncrEpochBarrier(t, dmlStarted, "DML commit start")
		close(releaseAlter)

		require.NoError(t, <-alterResult)
		err := <-dmlResult
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	})

	t.Run("dml prepared first forces alter retry", func(t *testing.T) {
		tae, schema, version := newEpochTable(t)
		defer tae.Close()
		dmlTxn := appendWithEpoch(t, tae, schema, version)

		dmlPrepared, releaseDML := make(chan struct{}), make(chan struct{})
		dmlTxn.SetPrepareCommitFn(func(txn txnif.AsyncTxn) error {
			close(dmlPrepared)
			<-releaseDML
			return txn.GetStore().PrepareCommit()
		})
		dmlResult := make(chan error, 1)
		go func() { dmlResult <- dmlTxn.Commit(ctx) }()
		waitAutoIncrEpochBarrier(t, dmlPrepared, "DML prepare")

		alterTxn, alterRel := testutil.GetDefaultRelation(t, tae, schema.Name)
		require.NoError(t, alterRel.AlterTable(ctx, api.NewUpdateAutoIncrementReq(0, alterRel.ID(), 20, version+1)))
		alterStarted := make(chan struct{})
		alterResult := make(chan error, 1)
		go func() {
			close(alterStarted)
			alterResult <- alterTxn.Commit(ctx)
		}()
		waitAutoIncrEpochBarrier(t, alterStarted, "ALTER commit start")

		close(releaseDML)
		require.NoError(t, <-dmlResult)
		err := <-alterResult
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
	})
}

func TestAlterColumnAndFreeze(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(10, 5)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bats := testutils.MockSchemaBatch(schema, 8).Split(2)
	tae.CreateRelAndAppend(bats[0], true)

	{
		// test error in alter
		txn, rel := tae.GetRelation()
		tblEntry := rel.GetMeta().(*catalog.TableEntry)
		err := rel.AlterTable(context.TODO(), api.NewRemoveColumnReq(0, 0, 1, 10))
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
		assert.Equal(t, 2, tblEntry.MVCC.Depth())
		t.Log(tblEntry.StringWithLevel(model.PPL2))
		assert.NoError(t, txn.Rollback(context.Background()))
		// new node is clean
		assert.Equal(t, 1, tblEntry.MVCC.Depth())
	}

	txn0, rel0 := tae.GetRelation()
	db, err := rel0.GetDB()
	assert.NoError(t, err)
	did, tid := db.GetID(), rel0.ID()

	assert.NoError(t, rel0.Append(context.Background(), bats[1])) // in localObject

	txn, rel := tae.GetRelation()
	assert.NoError(t, rel.AlterTable(context.TODO(), api.NewAddColumnReq(0, 0, "xyz", types.NewProtoType(types.T_int32), 0)))
	assert.NoError(t, txn.Commit(context.Background()))

	require.Error(t, rel0.Append(context.Background(), nil)) // schema changed, error
	// Test variaous read on old schema
	testutil.CheckAllColRowsByScan(t, rel0, 8, false)

	filter := handle.NewEQFilter(uint16(3))
	id, row, err := rel0.GetByFilter(context.Background(), filter)
	filen, blkn := id.BlockID.Offsets() // first block
	assert.Equal(t, uint16(0), filen)
	assert.Equal(t, uint16(0), blkn)
	assert.Equal(t, uint32(3), row)
	assert.NoError(t, err)

	for _, col := range rel0.Schema(false).(*catalog.Schema).ColDefs {
		val, null, err := rel0.GetValue(id, 2, uint16(col.Idx), false)
		assert.NoError(t, err)
		assert.False(t, null)
		if col.IsPrimary() {
			assert.Equal(t, uint16(2), val.(uint16))
		}
	}
	require.Error(t, txn0.Commit(context.Background())) // scheam change, commit failed

	// GetValueByFilter() is combination of GetByFilter and GetValue
	// GetValueByPhyAddrKey is GetValue

	tae.Restart(ctx)

	txn, rel = tae.GetRelation()
	schema1 := rel.Schema(false).(*catalog.Schema)
	bats = testutils.MockSchemaBatch(schema1, 16).Split(4)
	assert.Error(t, rel.Append(context.Background(), bats[0])) // dup error
	assert.NoError(t, rel.Append(context.Background(), bats[1]))
	require.NoError(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	testutil.CheckAllColRowsByScan(t, rel, 8, false)
	it := rel.MakeObjectIt(false)
	var id2 *model.ID
	// there are 2 blocks, the first is freezed
	require.True(t, it.Next())
	id2 = it.GetObject().Fingerprint()
	require.True(t, it.Next())
	it.Close()

	for _, col := range rel.Schema(false).(*catalog.Schema).ColDefs {
		val, null, err := rel.GetValue(id, 3, uint16(col.Idx), false) // get first blk
		assert.NoError(t, err)
		if col.Name == "xyz" {
			assert.True(t, null) // fill null for the new column
		} else {
			assert.False(t, null)
		}
		if col.IsPrimary() {
			assert.Equal(t, uint16(3), val.(uint16))
		}

		val, null, err = rel.GetValue(id2, 3, uint16(col.Idx), false) // get second blk
		assert.NoError(t, err)
		assert.False(t, null)
		if col.IsPrimary() {
			assert.Equal(t, uint16(7), val.(uint16))
		}
	}
	txn.Commit(context.Background())

	// append to the second block
	txn, rel = tae.GetRelation()
	assert.NoError(t, rel.Append(context.Background(), bats[2]))
	assert.NoError(t, rel.Append(context.Background(), bats[3])) // new block and append 2 rows
	assert.NoError(t, txn.Commit(context.Background()))

	// remove and freeze
	txn, rel = tae.GetRelation()
	assert.NoError(t, rel.AlterTable(context.TODO(), api.NewRemoveColumnReq(0, 0, 9, 8))) // remove float mock_8
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	schema2 := rel.Schema(false).(*catalog.Schema)
	bats = testutils.MockSchemaBatch(schema2, 20).Split(5)
	assert.NoError(t, rel.Append(context.Background(), bats[4])) // new 4th block and append 4 blocks

	testutil.CheckAllColRowsByScan(t, rel, 20, true)
	assert.NoError(t, txn.Commit(context.Background()))

	t.Log(tae.Catalog.SimplePPString(3))

	resp, close, _ := logtail.HandleSyncLogTailReq(context.TODO(), new(dummyCpkGetter), tae.LogtailMgr, tae.Catalog, api.SyncLogTailReq{
		CnHave: totsp(types.BuildTS(0, 0)),
		CnWant: totsp(types.MaxTs()),
		Table:  &api.TableID{DbId: did, TbId: tid},
	}, true)

	assert.Equal(t, 4, len(resp.Commands)) // data object + 3 version insert
	bat0Attrs := resp.Commands[1].Attrs
	assert.Equal(t, 12, len(bat0Attrs))
	assert.Equal(t, "mock_9", bat0Attrs[2+schema.GetSeqnum("mock_9")])
	bat1Attrs := resp.Commands[2].Attrs
	assert.Equal(t, 13, len(bat1Attrs))
	assert.Equal(t, "mock_9", bat1Attrs[2+schema1.GetSeqnum("mock_9")])
	assert.Equal(t, "xyz", bat1Attrs[2+schema1.GetSeqnum("xyz")])
	bat2Attrs := resp.Commands[3].Attrs
	assert.Equal(t, 13, len(bat2Attrs))
	assert.Equal(t, "mock_9", bat2Attrs[2+schema1.GetSeqnum("mock_9")])
	assert.Equal(t, "mock_9", bat2Attrs[2+schema2.GetSeqnum("mock_9")])
	assert.Equal(t, "xyz", bat2Attrs[2+schema1.GetSeqnum("xyz")])
	assert.Equal(t, "xyz", bat2Attrs[2+schema2.GetSeqnum("xyz")])
	// Each entry decodes the way CN replays it, with one vector per attr that
	// holds the row count. A dropped column (mock_8 in the last batch) keeps
	// its position as an unnamed constant-null placeholder.
	placeholders := 0
	for _, cmd := range resp.Commands[1:] {
		decoded, err := batch.ViewBinary(cmd.Bat.Bytes())
		require.NoError(t, err)
		require.Equal(t, len(cmd.Attrs), len(decoded.Vecs))
		for i, attr := range cmd.Attrs {
			if attr == "" {
				placeholders++
				require.True(t, decoded.Vecs[i].IsConstNull())
				require.Equal(t, decoded.RowCount(), decoded.Vecs[i].Length())
			}
		}
	}
	require.Equal(t, 1, placeholders)
	close()
	logutil.Info(tae.Catalog.SimplePPString(model.PPL1))
}

func TestGlobalCheckpoint1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	options.WithCheckpointGlobalMinCount(1)(opts)
	options.WithGlobalVersionInterval(time.Millisecond * 10)(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	schema := catalog.MockSchemaAll(10, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 400)

	tae.CreateRelAndAppend2(bat, true)

	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	tae.Restart(ctx)
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	tae.CheckRowsByScan(400, true)

	testutils.WaitExpect(4000, func() bool {
		return tae.Wal.GetPenddingCnt() == 0
	})

	tae.Restart(ctx)
	tae.CheckRowsByScan(400, true)
}

func TestAppendAndGC(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	opts = config.WithQuickScanAndCKPOpts(opts)
	options.WithDisableGCCheckpoint()(opts)

	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	db := tae.DB

	db.MergeScheduler.PauseAll()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	schema1 := catalog.MockSchemaAll(13, 2)
	schema1.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2

	schema2 := catalog.MockSchemaAll(13, 2)
	schema2.Extra.BlockMaxRows = 10
	schema2.Extra.ObjectMaxBlocks = 2
	{
		txn, _ := db.StartTxn(nil)
		database, err := txn.CreateDatabase("db", "", "")
		assert.Nil(t, err)
		_, err = database.CreateRelation(schema1)
		assert.Nil(t, err)
		_, err = database.CreateRelation(schema2)
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}
	bat := testutils.MockSchemaBatch(schema1, int(schema1.Extra.BlockMaxRows*10-1))
	defer bat.Close()
	bats := bat.Split(bat.Length())

	pool, err := ants.NewPool(20)
	assert.Nil(t, err)
	defer pool.Release()
	var wg sync.WaitGroup

	for _, data := range bats {
		wg.Add(2)
		err = pool.Submit(testutil.AppendClosure(t, data, schema1.Name, db, &wg))
		assert.Nil(t, err)
		err = pool.Submit(testutil.AppendClosure(t, data, schema2.Name, db, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()
	testutil.WaitAllCheckpointsFinished(t, db)
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	logutil.Infof("start gc")
	assert.Equal(t, uint64(0), db.Runtime.Scheduler.GetPenddingLSNCnt())
	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	assert.Nil(t, err)
	testutils.WaitExpect(10000, func() bool {
		return db.DiskCleaner.GetCleaner().GetScanWaterMark() != nil
	})

}

func TestAppendAndGC2(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	opts = config.WithQuickScanAndCKPOpts(opts)
	opts.CheckpointCfg.MinCount = 3
	opts.CheckpointCfg.GlobalMinCount = 5
	opts.CheckpointCfg.IncrementalInterval = time.Millisecond * 10
	options.WithDisableGCCheckpoint()(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	db := tae.DB

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	schema1 := catalog.MockSchemaAll(13, 2)
	schema1.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2

	schema2 := catalog.MockSchemaAll(13, 2)
	schema2.Extra.BlockMaxRows = 10
	schema2.Extra.ObjectMaxBlocks = 2
	{
		txn, _ := db.StartTxn(nil)
		database, err := testutil.CreateDatabase2(ctx, txn, "db")
		require.NoError(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, database, schema1)
		require.NoError(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, database, schema2)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
	}
	bat := testutils.MockSchemaBatch(schema1, int(schema1.Extra.BlockMaxRows*10-1))
	defer bat.Close()
	bats := bat.Split(bat.Length())

	pool, err := ants.NewPool(20)
	assert.Nil(t, err)
	defer pool.Release()
	var wg sync.WaitGroup

	for _, data := range bats {
		wg.Add(2)
		err = pool.Submit(testutil.AppendClosure(t, data, schema1.Name, db, &wg))
		assert.Nil(t, err)
		err = pool.Submit(testutil.AppendClosure(t, data, schema2.Name, db, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()
	ckpCtx, cancel := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
	err = db.ForceCheckpoint(ckpCtx, db.TxnMgr.Now())
	cancel()
	require.NoError(t, err)
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	metaFile := db.BGCheckpointRunner.GetCheckpointMetaFiles()
	tae.Restart(ctx)
	db = tae.DB
	func() {
		replayTxn, err := db.StartTxn(nil)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, replayTxn.Rollback(ctx))
		}()
		replayDB, err := replayTxn.GetDatabase("db")
		require.NoError(t, err)
		replayRel1, err := replayDB.GetRelationByName(schema1.Name)
		require.NoError(t, err)
		replayRel2, err := replayDB.GetRelationByName(schema2.Name)
		require.NoError(t, err)
		testutil.CheckAllColRowsByScan(t, replayRel1, bat.Length(), false)
		testutil.CheckAllColRowsByScan(t, replayRel2, bat.Length(), false)
	}()
	files := make(map[string]struct{}, 0)
	loadFiles := func(group uint32, lsn uint64, payload []byte, typ uint16, info any) driver.ReplayEntryState {
		if group != wal.GroupFiles {
			return driver.RE_Nomal
		}
		vec := vector.NewVec(types.Type{}, mpool.MustNewZero())
		if err = vec.UnmarshalBinary(payload); err != nil {
			return driver.RE_Internal
		}
		for i := 0; i < vec.Length(); i++ {
			file := vec.GetStringAt(i)
			_, decodedFile := ioutil.TryDecodeTSRangeFile(file)
			if decodedFile.IsMetadataFile() {
				files[decodedFile.GetName()] = struct{}{}
			} else {
				files[file] = struct{}{}
			}
		}
		return driver.RE_Internal
	}
	dir := tae.Dir
	tae.Close()
	wal := wal.NewLocalHandle(dir, "wal", nil)
	err = wal.Replay(
		opts.Ctx,
		loadFiles,
		func() driver.ReplayMode {
			return driver.ReplayMode_ReplayForWrite
		},
		nil,
	)
	assert.Nil(t, err)
	assert.NotEqual(t, 0, len(files))
	for file := range metaFile {
		if _, ok := files[file]; !ok {
			panic(fmt.Sprintf("file %s not in meta files", file))
		}
		logutil.Infof("file %s in meta files", file)
	}

	// check gc meta files
	var gcFile bool
	for file := range files {
		if strings.Contains(file, "/gc_") && strings.Contains(file, ".ckp") {
			gcFile = true
			break
		}
	}
	if !gcFile {
		panic("gc meta files not found")
	}
}

func waitForScannedCheckpoint(
	t *testing.T,
	database *db.DB,
	target types.TS,
) *checkpoint.CheckpointEntry {
	t.Helper()
	var last atomic.Pointer[checkpoint.CheckpointEntry]
	require.Eventually(
		t,
		func() bool {
			entry := database.DiskCleaner.GetCleaner().GetScanWaterMark()
			last.Store(entry)
			if entry == nil {
				return false
			}
			end := entry.GetEnd()
			return end.GE(&target)
		},
		testutil.TestCheckpointTimeout,
		10*time.Millisecond,
		"disk cleaner did not scan through checkpoint target %s",
		target.ToString(),
	)
	return last.Load()
}

func appendSnapshotRecord(
	t *testing.T,
	database *db.DB,
	databaseName string,
	tableName string,
) types.TS {
	t.Helper()
	txn, err := database.StartTxn(nil)
	require.NoError(t, err)
	snapshot := txn.GetStartTS()

	vecTypes := []types.Type{
		types.T_uint64.ToType(),
		types.T_uint64.ToType(),
		types.T_int64.ToType(),
		types.T_enum.ToType(),
		types.T_uint64.ToType(),
		types.T_uint64.ToType(),
		types.T_uint64.ToType(),
		types.T_uint64.ToType(),
	}
	data := batch.NewBatchWithDeletesTypes(vecTypes, engine.DefaultAllocator)
	defer data.Close()
	data.Vecs[0].MustAppendValue(uint64(0), false)
	data.Vecs[1].MustAppendValue(uint64(0), false)
	data.Vecs[2].MustAppendValue(snapshot.Physical(), false)
	data.Vecs[3].MustAppendValue(types.Enum(1), false)
	data.Vecs[4].MustAppendValue(uint64(0), false)
	data.Vecs[5].MustAppendValue(uint64(0), false)
	data.Vecs[6].MustAppendValue(uint64(0), false)
	data.Vecs[7].MustAppendValue(uint64(0), false)

	dbHandle, err := txn.GetDatabase(databaseName)
	require.NoError(t, err)
	relation, err := dbHandle.GetRelationByName(tableName)
	require.NoError(t, err)
	require.NoError(t, relation.Append(context.Background(), data))
	require.NoError(t, txn.Commit(context.Background()))
	return snapshot
}

func appendBatchesConcurrently(
	t *testing.T,
	pool *ants.Pool,
	database *db.DB,
	batches []*batch.BatchWithDeletes,
	tableNames ...string,
) {
	t.Helper()
	var wg sync.WaitGroup
	for _, data := range batches {
		for _, tableName := range tableNames {
			wg.Add(1)
			require.NoError(t, pool.Submit(testutil.AppendClosure(t, data, tableName, database, &wg)))
		}
	}
	wg.Wait()
}

func TestSnapshotGC(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	opts = config.WithQuickScanAndCKPOpts(opts)
	options.WithDisableGCCheckpoint()(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	db := tae.DB

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	snapshotSchema := catalog.MockSnapShotSchema()
	snapshotSchema.Extra.BlockMaxRows = 2
	snapshotSchema.Extra.ObjectMaxBlocks = 1
	schema1 := catalog.MockSchemaAll(13, 2)
	schema1.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2

	schema2 := catalog.MockSchemaAll(13, 2)
	schema2.Name = "schema2"
	schema2.Extra.BlockMaxRows = 10
	schema2.Extra.ObjectMaxBlocks = 2
	schema3 := catalog.MockSchemaAll(13, 2)
	schema3.Extra.BlockMaxRows = 10
	schema3.Extra.ObjectMaxBlocks = 2
	schema4 := catalog.MockSchemaAll(13, 2)
	schema4.Extra.BlockMaxRows = 10
	schema4.Extra.ObjectMaxBlocks = 2
	var rele2, rel3, checkrel handle.Relation
	{
		txn, _ := db.StartTxn(nil)
		database, err := testutil.CreateDatabase2(ctx, txn, "db")
		assert.Nil(t, err)
		rele2, err = testutil.CreateRelation2(ctx, txn, database, schema1)
		assert.Nil(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, database, schema3)
		assert.Nil(t, err)
		checkrel, err = testutil.CreateRelation2(ctx, txn, database, schema2)
		assert.Nil(t, err)
		rel3, err = testutil.CreateRelation2(ctx, txn, database, snapshotSchema)
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}
	txn, _ := db.StartTxn(nil)
	catalogdb, err := txn.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	assert.Nil(t, err)
	tblHandle, err := catalogdb.GetRelationByID(pkgcatalog.MO_TABLES_ID)
	assert.Nil(t, err)
	packer := types.NewPacker()
	packer.EncodeUint32(schema2.AcInfo.TenantID)
	packer.EncodeStringType([]byte("db"))
	packer.EncodeStringType([]byte(schema2.Name))
	assert.Nil(t, err)
	filter := handle.NewEQFilter(packer.Bytes())
	err = tblHandle.UpdateByFilter(context.Background(), filter, 6, []byte("tsfsdfs"), false)
	assert.NoError(t, err)
	err = txn.Commit(context.Background())
	assert.Nil(t, err)
	packer2 := types.NewPacker()
	packer2.EncodeUint32(schema2.AcInfo.TenantID)
	packer2.EncodeStringType([]byte("db"))
	packer2.EncodeStringType([]byte("test2"))
	tuple, _, _, err := types.DecodeTuple(packer2.Bytes())
	assert.Nil(t, err)
	checkPK := tuple.ErrString(nil)
	assert.Nil(t, err)
	txn, _ = db.StartTxn(nil)
	catalogdb, err = txn.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	assert.Nil(t, err)
	tblHandle, err = catalogdb.GetRelationByID(pkgcatalog.MO_TABLES_ID)
	assert.Nil(t, err)
	err = tblHandle.UpdateByFilter(context.Background(), filter, 19, packer2.Bytes(), false)
	assert.Nil(t, err)
	packer.Close()
	packer2.Close()
	assert.Nil(t, txn.Commit(context.Background()))

	testutil.WaitAllCheckpointsFinished(t, db)
	db.DiskCleaner.GetCleaner().SetTid(rel3.ID())
	db.DiskCleaner.GetCleaner().DisableGC()
	bat := testutils.MockSchemaBatch(schema1, int(schema1.Extra.BlockMaxRows*10-1))
	defer bat.Close()
	bats := bat.Split(bat.Length())

	pool, err := ants.NewPool(20)
	require.NoError(t, err)
	defer pool.Release()

	// Establish an explicit snapshot boundary: objects from the first phase
	// must be visible at viewSnapshot, while objects from the second phase are
	// newer. The old test tried to obtain this ordering with wall-clock sleeps
	// racing a background goroutine.
	appendSnapshotRecord(t, db, "db", snapshotSchema.Name)
	midpoint := len(bats) / 2
	appendBatchesConcurrently(t, pool, db, bats[:midpoint], schema1.Name, schema3.Name)
	viewSnapshot := appendSnapshotRecord(t, db, "db", snapshotSchema.Name)
	appendBatchesConcurrently(t, pool, db, bats[midpoint:], schema1.Name, schema3.Name)
	appendSnapshotRecord(t, db, "db", snapshotSchema.Name)
	appendSnapshotRecord(t, db, "db", snapshotSchema.Name)
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	checkpointTarget := db.TxnMgr.Now()
	ckpCtx, cancel := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
	err = db.ForceCheckpoint(ckpCtx, checkpointTarget)
	cancel()
	require.NoError(t, err)
	db.DiskCleaner.GetCleaner().EnableGC()
	minMerged := waitForScannedCheckpoint(t, db, checkpointTarget)
	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	require.NoError(t, err)
	tae.RestartDisableGC(ctx)
	db = tae.DB
	require.Eventually(t, func() bool {
		if db.DiskCleaner.GetCleaner().GetScanWaterMark() == nil {
			return false
		}
		end := db.DiskCleaner.GetCleaner().GetScanWaterMark().GetEnd()
		minEnd := minMerged.GetEnd()
		return end.GE(&minEnd)
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond,
		"restarted disk cleaner did not scan through minimum merged checkpoint %s", minMerged.GetEnd().ToString())
	end := db.DiskCleaner.GetCleaner().GetScanWaterMark().GetEnd()
	minEnd := minMerged.GetEnd()
	require.True(t, end.GE(&minEnd))
	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	require.NoError(t, err)
	tbl := rele2.GetMeta().(*catalog.TableEntry)
	db2, err := db.Catalog.GetDatabaseByID(tbl.GetDB().ID)
	assert.NoError(t, err)
	tbl2, err := db2.GetTableEntryByID(tbl.ID)
	assert.NoError(t, err)
	db.BGCheckpointRunner.GetCheckpointMetaFiles()
	ckps, err := checkpoint.ListSnapshotCheckpoint(ctx, "", db.Opts.Fs, viewSnapshot, db.BGCheckpointRunner.GetCheckpointMetaFiles())
	assert.Nil(t, err)
	objects := make(map[string]struct{})
	tombstones := make(map[string]struct{})
	for _, ckp := range ckps {
		reader := logtail.NewCKPReaderWithTableID_V2(
			logtail.CheckpointCurrentVersion,
			ckp.GetLocation(),
			rele2.ID(),
			engine.DebugAllocator,
			tae.Opts.Fs,
		)
		err = reader.ReadMeta(ctx)
		assert.NoError(t, err)
		reader.ConsumeCheckpointWithTableID(
			ctx,
			func(ctx context.Context, fs fileservice.FileService, obj objectio.ObjectEntry, isTombstone bool) (err error) {
				if isTombstone {
					tombstones[obj.ObjectName().String()] = struct{}{}
				} else {
					objects[obj.ObjectName().String()] = struct{}{}
				}
				return
			},
		)
	}
	p := &catalog.LoopProcessor{}
	p.ObjectFn = func(oe *catalog.ObjectEntry) error {
		if oe.CreatedAt.GT(&viewSnapshot) {
			return nil
		}
		_, ok := objects[oe.ObjectName().String()]
		assert.True(t, ok)
		return nil
	}
	p.TombstoneFn = func(oe *catalog.ObjectEntry) error {
		if oe.CreatedAt.GT(&viewSnapshot) {
			return nil
		}
		_, ok := tombstones[oe.ObjectName().String()]
		assert.True(t, ok)
		return nil
	}
	err = tbl2.RecurLoop(p)
	assert.NoError(t, err)
	assert.True(t, checkPK == db.DiskCleaner.GetCleaner().GetTablePK(checkrel.ID()))

	require.NotNil(t, db.BGCheckpointRunner.GetCompacted(), "replay failure requires a compacted checkpoint")
	require.NoError(t, fault.AddFaultPoint(ctx, "replay error UT", ":::", "echo", 0, "test error", false))
	defer fault.RemoveFaultPoint(ctx, "replay error UT")
	hitsPoint := t.Name() + "/replay_error_hits"
	require.NoError(t, fault.AddFaultPoint(ctx, hitsPoint, ":::", "getcount", 0, "replay error UT", false))
	defer fault.RemoveFaultPoint(ctx, hitsPoint)
	tae.Restart(ctx)
	// A nil window before the asynchronous replay starts is not evidence that
	// a replay error discarded partially reconstructed state.
	require.NoError(t, tae.DiskCleaner.FlushQueue(ctx))
	hits, _, present := fault.TriggerFault(hitsPoint)
	require.True(t, present)
	require.Positive(t, hits, "checkpoint replay did not reach the injected error")
	require.Nil(t, tae.DiskCleaner.GetCleaner().GetScannedWindow())
}

func TestSnapshotMeta(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	opts = config.WithQuickScanAndCKPOpts(opts)
	options.WithDisableGCCheckpoint()(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	db := tae.DB
	db.MergeScheduler.PauseAll()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	snapshotSchema := catalog.MockSnapShotSchema()
	snapshotSchema.Extra.BlockMaxRows = 2
	snapshotSchema.Extra.ObjectMaxBlocks = 1
	snapshotSchema1 := catalog.MockSnapShotSchema()
	snapshotSchema1.Extra.BlockMaxRows = 2
	snapshotSchema1.Extra.ObjectMaxBlocks = 1
	snapshotSchema2 := catalog.MockSnapShotSchema()
	snapshotSchema2.Extra.BlockMaxRows = 2
	snapshotSchema2.Extra.ObjectMaxBlocks = 1
	var rel3, rel4, rel5 handle.Relation
	{
		txn, _ := db.StartTxn(nil)
		database, err := testutil.CreateDatabase2(ctx, txn, "db")
		assert.Nil(t, err)
		database2, err := testutil.CreateDatabase2(ctx, txn, "db2")
		assert.Nil(t, err)
		database3, err := testutil.CreateDatabase2(ctx, txn, "db3")
		assert.Nil(t, err)
		rel3, err = testutil.CreateRelation2(ctx, txn, database, snapshotSchema)
		assert.Nil(t, err)
		rel4, err = testutil.CreateRelation2(ctx, txn, database2, snapshotSchema1)
		assert.Nil(t, err)
		rel5, err = testutil.CreateRelation2(ctx, txn, database3, snapshotSchema2)
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
		db.DiskCleaner.GetCleaner().SetTid(rel3.ID())
		db.DiskCleaner.GetCleaner().SetTid(rel4.ID())
		db.DiskCleaner.GetCleaner().SetTid(rel5.ID())
	}
	//db.DiskCleaner.GetCleaner().DisableGC()

	testutil.WaitAllCheckpointsFinished(t, db)
	tae.Restart(ctx)
	db = tae.DB
	db.DiskCleaner.GetCleaner().DisableGC()
	snapshots := make([]int64, 0)
	// Begin after GC is disabled; older history may already have been collected.
	// Nanosecond offsets provide distinct ordered metadata values without sleeps.
	firstSnapshot := time.Now().UTC().UnixNano()
	for i := 0; i < 10; i++ {
		snapshots = append(snapshots, firstSnapshot+int64(i))
	}
	for i, snapshot := range snapshots {
		vecTypes := []types.Type{types.T_uint64.ToType(),
			types.T_uint64.ToType(), types.T_int64.ToType(),
			types.T_enum.ToType(), types.T_uint64.ToType(), types.T_uint64.ToType(),
			types.T_uint64.ToType(), types.T_uint64.ToType()}
		data1 := batch.NewBatchWithDeletesTypes(vecTypes, engine.DefaultAllocator)
		data1.Vecs[0].MustAppendValue(uint64(0), false)
		data1.Vecs[1].MustAppendValue(uint64(0), false)
		data1.Vecs[2].MustAppendValue(snapshot, false)
		if i == 0 {
			data1.Vecs[3].MustAppendValue(types.Enum(2), false)
		} else {
			data1.Vecs[3].MustAppendValue(types.Enum(1), false)
		}
		data1.Vecs[4].MustAppendValue(uint64(0), false)
		data1.Vecs[5].MustAppendValue(uint64(0), false)
		data1.Vecs[6].MustAppendValue(uint64(0), false)
		data1.Vecs[7].MustAppendValue(uint64(0), false)
		txn1, _ := db.StartTxn(nil)
		var database handle.Database
		var id uint64
		if i%3 == 0 {
			id = rel3.ID()
			database, _ = txn1.GetDatabase("db")
		} else if i%3 == 1 {
			id = rel4.ID()
			database, _ = txn1.GetDatabase("db2")
		} else {
			id = rel5.ID()
			database, _ = txn1.GetDatabase("db3")
		}
		rel, _ := database.GetRelationByID(id)
		err := rel.Append(context.Background(), data1)
		data1.Close()
		assert.Nil(t, err)
		assert.Nil(t, txn1.Commit(context.Background()))
	}
	testutil.WaitAllCheckpointsFinished(t, db)
	checkpointTarget := db.TxnMgr.Now()
	tae.ForceCheckpoint()
	db.DiskCleaner.GetCleaner().EnableGC()
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	minMerged := waitForScannedCheckpoint(t, db, checkpointTarget)

	assert.NotNil(t, minMerged)
	snaps, err := db.DiskCleaner.GetCleaner().GetSnapshots()
	assert.Nil(t, err)
	assert.Equal(t, len(snapshots), len(snaps.ToTsList()))
	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	assert.Nil(t, err)
	tae.RestartDisableGC(ctx)
	db = tae.DB
	waitForScannedCheckpoint(t, db, minMerged.GetEnd())
	snaps, err = db.DiskCleaner.GetCleaner().GetSnapshots()
	assert.Nil(t, err)
	assert.Equal(t, len(snapshots), len(snaps.ToTsList()))
	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	assert.Nil(t, err)
}

func TestPitrMeta(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	opts = config.WithQuickScanAndCKPOpts(opts)
	options.WithDisableGCCheckpoint()(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	db := tae.DB
	db.MergeScheduler.PauseAll()

	fault.Enable()
	defer fault.Disable()
	rmFn, err2 := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err2)
	defer rmFn()

	pitrSchema := catalog.NewEmptySchema("mo_pitr")

	constraintDef := &engine.ConstraintDef{
		Cts: make([]engine.Constraint, 0),
	}

	pitrSchema.AppendCol("col0", types.T_varchar.ToType())
	pitrSchema.AppendCol("col1", types.T_varchar.ToType())
	pitrSchema.AppendCol("col2", types.T_uint64.ToType())
	pitrSchema.AppendCol("col3", types.T_uint64.ToType())
	pitrSchema.AppendCol("col4", types.T_uint64.ToType())
	pitrSchema.AppendPKCol("col5", types.T_varchar.ToType(), 0)
	pkConstraint := &engine.PrimaryKeyDef{
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: "col5",
			Names:       []string{"col5"},
		},
	}
	constraintDef.Cts = append(constraintDef.Cts, pkConstraint)
	pitrSchema.AppendCol("col6", types.T_uint64.ToType())
	pitrSchema.AppendCol("col7", types.T_varchar.ToType())
	pitrSchema.AppendCol("col8", types.T_varchar.ToType())
	pitrSchema.AppendCol("col9", types.T_varchar.ToType())
	pitrSchema.AppendCol("col10", types.T_uint64.ToType())
	pitrSchema.AppendCol("col11", types.T_uint8.ToType())
	pitrSchema.AppendCol("col12", types.T_varchar.ToType())
	pitrSchema.Constraint, _ = constraintDef.MarshalBinary()
	pitrSchema.ColDefs[len(pitrSchema.ColDefs)-1].NullAbility = true

	_ = pitrSchema.Finalize(false)
	pitrSchema.Extra.BlockMaxRows = 2
	pitrSchema.Extra.ObjectMaxBlocks = 2
	schema1 := catalog.MockSchemaAll(13, 2)
	schema1.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2
	var rel3 handle.Relation
	var database, database2 handle.Database
	var err error
	{
		txn, _ := db.StartTxn(nil)
		database, err = txn.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
		assert.Nil(t, err)
		rel3, err = testutil.CreateRelation2(ctx, txn, database, pitrSchema)
		assert.Nil(t, err)
		database2, err = testutil.CreateDatabase2(ctx, txn, "db")
		assert.Nil(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, database2, schema1)
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}
	vecTypes := []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType(),
		types.T_uint64.ToType(), types.T_uint64.ToType(), types.T_uint64.ToType(),
		types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_varchar.ToType(),
		types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_uint64.ToType(),
		types.T_uint8.ToType(), types.T_varchar.ToType()}
	appendPitr := func(name string, id uint64) {
		for i := 0; i < 4; i++ {
			data := batch.NewBatchWithDeletesTypes(vecTypes, engine.DefaultAllocator)
			data.Vecs[0].MustAppendValue([]byte("db"), false)
			data.Vecs[1].MustAppendValue([]byte("rel"), false)
			data.Vecs[2].MustAppendValue(uint64(0), false)
			data.Vecs[3].MustAppendValue(uint64(0), false)
			data.Vecs[4].MustAppendValue(uint64(0), false)
			if i == 0 {
				data.Vecs[5].MustAppendValue([]byte("cluster"), false)
				data.Vecs[10].MustAppendValue(uint64(0), false)
				data.Vecs[11].MustAppendValue(uint8(1), false)
				data.Vecs[12].MustAppendValue([]byte("h"), false)
			} else if i == 1 {
				data.Vecs[5].MustAppendValue([]byte("account"), false)
				data.Vecs[10].MustAppendValue(uint64(0), false)
				data.Vecs[11].MustAppendValue(uint8(2), false)
				data.Vecs[12].MustAppendValue([]byte("h"), false)
			} else if i == 2 {
				data.Vecs[5].MustAppendValue([]byte("database"), false)
				data.Vecs[10].MustAppendValue(uint64(database2.GetID()), false)
				data.Vecs[11].MustAppendValue(uint8(3), false)
				data.Vecs[12].MustAppendValue([]byte("h"), false)
			} else {
				data.Vecs[5].MustAppendValue([]byte("table"), false)
				data.Vecs[10].MustAppendValue(uint64(rel3.ID()), false)
				data.Vecs[11].MustAppendValue(uint8(4), false)
				data.Vecs[12].MustAppendValue([]byte("h"), false)
			}
			data.Vecs[6].MustAppendValue(uint64(0), false)
			data.Vecs[7].MustAppendValue([]byte("varchar"), false)
			data.Vecs[8].MustAppendValue([]byte("varchar"), false)
			data.Vecs[9].MustAppendValue([]byte("varchar"), false)
			txn1, _ := db.StartTxn(nil)
			database, _ = txn1.GetDatabase(name)
			rel, _ := database.GetRelationByID(id)
			err = rel.Append(context.Background(), data)
			data.Close()
			assert.Nil(t, err)
			assert.Nil(t, txn1.Commit(context.Background()))
		}
	}
	appendPitr("mo_catalog", rel3.ID())
	bat := testutils.MockSchemaBatch(schema1, int(schema1.Extra.BlockMaxRows*10-1))
	defer bat.Close()
	bats := bat.Split(bat.Length())
	pool, err := ants.NewPool(20)
	assert.Nil(t, err)
	defer pool.Release()
	var wg sync.WaitGroup
	for _, data1 := range bats {
		wg.Add(1)
		err = pool.Submit(testutil.AppendClosure(t, data1, schema1.Name, db, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()
	testutil.WaitAllCheckpointsFinished(t, db)

	txn, err := db.StartTxn(nil)
	require.NoError(t, err)
	db1, err := txn.GetDatabase("mo_catalog")
	assert.NoError(t, err)
	rel, err := db1.GetRelationByName(pitrSchema.Name)
	assert.NoError(t, err)
	filter := handle.NewEQFilter([]byte("cluster"))
	id, offset, err := rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	_, _, err = rel.GetValue(id, offset, 5, false)
	assert.NoError(t, err)
	err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
	if err != nil {
		require.NoError(t, txn.Rollback(ctx))
	}
	require.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	testutil.WaitAllCheckpointsFinished(t, db)
	txn, err = db.StartTxn(nil)
	require.NoError(t, err)
	db1, err = txn.GetDatabase("mo_catalog")
	assert.NoError(t, err)
	rel, err = db1.GetRelationByName(pitrSchema.Name)
	assert.NoError(t, err)
	filter = handle.NewEQFilter([]byte("account"))
	id, offset, err = rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	_, _, err = rel.GetValue(id, offset, 5, false)
	assert.NoError(t, err)
	err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
	if err != nil {
		require.NoError(t, txn.Rollback(ctx))
	}
	require.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	testutil.WaitAllCheckpointsFinished(t, db)
	checkpointTarget := db.TxnMgr.Now()
	tae.ForceCheckpoint()
	cfg, err := db.BGCheckpointRunner.DisableCheckpoint(ctx)
	assert.NoError(t, err)
	db.DiskCleaner.GetCleaner().EnableGC()
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	minMerged := waitForScannedCheckpoint(t, db, checkpointTarget)

	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	assert.Nil(t, err)
	assert.NotNil(t, minMerged)
	pitr, err := db.DiskCleaner.GetCleaner().GetPITRs()
	assert.Nil(t, err)
	// A default PITR object already has one empty cluster slot, so a nonempty
	// flattened list does not prove that persisted metadata was reconstructed.
	require.Empty(t, pitr.GetSnapshotsByLevel(logtail.PitrLevelAccount, 0))
	clusterPitr := pitr.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)
	require.Len(t, clusterPitr, 1)
	require.True(t, clusterPitr[0].IsEmpty(), "deleted cluster row must not protect data")
	dbPitr := pitr.GetSnapshotsByLevel(logtail.PitrLevelDatabase, database2.GetID())
	require.Len(t, dbPitr, 1)
	require.False(t, dbPitr[0].IsEmpty())
	tablePitr := pitr.GetSnapshotsByLevel(logtail.PitrLevelTable, rel3.ID())
	require.Len(t, tablePitr, 1)
	require.False(t, tablePitr[0].IsEmpty())
	tae.Restart(ctx)
	db = tae.DB
	waitForScannedCheckpoint(t, db, minMerged.GetEnd())
	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	assert.Nil(t, err)
	db.BGCheckpointRunner.EnableCheckpoint(cfg)
	txn, err = db.StartTxn(nil)
	require.NoError(t, err)
	database, err = txn.GetDatabase("db")
	require.NoError(t, err)
	rel5, err := testutil.CreateRelation2(ctx, txn, database, pitrSchema)
	if err != nil {
		require.NoError(t, txn.Rollback(ctx))
	}
	require.NoError(t, err)
	require.NoError(t, txn.Commit(ctx))
	appendPitr("db", rel5.ID())
	checkpointTarget = db.TxnMgr.Now()
	tae.ForceCheckpoint()
	waitForScannedCheckpoint(t, db, checkpointTarget)
	pitr, err = db.DiskCleaner.GetCleaner().GetPITRs()
	require.NoError(t, err)
	// Only mo_catalog.mo_pitr owns retention metadata. The same-name table in
	// a user database must not resurrect deleted scopes after restart.
	clusterPitr = pitr.GetSnapshotsByLevel(logtail.PitrLevelCluster, 0)
	require.Len(t, clusterPitr, 1)
	require.True(t, clusterPitr[0].IsEmpty())
	require.Empty(t, pitr.GetSnapshotsByLevel(logtail.PitrLevelAccount, 0))
	dbPitr = pitr.GetSnapshotsByLevel(logtail.PitrLevelDatabase, database2.GetID())
	require.Len(t, dbPitr, 1)
	require.False(t, dbPitr[0].IsEmpty())
	tablePitr = pitr.GetSnapshotsByLevel(logtail.PitrLevelTable, rel3.ID())
	require.Len(t, tablePitr, 1)
	require.False(t, tablePitr[0].IsEmpty())
}

func TestIscpMeta(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	opts = config.WithQuickScanAndCKPOpts(opts)
	options.WithDisableGCCheckpoint()(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	db := tae.DB
	db.MergeScheduler.PauseAll()

	fault.Enable()
	defer fault.Disable()
	rmFn, err2 := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err2)
	defer rmFn()

	// Create ISCP schema based on mo_iscp_log table structure
	iscpSchema := catalog.NewEmptySchema("mo_iscp_log")

	constraintDef := &engine.ConstraintDef{
		Cts: make([]engine.Constraint, 0),
	}

	// Define schema according to mo_iscp_log DDL
	iscpSchema.AppendCol("account_id", types.T_uint32.ToType())     // account_id INT UNSIGNED NOT NULL
	iscpSchema.AppendCol("table_id", types.T_uint64.ToType())       // table_id BIGINT UNSIGNED NOT NULL
	iscpSchema.AppendPKCol("job_name", types.T_varchar.ToType(), 0) // job_name VARCHAR NOT NULL
	iscpSchema.AppendCol("job_id", types.T_uint64.ToType())         // job_id BIGINT UNSIGNED NOT NULL
	iscpSchema.AppendCol("job_spec", types.T_json.ToType())         // job_spec JSON NOT NULL
	iscpSchema.AppendCol("job_state", types.T_uint8.ToType())       // job_state TINYINT NOT NULL
	iscpSchema.AppendCol("watermark", types.T_varchar.ToType())     // watermark VARCHAR NOT NULL
	iscpSchema.AppendCol("job_status", types.T_json.ToType())       // job_status JSON NOT NULL
	iscpSchema.AppendCol("create_at", types.T_varchar.ToType())     // create_at TIMESTAMP NOT NULL
	iscpSchema.AppendCol("drop_at", types.T_varchar.ToType())       // drop_at TIMESTAMP NULL

	// Create composite primary key: (account_id, table_id, job_name, job_id)
	pkConstraint := &engine.PrimaryKeyDef{
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: "job_name",
			Names:       []string{"job_name"},
		},
	}
	constraintDef.Cts = append(constraintDef.Cts, pkConstraint)
	iscpSchema.Constraint, _ = constraintDef.MarshalBinary()

	// Allow drop_at to be NULL
	iscpSchema.ColDefs[len(iscpSchema.ColDefs)-1].NullAbility = true

	_ = iscpSchema.Finalize(false)
	iscpSchema.Extra.BlockMaxRows = 2
	iscpSchema.Extra.ObjectMaxBlocks = 2

	// Create test table schema
	testSchema := catalog.MockSchemaAll(13, 2)
	testSchema.Extra.BlockMaxRows = 10
	testSchema.Extra.ObjectMaxBlocks = 2

	var iscpRel handle.Relation
	var database, testDatabase handle.Database
	var testRel handle.Relation
	var err error

	// Setup database and relations
	{
		txn, _ := db.StartTxn(nil)
		database, err = txn.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
		assert.Nil(t, err)

		// Create ISCP table in mo_catalog
		iscpRel, err = testutil.CreateRelation2(ctx, txn, database, iscpSchema)
		assert.Nil(t, err)

		// Create test database and table
		testDatabase, err = testutil.CreateDatabase2(ctx, txn, "db")
		assert.Nil(t, err)
		testRel, err = testutil.CreateRelation2(ctx, txn, testDatabase, testSchema)
		assert.Nil(t, err)

		assert.Nil(t, txn.Commit(context.Background()))
	}

	// Helper function to append ISCP records
	jobSpec, err := types.ParseStringToByteJson(`{"type":"backup","interval":"1h"}`)
	require.NoError(t, err)
	jobStatus, err := types.ParseStringToByteJson(`{"status":"running"}`)
	require.NoError(t, err)
	jobSpecBytes, err := types.EncodeJson(jobSpec)
	require.NoError(t, err)
	jobStatusBytes, err := types.EncodeJson(jobStatus)
	require.NoError(t, err)
	appendIscpRecord := func(accountID uint32, tableID uint64, jobName string, jobID uint64, watermark string, isDropped bool) {

		vecTypes := []types.Type{
			types.T_uint32.ToType(), types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_uint64.ToType(),
			types.T_json.ToType(), types.T_uint8.ToType(), types.T_varchar.ToType(), types.T_json.ToType(),
			types.T_varchar.ToType(), types.T_varchar.ToType(),
		}

		data := batch.NewBatchWithDeletesTypes(vecTypes, engine.DefaultAllocator)
		defer data.Close()

		data.Vecs[0].MustAppendValue(accountID, false)                           // account_id
		data.Vecs[1].MustAppendValue(tableID, false)                             // table_id
		data.Vecs[2].MustAppendValue([]byte(jobName), false)                     // job_name
		data.Vecs[3].MustAppendValue(jobID, false)                               // job_id
		data.Vecs[4].MustAppendValue(jobSpecBytes, false)                        // job_spec
		data.Vecs[5].MustAppendValue(uint8(1), false)                            // job_state (active)
		data.Vecs[6].MustAppendValue([]byte(watermark), false)                   // watermark
		data.Vecs[7].MustAppendValue(jobStatusBytes, false)                      // job_status
		data.Vecs[8].MustAppendValue([]byte(tae.TxnMgr.Now().ToString()), false) // create_at

		if isDropped {
			data.Vecs[9].MustAppendValue([]byte(tae.TxnMgr.Now().ToString()), false) // drop_at (not null for dropped jobs)
		} else {
			data.Vecs[9].MustAppendValue(nil, true) // drop_at (null for active jobs)
		}

		txn, _ := db.StartTxn(nil)
		database, _ := txn.GetDatabase("mo_catalog")
		rel, _ := database.GetRelationByID(iscpRel.ID())
		err := rel.Append(context.Background(), data)
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}

	// Add multiple ISCP records with different watermarks for the same table
	// Testing the "take minimum timestamp" logic
	testTableID := testRel.ID()

	now := time.Now()
	// Create test timestamps using types.TS
	ts1 := types.BuildTS(now.Add(-time.Duration(2)*time.Minute).UnixNano(), 0)       // Earlier watermark
	ts2 := types.BuildTS(now.Add(-3*time.Minute).UnixNano(), 0)                      // Earlier deleted watermark
	ts3 := types.BuildTS(now.Add(-time.Duration(10)*time.Millisecond).UnixNano(), 0) // Later active watermark
	ts4 := types.BuildTS(now.Add(-4*time.Minute).UnixNano(), 0)                      // Earlier dropped job (must be ignored)
	ts5 := types.BuildTS(now.Add(-time.Duration(1)*time.Second).UnixNano(), 0)       // Other table
	ts6 := types.BuildTS(now.Add(-time.Duration(50)*time.Nanosecond).UnixNano(), 0)  // Account1 backup
	ts7 := types.BuildTS(now.Add(-3*time.Minute).UnixNano(), 0)                      // New earliest watermark after restart

	appendIscpRecord(0, testTableID, "backup_job_1", 1001, ts1.ToString(), false) // Earlier watermark
	appendIscpRecord(0, testTableID, "backup_job_2", 1002, ts2.ToString(), false) // Earlier deleted watermark
	appendIscpRecord(0, testTableID, "backup_job_3", 1003, ts3.ToString(), false) // Later active watermark
	appendIscpRecord(0, testTableID, "dropped_job", 1004, ts4.ToString(), true)   // Earlier dropped job (must be ignored)

	// Add records for different tables
	appendIscpRecord(0, testTableID+1, "other_backup", 2001, ts5.ToString(), false)
	appendIscpRecord(1, testTableID, "account1_backup", 3001, ts6.ToString(), false)

	// Insert test data into the test table
	testBat := testutils.MockSchemaBatch(testSchema, int(testSchema.Extra.BlockMaxRows*5-1))
	defer testBat.Close()
	testBats := testBat.Split(testBat.Length())

	pool, err := ants.NewPool(20)
	assert.Nil(t, err)
	defer pool.Release()

	var wg sync.WaitGroup
	for _, dataBatch := range testBats {
		wg.Add(1)
		err = pool.Submit(testutil.AppendClosure(t, dataBatch, testSchema.Name, db, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()

	// Wait for checkpoints to finish
	testutil.WaitAllCheckpointsFinished(t, db)

	// Test deletion of ISCP records
	{
		txn, err := db.StartTxn(nil)
		require.NoError(t, err)
		db1, err := txn.GetDatabase("mo_catalog")
		assert.NoError(t, err)
		rel, err := db1.GetRelationByName(iscpSchema.Name)
		assert.NoError(t, err)

		// Delete one of the backup jobs by setting drop_at
		filter := handle.NewEQFilter([]byte("backup_job_2"))
		id, offset, err := rel.GetByFilter(context.Background(), filter)
		assert.NoError(t, err)
		_, _, err = rel.GetValue(id, offset, 5, false)
		assert.NoError(t, err)
		// Update the record to mark it as dropped
		err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
		if err != nil {
			require.NoError(t, txn.Rollback(ctx))
		}
		require.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}

	// Wait for checkpoints to finish after deletion
	testutil.WaitAllCheckpointsFinished(t, db)

	// Enable GC and test ISCP functionality
	checkpointTarget := db.TxnMgr.Now()
	tae.ForceCheckpoint()
	cfg, err := db.BGCheckpointRunner.DisableCheckpoint(ctx)
	assert.NoError(t, err)
	db.DiskCleaner.GetCleaner().EnableGC()

	t.Log(tae.Catalog.SimplePPString(model.PPL1))

	minMerged := waitForScannedCheckpoint(t, db, checkpointTarget)

	// Test ISCP functionality
	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	assert.Nil(t, err)
	assert.NotNil(t, minMerged)

	// Get ISCP information
	iscpTables, err := db.DiskCleaner.GetCleaner().ISCPTables()
	assert.Nil(t, err)
	assert.True(t, len(iscpTables) > 0)

	// Verify that the minimum watermark is correctly selected for testTableID
	iscpTS, exists := iscpTables[testTableID]
	assert.True(t, exists)
	assert.False(t, iscpTS.IsEmpty())

	// Both earlier deleted/dropped records must be excluded from the minimum.
	expectedMinTS := ts1
	assert.True(t, iscpTS.EQ(&expectedMinTS),
		"Expected ISCP timestamp to be the minimum watermark, got %s, expected %s",
		iscpTS.ToString(), expectedMinTS.ToString())

	// Restart and verify persistence
	tae.Restart(ctx)
	db = tae.DB

	waitForScannedCheckpoint(t, db, minMerged.GetEnd())

	err = db.DiskCleaner.GetCleaner().DoCheck(ctx)
	assert.Nil(t, err)
	db.BGCheckpointRunner.EnableCheckpoint(cfg)

	// Test adding new ISCP records after restart
	{

		// Add ISCP record for the new table
		appendIscpRecord(0, testRel.ID(), "new_backup_job", 4001, ts7.ToString(), false)
	}

	testutil.WaitAllCheckpointsFinished(t, db)

	// Verify ISCP functionality still works after restart
	iscpTables, err = db.DiskCleaner.GetCleaner().ISCPTables()
	assert.Nil(t, err)

	require.Eventually(t, func() bool {
		iscpTables, err = db.DiskCleaner.GetCleaner().ISCPTables()
		require.NoError(t, err)
		actual, ok := iscpTables[testTableID]
		return ok && actual.EQ(&ts7)
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond,
		"new post-restart job must update the real minimum watermark")
	t.Logf("ISCP test completed successfully with %d tables tracked", len(iscpTables))
}

func TestMergeGC(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	opts = config.WithQuickScanAndCKPOpts(opts)
	opts.CheckpointCfg.GlobalMinCount = 5
	//options.WithDisableGCCheckpoint()(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	db := tae.DB

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	snapshotSchema := catalog.MockSnapShotSchema()
	snapshotSchema.Extra.BlockMaxRows = 2
	snapshotSchema.Extra.ObjectMaxBlocks = 1
	schema1 := catalog.MockSchemaAll(13, 2)
	schema1.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2

	schema2 := catalog.MockSchemaAll(13, 2)
	schema2.Extra.BlockMaxRows = 10
	schema2.Extra.ObjectMaxBlocks = 2
	var rel3 handle.Relation
	{
		txn, _ := db.StartTxn(nil)
		database, err := testutil.CreateDatabase2(ctx, txn, "db")
		assert.Nil(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, database, schema1)
		assert.Nil(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, database, schema2)
		assert.Nil(t, err)
		rel3, err = testutil.CreateRelation2(ctx, txn, database, snapshotSchema)
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}
	db.DiskCleaner.GetCleaner().SetTid(rel3.ID())
	db.DiskCleaner.GetCleaner().DisableGC()
	bat := testutils.MockSchemaBatch(schema1, int(schema1.Extra.BlockMaxRows*10-1))
	defer bat.Close()
	bats := bat.Split(bat.Length())

	pool, err := ants.NewPool(20)
	require.NoError(t, err)
	defer pool.Release()

	appendSnapshotRecord(t, db, "db", snapshotSchema.Name)
	midpoint := len(bats) / 2
	appendBatchesConcurrently(t, pool, db, bats[:midpoint], schema1.Name, schema2.Name)
	appendSnapshotRecord(t, db, "db", snapshotSchema.Name)
	appendBatchesConcurrently(t, pool, db, bats[midpoint:], schema1.Name, schema2.Name)
	appendSnapshotRecord(t, db, "db", snapshotSchema.Name)
	appendSnapshotRecord(t, db, "db", snapshotSchema.Name)
	txn, err := db.StartTxn(nil)
	require.NoError(t, err)
	db1, err := txn.GetDatabase("db")
	assert.NoError(t, err)
	rel, err := db1.GetRelationByName(schema2.Name)
	assert.NoError(t, err)
	for i := 0; i < 10; i++ {
		// Fixed #23368: bats is 99 bats each with length 1, so we need bats[i].Get(0)
		filter := handle.NewEQFilter(bats[i].Vecs[2].GetValue(0))
		id, offset, err := rel.GetByFilter(context.Background(), filter)
		assert.NoError(t, err)
		_, _, err = rel.GetValue(id, offset, 2, false)
		assert.NoError(t, err)
		err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
		if err != nil {
			_ = txn.Rollback(context.Background())
			require.NoError(t, err, "range delete failed")
		}
	}
	require.NoError(t, txn.Commit(context.Background()))
	checkpointTarget := txn.GetCommitTS()
	ckpCtx, cancel := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
	require.NoError(t, db.ForceCheckpoint(ckpCtx, checkpointTarget))
	cancel()
	db.DiskCleaner.GetCleaner().EnableGC()
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	minMerged := waitForScannedCheckpoint(t, db, checkpointTarget)
	require.NotNil(t, minMerged)

}

func TestCkpLeak(t *testing.T) {
	ctx := context.Background()

	opts := new(options.Options)
	opts = config.WithQuickScanAndCKPOpts(opts)

	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	db := tae.DB
	db.MergeScheduler.PauseAll()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	schema1 := catalog.MockSchemaAll(13, 2)
	schema1.Extra.BlockMaxRows = 10
	schema1.Extra.ObjectMaxBlocks = 2

	schema2 := catalog.MockSchemaAll(13, 2)
	schema2.Extra.BlockMaxRows = 10
	schema2.Extra.ObjectMaxBlocks = 2
	{
		txn, _ := db.StartTxn(nil)
		database, err := testutil.CreateDatabase2(ctx, txn, "db")
		require.NoError(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, database, schema1)
		require.NoError(t, err)
		_, err = testutil.CreateRelation2(ctx, txn, database, schema2)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))
	}
	bat := testutils.MockSchemaBatch(schema1, int(schema1.Extra.BlockMaxRows*10-1))
	defer bat.Close()
	bats := bat.Split(bat.Length())

	pool, err := ants.NewPool(20)
	assert.Nil(t, err)
	defer pool.Release()
	var wg sync.WaitGroup

	for _, data := range bats {
		wg.Add(2)
		err = pool.Submit(testutil.AppendClosure(t, data, schema1.Name, db, &wg))
		assert.Nil(t, err)
		err = pool.Submit(testutil.AppendClosure(t, data, schema2.Name, db, &wg))
		assert.Nil(t, err)
	}
	wg.Wait()
	checkpointTarget := db.TxnMgr.Now()
	ckpCtx, cancel := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
	err = db.ForceCheckpoint(ckpCtx, checkpointTarget)
	cancel()
	require.NoError(t, err)
	t.Log(tae.Catalog.SimplePPString(model.PPL1))
	checkLeak := func() bool {
		ckpMetaFiles := db.BGCheckpointRunner.GetCheckpointMetaFiles()
		var cpt *ioutil.TSRangeFile
		for ckpMetaFile := range ckpMetaFiles {
			file := ioutil.DecodeTSRangeFile(ckpMetaFile)
			if file.IsCompactExt() {
				logutil.Infof("compact file %v", file.GetName())
				if cpt != nil {
					logutil.Errorf("dup compacted files %v %v", cpt.GetName(), file.GetName())
					return false
				}
				cpt = &file
			}
		}
		return true
	}
	waitForScannedCheckpoint(t, db, checkpointTarget)
	tae.Restart(ctx)
	db = tae.DB
	waitForScannedCheckpoint(t, db, checkpointTarget)
	require.Eventually(t, func() bool {
		return checkLeak()
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond,
		"checkpoint compaction retained duplicate compacted files")
	ok := checkLeak()
	require.True(t, ok)

}

func TestGlobalCheckpoint2(t *testing.T) {
	ctx := context.Background()
	// Flushing is asynchronous and shares workers with the checkpoint runner;
	// use the same bounded timeout as checkpoint operations instead of a
	// load-sensitive four-second deadline.
	flushTimeoutMS := int(testutil.TestCheckpointTimeout / time.Millisecond)

	opts := config.WithQuickScanAndCKPOpts(nil)
	options.WithCheckpointGlobalMinCount(1)(opts)
	options.WithDisableGCCatalog()(opts)
	options.WithCheckpointIncrementaInterval(time.Hour)(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	requireCheckpointCovered := func(requestedTS types.TS, entry *checkpoint.CheckpointEntry) {
		require.NotNil(t, entry)
		require.True(t, entry.IsFinished())
		end := entry.GetEnd()
		require.Truef(
			t,
			end.GE(&requestedTS),
			"checkpoint end %s does not cover requested timestamp %s",
			end.ToString(),
			requestedTS.ToString(),
		)
		targetLSN := entry.LSN()
		require.NotZero(t, targetLSN)
		// Wait only for the forced checkpoint's WAL intent. A later commit may
		// legitimately leave a newer LSN pending outside requestedTS.
		require.Eventuallyf(
			t,
			func() bool {
				return tae.Wal.GetCheckpointed() >= targetLSN
			},
			10*time.Second,
			10*time.Millisecond,
			"WAL checkpoint did not cover checkpoint LSN %d",
			targetLSN,
		)
	}

	schema := catalog.MockSchemaAll(10, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 40)

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	tae.CreateRelAndAppend2(bat, true)
	_, firstRel := tae.GetRelation()

	txn, db := tae.GetDB("db")
	testutil.DropRelation2(ctx, txn, db, schema.Name)
	require.NoError(t, txn.Commit(context.Background()))

	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	tae.AllFlushExpected(tae.TxnMgr.Now(), flushTimeoutMS)

	forceTS := tae.TxnMgr.Now()
	err = tae.DB.ForceCheckpoint(ctx, forceTS)
	require.NoError(t, err)
	requireCheckpointCovered(forceTS, tae.DB.BGCheckpointRunner.MaxIncrementalCheckpoint())

	forceTS = txn.GetStartTS()
	err = tae.DB.ForceGlobalCheckpoint(ctx, forceTS, 0)
	require.NoError(t, err)
	forcedEntry := tae.DB.BGCheckpointRunner.MaxGlobalCheckpoint()
	requireCheckpointCovered(forceTS, forcedEntry)

	assert.NoError(t, txn.Commit(context.Background()))

	// Freeze checkpoint execution so the next data commit remains outside the
	// forced entry while its WAL LSN is observably pending.
	cfg, err := tae.DB.BGCheckpointRunner.DisableCheckpoint(ctx)
	require.NoError(t, err)
	require.NotNil(t, cfg)
	checkpointDisabled := true
	defer func() {
		if checkpointDisabled {
			tae.DB.BGCheckpointRunner.EnableCheckpoint(cfg)
		}
	}()

	tae.CreateRelAndAppend2(bat, false)

	forcedLSN := forcedEntry.LSN()
	checkpointedLSN := tae.Wal.GetCheckpointed()
	currentLSN := tae.Wal.GetLSNWatermark()
	require.GreaterOrEqual(t, checkpointedLSN, forcedLSN)
	require.Greater(t, currentLSN, forcedLSN)
	require.Greater(t, tae.Wal.GetPenddingCnt(), uint64(0))

	tae.DB.BGCheckpointRunner.EnableCheckpoint(cfg)
	checkpointDisabled = false

	currTs := tae.TxnMgr.Now()
	assert.NoError(t, err)
	tae.AllFlushExpected(currTs, flushTimeoutMS)
	forceTS = tae.TxnMgr.Now()
	err = tae.DB.ForceGlobalCheckpoint(ctx, forceTS, time.Duration(1))
	require.NoError(t, err)

	maxEntry := tae.DB.BGCheckpointRunner.MaxGlobalCheckpoint()
	requireCheckpointCovered(forceTS, maxEntry)
	maxEnd := maxEntry.GetEnd()
	t.Logf("maxEntry: %s, currTs: %s", maxEntry.String(), currTs.ToString())
	assert.True(t, maxEnd.GT(&currTs))

	p := &catalog.LoopProcessor{}
	tableExisted := false
	p.TableFn = func(te *catalog.TableEntry) error {
		if te.ID == firstRel.ID() {
			tableExisted = true
		}
		return nil
	}

	assert.NoError(t, tae.Catalog.RecurLoop(p))
	assert.True(t, tableExisted)

	t.Log(tae.Catalog.SimplePPString(1))
	tae.Restart(ctx)
	t.Log(tae.Catalog.SimplePPString(1))

	tableExisted = false
	assert.NoError(t, tae.Catalog.RecurLoop(p))
	assert.False(t, tableExisted)
}

func TestGlobalCheckpoint5(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	globalCkpIntervalTimeout := 10 * time.Second

	schema := catalog.MockSchemaAll(18, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 60)
	bats := bat.Split(3)

	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	err = tae.DB.ForceCheckpoint(ctx, txn.GetStartTS())
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.CreateRelAndAppend2(bats[0], true)

	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	err = tae.DB.ForceGlobalCheckpoint(ctx, txn.GetStartTS(), globalCkpIntervalTimeout)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.DoAppend(bats[1])

	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	err = tae.DB.ForceGlobalCheckpoint(ctx, txn.GetStartTS(), globalCkpIntervalTimeout)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.CheckRowsByScan(40, true)

	t.Log(tae.Catalog.SimplePPString(3))
	tae.Restart(ctx)
	t.Log(tae.Catalog.SimplePPString(3))

	tae.CheckRowsByScan(40, true)

	tae.DoAppend(bats[2])

	tae.CheckRowsByScan(60, true)
	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	err = tae.DB.ForceGlobalCheckpoint(ctx, txn.GetStartTS(), globalCkpIntervalTimeout)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestGCCheckpoint1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	i := 0

	commitOneTxn := func() {
		txn, _ := tae.StartTxn(nil)
		_, err := txn.CreateDatabase(fmt.Sprintf("db_%d", i), "", "")
		i++
		assert.Nil(t, err)
	}

	commitOneTxn()
	commitOneTxn()

	err := tae.ForceGlobalCheckpoint(
		context.Background(),
		tae.TxnMgr.Now(),
		0,
	)
	assert.NoError(t, err)

	commitOneTxn()
	commitOneTxn()

	tae.ForceCheckpoint()

	commitOneTxn()

	err = tae.ForceGlobalCheckpoint(
		context.Background(),
		tae.TxnMgr.Now(),
		0,
	)
	assert.NoError(t, err)

	gcTS := tae.TxnMgr.Now()
	t.Log(gcTS.ToString())

	commitOneTxn()

	tae.ForceCheckpoint()

	err = tae.BGCheckpointRunner.GCByTS(context.Background(), gcTS)
	assert.NoError(t, err)

	maxGlobal := tae.BGCheckpointRunner.MaxGlobalCheckpoint()

	testutils.WaitExpect(4000, func() bool {
		ckps := tae.BGCheckpointRunner.GetAllGlobalCheckpoints()
		return len(ckps) == 1
	})
	globals := tae.BGCheckpointRunner.GetAllGlobalCheckpoints()
	assert.Equal(t, 1, len(globals))
	end := maxGlobal.GetEnd()
	maxEnd := globals[0].GetEnd()
	assert.True(t, end.Equal(&maxEnd))
	for _, global := range globals {
		t.Log(global.String())
	}

	incrementals := tae.BGCheckpointRunner.GetAllIncrementalCheckpoints()
	prevEnd := maxGlobal.GetEnd().Prev()
	for _, incremental := range incrementals {
		startTS := incremental.GetStart()
		prevEndNextTS := prevEnd.Next()
		assert.True(t, startTS.Equal(&prevEndNextTS))
	}
	assert.Equal(t, 1, len(incrementals))
}

// 1. make some transactions
// 2. fault injection to save checkpoint
// 3. force checkpoint -> expect error
// 4. check the incremental checkpoints -> expect 0
// 5. remove the fault injection
// 6. force checkpoint -> expect no error
// 7. check the incremental checkpoints -> expect 1, finished
// 8. check the intent -> expect nil
func Test_CheckpointChaos1(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)

	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	i := 0
	nextDBName := func() string {
		i++
		return fmt.Sprintf("db_%d", i)
	}

	commitOneTxn := func() {
		txn, _ := tae.StartTxn(nil)
		_, err := txn.CreateDatabase(nextDBName(), "", "")
		assert.Nil(t, err)
	}

	for i := 0; i < 2; i++ {
		commitOneTxn()
	}

	fault.Enable()
	defer fault.Disable()
	msg := fmt.Sprintf("%s-checkpoint-chaos", t.Name())
	rmFn, err := objectio.InjectCheckpointSave(msg)
	assert.NoError(t, err)

	now := tae.TxnMgr.Now()
	require.NoError(t, tae.DB.ForceFlush(ctx, now))
	filesBeforeFailure := snapshotFileService(t, tae.Runtime.Fs)
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err = tae.DB.ForceCheckpoint(ctx, now)
	require.Error(t, err)
	// The caller deadline does not cancel an already admitted runner-owned ICKP.
	// Wait for both queued intent retirement and execution cleanup before
	// asserting the file-service snapshot.
	waitCtx, waitCancel := context.WithTimeout(
		context.Background(), testutil.TestCheckpointTimeout,
	)
	defer waitCancel()
	if intent := tae.BGCheckpointRunner.GetICKPIntentOnlyForTest(); intent != nil {
		select {
		case <-waitCtx.Done():
			require.NoError(t, context.Cause(waitCtx))
		case <-intent.Wait():
		}
	}
	require.NoError(t,
		tae.BGCheckpointRunner.WaitRunningCKPDoneForTest(waitCtx, false))
	require.Equal(t, filesBeforeFailure, snapshotFileService(t, tae.Runtime.Fs),
		"failed ICKP publication must roll back its data and table-ID objects")

	maxEntry := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	assert.Nilf(t, maxEntry, maxEntry.String())

	ok, err := rmFn()
	require.True(t, ok)
	require.NoError(t, err)

	ctx = context.Background()
	err = tae.DB.ForceCheckpoint(ctx, now)
	assert.NoError(t, err)

	entries := tae.BGCheckpointRunner.GetAllIncrementalCheckpoints()
	assert.Equal(t, 1, len(entries))
	assert.True(t, entries[0].IsFinished())

	intent := tae.BGCheckpointRunner.GetICKPIntentOnlyForTest()
	assert.Nil(t, intent)
}

// 1. make some transactions
// 2. make ickp
// 3. make some transactions
// 4. make ickp
// 5. make some transactions
// 6. fault inject save mata files
// 7. force gckp -> expect error
// 8. check max gckp -> nil
// 9. rm injection
// 10. force gckp -> expect no error
// 11. check max gckp -> not nil and contains the ts
// 12. restart
// 13. check ickp and gckp
// 14. check all data
func Test_CheckpointChaos2(t *testing.T) {
	opts := config.WithLongScanAndCKPOpts(nil)

	ctx := context.Background()

	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	idx := 0
	currDBName := func() string {
		return fmt.Sprintf("db_%d", idx)
	}
	nextDBName := func() string {
		idx++
		return currDBName()
	}

	commitOneTxn := func() {
		txn, _ := tae.StartTxn(nil)
		_, err := testutil.CreateDatabase2(ctx, txn, nextDBName())
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}

	for i := 0; i < 2; i++ {
		commitOneTxn()
	}

	err := tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now())
	assert.NoError(t, err)

	for i := 0; i < 2; i++ {
		commitOneTxn()
	}
	err = tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now())
	assert.NoError(t, err)

	fault.Enable()
	defer fault.Disable()
	// Hold publication after the GCKP objects have been written. A caller
	// deadline/cancellation does not stop this executor-owned job.
	rmSave, err := objectio.InjectWait(objectio.FJ_CheckpointSave)
	require.NoError(t, err)
	defer rmSave()
	probe := t.Name() + "/save-waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, probe, ":::", "getwaiters", 0,
		objectio.FJ_CheckpointSave, false))
	defer fault.RemoveFaultPoint(context.Background(), probe)
	notify := t.Name() + "/save-notify"
	rmNotify, err := objectio.InjectNotify(notify, objectio.FJ_CheckpointSave)
	require.NoError(t, err)
	defer rmNotify()

	callerCtx, callerCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer callerCancel()
	maxICKP := tae.DB.BGCheckpointRunner.MaxIncrementalCheckpoint()
	filesBeforeFailure := snapshotFileService(t, tae.Runtime.Fs)
	result := make(chan error, 1)
	callerDone := make(chan struct{})
	go func() {
		defer close(callerDone)
		result <- tae.DB.ForceGlobalCheckpoint(callerCtx, maxICKP.GetEnd(), 0)
	}()
	joined := false
	defer func() {
		if joined {
			return
		}
		callerCancel()
		objectio.NotifyInjected(notify)
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		select {
		case <-callerDone:
		case <-cleanupCtx.Done():
			assert.NoError(t, context.Cause(cleanupCtx))
		}
		assert.NoError(t, tae.DB.BGCheckpointRunner.WaitRunningCKPDoneForTest(cleanupCtx, true))
	}()
	require.Eventually(t, func() bool {
		waiters, _, ok := fault.TriggerFault(probe)
		return ok && waiters == 1
	}, 20*time.Second, time.Millisecond, "GCKP must reach the save barrier")
	callerCancel()
	select {
	case err = <-result:
		require.ErrorIs(t, err, context.Cause(callerCtx))
	case <-time.After(20 * time.Second):
		t.Fatal("cancelled GCKP caller did not return")
	}
	require.NotEqual(t, filesBeforeFailure, snapshotFileService(t, tae.Runtime.Fs),
		"held publication must expose the temporary objects before rollback")
	cancelledWait, cancelWait := context.WithCancel(context.Background())
	cancelWait()
	require.ErrorIs(t, tae.DB.BGCheckpointRunner.WaitRunningCKPDoneForTest(cancelledWait, true),
		context.Canceled, "caller return must not be mistaken for executor completion")

	// Notify without removing the fault: the resumed save must still fail.
	objectio.NotifyInjected(notify)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.NoError(t, tae.DB.BGCheckpointRunner.WaitRunningCKPDoneForTest(ctx, true))
	joined = true
	require.Equal(t, filesBeforeFailure, snapshotFileService(t, tae.Runtime.Fs),
		"failed GCKP publication must roll back its data and table-ID objects")
	maxGCKP := tae.DB.BGCheckpointRunner.MaxGlobalCheckpoint()
	assert.Nilf(t, maxGCKP, maxGCKP.String())

	ok, err := fault.RemoveFaultPoint(context.Background(), objectio.FJ_CheckpointSave)
	require.True(t, ok)
	require.NoError(t, err)

	err = tae.DB.ForceGlobalCheckpoint(ctx, maxICKP.GetEnd(), 0)
	assert.NoError(t, err)
	maxGCKP = tae.DB.BGCheckpointRunner.MaxGlobalCheckpoint()
	assert.NotNil(t, maxGCKP)
	iend := maxICKP.GetEnd()
	gend := maxGCKP.GetEnd()
	assert.Equal(t, iend.Next(), gend)

	tae.Restart(ctx)
	{
		txn, _ := tae.StartTxn(nil)
		names := txn.DatabaseNames()
		t.Logf("names: %v", names)
		db, err := txn.GetDatabase(currDBName())
		assert.NoError(t, err)
		assert.NotNil(t, db)
		assert.NoError(t, txn.Commit(ctx))
	}

	maxICKP2 := tae.DB.BGCheckpointRunner.MaxIncrementalCheckpoint()
	maxGCKP2 := tae.DB.BGCheckpointRunner.MaxGlobalCheckpoint()
	assert.Equal(t, maxICKP.GetEnd(), maxICKP2.GetEnd())
	assert.Equal(t, maxGCKP.GetEnd(), maxGCKP2.GetEnd())

	reader, err := checkpoint.MakeCKPMetaDirReader(
		ctx,
		tae.DB.Opts.SID,
		0,
		tae.DB.Runtime.Fs,
	)
	assert.NoError(t, err)
	assert.NotNil(t, reader)
	defer reader.Close()

	cnt := 0
	releaseCnt := 0

	for {
		_, release, err := reader.Next(ctx, engine.DebugAllocator)
		if err != nil && moerr.IsMoErrCode(err, moerr.OkStopCurrRecur) {
			break
		}
		assert.NoError(t, err)
		cnt++
		if release != nil {
			release()
			releaseCnt++
		}
	}
	assert.Equal(t, cnt, releaseCnt)
	assert.Equal(t, 3, cnt)

}

func Test_CheckpointChaos3(t *testing.T) {
	opts := config.WithLongScanAndCKPOptsAndQuickGC(nil)
	ctx := context.Background()

	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	idx := 0
	currDBName := func() string {
		return fmt.Sprintf("db_%d", idx)
	}
	nextDBName := func() string {
		idx++
		return currDBName()
	}

	commitOneTxn := func() {
		txn, _ := tae.StartTxn(nil)
		_, err := testutil.CreateDatabase2(ctx, txn, nextDBName())
		assert.Nil(t, err)
		assert.Nil(t, txn.Commit(context.Background()))
	}

	commitOneTxn()

	err := tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now())
	assert.NoError(t, err)

	commitOneTxn()

	err = tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now())
	assert.NoError(t, err)

	fault.Enable()
	defer fault.Disable()

	rmFn1, err := objectio.InjectWait(objectio.FJ_GCKPWait1)
	assert.NoError(t, err)
	rmFn2, err := objectio.InjectNotify(t.Name(), objectio.FJ_GCKPWait1)
	assert.NoError(t, err)

	doneC := make(chan struct{})
	go func() {
		err := tae.DB.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), 0)
		close(doneC)
		assert.NoError(t, err)
	}()

	objectio.NotifyInjected(t.Name())

	commitOneTxn()
	err = tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now())
	assert.NoError(t, err)

	for {
		select {
		case <-doneC:
			goto endFor
		default:
			time.Sleep(time.Millisecond * 100)
			objectio.NotifyInjected(t.Name())
		}
	}

endFor:

	rmFn1()
	rmFn2()

	maxGCKP := tae.DB.BGCheckpointRunner.MaxGlobalCheckpoint()
	assert.NotNil(t, maxGCKP)
	t.Logf("maxGCKP: %s", maxGCKP.String())

	tae.DB.DiskCleaner.GC(ctx)
	testutils.WaitExpect(4000, func() bool {
		return tae.DB.DiskCleaner.GetCleaner().GetScanWaterMark() != nil
	})

	tae.Restart(ctx)
	maxGCKP2 := tae.DB.BGCheckpointRunner.MaxGlobalCheckpoint()
	t.Logf("maxGCKP2: %s", maxGCKP2.String())
	assert.NotNil(t, maxGCKP2)
	assert.Equal(t, maxGCKP.GetEnd(), maxGCKP2.GetEnd())
}

func TestGCCatalog1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	txn1, _ := tae.StartTxn(nil)
	db, err := txn1.CreateDatabase("db1", "", "")
	assert.Nil(t, err)
	db2, err := txn1.CreateDatabase("db2", "", "")
	assert.Nil(t, err)

	schema := catalog.MockSchema(1, 0)
	schema.Name = "tb1"
	tb, err := db.CreateRelation(schema)
	assert.Nil(t, err)
	schema2 := catalog.MockSchema(1, 0)
	schema2.Name = "tb2"
	tb2, err := db.CreateRelation(schema2)
	assert.Nil(t, err)
	schema3 := catalog.MockSchema(1, 0)
	schema3.Name = "tb3"
	tb3, err := db2.CreateRelation(schema3)
	assert.Nil(t, err)

	_, err = tb.CreateObject(false)
	assert.Nil(t, err)
	_, err = tb2.CreateObject(false)
	assert.Nil(t, err)
	obj3, err := tb2.CreateObject(false)
	assert.Nil(t, err)
	obj4, err := tb3.CreateObject(false)
	assert.Nil(t, err)

	err = txn1.Commit(context.Background())
	assert.Nil(t, err)

	p := &catalog.LoopProcessor{}
	var dbCnt, tableCnt, objCnt int
	p.DatabaseFn = func(d *catalog.DBEntry) error {
		if d.IsSystemDB() {
			return nil
		}
		dbCnt++
		return nil
	}
	p.TableFn = func(te *catalog.TableEntry) error {
		if te.GetDB().IsSystemDB() {
			return nil
		}
		tableCnt++
		return nil
	}
	p.ObjectFn = func(se *catalog.ObjectEntry) error {
		if se.GetTable().GetDB().IsSystemDB() {
			return nil
		}
		objCnt++
		return nil
	}
	resetCount := func() {
		dbCnt = 0
		tableCnt = 0
		objCnt = 0
	}

	err = tae.Catalog.RecurLoop(p)
	assert.NoError(t, err)
	assert.Equal(t, 2, dbCnt)
	assert.Equal(t, 3, tableCnt)
	assert.Equal(t, 4, objCnt)

	txn2, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	db2, err = txn2.GetDatabase("db2")
	assert.NoError(t, err)
	tb3, err = db2.GetRelationByName("tb3")
	assert.NoError(t, err)
	obj4, err = tb3.GetObject(obj4.GetID(), false)
	assert.NoError(t, err)
	err = txn2.Commit(context.Background())
	assert.NoError(t, err)

	resetCount()
	err = tae.Catalog.RecurLoop(p)
	assert.NoError(t, err)
	assert.Equal(t, 2, dbCnt)
	assert.Equal(t, 3, tableCnt)
	assert.Equal(t, 4, objCnt)

	txn3, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	db2, err = txn3.GetDatabase("db2")
	assert.NoError(t, err)
	tb3, err = db2.GetRelationByName("tb3")
	assert.NoError(t, err)
	obj4, err = tb3.GetObject(obj4.GetID(), false)
	assert.NoError(t, err)
	err = tb3.SoftDeleteObject(obj4.GetID(), false)
	testutil.MockObjectStats(t, obj4)
	assert.NoError(t, err)

	db2, err = txn3.GetDatabase("db1")
	assert.NoError(t, err)
	tb3, err = db2.GetRelationByName("tb2")
	assert.NoError(t, err)
	obj3, err = tb3.GetObject(obj3.GetID(), false)
	assert.NoError(t, err)
	err = tb3.SoftDeleteObject(obj3.GetID(), false)
	testutil.MockObjectStats(t, obj3)
	assert.NoError(t, err)

	err = txn3.Commit(context.Background())
	assert.NoError(t, err)

	t.Log(tae.Catalog.SimplePPString(3))
	commitTS := txn3.GetCommitTS()
	tae.Catalog.GCByTS(context.Background(), commitTS.Next())
	t.Log(tae.Catalog.SimplePPString(3))

	resetCount()
	err = tae.Catalog.RecurLoop(p)
	assert.NoError(t, err)
	assert.Equal(t, 2, dbCnt)
	assert.Equal(t, 3, tableCnt)
	assert.Equal(t, 2, objCnt)

	txn4, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	db2, err = txn4.GetDatabase("db2")
	assert.NoError(t, err)
	_, err = db2.DropRelationByName("tb3")
	assert.NoError(t, err)

	db2, err = txn4.GetDatabase("db1")
	assert.NoError(t, err)
	_, err = db2.DropRelationByName("tb2")
	assert.NoError(t, err)

	err = txn4.Commit(context.Background())
	assert.NoError(t, err)

	t.Log(tae.Catalog.SimplePPString(3))
	commitTS = txn4.GetCommitTS()
	tae.Catalog.GCByTS(context.Background(), commitTS.Next())
	t.Log(tae.Catalog.SimplePPString(3))

	resetCount()
	err = tae.Catalog.RecurLoop(p)
	assert.NoError(t, err)
	assert.Equal(t, 2, dbCnt)
	assert.Equal(t, 1, tableCnt)
	assert.Equal(t, 1, objCnt)

	txn5, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	_, err = txn5.DropDatabase("db2")
	assert.NoError(t, err)

	_, err = txn5.DropDatabase("db1")
	assert.NoError(t, err)

	err = txn5.Commit(context.Background())
	assert.NoError(t, err)

	t.Log(tae.Catalog.SimplePPString(3))
	commitTS = txn5.GetCommitTS()
	tae.Catalog.GCByTS(context.Background(), commitTS.Next())
	t.Log(tae.Catalog.SimplePPString(3))

	resetCount()
	err = tae.Catalog.RecurLoop(p)
	assert.NoError(t, err)
	assert.Equal(t, 0, dbCnt)
	assert.Equal(t, 0, tableCnt)
	assert.Equal(t, 0, objCnt)
}

func TestGCCatalog2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	options.WithCatalogGCInterval(10 * time.Millisecond)(opts)
	// Keep the retention window much larger than the flush duration. This makes
	// the post-flush checkpoint boundary part of the contract: a target derived
	// before flush cannot accidentally pass because the scheduler was slow.
	opts.GCCfg.GCInMemoryTTL = time.Second
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchema(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 33)

	var lastAppendableCount atomic.Int64
	checkCompactAndGCFn := func() bool {
		p := &catalog.LoopProcessor{}
		appendableCount := 0
		p.ObjectFn = func(be *catalog.ObjectEntry) error {
			if be.GetTable().GetDB().IsSystemDB() {
				return nil
			}
			if be.IsAppendable() {
				appendableCount++
			}
			return nil
		}
		err := tae.Catalog.RecurLoop(p)
		assert.NoError(t, err)
		lastAppendableCount.Store(int64(appendableCount))
		return appendableCount == 0
	}

	tae.CreateRelAndAppend(bat, true)
	t.Log(tae.Catalog.SimplePPString(3))
	target := testutil.ForceCheckpointBeyondCatalogGCBoundary(
		t,
		tae.DB,
		tae.TxnMgr.Now(),
	)
	if !assert.Eventually(
		t,
		checkCompactAndGCFn,
		testutil.TestCheckpointTimeout,
		10*time.Millisecond,
	) {
		require.FailNowf(
			t,
			"catalog compaction did not finish",
			"checkpoint target=%s appendable objects=%d",
			target.ToString(),
			lastAppendableCount.Load(),
		)
	}
	t.Log(tae.Catalog.SimplePPString(3))
}
func TestGCCatalog3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	options.WithCatalogGCInterval(10 * time.Millisecond)(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchema(3, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 33)

	var lastDBCount atomic.Int64
	checkCompactAndGCFn := func() bool {
		p := &catalog.LoopProcessor{}
		dbCount := 0
		p.DatabaseFn = func(be *catalog.DBEntry) error {
			if be.IsSystemDB() {
				return nil
			}
			dbCount++
			return nil
		}
		err := tae.Catalog.RecurLoop(p)
		assert.NoError(t, err)
		lastDBCount.Store(int64(dbCount))
		return dbCount == 0
	}

	tae.CreateRelAndAppend(bat, true)
	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	_, err = txn.DropDatabase("db")
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	dropCommitTS := txn.GetCommitTS()

	t.Log(tae.Catalog.SimplePPString(3))
	target := testutil.ForceCheckpointBeyondCatalogGCBoundary(t, tae.DB, dropCommitTS)
	if !assert.Eventually(
		t,
		checkCompactAndGCFn,
		testutil.TestCheckpointTimeout,
		10*time.Millisecond,
	) {
		require.FailNowf(
			t,
			"catalog GC did not remove database",
			"drop commit=%s checkpoint target=%s remaining databases=%d",
			dropCommitTS.ToString(),
			target.ToString(),
			lastDBCount.Load(),
		)
	}
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestForceCheckpoint(t *testing.T) {
	ctx := context.Background()
	fault.Enable()
	defer fault.Disable()
	err := fault.AddFaultPoint(ctx, objectio.FJ_FlushTimeout, ":::", "echo", 0, "mock flush timeout", false)
	assert.NoError(t, err)
	defer func() {
		_, err := fault.RemoveFaultPoint(ctx, objectio.FJ_FlushTimeout)
		assert.NoError(t, err)
	}()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(18, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 50)

	tae.CreateRelAndAppend(bat, true)
	err = tae.BGFlusher.ForceFlushWithInterval(context.Background(), tae.TxnMgr.Now(), time.Millisecond*10)
	assert.Error(t, err)
	ts := tae.TxnMgr.Now()
	err = tae.BGCheckpointRunner.ForceICKP(ctx, &ts)
	assert.NoError(t, err)
}

func TestForceCheckpointWithoutWAL(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	target := tae.TxnMgr.Now()
	func() {
		checkpointCtx, cancel := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
		defer cancel()
		require.NoError(t, tae.DB.ForceCheckpoint(checkpointCtx, target))
	}()

	checkpointed := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, checkpointed)
	require.True(t, checkpointed.IsFinished())
	require.Zero(t, checkpointed.LSN())
	end := checkpointed.GetEnd()
	require.True(t, end.GE(&target))

	tae.Restart(ctx)
	replayed := tae.BGCheckpointRunner.MaxCheckpoint()
	require.NotNil(t, replayed)
	require.True(t, replayed.IsFinished())
	require.Zero(t, replayed.LSN())
	require.Equal(t, end, replayed.GetEnd())
}

func TestForceCheckpointWithFullyReservedWAL(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	options.WithReserveWALEntryCount(math.MaxUint64)(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer func() {
		if tae != nil {
			require.NoError(t, tae.Close())
		}
	}()

	schema := catalog.MockSchemaAll(18, 2)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	target := tae.TxnMgr.Now()
	func() {
		checkpointCtx, cancel := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
		defer cancel()
		require.NoError(t, tae.DB.ForceCheckpoint(checkpointCtx, target))
	}()

	checkpointed := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, checkpointed)
	require.True(t, checkpointed.IsFinished())
	lsn := checkpointed.LSN()
	require.NotZero(t, lsn)
	end := checkpointed.GetEnd()
	require.True(t, end.GE(&target))
	metaFiles := tae.BGCheckpointRunner.GetCheckpointMetaFiles()
	require.NotEmpty(t, metaFiles)

	tae.Restart(ctx)
	replayed := tae.BGCheckpointRunner.MaxCheckpoint()
	require.NotNil(t, replayed)
	require.True(t, replayed.IsFinished())
	require.Equal(t, lsn, replayed.LSN())
	require.Equal(t, end, replayed.GetEnd())

	dir := tae.Dir
	require.NoError(t, tae.Close())
	tae = nil
	walStore := wal.NewLocalHandle(dir, "wal", nil)
	defer func() {
		require.NoError(t, walStore.Close())
	}()
	files := make(map[string]struct{})
	require.NoError(t, walStore.Replay(
		ctx,
		func(group uint32, _ uint64, payload []byte, _ uint16, _ any) driver.ReplayEntryState {
			if group != wal.GroupFiles {
				return driver.RE_Nomal
			}
			// A nil pool decodes payload as a read-only reference.
			vec := vector.NewVec(types.Type{}, nil)
			defer vec.Free(nil)
			if err := vec.UnmarshalBinary(payload); err != nil {
				return driver.RE_Internal
			}
			for i := 0; i < vec.Length(); i++ {
				file := vec.GetStringAt(i)
				_, decoded := ioutil.TryDecodeTSRangeFile(file)
				if decoded.IsMetadataFile() {
					file = decoded.GetName()
				}
				files[file] = struct{}{}
			}
			return driver.RE_Internal
		},
		func() driver.ReplayMode { return driver.ReplayMode_ReplayForWrite },
		nil,
	))
	for file := range metaFiles {
		require.Contains(t, files, file)
	}
}

func TestLogailAppend(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, nil)
	defer tae.Close()
	tae.DB.LogtailMgr.RegisterCallback(logtail.MockCallback)
	schema := catalog.MockSchemaAll(13, 2)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	batch := testutils.MockSchemaBatch(schema, int(schema.Extra.BlockMaxRows*uint32(schema.Extra.ObjectMaxBlocks)-1))
	//create database, create table, append
	tae.CreateRelAndAppend(batch, true)
	//delete
	err := tae.DeleteAll(true)
	assert.NoError(t, err)
	//compact(metadata)
	tae.DoAppend(batch)
	tae.CompactBlocks(false)
	//drop table
	tae.DropRelation(t)
	//drop database
	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	txn.DropDatabase("db")
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestSnapshotLag1(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(14, 3)
	schema.Extra.BlockMaxRows = 10000
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)

	data := testutils.MockSchemaBatch(schema, 20)
	defer data.Close()

	bats := data.Split(4)
	tae.CreateRelAndAppend(bats[0], true)

	txn2, rel2 := tae.GetRelation()
	assert.NoError(t, rel2.Append(context.Background(), bats[1]))

	{
		txn, rel := tae.GetRelation()
		assert.NoError(t, rel.Append(context.Background(), bats[1]))
		assert.NoError(t, txn.Commit(context.Background()))
	}

	txn1, rel1 := tae.GetRelation()
	err := rel1.Append(context.Background(), bats[1])
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	err = txn1.Commit(context.Background())
	assert.NoError(t, err)
	err = txn2.Commit(context.Background())
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict))
}

func TestMarshalPartioned(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(14, 3)
	schema.Extra.BlockMaxRows = 10000
	schema.Extra.ObjectMaxBlocks = 10
	schema.Partitioned = 1
	tae.BindSchema(schema)

	data := testutils.MockSchemaBatch(schema, 20)
	defer data.Close()

	bats := data.Split(4)
	tae.CreateRelAndAppend2(bats[0], true)

	_, rel := tae.GetRelation()
	partioned := rel.Schema(false).(*catalog.Schema).Partitioned
	assert.Equal(t, int8(1), partioned)

	tae.Restart(ctx)

	_, rel = tae.GetRelation()
	partioned = rel.Schema(false).(*catalog.Schema).Partitioned
	assert.Equal(t, int8(1), partioned)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemDBSchema, false)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemTableSchema, false)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, catalog.SystemColumnSchema, false)
	ts := tae.TxnMgr.Now()
	err := tae.BGCheckpointRunner.ForceICKP(ctx, &ts)
	assert.NoError(t, err)
	lsn := tae.BGCheckpointRunner.MaxLSNInRange(tae.TxnMgr.Now())
	entry, err := tae.Wal.RangeCheckpoint(1, lsn)
	assert.NoError(t, err)
	assert.NoError(t, entry.WaitDone())

	tae.Restart(ctx)

	_, rel = tae.GetRelation()
	partioned = rel.Schema(false).(*catalog.Schema).Partitioned
	assert.Equal(t, int8(1), partioned)
}

func TestDedup2(t *testing.T) {
	ctx := context.Background()
	opts := config.WithQuickScanAndCKPAndGCOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(14, 3)
	schema.Extra.BlockMaxRows = 2
	schema.Extra.ObjectMaxBlocks = 10
	schema.Partitioned = 1
	tae.BindSchema(schema)

	count := 50
	if testing.Short() {
		// Cross the first object boundary (2 rows/block * 10 blocks/object)
		// while avoiding the quadratic 50-row stress volume in the short suite.
		count = int(schema.Extra.BlockMaxRows*schema.Extra.ObjectMaxBlocks) + 1
	}
	data := testutils.MockSchemaBatch(schema, count)
	defer data.Close()
	datas := data.Split(count)

	tae.CreateRelAndAppend(datas[0], true)

	for i := 1; i < count; i++ {
		tae.DoAppend(datas[i])
		txn, rel := tae.GetRelation()
		for j := 0; j <= i; j++ {
			err := rel.Append(context.Background(), datas[j])
			assert.Error(t, err, "txn start at %v", txn.GetStartTS().ToString())
		}
		assert.NoError(t, txn.Commit(context.Background()))
	}
}

func TestCompactLargeTable(t *testing.T) {
	ctx := context.Background()
	opts := config.WithQuickScanAndCKPAndGCOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(600, 3)
	schema.Extra.BlockMaxRows = 2
	schema.Extra.ObjectMaxBlocks = 10
	schema.Partitioned = 1
	tae.BindSchema(schema)

	data := testutils.MockSchemaBatch(schema, 10)

	tae.CreateRelAndAppend2(data, true)

	tae.Restart(ctx)

	tae.CheckRowsByScan(10, true)

	testutils.WaitExpect(10000, func() bool {
		return tae.Wal.GetPenddingCnt() == 0
	})

	tae.Restart(ctx)

	tae.CheckRowsByScan(10, true)
}

func TestCommitS3Blocks(t *testing.T) {
	ctx := context.Background()
	opts := config.WithQuickScanAndCKPAndGCOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(60, 3)
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 10
	schema.Partitioned = 1
	tae.BindSchema(schema)

	data := testutils.MockSchemaBatch(schema, 200)
	datas := data.Split(10)
	tae.CreateRelAndAppend(datas[0], true)
	datas = datas[1:]

	statsVecs := make([]*vector.Vector, 0, len(datas))
	for _, bat := range datas {
		nobjid := objectio.NewObjectid()
		name := objectio.BuildObjectNameWithObjectID(&nobjid)
		writer, err := ioutil.NewBlockWriterNew(tae.Runtime.Fs, name, 0, nil, false)
		assert.Nil(t, err)
		writer.SetPrimaryKey(3)
		for i := 0; i < 50; i++ {
			_, err := writer.WriteBatch(bat.AsBatch())
			assert.Nil(t, err)
			//offset++
		}
		blocks, _, err := writer.Sync(context.Background())
		assert.Nil(t, err)
		assert.Equal(t, 50, len(blocks))
		statsVec := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
		defer vector.ReleaseVector(statsVec)
		ss := writer.GetObjectStats()
		statsVec.MustAppendValue(ss[:], false)
		statsVecs = append(statsVecs, statsVec)
	}

	for _, vec := range statsVecs {
		txn, rel := tae.GetRelation()
		rel.AddDataFiles(context.Background(), vec)
		assert.NoError(t, txn.Commit(context.Background()))
	}
	for _, vec := range statsVecs {
		txn, rel := tae.GetRelation()
		err := rel.AddDataFiles(context.Background(), vec)
		assert.Error(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
	}
}

func TestDedupSnapshot1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 3
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	tae.CreateRelAndAppend(bat, true)

	targetLSN := tae.Wal.GetLSNWatermark()
	require.NotZero(t, targetLSN)
	tae.WaitAllCheckpointsFinished()
	require.GreaterOrEqual(t, tae.Wal.GetCheckpointed(), targetLSN)

	txn, rel := tae.GetRelation()
	startTS := txn.GetStartTS()
	txn.SetSnapshotTS(startTS.Next())
	txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	if !assert.NoError(t, rel.Append(context.Background(), bat)) {
		require.NoError(t, txn.Rollback(context.Background()))
		return
	}
	require.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(20, true)
}

func TestDedupSnapshot2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 3
	tae.BindSchema(schema)
	data := testutils.MockSchemaBatch(schema, 200)
	testutil.CreateRelation(t, tae.DB, "db", schema, true)

	nobjid := objectio.NewObjectid()
	name := objectio.BuildObjectNameWithObjectID(&nobjid)
	writer, err := ioutil.NewBlockWriterNew(tae.Runtime.Fs, name, 0, nil, false)
	assert.Nil(t, err)
	writer.SetPrimaryKey(3)
	_, err = writer.WriteBatch(data.AsBatch())
	assert.Nil(t, err)
	blocks, _, err := writer.Sync(context.Background())
	assert.Nil(t, err)
	assert.Equal(t, 1, len(blocks))
	statsVec := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(statsVec)
	ss := writer.GetObjectStats()
	statsVec.MustAppendValue(ss[:], false)

	nobjid = objectio.NewObjectid()
	name2 := objectio.BuildObjectNameWithObjectID(&nobjid)
	writer, err = ioutil.NewBlockWriterNew(tae.Runtime.Fs, name2, 0, nil, false)
	assert.Nil(t, err)
	writer.SetPrimaryKey(3)
	_, err = writer.WriteBatch(data.AsBatch())
	assert.Nil(t, err)
	blocks, _, err = writer.Sync(context.Background())
	assert.Nil(t, err)
	assert.Equal(t, 1, len(blocks))
	statsVec2 := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(statsVec2)
	ss = writer.GetObjectStats()
	statsVec2.MustAppendValue(ss[:], false)

	txn, rel := tae.GetRelation()
	err = rel.AddDataFiles(context.Background(), statsVec)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	startTS := txn.GetStartTS()
	txn.SetSnapshotTS(startTS.Next())
	txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	err = rel.AddDataFiles(context.Background(), statsVec2)
	assert.NoError(t, err)
	_ = txn.Commit(context.Background())
}

func TestDedupSnapshot3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 3
	tae.BindSchema(schema)
	testutil.CreateRelation(t, tae.DB, "db", schema, true)

	totalRows := 100

	bat := testutils.MockSchemaBatch(schema, int(totalRows))
	bats := bat.Split(totalRows)
	var wg sync.WaitGroup
	pool, _ := ants.NewPool(80)
	defer pool.Release()

	appendFn := func(offset uint32) func() {
		return func() {
			defer wg.Done()
			txn, _ := tae.StartTxn(nil)
			database, _ := txn.GetDatabase("db")
			rel, _ := database.GetRelationByName(schema.Name)
			err := rel.BatchDedup(bats[offset].Vecs[3])
			require.NoError(t, txn.Commit(context.Background()))
			if err != nil {
				return
			}

			txn2, _ := tae.StartTxnWithStartTSAndSnapshotTS(nil, txn.GetStartTS())
			txn2.SetDedupType(txnif.DedupPolicy_CheckIncremental)
			database, _ = txn2.GetDatabase("db")
			rel, _ = database.GetRelationByName(schema.Name)
			require.NoError(t, rel.Append(context.Background(), bats[offset]))
			// 1 fail, 4 success
			txn2.Commit(context.Background())

		}
	}

	for i := 0; i < totalRows; i++ {
		for j := 0; j < 5; j++ {
			wg.Add(1)
			err := pool.Submit(appendFn(uint32(i)))
			assert.Nil(t, err)
		}
	}
	wg.Wait()

	txn, rel := tae.GetRelation()
	for _, def := range schema.ColDefs {
		rows := testutil.GetColumnRowsByScan(t, rel, def.Idx, false)
		if totalRows != rows {
			t.Log(tae.Catalog.SimplePPString(model.PPL3))
			it := rel.MakeObjectIt(false)
			for it.Next() {
				obj := it.GetObject()
				t.Log(obj.GetMeta().(*catalog.ObjectEntry).GetObjectData().PPString(model.PPL3, 0, "", -1))
			}
		}
		require.Equal(t, totalRows, rows)
	}
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestSoftDeleteRollback(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 20
	schema.Name = "testtable"
	tae.BindSchema(schema)
	bats := testutils.MockSchemaBatch(schema, 100).Split(2)
	bat := bats[0]
	defer bat.Close()
	defer bats[1].Close()

	tae.CreateRelAndAppend(bat, true)

	// flush the table
	txn2, rel := tae.GetRelation()
	metas := testutil.GetAllBlockMetas(rel, false)
	task, err := jobs.NewFlushTableTailTask(nil, txn2, metas, nil, tae.Runtime)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	assert.NoError(t, txn2.Commit(context.Background()))

	{ // rollback the soft delete
		txn, rel := tae.GetRelation()
		it := rel.MakeObjectIt(false)
		var obj *catalog.ObjectEntry
		for it.Next() {
			obj = it.GetObject().GetMeta().(*catalog.ObjectEntry)
			if obj.IsActive() && !obj.IsAppendable() {
				break
			}
		}
		t.Log(obj.ID().String())
		assert.NoError(t, txn.GetStore().SoftDeleteObject(false, obj.AsCommonID()))
		assert.NoError(t, txn.Rollback(ctx))
	}

	tae.CheckRowsByScan(50, false)
}

func TestDeduplication(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(60, 3)
	schema.Extra.BlockMaxRows = 2
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	testutil.CreateRelation(t, tae.DB, "db", schema, true)

	rows := 10
	bat := testutils.MockSchemaBatch(schema, rows)
	bats := bat.Split(rows)

	ObjectIDs := make([]types.Objectid, 2)
	ObjectIDs[0] = objectio.NewObjectid()
	ObjectIDs[1] = objectio.NewObjectid()
	sort.Slice(ObjectIDs, func(i, j int) bool {
		return ObjectIDs[i].LE(&ObjectIDs[j])
	})

	blk1Name := objectio.BuildObjectNameWithObjectID(&ObjectIDs[1])
	writer, err := ioutil.NewBlockWriterNew(tae.Runtime.Fs, blk1Name, 0, nil, false)
	assert.NoError(t, err)
	writer.SetPrimaryKey(3)
	writer.WriteBatch(bats[0].AsBatch())
	blocks, _, err := writer.Sync(context.TODO())
	assert.NoError(t, err)
	assert.Equal(t, 1, len(blocks))

	statsVec := vector.NewVec(types.T_varchar.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(statsVec)
	ss := writer.GetObjectStats()
	statsVec.MustAppendValue(ss[:], false)

	txn, rel := tae.GetRelation()
	err = rel.AddDataFiles(context.Background(), statsVec)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	db, err := tae.Catalog.TxnGetDBEntryByName("db", txn)
	assert.NoError(t, err)
	tbl, err := db.TxnGetTableEntryByName(schema.Name, txn)
	assert.NoError(t, err)
	dataFactory := tables.NewDataFactory(
		tae.Runtime,
		tae.Dir)
	stats := objectio.NewObjectStatsWithObjectID(&ObjectIDs[0], true, false, false)
	obj, err := tbl.CreateObject(
		txn,
		new(objectio.CreateObjOpt).WithObjectStats(stats).WithIsTombstone(false), dataFactory.MakeObjectFactory())
	assert.NoError(t, err)
	txn.GetStore().AddTxnEntry(obj)
	txn.GetStore().IncreateWriteCnt("")
	assert.NoError(t, txn.Commit(context.Background()))
	assert.NoError(t, obj.PrepareCommit())
	assert.NoError(t, obj.ApplyCommit(txn.GetID()))

	txns := make([]txnif.AsyncTxn, 0)
	for i := 0; i < 5; i++ {
		for j := 1; j < rows; j++ {
			txn, _ := tae.StartTxn(nil)
			database, _ := txn.GetDatabase("db")
			rel, _ := database.GetRelationByName(schema.Name)
			_ = rel.Append(context.Background(), bats[j])
			txns = append(txns, txn)
		}
	}
	for _, txn := range txns {
		txn.Commit(context.Background())
	}
	tae.CheckRowsByScan(rows, false)
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestRW(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 10
	schema := catalog.MockSchemaAll(5, 2)
	schema.Extra.BlockMaxRows = uint32(rows)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	txn1, rel1 := tae.GetRelation()
	v := bat.Vecs[2].GetValue(2)
	filter := handle.NewEQFilter(v)
	id, row, err := rel1.GetByFilter(ctx, filter)
	assert.NoError(t, err)
	err = rel1.RangeDelete(id, row, row, handle.DT_Normal)
	assert.NoError(t, err)

	meta := rel1.GetMeta().(*catalog.TableEntry)

	cnt := 3
	for i := 0; i < cnt; i++ {
		txn2, rel2 := tae.GetRelation()
		v = bat.Vecs[2].GetValue(i + 3)
		filter = handle.NewEQFilter(v)
		id, row, err = rel2.GetByFilter(ctx, filter)
		assert.NoError(t, err)
		err = rel2.RangeDelete(id, row, row, handle.DT_Normal)
		assert.NoError(t, err)
		err = txn2.Commit(ctx)
		assert.NoError(t, err)

		err = tae.FlushTable(
			ctx, 0, meta.GetDB().ID, meta.ID,
			types.BuildTS(time.Now().UTC().UnixNano(), 0),
		)
		assert.NoError(t, err)
	}

	err = txn1.Commit(ctx)
	assert.NoError(t, err)

	{
		txn, rel := tae.GetRelation()
		rcnt := testutil.GetColumnRowsByScan(t, rel, 2, true)
		assert.Equal(t, rows-cnt-1, rcnt)
		assert.NoError(t, txn.Commit(ctx))
	}
}

func TestReplayDeletes(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 250
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	bats := bat.Split(5)
	tae.CreateRelAndAppend(bats[0], true)
	//nablk
	tae.CompactBlocks(false)
	//deletes
	txn, rel := tae.GetRelation()
	blk := testutil.GetOneObject(rel)
	rel.RangeDelete(blk.Fingerprint(), 1, 49, handle.DT_Normal)
	assert.NoError(t, txn.Commit(context.Background()))
	//the next blk to compact
	tae.DoAppend(bats[1])
	//keep the Object appendable
	tae.DoAppend(bats[2])
	//compact nablk and its next blk
	txn2, rel := tae.GetRelation()
	blkEntry := testutil.GetOneTombstoneMeta(rel)
	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	task, err := jobs.NewFlushTableTailTask(nil, txn, nil, []*catalog.ObjectEntry{blkEntry}, tae.Runtime)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	assert.NoError(t, txn2.Commit(context.Background()))
}
func TestApplyDeltalocation1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 10
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	// apply deleteloc fails on ablk
	v1 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	ok, err := tae.TryDeleteByDeltaloc([]any{v1})
	assert.NoError(t, err)
	assert.True(t, ok)

	tae.CompactBlocks(false)
	filter := handle.NewEQFilter(v1)
	txn, rel := tae.GetRelation()
	_, _, err = rel.GetByFilter(context.Background(), filter)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	// apply deltaloc fails if there're persisted deletes
	v2 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(2)
	ok, err = tae.TryDeleteByDeltaloc([]any{v2})
	assert.NoError(t, err)
	assert.True(t, ok)

	// apply deltaloc fails if there're deletes in memory
	tae.CompactBlocks(false)
	v3 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
	filter = handle.NewEQFilter(v3)
	txn, rel = tae.GetRelation()
	id, offset, err := rel.GetByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	v4 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(4)
	ok, err = tae.TryDeleteByDeltaloc([]any{v4})
	assert.NoError(t, err)
	assert.True(t, ok)

}

// test compact
func TestApplyDeltalocation2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 10
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	bats := bat.Split(10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(false)

	v3 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
	v5 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(5)
	filter3 := handle.NewEQFilter(v3)
	filter5 := handle.NewEQFilter(v5)

	// test logtail
	tae.LogtailMgr.RegisterCallback(logtail.MockCallback)
	tae.TryDeleteByDeltaloc([]any{v3, v5})
	t.Log(tae.Catalog.SimplePPString(3))

	txn, rel := tae.GetRelation()
	_, _, err := rel.GetByFilter(context.Background(), filter5)
	assert.Error(t, err)
	_, _, err = rel.GetByFilter(context.Background(), filter3)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(8, true)

	tae.Restart(context.Background())
	txn, rel = tae.GetRelation()
	_, _, err = rel.GetByFilter(context.Background(), filter5)
	assert.Error(t, err)
	_, _, err = rel.GetByFilter(context.Background(), filter3)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(8, true)

	// test dedup
	tae.DoAppend(bats[3])
	tae.CheckRowsByScan(9, true)

	// test compact
	tae.CompactBlocks(false)
	txn, rel = tae.GetRelation()
	_, _, err = rel.GetByFilter(context.Background(), filter5)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(9, true)

	tae.Restart(context.Background())
	txn, rel = tae.GetRelation()
	_, _, err = rel.GetByFilter(context.Background(), filter5)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(9, true)
}

func TestApplyDeltalocation3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 10
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(false)

	v3 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
	filter3 := handle.NewEQFilter(v3)

	// apply deltaloc failed if there're new deletes

	v5 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(5)
	filter5 := handle.NewEQFilter(v5)
	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	ok, err := tae.TryDeleteByDeltalocWithTxn([]any{v3}, txn)
	assert.NoError(t, err)
	assert.True(t, ok)

	{
		// delete v5
		txn2, rel2 := tae.GetRelation()
		err = rel2.DeleteByFilter(context.Background(), filter5)
		assert.NoError(t, err)
		assert.NoError(t, txn2.Commit(context.Background()))
	}
	tae.CheckRowsByScan(9, true)

	assert.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(8, true)

	// delete v5
	v4 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(4)
	filter4 := handle.NewEQFilter(v4)
	txn2, rel2 := tae.GetRelation()
	err = rel2.DeleteByFilter(context.Background(), filter4)
	assert.NoError(t, err)

	tae.CheckRowsByScan(8, true)

	assert.NoError(t, txn2.Commit(context.Background()))
	tae.CheckRowsByScan(7, true)

	txn, rel := tae.GetRelation()
	_, _, err = rel.GetByFilter(context.Background(), filter3)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

}

func TestApplyDeltalocation4(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 10
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	bats := bat.Split(rows)
	tae.CreateRelAndAppend(bat, true)

	tae.CompactBlocks(false)

	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	v5 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(5)
	tae.TryDeleteByDeltalocWithTxn([]any{v5}, txn)
	v1 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	filter1 := handle.NewEQFilter(v1)
	db, err := txn.GetDatabase("db")
	assert.NoError(t, err)
	rel, err := db.GetRelationByName(schema.Name)
	assert.NoError(t, err)
	err = rel.DeleteByFilter(context.Background(), filter1)
	assert.NoError(t, err)
	tae.DoAppendWithTxn(bats[1], txn, false)
	tae.DoAppendWithTxn(bats[5], txn, false)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.CheckRowsByScan(rows, true)

	tae.Restart(ctx)

	tae.CheckRowsByScan(rows, true)
}

func TestReplayPersistedDelete(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 10
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(false)

	v3 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
	filter3 := handle.NewEQFilter(v3)
	txn, rel := tae.GetRelation()
	id, offset, err := rel.GetByFilter(context.Background(), filter3)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	ok, err := tae.TryDeleteByDeltaloc([]any{v3})
	assert.NoError(t, err)
	assert.True(t, ok)

	tae.Restart(context.Background())

	txn, rel = tae.GetRelation()
	err = rel.RangeDelete(id, offset, offset, handle.DT_Normal)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestSnapshotCheckpoint(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctx := context.Background()

			opts := new(options.Options)
			opts = config.WithLongScanAndCKPOpts(opts)
			options.WithDisableGCCheckpoint()(opts)
			tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
			defer tae.Close()
			db := tae.DB

			schema1 := catalog.MockSchemaAll(13, 2)
			schema1.Extra.BlockMaxRows = 10
			schema1.Extra.ObjectMaxBlocks = 2

			schema2 := catalog.MockSchemaAll(13, 2)
			schema2.Extra.BlockMaxRows = 10
			schema2.Extra.ObjectMaxBlocks = 2
			var rel1 handle.Relation
			{
				txn, _ := db.StartTxn(nil)
				database, err := txn.CreateDatabase("db", "", "")
				assert.Nil(t, err)
				rel1, err = database.CreateRelation(schema1)
				assert.Nil(t, err)
				_, err = database.CreateRelation(schema2)
				assert.Nil(t, err)
				assert.Nil(t, txn.Commit(context.Background()))
			}
			bat := testutils.MockSchemaBatch(schema1, int(schema1.Extra.BlockMaxRows*10-1))
			defer bat.Close()
			bats := bat.Split(bat.Length())

			pool, err := ants.NewPool(20)
			assert.Nil(t, err)
			defer pool.Release()
			var wg sync.WaitGroup

			for i := 0; i < len(bats)/2; i++ {
				wg.Add(2)
				err = pool.Submit(testutil.AppendClosure(t, bats[i], schema1.Name, db, &wg))
				assert.Nil(t, err)
				err = pool.Submit(testutil.AppendClosure(t, bats[i], schema2.Name, db, &wg))
				assert.Nil(t, err)
			}
			wg.Wait()
			ts := types.BuildTS(time.Now().UTC().UnixNano(), 0)
			db.ForceCheckpoint(ctx, ts)
			snapshot := types.BuildTS(time.Now().UTC().UnixNano(), 0)
			db.ForceCheckpoint(ctx, snapshot)
			tae.ForceCheckpoint()
			testutil.WaitAllCheckpointsFinished(t, db)
			var wg2 sync.WaitGroup
			for i := len(bats) / 2; i < len(bats); i++ {
				wg2.Add(2)
				err = pool.Submit(testutil.AppendClosure(t, bats[i], schema1.Name, db, &wg2))
				assert.Nil(t, err)
				err = pool.Submit(testutil.AppendClosure(t, bats[i], schema2.Name, db, &wg2))
				assert.Nil(t, err)
			}
			wg2.Wait()
			t.Log(tae.Catalog.SimplePPString(3))
			tae.ForceCheckpoint()
			tae.ForceCheckpoint()
			tbl := rel1.GetMeta().(*catalog.TableEntry)
			db2, err := db.Catalog.GetDatabaseByID(tbl.GetDB().ID)
			assert.NoError(t, err)
			tbl2, err := db2.GetTableEntryByID(tbl.ID)
			assert.NoError(t, err)
			ckps, err := checkpoint.ListSnapshotCheckpoint(ctx, "", db.Opts.Fs, snapshot, db.BGCheckpointRunner.GetCheckpointMetaFiles())
			assert.Nil(t, err)
			objects := make(map[string]struct{})
			tombstones := make(map[string]struct{})
			for _, ckp := range ckps {
				reader := logtail.NewCKPReaderWithTableID_V2(
					logtail.CheckpointCurrentVersion,
					ckp.GetLocation(),
					rel1.ID(),
					engine.DebugAllocator,
					tae.Opts.Fs,
				)
				err = reader.ReadMeta(ctx)
				assert.NoError(t, err)
				reader.ConsumeCheckpointWithTableID(
					ctx,
					func(ctx context.Context, fs fileservice.FileService, obj objectio.ObjectEntry, isTombstone bool) (err error) {
						if isTombstone {
							tombstones[obj.ObjectName().String()] = struct{}{}
						} else {
							objects[obj.ObjectName().String()] = struct{}{}
						}
						return
					},
				)
			}
			p := &catalog.LoopProcessor{}
			p.ObjectFn = func(oe *catalog.ObjectEntry) error {
				if oe.CreatedAt.GT(&snapshot) {
					return nil
				}
				_, ok := objects[oe.ObjectName().String()]
				assert.True(t, ok)
				return nil
			}
			p.TombstoneFn = func(oe *catalog.ObjectEntry) error {
				if oe.CreatedAt.GT(&snapshot) {
					return nil
				}
				_, ok := tombstones[oe.ObjectName().String()]
				assert.True(t, ok)
				return nil
			}
			err = tbl2.RecurLoop(p)
			assert.NoError(t, err)
		},
	)
}

func TestEstimateMemSize(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	schemaBig := catalog.MockSchemaAll(14, 1)

	schema50rowSize := 0
	{
		tae.BindSchema(schema)
		bat := testutils.MockSchemaBatch(schema, 50)
		testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat, true)
		txn, rel := tae.GetRelation()
		blk := testutil.GetOneBlockMeta(rel)
		size1 := blk.GetObjectData().EstimateMemSize()
		schema50rowSize = size1

		blkID := objectio.NewBlockidWithObjectID(blk.ID(), 0)
		err := rel.DeleteByPhyAddrKey(objectio.NewRowid(&blkID, 1))
		assert.NoError(t, err)
		size2 := blk.GetObjectData().EstimateMemSize()

		err = rel.DeleteByPhyAddrKey(objectio.NewRowid(&blkID, 5))
		assert.NoError(t, err)
		size3 := blk.GetObjectData().EstimateMemSize()
		// assert.Less(t, size1, size2)
		// assert.Less(t, size2, size3)
		assert.NoError(t, txn.Rollback(ctx))
		size4 := blk.GetObjectData().EstimateMemSize()
		t.Log(size1, size2, size3, size4)
	}

	{
		tae.BindSchema(schemaBig)
		bat := testutils.MockSchemaBatch(schemaBig, 50)
		testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schemaBig, bat, false)
		txn, rel := tae.GetRelation()
		blk := testutil.GetOneBlockMeta(rel)
		size1 := blk.GetObjectData().EstimateMemSize()

		blkID := objectio.NewBlockidWithObjectID(blk.ID(), 0)
		err := rel.DeleteByPhyAddrKey(objectio.NewRowid(&blkID, 1))
		assert.NoError(t, err)

		size2 := blk.GetObjectData().EstimateMemSize()

		err = rel.DeleteByPhyAddrKey(objectio.NewRowid(&blkID, 5))
		assert.NoError(t, err)
		size3 := blk.GetObjectData().EstimateMemSize()

		assert.NoError(t, txn.Commit(ctx))

		txn, rel = tae.GetRelation()
		tombstone := testutil.GetOneTombstoneMeta(rel)
		size4 := tombstone.GetObjectData().EstimateMemSize()

		t.Log(size1, size2, size3, size4)
		assert.Equal(t, size1, size2)
		assert.Equal(t, size2, size3)
		assert.NotZero(t, size4)
		assert.Less(t, schema50rowSize, size1)
		assert.NoError(t, txn.Commit(ctx))
	}
}

func TestColumnCount(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	{
		txn, rel := tae.GetRelation()
		for i := 0; i < 500; i++ {
			colName := fmt.Sprintf("col %d", i)
			err := rel.AlterTable(context.TODO(), api.NewAddColumnReq(0, 0, colName, types.NewProtoType(types.T_char), 5))
			assert.NoError(t, err)
		}
		assert.Nil(t, txn.Commit(context.Background()))
	}

	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	db, err := txn.GetDatabase("db")
	assert.NoError(t, err)
	_, err = db.DropRelationByName(schema.Name)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	commitTS := txn.GetCommitTS()
	tae.Catalog.GCByTS(context.Background(), commitTS.Next())
}

func TestCollectDeletesInRange1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 2)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	txn, rel := tae.GetRelation()
	v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	filter := handle.NewEQFilter(v)
	err := rel.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = txn.Commit(context.Background())
	assert.NoError(t, err)

	txn, rel = tae.GetRelation()
	v = bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	filter = handle.NewEQFilter(v)
	err = rel.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = txn.Commit(context.Background())
	assert.NoError(t, err)

	tae.CheckCollectTombstoneInRange()
}

func TestCollectDeletesInRangeWithActiveTombstoneDrop(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 2)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	txn, rel := tae.GetRelation()
	dataObj := testutil.GetOneObject(rel)
	dataObjectID := *dataObj.GetID()
	filter := handle.NewEQFilter(bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0))
	require.NoError(t, rel.DeleteByFilter(ctx, filter))
	require.NoError(t, txn.Commit(ctx))

	dropTxn, dropRel := tae.GetRelation()
	defer dropTxn.Rollback(ctx)
	tombstone := testutil.GetOneTombstoneMeta(dropRel)
	// Model a concurrent tombstone flush after it installs the D entry but
	// before the flush transaction starts committing.
	require.NoError(t, dropTxn.GetStore().SoftDeleteObject(true, tombstone.AsCommonID()))
	dropped := tombstone.GetLatestNode()
	require.True(t, dropped.IsDEntry())
	require.False(t, dropped.HasDropCommitted())
	require.Equal(t, txnif.UncommitTS, dropped.GetDeletedAt())

	tableEntry := dropRel.GetMeta().(*catalog.TableEntry)
	deletes, err := tables.TombstoneRangeScanByObject(
		ctx,
		tableEntry,
		dataObjectID,
		types.TS{},
		dropTxn.GetStartTS(),
		engine.DefaultAllocator,
		tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	require.NotNil(t, deletes)
	defer deletes.Close()
	require.Equal(t, 1, deletes.Length())
}

func TestCollectDeletesInRangeWithUninitializedTombstoneZoneMap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	testEng := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer testEng.Close()
	schema := catalog.MockSchemaAll(2, 1)
	testEng.BindSchema(schema)
	rows := testutils.MockSchemaBatch(schema, 2)
	defer rows.Close()
	testEng.CreateRelAndAppend(rows, true)

	deleteTxn, deleteRel := testEng.GetRelation()
	dataObject := testutil.GetOneObject(deleteRel)
	dataObjectID := *dataObject.GetID()
	filter := handle.NewEQFilter(rows.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0))
	require.NoError(t, deleteRel.DeleteByFilter(ctx, filter))
	require.NoError(t, deleteTxn.Commit(ctx))
	deleteTS := deleteTxn.GetCommitTS()

	dropTxn, dropRel := testEng.GetRelation()
	tombstone := testutil.GetOneTombstoneMeta(dropRel)
	// Simulate an unavailable object-level summary while preserving the real,
	// nonempty in-memory tombstone history. The scanner must consult that
	// history rather than infer that an unknown summary means no matching row.
	missingZoneMap := make(objectio.ZoneMap, objectio.ZoneMapSize)
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(tombstone.GetObjectStats(), missingZoneMap))
	require.False(t, tombstone.SortKeyZoneMap().IsInited())
	require.Zero(t, tombstone.GetObjectStats().Rows())
	require.Zero(t, tombstone.GetObjectStats().BlkCnt())
	rowsInMemory, err := tombstone.GetObjectData().Rows()
	require.NoError(t, err)
	require.Positive(t, rowsInMemory)
	tombstoneID := *tombstone.ID()
	require.NoError(t, dropRel.SoftDeleteObject(&tombstoneID, true))
	require.NoError(t, dropTxn.Commit(ctx))

	readTxn, readRel := testEng.GetRelation()
	defer readTxn.Rollback(ctx)
	table := readRel.GetMeta().(*catalog.TableEntry)
	deletes, err := tables.TombstoneRangeScanByObject(
		ctx, table, dataObjectID, types.TS{}, readTxn.GetStartTS(),
		engine.DefaultAllocator, testEng.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	require.NotNil(t, deletes)
	defer deletes.Close()
	require.Equal(t, 1, deletes.Length())
	require.Equal(
		t,
		types.NewRowIDWithObjectIDBlkNumAndRowID(dataObjectID, 0, 0),
		deletes.Vecs[objectio.TombstoneAttr_Rowid_Idx].GetValue(0),
	)
	require.Equal(
		t,
		rows.Vecs[schema.GetPrimaryKey().Idx].GetValue(0),
		deletes.Vecs[objectio.TombstoneAttr_PK_Idx].GetValue(0),
	)
	require.Equal(t, deleteTS, deletes.Vecs[objectio.TombstoneAttr_NA_CommitTs_Idx].GetValue(0))

	// Preserve the range and target filters: unknown metadata must not make an
	// unrelated object or an out-of-range delete visible.
	otherDeletes, err := tables.TombstoneRangeScanByObject(
		ctx, table, objectio.NewObjectid(), types.TS{}, readTxn.GetStartTS(),
		engine.DefaultAllocator, testEng.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	if otherDeletes != nil {
		otherDeletes.Close()
	}
	require.Nil(t, otherDeletes)

	outOfRangeDeletes, err := tables.TombstoneRangeScanByObject(
		ctx, table, dataObjectID, deleteTS.Next(), readTxn.GetStartTS(),
		engine.DefaultAllocator, testEng.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	if outOfRangeDeletes != nil {
		outOfRangeDeletes.Close()
	}
	require.Nil(t, outOfRangeDeletes)
}

func TestCollectDeletesInRangeAfterEmptyTombstoneFlush(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	testEng := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer testEng.Close()
	schema := catalog.MockSchemaAll(2, 1)
	testEng.BindSchema(schema)
	rows := testutils.MockSchemaBatch(schema, 1)
	defer rows.Close()
	testEng.CreateRelAndAppend(rows, true)

	txn, rel := testEng.GetRelation()
	dataObjectID := *testutil.GetOneObject(rel).GetID()
	empty, err := rel.CreateObject(true)
	require.NoError(t, err)
	tombstone := empty.GetMeta().(*catalog.ObjectEntry)
	tombstoneID := *tombstone.ID()
	require.NoError(t, empty.Close())
	require.NoError(t, txn.Commit(ctx))
	require.True(t, tombstone.GetObjectData().PrepareCompact())
	require.False(t, tombstone.SortKeyZoneMap().IsInited())

	flushTxn, _ := testEng.GetRelation()
	flushStart := flushTxn.GetStartTS()
	task, err := jobs.NewFlushTableTailTask(nil, flushTxn, nil, []*catalog.ObjectEntry{tombstone}, testEng.Runtime)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))
	require.NoError(t, flushTxn.Commit(ctx))
	flushTS := flushTxn.GetCommitTS()
	rowsInMemory, err := tombstone.GetObjectData().Rows()
	require.NoError(t, err)
	require.Zero(t, rowsInMemory)

	checkEmptyScan := func(table *catalog.TableEntry, start, end types.TS) {
		deletes, err := tables.TombstoneRangeScanByObject(
			ctx, table, dataObjectID, start, end,
			engine.DefaultAllocator, testEng.Runtime.VectorPool.Small,
		)
		require.NoError(t, err)
		if deletes != nil {
			deletes.Close()
		}
		require.Nil(t, deletes)
	}
	assertDroppedEntry := func(table *catalog.TableEntry) *catalog.ObjectEntry {
		dropped, err := table.GetObjectByID(&tombstoneID, true)
		require.NoError(t, err)
		require.True(t, dropped.IsDEntry())
		require.True(t, dropped.HasDropCommitted())
		require.Equal(t, tombstoneID, *dropped.ID())
		created := dropped.GetPrevVersion()
		require.NotNil(t, created)
		require.True(t, created.IsCEntry())
		require.Equal(t, tombstoneID, *created.ID())
		require.Same(t, created.GetObjectData(), dropped.GetObjectData(), "C and D entries share one object-data owner")
		require.False(t, dropped.SortKeyZoneMap().IsInited())
		require.Zero(t, dropped.GetObjectStats().Extent().Length(), "empty flush must not invent a persisted extent")
		return dropped
	}
	func() {
		readTxn, readRel := testEng.GetRelation()
		defer readTxn.Rollback(ctx)
		table := readRel.GetMeta().(*catalog.TableEntry)
		dropped := assertDroppedEntry(table)
		require.Same(t, tombstone.GetObjectData(), dropped.GetObjectData(), "the original C entry remains the shared data owner")
		checkEmptyScan(table, types.TS{}, flushStart)
		checkEmptyScan(table, types.TS{}, readTxn.GetStartTS())
		checkEmptyScan(table, flushTS.Next(), readTxn.GetStartTS())
	}()

	// The catalog candidate can survive WAL replay even though the empty flush
	// produced no object file. Keep the same range-scan contract after restart.
	testEng.Restart(ctx)
	func() {
		replayTxn, replayRel := testEng.GetRelation()
		defer replayTxn.Rollback(ctx)
		table := replayRel.GetMeta().(*catalog.TableEntry)
		replayed := assertDroppedEntry(table)
		rowsInMemory, err := replayed.GetObjectData().Rows()
		require.NoError(t, err)
		require.Zero(t, rowsInMemory)
		checkEmptyScan(table, types.TS{}, replayTxn.GetStartTS())
	}()
}

func TestCollectDeletesInRange2(t *testing.T) {
	// DebugAllocator is shared by the package; check only this test's bytes.
	debugBaseline := engine.DebugAllocator.CurrNB()
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 50)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(false)

	txn, rel := tae.GetRelation()
	blk := testutil.GetOneObject(rel)
	rowidVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	expectedRowIDs := make([]types.Rowid, 4)
	for i := 0; i < 4; i++ {
		rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(*blk.GetID(), 0, uint32(i))
		expectedRowIDs[i] = rowID
		rowidVec.MustAppendValue(rowID, false)
	}
	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	expectedPKs := make([]any, 4)
	for i := 0; i < 4; i++ {
		pk, _, err := rel.GetValue(blk.Fingerprint(), uint32(i), uint16(schema.GetPrimaryKey().Idx), true)
		require.NoError(t, err)
		expectedPKs[i] = pk
		pkVec.MustAppendValue(pk, false)
	}
	stats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowidVec, pkVec, schema, txn)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	vector.ReleaseVector(pkVec)
	vector.ReleaseVector(rowidVec)
	assert.Equal(t, debugBaseline, engine.DebugAllocator.CurrNB())

	txn, rel = tae.GetRelation()
	blk = testutil.GetOneObject(rel)
	//ok, err := rel.TryDeleteByDeltaloc(blk.Fingerprint(), deltaLoc)
	ok, err := rel.AddPersistedTombstoneFile(blk.Fingerprint(), stats)
	assert.True(t, ok)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
	persistedCommitTS := txn.GetCommitTS()

	t.Log(tae.Catalog.SimplePPString(3))
	txn, rel = tae.GetRelation()
	blk = testutil.GetOneObject(rel)
	tableEntry := rel.GetMeta().(*catalog.TableEntry)
	persistedID := stats.ObjectName().ObjectId()
	persistedTombstone, err := tableEntry.GetObjectByID(persistedID, true)
	require.NoError(t, err)
	require.Equal(t, *persistedID, *persistedTombstone.ID())
	require.Equal(t, persistedCommitTS, persistedTombstone.GetCreatedAt())
	require.True(t, persistedTombstone.SortKeyZoneMap().IsInited())
	expectedCommitTS := persistedTombstone.GetCreatedAt()
	assertPersistedRows := func(deletes *batch.BatchWithDeletes) {
		t.Helper()
		require.NotNil(t, deletes)
		defer deletes.Close()
		require.Equal(t, 4, deletes.Length())
		for i := range expectedRowIDs {
			require.Equal(t, expectedRowIDs[i], deletes.Vecs[objectio.TombstoneAttr_Rowid_Idx].GetValue(i))
			require.Equal(t, expectedPKs[i], deletes.Vecs[objectio.TombstoneAttr_PK_Idx].GetValue(i))
			require.Equal(t, expectedCommitTS, deletes.Vecs[objectio.TombstoneAttr_NA_CommitTs_Idx].GetValue(i))
		}
	}
	validDeletes, err := tables.TombstoneRangeScanByObject(
		ctx, tableEntry, *blk.GetID(), types.TS{}, txn.GetStartTS(), engine.DefaultAllocator, tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	assertPersistedRows(validDeletes)

	// A real persisted CN tombstone still has valid block metadata and payload;
	// remove only the catalog object's pruning summary to exercise the scanner's
	// unknown-ZM fallback through the persisted-node/file reader path.
	originalZoneMap := persistedTombstone.SortKeyZoneMap().Clone()
	missingZoneMap := make(objectio.ZoneMap, objectio.ZoneMapSize)
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(persistedTombstone.GetObjectStats(), missingZoneMap))
	require.False(t, persistedTombstone.SortKeyZoneMap().IsInited())
	defer func() {
		if !persistedTombstone.SortKeyZoneMap().IsInited() {
			if err := objectio.SetObjectStatsSortKeyZoneMap(persistedTombstone.GetObjectStats(), originalZoneMap); err != nil {
				t.Errorf("restore persisted tombstone ZM: %v", err)
			}
		}
	}()
	unknownDeletes, err := tables.TombstoneRangeScanByObject(
		ctx, tableEntry, *blk.GetID(), types.TS{}, txn.GetStartTS(), engine.DefaultAllocator, tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	assertPersistedRows(unknownDeletes)
	unrelatedDeletes, err := tables.TombstoneRangeScanByObject(
		ctx, tableEntry, objectio.NewObjectid(), types.TS{}, txn.GetStartTS(), engine.DefaultAllocator, tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	if unrelatedDeletes != nil {
		unrelatedDeletes.Close()
	}
	require.Nil(t, unrelatedDeletes)
	outOfRangeDeletes, err := tables.TombstoneRangeScanByObject(
		ctx, tableEntry, *blk.GetID(), persistedCommitTS.Next(), txn.GetStartTS(), engine.DefaultAllocator, tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	if outOfRangeDeletes != nil {
		outOfRangeDeletes.Close()
	}
	require.Nil(t, outOfRangeDeletes)
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(persistedTombstone.GetObjectStats(), originalZoneMap))
	require.True(t, persistedTombstone.SortKeyZoneMap().IsInited())
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	v1 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(4)
	filter := handle.NewEQFilter(v1)
	err = rel.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	txn, rel = tae.GetRelation()
	blk = testutil.GetOneObject(rel)
	tableEntry = rel.GetMeta().(*catalog.TableEntry)
	deletes, err := tables.TombstoneRangeScanByObject(
		ctx, tableEntry, *blk.GetID(), types.TS{}, txn.GetStartTS(), engine.DefaultAllocator, tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	require.NotNil(t, deletes)
	defer deletes.Close()
	require.Equal(t, 5, deletes.Length())
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestGlobalCheckpoint7(t *testing.T) {
	ctx := context.Background()

	opts := config.WithQuickScanAndCKPOpts(nil)
	options.WithCheckpointGlobalMinCount(3)(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	_, err = txn.CreateDatabase("db1", "sql", "typ")
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.WaitAllCheckpointsFinished()
	assert.Equal(t, uint64(0), tae.Wal.GetPenddingCnt())
	testutils.WaitExpect(
		1000,
		func() bool {
			return len(tae.BGCheckpointRunner.GetAllCheckpoints()) > 0
		},
	)

	entries := tae.BGCheckpointRunner.GetAllCheckpoints()
	for _, e := range entries {
		t.Logf("%s", e.String())
	}
	assert.Equal(t, 1, len(entries))

	tae.Restart(context.Background())

	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	_, err = txn.CreateDatabase("db2", "sql", "typ")
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.WaitAllCheckpointsFinished()
	assert.Equal(t, uint64(0), tae.Wal.GetPenddingCnt())

	entries = tae.BGCheckpointRunner.GetAllCheckpoints()
	for _, e := range entries {
		t.Logf("%s", e.String())
	}
	assert.Equal(t, 2, len(entries))

	tae.Restart(context.Background())

	txn, err = tae.StartTxn(nil)
	assert.NoError(t, err)
	_, err = txn.CreateDatabase("db3", "sql", "typ")
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))

	tae.WaitAllCheckpointsFinished()
	assert.Equal(t, uint64(0), tae.Wal.GetPenddingCnt())

	testutils.WaitExpect(10000, func() bool {
		maxGCKP := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
		if maxGCKP != nil && maxGCKP.IsFinished() {
			return true
		}
		return false
	})

	entries = tae.BGCheckpointRunner.GetAllCheckpoints()
	for _, e := range entries {
		t.Logf("%s", e.String())
	}
	assert.Equal(t, 1, len(entries))

}

func TestSplitCommand(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	//opts.MaxMessageSize = txnbase.CmdBufReserved + 2*1024
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 50)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	tae.CheckRowsByScan(50, false)
	t.Log(tae.Catalog.SimplePPString(3))
	tae.Restart(context.Background())
	t.Log(tae.Catalog.SimplePPString(3))
	tae.CheckRowsByScan(50, false)
}

func TestFlushAndAppend(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 50)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	txn, rel := tae.GetRelation()
	var metas []*catalog.ObjectEntry
	it := rel.MakeObjectIt(false)
	for it.Next() {
		blk := it.GetObject()
		meta := blk.GetMeta().(*catalog.ObjectEntry)
		metas = append(metas, meta)
	}
	it.Next()
	_ = txn.Commit(context.Background())

	txn, _ = tae.GetRelation()

	tae.DeleteAll(true)

	task, err := jobs.NewFlushTableTailTask(nil, txn, metas, nil, tae.Runtime)
	assert.NoError(t, err)
	_ = task.OnExec(context.Background())

	txn2, _ := tae.GetRelation()

	_ = txn.Commit(context.Background())

	tae.DoAppendWithTxn(bat, txn2, true)

	t.Log(tae.Catalog.SimplePPString(3))
	err = txn2.Commit(context.Background())
	assert.NoError(t, err)

}

func TestFlushAndAppend2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 50)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	txn, rel := tae.GetRelation()
	var metas []*catalog.ObjectEntry
	it := rel.MakeObjectIt(false)
	for it.Next() {
		blk := it.GetObject()
		meta := blk.GetMeta().(*catalog.ObjectEntry)
		metas = append(metas, meta)
	}
	it.Close()
	_ = txn.Commit(context.Background())

	txn, _ = tae.GetRelation()

	task, err := jobs.NewFlushTableTailTask(nil, txn, metas, nil, tae.Runtime)
	assert.NoError(t, err)
	_ = task.OnExec(context.Background())

	tae.DeleteAll(true)

	txn2, _ := tae.GetRelation()

	_ = txn.Commit(context.Background())

	tae.DoAppendWithTxn(bat, txn2, true)

	t.Log(tae.Catalog.SimplePPString(3))
	err = txn2.Commit(context.Background())
	assert.NoError(t, err)

	p := &catalog.LoopProcessor{}
	p.TombstoneFn = func(oe *catalog.ObjectEntry) error {
		prepareTS := oe.GetLastMVCCNode().GetPrepare()
		assert.False(t, prepareTS.Equal(&txnif.UncommitTS), oe.ID().String())
		return nil
	}
	tae.Catalog.RecurLoop(p)
}

func TestDeletesInMerge(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 50)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	objID := testutil.GetOneObject(rel).Fingerprint()
	rel.RangeDelete(objID, 0, 0, handle.DT_Normal)
	txn.Commit(ctx)

	t.Log(tae.Catalog.SimplePPString(3))

	txn, _ = tae.StartTxn(nil)
	obj := testutil.GetOneBlockMeta(rel)
	task, _ := jobs.NewMergeObjectsTask(
		nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime,
		options.DefaultMaxOsizeObjBytes, false)
	task.Execute(ctx)
	{
		txn, rel := tae.GetRelation()
		obj := testutil.GetOneTombstoneMeta(rel)
		task, _ := jobs.NewFlushTableTailTask(nil, txn, nil, []*catalog.ObjectEntry{obj}, tae.Runtime)
		task.Execute(ctx)
		txn.Commit(ctx)
	}

	txn.Commit(ctx)
}

func TestDedupAndFlush(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	options.WithGlobalVersionInterval(time.Microsecond)(opts)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()

	tae.CreateRelAndAppend(bat, true)

	flushTxn, rel := tae.GetRelation()

	obj := testutil.GetOneBlockMeta(rel)
	task, err := jobs.NewFlushTableTailTask(nil, flushTxn, []*catalog.ObjectEntry{obj}, nil, tae.Runtime)
	assert.NoError(t, err)
	err = task.OnExec(ctx)
	assert.NoError(t, err)

	{
		// mock update
		txn, rel := tae.GetRelation()
		v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
		filter := handle.NewEQFilter(v)
		err := rel.DeleteByFilter(context.Background(), filter)
		assert.NoError(t, err)
		err = rel.Append(ctx, bat)
		assert.NoError(t, err)
		err = txn.Commit(context.Background())
		assert.NoError(t, err)
	}

	assert.NoError(t, flushTxn.Commit(ctx))
}

func TestTransferDeletes(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)

	tae.CreateRelAndAppend(bat, true)

	txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
	blkMetas := testutil.GetAllBlockMetas(rel, false)
	task, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, blkMetas, nil, tae.DB.Runtime)
	assert.NoError(t, err)
	err = task.OnExec(ctx)
	assert.NoError(t, err)

	txn2, rel := tae.GetRelation()
	filter := handle.NewEQFilter(bat.Vecs[0].GetValue(0))
	assert.NoError(t, rel.UpdateByFilter(ctx, filter, 1, int32(3), false))
	var wg sync.WaitGroup
	txn.SetApplyCommitFn(func(at txnif.AsyncTxn) error {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, txn2.PrePrepare(ctx))
		}()
		time.Sleep(time.Millisecond * 100)
		return txn.GetStore().ApplyCommit()
	})
	assert.NoError(t, txn.Commit(ctx))
	wg.Wait()
}

func TestFreezeTransferIncludesMergeAtUpperBound(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	mergeTxn, mergeRel := tae.GetRelation()
	source := testutil.GetOneBlockMeta(mergeRel)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, []*catalog.ObjectEntry{source}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))

	// Resolve the row while the merge source is still visible, so the update's
	// tombstone initially points at the source object.
	updateTxn, updateRel := tae.GetRelation()
	updateTxn.SetDedupType(txnif.DedupPolicy_CheckAll)
	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	require.NoError(t, updateRel.UpdateByFilter(
		ctx, handle.NewEQFilter(pk), 1, int32(42), false,
	))

	require.NoError(t, mergeTxn.Commit(ctx))
	droppedSource := source.GetLatestNode()
	require.NotNil(t, droppedSource)
	dropTS := droppedSource.GetDeleteAt()
	require.False(t, dropTS.IsEmpty())
	originalNow := tae.Runtime.Now
	tae.Runtime.Now = func() types.TS { return dropTS }
	defer func() { tae.Runtime.Now = originalNow }()

	// Transfer uses dropTS as an inclusive upper fence. The source tombstone
	// must be transferred before the queued conflict check sees the dropped
	// source object.
	require.NoError(t, updateTxn.GetStore().Freeze(ctx))
	require.NoError(t, updateTxn.Commit(ctx))
	tae.CheckRowsByScan(1, true)
}

func TestFreezeConflictingUpdatesAfterMergeReturnWW(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(3, []int{0, 1})
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	stageUpdate := func(value int32) txnif.AsyncTxn {
		txn, rel := tae.GetRelation()
		txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
		require.NoError(t, rel.UpdateByFilter(
			ctx, handle.NewEQFilter(pk), 2, value, false,
		))
		return txn
	}
	firstTxn := stageUpdate(10)
	secondTxn := stageUpdate(20)

	mergeTxn, mergeRel := tae.GetRelation()
	source := testutil.GetOneBlockMeta(mergeRel)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, []*catalog.ObjectEntry{source}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))
	require.NoError(t, mergeTxn.Commit(ctx))

	require.NoError(t, firstTxn.GetStore().Freeze(ctx))
	require.NoError(t, firstTxn.Commit(ctx))

	// Both optimistic updates deleted the same pre-merge physical row. Once the
	// first update commits, the second must surface a retryable write conflict.
	// Reporting a data-PK duplicate here leaks an internal dedup ordering detail
	// to the SQL client instead of retrying the TPCC update transaction.
	err = secondTxn.GetStore().Freeze(ctx)
	if err != nil {
		_ = secondTxn.Rollback(ctx)
	}
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), err)
}

// TestGetByFilterAfterMergeKeepsTheNewAppend verifies that merging the old
// data object does not hide the replacement row appended by an update. The
// visible object order is by object CreatedAt, while the replacement row's
// logical commit timestamp belongs to an append node in an older appendable
// object. GetByFilter must return the replacement row and reject a second
// append with the same primary key.
func TestGetByFilterAfterMergeKeepsTheNewAppendBeforeMergeCommit(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(3, []int{0, 1})
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)

	// Build the merge output before the update commits. The merge output still
	// contains the old row; its PrepareCommit transfer phase will later see the
	// update's source tombstone and map it to that output row.
	mergeTxn, mergeRel := tae.GetRelation()
	source := testutil.GetOneBlockMeta(mergeRel)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, []*catalog.ObjectEntry{source}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))

	// The replacement append is made before merge commit, but its commit is
	// deliberately performed from mergeTxn's Freeze callback. This gives the
	// replacement append a later commit timestamp while keeping its appendable
	// object older than the merge output in object-list order.
	updateTxn, updateRel := tae.GetRelation()
	updateTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	require.NoError(t, updateRel.UpdateByFilter(
		ctx, handle.NewEQFilter(pk), 2, int32(42), false,
	))
	mergeTxn.SetFreezeFn(func(at txnif.AsyncTxn) error {
		if err := at.GetStore().Freeze(ctx); err != nil {
			return err
		}
		return updateTxn.Commit(ctx)
	})
	require.NoError(t, mergeTxn.Commit(ctx))

	readTxn, readRel := tae.GetRelation()
	_, _, err = readRel.GetByFilter(ctx, handle.NewEQFilter(pk))
	// The replacement append must remain visible after the merge transfer.
	require.NoError(t, err)
	require.NoError(t, readTxn.Commit(ctx))

	// The replacement row still owns the primary key, so a second insert must
	// be rejected even though the merge output is also present.
	insertTxn, insertRel := tae.GetRelation()
	err = insertRel.Append(ctx, bat)
	if err == nil {
		err = insertTxn.Commit(ctx)
	} else {
		_ = insertTxn.Rollback(ctx)
	}
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry), err)
}

func TestFreezeMissedMergeTransferReturnsWW(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(3, []int{0, 1})
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	stageUpdate := func(value int32) txnif.AsyncTxn {
		txn, rel := tae.GetRelation()
		txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
		require.NoError(t, rel.UpdateByFilter(
			ctx, handle.NewEQFilter(pk), 2, value, false,
		))
		return txn
	}
	victimTxn := stageUpdate(10)
	winnerTxn := stageUpdate(20)
	require.NoError(t, winnerTxn.Commit(ctx))

	// Persist the winner's replacement row, then merge it together with the
	// original source while victimTxn still carries the original physical RowID.
	tae.CompactBlocks(true)
	mergeTxn, mergeRel := tae.GetRelation()
	objects := make([]*catalog.ObjectEntry, 0, 2)
	it := mergeRel.MakeObjectIt(false)
	for it.Next() {
		obj := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !obj.IsAppendable() {
			objects = append(objects, obj)
		}
	}
	it.Close()
	require.GreaterOrEqual(t, len(objects), 2)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, objects, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))
	require.NoError(t, mergeTxn.Commit(ctx))

	mergeTS := mergeTxn.GetCommitTS()
	originalNow := tae.Runtime.Now
	tae.Runtime.Now = func() types.TS { return mergeTS }
	defer func() { tae.Runtime.Now = originalNow }()
	txnimpl.EnableDebugSkipFreezePhaseTransfer()
	defer txnimpl.DisableDebugSkipFreezePhaseTransfer()

	err = victimTxn.GetStore().Freeze(ctx)
	if err != nil {
		_ = victimTxn.Rollback(ctx)
	}
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), err)
}

func TestCommitTransfersDeleteAcrossMergeAfterFreeze(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(3, []int{0, 1})
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	updateTxn, updateRel := tae.GetRelation()
	updateTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	require.NoError(t, updateRel.UpdateByFilter(
		ctx, handle.NewEQFilter(pk), 2, int32(42), false,
	))

	// Commit calls Freeze exactly once. Inject a merge after that Freeze has
	// completed but before Commit enqueues updateTxn. PrePrepare's second
	// transfer pass must repair the source RowID dropped in this interval.
	updateTxn.SetFreezeFn(func(at txnif.AsyncTxn) error {
		if err := at.GetStore().Freeze(ctx); err != nil {
			return err
		}
		mergeTxn, mergeRel := tae.GetRelation()
		source := testutil.GetOneBlockMeta(mergeRel)
		mergeTask, err := jobs.NewMergeObjectsTask(
			nil, mergeTxn, []*catalog.ObjectEntry{source}, tae.Runtime, 0, false,
		)
		if err != nil {
			_ = mergeTxn.Rollback(ctx)
			return err
		}
		if err = mergeTask.OnExec(ctx); err != nil {
			_ = mergeTxn.Rollback(ctx)
			return err
		}
		return mergeTxn.Commit(ctx)
	})

	require.NoError(t, updateTxn.Commit(ctx))
	tae.CheckRowsByScan(1, true)
}

func TestMergePrepareCommitAppliesDeleteCreatedAfterFreeze(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(3, []int{0, 1})
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	mergeTxn, mergeRel := tae.GetRelation()
	source := testutil.GetOneBlockMeta(mergeRel)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, []*catalog.ObjectEntry{source}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))

	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	mergeTxn.SetFreezeFn(func(at txnif.AsyncTxn) error {
		if err := at.GetStore().Freeze(ctx); err != nil {
			return err
		}
		// This delete commits after the merge task built its output and after
		// the merge transaction froze. mergeObjectsEntry.PrepareCommit must
		// collect it and append the mapped target tombstone in the queue.
		deleteTxn, deleteRel := tae.GetRelation()
		if err := deleteRel.DeleteByFilter(ctx, handle.NewEQFilter(pk)); err != nil {
			_ = deleteTxn.Rollback(ctx)
			return err
		}
		return deleteTxn.Commit(ctx)
	})

	require.NoError(t, mergeTxn.Commit(ctx))
	tae.CheckRowsByScan(0, true)
}

func TestPersistedDeleteTransfersWhenSourceDropsAfterTxnStart(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(3, []int{0, 1})
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	deleteTxn, deleteRel := tae.GetRelation()
	deleteTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	id, offset, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(pk))
	require.NoError(t, err)
	oldRowID := types.NewRowIDWithObjectIDBlkNumAndRowID(
		*id.ObjectID(), id.BlockID.Sequence(), offset,
	)
	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(pkVec)
	pkVec.MustAppendValue(pk, false)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(rowIDVec)
	rowIDVec.MustAppendValue(oldRowID, false)
	stats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowIDVec, pkVec, schema, deleteTxn,
	)
	require.NoError(t, err)
	ok, err := deleteRel.AddPersistedTombstoneFile(id, stats)
	require.NoError(t, err)
	require.True(t, ok)

	mergeTxn, mergeRel := tae.GetRelation()
	source := testutil.GetOneBlockMeta(mergeRel)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, []*catalog.ObjectEntry{source}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))
	require.NoError(t, mergeTxn.Commit(ctx))

	require.NoError(t, deleteTxn.Commit(ctx))
	tae.CheckRowsByScan(0, true)
}

// TestTPCCStockMultiRowUpdateAcrossMerge models the stock-table part of one
// NEW_ORDER transaction. A NEW_ORDER updates 5-15 stock rows, and the reported
// duplicate key decodes as the two-column stock key (warehouse, item). All old
// RowIDs are resolved before merge, so TN transfer must move every tombstone
// before dedup checks the replacement appends.
func TestTPCCStockMultiRowUpdateAcrossMerge(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(4, []int{0, 1})
	schema.Name = "bmsql_stock"
	schema.Extra.BlockMaxRows = 4
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 40)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	stockTxn, stockRel := tae.GetRelation()
	stockTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	pkVec := bat.Vecs[schema.GetSingleSortKeyIdx()]
	for i := 0; i < 15; i++ {
		require.NoError(t, stockRel.UpdateByFilter(
			ctx, handle.NewEQFilter(pkVec.GetValue(i)), 2, int32(1000+i), false,
		))
	}

	mergeTxn, mergeRel := tae.GetRelation()
	objects := make([]*catalog.ObjectEntry, 0, 8)
	it := mergeRel.MakeObjectIt(false)
	for it.Next() {
		obj := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !obj.IsAppendable() {
			objects = append(objects, obj)
		}
	}
	it.Close()
	require.NotEmpty(t, objects)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, objects, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))
	require.NoError(t, mergeTxn.Commit(ctx))
	dropTS := objects[0].GetLatestNode().GetDeleteAt()
	require.False(t, dropTS.IsEmpty())
	originalNow := tae.Runtime.Now
	tae.Runtime.Now = func() types.TS { return dropTS }
	defer func() { tae.Runtime.Now = originalNow }()

	require.NoError(t, stockTxn.Commit(ctx))
	tae.CheckRowsByScan(40, true)
}

// TestTPCCStockOverlappingUpdatesAcrossMerge models two NEW_ORDER transactions
// for the same warehouse whose item lists overlap by one stock row. Both
// transactions finish Freeze concurrently, as they can in optimistic mode.
// The serialized pre-prepare queue must turn the loser into a retryable WW
// conflict; a data-PK duplicate is not an acceptable replacement.
func TestTPCCStockOverlappingUpdatesAcrossMerge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(4, []int{0, 1})
	schema.Name = "bmsql_stock"
	schema.Extra.BlockMaxRows = 4
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 40)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)
	pkVec := bat.Vecs[schema.GetSingleSortKeyIdx()]

	stage := func(first, last int, valueBase int32) txnif.AsyncTxn {
		txn, rel := tae.GetRelation()
		txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
		for i := first; i < last; i++ {
			require.NoError(t, rel.UpdateByFilter(
				ctx, handle.NewEQFilter(pkVec.GetValue(i)), 2, valueBase+int32(i), false,
			))
		}
		return txn
	}
	// [0, 10) and [9, 19) have exactly one conflicting stock key.
	firstTxn := stage(0, 10, 1000)
	secondTxn := stage(9, 19, 2000)

	mergeTxn, mergeRel := tae.GetRelation()
	objects := make([]*catalog.ObjectEntry, 0, 8)
	it := mergeRel.MakeObjectIt(false)
	for it.Next() {
		obj := it.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !obj.IsAppendable() {
			objects = append(objects, obj)
		}
	}
	it.Close()
	require.NotEmpty(t, objects)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, objects, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))
	require.NoError(t, mergeTxn.Commit(ctx))

	freezeReady := make(chan struct{}, 2)
	releaseFreeze := make(chan struct{})
	for _, txn := range []txnif.AsyncTxn{firstTxn, secondTxn} {
		txn.SetFreezeFn(func(at txnif.AsyncTxn) error {
			err := at.GetStore().Freeze(ctx)
			freezeReady <- struct{}{}
			select {
			case <-releaseFreeze:
			case <-ctx.Done():
				if err == nil {
					err = context.Cause(ctx)
				}
			}
			return err
		})
	}

	errs := make(chan error, 2)
	go func() { errs <- firstTxn.Commit(ctx) }()
	go func() { errs <- secondTxn.Commit(ctx) }()
	for range 2 {
		select {
		case <-freezeReady:
		case <-ctx.Done():
			t.Fatal(context.Cause(ctx))
		}
	}
	close(releaseFreeze)

	successes, wwConflicts := 0, 0
	for range 2 {
		err = <-errs
		switch {
		case err == nil:
			successes++
		case moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict):
			wwConflicts++
		case moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry):
			t.Fatalf("overlapping stock update returned duplicate instead of WW: %v", err)
		default:
			t.Fatalf("unexpected stock update commit error: %v", err)
		}
	}
	require.Equal(t, 1, successes)
	require.Equal(t, 1, wwConflicts)
	tae.CheckRowsByScan(40, true)
}

// TestTPCCStockUpdateAfterConcurrentWinnerReturnsWW models the ordinary OCC
// race behind two NEW_ORDER transactions updating overlapping stock items.
// Both transactions resolve the old RowIDs at their snapshots; the winner
// commits before the victim reaches Freeze. Freeze data dedup sees the winner's
// replacement PK first, but this is a write-write race, not a user insert of an
// existing stock key, so it must remain retryable instead of becoming 1062.
func TestTPCCStockUpdateAfterConcurrentWinnerReturnsWW(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(4, []int{0, 1})
	schema.Name = "bmsql_stock"
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 40)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)
	pkVec := bat.Vecs[schema.GetSingleSortKeyIdx()]

	stageUpdate := func(valueBase int32) txnif.AsyncTxn {
		txn, rel := tae.GetRelation()
		txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
		for i := 0; i < 10; i++ {
			require.NoError(t, rel.UpdateByFilter(
				ctx, handle.NewEQFilter(pkVec.GetValue(i)), 2, valueBase+int32(i), false,
			))
		}
		return txn
	}

	victim := stageUpdate(1000)
	winner := stageUpdate(2000)
	require.NoError(t, winner.Commit(ctx))

	stage := "freeze"
	victim.SetFreezeFn(func(at txnif.AsyncTxn) error {
		err := at.GetStore().Freeze(ctx)
		if err == nil {
			stage = "queue"
		}
		return err
	})
	err := victim.Commit(ctx)
	if err == nil {
		t.Fatal("both overlapping stock updates committed")
	}
	if moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
		t.Fatalf("stock update returned duplicate in %s instead of WW: %v", stage, err)
	}
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), err)
	tae.CheckRowsByScan(40, true)
}

// TestTPCCStockUpdateAcrossFlush models a hot stock row produced by one update
// and read by the next NEW_ORDER while it is still in an appendable object.
// Background flush rewrites that source after the second transaction has
// captured its RowID but before Freeze/PrePrepare transfer it.
func TestTPCCStockUpdateAcrossFlush(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(4, []int{0, 1})
	schema.Name = "bmsql_stock"
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 40)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)
	pkVec := bat.Vecs[schema.GetSingleSortKeyIdx()]

	update := func(valueBase int32) txnif.AsyncTxn {
		txn, rel := tae.GetRelation()
		txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
		for i := 0; i < 15; i++ {
			require.NoError(t, rel.UpdateByFilter(
				ctx, handle.NewEQFilter(pkVec.GetValue(i)), 2, valueBase+int32(i), false,
			))
		}
		return txn
	}

	// The first update creates the appendable source used by the victim.
	require.NoError(t, update(1000).Commit(ctx))
	victimTxn := update(2000)

	// Flush after victimTxn captured the appendable RowIDs. This is the common
	// TPCC shape where recently updated stock rows are rewritten again quickly.
	require.NoError(t, tae.DB.ForceFlush(ctx, tae.TxnMgr.Now()))
	require.NoError(t, victimTxn.Commit(ctx))
	tae.CheckRowsByScan(40, true)
}

func TestFreezePersistedStaleRowIDAfterConcurrentUpdateReturnsWW(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(3, []int{0, 1})
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	// Start the victim first and retain the physical RowID visible at StartTS.
	victimTxn, victimRel := tae.GetRelation()
	victimTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	id, offset, err := victimRel.GetByFilter(ctx, handle.NewEQFilter(pk))
	require.NoError(t, err)
	oldRowID := types.NewRowIDWithObjectIDBlkNumAndRowID(
		*id.ObjectID(), id.BlockID.Sequence(), offset,
	)

	// A concurrent transaction replaces the PK after victimTxn.StartTS. The
	// victim must report WW even if CN later supplies the stale RowID through a
	// persisted tombstone; reporting the replacement row as a PK duplicate is
	// the TPCC failure mode this test is intended to expose.
	winnerTxn, winnerRel := tae.GetRelation()
	winnerTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	require.NoError(t, winnerRel.UpdateByFilter(
		ctx, handle.NewEQFilter(pk), 2, int32(42), false,
	))
	require.NoError(t, winnerTxn.Commit(ctx))
	tae.CompactBlocks(true)

	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(pkVec)
	pkVec.MustAppendValue(pk, false)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(rowIDVec)
	rowIDVec.MustAppendValue(oldRowID, false)
	stats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowIDVec, pkVec, schema, victimTxn,
	)
	require.NoError(t, err)
	require.NoError(t, victimRel.Append(ctx, bat))
	ok, err := victimRel.AddPersistedTombstoneFile(id, stats)
	require.NoError(t, err)
	require.True(t, ok)

	err = victimTxn.GetStore().Freeze(ctx)
	if err != nil {
		_ = victimTxn.Rollback(ctx)
	}
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), err)
}

func TestConcurrentUpdateByPreviousRowIDWithFlushMerge(t *testing.T) {
	testConcurrentUpdateByPreviousRowIDWithFlushMerge(t, 32, 32, 40)
}

func testConcurrentUpdateByPreviousRowIDWithFlushMerge(
	t *testing.T, keyCount, workerCount, updatesPerWorker int,
) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	const maxAttemptsPerTxn = 1000

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 0)
	schema.Extra.BlockMaxRows = 4
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)

	initial := testutils.MockSchemaBatch(schema, keyCount)
	defer initial.Close()
	keyBatches := make([]*batch.BatchWithDeletes, keyCount)
	for i := range keyBatches {
		keyBatches[i] = initial.CloneWindow(i, 1, engine.DefaultAllocator)
		defer keyBatches[i].Close()
	}
	objectRows := int(schema.Extra.BlockMaxRows * schema.Extra.ObjectMaxBlocks)
	for offset := 0; offset < keyCount; offset += objectRows {
		windowRows := min(objectRows, keyCount-offset)
		window := initial.CloneWindow(offset, windowRows, engine.DefaultAllocator)
		if offset == 0 {
			tae.CreateRelAndAppend(window, true)
		} else {
			txn, rel := tae.GetRelation()
			require.NoError(t, rel.Append(ctx, window))
			require.NoError(t, txn.Commit(ctx))
		}
		window.Close()
		tae.CompactBlocks(true)
	}

	openRelation := func() (txnif.AsyncTxn, handle.Relation, error) {
		txn, err := tae.StartTxn(nil)
		if err != nil {
			return nil, nil, err
		}
		txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
		txn.BindAccessInfo(0, 0, 0)
		database, err := txn.GetDatabase(testutil.DefaultTestDB)
		if err != nil {
			_ = txn.Rollback(context.Background())
			return nil, nil, err
		}
		rel, err := database.GetRelationByName(schema.Name)
		if err != nil {
			_ = txn.Rollback(context.Background())
			return nil, nil, err
		}
		return txn, rel, nil
	}

	var flushCount atomic.Uint64
	var mergeCount atomic.Uint64
	var commitTombstoneDuplicateCount atomic.Uint64
	errC := make(chan error, workerCount+1)
	stopMaintenance := make(chan struct{})
	var maintenanceWG sync.WaitGroup
	maintenanceWG.Add(1)
	go func() {
		defer maintenanceWG.Done()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopMaintenance:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}

			if err := tae.DB.ForceFlush(ctx, tae.TxnMgr.Now()); err == nil {
				flushCount.Add(1)
			} else if moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
				errC <- fmt.Errorf("background flush returned duplicate: %w", err)
				return
			}

			txn, rel, err := openRelation()
			if err != nil {
				continue
			}
			objects := make([]*catalog.ObjectEntry, 0, 8)
			it := rel.MakeObjectIt(false)
			for it.Next() {
				obj := it.GetObject().GetMeta().(*catalog.ObjectEntry)
				if !obj.IsAppendable() {
					objects = append(objects, obj)
				}
			}
			it.Close()
			if len(objects) < 2 {
				_ = txn.Rollback(context.Background())
				continue
			}
			objects = objects[:2]
			task, err := jobs.NewMergeObjectsTask(nil, txn, objects, tae.Runtime, 0, false)
			if err == nil {
				err = task.OnExec(ctx)
			}
			if err == nil {
				err = txn.Commit(ctx)
			} else {
				_ = txn.Rollback(context.Background())
			}
			if err == nil {
				mergeCount.Add(1)
			} else if moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
				errC <- fmt.Errorf("background merge returned duplicate: %w", err)
				return
			}
		}
	}()

	var workersWG sync.WaitGroup
	workersWG.Add(workerCount)
	for worker := 0; worker < workerCount; worker++ {
		go func() {
			defer workersWG.Done()
			key := worker % keyCount
			pk := keyBatches[key].Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
			for update := 0; update < updatesPerWorker; update++ {
				committed := false
				for attempt := 0; attempt < maxAttemptsPerTxn; attempt++ {
					txn, rel, err := openRelation()
					if err != nil {
						errC <- fmt.Errorf("worker %d update %d open relation: %w", worker, update, err)
						return
					}
					// Resolve the currently visible physical row before deleting and
					// re-appending the same PK. A concurrent merge may transfer this
					// tombstone away from the RowID returned here.
					id, row, err := rel.GetByFilter(ctx, handle.NewEQFilter(pk))
					if err == nil {
						err = rel.RangeDelete(id, row, row, handle.DT_Normal)
					}
					if err == nil {
						err = rel.Append(ctx, keyBatches[key])
					}
					stage := "operation"
					if err == nil {
						stage = "commit"
						txn.SetFreezeFn(func(at txnif.AsyncTxn) error {
							stage = "freeze"
							err := at.GetStore().Freeze(ctx)
							if err == nil {
								stage = "queue"
							}
							return err
						})
						err = txn.Commit(ctx)
					} else {
						_ = txn.Rollback(context.Background())
					}
					if err == nil {
						committed = true
						break
					}
					if moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
						if stage == "commit" && strings.Contains(err.Error(), "__mo_%1_delete_rowid") {
							// Keep stressing until we find the TPCC data-PK duplicate.
							// Concurrent stale deletes can independently expose a
							// tombstone-RowID duplicate during queued commit.
							commitTombstoneDuplicateCount.Add(1)
							time.Sleep(time.Millisecond)
							continue
						}
						errC <- fmt.Errorf(
							"worker %d key %d update %d attempt %d stage %s returned duplicate: %w",
							worker, key, update, attempt, stage, err,
						)
						return
					}
					if ctx.Err() != nil {
						errC <- fmt.Errorf("worker %d update %d: %w", worker, update, ctx.Err())
						return
					}
					if !moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
						errC <- fmt.Errorf(
							"worker %d update %d attempt %d stage %s returned unexpected error: %w",
							worker, update, attempt, stage, err,
						)
						return
					}
					time.Sleep(time.Millisecond)
				}
				if !committed {
					errC <- fmt.Errorf(
						"worker %d update %d did not commit after %d attempts",
						worker, update, maxAttemptsPerTxn,
					)
					return
				}
			}
		}()
	}
	workersWG.Wait()
	close(stopMaintenance)
	maintenanceWG.Wait()
	close(errC)
	for err := range errC {
		require.NoError(t, err)
	}
	require.Positive(t, flushCount.Load())
	require.Positive(t, mergeCount.Load())
	t.Logf("commit tombstone duplicates retried: %d", commitTombstoneDuplicateCount.Load())
	tae.CheckRowsByScan(keyCount, true)
}

// TestTransferDeleteVectorRealloc verifies that TransferDeletes Part 2
// refreshes the rowids unsafe.Slice after each TransferDeleteRows call.
//
// The tombstone anode is both the iteration source (via unsafe.Slice backed
// by the vector buffer) and the append target (via DeleteByPhyAddrKeys).
// When a transfer append exceeds vector capacity, mpool reallocates the
// underlying buffer, freeing the old one. Without refreshing, subsequent
// iterations read garbage from the dangling rowids slice, skip the transfer,
// and leave the soft-deleted object in readSet — causing a spurious r-w
// conflict at checkAll.
func TestTransferDeleteVectorRealloc(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)

	// Create 10 rows with unique PKs, split into 2 batches of 5.
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	bats := bat.Split(2)

	// Append batch 0 and compact → first non-appendable object
	tae.CreateRelAndAppend(bats[0], true)
	testutil.CompactBlocks(t, 0, tae.DB, "db", schema, false)

	// Append batch 1 and compact → second non-appendable object
	{
		txn, rel := tae.GetRelation()
		assert.NoError(t, rel.Append(ctx, bats[1]))
		assert.NoError(t, txn.Commit(ctx))
	}
	testutil.CompactBlocks(t, 0, tae.DB, "db", schema, false)

	// Start delete txn: delete 1 row from EACH object.
	// Having deletes from 2 different objects is critical: when the first
	// transfer removes object-A from readSet, object-B must remain.
	// With the bug, object-B's transfer is skipped (poison read), so
	// checkAll finds object-B still in readSet → r-w conflict.
	txnDel, rel := tae.GetRelation()
	assert.NoError(t, rel.DeleteByFilter(ctx, handle.NewEQFilter(bats[0].Vecs[0].GetValue(0))))
	assert.NoError(t, rel.DeleteByFilter(ctx, handle.NewEQFilter(bats[1].Vecs[0].GetValue(0))))

	// Merge both non-appendable objects → old objects become soft-deleted,
	// transfer pages are created in Runtime.TransferDelsMap.
	testutil.MergeBlocks(t, 0, tae.DB, "db", schema, false)

	// Enable memory poisoning so that freed buffers are filled with 0xDD.
	// Without this, use-after-free reads stale-but-valid data from the freed
	// buffer, making the bug non-deterministic.
	mpool.EnableDebugPoisonOnFree()
	defer mpool.DisableDebugPoisonOnFree()

	// Skip the Freeze-phase TransferDeletes so that only the PrePrepare
	// pass runs. Without this, the double-pass compensates for the bug:
	// the 2nd pass picks up rows missed by the 1st pass.
	txnimpl.EnableDebugSkipFreezePhaseTransfer()
	defer txnimpl.DisableDebugSkipFreezePhaseTransfer()

	// Commit the delete txn.
	// TransferDeletes Part 2 iterates the 2 tombstone entries:
	//   iter 0: checkOne → r-w conflict → TransferDeleteRows → appends 1 row
	//           to same anode → capacity 2→3 → mpool.Grow → realloc
	//           → mpool.Free poisons old buffer with 0xDD
	//   iter 1: without fix, rowids[1] reads poisoned buffer → garbage ObjectID
	//           → checkOne returns nil → object stays in readSet →
	//           checkAll → spurious r-w conflict
	err := txnDel.Commit(ctx)
	assert.NoError(t, err,
		"expected successful commit after delete transfer; "+
			"r-w conflict here indicates rowids was not refreshed after vector reallocation")

	// Verify: 10 rows - 2 deletes = 8 rows
	{
		txn, rel := tae.GetRelation()
		testutil.CheckAllColRowsByScan(t, rel, 8, true)
		assert.NoError(t, txn.Commit(ctx))
	}
}

func TestGCKP(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)

	tae.CreateRelAndAppend(bat, true)

	tae.DeleteAll(true)

	tae.CompactBlocks(true)
	time.Sleep(time.Millisecond * 200)

	tae.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), time.Millisecond*100)
	tae.Restart(ctx)
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestCKPCollectObject(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctx := context.Background()

			opts := config.WithLongScanAndCKPOpts(nil)
			tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
			defer tae.Close()

			schema := catalog.MockSchema(2, 0)
			schema.Extra.BlockMaxRows = 10
			schema.Extra.ObjectMaxBlocks = 10
			tae.BindSchema(schema)
			bat := testutils.MockSchemaBatch(schema, 1)
			defer bat.Close()

			tae.CreateRelAndAppend(bat, true)

			txn, rel := tae.GetRelation()
			blkMeta1 := testutil.GetOneBlockMeta(rel)
			task1, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, []*catalog.ObjectEntry{blkMeta1}, nil, tae.Runtime)
			assert.NoError(t, err)
			assert.NoError(t, task1.Execute(ctx))

			collector := logtail.NewBaseCollector_V2(types.TS{}, tae.TxnMgr.Now(), 0, tae.Opts.Fs)
			assert.NoError(t, tae.Catalog.RecurLoop(collector))
			ckpData := collector.OrphanData()
			defer ckpData.Close()
			loc, _, err := ckpData.Sync(ctx, tae.Opts.Fs)
			assert.NoError(t, err)
			reader := logtail.NewCKPReader(logtail.CheckpointCurrentVersion, loc, engine.DebugAllocator, tae.Opts.Fs)
			err = reader.ReadMeta(ctx)
			assert.NoError(t, err)
			bat2, err := reader.GetCheckpointData(ctx)
			defer bat2.Clean(engine.DebugAllocator)
			assert.NoError(t, err)
			assert.Equal(t, 1, bat2.RowCount())
			assert.NoError(t, txn.Commit(ctx))
		},
	)
}

func TestGCCatalog4(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchema(2, 0)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)

	tae.CreateRelAndAppend(bat, true)

	tae.DeleteAll(true)

	tae.CompactBlocks(true)

	tae.Catalog.GCByTS(ctx, tae.TxnMgr.Now())

}

func TestPersistTransferTable(t *testing.T) {
	ctx := context.Background()
	opts := config.WithQuickScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(13, 3)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 3
	tae.BindSchema(schema)
	testutil.CreateRelation(t, tae.DB, "db", schema, true)

	sid := objectio.NewSegmentid()
	id1 := model.ID{BlockID: *objectio.NewBlockid(sid, 1, 0)}
	id2 := model.ID{BlockID: *objectio.NewBlockid(sid, 2, 0)}
	createdObjs := []*objectio.ObjectId{objectio.NewObjectidWithSegmentIDAndNum(sid, 2)}

	now := time.Now()
	page := model.NewTransferHashPage(&id1, now, false, tae.Runtime.TmpFS, time.Second, time.Minute, createdObjs)
	ids := make([]types.Rowid, 10)
	transferMap := make(api.TransferMap, 10)
	for i := 0; i < 10; i++ {
		transferMap[i] = api.TransferDestPos{
			RowIdx: uint32(i),
		}
		rowID := objectio.NewRowid(&id2.BlockID, uint32(i))
		ids[i] = rowID
	}
	page.Train(transferMap)
	tae.Runtime.TransferTable.AddPage(page)

	ioVector := fileservice.IOVector{
		FilePath: model.GetTransferFileName(),
	}
	offset := int64(0)
	data := page.Marshal()
	ioEntry := fileservice.IOEntry{
		Offset: offset,
		Size:   int64(data.Len()),
		Data:   data.Bytes(),
	}
	ioVector.Entries = append(ioVector.Entries, ioEntry)

	transferFS, err := tae.Runtime.TmpFS.GetOrCreateApp(&fileservice.AppConfig{Name: "transfer"})
	if err != nil {
		return
	}
	err = transferFS.Write(context.Background(), ioVector)
	if err != nil {
		return
	}

	path := model.Path{
		Name:   ioVector.FilePath,
		Offset: 0,
		Size:   int64(data.Len()),
	}
	page.SetPath(path)

	// Expire only the in-memory representation. Advancing the page timestamp
	// keeps this TTL boundary test deterministic under slow CI scheduling.
	page.SetBornTS(time.Now().Add(-2 * time.Second))
	tae.Runtime.TransferTable.RunTTL()
	assert.True(t, page.IsPersist())
	for i := 0; i < 10; i++ {
		id, ok := page.Transfer(uint32(i))
		assert.True(t, ok)
		assert.Equal(t, ids[i], id)
	}
}

func TestClearPersistTransferTable(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctx := context.Background()
			opts := config.WithQuickScanAndCKPOpts(nil)
			tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
			defer tae.Close()

			schema := catalog.MockSchemaAll(13, 3)
			schema.Extra.BlockMaxRows = 10
			schema.Extra.ObjectMaxBlocks = 3
			tae.BindSchema(schema)
			testutil.CreateRelation(t, tae.DB, "db", schema, true)

			sid := objectio.NewSegmentid()

			id1 := model.ID{BlockID: *objectio.NewBlockid(sid, 1, 0)}
			id2 := model.ID{BlockID: *objectio.NewBlockid(sid, 2, 0)}
			createdObjs := []*objectio.ObjectId{objectio.NewObjectidWithSegmentIDAndNum(sid, 2)}

			now := time.Now()
			page := model.NewTransferHashPage(&id1, now, false, tae.Runtime.TmpFS, time.Second, 2*time.Second, createdObjs)
			ids := make([]types.Rowid, 10)
			transferMap := make(api.TransferMap, 10)
			for i := 0; i < 10; i++ {
				transferMap[i] = api.TransferDestPos{
					BlkIdx: 0,
					RowIdx: uint32(i),
				}
				rowID := objectio.NewRowid(&id2.BlockID, uint32(i))
				ids[i] = rowID
			}
			page.Train(transferMap)
			tae.Runtime.TransferTable.AddPage(page)

			ioVector := fileservice.IOVector{
				FilePath: model.GetTransferFileName(),
			}
			offset := int64(0)
			data := page.Marshal()
			ioEntry := fileservice.IOEntry{
				Offset: offset,
				Size:   int64(data.Len()),
				Data:   data.Bytes(),
			}
			ioVector.Entries = append(ioVector.Entries, ioEntry)

			transferFS, err := tae.Runtime.TmpFS.GetOrCreateApp(&fileservice.AppConfig{Name: "transfer"})
			if err != nil {
				return
			}
			err = transferFS.Write(context.Background(), ioVector)
			if err != nil {
				return
			}

			path := model.Path{
				Name:   ioVector.FilePath,
				Offset: 0,
				Size:   int64(data.Len()),
			}
			page.SetPath(path)

			// Expire the persisted representation without a wall-clock sleep.
			page.SetBornTS(time.Now().Add(-3 * time.Second))
			tae.Runtime.TransferTable.RunTTL()
			_, err = tae.Runtime.TransferTable.Pin(*page.ID())
			assert.True(t, errors.Is(err, moerr.GetOkExpectedEOB()))
		},
	)
}

func TestTryDeleteByDeltaloc1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 100
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	// apply deleteloc fails on ablk
	txn, _ := tae.StartTxn(nil)
	v1 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	ok, err := tae.TryDeleteByDeltalocWithTxn([]any{v1}, txn)
	assert.NoError(t, err)
	assert.True(t, ok)
	tae.MergeBlocks(true)
	t.Log(tae.Catalog.SimplePPString(3))

	err = txn.Commit(ctx)
	assert.NoError(t, err)

	tae.CheckRowsByScan(rows-1, true)
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestTryDeleteByDeltaloc2(t *testing.T) {
	// DebugAllocator is shared by the package; check only this test's bytes.
	debugBaseline := engine.DebugAllocator.CurrNB()
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 100
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	// apply deleteloc fails on ablk
	txn, rel := tae.GetRelation()
	v1 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	filter := handle.NewEQFilter(v1)
	id, offset, err := rel.GetByFilter(ctx, filter)
	assert.NoError(t, err)
	rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(*id.ObjectID(), id.BlockID.Sequence(), offset)
	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	pkVec.MustAppendValue(v1, false)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	rowIDVec.MustAppendValue(rowID, false)
	stats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowIDVec, pkVec, schema, txn)
	assert.NoError(t, err)
	require.False(t, stats.IsZero())
	vector.ReleaseVector(pkVec)
	vector.ReleaseVector(rowIDVec)
	assert.Equal(t, debugBaseline, engine.DebugAllocator.CurrNB())

	tae.MergeBlocks(true)
	t.Log(tae.Catalog.SimplePPString(3))

	ok, err := rel.AddPersistedTombstoneFile(id, stats)
	assert.NoError(t, err)
	assert.NoError(t, err)
	assert.True(t, ok)

	err = txn.Commit(ctx)
	assert.NoError(t, err)

	tae.CheckRowsByScan(rows-1, true)
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestMergeBlocks4(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, false)
	assert.NoError(t, err)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		fault.Enable()
		defer fault.Disable()
		err := fault.AddFaultPoint(ctx, objectio.FJ_TransferSlow, ":::", "echo", 0, "mock flush timeout", false)
		assert.NoError(t, err)
		defer func() {
			_, err := fault.RemoveFaultPoint(ctx, objectio.FJ_TransferSlow)
			assert.NoError(t, err)
		}()
		tae.DeleteAll(true)
		tae.CompactBlocks(true)
		time.Sleep(time.Millisecond * 500)
		txn, rel := tae.GetRelation()
		obj := testutil.GetOneTombstoneMeta(rel)
		task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, true)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(context.Background()))
		t.Log(tae.Catalog.SimplePPString(3))
	}()
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	wg.Wait()

	assert.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(0, true)
}

func TestMergeBlocksWithConcurrentTombstoneMergeCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	dataTxn, dataRel := tae.GetRelation()
	dataObj := testutil.GetOneBlockMeta(dataRel)
	dataTask, err := jobs.NewMergeObjectsTask(
		nil, dataTxn, []*catalog.ObjectEntry{dataObj}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)

	deleteTxn, deleteRel := tae.GetRelation()
	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(pkVec)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(rowIDVec)
	var dataID *model.ID
	for i := 0; i < bat.Length(); i++ {
		pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(i)
		id, offset, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(pk))
		require.NoError(t, err)
		if dataID == nil {
			dataID = id
		}
		rowIDVec.MustAppendValue(types.NewRowIDWithObjectIDBlkNumAndRowID(
			*id.ObjectID(), id.BlockID.Sequence(), offset,
		), false)

		pkVec.MustAppendValue(pk, false)
	}
	stats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowIDVec, pkVec, schema, deleteTxn,
	)
	require.NoError(t, err)
	ok, err := deleteRel.AddPersistedTombstoneFile(dataID, stats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, deleteTxn.Commit(ctx))
	tombstoneTxn, tombstoneRel := tae.GetRelation()
	tombstoneObj := testutil.GetOneTombstoneMeta(tombstoneRel)
	require.False(t, tombstoneObj.IsAppendable())
	tombstoneTask, err := jobs.NewMergeObjectsTask(
		nil, tombstoneTxn, []*catalog.ObjectEntry{tombstoneObj}, tae.Runtime, 0, true,
	)
	require.NoError(t, err)

	require.True(t, fault.Enable())
	defer fault.Disable()

	addWaiterProbe := func(name, target string) {
		t.Helper()
		require.NoError(t, fault.AddFaultPoint(ctx, name, ":::", "getwaiters", 0, target, false))
		t.Cleanup(func() {
			_, _ = fault.RemoveFaultPoint(context.Background(), name)
		})
	}
	waitForWaiter := func(probe string) {
		t.Helper()
		require.Eventually(t, func() bool {
			waiters, _, ok := fault.TriggerFault(probe)
			return ok && waiters == 1
		}, 10*time.Second, 10*time.Millisecond)
	}
	releaseWaiter := func(name string) {
		t.Helper()
		removed, err := fault.RemoveFaultPoint(ctx, name)
		require.NoError(t, err)
		require.True(t, removed)
	}

	require.NoError(t, fault.AddFaultPoint(
		ctx, objectio.FJ_DataMergeAfterCollectTS, ":::", "wait", 0, "", false,
	))
	defer fault.RemoveFaultPoint(context.Background(), objectio.FJ_DataMergeAfterCollectTS)
	dataMergeWaiters := t.Name() + "/data-merge-waiters"
	addWaiterProbe(dataMergeWaiters, objectio.FJ_DataMergeAfterCollectTS)

	dataErrC := make(chan error, 1)
	dataDone := false
	go func() {
		dataErrC <- dataTask.OnExec(ctx)
	}()
	defer func() {
		if dataDone {
			return
		}
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_DataMergeAfterCollectTS)
		select {
		case <-dataErrC:
		case <-time.After(10 * time.Second):
			t.Errorf("data merge did not terminate during cleanup")
		}
	}()
	waitForWaiter(dataMergeWaiters)

	// The data merge has captured its collection upper bound. Commit a
	// tombstone merge after that bound, then let the data merge scan the
	// historical range whose tombstones were just rewritten.
	require.NoError(t, tombstoneTask.OnExec(ctx))
	require.NoError(t, tombstoneTxn.Commit(ctx))
	releaseWaiter(objectio.FJ_DataMergeAfterCollectTS)
	select {
	case err := <-dataErrC:
		dataDone = true
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("data merge did not finish")
	}
	require.NoError(t, dataTxn.Commit(ctx))

	tae.CheckRowsByScan(0, true)
}

func TestMergeBlocksWithTombstoneMergeCommittedInsideTransferRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	// Fix the data merge snapshot before the delete. The merge output cannot
	// observe the later tombstone and must transfer it before committing.
	dataTxn, dataRel := tae.GetRelation()
	dataObj := testutil.GetOneBlockMeta(dataRel)
	dataTask, err := jobs.NewMergeObjectsTask(
		nil, dataTxn, []*catalog.ObjectEntry{dataObj}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)

	deleteTxn, deleteRel := tae.GetRelation()
	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(pkVec)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(rowIDVec)
	var dataID *model.ID
	for i := 0; i < bat.Length(); i++ {
		pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(i)
		id, offset, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(pk))
		require.NoError(t, err)
		if dataID == nil {
			dataID = id
		}
		rowIDVec.MustAppendValue(types.NewRowIDWithObjectIDBlkNumAndRowID(
			*id.ObjectID(), id.BlockID.Sequence(), offset,
		), false)

		pkVec.MustAppendValue(pk, false)
	}
	stats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowIDVec, pkVec, schema, deleteTxn,
	)
	require.NoError(t, err)
	ok, err := deleteRel.AddPersistedTombstoneFile(dataID, stats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, deleteTxn.Commit(ctx))

	// Rewrite the CN-created tombstone into a TN-created tombstone object and
	// commit it before the data merge captures its collection upper bound.
	tombstoneTxn, tombstoneRel := tae.GetRelation()
	tombstoneObj := testutil.GetOneTombstoneMeta(tombstoneRel)
	require.False(t, tombstoneObj.IsAppendable())
	require.True(t, tombstoneObj.ObjectStats.GetCNCreated())
	tombstoneTask, err := jobs.NewMergeObjectsTask(
		nil, tombstoneTxn, []*catalog.ObjectEntry{tombstoneObj}, tae.Runtime, 0, true,
	)
	require.NoError(t, err)
	require.NoError(t, tombstoneTask.OnExec(ctx))
	require.NoError(t, tombstoneTxn.Commit(ctx))

	require.NoError(t, dataTask.OnExec(ctx))
	require.NoError(t, dataTxn.Commit(ctx))

	// Every row was deleted after the data merge snapshot. Missing the
	// delete after its source is replaced resurrects all ten rows in the merged
	// data object.
	tae.CheckRowsByScan(0, true)
}

func TestMergeBlocksWithTombstoneMergeAfterCNDeleteRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	// Fix the data merge snapshot before the delete. The merge output cannot
	// observe the later tombstone and must transfer it before committing.
	dataTxn, dataRel := tae.GetRelation()
	dataObj := testutil.GetOneBlockMeta(dataRel)
	dataTask, err := jobs.NewMergeObjectsTask(
		nil, dataTxn, []*catalog.ObjectEntry{dataObj}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)

	deleteTxn, deleteRel := tae.GetRelation()
	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(pkVec)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(rowIDVec)
	var dataID *model.ID
	for i := 0; i < bat.Length(); i++ {
		pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(i)
		id, offset, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(pk))
		require.NoError(t, err)
		if dataID == nil {
			dataID = id
		}
		rowIDVec.MustAppendValue(types.NewRowIDWithObjectIDBlkNumAndRowID(
			*id.ObjectID(), id.BlockID.Sequence(), offset,
		), false)

		pkVec.MustAppendValue(pk, false)
	}
	stats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowIDVec, pkVec, schema, deleteTxn,
	)
	require.NoError(t, err)
	ok, err := deleteRel.AddPersistedTombstoneFile(dataID, stats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, deleteTxn.Commit(ctx))

	// A failed publication rewrite must restore the source generation without
	// carrying the CN-delete provenance into its next ownership transition.
	abortedTxn, abortedRel := tae.GetRelation()
	source := testutil.GetOneTombstoneMeta(abortedRel)
	sourceID := *source.ID()
	require.NoError(t, abortedRel.SoftDeleteObjectByCN(&sourceID, true))
	require.NoError(t, abortedTxn.Rollback(ctx))

	// A later TN tombstone merge must remain distinguishable from the aborted CN
	// rewrite. Otherwise the range scan skips the source and filters the
	// TN-created replacement, resurrecting all rows in the data merge output.
	tombstoneTxn, tombstoneRel := tae.GetRelation()
	tombstoneObj := testutil.GetOneTombstoneMeta(tombstoneRel)
	require.Equal(t, sourceID, *tombstoneObj.ID())
	require.False(t, tombstoneObj.ObjectStats.GetCNDeleted())
	tombstoneTask, err := jobs.NewMergeObjectsTask(
		nil, tombstoneTxn, []*catalog.ObjectEntry{tombstoneObj}, tae.Runtime, 0, true,
	)
	require.NoError(t, err)
	require.NoError(t, tombstoneTask.OnExec(ctx))
	require.NoError(t, tombstoneTxn.Commit(ctx))
	require.False(t, tombstoneObj.GetLatestNode().ObjectStats.GetCNDeleted())

	require.NoError(t, dataTask.OnExec(ctx))
	require.NoError(t, dataTxn.Commit(ctx))
	tae.CheckRowsByScan(0, true)
}

func TestMergeBlocksWithCNRewrittenTombstoneInsideTransferRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	// Fix the data merge snapshot before either CN tombstone generation exists.
	dataTxn, dataRel := tae.GetRelation()
	dataObj := testutil.GetOneBlockMeta(dataRel)
	dataTask, err := jobs.NewMergeObjectsTask(
		nil, dataTxn, []*catalog.ObjectEntry{dataObj}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)

	deleteTxn, deleteRel := tae.GetRelation()
	pkVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(pkVec)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(rowIDVec)
	var dataID *model.ID
	for i := 0; i < bat.Length(); i++ {
		pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(i)
		id, offset, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(pk))
		require.NoError(t, err)
		if dataID == nil {
			dataID = id
		}
		rowIDVec.MustAppendValue(types.NewRowIDWithObjectIDBlkNumAndRowID(
			*id.ObjectID(), id.BlockID.Sequence(), offset,
		), false)

		pkVec.MustAppendValue(pk, false)
	}
	sourceStats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowIDVec, pkVec, schema, deleteTxn,
	)
	require.NoError(t, err)
	ok, err := deleteRel.AddPersistedTombstoneFile(dataID, sourceStats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, deleteTxn.Commit(ctx))

	// Publication rewrites CN tombstones as CN tombstones. The old generation
	// must stop owning its rows when the replacement is committed.
	rewriteTxn, rewriteRel := tae.GetRelation()
	source := testutil.GetOneTombstoneMeta(rewriteRel)
	sourceID := *source.ID()
	require.True(t, source.ObjectStats.GetCNCreated())
	require.NoError(t, rewriteRel.SoftDeleteObjectByCN(&sourceID, true))
	replacementStats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, rowIDVec, pkVec, schema, rewriteTxn,
	)
	require.NoError(t, err)
	ok, err = rewriteRel.AddPersistedTombstoneFile(dataID, replacementStats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, rewriteTxn.Commit(ctx))

	tableEntry := rewriteRel.GetMeta().(*catalog.TableEntry)
	it := tableEntry.MakeTombstoneObjectIt()
	markedSource := false
	for ok := it.Last(); ok; ok = it.Prev() {
		entry := it.Item()
		if entry.IsDEntry() && *entry.ID() == sourceID {
			markedSource = entry.ObjectStats.GetCNDeleted()
			break
		}
	}
	it.Release()
	require.True(t, markedSource)

	require.NoError(t, dataTask.OnExec(ctx))
	require.NoError(t, dataTxn.Commit(ctx))

	verifyTxn, verifyRel := tae.GetRelation()
	newDataObj := testutil.GetOneBlockMeta(verifyRel)
	transferred, err := tables.TombstoneRangeScanByObject(
		ctx,
		verifyRel.GetMeta().(*catalog.TableEntry),
		*newDataObj.ID(),
		types.TS{},
		verifyTxn.GetStartTS(),
		engine.DefaultAllocator,
		tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	require.NotNil(t, transferred)
	transferredRows := transferred.Length()
	transferred.Close()
	require.Equal(t, bat.Length(), transferredRows)
	require.NoError(t, verifyTxn.Commit(ctx))
	tae.CheckRowsByScan(0, true)

	// The provenance bit is catalog state, so replay must preserve it rather
	// than falling back to treating both CN generations as owners.
	tae.Restart(ctx)
	replayTxn, replayRel := tae.GetRelation()
	it = replayRel.GetMeta().(*catalog.TableEntry).MakeTombstoneObjectIt()
	markedSource = false
	for ok := it.Last(); ok; ok = it.Prev() {
		entry := it.Item()
		if entry.IsDEntry() && *entry.ID() == sourceID {
			markedSource = entry.ObjectStats.GetCNDeleted()
			break
		}
	}
	it.Release()
	require.True(t, markedSource)
	require.NoError(t, replayTxn.Commit(ctx))
	tae.CheckRowsByScan(0, true)
}

func TestMergeBlocksWithCNRewriteAcrossTransferPhases(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	// Fix the data merge snapshot before either CN tombstone generation exists.
	dataTxn, dataRel := tae.GetRelation()
	dataObj := testutil.GetOneBlockMeta(dataRel)
	dataTask, err := jobs.NewMergeObjectsTask(
		nil, dataTxn, []*catalog.ObjectEntry{dataObj}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)

	deleteTxn, deleteRel := tae.GetRelation()
	sourcePKVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(sourcePKVec)
	sourceRowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(sourceRowIDVec)
	replacementPKVec := vector.NewVec(schema.GetPrimaryKey().Type, engine.DebugAllocator)
	defer vector.ReleaseVector(replacementPKVec)
	replacementRowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	defer vector.ReleaseVector(replacementRowIDVec)
	var dataID *model.ID
	for i := 0; i < bat.Length(); i++ {
		pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(i)
		id, offset, err := deleteRel.GetByFilter(ctx, handle.NewEQFilter(pk))
		require.NoError(t, err)
		if dataID == nil {
			dataID = id
		}
		rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(
			*id.ObjectID(), id.BlockID.Sequence(), offset,
		)
		replacementRowIDVec.MustAppendValue(rowID, false)
		replacementPKVec.MustAppendValue(pk, false)
		if i < bat.Length()/2 {
			sourceRowIDVec.MustAppendValue(rowID, false)
			sourcePKVec.MustAppendValue(pk, false)
		}
	}
	sourceStats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, sourceRowIDVec, sourcePKVec, schema, deleteTxn,
	)
	require.NoError(t, err)
	ok, err := deleteRel.AddPersistedTombstoneFile(dataID, sourceStats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, deleteTxn.Commit(ctx))

	require.True(t, fault.Enable())
	defer fault.Disable()

	// Bound the phase-controlled operation itself. Engine setup and fixture I/O
	// must not consume the budget that guards the merge from hanging.
	mergeCtx, cancelMerge := context.WithTimeout(ctx, 30*time.Second)
	defer cancelMerge()
	require.NoError(t, fault.AddFaultPoint(
		mergeCtx, objectio.FJ_DataMergeAfterCollectTS, ":::", "wait", 0, "", false,
	))
	defer fault.RemoveFaultPoint(context.Background(), objectio.FJ_DataMergeAfterCollectTS)
	waiterProbe := t.Name() + "/data-merge-waiters"
	require.NoError(t, fault.AddFaultPoint(
		mergeCtx, waiterProbe, ":::", "getwaiters", 0,
		objectio.FJ_DataMergeAfterCollectTS, false,
	))
	defer fault.RemoveFaultPoint(context.Background(), waiterProbe)

	dataErrC := make(chan error, 1)
	dataDone := false
	go func() {
		dataErrC <- dataTask.OnExec(mergeCtx)
	}()
	defer func() {
		if dataDone {
			return
		}
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_DataMergeAfterCollectTS)
		cancelMerge()
		select {
		case <-dataErrC:
		case <-time.After(10 * time.Second):
			t.Errorf("data merge did not terminate during cleanup")
		}
	}()
	require.Eventually(t, func() bool {
		waiters, _, ok := fault.TriggerFault(waiterProbe)
		return ok && waiters == 1
	}, 10*time.Second, 10*time.Millisecond)

	// The source generation is consumed by phase 1 because the rewrite commits
	// after collectTs. Its CN replacement is consumed by phase 2 because it is
	// created after collectTs. The replacement is a superset so the merge must
	// skip the five already-transferred rows without losing the five new rows.
	rewriteTxn, rewriteRel := tae.GetRelation()
	source := testutil.GetOneTombstoneMeta(rewriteRel)
	sourceID := *source.ID()
	require.NoError(t, rewriteRel.SoftDeleteObjectByCN(&sourceID, true))
	replacementStats, err := testutil.MockCNDeleteInS3(
		tae.Runtime.Fs, replacementRowIDVec, replacementPKVec, schema, rewriteTxn,
	)
	require.NoError(t, err)
	ok, err = rewriteRel.AddPersistedTombstoneFile(dataID, replacementStats)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, rewriteTxn.Commit(ctx))

	removed, err := fault.RemoveFaultPoint(mergeCtx, objectio.FJ_DataMergeAfterCollectTS)
	require.NoError(t, err)
	require.True(t, removed)
	select {
	case err := <-dataErrC:
		dataDone = true
		require.NoError(t, err)
	case <-mergeCtx.Done():
		t.Fatal("data merge did not finish")
	}
	require.NoError(t, dataTxn.Commit(ctx))

	verifyTxn, verifyRel := tae.GetRelation()
	newDataObj := testutil.GetOneBlockMeta(verifyRel)
	transferred, err := tables.TombstoneRangeScanByObject(
		ctx,
		verifyRel.GetMeta().(*catalog.TableEntry),
		*newDataObj.ID(),
		types.TS{},
		verifyTxn.GetStartTS(),
		engine.DefaultAllocator,
		tae.Runtime.VectorPool.Small,
	)
	require.NoError(t, err)
	require.NotNil(t, transferred)
	require.Equal(t, bat.Length(), transferred.Length())
	transferred.Close()
	require.NoError(t, verifyTxn.Commit(ctx))
	tae.CheckRowsByScan(0, true)
}

func TestDedup3(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 8
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.DeleteAll(true)

	txn, rel := tae.GetRelation()
	tombstone := testutil.GetOneTombstoneMeta(rel)
	tombstone.GetObjectData().FreezeAppend()
	assert.NoError(t, txn.Commit(ctx))

	t.Log(tae.Catalog.SimplePPString(3))

	txn, err := tae.StartTxn(nil)
	txn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	assert.NoError(t, err)
	err = tae.DoAppendWithTxn(bat, txn, false)
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(ctx))
}
func TestDedup4(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 1
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.DeleteAll(true)
	tae.DoAppend(bat)

	t.Log(tae.Catalog.SimplePPString(3))
	txn, rel := tae.GetRelation()
	err := rel.Append(context.Background(), bat)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestDeleteWithObjectStats(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 20
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 20)
	defer bat.Close()
	bats := bat.Split(10)
	tae.CreateRelAndAppend(bats[0], true)
	tae.CompactBlocks(true)
	for i := 1; i < 10; i++ {
		tae.DoAppend(bats[i])
		tae.CompactBlocks(true)
	}

	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	vals := make([]any, 0)
	for i := 0; i < 20; i += 2 {
		v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(i)
		vals = append(vals, v)
	}
	ok, err := tae.TryDeleteByDeltalocWithTxn(vals, txn)
	assert.NoError(t, err)
	assert.True(t, ok)
	{
		txn, rel := tae.GetRelation()
		iter := rel.MakeObjectIt(false)
		iter.Next()
		iter.Next()
		obj := iter.GetObject()
		metas := []*catalog.ObjectEntry{obj.GetMeta().(*catalog.ObjectEntry)}
		task, err := jobs.NewMergeObjectsTask(nil, txn, metas, tae.Runtime, 0, false)
		assert.NoError(t, err)
		err = task.OnExec(context.Background())
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(ctx))
	}
	assert.NoError(t, txn.Commit(ctx))

	tae.CheckRowsByScan(10, true)
}

func TestFillBlockTombstonesPersistedAobj(t *testing.T) {
	// DebugAllocator is shared by the package; check only this test's bytes.
	debugBaseline := engine.DebugAllocator.CurrNB()
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 1
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.DeleteAll(true)

	txn, rel := tae.GetRelation()
	atombstone := testutil.GetOneTombstoneMeta(rel)
	dataObj := testutil.GetOneBlockMeta(rel)
	assert.NoError(t, txn.Commit(ctx))
	tae.CompactBlocks(true)

	txn, _ = tae.GetRelation()
	deletes := &nulls.Nulls{}
	deletes.Init(engine.DebugAllocator)
	nbid := types.NewBlockidWithObjectID(dataObj.ID(), 0)
	atombstone.GetObjectData().FillBlockTombstones(
		ctx,
		txn,
		&nbid,
		&deletes,
		0,
		engine.DebugAllocator)
	assert.NoError(t, txn.Commit(ctx))
	assert.Equal(t, 1, deletes.Count())
	deletes.Free()
	assert.Equal(t, debugBaseline, engine.DebugAllocator.CurrNB())
}

func TestTransferS3Deletes(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	rows := 10
	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, rows)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	// apply deleteloc fails on ablk
	txn, _ := tae.StartTxn(nil)
	v1 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	ok, err := tae.TryDeleteByDeltalocWithTxn([]any{v1}, txn)
	{
		tae.CompactBlocks(true)
	}
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.NoError(t, txn.Commit(ctx))
	tae.CheckRowsByScan(9, true)
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestDeleteByPhyAddrKeys(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 1
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	txn, db := tae.GetDB("db")
	rel, _ := db.GetRelationByName(schema.Name)
	db.DropRelationByName(schema.Name)
	obj := testutil.GetOneBlockMeta(rel)
	rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(*obj.ID(), 0, 0)
	rowidVec := vector.NewVec(types.T_Rowid.ToType(), engine.DebugAllocator)
	rowidVec.MustAppendValue(rowID, false)
	defer vector.ReleaseVector(rowidVec)
	pkVec, err := bat.Vecs[0].CloneWindow(0, 1, bat.Vecs[0].MPool())
	require.NoError(t, err)
	err = rel.DeleteByPhyAddrKeys(rowidVec, pkVec, handle.DT_Normal)
	assert.Error(t, err)
	assert.NoError(t, txn.Commit(ctx))
}

func TestRollbackMergeInQueue(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)
	{
		txn, rel := tae.GetRelation()
		obj := testutil.GetOneBlockMeta(rel)
		task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, false)
		assert.NoError(t, err)

		startTS := txn.GetStartTS()
		tae.DB.Runtime.BigDeleteHinter.RecordBigDel([]uint64{rel.ID()}, startTS.Next())
		err = task.OnExec(context.Background())
		require.Error(t, err)
	}

	txn, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, false)
	assert.NoError(t, err)

	startTS := txn.GetStartTS()
	tae.DB.Runtime.BigDeleteHinter.DeleteBigDel(rel.ID())
	err = task.OnExec(context.Background())
	require.NoError(t, err)
	created := objectio.ObjectStats(task.GetCommitEntry().CreatedObjs[0])
	outputName := created.ObjectName().String()
	_, err = tae.Runtime.Fs.StatFile(ctx, outputName)
	require.NoError(t, err)

	tae.DB.Runtime.BigDeleteHinter.RecordBigDel([]uint64{rel.ID()}, startTS.Next())
	require.Error(t, txn.Commit(ctx)) // rollback
	require.Eventually(t, func() bool {
		_, err := tae.Runtime.Fs.StatFile(ctx, outputName)
		return moerr.IsMoErrCode(err, moerr.ErrFileNotFound)
	}, 30*time.Second, 20*time.Millisecond, "merge output %s survived rollback", outputName)

	_, rel = tae.GetRelation()
	objH, err := rel.GetObject(obj.ID(), false)
	require.NoError(t, err)

	meta := objH.GetMeta().(*catalog.ObjectEntry)
	require.Equal(t, catalog.ObjectState_Create_ApplyCommit, meta.ObjectState)
	require.True(t, meta.DeletedAt.IsEmpty())
	require.Equal(t, 3, rel.GetMeta().(*catalog.TableEntry).ObjectCnt(false) /*Aobj(created + deleted), Nobj(rollbacked)*/)
}

func TestRollbackMergeOnTransferError(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, false)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))

	const injectedErr = "mock transfer error"
	require.True(t, fault.Enable())
	t.Cleanup(func() {
		assert.True(t, fault.Disable())
	})
	require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_TransferError, ":::", "echo", 0, injectedErr, false))
	t.Cleanup(func() {
		removed, err := fault.RemoveFaultPoint(ctx, objectio.FJ_TransferError)
		assert.NoError(t, err)
		assert.True(t, removed)
	})

	require.ErrorContains(t, txn.Commit(ctx), injectedErr)

	_, rel = tae.GetRelation()
	objH, err := rel.GetObject(obj.ID(), false)
	require.NoError(t, err)
	defer objH.Close()

	meta := objH.GetMeta().(*catalog.ObjectEntry)
	require.Equal(t, catalog.ObjectState_Create_ApplyCommit, meta.ObjectState)
	require.True(t, meta.DeletedAt.IsEmpty())
	require.Equal(t, 3, rel.GetMeta().(*catalog.TableEntry).ObjectCnt(false) /*Aobj(created + deleted), Nobj(rollbacked)*/)
}

func TestRollbackMergeAfterTransferredDeleteError(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, false)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))

	// This committed delete is collected during merge phase 2. Transferring it
	// appends a tombstone entry to the merge transaction before the injected
	// error is returned.
	require.NoError(t, tae.DeleteAll(true))

	const injectedErr = "mock post-transfer error"
	require.True(t, fault.Enable())
	t.Cleanup(func() {
		assert.True(t, fault.Disable())
	})
	require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_TransferErrorAfterTransfer, ":::", "echo", 0, injectedErr, false))
	t.Cleanup(func() {
		removed, err := fault.RemoveFaultPoint(ctx, objectio.FJ_TransferErrorAfterTransfer)
		assert.NoError(t, err)
		assert.True(t, removed)
	})

	require.ErrorContains(t, txn.Commit(ctx), injectedErr)

	_, rel = tae.GetRelation()
	objH, err := rel.GetObject(obj.ID(), false)
	require.NoError(t, err)
	defer objH.Close()

	meta := objH.GetMeta().(*catalog.ObjectEntry)
	require.Equal(t, catalog.ObjectState_Create_ApplyCommit, meta.ObjectState)
	require.True(t, meta.DeletedAt.IsEmpty())
	require.Equal(t, 3, rel.GetMeta().(*catalog.TableEntry).ObjectCnt(false) /*Aobj(created + deleted), Nobj(rollbacked)*/)
}

func transferSlabCurrBytes(t *testing.T) int64 {
	t.Helper()
	var reports []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(mpool.ReportMemUsage("transfer-slab")), &reports))
	for _, report := range reports {
		raw, ok := report["transfer-slab"]
		if !ok || string(raw) == `""` {
			continue
		}
		var stats struct {
			CurrBytes int64 `json:"currBytes"`
		}
		require.NoError(t, json.Unmarshal(raw, &stats))
		return stats.CurrBytes
	}
	return 0
}

func TestRollbackMergeBeforeRegistrationCleansTransferState(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	mergesort.DrainTransferSlabPool()
	before := transferSlabCurrBytes(t)
	t.Cleanup(mergesort.DrainTransferSlabPool)

	txn, rel := tae.GetRelation()
	defer func() {
		assert.NoError(t, txn.Rollback(ctx))
	}()
	obj := testutil.GetOneBlockMeta(rel)
	task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, false)
	require.NoError(t, err)

	// Commit the delete before the merge entry is built so phase-1 transfer
	// writes TransferDelsMap during NewMergeObjectsEntry.
	require.NoError(t, tae.DeleteAll(true))

	const injectedErr = "mock pre-registration transfer error"
	require.True(t, fault.Enable())
	t.Cleanup(func() {
		assert.True(t, fault.Disable())
	})
	require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_TransferErrorAfterTransfer, ":::", "echo", 0, injectedErr, false))
	t.Cleanup(func() {
		removed, err := fault.RemoveFaultPoint(ctx, objectio.FJ_TransferErrorAfterTransfer)
		assert.NoError(t, err)
		assert.True(t, removed)
	})

	require.ErrorContains(t, task.OnExec(ctx), injectedErr)

	created := objectio.ObjectStats(task.GetCommitEntry().CreatedObjs[0])
	outputName := created.ObjectName().String()
	require.Eventually(t, func() bool {
		_, statErr := tae.Runtime.Fs.StatFile(ctx, outputName)
		return moerr.IsMoErrCode(statErr, moerr.ErrFileNotFound)
	}, 30*time.Second, 20*time.Millisecond, "merge output %s survived failed task", outputName)
	createdBlk := objectio.NewBlockidWithObjectID(created.ObjectName().ObjectId(), 0)
	require.Nil(t, tae.Runtime.TransferDelsMap.GetDelsForBlk(createdBlk))

	mergesort.DrainTransferSlabPool()
	require.Equal(t, before, transferSlabCurrBytes(t))
}

func TestTransferInMerge(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 8192
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	rowCount := 400000
	if testing.Short() {
		// Eight blocks retain the multi-block merge and delete-transfer path;
		// non-short runs keep the original production-scale stress workload.
		rowCount = int(schema.Extra.BlockMaxRows) * 8
	}
	bat := testutils.MockSchemaBatch(schema, rowCount)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, false)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	{
		tae.DeleteAll(true)
	}
	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(context.Background()))
}

func TestDeleteAndMerge(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	var objs []*catalog.ObjectEntry
	objIt := rel.MakeObjectIt(false)
	for objIt.Next() {
		obj := objIt.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !obj.IsAppendable() {
			objs = append(objs, obj)
		}
	}
	task, err := jobs.NewMergeObjectsTask(nil, txn, objs, tae.Runtime, 0, false)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	var appendTxn txnif.AsyncTxn
	{
		tae.DeleteAll(true)
		appendTxn, err = tae.StartTxn(nil)
		assert.NoError(t, err)
	}
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CompactBlocks(true)
	tae.DoAppendWithTxn(bat, appendTxn, false)

	assert.NoError(t, appendTxn.Commit(ctx))
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestDeleteAndMerge2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	bats := bat.Split(10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	var objs []*catalog.ObjectEntry
	objIt := rel.MakeObjectIt(false)
	for objIt.Next() {
		obj := objIt.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !obj.IsAppendable() {
			objs = append(objs, obj)
		}
	}
	task, err := jobs.NewMergeObjectsTask(nil, txn, objs, tae.Runtime, 0, false)
	assert.NoError(t, err)
	err = task.OnExec(context.Background())
	assert.NoError(t, err)
	var appendTxn txnif.AsyncTxn
	{
		deleteTxn, deleteRel := tae.GetRelation()
		v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
		filter := handle.NewEQFilter(v)
		err := deleteRel.DeleteByFilter(context.Background(), filter)
		assert.NoError(t, err)
		err = deleteTxn.Commit(context.Background())
		assert.NoError(t, err)
		appendTxn, err = tae.StartTxn(nil)
		assert.NoError(t, err)
	}
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CompactBlocks(true)
	tae.DoAppendWithTxn(bats[3], appendTxn, false)

	assert.NoError(t, appendTxn.Commit(ctx))
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestTransferInMerge2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, _ := tae.GetRelation()
	v1 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
	ok, err := tae.TryDeleteByDeltalocWithTxn([]any{v1}, txn)
	assert.True(t, ok)
	assert.NoError(t, err)
	{
		tae.MergeBlocks(true)
		tae.MergeBlocks(true)
	}
	assert.NoError(t, txn.Commit(context.Background()))
	tae.CheckRowsByScan(9, true)
	t.Log(tae.Catalog.SimplePPString(3))
}

func TestMergeAndTransfer(t *testing.T) {
	/*
		append, flush
		merge1, merge2
		delete
	*/
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)
	tae.MergeBlocks(true)

	t.Log(tae.Catalog.SimplePPString(3))

	txn, rel := tae.GetRelation()
	id := testutil.GetOneBlockMeta(rel).AsCommonID()
	txn.Commit(ctx)

	{
		offlineTxn := tae.DB.TxnMgr.OpenOfflineTxn(tae.DB.TxnMgr.Now())
		assert.True(t, offlineTxn.GetStore().IsOffline())
		offlineRel := tae.GetRelationWithTxn(offlineTxn)
		err2 := offlineRel.RangeDelete(id, 0, 0, handle.DT_Normal)
		t.Logf("offline delete err: %v", err2)
		assert.True(t, moerr.IsMoErrCode(err2, moerr.ErrOfflineTxnWrite))
		err2 = offlineRel.Append(ctx, bat)
		t.Logf("offline append err: %v", err2)
		assert.True(t, moerr.IsMoErrCode(err2, moerr.ErrOfflineTxnWrite))
		txnDB, err2 := offlineRel.GetDB()
		assert.NoError(t, err2)
		_, err2 = txnDB.DropRelationByID(offlineRel.ID())
		assert.True(t, moerr.IsMoErrCode(err2, moerr.ErrOfflineTxnWrite))
		// offlineTxn.DropDatabase()
		assert.NoError(t, offlineTxn.Rollback(ctx))
	}

	txn, rel = tae.GetRelation()
	err := rel.RangeDelete(id, 0, 0, handle.DT_Normal)
	txn.SetFreezeFn(func(at txnif.AsyncTxn) error {
		err := at.GetStore().Freeze(ctx)
		assert.NoError(t, err)
		tae.MergeBlocks(true)
		tae.MergeBlocks(true)
		return nil
	})

	assert.NoError(t, err)
	assert.NoError(t, txn.Commit(ctx))
	t.Log(tae.Catalog.SimplePPString(3))

}

func TestS3TransferInMerge(t *testing.T) {
	/*
		merge start
		s3 delete enqueue
		merge exe end
		s3 delete commit
		merge commit
	*/
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	var objs []*catalog.ObjectEntry
	objIt := rel.MakeObjectIt(false)
	for objIt.Next() {
		obj := objIt.GetObject().GetMeta().(*catalog.ObjectEntry)
		if !obj.IsAppendable() {
			objs = append(objs, obj)
		}
	}
	var wg sync.WaitGroup
	{
		deleteTxn, _ := tae.StartTxn(nil)
		v1 := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(1)
		ok, err := tae.TryDeleteByDeltalocWithTxn([]any{v1}, deleteTxn)
		assert.True(t, ok)
		assert.NoError(t, err)
		deleteTxn.SetPrepareCommitFn(func(at txnif.AsyncTxn) error {
			wg.Add(1)
			go func() {
				defer wg.Done()
				task, err := jobs.NewMergeObjectsTask(nil, txn, objs, tae.Runtime, 0, false)
				assert.NoError(t, err)
				err = task.OnExec(context.Background())
				assert.NoError(t, err)
			}()
			time.Sleep(time.Millisecond * 100)
			return at.GetStore().PrepareCommit()
		})
		assert.NoError(t, deleteTxn.Commit(context.Background()))

	}
	wg.Wait()
	assert.NoError(t, txn.Commit(context.Background()))

	tae.CheckRowsByScan(9, true)
}

func TestDedup5(t *testing.T) {
	/*
		delete start
		insert start
		delete end
		aobj flush(no transfer)
		insert end
	*/
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	bats := bat.Split(5)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	txn, rel := tae.GetRelation()
	insertTxn, _ := tae.StartTxn(nil)
	v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	filter := handle.NewEQFilter(v)
	err := rel.DeleteByFilter(context.Background(), filter)
	assert.NoError(t, err)
	err = txn.Commit(context.Background())
	assert.NoError(t, err)

	tae.CompactBlocks(true)

	err = tae.DoAppendWithTxn(bats[0], insertTxn, true)
	assert.Error(t, err)
	assert.NoError(t, insertTxn.Commit(ctx))
}
func TestCheckpointObjectList(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	txn, _ := tae.StartTxn(nil)
	testutil.CreateDatabase2(ctx, txn, "db")
	txn.Commit(ctx)
	var wg sync.WaitGroup
	pool, _ := ants.NewPool(80)
	defer pool.Release()
	var tblNameIndex atomic.Int32
	createRelAndAppend := func() {
		defer wg.Done()
		schema := catalog.MockSchemaAll(3, -1)
		schema.Name = fmt.Sprintf("tbl%d", tblNameIndex.Add(1))
		schema.Extra.BlockMaxRows = 1
		schema.Extra.ObjectMaxBlocks = 256
		bat := testutils.MockSchemaBatch(schema, 1)
		txn, _ := tae.StartTxn(nil)
		db, _ := txn.GetDatabase("db")
		testutil.CreateRelation2(ctx, txn, db, schema)
		txn.Commit(ctx)
		for i := 0; i < 10; i++ {
			txn, rel := testutil.GetRelation(t, 0, tae.DB, "db", schema.Name)
			rel.Append(ctx, bat)
			txn.Commit(ctx)
			testutil.CompactBlocks(t, 0, tae.DB, "db", schema, true)
		}
		bat.Close()
	}
	for i := 0; i < 10; i++ {
		wg.Add(1)
		pool.Submit(createRelAndAppend)
	}
	wg.Wait()
	tae.ForceCheckpoint()
	for i := 1; i <= 10; i++ {
		txn, rel := testutil.GetRelation(t, 0, tae.DB, "db", fmt.Sprintf("tbl%d", i))
		testutil.CheckAllColRowsByScan(t, rel, 10, false)
		txn.Commit(ctx)
	}
	tae.Restart(ctx)
	for i := 1; i <= 10; i++ {
		txn, rel := testutil.GetRelation(t, 0, tae.DB, "db", fmt.Sprintf("tbl%d", i))
		testutil.CheckAllColRowsByScan(t, rel, 10, false)
		txn.Commit(ctx)
	}
}

type replayCatalogSchemaOverride struct {
	handle.Relation
	schema *catalog.Schema
}

func (r replayCatalogSchemaOverride) Schema(tombstone bool) any {
	if tombstone {
		return r.Relation.Schema(true)
	}
	return r.schema
}

func TestReplayAppendAfterCheckpointStringWidening(t *testing.T) {
	t.Run("widen only", func(t *testing.T) { testReplayAppendAfterCheckpointStringWidening(t, false) })
	t.Run("rename and widen", func(t *testing.T) { testReplayAppendAfterCheckpointStringWidening(t, true) })
}

func testReplayAppendAfterCheckpointStringWidening(t *testing.T, rename bool) {
	t.Helper()
	ctx := t.Context()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	keyType := types.T_int64.ToType()
	narrow := types.T_varchar.ToType()
	narrow.Width = 8
	schema := catalog.NewEmptySchema("wal_width")
	require.NoError(t, schema.AppendPKCol("id", keyType, 0))
	require.NoError(t, schema.AppendCol("value", narrow))
	require.NoError(t, schema.Finalize(false))
	tae.BindSchema(schema)
	create, err := tae.StartTxn(nil)
	require.NoError(t, err)
	database, err := testutil.CreateDatabase2(ctx, create, testutil.DefaultTestDB)
	require.NoError(t, err)
	_, err = testutil.CreateRelation2(ctx, create, database, schema)
	require.NoError(t, err)
	require.NoError(t, create.Commit(ctx))

	// Like the CN's metadata-only ALTER, update the catalog while the
	// running TN continues to build its append payload with the old width.
	writer, oldRel := tae.GetRelation()
	wide := schema.Clone()
	name := "value"
	if rename {
		name = "renamed"
		require.NoError(t, wide.ApplyAlterTable(api.NewRenameColumnReq(database.GetID(), oldRel.ID(), "value", name, 1)))
	}
	wide.ColDefs[1].Type.Width = 32
	wide.Version++
	ddl, rel := tae.GetRelation()
	ddlDB, err := ddl.GetDatabaseByID(database.GetID())
	require.NoError(t, err)
	require.NoError(t, testutil.ReplaceRelationCatalogRows(ctx, ddl, ddlDB, replayCatalogSchemaOverride{rel, wide}, schema))
	require.NoError(t, ddl.Commit(ctx))
	target := tae.TxnMgr.Now()
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, target))
	require.NoError(t, tae.DB.ForceGlobalCheckpoint(ctx, target, 0))
	checkpoint := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, checkpoint)
	require.True(t, checkpoint.IsFinished())
	checkpointEnd, ddlCommit := checkpoint.GetEnd(), ddl.GetCommitTS()
	require.True(t, checkpointEnd.GE(&ddlCommit), "the checkpoint must include the wider catalog schema")

	insert := func(txn txnif.AsyncTxn, rel handle.Relation, key int64, value string, expectedWidth int32) {
		t.Helper()
		typ := rel.Schema(false).(*catalog.Schema).ColDefs[1].Type
		require.Equal(t, expectedWidth, typ.Width)
		bat := batch.NewBatchWithDeletesTypes([]types.Type{keyType, typ}, engine.DefaultAllocator)
		defer bat.Close()
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], key, false, bat.Vecs[0].MPool()))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(value), false, bat.Vecs[1].MPool()))
		require.NoError(t, rel.Append(ctx, bat))
		require.NoError(t, txn.Commit(ctx))
	}
	insert(writer, oldRel, 1, "old", 8)
	started, prepared := writer.GetStartTS(), writer.GetPrepareTS()
	require.True(t, started.LT(&checkpointEnd), "the checkpoint must supersede the writer schema")
	require.True(t, prepared.GT(&checkpointEnd), "the append must follow the checkpoint")

	tae.Restart(ctx)
	read, recovered := tae.GetRelation()
	require.False(t, testutil.GetOneBlockMeta(recovered).ObjectPersisted(), "the row must come from WAL replay")
	require.NoError(t, read.Commit(ctx))
	newWriter, newRel := tae.GetRelation()
	current := newRel.Schema(false).(*catalog.Schema)
	require.Equal(t, name, current.ColDefs[1].Name)
	require.Nil(t, testutil.GetOneBlockMeta(newRel).GetTable().GetVersionSchema(schema.Version))
	insert(newWriter, newRel, 2, "wider than eight", 32)
	read, recovered = tae.GetRelation()
	for i, expected := range []string{"old", "wider than eight"} {
		id, row, err := recovered.GetByFilter(ctx, handle.NewEQFilter(int64(i+1)))
		require.NoError(t, err)
		value, isNull, err := recovered.GetValue(id, row, 1, false)
		require.NoError(t, err)
		require.False(t, isNull)
		require.Equal(t, []byte(expected), value)
	}
	require.NoError(t, read.Commit(ctx))
}

func TestReplayAppendAcrossColumnRename(t *testing.T) {
	testReplayAppendAcrossColumnRename(t, false, false)
}

func TestReplayAppendAcrossCheckpointColumnRename(t *testing.T) {
	t.Run("rename", func(t *testing.T) { testReplayAppendAcrossColumnRename(t, true, false) })
	t.Run("swap", func(t *testing.T) { testReplayAppendAcrossColumnRename(t, true, true) })
	t.Run("swap_without_checkpoint", func(t *testing.T) { testReplayAppendAcrossColumnRename(t, false, true) })
}

func testReplayAppendAcrossColumnRename(t *testing.T, checkpointed, swap bool) {
	t.Helper()
	ctx := t.Context()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	typ := types.T_int64.ToType()
	schema := catalog.NewEmptySchema("wal_rename")
	schema.Extra.NextColSeqnum = 8
	schema.Extra.FeatureFlag = features.SchemaEvolved
	require.NoError(t, schema.AppendPKCol("id", typ, 0))
	require.NoError(t, schema.AppendColWithAttribute(engine.Attribute{Name: "price", Seqnum: 7, Type: typ}))
	require.NoError(t, schema.Finalize(false))
	tae.BindSchema(schema)
	create, err := tae.StartTxn(nil)
	require.NoError(t, err)
	database, err := testutil.CreateDatabase2(ctx, create, testutil.DefaultTestDB)
	require.NoError(t, err)
	_, err = testutil.CreateRelation2(ctx, create, database, schema)
	require.NoError(t, err)
	require.NoError(t, create.Commit(ctx))

	writer, oldRel := tae.GetRelation()
	payload := batch.NewBatchWithDeletesTypes(schema.Types(), engine.DefaultAllocator)
	defer payload.Close()
	require.NoError(t, vector.AppendAny(payload.Vecs[0], int64(1), false, payload.Vecs[0].MPool()))
	require.NoError(t, vector.AppendAny(payload.Vecs[1], int64(42), false, payload.Vecs[1].MPool()))
	require.NoError(t, oldRel.Append(ctx, payload))

	ddl, rel := tae.GetRelation()
	rename := func(old, new string, seq uint32) {
		t.Helper()
		require.NoError(t, rel.AlterTable(ctx, api.NewRenameColumnReq(database.GetID(), rel.ID(), old, new, seq)))
	}
	keyName, valueName := "id", "amount"
	if swap {
		rename("id", "tmp", 0)
		rename("price", "id", 7)
		rename("tmp", "price", 0)
		keyName, valueName = "price", "id"
	} else {
		rename("price", "amount", 7)
	}
	ddlDB, err := ddl.GetDatabaseByID(database.GetID())
	require.NoError(t, err)
	require.NoError(t, testutil.ReplaceRelationCatalogRows(ctx, ddl, ddlDB, rel, schema))
	require.NoError(t, ddl.Commit(ctx))
	var checkpointEnd types.TS
	if checkpointed {
		target := tae.TxnMgr.Now()
		checkpointCtx, cancel := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
		defer cancel()
		require.NoError(t, tae.DB.ForceCheckpoint(checkpointCtx, target))
		require.NoError(t, tae.DB.ForceGlobalCheckpoint(checkpointCtx, target, 0))
		entry := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
		require.NotNil(t, entry)
		require.True(t, entry.IsFinished())
		checkpointEnd = entry.GetEnd()
	}
	require.NoError(t, writer.Commit(ctx))
	start, prepare, renamed := writer.GetStartTS(), writer.GetPrepareTS(), ddl.GetCommitTS()
	require.True(t, start.LT(&renamed) && renamed.LT(&prepare), "the WAL prepare time sees the new name")
	if checkpointed {
		require.True(t, renamed.LT(&checkpointEnd) && checkpointEnd.LT(&prepare), "the checkpoint must contain the rename and exclude the append")
	}

	tae.Restart(ctx)
	reader, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	require.False(t, obj.ObjectPersisted(), "the scan must read a carrier rebuilt from WAL")
	table := obj.GetTable()
	if checkpointed {
		require.Nil(t, table.GetVersionSchema(schema.Version), "the old writer schema must be absent after checkpoint recovery")
	}
	current := table.GetLastestSchema(false)
	require.Equal(t, keyName, current.GetSingleSortKey().Name)
	require.Equal(t, uint16(0), current.GetSingleSortKey().SeqNum)
	valueIdx := current.GetColIdx(valueName)
	require.GreaterOrEqual(t, valueIdx, 0)
	require.Equal(t, uint16(7), current.ColDefs[valueIdx].SeqNum)
	id, row, err := rel.GetByFilter(ctx, handle.NewEQFilter(int64(1)))
	require.NoError(t, err)
	key, isNull, err := rel.GetValue(id, row, uint16(current.GetSingleSortKeyIdx()), false)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, int64(1), key)
	value, isNull, err := rel.GetValue(id, row, uint16(valueIdx), false)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, int64(42), value)
	require.NoError(t, reader.Commit(ctx))
}

func TestReplayAppendWithSameTxnColumnRename(t *testing.T) {
	for _, scenario := range []string{"insert_then_rename", "insert_rename_insert", "rename_then_insert", "create_then_insert", "create_insert_rename"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
			defer tae.Close()

			typ := types.T_int32.ToType()
			schema := catalog.NewEmptySchema("rename01")
			require.NoError(t, schema.AppendPKCol("c", typ, 0))
			require.NoError(t, schema.AppendCol("d", typ))
			require.NoError(t, schema.Finalize(false))
			tae.BindSchema(schema)
			txn, err := tae.StartTxn(nil)
			require.NoError(t, err)
			database, err := txn.CreateDatabase(testutil.DefaultTestDB, "", "")
			require.NoError(t, err)
			rel, err := database.CreateRelation(schema)
			require.NoError(t, err)

			pk, value := "c", "d"
			want := make(map[int32]int32)
			insert := func(key, val int32) {
				bat := batch.NewBatchWithDeletesTypes([]types.Type{typ, typ}, engine.DefaultAllocator)
				defer bat.Close()
				require.NoError(t, vector.AppendAny(bat.Vecs[0], key, false, bat.Vecs[0].MPool()))
				require.NoError(t, vector.AppendAny(bat.Vecs[1], val, false, bat.Vecs[1].MPool()))
				require.NoError(t, rel.Append(ctx, bat))
				want[key] = val
			}
			rename := func(oldName, newName string, seqnum uint32) {
				require.NoError(t, rel.AlterTable(ctx, api.NewRenameColumnReq(database.GetID(), rel.ID(), oldName, newName, seqnum)))
			}
			if scenario != "create_then_insert" && scenario != "create_insert_rename" {
				if scenario != "rename_then_insert" {
					insert(1, 1)
					insert(2, 2)
				}
				require.NoError(t, txn.Commit(ctx))
				txn, rel = tae.GetRelation()
			}
			if scenario != "rename_then_insert" {
				insert(3, 1)
				insert(4, 2)
			}
			if scenario != "create_then_insert" {
				rename(pk, "newCCCC", 0)
				pk = "newCCCC"
			}
			if scenario == "insert_rename_insert" {
				insert(5, 3)
				// Rename the PK again and change a non-key column with rows in the batch.
				rename(pk, "final_key", 0)
				pk = "final_key"
				rename(value, "final_value", 1)
				value = "final_value"
			}
			if scenario == "insert_rename_insert" || scenario == "rename_then_insert" {
				insert(6, 4)
			}

			check := func(rel handle.Relation, recovered bool) {
				current := rel.Schema(false).(*catalog.Schema)
				require.Equal(t, pk, current.GetSingleSortKey().Name)
				require.Equal(t, []string{pk, value}, current.Attrs())
				var scan *batch.BatchWithDeletes
				defer func() {
					if scan != nil {
						scan.Close()
					}
				}()
				it := rel.MakeObjectIt(false)
				defer it.Close()
				for it.Next() {
					func() {
						obj := it.GetObject()
						defer obj.Close()
						if recovered {
							require.False(t, obj.GetMeta().(*catalog.ObjectEntry).ObjectPersisted(), "the rows must be rebuilt from WAL")
						}
						require.NoError(t, obj.HybridScan(ctx, &scan, 0, []int{0, 1}, engine.DefaultAllocator))
					}()
				}
				require.NoError(t, it.GetError())
				require.NotNil(t, scan)
				scan.Compact()
				require.Equal(t, len(want), scan.Length())
				got := make(map[int32]int32, scan.Length())
				keys, vals := scan.Vecs[0], scan.Vecs[1]
				for i := range scan.Length() {
					require.False(t, keys.IsNull(uint64(i)))
					require.False(t, vals.IsNull(uint64(i)))
					got[keys.GetValue(i).(int32)] = vals.GetValue(i).(int32)
				}
				require.Equal(t, want, got)
				for key, val := range want {
					id, row, err := rel.GetByFilter(ctx, handle.NewEQFilter(key))
					require.NoError(t, err)
					gotKey, isNull, err := rel.GetValue(id, row, 0, false)
					require.NoError(t, err)
					require.False(t, isNull)
					require.Equal(t, key, gotKey)
					gotValue, isNull, err := rel.GetValue(id, row, 1, false)
					require.NoError(t, err)
					require.False(t, isNull)
					require.Equal(t, val, gotValue)
				}
			}
			if scenario == "insert_rename_insert" {
				check(rel, false)
			}
			require.NoError(t, txn.Commit(ctx))
			for _, recovered := range []bool{false, true} {
				if recovered {
					tae.Restart(ctx)
				}
				reader, rel := tae.GetRelation()
				check(rel, recovered)
				require.NoError(t, reader.Commit(ctx))
			}
		})
	}
}

func TestReplayDebugLog(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	tae.CreateRelAndAppend(bat, true)

	fault.Enable()
	defer fault.Disable()
	fault.AddFaultPoint(ctx, "replay debug log", ":::", "echo", 0, "debug", false)
	defer fault.RemoveFaultPoint(ctx, "replay debug log")

	tae.Restart(ctx)
}

func TestRW2(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)

	schema := catalog.MockSchemaAll(1, -1)
	schema.Extra.BlockMaxRows = 2
	schema.Extra.ObjectMaxBlocks = 4
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	/*
		create obj
		txn1 delete row/warchecker.add
		txn2 drop obj(mock delete)

		txn2 commit
		txn1 commit
	*/
	tae.CreateRelAndAppend(bat, true)

	txn, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	rel.Append(ctx, bat)
	{
		tbl := obj.GetTable()
		txn2, _ := tae.StartTxn(nil)
		tbl.DropObjectEntry(obj.ID(), txn2, false)
		txn2.ToPreparingLocked(tae.TxnMgr.Now())
	}
	err := txn.Commit(ctx)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnRWConflict))
}

func newTestTxnServer(t *testing.T) rpc.TxnServer {
	t.Helper()
	server, err := rpc.NewTxnServer("127.0.0.1:0", runtime.ServiceRuntime(""))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, server.Close())
	})
	return server
}

func Test_BasicTxnModeSwitchRejectsMissingReplayController(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	tae.TxnServer = newTestTxnServer(t)

	defer tae.Close()

	assert.True(t, tae.IsWriteMode())
	err := tae.SwitchTxnMode(ctx, 1, "todo")
	assert.NoError(t, err)
	assert.True(t, tae.IsReplayMode())
	assert.True(t, tae.TxnMgr.IsReplayMode())

	err = tae.SwitchTxnMode(ctx, 2, "todo")
	assert.ErrorContains(t, err, "requires a replay controller")
	assert.True(t, tae.IsReplayMode())
	assert.True(t, tae.TxnMgr.IsReplayMode())
	assert.NoError(t, db.CheckCronJobs(tae.DB, db.DBTxnMode_Replay))
}

func prepareTxnModeSwitchWithInflightTxn(
	t *testing.T,
) (*testutil.TestEngine, txnif.AsyncTxn, handle.Relation, string) {
	t.Helper()
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	tae.TxnServer = newTestTxnServer(t)

	schema := catalog.MockSchema(1, -1)
	txn, err := tae.StartTxn(nil)
	require.NoError(t, err)
	database, err := txn.CreateDatabase("mode-switch", "", "")
	require.NoError(t, err)
	_, err = database.CreateRelation(schema)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(ctx))

	txn, rel := testutil.GetRelation(t, 0, tae.DB, "mode-switch", schema.Name)
	return tae, txn, rel, schema.Name
}

func TestTxnModeSwitchDrainsInflightCatalogEvents(t *testing.T) {
	ctx := context.Background()
	tae, txn, rel, _ := prepareTxnModeSwitchWithInflightTxn(t)
	defer tae.Close()

	switchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	switchErr := make(chan error, 1)
	go func() {
		switchErr <- tae.SwitchTxnMode(switchCtx, 1, "todo")
	}()

	require.Eventually(t, func() bool {
		return !tae.TxnMgr.IsWriteMode()
	}, 10*time.Second, time.Millisecond)

	commitErr := make(chan error, 1)
	go func() {
		for i := 0; i < 4097; i++ {
			if _, err := rel.CreateNonAppendableObject(false, nil); err != nil {
				commitErr <- err
				return
			}
		}
		commitErr <- txn.Commit(ctx)
	}()

	select {
	case err := <-commitErr:
		require.NoError(t, err)
	case <-switchCtx.Done():
		t.Fatal("in-flight transaction blocked while publishing catalog events")
	}
	select {
	case err := <-switchErr:
		require.NoError(t, err)
	case <-switchCtx.Done():
		t.Fatal("write to replay mode switch did not finish")
	}
	require.True(t, tae.IsReplayMode())
	require.True(t, tae.TxnMgr.IsReplayMode())
}

func TestTxnModeSwitchWaitCancelRollsBack(t *testing.T) {
	tae, txn, _, tableName := prepareTxnModeSwitchWithInflightTxn(t)
	defer tae.Close()

	switchCtx, cancel := context.WithCancel(context.Background())
	switchErr := make(chan error, 1)
	go func() {
		switchErr <- tae.SwitchTxnMode(switchCtx, 1, "todo")
	}()

	require.Eventually(t, func() bool {
		return !tae.TxnMgr.IsWriteMode()
	}, 10*time.Second, time.Millisecond)
	cancel()

	select {
	case err := <-switchErr:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("canceled mode switch did not roll back")
	}
	require.True(t, tae.IsWriteMode())
	require.True(t, tae.TxnMgr.IsWriteMode())
	require.NoError(t, db.CheckCronJobs(tae.DB, db.DBTxnMode_Write))
	require.NoError(t, txn.Rollback(context.Background()))

	// The notifier and scheduler must remain usable after rollback.
	txn, rel := testutil.GetRelation(t, 0, tae.DB, "mode-switch", tableName)
	_, err := rel.CreateNonAppendableObject(false, nil)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	queryDone := make(chan error, 1)
	go func() {
		_, err := tae.MergeScheduler.Query(context.Background(), nil)
		queryDone <- err
	}()
	select {
	case err := <-queryDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("merge scheduler was not restarted after mode switch rollback")
	}
}

func Test_OpenReplayDB1(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	opts.CheckpointCfg.MetadataCheckInterval = time.Millisecond * 2
	tae := testutil.NewReplayTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	assert.True(t, tae.IsReplayMode())
	assert.True(t, tae.TxnMgr.IsReplayMode())
	for name, spec := range db.CronJobs_Spec {
		if !spec[2] {
			assert.Error(t, db.AddCronJob(tae.DB, name, false))
		}
	}
	assert.Error(t, db.AddCronJob(tae.DB, "unknown", false))
	assert.Error(t, db.CheckCronJobs(tae.DB, db.DBTxnMode_Write))
}

func TestObjectList(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(false)

	tae.Catalog.GCByTS(ctx, tae.TxnMgr.Now())
	t.Log(tae.Catalog.SimplePPString(3))
}
func TestRW3(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer func() {
		t.Log(tae.Catalog.SimplePPString(model.PPL3))
	}()

	objCount := 100
	schema := catalog.MockSchemaAll(1, -1)
	schema.Extra.BlockMaxRows = 1
	schema.Extra.ObjectMaxBlocks = 4
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, objCount)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	objs := make([]*catalog.ObjectEntry, 0)
	txn, rel := tae.GetRelation()
	iter := rel.MakeObjectIt(false)
	for iter.Next() {
		obj := iter.GetObject().GetMeta().(*catalog.ObjectEntry)
		objs = append(objs, obj)
	}
	assert.Equal(t, objCount, len(objs))
	err := txn.Commit(ctx)
	assert.NoError(t, err)

	var wg sync.WaitGroup

	txn, rel = tae.GetRelation()
	pkVec := vector.NewVec(types.T_uint64.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(pkVec)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(rowIDVec)
	for i, obj := range objs {
		rowID := objectio.NewRowIDWithObjectIDBlkNumAndRowID(*obj.ID(), 0, 0)
		rowIDVec.MustAppendValue(rowID, false)
		pkVec.MustAppendValue(uint64(i), false)
	}
	err = rel.DeleteByPhyAddrKeys(rowIDVec, pkVec, handle.DT_Normal)
	assert.NoError(t, err)
	{
		deleteObjectFn := func(offset int) func() {
			return func() {
				defer wg.Done()
				txn, err := tae.StartTxn(nil)
				assert.NoError(t, err)
				obj := objs[offset]
				task, err := jobs.NewFlushTableTailTask(nil, txn, []*catalog.ObjectEntry{obj}, nil, tae.Runtime)
				assert.NoError(t, err)
				err = task.OnExec(context.Background())
				assert.NoError(t, err)
				err = txn.Commit(ctx)
				assert.NoError(t, err)
			}
		}
		workers, err := ants.NewPool(50)
		assert.NoError(t, err)
		for i := 0; i < objCount; i++ {
			wg.Add(1)
			workers.Submit(deleteObjectFn(i))
		}
	}
	err = txn.Commit(ctx)
	assert.NoError(t, err)
	wg.Wait()

	tae.CheckRowsByScan(0, true)

}

func TestFlushCommitAndSchedRace(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)

	schema := catalog.MockSchemaAll(2, 1)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 20)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	{
		// prepare a tomebstone
		txn, rel := tae.GetRelation()
		v := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(3)
		filter := handle.NewEQFilter(v)
		err := rel.DeleteByFilter(context.Background(), filter)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
	}

	{
		// executing and scheduling at the same time
		txn, rel := tae.GetRelation()
		iter := rel.MakeObjectIt(true)
		iter.Next()
		tombstoneEntry := iter.GetObject().GetMeta().(*catalog.ObjectEntry)

		flushTask1, err := jobs.NewFlushTableTailTask(nil, txn, nil, []*catalog.ObjectEntry{tombstoneEntry}, tae.Runtime)
		require.NoError(t, err)
		require.NoError(t, flushTask1.Execute(ctx))
		require.NoError(t, txn.Commit(ctx))

		txn2, _ := tae.StartTxn(nil)
		flushTask2, err := jobs.NewFlushTableTailTask(nil, txn2, nil, []*catalog.ObjectEntry{tombstoneEntry}, tae.Runtime)
		require.NoError(t, err)

		// EOB, the tombstone is already flushed
		require.Error(t, flushTask2.Execute(ctx))
	}
}

func TestCheckpointV2(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)

	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	db, err := testutil.CreateDatabase2(ctx, txn, "db")
	require.NoError(t, err)
	schema := catalog.MockSchemaAll(2, 1)
	rel, err := testutil.CreateRelation2(ctx, txn, db, schema)
	require.NoError(t, err)
	assert.NoError(t, txn.Commit(ctx))

	// ckpStartTS := tae.TxnMgr.Now()

	tbl := rel.GetMeta().(*catalog.TableEntry)
	err = tae.ForceFlush(ctx, tae.TxnMgr.Now())
	assert.NoError(t, err)
	var tombstoneCnt, dataCnt int
	var tombstoneEntryCnt, dataEntryCnt int

	addobjFn := func(tbl *catalog.TableEntry) {
		n := rand.Intn(6)
		var isTombstone bool
		var create, delete types.TS
		switch n % 2 {
		case 1:
			isTombstone = true
			tombstoneCnt++
		case 0:
			isTombstone = false
			dataCnt++
		}
		switch n % 3 {
		case 1:
			create = tae.TxnMgr.Now()
			delete = tae.TxnMgr.Now()
			obj := catalog.MockCreatedObjectEntry2List(tbl, tae.Catalog, isTombstone, create)
			catalog.MockDroppedObjectEntry2List(obj, delete)
			if isTombstone {
				tombstoneEntryCnt += 2
			} else {
				dataEntryCnt += 2
			}
		case 2:
			create = types.BuildTS(100, 0)
			delete = tae.TxnMgr.Now()
			obj := catalog.MockCreatedObjectEntry2List(tbl, tae.Catalog, isTombstone, create)
			catalog.MockDroppedObjectEntry2List(obj, delete)
			if isTombstone {
				tombstoneEntryCnt += 2
			} else {
				dataEntryCnt += 2
			}
		case 0:
			create = tae.TxnMgr.Now()
			catalog.MockCreatedObjectEntry2List(tbl, tae.Catalog, isTombstone, create)
			if isTombstone {
				tombstoneEntryCnt++
			} else {
				dataEntryCnt++
			}
		}
	}

	for i := 0; i < 10000; i++ {
		addobjFn(tbl)
	}

	collector := logtail.NewBaseCollector_V2(types.TS{}, tae.TxnMgr.Now(), 0, tae.Opts.Fs)
	err = collector.Collect(tae.Catalog)
	assert.NoError(t, err)
	data := collector.OrphanData()
	collector.Close()
	loc, _, err := data.Sync(ctx, tae.Opts.Fs)
	assert.NoError(t, err)
	data.Close()

	dataFactory := tables.NewDataFactory(
		tae.Runtime, tae.Dir,
	)
	catalog2 := catalog.MockCatalog(dataFactory)

	reader := logtail.NewCKPReader(
		logtail.CheckpointCurrentVersion,
		loc,
		engine.DebugAllocator,
		tae.Opts.Fs,
	)
	err = reader.ReadMeta(ctx)
	assert.NoError(t, err)

	err = logtail.ReplayCheckpoint(ctx, catalog2, true, reader)
	assert.NoError(t, err)
	readTxn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	err = catalog2.ReplayFromSysTableObjects(ctx, readTxn, tables.ScanSysTable, &objlistReplayer{})
	require.NoError(t, err)
	err = logtail.ReplayCheckpoint(ctx, catalog2, false, reader)
	assert.NoError(t, err)

	var tombstoneCnt2, dataCnt2 int
	p := &catalog.LoopProcessor{}
	p.ObjectFn = func(oe *catalog.ObjectEntry) error {
		if !pkgcatalog.IsSystemTable(oe.GetTable().ID) {
			dataCnt2++
		}
		return nil
	}
	p.TombstoneFn = func(oe *catalog.ObjectEntry) error {
		if !pkgcatalog.IsSystemTable(oe.GetTable().ID) {
			tombstoneCnt2++
		}
		return nil
	}
	err = catalog2.RecurLoop(p)
	assert.NoError(t, err)
	assert.Equal(t, dataCnt, dataCnt2)
	assert.Equal(t, tombstoneCnt, tombstoneCnt2)

	var tombstoneCnt3, dataCnt3 int
	reader = logtail.NewCKPReaderWithTableID_V2(
		logtail.CheckpointCurrentVersion,
		loc,
		rel.ID(),
		engine.DebugAllocator,
		tae.Opts.Fs,
	)
	err = reader.ReadMeta(ctx)
	assert.NoError(t, err)
	err = reader.ConsumeCheckpointWithTableID(
		ctx,
		func(
			ctx context.Context, fs fileservice.FileService, obj objectio.ObjectEntry, isTombstone bool,
		) (err error) {
			if isTombstone {
				tombstoneCnt3++
			} else {
				dataCnt3++
			}
			return
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, tombstoneEntryCnt, tombstoneCnt3)
	assert.Equal(t, dataEntryCnt, dataCnt3)
}

type objlistReplayer struct{}

func (r *objlistReplayer) Submit(_ context.Context, _ uint64, fn func()) error {
	fn()
	return nil
}

func TestDedupx(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 21)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)

	var entry *catalog.TableEntry
	txn, rel := tae.GetRelation()
	entry = rel.GetMeta().(*catalog.TableEntry)
	it := rel.MakeObjectIt(false)
	require.True(t, it.Next())
	require.NoError(t, rel.SoftDeleteObject(it.GetObject().GetID(), false))
	t.Log(rel.SimplePPString(3))

	nit := entry.MakeDataVisibleObjectIt(txnbase.MockTxnReaderWithNow())
	defer nit.Release()
	for nit.Next() {
		t.Log(nit.Item().StringWithLevel(2))
	}
	require.NoError(t, txn.Rollback(ctx))
	t.Log("after rollback")
	nit = entry.MakeDataVisibleObjectIt(txnbase.MockTxnReaderWithNow())
	defer nit.Release()
	for nit.Next() {
		t.Log(nit.Item().StringWithLevel(2))
	}
}

func TestCheckpointCompatibility(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 21)
	defer bat.Close()
	tae.CreateRelAndAppend2(bat, true)

	txn, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	id := obj.AsCommonID()
	err := rel.RangeDelete(id, 0, 0, handle.DT_Normal)
	assert.NoError(t, err)
	tableID := rel.ID()
	assert.NoError(t, txn.Commit(ctx))

	tae.ForceFlush(ctx, tae.TxnMgr.Now())

	t.Log(tae.Catalog.SimplePPString(3))

	end := tae.TxnMgr.Now()
	loc, err := logtail.MockCheckpointV12(
		ctx,
		tae.Catalog,
		types.TS{},
		end,
		engine.CheckpointAllocator,
		tae.Opts.Fs,
	)
	assert.NoError(t, err)
	dataFactory := tables.NewDataFactory(
		tae.Runtime, tae.Dir,
	)
	catalog2 := catalog.MockCatalog(dataFactory)
	reader := logtail.NewCKPReader(
		logtail.CheckpointVersion12,
		loc,
		engine.CheckpointAllocator,
		tae.Opts.Fs,
	)
	err = reader.ReadMeta(ctx)
	assert.NoError(t, err)
	err = logtail.ReplayCheckpoint(ctx, catalog2, true, reader)
	assert.NoError(t, err)
	readTxn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	err = catalog2.ReplayFromSysTableObjects(ctx, readTxn, tables.ScanSysTable, &objlistReplayer{})
	require.NoError(t, err)
	assert.NoError(t, readTxn.Commit(ctx))

	err = logtail.ReplayCheckpoint(ctx, catalog2, false, reader)
	assert.NoError(t, err)

	t.Log(catalog2.SimplePPString(3))
	testutil.IsCatalogEqual(t, tae.Catalog, catalog2)

	reader = logtail.NewCKPReaderWithTableID_V2(
		logtail.CheckpointVersion12,
		loc,
		tableID,
		engine.DebugAllocator,
		tae.Opts.Fs,
	)
	err = reader.ReadMeta(ctx)
	assert.NoError(t, err)

	objCount := 0
	err = reader.ConsumeCheckpointWithTableID(
		ctx,
		func(
			ctx context.Context, fs fileservice.FileService, obj objectio.ObjectEntry, isTombstone bool,
		) (err error) {
			objCount++
			return nil
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, 14, objCount)

	reader = logtail.NewCKPReader(
		logtail.CheckpointVersion12,
		loc,
		engine.DebugAllocator,
		tae.Opts.Fs,
	)
	err = reader.ReadMeta(ctx)
	assert.NoError(t, err)
	reader.GetLocations()
	bat2, err := reader.GetCheckpointData(ctx)
	assert.NoError(t, err)
	assert.Equal(t, bat2.RowCount(), 23)
	bat2.Clean(engine.DebugAllocator)

	assert.NoError(t, err)
	_, err = logtail.GetCheckpointMetaInfo(ctx, tableID, reader)
	assert.NoError(t, err)
}

func Test_OpenWithError(t *testing.T) {
	// defer leaktest.AfterTest(t)()
	ctx := context.Background()
	fault.Enable()
	defer fault.Disable()
	rm, err := objectio.SimpleInject(objectio.FJ_CronJobsOpen)
	defer rm()
	assert.NoError(t, err)
	dir := testutils.InitTestEnv(ModuleName, t)
	_, err = db.Open(ctx, dir, nil)
	assert.ErrorIs(t, db.ErrCronJobsOpen, err)
}

func Test_Controller1(t *testing.T) {
	ctx := context.Background()
	ctl := db.NewController(nil)
	ctl.Start()
	var count atomic.Int32
	for i := 0; i < 3; i++ {
		_, err := ctl.ScheduleCustomized(ctx, func() error {
			time.Sleep(time.Millisecond * 1)
			count.Add(1)
			return nil
		})
		assert.NoError(t, err)
	}

	ctl.Stop(nil)
	assert.Equal(t, int32(3), count.Load())
}

func Test_Controller2(t *testing.T) {
	ctx := context.Background()
	ctl := db.NewController(nil)
	ctl.Start()
	var count atomic.Int32
	for i := 0; i < 2; i++ {
		_, err := ctl.ScheduleCustomized(ctx, func() error {
			time.Sleep(time.Millisecond * 2)
			count.Add(1)
			return nil
		})
		assert.NoError(t, err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctl.Stop(nil)
			assert.Equal(t, int32(2), count.Load())
		}()
	}
	wg.Wait()
}

func Test_RWDB1(t *testing.T) {
	ctx := context.Background()
	wOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(nil))
	wTae := testutil.NewTestEngine(ctx, ModuleName, t, wOpts)
	defer wTae.Close()
	rOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(wOpts.WalClientFactory))
	rTae := testutil.NewReplayTestEngine(ctx, ModuleName, t, rOpts)

	i := 0
	name := testutil.CreateOneDatabase(ctx, t, wTae.DB, i)
	i++
	testutil.CreateOneDatabase(ctx, t, wTae.DB, i)
	{
		time.Sleep(time.Millisecond * 100)
		txn, err := wTae.StartTxn(nil)
		assert.NoError(t, err)
		_, err = txn.GetDatabase(name)
		assert.NoError(t, err)
	}

	{
		txn, err := rTae.StartTxn(nil)
		assert.NoError(t, err)
		assert.True(t, txn.GetStore().IsOffline())
		_, err = txn.CreateDatabase("xxx", "", "")
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite))
	}

	found := false
	testutils.WaitExpect(
		1000,
		func() bool {
			txn, err := rTae.StartTxn(nil)
			assert.NoError(t, err)
			_, err = txn.GetDatabase(name)
			if err == nil {
				found = true
			}
			assert.NoError(t, txn.Commit(ctx))
			return found
		},
	)
	assert.True(t, found)

	rTae.Close()
}

// 1. start a write engine wTae
// 2. wTae commit 2 txns
// 3. start a replay engine rTae1. wTae waits for rTae1 to start
// 4. open rTae1 and notify wTae to continue and open rTae2
// 5. wTae continue to commit 2 txns
// 6. wTae force checkpoint
// 7. wTae continue to commit 2 txns
// 8. check if rTae and rTae2 can replay the 6 txns and the checkpoint
func Test_RWDB2(t *testing.T) {
	ctx := context.Background()
	wOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(nil))
	wTae := testutil.NewTestEngine(ctx, ModuleName, t, wOpts)
	defer wTae.Close()

	var (
		sem1     sync.WaitGroup
		rTae1Sem sync.WaitGroup
		rTae2Sem sync.WaitGroup
		txnSem   sync.WaitGroup
		rTae1    *testutil.TestEngine
		rTae2    *testutil.TestEngine
		name     string
	)
	sem1.Add(1)
	rTae1Sem.Add(1)
	rTae2Sem.Add(1)
	txnSem.Add(1)

	go func() {
		defer txnSem.Done()
		for i := 0; i < 8; i++ {
			name = testutil.CreateOneDatabase(ctx, t, wTae.DB, i)
			if i == 2 {
				sem1.Done()
				rTae1Sem.Wait()
			}
			if i == 5 {
				wTae.ForceCheckpoint()
			}
		}
	}()

	go func() {
		defer rTae1Sem.Done()
		sem1.Wait()
		rOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(wOpts.WalClientFactory))
		rTae1 = testutil.NewReplayTestEngine(ctx, ModuleName, t, rOpts)
	}()

	go func() {
		defer rTae2Sem.Done()
		rTae1Sem.Wait()
		rOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(wOpts.WalClientFactory))
		rTae2 = testutil.NewReplayTestEngine(ctx, ModuleName, t, rOpts)
	}()

	rTae2Sem.Wait()
	txnSem.Wait()

	// maxLSN := wTae.DB.Wal.GetLSNWatermark()

	checkName := func(tae *testutil.TestEngine) {
		testutils.WaitExpect(
			4000,
			func() bool {
				// wait checkpointed
				// lsn := tae.DB.ReplayCtl.MaxLSN()
				// return lsn == maxLSN
				txn, err := tae.StartTxn(nil)
				assert.NoError(t, err)
				_, err = txn.GetDatabase(name)
				return err == nil
			},
		)
		txn, err := tae.StartTxn(nil)
		assert.NoError(t, err)
		_, err = txn.GetDatabase(name)
		assert.NoError(t, err)
		names := txn.DatabaseNames()
		t.Log(names)
		assert.NoError(t, txn.Commit(ctx))
	}

	checkName(rTae1)
	checkName(rTae2)

	rTae1.Close()
	rTae2.Close()
}

func Test_RWDB3(t *testing.T) {
	ctx := context.Background()
	wOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(nil))
	wTae := testutil.NewTestEngine(ctx, ModuleName, t, wOpts)
	defer wTae.Close()

	rOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(wOpts.WalClientFactory))
	rTae1 := testutil.NewReplayTestEngine(ctx, ModuleName, t, rOpts)

	rOpts = config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(wOpts.WalClientFactory))
	rTae2 := testutil.NewReplayTestEngine(ctx, ModuleName, t, rOpts)

	schema := catalog.MockSchemaAll(4, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	bat := testutils.MockSchemaBatch(schema, 5)
	pkv := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	filter := handle.NewEQFilter(pkv)
	lastWriterValue := int64(-1) // Written by the writer; read only after wg.Wait.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()

		wTae.BindSchema(schema)
		defer bat.Close()
		wTae.CreateRelAndAppend2(bat, true)

		for i := 0; i < 100; i++ {
			updateV := int64(i)
			txn, rel := wTae.GetRelation()
			updateErr := rel.UpdateByFilter(context.Background(), filter, 3, updateV, false)
			assert.NoError(t, updateErr)
			commitErr := txn.Commit(ctx)
			assert.NoError(t, commitErr)
			if updateErr == nil && commitErr == nil {
				lastWriterValue = updateV
			}
		}
	}()

	// Keep replay polling concurrent with the writer, but never turn an expired
	// poll into an early final-value assertion. Cleanup always joins the writer.
	defer func() {
		wg.Wait()
		rTae1.Close()
		rTae2.Close()
	}()

	checkName := func(reader string, tae *testutil.TestEngine) {
		type replayObservation struct {
			found bool
			value int64
		}
		observeValue := func() replayObservation {
			txn, err := tae.StartTxn(nil)
			assert.NoError(t, err)
			db, err := txn.GetDatabase("db")
			if err != nil {
				assert.NoError(t, txn.Commit(ctx))
				return replayObservation{}
			}
			rel, err := db.GetRelationByName(schema.Name)
			if err != nil {
				assert.NoError(t, txn.Commit(ctx))
				return replayObservation{}
			}
			rows := testutil.GetColumnRowsByScan(t, rel, 3, true)
			if rows == 0 {
				assert.NoError(t, txn.Commit(ctx))
				return replayObservation{}
			}
			assert.Equal(t, 5, rows)

			result := replayObservation{}
			testutil.ForEachObject(t, rel, func(obj handle.Object) error {
				var view *batch.BatchWithDeletes
				err := obj.HybridScan(context.Background(), &view, 0, []int{2, 3}, engine.DefaultAllocator)
				if err != nil {
					return err
				}
				defer view.Close()
				pks := vector.MustFixedColNoTypeCheck[int32](view.Vecs[0])
				vals := vector.MustFixedColNoTypeCheck[int64](view.Vecs[1])
				for i, pk := range pks {
					if pk == pkv && !view.Deletes.Contains(uint64(i)) {
						if result.found {
							return moerr.NewInternalErrorNoCtx("found more than one value")
						}
						result.found = true
						result.value = vals[i]
						return nil
					}
				}
				return nil
			})
			assert.NoError(t, err)
			assert.NoError(t, txn.Commit(ctx))
			return result
		}

		waitForValue := func(timeout time.Duration) replayObservation {
			deadline := time.Now().Add(timeout)
			for {
				observed := observeValue()
				if observed.found && observed.value == 99 {
					return observed
				}
				if !time.Now().Before(deadline) {
					return observed
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
		// Observe replay concurrently with the writer, then give replay a
		// bounded final catch-up interval after the writer has completed.
		waitForValue(4 * time.Second)
		wg.Wait()
		observed := waitForValue(4 * time.Second)
		require.Equal(t, replayObservation{found: true, value: 99}, observed,
			"%s replay did not expose 99 after writer completed; writer last committed value=%d",
			reader, lastWriterValue)

		tae.BindSchema(schema)
		txn, rel := tae.GetRelation()
		val, _, err := rel.GetValueByFilter(
			context.Background(),
			filter,
			3,
		)
		assert.NoError(t, err)
		assert.Equal(t, int64(99), val)
		assert.NoError(t, txn.Commit(ctx))
	}

	checkName("rTae1", rTae1)
	checkName("rTae2", rTae2)
}

func Test_RWDB4(t *testing.T) {
	// Two apply workers expose heartbeat queue growth under the existing
	// commit-delay fault; a large host must exercise the same replay boundary.
	previousProcs := goruntime.GOMAXPROCS(2)
	defer goruntime.GOMAXPROCS(previousProcs)
	ctx := context.Background()
	wOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(nil))
	wTae := testutil.NewTestEngine(ctx, ModuleName, t, wOpts)

	schema := catalog.MockSchemaAll(4, 2)
	schema.Extra.BlockMaxRows = 5
	schema.Extra.ObjectMaxBlocks = 256
	bat := testutils.MockSchemaBatch(schema, 5)
	pkv := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)
	filter := handle.NewEQFilter(pkv)

	wTae.BindSchema(schema)
	defer bat.Close()
	wTae.CreateRelAndAppend2(bat, true)

	for i := 0; i < 100; i++ {
		updateV := int64(i)
		txn, rel := wTae.GetRelation()
		err := rel.UpdateByFilter(context.Background(), filter, 3, updateV, false)
		assert.NoError(t, err)
		assert.NoError(t, txn.Commit(ctx))
	}

	wTae.Close()

	rOpts := config.WithLongScanAndCKPOpts(nil, options.WithWalClientFactory(wOpts.WalClientFactory))
	rTae1 := testutil.NewReplayTestEngine(ctx, ModuleName, t, rOpts)
	defer rTae1.Close()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectCommitWait("")
	assert.NoError(t, err)
	defer rmFn()

	checkName := func(tae *testutil.TestEngine) {
		testutils.WaitExpect(
			4000,
			func() bool {
				txn, err := tae.StartTxn(nil)
				assert.NoError(t, err)
				db, err := txn.GetDatabase("db")
				if err != nil {
					assert.NoError(t, txn.Commit(ctx))
					return false
				}
				rel, err := db.GetRelationByName(schema.Name)
				if err != nil {
					assert.NoError(t, txn.Commit(ctx))
					return false
				}
				rows := testutil.GetColumnRowsByScan(t, rel, 3, true)
				if rows == 0 {
					assert.NoError(t, txn.Commit(ctx))
					return false
				}
				assert.Equal(t, 5, rows)

				found := false
				currentVal := int64(0)
				testutil.ForEachObject(t, rel, func(obj handle.Object) error {
					var view *batch.BatchWithDeletes
					err := obj.HybridScan(context.Background(), &view, 0, []int{2, 3}, engine.DefaultAllocator)
					if err != nil {
						return err
					}
					defer view.Close()
					pks := vector.MustFixedColNoTypeCheck[int32](view.Vecs[0])
					vals := vector.MustFixedColNoTypeCheck[int64](view.Vecs[1])
					for i, pk := range pks {
						if pk == pkv && !view.Deletes.Contains(uint64(i)) {
							if found {
								return moerr.NewInternalErrorNoCtx("found more than one value")
							}
							found = true
							currentVal = vals[i]
							return nil
						}
					}
					return nil
				})
				assert.NoError(t, err)
				assert.NoError(t, txn.Commit(ctx))
				return currentVal == 99
			},
		)

		tae.BindSchema(schema)
		txn, rel := tae.GetRelation()
		val, _, err := rel.GetValueByFilter(
			context.Background(),
			filter,
			3,
		)
		assert.NoError(t, err)
		assert.Equal(t, int64(99), val)
		assert.NoError(t, txn.Commit(ctx))
	}

	checkName(rTae1)
}

func Test_ReplayGlobalCheckpoint(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchema(2, -1)
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)

	tae.CreateRelAndAppend2(bat, true)

	collector := logtail.NewBaseCollector_V2(types.TS{}, tae.TxnMgr.Now(), 1, tae.Opts.Fs)
	assert.NoError(t, tae.Catalog.RecurLoop(collector))
	ckpData := collector.OrphanData()
	defer ckpData.Close()
	loc, _, err := ckpData.Sync(ctx, tae.Opts.Fs)
	assert.NoError(t, err)
	reader := logtail.NewCKPReader(logtail.CheckpointCurrentVersion, loc, engine.DebugAllocator, tae.Opts.Fs)
	err = reader.ReadMeta(ctx)
	assert.NoError(t, err)
	bat2, err := reader.GetCheckpointData(ctx)
	assert.NoError(t, err)
	defer bat2.Clean(engine.DebugAllocator)
}

func Test_TmpFileService1(t *testing.T) {
	ctx := context.Background()
	var gcEnabled atomic.Bool

	dir := testutils.InitTestEnv(ModuleName, t)
	tmpFS, err := fileservice.NewTestTmpFileService("TMP", path.Join(dir, "tmp"), time.Millisecond*100)
	assert.NoError(t, err)
	defer tmpFS.Close(ctx)

	getNameFn := func() string {
		now := time.Now()
		return fmt.Sprintf("test_%v", now.Format("2006-01-02.15.04.05.000.MST"))
	}
	decodeNameFn := func(name string) (time.Time, error) {
		strs := strings.Split(name, "_")
		return time.Parse("2006-01-02.15.04.05.000.MST", strs[1])
	}

	testFS, err := tmpFS.GetOrCreateApp(&fileservice.AppConfig{
		Name: "test",
		GCFn: func(filePath string, fs fileservice.FileService) (neesGC bool, err error) {
			// Keep creation verification independent of scheduler timing. The
			// periodic GC remains active throughout the test, but it cannot delete
			// the file until the test has confirmed the write is visible.
			if !gcEnabled.Load() {
				return false, nil
			}
			createTime, err := decodeNameFn(filePath)
			if err != nil {
				return
			}
			if time.Since(createTime) > time.Millisecond*100 {
				neesGC = true
				if err = fs.Delete(context.Background(), filePath); err != nil {
					return
				}
				return
			}
			return
		},
	})
	assert.NoError(t, err)

	testFS.Name()
	{
		name := model.GetTransferFileName()
		_, err = model.DecodeTransferFileName(name)
		assert.NoError(t, err)
	}
	data := []byte("test")
	ioEntry := fileservice.IOEntry{
		Offset: 0,
		Size:   int64(len(data)),
		Data:   data,
	}

	filePath := getNameFn()
	err = testFS.Write(
		ctx,
		fileservice.IOVector{
			FilePath: filePath,
			Entries:  []fileservice.IOEntry{ioEntry},
		},
	)
	assert.NoError(t, err)
	_, err = testFS.StatFile(ctx, filePath)
	assert.NoError(t, err)
	listFn := func() []string {
		entries := testFS.List(ctx, "")
		files := make([]string, 0)
		for entry, err := range entries {
			if err != nil {
				continue
			}
			files = append(files, entry.Name)
		}
		return files
	}

	files := listFn()
	assert.Equal(t, 1, len(files), "files are %v", files)
	gcEnabled.Store(true)
	testutils.WaitExpect(
		4000,
		func() bool {
			files := listFn()
			return len(files) == 0
		},
	)

	files = listFn()
	assert.Equal(t, 0, len(files), "files are %v", files)

}

func Test_TmpFileService2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	tae.Runtime.TmpFS.Delete(ctx, "transfer")
	transferFS, err := model.GetTransferFS(tae.Runtime.TmpFS)
	assert.NoError(t, err)

	name := model.GetTransferFileName()
	data := []byte("test")
	ioEntry := fileservice.IOEntry{
		Offset: 0,
		Size:   int64(len(data)),
		Data:   data,
	}
	err = transferFS.Write(
		ctx,
		fileservice.IOVector{
			FilePath: name,
			Entries:  []fileservice.IOEntry{ioEntry},
		},
	)
	assert.NoError(t, err)

	listFn := func() []string {
		entries := transferFS.List(ctx, "")
		files := make([]string, 0)
		for entry, err := range entries {
			if err != nil {
				continue
			}
			files = append(files, entry.Name)
		}
		return files
	}

	files := listFn()
	assert.Equal(t, 1, len(files), "files are %v", files)

	neesGC, err := model.TransferFileGCFn(name, transferFS)
	assert.NoError(t, err)
	assert.False(t, neesGC)
}

func TestTNCatalogEventSource(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	source := &merge.TNCatalogEventSource{
		Catalog:    tae.Catalog,
		TxnManager: tae.TxnMgr,
	}

	require.Nil(t, source.GetMergeSettingsBatchFn()) // no mo_merge_settings table

	txn, err := tae.StartTxn(nil)
	assert.NoError(t, err)
	db, err := txn.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	assert.NoError(t, err)
	schema := catalog.MockSchemaAll(4, 2)
	schema.Name = pkgcatalog.MO_MERGE_SETTINGS
	initData := testutils.MockSchemaBatch(schema, 1)
	rel, err := db.CreateRelation(schema)
	assert.NoError(t, err)
	rel.Append(ctx, initData)
	assert.NoError(t, txn.Commit(ctx))

	bat, free := source.GetMergeSettingsBatchFn()()
	defer free()
	require.NotNil(t, bat)

}

func TestCheckpointTableIDBatch1(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectPrintFlushEntry("")
	assert.NoError(t, err)
	defer rmFn()

	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	defer bat.Close()
	bats := bat.Split(5)

	tae.CreateRelAndAppend2(bats[0], true)

	txn, rel := tae.GetRelation()
	tableID := rel.GetMeta().(*catalog.TableEntry).ID
	assert.NoError(t, txn.Commit(ctx))

	tae.ForceCheckpoint()

	entries := tae.BGCheckpointRunner.GetAllIncrementalCheckpoints()
	for _, e := range entries {
		t.Logf("%s", e.String())
		location := e.GetTableIDLocation()
		reader, err := logtail.NewSyncTableIDReader(location, engine.CheckpointAllocator, tae.Opts.Fs)
		assert.NoError(t, err)
		rowCount := 0
		for {
			release, bat, isEnd, err := reader.Read(ctx)
			assert.NoError(t, err)
			if isEnd {
				break
			}
			defer release()
			tableIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[2])
			starts := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[3])
			ends := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[4])
			for i := 0; i < bat.RowCount(); i++ {
				if tableIDs[i] != tableID {
					continue
				}
				rowCount++
				assert.Equal(t, tableID, tableIDs[i])
				// aobj create ts
				assert.False(t, starts[i].IsEmpty())
				// ckp end
				assert.Equal(t, e.GetEnd(), ends[i])
			}
			t.Logf("%s", bat.String())
		}
		assert.Equal(t, 1, rowCount)
	}
	assert.Equal(t, 1, len(entries))
	ickp1End := entries[0].GetEnd()

	tae.Restart(context.Background())
	tae.BindSchema(schema)

	t2 := tae.TxnMgr.Now()

	tae.DoAppend(bats[1])

	err = tae.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), time.Hour)
	assert.NoError(t, err)

	entries = tae.BGCheckpointRunner.GetAllIncrementalCheckpoints()
	for _, e := range entries {
		end := e.GetEnd()
		if end.LT(&t2) {
			continue
		}
		t.Logf("%s", e.String())
		location := e.GetTableIDLocation()
		reader, err := logtail.NewSyncTableIDReader(location, engine.CheckpointAllocator, tae.Opts.Fs)
		assert.NoError(t, err)
		rowCount := 0
		consumeFn := func(bat *batch.Batch, release func()) {
			defer release()
			tableIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[2])
			starts := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[3])
			ends := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[4])
			for i := 0; i < bat.RowCount(); i++ {
				if tableIDs[i] != tableID {
					continue
				}
				rowCount++
				if rowCount == 1 {
					assert.Equal(t, tableID, tableIDs[i])
					assert.False(t, starts[i].IsEmpty())
					assert.Equal(t, ickp1End, ends[i])
				}
				if rowCount == 2 {
					assert.Equal(t, tableID, tableIDs[i])
					// ckp start -> aobj deleteAt
					assert.Equal(t, e.GetStart(), starts[i])
					assert.False(t, ends[i].IsEmpty())
				}
			}
			t.Logf("%s", bat.String())
		}
		for {
			release, bat, isEnd, err := reader.Read(ctx)
			assert.NoError(t, err)
			if isEnd {
				break
			}
			consumeFn(bat, release)
		}
		assert.Equal(t, 2, rowCount)
	}

	entries = tae.BGCheckpointRunner.GetAllGlobalCheckpoints()
	for _, e := range entries {
		t.Logf("%s", e.String())
		location := e.GetTableIDLocation()
		reader, err := logtail.NewSyncTableIDReader(location, engine.CheckpointAllocator, tae.Opts.Fs)
		assert.NoError(t, err)
		rowCount := 0
		consumeFn := func(bat *batch.Batch, release func()) {
			defer release()
			tableIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[2])
			starts := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[3])
			ends := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[4])
			for i := 0; i < bat.RowCount(); i++ {
				if tableIDs[i] != tableID {
					continue
				}
				rowCount++
				if rowCount == 1 {
					assert.Equal(t, tableID, tableIDs[i])
					assert.False(t, starts[i].IsEmpty())
					assert.Equal(t, ickp1End, ends[i])
				}
				if rowCount == 2 {
					assert.Equal(t, tableID, tableIDs[i])
					assert.False(t, starts[i].IsEmpty())
					assert.False(t, ends[i].IsEmpty())
				}
			}
			t.Logf("%s", bat.String())
		}
		for {
			release, bat, isEnd, err := reader.Read(ctx)
			assert.NoError(t, err)
			if isEnd {
				break
			}
			consumeFn(bat, release)
		}
		assert.Equal(t, 2, rowCount)
	}
	assert.Equal(t, 1, len(entries))

	t3 := tae.TxnMgr.Now()

	tae.ForceCheckpoint()

	for _, e := range entries {
		end := e.GetEnd()
		if end.LT(&t3) {
			continue
		}
		t.Logf("%s", e.String())
		location := e.GetTableIDLocation()
		reader, err := logtail.NewSyncTableIDReader(location, engine.CheckpointAllocator, tae.Opts.Fs)
		assert.NoError(t, err)
		rowCount := 0
		consumeFn := func(bat *batch.Batch, release func()) {
			defer release()
			tableIDs := vector.MustFixedColNoTypeCheck[uint64](bat.Vecs[2])
			starts := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[3])
			ends := vector.MustFixedColNoTypeCheck[types.TS](bat.Vecs[4])
			for i := 0; i < bat.RowCount(); i++ {
				if tableIDs[i] != tableID {
					continue
				}
				rowCount++
				if rowCount == 1 {
					assert.Equal(t, tableID, tableIDs[i])
					assert.False(t, starts[i].IsEmpty())
					assert.Equal(t, ickp1End, ends[i])
				}
				if rowCount == 2 {
					assert.Equal(t, tableID, tableIDs[i])
					assert.Equal(t, e.GetStart(), starts[i])
					assert.False(t, ends[i].IsEmpty())
				}
			}
			t.Logf("%s", bat.String())
		}
		for {
			release, bat, isEnd, err := reader.Read(ctx)
			assert.NoError(t, err)
			if isEnd {
				break
			}
			consumeFn(bat, release)
		}
		assert.Equal(t, 2, rowCount)
	}
}

func TestCheckpointTableIDBatch2(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	opts.CheckpointCfg.TableIDSinkerThreshold = 64
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	bat := testutils.MockSchemaBatch(schema, 2)
	defer bat.Close()
	bats := bat.Split(2)

	tae.ForceCheckpoint()

	ickp := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()

	locations, err := logtail.MockTableIDBatch(
		ctx,
		ickp.GetStart(),
		ickp.GetEnd(),
		64*2014*2014,
		100000,
		engine.CheckpointAllocator,
		tae.Opts.Fs,
	)
	assert.NoError(t, err)
	ickp.SetTableIDLocation(locations)
	for i := 0; i < locations.Len(); i++ {
		t.Log(locations.Get(i).String())
	}

	tableCount := 2
	for i := 0; i < tableCount; i++ {
		tableSchema := schema.Clone()
		tableSchema.Name = fmt.Sprintf("table_%d", i)
		testutil.CreateRelationAndAppend2(t, 0, tae.DB, "db", tableSchema, bats[0], i == 0)
	}

	// This checkpoint merges the 100k historical table-ID fixture above. Keep
	// the timeout local to this stress case: the generic test helper uses 5s,
	// which is shorter than this merge can take under race-enabled CI load.
	checkpointCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	err = tae.DB.ForceCheckpoint(checkpointCtx, tae.TxnMgr.Now())
	cancel()
	require.NoError(t, err)

	ickp = tae.BGCheckpointRunner.MaxIncrementalCheckpoint()

	locations = ickp.GetTableIDLocation()
	reader, err := logtail.NewSyncTableIDReader(locations, engine.CheckpointAllocator, tae.Opts.Fs)
	assert.NoError(t, err)
	rowCount := 0
	for {
		release, bat, isEnd, err := reader.Read(ctx)
		assert.NoError(t, err)
		if isEnd {
			break
		}
		rowCount += bat.RowCount()
		release()
	}
	assert.Equal(t, 100000+1+3+2, rowCount) // 100000 mock, 1 special, 3 mo_catalog tables, 2 user tables
}

func TestRepeatedForceGCKPUsesFreshICKPBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	opts := config.WithLongScanAndCKPOpts(nil)
	// The strongest automatic-GCKP contention: every ICKP is otherwise
	// immediately eligible to be consumed before the force request can use it.
	opts.CheckpointCfg.GlobalMinCount = 1
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	t.Cleanup(func() { require.NoError(t, tae.Close()) })

	schema := catalog.MockSchemaAll(2, 1)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	t.Cleanup(bat.Close)
	tae.CreateRelAndAppend2(bat, true)

	require.NoError(t, tae.DB.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), time.Hour))
	firstGlobal := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, firstGlobal)
	require.True(t, firstGlobal.IsFinished())

	// Match the production state that exposed the bug: checkpoint GC keeps the
	// durable GCKP and retires its underlying ICKP.
	require.NoError(t, tae.BGCheckpointRunner.GCByTS(ctx, tae.TxnMgr.Now()))
	require.Eventually(t, func() bool {
		return tae.BGCheckpointRunner.MaxIncrementalCheckpoint() == nil &&
			!tae.BGCheckpointRunner.GCNeeded()
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond)

	// Repeating a force request at an already covered timestamp must obtain a
	// fresh HLC/ICKP boundary. Building GCKP directly from firstGlobal would
	// create a one-tick table-history hole.
	require.NoError(t, tae.DB.ForceGlobalCheckpoint(ctx, firstGlobal.GetEnd(), time.Hour))
	secondGlobal := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	secondICKP := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, secondGlobal)
	require.NotNil(t, secondICKP)
	require.NotSame(t, firstGlobal, secondGlobal)
	secondICKPEnd := secondICKP.GetEnd()
	secondGlobalEnd := secondGlobal.GetEnd()
	require.True(t, secondGlobalEnd.GT(&secondICKPEnd))
	require.Equal(t, secondICKPEnd.Next(), secondGlobalEnd)

	_, historyEnd, historyKnown, err := logtail.ReadTableIDHistoryRange(
		ctx,
		secondGlobal.GetTableIDLocation(),
		engine.CheckpointAllocator,
		tae.Runtime.Fs,
	)
	require.NoError(t, err)
	require.True(t, historyKnown)
	requiredHistoryEnd := secondGlobalEnd.Prev()
	require.False(t, historyEnd.LT(&requiredHistoryEnd))

	// Once GC removes the second ICKP as well, the following ICKP must still be
	// able to consume the retained GCKP index. This closes the full
	// force -> GC -> next-force lifecycle, not only the immediate return value.
	require.NoError(t, tae.BGCheckpointRunner.GCByTS(ctx, tae.TxnMgr.Now()))
	require.Eventually(t, func() bool {
		return tae.BGCheckpointRunner.MaxIncrementalCheckpoint() == nil &&
			!tae.BGCheckpointRunner.GCNeeded()
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond)
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
	nextICKP := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NotNil(t, nextICKP)
	require.Equal(t, secondGlobal.GetEnd(), nextICKP.GetStart())
}

func TestGlobalCheckpointTableIDHistoryFallbackAndFailClosed(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	historyWindow := time.Second
	opts.CheckpointCfg.TableIDHistoryDuration = historyWindow
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll(2, 1)
	schema.Extra.BlockMaxRows = 50
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 5)
	defer bat.Close()
	tae.CreateRelAndAppend2(bat, true)

	txn, rel := tae.GetRelation()
	tableID := rel.ID()
	require.NoError(t, txn.Commit(ctx))
	tae.DropRelation(t)

	checkpointContainsTable := func(entry *checkpoint.CheckpointEntry) bool {
		reader := logtail.NewCKPReader(
			entry.GetVersion(),
			entry.GetLocation(),
			engine.CheckpointAllocator,
			tae.Runtime.Fs,
		)
		require.NoError(t, reader.ReadMeta(ctx))
		found := false
		require.NoError(t, reader.ForEachRow(
			ctx,
			func(
				_ uint32,
				_, currentTableID uint64,
				_ int8,
				_ objectio.ObjectStats,
				_, _ types.TS,
				_ types.Rowid,
			) error {
				if currentTableID == tableID {
					found = true
				}
				return nil
			},
		))
		return found
	}

	forceGlobalCheckpoint := func(end types.TS, retention time.Duration) error {
		checkpointCtx, cancel := context.WithTimeout(ctx, testutil.TestCheckpointTimeout)
		defer cancel()
		return tae.DB.ForceGlobalCheckpoint(checkpointCtx, end, retention)
	}
	require.NoError(t, forceGlobalCheckpoint(tae.TxnMgr.Now(), time.Hour))

	predecessor := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, predecessor)
	require.NotEmpty(t, predecessor.GetTableIDLocation())
	require.True(t, checkpointContainsTable(predecessor))
	predecessor.SetTableIDLocation(nil)

	// The underlying ICKP is still retained. It is a real data boundary and can
	// safely rebuild the missing GCKP index without starting a partial range.
	require.NoError(t, forceGlobalCheckpoint(predecessor.GetEnd(), time.Hour))
	global := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotSame(t, predecessor, global)
	require.NotEmpty(t, global.GetTableIDLocation())
	predecessor = global

	assertProductionFallbackSource := func() {
		t.Helper()
		entries := tae.BGCheckpointRunner.GetAllCheckpoints()
		require.NotEmpty(t, entries)
		require.Same(t, tae.BGCheckpointRunner.MaxGlobalCheckpoint(), entries[0])
		require.True(t, checkpointContainsTable(entries[0]))
	}
	assertProductionFallbackSource()

	// Exercise the real checkpoint-GC path. It may retire the underlying ICKP,
	// but must retain the newest finished GCKP as the production fallback.
	gcTS := tae.TxnMgr.Now()
	require.NoError(t, tae.BGCheckpointRunner.GCByTS(ctx, gcTS))
	require.Eventually(t, func() bool {
		return !tae.BGCheckpointRunner.GCNeeded()
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond)
	require.Same(t, predecessor, tae.BGCheckpointRunner.MaxGlobalCheckpoint())
	assertProductionFallbackSource()

	predecessorEnd := predecessor.GetEnd()
	tae.Restart(ctx)
	replayed := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotNil(t, replayed)
	require.Equal(t, predecessorEnd, replayed.GetEnd())
	// A legacy checkpoint replays with no table-ID index. Clear the fixture's
	// modern metadata and retire its covered ICKP to reproduce the durable
	// global-only state produced by checkpoint GC.
	replayed.SetTableIDLocation(nil)
	require.NoError(t, tae.BGCheckpointRunner.GCByTS(ctx, tae.TxnMgr.Now()))
	require.Eventually(t, func() bool {
		return tae.BGCheckpointRunner.MaxIncrementalCheckpoint() == nil &&
			!tae.BGCheckpointRunner.GCNeeded()
	}, testutil.TestCheckpointTimeout, 10*time.Millisecond)
	assertProductionFallbackSource()

	// Missing history is recoverable without trusting the legacy checkpoint:
	// ICKPs begin a new range at their real start, and GCKP resumes only after
	// that range spans the configured history window.
	partialTarget := types.BuildTS(
		replayed.GetEnd().Physical()+(historyWindow/2).Nanoseconds(),
		0,
	)
	// Materialize the legitimate ICKP first, then isolate repeated failed GCKP
	// attempts. No attempt may retain an object that durable metadata cannot
	// reach.
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, partialTarget))
	filesBeforeFailure := snapshotFileService(t, tae.Runtime.Fs)
	for range 3 {
		err := forceGlobalCheckpoint(partialTarget, time.Nanosecond)
		require.ErrorContains(t, err, "table-ID history is incomplete")
		require.Same(t, replayed, tae.BGCheckpointRunner.MaxGlobalCheckpoint())
		require.Equal(t, filesBeforeFailure, snapshotFileService(t, tae.Runtime.Fs),
			"retrying a fail-closed GCKP must not accumulate unreachable objects")
	}

	recoveryTarget := types.BuildTS(
		replayed.GetEnd().Physical()+historyWindow.Nanoseconds()+1,
		0,
	)
	require.NoError(t, forceGlobalCheckpoint(recoveryTarget, time.Nanosecond))
	recovered := tae.BGCheckpointRunner.MaxGlobalCheckpoint()
	require.NotSame(t, replayed, recovered)
	require.NotEmpty(t, recovered.GetTableIDLocation())
	historyStart, _, historyKnown, err := logtail.ReadTableIDHistoryRange(
		ctx,
		recovered.GetTableIDLocation(),
		engine.CheckpointAllocator,
		tae.Runtime.Fs,
	)
	require.NoError(t, err)
	require.True(t, historyKnown)
	requiredStart := types.BuildTS(
		recoveryTarget.Physical()-historyWindow.Nanoseconds(),
		0,
	)
	require.False(t, historyStart.GT(&requiredStart))
}

// TestGetByFilterAfterMergeKeepsTheNewAppend verifies that a replacement append
// remains visible after its source object is merged, and that a second append
// with the same primary key is rejected by TN deduplication.
func TestGetByFilterAfterMergeKeepsTheNewAppend(t *testing.T) {
	ctx := context.Background()

	opts := config.WithLongScanAndCKPOpts(nil)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	schema := catalog.MockSchemaAll2(3, []int{0, 1})
	schema.Extra.BlockMaxRows = 10
	schema.Extra.ObjectMaxBlocks = 10
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	pk := bat.Vecs[schema.GetSingleSortKeyIdx()].GetValue(0)

	// Build the merge output before the update commits. The merge output still
	// contains the old row; its PrepareCommit transfer phase will later see the
	// update's source tombstone and map it to that output row.
	mergeTxn, mergeRel := tae.GetRelation()
	source := testutil.GetOneBlockMeta(mergeRel)
	mergeTask, err := jobs.NewMergeObjectsTask(
		nil, mergeTxn, []*catalog.ObjectEntry{source}, tae.Runtime, 0, false,
	)
	require.NoError(t, err)
	require.NoError(t, mergeTask.OnExec(ctx))

	// Commit the replacement while the merge transaction is still pending. The
	// replacement is intentionally flushed before the merge commit so that both
	// rows are represented by non-appendable objects during candidate lookup.
	updateTxn, updateRel := tae.GetRelation()
	updateTxn.SetDedupType(txnif.DedupPolicy_CheckIncremental)
	require.NoError(t, updateRel.UpdateByFilter(
		ctx, handle.NewEQFilter(pk), 2, int32(42), false,
	))
	require.NoError(t, updateTxn.Commit(ctx))

	flushTxn, flushRel := tae.GetRelation()
	appendableMetas := testutil.GetAllAppendableMetas(flushRel, false)
	require.Len(t, appendableMetas, 1)
	flushTask, err := jobs.NewFlushTableTailTask(
		nil, flushTxn, appendableMetas, nil, tae.Runtime,
	)
	require.NoError(t, err)
	require.NoError(t, flushTask.OnExec(ctx))
	require.NoError(t, flushTxn.Commit(ctx))

	require.NoError(t, mergeTxn.Commit(ctx))

	readTxn, readRel := tae.GetRelation()
	id, row, err := readRel.GetByFilter(ctx, handle.NewEQFilter(pk))
	require.NoError(t, err)
	value, _, err := readRel.GetValue(id, row, 2, false)
	require.NoError(t, err)
	require.Equal(t, int32(42), value)
	require.NoError(t, readTxn.Commit(ctx))

	insertTxn, insertRel := tae.GetRelation()
	err = insertRel.Append(ctx, bat)
	if err == nil {
		err = insertTxn.Commit(ctx)
	} else {
		_ = insertTxn.Rollback(ctx)
	}
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry), err)
}

// The legacy batch bypasses SQL typing deliberately: existing catalog/WAL data
// can contain unresolved columns even after new producers are corrected.
func TestFlushLegacyAnyReturnsErrorAndWorkerContinues(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ownedMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(ownedMP)
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	worker := ops.NewOpWorker(ctx, "legacy-any-flush")
	worker.Start()
	defer worker.Stop()
	schema := catalog.MockSchemaAll(13, 2)
	schema.Name = "legacy_any"
	bat := testutils.MockSchemaBatch(schema, 1)
	defer bat.Close()
	testutil.CreateRelationAndAppend(t, 0, tae.DB, "db", schema, bat, true)
	txn, rel := testutil.GetDefaultRelation(t, tae.DB, schema.Name)
	metas := testutil.GetAllBlockMetas(rel, false)
	require.Len(t, metas, 1)
	legacy := batch.NewBatchWithDeletes(0)
	allocated := vector.NewVec(types.T_int64.ToType(), ownedMP)
	allocated.MustAppendValue(int64(7), false)
	legacy.AddVector(allocated)
	legacy.AddVector(vector.NewConstNull(types.T_any.ToType(), 1, ownedMP))
	transferred := false
	defer func() {
		if !transferred {
			legacy.Close()
		}
	}()
	task := jobs.NewFlushObjTask(tasks.WaitableCtx, 0, []uint16{0, 1}, tae.Runtime.Fs, metas[0], legacy, t.Name())
	before := snapshotObjectFiles(t, tae.Runtime.Fs)
	require.Positive(t, ownedMP.CurrNB(), "input owns a real allocation before transfer")
	transferred = worker.SendOp(task)
	require.True(t, transferred)
	err := task.WaitDone(ctx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.Zero(t, ownedMP.CurrNB())
	require.Equal(t, before, snapshotObjectFiles(t, tae.Runtime.Fs), "rejected flush publishes no object")
	require.NoError(t, txn.Rollback(ctx))

	txn, rel = testutil.GetDefaultRelation(t, tae.DB, schema.Name)
	metas = testutil.GetAllBlockMetas(rel, false)
	tombstones := testutil.GetAllBlockMetas(rel, true)
	valid, err := jobs.NewFlushTableTailTask(tasks.WaitableCtx, txn, metas, tombstones, tae.Runtime)
	require.NoError(t, err)
	require.True(t, worker.SendOp(valid))
	require.NoError(t, valid.WaitDone(ctx), "same worker remains able to flush supported data")
	require.NoError(t, txn.Commit(ctx))
	txn, rel = testutil.GetDefaultRelation(t, tae.DB, schema.Name)
	value, isNull, err := rel.GetValueByFilter(ctx, handle.NewEQFilter(bat.Vecs[2].GetValue(0)), 2)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, bat.Vecs[2].GetValue(0), value)
	database, err := txn.GetDatabase("db")
	require.NoError(t, err)
	_, err = database.DropRelationByName(schema.Name)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(ctx))
}

// transferExpiry selects how the transfer pages of the two-generation merge
// chain age before the delete transaction commits.
type transferExpiry int

const (
	// transferExpiryNone keeps both transfer pages readable.
	transferExpiryNone transferExpiry = iota
	// transferExpirySecond expires only the second generation's page: the
	// first hop stays pinned and the miss is reached through recursion.
	transferExpirySecond
	// transferExpiryFirst expires the first generation's page as well, so
	// the miss is already hit by the first Pin.
	transferExpiryFirst
)

// transferChainFixture prepares the #32218 scenario shape: a one-row table,
// an uncommitted delete transaction holding the pre-merge RowID, and two
// consecutive real data-object merges, with the transfer pages TTL'ed per
// the expiry mode.
func transferChainFixture(t *testing.T, expiry transferExpiry) (*testutil.TestEngine, txnif.AsyncTxn, *handle.Filter, [2]model.ID) {
	t.Helper()
	ctx := context.Background()
	e := testutil.NewTestEngineWithDir(ctx, t.TempDir(), t, config.WithLongScanAndCKPOpts(nil))
	t.Cleanup(func() { _ = e.Close() })
	s := catalog.MockSchemaAll(1, 0)
	e.BindSchema(s)
	b := testutils.MockSchemaBatch(s, 1)
	t.Cleanup(b.Close)
	e.CreateRelAndAppend(b, true)
	e.CompactBlocks(true)
	f := handle.NewEQFilter(b.Vecs[0].GetValue(0))
	w, r := e.GetRelation()
	require.NoError(t, r.DeleteByFilter(ctx, f))
	mem, disk := model.GetTTL(), model.GetDiskTTL()
	t.Cleanup(func() {
		model.SetTTL(mem)
		model.SetDiskTTL(disk)
	})
	var src [2]model.ID
	for j := 0; j < 2; j++ {
		shorten := (expiry == transferExpirySecond && j == 1) ||
			(expiry == transferExpiryFirst && j == 0)
		if shorten {
			model.SetTTL(10 * time.Millisecond)
			model.SetDiskTTL(100 * time.Millisecond)
		}
		mt, mr := e.GetRelation()
		id, _, err := mr.GetByFilter(ctx, f)
		require.NoError(t, err)
		src[j] = *id
		task, err := jobs.NewMergeObjectsTask(nil, mt, []*catalog.ObjectEntry{testutil.GetOneBlockMeta(mr)}, e.Runtime, 0, false)
		require.NoError(t, err)
		require.NoError(t, task.OnExec(ctx))
		require.NoError(t, mt.Commit(ctx))
	}
	require.NotEqual(t, src[0], src[1])
	return e, w, f, src
}

// TestCommitAfterIntermediateTransferPageExpires reproduces #32218: a delete
// transaction holding a pre-merge RowID walks a two-hop transfer chain whose
// second page has been TTL'ed while the first is still readable. The
// recursive memory transfer must classify the missing mapping as a real
// retryable transaction r-w conflict — never leak the internal OK-class
// ExpectedEOB traversal sentinel through commit. The failed commit must
// leave no partial delete and a fresh retry must succeed.
func TestCommitAfterIntermediateTransferPageExpires(t *testing.T) {
	ctx := context.Background()
	e, w, f, src := transferChainFixture(t, transferExpirySecond)

	// Expire only the second generation's page.
	require.Eventually(t, func() bool {
		e.Runtime.TransferTable.RunTTL()
		p, err := e.Runtime.TransferTable.Pin(src[1])
		if err != nil {
			return true
		}
		p.Close()
		return false
	}, 2*time.Second, 10*time.Millisecond)
	p, err := e.Runtime.TransferTable.Pin(src[0])
	require.NoError(t, err, "first-hop page must remain readable")
	p.Close()

	// Commit must be rejected with a real, retryable r-w conflict. Before
	// the fix it failed with ExpectedEOB, an OK-class batch-end sentinel.
	err = w.Commit(ctx)
	require.Error(t, err)
	var me *moerr.Error
	require.ErrorAs(t, err, &me)
	require.Equal(t, moerr.ErrTxnRWConflict, me.ErrorCode())
	require.False(t, me.Succeeded())
	require.True(t, me.IsRealError())

	// The failed commit must not leave a partial delete.
	e.CheckRowsByScan(1, true)

	// A fresh retry must delete successfully.
	fresh, rel := e.GetRelation()
	require.NoError(t, rel.DeleteByFilter(ctx, f))
	require.NoError(t, fresh.Commit(ctx))
	e.CheckRowsByScan(0, true)
}

// TestCommitAfterFirstTransferPageExpires is the missing-first-hop control:
// when the first transfer page is already TTL'ed, the first Pin on the
// memory path classifies the miss as the same r-w conflict.
func TestCommitAfterFirstTransferPageExpires(t *testing.T) {
	ctx := context.Background()
	e, w, _, src := transferChainFixture(t, transferExpiryFirst)

	require.Eventually(t, func() bool {
		e.Runtime.TransferTable.RunTTL()
		p, err := e.Runtime.TransferTable.Pin(src[0])
		if err != nil {
			return true
		}
		p.Close()
		return false
	}, 2*time.Second, 10*time.Millisecond)

	err := w.Commit(ctx)
	require.Error(t, err)
	var me *moerr.Error
	require.ErrorAs(t, err, &me)
	require.Equal(t, moerr.ErrTxnRWConflict, me.ErrorCode())
	require.False(t, me.Succeeded())
	require.True(t, me.IsRealError())

	e.CheckRowsByScan(1, true)
}

// TestCommitWithIntactTransferChain is the intact-chain control: with both
// transfer pages readable, the very same delete transaction commits.
func TestCommitWithIntactTransferChain(t *testing.T) {
	ctx := context.Background()
	e, w, _, _ := transferChainFixture(t, transferExpiryNone)

	require.NoError(t, w.Commit(ctx))
	e.CheckRowsByScan(0, true)
}
