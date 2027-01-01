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

package tables

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	api "github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index/indexwrapper"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/updates"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type waitCountingTxn struct {
	txnif.AsyncTxn
	waits atomic.Int32
}

func (txn *waitCountingTxn) GetTxnState(wait bool) txnif.TxnState {
	if wait {
		txn.waits.Add(1)
	}
	return txn.AsyncTxn.GetTxnState(false)
}

func TestValidatePersistedCommitTSVectors(t *testing.T) {
	mp := mpool.MustNewZero()

	valid := vector.NewVec(types.T_TS.ToType(), mp)
	valid.MustAppendValue(types.BuildTS(1, 0), false)
	got, err := validatePersistedCommitTSVectors(
		"valid",
		[]*vector.Vector{valid},
	)
	require.NoError(t, err)
	require.Same(t, valid, got)
	vector.ReleaseVector(got)
	require.Zero(t, mp.CurrNB())

	for _, test := range []struct {
		name    string
		vectors func() []*vector.Vector
	}{
		{
			name: "empty",
			vectors: func() []*vector.Vector {
				return nil
			},
		},
		{
			name: "nil vector",
			vectors: func() []*vector.Vector {
				return []*vector.Vector{nil}
			},
		},
		{
			name: "wrong type is released",
			vectors: func() []*vector.Vector {
				vec := vector.NewVec(types.T_int64.ToType(), mp)
				vec.MustAppendValue(int64(1), false)
				return []*vector.Vector{vec}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := validatePersistedCommitTSVectors(
				"bad",
				test.vectors(),
			)
			require.ErrorContains(t, err, "bad commits layout")
			require.Nil(t, got)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestUnwrittenAppendableNodeLifecycle(t *testing.T) {
	for _, tombstone := range []bool{false, true} {
		for _, tc := range []struct {
			name       string
			checkpoint bool
			dropped    bool
			size       uint32
			persisted  bool
		}{
			{name: "active"},
			{name: "dropped", dropped: true},
			{name: "checkpoint", checkpoint: true},
			{name: "legacy placeholder", checkpoint: true, size: 1000, persisted: true},
		} {
			t.Run(fmt.Sprintf("tombstone=%t/%s", tombstone, tc.name), func(t *testing.T) {
				c := catalog.MockCatalog(nil)
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				db, err := c.CreateDBEntry("db", "", "", nil)
				require.NoError(t, err)
				table, err := db.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
				require.NoError(t, err)
				oid := objectio.NewObjectid()
				stats := objectio.NewObjectStatsWithObjectID(&oid, true, false, false)
				require.NoError(t, objectio.SetObjectStatsSize(stats, tc.size))
				meta := catalog.MockObjectEntry(table, stats, tombstone, nil, types.BuildTS(1, 0))
				if tc.checkpoint {
					meta = catalog.MockCreatedObjectEntry2List(table, c, tombstone, types.BuildTS(1, 0))
					meta.ObjectStats = *stats
					require.True(t, meta.IsForcePNode())
				}
				if tc.dropped {
					meta.DeletedAt = types.BuildTS(2, 0)
					meta.DeleteNode = txnbase.NewTxnMVCCNodeWithTS(meta.DeletedAt)
					meta.ObjectState = catalog.ObjectState_Delete_ApplyCommit
				}
				obj := newAObject(meta, nil, tombstone)
				t.Cleanup(func() { obj.node.Load().Unref() })
				require.Equal(t, tc.persisted, obj.node.Load().IsPersisted())
				require.Equal(t, tc.dropped || tc.checkpoint, obj.IsAppendFrozen())
				before := obj.node.Load()
				require.NoError(t, obj.TryUpgrade())
				require.Same(t, before, obj.node.Load())
			})
		}
	}
}

func TestAppendableUpgradeAfterSnapshotPublication(t *testing.T) {
	c := catalog.MockCatalog(nil)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)
	oid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&oid, true, false, false)
	meta := catalog.MockObjectEntry(table, stats, false, nil, types.BuildTS(1, 0))
	obj := newAObject(meta, nil, false)
	t.Cleanup(func() { obj.node.Load().Unref() })
	old := obj.PinNode()
	defer old.Unref()
	require.NoError(t, obj.TryUpgrade())
	require.Same(t, old, obj.node.Load())
	// A physical snapshot changes the representation; pinned old readers
	// retain their memory node until they release it.
	published := meta.Clone()
	require.NoError(t, objectio.SetObjectStatsExtent(&published.ObjectStats, objectio.NewExtent(0, 1, 2, 3)))
	require.NoError(t, objectio.SetObjectStatsRowCnt(&published.ObjectStats, 1))
	require.NoError(t, objectio.SetObjectStatsBlkCnt(&published.ObjectStats, 1))
	obj.UpdateMeta(published)
	require.NoError(t, obj.TryUpgrade())
	require.True(t, obj.node.Load().IsPersisted())
	require.False(t, old.IsPersisted())
	require.Equal(t, int64(1), old.RefCount())
}

func TestCompactAbortRowsRemapsDeletes(t *testing.T) {
	bat := testutils.MockBatch([]types.Type{types.T_int32.ToType()}, 6, -1, nil)
	defer bat.Close()
	// Rows 0, 1, 3, and 4 are aborted append holes. Row 2 is a committed row
	// deleted by a tombstone; row 5 remains visible.
	bat.Deletes = mustNullsOK(nulls.Build(6, bitmapTestMP, 0, 1, 2, 3, 4))
	abortRows := mustNullsOK(nulls.Build(6, bitmapTestMP, 0, 1, 3, 4))

	require.NoError(t, compactInvisibleAppendRows(bat, abortRows, bitmapTestMP))

	require.Equal(t, 2, bat.Length())
	require.Equal(t, []uint64{0}, bat.Deletes.ToArray())
}

func TestGetActiveRow(t *testing.T) {
	ts1 := types.BuildTS(1, 0)
	schema := catalog.MockSchema(1, 0)
	c := catalog.MockCatalog(nil)
	defer c.Close()

	db, _ := c.CreateDBEntry("db", "", "", nil)
	table, _ := db.CreateTableEntry(schema, nil, nil)
	noid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&noid, true, false, false)
	obj, _ := table.CreateObject(nil, &objectio.CreateObjOpt{Stats: stats}, nil)
	mvcc := updates.NewAppendMVCCHandle(obj)
	// blk := &dataBlock{
	// 	mvcc: mvcc,
	// }
	b := &baseObject{
		RWMutex:    mvcc.RWMutex,
		appendMVCC: mvcc,
	}
	b.meta.Store(obj)
	mnode := &memoryNode{
		object: b,
	}
	blk := &aobject{baseObject: b}

	mnode.Ref()
	n := NewNode(mnode)
	blk.node.Store(n)

	// appendnode1 [0,1)
	an1, _ := mvcc.AddAppendNodeLocked(nil, 0, 1)
	an1.Start = ts1
	an1.Prepare = ts1
	an1.End = ts1

	// appendnode1 [1,2)
	an2, _ := mvcc.AddAppendNodeLocked(nil, 1, 2)
	an2.Start = ts1
	an2.Prepare = ts1
	an2.End = ts1

	// index uint8(1)-0,1
	vec := vector.NewVec(types.T_int8.ToType(), engine.DefaultAllocator)
	vec.MustAppendValue(int8(1), false)
	vec.MustAppendValue(int8(1), false)
	idx := indexwrapper.NewMutIndex(types.T_int8.ToType())
	err := idx.BatchUpsert(vec, 0)
	assert.NoError(t, err)
	blk.node.Load().MustMNode().pkIndex = idx

	// An append that has not reached its prepare-queue slot is not a valid PK
	// owner for point lookup or snapshot dedup.
	an2.Prepare = txnif.UncommitTS
	require.ErrorIs(t, mnode.checkConflictLocked(nil)(1), index.ErrNotFound)
}

func TestPrepareAppendSealsFullObjectAndPublishesCommitBound(t *testing.T) {
	schema := catalog.MockSchema(1, 0)
	schema.Extra.BlockMaxRows = 2
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(schema, nil, nil)
	require.NoError(t, err)
	noid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&noid, true, false, false)
	entry, err := table.CreateObject(nil, &objectio.CreateObjOpt{Stats: stats}, nil)
	require.NoError(t, err)
	obj := newAObject(entry, nil, false)
	appender := newAppender(obj)
	txn := &txnbase.Txn{
		TxnCtx: txnbase.NewTxnCtx(
			txnbase.NewTxnID(),
			types.BuildTS(1, 0),
			types.TS{},
		),
	}

	appender.LockFreeze()
	appendNode, created, rows, err := appender.PrepareAppend(context.Background(), false, 2, txn)
	appender.UnlockFreeze()
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, uint32(2), rows)
	require.True(t, obj.IsAppendFrozen())
	_, finalized := obj.GetAppendMaxCommitTS()
	require.False(t, finalized)

	txn.CommitTS = types.BuildTS(5, 0)
	require.NoError(t, appendNode.ApplyCommit(txn.ID))
	maxCommit, finalized := obj.GetAppendMaxCommitTS()
	require.True(t, finalized)
	require.Equal(t, types.BuildTS(5, 0), maxCommit)
	require.False(t, obj.CoarseCheckAllRowsCommittedBefore(types.BuildTS(5, 0)))
	require.True(t, obj.CoarseCheckAllRowsCommittedBefore(types.BuildTS(6, 0)))
}

func TestWaitAppendCommittingBeforeSkipsSameTxn(t *testing.T) {
	schema := catalog.MockSchema(1, 0)
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(schema, nil, nil)
	require.NoError(t, err)
	noid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&noid, true, false, false)
	obj, err := table.CreateObject(nil, &objectio.CreateObjOpt{Stats: stats}, nil)
	require.NoError(t, err)

	mvcc := updates.NewAppendMVCCHandle(obj)
	base := &baseObject{RWMutex: mvcc.RWMutex, appendMVCC: mvcc}
	base.meta.Store(obj)
	mnode := newMemoryNode(base, false)
	node := NewNode(mnode)
	node.Ref()
	base.node.Store(node)
	defer node.Unref()

	startTS := types.BuildTS(1, 0)
	prepareTS := types.BuildTS(2, 0)
	txn := &txnbase.Txn{
		TxnCtx: txnbase.NewTxnCtx(
			txnbase.NewTxnID(),
			startTS,
			types.TS{},
		),
	}
	txn.Lock()
	require.NoError(t, txn.ToPreparingLocked(prepareTS))
	txn.Unlock()
	appendNode, _ := mvcc.AddAppendNodeLocked(txn, 0, 1)
	require.NoError(t, appendNode.PrepareCommit())
	keys := vector.NewVec(types.T_int32.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(keys)
	keys.MustAppendValue(int32(7), false)
	require.NoError(t, mnode.pkIndex.BatchUpsert(keys, 0))
	keysZM := index.NewZM(types.T_int32, 0)
	require.NoError(t, index.BatchUpdateZM(keysZM, keys))

	// The transaction is still preparing. Without the same-txn guard this call
	// waits on its own DoneCond forever.
	base.WaitAppendCommittingBefore(types.MaxTs(), txn, keys, keysZM)
}

func TestWaitAppendCommittingBeforeOnlyWaitsSelectedKeys(t *testing.T) {
	schema := catalog.MockSchema(1, 0)
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(schema, nil, nil)
	require.NoError(t, err)
	noid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&noid, true, false, false)
	obj, err := table.CreateObject(nil, &objectio.CreateObjOpt{Stats: stats}, nil)
	require.NoError(t, err)

	mvcc := updates.NewAppendMVCCHandle(obj)
	base := &baseObject{RWMutex: mvcc.RWMutex, appendMVCC: mvcc}
	base.meta.Store(obj)
	mnode := newMemoryNode(base, false)
	node := NewNode(mnode)
	node.Ref()
	base.node.Store(node)
	defer node.Unref()

	newPreparingTxn := func(start, prepare types.TS) *waitCountingTxn {
		txn := &txnbase.Txn{
			TxnCtx: txnbase.NewTxnCtx(
				txnbase.NewTxnID(), start, types.TS{},
			),
		}
		txn.Lock()
		require.NoError(t, txn.ToPreparingLocked(prepare))
		txn.Unlock()
		return &waitCountingTxn{AsyncTxn: txn}
	}
	txn1 := newPreparingTxn(types.BuildTS(1, 0), types.BuildTS(3, 0))
	txn2 := newPreparingTxn(types.BuildTS(2, 0), types.BuildTS(4, 0))
	an1, _ := mvcc.AddAppendNodeLocked(txn1, 0, 1)
	an2, _ := mvcc.AddAppendNodeLocked(txn2, 1, 2)
	require.NoError(t, an1.PrepareCommit())
	require.NoError(t, an2.PrepareCommit())

	indexed := vector.NewVec(types.T_int32.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(indexed)
	indexed.MustAppendValue(int32(10), false)
	indexed.MustAppendValue(int32(20), false)
	require.NoError(t, mnode.pkIndex.BatchUpsert(indexed, 0))

	selected := vector.NewVec(types.T_int32.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(selected)
	selected.MustAppendValue(int32(10), false)
	selected.MustAppendValue(nil, true)
	selectedZM := index.NewZM(types.T_int32, 0)
	require.NoError(t, index.BatchUpdateZM(selectedZM, selected))

	require.True(t, base.WaitAppendCommittingBefore(
		types.MaxTs(), nil, selected, selectedZM,
	))
	require.Equal(t, int32(1), txn1.waits.Load())
	require.Equal(t, int32(0), txn2.waits.Load())
}

func TestApplyAppendLockedPadsMissingColumnsForUpgradedSchema(t *testing.T) {

	oldSchema := catalog.MockSchema(2, 0)
	newSchema := oldSchema.Clone()
	require.NoError(t, newSchema.ApplyAlterTable(
		api.NewAddColumnReq(0, 0, "added_flag", types.NewProtoType(types.T_int8), 2),
	))

	c := catalog.MockCatalog(nil)
	defer c.Close()

	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(oldSchema, nil, nil)
	require.NoError(t, err)
	noid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&noid, true, false, false)
	obj, err := table.CreateObject(nil, &objectio.CreateObjOpt{Stats: stats}, nil)
	require.NoError(t, err)

	mvcc := updates.NewAppendMVCCHandle(obj)
	b := &baseObject{
		RWMutex:    mvcc.RWMutex,
		appendMVCC: mvcc,
	}
	b.meta.Store(obj)

	mnode := &memoryNode{
		object:      b,
		writeSchema: newSchema,
	}

	bat := batch.NewBatchWithDeletesTypes(oldSchema.AllTypes(), engine.DefaultAllocator)
	defer bat.Close()
	for row := range 129 {
		for col, vec := range bat.Vecs {
			if col == 0 {
				vec.MustAppendValue(int32(row), false)
			} else {
				vec.MustAppendValue(nil, true)
			}
		}
	}

	from, err := mnode.ApplyAppendLocked(bat, oldSchema)
	require.NoError(t, err)
	require.Equal(t, 0, from)

	for _, vec := range mnode.data.Vecs {
		require.Equal(t, bat.Length(), vec.Length())
	}
	addedVec := mnode.data.Vecs[newSchema.GetColIdx("added_flag")]
	require.Equal(t, bat.Length(), addedVec.Length())
	for row := range bat.Length() {
		require.True(t, addedVec.IsNull(uint64(row)))
		require.Equal(t, int32(row), mnode.data.Vecs[0].GetValue(row))
	}

	pool := vector.NewVectorPool("upgrade-compat", 4, vector.WithMPool(engine.DefaultAllocator))
	require.NotPanics(t, func() {
		win := mnode.data.CloneWindowWithPool(0, bat.Length(), pool)
		win.Close()
	})
}

func TestMemoryNodeRollbackHoleVisibilityAndWriteLayout(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	originalVersion, hadVersion := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion11)
	defer func() {
		if hadVersion {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, originalVersion)
		}
	}()
	schema := catalog.MockSchema(1, 0)
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, _ := c.CreateDBEntry("db", "", "", nil)
	table, _ := db.CreateTableEntry(schema, nil, nil)
	noid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&noid, true, false, false)
	obj, _ := table.CreateObject(nil, &objectio.CreateObjOpt{Stats: stats}, nil)

	mvcc := updates.NewAppendMVCCHandle(obj)
	base := &baseObject{
		RWMutex:    mvcc.RWMutex,
		appendMVCC: mvcc,
		rt:         dbutils.NewRuntime(),
	}
	base.meta.Store(obj)
	mnode := &memoryNode{object: base, writeSchema: schema}

	input := batch.NewBatchWithDeletesTypes(schema.AllTypes(), engine.DefaultAllocator)
	defer input.Close()
	for row := range 4 {
		for col, vec := range input.Vecs {
			if col == 0 {
				vec.MustAppendValue(int32(10+row), false)
			} else {
				vec.MustAppendValue(nil, true)
			}
		}
	}
	_, err := mnode.ApplyAppendLocked(input, nil)
	require.NoError(t, err)
	defer mnode.data.Close()

	for row := uint32(0); row < 4; row++ {
		// A physical payload slot can be absent from the append history.
		if row == 2 {
			continue
		}
		appendNode, _ := mvcc.AddAppendNodeLocked(nil, row, row+1)
		ts := types.BuildTS(int64(row+1), 0)
		appendNode.Start, appendNode.Prepare, appendNode.End = ts, ts, ts
		if row == 1 {
			appendNode.Aborted = true
		}
	}

	ctx := context.Background()
	end := types.BuildTS(4, 0)
	denseBatches := make(map[uint32]*batch.BatchWithDeletes)
	require.NoError(t, mnode.getDataWindowOnWriteSchema(ctx, denseBatches, types.TS{}, end, engine.DefaultAllocator))
	dense := denseBatches[schema.Version]
	require.NotNil(t, dense)
	defer dense.Close()
	require.Equal(t, 3, dense.Length(), "range readers only receive records with an append node")
	require.Equal(t, int32(13), dense.Vecs[0].GetValue(2))

	flushBatches := make(map[uint32]*batch.BatchWithDeletes)
	err = mnode.getDataWindowOnWriteSchema(
		WithPreservePhysicalRows(ctx),
		flushBatches,
		types.TS{},
		end,
		engine.DefaultAllocator,
	)
	require.NoError(t, err)
	flushBatch := flushBatches[schema.Version]
	require.NotNil(t, flushBatch)
	defer flushBatch.Close()
	require.Len(t, flushBatch.Vecs, len(schema.ColDefs)+2, "the columns, commit timestamps and abort flags")
	aborts := vector.MustFixedColWithTypeCheck[bool](
		flushBatch.Vecs[len(schema.ColDefs)+1],
	)
	require.Equal(t, []bool{false, true, true, false}, aborts)
	require.Equal(t, int32(13), flushBatch.Vecs[0].GetValue(3), "snapshot offsets must match the original object")

	// During a rolling upgrade, the TN keeps the legacy layout and marks abort
	// holes uncommitted so old readers hide them without shifting RowID offsets.
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion10)
	legacyBatches := make(map[uint32]*batch.BatchWithDeletes)
	err = mnode.getDataWindowOnWriteSchema(
		WithPreservePhysicalRows(ctx),
		legacyBatches,
		types.TS{},
		end,
		engine.DefaultAllocator,
	)
	require.NoError(t, err)
	legacyBatch := legacyBatches[schema.Version]
	require.NotNil(t, legacyBatch)
	defer legacyBatch.Close()
	require.Len(t, legacyBatch.Vecs, len(schema.ColDefs)+1, "no abort flags")
	require.Equal(t, 4, legacyBatch.Length())
	legacyCommitTS := vector.MustFixedColWithTypeCheck[types.TS](
		legacyBatch.Vecs[len(schema.ColDefs)],
	)
	require.Equal(t, types.BuildTS(1, 0), legacyCommitTS[0])
	require.Equal(t, txnif.UncommitTS, legacyCommitTS[1])
	require.Equal(t, txnif.UncommitTS, legacyCommitTS[2])
	require.True(t, legacyBatch.Vecs[0].IsNull(2))
	require.Equal(t, types.BuildTS(4, 0), legacyCommitTS[3])
	require.Equal(t, int32(13), legacyBatch.Vecs[0].GetValue(3))

	var output *batch.BatchWithDeletes
	err = mnode.Scan(
		context.Background(),
		&output,
		updates.MockTxnWithStartTS(end),
		schema,
		0,
		[]int{0},
		engine.DefaultAllocator,
	)
	require.NoError(t, err)
	require.NotNil(t, output)
	defer output.Close()
	require.Equal(t, 4, output.Length())
	require.True(t, output.IsDeleted(1))
	require.False(t, output.IsDeleted(0))
	require.True(t, output.IsDeleted(2))
	require.False(t, output.IsDeleted(3))
}

func TestAppendableDuplicatedRowsTimestampWindow(t *testing.T) {
	for _, tombstone := range []bool{false, true} {
		name := "data"
		if tombstone {
			name = "tombstone"
		}
		t.Run(name, func(t *testing.T) {
			schema := catalog.MockSchema(1, 0)
			table := catalog.MockStaloneTableEntry(1, schema)
			oid := objectio.NewObjectid()
			stats := objectio.NewObjectStatsWithObjectID(&oid, true, false, false)
			meta := catalog.MockObjectEntry(table, stats, tombstone, nil, types.BuildTS(1, 0))
			mvcc := updates.NewAppendMVCCHandle(meta)
			base := &baseObject{RWMutex: mvcc.RWMutex, appendMVCC: mvcc}
			base.meta.Store(meta)
			node := &memoryNode{object: base, pkIndex: indexwrapper.NewMutIndex(types.T_int8.ToType())}
			node.OnZeroCB = node.close
			node.Ref()
			defer node.Unref()
			obj := &aobject{baseObject: base}
			obj.node.Store(NewNode(node))
			for _, appendRange := range []struct {
				start, end uint32
				ts         int64
			}{{0, 1, 10}, {1, 3, 20}, {3, 4, 30}} {
				txn := updates.MockTxnWithStartTS(types.BuildTS(appendRange.ts-1, 0))
				txn.PrepareTS = types.BuildTS(appendRange.ts, 0)
				txn.CommitTS = txn.PrepareTS
				an, _ := mvcc.AddAppendNodeLocked(txn, appendRange.start, appendRange.end)
				require.NoError(t, an.PrepareCommit())
				require.NoError(t, an.ApplyCommit(txn.ID))
			}
			keys := vector.NewVec(types.T_int8.ToType(), engine.DefaultAllocator)
			defer vector.ReleaseVector(keys)
			for i := int8(0); i < 4; i++ {
				keys.MustAppendValue(i, false)
			}
			require.NoError(t, node.pkIndex.BatchUpsert(keys, 0))
			txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(100, 0))
			for _, tc := range []struct {
				name     string
				from, to types.TS
				want     []bool
			}{
				{"multirow equality", types.BuildTS(20, 0), types.BuildTS(20, 0), []bool{false, true, true, false}},
				{"between appends", types.BuildTS(11, 0), types.BuildTS(19, 0), []bool{false, false, false, false}},
				{"after lower equality", types.BuildTS(20, 1), types.BuildTS(30, 0), []bool{false, false, false, true}},
				{"empty lower", types.TS{}, types.BuildTS(10, 0), []bool{true, false, false, false}},
				{"all appends", types.TS{}, types.MaxTs(), []bool{true, true, true, true}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rows := vector.NewVec(types.T_Rowid.ToType(), engine.DefaultAllocator)
					defer vector.ReleaseVector(rows)
					for i := 0; i < 4; i++ {
						rows.MustAppendValue(nil, true)
					}
					require.NoError(t, obj.GetDuplicatedRows(context.Background(), txn, keys, nil, tc.from, tc.to, rows, engine.DefaultAllocator))
					for i, visible := range tc.want {
						require.Equal(t, !visible, rows.IsNull(uint64(i)), "row %d", i)
						if visible {
							rowID := rows.GetValue(i).(types.Rowid)
							require.Equal(t, uint32(i), rowID.GetRowOffset())
						}
					}
				})
			}
		})
	}
}

func TestAppendableDuplicatedRowsChecksMatchingRows(t *testing.T) {
	schema := catalog.MockSchema(1, 0)
	table := catalog.MockStaloneTableEntry(1, schema)
	oid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&oid, true, false, false)
	meta := catalog.MockObjectEntry(table, stats, false, nil, types.BuildTS(1, 0))
	mvcc := updates.NewAppendMVCCHandle(meta)
	base := &baseObject{RWMutex: mvcc.RWMutex, appendMVCC: mvcc}
	base.meta.Store(meta)
	node := &memoryNode{object: base, pkIndex: indexwrapper.NewMutIndex(types.T_int8.ToType())}
	node.OnZeroCB = node.close
	node.Ref()
	defer node.Unref()
	obj := &aobject{baseObject: base}
	obj.node.Store(NewNode(node))

	// Prepare order differs from physical row order. The last two ART rows
	// represent an unprepared append and an aborted append.
	for row, prepareTS := range []int64{30, 10, 20, 0, -1} {
		txn := updates.MockTxnWithStartTS(types.BuildTS(1, 0))
		an, _ := mvcc.AddAppendNodeLocked(txn, uint32(row), uint32(row+1))
		switch {
		case prepareTS > 0:
			txn.PrepareTS = types.BuildTS(prepareTS, 0)
			txn.CommitTS = txn.PrepareTS
			require.NoError(t, an.PrepareCommit())
			require.NoError(t, an.ApplyCommit(txn.ID))
		case prepareTS < 0:
			an.Aborted = true
		}
	}
	indexed := vector.NewVec(types.T_int8.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(indexed)
	for range 5 {
		indexed.MustAppendValue(int8(7), false)
	}
	require.NoError(t, node.pkIndex.BatchUpsert(indexed, 0))
	query := vector.NewVec(types.T_int8.ToType(), engine.DefaultAllocator)
	defer vector.ReleaseVector(query)
	query.MustAppendValue(int8(7), false)
	reader := txnbase.MockTxnReaderWithStartTS(types.BuildTS(100, 0))

	for _, tc := range []struct {
		name     string
		from, to types.TS
		wantRow  int
	}{
		{"newest physical row in window", types.BuildTS(10, 0), types.BuildTS(20, 0), 2},
		{"older row with later prepare", types.BuildTS(30, 0), types.BuildTS(30, 0), 0},
		{"all prepared rows", types.TS{}, types.MaxTs(), 2},
		{"empty window", types.BuildTS(11, 0), types.BuildTS(19, 0), -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := vector.NewVec(types.T_Rowid.ToType(), engine.DefaultAllocator)
			defer vector.ReleaseVector(rows)
			rows.MustAppendValue(nil, true)
			require.NoError(t, obj.GetDuplicatedRows(context.Background(), reader, query, nil, tc.from, tc.to, rows, engine.DefaultAllocator))
			require.Equal(t, tc.wantRow < 0, rows.IsNull(0))
			if tc.wantRow >= 0 {
				rowID := rows.GetValue(0).(types.Rowid)
				require.Equal(t, uint32(tc.wantRow), rowID.GetRowOffset())
			}
		})
	}
}

func TestApplyAppendAtLockedOutOfOrder(t *testing.T) {
	for _, tc := range []struct {
		name   string
		typ    types.Type
		values []any
	}{
		{"fixed", types.T_int32.ToType(), []any{int32(1), int32(2), int32(3)}},
		{"varlen", types.T_varchar.ToType(), []any{[]byte(""), nil, []byte(strings.Repeat("later payload ", 20))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := catalog.MockSchema(2, 0)
			schema.ColDefs[0].Type = tc.typ
			mnode := &memoryNode{writeSchema: schema}
			makeBatch := func(value any) *batch.BatchWithDeletes {
				bat := batch.NewBatchWithDeletesTypes(schema.AllTypes(), engine.DefaultAllocator)
				t.Cleanup(bat.Close)
				for i, vec := range bat.Vecs {
					if i == 0 {
						vec.MustAppendValue(value, value == nil)
					} else {
						vec.MustAppendValue(nil, true)
					}
				}
				return bat
			}
			// A replay may install payload before a reservation materializes.
			require.NoError(t, mnode.ApplyAppendAtLocked(makeBatch(tc.values[2]), 2, nil, nil))
			defer mnode.data.Close()
			// A delayed earlier owner must not shrink or clear the later payload.
			require.NoError(t, mnode.ReserveRowsLocked(1))
			require.Equal(t, tc.values[2], mnode.data.Vecs[0].GetValue(2))
			require.NoError(t, mnode.ReserveRowsLocked(4))   // Scalar growth remains unchanged.
			require.NoError(t, mnode.ReserveRowsLocked(129)) // Bulk NULLs cross bitmap word boundaries.
			require.NoError(t, mnode.ReserveRowsLocked(129)) // Repeated materialization is a no-op.
			for _, vec := range mnode.data.Vecs {
				require.Equal(t, 129, vec.Length())
				for row := 3; row < 129; row++ {
					require.True(t, vec.IsNull(uint64(row)), "aborted trailing range retains a physical hole at %d", row)
				}
			}
			for row := 0; row < 2; row++ {
				require.NoError(t, mnode.ApplyAppendAtLocked(makeBatch(tc.values[row]), uint32(row), nil, nil))
			}
			vec := mnode.data.Vecs[0]
			for row, value := range tc.values {
				if value == nil {
					require.True(t, vec.IsNull(uint64(row)))
				} else {
					require.False(t, vec.IsNull(uint64(row)))
					require.Equal(t, value, vec.GetValue(row))
				}
			}
			// Transfer reapply replaces the same destination without moving rows.
			replacement := makeBatch(tc.values[2])
			for range 2 {
				require.NoError(t, mnode.ApplyAppendAtLocked(replacement, 0, nil, nil))
				require.Equal(t, tc.values[2], vec.GetValue(0))
				require.Equal(t, tc.values[2], vec.GetValue(2))
				require.Equal(t, 129, vec.Length())
			}
		})
	}
}

// A restart appends the rows of each transaction of the log. It must not copy a
// column whenever its bitmap of NULLs needs another word.
func TestApplySmallAppendsRarelyCopiesColumns(t *testing.T) {
	schema := catalog.MockSchema(2, 0)
	schema.ColDefs[1].Type = types.T_varchar.ToType()
	mnode := &memoryNode{writeSchema: schema}
	value := []byte(strings.Repeat("value", 10))
	bat := batch.NewBatchWithDeletesTypes(schema.AllTypes(), engine.DefaultAllocator)
	defer bat.Close()
	bat.Vecs[0].MustAppendValue(int32(1), false)
	bat.Vecs[1].MustAppendValue(value, false)
	for _, vec := range bat.Vecs[2:] {
		vec.MustAppendValue(nil, true)
	}

	const rows = 8192
	copies := make([]int, 2)
	first := make([]*byte, 2)
	for row := range rows {
		require.NoError(t, mnode.ApplyAppendAtLocked(bat, uint32(row), nil, nil))
		for i, vec := range mnode.data.Vecs[:2] {
			if data := &vec.GetData()[0]; data != first[i] {
				first[i] = data
				copies[i]++
			}
		}
	}
	defer mnode.data.Close()
	for i, vec := range mnode.data.Vecs[:2] {
		require.Equal(t, rows, vec.Length())
		require.False(t, vec.GetNulls().Any())
		require.Less(t, copies[i], 40, "column %d", i)
	}
	require.Equal(t, value, mnode.data.Vecs[1].GetBytesAt(rows-1))
}

func TestFrozenAppenderRejectionDoesNotWaitForSealing(t *testing.T) {
	schema := catalog.MockSchema(1, 0)
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(schema, nil, nil)
	require.NoError(t, err)
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
	entry, err := table.CreateObject(nil, &objectio.CreateObjOpt{Stats: stats}, nil)
	require.NoError(t, err)
	obj := newAObject(entry, nil, false)
	defer obj.node.Load().Unref()
	h := newHandle(newTable(table, nil), obj, false)
	obj.FreezeAppend() // Legacy flag-only freezing leaves the bound unknown.
	obj.appendMVCC.LockForAppend()
	locked := true
	release := func() {
		if locked {
			locked = false
			obj.appendMVCC.UnlockForAppend()
		}
	}
	done := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _, err := h.GetAppender(); done <- err }()
	defer func() { release(); wg.Wait() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case err := <-done:
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrAppendableObjectNotFound), "%v", err)
	case <-ctx.Done():
		t.Fatal("candidate rejection waited for the object's writer")
	}
	_, finalized := obj.GetAppendMaxCommitTS()
	require.False(t, finalized, "unknown history remains conservative before lifecycle sealing")
	release()
	obj.SealAppend()
	_, finalized = obj.GetAppendMaxCommitTS()
	require.True(t, finalized)
}

func TestSealAppendDoesNotHoldFreezeLockWhileMVCCWaits(t *testing.T) {
	schema := catalog.MockSchema(1, 0)
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(schema, nil, nil)
	require.NoError(t, err)
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
	entry, err := table.CreateObject(nil, &objectio.CreateObjOpt{Stats: stats}, nil)
	require.NoError(t, err)
	obj := newAObject(entry, nil, false)
	defer obj.node.Load().Unref()

	// Prevent MVCC sealing from proceeding. Admission and sealing share this
	// lock, so frozen must not publish before the outstanding writer finishes.
	obj.appendMVCC.LockForCommit()
	released := false
	release := func() {
		if !released {
			released = true
			obj.appendMVCC.UnlockForCommit()
		}
	}
	sealed := make(chan struct{})
	started := make(chan struct{})
	var admitted chan struct{}
	defer func() {
		release()
		select {
		case <-sealed:
		case <-time.After(5 * time.Second):
			t.Error("sealing goroutine did not exit")
		}
		if admitted != nil {
			select {
			case <-admitted:
			case <-time.After(5 * time.Second):
				t.Error("freezelock probe did not exit")
			}
		}
	}()
	go func() {
		close(started)
		obj.SealAppend()
		close(sealed)
	}()
	<-started
	admitted = make(chan struct{})
	go func() {
		obj.freezelock.Lock()
		obj.freezelock.Unlock()
		close(admitted)
	}()
	select {
	case <-admitted:
	case <-time.After(5 * time.Second):
		t.Fatal("freezelock blocked while MVCC sealing waited")
	}
	require.False(t, obj.frozen.Load(), "seal must not publish before the MVCC writer exits")
	release()
	select {
	case <-sealed:
	case <-time.After(5 * time.Second):
		t.Fatal("sealing did not finish after the MVCC writer released")
	}
	_, finalized := obj.GetAppendMaxCommitTS()
	require.True(t, finalized)
	require.True(t, obj.frozen.Load())
}

func BenchmarkReserveRows(b *testing.B) {
	for _, rows := range []uint32{1, 2, 8, 64, 1024, 8192} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			schema := catalog.MockSchema(2, 0)
			b.ReportAllocs()
			for b.Loop() {
				node := &memoryNode{writeSchema: schema}
				if err := node.ReserveRowsLocked(rows); err != nil {
					b.Fatal(err)
				}
				node.data.Close()
			}
		})
	}
}

func TestReplayAppendPayloadPreservesLegacyLogicalID(t *testing.T) {
	for _, tableID := range []uint64{pkgcatalog.MO_TABLES_ID, 1001} {
		t.Run(fmt.Sprintf("table=%d", tableID), func(t *testing.T) {
			table := catalog.MockStaloneTableEntry(tableID, catalog.SystemTableSchema.Clone())
			oid := objectio.NewObjectid()
			stats := objectio.NewObjectStatsWithObjectID(&oid, true, false, false)
			meta := catalog.MockObjectEntry(table, stats, false, nil, types.BuildTS(1, 0))
			obj := newAObject(meta, nil, false)
			t.Cleanup(func() { obj.node.Load().Unref() })
			schema := table.GetLastestSchema(false)
			makeWAL := func(id uint64, logical any, includeLogical bool) (*batch.BatchWithDeletes, []string) {
				var attrs []string
				bat := batch.NewBatchWithDeletes(len(schema.ColDefs))
				t.Cleanup(bat.Close)
				for _, col := range schema.ColDefs {
					if col.Name == pkgcatalog.SystemRelAttr_LogicalID && !includeLogical && tableID == pkgcatalog.MO_TABLES_ID {
						continue
					}
					var value any
					switch col.Name {
					case pkgcatalog.SystemRelAttr_ID:
						value = id
					case pkgcatalog.SystemRelAttr_LogicalID:
						value = logical
					}
					vec := vector.NewVec(col.Type, engine.DefaultAllocator)
					require.NoError(t, vector.AppendAny(vec, value, value == nil, vec.MPool()))
					bat.AddVector(vec)
					attrs = append(attrs, col.Name)
				}
				return bat, attrs
			}
			makeBatch := func(id uint64, logical any, includeLogical bool) *batch.BatchWithDeletes {
				bat, attrs := makeWAL(id, logical, includeLogical)
				ordered, err := schemaOrder(bat, attrs, schema)
				require.NoError(t, err)
				return ordered
			}
			replay := func(offset uint32, id uint64, logical any, includeLogical bool) error {
				bat, attrs := makeWAL(id, logical, includeLogical)
				return obj.OnReplayAppendPayload(bat, attrs, offset, schema)
			}
			n := obj.PinNode()
			defer n.Unref()
			// The existing append path is the compatibility control.
			_, err := n.MustMNode().ApplyAppendLocked(makeBatch(11, nil, false), nil)
			require.NoError(t, err)
			logical := n.MustMNode().data.Vecs[schema.GetColIdx(pkgcatalog.SystemRelAttr_LogicalID)]
			if tableID == pkgcatalog.MO_TABLES_ID {
				require.Equal(t, uint64(11), logical.GetValue(0))
			} else {
				require.True(t, logical.IsNull(0))
			}
			// A later modern payload must survive an earlier legacy replay.
			require.NoError(t, replay(4, 9, uint64(90), true))
			require.NoError(t, replay(2, 7, nil, false))
			require.Equal(t, uint64(90), logical.GetValue(4))
			if tableID == pkgcatalog.MO_TABLES_ID {
				require.False(t, logical.IsNull(2), "legacy system-table replay must derive logical ID from rel_id")
				require.Equal(t, uint64(7), logical.GetValue(2))
			} else {
				require.True(t, logical.IsNull(2), "user columns with catalog names do not enable compatibility rewriting")
			}
			for _, row := range []int{1, 3} {
				require.True(t, logical.IsNull(uint64(row)), "unwritten physical holes stay NULL")
			}
			appender := newAppender(obj)
			require.NoError(t, appender.ApplyAppendAt(makeBatch(8, nil, false), 2, nil))
			if tableID == pkgcatalog.MO_TABLES_ID {
				require.Equal(t, uint64(8), logical.GetValue(2))
			}
			// An explicit NULL is supplied data, not an absent legacy column.
			require.NoError(t, appender.ApplyAppendAt(makeBatch(10, nil, true), 2, nil))
			require.True(t, logical.IsNull(2))
			require.Equal(t, uint64(90), logical.GetValue(4))
			require.Equal(t, 5, logical.Length())
		})
	}
}

func TestSchemaOrder(t *testing.T) {
	schema := catalog.MockSchema(3, 0)
	names := schema.Attrs()
	mp := engine.DefaultAllocator
	bat := batch.NewBatchWithDeletes(2)
	defer bat.Close()
	for i := range 2 {
		vec := vector.NewVec(types.T_int32.ToType(), mp)
		vec.MustAppendValue(int32(i), false)
		bat.AddVector(vec)
	}

	// the columns of a WAL record in another order, one of them missing
	ordered, err := schemaOrder(bat, []string{names[2], names[1]}, schema)
	require.NoError(t, err)
	require.Len(t, ordered.Vecs, len(schema.ColDefs))
	require.Same(t, bat.Vecs[0], ordered.Vecs[2])
	require.Same(t, bat.Vecs[1], ordered.Vecs[1])
	require.False(t, hasColumn(ordered, 0))
	require.True(t, hasColumn(ordered, 1))
	require.False(t, hasColumn(ordered, 100))
	require.Equal(t, 1, ordered.Length())

	_, err = schemaOrder(bat, []string{names[0], "gone"}, schema)
	require.ErrorContains(t, err, "gone")
	_, err = schemaOrder(bat, names[:1], schema)
	require.Error(t, err)
}
