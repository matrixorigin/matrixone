// Copyright 2023 Matrix Origin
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

package disttae

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTxnTableForTest() *txnTable {
	engine := &Engine{
		packerPool: fileservice.NewPool(
			128,
			func() *types.Packer {
				return types.NewPacker()
			},
			func(packer *types.Packer) {
				packer.Reset()
			},
			func(packer *types.Packer) {
				packer.Close()
			},
		),
	}
	engine.catalog.Store(cache.NewCatalog())
	var tnStore DNStore
	txn := &Transaction{
		engine:   engine,
		tnStores: []DNStore{tnStore},
	}
	rt := runtime.DefaultRuntime()
	s, err := rpc.NewSender(rpc.Config{}, rt)
	if err != nil {
		panic(err)
	}
	c := client.NewTxnClient("", s)
	c.Resume()
	op, _ := c.New(context.Background(), timestamp.Timestamp{})
	op.AddWorkspace(txn)

	db := &txnDatabase{
		op: op,
	}
	table := &txnTable{
		db:         db,
		primaryIdx: 0,
		eng:        engine,
	}
	return table
}

func TestPhysicalCopyColumnOrigins(t *testing.T) {
	columns := []catalog.Column{
		{Name: "new", Seqnum: 0},
		{Name: "last", Seqnum: 3},
		{Name: "FIRST", Seqnum: 1},
		{Name: "hidden", Seqnum: 2, IsHidden: 1},
	}
	origins := map[string]api.CopyColumnIdentity{
		"first":  {PhysicalID: 10, Sequence: 3, BirthAfter: 99},
		"last":   {PhysicalID: 10, Sequence: 4, UnknownAncestor: true, TruncateOrigin: api.TruncateColumnIdentity{PhysicalID: 5, SchemaVersion: 2, Name: "original"}},
		"hidden": {PhysicalID: 10, Sequence: 5},
	}
	ctx := api.WithCopyColumnOrigins(t.Context(), "db", "copy", 10, 123, origins)
	for _, tc := range []struct {
		database, table string
		logicalID       uint64
	}{{"other", "copy", 10}, {"db", "index", 10}, {"db", "copy", 9}} {
		proof, ts := api.CopyColumnOriginsForTable(ctx, tc.database, tc.table, tc.logicalID)
		require.Nil(t, proof)
		require.Zero(t, ts)
	}
	require.Nil(t, physicalCopyColumnOrigins(20, columns, nil, 123))
	require.Equal(t, &api.CopyColumnOrigins{PhysicalId: 20, BirthAfter: 123}, physicalCopyColumnOrigins(20, columns, map[string]api.CopyColumnIdentity{}, 123))
	proof, ts := api.CopyColumnOriginsForTable(ctx, "db", "copy", 10)
	require.Equal(t, &api.CopyColumnOrigins{PhysicalId: 20, BirthAfter: 123, Columns: []*api.CopyColumnOrigin{
		{Sequence: 1, OriginalPhysicalId: 10, OriginalSequence: 3, OriginalBirthAfter: 99},
		{Sequence: 3, OriginalPhysicalId: 10, OriginalSequence: 4, UnknownAncestor: true,
			TruncateOriginTableId: 5, TruncateOriginSchemaVersion: 2, TruncateOriginColumn: "original"},
	}}, physicalCopyColumnOrigins(20, columns, proof, ts))
}

func TestTxnTableGetTableDefKeepsTemporarySessionStateContextual(t *testing.T) {
	table := &txnTable{
		db:      &txnDatabase{},
		relKind: catalog.SystemTemporaryTable,
	}
	tableDef := table.GetTableDef(context.Background())
	require.NotNil(t, tableDef)
	require.Equal(t, catalog.SystemTemporaryTable, tableDef.TableType)
	require.False(t, tableDef.IsTemporary)
}

func makeBatchForTest(
	mp *mpool.MPool,
	ints ...int64,
) *batch.Batch {
	bat := batch.New([]string{"a"})
	vec := vector.NewVec(types.T_int64.ToType())
	for _, n := range ints {
		vector.AppendFixed(vec, n, false, mp)
	}
	bat.SetVector(0, vec)
	bat.SetRowCount(len(ints))
	return bat
}

func TestTableIdentityForLegacyCatalogRow(t *testing.T) {
	tbl := &txnTable{tableId: 42, owner: 7}
	id := tbl.GetTableIdentity()
	require.Equal(t, uint64(42), id.LogicalID)
	require.Equal(t, uint32(7), id.OwnerRoleID)
	require.Zero(t, id.RestoreSourceLogicalID)

	// ALTER COPY and TRUNCATE inherit this identity into the new physical
	// table. The retained original ID differs from the allocated logical ID.
	tbl.logicalId = 35
	tbl.extraInfo = &api.SchemaExtra{RestoreSourceLogicalId: 18}
	id = tbl.GetTableIdentity()
	require.Equal(t, uint64(35), id.LogicalID)
	require.Equal(t, uint64(18), id.RestoreSourceLogicalID)
}

func TestRenameAsReplacementRejectsUnrelatedSource(t *testing.T) {
	eng := &Engine{}
	op, txn := newResetTxnForTest(t, eng)
	other, _ := newResetTxnForTest(t, eng)
	replacement := &txnTable{accountId: 5, db: &txnDatabase{op: op, databaseId: 8}}
	for _, source := range []*txnTable{
		{accountId: 7, db: replacement.db},
		{accountId: 5, db: &txnDatabase{op: op, databaseId: 9}},
		{accountId: 5, db: &txnDatabase{op: other, databaseId: 8}},
	} {
		err := replacement.RenameAsReplacement(t.Context(), source)
		require.ErrorContains(t, err, "same database and transaction")
	}
	require.Empty(t, txn.writes)
}

func newResetTxnForTest(t *testing.T, eng *Engine) (client.TxnOperator, *Transaction) {
	t.Helper()

	op, closeFn := client.NewTestTxnOperator(context.Background())
	t.Cleanup(closeFn)
	proc := testutil.NewProc(t)
	t.Cleanup(proc.Free)
	txn := &Transaction{
		op:          op,
		proc:        proc,
		engine:      eng,
		tableCache:  new(sync.Map),
		tableOps:    newTableOps(),
		databaseOps: newDbOps(),
	}
	op.AddWorkspace(txn)
	return op, txn
}

func insertCatalogTableForResetTest(
	t *testing.T,
	eng *Engine,
	txn *Transaction,
	accountID uint32,
	databaseID, tableID uint64,
	databaseName, tableName string,
) {
	t.Helper()

	packer := types.NewPacker()
	defer packer.Close()
	bat, err := catalog.GenCreateTableTuple(catalog.Table{
		AccountId:    accountID,
		DatabaseId:   databaseID,
		DatabaseName: databaseName,
		TableId:      tableID,
		TableName:    tableName,
	}, txn.proc.Mp(), packer)
	require.NoError(t, err)
	defer bat.Clean(txn.proc.Mp())
	_, err = fillRandomRowidAndZeroTs(bat, txn.proc.Mp())
	require.NoError(t, err)
	eng.GetLatestCatalogCache().InsertTable(bat)
}

func TestReusableRelationHandleResetDoesNotMutateSharedTable(t *testing.T) {
	oldCanonical := newTxnTableForTest()
	oldCanonical.accountId = 0
	oldCanonical.tableId = 42
	oldCanonical.tableName = "t"
	oldCanonical.db.accountId = 0
	oldCanonical.db.databaseId = 10
	oldCanonical.db.databaseName = "db"

	shared := &txnTableDelegate{origin: oldCanonical}
	shared.isLocal = shared.isLocalFunc
	require.Error(t, shared.Reset(oldCanonical.db.op))

	handle1 := shared.NewRelationHandle().(*txnTableDelegate)
	handle2 := shared.NewRelationHandle().(*txnTableDelegate)
	require.NotSame(t, shared, handle1)
	require.Same(t, oldCanonical, handle1.origin)
	require.Error(t, handle1.Reset(nil))
	require.Error(t, oldCanonical.Reset(oldCanonical.db.op))

	newOp, newTxn := newResetTxnForTest(t, oldCanonical.eng.(*Engine))
	newProc := newTxn.proc

	newDB := &txnDatabase{
		accountId:    0,
		databaseId:   10,
		databaseName: "db",
		op:           newOp,
	}
	newCanonical := &txnTable{
		accountId: 0,
		tableId:   42,
		tableName: "t",
		db:        newDB,
		eng:       oldCanonical.eng,
		lastTS:    newOp.SnapshotTS(),
	}
	newCanonical.proc.Store(newProc)
	newShared := &txnTableDelegate{origin: newCanonical}
	newShared.isLocal = newShared.isLocalFunc
	newShared.parent = shared
	newShared.combined.is = true
	combinedPrimary := &txnTable{
		tableId:   84,
		tableName: "t_partition",
		db:        newDB,
		eng:       oldCanonical.eng,
	}
	combinedPrimary.proc.Store(newProc)
	newShared.combined.tbl = &combinedTxnTable{primary: combinedPrimary}
	newTxn.tableCache.Store(genTableKey(0, "t", 10, "db"), newShared)
	require.ErrorContains(t, newShared.combined.tbl.Reset(newOp), "cannot reset a shared combined relation")

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, handle := range []*txnTableDelegate{handle1, handle2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- handle.Reset(newOp)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	require.Same(t, oldCanonical, shared.origin)
	require.Same(t, newCanonical, handle1.origin)
	require.Same(t, newCanonical, handle2.origin)
	require.Same(t, newCanonical, newShared.origin)
	require.Same(t, shared, handle1.parent)
	require.True(t, handle1.combined.is)
	require.Same(t, newShared.combined.tbl, handle1.combined.tbl)
	require.Equal(t, uint64(84), handle1.GetTableID(context.Background()))
	require.Equal(t, "t_partition", handle1.GetTableName())

	var resetErr error
	allocs := testing.AllocsPerRun(100, func() {
		resetErr = handle1.Reset(newOp)
	})
	require.NoError(t, resetErr)
	require.Zero(t, allocs, "steady-state relation handle reset must not allocate")
}

func TestReusableRelationHandleResetFromCatalogCacheMiss(t *testing.T) {
	oldCanonical := newTxnTableForTest()
	oldCanonical.accountId = 7
	oldCanonical.tableId = 42
	oldCanonical.tableName = "t"
	oldCanonical.db.accountId = 7
	oldCanonical.db.databaseId = 10
	oldCanonical.db.databaseName = "db"
	handle := (&txnTableDelegate{origin: oldCanonical}).NewRelationHandle().(*txnTableDelegate)

	eng := oldCanonical.eng.(*Engine)
	newOp, newTxn := newResetTxnForTest(t, eng)
	key := genTableKey(7, "t", 10, "db")
	_, cached := newTxn.tableCache.Load(key)
	require.False(t, cached)
	require.Nil(t, newTxn.tableOps.existAndActive(key))
	insertCatalogTableForResetTest(t, eng, newTxn, 7, 10, 84, "db", "t")

	require.NoError(t, handle.Reset(newOp))
	require.NotSame(t, oldCanonical, handle.origin)
	require.Equal(t, uint64(84), handle.GetTableID(context.Background()))
	require.Same(t, newOp, handle.origin.db.op)
	require.Same(t, newTxn.proc, handle.origin.proc.Load())
	require.Same(t, newTxn, handle.origin.db.getTxn())

	value, cached := newTxn.tableCache.Load(key)
	require.True(t, cached)
	require.Same(t, handle.origin, value.(*txnTableDelegate).origin)
}

func TestReusableRelationHandleResetFromCatalogMissingTable(t *testing.T) {
	oldCanonical := newTxnTableForTest()
	oldCanonical.accountId = 7
	oldCanonical.tableId = 42
	oldCanonical.tableName = "t"
	oldCanonical.db.accountId = 7
	oldCanonical.db.databaseId = 10
	oldCanonical.db.databaseName = "db"
	handle := (&txnTableDelegate{origin: oldCanonical}).NewRelationHandle().(*txnTableDelegate)

	eng := oldCanonical.eng.(*Engine)
	newOp, _ := newResetTxnForTest(t, eng)
	eng.GetLatestCatalogCache().UpdateDuration(types.TS{}, types.MaxTs())

	err := handle.Reset(newOp)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), err)
	require.Same(t, oldCanonical, handle.origin)
}

func TestReusableRelationHandleResetRejectsDeletedTable(t *testing.T) {
	oldCanonical := newTxnTableForTest()
	oldCanonical.accountId = 0
	oldCanonical.tableId = 42
	oldCanonical.tableName = "t"
	oldCanonical.db.accountId = 0
	oldCanonical.db.databaseId = 10
	oldCanonical.db.databaseName = "db"
	handle := (&txnTableDelegate{origin: oldCanonical}).NewRelationHandle().(*txnTableDelegate)

	newOp, newTxn := newResetTxnForTest(t, oldCanonical.eng.(*Engine))
	key := genTableKey(0, "t", 10, "db")
	newTxn.tableOps.addDeleteTable(key, 0, oldCanonical.tableId)
	// A txn-local DROP must win even if a stale canonical relation is cached.
	newTxn.tableCache.Store(key, &txnTableDelegate{origin: oldCanonical})

	err := handle.Reset(newOp)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), err)
	require.Same(t, oldCanonical, handle.origin)
}

func TestReusableRelationHandleRejectsNonDisttaeWorkspace(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	canonical := newTxnTableForTest()
	canonical.tableName = "t"
	canonical.db.databaseName = "db"
	handle := (&txnTableDelegate{origin: canonical}).NewRelationHandle()

	op := mock_frontend.NewMockTxnOperator(ctrl)
	op.EXPECT().GetWorkspace().Return(mock_frontend.NewMockWorkspace(ctrl))
	op.EXPECT().Status().Return(txn.TxnStatus_Active)

	require.ErrorContains(t, handle.Reset(op), "disttae transaction workspace")
}

func newPrimaryKeyCheckTableForTest(t testing.TB) (*txnTable, *Engine) {
	t.Helper()

	eng := &Engine{
		partitions: make(map[[2]uint64]*logtailreplay.Partition),
		packerPool: fileservice.NewPool(
			8,
			func() *types.Packer { return types.NewPacker() },
			func(packer *types.Packer) { packer.Reset() },
			func(packer *types.Packer) { packer.Close() },
		),
	}
	eng.catalog.Store(cache.NewCatalog())
	eng.pClient.eng = eng
	eng.pClient.subscribed = subscribedTable{
		eng: eng,
		m:   make(map[uint64]*subEntry),
	}
	eng.pClient.receivedLogTailTime.ready.Store(true)

	op, closeFn := client.NewTestTxnOperator(context.Background())
	t.Cleanup(closeFn)
	proc := testutil.NewProc(t)
	t.Cleanup(proc.Free)

	tbl := &txnTable{
		accountId: 1,
		tableId:   42,
		tableName: "t",
		db: &txnDatabase{
			databaseId:   10,
			databaseName: "db",
			op:           op,
		},
		eng:  eng,
		fake: true,
	}
	tbl.proc.Store(proc)

	part := eng.GetOrCreateLatestPart(context.Background(), 1, 10, 42)
	state, done := part.MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	done()

	return tbl, eng
}

func TestVisitLocalDataObjectStats(t *testing.T) {
	ctx := context.Background()
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	snapshot := timestamp.Timestamp{PhysicalTime: 20}
	ctrl := gomock.NewController(t)
	op := mock_frontend.NewMockTxnOperator(ctrl)
	op.EXPECT().SnapshotTS().Return(snapshot).AnyTimes()
	tbl.db.op = op
	rel := &txnTableDelegate{origin: tbl}
	count := 0
	visit := func(objectio.ObjectStats) bool {
		count++
		return true
	}
	require.False(t, rel.VisitLocalDataObjectStats(ctx, snapshot, 2, visit), "no new subscription")
	eng.pClient.SetSubscribeState(10, 42, Subscribed)
	part := eng.GetOrCreateLatestPart(ctx, 1, 10, 42)
	segment := objectio.NewSegmentid()
	addObjects := func(start, end int) {
		t.Helper()
		p, commit := part.MutateState()
		defer commit()
		for i := start; i < end; i++ {
			id := objectio.NewObjectidWithSegmentIDAndNum(segment, uint16(i))
			stats := objectio.NewObjectStatsWithObjectID(id, false, true, false)
			require.NoError(t, objectio.SetObjectStatsSize(stats, 1))
			obj := objectio.ObjectEntry{ObjectStats: *stats, CreateTime: types.BuildTS(25, 0)}
			if i < 2 {
				obj.CreateTime = types.BuildTS(10, 0)
			} else if i%2 == 0 {
				obj.CreateTime = types.BuildTS(5, 0)
				obj.DeleteTime = types.BuildTS(15, 0)
			}
			require.NoError(t, p.HandleObjectEntry(ctx, nil, obj, false))
		}
	}
	addObjects(0, 1029)
	require.False(t, rel.VisitLocalDataObjectStats(ctx, snapshot.Prev(), 2, visit), "the estimate requires the bound snapshot")
	require.Zero(t, count)
	require.False(t, rel.VisitLocalDataObjectStats(ctx, snapshot, 1, visit), "the visible object budget is independent")
	require.Equal(t, 1, count)
	require.True(t, rel.VisitLocalDataObjectStats(ctx, snapshot, 2, visit), "the index retains but skips invisible entries")
	require.Equal(t, 3, count)
	require.False(t, rel.VisitLocalDataObjectStats(ctx, snapshot, 2, func(objectio.ObjectStats) bool { return false }))
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.False(t, rel.VisitLocalDataObjectStats(cancelled, snapshot, 2, visit))
	addObjects(1029, maxLocalDataObjectIndexEntries+1)
	require.False(t, rel.VisitLocalDataObjectStats(ctx, snapshot, 2, visit), "the index budget still limits work")
	require.Equal(t, 3, count)
}

func TestPrimaryKeysMayBeModifiedRequiresReadySubscription(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	mp := tbl.proc.Load().Mp()
	bat := makeBatchForTest(mp, 7)
	defer bat.Clean(mp)

	from := types.BuildTS(10, 0)
	to := types.BuildTS(20, 0)

	eng.pClient.SetSubscribeState(10, 42, Subscribing)
	go func() {
		time.Sleep(10 * time.Millisecond)
		eng.pClient.SetSubscribeState(10, 42, Subscribed)
	}()
	changed, err := tbl.PrimaryKeysMayBeModified(context.Background(), from, to, bat, 0, -1)
	require.NoError(t, err)
	require.False(t, changed, "the PK check must use the completed subscription instead of retrying the statement")

	eng.pClient.SetSubscribeState(10, 42, SubRspReceived)
	changed, err = tbl.PrimaryKeysMayBeModified(context.Background(), from, to, bat, 0, -1)
	require.NoError(t, err)
	require.False(t, changed, "the PK check must finish loading the subscription response before checking")

	eng.pClient.SetSubscribeState(10, 42, Subscribing)
	changed, err = tbl.PrimaryKeysMayBeUpserted(context.Background(), from, to, bat, 0)
	require.NoError(t, err)
	require.False(t, changed, "the auto-increment recheck keeps its existing lazy-state semantics")

	eng.pClient.SetSubscribeState(10, 42, Subscribed)
	changed, err = tbl.PrimaryKeysMayBeModified(context.Background(), from, to, bat, 0, -1)
	require.NoError(t, err)
	require.False(t, changed, "a complete subscribed state with no matching key should keep the fast path")
}

func pkVersionAt15(t *testing.T, mp *mpool.MPool, pkVec *vector.Vector) *api.Batch {
	t.Helper()
	rowIDVec := vector.NewVec(types.T_Rowid.ToType())
	tsVec := vector.NewVec(types.T_TS.ToType())

	t.Cleanup(func() { rowIDVec.Free(mp); tsVec.Free(mp) })

	require.NoError(t, vector.AppendFixed(rowIDVec, types.RandomRowid(), false, mp))
	require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(15, 0), false, mp))

	return &api.Batch{
		Attrs: []string{"rowid", "time", "pk"},
		Vecs: []api.Vector{
			mustVectorToProtoForMaterializedSnapshotTest(t, rowIDVec),
			mustVectorToProtoForMaterializedSnapshotTest(t, tsVec),
			mustVectorToProtoForMaterializedSnapshotTest(t, pkVec),
		},
	}
}

// An uncontended lock can be acquired after another owner committed at
// TS 15. The snapshot at TS 10 must still see that version during the check.
func TestPrimaryKeysMayBeModifiedSignedZero(t *testing.T) {
	for _, packed := range []bool{false, true} {
		tbl, eng := newPrimaryKeyCheckTableForTest(t)
		mp := tbl.proc.Load().Mp()
		eng.pClient.SetSubscribeState(10, 42, Subscribed)
		packer := types.NewPacker()
		defer packer.Close()
		key := func(v float64, g int32) *vector.Vector {
			if !packed {
				col := vector.NewVec(types.T_float64.ToType())
				require.NoError(t, vector.AppendFixed(col, v, false, mp))
				return col
			}
			packer.Reset()
			packer.EncodeInt32(g)
			packer.EncodeFloat64(v)
			col := vector.NewVec(types.T_varchar.ToType())
			require.NoError(t, vector.AppendBytes(col, packer.GetBuf(), false, mp))
			return col
		}
		if packed {
			tbl.tableName = catalog.UniqueIndexTableNamePrefix + "01a2a2e0-9669-77d0-adf9-b981e8b98d6a"
		}
		stored := key(math.Copysign(0, -1), 7)
		defer stored.Free(mp)
		insert := pkVersionAt15(t, mp, stored)
		state, done := eng.GetOrCreateLatestPart(context.Background(), 1, 10, 42).MutateState()
		state.HandleRowsInsert(context.Background(), insert, 0, packer, mp)
		done()
		check := func(v float64, g int32, want bool) {
			t.Helper()
			b := batch.New([]string{"key"})
			b.Vecs[0] = key(v, g)
			b.SetRowCount(1)
			defer b.Clean(mp)
			changed, err := tbl.PrimaryKeysMayBeModified(context.Background(), types.BuildTS(10, 0), types.BuildTS(20, 0), b, 0, -1)
			require.NoError(t, err)
			require.Equal(t, want, changed)
			require.Equal(t, 1, b.Vecs[0].Length())
		}
		check(0, 7, true)
		check(1, 7, false)
		if packed {
			check(0, 8, false)
		}
	}
}

func TestPrimaryKeysMayBeModifiedWaitsForSubscriptionData(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	mp := tbl.proc.Load().Mp()
	bat := makeBatchForTest(mp, 7)
	defer bat.Clean(mp)

	pkVec := vector.NewVec(types.T_int64.ToType())
	defer pkVec.Free(mp)
	require.NoError(t, vector.AppendFixed(pkVec, int64(7), false, mp))
	insert := pkVersionAt15(t, mp, pkVec)

	eng.pClient.SetSubscribeState(10, 42, Subscribing)
	part := eng.GetOrCreateLatestPart(context.Background(), 1, 10, 42)
	doneC := make(chan struct{})
	defer func() { <-doneC }()
	go func() {
		defer close(doneC)
		time.Sleep(10 * time.Millisecond)
		packer := types.NewPacker()
		defer packer.Close()
		state, done := part.MutateState()
		state.HandleRowsInsert(context.Background(), insert, 0, packer, mp)
		done()
		eng.pClient.SetSubscribeState(10, 42, Subscribed)
	}()

	changed, err := tbl.PrimaryKeysMayBeModified(
		context.Background(),
		types.BuildTS(10, 0),
		types.BuildTS(20, 0),
		bat,
		0,
		-1,
	)
	require.NoError(t, err)
	require.True(t, changed, "the PK check must inspect versions loaded by the completed subscription")
}

func TestPrimaryKeysMayBeModifiedStopsWaitingWhenSubscriptionContextEnds(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	mp := tbl.proc.Load().Mp()
	bat := makeBatchForTest(mp, 7)
	defer bat.Clean(mp)

	eng.pClient.SetSubscribeState(10, 42, Subscribing)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := tbl.PrimaryKeysMayBeModified(
		ctx,
		types.BuildTS(10, 0),
		types.BuildTS(20, 0),
		bat,
		0,
		-1,
	)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestPrimaryKeysMayBeModifiedFailsFastWhenPushClientIsNotReady(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	mp := tbl.proc.Load().Mp()
	bat := makeBatchForTest(mp, 7)
	defer bat.Clean(mp)

	eng.pClient.SetSubscribeState(10, 42, Subscribed)
	eng.pClient.receivedLogTailTime.ready.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	_, err := tbl.PrimaryKeysMayBeModified(
		ctx,
		types.BuildTS(10, 0),
		types.BuildTS(20, 0),
		bat,
		0,
		-1,
	)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart))
}

func TestPrimaryKeysMayBeModifiedSkipsReadinessForEmptyKeys(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	mp := tbl.proc.Load().Mp()
	bat := makeBatchForTest(mp)
	defer bat.Clean(mp)

	eng.pClient.SetSubscribeState(10, 42, Subscribing)
	changed, err := tbl.PrimaryKeysMayBeModified(
		context.Background(),
		types.BuildTS(10, 0),
		types.BuildTS(20, 0),
		bat,
		0,
		-1,
	)
	require.NoError(t, err)
	require.False(t, changed, "an empty key set cannot conflict even while the table is rebuilding")
}

type pkReadinessWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *pkReadinessWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestPrimaryKeysMayBeModifiedHonorsPendingTableApply(t *testing.T) {
	for _, name := range []string{"apply", "cancel"} {
		t.Run(name, func(t *testing.T) {
			tbl, eng := newPrimaryKeyCheckTableForTest(t)
			mp := tbl.proc.Load().Mp()
			bat := makeBatchForTest(mp, 7)
			defer bat.Clean(mp)

			from := types.BuildTS(10, 0)
			to := types.BuildTS(20, 0)
			eng.pClient.SetSubscribeState(10, 42, Subscribed)
			eng.pClient.subscribed.setTablePendingUpdate(10, 42, to.ToTimestamp())
			part := eng.GetOrCreateLatestPart(context.Background(), 1, 10, 42)

			base, cancel := context.WithCancel(context.Background())
			waiting := &pkReadinessWaitContext{Context: base, waiting: make(chan struct{})}
			observation := &resource.LockReadObservation{}
			ctx := resource.ContextWithLockReadPK(waiting, observation)
			type result struct {
				changed bool
				err     error
			}
			done := make(chan result, 1)
			received := false
			go func() {
				start := observation.Start()
				changed, err := tbl.PrimaryKeysMayBeModified(ctx, from, to, bat, 0, -1)
				observation.Finish(ctx, resource.LockReadPKCheck, start, err)
				done <- result{changed, err}
			}()
			defer func() {
				cancel()
				if !received {
					<-done
				}
			}()
			select {
			case <-waiting.waiting:
			case <-time.After(time.Second):
				t.Fatal("PK readiness did not enter the pending wait")
			}
			waitedAt := time.Now()
			releasedAt := time.Now()
			if name == "cancel" {
				cancel()
			} else {
				state, applied := part.MutateState()
				state.UpdateAppliedTo(to.Prev())
				applied()
			}
			var got result
			select {
			case got = <-done:
				received = true
			case <-time.After(time.Second):
				t.Fatal("PK readiness did not finish")
			}
			root := resource.NewRoot(resource.ConnExternal)
			root.MergeLockRead(observation)
			_, snapshot := root.SealWithLockRead(0)
			d := snapshot.Diagnostic(uuid.Nil, 1, got.err != nil)
			require.False(t, got.changed)
			require.GreaterOrEqual(t, d.PKCheckNS, d.PKReadinessNS)
			require.GreaterOrEqual(t, d.PKReadinessNS, uint64(releasedAt.Sub(waitedAt)))
			if name == "cancel" {
				require.ErrorIs(t, got.err, context.Canceled)
				require.Equal(t, "pk_readiness", d.LastIncomplete)
				require.True(t, snapshot.Qualifies(0, time.Second))
			} else {
				require.NoError(t, got.err)
				require.Empty(t, d.LastIncomplete)
				require.False(t, snapshot.Qualifies(0, time.Second))
			}
		})
	}
}

func TestRelationCreatedInCurrentTxn(t *testing.T) {
	ctx := t.Context()
	op, closeOp := client.NewTestTxnOperator(ctx)
	t.Cleanup(closeOp)
	ws := &Transaction{tableOps: newTableOps()}
	op.AddWorkspace(ws)
	db := &txnDatabase{op: op}
	primary := &txnTable{db: db, tableId: 42}
	committed := &txnTable{db: db, tableId: 43}
	combined := &combinedTxnTable{primary: primary}
	direct := &txnTableDelegate{origin: primary}
	delegate := &txnTableDelegate{origin: committed}
	delegate.combined.is = true
	delegate.combined.tbl = combined

	for _, rel := range []engine.RelationCreatedInCurrentTxn{primary, combined, direct, delegate, committed} {
		created, err := rel.CreatedInCurrentTxn(ctx)
		require.NoError(t, err)
		require.False(t, created, "%T", rel)
	}
	ws.tableOps.addCreatedInTxn(primary.tableId, 0)
	for _, rel := range []engine.RelationCreatedInCurrentTxn{primary, combined, direct, delegate} {
		created, err := rel.CreatedInCurrentTxn(ctx)
		require.NoError(t, err)
		require.True(t, created, "%T", rel)
	}
	created, err := committed.CreatedInCurrentTxn(ctx)
	require.NoError(t, err)
	require.False(t, created)
}

func TestRelationCreatedInCurrentTxnNilHandles(t *testing.T) {
	missingCombined := &txnTableDelegate{}
	missingCombined.combined.is = true
	for _, rel := range []engine.RelationCreatedInCurrentTxn{
		(*txnTable)(nil),
		(*combinedTxnTable)(nil),
		(*txnTableDelegate)(nil),
		&combinedTxnTable{},
		&txnTableDelegate{},
		missingCombined,
	} {
		created, err := rel.CreatedInCurrentTxn(t.Context())
		require.NoError(t, err)
		require.False(t, created, "%T", rel)
	}
}

func TestPrimaryKeysMayBeModifiedForTableCreatedInTxn(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	tbl.fake = false
	tbl.remoteWorkspace = true
	tbl.createdInTxn = true
	eng.pClient.receivedLogTailTime.ready.Store(false)

	mp := tbl.proc.Load().Mp()
	bat := makeBatchForTest(mp, 7)
	defer bat.Clean(mp)

	changed, err := tbl.PrimaryKeysMayBeModified(
		context.Background(),
		types.BuildTS(10, 0),
		types.BuildTS(20, 0),
		bat,
		0,
		-1,
	)
	require.NoError(t, err)
	require.False(t, changed,
		"a table created in this transaction has no committed remote history even during reconnect")
}

// Disk GC can delete a checkpoint after the TN has listed it.
func TestSnapshotReadAsksAgainForDeletedCheckpoint(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	ioutil.Start("")
	t.Cleanup(func() { ioutil.Stop("") })
	fs, err := fileservice.NewMemoryFS("test", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	eng.fs, eng.mp = fs, tbl.proc.Load().Mp()
	eng.snapshotMgr = NewSnapshotManager()
	eng.snapshotMgr.Init()
	snapshot, end := types.BuildTS(15, 0), types.BuildTS(20, 0)

	old := RequestSnapshotRead
	t.Cleanup(func() { RequestSnapshotRead = old })
	calls, replacedAt := 0, 2
	var want *logtailreplay.PartitionState
	RequestSnapshotRead = func(context.Context, *txnTable, *types.TS) (any, error) {
		calls++
		if calls == replacedAt {
			part := logtailreplay.NewPartition("", eng.GetLatestCatalogCache(), 1, tbl.db.databaseId, tbl.tableId, nil)
			state, done := part.MutateState()
			state.UpdateDuration(types.TS{}, end)
			done()
			want = eng.snapshotMgr.Add(tbl.db.databaseId, tbl.tableId, part, tbl.tableName, snapshot)
		}
		start, to := types.TS{}.ToTimestamp(), end.ToTimestamp()
		name := objectio.BuildObjectName(objectio.NewSegmentid(), 0)
		return &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{
			Start: &start, End: &to, Version: logtail.CheckpointCurrentVersion,
			Location1: objectio.BuildLocation(name, objectio.NewExtent(0, 0, 100, 100), 1, 0),
		}}}, nil
	}

	ps, err := eng.getOrCreateSnapPartBy(context.Background(), tbl, snapshot)
	require.NoError(t, err)
	require.Same(t, want, ps)
	require.Equal(t, 2, calls)

	// It does not ask forever.
	calls, replacedAt = 0, -1
	eng.snapshotMgr = NewSnapshotManager()
	eng.snapshotMgr.Init()
	_, err = eng.getOrCreateSnapPartBy(context.Background(), tbl, snapshot)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
	require.Equal(t, snapshotReadFileRetries, calls)
}

func TestPKCheckHistoricalSnapshotFallbackIsTerminal(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	tbl.db.op.AddWorkspace(&Transaction{engine: eng})
	snapshot := types.BuildTS(15, 0)
	to := types.BuildTS(20, 0)
	tbl.db.op.SetSnapshotTS(snapshot.ToTimestamp())

	eng.snapshotMgr = NewSnapshotManager()
	eng.snapshotMgr.Init()
	historical := logtailreplay.NewPartition(
		eng.service,
		eng.GetLatestCatalogCache(),
		uint64(tbl.accountId),
		tbl.db.databaseId,
		tbl.tableId,
		nil,
	)
	state, done := historical.MutateState()
	state.UpdateDuration(types.TS{}, to)
	done()
	expected := eng.snapshotMgr.Add(
		tbl.db.databaseId,
		tbl.tableId,
		historical,
		tbl.tableName,
		snapshot,
	)

	oldSnapshotRead := RequestSnapshotRead
	snapshotReads := 0
	RequestSnapshotRead = func(
		context.Context,
		*txnTable,
		*types.TS,
	) (any, error) {
		snapshotReads++
		start := types.TS{}.ToTimestamp()
		end := to.ToTimestamp()
		return &cmd_util.SnapshotReadResp{
			Succeed: true,
			Entries: []*cmd_util.CheckpointEntryResp{
				{
					Start: &start,
					End:   &end,
				},
			},
		}, nil
	}
	t.Cleanup(func() { RequestSnapshotRead = oldSnapshotRead })
	subscribeAttempts := 0
	eng.pClient.subscriber = newLogTailSubscriber()
	eng.pClient.subscriber.sendSubscribe = func(context.Context, api.TableID) error {
		subscribeAttempts++
		return nil
	}
	eng.pClient.subscriber.setReady()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	eng.pClient.SetSubscribeState(10, 42, SubRspTableNotExist)
	ps, ready, err := tbl.getPartitionStateForPKCheck(ctx, to)
	require.NoError(t, err)
	require.True(t, ready)
	require.Same(t, expected, ps)
	require.Equal(t, 1, snapshotReads,
		"a successful historical fallback must not start another subscription cycle")
	require.Zero(t, subscribeAttempts)

	eng.pClient.SetSubscribeState(10, 42, SubRspTableNotExist)
	ps, ready, err = tbl.getPartitionStateForPKCheck(ctx, to.Next())
	require.NoError(t, err)
	require.False(t, ready,
		"a historical fallback outside its physical range must remain conservative")
	require.Same(t, expected, ps)
	require.Equal(t, 2, snapshotReads,
		"an out-of-range fallback must also terminate after one snapshot read")
	require.Zero(t, subscribeAttempts)
}

// func TestPrimaryKeyCheck(t *testing.T) {
// 	ctx := context.Background()
// 	mp := mpool.MustNewZero()

// 	getRowIDsBatch := func(table *txnTable) *batch.Batch {
// 		bat := batch.New(false, []string{catalog.Row_ID})
// 		vec := vector.NewVec(types.T_Rowid.ToType())
// 		iter := table.localState.NewRowsIter(
// 			types.TimestampToTS(table.nextLocalTS()),
// 			nil,
// 			false,
// 		)
// 		l := 0
// 		for iter.Next() {
// 			entry := iter.Entry()
// 			vector.AppendFixed(vec, entry.RowID, false, mp)
// 			l++
// 		}
// 		iter.Close()
// 		bat.SetVector(0, vec)
// 		bat.SetZs(l, mp)
// 		return bat
// 	}

// 	table := newTxnTableForTest(mp)

// 	// insert
// 	err := table.Write(
// 		ctx,
// 		makeBatchForTest(mp, 1),
// 	)
// 	assert.Nil(t, err)

// 	// // insert duplicated
// 	// we check duplicated in pipeline runing now
// 	// err = table.Write(
// 	// 	ctx,
// 	// 	makeBatchForTest(mp, 1),
// 	// )
// 	// assert.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))

// 	// insert no duplicated
// 	err = table.Write(
// 		ctx,
// 		makeBatchForTest(mp, 2, 3),
// 	)
// 	assert.Nil(t, err)

// 	// duplicated in same batch
// 	// we check duplicated in pipeline runing now
// 	// err = table.Write(
// 	// 	ctx,
// 	// 	makeBatchForTest(mp, 4, 4),
// 	// )
// 	// assert.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))

// 	table = newTxnTableForTest(mp)

// 	// insert, delete then insert
// 	err = table.Write(
// 		ctx,
// 		makeBatchForTest(mp, 1),
// 	)
// 	assert.Nil(t, err)
// 	err = table.Delete(
// 		ctx,
// 		getRowIDsBatch(table),
// 		catalog.Row_ID,
// 	)
// 	assert.Nil(t, err)
// 	err = table.Write(
// 		ctx,
// 		makeBatchForTest(mp, 5),
// 	)
// 	assert.Nil(t, err)

// }

func BenchmarkTxnTableInsert(b *testing.B) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	table := newTxnTableForTest()
	for i, max := int64(0), int64(b.N); i < max; i++ {
		err := table.Write(
			ctx,
			makeBatchForTest(mp, i),
		)
		assert.Nil(b, err)
	}
}

func TestRefreshTableDefExpressionIsolation(t *testing.T) {
	ctx := context.Background()
	attr := &engine.AttributeDef{Attr: engine.Attribute{Name: "a", Default: &planpb.Default{Expr: &planpb.Expr{}, OriginString: "default"}, OnUpdate: &planpb.OnUpdate{Expr: &planpb.Expr{}, OriginString: "update"}, GeneratedCol: &planpb.GeneratedCol{Expr: &planpb.Expr{}, OriginString: "generated"}}}
	defs := []engine.TableDef{attr}
	first := &txnTable{db: &txnDatabase{}, defs: defs}
	second := &txnTable{db: &txnDatabase{}, defs: defs}
	first.refreshTableDef(ctx)
	old := first.GetTableDef(ctx).Cols[0]
	other := second.GetTableDef(ctx).Cols[0]
	first.refreshTableDef(ctx)
	current := first.GetTableDef(ctx).Cols[0]
	old.Default.Expr.Typ.Width = 1
	old.OnUpdate.Expr.Typ.Width = 2
	old.GeneratedCol.Expr.Typ.Width = 3
	for _, col := range []*planpb.ColDef{current, other} {
		require.Zero(t, col.Default.Expr.Typ.Width)
		require.Zero(t, col.OnUpdate.Expr.Typ.Width)
		require.Zero(t, col.GeneratedCol.Expr.Typ.Width)
	}
	require.Zero(t, attr.Attr.Default.Expr.Typ.Width)
	require.Zero(t, attr.Attr.OnUpdate.Expr.Typ.Width)
	require.Zero(t, attr.Attr.GeneratedCol.Expr.Typ.Width)
	exposed, err := first.TableDefs(ctx)
	require.NoError(t, err)
	for _, def := range exposed {
		if a, ok := def.(*engine.AttributeDef); ok {
			a.Attr.Default.Expr.Typ.Width = 4
			a.Attr.OnUpdate.Expr.Typ.Width = 5
			a.Attr.GeneratedCol.Expr.Typ.Width = 6
		}
	}
	require.Zero(t, attr.Attr.Default.Expr.Typ.Width)
	require.Zero(t, attr.Attr.OnUpdate.Expr.Typ.Width)
	require.Zero(t, attr.Attr.GeneratedCol.Expr.Typ.Width)
}

// A borrowed catalog generation must survive a transaction-local DDL and its
// rollback while another transaction still holds the old planner.
func TestBorrowedSchemaReaderAcrossAlterRollback(t *testing.T) {
	workspace := newTransactionWithActivePKTableForTest(t, "pk")
	op := workspace.op.(*mock_frontend.MockTxnOperator)
	op.EXPECT().IsSnapOp().Return(false).AnyTimes()
	op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	workspace.deletedBlocks = &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}
	base := workspace.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	workspace.tableOps.addCreatedInTxn(base.tableId, 0)
	typ := types.T_int64.ToType()
	wire, err := typ.Marshal()
	require.NoError(t, err)
	item := cache.TableItem{Name: "tbl", Id: 42, Version: 1, ExtraInfo: &api.SchemaExtra{}}
	cache.InitTableItemWithColumns(&item, cache.Columns{{Name: "pk", Num: 1, Typ: wire}, {Name: "other", Num: 2, Typ: wire}})
	reader := newTxnTableWithItem(base.db, item, workspace.proc, base.eng)
	writer := newTxnTableWithItem(base.db, item, workspace.proc, base.eng)
	ctx := context.Background()
	old := reader.GetTableDef(ctx)
	require.Same(t, old, writer.GetTableDef(ctx))
	private := reader.CopyTableDef(ctx)
	private.Cols[0].Name = "private"
	require.Equal(t, "pk", old.Cols[0].Name)
	replacement := &planpb.TableDef{Name: "tbl", Cols: []*planpb.ColDef{{Name: "renamed", Typ: planpb.Type{Id: int32(types.T_int64)}}, {Name: "other", Typ: planpb.Type{Id: int32(types.T_int64)}}}}
	req := api.NewReplaceDefReq(7, 42, replacement)
	// The missing account produces a deterministic failure after local publication.
	_, wantErr := defines.GetAccountId(ctx)
	require.EqualError(t, writer.AlterTable(ctx, nil, []*api.AlterTableReq{req}), wantErr.Error())
	require.Equal(t, "pk", old.Cols[0].Name)
	require.Equal(t, "other", old.Cols[1].Name)
	require.Same(t, old, reader.GetTableDef(ctx))
	op.EXPECT().EnterRollbackStmt()
	op.EXPECT().ExitRollbackStmt()
	require.NoError(t, workspace.RollbackLastStatement(ctx))
	require.Same(t, old, writer.GetTableDef(ctx))
	require.Equal(t, old.Version, writer.version)
	require.True(t, writer.source.Valid())
	require.Nil(t, writer.defs)
	require.Equal(t, "pk", writer.GetTableDef(ctx).Cols[0].Name)
}
