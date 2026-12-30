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
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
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
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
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

func TestVisibleObjectCountAtSnapshot(t *testing.T) {
	tbl, _ := newViewPathTxnTable(t) // snapshot at physical time 100
	ctx := t.Context()
	state, publish := tbl.getTxn().engine.GetOrCreateLatestPart(ctx, uint64(tbl.accountId), tbl.db.databaseId, tbl.tableId).MutateState()
	state.UpdateDuration(types.TS{}, types.MaxTs())
	for _, obj := range []struct {
		tombstone        bool
		created, deleted int64
	}{
		{false, 80, 0}, {false, 95, 0}, {false, 101, 0}, {false, 70, 99},
		{true, 90, 0}, {true, 101, 0}, {true, 80, 99},
	} {
		id := types.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		require.NoError(t, objectio.SetObjectStatsSize(stats, 128))
		entry := objectio.ObjectEntry{ObjectStats: *stats, CreateTime: types.BuildTS(obj.created, 0)}
		if obj.deleted > 0 {
			entry.DeleteTime = types.BuildTS(obj.deleted, 0)
		}
		require.NoError(t, state.HandleObjectEntry(ctx, nil, entry, obj.tombstone))
	}
	publish()
	count, err := (&txnTableDelegate{origin: tbl}).VisibleObjectCount(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, count, "two visible data objects and one visible tombstone")
}

func TestTxnTableWriteTableName(t *testing.T) {
	tbl := &txnTable{tableId: catalog.MO_COLUMNS_ID, tableName: catalog.MO_COLUMNS}
	require.Equal(t, catalog.MO_COLUMNS, tbl.writeTableName(context.Background()))
	require.Equal(t, catalog.MO_COLUMNS_UPDATE, tbl.writeTableName(
		context.WithValue(context.Background(), defines.MoColumnsUpdateKey{}, true),
	))

	tbl.tableId++
	require.Equal(t, catalog.MO_COLUMNS, tbl.writeTableName(
		context.WithValue(context.Background(), defines.MoColumnsUpdateKey{}, true),
	))
}

func TestTxnTableWriteObjectStatsUsesAuthorizedTableName(t *testing.T) {
	colexec.NewServer("")
	for _, tc := range []struct {
		name       string
		tableID    uint64
		authorized bool
		want       string
	}{
		{"authorized catalog update", catalog.MO_COLUMNS_ID, true, catalog.MO_COLUMNS_UPDATE},
		{"ordinary catalog write", catalog.MO_COLUMNS_ID, false, catalog.MO_COLUMNS},
		{"other table with capability", catalog.MO_COLUMNS_ID + 1, true, catalog.MO_COLUMNS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := newTransactionWithActivePKTableForTest(t, "pk")
			txn.tnStores = []DNStore{{}}
			txn.cnObjsSummary = make(map[uint64]map[types.Objectid]Summary)
			txn.op.(*mock_frontend.MockTxnOperator).EXPECT().IsSnapOp().Return(false).AnyTimes()
			tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
			require.NotNil(t, tbl)
			tbl.tableId = tc.tableID
			tbl.tableName = catalog.MO_COLUMNS
			tbl.db.databaseId = catalog.MO_CATALOG_ID
			tbl.db.databaseName = catalog.MO_CATALOG
			tbl.extraInfo = &api.SchemaExtra{}

			location := objectio.NewRandomLocation(1, 1)
			var info objectio.BlockInfo
			info.SetMetaLocation(location)
			stats := objectio.NewObjectStats()
			require.NoError(t, objectio.SetObjectStatsLocation(stats, location))
			bat := batch.NewWithSize(2)
			batAttrs := []string{catalog.BlockMeta_BlockInfo, catalog.ObjectMeta_ObjectStats}
			bat.SetVector(0, vector.NewVec(types.T_varchar.ToType(), txn.proc.Mp()))
			bat.SetVector(1, vector.NewVec(types.T_varchar.ToType(), txn.proc.Mp()))
			require.NoError(t, vector.AppendBytes(bat.Vecs[0], objectio.EncodeBlockInfo(&info), false, txn.proc.Mp()))
			require.NoError(t, vector.AppendBytes(bat.Vecs[1], stats.Marshal(), false, txn.proc.Mp()))
			bat.SetRowCount(1)
			defer bat.Clean(txn.proc.Mp())

			ctx := context.Background()
			if tc.authorized {
				ctx = context.WithValue(ctx, defines.MoColumnsUpdateKey{}, true)
			}
			require.NoError(t, tbl.Write(ctx, bat, batAttrs))
			require.Len(t, txn.writes, 1)
			require.Equal(t, tc.want, txn.writes[0].tableName)
			summary, ok := txn.cnObjsSummary[tc.tableID][*stats.ObjectName().ObjectId()]
			require.True(t, ok)
			require.Equal(t, tbl.db.databaseId, summary.databaseId)
			require.Equal(t, tc.tableID, summary.tableId)
			require.Equal(t, tc.want, summary.tbName)
			if tc.want == catalog.MO_COLUMNS_UPDATE {
				encoded, err := batch.MarshalVectors(txn.writes[0].bat.Vecs)
				require.NoError(t, err)
				req, remaining, err := catalog.ParseEntryList([]*api.Entry{{
					EntryType: api.Entry_Insert, DatabaseId: catalog.MO_CATALOG_ID,
					TableId: catalog.MO_COLUMNS_ID, TableName: tc.want, Attrs: batAttrs, Bat: api.NewEncodedBatch(encoded),
				}})
				require.NoError(t, err)
				require.Equal(t, tc.want, req.(*api.Entry).TableName)
				require.Empty(t, remaining)
			}
			txn.writes[0].bat.Clean(txn.workspaceMP())
		})
	}
}

func TestTxnTableDeleteObjectStatsUsesAuthorizedTableName(t *testing.T) {
	for _, skipTransfer := range []bool{false, true} {
		t.Run(fmt.Sprintf("skip-transfer=%v", skipTransfer), func(t *testing.T) {
			txn := newTransactionWithActivePKTableForTest(t, "pk")
			txn.tnStores = []DNStore{{}}
			txn.op.(*mock_frontend.MockTxnOperator).EXPECT().IsSnapOp().Return(false).AnyTimes()

			tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
			require.NotNil(t, tbl)
			tbl.tableId = catalog.MO_COLUMNS_ID
			tbl.tableName = catalog.MO_COLUMNS
			tbl.extraInfo = &api.SchemaExtra{}

			stats := objectio.NewObjectStats()
			require.NoError(t, objectio.SetObjectStatsLocation(stats, objectio.NewRandomLocation(1, 1)))
			bat := batch.NewWithSize(1)
			batAttrs := []string{catalog.ObjectMeta_ObjectStats}
			bat.SetVector(0, vector.NewVec(types.T_varchar.ToType(), txn.proc.Mp()))
			require.NoError(t, vector.AppendBytes(bat.Vecs[0], stats.Marshal(), false, txn.proc.Mp()))
			bat.SetRowCount(1)
			defer bat.Clean(txn.proc.Mp())

			ctx := context.WithValue(context.Background(), defines.MoColumnsUpdateKey{}, true)
			if skipTransfer {
				ctx = context.WithValue(ctx, defines.SkipTransferKey{}, true)
			}
			require.NoError(t, tbl.Delete(ctx, bat, batAttrs, ""))
			require.Len(t, txn.writes, 1)
			require.Equal(t, catalog.MO_COLUMNS_UPDATE, txn.writes[0].tableName)
			require.Equal(t, skipTransfer, txn.writes[0].skipTransfer)

			encoded, err := batch.MarshalVectors(txn.writes[0].bat.Vecs)
			require.NoError(t, err)
			req, remaining, err := catalog.ParseEntryList([]*api.Entry{{
				EntryType:  api.Entry_Delete,
				DatabaseId: catalog.MO_CATALOG_ID,
				TableId:    catalog.MO_COLUMNS_ID,
				TableName:  txn.writes[0].tableName,
				Attrs:      batAttrs,
				Bat:        api.NewEncodedBatch(encoded),
			}})
			require.NoError(t, err)
			require.Equal(t, txn.writes[0].tableName, req.(*api.Entry).TableName)
			require.Empty(t, remaining)
			_, _, err = catalog.ParseEntryList([]*api.Entry{{
				EntryType:  api.Entry_Delete,
				DatabaseId: catalog.MO_CATALOG_ID,
				TableId:    catalog.MO_COLUMNS_ID,
				TableName:  catalog.MO_COLUMNS,
				Attrs:      batAttrs,
				Bat:        api.NewEncodedBatch(encoded),
			}})
			require.ErrorContains(t, err, "bad write format")
			txn.writes[0].bat.Clean(txn.workspaceMP())
		})
	}
}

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

func TestTxnTableGetTableDefRestoresDefaultCharset(t *testing.T) {
	table := &txnTable{
		db: &txnDatabase{},
		extraInfo: &api.SchemaExtra{
			DefaultCharset: uint32(types.CharsetUTF8MB4Bin),
		},
	}
	tableDef := table.GetTableDef(context.Background())
	require.NotNil(t, tableDef)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), tableDef.DefaultCharset)
}

func makeBatchForTest(
	mp *mpool.MPool,
	ints ...int64,
) *batch.Batch {
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_int64.ToType(), mp)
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
	_, _, err = fillRandomRowidAndZeroTs(bat, catalog.MoTablesSchema, txn.proc.Mp())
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

func TestPrimaryKeysMayBeModifiedWaitsForSubscriptionData(t *testing.T) {
	tbl, eng := newPrimaryKeyCheckTableForTest(t)
	mp := tbl.proc.Load().Mp()
	bat := makeBatchForTest(mp, 7)
	defer bat.Clean(mp)

	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), mp)
	tsVec := vector.NewVec(types.T_TS.ToType(), mp)
	pkVec := vector.NewVec(types.T_int64.ToType(), mp)
	defer rowIDVec.Free(mp)
	defer tsVec.Free(mp)
	defer pkVec.Free(mp)
	require.NoError(t, vector.AppendFixed(rowIDVec, types.RandomRowid(), false, mp))
	require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(15, 0), false, mp))
	require.NoError(t, vector.AppendFixed(pkVec, int64(7), false, mp))
	insert := mustMarshalVectors(rowIDVec, tsVec, pkVec)
	insertAttrs := []string{"rowid", "time", "pk"}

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
		state.HandleRowsInsert(context.Background(), insert, insertAttrs, 0, packer, mp)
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
			require.False(t, d.RemotePKSubstagesUnavailable)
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
			[]string{"a"},
		)
		assert.Nil(b, err)
	}
}

func TestWorkspaceInsertRowEstimate(t *testing.T) {
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	mem := batch.NewWithSize(0)
	mem.SetRowCount(5)
	other := batch.NewWithSize(0)
	other.SetRowCount(500)
	meta := batch.NewWithSize(1)
	metaAttrs := []string{catalog.ObjectMeta_ObjectStats}
	meta.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), txn.proc.Mp())
	t.Cleanup(func() { meta.Clean(txn.proc.Mp()) })
	for _, rows := range []uint32{8192, 1844} {
		stats := objectio.NewObjectStats()
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, rows))
		require.NoError(t, vector.AppendBytes(meta.Vecs[0], stats.Marshal(), false, txn.proc.Mp()))
	}
	meta.SetRowCount(2)
	txn.writes = []Entry{
		{typ: INSERT, databaseId: 7, tableId: 42, bat: mem},
		{typ: INSERT, databaseId: 7, tableId: 43, bat: other},
		{typ: DELETE, databaseId: 7, tableId: 42, bat: mem},
		{typ: INSERT, databaseId: 7, tableId: 42, bat: meta, attrs: metaAttrs, fileName: "object"},
	}
	txn.snapshotWriteOffset.Store(0)
	require.Equal(t, float64(10041), tbl.workspaceInsertRowEstimate(),
		"planning precedes execution boundary advancement; include prior writes, ignoring unrelated inserts/deletes")
	txn.writes = txn.writes[:3]
	require.Equal(t, float64(5), tbl.workspaceInsertRowEstimate(), "rolled-back entries no longer contribute")
	txn.writes = txn.writes[:4]
	txn.Lock()
	got := tbl.workspaceInsertRowEstimate()
	txn.Unlock()
	require.Equal(t, float64(^uint64(0)), got, "internal SQL must not reenter the workspace mutex")
	txn.readOnly.Store(true)
	txn.Lock()
	got = tbl.workspaceInsertRowEstimate()
	txn.Unlock()
	require.Zero(t, got, "read-only fast path neither locks nor scans")
	txn.readOnly.Store(false)
	txn.writes[3].attrs = []string{"wrong_attribute"}
	require.Equal(t, float64(^uint64(0)), tbl.workspaceInsertRowEstimate(), "missing object metadata cannot leave a partial low bound")
	txn.writes[3].attrs = metaAttrs
	meta.SetRowCount(3)
	require.Equal(t, float64(^uint64(0)), tbl.workspaceInsertRowEstimate(), "incomplete metadata cannot leave a partial low bound")
}

func TestTransientTableStatsPreservePublishedOwner(t *testing.T) {
	published := &pbstats.StatsInfo{TableName: "events", TableCnt: 5, AccurateObjectNumber: 1,
		NdvMap: map[string]float64{"id": 5}, SizeMap: map[string]uint64{"id": 40, "payload": 40960}}
	published.ByteRangeMap = map[string]*pbstats.ByteRangeDistribution{"name": {Version: 1}}
	published.JoinDistribution = &pbstats.ExactJoinDistribution{Version: 1, PopulationRows: 5}

	got := transientTableStats(published, 10005)
	require.Empty(t, got.ByteRangeMap)
	require.Nil(t, got.JoinDistribution)
	require.NotEmpty(t, published.ByteRangeMap)
	require.NotNil(t, published.JoinDistribution)

	require.Equal(t, float64(10005), got.TableCnt)
	require.Empty(t, got.TableName)
	require.Equal(t, published.AccurateObjectNumber, got.AccurateObjectNumber)
	require.Equal(t, published.NdvMap, got.NdvMap)
	require.Equal(t, map[string]uint64{"id": 80040, "payload": 81960960}, got.SizeMap)
	require.Equal(t, float64(8192), float64(got.SizeMap["payload"])/got.TableCnt)
	got.SizeMap["payload"] = 1
	require.Equal(t, uint64(40960), published.SizeMap["payload"], "temporary byte estimates cannot mutate the published map")
	require.Equal(t, "events", published.TableName)
	require.Equal(t, float64(5), published.TableCnt, "workspace overlay cannot mutate committed Rows/Size statistics")
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	snapshot := false
	tbl.db.op.(*mock_frontend.MockTxnOperator).EXPECT().IsSnapOp().DoAndReturn(func() bool { return snapshot }).AnyTimes()
	tbl.tableId = 43 // a committed table, distinct from the fixture's created ID
	eng := mock_frontend.NewMockEngine(gomock.NewController(t))
	tbl.eng = eng
	eng.EXPECT().Stats(gomock.Any(), gomock.Any(), false).Return(published).AnyTimes()
	txn.readOnly.Store(true)
	actual, err := tbl.Stats(context.Background(), false)
	require.NoError(t, err)
	require.Same(t, published, actual, "readonly completed observation retains the original fast owner")
	tbl.remoteWorkspace = true
	actual, err = tbl.Stats(context.Background(), false)
	require.NoError(t, err)
	require.Same(t, published, actual, "remote readonly completed observation remains available")
	txn.readOnly.Store(false)
	actual, err = tbl.Stats(context.Background(), false)
	require.NoError(t, err)
	require.Equal(t, float64(^uint64(0)), actual.TableCnt, "remote workspace cannot publish a partial global bound")
	require.Empty(t, actual.TableName)
	tbl.remoteWorkspace = false
	actual, err = tbl.Stats(context.Background(), false)
	require.NoError(t, err)
	require.Empty(t, actual.ByteRangeMap, "nonreadonly view cannot borrow samples even without inserted rows")
	require.Nil(t, actual.JoinDistribution)
	require.NotEmpty(t, published.ByteRangeMap)

	txn.readOnly.Store(true)
	snapshot = true
	actual, err = tbl.Stats(context.Background(), false)
	require.NoError(t, err)
	require.Empty(t, actual.ByteRangeMap, "historical views cannot borrow the current population sample")
	require.Nil(t, actual.JoinDistribution)
	require.NotEmpty(t, published.ByteRangeMap)

}

func TestPartitionRowEstimate(t *testing.T) {
	state := logtailreplay.NewPartitionState("test", false, 42, false)
	rows, err := partitionRowEstimate(state, types.MaxTs())
	require.NoError(t, err)
	require.Zero(t, rows)
	mp := mpool.MustNew("transient-stat-test")
	bat := batch.NewWithSize(1)
	batAttrs := []string{"v"}
	bat.Vecs[0] = testutil.MakeVarcharVector([]string{"a", "b", "c"}, nil, mp)
	bat.SetRowCount(3)
	defer bat.Clean(mp)
	insert, insertAttrs, err := fillRandomRowidAndZeroTs(bat, batAttrs, mp)
	require.NoError(t, err)
	packer := types.NewPacker()
	defer packer.Close()
	state.HandleRowsInsert(context.Background(), insert, insertAttrs, 0, packer, mp)
	rows, err = partitionRowEstimate(state, types.MaxTs())
	require.NoError(t, err)
	require.Equal(t, float64(3), rows)
	for i, count := range []uint32{8192, 1844, 0} {
		oid := types.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&oid, false, false, false)
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, count))
		require.NoError(t, objectio.SetObjectStatsSize(stats, 1))
		require.NoError(t, state.HandleObjectEntry(context.Background(), nil, objectio.ObjectEntry{
			ObjectStats: *stats, CreateTime: types.BuildTS(int64(i+1), 0),
		}, false))
	}
	rows, err = partitionRowEstimate(state, types.MaxTs())
	require.NoError(t, err)
	require.Equal(t, float64(3+8192+1844)+float64(^uint32(0)), rows, "unknown object is not a partial zero bound")
	state.UpdateDuration(types.BuildTS(10, 0), types.MaxTs())
	_, err = partitionRowEstimate(state, types.BuildTS(9, 0))
	require.Error(t, err, "historical state must not be admitted as current statistics")
}

func TestReplayRowColumnSizeIncludesPhysicalRowID(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), mp)
	tsVec := vector.NewVec(types.T_TS.ToType(), mp)
	idVec := vector.NewVec(types.T_int64.ToType(), mp)
	defer rowIDVec.Free(mp)
	defer tsVec.Free(mp)
	defer idVec.Free(mp)
	require.NoError(t, vector.AppendFixed(rowIDVec, types.RandomRowid(), false, mp))
	require.NoError(t, vector.AppendFixed(tsVec, types.BuildTS(1, 0), false, mp))
	require.NoError(t, vector.AppendFixed(idVec, int64(42), false, mp))
	state := logtailreplay.NewPartitionState("test", false, 42, false)
	packer := types.NewPacker()
	defer packer.Close()
	state.HandleRowsInsert(context.Background(), mustMarshalVectors(rowIDVec, tsVec, idVec), []string{catalog.Row_ID, objectio.DefaultCommitTS_Attr, "id"}, 0, packer, mp)
	iter := state.NewRowsIter(types.MaxTs(), nil, false)
	defer iter.Close()
	require.True(t, iter.Next())
	entry := iter.Entry()
	require.Zero(t, entry.Batch.Vecs[0].Length())
	cols := map[string]*planpb.ColDef{
		catalog.Row_ID: {Name: catalog.Row_ID},
		"id":           {Name: "id"},
	}
	require.Equal(t, uint64(types.RowidSize+8), replayRowColumnSize(entry, cols))
	delete(cols, catalog.Row_ID)
	require.Equal(t, uint64(8), replayRowColumnSize(entry, cols))
}

func TestPartitionRowEstimateAfterAppendableFlush(t *testing.T) {
	state := logtailreplay.NewPartitionState("test", false, 42, false)
	for i, spec := range []struct {
		rows             uint32
		appendable       bool
		created, deleted int64
	}{{5, true, 10, 20}, {5, false, 20, 0}, {7, false, 30, 0}, {0, true, 40, 50}} {
		oid := types.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&oid, spec.appendable, false, false)
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, spec.rows))
		require.NoError(t, objectio.SetObjectStatsSize(stats, 1))
		require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
		entry := objectio.ObjectEntry{ObjectStats: *stats, CreateTime: types.BuildTS(spec.created, 0)}
		if spec.deleted != 0 {
			entry.DeleteTime = types.BuildTS(spec.deleted, 0)
		}
		require.NoError(t, state.HandleObjectEntry(context.Background(), nil, entry, false), i)
	}
	for _, snapshot := range []int64{15, 20, 25} {
		rows, err := partitionRowEstimate(state, types.BuildTS(snapshot, 0))
		require.NoError(t, err)
		require.Equal(t, float64(5), rows, "sealed historical appendable objects must not inflate a five-row source")
	}
	rows, err := partitionRowEstimate(state, types.BuildTS(30, 0))
	require.NoError(t, err)
	require.Equal(t, float64(12), rows, "future objects become eligible only at their creation snapshot")
	rows, err = partitionRowEstimate(state, types.BuildTS(45, 0))
	require.NoError(t, err)
	require.Equal(t, float64(12)+float64(math.MaxUint32), rows, "visible sealed metadata with unknown rows still fails closed")
	rows, err = partitionRowEstimate(state, types.BuildTS(50, 0))
	require.NoError(t, err)
	require.Equal(t, float64(12), rows, "a deleted unknown object cannot inflate a later snapshot")

}

func TestTransientTableStatsByteBounds(t *testing.T) {
	for _, tc := range []struct {
		name             string
		oldRows, newRows float64
		sizes, want      map[string]uint64
	}{
		{"round_up", 3, 5, map[string]uint64{"v": 2, "empty": 0}, map[string]uint64{"v": 4, "empty": 0}},
		{"same", 5, 5, map[string]uint64{"v": 40960}, map[string]uint64{"v": 40960}},
		{"smaller", 5, 3, map[string]uint64{"v": 40960}, map[string]uint64{"v": 40960}},
		{"missing_denominator", 0, 5, map[string]uint64{"v": 1}, nil},
		{"nan_denominator", math.NaN(), 5, map[string]uint64{"v": 1}, nil},
		{"infinite_denominator", math.Inf(1), 5, map[string]uint64{"v": 1}, nil},
		{"invalid_new_rows", 5, math.Inf(1), map[string]uint64{"v": 1}, nil},
		{"individual_overflow", 5, 10, map[string]uint64{"v": math.MaxUint64, "small": 1}, nil},
		{"sum_overflow", 5, 10, map[string]uint64{"a": math.MaxUint64 / 3, "b": math.MaxUint64 / 3}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			published := &pbstats.StatsInfo{TableCnt: tc.oldRows, SizeMap: tc.sizes}
			got := transientTableStats(published, tc.newRows)
			require.Equal(t, tc.want, got.SizeMap)
			require.Equal(t, tc.sizes, published.SizeMap)
		})
	}
}

func TestWorkspaceEstimateUnderConcurrentWriter(t *testing.T) {
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	bat := batch.NewWithSize(0)
	bat.SetRowCount(5)
	txn.Lock()
	locked := true
	defer func() {
		if locked {
			txn.Unlock()
		}
	}()
	result := make(chan float64, 1)
	go func() { result <- tbl.workspaceInsertRowEstimate() }()
	select {
	case rows := <-result:
		require.Equal(t, float64(^uint64(0)), rows, "unavailable workspace must not wait or expose a partial small estimate")
	case <-time.After(time.Second):
		t.Fatal("planner waited for a workspace writer")
	}
	txn.writes = []Entry{{typ: INSERT, databaseId: 7, tableId: 42, bat: bat}}
	txn.Unlock()
	locked = false
	require.Equal(t, float64(5), tbl.workspaceInsertRowEstimate(), "subsequent admission observes the released writer")
}

func BenchmarkWorkspaceInsertRowEstimate(b *testing.B) {
	for _, entries := range []int{100, 10000, 100000} {
		b.Run(fmt.Sprint(entries), func(b *testing.B) {
			txn := newTransactionWithActivePKTableForTest(b, "pk")
			tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
			bat := batch.NewWithSize(0)
			bat.SetRowCount(5)
			txn.writes = make([]Entry, entries)
			for i := range txn.writes {
				txn.writes[i] = Entry{typ: INSERT, databaseId: 7, tableId: 43, bat: bat}
			}
			txn.writes[0].tableId = 42
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if tbl.workspaceInsertRowEstimate() != 5 {
					b.Fatal("unexpected target estimate")
				}
			}
		})
	}
}

func TestReplaceDefPublishesAndRollsBackChecks(t *testing.T) {
	for _, kind := range []string{"replace", "clear", "rename", "table rename", "table then column", "column then table", "stale version"} {
		t.Run(kind, func(t *testing.T) {
			workspace := newTransactionWithActivePKTableForTest(t, "pk")
			op := workspace.op.(*mock_frontend.MockTxnOperator)
			op.EXPECT().IsSnapOp().Return(false).AnyTimes()
			workspace.deletedBlocks = &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}
			table := workspace.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
			workspace.tableOps.addCreatedInTxn(table.tableId, 0)
			original := &planpb.CheckDef{Name: "tbl_chk_1", OriginSql: "false", Check: &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Bval{Bval: false}}}}}
			table.extraInfo = &api.SchemaExtra{Checks: []*planpb.CheckDef{original}, AutoIncrEpoch: 9, DefaultCharset: uint32(types.CharsetUTF8MB4Bin)}
			sourceDefs := engine.PlanColsToExeCols([]*planpb.ColDef{{Name: "pk", Typ: planpb.Type{Id: int32(types.T_int64)}}})
			reconstructed := newTxnTableWithItem(table.db, cache.TableItem{Name: "tbl", Defs: sourceDefs}, workspace.proc, table.eng)
			table.defs = reconstructed.defs
			originalVersion := table.version
			replacement := &planpb.TableDef{Name: "tbl", Cols: []*planpb.ColDef{{Name: "pk", Typ: planpb.Type{Id: int32(types.T_int64)}}}, DefaultCharset: uint32(types.CharsetUTF8)}
			if kind != "clear" {
				replacement.Checks = []*planpb.CheckDef{proto.Clone(original).(*planpb.CheckDef)}
				replacement.Checks[0].OriginSql = "true"
				replacement.Checks[0].Check.GetLit().Value = &planpb.Literal_Bval{Bval: true}
			}
			req := api.NewGuardedReplaceDefReq(7, 42, table.version, 1, 1, 1, replacement)
			requests := []*api.AlterTableReq{req}
			expectedChecks := replacement.Checks
			var renamedChecks []*planpb.CheckDef
			if kind == "rename" || kind == "table then column" || kind == "column then table" {
				renamedChecks = api.CloneExtra(&api.SchemaExtra{Checks: replacement.Checks}).Checks
				if kind != "rename" {
					renamedChecks[0].Name = "renamed_chk_1"
				}
				renamedChecks[0].OriginSql = "renamed > 0"
				expectedChecks = renamedChecks
			}
			renameTable := api.NewRenameTableReq(7, 42, "tbl", "renamed")
			if kind == "table rename" || kind == "table then column" {
				requests = append(requests, renameTable)
			}
			if renamedChecks != nil {
				requests = append(requests, api.NewRenameColumnReqWithChecks(7, 42, "pk", "renamed", 0, renamedChecks))
			}
			if kind == "column then table" {
				requests = append(requests, renameTable)
			}
			if kind == "table rename" {
				expectedChecks = api.CloneExtra(&api.SchemaExtra{Checks: replacement.Checks}).Checks
				expectedChecks[0].Name = "renamed_chk_1"
			}
			if kind == "stale version" {
				req.GetReplaceDef().ExpectedVersion++
				err := table.AlterTable(context.Background(), nil, requests)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
				require.Empty(t, workspace.restoreTxnTableFunc)
				require.True(t, proto.Equal(original, table.extraInfo.Checks[0]))
				return
			}
			// This real failure boundary is after publication and before catalog I/O.
			_, wantErr := defines.GetAccountId(context.Background())
			require.EqualError(t, table.AlterTable(context.Background(), nil, requests), wantErr.Error())
			require.Len(t, workspace.restoreTxnTableFunc, 1)
			require.Len(t, table.extraInfo.Checks, len(expectedChecks))
			for i, check := range expectedChecks {
				require.True(t, proto.Equal(check, table.extraInfo.Checks[i]))
			}
			require.Equal(t, uint32(types.CharsetUTF8), table.extraInfo.DefaultCharset)
			require.Equal(t, uint32(9), table.extraInfo.AutoIncrEpoch)
			if len(replacement.Checks) > 0 {
				replacement.Checks[0].Check.GetLit().Value = &planpb.Literal_Bval{Bval: false}
				require.True(t, table.extraInfo.Checks[0].Check.GetLit().GetBval(), "replacement request cannot mutate published CHECK")
			}
			if renamedChecks != nil {
				renamedChecks[0].Name = "mutated"
				renamedChecks[0].Check.GetLit().Value = &planpb.Literal_Bval{Bval: false}
				require.Equal(t, "renamed > 0", table.extraInfo.Checks[0].OriginSql)
				require.NotEqual(t, "mutated", table.extraInfo.Checks[0].Name)
				require.True(t, table.extraInfo.Checks[0].Check.GetLit().GetBval(), "rename request cannot mutate published CHECK")
			}
			op.EXPECT().EnterRollbackStmt()
			op.EXPECT().ExitRollbackStmt()
			// A catalog-backed ALTER can advance the version before a later
			// operation fails; rollback must restore the same generation.
			table.version++
			table.constraint = []byte{1}
			require.NoError(t, workspace.RollbackLastStatement(context.Background()))
			require.Empty(t, workspace.restoreTxnTableFunc)
			require.Equal(t, uint32(types.CharsetUTF8MB4Bin), table.extraInfo.DefaultCharset)
			require.Equal(t, uint32(9), table.extraInfo.AutoIncrEpoch)
			require.Equal(t, "tbl", table.tableName)
			require.Equal(t, originalVersion, table.version)
			require.Nil(t, table.constraint)
			columns, err := table.TableColumns(context.Background())
			require.NoError(t, err)
			require.Len(t, columns, 1)
			require.Equal(t, "pk", columns[0].Name)
			require.Len(t, table.GetTableDef(context.Background()).Checks, 1)
			require.True(t, proto.Equal(original, table.GetTableDef(context.Background()).Checks[0]))
		})
	}
}

func TestRenameTablePreservesReleasedCheckOrdinals(t *testing.T) {
	workspace := newTransactionWithActivePKTableForTest(t, "v")
	op := workspace.op.(*mock_frontend.MockTxnOperator)
	op.EXPECT().IsSnapOp().Return(false).AnyTimes()
	table := workspace.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	workspace.tableOps.addCreatedInTxn(table.tableId, 0)
	table.createSql = "create table db.tbl(v int check(v > 0), constraint __mo_chk_2 check(v < 10))"
	table.extraInfo = &api.SchemaExtra{Checks: []*planpb.CheckDef{
		{Name: "__mo_chk_1", OriginSql: "v > 0"},
		{Name: "__mo_chk_2", OriginSql: "v < 10"},
	}}
	first := api.NewRenameTableReq(7, table.tableId, "tbl", "mid")
	second := api.NewRenameTableReq(7, table.tableId, "mid", "renamed")

	// Stop at the catalog I/O boundary after both ordered requests are built.
	_, missingAccount := defines.GetAccountId(t.Context())
	require.EqualError(t, table.AlterTable(t.Context(), nil, []*api.AlterTableReq{first, second}), missingAccount.Error())
	require.Equal(t, "renamed", table.tableName)
	for _, checks := range [][]*planpb.CheckDef{table.extraInfo.Checks, first.GetRenameTable().Checks, second.GetRenameTable().Checks} {
		require.Len(t, checks, 2)
		require.Equal(t, uint32(1), checks[0].GeneratedNameOrdinal)
		require.Equal(t, "__mo_chk_1", checks[0].Name)
		require.Zero(t, checks[1].GeneratedNameOrdinal)
		require.Equal(t, "__mo_chk_2", checks[1].Name)
	}
	first.GetRenameTable().Checks[0].Name = "modified"
	require.Equal(t, "__mo_chk_1", table.extraInfo.Checks[0].Name)
	require.Equal(t, "__mo_chk_1", second.GetRenameTable().Checks[0].Name)
	require.Len(t, workspace.restoreTxnTableFunc, 1)
	workspace.restoreTxnTableFunc[0]()
	require.Equal(t, "tbl", table.tableName)
	require.Zero(t, table.extraInfo.Checks[0].GeneratedNameOrdinal)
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
	req := api.NewGuardedReplaceDefReq(7, 42, writer.version, 1, 1, 1, replacement)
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
	require.Equal(t, "pk", writer.GetTableDef(ctx).Cols[0].Name)
}

func TestInstantAddRollbackRestoresWorkspaceSchema(t *testing.T) {
	workspace := newTransactionWithActivePKTableForTest(t, "pk")
	op := workspace.op.(*mock_frontend.MockTxnOperator)
	op.EXPECT().IsSnapOp().Return(false).AnyTimes()
	workspace.deletedBlocks = &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}
	table := workspace.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	workspace.tableOps.addCreatedInTxn(table.tableId, 0)
	table.extraInfo = &api.SchemaExtra{NextColSeqnum: 4}
	old := &planpb.ColDef{Name: "pk", Typ: types.T_int64.ToType().PlanType()}
	table.defs = engine.PlanColsToExeCols([]*planpb.ColDef{old})
	table.seqnums, table.typs, table.version = []uint16{0}, []types.Type{types.T_int64.ToType()}, 7
	table.createSql = "create table tbl(pk bigint)"
	startingSQL := table.createSql
	added := &planpb.ColDef{
		Name: "tail", Seqnum: 4, Typ: types.T_int32.ToType().PlanType(),
		Default: &planpb.Default{NullAbility: true},
	}
	def := &planpb.TableDef{Name: "tbl", Cols: []*planpb.ColDef{old, added}, Createsql: "create table tbl(pk bigint, tail int)"}
	replace := api.NewGuardedReplaceDefReq(7, 42, table.version, 1, 1, 1, def)
	add := api.NewAddColumnDefReq(7, 42, added, 1)
	require.ErrorContains(t, table.AlterTable(t.Context(), nil, []*api.AlterTableReq{add}), "matching guarded replacement")
	require.Empty(t, workspace.restoreTxnTableFunc)
	// No account is attached, making catalog rewrite fail after metadata staging.
	_, want := defines.GetAccountId(t.Context())
	require.EqualError(t, table.AlterTable(t.Context(), nil, []*api.AlterTableReq{replace, add}), want.Error())
	require.True(t, features.IsSchemaEvolved(table.extraInfo.FeatureFlag))
	require.Equal(t, uint32(5), table.extraInfo.NextColSeqnum)
	require.Equal(t, def.Createsql, table.createSql)
	require.Nil(t, table.seqnums)
	require.Nil(t, table.typs)
	op.EXPECT().EnterRollbackStmt()
	op.EXPECT().ExitRollbackStmt()
	require.NoError(t, workspace.RollbackLastStatement(t.Context()))
	require.Zero(t, table.extraInfo.FeatureFlag)
	require.Equal(t, uint32(4), table.extraInfo.NextColSeqnum)
	require.Equal(t, []uint16{0}, table.seqnums)
	require.Equal(t, []types.Type{types.T_int64.ToType()}, table.typs)
	require.Equal(t, uint32(7), table.version)
	require.Equal(t, startingSQL, table.createSql)
	for _, col := range table.GetTableDef(t.Context()).Cols {
		require.NotEqual(t, "tail", col.Name)
	}
}

func TestPropSchemaExtraDoesNotDuplicateInStreamConfigs(t *testing.T) {
	extraBytes := string(api.MustMarshalTblExtra(&api.SchemaExtra{NextColSeqnum: 5}))
	def := &planpb.TableDef{
		Name:        "evolved",
		FeatureFlag: features.SchemaEvolved,
		Cols: []*planpb.ColDef{
			{Name: "id", Seqnum: 0, Typ: types.T_int32.ToType().PlanType()},
			{Name: "a", Seqnum: 4, Typ: types.T_int32.ToType().PlanType()},
		},
		Defs: []*planpb.TableDef_DefType{
			{
				Def: &planpb.TableDef_DefType_Properties{
					Properties: &planpb.PropertiesDef{
						Properties: []*planpb.Property{
							{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemOrdinaryRel},
							{Key: catalog.PropSchemaExtra, Value: extraBytes},
							{Key: "custom_key", Value: "custom_val"},
						},
					},
				},
			},
		},
	}

	// PlanDefToCstrDef must strip PropSchemaExtra from StreamConfigsDef (M4).
	cstr := engine.PlanDefToCstrDef(def)
	for _, ct := range cstr.Cts {
		if sc, ok := ct.(*engine.StreamConfigsDef); ok {
			for _, p := range sc.Configs {
				require.NotEqual(t, catalog.PropSchemaExtra, p.GetKey())
			}
		}
	}

	// AppendStreamConfigProperties must also ignore historical PropSchemaExtra
	// entries if read back from legacy persisted configs.
	filtered := catalog.AppendStreamConfigProperties(nil, []*planpb.Property{
		{Key: catalog.PropSchemaExtra, Value: extraBytes},
		{Key: "custom_key", Value: "custom_val"},
	})
	require.Len(t, filtered, 1)
	require.Equal(t, "custom_key", filtered[0].Key)

	// PlanDefsToExeDefs extracts NextColSeqnum and emits exactly one schema_extra.
	exeDefs, extra, err := engine.PlanDefsToExeDefs(def)
	require.NoError(t, err)
	require.Equal(t, uint32(5), extra.NextColSeqnum)
	schemaExtraCount := 0
	for _, d := range exeDefs {
		if pd, ok := d.(*engine.PropertiesDef); ok {
			for _, p := range pd.Properties {
				if p.Key == catalog.PropSchemaExtra {
					schemaExtraCount++
				}
			}
		}
	}
	require.Equal(t, 1, schemaExtraCount)
}
