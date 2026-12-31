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

package disttae

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestValidateAutoIncrEpochAdvance(t *testing.T) {
	require.NoError(t, validateAutoIncrEpochAdvance(0, 0))
	require.NoError(t, validateAutoIncrEpochAdvance(math.MaxUint32-1, 1))
	require.Error(t, validateAutoIncrEpochAdvance(math.MaxUint32, 1))
	require.Error(t, validateAutoIncrEpochAdvance(math.MaxUint32-1, 2))
}

func TestGenWriteReqsValidatesCreatedDatabaseCatalogWrites(t *testing.T) {
	t.Run("matching production tuple is encoded", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		addActiveDatabaseCreateForTest(txn, 7, "db", 42, 1)
		appendCreateDatabaseTupleForTest(t, txn, 7, "db", 42, 7, "db", false)

		reqs, err := genWriteReqs(context.Background(), txn)
		require.NoError(t, err)
		require.Len(t, reqs, 1)
		cmd := decodePrecommitWriteCmdForTest(t, reqs[0])
		require.Len(t, cmd.EntryList, 1)
		entry := cmd.EntryList[0]
		require.Equal(t, uint64(catalog.MO_CATALOG_ID), entry.DatabaseId)
		require.Equal(t, uint64(catalog.MO_DATABASE_ID), entry.TableId)
		bat, err := batch.ViewBinary(entry.Bat.Bytes())
		require.NoError(t, err)
		defer bat.Clean(txn.proc.Mp())
		require.Equal(t, uint64(42), vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[catalog.MO_DATABASE_DAT_ID_IDX], 0))
		require.Equal(t, "db", string(bat.Vecs[catalog.MO_DATABASE_DAT_NAME_IDX].GetBytesAt(0)))
		require.Equal(t, uint32(7), vector.GetFixedAtNoTypeCheck[uint32](bat.Vecs[catalog.MO_DATABASE_ACCOUNT_ID_IDX], 0))
	})

	for _, tc := range []struct {
		name         string
		tupleAccount uint32
		tupleName    string
		tupleID      uint64
		empty        bool
	}{
		{name: "empty tuple", tupleAccount: 7, tupleName: "db", tupleID: 42, empty: true},
		{name: "wrong tenant", tupleAccount: 8, tupleName: "db", tupleID: 42},
		{name: "wrong name", tupleAccount: 7, tupleName: "other", tupleID: 42},
		{name: "wrong database id", tupleAccount: 7, tupleName: "db", tupleID: 43},
	} {
		t.Run(tc.name+" fails closed", func(t *testing.T) {
			txn := newCatalogCreateTxnForTest(t)
			addActiveDatabaseCreateForTest(txn, 7, "db", 42, 1)
			appendCreateDatabaseTupleForTest(t, txn, tc.tupleAccount, tc.tupleName, tc.tupleID, 7, "db", tc.empty)

			reqs, err := genWriteReqs(context.Background(), txn)
			require.Nil(t, reqs)
			require.Error(t, err)
			require.Contains(t, err.Error(), "catalog insert is missing or inconsistent")
		})
	}

	t.Run("nil catalog batch fails closed", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		addActiveDatabaseCreateForTest(txn, 7, "db", 42, 1)
		txn.writes = append(txn.writes, Entry{
			typ: INSERT, databaseId: catalog.MO_CATALOG_ID, tableId: catalog.MO_DATABASE_ID,
			databaseName: catalog.MO_CATALOG, tableName: catalog.MO_DATABASE,
			note: noteForCreate(7, "db"), tnStore: catalogCreateTNStoreForTest(),
		})

		reqs, err := genWriteReqs(context.Background(), txn)
		require.Nil(t, reqs)
		require.Error(t, err)
	})

	t.Run("multiple databases are independently certified", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		addActiveDatabaseCreateForTest(txn, 7, "alpha", 41, 1)
		addActiveDatabaseCreateForTest(txn, 8, "beta", 42, 1)
		appendCreateDatabaseTupleForTest(t, txn, 7, "alpha", 41, 7, "alpha", false)
		appendCreateDatabaseTupleForTest(t, txn, 8, "beta", 42, 8, "beta", false)

		reqs, err := genWriteReqs(context.Background(), txn)
		require.NoError(t, err)
		require.Len(t, reqs, 1)
		require.Len(t, decodePrecommitWriteCmdForTest(t, reqs[0]).EntryList, 2)
	})

	t.Run("superseded create cannot certify recreated database id", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		addActiveDatabaseCreateForTest(txn, 7, "db", 41, 1)
		txn.databaseOps.addDeleteDatabase(genDatabaseKey(7, "db"), 2, 41)
		addActiveDatabaseCreateForTest(txn, 7, "db", 42, 3)
		appendCreateDatabaseTupleForTest(t, txn, 7, "db", 41, 7, "db", false)

		reqs, err := genWriteReqs(context.Background(), txn)
		require.Nil(t, reqs)
		require.Error(t, err)
		require.Contains(t, err.Error(), "id 42")
	})

	t.Run("create then drop is a valid net no-op", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		addActiveDatabaseCreateForTest(txn, 7, "db", 42, 1)
		txn.databaseOps.addDeleteDatabase(genDatabaseKey(7, "db"), 2, 42)
		require.Empty(t, txn.pendingCreatedDatabaseWrites())
	})

	t.Run("statement rollback removes create and tuple together", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		txn.isCCPRTxn = true
		txn.deletedBlocks = &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}
		txn.tableCache = new(sync.Map)
		txn.tableOps = newTableOps()
		txn.batchSelectList = make(map[*batch.Batch][]int64)
		txn.op.(*mock_frontend.MockTxnOperator).EXPECT().EnterRollbackStmt()
		txn.op.(*mock_frontend.MockTxnOperator).EXPECT().ExitRollbackStmt()
		addActiveDatabaseCreateForTest(txn, 7, "db", 42, 1)
		appendCreateDatabaseTupleForTest(t, txn, 7, "db", 42, 7, "db", false)
		txn.statementID = 1
		txn.offsets = []int{0}

		require.NoError(t, txn.RollbackLastStatement(context.Background()))
		require.Empty(t, txn.writes)
		require.Empty(t, txn.pendingCreatedDatabaseWrites())
		reqs, err := genWriteReqs(context.Background(), txn)
		require.NoError(t, err)
		require.Nil(t, reqs)
	})
}

func TestGenWriteReqsRequiresReportedTNShardForWrites(t *testing.T) {
	t.Run("DML", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		txn.haveDDL.Store(false)
		attrs := []string{"pk"}
		bat := newInt64BatchForTest(t, txn.proc, attrs, []int64{1})
		defer bat.Clean(txn.proc.Mp())
		_, err := txn.WriteBatch(INSERT, "", 1, 7, 42, "db", "tbl", bat, attrs, catalogCreateTNStoreForTest())
		require.NoError(t, err)

		reqs, err := genWriteReqs(context.Background(), txn)
		require.NoError(t, err)
		require.Len(t, reqs, 1)
		require.Len(t, decodePrecommitWriteCmdForTest(t, reqs[0]).EntryList, 1)

		txn.writes[0].tnStore.Shards = nil
		reqs, err = genWriteReqs(context.Background(), txn)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrServiceUnavailable), "%v", err)
		require.Empty(t, reqs)
		require.ErrorContains(t, err, "TN tn-test has no reported shard")

		txn.writes[0].bat.SetRowCount(0)
		reqs, err = genWriteReqs(context.Background(), txn)
		require.NoError(t, err)
		require.Empty(t, reqs)
	})

	t.Run("DDL", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		addActiveDatabaseCreateForTest(txn, 7, "db", 42, 1)
		appendCreateDatabaseTupleForTest(t, txn, 7, "db", 42, 7, "db", false)
		txn.writes[0].tnStore.Shards = nil

		reqs, err := genWriteReqs(context.Background(), txn)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrServiceUnavailable), "%v", err)
		require.Empty(t, reqs)
	})

	t.Run("no writes", func(t *testing.T) {
		txn := newCatalogCreateTxnForTest(t)
		reqs, err := genWriteReqs(context.Background(), txn)
		require.NoError(t, err)
		require.Empty(t, reqs)
	})
}

func newCatalogCreateTxnForTest(t *testing.T) *Transaction {
	t.Helper()
	proc := testutil.NewProc(t)
	beforeOffHeap, beforeOnHeap := proc.Mp().CurrNB(), proc.Mp().OnHeapCurrNB()
	txn := &Transaction{
		proc:            proc,
		databaseOps:     newDbOps(),
		tablesInVain:    make(map[uint64]int),
		batchSelectList: make(map[*batch.Batch][]int64),
	}
	txn.op = newWriteTxnOperatorForTest(t, txn)
	txn.haveDDL.Store(true)
	t.Cleanup(func() {
		cleanTxnWritesForTest(txn)
		txn.closeWorkspaceAllocation()
		require.Equal(t, beforeOffHeap, proc.Mp().CurrNB(), "release transaction fixture's off-heap allocations")
		require.Equal(t, beforeOnHeap, proc.Mp().OnHeapCurrNB(), "release transaction fixture's on-heap allocations")
	})
	return txn
}

func catalogCreateTNStoreForTest() DNStore {
	return DNStore{
		ServiceID:         "tn-test",
		TxnServiceAddress: "tn-test-address",
		Shards: []metadata.TNShard{{
			TNShardRecord: metadata.TNShardRecord{ShardID: 1},
			ReplicaID:     1,
		}},
	}
}

func addActiveDatabaseCreateForTest(txn *Transaction, accountID uint32, name string, databaseID uint64, statementID int) {
	txn.databaseOps.addCreateDatabase(
		genDatabaseKey(accountID, name), statementID,
		&txnDatabase{accountId: accountID, databaseId: databaseID, databaseName: name},
	)
}

func appendCreateDatabaseTupleForTest(t *testing.T, txn *Transaction, tupleAccountID uint32, tupleName string, tupleDatabaseID uint64, noteAccountID uint32, noteName string, empty bool) {
	t.Helper()
	packer := types.NewPacker()
	defer packer.Close()
	bat, err := catalog.GenCreateDatabaseTuple(
		"create database "+tupleName, tupleAccountID, 1, 1, tupleName, tupleDatabaseID, "", txn.proc.Mp(), packer,
	)
	require.NoError(t, err)
	defer bat.Clean(txn.proc.Mp())
	_, err = txn.WriteBatch(
		INSERT, noteForCreate(uint64(noteAccountID), noteName), catalog.System_Account,
		catalog.MO_CATALOG_ID, catalog.MO_DATABASE_ID, catalog.MO_CATALOG, catalog.MO_DATABASE,
		bat, catalog.MoDatabaseSchema, catalogCreateTNStoreForTest(),
	)
	require.NoError(t, err)
	if empty {
		txn.writes[len(txn.writes)-1].bat.SetRowCount(0)
	}
}

func decodePrecommitWriteCmdForTest(t *testing.T, req txnpb.TxnRequest) *api.PrecommitWriteCmd {
	t.Helper()
	require.NotNil(t, req.CNRequest)
	cmd := new(api.PrecommitWriteCmd)
	require.NoError(t, types.Decode(req.CNRequest.Payload, cmd))
	return cmd
}

func cleanTxnWritesForTest(txn *Transaction) {
	// The commit's terminal hook would give the payload buffer back.
	txn.releaseCommitPayload()
	for i := range txn.writes {
		if txn.writes[i].bat != nil {
			txn.writes[i].bat.Clean(txn.workspaceMP())
			txn.writes[i].bat = nil
		}
	}
}

func TestCommitRejectsReadOnlyWorkspaceWithActiveDatabaseCreate(t *testing.T) {
	txn := &Transaction{
		op:          newTxnOperatorForTest(t),
		databaseOps: newDbOps(),
	}
	txn.databaseOps.addCreateDatabase(
		genDatabaseKey(7, "db"),
		1,
		&txnDatabase{accountId: 7, databaseId: 42, databaseName: "db"},
	)
	txn.readOnly.Store(true)
	txn.haveDDL.Store(true)

	reqs, err := txn.Commit(context.Background())
	require.Nil(t, reqs)
	require.Error(t, err)
	require.Contains(t, err.Error(), "catalog insert is missing")
}

func TestGenWriteReqsRejectsMissingDatabaseCreate(t *testing.T) {
	txn := &Transaction{databaseOps: newDbOps()}
	txn.databaseOps.addCreateDatabase(
		genDatabaseKey(7, "db"),
		1,
		&txnDatabase{accountId: 7, databaseId: 42, databaseName: "db"},
	)
	txn.haveDDL.Store(true)

	reqs, err := genWriteReqs(context.Background(), txn)
	require.Nil(t, reqs)
	require.Error(t, err)
	require.Contains(t, err.Error(), "catalog insert is missing")
}

func TestTransactionAutoIncrEpochFenceCapabilityUsesTargetSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stores   []DNStore
		expected bool
	}{
		{name: "no target", expected: false},
		{name: "legacy target", stores: []DNStore{{ServiceID: "old"}}, expected: false},
		{name: "new target", stores: []DNStore{{ServiceID: "new", AutoIncrEpochFenceSupported: true}}, expected: true},
		{
			name: "mixed targets fail closed",
			stores: []DNStore{
				{ServiceID: "new", AutoIncrEpochFenceSupported: true},
				{ServiceID: "old"},
			},
			expected: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := &Transaction{tnStores: tc.stores}
			require.Equal(t, tc.expected, txn.SupportsAutoIncrEpochFence())
		})
	}
}

func TestPrecommitEntryCarriesAutoIncrEpoch(t *testing.T) {
	proc := testutil.NewProc(t)
	bat := newDeleteBatchForTest(t, proc, []int64{1})
	defer bat.Clean(proc.Mp())

	for _, tc := range []struct {
		name    string
		version uint32
		known   bool
	}{
		{name: "known", version: 7, known: true},
		{name: "known zero", version: 0, known: true},
		{name: "old cn compatibility", version: 0, known: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := toPBEntry(Entry{
				typ:                DELETE,
				tableId:            42,
				databaseId:         7,
				bat:                bat,
				autoIncrEpoch:      tc.version,
				autoIncrEpochKnown: tc.known,
				attrs:              []string{objectio.PhysicalAddr_Attr, "pk"},
			})
			require.NoError(t, err)

			data, err := encoded.Marshal()
			require.NoError(t, err)
			decoded := new(api.Entry)
			require.NoError(t, decoded.Unmarshal(data))
			require.Equal(t, tc.version, decoded.AutoIncrEpoch)
			require.Equal(t, tc.known, decoded.AutoIncrEpochKnown)
		})
	}
}

func TestRequiresAutoIncrEpochFenceCommit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		entries  []*api.Entry
		expected bool
	}{
		{name: "ordinary legacy write"},
		{name: "known zero remains rolling-upgrade compatible", entries: []*api.Entry{{AutoIncrEpochKnown: true}}},
		{name: "fenced DML requires guarded commit", entries: []*api.Entry{{AutoIncrEpochKnown: true, AutoIncrEpoch: 1}}, expected: true},
		{name: "unknown nonzero is legacy and rejected by new TN epoch validation", entries: []*api.Entry{{AutoIncrEpoch: 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, requiresAutoIncrEpochFenceCommit(tc.entries))
		})
	}
}

type recordingAutoIncrEpochFenceCommitter struct {
	client.TxnOperator
	required bool
}

func (op *recordingAutoIncrEpochFenceCommitter) RequireAutoIncrEpochFenceCommit() {
	op.required = true
}

func TestTransactionMarksAutoIncrEpochFenceBeforeWorkspaceFlush(t *testing.T) {
	op := &recordingAutoIncrEpochFenceCommitter{}
	txn := &Transaction{op: op}

	require.NoError(t, txn.requireAutoIncrEpochFenceCommit(0, true))
	require.False(t, op.required)
	require.NoError(t, txn.requireAutoIncrEpochFenceCommit(1, true))
	require.True(t, op.required)
}

type unsupportedAutoIncrEpochTxnOperator struct {
	client.TxnOperator
}

func TestAutoIncrEpochWritePathsRejectBeforeWorkspaceMutation(t *testing.T) {
	newTxn := func(t *testing.T) *Transaction {
		return &Transaction{
			op:   &unsupportedAutoIncrEpochTxnOperator{},
			proc: testutil.NewProc(t),
		}
	}

	t.Run("row", func(t *testing.T) {
		txn := newTxn(t)
		_, err := txn.writeBatchWithAutoIncrEpochKnown(
			context.Background(),
			INSERT, "", 1, 2, 3, "db", "tbl", nil, nil, DNStore{}, 1, true,
		)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err)
		require.Empty(t, txn.writes)
		require.Zero(t, txn.workspaceSize)
	})

	t.Run("file", func(t *testing.T) {
		txn := newTxn(t)
		err := txn.writeFileLockedWithAutoIncrEpochKnown(
			INSERT, 1, 2, 3, "db", "tbl", "file", nil, catalog.ObjectInsertAttrs, DNStore{}, 1, true,
		)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err)
		require.Empty(t, txn.writes)
		require.False(t, txn.hasS3Op.Load())
		require.Zero(t, txn.workspaceSize)
	})

	t.Run("skip transfer file", func(t *testing.T) {
		txn := newTxn(t)
		err := txn.writeFileLockedSkipTransferWithAutoIncrEpochKnown(
			INSERT, 1, 2, 3, "db", "tbl", "file", nil, catalog.ObjectInsertAttrs, DNStore{}, 1, true,
		)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err)
		require.Empty(t, txn.writes)
		require.False(t, txn.hasS3Op.Load())
		require.Zero(t, txn.workspaceSize)
	})
}

func TestWorkspaceFlushKeySeparatesAutoIncrEpochs(t *testing.T) {
	base := tableKey{accountId: 1, databaseId: 7, dbName: "db", name: "tbl"}
	batches := map[workspaceTableKey]int{
		{tableKey: base, autoIncrEpoch: 0, autoIncrEpochKnown: false}: 1,
		{tableKey: base, autoIncrEpoch: 0, autoIncrEpochKnown: true}:  1,
	}
	require.Len(t, batches, 2)
}

func TestWorkspaceFlushedTombstoneOwnership(t *testing.T) {
	mp := mpool.MustNewZero()
	rowID := types.RandomRowid()
	stats := objectio.NewObjectStatsWithObjectID(rowID.BorrowObjectID(), false, false, true)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_blob.ToType(), mp)
	defer bat.Clean(mp)
	require.NoError(t, vector.AppendBytes(bat.Vecs[0], stats[:], false, mp))
	bat.SetRowCount(1)

	var txn Transaction
	a := Entry{typ: DELETE, tableId: 1, fileName: "tombstone", bat: bat, attrs: catalog.ObjectDeleteAttrs}
	b := Entry{typ: DELETE, tableId: 2, fileName: "tombstone", bat: bat, attrs: catalog.ObjectDeleteAttrs}
	duplicate := a
	txn.accountWorkspaceEntryLocked(&a)
	txn.accountWorkspaceEntryLocked(&duplicate)
	txn.accountWorkspaceEntryLocked(&b)
	collect := func(tableID uint64) []objectio.ObjectStats {
		var result []objectio.ObjectStats
		txn.flushedTombstones.forEach(tableID, func(stats objectio.ObjectStats) {
			result = append(result, stats)
		})
		return result
	}
	require.Equal(t, []objectio.ObjectStats{*stats}, collect(1))
	require.Equal(t, []objectio.ObjectStats{*stats}, collect(2))
	require.Empty(t, collect(3))
	txn.unaccountWorkspaceEntryLocked(&duplicate)
	require.Equal(t, []objectio.ObjectStats{*stats}, collect(1))
	txn.unaccountWorkspaceEntryLocked(&a)
	require.Empty(t, collect(1))
	require.Equal(t, []objectio.ObjectStats{*stats}, collect(2))
	txn.unaccountWorkspaceEntryLocked(&b)
	require.Empty(t, collect(2))
}

func Test_BatchAllocNewRowIds(t *testing.T) {
	proc := testutil.NewProc(t)
	proc.Base.Lim.Size = 64 << 20

	t.Run("A", func(t *testing.T) {
		txn := Transaction{
			proc: proc,
		}

		defer txn.closeWorkspaceAllocation()
		txn.currentRowId.SetSegment(colexec.TxnWorkspaceSegment)

		for i := 0; i < 10; i++ {
			ll := rand.Intn(100) + 1
			vec, err := txn.batchAllocNewRowIds(ll)
			require.NoError(t, err)
			require.Equal(t, ll, vec.Length())

			rowIds := vector.MustFixedColNoTypeCheck[types.Rowid](vec)
			require.Equal(t, int(0), int(rowIds[0].GetRowOffset()))
			require.Equal(t, int(ll-1), int(rowIds[len(rowIds)-1].GetRowOffset()))

			vec.Free(txn.workspaceMP())
		}
	})

	t.Run("B", func(t *testing.T) {
		txn := Transaction{
			proc: proc,
		}

		defer txn.closeWorkspaceAllocation()
		txn.currentRowId.SetSegment(colexec.TxnWorkspaceSegment)

		ll := options.DefaultBlockMaxRows*11 + 1
		mm1 := make(map[types.Blockid]struct{})
		mm2 := make(map[types.Objectid]struct{})

		vec, err := txn.batchAllocNewRowIds(ll)
		require.NoError(t, err)
		require.Equal(t, ll, vec.Length())

		rowIds := vector.MustFixedColNoTypeCheck[types.Rowid](vec)
		for i := range rowIds {
			if i%options.DefaultBlockMaxRows == 0 {
				require.Equal(t, 0, int(rowIds[i].GetRowOffset()))
				if i > 0 {
					require.Equal(t, int(rowIds[i-1].GetBlockOffset()+1), int(rowIds[i].GetBlockOffset()))
					require.Equal(t, int(options.DefaultBlockMaxRows-1), int(rowIds[i-1].GetRowOffset()))
				}
			}

			mm1[*rowIds[i].BorrowBlockID()] = struct{}{}
			mm2[*rowIds[i].BorrowObjectID()] = struct{}{}
		}

		require.Equal(t, 12, len(mm1))
		require.Equal(t, 1, len(mm2))

		vec.Free(txn.workspaceMP())
	})

	t.Run("C", func(t *testing.T) {
		txn := Transaction{
			proc: proc,
		}

		defer txn.closeWorkspaceAllocation()
		txn.currentRowId.SetSegment(colexec.TxnWorkspaceSegment)

		ll := math.MaxUint16
		for i := 0; i < ll; i++ {
			err := txn.currentRowId.IncrObj()
			require.NoError(t, err)
		}

		for i := 0; i < ll; i++ {
			err := txn.currentRowId.IncrBlk()
			require.NoError(t, err)
		}

		_, err := txn.batchAllocNewRowIds(1)
		require.Error(t, err)
	})

	var deletedBlocks *deletedBlocks
	require.Equal(t, 0, deletedBlocks.size())
}

func TestWriteBatchRecordsPKCheckState(t *testing.T) {
	proc := testutil.NewProc(t)
	op := newTxnOperatorForTest(t)

	t.Run("insert without engine falls back", func(t *testing.T) {
		txn := &Transaction{proc: proc, op: op}
		bat := newInt64BatchForTest(t, proc, []string{"pk"}, []int64{1, 2})
		batAttrs := []string{"pk"}

		_, err := txn.WriteBatch(INSERT, "", 0, 1, 42, "db", "tbl", bat, batAttrs, DNStore{})
		require.NoError(t, err)
		require.Len(t, txn.writes, 1)
		require.False(t, txn.writes[0].pkCheckReady)
		require.Equal(t, -1, txn.writes[0].pkCheckPos)
		require.False(t, txn.writes[0].autoIncrEpochKnown)

		bat.Clean(proc.Mp())
	})

	t.Run("delete without engine falls back", func(t *testing.T) {
		txn := &Transaction{proc: proc, op: op}
		bat := newDeleteBatchForTest(t, proc, []int64{1})
		batAttrs := []string{objectio.PhysicalAddr_Attr, "pk"}

		_, err := txn.WriteBatch(DELETE, "", 0, 1, 42, "db", "tbl", bat, batAttrs, DNStore{})
		require.NoError(t, err)
		require.Len(t, txn.writes, 1)
		require.False(t, txn.writes[0].pkCheckReady)
		require.Equal(t, -1, txn.writes[0].pkCheckPos)

		bat.Clean(proc.Mp())
	})

	t.Run("insert with active pk table resolves position", func(t *testing.T) {
		txn := newTransactionWithActivePKTableForTest(t, "pk")
		bat := newInt64BatchForTest(t, txn.proc, []string{"pk"}, []int64{1, 2})
		batAttrs := []string{"pk"}

		_, err := txn.WriteBatch(INSERT, "", 1, 7, 42, "db", "tbl", bat, batAttrs, DNStore{})
		require.NoError(t, err)
		require.Len(t, txn.writes, 1)
		require.True(t, txn.writes[0].pkCheckReady)
		require.Equal(t, 1, txn.writes[0].pkCheckPos)

		bat.Clean(txn.proc.Mp())
	})

	t.Run("user write records planned AUTO_INCREMENT epoch", func(t *testing.T) {
		txn := newTransactionWithActivePKTableForTest(t, "pk")
		bat := newInt64BatchForTest(t, txn.proc, []string{"pk"}, []int64{1})
		batAttrs := []string{"pk"}

		_, err := txn.writeBatchWithAutoIncrEpoch(context.Background(), INSERT, "", 1, 7, 42, "db", "tbl", bat, batAttrs, DNStore{}, 7)
		require.NoError(t, err)
		require.Len(t, txn.writes, 1)
		require.Equal(t, uint32(7), txn.writes[0].autoIncrEpoch)
		require.True(t, txn.writes[0].autoIncrEpochKnown)

		bat.Clean(txn.proc.Mp())
	})

	t.Run("missing pk attr keeps legacy fallback", func(t *testing.T) {
		txn := newTransactionWithActivePKTableForTest(t, "pk")
		bat := newInt64BatchForTest(t, txn.proc, []string{"other"}, []int64{1, 2})
		batAttrs := []string{"other"}

		_, err := txn.WriteBatch(INSERT, "", 1, 7, 42, "db", "tbl", bat, batAttrs, DNStore{})
		require.NoError(t, err)
		require.Len(t, txn.writes, 1)
		require.False(t, txn.writes[0].pkCheckReady)
		require.Equal(t, -1, txn.writes[0].pkCheckPos)

		bat.Clean(txn.proc.Mp())
	})
}

func TestTransactionCheckDupUsesWriteEntryPKMetadata(t *testing.T) {
	t.Run("insert duplicate", func(t *testing.T) {
		txn := &Transaction{
			op:          newTxnOperatorForTest(t),
			tableOps:    newTableOps(),
			databaseOps: newDbOps(),
			writes: []Entry{
				{
					typ:          INSERT,
					tableId:      42,
					databaseId:   7,
					tableName:    "tbl",
					databaseName: "db",
					bat:          newInt64BatchForTest(t, testutil.NewProc(t), []string{"pk"}, []int64{1, 1}),
					pkCheckPos:   0,
					pkCheckReady: true,
					attrs:        []string{"pk"},
				},
			},
		}

		err := txn.checkDup(context.Background())
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	})

	t.Run("delete duplicate", func(t *testing.T) {
		proc := testutil.NewProc(t)
		txn := &Transaction{
			op:          newTxnOperatorForTest(t),
			tableOps:    newTableOps(),
			databaseOps: newDbOps(),
			writes: []Entry{
				{
					typ:          DELETE,
					tableId:      42,
					databaseId:   7,
					tableName:    "tbl",
					databaseName: "db",
					bat:          newDeleteBatchForTest(t, proc, []int64{3, 3}),
					pkCheckPos:   1,
					pkCheckReady: true,
					attrs:        []string{objectio.PhysicalAddr_Attr, "pk"},
				},
			},
		}

		err := txn.checkDup(context.Background())
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	})

	t.Run("no pk check and unique", func(t *testing.T) {
		proc := testutil.NewProc(t)
		txn := &Transaction{
			op:          newTxnOperatorForTest(t),
			tableOps:    newTableOps(),
			databaseOps: newDbOps(),
			writes: []Entry{
				{
					typ:          INSERT,
					tableId:      42,
					databaseId:   7,
					tableName:    "tbl",
					databaseName: "db",
					bat:          newInt64BatchForTest(t, proc, []string{"pk"}, []int64{1, 2}),
					pkCheckPos:   -1,
					pkCheckReady: true,
					attrs:        []string{"pk"},
				},
				{
					typ:          DELETE,
					tableId:      42,
					databaseId:   7,
					tableName:    "tbl",
					databaseName: "db",
					bat:          newDeleteBatchForTest(t, proc, []int64{4, 5}),
					pkCheckPos:   1,
					pkCheckReady: true,
					attrs:        []string{objectio.PhysicalAddr_Attr, "pk"},
				},
			},
		}

		require.NoError(t, txn.checkDup(context.Background()))
	})

	t.Run("out of range falls back to legacy", func(t *testing.T) {
		txn := newTransactionWithActivePKTableForTest(t, "pk")
		txn.writes = []Entry{
			{
				typ:          INSERT,
				accountId:    1,
				tableId:      42,
				databaseId:   7,
				tableName:    "tbl",
				databaseName: "db",
				bat:          newInt64BatchForTest(t, txn.proc, []string{"pk"}, []int64{9, 9}),
				pkCheckPos:   3,
				pkCheckReady: true,
				attrs:        []string{"pk"},
			},
		}

		err := txn.checkDup(context.Background())
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	})

	t.Run("legacy insert with rowid duplicate", func(t *testing.T) {
		txn := newTransactionWithActivePKTableForTest(t, "pk")
		txn.writes = []Entry{
			{
				typ:          INSERT,
				accountId:    1,
				tableId:      42,
				databaseId:   7,
				tableName:    "tbl",
				databaseName: "db",
				bat:          newInsertBatchWithRowIDForTest(t, txn.proc, []int64{8, 8}),
				pkCheckReady: false,
				attrs:        []string{objectio.PhysicalAddr_Attr, "pk"},
			},
		}

		err := txn.checkDup(context.Background())
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	})

	t.Run("legacy delete duplicate", func(t *testing.T) {
		txn := newTransactionWithActivePKTableForTest(t, "pk")
		txn.writes = []Entry{
			{
				typ:          DELETE,
				accountId:    1,
				tableId:      42,
				databaseId:   7,
				tableName:    "tbl",
				databaseName: "db",
				bat:          newDeleteBatchForTest(t, txn.proc, []int64{6, 6}),
				pkCheckReady: false,
				attrs:        []string{objectio.PhysicalAddr_Attr, "pk"},
			},
		}

		err := txn.checkDup(context.Background())
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	})

	t.Run("legacy delete without pk vector", func(t *testing.T) {
		txn := newTransactionWithActivePKTableForTest(t, "pk")
		txn.writes = []Entry{
			{
				typ:          DELETE,
				accountId:    1,
				tableId:      42,
				databaseId:   7,
				tableName:    "tbl",
				databaseName: "db",
				bat:          newInt64BatchForTest(t, txn.proc, []string{"pk"}, []int64{1}),
				pkCheckReady: false,
				attrs:        []string{"pk"},
			},
		}

		require.NoError(t, txn.checkDup(context.Background()))
	})
}

func TestAdjustUpdateOrderLockedUsesAdjustedWriteOffset(t *testing.T) {
	t.Run("in range stale offset", func(t *testing.T) {
		txn := &Transaction{
			statementID:       1,
			adjustWriteOffset: 1,
			writes: []Entry{
				{typ: INSERT, tableId: 99},
				{typ: INSERT, tableId: 1},
				{typ: DELETE, tableId: 1},
				{typ: INSERT, tableId: 2, fileName: "flushed"},
			},
		}

		require.NotPanics(t, func() {
			require.NoError(t, txn.adjustUpdateOrderLocked(2))
		})

		require.Len(t, txn.writes, 4)
		require.Equal(t, INSERT, txn.writes[0].typ)
		require.Equal(t, uint64(99), txn.writes[0].tableId)
		require.Equal(t, DELETE, txn.writes[1].typ)
		require.Equal(t, INSERT, txn.writes[2].typ)
		require.Equal(t, INSERT, txn.writes[3].typ)
	})

	t.Run("out of range stale offset", func(t *testing.T) {
		txn := &Transaction{
			statementID:       1,
			adjustWriteOffset: 1,
			writes: []Entry{
				{typ: INSERT, tableId: 99},
				{typ: INSERT, tableId: 1},
				{typ: DELETE, tableId: 1},
			},
		}

		require.NotPanics(t, func() {
			require.NoError(t, txn.adjustUpdateOrderLocked(4))
		})

		require.Len(t, txn.writes, 3)
		require.Equal(t, INSERT, txn.writes[0].typ)
		require.Equal(t, uint64(99), txn.writes[0].tableId)
		require.Equal(t, DELETE, txn.writes[1].typ)
		require.Equal(t, INSERT, txn.writes[2].typ)
	})
}

func TestTransactionGetTableNilGuards(t *testing.T) {
	txn := &Transaction{}

	_, err := txn.getTable(context.Background(), 0, "db", "tbl")
	require.Error(t, err)
	require.Contains(t, err.Error(), "disttae txn engine is nil")

	txn.engine = &Engine{}
	_, err = txn.getTable(nil, 0, "db", "tbl")
	require.Error(t, err)
	require.Contains(t, err.Error(), "disttae table lookup context is nil")

	_, err = txn.getTable(context.Background(), 0, "db", "tbl")
	require.Error(t, err)
	require.Contains(t, err.Error(), "disttae txn operator is nil")
}

func TestTxnTableWriteTnPartitionHonorsCanceledContext(t *testing.T) {
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	txn.tnStores = []DNStore{{}}
	tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	require.NotNil(t, tbl)
	tbl.extraInfo = &api.SchemaExtra{}
	bat := newDeleteBatchForTest(t, txn.proc, []int64{1})
	batAttrs := []string{objectio.PhysicalAddr_Attr, "pk"}
	defer bat.Clean(txn.proc.Mp())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := tbl.writeTnPartition(ctx, bat, batAttrs)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, txn.writes)
}

func TestTxnTableDeleteHonorsCanceledContext(t *testing.T) {
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	txn.op.(*mock_frontend.MockTxnOperator).EXPECT().IsSnapOp().Return(false)
	txn.tnStores = []DNStore{{}}
	tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	require.NotNil(t, tbl)
	tbl.extraInfo = &api.SchemaExtra{}
	bat := newDeleteBatchForTest(t, txn.proc, []int64{1})
	batAttrs := []string{objectio.PhysicalAddr_Attr, "pk"}
	defer bat.Clean(txn.proc.Mp())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := tbl.Delete(ctx, bat, batAttrs, "")
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, txn.writes)
}

func TestResolvePKCheckPosForWriteEarlyExit(t *testing.T) {
	txn := &Transaction{}

	pos, ready, err := txn.resolvePKCheckPosForWrite(context.Background(), INSERT, 0, "db", "tbl", 1, nil, nil)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, -1, pos)

	proc := testutil.NewProc(t)
	bat := newInt64BatchForTest(t, proc, []string{"pk"}, []int64{1})
	batAttrs := []string{"pk"}

	pos, ready, err = txn.resolvePKCheckPosForWrite(context.Background(), ALTER, 0, "db", "tbl", 1, bat, batAttrs)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, -1, pos)

	pos, ready, err = txn.resolvePKCheckPosForWrite(context.Background(), INSERT, 0, "db", "tbl", catalog.MO_TABLES_ID, bat, batAttrs)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, -1, pos)

	pos, ready, err = txn.resolvePKCheckPosForWrite(context.Background(), INSERT, 0, "db", "tbl", 42, bat, batAttrs)
	require.NoError(t, err)
	require.False(t, ready)
	require.Equal(t, -1, pos)
}

func TestMergeTxnWorkspaceKeepsCatalogBeforeDependentData(t *testing.T) {
	proc := testutil.NewProc(t)
	txn := &Transaction{
		op:          newTxnOperatorForTest(t),
		proc:        proc,
		tableOps:    newTableOps(),
		databaseOps: newDbOps(),
	}

	const (
		dbID            = uint64(7)
		criticalTableID = uint64(5768603)
	)

	defer func() {
		for i := range txn.writes {
			if txn.writes[i].bat != nil {
				txn.releaseWorkspaceEntryBatchLocked(i)
			}
		}
	}()

	// Interleave two multi-batch tables. The two tables use the same numeric
	// ID in different databases to check the complete physical identity.
	for i := 0; i < 30; i++ {
		database, tableID := dbID, uint64(1000+i)
		switch i {
		case 0, 2:
			tableID = 1000
		case 1, 3:
			database, tableID = dbID+1, 1000
		}
		appendWorkspaceEntryForTest(t, txn, Entry{
			typ:          INSERT,
			tableId:      tableID,
			databaseId:   database,
			tableName:    "t",
			databaseName: "db",
			bat:          newInsertBatchWithRowIDForTest(t, proc, []int64{int64(i)}),
			attrs:        []string{objectio.PhysicalAddr_Attr, "pk"},
		})
	}

	appendWorkspaceEntryForTest(t, txn, Entry{
		typ:          INSERT,
		tableId:      catalog.MO_TABLES_ID,
		databaseId:   catalog.MO_CATALOG_ID,
		tableName:    catalog.MO_TABLES,
		databaseName: catalog.MO_CATALOG,
		note:         noteForCreate(criticalTableID, "critical"),
		bat:          newInt64BatchForTest(t, proc, []string{"pk"}, []int64{1}),
		attrs:        []string{"pk"},
	})
	appendWorkspaceEntryForTest(t, txn, Entry{
		typ:          INSERT,
		tableId:      criticalTableID,
		databaseId:   dbID,
		tableName:    "critical",
		databaseName: "db",
		bat:          newInsertBatchWithRowIDForTest(t, proc, []int64{100}),
		attrs:        []string{objectio.PhysicalAddr_Attr, "pk"},
	})

	require.NoError(t, txn.mergeTxnWorkspaceLocked(context.Background()))
	require.Equal(t, []int64{0, 2}, vector.MustFixedColNoTypeCheck[int64](txn.writes[0].bat.Vecs[1]))
	require.Equal(t, []int64{1, 3}, vector.MustFixedColNoTypeCheck[int64](txn.writes[1].bat.Vecs[1]))

	createIdx, dataIdx := -1, -1
	for i, e := range txn.writes {
		if e.tableId == catalog.MO_TABLES_ID && e.note == noteForCreate(criticalTableID, "critical") {
			createIdx = i
		}
		if e.tableId == criticalTableID {
			dataIdx = i
		}
	}
	require.NotEqual(t, -1, createIdx)
	require.NotEqual(t, -1, dataIdx)
	require.Less(t, createIdx, dataIdx)
}

func TestMergeTxnWorkspaceDeduplicatesDeleteSelections(t *testing.T) {
	proc := testutil.NewProc(t)
	bat := newInsertBatchWithRowIDForTest(t, proc, []int64{10, 20, 30, 40})
	batAttrs := []string{objectio.PhysicalAddr_Attr, "pk"}
	txn := &Transaction{
		proc:            proc,
		deletedBlocks:   &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)},
		batchSelectList: make(map[*batch.Batch][]int64),
	}
	appendWorkspaceEntryForTest(t, txn, Entry{
		typ:        INSERT,
		tableId:    42,
		databaseId: 7,
		bat:        bat,
		attrs:      batAttrs,
	})
	defer txn.releaseWorkspaceEntryBatchLocked(0)

	// Two internal delete passes select the same rows. Their raw event count
	// equals the batch row count, but only half of the rows are deleted.
	txn.addBatchSelectionsLocked(bat, []int64{1, 3})
	txn.addBatchSelectionsLocked(bat, []int64{1, 3})
	require.Equal(t, []int64{1, 3}, txn.batchSelectList[bat])

	require.NoError(t, txn.mergeTxnWorkspaceLocked(context.Background()))
	require.Equal(t, 2, bat.RowCount())
	require.Equal(t, []int64{10, 30}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[1]))
	require.Equal(t, 2, txn.approximateInMemInsertCnt)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())
}

func TestIssue25589RollbackLastStatementRestoresWorkspaceAccounting(t *testing.T) {
	proc := testutil.NewProc(t)
	op := newTxnOperatorForTest(t)
	op.EXPECT().EnterRollbackStmt()
	op.EXPECT().ExitRollbackStmt()
	txn := &Transaction{
		op:              op,
		proc:            proc,
		tablesInVain:    map[uint64]int{42: 1, 43: 0},
		tableCache:      new(sync.Map),
		tableOps:        newTableOps(),
		databaseOps:     newDbOps(),
		batchSelectList: make(map[*batch.Batch][]int64),
		deletedBlocks:   &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)},
		isCCPRTxn:       true,
	}

	committed := newInsertBatchWithRowIDForTest(t, proc, []int64{1, 2})
	rolledBack := newInsertBatchWithRowIDForTest(t, proc, []int64{3, 4, 5})
	rolledBackDelete := newDeleteBatchForTest(t, proc, []int64{1, 2})
	appendWorkspaceEntryForTest(t, txn, Entry{typ: INSERT, databaseId: 7, tableId: 42, bat: committed, attrs: []string{objectio.PhysicalAddr_Attr, "pk"}})
	appendWorkspaceEntryForTest(t, txn, Entry{typ: INSERT, databaseId: 7, tableId: 42, bat: rolledBack, attrs: []string{objectio.PhysicalAddr_Attr, "pk"}})
	appendWorkspaceEntryForTest(t, txn, Entry{typ: DELETE, databaseId: 7, tableId: 42, bat: rolledBackDelete, attrs: []string{objectio.PhysicalAddr_Attr, "pk"}})
	txn.statementID = 1
	txn.offsets = []int{1}
	require.True(t, txn.IsTableDeletedAtTxnClose(42))
	require.True(t, txn.IsTableDeletedAtTxnClose(43))

	require.NoError(t, txn.RollbackLastStatement(context.Background()))
	require.False(t, txn.IsTableDeletedAtTxnClose(42))
	require.True(t, txn.IsTableDeletedAtTxnClose(43))
	require.Len(t, txn.writes, 1)
	require.Same(t, committed, txn.writes[0].bat)
	require.Equal(t, uint64(committed.Size()), txn.workspaceSize)
	require.Equal(t, uint64(committed.Size()), txn.approximateInMemInsertSize)
	require.Equal(t, committed.RowCount(), txn.approximateInMemInsertCnt)
	require.Zero(t, txn.approximateInMemDeleteCnt)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())

	txn.releaseWorkspaceEntryBatchLocked(0)
}

func TestIssue25589MergeTxnWorkspaceRestoresAccountingForTablesInVain(t *testing.T) {
	proc := testutil.NewProc(t)
	bat := newInsertBatchWithRowIDForTest(t, proc, []int64{1, 2, 3})
	txn := &Transaction{
		proc:            proc,
		tablesInVain:    map[uint64]int{42: 1},
		batchSelectList: make(map[*batch.Batch][]int64),
		deletedBlocks:   &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)},
	}
	appendWorkspaceEntryForTest(t, txn, Entry{typ: INSERT, databaseId: 7, tableId: 42, bat: bat, attrs: []string{objectio.PhysicalAddr_Attr, "pk"}})

	require.NoError(t, txn.mergeTxnWorkspaceLocked(context.Background()))
	require.Nil(t, txn.writes[0].bat)
	require.Zero(t, txn.workspaceSize)
	require.Zero(t, txn.approximateInMemInsertSize)
	require.Zero(t, txn.approximateInMemInsertCnt)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())
}

func TestIssue25589MergeTxnWorkspaceRestoresAccountingAfterShrink(t *testing.T) {
	proc := testutil.NewProc(t)
	bat := newInsertBatchWithRowIDForTest(t, proc, []int64{1, 2, 3, 4})
	txn := &Transaction{
		proc:            proc,
		tablesInVain:    make(map[uint64]int),
		batchSelectList: map[*batch.Batch][]int64{bat: {1, 3}},
		deletedBlocks:   &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)},
	}
	appendWorkspaceEntryForTest(t, txn, Entry{typ: INSERT, databaseId: 7, tableId: 42, bat: bat, attrs: []string{objectio.PhysicalAddr_Attr, "pk"}})

	require.NoError(t, txn.mergeTxnWorkspaceLocked(context.Background()))
	require.Equal(t, 2, bat.RowCount())
	require.Equal(t, uint64(bat.Size()), txn.workspaceSize)
	require.Equal(t, uint64(bat.Size()), txn.approximateInMemInsertSize)
	require.Equal(t, bat.RowCount(), txn.approximateInMemInsertCnt)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())

	txn.releaseWorkspaceEntryBatchLocked(0)
}

func TestIssue25589MergeTxnWorkspacePreservesAccountingWhenCombiningBatches(t *testing.T) {
	proc := testutil.NewProc(t)
	txn := &Transaction{
		proc:            proc,
		tablesInVain:    make(map[uint64]int),
		batchSelectList: make(map[*batch.Batch][]int64),
		deletedBlocks:   &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)},
	}
	txn.currentRowId.SetSegment(colexec.TxnWorkspaceSegment)

	for i := 0; i < 30; i++ {
		appendWorkspaceEntryForTest(t, txn, Entry{
			typ:        INSERT,
			databaseId: 7,
			tableId:    42,
			bat:        newInsertBatchWithRowIDForTest(t, proc, []int64{int64(i)}),
			attrs:      []string{objectio.PhysicalAddr_Attr, "pk"},
		})
	}

	require.NoError(t, txn.mergeTxnWorkspaceLocked(context.Background()))
	// Merge no longer self-compacts (failure-atomic admission, issue
	// #25590): the statement callers run this right after the fallible
	// dump; here nothing is dumped.
	txn.compactNilWorkspaceSlotsLocked()
	require.Len(t, txn.writes, 1)
	require.Equal(t, 30, txn.writes[0].bat.RowCount())
	require.Equal(t, uint64(txn.writes[0].bat.Size()), txn.workspaceSize)
	require.Equal(t, uint64(txn.writes[0].bat.Size()), txn.approximateInMemInsertSize)
	require.Equal(t, 30, txn.approximateInMemInsertCnt)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())

	txn.releaseWorkspaceEntryBatchLocked(0)
}

func TestIssue25589DumpInsertRestoresWorkspaceAccounting(t *testing.T) {
	colexec.NewServer("")
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
	require.NotNil(t, tbl)
	tbl.tableDef.Cols[0].Typ = pbplan.Type{Id: int32(types.T_int64)}
	txn.tnStores = []DNStore{{}}
	txn.batchSelectList = make(map[*batch.Batch][]int64)
	txn.tablesInVain = make(map[uint64]int)
	txn.deletedBlocks = &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)}
	txn.cnObjsSummary = make(map[uint64]map[types.Objectid]Summary)
	txn.currentRowId.SetSegment(colexec.TxnWorkspaceSegment)
	appendWorkspaceEntryForTest(t, txn, Entry{
		typ:          INSERT,
		accountId:    1,
		databaseId:   7,
		tableId:      42,
		databaseName: "db",
		tableName:    "tbl",
		bat:          newInsertBatchWithRowIDForTest(t, txn.proc, []int64{1, 2, 3}),
		attrs:        []string{objectio.PhysicalAddr_Attr, "pk"},
	})

	fs, err := colexec.GetSharedFSFromProc(txn.proc)
	require.NoError(t, err)
	var pkCount int
	txn.Lock()
	err = txn.dumpInsertBatchLocked(context.Background(), fs, 0, &pkCount)
	txn.Unlock()
	require.NoError(t, err)
	require.Equal(t, 3, pkCount)
	require.Zero(t, txn.approximateInMemInsertSize)
	require.Zero(t, txn.approximateInMemInsertCnt)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())

	for i := range txn.writes {
		txn.releaseWorkspaceEntryBatchLocked(i)
	}
}

func TestIssue25589SoftDeleteObjectUsesWorkspaceAccounting(t *testing.T) {
	proc := testutil.NewProc(t)
	txn := &Transaction{
		proc:            proc,
		tnStores:        []DNStore{{}},
		batchSelectList: make(map[*batch.Batch][]int64),
	}
	op := newTxnOperatorForTestWithWorkspace(t, txn)
	op.EXPECT().IsSnapOp().Return(false)
	txn.op = op
	tbl := &txnTable{
		accountId: 1,
		tableId:   42,
		tableName: "tbl",
		extraInfo: &api.SchemaExtra{},
		db: &txnDatabase{
			op:           op,
			databaseId:   7,
			databaseName: "db",
		},
	}
	rowID := types.RandomRowid()

	require.NoError(t, tbl.SoftDeleteObject(
		context.Background(),
		rowID.BorrowObjectID(),
		false,
	))
	require.Len(t, txn.writes, 1)
	require.Equal(t, SOFT_DELETE_OBJECT, txn.writes[0].typ)
	require.Equal(t, uint64(txn.writes[0].bat.Size()), txn.workspaceSize)
	require.Zero(t, txn.approximateInMemInsertSize)
	require.Zero(t, txn.approximateInMemInsertCnt)
	require.Zero(t, txn.approximateInMemDeleteCnt)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())

	txn.releaseWorkspaceEntryBatchLocked(0)
}

func TestResolvePKCheckPosForWriteWithActiveTxnTable(t *testing.T) {
	txn := newTransactionWithActivePKTableForTest(t, "pk")

	pos, ready, err := txn.resolvePKCheckPosForWrite(
		context.Background(),
		INSERT,
		1,
		"db",
		"tbl",
		42,
		newInt64BatchForTest(t, txn.proc, []string{"pk"}, []int64{1}),
		[]string{"pk"},
	)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, 0, pos)

	pos, ready, err = txn.resolvePKCheckPosForWrite(
		context.Background(),
		INSERT,
		1,
		"db",
		"tbl",
		42,
		newInt64BatchForTest(t, txn.proc, []string{"PK"}, []int64{1}),
		[]string{"PK"},
	)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, 0, pos)

	pos, ready, err = txn.resolvePKCheckPosForWrite(
		context.Background(),
		DELETE,
		1,
		"db",
		"tbl",
		42,
		newDeleteBatchForTest(t, txn.proc, []int64{1}),
		[]string{objectio.PhysicalAddr_Attr, "pk"},
	)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, 1, pos)

	pos, ready, err = txn.resolvePKCheckPosForWrite(
		context.Background(),
		INSERT,
		1,
		"db",
		"tbl",
		42,
		newInt64BatchForTest(t, txn.proc, []string{"other"}, []int64{1}),
		[]string{"other"},
	)
	require.NoError(t, err)
	require.False(t, ready)
	require.Equal(t, -1, pos)
}

func TestWriteFileLockedMarksPKCheckReady(t *testing.T) {
	proc := testutil.NewProc(t)
	txn := &Transaction{proc: proc}
	bat := newInt64BatchForTest(t, proc, []string{"pk"}, []int64{1})
	batAttrs := []string{"pk"}

	err := txn.WriteFileLocked(ALTER, 0, 1, 2, "db", "tbl", "file", bat, batAttrs, DNStore{})
	require.NoError(t, err)
	require.Len(t, txn.writes, 1)
	require.True(t, txn.writes[0].pkCheckReady)
	require.Equal(t, -1, txn.writes[0].pkCheckPos)

	bat.Clean(proc.Mp())
	txn.writes[0].bat.Clean(txn.workspaceMP())
}

func newTxnOperatorForTest(t *testing.T) *mock_frontend.MockTxnOperator {
	return newWriteTxnOperatorForTest(t, nil)
}

// Workspace inserts sample the transaction snapshot. Keep the default on
// write fixtures only so it cannot shadow a reader's explicit expectation.
func newWriteTxnOperatorForTest(t testing.TB, workspace client.Workspace) *mock_frontend.MockTxnOperator {
	t.Helper()
	op := newTxnOperatorForTestWithWorkspace(t, workspace)
	op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	return op
}

func newTxnOperatorForTestWithWorkspace(
	t testing.TB,
	workspace client.Workspace,
) *mock_frontend.MockTxnOperator {
	t.Helper()
	ctrl := gomock.NewController(t)
	op := mock_frontend.NewMockTxnOperator(ctrl)
	op.EXPECT().Txn().Return(txnpb.TxnMeta{ID: []byte("txn-test")}).AnyTimes()

	op.EXPECT().Status().Return(txnpb.TxnStatus_Active).AnyTimes()
	op.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
	return op
}

func newTransactionWithActivePKTableForTest(
	t testing.TB,
	pkName string,
) *Transaction {
	t.Helper()
	return newTransactionWithActivePKTableAt(t, pkName, timestamp.Timestamp{})
}

func newTransactionWithActivePKTableAt(t testing.TB, pkName string, snapshot timestamp.Timestamp) *Transaction {
	t.Helper()
	proc := testutil.NewProc(t)
	txn := &Transaction{
		proc:        proc,
		engine:      &Engine{},
		tableOps:    newTableOps(),
		databaseOps: newDbOps(),
	}
	op := newTxnOperatorForTestWithWorkspace(t, txn)
	op.EXPECT().SnapshotTS().Return(snapshot).AnyTimes()
	txn.op = op

	db := &txnDatabase{
		op:           op,
		databaseId:   7,
		databaseName: "db",
	}
	txn.databaseOps.addCreateDatabase(genDatabaseKey(1, "db"), 0, db)
	txn.tableOps.addCreateTable(
		genTableKey(1, "tbl", 7, "db"),
		0,
		&txnTable{
			accountId: 1,
			tableId:   42,
			tableName: "tbl",
			db:        db,
			tableDef: &pbplan.TableDef{
				Cols: []*pbplan.ColDef{
					{Name: pkName},
				},
				Pkey: &pbplan.PrimaryKeyDef{
					PkeyColName: pkName,
				},
			},
		},
	)
	return txn
}

// TestCheckPKDupSkipsNulls verifies that checkPKDup correctly skips NULL
// values per SQL standard (NULL != NULL), preventing false duplicate errors.
func TestCheckPKDupSkipsNulls(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()

	t.Run("int64_all_nulls_no_dup", func(t *testing.T) {
		// All NULLs should never produce a duplicate
		pk := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, int64(0), true, mp))
		require.NoError(t, vector.AppendFixed(pk, int64(0), true, mp))
		require.NoError(t, vector.AppendFixed(pk, int64(0), true, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup, "all-NULL rows must not report duplicate")
		require.Empty(t, m, "NULL rows must not be added to the map")
		pk.Free(mp)
	})

	t.Run("int64_mixed_nulls_and_values", func(t *testing.T) {
		// Two NULLs + two distinct values: no duplicate
		pk := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, int64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, int64(2), false, mp))
		require.NoError(t, vector.AppendFixed(pk, int64(0), true, mp)) // NULL

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 4)
		require.False(t, dup, "NULLs should be skipped, 1 and 2 are distinct")
		require.Len(t, m, 2, "only non-NULL values should be in the map")
		pk.Free(mp)
	})

	t.Run("int64_real_dup_among_nulls", func(t *testing.T) {
		// Real duplicate among NULLs should still be caught
		pk := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, int64(0), true, mp))  // NULL
		require.NoError(t, vector.AppendFixed(pk, int64(1), false, mp)) // dup!

		m := make(map[any]bool)
		dup, entry := checkPKDup(m, pk, 0, 3)
		require.True(t, dup, "real duplicate 1 must be caught")
		require.Contains(t, entry, "1")
		pk.Free(mp)
	})

	t.Run("varchar_nulls_no_dup", func(t *testing.T) {
		// String type NULLs should be skipped
		pk := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(pk, []byte("hello"), false, mp))
		require.NoError(t, vector.AppendBytes(pk, nil, true, mp)) // NULL
		require.NoError(t, vector.AppendBytes(pk, nil, true, mp)) // NULL
		require.NoError(t, vector.AppendBytes(pk, []byte("world"), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 4)
		require.False(t, dup, "NULLs should be skipped for varchar")
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("varchar_null_empty_string_no_collision", func(t *testing.T) {
		// NULL and empty string "" are different: NULL is skipped, "" is a value
		pk := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(pk, nil, true, mp))         // NULL
		require.NoError(t, vector.AppendBytes(pk, []byte(""), false, mp)) // empty string
		require.NoError(t, vector.AppendBytes(pk, nil, true, mp))         // NULL

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup, "NULL and empty string must not collide")
		require.Len(t, m, 1, "only the empty string should be in the map")
		pk.Free(mp)
	})

	t.Run("partial_range_with_nulls", func(t *testing.T) {
		// Test start/count range with NULLs
		pk := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, int64(10), false, mp))
		require.NoError(t, vector.AppendFixed(pk, int64(0), true, mp)) // NULL at pos 1
		require.NoError(t, vector.AppendFixed(pk, int64(20), false, mp))
		require.NoError(t, vector.AppendFixed(pk, int64(0), true, mp)) // NULL at pos 3

		// Check only range [1,3) — NULL at 1, value 20 at 2
		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 1, 2)
		require.False(t, dup)
		require.Len(t, m, 1, "only pos 2 (value 20) should be in map")
		pk.Free(mp)
	})

	t.Run("array_float32_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_array_float32.ToType(), mp)
		require.NoError(t, vector.AppendArray(pk, []float32{1.0, 2.0}, false, mp))
		require.NoError(t, vector.AppendArray(pk, []float32{0}, true, mp))         // NULL
		require.NoError(t, vector.AppendArray(pk, []float32{1.0, 2.0}, false, mp)) // dup!

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.True(t, dup, "real duplicate array should be caught")
		pk.Free(mp)
	})

	t.Run("array_float32_all_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_array_float32.ToType(), mp)
		require.NoError(t, vector.AppendArray(pk, []float32{0}, true, mp))
		require.NoError(t, vector.AppendArray(pk, []float32{0}, true, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 2)
		require.False(t, dup, "all-NULL arrays must not report duplicate")
		require.Empty(t, m)
		pk.Free(mp)
	})

	t.Run("array_float64_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_array_float64.ToType(), mp)
		require.NoError(t, vector.AppendArray(pk, []float64{1.0}, false, mp))
		require.NoError(t, vector.AppendArray(pk, []float64{0}, true, mp)) // NULL
		require.NoError(t, vector.AppendArray(pk, []float64{2.0}, false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup, "NULLs should be skipped for float64 arrays")
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	// Narrow vector element types must be handled (not hit the default panic).
	// These columns are rejected as primary keys at DDL admission, but checkPKDup
	// still handles them defensively so it degrades to normal dedup, never panics.
	t.Run("array_int8_dup_and_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_array_int8.ToType(), mp)
		require.NoError(t, vector.AppendArray(pk, []int8{1, 2, 3}, false, mp))
		require.NoError(t, vector.AppendArray(pk, []int8{0}, true, mp)) // NULL
		require.NoError(t, vector.AppendArray(pk, []int8{1, 2, 3}, false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.True(t, dup, "duplicate int8 array must be caught, NULL skipped")
		pk.Free(mp)
	})

	t.Run("array_uint8_distinct", func(t *testing.T) {
		pk := vector.NewVec(types.T_array_uint8.ToType(), mp)
		require.NoError(t, vector.AppendArray(pk, []uint8{0, 1, 2, 3}, false, mp))
		require.NoError(t, vector.AppendArray(pk, []uint8{255, 254, 0, 128}, false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 2)
		require.False(t, dup, "distinct uint8 arrays must not report duplicate")
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("array_bf16_dup", func(t *testing.T) {
		pk := vector.NewVec(types.T_array_bf16.ToType(), mp)
		require.NoError(t, vector.AppendArray(pk, []types.BF16{types.BF16FromFloat32(1.5), types.BF16FromFloat32(2.5)}, false, mp))
		require.NoError(t, vector.AppendArray(pk, []types.BF16{types.BF16FromFloat32(1.5), types.BF16FromFloat32(2.5)}, false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 2)
		require.True(t, dup, "duplicate bf16 array must be caught")
		pk.Free(mp)
	})

	t.Run("array_float16_distinct", func(t *testing.T) {
		pk := vector.NewVec(types.T_array_float16.ToType(), mp)
		require.NoError(t, vector.AppendArray(pk, []types.Float16{types.Float16FromFloat32(1), types.Float16FromFloat32(2)}, false, mp))
		require.NoError(t, vector.AppendArray(pk, []types.Float16{types.Float16FromFloat32(3), types.Float16FromFloat32(4)}, false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 2)
		require.False(t, dup, "distinct f16 arrays must not report duplicate")
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("bool_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_bool.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, true, false, mp))
		require.NoError(t, vector.AppendFixed(pk, false, true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, false, false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("int8_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_int8.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, int8(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, int8(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, int8(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("int16_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_int16.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, int16(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, int16(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, int16(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("int32_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, int32(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, int32(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, int32(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("uint8_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_uint8.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, uint8(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, uint8(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, uint8(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("uint16_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_uint16.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, uint16(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, uint16(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, uint16(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("uint32_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_uint32.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, uint32(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, uint32(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, uint32(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("uint64_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_uint64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, uint64(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, uint64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, uint64(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("float32_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_float32.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, float32(1.0), false, mp))
		require.NoError(t, vector.AppendFixed(pk, float32(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, float32(2.0), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("float64_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_float64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, float64(1.0), false, mp))
		require.NoError(t, vector.AppendFixed(pk, float64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, float64(2.0), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("date_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_date.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, types.Date(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, types.Date(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, types.Date(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("datetime_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_datetime.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, types.Datetime(100), false, mp))
		require.NoError(t, vector.AppendFixed(pk, types.Datetime(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, types.Datetime(200), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("uuid_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_uuid.ToType(), mp)
		u1 := types.Uuid{1}
		u2 := types.Uuid{2}
		require.NoError(t, vector.AppendFixed(pk, u1, false, mp))
		require.NoError(t, vector.AppendFixed(pk, types.Uuid{}, true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, u2, false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("decimal64_nulls", func(t *testing.T) {
		tp := types.T_decimal64.ToType()
		tp.Scale = 2
		pk := vector.NewVec(tp, mp)
		require.NoError(t, vector.AppendFixed(pk, types.Decimal64(100), false, mp))
		require.NoError(t, vector.AppendFixed(pk, types.Decimal64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, types.Decimal64(200), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("decimal128_nulls", func(t *testing.T) {
		tp := types.T_decimal128.ToType()
		tp.Scale = 2
		pk := vector.NewVec(tp, mp)
		d1 := types.Decimal128{B0_63: 100, B64_127: 0}
		d2 := types.Decimal128{B0_63: 200, B64_127: 0}
		require.NoError(t, vector.AppendFixed(pk, d1, false, mp))
		require.NoError(t, vector.AppendFixed(pk, types.Decimal128{}, true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, d2, false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("timestamp_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_timestamp.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, types.Timestamp(100), false, mp))
		require.NoError(t, vector.AppendFixed(pk, types.Timestamp(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, types.Timestamp(200), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("time_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_time.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, types.Time(100), false, mp))
		require.NoError(t, vector.AppendFixed(pk, types.Time(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, types.Time(200), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("enum_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_enum.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, types.Enum(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, types.Enum(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, types.Enum(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})

	t.Run("bit_nulls", func(t *testing.T) {
		pk := vector.NewVec(types.T_bit.ToType(), mp)
		require.NoError(t, vector.AppendFixed(pk, uint64(1), false, mp))
		require.NoError(t, vector.AppendFixed(pk, uint64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(pk, uint64(2), false, mp))

		m := make(map[any]bool)
		dup, _ := checkPKDup(m, pk, 0, 3)
		require.False(t, dup)
		require.Len(t, m, 2)
		pk.Free(mp)
	})
}

// TestDupVectorWithoutNulls tests the extracted helper that filters NULLs
// and duplicates the vector for safe InplaceSort.
func TestDupVectorWithoutNulls(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()

	t.Run("no_nulls", func(t *testing.T) {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(v, int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(v, int64(2), false, mp))

		out, err := dupVectorWithoutNulls(v, mp)
		require.NoError(t, err)
		require.Equal(t, 2, out.Length())
		require.False(t, out.HasNull())
		out.Free(mp)
		v.Free(mp)
	})

	t.Run("some_nulls", func(t *testing.T) {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(v, int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(v, int64(0), true, mp)) // NULL
		require.NoError(t, vector.AppendFixed(v, int64(2), false, mp))
		require.NoError(t, vector.AppendFixed(v, int64(0), true, mp)) // NULL

		out, err := dupVectorWithoutNulls(v, mp)
		require.NoError(t, err)
		require.Equal(t, 2, out.Length())
		require.False(t, out.HasNull())
		out.Free(mp)
		v.Free(mp)
	})

	t.Run("all_nulls", func(t *testing.T) {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(v, int64(0), true, mp))
		require.NoError(t, vector.AppendFixed(v, int64(0), true, mp))

		out, err := dupVectorWithoutNulls(v, mp)
		require.NoError(t, err)
		require.Equal(t, 0, out.Length())
		out.Free(mp)
		v.Free(mp)
	})

	t.Run("varchar_with_nulls", func(t *testing.T) {
		v := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(v, []byte("hello"), false, mp))
		require.NoError(t, vector.AppendBytes(v, nil, true, mp)) // NULL
		require.NoError(t, vector.AppendBytes(v, []byte("world"), false, mp))

		out, err := dupVectorWithoutNulls(v, mp)
		require.NoError(t, err)
		require.Equal(t, 2, out.Length())
		require.False(t, out.HasNull())
		out.Free(mp)
		v.Free(mp)
	})
}

func TestDupVectorWithoutNullsLeavesSealedStatementOwner(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()

	for _, tc := range []struct {
		name      string
		withNulls bool
	}{
		{name: "no nulls"},
		{name: "with nulls", withNulls: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry, err := mpool.NewAllocationAccountRegistry(1, 8)
			require.NoError(t, err)
			account, err := registry.Open(1 << 20)
			require.NoError(t, err)
			selection, err := mp.WithAccount(
				account,
				mpool.AllocationOwner(1),
				mpool.AllocationSite(1),
				mpool.AllocationCapacityClassDefault,
			)
			require.NoError(t, err)
			source := vector.NewVec(types.T_int64.ToType(), selection)
			require.NoError(t, vector.AppendFixed(source, int64(1), false, selection))
			if tc.withNulls {
				require.NoError(t, vector.AppendFixed(source, int64(0), true, selection))
			}
			require.NoError(t, vector.AppendFixed(source, int64(2), false, selection))

			used := account.Seal().Used
			require.NotZero(t, used)
			out, err := dupVectorWithoutNulls(source, mp)
			require.NoError(t, err)
			require.Equal(t, used, account.Snapshot().Used)
			require.Equal(t, []int64{1, 2}, vector.MustFixedColWithTypeCheck[int64](out))

			out.Free(mp)
			source.Free(selection)
			require.Zero(t, account.Snapshot().Used)
			_, err = registry.Finalize(account)
			require.NoError(t, err)
		})
	}
}

func newInt64BatchForTest(
	t *testing.T,
	proc *process.Process,
	attrs []string,
	cols ...[]int64,
) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(len(cols))
	for i, vals := range cols {
		vec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixedList(vec, vals, nil, proc.Mp()))
		bat.Vecs[i] = vec
	}
	bat.SetRowCount(len(cols[0]))
	return bat
}

func newDeleteBatchForTest(
	t *testing.T,
	proc *process.Process,
	pks []int64,
) *batch.Batch {
	t.Helper()
	rowids := make([]types.Rowid, len(pks))
	for i := range rowids {
		rowids[i] = types.RandomRowid()
	}

	bat := batch.NewWithSize(2)

	rowidVec := vector.NewVec(types.T_Rowid.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(rowidVec, rowids, nil, proc.Mp()))
	bat.Vecs[0] = rowidVec

	pkVec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(pkVec, pks, nil, proc.Mp()))
	bat.Vecs[1] = pkVec

	bat.SetRowCount(len(pks))
	return bat
}

func newInsertBatchWithRowIDForTest(
	t *testing.T,
	proc *process.Process,
	pks []int64,
) *batch.Batch {
	t.Helper()
	rowids := make([]types.Rowid, len(pks))
	for i := range rowids {
		rowids[i] = types.RandomRowid()
	}

	bat := batch.NewWithSize(2)

	rowidVec := vector.NewVec(types.T_Rowid.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(rowidVec, rowids, nil, proc.Mp()))
	bat.Vecs[0] = rowidVec

	pkVec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(pkVec, pks, nil, proc.Mp()))
	bat.Vecs[1] = pkVec

	bat.SetRowCount(len(pks))
	return bat
}

// TestConcurrentCheckPKDup verifies that checkPKDup works correctly when
// called concurrently with different vectors, each containing NULLs.
// This simulates the real production path where multiple INSERT txns
// perform PK duplicate checking concurrently.
func TestConcurrentCheckPKDup(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()

	const numGoroutines = 8
	const rowsPerGoroutine = 50

	var wg sync.WaitGroup
	errors := make(chan error, numGoroutines)
	results := make(chan bool, numGoroutines)

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()

			pk := vector.NewVec(types.T_int64.ToType(), mp)
			for i := 0; i < rowsPerGoroutine; i++ {
				isNull := (i % 5) == 0 // 20% NULLs
				if isNull {
					vector.AppendFixed(pk, int64(0), true, mp)
				} else {
					// Unique values per goroutine
					vector.AppendFixed(pk, int64(goroutineID*1000+i), false, mp)
				}
			}
			defer pk.Free(mp)

			m := make(map[any]bool)
			dup, _ := checkPKDup(m, pk, 0, rowsPerGoroutine)
			results <- dup
			if dup {
				errors <- moerr.NewInternalErrorNoCtxf("unexpected duplicate in goroutine %d", goroutineID)
			}
		}(g)
	}

	wg.Wait()
	close(errors)
	close(results)

	for err := range errors {
		t.Errorf("concurrent checkPKDup error: %v", err)
	}

	// All goroutines should report no duplicates
	for dup := range results {
		require.False(t, dup, "no duplicates expected with unique values per goroutine")
	}
}

// TestConcurrentCheckPKDup_RealDupWithNulls ensures that concurrent
// checkPKDup calls correctly detect real duplicates even when NULLs
// are present, but never flag NULLs as duplicates of each other.
func TestConcurrentCheckPKDup_RealDupWithNulls(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()

	const numGoroutines = 4
	var wg sync.WaitGroup
	dupDetected := make(chan bool, numGoroutines)

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			pk := vector.NewVec(types.T_int64.ToType(), mp)
			// [1, NULL, 2, NULL, 1] — contains real dup (1 appears twice)
			vector.AppendFixed(pk, int64(1), false, mp)
			vector.AppendFixed(pk, int64(0), true, mp)
			vector.AppendFixed(pk, int64(2), false, mp)
			vector.AppendFixed(pk, int64(0), true, mp)
			vector.AppendFixed(pk, int64(1), false, mp) // dup!
			defer pk.Free(mp)

			m := make(map[any]bool)
			dup, _ := checkPKDup(m, pk, 0, 5)
			dupDetected <- dup
		}()
	}

	wg.Wait()
	close(dupDetected)

	for dup := range dupDetected {
		require.True(t, dup, "real duplicate (value=1) must be detected even with NULLs present")
	}
}

// TestDupVectorWithoutNulls_ConcurrentSafety verifies that dupVectorWithoutNulls
// produces independent copies safe for concurrent InplaceSort.
func TestDupVectorWithoutNulls_ConcurrentSafety(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()

	// Original vector with NULLs
	orig := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(orig, int64(30), false, mp))
	require.NoError(t, vector.AppendFixed(orig, int64(0), true, mp))
	require.NoError(t, vector.AppendFixed(orig, int64(10), false, mp))
	require.NoError(t, vector.AppendFixed(orig, int64(0), true, mp))
	require.NoError(t, vector.AppendFixed(orig, int64(20), false, mp))
	defer orig.Free(mp)

	const numGoroutines = 4
	var wg sync.WaitGroup

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			dup, err := dupVectorWithoutNulls(orig, mp)
			require.NoError(t, err)
			defer dup.Free(mp)

			require.Equal(t, 3, dup.Length(), "should have 3 non-NULL values")
			require.False(t, dup.HasNull(), "filtered vector should have no NULLs")

			// InplaceSort on the copy should not corrupt original
			require.NoError(t, dup.InplaceSort(mp))
		}()
	}

	wg.Wait()

	// Original should be unchanged
	require.Equal(t, 5, orig.Length())
	require.True(t, orig.HasNull())
}

// TestSnapshotWriteOffset_NormalPath verifies that the normal (non-reentrant)
// code path still works with correct locking.
func TestSnapshotWriteOffset_NormalPath(t *testing.T) {
	t.Run("Update", func(t *testing.T) {
		txn := &Transaction{
			writes: []Entry{{}, {}, {}, {}},
		}
		txn.UpdateSnapshotWriteOffset()
		require.Equal(t, 4, txn.GetSnapshotWriteOffset())
	})

	t.Run("Get", func(t *testing.T) {
		txn := &Transaction{}
		txn.snapshotWriteOffset.Store(99)
		offset := txn.GetSnapshotWriteOffset()
		require.Equal(t, 99, offset)
	})
}

// TestSnapshotWriteOffset_BlocksWhenAnotherGoroutineHoldsLock verifies that
// a non-holder goroutine blocks on Lock() instead of bypassing it. Run with
// -race.
func TestSnapshotWriteOffset_BlocksWhenAnotherGoroutineHoldsLock(t *testing.T) {
	txn := &Transaction{
		writes: make([]Entry, 3),
	}

	locked := make(chan struct{})
	blocking := make(chan struct{})
	holderFinished := make(chan struct{})

	go func() {
		txn.Lock()
		close(locked)
		// Signal that we're about to wait; the Sleep gives the main goroutine
		// time to reach Lock(). This is a best-effort synchronization and a
		// false test pass is acceptable (the test would still prove
		// UpdateSnapshotWriteOffset returns the correct final offset).
		close(blocking)
		time.Sleep(200 * time.Millisecond)
		txn.writes = txn.writes[:1]
		close(holderFinished)
		txn.Unlock()
	}()

	<-locked
	<-blocking
	txn.UpdateSnapshotWriteOffset()
	<-holderFinished

	require.Equal(t, 1, txn.GetSnapshotWriteOffset(),
		"non-holder must capture offset after holder's mutation")
}

// TestSnapshotWriteOffset_ConcurrentAccess verifies that concurrent accessor
// calls from many goroutines are race-free. Run with -race.
func TestSnapshotWriteOffset_ConcurrentAccess(t *testing.T) {
	txn := &Transaction{
		writes: make([]Entry, 10),
	}
	txn.snapshotWriteOffset.Store(5)

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			offset := txn.GetSnapshotWriteOffset()
			require.GreaterOrEqual(t, offset, 0)
			txn.UpdateSnapshotWriteOffset()
		}()
	}

	wg.Wait()
	require.Equal(t, 10, txn.GetSnapshotWriteOffset())
}

// enableReenterSnapshotOffsetFault turns on the fault that makes getTable
// simulate the internal-SQL leg of the issue #25557 deadlock chain (locking
// the transaction and capturing the workspace write offset) and then fail
// with an injected error.
func enableReenterSnapshotOffsetFault(t *testing.T) {
	fault.Enable()
	t.Cleanup(func() {
		// Fault injection is a process-level global switch. Removing the
		// fault point alone does not turn it off; subsequent tests would
		// run with injection still active, causing order-dependent
		// failures.
		fault.Disable()
	})
	rmFault, err := objectio.SimpleInject(objectio.FJ_CNReenterSnapshotOffsetOnGetTable)
	require.NoError(t, err)
	t.Cleanup(rmFault)
}

// enableRogueUpdateOnGetTableFault turns on the iarg=2 variant of the fault:
// besides the internal-SQL simulation, getTable performs a rogue
// UpdateSnapshotWriteOffset — a statement-boundary advance the fixed
// internal SQL never does — and then fails with the injected error.
func enableRogueUpdateOnGetTableFault(t *testing.T) {
	fault.Enable()
	t.Cleanup(func() {
		fault.Disable()
	})
	require.NoError(t, fault.AddFaultPoint(
		context.Background(), objectio.FJ_CNReenterSnapshotOffsetOnGetTable,
		":::", "echo", 2, "", false))
	t.Cleanup(func() {
		_, _ = fault.RemoveFaultPoint(
			context.Background(), objectio.FJ_CNReenterSnapshotOffsetOnGetTable)
	})
}

// newDumpableTxnForTest builds a minimal Transaction whose workspace holds
// one user-table INSERT entry that dumpBatchLocked will try to flush,
// reaching getTable. The zero-valued engine config (all thresholds 0)
// guarantees the entry is not skipped.
func newDumpableTxnForTest(t *testing.T) *Transaction {
	proc := testutil.NewProc(t)
	txn := &Transaction{
		proc:   proc,
		engine: &Engine{},
		writes: []Entry{
			{
				typ:          INSERT,
				accountId:    0,
				tableId:      42, // must not be a catalog table id
				databaseId:   7,
				tableName:    "tbl",
				databaseName: "db",
				bat:          newInt64BatchForTest(t, proc, []string{"pk"}, []int64{1, 2}),
				attrs:        []string{"pk"},
			},
		},
	}
	t.Cleanup(func() {
		// If the dump aborts before consuming the entries, their batches
		// are still owned by the workspace; release them here.
		for i := range txn.writes {
			if txn.writes[i].bat != nil {
				txn.writes[i].bat.Clean(txn.workspaceMP())
			}
		}
	})
	return txn
}

// requireBoundaryUntouched asserts that the internal SQL simulated inside
// the dump did not advance the statement boundary: boundary advances are
// statement-boundary actions, and an advance during a dump can cover
// workspace entries the compaction is about to rewrite.
func requireBoundaryUntouched(t *testing.T, txn *Transaction) {
	t.Helper()
	require.Equal(t, 0, txn.GetSnapshotWriteOffset(),
		"internal SQL must not advance snapshotWriteOffset")
}

// TestIssue25557_DumpBatchReentrantGetTableDoesNotDeadlock covers the
// original issue #25557 entry point:
//
//	txnTable.Write -> dumpBatch [acquires txn.Lock()]
//	  -> dumpBatchLocked -> dumpInsertBatchLocked -> getTable
//	    -> internal SQL -> NewCompile [locks the workspace]
//
// The fault point makes the internal-SQL leg deterministic. Before the fix
// the internal SQL re-entered txn.Lock() on the same goroutine and
// self-deadlocked.
func TestIssue25557_DumpBatchReentrantGetTableDoesNotDeadlock(t *testing.T) {
	enableReenterSnapshotOffsetFault(t)
	txn := newDumpableTxnForTest(t)
	preDumpLen := len(txn.writes)

	errCh := make(chan error, 1)
	go func() {
		errCh <- txn.dumpBatch(context.Background(), 0)
	}()

	select {
	case err := <-errCh:
		// The injected error proves getTable was reached and the simulated
		// internal SQL locked the workspace instead of deadlocking.
		require.ErrorContains(t, err, "reenter snapshot write offset")
		requireBoundaryUntouched(t, txn)
		require.Len(t, txn.writes, preDumpLen,
			"an aborted dump must leave the workspace untouched")
	case <-time.After(10 * time.Second):
		t.Fatal("dumpBatch deadlocked when getTable ran the internal-SQL " +
			"leg with txn.Lock held")
	}
}

// TestIssue25557_LockedDumpInsertBatchReentrantGetTableDoesNotDeadlock covers
// the locked entry points that call dumpBatchLocked directly without going
// through the dumpBatch wrapper (IncrStatementID, commit):
//
//	IncrStatementID [acquires txn.Lock()]
//	  -> dumpBatchLocked -> dumpInsertBatchLocked -> getTable
//	    -> internal SQL -> NewCompile [locks the workspace]
//
// This is the reproducer shape from the PR #25560 review: a fix scoped to
// the dumpBatch wrapper does not cover this path.
func TestIssue25557_LockedDumpInsertBatchReentrantGetTableDoesNotDeadlock(t *testing.T) {
	enableReenterSnapshotOffsetFault(t)
	txn := newDumpableTxnForTest(t)
	preDumpLen := len(txn.writes)

	fs, err := colexec.GetSharedFSFromProc(txn.proc)
	require.NoError(t, err)

	errCh := make(chan error, 1)
	go func() {
		txn.Lock()
		defer txn.Unlock()
		var pkCount int
		errCh <- txn.dumpInsertBatchLocked(
			context.Background(), fs, 0, &pkCount)
	}()

	select {
	case err := <-errCh:
		require.ErrorContains(t, err, "reenter snapshot write offset")
		requireBoundaryUntouched(t, txn)
		require.Len(t, txn.writes, preDumpLen,
			"an aborted dump must leave the workspace untouched")
	case <-time.After(10 * time.Second):
		t.Fatal("dumpInsertBatchLocked deadlocked when getTable ran the " +
			"internal-SQL leg with txn.Lock held")
	}
}

// TestIssue25557_DumpDeleteBatchReentrantGetTableDoesNotDeadlock covers the
// delete flush path, which has the same getTable -> internal SQL shape as
// the insert path.
func TestIssue25557_DumpDeleteBatchReentrantGetTableDoesNotDeadlock(t *testing.T) {
	enableReenterSnapshotOffsetFault(t)

	proc := testutil.NewProc(t)
	txn := &Transaction{
		proc:   proc,
		engine: &Engine{},
		writes: []Entry{
			{
				typ:          DELETE,
				accountId:    0,
				tableId:      42, // must not be a catalog table id
				databaseId:   7,
				tableName:    "tbl",
				databaseName: "db",
				bat:          newDeleteBatchForTest(t, proc, []int64{1, 2}),
				attrs:        []string{objectio.PhysicalAddr_Attr, "pk"},
			},
		},
	}
	t.Cleanup(func() {
		for i := range txn.writes {
			if txn.writes[i].bat != nil {
				txn.writes[i].bat.Clean(txn.workspaceMP())
			}
		}
	})
	preDumpLen := len(txn.writes)

	fs, err := colexec.GetSharedFSFromProc(txn.proc)
	require.NoError(t, err)

	errCh := make(chan error, 1)
	go func() {
		txn.Lock()
		defer txn.Unlock()
		errCh <- txn.dumpDeleteBatchLocked(context.Background(), fs, 0)
	}()

	select {
	case err := <-errCh:
		require.ErrorContains(t, err, "reenter snapshot write offset")
		requireBoundaryUntouched(t, txn)
		require.Len(t, txn.writes, preDumpLen,
			"an aborted dump must leave the workspace untouched")
	case <-time.After(10 * time.Second):
		t.Fatal("dumpDeleteBatchLocked deadlocked when getTable ran the " +
			"internal-SQL leg with txn.Lock held")
	}
}

// TestIssue25557_RogueBoundaryAdvanceCapturesConsistentState pins down the
// defense-in-depth property of the resolution window: even if some code did
// advance the statement boundary inside the window (which the fixed internal
// SQL never does — simulated here by the iarg=2 fault variant), it can only
// capture a consistent pre-compaction workspace, because the dump does not
// mutate txn.writes before the window closes.
func TestIssue25557_RogueBoundaryAdvanceCapturesConsistentState(t *testing.T) {
	enableRogueUpdateOnGetTableFault(t)
	txn := newDumpableTxnForTest(t)
	preDumpLen := len(txn.writes)

	errCh := make(chan error, 1)
	go func() {
		errCh <- txn.dumpBatch(context.Background(), 0)
	}()

	select {
	case err := <-errCh:
		require.ErrorContains(t, err, "reenter snapshot write offset")
		require.Equal(t, preDumpLen, txn.GetSnapshotWriteOffset(),
			"a boundary advanced inside the window must cover the complete "+
				"pre-dump workspace")
		require.Len(t, txn.writes, preDumpLen)
		// the captured boundary must be safe for every reader
		seen := 0
		txn.ForEachTableWrites(7, 42, txn.GetSnapshotWriteOffset(), func(Entry) {
			seen++
		})
		require.Equal(t, preDumpLen, seen)
	case <-time.After(10 * time.Second):
		t.Fatal("dumpBatch deadlocked on the rogue-update fault variant")
	}
}

// TestForEachTableWrites_StaleOffsetBeyondLengthIsSafe verifies the
// defensive bounds check: an offset captured before a workspace compaction
// may exceed the current length of txn.writes and must not panic.
func TestForEachTableWrites_StaleOffsetBeyondLengthIsSafe(t *testing.T) {
	txn := &Transaction{
		writes: []Entry{
			{databaseId: 7, tableId: 42},
		},
	}

	seen := 0
	require.NotPanics(t, func() {
		txn.ForEachTableWrites(7, 42, 3, func(Entry) {
			seen++
		})
	})
	require.Equal(t, 1, seen)
}

func TestTableCreationViewExpiresWithStatementRollback(t *testing.T) {
	txn := &Transaction{tableOps: newTableOps()}
	require.False(t, txn.IsTableCreatedInTxn(11))
	txn.tableOps.addCreatedInTxn(11, 1)
	txn.tableOps.addCreatedInTxn(12, 2)
	require.True(t, txn.IsTableCreatedInTxn(12))
	txn.tableOps.rollbackLastStatement(2)
	require.False(t, txn.IsTableCreatedInTxn(12), "aborted generation loses its certificate")
	require.True(t, txn.IsTableCreatedInTxn(11), "earlier logical generation remains owned")
	txn.tableOps.rollbackLastStatement(1)
	require.False(t, txn.IsTableCreatedInTxn(11))
}

func TestComposeAlterColumnRenames(t *testing.T) {
	rename := func(seq uint32, oldName, newName string) *api.AlterTableReq {
		return api.NewRenameColumnReqWithChecks(1, 2, oldName, newName, seq, nil)
	}
	for _, tc := range []struct {
		name string
		reqs []*api.AlterTableReq
		want map[string]string
	}{
		{
			name: "single",
			reqs: []*api.AlterTableReq{api.NewUpdateCommentReq(1, 2, "comment"), rename(0, "a", "x")},
			want: map[string]string{"a": "x"},
		},
		{
			name: "distinct visible columns share a hidden column",
			reqs: []*api.AlterTableReq{
				rename(0, "a", "x"), rename(8, "key_ab", "key_xb"),
				rename(1, "b", "y"), rename(8, "key_xb", "key_xy"),
			},
			want: map[string]string{"a": "x", "b": "y", "key_ab": "key_xy"},
		},
		{
			name: "one visible column renamed twice",
			reqs: []*api.AlterTableReq{
				rename(0, "a", "x"), rename(8, "key_ab", "key_xb"),
				rename(0, "x", "y"), rename(8, "key_xb", "key_yb"),
			},
			want: map[string]string{"a": "y", "key_ab": "key_yb"},
		},
		{
			name: "reuse an old name while swapping two columns",
			reqs: []*api.AlterTableReq{
				rename(0, "a", "tmp"), rename(1, "b", "a"), rename(0, "tmp", "b"),
			},
			want: map[string]string{"a": "b", "b": "a"},
		},
		{
			name: "reuse an intermediate name for a different column",
			reqs: []*api.AlterTableReq{
				rename(0, "a", "tmp"), rename(0, "tmp", "x"),
				rename(1, "b", "tmp"), rename(1, "tmp", "y"),
			},
			want: map[string]string{"a": "x", "b": "y"},
		},
		{
			name: "round trip",
			reqs: []*api.AlterTableReq{rename(0, "a", "tmp"), rename(0, "tmp", "a")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, composeAlterColumnRenames(tc.reqs))
		})
	}
}

func TestAlterTransferPreservesPartialDeletes(t *testing.T) {
	txn, _ := newIssue26796Txn(t)
	issue26796InsertBatch(t, txn, 7, 3, 9, 12)
	txn.Lock()
	defer txn.Unlock()
	txn.addBatchSelectionsLocked(txn.writes[0].bat, []int64{1, 3})
	for _, name := range []string{"private", "published"} {
		require.NoError(t, txn.transferWorkspaceWritesForAlterLocked(issue26796TblID, name, nil))
	}
	require.NoError(t, txn.mergeTxnWorkspaceLocked(t.Context()))
	require.NoError(t, txn.checkWorkspaceAccountingLocked())
	require.Len(t, txn.writes, 3)
	require.Nil(t, txn.writes[0].bat)
	require.Nil(t, txn.writes[1].bat)
	bat := txn.writes[2].bat
	require.NotNil(t, bat)
	require.Equal(t, []int64{7, 9}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[1]))
}

func TestTableWritePreservesSchemaSequenceAcrossBlocks(t *testing.T) {
	for _, rows := range []int{options.DefaultBlockMaxRows, options.DefaultBlockMaxRows + 1} {
		txn := newTransactionWithActivePKTableAt(t, "pk", timestamp.Timestamp{PhysicalTime: 42})
		txn.tnStores = []DNStore{{}}
		txn.writeWorkspaceThreshold = math.MaxUint64
		txn.op.(*mock_frontend.MockTxnOperator).EXPECT().IsSnapOp().Return(false)
		tbl := txn.tableOps.existAndActive(genTableKey(1, "tbl", 7, "db"))
		tbl.extraInfo = &api.SchemaExtra{NextColSeqnum: 17}
		input := newInt64BatchForTest(t, txn.proc, []string{"pk"}, make([]int64, rows))
		err := tbl.Write(t.Context(), input, []string{"pk"})
		input.Clean(txn.proc.Mp())
		require.NoError(t, err)
		require.Len(t, txn.writes, (rows+options.DefaultBlockMaxRows-1)/options.DefaultBlockMaxRows)
		require.Equal(t, int64(42), txn.pendingInsertMinSnapshotTS.PhysicalTime)
		for _, entry := range txn.writes {
			require.Equal(t, uint32(17), entry.writtenNextColSeqnum)
			entry.bat.Clean(txn.workspaceMP())
		}
		txn.closeWorkspaceAllocation()
	}
}

func TestTableWriteKeepsWorkspaceRowOffsetsBlockLocal(t *testing.T) {
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	defer txn.closeWorkspaceAllocation()
	const n = options.DefaultBlockMaxRows*2 + 3
	values := make([]int64, n)
	for i := range values {
		values[i] = int64(i + 1)
	}
	input := newInt64BatchForTest(t, txn.proc, []string{"pk"}, values)
	input.Vecs = append(input.Vecs, vector.NewConstNull(types.T_varchar.ToType(), n, txn.proc.Mp()))
	defer func() {
		for _, e := range txn.writes {
			e.bat.Clean(txn.workspaceMP())
		}
	}()
	entry := Entry{typ: INSERT, bat: input, attrs: []string{"pk", "nullable"}, accountId: 1, databaseId: 7, tableId: 42, databaseName: "db", tableName: "tbl", autoIncrEpochKnown: true}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, txn.writeMultiBlockInsert(ctx, entry), context.Canceled)
	require.Empty(t, txn.writes)
	require.Empty(t, txn.workspaceCopies)
	err := txn.writeMultiBlockInsert(t.Context(), entry)
	input.Clean(txn.proc.Mp())
	require.NoError(t, err)
	require.Len(t, txn.writes, 3)
	require.Equal(t, n, txn.pkCount)
	var prev types.Blockid
	base := 0
	for _, e := range txn.writes {
		require.True(t, e.autoIncrEpochKnown)
		require.True(t, e.pkCheckReady)
		require.Equal(t, 1, e.pkCheckPos)
		b := e.bat
		require.Equal(t, min(n-base, options.DefaultBlockMaxRows), b.RowCount())
		rows := vector.MustFixedColNoTypeCheck[types.Rowid](b.Vecs[0])
		block := *rows[0].BorrowBlockID()
		require.NotEqual(t, prev, block)
		prev = block
		require.Equal(t, values[base:base+b.RowCount()], vector.MustFixedColNoTypeCheck[int64](b.Vecs[1]))
		for i := range rows {
			require.Equal(t, block, *rows[i].BorrowBlockID())
			require.Equal(t, i, int(rows[i].GetRowOffset()))
			require.True(t, b.Vecs[2].GetNulls().Contains(uint64(i)))
		}
		base += b.RowCount()
	}
}

func TestTableWriteDoesNotPublishPartialBlocks(t *testing.T) {
	txn := newTransactionWithActivePKTableForTest(t, "pk")
	defer txn.closeWorkspaceAllocation()
	// Exactly one block ID remains. Building the second block must fail
	// without making any rows visible or retaining the temporary copies.
	txn.currentRowId.SetObjOffset(math.MaxUint16)
	txn.currentRowId.SetBlkOffset(math.MaxUint16 - 1)
	input := newInt64BatchForTest(t, txn.proc, []string{"pk"}, make([]int64, options.DefaultBlockMaxRows+1))
	defer input.Clean(txn.proc.Mp())
	entry := Entry{typ: INSERT, bat: input, attrs: []string{"pk"}, accountId: 1, databaseId: 7, tableId: 42, databaseName: "db", tableName: "tbl", autoIncrEpochKnown: true}
	before := txn.workspaceMP().CurrNB()
	require.ErrorContains(t, txn.writeMultiBlockInsert(t.Context(), entry), "rowId object offset overflow")
	require.Empty(t, txn.writes)
	require.Empty(t, txn.workspaceCopies)
	require.Zero(t, txn.pkCount)
	require.Equal(t, before, txn.workspaceMP().CurrNB())
}
