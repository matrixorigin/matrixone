// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/stretchr/testify/require"
)

func TestOptimisticRCWriteDependencies(t *testing.T) {
	for _, tombstone := range []bool{false, true} {
		t.Run(map[bool]string{false: "data", true: "tombstone"}[tombstone], func(t *testing.T) {
			tbl, eng, fs, keys := newPersistedPKCheckTable(t, types.T_int64, tombstone)
			mp := tbl.proc.Load().Mp()
			keysAttrs := []string{"pk"}
			for _, typ := range []int{INSERT, DELETE} {
				e := Entry{typ: typ, tableId: tbl.tableId, bat: keys, attrs: keysAttrs}
				if typ == DELETE {
					e.bat = &batch.Batch{Vecs: []*vector.Vector{nil, keys.Vecs[0]}}
					e.attrs = []string{"rowid", "pk"}
				}
				require.Error(t, validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(10, 0), types.BuildTS(50, 0)))
				require.NoError(t, validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(50, 0), types.BuildTS(60, 0)))
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				require.ErrorIs(t, validateOptimisticWriteEntry(ctx, tbl, e, types.BuildTS(10, 0), types.BuildTS(50, 0)), context.Canceled)
			}
			// A CN spill has no commit-TS column. Validate its PK column one block
			// at a time against the same committed history as the in-memory entry.
			writer := ioutil.ConstructWriter(0, []uint16{0}, 0, true, false, fs)
			_, err := writer.WriteBatch(keys)
			require.NoError(t, err)
			_, _, err = writer.Sync(t.Context())
			require.NoError(t, err)
			metadata := batch.NewWithSize(2)
			defer metadata.Clean(mp)
			metadata.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
			metadata.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
			stats := writer.GetObjectStats()
			require.NoError(t, vector.AppendBytes(metadata.Vecs[1], stats.Marshal(), false, mp))
			metadata.SetRowCount(1)
			e := Entry{typ: INSERT, tableId: tbl.tableId, bat: metadata, fileName: "spill"}
			err = validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(10, 0), types.BuildTS(50, 0))
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict))
			require.NoError(t, validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(50, 0), types.BuildTS(60, 0)))

			part := eng.GetOrCreateLatestPart(t.Context(), uint64(tbl.accountId), tbl.db.databaseId, tbl.tableId)
			state, done := part.MutateState()
			state.UpdateDuration(types.BuildTS(70, 0), types.MaxTs())
			done()
			err = validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(60, 0), types.BuildTS(80, 0))
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), "truncated dependency history must fail closed")
		})
	}
}

func TestOptimisticRCSpilledDelete(t *testing.T) {
	tbl, eng, fs, keys := newPersistedPKCheckTable(t, types.T_int64, false)
	mp := tbl.proc.Load().Mp()
	data := batch.NewWithSize(2)
	defer data.Clean(mp)
	data.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	var err error
	data.Vecs[1], err = keys.Vecs[0].Dup(mp)
	require.NoError(t, err)
	require.NoError(t, vector.AppendFixed(data.Vecs[0], types.RandomRowid(), false, mp))
	data.SetRowCount(1)
	writer := ioutil.ConstructTombstoneWriter(objectio.HiddenColumnSelection_None, fs)
	for range 2 {
		_, err = writer.WriteBatch(data)
		require.NoError(t, err)
	}
	_, _, err = writer.Sync(t.Context())
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	require.EqualValues(t, 2, stats.BlkCnt())
	metadata := batch.NewWithSize(1)
	defer metadata.Clean(mp)
	metadata.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(metadata.Vecs[0], stats.Marshal(), false, mp))
	metadata.SetRowCount(1)
	e := Entry{typ: DELETE, tableId: tbl.tableId, bat: metadata, fileName: "cn-tombstone"}
	err = validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(10, 0), types.BuildTS(50, 0))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict))
	var offsets []int64
	eng.fs = tombstoneReadFS{FileService: fs, read: func(ctx context.Context, v *fileservice.IOVector) error {
		if len(v.Entries) == 1 {
			offsets = append(offsets, v.Entries[0].Offset)
		}
		return fs.Read(ctx, v)
	}}
	require.NoError(t, validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(50, 0), types.BuildTS(60, 0)))
	require.GreaterOrEqual(t, len(offsets), 2)
	last := offsets[len(offsets)-1]
	failure := errors.New("second CN tombstone block read failed")
	completed := 0
	baseline := mp.CurrNB()
	acquired, released := 0, 0
	eng.fs = tombstoneReadFS{FileService: fs, read: func(ctx context.Context, v *fileservice.IOVector) error {
		if len(v.Entries) == 1 && v.Entries[0].Offset == last {
			return failure
		}
		err := fs.Read(ctx, v)
		if err == nil {
			completed++
			for i := range v.Entries {
				if v.Entries[i].CachedData != nil {
					acquired++
					v.Entries[i].CachedData = &optimisticRCReleaseData{Data: v.Entries[i].CachedData, released: &released}
				}
			}
		}
		return err
	}}
	require.ErrorIs(t, validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(50, 0), types.BuildTS(60, 0)), failure)
	require.Positive(t, completed, "an earlier block completed before the later read failed")
	require.Positive(t, acquired)
	require.Equal(t, acquired, released, "all earlier block read results must be released exactly once")
	require.Equal(t, baseline, mp.CurrNB(), "earlier block vectors must be released")
	eng.fs = fs
	require.NoError(t, validateOptimisticWriteEntry(t.Context(), tbl, e, types.BuildTS(50, 0), types.BuildTS(60, 0)))
	require.Equal(t, baseline, mp.CurrNB())
}

func TestOptimisticRCFailedAdvanceWatermark(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(map[bool]string{false: "read-error", true: "cancelled"}[cancelled], func(t *testing.T) {
			enableReenterSnapshotOffsetFault(t)
			op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
			initial := timestamp.Timestamp{PhysicalTime: 10}
			current := initial
			op.EXPECT().Txn().Return(pbtxn.TxnMeta{Mode: pbtxn.TxnMode_Optimistic, Isolation: pbtxn.TxnIsolation_RC}).AnyTimes()
			op.EXPECT().SnapshotTS().DoAndReturn(func() timestamp.Timestamp { return current }).AnyTimes()
			op.EXPECT().UpdateSnapshot(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, timestamp.Timestamp) error {
				current = timestamp.Timestamp{PhysicalTime: 20}
				return nil
			})
			bat := batch.NewWithSize(0)
			bat.SetRowCount(1)
			ws := &Transaction{op: op, engine: &Engine{}, start: time.Now(), writes: []Entry{{typ: INSERT, bat: bat, tableName: "t", databaseName: "db", tableId: 42}}}
			ws.engine.config.cnTransferTxnLifespanThreshold = time.Hour
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			if cancelled {
				stop()
			}
			ws.Lock()
			err := ws.advanceSnapshot(ctx, timestamp.Timestamp{})
			ws.Unlock()
			require.Error(t, err)
			if cancelled {
				require.ErrorIs(t, err, context.Canceled)
			}
			require.Equal(t, int64(20), current.PhysicalTime)
			require.Equal(t, initial, ws.optimisticWriteSnapshot)
			// Fresh context and skipTransfer=true isolate the added pre-commit guard.
			require.Error(t, ws.transferTombstonesByCommit(t.Context()))
			require.Equal(t, initial, ws.optimisticWriteSnapshot)
		})
	}
}

// Observe the actual cache-backed block ownership, independently of the PK
// checker's mpool copies. Losing the per-block release makes this oracle fail.
type optimisticRCReleaseData struct {
	fscache.Data
	released *int
}

func (d *optimisticRCReleaseData) Release() { *d.released++; d.Data.Release() }

func TestValidatePendingInsertSchemasAcrossInstantAdd(t *testing.T) {
	insertCatalogEntry := func(
		tb *testing.T,
		eng *Engine,
		txn *Transaction,
		accountID uint32,
		dbID, tblID uint64,
		dbName, tblName string,
		version uint32,
		evolved bool,
		nextSeq uint32,
		ts types.TS,
	) {
		tb.Helper()
		var flag uint64
		if evolved {
			flag = features.SchemaEvolved
		}
		packer := types.NewPacker()
		defer packer.Close()
		bat, err := catalog.GenCreateTableTuple(catalog.Table{
			AccountId:    accountID,
			DatabaseId:   dbID,
			DatabaseName: dbName,
			TableId:      tblID,
			TableName:    tblName,
			Version:      version,
			ExtraInfo: api.MustMarshalTblExtra(&api.SchemaExtra{
				FeatureFlag:   flag,
				NextColSeqnum: nextSeq,
			}),
		}, txn.proc.Mp(), packer)
		require.NoError(tb, err)
		defer bat.Clean(txn.proc.Mp())
		_, _, err = fillRandomRowidAndZeroTs(bat, catalog.MoTablesSchema, txn.proc.Mp())
		require.NoError(tb, err)
		timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(cache.MO_TIMESTAMP_IDX))
		timestamps[0] = ts
		eng.GetLatestCatalogCache().InsertTable(bat)
	}

	newTxn := func(
		tb *testing.T,
		curSnap timestamp.Timestamp,
		evolved bool,
		nextSeq uint32,
		colCount int,
		catDBID uint64,
		catDBName, catTblName string,
		populateCatalog bool,
	) *Transaction {
		proc := testutil.NewProc(tb)
		eng := &Engine{}
		cc := cache.NewCatalog()
		cc.UpdateDuration(types.TS{}, types.MaxTs())
		eng.catalog.Store(cc)
		ws := &Transaction{
			proc:            proc,
			engine:          eng,
			tableOps:        newTableOps(),
			databaseOps:     newDbOps(),
			tableCache:      new(sync.Map),
			batchSelectList: make(map[*batch.Batch][]int64),
		}
		ctrl := gomock.NewController(tb)
		op := mock_frontend.NewMockTxnOperator(ctrl)
		op.EXPECT().Txn().Return(pbtxn.TxnMeta{
			Mode:      pbtxn.TxnMode_Pessimistic,
			Isolation: pbtxn.TxnIsolation_RC,
		}).AnyTimes()
		op.EXPECT().Status().Return(pbtxn.TxnStatus_Active).AnyTimes()
		op.EXPECT().IsSnapOp().Return(false).AnyTimes()
		op.EXPECT().SnapshotTS().Return(curSnap).AnyTimes()
		// This fixture already holds the schema at curSnap. The commit test
		// below exercises independent SQL admission with a real operator.
		op.EXPECT().CloneSnapshotOp(curSnap).Return(op).AnyTimes()
		op.EXPECT().GetWorkspace().Return(ws).AnyTimes()
		ws.op = op

		if populateCatalog {
			insertCatalogEntry(tb, eng, ws, 1, catDBID, 42, catDBName, catTblName, 1, evolved, nextSeq, types.BuildTS(15, 0))
		}

		// Also seed databaseOps + tableCache for slow-path GetRelationById
		// tests (e.g., unstamped in-memory entry needing latestUserCols).
		db := &txnDatabase{op: op, databaseId: catDBID, databaseName: catDBName}
		ws.databaseOps.addCreateDatabase(genDatabaseKey(1, catDBName), 0, db)
		cols := make([]*pbplan.ColDef, 0, colCount)
		for i := range colCount {
			cols = append(cols, &pbplan.ColDef{
				Name:   "c" + string(rune('0'+i)),
				Seqnum: uint32(i),
				Typ:    pbplan.Type{Id: int32(types.T_int32)},
			})
		}
		cols = append(cols, &pbplan.ColDef{
			Name:   objectio.PhysicalAddr_Attr,
			Seqnum: uint32(objectio.SEQNUM_ROWID),
			Typ:    pbplan.Type{Id: int32(types.T_Rowid)},
		})
		var flag uint64
		if evolved {
			flag = features.SchemaEvolved
		}
		tbl := &txnTable{
			accountId: 1,
			tableId:   42,
			tableName: catTblName,
			db:        db,
			eng:       eng,
			extraInfo: &api.SchemaExtra{
				FeatureFlag:   flag,
				NextColSeqnum: nextSeq,
			},
			tableDef: &pbplan.TableDef{
				TblId:       42,
				Name:        catTblName,
				FeatureFlag: flag,
				Cols:        cols,
			},
		}
		tbl.proc.Store(proc)
		ws.tableCache.Store(genTableKey(1, catTblName, catDBID, catDBName), &txnTableDelegate{origin: tbl})
		return ws
	}

	makeBat := func() *batch.Batch {
		b := batch.NewWithSize(0)
		b.SetRowCount(1)
		return b
	}

	snap10 := timestamp.Timestamp{PhysicalTime: 10}
	snap20 := timestamp.Timestamp{PhysicalTime: 20}

	t.Run("stale_in_memory_insert_on_evolved_table_returns_retryable_def_changed", func(t *testing.T) {
		ws := newTxn(t, snap20, true, 3, 3, 7, "db", "tbl", true)
		ws.pendingInsertMinSnapshotTS = snap10
		ws.writes = []Entry{{
			typ:                  INSERT,
			accountId:            1,
			databaseId:           7,
			tableId:              42,
			databaseName:         "db",
			tableName:            "tbl",
			bat:                  makeBat(),
			attrs:                []string{"c0", "c1"},
			writtenNextColSeqnum: 2,
		}}
		ws.Lock()
		err := ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		require.True(t, ws.validatedInsertSnapshotTS.IsEmpty(), "failed validation must not advance watermark")
	})

	t.Run("stale_spilled_s3_insert_on_evolved_table_returns_retryable_def_changed", func(t *testing.T) {
		ws := newTxn(t, snap20, true, 3, 3, 7, "db", "tbl", true)
		ws.pendingInsertMinSnapshotTS = snap10
		ws.writes = []Entry{{
			typ:                  INSERT,
			accountId:            1,
			databaseId:           7,
			tableId:              42,
			databaseName:         "db",
			tableName:            "tbl",
			fileName:             "spilled-s3-object",
			bat:                  makeBat(),
			attrs:                []string{"block_info", "object_stats"},
			writtenNextColSeqnum: 2,
		}}
		ws.Lock()
		err := ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	})

	t.Run("renamed_table_across_dbs_still_detected_by_physical_table_id_H2", func(t *testing.T) {
		// Entry still carries original db=7/"db_old", table="tbl_old", while
		// CatalogCache has the same physical tableId=42 renamed to db=9/"db_new", "tbl_new"
		// and evolved to NextColSeqnum=3.
		ws := newTxn(t, snap20, true, 3, 3, 9, "db_new", "tbl_new", true)
		ws.pendingInsertMinSnapshotTS = snap10
		ws.writes = []Entry{{
			typ:                  INSERT,
			accountId:            1,
			databaseId:           7,
			tableId:              42,
			databaseName:         "db_old",
			tableName:            "tbl_old",
			bat:                  makeBat(),
			attrs:                []string{"c0", "c1"},
			writtenNextColSeqnum: 2,
		}}
		ws.Lock()
		err := ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "cross-DB RENAME must still resolve physical tableId 42: %v", err)
	})

	t.Run("externally_dropped_or_copy_replaced_table_fails_closed_H2", func(t *testing.T) {
		// Physical tableId=42 is absent from CatalogCache at snap20 (e.g.,
		// external DROP or COPY replacement created a new tableId=99 under
		// the same name). Validation must fail closed with retryable def-changed.
		ws := newTxn(t, snap20, false, 2, 2, 7, "db", "tbl", false)
		insertCatalogEntry(t, ws.engine, ws, 1, 7, 99, "db", "tbl", 1, false, 3, types.BuildTS(15, 0))
		ws.pendingInsertMinSnapshotTS = snap10
		ws.writes = []Entry{{
			typ:                  INSERT,
			accountId:            1,
			databaseId:           7,
			tableId:              42,
			databaseName:         "db",
			tableName:            "tbl",
			bat:                  makeBat(),
			attrs:                []string{"c0", "c1"},
			writtenNextColSeqnum: 2,
		}}
		ws.Lock()
		err := ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "missing physical tableId must fail closed: %v", err)
	})

	t.Run("unstamped_rowid_prefixed_inmem_and_unstamped_s3_fail_closed_M1", func(t *testing.T) {
		// Unstamped in-memory entry carrying __mo_rowid + 2 user cols against
		// 3-user-col evolved table: countUserInsertAttrs must ignore __mo_rowid
		// so 2 < 3 triggers ErrTxnNeedRetryWithDefChanged.
		ws := newTxn(t, snap20, true, 3, 3, 7, "db", "tbl", true)
		ws.pendingInsertMinSnapshotTS = snap10
		ws.writes = []Entry{{
			typ:          INSERT,
			accountId:    1,
			databaseId:   7,
			tableId:      42,
			databaseName: "db",
			tableName:    "tbl",
			bat:          makeBat(),
			attrs:        []string{objectio.PhysicalAddr_Attr, "c0", "c1"},
		}}
		ws.Lock()
		err := ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "rowid prefix must not inflate user col count: %v", err)

		// Unstamped S3 entry on an evolved table must fail closed too.
		ws.writes = []Entry{{
			typ:          INSERT,
			accountId:    1,
			databaseId:   7,
			tableId:      42,
			databaseName: "db",
			tableName:    "tbl",
			fileName:     "unstamped-s3-object",
			bat:          makeBat(),
			attrs:        catalog.ObjectInsertAttrs,
		}}
		ws.Lock()
		err = ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "unstamped S3 object must fail closed: %v", err)
	})

	t.Run("merge_preserves_minimum_writtenNextColSeqnum_M1", func(t *testing.T) {
		curSnap := snap10
		proc := testutil.NewProc(t)
		eng := &Engine{}
		cc := cache.NewCatalog()
		cc.UpdateDuration(types.TS{}, types.MaxTs())
		eng.catalog.Store(cc)
		ws := &Transaction{
			proc:            proc,
			engine:          eng,
			tableOps:        newTableOps(),
			databaseOps:     newDbOps(),
			tableCache:      new(sync.Map),
			batchSelectList: make(map[*batch.Batch][]int64),
		}
		ctrl := gomock.NewController(t)
		op := mock_frontend.NewMockTxnOperator(ctrl)
		op.EXPECT().Txn().Return(pbtxn.TxnMeta{
			Mode:      pbtxn.TxnMode_Pessimistic,
			Isolation: pbtxn.TxnIsolation_RC,
		}).AnyTimes()
		op.EXPECT().Status().Return(pbtxn.TxnStatus_Active).AnyTimes()
		op.EXPECT().IsSnapOp().Return(false).AnyTimes()
		op.EXPECT().SnapshotTS().DoAndReturn(func() timestamp.Timestamp { return curSnap }).AnyTimes()
		op.EXPECT().GetWorkspace().Return(ws).AnyTimes()
		ws.op = op
		insertCatalogEntry(t, eng, ws, 1, 7, 42, "db", "tbl", 1, true, 3, types.BuildTS(15, 0))

		mp := ws.proc.Mp()
		makeRowidIntBat := func(v int32) *batch.Batch {
			raw := batch.NewWithSize(3)
			rid := vector.NewVec(types.T_Rowid.ToType(), mp)
			v0 := vector.NewVec(types.T_int32.ToType(), mp)
			v1 := vector.NewVec(types.T_int32.ToType(), mp)
			require.NoError(t, vector.AppendFixed(rid, types.RandomRowid(), false, mp))
			require.NoError(t, vector.AppendFixed(v0, v, false, mp))
			require.NoError(t, vector.AppendFixed(v1, v+10, false, mp))
			raw.Vecs[0], raw.Vecs[1], raw.Vecs[2] = rid, v0, v1
			raw.SetRowCount(1)
			b, err := ws.copyWorkspaceBatch(raw)
			raw.Clean(mp)
			require.NoError(t, err)
			return b
		}
		defer func() {
			wsMP := ws.workspaceMP()
			for i := range ws.writes {
				if ws.writes[i].bat != nil {
					ws.writes[i].bat.Clean(wsMP)
				}
			}
			ws.closeWorkspaceAllocation()
		}()
		// mergeTxnWorkspaceLocked merges when >= 30 entries exist; publish via
		// appendWorkspaceEntryLocked so workspace accounting and
		// pendingInsertMinSnapshotTS tracking are both exercised end-to-end.
		ws.Lock()
		for i := range 30 {
			seq := uint32(3)
			if i == 29 {
				seq = 2
			}
			ws.appendWorkspaceEntryLocked(Entry{
				typ:                  INSERT,
				accountId:            1,
				databaseId:           7,
				tableId:              42,
				databaseName:         "db",
				tableName:            "tbl",
				bat:                  makeRowidIntBat(int32(i)),
				attrs:                []string{objectio.PhysicalAddr_Attr, "c0", "c1"},
				writtenNextColSeqnum: seq,
			})
		}
		require.Equal(t, snap10, ws.pendingInsertMinSnapshotTS, "appendWorkspaceEntryLocked must capture earliest pending insert snapshot")
		require.NoError(t, ws.mergeTxnWorkspaceLocked(t.Context()))
		require.Equal(t, 30, ws.writes[0].bat.RowCount(), "expected all 30 entries to merge into anchor")
		require.EqualValues(t, 2, ws.writes[0].writtenNextColSeqnum, "merge must preserve minimum non-zero writtenNextColSeqnum")
		curSnap = snap20
		err := ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	})

	t.Run("up_to_date_evolved_insert_passes_and_advances_watermark", func(t *testing.T) {
		ws := newTxn(t, snap20, true, 3, 3, 7, "db", "tbl", true)
		ws.pendingInsertMinSnapshotTS = snap10
		ws.writes = []Entry{
			{
				typ:                  INSERT,
				accountId:            1,
				databaseId:           7,
				tableId:              42,
				databaseName:         "db",
				tableName:            "tbl",
				bat:                  makeBat(),
				attrs:                []string{"c0", "c1", "c2"},
				writtenNextColSeqnum: 3,
			},
			{
				typ:                  INSERT,
				accountId:            1,
				databaseId:           7,
				tableId:              42,
				databaseName:         "db",
				tableName:            "tbl",
				fileName:             "up-to-date-s3-object",
				bat:                  makeBat(),
				attrs:                []string{"block_info", "object_stats"},
				writtenNextColSeqnum: 3,
			},
		}
		ws.Lock()
		require.NoError(t, ws.validatePendingInsertSchemasLocked(t.Context()))
		require.Equal(t, snap20, ws.validatedInsertSnapshotTS)
		// Second call at same snapshot skips in O(1) even if a stale entry is
		// injected without rolling the watermark back.
		ws.writes = append(ws.writes, Entry{
			typ:                  INSERT,
			accountId:            1,
			databaseId:           7,
			tableId:              42,
			databaseName:         "db",
			tableName:            "tbl",
			bat:                  makeBat(),
			attrs:                []string{"c0"},
			writtenNextColSeqnum: 1,
		})
		require.NoError(t, ws.validatePendingInsertSchemasLocked(t.Context()))
		ws.Unlock()
	})

	t.Run("non_advancing_snapshot_and_non_evolved_cache_hit_skip_fast_L1", func(t *testing.T) {
		// 1) Non-advancing snapshot (autocommit / SI / unchanged RC) skips in O(1)
		// even with an empty catalog cache (would fail closed if queried).
		ws := newTxn(t, snap20, false, 2, 2, 7, "db", "tbl", false)
		ws.pendingInsertMinSnapshotTS = snap20
		ws.writes = []Entry{{
			typ:                  INSERT,
			accountId:            1,
			databaseId:           7,
			tableId:              42,
			databaseName:         "db",
			tableName:            "tbl",
			bat:                  makeBat(),
			attrs:                []string{"c0", "c1"},
			writtenNextColSeqnum: 2,
		}}
		ws.Lock()
		require.NoError(t, ws.validatePendingInsertSchemasLocked(t.Context()))
		ws.Unlock()

		// 2) Non-evolved table present in CatalogCache skips without slow lookup
		// (proven by clearing databaseOps and tableCache so slow lookup would fail).
		ws2 := newTxn(t, snap20, false, 3, 3, 7, "db", "tbl", true)
		ws2.databaseOps = newDbOps()
		ws2.tableCache = new(sync.Map)
		ws2.pendingInsertMinSnapshotTS = snap10
		ws2.writes = []Entry{{
			typ:                  INSERT,
			accountId:            1,
			databaseId:           7,
			tableId:              42,
			databaseName:         "db",
			tableName:            "tbl",
			bat:                  makeBat(),
			attrs:                []string{"c0", "c1"},
			writtenNextColSeqnum: 2,
		}}
		ws2.Lock()
		require.NoError(t, ws2.validatePendingInsertSchemasLocked(t.Context()))
		ws2.Unlock()
	})

	t.Run("system_logical_id_index_insert_ignored_even_when_cache_cannot_serve_M03", func(t *testing.T) {
		curSnap := snap10
		proc := testutil.NewProc(t)
		eng := &Engine{}
		cc := cache.NewCatalog()
		// Catalog cache intentionally CANNOT serve curSnap (start > curSnap).
		cc.UpdateDuration(types.BuildTS(100, 0), types.MaxTs())
		eng.catalog.Store(cc)
		ws := &Transaction{
			proc:        proc,
			engine:      eng,
			tableOps:    newTableOps(),
			databaseOps: newDbOps(),
			tableCache:  new(sync.Map),
		}
		ctrl := gomock.NewController(t)
		op := mock_frontend.NewMockTxnOperator(ctrl)
		op.EXPECT().Txn().Return(pbtxn.TxnMeta{
			Mode:      pbtxn.TxnMode_Pessimistic,
			Isolation: pbtxn.TxnIsolation_RC,
		}).AnyTimes()
		op.EXPECT().SnapshotTS().DoAndReturn(func() timestamp.Timestamp { return curSnap }).AnyTimes()
		op.EXPECT().GetWorkspace().Return(ws).AnyTimes()
		ws.op = op

		// Publish an internal DDL INSERT into MO_TABLES_LOGICAL_ID_INDEX_ID (id=4).
		ws.Lock()
		ws.appendWorkspaceEntryLocked(Entry{
			typ:          INSERT,
			accountId:    0,
			databaseId:   catalog.MO_CATALOG_ID,
			tableId:      catalog.MO_TABLES_LOGICAL_ID_INDEX_ID,
			databaseName: catalog.MO_CATALOG,
			tableName:    catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
			bat:          makeBat(),
		})
		require.True(t, ws.pendingInsertMinSnapshotTS.IsEmpty(), "system logical-id index INSERT must not arm user pendingInsertMinSnapshotTS")

		// Even if pendingInsertMinSnapshotTS was armed by something else,
		// validatePendingInsertSchemasLocked must ignore tableId=4 and NOT enter
		// GetRelationById (which would fail on id=4 with empty table name).
		ws.pendingInsertMinSnapshotTS = snap10
		curSnap = snap20
		err := ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.NoError(t, err)
	})

	t.Run("batched_point_lookup_and_multi_table_renames_L01", func(t *testing.T) {
		ws := newTxn(t, snap20, false, 2, 2, 7, "db", "plain_a", false)
		// Two ordinary non-evolved tables resolved via Stage 1 O(log N) GetTable,
		// one same-DB renamed non-evolved table, and one cross-DB renamed evolved
		// table resolved via Stage 2 O(log N) GetTableByIdAndTime.
		insertCatalogEntry(t, ws.engine, ws, 1, 7, 101, "db", "plain_a", 1, false, 2, types.BuildTS(5, 0))
		insertCatalogEntry(t, ws.engine, ws, 1, 7, 102, "db", "plain_b", 1, false, 2, types.BuildTS(5, 0))
		insertCatalogEntry(t, ws.engine, ws, 1, 7, 103, "db", "renamed_same_db", 1, false, 2, types.BuildTS(15, 0))
		insertCatalogEntry(t, ws.engine, ws, 1, 9, 104, "db_other", "renamed_cross_db", 2, true, 3, types.BuildTS(15, 0))
		ws.databaseOps = newDbOps()
		ws.tableCache = new(sync.Map)
		ws.pendingInsertMinSnapshotTS = snap10
		ws.writes = []Entry{
			{typ: INSERT, accountId: 1, databaseId: 7, tableId: 101, databaseName: "db", tableName: "plain_a", bat: makeBat(), attrs: []string{"c0", "c1"}, writtenNextColSeqnum: 2},
			{typ: INSERT, accountId: 1, databaseId: 7, tableId: 102, databaseName: "db", tableName: "plain_b", bat: makeBat(), attrs: []string{"c0", "c1"}, writtenNextColSeqnum: 2},
			{typ: INSERT, accountId: 1, databaseId: 7, tableId: 103, databaseName: "db", tableName: "old_same_db", bat: makeBat(), attrs: []string{"c0", "c1"}, writtenNextColSeqnum: 2},
		}
		ws.Lock()
		require.NoError(t, ws.validatePendingInsertSchemasLocked(t.Context()))
		ws.Unlock()

		// Now add the cross-DB renamed evolved table 104 with stale seqnum=2.
		ws.validatedInsertSnapshotTS = timestamp.Timestamp{}
		ws.writes = append(ws.writes, Entry{
			typ: INSERT, accountId: 1, databaseId: 7, tableId: 104, databaseName: "db", tableName: "old_cross_db",
			bat: makeBat(), attrs: []string{"c0", "c1"}, writtenNextColSeqnum: 2,
		})
		ws.Lock()
		err := ws.validatePendingInsertSchemasLocked(t.Context())
		ws.Unlock()
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	})

	t.Run("production_write_inmem_and_spill_advance_fail_then_commit_M01_L02", func(t *testing.T) {
		colexec.NewServer("")
		for _, spill := range []bool{false, true} {
			t.Run(map[bool]string{false: "inmem_rename_advance_fail_commit", true: "spilled_s3_rename_advance_fail_commit"}[spill], func(t *testing.T) {
				curSnap := snap10
				proc := testutil.NewProc(t)
				eng := &Engine{}
				cc := cache.NewCatalog()
				cc.UpdateDuration(types.TS{}, types.MaxTs())
				eng.catalog.Store(cc)
				eng.config.cnTransferTxnLifespanThreshold = time.Hour
				ws := &Transaction{
					proc:                    proc,
					engine:                  eng,
					start:                   time.Now(),
					tableOps:                newTableOps(),
					databaseOps:             newDbOps(),
					tableCache:              new(sync.Map),
					batchSelectList:         make(map[*batch.Batch][]int64),
					tablesInVain:            make(map[uint64]int),
					deletedBlocks:           &deletedBlocks{offsets: make(map[uint64]map[types.Blockid][]int64)},
					cnObjsSummary:           make(map[uint64]map[types.Objectid]Summary),
					tnStores:                []DNStore{{}},
					writeWorkspaceThreshold: 64 << 20,
				}
				ws.currentRowId.SetSegment(colexec.TxnWorkspaceSegment)
				ctrl := gomock.NewController(t)
				op := mock_frontend.NewMockTxnOperator(ctrl)
				op.EXPECT().Txn().Return(pbtxn.TxnMeta{
					ID:        []byte{9, 8, 7, 6},
					Mode:      pbtxn.TxnMode_Optimistic,
					Isolation: pbtxn.TxnIsolation_RC,
				}).AnyTimes()
				op.EXPECT().Status().Return(pbtxn.TxnStatus_Active).AnyTimes()
				op.EXPECT().IsSnapOp().Return(false).AnyTimes()
				op.EXPECT().SnapshotTS().DoAndReturn(func() timestamp.Timestamp { return curSnap }).AnyTimes()
				nextSnap := snap10
				op.EXPECT().UpdateSnapshot(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ timestamp.Timestamp) error {
					curSnap = nextSnap
					return nil
				}).AnyTimes()
				op.EXPECT().GetWorkspace().Return(ws).AnyTimes()
				op.EXPECT().EnterIncrStmt().AnyTimes()
				op.EXPECT().ExitIncrStmt().AnyTimes()
				op.EXPECT().EnterRollbackStmt().AnyTimes()
				op.EXPECT().ExitRollbackStmt().AnyTimes()
				ws.op = op
				if spill {
					fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
					require.NoError(t, err)
					proc.Base.FileService = fs
					eng.fs = fs
					ws.writeWorkspaceThreshold = 1
					ws.engine.config.writeWorkspaceThreshold = 1
					ws.engine.config.extraWorkspaceThreshold = 0
				}
				t.Cleanup(func() {
					ws.Lock()
					for i := range ws.writes {
						ws.releaseWorkspaceEntryBatchLocked(i)
					}
					ws.Unlock()
					ws.closeWorkspaceAllocation()
				})

				db := &txnDatabase{op: op, databaseId: 7, databaseName: "db"}
				ws.databaseOps.addCreateDatabase(genDatabaseKey(1, "db"), 0, db)
				tbl := &txnTable{
					accountId: 1,
					tableId:   42,
					tableName: "tbl_old",
					version:   1,
					db:        db,
					eng:       eng,
					extraInfo: &api.SchemaExtra{NextColSeqnum: 2},
					tableDef: &pbplan.TableDef{
						TblId:   42,
						Name:    "tbl_old",
						Version: 1,
						Cols: []*pbplan.ColDef{
							{Name: "c0", Seqnum: 0, Typ: types.T_int32.ToType().PlanType()},
							{Name: "c1", Seqnum: 1, Typ: types.T_int32.ToType().PlanType()},
							{Name: objectio.PhysicalAddr_Attr, Seqnum: uint32(objectio.SEQNUM_ROWID), Typ: types.T_Rowid.ToType().PlanType()},
						},
						Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "c0", Names: []string{"c0"}},
					},
				}
				tbl.proc.Store(proc)
				ws.tableCache.Store(genTableKey(1, "tbl_old", 7, "db"), &txnTableDelegate{origin: tbl})
				insertCatalogEntry(t, eng, ws, 1, 7, 42, "db", "tbl_old", 1, false, 2, types.BuildTS(5, 0))

				// Start statement 1 via production StartStatement/IncrStatementID, then call
				// production txnTable.Write (no manual Entry/seqnum/watermark setup).
				ctx := defines.AttachAccountId(t.Context(), 1)
				ws.StartStatement()
				require.NoError(t, ws.IncrStatementID(ctx, false))
				bat := batch.NewWithSize(2)
				v0 := vector.NewVec(types.T_int32.ToType(), proc.Mp())
				v1 := vector.NewVec(types.T_int32.ToType(), proc.Mp())
				require.NoError(t, vector.AppendFixed(v0, int32(1), false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(v1, int32(100), false, proc.Mp()))
				bat.Vecs[0], bat.Vecs[1] = v0, v1
				bat.SetRowCount(1)
				defer bat.Clean(proc.Mp())

				require.NoError(t, tbl.Write(ctx, bat, []string{"c0", "c1"}))
				ws.EndStatement()
				require.Equal(t, snap10, ws.pendingInsertMinSnapshotTS, "txnTable.Write must record pendingInsertMinSnapshotTS")
				var sawInsert bool
				for _, e := range ws.writes {
					if e.typ == INSERT && e.bat != nil && e.bat.RowCount() > 0 {
						sawInsert = true
						require.EqualValues(t, 2, e.writtenNextColSeqnum, "txnTable.Write/spill must stamp writtenNextColSeqnum=2")
						if spill {
							require.NotEmpty(t, e.fileName, "expected spilled S3 entry")
						} else {
							require.Empty(t, e.fileName, "expected in-memory entry")
						}
					}
				}
				require.True(t, sawInsert)

				// Concurrent Instant ADD + RENAME tbl_old -> tbl_new commits at ts=15.
				ws.tableCache.Delete(genTableKey(1, "tbl_old", 7, "db"))
				insertCatalogEntry(t, eng, ws, 1, 7, 42, "db", "tbl_new", 2, true, 3, types.BuildTS(15, 0))
				// Delete tbl_old tombstone at ts=15 so name lookup on "tbl_old" misses.
				packer := types.NewPacker()
				defer packer.Close()
				rawDelBat, err := catalog.GenCreateTableTuple(catalog.Table{
					AccountId: 1, DatabaseId: 7, DatabaseName: "db", TableId: 42, TableName: "tbl_old", Version: 1,
				}, proc.Mp(), packer)
				require.NoError(t, err)
				defer rawDelBat.Clean(proc.Mp())
				_, _, err = fillRandomRowidAndZeroTs(rawDelBat, catalog.MoTablesSchema, proc.Mp())
				require.NoError(t, err)
				delTS := vector.MustFixedColWithTypeCheck[types.TS](rawDelBat.GetVector(cache.MO_TIMESTAMP_IDX))
				delTS[0] = types.BuildTS(15, 0)
				delBat := batch.NewWithSize(3)
				delBat.Vecs[0] = rawDelBat.Vecs[0]
				delBat.Vecs[1] = rawDelBat.Vecs[1]
				delBat.Vecs[2] = rawDelBat.Vecs[catalog.MO_TABLES_CPKEY_IDX+cache.MO_OFF]
				eng.GetLatestCatalogCache().DeleteTable(delBat)

				// Step 1: statement 2 starts via IncrStatementID -> handleRCSnapshot ->
				// advanceSnapshot fails with ErrTxnNeedRetryWithDefChanged
				// (SnapshotTS advances to snap20, optimisticWriteSnapshot stays snap10).
				nextSnap = snap20
				ws.StartStatement()
				advErr := ws.IncrStatementID(ctx, false)
				require.True(t, moerr.IsMoErrCode(advErr, moerr.ErrTxnNeedRetryWithDefChanged), "IncrStatementID/advanceSnapshot must return def-changed: %v", advErr)
				require.Equal(t, snap20, curSnap)
				require.Equal(t, snap10, ws.optimisticWriteSnapshot)

				// Step 2: statement-level rollback preserves statement 1's INSERT
				// and does NOT roll back SnapshotTS.
				require.NoError(t, ws.RollbackLastStatement(ctx))
				ws.EndStatement()
				require.Equal(t, snap20, curSnap)

				// Step 3 (M01): subsequent COMMIT calls transferTombstonesByCommit,
				// which MUST run validatePendingInsertSchemasLocked BEFORE
				// validateOptimisticWritesLocked so it returns retryable
				// ErrTxnNeedRetryWithDefChanged instead of ErrNoSuchTable!
				commitErr := ws.transferTombstonesByCommit(ctx)
				require.True(t, moerr.IsMoErrCode(commitErr, moerr.ErrTxnNeedRetryWithDefChanged),
					"transferTombstonesByCommit after failed advance + rename must return ErrTxnNeedRetryWithDefChanged, got %v", commitErr)
			})
		}
	})
}

func TestCommitPendingInsertCatalogMiss(t *testing.T) {
	for _, tc := range []struct {
		name    string
		nextSeq uint32
		readErr error
	}{
		{"unchanged", 1, nil},
		{"instant_add", 2, nil},
		{"cancelled", 0, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			op, closeClient := client.NewTestTxnOperator(ctx)
			defer closeClient()
			exec := mock_executor.NewMockSQLExecutor(gomock.NewController(t))
			eng, _, fixture, _ := newResultOwnershipFixture(t, exec, false)
			eng.config.insertEntryMaxCount = 100
			eng.config.cnTransferTxnLifespanThreshold = time.Hour
			ws := fixture.CloneSnapshotWS().(*Transaction)
			ws.writeWorkspaceThreshold, ws.commitWorkspaceThreshold = 1<<20, 1<<20
			ws.BindTxnOp(op)
			op.AddWorkspace(ws)
			require.True(t, op.Txn().IsRCIsolation())
			op.SetSnapshotTS(timestamp.Timestamp{PhysicalTime: 10})
			ws.readOnly.Store(false)
			bat := newIssue25590InsertBatchWithPKsForTest(t, ws, []int64{1})
			ws.Lock()
			ws.appendWorkspaceEntryLocked(Entry{
				typ: INSERT, accountId: tempCatalogAccountID, databaseId: tempCatalogDatabaseID,
				databaseName: tempCatalogDatabase, tableId: 42, tableName: "tbl",
				bat: bat, attrs: []string{objectio.PhysicalAddr_Attr, "a"},
				writtenNextColSeqnum: 1, tnStore: catalogCreateTNStoreForTest(),
			})
			ws.Unlock()
			require.Equal(t, op.SnapshotTS(), ws.pendingInsertMinSnapshotTS)

			// A reconnect replaced the catalog with one whose history starts
			// after the advanced snapshot. The ID lookup must reach storage.
			snap := timestamp.Timestamp{PhysicalTime: 20}
			op.SetSnapshotTS(snap)
			cc := cache.NewCatalog()
			cc.UpdateDuration(types.BuildTS(30, 0), types.MaxTs())
			eng.catalog.Store(cc)
			insertTempCatalogDatabase(t, eng, ws, types.BuildTS(5, 0))
			query := fmt.Sprintf(catalog.MoTablesQueryNameById, tempCatalogAccountID, 42)
			exec.EXPECT().Exec(gomock.Any(), query, gomock.Any()).DoAndReturn(
				func(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
					// Use the actual executor admission guard while Commit owns the parent.
					_, err := client.EnterExecutorSQL(op, nil, sql)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnClosed), "%v", err)
					reader := opts.Txn()
					token, err := client.EnterExecutorSQL(reader, nil, sql)
					if err != nil {
						return executor.Result{}, err
					}
					defer reader.ExitRunSqlWithToken(token)
					require.Equal(t, snap, reader.SnapshotTS())
					if tc.readErr != nil {
						return executor.Result{}, tc.readErr
					}
					// Supply the corresponding schema for the subsequent name lookup.
					insertTempCatalogTable(t, eng, ws, catalog.Table{
						AccountId: tempCatalogAccountID, DatabaseId: tempCatalogDatabaseID,
						DatabaseName: tempCatalogDatabase, TableId: 42, TableName: "tbl",
						ExtraInfo: api.MustMarshalTblExtra(&api.SchemaExtra{
							FeatureFlag: features.SchemaEvolved, NextColSeqnum: tc.nextSeq,
						}),
					}, types.BuildTS(15, 0))
					result := executor.NewMemResult([]types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()}, ws.proc.Mp())
					result.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendStringRows(result, 0, []string{"tbl"}))
					require.NoError(t, executor.AppendStringRows(result, 1, []string{tempCatalogDatabase}))
					return result.GetResult(), nil
				})
			err := op.Commit(ctx)
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
				require.True(t, ws.validatedInsertSnapshotTS.IsEmpty())
			} else if tc.nextSeq == 1 {
				require.NoError(t, err)
				require.Equal(t, snap, ws.validatedInsertSnapshotTS)
			} else {
				// Commit joins the validation error with any rollback error.
				var schemaErr *moerr.Error
				require.ErrorAs(t, err, &schemaErr)
				require.Equal(t, uint16(moerr.ErrTxnNeedRetryWithDefChanged), schemaErr.ErrorCode())
				require.True(t, ws.validatedInsertSnapshotTS.IsEmpty())
			}
		})
	}
}
