// Copyright 2022 Matrix Origin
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
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/mergeutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
)

//func (txn *Transaction) getObjInfos(
//	ctx context.Context,
//	tbl *txnTable,
//) (objs []logtailreplay.ObjectEntry, err error) {
//	ts := types.TimestampToTS(txn.op.SnapshotTS())
//	state, err := tbl.getPartitionState(ctx)
//	if err != nil {
//		return nil, err
//	}
//	iter, err := state.NewObjectsIter(ts)
//	if err != nil {
//		return nil, err
//	}
//	for iter.Next() {
//		entry := iter.Entry()
//		objs = append(objs, entry)
//	}
//	iter.Close()
//	return
//}

// detecting whether a transaction is a read-only transaction
func (txn *Transaction) ReadOnly() bool {
	return txn.readOnly.Load()
}

func (txn *Transaction) accountWorkspaceEntryLocked(entry *Entry) {
	if entry.accountedSize != 0 {
		panic("BUG: workspace entry is already accounted")
	}
	if entry.bat == nil {
		return
	}

	entry.accountedSize = uint64(entry.bat.Size())
	txn.workspaceSize += entry.accountedSize
	txn.adjustFlushedTombstonesLocked(entry, 1)
	if entry.fileName != "" || catalog.IsSystemTable(entry.tableId) {
		return
	}

	switch entry.typ {
	case INSERT:
		txn.approximateInMemInsertSize += entry.accountedSize
		txn.approximateInMemInsertCnt += entry.bat.RowCount()
	case DELETE:
		txn.approximateInMemDeleteCnt += entry.bat.RowCount()
	}
}

func (txn *Transaction) unaccountWorkspaceEntryLocked(entry *Entry) {
	if entry.bat == nil {
		if entry.accountedSize != 0 {
			panic("BUG: nil workspace entry has accounted bytes")
		}
		return
	}
	if entry.accountedSize != uint64(entry.bat.Size()) {
		panic("BUG: workspace entry changed outside accounting helpers")
	}
	if txn.workspaceSize < entry.accountedSize {
		panic("BUG: workspace size accounting underflow")
	}

	txn.workspaceSize -= entry.accountedSize
	txn.adjustFlushedTombstonesLocked(entry, -1)
	if entry.fileName == "" && !catalog.IsSystemTable(entry.tableId) {
		switch entry.typ {
		case INSERT:
			if txn.approximateInMemInsertSize < entry.accountedSize ||
				txn.approximateInMemInsertCnt < entry.bat.RowCount() {
				panic("BUG: in-memory insert accounting underflow")
			}
			txn.approximateInMemInsertSize -= entry.accountedSize
			txn.approximateInMemInsertCnt -= entry.bat.RowCount()
		case DELETE:
			if txn.approximateInMemDeleteCnt < entry.bat.RowCount() {
				panic("BUG: in-memory delete accounting underflow")
			}
			txn.approximateInMemDeleteCnt -= entry.bat.RowCount()
		}
	}
	entry.accountedSize = 0
}

func (txn *Transaction) adjustFlushedTombstonesLocked(entry *Entry, delta int) {
	if entry.typ == DELETE && entry.fileName != "" {
		// File-backed DELETE entries store object stats in the first vector.
		txn.flushedTombstones.adjust(entry.tableId, entry.bat.Vecs[0], delta)
	}
}

func (txn *Transaction) appendWorkspaceEntryLocked(entry Entry) {
	txn.accountWorkspaceEntryLocked(&entry)
	txn.writes = append(txn.writes, entry)
}

// A CREATE followed by ALTER in the same transaction is folded into one
// CREATE request at the TN. Its transferred writes must depend on the final
// schema epoch, since the intermediate generations are never sent to the TN.
func (txn *Transaction) transferWorkspaceWritesForAlterLocked(
	tableId uint64,
	tableName string,
	renameColMap map[string]string,
	previousEpoch, successorEpoch uint32,
) error {
	if previousEpoch != successorEpoch {
		if err := txn.requireAutoIncrEpochFenceCommit(successorEpoch, true); err != nil {
			return err
		}
	}
	for i, n := 0, len(txn.writes); i < n; i++ {
		if cur := txn.writes[i]; cur.tableId == tableId && cur.bat != nil && cur.bat.RowCount() > 0 {
			if sels, exist := txn.batchSelectList[cur.bat]; exist && len(sels) == cur.bat.RowCount() {
				continue
			}
			transferred := cur
			transferred.tableName = tableName // in case renaming
			// Only the creator's proven predecessor dependency can transfer.
			// Preserve unknown and mismatched epochs for the normal TN check.
			if transferred.autoIncrEpochKnown && transferred.autoIncrEpoch == previousEpoch {
				transferred.autoIncrEpoch = successorEpoch
			}
			var err error
			transferred.bat, err = cur.bat.Dup(txn.proc.Mp())
			transferred.accountedSize = 0
			if err != nil {
				return err
			}
			if len(renameColMap) > 0 {
				for i, attr := range transferred.bat.Attrs {
					if newName, ok := renameColMap[attr]; ok {
						transferred.bat.Attrs[i] = newName
					}
				}
			}
			txn.appendWorkspaceEntryLocked(transferred)
			txn.transferWorkspaceObjectSummariesLocked(cur, transferred)
			txn.selectAllBatchRowsLocked(cur.bat)
		}
	}
	return nil
}

// Compaction uses the summary both to open the table and to find the metadata
// batch to rewrite. Both references must follow a file-backed write through ALTER.
func (txn *Transaction) transferWorkspaceObjectSummariesLocked(from, to Entry) {
	if from.typ != INSERT || from.fileName == "" || len(from.bat.Attrs) == 0 || from.bat.Attrs[0] != catalog.BlockMeta_BlockInfo {
		return
	}
	objects := txn.cnObjsSummary[from.tableId]
	if len(objects) == 0 {
		return
	}
	type previousSummary struct {
		id      types.Objectid
		summary Summary
	}
	col, area := vector.MustVarlenaRawData(from.bat.Vecs[1])
	previous := make([]previousSummary, 0, len(col))
	for i := range col {
		stats := objectio.ObjectStats(col[i].GetByteSlice(area))
		id := *stats.ObjectName().ObjectId()
		summary, ok := objects[id]
		if !ok || summary.objBat != from.bat {
			continue
		}
		previous = append(previous, previousSummary{id: id, summary: summary})
		summary.tbName = to.tableName
		summary.objBat = to.bat
		summary.autoIncrEpoch = to.autoIncrEpoch
		summary.autoIncrEpochKnown = to.autoIncrEpochKnown
		objects[id] = summary
	}
	if len(previous) != 0 {
		txn.restoreTxnTableFunc = append(txn.restoreTxnTableFunc, func() {
			for _, obj := range previous {
				objects[obj.id] = obj.summary
			}
		})
	}
}

func (txn *Transaction) releaseWorkspaceEntryBatchLocked(idx int) {
	entry := &txn.writes[idx]
	if entry.bat == nil {
		return
	}

	bat := entry.bat
	txn.unaccountWorkspaceEntryLocked(entry)
	delete(txn.batchSelectList, bat)
	txn.releaseWorkspaceBatchLocked(bat)
	entry.bat = nil
}

func (txn *Transaction) shrinkWorkspaceEntryBatchLocked(idx int, sels []int64) {
	entry := &txn.writes[idx]
	if entry.bat == nil {
		return
	}
	if txn.batchPinned(entry.bat) {
		return
	}
	bat := entry.bat
	if len(sels) == 0 {
		delete(txn.batchSelectList, bat)
		return
	}

	slices.Sort(sels)
	sels = slices.Compact(sels)
	txn.unaccountWorkspaceEntryLocked(entry)
	shrinkBatchWithRowids(bat, sels)
	txn.accountWorkspaceEntryLocked(entry)
	delete(txn.batchSelectList, bat)
}

func (txn *Transaction) mergeWorkspaceEntryBatchesLocked(
	ctx context.Context,
	dstIdx int64,
	srcIdx int64,
) error {
	dst := &txn.writes[dstIdx]
	src := &txn.writes[srcIdx]
	txn.unaccountWorkspaceEntryLocked(dst)
	txn.unaccountWorkspaceEntryLocked(src)

	if _, err := dst.bat.Append(ctx, txn.proc.Mp(), src.bat); err != nil {
		// Append may have mutated some destination vectors before failing.
		// Restore accounting from the two batches' actual states.
		txn.accountWorkspaceEntryLocked(dst)
		txn.accountWorkspaceEntryLocked(src)
		return err
	}

	txn.accountWorkspaceEntryLocked(dst)
	delete(txn.batchSelectList, src.bat)
	src.bat.Clean(txn.proc.GetMPool())
	src.bat = nil
	return nil
}

func (txn *Transaction) checkWorkspaceAccountingLocked() error {
	var workspaceSize uint64
	var insertSize uint64
	var insertCnt int
	var deleteCnt int
	for i := range txn.writes {
		entry := &txn.writes[i]
		if entry.bat == nil {
			if entry.accountedSize != 0 {
				return moerr.NewInternalErrorNoCtxf("entry %d: nil batch accounts %d bytes", i, entry.accountedSize)
			}
			continue
		}
		size := uint64(entry.bat.Size())
		if entry.accountedSize != size {
			return moerr.NewInternalErrorNoCtxf("entry %d: accounted size %d, batch size %d", i, entry.accountedSize, size)
		}
		workspaceSize += size
		if entry.fileName != "" || catalog.IsSystemTable(entry.tableId) {
			continue
		}
		switch entry.typ {
		case INSERT:
			insertSize += size
			insertCnt += entry.bat.RowCount()
		case DELETE:
			deleteCnt += entry.bat.RowCount()
		}
	}

	if txn.workspaceSize != workspaceSize ||
		txn.approximateInMemInsertSize != insertSize ||
		txn.approximateInMemInsertCnt != insertCnt ||
		txn.approximateInMemDeleteCnt != deleteCnt {
		return moerr.NewInternalErrorNoCtxf(
			"workspace accounting mismatch: workspace %d/%d, insert bytes %d/%d, insert rows %d/%d, delete rows %d/%d",
			txn.workspaceSize, workspaceSize,
			txn.approximateInMemInsertSize, insertSize,
			txn.approximateInMemInsertCnt, insertCnt,
			txn.approximateInMemDeleteCnt, deleteCnt,
		)
	}
	return nil
}

func (txn *Transaction) assertWorkspaceAccountingLocked() {
	if txn.engine != nil && txn.engine.config.checkWorkspaceAccounting {
		if err := txn.checkWorkspaceAccountingLocked(); err != nil {
			panic(err)
		}
		return
	}
	common.DoIfDebugEnabled(func() {
		if err := txn.checkWorkspaceAccountingLocked(); err != nil {
			panic(err)
		}
	})
}

// WriteBatch used to write data to the transaction buffer
// insert/delete/update all use this api
// truncate : it denotes the batch with typ DELETE on mo_tables is generated when Truncating
// a table.
//
// NOTE: For Insert type, rowid is generated in this function.
// Be carefule use this function multiple times for the same batch
func (txn *Transaction) WriteBatch(
	typ int, note string,
	accountId uint32,
	databaseId uint64,
	tableId uint64,
	databaseName string,
	tableName string,
	bat *batch.Batch,
	tnStore DNStore) (genRowidVec *vector.Vector, err error) {
	ctx := context.Background()
	if txn.proc != nil && txn.proc.Ctx != nil {
		ctx = txn.proc.Ctx
	}
	return txn.writeBatchWithAutoIncrEpochKnown(ctx, typ, note, accountId, databaseId, tableId,
		databaseName, tableName, bat, tnStore, 0, false)
}

func (txn *Transaction) writeBatchWithAutoIncrEpoch(
	ctx context.Context,
	typ int, note string,
	accountId uint32,
	databaseId uint64,
	tableId uint64,
	databaseName string,
	tableName string,
	bat *batch.Batch,
	tnStore DNStore,
	autoIncrEpoch uint32,
) (genRowidVec *vector.Vector, err error) {
	return txn.writeBatchWithAutoIncrEpochKnown(ctx, typ, note, accountId, databaseId, tableId,
		databaseName, tableName, bat, tnStore, autoIncrEpoch, true)
}

func (txn *Transaction) writeBatchWithAutoIncrEpochKnown(
	ctx context.Context,
	typ int, note string,
	accountId uint32,
	databaseId uint64,
	tableId uint64,
	databaseName string,
	tableName string,
	bat *batch.Batch,
	tnStore DNStore,
	autoIncrEpoch uint32,
	autoIncrEpochKnown bool,
) (genRowidVec *vector.Vector, err error) {
	if ctx == nil {
		return nil, moerr.NewInvalidInputNoCtx("disttae workspace write context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e, err := txn.prepareWriteEntry(ctx, Entry{
		typ: typ, note: note, accountId: accountId, databaseId: databaseId,
		tableId: tableId, databaseName: databaseName, tableName: tableName,
		bat: bat, tnStore: tnStore, autoIncrEpoch: autoIncrEpoch,
		autoIncrEpochKnown: autoIncrEpochKnown,
	})
	if err != nil {
		return nil, err
	}
	if err = txn.sortDeleteBatch(e); err != nil {
		return nil, err
	}

	start := time.Now()
	seq := txn.op.NextSequence()
	trace.GetService(txn.proc.GetService()).AddTxnDurationAction(
		txn.op,
		client.WorkspaceWriteEvent,
		seq,
		tableId,
		0,
		nil)
	defer func() {
		trace.GetService(txn.proc.GetService()).AddTxnDurationAction(
			txn.op,
			client.WorkspaceWriteEvent,
			seq,
			tableId,
			time.Since(start),
			nil)
	}()

	txn.Lock()
	defer txn.Unlock()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return txn.appendBatchLocked(e)
}

// writeMultiBlockInsert borrows the input. Workspace scans and in-memory
// deletes use a rowid's block-local offset as an index into its entry. Keep
// each block in its own batch, including for large ORDER BY ... LIMIT updates.
func (txn *Transaction) writeMultiBlockInsert(ctx context.Context, e Entry) error {
	if ctx == nil {
		return moerr.NewInvalidInputNoCtx("disttae workspace write context is nil")
	}
	e, err := txn.prepareWriteEntry(ctx, e)
	if err != nil {
		return err
	}
	src, mp := e.bat, txn.proc.Mp()
	const limit = options.DefaultBlockMaxRows
	parts := make([]*batch.Batch, 0, (src.RowCount()+limit-1)/limit)
	defer func() {
		for _, b := range parts {
			b.Clean(mp)
		}
	}()
	for start := 0; start < src.RowCount(); start += limit {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		b := batch.NewWithSize(len(src.Vecs))
		parts = append(parts, b)
		b.Attrs = slices.Clone(src.Attrs)
		for j, col := range src.Vecs {
			b.Vecs[j] = vector.NewVec(*col.GetType())
		}
		if err := b.UnionWindow(src, start, min(limit, src.RowCount()-start), mp); err != nil {
			return err
		}
	}

	// Prepare every block before publishing any part of this write.
	txn.Lock()
	defer txn.Unlock()
	for _, b := range parts {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		ids, err := txn.batchAllocNewRowIds(b.RowCount())
		if err != nil {
			return err
		}
		b.InsertVector(0, objectio.PhysicalAddr_Attr, ids)
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	for _, b := range parts {
		e.bat = b
		txn.publishWriteEntryLocked(e)
	}
	parts = nil // ownership transferred to the workspace
	return nil
}

// appendBatchLocked publishes a single prepared workspace entry.
func (txn *Transaction) appendBatchLocked(e Entry) (genRowidVec *vector.Vector, err error) {
	typ, bat := e.typ, e.bat
	databaseName, tableName := e.databaseName, e.tableName
	// generate rowid for insert
	// TODO(aptend): move this outside WriteBatch? Call twice for the same batch will generate different rowid
	if typ == INSERT {
		if bat.Vecs[0].GetType().Oid == types.T_Rowid {
			panic("rowid should not be generated in Insert WriteBatch")
		}

		ll := bat.RowCount()
		rowIdVec, err := txn.batchAllocNewRowIds(ll)
		defer func() {
			if rowIdVec != nil {
				rowIdVec.Free(txn.proc.Mp())
			}
		}()

		if err != nil {
			return nil, err
		}

		rowIds := vector.MustFixedColNoTypeCheck[types.Rowid](rowIdVec)

		genRowidVec = vector.NewVec(types.T_Rowid.ToType())
		for i := 0; i < ll; i++ {
			if err := vector.AppendFixed(
				genRowidVec,
				rowIds[i],
				false,
				txn.proc.Mp(),
			); err != nil {
				return nil, err
			}
		}
		bat.InsertVector(0, objectio.PhysicalAddr_Attr, genRowidVec)

	}

	if injected, logLevel := objectio.LogWorkspaceInjected(
		databaseName, tableName,
	); injected {
		if logLevel == 0 {
			rowCnt := 0
			if bat != nil {
				rowCnt = bat.RowCount()
			}
			logutil.Info(
				"INJECT-LOG-WORKSPACE",
				zap.String("table", tableName),
				zap.String("db", databaseName),
				zap.String("txn", txn.op.Txn().DebugString()),
				zap.String("typ", typesNames[typ]),
				zap.Int("offset", len(txn.writes)),
				zap.Int("rows", rowCnt),
			)
		} else {
			maxCnt := 10
			if logLevel > 1 && bat != nil {
				maxCnt = bat.RowCount()
			}
			var dataStr string
			if bat != nil {
				dataStr = common.MoBatchToString(bat, maxCnt)
			}
			logutil.Info(
				"INJECT-LOG-WORKSPACE",
				zap.String("table", tableName),
				zap.String("db", databaseName),
				zap.String("txn", txn.op.Txn().DebugString()),
				zap.String("typ", typesNames[typ]),
				zap.Int("offset", len(txn.writes)),
				zap.String("data", dataStr),
			)
		}
	}

	txn.publishWriteEntryLocked(e)

	return
}

// prepareWriteEntry resolves metadata outside txn.Lock: table lookup can run
// internal SQL. Delete partitioning can then prepare only its residual TN rows
// before publishing any workspace selection or object-delete state.
func (txn *Transaction) prepareWriteEntry(ctx context.Context, e Entry) (Entry, error) {
	if err := context.Cause(ctx); err != nil {
		return e, err
	}
	if err := txn.requireAutoIncrEpochFenceCommit(e.autoIncrEpoch, e.autoIncrEpochKnown); err != nil {
		return e, err
	}
	e.pkCheckPos = -1
	if e.typ == INSERT || e.typ == DELETE {
		var err error
		e.pkCheckPos, e.pkCheckReady, err = txn.resolvePKCheckPosForWrite(ctx, e.typ,
			e.accountId, e.databaseName, e.tableName, e.tableId, e.bat)
		if err != nil {
			return e, err
		}
		if e.typ == INSERT && e.pkCheckPos >= 0 {
			e.pkCheckPos++ // The publisher prepends the generated RowID.
		}
	}
	return e, context.Cause(ctx)
}

func (txn *Transaction) sortDeleteBatch(e Entry) error {
	if e.typ == DELETE && !catalog.IsSystemTable(e.tableId) && e.bat != nil && e.bat.RowCount() > 1 {
		if err := mergeutil.SortColumnsByIndex(e.bat.Vecs, 0, txn.proc.Mp()); err != nil {
			return err
		}
		e.bat.Vecs[0].SetSorted(true)
		e.bat.Vecs[1].SetSorted(true)
	}
	return nil
}

func (txn *Transaction) publishWriteEntryLocked(e Entry) {
	txn.readOnly.Store(false)
	txn.appendWorkspaceEntryLocked(e)
	txn.pkCount += e.bat.RowCount()
	trace.GetService(txn.proc.GetService()).TxnWrite(txn.op, e.tableId, typesNames[e.typ], e.bat)
}

func (txn *Transaction) dumpBatch(ctx context.Context, offset int) error {
	txn.Lock()
	defer txn.Unlock()
	return txn.dumpBatchLocked(ctx, offset)
}

func checkPKDupGeneric[T comparable](
	mp map[any]bool,
	t *types.Type,
	pk *vector.Vector,
	vals []T,
	start, count int) (bool, string) {
	nsp := pk.GetNulls()
	for i, v := range vals[start : start+count] {
		// SQL standard: NULL != NULL, skip NULLs from duplicate check
		if nsp.Contains(uint64(start + i)) {
			continue
		}
		if _, ok := mp[v]; ok {
			entry := common.TypeStringValue(*t, v, false)
			return true, entry
		}
		mp[v] = true
	}
	return false, ""
}

// checkPKDupArray de-duplicates a narrow vector (bf16/f16/int8/uint8) primary-key
// column by its textual form, mirroring the T_array_float32/float64 cases. Vector
// columns are rejected as primary keys at DDL admission (build_ddl.go inline,
// checkPrimaryKeyPartType for ALTER, build_index_util.go for table-level), so this
// is defense-in-depth: it keeps checkPKDup from reaching its default panic if a
// narrow-vector pk ever arrives here.
func checkPKDupArray[T types.ArrayElement](
	mp map[any]bool,
	t *types.Type,
	pk *vector.Vector,
	start, count int) (bool, string) {
	nsp := pk.GetNulls()
	for i := start; i < start+count; i++ {
		if nsp.Contains(uint64(i)) {
			continue
		}
		v := types.ArrayToString[T](vector.GetArrayAt[T](pk, i))
		if _, ok := mp[v]; ok {
			entry := common.TypeStringValue(*t, pk.GetBytesAt(i), false)
			return true, entry
		}
		mp[v] = true
	}
	return false, ""
}

func checkPKDup(
	mp map[any]bool,
	pk *vector.Vector,
	start, count int) (bool, string) {
	colType := pk.GetType()
	switch colType.Oid {
	case types.T_bool:
		vs := vector.MustFixedColNoTypeCheck[bool](pk)
		return checkPKDupGeneric[bool](mp, colType, pk, vs, start, count)
	case types.T_bit:
		vs := vector.MustFixedColNoTypeCheck[uint64](pk)
		return checkPKDupGeneric[uint64](mp, colType, pk, vs, start, count)
	case types.T_int8:
		vs := vector.MustFixedColNoTypeCheck[int8](pk)
		return checkPKDupGeneric[int8](mp, colType, pk, vs, start, count)
	case types.T_int16:
		vs := vector.MustFixedColNoTypeCheck[int16](pk)
		return checkPKDupGeneric[int16](mp, colType, pk, vs, start, count)
	case types.T_int32:
		vs := vector.MustFixedColNoTypeCheck[int32](pk)
		return checkPKDupGeneric[int32](mp, colType, pk, vs, start, count)
	case types.T_int64:
		vs := vector.MustFixedColNoTypeCheck[int64](pk)
		return checkPKDupGeneric[int64](mp, colType, pk, vs, start, count)
	case types.T_uint8:
		vs := vector.MustFixedColNoTypeCheck[uint8](pk)
		return checkPKDupGeneric[uint8](mp, colType, pk, vs, start, count)
	case types.T_uint16:
		vs := vector.MustFixedColNoTypeCheck[uint16](pk)
		return checkPKDupGeneric[uint16](mp, colType, pk, vs, start, count)
	case types.T_uint32:
		vs := vector.MustFixedColNoTypeCheck[uint32](pk)
		return checkPKDupGeneric[uint32](mp, colType, pk, vs, start, count)
	case types.T_uint64:
		vs := vector.MustFixedColNoTypeCheck[uint64](pk)
		return checkPKDupGeneric[uint64](mp, colType, pk, vs, start, count)
	case types.T_decimal64:
		vs := vector.MustFixedColNoTypeCheck[types.Decimal64](pk)
		return checkPKDupGeneric[types.Decimal64](mp, colType, pk, vs, start, count)
	case types.T_decimal128:
		vs := vector.MustFixedColNoTypeCheck[types.Decimal128](pk)
		return checkPKDupGeneric[types.Decimal128](mp, colType, pk, vs, start, count)
	case types.T_uuid:
		vs := vector.MustFixedColNoTypeCheck[types.Uuid](pk)
		return checkPKDupGeneric[types.Uuid](mp, colType, pk, vs, start, count)
	case types.T_float32:
		vs := vector.MustFixedColNoTypeCheck[float32](pk)
		return checkPKDupGeneric[float32](mp, colType, pk, vs, start, count)
	case types.T_float64:
		vs := vector.MustFixedColNoTypeCheck[float64](pk)
		return checkPKDupGeneric[float64](mp, colType, pk, vs, start, count)
	case types.T_date:
		vs := vector.MustFixedColNoTypeCheck[types.Date](pk)
		return checkPKDupGeneric[types.Date](mp, colType, pk, vs, start, count)
	case types.T_timestamp:
		vs := vector.MustFixedColNoTypeCheck[types.Timestamp](pk)
		return checkPKDupGeneric[types.Timestamp](mp, colType, pk, vs, start, count)
	case types.T_time:
		vs := vector.MustFixedColNoTypeCheck[types.Time](pk)
		return checkPKDupGeneric[types.Time](mp, colType, pk, vs, start, count)
	case types.T_datetime:
		vs := vector.MustFixedColNoTypeCheck[types.Datetime](pk)
		return checkPKDupGeneric[types.Datetime](mp, colType, pk, vs, start, count)
	case types.T_enum:
		vs := vector.MustFixedColNoTypeCheck[types.Enum](pk)
		return checkPKDupGeneric[types.Enum](mp, colType, pk, vs, start, count)
	case types.T_TS:
		vs := vector.MustFixedColNoTypeCheck[types.TS](pk)
		return checkPKDupGeneric[types.TS](mp, colType, pk, vs, start, count)
	case types.T_Rowid:
		vs := vector.MustFixedColNoTypeCheck[types.Rowid](pk)
		return checkPKDupGeneric[types.Rowid](mp, colType, pk, vs, start, count)
	case types.T_Blockid:
		vs := vector.MustFixedColNoTypeCheck[types.Blockid](pk)
		return checkPKDupGeneric[types.Blockid](mp, colType, pk, vs, start, count)
	case types.T_char, types.T_varchar, types.T_json,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
		nsp := pk.GetNulls()
		for i := start; i < start+count; i++ {
			if nsp.Contains(uint64(i)) {
				continue
			}
			v := pk.UnsafeGetStringAt(i)
			if _, ok := mp[v]; ok {
				entry := common.TypeStringValue(*colType, []byte(v), false)
				return true, entry
			}
			mp[v] = true
		}
	case types.T_array_float32:
		nsp := pk.GetNulls()
		for i := start; i < start+count; i++ {
			if nsp.Contains(uint64(i)) {
				continue
			}
			v := types.ArrayToString[float32](vector.GetArrayAt[float32](pk, i))
			if _, ok := mp[v]; ok {
				entry := common.TypeStringValue(*colType, pk.GetBytesAt(i), false)
				return true, entry
			}
			mp[v] = true
		}
	case types.T_array_float64:
		nsp := pk.GetNulls()
		for i := start; i < start+count; i++ {
			if nsp.Contains(uint64(i)) {
				continue
			}
			v := types.ArrayToString[float64](vector.GetArrayAt[float64](pk, i))
			if _, ok := mp[v]; ok {
				entry := common.TypeStringValue(*colType, pk.GetBytesAt(i), false)
				return true, entry
			}
			mp[v] = true
		}
	case types.T_array_bf16:
		if found, entry := checkPKDupArray[types.BF16](mp, colType, pk, start, count); found {
			return true, entry
		}
	case types.T_array_float16:
		if found, entry := checkPKDupArray[types.Float16](mp, colType, pk, start, count); found {
			return true, entry
		}
	case types.T_array_int8:
		if found, entry := checkPKDupArray[int8](mp, colType, pk, start, count); found {
			return true, entry
		}
	case types.T_array_uint8:
		if found, entry := checkPKDupArray[uint8](mp, colType, pk, start, count); found {
			return true, entry
		}
	default:
		panic(moerr.NewInternalErrorNoCtxf("%s not supported", pk.GetType().String()))
	}
	return false, ""
}

// checkDup check whether the txn.writes has duplicate pk entry
func (txn *Transaction) checkDup(ctx context.Context) error {
	start := time.Now()
	defer func() {
		v2.TxnCheckPKDupDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	// Legacy fallback metadata path for entries that do not carry write-time PK info.
	tablesDef := make(map[uint64]*plan.TableDef)
	pkIndex := make(map[uint64]int)

	insertPks := make(map[uint64]map[any]bool)
	delPks := make(map[uint64]map[any]bool)

	legacyPKIndex := func(e Entry) (int, error) {
		if idx, ok := pkIndex[e.tableId]; ok {
			return idx, nil
		}
		if _, ok := tablesDef[e.tableId]; !ok {
			tbl, err := txn.getTable(ctx, e.accountId, e.databaseName, e.tableName)
			if err != nil {
				return -1, err
			}
			tablesDef[e.tableId] = tbl.GetTableDef(txn.proc.Ctx)
		}
		tableDef := tablesDef[e.tableId]
		pkIndex[e.tableId] = -1
		if tableDef != nil && tableDef.Pkey != nil {
			for idx, colDef := range tableDef.Cols {
				if colDef.Name == tableDef.Pkey.PkeyColName {
					if colDef.Name != catalog.FakePrimaryKeyColName &&
						colDef.Name != catalog.CPrimaryKeyColName {
						pkIndex[e.tableId] = idx
					}
					break
				}
			}
		}
		return pkIndex[e.tableId], nil
	}

	for _, e := range txn.writes {
		if e.bat == nil || e.bat.RowCount() == 0 {
			continue
		}
		if e.fileName != "" {
			continue
		}
		if e.isCatalog() {
			continue
		}

		dbkey := genDatabaseKey(e.accountId, e.databaseName)
		if txn.databaseOps.existAndDeleted(dbkey) {
			continue
		}

		tableKey := genTableKey(e.accountId, e.tableName, e.databaseId, e.databaseName)
		if txn.tableOps.existAndDeleted(tableKey) {
			continue
		}

		if e.typ == INSERT {
			fallbackToLegacy := !e.pkCheckReady
			if e.pkCheckReady {
				index := e.pkCheckPos
				if index >= 0 {
					if index >= len(e.bat.Vecs) || index >= len(e.bat.Attrs) {
						logutil.Warnf("pk check pos out of range, database:%s, table:%s, pos:%d, attrs:%v",
							e.databaseName, e.tableName, index, e.bat.Attrs)
						fallbackToLegacy = true
					} else {
						if _, ok := insertPks[e.tableId]; !ok {
							insertPks[e.tableId] = make(map[any]bool)
						}
						if dup, pk := checkPKDup(
							insertPks[e.tableId],
							e.bat.Vecs[index],
							0,
							e.bat.RowCount()); dup {
							logutil.Errorf("txn:%s wants to insert duplicate primary key:%s in table:[%v-%v:%s-%s], mode:%s",
								hex.EncodeToString(txn.op.Txn().ID),
								pk,
								e.databaseId,
								e.tableId,
								e.databaseName,
								e.tableName,
								"write-entry")
							return moerr.NewDuplicateEntryNoCtx(pk, e.bat.Attrs[index])
						}
					}
				}
				if !fallbackToLegacy {
					continue
				}
			}

			bat := e.bat
			index, err := legacyPKIndex(e)
			if err != nil {
				return err
			}
			if index != -1 {
				if *bat.Vecs[0].GetType() == types.T_Rowid.ToType() {
					bat2 := batch.NewWithSize(len(bat.Vecs) - 1)
					bat2.SetAttributes(bat.Attrs[1:])
					bat2.Vecs = bat.Vecs[1:]
					bat2.SetRowCount(bat.Vecs[0].Length())
					bat = bat2
				}
				if _, ok := insertPks[e.tableId]; !ok {
					insertPks[e.tableId] = make(map[any]bool)
				}
				if dup, pk := checkPKDup(
					insertPks[e.tableId],
					bat.Vecs[index],
					0,
					bat.RowCount()); dup {
					logutil.Errorf("txn:%s wants to insert duplicate primary key:%s in table:[%v-%v:%s-%s], mode:%s",
						hex.EncodeToString(txn.op.Txn().ID),
						pk,
						e.databaseId,
						e.tableId,
						e.databaseName,
						e.tableName,
						"legacy-tabledef")
					return moerr.NewDuplicateEntryNoCtx(pk, bat.Attrs[index])
				}
			}
			continue
		}
		//if entry.tyep is DELETE, then e.bat.Vecs[0] is rowid,e.bat.Vecs[1] is PK
		if e.typ == DELETE {
			fallbackToLegacy := !e.pkCheckReady
			if e.pkCheckReady {
				index := e.pkCheckPos
				if index >= 0 {
					if index >= len(e.bat.Vecs) || index >= len(e.bat.Attrs) {
						logutil.Warnf("pk check pos out of range, database:%s, table:%s, pos:%d, attrs:%v",
							e.databaseName, e.tableName, index, e.bat.Attrs)
						fallbackToLegacy = true
					} else {
						if _, ok := delPks[e.tableId]; !ok {
							delPks[e.tableId] = make(map[any]bool)
						}
						if dup, pk := checkPKDup(
							delPks[e.tableId],
							e.bat.Vecs[index],
							0,
							e.bat.RowCount()); dup {
							logutil.Errorf("txn:%s wants to delete duplicate primary key:%s in table:[%v-%v:%s-%s], mode:%s",
								hex.EncodeToString(txn.op.Txn().ID),
								pk,
								e.databaseId,
								e.tableId,
								e.databaseName,
								e.tableName,
								"write-entry")
							return moerr.NewDuplicateEntryNoCtx(pk, e.bat.Attrs[index])
						}
					}
				}
				if !fallbackToLegacy {
					continue
				}
			}

			if len(e.bat.Vecs) < 2 {
				logutil.Warnf("delete has no pk, database:%s, table:%s",
					e.databaseName, e.tableName)
				continue
			}
			index, err := legacyPKIndex(e)
			if err != nil {
				return err
			}
			if index != -1 {
				if _, ok := delPks[e.tableId]; !ok {
					delPks[e.tableId] = make(map[any]bool)
				}
				if dup, pk := checkPKDup(
					delPks[e.tableId],
					e.bat.Vecs[1],
					0,
					e.bat.RowCount()); dup {
					logutil.Errorf("txn:%s wants to delete duplicate primary key:%s in table:[%v-%v:%s-%s], mode:%s",
						hex.EncodeToString(txn.op.Txn().ID),
						pk,
						e.databaseId,
						e.tableId,
						e.databaseName,
						e.tableName,
						"legacy-tabledef")
					return moerr.NewDuplicateEntryNoCtx(pk, e.bat.Attrs[1])
				}
			}
		}
	}
	return nil
}

// dumpBatch if txn.workspaceSize is larger than threshold, cn will write workspace to s3
// start from write offset.   Pass in offset -1 to dump all.   Note that dump all will
// modify txn.writes, so it can only be called right before txn.commit.
// scanInMemWriteSize sums non-catalog row batches of typ in writes[from:].
func (txn *Transaction) scanInMemWriteSize(from int, typ int) uint64 {
	var size uint64
	for i := from; i < len(txn.writes); i++ {
		if txn.writes[i].isCatalog() {
			continue
		}
		if txn.writes[i].bat == nil || txn.writes[i].bat.RowCount() == 0 {
			continue
		}
		if txn.writes[i].typ == typ && txn.writes[i].fileName == "" {
			size += uint64(txn.writes[i].bat.Size())
		}
	}
	return size
}

func (txn *Transaction) dumpBatchLocked(ctx context.Context, offset int) error {
	var size uint64
	var pkCount int

	// Check fault injection first - if enabled, force flush
	forceFlush := objectio.CNWorkspaceForceFlushInjected()

	//offset < 0 indicates commit.
	if offset < 0 {
		if !forceFlush && txn.approximateInMemInsertSize < txn.commitWorkspaceThreshold &&
			txn.approximateInMemInsertCnt < txn.engine.config.insertEntryMaxCount &&
			txn.approximateInMemDeleteCnt < txn.engine.config.insertEntryMaxCount &&
			(txn.approximateInMemDeleteCnt == 0 || txn.scanInMemWriteSize(0, DELETE) < txn.commitWorkspaceThreshold) {
			return nil
		}
	} else {
		if !forceFlush && txn.approximateInMemInsertSize < txn.writeWorkspaceThreshold {
			return nil
		}
	}

	dumpAll := offset < 0
	if dumpAll {
		offset = 0
	}

	if !dumpAll && !forceFlush {
		forceDump := false
		size = txn.scanInMemWriteSize(offset, INSERT)
		if size < txn.writeWorkspaceThreshold {
			// Safety valve: even though the current statement's writes are small,
			// the global workspace may have accumulated too much data (e.g., when
			// IncrStatementID is disabled during HNSW index creation via RunSql).
			// In that case, rescan from the current statement's start to dump all
			// accumulated data within this statement. We use the statement boundary
			// (not 0) to avoid compacting prior statements' entries, which would
			// break offsets[] used by RollbackLastStatement.
			if txn.approximateInMemInsertSize >= txn.engine.config.extraWorkspaceThreshold {
				stmtStart := 0
				if txn.statementID > 0 {
					stmtStart = txn.offsets[txn.statementID-1]
				}
				logutil.Info(
					"WORKSPACE-FORCE-DUMP",
					zap.Uint64("approximateInMemInsertSize", txn.approximateInMemInsertSize),
					zap.Uint64("extraWorkspaceThreshold", txn.engine.config.extraWorkspaceThreshold),
					zap.Int("stmtStart", stmtStart),
					zap.String("txn", txn.op.Txn().DebugString()),
				)
				offset = stmtStart
				size = txn.scanInMemWriteSize(stmtStart, INSERT)
				forceDump = true
			} else {
				return nil
			}
		}

		if !forceDump && size < txn.engine.config.extraWorkspaceThreshold {
			// try to increase the write threshold from quota, if failed, then dump all
			// acquire 5M more than we need
			quota := size - txn.writeWorkspaceThreshold + txn.engine.config.writeWorkspaceThreshold
			remaining, acquired := txn.engine.AcquireQuota(int64(quota))
			if acquired {
				logutil.Info(
					"WORKSPACE-QUOTA-ACQUIRE",
					zap.Uint64("quota", quota),
					zap.Uint64("remaining", uint64(remaining)),
					zap.String("txn", txn.op.Txn().DebugString()),
				)
				txn.writeWorkspaceThreshold += quota
				txn.extraWriteWorkspaceThreshold += quota
				return nil
			}
		}
	}
	if offset < txn.adjustWriteOffset {
		txn.adjustWriteOffset = offset
	}
	txn.hasS3Op.Store(true)

	var (
		err error
		fs  fileservice.FileService
	)

	if fs, err = colexec.GetSharedFSFromProc(txn.proc); err != nil {
		return err
	}

	if err := txn.dumpInsertBatchLocked(ctx, fs, offset, &pkCount, dumpAll); err != nil {
		return err
	}
	// release the extra quota
	if txn.extraWriteWorkspaceThreshold > 0 {
		remaining := txn.engine.ReleaseQuota(int64(txn.extraWriteWorkspaceThreshold))
		logutil.Info(
			"WORKSPACE-QUOTA-RELEASE",
			zap.Uint64("quota", txn.extraWriteWorkspaceThreshold),
			zap.Uint64("remaining", remaining),
			zap.String("txn", txn.op.Txn().DebugString()),
		)
		txn.extraWriteWorkspaceThreshold = 0
		txn.writeWorkspaceThreshold = txn.engine.config.writeWorkspaceThreshold
	}

	if dumpAll {
		if forceFlush || txn.approximateInMemDeleteCnt >= txn.engine.config.insertEntryMaxCount ||
			(txn.approximateInMemDeleteCnt > 0 && txn.scanInMemWriteSize(0, DELETE) >= txn.commitWorkspaceThreshold) {
			// The delete dump appends its new file entries at the tail and
			// retires their raw sources. For a clone transaction remember
			// already materialized deletes so that only newly appended
			// tombstones participate in the terminal spill ordering.
			var oldDeletes map[*batch.Batch]struct{}
			if txn.isCloneTxn.Load() {
				oldDeletes = make(map[*batch.Batch]struct{})
				for _, e := range txn.writes {
					if e.typ == DELETE && e.fileName != "" {
						oldDeletes[e.bat] = struct{}{}
					}
				}
			}
			if err := txn.dumpDeleteBatchLocked(ctx, fs, offset); err != nil {
				return err
			}
			// Do not apply single-statement ordering to all of a clone's
			// earlier catalog and schema changes just because one table
			// spilled. Restore only the new tombstones' DML dependencies.
			if oldDeletes != nil {
				txn.orderCloneCommitSpilledDeletesLocked(oldDeletes)
			} else if err := txn.adjustUpdateOrderLocked(0); err != nil {
				return err
			}
		}
		txn.pkCount -= pkCount
		// modifies txn.writes.
		writes := txn.writes[:0]
		for i, write := range txn.writes {
			if write.bat != nil {
				writes = append(writes, txn.writes[i])
			}
		}
		txn.writes = writes
	} else {
		txn.pkCount -= pkCount
	}
	txn.assertWorkspaceAccountingLocked()
	return nil
}

func (txn *Transaction) dumpInsertBatchLocked(
	ctx context.Context,
	fs fileservice.FileService,
	offset int,
	pkCount *int,
	parallel bool,
) (err error) {

	// Check if force flush is enabled
	forceFlush := objectio.CNWorkspaceForceFlushInjected()

	tbSize := make(map[uint64]int)
	tbCount := make(map[uint64]int)
	skipTable := make(map[uint64]bool)

	for i := offset; i < len(txn.writes); i++ {
		if txn.batchPinned(txn.writes[i].bat) {
			continue
		}
		if txn.writes[i].isCatalog() {
			continue
		}
		if txn.writes[i].bat == nil || txn.writes[i].bat.RowCount() == 0 {
			continue
		}
		if txn.writes[i].typ == INSERT && txn.writes[i].fileName == "" {
			tbSize[txn.writes[i].tableId] += txn.writes[i].bat.Size()
			tbCount[txn.writes[i].tableId] += txn.writes[i].bat.RowCount()
		}
	}

	keys := make([]uint64, 0, len(tbSize))
	for k := range tbSize {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b uint64) int {
		return cmp.Compare(tbSize[a], tbSize[b])
	})

	// Skip the skipTable logic if force flush is enabled
	if !forceFlush {
		sum := 0
		for _, k := range keys {
			if tbCount[k] >= txn.engine.config.insertEntryMaxCount {
				continue
			}
			if uint64(sum+tbSize[k]) >= txn.commitWorkspaceThreshold {
				break
			}
			sum += tbSize[k]
			skipTable[k] = true
		}
	}

	// Resolve every table that will be flushed BEFORE mutating txn.writes:
	// getTable must never run while this goroutine holds the lock. See
	// resolveDumpTablesLocked for the window contract.
	tables, ok, err := txn.resolveDumpTablesLocked(ctx, offset, skipTable, INSERT)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	lastWriteIndex := offset
	writes := txn.writes
	mp := make(map[workspaceTableKey][]*batch.Batch)
	for i := offset; i < len(txn.writes); i++ {
		if skipTable[txn.writes[i].tableId] {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
			continue
		}
		if txn.writes[i].isCatalog() {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
			continue
		}
		if txn.writes[i].bat == nil || txn.writes[i].bat.RowCount() == 0 {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
			continue
		}

		if txn.batchPinned(txn.writes[i].bat) {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
			continue
		}

		keepElement := true
		if txn.writes[i].typ == INSERT && txn.writes[i].fileName == "" {
			tbKey := workspaceTableKey{
				tableKey: tableKey{
					accountId:  txn.writes[i].accountId,
					databaseId: txn.writes[i].databaseId,
					dbName:     txn.writes[i].databaseName,
					name:       txn.writes[i].tableName,
				},
				autoIncrEpoch:      txn.writes[i].autoIncrEpoch,
				autoIncrEpochKnown: txn.writes[i].autoIncrEpochKnown,
			}
			// Tables not resolved in the pre-resolution pass were appended
			// to the workspace while the lock was released; keep them in
			// memory for the next dump instead of calling getTable with
			// the lock held.
			if _, ok := tables[tbKey.tableKey]; ok {
				bat := txn.writes[i].bat
				*pkCount += bat.RowCount()
				txn.unaccountWorkspaceEntryLocked(&txn.writes[i])
				// Rows deleted from this raw batch must not be resurrected in
				// the object. The physical object does not store workspace
				// rowids, so filter only the columns that will be written.
				deleted := txn.batchSelectList[bat]
				delete(txn.batchSelectList, bat)
				if len(deleted) != bat.RowCount() {
					newBatch := batch.NewWithSize(0)
					newBatch.SetAttributes(bat.Attrs[1:])
					newBatch.Vecs = bat.Vecs[1:]
					newBatch.SetRowCount(bat.RowCount())
					if len(deleted) != 0 {
						newBatch.Shrink(deleted, true)
					}
					mp[tbKey] = append(mp[tbKey], newBatch)
				}
				defer bat.Clean(txn.proc.GetMPool())

				keepElement = false
			}
		}

		if keepElement {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
		}
	}

	txn.writes = writes[:lastWriteIndex]

	return txn.spillWorkspaceBatchesLocked(ctx, fs, INSERT, mp, tables, parallel)
}

func (txn *Transaction) dumpDeleteBatchLocked(
	ctx context.Context,
	fs fileservice.FileService,
	offset int,
) error {

	// See the comment in dumpInsertBatchLocked: tables must be resolved
	// while txn.writes is still consistent, with the lock released.
	skipTable := txn.retainSmallDeleteTablesLocked(offset)
	tables, ok, err := txn.resolveDumpTablesLocked(ctx, offset, skipTable, DELETE)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	lastWriteIndex := offset
	writes := txn.writes
	mp := make(map[workspaceTableKey][]*batch.Batch)
	for i := offset; i < len(txn.writes); i++ {
		if skipTable[txn.writes[i].tableId] {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
			continue
		}
		if txn.writes[i].isCatalog() {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
			continue
		}
		if txn.writes[i].bat == nil || txn.writes[i].bat.RowCount() == 0 {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
			continue
		}

		if txn.batchPinned(txn.writes[i].bat) {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
			continue
		}

		keepElement := true
		if txn.writes[i].typ == DELETE && txn.writes[i].fileName == "" {
			tbKey := workspaceTableKey{
				tableKey: tableKey{
					accountId:  txn.writes[i].accountId,
					databaseId: txn.writes[i].databaseId,
					dbName:     txn.writes[i].databaseName,
					name:       txn.writes[i].tableName,
				},
				autoIncrEpoch:      txn.writes[i].autoIncrEpoch,
				autoIncrEpochKnown: txn.writes[i].autoIncrEpochKnown,
			}
			// Tables not resolved in the pre-resolution pass were appended
			// to the workspace while the lock was released; keep them in
			// memory for the next dump instead of calling getTable with
			// the lock held.
			if _, ok := tables[tbKey.tableKey]; ok {
				bat := txn.writes[i].bat
				txn.unaccountWorkspaceEntryLocked(&txn.writes[i])

				newBat := batch.NewWithSize(len(bat.Vecs))
				newBat.SetAttributes(bat.Attrs)
				newBat.Vecs = bat.Vecs
				newBat.SetRowCount(bat.Vecs[0].Length())

				mp[tbKey] = append(mp[tbKey], newBat)
				defer bat.Clean(txn.proc.GetMPool())

				keepElement = false
			}
		}

		if keepElement {
			writes[lastWriteIndex] = writes[i]
			lastWriteIndex++
		}
	}

	txn.writes = writes[:lastWriteIndex]

	return txn.spillWorkspaceBatchesLocked(ctx, fs, DELETE, mp, tables, true)
}

// resolveDumpTablesLocked resolves the engine.Relation of every table whose
// workspace entries (of the given type, not yet flushed to a file) a dump is
// about to flush. It must run BEFORE the dump mutates txn.writes: getTable
// may run internal SQL (Engine.Database -> execReadSql -> NewCompile) whose
// read pipeline locks the workspace, so the lock is released around the
// getTable calls, and that is only safe while the workspace is still
// consistent. The lock is re-acquired before returning, also on error.
//
// While the lock is released other goroutines may mutate the workspace. The
// caller must therefore treat the resolved map as the complete allowlist of
// what this dump may flush (entries of unresolved tables stay raw), and must
// give up when ok is false: a rollback truncated txn.writes below the dump
// offset during the window, so there is nothing left this dump round may
// safely touch.
func (txn *Transaction) resolveDumpTablesLocked(
	ctx context.Context,
	offset int,
	skipTable map[uint64]bool,
	typ int,
) (tables map[tableKey]engine.Relation, ok bool, err error) {
	var keys []tableKey
	seen := make(map[tableKey]bool)
	for i := offset; i < len(txn.writes); i++ {
		e := &txn.writes[i]
		if skipTable != nil && skipTable[e.tableId] {
			continue
		}
		if e.isCatalog() {
			continue
		}
		if e.bat == nil || e.bat.RowCount() == 0 {
			continue
		}
		if e.typ != typ || e.fileName != "" {
			continue
		}
		k := tableKey{
			accountId:  e.accountId,
			databaseId: e.databaseId,
			dbName:     e.databaseName,
			name:       e.tableName,
		}
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}

	tables = make(map[tableKey]engine.Relation, len(keys))
	if len(keys) == 0 {
		return tables, true, nil
	}

	txn.Unlock()
	for _, k := range keys {
		tbl, terr := txn.getTable(ctx, k.accountId, k.dbName, k.name)
		if terr != nil {
			txn.Lock()
			return nil, false, terr
		}
		tables[k] = tbl
	}
	// Test-only orchestration: park here (lock released) so a test can mutate
	// the workspace while the resolution window is open.
	objectio.CNDumpResolveWindowWait()
	txn.Lock()

	if offset > len(txn.writes) {
		// the workspace was truncated below the dump offset while the lock
		// was released (statement rollback): nothing to dump this round
		return nil, false, nil
	}
	return tables, true, nil
}

func (txn *Transaction) getTable(
	ctx context.Context,
	id uint32,
	dbName string,
	tbName string,
) (engine.Relation, error) {
	if txn.engine == nil {
		return nil, moerr.NewInternalErrorNoCtx("disttae txn engine is nil")
	}
	if ctx == nil {
		return nil, moerr.NewInvalidInputNoCtx("disttae table lookup context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if injected, rogueUpdate, errorOut := objectio.CNReenterSnapshotOffsetOnGetTableInjected(); injected {
		// Test-only fault: deterministically simulate the internal-SQL leg
		// of the issue #25557 deadlock (getTable -> Engine.Database ->
		// loadDatabaseFromStorage -> execReadSql -> NewCompile) without
		// requiring a catalog cache miss. The internal SQL's compile captures
		// the workspace write offset — WriteOffset takes txn.Lock, so this
		// self-deadlocks (and the test times out) whenever getTable is
		// reached with the lock held.
		_ = txn.WriteOffset()
		if rogueUpdate {
			// simulate a rogue statement-boundary advance that internal SQL
			// must never perform; kept to pin down the damage it would cause
			txn.UpdateSnapshotWriteOffset()
		}
		if errorOut {
			return nil, moerr.NewInternalErrorNoCtx(
				"fault injection: reenter snapshot write offset on getTable")
		}
	}

	var txnOp client.TxnOperator
	if txn.op != nil {
		txnOp = txn.op
	} else if txn.proc != nil {
		txnOp = txn.proc.GetTxnOperator()
	}
	if txnOp == nil {
		return nil, moerr.NewInternalErrorNoCtx("disttae txn operator is nil")
	}

	ctx = defines.AttachAccountId(ctx, id)

	database, err := txn.engine.Database(ctx, dbName, txnOp)
	if err != nil {
		return nil, err
	}
	tbl, err := database.Relation(ctx, tbName, nil)
	if err != nil {
		return nil, err
	}
	return tbl, nil
}

func (txn *Transaction) resolvePKCheckPosForWrite(
	ctx context.Context,
	typ int,
	accountId uint32,
	databaseName, tableName string,
	tableId uint64,
	bat *batch.Batch,
) (int, bool, error) {
	if bat == nil || bat.RowCount() == 0 {
		return -1, true, nil
	}

	if typ != INSERT && typ != DELETE {
		return -1, true, nil
	}

	if tableId == catalog.MO_TABLES_ID ||
		tableId == catalog.MO_COLUMNS_ID ||
		tableId == catalog.MO_DATABASE_ID {
		return -1, true, nil
	}
	if txn.engine == nil {
		return -1, false, nil
	}

	tbl, err := txn.getTable(ctx, accountId, databaseName, tableName)
	if err != nil {
		return -1, false, err
	}
	tableDef := tbl.GetTableDef(defines.AttachAccountId(ctx, accountId))
	if tableDef == nil || tableDef.Pkey == nil {
		return -1, true, nil
	}

	pkName := tableDef.Pkey.PkeyColName
	if pkName == "" ||
		pkName == catalog.FakePrimaryKeyColName ||
		pkName == catalog.CPrimaryKeyColName {
		return -1, true, nil
	}

	if typ == DELETE {
		if len(bat.Vecs) < 2 {
			logutil.Warnf("delete has no pk vector, database:%s, table:%s", databaseName, tableName)
			return -1, false, nil
		}
		return 1, true, nil
	}

	for i, attr := range bat.Attrs {
		if attr == pkName {
			return i, true, nil
		}
	}
	for i, attr := range bat.Attrs {
		if sqlcompat.EqualFold(attr, pkName) {
			return i, true, nil
		}
	}

	logutil.Warnf("pk column %s not found in write attrs, database:%s, table:%s, attrs:%v",
		pkName, databaseName, tableName, bat.Attrs)
	return -1, false, nil
}

// vec contains block infos.
func (txn *Transaction) registerCNObjects(
	objId types.Objectid,
	accountId uint32,
	tableId uint64,
	objBat *batch.Batch,
	dbName string,
	tbName string,
	autoIncrEpoch uint32,
	autoIncrEpochKnown bool,
) {
	objects := txn.cnObjsSummary[tableId]
	if objects == nil {
		objects = make(map[types.Objectid]Summary)
		txn.cnObjsSummary[tableId] = objects
	}
	objects[objId] = Summary{
		objBat:             objBat,
		accountId:          accountId,
		dbName:             dbName,
		tbName:             tbName,
		autoIncrEpoch:      autoIncrEpoch,
		autoIncrEpochKnown: autoIncrEpochKnown,
	}
}

func (txn *Transaction) WriteFileLocked(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	inputBat *batch.Batch,
	tnStore DNStore,
) (err error) {
	return txn.writeFileLockedWithAutoIncrEpochKnown(typ, accountId, databaseId, tableId,
		databaseName, tableName, fileName, inputBat, tnStore, 0, false)
}

func (txn *Transaction) writeFileLockedWithAutoIncrEpoch(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	inputBat *batch.Batch,
	tnStore DNStore,
	autoIncrEpoch uint32,
) (err error) {
	return txn.writeFileLockedWithAutoIncrEpochKnown(typ, accountId, databaseId, tableId,
		databaseName, tableName, fileName, inputBat, tnStore, autoIncrEpoch, true)
}

func (txn *Transaction) writeFileLockedWithAutoIncrEpochKnown(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	inputBat *batch.Batch,
	tnStore DNStore,
	autoIncrEpoch uint32,
	autoIncrEpochKnown bool,
) (err error) {
	if err := txn.requireAutoIncrEpochFenceCommit(autoIncrEpoch, autoIncrEpochKnown); err != nil {
		return err
	}

	txn.hasS3Op.Store(true)

	var (
		copied *batch.Batch
	)

	if copied, err = inputBat.Dup(txn.proc.Mp()); err != nil {
		return err
	}

	if typ == INSERT {
		server := colexec.MustGetServer(txn.engine.service)
		col, area := vector.MustVarlenaRawData(copied.Vecs[1])
		for i := range col {
			stats := objectio.ObjectStats(col[i].GetByteSlice(area))
			oid := stats.ObjectName().ObjectId()
			sid := oid.Segment()

			server.PutCnSegment(txn.op.Txn().ID, tableId, sid, colexec.TxnWorkspaceUnCommitType)
			txn.registerCNObjects(*oid, accountId, tableId, copied, databaseName, tableName, autoIncrEpoch, autoIncrEpochKnown)
		}
	}

	txn.readOnly.Store(false)

	entry := Entry{
		typ:          typ,
		accountId:    accountId,
		tableId:      tableId,
		databaseId:   databaseId,
		tableName:    tableName,
		databaseName: databaseName,
		fileName:     fileName,
		cloneSourceObjects: txn.isCloneTxn.Load() && typ == INSERT &&
			(txn.engine.cloneTxnCache.IsSharedFile(txn.op.Txn().ID, fileName) ||
				txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txn.op.Txn().ID, fileName)),
		bat:                copied,
		tnStore:            tnStore,
		pkCheckPos:         -1,
		pkCheckReady:       true,
		autoIncrEpoch:      autoIncrEpoch,
		autoIncrEpochKnown: autoIncrEpochKnown,
	}

	txn.appendWorkspaceEntryLocked(entry)

	return nil
}

func (txn *Transaction) requireAutoIncrEpochFenceCommit(autoIncrEpoch uint32, autoIncrEpochKnown bool) error {
	if !autoIncrEpochKnown || autoIncrEpoch == 0 {
		return nil
	}
	if client.RequireAutoIncrEpochFenceCommit(txn.op) {
		return nil
	}
	return moerr.NewNotSupported(txn.proc.Ctx, "transaction operator cannot enforce AUTO_INCREMENT epochs")
}

// WriteFileLockedSkipTransfer is similar to WriteFileLocked but marks the entry
// to skip transfer processing. Used by CCPR for cross-cluster tombstones.
func (txn *Transaction) WriteFileLockedSkipTransfer(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	inputBat *batch.Batch,
	tnStore DNStore,
) (err error) {
	return txn.writeFileLockedSkipTransferWithAutoIncrEpochKnown(typ, accountId, databaseId, tableId,
		databaseName, tableName, fileName, inputBat, tnStore, 0, false)
}

func (txn *Transaction) writeFileLockedSkipTransferWithAutoIncrEpoch(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	inputBat *batch.Batch,
	tnStore DNStore,
	autoIncrEpoch uint32,
) (err error) {
	return txn.writeFileLockedSkipTransferWithAutoIncrEpochKnown(typ, accountId, databaseId, tableId,
		databaseName, tableName, fileName, inputBat, tnStore, autoIncrEpoch, true)
}

func (txn *Transaction) writeFileLockedSkipTransferWithAutoIncrEpochKnown(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	inputBat *batch.Batch,
	tnStore DNStore,
	autoIncrEpoch uint32,
	autoIncrEpochKnown bool,
) (err error) {
	if err := txn.requireAutoIncrEpochFenceCommit(autoIncrEpoch, autoIncrEpochKnown); err != nil {
		return err
	}

	txn.hasS3Op.Store(true)

	var (
		copied *batch.Batch
	)

	if copied, err = inputBat.Dup(txn.proc.Mp()); err != nil {
		return err
	}

	if typ == INSERT {
		server := colexec.MustGetServer(txn.engine.service)
		col, area := vector.MustVarlenaRawData(copied.Vecs[1])
		for i := range col {
			stats := objectio.ObjectStats(col[i].GetByteSlice(area))
			oid := stats.ObjectName().ObjectId()
			sid := oid.Segment()

			server.PutCnSegment(txn.op.Txn().ID, tableId, sid, colexec.TxnWorkspaceUnCommitType)
			txn.registerCNObjects(*oid, accountId, tableId, copied, databaseName, tableName, autoIncrEpoch, autoIncrEpochKnown)
		}
	}

	txn.readOnly.Store(false)

	entry := Entry{
		typ:                typ,
		accountId:          accountId,
		tableId:            tableId,
		databaseId:         databaseId,
		tableName:          tableName,
		databaseName:       databaseName,
		fileName:           fileName,
		bat:                copied,
		tnStore:            tnStore,
		skipTransfer:       true,
		autoIncrEpoch:      autoIncrEpoch,
		autoIncrEpochKnown: autoIncrEpochKnown,
	}

	txn.appendWorkspaceEntryLocked(entry)

	return nil
}

// WriteFile used to add a s3 file information to the transaction buffer
// insert/delete/update all use this api
func (txn *Transaction) WriteFile(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	bat *batch.Batch,
	tnStore DNStore,
) error {
	return txn.writeFileWithAutoIncrEpochKnown(typ, accountId, databaseId, tableId,
		databaseName, tableName, fileName, bat, tnStore, 0, false)
}

func (txn *Transaction) writeFileWithAutoIncrEpoch(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	bat *batch.Batch,
	tnStore DNStore,
	autoIncrEpoch uint32,
) error {
	return txn.writeFileWithAutoIncrEpochKnown(typ, accountId, databaseId, tableId,
		databaseName, tableName, fileName, bat, tnStore, autoIncrEpoch, true)
}

func (txn *Transaction) writeFileWithAutoIncrEpochKnown(
	typ int,
	accountId uint32,
	databaseId,
	tableId uint64,
	databaseName,
	tableName string,
	fileName string,
	bat *batch.Batch,
	tnStore DNStore,
	autoIncrEpoch uint32,
	autoIncrEpochKnown bool,
) error {

	txn.Lock()
	defer txn.Unlock()

	return txn.writeFileLockedWithAutoIncrEpochKnown(
		typ,
		accountId,
		databaseId,
		tableId,
		databaseName,
		tableName,
		fileName,
		bat,
		tnStore,
		autoIncrEpoch,
		autoIncrEpochKnown,
	)
}

func (txn *Transaction) deleteBatch(
	bat *batch.Batch,
	databaseId, tableId uint64,
) *batch.Batch {
	txn.Lock()
	defer txn.Unlock()
	return txn.deleteBatchLocked(bat, databaseId, tableId)
}

// deleteBatchLocked is also the user-table delete publication boundary. Catalog
// callers retain their existing metadata-specific entry construction.
func (txn *Transaction) deleteBatchLocked(
	bat *batch.Batch,
	databaseId, tableId uint64,
) *batch.Batch {
	partition := txn.partitionDeletesLocked(bat, databaseId, tableId)
	defer vector.PutSels(partition.remaining)
	txn.publishDeletePartitionLocked(tableId, partition)
	bat.Shrink(partition.remaining, false)
	return bat
}

type workspaceDeleteSelection struct {
	batch   *batch.Batch
	offsets []int64
}

type workspaceDeletePartition struct {
	selections []workspaceDeleteSelection
	cnDeletes  map[types.Blockid][]int64
	remaining  []int64
}

// Partitioning is read-only under txn.Lock. The caller completes fallible
// residual copying/sorting before atomically publishing this partition.
func (txn *Transaction) partitionDeletesLocked(bat *batch.Batch, databaseId, tableId uint64) workspaceDeletePartition {
	start := time.Now()
	seq := txn.op.NextSequence()
	trace.GetService(txn.proc.GetService()).AddTxnDurationAction(
		txn.op,
		client.WorkspaceWriteEvent,
		seq,
		tableId,
		0,
		nil)
	defer func() {
		trace.GetService(txn.proc.GetService()).AddTxnDurationAction(
			txn.op,
			client.WorkspaceWriteEvent,
			seq,
			tableId,
			time.Since(start),
			nil)
	}()

	trace.GetService(txn.proc.GetService()).TxnWrite(txn.op, tableId, typesNames[DELETE], bat)

	var (
		mp          = make(map[types.Rowid]uint8)
		deleteBlkId = make(map[types.Blockid]bool)
		rowids      = vector.MustFixedColWithTypeCheck[types.Rowid](bat.GetVector(0))
		min1        = uint32(math.MaxUint32)
		max1        = uint32(0)
	)
	partition := workspaceDeletePartition{remaining: vector.GetSels()}
	server := colexec.MustGetServer(txn.engine.service)

	for _, rowid := range rowids {

		blkid := rowid.CloneBlockID()
		deleteBlkId[blkid] = true
		mp[rowid] = 0
		rowOffset := rowid.GetRowOffset()

		if server.GetCnSegmentType(rowid.BorrowSegmentID(), tableId, txn.op.Txn().ID) == colexec.TxnWorkspaceUnCommitType {
			if partition.cnDeletes == nil {
				partition.cnDeletes = make(map[types.Blockid][]int64)
			}
			partition.cnDeletes[blkid] = append(partition.cnDeletes[blkid], int64(rowOffset))
			mp[rowid] = 1
			continue
		}

		if rowOffset < (min1) {
			min1 = rowOffset
		}

		if rowOffset > max1 {
			max1 = rowOffset
		}
		// update workspace
	}
	partition.selections = txn.collectTableDeletesLocked(databaseId, tableId, deleteBlkId, min1, max1, mp)
	for k, rowid := range rowids {
		if mp[rowid] == 0 {
			partition.remaining = append(partition.remaining, int64(k))
		}
	}
	return partition
}

func (txn *Transaction) publishDeletePartitionLocked(tableID uint64, partition workspaceDeletePartition) {
	for _, selection := range partition.selections {
		txn.addBatchSelectionsLocked(selection.batch, selection.offsets)
	}
	for bid, offsets := range partition.cnDeletes {
		txn.deletedBlocks.addDeletedBlocks(tableID, &bid, offsets)
	}
}

func (txn *Transaction) addBatchSelectionsLocked(bat *batch.Batch, sels []int64) {
	selections := append(txn.batchSelectList[bat], sels...)
	slices.Sort(selections)
	txn.batchSelectList[bat] = slices.Compact(selections)
}

func (txn *Transaction) selectAllBatchRowsLocked(bat *batch.Batch) {
	selections := txn.batchSelectList[bat][:0]
	for i := range bat.RowCount() {
		selections = append(selections, int64(i))
	}
	txn.batchSelectList[bat] = selections
}

// Delete rows belongs to uncommitted raw data batch in txn's workspace.
func (txn *Transaction) collectTableDeletesLocked(
	databaseId uint64,
	tableId uint64,
	deleteBlkId map[types.Blockid]bool,
	min, max uint32,
	mp map[types.Rowid]uint8,
) (selections []workspaceDeleteSelection) {
	// txn worksapce will have four batch type:
	// 1.RawBatch 2.DN Block RowId(mixed rowid from different block)
	// 3.CN block Meta batch(record block meta generated by cn insert write s3)
	// 4.DN delete Block Meta batch(record block meta generated by cn delete write s3)
	for _, entry := range txn.writes {
		if entry.tableId != tableId || entry.databaseId != databaseId {
			continue
		}
		if entry.typ == ALTER || entry.typ == DELETE {
			continue
		}
		// nil batch will generated by comapction or dumpBatch
		if entry.bat == nil || entry.bat.RowCount() == 0 {
			continue
		}

		// skip BlockMeta
		if entry.bat.Attrs[0] == catalog.BlockMeta_BlockInfo {
			continue
		}

		var sels []int64
		rowids := vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.GetVector(0))
		if len(rowids) == 0 {
			continue
		}

		// Now, e.bat is uncommitted raw data batch which belongs to only one block allocated by CN.
		// so if e.bat is not to be deleted,skip it.
		if !deleteBlkId[rowids[0].CloneBlockID()] {
			continue
		}
		min2 := rowids[0].GetRowOffset()
		max2 := rowids[len(rowids)-1].GetRowOffset()
		if min > max2 || max < min2 {
			continue
		}
		for k, v := range rowids {
			if _, ok := mp[v]; ok {
				// if the v will be deleted, then add its index into the sels.
				sels = append(sels, int64(k))
				mp[v]++
			}
		}
		if len(sels) > 0 {
			selections = append(selections, workspaceDeleteSelection{batch: entry.bat, offsets: sels})
		}
	}
	return selections
}

func (txn *Transaction) allocateID(ctx context.Context) (uint64, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, time.Minute, moerr.CauseAllocateID)
	defer cancel()
	id, err := txn.idGen.AllocateID(ctx)
	return id, moerr.AttachCause(ctx, err)
}

// one call to generate a batch of rowIds.
// in these rowIds, every objectio.BlockMaxRows rowIds share one blockId
// and the row offsets always start from 0.
// the users need to free the returned vector by themselves.
func (txn *Transaction) batchAllocNewRowIds(count int) (*vector.Vector, error) {

	var (
		ptr = 0
		ret *vector.Vector
	)

	for ptr < count {
		if err := txn.currentRowId.IncrBlk(); err != nil {
			return nil, err
		}

		ll := options.DefaultBlockMaxRows
		if ptr+ll > count {
			ll = count - ptr
		}

		if vec, err := objectio.ConstructRowidColumn(
			txn.currentRowId.BorrowBlockID(),
			0,
			uint32(ll),
			txn.proc.Mp()); err != nil {
			return nil, err
		} else if ret == nil {
			ret = vec
		} else {
			if err = ret.UnionBatch(
				vec,
				0,
				vec.Length(),
				nil,
				txn.proc.Mp()); err != nil {
				vec.Free(txn.proc.Mp())
				return nil, err
			}
			vec.Free(txn.proc.Mp())
		}

		ptr += ll
	}

	return ret, nil
}

func (txn *Transaction) mergeTxnWorkspaceLocked(ctx context.Context) error {
	if txn.compactionErr != nil {
		return txn.compactionErr
	}
	clear(txn.restoreTxnTableFunc)
	txn.restoreTxnTableFunc = txn.restoreTxnTableFunc[:0]

	if len(txn.batchSelectList) > 0 {
		// Shrinking earlier batches destroys the before-image needed by a savepoint.
		for i := range txn.savepoints {
			txn.savepoints[i].invalid = true
		}
		for i := range txn.writes {
			if sels, ok := txn.batchSelectList[txn.writes[i].bat]; ok {
				txn.shrinkWorkspaceEntryBatchLocked(i, sels)
			}
		}
	}

	if len(txn.tablesInVain) > 0 {
		ignoreTablesInVain := func(entry Entry) bool {
			_, ok := txn.tablesInVain[entry.tableId]
			return ok
		}
		for i, e := range txn.writes {
			if _, ok := txn.tablesInVain[e.tableId]; e.bat != nil && ok {
				// if the entry contains objects, need to clean it from the disk.
				// Skip GC for CCPR transactions - CCPRTxnCache handles GC to avoid deleting shared objects
				if len(e.fileName) != 0 && !txn.isCCPRTxn {
					txn.unprotectUnreferencedTxnLocalSharedFilesLocked(
						collectObjectStatsFromEntry(e),
						ignoreTablesInVain,
					)
					_ = txn.GCObjsByIdxRange(i, i)
				}
				txn.releaseWorkspaceEntryBatchLocked(i)
			}
		}
		txn.assertWorkspaceAccountingLocked()
	}

	if err := txn.compactDeletionOnObjsLocked(ctx); err != nil {
		return err
	}

	inserts := objectio.GetReusableBitmap()
	deletes := objectio.GetReusableBitmap()

	defer func() {
		inserts.Release()
		deletes.Release()
	}()

	for i, e := range txn.writes {
		if e.bat == nil || txn.batchPinned(e.bat) || e.bat.IsEmpty() ||
			e.bat.Attrs[0] == catalog.BlockMeta_BlockInfo || // inserts object
			e.bat.Attrs[0] == catalog.ObjectMeta_ObjectStats { // deletes object
			continue
		}

		if e.databaseId == catalog.MO_CATALOG_ID {
			continue
		}

		if e.bat.RowCount() >= objectio.BlockMaxRows/2 {
			continue
		}

		if e.typ == INSERT {
			inserts.Add(uint64(i))
		} else if e.typ == DELETE {
			deletes.Add(uint64(i))
		}
	}

	foo := func(idxes []int64) (err error) {
		next := make([]int, len(idxes))
		type physicalTable struct{ database, table uint64 }
		last := make(map[physicalTable]int)
		for i := len(idxes) - 1; i >= 0; i-- {
			entry := txn.writes[idxes[i]]
			key := physicalTable{entry.databaseId, entry.tableId}
			next[i] = -1
			if following, exists := last[key]; exists {
				next[i] = following
			}
			last[key] = i
		}
		for i := 0; i < len(idxes); i++ {
			a := &txn.writes[idxes[i]]
			if a.bat == nil || a.bat.RowCount() == objectio.BlockMaxRows {
				continue
			}

			merged := false
			for j := next[i]; j >= 0; j = next[j] {
				b := &txn.writes[idxes[j]]
				if b.bat != nil && a.tableId == b.tableId && a.databaseId == b.databaseId &&
					a.bat.RowCount()+b.bat.RowCount() <= objectio.BlockMaxRows {
					merged = true
					if err = txn.mergeWorkspaceEntryBatchesLocked(ctx, idxes[i], idxes[j]); err != nil {
						return err
					}
				}

				if a.bat.RowCount() == objectio.BlockMaxRows {
					break
				}
			}

			if merged && a.typ == INSERT {
				// rewrite rowIds.
				// all the rowIds in the batch share one blkId.
				rowIdVector, err := txn.batchAllocNewRowIds(a.bat.RowCount())
				if err != nil {
					if rowIdVector != nil {
						rowIdVector.Free(txn.proc.Mp())
					}
					return err
				}

				rowIds := vector.MustFixedColNoTypeCheck[types.Rowid](rowIdVector)
				for x := range a.bat.RowCount() {
					if err = vector.SetFixedAtWithTypeCheck[objectio.Rowid](a.bat.Vecs[0], x, rowIds[x]); err != nil {
						rowIdVector.Free(txn.proc.GetMPool())
						return err
					}
				}

				rowIdVector.Free(txn.proc.GetMPool())
			}
		}

		return nil
	}

	// this threshold may have a bad effect on the performance
	// Keep statement offsets stable while a rollback target is live.
	if len(txn.savepoints) == 0 && inserts.Count()+deletes.Count() >= 30 {
		arr := vector.GetSels()
		defer func() {
			vector.PutSels(arr)
		}()

		ins := inserts.ToI64Array(&arr)
		if err := foo(ins); err != nil {
			return err
		}

		del := deletes.ToI64Array(&arr)
		if err := foo(del); err != nil {
			return err
		}

		n := 0
		for i := range txn.writes {
			if txn.writes[i].bat == nil {
				continue
			}
			txn.writes[n] = txn.writes[i]
			n++
		}

		txn.writes = txn.writes[:n]

		var sortBuf []int64
		var shuffleBuf []byte
		for i := range txn.writes {
			if txn.writes[i].typ == DELETE && !txn.batchPinned(txn.writes[i].bat) && txn.writes[i].bat.RowCount() > 1 {
				if err := mergeutil.SortColumnsByIndexWithBuf(
					txn.writes[i].bat.Vecs, 0, txn.proc.Mp(), &sortBuf, &shuffleBuf); err != nil {
					return err
				}
			}
		}
	}

	txn.assertWorkspaceAccountingLocked()
	return nil
}

// resolveCompactTablesLocked resolves the engine.Relation of every table
// that object-deletion compaction will rewrite. The compaction workers must
// never call getTable themselves: they run while this goroutine holds
// txn.Lock and waits for them, and getTable may run internal SQL whose read
// pipeline locks the workspace — the worker would then wait for the lock
// owner that waits for the worker. So all tables are resolved up front, with
// the lock released around the getTable calls (same contract as
// resolveDumpTablesLocked). Because other goroutines may add deletions while
// the lock is released, the scan-resolve cycle repeats until every table
// referenced by txn.deletedBlocks is resolved.
func (txn *Transaction) resolveCompactTablesLocked(ctx context.Context) (map[tableKey]engine.Relation, error) {
	tables := make(map[tableKey]engine.Relation)
	for {
		var missing []tableKey
		seen := make(map[tableKey]bool)
		txn.deletedBlocks.iter(
			func(key deletedBlockKey, _ []int64) bool {
				summary := txn.cnObjsSummary[key.tableID][*key.blockID.Object()]
				if txn.batchPinned(summary.objBat) {
					return true
				}
				k := tableKey{
					accountId: summary.accountId,
					dbName:    summary.dbName,
					name:      summary.tbName,
				}
				if _, ok := tables[k]; !ok && !seen[k] {
					seen[k] = true
					missing = append(missing, k)
				}
				return true
			})
		if len(missing) == 0 {
			return tables, nil
		}

		txn.Unlock()
		for _, k := range missing {
			tbl, err := txn.getTable(ctx, k.accountId, k.dbName, k.name)
			if err != nil {
				txn.Lock()
				return nil, err
			}
			tables[k] = tbl
		}
		txn.Lock()
	}
}

// mergeCloneRowDeletesLocked snapshots inherited in-memory tombstones into
// objects already scheduled for rewriting. CLONE imports these as TN DELETE
// entries, not deletedBlocks: eagerly compacting them would defeat object
// sharing. A later DELETE must nevertheless apply them before assigning new
// RowIDs to the surviving rows. The caller holds txn.Lock, before workers start.
func (txn *Transaction) mergeCloneRowDeletesLocked(objects map[cnObjectKey]map[objectio.Blockid][]int64) {
	if len(objects) == 0 {
		return
	}
	for _, blocks := range objects {
		for block, offsets := range blocks {
			// These slices may alias deletedBlocks. Keep its marks unchanged
			// until all rewrites succeed, including on the error path.
			blocks[block] = slices.Clone(offsets)
		}
	}
	for _, entry := range txn.writes {
		if entry.typ != DELETE || entry.fileName != "" || entry.bat == nil || entry.bat.IsEmpty() ||
			entry.bat.Vecs[0].GetType().Oid != types.T_Rowid {
			continue
		}
		selected := txn.batchSelectList[entry.bat]
		nextSelected := 0
		for i, row := range vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.Vecs[0]) {
			if nextSelected < len(selected) && selected[nextSelected] == int64(i) {
				nextSelected++
				continue
			}
			key := cnObjectKey{tableID: entry.tableId, objectID: *row.BorrowObjectID()}
			if blocks := objects[key]; blocks != nil {
				block := *row.BorrowBlockID()
				blocks[block] = append(blocks[block], int64(row.GetRowOffset()))
			}
		}
	}
	for _, blocks := range objects {
		for block, offsets := range blocks {
			slices.Sort(offsets)
			blocks[block] = slices.Compact(offsets)
		}
	}
}

// retireCloneRowDeletesLocked consumes only deletes embodied in replacement
// objects. Stage every pinned-batch copy before changing the workspace, so a
// failed allocation leaves the old RowIDs, selections and accounting intact.
// The caller holds txn.Lock and has finished every other fallible rewrite step.
func (txn *Transaction) retireCloneRowDeletesLocked(objects map[cnObjectKey]struct{}) error {
	if len(objects) == 0 {
		return nil
	}
	type retirement struct {
		index int
		sels  []int64
		copy  *batch.Batch
	}
	retirements := make([]retirement, 0, len(objects))
	defer func() {
		for _, pending := range retirements {
			if pending.copy != nil {
				pending.copy.Clean(txn.proc.Mp())
			}
		}
	}()
	for i := range txn.writes {
		entry := &txn.writes[i]
		if entry.typ != DELETE || entry.fileName != "" || entry.bat == nil || entry.bat.IsEmpty() ||
			entry.bat.Vecs[0].GetType().Oid != types.T_Rowid {
			continue
		}
		var sels []int64
		for j, row := range vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.Vecs[0]) {
			if _, ok := objects[cnObjectKey{tableID: entry.tableId, objectID: *row.BorrowObjectID()}]; ok {
				sels = append(sels, int64(j))
			}
		}
		if len(sels) == 0 {
			continue
		}
		sels = append(sels, txn.batchSelectList[entry.bat]...)
		slices.Sort(sels)
		sels = slices.Compact(sels)
		pending := retirement{index: i, sels: sels}
		if len(sels) != entry.bat.RowCount() && txn.batchPinned(entry.bat) {
			copy, err := entry.bat.Dup(txn.proc.Mp())
			if err != nil {
				return err
			}
			pending.copy = copy
		}
		retirements = append(retirements, pending)
	}
	// No operation below can fail. Readers retain their pinned originals;
	// untouched tables and objects retain their physical RowIDs and PKs.
	for i := range retirements {
		pending := &retirements[i]
		entry := &txn.writes[pending.index]
		if len(pending.sels) == entry.bat.RowCount() {
			txn.releaseWorkspaceEntryBatchLocked(pending.index)
			continue
		}
		bat := entry.bat
		if pending.copy != nil {
			txn.releaseWorkspaceEntryBatchLocked(pending.index)
			bat = pending.copy
			pending.copy = nil
		} else {
			txn.unaccountWorkspaceEntryLocked(entry)
			delete(txn.batchSelectList, bat)
		}
		// Delete RowIDs still address physical source objects. Do not use
		// INSERT compaction's workspace-row offset renumbering here.
		bat.Shrink(pending.sels, true)
		entry.bat = bat
		txn.accountWorkspaceEntryLocked(entry)
	}
	return nil
}

// CN blocks compaction for txn
func (txn *Transaction) compactDeletionOnObjsLocked(ctx context.Context) (err error) {

	if txn.deletedBlocks.size() == 0 {
		return nil
	}

	// Legacy maintenance may have changed earlier workspace batches. After
	// a compaction failure only a whole-transaction rollback is safe.
	defer func() {
		if err != nil {
			txn.compactionErr = err
		}
	}()

	// resolve every affected table BEFORE building the compaction state and
	// spawning workers; workers must not call getTable (see
	// resolveCompactTablesLocked)
	tables, err := txn.resolveCompactTablesLocked(ctx)
	if err != nil {
		return err
	}
	if txn.deletedBlocks.size() == 0 {
		return nil
	}

	// Group deletes by logical table as well as physical object.
	objBlkDeletion := make(map[cnObjectKey]map[objectio.Blockid][]int64)
	objTables := make(map[cnObjectKey]workspaceTableKey)

	type tableBatch struct {
		tableID uint64
		batch   *batch.Batch
	}
	affectedBats := make(map[tableBatch]struct{})

	txn.deletedBlocks.iter(
		func(block deletedBlockKey, offsets []int64) bool {
			key := cnObjectKey{tableID: block.tableID, objectID: *block.blockID.Object()}
			summary := txn.cnObjsSummary[key.tableID][key.objectID]
			if txn.batchPinned(summary.objBat) {
				return true
			}

			affectedBats[tableBatch{key.tableID, summary.objBat}] = struct{}{}

			blkDel := objBlkDeletion[key]
			if blkDel == nil {
				objBlkDeletion[key] = make(map[objectio.Blockid][]int64)
				blkDel = objBlkDeletion[key]
			}

			blkDel[block.blockID] = offsets

			if _, ok := objTables[key]; !ok {
				objTables[key] = workspaceTableKey{
					tableKey: tableKey{
						accountId: summary.accountId,
						dbName:    summary.dbName,
						name:      summary.tbName,
					},
					autoIncrEpoch:      summary.autoIncrEpoch,
					autoIncrEpochKnown: summary.autoIncrEpochKnown,
				}
			}

			return true
		})

	if txn.isCloneTxn.Load() {
		txn.mergeCloneRowDeletesLocked(objBlkDeletion)
	}

	var waiter sync.WaitGroup
	var locker sync.Mutex
	var rewriteErr error

	compactFunc := func(key cnObjectKey, stats objectio.ObjectStats) (err error) {
		tbKey := objTables[key]
		rel, ok := tables[tbKey.tableKey]
		if !ok {
			return moerr.NewInternalErrorNoCtx("table not pre-resolved for object compaction")
		}

		tbl, ok := rel.(*txnTable)
		if !ok {
			tbl = rel.(*txnTableDelegate).origin
		}

		func() {
			locker.Lock()
			defer locker.Unlock()
			tbl.ensureSeqnumsAndTypesExpectRowid()
		}()

		owner := txn.engine.NewLocalInsertObjectStream()
		if owner == nil {
			return moerr.NewInternalErrorNoCtx("missing object reservation registry for compaction")
		}
		if err := owner.Begin(ctx); err != nil {
			return err
		}
		defer func() {
			if n := owner.Finish(); n != 0 && err == nil {
				err = moerr.NewInternalErrorf(ctx, "compaction left %d unpublished objects", n)
			}
		}()

		writer, bat, fileName, err := tbl.rewriteObjectByDeletion(ctx, stats, objBlkDeletion[key], owner)
		if err != nil {
			return err
		}
		defer func() {
			if closeErr := writer.Close(); closeErr != nil {
				if err == nil {
					err = closeErr
				} else {
					err = errors.Join(err, closeErr)
				}
			}
		}()
		if bat.IsEmpty() {
			return nil
		}

		locker.Lock()
		defer locker.Unlock()
		if err := txn.writeFileLockedWithAutoIncrEpochKnown(
			INSERT,
			tbl.accountId,
			tbl.db.databaseId,
			tbl.tableId,
			tbl.db.databaseName,
			tbl.tableName,
			fileName,
			bat,
			txn.tnStores[0],
			tbKey.autoIncrEpoch,
			tbKey.autoIncrEpochKnown,
		); err != nil {
			return err
		}
		// The workspace now owns the replacements, including full rollback.
		for i := range bat.Vecs[1].Length() {
			stats := objectio.ObjectStats(bat.Vecs[1].GetBytesAt(i))
			owner.Adopt(*stats.ObjectName().ObjectId())
		}
		return nil
	}

	type dirtyObject struct {
		key   cnObjectKey
		stats objectio.ObjectStats
	}
	var dirtyObjects []dirtyObject
	retiredEntries := make([]int, 0, len(affectedBats))

	ll := len(txn.writes)
	for i, entry := range txn.writes[:ll] {
		if entry.bat == nil || entry.bat.IsEmpty() {
			continue
		}

		if entry.typ != INSERT ||
			entry.bat.Attrs[0] != catalog.BlockMeta_BlockInfo {
			continue
		}

		if _, ok := affectedBats[tableBatch{entry.tableId, entry.bat}]; !ok {
			if injected, _ := objectio.LogWorkspaceInjected(
				entry.databaseName, entry.tableName); !injected {
				continue
			}
		}

		offset := 0
		col, area := vector.MustVarlenaRawData(entry.bat.Vecs[1])
		for j := range len(col) {
			stats := objectio.ObjectStats(col[j].GetByteSlice(area))

			key := cnObjectKey{tableID: entry.tableId, objectID: *stats.ObjectName().ObjectId()}
			if objBlkDeletion[key] == nil {
				// clean object, no deletion on it
				bat := colexec.AllocCNS3ResultBat(false)
				if err := bat.Vecs[0].UnionBatch(entry.bat.Vecs[0],
					int64(offset), int(stats.BlkCnt()), nil, txn.proc.Mp()); err != nil {
					bat.Clean(txn.proc.Mp())
					return err
				}
				if err := vector.AppendBytes(
					bat.Vecs[1], stats.Marshal(), false, txn.proc.Mp()); err != nil {
					bat.Clean(txn.proc.Mp())
					return err
				}

				bat.SetRowCount(bat.Vecs[0].Length())

				if err := txn.writeFileLockedWithAutoIncrEpochKnown(
					INSERT,
					entry.accountId,
					entry.databaseId,
					entry.tableId,
					entry.databaseName,
					entry.tableName,
					stats.ObjectName().String(),
					bat,
					entry.tnStore,
					entry.autoIncrEpoch,
					entry.autoIncrEpochKnown,
				); err != nil {
					bat.Clean(txn.proc.Mp())
					return err
				}

				//_ = txn.GCObjsByStats(stats)
				bat.Clean(txn.proc.Mp())

			} else {
				dirtyObjects = append(dirtyObjects, dirtyObject{key, stats})
			}

			offset += int(stats.BlkCnt())
		}

		retiredEntries = append(retiredEntries, i)
	}

	if txn.compactWorker == nil {
		txn.compactWorker, _ = ants.NewPool(min(runtime.NumCPU(), 4))
		defer func() {
			txn.compactWorker.Release()
			txn.compactWorker = nil
		}()
	}

	recordRewriteError := func(err error) {
		if err == nil {
			return
		}
		locker.Lock()
		defer locker.Unlock()
		if rewriteErr == nil {
			rewriteErr = err
		} else {
			rewriteErr = errors.Join(rewriteErr, err)
		}
	}
	retiredStats := make([]objectio.ObjectStats, 0, len(dirtyObjects))
	var retiredObjects map[cnObjectKey]struct{}
	if txn.isCloneTxn.Load() {
		retiredObjects = make(map[cnObjectKey]struct{}, len(dirtyObjects))
	}
	for _, object := range dirtyObjects {
		locker.Lock()
		failed := rewriteErr != nil
		locker.Unlock()
		if failed {
			break
		}
		retiredStats = append(retiredStats, object.stats)
		if retiredObjects != nil {
			retiredObjects[object.key] = struct{}{}
		}
		waiter.Add(1)
		if submitErr := txn.compactWorker.Submit(func() {
			defer waiter.Done()
			completed := false
			defer func() {
				if !completed {
					// The pool logs unexpected panics. Keep the originals when a worker exits without a result.
					recordRewriteError(moerr.NewInternalErrorNoCtx("object compaction worker did not complete"))
				}
			}()
			recordRewriteError(compactFunc(object.key, object.stats))
			completed = true
		}); submitErr != nil {
			waiter.Done()
			recordRewriteError(submitErr)
			break
		}
	}

	waiter.Wait()
	if rewriteErr != nil {
		return rewriteErr
	}
	if txn.isCloneTxn.Load() {
		if err := txn.retireCloneRowDeletesLocked(retiredObjects); err != nil {
			return err
		}
	}
	// The originals and the marks remain transaction-owned until every
	// replacement has been recorded, including objects shared by siblings.
	for _, i := range retiredEntries {
		txn.releaseWorkspaceEntryBatchLocked(i)
	}
	// Pinned objects keep their delete offsets until a later compaction.
	txn.deletedBlocks.Lock()
	for key, blocks := range objBlkDeletion {
		pending := txn.deletedBlocks.offsets[key.tableID]
		for bid := range blocks {
			delete(pending, bid)
		}
		if len(pending) == 0 {
			delete(txn.deletedBlocks.offsets, key.tableID)
		}
	}
	txn.deletedBlocks.Unlock()
	txn.unprotectUnreferencedTxnLocalSharedFilesLocked(retiredStats, nil)
	_ = txn.GCObjsByStats(retiredStats...)

	return nil
}

func (txn *Transaction) unprotectUnreferencedTxnLocalSharedFilesLocked(
	statsList []objectio.ObjectStats,
	ignoreEntry func(Entry) bool,
) {
	if !txn.isCloneTxn.Load() ||
		txn.op == nil ||
		txn.engine == nil ||
		txn.engine.cloneTxnCache == nil {
		return
	}

	txnID := txn.op.Txn().ID
	for i := range statsList {
		name := statsList[i].ObjectName().String()
		if txn.hasLiveObjectStatsRefLocked(name, ignoreEntry) {
			continue
		}
		txn.engine.cloneTxnCache.RemoveTxnLocalSharedFile(txnID, name)
	}
}

func (txn *Transaction) hasLiveObjectStatsRefLocked(
	name string,
	ignoreEntry func(Entry) bool,
) bool {
	for _, entry := range txn.writes {
		if ignoreEntry != nil && ignoreEntry(entry) {
			continue
		}
		if entry.bat == nil || entry.bat.IsEmpty() {
			continue
		}

		for _, stats := range collectObjectStatsFromEntry(entry) {
			if stats.ObjectName().String() == name {
				return true
			}
		}
	}

	return false
}

func collectObjectStatsFromEntry(entry Entry) []objectio.ObjectStats {
	if entry.bat == nil || entry.bat.IsEmpty() {
		return nil
	}

	statsIdx := -1
	for i, attr := range entry.bat.Attrs {
		if attr == catalog.ObjectMeta_ObjectStats {
			statsIdx = i
			break
		}
	}
	if statsIdx == -1 {
		return nil
	}

	vec := entry.bat.Vecs[statsIdx]
	statsList := make([]objectio.ObjectStats, 0, vec.Length())
	for i := range vec.Length() {
		statsList = append(statsList, objectio.ObjectStats(vec.GetBytesAt(i)))
	}
	return statsList
}

// An index DELETE already targets physical row IDs. Reopening mo_indexes by
// name after tenant catalog eviction can issue internal SQL on a transaction
// whose commit has sealed SQL admission. Only use the writing transaction's
// exact physical relation for transfer, never for a new statement lookup.
func (txn *Transaction) indexDeleteTransferTable(e Entry) *txnTable {
	if e.databaseId != catalog.MO_CATALOG_ID || e.databaseName != catalog.MO_CATALOG ||
		e.tableName != catalog.MO_INDEXES || e.tableId == 0 {
		return nil
	}
	key := genTableKey(e.accountId, e.tableName, e.databaseId, e.databaseName)
	if txn.tableOps.existAndDeleted(key) || txn.tableOps.existAndActive(key) != nil {
		return nil
	}
	v, ok := txn.tableCache.Load(key)
	if !ok {
		return nil
	}
	tbl := v.(*txnTableDelegate).origin
	if tbl.db.op != txn.op || tbl.accountId != e.accountId || tbl.tableId != e.tableId ||
		tbl.db.databaseId != e.databaseId || tbl.db.databaseName != e.databaseName || tbl.tableName != e.tableName {
		return nil
	}
	tbl.proc.Store(txn.proc)
	return tbl
}

// TODO:: refactor in next PR, to make it more efficient and include persisted deletes in S3
func (txn *Transaction) forEachTableHasDeletesLocked(
	isObject bool,
	f func(tbl *txnTable) error) error {
	tables := make(map[uint64]*txnTable)
	for i := 0; i < len(txn.writes); i++ {
		e := txn.writes[i]
		if e.typ != DELETE || e.bat == nil || e.bat.RowCount() == 0 ||
			(!isObject && e.fileName != "" || isObject && e.fileName == "") ||
			e.skipTransfer {
			continue
		}

		if _, ok := tables[e.tableId]; ok {
			continue
		}
		if tbl := txn.indexDeleteTransferTable(e); tbl != nil {
			tables[e.tableId] = tbl
			continue
		}
		ctx := context.WithValue(txn.proc.Ctx, defines.TenantIDKey{}, e.accountId)
		// Database might craft a sql on the current txn to get the table,
		// so we need to unlock the txn
		txn.Unlock()
		db, err := txn.engine.Database(ctx, e.databaseName, txn.op)
		if err != nil {
			txn.Lock()
			return err
		}
		rel, err := db.Relation(ctx, e.tableName, nil)
		if err != nil {
			txn.Lock()
			return err
		}
		txn.Lock()
		if v, ok := rel.(*txnTableDelegate); ok {
			tables[e.tableId] = v.origin
		} else {
			tables[e.tableId] = rel.(*txnTable)
		}

	}
	for _, tbl := range tables {
		if err := f(tbl); err != nil {
			return err
		}
	}
	return nil
}

// HasUncommittedTableWrites reports whether this transaction has an active
// write entry for any identified physical table. It does not expose batches
// or claim that the eventual committed row delta is nonzero.
func (txn *Transaction) HasUncommittedTableWrites(accountID uint32, databaseID uint64, tableIDs ...uint64) bool {
	if len(tableIDs) == 0 {
		return false
	}
	// The ordinary single-table path needs no map; combined relations use a
	// set so membership costs one workspace traversal, not one per member.
	var ids map[uint64]struct{}
	if len(tableIDs) > 1 {
		ids = make(map[uint64]struct{}, len(tableIDs))
		for _, id := range tableIDs {
			ids[id] = struct{}{}
		}
	}
	txn.Lock()
	defer txn.Unlock()
	for _, entry := range txn.writes {
		if entry.accountId != accountID || entry.databaseId != databaseID {
			continue
		}
		if ids == nil {
			if entry.tableId != tableIDs[0] {
				continue
			}
		} else if _, ok := ids[entry.tableId]; !ok {
			continue
		}
		if entry.fileName != "" || (entry.bat != nil && entry.bat.RowCount() > 0) || entry.typ == SOFT_DELETE_OBJECT {
			return true
		}
	}
	return false
}

func (txn *Transaction) ForEachTableWrites(databaseId uint64, tableId uint64, offset int, f func(Entry)) {
	txn.Lock()
	defer txn.Unlock()
	// defensive: an offset captured before a workspace compaction may exceed
	// the current length; never index past the end
	for i := 0; i < offset && i < len(txn.writes); i++ {
		e := txn.writes[i]
		if e.databaseId != databaseId {
			continue
		}
		if e.tableId != tableId {
			continue
		}
		f(e)
	}
}

// HasTableWrites reports whether the workspace has pending writes to a physical table.
// Spilled data and tombstone files also have workspace entries. Deletes of
// uncommitted block rows are covered by the entries that added those blocks.
func (txn *Transaction) HasTableWrites(tableID uint64) bool {
	return txn.tableMayHaveWrites(tableID, math.MaxInt)
}

func (txn *Transaction) tableMayHaveWrites(tableID uint64, maxEntries int) bool {
	txn.Lock()
	defer txn.Unlock()
	if len(txn.writes) > maxEntries {
		return true
	}
	for _, entry := range txn.writes {
		if entry.tableId == tableID && entry.bat != nil && !entry.bat.IsEmpty() {
			return true
		}
	}
	return false
}

// getCachedTable returns the cached table in this transaction if it exists, nil otherwise.
// Before it gets the cached table, it checks whether the table is deleted by another
// transaction by go through the delete tables slice, and advance its cachedIndex.
func (txn *Transaction) getCachedTable(
	ctx context.Context,
	k tableKey,
) *txnTableDelegate {
	return txn.getCachedTableByKey(ctx, k, k)
}

func (txn *Transaction) getCachedTableByKey(
	_ context.Context,
	k tableKey,
	cacheKey any,
) *txnTableDelegate {
	var tbl *txnTableDelegate
	if v, ok := txn.tableCache.Load(cacheKey); ok {
		tbl = v.(*txnTableDelegate)

		if txn.op.IsSnapOp() || !txn.op.Txn().IsRCIsolation() {
			// if the table has been put into tableCache in snapshot read txn, keep it as it is, do not check new version.
			return tbl
		}

		catalogCache := txn.engine.GetLatestCatalogCache()
		tblKey := &cache.TableChangeQuery{
			Owner:      &tbl.origin.owner,
			AccountId:  k.accountId,
			DatabaseId: k.databaseId,
			Name:       k.name,
			Version:    tbl.origin.version,
			TableId:    tbl.origin.tableId,
			Ts:         tbl.origin.lastTS,
		}
		if catalogCache.HasNewerVersion(tblKey) {
			txn.tableCache.Delete(genTableKey(k.accountId, k.name, k.databaseId, k.dbName))
			return nil
		}
	}
	return tbl
}

func (txn *Transaction) Commit(ctx context.Context) (reqs []txn.TxnRequest, err error) {
	if txn.savepointRollbackFailed.Load() {
		// The transaction operator rolls back the workspace on commit error.
		return nil, moerr.NewNotSupported(ctx, "commit after failed rollback to savepoint")
	}
	common.DoIfDebugEnabled(func() {
		logutil.Debug(
			"Transaction.Commit",
			zap.String("txn", txn.op.Txn().DebugString()),
		)
	})

	if txn.readOnly.Load() {
		if txn.haveDDL.Load() {
			if pending := txn.pendingCreatedDatabaseWrites(); len(pending) != 0 {
				return nil, missingCreatedDatabaseWriteError(ctx, pending)
			}
		}
		return nil, nil
	}

	if err := txn.IncrStatementID(ctx, true); err != nil {
		return nil, err
	}

	if err := txn.transferTombstonesByCommit(ctx); err != nil {
		return nil, err
	}

	// mergeTxnWorkspaceLocked (and the compactDeletionOnObjsLocked call
	// inside it) mutates txn.writes and may release/re-acquire the lock
	// around metadata resolution, so it must run with the lock held — same
	// as the IncrStatementID path.
	txn.Lock()
	if err := txn.mergeTxnWorkspaceLocked(ctx); err != nil {
		txn.Unlock()
		return nil, err
	}
	if err := txn.dumpBatchLocked(ctx, -1); err != nil {
		txn.Unlock()
		return nil, err
	}
	if txn.isCloneTxn.Load() {
		// Compaction can re-append unchanged imported objects after their
		// inherited row deletes. Move only those attachments; sorting the
		// complete transaction reorders earlier DDL and DML statements.
		txn.orderCloneCommitAttachmentsLocked()
	}
	txn.Unlock()

	if msg, injected := objectio.CNCommitAfterWorkspaceDumpFailedInjected(); injected {
		if msg == "" {
			msg = "injected commit failure after workspace dump"
		}
		return nil, moerr.NewInternalError(ctx, msg)
	}

	txn.traceWorkspaceLocked(true)

	if txn.workspaceSize > 10*mpool.MB {
		logutil.Info(
			"BIG-TXN",
			zap.Uint64("workspace-size", txn.workspaceSize),
			zap.String("txn", txn.op.Txn().DebugString()),
		)
	}

	if txn.workspaceSize > 100*mpool.MB {
		size := 0
		for _, e := range txn.writes {
			if e.bat == nil || e.bat.RowCount() == 0 {
				continue
			}
			size += e.bat.Size()
		}
		logutil.Warn(
			"BIG-TXN",
			zap.Uint64("statistical-size", txn.workspaceSize),
			zap.Int("actual-size", size),
			zap.String("txn", txn.op.Txn().DebugString()),
		)
	}

	if !txn.hasS3Op.Load() &&
		txn.op.TxnOptions().CheckDupEnabled() {
		if err := txn.checkDup(ctx); err != nil {
			return nil, err
		}
	}
	if err := txn.validateQueryPublicationPublisherWrites(ctx); err != nil {
		return nil, err
	}
	reqs, err = genWriteReqs(ctx, txn)
	if err != nil {
		return nil, err
	}

	// After successful preparation the operator may unlock before calling
	// Rollback on a failed commit. Another LOAD can then adopt these names.
	// Relinquish deletion rights but keep clone protections through teardown.
	if txn.isCloneTxn.Load() {
		txn.Lock()
		txn.loadFiles = nil
		txn.Unlock()
	}
	return reqs, nil
}

// pendingCreatedDatabaseWrites returns the physical catalog inserts required
// by the transaction-local database view. It allocates only for transactions
// that have an active CREATE DATABASE operation.
func (txn *Transaction) pendingCreatedDatabaseWrites() map[databaseKey]uint64 {
	if txn.databaseOps == nil {
		return nil
	}

	txn.databaseOps.RLock()
	defer txn.databaseOps.RUnlock()

	var pending map[databaseKey]uint64
	for key, ops := range txn.databaseOps.names {
		if len(ops) == 0 || ops[len(ops)-1].kind != INSERT {
			continue
		}
		if pending == nil {
			pending = make(map[databaseKey]uint64)
		}
		pending[key] = ops[len(ops)-1].databaseId
	}
	return pending
}

// consumeCreatedDatabaseWrites reconciles active transaction-local CREATE
// DATABASE operations with the authoritative catalog tuples that will be sent
// to TN.  It intentionally derives identity from tuple data instead of Entry.note:
// notes are diagnostic metadata and must not be able to certify a wrong tenant,
// name, or allocated database ID.
func consumeCreatedDatabaseWrites(pending map[databaseKey]uint64, bat *batch.Batch) {
	if len(pending) == 0 || bat == nil || bat.RowCount() == 0 {
		return
	}

	findAttr := func(name string) int {
		for i := range bat.Attrs {
			if bat.Attrs[i] == name {
				return i
			}
		}
		return -1
	}
	idIdx := findAttr(catalog.SystemDBAttr_ID)
	nameIdx := findAttr(catalog.SystemDBAttr_Name)
	accountIdx := findAttr(catalog.SystemDBAttr_AccID)
	if idIdx < 0 || nameIdx < 0 || accountIdx < 0 ||
		idIdx >= len(bat.Vecs) || nameIdx >= len(bat.Vecs) || accountIdx >= len(bat.Vecs) ||
		bat.Vecs[idIdx] == nil || bat.Vecs[nameIdx] == nil || bat.Vecs[accountIdx] == nil {
		return
	}

	idVec, nameVec, accountVec := bat.Vecs[idIdx], bat.Vecs[nameIdx], bat.Vecs[accountIdx]
	rows := bat.RowCount()
	if idVec.Length() < rows || nameVec.Length() < rows || accountVec.Length() < rows {
		return
	}
	for row := range rows {
		if idVec.IsNull(uint64(row)) || nameVec.IsNull(uint64(row)) || accountVec.IsNull(uint64(row)) {
			continue
		}
		key := genDatabaseKey(
			vector.GetFixedAtNoTypeCheck[uint32](accountVec, row),
			string(nameVec.GetBytesAt(row)),
		)
		if expectedID, ok := pending[key]; ok &&
			expectedID == vector.GetFixedAtNoTypeCheck[uint64](idVec, row) {
			delete(pending, key)
		}
	}
}

func missingCreatedDatabaseWriteError(ctx context.Context, pending map[databaseKey]uint64) error {
	var key databaseKey
	var id uint64
	found := false
	for candidate, candidateID := range pending {
		if !found || candidate.accountId < key.accountId ||
			(candidate.accountId == key.accountId && candidate.name < key.name) {
			key, id, found = candidate, candidateID, true
		}
	}
	if !found {
		return nil
	}
	return moerr.NewInternalErrorf(
		ctx,
		"cannot commit CREATE DATABASE %q (account %d, id %d): catalog insert is missing or inconsistent",
		key.name,
		key.accountId,
		id,
	)
}

func (txn *Transaction) FinalizeCommit(context.Context) {
	if txn.isCCPRTxn && txn.engine.ccprTxnCache != nil {
		txn.engine.ccprTxnCache.OnTxnCommit(txn.op.Txn().ID)
	}
	txn.delTransaction()
}

func (txn *Transaction) FinalizeCommitWithUnknownResult(context.Context) {
	if txn.isCCPRTxn && txn.engine.ccprTxnCache != nil {
		txn.engine.ccprTxnCache.OnTxnUnknownResult(txn.op.Txn().ID)
	}
	// The Commit may have reached TN. delTransaction releases only CN-local
	// state and intentionally does not run gcObjsByIdxRange or delete shared
	// object-storage data.
	txn.delTransaction()
}

func (txn *Transaction) transferTombstonesByStatement(
	ctx context.Context,
	snapshotUpdated bool,
	isCommit bool) error {

	// we would prefer delay this transfer util the commit if it is a commit
	// statement. if it is not a commit statement, this transfer cannot be delay,
	// or the later statements could miss any deletes that happened before that point.
	if (snapshotUpdated || forceTransfer(ctx)) && !isCommit {

		// if this transfer is triggered by UT solely,
		// should advance the snapshot manually here.
		if !snapshotUpdated {
			if err := txn.advanceSnapshot(ctx, timestamp.Timestamp{}); err != nil {
				return err
			}
		}

		return txn.transferTombstones(ctx)

	} else {
		// pending transfer until the next statement or commit
		txn.transfer.pendingTransfer =
			txn.transfer.pendingTransfer || snapshotUpdated || forceTransfer(ctx)
	}

	return nil
}

func (txn *Transaction) transferTombstonesByCommit(ctx context.Context) error {
	txn.Lock()
	defer txn.Unlock()

	if !txn.queryPublicationSnapshot.IsEmpty() {
		// Registration stages these writes after its final RC snapshot and
		// tombstone transfer. A commit refresh could let an older source
		// binding overwrite an index row replaced by concurrent DDL.
		if !txn.op.SnapshotTS().Equal(txn.queryPublicationSnapshot) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return nil
	}
	if !txn.op.Txn().IsRCIsolation() {
		return nil
	}

	if txn.transfer.pendingTransfer ||
		forceTransfer(ctx) ||
		!skipTransfer(ctx, txn) {

		if err := txn.advanceSnapshot(ctx, timestamp.Timestamp{}); err != nil {
			return err
		}

		return txn.transferTombstones(ctx)
	}

	return nil
}

func (txn *Transaction) transferTombstones(
	ctx context.Context,
) (err error) {
	start := txn.transfer.lastTransferred
	end := types.TimestampToTS(txn.op.SnapshotTS())

	defer func() {
		txn.transfer.pendingTransfer = false
		txn.transfer.lastTransferred = end
	}()

	if err = transferInmemTombstones(ctx, txn, start, end); err != nil {
		return err
	}

	return transferTombstoneObjects(ctx, txn, start, end)
}

func forceTransfer(ctx context.Context) bool {
	return ctx.Value(UT_ForceTransCheck{}) != nil
}

func skipTransfer(ctx context.Context, txn *Transaction) bool {
	return time.Since(txn.start) < txn.engine.config.cnTransferTxnLifespanThreshold
}

func (txn *Transaction) Rollback(ctx context.Context) error {
	txn.Lock()
	txn.invalidateStatementKeyViewsLocked()
	txn.Unlock()

	if !txn.ReadOnly() && len(txn.writes) > 0 {
		logutil.Info(
			"Transaction.Rollback",
			zap.String("txn", hex.EncodeToString(txn.op.Txn().ID)),
		)
	}
	_, loadCleanupErr := txn.deleteLoadFiles(ctx, nil)

	// For CCPR transactions, call OnTxnRollback to clean up the cache and GC objects
	// Skip normal GCObjsByIdxRange for CCPR transactions because:
	// 1. CCPR objects may be shared across transactions
	// 2. CCPRTxnCache.OnTxnRollback handles GC properly (only deletes when no other txn references the object)
	if txn.isCCPRTxn && txn.engine.ccprTxnCache != nil {
		txn.engine.ccprTxnCache.OnTxnRollback(txn.op.Txn().ID)
	} else {
		//to gc the s3 objs
		if err := txn.gcObjsByIdxRange(0, len(txn.writes)-1, cloneGCTxnRollback); err != nil {
			panic("Rollback txn failed: to gc objects generated by CN failed")
		}
	}
	txn.delTransaction()
	return loadCleanupErr
}

func (txn *Transaction) delTransaction() {
	defer txn.takeStatementRollback()
	txn.Lock()
	defer txn.Unlock()
	if txn.removed {
		return
	}

	if txn.isCloneTxn.Load() {
		txn.engine.cloneTxnCache.DeleteTxn(txn.op.Txn().ID)
		txn.isCloneTxn.Store(false)
	}

	txn.invalidateStatementKeyViewsLocked()

	for i := range txn.writes {
		if txn.writes[i].bat == nil {
			continue
		}
		txn.releaseWorkspaceEntryBatchLocked(i)
	}
	txn.assertWorkspaceAccountingLocked()

	txn.tableCache = nil
	txn.tableOps = nil
	txn.databaseOps = nil

	txn.deletedBlocks = nil
	txn.haveDDL.Store(false)
	colexec.MustGetServer(txn.engine.service).DeleteTxnSegmentIds(txn.op.Txn().ID)
	txn.cnObjsSummary = nil
	txn.restoreTxnTableFunc = nil
	txn.loadFiles = nil
	txn.hasS3Op.Store(false)
	txn.removed = true

	//txn.transfer.workerPool.Release()
	txn.transfer.statements = nil
	txn.transfer.lastTransferred = types.TS{}
	txn.transfer.pendingTransfer = false

	if txn.compactWorker != nil {
		txn.compactWorker.Release()
	}

	if txn.extraWriteWorkspaceThreshold > 0 {
		remaining := txn.engine.ReleaseQuota(int64(txn.extraWriteWorkspaceThreshold))
		logutil.Info(
			"WORKSPACE-QUOTA-RELEASE",
			zap.Uint64("quota", txn.extraWriteWorkspaceThreshold),
			zap.Uint64("remaining", remaining),
		)
		txn.extraWriteWorkspaceThreshold = 0
	}
}

func (txn *Transaction) rollbackTableOpLocked() {
	txn.databaseOps.rollbackLastStatement(txn.statementID)
	txn.tableOps.rollbackLastStatement(txn.statementID)

	for k, v := range txn.tablesInVain {
		if v == txn.statementID {
			delete(txn.tablesInVain, k)
		}
	}
}

func (txn *Transaction) clearTableCache() {
	txn.tableCache.Range(func(key, value any) bool {
		txn.tableCache.Delete(key)
		return true
	})
}

// GetSnapshotWriteOffset returns the current statement boundary of
// txn.writes. It is lock-free on purpose: internal SQL spawned while the
// transaction lock is held (e.g. a catalog read inside a workspace dump)
// reads the boundary without re-entering the lock.
func (txn *Transaction) GetSnapshotWriteOffset() int {
	return int(txn.snapshotWriteOffset.Load())
}

// UpdateSnapshotWriteOffset advances the statement boundary to the current
// end of txn.writes. Only statement-boundary callers may use it (a new
// compile of a user statement); internal SQL must never advance the
// boundary, or a mid-statement dump can compact entries covered by it.
func (txn *Transaction) UpdateSnapshotWriteOffset() {
	txn.Lock()
	defer txn.Unlock()
	txn.snapshotWriteOffset.Store(int64(len(txn.writes)))
	txn.adjustWriteOffset = len(txn.writes)
}

// ApproximateInMemInsertSize returns the approximate total size of in-memory
// insert entries in the workspace. Intended for testing and diagnostics.
func (txn *Transaction) ApproximateInMemInsertSize() uint64 {
	txn.Lock()
	defer txn.Unlock()
	return txn.approximateInMemInsertSize
}

func (txn *Transaction) CloneSnapshotWS() client.Workspace {
	ws := &Transaction{
		proc:     txn.proc,
		engine:   txn.engine,
		tnStores: txn.tnStores,
		idGen:    txn.idGen,

		tableCache:   new(sync.Map),
		databaseOps:  newDbOps(),
		tableOps:     newTableOps(),
		tablesInVain: make(map[uint64]int),
		deletedBlocks: &deletedBlocks{
			offsets: map[uint64]map[types.Blockid][]int64{},
		},
		cnObjsSummary:   map[uint64]map[types.Objectid]Summary{},
		batchSelectList: make(map[*batch.Batch][]int64),

		commitWorkspaceThreshold: txn.commitWorkspaceThreshold,
		writeWorkspaceThreshold:  txn.writeWorkspaceThreshold,
	}

	ws.readOnly.Store(true)

	return ws
}

func (txn *Transaction) BindTxnOp(op client.TxnOperator) {
	txn.op = op
}

func (txn *Transaction) SetHaveDDL(haveDDL bool) {
	txn.haveDDL.Store(haveDDL)
}

func (txn *Transaction) GetHaveDDL() bool {
	return txn.haveDDL.Load()
}

func newDbOps() *dbOpsChain {
	return &dbOpsChain{
		names: make(map[databaseKey][]dbOp),
	}
}

func (c *dbOpsChain) addCreateDatabase(key databaseKey, statementId int, db *txnDatabase) {
	c.Lock()
	defer c.Unlock()
	c.names[key] = append(c.names[key],
		dbOp{kind: INSERT, statementId: statementId, databaseId: db.databaseId, payload: db})
}

func (c *dbOpsChain) addDeleteDatabase(key databaseKey, statementId int, did uint64) {
	c.Lock()
	defer c.Unlock()
	c.names[key] = append(c.names[key],
		dbOp{kind: DELETE, databaseId: did, statementId: statementId})
}

func (c *dbOpsChain) existAndDeleted(key databaseKey) bool {
	c.RLock()
	defer c.RUnlock()
	x, exist := c.names[key]
	if !exist {
		return false
	}
	return x[len(x)-1].kind == DELETE
}

func (c *dbOpsChain) existAndActive(key databaseKey) *txnDatabase {
	c.RLock()
	defer c.RUnlock()
	if x, exist := c.names[key]; exist && x[len(x)-1].kind == INSERT {
		return x[len(x)-1].payload
	}
	return nil
}

func (c *dbOpsChain) rollbackLastStatement(statementId int) {
	c.Lock()
	defer c.Unlock()
	for k, v := range c.names {
		i := len(v) - 1
		for ; i >= 0; i-- {
			if v[i].statementId != statementId {
				break
			}
		}
		if i < 0 {
			delete(c.names, k)
		} else if i < len(v)-1 {
			c.names[k] = v[:i+1]
		}
	}
}

// IsTableCreatedInTxn reports whether a resolved relation ID was allocated in this transaction.
func (txn *Transaction) IsTableCreatedInTxn(tableID uint64) bool {
	return txn.tableOps != nil && txn.tableOps.existCreatedInTxn(tableID)
}

func newTableOps() *tableOpsChain {
	return &tableOpsChain{
		names:       make(map[tableKey][]tableOp),
		creatdInTxn: make(map[uint64]int),
	}
}

func (c *tableOpsChain) addCreatedInTxn(tid uint64, statementid int) {
	c.Lock()
	defer c.Unlock()
	c.creatdInTxn[tid] = statementid
	// Note: we do not consider anything like table deleting or failed creating in createdInTxn map because the id is unique, and if the table is queried, it must be not deleted and created successfully.
}

func (c *tableOpsChain) existCreatedInTxn(tid uint64) bool {
	c.RLock()
	defer c.RUnlock()
	_, exist := c.creatdInTxn[tid]
	return exist
}

func (c *tableOpsChain) addCreateTable(key tableKey, statementId int, t *txnTable) {
	c.Lock()
	defer c.Unlock()
	c.names[key] = append(c.names[key],
		tableOp{kind: INSERT, statementId: statementId, tableId: t.tableId, payload: t})
}

func (c *tableOpsChain) addDeleteTable(key tableKey, statementId int, tid uint64) {
	c.Lock()
	defer c.Unlock()
	c.names[key] = append(c.names[key],
		tableOp{kind: DELETE, tableId: tid, statementId: statementId})
}

func (c *tableOpsChain) existAndDeleted(key tableKey) bool {
	c.RLock()
	defer c.RUnlock()
	x, exist := c.names[key]
	if !exist {
		return false
	}
	return x[len(x)-1].kind == DELETE
}

func (c *tableOpsChain) existAndActive(key tableKey) *txnTable {
	c.RLock()
	defer c.RUnlock()
	if x, exist := c.names[key]; exist && x[len(x)-1].kind == INSERT {
		return x[len(x)-1].payload
	}
	return nil
}

// queryNameByTid:
// 1. if dname or tname is not empty, the table is found active
// 2. if dname and tname is emtpy and deleted is true, the table is found deleted
// 3. if dname and tname is emtpy and deleted is false, the table is not found
func (c *tableOpsChain) queryNameByTid(tid uint64) (dname, tname string, deleted bool) {
	c.RLock()
	defer c.RUnlock()
	for k, v := range c.names {
		latest := v[len(v)-1]
		if latest.kind == INSERT && latest.tableId == tid {
			dname = k.dbName
			tname = k.name
			return
		}
	}
	for _, v := range c.names {
		for _, op := range v {
			if op.tableId == tid {
				deleted = true
				return
			}
		}
	}
	return
}

// rollbackLastStatement will rollback the operations caused by last statement in the chain.
// Note: the chain is ordered by statementId
func (c *tableOpsChain) rollbackLastStatement(statementId int) {
	c.Lock()
	defer c.Unlock()
	for k, v := range c.names {
		if len(v) == 0 {
			panic("empty names")
		}
		i := len(v) - 1
		if v[i].statementId > statementId {
			panic("rollback statement error")
		}
		for ; i >= 0; i-- {
			if v[i].statementId != statementId {
				break
			}
		}
		if i < 0 {
			delete(c.names, k)
		} else if i < len(v)-1 {
			c.names[k] = v[:i+1]
		}
	}
	for k, v := range c.creatdInTxn {
		if v == statementId {
			delete(c.creatdInTxn, k)
		}
	}
}

func (c *tableOpsChain) string() string {
	c.RLock()
	defer c.RUnlock()
	return stringifyMap(c.names, func(a1, a2 any) string {
		k := a1.(tableKey)
		return fmt.Sprintf("%v-%v-%v-%v:%v", k.accountId, k.databaseId, k.dbName, k.name, stringifySlice(a2, func(a any) string {
			op := a.(tableOp)
			if op.kind == DELETE {
				return fmt.Sprintf("DEL-%v@%v", op.tableId, op.statementId)
			} else {
				return fmt.Sprintf("INS-%v-%v@%v", op.payload.tableId, op.payload.tableName, op.statementId)
			}
		}))
	})
}
