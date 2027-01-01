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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	commonUtil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/shardservice"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

const (
	AllColumns = "*"
)

// docfilter.MembershipFilter (producer view, with Share) must stay assignable to
// engine.MembershipFilter (consumer view) so a reconstructed docfilter share
// can be stored in FilterHint.BF. This compile-time assertion locks that
// relationship from a package that imports both, since docfilter cannot import
// engine.
var _ engine.MembershipFilter = (docfilter.MembershipFilter)(nil)

var traceFilterExprInterval atomic.Uint64
var traceFilterExprInterval2 atomic.Uint64

// pkCheckSemaphore limits concurrent block I/O in PKPersistedBetween to prevent
// mpool explosion when many transactions simultaneously check primary key conflicts.
var pkCheckSemaphore = make(chan struct{}, 16)

const maxChangedObjectsForIO = 64
const maxCandidateBlksForIO = 32

func shouldBailoutOnChangedObjects(cnt int) bool {
	return cnt > maxChangedObjectsForIO
}

func shouldBailoutOnCandidateBlocks(cnt int) bool {
	return cnt > maxCandidateBlksForIO
}

func pkCheckBailoutOnChangedObjects(cnt int) bool {
	if !shouldBailoutOnChangedObjects(cnt) {
		return false
	}
	v2.TxnPKChangeCheckBailoutCounter.Inc()
	return true
}

func pkCheckBailoutOnCandidateBlocks(cnt int) bool {
	if !shouldBailoutOnCandidateBlocks(cnt) {
		return false
	}
	v2.TxnPKChangeCheckBailoutCounter.Inc()
	return true
}

func acquirePKCheckSemaphore(ctx context.Context) error {
	select {
	case pkCheckSemaphore <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releasePKCheckSemaphore() {
	<-pkCheckSemaphore
}

// Keep this diagnostic narrow; PK range checks can be hot under concurrent DML.
func shouldLogPKPersistedChanged(tableID uint64) bool {
	switch tableID {
	case catalog.MO_DATABASE_ID, catalog.MO_TABLES_ID, catalog.MO_COLUMNS_ID:
		return true
	default:
		return false
	}
}

var _ engine.Relation = new(txnTable)

func (tbl *txnTable) NewRelationHandle() engine.Relation {
	canonical := &txnTableDelegate{origin: tbl}
	return canonical.NewRelationHandle()
}

func newTxnTable(
	ctx context.Context,
	db *txnDatabase,
	item cache.TableItem,
) (engine.Relation, error) {
	txn := db.getTxn()
	process := txn.proc
	eng := txn.engine

	tbl := &txnTableDelegate{
		origin: newTxnTableWithItem(
			db,
			item,
			process,
			eng,
		),
	}

	ps := process.GetPartitionService()
	if ps.Enabled() && item.IsIndexTable() {
		_, _, r, err := eng.getRelationByID(
			ctx,
			db.op,
			item.ExtraInfo.ParentTableID,
			true,
		)
		if err != nil && !strings.Contains(err.Error(), "can not find table by id") {
			return nil, err
		}
		tbl.parent = r
	}

	tbl.isLocal = tbl.isLocalFunc

	if db.databaseId != catalog.MO_CATALOG_ID {
		if ps.Enabled() && (item.IsPartitionTable() || tbl.IsPartitionIndexTable()) {
			proc := tbl.origin.proc.Load()

			var combined *combinedTxnTable
			if item.IsPartitionTable() {
				metadata, err := ps.GetPartitionMetadata(
					ctx,
					item.Id,
					db.op,
				)
				if err != nil {
					return nil, err
				}
				combined = newCombinedTxnTable(
					tbl.origin,
					getPartitionTableFunc(proc, metadata, db),
					getPruneTablesFunc(proc, metadata, db),
					getPartitionPrunePKFunc(proc, metadata, db),
				)
			} else {
				relations, err := tbl.getPartitionIndexesTables(process)
				if err != nil {
					return nil, err
				}
				combined = newCombinedTxnTable(
					tbl.origin,
					getArrayTableFunc(relations),
					getArrayPruneTablesFunc(relations),
					getArrayPrunePKFunc(relations),
				)
			}

			tbl.combined.tbl = combined
			tbl.combined.is = true
		}

		tbl.shard.service = shardservice.GetService(process.GetService())
		tbl.shard.is = false

		if tbl.shard.service.Config().Enable {
			tableID, policy, is, err := tbl.shard.service.GetShardInfo(item.Id)
			if err != nil {
				return nil, err
			}

			tbl.shard.is = is
			tbl.shard.policy = policy
			tbl.shard.tableID = tableID
		}
	}

	return tbl, nil
}

func (tbl *txnTable) getEngine() engine.Engine {
	return tbl.eng
}

func (tbl *txnTable) getTxn() *Transaction {
	return tbl.db.getTxn()
}

// true if the prefetch is received
// false if the prefetch is rejected
func (tbl *txnTable) PrefetchAllMeta(ctx context.Context) bool {
	// TODO: remove this check
	if !tbl.db.op.IsSnapOp() {
		return tbl.eng.PrefetchTableMeta(
			ctx,
			pb.StatsInfoKey{
				AccId:      tbl.accountId,
				DatabaseID: tbl.db.databaseId,
				TableID:    tbl.tableId,
			},
		)
	}
	return true
}

func (tbl *txnTable) Stats(ctx context.Context, sync bool) (*pb.StatsInfo, error) {
	//Stats only stats the committed data of the table.
	if tbl.db.getTxn().tableOps.existCreatedInTxn(tbl.tableId) ||
		strings.ToUpper(tbl.relKind) == "V" {
		return nil, nil
	}
	return tbl.getEngine().Stats(ctx, pb.StatsInfoKey{
		AccId:      tbl.accountId,
		DatabaseID: tbl.db.databaseId,
		TableID:    tbl.tableId,
		TableName:  tbl.tableName,
		DbName:     tbl.db.databaseName,
	}, sync), nil
}

func (tbl *txnTable) Rows(ctx context.Context) (uint64, error) {
	var rows uint64
	deletes := make(map[types.Rowid]struct{})

	rows += tbl.getUncommittedRows(deletes)

	v, err := tbl.getCommittedRows(
		ctx,
		deletes,
	)
	if err != nil {
		return 0, err
	}

	return v + rows, nil
}

func (tbl *txnTable) Size(ctx context.Context, columnName string) (uint64, error) {
	ts := types.TimestampToTS(tbl.db.op.SnapshotTS())
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}

	szInPart := uint64(0)
	neededCols := make(map[string]*plan.ColDef)
	cols := tbl.GetTableDef(ctx).Cols
	found := false

	for i := range cols {
		if columnName == AllColumns || cols[i].Name == columnName {
			neededCols[cols[i].Name] = cols[i]
			found = true
		}
	}

	if !found {
		return 0, moerr.NewInvalidInputf(ctx, "bad input column name %v", columnName)
	}

	deletes := make(map[types.Rowid]struct{})
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		tbl.getTxn().GetSnapshotWriteOffset(),
		func(entry Entry) {
			if entry.typ == INSERT {
				for i, s := range entry.bat.Attrs {
					if _, ok := neededCols[s]; ok {
						szInPart += uint64(entry.bat.Vecs[i].Size())
					}
				}
			} else {
				if entry.bat.GetVector(0).GetType().Oid == types.T_Rowid {
					vs := vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.GetVector(0))
					for _, v := range vs {
						deletes[v] = struct{}{}
					}
				}
			}
		})

	iter := part.NewRowsIter(ts, nil, false)
	defer func() { _ = iter.Close() }()
	for iter.Next() {
		entry := iter.Entry()
		if _, ok := deletes[entry.RowID]; ok {
			continue
		}

		for i, s := range entry.Batch.Attrs {
			if _, ok := neededCols[s]; ok {
				szInPart += uint64(entry.Batch.Vecs[i].Size() / entry.Batch.Vecs[i].Length())
			}
		}
	}

	s, _ := tbl.Stats(ctx, true)
	if s == nil {
		return szInPart, nil
	}
	if columnName == AllColumns {
		var ret uint64
		for _, z := range s.SizeMap {
			ret += z
		}
		return ret + szInPart, nil
	}
	sz, ok := s.SizeMap[columnName]
	if !ok {
		return 0, moerr.NewInvalidInputf(ctx, "bad input column name %v", columnName)
	}
	return sz + szInPart, nil
}

func ForeachVisibleObjects(
	ctx context.Context,
	state *logtailreplay.PartitionState,
	ts types.TS,
	fn func(obj objectio.ObjectEntry) error,
	executor ConcurrentExecutor,
	visitTombstone bool,
) (err error) {
	iter, err := state.NewObjectsIter(ts, true, visitTombstone)
	if err != nil {
		return err
	}
	defer iter.Close()
	var wg sync.WaitGroup
	for ctx.Err() == nil && iter.Next() {
		entry := iter.Entry()
		if executor != nil {
			wg.Add(1)
			executor.AppendTask(func() error {
				defer wg.Done()
				return fn(entry)
			})
		} else {
			if err = fn(entry); err != nil {
				break
			}
		}
	}
	if executor != nil {
		wg.Wait()
	}
	if err == nil {
		err = ctx.Err()
	}
	return
}

// not accurate!  only used by stats
func (tbl *txnTable) ApproxObjectsNum(ctx context.Context) int {
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0
	}
	return part.ApproxDataObjectsNum()
}

// MaxAndMinValuesUsePlannerColumns reports whether the published planner is
// also the source of TableColumns, in the order used by MaxAndMinValues.
func (tbl *txnTable) MaxAndMinValuesUsePlannerColumns() bool {
	return tbl.source.Valid()
}

func (tbl *txnTable) MaxAndMinValues(ctx context.Context) ([][2]any, []uint8, error) {
	var (
		err  error
		part *logtailreplay.PartitionState
	)
	if part, err = tbl.getPartitionState(ctx); err != nil {
		return nil, nil, err
	}

	var inited bool
	cols := tbl.GetTableDef(ctx).GetCols()
	dataLength := len(cols) - 1

	tableVal := make([][2]any, dataLength)
	tableTypes := make([]uint8, dataLength)
	zms := make([]objectio.ZoneMap, dataLength)

	var meta objectio.ObjectDataMeta
	var objMeta objectio.ObjectMeta
	fs, err := fileservice.Get[fileservice.FileService](
		tbl.getTxn().proc.Base.FileService,
		defines.SharedFileServiceName)
	if err != nil {
		return nil, nil, err
	}
	var updateMu sync.Mutex
	onObjFn := func(obj objectio.ObjectEntry) error {
		var err error
		location := obj.Location()
		if objMeta, err = objectio.FastLoadObjectMeta(ctx, &location, false, fs); err != nil {
			return err
		}
		updateMu.Lock()
		defer updateMu.Unlock()
		meta = objMeta.MustDataMeta()
		if inited {
			for idx := range zms {
				zm, err := maxAndMinColumnZoneMap(ctx, fs, location, meta, uint16(cols[idx].Seqnum), tbl.getTxn().proc.Mp())
				if err != nil {
					return err
				}
				if !zm.IsInited() {
					continue
				}
				index.UpdateZM(zms[idx], zm.GetMaxBuf())
				index.UpdateZM(zms[idx], zm.GetMinBuf())
			}
		} else {
			for idx := range zms {
				zms[idx], err = maxAndMinColumnZoneMap(ctx, fs, location, meta, uint16(cols[idx].Seqnum), tbl.getTxn().proc.Mp())
				if err != nil {
					return err
				}
				tableTypes[idx] = uint8(cols[idx].Typ.Id)
			}
			inited = true
		}

		return nil
	}

	if err = ForeachVisibleObjects(
		ctx,
		part,
		types.TimestampToTS(tbl.db.op.SnapshotTS()),
		onObjFn,
		nil,
		false,
	); err != nil {
		return nil, nil, err
	}

	if !inited {
		return nil, nil, moerr.NewInvalidInputNoCtx("table meta is nil")
	}

	for idx, zm := range zms {
		tableVal[idx] = [2]any{zm.GetMin(), zm.GetMax()}
	}

	return tableVal, tableTypes, nil
}

func (tbl *txnTable) GetColumMetadataScanInfo(ctx context.Context, name string, visitTombstone bool) ([]*plan.MetadataScanInfo, error) {
	state, err := tbl.getPartitionState(ctx)
	if err != nil {
		return nil, err
	}

	cols := tbl.GetTableDef(ctx).GetCols()
	found := false
	n := 0
	for _, c := range cols {
		// TODO: We can keep hidden column but need a better way to know
		// whether it has the colmeta or not
		if !c.Hidden && (c.Name == name || name == AllColumns) {
			n++
			found = true
		}
	}
	if !found {
		return nil, moerr.NewInvalidInputf(ctx, "bad input column name %v", name)
	}

	needCols := make([]*plan.ColDef, 0, n)
	for _, c := range cols {
		if !c.Hidden && (c.Name == name || name == AllColumns) {
			needCols = append(needCols, c)
		}
	}

	fs, err := fileservice.Get[fileservice.FileService](
		tbl.getTxn().proc.Base.FileService,
		defines.SharedFileServiceName)
	if err != nil {
		return nil, err
	}
	infoList := make([]*plan.MetadataScanInfo, 0, state.ApproxDataObjectsNum())
	var updateMu sync.Mutex
	onObjFn := func(obj objectio.ObjectEntry) error {
		createTs, err := obj.CreateTime.Marshal()
		if err != nil {
			return err
		}
		deleteTs, err := obj.DeleteTime.Marshal()
		if err != nil {
			return err
		}

		location := obj.Location()
		objName := location.Name().String()
		if name == AllColumns && obj.StatsValid() {
			// no need to load object meta
			for _, col := range needCols {
				infoList = append(infoList, &plan.MetadataScanInfo{
					ColName:      col.Name,
					IsHidden:     col.Hidden,
					ObjectName:   objName,
					ObjLoc:       location,
					CreateTs:     createTs,
					DeleteTs:     deleteTs,
					RowCnt:       int64(obj.Rows()),
					ZoneMap:      objectio.EmptyZm[:],
					CompressSize: int64(obj.ObjectStats.Size()),
					OriginSize:   int64(obj.ObjectStats.OriginSize()),
					Level:        int32(obj.ObjectStats.GetLevel()),
				})
			}
			return nil
		}

		objMeta, err := objectio.FastLoadObjectMeta(ctx, &location, false, fs)
		if err != nil {
			return err
		}
		updateMu.Lock()
		defer updateMu.Unlock()
		meta := objMeta.MustDataMeta()
		rowCnt := int64(meta.BlockHeader().Rows())

		for _, col := range needCols {
			colMeta := meta.MustGetColumn(uint16(col.Seqnum))
			infoList = append(infoList, &plan.MetadataScanInfo{
				ColName:      col.Name,
				IsHidden:     col.Hidden,
				ObjectName:   objName,
				ObjLoc:       location,
				CreateTs:     createTs,
				DeleteTs:     deleteTs,
				RowCnt:       rowCnt,
				NullCnt:      int64(colMeta.NullCnt()),
				CompressSize: int64(colMeta.Location().Length()),
				OriginSize:   int64(colMeta.Location().OriginSize()),
				ZoneMap:      colMeta.ZoneMap(),
				Level:        int32(obj.ObjectStats.GetLevel()),
			})
		}
		return nil
	}

	if err = ForeachVisibleObjects(
		ctx,
		state,
		types.TimestampToTS(tbl.db.op.SnapshotTS()),
		onObjFn,
		nil,
		visitTombstone,
	); err != nil {
		return nil, err
	}

	var logStr string
	for i, col := range needCols {
		if i > 0 {
			logStr += ", "
		}
		logStr += col.GetName()
	}

	return infoList, nil
}

func (tbl *txnTable) GetEngineType() engine.EngineType {
	return engine.Disttae
}

func (tbl *txnTable) GetProcess() any {
	return tbl.proc.Load()
}

func (tbl *txnTable) CollectTombstones(
	ctx context.Context,
	txnOffset int,
	policy engine.TombstoneCollectPolicy,
) (engine.Tombstoner, error) {
	var snapshot timestamp.Timestamp
	if policy&engine.Policy_CollectCommittedTombstones != 0 {
		snapshot = tbl.db.op.SnapshotTS()
	}
	return tbl.collectTombstonesAt(ctx, txnOffset, policy, snapshot)
}

func (tbl *txnTable) collectTombstonesAt(
	ctx context.Context,
	txnOffset int,
	policy engine.TombstoneCollectPolicy,
	snapshot timestamp.Timestamp,
) (engine.Tombstoner, error) {
	tombstone := readutil.NewEmptyTombstoneData()

	//collect uncommitted tombstones

	if policy&engine.Policy_CollectUncommittedTombstones != 0 {

		offset := txnOffset
		if tbl.db.op.IsSnapOp() {
			offset = tbl.getTxn().GetSnapshotWriteOffset()
		}

		tbl.getTxn().ForEachTableWrites(tbl.db.databaseId, tbl.tableId,
			offset, func(entry Entry) {
				if entry.typ == INSERT {
					return
				}
				//entry.typ == DELETE
				if entry.bat.GetVector(0).GetType().Oid == types.T_Rowid {
					/*
						CASE:
						create table t1(a int);
						begin;
						truncate t1; //txnDatabase.Truncate will DELETE mo_tables
						show tables; // t1 must be shown
					*/
					//if entry.IsGeneratedByTruncate() {
					//	return
					//}
					//deletes in txn.Write maybe comes from PartitionState.Rows ,
					// PartitionReader need to skip them.
					vs := vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.GetVector(0))
					tombstone.AppendInMemory(vs...)
				}
			})

		//collect uncommitted in-memory tombstones belongs to blocks persisted by CN writing S3
		tbl.getTxn().deletedBlocks.getDeletedRowIDs(tbl.tableId, func(row types.Rowid) {
			tombstone.AppendInMemory(row)
		})

		//collect uncommitted persisted tombstones.
		tbl.getTxn().flushedTombstones.forEach(tbl.tableId, func(stats objectio.ObjectStats) {
			tombstone.AppendFiles(stats)
		})
	}

	//collect committed tombstones.

	if policy&engine.Policy_CollectCommittedTombstones != 0 {

		//collect committed in-memory tombstones from partition state.
		state, err := tbl.getPartitionStateAt(ctx, snapshot)
		if err != nil {
			return nil, err
		}
		snapshotTS := types.TimestampToTS(snapshot)
		{
			iter := state.NewRowsIter(snapshotTS, nil, true)
			for iter.Next() {
				entry := iter.Entry()
				//bid, o := entry.RowID.Decode()
				tombstone.AppendInMemory(entry.RowID)
			}
			iter.Close()
		}

		//tombstone.SortInMemory()
		//collect committed persisted tombstones from partition state.
		err = state.CollectTombstoneObjects(snapshotTS,
			func(stats *objectio.ObjectStats) {
				tombstone.AppendFiles(*stats)
			})
		if err != nil {
			return nil, err
		}
	}
	tombstone.SortInMemory()
	return tombstone, nil
}

// Ranges returns all unmodified blocks from the table.
// Parameters:
//   - ctx: Context used to control the lifecycle of the request.
//   - exprs: A slice of expressions used to filter data.
//   - txnOffset: Transaction offset used to specify the starting position for reading data.
func (tbl *txnTable) Ranges(ctx context.Context, rangesParam engine.RangesParam) (data engine.RelData, err error) {
	if len(rangesParam.BlockFilters) == 0 && rangesParam.PreAllocBlocks > 128 && !rangesParam.DontSupportRelData {
		//no block filters, no agg optimization, not partition table, then we can return object list instead of block list
		return tbl.getObjList(ctx, rangesParam)
	}
	return tbl.doRanges(ctx, rangesParam)
}

func (tbl *txnTable) StarCount(ctx context.Context) (uint64, error) {
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}

	snapshot := tbl.db.op.SnapshotTS()
	fs, err := fileservice.Get[fileservice.FileService](
		tbl.getTxn().proc.Base.FileService,
		defines.SharedFileServiceName)
	if err != nil {
		return 0, err
	}

	// Fast path: readonly transaction has no uncommitted data
	if tbl.getTxn().ReadOnly() {
		return part.CountRows(ctx, types.TimestampToTS(snapshot), fs, tbl.getTxn().proc.Mp())
	}

	// Determine the range of workspace entries to scan.
	// For snapshot operations, only scan entries before the snapshot offset.
	// For normal operations, scan all entries.
	txnOffset := len(tbl.getTxn().writes)
	if tbl.db.op.IsSnapOp() {
		txnOffset = tbl.getTxn().GetSnapshotWriteOffset()
	}

	// Check if there are uncommitted tombstones in the workspace.
	// This determines whether we can use the fast path (inserts only) or
	// need the slow path (inserts minus tombstones).
	hasUncommittedTombstones := false
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			if entry.typ == DELETE && entry.bat != nil && !entry.bat.IsEmpty() {
				hasUncommittedTombstones = true
			}
		})

	// Get committed row count from PartitionState.
	// This already accounts for committed inserts minus committed tombstones.
	committedRows, err := part.CountRows(ctx, types.TimestampToTS(snapshot), fs, tbl.getTxn().proc.Mp())
	if err != nil {
		return 0, err
	}

	// Count uncommitted inserts from workspace (both in-memory and persisted).
	uncommittedInserts := uint64(0)
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			if entry.typ != INSERT || entry.bat == nil || entry.bat.IsEmpty() {
				return
			}

			// Persisted inserts have ObjectStats in column 1 (one row per object; batch may have multiple objects).
			// In-memory inserts have raw data rows.
			if len(entry.bat.Attrs) >= 2 && entry.bat.Attrs[1] == catalog.ObjectMeta_ObjectStats {
				vec := entry.bat.Vecs[1]
				for i := 0; i < vec.Length(); i++ {
					var stats objectio.ObjectStats
					stats.UnMarshal(vec.GetBytesAt(i))
					uncommittedInserts += uint64(stats.Rows())
				}
			} else {
				uncommittedInserts += uint64(entry.bat.RowCount())
			}
		})

	// Fast path: no uncommitted tombstones, just add uncommitted inserts
	if !hasUncommittedTombstones {
		return committedRows + uncommittedInserts, nil
	}

	// Slow path: has uncommitted tombstones.
	// Formula: CommittedRows + UncommittedInserts - UncommittedTombstones
	//
	// Uncommitted tombstones come in two forms:
	// 1. In-memory: rowids stored directly in batch, no visibility check needed
	//    because transfer mechanism updates rowids in-place when compaction happens.
	// 2. Persisted: tombstone objects on S3, need visibility check because
	//    after transfer, both old (pointing to deleted objects) and new
	//    (pointing to new objects) tombstone entries exist in workspace.
	uncommittedDeletes := uint64(0)
	inMemoryDeletes := uint64(0)
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			if entry.typ != DELETE || entry.bat == nil || entry.bat.IsEmpty() {
				return
			}

			if entry.fileName == "" {
				// In-memory tombstones: direct count without visibility check.
				// Transfer updates rowids in-place, so all rowids point to visible objects.
				count := uint64(entry.bat.RowCount())
				uncommittedDeletes += count
				inMemoryDeletes += count
			}
			// Persisted tombstones are handled separately below
		})

	// Count persisted uncommitted tombstones with visibility check.
	// These require reading from S3 and checking if target data objects are visible.
	persistedTombstoneCount, err := tbl.countUncommittedPersistedTombstones(
		ctx, part, types.TimestampToTS(snapshot), fs, txnOffset)
	if err != nil {
		return 0, err
	}
	uncommittedDeletes += persistedTombstoneCount

	return committedRows + uncommittedInserts - uncommittedDeletes, nil
}

// countUncommittedPersistedTombstones counts tombstones from persisted tombstone objects
// in the transaction workspace.
//
// Unlike committed tombstones, uncommitted tombstones do not need:
// - Timestamp check: uncommitted data has no commit timestamp, always visible to current txn
// - Deduplication: visibility check automatically filters out old tombstones after transfer
//
// However, they do need visibility check because:
// - After transfer, old tombstone entries (pointing to deleted objects) remain in workspace
// - New tombstone entries (pointing to new objects) are added
// - We must only count tombstones pointing to visible data objects
func (tbl *txnTable) countUncommittedPersistedTombstones(
	ctx context.Context,
	part *logtailreplay.PartitionState,
	snapshot types.TS,
	fs fileservice.FileService,
	txnOffset int,
) (uint64, error) {
	count := uint64(0)
	var firstErr error
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			if firstErr != nil {
				return
			}
			if entry.typ != DELETE || entry.fileName == "" {
				return
			}
			if entry.bat == nil || entry.bat.IsEmpty() {
				return
			}

			// Persisted tombstones have ObjectStats in column 0
			for i := 0; i < entry.bat.Vecs[0].Length(); i++ {
				var stats objectio.ObjectStats
				stats.UnMarshal(entry.bat.Vecs[0].GetBytesAt(i))

				objDeleteCount, err := tbl.countSingleTombstoneObject(ctx, part, snapshot, fs, stats)
				if err != nil {
					firstErr = err
					return
				}
				count += objDeleteCount
			}
		})

	return count, firstErr
}

// countSingleTombstoneObject counts visible tombstones from a single tombstone object.
//
// For each rowid in the tombstone object:
// 1. Check if the target data object is visible at snapshot
// 2. If visible, count the tombstone
//
// No timestamp check is needed because uncommitted tombstones have no commit timestamp.
// No deduplication is needed because visibility check filters out duplicates from transfer.
func (tbl *txnTable) countSingleTombstoneObject(
	ctx context.Context,
	part *logtailreplay.PartitionState,
	snapshot types.TS,
	fs fileservice.FileService,
	stats objectio.ObjectStats,
) (uint64, error) {
	count := uint64(0)

	// Read only rowid column, no need for commit timestamp
	attrs := objectio.GetTombstoneAttrs(objectio.HiddenColumnSelection_None)
	persistedDeletes := containers.NewVectors(len(attrs))

	var readErr error

	objectio.ForeachBlkInObjStatsList(true, nil,
		func(blk objectio.BlockInfo, blkMeta objectio.BlockObject) bool {
			var release func()
			// cnCreated=true because uncommitted tombstones are always CN-created
			if _, release, readErr = ioutil.ReadDeletes(
				ctx, blk.MetaLoc[:], fs, true, persistedDeletes, nil,
			); readErr != nil {
				return false
			}
			defer release()

			rowIds := vector.MustFixedColNoTypeCheck[types.Rowid](&persistedDeletes[0])

			// Cache visibility check result for consecutive rowids from same object
			var lastObjId types.Objectid
			var lastVisible bool
			var lastObjIdSet bool

			for j := 0; j < len(rowIds); j++ {
				objId := rowIds[j].BorrowObjectID()

				// Optimization: cache visibility result for same object
				if !lastObjIdSet || !objId.EQ(&lastObjId) {
					lastObjId = *objId
					lastObjIdSet = true
					lastVisible = part.IsDataObjectVisible(objId, snapshot)
				}

				if lastVisible {
					count++
				}
			}

			return true
		}, stats)

	return count, readErr
}

// EstimateCommittedTombstoneCount returns an estimated count of committed tombstone rows.
// This is very lightweight (only reads metadata, no S3 I/O) and can be used to decide
// whether to use StarCount optimization.
func (tbl *txnTable) EstimateCommittedTombstoneCount(ctx context.Context) (int, error) {
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}
	snapshot := tbl.db.op.SnapshotTS()
	return part.EstimateCommittedTombstoneCount(types.TimestampToTS(snapshot)), nil
}

func (tbl *txnTable) getObjList(ctx context.Context, rangesParam engine.RangesParam) (data engine.RelData, err error) {
	needUncommited := rangesParam.Policy&engine.Policy_CollectUncommittedData != 0
	snapshot := tbl.db.op.SnapshotTS()

	var part *logtailreplay.PartitionState
	if part, err = tbl.getPartitionStateAt(ctx, snapshot); err != nil {
		return
	}

	objRelData := &readutil.ObjListRelData{
		NeedFirstEmpty: needUncommited,
		Rsp:            rangesParam.Rsp,
		PState:         part,
	}

	if needUncommited {
		objRelData.TotalBlocks = 1 // first empty block
		uncommittedObjects, _ := tbl.collectUnCommittedDataObjs(rangesParam.TxnOffset)
		for i := range uncommittedObjects {
			objRelData.AppendObj(&uncommittedObjects[i])
		}
	}

	// get the table's snapshot
	if !(rangesParam.Policy&engine.Policy_CollectCommittedData != 0) {
		part = nil
	}

	if err = ForeachSnapshotObjects(
		snapshot,
		func(obj objectio.ObjectEntry, isCommitted bool) (err2 error) {
			//if need to shuffle objects
			if plan2.ShouldSkipObjByShuffle(rangesParam.Rsp, &obj.ObjectStats) {
				return
			}
			objRelData.AppendObj(&obj.ObjectStats)
			return
		},
		part, nil, nil...); err != nil {
		return nil, err
	}

	data = objRelData
	return
}

func (tbl *txnTable) doRanges(ctx context.Context, rangesParam engine.RangesParam) (data engine.RelData, err error) {
	sid := tbl.proc.Load().GetService()
	start := time.Now()
	seq := tbl.db.op.NextSequence()
	snapshot := tbl.db.op.SnapshotTS()

	var part *logtailreplay.PartitionState
	var uncommittedObjects []objectio.ObjectStats
	blocks := objectio.PreAllocBlockInfoSlice(rangesParam.PreAllocBlocks)
	if rangesParam.Policy&engine.Policy_CollectCommittedInmemData != 0 ||
		rangesParam.Policy&engine.Policy_CollectUncommittedInmemData != 0 {
		blocks.AppendBlockInfo(&objectio.EmptyBlockInfo)
	}

	trace.GetService(sid).AddTxnDurationAction(
		tbl.db.op,
		client.RangesEvent,
		seq,
		tbl.tableId,
		0,
		nil)

	defer func() {
		cost := time.Since(start)

		var (
			step, slowStep uint64
		)

		rangesLen := blocks.Len()
		if rangesLen < 5 {
			step = uint64(1)
		} else if rangesLen < 10 {
			step = uint64(5)
		} else if rangesLen < 30 {
			step = uint64(10)
		} else {
			slowStep = uint64(1)
		}
		tbl.enableLogFilterExpr.Store(false)
		if traceFilterExprInterval.Add(step) >= 10000000 {
			traceFilterExprInterval.Store(0)
			tbl.enableLogFilterExpr.Store(true)
		}
		if traceFilterExprInterval2.Add(slowStep) >= 500 {
			traceFilterExprInterval2.Store(0)
			tbl.enableLogFilterExpr.Store(true)
		}

		if rangesLen >= 100 {
			tbl.enableLogFilterExpr.Store(true)
		}

		if ok, _ := objectio.RangesLogInjected(tbl.db.databaseName, tbl.tableDef.Name); ok ||
			err != nil ||
			tbl.enableLogFilterExpr.Load() ||
			cost > 5*time.Second {
			logutil.Info(
				"txn.table.ranges.log",
				zap.String("name", tbl.tableDef.Name),
				zap.String("exprs", plan2.FormatExprs(
					rangesParam.BlockFilters, plan2.FormatOption{
						ExpandVec: false,
						MaxDepth:  5,
					},
				)),
				zap.Uint64("tbl-id", tbl.tableId),
				zap.String("txn", tbl.db.op.Txn().DebugString()),
				zap.Int("blocks", blocks.Len()),
				zap.String("ps", fmt.Sprintf("%p", part)),
				zap.Duration("cost", cost),
				zap.Error(err),
			)
		}

		trace.GetService(sid).AddTxnAction(
			tbl.db.op,
			client.RangesEvent,
			seq,
			tbl.tableId,
			int64(blocks.Len()),
			"blocks",
			err)

		trace.GetService(sid).AddTxnDurationAction(
			tbl.db.op,
			client.RangesEvent,
			seq,
			tbl.tableId,
			cost,
			err)

		v2.TxnTableRangeDurationHistogram.Observe(cost.Seconds())
		if err != nil {
			logutil.Errorf("txn: %s, error: %v", tbl.db.op.Txn().DebugString(), err)
		}
	}()

	if rangesParam.Policy&engine.Policy_CollectUncommittedPersistedData != 0 {
		uncommittedObjects, _ = tbl.collectUnCommittedDataObjs(rangesParam.TxnOffset)
	}

	// get the table's snapshot
	if rangesParam.Policy&engine.Policy_CollectCommittedPersistedData != 0 {
		if part, err = tbl.getPartitionStateAt(ctx, snapshot); err != nil {
			return
		}
	}

	if err = tbl.rangesOnePart(
		ctx,
		part,
		snapshot,
		tbl.GetTableDef(ctx),
		rangesParam,
		&blocks,
		tbl.proc.Load(),
		uncommittedObjects,
	); err != nil {
		return
	}

	if part == nil {
		if part, err = tbl.getPartitionStateAt(ctx, snapshot); err != nil {
			return
		}
	}

	blklist := readutil.NewBlockListRelationData(
		0,
		readutil.WithPartitionState(part))
	blklist.SetBlockList(blocks)
	data = blklist

	return
}

// txn can read :
//  1. snapshot data:
//      1>. committed block data resides in S3.
//      2>. partition state data resides in memory. read by partitionReader.

//      deletes(rowids) for committed block exist in the following four places:
//      1. in delta location formed by TN writing S3. read by blockReader.
//      2. in CN's partition state, read by partitionReader.
//  	3. in txn's workspace(txn.writes) being deleted by txn, read by partitionReader.
//  	4. in delta location being deleted through CN writing S3, read by blockMergeReader.

//  2. data in txn's workspace:
//     1>.Raw batch data resides in txn.writes,read by partitionReader.
//     2>.CN blocks resides in S3, read by blockReader.

var slowPathCounter atomic.Int64

// rangesOnePart collect blocks which are visible to this txn,
// include committed blocks and uncommitted blocks by CN writing S3.
// notice that only clean blocks can be distributed into remote CNs.
func (tbl *txnTable) rangesOnePart(
	ctx context.Context,
	state *logtailreplay.PartitionState, // snapshot state of this transaction
	snapshot timestamp.Timestamp,
	tableDef *plan.TableDef,
	rangesParam engine.RangesParam,
	outBlocks *objectio.BlockInfoSlice, // output marshaled block list after filtering
	proc *process.Process,
	uncommittedObjects []objectio.ObjectStats,
) (err error) {
	var done bool

	if done, err = readutil.TryFastFilterBlocksWithZone(
		ctx,
		snapshot,
		tableDef,
		rangesParam,
		state,
		nil,
		uncommittedObjects,
		outBlocks,
		tbl.PrefetchAllMeta,
		tbl.getTxn().engine.fs,
		proc.GetSessionInfo().TimeZone,
	); err != nil {
		return err
	} else if done {
		return nil
	}

	if slowPathCounter.Add(1) >= 1000 {
		slowPathCounter.Store(0)
		logutil.Info(
			"SLOW-RANGES:",
			zap.String("table", tbl.tableDef.Name),
			zap.String("exprs", plan2.FormatExprs(
				rangesParam.BlockFilters,
				plan2.FormatOption{
					ExpandVec:       true,
					ExpandVecMaxLen: 2,
					MaxDepth:        5,
				},
			)),
		)
	}

	hasFoldExpr := plan2.HasFoldExprForList(rangesParam.BlockFilters)
	if hasFoldExpr {
		rangesParam.BlockFilters = nil
	}

	var (
		objMeta    objectio.ObjectMeta
		zms        []objectio.ZoneMap
		vecs       []*vector.Vector
		skipObj    bool
		auxIdCnt   int32
		loadObjCnt uint32
		s3BlkCnt   uint32
	)

	defer func() {
		for i := range vecs {
			if vecs[i] != nil {
				vecs[i].Free(proc.Mp())
			}
		}
	}()

	// check if expr is monotonic, if not, we can skip evaluating expr for each block
	for _, expr := range rangesParam.BlockFilters {
		auxIdCnt += plan2.AssignAuxIdForExpr(expr, auxIdCnt)
	}

	columnMap := make(map[int]int)
	if auxIdCnt > 0 {
		zms = make([]objectio.ZoneMap, auxIdCnt)
		vecs = make([]*vector.Vector, auxIdCnt)
		plan2.GetColumnMapByExprs(rangesParam.BlockFilters, tableDef, columnMap)
	}

	errCtx := errutil.ContextWithNoReport(ctx, true)

	if err = ForeachSnapshotObjects(
		snapshot,
		func(obj objectio.ObjectEntry, isCommitted bool) (err2 error) {
			if err2 = context.Cause(ctx); err2 != nil {
				return
			}
			// Only the local workspace enumerates uncommitted objects; remote CNs cannot take ownership.
			if isCommitted && plan2.ShouldSkipObjByShuffle(rangesParam.Rsp, &obj.ObjectStats) {
				return
			}
			var meta objectio.ObjectDataMeta
			skipObj = false

			s3BlkCnt += obj.BlkCnt()
			if auxIdCnt > 0 {
				location := obj.ObjectLocation()
				loadObjCnt++
				if objMeta, err2 = objectio.FastLoadObjectMeta(
					errCtx, &location, false, tbl.getTxn().engine.fs,
				); err2 != nil {
					return
				}

				meta = objMeta.MustDataMeta()

				// here we only eval expr on the object meta if it has more than one blocks
				if meta.BlockCount() > 2 {
					for _, expr := range rangesParam.BlockFilters {
						if !colexec.EvaluateFilterByZoneMap(
							errCtx, proc, expr, meta, columnMap, zms, vecs,
						) {
							skipObj = true
							break
						}
					}
				}
			}
			if skipObj {
				return
			}

			if obj.Rows() == 0 && meta.IsEmpty() {
				loadObjCnt++
				location := obj.ObjectLocation()
				if objMeta, err2 = objectio.FastLoadObjectMeta(
					errCtx, &location, false, tbl.getTxn().engine.fs,
				); err2 != nil {
					return
				}
				meta = objMeta.MustDataMeta()
			}

			objectio.ForeachBlkInObjStatsList(true, meta, func(blk objectio.BlockInfo, blkMeta objectio.BlockObject) bool {
				skipBlk := false

				if auxIdCnt > 0 {
					// eval filter expr on the block
					for _, expr := range rangesParam.BlockFilters {
						if !colexec.EvaluateFilterByZoneMap(errCtx, proc, expr, blkMeta, columnMap, zms, vecs) {
							skipBlk = true
							break
						}
					}

					// if the block is not needed, skip it
					if skipBlk {
						return true
					}
				}

				blk.SetFlagByObjStats(&obj.ObjectStats)

				if err2 = rangesParam.AppendBlockInfo(outBlocks, &blk); err2 != nil {
					return false
				}

				return true

			},
				obj.ObjectStats,
			)
			return
		},
		state,
		nil,
		uncommittedObjects...,
	); err != nil {
		return
	}

	bhit, btotal := outBlocks.Len()-1, int(s3BlkCnt)
	if btotal > 0 {
		v2.TxnRangesSlowPathLoadObjCntHistogram.Observe(float64(loadObjCnt))
		v2.TxnRangesSlowPathSelectedBlockCntHistogram.Observe(float64(bhit))
		v2.TxnRangesSlowPathBlockSelectivityHistogram.Observe(float64(bhit) / float64(btotal))
	}
	return
}

// Parameters:
//   - txnOffset: Transaction writes offset used to specify the starting position for reading data.
//   - typ: Transaction write entry type to collect object stats from.
func (tbl *txnTable) collectUnCommittedObjStats(
	txnOffset int,
	typ int,
) ([]objectio.ObjectStats, map[objectio.ObjectNameShort]struct{}) {
	var unCommittedObjects []objectio.ObjectStats
	unCommittedObjNames := make(map[objectio.ObjectNameShort]struct{})

	if tbl.db.op.IsSnapOp() {
		txnOffset = tbl.getTxn().GetSnapshotWriteOffset()
	}
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			stats := objectio.ObjectStats{}
			if entry.typ != typ ||
				entry.bat == nil ||
				entry.bat.IsEmpty() {
				return
			}

			// Data and tombstone write batches do not have to place object stats
			// at the same column offset.
			statsIdx := slices.Index(entry.bat.Attrs, catalog.ObjectMeta_ObjectStats)
			if statsIdx == -1 {
				return
			}

			for i := 0; i < entry.bat.Vecs[statsIdx].Length(); i++ {
				stats.UnMarshal(entry.bat.Vecs[statsIdx].GetBytesAt(i))
				unCommittedObjects = append(unCommittedObjects, stats)
				unCommittedObjNames[*stats.ObjectShortName()] = struct{}{}
			}
		})

	return unCommittedObjects, unCommittedObjNames
}

func (tbl *txnTable) collectUnCommittedDataObjs(txnOffset int) ([]objectio.ObjectStats, map[objectio.ObjectNameShort]struct{}) {
	return tbl.collectUnCommittedObjStats(txnOffset, INSERT)
}

func (tbl *txnTable) collectUnCommittedTombstoneObjs(txnOffset int) ([]objectio.ObjectStats, map[objectio.ObjectNameShort]struct{}) {
	return tbl.collectUnCommittedObjStats(txnOffset, DELETE)
}

// the return defs has no rowid column
// internalDefs reconstructs a private internal view without changing source state.
func (tbl *txnTable) internalDefs() ([]engine.TableDef, error) {
	if !tbl.source.Valid() {
		return tbl.defs, nil
	}
	item := &cache.TableItem{Comment: tbl.comment, ViewDef: tbl.viewdef, Partitioned: tbl.partitioned, Partition: tbl.partition, Kind: tbl.relKind, CreateSql: tbl.createSql, ExtraInfo: tbl.extraInfo}
	return tbl.source.EngineDefs(item)
}

// ValidatedCatalogKind returns the kind used by TableDefs when the published
// schema has already validated the constraint stream.
func (tbl *txnTable) ValidatedCatalogKind() (string, bool) {
	return tbl.relKind, tbl.source.Valid()
}

func (tbl *txnTable) TableDefs(ctx context.Context) ([]engine.TableDef, error) {
	//return tbl.defs, nil
	// I don't understand why the logic now is not to get all the tableDef. Don't understand.
	// copy from tae's logic
	defs := make([]engine.TableDef, 0, len(tbl.defs))
	defs = append(defs, &engine.VersionDef{Version: tbl.version})
	if tbl.comment != "" {
		commentDef := new(engine.CommentDef)
		commentDef.Comment = tbl.comment
		defs = append(defs, commentDef)
	}
	if tbl.partitioned > 0 || tbl.partition != "" {
		partitionDef := new(engine.PartitionDef)
		partitionDef.Partitioned = tbl.partitioned
		partitionDef.Partition = tbl.partition
		defs = append(defs, partitionDef)
	}

	if tbl.viewdef != "" {
		viewDef := new(engine.ViewDef)
		viewDef.View = tbl.viewdef
		defs = append(defs, viewDef)
	}
	wire := tbl.constraint
	if tbl.source.Valid() {
		wire = tbl.source.ConstraintBytes()
	}
	if len(wire) > 0 {
		c := &engine.ConstraintDef{}
		err := c.UnmarshalBinary(wire)
		if err != nil {
			return nil, err
		}
		defs = append(defs, c)
	}
	if tbl.source.Valid() {
		for _, attr := range tbl.source.Columns(false) {
			if !objectio.IsPhysicalAddr(attr.Name) {
				defs = append(defs, &engine.AttributeDef{Attr: *attr})
			}
		}
	} else {
		for _, def := range tbl.defs {
			if attr, ok := def.(*engine.AttributeDef); ok {
				if !objectio.IsPhysicalAddr(attr.Attr.Name) {
					copyAttr := *attr
					copyAttr.Attr = cloneTableAttribute(attr.Attr)
					defs = append(defs, &copyAttr)
				}
			}
		}
	}
	pro := new(engine.PropertiesDef)
	pro.Properties = append(pro.Properties, engine.Property{
		Key:   catalog.SystemRelAttr_Kind,
		Value: string(tbl.relKind),
	})
	if tbl.createSql != "" {
		pro.Properties = append(pro.Properties, engine.Property{
			Key:   catalog.SystemRelAttr_CreateSQL,
			Value: tbl.createSql,
		})
	}
	defs = append(defs, pro)
	return defs, nil
}

// cloneTableAttribute isolates mutable expression trees from catalog definitions.
func cloneTableAttribute(attr engine.Attribute) engine.Attribute {
	if attr.Default != nil {
		attr.Default = proto.Clone(attr.Default).(*plan.Default)
	}
	if attr.OnUpdate != nil {
		attr.OnUpdate = proto.Clone(attr.OnUpdate).(*plan.OnUpdate)
	}
	if attr.GeneratedCol != nil {
		attr.GeneratedCol = proto.Clone(attr.GeneratedCol).(*plan.GeneratedCol)
	}
	return attr
}

func (tbl *txnTable) refreshTableDef(ctx context.Context) {
	tbl.tableDef = nil
	tbl.GetTableDef(ctx)
}

func (tbl *txnTable) GetTableDef(ctx context.Context) *plan.TableDef {
	if tbl.tableDef == nil {
		var clusterByDef *plan.ClusterByDef
		var cols []*plan.ColDef
		var defs []*plan.TableDef_DefType
		var properties []*plan.Property
		var TableType string
		var Createsql string
		var viewSql *plan.ViewDef
		var foreignKeys []*plan.ForeignKeyDef
		var primarykey *plan.PrimaryKeyDef
		var indexes []*plan.IndexDef
		var refChildTbls []uint64
		var hasRowId bool
		var partition *plan.Partition

		i := int32(0)
		name2index := make(map[string]int32)
		for _, def := range tbl.defs {
			if attr, ok := def.(*engine.AttributeDef); ok {
				privateAttr := cloneTableAttribute(attr.Attr)
				name := sqlcompat.ToLower(attr.Attr.Name)
				name2index[name] = i
				cols = append(cols, &plan.ColDef{
					ColId:      attr.Attr.ID,
					Name:       name,
					OriginName: attr.Attr.Name,
					Typ: plan.Type{
						Id:            int32(attr.Attr.Type.Oid),
						Width:         attr.Attr.Type.Width,
						Scale:         attr.Attr.Type.Scale,
						AutoIncr:      attr.Attr.AutoIncrement,
						Table:         tbl.tableName,
						NotNullable:   attr.Attr.Default != nil && !attr.Attr.Default.NullAbility,
						Enumvalues:    attr.Attr.EnumVlaues,
						EnumEncoding:  vector.TypeToProtoType(attr.Attr.Type).EnumEncoding,
						EnumCollation: attr.Attr.Type.GetEnumCollation(),
					},
					Primary:      attr.Attr.Primary,
					Default:      privateAttr.Default,
					OnUpdate:     privateAttr.OnUpdate,
					Comment:      attr.Attr.Comment,
					GeneratedCol: privateAttr.GeneratedCol,
					ClusterBy:    attr.Attr.ClusterBy,
					Hidden:       attr.Attr.IsHidden,
					Seqnum:       uint32(attr.Attr.Seqnum),
				})
				if attr.Attr.ClusterBy {
					clusterByDef = &plan.ClusterByDef{
						Name: name,
					}
				}
				if objectio.IsPhysicalAddr(attr.Attr.Name) {
					hasRowId = true
				}
				i++
			}
		}

		if tbl.comment != "" {
			properties = append(properties, &plan.Property{
				Key:   catalog.SystemRelAttr_Comment,
				Value: tbl.comment,
			})
		}

		if tbl.partitioned > 0 {
			partition = &plan.Partition{}
			err := partition.Unmarshal(([]byte)(tbl.partition))
			if err != nil {
				//panic(fmt.Sprintf("cannot unmarshal partition metadata information: %s", err))
				return nil
			}
		}

		if tbl.viewdef != "" {
			viewSql = &plan.ViewDef{
				View: tbl.viewdef,
			}
		}

		if len(tbl.constraint) > 0 {
			c := &engine.ConstraintDef{}
			err := c.UnmarshalBinary(tbl.constraint)
			if err != nil {
				//panic(fmt.Sprintf("cannot unmarshal table constraint information: %s", err))
				return nil
			}
			for _, ct := range c.Cts {
				switch k := ct.(type) {
				case *engine.IndexDef:
					indexes = k.Indexes
				case *engine.ForeignKeyDef:
					foreignKeys = k.Fkeys
				case *engine.RefChildTableDef:
					refChildTbls = k.Tables
				case *engine.PrimaryKeyDef:
					primarykey = k.Pkey
				case *engine.StreamConfigsDef:
					properties = catalog.AppendStreamConfigProperties(properties, k.Configs)
				}
			}
		}

		properties = append(properties, &plan.Property{
			Key:   catalog.SystemRelAttr_Kind,
			Value: tbl.relKind,
		})
		TableType = tbl.relKind

		if tbl.createSql != "" {
			properties = append(properties, &plan.Property{
				Key:   catalog.SystemRelAttr_CreateSQL,
				Value: tbl.createSql,
			})
			Createsql = tbl.createSql
		}

		if len(properties) > 0 {
			defs = append(defs, &plan.TableDef_DefType{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: properties,
					},
				},
			})
		}

		if primarykey != nil && primarykey.PkeyColName == catalog.CPrimaryKeyColName {
			primarykey.CompPkeyCol = plan2.GetColDefFromTable(cols, catalog.CPrimaryKeyColName)
		}
		if clusterByDef != nil && util.JudgeIsCompositeClusterByColumn(clusterByDef.Name) {
			clusterByDef.CompCbkeyCol = plan2.GetColDefFromTable(cols, clusterByDef.Name)
		}
		if !hasRowId {
			rowIdCol := plan2.MakeRowIdColDef()
			cols = append(cols, rowIdCol)
			name2index[catalog.Row_ID] = int32(len(cols) - 1)
		}

		// IsTemporary is session state, not a projection of the durable marker.
		// The compiler sets it only after resolving a session's temporary alias.
		tbl.tableDef = &plan.TableDef{
			TblId:         tbl.tableId,
			Name:          tbl.tableName,
			DbName:        tbl.db.databaseName,
			Cols:          cols,
			Name2ColIndex: name2index,
			Defs:          defs,
			TableType:     TableType,
			Createsql:     Createsql,
			Pkey:          primarykey,
			ViewSql:       viewSql,
			Fkeys:         foreignKeys,
			RefChildTbls:  refChildTbls,
			ClusterBy:     clusterByDef,
			Indexes:       indexes,
			Version:       tbl.version,
			DbId:          tbl.GetDBID(ctx),
			Partition:     partition,
			LogicalId:     tbl.logicalId,
		}
		if tbl.extraInfo != nil {
			tbl.tableDef.FeatureFlag = tbl.extraInfo.FeatureFlag
			tbl.tableDef.AutoIncrOffset = tbl.extraInfo.AutoIncrOffset
			tbl.tableDef.AutoIncrEpoch = tbl.extraInfo.AutoIncrEpoch
			tbl.tableDef.DefaultCharset = tbl.extraInfo.DefaultCharset
			tbl.tableDef.EnumUnsupportedDefault = tbl.extraInfo.EnumUnsupportedDefault
			tbl.tableDef.Checks = tbl.extraInfo.Checks
			for _, name := range tbl.extraInfo.NotEnforcedChecks {
				tbl.tableDef.SetCheckEnforced(name, false)
			}
		}
	}
	return tbl.tableDef
}

func (tbl *txnTable) CopyTableDef(ctx context.Context) *plan.TableDef {
	tbl.GetTableDef(ctx)
	return plan2.DeepCopyTableDef(tbl.tableDef, true)
}

func (tbl *txnTable) UpdateConstraint(ctx context.Context, c *engine.ConstraintDef) error {
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("cannot update table constraint in snapshot operation")
	}
	ct, err := c.MarshalBinary()
	if err != nil {
		return err
	}
	req := api.NewUpdateConstraintReq(tbl.db.databaseId, tbl.tableId, string(ct))

	return tbl.AlterTable(ctx, c, []*api.AlterTableReq{req})
}

func (tbl *txnTable) isCreatedInTxn(_ context.Context) (bool, error) {
	// test or mo_table_stats
	if tbl.fake {
		return false, nil
	}

	if tbl.remoteWorkspace {
		return tbl.createdInTxn, nil
	}

	if tbl.db.op.IsSnapOp() || catalog.IsSystemTable(tbl.tableId) {
		// if the operation is snapshot read, isCreatedInTxn can not be called by AlterTable
		// So if the snapshot read want to subcribe logtail tail, let it go ahead.
		return false, nil
	}

	return tbl.db.getTxn().tableOps.existCreatedInTxn(tbl.tableId), nil

}

func (tbl *txnTable) CreatedInCurrentTxn(ctx context.Context) (bool, error) {
	if tbl == nil {
		return false, nil
	}
	return tbl.isCreatedInTxn(ctx)
}

func validateAutoIncrEpochAdvance(current uint32, advances uint64) error {
	if uint64(current)+advances > math.MaxUint32 {
		return moerr.NewInternalErrorNoCtx("AUTO_INCREMENT epoch exhausted")
	}
	return nil
}

func renameColumnAdvancesAutoIncrEpoch(tableDef *plan.TableDef, req *api.AlterTableReq) bool {
	if tableDef == nil || req.GetRenameCol() == nil {
		return false
	}
	rename := req.GetRenameCol()
	for _, col := range tableDef.Cols {
		if col != nil && col.Seqnum == rename.SequenceNum && col.Typ.AutoIncr {
			return true
		}
	}
	return false
}

func (tbl *txnTable) AlterTable(ctx context.Context, c *engine.ConstraintDef, reqs []*api.AlterTableReq) error {
	return tbl.alterTable(ctx, c, reqs, tbl.owner)
}

// RenameAsReplacement publishes a private replica using the original relation from the DDL transaction.
func (tbl *txnTable) RenameAsReplacement(ctx context.Context, source engine.Relation) error {
	original := unwrapTxnTable(source)
	if original == nil {
		return moerr.NewInternalErrorf(ctx, "ALTER COPY requires a disttae source relation, got %T", source)
	}
	if original.accountId != tbl.accountId || original.db.databaseId != tbl.db.databaseId || original.getTxn() != tbl.getTxn() {
		return moerr.NewInternalError(ctx, "ALTER COPY source and replacement must belong to the same database and transaction")
	}
	req := api.NewRenameTableReq(tbl.db.databaseId, tbl.tableId, tbl.tableName, original.tableName)
	return tbl.alterTable(ctx, nil, []*api.AlterTableReq{req}, original.owner)
}

func (tbl *txnTable) alterTable(ctx context.Context, c *engine.ConstraintDef, reqs []*api.AlterTableReq, owner uint32) error {
	// AlterTale Inplace do not touch columns, we don't use NextSeqNum at the moment.
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("cannot alter table in snapshot operation")
	}
	// Prepare the complete transaction-owned state before any DDL mutation.
	oldSource := tbl.source
	oldPlanner := tbl.tableDef
	tableDef := tbl.GetTableDef(ctx)
	var autoIncrEpochAdvances uint64
	for _, req := range reqs {
		switch req.GetKind() {
		case api.AlterKind_UpdateAutoIncrement:
			autoIncrEpochAdvances++
		case api.AlterKind_RenameColumn:
			if renameColumnAdvancesAutoIncrEpoch(tableDef, req) {
				autoIncrEpochAdvances++
			}
		}
	}
	if err := validateAutoIncrEpochAdvance(tbl.extraInfo.AutoIncrEpoch, autoIncrEpochAdvances); err != nil {
		return err
	}
	if oldSource.Valid() {
		defs, err := tbl.internalDefs()
		if err != nil {
			return err
		}
		tbl.defs = defs
		tbl.constraint = oldSource.ConstraintBytes()
		tbl.source = cache.SchemaSource{}
	}
	var err error
	var checkCstr []byte
	oldTableName := tbl.tableName
	oldOwner := tbl.owner
	olddefs := tbl.defs
	oldVersion := tbl.version
	oldPart := tbl.partitioned
	oldPartInfo := tbl.partition
	oldComment := tbl.comment
	oldConstraint := tbl.constraint
	oldExtra := tbl.extraInfo
	oldAutoIncrOffset := tbl.extraInfo.AutoIncrOffset
	oldAutoIncrEpoch := tbl.extraInfo.AutoIncrEpoch
	oldTruncateOriginTableID := tbl.extraInfo.TruncateOriginTableId
	// The fact that the tableDef brought by alter requests can appended to the tail of original defs presupposes:
	// 1. late arriving tableDef will overwrite the existing tableDef
	// 2. any TableDef about columns, like AttritebuteDef, PrimaryKeyDef, or CluterbyDef do not change, ensuring genColumnsFromDefs works well
	appendDef := make([]engine.TableDef, 0)

	txn := tbl.getTxn()
	restore := func() {
		tbl.owner = oldOwner
		for _, req := range reqs {
			switch req.GetKind() {
			case api.AlterKind_AddPartition:
				tbl.partitioned = oldPart
				tbl.partition = oldPartInfo
			case api.AlterKind_UpdateComment:
				tbl.comment = oldComment
			case api.AlterKind_UpdateConstraint:
				tbl.constraint = oldConstraint
				tbl.extraInfo = oldExtra
			case api.AlterKind_RenameTable:
				tbl.tableName = oldTableName
			case api.AlterKind_ReplaceDef:
				// Rollback for ReplaceDef is handled by restoring defs
			case api.AlterKind_RenameColumn:
				// RenameColumn takes effect in form of ReplaceDef.
				if renameColumnAdvancesAutoIncrEpoch(tableDef, req) {
					tbl.extraInfo.AutoIncrEpoch = oldAutoIncrEpoch
				}
			case api.AlterKind_UpdateAutoIncrement:
				tbl.extraInfo.AutoIncrOffset = oldAutoIncrOffset
				tbl.extraInfo.AutoIncrEpoch = oldAutoIncrEpoch
			}
		}
		tbl.extraInfo.TruncateOriginTableId = oldTruncateOriginTableID
		tbl.source = oldSource
		if oldSource.Valid() {
			tbl.defs = nil
			tbl.constraint = nil
			tbl.version = oldVersion
			tbl.tableDef = oldPlanner
			return
		}
		tbl.defs = olddefs
		tbl.constraint = oldConstraint
		tbl.version = oldVersion
		tbl.tableDef = nil
		tbl.GetTableDef(ctx)
	}
	txn.Lock()
	txn.restoreTxnTableFunc = append(txn.restoreTxnTableFunc, restore)
	txn.Unlock()

	// update tbl properties and reconstruct supplement TableDef
	var hasReplaceDef, hasRenameTable bool
	var replaceDefReq *api.AlterTableReq
	renameColMap := make(map[string]string)
	for _, req := range reqs {
		switch req.GetKind() {
		case api.AlterKind_AddPartition:
			// TODO: reimplement partition
		case api.AlterKind_UpdateComment:
			tbl.comment = req.GetUpdateComment().Comment
			appendDef = append(appendDef, &engine.CommentDef{Comment: tbl.comment})
		case api.AlterKind_UpdateConstraint:
			// do not modify, leave it to marshaling `c`
			checkCstr = req.GetUpdateCstr().Constraints
			if checks := req.GetUpdateCstr().Checks; len(checks) > 0 {
				// The catalog cache may still reference the old schema.
				extra := *tbl.extraInfo
				extra.Checks = make([]*plan.CheckDef, len(checks))
				for i, check := range checks {
					if check != nil {
						extra.Checks[i] = proto.Clone(check).(*plan.CheckDef)
					}
				}
				extra.NotEnforcedChecks = slices.Clone(req.GetUpdateCstr().NotEnforcedChecks)
				tbl.extraInfo = &extra
			} else if names := req.GetUpdateCstr().NotEnforcedChecks; len(names) > 0 {
				extra := *tbl.extraInfo
				extra.NotEnforcedChecks = slices.Clone(names)
				tbl.extraInfo = &extra
			}
			if c == nil {
				panic("mismatch cstr AlterTable")
			}
			appendDef = append(appendDef, c)
		case api.AlterKind_RenameTable:
			hasRenameTable = true
			tbl.tableName = req.GetRenameTable().NewName
		case api.AlterKind_ReplaceDef:
			hasReplaceDef = true
			replaceDefReq = req
		case api.AlterKind_RenameColumn:
			hasReplaceDef = true
			re := req.GetRenameCol()
			renameColMap[re.OldName] = re.NewName
			if renameColumnAdvancesAutoIncrEpoch(tableDef, req) {
				tbl.extraInfo.AutoIncrEpoch++
			}
		case api.AlterKind_UpdateAutoIncrement:
			tbl.extraInfo.AutoIncrOffset = req.GetUpdateAutoIncrement().GetOffset()
			tbl.extraInfo.AutoIncrEpoch++
			req.GetUpdateAutoIncrement().Epoch = tbl.extraInfo.AutoIncrEpoch
		default:
			panic("not supported")
		}
	}

	if c != nil {
		if tbl.constraint, err = c.MarshalBinary(); err != nil {
			return err
		}
	}

	if len(checkCstr) > 0 && !bytes.Equal(tbl.constraint, checkCstr) {
		panic("not equal cstr")
	}

	var baseDefs []engine.TableDef
	// update TableDef
	if hasReplaceDef {
		// When ReplaceDef exists, replace the entire table definition
		replaceDef := replaceDefReq.GetReplaceDef()
		baseDefs, _, _ = engine.PlanDefsToExeDefs(replaceDef.Def)
		baseDefs = append(baseDefs, engine.PlanColsToExeCols(replaceDef.Def.Cols)...)
	} else {
		baseDefs = append([]engine.TableDef{}, tbl.defs...)
	}

	// 0. check if the table is created in txn.
	// For a table created in txn, alter means to recreate table and put relating dml/alter batch behind the new create batch.
	// For a normal table, alter means sending Alter request to TN, no creating command, and no dropping command.
	createdInTxn, err := tbl.isCreatedInTxn(ctx)
	if err != nil {
		return err
	}
	if !createdInTxn {
		tbl.version += 1
		appendDef = append(appendDef, &engine.VersionDef{Version: tbl.version})
		// For normal Alter, send Alter request to TN
		reqPayload := make([][]byte, 0, len(reqs))
		for _, req := range reqs {
			if req.GetKind() == api.AlterKind_ReplaceDef {
				// ReplaceDef works only in CN, do not send it to TN
				continue
			}
			payload, err := req.Marshal()
			if err != nil {
				return err
			}
			reqPayload = append(reqPayload, payload)
		}
		bat, err := catalog.GenTableAlterTuple(reqPayload, txn.proc.Mp())
		if err != nil {
			return err
		}
		if _, err = txn.WriteBatch(ALTER, "", tbl.accountId, tbl.db.databaseId, tbl.tableId,
			tbl.db.databaseName, tbl.tableName, bat, txn.tnStores[0]); err != nil {
			bat.Clean(txn.proc.Mp())
			return err
		}
	}

	//------------------------------------------------------------------------------------------------------------------
	// 1. delete old table metadata
	if err := tbl.db.deleteTable(ctx, oldTableName, true, !createdInTxn); err != nil {
		return err
	}

	// An ALTER of a table created in this transaction may leave its schema
	// version unchanged. End its truncate chain on column changes or a rename.
	// Internal constraint updates during CREATE do preserve column identities.
	if hasReplaceDef || hasRenameTable {
		tbl.extraInfo.TruncateOriginTableId = 0
	}
	// update table defs after deleting old table metadata
	tbl.defs = append(baseDefs, appendDef...)
	tbl.refreshTableDef(ctx)

	ctx = context.WithValue(ctx, defines.LogicalIdKey{}, tbl.logicalId)

	//------------------------------------------------------------------------------------------------------------------
	// 2. insert new table metadata
	if err := tbl.db.createWithID(ctx, tbl.tableName, tbl.tableId, owner, tbl.defs, !createdInTxn, tbl.extraInfo); err != nil {
		return err
	}
	tbl.owner = owner
	if createdInTxn {
		// 3. adjust writes for the table
		txn.Lock()
		defer txn.Unlock()
		return txn.transferWorkspaceWritesForAlterLocked(tbl.tableId, tbl.tableName, renameColMap, oldAutoIncrEpoch, tbl.extraInfo.AutoIncrEpoch)
	}

	return nil
}

func (tbl *txnTable) TableColumns(ctx context.Context) ([]*engine.Attribute, error) {
	if tbl.source.Valid() {
		return tbl.source.Columns(false), nil
	}
	var attrs []*engine.Attribute
	for _, def := range tbl.defs {
		if attr, ok := def.(*engine.AttributeDef); ok {
			copyAttr := cloneTableAttribute(attr.Attr)
			attrs = append(attrs, &copyAttr)
		}
	}
	return attrs, nil
}

func (tbl *txnTable) GetPrimaryKeys(ctx context.Context) ([]*engine.Attribute, error) {
	if tbl.source.Valid() {
		return tbl.source.Columns(true), nil
	}
	attrs := make([]*engine.Attribute, 0, 1)
	for _, def := range tbl.defs {
		if attr, ok := def.(*engine.AttributeDef); ok {
			if attr.Attr.Primary {
				copyAttr := cloneTableAttribute(attr.Attr)
				attrs = append(attrs, &copyAttr)
			}
		}
	}
	return attrs, nil
}

func (tbl *txnTable) Write(ctx context.Context, bat *batch.Batch) error {
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("write operation is not allowed in snapshot transaction")
	}
	if bat == nil || bat.RowCount() == 0 {
		return nil
	}
	// for writing S3 Block
	if bat.Attrs[0] == catalog.BlockMeta_BlockInfo {
		tbl.getTxn().hasS3Op.Store(true)
		//bocks maybe come from different S3 object, here we just need to make sure fileName is not Nil.
		fileName := objectio.DecodeBlockInfo(bat.Vecs[0].GetBytesAt(0)).MetaLocation().Name().String()
		return tbl.getTxn().writeFileWithAutoIncrEpoch(
			INSERT,
			tbl.accountId,
			tbl.db.databaseId,
			tbl.tableId,
			tbl.db.databaseName,
			tbl.tableName,
			fileName,
			bat,
			tbl.getTxn().tnStores[0], tbl.extraInfo.AutoIncrEpoch)
	}
	if bat.RowCount() > objectio.BlockMaxRows {
		txn := tbl.getTxn()
		if err := txn.writeMultiBlockInsert(ctx, Entry{
			typ: INSERT, accountId: tbl.accountId, databaseId: tbl.db.databaseId,
			tableId: tbl.tableId, databaseName: tbl.db.databaseName, tableName: tbl.tableName,
			bat: bat, tnStore: txn.tnStores[0],
			autoIncrEpoch: tbl.extraInfo.AutoIncrEpoch, autoIncrEpochKnown: true,
		}); err != nil {
			return err
		}
		return txn.dumpBatch(ctx, txn.GetSnapshotWriteOffset())
	}
	ibat, err := util.CopyBatch(bat, tbl.getTxn().proc)
	if err != nil {
		return err
	}
	if _, err := tbl.getTxn().writeBatchWithAutoIncrEpoch(
		ctx,
		INSERT,
		"",
		tbl.accountId,
		tbl.db.databaseId,
		tbl.tableId,
		tbl.db.databaseName,
		tbl.tableName,
		ibat,
		tbl.getTxn().tnStores[0],
		tbl.extraInfo.AutoIncrEpoch,
	); err != nil {
		ibat.Clean(tbl.getTxn().proc.Mp())
		return err
	}
	return tbl.getTxn().dumpBatch(ctx, tbl.getTxn().GetSnapshotWriteOffset())
}

func (tbl *txnTable) ensureSeqnumsAndTypesExpectRowid() {
	if tbl.seqnums != nil && tbl.typs != nil {
		return
	}
	n := len(tbl.tableDef.Cols) - 1
	idxs := make([]uint16, 0, n)
	typs := make([]types.Type, 0, n)
	for i := 0; i < len(tbl.tableDef.Cols)-1; i++ {
		col := tbl.tableDef.Cols[i]
		idxs = append(idxs, uint16(col.Seqnum))
		typs = append(typs, vector.ProtoTypeToType(col.Typ))
	}
	tbl.seqnums = idxs
	tbl.typs = typs
}

// objectTombstones snapshots the logical table's files that may delete rows of
// this object. The workspace index lock is released before reading any files.
func (t *workspaceFlushedTombstones) objectTombstones(tableID uint64, objectID *objectio.ObjectId) []objectio.ObjectStats {
	var tombstones []objectio.ObjectStats
	t.forEach(tableID, func(stats objectio.ObjectStats) {
		if stats.SortKeyZoneMap().RowidPrefixEq(objectID[:]) {
			tombstones = append(tombstones, stats)
		}
	})
	return tombstones
}

// mergeTombstoneOffsets applies persisted visibility to the old block ID before
// its surviving rows receive new RowIDs. It leaves the input offsets untouched.
func mergeTombstoneOffsets(
	ctx context.Context,
	fs fileservice.FileService,
	snapshot *types.TS,
	blockID *objectio.Blockid,
	tombstones []objectio.ObjectStats,
	deletes []int64,
	scratch *[]int64,
) ([]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mask := objectio.GetReusableBitmap()
	defer mask.Release()

	next := func() (*objectio.ObjectStats, error) {
		if len(tombstones) == 0 {
			return nil, nil
		}
		stats := &tombstones[0]
		tombstones = tombstones[1:]
		return stats, nil
	}
	if err := ioutil.GetTombstonesByBlockId(ctx, snapshot, blockID, next, &mask, fs); err != nil {
		return nil, err
	}
	if mask.IsEmpty() {
		return deletes, nil
	}
	for _, offset := range deletes {
		mask.Add(uint64(offset))
	}
	offsets := mask.ToI64Array(scratch)
	if scratch != nil {
		*scratch = offsets
	}
	return offsets, nil
}

// rewriteObjectByDeletion transfers its writer and metadata to the caller
// after Sync. Uploads remain owned by the stream until workspace publication.
func (tbl *txnTable) rewriteObjectByDeletion(
	ctx context.Context,
	obj objectio.ObjectStats,
	blockDeletes map[objectio.Blockid][]int64,
	owner *colexec.LocalInsertObjects,
) (_ *colexec.CNS3Writer, _ *batch.Batch, _ string, err error) {
	proc := tbl.proc.Load()
	fs, err := colexec.GetSharedFSFromProc(proc)
	if err != nil {
		return nil, nil, "", err
	}

	txn := tbl.getTxn()
	var tombstones []objectio.ObjectStats
	var snapshot types.TS
	var offsetsScratch []int64
	if txn.isCloneTxn.Load() {
		tombstones = txn.flushedTombstones.objectTombstones(tbl.tableId, obj.ObjectName().ObjectId())
		if len(tombstones) != 0 {
			snapshot = types.TimestampToTS(txn.op.SnapshotTS())
		}
	}

	writer := colexec.NewCNS3DataWriter(
		proc.Mp(), fs, tbl.tableDef, -1, false, ioutil.WithObjectReservation(owner.Reserve),
	)
	handedOff := false
	defer func() {
		if !handedOff {
			if closeErr := writer.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}()

	var rows *batch.Batch
	defer func() {
		if rows != nil {
			rows.Clean(proc.Mp())
		}
	}()

	iter := objectio.NewStatsBlkIter(&obj, nil)
	for iter.Next() {
		blk := iter.Entry()
		deletes := blockDeletes[blk.BlockID]
		if len(tombstones) != 0 {
			deletes, err = mergeTombstoneOffsets(ctx, fs, &snapshot, &blk.BlockID, tombstones, deletes, &offsetsScratch)
			if err != nil {
				return nil, nil, "", err
			}
		}
		slices.Sort(deletes)
		if rows == nil {
			rows = batch.NewWithSize(len(tbl.seqnums))
		}
		rows.CleanOnlyData()
		if err := blockio.CopyBlockData(ctx, blk.MetaLoc[:], deletes, tbl.seqnums, tbl.typs, rows, fs, proc.GetMPool()); err != nil {
			return nil, nil, "", err
		}
		if rows.RowCount() > 0 {
			if err := writer.Write(ctx, rows); err != nil {
				return nil, nil, "", err
			}
		}
	}

	stats, err := writer.Sync(ctx)
	if err != nil {
		return nil, nil, "", err
	}
	meta, err := writer.FillBlockInfoBat()
	if err != nil {
		return nil, nil, "", err
	}
	var fileName string
	if len(stats) != 0 {
		fileName = stats[0].ObjectLocation().String()
	}
	handedOff = true
	return writer, meta, fileName, nil
}

// writeClonedTombstoneRows imports deletes of objects already registered by the
// clone. Ordinary Delete would compact these objects as uncommitted CN writes,
// although clone borrows the committed source objects without rewriting them.
func (tbl *txnTable) writeClonedTombstoneRows(ctx context.Context, bat *batch.Batch) error {
	txn := tbl.getTxn()
	if !txn.isCloneTxn.Load() {
		return moerr.NewInternalErrorNoCtx("clone row deletion requires a clone transaction")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	copy, err := util.CopyBatch(bat, txn.proc)
	if err != nil {
		return err
	}
	release := func() {
		copy.Clean(txn.proc.Mp())
	}
	rows := vector.MustFixedColWithTypeCheck[types.Rowid](copy.Vecs[0])
	selected := make([]int64, 0, len(rows))
	txn.Lock()
	objects := txn.cnObjsSummary[tbl.tableId]
	for i := range rows {
		if _, exists := objects[*rows[i].BorrowObjectID()]; exists {
			selected = append(selected, int64(i))
		}
	}
	txn.Unlock()
	copy.Shrink(selected, false)
	if copy.IsEmpty() {
		release()
		return nil
	}
	return tbl.writeTnPartitionCopy(ctx, copy)
}

func (tbl *txnTable) Delete(
	ctx context.Context, bat *batch.Batch, name string,
) error {
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("delete operation is not allowed in snapshot transaction")
	}
	if ctx == nil {
		return moerr.NewInvalidInputNoCtx("disttae table delete context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var (
		deletionTyp = bat.Attrs[0]
	)

	// this should not happen, just in case slice out of bound
	//if len(bat.Attrs) == 0 {
	//	logutil.Info("deletion bat has empty attr",
	//		zap.String("name", name),
	//		zap.String("bat", common.MoBatchToString(bat, 20)))
	//
	//	if objectio.IsPhysicalAddr(name) {
	//		deletionTyp = name
	//	} else {
	//		typStr := string(name[len(name)-1])
	//		typ, err := strconv.ParseInt(typStr, 10, 64)
	//		if err != nil {
	//			return err
	//		}
	//
	//		if typ == deletion.FlushDeltaLoc {
	//			deletionTyp = catalog.ObjectMeta_ObjectStats
	//		}
	//	}
	//}

	switch deletionTyp {
	case catalog.Row_ID:
		// writeTnPartition prepares an owned delete batch and resolves metadata
		// before the transaction publishes all delete representations together.
		return tbl.writeTnPartition(ctx, bat)

	case catalog.ObjectMeta_ObjectStats:
		tbl.getTxn().hasS3Op.Store(true)
		stats := objectio.ObjectStats(bat.Vecs[0].GetBytesAt(0))
		fileName := stats.ObjectLocation().String()

		// Check if skipTransfer is requested via context (used by CCPR)
		skipTransfer := ctx.Value(defines.SkipTransferKey{}) != nil
		if skipTransfer {
			tbl.getTxn().Lock()
			err := tbl.getTxn().writeFileLockedSkipTransferWithAutoIncrEpoch(DELETE, tbl.accountId, tbl.db.databaseId, tbl.tableId,
				tbl.db.databaseName, tbl.tableName, fileName, bat, tbl.getTxn().tnStores[0], tbl.extraInfo.AutoIncrEpoch)
			tbl.getTxn().Unlock()
			return err
		}

		if err := tbl.getTxn().writeFileWithAutoIncrEpoch(DELETE, tbl.accountId, tbl.db.databaseId, tbl.tableId,
			tbl.db.databaseName, tbl.tableName, fileName, bat, tbl.getTxn().tnStores[0], tbl.extraInfo.AutoIncrEpoch); err != nil {
			return err
		}

		return nil

	default:
		panic(moerr.NewInternalErrorNoCtxf(
			"Unsupport type for table delete %s", common.MoBatchToString(bat, 100)))
	}
}

// SoftDeleteObject soft deletes an object by setting its deleteat timestamp
// This is similar to merge's soft delete mechanism
func (tbl *txnTable) SoftDeleteObject(ctx context.Context, objID *objectio.ObjectId, isTombstone bool) error {
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("soft delete object operation is not allowed in snapshot transaction")
	}

	// Create a batch containing ObjectID for soft delete object
	// Batch structure: one column with ObjectID bytes (18 bytes as binary)
	bat := batch.NewWithSize(1)
	bat.SetAttributes([]string{"object_id"})

	objIDVec := vector.NewVec(types.T_binary.ToType())
	objIDBytes := objID[:]
	if err := vector.AppendBytes(objIDVec, objIDBytes, false, tbl.getTxn().proc.Mp()); err != nil {
		return err
	}
	bat.Vecs[0] = objIDVec
	bat.SetRowCount(1)

	// Create entry with EntrySoftDeleteObject type
	entry := Entry{
		typ:                SOFT_DELETE_OBJECT,
		bat:                bat,
		tnStore:            tbl.getTxn().tnStores[0],
		tableId:            tbl.tableId,
		databaseId:         tbl.db.databaseId,
		tableName:          tbl.tableName,
		databaseName:       tbl.db.databaseName,
		accountId:          tbl.accountId,
		fileName:           makeSoftDeleteFileName(isTombstone),
		autoIncrEpoch:      tbl.extraInfo.AutoIncrEpoch,
		autoIncrEpochKnown: true,
	}

	txn := tbl.getTxn()
	txn.Lock()
	defer txn.Unlock()
	txn.appendWorkspaceEntryLocked(entry)
	return nil
}

func (tbl *txnTable) writeTnPartition(ctx context.Context, bat *batch.Batch) error {
	txn := tbl.getTxn()
	e, err := txn.prepareWriteEntry(ctx, Entry{
		typ: DELETE, accountId: tbl.accountId, databaseId: tbl.db.databaseId,
		tableId: tbl.tableId, databaseName: tbl.db.databaseName, tableName: tbl.tableName,
		bat: bat, tnStore: txn.tnStores[0], autoIncrEpoch: tbl.extraInfo.AutoIncrEpoch,
		autoIncrEpochKnown: true,
	})
	if err != nil {
		return err
	}
	txn.Lock()
	defer txn.Unlock()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	partition := txn.partitionDeletesLocked(bat, tbl.db.databaseId, tbl.tableId)
	defer vector.PutSels(partition.remaining)
	if len(partition.remaining) != 0 {
		// Pure bounded vector work under the same mutex: no metadata lookup,
		// internal SQL or I/O. All-workspace deletes allocate no TN batch.
		owned := batch.NewWithSize(len(bat.Vecs))
		owned.Attrs = append(owned.Attrs, bat.Attrs...)
		for i, src := range bat.Vecs {
			owned.Vecs[i] = vector.NewVec(*src.GetType())
		}
		published := false
		defer func() {
			if !published {
				owned.Clean(txn.proc.Mp())
			}
		}()
		if err = owned.Union(bat, partition.remaining, txn.proc.Mp()); err != nil {
			return err
		}
		e.bat = owned
		if err = txn.sortDeleteBatch(e); err != nil {
			return err
		}
		if err = context.Cause(ctx); err != nil {
			return err
		}
		txn.publishDeletePartitionLocked(tbl.tableId, partition)
		txn.publishWriteEntryLocked(e)
		published = true
		return nil
	}
	// One publication point for raw selections, CN-object offsets and the
	// remaining TN entry. A captured statement view sees all or none of it.
	if err = context.Cause(ctx); err != nil {
		return err
	}
	txn.publishDeletePartitionLocked(tbl.tableId, partition)
	return nil
}

// writeTnPartitionCopy takes ownership of a batch already copied to this transaction.
func (tbl *txnTable) writeTnPartitionCopy(ctx context.Context, ibat *batch.Batch) error {
	if _, err := tbl.getTxn().writeBatchWithAutoIncrEpoch(ctx, DELETE, "", tbl.accountId, tbl.db.databaseId, tbl.tableId,
		tbl.db.databaseName, tbl.tableName, ibat, tbl.getTxn().tnStores[0], tbl.extraInfo.AutoIncrEpoch); err != nil {
		ibat.Clean(tbl.getTxn().proc.Mp())
		return err
	}
	return nil
}

func (tbl *txnTable) AddTableDef(ctx context.Context, def engine.TableDef) error {
	return nil
}

func (tbl *txnTable) DelTableDef(ctx context.Context, def engine.TableDef) error {
	return nil
}

// GetPhysicalWriteTableIDs also covers transaction-created relations returned
// directly from tableOps, before a combined delegate exists. Use the same
// transaction's partition metadata as the DML router, never a root-only
// fallback for a known partitioned table.
func (tbl *txnTable) GetPhysicalWriteTableIDs(ctx context.Context) ([]uint64, error) {
	if tbl == nil || tbl.tableId == 0 {
		return nil, moerr.NewInternalError(ctx, "cannot establish physical write table membership: missing relation")
	}
	id := tbl.tableId
	if !features.IsPartitioned(tbl.extraInfo.GetFeatureFlag()) && tbl.partitioned == 0 {
		return []uint64{id}, nil
	}
	proc := tbl.proc.Load()
	if proc == nil || tbl.db == nil || tbl.db.op == nil {
		return nil, moerr.NewNotSupported(ctx, "DATA BRANCH cannot verify current partitioned table membership")
	}
	metadata, err := proc.GetPartitionService().GetPartitionMetadata(ctx, id, tbl.db.op)
	if err != nil {
		return nil, err
	}
	return partitionPhysicalWriteTableIDs(ctx, id, metadata)
}

func partitionPhysicalWriteTableIDs(ctx context.Context, rootID uint64, metadata partition.PartitionMetadata) ([]uint64, error) {
	if rootID == 0 || metadata.TableID != rootID || len(metadata.Partitions) == 0 {
		return nil, moerr.NewNotSupported(ctx, "DATA BRANCH cannot verify current partitioned table membership")
	}
	ids := make([]uint64, 1, len(metadata.Partitions)+1)
	ids[0] = rootID
	seen := make(map[uint64]struct{}, len(metadata.Partitions))
	for _, member := range metadata.Partitions {
		if _, duplicate := seen[member.PartitionID]; duplicate || member.PartitionID == 0 || member.PartitionID == rootID ||
			member.PrimaryTableID != rootID || member.PartitionTableName == "" {
			return nil, moerr.NewNotSupported(ctx, "DATA BRANCH cannot verify current partitioned table membership: invalid member")
		}
		seen[member.PartitionID] = struct{}{}
		ids = append(ids, member.PartitionID)
	}
	return ids, nil
}

func (tbl *txnTable) GetTableID(ctx context.Context) uint64 {
	return tbl.tableId
}

func (tbl *txnTable) GetTableIdentity() defines.TableIdentity {
	logicalID := tbl.logicalId
	if logicalID == 0 {
		logicalID = tbl.tableId
	}
	return defines.TableIdentity{
		LogicalID: logicalID, OwnerRoleID: tbl.owner,
		RestoreSourceLogicalID: tbl.extraInfo.GetRestoreSourceLogicalId(),
	}
}

// GetTableName implements the engine.Relation interface.
func (tbl *txnTable) GetTableName() string {
	return tbl.tableName
}

func (tbl *txnTable) GetDBID(ctx context.Context) uint64 {
	return tbl.db.databaseId
}

// for test
func buildRemoteDS(
	ctx context.Context,
	tbl *txnTable,
	snapshot timestamp.Timestamp,
	txnOffset int,
	relData engine.RelData,
) (source engine.DataSource, err error) {

	tombstones, err := tbl.collectTombstonesAt(ctx, txnOffset, engine.Policy_CollectAllTombstones, snapshot)
	if err != nil {
		return nil, err
	}
	//tombstones.Init()

	if err = relData.AttachTombstones(tombstones); err != nil {
		return nil, err
	}
	buf, err := relData.MarshalBinary()
	if err != nil {
		return
	}

	newRelData, err := readutil.UnmarshalRelationData(buf)
	if err != nil {
		return
	}

	source = readutil.NewRemoteDataSource(
		ctx,
		tbl.getTxn().engine.fs,
		snapshot,
		newRelData,
	)
	return
}

// for ut
func BuildLocalDataSource(
	ctx context.Context,
	rel engine.Relation,
	ranges engine.RelData,
	txnOffset int,
) (source engine.DataSource, err error) {

	var (
		ok  bool
		tbl *txnTable
	)

	if tbl, ok = rel.(*txnTable); !ok {
		tbl = rel.(*txnTableDelegate).origin
	}

	return tbl.buildLocalDataSource(
		ctx,
		txnOffset,
		ranges,
		engine.Policy_CheckAll,
		engine.GeneralLocalDataSource)
}

func extractPStateFromRelData(
	ctx context.Context,
	tbl *txnTable,
	relData engine.RelData,
	snapshot timestamp.Timestamp,
) (*logtailreplay.PartitionState, error) {

	var part any

	if x1, o1 := relData.(*readutil.ObjListRelData); o1 {
		part = x1.PState
	} else if x2, o2 := relData.(*readutil.BlockListRelData); o2 {
		part = x2.GetPState()
	}

	if part == nil {
		// why the partition will be nil ??
		sql := ""
		if p := tbl.proc.Load().GetStmtProfile(); p != nil {
			sql = p.GetSqlOfStmt()
		}

		logutil.Warn("RELDATA-WITH-EMPTY-PSTATE",
			zap.String("db", tbl.db.databaseName),
			zap.String("table", tbl.tableName),
			zap.String("sql", commonUtil.Abbreviate(sql, 500)),
			zap.String("relDataType", fmt.Sprintf("%T", relData)),
			zap.Int("relDataLen", relData.DataCnt()),
			zap.String("txn", tbl.db.op.Txn().DebugString()),
		)

		pState, err := tbl.getPartitionStateAt(ctx, snapshot)
		if err != nil {
			return nil, err
		}

		return pState, nil
	}

	return part.(*logtailreplay.PartitionState), nil
}

func (tbl *txnTable) buildLocalDataSource(
	ctx context.Context,
	txnOffset int,
	relData engine.RelData,
	policy engine.TombstoneApplyPolicy,
	category engine.DataSourceType,
) (engine.DataSource, error) {
	return tbl.buildLocalDataSourceAt(ctx, tbl.db.op.SnapshotTS(), txnOffset, relData, policy, category)
}

func (tbl *txnTable) buildLocalDataSourceAt(
	ctx context.Context,
	snapshot timestamp.Timestamp,
	txnOffset int,
	relData engine.RelData,
	policy engine.TombstoneApplyPolicy,
	category engine.DataSourceType,
) (source engine.DataSource, err error) {

	switch relData.GetType() {
	case engine.RelDataObjList, engine.RelDataBlockList:
		var pState *logtailreplay.PartitionState

		pState, err = extractPStateFromRelData(ctx, tbl, relData, snapshot)
		if err != nil {
			return nil, err
		}

		ranges := relData.GetBlockInfoSlice()
		skipReadMem := !ranges.Get(0).IsMemBlk()

		if tbl.db.op.IsSnapOp() {
			txnOffset = tbl.getTxn().GetSnapshotWriteOffset()
		}

		forceBuildRemoteDS := false
		if force, tbls := engine.GetForceBuildRemoteDS(); force {
			for _, t := range tbls {
				if t == tbl.tableId {
					forceBuildRemoteDS = true
				}
			}
		}
		if skipReadMem && forceBuildRemoteDS {
			source, err = buildRemoteDS(ctx, tbl, snapshot, txnOffset, relData)
		} else {
			source, err = NewLocalDataSource(
				ctx,
				tbl,
				types.TimestampToTS(snapshot),
				txnOffset,
				pState,
				ranges,
				relData.GetTombstones(),
				skipReadMem,
				policy,
				category,
			)
		}

	default:
		logutil.Fatalf("unsupported rel data type: %v", relData.GetType())
	}

	return source, err
}

// BuildReaders BuildReader creates a new list of Readers to read data from the table.
// Parameters:
//   - ctx: Context used to control the lifecycle of the request.
//   - num: The number of Readers to create.
//   - expr: Expression used to filter data.
//   - ranges: Byte array representing the data range to read.
//   - orderedScan: Whether to scan the data in order.
//   - txnOffset: Transaction offset used to specify the starting position for reading data.
func (tbl *txnTable) BuildReaders(
	ctx context.Context,
	p any,
	expr *plan.Expr,
	relData engine.RelData,
	num int,
	txnOffset int,
	orderBy bool,
	tombstonePolicy engine.TombstoneApplyPolicy,
	filterHint engine.FilterHint,
) ([]engine.Reader, error) {
	var rds []engine.Reader
	proc := p.(*process.Process)

	//if orderBy && num != 1 {
	//	return nil, moerr.NewInternalErrorNoCtx("orderBy only support one reader")
	//}

	// relData maybe is nil, indicate that only read data from memory.
	// When relData is non-nil but DataCnt()==0, caller explicitly requests no blocks (e.g. StarCount optimization: only relation.StarCount() is used, no scan).
	if relData != nil && relData.DataCnt() == 0 {
		// No blocks to read — return only EmptyReaders so no data flows.
		for i := 0; i < num; i++ {
			rds = append(rds, new(readutil.EmptyReader))
		}
		return rds, nil
	}
	snapshot := tbl.db.op.SnapshotTS()
	if relData == nil {
		part, err := tbl.getPartitionStateAt(ctx, snapshot)
		if err != nil {
			return nil, err
		}

		relData = readutil.NewBlockListRelationData(
			1,
			readutil.WithPartitionState(part))
	}

	blkCnt := relData.DataCnt()
	newNum := num
	if blkCnt < num {
		newNum = blkCnt
		for i := 0; i < num-blkCnt; i++ {
			rds = append(rds, new(readutil.EmptyReader))
		}
	}

	def := tbl.GetTableDef(ctx)
	shards := relData.Split(newNum)

	preparedHint, mainFilter, owned, err := prepareMembershipFilter(
		ctx,
		filterHint,
		docfilter.AdmissionForService(proc.GetService()),
	)
	if err != nil {
		return nil, err
	}
	if owned {
		defer mainFilter.Free()
	}

	return buildReadersWithMembershipFilter(
		rds,
		newNum,
		preparedHint,
		mainFilter,
		func(i int) (engine.DataSource, error) {
			return tbl.buildLocalDataSourceAt(
				ctx,
				snapshot,
				txnOffset,
				shards[i],
				tombstonePolicy,
				engine.GeneralLocalDataSource,
			)
		},
		func(ds engine.DataSource, hint engine.FilterHint) (engine.Reader, error) {
			return readutil.NewReader(
				ctx,
				proc.Mp(),
				tbl.getTxn().engine.packerPool,
				tbl.getTxn().engine.fs,
				def,
				snapshot,
				expr,
				ds,
				readutil.GetThresholdForReader(newNum),
				hint,
			)
		},
	)
}

func (tbl *txnTable) BuildShardingReaders(
	ctx context.Context,
	p any,
	expr *plan.Expr,
	relData engine.RelData,
	num int,
	txnOffset int,
	orderBy bool,
	tombstonePolicy engine.TombstoneApplyPolicy,
) ([]engine.Reader, error) {
	panic("Not Support")
}

func (tbl *txnTable) getPartitionState(
	ctx context.Context,
) (ps *logtailreplay.PartitionState, err error) {
	return tbl.getPartitionStateAt(ctx, tbl.db.op.SnapshotTS())
}

func (tbl *txnTable) getPartitionStateAt(
	ctx context.Context,
	snapshot timestamp.Timestamp,
) (ps *logtailreplay.PartitionState, err error) {
	// defer func() {
	// 	if tbl.tableId == catalog.MO_COLUMNS_ID {
	// 		logutil.Info("open partition state for mo_columns",
	// 			zap.String("txn", tbl.db.op.Txn().DebugString()),
	// 			zap.String("desc", ps.Desc(true)),
	// 			zap.String("pointer", fmt.Sprintf("%p", ps)))
	// 	}
	// }()

	var (
		eng          = tbl.eng.(*Engine)
		createdInTxn bool
		pending      bool
	)

	createdInTxn, err = tbl.isCreatedInTxn(ctx)
	if err != nil {
		return nil, err
	}

	// no need to subscribe a view
	// for issue #19192
	if createdInTxn || strings.ToUpper(tbl.relKind) == "V" {
		//return an empty partition state.
		ps = tbl.getTxn().engine.GetOrCreateLatestPart(
			ctx,
			uint64(tbl.accountId),
			tbl.db.databaseId,
			tbl.tableId).Snapshot()
		return
	}

	// Subscribe a latest partition state
	if ps, err = eng.PushClient().toSubscribeTable(
		ctx,
		uint64(tbl.accountId),
		tbl.tableId,
		tbl.tableName,
		tbl.db.databaseId,
		tbl.db.databaseName,
		&pending,
	); err != nil {
		logutil.Error(
			"Txn-Table-ToSubscribeTable-Failed",
			zap.String("db-name", tbl.db.databaseName),
			zap.Uint64("db-id", tbl.db.databaseId),
			zap.String("tbl-name", tbl.tableName),
			zap.Uint64("tbl-id", tbl.tableId),
			zap.String("txn-info", tbl.db.op.Txn().DebugString()),
			zap.Bool("is-snapshot-op", tbl.db.op.IsSnapOp()),
			zap.Error(err),
		)

		// if the table not exists, try snapshot read
		if !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return nil, err
		}

	} else {
		var ok bool
		ps, ok, err = eng.PushClient().waitCanServeTableSnapshot(
			ctx,
			uint64(tbl.accountId),
			tbl.db.databaseId,
			tbl.tableId,
			ps,
			pending,
			snapshot,
		)
		if err != nil {
			return nil, err
		}
		if ok {
			return
		}
	}

	//Try to create a snapshot partition state for the table through consume the history checkpoints.
	start, end := types.MaxTs(), types.MinTs()
	if ps != nil {
		start, end = ps.GetDuration()
	}
	logutil.Info(
		"Txn-Table-GetSSPS",
		zap.String("table-name", tbl.tableName),
		zap.Uint64("table-id", tbl.tableId),
		zap.String("txn", tbl.db.op.Txn().DebugString()),
		zap.String("ps", fmt.Sprintf("%p", ps)),
		zap.String("start", start.ToString()),
		zap.String("end", end.ToString()),
		zap.Bool("is-snapshot", tbl.db.op.IsSnapOp()),
		zap.Error(err),
	)

	//If ps == nil, it indicates that subscribe failed due to 1: network timeout,
	//2:table id is too old for snapshot read,pls ref to issue:https://github.com/matrixorigin/matrixone/issues/17012

	// To get a partition state for snapshot read, we need to consume the history checkpoints.
	var (
		logger = logutil.Info
		msg    string
	)
	ps, err = tbl.getTxn().engine.getOrCreateSnapPartBy(
		ctx,
		tbl,
		types.TimestampToTS(snapshot))

	start, end = types.MaxTs(), types.MinTs()
	if ps != nil {
		start, end = ps.GetDuration()
		msg = "table.get.snapshot.state.succeed"
	} else {
		logger = logutil.Error
		msg = "table.get.snapshot.state.failed"
	}

	logger(
		msg,
		zap.String("table-name", tbl.tableName),
		zap.Uint64("table-id", tbl.tableId),
		zap.String("txn", tbl.db.op.Txn().DebugString()),
		zap.String("ps", fmt.Sprintf("%p", ps)),
		zap.String("start", start.ToString()),
		zap.String("end", end.ToString()),
		zap.Bool("is-snapshot", tbl.db.op.IsSnapOp()),
		zap.Error(err),
	)
	return
}

// pkCommitTSMatchedInRange narrows PK hits with row-level commit-ts. The second
// return value is false when the commit-ts vector is unavailable or unusable;
// callers should keep the original conservative behavior in that case.
func pkCommitTSMatchedInRange(
	commitTSVec *vector.Vector,
	sels []int64,
	from, to types.TS,
) (bool, bool) {
	if commitTSVec == nil {
		return false, false
	}
	rowCount := commitTSVec.Length()
	timestamps, err := ioutil.ValidateTombstoneCommitTSColumn(rowCount, commitTSVec)
	if err != nil {
		return false, false
	}
	for _, sel := range sels {
		if sel < 0 || int(sel) >= rowCount {
			return false, false
		}
		ts := timestamps.At(int(sel))
		if ts.GT(&from) && ts.LE(&to) {
			return true, true
		}
	}
	return false, true
}

func (tbl *txnTable) PKPersistedBetween(
	ctx context.Context,
	p *logtailreplay.PartitionState,
	from types.TS,
	to types.TS,
	keys *vector.Vector,
	checkTombstone bool,
) (changed bool, err error) {

	// A generated component of a composite primary key is not the stored
	// primary-key vector. Keep the existing conservative policy until that
	// caller can identify the component across the sharding boundary.
	if !checkTombstone {
		def := tbl.GetTableDef(ctx)
		if def != nil && def.Pkey != nil &&
			def.Pkey.PkeyColName != catalog.CPrimaryKeyColName &&
			def.Pkey.PkeyColName != catalog.FakePrimaryKeyColName &&
			tbl.primaryIdx >= 0 && tbl.primaryIdx < len(def.Cols) &&
			def.Cols[tbl.primaryIdx] != nil &&
			types.T(def.Cols[tbl.primaryIdx].Typ.Id).IsInteger() &&
			types.T(def.Cols[tbl.primaryIdx].Typ.Id) == keys.GetType().Oid {
			return tbl.pkUpsertPersistedBetween(ctx, p, from, to, keys)
		}
	}

	start := time.Now()
	reason := ""
	delObjs := make(map[objectio.ObjectNameShort]struct{})
	cObjs := make(map[objectio.ObjectNameShort]struct{})
	candidateBlks := make(map[types.Blockid]*objectio.BlockInfo)
	v2.TxnPKChangeCheckTotalCounter.Inc()
	defer func() {
		if err == nil && changed {
			v2.TxnPKChangeCheckChangedCounter.Inc()
		}
		if changed {
			if !shouldLogPKPersistedChanged(tbl.tableId) {
				return
			}
			if reason == "" {
				reason = "unknown"
			}
			logutil.Info(
				"txn pk persisted check changed",
				zap.String("reason", reason),
				zap.String("table-name", tbl.tableName),
				zap.String("txn", tbl.db.op.Txn().DebugString()),
				zap.String("from", from.ToString()),
				zap.String("to", to.ToString()),
				zap.Int("key-count", keys.Length()),
				zap.Int("changed-objects", len(cObjs)),
				zap.Int("deleted-objects", len(delObjs)),
				zap.Int("candidate-blocks", len(candidateBlks)),
				zap.Bool("check-tombstone", checkTombstone),
				zap.Duration("duration", time.Since(start)),
				zap.Error(err),
			)
		}
	}()
	fs := tbl.getTxn().engine.fs
	primaryIdx := tbl.primaryIdx

	var (
		meta objectio.ObjectDataMeta
		bf   objectio.BloomFilter
	)

	// Only check data objects. A matching object/block can still be an older
	// version, so later row-level commit-ts checks narrow the final answer.
	// GetChangedObjsBetween already selects (from, end]. Advancing from here
	// would skip an object transition committed at the valid HLC timestamp
	// from.Next(), weakening the PK-conflict check at that exact boundary.
	delObjs, cObjs = p.GetChangedObjsBetween(from, types.MaxTs())

	if pkCheckBailoutOnChangedObjects(len(cObjs)) {
		reason = "changed_objects_bailout"
		return true, nil
	}

	// Zone-map AnyIn and SubVecIn binary-search the probe vector. Sort
	// before the first pruning decision, including newly added zero signs.
	keys.InplaceSort()
	isFakePK := tbl.GetTableDef(ctx).Pkey.PkeyColName == catalog.FakePrimaryKeyColName
	if err := ForeachCommittedObjects(cObjs, delObjs, p,
		func(obj objectio.ObjectEntry) (err2 error) {
			var zmCkecked bool
			if !isFakePK {
				// if the object info contains a pk zonemap, fast-check with the zonemap
				if !obj.ZMIsEmpty() {
					if !obj.SortKeyZoneMap().AnyIn(keys) {
						return
					}
					zmCkecked = true
				}
			}

			var objMeta objectio.ObjectMeta
			location := obj.Location()

			// load object metadata
			if objMeta, err2 = objectio.FastLoadObjectMeta(
				ctx, &location, false, fs,
			); err2 != nil {
				return
			}

			// reset bloom filter to nil for each object
			meta = objMeta.MustDataMeta()

			// check whether the object is skipped by zone map
			// If object zone map doesn't contains the pk value, we need to check bloom filter
			if !zmCkecked {
				if !meta.MustGetColumn(uint16(primaryIdx)).ZoneMap().AnyIn(keys) {
					return
				}
			}

			bf = nil
			//fake pk has no bf
			if !isFakePK {
				if bf, err2 = objectio.LoadBFWithMeta(
					ctx, meta, location, fs,
				); err2 != nil {
					return
				}
			}

			objectio.ForeachBlkInObjStatsList(false, meta,
				func(blk objectio.BlockInfo, blkMeta objectio.BlockObject) bool {
					if !blkMeta.IsEmpty() &&
						!blkMeta.MustGetColumn(uint16(primaryIdx)).ZoneMap().AnyIn(keys) {
						return true
					}
					//fake pk has no bf
					if !isFakePK {
						blkBf := bf.GetBloomFilter(uint32(blk.BlockID.Sequence()))
						blkBfIdx := index.NewEmptyBloomFilter()
						if err2 = index.DecodeBloomFilter(blkBfIdx, blkBf); err2 != nil {
							return false
						}
						var exist bool
						lowerBound, upperBound := blkMeta.MustGetColumn(uint16(primaryIdx)).ZoneMap().SubVecIn(keys)
						if exist = blkBfIdx.MayContainsAny(keys, lowerBound, upperBound); !exist {
							return true
						}
					}

					blk.SetFlagByObjStats(&obj.ObjectStats)

					candidateBlks[blk.BlockID] = &blk
					return true
				}, obj.ObjectStats)

			return
		}); err != nil {
		reason = "data_object_check_error"
		return true, err
	}

	bytes, _ := keys.MarshalBinary()
	colExpr := readutil.NewColumnExpr(0, plan2.MakePlan2Type(keys.GetType()), tbl.tableDef.Pkey.PkeyColName)
	inExpr := plan2.MakeInExpr(
		tbl.proc.Load().Ctx,
		colExpr,
		int32(keys.Length()),
		bytes,
		false)

	basePKFilter, err := readutil.ConstructBasePKFilter(inExpr, tbl.tableDef, tbl.proc.Load().Mp())
	if err != nil {
		return false, err
	}

	filter, err := readutil.ConstructBlockPKFilter(
		catalog.IsFakePkName(tbl.tableDef.Pkey.PkeyColName),
		basePKFilter,
		nil,
	)
	if err != nil {
		return false, err
	}
	if filter.Cleanup != nil {
		defer filter.Cleanup()
	}

	buildUnsortedFilter := func() objectio.ReadFilterSearchFuncType {
		inner := LinearSearchOffsetByValFactory(keys)
		return func(cacheVectors containers.Vectors) []int64 {
			if len(cacheVectors) == 0 || cacheVectors[0].Length() == 0 {
				return nil
			}
			return inner(&cacheVectors[0])
		}
	}

	if pkCheckBailoutOnCandidateBlocks(len(candidateBlks)) {
		reason = "candidate_blocks_bailout"
		return true, nil
	}

	cacheVectors := containers.NewVectors(2)
	pkDef := tbl.tableDef.Cols[tbl.primaryIdx]
	pkSeq := pkDef.Seqnum
	pkType := plan2.ExprType2Type(&pkDef.Typ)
	if len(candidateBlks) > 0 {
		// Acquire semaphore to limit concurrent block I/O across all transactions.
		// This prevents 1000 goroutines from simultaneously reading blocks and
		// exhausting mpool capacity. Scoped to the block loop only — tombstone
		// checking below is not rate-limited by this semaphore.
		if err := acquirePKCheckSemaphore(ctx); err != nil {
			return false, err
		}

		v2.TxnPKChangeCheckIOCounter.Inc()

		for _, blk := range candidateBlks {
			searchFunc := filter.DecideSearchFunc(blk.IsSorted())
			if searchFunc == nil {
				searchFunc = buildUnsortedFilter()
			}

			var matched, usable bool
			if filter.CachedSearch != nil {
				matched, usable, _, err = ioutil.LoadColumnDataBySearchAndCheckTS(
					ctx,
					uint16(pkSeq),
					pkType,
					fs,
					blk.MetaLocation(),
					filter.CachedSearch,
					blk.IsSorted() && !filter.HasFakePK,
					objectio.SEQNUM_COMMITTS,
					from,
					to,
					tbl.proc.Load().GetMPool(),
					fileservice.Policy(0),
				)
			} else {
				var release func()
				release, _, err = ioutil.LoadColumns(
					ctx,
					[]uint16{uint16(pkSeq), objectio.SEQNUM_COMMITTS},
					[]types.Type{pkType, objectio.TSType},
					fs,
					blk.MetaLocation(),
					cacheVectors,
					tbl.proc.Load().GetMPool(),
					fileservice.Policy(0),
				)
				if err == nil {
					sels := searchFunc(cacheVectors)
					if len(sels) == 0 {
						matched, usable = false, true
					} else {
						matched, usable = pkCommitTSMatchedInRange(&cacheVectors[1], sels, from, to)
					}
					release()
				}
			}
			if err != nil {
				releasePKCheckSemaphore()
				reason = "data_block_read_error"
				return true, err
			}
			if !usable || matched {
				releasePKCheckSemaphore()
				if usable {
					reason = "data_commit_ts_hit"
				} else {
					reason = "data_commit_ts_unavailable"
				}
				return true, nil
			}
		}
		releasePKCheckSemaphore()
	}
	if checkTombstone {
		pkDef := tbl.tableDef.Cols[tbl.primaryIdx]
		pkType := plan2.ExprType2Type(&pkDef.Typ)
		changed, tombstoneReason, err := tombstonePKExistsInRange(
			ctx, p, from, to, keys, pkType, fs, tbl.proc.Load().GetMPool(),
		)
		if changed {
			reason = tombstoneReason
		}
		return changed, err
	}
	return false, nil
}

// tombstonePKExistsInRange checks whether any tombstone object created or deleted
// after 'from' contains a PK that intersects with 'keys'.
// If the total tombstone rows exceed the threshold, it conservatively returns true.
func tombstonePKExistsInRange(
	ctx context.Context,
	p *logtailreplay.PartitionState,
	from types.TS,
	to types.TS,
	keys *vector.Vector,
	pkType types.Type,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (bool, string, error) {
	tombObjs := p.GetChangedTombstoneObjsBetween(from)
	if len(tombObjs) == 0 {
		return false, "", nil
	}
	const tombstoneRowsThreshold = 50000
	var totalRows uint32
	for i := range tombObjs {
		totalRows += tombObjs[i].Rows()
		if totalRows > tombstoneRowsThreshold {
			return true, "tombstone_rows_bailout", nil
		}
	}
	searchKeys := LinearSearchOffsetByValFactory(keys)
	var cachedSearch *objectio.ReadFilterSearch
	switch pkType.Oid {
	case types.T_char, types.T_varchar, types.T_json, types.T_binary,
		types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
		if keys.GetType().Oid != pkType.Oid {
			break
		}
		cachedSearch = objectio.NewReadFilterSearch(
			pkType.Oid,
			vector.InefficientMustBytesCol(keys),
		)
	}
	for _, obj := range tombObjs {
		for blkIdx := uint32(0); blkIdx < obj.BlkCnt(); blkIdx++ {
			loc := obj.BlockLocation(uint16(blkIdx), objectio.BlockMaxRows)
			isCNCreated := obj.GetCNCreated()
			if cachedSearch != nil {
				// Tombstone objects are ordered by rowid, not by the copied PK
				// column. Always use the linear search even when object metadata
				// carries a sorted flag.
				if isCNCreated {
					hits, _, err := ioutil.LoadColumnDataBySearch(
						ctx,
						objectio.TombstoneAttr_PK_SeqNum,
						pkType,
						fs,
						loc,
						cachedSearch,
						false,
						nil,
						mp,
						fileservice.Policy(0),
					)
					if err != nil {
						return true, "tombstone_read_error", nil
					}
					if len(hits) > 0 {
						return true, "tombstone_cn_hit", nil
					}
					continue
				}

				changed, usable, _, err := ioutil.LoadColumnDataBySearchAndCheckTS(
					ctx,
					objectio.TombstoneAttr_PK_SeqNum,
					pkType,
					fs,
					loc,
					cachedSearch,
					false,
					objectio.TombstoneAttr_CommitTs_SeqNum,
					from,
					to,
					mp,
					fileservice.Policy(0),
				)
				if err == nil && !usable {
					objectMeta, metaErr := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
					if metaErr != nil {
						err = metaErr
					} else if legacyCommitTS, ok := ioutil.ResolveLegacyBackupTombstoneCommitTS(
						objectMeta.MustDataMeta().GetBlockMeta(uint32(loc.ID())),
					); ok {
						changed, usable, _, err = ioutil.LoadColumnDataBySearchAndCheckTS(
							ctx,
							objectio.TombstoneAttr_PK_SeqNum,
							pkType,
							fs,
							loc,
							cachedSearch,
							false,
							legacyCommitTS,
							from,
							to,
							mp,
							fileservice.Policy(0),
						)
					}
				}
				if err != nil {
					return true, "tombstone_read_error", nil
				}
				if !usable || changed {
					if usable {
						return true, "tombstone_commit_ts_hit", nil
					}
					return true, "tombstone_commit_ts_unavailable", nil
				}
				continue
			}

			vecCount := 3
			if isCNCreated {
				vecCount = 2
			}
			tombVectors := containers.NewVectors(vecCount)
			_, release, err := ioutil.ReadDeletes(ctx, loc, fs, isCNCreated, tombVectors, &pkType)
			if err != nil {
				return true, "tombstone_read_error", nil
			}
			pkVec := tombVectors[1]
			hits := searchKeys(&pkVec)
			if len(hits) > 0 {
				if isCNCreated {
					release()
					return true, "tombstone_cn_hit", nil
				}
				changed, ok := pkCommitTSMatchedInRange(&tombVectors[2], hits, from, to)
				release()
				if !ok || changed {
					if ok {
						return true, "tombstone_commit_ts_hit", nil
					}
					return true, "tombstone_commit_ts_unavailable", nil
				}
				continue
			}
			release()
		}
	}
	return false, "", nil
}

func (tbl *txnTable) PrimaryKeysMayBeUpserted(
	ctx context.Context,
	from types.TS,
	to types.TS,
	batch *batch.Batch,
	pkIndex int32,
) (bool, error) {
	keysVector := batch.GetVector(pkIndex)
	return tbl.primaryKeysMayBeChanged(ctx, from, to, keysVector, false, false)
}

func (tbl *txnTable) PrimaryKeysMayBeModified(
	ctx context.Context,
	from types.TS,
	to types.TS,
	batch *batch.Batch,
	pkIndex int32,
	_ int32,
) (bool, error) {
	keysVector := batch.GetVector(pkIndex)
	return tbl.primaryKeysMayBeChanged(ctx, from, to, keysVector, true, true)
}

func (tbl *txnTable) getPartitionStateForPKCheck(
	ctx context.Context,
	to types.TS,
) (*logtailreplay.PartitionState, bool, error) {
	eng := tbl.eng.(*Engine)
	var checkedCreatedInTxn bool
	var createdInTxn bool
	var ticker *time.Ticker
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}

		ps, subscribed, state, pending := eng.PushClient().getSubscribedSnapshotForPKCheck(
			ctx,
			uint64(tbl.accountId),
			tbl.db.databaseId,
			tbl.tableId,
		)
		if subscribed {
			canServe, needWait := canServeTableSnapshotWithPending(
				ps,
				to.ToTimestamp(),
				pending,
			)
			if canServe || !needWait {
				return ps, canServe, nil
			}

			if ticker == nil {
				ticker = time.NewTicker(time.Millisecond)
			}
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case <-ticker.C:
			}
			continue
		}
		if !checkedCreatedInTxn {
			var err error
			createdInTxn, err = tbl.isCreatedInTxn(ctx)
			if err != nil {
				return nil, false, err
			}
			checkedCreatedInTxn = true
		}
		if createdInTxn {
			// A table created by this transaction has no committed remote history.
			// Preserve the existing empty latest-state behavior without requiring a
			// logtail subscription for a table that TN cannot expose yet.
			part, err := eng.LazyLoadLatestCkp(
				ctx,
				uint64(tbl.accountId),
				tbl.tableId,
				tbl.tableName,
				tbl.db.databaseId,
				tbl.db.databaseName,
			)
			if err != nil {
				return nil, false, err
			}
			return part.Snapshot(), true, nil
		}
		if state == InvalidSubState {
			// Reconnect closes the push-client admission gate before clearing the
			// old subscription map. Do not let getPartitionState reuse an entry
			// from that old generation. The caller already holds the row lock, so
			// waiting for an unbounded reconnect would retain locks and active-txn
			// admission. This error is handled as a whole-txn rollback by frontend.
			return nil, false, moerr.NewRetryForCNRollingRestart()
		}

		// Drive the existing subscription state machine to completion, then
		// recapture both the pending marker and partition snapshot atomically with
		// respect to reconnect/unsubscribe generation changes. Do not use the
		// returned state directly: reconnect may replace its generation meanwhile.
		loaded, err := tbl.getPartitionState(ctx)
		if err != nil {
			return nil, false, err
		}
		if loaded != nil {
			_, end := loaded.GetDuration()
			if end != types.MaxTs() {
				// SubRspTableNotExist can still produce a finite historical
				// partition for an old-table snapshot. It is a terminal fallback:
				// use it only when it physically covers the PK-check upper bound.
				return loaded, loaded.CanServe(to), nil
			}
		}
	}
}

// Lock claims compare signed zeros equally. Version indexes and persisted
// Bloom filters compare physical bytes. Expand the owned probe once for both.
func (tbl *txnTable) closeLockProbes(keys *vector.Vector, mp *mpool.MPool) (bool, error) {
	switch keys.GetType().Oid {
	case types.T_float32, types.T_float64:
		return true, runtimefilter.CloseFloatSignedZero(keys, mp)
	case types.T_varchar, types.T_varbinary:
		if !catalog.IsUniqueIndexTable(tbl.tableName) && tbl.tableDef != nil && tbl.tableDef.GetPkey().GetPkeyColName() != catalog.CPrimaryKeyColName {
			return true, nil
		}
		return runtimefilter.ClosePackedSignedZero(keys, math.MaxInt, mp)
	}
	return true, nil
}

func (tbl *txnTable) primaryKeysMayBeChanged(
	ctx context.Context,
	from types.TS,
	to types.TS,
	keysVector *vector.Vector,
	checkTombstone bool,
	requireSubscribed bool,
) (bool, error) {
	start := time.Now()
	defer func() {
		v2.TxnPKMayBeChangedDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	v2.TxnPKMayBeChangedTotalCounter.Inc()

	// SQL standard: NULL != NULL, filter out NULLs before duplicate checking.
	// Also creates a owned copy so InplaceSort in PKPersistedBetween won't
	// corrupt the caller's batch vector or its null bitmap.
	mp := tbl.proc.Load().Mp()
	keysVector, err := dupVectorWithoutNulls(keysVector, mp)
	if err != nil {
		return false, err
	}
	defer keysVector.Free(mp)
	if keysVector.Length() == 0 {
		return false, nil
	}

	if tbl.db.op.IsSnapOp() {
		return false,
			moerr.NewInternalErrorNoCtx("primary key modification is not allowed in snapshot transaction")
	}

	var snap *logtailreplay.PartitionState
	if requireSubscribed {
		var ready bool
		observation := resource.LockReadPKFromContext(ctx)
		start := observation.Start()
		snap, ready, err = tbl.getPartitionStateForPKCheck(ctx, to)
		observation.Finish(ctx, resource.LockReadPKReadiness, start, err)
		if err != nil {
			return false, err
		}
		if !ready {
			// A subscribed state that cannot cover the upper timestamp is unknown,
			// not proof that the primary keys were unchanged. Returning true makes
			// LockOp retry the statement on a fresh table snapshot.
			return true, nil
		}
	} else {
		// Measure LazyLoadLatestCkp duration
		lazyLoadStart := time.Now()
		part, err := tbl.eng.(*Engine).LazyLoadLatestCkp(
			ctx,
			uint64(tbl.accountId),
			tbl.tableId,
			tbl.tableName,
			tbl.db.databaseId,
			tbl.db.databaseName)
		v2.TxnLazyLoadCkpDurationHistogram.Observe(time.Since(lazyLoadStart).Seconds())
		if err != nil {
			return false, err
		}
		snap = part.Snapshot()
	}

	if requireSubscribed {
		exact, err := tbl.closeLockProbes(keysVector, mp)
		if err != nil {
			return false, err
		}
		if !exact {
			return true, nil
		}
	}
	var packer *types.Packer
	put := tbl.eng.(*Engine).packerPool.Get(&packer)
	defer put.Put()
	packer.Reset()

	keys := readutil.EncodePrimaryKeyVector(keysVector, packer)
	// Measure PKExistInMemBetween duration
	memCheckStart := time.Now()
	exist, flushed := snap.PKExistInMemBetween(from, to, keys)
	v2.TxnPKExistInMemDurationHistogram.Observe(time.Since(memCheckStart).Seconds())

	if exist {
		v2.TxnPKMayBeChangedMemHitCounter.Inc()
		return true, nil
	}
	if !flushed {
		v2.TxnPKMayBeChangedMemNotFlushedCounter.Inc()
		return false, nil
	}

	//need check pk whether exist on S3 block.
	v2.TxnPKMayBeChangedPersistedCounter.Inc()
	return tbl.PKPersistedBetween(
		ctx,
		snap,
		from,
		to,
		keysVector, checkTombstone)
}

func (tbl *txnTable) MergeObjects(
	ctx context.Context,
	objStats []objectio.ObjectStats,
	targetObjSize uint32,
) (*api.MergeCommitEntry, error) {
	if len(objStats) < 2 {
		return nil, moerr.NewInternalErrorNoCtx("no matching objects")
	}

	snapshot := types.TimestampToTS(tbl.getTxn().op.SnapshotTS())
	state, err := tbl.getPartitionState(ctx)
	if err != nil {
		return nil, err
	}

	sortKeyPos, sortKeyIsPK := tbl.getSortKeyPosAndSortKeyIsPK()

	// check object visibility and set object stats.
	for i, objstat := range objStats {
		info, exist := state.GetObject(*objstat.ObjectShortName())
		if !exist || (!info.DeleteTime.IsEmpty() && info.DeleteTime.LE(&snapshot)) {
			logutil.Errorf("object not visible: %s", info.String())
			return nil, moerr.NewInternalErrorNoCtxf("object %s not exist", objstat.ObjectName().String())
		}
		objectio.SetObjectStats(&objstat, &info.ObjectStats)
		objStats[i] = objstat
	}

	tbl.ensureSeqnumsAndTypesExpectRowid()

	taskHost, err := newCNMergeTask(
		ctx, tbl, snapshot, // context
		sortKeyPos, sortKeyIsPK, // schema
		objStats, // targets
		targetObjSize)
	if err != nil {
		return nil, err
	}
	defer taskHost.Release()

	err = mergesort.DoMergeAndWrite(ctx, tbl.getTxn().op.Txn().DebugString(), sortKeyPos, taskHost)
	if err != nil {
		taskHost.commitEntry.Err = err.Error()
		return taskHost.commitEntry, err
	}

	if !taskHost.DoTransfer() {
		return taskHost.commitEntry, nil
	}

	return dumpTransferInfo(ctx, taskHost)
}

func (tbl *txnTable) GetNonAppendableObjectStats(ctx context.Context) ([]objectio.ObjectStats, error) {
	snapshot := types.TimestampToTS(tbl.getTxn().op.SnapshotTS())
	state, err := tbl.getPartitionState(ctx)
	if err != nil {
		return nil, err
	}

	sortKeyPos, _ := tbl.getSortKeyPosAndSortKeyIsPK()
	objStats := make([]objectio.ObjectStats, 0, tbl.ApproxObjectsNum(ctx))

	err = ForeachVisibleObjects(ctx, state, snapshot, func(obj objectio.ObjectEntry) error {
		if obj.GetAppendable() {
			return nil
		}
		if sortKeyPos != -1 {
			sortKeyZM := obj.SortKeyZoneMap()
			if !sortKeyZM.IsInited() {
				return nil
			}
		}
		objStats = append(objStats, obj.ObjectStats)
		return nil
	}, nil, false)
	if err != nil {
		return nil, err
	}
	return objStats, nil
}

func (tbl *txnTable) Reset(op client.TxnOperator) error {
	return moerr.NewInternalErrorNoCtx("cannot reset a shared relation; use an exclusive relation handle")
}

func (tbl *txnTable) getSortKeyPosAndSortKeyIsPK() (int, bool) {
	sortKeyPos := -1
	sortKeyIsPK := false
	if tbl.primaryIdx >= 0 && tbl.tableDef.Cols[tbl.primaryIdx].Name != catalog.FakePrimaryKeyColName {
		if tbl.clusterByIdx < 0 {
			sortKeyPos = tbl.primaryIdx
			sortKeyIsPK = true
		} else {
			panic(fmt.Sprintf("bad schema pk %v, ck %v", tbl.primaryIdx, tbl.clusterByIdx))
		}
	} else if tbl.clusterByIdx >= 0 {
		sortKeyPos = tbl.clusterByIdx
		sortKeyIsPK = false
	}
	return sortKeyPos, sortKeyIsPK
}

func dumpTransferInfo(ctx context.Context, mergeTask *cnMergeTask) (*api.MergeCommitEntry, error) {
	// Count only non-deleted (non-sentinel) rows for the size threshold check.
	rowCnt := 0
	tt := mergeTask.transferTable
	nblks := tt.Len()
	for i := 0; i < nblks; i++ {
		m := tt.GetBlockMap(i)
		for _, pos := range m {
			if pos.ObjIdx != api.NoTransfer {
				rowCnt++
			}
		}
	}

	// If transfer info is small, send it to tn directly.
	// transfer info size is only related to row count.
	// For api.TransDestPos, 5*10^5 rows is 52*5*10^5 ~= 26MB
	// For api.TransferDestPos, 5*10^5 rows is 12*5*10^5 ~= 6MB
	if rowCnt < 500000 {
		avgPerBlk := rowCnt / nblks
		mappings := make([]api.BlkTransMap, nblks)
		for i := 0; i < nblks; i++ {
			m := tt.GetBlockMap(i)
			mapping := make(map[int32]api.TransDestPos, avgPerBlk)
			for r, pos := range m {
				if pos.ObjIdx == api.NoTransfer {
					continue
				}
				mapping[int32(r)] = api.TransDestPos{
					ObjIdx: int32(pos.ObjIdx),
					BlkIdx: int32(pos.BlkIdx),
					RowIdx: int32(pos.RowIdx),
				}
			}
			mappings[i] = api.BlkTransMap{M: mapping}
		}
		mergeTask.commitEntry.Booking = &api.BlkTransferBooking{
			Mappings: mappings,
		}
		return mergeTask.commitEntry, nil
	}

	// if transfer info is too large, write it down to s3
	if err := writeTransferInfoToS3(ctx, mergeTask); err != nil {
		return mergeTask.commitEntry, err
	}
	var locStr strings.Builder
	locations := mergeTask.commitEntry.BookingLoc
	blkCnt := types.DecodeInt32(commonUtil.UnsafeStringToBytes(locations[0]))
	for _, filepath := range locations[blkCnt+1:] {
		locStr.WriteString(filepath)
		locStr.WriteString(",")
	}
	logutil.Infof("mergeblocks %v-%v on cn: write s3 transfer info %v",
		mergeTask.host.tableId, mergeTask.host.tableName, locStr.String())

	return mergeTask.commitEntry, nil
}

func writeTransferInfoToS3(ctx context.Context, taskHost *cnMergeTask) (err error) {
	defer func() {
		if err != nil {
			locations := taskHost.commitEntry.BookingLoc
			for _, filepath := range locations {
				_ = taskHost.fs.Delete(ctx, filepath)
			}
		}
	}()

	return writeTransferMapsToS3(ctx, taskHost)
}

func writeTransferMapsToS3(ctx context.Context, taskHost *cnMergeTask) (err error) {
	tt := taskHost.transferTable

	nblks := tt.Len()
	blkCnt := int32(nblks)
	totalRows := 0

	// BookingLoc layout:
	// | blockCnt | Blk1RowCnt | Blk2RowCnt | ... | filepath1 | filepath2 | ... |
	taskHost.commitEntry.BookingLoc = append(taskHost.commitEntry.BookingLoc,
		commonUtil.UnsafeBytesToString(types.EncodeInt32(&blkCnt)))
	for i := 0; i < nblks; i++ {
		m := tt.GetBlockMap(i)
		rowCnt := int32(len(m))
		taskHost.commitEntry.BookingLoc = append(taskHost.commitEntry.BookingLoc,
			commonUtil.UnsafeBytesToString(types.EncodeInt32(&rowCnt)))
		totalRows += len(m)
	}

	columns := []string{"src_blk", "src_row", "dest_obj", "dest_blk", "dest_row"}
	colTypes := []types.T{types.T_int32, types.T_uint32, types.T_uint8, types.T_uint16, types.T_uint32}
	batchSize := min(200*mpool.MB/len(columns)/int(unsafe.Sizeof(int32(0))), totalRows)
	buffer := batch.New(columns)
	releases := make([]func(), len(columns))
	for i := range columns {
		t := colTypes[i].ToType()
		vec, release := taskHost.GetVector(&t)
		err := vec.PreExtend(batchSize, taskHost.GetMPool())
		if err != nil {
			return err
		}
		buffer.Vecs[i] = vec
		releases[i] = release
	}
	defer func() {
		for _, rel := range releases {
			if rel != nil {
				rel()
			}
		}
	}()
	objRowCnt := 0
	for blkIdx := 0; blkIdx < nblks; blkIdx++ {
		transMap := tt.GetBlockMap(blkIdx)
		for rowIdx, destPos := range transMap {
			if destPos.ObjIdx == api.NoTransfer {
				continue
			}
			if err = vector.AppendFixed(buffer.Vecs[0], int32(blkIdx), false, taskHost.GetMPool()); err != nil {
				return err
			}
			if err = vector.AppendFixed(buffer.Vecs[1], uint32(rowIdx), false, taskHost.GetMPool()); err != nil {
				return err
			}
			if err = vector.AppendFixed(buffer.Vecs[2], destPos.ObjIdx, false, taskHost.GetMPool()); err != nil {
				return err
			}
			if err = vector.AppendFixed(buffer.Vecs[3], destPos.BlkIdx, false, taskHost.GetMPool()); err != nil {
				return err
			}
			if err = vector.AppendFixed(buffer.Vecs[4], destPos.RowIdx, false, taskHost.GetMPool()); err != nil {
				return err
			}

			buffer.SetRowCount(buffer.RowCount() + 1)
			objRowCnt++

			if objRowCnt*len(columns)*int(unsafe.Sizeof(int32(0))) > 200*mpool.MB {
				filename := ioutil.EncodeTmpFileName("tmp", "merge_"+uuid.NewString(), time.Now().UTC().Unix())
				writer, err := objectio.NewObjectWriterSpecial(objectio.WriterTmp, filename, taskHost.fs)
				if err != nil {
					return err
				}

				_, err = writer.Write(buffer)
				if err != nil {
					return err
				}
				buffer.CleanOnlyData()

				_, err = writer.WriteEnd(ctx)
				if err != nil {
					return err
				}
				taskHost.commitEntry.BookingLoc = append(taskHost.commitEntry.BookingLoc, filename)
				objRowCnt = 0
			}
		}
	}

	// write remaining data
	if buffer.RowCount() != 0 {
		filename := ioutil.EncodeTmpFileName("tmp", "merge_"+uuid.NewString(), time.Now().UTC().Unix())
		writer, err := objectio.NewObjectWriterSpecial(objectio.WriterTmp, filename, taskHost.fs)
		if err != nil {
			return err
		}

		_, err = writer.Write(buffer)
		if err != nil {
			return err
		}
		buffer.CleanOnlyData()

		_, err = writer.WriteEnd(ctx)
		if err != nil {
			return err
		}
		taskHost.commitEntry.BookingLoc = append(taskHost.commitEntry.BookingLoc, filename)
	}

	taskHost.commitEntry.Booking = nil
	return nil
}

func (tbl *txnTable) getUncommittedRows(
	deletes map[types.Rowid]struct{},
) uint64 {
	rows := uint64(0)
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		tbl.getTxn().GetSnapshotWriteOffset(),
		func(entry Entry) {
			if entry.typ == INSERT {
				rows = rows + uint64(entry.bat.RowCount())
			} else {
				if entry.bat.GetVector(0).GetType().Oid == types.T_Rowid {
					vs := vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.GetVector(0))
					for _, v := range vs {
						deletes[v] = struct{}{}
					}
				}
			}
		},
	)
	return rows
}

func (tbl *txnTable) getCommittedRows(
	ctx context.Context,
	deletes map[types.Rowid]struct{},
) (uint64, error) {
	rows := uint64(0)
	ts := types.TimestampToTS(tbl.db.op.SnapshotTS())
	partition, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}
	iter := partition.NewRowsIter(ts, nil, false)
	defer func() { _ = iter.Close() }()
	for iter.Next() {
		entry := iter.Entry()
		if _, ok := deletes[entry.RowID]; ok {
			continue
		}
		rows++
	}
	s, _ := tbl.Stats(ctx, true)
	if s == nil {
		return rows, nil
	}
	return uint64(s.TableCnt) + rows, nil
}

func (tbl *txnTable) GetExtraInfo() *api.SchemaExtra {
	return tbl.extraInfo
}

// dupVectorWithoutNulls returns an owned copy of v with NULL rows removed.
// Expandable constant probes need a flat, writable copy. A single value
// covers every repetition. The caller must Free the result.
func dupVectorWithoutNulls(v *vector.Vector, mp *mpool.MPool) (*vector.Vector, error) {
	if v.IsConst() && !v.IsConstNull() && v.Length() > 0 && (v.GetType().Oid.IsFloat() || v.GetType().IsVarlen()) {
		out := vector.NewVec(*v.GetType())
		if err := out.UnionOne(v, 0, mp); err != nil {
			out.Free(mp)
			return nil, err
		}
		return out, nil
	}
	if !v.HasNull() {
		if v.AllocationAccountSelection() != nil {
			// PK validation borrows caller-owned data. Its locally sorted copy is a
			// short-lived transaction-engine owner, not a continuation of the
			// statement owner, so make that ownership exit explicit.
			return v.DupOffHeapWithAllocation(mp, nil)
		}
		return v.Dup(mp)
	}
	filtered := vector.NewVec(*v.GetType())
	nsp := v.GetNulls()
	for i := 0; i < v.Length(); i++ {
		if !nsp.Contains(uint64(i)) {
			if err := filtered.UnionOne(v, int64(i), mp); err != nil {
				filtered.Free(mp)
				return nil, err
			}
		}
	}
	return filtered, nil
}
