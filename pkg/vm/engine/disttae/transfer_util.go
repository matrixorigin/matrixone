// Copyright 2021-2024 Matrix Origin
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

package disttae

import (
	"context"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/objectio/mergeutil"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"go.uber.org/zap"
)

type UT_ForceTransCheck struct{}

type TransferOption func(*TransferFlow)

const (
	// RowID transfer has a material fixed cost: every batch constructs an IN
	// filter, prunes replacement objects, and builds a reader.  One object block
	// (8192 rows) made large updates pay that setup cost thousands of times.
	// Aggregate up to eight blocks, with an 8 MiB soft limit that flushes wide
	// primary keys at the next source-batch boundary.
	transferBatchRowLimit  = objectio.BlockMaxRows * 8
	transferBatchSizeLimit = mpool.MB * 8
)

func transferBatchLimitReached(rowCount, byteSize int, sourceBatchDone bool) bool {
	if rowCount == 0 {
		return false
	}
	if rowCount >= transferBatchRowLimit {
		return true
	}
	// Computing Batch.Size for every row would add work to the hot path.  The
	// source reader already bounds its batches, so enforce the byte limit once
	// per source batch and bound any overshoot by that source batch.
	return sourceBatchDone && byteSize >= transferBatchSizeLimit
}

func newDeletedObjectFilter(
	deletedObjects []objectio.ObjectStats,
) func(*objectio.ObjectId) bool {
	deletedObjectIDs := make(map[types.Objectid]struct{}, len(deletedObjects))
	for i := range deletedObjects {
		deletedObjectIDs[*deletedObjects[i].ObjectName().ObjectId()] = struct{}{}
	}
	return func(objID *objectio.ObjectId) bool {
		_, deleted := deletedObjectIDs[*objID]
		return deleted
	}
}

// transferTombstoneBlocks selects each matching block once, in the original
// reader order. A tombstone object can span many data objects, only some of
// which were replaced during this transaction. Zone maps can admit false
// positives; processOneBatch still checks every RowID against the exact set.
func transferTombstoneBlocks(
	ctx context.Context, fs fileservice.FileService,
	deleted, tombstones []objectio.ObjectStats,
) (objectio.BlockInfoSlice, int, error) {
	ids := make([]types.Objectid, len(deleted))
	for i := range deleted {
		ids[i] = *deleted[i].ObjectName().ObjectId()
	}
	// Object file numbers are compared numerically, not as raw bytes.
	sort.Slice(ids, func(i, j int) bool { return ids[i].LT(&ids[j]) })
	overlaps := func(zm objectio.ZoneMap) bool {
		if !zm.IsInited() || zm.GetType() != types.T_Rowid {
			return true
		}
		// The first deleted ID >= the minimum is the only one we need to test.
		i := sort.Search(len(ids), func(i int) bool { return !zm.RowidPrefixGT(ids[i][:]) })
		return i < len(ids) && zm.RowidPrefixEq(ids[i][:])
	}
	var blocks objectio.BlockInfoSlice
	objects := 0
	for i := range tombstones {
		obj := &tombstones[i]
		if !overlaps(obj.SortKeyZoneMap()) {
			continue
		}
		loc := obj.ObjectLocation()
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		if err != nil {
			return nil, 0, err
		}
		data := meta.MustDataMeta()
		before := blocks.Len()
		for j := uint32(0); j < uint32(data.BlockCount()); j++ {
			if overlaps(data.GetBlockMeta(j).MustGetColumn(0).ZoneMap()) {
				blk := obj.ConstructBlockInfo(uint16(j))
				blocks.AppendBlockInfo(&blk)
			}
		}
		if blocks.Len() != before {
			objects++
		}
	}
	return blocks, objects, nil
}

func ConstructCNTombstoneObjectsTransferFlow(
	ctx context.Context,
	start, end types.TS,
	table *txnTable,
	txn *Transaction,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (*TransferFlow, []zap.Field, error) {

	//ctx := table.proc.Load().Ctx
	state, err := table.getPartitionState(ctx)
	if err != nil {
		return nil, nil, err
	}

	var logs []zap.Field

	newDataObjects, deletedObjects := state.CollectObjectsBetween(start, end)

	logs = append(logs,
		zap.Int("newDataObjects", len(newDataObjects)),
		zap.Int("deletedObjects", len(deletedObjects)))

	if len(newDataObjects) == 0 || len(deletedObjects) == 0 {
		return nil, logs, nil
	}

	tombstoneObjects := make([]objectio.ObjectStats, 0)

	for _, e := range txn.writes {
		if e.tableId != table.tableId || e.databaseId != table.db.databaseId {
			continue
		}

		if e.fileName != "" && e.typ == DELETE {
			for i := range e.bat.Vecs[0].Length() {
				stats := objectio.ObjectStats(e.bat.Vecs[0].GetBytesAt(i))
				tombstoneObjects = append(tombstoneObjects, stats)
			}
		}
	}

	logs = append(logs, zap.Int("origin-tombstoneObjects", len(tombstoneObjects)))

	blocks, objects, err := transferTombstoneBlocks(ctx, fs, deletedObjects, tombstoneObjects)
	if err != nil || blocks.Len() == 0 {
		return nil, logs, err
	}
	logs = append(logs, zap.Int("coarse-tombstoneObjects", objects), zap.Int("transfer-tombstoneBlocks", blocks.Len()))

	// Only tombstones that point at an object deleted in this exact transfer
	// window need to move. Live appendable objects are intentionally absent
	// from PartitionState's persisted-object index, so treating an unknown
	// object as deleted would incorrectly stage their tombstones.
	isObjectDeletedFn := newDeletedObjectFilter(deletedObjects)

	pkColIdx := table.tableDef.Name2ColIndex[table.tableDef.Pkey.PkeyColName]
	pkCol := table.tableDef.Cols[pkColIdx]
	rel := readutil.NewBlockListRelationData(0)
	rel.SetBlockList(blocks)
	ts := end.ToTimestamp()
	r := readutil.NewSimpleReader(
		ctx, readutil.NewRemoteDataSource(ctx, fs, ts, rel), fs, ts,
		readutil.WithColumns(
			[]uint16{0, 1},
			[]types.Type{types.T_Rowid.ToType(), plan2.ExprType2Type(&pkCol.Typ)},
		),
	)

	flow := ConstructTransferFlow(
		table,
		objectio.HiddenColumnSelection_None,
		r, isObjectDeletedFn, newDataObjects,
		mp, fs,
	)

	return flow, logs, nil
}

func ConstructTransferFlow(
	table *txnTable,
	hiddenSelection objectio.HiddenColumnSelection,
	sourcer engine.Reader,
	isObjectDeletedFn func(*objectio.ObjectId) bool,
	newDataObjects []objectio.ObjectStats,
	mp *mpool.MPool,
	fs fileservice.FileService,
	opts ...TransferOption,
) *TransferFlow {
	flow := &TransferFlow{
		table:             table,
		hiddenSelection:   hiddenSelection,
		sourcer:           sourcer,
		isObjectDeletedFn: isObjectDeletedFn,
		newDataObjects:    newDataObjects,
		mp:                mp,
		fs:                fs,
	}
	for _, opt := range opts {
		opt(flow)
	}
	flow.fillDefaults()
	return flow
}

type TransferFlow struct {
	table             *txnTable
	hiddenSelection   objectio.HiddenColumnSelection
	sourcer           engine.Reader
	isObjectDeletedFn func(*objectio.ObjectId) bool
	newDataObjects    []objectio.ObjectStats
	buffer            *containers.OneSchemaBatchBuffer
	staged            *batch.Batch
	sinker            *ioutil.Sinker
	mp                *mpool.MPool
	fs                fileservice.FileService

	transferred struct {
		rowCnt     int
		objDetails map[string]int
	}
}

func (flow *TransferFlow) fillDefaults() {
	pkType := plan2.ExprType2Type(&flow.table.tableDef.Cols[flow.table.primaryIdx].Typ)
	if flow.buffer == nil {
		attrs, attrTypes := objectio.GetTombstoneSchema(
			pkType, flow.hiddenSelection,
		)
		flow.buffer = containers.NewOneSchemaBatchBuffer(
			mpool.MB*8,
			attrs,
			attrTypes,
			false,
		)
	}
	if flow.sinker == nil {
		flow.sinker = ioutil.NewTombstoneSinker(
			flow.hiddenSelection,
			pkType,
			flow.mp,
			flow.fs,
			ioutil.WithBuffer(flow.buffer, false),
			ioutil.WithMemorySizeThreshold(mpool.MB*16),
			ioutil.WithTailSizeCap(0),
			//readutil.WithAllMergeSorted(),
		)
	}

	flow.transferred.objDetails = make(map[string]int)
}

func (flow *TransferFlow) getBuffer() *batch.Batch {
	return flow.buffer.Fetch()
}

func (flow *TransferFlow) putBuffer(bat *batch.Batch) {
	flow.buffer.Putback(bat, flow.mp)
}

func (flow *TransferFlow) Process(ctx context.Context) error {
	for {
		buffer := flow.getBuffer()
		defer flow.putBuffer(buffer)
		done, err := flow.sourcer.Read(ctx, buffer.Attrs, nil, flow.mp, buffer)
		if err != nil {
			return err
		}
		if done {
			break
		}
		if err := flow.processOneBatch(ctx, buffer); err != nil {
			return err
		}
	}

	if err := flow.transferStaged(ctx); err != nil {
		return err
	}

	return flow.sinker.Sync(ctx)
}

func (flow *TransferFlow) getStaged() *batch.Batch {
	if flow.staged == nil {
		flow.staged = flow.getBuffer()
	}
	return flow.staged
}

func (flow *TransferFlow) orphanStaged() {
	flow.putBuffer(flow.staged)
	flow.staged = nil
}

func (flow *TransferFlow) processOneBatch(ctx context.Context, buffer *batch.Batch) error {
	rowids := vector.MustFixedColWithTypeCheck[types.Rowid](buffer.Vecs[0])
	var (
		last    *objectio.ObjectId
		deleted bool
	)
	staged := flow.getStaged()
	for i, rowid := range rowids {
		objectid := rowid.BorrowObjectID()
		if last == nil || !objectid.EQ(last) {
			deleted = flow.isObjectDeletedFn(objectid)
			last = objectid
		}
		if !deleted {
			continue
		}
		if err := staged.UnionOne(buffer, int64(i), flow.mp); err != nil {
			return err
		}

		flow.transferred.rowCnt++
		flow.transferred.objDetails[objectid.ShortStringEx()]++

		if transferBatchLimitReached(staged.RowCount(), 0, false) {
			if err := flow.transferStaged(ctx); err != nil {
				return err
			}
			staged = flow.getStaged()
		}
	}
	if transferBatchLimitReached(staged.RowCount(), staged.Size(), true) {
		return flow.transferStaged(ctx)
	}
	return nil
}

func (flow *TransferFlow) transferStaged(ctx context.Context) error {
	staged := flow.getStaged()
	if staged.RowCount() == 0 {
		return nil
	}

	// sort staged batch by primary key
	// TODO: do not sort if fake pk
	if err := mergeutil.SortColumnsByIndex(
		staged.Vecs,
		1,
		flow.mp,
	); err != nil {
		return err
	}
	result := flow.getBuffer()
	defer flow.putBuffer(result)

	if err := doTransferRowids(
		ctx,
		flow.table,
		flow.newDataObjects,
		staged.Vecs[0], // rowid intents
		result.Vecs[0], // rowid results
		staged.Vecs[1], // pk intents
		result.Vecs[1], // pks results
		flow.mp,
		flow.fs,
	); err != nil {
		return err
	}

	flow.orphanStaged()

	result.SetRowCount(result.Vecs[0].Length())
	return flow.sinker.Write(ctx, result)
}

func (flow *TransferFlow) GetResult() ([]objectio.ObjectStats, []*batch.Batch) {
	return flow.sinker.GetResult()
}

func (flow *TransferFlow) Close() error {
	if flow.sourcer != nil {
		flow.sourcer.Close()
		flow.sourcer = nil
	}
	if flow.sinker != nil {
		flow.sinker.Close()
		flow.sinker = nil
	}
	if flow.buffer != nil {
		flow.buffer.Close(flow.mp)
		flow.buffer = nil
	}
	if flow.staged != nil {
		flow.staged.Clean(flow.mp)
		flow.staged = nil
	}
	flow.mp = nil
	flow.table = nil
	flow.transferred.objDetails = nil
	return nil
}
