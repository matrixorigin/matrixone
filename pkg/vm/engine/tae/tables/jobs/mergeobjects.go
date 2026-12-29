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

package jobs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/txnentries"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"go.uber.org/zap"
)

type mergeObjectsTask struct {
	*tasks.BaseTask
	txn               txnif.AsyncTxn
	rt                *dbutils.Runtime
	mergedObjs        []*catalog.ObjectEntry
	mergedObjsHandle  []handle.Object
	mergedBlkCnt      []int
	totalMergedBlkCnt int
	createdBObjs      []*catalog.ObjectEntry
	commitEntry       *api.MergeCommitEntry
	transferTable     *mergesort.TransferTable
	tableEntry        *catalog.TableEntry
	did, tid          uint64
	isTombstone       bool

	level int8
	note  string

	blkCnt     []int
	nMergedBlk []int
	schema     *catalog.Schema
	idxs       []int
	attrs      []string

	targetObjSize uint32

	createAt time.Time

	segmentID *objectio.Segmentid
	num       uint16

	arena      *objectio.WriteArena
	tnDataBats []*batch.BatchWithDeletes // cached TN batch wrappers, one per merged object
}

func NewMergeObjectsTask(
	ctx *tasks.Context,
	txn txnif.AsyncTxn,
	mergedObjs []*catalog.ObjectEntry,
	rt *dbutils.Runtime,
	targetObjSize uint32,
	isTombstone bool) (task *mergeObjectsTask, err error) {
	return newMergeObjectsTask(ctx, txn, mergedObjs, rt, targetObjSize, isTombstone, false)
}

// NewMergeObjectsTaskExact rejects the entire named-object request if any
// input disappeared before the transaction task was created.
func NewMergeObjectsTaskExact(
	ctx *tasks.Context,
	txn txnif.AsyncTxn,
	mergedObjs []*catalog.ObjectEntry,
	rt *dbutils.Runtime,
	targetObjSize uint32,
	isTombstone bool) (task *mergeObjectsTask, err error) {
	return newMergeObjectsTask(ctx, txn, mergedObjs, rt, targetObjSize, isTombstone, true)
}

func newMergeObjectsTask(
	ctx *tasks.Context,
	txn txnif.AsyncTxn,
	mergedObjs []*catalog.ObjectEntry,
	rt *dbutils.Runtime,
	targetObjSize uint32,
	isTombstone bool,
	requireComplete bool) (task *mergeObjectsTask, err error) {
	objs := mergedObjs
	mergedObjs = make([]*catalog.ObjectEntry, 0, len(objs))
	for _, obj := range objs {
		if requireComplete {
			if obj == nil {
				return nil, moerr.NewInvalidInputNoCtx("specified merge object is no longer available")
			}
			// A drop installs a new version; the captured entry may remain active.
			current, lookupErr := obj.GetTable().GetObjectByID(obj.ID(), isTombstone)
			if lookupErr != nil || current == nil || current.HasDropIntent() {
				return nil, moerr.NewInvalidInputNoCtx("specified merge object is no longer available")
			}
			obj = current
		} else if obj.HasDropIntent() {
			continue
		}
		mergedObjs = append(mergedObjs, obj)
	}

	if len(mergedObjs) == 0 {
		logutil.Infof("[MERGE-EMPTY] no object to merge, don't worry")
		return nil, moerr.GetOkStopCurrRecur()
	}

	task = &mergeObjectsTask{
		txn:              txn,
		rt:               rt,
		did:              mergedObjs[0].GetTable().GetDB().ID,
		tid:              mergedObjs[0].GetTable().ID,
		mergedObjs:       mergedObjs,
		mergedObjsHandle: make([]handle.Object, len(mergedObjs)),
		mergedBlkCnt:     make([]int, len(mergedObjs)),
		isTombstone:      isTombstone,
		nMergedBlk:       make([]int, len(mergedObjs)),
		blkCnt:           make([]int, len(mergedObjs)),
		tnDataBats:       make([]*batch.BatchWithDeletes, len(mergedObjs)),
		targetObjSize:    targetObjSize,
		createAt:         time.Now(),
		segmentID:        objectio.NewSegmentid(),
	}

	database, err := txn.GetDatabaseByID(task.did)
	if err != nil {
		return
	}
	rel, err := database.GetRelationByID(task.tid)
	if err != nil {
		return
	}

	for i, obj := range mergedObjs {
		if obj.IsTombstone != isTombstone {
			panic(fmt.Sprintf("task.IsTombstone %v, object %v %v", isTombstone, obj.ID().String(), obj.IsTombstone))
		}
		task.mergedBlkCnt[i] = task.totalMergedBlkCnt
		task.blkCnt[i] = obj.BlockCnt()
		task.totalMergedBlkCnt += task.blkCnt[i]

		objHandle, err := rel.GetObject(obj.ID(), isTombstone)
		if err != nil {
			return nil, err
		}
		task.mergedObjsHandle[i] = objHandle
	}

	task.schema = rel.Schema(isTombstone).(*catalog.Schema)
	task.tableEntry = rel.GetMeta().(*catalog.TableEntry)
	task.idxs = make([]int, 0, len(task.schema.ColDefs)-1)
	task.attrs = make([]string, 0, len(task.schema.ColDefs)-1)
	for _, def := range task.schema.ColDefs {
		if def.IsPhyAddr() {
			continue
		}
		task.idxs = append(task.idxs, def.Idx)
		task.attrs = append(task.attrs, def.Name)
	}
	task.idxs = append(task.idxs, objectio.SEQNUM_COMMITTS)
	task.attrs = append(task.attrs, objectio.TombstoneAttr_CommitTs_Attr)
	task.BaseTask = tasks.NewBaseTask(task, tasks.DataCompactionTask, ctx)

	if task.targetObjSize > 0 {
		task.arena = objectio.GetArena(objectio.ArenaLarge)
	}
	return
}

func (task *mergeObjectsTask) SetLevel(level int8) {
	task.level = level
}

func (task *mergeObjectsTask) SetTaskSourceNote(note string) {
	task.note = note
}

func (task *mergeObjectsTask) TaskSourceNote() string {
	return task.note
}

func (task *mergeObjectsTask) GetObjectCnt() int {
	return len(task.mergedObjs)
}

func (task *mergeObjectsTask) GetBlkCnts() []int {
	return task.blkCnt
}

func (task *mergeObjectsTask) GetAccBlkCnts() []int {
	return task.mergedBlkCnt
}

func (task *mergeObjectsTask) GetBlockMaxRows() uint32 {
	return task.schema.Extra.BlockMaxRows
}

func (task *mergeObjectsTask) GetObjectMaxBlocks() uint16 {
	return uint16(task.schema.Extra.ObjectMaxBlocks)
}

func (task *mergeObjectsTask) GetTargetObjSize() uint32 {
	return task.targetObjSize
}

func (task *mergeObjectsTask) GetSortKeyPos() int {
	sortKeyPos := -1
	if task.schema.HasSortKey() {
		sortKeyPos = task.schema.GetSingleSortKeyIdx()
	}
	return sortKeyPos
}

func (task *mergeObjectsTask) GetSortKeyType() types.Type {
	if task.schema.HasSortKey() {
		return task.schema.GetSingleSortKeyType()
	}
	return types.Type{}
}

// impl DisposableVecPool
func (task *mergeObjectsTask) GetVector(typ *types.Type) (*vector.Vector, func()) {
	v := task.rt.VectorPool.Transient.GetVector(typ)
	return v, func() { vector.ReleaseVector(v) }
}

func (task *mergeObjectsTask) GetMPool() *mpool.MPool {
	return task.rt.VectorPool.Transient.GetMPool()
}

// The merge snapshot may predate a DROP. Consult the original catalog
// entries, not the current binding of a possibly reused name. Only call
// before HandleMergeEntryInTxn takes ownership of the transfer table.
func (task *mergeObjectsTask) checkMergeTarget() error {
	if task.tableEntry.IsActive() {
		return nil
	}
	if task.transferTable != nil {
		task.transferTable.Release()
		task.transferTable = nil
	}
	return mergesort.ErrMergeTargetDropped
}

func (task *mergeObjectsTask) LoadNextBatch(
	ctx context.Context, objIdx uint32, reuseBatch *batch.Batch,
) (*batch.Batch, *nulls.Nulls, func(), error) {
	if objIdx >= uint32(len(task.mergedObjs)) {
		panic("invalid objIdx")
	}
	if task.nMergedBlk[objIdx] >= task.blkCnt[objIdx] {
		return nil, nil, nil, mergesort.ErrNoMoreBlocks
	}
	if err := task.checkMergeTarget(); err != nil {
		return nil, nil, nil, err
	}
	var err error
	var data *batch.BatchWithDeletes
	var retBatch *batch.Batch

	// Zero-copy mode: always get a fresh TN batch so vectors wrap
	// fileservice buffers directly (no CloneVector allocation).
	ctx = tables.WithScanNoCopy(ctx)

	if reuseBatch != nil {
		retBatch = reuseBatch
	}

	// releaseF frees the current TN batch's IOVector buffers and closes
	// its vectors. The merger calls this before loading the next block.
	// Close() calls DataRelease automatically.
	releaseF := func() {
		if d := task.tnDataBats[objIdx]; d != nil {
			d.Close()
			task.tnDataBats[objIdx] = nil
		}
	}

	defer func() {
		if err != nil {
			releaseF()
		}
	}()

	obj := task.mergedObjsHandle[objIdx]
	// The merge holds one batch per input object and bypasses the caches.
	// Avoid downloading and pinning other blocks between this block's columns.
	policy := fileservice.Policy(fileservice.SkipAllCache)
	if !task.isTombstone {
		policy |= fileservice.SplitExpensiveRanges
	}
	ctx = fileservice.WithFileServicePolicy(ctx, policy)
	ctx = tables.WithPreservePhysicalRows(ctx)
	if task.isTombstone {
		err = obj.Scan(
			ctx,
			&data,
			uint16(task.nMergedBlk[objIdx]),
			task.idxs,
			engine.MergeAllocator,
		)
	} else {
		err = obj.HybridScan(
			ctx,
			&data,
			uint16(task.nMergedBlk[objIdx]),
			task.idxs,
			engine.MergeAllocator,
		)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	// Cache the TN batch so releaseF can free it.
	task.tnDataBats[objIdx] = data

	if task.isTombstone {
		mergeStartTS := task.txn.GetStartTS()
		err = vector.ForeachFixed(data.Vecs[0], nil, func(rowID types.Rowid, _ bool, row int) error {
			objectID := rowID.BorrowObjectID()
			obj, err := task.tableEntry.GetObjectByID(objectID, false)
			if err != nil || canPruneTombstoneTarget(obj, mergeStartTS) {
				data.Delete(row, engine.MergeAllocator)
				return nil
			}
			return nil
		})
		if err != nil {
			return nil, nil, nil, err
		}
	}
	if len(task.attrs) != len(data.Vecs) {
		panic(fmt.Sprintf("mismatch %v, %v, %v", task.attrs, len(task.attrs), len(data.Vecs)))
	}
	task.nMergedBlk[objIdx]++

	if retBatch == nil {
		retBatch = batch.NewWithSize(len(task.attrs))
	}
	// Re-wire CN batch vectors to the new TN batch's downstream vectors.
	for i, idx := range task.idxs {
		if idx == objectio.SEQNUM_COMMITTS {
			id := slices.Index(task.attrs, objectio.TombstoneAttr_CommitTs_Attr)
			retBatch.Vecs[id] = data.Vecs[i]
		} else {
			retBatch.Vecs[idx] = data.Vecs[i]
		}
	}

	// RelLogicalID COMPAT
	if task.tid == 2 && !task.isTombstone {
		// reuse the rel_id column
		logical_idx := slices.Index(task.attrs, pkgcatalog.SystemRelAttr_LogicalID)
		if data.Vecs[logical_idx].IsConstNull() {
			tid_idx := slices.Index(task.attrs, pkgcatalog.SystemRelAttr_ID)
			retBatch.Vecs[logical_idx] = data.Vecs[tid_idx]
			logutil.Info("LIDX-DEBUG vector sub", zap.Int("logical_id", data.Length()))
		}
	}

	retBatch.SetRowCount(data.Length())
	return retBatch, data.Deletes, releaseF, nil
}

// canPruneTombstoneTarget reports whether a target data object was already
// dropped at the tombstone merge's snapshot. A later drop belongs to a
// concurrent data-object generation, so this merge must retain the tombstone;
// a subsequent merge can prune it after the drop enters its snapshot.
func canPruneTombstoneTarget(target *catalog.ObjectEntry, mergeStartTS types.TS) bool {
	if !target.HasDropCommitted() {
		return false
	}
	dropTS := target.GetDeleteAt()
	return dropTS.LE(&mergeStartTS)
}

func (task *mergeObjectsTask) GetCommitEntry() *api.MergeCommitEntry {
	if task.commitEntry == nil {
		return task.prepareCommitEntry()
	}
	return task.commitEntry
}

func (task *mergeObjectsTask) SetTransferTable(t *mergesort.TransferTable) {
	task.transferTable = t
}

func (task *mergeObjectsTask) prepareCommitEntry() *api.MergeCommitEntry {
	commitEntry := &api.MergeCommitEntry{}
	commitEntry.DbId = task.did
	commitEntry.TblId = task.tid
	commitEntry.TableName = task.schema.Name
	commitEntry.StartTs = task.txn.GetStartTS().ToTimestamp()
	commitEntry.Level = int32(task.level)
	for _, o := range task.mergedObjs {
		obj := *o.GetObjectStats()
		commitEntry.MergedObjs = append(commitEntry.MergedObjs, obj[:])
	}
	task.commitEntry = commitEntry
	// leave mapping to ReadMergeAndWrite
	return commitEntry
}

func (task *mergeObjectsTask) PrepareNewWriter() *ioutil.BlockWriter {
	seqnums := make([]uint16, 0, len(task.schema.ColDefs)-1)
	for _, def := range task.schema.ColDefs {
		if def.IsPhyAddr() {
			continue
		}
		seqnums = append(seqnums, def.SeqNum)
	}
	seqnums = append(seqnums, objectio.SEQNUM_COMMITTS)
	sortkeyIsPK := false
	sortkeyPos := -1

	if task.schema.HasPK() {
		sortkeyPos = task.schema.GetSingleSortKeyIdx()
		sortkeyIsPK = true
	} else if task.schema.HasSortKey() {
		sortkeyPos = task.schema.GetSingleSortKeyIdx()
	}
	if task.arena != nil {
		task.arena.Reset()
	}
	writer := ioutil.ConstructWriterWithSegmentID(
		task.segmentID,
		task.num,
		task.schema.Version,
		seqnums,
		sortkeyPos,
		sortkeyIsPK,
		task.isTombstone,
		task.rt.Fs,
		task.arena,
	)
	if !task.isTombstone && task.schema.HasFakePK() {
		writer.SetFakePK(uint16(task.schema.GetPrimaryKey().Idx))
	}
	if !task.isTombstone {
		writer.SetDictColumns()
	}
	task.num++
	return writer
}

func (task *mergeObjectsTask) DoTransfer() bool {
	return !task.isTombstone && !strings.Contains(task.schema.Comment, pkgcatalog.MO_COMMENT_NO_DEL_HINT)
}

func (task *mergeObjectsTask) HasBigDelEvent() bool {
	startTS := task.txn.GetStartTS()
	return task.rt.BigDeleteHinter.HasBigDelAfter(task.tid, &startTS)
}

func (task *mergeObjectsTask) Name() string {
	return fmt.Sprintf("[MT-%d]-%d-%s", task.ID(), task.tid, task.schema.Name)
}

func (task *mergeObjectsTask) Execute(ctx context.Context) (err error) {
	phaseDesc := ""
	defer func() {
		if task.arena != nil {
			task.arena.Reset()
			objectio.PutArena(task.arena)
			task.arena = nil
		}
		// Close any TN batches that weren't released by the last-block releaseF.
		// On early exit (error/cancel), non-last-block releaseF only calls
		// CleanOnlyData on the CN batch but doesn't close the TN batch,
		// leaking its mpool memory.
		for i, bat := range task.tnDataBats {
			if bat != nil {
				bat.Close()
				task.tnDataBats[i] = nil
			}
		}
		if errors.Is(err, mergesort.ErrMergeTargetDropped) {
			logutil.Info("[MERGE-STOP]", zap.String("task", task.Name()),
				zap.String("phase", phaseDesc), zap.Error(err))
		} else if err != nil {
			logutil.Error("[MERGE-ERR]",
				zap.String("task", task.Name()),
				zap.String("phase", phaseDesc),
				zap.Error(err),
			)
		}
		if err != nil {
			if task.commitEntry == nil || len(task.commitEntry.CreatedObjs) == 0 {
				return
			}
			fs := task.rt.Fs
			cleanup := func() error {
				ctx, cancel := context.WithTimeoutCause(context.Background(), 2*time.Minute, moerr.CausePrepareRollback2)
				defer cancel()
				for _, obj := range task.commitEntry.CreatedObjs {
					stat := objectio.ObjectStats(obj)
					name := stat.ObjectName().String()
					if deleteErr := fs.Delete(ctx, name); deleteErr != nil && !moerr.IsMoErrCode(deleteErr, moerr.ErrFileNotFound) {
						logutil.Warnf("[MergeObjects] delete failed task output %s: %v", name, deleteErr)
					}
				}
				return nil
			}
			// For IO tasks, dispatch by round robin; scope can be nil.
			if _, scheduleErr := task.rt.Scheduler.ScheduleScopedFn(&tasks.Context{}, tasks.IOTask, nil, cleanup); scheduleErr != nil {
				logutil.Warnf("[MergeObjects] schedule failed task output cleanup: %v", scheduleErr)
				_ = cleanup()
			}
		}
	}()
	begin := time.Now()

	if time.Since(task.createAt) > time.Second*10 {
		logutil.Warn(
			"[MERGE-SLOW-SCHED]",
			zap.String("task", task.Name()),
			zap.Any("duration", time.Since(task.createAt)),
		)
	}

	sortkeyPos := -1
	if task.schema.HasSortKey() {
		sortkeyPos = task.schema.GetSingleSortKeyIdx()
	}
	if task.HasBigDelEvent() {
		return moerr.NewInternalErrorNoCtxf("LockMerge give up in exec %v", task.Name())
	}
	phaseDesc = "1-DoMergeAndWrite"
	if err = mergesort.DoMergeAndWrite(ctx, task.txn.String(), sortkeyPos, task); err != nil {
		return err
	}

	phaseDesc = "2-HandleMergeEntryInTxn"
	// DROP may have committed during the last scan or output write.
	if err = task.checkMergeTarget(); err != nil {
		return err
	}
	if task.createdBObjs, err = HandleMergeEntryInTxn(
		ctx,
		task.txn,
		task.Name(),
		task.commitEntry,
		task.transferTable,
		task.rt,
		task.isTombstone,
	); err != nil {
		return err
	}

	if task.isTombstone {
		v2.TaskTombstoneMergeDurationHistogram.Observe(time.Since(begin).Seconds())
	} else {
		v2.TaskDataMergeDurationHistogram.Observe(time.Since(begin).Seconds())
	}

	return nil
}

func HandleMergeEntryInTxn(
	ctx context.Context,
	txn txnif.AsyncTxn,
	taskName string,
	entry *api.MergeCommitEntry,
	transferTable *mergesort.TransferTable,
	rt *dbutils.Runtime,
	isTombstone bool,
) (createdObjs []*catalog.ObjectEntry, err error) {
	transferTableOwned := true
	defer func() {
		if err != nil && transferTableOwned && transferTable != nil {
			transferTable.Release()
		}
	}()

	database, err := txn.GetDatabaseByID(entry.DbId)
	if err != nil {
		return nil, err
	}
	rel, err := database.GetRelationByID(entry.TblId)
	if err != nil {
		return nil, err
	}

	mergedObjs := make([]*catalog.ObjectEntry, 0, len(entry.MergedObjs))
	createdObjs = make([]*catalog.ObjectEntry, 0, len(entry.CreatedObjs))
	ids := make([]*model.ID, 0, len(entry.MergedObjs)*2)

	// drop merged blocks and objects
	for _, item := range entry.MergedObjs {
		drop := objectio.ObjectStats(item)
		objID := drop.ObjectName().ObjectId()
		obj, err := rel.GetObject(objID, isTombstone)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
				logutil.Infof("[MERGE-EOB] LockMerge %v %v", objID.ShortStringEx(), err)
			}
			return nil, err
		}
		mergedObjs = append(mergedObjs, obj.GetMeta().(*catalog.ObjectEntry))
		if err = rel.SoftDeleteObject(objID, isTombstone); err != nil {
			return nil, err
		}
	}

	sorted := false
	if rel.GetMeta().(*catalog.TableEntry).GetLastestSchema(isTombstone).HasSortKey() {
		sorted = true
	}
	// construct new object,
	for _, stats := range entry.CreatedObjs {
		stats := objectio.ObjectStats(stats)
		objID := stats.ObjectName().ObjectId()
		// set stats and sorted property
		objstats := objectio.NewObjectStatsWithObjectID(objID, false, sorted, false)
		err := objectio.SetObjectStats(objstats, &stats)
		// another site to SetLevel is in commiting append in table space
		if entry.Level > 0 || objstats.OriginSize() > options.DefaultMinOsizeQualifiedBytes {
			// for layzer > 0, bump up level
			// for layzer 0, only bump up level when the produced object's origin size > 90MB
			if entry.Level < 7 {
				objstats.SetLevel(int8(entry.Level + 1))
			} else {
				objstats.SetLevel(7)
			}
		}
		if err != nil {
			return nil, err
		}
		obj, err := rel.CreateNonAppendableObject(
			isTombstone,
			new(objectio.CreateObjOpt).WithObjectStats(objstats).WithIsTombstone(isTombstone))
		if err != nil {
			return nil, err
		}
		createdObjs = append(createdObjs, obj.GetMeta().(*catalog.ObjectEntry))
	}

	txnEntry, err := txnentries.NewMergeObjectsEntry(
		ctx,
		txn,
		taskName,
		rel,
		mergedObjs,
		createdObjs,
		transferTable,
		isTombstone,
		rt,
	)
	// NewMergeObjectsEntry owns transferTable even when its preparation fails:
	// its error path rolls the transfer state back before returning.
	transferTableOwned = false
	if err != nil {
		return nil, err
	}

	if isTombstone {
		if err = txn.LogTxnEntry(
			entry.DbId, entry.TblId, txnEntry, nil, ids,
		); err != nil {
			txnEntry.RollbackTransferState()
			return nil, err
		}
	} else {
		if err = txn.LogTxnEntry(
			entry.DbId, entry.TblId, txnEntry, ids, nil,
		); err != nil {
			txnEntry.RollbackTransferState()
			return nil, err
		}
	}

	return createdObjs, nil
}

func (task *mergeObjectsTask) GetTotalSize() uint64 {
	totalSize := uint64(0)
	for _, obj := range task.mergedObjs {
		totalSize += uint64(obj.OriginSize())
	}
	return totalSize
}

func (task *mergeObjectsTask) GetTotalRowCnt() uint32 {
	totalRowCnt := 0
	for _, obj := range task.mergedObjs {
		totalRowCnt += int(obj.Rows())
	}
	return uint32(totalRowCnt)
}

// for UT
func (task *mergeObjectsTask) GetCreatedObjects() []*catalog.ObjectEntry {
	return task.createdBObjs
}
