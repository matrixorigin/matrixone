// Copyright 2021-2024 Matrix Origin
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

package multi_update

import (
	"bytes"
	"context"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/partitionprune"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A key-changing UPDATE may both leave and enter the same partition in
// one batch. A writer retains its projections until flush.
type partitionWriterKey struct {
	tableID    uint64
	deleteOnly bool
}

type PartitionMultiUpdate struct {
	vm.OperatorBase

	raw              *MultiUpdate
	affectedRows     uint64
	tableID          uint64
	meta             partition.PartitionMetadata
	mainTableDef     *sqlplan.TableDef
	mainIndexes      []*MultiUpdateCtx
	partitionIndexes map[uint64]map[uint64]engine.Relation
	writers          map[partitionWriterKey]*s3WriterDelegate
	freeWriters      []*s3WriterDelegate
}

func NewPartitionMultiUpdate(
	raw *MultiUpdate,
	tableID uint64,
) vm.Operator {
	if raw.Action == UpdateFlushS3Info {
		return raw
	}

	return &PartitionMultiUpdate{
		raw:     raw,
		tableID: tableID,
	}
}

func NewPartitionMultiUpdateFrom(
	from *PartitionMultiUpdate,
) vm.Operator {
	op := NewArgument()
	op.MultiUpdateCtx = from.raw.MultiUpdateCtx
	op.Action = from.raw.Action
	op.IsRemote = from.raw.IsRemote
	op.IsOnduplicateKeyUpdate = from.raw.IsOnduplicateKeyUpdate
	op.CountDeleteAffectRows = from.raw.CountDeleteAffectRows
	op.RejectZeroTemporal = from.raw.RejectZeroTemporal
	op.Engine = from.raw.Engine
	return NewPartitionMultiUpdate(op, from.tableID)
}

func (op *PartitionMultiUpdate) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": partition_multi_update")
}

// GetMultiUpdate exposes the logical projections for pipeline serialization.
func (op *PartitionMultiUpdate) GetMultiUpdate() *MultiUpdate {
	return op.raw
}

func (op *PartitionMultiUpdate) OpType() vm.OpType {
	return vm.PartitionMultiUpdate
}

func (op *PartitionMultiUpdate) Prepare(
	proc *process.Process,
) error {
	if op.OpAnalyzer == nil {
		op.OpAnalyzer = process.NewAnalyzer(op.GetIdx(), op.IsFirst, op.IsLast, "partition_multi_update")
	} else {
		op.OpAnalyzer.Reset()
	}

	var err error
	op.meta, _, err = proc.GetPartitionService().GetStorage().GetMetadata(
		proc.Ctx,
		op.tableID,
		proc.GetTxnOperator(),
	)
	if err != nil {
		return err
	}
	_, _, r, err := op.raw.Engine.GetRelationById(
		proc.Ctx,
		proc.GetTxnOperator(),
		op.tableID,
	)
	if err != nil {
		return err
	}
	if r == nil {
		return moerr.NewInternalErrorf(proc.Ctx, "missing partitioned table %d", op.tableID)
	}
	op.mainTableDef = nil
	op.mainIndexes = op.mainIndexes[:0]
	for _, c := range op.raw.MultiUpdateCtx {
		if !features.IsIndexTable(c.TableDef.FeatureFlag) {
			continue
		}
		if !slices.Contains(r.GetExtraInfo().GetIndexTables(), c.TableDef.TblId) {
			return moerr.NewInternalErrorf(proc.Ctx, "index table %s (%d) not published by partitioned table %d", c.TableDef.Name, c.TableDef.TblId, op.tableID)
		}
		op.mainIndexes = append(op.mainIndexes, c)
	}
	if len(op.mainIndexes) > 0 {
		op.mainTableDef = r.GetTableDef(proc.Ctx)
		op.partitionIndexes = make(map[uint64]map[uint64]engine.Relation, len(op.meta.Partitions))
	} else {
		op.partitionIndexes = nil
	}

	op.raw.OperatorBase = op.OperatorBase
	if err = op.raw.Prepare(proc); err != nil {
		return err
	}

	op.affectedRows = 0
	op.raw.getS3WriterFunc = op.getS3Writer
	op.raw.getFlushableS3WriterFunc = op.getFlushableS3Writer
	op.raw.addAffectedRowsFunc = op.doAddAffectedRows
	op.writers = make(map[partitionWriterKey]*s3WriterDelegate, len(op.meta.Partitions))

	return nil
}

func (op *PartitionMultiUpdate) Call(
	proc *process.Process,
) (vm.CallResult, error) {
	if op.raw.Action == UpdateWriteTable {
		return op.writeTable(proc)
	}
	return op.writeS3(proc)
}

func (op *PartitionMultiUpdate) writeTable(
	proc *process.Process,
) (vm.CallResult, error) {
	input, err := vm.ChildrenCall(
		op.GetChildren(0),
		proc,
		op.raw.OpAnalyzer,
	)
	if err != nil {
		return input, err
	}
	if input.Batch == nil || input.Batch.IsEmpty() {
		return input, nil
	}

	if err := op.writePartitions(proc, input.Batch); err != nil {
		return vm.CallResult{}, err
	}
	return input, nil
}

// REPLACE and key-changing UPDATE can delete and insert in different
// partitions. Local and S3 writers consume the same projected images.
func (op *PartitionMultiUpdate) writePartitions(proc *process.Process, input *batch.Batch) error {
	main := op.raw.MultiUpdateCtx[0]
	if len(main.InsertCols) == 0 {
		return op.writeImage(proc, input, main.PartitionCols, actionDelete)
	}
	action := actionUpdate
	if len(main.PartitionCols) > 0 {
		if err := op.writeImage(proc, input, main.PartitionCols, actionDelete); err != nil {
			return err
		}
		action = actionInsert
	}

	// InsertCols maps table ordinals to absolute batch slots. Keep the
	// full-row fast path when the partition inputs are already in place.
	var slots []int
	if len(op.meta.Partitions) > 0 && (main.InsertCols[0] != 0 || !isContiguousMapping(main.InsertCols)) {
		positions := sqlplan.PartitionColumnPositions(op.meta.Partitions[0].Expr)
		slots = make([]int, len(positions))
		for i, pos := range positions {
			if pos < 0 || int(pos) >= len(main.InsertCols) {
				return moerr.NewInternalErrorf(proc.Ctx, "missing insert partition column %d", pos)
			}
			slots[i] = main.InsertCols[pos]
		}
	}
	return op.writeImage(proc, input, slots, action)
}

func (op *PartitionMultiUpdate) writeImage(proc *process.Process, input *batch.Batch, slots []int, action actionType) error {
	main := op.raw.MultiUpdateCtx[0]
	var identity *vector.Vector
	if action == actionDelete || main.SkipInsertOnNullPk {
		var slot int
		if action == actionDelete {
			if len(main.DeleteCols) == 0 {
				return moerr.NewInternalError(proc.Ctx, "missing partition delete row ID")
			}
			slot = main.DeleteCols[0]
		} else {
			var ok bool
			if slot, ok = mainTableInsertPkInputIdx(main); !ok {
				return moerr.NewInternalError(proc.Ctx, "missing partition insert primary key")
			}
		}
		if slot < 0 || slot >= input.VectorCount() || input.Vecs[slot] == nil {
			return moerr.NewInternalError(proc.Ctx, "invalid partition row identity")
		}
		identity = input.Vecs[slot]
	}
	res, err := partitionprune.PruneImage(proc, input, op.meta, slots, identity)
	if err != nil {
		return err
	}
	defer res.Close()

	// The physical contexts are private to this call. Keep the logical
	// projections intact for the second image, later batches and Reset.
	raw := op.raw
	original, infos, mainTable := raw.MultiUpdateCtx, raw.ctr.updateCtxInfos, raw.mainTable
	defer func() {
		raw.MultiUpdateCtx, raw.ctr.updateCtxInfos, raw.mainTable = original, infos, mainTable
		raw.input = vm.CallResult{}
	}()
	raw.delegated = true
	res.Iter(func(pt partition.Partition, bat *batch.Batch) bool {
		var rel engine.Relation
		_, _, rel, err = raw.Engine.GetRelationById(proc.Ctx, proc.GetTxnOperator(), pt.PartitionID)
		if err != nil {
			return false
		}
		if rel == nil {
			err = moerr.NewInternalErrorf(proc.Ctx, "missing partition table %d", pt.PartitionID)
			return false
		}
		cloned := make([]*MultiUpdateCtx, len(original))
		for i, c := range original {
			r := rel
			if features.IsIndexTable(c.TableDef.FeatureFlag) {
				r, err = op.getPartitionIndex(proc, c.TableDef.TblId, pt.PartitionID, rel)
				if err != nil {
					return false
				}
			}
			cloned[i] = c.clone()
			cloned[i].ObjRef.ObjName = r.GetTableName()
			cloned[i].TableDef = r.GetTableDef(proc.Ctx)
			switch action {
			case actionDelete:
				cloned[i].InsertCols = nil
			case actionInsert:
				cloned[i].DeleteCols = nil
			}
		}
		raw.MultiUpdateCtx = cloned
		raw.resetMultiUpdateCtxs()
		if err = raw.resetMultiSources(proc); err != nil {
			return false
		}
		raw.mainTable = pt.PartitionID
		raw.input = vm.CallResult{Batch: bat}
		_, err = raw.Call(proc)
		return err == nil
	})
	return err
}

func (op *PartitionMultiUpdate) writeS3(
	proc *process.Process,
) (vm.CallResult, error) {
	// Build consumes the child once. Eval may publish many metadata frames;
	// forward each result before asking the producer for another.
	if op.raw.ctr.state != vm.Build {
		return op.raw.Call(proc)
	}
	for {
		input, err := vm.ChildrenCall(
			op.GetChildren(0),
			proc,
			op.raw.OpAnalyzer,
		)
		if err != nil {
			return input, err
		}

		op.raw.delegated = true
		op.raw.input = input

		if input.Batch == nil {
			// Legacy replay needs D. Retire every partition's source/future D
			// before any frame can wait; later partitions cannot run during Eval.
			if proc.Base.ImportMemory == nil {
				for _, writer := range op.writers {
					writer.cleanupUnpublished = true
					if err := writer.flushTail(proc, op.raw.OpAnalyzer); err != nil {
						return vm.CancelResult, err
					}
				}
			}
			if _, err := op.raw.Call(proc); err != nil {
				return input, err
			}
			return op.raw.Call(proc)
		}

		if input.Batch.IsEmpty() {
			continue
		}

		if err := op.writePartitions(proc, input.Batch); err != nil {
			return vm.CallResult{}, err
		}
	}
}

func (op *PartitionMultiUpdate) ExecProjection(
	proc *process.Process,
	input *batch.Batch,
) (*batch.Batch, error) {
	return input, nil
}

func (op *PartitionMultiUpdate) Free(
	proc *process.Process,
	pipelineFailed bool,
	err error,
) {
	op.raw.Free(proc, pipelineFailed, err)
	op.freePartitionWriters(proc, true)
}

func (op *PartitionMultiUpdate) Release() {
	op.raw.Release()
}

func (op *PartitionMultiUpdate) Reset(
	proc *process.Process,
	pipelineFailed bool,
	err error,
) {
	op.raw.Reset(proc, pipelineFailed, err)
	op.freePartitionWriters(proc, false)
}

// The wrapper owns writers in both Build and Eval. A partial execution must
// retire both sets before its grants, temporary files or pools can be reused.
func (op *PartitionMultiUpdate) freePartitionWriters(proc *process.Process, terminal bool) {
	var cleanupCtx context.Context
	var cancel context.CancelFunc
	defer func() {
		if cancel != nil {
			cancel()
		}
	}()
	var retry []*s3WriterDelegate
	free := func(w *s3WriterDelegate) {
		if cleanupCtx == nil && (w.cleanupUnpublished || len(w.pendingCleanupObjects) > 0 || w.hasActiveInsertSinkers()) &&
			!(len(w.pendingCleanupObjects) == 0 && !w.hasActiveInsertSinkers() && w.metadataPass == 1 && w.metadataSpoolRead == w.metadataWritten) {
			cleanupCtx, cancel = pendingObjectCleanupContext(proc)
		}
		err := w.freeWithCleanupContext(proc, cleanupCtx)
		if terminal {
			w.handoffPendingCleanup(err)
		} else if err != nil {
			logutil.Warnf("partition writer cleanup failed: %v", err)
			if len(w.pendingCleanupObjects) > 0 {
				retry = append(retry, w)
			}
		}
	}
	for id, w := range op.writers {
		free(w)
		delete(op.writers, id)
	}
	for _, w := range op.freeWriters {
		free(w)
	}
	op.freeWriters = retry
}

func (op *PartitionMultiUpdate) GetOperatorBase() *vm.OperatorBase {
	return &op.OperatorBase
}

func (op *PartitionMultiUpdate) SetRejectZeroTemporal(reject bool) {
	op.raw.SetRejectZeroTemporal(reject)
	for _, writer := range op.writers {
		writer.rejectZeroTemporal = reject
	}
	for _, writer := range op.freeWriters {
		writer.rejectZeroTemporal = reject
	}
}

func (op *PartitionMultiUpdate) getPartitionIndex(
	proc *process.Process,
	tableID uint64,
	partitionID uint64,
	partitionRel engine.Relation,
) (engine.Relation, error) {
	indexes, ok := op.partitionIndexes[partitionID]
	if !ok {
		// The child may have been built with a different ordering of its
		// logical index definitions. Keep its backing IDs paired with their
		// actual relation names and never carry a parent ordinal across.
		physical := make(map[string]engine.Relation)
		for _, id := range partitionRel.GetExtraInfo().GetIndexTables() {
			if id == 0 {
				continue
			}
			_, _, rel, err := op.raw.Engine.GetRelationById(proc.Ctx, proc.GetTxnOperator(), id)
			if err != nil {
				return nil, err
			}
			if rel == nil {
				return nil, moerr.NewInternalErrorf(proc.Ctx, "missing backing index table %d for partition %d", id, partitionID)
			}
			name := rel.GetTableName()
			if _, exists := physical[name]; exists {
				return nil, moerr.NewInternalErrorf(proc.Ctx, "duplicate backing index table %s for partition %d", name, partitionID)
			}
			physical[name] = rel
		}

		childDef := partitionRel.GetTableDef(proc.Ctx)
		indexes = make(map[uint64]engine.Relation, len(op.mainIndexes))
		for _, c := range op.mainIndexes {
			def, err := catalog.FindPartitionIndex(op.mainTableDef, childDef, c.TableDef.Name)
			if err != nil {
				return nil, err
			}
			if def == nil {
				return nil, moerr.NewInternalErrorf(proc.Ctx, "missing logical index for %s on partition %d", c.TableDef.Name, partitionID)
			}
			rel := physical[def.IndexTableName]
			if rel == nil {
				return nil, moerr.NewInternalErrorf(proc.Ctx, "missing backing index table %s for partition %d", def.IndexTableName, partitionID)
			}
			extra := rel.GetExtraInfo()
			if !features.IsIndexTable(extra.GetFeatureFlag()) || extra.GetParentTableID() != partitionID {
				return nil, moerr.NewInternalErrorf(proc.Ctx, "invalid backing index table %s for partition %d", def.IndexTableName, partitionID)
			}
			indexes[c.TableDef.TblId] = rel
		}
		// Publish only a complete mapping for the projections this DML uses.
		op.partitionIndexes[partitionID] = indexes
	}
	if rel := indexes[tableID]; rel != nil {
		return rel, nil
	}
	return nil, moerr.NewInternalErrorf(proc.Ctx, "missing logical index table %d for partition %d", tableID, partitionID)
}

func (op *PartitionMultiUpdate) reclaimSiblingWriters(
	proc *process.Process,
	analyzer process.Analyzer,
	current *s3WriterDelegate,
) error {
	for _, sibling := range op.writers {
		if sibling == current || sibling.chargedBytes() == 0 {
			continue
		}
		sibling.cleanupUnpublished = true
		if err := sibling.flushForReclaim(proc, analyzer); err != nil {
			return err
		}
	}
	return nil
}

func (op *PartitionMultiUpdate) getS3Writer(
	sid string,
	id uint64,
) (*s3WriterDelegate, error) {
	var err error
	key := partitionWriterKey{tableID: id, deleteOnly: len(op.raw.MultiUpdateCtx[0].InsertCols) == 0}
	w, ok := op.writers[key]
	if !ok {
		w, err = newS3Writer(sid, op.raw)
		if err != nil {
			return nil, err
		}
		w.reclaimSiblings = func(proc *process.Process, analyzer process.Analyzer) error {
			return op.reclaimSiblingWriters(proc, analyzer, w)
		}
		op.writers[key] = w
	}
	return w, nil
}

func (op *PartitionMultiUpdate) getFlushableS3Writer() *s3WriterDelegate {
	for k, w := range op.writers {
		delete(op.writers, k)
		op.freeWriters = append(op.freeWriters, w)
		return w
	}
	return nil
}

func (op *PartitionMultiUpdate) doAddAffectedRows(affectedRows uint64) {
	op.affectedRows += affectedRows
}

func (op *PartitionMultiUpdate) GetAffectedRows() uint64 {
	return op.affectedRows
}

func (op *PartitionMultiUpdate) SetAffectedRows(affectedRows uint64) {
	op.affectedRows = affectedRows
}

func (ctx *MultiUpdateCtx) clone() *MultiUpdateCtx {
	v := &MultiUpdateCtx{
		InsertCols:         ctx.InsertCols,
		DeleteCols:         ctx.DeleteCols,
		PartitionCols:      ctx.PartitionCols,
		SkipInsertOnNullPk: ctx.SkipInsertOnNullPk,
		InsertPkColIdx:     ctx.InsertPkColIdx,
		IgnoreAffectedRows: ctx.IgnoreAffectedRows,
	}
	objRef := *ctx.ObjRef
	def := *ctx.TableDef
	v.ObjRef = &objRef
	v.TableDef = &def
	return v
}
