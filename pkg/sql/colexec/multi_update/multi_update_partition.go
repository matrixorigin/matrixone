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

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/partitionprune"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type PartitionMultiUpdate struct {
	vm.OperatorBase

	raw              *MultiUpdate
	affectedRows     uint64
	tableID          uint64
	meta             partition.PartitionMetadata
	mainIndexes      []uint64
	partitionIndexes map[uint64][]engine.Relation
	rawTableIDs      []uint64
	rawTableFlags    []uint64
	writers          map[uint64]*s3WriterDelegate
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
	if len(r.GetExtraInfo().IndexTables) > 0 {
		op.mainIndexes = r.GetExtraInfo().IndexTables
		op.partitionIndexes = make(map[uint64][]engine.Relation, len(op.meta.Partitions))
	}

	op.raw.OperatorBase = op.OperatorBase
	if err = op.raw.Prepare(proc); err != nil {
		return err
	}

	op.affectedRows = 0
	op.raw.getS3WriterFunc = op.getS3Writer
	op.raw.getFlushableS3WriterFunc = op.getFlushableS3Writer
	op.raw.addAffectedRowsFunc = op.doAddAffectedRows
	op.writers = make(map[uint64]*s3WriterDelegate, len(op.meta.Partitions))

	op.rawTableIDs = make([]uint64, 0, len(op.raw.MultiUpdateCtx))
	op.rawTableFlags = make([]uint64, 0, len(op.raw.MultiUpdateCtx))
	for _, c := range op.raw.MultiUpdateCtx {
		op.rawTableIDs = append(op.rawTableIDs, c.TableDef.TblId)
		op.rawTableFlags = append(op.rawTableFlags, c.TableDef.FeatureFlag)
	}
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

	op.raw.delegated = true
	op.raw.input = input

	pos := int32(-1)
	if len(op.raw.MultiUpdateCtx[0].PartitionCols) > 0 {
		pos = int32(op.raw.MultiUpdateCtx[0].PartitionCols[0])
	}

	res, err := partitionprune.Prune(proc, input.Batch, op.meta, pos)
	if err != nil {
		return vm.CallResult{}, err
	}
	defer res.Close()
	if res.Empty() {
		panic("Prune result is empty")
	}

	var rel engine.Relation
	res.Iter(
		func(
			partition partition.Partition,
			bat *batch.Batch,
		) bool {
			_, _, rel, err = op.raw.Engine.GetRelationById(
				proc.Ctx,
				proc.GetTxnOperator(),
				partition.PartitionID,
			)
			if err != nil {
				return false
			}

			// mapping all main table and index table to partition's.
			// Clone each context to avoid mutating shared plan objects
			// that may be read concurrently by other operators.
			cloned := make([]*MultiUpdateCtx, len(op.raw.MultiUpdateCtx))
			for i, c := range op.raw.MultiUpdateCtx {
				r := rel
				if features.IsIndexTable(op.rawTableFlags[i]) {
					r, err = op.getPartitionIndex(
						proc,
						op.rawTableIDs[i],
						partition.PartitionID,
						rel,
					)
					if err != nil {
						return false
					}
				}

				cloned[i] = c.clone()
				cloned[i].ObjRef.ObjName = r.GetTableName()
				cloned[i].TableDef = r.GetTableDef(proc.Ctx)
			}
			op.raw.MultiUpdateCtx = cloned
			op.raw.resetMultiUpdateCtxs()
			if err = op.raw.resetMultiSources(proc); err != nil {
				return false
			}
			op.raw.input = vm.CallResult{Batch: bat}

			_, err = op.raw.Call(proc)
			return err == nil
		},
	)
	if err != nil {
		return vm.CallResult{}, err
	}
	return input, nil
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

		pos := int32(-1)
		if len(op.raw.MultiUpdateCtx[0].PartitionCols) > 0 {
			pos = int32(op.raw.MultiUpdateCtx[0].PartitionCols[0])
		}
		res, err := partitionprune.Prune(proc, input.Batch, op.meta, pos)
		if err != nil {
			return vm.CallResult{}, err
		}
		if res.Empty() {
			panic("Prune result is empty")
		}

		var rel engine.Relation
		res.Iter(
			func(
				partition partition.Partition,
				bat *batch.Batch,
			) bool {
				_, _, rel, err = op.raw.Engine.GetRelationById(
					proc.Ctx,
					proc.GetTxnOperator(),
					partition.PartitionID,
				)
				if err != nil {
					return false
				}

				old := op.raw.MultiUpdateCtx
				new := make([]*MultiUpdateCtx, 0, len(old))

				// mapping all main table and index table to partition's.
				for i, c := range op.raw.MultiUpdateCtx {
					r := rel
					if features.IsIndexTable(op.rawTableFlags[i]) {
						r, err = op.getPartitionIndex(
							proc,
							op.rawTableIDs[i],
							partition.PartitionID,
							rel,
						)
						if err != nil {
							return false
						}
					}

					newC := c.clone()
					newC.ObjRef.ObjName = r.GetTableName()
					newC.TableDef = r.GetTableDef(proc.Ctx)
					new = append(new, newC)
				}
				op.raw.MultiUpdateCtx = new

				op.raw.resetMultiUpdateCtxs()
				if err = op.raw.resetMultiSources(proc); err != nil {
					return false
				}
				op.raw.mainTable = partition.PartitionID
				op.raw.input = vm.CallResult{Batch: bat}

				_, err = op.raw.Call(proc)
				return err == nil
			},
		)
		res.Close()
		if err != nil {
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
	for i, id := range op.mainIndexes {
		if id == tableID {
			indexes, ok := op.partitionIndexes[partitionID]
			if ok {
				return indexes[i], nil
			}

			relations := make([]engine.Relation, 0, len(op.meta.Partitions))
			for _, index := range partitionRel.GetExtraInfo().IndexTables {
				_, _, rel, err := op.raw.Engine.GetRelationById(
					proc.Ctx,
					proc.GetTxnOperator(),
					index,
				)
				if err != nil {
					return nil, err
				}
				relations = append(relations, rel)
			}
			op.partitionIndexes[partitionID] = relations

			return relations[i], nil
		}
	}

	panic("BUG")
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
	w, ok := op.writers[id]
	if !ok {
		w, err = newS3Writer(sid, op.raw)
		if err != nil {
			return nil, err
		}
		w.reclaimSiblings = func(proc *process.Process, analyzer process.Analyzer) error {
			return op.reclaimSiblingWriters(proc, analyzer, w)
		}
		op.writers[id] = w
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
