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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/partitionprune"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	planner "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type PartitionMultiUpdate struct {
	vm.OperatorBase

	raw            *MultiUpdate
	rawContexts    []*MultiUpdateCtx
	targets        []*partitionUpdateTarget
	affectedRows   uint64
	s3AffectedRows uint64
	writers        map[uint64]*s3WriterDelegate
	freeWriters    []*s3WriterDelegate
	nextWriterID   uint64
}

type partitionUpdateTarget struct {
	contexts         []*MultiUpdateCtx
	tableID          uint64
	meta             partition.PartitionMetadata
	routes           []partitionRoute
	main             engine.Relation
	partitionIndexes map[partitionIndexKey]engine.Relation
	writerIDs        map[partitionWriterKey]uint64
}

type partitionRoute struct {
	meta   partition.PartitionMetadata
	column int32
}

type partitionIndexKey struct {
	partitionID, logicalIndexID uint64
}

// A writer retains its column layout and buffers through flush. The same
// partition can receive both phases of a partition-key update.
type partitionWriterKey struct {
	tableID uint64
	action  actionType
}

func NewPartitionMultiUpdate(
	raw *MultiUpdate,
) vm.Operator {
	if raw.Action == UpdateFlushS3Info {
		return raw
	}

	return &PartitionMultiUpdate{
		raw: raw,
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
	return NewPartitionMultiUpdate(op)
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

	op.raw.OperatorBase = op.OperatorBase
	if err := op.raw.Prepare(proc); err != nil {
		return err
	}

	op.rawContexts = op.raw.MultiUpdateCtx
	op.targets = buildPartitionUpdateTargets(op.rawContexts)
	for _, target := range op.targets {
		if !features.IsPartitioned(target.contexts[0].TableDef.FeatureFlag) {
			continue
		}

		var err error
		target.meta, _, err = proc.GetPartitionService().GetStorage().GetMetadata(
			proc.Ctx,
			target.tableID,
			proc.GetTxnOperator(),
		)
		if err != nil {
			return err
		}
		_, _, r, err := op.raw.Engine.GetRelationById(
			proc.Ctx,
			proc.GetTxnOperator(),
			target.tableID,
		)
		if err != nil {
			return err
		}
		cols := target.contexts[0].PartitionCols
		switch {
		case len(cols) == 0:
			target.routes = []partitionRoute{{target.meta, -1}}
		case len(cols) <= 2:
			for _, col := range cols {
				target.routes = append(target.routes, partitionRoute{target.meta, int32(col)})
			}
		default:
			keys := planner.PartitionRoutingColumns(r.GetTableDef(proc.Ctx))
			if len(cols) != 2*len(keys) {
				return moerr.NewInternalError(proc.Ctx, "invalid composite partition update layout")
			}
			old, final := cols[:len(keys)], cols[len(keys):]
			layouts := [][]int{old}
			if !slices.Equal(old, final) {
				layouts = append(layouts, final)
			}
			for _, layout := range layouts {
				positions := make(map[int32]int32, len(keys))
				for i, key := range keys {
					positions[key] = int32(layout[i])
				}
				meta, err := partitionprune.RemapPartitionColumns(proc.Ctx, target.meta, positions)
				if err != nil {
					return err
				}
				target.routes = append(target.routes, partitionRoute{meta, -1})
			}
		}
		target.main = r
		if len(r.GetExtraInfo().GetIndexTables()) > 0 {
			target.partitionIndexes = make(map[partitionIndexKey]engine.Relation)
		}
	}

	op.affectedRows = 0
	op.s3AffectedRows = 0
	op.raw.getS3WriterFunc = op.getS3Writer
	op.raw.getFlushableS3WriterFunc = op.getFlushableS3Writer
	op.raw.addAffectedRowsFunc = op.doAddAffectedRows
	op.raw.takeS3AffectedRowsFunc = nil
	// FlushS3Info skips physical block counts for changed-row markers.
	// Forward a single target's logical count through the same channel as ODKU.
	if op.raw.Action == UpdateWriteS3 && (hasODKUAffectedRows(op.rawContexts) ||
		(len(op.targets) == 1 && hasChangedRowsCol(op.rawContexts))) {
		op.raw.addAffectedRowsFunc = op.doAddS3AffectedRows
		op.raw.takeS3AffectedRowsFunc = op.takeS3AffectedRows
		// raw.Prepare creates a writer before the partition wrapper replaces the
		// callbacks. Keep that writer as the control-only fallback for statements
		// whose rows are all physical no-ops and therefore create no partition
		// writer at all.
		if op.raw.ctr.s3Writer != nil {
			op.raw.ctr.s3Writer.refreshSelectorState(op.raw)
		}
	}
	op.writers = make(map[uint64]*s3WriterDelegate)
	op.nextWriterID = 0
	return nil
}

func buildPartitionUpdateTargets(contexts []*MultiUpdateCtx) []*partitionUpdateTarget {
	targetsByMain := make(map[int]*partitionUpdateTarget)
	targets := make([]*partitionUpdateTarget, 0, len(contexts))
	for i, ctx := range contexts {
		if features.IsIndexTable(ctx.TableDef.FeatureFlag) {
			continue
		}
		target := &partitionUpdateTarget{
			contexts:  []*MultiUpdateCtx{cloneTargetContext(ctx)},
			tableID:   ctx.TableDef.TblId,
			writerIDs: make(map[partitionWriterKey]uint64),
		}
		targetsByMain[i] = target
		targets = append(targets, target)
	}
	for _, ctx := range contexts {
		if !features.IsIndexTable(ctx.TableDef.FeatureFlag) {
			continue
		}
		if target := targetsByMain[ctx.TargetUpdateCtxIdx]; target != nil {
			target.contexts = append(target.contexts, cloneTargetContext(ctx))
		}
	}
	return targets
}

func cloneTargetContext(ctx *MultiUpdateCtx) *MultiUpdateCtx {
	cloned := ctx.clone()
	cloned.TargetUpdateCtxIdx = 0
	return cloned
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

	for _, target := range op.targets {
		if err := op.writeTarget(proc, target, input.Batch); err != nil {
			return vm.CallResult{}, err
		}
	}
	return input, nil
}

func (op *PartitionMultiUpdate) writeS3(
	proc *process.Process,
) (vm.CallResult, error) {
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
			if _, err := op.raw.Call(proc); err != nil {
				return input, err
			}
			return op.raw.Call(proc)
		}

		if input.Batch.IsEmpty() {
			continue
		}

		for _, target := range op.targets {
			if err := op.writeTarget(proc, target, input.Batch); err != nil {
				return vm.CallResult{}, err
			}
		}
	}
}

func (op *PartitionMultiUpdate) writeTarget(
	proc *process.Process,
	target *partitionUpdateTarget,
	input *batch.Batch,
) error {
	if !features.IsPartitioned(target.contexts[0].TableDef.FeatureFlag) {
		return op.callRawTarget(proc, target, target.contexts, target.tableID, input)
	}
	filtered, owned, err := op.selectPartitionTargetRows(proc, target, input)
	if err != nil {
		return err
	}
	if owned {
		defer filtered.Clean(proc.Mp())
	}
	if filtered.RowCount() == 0 {
		return nil
	}
	if len(target.routes) > 1 {
		return op.writePartitionKeyUpdate(proc, target, filtered)
	}

	return op.writePartitionPhases(proc, target, target.routes[0], filtered, clonePartitionTargetContexts(target.contexts))
}

func (op *PartitionMultiUpdate) selectPartitionTargetRows(
	proc *process.Process,
	target *partitionUpdateTarget,
	input *batch.Batch,
) (*batch.Batch, bool, error) {
	var seenSizeBefore int64
	if op.raw.Action == UpdateWriteS3 {
		seenSizeBefore = op.raw.seenTargetRowsSize()
	}
	filtered, owned, duplicateRows, err := filterTargetRows(
		proc,
		target.contexts[0],
		input,
		op.raw.ctr.seenTargetRows[target.tableID],
	)
	if err != nil {
		return nil, false, err
	}
	if op.raw.Action == UpdateWriteS3 {
		seenIncrement := op.raw.seenTargetRowsSize() - seenSizeBefore
		if err = op.raw.admitSeenTargetRowsGrowth(seenIncrement); err != nil {
			if owned {
				filtered.Clean(proc.Mp())
			}
			return nil, false, err
		}
	}
	op.raw.addAffectedRowsFunc(duplicateRows)
	return filtered, owned, nil
}

func (op *PartitionMultiUpdate) resolvePartitionContexts(
	proc *process.Process,
	target *partitionUpdateTarget,
	contexts []*MultiUpdateCtx,
	p partition.Partition,
) ([]*MultiUpdateCtx, error) {
	_, _, rel, err := op.raw.Engine.GetRelationById(
		proc.Ctx,
		proc.GetTxnOperator(),
		p.PartitionID,
	)
	if err != nil {
		return nil, err
	}

	resolved := make([]*MultiUpdateCtx, len(contexts))
	for i, ctx := range contexts {
		r := rel
		if features.IsIndexTable(ctx.TableDef.FeatureFlag) {
			r, err = op.getPartitionIndex(
				proc,
				target,
				ctx.TableDef.TblId,
				p.PartitionID,
				rel,
			)
			if err != nil {
				return nil, err
			}
		}
		resolved[i] = ctx.clone()
		resolved[i].ObjRef.ObjName = r.GetTableName()
		resolved[i].TableDef = r.GetTableDef(proc.Ctx)
	}
	return resolved, nil
}

func (op *PartitionMultiUpdate) writePartitionKeyUpdate(
	proc *process.Process,
	target *partitionUpdateTarget,
	input *batch.Batch,
) error {
	// An insert-only batch needs no second prune or delete writers. Check
	// every target's RowIDs, including those of colocated indexes.
	hasDeletes := slices.ContainsFunc(target.contexts, func(ctx *MultiUpdateCtx) bool {
		return len(ctx.DeleteCols) > 0 && !input.Vecs[ctx.DeleteCols[0]].AllNull()
	})
	inserts := clonePartitionPhaseContexts(target.contexts, false)
	if hasDeletes {
		deletes := clonePartitionPhaseContexts(target.contexts, true)
		// REPLACE consumes the routed rows read-only. Keep both writer
		// phases and their order, even when they can share one split.
		if op.raw.CountDeleteAffectRows && identicalPartitionKeys(input, target.contexts[0].PartitionCols) {
			return op.writePartitionPhases(proc, target, target.routes[0], input, deletes, inserts)
		}
		if err := op.writePartitionPhases(proc, target, target.routes[0], input, deletes); err != nil {
			return err
		}
	}
	return op.writePartitionPhases(proc, target, target.routes[1], input, inserts)
}

// The first half holds the stored routing columns, the second the assigned
// ones. Compare physical fixed-width values only. A single changed value,
// NULL or unsupported encoding leaves the two independent routes intact.
func identicalPartitionKeys(input *batch.Batch, cols []int) bool {
	n := len(cols) / 2
	if n == 0 || n*2 != len(cols) {
		return false
	}
	for i, old := range cols[:n] {
		a, b := input.Vecs[old], input.Vecs[cols[i+n]]
		if a == b {
			continue
		}
		if *a.GetType() != *b.GetType() || a.GetType().IsVarlen() || a.IsDict() || b.IsDict() ||
			a.IsConst() || b.IsConst() || a.HasNull() || b.HasNull() ||
			!bytes.Equal(a.UnsafeGetRawData(), b.UnsafeGetRawData()) {
			return false
		}
	}
	return true
}

func clonePartitionTargetContexts(contexts []*MultiUpdateCtx) []*MultiUpdateCtx {
	cloned := make([]*MultiUpdateCtx, len(contexts))
	for i, ctx := range contexts {
		cloned[i] = ctx.clone()
		// selectPartitionTargetRows already accounted for selector semantics.
		// Partition-local writers must not count physical inserts again when
		// semantic selectors were present; ordinary single-target updates still
		// derive affected rows from their physical inserts.
		cloned[i].DedupByTargetRowID = false
		cloned[i].SuppressPhysicalAffectedRows = len(cloned[i].AffectedRowsCols) > 0 ||
			cloned[i].AffectedRowsWeightCol != nil
		cloned[i].AffectedRowsCols = nil
		cloned[i].AffectedRowsWeightCol = nil
		cloned[i].PhysicalChangedRowsCol = nil
	}
	return cloned
}

func clonePartitionPhaseContexts(
	contexts []*MultiUpdateCtx,
	deletePhase bool,
) []*MultiUpdateCtx {
	cloned := clonePartitionTargetContexts(contexts)
	for i := range cloned {
		if deletePhase {
			cloned[i].InsertCols = nil
		} else {
			cloned[i].DeleteCols = nil
		}
	}
	return cloned
}

func (op *PartitionMultiUpdate) writePartitionPhases(
	proc *process.Process,
	target *partitionUpdateTarget,
	route partitionRoute,
	input *batch.Batch,
	phases ...[]*MultiUpdateCtx,
) error {
	res, err := partitionprune.Prune(proc, input, route.meta, route.column)
	if err != nil {
		return err
	}
	defer res.Close()
	for _, contexts := range phases {
		res.Iter(func(p partition.Partition, bat *batch.Batch) bool {
			var resolved []*MultiUpdateCtx
			resolved, err = op.resolvePartitionContexts(proc, target, contexts, p)
			if err == nil {
				err = op.callRawTarget(proc, target, resolved, p.PartitionID, bat)
			}
			return err == nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (op *PartitionMultiUpdate) callRawTarget(
	proc *process.Process,
	target *partitionUpdateTarget,
	contexts []*MultiUpdateCtx,
	mainTable uint64,
	input *batch.Batch,
) error {
	op.raw.MultiUpdateCtx = contexts
	if op.raw.Action == UpdateWriteTable {
		op.raw.cleanTargetBuffers(proc)
	}
	op.raw.resetMultiUpdateCtxs()
	if err := op.raw.resetMultiSources(proc); err != nil {
		return err
	}
	op.raw.mainTable = mainTable
	if op.raw.Action == UpdateWriteS3 {
		op.raw.mainTable = op.writerID(target, mainTable, contexts)
	}
	op.raw.input = vm.CallResult{Batch: input}
	_, err := op.raw.Call(proc)
	return err
}

func (update *MultiUpdate) cleanTargetBuffers(proc *process.Process) {
	for _, buf := range update.ctr.insertBuf {
		if buf != nil {
			buf.Clean(proc.Mp())
		}
	}
	update.ctr.insertBuf = make([]*batch.Batch, len(update.MultiUpdateCtx))
	for _, buf := range update.ctr.deleteBuf {
		if buf != nil {
			buf.Clean(proc.Mp())
		}
	}
	update.ctr.deleteBuf = make([]*batch.Batch, len(update.MultiUpdateCtx))
}

func (op *PartitionMultiUpdate) writerID(target *partitionUpdateTarget, physicalTableID uint64, contexts []*MultiUpdateCtx) uint64 {
	key := partitionWriterKey{tableID: physicalTableID, action: s3WriterAction(contexts)}
	if id, ok := target.writerIDs[key]; ok {
		return id
	}
	op.nextWriterID++
	target.writerIDs[key] = op.nextWriterID
	return op.nextWriterID
}

func (op *PartitionMultiUpdate) Free(
	proc *process.Process,
	pipelineFailed bool,
	err error,
) {
	op.cancelPendingWriters()
	op.raw.Free(proc, pipelineFailed, err)
	op.freePartitionWriters(proc)
}

func (op *PartitionMultiUpdate) Release() {
	op.raw.Release()
}

func (op *PartitionMultiUpdate) Reset(
	proc *process.Process,
	pipelineFailed bool,
	err error,
) {
	op.cancelPendingWriters()
	op.raw.MultiUpdateCtx = op.rawContexts
	op.raw.Reset(proc, pipelineFailed, err)
	op.raw.resetMultiUpdateCtxs()
	op.freePartitionWriters(proc)
	op.s3AffectedRows = 0
	for _, target := range op.targets {
		clear(target.writerIDs)
	}
	op.nextWriterID = 0
}

// A partition and the raw operator can share one sink pool. Cancel every
// writer before Free or Reset waits for any one partition to drain.
func (op *PartitionMultiUpdate) cancelPendingWriters() {
	op.raw.ctr.s3Writer.cancelPending()
	for _, writer := range op.writers {
		writer.cancelPending()
	}
	for _, writer := range op.freeWriters {
		writer.cancelPending()
	}
}

func (op *PartitionMultiUpdate) freePartitionWriters(proc *process.Process) {
	for id, writer := range op.writers {
		_ = writer.free(proc)
		delete(op.writers, id)
	}
	for _, writer := range op.freeWriters {
		_ = writer.free(proc)
	}
	op.freeWriters = nil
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
	target *partitionUpdateTarget,
	tableID uint64,
	partitionID uint64,
	partitionRel engine.Relation,
) (engine.Relation, error) {
	key := partitionIndexKey{partitionID: partitionID, logicalIndexID: tableID}
	if rel := target.partitionIndexes[key]; rel != nil {
		return rel, nil
	}
	slot := slices.Index(target.main.GetExtraInfo().GetIndexTables(), tableID)
	if slot < 0 {
		return nil, moerr.NewInternalErrorf(proc.Ctx, "index relation %d is missing from parent %q", tableID, target.meta.TableName)
	}
	id, err := partitionservice.IndexTableID(proc.Ctx, target.main.GetTableDef(proc.Ctx),
		partitionRel.GetTableDef(proc.Ctx), partitionRel.GetExtraInfo().GetIndexTables(), slot)
	if err != nil {
		return nil, err
	}
	_, _, rel, err := op.raw.Engine.GetRelationById(proc.Ctx, proc.GetTxnOperator(), id)
	if err == nil {
		target.partitionIndexes[key] = rel
	}
	return rel, err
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
	if op.s3AffectedRows > 0 {
		// Every physical row may have been filtered as a no-op before partition
		// routing. The raw writer owns no data in this topology, but it can still
		// transfer the pending logical count to the coordinator.
		return op.raw.ctr.s3Writer
	}
	return nil
}

func (op *PartitionMultiUpdate) doAddAffectedRows(affectedRows uint64) {
	op.affectedRows += affectedRows
}

func (op *PartitionMultiUpdate) doAddS3AffectedRows(affectedRows uint64) {
	if len(op.rawContexts) > 0 && op.rawContexts[0].IgnoreAffectedRows {
		return
	}
	op.s3AffectedRows += affectedRows
}

func (op *PartitionMultiUpdate) takeS3AffectedRows() uint64 {
	affectedRows := op.s3AffectedRows
	op.s3AffectedRows = 0
	return affectedRows
}

func (op *PartitionMultiUpdate) GetAffectedRows() uint64 {
	return op.affectedRows
}

func (op *PartitionMultiUpdate) SetAffectedRows(affectedRows uint64) {
	op.affectedRows = affectedRows
}

func (ctx *MultiUpdateCtx) clone() *MultiUpdateCtx {
	v := &MultiUpdateCtx{
		InsertCols:                   ctx.InsertCols,
		DeleteCols:                   ctx.DeleteCols,
		PartitionCols:                ctx.PartitionCols,
		SkipInsertOnNullPk:           ctx.SkipInsertOnNullPk,
		InsertPkColIdx:               ctx.InsertPkColIdx,
		IgnoreAffectedRows:           ctx.IgnoreAffectedRows,
		DedupByTargetRowID:           ctx.DedupByTargetRowID,
		TargetUpdateCtxIdx:           ctx.TargetUpdateCtxIdx,
		ChangedRowsCol:               ctx.ChangedRowsCol,
		AffectedRowsWeightCol:        ctx.AffectedRowsWeightCol,
		PhysicalChangedRowsCol:       ctx.PhysicalChangedRowsCol,
		AffectedRowsCols:             append([]int(nil), ctx.AffectedRowsCols...),
		SuppressPhysicalAffectedRows: ctx.SuppressPhysicalAffectedRows,
		TargetTableID:                ctx.TargetTableID,
	}
	objRef := *ctx.ObjRef
	def := *ctx.TableDef
	v.ObjRef = &objRef
	v.TableDef = &def
	return v
}
