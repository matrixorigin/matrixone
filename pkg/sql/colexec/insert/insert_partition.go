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

package insert

import (
	"bytes"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/partitionprune"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	planner "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type PartitionInsert struct {
	vm.OperatorBase

	raw          *Insert
	tableID      uint64
	indexTableID uint64
	indexSlot    int
	routingStart int32
	parentDef    *plan.TableDef
	meta         partition.PartitionMetadata
}

func NewPartitionInsert(
	raw *Insert,
	tableID uint64,
) vm.Operator {
	return &PartitionInsert{
		raw:     raw,
		tableID: tableID,
	}
}

// NewPartitionIndexInsert routes special-index maintenance rows to the hidden
// index table belonging to the same physical partition as the base row. The
// columns from routingStart onward supply the base partition predicate.
func NewPartitionIndexInsert(raw *Insert, indexTableID uint64, routingStart int32) vm.Operator {
	return &PartitionInsert{
		raw:          raw,
		indexTableID: indexTableID,
		routingStart: routingStart,
	}
}

func NewPartitionInsertFrom(
	ps *PartitionInsert,
) vm.Operator {
	raw := NewArgument()
	raw.InsertCtx = ps.raw.InsertCtx
	raw.ToWriteS3 = ps.raw.ToWriteS3
	return &PartitionInsert{
		raw:          raw,
		tableID:      ps.tableID,
		indexTableID: ps.indexTableID,
		indexSlot:    ps.indexSlot,
		routingStart: ps.routingStart,
		parentDef:    ps.parentDef,
	}
}

func (op *PartitionInsert) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": partition_insert")
}

func (op *PartitionInsert) OpType() vm.OpType {
	return vm.PartitionInsert
}

func (op *PartitionInsert) Prepare(
	proc *process.Process,
) error {
	if op.OpAnalyzer == nil {
		op.OpAnalyzer = process.NewAnalyzer(op.GetIdx(), op.IsFirst, op.IsLast, "partition_insert")
	} else {
		op.OpAnalyzer.Reset()
	}

	var err error
	if op.indexTableID != 0 {
		_, _, indexRel, err := op.raw.InsertCtx.Engine.GetRelationById(
			proc.Ctx, proc.GetTxnOperator(), op.indexTableID,
		)
		if err != nil {
			return err
		}
		parentID := indexRel.GetExtraInfo().GetParentTableID()
		_, _, parentRel, err := op.raw.InsertCtx.Engine.GetRelationById(
			proc.Ctx, proc.GetTxnOperator(), parentID,
		)
		if err != nil {
			return err
		}
		op.tableID = parentID
		op.parentDef = parentRel.GetTableDef(proc.Ctx)
		op.indexSlot = slices.Index(parentRel.GetExtraInfo().GetIndexTables(), op.indexTableID)
		if op.indexSlot < 0 {
			return moerr.NewInternalErrorf(proc.Ctx, "index relation %d is missing from parent %q", op.indexTableID, parentRel.GetTableName())
		}
	}
	op.meta, _, err = proc.GetPartitionService().GetStorage().GetMetadata(proc.Ctx, op.tableID, proc.GetTxnOperator())
	if err != nil {
		return err
	}
	if op.indexTableID != 0 {
		positions := make(map[int32]int32)
		for i, pos := range planner.PartitionRoutingColumns(op.parentDef) {
			positions[pos] = op.routingStart + int32(i)
		}
		op.meta, err = partitionprune.RemapPartitionColumns(proc.Ctx, op.meta, positions)
		if err != nil {
			return err
		}
	}
	op.raw.OperatorBase = op.OperatorBase
	return op.raw.Prepare(proc)
}

func (op *PartitionInsert) Call(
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

	res, err := partitionprune.Prune(proc, input.Batch, op.meta, -1)
	if err != nil {
		return vm.CallResult{}, err
	}
	defer res.Close()
	if res.Empty() {
		panic("Prune result is empty")
	}

	// Use a local copy of the ObjRef to avoid mutating the shared plan
	// object that may be read concurrently by other operators.
	localRef := *op.raw.InsertCtx.Ref
	eng := op.raw.InsertCtx.Engine

	var rel engine.Relation
	res.Iter(
		func(
			partition partition.Partition,
			bat *batch.Batch,
		) bool {
			if op.indexTableID == 0 {
				localRef.ObjName = partition.PartitionTableName
				rel, err = colexec.GetRelAndPartitionRelsByObjRef(
					proc.Ctx, proc, eng, &localRef,
				)
			} else {
				_, _, partitionRel, resolveErr := eng.GetRelationById(
					proc.Ctx, proc.GetTxnOperator(), partition.PartitionID,
				)
				if resolveErr != nil {
					err = resolveErr
					return false
				}
				indexID, resolveErr := partitionservice.IndexTableID(
					proc.Ctx, op.parentDef, partitionRel.GetTableDef(proc.Ctx),
					partitionRel.GetExtraInfo().GetIndexTables(), op.indexSlot,
				)
				if resolveErr != nil {
					err = resolveErr
					return false
				}
				_, _, rel, err = eng.GetRelationById(proc.Ctx, proc.GetTxnOperator(), indexID)
			}
			if err != nil {
				return false
			}
			op.raw.ctr.source = rel
			op.raw.input = vm.CallResult{Batch: bat}
			_, e := op.raw.Call(proc)
			if e != nil {
				err = e
				return false
			}
			return true
		},
	)
	if err != nil {
		return vm.CallResult{}, err
	}
	return input, nil
}

func (op *PartitionInsert) Free(
	proc *process.Process,
	pipelineFailed bool,
	err error,
) {
	op.raw.Free(proc, pipelineFailed, err)
}

func (op *PartitionInsert) Release() {
	op.raw.Release()
}

func (op *PartitionInsert) Reset(
	proc *process.Process,
	pipelineFailed bool,
	err error,
) {
	op.raw.Reset(proc, pipelineFailed, err)
}

func (op *PartitionInsert) GetOperatorBase() *vm.OperatorBase {
	return &op.OperatorBase
}
