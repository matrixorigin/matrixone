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

package partitionprune

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	p "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Prune routes full rows (possibly prefixed by a row ID) or a lock batch
// with a single explicitly projected partition column.
func Prune(proc *process.Process, bat *batch.Batch, metadata partition.PartitionMetadata, partitionIndex int32) (partitionservice.PruneResult, error) {
	if partitionIndex >= 0 {
		return PruneProjected(proc, bat, metadata, []int{int(partitionIndex)})
	}
	return PruneProjected(proc, bat, metadata, nil)
}

// PruneProjected accepts absolute batch slots in PartitionColumnPositions
// order. A nil projection denotes a full row in table order.
func PruneProjected(proc *process.Process, bat *batch.Batch, metadata partition.PartitionMetadata, slots []int) (partitionservice.PruneResult, error) {
	return PruneImage(proc, bat, metadata, slots, nil)
}

// PruneImage routes only rows with a non-NULL identity for this action.
// Partition keys themselves may be nullable and cannot serve as presence bits.
func PruneImage(proc *process.Process, bat *batch.Batch, metadata partition.PartitionMetadata, slots []int, identity *vector.Vector) (partitionservice.PruneResult, error) {
	var mapping map[int32]int
	if slots != nil && len(metadata.Partitions) > 0 {
		positions := p.PartitionColumnPositions(metadata.Partitions[0].Expr)
		if len(positions) != len(slots) {
			return partitionservice.PruneResult{}, moerr.NewInternalErrorf(proc.Ctx, "expected %d partition inputs, got %d", len(positions), len(slots))
		}
		mapping = make(map[int32]int, len(slots))
		for i, ordinal := range positions {
			if slots[i] < 0 || slots[i] >= bat.VectorCount() || bat.Vecs[slots[i]] == nil {
				return partitionservice.PruneResult{}, moerr.NewInternalErrorf(proc.Ctx, "invalid partition slot %d", slots[i])
			}
			mapping[ordinal] = slots[i]
		}
	}

	bats := make([]*batch.Batch, 0, len(metadata.Partitions))
	err := route(proc, bat, metadata.Partitions, mapping, identity, func(rows []int64) error {
		if len(rows) == 0 {
			// Keep partition ordinals aligned without allocating empty vectors.
			bats = append(bats, batch.EmptyBatch)
			return nil
		}
		part, err := copyRows(proc, bat, rows)
		if err == nil {
			bats = append(bats, part)
		}
		return err
	})
	if err != nil {
		for _, b := range bats {
			b.Clean(proc.Mp())
		}
		return partitionservice.PruneResult{}, err
	}
	return partitionservice.NewPruneResult(bats, metadata.Partitions, proc.Mp()), nil
}

// Validate checks every assigned input before conflict resolution without
// materializing a second copy of the rows.
func Validate(proc *process.Process, bat *batch.Batch, partitions []partition.Partition) error {
	return route(proc, bat, partitions, nil, nil, nil)
}

func route(
	proc *process.Process, bat *batch.Batch, partitions []partition.Partition,
	mapping map[int32]int, identity *vector.Vector, emit func([]int64) error,
) error {
	if identity != nil && identity.AllNull() {
		return nil
	}
	// Check coverage per row. A double match must not hide a missing one.
	seen := make([]bool, bat.RowCount())
	rows := vector.GetSels()
	defer func() { vector.PutSels(rows) }()
	for _, pt := range partitions {
		var err error
		rows, err = partitionRows(proc, bat, pt, mapping, identity, rows[:0])
		if err != nil {
			return err
		}
		for _, row := range rows {
			if seen[row] {
				return moerr.NewInvalidInput(proc.Ctx, "Table has multiple partitions for value from column_list")
			}
			seen[row] = true
		}
		if emit != nil {
			if err := emit(rows); err != nil {
				return err
			}
		}
	}
	for row, found := range seen {
		if !found && (identity == nil || !identity.IsNull(uint64(row))) {
			return moerr.WithMySQLDiagnostic(
				moerr.NewInvalidInput(proc.Ctx, "Table has no partition for value from column_list"),
				moerr.ER_NO_PARTITION_FOR_GIVEN_VALUE, "HY000",
			)
		}
	}
	return nil
}

// PrunePartitionByExpr returns the rows matching one partition.
func PrunePartitionByExpr(proc *process.Process, bat *batch.Batch, pt partition.Partition, partitionIndex int32) (*batch.Batch, error) {
	var mapping map[int32]int
	if partitionIndex >= 0 {
		mapping = map[int32]int{mustGetColPosition(pt.Expr): int(partitionIndex)}
	}
	rows, err := partitionRows(proc, bat, pt, mapping, nil, vector.GetSels())
	defer vector.PutSels(rows)
	if err != nil {
		return nil, err
	}
	return copyRows(proc, bat, rows)
}

// A projected slot already includes any row ID. Only the full-row layout
// uses the stored shifted predicate. Check every operand before evaluation.
func bindPartitionSlots(expr *plan.Expr, mapping map[int32]int, width int) error {
	if col := expr.GetCol(); col != nil {
		pos := int(col.ColPos)
		if mapping != nil {
			slot, ok := mapping[col.ColPos]
			if !ok {
				return moerr.NewInternalErrorNoCtxf("missing partition column %d", col.ColPos)
			}
			pos = slot
		}
		if pos < 0 || pos >= width {
			return moerr.NewInternalErrorNoCtxf("invalid partition slot %d for batch width %d", pos, width)
		}
		if mapping != nil {
			col.ColPos = int32(pos)
		}
	}
	for _, arg := range expr.GetF().GetArgs() {
		if err := bindPartitionSlots(arg, mapping, width); err != nil {
			return err
		}
	}
	for _, arg := range expr.GetList().GetList() {
		if err := bindPartitionSlots(arg, mapping, width); err != nil {
			return err
		}
	}
	return nil
}

func partitionRows(
	proc *process.Process, bat *batch.Batch, pt partition.Partition,
	mapping map[int32]int, identity *vector.Vector, rows []int64,
) ([]int64, error) {
	expr := pt.Expr
	if mapping != nil {
		expr = p.DeepCopyExpr(expr)
	} else if bat.VectorCount() > 0 && bat.Vecs[0] != nil && bat.Vecs[0].GetType().Oid == types.T_Rowid {
		expr = pt.ExprWithRowID
	}
	if expr == nil || bat.VectorCount() == 0 {
		return rows, moerr.NewInternalError(proc.Ctx, "missing partition expression or input")
	}
	if err := bindPartitionSlots(expr, mapping, bat.VectorCount()); err != nil {
		return rows, err
	}

	vec, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{bat})
	if err != nil {
		return rows, err
	}
	defer free()

	chosen := vector.GenerateFunctionFixedTypeParameter[bool](vec)
	for i := range bat.RowCount() {
		if match, null := chosen.GetValue(uint64(i)); match && !null && (identity == nil || !identity.IsNull(uint64(i))) {
			rows = append(rows, int64(i))
		}
	}
	return rows, nil
}

func copyRows(proc *process.Process, bat *batch.Batch, rows []int64) (*batch.Batch, error) {
	res := batch.NewWithSize(bat.VectorCount())
	// Lock windows can leave unreferenced slots empty.
	for i, v := range bat.Vecs {
		if v == nil {
			continue
		}
		res.Vecs[i] = vector.NewVec(*v.GetType())
		if err := res.Vecs[i].Union(v, rows, proc.Mp()); err != nil {
			res.Clean(proc.Mp())
			return nil, err
		}
	}
	res.SetRowCount(len(rows))
	return res, nil
}
