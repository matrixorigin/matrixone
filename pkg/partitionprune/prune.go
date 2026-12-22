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
	actual := 0
	for _, pt := range metadata.Partitions {
		res, err := prunePartitionByExpr(proc, bat, pt, mapping)
		if err != nil {
			for _, b := range bats {
				b.Clean(proc.Mp())
			}
			return partitionservice.PruneResult{}, err
		}
		bats = append(bats, res)
		actual += res.RowCount()
	}
	result := partitionservice.NewPruneResult(bats, metadata.Partitions, proc.Mp())
	if bat.RowCount() != actual {
		result.Close()
		return partitionservice.PruneResult{}, moerr.NewInvalidInput(proc.Ctx, "Table has no partition for value from column_list")
	}
	return result, nil
}

// PrunePartitionByExpr returns the rows matching one partition.
func PrunePartitionByExpr(proc *process.Process, bat *batch.Batch, pt partition.Partition, partitionIndex int32) (*batch.Batch, error) {
	var mapping map[int32]int
	if partitionIndex >= 0 {
		mapping = map[int32]int{mustGetColPosition(pt.Expr): int(partitionIndex)}
	}
	return prunePartitionByExpr(proc, bat, pt, mapping)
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

func prunePartitionByExpr(proc *process.Process, bat *batch.Batch, pt partition.Partition, mapping map[int32]int) (*batch.Batch, error) {
	expr := pt.Expr
	if mapping != nil {
		expr = p.DeepCopyExpr(expr)
	} else if bat.VectorCount() > 0 && bat.Vecs[0] != nil && bat.Vecs[0].GetType().Oid == types.T_Rowid {
		expr = pt.ExprWithRowID
	}
	if expr == nil || bat.VectorCount() == 0 {
		return nil, moerr.NewInternalError(proc.Ctx, "missing partition expression or input")
	}
	if err := bindPartitionSlots(expr, mapping, bat.VectorCount()); err != nil {
		return nil, err
	}

	// Create an expression executor to evaluate the partition expression
	executor, err := colexec.NewExpressionExecutor(proc, expr)
	if err != nil {
		return nil, err
	}
	defer executor.Free()

	// Evaluate the expression against the input batch
	vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
	if err != nil {
		return nil, err
	}

	// Get the boolean results indicating which rows match the partition criteria
	chosen := vector.MustFixedColNoTypeCheck[bool](vec)

	res := batch.NewWithSize(bat.VectorCount())
	// Lock windows can leave unreferenced slots empty.
	for i, v := range bat.Vecs {
		if v != nil {
			res.Vecs[i] = vector.NewVec(*v.GetType())
		}
	}
	rows := 0
	for i, c := range chosen {
		if c {
			rows++
			for j, v := range res.Vecs {
				if v == nil {
					continue
				}
				err = v.UnionOne(bat.Vecs[j], int64(i), proc.Mp())
				if err != nil {
					res.Clean(proc.Mp())
					return nil, err
				}
			}
		}
	}

	// Set the row count of the result batch
	res.SetRowCount(rows)
	return res, nil
}
