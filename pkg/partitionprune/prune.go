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
	"context"
	"slices"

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

// RemapPartitionColumns binds stored predicates to an explicit input layout.
// Both row-ID and regular batches use these absolute positions.
func RemapPartitionColumns(ctx context.Context, metadata partition.PartitionMetadata, positions map[int32]int32) (partition.PartitionMetadata, error) {
	metadata.Partitions = slices.Clone(metadata.Partitions)
	for i, pt := range metadata.Partitions {
		expr := p.DeepCopyExpr(pt.Expr)
		err := plan.VisitExprTree(expr, func(e *plan.Expr) error {
			if col := e.GetCol(); col != nil {
				pos, ok := positions[col.ColPos]
				if !ok {
					return moerr.NewInternalErrorf(ctx, "missing partition routing column %d", col.ColPos)
				}
				col.ColPos = pos
			}
			return nil
		})
		if err != nil {
			return partition.PartitionMetadata{}, err
		}
		metadata.Partitions[i].Expr = expr
		metadata.Partitions[i].ExprWithRowID = expr
	}
	return metadata, nil
}

// Prune splits the input batch into multiple batches based on partition expressions.
// It is used when PrimaryKeysMayBeModified, during DELETE operations, or when inserting data.
// For each partition defined in the metadata, it evaluates the partition expression
// and creates a new batch containing only the rows that match that partition's criteria.
//
// Parameters:
//   - proc: The process context
//   - bat: The input batch to be partitioned
//   - metadata: Contains partition definitions and expressions
//   - partitionIndex: The column index used for partitioning (-1 if not applicable)
//
// Returns:
//   - PruneResult: Contains the split batches and their corresponding partition information
//   - error: Any error that occurred during the partitioning process
func Prune(
	proc *process.Process,
	bat *batch.Batch,
	metadata partition.PartitionMetadata,
	partitionIndex int32,
) (partitionservice.PruneResult, error) {
	expect := bat.RowCount()
	actual := 0

	// Initialize an array of batches, one for each partition
	bats := make([]*batch.Batch, 0, len(metadata.Partitions))

	// Process each partition
	for _, p := range metadata.Partitions {
		// Evaluate the partition expression and get matching rows
		res, err := PrunePartitionByExpr(proc, bat, p, partitionIndex)
		if err != nil {
			for _, completed := range bats {
				completed.Clean(proc.Mp())
			}
			return partitionservice.PruneResult{}, err
		}
		bats = append(bats, res)
		actual += res.RowCount()
	}

	result := partitionservice.NewPruneResult(bats, metadata.Partitions, proc.Mp())
	if expect != actual {
		result.Close()
		return partitionservice.PruneResult{},
			moerr.NewInvalidInput(proc.Ctx, "Table has no partition for value from column_list")
	}

	// Return the result containing all partitioned batches and their metadata
	return result, nil
}

// PrunePartitionByExpr evaluates a partition expression against the input batch and returns
// a new batch containing only the rows that match the partition criteria.
//
// The function creates a new batch with the same structure as the input batch and copies
// only the rows that satisfy the partition expression. If partitionIndex is specified,
// it adjusts the expression to use the correct column position.
//
// Parameters:
//   - proc: The process context
//   - bat: The input batch to be filtered
//   - partition: Contains the partition expression and metadata
//   - partitionIndex: The column index used for partitioning (-1 if not applicable)
//
// Returns:
//   - *batch.Batch: A new batch containing only the rows that match the partition criteria
//   - error: Any error that occurred during the evaluation
func PrunePartitionByExpr(
	proc *process.Process,
	bat *batch.Batch,
	partition partition.Partition,
	partitionIndex int32,
) (*batch.Batch, error) {
	// The metadata contains a shifted predicate for table-order batches
	// prefixed with RowID. Explicitly remapped metadata already contains
	// absolute slots for both layouts.
	expr := partition.Expr
	if bat.VectorCount() > 0 && bat.Vecs[0] != nil && bat.Vecs[0].GetType().Oid == types.T_Rowid {
		expr = partition.ExprWithRowID
		if partitionIndex != -1 {
			partitionIndex++
		}
	}
	if expr == nil || bat.VectorCount() == 0 {
		return nil, moerr.NewInternalError(proc.Ctx, "missing partition expression or input")
	}
	if partitionIndex != -1 {
		expr = p.DeepCopyExpr(expr)
		mustReplaceColPos(expr, partitionIndex)
	}
	if err := plan.VisitExprTree(expr, func(e *plan.Expr) error {
		if col := e.GetCol(); col != nil {
			pos := int(col.ColPos)
			if pos < 0 || pos >= bat.VectorCount() || bat.Vecs[pos] == nil {
				return moerr.NewInternalErrorf(proc.Ctx, "invalid partition slot %d", pos)
			}
		}
		return nil
	}); err != nil {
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

	res := batch.NewWithSize(bat.VectorCount())
	for i, v := range bat.Vecs {
		if v != nil {
			res.Vecs[i] = vector.NewVec(*v.GetType(), proc.Mp())
		}
	}
	if vec.IsConstNull() {
		return res, nil
	}
	chosen := vector.MustFixedColNoTypeCheck[bool](vec)
	rows := 0
	for i := 0; i < bat.RowCount(); i++ {
		pos := i
		if vec.IsConst() {
			pos = 0
		}
		if vec.IsNull(uint64(pos)) || !chosen[pos] {
			continue
		}
		for j, v := range res.Vecs {
			if v == nil {
				continue
			}
			if err := v.UnionOne(bat.Vecs[j], int64(i), proc.Mp()); err != nil {
				res.Clean(proc.Mp())
				return nil, err
			}
		}
		rows++
	}
	res.SetRowCount(rows)
	return res, nil
}
