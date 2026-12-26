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

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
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
	bats := make([]*batch.Batch, len(metadata.Partitions))

	// Process each partition
	for i, p := range metadata.Partitions {
		// Evaluate the partition expression and get matching rows
		res, err := PrunePartitionByExpr(proc, bat, p, partitionIndex)
		if err != nil {
			return partitionservice.PruneResult{}, err
		}
		bats[i] = res
		actual += res.RowCount()
	}

	if expect != actual {
		return partitionservice.PruneResult{},
			moerr.NewInvalidInput(proc.Ctx, "Table has no partition for value from column_list")
	}

	// Return the result containing all partitioned batches and their metadata
	return partitionservice.NewPruneResult(bats, metadata.Partitions), nil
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
	// Create a new batch with the same structure as the input batch
	res := batch.NewWithSize(bat.VectorCount())
	for i := range bat.Vecs {
		res.Vecs[i] = vector.NewVec(*bat.Vecs[i].GetType(), proc.Mp())
	}

	// Handle partition expression
	expr := partition.Expr
	if bat.Vecs[0].GetType().Oid == types.T_Rowid {
		expr = partition.ExprWithRowID
		if partitionIndex != -1 {
			partitionIndex++
		}
	}

	if partitionIndex != -1 {
		// If partitionIndex is specified, create a deep copy of the expression
		// and adjust column positions accordingly
		expr = p.DeepCopyExpr(expr)
		mustReplaceColPos(expr, partitionIndex)
	}

	chosen, executor, err := partitionMatches(proc, bat, expr)
	if err != nil {
		res.Clean(proc.Mp())
		return nil, err
	}
	defer executor.Free()

	// Copy matching rows to the result batch
	for i, c := range chosen {
		if c {
			for j := range res.Vecs {
				err = res.Vecs[j].UnionOne(bat.Vecs[j], int64(i), proc.Mp())
				if err != nil {
					return nil, err
				}
			}
		}
	}

	// Set the row count of the result batch
	res.SetRowCount(res.Vecs[0].Length())
	return res, nil
}

// partitionMatches returns the writer's physical selection, including its
// treatment of nullable partition keys. Free the executor after the last use.
func partitionMatches(proc *process.Process, bat *batch.Batch, expr *plan.Expr) ([]bool, colexec.ExpressionExecutor, error) {
	executor, err := colexec.NewExpressionExecutor(proc, expr)
	if err != nil {
		return nil, nil, err
	}
	vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
	if err != nil {
		executor.Free()
		return nil, nil, err
	}
	return vector.MustFixedColNoTypeCheck[bool](vec), executor, nil
}

// Validate checks a batch in target-column order without copying its rows.
// Each input must have one destination, even if a later key displaces it.
func Validate(proc *process.Process, bat *batch.Batch, parts []partition.Partition) error {
	if bat.RowCount() == 0 {
		return nil
	}
	var matched bitmap.Bitmap
	if err := matched.InitWithSize(int64(bat.RowCount()), proc.Mp()); err != nil {
		return err
	}
	defer matched.Free()
	for _, part := range parts {
		chosen, executor, err := partitionMatches(proc, bat, part.Expr)
		if err != nil {
			return err
		}
		for i, ok := range chosen {
			if ok {
				if matched.Contains(uint64(i)) {
					executor.Free()
					return moerr.NewInvalidInput(proc.Ctx, "row matches multiple partitions")
				}
				matched.Add(uint64(i))
			}
		}
		executor.Free()
	}
	if matched.Count() != bat.RowCount() {
		return moerr.NewInvalidInput(proc.Ctx, "Table has no partition for value from column_list")
	}
	return nil
}
