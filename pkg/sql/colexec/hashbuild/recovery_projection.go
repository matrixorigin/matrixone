// Copyright 2026 Matrix Origin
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

package hashbuild

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const recoveryCapacityQuantum = uint64(64 << 10)

func recoveryCheckedAdd(left, right uint64) (uint64, error) {
	if left > math.MaxUint64-right {
		return 0, process.ErrExecutionResourceInvalid
	}
	return left + right, nil
}

func recoveryCheckedMul(left, right uint64) (uint64, error) {
	if left != 0 && right > math.MaxUint64/left {
		return 0, process.ErrExecutionResourceInvalid
	}
	return left * right, nil
}

func roundRecoveryCapacity(size uint64) (uint64, error) {
	if size == 0 {
		return 0, nil
	}
	if size > math.MaxUint64-(recoveryCapacityQuantum-1) {
		return 0, process.ErrExecutionResourceInvalid
	}
	return (size + recoveryCapacityQuantum - 1) &^ (recoveryCapacityQuantum - 1), nil
}

// Hashing and expression evaluation operate on a retained batch. Selection
// and serialization can retry an unpublished range down to a single row.
type recoveryBatchProjection struct {
	maxRows  int
	rowBytes uint64
	columns  int
}

func (ctr *container) ensureRecoveryCapacity(
	proc *process.Process,
	exprs []*plan.Expr,
	projection recoveryBatchProjection,
	analyzer process.Analyzer,
) error {
	if ctr.recoveryCapacity == nil || projection.maxRows <= 0 {
		return process.ErrExecutionResourceInvalid
	}
	expression := ctr.expressionRecoveryPeak
	if projection.maxRows > ctr.expressionRecoveryRows {
		var err error
		expression, err = expressionRecoveryBytes(
			proc,
			exprs,
			projection.maxRows,
			ctr.hashmapBuilder.needDupVec,
		)
		if err != nil {
			return err
		}
	}
	spill, err := spillRecoveryPeak(projection)
	if err != nil {
		return err
	}
	expression = max(expression, ctr.expressionRecoveryPeak)
	spill = max(spill, ctr.spillRecoveryPeak)
	target, err := recoveryCheckedAdd(expression, spill)
	if err != nil {
		return err
	}
	target, err = roundRecoveryCapacity(target)
	if err != nil {
		return err
	}
	if err = ctr.recoveryCapacity.EnsureCapacity(target); err != nil {
		if analyzer != nil {
			analyzer.GetOpStats().AddExtraStat(
				"HashBuildSpillRecoveryReserveRejects", 1)
		}
		return err
	}
	ctr.expressionRecoveryPeak = expression
	ctr.expressionRecoveryRows = max(
		ctr.expressionRecoveryRows, projection.maxRows)
	ctr.spillRecoveryPeak = spill
	if analyzer != nil {
		analyzer.GetOpStats().SetMaxExtraStat(
			"HashBuildSpillRecoveryReservedBytes", hashBuildStatInt64(target))
	}
	return nil
}

func (hb *HashmapBuilder) projectRetainedRecovery(
	src *batch.Batch,
) (recoveryBatchProjection, error) {
	if src == nil || src.RowCount() <= 0 {
		return recoveryBatchProjection{}, process.ErrExecutionResourceInvalid
	}
	// CopyIntoBatches may append to the last partial batch. Prior rows are
	// already covered by the recovery high-water mark. Only the row count
	// for hash scratch and expressions can grow when two inputs are combined.
	rows := min(src.RowCount(), colexec.DefaultBatchSize)
	if last := len(hb.Batches.Buf) - 1; rows < colexec.DefaultBatchSize && last >= 0 {
		if tail := hb.Batches.Buf[last]; tail != nil && tail.RowCount() < colexec.DefaultBatchSize {
			rows = min(rows+tail.RowCount(), colexec.DefaultBatchSize)
		}
	}
	projection := recoveryBatchProjection{maxRows: rows, columns: len(src.Vecs)}
	for _, vec := range src.Vecs {
		if vec == nil || vec.Length() == 0 || !vec.IsConst() && vec.Length() < src.RowCount() {
			return recoveryBatchProjection{}, process.ErrExecutionResourceInvalid
		}
		width := vec.GetType().TypeSize()
		if width < 0 {
			return recoveryBatchProjection{}, process.ErrExecutionResourceInvalid
		}
		// Column maxima can occur in different rows. Their sum bounds any
		// single selection, including skew and repeated constant values.
		size := uint64(width) + maxExternalValueBytes(vec)
		var err error
		projection.rowBytes, err = recoveryCheckedAdd(projection.rowBytes, size)
		if err != nil {
			return recoveryBatchProjection{}, err
		}
	}
	return projection, nil
}

func maxExternalValueBytes(vec *vector.Vector) uint64 {
	if !vec.GetType().IsVarlen() || len(vec.GetArea()) == 0 || vec.IsConstNull() {
		return 0
	}
	// Inspect dictionary entries without flattening or mutating the input.
	var entries vector.Vector
	if vec.IsDict() {
		vec.DictEntries(&entries)
		vec = &entries
	}
	values, _ := vector.MustVarlenaRawData(vec)
	nulls := vec.GetNulls()
	hasNull := !nulls.IsEmpty()
	var largest uint32
	for i := range values {
		if values[i].IsSmall() || hasNull && nulls.Contains(uint64(i)) {
			continue
		}
		_, length := values[i].OffsetLen()
		largest = max(largest, length)
	}
	return uint64(largest)
}

func spillRecoveryPeak(projection recoveryBatchProjection) (uint64, error) {
	if projection.maxRows <= 0 || projection.columns < 0 {
		return 0, process.ErrExecutionResourceInvalid
	}
	rowScratch, err := recoveryCheckedMul(uint64(projection.maxRows), 12)
	if err != nil {
		return 0, err
	}
	// Null/grouping bitmaps, vector growth rounding, and record framing have a
	// bounded per-column allowance. The selected batch and marshal buffer are
	// simultaneously live, hence two copies of the largest row.
	columnSlack, err := recoveryCheckedMul(uint64(projection.columns), 16<<10)
	if err != nil {
		return 0, err
	}
	slack, err := recoveryCheckedAdd(64<<10, columnSlack)
	if err != nil {
		return 0, err
	}
	selected, err := recoveryCheckedAdd(projection.rowBytes, slack)
	if err != nil {
		return 0, err
	}
	total, err := recoveryCheckedAdd(rowScratch, selected)
	if err != nil {
		return 0, err
	}
	columnMarshalSlack, err := recoveryCheckedMul(uint64(projection.columns), 128)
	if err != nil {
		return 0, err
	}
	marshalSlack, err := recoveryCheckedAdd(64<<10, columnMarshalSlack)
	if err != nil {
		return 0, err
	}
	marshal, err := recoveryCheckedAdd(selected, marshalSlack)
	if err != nil {
		return 0, err
	}
	return recoveryCheckedAdd(total, marshal)
}
