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

package aggexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// Int64DecimalFiller is implemented by decimal SUM and AVG, which can take
// their argument as int64 instead of a vector: the exact coefficients of the
// argument's values at its declared scale. An expression that computed its
// result in int64 (colexec.NarrowDecimalEvaluator) can then skip building a
// wide decimal vector that the aggregate would only read back.
type Int64DecimalFiller interface {
	// PrefersInt64Input reports whether the aggregate, as its state stands,
	// takes int64 input on its fastest path. A DISTINCT aggregate does not
	// take it.
	PrefersInt64Input() bool
	// BatchFillInt64 is BatchFill with the argument given as int64: vals
	// holds one coefficient per input row, none NULL, and row offset+i
	// belongs to groups[i]. counts, when not nil, holds the number of rows
	// of each group in groups (CountGroupRows). PreflightBatchFill of an
	// aggregate that prefers int64 input does not read its argument vectors.
	BatchFillInt64(offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error
}

var (
	_ RowCountFiller     = (*groupAggExec)(nil)
	_ Int64DecimalFiller = (*groupAggExec)(nil)
)

func int64AsDecimal64(vals []int64) []types.Decimal64 {
	return util.UnsafeSliceCast[types.Decimal64](vals)
}

func errInt64InputDistinct() error {
	return moerr.NewInternalErrorNoCtx("DISTINCT aggregate given int64 input")
}

func (exec *sumDecimal64FastExec) PrefersInt64Input() bool {
	return narrowDenseApplies(exec.state, false)
}

func (exec *sumDecimal64FastExec) BatchFillInt64(offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error {
	if narrowDenseApplies(exec.state, false) {
		var d narrowDense
		if d.fillDecimal64(groups, int64AsDecimal64(vals), offset, -1, counts) {
			return exec.foldNarrow(&d)
		}
	}
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	// Each row's add, as batchFill would make it.
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		g := grp - 1
		x, y := g>>aggBatchSizeShift, g&aggBatchSizeMask
		sums := chunkArr[types.Decimal128](exec.state[x].vecs[0])
		cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
		v := vals[offset+i]
		sums[y] = sums[y].Add128Unchecked(types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)})
		cnts[y]++
	}
	return nil
}

func (exec *sumDecimal128FastExec) PrefersInt64Input() bool {
	return narrowDenseApplies(exec.state, false)
}

func (exec *sumDecimal128FastExec) BatchFillInt64(offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error {
	if narrowDenseApplies(exec.state, false) {
		var d narrowDense
		if d.fillDecimal64(groups, int64AsDecimal64(vals), offset, -1, counts) {
			return exec.foldNarrow(&d)
		}
	}
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		g := grp - 1
		x, y := g>>aggBatchSizeShift, g&aggBatchSizeMask
		sums := chunkArr[types.Decimal128](exec.state[x].vecs[0])
		cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
		v := vals[offset+i]
		val := types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
		if exec.overflowCheck {
			var err error
			if sums[y], err = sums[y].Add128(val); err != nil {
				return err
			}
		} else {
			sums[y] = sums[y].Add128Unchecked(val)
		}
		cnts[y]++
	}
	return nil
}

// A multi-chunk SUM can take the expression's int64 coefficients
// directly instead of narrowing each value from a Decimal128 vector.
func (exec *sumAvgDecExec[A, S]) narrowSumInput() bool {
	var a A
	_, decimal128 := any(a).(types.Decimal128)
	return decimal128 && exec.isSum && exec.narrowState
}

func (exec *sumAvgDecExec[A, S]) PrefersInt64Input() bool {
	return narrowDenseApplies(exec.state, false) || exec.narrowSumInput() && len(exec.state) > 1 && len(exec.state) <= narrowSumChunks
}

func (exec *sumAvgDecExec[A, S]) BatchFillInt64(offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error {
	if narrowDenseApplies(exec.state, false) {
		var d narrowDense
		if d.fillDecimal64(groups, int64AsDecimal64(vals), offset, -1, counts) {
			return exec.foldNarrow(&d)
		}
	}
	// Growth or a spill retry may have changed the chunk count after
	// evaluation. Reuse the vector path's per-row fallback in that case.
	if exec.narrowSumInput() {
		sum := sumAvgDecExec[types.Decimal64, S]{aggExec: exec.aggExec, isSum: true}
		done := sum.fillNarrowArgs(offset, groups, int64AsDecimal64(vals), nil, false)
		if done == len(groups) {
			return nil
		}
		// The prefix has already been added. Resume at the first wide add.
		offset += done
		groups = groups[done:]
	}
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	// Each row's checked add, in row order, as Fill would make it.
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		g := grp - 1
		x, y := g>>aggBatchSizeShift, g&aggBatchSizeMask
		sumVec := exec.state[x].vecs[0]
		sums := chunkArr[S](sumVec)
		val := decimalStateFromArg[int64, S](vals[offset+i], 0)
		if exec.isSum && sumVec.IsNull(y) {
			sumVec.UnsetNull(y)
			sums[y] = val
			continue
		}
		var err error
		if sums[y], err = decimalStateAdd(sums[y], val); err != nil {
			return err
		}
		if !exec.isSum {
			vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])[y]++
		}
	}
	return nil
}
