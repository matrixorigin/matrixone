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

package dedupjoin

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// setCheck finds a number with bits that have no label in a SET column that ON
// DUPLICATE KEY UPDATE assigns. The assignment cast treats a SET as a plain
// number, and a row with such a number cannot be read.
type setCheck struct {
	col        int32
	assignment int // the first one of the column
	result     int // the position in the result
	unknown    uint64
}

// prepareSetChecks expects the labels of its target column in the type of each
// expression. Without strict mode and with IGNORE nothing is checked: MySQL
// changes the value there, and how depends on whether it was a number or a text.
func (ctr *container) prepareSetChecks(proc *process.Process, exprs []*plan.Expr, cols []int32, result []colexec.ResultPos) error {
	ctr.setChecks = nil
	for i, expr := range exprs {
		if types.T(expr.Typ.Id) != types.T_uint64 || expr.Typ.Enumvalues == "" || slices.Contains(cols[:i], cols[i]) {
			continue
		}
		if !function.WrongEnumSetIsError(proc) {
			return nil
		}
		check := setCheck{col: cols[i], assignment: i, result: slices.Index(result, colexec.NewResultPos(1, cols[i]))}
		if check.result < 0 {
			continue // not stored
		}
		labeled, err := types.SetValidBitmap(expr.Typ.Enumvalues)
		if err != nil {
			return err
		}
		check.unknown = ^labeled
		ctr.setChecks = append(ctr.setChecks, check)
	}
	return nil
}

// checkFinishedRow is called when no other assignment changes the row in
// joinBat1. Compile reports the number when all pipelines have ended without an
// error.
func (ctr *container) checkFinishedRow() {
	for i := range ctr.setChecks {
		check := &ctr.setChecks[i]
		ctr.checkNumber(check, ctr.joinBat1.Vecs[check.col], 0, ctr.savedVecs[check.assignment], 0)
	}
}

// checkProbedRows does the same for all rows of rbat, in which probe has put one
// row for each row of bat with a duplicate, in the same order. It looks for the
// row of a number only if there is one with unknown bits.
func (ctr *container) checkProbedRows(bat *batch.Batch) error {
	for i := range ctr.setChecks {
		check := &ctr.setChecks[i]
		values := ctr.rbat.Vecs[check.result]
		bits := uint64(0) // also of NULL rows, which checkNumber skips
		for _, number := range vector.MustFixedColNoTypeCheck[uint64](values) {
			bits |= number
		}
		if bits&check.unknown == 0 {
			continue
		}
		row := 0
		for start := 0; start < bat.RowCount(); start += hashmap.UnitLimit {
			n := min(hashmap.UnitLimit, bat.RowCount()-start)
			groups, keys, err := ctr.cachedItr.Find(start, n, ctr.vecs)
			if err != nil {
				return err
			}
			for k := range n {
				if keys[k] != 0 && groups[k] != 0 {
					ctr.checkNumber(check, values, row, bat.Vecs[check.col], start+k)
					row++
				}
			}
		}
	}
	return nil
}

// checkNumber records a number with unknown bits. A row that had the same number
// before the statement may keep it.
func (ctr *container) checkNumber(check *setCheck, value *vector.Vector, row int, before *vector.Vector, beforeRow int) {
	if value.IsNull(uint64(row)) {
		return
	}
	number := vector.GetFixedAtNoTypeCheck[uint64](value, row)
	if number&check.unknown != 0 &&
		(before.IsNull(uint64(beforeRow)) || vector.GetFixedAtNoTypeCheck[uint64](before, beforeRow) != number) {
		ctr.odkuSummary.UnknownSetNumber = number
	}
}
