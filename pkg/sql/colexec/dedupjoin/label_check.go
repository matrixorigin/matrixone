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
)

// labelCheck finds a number that has no label in an ENUM or SET column that ON
// DUPLICATE KEY UPDATE assigns. The assignment cast treats such a column as a
// plain number, and a row with such a number cannot be read.
type labelCheck struct {
	col        int32
	assignment int    // the first one of the column
	result     int    // the position in the result
	unknown    uint64 // SET: the bits without a label
	members    uint64 // ENUM: the count of labels, 0 for SET
}

// prepareLabelChecks expects the labels of its target column in the type of each
// expression. Compile gives none with IGNORE, and then nothing is checked: a CHECK
// constraint or a foreign key can still skip the row.
func (ctr *container) prepareLabelChecks(exprs []*plan.Expr, cols []int32, result []colexec.ResultPos) error {
	ctr.labelChecks = nil
	for i, expr := range exprs {
		oid := types.T(expr.Typ.Id)
		if oid != types.T_enum && oid != types.T_uint64 || expr.Typ.Enumvalues == "" || slices.Contains(cols[:i], cols[i]) {
			continue
		}
		check := labelCheck{col: cols[i], assignment: i, result: slices.Index(result, colexec.NewResultPos(1, cols[i]))}
		if check.result < 0 {
			continue // not stored
		}
		if oid == types.T_enum {
			count, err := types.CountEnumMembers(expr.Typ.Enumvalues, expr.Typ.GetEnumEncoding())
			if err != nil {
				return err
			}
			check.members = uint64(count)
		} else {
			labeled, err := types.SetValidBitmap(expr.Typ.Enumvalues)
			if err != nil {
				return err
			}
			check.unknown = ^labeled
		}
		ctr.labelChecks = append(ctr.labelChecks, check)
	}
	return nil
}

// checkFinishedRow is called when no other assignment changes the row in
// joinBat1. Compile reports the number when all pipelines have ended without an
// error.
func (ctr *container) checkFinishedRow() {
	for i := range ctr.labelChecks {
		check := &ctr.labelChecks[i]
		ctr.checkNumber(check, ctr.joinBat1.Vecs[check.col], 0, ctr.savedVecs[check.assignment], 0)
	}
}

// checkProbedRows does the same for all rows of rbat, which has one row for each
// row of bat with a duplicate, in the same order, from the row first on. If final
// is given, only the rows with true count, and the last rows of bat can be missing.
// It looks for the row of a number only if there is one without a label.
func (ctr *container) checkProbedRows(bat *batch.Batch, first int, final *vector.Vector) error {
	for i := range ctr.labelChecks {
		check := &ctr.labelChecks[i]
		values := ctr.rbat.Vecs[check.result]
		if !check.mayFail(values) {
			continue
		}
		row := nextFinalRow(final, 0)
		for start := first; start < bat.RowCount() && row < values.Length(); start += hashmap.UnitLimit {
			n := min(hashmap.UnitLimit, bat.RowCount()-start)
			groups, keys, err := ctr.cachedItr.Find(start, n, ctr.vecs)
			if err != nil {
				return err
			}
			for k := 0; k < n && row < values.Length(); k++ {
				if keys[k] != 0 && groups[k] != 0 {
					ctr.checkNumber(check, values, row, bat.Vecs[check.col], start+k)
					row = nextFinalRow(final, row+1)
				}
			}
		}
	}
	return nil
}

// nextFinalRow returns the first row from row on that is true in final.
func nextFinalRow(final *vector.Vector, row int) int {
	for final != nil && row < final.Length() && !vector.GetFixedAtNoTypeCheck[bool](final, row) {
		row++
	}
	return row
}

// mayFail reports whether a value has no label. It does not look at NULL.
func (check *labelCheck) mayFail(values *vector.Vector) bool {
	if check.members != 0 {
		largest := types.Enum(0)
		for _, number := range vector.MustFixedColNoTypeCheck[types.Enum](values) {
			largest = max(largest, number)
		}
		return uint64(largest) > check.members
	}
	bits := uint64(0)
	for _, number := range vector.MustFixedColNoTypeCheck[uint64](values) {
		bits |= number
	}
	return bits&check.unknown != 0
}

// checkNumber records a number without a label. A row that had the same number
// before the statement may keep it.
func (ctr *container) checkNumber(check *labelCheck, value *vector.Vector, row int, before *vector.Vector, beforeRow int) {
	if value.IsNull(uint64(row)) {
		return
	}
	if check.members != 0 {
		number := vector.GetFixedAtNoTypeCheck[types.Enum](value, row)
		if uint64(number) > check.members &&
			(before.IsNull(uint64(beforeRow)) || vector.GetFixedAtNoTypeCheck[types.Enum](before, beforeRow) != number) {
			ctr.odkuSummary.UnknownEnumNumber = uint64(number)
		}
		return
	}
	number := vector.GetFixedAtNoTypeCheck[uint64](value, row)
	if number&check.unknown != 0 &&
		(before.IsNull(uint64(beforeRow)) || vector.GetFixedAtNoTypeCheck[uint64](before, beforeRow) != number) {
		ctr.odkuSummary.UnknownSetNumber = number
	}
}
