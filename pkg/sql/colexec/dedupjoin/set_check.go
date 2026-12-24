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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// setCheck finds a number with bits that have no label in a SET column that ON
// DUPLICATE KEY UPDATE assigns. The assignment cast treats a SET as a plain
// number, and a row with such a number cannot be read.
type setCheck struct {
	col        int32
	assignment int // the first one of the column
	unknown    uint64
}

// prepareSetChecks expects the labels of its target column in the type of each
// expression. Without strict mode and with IGNORE nothing is checked: MySQL
// changes the value there, and how depends on whether it was a number or a text.
func (ctr *container) prepareSetChecks(proc *process.Process, exprs []*plan.Expr, cols []int32) error {
	ctr.setChecks = nil
	for i, expr := range exprs {
		if types.T(expr.Typ.Id) != types.T_uint64 || expr.Typ.Enumvalues == "" || slices.Contains(cols[:i], cols[i]) {
			continue
		}
		if !function.WrongEnumSetIsError(proc) {
			return nil
		}
		labeled, err := types.SetValidBitmap(expr.Typ.Enumvalues)
		if err != nil {
			return err
		}
		ctr.setChecks = append(ctr.setChecks, setCheck{col: cols[i], assignment: i, unknown: ^labeled})
	}
	return nil
}

// checkFinishedRow is called when no other assignment changes the row in
// joinBat1. A row that had the same number before the statement may keep it.
// Compile reports the number when all pipelines have ended without an error.
func (ctr *container) checkFinishedRow() {
	for _, check := range ctr.setChecks {
		value, before := ctr.joinBat1.Vecs[check.col], ctr.savedVecs[check.assignment]
		if value.IsNull(0) {
			continue
		}
		number := vector.GetFixedAtNoTypeCheck[uint64](value, 0)
		if number&check.unknown != 0 &&
			(before.IsNull(0) || vector.GetFixedAtNoTypeCheck[uint64](before, 0) != number) {
			ctr.odkuSummary.UnknownSetNumber = number
		}
	}
}
