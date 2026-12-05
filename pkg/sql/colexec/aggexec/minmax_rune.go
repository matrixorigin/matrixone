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
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// newRuneMinMaxExec is MIN / MAX of a RuneX column, in the order of the
// column's collation, as for the CHAR / VARCHAR it stands for: a bytewise
// collation compares the slots, any other the UTF-8 text.
func newRuneMinMaxExec(mp *mpool.MPool, aggID int64, isMin bool, param types.Type, legacyTextComparator bool) AggFuncExec {
	order := textMinMaxOrder(param, legacyTextComparator)
	switch param.Oid {
	case types.T_rune1:
		return newRuneMinMaxExecOf(mp, aggID, isMin, param, runeOrder[types.Rune1](order, param))
	case types.T_rune2:
		return newRuneMinMaxExecOf(mp, aggID, isMin, param, runeOrder[types.Rune2](order, param))
	case types.T_rune3:
		return newRuneMinMaxExecOf(mp, aggID, isMin, param, runeOrder[types.Rune3](order, param))
	case types.T_rune4:
		return newRuneMinMaxExecOf(mp, aggID, isMin, param, runeOrder[types.Rune4](order, param))
	}
	panic(moerr.NewInternalErrorNoCtxf("not a rune type '%v' for min/max", param.Oid))
}

// runeOrder is the ascending comparison of RuneX values in order o.
func runeOrder[R types.RuneT](o textOrder, param types.Type) func(a, b R) int {
	if o == textOrderBytes {
		return types.RuneCompare[R]
	}
	compare := textOrderCompare(o, param)
	return func(a, b R) int {
		var x, y [4 * types.MaxRuneLen]byte
		return compare(types.RuneToBytes(x[:0], a), types.RuneToBytes(y[:0], b))
	}
}

func newRuneMinMaxExecOf[R types.RuneT](mp *mpool.MPool, aggID int64, isMin bool, param types.Type, asc func(a, b R) int) AggFuncExec {
	var exec minMaxExecFixed[R]
	exec.mp = mp
	if isMin {
		exec.comp = asc
	} else {
		exec.comp = func(a, b R) int { return asc(b, a) }
	}
	setupAggInfo(&exec.aggInfo, aggID, param)
	return &exec
}
