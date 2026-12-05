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

// newRuneMinMaxExec is MIN / MAX of a RuneX column, ordered as the UTF-8
// text the values stand for.
func newRuneMinMaxExec(mp *mpool.MPool, aggID int64, isMin bool, param types.Type) AggFuncExec {
	switch param.Oid {
	case types.T_rune1:
		return newRuneMinMaxExecOf[types.Rune1](mp, aggID, isMin, param)
	case types.T_rune2:
		return newRuneMinMaxExecOf[types.Rune2](mp, aggID, isMin, param)
	case types.T_rune3:
		return newRuneMinMaxExecOf[types.Rune3](mp, aggID, isMin, param)
	case types.T_rune4:
		return newRuneMinMaxExecOf[types.Rune4](mp, aggID, isMin, param)
	}
	panic(moerr.NewInternalErrorNoCtxf("not a rune type '%v' for min/max", param.Oid))
}

func newRuneMinMaxExecOf[R types.RuneT](mp *mpool.MPool, aggID int64, isMin bool, param types.Type) AggFuncExec {
	var exec minMaxExecFixed[R]
	exec.mp = mp
	if isMin {
		exec.comp = types.RuneAscCompare[R]
	} else {
		exec.comp = types.RuneDescCompare[R]
	}
	setupAggInfo(&exec.aggInfo, aggID, param)
	return &exec
}
