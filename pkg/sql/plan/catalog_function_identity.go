// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Retain the current ID unless the stored name and operands match an actual
// assignment from the previous main registry.
func currentCatalogCallID(ctx context.Context, fn *plan.Function) int64 {
	old := fn.Func.Obj
	if fn.RoutineCall != nil {
		return old
	}
	id, overload := function.DecodeOverloadID(old)
	switch {
	case id >= function.LOAD_TEXT && id < function.UUID_V1:
		if current, err := function.GetFunctionIdByName(ctx, fn.Func.ObjName); err == nil && current != id {
			call := function.EncodeOverloadID(current, overload)
			if previousMainCallID(call) == old {
				return call
			}
		}
	}
	return old
}

// previousMainCallID projects a current SQL-bound call onto the registry before
// 4.2's published slots were restored. Catalog recovery and archive verification
// use the same mapping in opposite directions.
func previousMainCallID(call int64) int64 {
	id, overload := function.DecodeOverloadID(call)
	switch {
	case id == function.LOAD_TEXT:
		id = 569
	case id >= function.ESQL_TVF_CONNECT && id <= function.LAST_KAFKA_MESSAGE_ID:
		id = 572 + id - function.ESQL_TVF_CONNECT
	case id >= function.UUID_V1 && id <= function.PERCENTILE_DISC:
		id = 562 + id - function.UUID_V1
	case id >= function.FK_IGNORE_CHECK && id <= function.NOT_NULL_ASSERT:
		id = 637 + id - function.FK_IGNORE_CHECK
	default:
		return call
	}
	return function.EncodeOverloadID(id, overload)
}
