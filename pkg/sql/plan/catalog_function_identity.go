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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Catalog calls retain their name, encoded overload and bound operands. Restore
// only identities that diverged between 4.2 and main, before any table consumer.
func catalogFunctionIdentity(ctx context.Context, fn *plan.Function, args []*plan.Expr) (int64, []*plan.Expr) {
	if fn.RoutineCall != nil {
		return fn.Func.Obj, args
	}
	if isUntaggedEnumConversion(fn.Func.Obj) && len(args) == 2 &&
		!fn.MysqlEnumConversion && !hasMainEnumOperandMetadata(fn.Args) {
		// 4.2.9 left legacy encoding implicit even for computed domains.
		args = append(slices.Clip(args), makePlan2Int64ConstExprWithType(int64(types.EnumEncodingLegacy)))
		id, _ := function.DecodeOverloadID(fn.Func.Obj)
		return function.EncodeOverloadID(id, 1), args
	}
	return currentCatalogCallID(ctx, fn), args
}

// Overload zero of each conversion accepted the implicit legacy encoding in 4.2.
func isUntaggedEnumConversion(call int64) bool {
	id, overload := function.DecodeOverloadID(call)
	return overload == 0 && (id == function.CAST_INDEX_TO_VALUE ||
		id == function.CAST_VALUE_TO_INDEX || id == function.CAST_INDEX_VALUE_TO_INDEX)
}

// Retain the current ID unless the stored name and operands match an actual
// assignment from the previous main registry.
func currentCatalogCallID(ctx context.Context, fn *plan.Function) int64 {
	old := fn.Func.Obj
	id, overload := function.DecodeOverloadID(old)
	switch {
	case id == function.CAST_INDEX_VALUE_TO_INDEX && (overload == 1 || overload == 2):
		current := function.EncodeOverloadID(id, overload+1)
		if previousMainCallID(current, fn.Args) == old {
			return current
		}
	case id >= function.LOAD_TEXT && id < function.UUID_V1:
		if current, err := function.GetFunctionIdByName(ctx, fn.Func.ObjName); err == nil && current != id {
			call := function.EncodeOverloadID(current, overload)
			if previousMainCallID(call, fn.Args) == old {
				return call
			}
		}
	}
	return old
}

// previousMainCallID projects a current SQL-bound call onto the registry before
// 4.2's published slots were restored. Catalog recovery and archive verification
// use the same mapping in opposite directions. The bound argument types
// distinguish the wide integer overloads from the three-argument 4.2 conversion.
func previousMainCallID(call int64, args []*plan.Expr) int64 {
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
	case id == function.CAST_INDEX_VALUE_TO_INDEX && len(args) == 2 && args[1] != nil:
		typ := types.T(args[1].Typ.Id)
		if (overload == 2 && typ == types.T_int64) || (overload == 3 && typ == types.T_uint64) {
			overload--
		}
	default:
		return call
	}
	return function.EncodeOverloadID(id, overload)
}

// Before the explicit assignment marker, main already wrote string literal
// forms and character sets. 4.2.9 emitted neither on string operands. Preserve
// main's authored expressions, including computed strings.
func hasMainEnumOperandMetadata(args []*Expr) bool {
	for _, arg := range args {
		if arg == nil {
			continue
		}
		if arg.GetLit().GetLiteralForm() != plan.StringLiteralForm_STRING_LITERAL_NONE ||
			(types.T(arg.Typ.Id).IsMySQLString() && arg.Typ.Charset != 0) ||
			hasMainEnumOperandMetadata(arg.GetF().GetArgs()) {
			return true
		}
	}
	return false
}
