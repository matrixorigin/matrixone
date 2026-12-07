// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// preparePrefixInArgs keeps materialized candidate sets on the shared-set
// path and returns row-wise arguments when any candidate depends on a row.
func preparePrefixInArgs(ctx context.Context, args []*Expr) ([]*Expr, error) {
	if len(args) != 2 || args[0] == nil || args[1] == nil {
		return nil, nil
	}
	rhs := args[1]
	if rhs.GetVec() != nil || (rhs.GetFold() != nil && rhs.Typ.Id == int32(types.T_tuple)) {
		copy := *rhs
		copy.Typ = pb.Type{Id: int32(types.T_tuple)}
		args[1] = &copy
		return nil, nil
	}
	list := rhs.GetList()
	if list == nil {
		if !function.IsRuntimeConstant(rhs) {
			return args, nil
		}
		return nil, nil
	}
	for _, item := range list.List {
		if !function.IsRuntimeConstant(item) {
			rowArgs := make([]*Expr, 0, len(list.List)+1)
			rowArgs = append(rowArgs, args[0])
			for _, candidate := range list.List {
				// Match fixed-list constant coercion without casting row-varying
				// values or changing the caller's expression list.
				if function.IsRuntimeConstant(candidate) && !candidate.GetLit().GetIsnull() &&
					!types.T(candidate.Typ.Id).IsMySQLString() {
					cast, err := appendCastBeforeExpr(ctx, candidate, pb.Type{Id: int32(types.T_varchar), Width: -1})
					if err != nil {
						return nil, err
					}
					candidate = cast
				}
				rowArgs = append(rowArgs, candidate)
			}
			return rowArgs, nil
		}
	}

	// List materialization uses the first item's physical type. Untyped NULLs
	// and prepared values may otherwise turn that vector into a non-string
	// vector at EXECUTE time. All string families already share varlena storage;
	// keep their bytes intact and normalize only unstable or non-string items.
	items := append([]*Expr(nil), list.List...)
	target := pb.Type{Id: int32(types.T_varchar), Width: -1}
	for i, item := range items {
		if item == nil {
			continue
		}
		if item.GetLit().GetIsnull() {
			copy := *item
			copy.Typ = target
			items[i] = &copy
			continue
		}
		if types.T(item.Typ.Id).IsMySQLString() &&
			(!preparedExprContainsParam(item) || isStableSerializedPrefixCandidate(item)) {
			continue
		}
		cast, err := appendCastBeforeExpr(ctx, item, target)
		if err != nil {
			return nil, err
		}
		items[i] = cast
	}
	copy := *rhs
	copy.Typ = pb.Type{Id: int32(types.T_tuple)}
	copy.Expr = &pb.Expr_List{List: &pb.ExprList{List: items}}
	args[1] = &copy
	return nil, nil
}

// Serializers produce an opaque, stable string representation regardless of
// parameter types. Recasting their output is unnecessary and obscures index
// bounds built from serialized keys.
func isStableSerializedPrefixCandidate(expr *Expr) bool {
	f := expr.GetF()
	if f == nil || f.Func == nil {
		return false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	switch id {
	case function.SERIAL, function.SERIAL_FULL, function.PHYSICAL_SERIAL, function.PHYSICAL_SERIAL_FULL:
		return true
	default:
		return false
	}
}
