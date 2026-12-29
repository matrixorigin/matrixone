// Copyright 2021-2024 Matrix Origin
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

package plan

import (
	"context"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// RestorePartitionPredicate repairs old catalog expressions in memory, once
// per metadata load. Never change the serialized expression or its input tree.
func RestorePartitionPredicate(ctx context.Context, method partition.PartitionMethod, previous, current *plan.Expr) (*plan.Expr, error) {
	switch method {
	case partition.PartitionMethod_List:
		return restoreListNull(ctx, current)
	case partition.PartitionMethod_Range:
		return restoreRangeBounds(ctx, previous, current)
	}
	return current, nil
}

func partitionConstant(e *plan.Expr) *plan.Expr {
	for e.GetF().GetFunc().GetObjName() == "cast" && len(e.GetF().Args) > 0 {
		e = e.GetF().Args[0]
	}
	return e
}

func restoreListNull(ctx context.Context, e *plan.Expr) (*plan.Expr, error) {
	f := e.GetF()
	if len(f.GetArgs()) != 2 {
		return e, nil
	}
	switch f.Func.GetObjName() {
	case "=":
		// Legacy IN lists were lowered to IN(non-NULL members) OR key = NULL.
		if partitionConstant(f.Args[1]).GetLit().GetIsnull() {
			return BindFuncExprImplByPlanExpr(ctx, "isnull", []*plan.Expr{f.Args[0]})
		}
	case "or":
		left, err := restoreListNull(ctx, f.Args[0])
		if err != nil {
			return nil, err
		}
		right, err := restoreListNull(ctx, f.Args[1])
		if err != nil {
			return nil, err
		}
		if left != f.Args[0] || right != f.Args[1] {
			return BindFuncExprImplByPlanExpr(ctx, "or", []*plan.Expr{left, right})
		}
	}
	return e, nil
}

// The binder emits key < high, key >= low AND key < high, or
// key >= low (MAXVALUE). DROP renumbers survivors without updating those
// bounds. Derive the lower bound from the preceding live upper bound.
func restoreRangeBounds(ctx context.Context, previous, current *plan.Expr) (*plan.Expr, error) {
	f := current.GetF()
	if len(f.GetArgs()) != 2 {
		return current, nil
	}
	lower, upper := current, current
	switch f.Func.GetObjName() {
	case "and":
		lower, upper = f.Args[0], f.Args[1]
	case ">=":
		upper = nil
	case "<":
		if partitionConstant(f.Args[1]).GetMax() != nil {
			upper = nil
		}
	default:
		return current, nil
	}
	if previous == nil {
		if len(lower.GetF().GetArgs()) != 2 {
			return current, nil
		}
		key := lower.GetF().Args[0]
		missing, err := BindFuncExprImplByPlanExpr(ctx, "isnull", []*plan.Expr{DeepCopyExpr(key)})
		if err != nil {
			return nil, err
		}
		if upper == nil {
			upper, err = BindFuncExprImplByPlanExpr(ctx, "isnotnull", []*plan.Expr{key})
			if err != nil {
				return nil, err
			}
		}
		return BindFuncExprImplByPlanExpr(ctx, "or", []*plan.Expr{missing, upper})
	}
	prior := previous.GetF()
	if len(prior.GetArgs()) == 2 && (prior.Func.GetObjName() == "and" || prior.Func.GetObjName() == "or") {
		prior = prior.Args[1].GetF()
	}
	if prior.GetFunc().GetObjName() != "<" || len(prior.Args) != 2 || lower.GetF().GetFunc().GetObjName() != ">=" || len(lower.GetF().Args) != 2 ||
		proto.Equal(prior.Args[1], lower.GetF().Args[1]) {
		return current, nil
	}
	bound, err := BindFuncExprImplByPlanExpr(ctx, ">=", DeepCopyExprList(prior.Args))
	if err != nil || upper == nil {
		return bound, err
	}
	return BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{bound, upper})
}
