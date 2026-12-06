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
	if rhs.GetVec() != nil {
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
			rowArgs = append(rowArgs, list.List...)
			return rowArgs, nil
		}
	}

	// Constant list materialization uses its first element's type. Give NULL
	// literals and string literals one storage type before materialization so
	// candidate ordering cannot change the vector representation.
	items := append([]*Expr(nil), list.List...)
	target := pb.Type{Id: int32(types.T_varchar)}
	for i, item := range items {
		if item == nil || item.GetLit() == nil || item.Typ.Id == target.Id {
			continue
		}
		if item.GetLit().Isnull {
			copy := *item
			copy.Typ = target
			items[i] = &copy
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
