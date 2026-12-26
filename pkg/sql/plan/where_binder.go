// Copyright 2022 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func NewWhereBinder(builder *QueryBuilder, ctx *BindContext) *WhereBinder {
	b := &WhereBinder{}
	b.sysCtx = builder.GetContext()
	b.builder = builder
	b.ctx = ctx
	b.impl = b

	return b
}

func (b *WhereBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	if isRoot && depth == 0 {
		b.condition = astExpr
		defer func() { b.condition = nil }()
	}
	return b.baseBindExpr(astExpr, depth, isRoot)
}

// Only a predicate local to one input can be evaluated before that input
// is materialized. A correlated comparison can also use an inner column.
func (b *WhereBinder) localTo(source *Binding) bool {
	if b.ctx.parent == nil && len(b.ctx.bindings) == 1 {
		return true
	}
	local := true
	walkGroupingSetOrderByExpr(b.condition, func(e tree.Expr) bool {
		if !local {
			return false
		}
		switch name := e.(type) {
		case *tree.Subquery:
			local = false
		case *tree.UnresolvedName:
			for scope := b.ctx; scope != nil; scope = scope.parent {
				binding := scope.bindingByCol[name.ColName()]
				if table := name.TblName(); table != "" {
					binding = b.resolveTableBinding(scope, name.DbName(), table)
				}
				if binding != nil {
					local = binding == source
					break
				}
			}
		}
		return local
	})
	return local
}

func (b *WhereBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	return b.baseBindColRef(astExpr, depth, isRoot)
}

func (b *WhereBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewSyntaxErrorf(b.GetContext(), "aggregate function %s not allowed in WHERE clause", funcName)
}

func (b *WhereBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewSyntaxErrorf(b.GetContext(), "window function %s not allowed in WHERE clause", funcName)
}

func (b *WhereBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return b.baseBindSubquery(astExpr, isRoot)
}

func (b *WhereBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}
