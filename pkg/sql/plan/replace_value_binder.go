// Copyright 2021 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func NewReplaceValueBinder(sysCtx context.Context, builder *QueryBuilder, ctx *BindContext, typ plan.Type, tableDef *plan.TableDef) *ReplaceValueBinder {
	b := &ReplaceValueBinder{typ: typ, tableDef: tableDef}
	b.sysCtx = sysCtx
	b.builder = builder
	b.ctx = ctx
	b.impl = b

	return b
}

func (b *ReplaceValueBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	return b.baseBindExpr(astExpr, depth, isRoot)
}

// BindColRef resolves a column reference to the DEFAULT value of that column,
// matching MySQL's `REPLACE ... SET col = col + 1` semantics where the RHS
// `col` is treated as DEFAULT(col).
func (b *ReplaceValueBinder) BindColRef(astExpr *tree.UnresolvedName, _ int32, _ bool) (*plan.Expr, error) {
	// Only a bare RHS column implicitly means DEFAULT(col). An explicit
	// DEFAULT(table.col) goes through target qualification in the binder.
	if astExpr.NumParts > 1 {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "qualified column reference '%s' is not allowed in replace set value", tree.String(astExpr, dialect.MYSQL))
	}
	return valueColumnDefault(b.GetContext(), b.tableDef, astExpr)
}

func valueColumnDefault(ctx context.Context, table *plan.TableDef, astExpr *tree.UnresolvedName) (*plan.Expr, error) {
	colName := sqlcompat.ToLower(astExpr.ColName())
	colIdx, ok := table.Name2ColIndex[colName]
	if !ok || colIdx < 0 || int(colIdx) >= len(table.Cols) {
		return nil, moerr.NewInvalidInputf(ctx, "column '%s' does not exist", astExpr.ColNameOrigin())
	}
	return namedDefault(ctx, table.Cols[colIdx])
}

func (b *ReplaceValueBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind aggregate functions '%s'", funcName)
}

func (b *ReplaceValueBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind window functions '%s'", funcName)
}

func (b *ReplaceValueBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewNYI(b.GetContext(), "subquery in replace set value")
}

func (b *ReplaceValueBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}
