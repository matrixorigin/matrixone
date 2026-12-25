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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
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
	// A qualified reference such as `other.v` or `db.t.v` must not be silently
	// reinterpreted as DEFAULT(v) of the destination column. MySQL only documents
	// the bare column-name case for `REPLACE ... SET col = col + 1`, so reject any
	// qualifier rather than dropping it.
	if astExpr.NumParts > 1 {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "qualified column reference '%s' is not allowed in replace set value", tree.String(astExpr, dialect.MYSQL))
	}
	colName := strings.ToLower(astExpr.ColName())
	colIdx, ok := b.tableDef.Name2ColIndex[colName]
	if !ok {
		return nil, moerr.NewBadFieldErrorf(b.GetContext(), "invalid input: column '%s' does not exist", astExpr.ColNameOrigin())
	}
	// A generated column has no accessible DEFAULT value; resolving it as
	// DEFAULT(col) would either silently return NULL or fail with a confusing
	// error. Explicitly reject it, consistent with how INSERT blocks explicit
	// values for generated columns.
	if b.tableDef.Cols[colIdx].GeneratedCol != nil {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot reference generated column '%s' in replace set value", astExpr.ColNameOrigin())
	}
	var proc *process.Process
	if b.builder != nil && b.builder.compCtx != nil {
		proc = b.builder.compCtx.GetProcess()
	}
	return getDefaultExprForAssignment(b.GetContext(), b.tableDef.Cols[colIdx], b.tableDef.DbName, proc, false)
}

func (b *ReplaceValueBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind aggregate functions '%s'", funcName)
}

func (b *ReplaceValueBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind window functions '%s'", funcName)
}

func (b *ReplaceValueBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return b.baseBindSubquery(astExpr, isRoot)
}

func (b *ReplaceValueBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}

func (b *ReplaceValueBinder) BindDefaultFunc(astExpr *tree.UnresolvedName, _ int32) (*plan.Expr, error) {
	return resolveTableDefColumnDefaultFuncExpr(b.GetContext(), b.builder, b.ctx, b.tableDef, astExpr)
}

func (b *ReplaceValueBinder) defaultFuncTableDef() *TableDef {
	return b.tableDef
}
