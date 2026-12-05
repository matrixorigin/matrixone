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
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// use for on duplicate key update clause:  eg: insert into t1 values(1,1),(2,2) on duplicate key update a = a + abs(b), b = values(b)-2
func NewOndupUpdateBinder(
	sysCtx context.Context,
	builder *QueryBuilder,
	ctx *BindContext,
	scanTag, selectTag int32,
	tableDef *plan.TableDef,
	targetDBName, targetTableName string,
	lowerCaseTableNames int64,
) *OndupUpdateBinder {
	b := &OndupUpdateBinder{
		scanTag:             scanTag,
		selectTag:           selectTag,
		tableDef:            tableDef,
		targetDBName:        targetDBName,
		targetTableName:     targetTableName,
		lowerCaseTableNames: lowerCaseTableNames,
	}
	b.sysCtx = sysCtx
	b.builder = builder
	// The conflict row is a lexical owner. Nested subqueries capture this
	// assignment image, rather than the incoming INSERT projection.
	b.ctx = NewBindContext(builder, ctx)
	b.ctx.binder = b
	b.ctx.bindingByTag[scanTag] = &Binding{tag: scanTag}
	b.ctx.bindingByTag[selectTag] = &Binding{tag: selectTag}
	b.impl = b

	return b
}

func (b *OndupUpdateBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	if funcExpr, ok := astExpr.(*tree.FuncExpr); ok {
		funcRef, ok := funcExpr.Func.FunctionReference.(*tree.UnresolvedName)
		if !ok {
			return nil, moerr.NewNYIf(b.GetContext(), "function expr '%v'", astExpr)
		}

		if funcRef.ColName() == "values" {
			if len(funcExpr.Exprs) != 1 {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "column '%s' does not exist", funcExpr.Exprs)
			}

			col, ok := funcExpr.Exprs[0].(*tree.UnresolvedName)
			if !ok {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "column '%s' does not exist", funcExpr.Exprs[0])
			}
			if err := validateInsertColumnQualifiers(
				b.GetContext(), []*tree.UnresolvedName{col}, b.targetDBName, b.targetTableName, b.lowerCaseTableNames,
			); err != nil {
				return nil, err
			}

			colName := col.ColName()
			idx, ok := b.tableDef.Name2ColIndex[colName]
			if !ok {
				return nil, moerr.NewBadFieldErrorf(b.GetContext(), "invalid input: column '%s' does not exist", col.ColNameOrigin())
			}
			if depth > 0 {
				return &plan.Expr{Typ: b.tableDef.Cols[idx].Typ,
					Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: b.selectTag, ColPos: idx, Depth: depth}}}, nil
			}

			return &plan.Expr{
				Typ: b.tableDef.Cols[idx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: b.selectTag,
						ColPos: int32(idx),
						Name:   colName,
					},
				},
			}, nil
		}
	}

	return b.baseBindExpr(astExpr, depth, isRoot)
}

func (b *OndupUpdateBinder) BindAssignmentExpr(astExpr tree.Expr, target Type) (*plan.Expr, error) {
	if !useNumericAssignmentContext(target, b.builder.isInsertIgnore) {
		return b.BindExpr(astExpr, 0, true)
	}
	if isPreparedAssignmentParam(b.builder, astExpr) {
		return b.BindExpr(astExpr, 0, true)
	}
	if subquery, ok := scalarSubqueryExpr(astExpr); ok && !subquery.Exists {
		previousSubqueryTarget := b.numericSubqueryTarget
		b.numericSubqueryTarget = &target
		defer func() { b.numericSubqueryTarget = previousSubqueryTarget }()
		return b.baseBindExpr(astExpr, 0, true)
	}
	return b.bindNumericExprWithContext(astExpr, 0, &target)
}

func scalarSubqueryExpr(astExpr tree.Expr) (*tree.Subquery, bool) {
	for {
		switch expr := astExpr.(type) {
		case *tree.ParenExpr:
			astExpr = expr.Expr
		case *tree.Subquery:
			return expr, true
		default:
			return nil, false
		}
	}
}

func (b *OndupUpdateBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	if err := validateInsertColumnQualifiers(b.GetContext(), []*tree.UnresolvedName{astExpr},
		b.targetDBName, b.targetTableName, b.lowerCaseTableNames); err != nil {
		return nil, err
	}
	colName := astExpr.ColName()
	idx, ok := b.tableDef.Name2ColIndex[colName]
	if !ok {
		return nil, moerr.NewBadFieldErrorf(b.GetContext(), "invalid input: column '%s' does not exist", astExpr.ColNameOrigin())
	}
	if depth > 0 {
		return &plan.Expr{Typ: b.tableDef.Cols[idx].Typ,
			Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: b.scanTag, ColPos: idx, Depth: depth}}}, nil
	}

	return &plan.Expr{
		Typ: b.tableDef.Cols[idx].Typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: b.scanTag,
				ColPos: int32(idx),
				Name:   colName,
			},
		},
	}, nil
}

func (b *OndupUpdateBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind agregate functions '%s'", funcName)
}

func (b *OndupUpdateBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind window functions '%s'", funcName)
}

func (b *OndupUpdateBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return b.baseBindSubquery(astExpr, isRoot)
}

func (b *OndupUpdateBinder) BindDefaultFunc(astExpr *tree.UnresolvedName, _ int32) (*plan.Expr, error) {
	if err := validateInsertColumnQualifiers(b.GetContext(), []*tree.UnresolvedName{astExpr},
		b.targetDBName, b.targetTableName, b.lowerCaseTableNames); err != nil {
		return nil, err
	}
	colName := astExpr.ColName()
	idx, ok := b.tableDef.Name2ColIndex[colName]
	if !ok || b.tableDef.Cols[idx].Hidden {
		return nil, moerr.NewBadFieldError(b.GetContext(), qualifiedInsertColumnName(astExpr), "field list")
	}
	var proc *process.Process
	if b.builder != nil && b.builder.compCtx != nil {
		proc = b.builder.compCtx.GetProcess()
	}
	return resolveColumnDefaultFuncExpr(
		b.GetContext(),
		b.tableDef.Cols[idx],
		astExpr.ColNameOrigin(),
		b.tableDef.DbName,
		proc,
		false, "", "",
	)
}

func (b *OndupUpdateBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}
