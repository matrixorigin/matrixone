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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// use for on duplicate key update clause:  eg: insert into t1 values(1,1),(2,2) on duplicate key update a = a + abs(b), b = values(b)-2
func NewOndupUpdateBinder(sysCtx context.Context, builder *QueryBuilder, ctx *BindContext, scanTag, selectTag int32, tableDef *plan.TableDef) *OndupUpdateBinder {
	b := &OndupUpdateBinder{
		scanTag:   scanTag,
		selectTag: selectTag,
		tableDef:  tableDef,
	}
	b.sysCtx = sysCtx
	b.builder = builder
	b.ctx = ctx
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

			colName := col.ColName()
			idx, ok := b.tableDef.Name2ColIndex[colName]
			if !ok {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "column '%s' does not exist", col.ColNameOrigin())
			}

			return b.bindColumnValue(&plan.Expr{
				Typ: b.tableDef.Cols[idx].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: b.selectTag,
						ColPos: int32(idx),
						Name:   colName,
					},
				},
			})
		}
	}

	return b.baseBindExpr(astExpr, depth, isRoot)
}

func (b *OndupUpdateBinder) BindAssignmentExpr(astExpr tree.Expr, target Type) (*plan.Expr, error) {
	if target.Id == int32(types.T_year) {
		// YEAR consumes a direct ENUM ordinal or SET bitmap; expressions such
		// as CONCAT still establish their own string context.
		return b.bindWithRawMySQLSpecialTypes(func() (*plan.Expr, error) {
			return b.BindExpr(astExpr, 0, true)
		})
	}
	if !isNumericAssignmentTarget(target) || (b.builder != nil && b.builder.isPreparedSpecialAssignmentParam(target, astExpr)) {
		return b.bindWorkingExpr(astExpr, 0, true)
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

// The optional column aliases follow the INSERT target list, not physical column order.
type insertRowAlias struct {
	name    string
	columns map[string]string
}

func resolveInsertAlias(ctx context.Context, stmt *tree.Insert, def *plan.TableDef) (*insertRowAlias, error) {
	a := &insertRowAlias{name: string(stmt.RowAlias.Alias)}
	if sqlcompat.EqualFold(a.name, def.Name) {
		return nil, moerr.NewInvalidInputf(ctx, "not unique table/alias: '%s'", a.name)
	}
	// SET is normalized to an explicit target list by the parser. Do not
	// expose omitted columns just because the projection supplies defaults.
	targets := stmt.Columns
	if targets == nil {
		// Unlike the writable VALUES slots, the implicit row alias exposes
		// every visible column, including materialized generated columns.
		for _, col := range def.Cols {
			if !col.Hidden {
				targets = append(targets, tree.Identifier(col.Name))
			}
		}
	}
	names := stmt.RowAlias.Cols
	if len(names) == 0 {
		names = targets
	}
	if len(targets) != len(names) {
		return nil, moerr.NewInvalidInput(ctx, "insert column alias count does not match the target list")
	}
	a.columns = make(map[string]string, len(targets))
	for i, name := range names {
		key := sqlcompat.ToLower(string(name))
		if _, dup := a.columns[key]; dup {
			return nil, moerr.NewErrDupFieldName(ctx, name)
		}
		target := string(targets[i])
		if stmt.Columns != nil {
			// Implicit targets already carry the catalog key.
			target = sqlcompat.ToLower(target)
		}
		a.columns[key] = target
	}
	return a, nil
}

// Only the destination table can qualify an assignment target or an old-row
// reference. The incoming row alias is visible solely in RHS expressions.
func checkTargetQualifier(ctx context.Context, tableDef *plan.TableDef, ref *tree.UnresolvedName) error {
	if db := ref.DbName(); db != "" && !sqlcompat.EqualFold(db, tableDef.DbName) {
		return moerr.NewInvalidInputf(ctx, "unknown table '%s.%s'", db, ref.TblName())
	}
	if table := ref.TblName(); table != "" && !sqlcompat.EqualFold(table, tableDef.Name) {
		return moerr.NewInvalidInputf(ctx, "unknown table '%s'", table)
	}
	return nil
}

func (b *OndupUpdateBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	colName := astExpr.ColName()
	tag := b.scanTag
	if b.ctx != nil && b.ctx.insertAlias != nil {
		a := b.ctx.insertAlias
		qualifier := astExpr.TblName()
		mapped, exists := a.columns[sqlcompat.ToLower(colName)]
		switch {
		case sqlcompat.EqualFold(qualifier, a.name):
			if astExpr.NumParts != 2 || !exists {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "unknown row alias column '%s'", colName)
			}
			colName = mapped
			tag = b.selectTag
		case qualifier == "" && exists:
			if _, ambiguous := b.tableDef.Name2ColIndex[colName]; ambiguous {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%s'", colName)
			}
			tag = b.selectTag
			colName = mapped
		default:
			if err := checkTargetQualifier(b.GetContext(), b.tableDef, astExpr); err != nil {
				return nil, err
			}
		}
	}
	idx, ok := b.tableDef.Name2ColIndex[colName]
	if !ok {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "column '%s' does not exist", astExpr.ColNameOrigin())
	}

	return b.bindColumnValue(&plan.Expr{
		Typ: b.tableDef.Cols[idx].Typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: tag,
				ColPos: int32(idx),
				Name:   colName,
			},
		},
	})
}

func (b *OndupUpdateBinder) bindColumnValue(expr *plan.Expr) (*plan.Expr, error) {
	if !b.bindRawMySQLSpecialType && isEnumOrSetPlanType(&expr.Typ) {
		return makeEnumOrSetDisplayValue(b.GetContext(), expr)
	}
	return expr, nil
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

func (b *OndupUpdateBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}
