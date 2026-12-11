// Copyright 2025 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// GeneratedColBinder binds expressions for generated columns.
// Unlike DefaultBinder, it resolves each column reference with the
// column's own type instead of a single shared type.
type GeneratedColBinder struct {
	baseBinder
	colNames       []string
	colTypes       []plan.Type
	colDefs        []*plan.ColDef
	currentColName string
	ownerDb        string
	proc           *process.Process
	// displayMySQLSpecialTypes binds ENUM/SET column references with the same
	// SQL-visible label wrapper ordinary query binding produces
	// (cast_index_to_value / cast_index_to_set_value), unless the surrounding
	// numeric/bitwise context requested raw storage. Only CHECK constraints
	// and generated-column expressions opt in; functional-index consumers
	// keep the raw storage binding they already persist.
	displayMySQLSpecialTypes bool
}

func NewGeneratedColBinder(sysCtx context.Context, colNames []string, colTypes []plan.Type) *GeneratedColBinder {
	b := &GeneratedColBinder{
		colNames: colNames,
		colTypes: colTypes,
	}
	b.sysCtx = sysCtx
	b.impl = b
	return b
}

func (b *GeneratedColBinder) enableCanonicalNameConstValueCast() {
	b.allowCanonicalNameConstValueCast = true
}

func (b *GeneratedColBinder) enableDisplayMySQLSpecialTypes() {
	b.displayMySQLSpecialTypes = true
}

// persistedExpressionColumnTypes exposes the owning table's column
// declarations to shared numeric type discovery, which runs without a
// BindContext for persisted CHECK and generated-column expressions. The
// exposure is display-opt-in only: functional-index construction and raw-era
// rebind keep the historical no-op-in behavior with no resolved columns and
// their exact pre-change bindings.
func (b *GeneratedColBinder) persistedExpressionColumnTypes() ([]string, []plan.Type) {
	if !b.displayMySQLSpecialTypes {
		return nil, nil
	}
	return b.colNames, b.colTypes
}

func (b *GeneratedColBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	return b.baseBindExpr(astExpr, depth, isRoot)
}

func (b *GeneratedColBinder) BindColRef(astExpr *tree.UnresolvedName, _ int32, _ bool) (*plan.Expr, error) {
	if astExpr.NumParts > 1 {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "generated column expression cannot use qualified column name '%s'", astExpr.ColNameOrigin())
	}
	col := astExpr.ColName()
	for i, c := range b.colNames {
		if c == col {
			ref := &plan.Expr{
				Typ: b.colTypes[i],
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
					},
				},
			}
			// Mirror baseBinder.BindColRef's context-sensitive ENUM/SET binding:
			// binding a displayed reference adds the label wrapper carrying this
			// column's own declaration, while a numeric/bitwise context that set
			// bindRawMySQLSpecialType keeps the stored ordinal/bitmap. A raw SET
			// reference exposes its physical uint64 bitmap with the member
			// metadata cleared — the same shape the ordinary physical recovery
			// produces — so downstream numeric contracts never convert back
			// through SET semantics; a raw ENUM reference keeps its stored type
			// and members. The shared function-argument machinery then applies
			// numeric and boolean-truth contracts afterwards, exactly as in
			// ordinary SELECT.
			if !b.displayMySQLSpecialTypes || !isEnumOrSetPlanType(&b.colTypes[i]) {
				return ref, nil
			}
			if b.bindRawMySQLSpecialType {
				if isSetPlanType(&b.colTypes[i]) {
					bitmap := DeepCopyExpr(ref)
					bitmap.Typ.Enumvalues = ""
					return bitmap, nil
				}
				return ref, nil
			}
			return makeEnumOrSetDisplayValue(b.GetContext(), ref)
		}
	}
	return nil, moerr.NewBadFieldErrorf(b.GetContext(), "invalid input: column '%s' does not exist or cannot be referenced by a generated column", astExpr.ColNameOrigin())
}

func (b *GeneratedColBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "expression of generated column cannot contain aggregate function '%s'", funcName)
}

func (b *GeneratedColBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "expression of generated column cannot contain window function '%s'", funcName)
}

func (b *GeneratedColBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "expression of generated column cannot contain subquery")
}

func (b *GeneratedColBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "expression of generated column cannot contain time window function '%s'", funcName)
}

func (b *GeneratedColBinder) setDefaultFuncContext(colDefs []*plan.ColDef, currentColName string, ownerDb string, proc *process.Process) {
	b.colDefs = colDefs
	b.currentColName = currentColName
	b.ownerDb = ownerDb
	b.proc = proc
}

func (b *GeneratedColBinder) BindDefaultFunc(astExpr *tree.UnresolvedName, _ int32) (*plan.Expr, error) {
	if astExpr.NumParts > 1 {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "generated column expression cannot use qualified column name '%s'", astExpr.ColNameOrigin())
	}
	if len(b.colDefs) == 0 {
		return nil, moerr.NewInvalidInput(b.GetContext(), "expression of generated column cannot contain DEFAULT function")
	}
	colName := astExpr.ColName()
	if b.currentColName != "" && strings.EqualFold(colName, b.currentColName) {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "generated column '%s' cannot refer to itself in DEFAULT()", astExpr.ColNameOrigin())
	}
	var targetCol *plan.ColDef
	for _, c := range b.colDefs {
		if c == nil || c.Hidden {
			continue
		}
		if strings.EqualFold(c.Name, colName) {
			targetCol = c
			break
		}
	}
	if targetCol == nil {
		return nil, moerr.NewBadFieldError(b.GetContext(), astExpr.ColNameOrigin(), "generated column")
	}
	if targetCol.GeneratedCol != nil {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "generated column cannot refer to generated column '%s' in DEFAULT()", astExpr.ColNameOrigin())
	}
	return resolveColumnDefaultFuncExpr(b.GetContext(), targetCol, astExpr.ColNameOrigin(), b.ownerDb, b.proc, false, "", "")
}
