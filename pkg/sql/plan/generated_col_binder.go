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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// GeneratedColBinder binds expressions for generated columns.
// Unlike DefaultBinder, it resolves each column reference with the
// column's own type instead of a single shared type.
type GeneratedColBinder struct {
	baseBinder
	colNames []string
	colTypes []plan.Type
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

func (b *GeneratedColBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	return b.baseBindExpr(astExpr, depth, isRoot)
}

// Bind comparisons with the same logical identity as a scan. Only after
// lowering to key/compare functions can references use the storage type.
func (b *GeneratedColBinder) bindSchemaExpr(ast tree.Expr, root bool) (*plan.Expr, error) {
	if unicodeCI, ok := b.sysCtx.Value(schemaUnicodeCIKey{}).([]bool); ok {
		// Schema column references have relation tag zero.
		b.ctx = NewBindContext(nil, nil)
		b.ctx.bindingByTag[0] = &Binding{unicodeCI: unicodeCI}
	}
	legacy, _ := b.sysCtx.Value(legacyBinBindingKey{}).(bool)
	for i := range b.colTypes {
		typ := &b.colTypes[i]
		if !legacy && hasExplicitUTF8MB4Bin(typ) && typ.EnumEncoding == types.EnumCollationLegacy {
			typ.EnumEncoding = types.EnumCollationUTF8Bin
		}
	}
	expr, err := b.BindExpr(ast, 0, root)
	if err != nil {
		return nil, err
	}
	_ = visitPlanExprTree(expr, func(node *Expr) error {
		node.Typ = storedExprType(node.Typ)
		// Derived strings (e.g. CONCAT) inherit the column's identity
		// without its scale. Keep explicit COLLATE (rank 0) intact.
		if supportsColumnCharset(&node.Typ) && node.Typ.EnumEncoding == types.EnumCollationUTF8Bin &&
			(!node.Typ.CollationCoercibilitySet || node.Typ.CollationCoercibility == 2) {
			node.Typ.EnumEncoding = types.EnumCollationLegacy
		}
		return nil
	})
	return expr, nil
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
			if isEnumOrSetPlanType(&b.colTypes[i]) {
				if !b.bindRawMySQLSpecialType {
					return makeEnumOrSetDisplayValue(b.GetContext(), ref)
				}
				if isSetPlanType(&b.colTypes[i]) {
					// Numeric consumers see the physical bitmap, not a SET value.
					ref.Typ.Enumvalues = ""
					ref.Typ.EnumEncoding = 0
					ref.Typ.EnumCollation = 0
				}
			}
			return ref, nil
		}
	}
	return nil, moerr.NewInvalidInputf(b.GetContext(), "column '%s' does not exist or cannot be referenced by a generated column", astExpr.ColNameOrigin())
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
