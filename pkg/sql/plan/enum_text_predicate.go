// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func enumTextPredicateName(name string, arity int) bool {
	switch name {
	case "=", "<=>", "<>", "!=":
		return arity == 2
	case "in", "not_in":
		return arity == 2
	default:
		return false
	}
}

func enumTextOperands(name string, args []*Expr) bool {
	if name == "in" || name == "not_in" {
		if args[0] == nil || args[0].GetList() != nil || args[1].GetList() == nil {
			return false
		}
		leftType := makeTypeByPlan2Expr(args[0])
		if !leftType.Oid.IsMySQLString() && !(args[0].Typ.Id == int32(types.T_any) && isNullLiteralExpr(args[0])) {
			return false
		}
		for _, member := range args[1].GetList().List {
			if member == nil {
				return false
			}
			typ := makeTypeByPlan2Expr(member)
			if typ.Oid.IsMySQLString() || typ.IsNumeric() ||
				(member.Typ.Id == int32(types.T_any) && isNullLiteralExpr(member)) {
				continue
			}
			return false
		}
		return true
	}
	for _, arg := range args {
		if arg == nil {
			return false
		}
		typ := makeTypeByPlan2Expr(arg)
		if !typ.Oid.IsMySQLString() && !(arg.Typ.Id == int32(types.T_any) && isNullLiteralExpr(arg)) {
			// Numeric and temporal consumers retain their existing conversion
			// rules. In particular, numeric ENUM/SET comparisons use storage.
			return false
		}
	}
	return true
}

func hasGeneralCIEnum(args []*Expr, source func(*Expr) *plan.Type) bool {
	for _, arg := range args {
		if arg == nil {
			continue
		}
		if isGeneralCIEnum(source(arg)) {
			return true
		}
		if list := arg.GetList(); list != nil {
			for _, member := range list.List {
				if isGeneralCIEnum(source(member)) {
					return true
				}
			}
		}
	}
	return false
}

// rewriteEnumTextPredicate changes only equality-family string
// comparisons with ENUM provenance. Ordering, LIKE, binary collations and
// numeric storage comparisons keep their existing operators and executors.
func rewriteEnumTextPredicate(
	ctx context.Context,
	name string,
	args []*Expr,
	source func(*Expr) *plan.Type,
) ([]*Expr, error) {
	if source == nil || !enumTextPredicateName(name, len(args)) ||
		!enumTextOperands(name, args) ||
		!hasGeneralCIEnum(args, source) {
		return args, nil
	}
	indexes := expressionCollationIndexes(name, len(args))
	selected, _, err := resolveExpressionCollation(ctx, name, expressionCollationCandidates(args, indexes))
	if err != nil {
		return nil, err
	}
	if selected.charset != uint32(types.CharsetUTF8) || selected.version != uint32(types.CollationVersionLegacy) {
		return args, nil
	}

	args, err = normalizeExpressionCollations(ctx, name, args)
	if err != nil {
		return nil, err
	}
	var keyOperand func(*Expr) (*Expr, error)
	keyOperand = func(expr *Expr) (*Expr, error) {
		if list := expr.GetList(); list != nil {
			copy := *expr
			items := make([]*Expr, len(list.List))
			for i, item := range list.List {
				items[i], err = keyOperand(item)
				if err != nil {
					return nil, err
				}
			}
			copy.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
			return &copy, nil
		}
		if !types.T(expr.Typ.Id).IsMySQLString() {
			textType := types.New(types.T_varchar, types.MaxVarcharLen, 0)
			target := makePlan2Type(&textType)
			selected.apply(&target)
			expr, err = appendCastBeforeExpr(ctx, expr, target)
			if err != nil {
				return nil, err
			}
		}
		return BindFuncExprImplByPlanExpr(ctx, "_enum_general_ci_key", []*Expr{expr})
	}
	result := append([]*Expr(nil), args...)
	for _, index := range indexes {
		result[index], err = keyOperand(args[index])
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func isGeneralCIEnum(t *plan.Type) bool {
	return isEnumPlanType(t) && t.EnumCollation == types.EnumCollationGeneralCI
}
func storedEnumDisplayType(e *Expr) *plan.Type {
	if raw, ok := storedMySQLSpecialTypeExpr(e); ok && isEnumPlanType(&raw.Typ) {
		return &raw.Typ
	}
	return nil
}
