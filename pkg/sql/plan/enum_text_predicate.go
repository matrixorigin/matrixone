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

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func enumTextPredicateName(name string, arity int) bool {
	switch name {
	case "=", "<=>", "<>", "!=", "<", "<=", ">", ">=":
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
		if !isEnumTextOperand(args[0]) {
			return false
		}
		for _, member := range args[1].GetList().List {
			if member == nil {
				return false
			}
			if isEnumTextOperand(member) {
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
		if !isEnumTextOperand(arg) {
			// Numeric and temporal consumers retain their existing conversion
			// rules. In particular, numeric ENUM/SET comparisons use storage.
			return false
		}
	}
	return true
}

func isEnumTextOperand(expr *Expr) bool {
	oid := types.T(expr.Typ.Id)
	return oid.IsMySQLString() || oid.IsRune() || (oid == types.T_any && isNullLiteralExpr(expr))
}

// RuneX is a physical representation of CHAR/VARCHAR. Use the existing
// string conversion before resolving ENUM comparison collations, including
// elements of an IN list, without mutating shared expressions.
func enumTextStringOperand(ctx context.Context, expr *Expr) (*Expr, error) {
	if list := expr.GetList(); list != nil {
		var items []*Expr
		for i, item := range list.List {
			converted, err := enumTextStringOperand(ctx, item)
			if err != nil {
				return nil, err
			}
			if converted != item {
				if items == nil {
					items = append([]*Expr(nil), list.List...)
				}
				items[i] = converted
			}
		}
		if items != nil {
			copy := *expr
			copy.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
			return &copy, nil
		}
		return expr, nil
	}
	if !types.T(expr.Typ.Id).IsRune() {
		return expr, nil
	}
	typ := makeTypeByPlan2Expr(expr)
	if typ.IsRuneVarchar() {
		return runeAsString(ctx, expr)
	}
	// CHAR comparison does not depend on PAD_CHAR_TO_FULL_LENGTH.
	str := typ.RuneStringType()
	return appendComparisonCastBeforeExpr(ctx, expr, makePlan2Type(&str))
}

// Mixed numeric lists need both the stored ENUM/SET value and the label.
func isMixedNumericInList(name string, args []*Expr) bool {
	if (name != "in" && name != "not_in") || len(args) != 2 || args[0] == nil || args[1] == nil || args[1].GetList() == nil {
		return false
	}
	var numeric, other bool
	for _, item := range args[1].GetList().List {
		if item == nil {
			return false
		}
		isNumeric := isNumericInCandidate(item)
		numeric = numeric || isNumeric
		other = other || !isNumeric
	}
	return numeric && other
}

func isNumericInCandidate(expr *Expr) bool {
	typ := makeTypeByPlan2Expr(expr)
	return typ.IsNumeric() || typ.Oid == types.T_bool
}

func hasEnumComparisonSource(args []*Expr, source *BindContext) bool {
	for _, arg := range args {
		if arg == nil {
			continue
		}
		if isEnumComparisonSource(source, arg) {
			return true
		}
		if list := arg.GetList(); list != nil {
			for _, member := range list.List {
				if isEnumComparisonSource(source, member) {
					return true
				}
			}
		}
	}
	return false
}

func isEnumComparisonSource(source *BindContext, expr *Expr) bool {
	if source == nil {
		return isEnumPlanType(storedEnumDisplayType(expr))
	}
	return isEnumPlanType(source.enumComparisonSource(expr))
}

func needsEnumTextPredicate(name string, args []*Expr, source *BindContext) bool {
	return enumTextPredicateName(name, len(args)) && enumTextOperands(name, args) && hasEnumComparisonSource(args, source)
}

// rewriteEnumTextPredicate applies the column's general-ci identity to text
// predicates. LIKE, binary collations and numeric storage comparisons keep
// their existing operators and executors.
func rewriteEnumTextPredicate(ctx context.Context, name string, args []*Expr, source *BindContext) ([]*Expr, error) {
	if !needsEnumTextPredicate(name, args, source) {
		return args, nil
	}
	return applyEnumTextPredicate(ctx, name, args)
}

func applyEnumTextPredicate(ctx context.Context, name string, args []*Expr) ([]*Expr, error) {
	indexes := expressionCollationIndexes(name, len(args))
	textArgs := args
	copied := false
	for _, index := range indexes {
		converted, err := enumTextStringOperand(ctx, args[index])
		if err != nil {
			return nil, err
		}
		if converted != args[index] {
			if !copied {
				textArgs = append([]*Expr(nil), args...)
				copied = true
			}
			textArgs[index] = converted
		}
	}
	selected, _, err := resolveExpressionCollation(ctx, name, expressionCollationCandidates(textArgs, indexes))
	if err != nil {
		return nil, err
	}
	if selected.charset != uint32(types.CharsetUTF8) || selected.version != uint32(types.CollationVersionLegacy) {
		if selected.charset == uint32(types.CharsetUTF8MB4UnicodeCI) {
			return textArgs, nil
		}
		return args, nil
	}
	args = textArgs
	if name == "=" || name == "<=>" || name == "<>" || name == "!=" {
		if optimized, ok, err := enumLiteralEquality(args); ok || err != nil {
			return optimized, err
		}
	}

	args, err = normalizeExpressionCollations(ctx, name, args)
	if err != nil {
		return nil, err
	}
	if name == "<" || name == "<=" || name == ">" || name == ">=" {
		comparison, err := BindFuncExprImplByPlanExpr(ctx, "_enum_general_ci_compare", args)
		if err != nil {
			return nil, err
		}
		return []*Expr{comparison, makePlan2Int64ConstExprWithType(0)}, nil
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

// enumLiteralEquality lowers a constant label to its ordinal only when the
// chosen text collation identifies exactly one stored value. Ambiguous labels,
// parameters and non-column expressions keep the ordinary text comparison.
func enumLiteralEquality(args []*Expr) ([]*Expr, bool, error) {
	for column := range 2 {
		raw, ok := storedMySQLSpecialTypeExpr(args[column])
		if !ok || !isEnumPlanType(&raw.Typ) || (raw.GetCol() == nil && raw.GetCorr() == nil) {
			continue
		}
		literal := args[1-column].GetLit()
		if literal == nil || literal.Isnull || literal.Src != nil || args[1-column].GetPreparedNumeric() != nil {
			continue
		}
		text, ok := literal.Value.(*plan.Literal_Sval)
		if !ok {
			continue
		}
		members, err := types.DecodeEnumMembers(raw.Typ.Enumvalues, raw.Typ.GetEnumEncoding())
		if err != nil {
			return nil, false, err
		}
		matches := 0
		var ordinal uint32
		if collation.CompareGeneralCI(nil, []byte(text.Sval)) == 0 {
			matches++ // the error ordinal also displays as an empty string
		}
		for i, member := range members {
			if collation.CompareGeneralCI([]byte(member), []byte(text.Sval)) == 0 {
				matches++
				ordinal = uint32(i + 1)
				if matches > 1 {
					break
				}
			}
		}
		if matches != 1 {
			continue
		}
		typ := *DeepCopyType(&raw.Typ)
		typ.NotNullable = true
		constant := &plan.Expr{Typ: typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_EnumVal{EnumVal: ordinal}}}}
		result := append([]*Expr(nil), args...)
		result[column], result[1-column] = raw, constant
		return result, true, nil
	}
	return nil, false, nil
}

func storedEnumDisplayType(e *Expr) *plan.Type {
	if raw, ok := storedMySQLSpecialTypeExpr(e); ok && isEnumPlanType(&raw.Typ) {
		return &raw.Typ
	}
	return nil
}

// enumComparisonSource consults existing query-block metadata for text
// comparisons. COLLATE preserves the source while choosing a new rule; this
// comparison provenance does not establish an ordinal value.
func (bc *BindContext) enumComparisonSource(expr *Expr) *plan.Type {
	return bc.enumComparisonSourceAt(expr, make(map[*Expr]bool), make(map[[2]int32]bool))
}

func (bc *BindContext) enumComparisonSourceAt(expr *Expr, expressions map[*Expr]bool, nodes map[[2]int32]bool) *plan.Type {
	if bc == nil || expr == nil || expressions[expr] {
		return nil
	}
	expressions[expr] = true
	defer delete(expressions, expr)
	if typ := storedEnumDisplayType(expr); typ != nil {
		return typ
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" &&
		len(fn.Args) > 0 && expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0 {
		return bc.enumComparisonSourceAt(fn.Args[0], expressions, nodes)
	}
	if sub := expr.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR &&
		bc.builder != nil && sub.NodeId >= 0 && int(sub.NodeId) < len(bc.builder.ctxByNode) {
		if owner := bc.builder.ctxByNode[sub.NodeId]; owner != nil && len(owner.projects) > 0 && sub.RowSize == 1 {
			return owner.enumComparisonSourceAt(owner.projects[0], expressions, nodes)
		}
	}
	if corr := expr.GetCorr(); corr != nil {
		owner := bc
		for depth := int32(0); owner != nil && depth < corr.Depth; depth++ {
			owner = owner.parent
			for owner != nil && owner.binder == nil {
				owner = owner.parent
			}
		}
		if owner == nil {
			return nil
		}
		column := GetColExpr(expr.Typ, corr.RelPos, corr.ColPos)
		return owner.enumComparisonSourceAt(column, expressions, nodes)
	}
	if col := expr.GetCol(); col != nil {
		for owner := bc; owner != nil; owner = owner.parent {
			if typ := owner.mysqlSpecialOrderTypeForExpr(expr); isEnumPlanType(typ) {
				return typ
			}
			if owner.groupTag > 0 && col.RelPos == owner.groupTag && col.ColPos >= 0 && int(col.ColPos) < len(owner.groups) {
				if typ := owner.enumComparisonSourceAt(owner.groups[col.ColPos], expressions, nodes); typ != nil {
					return typ
				}
			}
			if owner.rootTag() > 0 && col.RelPos == owner.rootTag() && col.ColPos >= 0 && int(col.ColPos) < len(owner.projects) {
				project := owner.projects[col.ColPos]
				if source := project.GetCol(); source == nil || source.RelPos != col.RelPos || source.ColPos != col.ColPos {
					if typ := owner.enumComparisonSourceAt(project, expressions, nodes); typ != nil {
						return typ
					}
				}
			}
			if binding := owner.bindingByTag[col.RelPos]; binding != nil && owner.builder != nil &&
				binding.nodeId >= 0 && int(binding.nodeId) < len(owner.builder.ctxByNode) {
				input := owner.builder.ctxByNode[binding.nodeId]
				if input != nil && input != owner && col.ColPos >= 0 && int(col.ColPos) < len(input.projects) {
					if typ := input.enumComparisonSourceAt(input.projects[col.ColPos], expressions, nodes); typ != nil {
						return typ
					}
				}
			}
		}
		if bc.builder != nil {
			if nodeID, ok := bc.builder.tag2NodeID[col.RelPos]; ok {
				return bc.enumComparisonSetSource(nodeID, col.ColPos, expressions, nodes)
			}
		}
	}
	return nil
}

func (bc *BindContext) enumComparisonSetSource(nodeID, pos int32, expressions map[*Expr]bool, nodes map[[2]int32]bool) *plan.Type {
	if bc == nil || bc.builder == nil || bc.builder.qry == nil || nodeID < 0 ||
		int(nodeID) >= len(bc.builder.qry.Nodes) || pos < 0 {
		return nil
	}
	key := [2]int32{nodeID, pos}
	if nodes[key] {
		return nil
	}
	nodes[key] = true
	defer delete(nodes, key)
	node := bc.builder.qry.Nodes[nodeID]
	if node == nil {
		return nil
	}
	switch node.NodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL:
		for _, child := range node.Children {
			if typ := bc.enumComparisonSetSource(child, pos, expressions, nodes); typ != nil {
				return typ
			}
		}
	case plan.Node_SINK_SCAN:
		for _, step := range node.SourceStep {
			if step >= 0 && int(step) < len(bc.builder.qry.Steps) {
				if typ := bc.enumComparisonSetSource(bc.builder.qry.Steps[step], pos, expressions, nodes); typ != nil {
					return typ
				}
			}
		}
	case plan.Node_SINK:
		if len(node.Children) == 1 {
			return bc.enumComparisonSetSource(node.Children[0], pos, expressions, nodes)
		}
	default:
		if int(pos) >= len(node.ProjectList) {
			return nil
		}
		owner := bc
		if int(nodeID) < len(bc.builder.ctxByNode) && bc.builder.ctxByNode[nodeID] != nil {
			owner = bc.builder.ctxByNode[nodeID]
		}
		return owner.enumComparisonSourceAt(node.ProjectList[pos], expressions, nodes)
	}
	return nil
}
