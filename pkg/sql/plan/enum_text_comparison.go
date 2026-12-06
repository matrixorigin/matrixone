// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// enumComparisonIdentity reuses the existing source-domain provenance. A
// string column has the 4.2 binary collation and wins over general_ci at the
// same coercibility; literals and parameters inherit the ENUM collation.
func enumComparisonIdentity(args []*Expr, bindCtx *BindContext) (uint32, bool) {
	identity := uint32(types.EnumCollationGeneralCI)
	found := false
	var visit func(*Expr)
	visit = func(expr *Expr) {
		if expr == nil {
			return
		}
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				visit(item)
			}
			return
		}
		var source *plan.Type
		if bindCtx != nil {
			source = bindCtx.mysqlSpecialNumericTypeForExpr(expr)
		} else if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
			source = &raw.Typ
		}
		if isEnumPlanType(source) {
			found = true
			if source.EnumCollation != types.EnumCollationGeneralCI {
				identity = source.EnumCollation
			}
			return
		}
		if (expr.GetCol() != nil || expr.GetCorr() != nil) && types.T(expr.Typ.Id).IsMySQLString() {
			identity = types.EnumCollationUTF8Bin
			return
		}
		if fn := expr.GetF(); fn != nil {
			for _, arg := range fn.Args {
				visit(arg)
			}
		}
	}
	for _, arg := range args {
		visit(arg)
	}
	return identity, found
}

func enumTextOperand(expr *Expr) bool {
	if expr == nil {
		return false
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if !enumTextOperand(item) {
				return false
			}
		}
		return true
	}
	return types.T(expr.Typ.Id).IsMySQLString() || (types.T(expr.Typ.Id) == types.T_any && isNullLiteralExpr(expr))
}

// A binary string makes the entire comparison bytewise, including IN lists.
// Inspect only the resulting operand: CAST(binary AS CHAR) is text again.
func enumBinaryOperand(expr *Expr) bool {
	if expr == nil {
		return false
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if enumBinaryOperand(item) {
				return true
			}
		}
		return false
	}
	if lit := expr.GetLit(); lit != nil && lit.IsBin {
		return true
	}
	switch types.T(expr.Typ.Id) {
	case types.T_binary, types.T_varbinary, types.T_blob:
		return true
	default:
		return false
	}
}

// The text charset is plan field 8 on main. Mark only the LIKE subject, so
// existing LIKE execution can select the resolved text or byte semantics.
func enumLikeWithCharset(ctx context.Context, args []*Expr, charset uint32) ([]*Expr, error) {
	var value *Expr
	if isEnumOrSetDisplayValueExpr(args[0]) || enumRuntimeParameter(args[0]) {
		value = DeepCopyExpr(args[0])
		value.Typ.Id = int32(types.T_varchar)
		value.Typ.EnumEncoding = charset
	} else {
		target := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen, EnumEncoding: charset}
		var err error
		value, err = appendCastBeforeExpr(ctx, args[0], target)
		if err != nil {
			return nil, err
		}
	}
	result := append([]*Expr(nil), args...)
	result[0] = value
	if enumRuntimeParameter(args[1]) {
		// Runtime variables are already carried as text. Avoid an implicit
		// text-to-varchar cast, which would discard their binary string domain.
		result[1] = DeepCopyExpr(args[1])
		result[1].Typ.Id = int32(types.T_varchar)
	}
	return result, nil
}

// Literal equality can use the physical ordinal only when the selected
// collation maps the literal to exactly one stored value (including zero).
func enumLiteralEquality(args []*Expr, identity uint32) ([]*Expr, bool, error) {
	for column := range 2 {
		raw, ok := storedMySQLSpecialTypeExpr(args[column])
		if !ok || !isEnumPlanType(&raw.Typ) || (raw.GetCol() == nil && raw.GetCorr() == nil) {
			continue
		}
		lit := args[1-column].GetLit()
		if lit == nil || lit.Isnull || lit.Src != nil {
			continue
		}
		text, ok := lit.Value.(*plan.Literal_Sval)
		if !ok {
			continue
		}
		members, err := types.DecodeEnumMembers(raw.Typ.Enumvalues, raw.Typ.EnumEncoding)
		if err != nil {
			return nil, false, err
		}
		equal := func(a, b string) bool {
			a, b = strings.TrimRight(a, " "), strings.TrimRight(b, " ")
			return a == b || (identity == types.EnumCollationGeneralCI && collation.EqualGeneralCI(a, b))
		}
		matches := 0
		var ordinal uint32
		if equal("", text.Sval) {
			matches++
		}
		for i, member := range members {
			if equal(member, text.Sval) {
				matches++
				ordinal = uint32(i + 1)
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

func enumRuntimeParameter(expr *Expr) bool {
	return expr != nil && (expr.GetP() != nil || expr.GetV() != nil)
}

func enumParameterOrdinal(expr *Expr, bindCtx *BindContext, builder *QueryBuilder) (*Expr, bool, error) {
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok && isEnumPlanType(&raw.Typ) {
		return raw, true, nil
	}
	if bindCtx == nil || builder == nil || expr.GetCol() == nil ||
		!isEnumPlanType(bindCtx.mysqlSpecialNumericTypeForExpr(expr)) {
		return nil, false, nil
	}
	nodeID, ok := builder.tag2NodeID[expr.GetCol().RelPos]
	if !ok {
		return nil, false, nil
	}
	distinctInputs := builder.distinctInputNodes(nodeID)
	transparent := func(node *plan.Node, _ int32) bool {
		_, distinct := distinctInputs[node.NodeId]
		return node.NodeType == plan.Node_PROJECT && !distinct
	}
	isOrdinalColumn := func(e *Expr) bool { return enumDisplayColumn(e).GetCol() != nil }
	if !builder.isProjectedDisplayValueExpr(expr, isOrdinalColumn, true, transparent, nil) {
		return nil, false, nil
	}
	return builder.materializeProjectedMySQLSpecialStorage(expr, nil, nil)
}

// A parameter is transported as text, but its runtime kind determines
// whether ENUM comparison consumes an ordinal or a displayed label.
func rewriteEnumParameterComparison(ctx context.Context, name string, args []*Expr, bindCtx *BindContext, builder *QueryBuilder, binary bool) ([]*Expr, bool, error) {
	if len(args) != 2 {
		return nil, false, nil
	}
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
	default:
		return nil, false, nil
	}
	for column := range 2 {
		if !enumRuntimeParameter(args[1-column]) {
			continue
		}
		raw, ok, err := enumParameterOrdinal(args[column], bindCtx, builder)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			continue
		}
		identity, found := enumComparisonIdentity(args, bindCtx)
		if !found {
			continue
		}
		collationID := int64(identity)
		if binary {
			collationID = -1
		}
		param := DeepCopyExpr(args[1-column])
		// Do not insert a cast: the direct parameter vector carries its
		// runtime numeric and binary metadata.
		param.Typ.Id = int32(types.T_varchar)
		cmp, err := BindFuncExprImplByPlanExpr(ctx, "_enum_param_compare", []*Expr{
			raw, param, makePlan2StringConstExprWithType(raw.Typ.Enumvalues),
			makePlan2Int64ConstExprWithType(int64(raw.Typ.EnumEncoding)),
			makePlan2Int64ConstExprWithType(collationID),
			makePlan2BoolConstExprWithType(name == "<=>"),
		})
		if err != nil {
			return nil, false, err
		}
		zero := makePlan2Int64ConstExprWithType(0)
		if column == 0 {
			return []*Expr{cmp, zero}, true, nil
		}
		return []*Expr{zero, cmp}, true, nil
	}
	return nil, false, nil
}

func rewriteEnumTextComparison(ctx context.Context, name string, args []*Expr, bindCtx *BindContext, builder *QueryBuilder) ([]*Expr, error) {
	if result, ok, err := rewriteEnumParameterComparison(ctx, name, args, bindCtx, builder, false); ok || err != nil {
		return result, err
	}
	if (name == "in" || name == "not_in") && len(args) == 2 {
		if list := args[1].GetList(); list != nil {
			if _, found := enumComparisonIdentity(args, bindCtx); found {
				for _, item := range list.List {
					if enumRuntimeParameter(item) {
						// Keep the operands intact; the IN binder expands runtime
						// parameters into individually typed comparisons.
						if _, direct := storedMySQLSpecialTypeExpr(args[0]); !direct {
							raw, ok, err := enumParameterOrdinal(args[0], bindCtx, builder)
							if err != nil {
								return nil, err
							}
							if ok {
								wrapped, err := makeEnumOrSetDisplayValue(ctx, raw)
								if err != nil {
									return nil, err
								}
								args = append([]*Expr(nil), args...)
								args[0] = wrapped
							}
						}
						return args, nil
					}
				}
			}
		}
	}
	operands := args
	if name == "like" && len(args) == 3 {
		operands = args[:2] // ESCAPE controls parsing, not the comparison collation.
	}
	for _, arg := range operands {
		if enumBinaryOperand(arg) {
			if name == "like" && len(operands) == 2 {
				if _, found := enumComparisonIdentity(operands, bindCtx); found {
					return enumLikeWithCharset(ctx, args, uint32(types.CharsetBinary))
				}
			}
			return args, nil
		}
	}
	if name == "like" && (len(args) == 2 || len(args) == 3) && enumTextOperand(args[0]) && enumTextOperand(args[1]) {
		identity, found := enumComparisonIdentity(args[:2], bindCtx)
		if found && identity == types.EnumCollationGeneralCI {
			return enumLikeWithCharset(ctx, args, identity)
		}
		return args, nil
	}
	if len(args) != 2 {
		return args, nil
	}
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=", "in", "not_in":
	default:
		return args, nil
	}
	if !enumTextOperand(args[0]) || !enumTextOperand(args[1]) {
		return args, nil
	}
	identity, found := enumComparisonIdentity(args, bindCtx)
	if !found || identity == types.EnumCollationLegacy {
		return args, nil
	}
	if name == "=" || name == "<=>" || name == "!=" || name == "<>" {
		if result, ok, err := enumLiteralEquality(args, identity); ok || err != nil {
			return result, err
		}
	}
	if identity != types.EnumCollationGeneralCI {
		return args, nil
	}
	if name == "<" || name == "<=" || name == ">" || name == ">=" {
		cmp, err := BindFuncExprImplByPlanExpr(ctx, "_enum_general_ci_compare", args)
		if err != nil {
			return nil, err
		}
		return []*Expr{cmp, makePlan2Int64ConstExprWithType(0)}, nil
	}
	var key func(*Expr) (*Expr, error)
	key = func(expr *Expr) (*Expr, error) {
		if list := expr.GetList(); list != nil {
			copy := *expr
			items := make([]*Expr, len(list.List))
			for i, item := range list.List {
				var err error
				items[i], err = key(item)
				if err != nil {
					return nil, err
				}
			}
			copy.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
			return &copy, nil
		}
		return BindFuncExprImplByPlanExpr(ctx, "_enum_general_ci_key", []*Expr{expr})
	}
	result := make([]*Expr, len(args))
	for i, arg := range args {
		var err error
		result[i], err = key(arg)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}
