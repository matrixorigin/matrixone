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
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	mysqlparser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var kAlwaysFalseExpr = &plan.Expr{
	Typ: plan.Type{
		Id:          int32(types.T_bool),
		Width:       1,
		Scale:       0,
		NotNullable: true,
	},
	Expr: &plan.Expr_Lit{
		Lit: &plan.Literal{
			Value: &plan.Literal_Bval{
				Bval: false,
			},
		},
	},
}

// Find the innermost local before qualification can turn a bare name into
// a table reference. Explicitly qualified names always designate columns.
func procedureLocal(ctx context.Context, ref *tree.UnresolvedName) (string, int, bool) {
	if ctx == nil || ref.Star || ref.NumParts != 1 || ctx.Value(defines.InSp{}) != true {
		return "", 0, false
	}
	scopes, _ := ctx.Value(defines.VarScopeKey{}).(*[]map[string]interface{})
	if scopes != nil {
		name := sqlcompat.ToLower(ref.ColName())
		for i := len(*scopes) - 1; i >= 0; i-- {
			if _, found := (*scopes)[i][name]; found {
				return name, i, true
			}
		}
	}
	return "", 0, false
}

// BindPredicate preserves the value until the truth test, including when
// the predicate is a bare expression without a comparison operator.
func (b *baseBinder) BindPredicate(ast tree.Expr, depth int32, isRoot bool) (*Expr, error) {
	expr, err := b.bindTruthOperand(ast, depth, isRoot)
	if err == nil && types.T(expr.Typ.Id).IsDecimal() {
		return decimalTruthExpr(b.GetContext(), expr)
	}
	return expr, err
}

func (b *baseBinder) bindTruthOperand(ast tree.Expr, depth int32, isRoot bool) (*Expr, error) {
	expr, err := b.bindWorkingExpr(ast, depth, isRoot)
	if err != nil {
		return nil, err
	}
	return bindMySQLSpecialTruthOperand(b.GetContext(), b.builder, b.ctx, ast, expr)
}

func (b *baseBinder) bindWorkingExpr(ast tree.Expr, depth int32, isRoot bool) (*Expr, error) {
	outer := b.division
	b.division = divisionContext{working: true}
	defer func() { b.division = outer }()
	return b.impl.BindExpr(ast, depth, isRoot)
}

// DECIMAL has no direct BOOL cast. Compare exactly, preserving NULL.
func decimalTruthExpr(ctx context.Context, value *Expr) (*Expr, error) {
	return BindFuncExprImplByPlanExpr(ctx, "!=", []*Expr{value, makePlan2Int64ConstExprWithType(0)})
}

func (b *baseBinder) baseBindExpr(astExpr tree.Expr, depth int32, isRoot bool) (expr *Expr, err error) {
	// Numeric consumers read direct ENUM/SET storage values. Nested string
	// expressions establish their own contracts and still receive labels.
	if b.bindRawMySQLSpecialType {
		if _, direct := unwrapParenExpr(astExpr).(*tree.UnresolvedName); !direct {
			b.bindRawMySQLSpecialType = false
			defer func() { b.bindRawMySQLSpecialType = true }()
		}
	}
	if b.numericParamType != nil && !b.isNumericContextNode(astExpr, depth) {
		paramType := b.numericParamType
		b.numericParamType = nil
		defer func() { b.numericParamType = paramType }()
		return b.impl.BindExpr(astExpr, depth, isRoot)
	}

	switch exprImpl := astExpr.(type) {
	case *tree.CatalogBoundExpr:
		expr = DeepCopyExpr(exprImpl.Bound)
		saved := b.bindRawMySQLSpecialType
		b.bindRawMySQLSpecialType = true
		defer func() { b.bindRawMySQLSpecialType = saved }()
		err = visitGeneratedColumnRefs(expr, func(ref *plan.ColRef, target *Expr) error {
			if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(exprImpl.Columns) {
				return moerr.NewInternalError(b.GetContext(), "invalid catalog check column position")
			}
			source, bindErr := b.baseBindColRef(tree.NewUnresolvedColName(exprImpl.Columns[ref.ColPos].Name), depth, false)
			if bindErr != nil {
				return bindErr
			}
			*target = *source
			return nil
		})
	case *tree.NumVal:
		expr, err = b.bindNumVal(exprImpl, b.defaultValueBindType())
	case *tree.TimeUnitExpr:
		numVal := tree.NewNumVal(exprImpl.Unit, exprImpl.Unit, false, tree.P_char)
		expr, err = b.bindNumVal(numVal, b.defaultValueBindType())
	case *tree.ParenExpr:
		expr, err = b.impl.BindExpr(exprImpl.Expr, depth, isRoot)
		if err == nil {
			b.ctx.applyExplicitTextCollation(expr, exprImpl.ExplicitCollation)
		}

	case *tree.OrExpr:
		expr, err = b.bindFuncExprImplByAstExpr("or", []tree.Expr{exprImpl.Left, exprImpl.Right}, depth)

	case *tree.NotExpr:
		if subqueryAst, ok := exprImpl.Expr.(*tree.Subquery); ok && subqueryAst.Exists {
			expr, err = b.impl.BindSubquery(subqueryAst, isRoot)
			if err != nil {
				return
			}

			expr.GetSub().Typ = plan.SubqueryRef_NOT_EXISTS
		} else {
			expr, err = b.BindPredicate(exprImpl.Expr, depth, false)
			if err != nil {
				return
			}

			expr, err = BindFuncExprImplByPlanExpr(b.GetContext(), "not", []*plan.Expr{expr})
		}

	case *tree.AndExpr:
		expr, err = b.bindFuncExprImplByAstExpr("and", []tree.Expr{exprImpl.Left, exprImpl.Right}, depth)

	case *tree.UnaryExpr:
		expr, err = b.bindUnaryExpr(exprImpl, depth, isRoot)

	case *tree.BinaryExpr:
		expr, err = b.bindBinaryExpr(exprImpl, depth, isRoot)

	case *tree.ComparisonExpr, *tree.RangeCond:
		// Comparisons consume the intermediate decimal rather than the
		// rounded text-protocol projection. Keep this local to the operands.
		previous := b.division
		b.division = divisionContext{working: true}
		defer func() { b.division = previous }()
		if rng, ok := exprImpl.(*tree.RangeCond); ok {
			expr, err = b.bindRangeCond(rng, depth, isRoot)
		} else {
			expr, err = b.bindComparisonExpr(exprImpl.(*tree.ComparisonExpr), depth, isRoot)
		}

	case *tree.FuncExpr:
		expr, err = b.bindFuncExpr(exprImpl, depth, isRoot)

	case *tree.UnresolvedName:
		if udfArg, ok := b.bindSQLUdfArgument(exprImpl); ok {
			expr = udfArg
			break
		}
		if name, i, ok := procedureLocal(b.GetContext(), exprImpl); ok {
			typ := types.T_text.ToType()
			expr = &Expr{
				Typ:  makePlan2Type(&typ),
				Expr: &plan.Expr_V{V: &plan.VarRef{Name: name}},
			}
			typeScopes, _ := b.GetContext().Value(defines.VarScopeTypeKey{}).(*[]map[string]plan.Type)
			if typeScopes != nil && i < len(*typeScopes) {
				if target, found := (*typeScopes)[i][name]; found {
					return appendCastBeforeExpr(b.GetContext(), expr, target)
				}
			}
			return expr, nil
		}
		if exprImpl.StoredValue {
			expr, err = b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
				return b.impl.BindColRef(exprImpl, depth, isRoot)
			})
		} else {
			expr, err = b.impl.BindColRef(exprImpl, depth, isRoot)
		}

	case *tree.SerialExtractExpr:
		expr, err = b.bindFuncExprImplByAstExpr("serial_extract", []tree.Expr{astExpr}, depth)

	case *tree.CastExpr:
		if b.ctx != nil {
			// Some explicit CAST targets use the same overload as an implicit
			// comparison cast. Preserve the distinction for this rewrite.
			b.ctx.deepExistenceInput = false
		}
		var typ Type
		typ, err = getTypeFromAst(b.GetContext(), exprImpl.Type)
		if err != nil {
			return
		}
		parentParamType := b.numericParamType
		b.numericParamType = nil
		// A nested numeric expression (e.g. ABS) must not round its
		// division operand before the explicit conversion.
		previous := b.division
		numeric := makeTypeByPlan2Type(typ).IsNumeric()
		text := types.T(typ.Id).IsMySQLString()
		b.division = divisionContext{working: numeric || text}
		defer func() { b.division = previous }()
		div := decimalLiteralDivision(exprImpl.Expr)
		if div != nil && types.T(typ.Id).IsDecimal() {
			expr, err = b.bindDivision(div, depth, &typ)
		} else if b.mysqlSpecialTypeInAst(exprImpl.Expr) && numeric {
			expr, err = b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
				return b.impl.BindExpr(exprImpl.Expr, depth, false)
			})
		} else if isNumericArithmeticRoot(exprImpl.Expr) ||
			b.isGenericNumericFunctionRoot(exprImpl.Expr, depth, &typ) {
			expr, err = b.bindNumericExprWithContext(exprImpl.Expr, depth, &typ)
		} else {
			expr, err = b.impl.BindExpr(exprImpl.Expr, depth, false)
		}
		b.numericParamType = parentParamType
		if err != nil {
			return
		}
		// ENUM and SET normally bind as their display strings.  An explicit
		// numeric cast is, however, a numeric operand contract in MySQL and
		// must start from the stored ordinal/bitmap instead of that string.
		if numeric {
			if exposed := b.builder.noFromSpecialScalarProjection(b.ctx, exprImpl.Expr, expr); exposed != nil {
				expr = exposed
				if _, raw := storedMySQLSpecialTypeExpr(expr); !raw {
					if special := b.ctx.mysqlSpecialNumericTypeForExpr(expr); special != nil {
						if !mysqlSpecialOrderTypeReversible(special) {
							return nil, moerr.NewNYI(b.GetContext(), "numeric scalar with non-reversible ENUM/SET display")
						}
					}
				}
			}
			if err = rejectNonReversibleCorrelatedNumeric(b.GetContext(), b.ctx, expr); err != nil {
				return nil, err
			}
			expr, _, err = b.builder.storedMySQLSpecialNumericExpr(b.GetContext(), b.ctx, expr)
			if err != nil {
				return nil, err
			}
		}
		if b.builder != nil {
			var rewritten bool
			expr, rewritten, err = b.builder.rewriteProjectedMySQLSpecialTypeDisplayCast(expr, expr, typ)
			if err != nil {
				return
			}
			if rewritten {
				return
			}
		}
		if text {
			expr, err = b.visibleDivision(userVariableTextRead(expr), true)
			if err != nil {
				return nil, err
			}
		}
		if useExplicitCastOverload(b.GetContext(), exprImpl.Type) {
			castCtx := b.GetContext()
			if b.builder != nil && b.builder.viewBindingMode.LegacyIntegerCast {
				castCtx = context.WithValue(castCtx, legacyIntegerCastBindingKey{}, true)
			}
			expr, err = appendExplicitCastBeforeExpr(castCtx, expr, typ)
			if err == nil && b.builder != nil && b.builder.collectSelectWarnings && function.MayWarnOnIntegerCast(expr.GetF()) {
				b.builder.qry.WarningExpressionCount++
			}
		} else if b.builder != nil && b.builder.isPrepareStatement {
			// Preserve explicit conversion in prepared source expressions
			// while retaining the legacy runtime overload.
			expr, err = appendSyntaxExplicitCastBeforeExpr(b.GetContext(), expr, typ)
		} else {
			expr, err = appendCastBeforeExpr(b.GetContext(), expr, typ)
		}

	case *tree.BitCastExpr:
		expr, err = b.bindFuncExprImplByAstExpr("bit_cast", []tree.Expr{astExpr}, depth)

	case *tree.IsNullExpr:
		expr, err = b.bindFuncExprImplByAstExpr("isnull", []tree.Expr{exprImpl.Expr}, depth)

	case *tree.IsNotNullExpr:
		expr, err = b.bindFuncExprImplByAstExpr("isnotnull", []tree.Expr{exprImpl.Expr}, depth)

	case *tree.IsUnknownExpr:
		expr, err = b.bindFuncExprImplByAstExpr("isnull", []tree.Expr{exprImpl.Expr}, depth)

	case *tree.IsNotUnknownExpr:
		expr, err = b.bindFuncExprImplByAstExpr("isnotnull", []tree.Expr{exprImpl.Expr}, depth)

	case *tree.IsTrueExpr:
		expr, err = b.bindFuncExprImplByAstExpr("istrue", []tree.Expr{exprImpl.Expr}, depth)

	case *tree.IsNotTrueExpr:
		expr, err = b.bindFuncExprImplByAstExpr("isnottrue", []tree.Expr{exprImpl.Expr}, depth)

	case *tree.IsFalseExpr:
		expr, err = b.bindFuncExprImplByAstExpr("isfalse", []tree.Expr{exprImpl.Expr}, depth)

	case *tree.IsNotFalseExpr:
		expr, err = b.bindFuncExprImplByAstExpr("isnotfalse", []tree.Expr{exprImpl.Expr}, depth)

	case *tree.Tuple:
		exprs := make([]*Expr, 0, len(exprImpl.Exprs))
		var planItem *Expr
		for _, astItem := range exprImpl.Exprs {
			planItem, err = b.impl.BindExpr(astItem, depth, false)
			if err != nil {
				return
			}
			exprs = append(exprs, planItem)
		}
		expr = &Expr{
			Expr: &plan.Expr_List{
				List: &plan.ExprList{
					List: exprs,
				},
			},
			Typ: plan.Type{
				Id: int32(types.T_tuple),
			},
		}

	case *tree.CaseExpr:
		expr, err = b.bindCaseExpr(exprImpl, depth, isRoot)

	case *tree.IntervalExpr:
		err = moerr.NewNYIf(b.GetContext(), "expr interval'%v'", exprImpl)

	case *tree.XorExpr:
		expr, err = b.bindFuncExprImplByAstExpr("xor", []tree.Expr{exprImpl.Left, exprImpl.Right}, depth)

	case *tree.Subquery:
		expr, err = b.impl.BindSubquery(exprImpl, isRoot)
		if err == nil {
			b.useVisibleScalarResult(expr)
		}

	case *tree.DefaultVal:
		return &Expr{
			Typ: plan.Type{
				Id:          int32(types.T_bool),
				NotNullable: true,
			},
			Expr: &plan.Expr_Lit{
				Lit: &Const{
					Isnull: false,
					Value: &plan.Literal_Defaultval{
						Defaultval: true,
					},
				},
			},
		}, nil
	case *tree.UpdateVal:
		return &Expr{
			Expr: &plan.Expr_Lit{
				Lit: &Const{
					Isnull: false,
					Value: &plan.Literal_UpdateVal{
						UpdateVal: true,
					},
				},
			},
		}, nil
	case *tree.MaxValue:
		return &Expr{
			Expr: &plan.Expr_Max{
				Max: &MaxValue{
					Value: "maxvalue",
				},
			},
		}, nil
	case *tree.VarExpr:
		expr, err = b.baseBindVar(exprImpl, depth, isRoot)

	case *tree.ParamExpr:
		if b.builder == nil || !b.builder.isPrepareStatement {
			err = moerr.NewInvalidInput(b.GetContext(), "only prepare statement can use ? expr")
		} else {
			expr, err = b.baseBindParam(exprImpl, depth, isRoot)
		}

	case *tree.StrVal:
		err = moerr.NewNYIf(b.GetContext(), "expr str'%v'", exprImpl)

	case *tree.ExprList:
		err = moerr.NewNYIf(b.GetContext(), "expr plan.ExprList'%v'", exprImpl)

	case tree.UnqualifiedStar:
		// select * from table
		// * should only appear in SELECT clause
		err = moerr.NewInvalidInput(b.GetContext(), "SELECT clause contains unqualified star")

	case *tree.FullTextMatchExpr:
		expr, err = b.bindFullTextMatchExpr(exprImpl, depth, isRoot)
	default:
		err = moerr.NewNYIf(b.GetContext(), "expr '%+v'", exprImpl)
	}

	return
}

func useExplicitCastOverload(ctx context.Context, typ tree.ResolvableTypeReference) bool {
	t, ok := typ.(*tree.T)
	if !ok {
		return false
	}
	internal := t.InternalType
	switch defines.MysqlType(internal.Oid) {
	case defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
		return true
	case defines.MYSQL_TYPE_JSON:
		legacy, _ := ctx.Value(legacyJSONCastBindingKey{}).(bool)
		return !legacy
	case defines.MYSQL_TYPE_LONGLONG:
		family := strings.ToLower(internal.FamilyString)
		return family == "signed" || family == "integer" ||
			(internal.Unsigned && (family == "" || family == "unsigned"))
	default:
		return false
	}
}

func unwrapParenExpr(astExpr tree.Expr) tree.Expr {
	for {
		paren, ok := astExpr.(*tree.ParenExpr)
		if !ok {
			return astExpr
		}
		astExpr = paren.Expr
	}
}

func (b *baseBinder) baseBindParam(astExpr *tree.ParamExpr, depth int32, isRoot bool) (expr *plan.Expr, err error) {
	typ := types.T_text.ToType()
	param := &Expr{
		Typ: makePlan2Type(&typ),
		Expr: &plan.Expr_P{
			P: &plan.ParamRef{
				Pos: int32(astExpr.Offset),
			},
		},
	}
	b.ctx.applyExplicitTextCollation(param, astExpr.ExplicitCollation)
	if b.builder != nil && b.builder.odkuValidationParams != nil {
		b.builder.odkuValidationParams[param.GetP().Pos] = DeepCopyExpr(param)
	}
	if b.numericParamType != nil {
		return appendCastBeforeExpr(b.GetContext(), param, *b.numericParamType)
	}
	return param, nil
}

func (b *baseBinder) baseBindVar(astExpr *tree.VarExpr, depth int32, isRoot bool) (expr *plan.Expr, err error) {
	typ := types.T_text.ToType()
	// Diagnostic counts have a fixed unsigned type, including in prepared
	// expressions. Their values are resolved at statement execution.
	if astExpr.System && (strings.EqualFold(astExpr.Name, "warning_count") || strings.EqualFold(astExpr.Name, "error_count")) {
		typ = types.T_uint64.ToType()
	} else if astExpr.System && strings.EqualFold(astExpr.Name, "timestamp") {
		typ = types.T_float64.ToType()
	}
	var boundKind vector.PrepareParamKind
	var frozen bool
	if !astExpr.System && b.builder != nil && b.builder.compCtx != nil {
		if resolver, ok := b.builder.compCtx.(interface {
			ResolveUserVariableValueType(string) (types.Type, vector.PrepareParamKind, uint8, bool, bool, error)
		}); ok {
			resolved, kind, collation, tracked, isFrozen, resolveErr := resolver.ResolveUserVariableValueType(astExpr.Name)
			if !tracked {
				b.builder.hasUntrackedSessionDependency = true
			}
			if resolveErr == nil && resolved.Oid != types.T_any {
				typ = resolved
				boundKind, frozen = kind, isFrozen || b.builder.isPrepareStatement
				if kind.IsString() && (b.builder.bindingSetExpression || collation == types.CharsetBinary) {
					typ.Charset = collation
				} else if kind.IsString() {
					// Collated comparisons resolve the variable's derivation
					// where they consume it. Preserve ordinary string operators.
					typ.Charset = 0
				}
			}
		}
	}
	result := &Expr{
		Typ: makePlan2Type(&typ),
		Expr: &plan.Expr_V{
			V: &plan.VarRef{Name: astExpr.Name, System: astExpr.System, Global: astExpr.Global,
				ValueKind: uint32(boundKind), ValueKindBound: frozen},
		},
	}
	if !astExpr.System && typ.Oid.IsMySQLString() {
		// Coercibility belongs to the value and must survive materialization
		// into a column or a scalar subquery result.
		userVariableStringCollation(typ.Charset).apply(&result.Typ)
	}
	return result, nil
}

func (b *baseBinder) connectionStringCollation() uint8 {
	if b.builder == nil || b.builder.compCtx == nil {
		return 0
	}
	if !b.builder.connectionCollationResolved {
		if resolver, ok := b.builder.compCtx.(connectionCollationResolver); ok {
			identity, tracked, err := resolver.ResolveConnectionCollation()
			if !tracked || err != nil {
				b.builder.hasUntrackedSessionDependency = true
			}
			if err == nil {
				b.builder.connectionCollation = identity
			}
		} else {
			value, err := b.builder.compCtx.ResolveVariable("collation_connection", true, false)
			if name, ok := value.(string); err == nil && ok {
				b.builder.connectionCollation = types.TextCollationForName(name)
			}
			b.builder.hasUntrackedSessionDependency = true
		}
		b.builder.connectionCollationResolved = true
	}
	return b.builder.connectionCollation
}

func (b *baseBinder) bindSelectAlias(name string, idx, depth int32) (*plan.Expr, error) {
	project := b.ctx.projects[idx]
	if depth == 0 {
		// A UNION alias already names a column of the set operation.
		tag, pos := b.ctx.projectTag, idx
		if col := project.GetCol(); col != nil {
			tag, pos = col.RelPos, col.ColPos
		}
		ref := GetColExpr(project.Typ, tag, pos)
		ref.GetCol().Name = name
		return ref, nil
	}

	// Subqueries are flattened before the outer PROJECT exists. Correlate
	// the bound inputs, without resolving their names in the inner scope.
	if b.ctx.aliasFrequency[name] > 1 {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", name)
	}
	if pb, ok := b.impl.(*ProjectionBinder); ok && pb.havingBinder != nil && pb.havingBinder.insideAgg {
		return nil, moerr.NewNYI(b.GetContext(), "outer select alias in aggregate argument")
	}
	if containsTag(project, b.ctx.projectTag) || scalarResultMayChangeWhenRepeated(project) {
		return nil, moerr.NewNYI(b.GetContext(), "outer select alias that cannot be evaluated independently")
	}
	b.ctx.outerAliasRefs++
	expr, _ := correlateBoundExpr(project, depth)
	return expr, nil
}

const (
	TimeWindowStart = "_wstart"
	TimeWindowEnd   = "_wend"
)

func (b *baseBinder) baseBindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	ref, err := b.resolveColRef(astExpr, depth, isRoot, nil)
	if err != nil || depth != 0 || ref == nil || !types.T(ref.Typ.Id).IsDecimal() {
		return ref, err
	}

	// The parent resolves the name. Only the consuming binder knows if
	// this reference needs working precision or the visible SQL value.
	var binding *Binding
	var pos int32
	if col := ref.GetCol(); col != nil {
		binding, pos = b.ctx.bindingByTag[col.RelPos], col.ColPos
	} else if corr := ref.GetCorr(); corr != nil {
		for scope := b.ctx.parent; scope != nil; scope = scope.parent {
			if binding = scope.bindingByTag[corr.RelPos]; binding != nil {
				pos = corr.ColPos
				break
			}
		}
	}
	if binding == nil {
		return ref, nil
	}
	display, ok := binding.quotients.columns[pos]
	if !ok {
		return ref, nil
	}
	if corr, hidden := ref.GetCorr(), display.digits.GetCol(); corr != nil && hidden != nil {
		display.digits = &Expr{Typ: display.digits.Typ, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
			RelPos: corr.RelPos, ColPos: hidden.ColPos, Depth: corr.Depth,
		}}}
	}
	where, filter := b.impl.(*WhereBinder)
	return b.divisionReference(ref, display, !binding.quotients.filterOnly || filter && where.localTo(binding))
}

// A subquery in an aggregate argument runs before grouping. Its outer
// columns belong to the input, even when they are also GROUP BY keys.
func (b *baseBinder) resolveColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool, aggregateInput *BindContext) (expr *plan.Expr, err error) {
	if b.ctx == nil {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", astExpr.ColNameOrigin())
	}

	col := astExpr.ColName()
	table := astExpr.TblName()
	db := astExpr.DbName()
	name := semanticAstKey(astExpr)

	if b.ctx.timeTag > 0 && (col == TimeWindowStart || col == TimeWindowEnd) {
		colPos := int32(len(b.ctx.times))
		typ := plan.Type{Id: int32(types.T_timestamp)}
		if b.ctx.timeBoundaryType != nil {
			typ = timeWindowColumnType(*b.ctx.timeBoundaryType, col)
		}
		expr = &plan.Expr{
			Typ: typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: b.ctx.timeTag,
					ColPos: colPos,
					Name:   col,
				},
			},
		}
		b.ctx.timeByAst[name] = colPos
		b.ctx.times = append(b.ctx.times, expr)
		return
	}

	relPos := NotFound
	colPos := NotFound
	var typ *plan.Type
	localErrCtx := errutil.ContextWithNoReport(b.GetContext(), true)

	if len(table) == 0 {
		if binding, ok := b.ctx.bindingByCol[col]; ok {
			if binding != nil {
				relPos = binding.tag
				colPos = binding.colIdByName[col]
				typ = DeepCopyType(binding.types[colPos])
				table = binding.table
			} else {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", name)
			}
		} else if item := b.ctx.aliasMap[col]; item != nil && int(item.idx) < len(b.ctx.projects) {
			return b.bindSelectAlias(col, item.idx, depth)
		} else {
			err = moerr.NewBadFieldErrorf(localErrCtx, "invalid input: column %s does not exist", name)
		}
	} else {
		binding := b.resolveTableBinding(b.ctx, db, table)
		if binding != nil {
			colPos = binding.FindColumn(col)
			if colPos == AmbiguousName {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", name)
			}
			if colPos != NotFound {
				typ = DeepCopyType(binding.types[colPos])
				relPos = binding.tag
			} else {
				err = moerr.NewBadFieldErrorf(localErrCtx, "invalid input: column '%s' does not exist", name)
			}
		} else {
			err = moerr.NewBadFieldErrorf(localErrCtx, "invalid input: missing FROM-clause entry for table '%v'", table)
		}
	}

	if depth > 0 {
		if groupPos, ok := b.correlatedGroupByColPos(name, table, col); ok && (db == "" || colPos != NotFound) {
			if err != nil {
				errutil.ReportError(b.GetContext(), err)
				return nil, err
			}
			if aggregateInput == nil {
				return b.groupedColumnRef(groupPos, depth)
			}
			aggregateInput.aggregateInputRebound = true
		}
	}

	if colPos != NotFound {
		if b.builder != nil && b.builder.queryPublication != nil {
			if err = b.builder.queryPublication.recordColumn(relPos, colPos, b.builder.compCtx); err != nil {
				return nil, err
			}
			if typ != nil && b.builder.queryPublication.nullExtended[relPos] {
				typ.NotNullable = false
			}
		}
		rawSpecial := b.bindRawMySQLSpecialType
		binding := b.ctx.bindingByTag[relPos]
		if binding != nil && binding.indexBackfillRaw {
			rawSpecial = true
		}
		if aggregateInput == nil {
			b.boundCols = append(b.boundCols, boundColumn{
				name:      table + "." + col,
				relation:  relPos,
				columnPos: colPos,
			})
		}
		if !rawSpecial {
			ordinal, err := b.builder.projectedNonReversibleEnumOrdinal(binding, colPos)
			if err != nil {
				return nil, err
			}
			if ordinal != nil {
				relPos, colPos = ordinal.GetCol().RelPos, ordinal.GetCol().ColPos
				ordinal.Typ.NotNullable = typ.NotNullable
				typ = &ordinal.Typ
			}
		}
		if role := b.ctx.repeatedUpdateRole; role != nil && depth > 0 {
			relPos, colPos = role.capture(relPos, colPos, *typ)
		}

		expr = &plan.Expr{Typ: *typ}
		if binding != nil && binding.indexBackfillRaw && binding.isUnicodeCIColumn(colPos) {
			// Unicode indexes supply their own weight expression. Raw
			// Unicode parts use bytes. Other collations retain their
			// existing duplicate checks, including materialized expressions.
			expr.Typ.EnumEncoding = types.EnumCollationLegacy
		}

		if depth == 0 {
			expr.Expr = &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: relPos,
					ColPos: colPos,
					Name:   col,
				},
			}
		} else {
			expr.Expr = &plan.Expr_Corr{
				Corr: &plan.CorrColRef{
					RelPos: relPos,
					ColPos: colPos,
					Depth:  depth,
				},
			}
		}
		b.ctx.applyExplicitTextCollation(expr, astExpr.ExplicitCollation)
		// Preserve the column's correlation depth inside its display wrapper.
		// Numeric contexts use the raw storage value instead.
		if !rawSpecial && isEnumOrSetPlanType(typ) {
			expr, err = makeEnumOrSetDisplayValue(b.GetContext(), expr)
			if err == nil {
				b.builder.rememberEnumDomainWidth(typ, expr)
			}
		}
		if err != nil {
			errutil.ReportError(b.GetContext(), err)
		}
		return
	}

	parent := b.ctx.parent
	for parent != nil && parent.binder == nil {
		parent = parent.parent
	}

	if parent == nil {
		if err != nil {
			errutil.ReportError(b.GetContext(), err)
		}
		return
	}

	expr, err = parent.binder.BindColRef(astExpr, depth+1, isRoot)

	if err == nil {
		b.ctx.isCorrelated = true
	}

	return
}

func (b *baseBinder) correlatedGroupByColPos(astName, table, col string) (int32, bool) {
	if len(b.ctx.groupByAst) == 0 {
		return 0, false
	}
	if pos, ok := b.ctx.groupByAst[astName]; ok && int(pos) < len(b.ctx.groups) {
		return pos, true
	}
	if table != "" {
		if pos, ok := b.ctx.groupByAst[table+"."+col]; ok && int(pos) < len(b.ctx.groups) {
			return pos, true
		}
	}
	return 0, false
}

func (b *baseBinder) corrColRefTargetsGroup(corr *plan.CorrColRef) bool {
	if corr == nil {
		return false
	}
	ctx := b.ctx
	for depth := int32(0); depth < corr.Depth && ctx != nil; depth++ {
		ctx = ctx.parent
	}
	return ctx != nil && ctx.groupTag > 0 && corr.RelPos == ctx.groupTag
}

func (b *baseBinder) corrColRefTargetsCurrentGroup(corr *plan.CorrColRef) bool {
	return corr != nil && b.ctx != nil && b.ctx.groupTag > 0 && corr.RelPos == b.ctx.groupTag
}

func (b *baseBinder) baseBindSubquery(astExpr *tree.Subquery, isRoot bool) (*Expr, error) {
	if b.ctx == nil {
		return nil, moerr.NewInvalidInput(b.GetContext(), "field reference doesn't support SUBQUERY")
	}
	subCtx := NewBindContext(b.builder, b.ctx)
	subCtx.existenceOnly = astExpr.Exists
	// Scalar and quantified comparisons must bind both operands at the
	// same precision. EXISTS does not consume any projected value.
	subCtx.division.working = b.division.working && !astExpr.Exists
	subCtx.memberConsumer = scalarMember
	if b.quantifiedRight == astExpr {
		subCtx.memberConsumer = quantifiedMember
	}
	zeroScalarSourceSafe := !astExpr.Exists && zeroLimitScalarSourceSafe(astExpr.Select, subCtx)
	udfResolutionCount := uint64(0)
	udfExpansionDepth := uint32(0)
	if b.builder != nil {
		udfResolutionCount = b.builder.udfResolutionCount
		udfExpansionDepth = b.builder.udfExpansionDepth
	}
	if b.numericSubqueryTarget != nil && !astExpr.Exists {
		subCtx.numericProjectionTypes = []Type{*b.numericSubqueryTarget}
	}

	// A subquery is a nested SELECT and must not inherit the outer FOR UPDATE
	// state. MySQL only locks rows in the outer query; rows reached through
	// EXISTS/IN/scalar subqueries are not locked unless the subquery itself
	// also specifies FOR UPDATE.
	savedIsForUpdate := b.builder.isForUpdate
	b.builder.isForUpdate = false
	previous := b.ctx.bindingSubquery
	b.ctx.bindingSubquery = subCtx
	defer func() {
		b.ctx.bindingSubquery = previous
		b.builder.isForUpdate = savedIsForUpdate
	}()

	var nodeID int32
	var err error
	zeroScalarGeneration := b.builder.zeroScalarRewriteGeneration
	zeroScalarRetention := b.builder.zeroScalarRetentionGeneration
	aliasRefs := b.ctx.outerAliasRefs
	switch subquery := astExpr.Select.(type) {
	case *tree.ParenSelect:
		nodeID, err = b.builder.bindSelect(subquery.Select, subCtx, false)
		if err != nil {
			return nil, err
		}
	case *tree.Select:
		nodeID, err = b.builder.bindSelect(subquery, subCtx, false)
		if err != nil {
			return nil, err
		}

	default:
		return nil, moerr.NewNYIf(b.GetContext(), "unsupported select statement: %s", tree.String(astExpr, dialect.MYSQL))
	}
	// Even a constant alias can be the only reference to the outer query.
	// Check its input before decorrelation loses that dependency.
	if aliasRefs != b.ctx.outerAliasRefs && !b.builder.scalarProjectionInputSafe(nodeID, subCtx.projectTag, false) {
		return nil, moerr.NewNYI(b.GetContext(), "unsafe subquery input for outer select alias")
	}
	if b.builder.zeroScalarRewriteGeneration != zeroScalarGeneration ||
		b.builder.zeroScalarRetentionGeneration != zeroScalarRetention {
		if err := b.builder.retainZeroScalarAuthorizationSources(nodeID, zeroLimitScalarHasControlFunction(astExpr.Select)); err != nil {
			return nil, err
		}
	}
	subCtx.zeroScalarRootNodeID = nodeID

	if b.builder != nil {
		subCtx.zeroScalarRootSourceSafe = zeroScalarSourceSafe && udfExpansionDepth == 0 &&
			b.builder.udfExpansionDepth == 0 && b.builder.udfResolutionCount == udfResolutionCount
		if subCtx.zeroScalarRootSourceSafe {
			// SQL UDFs can reuse bound arguments after the original binding.
			b.builder.hasZeroScalarSourceCandidate = true
		}
	}

	rowSize := int32(len(subCtx.results))

	returnExpr := &plan.Expr{
		Typ: plan.Type{
			Id: int32(types.T_tuple),
		},
		Expr: &plan.Expr_Sub{
			Sub: &plan.SubqueryRef{
				NodeId:  nodeID,
				RowSize: rowSize,
			},
		},
	}

	if astExpr.Exists {
		returnExpr.Typ = plan.Type{
			Id:          int32(types.T_bool),
			NotNullable: true,
		}
		returnExpr.GetSub().Typ = plan.SubqueryRef_EXISTS
	} else if rowSize == 1 {
		returnExpr.Typ = subCtx.results[0].Typ
		if subCtx.memberConsumer == scalarMember && supportsColumnCharset(&returnExpr.Typ) {
			// A singleton set can reuse a branch and its original bindings.
			owner := b.builder.ctxByNode[nodeID]
			if owner != nil && len(owner.projects) > 0 {
				b.ctx.inheritTextCollation(returnExpr, owner.projects[0], owner)
			}
		}
		if display, ok := subCtx.quotients.columns[0]; ok && subCtx.division.working {
			// A selector can depend on the outer row. Local inputs already
			// travel in this scalar's projection, never a second subquery.
			if display.digits != nil && hasCorrCol(display.digits) {
				display.digits, _ = decreaseDepth(DeepCopyExpr(display.digits))
			}
			b.division.remember(returnExpr, display)
		}
	}

	return returnExpr, nil
}

func (b *baseBinder) bindCaseExpr(astExpr *tree.CaseExpr, depth int32, isRoot bool) (*Expr, error) {
	args := make([]tree.Expr, 0, len(astExpr.Whens)+1)
	caseExist := astExpr.Expr != nil

	for _, whenExpr := range astExpr.Whens {
		if caseExist {
			newCandExpr := tree.NewComparisonExpr(tree.EQUAL, astExpr.Expr, whenExpr.Cond)
			args = append(args, newCandExpr)
		} else {
			args = append(args, whenExpr.Cond)
		}
		args = append(args, whenExpr.Val)
	}

	if astExpr.Else != nil {
		args = append(args, astExpr.Else)
	} else {
		args = append(args, tree.NewNumVal("", "", false, tree.P_null))
	}

	return b.bindFuncExprImplByAstExpr("case", args, depth)
}

// Recognize the parser's ->> expansion before NOT BETWEEN can split
// numeric ENUM/SET comparisons. Do not look through casts or other calls.
func isUnquotedJSONExtractAST(expr tree.Expr) bool {
	unquote, ok := unwrapParenExpr(expr).(*tree.FuncExpr)
	if !ok || numericAstFunctionName(unquote) != "json_unquote" || len(unquote.Exprs) != 1 {
		return false
	}
	extract, ok := unwrapParenExpr(unquote.Exprs[0]).(*tree.FuncExpr)
	return ok && numericAstFunctionName(extract) == "json_extract"
}

func (b *baseBinder) bindRangeCond(astExpr *tree.RangeCond, depth int32, isRoot bool) (*Expr, error) {
	bind := func() (*Expr, error) {
		if astExpr.Not {
			_, tuple := unwrapParenExpr(astExpr.Left).(*tree.Tuple)
			if !tuple &&
				!b.mysqlSpecialTypeNumericComparison(astExpr.Left, astExpr.From) &&
				!b.mysqlSpecialTypeNumericComparison(astExpr.Left, astExpr.To) {
				return b.bindScalarNotBetween(astExpr, depth)
			}
			// Resolve a numeric ENUM/SET range with ->> before splitting
			// can coerce just one pair to REAL.
			operands := []tree.Expr{astExpr.Left, astExpr.From, astExpr.To}
			if !tuple && slices.ContainsFunc(operands, isUnquotedJSONExtractAST) &&
				b.GetContext().Value(legacyJSONTextComparisonKey{}) == nil {
				rng, err := b.bindFuncExprImplByAstExpr("between", operands, depth)
				if err != nil {
					return nil, err
				}
				return BindFuncExprImplByPlanExpr(b.GetContext(), "not", []*Expr{rng})
			}
			// rewrite 'col not between 1, 20' to 'col < 1 or col > 20'
			newLeftExpr := tree.NewComparisonExpr(tree.LESS_THAN, astExpr.Left, astExpr.From)
			newRightExpr := tree.NewComparisonExpr(tree.GREAT_THAN, astExpr.Left, astExpr.To)
			left, err := b.bindComparisonExprWithRepeatedOperands(newLeftExpr, depth, isRoot, true, false)
			if err != nil {
				return nil, err
			}
			right, err := b.bindComparisonExprWithRepeatedOperands(newRightExpr, depth, isRoot, true, false)
			if err != nil {
				return nil, err
			}
			return BindFuncExprImplByPlanExpr(b.GetContext(), "or", []*plan.Expr{left, right})
		} else {
			if _, ok := astExpr.Left.(*tree.Tuple); ok {
				newLeftExpr := tree.NewComparisonExpr(tree.GREAT_THAN_EQUAL, astExpr.Left, astExpr.From)
				newRightExpr := tree.NewComparisonExpr(tree.LESS_THAN_EQUAL, astExpr.Left, astExpr.To)
				left, err := b.bindComparisonExprWithRepeatedOperands(newLeftExpr, depth, isRoot, true, false)
				if err != nil {
					return nil, err
				}
				right, err := b.bindComparisonExprWithRepeatedOperands(newRightExpr, depth, isRoot, true, false)
				if err != nil {
					return nil, err
				}
				return BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{left, right})
			}

			return b.bindFuncExprImplByAstExpr("between", []tree.Expr{astExpr.Left, astExpr.From, astExpr.To}, depth)
		}
	}
	if b.mysqlSpecialTypeInAst(astExpr.Left) &&
		b.mysqlSpecialTypeNumericContext(astExpr.From) &&
		b.mysqlSpecialTypeNumericContext(astExpr.To) {
		return b.bindWithRawMySQLSpecialTypes(bind)
	}
	return bind()
}

func (b *baseBinder) bindScalarNotBetween(r *tree.RangeCond, depth int32) (*Expr, error) {
	// Bind once: a function such as LOWER can inherit explicit coercibility.
	// Probing and rebinding would register parameters and subqueries twice.
	operands := []tree.Expr{r.Left, r.From, r.To}
	args := make([]*Expr, len(operands))
	for i, operand := range operands {
		arg, err := b.impl.BindExpr(operand, depth, false)
		if err != nil {
			return nil, err
		}
		args[i] = arg
	}
	// Retain the ordinary split binding for plain text, including saved
	// ->> declarations. Only mixed numeric ranges require the REAL domain.
	if useCollatedRange(args, b.ctx) || jsonTextNumericOperand(b.GetContext(), args) >= 0 {
		rng, err := b.bindFuncWithArgs("between", operands, depth, false, false, args)
		if err != nil {
			return nil, err
		}
		return BindFuncExprImplByPlanExpr(b.GetContext(), "not", []*Expr{rng})
	}
	if b.builder != nil && b.builder.expressionHasVaryingScalarSubquery(args[0]) {
		return nil, moerr.NewNYI(b.GetContext(), "repeated correlated scalar operand may vary")
	}
	// Preserve the ordinary OR plan and independently coerce its two sides.
	// Split comparisons need distinct subquery IDs. Selective CASE arms
	// cannot reuse a scalar result even when both bounds are constants.
	first := args[0]
	if hasSubquery(first) {
		second, err := b.impl.BindExpr(r.Left, depth, false)
		if err != nil {
			return nil, err
		}
		args[0] = second
	} else {
		first = DeepCopyExpr(first)
	}
	left, err := b.bindFuncWithArgs("<", operands[:2], depth, false, false, []*Expr{first, args[1]})
	if err != nil {
		return nil, err
	}
	right, err := b.bindFuncWithArgs(">", []tree.Expr{r.Left, r.To}, depth, false, false, []*Expr{args[0], args[2]})
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(b.GetContext(), "or", []*Expr{left, right})
}

func (b *baseBinder) bindUnaryExpr(astExpr *tree.UnaryExpr, depth int32, isRoot bool) (*Expr, error) {
	if (astExpr.Op == tree.UNARY_PLUS || astExpr.Op == tree.UNARY_MINUS || astExpr.Op == tree.UNARY_TILDE) &&
		b.mysqlSpecialTypeInAst(astExpr.Expr) {
		return b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
			return b.bindUnaryExprWithCurrentContext(astExpr, depth)
		})
	}
	if (astExpr.Op == tree.UNARY_MINUS || astExpr.Op == tree.UNARY_PLUS) && b.numericParamType == nil {
		return b.bindNumericExprWithDefaultContext(astExpr, depth, b.defaultNumericOuterType())
	}
	return b.bindUnaryExprWithCurrentContext(astExpr, depth)
}

func (b *baseBinder) bindUnaryExprWithCurrentContext(astExpr *tree.UnaryExpr, depth int32) (*Expr, error) {
	switch astExpr.Op {
	case tree.UNARY_MINUS:
		return b.bindFuncExprImplByAstExpr("unary_minus", []tree.Expr{astExpr.Expr}, depth)
	case tree.UNARY_PLUS:
		return b.bindFuncExprImplByAstExpr("unary_plus", []tree.Expr{astExpr.Expr}, depth)
	case tree.UNARY_TILDE:
		return b.bindFuncExprImplByAstExpr("unary_tilde", []tree.Expr{astExpr.Expr}, depth)
	case tree.UNARY_MARK:
		return b.bindFuncExprImplByAstExpr("unary_mark", []tree.Expr{astExpr.Expr}, depth)
	}
	return nil, moerr.NewNYIf(b.GetContext(), "'%v'", astExpr)
}

func (b *baseBinder) bindBinaryExpr(astExpr *tree.BinaryExpr, depth int32, isRoot bool) (*Expr, error) {
	if (isNumericBinaryOp(astExpr.Op) || isBitwiseBinaryOp(astExpr.Op)) &&
		(b.mysqlSpecialTypeInAst(astExpr.Left) || b.mysqlSpecialTypeInAst(astExpr.Right)) {
		return b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
			if isNumericBinaryOp(astExpr.Op) && b.numericParamType == nil {
				return b.bindNumericExprWithDefaultContext(astExpr, depth, b.defaultNumericOuterType())
			}
			return b.bindBinaryExprWithCurrentContext(astExpr, depth)
		})
	}
	if isNumericBinaryOp(astExpr.Op) && b.numericParamType == nil {
		return b.bindNumericExprWithDefaultContext(astExpr, depth, b.defaultNumericOuterType())
	}
	return b.bindBinaryExprWithCurrentContext(astExpr, depth)
}

func isBitwiseBinaryOp(op tree.BinaryOp) bool {
	switch op {
	case tree.BIT_XOR, tree.BIT_OR, tree.BIT_AND, tree.LEFT_SHIFT, tree.RIGHT_SHIFT:
		return true
	default:
		return false
	}
}

// Emulated prepared statements send quoted parameters as SQL literals.
// Only consume complete decimal strings here. Prefix conversions need warning
// handling and nonliteral VARCHAR operands retain their existing overload.
func quotedDecimalOperand(expr tree.Expr) (*Expr, bool) {
	n, ok := expr.(*tree.NumVal)
	if !ok || n.ValType != tree.P_char {
		return nil, false
	}
	value := strings.TrimSpace(n.String())
	for _, c := range value {
		if (c < '0' || c > '9') && c != '+' && c != '-' && c != '.' && c != 'e' && c != 'E' {
			return nil, false
		}
	}
	f, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return nil, false
	}
	return makePlan2Float64ConstExprWithType(f), true
}

// Move transparent signs onto a literal numerator without mutating the AST.
// Zero divisors and non-literals retain the normal unary binding path.
func decimalLiteralDivision(expr tree.Expr) *tree.BinaryExpr {
	var minus *tree.UnaryExpr
	for {
		expr = unwrapParenExpr(expr)
		u, ok := expr.(*tree.UnaryExpr)
		if !ok {
			break
		}
		switch u.Op {
		case tree.UNARY_MINUS:
			if minus == nil {
				minus = u
			} else {
				minus = nil
			}
		case tree.UNARY_PLUS:
		default:
			return nil
		}
		expr = u.Expr
	}
	div, ok := expr.(*tree.BinaryExpr)
	if !ok || div.Op != tree.DIV {
		return nil
	}
	_, _, left := integerLiteralMagnitude(div.Left)
	d, _, right := integerLiteralMagnitude(div.Right)
	if !left || !right || d.B0_63 == 0 {
		return nil
	}
	if minus == nil {
		return div
	}
	copyDiv, sign := *div, *minus
	sign.Expr = div.Left
	copyDiv.Left = &sign
	return &copyDiv
}

func (b *baseBinder) divisionIncrement() int32 {
	b.builder.hasUntrackedSessionDependency = true
	if v, err := b.builder.compCtx.ResolveVariable("div_precision_increment", true, false); err == nil {
		if n, ok := v.(int64); ok && n >= 0 && n <= 30 {
			return int32(n)
		}
	}
	return 4
}

func (b *baseBinder) bindDivision(astExpr *tree.BinaryExpr, depth int32, castType *Type) (*Expr, error) {
	// Exact integer literals have zero input scale. Preserve DECIMAL metadata
	// in the text and prepared statement protocols.
	dividend, dividendNegative, lok := integerLiteralMagnitude(astExpr.Left)
	divisor, divisorNegative, rok := integerLiteralMagnitude(astExpr.Right)
	// Leave zero divisors to normal binding so skipped branches retain their original coercion rules.
	if lok && rok && divisor.B0_63 != 0 && b.builder != nil && b.builder.compCtx != nil {
		scale := b.divisionIncrement()
		// MySQL retains complete nine-digit fractional groups until an
		// explicit DECIMAL cast. Round once at the requested scale, or
		// truncate at the last available group and let CAST pad zeros.
		displayScale := scale
		available := function.DecimalDivisionScale(0, 0, scale)
		if castType != nil {
			scale = min(castType.Scale, available)
		} else if b.division.working {
			scale = available
		}
		// A scaled uint64 may need up to 56 digits including guard digits.
		scaled, err := dividend.Scale(scale)
		if err != nil {
			return nil, err
		}
		// MySQL computes fractional digits in groups of nine. At a
		// group boundary no guard digit remains for display rounding.
		var wide types.Decimal256
		if scale == available {
			wide, err = scaled.Div256Trunc(divisor)
		} else {
			wide, err = scaled.Div256(divisor)
		}
		if err != nil {
			return nil, err
		}
		if dividendNegative != divisorNegative {
			wide = wide.Minus()
		}
		// An arithmetic operand must retain the integer range of the
		// original uint64, even if this particular quotient is small.
		// At scale 36, for example, two 90s fit separately but not as a sum.
		// Standalone values and explicit casts only need their own digits.
		working := b.division.working && castType == nil
		quotientType := func(s int32) Type {
			if 20+s > 38 && (working || !decimalCoefficientFitsColumn(wide, scale, 38, s)) {
				return Type{Id: int32(types.T_decimal256), Width: 20 + s, Scale: s}
			}
			return Type{Id: int32(types.T_decimal128), Width: min(38, 20+s), Scale: s}
		}
		resultType := quotientType(scale)
		var result *Expr
		if resultType.Id == int32(types.T_decimal256) {
			// The plan literal format has no Decimal256 arm.
			result, err = appendCastBeforeExpr(b.GetContext(), makePlan2StringConstExprWithType(wide.Format(scale)), resultType)
			if err != nil {
				return nil, err
			}
		} else {
			quotient := types.Decimal128{B0_63: wide.B0_63, B64_127: wide.B64_127}
			result = MakePlan2Decimal128ExprWithType(quotient, &resultType)
		}
		if working {
			b.division.remember(result, divisionDisplay{typ: quotientType(displayScale)})
		}
		return result, nil
	}
	return b.bindFuncExprImplByAstExpr("/", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
}

func (b *baseBinder) bindBinaryExprWithCurrentContext(astExpr *tree.BinaryExpr, depth int32) (*Expr, error) {
	switch astExpr.Op {
	case tree.PLUS:
		if left, ok := quotedDecimalOperand(astExpr.Left); ok {
			if right, ok := quotedDecimalOperand(astExpr.Right); ok && b.builder != nil && b.builder.queryPublication == nil {
				proc := b.builder.compCtx.GetProcess()
				if proc != nil && proc.Base != nil && !proc.GetSessionInfo().MatrixOneNativeMode {
					return b.bindFunction("+", []*Expr{left, right})
				}
			}
		}
		return b.bindFuncExprImplByAstExpr("+", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.MINUS:
		return b.bindFuncExprImplByAstExpr("-", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.MULTI:
		return b.bindFuncExprImplByAstExpr("*", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.MOD:
		return b.bindFuncExprImplByAstExpr("%", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.DIV:
		return b.bindDivision(astExpr, depth, nil)
	case tree.INTEGER_DIV:
		return b.bindFuncExprImplByAstExpr("div", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.BIT_XOR:
		return b.bindFuncExprImplByAstExpr("^", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.BIT_OR:
		return b.bindFuncExprImplByAstExpr("|", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.BIT_AND:
		return b.bindFuncExprImplByAstExpr("&", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.LEFT_SHIFT:
		return b.bindFuncExprImplByAstExpr("<<", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.RIGHT_SHIFT:
		return b.bindFuncExprImplByAstExpr(">>", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	}
	return nil, moerr.NewNYIf(b.GetContext(), "'%v' operator", astExpr.Op.ToString())
}

// Only signs and parentheses preserve an integer literal. Keep the magnitude
// unsigned so negating MinInt64 or a large unsigned literal cannot overflow.
func integerLiteralMagnitude(expr tree.Expr) (magnitude types.Decimal256, negative, ok bool) {
	for {
		switch n := expr.(type) {
		case *tree.ParenExpr:
			expr = n.Expr
		case *tree.UnaryExpr:
			switch n.Op {
			case tree.UNARY_MINUS:
				negative = !negative
			case tree.UNARY_PLUS:
			default:
				return types.Decimal256{}, false, false
			}
			expr = n.Expr
		case *tree.NumVal:
			if n.Kind() != tree.Int {
				return types.Decimal256{}, false, false
			}
			v, _ := n.Uint64()
			if n.ValType == tree.P_int64 && int64(v) < 0 {
				v = -v
				negative = !negative
			}
			return types.Decimal256{B0_63: v}, negative, true
		default:
			return types.Decimal256{}, false, false
		}
	}
}

func isNumericBinaryOp(op tree.BinaryOp) bool {
	switch op {
	case tree.PLUS, tree.MINUS, tree.MULTI, tree.MOD, tree.DIV, tree.INTEGER_DIV:
		return true
	default:
		return false
	}
}

func isNumericContextNode(astExpr tree.Expr) bool {
	switch expr := astExpr.(type) {
	case *tree.ParamExpr, *tree.NumVal, *tree.ParenExpr, *tree.CastExpr:
		return true
	case *tree.BinaryExpr:
		return isNumericBinaryOp(expr.Op)
	case *tree.UnaryExpr:
		return expr.Op == tree.UNARY_PLUS || expr.Op == tree.UNARY_MINUS
	case *tree.FuncExpr:
		return isNumericContextFunction(numericAstFunctionName(expr))
	case *tree.CaseExpr:
		return true
	default:
		return false
	}
}

func (b *baseBinder) isNumericContextNode(astExpr tree.Expr, depth int32) bool {
	if isNumericContextNode(astExpr) {
		return true
	}
	if paren, ok := astExpr.(*tree.ParenExpr); ok {
		return b.isNumericContextNode(paren.Expr, depth)
	}
	functionExpr, ok := astExpr.(*tree.FuncExpr)
	if !ok || b.numericParamType == nil || !b.numericFunctionTarget {
		return false
	}
	_, ok = b.resolveNumericFunctionContext(
		functionExpr, depth, b.numericAstColumnResolver(), b.numericParamType,
	)
	return ok
}

func (b *baseBinder) isGenericNumericFunctionRoot(astExpr tree.Expr, depth int32, target *Type) bool {
	if paren, ok := astExpr.(*tree.ParenExpr); ok {
		return b.isGenericNumericFunctionRoot(paren.Expr, depth, target)
	}
	functionExpr, ok := astExpr.(*tree.FuncExpr)
	if !ok {
		return false
	}
	_, ok = b.resolveNumericFunctionContext(functionExpr, depth, b.numericAstColumnResolver(), target)
	return ok
}

func isNumericArithmeticRoot(astExpr tree.Expr) bool {
	switch expr := astExpr.(type) {
	case *tree.ParenExpr:
		return isNumericArithmeticRoot(expr.Expr)
	case *tree.BinaryExpr:
		return isNumericBinaryOp(expr.Op)
	case *tree.UnaryExpr:
		return expr.Op == tree.UNARY_PLUS || expr.Op == tree.UNARY_MINUS
	case *tree.FuncExpr:
		return numericAstFunctionName(expr) == "mod" && len(expr.Exprs) == 2
	default:
		return false
	}
}

func (b *baseBinder) bindNumericExprWithContext(astExpr tree.Expr, depth int32, outer *Type) (*Expr, error) {
	// A numeric assignment, like an explicit cast, owns the final rounding.
	if outer != nil && !b.division.working && isNumericAssignmentTarget(*outer) {
		b.division.working = true
		defer func() { b.division = divisionContext{} }()
	}
	return b.bindNumericExprWithContextMode(astExpr, depth, outer, true)
}

func (b *baseBinder) bindNumericExprWithDefaultContext(
	astExpr tree.Expr,
	depth int32,
	outer *Type,
) (*Expr, error) {
	return b.bindNumericExprWithContextMode(astExpr, depth, outer, false)
}

func (b *baseBinder) bindNumericExprWithContextMode(
	astExpr tree.Expr,
	depth int32,
	outer *Type,
	functionTarget bool,
) (*Expr, error) {
	if b.numericParamType != nil {
		return b.impl.BindExpr(astExpr, depth, false)
	}
	if b.builder == nil || !b.builder.isPrepareStatement {
		return b.bindNumericExprWithoutNewContext(astExpr, depth)
	}

	scan, err := b.numericAstTypesWithHint(astExpr, depth, outer)
	if err != nil || !scan.hasParam || scan.incompatible {
		if err != nil {
			return nil, err
		}
		return b.bindNumericExprWithoutNewContext(astExpr, depth)
	}

	planType, ok := numericTypeFromAstScan(scan, outer)
	if !ok {
		return b.bindNumericExprWithoutNewContext(astExpr, depth)
	}
	b.numericParamType = &planType
	defer func() { b.numericParamType = nil }()
	previousFunctionTarget := b.numericFunctionTarget
	b.numericFunctionTarget = functionTarget
	defer func() { b.numericFunctionTarget = previousFunctionTarget }()
	previousSubqueryTarget := b.numericSubqueryTarget
	b.numericSubqueryTarget = &planType
	defer func() { b.numericSubqueryTarget = previousSubqueryTarget }()

	return b.bindNumericExprWithCurrentContext(astExpr, depth)
}

func (b *baseBinder) bindNumericExprWithoutNewContext(astExpr tree.Expr, depth int32) (*Expr, error) {
	return b.bindNumericExprWithCurrentContext(astExpr, depth)
}

func (b *baseBinder) bindNumericExprWithCurrentContext(astExpr tree.Expr, depth int32) (*Expr, error) {
	if binary, ok := astExpr.(*tree.BinaryExpr); ok {
		return b.bindBinaryExprWithCurrentContext(binary, depth)
	}
	if unary, ok := astExpr.(*tree.UnaryExpr); ok {
		return b.bindUnaryExprWithCurrentContext(unary, depth)
	}
	if function, ok := astExpr.(*tree.FuncExpr); ok && numericAstFunctionName(function) == "mod" {
		return b.bindFuncExprImplByAstExpr("mod", function.Exprs, depth)
	}
	return b.impl.BindExpr(astExpr, depth, false)
}

type numericAstTypeScan struct {
	strong       []Type
	weakDecimals []Type
	hasParam     bool
	hasUnknown   bool
	incompatible bool
}

func (s numericAstTypeScan) merge(other numericAstTypeScan) numericAstTypeScan {
	s.strong = append(s.strong, other.strong...)
	s.weakDecimals = append(s.weakDecimals, other.weakDecimals...)
	s.hasParam = s.hasParam || other.hasParam
	s.hasUnknown = s.hasUnknown || other.hasUnknown
	s.incompatible = s.incompatible || other.incompatible
	return s
}

func numericAstTypedOperand(typ Type) numericAstTypeScan {
	oid := types.T(typ.Id)
	if oid == types.T_any {
		return numericAstTypeScan{}
	}
	if !makeTypeByPlan2Type(typ).IsNumeric() {
		return numericAstTypeScan{incompatible: true}
	}
	return numericAstTypeScan{strong: []Type{typ}}
}

func shouldActivateWeakDecimal(strong []types.Type, outer *types.Type) bool {
	for _, typ := range strong {
		if typ.IsNumeric() {
			return true
		}
	}
	return outer != nil && (outer.Oid.IsInteger() || outer.Oid.IsDecimal() || outer.Oid == types.T_bit)
}

func (b *baseBinder) numericAstTypesWithHint(
	astExpr tree.Expr,
	depth int32,
	hint *Type,
) (numericAstTypeScan, error) {
	return b.numericAstTypesInternalWithHint(astExpr, depth, b.numericAstColumnResolver(), hint)
}

func (b *baseBinder) numericAstColumnResolver() numericAstColumnResolver {
	return func(name *tree.UnresolvedName) (numericAstTypeScan, bool) {
		typ, ok := b.numericColumnType(name)
		return numericAstTypedOperand(typ), ok
	}
}

type numericAstColumnResolver func(*tree.UnresolvedName) (numericAstTypeScan, bool)

func (b *baseBinder) numericAstTypesInternal(
	astExpr tree.Expr,
	depth int32,
	resolveColumn numericAstColumnResolver,
) (numericAstTypeScan, error) {
	return b.numericAstTypesInternalWithHint(astExpr, depth, resolveColumn, nil)
}

func (b *baseBinder) numericAstTypesInternalWithHint(
	astExpr tree.Expr,
	depth int32,
	resolveColumn numericAstColumnResolver,
	hint *Type,
) (numericAstTypeScan, error) {
	switch expr := astExpr.(type) {
	case *tree.ParamExpr:
		return numericAstTypeScan{hasParam: true}, nil
	case *tree.Subquery:
		if expr.Exists {
			return numericAstTypeScan{}, nil
		}
		scan, err := b.numericScalarSubqueryAstTypes(expr, depth)
		// Keep scalar subqueries as deferred parameter-bearing operands even
		// when their projection type cannot be determined statically. This
		// preserves assignment-target propagation for expressions whose
		// parameters are hidden behind unsupported projection shapes.
		scan.hasParam = true
		return scan, err
	case *tree.ParenExpr:
		return b.numericAstTypesInternalWithHint(expr.Expr, depth, resolveColumn, hint)
	case *tree.BinaryExpr:
		if !isNumericBinaryOp(expr.Op) {
			return numericAstTypeScan{}, nil
		}
		left, err := b.numericAstTypesInternalWithHint(expr.Left, depth, resolveColumn, hint)
		if err != nil {
			return numericAstTypeScan{}, err
		}
		right, err := b.numericAstTypesInternalWithHint(expr.Right, depth, resolveColumn, hint)
		if err != nil {
			return numericAstTypeScan{}, err
		}
		return left.merge(right), nil
	case *tree.UnaryExpr:
		if expr.Op == tree.UNARY_PLUS || expr.Op == tree.UNARY_MINUS {
			return b.numericAstTypesInternalWithHint(expr.Expr, depth, resolveColumn, hint)
		}
		return numericAstTypeScan{}, nil
	case *tree.CastExpr:
		typ, err := getTypeFromAst(b.GetContext(), expr.Type)
		if err != nil {
			return numericAstTypeScan{}, err
		}
		return numericAstTypedOperand(typ), nil
	case *tree.NumVal:
		bound, err := b.bindNumVal(expr, Type{})
		if err != nil {
			return numericAstTypeScan{}, err
		}
		if types.T(bound.Typ.Id).IsDecimal() {
			return numericAstTypeScan{weakDecimals: []Type{bound.Typ}}, nil
		}
		return numericAstTypedOperand(bound.Typ), nil
	case *tree.FuncExpr:
		name := numericAstFunctionName(expr)
		indexes, ok := numericFunctionResultArgs(name, len(expr.Exprs))
		if ok {
			var scan numericAstTypeScan
			for _, idx := range indexes {
				value, err := b.numericAstTypesInternalWithHint(expr.Exprs[idx], depth, resolveColumn, hint)
				if err != nil {
					return numericAstTypeScan{}, err
				}
				scan = scan.merge(value)
			}
			return scan, nil
		}
		typ, known, err := b.numericAstStaticType(expr, depth, resolveColumn)
		if err != nil || !known {
			if err != nil {
				return numericAstTypeScan{}, err
			}
			resolved, ok := b.resolveNumericFunctionContext(expr, depth, resolveColumn, hint)
			if ok {
				var scan numericAstTypeScan
				if numericFunctionReturnIsStrong(resolved, hint) {
					scan = numericAstTypedOperand(resolved.returnType)
				}
				for _, arg := range expr.Exprs {
					argScan, scanErr := b.numericAstTypesInternalWithHint(arg, depth, resolveColumn, hint)
					if scanErr != nil {
						return numericAstTypeScan{}, scanErr
					}
					scan.hasParam = scan.hasParam || argScan.hasParam
				}
				return scan, nil
			}
			var scan numericAstTypeScan
			for _, arg := range expr.Exprs {
				argScan, scanErr := b.numericAstTypesInternalWithHint(arg, depth, resolveColumn, hint)
				if scanErr != nil {
					return numericAstTypeScan{}, scanErr
				}
				scan.hasParam = scan.hasParam || argScan.hasParam
			}
			return scan, nil
		}
		if !makeTypeByPlan2Type(typ).IsNumeric() {
			return numericAstTypeScan{}, nil
		}
		return numericAstTypedOperand(typ), nil
	case *tree.CaseExpr:
		var scan numericAstTypeScan
		for _, when := range expr.Whens {
			if when == nil || when.Val == nil {
				continue
			}
			value, err := b.numericAstTypesInternalWithHint(when.Val, depth, resolveColumn, hint)
			if err != nil {
				return numericAstTypeScan{}, err
			}
			scan = scan.merge(value)
		}
		if expr.Else != nil {
			value, err := b.numericAstTypesInternalWithHint(expr.Else, depth, resolveColumn, hint)
			if err != nil {
				return numericAstTypeScan{}, err
			}
			scan = scan.merge(value)
		}
		return scan, nil
	case *tree.UnresolvedName:
		if resolveColumn != nil {
			if scan, ok := resolveColumn(expr); ok {
				return scan, nil
			}
		}
		return numericAstTypeScan{hasUnknown: true}, nil
	default:
		return numericAstTypeScan{}, nil
	}
}

func numericFunctionReturnIsStrong(resolved numericFunctionContext, hint *Type) bool {
	for _, dynamic := range resolved.dynamic {
		if !dynamic {
			return true
		}
	}
	if hint == nil {
		return false
	}
	returnOid := types.T(resolved.returnType.Id)
	hintOid := types.T(hint.Id)
	return (returnOid == types.T_float32 || returnOid == types.T_float64) &&
		hintOid != types.T_float32 && hintOid != types.T_float64
}

func (b *baseBinder) numericAstStaticType(
	astExpr tree.Expr,
	depth int32,
	resolveColumn numericAstColumnResolver,
) (Type, bool, error) {
	switch expr := astExpr.(type) {
	case *tree.ParenExpr:
		return b.numericAstStaticType(expr.Expr, depth, resolveColumn)
	case *tree.CastExpr:
		typ, err := getTypeFromAst(b.GetContext(), expr.Type)
		return typ, err == nil, err
	case *tree.NumVal:
		bound, err := b.bindNumVal(expr, Type{})
		if err != nil {
			return Type{}, false, err
		}
		return bound.Typ, true, nil
	case *tree.BinaryExpr:
		if !isNumericBinaryOp(expr.Op) {
			return Type{}, false, nil
		}
		scan, err := b.numericAstTypesInternal(expr, depth, resolveColumn)
		if err != nil || scan.incompatible || scan.hasUnknown ||
			(scan.hasParam && len(scan.strong) == 0) {
			return Type{}, false, err
		}
		typ, ok := numericTypeFromAstScan(scan, nil)
		return typ, ok, nil
	case *tree.UnaryExpr:
		if expr.Op != tree.UNARY_PLUS && expr.Op != tree.UNARY_MINUS {
			return Type{}, false, nil
		}
		scan, err := b.numericAstTypesInternal(expr, depth, resolveColumn)
		if err != nil || scan.incompatible || scan.hasUnknown ||
			(scan.hasParam && len(scan.strong) == 0) {
			return Type{}, false, err
		}
		typ, ok := numericTypeFromAstScan(scan, nil)
		return typ, ok, nil
	case *tree.UnresolvedName:
		if resolveColumn == nil {
			return Type{}, false, nil
		}
		scan, ok := resolveColumn(expr)
		if !ok || scan.incompatible || scan.hasParam || len(scan.strong) != 1 || len(scan.weakDecimals) != 0 {
			return Type{}, false, nil
		}
		return scan.strong[0], true, nil
	case *tree.Subquery:
		if expr.Exists {
			return Type{}, false, nil
		}
		scan, err := b.numericScalarSubqueryAstTypes(expr, depth)
		if err != nil || scan.incompatible || scan.hasParam || len(scan.strong) != 1 || len(scan.weakDecimals) != 0 {
			return Type{}, false, err
		}
		return scan.strong[0], true, nil
	case *tree.FuncExpr:
		name := numericAstFunctionName(expr)
		if name == "" {
			return Type{}, false, nil
		}
		argTypes := make([]types.Type, len(expr.Exprs))
		for i, arg := range expr.Exprs {
			typ, known, err := b.numericAstStaticType(arg, depth, resolveColumn)
			if err != nil || !known {
				return Type{}, false, err
			}
			argTypes[i] = makeTypeByPlan2Type(typ)
		}
		resolved, err := function.GetFunctionByName(b.GetContext(), name, argTypes)
		if err != nil {
			return Type{}, false, nil
		}
		ret := resolved.GetReturnType()
		return makePlan2Type(&ret), true, nil
	default:
		return Type{}, false, nil
	}
}

func numericTypeFromAstScan(scan numericAstTypeScan, outer *Type) (Type, bool) {
	typesKnown := make([]types.Type, 0, len(scan.strong)+len(scan.weakDecimals))
	for i := range scan.strong {
		typesKnown = append(typesKnown, makeTypeByPlan2Type(scan.strong[i]))
	}
	var outerType *types.Type
	if outer != nil {
		typ := makeTypeByPlan2Type(*outer)
		outerType = &typ
	}
	if len(scan.weakDecimals) > 0 && shouldActivateWeakDecimal(typesKnown, outerType) {
		for i := range scan.weakDecimals {
			typesKnown = append(typesKnown, makeTypeByPlan2Type(scan.weakDecimals[i]))
		}
	}
	resolved, ok := function.InferNumericParameterType(typesKnown, outerType)
	if !ok {
		return Type{}, false
	}
	return makePlan2Type(&resolved), true
}

func (b *baseBinder) numericScalarSubqueryAstTypes(
	subquery *tree.Subquery,
	depth int32,
) (numericAstTypeScan, error) {
	var owner *tree.Select
	switch selectStmt := subquery.Select.(type) {
	case *tree.Select:
		owner = selectStmt
	case *tree.ParenSelect:
		owner = selectStmt.Select
	default:
		return numericAstTypeScan{}, nil
	}
	return b.numericScalarSelectAstTypes(owner, owner.Select, depth, make(map[*tree.Select]bool), nil)
}

func (b *baseBinder) numericScalarSelectAstTypes(
	owner *tree.Select,
	stmt tree.SelectStatement,
	depth int32,
	visiting map[*tree.Select]bool,
	ctes map[string]*tree.CTE,
) (numericAstTypeScan, error) {
	_, scans, ok, err := b.numericScalarStatementOutputs(owner, stmt, depth, visiting, ctes)
	if err != nil {
		return numericAstTypeScan{}, err
	}
	if !ok || len(scans) != 1 {
		return numericAstTypeScan{}, nil
	}
	return scans[0], nil
}

type numericScalarSource struct {
	alias string
	name  string
	cols  []string
	types []numericAstTypeScan
	known bool
}

func numericScalarVisibleCtes(owner *tree.Select, inherited map[string]*tree.CTE) map[string]*tree.CTE {
	if owner == nil || owner.With == nil || len(owner.With.CTEs) == 0 {
		return inherited
	}
	visible := make(map[string]*tree.CTE, len(inherited)+len(owner.With.CTEs))
	for name, cte := range inherited {
		visible[name] = cte
	}
	for _, cte := range owner.With.CTEs {
		visible[sqlcompat.ToLower(string(cte.Name.Alias))] = cte
	}
	return visible
}

func numericScalarCteSource(cte *tree.CTE, existingCols tree.IdentifierList) (*tree.Select, tree.IdentifierList) {
	if len(existingCols) == 0 {
		existingCols = cte.Name.Cols
	}
	switch source := cte.Stmt.(type) {
	case *tree.Select:
		return source, existingCols
	case *tree.ParenSelect:
		return source.Select, existingCols
	default:
		return nil, existingCols
	}
}

func (b *baseBinder) numericScalarSources(
	owner *tree.Select,
	clause *tree.SelectClause,
	depth int32,
	visiting map[*tree.Select]bool,
	ctes map[string]*tree.CTE,
) ([]numericScalarSource, bool) {
	if clause.From == nil {
		return nil, true
	}
	if len(clause.From.Tables) != 1 {
		return nil, false
	}
	infos := collectNumericProjectionSources(clause.From.Tables[0], "", nil)
	sources := make([]numericScalarSource, len(infos))
	ctes = numericScalarVisibleCtes(owner, ctes)
	for i := range infos {
		sources[i].alias = sqlcompat.ToLower(infos[i].alias)
		sources[i].name = sqlcompat.ToLower(infos[i].sourceName)
		if infos[i].source == nil && infos[i].sourceSchema == "" {
			if cte := ctes[sqlcompat.ToLower(infos[i].sourceName)]; cte != nil {
				infos[i].source, infos[i].aliasCols = numericScalarCteSource(cte, infos[i].aliasCols)
			} else {
				infos[i].source, infos[i].aliasCols = numericProjectionCteSource(
					owner, b.ctx, infos[i].sourceName, infos[i].aliasCols,
				)
			}
		}
		if infos[i].source != nil {
			cols, scans, ok, err := b.numericScalarSelectOutputs(infos[i].source, depth, visiting, ctes)
			if err != nil {
				return nil, false
			}
			if !ok {
				continue
			}
			sources[i].cols = cols
			sources[i].types = scans
			sources[i].known = true
		} else if infos[i].sourceName != "" && b.builder != nil {
			cols := numericPhysicalTableVisibleCols(b.builder, infos[i])
			if cols == nil {
				continue
			}
			for _, col := range cols {
				sources[i].cols = append(sources[i].cols, sqlcompat.ToLower(col.Name))
				sources[i].types = append(sources[i].types, numericAstTypedOperand(col.Typ))
			}
			sources[i].known = true
		}
		if !sources[i].known || len(infos[i].aliasCols) == 0 {
			continue
		}
		if len(infos[i].aliasCols) != len(sources[i].cols) {
			sources[i].known = false
			continue
		}
		for pos := range infos[i].aliasCols {
			sources[i].cols[pos] = sqlcompat.ToLower(string(infos[i].aliasCols[pos]))
		}
	}
	return sources, true
}

func (b *baseBinder) numericScalarSelectOutputs(
	owner *tree.Select,
	depth int32,
	visiting map[*tree.Select]bool,
	ctes map[string]*tree.CTE,
) ([]string, []numericAstTypeScan, bool, error) {
	if visiting[owner] {
		return nil, nil, false, nil
	}
	visiting[owner] = true
	defer delete(visiting, owner)
	return b.numericScalarStatementOutputs(owner, owner.Select, depth, visiting, ctes)
}

func (b *baseBinder) numericScalarStatementOutputs(
	owner *tree.Select,
	stmt tree.SelectStatement,
	depth int32,
	visiting map[*tree.Select]bool,
	ctes map[string]*tree.CTE,
) ([]string, []numericAstTypeScan, bool, error) {
	switch selectStmt := stmt.(type) {
	case *tree.SelectClause:
		sources, sourcesKnown := b.numericScalarSources(owner, selectStmt, depth, visiting, ctes)
		if !sourcesKnown {
			sources = nil
		}
		cols := make([]string, 0, len(selectStmt.Exprs))
		scans := make([]numericAstTypeScan, 0, len(selectStmt.Exprs))
		for _, selectExpr := range selectStmt.Exprs {
			switch expr := selectExpr.Expr.(type) {
			case tree.UnqualifiedStar:
				if !sourcesKnown {
					return nil, nil, false, nil
				}
				starCols, starScans, ok := numericScalarUnqualifiedStarOutputs(selectStmt, sources)
				if !ok {
					return nil, nil, false, nil
				}
				cols = append(cols, starCols...)
				scans = append(scans, starScans...)
				continue
			case *tree.UnresolvedName:
				if expr.Star {
					if !sourcesKnown {
						return nil, nil, false, nil
					}
					starCols, starScans, ok := numericScalarQualifiedStarOutputs(sources, expr.ColName())
					if !ok {
						return nil, nil, false, nil
					}
					cols = append(cols, starCols...)
					scans = append(scans, starScans...)
					continue
				}
			}
			_, heading := scalarSelectExpr(selectExpr)
			scan, err := b.numericAstTypesInternal(
				selectExpr.Expr,
				depth,
				func(name *tree.UnresolvedName) (numericAstTypeScan, bool) {
					return resolveNumericScalarColumn(sources, name)
				},
			)
			if err != nil {
				return nil, nil, false, err
			}
			cols = append(cols, sqlcompat.ToLower(heading))
			scans = append(scans, scan)
		}
		return cols, scans, true, nil
	case *tree.ValuesClause:
		if len(selectStmt.Rows) == 0 {
			return nil, nil, false, nil
		}
		width := len(selectStmt.Rows[0])
		cols := make([]string, width)
		scans := make([]numericAstTypeScan, width)
		for i := range cols {
			cols[i] = fmt.Sprintf("column_%d", i)
		}
		for _, row := range selectStmt.Rows {
			if len(row) != width {
				return nil, nil, false, nil
			}
			for i, cell := range row {
				scan, err := b.numericAstTypesInternal(cell, depth, nil)
				if err != nil {
					return nil, nil, false, err
				}
				scans[i] = scans[i].merge(scan)
			}
		}
		return cols, scans, true, nil
	case *tree.UnionClause:
		leftCols, left, leftOK, err := b.numericScalarStatementOutputs(owner, selectStmt.Left, depth, visiting, ctes)
		if err != nil || !leftOK {
			return nil, nil, false, err
		}
		_, right, rightOK, err := b.numericScalarStatementOutputs(owner, selectStmt.Right, depth, visiting, ctes)
		if err != nil || !rightOK || len(left) != len(right) {
			return nil, nil, false, err
		}
		for i := range left {
			left[i] = left[i].merge(right[i])
		}
		return leftCols, left, true, nil
	case *tree.ParenSelect:
		return b.numericScalarStatementOutputs(selectStmt.Select, selectStmt.Select.Select, depth, visiting, ctes)
	default:
		return nil, nil, false, nil
	}
}

func numericScalarProjectionSources(sources []numericScalarSource) []numericProjectionSourceInfo {
	projectionSources := make([]numericProjectionSourceInfo, len(sources))
	for i := range sources {
		projectionSources[i] = numericProjectionSourceInfo{
			sourceName:  sources[i].name,
			alias:       sources[i].alias,
			outputNames: sources[i].cols,
			outputKnown: sources[i].known,
		}
	}
	return projectionSources
}

func numericScalarUnqualifiedStarOutputs(
	clause *tree.SelectClause,
	sources []numericScalarSource,
) ([]string, []numericAstTypeScan, bool) {
	if clause.From == nil || len(clause.From.Tables) != 1 {
		return nil, nil, false
	}
	projectionSources := numericScalarProjectionSources(sources)
	cursor := 0
	outputs, ok := numericProjectionStarOutputs(clause.From.Tables[0], projectionSources, &cursor)
	if !ok || cursor != len(sources) {
		return nil, nil, false
	}
	return numericScalarScansFromStarOutputs(outputs, sources)
}

func numericScalarQualifiedStarOutputs(
	sources []numericScalarSource,
	qualifier string,
) ([]string, []numericAstTypeScan, bool) {
	source := uniqueNumericStarSource(numericScalarProjectionSources(sources), qualifier)
	if source < 0 || source >= len(sources) || len(sources[source].cols) != len(sources[source].types) {
		return nil, nil, false
	}
	return append([]string(nil), sources[source].cols...),
		append([]numericAstTypeScan(nil), sources[source].types...), true
}

func numericScalarScansFromStarOutputs(
	outputs []numericProjectionStarOutput,
	sources []numericScalarSource,
) ([]string, []numericAstTypeScan, bool) {
	cols := make([]string, len(outputs))
	scans := make([]numericAstTypeScan, len(outputs))
	for i, output := range outputs {
		if len(output.refs) == 0 {
			return nil, nil, false
		}
		cols[i] = output.name
		for _, ref := range output.refs {
			if ref.source < 0 || ref.source >= len(sources) ||
				ref.pos < 0 || ref.pos >= len(sources[ref.source].types) {
				return nil, nil, false
			}
			scans[i] = scans[i].merge(sources[ref.source].types[ref.pos])
		}
	}
	return cols, scans, true
}

func resolveNumericScalarColumn(
	sources []numericScalarSource,
	name *tree.UnresolvedName,
) (numericAstTypeScan, bool) {
	column := sqlcompat.ToLower(name.ColName())
	table := sqlcompat.ToLower(name.TblName())
	found := false
	var result numericAstTypeScan
	for _, source := range sources {
		if table != "" && table != source.alias && table != source.name {
			continue
		}
		if !source.known {
			return numericAstTypeScan{}, false
		}
		for pos, candidate := range source.cols {
			if candidate != column {
				continue
			}
			if found || pos >= len(source.types) {
				return numericAstTypeScan{}, false
			}
			result = source.types[pos]
			found = true
		}
	}
	return result, found
}

func numericAstFunctionName(astExpr *tree.FuncExpr) string {
	funcRef, ok := astExpr.Func.FunctionReference.(*tree.UnresolvedName)
	if !ok {
		return ""
	}
	return strings.ToLower(funcRef.ColName())
}

type numericFunctionContext struct {
	returnType Type
	argTypes   []Type
	dynamic    []bool
}

func (b *baseBinder) resolveNumericFunctionContext(
	expr *tree.FuncExpr,
	depth int32,
	resolveColumn numericAstColumnResolver,
	hint *Type,
) (numericFunctionContext, bool) {
	return b.resolveNumericFunctionArgs(
		numericAstFunctionName(expr), expr.Exprs, depth, resolveColumn, hint,
	)
}

func (b *baseBinder) resolveNumericFunctionArgs(
	name string,
	args []tree.Expr,
	depth int32,
	resolveColumn numericAstColumnResolver,
	hint *Type,
) (numericFunctionContext, bool) {
	name = strings.ToLower(name)
	if !supportsGenericNumericFunctionContext(name) || hint == nil || function.GetFunctionIsAggregateByName(name) ||
		function.GetFunctionIsWinFunByName(name) {
		return numericFunctionContext{}, false
	}

	argTypes := make([]types.Type, len(args))
	dynamic := make([]bool, len(args))
	for i, arg := range args {
		typ, known, err := b.numericAstStaticType(arg, depth, resolveColumn)
		if err != nil {
			return numericFunctionContext{}, false
		}
		if known {
			argTypes[i] = makeTypeByPlan2Type(typ)
			continue
		}
		argTypes[i] = makeTypeByPlan2Type(*hint)
		dynamic[i] = true
	}

	resolved, err := function.GetFunctionByName(b.GetContext(), name, argTypes)
	if err != nil || !resolved.GetReturnType().IsNumeric() {
		return numericFunctionContext{}, false
	}
	if targets, shouldCast := resolved.ShouldDoImplicitTypeCast(); shouldCast {
		if len(targets) != len(argTypes) {
			return numericFunctionContext{}, false
		}
		argTypes = targets
	}

	returnType := resolved.GetReturnType()
	context := numericFunctionContext{
		returnType: makePlan2Type(&returnType),
		argTypes:   make([]Type, len(argTypes)),
		dynamic:    dynamic,
	}
	for i := range argTypes {
		context.argTypes[i] = makePlan2Type(&argTypes[i])
	}
	return context, true
}

func supportsGenericNumericFunctionContext(name string) bool {
	switch name {
	// These functions' value arguments are in the same numeric domain as their
	// result. A numeric return type alone is insufficient: FIELD, LENGTH and
	// similar functions return numbers while their arguments belong to another
	// domain.
	case "abs", "ceil", "ceiling", "floor", "round", "truncate",
		"sqrt", "power", "pow", "exp", "ln", "log", "log2", "log10":
		return true
	default:
		return false
	}
}

func isNumericContextFunction(name string) bool {
	switch name {
	case "+", "-", "*", "/", "%", "div", "^", "unary_plus", "unary_minus",
		"mod", "if", "iff", "coalesce", "ifnull", "nullif":
		return true
	default:
		return false
	}
}

// dateFallbackType keeps a selected non-NULL fallback from being parsed as a
// DATE. Only conditional value arms participate, never predicates or UNION.
func dateFallbackType(name string, args []*Expr, typs []types.Type) (types.Type, bool) {
	switch name {
	case "coalesce", "case", "if", "iff":
	default:
		return types.Type{}, false
	}
	var hasDate bool
	var domain types.T
	width := int32(len("2006-01-02"))
	for _, i := range controlFlowValueIndexes(name, len(args)) {
		t := typs[i]
		switch t.Oid {
		case types.T_date:
			hasDate = true
			continue
		case types.T_any:
			if !args[i].GetLit().GetIsnull() {
				return types.Type{}, false
			}
			continue
		case types.T_varbinary:
		case types.T_char, types.T_varchar:
			// Text COALESCE already has its own conversion rules.
			if name == "coalesce" || t.Charset == types.CharsetBinary || args[i].GetLit().GetIsBin() {
				return types.Type{}, false
			}
			t.Oid = types.T_varchar
		default:
			return types.Type{}, false
		}
		// A zero-width expression may have an unknown bound. Only an
		// actual empty literal can safely contribute zero bytes.
		if t.Width < 0 || t.Width > types.MaxVarBinaryLen || (t.Width == 0 && args[i].GetLit() == nil) {
			return types.Type{}, false
		}
		if domain != types.T_any && domain != t.Oid {
			return types.Type{}, false
		}
		domain = t.Oid
		width = max(width, t.Width)
	}
	if !hasDate || domain == types.T_any {
		return types.Type{}, false
	}
	return types.New(domain, width, 0), true
}

// controlFlowValueIndexes identifies the arguments that can become the
// result of a conditional expression. Conditions do not supply its type.
func controlFlowValueIndexes(name string, count int) []int {
	switch name {
	case "if", "iff":
		if count == 3 {
			return []int{1, 2}
		}
	case "case":
		indexes := make([]int, 0, (count+1)/2)
		for i := 1; i < count; i += 2 {
			indexes = append(indexes, i)
		}
		if count%2 == 1 {
			indexes = append(indexes, count-1)
		}
		return indexes
	case "coalesce", "ifnull":
		return allArgumentIndexes(count)
	case "nullif":
		if count == 2 {
			return []int{0}
		}
	}
	return nil
}

func allArgumentIndexes(count int) []int {
	indexes := make([]int, count)
	for i := range indexes {
		indexes[i] = i
	}
	return indexes
}

func numericFunctionResultArgs(name string, argCount int) ([]int, bool) {
	switch name {
	case "mod":
		if argCount != 2 {
			return nil, false
		}
		return []int{0, 1}, true
	case "if", "iff", "coalesce", "ifnull", "nullif":
		indexes := controlFlowValueIndexes(name, argCount)
		return indexes, len(indexes) > 0
	default:
		return nil, false
	}
}

func numericFunctionArgKeepsContext(name string, idx, argCount int) bool {
	if name == "case" {
		return idx%2 == 1 || idx == argCount-1
	}
	indexes, ok := numericFunctionResultArgs(name, argCount)
	if !ok {
		return false
	}
	for _, resultIdx := range indexes {
		if idx == resultIdx {
			return true
		}
	}
	return false
}

func numericFunctionHasSelectiveContext(name string) bool {
	switch name {
	case "case", "if", "iff", "ifnull", "nullif":
		return true
	default:
		return false
	}
}

func (b *baseBinder) numericColumnType(astExpr *tree.UnresolvedName) (Type, bool) {
	if b.ctx == nil {
		return Type{}, false
	}
	ctx := b.ctx
	for ctx != nil {
		if typ, found, stop := b.numericColumnTypeInContext(ctx, astExpr); found || stop {
			return typ, found
		}
		ctx = ctx.parent
		for ctx != nil && ctx.binder == nil {
			ctx = ctx.parent
		}
	}
	return Type{}, false
}

// mysqlSpecialOperandColumnType resolves columns for ENUM/SET numeric operand
// rules without changing generic numeric type inference for generated columns.
func (b *baseBinder) mysqlSpecialOperandColumnType(name *tree.UnresolvedName) (Type, bool) {
	if binder, ok := b.impl.(*distinctOrderBinder); ok {
		if pos, err := binder.projectColPosition(name, false); err == nil && pos >= 0 && int(pos) < len(b.ctx.projects) {
			if raw, ok := storedMySQLSpecialTypeExpr(b.ctx.projects[pos]); ok {
				return raw.Typ, true
			}
		}
	}
	if binder, ok := b.impl.(*GeneratedColBinder); ok && name.NumParts == 1 {
		for i, colName := range binder.colNames {
			if colName == name.ColName() {
				return binder.colTypes[i], true
			}
		}
		return Type{}, false
	}
	return b.numericColumnType(name)
}

func (b *baseBinder) numericColumnTypeInContext(
	ctx *BindContext,
	astExpr *tree.UnresolvedName,
) (typ Type, found bool, stop bool) {
	col := astExpr.ColName()
	table := astExpr.TblName()
	if table == "" {
		if binding, ok := ctx.bindingByCol[col]; ok {
			if binding == nil {
				return Type{}, false, true
			}
			typ, found = bindingColumnType(binding, col)
			return typ, found, true
		}
		if alias, ok := ctx.aliasMap[col]; ok && int(alias.idx) < len(ctx.projects) {
			return ctx.projects[alias.idx].Typ, true, true
		}
		return Type{}, false, false
	}

	binding := b.resolveTableBinding(ctx, astExpr.DbName(), table)
	if binding == nil {
		return Type{}, false, false
	}
	typ, found = bindingColumnType(binding, col)
	return typ, found, false
}

func (b *baseBinder) resolveTableBinding(ctx *BindContext, db, table string) *Binding {
	// A derived alias shadows outer named columns even when qualified.
	// Keep database matching strict for physical tables and star expansion.
	if local := ctx.bindingByTable[table]; local != nil && local.db == "" {
		return local
	}
	binding := ctx.resolveTableBinding(db, table)
	if binding == nil && db == "" && ctx.remapOption != nil && b.builder != nil {
		return ctx.resolveTableBinding(b.builder.compCtx.DefaultDatabase(), table)
	}
	return binding
}

func bindingColumnType(binding *Binding, col string) (Type, bool) {
	if binding == nil {
		return Type{}, false
	}
	colPos, ok := binding.colIdByName[col]
	if !ok || colPos < 0 || int(colPos) >= len(binding.types) || binding.types[colPos] == nil {
		return Type{}, false
	}
	return *DeepCopyType(binding.types[colPos]), true
}

func (b *baseBinder) bindComparisonExpr(astExpr *tree.ComparisonExpr, depth int32, isRoot bool) (*Expr, error) {
	return b.bindComparisonExprWithRepeatedOperands(astExpr, depth, isRoot, false, false)
}

func (b *baseBinder) bindComparisonExprWithRepeatedOperands(
	astExpr *tree.ComparisonExpr,
	depth int32,
	isRoot bool,
	repeatedLeft, repeatedRight bool,
) (*Expr, error) {
	var op string
	leftAst := unwrapParenExpr(astExpr.Left)
	rightAst := unwrapParenExpr(astExpr.Right)
	bindPair := func(name string, left, right tree.Expr, repeatedComponent bool) (*plan.Expr, error) {
		return b.bindFuncExprImplByAstExprWithRepeatedOperands(
			name,
			[]tree.Expr{left, right},
			depth,
			repeatedLeft || repeatedComponent,
			repeatedRight || repeatedComponent,
		)
	}

	switch astExpr.Op {
	case tree.EQUAL:
		op = "="
		switch leftexpr := leftAst.(type) {
		case *tree.Tuple:
			switch rightexpr := rightAst.(type) {
			case *tree.Tuple:
				if len(leftexpr.Exprs) == len(rightexpr.Exprs) {
					var expr1, expr2 *plan.Expr
					var err error
					for i := 1; i < len(leftexpr.Exprs); i++ {
						if i == 1 {
							expr1, err = bindPair("=", leftexpr.Exprs[0], rightexpr.Exprs[0], false)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = bindPair("=", leftexpr.Exprs[i], rightexpr.Exprs[i], false)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
					}
					return expr1, nil
				} else {
					return nil, moerr.NewOperandColumns(b.GetContext(), len(leftexpr.Exprs))
				}
			}
		}

	case tree.NULL_SAFE_EQUAL:
		op = "<=>"
		switch leftexpr := astExpr.Left.(type) {
		case *tree.Tuple:
			switch rightexpr := astExpr.Right.(type) {
			case *tree.Tuple:
				if len(leftexpr.Exprs) == len(rightexpr.Exprs) {
					var expr1, expr2 *plan.Expr
					var err error
					for i := 1; i < len(leftexpr.Exprs); i++ {
						if i == 1 {
							expr1, err = bindPair(op, leftexpr.Exprs[0], rightexpr.Exprs[0], false)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = bindPair(op, leftexpr.Exprs[i], rightexpr.Exprs[i], false)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
					}
					return expr1, nil
				} else {
					return nil, moerr.NewOperandColumns(b.GetContext(), len(leftexpr.Exprs))
				}
			}
		}
	case tree.LESS_THAN:
		op = "<"
		switch leftexpr := leftAst.(type) {
		case *tree.Tuple:
			switch rightexpr := rightAst.(type) {
			case *tree.Tuple:
				if len(leftexpr.Exprs) == len(rightexpr.Exprs) {
					var expr1, expr2 *plan.Expr
					var err error
					for i := len(leftexpr.Exprs) - 2; i >= 0; i-- {
						if i == len(leftexpr.Exprs)-2 {
							expr1, err = bindPair("<", leftexpr.Exprs[i+1], rightexpr.Exprs[i+1], false)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = bindPair("=", leftexpr.Exprs[i], rightexpr.Exprs[i], true)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
						expr2, err = bindPair("<", leftexpr.Exprs[i], rightexpr.Exprs[i], true)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "or", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
					}
					return expr1, nil
				} else {
					return nil, moerr.NewOperandColumns(b.GetContext(), len(leftexpr.Exprs))
				}
			}
		}

	case tree.LESS_THAN_EQUAL:
		op = "<="
		switch leftexpr := leftAst.(type) {
		case *tree.Tuple:
			switch rightexpr := rightAst.(type) {
			case *tree.Tuple:
				if len(leftexpr.Exprs) == len(rightexpr.Exprs) {
					var expr1, expr2 *plan.Expr
					var err error
					for i := len(leftexpr.Exprs) - 2; i >= 0; i-- {
						if i == len(leftexpr.Exprs)-2 {
							expr1, err = bindPair("<=", leftexpr.Exprs[i+1], rightexpr.Exprs[i+1], false)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = bindPair("=", leftexpr.Exprs[i], rightexpr.Exprs[i], true)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
						expr2, err = bindPair("<", leftexpr.Exprs[i], rightexpr.Exprs[i], true)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "or", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
					}
					return expr1, nil
				} else {
					return nil, moerr.NewOperandColumns(b.GetContext(), len(leftexpr.Exprs))
				}
			}
		}

	case tree.GREAT_THAN:
		op = ">"
		switch leftexpr := leftAst.(type) {
		case *tree.Tuple:
			switch rightexpr := rightAst.(type) {
			case *tree.Tuple:
				if len(leftexpr.Exprs) == len(rightexpr.Exprs) {
					var expr1, expr2 *plan.Expr
					var err error
					for i := len(leftexpr.Exprs) - 2; i >= 0; i-- {
						if i == len(leftexpr.Exprs)-2 {
							expr1, err = bindPair(">", leftexpr.Exprs[i+1], rightexpr.Exprs[i+1], false)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = bindPair("=", leftexpr.Exprs[i], rightexpr.Exprs[i], true)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
						expr2, err = bindPair(">", leftexpr.Exprs[i], rightexpr.Exprs[i], true)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "or", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
					}
					return expr1, nil
				} else {
					return nil, moerr.NewOperandColumns(b.GetContext(), len(leftexpr.Exprs))
				}
			}
		}

	case tree.GREAT_THAN_EQUAL:
		op = ">="
		switch leftexpr := leftAst.(type) {
		case *tree.Tuple:
			switch rightexpr := rightAst.(type) {
			case *tree.Tuple:
				if len(leftexpr.Exprs) == len(rightexpr.Exprs) {
					var expr1, expr2 *plan.Expr
					var err error
					for i := len(leftexpr.Exprs) - 2; i >= 0; i-- {
						if i == len(leftexpr.Exprs)-2 {
							expr1, err = bindPair(">=", leftexpr.Exprs[i+1], rightexpr.Exprs[i+1], false)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = bindPair("=", leftexpr.Exprs[i], rightexpr.Exprs[i], true)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
						expr2, err = bindPair(">", leftexpr.Exprs[i], rightexpr.Exprs[i], true)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "or", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
					}
					return expr1, nil
				} else {
					return nil, moerr.NewOperandColumns(b.GetContext(), len(leftexpr.Exprs))
				}
			}
		}

	case tree.NOT_EQUAL:
		op = "<>"
		switch leftexpr := leftAst.(type) {
		case *tree.Tuple:
			switch rightexpr := rightAst.(type) {
			case *tree.Tuple:
				if len(leftexpr.Exprs) == len(rightexpr.Exprs) {
					var expr1, expr2 *plan.Expr
					var err error
					for i := 1; i < len(leftexpr.Exprs); i++ {
						if i == 1 {
							expr1, err = bindPair("<>", leftexpr.Exprs[0], rightexpr.Exprs[0], false)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = bindPair("<>", leftexpr.Exprs[i], rightexpr.Exprs[i], false)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "or", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
					}
					return expr1, nil
				} else {
					return nil, moerr.NewOperandColumns(b.GetContext(), len(leftexpr.Exprs))
				}
			}
		}

	case tree.LIKE:
		op = "like"

	case tree.NOT_LIKE:
		newExpr := tree.NewComparisonExpr(tree.LIKE, astExpr.Left, astExpr.Right)
		newExpr.Escape = astExpr.Escape
		return b.bindFuncExprImplByAstExprWithRepeatedOperands("not", []tree.Expr{newExpr}, depth, repeatedLeft, repeatedRight)

	case tree.ILIKE:
		op = "ilike"

	case tree.NOT_ILIKE:
		newExpr := tree.NewComparisonExpr(tree.ILIKE, astExpr.Left, astExpr.Right)
		newExpr.Escape = astExpr.Escape
		return b.bindFuncExprImplByAstExprWithRepeatedOperands("not", []tree.Expr{newExpr}, depth, repeatedLeft, repeatedRight)

	case tree.IN:
		if leftTuple, ok := leftAst.(*tree.Tuple); ok {
			if rightTuple, ok := rightAst.(*tree.Tuple); ok {
				return b.bindTupleInByAst(leftTuple, rightTuple, depth, false)
			}
		}
		switch r := rightAst.(type) {
		case *tree.Tuple:
			op = "in"
			if r.Partition {
				op = "partition_in"
			}

		default:
			leftArg, err := b.impl.BindExpr(astExpr.Left, depth, false)
			if err != nil {
				return nil, err
			}

			rightArg, err := b.bindQuantifiedRight(astExpr.Right, depth)
			if err != nil {
				return nil, err
			}

			if subquery := rightArg.GetSub(); subquery != nil {
				if list := leftArg.GetList(); list != nil {
					if len(list.List) != int(subquery.RowSize) {
						return nil, moerr.NewNYIf(b.GetContext(), "subquery should return %d columns", len(list.List))
					}
				} else {
					if subquery.RowSize > 1 {
						return nil, moerr.NewInvalidInput(b.GetContext(), "subquery returns more than 1 column")
					}
				}

				return b.bindQuantifiedComparison(leftArg, rightArg, plan.SubqueryRef_IN, "=")
			} else {
				return BindFuncExprImplByPlanExpr(b.GetContext(), "in", []*plan.Expr{leftArg, rightArg})
			}
		}

	case tree.NOT_IN:
		if leftTuple, ok := leftAst.(*tree.Tuple); ok {
			if rightTuple, ok := rightAst.(*tree.Tuple); ok {
				return b.bindTupleInByAst(leftTuple, rightTuple, depth, true)
			}
		}
		switch rightAst.(type) {
		case *tree.Tuple:
			op = "not_in"

		default:
			leftArg, err := b.impl.BindExpr(astExpr.Left, depth, false)
			if err != nil {
				return nil, err
			}

			rightArg, err := b.bindQuantifiedRight(astExpr.Right, depth)
			if err != nil {
				return nil, err
			}

			if subquery := rightArg.GetSub(); subquery != nil {
				if list := leftArg.GetList(); list != nil {
					if len(list.List) != int(subquery.RowSize) {
						return nil, moerr.NewInvalidInputf(b.GetContext(), "subquery should return %d columns", len(list.List))
					}
				} else {
					if subquery.RowSize > 1 {
						return nil, moerr.NewInvalidInput(b.GetContext(), "subquery should return 1 column")
					}
				}

				return b.bindQuantifiedComparison(leftArg, rightArg, plan.SubqueryRef_NOT_IN, "=")
			} else {
				expr, err := BindFuncExprImplByPlanExpr(b.GetContext(), "in", []*plan.Expr{leftArg, rightArg})
				if err != nil {
					return nil, err
				}

				return BindFuncExprImplByPlanExpr(b.GetContext(), "not", []*plan.Expr{expr})
			}
		}
	case tree.REG_MATCH:
		op = "reg_match"
	case tree.NOT_REG_MATCH:
		op = "not_reg_match"
	case tree.MEMBER_OF:
		op = "member of"
	default:
		return nil, moerr.NewNYIf(b.GetContext(), "'%v'", astExpr)
	}

	if astExpr.SubOp >= tree.ANY {
		expr, err := b.bindQuantifiedRight(astExpr.Right, depth)
		if err != nil {
			return nil, err
		}

		child, err := b.impl.BindExpr(astExpr.Left, depth, false)
		if err != nil {
			return nil, err
		}
		if b.builder != nil && repeatedLeft && b.builder.expressionHasVaryingScalarSubquery(child) {
			return nil, moerr.NewNYI(b.GetContext(), "repeated correlated scalar operand may vary")
		}

		if subquery := expr.GetSub(); subquery != nil {
			if list := child.GetList(); list != nil {
				if len(list.List) != int(subquery.RowSize) {
					return nil, moerr.NewInvalidInputf(b.GetContext(), "subquery should return %d columns", len(list.List))
				}
			} else {
				if subquery.RowSize > 1 {
					return nil, moerr.NewInvalidInput(b.GetContext(), "subquery should return 1 column")
				}
			}

			kind := plan.SubqueryRef_ANY
			if astExpr.SubOp == tree.ALL {
				kind = plan.SubqueryRef_ALL
			}
			return b.bindQuantifiedComparison(child, expr, kind, op)
		} else {
			return nil, moerr.NewInvalidInputf(b.GetContext(), "subquery '%s' is not a quantifying subquery", astExpr.SubOp.ToString())
		}
	}

	// A row subquery is scalar: retain the single-row check, unlike IN/ANY.
	if tuple, ok := leftAst.(*tree.Tuple); ok && len(tuple.Exprs) > 1 {
		if sub, ok := rightAst.(*tree.Subquery); ok && !sub.Exists {
			switch op {
			case "=", "<>", "<", "<=", ">", ">=":
				left, err := b.impl.BindExpr(astExpr.Left, depth, false)
				if err != nil {
					return nil, err
				}
				right, err := b.bindQuantifiedRight(astExpr.Right, depth)
				if err != nil {
					return nil, err
				}
				ref := right.GetSub()
				if ref == nil || left.GetList() == nil || int(ref.RowSize) != len(left.GetList().List) {
					return nil, moerr.NewOperandColumns(b.GetContext(), len(tuple.Exprs))
				}
				_, ctx := b.subqueryNodeAndContext(right)
				if ctx == nil || ctx.isCorrelated {
					return nil, moerr.NewNYI(b.GetContext(), "correlated row subquery comparison")
				}
				// Ordered comparisons expand each non-final component into
				// both an ordering and an equality test. The right operands
				// are projected columns, but the left expressions would run twice.
				if op != "=" && op != "<>" {
					items := left.GetList().List
					for _, item := range items[:len(items)-1] {
						if scalarResultMayChangeWhenRepeated(item) {
							return nil, moerr.NewNotSupported(b.GetContext(), "volatile row comparison prefix")
						}
					}
				}
				return b.bindQuantifiedComparison(left, right, plan.SubqueryRef_SCALAR, op)
			}
		}
	}

	args := []tree.Expr{astExpr.Left, astExpr.Right}
	if (op == "like" || op == "ilike") && astExpr.Escape != nil {
		args = append(args, astExpr.Escape)
	}
	if b.mysqlSpecialTypeNumericComparison(astExpr.Left, astExpr.Right) {
		return b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
			return b.bindFuncExprImplByAstExprWithRepeatedOperands(op, args, depth, repeatedLeft, repeatedRight)
		})
	}
	return b.bindFuncExprImplByAstExprWithRepeatedOperands(op, args, depth, repeatedLeft, repeatedRight)
}

// IN, ANY and ALL consume a relation. Their comparison binder chooses the
// representation of each output together with the corresponding left operand.
func (b *baseBinder) bindQuantifiedRight(ast tree.Expr, depth int32) (*Expr, error) {
	if sub, ok := scalarSubqueryExpr(ast); ok {
		previous := b.quantifiedRight
		b.quantifiedRight = sub
		defer func() { b.quantifiedRight = previous }()
		return b.impl.BindSubquery(sub, false)
	}
	return b.impl.BindExpr(ast, depth, false)
}

func (b *baseBinder) bindQuantifiedComparison(left, right *Expr, kind plan.SubqueryRef_Type, op string) (*Expr, error) {
	left, err := b.useStoredMySQLSpecialTypesForSubqueryComparison(left, right, op)
	if err != nil {
		return nil, err
	}

	// A singleton comparison must use scalar decorrelation. Pulling inner
	// keys into GROUP BY for a MARK join loses the empty group and can
	// split a range of matching rows into multiple aggregate results.
	sub := right.GetSub()
	node, ctx := b.subqueryNodeAndContext(right)
	// An ORDER BY with hidden keys has a result projection above
	// the sort. Pagination belongs to the sort in that case.
	if node != nil && node.NodeType == plan.Node_PROJECT && len(node.Children) == 1 &&
		node.Limit == nil && node.Offset == nil && len(node.FilterList) == 0 && node.RankOption == nil {
		if sort := b.builder.qry.Nodes[node.Children[0]]; sort.NodeType == plan.Node_SORT {
			node = sort
		}
	}
	if sub.Typ == plan.SubqueryRef_SCALAR && sub.RowSize == 1 && ctx != nil && ctx.isCorrelated && len(ctx.aggregates) > 0 &&
		left.GetList() == nil && !hasSubquery(left) && b.builder.isSingletonAggregate(node, ctx) {
		// A positive literal LIMIT with zero offset cannot affect this row.
		// Remove it before scalar pagination tries to partition the input.
		ctx.unpagedQuantifiedSingleton = node.Limit == nil && node.Offset == nil
		node.Limit, node.Offset = nil, nil
		if kind == plan.SubqueryRef_NOT_IN {
			op = "<>"
		}
		// Bind against the result column first, just as a MARK join would.
		// Treating a scalar subquery as a constant can narrow a wide SUM
		// to the type of an indexed outer column before comparison.
		comparison, err := b.builder.generateRowComparison(op, left, ctx, false)
		if err != nil {
			return nil, err
		}
		right.Typ = ctx.results[0].Typ
		return replaceColRefs(comparison, ctx.rootTag(), []*Expr{right}), nil
	}

	sub.Typ = kind
	sub.Child = left
	if kind == plan.SubqueryRef_ANY || kind == plan.SubqueryRef_ALL || kind == plan.SubqueryRef_SCALAR {
		sub.Op = op
	}
	right.Typ = plan.Type{
		Id:          int32(types.T_bool),
		NotNullable: left.Typ.NotNullable && right.Typ.NotNullable,
	}
	return right, nil
}

// hasSingleRow alone only proves at most one row. HAVING, pagination
// and explicit grouping can leave an empty set, even for COUNT(*).
func (builder *QueryBuilder) isSingletonAggregate(root *plan.Node, ctx *BindContext) bool {
	if root.Limit != nil {
		if limit, ok := getLiteralUint64(root.Limit); !ok || limit == 0 {
			return false
		}
	}
	if root.Offset != nil {
		if offset, ok := getLiteralUint64(root.Offset); !ok || offset != 0 {
			return false
		}
	}
	for node := root; len(node.Children) == 1 && len(node.FilterList) == 0 && node.RankOption == nil; {
		if node != root && (node.Limit != nil || node.Offset != nil) {
			return false
		}
		switch node.NodeType {
		case plan.Node_PROJECT, plan.Node_SORT, plan.Node_DISTINCT:
			node = builder.qry.Nodes[node.Children[0]]
		case plan.Node_AGG:
			return len(node.GroupBy) == 0 && len(node.BindingTags) == 2 && node.BindingTags[1] == ctx.aggregateTag
		default:
			return false
		}
	}
	return false
}

func (b *baseBinder) bindWithRawMySQLSpecialTypes(bind func() (*Expr, error)) (*Expr, error) {
	previous := b.bindRawMySQLSpecialType
	b.bindRawMySQLSpecialType = true
	defer func() { b.bindRawMySQLSpecialType = previous }()
	return bind()
}

func (b *baseBinder) mysqlSpecialTypeNumericComparison(left, right tree.Expr) bool {
	return (b.mysqlSpecialTypeAst(left) && b.mysqlSpecialTypeNumericContext(right)) ||
		(b.mysqlSpecialTypeAst(right) && b.mysqlSpecialTypeNumericContext(left))
}

// mysqlSpecialTypeNumericContext reports AST expressions whose bound contract
// is numeric. ENUM and SET are normally exposed as display strings, but MySQL
// uses their stored ordinal/bitmap when compared with a numeric operand.
func (b *baseBinder) mysqlSpecialTypeNumericContext(expr tree.Expr) bool {
	switch value := unwrapParenExpr(expr).(type) {
	case *tree.NumVal:
		return mysqlSpecialTypeNumericLiteral(value)
	case *tree.UnresolvedName:
		typ, ok := b.mysqlSpecialOperandColumnType(value)
		return ok && !isEnumOrSetPlanType(&typ) && makeTypeByPlan2Type(typ).IsNumeric()
	case *tree.UnaryExpr:
		return (value.Op == tree.UNARY_PLUS || value.Op == tree.UNARY_MINUS) &&
			b.mysqlSpecialTypeNumericContext(value.Expr)
	case *tree.BinaryExpr:
		return isNumericBinaryOp(value.Op) || isBitwiseBinaryOp(value.Op)
	case *tree.CastExpr:
		typ, err := getTypeFromAst(b.GetContext(), value.Type)
		return err == nil && makeTypeByPlan2Type(typ).IsNumeric()
	case *tree.FuncExpr:
		return supportsGenericNumericFunctionContext(strings.ToLower(numericAstFunctionName(value)))
	case *tree.Tuple:
		if len(value.Exprs) == 0 {
			return false
		}
		for _, item := range value.Exprs {
			if !b.mysqlSpecialTypeNumericContext(item) {
				return false
			}
		}
		return true
	}
	return false
}

func mysqlSpecialTypeInExprs(b *baseBinder, exprs []tree.Expr) bool {
	for _, expr := range exprs {
		if b.mysqlSpecialTypeInAst(expr) {
			return true
		}
	}
	return false
}

func (b *baseBinder) mysqlSpecialTypeAst(expr tree.Expr) bool {
	name, ok := unwrapParenExpr(expr).(*tree.UnresolvedName)
	if !ok {
		return false
	}
	typ, ok := b.mysqlSpecialOperandColumnType(name)
	return ok && isEnumOrSetPlanType(&typ)
}

func (b *baseBinder) mysqlSpecialTypeInAst(expr tree.Expr) bool {
	if b.mysqlSpecialTypeAst(expr) {
		return true
	}
	switch value := unwrapParenExpr(expr).(type) {
	case *tree.UnaryExpr:
		return b.mysqlSpecialTypeInAst(value.Expr)
	case *tree.BinaryExpr:
		return b.mysqlSpecialTypeInAst(value.Left) || b.mysqlSpecialTypeInAst(value.Right)
	case *tree.CastExpr:
		return b.mysqlSpecialTypeInAst(value.Expr)
	case *tree.FuncExpr:
		return mysqlSpecialTypeInExprs(b, value.Exprs)
	case *tree.Tuple:
		return mysqlSpecialTypeInExprs(b, value.Exprs)
	}
	return false
}

func mysqlSpecialTypeNumericLiteral(expr tree.Expr) bool {
	switch value := unwrapParenExpr(expr).(type) {
	case *tree.NumVal:
		switch value.ValType {
		case tree.P_int64, tree.P_uint64, tree.P_float64:
			return true
		}
	case *tree.Tuple:
		if len(value.Exprs) == 0 {
			return false
		}
		for _, item := range value.Exprs {
			if !mysqlSpecialTypeNumericLiteral(item) {
				return false
			}
		}
		return true
	}
	return false
}

func (b *baseBinder) bindTupleInByAst(leftTuple *tree.Tuple, rightTuple *tree.Tuple, depth int32, isNot bool) (*plan.Expr, error) {
	candidates := make([]*plan.Expr, 0, len(rightTuple.Exprs))

	for _, rightVal := range rightTuple.Exprs {
		member := unwrapParenExpr(rightVal)
		if _, ok := member.(*tree.Subquery); ok {
			return nil, moerr.NewNYI(b.GetContext(), "subquery member in tuple IN list")
		}
		rightTupleVal, ok := member.(*tree.Tuple)
		if !ok {
			return nil, moerr.NewOperandColumns(b.GetContext(), len(leftTuple.Exprs))
		}
		if len(leftTuple.Exprs) != len(rightTupleVal.Exprs) {
			return nil, moerr.NewOperandColumns(b.GetContext(), len(leftTuple.Exprs))
		}

		equalities := make([]*plan.Expr, 0, len(leftTuple.Exprs))
		for i := 0; i < len(leftTuple.Exprs); i++ {
			eqExpr, err := b.bindFuncExprImplByAstExprWithRepeatedLeft("=", []tree.Expr{leftTuple.Exprs[i], rightTupleVal.Exprs[i]}, depth, len(rightTuple.Exprs) > 1)
			if err != nil {
				return nil, err
			}
			equalities = append(equalities, eqExpr)
		}

		candidate, err := combinePlanExprsBalanced(b.GetContext(), "and", equalities)
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}

	newExpr, err := combinePlanExprsBalanced(b.GetContext(), "or", candidates)
	if err != nil {
		return nil, err
	}

	if isNot {
		return BindFuncExprImplByPlanExpr(b.GetContext(), "not", []*plan.Expr{newExpr})
	}
	return newExpr, nil
}

// combinePlanExprsBalanced preserves the input order while building a
// logarithmic-depth boolean tree. Large tuple or mixed-type IN lists used to
// create a left-deep tree, amplifying binder/optimizer recursion and making
// otherwise valid statements vulnerable to stack growth.
func combinePlanExprsBalanced(ctx context.Context, op string, exprs []*plan.Expr) (*plan.Expr, error) {
	if len(exprs) == 0 {
		return nil, nil
	}

	level := exprs
	for len(level) > 1 {
		next := make([]*plan.Expr, 0, (len(level)+1)/2)
		for i := 0; i < len(level); i += 2 {
			if i+1 == len(level) {
				next = append(next, level[i])
				continue
			}

			combined, err := BindFuncExprImplByPlanExpr(ctx, op, []*plan.Expr{level[i], level[i+1]})
			if err != nil {
				return nil, err
			}
			next = append(next, combined)
		}
		level = next
	}
	return level[0], nil
}

func (b *baseBinder) bindFuncExpr(astExpr *tree.FuncExpr, depth int32, isRoot bool) (*Expr, error) {
	funcRef, ok := astExpr.Func.FunctionReference.(*tree.UnresolvedName)
	if !ok {
		return nil, moerr.NewNYIf(b.GetContext(), "function expr '%v'", astExpr)
	}
	funcName := funcRef.ColName()
	if strings.EqualFold(funcName, "default") {
		if len(astExpr.Exprs) != 1 {
			return nil, moerr.NewInvalidInput(b.GetContext(), "DEFAULT requires one column")
		}
		name, ok := astExpr.Exprs[0].(*tree.UnresolvedName)
		if !ok || b.builder == nil {
			return nil, moerr.NewInvalidInput(b.GetContext(), "DEFAULT requires a table column")
		}
		var target *plan.TableDef
		switch binder := b.impl.(type) {
		case *DefaultBinder:
			target = binder.defaultTable
		case *ReplaceValueBinder:
			target = binder.tableDef
		case *OndupUpdateBinder:
			target = binder.tableDef
		}
		if target != nil {
			if err := checkTargetQualifier(b.GetContext(), target, name); err != nil {
				return nil, err
			}
			return valueColumnDefault(b.GetContext(), target, name)
		}
		if b.ctx == nil {
			return nil, moerr.NewInvalidInput(b.GetContext(), "DEFAULT requires a table column")
		}
		// Resolve the catalog column before ENUM/SET display conversion.
		expr, err := b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
			return b.impl.BindColRef(name, depth, false)
		})
		if err != nil {
			return nil, err
		}
		if ref := expr.GetCol(); ref != nil {
			if binding := b.ctx.bindingByTag[ref.RelPos]; binding != nil && binding.nodeId >= 0 {
				def := b.builder.qry.Nodes[binding.nodeId].TableDef
				if def != nil && ref.ColPos >= 0 && int(ref.ColPos) < len(def.Cols) {
					col := def.Cols[ref.ColPos]
					if col.Default != nil {
						return namedDefault(b.GetContext(), col)
					}
				}
			}
		}
		return nil, moerr.NewInvalidInput(b.GetContext(), "DEFAULT requires a table column")
	}
	// FORMAT consumes the argument's own domain. In VALUES, DEFAULT and
	// ON UPDATE, applying a VARCHAR destination to a decimal literal here
	// would turn it into text before overload selection.
	if strings.EqualFold(funcName, "format") {
		switch binder := b.impl.(type) {
		case *DefaultBinder:
			saved := binder.typ
			binder.typ = Type{}
			defer func() { binder.typ = saved }()
		case *ReplaceValueBinder:
			saved := binder.typ
			binder.typ = Type{}
			defer func() { binder.typ = saved }()
		}
	}
	// CONVERT USING, CHAR USING and STR_TO_DATE/TO_DATE can raise scalar
	// warnings. Enable the plan's attempt-scoped diagnostics even for a plain
	// SELECT or strict write into a nullable column.
	if (strings.EqualFold(funcName, "convert") ||
		strings.EqualFold(funcName, "str_to_date") ||
		strings.EqualFold(funcName, "to_date")) &&
		b.builder != nil && b.builder.qry != nil {
		b.builder.qry.WarningExpressionCount++
	}
	if strings.EqualFold(funcName, defines.IvfExactPkInName) {
		return b.bindIvfExactPkIn(astExpr.Exprs, depth)
	}
	if strings.EqualFold(funcName, "mod") && b.numericParamType == nil {
		return b.bindNumericExprWithDefaultContext(astExpr, depth, b.defaultNumericOuterType())
	}
	if supportsGenericNumericFunctionContext(strings.ToLower(funcName)) &&
		mysqlSpecialTypeInExprs(b, astExpr.Exprs) {
		return b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
			return b.bindFuncExprImplByAstExpr(funcName, astExpr.Exprs, depth)
		})
	}

	if function.GetFunctionIsAggregateByName(funcName) && astExpr.WindowSpec == nil {

		expr, err := b.impl.BindAggFunc(funcName, astExpr, depth, isRoot)
		if err != nil {
			return expr, err
		}
		if b.ctx.timeTag > 0 {
			return b.impl.BindTimeWindowFunc(funcName, astExpr, depth, isRoot)
		}
		return b.resultColumn(expr, nil)
	} else if function.GetFunctionIsWinFunByName(funcName) {
		return b.resultColumn(b.impl.BindWinFunc(funcName, astExpr, depth, isRoot))
	}

	expr, err := b.bindFuncExprImplByAstExpr(funcName, astExpr.Exprs, depth)
	if err == nil && strings.EqualFold(funcName, "json_merge") {
		appendJSONMergeWarning(b.GetContext(), astExpr)
	}
	return expr, err
}

func isPreparedNumericAggregate(name string, argCount int) bool {
	return argCount == 1 && (strings.EqualFold(name, "sum") || strings.EqualFold(name, "avg"))
}

func (b *baseBinder) bindAggregateCall(name string, call *tree.FuncExpr, depth int32) (*plan.Expr, error) {
	astArgs := call.Exprs
	// Only SELECT needs an expression-driven batch. For a write, even
	// inside a scalar subquery, the executing statement controls collection.
	if name == NameGroupConcat && b.builder != nil && b.builder.collectSelectWarnings {
		b.builder.qry.WarningExpressionCount++
	}
	// Format text and build distinct keys from the declared value. The
	// aggregate slot itself must remain a function, not a cast of one.
	// Window MIN/MAX select a stored value. SUM/AVG accumulate the
	// original expression even when the window is buffered.
	storedValue := call.WindowSpec != nil && (name == "min" || name == "max") && b.ctx.materializedWindow
	working := name != NameGroupConcat && !aggregateUsesDistinct(name, call) && !storedValue
	outer := b.division
	b.division = divisionContext{working: working}
	defer func() { b.division = outer }()
	var result *Expr
	var err error
	if b.builder != nil && b.builder.isPrepareStatement && isPreparedNumericAggregate(name, len(astArgs)) {
		// Infer prepared SUM/AVG parameters without changing their wire type.
		arg, bindErr := b.bindNumericExprWithContext(astArgs[0], depth, nil)
		if bindErr != nil {
			return nil, bindErr
		}
		result, err = b.bindFuncWithArgs(name, astArgs, depth, false, false, []*Expr{arg})
	} else {
		result, err = b.bindFuncExprImplByAstExprWithRepeatedOperands(name, astArgs, depth, false, false)
	}
	display, ok := b.division.display[result]
	if !ok || b.ctx == nil || err != nil {
		return result, err
	}
	if working && call.WindowSpec == nil && (name == "min" || name == "max" || name == "sum") {
		value := result.GetF().Args[0]
		if arg := b.division.display[value]; arg.inputs != nil || arg.digits != nil {
			op, err := b.prepareDivisionOperand(value)
			if err != nil {
				return nil, err
			}
			// A materialized group combines inputs at their declared scale.
			// A primary-key group cannot combine multiple source rows.
			if op.digits != nil && len(b.ctx.groups) > 0 &&
				!(len(b.ctx.bindings) == 1 && b.builder.groupByIncludesPrimaryKey(b.ctx, b.ctx.bindings[0])) {
				stored, err := b.declaredDivision(value)
				if err != nil {
					return nil, err
				}
				return b.bindFunction(name, []*Expr{stored})
			}
			// Preserve the working input even when all arms use the same
			// scale. In that case there is no companion aggregate.
			if op.value != value {
				result, err = b.bindFunction(name, []*Expr{op.value})
				if err != nil {
					return nil, err
				}
			}
			display.selectedScale = op.selectedScale
		}
	}
	b.ctx.division.remember(result, display)
	return result, nil
}

// A nested division needs the winning row's scale for MIN/MAX and the
// greatest contributing scale for SUM. Allocate the companion only once,
// in the same group and only when an operand actually consumes it.
func (b *baseBinder) aggregateScale(pos int32) (selectedScale, error) {
	source := b.ctx.aggregates[pos]
	display := b.ctx.division.display[source]
	if col := display.digits.GetCol(); col != nil && col.RelPos == b.ctx.aggregateTag {
		return display.selectedScale, nil
	}
	f := source.GetF()
	digits, key := DeepCopyExpr(display.digits), DeepCopyExpr(f.Args[0])
	var agg *Expr
	var err error
	switch f.Func.ObjName {
	case "sum":
		present, err := b.bindFunction("isnotnull", []*Expr{key})
		if err != nil {
			return selectedScale{}, err
		}
		scale, err := b.bindFunction("if", []*Expr{present, digits, makePlan2Int64ConstExprWithType(0)})
		if err != nil {
			return selectedScale{}, err
		}
		agg, err = b.bindFunction("max", []*Expr{scale})
		if err != nil {
			return selectedScale{}, err
		}
	default:
		if f.Func.ObjName == "min" {
			key, err = b.bindFunction("unary_minus", []*Expr{key})
			if err != nil {
				return selectedScale{}, err
			}
		}
		// Equal extrema can arrive in any order. Keep the finer scale.
		agg, err = b.bindFunction("max_by", []*Expr{digits, key, DeepCopyExpr(digits)})
		if err != nil {
			return selectedScale{}, err
		}
	}
	// As for a scalar selector, never execute a volatile companion.
	// Only a subsequent division needs to check whether the scale varies.
	if scalarResultMayChangeWhenRepeated(agg) {
		return selectedScale{digits: agg, minimum: display.minimum}, nil
	}
	display.digits = GetColExpr(agg.Typ, b.ctx.aggregateTag, int32(len(b.ctx.aggregates)))
	b.ctx.aggregates = append(b.ctx.aggregates, agg)
	b.ctx.division.remember(source, display)
	return display.selectedScale, nil
}

func (d *divisionContext) remember(expr *Expr, display divisionDisplay) {
	if d.display == nil {
		d.display = make(map[*Expr]divisionDisplay)
	}
	d.display[expr] = display
}

// A single aggregate may be both displayed and consumed by another expression.
func (b *baseBinder) resultColumn(ref *Expr, err error) (*Expr, error) {
	if err != nil || b.ctx == nil || len(b.ctx.division.display) == 0 || ref.GetCol() == nil {
		return ref, err
	}
	col := ref.GetCol()
	var source *Expr
	switch col.RelPos {
	case b.ctx.aggregateTag:
		source = b.ctx.aggregates[col.ColPos]
	case b.ctx.windowTag:
		source = b.ctx.windows[col.ColPos].GetW().WindowFunc
	}
	if display, ok := b.ctx.division.display[source]; ok {
		return b.divisionReference(ref, display, true)
	}
	return ref, nil
}

func (b *baseBinder) divisionReference(ref *Expr, display divisionDisplay, transparent bool) (*Expr, error) {
	display.typ.NotNullable = ref.Typ.NotNullable
	if !transparent || !b.division.working {
		return appendCastBeforeExpr(b.GetContext(), ref, display.typ)
	}
	b.division.remember(ref, display)
	return ref, nil
}

func (b *baseBinder) bindFunction(name string, args []*plan.Expr) (*plan.Expr, error) {
	if len(args) == 2 && (name == "=" || name == "<>" || name == "like") && isCharacterStringType(args[0].Typ.Id) && isCharacterStringType(args[1].Typ.Id) && (b.unicodeCIColumn(args[0]) || b.unicodeCIColumn(args[1])) {
		if name == "like" {
			name = "_unicode_ci_like"
		} else {
			left, err := unicodeWeight(b.GetContext(), args[0])
			if err != nil {
				return nil, err
			}
			right, err := unicodeWeight(b.GetContext(), args[1])
			if err != nil {
				return nil, err
			}
			args = []*Expr{left, right}
		}
	}
	var expression *plan.Expr
	var domain queryPublicationIntegerDomain
	var err error
	binding := b.builder.queryPublication
	if binding != nil {
		if !queryPublicationComparisonIsStable(name, args) {
			return nil, moerr.NewNotSupported(b.GetContext(), "session-dependent timestamp comparison in a query publication")
		}
		expression, domain, err = b.bindQueryPublicationArithmetic(name, args)
		if err != nil {
			return nil, err
		}
	}

	if expression == nil {
		expression, err = bindFuncExprAndConstFoldMode(b.GetContext(), b.builder.compCtx.GetProcess(), name, args, b.builder, b.ctx)
	}
	if err == nil && domain.ordinary.Oid != types.T_any && !isNullExpr(expression) {
		if binding.integerArithmetic == nil {
			binding.integerArithmetic = make(map[*Expr]queryPublicationIntegerDomain)
		}
		binding.integerArithmetic[expression] = domain
	}
	return expression, err
}

func (b *baseBinder) bindFullTextMatchExpr(astExpr *tree.FullTextMatchExpr, depth int32, isRoot bool) (*Expr, error) {

	args := make([]*Expr, 2+len(astExpr.KeyParts))

	mode := int64(astExpr.Mode)
	pattern, err := b.impl.BindExpr(astExpr.Pattern, depth, false)
	if err != nil {
		return nil, err
	}
	if pattern.Typ.Id != int32(types.T_varchar) {
		varcharTyp := types.T_varchar.ToType()
		pattern, err = makePlan2CastExpr(b.GetContext(), pattern, makePlan2Type(&varcharTyp))
		if err != nil {
			return nil, err
		}
	}
	args[0] = pattern
	args[1] = makePlan2Int64ConstExprWithType(mode)
	for i, k := range astExpr.KeyParts {
		c, err := b.baseBindColRef(k.ColName, depth, isRoot)
		if err != nil {
			return nil, err
		}
		args[i+2] = c
	}

	return BindFuncExprImplByPlanExpr(b.GetContext(), "fulltext_match", args)
}

func (b *baseBinder) bindFuncExprImplByAstExpr(name string, astArgs []tree.Expr, depth int32) (*Expr, error) {
	// A scalar call consumes its arguments before the result is displayed.
	// Carry the visible type separately until the outermost expression.
	if b.division.working {
		return b.bindFuncExprImplByAstExprWithRepeatedOperands(name, astArgs, depth, false, false)
	}
	defer func() { b.division = divisionContext{} }()
	result, err := b.bindFuncExprImplByAstExprWithRepeatedOperands(name, astArgs, depth, false, false)
	if err != nil || len(b.division.display) == 0 {
		return result, err
	}
	declared, err := b.declaredDivision(result)
	// Only the outer SELECT list displays an arm directly. If a sort also
	// needs this value, its hidden numeric key must be safe to repeat.
	p, ok := b.impl.(*ProjectionBinder)
	if err != nil || !ok || !p.clientProjection || !b.division.display[result].renderArms || scalarResultMayChangeWhenRepeated(declared) {
		return declared, err
	}
	output, err := b.visibleDivision(result, false)
	if err != nil {
		return nil, err
	}
	if output == result {
		return declared, nil
	}
	if p.ctx.decimalOrderKeys == nil {
		p.ctx.decimalOrderKeys = make(map[*Expr]*Expr)
	}
	p.ctx.decimalOrderKeys[output] = declared
	return output, nil
}

func (b *baseBinder) declaredDivision(expr *Expr) (*Expr, error) {
	if d, ok := b.division.display[expr]; ok && (d.typ.Scale != expr.Typ.Scale || d.typ.Id != expr.Typ.Id) {
		return appendCastBeforeExpr(b.GetContext(), expr, d.typ)
	}
	return expr, nil
}

// Keep the numeric sources before binding inserts common-type casts.
// Explicit conversions and functions that choose a new scale stop here.
func (b *baseBinder) divisionInputs(name string, args []*Expr, indexes []int) []*Expr {
	switch name {
	case "least", "greatest":
		indexes = allArgumentIndexes(len(args))
		fallthrough
	case "if", "iff", "case", "coalesce":
		if b.needsDivisionArms(args, indexes) {
			return slices.Clone(args)
		}
	case "abs", "unary_minus", "unary_plus", "+", "-", "*", "%", "mod":
		for _, arg := range args {
			d, tracked := b.division.display[arg]
			if d.inputs != nil || d.digits != nil || (name == "*" && tracked) {
				return slices.Clone(args)
			}
		}
	}
	return nil
}

// Preserve pre-coercion operands when a conditional can change the selected scale.
func (b *baseBinder) needsDivisionArms(args []*Expr, indexes []int) bool {
	scale, working := int32(-1), int32(-1)
	mixed := false
	for _, i := range indexes {
		t := &args[i].Typ
		if d, ok := b.division.display[args[i]]; ok {
			t = &d.typ
			mixed = mixed || d.inputs != nil || d.digits != nil
		}
		oid := types.T(t.Id)
		if oid == types.T_any {
			continue
		}
		if !oid.IsDecimal() && !oid.IsInteger() {
			return false
		}
		_, digits := exactDecimalDigits(args[i].Typ)
		mixed = mixed || (scale >= 0 && scale != t.Scale) || (working >= 0 && working != digits)
		scale, working = t.Scale, digits
	}
	return mixed
}

// Numeric consumers use the working expression. When rendering IF or CASE,
// round each selected value at its own scale before combining the arms.
// DISTINCT materializes a common decimal key instead.
func (b *baseBinder) visibleDivision(expr *Expr, text bool) (*Expr, error) {
	d := b.division.display[expr]
	arms := d.inputs
	if !d.renderArms {
		return b.declaredDivision(expr)
	}
	name := expr.GetF().Func.ObjName
	var args []*Expr
	for _, i := range controlFlowValueIndexes(name, len(arms)) {
		value, err := b.visibleDivision(arms[i], text)
		if err != nil {
			return nil, err
		}
		if text && !types.T(value.Typ.Id).IsMySQLString() {
			width := controlFlowStringWidth(value, makeTypeByPlan2Expr(value))
			value, err = appendCastBeforeExpr(b.GetContext(), value, Type{Id: int32(types.T_varchar), Width: width})
			if err != nil {
				return nil, err
			}
		}
		if value != arms[i] {
			if args == nil {
				args = slices.Clone(arms)
			}
			args[i] = value
		}
	}
	if args == nil {
		return expr, nil
	}
	return b.bindFunction(name, args)
}

// Bound an exact coefficient before multiplication. A literal quotient
// often uses only a fraction of its uint64 input domain, so e.g. n*(1/2)
// at the default scale stays on the ordinary DECIMAL128 path.
func coefficientDigits(expr *Expr) int32 {
	if n, ok := function.IntegerDecimalDigits(makeTypeByPlan2Expr(expr)); ok {
		return n
	}
	if v, ok := decimalLiteralCoefficient(expr); ok {
		if v.Sign() {
			v = v.Minus()
		}
		if v.B64_127|v.B128_191|v.B192_255 == 0 {
			return int32(len(strconv.FormatUint(v.B0_63, 10)))
		}
	}
	return expr.Typ.Width
}

// A conditional can select a different working scale in each row. Carry
// only the scale expression through a division chain. Distributing the
// arithmetic over both branches would duplicate operands at every level.
type divisionOperand struct {
	value   *Expr
	display int32
	selectedScale
}

func (b *baseBinder) prepareDivisionOperand(arg *Expr) (divisionOperand, error) {
	_, scale := exactDecimalDigits(arg.Typ)
	op := divisionOperand{value: arg, display: scale, selectedScale: selectedScale{minimum: scale}}
	d, ok := b.division.display[arg]
	if !ok {
		return op, nil
	}
	op.display = d.typ.Scale
	if d.digits != nil {
		if col := arg.GetCol(); col != nil && b.ctx != nil && col.RelPos == b.ctx.aggregateTag {
			var err error
			op.selectedScale, err = b.aggregateScale(col.ColPos)
			return op, err
		}
		op.selectedScale = d.selectedScale
	}
	if d.inputs == nil {
		return op, nil
	}
	name := arg.GetF().Func.ObjName
	indexes := controlFlowValueIndexes(name, len(d.inputs))
	if indexes == nil {
		indexes = allArgumentIndexes(len(d.inputs))
	}
	if d.renderArms {
		op.display = 0
	}
	parts := make([]divisionOperand, len(d.inputs))
	for _, pos := range indexes {
		part, err := b.prepareDivisionOperand(d.inputs[pos])
		if err != nil {
			return divisionOperand{}, err
		}
		parts[pos] = part
		if d.renderArms {
			op.display = max(op.display, part.display)
		}
	}
	if op.value.Typ.Id == int32(types.T_decimal256) {
		// A generic DECIMAL256 result reserves 65 digits. Extra storage
		// must not make a divisor appear wider than its input domain.
		// Keep this bound through derived columns, just like the scale.
		whole := operandIntegerDigits(name, parts, indexes)
		if width := max(1, whole+op.value.Typ.Scale); width < op.value.Typ.Width {
			v := *op.value
			v.Typ.Width = width
			op.value = &v
		}
	}
	scaleInfo, err := b.operandScale(name, op.value.Typ.Scale, d.inputs, parts, indexes)
	op.selectedScale = scaleInfo
	return op, err
}

// Bound the integer part before common-type casts. Selectors and unary
// operations cannot enlarge it. Addition may carry and products combine
// both domains. An exact zero adds no carry and a unit cannot grow a product.
func operandIntegerDigits(name string, parts []divisionOperand, indexes []int) int32 {
	var whole, count int32
	for _, i := range indexes {
		v := parts[i].value
		width, scale := exactDecimalDigits(v.Typ)
		if lit := v.GetLit(); lit != nil {
			switch n := lit.Value.(type) {
			case *plan.Literal_I64Val:
				if n.I64Val == 0 || name == "*" && (n.I64Val == 1 || n.I64Val == -1) {
					continue
				}
				width = int32(len(strconv.FormatInt(n.I64Val, 10)))
			default:
				if c, ok := decimalLiteralCoefficient(v); ok {
					width = int32(len(c.Format(0)))
				}
			}
		}
		count++
		digits := max(0, width-scale)
		if name == "*" {
			whole += digits
		} else {
			whole = max(whole, digits)
		}
	}
	if count > 1 && (name == "+" || name == "-") {
		whole++
	}
	return whole
}

// DECIMAL vectors have one physical scale. A subsequent division uses the
// scale of the selected value, including through arithmetic on that value.
// Construct the scale expression only for consumers that need it.
func (b *baseBinder) operandScale(name string, scale int32, inputs []*Expr, parts []divisionOperand, indexes []int) (selectedScale, error) {
	fixed := selectedScale{minimum: scale}
	switch name {
	case "abs", "unary_minus", "unary_plus":
		return parts[0].selectedScale, nil
	case "+", "-", "%", "mod", "*":
		l, r := parts[0], parts[1]
		minimum, combine := max(l.minimum, r.minimum), "greatest"
		if name == "*" {
			minimum, combine = l.minimum+r.minimum, "+"
		}
		if minimum >= scale {
			return fixed, nil
		}
		if r.minimum == 0 && r.digits == nil {
			return l.selectedScale, nil
		}
		if l.minimum == 0 && l.digits == nil {
			return r.selectedScale, nil
		}
		digits, err := b.bindFunction(combine, []*Expr{l.scaleExpr(), r.scaleExpr()})
		return selectedScale{digits: digits, minimum: minimum}, err
	}
	minimum := scale
	for _, i := range indexes {
		if types.T(inputs[i].Typ.Id) != types.T_any {
			minimum = min(minimum, parts[i].minimum)
		}
	}
	if minimum >= scale {
		return fixed, nil
	}
	var digits *Expr
	var err error
	switch name {
	case "coalesce":
		args := make([]*Expr, 0, 2*len(parts)-1)
		for i, part := range parts {
			if i+1 < len(parts) {
				test, err := b.bindFunction("isnotnull", []*Expr{part.value})
				if err != nil {
					return selectedScale{}, err
				}
				args = append(args, test)
			}
			args = append(args, part.scaleExpr())
		}
		digits, err = b.bindFunction("case", args)
	case "least", "greatest":
		digits, err = b.extremumScale(name, parts)
	default:
		args := slices.Clone(inputs)
		for _, pos := range indexes {
			args[pos] = parts[pos].scaleExpr()
		}
		digits, err = b.bindFunction(name, args)
	}
	return selectedScale{digits: digits, minimum: minimum}, err
}

// Compare balanced halves so a long list does not re-evaluate every
// preceding prefix. On ties MySQL keeps the first minimum and last maximum.
func (b *baseBinder) extremumScale(name string, parts []divisionOperand) (*Expr, error) {
	if len(parts) == 1 {
		return parts[0].scaleExpr(), nil
	}
	mid := len(parts) / 2
	var values, scales [2]*Expr
	for i, group := range [][]divisionOperand{parts[:mid], parts[mid:]} {
		var err error
		values[i] = group[0].value
		if len(group) > 1 {
			args := make([]*Expr, len(group))
			for j := range group {
				args[j] = group[j].value
			}
			if values[i], err = b.bindFunction(name, args); err != nil {
				return nil, err
			}
		}
		if scales[i], err = b.extremumScale(name, group); err != nil {
			return nil, err
		}
	}
	cmp := "<="
	if name == "greatest" {
		cmp = ">"
	}
	left, err := b.bindFunction(cmp, values[:])
	if err != nil {
		return nil, err
	}
	return b.bindFunction("if", []*Expr{left, scales[0], scales[1]})
}

func (op divisionOperand) scaleExpr() *Expr {
	if op.digits != nil {
		return op.digits
	}
	return makePlan2Int64ConstExprWithType(int64(op.minimum))
}

// Bind a working quotient before constant folding can round either operand.
// Ordinary DECIMAL division keeps its declared type for display. A nested
// quotient derives that type from the input's display scale instead.
func (b *baseBinder) bindExactDivision(x, y *Expr) (*Expr, error) {
	_, trackedX := b.division.display[x]
	_, trackedY := b.division.display[y]
	var declared Type
	if !trackedX && !trackedY {
		if !b.division.working || (!types.T(x.Typ.Id).IsDecimal() && !types.T(y.Typ.Id).IsDecimal()) {
			return nil, nil
		}
		_, _, result, ok := function.ResolveNumericBinaryTypes("/", makeTypeByPlan2Expr(x), makeTypeByPlan2Expr(y), nil)
		if !ok || !result.Oid.IsDecimal() {
			return nil, nil
		}
		declared = makePlan2Type(&result)
	}
	for _, arg := range []*Expr{x, y} {
		if width, _ := exactDecimalDigits(arg.Typ); width == 0 {
			return nil, nil
		}
	}
	left, err := b.prepareDivisionOperand(x)
	if err != nil {
		return nil, err
	}
	right, err := b.prepareDivisionOperand(y)
	if err != nil {
		return nil, err
	}
	lw, ls := exactDecimalDigits(left.value.Typ)
	rw, rs := exactDecimalDigits(right.value.Typ)
	// Reserve 20 of the 76 coefficient digits for a uint64 unless a
	// wide divisor needs more precision to distinguish a value from zero.
	// Account for the actual digits of widened literals such as d/3/5.
	const uint64Scale = 76 - 20
	needed := ls + rw - rs
	if needed > uint64Scale {
		needed = min(needed, ls+coefficientDigits(right.value)-rs)
	}
	limit := min(function.MaxWorkingScale, max(uint64Scale, needed))
	increment := b.divisionIncrement()
	scale := min(limit, function.DecimalDivisionScale(ls, rs, increment))
	width := max(1, lw-ls+rs+scale)
	output := Type{Id: int32(types.T_decimal128), Width: min(function.MaxWorkingScale, width), Scale: scale}
	if width > 38 || lw > 38 || rw > 38 {
		output.Id = int32(types.T_decimal256)
	}
	result, err := bindScaledDivide(b.GetContext(), []*Expr{left.value, right.value}, output, function.WorkingDivideOverload)
	if err != nil {
		return nil, err
	}
	if declared.Id == 0 {
		declared = output
		declared.Scale = min(30, left.display+increment)
	}
	display := divisionDisplay{typ: declared}
	minimum := function.DecimalDivisionScale(left.minimum, right.minimum, increment)
	if minimum < scale {
		digits, err := b.quotientScaleExpr(left.scaleExpr(), right.scaleExpr(), increment)
		if err != nil {
			return nil, err
		}
		// Evaluate only stable conditions twice. Keep column references
		// independent because the optimizer remaps them in place.
		if scalarResultMayChangeWhenRepeated(digits) {
			return nil, moerr.NewNotSupported(b.GetContext(), "volatile condition in mixed-scale decimal division")
		}
		result.GetF().Args = append(result.GetF().Args, DeepCopyExpr(digits))
		display.selectedScale = selectedScale{digits: digits, minimum: minimum}
	}
	result, err = foldBoundFunction(b.GetContext(), b.builder.compCtx.GetProcess(), result, b.builder)
	if err != nil {
		return nil, err
	}
	b.division.remember(result, display)
	return result, nil
}

func (b *baseBinder) quotientScaleExpr(left, right *Expr, increment int32) (*Expr, error) {
	// Resolve a single selector over fixed scales at bind time.
	if left.GetLit() != nil {
		left, right = right, left
	}
	if f := left.GetF(); f != nil && right.GetLit() != nil {
		indexes := controlFlowValueIndexes(f.Func.ObjName, len(f.Args))
		if len(indexes) > 0 && slices.IndexFunc(indexes, func(i int) bool { return f.Args[i].GetLit() == nil }) < 0 {
			args := slices.Clone(f.Args)
			for _, i := range indexes {
				scale := function.DecimalDivisionScale(int32(args[i].GetLit().GetI64Val()), int32(right.GetLit().GetI64Val()), increment)
				args[i] = makePlan2Int64ConstExprWithType(int64(scale))
			}
			return b.bindFunction(f.Func.ObjName, args)
		}
	}
	// Keep one copy of each scale expression even when both inputs vary.
	// Expanding both rounding bounds here would duplicate nested selectors.
	ref := getFunctionObjRef(function.EncodeOverloadID(function.DECIMAL_DIV_SCALE, 0), "_decimal_div_scale")
	return &Expr{
		Typ: Type{Id: int32(types.T_int64), NotNullable: left.Typ.NotNullable && right.Typ.NotNullable},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: ref,
			Args: []*Expr{left, right, makePlan2Int64ConstExprWithType(int64(increment))},
		}},
	}, nil
}

// Resolve the ordinary overload for expressions containing a quotient.
// Numeric inputs use the working value. A conversion to text must see the
// declared scale, even inside a comparison or another numeric expression.
func (b *baseBinder) divisionDisplayType(name string, args []*Expr) (Type, error) {
	if len(b.division.display) == 0 {
		return Type{}, nil
	}
	var visible []types.Type
	for i, arg := range args {
		if d, ok := b.division.display[arg]; ok {
			if visible == nil {
				visible = make([]types.Type, len(args))
				for j, a := range args {
					visible[j] = makeTypeByPlan2Expr(a)
				}
			}
			visible[i] = makeTypeByPlan2Type(d.typ)
		}
	}
	if visible == nil {
		return Type{}, nil
	}
	resolved, err := function.GetFunctionByName(b.GetContext(), name, visible)
	// Some expressions (e.g. BETWEEN) are rewritten by the binder when
	// there is no direct overload. Do not round their operands here.
	if err != nil {
		return Type{}, nil
	}
	if targets, cast := resolved.ShouldDoImplicitTypeCast(); cast {
		for i, target := range targets {
			if i >= len(args) || target.IsNumeric() || target.IsBoolean() || target.Oid == types.T_any {
				continue
			}
			if target.Oid.IsMySQLString() {
				args[i], err = b.visibleDivision(args[i], true)
			} else {
				args[i], err = b.declaredDivision(args[i])
			}
			if err != nil {
				return Type{}, err
			}
		}
	}
	ret := resolved.GetReturnType()
	if ret.Oid == types.T_decimal128 && name == "*" && len(args) == 2 && coefficientDigits(args[0])+coefficientDigits(args[1]) > 38 {
		// Widen the quotient at its working scale. The existing overload
		// will promote its peer, and output keeps the declared scale.
		for i, arg := range args {
			if _, ok := b.division.display[arg]; ok && arg.Typ.Id == int32(types.T_decimal128) {
				target := arg.Typ
				target.Id = int32(types.T_decimal256)
				args[i], err = appendCastBeforeExpr(b.GetContext(), arg, target)
				if err != nil {
					return Type{}, err
				}
				ret = types.New(types.T_decimal256, 65, ret.Scale)
				break
			}
		}
	}
	return makePlan2Type(&ret), nil
}

func (b *baseBinder) bindFuncExprImplByAstExprWithRepeatedLeft(name string, astArgs []tree.Expr, depth int32, repeatedLeft bool) (*plan.Expr, error) {
	return b.bindFuncExprImplByAstExprWithRepeatedOperands(name, astArgs, depth, repeatedLeft, false)
}

func (b *baseBinder) bindFuncExprImplByAstExprWithRepeatedOperands(
	name string,
	astArgs []tree.Expr,
	depth int32,
	repeatedLeft, repeatedRight bool,
) (*plan.Expr, error) {
	return b.bindFuncWithArgs(name, astArgs, depth, repeatedLeft, repeatedRight, nil)
}

func (b *baseBinder) allowInternalIndexBinaryPrefix() bool {
	if b == nil || b.ctx == nil {
		return false
	}
	for _, binding := range b.ctx.bindings {
		if binding != nil && binding.indexBackfillRaw {
			return true
		}
	}
	return false
}

func (b *baseBinder) bindFuncWithArgs(
	name string, astArgs []tree.Expr, depth int32, repeatedLeft, repeatedRight bool, args []*Expr,
) (boundExpr *plan.Expr, bindErr error) {
	if strings.EqualFold(name, "_check_constraint_assert") && len(astArgs) >= 3 {
		return nil, moerr.NewNotSupported(b.GetContext(), "_check_constraint_assert with IGNORE arguments")
	}
	if strings.EqualFold(name, indexBinaryPrefixFuncName) && !b.allowInternalIndexBinaryPrefix() {
		return nil, moerr.NewNotSupported(b.GetContext(), indexBinaryPrefixFuncName)
	}
	zeroScalarRewriteGeneration := uint64(0)
	zeroScalarRetentionGeneration := uint64(0)
	if b.builder != nil {
		zeroScalarRewriteGeneration = b.builder.zeroScalarRewriteGeneration
		zeroScalarRetentionGeneration = b.builder.zeroScalarRetentionGeneration
	}
	var requiredZeroScalarRoots map[int32]struct{}
	builtinResult := false
	defer func() {
		if bindErr != nil || len(requiredZeroScalarRoots) == 0 {
			return
		}
		missing := missingZeroScalarRoots(boundExpr, requiredZeroScalarRoots)
		if len(missing) == 0 {
			return
		}
		if !builtinResult || b.builder == nil || b.builder.zeroScalarRootCtx == nil || b.builder.isPrepareStatement {
			boundExpr = nil
			bindErr = moerr.NewNYI(b.GetContext(), "function with a correlated scalar LIMIT 0 argument may discard its table dependency")
			return
		}
		for _, root := range missing {
			if err := b.builder.retainZeroScalarAuthorizationSources(root, false); err != nil {
				boundExpr, bindErr = nil, err
				return
			}
		}
		b.builder.zeroScalarRetentionGeneration++
	}()
	if (name == "utc_time" || name == "utc_timestamp") && len(astArgs) == 1 {
		if _, ok := astArgs[0].(*tree.NumVal); !ok {
			return nil, invalidUTCFunctionFSPError(b.GetContext(), name)
		}
	}
	isIfNull := name == "ifnull"

	// rewrite some ast Exprs before binding
	switch name {
	case "regexp_instr":
		// MySQL checks a literal return option before NULL propagation. Keep
		// the unsigned magnitude until validation so a large literal cannot wrap.
		if len(astArgs) == 5 || len(astArgs) == 6 {
			if n, negative, ok := integerLiteralMagnitude(astArgs[4]); ok && (n.B0_63 > 1 || (negative && n.B0_63 != 0)) {
				return nil, moerr.NewRegexpReturnOptionError(b.GetContext())
			}
		}
	case "nullif":
		// rewrite 'nullif(expr1, expr2)' to 'case when expr1=expr2 then null else expr1'
		if len(astArgs) != 2 {
			return nil, moerr.NewInvalidArg(b.GetContext(), "nullif need two args", len(astArgs))
		}
		elseExpr := astArgs[0]
		thenExpr := tree.NewNumVal("", "", false, tree.P_null)
		whenExpr := tree.NewComparisonExpr(tree.EQUAL, astArgs[0], astArgs[1])
		astArgs = []tree.Expr{whenExpr, thenExpr, elseExpr}
		name = "case"

	case "ifnull":
		// rewrite 'ifnull(expr1, expr2)' to 'case when isnull(expr1) then expr2 else expr1'
		if len(astArgs) != 2 {
			return nil, moerr.NewInvalidArg(b.GetContext(), "ifnull function need two args", len(astArgs))
		}
		elseExpr := astArgs[0]
		thenExpr := astArgs[1]
		whenExpr := tree.NewIsNullExpr(astArgs[0])
		astArgs = []tree.Expr{whenExpr, thenExpr, elseExpr}
		name = "case"

		//case "extract":
		//	// "extract(year from col_name)"  parser return year as UnresolvedName.
		//	// we must rewrite it to string。 because binder bind UnresolvedName as column name
		//	unit := astArgs[0].(*tree.UnresolvedName).Parts[0]
		//	astArgs[0] = tree.NewNumVal(constant.MakeString(unit), unit, false)

	case "count":
		if b.ctx == nil {
			return nil, moerr.NewInvalidInput(b.GetContext(), "invalid field reference to COUNT")
		}
		// we will rewrite "count(*)" to "starcount(col)"
		// count(*) : astExprs[0].(type) is *tree.NumVal
		// count(col_name) : astExprs[0].(type) is *tree.UnresolvedName
		switch nval := astArgs[0].(type) {
		case *tree.NumVal:
			if nval.String() == "*" {
				if len(b.ctx.bindings) == 0 || len(b.ctx.bindings[0].cols) == 0 {
					// sql: 'select count(*)' without from clause. we do nothing
				} else {
					// sql: 'select count(*) from t1',
					// rewrite count(*) to starcount(col_name)
					name = "starcount"

					astArgs = []tree.Expr{tree.NewNumVal(int64(1), "1", false, tree.P_int64)}
				}
			}
		}

	case "approx_count":
		if b.ctx == nil {
			return nil, moerr.NewInvalidInput(b.GetContext(), "invalid field reference to COUNT")
		}
		name = "count"

	case "trim":
		astArgs = astArgs[1:]
	}

	// bind ast function's args
	if name == "bit_cast" {
		bitCastExpr := astArgs[0].(*tree.BitCastExpr)
		binExpr, err := b.impl.BindExpr(bitCastExpr.Expr, depth, false)
		if err != nil {
			return nil, err
		}

		typ, err := getTypeFromAst(b.GetContext(), bitCastExpr.Type)
		if err != nil {
			return nil, err
		}
		typeExpr := &Expr{
			Typ: typ,
			Expr: &plan.Expr_T{
				T: &plan.TargetType{},
			},
		}

		args = []*Expr{binExpr, typeExpr}
	} else if name == "serial_extract" {
		serialExtractExpr := astArgs[0].(*tree.SerialExtractExpr)

		// 1. bind serial expr
		serialExpr, err := b.impl.BindExpr(serialExtractExpr.SerialExpr, depth, false)
		if err != nil {
			return nil, err
		}

		// 2. bind index expr
		idxExpr, err := b.impl.BindExpr(serialExtractExpr.IndexExpr, depth, false)
		if err != nil {
			return nil, err
		}

		// 3. bind type
		typ, err := getTypeFromAst(b.GetContext(), serialExtractExpr.ResultType)
		if err != nil {
			return nil, err
		}
		typeExpr := &Expr{
			Typ: typ,
			Expr: &plan.Expr_T{
				T: &plan.TargetType{},
			},
		}

		// 4. return [serialExpr, idxExpr, typeExpr]. Used in list_builtIn.go
		args = []*Expr{serialExpr, idxExpr, typeExpr}
	} else if args == nil {
		// A scalar consumes working values even when its own result is
		// materialized. Aggregate inputs follow bindAggregateCall instead.
		working := b.division.working
		workingArgs := working || !function.GetFunctionIsAggregateByName(name)
		args = make([]*Expr, len(astArgs))
		var functionContext numericFunctionContext
		hasFunctionContext := false
		if b.numericFunctionTarget {
			functionContext, hasFunctionContext = b.resolveNumericFunctionArgs(
				name, astArgs, depth, b.numericAstColumnResolver(), b.numericParamType,
			)
		}
		for idx, arg := range astArgs {
			// The CASE lowering of IFNULL binds its source twice. Reuse the
			// first binding via COALESCE when repeating it could execute a
			// subquery or a volatile call twice, including inside a UDF argument.
			if isIfNull && idx == 2 {
				cond := args[0].GetF()
				if cond.GetFunc().GetObjName() == "isnull" && exprMayChangeWhenRepeated(cond.Args[0]) {
					name, isIfNull = "coalesce", false
					args = []*Expr{cond.Args[0], args[1]}
					astArgs = []tree.Expr{astArgs[2], astArgs[1]}
					break
				}
			}
			paramType := b.numericParamType
			subqueryTarget := b.numericSubqueryTarget
			if paramType != nil && numericFunctionHasSelectiveContext(name) &&
				!numericFunctionArgKeepsContext(name, idx, len(astArgs)) {
				b.numericParamType = nil
				b.numericSubqueryTarget = nil
			} else if paramType != nil && hasFunctionContext {
				if functionContext.dynamic[idx] &&
					makeTypeByPlan2Type(functionContext.argTypes[idx]).IsNumeric() {
					argTarget := functionContext.argTypes[idx]
					b.numericParamType = &argTarget
					b.numericSubqueryTarget = &argTarget
				} else {
					b.numericParamType = nil
					b.numericSubqueryTarget = nil
				}
			} else if paramType != nil && !isNumericContextFunction(name) &&
				!numericFunctionHasSelectiveContext(name) {
				// A function outside the explicit domain-preserving metadata must
				// resolve its arguments independently of the assignment target.
				b.numericParamType = nil
				b.numericSubqueryTarget = nil
			}
			var expr *Expr
			var err error
			b.division.working = workingArgs
			switch {
			case idx == 0 && (name == "if" || name == "iff"):
				// IF evaluates DECIMAL truth directly, without a comparison vector.
				expr, err = b.bindTruthOperand(arg, depth, false)
			case booleanFunctionOperand(name, idx, len(astArgs)):
				expr, err = b.BindPredicate(arg, depth, false)
			default:
				expr, err = b.impl.BindExpr(arg, depth, false)
			}
			b.division.working = working
			b.numericParamType = paramType
			b.numericSubqueryTarget = subqueryTarget
			if err != nil {
				return nil, err
			}
			args[idx] = expr
			if b.builder != nil && ((idx == 0 && repeatedLeft) || (idx == 1 && repeatedRight)) &&
				b.builder.expressionHasVaryingScalarSubquery(expr) {
				return nil, moerr.NewNYI(b.GetContext(), "repeated correlated scalar operand may vary")
			}
		}
	}
	if b.builder != nil && b.builder.queryPublication != nil {
		switch name {
		case "and", "or", "xor", "not", "unary_mark":
			for _, arg := range args {
				if err := b.validateQueryPublicationTruthOperand(b.GetContext(), arg); err != nil {
					return nil, err
				}
			}
		}
	}

	requiredZeroScalarRoots = zeroScalarSubqueryRoots(b.builder, args)
	// An all-NULL conditional has a string result in MySQL. Without a type
	// witness overload resolution otherwise picks the first numeric overload.
	valueIndexes := controlFlowValueIndexes(name, len(args))
	allUntypedNull := len(valueIndexes) != 0
	for _, index := range valueIndexes {
		lit := args[index].GetLit()
		if lit == nil || !lit.Isnull || args[index].Typ.Id != int32(types.T_any) {
			allUntypedNull = false
			break
		}
	}
	if allUntypedNull {
		typ := types.T_text.ToType()
		args[valueIndexes[0]].Typ = makePlan2Type(&typ)
	}
	// Check converted constants before a NULL subject can skip the matcher.
	// Reuse the integer conversion for signed, decimal and quoted constants.
	if name == "regexp_instr" && (len(args) == 5 || len(args) == 6) {
		if option, null, ok := resolveDecimalRoundingDigits(b.GetContext(), args[4], b.builder); ok && !null && option != 0 && option != 1 {
			return nil, moerr.NewRegexpReturnOptionError(b.GetContext())
		}
	}
	b.bindEnumVariableTypes(args)
	var err error
	// Boolean arithmetic has integer results. Preserve the native boolean
	// domain for logical operators and predicates.
	if (name == "unary_minus" && len(args) == 1 && args[0].Typ.Id == int32(types.T_bool)) ||
		((name == "+" || name == "-" || name == "*") && len(args) == 2 && args[0].Typ.Id == int32(types.T_bool) && args[1].Typ.Id == int32(types.T_bool)) {
		for i, arg := range args {
			args[i], err = appendCastBeforeExpr(b.GetContext(), arg, Type{Id: int32(types.T_int64), NotNullable: arg.Typ.NotNullable})
			if err != nil {
				return nil, err
			}
		}
	}
	args, err = b.bindSpecialScalarArgs(name, astArgs, args)
	if err != nil {
		return nil, err
	}
	if b.numericParamType != nil {
		args, err = b.resolvePreparedNumericArgs(name, args)
		if err != nil {
			return nil, err
		}
	}
	args, err = b.useStoredMySQLSpecialTypesForNumericContractWithProvenance(b.GetContext(), name, args)
	if err != nil {
		return nil, err
	}
	if name == "between" {
		name, args, err = b.bindRangeComparison(args)
	} else {
		args, err = rewriteEnumTextComparison(b.GetContext(), name, args, b.ctx, b.builder)
	}
	if err != nil {
		return nil, err
	}
	if name == "like" && len(astArgs) >= 2 && (len(args) == 2 || len(args) == 3) && isCharacterStringType(args[0].Typ.Id) && isCharacterStringType(args[1].Typ.Id) {
		collation, err := b.like0900Collation(astArgs[0], astArgs[1], args[0])
		if err != nil {
			return nil, err
		}
		switch collation {
		case "utf8mb4_0900_ai_ci", "utf8mb4_0900_as_cs":
			name = "_unicode_ci_like"
			if len(args) == 2 {
				args = append(args, makePlan2StringConstExprWithType("\\"))
			}
			args = append(args, makePlan2BoolConstExprWithType(collation == "utf8mb4_0900_as_cs"))
		}
	}
	if name == "like" && len(args) >= 2 && args[0].Typ.EnumEncoding == unicodeCILiteralCollation {
		// Keep the Unicode predicate out of byte-prefix rewrites. The released
		// two-argument _unicode_ci_like overload retains its original behavior.
		name = "_unicode_ci_like"
		if len(args) == 2 {
			args = []*Expr{args[0], args[1], makePlan2StringConstExprWithType("\\")}
		}
	}
	// Resolving the subject after ENUM conversion keeps plain literals out
	// of the display cast, which would discard their connection collation.
	switch name {
	case "like", "reg_match", "not_reg_match":
		if len(args) >= 2 && enumPlainTextLiteral(args[0]) && enumPlainTextLiteral(args[1]) &&
			args[0].Typ.EnumEncoding == 0 && args[1].Typ.EnumEncoding == 0 &&
			b.connectionStringCollation() == types.CharsetUTF8 {
			args[0] = DeepCopyExpr(args[0])
			args[0].Typ.EnumEncoding = uint32(types.CharsetUTF8)
		}
	}
	if err = b.bindOrdinaryVariableStringComparison(name, args); err != nil {
		return nil, err
	}
	//promote interval expr rewrite here
	if name == "interval" {
		if len(astArgs) == 2 {
			//interval expr like 'interval 5 day'
			if _, ok := astArgs[1].(*tree.TimeUnitExpr); ok {
				if b.builder != nil && b.builder.zeroScalarRewriteGeneration != zeroScalarRewriteGeneration {
					return nil, moerr.NewNYI(b.GetContext(), "function with a nested correlated scalar LIMIT 0 argument may discard its table dependency")
				}
				// rewrite interval function to ListExpr, and return directly
				return &plan.Expr{
					Typ: plan.Type{
						Id: int32(types.T_interval),
					},
					Expr: &plan.Expr_List{
						List: &plan.ExprList{
							List: args,
						},
					},
				}, nil
			}
		}
	}
	if name == "name_const" {
		if !validNameConstNameAst(astArgs) ||
			!validNameConstValueAst(astArgs, b.allowCanonicalNameConstValueCast) {
			return nil, moerr.NewInvalidArg(b.GetContext(), "NAME_CONST", "")
		}
		if err := validateNameConstArgs(
			b.GetContext(),
			args,
			b.allowCanonicalNameConstValueCast,
		); err != nil {
			return nil, err
		}
	}

	if b.builder != nil {
		if name == "/" && len(args) == 2 && b.builder.queryPublication == nil {
			if q, err := b.bindExactDivision(args[0], args[1]); err != nil || q != nil {
				builtinResult = true
				return q, err
			}
		}
		inputs := b.divisionInputs(name, args, valueIndexes)
		display, err := b.divisionDisplayType(name, args)
		if err != nil {
			return nil, err
		}
		var e *Expr
		if name == "*" && inputs != nil && b.division.working && b.builder.queryPublication == nil {
			// The ordinary product caps the fractional scale. Preserve the
			// coefficient before folding, just as for a working quotient.
			e, err = bindFuncExprImplByPlanExpr(b.GetContext(), name, args, b.builder)
			if err != nil {
				return nil, err
			}
			if types.T(e.Typ.Id).IsDecimal() {
				if display.Id == 0 {
					display = e.Typ
				}
				scale := inputs[0].Typ.Scale + inputs[1].Typ.Scale
				if scale > e.Typ.Scale && scale <= e.Typ.Width {
					e.Typ.Scale = scale
				}
			}
			e, err = foldBoundFunction(b.GetContext(), b.builder.compCtx.GetProcess(), e, b.builder)
		} else {
			e, err = b.bindFunction(name, args)
		}
		if err == nil {
			// Do not expose the quotient's guard digits when the requested
			// precision exceeds its declared scale.
			if (name == "round" || name == "truncate") && len(args) > 0 && types.T(e.Typ.Id).IsDecimal() {
				if saved, ok := b.division.display[args[0]]; ok {
					typ := saved.typ
					if len(astArgs) == 1 {
						typ.Scale = 0
					} else if len(astArgs) == 2 {
						if digits, negative, literal := integerLiteralMagnitude(astArgs[1]); literal {
							if negative {
								typ.Scale = 0
							} else {
								typ.Scale = int32(min(uint64(typ.Scale), digits.B0_63))
							}
						}
					}
					if e.Typ.Scale > typ.Scale {
						builtinResult = true
						return appendCastBeforeExpr(b.GetContext(), e, typ)
					}
				}
			}
			if types.T(e.Typ.Id).IsDecimal() {
				if inputs != nil && e.GetF().GetFunc().GetObjName() == name {
					if display.Id == 0 {
						display = e.Typ
					}
					// IFNULL is lowered to CASE but renders at its common scale.
					render := !isIfNull && (name == "if" || name == "iff" || name == "case")
					b.division.remember(e, divisionDisplay{typ: display, inputs: inputs, renderArms: render})
				} else if types.T(display.Id).IsDecimal() && e.Typ.Scale >= display.Scale {
					b.division.remember(e, divisionDisplay{typ: display})
				}
			}
			if isIfNull {
				e.Typ.NotNullable = args[1].Typ.NotNullable || args[2].Typ.NotNullable
			}
			builtinResult = true
			return e, nil
		}
		if b.builder.queryPublication != nil || !strings.Contains(err.Error(), "not supported") {
			return nil, err
		}
	} else {
		// return bindFuncExprImplByPlanExpr(b.GetContext(), name, args)
		// first look for builtin func
		builtinExpr, err := BindFuncExprImplByPlanExpr(b.GetContext(), name, args)
		if err == nil {
			if isIfNull {
				builtinExpr.Typ.NotNullable = args[1].Typ.NotNullable || args[2].Typ.NotNullable
			}
			builtinResult = true
			return builtinExpr, nil
		}
		if !strings.Contains(err.Error(), "not supported") {
			return nil, err
		}
	}

	// not a builtin func, look to resolve udf
	if b.builder == nil || b.builder.roleRuleRowLocalWrite {
		return nil, moerr.NewInvalidInputf(
			b.GetContext(),
			"function '%s' is not allowed in this expression",
			name,
		)
	}
	cmpCtx := b.builder.compCtx
	udf, err := cmpCtx.ResolveUdf(name, args)
	if err != nil {
		return nil, err
	}
	if (b.builder.zeroScalarRewriteGeneration != zeroScalarRewriteGeneration ||
		b.builder.zeroScalarRetentionGeneration != zeroScalarRetentionGeneration) && !isIdentitySQLUDF(udf, len(args)) {
		// This branch cannot reliably prove which sources survive SQL UDF
		// expansion across independent set-operation bind contexts, so keep
		// every such call fail-closed rather than risk dropping an auth source.
		return nil, moerr.NewNYI(b.GetContext(), "SQL UDF with a pre-flattened correlated scalar LIMIT 0 argument")
	}
	return bindFuncExprImplUdf(b, name, udf, astArgs, args, depth)
}

func booleanFunctionOperand(name string, index, count int) bool {
	switch name {
	case "and", "or", "xor", "not", "istrue", "isnottrue", "isfalse", "isnotfalse":
		return true
	case "case":
		return index < count-1 && index%2 == 0
	default:
		return false
	}
}

func (b *baseBinder) resolvePreparedNumericArgs(name string, args []*Expr) ([]*Expr, error) {
	// Typed operands go through ordinary overload resolution. Casting them
	// here as well hides the declared scale of a working quotient and can
	// cause the second pass to infer precision from a synthesized cast.
	if len(args) != 2 || (args[0].Typ.Id != int32(types.T_any) && args[1].Typ.Id != int32(types.T_any)) {
		return args, nil
	}

	left, right, _, ok := function.ResolveNumericBinaryTypes(
		name,
		makeTypeByPlan2Expr(args[0]),
		makeTypeByPlan2Expr(args[1]),
		nil,
	)
	if !ok {
		return args, nil
	}

	targets := []types.Type{left, right}
	for i := range args {
		if makeTypeByPlan2Expr(args[i]).Eq(targets[i]) {
			continue
		}
		cast, err := appendCastBeforeExpr(b.GetContext(), args[i], makePlan2Type(&targets[i]))
		if err != nil {
			return nil, err
		}
		args[i] = cast
	}
	return args, nil
}

func isIdentitySQLUDF(udf *function.Udf, argCount int) bool {
	if udf == nil || udf.Language != string(tree.SQL) || argCount != 1 {
		return false
	}
	body := strings.ToLower(strings.Join(strings.Fields(udf.Body), " "))
	return body == "$1"
}

// A UDF may ignore or rewrite one of its already-bound arguments. Do not
// allow a subquery optimization selected while binding such an argument to
// rely on the argument's original source surviving SQL UDF expansion.
func markSubquerySourcesUnsafe(builder *QueryBuilder, args []*plan.Expr) bool {
	if builder == nil {
		return false
	}
	containsZeroScalarRewrite := false
	for _, arg := range args {
		if arg == nil {
			continue
		}
		_ = visitPlanExprTree(arg, func(expr *plan.Expr) error {
			sub := expr.GetSub()
			if sub != nil && sub.NodeId >= 0 && int(sub.NodeId) < len(builder.ctxByNode) {
				rootCtx := builder.ctxByNode[sub.NodeId]
				if rootCtx != nil {
					seen := make(map[*BindContext]struct{})
					for _, candidateCtx := range builder.ctxByNode {
						if candidateCtx == nil || !bindContextWithinZeroScalarArgument(candidateCtx, rootCtx) {
							continue
						}
						if _, ok := seen[candidateCtx]; ok {
							continue
						}
						seen[candidateCtx] = struct{}{}
						containsZeroScalarRewrite = containsZeroScalarRewrite || candidateCtx.zeroScalarRewriteInPlan
						if candidateCtx.zeroScalarRootSourceSafe {
							candidate := &plan.SubqueryRef{
								NodeId:  candidateCtx.zeroScalarRootNodeID,
								Typ:     plan.SubqueryRef_SCALAR,
								RowSize: int32(len(candidateCtx.results)),
							}
							_, eligible := builder.emptyCorrelatedScalarScan(candidateCtx.zeroScalarRootNodeID, candidate, candidateCtx)
							containsZeroScalarRewrite = containsZeroScalarRewrite || eligible
						}
						candidateCtx.zeroScalarRootSourceSafe = false
					}
				}
			}
			return nil
		})
	}
	return containsZeroScalarRewrite
}

func bindContextWithinZeroScalarArgument(ctx, argumentRoot *BindContext) bool {
	for ancestor := ctx; ancestor != nil; ancestor = ancestor.parent {
		if ancestor == argumentRoot {
			return true
		}
	}
	return false
}

func zeroScalarSubqueryRoots(builder *QueryBuilder, args []*plan.Expr) map[int32]struct{} {
	if builder == nil || !builder.hasZeroScalarSourceCandidate || len(args) == 0 {
		return nil
	}
	var roots map[int32]struct{}
	for _, arg := range args {
		_ = visitExecutablePlanExprTree(arg, func(expr *plan.Expr) error {
			sub := expr.GetSub()
			if sub == nil || sub.Typ != plan.SubqueryRef_SCALAR || sub.Child != nil ||
				sub.NodeId < 0 || int(sub.NodeId) >= len(builder.ctxByNode) {
				return nil
			}
			ctx := builder.ctxByNode[sub.NodeId]
			if ctx != nil && ctx.zeroScalarRootSourceSafe {
				if _, eligible := builder.emptyCorrelatedScalarScan(sub.NodeId, sub, ctx); eligible {
					if roots == nil {
						roots = make(map[int32]struct{})
					}
					roots[sub.NodeId] = struct{}{}
				}
			}
			return nil
		})
	}
	return roots
}

func missingZeroScalarRoots(expr *plan.Expr, required map[int32]struct{}) []int32 {
	if len(required) == 0 {
		return nil
	}
	retained := make(map[int32]struct{}, len(required))
	_ = visitExecutablePlanExprTree(expr, func(candidate *plan.Expr) error {
		if sub := candidate.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR {
			if _, ok := required[sub.NodeId]; ok {
				retained[sub.NodeId] = struct{}{}
			}
		}
		return nil
	})
	var missing []int32
	for root := range required {
		if _, ok := retained[root]; !ok {
			missing = append(missing, root)
		}
	}
	slices.Sort(missing)
	return missing
}

func visitExecutablePlanExprTree(root *plan.Expr, visit func(*plan.Expr) error) error {
	var local [16]*plan.Expr
	pending := append(local[:0], root)
	for len(pending) > 0 {
		expr := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if expr == nil {
			continue
		}
		if err := visit(expr); err != nil {
			return err
		}
		if window := expr.GetW(); window != nil {
			for i := len(window.OrderBy) - 1; i >= 0; i-- {
				if window.OrderBy[i] != nil {
					pending = append(pending, window.OrderBy[i].Expr)
				}
			}
			for i := len(window.PartitionBy) - 1; i >= 0; i-- {
				pending = append(pending, window.PartitionBy[i])
			}
			pending = append(pending, window.WindowFunc)
		}
		if sub := expr.GetSub(); sub != nil {
			pending = append(pending, sub.Child)
		}
		children := scalarExprChildren(expr)
		for i := len(children) - 1; i >= 0; i-- {
			pending = append(pending, children[i])
		}
	}
	return nil
}

func visitPlanExprTree(root *plan.Expr, visit func(*plan.Expr) error) error {
	var local [16]*plan.Expr
	pending := append(local[:0], root)
	for len(pending) > 0 {
		expr := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if expr == nil {
			continue
		}
		if err := visit(expr); err != nil {
			return err
		}
		if window := expr.GetW(); window != nil {
			if window.Frame != nil {
				if window.Frame.End != nil {
					pending = append(pending, window.Frame.End.Val)
				}
				if window.Frame.Start != nil {
					pending = append(pending, window.Frame.Start.Val)
				}
			}
			for i := len(window.OrderBy) - 1; i >= 0; i-- {
				if window.OrderBy[i] != nil {
					pending = append(pending, window.OrderBy[i].Expr)
				}
			}
			for i := len(window.PartitionBy) - 1; i >= 0; i-- {
				pending = append(pending, window.PartitionBy[i])
			}
			pending = append(pending, window.WindowFunc)
		}
		if sub := expr.GetSub(); sub != nil {
			pending = append(pending, sub.Child)
		}
		children := scalarExprChildren(expr)
		for i := len(children) - 1; i >= 0; i-- {
			pending = append(pending, children[i])
		}
		if literal := expr.GetLit(); literal != nil {
			pending = append(pending, literal.Src)
		}
	}
	return nil
}

func bindFuncExprImplUdf(
	b *baseBinder,
	name string,
	udf *function.Udf,
	astArgs []tree.Expr,
	boundArgs []*plan.Expr,
	depth int32,
) (*plan.Expr, error) {
	if udf == nil {
		return nil, moerr.NewNotSupportedf(b.GetContext(), "function '%s'", name)
	}
	if !isIdentitySQLUDF(udf, len(boundArgs)) && markSubquerySourcesUnsafe(b.builder, boundArgs) {
		return nil, moerr.NewNYI(b.GetContext(), "SQL UDF with a pre-flattened correlated scalar LIMIT 0 argument")
	}
	if b.builder != nil {
		b.builder.udfResolutionCount++
		b.builder.udfExpansionDepth++
		defer func() { b.builder.udfExpansionDepth-- }()
	}

	switch udf.Language {
	case string(tree.SQL):
		// Expansion or a later rewrite can remove an argument entirely.
		// Authorize its sources independently of runtime demand.
		if b.builder != nil {
			for _, arg := range boundArgs {
				if err := visitPlanExprTree(arg, func(e *plan.Expr) error {
					if sub := e.GetSub(); sub != nil {
						return b.builder.retainZeroScalarAuthorizationSources(sub.NodeId, false)
					}
					return nil
				}); err != nil {
					return nil, err
				}
			}
		}
		parserSQLMode := "PIPES_AS_CONCAT"
		if udf.SQLMode != nil {
			parserSQLMode = *udf.SQLMode
		}
		sql, udfArgs := b.expandSQLUdfArguments(udf.Body, boundArgs, parserSQLMode)
		restoreUdfArgs := b.pushSQLUdfArguments(udfArgs)
		defer restoreUdfArgs()
		// A SQL UDF body may be either a SELECT statement or an expression.
		// Parse the body first so SELECT in an expression literal or identifier
		// does not make us treat that expression as a statement.
		substmts, paramCount, parseErr := mysqlparser.ParseWithSQLModeAndParamCount(b.GetContext(), sql, 1, parserSQLMode)
		if parseErr == nil && paramCount != 0 {
			for _, stmt := range substmts {
				stmt.Free()
			}
			return nil, moerr.NewInvalidInput(b.GetContext(), "parameter markers are not allowed in SQL function bodies")
		}
		isSelect := false
		if parseErr == nil && len(substmts) == 1 {
			_, isSelect = substmts[0].(*tree.Select)
		}

		var (
			expr *plan.Expr
			err  error
		)

		if !isSelect {
			for _, stmt := range substmts {
				stmt.Free()
			}
			sql = "select " + sql
			substmts, paramCount, err := mysqlparser.ParseWithSQLModeAndParamCount(b.GetContext(), sql, 1, parserSQLMode)
			if err != nil {
				return nil, err
			}
			defer func() {
				for _, stmt := range substmts {
					stmt.Free()
				}
			}()
			if paramCount != 0 {
				return nil, moerr.NewInvalidInput(b.GetContext(), "parameter markers are not allowed in SQL function bodies")
			}
			expr, err = b.impl.BindExpr(substmts[0].(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr, depth, false)
			if err != nil {
				return nil, err
			}
		} else {
			defer func() {
				for _, stmt := range substmts {
					stmt.Free()
				}
			}()
			subquery := tree.NewSubquery(substmts[0], false)
			expr, err = b.impl.BindSubquery(subquery, false)
			if err != nil {
				return nil, err
			}
		}
		return b.evaluateUnusedSQLUDFArgs(boundArgs, udfArgs, expr)
	case string(tree.PYTHON):
		expr, err := b.bindPythonUdf(udf, astArgs, depth)
		if err != nil {
			return nil, err
		}
		return expr, nil
	default:
		return nil, moerr.NewInvalidArg(b.GetContext(), "function language", udf.Language)
	}
}

// Use a single searched CASE so neither the body nor an omitted argument
// is duplicated. IS NULL is total, so its IS NOT NULL test demands the
// expression without suppressing the body for NULL or an empty scalar.
func (b *baseBinder) evaluateUnusedSQLUDFArgs(args []*plan.Expr, markers map[string]*plan.Expr, body *plan.Expr) (*plan.Expr, error) {
	if len(markers) == len(args) {
		return body, nil
	}
	used := make(map[*plan.Expr]struct{}, len(markers))
	for _, arg := range markers {
		used[arg] = struct{}{}
	}
	var guard *plan.Expr
	for _, arg := range args {
		if _, ok := used[arg]; ok || arg.GetLit() != nil || arg.GetCol() != nil || arg.GetCorr() != nil || arg.GetP() != nil {
			continue
		}
		test, err := BindFuncExprImplByPlanExpr(b.GetContext(), "isnull", []*plan.Expr{arg})
		if err != nil {
			return nil, err
		}
		test, err = BindFuncExprImplByPlanExpr(b.GetContext(), "isnotnull", []*plan.Expr{test})
		if err != nil {
			return nil, err
		}
		if guard == nil {
			guard = test
		} else {
			guard, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{guard, test})
			if err != nil {
				return nil, err
			}
		}
	}
	if guard == nil {
		return body, nil
	}
	// There is only one possible value. General CASE reconciliation
	// can change its type or reject it (for example a vector result).
	switch types.T(body.Typ.Id) {
	case types.T_any:
		// A bare NULL has no physical type. Use the same type as an
		// all-NULL conditional, without changing the caller's expression.
		body = DeepCopyExpr(body)
		body.Typ.Id = int32(types.T_text)
	case types.T_tuple, types.T_interval:
		return nil, moerr.NewInvalidInput(b.GetContext(), "SQL UDF body must return a scalar value")
	}
	return &plan.Expr{
		Typ: body.Typ,
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: getFunctionObjRef(function.SQLUDFGuardID, "case"),
			Args: []*plan.Expr{guard, body},
		}},
	}, nil
}

// Only inspect the unwrapped body for metadata. Execution still needs the guard.
func sqlUDFGuardBody(expr *plan.Expr) *plan.Expr {
	for expr.GetF().GetFunc().GetObj() == function.SQLUDFGuardID && len(expr.GetF().Args) == 2 {
		expr = expr.GetF().Args[1]
	}
	return expr
}

// expandSQLUdfArguments replaces each $n parameter with an identifier that is
// provably absent from the original UDF body. The identifier is resolved from
// sqlUdfArgs while the parsed body is bound, so a column argument keeps its
// outer-query identity even when an inner table exposes a column with the same
// name. Checking the entire body (including quotes and comments) is deliberately
// conservative: absence from the raw text guarantees that no user-authored
// identifier in the parsed tree can be captured by the marker.
func (b *baseBinder) expandSQLUdfArguments(sql string, args []*plan.Expr, sqlMode string) (string, map[string]*plan.Expr) {
	if len(args) == 0 {
		return sql, nil
	}

	var callID uint64
	if b.builder != nil {
		b.builder.nextSQLUdfCallID++
		callID = b.builder.nextSQLUdfCallID
	}

	markers := make(map[string]*plan.Expr, len(args))
	markerByOrdinal := make(map[int]string, len(args))
	foldedBody := strings.ToLower(sql)
	markerForOrdinal := func(ordinal int) string {
		if name, ok := markerByOrdinal[ordinal]; ok {
			return "`" + name + "`"
		}

		baseName := fmt.Sprintf("__mo_sql_udf_%d_arg_%d", callID, ordinal)
		name := baseName
		for collisionID := uint64(1); strings.Contains(foldedBody, name); collisionID++ {
			name = fmt.Sprintf("%s_%d", baseName, collisionID)
		}
		markerByOrdinal[ordinal] = name
		markers[name] = args[ordinal-1]
		return "`" + name + "`"
	}
	rewritten := replaceSQLUdfArgMarkers(sql, len(args), sqlMode, markerForOrdinal)
	return rewritten, markers
}

func replaceSQLUdfArgMarkers(sql string, argCount int, sqlMode string, markerForOrdinal func(int) string) string {
	scanner := mysqlparser.NewScannerWithSQLMode(
		dialect.MYSQL,
		sql,
		mysqlparser.ParseSQLModeFlags(sqlMode),
	)
	defer mysqlparser.PutScanner(scanner)

	var result strings.Builder
	result.Grow(len(sql))
	written := 0
	for {
		token, value := scanner.Scan()
		if token == 0 || token == mysqlparser.LEX_ERROR {
			break
		}
		if token != mysqlparser.ID || len(value) < 2 || value[0] != '$' {
			continue
		}

		ordinal, err := strconv.Atoi(value[1:])
		if err != nil || ordinal < 1 || ordinal > argCount {
			continue
		}

		// ID tokens are returned byte-for-byte from the source, so their start is
		// the scanner's current byte offset minus the token length.
		start := scanner.Pos - len(value)
		result.WriteString(sql[written:start])
		result.WriteString(markerForOrdinal(ordinal))
		written = scanner.Pos
	}

	result.WriteString(sql[written:])
	return result.String()
}

func (b *baseBinder) pushSQLUdfArguments(args map[string]*plan.Expr) func() {
	if b.ctx == nil || len(args) == 0 {
		return func() {}
	}

	previous := b.ctx.sqlUdfArgs
	b.ctx.sqlUdfArgs = args
	return func() {
		b.ctx.sqlUdfArgs = previous
	}
}

func (b *baseBinder) bindSQLUdfArgument(name *tree.UnresolvedName) (*plan.Expr, bool) {
	if b.ctx == nil || name.NumParts != 1 {
		return nil, false
	}

	argName := name.ColName()
	depth := int32(0)
	for ctx := b.ctx; ctx != nil; ctx = ctx.parent {
		if arg, ok := ctx.sqlUdfArgs[argName]; ok {
			expr, correlated := correlateBoundExpr(arg, depth)
			if correlated {
				for inner := b.ctx; inner != nil && inner != ctx; inner = inner.parent {
					inner.isCorrelated = true
				}
			}
			return expr, true
		}
		depth++
	}
	return nil, false
}

func correlateBoundExpr(arg *plan.Expr, depth int32) (*plan.Expr, bool) {
	expr := DeepCopyExpr(arg)
	correlated := false

	_ = visitPlanExprTree(expr, func(current *plan.Expr) error {
		switch item := current.Expr.(type) {
		case *plan.Expr_Col:
			if depth > 0 {
				current.Expr = &plan.Expr_Corr{Corr: &plan.CorrColRef{
					RelPos: item.Col.RelPos,
					ColPos: item.Col.ColPos,
					Depth:  depth,
				}}
				correlated = true
			}
		case *plan.Expr_Corr:
			item.Corr.Depth += depth
			correlated = true
		}
		return nil
	})
	return expr, correlated
}

func (b *baseBinder) bindPythonUdf(udf *function.Udf, astArgs []tree.Expr, depth int32) (*plan.Expr, error) {
	args := make([]*Expr, 2*len(astArgs)+2)

	// python udf self info and query context
	args[0] = udf.GetPlanExpr()

	// bind ast function's args
	for idx, arg := range astArgs {
		expr, err := b.impl.BindExpr(arg, depth, false)
		if err != nil {
			return nil, err
		}
		args[idx+1] = expr
	}

	// function args
	fArgTypes := udf.GetArgsPlanType()
	for i, t := range fArgTypes {
		args[len(astArgs)+i+1] = &Expr{Typ: *t}
	}

	// function ret
	fRetType := udf.GetRetPlanType()
	args[2*len(astArgs)+1] = &Expr{Typ: *fRetType}

	return BindFuncExprImplByPlanExpr(b.GetContext(), "python_user_defined_function", args)
}

func bindFuncExprAndConstFold(ctx context.Context, proc *process.Process, name string, args []*Expr) (*plan.Expr, error) {
	return bindFuncExprAndConstFoldMode(ctx, proc, name, args, nil, nil)
}

func bindFuncExprAndConstFoldMode(ctx context.Context, proc *process.Process, name string, args []*Expr, builder *QueryBuilder, bindCtx *BindContext) (*plan.Expr, error) {
	// A binary or legacy operand can win a collated range. The string
	// operator handles row and NULL bounds directly. Keep it intact so
	// splitting the predicate cannot evaluate the subject twice.
	bytewiseRange := name == "between" && hasRangeCollation(args)
	retExpr, err := bindFuncExprImplByPlanExprWithProc(ctx, proc, name, args, builder, bindCtx)
	if err != nil || bytewiseRange {
		return retExpr, err
	}
	return foldBoundFunction(ctx, proc, retExpr, builder)
}

// Apply the same folding rules after ordinary overload resolution and after
// setting a working decimal scale. This also folds casts inside operands.
func foldBoundFunction(ctx context.Context, proc *process.Process, retExpr *Expr, builder *QueryBuilder) (*Expr, error) {
	validationOnly := builder != nil && builder.odkuValidationParams != nil
	// Source authorization consumes only bound object identities. Evaluating a
	// stored expression here could perform work or side effects before admission.
	if defines.IsAuthorizationViewBinding(ctx) {
		return retExpr, nil
	}

	switch retExpr.GetF().GetFunc().GetObjName() {
	case "nth_value":
		if err := validateNthValueArgs(ctx, proc, retExpr.GetF().Args); err != nil {
			return nil, err
		}

	case "+", "-", "*", "/", "div", "%", "mod", "unary_minus", "unary_plus", "unary_tilde", "cast", "serial", "serial_full":
		if proc != nil && !validationOnly {
			tmpexpr, _ := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(retExpr), proc, false, true)
			if tmpexpr != nil {
				retExpr = tmpexpr
			}
		}

	case "name_const":
		if proc == nil {
			return nil, moerr.NewInvalidInput(ctx, "can't use name_const without proc")
		}
		if err := foldNameConstArgs(ctx, proc, retExpr.GetF().Args); err != nil {
			return nil, err
		}

	case "between":
		if validationOnly {
			break
		}
		// Collation keys support per-row and NULL bounds. Keep the subject
		// single-evaluation even when a bound is not a sortable constant.
		switch retExpr.GetF().Args[0].GetF().GetFunc().GetObjName() {
		case "_unicode_ci_key", "_enum_general_ci_key", "_collation_utf8_bin_key":
			return retExpr, nil
		}
		if proc == nil {
			goto between_fallback
		}

		fnArgs := retExpr.GetF().Args

		arg1, err := ConstantFold(batch.EmptyForConstFoldBatch, fnArgs[1], proc, false, true)
		if err != nil {
			goto between_fallback
		}
		fnArgs[1] = arg1

		lit0 := arg1.GetLit()
		if arg1.Typ.Id == int32(types.T_any) || lit0 == nil {
			if !containsDynamicParam(arg1) {
				goto between_fallback
			}
		}

		arg2, err := ConstantFold(batch.EmptyForConstFoldBatch, fnArgs[2], proc, false, true)
		if err != nil {
			goto between_fallback
		}
		fnArgs[2] = arg2

		lit1 := arg2.GetLit()
		if arg2.Typ.Id == int32(types.T_any) || lit1 == nil {
			if !containsDynamicParam(arg2) {
				goto between_fallback
			}
		}

		rangeCheckFn, _ := BindFuncExprImplByPlanExpr(ctx, "<=", []*plan.Expr{arg1, arg2})
		rangeCheckRes, _ := ConstantFold(batch.EmptyForConstFoldBatch, rangeCheckFn, proc, false, true)
		rangeCheckVal := rangeCheckRes.GetLit()
		if rangeCheckVal == nil || !rangeCheckVal.GetBval() {
			if !containsDynamicParam(arg1) && !containsDynamicParam(arg2) {
				goto between_fallback
			}
		}

		retExpr, _ = ConstantFold(batch.EmptyForConstFoldBatch, retExpr, proc, false, true)

	case "in_range":
		if proc == nil {
			return nil, moerr.NewInvalidInput(ctx, "can't use in_range without proc")
		}

		fnArgs := retExpr.GetF().Args

		arg3, err := ConstantFold(batch.EmptyForConstFoldBatch, fnArgs[3], proc, false, true)
		if err != nil {
			return nil, err
		}
		fnArgs[3] = arg3

		flagLit := arg3.GetLit()
		if arg3.Typ.Id != int32(types.T_uint8) || flagLit == nil {
			return nil, moerr.NewInvalidInput(ctx, "4th argument of in_range must be unsigned tinyint literal")
		}
		flag := flagLit.GetU8Val()

		arg1, err := ConstantFold(batch.EmptyForConstFoldBatch, fnArgs[1], proc, false, true)
		if err != nil {
			return nil, err
		}
		fnArgs[1] = arg1

		lit1 := arg1.GetLit()
		if arg1.Typ.Id == int32(types.T_any) || lit1 == nil {
			return nil, moerr.NewInvalidInput(ctx, "2nd argument of in_range must be constant")
		}

		arg2, err := ConstantFold(batch.EmptyForConstFoldBatch, fnArgs[2], proc, false, true)
		if err != nil {
			return nil, err
		}
		fnArgs[2] = arg2

		lit2 := arg2.GetLit()
		if arg2.Typ.Id == int32(types.T_any) || lit2 == nil {
			return nil, moerr.NewInvalidInput(ctx, "3rd argument of in_range must be constant")
		}

		fnName := "<="
		if flag != 0 {
			fnName = "<"
		}
		rangeCheckFn, _ := BindFuncExprImplByPlanExpr(ctx, fnName, []*plan.Expr{arg1, arg2})
		rangeCheckRes, _ := ConstantFold(batch.EmptyForConstFoldBatch, rangeCheckFn, proc, false, true)
		rangeCheckVal := rangeCheckRes.GetLit()
		if rangeCheckVal == nil {
			return nil, moerr.NewInvalidInput(ctx, "2nd and 3rd arguments not comparable")
		}
		if !rangeCheckVal.GetBval() {
			retExpr = DeepCopyExpr(kAlwaysFalseExpr)
		} else if !validationOnly {
			retExpr, _ = ConstantFold(batch.EmptyForConstFoldBatch, retExpr, proc, false, true)
		}
	}

	return retExpr, nil

between_fallback:
	fnArgs := retExpr.GetF().Args
	leftFn, err := BindFuncExprImplByPlanExpr(ctx, ">=", []*plan.Expr{DeepCopyExpr(fnArgs[0]), fnArgs[1]})
	if err != nil {
		return nil, err
	}
	rightFn, err := BindFuncExprImplByPlanExpr(ctx, "<=", []*plan.Expr{fnArgs[0], fnArgs[2]})
	if err != nil {
		return nil, err
	}

	retExpr, err = BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{leftFn, rightFn})
	if err != nil {
		return nil, err
	}
	retExpr, err = ConstantFold(batch.EmptyForConstFoldBatch, retExpr, proc, false, true)
	if err != nil {
		return nil, err
	}

	return retExpr, nil
}

// validateNthValueArgs enforces MySQL's bind-time contract for NTH_VALUE:
// the offset must be a constant positive integer. Folding first keeps valid
// constant expressions, such as 1 + 1, compatible with MySQL.
func validateNthValueArgs(ctx context.Context, proc *process.Process, args []*plan.Expr) error {
	if len(args) != 2 || proc == nil {
		return moerr.NewWrongArguments(ctx, "nth_value")
	}

	offset, err := ConstantFold(batch.EmptyForConstFoldBatch, args[1], proc, false, true)
	if err != nil {
		return err
	}
	args[1] = offset

	lit := offset.GetLit()
	if lit == nil || lit.Isnull || !types.T(offset.Typ.Id).IsInteger() || !isPositiveIntegerLiteral(lit) {
		return moerr.NewWrongArguments(ctx, "nth_value")
	}
	return nil
}

func isPositiveIntegerLiteral(lit *plan.Literal) bool {
	switch value := lit.Value.(type) {
	case *plan.Literal_I8Val:
		return value.I8Val > 0
	case *plan.Literal_I16Val:
		return value.I16Val > 0
	case *plan.Literal_I32Val:
		return value.I32Val > 0
	case *plan.Literal_I64Val:
		return value.I64Val > 0
	case *plan.Literal_U8Val:
		return value.U8Val > 0
	case *plan.Literal_U16Val:
		return value.U16Val > 0
	case *plan.Literal_U32Val:
		return value.U32Val > 0
	case *plan.Literal_U64Val:
		return value.U64Val > 0
	default:
		return false
	}
}

func bindSerialFuncOverExprList(ctx context.Context, name string, args []*Expr) (*plan.Expr, bool, error) {
	if name != function.SerialFunctionName && name != function.SerialFullFunctionName {
		return nil, false, nil
	}
	if len(args) != 1 {
		return nil, false, nil
	}

	listExpr, ok := args[0].Expr.(*plan.Expr_List)
	if !ok {
		return nil, false, nil
	}
	if listExpr.List == nil || len(listExpr.List.List) == 0 {
		return args[0], true, nil
	}

	// An IN-list is a set of scalar candidates, not one row-wise vector argument.
	// Bind serial(v0, v1, ...) as list(serial(v0), serial(v1), ...).
	for i, subExpr := range listExpr.List.List {
		newSubExpr, err := BindFuncExprImplByPlanExpr(ctx, name, []*Expr{subExpr})
		if err != nil {
			return nil, true, err
		}
		listExpr.List.List[i] = newSubExpr
		if i == 0 {
			args[0].Typ = newSubExpr.Typ
		}
	}
	return args[0], true, nil
}

func validateApproxPercentileArgs(ctx context.Context, args []*Expr) error {
	if len(args) != 2 {
		return nil
	}
	percentile := args[1]
	if percentile == nil || isNullExpr(percentile) || !rule.IsConstant(percentile, false) {
		return moerr.NewInvalidInput(ctx,
			"percentile argument of approx_percentile must be a non-null constant")
	}
	return nil
}

// bindMixedInListComparison applies MySQL's REAL comparison semantics for a
// string left operand and a numeric IN-list value. It is deliberately limited
// to IN/NOT IN fallback comparisons: applying it to every comparison would
// lose precision for numeric columns compared with string constants.
func bindMixedInListComparison(ctx context.Context, operator string, left, right *Expr, binaryText bool, builder *QueryBuilder, bindCtx *BindContext) (*plan.Expr, error) {
	leftType := makeTypeByPlan2Expr(left)
	rightType := makeTypeByPlan2Expr(right)
	if raw, ok := storedMySQLSpecialTypeExpr(left); ok && isEnumPlanType(&raw.Typ) &&
		(rightType.IsNumeric() || rightType.Oid == types.T_bool) {
		left = raw
		leftType = makeTypeByPlan2Expr(left)
	}
	if leftType.Oid.IsMySQLString() && (rightType.IsNumeric() || rightType.Oid == types.T_bool) {
		targetType := types.T_float64.ToType()
		operands := []*Expr{left, right}
		for i := range operands {
			var err error
			operands[i], err = appendCastBeforeExpr(ctx, operands[i], makePlan2Type(&targetType))
			if err != nil {
				return nil, err
			}
		}
		left, right = operands[0], operands[1]
	}
	args := []*Expr{left, right}
	if result, ok, err := rewriteEnumValueComparison(ctx, operator, args, bindCtx, builder, binaryText, false); ok || err != nil {
		if err != nil {
			return nil, err
		}
		return BindFuncExprImplByPlanExpr(ctx, operator, result)
	}
	if !binaryText {
		var err error
		args, err = rewriteEnumTextComparison(ctx, operator, args, bindCtx, builder)
		if err != nil {
			return nil, err
		}
	}
	return BindFuncExprImplByPlanExpr(ctx, operator, args)
}

func bindPrefixInRowList(ctx context.Context, args []*Expr) (*plan.Expr, bool, error) {
	if len(args) != 2 {
		return nil, false, nil
	}
	list := args[1].GetList()
	if list == nil {
		return nil, false, nil
	}
	rowDependent := false
	for _, item := range list.List {
		if !rule.IsConstant(item, true) {
			rowDependent = true
			break
		}
	}
	if !rowDependent {
		return nil, false, nil
	}

	// ListExpressionExecutor materializes only the first row of each element.
	// Expand row-dependent lists into a variadic row function so every row uses
	// its own candidates without duplicating the LHS expression. Fixed lists
	// stay on the shared-set path.
	if err := normalizePrefixInCandidateTypes(ctx, args); err != nil {
		return nil, true, err
	}
	callArgs := make([]*Expr, 0, len(list.List)+1)
	callArgs = append(callArgs, args[0])
	callArgs = append(callArgs, list.List...)
	expr, err := BindFuncExprImplByPlanExpr(ctx, "prefix_in_row", callArgs)
	return expr, true, err
}

func normalizePrefixInCandidateTypes(ctx context.Context, args []*Expr) error {
	if len(args) != 2 {
		return nil
	}
	if args[1].GetVec() != nil {
		// Serialized vectors are materialized candidate sets, not row-dependent
		// scalar expressions. Select the tuple overload without mutating the
		// expression shared with the original plan.
		copied := *args[1]
		copied.Typ = Type{Id: int32(types.T_tuple)}
		args[1] = &copied
		return nil
	}
	list := args[1].GetList()
	if list == nil {
		return nil
	}
	targetType := Type{Id: int32(types.T_varchar)}
	for i, item := range list.List {
		lit := item.GetLit()
		if lit == nil {
			continue
		}
		if lit.GetIsnull() {
			if item.Typ.Id != int32(types.T_varchar) {
				copied := *item
				copied.Typ = targetType
				list.List[i] = &copied
			}
			continue
		}
		if item.Typ.Id == int32(types.T_varchar) {
			continue
		}
		casted, err := appendCastBeforeExpr(ctx, item, targetType)
		if err != nil {
			return err
		}
		list.List[i] = casted
	}
	return nil
}

// Follow value-selection functions to distinguish widening caused by BIT
// from a wide integer or decimal explicitly supplied by the user.
func appendExactValueDomains(dst []types.Type, expr *Expr) ([]types.Type, bool) {
	if source := catalogExactCastSource(expr); source != nil {
		expr = source
	}
	typ := makeTypeByPlan2Expr(expr)
	fn := expr.GetF()
	if !typ.IsDecimal() || fn == nil || fn.Func == nil {
		return append(dst, typ), typ.Oid == types.T_bit
	}
	name := fn.Func.ObjName
	if name == "least" || name == "greatest" {
		hasBit := false
		for _, arg := range fn.Args {
			var bit bool
			dst, bit = appendExactValueDomains(dst, arg)
			hasBit = hasBit || bit
		}
		return dst, hasBit
	}
	if indexes := exactConditionalValueIndexes(name, len(fn.Args)); len(indexes) != 0 {
		hasBit := false
		for _, i := range indexes {
			var bit bool
			dst, bit = appendExactValueDomains(dst, fn.Args[i])
			hasBit = hasBit || bit
		}
		return dst, hasBit
	}
	return append(dst, typ), false
}

func exactConditionalValueIndexes(name string, count int) []int {
	switch name {
	case "coalesce", "if", "iff", "case":
		return controlFlowValueIndexes(name, count)
	default:
		return nil
	}
}

func checkedBitValueDomain(args []*Expr, indexes []int) (types.Type, bool) {
	domains := make([]types.Type, 0, len(args))
	nestedBit := false
	add := func(arg *Expr) {
		var bit bool
		domains, bit = appendExactValueDomains(domains, arg)
		nestedBit = nestedBit || (bit && types.T(arg.Typ.Id).IsDecimal())
	}
	if indexes == nil {
		for _, arg := range args {
			add(arg)
		}
	} else {
		for _, i := range indexes {
			add(args[i])
		}
	}
	if nestedBit {
		return function.LeastGreatestWideBitDecimalType(domains)
	}
	return types.Type{}, false
}

func BindFuncExprImplByPlanExpr(ctx context.Context, name string, args []*Expr) (*plan.Expr, error) {
	return bindFuncExprImplByPlanExpr(ctx, name, args, nil)
}

func bindFuncExprImplByPlanExpr(ctx context.Context, name string, args []*Expr, builder *QueryBuilder) (*plan.Expr, error) {
	var proc *process.Process
	if builder != nil && builder.compCtx != nil {
		proc = builder.compCtx.GetProcess()
	}
	return bindFuncExprImplByPlanExprWithProc(ctx, proc, name, args, builder, nil)
}

func bindFuncExprImplByPlanExprWithProc(ctx context.Context, proc *process.Process, name string, args []*Expr, builder *QueryBuilder, bindCtx *BindContext) (*plan.Expr, error) {
	var err error
	if name == "prefix_in" {
		if expr, ok, err := bindPrefixInRowList(ctx, args); ok || err != nil {
			return expr, err
		}
		if len(args) == 2 && args[1].GetList() == nil && args[1].GetVec() == nil && !rule.IsConstant(args[1], true) {
			return BindFuncExprImplByPlanExpr(ctx, "prefix_in_row", args)
		}
		if err = normalizePrefixInCandidateTypes(ctx, args); err != nil {
			return nil, err
		}
	}
	if name == NameApproxPercentile {
		if err = validateApproxPercentileArgs(ctx, args); err != nil {
			return nil, err
		}
	}

	if (name == "utc_time" || name == "utc_timestamp") && len(args) == 1 {
		if _, err := utcFunctionFSPFromPlanExpr(ctx, name, args[0]); err != nil {
			return nil, err
		}
	}

	// deal with some special function
	if listExpr, ok, err := bindSerialFuncOverExprList(ctx, name, args); ok || err != nil {
		return listExpr, err
	}
	var impossibleCol *Expr
	if name == "=" && len(args) == 2 && (args[0].GetP() != nil || args[1].GetP() != nil) {
		switch domain, col, param := classifyIntegerEquality(ctx, args); domain {
		case decimalKey:
			return bindDecimalKey(ctx, col, param)
		case impossibleKey:
			impossibleCol = col
		}
	}
	if err := normalizeTimeStringComparisonArgs(ctx, name, args); err != nil {
		return nil, err
	}

	switch name {
	case "grouping":
		// GROUPING reads the rollup marker on the group key's vector.
		// Rendering an ENUM label creates a new vector without that marker.
		for i, arg := range args {
			if raw := enumDisplayColumn(arg); raw.GetCol() != nil {
				args[i] = raw
			}
		}
	case "and", "or", "not", "xor":
		// why not append cast function?
		// for i := 0; i < len(args); i++ {
		// 	if args[i].Typ.Id != types.T_bool {
		// 		arg, err := appendCastBeforeExpr(args[i], &plan.Type{
		// 			Id: types.T_bool,
		// 		})
		// 		if err != nil {
		// 			return nil, err
		// 		}
		// 		args[i] = arg
		// 	}
		// }
		if err := convertValueIntoBool(name, args, true); err != nil {
			return nil, err
		}
	case "=", "<", "<=", ">", ">=", "<>":
		// why not append cast function?
		if err := convertValueIntoBool(name, args, false); err != nil {
			return nil, err
		}
		fallthrough
	case "<=>", "!=":
		if name == "=" || name == "<=>" || name == "<>" || name == "!=" {
			args, err = bindJSONStringEquality(ctx, args)
			if err != nil {
				return nil, err
			}
		}
		args, err = bindJSONNumericComparison(ctx, name, args)
		if err != nil {
			return nil, err
		}

	case "date_add", "date_sub":
		// rewrite date_add/date_sub function
		// date_add(col_name, "1 day"), will rewrite to date_add(col_name, number, unit)
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, "date_add/date_sub function need two args", len(args))
		}
		// MySQL behavior: NULL literal as second argument should return syntax error
		if isNullExpr(args[1]) {
			return nil, moerr.NewSyntaxError(ctx, "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'null)' at line 1")
		}
		args, err = resetDateFunction(ctx, args[0], args[1])
		if err != nil {
			return nil, err
		}
	case "mo_win_truncate":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, "truncate function need two args", len(args))
		}
		if types.T(args[0].Typ.Id) != types.T_timestamp {
			target := types.T_datetime.ToTypeWithScale(args[0].Typ.Scale)
			args[0], err = appendCastBeforeExpr(ctx, args[0], plan.Type{Id: int32(target.Oid), Scale: target.Scale})
			if err != nil {
				return nil, err
			}
		}
		args, err = resetDateFunction(ctx, args[0], args[1])
		if err != nil {
			return nil, err
		}
	case "mo_win_divisor":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, "divisor function need two args", len(args))
		}
		a1, a2 := args[0], args[1]
		args, err = resetIntervalFunction(ctx, a1)
		if err != nil {
			return nil, err
		}
		args2, err := resetIntervalFunction(ctx, a2)
		if err != nil {
			return nil, err
		}
		args = append(args, args2...)
	case "adddate", "subdate":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, "adddate/subdate function need two args", len(args))
		}
		args, err = resetDateFunction(ctx, args[0], args[1])
		if err != nil {
			return nil, err
		}
		if name == "adddate" {
			name = "date_add"
		} else {
			name = "date_sub"
		}
	case "+":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, "operator + need two args", len(args))
		}
		if isNullExpr(args[0]) {
			return args[0], nil
		}
		if isNullExpr(args[1]) {
			return args[1], nil
		}
		if args[0].Typ.Id == int32(types.T_date) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_interval) && args[1].Typ.Id == int32(types.T_date) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[1], args[0])
		} else if args[0].Typ.Id == int32(types.T_datetime) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_timestamp) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_interval) && args[1].Typ.Id == int32(types.T_datetime) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[1], args[0])
		} else if args[0].Typ.Id == int32(types.T_varchar) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_interval) && args[1].Typ.Id == int32(types.T_varchar) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[1], args[0])
		} else if args[0].Typ.Id == int32(types.T_int32) && args[1].Typ.Id == int32(types.T_interval) && intervalUnitIsDayOrLarger(args[1]) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_int64) && args[1].Typ.Id == int32(types.T_interval) && intervalUnitIsDayOrLarger(args[1]) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_interval) && args[1].Typ.Id == int32(types.T_int32) && intervalUnitIsDayOrLarger(args[0]) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[1], args[0])
		} else if args[0].Typ.Id == int32(types.T_interval) && args[1].Typ.Id == int32(types.T_int64) && intervalUnitIsDayOrLarger(args[0]) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[1], args[0])
		} else if stringPlusConcatenates(args) {
			name = "concat"
		}
		if err != nil {
			return nil, err
		}
	case "-":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, "operator - need two args", len(args))
		}
		if isNullExpr(args[0]) {
			return args[0], nil
		}
		if isNullExpr(args[1]) {
			return args[1], nil
		}
		// rewrite "date '2001' - interval '1 day'" to date_sub(date '2001', 1, day(unit))
		if args[0].Typ.Id == int32(types.T_date) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_sub"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_datetime) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_sub"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_timestamp) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_sub"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_varchar) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_sub"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_int32) && args[1].Typ.Id == int32(types.T_interval) && intervalUnitIsDayOrLarger(args[1]) {
			name = "date_sub"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_int64) && args[1].Typ.Id == int32(types.T_interval) && intervalUnitIsDayOrLarger(args[1]) {
			name = "date_sub"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		}
		if err != nil {
			return nil, err
		}
	case "*", "/", "%":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, fmt.Sprintf("operator %s need two args", name), len(args))
		}
		if isNullExpr(args[0]) {
			return args[0], nil
		}
		if isNullExpr(args[1]) {
			return args[1], nil
		}
	case "unary_minus":
		if len(args) == 0 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
		if argLit := args[0].GetLit(); args[0].Typ.Id == int32(types.T_uint64) && argLit != nil && argLit.GetU64Val() == 1<<63 {
			return makePlan2Int64ConstExprWithType(math.MinInt64), nil
		}
		if args[0].Typ.Id == int32(types.T_uint64) {
			args[0], err = appendCastBeforeExpr(ctx, args[0], plan.Type{
				Id:          int32(types.T_decimal128),
				NotNullable: args[0].Typ.NotNullable,
			})
			if err != nil {
				return nil, err
			}
		}
	case "in_range":
		if len(args) != 4 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
		if args[3].Typ.Id != int32(types.T_any) && args[3].Typ.Id != int32(types.T_uint8) {
			args[3], err = appendCastBeforeExpr(ctx, args[3], plan.Type{
				Id: int32(types.T_uint8),
			})
			if err != nil {
				return nil, err
			}
		}
	case "oct":
		if len(args) == 0 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
		if args[0].Typ.Id == int32(types.T_decimal128) || args[0].Typ.Id == int32(types.T_decimal64) {
			args[0], err = appendCastBeforeExpr(ctx, args[0], plan.Type{
				Id:          int32(types.T_float64),
				NotNullable: args[0].Typ.NotNullable,
			})
			if err != nil {
				return nil, err
			}
		}
	case "median", "approx_percentile":
		// Order statistics have DECIMAL128 kernels. Accept a wider
		// intermediate only if its coefficient fits without rounding.
		if len(args) > 0 && args[0].Typ.Id == int32(types.T_decimal256) && args[0].Typ.Scale <= 38 {
			target := types.New(types.T_decimal128, 38, args[0].Typ.Scale)
			args[0], err = appendCastBeforeExprWithOverload(ctx, args[0], makePlan2Type(&target), function.ExactDecimalCastOverload)
			if err != nil {
				return nil, err
			}
		}
	case "bit_and", "bit_or", "bit_xor":
		if len(args) == 0 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
		if len(args) == 1 {
			switch types.T(args[0].Typ.Id) {
			case types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128, types.T_decimal256:
				// Convert directly to integer bits. DECIMAL needs exact rounding
				// and the full unsigned range, which a FLOAT64 cast would lose.
				args[0], err = appendCastBeforeExprWithOverload(ctx, args[0],
					makeSimplePlan2Type(types.T_int64), function.BitwiseAggregateCastOverload)
				if err != nil {
					return nil, err
				}
			}
		}
	case "like", "ilike":
		// sql 'select * from t where col like ?'  the ? Expr's type will be T_any
		if len(args) != 2 && len(args) != 3 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
		if args[0].Typ.Id == int32(types.T_any) {
			args[0].Typ.Id = int32(types.T_varchar)
		}
		if args[1].Typ.Id == int32(types.T_any) {
			args[1].Typ.Id = int32(types.T_varchar)
		}
		if len(args) == 3 && args[2].Typ.Id == int32(types.T_any) {
			args[2].Typ.Id = int32(types.T_varchar)
		}
		if args[0].Typ.Id == int32(types.T_json) {
			targetTp := types.T_varchar.ToType()
			args[0], err = appendCastBeforeExpr(ctx, args[0], makePlan2Type(&targetTp), false)
			if err != nil {
				return nil, err
			}
		}
		if args[1].Typ.Id == int32(types.T_json) {
			targetTp := types.T_varchar.ToType()
			args[1], err = appendCastBeforeExpr(ctx, args[1], makePlan2Type(&targetTp), false)
			if err != nil {
				return nil, err
			}
		}
	case "timediff":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}

	case "str_to_date", "to_date":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}

		formatType := types.T(args[1].Typ.Id)
		if !formatType.IsMySQLString() && formatType != types.T_any {
			return nil, moerr.NewInvalidArg(ctx, name+" format", args[1])
		}

		legacy, _ := ctx.Value(legacyStrToDateBindingKey{}).(bool)
		if !legacy && formatType == types.T_any && args[1].GetP() != nil {
			// The protocol supplies format bytes. Give a prepared parameter
			// a string carrier before a cast or the date evaluator reads it.
			param := *args[1]
			param.Typ = makeSimplePlan2Type(types.T_text)
			args[1] = &param
		}
		// A runtime format can contain both date and time, including %f.
		tp, fsp := types.T_datetime, MaxFsp
		if legacy {
			fsp = 0
			if formatType != types.T_any {
				tp = types.T_date
			}
		}
		if literal := args[1].GetLit(); literal != nil && !literal.Isnull {
			format, ok := literal.Value.(*plan.Literal_Sval)
			if !ok {
				return nil, moerr.NewInvalidArg(ctx, name+" format", args[1])
			}
			tp, fsp = extractToDateReturnType(format.Sval, legacy)
		}
		if legacy {
			args = append(args, makePlan2DateConstNullExprWithScale(tp, int32(fsp)))
		} else {
			args = append(args, makeStrToDateResultMarker(tp, int32(fsp)))
		}
	case "unix_timestamp":
		if len(args) == 1 {
			if types.T(args[0].Typ.Id).IsMySQLString() {
				// The selector chooses the string result type in the
				// registry. Persisted plans already carry their overload ID.
				if exprC := args[0].GetLit(); exprC != nil && !exprC.Isnull {
					tp := judgeUnixTimestampReturnType(exprC.GetSval())
					if tp == types.T_int64 {
						args = append(args, makePlan2Int64ConstExprWithType(0))
					} else {
						args = append(args, makePlan2Decimal128ConstNullExpr())
					}
				} else {
					args = append(args, makePlan2Decimal128ConstNullExpr())
				}
			}
		} else if len(args) > 1 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args size", len(args))
		}
	case "ascii":
		if len(args) != 1 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
		tp := types.T(args[0].Typ.Id)
		switch {
		case tp.IsMySQLString(), tp.IsInteger():
		default:
			targetTp := types.T_varchar.ToType()
			args[0], err = appendCastBeforeExpr(ctx, args[0], makePlan2Type(&targetTp), false)
			if err != nil {
				return nil, err
			}
		}

	case "in", "not_in", "partition_in":
		var partitionIn bool
		if name == "partition_in" {
			partitionIn = true
			name = "in"
		}

		// When the leftside is also tuple.  e.g. where (a, b) in ((1, 2), (3, 4), ...)
		if leftList, ok := args[0].Expr.(*plan.Expr_List); ok {
			if rightList := args[1].GetList(); rightList != nil {
				return handleTupleIn(ctx, name, leftList, rightList)
			}
			return nil, moerr.NewInternalError(ctx, "The right side of IN must be a list")
		}

		// Only constants that cast safely to the left type can share the IN vector.
		if rightList := args[1].GetList(); rightList != nil {
			domain, collated := enumComparisonCollation(args, bindCtx)
			binaryEnumIn := collated && domain.identity == uint32(types.CharsetBinary)
			typLeft := makeTypeByPlan2Expr(args[0])
			leftIsConstNull := typLeft.Oid == types.T_any && args[0].GetLit() != nil && args[0].GetLit().Isnull
			var inExprList, orExprList []*plan.Expr

			for _, rightVal := range rightList.List {
				if _, ok := rightVal.Expr.(*plan.Expr_List); ok && !partitionIn {
					return nil, moerr.NewOperandColumns(ctx, 1)
				}
				if leftIsConstNull && !partitionIn {
					orExprList = append(orExprList, rightVal)
					continue
				}
				runtimeValue := collated && enumRuntimeParameter(rightVal)
				pack := partitionIn || (!runtimeValue && checkNoNeedCast(makeTypeByPlan2Expr(rightVal), typLeft, rightVal))
				if pack {
					rightVal, err = appendCastBeforeExpr(ctx, rightVal, args[0].Typ)
					if err != nil {
						return nil, err
					}
				}
				// Resolve IN as one comparison. Splitting out a parameter may
				// otherwise lose its explicit COLLATE, and a cast to the left
				// type alone cannot retain the logical Unicode identity.
				if !partitionIn && collated && isCharacterStringType(rightVal.Typ.Id) &&
					(domain.rank == 0 || (pack && domain.identity == unicodeCILiteralCollation)) {
					item := *rightVal
					bindCtx.applyTextCollation(&item, domain)
					rightVal = &item
				}
				if pack {
					inExprList = append(inExprList, rightVal)
				} else {
					orExprList = append(orExprList, rightVal)
				}
			}

			var newExpr *plan.Expr

			if len(inExprList) > 1 || partitionIn {
				rightList.List = inExprList
				inArgs := args
				if !binaryEnumIn {
					inArgs, err = rewriteEnumTextComparison(ctx, name, args, bindCtx, builder)
					if err != nil {
						return nil, err
					}
				}
				leftType := makeTypeByPlan2Expr(inArgs[0])
				argsType := []types.Type{leftType, leftType}
				fGet, err := function.GetFunctionByName(ctx, name, argsType)
				if err != nil {
					return nil, err
				}

				funcID := fGet.GetEncodedOverloadID()
				returnType := fGet.GetReturnType()
				exprType := makePlan2Type(&returnType)
				exprType.NotNullable = function.DeduceNotNullable(funcID, inArgs)
				newExpr = &Expr{
					Typ: exprType,
					Expr: &plan.Expr_F{
						F: &plan.Function{
							Func: getFunctionObjRef(funcID, name),
							Args: inArgs,
						},
					},
				}
			} else if len(inExprList) > 0 {
				orExprList = append(inExprList, orExprList...)
			}

			// Expand values that cannot safely share the typed IN vector. Keep
			// the expansion balanced so mixed-type lists do not create an
			// O(N)-deep OR/AND expression tree.
			expanded := make([]*plan.Expr, 0, len(orExprList)+1)
			if newExpr != nil {
				expanded = append(expanded, newExpr)
			}
			op, join := "=", "or"
			if name == "not_in" {
				op, join = "!=", "and"
			}
			for _, expr := range orExprList {
				left := bindCtx.copyComparisonExpr(args[0])
				cmp, err := bindMixedInListComparison(ctx, op, left, expr, binaryEnumIn, builder, bindCtx)
				if err != nil {
					return nil, err
				}
				expanded = append(expanded, cmp)
			}
			return combinePlanExprsBalanced(ctx, join, expanded)
		}
	case "last_day":
		if len(args) != 1 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
	case "makedate":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
	case "pow":
		name = "power"
	}

	setBitmap := normalizeSetNumericComparison(name, args)

	// get args(exprs) & types
	argsLength := len(args)
	argsType := make([]types.Type, argsLength)
	for idx, expr := range args {
		argsType[idx] = makeTypeByPlan2Expr(expr)
	}
	collationArgs := args
	dateTarget, dateFallback := dateFallbackType(name, args, argsType)
	if dateFallback && ctx.Value(legacyDateFallbackBindingKey{}) == true {
		dateFallback = false
	}
	if dateFallback {
		// The implicit DATE cast must not outrank the original text column.
		args = slices.Clone(args)
		for _, i := range controlFlowValueIndexes(name, len(args)) {
			if argsType[i].Oid == types.T_date {
				cast, err := appendCastBeforeExpr(ctx, args[i], makePlan2Type(&dateTarget))
				if err != nil {
					return nil, err
				}
				args[i], argsType[i] = cast, dateTarget
			}
		}
	}
	var normalizedTemporal bool
	legacyTemporal, _ := ctx.Value(legacyTemporalComparisonBindingKey{}).(bool)
	if legacyTemporal {
		err = bindLegacyTemporalComparisonArgs(ctx, name, args, argsType)
	} else {
		normalizedTemporal, err = normalizeTemporalComparisonArgs(ctx, name, args, argsType)
	}
	if err != nil {
		return nil, err
	}

	var funcID int64
	var returnType types.Type
	var argsCastType []types.Type

	// get function definition
	var fGet function.FuncGetResult
	legacyEpoch := false
	if name == "unix_timestamp" || name == "from_unixtime" {
		legacyEpoch, _ = ctx.Value(legacyEpochBindingKey{}).(bool)
		legacyEpoch = legacyEpoch || (builder != nil && builder.viewBindingMode.LegacyEpoch)
	}
	if legacyEpoch {
		fGet, err = function.GetLegacyEpochFunction(ctx, name, argsType)
	} else if name == "format" && ctx.Value(legacyFormatBindingKey{}) != nil && (len(argsType) == 2 || len(argsType) == 3) {
		// ALTER may rebind an unchanged schema expression against new
		// column types. Keep the evaluator that produced its stored keys.
		fGet, err = function.GetFunctionByNameWithOverload(ctx, name, argsType, int32(len(argsType)-2))
	} else if normalizedTemporal {
		fGet, err = function.GetFunctionByNameWithOverload(ctx, name, argsType, function.TemporalComparisonOverload)
	} else {
		fGet, err = function.GetFunctionByName(ctx, name, argsType)
		if err == nil && legacyTemporal && function.IsFullPrecisionTemporalComparison(fGet.GetEncodedOverloadID()) {
			fGet, err = function.GetFunctionByNameWithOverload(ctx, name, argsType, 0)
		}
		if err == nil {
			if legacyPeriod, _ := ctx.Value(legacyPeriodBindingKey{}).(bool); legacyPeriod {
				if legacyIdx, ok := function.LegacyPeriodOverloadIndex(fGet.GetEncodedOverloadID()); ok {
					fGet, err = function.GetFunctionByNameWithOverload(ctx, name, argsType, legacyIdx)
				}
			}
		}
	}
	var exactCasts []types.Type
	if err != nil && name == "between" && len(args) == 3 && hasRangeCollation(args) {
		// The two pairwise coercions can choose different string types for
		// the same subject. BLOB preserves the resolved byte order without
		// padding, truncation or splitting the range into two comparisons.
		blob := types.T_blob.ToType()
		exactCasts = []types.Type{blob, blob, blob}
		fGet, err = function.GetFunctionByName(ctx, name, exactCasts)
	}
	if err != nil || fGet.GetReturnType().Oid == types.T_float64 {
		if indexes := exactConditionalValueIndexes(name, len(args)); len(indexes) != 0 {
			if target, ok := checkedBitValueDomain(args, indexes); ok {
				casts := slices.Clone(argsType)
				for _, i := range indexes {
					casts[i] = target
				}
				if exact, exactErr := function.GetFunctionByName(ctx, name, casts); exactErr == nil {
					fGet, err = exact, nil
					exactCasts, _ = exact.ShouldDoImplicitTypeCast()
					if len(exactCasts) == 0 {
						exactCasts = casts
					}
				}
			}
		}
	}
	if err != nil {
		if name == "between" {
			leftFn, err := BindFuncExprImplByPlanExpr(ctx, ">=", []*plan.Expr{DeepCopyExpr(args[0]), args[1]})
			if err != nil {
				return nil, err
			}

			rightFn, err := BindFuncExprImplByPlanExpr(ctx, "<=", []*plan.Expr{args[0], args[2]})
			if err != nil {
				return nil, err
			}

			return BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{leftFn, rightFn})
		}

		return nil, err
	}

	funcID = fGet.GetEncodedOverloadID()
	returnType = fGet.GetReturnType()
	argsCastType, _ = fGet.ShouldDoImplicitTypeCast()
	if exactCasts != nil {
		argsCastType = exactCasts
	}
	if (name == "least" || name == "greatest") && returnType.Oid == types.T_float64 {
		if target, ok := checkedBitValueDomain(args, nil); ok {
			returnType = target
			argsCastType = make([]types.Type, len(args))
			for i := range argsCastType {
				argsCastType[i] = target
			}
		}
	}
	if name == "convert_tz" {
		scale := argsType[0].Scale
		if argsType[0].Oid.IsMySQLString() || argsType[0].Oid == types.T_any {
			scale = MaxFsp
			if literal := args[0].GetLit(); literal != nil {
				scale = 0
				if value, ok := literal.Value.(*plan.Literal_Sval); ok && !literal.Isnull {
					if _, err := types.ParseDatetime(value.Sval, MaxFsp); err == nil {
						scale = datetimeLiteralScale(value.Sval)
					}
				}
			}
			argsCastType[0].Scale = scale
		}
		returnType.Scale = scale
		returnType.Width = scale
	}
	adjustControlFlowStringMetadata(name, args, argsType, &returnType)
	// Resolve the logical result before overload casts can promote a
	// literal or NULL to the precedence of a user-written CAST.
	resultCollation, hasCollation := bindCtx.stringResultCollation(name, collationArgs, returnType.Oid)

	// Optimization: avoid casting columns in comparisons to preserve index usage
	switch name {
	case "=", "<", "<=", ">", ">=", "<>":
		if len(args) == 2 && len(argsType) == 2 {
			if len(argsCastType) == 0 {
				argsCastType = []types.Type{argsType[0], argsType[1]}
			}
			if len(argsCastType) == 2 {
				leftIsCol := args[0].GetCol() != nil
				rightIsCol := args[1].GetCol() != nil

				// Check if we can use column type to avoid casting it
				canUse := func(colType, otherType types.Type, colExpr, otherExpr *plan.Expr) bool {
					colOid, otherOid := colType.Oid, otherType.Oid

					// For integers, check if constant value is within column type range
					if colOid.IsInteger() && otherOid.IsInteger() {
						// Use checkNoNeedCast to verify value range
						if otherExpr != nil && otherExpr.GetLit() != nil {
							return checkNoNeedCast(otherType, colType, otherExpr)
						}
						// Correlated and evaluation-sensitive operands vary at runtime.
						// Avoiding a column cast must not narrow their comparison domain.
						if otherExpr != nil && (hasCorrCol(otherExpr) || evaluationCountMatters(otherExpr)) {
							return integerDomainContains(colOid, otherOid)
						}
						// Keep the common numeric domain when a SET bitmap is
						// compared with an expression that can produce negative values.
						if colExpr == setBitmap && otherOid.IsSignedInt() {
							return false
						}
						// If not a literal, conservatively allow (e.g., column vs column)
						return true
					}

					if colOid == types.T_float32 && otherOid.IsDecimal() {
						return exactFloat32DecimalBound(colType, otherExpr)
					}
					// For float types, check if conversion is safe
					if (colOid == types.T_float32 || colOid == types.T_float64) &&
						(otherOid == types.T_float32 || otherOid == types.T_float64 || otherOid.IsDecimal() || otherOid.IsInteger()) {
						// For literals, use checkNoNeedCast to verify range
						if otherExpr != nil && otherExpr.GetLit() != nil {
							return checkNoNeedCast(otherType, colType, otherExpr)
						}
						return true
					}

					if colOid.IsDecimal() && otherOid.IsDecimal() {
						return losslessIndexDecimalBound(otherExpr, colType) ||
							decimalDomainContains(colType, otherType)
					}

					return false
				}

				// Try column type if column would be cast
				if leftIsCol && !rightIsCol && !argsType[0].Eq(argsCastType[0]) && canUse(argsType[0], argsType[1], args[0], args[1]) {
					if fGet2, err := function.GetFunctionByName(ctx, name, []types.Type{argsType[0], argsType[0]}); err == nil {
						argsCastType = []types.Type{argsType[0], argsType[0]}
						funcID = fGet2.GetEncodedOverloadID()
						returnType = fGet2.GetReturnType()
					}
				} else if !leftIsCol && rightIsCol && !argsType[1].Eq(argsCastType[1]) && canUse(argsType[1], argsType[0], args[1], args[0]) {
					if fGet2, err := function.GetFunctionByName(ctx, name, []types.Type{argsType[1], argsType[1]}); err == nil {
						argsCastType = []types.Type{argsType[1], argsType[1]}
						funcID = fGet2.GetEncodedOverloadID()
						returnType = fGet2.GetReturnType()
					}
				}
			}
		}
	}

	// Geometry constructors with an explicit constant SRID argument record the
	// SRID in the result type's Width (geometry cells store bare WKB, so SRID
	// lives in the type). A non-constant SRID cannot be represented this way.
	if returnType.Oid == types.T_geometry || returnType.Oid == types.T_geometry32 {
		switch name {
		case "st_geomfromtext", "st_geomfromwkb", "st_geometryfromtext", "st_pointfromtext",
			"st_linefromtext", "st_polygonfromtext", "st_mpointfromtext", "st_mlinefromtext",
			"st_mpolyfromtext", "st_geomcollfromtext", "st_pointfromgeohash",
			"st_geomfromgeojson":
			if len(args) >= 2 {
				// The SRID is carried in the result type's Width, so it must be
				// a constant known at bind time. A non-constant SRID (column,
				// parameter, or CAST/arithmetic expression) cannot be
				// represented this way and is rejected rather than being
				// silently dropped.
				lit, ok := args[len(args)-1].Expr.(*plan.Expr_Lit)
				if !ok || lit.Lit == nil {
					return nil, moerr.NewInvalidInput(ctx, "the SRID argument of a geometry constructor must be a constant integer")
				}
				if !lit.Lit.Isnull {
					iv, ok := lit.Lit.GetValue().(*plan.Literal_I64Val)
					if !ok {
						return nil, moerr.NewInvalidInput(ctx, "the SRID argument of a geometry constructor must be a constant integer")
					}
					if err := validateGeometrySRID(iv.I64Val); err != nil {
						return nil, err
					}
					returnType.Width = encodeGeometrySRIDWidth(uint32(iv.I64Val), true)
				}
			}
		}
	}

	if function.GetFunctionIsAggregateByName(name) {
		if constExpr := args[0].GetLit(); constExpr != nil && constExpr.Isnull {
			args[0].Typ = makePlan2Type(&returnType)
		}
	}

	// rewrite some cast rule:  expr:  int32Col > 10,
	// old rule: cast(int32Col as int64) >10 ,   new rule: int32Col > (cast 10 as int32)
	switch name {
	case "=", "<", "<=", ">", ">=", "<>":
		// if constant's type higher than column's type
		// and constant's value in range of column's type, then no cast was needed
		switch args[0].Expr.(type) {
		case *plan.Expr_Lit:
			if args[1].GetCol() != nil {
				if checkNoNeedCast(argsType[0], argsType[1], args[0]) {
					argsCastType = []types.Type{argsType[1], argsType[1]}
					// need to update function id
					fGet, err = function.GetFunctionByName(ctx, name, argsCastType)
					if err != nil {
						return nil, err
					}
					funcID = fGet.GetEncodedOverloadID()
				}
			}
		case *plan.Expr_Col:
			if checkNoNeedCast(argsType[1], argsType[0], args[1]) {
				argsCastType = []types.Type{argsType[0], argsType[0]}
				fGet, err = function.GetFunctionByName(ctx, name, argsCastType)
				if err != nil {
					return nil, err
				}
				funcID = fGet.GetEncodedOverloadID()
			}
		}

	case "like":
		// if constant's type higher than column's type
		// and constant's value in range of column's type, then no cast was needed
		switch args[0].Expr.(type) {
		case *plan.Expr_Col:
			if argsType[0].IsVarlen() && checkNoNeedCast(argsType[1], argsType[0], args[1]) {
				argsCastType = []types.Type{argsType[0], argsType[0]}
				if len(argsType) == 3 {
					argsCastType = append(argsCastType, argsType[2])
				}
				fGet, err = function.GetFunctionByName(ctx, name, argsCastType)
				if err != nil {
					return nil, err
				}
				funcID = fGet.GetEncodedOverloadID()
			}
		}

	case "between":
		if checkNoNeedCast(argsType[1], argsType[0], args[1]) && checkNoNeedCast(argsType[2], argsType[0], args[2]) {
			argsCastType = []types.Type{argsType[0], argsType[0], argsType[0]}
			fGet, err = function.GetFunctionByName(ctx, name, argsCastType)
			if err != nil {
				return nil, err
			}
			funcID = fGet.GetEncodedOverloadID()
		}

	case "in_range":
		if checkNoNeedCast(argsType[1], argsType[0], args[1]) && checkNoNeedCast(argsType[2], argsType[0], args[2]) {
			argsCastType = []types.Type{argsType[0], argsType[0], argsType[0], argsType[3]}
			fGet, err = function.GetFunctionByName(ctx, name, argsCastType)
			if err != nil {
				return nil, err
			}
			funcID = fGet.GetEncodedOverloadID()
		}

	case "timediff":
		// Literal strings have known precision. Leave dynamic strings at the
		// overload's full precision so later rows cannot lose fractional digits.
		if len(args) == 2 && args[0].GetLit() != nil && args[1].GetLit() != nil {
			left, lok := args[0].GetLit().Value.(*plan.Literal_Sval)
			right, rok := args[1].GetLit().Value.(*plan.Literal_Sval)
			if lok && rok {
				returnType.Scale = max(timeDiffLiteralScale(left.Sval), timeDiffLiteralScale(right.Sval))
			}
		}
		if len(argsType) == len(argsCastType) {
			for i := range argsType {
				if int(argsType[i].Oid) == int(types.T_time) && int(argsCastType[i].Oid) == int(types.T_datetime) {
					return nil, moerr.NewInvalidInput(ctx, name+" function have invalid input args type")
				}
			}
		}

	case "maketime":
		// Hex and bit literals are represented as VARCHAR literals carrying
		// IsBin. They are integral seconds, so they retain TIME(0) metadata even
		// though the VARCHAR seconds overload normally advertises TIME(6).
		if len(args) == 3 {
			if literal := sqlUDFGuardBody(args[2]).GetLit(); literal != nil && literal.IsBin {
				returnType.Scale = 0
			}
		}

	case "utc_time", "utc_timestamp":
		// The overload receives only argument types, while the temporal result
		// precision is determined by the literal FSP. Preserve it in the plan
		// type's Width and Scale so views and the MySQL protocol expose
		// TIME/DATETIME(fsp) correctly.
		if len(args) == 1 {
			fsp, _ := utcFunctionFSPFromPlanExpr(ctx, name, args[0])
			returnType.Width = fsp
			returnType.Scale = fsp
		}

	case "current_timestamp", "now", "localtime", "localtimestamp":
		// Explicit runtime precision retains the overload's conservative bound.
		if len(args) == 1 {
			if literal := args[0].GetLit(); literal != nil && !literal.Isnull {
				if fsp, ok := literal.Value.(*plan.Literal_I64Val); ok && fsp.I64Val >= 0 && fsp.I64Val <= MaxFsp {
					returnType.Scale = int32(fsp.I64Val)
					returnType.Width = returnType.Scale
				}
			}
		}

	case "timestampadd":
		switch argsType[2].Oid {
		case types.T_date, types.T_datetime, types.T_timestamp:
			unit := types.IntervalTypeMax
			if literal := args[0].GetLit(); literal != nil && !literal.Isnull {
				unit, _ = types.IntervalTypeOf(literal.GetSval())
			}
			switch unit {
			case types.Day, types.Week, types.Month, types.Quarter, types.Year:
				if argsType[2].Oid == types.T_date {
					returnType = types.T_date.ToType()
				}
			case types.Hour, types.Minute, types.Second:
				// Whole-second units preserve the precision from the overload.
			default:
				// MICROSECOND and units unresolved at bind time can require all six digits.
				returnType.Scale = 6
				returnType.Width = returnType.Scale
			}
		}

	case "python_user_defined_function":
		size := (argsLength - 2) / 2
		args = args[:size+1]
		argsLength = len(args)
		argsType = argsType[:size+1]
		if len(argsCastType) > 0 {
			argsCastType = argsCastType[:size+1]
		}

	case "lead", "lag":
		// For lead/lag window functions, cast the default value (3rd arg)
		// to match the value type (1st arg).
		if len(args) >= 3 && !argsType[2].Eq(returnType) {
			if len(argsCastType) == 0 {
				argsCastType = append([]types.Type(nil), argsType...)
			}
			argsCastType[2] = returnType
		}
	}

	if len(argsCastType) != 0 {
		if len(argsCastType) != argsLength {
			return nil, moerr.NewInvalidArg(ctx, "cast types length not match args length", "")
		}
		for idx, castType := range argsCastType {
			if !argsType[idx].Eq(castType) && castType.Oid != types.T_any {
				// MAKETIME uses the scale on its VARCHAR seconds target only to
				// derive the TIME return scale. Recasting an already-VARCHAR
				// argument solely for that metadata clears Literal.IsBin, changing
				// X'..'/B'..' from a binary number into ordinary text.
				if name == "maketime" && idx == 2 &&
					argsType[idx].Oid == types.T_varchar && castType.Oid == types.T_varchar &&
					argsType[idx].Width == castType.Width {
					continue
				}
				if argsType[idx].Oid == castType.Oid && castType.Oid.IsDecimal() && argsType[idx].Scale == castType.Scale {
					continue
				}
				// A direct BIT-to-text cast preserves the BIT payload bytes. In the
				// LEAST/GREATEST type lattice BIT is numeric, so stringify its
				// unsigned value instead when the comparison target is text.
				if (name == "least" || name == "greatest") && argsType[idx].Oid == types.T_bit &&
					(castType.Oid == types.T_char || castType.Oid == types.T_varchar || castType.Oid == types.T_text) {
					uint64Type := types.T_uint64.ToType()
					args[idx], err = appendCastBeforeExpr(ctx, args[idx], makePlan2Type(&uint64Type))
					if err != nil {
						return nil, err
					}
				}
				typ := makePlan2Type(&castType)
				if castType.Oid.IsMySQLString() {
					args[idx] = userVariableTextRead(args[idx])
					if argsType[idx].IsNumeric() {
						(stringCollation{rank: 5}).apply(&typ)
					} else if (idx == 0 && (name == "reg_match" || name == "not_reg_match")) ||
						((idx == 0 || idx == 1) && isRegexpMatchTypeValueFunc(name, argsLength)) {
						// The regexp matcher reads subject and pattern collation/binary
						// metadata. Implicit CHAR/TEXT/BINARY/VARBINARY/BLOB -> VARCHAR
						// casts must carry that metadata through to execution.
						if collation, ok := expressionStringCollation(args[idx]); ok {
							collation.apply(&typ)
						}
					}
				}
				if args[idx].GetP() != nil && argsType[idx].Oid == types.T_text &&
					castType.Oid == types.T_varchar &&
					((idx == 1 && (name == moEnumCastValueToIndexFun || name == moSetCastValueToIndexFun || name == "from_unixtime")) ||
						((idx == 0 || idx == 1) && isRegexpMatchTypeValueFunc(name, argsLength))) {
					// Decode the parameter directly. A cast would lose its source
					// kind or materialize a nonconstant format vector.
					param := *args[idx]
					param.Typ = typ
					args[idx] = &param
					continue
				}
				if name == "from_unixtime" && !legacyEpoch && idx == 0 && castType.Oid == types.T_decimal256 && argsType[idx].Oid.IsMySQLString() {
					args[idx], err = makePlan2CastExprWithName(ctx, args[idx], typ, "cast_strict")
				} else {
					args[idx], err = appendCastBeforeExpr(ctx, args[idx], typ)
				}
				if err != nil {
					return nil, err
				}
			}
		}
	}

	if !legacyEpoch && name == "from_unixtime" && len(args) == 2 {
		// Slots 6/7 in saved expressions reject the entire last fractional
		// second. Share the new unformatted conversion and its range checks
		// without publishing any new FROM_UNIXTIME overloads.
		_, slot := function.DecodeOverloadID(funcID)
		if slot == 6 || slot == 7 || args[1].GetLit() == nil {
			return bindFormattedUnixTime(ctx, args)
		}
	}

	if name == "json_search" {
		args, err = resolveJSONSearchEscapeArgs(ctx, proc, builder, args)
		if err != nil {
			return nil, err
		}
	}

	refineDecimalRoundingReturnType(ctx, name, args, argsType, &returnType, builder)

	// return new expr
	Typ := makePlan2Type(&returnType)
	Typ.NotNullable = function.DeduceNotNullable(funcID, args)
	expr := &Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: getFunctionObjRef(funcID, name),
				Args: args,
			},
		},
		Typ: Typ,
	}
	// On 4.2 binary COALESCE uses the BLOB overload. Keep the bounded
	// VARBINARY result for materialized columns without adding an overload.
	if dateFallback && name == "coalesce" && returnType.Oid == types.T_blob {
		return appendCastBeforeExpr(ctx, expr, makePlan2Type(&dateTarget))
	}
	if impossibleCol != nil {
		return bindImpossibleKey(ctx, bindCtx, expr, impossibleCol)
	}
	if hasCollation && types.T(Typ.Id).IsMySQLString() {
		bindCtx.applyTextCollation(expr, resultCollation)
	}
	if !legacyEpoch && name == "from_unixtime" && len(args) == 1 &&
		types.T(args[0].Typ.Id) == types.T_decimal256 && Typ.Scale == 0 {
		// A saved width-zero slot 3 exposes microseconds on every batch.
		// Bind the fresh conversion at that native precision and project
		// DATETIME(0), so the call stays distinguishable during schema replay
		// and every consumer sees the declared FSP, including nested calls.
		expr.Typ.Width, expr.Typ.Scale = MaxFsp, MaxFsp
		return makePlan2CastExpr(ctx, expr, Typ)
	}
	if name == "unix_timestamp" && len(args) == 1 && Typ.Id == int32(types.T_decimal128) && args[0].Typ.Scale < Typ.Scale {
		// The saved overload produces microseconds at scale 6 on both
		// branches. Keep SQL's declared TIMESTAMP precision on the result.
		target := Typ
		target.Scale = args[0].Typ.Scale
		return makePlan2CastExpr(ctx, expr, target)
	}
	return expr, nil
}

// refineDecimalRoundingReturnType derives the result domain from the input
// and the digits expression. A bound parameter needs one type for every execution.
func refineDecimalRoundingReturnType(
	ctx context.Context,
	name string,
	args []*plan.Expr,
	argsType []types.Type,
	returnType *types.Type,
	builder *QueryBuilder,
) {
	if len(argsType) == 0 || !argsType[0].IsDecimal() {
		return
	}
	directed := name == "ceil" || name == "ceiling" || name == "floor"
	if !directed && name != "round" && name != "truncate" {
		return
	}
	input := argsType[0]
	physicalPrecision := input.Oid.ToType().Width
	maxPrecision := min(physicalPrecision, 65) // SQL DECIMAL precision limit
	inputWidth := input.Width
	if inputWidth <= 0 {
		// Synthesized decimals, such as unary minus of BIGINT UNSIGNED,
		// can have unspecified precision. Use the SQL family bound
		// even when rounding leaves the input scale unchanged.
		inputWidth = maxPrecision
		returnType.Width = inputWidth
	} else if inputWidth > maxPrecision {
		// Internal Decimal256 expressions (e.g. COALESCE(DECIMAL(38,0),
		// DECIMAL(38,38)) -> Decimal256(76,38)) can exceed the 65-digit
		// SQL declaration cap up to the physical family capacity.
		maxPrecision = physicalPrecision
	}
	integerDigits := max(inputWidth-input.Scale, 0)
	digits := int64(0)
	if len(args) == 2 {
		resolved, isNull, ok := resolveDecimalRoundingDigits(ctx, args[1], builder)
		if isNull {
			return
		}
		if !ok {
			if directed {
				returnType.Width = maxPrecision
				// A negative position can produce a power of ten anywhere in
				// the literal's integer domain. Keep that many integer digits
				// alongside the original scale for positive positions. For
				// example, DECIMAL(16,15) needs 18+15 digits, not 18 total.
				if input.Scale > 0 && containsDynamicParam(args[1]) {
					width := maxPrecision + input.Scale
					switch input.Oid {
					case types.T_decimal64:
						*returnType = types.New(types.T_decimal128, width, input.Scale)
					case types.T_decimal128:
						*returnType = types.New(types.T_decimal256, width, input.Scale)
					case types.T_decimal256:
						// SQL inputs can still use spare physical precision for the scale.
						returnType.Width = min(width, physicalPrecision)
					}
				}
			} else if name == "round" {
				returnType.Width = min(inputWidth+1, maxPrecision)
			}
			return
		}
		digits = resolved
	}
	if digits >= int64(input.Scale) {
		return
	}
	returnType.Scale = int32(max(digits, 0))
	if digits < 0 && !directed {
		// Preserve the conservative negative-D envelope. ROUND can carry
		// into the next integer digit, while TRUNCATE cannot.
		if name == "round" {
			returnType.Width = max(inputWidth, min(integerDigits+1, maxPrecision))
		}
		return
	}
	precision := integerDigits + returnType.Scale
	if name != "truncate" {
		precision++
	}
	if directed && digits < 0 {
		// Directed rounding can reach a quantum beyond the input domain.
		// Clamp the position before negating it, including INT64_MIN.
		position := max(digits, -int64(maxPrecision))
		precision = max(precision, 1-int32(position))
	}
	returnType.Width = min(max(precision, 1), maxPrecision)
}

func resolveDecimalRoundingDigits(
	ctx context.Context,
	arg *plan.Expr,
	builder *QueryBuilder,
) (int64, bool, bool) {
	if digits, isNull, handled, ok := literalDecimalRoundingDigits(arg); handled {
		return digits, isNull, ok
	}
	if builder == nil || builder.compCtx == nil || builder.odkuValidationParams != nil ||
		defines.IsAuthorizationViewBinding(ctx) {
		return 0, false, false
	}
	proc := builder.compCtx.GetProcess()
	if proc == nil || proc.Ctx == nil || proc.Mp() == nil {
		return 0, false, false
	}
	folded, ok := evalConstantRoundingDigitsExpr(arg, proc, builder.isPrepareStatement)
	if !ok || folded == nil {
		return 0, false, false
	}
	digits, isNull, _, ok := literalDecimalRoundingDigits(folded)
	return digits, isNull, ok
}

// evalConstantRoundingDigitsExpr lazily evaluates deterministic constant
// expressions for rounding-digit metadata derivation without executing
// unreachable CASE/IF/COALESCE branches or freezing sql_mode-dependent
// temporal casts during PREPARE.
func evalConstantRoundingDigitsExpr(
	expr *plan.Expr,
	proc *process.Process,
	isPrepared bool,
) (*plan.Expr, bool) {
	switch e := expr.GetExpr().(type) {
	case *plan.Expr_Lit, *plan.Expr_T, *plan.Expr_Vec:
		return expr, true
	case *plan.Expr_List:
		items := make([]*plan.Expr, len(e.List.List))
		for i, item := range e.List.List {
			folded, ok := evalConstantRoundingDigitsExpr(item, proc, isPrepared)
			if !ok {
				return nil, false
			}
			items[i] = folded
		}
		copied := *expr
		copied.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
		folded, err := ConstantFold(batch.EmptyForConstFoldBatch, &copied, proc, false, true)
		return folded, err == nil
	case *plan.Expr_F:
		fn := e.F
		f, exists := function.GetFunctionByIdWithoutError(fn.Func.GetObj())
		if !exists || f.CannotFold() || f.IsRealTimeRelated() || f.IsAgg() || f.IsWin() {
			return nil, false
		}
		if isPrepared && isSqlModeDependentTemporalCastFn(fn) {
			return nil, false
		}
		fid, _ := function.DecodeOverloadID(fn.Func.GetObj())
		args := make([]*plan.Expr, len(fn.Args))
		switch fid {
		case function.CASE:
			for i := range fn.Args {
				args[i] = makeTypedNull(fn.Args[i].Typ)
			}
			matched := false
			for i := 0; i+1 < len(fn.Args); i += 2 {
				cond, ok := evalConstantRoundingDigitsExpr(fn.Args[i], proc, isPrepared)
				if !ok {
					return nil, false
				}
				args[i] = cond
				if lit := cond.GetLit(); lit != nil && !lit.Isnull && lit.GetBval() {
					branch, ok := evalConstantRoundingDigitsExpr(fn.Args[i+1], proc, isPrepared)
					if !ok {
						return nil, false
					}
					args[i+1] = branch
					matched = true
					break
				}
			}
			if !matched && len(fn.Args)%2 == 1 {
				branch, ok := evalConstantRoundingDigitsExpr(fn.Args[len(fn.Args)-1], proc, isPrepared)
				if !ok {
					return nil, false
				}
				args[len(fn.Args)-1] = branch
			}

		case function.IFF:
			for i := range fn.Args {
				args[i] = makeTypedNull(fn.Args[i].Typ)
			}
			cond, ok := evalConstantRoundingDigitsExpr(fn.Args[0], proc, isPrepared)
			if !ok {
				return nil, false
			}
			args[0] = cond
			truthy, ok := evalConstantIffCondition(cond, proc)
			if !ok {
				return nil, false
			}
			selected := 2
			if truthy {
				selected = 1
			}
			branch, ok := evalConstantRoundingDigitsExpr(fn.Args[selected], proc, isPrepared)
			if !ok {
				return nil, false
			}
			args[selected] = branch

		case function.COALESCE:
			for i := range fn.Args {
				args[i] = makeTypedNull(fn.Args[i].Typ)
			}
			for i, arg := range fn.Args {
				val, ok := evalConstantRoundingDigitsExpr(arg, proc, isPrepared)
				if !ok {
					return nil, false
				}
				args[i] = val
				if lit := val.GetLit(); lit == nil || !lit.Isnull {
					break
				}
			}

		default:
			for i, arg := range fn.Args {
				folded, ok := evalConstantRoundingDigitsExpr(arg, proc, isPrepared)
				if !ok {
					return nil, false
				}
				args[i] = folded
			}
		}
		copiedFn := *fn
		copiedFn.Args = args
		if rule.IsDivisionByZeroConstant(&copiedFn) {
			return nil, false
		}
		copied := *expr
		copied.Expr = &plan.Expr_F{F: &copiedFn}
		vec, free, err := colexec.GetReadonlyResultFromExpression(proc, &copied, []*batch.Batch{batch.EmptyForConstFoldBatch})
		if err != nil {
			return nil, false
		}
		defer free()
		if c := rule.GetConstantValue(vec, false, 0); c != nil {
			copied.Typ.Scale = vec.GetType().Scale
			copied.Typ.Width = vec.GetType().Width
			copied.Typ.NotNullable = !c.Isnull
			copied.Expr = &plan.Expr_Lit{Lit: c}
			return &copied, true
		}
		// Non-null values without a plan.Literal representation (e.g. Decimal256)
		// still evaluated cleanly; keep the rewritten deterministic subtree so
		// enclosing casts or truth checks can resolve the final scalar value.
		return &copied, true
	default:
		return nil, false
	}
}

func evalConstantIffCondition(cond *plan.Expr, proc *process.Process) (bool, bool) {
	if lit := cond.GetLit(); lit != nil {
		if lit.Isnull {
			return false, true
		}
		if b, ok := lit.GetValue().(*plan.Literal_Bval); ok {
			return b.Bval, true
		}
	}
	vec, free, err := colexec.GetReadonlyResultFromExpression(proc, cond, []*batch.Batch{batch.EmptyForConstFoldBatch})
	if err == nil {
		defer free()
		truthy, evalErr := function.IffConditionTruthyAt(vec, 0, function.CompatibilityModeFromProcess(proc))
		if evalErr == nil {
			return truthy, true
		}
	}
	return false, false
}

func isSqlModeDependentTemporalCastFn(fn *plan.Function) bool {
	fid, _ := function.DecodeOverloadID(fn.Func.GetObj())
	if fid != function.CAST || len(fn.Args) != 2 {
		return false
	}
	switch types.T(fn.Args[0].Typ.Id) {
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary,
		types.T_blob, types.T_text, types.T_datalink:
	default:
		return false
	}
	switch types.T(fn.Args[1].Typ.Id) {
	case types.T_date, types.T_datetime, types.T_timestamp:
		return true
	default:
		return false
	}
}

func literalDecimalRoundingDigits(expr *plan.Expr) (digits int64, isNull, handled, ok bool) {
	raw := expr
	if fn := raw.GetF(); fn != nil && fn.Func != nil &&
		fn.Func.ObjName == "cast" && len(fn.Args) == 2 &&
		raw.Typ.Id == int32(types.T_int64) {
		if _, slot := function.DecodeOverloadID(fn.Func.GetObj()); slot == 0 {
			raw = fn.Args[0]
		}
	}
	lit := raw.GetLit()
	if lit == nil {
		return 0, false, false, false
	}
	if lit.Isnull {
		return 0, true, true, false
	}
	switch v := lit.GetValue().(type) {
	case *plan.Literal_I64Val:
		return v.I64Val, false, true, true
	case *plan.Literal_I32Val:
		return int64(v.I32Val), false, true, true
	case *plan.Literal_I16Val:
		return int64(v.I16Val), false, true, true
	case *plan.Literal_I8Val:
		return int64(v.I8Val), false, true, true
	case *plan.Literal_U32Val:
		return int64(v.U32Val), false, true, true
	case *plan.Literal_U16Val:
		return int64(v.U16Val), false, true, true
	case *plan.Literal_U8Val:
		return int64(v.U8Val), false, true, true
	case *plan.Literal_U64Val:
		if v.U64Val > math.MaxInt64 {
			return 0, false, true, false
		}
		return int64(v.U64Val), false, true, true
	case *plan.Literal_Bval:
		if v.Bval {
			return 1, false, true, true
		}
		return 0, false, true, true
	case *plan.Literal_Fval:
		return floatLiteralToInt64Digits(float64(v.Fval))
	case *plan.Literal_Dval:
		return floatLiteralToInt64Digits(v.Dval)
	case *plan.Literal_Decimal64Val:
		scaled, err := types.Decimal64(v.Decimal64Val.A).Scale(-raw.Typ.Scale)
		if err != nil {
			return 0, false, true, false
		}
		return int64(scaled), false, true, true
	case *plan.Literal_Decimal128Val:
		dec := types.Decimal128{
			B0_63:   uint64(v.Decimal128Val.A),
			B64_127: uint64(v.Decimal128Val.B),
		}
		scaled, err := dec.Scale(-raw.Typ.Scale)
		if err != nil {
			return 0, false, true, false
		}
		n, err := strconv.ParseInt(scaled.Format(0), 10, 64)
		if err != nil {
			return 0, false, true, false
		}
		return n, false, true, true
	case *plan.Literal_Sval:
		n, err := function.ParseImplicitSignedInt64([]byte(v.Sval), lit.IsBin)
		if err != nil {
			return 0, false, true, false
		}
		return n, false, true, true
	case *plan.Literal_EnumVal:
		return int64(v.EnumVal), false, true, true
	default:
		return 0, false, false, false
	}
}

func floatLiteralToInt64Digits(v float64) (digits int64, isNull, handled, ok bool) {
	r := math.Round(v)
	const maxExclusiveInt64Float = 1 << 63
	if math.IsNaN(r) || math.IsInf(r, 0) || r < math.MinInt64 || r >= maxExclusiveInt64Float {
		return 0, false, true, false
	}
	return int64(r), false, true, true
}

func bindFormattedUnixTime(ctx context.Context, args []*Expr) (*Expr, error) {
	dt, err := BindFuncExprImplByPlanExpr(ctx, "from_unixtime", args[:1])
	if err != nil {
		return nil, err
	}
	format := args[1]
	// DATE_FORMAT treats an empty mask as NULL. FROM_UNIXTIME returns
	// the empty string for a valid datetime, and NULL for an invalid one.
	if lit := format.GetLit(); lit != nil {
		if !lit.Isnull && lit.GetSval() == "" {
			return BindFuncExprImplByPlanExpr(ctx, "left", []*Expr{dt, makePlan2Int64ConstExprWithType(0)})
		}
		return BindFuncExprImplByPlanExpr(ctx, "date_format", []*Expr{dt, format})
	}
	if format.GetP() == nil {
		// A row-dependent or volatile mask must be evaluated exactly once.
		// Prefix one literal character so even an empty mask is nonempty,
		// then remove that character from the formatted result.
		mask, err := BindFuncExprImplByPlanExpr(ctx, "concat", []*Expr{makePlan2StringConstExprWithType(" "), format})
		if err != nil {
			return nil, err
		}
		value, err := BindFuncExprImplByPlanExpr(ctx, "date_format", []*Expr{dt, mask})
		if err != nil {
			return nil, err
		}
		return BindFuncExprImplByPlanExpr(ctx, "substring", []*Expr{value, makePlan2Int64ConstExprWithType(2)})
	}
	// A parameter is constant across the batch, so IF evaluates only one
	// arm. Remapping mutates both arms in place before execution.
	formatted, err := BindFuncExprImplByPlanExpr(ctx, "date_format", []*Expr{dt, format})
	if err != nil {
		return nil, err
	}
	empty, err := BindFuncExprImplByPlanExpr(ctx, "left", []*Expr{DeepCopyExpr(dt), makePlan2Int64ConstExprWithType(0)})
	if err != nil {
		return nil, err
	}
	length, err := BindFuncExprImplByPlanExpr(ctx, "length", []*Expr{DeepCopyExpr(format)})
	if err != nil {
		return nil, err
	}
	isEmpty, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{length, makePlan2Int64ConstExprWithType(0)})
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(ctx, "if", []*Expr{isEmpty, empty, formatted})
}

// In a numeric comparison the bound SET column supplies only its uint64 bitmap.
// Otherwise, the comparison binder can copy the SET collation to a numeric
// cast target and turn an integer literal into a SET with an empty member.
func normalizeSetNumericComparison(name string, args []*Expr) *Expr {
	if len(args) != 2 {
		return nil
	}
	switch name {
	case "=", "!=", "<>", "<", "<=", ">", ">=", "<=>":
	default:
		return nil
	}
	for i, arg := range args {
		other := args[1-i]
		if arg.GetCol() == nil || !isSetPlanType(&arg.Typ) ||
			isSetPlanType(&other.Typ) || !makeTypeByPlan2Type(other.Typ).IsNumeric() {
			continue
		}
		bitmap := *arg
		bitmap.Typ.Enumvalues = ""
		bitmap.Typ.EnumEncoding = 0
		bitmap.Typ.EnumCollation = 0
		args[i] = &bitmap
		return &bitmap
	}
	return nil
}

// normalizeTemporalComparisonArgs preserves fractional text bounds and selects
// the physical TIMESTAMP domain for mixed scalar comparisons and join keys.
func normalizeTemporalComparisonArgs(
	ctx context.Context,
	name string,
	args []*Expr,
	argsType []types.Type,
) (bool, error) {
	switch name {
	case "=", "<", "<=", ">", ">=", "<>", "!=", "<=>":
		if len(argsType) != 2 {
			return false, nil
		}
	case "between":
		if len(argsType) != 3 {
			return false, nil
		}
	default:
		return false, nil
	}
	hasDatetime, hasTimestamp, hasText := false, false, false
	for _, typ := range argsType {
		switch {
		case typ.Oid == types.T_datetime:
			hasDatetime = true
		case typ.Oid == types.T_timestamp:
			hasTimestamp = true
		case typ.Oid.IsMySQLString(), typ.Oid == types.T_any:
			hasText = true
		default:
			return false, nil
		}
	}
	if hasText && (hasDatetime || hasTimestamp) {
		// Cast the text at full precision while leaving temporal columns
		// available for index and zonemap predicates. A TIMESTAMP cast
		// interprets the text in the session time zone.
		domain := types.T_datetime
		if !hasDatetime {
			domain = types.T_timestamp
		}
		target := domain.ToTypeWithScale(MaxFsp)
		target.Width = MaxFsp
		for i, typ := range argsType {
			if typ.Oid.IsMySQLString() || typ.Oid == types.T_any {
				input := args[i]
				if typ.Oid == types.T_any && input.GetP() != nil {
					param := *input
					param.Typ = makeSimplePlan2Type(types.T_text)
					input = &param
				}
				expr, err := appendCastBeforeExpr(ctx, input, makePlan2Type(&target))
				if err != nil {
					return false, err
				}
				args[i], argsType[i] = expr, target
			}
		}
		return true, nil
	}
	if len(argsType) != 2 ||
		!((argsType[0].Oid == types.T_datetime && argsType[1].Oid == types.T_timestamp) ||
			(argsType[0].Oid == types.T_timestamp && argsType[1].Oid == types.T_datetime)) {
		return false, nil
	}

	datetimeIndex, timestampIndex := 0, 1
	if argsType[0].Oid == types.T_timestamp {
		datetimeIndex, timestampIndex = 1, 0
	}
	// Keep a DATETIME column visible for timezone-aware zonemap pruning.
	if args[datetimeIndex].GetCol() != nil && isRuntimeConstExpr(args[timestampIndex]) {
		return false, nil
	}
	// DATETIME-to-TIMESTAMP uses the full signed timestamp carrier without
	// assignment range checks. Scale 6 preserves every microsecond.
	targetType := types.T_timestamp.ToTypeWithScale(6)
	targetType.Width = 6
	casted, err := appendCastBeforeExpr(ctx, args[datetimeIndex], makePlan2Type(&targetType))
	if err != nil {
		return false, err
	}
	args[datetimeIndex] = casted
	argsType[datetimeIndex] = targetType
	return true, nil
}

func invalidUTCFunctionFSPError(ctx context.Context, name string) error {
	return moerr.NewInvalidInputf(ctx, "%s fractional seconds precision must be an integer literal between 0 and 6", strings.ToUpper(name))
}

func utcFunctionFSPFromPlanExpr(ctx context.Context, name string, expr *Expr) (int32, error) {
	literal := expr.GetLit()
	if literal == nil || literal.Isnull {
		return 0, invalidUTCFunctionFSPError(ctx, name)
	}
	fsp, ok := literal.GetValue().(*plan.Literal_I64Val)
	if !ok {
		return 0, invalidUTCFunctionFSPError(ctx, name)
	}
	if fsp.I64Val < 0 {
		return 0, moerr.NewInvalidArg(ctx, name, fmt.Sprintf("negative precision %d specified", fsp.I64Val))
	}
	if fsp.I64Val > 6 {
		return 0, moerr.NewErrTooBigPrecision(ctx, fsp.I64Val, name, 6)
	}
	return int32(fsp.I64Val), nil
}

func adjustControlFlowStringMetadata(name string, args []*Expr, argTypes []types.Type, returnType *types.Type) {
	if returnType.Oid != types.T_varchar {
		return
	}

	valueIndexes := controlFlowValueIndexes(name, len(args))
	if len(valueIndexes) == 0 {
		return
	}

	hasString := false
	hasNumeric := false
	width := int32(0)
	for _, idx := range valueIndexes {
		if idx >= len(argTypes) {
			return
		}
		typ := argTypes[idx]
		if typ.Oid.IsMySQLString() {
			hasString = true
		} else if typ.Oid.IsInteger() || typ.Oid.IsFloat() || typ.Oid.IsDecimal() {
			hasNumeric = true
		} else {
			continue
		}
		if candidate := controlFlowStringWidth(args[idx], typ); candidate > width {
			width = candidate
		}
	}
	if hasString && hasNumeric && width > 0 {
		returnType.Width = width
	}
}

func controlFlowStringWidth(expr *Expr, typ types.Type) int32 {
	if typ.Oid.IsMySQLString() {
		return typ.Width
	}
	if typ.Oid.IsDecimal() {
		return decimalDisplayWidth(typ)
	}
	if lit := expr.GetLit(); lit != nil && !lit.Isnull {
		switch value := lit.Value.(type) {
		case *plan.Literal_I8Val:
			return signedIntegerLiteralWidth(int64(value.I8Val))
		case *plan.Literal_I16Val:
			return signedIntegerLiteralWidth(int64(value.I16Val))
		case *plan.Literal_I32Val:
			return signedIntegerLiteralWidth(int64(value.I32Val))
		case *plan.Literal_I64Val:
			return signedIntegerLiteralWidth(value.I64Val)
		case *plan.Literal_U8Val:
			return int32(len(strconv.FormatUint(uint64(value.U8Val), 10)))
		case *plan.Literal_U16Val:
			return int32(len(strconv.FormatUint(uint64(value.U16Val), 10)))
		case *plan.Literal_U32Val:
			return int32(len(strconv.FormatUint(uint64(value.U32Val), 10)))
		case *plan.Literal_U64Val:
			return int32(len(strconv.FormatUint(value.U64Val, 10)))
		}
	}
	if typ.Oid.IsInteger() {
		width := integerMetadataWidth(typ.Oid)
		if typ.Oid.IsSignedInt() {
			width++
		}
		return width
	}
	return typ.Width
}

// decimalDisplayWidth returns the maximum byte width of a DECIMAL value after
// it is converted to a control-flow VARCHAR result. Decimal precision counts
// only significant digits, so it excludes the optional sign, decimal point,
// and (for DECIMAL(M, M)) the displayed leading zero.
func decimalDisplayWidth(typ types.Type) int32 {
	precision := typ.Width
	if precision <= 0 {
		return types.MaxVarcharLen
	}

	width := int64(precision) // significant digits
	if typ.Scale > 0 {
		width++ // decimal point
		if typ.Scale >= precision {
			width++ // leading zero before the decimal point
		}
	}
	width++ // optional sign
	if width > int64(types.MaxVarcharLen) {
		return types.MaxVarcharLen
	}
	return int32(width)
}

func signedIntegerLiteralWidth(value int64) int32 {
	width := int32(len(strconv.FormatInt(value, 10)))
	if value >= 0 {
		width++
	}
	return width
}

func integerMetadataWidth(oid types.T) int32 {
	switch oid {
	case types.T_int8, types.T_uint8:
		return 3
	case types.T_int16, types.T_uint16:
		return 5
	case types.T_int32, types.T_uint32:
		return 10
	case types.T_int64:
		return 19
	case types.T_uint64:
		return 20
	default:
		return 0
	}
}

// MySQL compares scalar TIME expressions to strings as text, but converts a
// constant string or direct prepared parameter to TIME(scale) when the TIME
// side is a column.
func normalizeTimeStringComparisonArgs(ctx context.Context, name string, args []*Expr) error {
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
		if len(args) != 2 || !isTimeStringComparisonPair(args[0], args[1]) {
			return nil
		}
		if isTimeColumnStringLiteralOrDirectParamPair(args[0], args[1]) {
			return nil
		}
	case "between":
		if len(args) != 3 || !allTimeOrCharacterString(args) {
			return nil
		}
		if args[0].Typ.Id == int32(types.T_time) && args[0].GetCol() != nil &&
			isTimeValueOrCharacterStringLiteralOrDirectParam(args[1]) &&
			isTimeValueOrCharacterStringLiteralOrDirectParam(args[2]) {
			return nil
		}
	default:
		return nil
	}

	varchar := types.T_varchar.ToType()
	varcharType := makePlan2Type(&varchar)
	for i, arg := range args {
		if arg.Typ.Id != int32(types.T_time) {
			continue
		}
		castExpr, err := appendCastBeforeExpr(ctx, arg, varcharType)
		if err != nil {
			return err
		}
		args[i] = castExpr
	}
	return nil
}

func isTimeStringComparisonPair(left, right *Expr) bool {
	return (left.Typ.Id == int32(types.T_time) && isCharacterStringType(right.Typ.Id)) ||
		(right.Typ.Id == int32(types.T_time) && isCharacterStringType(left.Typ.Id))
}

func isTimeColumnStringLiteralOrDirectParamPair(left, right *Expr) bool {
	return (left.Typ.Id == int32(types.T_time) && left.GetCol() != nil && isCharacterStringLiteralOrDirectParam(right)) ||
		(right.Typ.Id == int32(types.T_time) && right.GetCol() != nil && isCharacterStringLiteralOrDirectParam(left))
}

func allTimeOrCharacterString(args []*Expr) bool {
	hasTime := false
	hasString := false
	for _, arg := range args {
		switch {
		case arg.Typ.Id == int32(types.T_time):
			hasTime = true
		case isCharacterStringType(arg.Typ.Id):
			hasString = true
		default:
			return false
		}
	}
	return hasTime && hasString
}

func isCharacterStringLiteral(expr *Expr) bool {
	return isCharacterStringType(expr.Typ.Id) && expr.GetLit() != nil
}

// A character peer is a JSON string scalar, even when its contents parse
// as a document. Keep join keys separate and leave markers to the runtime
// comparator, which knows whether a binding is numeric or textual.
func bindJSONStringEquality(ctx context.Context, args []*Expr) ([]*Expr, error) {
	if len(args) != 2 {
		return args, nil
	}
	for i, peer := range args {
		if args[1-i].Typ.Id != int32(types.T_json) || !isCharacterStringType(peer.Typ.Id) || isDirectDynamicParam(peer) {
			continue
		}
		if ctx.Value(legacyJSONStringEqualityKey{}) != nil {
			return args, nil
		}
		key, err := BindFuncExprImplByPlanExpr(ctx, function.JSONStringScalarName, []*Expr{peer})
		if err != nil {
			return nil, err
		}
		out := []*Expr{args[0], args[1]}
		out[i] = key
		return out, nil
	}
	return args, nil
}

func isCharacterStringLiteralOrDirectParam(expr *Expr) bool {
	return isCharacterStringLiteral(expr) ||
		(isCharacterStringType(expr.Typ.Id) && isDirectDynamicParam(expr))
}

func isTimeValueOrCharacterStringLiteralOrDirectParam(expr *Expr) bool {
	return expr.Typ.Id == int32(types.T_time) || isCharacterStringLiteralOrDirectParam(expr)
}

func isCharacterStringType(typeID int32) bool {
	switch types.T(typeID) {
	case types.T_char, types.T_varchar, types.T_text:
		return true
	default:
		return false
	}
}

// The parser expands ->> to JSON_UNQUOTE(JSON_EXTRACT(...)). Do not
// change ordinary VARCHAR comparisons or look through an explicit cast.
func isUnquotedJSONExtract(expr *Expr) bool {
	if expr.Typ.Id != int32(types.T_varchar) {
		return false
	}
	fn := expr.GetF()
	return fn.GetFunc().GetObjName() == "json_unquote" && len(fn.Args) == 1 &&
		fn.Args[0].GetF().GetFunc().GetObjName() == "json_extract"
}

// jsonTextNumericOperand returns the direct ->> operand when SQL numeric
// comparison applies. A marker may supply a number at execution. A typed
// JSON operand has its own comparison rules, even alongside ->>.
func jsonTextNumericOperand(ctx context.Context, args []*Expr) int {
	extract := -1
	for i, arg := range args {
		if arg.Typ.Id == int32(types.T_json) {
			return -1
		}
		if isUnquotedJSONExtract(arg) {
			extract = i
		}
	}
	if extract >= 0 && ctx.Value(legacyJSONTextComparisonKey{}) == nil {
		for _, arg := range args {
			if isDirectDynamicParam(arg) || makeTypeByPlan2Expr(arg).IsNumeric() {
				return extract
			}
		}
	}
	return -1
}

// The numeric peer of unquoted JSON participates in a REAL comparison.
// A scaled FLOAT needs its SQL value without the range check of assignment.
func bindJSONTextNumber(ctx context.Context, arg *Expr) (*Expr, error) {
	if types.T(arg.Typ.Id) == types.T_float32 && arg.Typ.Width > 0 && arg.Typ.Scale > 0 {
		return BindFuncExprImplByPlanExpr(ctx, function.JSONNumericKeyName, []*Expr{arg})
	}
	return appendCastBeforeExpr(ctx, arg, makeSimplePlan2Type(types.T_float64))
}

func (b *baseBinder) bindRangeComparison(args []*Expr) (string, []*Expr, error) {
	ctx := b.GetContext()
	if len(args) != 3 || jsonTextNumericOperand(ctx, args) < 0 || useCollatedRange(args, b.ctx) {
		return rewriteCollatedRange(ctx, args, b.ctx)
	}

	// A third operand may have a numeric representation only in this
	// comparison (e.g. an ENUM ordinal). Ask BETWEEN for that conversion
	// without guessing from the storage type or casting the JSON text
	// through an integer. Leave nonnumeric contracts to ordinary binding.
	for i, arg := range args {
		t := makeTypeByPlan2Expr(arg)
		if t.IsNumeric() || t.Oid.IsMySQLString() || isNullLiteralExpr(arg) {
			continue
		}
		targets, ok := mysqlSpecialNumericFunctionTargets(ctx, "between", args)
		if !ok || !targets[i].IsNumeric() {
			return "between", args, nil
		}
		var err error
		args[i], err = appendCastBeforeExpr(ctx, arg, makePlan2Type(&targets[i]))
		if err != nil {
			return "", nil, err
		}
	}
	for i, arg := range args {
		var err error
		t := makeTypeByPlan2Expr(arg)
		switch {
		case t.Oid == types.T_float64:
			continue
		case t.IsNumeric():
			args[i], err = bindJSONTextNumber(ctx, arg)
		case isNullLiteralExpr(arg):
			args[i], err = appendCastBeforeExpr(ctx, arg, makeSimplePlan2Type(types.T_varchar))
		}
		if err != nil {
			return "", nil, err
		}
	}
	return function.JSONNumericCompareName, args, nil
}

// Preserve both operand types. Neither a cast of the document
// nor a hash/index lookup on its raw bytes implements mixed numeric equality.
func bindJSONNumericComparison(ctx context.Context, name string, args []*Expr) ([]*Expr, error) {
	if len(args) != 2 {
		return args, nil
	}
	var doc int
	switch {
	case args[0].Typ.Id == int32(types.T_json):
		doc = 0
	case args[1].Typ.Id == int32(types.T_json):
		doc = 1
	default:
		doc = jsonTextNumericOperand(ctx, args)
		if doc < 0 {
			return args, nil
		}
	}
	peer := args[1-doc]
	typed := args[doc].Typ.Id == int32(types.T_json)
	if typed && !function.IsJSONNumericPeer(types.T(peer.Typ.Id)) && !isDirectDynamicParam(peer) {
		return args, nil
	}
	if !typed && makeTypeByPlan2Expr(peer).IsNumeric() {
		// Separate REAL keys retain hash joins. Only the unquoted
		// side needs text conversion and truncation diagnostics.
		keys := make([]*Expr, 2)
		key, err := BindFuncExprImplByPlanExpr(ctx, function.JSONNumericKeyName, []*Expr{args[doc]})
		if err != nil {
			return nil, err
		}
		keys[doc] = key
		keys[1-doc], err = bindJSONTextNumber(ctx, peer)
		return keys, err
	}
	// A single expression spanning both sides of a join would force a
	// quadratic pairwise scan. Bind each key in the same numeric domain.
	if (name == "=" || name == "<=>") && function.IsJSONNumericPeer(types.T(peer.Typ.Id)) &&
		!rule.IsConstant(peer, true) && !rule.IsConstant(args[doc], true) {
		keys := make([]*Expr, 2)
		if types.T(peer.Typ.Id).IsInteger() {
			key, err := BindFuncExprImplByPlanExpr(ctx, function.JSONNumericKeyName, []*Expr{args[doc]})
			if err != nil {
				return nil, err
			}
			keys[doc] = key
			keys[1-doc], err = appendCastBeforeExpr(ctx, peer, Type{Id: int32(types.T_decimal128), Width: 20})
			return keys, err
		}
		for i, arg := range args {
			key, err := BindFuncExprImplByPlanExpr(ctx, function.JSONNumericKeyName, []*Expr{arg, makePlan2Int64ConstExprWithType(int64(peer.Typ.Id))})
			if err != nil {
				return nil, err
			}
			keys[i] = key
		}
		return keys, nil
	}
	mode := function.JSONCompareEquality
	switch name {
	case "<", "<=", ">", ">=":
		mode = function.JSONCompareOrdering
	case "<=>":
		mode = function.JSONCompareNullSafe
	}
	cmp, err := BindFuncExprImplByPlanExpr(ctx, function.JSONNumericCompareName, []*Expr{
		args[doc], peer, makePlan2Int64ConstExprWithType(mode),
	})
	if err != nil {
		return nil, err
	}
	out := make([]*Expr, 2)
	out[doc], out[1-doc] = cmp, makePlan2Int64ConstExprWithType(0)
	return out, nil
}

func isDirectDynamicParam(expr *Expr) bool {
	_, ok := expr.Expr.(*plan.Expr_P)
	return ok
}

func (b *baseBinder) bindNumVal(astExpr *tree.NumVal, typ Type) (*Expr, error) {
	// over_int64_err := moerr.NewInternalError(b.GetContext(), "", "Constants over int64 will support in future version.")
	// rewrite the hexnum process logic
	// for float64, if the number is over 1<<53-1,it will lost, so if typ is float64,
	// don't cast 0xXXXX as float64, use the uint64
	returnDecimalExpr := func(val string) (*Expr, error) {
		if !typ.IsEmpty() {
			return appendCastBeforeExpr(b.GetContext(), makePlan2StringConstExprWithType(val), typ)
		}
		return makePlan2DecimalExprWithType(b.GetContext(), val)
	}

	returnHexNumExpr := func(val string, isBin ...bool) (*Expr, error) {
		if !typ.IsEmpty() {
			isFloat := typ.Id == int32(types.T_float32) || typ.Id == int32(types.T_float64)
			return appendCastBeforeExpr(b.GetContext(), makePlan2StringConstExprWithType(val, isBin[0]), typ, isBin[0], isFloat)
		}
		return makePlan2StringConstExprWithType(val, isBin...), nil
	}

	switch astExpr.ValType {
	case tree.P_null:
		return makePlan2NullConstExprWithType(), nil
	case tree.P_bool:
		val := astExpr.Bool()
		return makePlan2BoolConstExprWithType(val), nil
	case tree.P_int64:
		val, ok := astExpr.Int64()
		if !ok {
			return nil, moerr.NewInvalidInputf(b.GetContext(), "invalid int value '%s'", astExpr.String())
		}
		expr := makePlan2Int64ConstExprWithType(val)
		if !typ.IsEmpty() && typ.Id == int32(types.T_varchar) {
			return appendCastBeforeExpr(b.GetContext(), expr, typ)
		}
		return expr, nil
	case tree.P_uint64:
		val, ok := astExpr.Uint64()
		if !ok {
			return nil, moerr.NewInvalidInputf(b.GetContext(), "invalid int value '%s'", astExpr.String())
		}
		return makePlan2Uint64ConstExprWithType(val), nil
	case tree.P_decimal:
		if !typ.IsEmpty() {
			if typ.Id == int32(types.T_decimal64) {
				d64, err := types.ParseDecimal64(astExpr.String(), typ.Width, typ.Scale)
				if err != nil {
					return nil, err
				}
				return &Expr{
					Expr: &plan.Expr_Lit{
						Lit: &Const{
							Isnull: false,
							Value: &plan.Literal_Decimal64Val{
								Decimal64Val: &plan.Decimal64{A: int64(d64)},
							},
						},
					},
					Typ: typ,
				}, nil
			}
			if typ.Id == int32(types.T_decimal128) {
				d128, err := types.ParseDecimal128(astExpr.String(), typ.Width, typ.Scale)
				if err != nil {
					return nil, err
				}
				a := int64(d128.B0_63)
				b := int64(d128.B64_127)
				return &Expr{
					Expr: &plan.Expr_Lit{
						Lit: &Const{
							Isnull: false,
							Value: &plan.Literal_Decimal128Val{
								Decimal128Val: &plan.Decimal128{A: a, B: b},
							},
						},
					},
					Typ: typ,
				}, nil
			}
			return appendCastBeforeExpr(b.GetContext(), makePlan2StringConstExprWithType(astExpr.String()), typ)
		}
		// Smart type selection for untyped decimal literals
		// Choose decimal64 if value fits, otherwise decimal128
		d128, scale, err := types.Parse128(astExpr.String())
		if err != nil {
			return makePlan2DecimalExprWithType(b.GetContext(), astExpr.String())
		}

		// Check if value fits in decimal64 (18 digits precision)
		// decimal64 max: 999999999999999999 (18 nines)
		maxDecimal64 := uint64(999999999999999999)
		useDecimal64 := d128.B64_127 == 0 && d128.B0_63 <= maxDecimal64 && scale <= 18

		if useDecimal64 {
			d64 := types.Decimal64(d128.B0_63)
			return &Expr{
				Expr: &plan.Expr_Lit{
					Lit: &Const{
						Isnull: false,
						Value: &plan.Literal_Decimal64Val{
							Decimal64Val: &plan.Decimal64{A: int64(d64)},
						},
					},
				},
				Typ: plan.Type{
					Id:          int32(types.T_decimal64),
					Width:       18,
					Scale:       scale,
					NotNullable: true,
				},
			}, nil
		}

		// Use decimal128 for higher precision
		a := int64(d128.B0_63)
		b := int64(d128.B64_127)
		return &Expr{
			Expr: &plan.Expr_Lit{
				Lit: &Const{
					Isnull: false,
					Value: &plan.Literal_Decimal128Val{
						Decimal128Val: &plan.Decimal128{A: a, B: b},
					},
				},
			},
			Typ: plan.Type{
				Id:          int32(types.T_decimal128),
				Width:       38,
				Scale:       scale,
				NotNullable: true,
			},
		}, nil
	case tree.P_float64:
		originString := astExpr.String()
		if !typ.IsEmpty() && types.T(typ.Id).IsDecimal() {
			return returnDecimalExpr(originString)
		}
		if !strings.Contains(originString, "e") {
			expr, err := returnDecimalExpr(originString)
			if err == nil {
				return expr, nil
			}
		}
		floatValue, ok := astExpr.Float64()
		if !ok {
			return returnDecimalExpr(originString)
		}
		return makePlan2Float64ConstExprWithType(floatValue), nil
	case tree.P_hexnum:
		s := astExpr.String()[2:]
		if len(s)%2 != 0 {
			s = string('0') + s
		}
		bytes, _ := hex.DecodeString(s)
		return returnHexNumExpr(string(bytes), true)
	case tree.P_ScoreBinaryHexnum:
		s := astExpr.String()[2:]
		if len(s)%2 != 0 {
			s = string('0') + s
		}
		bytes, _ := hex.DecodeString(s)
		if !typ.IsEmpty() {
			return appendCastBeforeExpr(b.GetContext(), makePlan2VarBinaryConstExprWithType(string(bytes)), typ)
		}
		return makePlan2VarBinaryConstExprWithType(string(bytes)), nil
	case tree.P_ScoreBinary:
		if !typ.IsEmpty() {
			return appendCastBeforeExpr(b.GetContext(), makePlan2VarBinaryConstExprWithType(astExpr.String()), typ)
		}
		return makePlan2VarBinaryConstExprWithType(astExpr.String()), nil
	case tree.P_bit:
		s := astExpr.String()[2:]
		bytes, _ := util.DecodeBinaryString(s)
		return returnHexNumExpr(string(bytes), true)
	case tree.P_char:
		expr := makePlan2StringConstExprWithType(astExpr.String())
		b.ctx.applyExplicitTextCollation(expr, astExpr.ExplicitCollation)
		return expr, nil
	case tree.P_star:
		expr := makePlan2StringConstExprWithType(astExpr.String())
		return expr, nil
	case tree.P_nulltext:
		expr := MakePlan2NullTextConstExprWithType(astExpr.String())
		return expr, nil
	default:
		return nil, moerr.NewInvalidInputf(b.GetContext(), "unsupport value '%s'", astExpr.String())
	}
}

func (b *baseBinder) GetContext() context.Context { return b.sysCtx }

// The normal comparison promotes FLOAT to DOUBLE. Keep the column bare
// only if casting the decimal bound to FLOAT preserves that same value.
func exactFloat32DecimalBound(column types.Type, bound *Expr) bool {
	if column.Width > 0 && column.Scale >= 0 {
		// FLOAT(M,D) assignment also rounds to D places and checks M.
		return false
	}
	target := makeTypeByPlan2Expr(bound)
	// An explicit CAST(9.0 AS DECIMAL) wraps the literal's own cast.
	// Look through it only when it cannot round or overflow.
	if fn := bound.GetF(); fn != nil && fn.Func.GetObjName() == "cast" &&
		len(fn.Args) == 2 && types.T(fn.Args[0].Typ.Id).IsDecimal() {
		if !losslessIndexDecimalBound(fn.Args[0], target) {
			return false
		}
		bound = fn.Args[0]
	}
	value, ok := decimalLiteralCoefficient(bound)
	if !ok {
		return false
	}
	// Match the execution casts: DECIMAL64/128 parse the formatted
	// value, whereas DECIMAL256 converts the scaled coefficient directly.
	var d float64
	if target.Oid == types.T_decimal256 {
		scaled, err := value.Scale(target.Scale - bound.Typ.Scale)
		if err != nil {
			return false
		}
		d = types.Decimal256ToFloat64(scaled, target.Scale)
	} else {
		var err error
		d, err = strconv.ParseFloat(value.Format(bound.Typ.Scale), 64)
		if err != nil {
			return false
		}
	}
	return float64(float32(d)) == d
}

// --- util functions ----

func appendCastBeforeExpr(ctx context.Context, expr *Expr, toType Type, isBin ...bool) (*Expr, error) {
	return appendCastBeforeExprWithOverload(ctx, expr, toType, 0, isBin...)
}

// appendSyntaxExplicitCastBeforeExpr records user syntax without changing
// the ordinary CAST overload or the conversion's width semantics.
func appendSyntaxExplicitCastBeforeExpr(ctx context.Context, expr *Expr, toType Type) (*Expr, error) {
	cast, err := appendCastBeforeExpr(ctx, expr, toType)
	if err == nil {
		if fn := cast.GetF(); fn != nil && fn.Func.GetObjName() == "cast" {
			fn.SyntaxExplicitCast = true
		}
	}
	return cast, err
}

func appendExplicitCastBeforeExpr(ctx context.Context, expr *Expr, toType Type) (*Expr, error) {
	cast, err := appendCastBeforeExprWithOverload(ctx, expr, toType, 1)
	if err != nil {
		return nil, err
	}
	// Keep CAST 1 and leave unrelated stored expressions (including
	// DECIMAL casts) byte-compatible with v4.2.9.
	if legacy, _ := ctx.Value(legacyIntegerCastBindingKey{}).(bool); !legacy {
		source := types.T(expr.Typ.Id)
		if fn := cast.GetF(); fn != nil && types.T(toType.Id).IsInteger() &&
			(source.IsMySQLString() || source == types.T_datalink) {
			fn.SyntaxExplicitCast = true
		}
	}
	return cast, nil
}

// A string consumer reads the value held by the session without first
// converting it through a prepared statement's numeric representation.
func userVariableTextRead(expr *Expr) *Expr {
	v := expr.GetV()
	if v == nil || !v.ValueKindBound || vector.PrepareParamKind(v.ValueKind).IsString() {
		return expr
	}
	read := *expr
	read.Typ = makeSimplePlan2Type(types.T_text)
	return &read
}

func appendCastBeforeExprWithOverload(
	ctx context.Context, expr *Expr, toType Type, overloadID int32, isBin ...bool,
) (*Expr, error) {
	expr, rewritten, err := rewriteMySQLSpecialTypeDisplayCast(ctx, expr, toType)
	if err != nil {
		return nil, err
	}
	if rewritten {
		return expr, nil
	}
	toType.NotNullable = expr.Typ.NotNullable
	argsType := []types.Type{
		makeTypeByPlan2Expr(expr),
		makeTypeByPlan2Type(toType),
	}
	fGet, err := function.GetFunctionByNameWithOverload(ctx, "cast", argsType, overloadID)
	if err != nil {
		return nil, err
	}
	// for 0xXXXX, if the value is over 1<<53-1, when covert it into float64,it will lost, so just change it into uint64
	typ := toType
	if len(isBin) == 2 && isBin[0] && isBin[1] {
		typ.Id = int32(types.T_uint64)
	}
	return &Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: getFunctionObjRef(fGet.GetEncodedOverloadID(), "cast"),
				Args: []*Expr{
					expr,
					{
						Typ: typ,
						Expr: &plan.Expr_T{
							T: &plan.TargetType{},
						},
					},
				},
			},
		},
		Typ: typ,
	}, nil
}

func rewriteMySQLSpecialTypeDisplayCast(ctx context.Context, expr *Expr, toType Type) (*Expr, bool, error) {
	if isNumericAssignmentTarget(toType) {
		// Numeric casts consume the stored ordinal or bitmap. A query
		// boundary may already have recovered it from the display value.
		expr, _ = storedMySQLSpecialTypeExpr(expr)
		if expr.Typ.Id == int32(types.T_enum) && toType.Id == int32(types.T_bit) {
			// BIT has no direct ENUM cast overload.
			converted, err := appendCastBeforeExpr(ctx, expr, Type{Id: int32(types.T_uint64)})
			return converted, false, err
		}
		return expr, false, nil
	}
	if toType.Id != int32(types.T_json) {
		return expr, false, nil
	}
	if isEnumOrSetPlanType(&expr.Typ) {
		displayValue, err := makeEnumOrSetDisplayValue(ctx, expr)
		if err != nil {
			return nil, false, err
		}
		quoted, err := quoteEnumOrSetDisplayValueAsJSON(ctx, displayValue)
		return quoted, err == nil, err
	}
	if isEnumOrSetDisplayValueExpr(expr) {
		quoted, err := quoteEnumOrSetDisplayValueAsJSON(ctx, expr)
		return quoted, err == nil, err
	}
	return expr, false, nil
}

func makeEnumOrSetDisplayValue(ctx context.Context, expr *Expr) (*Expr, error) {
	if expr == nil || !isEnumOrSetPlanType(&expr.Typ) {
		return expr, nil
	}
	indexToValueFun, _, _, err := mysqlSpecialTypeFuncNames(&expr.Typ)
	if err != nil {
		return nil, err
	}
	display, err := BindFuncExprImplByPlanExpr(ctx, indexToValueFun, mysqlSpecialTypeArgs(&expr.Typ, expr))
	if err != nil {
		return nil, err
	}
	(stringCollation{identity: expr.Typ.EnumCollation, rank: 2}).apply(&display.Typ)
	return display, nil
}

func storedSetBitmapExpr(expr *Expr) (*Expr, bool) {
	if !isSetDisplayValueExpr(expr) {
		return expr, false
	}
	fn := expr.GetF()
	if (len(fn.Args) != 2 && len(fn.Args) != 3) || fn.Args[1] == nil {
		return expr, false
	}
	return setStorageBitmap(fn.Args[1]), true
}

func setStorageBitmap(raw *Expr) *Expr {
	bitmap := DeepCopyExpr(raw)
	// The hidden projection is the physical uint64 representation, not a SQL
	// SET value. Clear the member metadata so downstream assignment treats it
	// as an ordinary bitmap and does not convert it back through SET semantics.
	bitmap.Typ.Enumvalues = ""
	bitmap.Typ.EnumEncoding = 0
	bitmap.Typ.EnumCollation = 0
	return bitmap
}

// storedMySQLSpecialTypeExpr removes the presentation wrapper that column
// binding adds for ENUM and SET.  The wrapper is appropriate for ordinary
// string contexts, but numeric contracts must consume the stored ENUM ordinal
// or SET bitmap.  Keep this narrowly structural: only the wrappers made by
// makeEnumOrSetDisplayValue are unwrapped.
func storedMySQLSpecialTypeExpr(expr *Expr) (*Expr, bool) {
	return storedMySQLSpecialTypeExprForBuilder(expr, nil)
}

func storedMySQLSpecialTypeExprForBuilder(expr *Expr, builder *QueryBuilder) (*Expr, bool) {
	if isSetDisplayValueExpr(expr) {
		return storedSetBitmapExpr(expr)
	}
	if expr == nil {
		return expr, false
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != moEnumCastIndexToValueFun || !validMySQLSpecialDisplayCallForBuilder(fn, builder) {
		return expr, false
	}
	return DeepCopyExpr(fn.Args[1]), true
}

// useStoredMySQLSpecialTypesForNumericContract chooses ENUM/SET storage from
// the function overload's bound operand contract, rather than from a small
// collection of AST shapes.  This preserves display labels for string
// functions such as LENGTH while allowing numeric consumers such as ABS,
// comparisons against numeric columns, and IN lists to use MySQL ordinals.
func useStoredMySQLSpecialTypesForNumericContract(ctx context.Context, name string, args []*Expr) []*Expr {
	rawArgs := make([]*Expr, len(args))
	hasSpecialArg := false
	for i, arg := range args {
		raw, unwrapped := storedMySQLSpecialTypeExpr(arg)
		rawArgs[i] = raw
		if !unwrapped {
			continue
		}
		hasSpecialArg = true
	}
	if !hasSpecialArg {
		return args
	}

	// The display-bound operands describe the contract selected for this SQL
	// expression.  In particular, resolving a raw ENUM against a string can
	// itself select a numeric comparison rule, so do not use the raw overload
	// to decide whether the caller asked for numeric semantics.
	targets, shouldCast := mysqlSpecialNumericFunctionTargets(ctx, name, args)
	if !shouldCast {
		return useStoredMySQLSpecialTypesForNumericInList(name, args, rawArgs)
	}
	result := args
	changed := false
	for i, arg := range args {
		if _, unwrapped := storedMySQLSpecialTypeExpr(arg); unwrapped && targets[i].IsNumeric() {
			if !changed {
				result = append([]*Expr(nil), args...)
				changed = true
			}
			result[i] = rawArgs[i]
		}
	}
	return result
}

// stringPlusConcatenates matches the existing varchar '+' overload decision.
func stringPlusConcatenates(args []*Expr) bool {
	return len(args) == 2 && args[0].Typ.Id == int32(types.T_varchar) && args[1].Typ.Id == int32(types.T_varchar)
}

// Storage recovery can be numeric even when the function accepts text directly.
func mysqlSpecialNumericFunctionTargets(ctx context.Context, name string, args []*Expr) ([]types.Type, bool) {
	// BIT_COUNT accepts text directly, so overload resolution alone cannot
	// expose its integer contract for ENUM ordinals and SET bitmaps.
	if name == "bit_count" && len(args) == 1 {
		return []types.Type{types.T_uint64.ToType()}, true
	}
	return mysqlSpecialDisplayCastTargets(ctx, name, args)
}

// A materialized scalar has already lost its storage identity. Only apply
// conversions required by the overload selected for its display type.
func mysqlSpecialDisplayCastTargets(ctx context.Context, name string, args []*Expr) ([]types.Type, bool) {
	displayTypes := make([]types.Type, len(args))
	for i, arg := range args {
		displayTypes[i] = makeTypeByPlan2Expr(arg)
	}
	// A numeric peer fixes the entire unquoted JSON range to REAL. The
	// ordinary BETWEEN overload resolves two comparisons independently
	// and can leave an ENUM or SET display label in one of them.
	if name == "between" && len(args) == 3 && jsonTextNumericOperand(ctx, args) >= 0 &&
		slices.ContainsFunc(displayTypes, types.Type.IsNumeric) {
		if !slices.ContainsFunc(displayTypes, func(t types.Type) bool {
			return !t.IsNumeric() && !t.Oid.IsMySQLString() && t.Oid != types.T_enum
		}) {
			real := types.T_float64.ToType()
			return []types.Type{real, real, real}, true
		}
	}
	resolved, err := function.GetFunctionByName(ctx, name, displayTypes)
	if err != nil {
		return nil, false
	}
	targets, shouldCast := resolved.ShouldDoImplicitTypeCast()
	return targets, shouldCast && len(targets) == len(args)
}

// An IN list is represented as a plan.ExprList and is not assigned one scalar
// cast target by the function registry.  Its already-bound member types are
// therefore the operand contract: use the stored value when all non-NULL
// members are numeric. Mixed lists retain normal string semantics.
func useStoredMySQLSpecialTypesForNumericInList(name string, args, rawArgs []*Expr) []*Expr {
	if !mysqlSpecialNumericInList(name, args) {
		return args
	}
	result := append([]*Expr(nil), args...)
	for i, arg := range args {
		if _, unwrapped := storedMySQLSpecialTypeExpr(arg); unwrapped {
			result[i] = rawArgs[i]
		}
	}
	return result
}

func mysqlSpecialNumericInList(name string, args []*Expr) bool {
	if (name != "in" && name != "not_in" && name != "partition_in") || len(args) != 2 {
		return false
	}
	list := args[1].GetList()
	if list == nil || len(list.List) == 0 {
		return false
	}
	hasNumeric := false
	for _, member := range list.List {
		if lit := member.GetLit(); lit != nil && lit.Isnull {
			continue
		}
		if !makeTypeByPlan2Expr(member).IsNumeric() {
			return false
		}
		hasNumeric = true
	}
	return hasNumeric
}

// useStoredMySQLSpecialTypesForSubqueryComparison preserves the operand
// contract in both directions, inspecting tuple elements independently.
func (b *baseBinder) useStoredMySQLSpecialTypesForSubqueryComparison(
	left, subqueryExpr *Expr, op string,
) (*Expr, error) {
	if left == nil {
		return nil, nil
	}
	node, subCtx := b.subqueryNodeAndContext(subqueryExpr)
	if node == nil || subqueryExpr.GetSub() == nil {
		return left, nil
	}
	rowSize := int(subqueryExpr.GetSub().RowSize)
	if rowSize <= 0 || rowSize > len(node.ProjectList) {
		return left, nil
	}
	projectList := node.ProjectList[:rowSize]
	var rewrittenProjects []*Expr

	// A dynamically typed operand may be numeric at execution even when the
	// prepared plan currently exposes it as text. Do not bind that comparison
	// to a correlated display value without a proven contract.
	leftItems := []*Expr{left}
	if list := left.GetList(); list != nil {
		leftItems = list.List
	}
	if len(leftItems) == len(projectList) {
		for i, item := range leftItems {
			project := projectList[i]
			if item == nil || project == nil {
				continue
			}
			// A SET payload looks numeric, even when the other operand is
			// text. Resolve that slot before either side chooses a numeric
			// domain. Numeric peers still consume the original bitmap.
			if node.NodeType == plan.Node_PROJECT && isSetPlanType(&project.Typ) && types.T(item.Typ.Id).IsMySQLString() {
				if display := subCtx.visibleMemberResult(project, int32(i)); display != nil {
					if rewrittenProjects == nil {
						rewrittenProjects = slices.Clone(node.ProjectList)
					}
					rewrittenProjects[i] = display
				}
			}
			if (!makeTypeByPlan2Expr(project).IsNumeric() && containsDynamicParam(project) && correlatedMySQLSpecialDisplay(b.ctx, item)) ||
				(!makeTypeByPlan2Expr(item).IsNumeric() && containsDynamicParam(item) && correlatedMySQLSpecialDisplay(subCtx, project)) {
				return nil, moerr.NewNYI(b.GetContext(), "dynamic quantified comparison with correlated ENUM/SET display")
			}
		}
	}

	if rewrittenProjects != nil {
		projectList = rewrittenProjects[:rowSize]
	}

	// Decide each side from the original bound pair. Do not let rewriting one
	// side make the other side newly eligible for numeric recovery.
	var rewrittenLeft *Expr
	if list := left.GetList(); list != nil {
		if len(list.List) != len(projectList) {
			return left, nil
		}
		var rewrittenItems []*Expr
		for i, item := range list.List {
			if projectList[i] == nil || !makeTypeByPlan2Expr(projectList[i]).IsNumeric() {
				continue
			}
			if err := rejectNonReversibleCorrelatedNumeric(b.GetContext(), b.ctx, item); err != nil {
				return nil, err
			}
			recovered, changed, err := b.builder.storedMySQLSpecialNumericExpr(
				b.GetContext(), b.ctx, item,
			)
			if err != nil {
				return nil, err
			}
			if changed {
				if rewrittenItems == nil {
					rewrittenItems = append([]*Expr(nil), list.List...)
				}
				rewrittenItems[i] = recovered
			}
		}
		if rewrittenItems != nil {
			rewrittenLeft = DeepCopyExpr(left)
			rewrittenLeft.Expr = &plan.Expr_List{List: &plan.ExprList{List: rewrittenItems}}
		}
	} else if len(projectList) == 1 && projectList[0] != nil && makeTypeByPlan2Expr(projectList[0]).IsNumeric() {
		if err := rejectNonReversibleCorrelatedNumeric(b.GetContext(), b.ctx, left); err != nil {
			return nil, err
		}
		recovered, changed, err := b.builder.storedMySQLSpecialNumericExpr(
			b.GetContext(), b.ctx, left,
		)
		if err != nil {
			return nil, err
		}
		if changed {
			rewrittenLeft = recovered
		}
	}

	for i, project := range projectList {
		if project == nil || i >= len(leftItems) {
			continue
		}
		var recovered *Expr
		var changed bool
		var err error
		switch {
		case numericSubqueryOperandAt(left, i):
			if err := rejectNonReversibleCorrelatedNumeric(b.GetContext(), subCtx, project); err != nil {
				return nil, err
			}
			recovered, changed, err = storedMySQLSpecialNumericProject(b.GetContext(), subCtx, project, int32(i))
		case enumRuntimeParameter(leftItems[i]):
			// The parameter's runtime kind selects ordinal or label comparison.
			// Keep the ordinal available until the comparison is bound.
			recovered, changed, err = enumComparisonOrdinal(project, subCtx, b.builder)
		case (op == "=" || op == "<>" || op == "!=") && enumPlainTextLiteral(leftItems[i]):
			// Resolve a direct display wrapper once. Both collation selection and
			// ordinal recovery otherwise validate the same member domain.
			comparisonProject := project
			if raw, ok := storedMySQLSpecialTypeExprForBuilder(project, b.builder); ok && isEnumPlanType(&raw.Typ) {
				comparisonProject = raw
			}
			selected, found := enumComparisonCollation([]*Expr{leftItems[i], comparisonProject}, subCtx)
			if !found || selected.identity != types.EnumCollationGeneralCI {
				continue
			}
			recovered, changed, err = enumComparisonOrdinal(comparisonProject, subCtx, b.builder)
		default:
			continue
		}
		if err != nil {
			return nil, err
		}
		if changed {
			if rewrittenProjects == nil {
				rewrittenProjects = append([]*Expr(nil), node.ProjectList...)
			}
			rewrittenProjects[i] = recovered
		}
	}

	// Build every potentially failing conversion before publishing either side.
	// Flattening reads ctx.results as well as the root node's ProjectList, so
	// keep those output slots in sync even when the slices do not alias.
	if rewrittenProjects != nil {
		original := node.ProjectList
		node.ProjectList = rewrittenProjects
		if subCtx != nil {
			var rewrittenResults []*Expr
			for i := range projectList {
				if i >= len(subCtx.results) || rewrittenProjects[i] == original[i] {
					continue
				}
				if rewrittenResults == nil {
					rewrittenResults = append([]*Expr(nil), subCtx.results...)
				}
				rewrittenResults[i] = rewrittenProjects[i]
			}
			if rewrittenResults != nil {
				subCtx.results = rewrittenResults
			}
		}
	}
	if rewrittenLeft != nil {
		return rewrittenLeft, nil
	}
	return left, nil
}

func (b *baseBinder) subqueryNodeAndContext(expr *Expr) (*plan.Node, *BindContext) {
	if b == nil || b.builder == nil || b.builder.qry == nil || expr == nil || expr.GetSub() == nil {
		return nil, nil
	}
	nodeID := expr.GetSub().NodeId
	if nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) {
		return nil, nil
	}
	var bindCtx *BindContext
	if int(nodeID) < len(b.builder.ctxByNode) {
		bindCtx = b.builder.ctxByNode[nodeID]
	}
	node := b.builder.qry.Nodes[nodeID]
	if node == nil {
		return nil, bindCtx
	}
	return node, bindCtx
}

func (builder *QueryBuilder) storedMySQLSpecialNumericExpr(
	ctx context.Context, bindCtx *BindContext, expr *Expr,
) (*Expr, bool, error) {
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
		return raw, true, nil
	}
	if bindCtx == nil {
		return expr, false, nil
	}
	storageType := bindCtx.mysqlSpecialNumericOperandType(expr)
	if storageType == nil || !mysqlSpecialOrderTypeReversible(storageType) {
		return expr, false, nil
	}
	recovered, err := builder.numericOrderOperand(ctx, bindCtx, expr, storageType)
	if err != nil {
		return nil, false, err
	}
	return recovered, true, nil
}

func storedMySQLSpecialNumericProject(
	ctx context.Context, bindCtx *BindContext, expr *Expr, projectPos int32,
) (*Expr, bool, error) {
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
		return raw, true, nil
	}
	// DISTINCT and other projections may already expose the stored value.
	if bindCtx == nil || expr == nil || isEnumOrSetPlanType(&expr.Typ) {
		return expr, false, nil
	}
	storageType := bindCtx.mysqlSpecialNumericTypeForProject(projectPos)
	if storageType == nil || !mysqlSpecialOrderTypeReversible(storageType) {
		return expr, false, nil
	}
	recovered, err := makeMySQLSpecialNumericValue(ctx, expr, storageType)
	if err != nil {
		return nil, false, err
	}
	return recovered, true, nil
}

func numericSubqueryOperandAt(left *Expr, index int) bool {
	if left == nil {
		return false
	}
	if list := left.GetList(); list != nil {
		return index < len(list.List) && list.List[index] != nil && makeTypeByPlan2Expr(list.List[index]).IsNumeric()
	}
	return index == 0 && makeTypeByPlan2Expr(left).IsNumeric()
}

func isSetDisplayValueExpr(expr *Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && fn.Func.ObjName == moSetCastIndexToValueFun && validMySQLSpecialDisplayCall(fn)
}

func isEnumDisplayValueExpr(expr *Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && fn.Func.ObjName == moEnumCastIndexToValueFun && validMySQLSpecialDisplayCall(fn)
}

func isEnumOrSetDisplayValueExpr(expr *Expr) bool {
	return isSetDisplayValueExpr(expr) || isEnumDisplayValueExpr(expr)
}

func quoteEnumOrSetDisplayValueAsJSON(ctx context.Context, expr *Expr) (*Expr, error) {
	quoted, err := BindFuncExprImplByPlanExpr(ctx, "json_quote", []*Expr{expr})
	if err != nil {
		return nil, err
	}
	quoted.Typ.NotNullable = expr.Typ.NotNullable
	return quoted, nil
}

func resetDateFunctionArgs(ctx context.Context, dateExpr *Expr, intervalExpr *Expr) ([]*Expr, error) {
	list := intervalExpr.GetList()
	if list == nil || len(list.List) < 2 {
		return nil, moerr.NewInvalidArg(ctx, "interval expression requires a value and a unit", intervalExpr)
	}
	firstExpr := list.List[0]
	secondExpr := list.List[1]

	// MySQL behavior: INTERVAL NULL SECOND is valid and returns NULL at execution time
	// Only date_add(..., null) (without INTERVAL) should return syntax error
	// This is handled in resetDateFunction, not here

	intervalTypeStr := secondExpr.GetLit().GetSval()
	intervalType, err := types.IntervalTypeOf(intervalTypeStr)
	if err != nil {
		return nil, err
	}

	intervalTypeInFunction := &plan.Type{
		Id: int32(types.T_int64),
	}

	if firstExpr.Typ.Id == int32(types.T_varchar) || firstExpr.Typ.Id == int32(types.T_char) {
		s := firstExpr.GetLit().GetSval()
		returnNum, returnType, err := types.NormalizeInterval(s, intervalType)

		if err != nil {
			// MySQL behavior: invalid interval string should return NULL at execution time, not error at parse time
			// Use a special marker value (math.MaxInt64) to indicate invalid interval
			// This will be detected in function execution and return NULL
			returnNum = math.MaxInt64
			returnType = intervalType
		}
		// "date '2020-10-10' - interval 1 Hour"  will return datetime
		// so we rewrite "date '2020-10-10' - interval 1 Hour"  to  "date_add(datetime, 1, hour)"
		if dateExpr.Typ.Id == int32(types.T_date) {
			switch returnType {
			case types.Day, types.Week, types.Month, types.Quarter, types.Year:
			default:
				dateExpr, err = appendCastBeforeExpr(ctx, dateExpr, plan.Type{
					Id: int32(types.T_datetime),
				})

				if err != nil {
					return nil, err
				}
			}
		}
		return []*Expr{
			dateExpr,
			makePlan2Int64ConstExprWithType(returnNum),
			makePlan2Int64ConstExprWithType(int64(returnType)),
		}, nil
	}

	// "date '2020-10-10' - interval 1 Hour"  will return datetime
	// so we rewrite "date '2020-10-10' - interval 1 Hour"  to  "date_add(datetime, 1, hour)"
	if dateExpr.Typ.Id == int32(types.T_date) {
		switch intervalType {
		case types.Day, types.Week, types.Month, types.Quarter, types.Year:
		default:
			dateExpr, err = appendCastBeforeExpr(ctx, dateExpr, plan.Type{
				Id: int32(types.T_datetime),
			})

			if err != nil {
				return nil, err
			}
		}
	}

	// For time units (SECOND, MINUTE, HOUR, DAY), we need to handle decimal/float values
	// by converting them to microseconds. Check if firstExpr is a literal with decimal/float type.
	isTimeUnit := intervalType == types.Second || intervalType == types.Minute ||
		intervalType == types.Hour || intervalType == types.Day
	isDecimalOrFloat := firstExpr.Typ.Id == int32(types.T_decimal64) ||
		firstExpr.Typ.Id == int32(types.T_decimal128) ||
		firstExpr.Typ.Id == int32(types.T_float32) ||
		firstExpr.Typ.Id == int32(types.T_float64)

	// Try to get literal value, either directly or from a cast function
	var lit *plan.Literal
	var innerExpr *plan.Expr // The inner expression (for getting scale from cast target type)
	if firstExpr.GetLit() != nil {
		lit = firstExpr.GetLit()
		innerExpr = firstExpr
	} else if funcExpr, ok := firstExpr.Expr.(*plan.Expr_F); ok && funcExpr.F != nil &&
		funcExpr.F.Func != nil && funcExpr.F.Func.GetObjName() == "cast" {
		// Check if it's a cast function with a literal argument
		if len(funcExpr.F.Args) > 0 && funcExpr.F.Args[0].GetLit() != nil {
			lit = funcExpr.F.Args[0].GetLit()
			innerExpr = firstExpr // Use firstExpr to get the scale from the cast target type
		}
	}

	if isTimeUnit && isDecimalOrFloat && lit != nil {
		// Extract the value from the literal and convert to microseconds
		var floatVal float64
		var hasValue bool

		if !lit.Isnull {
			if dval, ok := lit.Value.(*plan.Literal_Dval); ok {
				floatVal = dval.Dval
				hasValue = true
			} else if fval, ok := lit.Value.(*plan.Literal_Fval); ok {
				floatVal = float64(fval.Fval)
				hasValue = true
			} else if d64val, ok := lit.Value.(*plan.Literal_Decimal64Val); ok {
				// Convert decimal64 to float64
				d64 := types.Decimal64(d64val.Decimal64Val.A)
				scale := innerExpr.Typ.Scale
				if scale < 0 {
					scale = 0
				}
				floatVal = types.Decimal64ToFloat64(d64, scale)
				hasValue = true
			} else if d128val, ok := lit.Value.(*plan.Literal_Decimal128Val); ok {
				// Convert decimal128 to float64
				d128 := types.Decimal128{B0_63: uint64(d128val.Decimal128Val.A), B64_127: uint64(d128val.Decimal128Val.B)}
				scale := innerExpr.Typ.Scale
				if scale < 0 {
					scale = 0
				}
				floatVal = types.Decimal128ToFloat64(d128, scale)
				hasValue = true
			} else if sval, ok := lit.Value.(*plan.Literal_Sval); ok {
				// Handle string literal (from cast function's first argument)
				// Try to parse as decimal128 to get the float value
				d128, scale, err := types.Parse128(sval.Sval)
				if err == nil {
					floatVal = types.Decimal128ToFloat64(d128, scale)
					hasValue = true
				}
			}
		}

		if hasValue {
			// Convert to microseconds based on interval type
			var finalValue int64
			switch intervalType {
			case types.Second:
				// Use math.Round to handle floating point precision issues (e.g., 1.000009 * 1000000 = 1000008.9999999999)
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec)))
			case types.Minute:
				// Use math.Round to handle floating point precision issues
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerMinute)))
			case types.Hour:
				// Use math.Round to handle floating point precision issues
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerHour)))
			case types.Day:
				// Use math.Round to handle floating point precision issues
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerDay)))
			default:
				finalValue = int64(floatVal)
			}
			return []*Expr{
				dateExpr,
				makePlan2Int64ConstExprWithType(finalValue),
				// Use MicroSecond type since we've converted to microseconds
				makePlan2Int64ConstExprWithType(int64(types.MicroSecond)),
			}, nil
		}
	}

	numberExpr, err := appendCastBeforeExpr(ctx, firstExpr, *intervalTypeInFunction)
	if err != nil {
		return nil, err
	}

	return []*Expr{
		dateExpr,
		numberExpr,
		makePlan2Int64ConstExprWithType(int64(intervalType)),
	}, nil
}

func resetDateFunction(ctx context.Context, dateExpr *Expr, intervalExpr *Expr) ([]*Expr, error) {
	// MySQL behavior: NULL literal as interval argument should return syntax error
	if isNullExpr(intervalExpr) {
		return nil, moerr.NewSyntaxError(ctx, "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'null)' at line 1")
	}
	switch intervalExpr.Expr.(type) {
	case *plan.Expr_List:
		return resetDateFunctionArgs(ctx, dateExpr, intervalExpr)
	}
	list := &plan.ExprList{
		List: make([]*Expr, 2),
	}
	list.List[0] = intervalExpr
	strType := &plan.Type{
		Id: int32(types.T_char),
	}
	strExpr := &Expr{
		Expr: &plan.Expr_Lit{
			Lit: &Const{
				Value: &plan.Literal_Sval{
					Sval: "day",
				},
			},
		},
		Typ: *strType,
	}
	list.List[1] = strExpr
	expr := &plan.Expr_List{
		List: list,
	}
	listExpr := &Expr{
		Expr: expr,
	}
	return resetDateFunctionArgs(ctx, dateExpr, listExpr)
}

func resetIntervalFunction(ctx context.Context, intervalExpr *Expr) ([]*Expr, error) {
	return resetIntervalFunctionArgs(ctx, intervalExpr)
}

func resetIntervalFunctionArgs(ctx context.Context, intervalExpr *Expr) ([]*Expr, error) {
	list := intervalExpr.GetList()
	if list == nil || len(list.List) < 2 {
		return nil, moerr.NewInvalidArg(ctx, "interval expression requires a value and a unit", intervalExpr)
	}
	firstExpr := list.List[0]
	secondExpr := list.List[1]

	// MySQL behavior: INTERVAL NULL SECOND is valid and returns NULL at execution time
	// NULL values will be handled at execution time (null1 || null2 check)

	intervalTypeStr := secondExpr.GetLit().GetSval()
	intervalType, err := types.IntervalTypeOf(intervalTypeStr)
	if err != nil {
		return nil, err
	}

	intervalTypeInFunction := &plan.Type{
		Id: int32(types.T_int64),
	}

	if firstExpr.Typ.Id == int32(types.T_varchar) || firstExpr.Typ.Id == int32(types.T_char) {
		s := firstExpr.GetLit().GetSval()
		returnNum, returnType, err := types.NormalizeInterval(s, intervalType)
		if err != nil {
			// MySQL behavior: invalid interval string should return NULL at execution time, not error at parse time
			// Use a special marker value (math.MaxInt64) to indicate invalid interval
			// This will be detected in function execution and return NULL
			returnNum = math.MaxInt64
			returnType = intervalType
		}
		return []*Expr{
			makePlan2Int64ConstExprWithType(returnNum),
			makePlan2Int64ConstExprWithType(int64(returnType)),
		}, nil
	}

	// For time units (SECOND, MINUTE, HOUR, DAY), we need to handle decimal/float values
	// by converting them to microseconds. Check if firstExpr is a literal with decimal/float type.
	isTimeUnit := intervalType == types.Second || intervalType == types.Minute ||
		intervalType == types.Hour || intervalType == types.Day
	isDecimalOrFloat := firstExpr.Typ.Id == int32(types.T_decimal64) ||
		firstExpr.Typ.Id == int32(types.T_decimal128) ||
		firstExpr.Typ.Id == int32(types.T_float32) ||
		firstExpr.Typ.Id == int32(types.T_float64)

	if isTimeUnit && isDecimalOrFloat && firstExpr.GetLit() != nil {
		// Extract the value from the literal and convert to microseconds
		lit := firstExpr.GetLit()
		var floatVal float64
		var hasValue bool

		if !lit.Isnull {
			if dval, ok := lit.Value.(*plan.Literal_Dval); ok {
				floatVal = dval.Dval
				hasValue = true
			} else if fval, ok := lit.Value.(*plan.Literal_Fval); ok {
				floatVal = float64(fval.Fval)
				hasValue = true
			} else if d64val, ok := lit.Value.(*plan.Literal_Decimal64Val); ok {
				// Convert decimal64 to float64
				d64 := types.Decimal64(d64val.Decimal64Val.A)
				scale := firstExpr.Typ.Scale
				if scale < 0 {
					scale = 0
				}
				floatVal = types.Decimal64ToFloat64(d64, scale)
				hasValue = true
			} else if d128val, ok := lit.Value.(*plan.Literal_Decimal128Val); ok {
				// Convert decimal128 to float64
				d128 := types.Decimal128{B0_63: uint64(d128val.Decimal128Val.A), B64_127: uint64(d128val.Decimal128Val.B)}
				scale := firstExpr.Typ.Scale
				if scale < 0 {
					scale = 0
				}
				floatVal = types.Decimal128ToFloat64(d128, scale)
				hasValue = true
			}
		}

		if hasValue {
			// Convert to microseconds based on interval type
			var finalValue int64
			switch intervalType {
			case types.Second:
				// Use math.Round to handle floating point precision issues (e.g., 1.000009 * 1000000 = 1000008.9999999999)
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec)))
			case types.Minute:
				// Use math.Round to handle floating point precision issues
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerMinute)))
			case types.Hour:
				// Use math.Round to handle floating point precision issues
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerHour)))
			case types.Day:
				// Use math.Round to handle floating point precision issues
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerDay)))
			default:
				finalValue = int64(floatVal)
			}
			return []*Expr{
				makePlan2Int64ConstExprWithType(finalValue),
				// Use MicroSecond type since we've converted to microseconds
				makePlan2Int64ConstExprWithType(int64(types.MicroSecond)),
			}, nil
		}
	}

	numberExpr, err := appendCastBeforeExpr(ctx, firstExpr, *intervalTypeInFunction)
	if err != nil {
		return nil, err
	}

	return []*Expr{
		numberExpr,
		makePlan2Int64ConstExprWithType(int64(intervalType)),
	}, nil
}

func intervalUnitIsDayOrLarger(intervalExpr *Expr) bool {
	list := intervalExpr.GetList()
	if list == nil || len(list.List) < 2 {
		return false
	}
	unitStr := list.List[1].GetLit().GetSval()
	iTyp, err := types.IntervalTypeOf(unitStr)
	if err != nil {
		return false
	}
	return types.UnitIsDayOrLarger(iTyp)
}

func handleTupleIn(ctx context.Context, name string, leftList *plan.Expr_List, rightList *plan.ExprList) (*plan.Expr, error) {
	candidates := make([]*plan.Expr, 0, len(rightList.List))

	for _, rightVal := range rightList.List {
		if rightTuple, ok := rightVal.Expr.(*plan.Expr_List); ok {
			if len(leftList.List.List) != len(rightTuple.List.List) {
				return nil, moerr.NewOperandColumns(ctx, len(leftList.List.List))
			}

			equalities := make([]*plan.Expr, 0, len(leftList.List.List))
			for i := 0; i < len(leftList.List.List); i++ {
				leftElem := leftList.List.List[i]
				rightElem := rightTuple.List.List[i]

				eqExpr, err := BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{leftElem, rightElem})
				if err != nil {
					return nil, err
				}
				equalities = append(equalities, eqExpr)
			}

			candidate, err := combinePlanExprsBalanced(ctx, "and", equalities)
			if err != nil {
				return nil, err
			}
			candidates = append(candidates, candidate)

		} else {
			return nil, moerr.NewOperandColumns(ctx, len(leftList.List.List))
		}
	}

	newExpr, err := combinePlanExprsBalanced(ctx, "or", candidates)
	if err != nil {
		return nil, err
	}
	if name == "not_in" {
		return BindFuncExprImplByPlanExpr(ctx, "not", []*plan.Expr{newExpr})
	}
	return newExpr, nil
}

func foldNameConstArgs(ctx context.Context, proc *process.Process, args []*plan.Expr) error {
	if err := validateNameConstArgs(ctx, args, false); err != nil {
		return err
	}

	foldedArg, err := ConstantFold(batch.EmptyForConstFoldBatch, args[1], proc, false, true)
	if err != nil {
		return err
	}
	args[1] = foldedArg

	if args[1].GetLit() == nil {
		return moerr.NewInvalidArg(ctx, "NAME_CONST", "")
	}
	return nil
}

func validateNameConstArgs(
	ctx context.Context,
	args []*plan.Expr,
	allowCanonicalStringCast bool,
) error {
	if len(args) != 2 {
		return moerr.NewInvalidArg(ctx, "NAME_CONST", len(args))
	}

	nameLit := args[0].GetLit()
	if nameLit == nil || nameLit.Isnull ||
		!validNameConstValueExpr(args[1], allowCanonicalStringCast) {
		return moerr.NewInvalidArg(ctx, "NAME_CONST", "")
	}
	return nil
}

func validNameConstValueExpr(arg *plan.Expr, allowCanonicalStringCast bool) bool {
	if arg == nil {
		return false
	}
	if arg.GetLit() != nil {
		return true
	}
	if isDecimalLiteralCast(arg) {
		return true
	}
	if allowCanonicalStringCast && isCanonicalStringLiteralCast(arg) {
		return true
	}
	fn := arg.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 1 {
		return false
	}
	if fn.Func.GetObjName() != "unary_minus" && fn.Func.GetObjName() != "unary_plus" {
		return false
	}
	return fn.Args[0].GetLit() != nil || isDecimalLiteralCast(fn.Args[0])
}

func validNameConstNameAst(args []tree.Expr) bool {
	if len(args) != 2 {
		return false
	}
	name := stripNameConstParens(args[0])
	if nameLit, ok := name.(*tree.NumVal); ok {
		return validNameConstNameLiteral(nameLit)
	}
	return false
}

func validNameConstValueAst(args []tree.Expr, allowCanonicalStringCast bool) bool {
	if len(args) != 2 {
		return false
	}
	return validNameConstLiteralValueAst(args[1], allowCanonicalStringCast)
}

func validNameConstLiteralValueAst(expr tree.Expr, allowCanonicalStringCast bool) bool {
	expr = stripNameConstParens(expr)
	switch value := expr.(type) {
	case *tree.NumVal:
		return true
	case *tree.CastExpr:
		return allowCanonicalStringCast && isCanonicalStringLiteralCastAst(value)
	case *tree.UnaryExpr:
		if value.Op != tree.UNARY_PLUS && value.Op != tree.UNARY_MINUS {
			return false
		}
		_, ok := stripNameConstParens(value.Expr).(*tree.NumVal)
		return ok
	default:
		return false
	}
}

func isCanonicalStringLiteralCastAst(expr tree.Expr) bool {
	castExpr, ok := stripNameConstParens(expr).(*tree.CastExpr)
	if !ok {
		return false
	}
	lit, ok := stripNameConstParens(castExpr.Expr).(*tree.NumVal)
	if !ok || lit.ValType != tree.P_hexnum {
		return false
	}
	target, ok := castExpr.Type.(*tree.T)
	return ok && target.InternalType.Family == tree.StringFamily
}

func isCanonicalStringLiteralCast(expr *plan.Expr) bool {
	if expr == nil || expr.GetF() == nil || expr.GetF().Func == nil {
		return false
	}
	fn := expr.GetF()
	if fn.Func.GetObjName() != "cast" || len(fn.Args) != 2 {
		return false
	}
	return fn.Args[0].GetLit() != nil &&
		fn.Args[0].GetLit().IsBin &&
		types.T(expr.Typ.Id) == types.T_varchar
}

func stripNameConstParens(expr tree.Expr) tree.Expr {
	for {
		paren, ok := expr.(*tree.ParenExpr)
		if !ok {
			break
		}
		expr = paren.Expr
	}
	return expr
}

func isDecimalLiteralCast(arg *plan.Expr) bool {
	fn := arg.GetF()
	if fn == nil || fn.Func == nil || fn.Func.GetObjName() != "cast" || len(fn.Args) != 2 {
		return false
	}
	if !types.T(arg.Typ.Id).IsDecimal() || fn.Args[0].GetLit() == nil || fn.Args[1].GetT() == nil {
		return false
	}
	lit := fn.Args[0].GetLit()
	if lit.Isnull || lit.GetSval() == "" {
		return false
	}
	if _, _, err := types.Parse128(lit.GetSval()); err == nil {
		return true
	}
	if _, _, err := types.Parse256(lit.GetSval()); err == nil {
		return true
	}
	return false
}

// defaultValueBindType returns the target column type carried by a
// DefaultBinder or ReplaceValueBinder. For other binder implementations it
// returns an empty Type so literal binding falls back to the generic path.
func (b *baseBinder) defaultValueBindType() plan.Type {
	var typ plan.Type
	if d, ok := b.impl.(*DefaultBinder); ok {
		typ = d.typ
	} else if r, ok := b.impl.(*ReplaceValueBinder); ok {
		typ = r.typ
	}
	if typ.Id == int32(types.T_year) {
		// Preserve the literal's source type until the YEAR assignment cast;
		// a target-typed generic cast would turn an invalid decimal into NULL.
		return plan.Type{}
	}
	return typ
}

func (b *baseBinder) defaultNumericOuterType() *plan.Type {
	typ := b.defaultValueBindType()
	if types.T(typ.Id).ToType().IsNumeric() {
		return &typ
	}
	return nil
}

func timeDiffLiteralScale(value string) int32 {
	dot := strings.LastIndexByte(value, '.')
	if dot < 0 {
		return 0
	}
	var scale int32
	for _, c := range value[dot+1:] {
		if c < '0' || c > '9' || scale == 6 {
			break
		}
		scale++
	}
	return scale
}
