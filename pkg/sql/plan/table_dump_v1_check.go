// Copyright 2026 Matrix Origin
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
	"math"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// IsReleasedV1TableDumpBytewiseVarchar recognizes the two catalog spellings
// of the revision-zero VARCHAR emitted without a collation clause.
func IsReleasedV1TableDumpBytewiseVarchar(typ planpb.Type) bool {
	return typ.Id == int32(types.T_varchar) && typ.Scale == 0 && typ.Enumvalues == "" &&
		typ.Width >= 0 && typ.CollationVersion == 0 &&
		(typ.Charset == uint32(types.CharsetLegacy) || typ.Charset == uint32(types.CharsetUTF8MB4Bin))
}

// ProveReleasedV1TableDumpBytewiseCheck extends the native expression proof
// only for CHECKs in a verified bytewise schema. Check the SQL and executable
// tree together so a folded cast or a changed comparison overload cannot
// stand in for a released column-to-literal comparison.
func ProveReleasedV1TableDumpBytewiseCheck(
	ctx context.Context, table *planpb.TableDef, check *planpb.CheckDef, native func(*planpb.Expr) bool,
) bool {
	if len(check.OriginSql) == 0 || len(check.OriginSql) > tableDumpMaxExpressionText || ctx.Err() != nil {
		return false
	}
	modes := TableDumpParserModesForOrigin(check.OriginSql)
	if len(modes) != 1 {
		return false
	}
	stmt, ast, visit, err := parseTableDumpExpression(ctx, check.OriginSql, modes[0])
	if err != nil {
		return false
	}
	defer stmt.Free()
	return visit.nodes <= tableDumpMaxExpressionNodes &&
		releasedV1CheckMatches(ctx, table, ast, check.Check, func(_ tree.Expr, bound *planpb.Expr) bool {
			return native(bound)
		})
}

func releasedV1CheckMatches(
	ctx context.Context, table *planpb.TableDef, ast tree.Expr, bound *planpb.Expr, native func(tree.Expr, *planpb.Expr) bool,
) bool {
	if bound == nil {
		return false
	}
	if native(ast, bound) {
		return true
	}
	if bound.Typ.Id != int32(types.T_bool) {
		return false
	}
	var id int32
	var left, right tree.Expr
	switch e := unwrapParenExpr(ast).(type) {
	case *tree.AndExpr:
		id, left, right = function.AND, e.Left, e.Right
	case *tree.OrExpr:
		id, left, right = function.OR, e.Left, e.Right
	case *tree.XorExpr:
		id, left, right = function.XOR, e.Left, e.Right
	case *tree.NotExpr:
		args := releasedV1CheckOverloadArgs(bound, function.NOT, 1)
		return args != nil && releasedV1CheckMatches(ctx, table, e.Expr, args[0], native)
	case *tree.ComparisonExpr:
		return releasedV1ColumnComparisonMatches(ctx, table, e, bound)
	case *tree.IsNullExpr:
		return releasedV1BytewiseNullTestMatches(table, e.Expr, bound, function.ISNULL)
	case *tree.IsNotNullExpr:
		return releasedV1BytewiseNullTestMatches(table, e.Expr, bound, function.ISNOTNULL)
	case *tree.IsUnknownExpr:
		return releasedV1BytewiseNullTestMatches(table, e.Expr, bound, function.ISNULL)
	case *tree.IsNotUnknownExpr:
		return releasedV1BytewiseNullTestMatches(table, e.Expr, bound, function.ISNOTNULL)
	default:
		return false
	}
	args := releasedV1CheckOverloadArgs(bound, id, 2)
	return args != nil && releasedV1CheckMatches(ctx, table, left, args[0], native) &&
		releasedV1CheckMatches(ctx, table, right, args[1], native)
}

// These overload-zero comparisons operate on native integer values. Only
// equality and inequality also have a verified bytewise VARCHAR binding.
var releasedV1ComparisonIDs = map[tree.ComparisonOp]int32{
	tree.EQUAL: function.EQUAL, tree.NOT_EQUAL: function.NOT_EQUAL,
	tree.LESS_THAN: function.LESS_THAN, tree.LESS_THAN_EQUAL: function.LESS_EQUAL,
	tree.GREAT_THAN: function.GREAT_THAN, tree.GREAT_THAN_EQUAL: function.GREAT_EQUAL,
	tree.NULL_SAFE_EQUAL: function.NULL_SAFE_EQUAL,
}

func releasedV1ColumnComparisonMatches(ctx context.Context, table *planpb.TableDef, ast *tree.ComparisonExpr, bound *planpb.Expr) bool {
	id, ok := releasedV1ComparisonIDs[ast.Op]
	if !ok || ast.SubOp != 0 || ast.Escape != nil {
		return false
	}
	args := releasedV1CheckOverloadArgs(bound, id, 2)
	if args == nil || args[0] == nil || args[1] == nil {
		return false
	}
	colSource, literalSource := unwrapParenExpr(ast.Left), unwrapParenExpr(ast.Right)
	colArg, literalArg := args[0], args[1]
	if _, ok := colSource.(*tree.UnresolvedName); !ok {
		colSource, literalSource = literalSource, colSource
		colArg, literalArg = literalArg, colArg
	}
	// Older binders could narrow a fitting constant to the column, while a
	// newer binder can widen the column for the same comparison. Widening
	// preserves order, equality and NULL for the entire integer domain.
	comparisonType := colArg.Typ.Id
	if colArg.GetCol() == nil {
		colArg = releasedV1ImplicitCastInput(colArg)
		if colArg == nil || !integerDomainFits(types.T(colArg.Typ.Id), types.T(comparisonType)) {
			return false
		}
	}
	col := releasedV1DirectColumn(table, colSource, colArg)
	if col == nil {
		return false
	}
	if types.T(col.Typ.Id).IsInteger() {
		return literalArg.Typ.Id == comparisonType && releasedV1IntegerLiteralMatches(ctx, literalSource, literalArg, col.Typ)
	}
	literal, ok := literalSource.(*tree.NumVal)
	return (id == function.EQUAL || id == function.NOT_EQUAL) && releasedV1BytewiseColumn(col, colArg) &&
		ok && literal.ValType == tree.P_char && releasedV1BytewiseLiteralMatches(literalArg, literal.String())
}

func releasedV1BytewiseNullTestMatches(table *planpb.TableDef, source tree.Expr, bound *planpb.Expr, id int32) bool {
	// Both released and current overload zero read only the null bitmap.
	args := releasedV1CheckOverloadArgs(bound, id, 1)
	if args == nil {
		return false
	}
	return releasedV1BytewiseColumn(releasedV1DirectColumn(table, source, args[0]), args[0])
}

// Source and executable column positions must identify the same visible
// declaration. CHECK columns use relation zero in both binding scopes.
func releasedV1DirectColumn(table *planpb.TableDef, source tree.Expr, arg *planpb.Expr) *planpb.ColDef {
	name, ok := unwrapParenExpr(source).(*tree.UnresolvedName)
	if !ok || name.Star || name.NumParts != 1 || arg == nil {
		return nil
	}
	ref := arg.GetCol()
	if ref == nil || ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(table.Cols) {
		return nil
	}
	col := table.Cols[ref.ColPos]
	if col == nil || col.Hidden || col.Name != name.ColName() || !isSameColumnType(col.Typ, arg.Typ) {
		return nil
	}
	return col
}

func releasedV1BytewiseColumn(col *planpb.ColDef, arg *planpb.Expr) bool {
	return col != nil && IsReleasedV1TableDumpBytewiseVarchar(col.Typ) && !col.Typ.PadSpace &&
		IsReleasedV1TableDumpBytewiseVarchar(arg.Typ) && !arg.Typ.PadSpace
}

// A comparison binder may cast the literal to the column type. Check the
// cast target and prove the source token fits, including a signed literal's
// unary operation. The original column domain bounds the literal even when
// the comparison itself executes in a wider integer type.
func releasedV1IntegerLiteralMatches(ctx context.Context, source tree.Expr, arg *planpb.Expr, target planpb.Type) bool {
	token, ok := bareLiteralWithOptionalSign(source)
	if !ok || (token.ValType != tree.P_int64 && token.ValType != tree.P_uint64) {
		return false
	}
	if arg.GetF().GetFunc().GetObjName() == "cast" {
		arg = releasedV1ImplicitCastInput(arg)
		if arg == nil {
			return false
		}
	}
	var expected *planpb.Expr
	if token.ValType == tree.P_uint64 {
		value, _ := token.Uint64()
		expected = makePlan2Uint64ConstExprWithType(value)
	} else {
		value, _ := token.Int64()
		expected = makePlan2Int64ConstExprWithType(value)
	}
	literal := expected
	if unary, ok := source.(*tree.UnaryExpr); ok {
		op := "unary_plus"
		if unary.Op == tree.UNARY_MINUS {
			value, signed := literalSignedValue(literal.GetLit())
			if !signed || value == math.MinInt64 {
				return false
			}
			op = "unary_minus"
			literal = makePlan2Int64ConstExprWithType(-value)
		}
		var err error
		expected, err = BindFuncExprImplByPlanExpr(ctx, op, []*planpb.Expr{expected})
		if err != nil {
			return false
		}
	}
	return sameTableDumpBoundExpression(arg, expected) && integerLiteralFitsAssignmentTarget(literal, target)
}

func releasedV1ImplicitCastInput(expr *planpb.Expr) *planpb.Expr {
	args := releasedV1CheckOverloadArgs(expr, function.CAST, 2)
	if args == nil || expr.GetF().SyntaxExplicitCast || args[1].GetT() == nil ||
		!sameTableDumpBoundType(expr.Typ, args[1].Typ) {
		return nil
	}
	return args[0]
}

func releasedV1BytewiseLiteralMatches(expr *planpb.Expr, text string) bool {
	if !IsReleasedV1TableDumpBytewiseVarchar(expr.Typ) || expr.Typ.PadSpace {
		return false
	}
	if fn := expr.GetF(); fn != nil {
		// The released binder can widen the literal to the column's width.
		// Permit just its byte-preserving VARCHAR cast, with the complete
		// original literal fitting the destination. Its input can have the
		// ordinary literal charset before the comparison domain is applied.
		if !utf8.ValidString(text) || utf8.RuneCountInString(text) > int(expr.Typ.Width) {
			return false
		}
		expr = releasedV1ImplicitCastInput(expr)
		if expr == nil || expr.Typ.Id != int32(types.T_varchar) || expr.Typ.PadSpace ||
			expr.Typ.CollationVersion != 0 || (expr.Typ.Charset != uint32(types.CharsetUTF8) && !IsReleasedV1TableDumpBytewiseVarchar(expr.Typ)) {
			return false
		}
	}
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || lit.IsBin || lit.IsSerialized || lit.Src != nil || lit.StringSource != 0 ||
		(lit.LiteralForm != planpb.StringLiteralForm_STRING_LITERAL_NONE && lit.LiteralForm != planpb.StringLiteralForm_STRING_LITERAL_TEXT) {
		return false
	}
	value, ok := lit.Value.(*planpb.Literal_Sval)
	return ok && value.Sval == text
}

func releasedV1CheckOverloadArgs(expr *planpb.Expr, id int32, arity int) []*planpb.Expr {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != arity {
		return nil
	}
	fid, overload := function.DecodeOverloadID(fn.Func.Obj)
	if fid != id || overload != 0 {
		return nil
	}
	return fn.Args
}
