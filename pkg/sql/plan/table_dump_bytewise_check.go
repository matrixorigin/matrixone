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
		releasedV1BytewiseCheckMatches(table, ast, check.Check, func(_ tree.Expr, bound *planpb.Expr) bool {
			return native(bound)
		})
}

func releasedV1BytewiseCheckMatches(
	table *planpb.TableDef, ast tree.Expr, bound *planpb.Expr, native func(tree.Expr, *planpb.Expr) bool,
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
		return args != nil && releasedV1BytewiseCheckMatches(table, e.Expr, args[0], native)
	case *tree.ComparisonExpr:
		return releasedV1BytewiseComparisonMatches(table, e, bound)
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
	return args != nil && releasedV1BytewiseCheckMatches(table, left, args[0], native) &&
		releasedV1BytewiseCheckMatches(table, right, args[1], native)
}

func releasedV1BytewiseComparisonMatches(table *planpb.TableDef, ast *tree.ComparisonExpr, bound *planpb.Expr) bool {
	// The released EQUAL and NOT_EQUAL overload zero compared VARCHARs by
	// bytes. The current overloads use the same bytes for revision-zero
	// legacy and utf8mb4_bin VARCHAR; CHAR can trim spaces.
	var id int32
	switch ast.Op {
	case tree.EQUAL:
		id = function.EQUAL
	case tree.NOT_EQUAL:
		id = function.NOT_EQUAL
	default:
		return false
	}
	args := releasedV1CheckOverloadArgs(bound, id, 2)
	if args == nil || args[0] == nil || args[1] == nil {
		return false
	}
	colSource, literalSource := unwrapParenExpr(ast.Left), unwrapParenExpr(ast.Right)
	colArg, literalArg := args[0], args[1]
	if _, ok := colSource.(*tree.NumVal); ok {
		colSource, literalSource = literalSource, colSource
		colArg, literalArg = literalArg, colArg
	}
	if !releasedV1BytewiseColumnMatches(table, colSource, colArg) {
		return false
	}
	literal, ok := literalSource.(*tree.NumVal)
	return ok && literal.ValType == tree.P_char && releasedV1BytewiseLiteralMatches(literalArg, literal.String())
}

func releasedV1BytewiseNullTestMatches(table *planpb.TableDef, source tree.Expr, bound *planpb.Expr, id int32) bool {
	// Both released and current overload zero read only the null bitmap.
	args := releasedV1CheckOverloadArgs(bound, id, 1)
	return args != nil && releasedV1BytewiseColumnMatches(table, source, args[0])
}

func releasedV1BytewiseColumnMatches(table *planpb.TableDef, source tree.Expr, colArg *planpb.Expr) bool {
	name, ok := unwrapParenExpr(source).(*tree.UnresolvedName)
	if !ok || colArg == nil || name.Star || name.NumParts != 1 {
		return false
	}
	ref := colArg.GetCol()
	if ref == nil || ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(table.Cols) {
		return false
	}
	col := table.Cols[ref.ColPos]
	if col == nil || col.Hidden || col.Name != name.ColName() ||
		!IsReleasedV1TableDumpBytewiseVarchar(col.Typ) || col.Typ.PadSpace ||
		!IsReleasedV1TableDumpBytewiseVarchar(colArg.Typ) || colArg.Typ.PadSpace ||
		colArg.Typ.Charset != col.Typ.Charset || colArg.Typ.Width != col.Typ.Width {
		return false
	}
	return true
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
		args := releasedV1CheckOverloadArgs(expr, function.CAST, 2)
		if args == nil || fn.SyntaxExplicitCast || args[1].GetT() == nil ||
			!sameTableDumpBoundType(expr.Typ, args[1].Typ) ||
			!utf8.ValidString(text) || utf8.RuneCountInString(text) > int(expr.Typ.Width) {
			return false
		}
		expr = args[0]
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
