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
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	mysqlparser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var kAlwaysFalseExpr = plan.NewLiteralExpr(
	plan.Type{Id: int32(types.T_bool), Width: 1, Scale: 0, NotNullable: true},
	&plan.Literal{Value: &plan.Literal_Bval{Bval: false}},
)

// StoredProcedureVariablePrefix distinguishes bare procedure locals from
// @user variables in plan.VarRef and the process variable resolvers. Reserve
// this internal name when binding explicit variables, including quoted names.
const StoredProcedureVariablePrefix = "\x00sp:"

func (b *baseBinder) baseBindExpr(astExpr tree.Expr, depth int32, isRoot bool) (expr *Expr, err error) {
	leaveBinding, bindErr := enterViewSchemaBinding(b.GetContext())
	if bindErr != nil {
		return nil, bindErr
	}
	defer leaveBinding()
	defer func() {
		if err == nil && expr != nil && b.builder != nil && b.builder.integerPrecision != nil {
			b.builder.integerPrecision.captureSource(b, astExpr, expr)
		}
	}()
	if b.numericParamType != nil && !b.isNumericContextNode(astExpr, depth) {
		paramType := b.numericParamType
		b.numericParamType = nil
		defer func() { b.numericParamType = paramType }()
		return b.impl.BindExpr(astExpr, depth, isRoot)
	}

	switch exprImpl := astExpr.(type) {
	case *graphPropertyNull:
		// A GRAPH_TABLE property the branch's element table does not expose.
		expr = makePlan2NullConstExprWithType()
		expr.Typ = exprImpl.typ
		expr.Typ.NotNullable = false
	case *graphKeyColumn:
		if expr, err = b.impl.BindExpr(exprImpl.UnresolvedName, depth, isRoot); err == nil && !isSameColumnType(expr.Typ, exprImpl.typ) {
			expr, err = appendCastBeforeExpr(b.GetContext(), expr, exprImpl.typ)
		}
	case *tree.NumVal:
		expr, err = b.bindNumVal(exprImpl, b.numValDefaultBindType(exprImpl, isRoot))
	case *tree.TimeUnitExpr:
		numVal := tree.NewNumVal(exprImpl.Unit, exprImpl.Unit, false, tree.P_char)
		expr, err = b.bindNumVal(numVal, b.defaultValueBindType())
	case *tree.ParenExpr:
		expr, err = b.impl.BindExpr(exprImpl.Expr, depth, isRoot)
	case *tree.CollateExpr:
		expr, err = b.bindCollateExpr(exprImpl, depth)

	case *tree.OrExpr:
		expr, err = b.bindFuncExprImplByAstExpr("or", []tree.Expr{exprImpl.Left, exprImpl.Right}, depth)

	case *tree.NotExpr:
		if subqueryAst, ok := exprImpl.Expr.(*tree.Subquery); ok {
			expr, err = b.impl.BindSubquery(subqueryAst, isRoot)
			if err != nil {
				return
			}

			subquery := expr.GetSub()
			if subquery.Typ == plan.SubqueryRef_EXISTS {
				subquery.Typ = plan.SubqueryRef_NOT_EXISTS
			}
		} else {
			expr, err = b.impl.BindExpr(exprImpl.Expr, depth, false)
			if err != nil {
				return
			}

			// NOT evaluates its operand with MySQL numeric truth, so the
			// stored ENUM ordinal or SET bitmap must survive both the display
			// wrapper and the display-typed reference a GROUP BY flattening
			// leaves behind. Unrelated operands pass through unchanged. The
			// provenance recovery needs the BindContext machinery; the
			// structural fallback belongs only to binders that synthesize
			// their own display wrappers (opted-in CHECK and generated-column
			// binding), so every other BindContext-free caller keeps the
			// default bind path exactly as it was.
			expr, err = b.mysqlSpecialBooleanTruthyOperand(b.GetContext(), expr)
			if err != nil {
				return
			}
			if b.generatedColBinderDisplayOptIn() {
				if raw, injected := binderInjectedMySQLSpecialTypeDisplayRef(expr); injected {
					expr = raw
				}
			}
			// NOT binds through the expression-plan entry, whose checker only
			// consults the general implicit-cast table - base keeps no
			// ENUM -> BOOL row there, and the contract must not add one
			// (it would leak admission into native mode). Normalize the
			// recovered ENUM operand through the explicit storage-truth BOOL
			// cast, the same wrap the boolean-truth recovery loop applies for
			// AND/OR/XOR; a native-mode statement skips this and keeps the
			// base checker failure byte-identically.
			if function.MySQLConditionalBooleanContracts(b.GetContext()) &&
				isEnumPlanType(&expr.Typ) {
				expr, err = makePlan2CastExpr(b.GetContext(), expr,
					plan.Type{Id: int32(types.T_bool)})
				if err != nil {
					return
				}
			}

			expr, err = BindFuncExprImplByPlanExpr(b.GetContext(), "not", []*plan.Expr{expr})
		}

	case *tree.AndExpr:
		expr, err = b.bindFuncExprImplByAstExpr("and", []tree.Expr{exprImpl.Left, exprImpl.Right}, depth)

	case *tree.UnaryExpr:
		expr, err = b.bindUnaryExpr(exprImpl, depth, isRoot)

	case *tree.BinaryExpr:
		expr, err = b.bindBinaryExpr(exprImpl, depth, isRoot)

	case *tree.ComparisonExpr:
		expr, err = b.bindComparisonExpr(exprImpl, depth, isRoot)

	case *tree.FuncExpr:
		expr, err = b.bindFuncExpr(exprImpl, depth, isRoot)

	case *tree.ValueOf:
		expr, err = b.bindValueOf(exprImpl, depth, isRoot)

	case *boundAst:
		expr = exprImpl.take()

	case *tree.RangeCond:
		expr, err = b.bindRangeCond(exprImpl, depth, isRoot)

	case *tree.UnresolvedName:
		if udfArg, ok := b.bindSQLUdfArgument(exprImpl); ok {
			expr = udfArg
			break
		}
		if exprImpl.NumParts == 1 && !exprImpl.Star {
			ctx := b.GetContext()
			name := strings.ToLower(exprImpl.ColName())
			if scope := storedProcedureVariableScope(ctx, name); scope >= 0 {
				typ := types.T_text.ToType()
				expr = &Expr{
					Typ:  makePlan2Type(&typ),
					Expr: &plan.Expr_V{V: &plan.VarRef{Name: StoredProcedureVariablePrefix + name}},
				}
				typeScopes, ok := ctx.Value(defines.VarScopeTypeKey{}).(*[]map[string]plan.Type)
				if ok && typeScopes != nil && scope < len(*typeScopes) {
					if targetType, ok := (*typeScopes)[scope][name]; ok {
						return appendCastBeforeExpr(ctx, expr, targetType)
					}
				}
				return expr, nil
			}
		}
		expr, err = b.impl.BindColRef(exprImpl, depth, isRoot)

	case *tree.SerialExtractExpr:
		expr, err = b.bindFuncExprImplByAstExpr("serial_extract", []tree.Expr{astExpr}, depth)

	case *tree.CastExpr:
		if typ, ok := exprImpl.Type.(*tree.T); ok &&
			defines.MysqlType(typ.InternalType.Oid) == defines.MYSQL_TYPE_INT24 {
			// MySQL accepts MEDIUMINT in DDL but does not accept it as a CAST
			// target. Keep that syntax boundary separate from internal assignment
			// casts, which enforce the target column's 24-bit domain.
			err = moerr.NewNYI(b.GetContext(), "CAST to MEDIUMINT is not supported")
			return
		}
		if typ, ok := exprImpl.Type.(*tree.T); ok &&
			defines.MysqlType(typ.InternalType.Oid) == defines.MYSQL_TYPE_DECIMAL &&
			(typ.InternalType.Unsigned || typ.InternalType.Zerofill) {
			// MySQL's restricted cast_type grammar admits no UNSIGNED/ZEROFILL
			// modifiers on a DECIMAL CAST target and rejects the spelling at
			// parse time (1064). Column declarations keep the attribute; only
			// the user-written CAST target is refused here.
			err = moerr.NewParseErrorf(b.GetContext(),
				"UNSIGNED/ZEROFILL attribute is not allowed in DECIMAL CAST target")
			return
		}
		var typ Type
		typ, err = getTypeFromAst(b.GetContext(), exprImpl.Type)
		if err != nil {
			return
		}
		if types.T(typ.Id) == types.T_int64 && tree.IsSignedCastTarget(exprImpl.Type) &&
			!function.LegacyPersistedRadixBinding(b.GetContext()) {
			if value, ok := signedRadixLiteral(exprImpl.Expr); ok {
				typ.NotNullable = true
				expr = &Expr{Typ: typ, Expr: makePlan2Int64ConstExpr(value)}
				return
			}
		}
		if types.T(typ.Id).IsDecimal() && !function.LegacyPersistedRadixBinding(b.GetContext()) {
			// A syntax-owned HEX/BIT operand denotes an unsigned magnitude in
			// a new explicit DECIMAL cast. Historical stored definitions choose
			// their own coefficient policy independently of FORMAT and ENUM/SET
			// compatibility. Opaque binary values, columns, parameters and
			// non-DECIMAL casts keep their ordinary binding.
			if src := decimalRadixAssignmentSource(exprImpl.Expr); src != nil {
				// Normalize only the radix operand's magnitude. The explicit
				// CAST keeps its own declared precision and scale: a magnitude
				// that fits the declared (w,s) binds to a typed decimal
				// constant carrying the cast's target type - a folded constant
				// carries the declared type, not a syntax flag - so every
				// consumer, projected destination column, intervening function
				// or DML write, sees the exact typed value.
				digits := src.GetLit().GetSval()
				// typeswitch:partial the radix-literal folding runs only through the measured DECIMAL64/128 parse-and-bind paths; DECIMAL256 keeps the general cast/assignment of the already-normalized source, skipping only the constant folding
				switch types.T(typ.Id) {
				case types.T_decimal64, types.T_decimal128:
					// The magnitude is unsigned integer digits, so it fits the
					// declared precision exactly when its digit count fits the
					// integer-digit budget width - scale.
					if int32(len(digits)) <= typ.Width-typ.Scale {
						if types.T(typ.Id) == types.T_decimal64 {
							if d, perr := types.ParseDecimal64(digits, typ.Width, typ.Scale); perr == nil {
								expr = MakePlan2Decimal64ExprWithType(d, &typ)
								// A folded magnitude constant can never be
								// NULL: keep NOT NULL metadata for inquiry
								// results and CTAS columns, matching the
								// ordinary literal cast convention.
								expr.Typ.NotNullable = true
								return
							}
						} else if d, perr := types.ParseDecimal128(digits, typ.Width, typ.Scale); perr == nil {
							expr = MakePlan2Decimal128ExprWithType(d, &typ)
							expr.Typ.NotNullable = true
							return
						}
					}
				}
				// An overflowing magnitude in a DML write stays under the
				// existing assignment-aware conversion owner: the same
				// ignore/strict-aware cast the radix VALUES route uses
				// (forceAssignmentCastExprWithProcess) enforces this cast's
				// own declared bounds with the statement's write policy -
				// strict DML rejects atomically, INSERT IGNORE and loose
				// sessions keep the established single out-of-range warning
				// and the clipped value. Outside DML a standalone query keeps
				// the typed overflow rejection over the magnitude operand.
				if b.builder != nil && b.builder.isBindingDMLWrite && b.builder.compCtx != nil {
					if proc := b.builder.compCtx.GetProcess(); proc != nil {
						// The statement actually being bound is a write
						// (bindInsert/bindUpdate forward paths record the
						// kind on the builder, also when PREPARE builds the
						// same write plan), so this cast rides the write's
						// own conversion policy instead of the outer process
						// profile. Statement-ignore provenance: INSERT IGNORE
						// and UPDATE IGNORE each record their own bit.
						statementIgnore := b.builder.isInsertIgnore || b.builder.isUpdateIgnore
						expr, err = forceAssignmentCastExprWithProcess(
							b.GetContext(), src, typ, statementIgnore, proc)
						return
					}
				}
				expr, err = appendSyntaxExplicitCastBeforeExpr(b.GetContext(), src, typ)
				return
			}
		}
		if castType, ok := exprImpl.Type.(*tree.T); ok && castType.InternalType.CastCharsetSpecified {
			// Reuse the existing CONVERT USING charset owner for conversion and
			// result metadata, then use the explicit CAST overload to enforce the
			// requested CHAR width. This keeps conversion separate from assignment
			// width validation and preserves the engine's admitted charset aliases.
			charsetName := castType.InternalType.CastCharsetName
			charsetLiteral := tree.NewNumVal(charsetName, charsetName, false, tree.P_char)
			// A charset-explicit CAST into non-binary text is the same
			// semantic boundary as the non-charset explicit cast below: bind
			// the CONVERT source subtree under the same leaf-level protection
			// so INSERT/REPLACE destination pre-coercion cannot erase the
			// binary domain before conversion (NULL + Warning 1300).
			suppressBinarySourceGuard := b.binaryLiteralUnderExplicitTextCast
			b.binaryLiteralUnderExplicitTextCast = binarySourceGuardForCastSource(suppressBinarySourceGuard, typ)
			expr, err = b.bindFuncExprImplByAstExpr("convert", []tree.Expr{exprImpl.Expr, charsetLiteral}, depth)
			b.binaryLiteralUnderExplicitTextCast = suppressBinarySourceGuard
			if err != nil {
				return
			}
			if castType.InternalType.DisplayWith < 0 {
				// With no explicit width, CONVERT already supplies the requested
				// character set and the source-derived result width. Do not impose
				// the internal default maximum as a cast width.
				return
			}
			if types.T(typ.Id) == types.T_varbinary {
				// A binary CHAR(N) cast truncates bytes without padding. SUBSTRING
				// already uses byte offsets for binary string inputs; apply it before
				// the VARBINARY(N) cast, whose normal width check rejects long input.
				expr, err = BindFuncExprImplByPlanExpr(b.GetContext(), "substring", []*Expr{
					expr,
					makePlan2Int64ConstExprWithType(1),
					makePlan2Int64ConstExprWithType(int64(typ.Width)),
				})
				if err != nil {
					return
				}
			}
			expr, err = appendExplicitCastBeforeExpr(b.GetContext(), expr, typ)
			return
		}
		parentParamType := b.numericParamType
		b.numericParamType = nil
		if b.mysqlSpecialTypeInAst(exprImpl.Expr) && makeTypeByPlan2Type(typ).IsNumeric() {
			expr, err = b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
				return b.impl.BindExpr(exprImpl.Expr, depth, false)
			})
		} else if isNumericArithmeticRoot(exprImpl.Expr) ||
			b.isGenericNumericFunctionRoot(exprImpl.Expr, depth, &typ) {
			expr, err = b.bindNumericExprWithContext(exprImpl.Expr, depth, &typ)
		} else {
			// A user-written explicit CAST into non-binary-charset text is a
			// semantic boundary for binary-domain literals: without
			// protection, an INSERT/REPLACE value binder pre-coerces a binary
			// source literal (x'FF', b'...', _binary X'FF', _binary '...') to
			// the destination column type, erasing the binary domain before
			// the explicit cast can apply its own conversion contract
			// (invalid UTF-8 -> NULL + Warning 1300) — including literals
			// nested inside source expressions such as IFNULL/COALESCE/CONCAT.
			// This guard only affects binary-domain NumVal leaves (hex, bit
			// and the _binary introducer forms). The innermost explicit cast
			// owns its source subtree, except that a byte-preserving nested cast whose
			// target stays in the binary domain (CAST(... AS BINARY), binary-
			// charset CHAR) is transparent: it does not change the bytes an
			// enclosing text cast converts, so an inherited guard passes
			// through it unchanged (review5810535982).
			suppress := b.binaryLiteralUnderExplicitTextCast
			b.binaryLiteralUnderExplicitTextCast = binarySourceGuardForCastSource(suppress, typ)
			expr, err = b.impl.BindExpr(exprImpl.Expr, depth, false)
			b.binaryLiteralUnderExplicitTextCast = suppress
		}
		b.numericParamType = parentParamType
		if err != nil {
			return
		}
		// ENUM and SET normally bind as their display strings.  An explicit
		// numeric cast is, however, a numeric operand contract in MySQL and
		// must start from the stored ordinal/bitmap instead of that string.
		if makeTypeByPlan2Type(typ).IsNumeric() {
			// Ordinary GROUP BY binds a display column with a hidden storage
			// key. Keep the display input for WITH ROLLUP (as in MySQL) and
			// for BIT and SET targets, which IsNumeric also includes.
			if raw := b.ctx.mysqlSpecialGroupStorageSlotFor(expr); raw != nil &&
				!b.ctx.groupingFuncAllowed && types.T(typ.Id) != types.T_bit && !isSetPlanType(&typ) {
				expr = raw
			} else {
				expr, _ = storedMySQLSpecialTypeExpr(expr)
			}
		} else if types.T(typ.Id) == types.T_bool {
			// The explicit CAST ... AS BOOL shares the boolean-truth storage
			// contract: a projected display label (GROUP BY / DISTINCT /
			// derived boundary) resolves through the same provenance-aware
			// recovery as IF/CASE and the logical consumers, so the pending
			// cast converts the recovered stored ordinal/bitmap instead of
			// re-parsing the label text. The recovery carries its own D11 gate
			// and D10 zone semantics: a native-mode statement keeps the
			// pre-contract display bind untouched, and an ambiguous
			// declaration fails closed across a display-decoding boundary.
			recovered, recoveryErr := b.mysqlSpecialBooleanTruthyOperand(b.GetContext(), expr)
			if recoveryErr != nil {
				err = recoveryErr
				return
			}
			expr = recovered
		}
		if b.builder != nil {
			var rewritten bool
			expr, rewritten, err = b.builder.rewriteProjectedMySQLSpecialTypeDisplayCast(expr, expr, typ, true)
			if err != nil {
				return
			}
			if rewritten {
				return
			}
		}
		var dumpPolicy *bitCountDumpBinding
		if releasedBitCountFloatOverload(types.T(typ.Id)) >= 0 {
			dumpPolicy = bitCountDumpPolicy(b.GetContext())
		}
		if dumpPolicy != nil && dumpPolicy.releaseCasts {
			// The released SQL binder used the ordinary CAST overload for
			// FLOAT/DOUBLE. Rebuild that input tree during dump verification.
			expr, err = appendCastBeforeExpr(b.GetContext(), expr, typ)
		} else if useExplicitCastOverload(exprImpl.Type) {
			expr, err = appendTemporalIntegerCast(b.GetContext(), expr, typ, b)
		} else {
			expr, err = appendSyntaxExplicitCastBeforeExpr(b.GetContext(), expr, typ)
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
		if exprImpl, err = b.spreadTuple(exprImpl, depth); err != nil {
			return
		}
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

	case *tree.DefaultVal:
		return plan.NewLiteralExpr(plan.Type{Id: int32(types.T_bool), NotNullable: true}, &Const{
			Isnull: false,
			Value: &plan.Literal_Defaultval{
				Defaultval: true,
			},
		}), nil
	case *tree.DefaultFunc:
		if exprImpl.Col == nil {
			return nil, moerr.NewInvalidInput(b.GetContext(), "invalid argument to DEFAULT function")
		}
		expr, err = b.impl.BindDefaultFunc(exprImpl.Col, depth)
		if err != nil {
			return nil, err
		}
		return b.bindMySQLSpecialValue(expr)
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
		if (b.builder == nil || !b.builder.isPrepareStatement) && preparedSourceBindings(b.GetContext()) == nil {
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

// CAST/CONVERT AS SIGNED [INT|INTEGER] interprets a full-width 64-bit hex or
// bit literal as a two's complement signed integer. Handle the high bit before
// binding the raw bytes or applying unary +/-.
func signedRadixLiteral(src tree.Expr) (int64, bool) {
	negative := false
	for {
		src = unwrapParenExpr(src)
		unary, ok := src.(*tree.UnaryExpr)
		if !ok {
			break
		}
		switch unary.Op {
		case tree.UNARY_PLUS:
			src = unary.Expr
		case tree.UNARY_MINUS:
			if negative {
				// Double negation over 2^63 overflows signed 64-bit just like -(-2^63).
				return 0, false
			}
			negative = true
			src = unary.Expr
		default:
			return 0, false
		}
	}
	lit, ok := src.(*tree.NumVal)
	if !ok {
		return 0, false
	}
	raw := lit.String()
	var (
		u   uint64
		err error
	)
	switch lit.ValType {
	case tree.P_hexnum:
		if len(raw) != len("0x0000000000000000") {
			return 0, false
		}
		u, err = util.HexToInt(raw)
	case tree.P_bit:
		if len(raw) != len("0b")+64 {
			return 0, false
		}
		u, err = util.BinaryToInt(raw)
	default:
		return 0, false
	}
	if err != nil || u <= math.MaxInt64 {
		return 0, false
	}
	// Only -2^63 fits when the unsigned magnitude exceeds MaxInt64.
	if negative && u != 1<<63 {
		return 0, false
	}
	return int64(u), true
}

func useExplicitCastOverload(typ tree.ResolvableTypeReference) bool {
	t, ok := typ.(*tree.T)
	if !ok {
		return false
	}
	internal := t.InternalType
	switch defines.MysqlType(internal.Oid) {
	case defines.MYSQL_TYPE_FLOAT, defines.MYSQL_TYPE_DOUBLE,
		defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
		return true
	case defines.MYSQL_TYPE_VARCHAR, defines.MYSQL_TYPE_VAR_STRING,
		defines.MYSQL_TYPE_STRING, defines.MYSQL_TYPE_TEXT,
		defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_MEDIUM_BLOB,
		defines.MYSQL_TYPE_LONG_BLOB, defines.MYSQL_TYPE_BLOB:
		// Character and binary casts are semantic boundaries even though the
		// value conversion is shared with ordinary overload-coercion casts.
		return true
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

func isStatementDigestFunction(name string) bool {
	return name == "statement_digest" || name == "statement_digest_text"
}

func isStatementDigestLiteralAST(astExpr tree.Expr) bool {
	switch unwrapParenExpr(astExpr).(type) {
	case *tree.NumVal, *tree.StrVal:
		return true
	default:
		return false
	}
}

// explicitCastTargetsNonBinaryText reports whether an explicit CAST target is
// non-binary-charset char/varchar/text — the conversion domain guarded by
// func_cast.go binarySourceToText and mirrored by function.go
// explicitBinaryToTextCastMaySynthesizeNull.
func explicitCastTargetsNonBinaryText(typ Type) bool {
	t := types.T(typ.Id)
	if t != types.T_char && t != types.T_varchar && t != types.T_text {
		return false
	}
	return typ.Charset != uint32(types.CharsetBinary)
}

// explicitCastKeepsBinaryDomain reports whether an explicit CAST target stays
// in the binary domain (binary-charset char/varchar/text/binary/varbinary):
// the cast keeps the raw source bytes, at most truncating or zero-padding
// them to the target width, so an enclosing non-binary text cast's
// conversion contract still applies to the same bytes.
func explicitCastKeepsBinaryDomain(typ Type) bool {
	switch types.T(typ.Id) {
	case types.T_char, types.T_varchar, types.T_text, types.T_varbinary, types.T_binary:
	default:
		return false
	}
	return typ.Charset == uint32(types.CharsetBinary)
}

// binarySourceGuardForCastSource derives the leaf-level binary-source guard
// for the source subtree of an explicit CAST with target typ, given the
// guard inherited from any enclosing explicit text cast. A non-binary-charset
// text target opens the guard for its own source subtree. A binary-domain
// target is byte-preserving, so an inherited guard passes through it
// unchanged; any other target (numeric, temporal, ...) is a substantive
// conversion boundary and closes the guard.
func binarySourceGuardForCastSource(inherited bool, typ Type) bool {
	if explicitCastTargetsNonBinaryText(typ) {
		return true
	}
	return inherited && explicitCastKeepsBinaryDomain(typ)
}

// numValDefaultBindType selects the binding type for a literal independently
// of the outer numeric context used for parameter inference.
func (b *baseBinder) numValDefaultBindType(astExpr *tree.NumVal, isRoot bool) Type {
	if b.binaryLiteralUnderExplicitTextCast &&
		(astExpr.ValType == tree.P_hexnum || astExpr.ValType == tree.P_bit ||
			astExpr.ValType == tree.P_ScoreBinary || astExpr.ValType == tree.P_ScoreBinaryHexnum) {
		// The _binary introducer forms share the hex/bit raw-bytes contract:
		// pre-coercing them to the destination column type (including a
		// nullable NUMERIC destination) is irreversible and would erase the
		// binary domain before the explicit cast's NULL + Warning 1300
		// conversion contract could apply.
		return Type{}
	}
	typ := b.defaultValueBindType()
	// A VALUES operand must keep its own precision until the expression
	// is evaluated. Only the final assignment owns the column's scale.
	if !isRoot && b.builder != nil && b.builder.isBindingDMLWrite &&
		(astExpr.ValType == tree.P_float64 || astExpr.ValType == tree.P_decimal) &&
		types.T(typ.Id).IsDecimal() && !isAttributedDecimalPlanType(typ) {
		return Type{}
	}
	return typ
}

func (b *baseBinder) baseBindParam(astExpr *tree.ParamExpr, depth int32, isRoot bool) (expr *plan.Expr, err error) {
	if preparedSourceBindings(b.GetContext()) != nil {
		param, err := bindPreparedSource(b.GetContext(), astExpr.Offset)
		if err != nil {
			return nil, err
		}
		if param.Typ.Id == int32(types.T_any) && (b.preparedFieldArgumentContext || isRoot) {
			state := preparedBindingState(b.GetContext())
			if state != nil && astExpr.Offset > 0 && astExpr.Offset <= len(state.values) {
				value := state.values[astExpr.Offset-1]
				if source, ok := AsParamValue(value); ok {
					value = source.Value
				}
				if value == nil {
					source, _ := AsParamValue(state.values[astExpr.Offset-1])
					if !source.IsBinaryProtocol {
						// SQL user-variable NULL has a TEXT source for FIELD and
						// for a bare visible projection.
						textType := types.T_text.ToType()
						return &Expr{Typ: makePlan2Type(&textType), Expr: param.Expr}, nil
					}
					if isRoot {
						// Physical relational columns cannot carry ANY.
						return MakePlan2NullTextConstExprWithType(""), nil
					}
				}
			}
		}
		if b.numericParamType != nil && !b.integerArgumentSourceContext &&
			types.T(param.Typ.Id).IsMySQLString() {
			return appendCastBeforeExpr(b.GetContext(), param, *b.numericParamType)
		}
		if param.Typ.Id == int32(types.T_any) && b.numericParamType != nil {
			return appendCastBeforeExpr(b.GetContext(), param, *b.numericParamType)
		}
		return param, nil
	}
	typ := types.T_text.ToType()
	param := &Expr{
		Typ: makePlan2Type(&typ),
		Expr: &plan.Expr_P{
			P: &plan.ParamRef{
				Pos: int32(astExpr.Offset),
			},
		},
	}
	if b.numericParamType != nil {
		return appendCastBeforeExpr(b.GetContext(), param, *b.numericParamType)
	}
	return param, nil
}

func (b *baseBinder) baseBindVar(astExpr *tree.VarExpr, depth int32, isRoot bool) (expr *plan.Expr, err error) {
	if strings.HasPrefix(astExpr.Name, StoredProcedureVariablePrefix) {
		return nil, moerr.NewInvalidInput(b.GetContext(), "invalid variable name")
	}
	typ := types.T_text.ToType()
	var boundStringDomain uint32
	var nonStringNull bool
	// Integer system variables resolve their registry-declared type here; a
	// system variable keeps the historical TEXT envelope whenever the context
	// resolves nothing for it, unchanged from before a declared resolution
	// existed.
	if resolved, ok := b.resolveUserVariableType(astExpr); ok {
		typ = makeTypeByPlan2Type(resolved)
	}
	if !astExpr.System {
		if typ.Oid == types.T_any {
			if preparedBindingState(b.GetContext()) == nil {
				stringResult := false
				if b.builder != nil {
					if resolver, ok := b.builder.compCtx.(UserVariableRegexpCastResolver); ok {
						stringResult, err = resolver.ResolveVariableRegexpStringResult(astExpr.Name)
						if err != nil {
							return nil, err
						}
					}
				}
				nonStringNull = !stringResult
			}
			// A domainless user-variable NULL is still a TEXT expression in
			// ordinary SQL. Prepared marker binding keeps the untyped source
			// separately and lets each consumer choose its domain.
			typ = types.T_text.ToType()
		}
		if typ.Oid.IsMySQLString() {
			domain := types.RuntimeStringInherit
			if frozen, ok := preparedUserVariable(b.GetContext(), astExpr.Name); ok && frozen.stringDomain != 0 {
				domain = types.RuntimeStringDomain(frozen.stringDomain - 1)
			} else if b.builder != nil && b.builder.compCtx != nil {
				if resolver, ok := b.builder.compCtx.(UserVariableStringDomainResolver); ok {
					domain, err = resolver.ResolveVariableStringDomain(astExpr.Name, false, astExpr.Global)
					if err != nil {
						return nil, err
					}
				}
			}
			if !domain.Valid() {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "invalid user variable string domain %d", domain)
			}
			// Freeze the row override separately: CHARSET/COLLATION and result
			// metadata still belong to the unmodified static assignment type.
			// Zero is reserved for legacy plans, not for a frozen INHERIT.
			boundStringDomain = uint32(domain) + 1
		}
	}
	variable := &Expr{
		Typ: makePlan2Type(&typ),
		Expr: &plan.Expr_V{
			V: &plan.VarRef{
				Name:              astExpr.Name,
				System:            astExpr.System,
				Global:            astExpr.Global,
				BoundStringDomain: boundStringDomain,
			},
		},
	}
	if nonStringNull {
		// Retain the zero-bound declaration before the ordinary TEXT envelope
		// crosses projection/folding boundaries. This NULL witness is metadata
		// only: it never supplies a value or changes numeric conversion types.
		ensurePreparedNumericMetadata(variable).StringDomainSource = plan.NewLiteralExpr(
			makeSimplePlan2Type(types.T_varchar),
			&plan.Literal{Isnull: true},
		)
	}
	if !astExpr.System && b.numericParamType != nil {
		// User variables are text-backed when their assignment came from a
		// string.  Numeric expressions use MySQL's prefix conversion for such
		// values (for example, '12abc' -> 12), rather than the strict implicit
		// cast which rejects the trailing text.
		if isStringBackedType(typ) {
			return appendExplicitCastBeforeExpr(b.GetContext(), variable, *b.numericParamType)
		}
		return appendCastBeforeExpr(b.GetContext(), variable, *b.numericParamType)
	}
	return variable, nil
}

func isStringBackedType(typ types.Type) bool {
	switch typ.Oid {
	case types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob:
		return true
	default:
		return false
	}
}

func (b *baseBinder) resolveUserVariableType(expr *tree.VarExpr) (Type, bool) {
	if !expr.System {
		if frozen, ok := preparedUserVariable(b.GetContext(), expr.Name); ok {
			return frozen.typ, true
		}
	}
	return b.resolveCurrentUserVariableType(expr)
}

func (b *baseBinder) resolveCurrentUserVariableType(expr *tree.VarExpr) (Type, bool) {
	if b.builder == nil || b.builder.compCtx == nil {
		return Type{}, false
	}
	resolver, ok := b.builder.compCtx.(UserVariableTypeResolver)
	if !ok {
		return Type{}, false
	}
	typ, err := resolver.ResolveVariableType(expr.Name, expr.System, expr.Global)
	if err != nil || (expr.System && typ.Id == 0) {
		return Type{}, false
	}
	return typ, true
}

// resolveUserVariableNumericType returns the numeric type to use when a user
// variable participates in an arithmetic expression. Variables assigned a
// numeric value already carry that assignment type. Text-backed variables are
// evaluated through one value-independent floating-point target: their
// contents can change after PREPARE, so selecting BIGINT/DECIMAL from the
// value observed during binding would freeze the wrong cast in the prepared
// plan. The explicit cast overload consumes MySQL's numeric prefix at runtime.
func (b *baseBinder) resolveUserVariableNumericType(expr *tree.VarExpr) (Type, bool) {
	if typ, ok := b.resolveUserVariableType(expr); ok {
		resolved := makeTypeByPlan2Type(typ)
		if resolved.IsNumeric() {
			return typ, true
		}
		if isStringBackedType(resolved) {
			return makeSimplePlan2Type(types.T_float64), true
		}
	}
	if b.builder == nil || b.builder.compCtx == nil {
		return Type{}, false
	}
	value, err := b.builder.compCtx.ResolveVariable(expr.Name, expr.System, expr.Global)
	if err != nil {
		return Type{}, false
	}
	switch value.(type) {
	case string, []byte:
		// The variable is text-backed but its value is resolved again when a
		// prepared plan executes. Keep the target stable across all contents.
		return makeSimplePlan2Type(types.T_float64), true
	default:
		return Type{}, false
	}
}

const (
	TimeWindowStart = "_wstart"
	TimeWindowEnd   = "_wend"
)

// pageStarOrdinal resolves a generated page star reference through its
// pointer identity only; an ordinary written column reference never enters
// the registry and keeps the normal name-bound ambiguity below.
func (b *baseBinder) pageStarOrdinal(astExpr *tree.UnresolvedName) (ordinal syntheticStarOrdinal, registered bool) {
	if b.builder == nil {
		return syntheticStarOrdinal{}, false
	}
	ordinal, registered = b.builder.syntheticStarOrdinals[astExpr]
	return ordinal, registered
}

func (b *baseBinder) baseBindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (expr *plan.Expr, err error) {
	if b.ctx == nil {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", astExpr.ColNameOrigin())
	}

	col := astExpr.ColName()
	table := astExpr.TblName()
	db := astExpr.DbName()
	key := semanticAstKey(astExpr)
	name := semanticAstDisplayName(key)

	if b.ctx.timeTag > 0 && (col == TimeWindowStart || col == TimeWindowEnd) {
		colPos := int32(len(b.ctx.times))
		typ := plan.Type{Id: int32(types.T_timestamp), NotNullable: true}
		if b.ctx.timeBoundaryType != nil {
			typ = *DeepCopyType(b.ctx.timeBoundaryType)
			typ.NotNullable = true
		}
		expr = plan.NewColExpr(typ, b.ctx.timeTag, colPos, col)
		b.ctx.timeByAst[key] = colPos
		b.ctx.times = append(b.ctx.times, expr)
		return
	}

	relPos := NotFound
	colPos := NotFound
	var typ *plan.Type
	var resolvedBinding *Binding
	localErrCtx := errutil.ContextWithNoReport(b.GetContext(), true)
	// joinOnUnresolved holds the on-clause diagnostic this binder stored for
	// an unresolved table qualifier, for the final delegated-lookup failure
	// branch below.
	var joinOnUnresolved error

	deferred, hasDeferred := b.ctx.paginationCarryLookup[paginationCarryName{database: db, table: table, column: col}]
	hasDeferred = hasDeferred && (depth > 0 || b.ctx.bindingPageOrder && (db != "" || table != "" && deferred.projectedOnly))
	if ordinal, registered := b.pageStarOrdinal(astExpr); registered && b.ctx != nil {
		// The wrap's generated page star reference: bind positionally to the
		// sole derived binding's column by relation tag and ordinal. A
		// user-written reference to an authored duplicate name never enters
		// this map: it keeps the ordinary name-bound ambiguity below.
		resolvedBinding = ordinal.binding
		relPos = ordinal.binding.tag
		colPos = ordinal.colPos
		typ = DeepCopyType(ordinal.binding.types[colPos])
		table = ordinal.binding.table
	} else if hasDeferred {
		// A nested binder reaches this fallback only after attempting
		// its own FROM bindings. A direct ORDER reference on the
		// synthetic page can use the same fully qualified subject
		// identity. Neither path renames an authored local SQL name.
		if deferred.ambiguousTable {
			return nil, moerr.NewInvalidInputf(localErrCtx, "ambiguous table reference '%s'", table)
		}
		if deferred.ambiguous {
			return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", name)
		}
		if deferred.unprojected {
			return nil, moerr.NewBadFieldError(localErrCtx, astExpr.ColNameOrigin(), "order clause")
		}
		resolvedBinding = deferred.binding
		relPos = deferred.binding.tag
		colPos = deferred.pos
		typ = DeepCopyType(deferred.binding.types[colPos])
		table = deferred.binding.table
		col = deferred.binding.cols[colPos]
	} else if len(table) == 0 {
		if binding, ok := b.ctx.bindingOfColumn(col); ok {
			if binding != nil {
				resolvedBinding = binding
				relPos = binding.tag
				colPos = binding.colIdByName[col]
				typ = DeepCopyType(binding.types[colPos])
				table = binding.table
			} else {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", name)
			}
		} else if selectItem, ok := b.ctx.aliasMap[col]; ok {
			// Handle UNION aliases: aliasMap entry exists but column is not in bindingByCol
			// This happens when ORDER BY references a UNION result column inside a function
			if int(selectItem.idx) < len(b.ctx.projects) {
				// Get the tag from the existing project expression
				// In UNION context, ctx.projects[i] references the UNION node's output (lastTag)
				// We need to use the same tag, not ctx.projectTag
				projExpr := b.ctx.projects[selectItem.idx]
				if colExpr, ok := projExpr.Expr.(*plan.Expr_Col); ok {
					return plan.NewColExpr(projExpr.Typ, colExpr.Col.RelPos, colExpr.Col.ColPos, col), nil
				}
				// Fallback to projectTag if the project expression is not a column reference
				return plan.NewColExpr(projExpr.Typ, b.ctx.projectTag, selectItem.idx, col), nil
			}
			err = moerr.NewBadFieldErrorf(localErrCtx, "invalid input: column %s does not exist", name)
		} else {
			err = moerr.NewBadFieldErrorf(localErrCtx, "invalid input: column %s does not exist", name)
		}
	} else {
		binding, ambiguous := b.builder.resolveTableBinding(b.ctx, db, table)
		if ambiguous {
			return nil, moerr.NewInvalidInputf(localErrCtx, "ambiguous table reference '%s'", table)
		}
		if binding != nil {
			resolvedBinding = binding
			colPos = binding.FindColumn(col)
			if binding.dmlStorageColumns != nil {
				if _, physical := b.ctx.dmlPhysicalRefs[astExpr]; physical {
					if pos, ok := binding.dmlStorageColumns[col]; ok {
						colPos = pos
					}
				}
			}
			if colPos == AmbiguousName {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", name)
			}
			if colPos != NotFound {
				typ = DeepCopyType(binding.types[colPos])
				relPos = binding.tag
			} else {
				err = moerr.NewBadFieldErrorf(localErrCtx, "invalid input: column '%s' does not exist", name)
			}
		} else if tb, ok := b.impl.(*TableBinder); ok && tb.joinOn && depth == 0 {
			// A reference this JOIN ON predicate binds directly (depth 0)
			// resolves only against the FROM bindings the clause already
			// owns; a table qualifier that stays unresolved there is out of
			// clause scope, which MySQL reports as an unknown on-clause
			// column rather than a Postgres-style missing FROM entry. The
			// parent-correlation walk below still gets its chance before
			// this error surfaces. A lookup delegated into this binder at
			// depth > 0 originates in another clause — a nested WHERE or
			// SELECT inside the ON subquery — and keeps that clause's own
			// diagnostic.
			err = moerr.NewBadFieldError(localErrCtx, name, "on clause")
			joinOnUnresolved = err
		} else {
			err = moerr.NewInvalidInputf(localErrCtx, "missing FROM-clause entry for table '%v'", table)
		}
	}

	if groupPos, ok := b.correlatedGroupByColPos(depth, astExpr, key, colPos); ok {
		return &plan.Expr{
			Typ: b.ctx.groupOutputType(groupPos),
			Expr: &plan.Expr_Corr{
				Corr: &plan.CorrColRef{
					RelPos: b.ctx.groupTag,
					ColPos: groupPos,
					Depth:  depth,
				},
			},
		}, nil
	}

	if colPos != NotFound {
		if b.builder != nil && b.builder.queryPublication != nil {
			if err = b.builder.queryPublication.recordColumn(relPos, colPos, b.builder.compCtx); err != nil {
				return nil, err
			}
			if typ != nil && typ.NotNullable && b.ctx.nullExtendedTags[relPos] {
				nullable := *typ
				nullable.NotNullable = false
				typ = &nullable
			}
		}
		b.boundCols = append(b.boundCols, boundColumn{
			name:      table + "." + col,
			relation:  relPos,
			columnPos: colPos,
		})
	}
	var virtualRead *plan.Expr
	_, physicalGeneratedRef := b.ctx.physicalGeneratedRefs[astExpr]
	if colPos != NotFound {
		if !physicalGeneratedRef {
			virtualRead, _, err = b.ctx.bindVirtualTimestampRead(resolvedBinding, colPos, depth)
			if err != nil {
				return nil, err
			}
		} else if resolvedBinding != nil && resolvedBinding.virtualTimestampStaged {
			// The staged read value occupies the ordinary column position; the
			// passthrough half of the projection retains the writer-time OLD
			// value needed for secondary-index maintenance.
			colPos += int32(len(resolvedBinding.types))
		}
	}

	if colPos != NotFound {
		expr = &plan.Expr{
			Typ: *typ,
		}

		if virtualRead != nil {
			expr = virtualRead
		} else if depth == 0 {
			expr.Expr = &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: relPos,
					ColPos: colPos,
					Name:   col,
				},
			}
		} else {
			corrRelPos, corrColPos := relPos, colPos
			if aggRelPos, aggColPos, ok := b.correlatedFullGroupByAggregateRef(relPos, colPos, col, typ); ok {
				corrRelPos, corrColPos = aggRelPos, aggColPos
			}
			expr.Expr = &plan.Expr_Corr{
				Corr: &plan.CorrColRef{
					RelPos: corrRelPos,
					ColPos: corrColPos,
					Depth:  depth,
				},
			}
		}
		if err != nil {
			errutil.ReportError(b.GetContext(), err)
			return
		}
		if _, physical := b.ctx.physicalMySQLSpecialRefs[astExpr]; physical {
			return expr, nil
		}
		return b.bindMySQLSpecialValue(expr)
	}

	parent := b.ctx.parentQuery()

	if parent == nil {
		if err != nil {
			errutil.ReportError(b.GetContext(), err)
		}
		return
	}

	if b.ctx.aggregateInputParent != nil && parent == b.ctx.aggregateInputParent {
		if targetBinder, ok := parent.binder.(interface{ setAggregateInputCorrelation(bool) bool }); ok {
			previousAggregateInputCorrelation := targetBinder.setAggregateInputCorrelation(true)
			defer targetBinder.setAggregateInputCorrelation(previousAggregateInputCorrelation)
		}
	}
	expr, err = parent.binder.BindColRef(astExpr, depth+1, isRoot)

	if err == nil {
		b.ctx.isCorrelated = true
	} else if joinOnUnresolved != nil && moerr.IsMoErrCode(err, moerr.ErrInvalidInput) &&
		!b.joinOnNamespaceResolved(db, table) {
		// The delegated lookup walks outward with the same qualified
		// reference, and an InvalidInput it returns is not proof by
		// itself: a binding context that owns the namespace can also
		// return InvalidInput for a column-level failure, such as an
		// ambiguous duplicate-named column. Substitute the on-clause
		// diagnostic only when no binding context the delegation consults
		// holds the table namespace itself: then every scope failed the
		// same missing namespace lookup, and the innermost occurrence,
		// this ON clause, owns the unknown-column class. Any parent error
		// from an owned namespace, and every non-InvalidInput parent
		// error, keeps the parent's own diagnostic; successful outer
		// correlation above is untouched.
		err = joinOnUnresolved
	}

	return
}

// joinOnNamespaceResolved reports whether any binding context that a
// delegated parent lookup walks holds a binding for the qualified table
// namespace: the binder-bearing ancestor chain, skipping the binder-less
// contexts the parent delegation never binds against, with the same
// per-context lazy default-database fallback as the delegated lookup. A
// namespace owned by an outer context means that context binds against it,
// so a delegated InvalidInput born there is a column-level failure of the
// owned namespace rather than a missing namespace.
func (b *baseBinder) joinOnNamespaceResolved(db, table string) bool {
	for c := b.ctx.parent; c != nil; c = c.parent {
		if c.binder == nil {
			continue
		}
		if binding, ambiguous := b.builder.resolveTableBinding(c, db, table); binding != nil || ambiguous {
			return true
		}
	}
	return false
}

func (b *baseBinder) correlatedGroupByColPos(depth int32, ref *tree.UnresolvedName, key string, colPos int32) (int32, bool) {
	// An aggregate argument runs on input rows, before the group tag exists.
	if depth == 0 || b.aggregateInputCorrelation || b.ctx == nil || len(b.ctx.groupByAst) == 0 {
		return 0, false
	}
	// Match the same resolved column as a direct grouped projection.
	pos, ok := lookupGroupByAst(b.ctx, ref, key)
	if !ok || pos < 0 || int(pos) >= len(b.ctx.groups) {
		return 0, false
	}
	if colPos != NotFound {
		return pos, true
	}
	// A nested scalar can read a captured grouping key even though the
	// intermediate query has no local FROM column for it.
	group := b.ctx.groups[pos]
	if group.GetCorr() == nil && displayWrappedCorrColRef(group) == nil {
		return 0, false
	}
	return pos, ref.DbName() == ""
}

func (b *baseBinder) correlatedFullGroupByAggregateRef(relPos, colPos int32, col string, typ *plan.Type) (int32, int32, bool) {
	if b == nil || b.ctx == nil || b.builder == nil || typ == nil || !b.builder.mysqlFullGroupByCompat {
		return 0, 0, false
	}
	if b.aggregateInputCorrelation {
		return 0, 0, false
	}
	if !b.ctx.aggregateQueryForFullGroupBy() {
		return 0, 0, false
	}
	if groupByContainsColumn(b.ctx, relPos, colPos) {
		return 0, 0, false
	}
	binding := b.ctx.bindingByTag[relPos]
	if binding == nil || !b.builder.mysqlFullGroupByAllowsColumn(b.ctx, binding, colPos) {
		return 0, 0, false
	}

	source := plan.NewColExpr(*typ, relPos, colPos, col)
	agg, err := BindFuncExprImplByPlanExpr(b.builder.compCtx.GetContext(), "any_value", []*plan.Expr{source})
	if err != nil {
		return 0, 0, false
	}
	aggPos := int32(len(b.ctx.aggregates))
	b.ctx.aggregates = append(b.ctx.aggregates, agg)
	return b.ctx.aggregateTag, aggPos, true
}

func (b *baseBinder) setAggregateInputCorrelation(v bool) bool {
	previous := b.aggregateInputCorrelation
	b.aggregateInputCorrelation = v
	return previous
}

func (b *baseBinder) corrColRefTargetsGroup(corr *plan.CorrColRef) bool {
	ctx := b.corrColRefTargetContext(corr)
	return ctx != nil && ctx.groupTag > 0 && corr.RelPos == ctx.groupTag
}

func (b *baseBinder) corrColRefTargetsCurrentGroup(corr *plan.CorrColRef) bool {
	return corr != nil && b.ctx != nil && b.ctx.groupTag > 0 && corr.RelPos == b.ctx.groupTag
}

func (b *baseBinder) corrColRefAllowedByCurrentQuery(corr *plan.CorrColRef) bool {
	return b.corrColRefAllowedByQueryContext(b.ctx, corr)
}

func (b *baseBinder) corrColRefTargetsCurrentQueryInput(corr *plan.CorrColRef) bool {
	if b == nil || b.ctx == nil || corr == nil {
		return false
	}
	binding, ok := b.ctx.bindingByTag[corr.RelPos]
	return ok && binding != nil
}

func (b *baseBinder) corrColRefTargetsAggregateInputParent(corr *plan.CorrColRef) bool {
	if b == nil || b.ctx == nil || b.ctx.aggregateInputParent == nil || corr == nil {
		return false
	}
	return b.corrColRefTargetContext(corr) == b.ctx.aggregateInputParent
}

func (b *baseBinder) corrColRefAllowedByTargetQuery(corr *plan.CorrColRef) bool {
	return b.corrColRefAllowedByQueryContext(b.corrColRefTargetContext(corr), corr)
}

func (b *baseBinder) corrColRefAllowedByQueryContext(ctx *BindContext, corr *plan.CorrColRef) bool {
	if ctx == nil || corr == nil {
		return false
	}
	if ctx.aggregateTag > 0 && corr.RelPos == ctx.aggregateTag {
		return true
	}
	binding, ok := ctx.bindingByTag[corr.RelPos]
	if !ok || binding == nil {
		return false
	}
	if !ctx.aggregateQueryForFullGroupBy() {
		return true
	}
	return b.builder.mysqlFullGroupByAllowsColumn(ctx, binding, corr.ColPos)
}

func (b *baseBinder) corrColRefTargetContext(corr *plan.CorrColRef) *BindContext {
	if corr == nil {
		return nil
	}
	ctx := b.ctx
	for depth := int32(0); depth < corr.Depth && ctx != nil; depth++ {
		ctx = ctx.parentQuery()
	}
	return ctx
}

func (b *baseBinder) baseBindSubquery(astExpr *tree.Subquery, isRoot bool) (*Expr, error) {
	if b.ctx == nil {
		return nil, moerr.NewInvalidInput(b.GetContext(), "field reference doesn't support SUBQUERY")
	}
	subCtx := NewBindContext(b.builder, b.ctx)
	if b.builder.bitCountScalarTarget == astExpr {
		next := bitCountForwardedScalar(astExpr)
		subCtx.bitCountScalarForward = next != nil
		previous := b.builder.bitCountScalarTarget
		b.builder.bitCountScalarTarget = next
		defer func() { b.builder.bitCountScalarTarget = previous }()
	}
	zeroScalarSourceSafe := !astExpr.Exists && zeroLimitScalarSourceSafe(astExpr.Select, subCtx)
	udfResolutionCount := b.builder.udfResolutionCount
	udfExpansionDepth := b.builder.udfExpansionDepth
	b.builder.nextExistentialBlock++
	subCtx.existentialBlock = b.builder.nextExistentialBlock
	subCtx.subqueryNestingDepth = b.ctx.subqueryNestingDepth + 1
	if b.subqueryInAggregateInput {
		subCtx.aggregateInputParent = b.ctx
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
	defer func() {
		b.builder.isForUpdate = savedIsForUpdate
	}()

	var nodeID int32
	var err error
	zeroScalarGeneration := b.builder.zeroScalarRewriteGeneration
	zeroScalarRetention := b.builder.zeroScalarRetentionGeneration
	zeroScalarValidationSpecial := b.builder.zeroScalarValidationSpecialGeneration
	// Only the direct SELECT list of EXISTS can discard a call. A DISTINCT
	// with OFFSET can consume its values to determine whether a row survives.
	bindExists := func(sel *tree.Select) {
		if clause, ok := sel.Select.(*tree.SelectClause); ok && astExpr.Exists {
			subCtx.discardSQLUDFProjection = !clause.Distinct || sel.Limit == nil || sel.Limit.Offset == nil
		}
	}
	switch subquery := astExpr.Select.(type) {
	case *tree.ParenSelect:
		bindExists(subquery.Select)
		nodeID, err = b.builder.bindSelect(subquery.Select, subCtx, false)
		if err != nil {
			return nil, err
		}
	case *tree.Select:
		bindExists(subquery)
		nodeID, err = b.builder.bindSelect(subquery, subCtx, false)
		if err != nil {
			return nil, err
		}

	default:
		return nil, moerr.NewNYIf(b.GetContext(), "unsupported select statement: %s", tree.String(astExpr, dialect.MYSQL))
	}
	if b.builder.zeroScalarRewriteGeneration != zeroScalarGeneration ||
		b.builder.zeroScalarRetentionGeneration != zeroScalarRetention {
		if b.builder.zeroScalarValidationSpecialGeneration != zeroScalarValidationSpecial {
			return nil, moerr.NewNYI(b.GetContext(), "special source in correlated scalar LIMIT 0 wrapper")
		}
		sources, err := collectUDFArgumentAuthorizationSources(b.builder, nil, []int32{nodeID})
		if err != nil {
			return nil, err
		}
		// A control function folded while binding an affected wrapper might
		// already be missing from the sources checked by the frontend.
		if zeroLimitScalarHasControlFunction(astExpr.Select) {
			controlRetained := false
			for source := range sources {
				if NodeHasMoCtrl(b.builder.qry.Nodes[source]) {
					controlRetained = true
					break
				}
			}
			if !controlRetained {
				return nil, moerr.NewNYI(b.GetContext(), "special source in correlated scalar LIMIT 0 wrapper")
			}
		}
		if b.builder.zeroScalarPolicy == zeroScalarValidateOnly {
			if err := b.builder.validateZeroScalarSpecialSources(sources); err != nil {
				return nil, err
			}
		} else {
			if err := b.builder.retainZeroScalarAuthorizationSources(sources); err != nil {
				return nil, err
			}
		}
		if len(sources) != 0 {
			b.builder.zeroScalarArgumentWrappers = append(b.builder.zeroScalarArgumentWrappers, nodeID)
		}
	}
	subCtx.zeroScalarRootSourceSafe = zeroScalarSourceSafe && udfExpansionDepth == 0 &&
		b.builder.udfExpansionDepth == 0 && b.builder.udfResolutionCount == udfResolutionCount
	if subCtx.zeroScalarRootSourceSafe {
		// Bound scalar references can later be copied into SQL UDF arguments.
		// Keep this summary sticky for the lifetime of the statement.
		b.builder.hasZeroScalarSourceCandidate = true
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
		if source, ok := collationForExpression(subCtx.results[0]); ok {
			source.apply(&returnExpr.Typ)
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
			// An untyped parameter is represented as TEXT until its surrounding
			// expression provides a type.  CASE WHEN is a boolean context, so
			// make that contract explicit before the CASE overload checker sees
			// the parameter.  Without this cast `CASE WHEN ?` is rejected as
			// [TEXT ...], even though the same expression with a literal works.
			args = append(args, bindCaseConditionParam(whenExpr.Cond))
		}
		args = append(args, whenExpr.Val)
	}

	if astExpr.Else != nil {
		args = append(args, astExpr.Else)
	} else {
		args = append(args, tree.NewNumVal("", "", false, tree.P_null))
	}

	expr, err := b.bindFuncExprImplByAstExpr("case", args, depth)
	if err == nil {
		return b.bindPreparedFieldCase(expr, astExpr)
	}
	return expr, err
}

func bindCaseConditionParam(expr tree.Expr) tree.Expr {
	if _, ok := unwrapParenExpr(expr).(*tree.ParamExpr); !ok {
		return expr
	}
	return tree.NewCastExpr(expr, tree.TYPE_BOOL)
}

func (b *baseBinder) bindRangeCond(astExpr *tree.RangeCond, depth int32, isRoot bool) (*Expr, error) {
	bind := func() (*Expr, error) {
		if astExpr.Not {
			// rewrite 'col not between 1, 20' to 'col < 1 or col > 20'
			newLeftExpr := tree.NewComparisonExpr(tree.LESS_THAN, astExpr.Left, astExpr.From)
			newRightExpr := tree.NewComparisonExpr(tree.GREAT_THAN, astExpr.Left, astExpr.To)
			return b.bindFuncExprImplByAstExpr("or", []tree.Expr{newLeftExpr, newRightExpr}, depth)
		} else {
			if _, ok := astExpr.Left.(*tree.Tuple); ok {
				newLeftExpr := tree.NewComparisonExpr(tree.GREAT_THAN_EQUAL, astExpr.Left, astExpr.From)
				newRightExpr := tree.NewComparisonExpr(tree.LESS_THAN_EQUAL, astExpr.Left, astExpr.To)
				return b.bindFuncExprImplByAstExpr("and", []tree.Expr{newLeftExpr, newRightExpr}, depth)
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
	if b.numericParamType != nil &&
		(astExpr.Op == tree.PLUS || astExpr.Op == tree.MINUS) &&
		(isSyntacticIntervalOperand(astExpr.Left) || isSyntacticIntervalOperand(astExpr.Right)) {
		// `x +/- INTERVAL n unit` is temporal arithmetic rewriting into
		// DATE_ADD/DATE_SUB: like that function's own argument boundary, its
		// operands must keep their source domains even when an enclosing
		// numeric expression has already installed a numeric context here.
		// The inherited context is restored on every exit path, so the
		// temporal result is still typed normally for the remaining outer
		// numeric consumers.
		inheritedParamType := b.numericParamType
		inheritedSubqueryTarget := b.numericSubqueryTarget
		b.numericParamType = nil
		b.numericSubqueryTarget = nil
		defer func() {
			b.numericParamType = inheritedParamType
			b.numericSubqueryTarget = inheritedSubqueryTarget
		}()
	}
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

func (b *baseBinder) bindBinaryExprWithCurrentContext(astExpr *tree.BinaryExpr, depth int32) (*Expr, error) {
	switch astExpr.Op {
	case tree.PLUS:
		return b.bindFuncExprImplByAstExpr("+", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.MINUS:
		return b.bindFuncExprImplByAstExpr("-", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.MULTI:
		return b.bindFuncExprImplByAstExpr("*", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.MOD:
		return b.bindFuncExprImplByAstExpr("%", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
	case tree.DIV:
		return b.bindFuncExprImplByAstExpr("/", []tree.Expr{astExpr.Left, astExpr.Right}, depth)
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
	case *tree.ParamExpr, *tree.VarExpr, *tree.NumVal, *tree.ParenExpr, *tree.CastExpr:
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
	// A direct user variable assigned from text must retain string semantics
	// when it is merely being coerced to a DML/projection target.  In
	// particular, inserting CAST(? AS CHAR) into BIT uses the source bytes
	// ("5" -> 53), whereas an arithmetic expression such as @v + 0 must enter
	// the numeric context below.  Do not let the target-type propagation turn
	// the former into a value-dependent numeric cast.
	if outer != nil && isDirectUserVariableExpr(astExpr) {
		paramType := b.numericParamType
		b.numericParamType = nil
		defer func() { b.numericParamType = paramType }()
		return b.impl.BindExpr(astExpr, depth, false)
	}
	if outer != nil && preparedSourceBindings(b.GetContext()) != nil && !functionTarget {
		if _, direct := unwrapParenExpr(astExpr).(*tree.ParamExpr); direct {
			// A bare assignment marker is a source value. Its destination cast
			// must retain string bytes (not arithmetic numeric coercion).
			paramType := b.numericParamType
			b.numericParamType = nil
			defer func() { b.numericParamType = paramType }()
			return b.impl.BindExpr(astExpr, depth, false)
		}
	}
	if b.numericParamType != nil {
		return b.impl.BindExpr(astExpr, depth, false)
	}
	scan, err := b.numericAstTypesWithHint(astExpr, depth, outer)
	if err != nil || (!scan.hasParam && !scan.hasVar) || scan.incompatible {
		if err != nil {
			return nil, err
		}
		return b.bindNumericExprWithoutNewContext(astExpr, depth)
	}
	if scan.hasParam && (b.builder == nil || !b.builder.isReusablePlan()) {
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

func isDirectUserVariableExpr(expr tree.Expr) bool {
	for {
		paren, ok := expr.(*tree.ParenExpr)
		if !ok {
			break
		}
		expr = paren.Expr
	}
	variable, ok := expr.(*tree.VarExpr)
	return ok && !variable.System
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
	strong        []Type
	temporalHints []Type
	weakDecimals  []Type
	hasParam      bool
	// hasParamRef identifies an actual prepared marker in the scanned
	// expression. hasParam is broader: scalar subqueries use it to preserve
	// deferred numeric-context propagation even when their result type cannot
	// be inferred statically. Callers that need to distinguish a marker from a
	// deferred-but-unknown scalar expression must use hasParamRef.
	hasParamRef bool
	// String markers enter arithmetic as numeric values, but an integer peer
	// alone must not turn their default approximate domain into BIGINT.
	hasStringParam bool
	hasVar         bool
	hasUnknown     bool
	incompatible   bool
	// enumColumn is set for a column of type ENUM.
	enumColumn bool
}

func (s numericAstTypeScan) merge(other numericAstTypeScan) numericAstTypeScan {
	s.strong = append(s.strong, other.strong...)
	s.temporalHints = append(s.temporalHints, other.temporalHints...)
	s.weakDecimals = append(s.weakDecimals, other.weakDecimals...)
	s.hasParam = s.hasParam || other.hasParam
	s.hasParamRef = s.hasParamRef || other.hasParamRef
	s.hasStringParam = s.hasStringParam || other.hasStringParam
	s.hasVar = s.hasVar || other.hasVar
	s.hasUnknown = s.hasUnknown || other.hasUnknown
	s.incompatible = s.incompatible || other.incompatible
	return s
}

func numericAstTypedOperand(typ Type) numericAstTypeScan {
	oid := types.T(typ.Id)
	if oid == types.T_any {
		return numericAstTypeScan{}
	}
	// TIME participates in numeric arithmetic through the existing decimal
	// coercion rules, even though it is not a numeric type to IsNumeric(). Keep
	// the TIME expression itself typed as TIME; this hint is only used while
	// inferring the type of a prepared marker or user variable in the same
	// arithmetic subtree.
	if oid == types.T_time {
		hint := types.T_decimal64.ToType()
		hint.Scale = typ.Scale
		return numericAstTypeScan{temporalHints: []Type{makePlan2Type(&hint)}}
	}
	if !makeTypeByPlan2Type(typ).IsNumeric() {
		return numericAstTypeScan{incompatible: true, enumColumn: oid == types.T_enum}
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

func numericAstScanHasKnownType(scan numericAstTypeScan) bool {
	// Weak decimal literals are deliberately not static types here. Their
	// activation depends on the surrounding numeric context; treating one as
	// known would bypass the deferred context propagation for expressions such
	// as ? + 0.5.
	return len(scan.strong) > 0 || len(scan.temporalHints) > 0
}

func numericAstScanSingleType(scan numericAstTypeScan) (Type, bool) {
	if len(scan.weakDecimals) != 0 || len(scan.strong)+len(scan.temporalHints) != 1 {
		return Type{}, false
	}
	if len(scan.strong) == 1 {
		return scan.strong[0], true
	}
	return scan.temporalHints[0], true
}

func shouldIncludeTemporalHints(scan numericAstTypeScan, outer *types.Type) bool {
	if len(scan.temporalHints) == 0 {
		return false
	}
	// A TIME operand supplies the numeric context when no genuine numeric
	// operand is available. In that case the hint must remain visible so a
	// direct TIME + ? expression still selects DECIMAL64.
	if len(scan.strong) == 0 {
		return true
	}
	// Do not let a provisional TIME decimal widen an independently integral
	// subtree. The completed integer result is coerced at the outer TIME
	// boundary by the normal arithmetic binder.
	integralOnly := true
	for _, typ := range scan.strong {
		oid := types.T(typ.Id)
		if !oid.IsInteger() && oid != types.T_bit {
			integralOnly = false
			break
		}
	}
	if !integralOnly {
		return true
	}
	if len(scan.weakDecimals) > 0 && shouldActivateWeakDecimal(scanTypes(scan.strong), outer) {
		return true
	}
	return outer != nil && (outer.Oid.IsDecimal() || outer.Oid.IsFloat())
}

func scanTypes(planTypes []Type) []types.Type {
	typesKnown := make([]types.Type, 0, len(planTypes))
	for _, typ := range planTypes {
		typesKnown = append(typesKnown, makeTypeByPlan2Type(typ))
	}
	return typesKnown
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

// isSyntacticIntervalOperand reports whether expr is the parser's
// `INTERVAL <expr> <unit>` production, optionally parenthesized: the grammar
// reduces that production to a two-argument function named interval whose
// second argument is the time unit, and the interval rewrite binds exactly
// this shape to the INTERVAL type. A function that merely shares the
// spelling but carries another arity or argument shape is an ordinary
// function call, not syntactic INTERVAL.
func isSyntacticIntervalOperand(expr tree.Expr) bool {
	funcExpr, ok := unwrapParenExpr(expr).(*tree.FuncExpr)
	if !ok || len(funcExpr.Exprs) != 2 {
		return false
	}
	_, secondIsUnit := funcExpr.Exprs[1].(*tree.TimeUnitExpr)
	return secondIsUnit && numericAstFunctionName(funcExpr) == "interval"
}

func (b *baseBinder) numericAstTypesInternalWithHint(
	astExpr tree.Expr,
	depth int32,
	resolveColumn numericAstColumnResolver,
	hint *Type,
) (numericAstTypeScan, error) {
	switch expr := astExpr.(type) {
	case *tree.ParamExpr:
		if preparedSourceBindings(b.GetContext()) != nil {
			binding, err := preparedSourceBindingAt(b.GetContext(), expr.Offset)
			if err != nil {
				return numericAstTypeScan{}, err
			}
			if binding.Type.Oid.IsMySQLString() {
				// A string source remains a string outside numeric arithmetic.
				// Here its value needs the surrounding numeric domain, not the
				// string/string CONCAT overload of '+'.
				scan := numericAstTypeScan{hasParam: true, hasParamRef: true, hasStringParam: true}
				if typ, ok := preparedExactNumericStringType(b.GetContext(), expr.Offset-1); ok && typ.Oid.IsDecimal() {
					// Exact decimal text can participate in an exact arithmetic
					// context. The helper keeps every lexical decision out of the
					// type-only cache, including integer and invalid spellings.
					scan.weakDecimals = []Type{makePlan2Type(&typ)}
				}
				return scan, nil
			}
			if binding.Type.Oid == types.T_any {
				return numericAstTypeScan{hasParam: true, hasParamRef: true}, nil
			}
			return numericAstTypedOperand(makePlan2Type(&binding.Type)), nil
		}
		return numericAstTypeScan{hasParam: true, hasParamRef: true}, nil
	case *tree.VarExpr:
		if expr.System {
			return numericAstTypeScan{hasUnknown: true}, nil
		}
		if typ, ok := b.resolveUserVariableNumericType(expr); ok {
			scan := numericAstTypedOperand(typ)
			scan.hasVar = true
			return scan, nil
		}
		return numericAstTypeScan{hasVar: true}, nil
	case *tree.Subquery:
		if expr.Exists {
			return numericAstTypeScan{}, nil
		}
		// A scalar subquery is only parameter-bearing when its projection really
		// contains a marker.  Unknown result type and parameter provenance are
		// separate states: treating every literal scalar subquery as a parameter
		// would make an otherwise statically typed expression enter the deferred
		// numeric overload path.
		return b.numericScalarSubqueryAstTypes(expr, depth)
	case *tree.ParenExpr:
		return b.numericAstTypesInternalWithHint(expr.Expr, depth, resolveColumn, hint)
	case *tree.BinaryExpr:
		if !isNumericBinaryOp(expr.Op) {
			return numericAstTypeScan{}, nil
		}
		// `x +/- INTERVAL n unit` is the operator spelling of DATE_ADD/
		// DATE_SUB, not numeric arithmetic. Both operands must reach the
		// operator binding with their own domains - date-like text, user
		// variables, prepared markers, temporal columns - so the existing
		// temporal rewrite can consume the source values. Establishing the
		// default numeric context over the whole subtree here would
		// prefix-convert date text to DOUBLE before that rewrite and fail
		// the dispatch.
		if (expr.Op == tree.PLUS || expr.Op == tree.MINUS) &&
			(isSyntacticIntervalOperand(expr.Left) || isSyntacticIntervalOperand(expr.Right)) {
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
		if expr.Op == tree.INTEGER_DIV {
			// DIV reads an ENUM as a BIGINT. Without this, a marker next to it
			// becomes a DOUBLE, and a DECIMAL value is no longer exact.
			bigint := numericAstTypedOperand(makeSimplePlan2Type(types.T_int64))
			// A string value with a whole number is exact as well.
			leftEnum := left.enumColumn && isColumnAst(expr.Left)
			rightEnum := right.enumColumn && isColumnAst(expr.Right)
			if leftEnum {
				left, right = bigint, b.wholeNumberStringAsDecimal(expr.Right, right)
			}
			if rightEnum {
				left, right = b.wholeNumberStringAsDecimal(expr.Left, left), bigint
			}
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
		scan := numericAstTypedOperand(typ)
		if _, direct := unwrapParenExpr(expr.Expr).(*tree.ParamExpr); direct {
			// The cast owns the result domain. Looking at the marker's text
			// spelling here would make a type-stable plan value dependent.
			scan.hasParam, scan.hasParamRef = true, true
			return scan, nil
		}
		// The explicit cast fixes the resulting type, but its source can still
		// contain a prepared marker. Preserve that marker for callers that need
		// to decide whether the value is execution-time supplied.
		source, err := b.numericAstTypesInternalWithHint(expr.Expr, depth, resolveColumn, hint)
		if err != nil {
			return numericAstTypeScan{}, err
		}
		scan.hasParam = source.hasParam
		scan.hasParamRef = source.hasParamRef
		scan.hasVar = source.hasVar
		return scan, nil
	case *tree.BitCastExpr:
		typ, err := getTypeFromAst(b.GetContext(), expr.Type)
		if err != nil {
			return numericAstTypeScan{}, err
		}
		scan := numericAstTypedOperand(typ)
		source, err := b.numericAstTypesInternalWithHint(expr.Expr, depth, resolveColumn, hint)
		if err != nil {
			return numericAstTypeScan{}, err
		}
		scan.hasParam = source.hasParam
		scan.hasParamRef = source.hasParamRef
		scan.hasVar = source.hasVar
		return scan, nil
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
					scan.hasParamRef = scan.hasParamRef || argScan.hasParamRef
					scan.hasVar = scan.hasVar || argScan.hasVar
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
				scan.hasParamRef = scan.hasParamRef || argScan.hasParamRef
				scan.hasVar = scan.hasVar || argScan.hasVar
			}
			return scan, nil
		}
		if !makeTypeByPlan2Type(typ).IsNumeric() {
			return numericAstTypeScan{}, nil
		}
		scan := numericAstTypedOperand(typ)
		// A statically known return type does not mean that all of the
		// expression's inputs are known at prepare time. Preserve marker and
		// variable provenance through this branch as well; otherwise a nested
		// expression such as ABS((SELECT ROUND(? + 0))) can silently lose the
		// marker after ROUND's integer type is inferred.
		for _, arg := range expr.Exprs {
			argScan, scanErr := b.numericAstTypesInternalWithHint(arg, depth, resolveColumn, hint)
			if scanErr != nil {
				return numericAstTypeScan{}, scanErr
			}
			scan.hasParam = scan.hasParam || argScan.hasParam
			scan.hasParamRef = scan.hasParamRef || argScan.hasParamRef
			scan.hasVar = scan.hasVar || argScan.hasVar
		}
		return scan, nil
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
	case *tree.Tuple:
		var scan numericAstTypeScan
		for _, item := range expr.Exprs {
			itemScan, err := b.numericAstTypesInternalWithHint(item, depth, resolveColumn, hint)
			if err != nil {
				return numericAstTypeScan{}, err
			}
			scan = scan.merge(itemScan)
		}
		return scan, nil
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
			(scan.hasParam && !numericAstScanHasKnownType(scan)) {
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
			(scan.hasParam && !numericAstScanHasKnownType(scan)) {
			return Type{}, false, err
		}
		typ, ok := numericTypeFromAstScan(scan, nil)
		return typ, ok, nil
	case *tree.UnresolvedName:
		if resolveColumn == nil {
			return Type{}, false, nil
		}
		scan, ok := resolveColumn(expr)
		if !ok || scan.incompatible || scan.hasParam {
			return Type{}, false, nil
		}
		typ, known := numericAstScanSingleType(scan)
		return typ, known, nil
	case *tree.Subquery:
		if expr.Exists {
			return Type{}, false, nil
		}
		scan, err := b.numericScalarSubqueryAstTypes(expr, depth)
		if err != nil || scan.incompatible || scan.hasParam {
			return Type{}, false, err
		}
		typ, known := numericAstScanSingleType(scan)
		return typ, known, nil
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
	typesKnown := scanTypes(scan.strong)
	var outerType *types.Type
	if outer != nil {
		typ := makeTypeByPlan2Type(*outer)
		outerType = &typ
	}
	activateDecimal := len(scan.weakDecimals) > 0 && shouldActivateWeakDecimal(typesKnown, outerType)
	if scan.hasStringParam && !activateDecimal && (outerType == nil || !outerType.Oid.IsDecimal()) {
		approximate := types.T_float64.ToType()
		return makePlan2Type(&approximate), true
	}
	if shouldIncludeTemporalHints(scan, outerType) {
		for i := range scan.temporalHints {
			typesKnown = append(typesKnown, makeTypeByPlan2Type(scan.temporalHints[i]))
		}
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
	if err := b.prepareValuesSubqueryContext(); err != nil {
		return numericAstTypeScan{}, err
	}
	var owner *tree.Select
	switch selectStmt := subquery.Select.(type) {
	case *tree.Select:
		owner = selectStmt
	case *tree.ParenSelect:
		owner = selectStmt.Select
	default:
		// Keep the scanner independent of the parser's choice of wrapper. A
		// scalar subquery can be represented directly by a SELECT clause or a
		// UNION statement in unit-constructed ASTs, and both still expose the
		// same numeric projection information.
		owner = &tree.Select{Select: subquery.Select}
	}
	if owner == nil || owner.Select == nil {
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
		visible[strings.ToLower(string(cte.Name.Alias))] = cte
	}
	return visible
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
		info := infos[i]
		if info.deferMetadata {
			continue
		}
		source := &sources[i]
		source.alias = strings.ToLower(info.alias)
		source.name = strings.ToLower(info.sourceName)
		probe := *b
		var cte *tree.CTE
		if info.source == nil && info.sourceSchema == "" {
			if b.ctx == nil {
				cte = ctes[source.name]
			} else if ref := b.ctx.findCTE(info.sourceName); ref != nil {
				cte = ref.ast
				probe.ctx = numericCteBindingContext(b.ctx, ref)
			}
		}
		var cols []string
		var scans []numericAstTypeScan
		var known bool
		var err error
		switch {
		case cte != nil:
			cols, scans, known, err = probe.numericScalarStatementOutputs(nil, cte.Stmt, depth, visiting, ctes)
			if known {
				cols = applyCTEColumnList(cols, cte.Name.Cols, true)
			}
		case info.source != nil:
			cols, scans, known, err = probe.numericScalarSelectOutputs(info.source, depth, visiting, ctes)
		case info.sourceName != "" && b.builder != nil:
			visible := numericPhysicalTableVisibleCols(b.builder, info, b.ctx)
			if visible == nil {
				continue
			}
			known = true
			cols = make([]string, 0, len(visible))
			for _, col := range visible {
				cols = append(cols, strings.ToLower(col.Name))
				scans = append(scans, numericAstTypedOperand(col.Typ))
			}
		}
		if err != nil {
			return nil, false
		}
		if known {
			source.cols = applyDerivedAliasColumns(cols, info.aliasCols, true)
			source.types = scans
			source.known = source.cols != nil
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
	if owner == nil || visiting[owner] {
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
	if owner != nil && owner.With != nil && b.ctx != nil {
		probe := *b
		probe.ctx = numericCteBindingContext(b.ctx, nil)
		if !registerNumericCteDefinitions(owner, probe.ctx) {
			return nil, nil, false, nil
		}
		b = &probe
	}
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
			col := ""
			if selectExpr.As != nil && !selectExpr.As.Empty() {
				col = strings.ToLower(selectExpr.As.Origin())
			} else if name, ok := selectExpr.Expr.(*tree.UnresolvedName); ok {
				col = strings.ToLower(name.ColName())
			}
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
			cols = append(cols, col)
			scans = append(scans, scan)
		}
		return cols, scans, true, nil
	case *tree.ValuesStatement:
		return b.numericScalarValuesOutputs(selectStmt.Rows, depth)
	case *tree.ValuesClause:
		return b.numericScalarValuesOutputs(selectStmt.Rows, depth)
	case *tree.Select:
		return b.numericScalarSelectOutputs(selectStmt, depth, visiting, ctes)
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
		return b.numericScalarSelectOutputs(selectStmt.Select, depth, visiting, ctes)
	default:
		return nil, nil, false, nil
	}
}

func (b *baseBinder) numericScalarValuesOutputs(rows []tree.Exprs, depth int32) ([]string, []numericAstTypeScan, bool, error) {
	cols := valuesOutputNames(rows)
	if cols == nil {
		return nil, nil, false, nil
	}
	scans := make([]numericAstTypeScan, len(cols))
	for _, row := range rows {
		for i, cell := range row {
			scan, err := b.numericAstTypesInternal(cell, depth, nil)
			if err != nil {
				return nil, nil, false, err
			}
			scans[i] = scans[i].merge(scan)
		}
	}
	return cols, scans, true, nil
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
	cols := make([]string, 0, len(sources[source].cols))
	scans := make([]numericAstTypeScan, 0, len(sources[source].types))
	for pos, name := range visibleStarColumns(sources[source].cols) {
		cols = append(cols, name)
		scans = append(scans, sources[source].types[pos])
	}
	return cols, scans, true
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
	column := strings.ToLower(name.ColName())
	table := strings.ToLower(name.TblName())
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
	case "abs", "ceil", "ceiling", "floor", "round", "truncate", "sign",
		"sqrt", "power", "pow", "exp", "ln", "log", "log2", "log10":
		return true
	default:
		return false
	}
}

func isNumericContextFunction(name string) bool {
	switch name {
	case "+", "-", "*", "/", "%", "div", "^", "unary_plus", "unary_minus",
		"mod", "if", "coalesce", "ifnull", "nullif":
		return true
	default:
		return false
	}
}

func numericFunctionResultArgs(name string, argCount int) ([]int, bool) {
	switch name {
	case "mod":
		if argCount != 2 {
			return nil, false
		}
		return []int{0, 1}, true
	case "if":
		if argCount != 3 {
			return nil, false
		}
		return []int{1, 2}, true
	case "coalesce", "ifnull":
		if argCount == 0 {
			return nil, false
		}
		indexes := make([]int, argCount)
		for i := range indexes {
			indexes[i] = i
		}
		return indexes, true
	case "nullif":
		if argCount != 2 {
			return nil, false
		}
		return []int{0}, true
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
	case "case", "if", "ifnull", "nullif":
		return true
	default:
		return false
	}
}

// mysqlNumericPrefixBitwiseArg identifies textual operands of numeric bitwise
// operators. MySQL consumes the leading decimal integer and evaluates its
// unsigned 64-bit bit pattern; binary string families must continue through
// their bytewise overloads. The existing comparison-cast overload keeps the
// plan wire contract stable for older CN executors.
func mysqlNumericPrefixBitwiseArg(name string, idx, argCount int, source, target types.Type) bool {
	if source.Oid != types.T_char && source.Oid != types.T_varchar && source.Oid != types.T_text {
		return false
	}
	if !target.Oid.IsInteger() || idx < 0 || idx >= argCount {
		return false
	}
	if name == "unary_tilde" {
		return idx == 0 && argCount == 1
	}
	switch name {
	case "&", "|", "^", "<<", ">>":
		return idx < 2 && argCount == 2
	default:
		return false
	}
}

// mysqlNumericPrefixFunctionArg identifies builtin arguments where MySQL
// converts a textual value by consuming its leading decimal number. The
// planner uses the existing comparison-cast overload for these conversions so
// the serialized plan remains executable by older CNs; binary string families
// are intentionally excluded.
func mysqlNumericPrefixFunctionArg(name string, idx, argCount int, source, target types.Type) bool {
	if source.Oid != types.T_char && source.Oid != types.T_varchar && source.Oid != types.T_text {
		return false
	}
	if !target.Oid.IsInteger() && !target.Oid.IsFloat() && !target.Oid.IsDecimal() {
		return false
	}

	switch strings.ToLower(name) {
	case "left", "right", "lpad", "rpad", "repeat":
		return idx == 1 && argCount >= 2
	case "space":
		return idx == 0 && argCount == 1
	case "substring", "substr", "mid":
		return (idx == 1 || idx == 2) && idx < argCount
	case "insert":
		return (idx == 1 || idx == 2) && idx < argCount
	case "locate":
		return idx == 2 && argCount == 3
	case "substring_index":
		return idx == 2 && argCount == 3
	case "elt", "make_set":
		return idx == 0 && argCount >= 2
	case "export_set":
		return (idx == 0 || idx == 4) && idx < argCount
	default:
		return false
	}
}

func (b *baseBinder) numericColumnType(astExpr *tree.UnresolvedName) (Type, bool) {
	if b.ctx == nil {
		return b.numericColumnTypeForPersistedExpressionBinder(astExpr)
	}
	ctx := b.ctx
	for ctx != nil {
		if typ, found, stop := b.numericColumnTypeInContext(ctx, astExpr); found || stop {
			return typ, found
		}
		ctx = ctx.parentQuery()
	}
	return Type{}, false
}

func (b *baseBinder) defaultFuncColumnType(astExpr *tree.UnresolvedName) (Type, bool) {
	if astExpr == nil {
		return Type{}, false
	}
	if b.ctx == nil {
		if typ, ok := b.numericColumnTypeForPersistedExpressionBinder(astExpr); ok {
			return typ, true
		}
	} else {
		ctx := b.ctx
		for ctx != nil {
			if typ, found, stop := b.numericColumnTypeInContext(ctx, astExpr); found || stop {
				return typ, found
			}
			ctx = ctx.parentQuery()
		}
	}
	provider, ok := b.impl.(interface {
		defaultFuncTableDef() *TableDef
	})
	if !ok {
		return Type{}, false
	}
	td := provider.defaultFuncTableDef()
	if td == nil {
		return Type{}, false
	}
	lowerCaseTableNames := int64(1)
	if b.ctx != nil {
		lowerCaseTableNames = b.ctx.lower
	} else if b.builder != nil && b.builder.compCtx != nil {
		lowerCaseTableNames = b.builder.compCtx.GetLowerCaseTableNames()
	}
	if err := validateInsertColumnQualifiers(b.GetContext(), []*tree.UnresolvedName{astExpr},
		td.DbName, td.Name, lowerCaseTableNames); err != nil {
		return Type{}, false
	}
	colName := astExpr.ColName()
	var colDef *plan.ColDef
	if td.Name2ColIndex != nil {
		if idx, ok := td.Name2ColIndex[colName]; ok && int(idx) < len(td.Cols) {
			colDef = td.Cols[idx]
		}
	} else {
		for _, c := range td.Cols {
			if c != nil && strings.EqualFold(c.Name, colName) {
				colDef = c
				break
			}
		}
	}
	if colDef == nil || colDef.Hidden {
		return Type{}, false
	}
	return colDef.Typ, true
}

// numericColumnTypeForPersistedExpressionBinder resolves a column's declared
// type for the display-opt-in persisted-expression binder (CHECK constraints
// and generated columns), which binds without a BindContext but carries the
// table's own column types. The resolution is ENUM/SET-aware only so
// unrelated numeric expressions keep their historical generic discovery, and
// no-opt-in persisted binders (functional indices, raw-era rebind) resolve
// nothing at all — their bindings stay byte-identical to the pre-change
// behavior.
func (b *baseBinder) numericColumnTypeForPersistedExpressionBinder(astExpr *tree.UnresolvedName) (Type, bool) {
	if astExpr.NumParts > 1 {
		return Type{}, false
	}
	persisted, ok := b.impl.(interface {
		persistedExpressionColumnTypes() ([]string, []plan.Type)
	})
	if !ok {
		return Type{}, false
	}
	names, types := persisted.persistedExpressionColumnTypes()
	col := astExpr.ColName()
	for i, c := range names {
		if i < len(types) && c == col && isEnumOrSetPlanType(&types[i]) {
			return types[i], true
		}
	}
	return Type{}, false
}

func (b *baseBinder) numericColumnTypeInContext(
	ctx *BindContext,
	astExpr *tree.UnresolvedName,
) (typ Type, found bool, stop bool) {
	col := astExpr.ColName()
	table := astExpr.TblName()
	if table == "" {
		if binding, ok := ctx.bindingOfColumn(col); ok {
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

	binding, ambiguous := b.builder.resolveTableBinding(ctx, astExpr.DbName(), table)
	if binding == nil {
		return Type{}, false, ambiguous
	}
	typ, found = bindingColumnType(binding, col)
	return typ, found, false
}

// resolveTableBinding preserves the lazy default-database lookup for rewritten
// tables. Qualified namespace matching belongs to BindContext.
func (builder *QueryBuilder) resolveTableBinding(ctx *BindContext, db, table string) (*Binding, bool) {
	binding, ambiguous := ctx.resolveTableBinding(db, table)
	if binding == nil && !ambiguous && db == "" && ctx.remapOption != nil && builder != nil {
		return ctx.resolveTableBinding(builder.compCtx.DefaultDatabase(), table)
	}
	return binding, ambiguous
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
	astExpr, err := b.rowComparison(astExpr, depth)
	if err != nil {
		return nil, err
	}
	var op string
	leftAst := unwrapParenExpr(astExpr.Left)
	rightAst := unwrapParenExpr(astExpr.Right)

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
							expr1, err = b.bindFuncExprImplByAstExpr("=", []tree.Expr{leftexpr.Exprs[0], rightexpr.Exprs[0]}, depth)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = b.bindFuncExprImplByAstExpr("=", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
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
					return nil, moerr.NewInvalidInputf(b.GetContext(), "two tuples have different length(%v,%v)", len(leftexpr.Exprs), len(rightexpr.Exprs))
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
							expr1, err = b.bindFuncExprImplByAstExpr(op, []tree.Expr{leftexpr.Exprs[0], rightexpr.Exprs[0]}, depth)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = b.bindFuncExprImplByAstExpr(op, []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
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
					return nil, moerr.NewInvalidInputf(b.GetContext(), "two tuples have different length(%v,%v)", len(leftexpr.Exprs), len(rightexpr.Exprs))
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
							expr1, err = b.bindFuncExprImplByAstExpr("<", []tree.Expr{leftexpr.Exprs[i+1], rightexpr.Exprs[i+1]}, depth)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = b.bindFuncExprImplByAstExpr("=", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
						expr2, err = b.bindFuncExprImplByAstExpr("<", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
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
					return nil, moerr.NewInvalidInputf(b.GetContext(), "two tuples have different length(%v,%v)", len(leftexpr.Exprs), len(rightexpr.Exprs))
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
							expr1, err = b.bindFuncExprImplByAstExpr("<=", []tree.Expr{leftexpr.Exprs[i+1], rightexpr.Exprs[i+1]}, depth)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = b.bindFuncExprImplByAstExpr("=", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
						expr2, err = b.bindFuncExprImplByAstExpr("<", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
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
					return nil, moerr.NewInvalidInputf(b.GetContext(), "two tuples have different length(%v,%v)", len(leftexpr.Exprs), len(rightexpr.Exprs))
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
							expr1, err = b.bindFuncExprImplByAstExpr(">", []tree.Expr{leftexpr.Exprs[i+1], rightexpr.Exprs[i+1]}, depth)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = b.bindFuncExprImplByAstExpr("=", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
						expr2, err = b.bindFuncExprImplByAstExpr(">", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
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
					return nil, moerr.NewInvalidInputf(b.GetContext(), "two tuples have different length(%v,%v)", len(leftexpr.Exprs), len(rightexpr.Exprs))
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
							expr1, err = b.bindFuncExprImplByAstExpr(">=", []tree.Expr{leftexpr.Exprs[i+1], rightexpr.Exprs[i+1]}, depth)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = b.bindFuncExprImplByAstExpr("=", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
						if err != nil {
							return nil, err
						}
						expr1, err = BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{expr1, expr2})
						if err != nil {
							return nil, err
						}
						expr2, err = b.bindFuncExprImplByAstExpr(">", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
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
					return nil, moerr.NewInvalidInputf(b.GetContext(), "two tuples have different length(%v,%v)", len(leftexpr.Exprs), len(rightexpr.Exprs))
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
							expr1, err = b.bindFuncExprImplByAstExpr("<>", []tree.Expr{leftexpr.Exprs[0], rightexpr.Exprs[0]}, depth)
							if err != nil {
								return nil, err
							}
						}
						expr2, err = b.bindFuncExprImplByAstExpr("<>", []tree.Expr{leftexpr.Exprs[i], rightexpr.Exprs[i]}, depth)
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
					return nil, moerr.NewInvalidInputf(b.GetContext(), "two tuples have different length(%v,%v)", len(leftexpr.Exprs), len(rightexpr.Exprs))
				}
			}
		}

	case tree.LIKE:
		op = "like"

	case tree.NOT_LIKE:
		newExpr := tree.NewComparisonExpr(tree.LIKE, astExpr.Left, astExpr.Right)
		newExpr.Escape = astExpr.Escape
		return b.bindFuncExprImplByAstExpr("not", []tree.Expr{newExpr}, depth)

	case tree.ILIKE:
		op = "ilike"

	case tree.NOT_ILIKE:
		newExpr := tree.NewComparisonExpr(tree.ILIKE, astExpr.Left, astExpr.Right)
		newExpr.Escape = astExpr.Escape
		return b.bindFuncExprImplByAstExpr("not", []tree.Expr{newExpr}, depth)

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

			rightArg, err := b.impl.BindExpr(astExpr.Right, depth, false)
			if err != nil {
				return nil, err
			}

			if subquery := rightArg.GetSub(); subquery != nil {
				// IN-subquery construction publishes the left operand directly as
				// SubqueryRef.Child instead of going through the generic function
				// binder. Enforce the scalar-boundary contract before treating an
				// INTERVAL's internal Expr_List as a multi-column tuple.
				if err = rejectBoundIntervalFunctionArgs(b.GetContext(), "in", []*plan.Expr{leftArg}); err != nil {
					return nil, err
				}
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

			rightArg, err := b.impl.BindExpr(astExpr.Right, depth, false)
			if err != nil {
				return nil, err
			}

			if subquery := rightArg.GetSub(); subquery != nil {
				if err = rejectBoundIntervalFunctionArgs(b.GetContext(), "not_in", []*plan.Expr{leftArg}); err != nil {
					return nil, err
				}
				if list := leftArg.GetList(); list != nil {
					if len(list.List) != int(subquery.RowSize) {
						return nil, moerr.NewInvalidInputf(b.GetContext(), "subquery should return %d columns", len(list.List))
					}
				} else {
					if subquery.RowSize > 1 {
						return nil, moerr.NewInvalidInput(b.GetContext(), "subquery should return 1 column")
					}
				}
				return b.bindQuantifiedComparison(leftArg, rightArg, plan.SubqueryRef_NOT_IN, "<>")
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

	if astExpr.SubOp < tree.ANY {
		if expr, handled, err := b.bindRowScalarSubqueryComparison(leftAst, rightAst, op, depth); handled {
			return expr, err
		}
	}

	if astExpr.SubOp >= tree.ANY {
		expr, err := b.impl.BindExpr(astExpr.Right, depth, false)
		if err != nil {
			return nil, err
		}

		child, err := b.impl.BindExpr(astExpr.Left, depth, false)
		if err != nil {
			return nil, err
		}

		if subquery := expr.GetSub(); subquery != nil {
			if err = rejectBoundIntervalFunctionArgs(b.GetContext(), op, []*plan.Expr{child}); err != nil {
				return nil, err
			}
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

	args := []tree.Expr{astExpr.Left, astExpr.Right}
	if (op == "like" || op == "ilike") && astExpr.Escape != nil {
		args = append(args, astExpr.Escape)
	}
	if b.mysqlSpecialTypeNumericComparison(astExpr.Left, astExpr.Right) {
		return b.bindWithRawMySQLSpecialTypes(func() (*Expr, error) {
			return b.bindFuncExprImplByAstExpr(op, args, depth)
		})
	}
	return b.bindFuncExprImplByAstExpr(op, args, depth)
}

func (b *baseBinder) bindQuantifiedComparison(left, right *Expr, kind plan.SubqueryRef_Type, op string) (*Expr, error) {
	b.builder.quantifiedSubqueries++
	left, err := b.useStoredMySQLSpecialTypesForNumericSubquery(left, right)
	if err != nil {
		return nil, err
	}

	// All four quantifiers over exactly one row reduce to a comparison,
	// including UNKNOWN. Bind before decorrelation so the scalar path owns
	// empty aggregate input and range reaggregation. At most one is not enough.
	sub := right.GetSub()
	_, inner := b.subqueryNodeAndContext(right)
	if sub.Typ == plan.SubqueryRef_SCALAR && sub.RowSize == 1 && inner != nil && inner.isCorrelated &&
		left.GetList() == nil && b.builder.exactlyOneRow(sub.NodeId) && !hasSubquery(left) &&
		canRestoreAggregateResults(inner.aggregates) && !b.builder.planSubtreeContainsVolatile(sub.NodeId, nil) {
		inner.scalarizedQuantifier = true
		// A positive literal LIMIT with no offset cannot discard this row.
		// Remove it before scalar decorrelation tries to partition the input.
		for id := sub.NodeId; ; {
			n := b.builder.qry.Nodes[id]
			n.Limit, n.Offset = nil, nil
			if n.NodeType == plan.Node_AGG {
				break
			}
			id = n.Children[0]
		}
		return b.builder.generateRowComparisonWithSource(op, left, []*Expr{right}, true, inner)
	}

	sub.Typ = kind
	sub.Child = left
	if kind == plan.SubqueryRef_ANY || kind == plan.SubqueryRef_ALL {
		sub.Op = op
	}
	right.Typ = plan.Type{
		Id:          int32(types.T_bool),
		NotNullable: left.Typ.NotNullable && right.Typ.NotNullable,
	}
	return right, nil
}

// bindRowScalarSubqueryComparison preserves a direct row comparison until the
// scalar subquery has been decorrelated. A multi-column scalar subquery is
// represented as TUPLE while binding, but its individual result expressions
// only become available to the outer expression during subquery flattening.
func (b *baseBinder) bindRowScalarSubqueryComparison(
	leftAst, rightAst tree.Expr,
	op string,
	depth int32,
) (*Expr, bool, error) {
	switch op {
	case "=", "<>", "<", "<=", ">", ">=", "<=>":
	default:
		return nil, false, nil
	}

	var rowAst, subqueryAst tree.Expr
	reversed := false
	if _, ok := leftAst.(*tree.Tuple); ok {
		if _, ok = rightAst.(*tree.Subquery); ok {
			rowAst, subqueryAst = leftAst, rightAst
		}
	}
	if rowAst == nil {
		if _, ok := rightAst.(*tree.Tuple); ok {
			if _, ok = leftAst.(*tree.Subquery); ok {
				rowAst, subqueryAst = rightAst, leftAst
				reversed = true
			}
		}
	}
	if rowAst == nil {
		return nil, false, nil
	}

	row, err := b.impl.BindExpr(rowAst, depth, false)
	if err != nil {
		return nil, true, err
	}
	subqueryExpr, err := b.impl.BindExpr(subqueryAst, depth, false)
	if err != nil {
		return nil, true, err
	}
	subquery := subqueryExpr.GetSub()
	if subquery == nil || subquery.Typ != plan.SubqueryRef_SCALAR {
		return nil, true, moerr.NewInvalidInput(b.GetContext(), "row comparison requires a scalar subquery")
	}
	if err = rejectBoundIntervalFunctionArgs(b.GetContext(), op, []*plan.Expr{row}); err != nil {
		return nil, true, err
	}
	items := row.GetList()
	if items == nil {
		return nil, true, moerr.NewInvalidInput(b.GetContext(), "row comparison requires a row constructor")
	}
	if len(items.List) != int(subquery.RowSize) {
		return nil, true, moerr.NewInvalidInputf(
			b.GetContext(), "subquery should return %d columns", len(items.List))
	}
	row, err = b.useStoredMySQLSpecialTypesForNumericSubquery(row, subqueryExpr)
	if err != nil {
		return nil, true, err
	}
	if reversed {
		switch op {
		case "<":
			op = ">"
		case "<=":
			op = ">="
		case ">":
			op = "<"
		case ">=":
			op = "<="
		}
	}

	subquery.Op = op
	subquery.Child = row
	subqueryExpr.Typ = plan.Type{
		Id:          int32(types.T_bool),
		NotNullable: op == "<=>",
	}
	return subqueryExpr, true, nil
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
		typ, ok := b.numericColumnType(value)
		return ok && !isEnumOrSetPlanType(&typ) && makeTypeByPlan2Type(typ).IsNumeric()
	case *tree.UnaryExpr:
		return (value.Op == tree.UNARY_PLUS || value.Op == tree.UNARY_MINUS) &&
			(b.mysqlSpecialTypeNumericContext(value.Expr) || b.mysqlSpecialTypeAst(value.Expr))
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
	switch v := unwrapParenExpr(expr).(type) {
	case *tree.UnresolvedName:
		typ, ok := b.numericColumnType(v)
		return ok && isEnumOrSetPlanType(&typ)
	case *tree.DefaultFunc:
		if v.Col == nil {
			return false
		}
		typ, ok := b.defaultFuncColumnType(v.Col)
		return ok && isEnumOrSetPlanType(&typ)
	}
	return false
}

// wholeNumberStringAsDecimal adds the exact type of a string parameter to its
// scan if the value is a whole number or NULL.
func (b *baseBinder) wholeNumberStringAsDecimal(expr tree.Expr, scan numericAstTypeScan) numericAstTypeScan {
	param, ok := unwrapParenExpr(expr).(*tree.ParamExpr)
	if !ok || !scan.hasStringParam || len(scan.weakDecimals) != 0 {
		return scan
	}
	typ, ok := preparedExactNumericStringType(b.GetContext(), param.Offset-1)
	if ok && typ.Oid.IsInteger() || preparedStringIsNull(b.GetContext(), param.Offset-1) {
		number := types.New(types.T_decimal128, 20, 0)
		scan.weakDecimals = []Type{makePlan2Type(&number)}
	}
	return scan
}

// rejectPreparedEnumDivVariable returns the binding error of DIV for an ENUM and
// a user variable in a prepared statement. The plan keeps the type that the
// variable has at PREPARE, so a later value could be rounded before DIV.
func (b *baseBinder) rejectPreparedEnumDivVariable(name string, args []*Expr) error {
	if name != "div" || len(args) != 2 || b.builder == nil ||
		!b.builder.isPrepareStatement && preparedSourceBindings(b.GetContext()) == nil {
		return nil
	}
	for i, arg := range args {
		if arg == nil || arg.Typ.Id != int32(types.T_enum) && implicitlyCastEnum(arg) == nil {
			continue
		}
		variable := false
		walkLocalCTEExpr(args[1-i], func(e *Expr) { variable = variable || e.GetV() != nil && !e.GetV().System })
		if variable {
			argTypes := []types.Type{makeTypeByPlan2Expr(args[0]), makeTypeByPlan2Expr(args[1])}
			return moerr.NewInvalidArg(b.GetContext(), "operator div", argTypes)
		}
	}
	return nil
}

func isColumnAst(expr tree.Expr) bool {
	_, ok := unwrapParenExpr(expr).(*tree.UnresolvedName)
	return ok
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
	leftMemoIDs := make([][]int32, len(leftTuple.Exprs))

	for _, rightVal := range rightTuple.Exprs {
		rightTupleVal, ok := unwrapParenExpr(rightVal).(*tree.Tuple)
		if !ok {
			return nil, moerr.NewInternalError(b.GetContext(), "IN list must contain tuples")
		}
		if len(leftTuple.Exprs) != len(rightTupleVal.Exprs) {
			return nil, moerr.NewInternalError(b.GetContext(), "tuple length mismatch")
		}

		equalities := make([]*plan.Expr, 0, len(leftTuple.Exprs))
		for i := 0; i < len(leftTuple.Exprs); i++ {
			eqExpr, err := b.bindFuncExprImplByAstExpr("=", []tree.Expr{leftTuple.Exprs[i], rightTupleVal.Exprs[i]}, depth)
			if err != nil {
				return nil, err
			}
			if eqFunc := eqExpr.GetF(); eqFunc != nil && len(eqFunc.Args) == 2 &&
				containsVolatileFunction(eqFunc.Args[0]) && b.ctx != nil {
				if err := b.markTupleVolatileSources(eqFunc.Args[0], &leftMemoIDs[i]); err != nil {
					return nil, err
				}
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

func (b *baseBinder) markTupleVolatileSources(expr *plan.Expr, memoIDs *[]int32) error {
	sources := make([]*plan.Expr, 0, 1)
	collectVolatileFunctionSources(expr, &sources)
	if len(sources) == 0 {
		// Unknown expression forms stay conservative and preserve the prior
		// whole-operand behavior.
		sources = append(sources, expr)
	}
	for len(*memoIDs) < len(sources) {
		memoID, err := b.allocateVolatileExprMemoID()
		if err != nil {
			return err
		}
		*memoIDs = append(*memoIDs, memoID)
	}
	for i, source := range sources {
		source.AuxId = (*memoIDs)[i]
	}
	return nil
}

func collectVolatileFunctionSources(expr *plan.Expr, sources *[]*plan.Expr) {
	if expr == nil {
		return
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Sub:
		*sources = append(*sources, expr)
	case *plan.Expr_F:
		if e.F == nil {
			return
		}
		if e.F.Func != nil {
			overload, ok := function.GetFunctionByIdWithoutError(e.F.Func.Obj)
			if ok && overload.CannotFold() {
				*sources = append(*sources, expr)
			}
		}
		for _, arg := range e.F.Args {
			collectVolatileFunctionSources(arg, sources)
		}
	case *plan.Expr_List:
		if e.List != nil {
			for _, item := range e.List.List {
				collectVolatileFunctionSources(item, sources)
			}
		}
	}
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
	// Prepared parameters use the canonical JSON function name to preserve
	// their SQL types. Keep the original spelling on the AST for formatting.
	switch funcName {
	case "json_member_of":
		funcName = function.JsonMemberOfFunctionName
	case "json_group_array":
		funcName = "json_arrayagg"
	case "json_group_object":
		funcName = "json_objectagg"
	}
	astExpr, err := b.spreadArgs(astExpr, funcName, depth)
	if err != nil {
		return nil, err
	}
	if len(astExpr.OrderBy) != 0 && !astExpr.WithinGroup && !strings.EqualFold(funcName, NameGroupConcat) {
		// Only GROUP_CONCAT and user-defined aggregates take an ORDER BY of
		// their own.
		if isUda, err := b.isUdaCall(funcName); err != nil {
			return nil, err
		} else if !isUda {
			return nil, moerr.NewSyntaxErrorf(b.GetContext(), "%s takes no ORDER BY", funcName)
		}
	}
	if astExpr.WindowSpec != nil && !function.GetFunctionIsWinFunByName(funcName) {
		// Only window functions and user-defined aggregates take an OVER.
		if isUda, err := b.isUdaCall(funcName); err != nil {
			return nil, err
		} else if !isUda {
			return nil, moerr.NewSyntaxErrorf(b.GetContext(), "%s is not a window function", funcName)
		}
	}
	if function.IsScriptUdfBuiltin(funcName) {
		// These run whatever body they are given. Only bindScriptUdf, after
		// resolving the catalog revision and recording it as a plan
		// dependency, may call them.
		return nil, moerr.NewNotSupportedf(b.GetContext(), "function or operator '%s'", funcName)
	}
	if strings.EqualFold(funcName, "values") {
		// VALUES in a nested ODKU subquery still names the incoming row of
		// that assignment owner. Count query blocks, skipping binderless
		// namespace contexts just as correlated column lookup does.
		var levels int32
		for ctx := b.ctx; ctx != nil; ctx = ctx.parent {
			if owner, ok := ctx.binder.(*OndupUpdateBinder); ok {
				return owner.BindExpr(astExpr, levels, isRoot)
			}
			if ctx.binder != nil {
				levels++
			}
		}
	}
	if strings.EqualFold(funcName, "grouping") {
		return b.bindGroupingFuncExpr(astExpr)
	}
	if astExpr.IsGeneric && mysqlparser.IsSQLModeSensitiveFunctionName(funcName) {
		return b.bindGenericFunctionExpr(funcName, astExpr.Exprs, depth)
	}
	if funcName == function.JsonMemberOfFunctionName && len(astExpr.Exprs) == 2 {
		// MEMBER OF chooses stored vs display values for ENUM/SET operands
		// before binding the arguments. Leave invalid arities to the function checker.
		cmp := tree.NewComparisonExpr(tree.MEMBER_OF, astExpr.Exprs[0], astExpr.Exprs[1])
		return b.bindComparisonExpr(cmp, depth, isRoot)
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
	// Resolve ambiguous scalar numeric overloads while the statement is being
	// prepared. The parameter itself remains a ParamRef under the selected
	// numeric cast. ABS and SIGN record this fallback so execution can rebind
	// integer protocol values exactly, SLEEP keeps the stable DOUBLE domain for
	// the cached plan, and CHAR keeps a numeric context for prepared parameters
	// without changing the ordinary string-prefix semantics of direct CHAR
	// calls.
	if b.builder != nil && (b.builder.isPrepareStatement || preparedSourceBindings(b.GetContext()) != nil) {
		if (b.numericParamType == nil || b.ctx == nil || len(b.ctx.numericProjectionTypes) == 0) &&
			isPreparedNumericPrecisionFunction(funcName, len(astExpr.Exprs)) &&
			!isDirectExplicitNumericCast(astExpr.Exprs[0]) {
			hasValueParam, err := b.hasPreparedNumericParamExprs(astExpr.Exprs[:1], depth)
			if err != nil {
				return nil, err
			}
			if hasValueParam {
				return b.bindPreparedNumericPrecisionFuncExpr(funcName, astExpr.Exprs, depth, nil, -1)
			}
			if _, column := unwrapParenExpr(astExpr.Exprs[0]).(*tree.UnresolvedName); column {
				value, bindErr := b.impl.BindExpr(astExpr.Exprs[0], depth, false)
				if bindErr != nil {
					return nil, bindErr
				}
				if pos, ok := b.preparedProjectedParamPosition(value); ok {
					return b.bindPreparedNumericPrecisionFuncExpr(funcName, astExpr.Exprs, depth, value, pos)
				}
			}
		}
	}
	if b.builder != nil && b.builder.isPrepareStatement {
		// GET_LOCK distinguishes DECIMAL timeout conversion from DOUBLE. A bare
		// marker has no source type at PREPARE time, so use the established
		// deferred numeric fallback and restore the runtime parameter's exact
		// overload at EXECUTE. Explicit CASTs stay on the normal binder path.
		if strings.EqualFold(funcName, "get_lock") && len(astExpr.Exprs) == 2 {
			if _, directParam := unwrapParenExpr(astExpr.Exprs[1]).(*tree.ParamExpr); directParam {
				return b.bindPreparedGetLockFuncExpr(astExpr.Exprs, depth)
			}
		}
		if target, ok := preparedNumericFunctionTarget(funcName, len(astExpr.Exprs)); ok && target != nil &&
			(strings.EqualFold(funcName, "abs") || strings.EqualFold(funcName, "sign") ||
				strings.EqualFold(funcName, "sleep") || strings.EqualFold(funcName, "char")) {
			hasPreparedParam, err := b.hasPreparedNumericParamExprs(astExpr.Exprs, depth)
			if err != nil {
				return nil, err
			}
			if !hasPreparedParam {
				return b.bindFuncExprImplByAstExpr(funcName, astExpr.Exprs, depth)
			}
			return b.bindPreparedNumericFuncExpr(funcName, astExpr.Exprs, depth, false)
		}
	}

	if isUda, err := b.isUdaCall(funcName); err != nil {
		return nil, err
	} else if isUda {
		// The grammar has no DISTINCT for a name that is not a builtin
		// aggregate.
		if astExpr.WindowSpec != nil {
			return b.impl.BindWinFunc(funcName, astExpr, depth, isRoot)
		}
		return b.impl.BindAggFunc(funcName, astExpr, depth, isRoot)
	}

	if function.GetFunctionIsAggregateByName(funcName) && astExpr.WindowSpec == nil {

		expr, err := b.impl.BindAggFunc(funcName, astExpr, depth, isRoot)
		if err != nil {
			return expr, err
		}
		if b.ctx.timeTag > 0 {
			return b.impl.BindTimeWindowFunc(funcName, astExpr, depth, isRoot)
		}
		return expr, err
	} else if function.GetFunctionIsWinFunByName(funcName) {
		return b.impl.BindWinFunc(funcName, astExpr, depth, isRoot)
	}
	expr, err := b.bindFuncExprImplByAstExpr(funcName, astExpr.Exprs, depth)
	if err == nil && strings.EqualFold(funcName, "json_merge") {
		appendJSONMergeWarning(b.GetContext(), astExpr)
	}
	return expr, err
}

func isPreparedNumericPrecisionFunction(name string, argCount int) bool {
	return (strings.EqualFold(name, "round") || strings.EqualFold(name, "truncate")) &&
		(argCount == 1 || argCount == 2)
}

// bindPreparedNumericPrecisionFuncExpr keeps the value argument's overload
// open until EXECUTE. ROUND and TRUNCATE also have an integer precision
// argument, so only the value is bound in the deferred numeric domain.
func (b *baseBinder) bindPreparedNumericPrecisionFuncExpr(
	name string,
	astArgs []tree.Expr,
	depth int32,
	projectedValue *Expr,
	projectedPosition int32,
) (*plan.Expr, error) {
	if b.builder == nil || (!b.builder.isPrepareStatement && preparedSourceBindings(b.GetContext()) == nil) ||
		!isPreparedNumericPrecisionFunction(name, len(astArgs)) {
		return b.bindFuncExprImplByAstExpr(name, astArgs, depth)
	}

	// A surrounding result cast must not round the source before this function
	// applies its own precision. Bind in the value consumer's domain, including
	// scalar subqueries, while preserving explicit casts within the argument.
	parentParamType, parentSubqueryTarget := b.numericParamType, b.numericSubqueryTarget
	parentFunctionTarget := b.numericFunctionTarget
	b.numericParamType, b.numericSubqueryTarget = nil, nil
	b.numericFunctionTarget = false
	defer func() {
		b.numericParamType, b.numericSubqueryTarget = parentParamType, parentSubqueryTarget
		b.numericFunctionTarget = parentFunctionTarget
	}()

	doubleType := types.T_float64.ToType()
	target := makePlan2Type(&doubleType)
	hasExplicitFloatCast := containsExplicitFloatCast(astArgs[0])
	var value *Expr
	var err error
	if projectedValue != nil {
		value = projectedValue
		if !b.builder.isPrepareStatement {
			binding, bindingErr := preparedSourceBindingAt(b.GetContext(), int(projectedPosition+1))
			if bindingErr != nil {
				return nil, bindingErr
			}
			runtimeType, known := binding.NumericType, binding.NumericType.IsNumeric()
			if !known && binding.Type.IsNumeric() {
				runtimeType, known = binding.Type, true
			}
			if !known && binding.Type.Oid.IsMySQLString() {
				runtimeType, known = preparedExactNumericStringType(b.GetContext(), int(projectedPosition))
			}
			if !known && binding.Type.Oid.IsMySQLString() {
				return b.bindFuncExprImplByAstExpr(name, astArgs, depth)
			}
			if known {
				target = makePlan2Type(&runtimeType)
			}
		}
		if makeTypeByPlan2Expr(value) != makeTypeByPlan2Type(target) {
			value, err = appendCastBeforeExpr(b.GetContext(), value, target)
		}
	} else if !b.builder.isPrepareStatement && preparedSourceBindings(b.GetContext()) != nil {
		if param, direct := unwrapParenExpr(astArgs[0]).(*tree.ParamExpr); direct {
			binding, bindingErr := preparedSourceBindingAt(b.GetContext(), param.Offset)
			if bindingErr != nil {
				return nil, bindingErr
			}
			runtimeType, hasRuntimeType := binding.NumericType, binding.NumericType.IsNumeric()
			if !hasRuntimeType && binding.Type.IsNumeric() {
				runtimeType, hasRuntimeType = binding.Type, true
			}
			if !hasRuntimeType && binding.Type.Oid.IsMySQLString() {
				runtimeType, hasRuntimeType = preparedExactNumericStringType(
					b.GetContext(), int(param.Offset-1))
			}
			if !hasRuntimeType {
				// Keep invalid or nonnumeric text on ROUND/TRUNCATE's ordinary
				// overload path. Its existing integer conversion reports the
				// established error instead of silently turning the input into 0.
				return b.bindFuncExprImplByAstExpr(name, astArgs, depth)
			}
			target = makePlan2Type(&runtimeType)
			value, err = b.impl.BindExpr(astArgs[0], depth, false)
			if err == nil && makeTypeByPlan2Expr(value) != runtimeType {
				value, err = appendCastBeforeExpr(b.GetContext(), value, target)
			}
		} else {
			exactScalar := false
			if subquery, scalar := unwrapParenExpr(astArgs[0]).(*tree.Subquery); scalar {
				scan, scanErr := b.numericScalarSubqueryAstTypes(subquery, depth)
				if scanErr != nil {
					return nil, scanErr
				}
				if scan.hasStringParam && len(scan.weakDecimals) == 1 && len(scan.strong) == 0 {
					target = scan.weakDecimals[0]
					exactScalar = true
				}
			}
			if exactScalar {
				previousParam, previousSubquery := b.numericParamType, b.numericSubqueryTarget
				b.numericParamType, b.numericSubqueryTarget = &target, &target
				value, err = b.impl.BindExpr(astArgs[0], depth, false)
				b.numericParamType, b.numericSubqueryTarget = previousParam, previousSubquery
			} else {
				value, err = b.bindNumericExprWithContext(astArgs[0], depth, &target)
			}
		}
	} else {
		value, err = b.bindNumericExprWithContext(astArgs[0], depth, &target)
	}
	if err != nil {
		return nil, err
	}
	if !hasExplicitFloatCast && !makeTypeByPlan2Expr(value).IsNumeric() {
		// Execution-time source bindings intentionally keep a bare marker's
		// transport type. ROUND/TRUNCATE still need a numeric provisional
		// overload so a text marker cannot select the earlier integer overload.
		value, err = appendCastBeforeExpr(b.GetContext(), value, target)
		if err != nil {
			return nil, err
		}
	}
	if b.builder.isPrepareStatement && !hasExplicitFloatCast {
		b.markPreparedNumericFallback(value)
	}

	args := []*Expr{value}
	if len(astArgs) == 2 {
		var precision *Expr
		if intTarget, integerContext := function.IntegerArgumentTarget(name, 1); integerContext {
			precision, err = b.bindIntegerArgumentAst(astArgs[1], depth, intTarget)
		} else {
			precision, err = b.impl.BindExpr(astArgs[1], depth, false)
		}
		if err != nil {
			return nil, err
		}
		args = append(args, precision)
	}
	return bindBoundFuncExprAndConstFoldWithObserver(
		b.GetContext(), b.builder.compCtx.GetProcess(), name, args,
		b.observeExpressionProtocol,
	)
}

// bindGenericFunctionExpr keeps a whitespace-separated sensitive function
// name on the stored-function/UDF path. With IGNORE_SPACE disabled, MySQL does
// not recognize that spelling as a native built-in call.
func (b *baseBinder) bindGenericFunctionExpr(name string, astArgs []tree.Expr, depth int32) (*plan.Expr, error) {
	zeroScalarArgs := b.builder.beginZeroScalarArguments()
	args := make([]*Expr, len(astArgs))
	for i, arg := range astArgs {
		expr, err := b.impl.BindExpr(arg, depth, false)
		if err != nil {
			return nil, err
		}
		args[i] = expr
	}

	if b.builder == nil {
		return nil, moerr.NewInvalidInputf(
			b.GetContext(),
			"function '%s' is not allowed in this expression",
			name,
		)
	}
	udf, err := b.resolveIndexViewUdf(name, args)
	if err != nil {
		return nil, err
	}
	return bindFuncExprImplUdf(b, name, udf, astArgs, args, depth, zeroScalarArgs)
}

// bindGroupingFuncExpr binds GROUPING arguments directly to their registered
// GROUP BY columns. A GROUPING argument must identify one complete GROUP BY
// item; recursively binding a miss would incorrectly accept derived
// expressions such as GROUPING(a+b) for GROUP BY a, b.
func (b *baseBinder) bindGroupingFuncExpr(astExpr *tree.FuncExpr) (*plan.Expr, error) {
	if b.ctx == nil || !b.ctx.groupingFuncAllowed {
		return nil, moerr.NewInvalidGroupFuncUse(b.GetContext())
	}

	args := make([]*plan.Expr, len(astExpr.Exprs))
	for i, rawArg := range astExpr.Exprs {
		qualifiedArg, err := b.ctx.qualifyColumnNames(cloneTreeExpr(rawArg), NoAlias)
		if err != nil {
			return nil, err
		}
		colPos, ok := lookupGroupByAst(b.ctx, qualifiedArg, windowExprAstKey(qualifiedArg))
		if !ok {
			return nil, moerr.NewSyntaxErrorf(b.GetContext(),
				"Argument #%d of GROUPING function is not in GROUP BY", i+1)
		}
		if colPos < 0 || int(colPos) >= len(b.ctx.groups) {
			return nil, moerr.NewInternalErrorf(b.GetContext(),
				"GROUPING argument position out of range: %d", colPos)
		}
		args[i] = GetColExpr(b.ctx.groups[colPos].Typ, b.ctx.groupTag, colPos)
	}

	return BindFuncExprImplByPlanExpr(b.GetContext(), "grouping", args)
}

// hasPreparedNumericParamExprs uses the same numeric AST scan that drives
// assignment/operator context inference.  Keeping parameter discovery in that
// scanner is important: it understands scalar subqueries, selective CASE/IF
// result arguments, aliases/CTEs, and the other numeric expression forms that
// may be introduced by the parser.  A second hand-maintained AST allowlist can
// silently route an omitted form back to the broken integer overload.
func (b *baseBinder) hasPreparedNumericParamExprs(exprs []tree.Expr, depth int32) (bool, error) {
	for _, expr := range exprs {
		scan, err := b.numericAstTypesInternalWithHint(
			expr, depth, b.numericAstColumnResolver(), nil,
		)
		if err != nil {
			return false, err
		}
		if scan.hasParamRef {
			return true, nil
		}
	}
	return false, nil
}

// HAVING and SELECT bind before their aggregate/window nodes are appended.
// Resolve those output tags from the current binding context during that phase.
func (b *baseBinder) pendingColumnSource(col *plan.ColRef) *Expr {
	if b.ctx == nil || col == nil || col.ColPos < 0 {
		return nil
	}
	var outputs []*Expr
	switch col.RelPos {
	case b.ctx.groupTag:
		outputs = b.ctx.groups
	case b.ctx.aggregateTag:
		outputs = b.ctx.aggregates
	case b.ctx.windowTag:
		outputs = b.ctx.windows
	}
	if int(col.ColPos) >= len(outputs) {
		return nil
	}
	source := outputs[col.ColPos]
	if window := source.GetW(); window != nil {
		return window.WindowFunc
	}
	return source
}

// A derived column can hide its marker behind a ColRef before the enclosing
// function is bound. Follow only that column's projection, not unrelated
// predicates or siblings, when deciding which numeric peers are provisional.
func (b *baseBinder) preparedExprContainsProjectedParam(expr *Expr) bool {
	if preparedExprContainsParam(expr) {
		return true
	}
	if expr == nil || b.builder == nil || b.builder.qry == nil {
		return false
	}
	var visited map[[3]int32]struct{}
	var contains func(*Expr) bool
	var output func(int32, int32, int32) bool
	output = func(nodeID, tag, pos int32) bool {
		if nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) || pos < 0 {
			return false
		}
		if visited == nil {
			visited = make(map[[3]int32]struct{})
		}
		key := [3]int32{nodeID, tag, pos}
		if _, seen := visited[key]; seen {
			return false
		}
		visited[key] = struct{}{}
		node := b.builder.qry.Nodes[nodeID]
		if node == nil {
			return false
		}
		switch node.NodeType {
		case plan.Node_AGG:
			if len(node.BindingTags) > 0 && tag == node.BindingTags[0] && int(pos) < len(node.GroupBy) {
				return contains(node.GroupBy[pos])
			}
			if len(node.BindingTags) > 1 && tag == node.BindingTags[1] && int(pos) < len(node.AggList) {
				return contains(node.AggList[pos])
			}
		case plan.Node_WINDOW:
			if node.WindowIdx == pos && len(node.WinSpecList) > 0 {
				return contains(node.WinSpecList[0].GetW().GetWindowFunc())
			}
			// All windows in a query block share a tag; its map entry is the last window.
			if len(node.Children) == 1 {
				return output(node.Children[0], tag, pos)
			}
		case plan.Node_PARTITION:
			if len(node.Children) == 1 {
				return output(node.Children[0], tag, pos)
			}
		}
		if isPreparedSetOperationNode(node.NodeType) {
			for _, childID := range node.Children {
				if childID >= 0 && int(childID) < len(b.builder.qry.Nodes) {
					child := b.builder.qry.Nodes[childID]
					if child != nil && int(pos) < len(child.ProjectList) && contains(child.ProjectList[pos]) {
						return true
					}
				}
			}
			return false
		}
		return int(pos) < len(node.ProjectList) && contains(node.ProjectList[pos])
	}
	contains = func(source *Expr) bool {
		if source == nil {
			return false
		}
		if sub := source.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR {
			// Only the selected scalar output can own this value. Predicates and
			// other internal columns are dependencies of the subquery's rows, not
			// of its result domain.
			return output(sub.NodeId, -1, 0)
		}
		if preparedExprContainsParam(source) {
			return true
		}
		found := false
		_ = plan.VisitExprTree(source, func(nested *Expr) error {
			if sub := nested.GetSub(); !found && sub != nil && sub.Typ == plan.SubqueryRef_SCALAR {
				found = output(sub.NodeId, -1, 0)
			}
			if col := nested.GetCol(); !found && col != nil {
				if nodeID, ok := b.builder.tag2NodeID[col.RelPos]; ok {
					found = output(nodeID, col.RelPos, col.ColPos)
				} else if pending := b.pendingColumnSource(col); pending != nil {
					found = contains(pending)
				}
			}
			return nil
		})
		return found
	}
	return contains(expr)
}

// preparedProjectedParamPosition follows a transparent derived-column projection
// back to its marker. Set operations and computed outputs establish their own
// domains, so use the plan's existing transparency check.
func (b *baseBinder) preparedProjectedParamPosition(expr *Expr) (int32, bool) {
	if b.builder == nil || b.builder.qry == nil {
		return 0, false
	}
	col := expr.GetCol()
	if col == nil {
		return 0, false
	}
	nodeID, ok := b.builder.tag2NodeID[col.RelPos]
	if !ok {
		return 0, false
	}
	return preparedProjectedOutputParamPosition(
		b.builder.qry, nodeID, col.ColPos, make(map[preparedSetOperationNullKey]bool), false)
}

func isPreparedNumericAggregate(name string, argCount int) bool {
	return argCount == 1 && (strings.EqualFold(name, "sum") || strings.EqualFold(name, "avg"))
}

func preparedNumericFunctionTarget(name string, argCount int) (*Type, bool) {
	// ABS, SIGN, and SLEEP have numeric overloads. A bare
	// prepared parameter has TEXT transport type at PREPARE time, so letting
	// generic overload resolver choose an integer cast makes valid executions
	// such as ABS(-1.5), SIGN(-0.1), and SLEEP(0.01) fail before the function
	// can see the value. Use DOUBLE as the deferred prepare-time domain. ABS and
	// SIGN mark that fallback so execution can restore an exact integer/decimal
	// overload when the protocol reports the runtime category; explicit user
	// DOUBLE casts remain ordinary DOUBLE expressions.
	if argCount == 1 && (strings.EqualFold(name, "abs") || strings.EqualFold(name, "sign") ||
		strings.EqualFold(name, "sleep")) {
		typ := types.T_float64.ToType()
		target := makePlan2Type(&typ)
		return &target, true
	}
	// CHAR has integer and string overload behavior rather than a single
	// ordinary numeric overload. A prepared marker has no value domain at
	// PREPARE time, so bind marker-bearing arguments in an integer context and
	// let execution-time specialization restore the SQL value's actual numeric
	// source (DECIMAL, approximate string-prefix, BOOL, or an integer). Direct
	// string arguments do not enter this path and retain CHAR's prefix parsing.
	if argCount > 0 && strings.EqualFold(name, "char") {
		typ := types.T_int64.ToType()
		target := makePlan2Type(&typ)
		return &target, true
	}
	if isPreparedNumericAggregate(name, argCount) {
		return nil, true
	}
	if argCount == 1 && strings.EqualFold(name, "ntile") {
		typ := types.T_int64.ToType()
		target := makePlan2Type(&typ)
		return &target, true
	}
	return nil, false
}

func (b *baseBinder) markPreparedNumericFallback(expr *plan.Expr) {
	if expr == nil {
		return
	}
	metadata := ensurePreparedNumericMetadata(expr)
	metadata.Fallback = true
	// Keep an explicitly invalid position until a marker is found.  Protobuf's
	// int32 zero value is a valid marker position, so leaving the field at zero
	// would make a malformed/legacy fallback look as though it belonged to the
	// first parameter.
	metadata.ParamPos = -1
	pos, ok := firstPlanParamPosition(expr)
	if !ok {
		pos, ok = b.firstPreparedParamPosition(expr, make(map[int32]struct{}))
	}
	if ok && pos >= 0 {
		metadata.ParamPos = pos
		// Scalar subqueries are flattened into a projected column before the
		// execute-time replacement rule runs.  Keep the same provenance on the
		// inner projection so rebinding can restore the complete expression
		// (for example ROUND(?) or ? + 0) instead of replacing the projected
		// column with the raw parameter and silently dropping the subquery.
		_, _, _ = b.markPreparedNumericSubquerySources(expr, pos, make(map[int32]struct{}))
	}
}

func firstPlanParamPosition(expr *plan.Expr) (int32, bool) {
	if expr == nil {
		return 0, false
	}
	if param := expr.GetP(); param != nil {
		return param.Pos, true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if pos, ok := firstPlanParamPosition(arg); ok {
				return pos, true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if pos, ok := firstPlanParamPosition(item); ok {
				return pos, true
			}
		}
	}
	if sub := expr.GetSub(); sub != nil {
		return firstPlanParamPosition(sub.Child)
	}
	return 0, false
}

// firstPreparedParamPosition extends firstPlanParamPosition to the query
// nodes referenced by scalar subqueries.  Expr_Sub.Child contains the left
// operand for quantified subqueries, but a scalar subquery's actual parameter
// normally lives in its PROJECT node, so it is not visible from the expression
// wrapper after binding.
func (b *baseBinder) firstPreparedParamPosition(expr *plan.Expr, visited map[int32]struct{}) (int32, bool) {
	if expr == nil {
		return 0, false
	}
	if pos, ok := firstPlanParamPosition(expr); ok {
		return pos, true
	}
	if sub := expr.GetSub(); sub != nil && b.builder != nil && b.builder.qry != nil &&
		sub.Typ == plan.SubqueryRef_SCALAR && sub.NodeId >= 0 && int(sub.NodeId) < len(b.builder.qry.Nodes) {
		if _, ok := visited[sub.NodeId]; ok {
			return 0, false
		}
		visited[sub.NodeId] = struct{}{}
		node := b.builder.qry.Nodes[sub.NodeId]
		if node != nil {
			for _, projection := range node.ProjectList {
				if pos, ok := b.firstPreparedParamPosition(projection, visited); ok {
					return pos, true
				}
			}
		}
	}
	return 0, false
}

func (b *baseBinder) markPreparedNumericSubquerySources(
	expr *plan.Expr,
	pos int32,
	visited map[int32]struct{},
) (int32, int32, bool) {
	if expr == nil {
		return 0, 0, false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if nodeID, colPos, ok := b.markPreparedNumericSubquerySources(arg, pos, visited); ok {
				metadata := ensurePreparedNumericMetadata(expr)
				metadata.FallbackSource = true
				metadata.FallbackSourceNodeId = nodeID
				metadata.FallbackSourceColPos = colPos
				return nodeID, colPos, true
			}
		}
	case *plan.Expr_List:
		for _, item := range exprImpl.List.List {
			if nodeID, colPos, ok := b.markPreparedNumericSubquerySources(item, pos, visited); ok {
				metadata := ensurePreparedNumericMetadata(expr)
				metadata.FallbackSource = true
				metadata.FallbackSourceNodeId = nodeID
				metadata.FallbackSourceColPos = colPos
				return nodeID, colPos, true
			}
		}
	case *plan.Expr_Sub:
		if exprImpl.Sub == nil || exprImpl.Sub.Typ != plan.SubqueryRef_SCALAR ||
			b.builder == nil || b.builder.qry == nil || exprImpl.Sub.NodeId < 0 ||
			int(exprImpl.Sub.NodeId) >= len(b.builder.qry.Nodes) {
			if exprImpl.Sub != nil {
				return b.markPreparedNumericSubquerySources(exprImpl.Sub.Child, pos, visited)
			}
			return 0, 0, false
		}
		if _, ok := visited[exprImpl.Sub.NodeId]; ok {
			return 0, 0, false
		}
		visited[exprImpl.Sub.NodeId] = struct{}{}
		node := b.builder.qry.Nodes[exprImpl.Sub.NodeId]
		if node == nil {
			return 0, 0, false
		}
		for colPos, projection := range node.ProjectList {
			if projection == nil || !planExprContainsParamPosition(projection, pos) {
				continue
			}
			projectionMetadata := ensurePreparedNumericMetadata(projection)
			projectionMetadata.Fallback = true
			projectionMetadata.ParamPos = pos
			projectionMetadata.FallbackSource = true
			projectionMetadata.FallbackSourceNodeId = exprImpl.Sub.NodeId
			projectionMetadata.FallbackSourceColPos = int32(colPos)
			exprMetadata := ensurePreparedNumericMetadata(expr)
			exprMetadata.FallbackSource = true
			exprMetadata.FallbackSourceNodeId = exprImpl.Sub.NodeId
			exprMetadata.FallbackSourceColPos = int32(colPos)
			b.markPreparedNumericSubquerySources(projection, pos, visited)
			return exprImpl.Sub.NodeId, int32(colPos), true
		}
	}
	return 0, 0, false
}

func planExprContainsParamPosition(expr *plan.Expr, pos int32) bool {
	if expr == nil {
		return false
	}
	found := false
	_ = plan.VisitExprTree(expr, func(candidate *plan.Expr) error {
		if param := candidate.GetP(); param != nil && param.Pos == pos {
			found = true
		}
		return nil
	})
	return found
}

func containsExplicitFloatCast(expr tree.Expr) bool {
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *tree.CastExpr:
		if typ, ok := e.Type.(*tree.T); ok {
			switch defines.MysqlType(typ.InternalType.Oid) {
			case defines.MYSQL_TYPE_FLOAT, defines.MYSQL_TYPE_DOUBLE:
				return true
			}
		}
		return containsExplicitFloatCast(e.Expr)
	case *tree.BitCastExpr:
		return containsExplicitFloatCast(e.Expr)
	case *tree.BinaryExpr:
		return containsExplicitFloatCast(e.Left) || containsExplicitFloatCast(e.Right)
	case *tree.UnaryExpr:
		return containsExplicitFloatCast(e.Expr)
	case *tree.ParenExpr:
		return containsExplicitFloatCast(e.Expr)
	case *tree.FuncExpr:
		return containsExplicitFloatCasts(e.Exprs)
	case *tree.CaseExpr:
		if containsExplicitFloatCast(e.Expr) {
			return true
		}
		for _, when := range e.Whens {
			if when != nil && (containsExplicitFloatCast(when.Cond) || containsExplicitFloatCast(when.Val)) {
				return true
			}
		}
		return containsExplicitFloatCast(e.Else)
	case *tree.Tuple:
		return containsExplicitFloatCasts(e.Exprs)
	case *tree.Subquery:
		return containsExplicitFloatCastInSelect(e.Select)
	default:
		return false
	}
}

func isDirectExplicitNumericCast(expr tree.Expr) bool {
	for {
		paren, ok := expr.(*tree.ParenExpr)
		if !ok {
			break
		}
		expr = paren.Expr
	}
	cast, ok := expr.(*tree.CastExpr)
	if !ok {
		return false
	}
	typ, ok := cast.Type.(*tree.T)
	return ok && isNumericCastType(defines.MysqlType(typ.InternalType.Oid))
}

func isNumericCastType(typ defines.MysqlType) bool {
	switch typ {
	case defines.MYSQL_TYPE_BOOL, defines.MYSQL_TYPE_TINY, defines.MYSQL_TYPE_SHORT,
		defines.MYSQL_TYPE_LONG, defines.MYSQL_TYPE_INT24, defines.MYSQL_TYPE_LONGLONG,
		defines.MYSQL_TYPE_FLOAT, defines.MYSQL_TYPE_DOUBLE, defines.MYSQL_TYPE_DECIMAL,
		defines.MYSQL_TYPE_NEWDECIMAL, defines.MYSQL_TYPE_YEAR, defines.MYSQL_TYPE_BIT:
		return true
	default:
		return false
	}
}

func containsExplicitFloatCasts(exprs []tree.Expr) bool {
	for _, expr := range exprs {
		if containsExplicitFloatCast(expr) {
			return true
		}
	}
	return false
}

func containsExplicitFloatCastInSelect(stmt tree.SelectStatement) bool {
	switch stmt := stmt.(type) {
	case *tree.Select:
		return containsExplicitFloatCastInSelect(stmt.Select)
	case *tree.ParenSelect:
		return containsExplicitFloatCastInSelect(stmt.Select)
	case *tree.UnionClause:
		return containsExplicitFloatCastInSelect(stmt.Left) || containsExplicitFloatCastInSelect(stmt.Right)
	case *tree.SelectClause:
		for _, item := range stmt.Exprs {
			if containsExplicitFloatCast(item.Expr) {
				return true
			}
		}
	}
	return false
}

// bindPreparedNumericFuncExpr gives prepared numeric function arguments the
// same static context as prepared arithmetic. SUM/AVG use the inferred numeric
// domain and NTILE requires an integer domain. Parameter-owned integer roles
// instead preserve their source domain through the shared binding path.
// ParamRef remains TEXT for transport.
// Non-parameter expressions stay on their original binding path, so ordinary
// string inputs continue to use their function-specific string semantics.
func (b *baseBinder) bindPreparedNumericFuncExpr(
	name string,
	astArgs []tree.Expr,
	depth int32,
	distinct bool,
) (*plan.Expr, error) {
	// COUNT has no prepared numeric target, but its rewrite needs the modifier.
	if name == "count" && distinct {
		return b.bindFuncExprImplByAstExprInner(name, astArgs, depth, distinct)
	}
	// MRANK's width is the only multi-argument NTILE-role contract: the
	// integer context applies to the WIDTH marker (arg index 1), never to the
	// value argument, so route around the single-argument generic body below.
	if strings.EqualFold(name, "mrank") {
		return b.bindPreparedMrankWidthExpr(astArgs, depth)
	}
	target, ok := preparedNumericFunctionTarget(name, len(astArgs))
	if b.builder == nil || !b.builder.isPrepareStatement || !ok {
		return b.bindFuncExprImplByAstExpr(name, astArgs, depth)
	}
	if function.IntegerArgumentSourceDependent(name, 0) {
		return b.bindFuncExprImplByAstExpr(name, astArgs, depth)
	}
	if isPreparedNumericAggregate(name, len(astArgs)) {
		hasParam, err := b.hasPreparedNumericParamExprs(astArgs, depth)
		if err != nil {
			return nil, err
		}
		if !hasParam {
			return b.bindFuncExprImplByAstExpr(name, astArgs, depth)
		}
	}

	// Binding can normalize the parsed CAST node in place. Snapshot the user's
	// explicit numeric boundary before that mutation so ABS/SIGN keep an
	// explicitly selected overload.
	hasExplicitFloatCast := containsExplicitFloatCast(astArgs[0])
	hasExplicitNumericCast := isDirectExplicitNumericCast(astArgs[0])
	arg, err := b.bindNumericExprWithContext(astArgs[0], depth, target)
	if err != nil {
		return nil, err
	}
	if isPreparedNumericAggregate(name, len(astArgs)) {
		rewritten, err := b.useStoredMySQLSpecialTypesForNumericContractWithProvenance(
			b.GetContext(), name, []*plan.Expr{arg})
		if err != nil {
			return nil, err
		}
		arg = rewritten[0]
	}
	if (strings.EqualFold(name, "abs") && !hasExplicitFloatCast) ||
		(strings.EqualFold(name, "sign") && !hasExplicitNumericCast) {
		b.markPreparedNumericFallback(arg)
	}
	args, err := b.coerceBoolNumericAggregateArg(name, []*plan.Expr{arg})
	if err != nil {
		return nil, err
	}
	args, err = b.coerceJSONNumericAggregateArg(name, args)
	if err != nil {
		return nil, err
	}
	return bindBoundFuncExprAndConstFoldWithObserver(
		b.GetContext(), b.builder.compCtx.GetProcess(), name, args,
		b.observeExpressionProtocol,
	)
}

// bindPreparedMrankWidthExpr gives MRANK's WIDTH argument the same deferred
// marker typing NTILE's bucket count uses (issue #29947 design §3.1: N is
// "any integer-typed expression ... as with NTILE's bucket count"). A bare
// prepared marker publishes TEXT transport, which fails the catalog's
// integer-domain check at PREPARE time, so bind the marker under the int64
// context - the plan publishes cast(ParamRef -> int64) exactly as a prepared
// ntile does, and the EXECUTE fill lands in the retention cast. The value
// argument always binds through the ordinary path. Only a BARE (possibly
// parenthesized) width marker routes here: constant, column, arithmetic and
// explicit-cast widths (for example CAST(? AS UNSIGNED), whose prepared plan
// keeps the unsigned domain) stay on the ordinary overload check, preserving
// the documented bind rejection of non-integer ordinary widths and every
// existing unsigned boundary surface. Invalid EXECUTE values are rejected at
// execution time by the operator's own named width check (N >= 1, non-NULL)
// per §3.1.
func (b *baseBinder) bindPreparedMrankWidthExpr(astArgs []tree.Expr, depth int32) (*plan.Expr, error) {
	if b.builder == nil || !b.builder.isPrepareStatement || len(astArgs) != 2 {
		return b.bindFuncExprImplByAstExpr("mrank", astArgs, depth)
	}
	if _, direct := unwrapParenExpr(astArgs[1]).(*tree.ParamExpr); !direct {
		return b.bindFuncExprImplByAstExpr("mrank", astArgs, depth)
	}
	typ := types.T_int64.ToType()
	target := makePlan2Type(&typ)
	value, err := b.impl.BindExpr(astArgs[0], depth, false)
	if err != nil {
		return nil, err
	}
	width, err := b.bindNumericExprWithContext(astArgs[1], depth, &target)
	if err != nil {
		return nil, err
	}
	return bindBoundFuncExprAndConstFoldWithObserver(
		b.GetContext(), b.builder.compCtx.GetProcess(), "mrank",
		[]*Expr{value, width},
		b.observeExpressionProtocol,
	)
}

func (b *baseBinder) bindPreparedGetLockFuncExpr(astArgs []tree.Expr, depth int32) (*plan.Expr, error) {
	if b.builder == nil || !b.builder.isPrepareStatement || len(astArgs) != 2 {
		return b.bindFuncExprImplByAstExpr("get_lock", astArgs, depth)
	}
	name, err := b.impl.BindExpr(astArgs[0], depth, false)
	if err != nil {
		return nil, err
	}
	doubleType := types.T_float64.ToType()
	target := makePlan2Type(&doubleType)
	timeout, err := b.bindNumericExprWithContext(astArgs[1], depth, &target)
	if err != nil {
		return nil, err
	}
	b.markPreparedNumericFallback(timeout)
	return bindBoundFuncExprAndConstFoldWithObserver(
		b.GetContext(), b.builder.compCtx.GetProcess(), "get_lock", []*plan.Expr{name, timeout},
		b.observeExpressionProtocol,
	)
}

func (b *baseBinder) bindFullTextMatchExpr(astExpr *tree.FullTextMatchExpr, depth int32, isRoot bool) (*Expr, error) {

	args := make([]*Expr, 2+len(astExpr.KeyParts))

	mode := int64(astExpr.Mode)
	pattern, err := b.impl.BindExpr(astExpr.Pattern, depth, false)
	if err != nil {
		return nil, err
	}
	if name, ok := astExpr.Pattern.(*tree.UnresolvedName); ok {
		// A search term is shared by the whole index scan. Only a lexical
		// stored-procedure variable is safe here; an ordinary column would
		// make the term depend on the current row.
		if !isStoredProcedureFullTextPattern(b.GetContext(), name, pattern) {
			return nil, moerr.NewInvalidInput(b.GetContext(), "AGAINST pattern must be a stored-procedure variable")
		}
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

	// binding replaces args in place
	keyParts := append([]*Expr(nil), args[2:]...)
	expr, err := BindFuncExprImplByPlanExpr(b.GetContext(), "fulltext_match", args)
	if err != nil {
		return nil, err
	}
	// fulltext_match only names the indexed columns for the index planner,
	// which matches them as bare columns, and is never evaluated: a RuneX key
	// part stays the column instead of its CHAR / VARCHAR cast.
	if fn := expr.GetF(); fn != nil && len(fn.Args) == len(keyParts)+2 {
		for i, col := range keyParts {
			if types.T(col.Typ.Id).IsRune() {
				fn.Args[i+2] = col
			}
		}
	}
	return expr, nil
}

func storedProcedureVariableScope(ctx context.Context, name string) int {
	if ctx == nil || ctx.Value(defines.InSp{}) != true {
		return -1
	}
	scopes, ok := ctx.Value(defines.VarScopeKey{}).(*[]map[string]interface{})
	if !ok || scopes == nil {
		return -1
	}
	for i := len(*scopes) - 1; i >= 0; i-- {
		if _, ok := (*scopes)[i][name]; ok {
			return i
		}
	}
	return -1
}

func isStoredProcedureFullTextPattern(ctx context.Context, name *tree.UnresolvedName, pattern *plan.Expr) bool {
	variableName := strings.ToLower(name.ColName())
	if name.NumParts != 1 || storedProcedureVariableScope(ctx, variableName) < 0 {
		return false
	}
	variable := pattern
	if cast := variable.GetF(); cast != nil && cast.GetFunc() != nil && cast.GetFunc().GetObjName() == "cast" && len(cast.Args) > 0 {
		variable = cast.Args[0]
	}
	ref := variable.GetV()
	return ref != nil && !ref.System && !ref.Global && ref.Name == StoredProcedureVariablePrefix+variableName
}

// coerceBoolNumericAggregateArg gives SUM/AVG over a BOOL argument the MySQL
// reading under the ENABLE_BOOL_SUMAVG sql_mode by binding that argument as
// TINYINT. MySQL has no BOOL type: a predicate there is an integer 0/1 and
// SUM/AVG over one is ordinary numeric aggregation, while MO types it as BOOL,
// which SumSupportedTypes rejects. The cast is exactly the
// sum(cast(pred as tinyint)) a user writes today, so it reuses the existing
// integer aggregate (no new aggregate state, no executor path, no per-row
// cost) and keeps sum(bool) -> BIGINT consistent with sum(tinyint).
//
// The mode is read from the builder flag that NewQueryBuilder resolved once
// from sql_mode, the same way ONLY_FULL_GROUP_BY is, so the direct and the
// prepared bind paths agree and a binder without a builder stays strict.
func (b *baseBinder) coerceBoolNumericAggregateArg(
	name string, args []*plan.Expr,
) ([]*plan.Expr, error) {
	if b.builder == nil || !b.builder.boolSumAvgCompat || len(args) != 1 ||
		args[0].Typ.Id != int32(types.T_bool) ||
		!(strings.EqualFold(name, "sum") || strings.EqualFold(name, "avg")) {
		return args, nil
	}
	tinyint := types.T_int8.ToType()
	casted, err := appendCastBeforeExpr(b.GetContext(), args[0], makePlan2Type(&tinyint))
	if err != nil {
		return nil, err
	}
	return []*plan.Expr{casted}, nil
}

// coerceJSONNumericAggregateArg routes JSON operands of the six numeric
// aggregates through json_agg_to_double so MySQL warning conversion applies
// (booleans 1/0, numeric-prefix strings, JSON null/composites as 0 with a
// warning). Explicit CAST(json AS DOUBLE) keeps the strict JSON-to-DOUBLE
// contract and is not rewritten here.
func (b *baseBinder) coerceJSONNumericAggregateArg(
	name string, args []*plan.Expr,
) ([]*plan.Expr, error) {
	if len(args) != 1 || args[0] == nil {
		return args, nil
	}
	switch strings.ToLower(name) {
	case "sum", "avg", "var_pop", "var_samp", "stddev_pop", "stddev_samp", "variance", "std", "stddev":
	default:
		return args, nil
	}
	if args[0].Typ.Id != int32(types.T_json) {
		return args, nil
	}
	converted, err := BindFuncExprImplByPlanExpr(b.GetContext(), "json_agg_to_double", []*plan.Expr{args[0]})
	if err != nil {
		return nil, err
	}
	return []*plan.Expr{converted}, nil
}

func (b *baseBinder) bindFuncExprImplByAstExpr(name string, astArgs []tree.Expr, depth int32) (*plan.Expr, error) {
	expr, err := b.bindFuncExprImplByAstExprInner(name, astArgs, depth, false)
	if err == nil && b.builder != nil {
		switch name {
		case "coalesce", "case", "if", "iff", "ifnull", "nullif":
			b.builder.binarySelectors = b.builder.binarySelectors || selectsTextArm(expr)
		case "hex":
			b.preserveProjectedTextHexWidth(expr)
		}
	}
	return expr, err
}

func (b *baseBinder) bindFuncExprImplByAstExprInner(name string, astArgs []tree.Expr, depth int32, distinct bool) (boundExpr *plan.Expr, bindErr error) {
	if name == "bit_count" && len(astArgs) == 1 && b.builder != nil {
		previous := b.builder.bitCountScalarTarget
		b.builder.bitCountScalarTarget = bitCountScalarOperand(astArgs[0])
		defer func() { b.builder.bitCountScalarTarget = previous }()
	}
	zeroScalarArgs := b.builder.beginZeroScalarArguments()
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
		if !builtinResult || b.builder == nil || b.builder.zeroScalarPolicy == zeroScalarDisabled {
			boundExpr = nil
			bindErr = moerr.NewNYI(b.GetContext(), "function with a correlated scalar LIMIT 0 argument may discard its table dependency")
			return
		}
		sources, err := collectUDFArgumentAuthorizationSources(b.builder, nil, missing)
		if err == nil && len(sources) == 0 {
			err = moerr.NewInternalError(b.GetContext(), "missing folded zero-limit scalar source")
		}
		if err == nil && b.builder.zeroScalarPolicy == zeroScalarValidateOnly {
			// The validation owner collects ordinary bound sources itself.
			// Special frontend checks require the original executable node.
			err = b.builder.validateZeroScalarSpecialSources(sources)
			if err == nil {
				b.builder.zeroScalarRetentionGeneration++
				return
			}
		}
		if err == nil {
			err = b.builder.retainZeroScalarAuthorizationSources(sources)
		}
		if err != nil {
			boundExpr, bindErr = nil, err
			return
		}
		b.builder.zeroScalarRetentionGeneration++
	}()
	previousFieldContext := b.preparedFieldArgumentContext
	b.preparedFieldArgumentContext = previousFieldContext || name == "field"
	defer func() { b.preparedFieldArgumentContext = previousFieldContext }()
	if name == "format" && b.persistedFormatCompatibility && !function.LegacySpecialConsumers(b.GetContext()) {
		return b.bindPersistedFormat(astArgs, depth)
	}
	if (name == "utc_time" || name == "utc_timestamp") && len(astArgs) == 1 {
		if _, ok := astArgs[0].(*tree.NumVal); !ok {
			return nil, invalidUTCFunctionFSPError(b.GetContext(), name)
		}
	}
	isIfNull := name == "ifnull"
	isNullIf := name == "nullif"

	// rewrite some ast Exprs before binding
	switch name {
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
		// rewrite 'ifnull(expr1, expr2)' to 'case when isnull(expr1) then expr2 else null'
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
		// Preserve the starcount rewrite for COUNT(*) and ordinary COUNT('*').
		// COUNT(DISTINCT '*') must keep the literal as an input value.
		if nval, ok := astArgs[0].(*tree.NumVal); ok &&
			(nval.ValType == tree.P_star || (!distinct && nval.String() == "*")) {
			if len(b.ctx.bindings) > 0 && len(b.ctx.bindings[0].cols) > 0 {
				name = "starcount"
				astArgs = []tree.Expr{tree.NewNumVal(int64(1), "1", false, tree.P_int64)}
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
	var args []*Expr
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
	} else {
		args = make([]*Expr, len(astArgs))
		var functionContext numericFunctionContext
		hasFunctionContext := false
		if b.numericFunctionTarget {
			functionContext, hasFunctionContext = b.resolveNumericFunctionArgs(
				name, astArgs, depth, b.numericAstColumnResolver(), b.numericParamType,
			)
		}
		for idx, arg := range astArgs {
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
			if (name == "+" || name == "*") && b.numericParamType != nil && types.T(b.numericParamType.Id).IsInteger() {
				if _, marker := unwrapParenExpr(arg).(*tree.ParamExpr); marker {
					oid := types.T_int64
					if types.T(b.numericParamType.Id).IsUnsignedInt() {
						oid = types.T_uint64
					}
					wide := makeSimplePlan2Type(oid)
					b.numericParamType = &wide
				}
			}
			var expr *Expr
			var err error
			previousSuppressDefaultValueBindType := b.suppressDefaultValueBindType
			previousInetNtoaNumericLiteralContext := b.inetNtoaNumericLiteralContext
			if literal, ok := arg.(*tree.NumVal); ok && (literal.ValType == tree.P_int64 || literal.ValType == tree.P_uint64) {
				switch name {
				case "current_timestamp", "now", "localtime", "localtimestamp":
					// The precision literal has its own integer domain, even for VARCHAR destinations.
					b.suppressDefaultValueBindType = true
				}
			}
			if strings.EqualFold(name, "inet_ntoa") && isDirectInetNtoaNumericLiteral(arg) {
				// The destination type of a DEFAULT/CTAS expression must not turn
				// a compile-time numeric literal into VARCHAR before INET_NTOA
				// chooses its overload. Otherwise INET_NTOA(1) would take the
				// runtime string contract even though its source is statically
				// numeric, unnecessarily raising persisted-expression admission
				// from v72 to v86.
				b.suppressDefaultValueBindType = true
				b.inetNtoaNumericLiteralContext = true
			}
			if conditionalValueIndexes(name, len(astArgs)) != nil && isBinaryLiteralAst(arg) {
				// A binary literal branch keeps its own COERCIBLE identity, so
				// collation aggregation decides the conditional's string domain
				// instead of the destination column type of a DEFAULT.
				b.suppressDefaultValueBindType = true
			}
			if name == "timestampadd" && idx == 1 && timestampAddSecondUnit(args[:idx]) && !function.LegacyTimestampAddSecond(b.GetContext()) {
				// SECOND consumes the source decimal value before integer coercion.
				b.suppressDefaultValueBindType = true
				b.numericParamType = nil
				b.numericSubqueryTarget = nil
				expr, err = b.bindTimestampAddSecondSourceAst(arg, depth)
			} else if target, ok := function.IntegerArgumentTarget(name, idx); ok && !usesReleasedIntegerArguments(b.GetContext(), name) {
				b.numericParamType = nil
				b.numericSubqueryTarget = nil
				expr, err = b.bindIntegerArgumentAst(arg, depth, target)
			} else if function.IntegerArgumentSourceDependent(name, idx) &&
				!function.IntegerArgumentKeepsOperandBinding(name, idx) {
				b.numericParamType = nil
				b.numericSubqueryTarget = nil
				if function.IntegerArgumentUsesBitSources(name, idx) {
					expr, err = b.bindIntegerSourceAst(arg, depth, types.T_int64, name, idx)
				} else {
					// The argument selects its own overload. A numeric parent
					// consumes the result, not the underlying ENUM/SET value.
					labels := function.IntegerArgumentUsesDisplayLabels(name, idx)
					raw := b.bindRawMySQLSpecialType
					b.bindRawMySQLSpecialType = raw && !labels
					previous := b.integerArgumentSourceContext
					b.integerArgumentSourceContext = true
					expr, err = b.impl.BindExpr(arg, depth, false)
					b.integerArgumentSourceContext = previous
					b.bindRawMySQLSpecialType = raw
					if err == nil && !labels {
						expr, err = b.integerArgumentStorageSource(expr)
					}
				}
			} else {
				previous := b.conditionalSQLUDFCall
				if idx > 0 && conditionallyEvaluatesScalarArgument(&plan.ObjectRef{ObjName: name}) {
					b.conditionalSQLUDFCall = true
				}
				expr, err = b.impl.BindExpr(arg, depth, false)
				b.conditionalSQLUDFCall = previous
			}
			b.suppressDefaultValueBindType = previousSuppressDefaultValueBindType
			b.inetNtoaNumericLiteralContext = previousInetNtoaNumericLiteralContext
			b.numericParamType = paramType
			b.numericSubqueryTarget = subqueryTarget
			if err != nil {
				return nil, err
			}
			if b.builder != nil && b.builder.isPrepareStatement && name == "bit_count" &&
				len(astArgs) == 1 {
				if _, directParam := unwrapParenExpr(arg).(*tree.ParamExpr); directParam {
					binaryType := types.T_varbinary.ToType()
					expr, err = appendCastBeforeExpr(b.GetContext(), expr, makePlan2Type(&binaryType))
					if err != nil {
						return nil, err
					}
					b.markPreparedNumericFallback(expr)
				}
			}

			if (name == "field" || name == "coalesce") && b.ctx != nil &&
				b.ctx.outputColumnProvenanceForExpr(expr).State == ProvenancePureNull {
				// A transparent projected NULL needs a concrete TEXT column for
				// materialization, but is still untyped when FIELD or COALESCE
				// chooses a common domain. SQL user-variable NULLs retain their
				// TEXT parameter reference instead of PureNull provenance.
				expr = makePlan2NullConstExprWithType()
			}
			args[idx] = expr
		}
	}
	if name == "nth_value" && len(args) == 2 {
		// Only the offset reads its current assignment type. Other occurrences
		// of this variable keep the type and string domain fixed at PREPARE.
		variable, direct := unwrapParenExpr(astArgs[1]).(*tree.VarExpr)
		if state := preparedBindingState(b.GetContext()); state != nil && direct && !variable.System && args[1].GetV() != nil {
			typ, ok := b.resolveCurrentUserVariableType(variable)
			if !ok || types.T(typ.Id) == types.T_any {
				typ = makeSimplePlan2Type(types.T_text)
			}
			args[1].Typ = typ
			if !types.T(typ.Id).IsMySQLString() {
				args[1].GetV().BoundStringDomain = 0
			}
			state.valueDependent = true
		}
	}
	requiredZeroScalarRoots = zeroScalarSubqueryRoots(b.builder, args)
	if name == "coalesce" && b.builder != nil && b.builder.isPrepareStatement &&
		preparedSourceBindings(b.GetContext()) == nil {
		var err error
		args, err = bindPrepareCoalesceNumericArguments(b.GetContext(), args)
		if err != nil {
			return nil, err
		}
	}
	if preparedBindingState(b.GetContext()) != nil {
		var err error
		if isIfNull && len(args) == 3 {
			results := []*Expr{args[2], args[1]}
			results, err = bindPreparedCommonValueResultArguments(b.GetContext(), results, nil)
			if err == nil {
				// CASE lowering must not hide IFNULL's fixed result peer from
				// the existing common-value parameter conversion contract.
				results, err = bindPreparedConsumerArguments(b.GetContext(), "coalesce", results)
			}
			if err == nil {
				args = []*Expr{args[0], results[1], results[0]}
			}
		} else if isPreparedCommonValueFunction(name) {
			args, err = bindPreparedCommonValueResultArguments(b.GetContext(), args, nil)
		}
		if err != nil {
			return nil, err
		}
	}
	preparedNumericPeer := false
	preparedNumericProvenance := false
	if b.builder != nil && b.builder.isPrepareStatement &&
		(isNumericContextFunction(name) || supportsGenericNumericFunctionContext(name) ||
			preparedSQLExecuteNumericResultConsumer(name) || name == "iff" || name == "field") {
		var err error
		preparedNumericProvenance, err = b.hasPreparedNumericParamExprs(astArgs, depth)
		if err != nil {
			return nil, err
		}
		if !preparedNumericProvenance && (preparedSQLExecuteNumericResultConsumer(name) || name == "iff" || name == "field") {
			for _, arg := range args {
				if b.preparedExprContainsProjectedParam(arg) {
					preparedNumericProvenance = true
					break
				}
			}
		}
		preparedNumericPeer = preparedNumericProvenance && (name == "/" || name == "div")
	}
	if b.numericParamType != nil || preparedNumericPeer {
		var err error
		args, err = b.resolvePreparedNumericArgs(name, args)
		if err != nil {
			return nil, err
		}
	}
	preparedPeerSources := make([]*plan.Expr, len(args))
	if preparedNumericProvenance {
		for i, arg := range args {
			if arg == nil || b.preparedExprContainsProjectedParam(arg) {
				continue
			}
			source := arg
			fn := arg.GetF()
			explicitCast, explicitPeerCast := unwrapParenExpr(astArgs[i]).(*tree.CastExpr)
			if explicitPeerCast {
				target, targetErr := getTypeFromAst(b.GetContext(), explicitCast.Type)
				if targetErr != nil {
					return nil, targetErr
				}
				if types.T(target.Id).IsDecimal() {
					inner, innerErr := b.impl.BindExpr(explicitCast.Expr, depth, false)
					if innerErr != nil {
						return nil, innerErr
					}
					source, innerErr = appendCastBeforeExpr(b.GetContext(), inner, target)
					if innerErr != nil {
						return nil, innerErr
					}
				}
			}
			if fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.GetObjName(), "cast") && len(fn.Args) > 0 &&
				!explicitPeerCast && !fn.GetSyntaxExplicitCast() &&
				!preparedExprContainsParam(fn.Args[0]) &&
				preparedNumericCommonOperandType(makeTypeByPlan2Expr(fn.Args[0]).Oid) {
				source = fn.Args[0]
			}
			sourceType := makeTypeByPlan2Expr(source)
			if preparedNumericCommonOperandType(sourceType.Oid) {
				// Preserve the peer's semantic domain even when PREPARE coerces it
				// into the marker's temporary TEXT envelope. Exact sources may be
				// restored directly; FLOAT sources remain boundaries but mark the
				// coerced peer so EXECUTE can cast it to a numeric runtime domain.
				preparedPeerSources[i] = DeepCopyExpr(source)
			}
		}
	}
	// FIND_IN_SET has two different SQL contracts for its second operand:
	// ordinary strings are comma-separated lists, while a SET operand is a
	// bitmap whose member position is defined by the SET declaration.  The
	// display wrapper installed by BindColRef intentionally hides that bitmap
	// from ordinary string functions, so retain the SET contract before the
	// generic numeric-special-type rewrite gets a chance to discard the
	// provenance.
	findInSetInternalArgs := false
	if isFindInSetName(name) && len(args) == 2 && b.ctx != nil {
		var err error
		args, findInSetInternalArgs, err = rewriteFindInSetSetProvenance(
			b.GetContext(), b.builder, b.ctx, args)
		if err != nil {
			return nil, err
		}
	}
	// SERIAL encodes typed values, not their display labels. In particular,
	// encoding ENUM text would change the key and collapse ordinal zero with
	// an empty member. This also keeps index backfill aligned with DML, whose
	// generated serialization already receives physical column values.
	switch name {
	case "serial", "serial_full", "physical_serial", "physical_serial_full":
		for i, arg := range args {
			if raw, ok := storedMySQLSpecialTypeExpr(arg); ok {
				args[i] = raw
			}
		}
	}
	rewrittenArgs, rewriteErr := b.useStoredMySQLSpecialTypesForNumericContractWithProvenance(
		b.GetContext(), name, args)
	if rewriteErr != nil {
		return nil, rewriteErr
	}
	args, rewriteErr = b.castStringPeerOfMySQLSpecialType(name, rewrittenArgs)
	if rewriteErr != nil {
		return nil, rewriteErr
	}
	if err := b.rejectPreparedEnumDivVariable(name, args); err != nil {
		return nil, err
	}
	var numericInLeft *Expr
	if b.ctx != nil {
		if isMixedNumericInList(name, args) {
			if typ := b.ctx.mysqlSpecialOrderTypeForExpr(args[0]); args[0].GetCol() != nil && isSetPlanType(typ) {
				// Use the scalar numeric domain only for a SET value with
				// identity. Text candidates still see the displayed label.
				numericInLeft, rewriteErr = b.mysqlSpecialNumericOperandWithIdentity(b.GetContext(), args[0], true)
				if rewriteErr != nil {
					return nil, rewriteErr
				}
				if numericInLeft != nil {
					numericInLeft.Typ.Enumvalues = ""
				}
			} else if _, direct := storedMySQLSpecialTypeExpr(args[0]); !direct &&
				isEnumPlanType(enumSetResultTypeFromProvenance(b.ctx.outputColumnProvenanceForExpr(args[0]))) {
				// ORDER BY provenance may outlive ENUM field identity across a
				// UNION. Recover ordinals only for a declared ENUM result.
				raw, err := b.mysqlSpecialNumericOperand(b.GetContext(), args[0])
				if err != nil {
					return nil, err
				}
				if !isEnumPlanType(&raw.Typ) {
					return nil, moerr.NewNotSupported(b.GetContext(), "mixed ENUM comparisons require the original ordinal")
				}
				display, err := makeEnumOrSetDisplayValue(b.GetContext(), raw)
				if err != nil {
					return nil, err
				}
				args = append([]*Expr(nil), args...)
				args[0] = display
			}
		}
		if needsEnumTextPredicate(name, args, b.ctx) {
			args, rewriteErr = applyEnumTextPredicate(b.GetContext(), name, args)
			if rewriteErr != nil {
				return nil, rewriteErr
			}
		}
	}
	// Preserve the source expression behind derived columns before the generic
	// plan binder loses that query-block boundary. A derived column can have a
	// binary-shaped common type while still carrying text rows at runtime.
	b.annotateStringDomainSources(args)
	if b.builder != nil && (b.builder.isPrepareStatement || preparedSourceBindings(b.GetContext()) != nil) {
		b.markPreparedStringDomainSubquerySources(name, args)
	}
	args, coerceErr := b.coerceBoolNumericAggregateArg(name, args)
	if coerceErr != nil {
		return nil, coerceErr
	}
	args, coerceErr = b.coerceJSONNumericAggregateArg(name, args)
	if coerceErr != nil {
		return nil, coerceErr
	}
	// Sequence functions resolve their relation at execution time.  A view,
	// however, must resolve unqualified object names in the database in which
	// the view was created, not in the caller's current database.  BindContext
	// carries that database only while a view body is being expanded, so retain
	// it as an internal trailing argument in the executable expression.
	if minArgs, maxArgs, isSequence := sequenceFunctionPublicArity(name); isSequence {
		// Keep the internal database argument out of the SQL surface.  The
		// public sequence functions continue to accept only their documented
		// arities.
		if len(args) < minArgs || len(args) > maxArgs {
			argTypes := make([]types.Type, len(args))
			for i := range args {
				argTypes[i] = makeTypeByPlan2Expr(args[i])
			}
			return nil, moerr.NewInvalidArg(b.GetContext(), fmt.Sprintf("function %s", name), argTypes)
		}
		if b.ctx != nil && b.ctx.defaultDatabase != "" {
			// Normalize SETVAL's optional is_called argument before appending the
			// database.  A single four-argument internal overload avoids a
			// three-varchar overload that would steal public calls such as
			// SETVAL('seq', '50', 'false') from the boolean overload.
			if strings.EqualFold(name, "setval") && len(args) == 2 {
				args = append(args, makePlan2BoolConstExprWithType(true))
			}
			args = append(args, makePlan2StringConstExprWithType(b.ctx.defaultDatabase))
		}
	}
	if name == "avg" && len(astArgs) == 1 && len(args) == 1 {
		// MySQL derives AVG's exact result from an integer literal/constant
		// expression's decimal precision, not from the physical BIGINT container
		// used for untyped literals. Columns and explicit integer casts deliberately
		// keep their full declared domains.
		b.setAvgIntegerLiteralPrecision(astArgs[0], args[0])
	}
	if (name == "in" || name == "not_in") && len(args) == 2 &&
		containsVolatileFunction(args[0]) && b.ctx != nil {
		if err := b.markVolatileInLeft(args[0]); err != nil {
			return nil, err
		}
	}
	if name == "between" && preparedBetweenHasMixedNumericText(b.GetContext(), args) &&
		b.builder != nil {
		// Each comparison needs the same left value. Convert text once only
		// when both bounds are prepared numeric markers; a fixed peer may
		// require an exact integer, DECIMAL, or lexical domain instead.
		boundUsesDouble := func(arg *Expr) bool {
			if arg == nil || arg.GetP() == nil {
				return false
			}
			binding, ok := preparedBindingState(b.GetContext()).bindingForPosition(arg.GetP().Pos)
			return ok && binding.Type.IsNumeric() &&
				!binding.Type.Oid.IsUnsignedInt() && binding.Type.Oid != types.T_bit
		}
		if types.T(args[0].Typ.Id).IsMySQLString() &&
			boundUsesDouble(args[1]) && boundUsesDouble(args[2]) {
			converted, castErr := makePlan2CastExpr(b.GetContext(), args[0],
				makeSimplePlan2Type(types.T_float64))
			if castErr != nil {
				return nil, castErr
			}
			args[0] = converted
		}
		if args[0].GetCol() == nil && args[0].GetP() == nil && args[0].GetLit() == nil {
			if err := b.markVolatileInLeft(args[0]); err != nil {
				return nil, err
			}
		}
	}
	if name == "between" && len(args) == 3 && b.builder != nil &&
		containsVolatileFunction(args[0]) && args[0].AuxId >= 0 {
		_, expandDateRange := dateStringBetweenNormalization(args)
		castBothDatetimeBounds, expandDatetimeRange := datetimeStringBetweenNormalization(args)
		if tableDumpPreDatetimeFractionalComparison(b.GetContext()) {
			castBothDatetimeBounds = false
			expandDatetimeRange = false
		}
		if expandDateRange || expandDatetimeRange || castBothDatetimeBounds || decimalTextRange(args) {
			// Even a fused range can expand when the bound order is checked.
			// The two resulting comparisons must share one left value.
			if err := b.markVolatileInLeft(args[0]); err != nil {
				return nil, err
			}
		}
	}
	if state := preparedBindingState(b.GetContext()); state != nil &&
		len(args) == 2 && isPreparedNumericComparisonContext(name) {
		for i, source := range args {
			if source == nil || source.GetSub() == nil ||
				!types.T(source.Typ.Id).IsMySQLString() || args[1-i] == nil {
				continue
			}
			peer := types.T(args[1-i].Typ.Id)
			if !peer.IsInteger() && !peer.IsFloat() {
				continue
			}
			sub := source.GetSub()
			if sub.Typ != plan.SubqueryRef_SCALAR || b.builder == nil || b.builder.qry == nil ||
				sub.NodeId < 0 || int(sub.NodeId) >= len(b.builder.qry.Nodes) {
				continue
			}
			node := b.builder.qry.Nodes[sub.NodeId]
			if node == nil || len(node.ProjectList) != 1 || node.ProjectList[0].GetP() == nil {
				continue
			}
			pos := node.ProjectList[0].GetP().Pos
			binding, ok := state.bindingForPosition(pos)
			if !ok || !binding.Type.Oid.IsMySQLString() {
				continue
			}
			// Integral text that fits the peer must retain the exact integer
			// comparison. DOUBLE would merge adjacent BIGINT values above 2^53.
			if peer.IsInteger() && pos >= 0 && int(pos) < len(state.values) {
				state.valueDependent = true
				value := state.values[pos]
				if param, ok := AsParamValue(value); ok {
					value = param.Value
				}
				if str, ok := value.(string); ok {
					str = strings.TrimSpace(str)
					bits := int(peer.TypeLen() * 8)
					if bits > 0 {
						if peer.IsUnsignedInt() {
							if _, err := strconv.ParseUint(str, 10, bits); err == nil {
								continue
							}
						} else if _, err := strconv.ParseInt(str, 10, bits); err == nil {
							continue
						}
					}
				}
			}
			// The scalar result is sourced from this execution's text marker.
			// Convert it at the numeric consumer, before the comparison
			// overload or key lowering can choose a strict integer cast.
			converted, castErr := makePlan2CastExpr(b.GetContext(), source,
				makeSimplePlan2Type(types.T_float64))
			if castErr != nil {
				return nil, castErr
			}
			args[i] = converted
		}
	}
	//promote interval expr rewrite here
	if name == "interval" {
		if len(astArgs) == 2 {
			//interval expr like 'interval 5 day'
			if _, ok := astArgs[1].(*tree.TimeUnitExpr); ok {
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

	args, binarySourceErr := b.bindStringSourceDeclaration(name, args)
	if binarySourceErr != nil {
		return nil, binarySourceErr
	}
	if name == "field" {
		var err error
		args, err = b.bindFieldStringArguments(args)
		if err != nil {
			return nil, err
		}
	}
	if name == "bit_count" && len(args) == 1 && releasedBitCountFloatOverload(types.T(args[0].Typ.Id)) >= 0 {
		policy := bitCountDumpPolicy(b.GetContext())
		if policy == nil || !policy.legacy {
			if policy != nil {
				policy.sawFloat = true
			}
			return b.bindBitCountOperand(args[0])
		}
	}
	var integerInputs []uint32
	if b.builder != nil && b.builder.integerPrecision != nil {
		integerInputs = b.builder.integerPrecision.functionInputs(b.ctx, name, args)
	}
	callCtx := b.GetContext()
	if isStatementDigestFunction(name) && len(astArgs) == 1 {
		callCtx = function.WithStatementDigestLiteralArg(callCtx, isStatementDigestLiteralAST(astArgs[0]))
	}
	if b.builder != nil {
		e, err := bindFuncExprAndConstFoldWithNumericInOperand(
			callCtx, b.builder.compCtx.GetProcess(), name, args,
			false, findInSetInternalArgs, b.observeExpressionProtocol, numericInLeft)
		if err == nil {
			markFoldedFloatArithmetic(name, args, e)
			if b.builder != nil && b.builder.integerPrecision != nil {
				b.builder.integerPrecision.captureFunction(name, integerInputs, e)
			}
			if isNullIf {
				b.rememberPreparedFieldNullIfDomain(e, args)
			}
			if fn := e.GetF(); fn != nil {
				for i, source := range preparedPeerSources {
					if source == nil || i >= len(fn.Args) {
						continue
					}
					boundType := makeTypeByPlan2Expr(fn.Args[i]).Oid
					if !boundType.IsFloat() && !boundType.IsMySQLString() {
						continue
					}
					if literal := fn.Args[i].GetLit(); literal != nil && literal.Src == nil {
						literal.Src = source
						continue
					}
					castFn := fn.Args[i].GetF()
					if castFn != nil && castFn.Func != nil && castFn.Func.GetObjName() == "cast" && len(castFn.Args) > 0 {
						_, overload := function.DecodeOverloadID(castFn.Func.GetObj())
						if literal := castFn.Args[0].GetLit(); overload == 0 && literal != nil && literal.Src == nil {
							// A later constant-fold pass reconstructs this implicit cast in
							// Literal.Src, preserving proof that its FLOAT result was provisional.
							literal.Src = source
						}
					}
				}
			}
			if isIfNull {
				if err := b.recordIfNullContract(e, args); err != nil {
					return nil, err
				}
			}
			b.markPreparedResultCastsProvisional(
				b.GetContext(), name, astArgs, preparedPeerSources, e, preparedNumericProvenance)
			// Materialize temporal constants before relocation checks see their
			// diagnostic flag, without folding unrelated enclosing functions.
			// PREPARE retains sources for EXECUTE-time zero-date policy.
			if !b.builder.isPrepareStatement && !defines.IsNoEvaluationViewBinding(b.GetContext()) {
				proc := b.builder.compCtx.GetProcess()
				e = foldTemporalTextConstant(proc, e)
				if fn := e.GetF(); fn != nil {
					for i, arg := range fn.Args {
						fn.Args[i] = foldTemporalTextConstant(proc, arg)
					}
				}
			}
			builtinResult = true
			return e, nil
		}
		if !strings.Contains(err.Error(), "not supported") {
			return nil, err
		}
		// The builtin binder also uses ErrNotSupported for its interval
		// no-escape postcondition. Preserve that boundary error instead of
		// misinterpreting it as an unknown builtin and falling through to UDF
		// resolution. tmrank's conversion case consumes T_interval arguments
		// itself and owns their refusal diagnostics (including the shared
		// admission boundary's control-function message), so its own errors —
		// not the standalone-interval postcondition's — surface verbatim, and
		// no UDF lookup rewrites them.
		if name == "tmrank" {
			return nil, err
		}
		if intervalErr := rejectBoundIntervalFunctionArgs(b.GetContext(), name, args); intervalErr != nil {
			return nil, intervalErr
		}
	} else {
		// return bindFuncExprImplByPlanExpr(b.GetContext(), name, args)
		// first look for builtin func
		builtinExpr, err := bindFuncExprImplByPlanExpr(
			callCtx, nil, name, args, false, nil, nil, findInSetInternalArgs, numericInLeft)
		if err == nil {
			if isNullIf {
				b.rememberPreparedFieldNullIfDomain(builtinExpr, args)
			}
			if isIfNull {
				if err := b.recordIfNullContract(builtinExpr, args); err != nil {
					return nil, err
				}
			}
			builtinResult = true
			return builtinExpr, nil
		}
		if !strings.Contains(err.Error(), "not supported") {
			return nil, err
		}
		// tmrank's conversion case consumes T_interval arguments itself and
		// owns their refusal diagnostics (issue #29947): surface them verbatim
		// instead of rewriting a consumed pair into the standalone-interval
		// postcondition's message or consulting UDF resolution.
		if name == "tmrank" {
			return nil, err
		}
		if intervalErr := rejectBoundIntervalFunctionArgs(b.GetContext(), name, args); intervalErr != nil {
			return nil, intervalErr
		}
	}

	// not a builtin func, look to resolve udf
	if b.builder == nil {
		return nil, moerr.NewInvalidInputf(
			b.GetContext(),
			"function '%s' is not allowed in this expression",
			name,
		)
	}
	udf, err := b.resolveIndexViewUdf(name, args)
	if err != nil {
		return nil, err
	}
	requiredZeroScalarRoots = nil // The UDF binder owns argument retention.
	return bindFuncExprImplUdf(b, name, udf, astArgs, args, depth, zeroScalarArgs)
}

func (builder *QueryBuilder) validateZeroScalarSpecialSources(sources map[int32]struct{}) error {
	for id := range sources {
		if zeroScalarNodeLiveRequirements(builder.qry.Nodes[id]) != 0 {
			return moerr.NewNYI(builder.GetContext(), "special source in correlated scalar LIMIT 0 wrapper")
		}
	}
	return nil
}

func (b *baseBinder) resolveIndexViewUdf(name string, args []*Expr) (*function.Udf, error) {
	// As in MySQL, a new partition expression calls built-in functions only:
	// a user-defined function's body can change after the table is created.
	if p, ok := b.impl.(*PartitionBinder); ok && !p.stored {
		return nil, moerr.NewPartitionFunctionIsNotAllowed(b.GetContext())
	}
	compiler := b.builder.compCtx
	if restricted, ok := compiler.(interface{ IndexMaintenanceRestricted() bool }); ok && restricted.IndexMaintenanceRestricted() {
		if resolver, ok := compiler.(ViewUdfResolver); ok {
			database := compiler.DefaultDatabase()
			if b.ctx != nil && b.ctx.defaultDatabase != "" {
				database = b.ctx.defaultDatabase
			}
			return resolver.ResolveViewUdf(name, args, database)
		}
	}
	return compiler.ResolveUdf(name, args)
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
			if ctx != nil && ctx.zeroScalarRootSourceSafe && builder.scalarRootZeroNeedsDependent(sub) {
				if roots == nil {
					roots = make(map[int32]struct{})
				}
				roots[sub.NodeId] = struct{}{}
			}
			return nil
		})
	}
	return roots
}

func exprRetainsZeroScalarRoots(expr *plan.Expr, required map[int32]struct{}) bool {
	return len(missingZeroScalarRoots(expr, required)) == 0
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
		if dependent := expr.GetDependent(); dependent != nil {
			pending = append(pending, dependent.Comparison)
			for i := len(dependent.Lhs) - 1; i >= 0; i-- {
				pending = append(pending, dependent.Lhs[i])
			}
			for i := len(dependent.Inputs) - 1; i >= 0; i-- {
				pending = append(pending, dependent.Inputs[i])
			}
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
		if list := expr.GetList(); list != nil {
			for i := len(list.List) - 1; i >= 0; i-- {
				pending = append(pending, list.List[i])
			}
		}
		if fn := expr.GetF(); fn != nil {
			for i := len(fn.Args) - 1; i >= 0; i-- {
				pending = append(pending, fn.Args[i])
			}
		}
	}
	return nil
}

func applyIfNullCommonValueContract(expr *plan.Expr, args []*plan.Expr) {
	expr.Typ.NotNullable = args[1].Typ.NotNullable || args[2].Typ.NotNullable
	ensurePreparedNumericMetadata(expr).IfnullCommonValue = true
}

func (b *baseBinder) recordIfNullContract(expr *plan.Expr, args []*plan.Expr) error {
	applyIfNullCommonValueContract(expr, args)
	if b.ctx == nil || !hasSubquery(expr) {
		return nil
	}
	conditionSource, elseSource, ok := ifNullCaseSources(expr.GetF())
	if !ok {
		return nil
	}
	// IFNULL evaluates its first argument once, but the CASE rewrite binds that
	// source twice. Give both copies one flattening memo so a scalar subquery is
	// decorrelated once and both CASE arms consume the same projected value.
	memoID, err := b.allocateVolatileExprMemoID()
	if err != nil {
		return err
	}
	conditionSource.AuxId = memoID
	elseSource.AuxId = memoID
	return nil
}

func sequenceFunctionPublicArity(name string) (minArgs, maxArgs int, ok bool) {
	switch strings.ToLower(name) {
	case "nextval", "currval":
		return 1, 1, true
	case "setval":
		return 2, 3, true
	default:
		return 0, 0, false
	}
}

func (b *baseBinder) setAvgIntegerLiteralPrecision(astExpr tree.Expr, arg *plan.Expr) {
	typ := makeTypeByPlan2Expr(arg)
	if !typ.Oid.IsInteger() {
		return
	}
	precision, ok := avgIntegerConstantPrecision(astExpr)
	if !ok || precision <= 0 {
		return
	}
	arg.Typ.Width = precision
	// Integer casts use Scale == -1 to carry physical bit width. Mark the
	// literal-derived precision as decimal metadata so AvgReturnType does
	// not reinterpret it as a cast domain.
	arg.Typ.Scale = 0
}

// AVG adds four fractional digits to an exact integer argument. Keep the
// precision recorded for a constant expression bounded to the largest input
// precision that can produce the public Decimal256(65,4) result. The executor
// applies the same cap; without it a long multiplication/addition chain could
// overflow int32 while constructing planner metadata.
const maxAvgIntegerExpressionPrecision int32 = 65 - 4

func capAvgIntegerExpressionPrecision(precision int32) int32 {
	if precision > maxAvgIntegerExpressionPrecision {
		return maxAvgIntegerExpressionPrecision
	}
	return precision
}

func addAvgIntegerExpressionPrecision(left, right int32) int32 {
	if left >= maxAvgIntegerExpressionPrecision || right >= maxAvgIntegerExpressionPrecision ||
		left > maxAvgIntegerExpressionPrecision-right {
		return maxAvgIntegerExpressionPrecision
	}
	return left + right
}

func avgIntegerConstantPrecision(astExpr tree.Expr) (int32, bool) {
	switch expr := astExpr.(type) {
	case *tree.ParenExpr:
		return avgIntegerConstantPrecision(expr.Expr)
	case *tree.UnaryExpr:
		if expr.Op != tree.UNARY_PLUS && expr.Op != tree.UNARY_MINUS {
			return 0, false
		}
		return avgIntegerConstantPrecision(expr.Expr)
	case *tree.NumVal:
		if expr.ValType != tree.P_int64 && expr.ValType != tree.P_uint64 {
			return 0, false
		}
		literal := strings.TrimLeft(expr.String(), "+-")
		if len(literal) > int(maxAvgIntegerExpressionPrecision) {
			return maxAvgIntegerExpressionPrecision, true
		}
		return int32(len(literal)), true
	case *tree.BinaryExpr:
		left, leftOK := avgIntegerConstantPrecision(expr.Left)
		right, rightOK := avgIntegerConstantPrecision(expr.Right)
		if !leftOK || !rightOK {
			return 0, false
		}
		switch expr.Op {
		case tree.MULTI:
			return addAvgIntegerExpressionPrecision(left, right), true
		case tree.PLUS, tree.MINUS:
			return capAvgIntegerExpressionPrecision(max(left, right) + 1), true
		case tree.MOD:
			return min(left, right), true
		default:
			return 0, false
		}
	default:
		return 0, false
	}
}

func (b *baseBinder) markPreparedResultCastsProvisional(
	ctx context.Context,
	name string,
	astArgs []tree.Expr,
	peerSources []*plan.Expr,
	expr *plan.Expr,
	preparedNumericProvenance bool,
) {
	if !preparedNumericProvenance || expr == nil || expr.GetF() == nil {
		return
	}
	args := expr.GetF().Args
	for i, arg := range args {
		if i < len(peerSources) && peerSources[i] != nil {
			attachPreparedRuntimeParamSource(arg, DeepCopyExpr(peerSources[i]))
			metadata := ensurePreparedNumericMetadata(arg)
			metadata.ProvisionalResultPeer = true
			metadata.ProvisionalResultPeerTypeId = peerSources[i].Typ.Id
			metadata.ProvisionalResultPeerWidth = peerSources[i].Typ.Width
			metadata.ProvisionalResultPeerScale = peerSources[i].Typ.Scale
		}
		if i < len(astArgs) {
			if explicitCast, ok := unwrapParenExpr(astArgs[i]).(*tree.CastExpr); ok {
				if target, err := getTypeFromAst(ctx, explicitCast.Type); err == nil {
					if types.T(target.Id) == types.T_time && i < len(args) && args[i] != nil {
						markPreparedTemporalNumericPeer(arg, target)
					}
					if types.T(target.Id).IsDecimal() {
						metadata := ensurePreparedNumericMetadata(arg)
						metadata.ProvisionalResultPeer = true
						metadata.ProvisionalResultPeerTypeId = target.Id
						metadata.ProvisionalResultPeerWidth = target.Width
						metadata.ProvisionalResultPeerScale = target.Scale
					}
				}
			}
		}
		if i >= len(astArgs) || (name != "field" && !preparedSQLExecuteNumericResultValueArg(name, i, len(args))) {
			continue
		}
		if _, explicit := unwrapParenExpr(astArgs[i]).(*tree.CastExpr); explicit {
			continue
		}
		fn := arg.GetF()
		if fn == nil || fn.Func == nil || !strings.EqualFold(fn.Func.GetObjName(), "cast") ||
			len(fn.Args) == 0 || !b.preparedExprContainsProjectedParam(fn.Args[0]) {
			continue
		}
		if b.builder != nil && b.builder.boolSumAvgCompat &&
			(strings.EqualFold(name, "sum") || strings.EqualFold(name, "avg")) &&
			types.T(arg.Typ.Id) == types.T_int8 && types.T(fn.Args[0].Typ.Id) == types.T_bool {
			// This is SUM/AVG's mode-authorized BOOL adapter, not a temporary
			// cast chosen for the marker's unresolved PREPARE-time domain.
			continue
		}
		// This cast was introduced while the marker still had its prepare-time
		// TEXT domain. Record occurrence provenance because its function overload
		// can be identical to a user-authored CAST, which remains authoritative.
		fn.SyntaxExplicitCast = false
		ensurePreparedNumericMetadata(arg).ProvisionalResultCast = true
	}
}

// markPreparedTemporalNumericPeer keeps the original TIME provenance on the
// decimal peer introduced while a prepared numeric marker is still TEXT. The
// executable expression uses the decimal envelope, but execute-time rebinding
// must resolve integer markers against the original TIME domain rather than
// treating this provisional envelope as a user-declared decimal boundary.
func markPreparedTemporalNumericPeer(expr *Expr, temporal Type) {
	if expr == nil {
		return
	}
	metadata := ensurePreparedNumericMetadata(expr)
	metadata.ProvisionalResultPeer = true
	metadata.ProvisionalResultPeerTypeId = temporal.Id
	metadata.ProvisionalResultPeerWidth = temporal.Width
	metadata.ProvisionalResultPeerScale = temporal.Scale
	if literal := expr.GetLit(); literal != nil {
		literal.Src = plan.NewLiteralExpr(temporal, &plan.Literal{Isnull: true})
	}
}

func (b *baseBinder) allocateVolatileExprMemoID() (int32, error) {
	if b.builder == nil {
		return 0, moerr.NewInternalError(b.GetContext(), "memoized expression requires a query builder")
	}
	if b.builder.nextVolatileExprMemoID == math.MinInt32 {
		return 0, moerr.NewInternalError(b.GetContext(), "too many memoized expressions in query")
	}
	b.builder.nextVolatileExprMemoID--
	return b.builder.nextVolatileExprMemoID, nil
}

func (b *baseBinder) markVolatileInLeft(left *plan.Expr) error {
	if list := left.GetList(); list != nil {
		for _, elem := range list.List {
			if containsVolatileFunction(elem) {
				memoID, err := b.allocateVolatileExprMemoID()
				if err != nil {
					return err
				}
				elem.AuxId = memoID
			}
		}
		return nil
	}
	memoID, err := b.allocateVolatileExprMemoID()
	if err != nil {
		return err
	}
	left.AuxId = memoID
	return nil
}

func (b *baseBinder) resolvePreparedNumericArgs(name string, args []*Expr) ([]*Expr, error) {
	if len(args) != 2 {
		return args, nil
	}

	// DIV's precision and unsigned domain belong to the original operands.
	// Infer only unknown markers here; the function resolver owns physical casts.
	if name == "div" && !function.LegacyDecimalIntegerDiv(b.GetContext()) {
		original := []types.Type{makeTypeByPlan2Expr(args[0]), makeTypeByPlan2Expr(args[1])}
		if (original[0].Oid.IsDecimal() || original[1].Oid.IsDecimal()) &&
			(original[0].Oid.IsDecimal() || original[0].Oid.IsInteger() || original[0].Oid == types.T_any) &&
			(original[1].Oid.IsDecimal() || original[1].Oid.IsInteger() || original[1].Oid == types.T_any) {
			for i := range args {
				if original[i].Oid != types.T_any {
					continue
				}
				hint, ok := function.InferNumericParameterType([]types.Type{original[1-i]}, nil)
				if !ok {
					return args, nil
				}
				cast, err := appendCastBeforeExpr(b.GetContext(), args[i], makePlan2Type(&hint))
				if err != nil {
					return nil, err
				}
				args[i] = cast
			}
			return args, nil
		}
	}

	left, right, _, ok := function.ResolveNumericBinaryTypesWithContext(
		b.GetContext(), name,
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
		original := DeepCopyExpr(args[i])
		cast, err := appendCastBeforeExpr(b.GetContext(), args[i], makePlan2Type(&targets[i]))
		if err != nil {
			return nil, err
		}
		if literal := cast.GetLit(); literal != nil && literal.Src == nil &&
			targets[i].Oid.IsFloat() && preparedNumericCommonOperandType(makeTypeByPlan2Expr(original).Oid) &&
			!makeTypeByPlan2Expr(original).Oid.IsFloat() {
			// Constant folding can erase why an exact peer became FLOAT while a
			// prepared marker was still TEXT. Preserve the bounded source expression
			// so execute-time specialization does not guess from a Dval's value.
			literal.Src = original
		}
		args[i] = cast
	}
	return args, nil
}

// UdfDisallowedInPublicationViewBinding reports that the binder selected a
// user-defined function while compiling under the publication-view metadata
// binding marker, which refuses user-defined function binding outright: a
// subscriber resolves the same call in its own catalog, where the function
// may be missing or carry a different body. Name is the bound function's
// name; callers embed it in the stable publication error.
type UdfDisallowedInPublicationViewBinding struct {
	Name string
}

func (e *UdfDisallowedInPublicationViewBinding) Error() string {
	return fmt.Sprintf(
		"user-defined function '%s' cannot bind in publication view binding", e.Name)
}

// isUDFArgumentAuthorizationSource mirrors the sources authenticated by the
// frontend for SELECT statements. View references are tracked separately on
// Query.ViewReferences and remain pinned when SQL UDF bodies are expanded.
func isUDFArgumentAuthorizationSource(node *plan.Node) bool {
	if node == nil {
		return false
	}
	if node.NotCacheable || zeroScalarSavedResultRequirements(node) != 0 {
		return true
	}
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		return true
	case plan.Node_EXTERNAL_SCAN:
		return IsExternalScanRequiringSelectPrivilege(node)
	case plan.Node_FUNCTION_SCAN:
		return IsSourceResolvingTableFunction(node)
	default:
		return false
	}
}

// Saved results and control functions have frontend checks that require the
// original node and its bound expressions, rather than a table carrier.
func zeroScalarNodeLiveRequirements(node *plan.Node) zeroScalarLiveRequirement {
	if node == nil {
		return 0
	}
	required := zeroScalarSavedResultRequirements(node)
	if NodeHasMoCtrl(node) {
		required |= zeroScalarLiveControl
	}
	return required
}

func zeroScalarSavedResultRequirements(node *plan.Node) zeroScalarLiveRequirement {
	if node == nil {
		return 0
	}
	tableDef := node.GetTableDef()
	if node.NodeType == plan.Node_EXTERNAL_SCAN && tableDef != nil && tableDef.GetTableType() == "query_result" ||
		node.NodeType == plan.Node_FUNCTION_SCAN && tableDef != nil && tableDef.GetTblFunc() != nil && tableDef.GetTblFunc().GetName() == "meta_scan" {
		return zeroScalarLiveSavedResult
	}
	return 0
}

func isMoCtrlFunctionExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil || fn.GetFunc() == nil {
		return false
	}
	return fn.GetFunc().GetObjName() == "mo_ctl" || fn.GetFunc().GetObjName() == "fault_inject"
}

// collectUDFArgumentAuthorizationSources follows bound subquery and dependent-
// program roots to their privilege-bearing sources. It is used only when
// binding an argument applied the correlated root LIMIT 0 rewrite.
func collectUDFArgumentAuthorizationSources(
	builder *QueryBuilder,
	exprs []*plan.Expr,
	roots []int32,
	observers ...func(*plan.Expr),
) (map[int32]struct{}, error) {
	if builder == nil || builder.qry == nil {
		return nil, moerr.NewInternalErrorNoCtx("missing query for SQL UDF source validation")
	}

	pending := append([]int32(nil), roots...)
	var visitNodeExpressions bool
	var nodeHasControlCall bool
	visitExpr := func(expr *plan.Expr) error {
		return plan.VisitExprTree(expr, func(e *plan.Expr) error {
			if visitNodeExpressions && isMoCtrlFunctionExpr(e) {
				nodeHasControlCall = true
			}
			for _, observe := range observers {
				observe(e)
			}
			if sub := e.GetSub(); sub != nil {
				pending = append(pending, sub.NodeId)
			}
			if dependent := e.GetDependent(); dependent != nil {
				spec := builder.qry.Correlation
				if spec == nil || dependent.ProgramId == 0 || int(dependent.ProgramId) > len(spec.Programs) {
					return moerr.NewInternalError(builder.GetContext(), "invalid SQL UDF dependent source")
				}
				program := spec.Programs[dependent.ProgramId-1]
				if program == nil {
					return moerr.NewInternalError(builder.GetContext(), "missing SQL UDF dependent program")
				}
				pending = append(pending, program.RootNode)
			}
			return nil
		})
	}
	for _, expr := range exprs {
		if err := visitExpr(expr); err != nil {
			return nil, err
		}
	}

	sources := make(map[int32]struct{})
	visited := make(map[int32]struct{})
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if id < 0 || int(id) >= len(builder.qry.Nodes) || builder.qry.Nodes[id] == nil {
			return nil, moerr.NewInternalError(builder.GetContext(), "invalid SQL UDF source node")
		}
		if _, ok := visited[id]; ok {
			continue
		}
		visited[id] = struct{}{}
		node := builder.qry.Nodes[id]
		if isUDFArgumentAuthorizationSource(node) {
			sources[id] = struct{}{}
		}
		pending = append(pending, node.Children...)
		for _, step := range node.SourceStep {
			if step < 0 || int(step) >= len(builder.qry.Steps) {
				return nil, moerr.NewInternalError(builder.GetContext(), "invalid SQL UDF source step")
			}
			pending = append(pending, builder.qry.Steps[step])
		}
		nodeHasControlCall = false
		visitNodeExpressions = true
		err := plan.VisitExpressionsInOwner(node, visitExpr)
		visitNodeExpressions = false
		if err != nil {
			return nil, err
		}
		if nodeHasControlCall {
			sources[id] = struct{}{}
		}
	}
	return sources, nil
}

// udfArgumentNeedsZeroScalarRemap checks only the repeated argument's graph.
func udfArgumentNeedsZeroScalarRemap(builder *QueryBuilder, arg *plan.Expr) (bool, error) {
	found := false
	_, err := collectUDFArgumentAuthorizationSources(builder, []*plan.Expr{arg}, nil, func(e *plan.Expr) {
		if sub := e.GetSub(); sub != nil && builder.scalarRootZeroNeedsDependent(sub) {
			found = true
		}
		if dependent := e.GetDependent(); dependent != nil {
			_, marked := builder.zeroScalarPrograms[dependent.ProgramId]
			found = found || marked
		}
	})
	return found, err
}

func udfArgsContainCorrelatedRootZero(builder *QueryBuilder, args []*plan.Expr) bool {
	if builder == nil {
		return false
	}
	for _, arg := range args {
		if arg == nil {
			continue
		}
		found := false
		_ = plan.VisitExprTree(arg, func(expr *plan.Expr) error {
			if sub := expr.GetSub(); sub != nil && builder.scalarRootZeroNeedsDependent(sub) {
				found = true
			}
			return nil
		})
		if found {
			return true
		}
	}
	return false
}

func validateUDFArgumentAuthorizationSources(
	builder *QueryBuilder,
	required map[int32]struct{},
	result *plan.Expr,
) error {
	if builder == nil || builder.qry == nil {
		return moerr.NewInternalErrorNoCtx("missing query for SQL UDF source validation")
	}
	if len(required) == 0 {
		return moerr.NewNYI(builder.GetContext(), "SQL UDF with an untracked correlated scalar LIMIT 0 source")
	}

	bodySources, err := collectUDFArgumentAuthorizationSources(builder, []*plan.Expr{result}, nil)
	if err != nil {
		return err
	}
	missing := make(map[int32]struct{})
	retainedByValidation := false
	for source := range required {
		if _, inBody := bodySources[source]; inBody {
			continue
		}
		// Validation owners collect ordinary sources from the original bound
		// nodes even when the UDF result no longer reaches them.
		if builder.zeroScalarPolicy == zeroScalarValidateOnly &&
			zeroScalarNodeLiveRequirements(builder.qry.Nodes[source]) == 0 {
			retainedByValidation = true
			continue
		}
		missing[source] = struct{}{}
	}
	if retainedByValidation {
		// Notify enclosing wrappers and the named-window special-source check.
		builder.zeroScalarRetentionGeneration++
	}
	if len(missing) == 0 {
		return nil
	}

	// Only walk the retained statement plan when the returned expression
	// itself does not retain every required authorization source.
	retainedRoots := append([]int32(nil), builder.qry.Steps...)
	if spec := builder.qry.Correlation; spec != nil {
		for _, program := range spec.Programs {
			if program == nil {
				return moerr.NewInternalError(builder.GetContext(), "missing SQL UDF retained program")
			}
			retainedRoots = append(retainedRoots, program.RootNode)
		}
	}
	retainedSources, err := collectUDFArgumentAuthorizationSources(builder, nil, retainedRoots)
	if err != nil {
		return err
	}
	for source := range missing {
		if _, inPlan := retainedSources[source]; !inPlan {
			if udfAuthorizationSourceHasRetainedCarrier(builder, source) {
				continue
			}
			return moerr.NewNYI(builder.GetContext(), "SQL UDF with an unretained correlated scalar LIMIT 0 source")
		}
	}
	return nil
}

func udfAuthorizationSourceHasRetainedCarrier(builder *QueryBuilder, source int32) bool {
	if builder == nil || builder.qry == nil || source < 0 || int(source) >= len(builder.qry.Nodes) {
		return false
	}
	expected := validationPrivilegeCarrier(builder.qry.Nodes[source])
	if expected == nil {
		return false
	}
	key := validationPrivilegeCarrierKey(expected)
	if _, ok := builder.validationPrivilegeCarrierKeys[key]; ok {
		return true
	}
	for _, carrier := range builder.validationPrivilegeCarriers {
		if carrier != nil && validationPrivilegeCarrierKey(carrier) == key {
			return true
		}
	}
	return false
}

// A call can prove provenance only from the work performed while binding its
// own arguments. A folded wrapper may no longer appear in their bound trees.
type zeroScalarArgumentScope struct {
	rewriteGeneration uint64
	argumentWrappers  int
}

func (builder *QueryBuilder) beginZeroScalarArguments() zeroScalarArgumentScope {
	if builder == nil {
		return zeroScalarArgumentScope{}
	}
	return zeroScalarArgumentScope{
		rewriteGeneration: builder.zeroScalarRewriteGeneration,
		argumentWrappers:  len(builder.zeroScalarArgumentWrappers),
	}
}

func bindFuncExprImplUdf(
	b *baseBinder,
	name string,
	udf *function.Udf,
	astArgs []tree.Expr,
	boundArgs []*plan.Expr,
	depth int32,
	zeroScalarArgs zeroScalarArgumentScope,
) (*plan.Expr, error) {
	if udf == nil {
		return nil, moerr.NewNotSupportedf(b.GetContext(), "function '%s'", name)
	}
	if IsTableUdfRetType(udf.RetType) {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "%s is a table function; call it in a FROM clause", name)
	}
	returnValues, valueIndex, err := selectUdfValue(b, name, udf, b.takeValueSelection(astArgs))
	if err != nil {
		return nil, err
	}
	if defines.IsPublicationViewBinding(b.GetContext()) {
		// A selected UDF is forbidden during publication-view validation,
		// regardless of its arguments or any planner rewrite they trigger.
		return nil, &UdfDisallowedInPublicationViewBinding{Name: name}
	}
	language := strings.ToLower(udf.Language)
	requiresUDFSourceValidation := b.builder != nil &&
		(b.builder.zeroScalarRewriteGeneration != zeroScalarArgs.rewriteGeneration ||
			len(b.builder.zeroScalarArgumentWrappers) != zeroScalarArgs.argumentWrappers ||
			udfArgsContainCorrelatedRootZero(b.builder, boundArgs))
	var requiredSources map[int32]struct{}
	if requiresUDFSourceValidation {
		if language != string(tree.SQL) {
			return nil, moerr.NewNYI(b.GetContext(), "non-SQL UDF with a correlated scalar LIMIT 0 argument")
		}
		// Capture the original authorization dependencies before binding the
		// SQL UDF body can mutate or discard the bound argument graph.
		var err error
		argumentWrappers := b.builder.zeroScalarArgumentWrappers[zeroScalarArgs.argumentWrappers:]
		requiredSources, err = collectUDFArgumentAuthorizationSources(b.builder, boundArgs, argumentWrappers)
		if err != nil {
			return nil, err
		}
	}
	requiredRoots := zeroScalarSubqueryRoots(b.builder, boundArgs)
	validateBoundResult := func(expr *plan.Expr) (*plan.Expr, error) {
		if (b.builder == nil || b.builder.zeroScalarPolicy == zeroScalarDisabled) &&
			!exprRetainsZeroScalarRoots(expr, requiredRoots) {
			return nil, moerr.NewNYI(b.GetContext(), "function with a correlated scalar LIMIT 0 argument may discard its table dependency")
		}
		if requiresUDFSourceValidation {
			if err := validateUDFArgumentAuthorizationSources(b.builder, requiredSources, expr); err != nil {
				return nil, err
			}
		}
		return expr, nil
	}
	if b.builder != nil {
		b.builder.udfResolutionCount++
		b.builder.udfExpansionDepth++
		defer func() { b.builder.udfExpansionDepth-- }()
	}
	switch language {
	case string(tree.SQL):
		// A current SQL revision enters the common dependency envelope before
		// its compatibility lowering expands the body. Legacy rows have no
		// revision and retain the old path until an explicit replacement
		// publishes a current shared revision.
		if b.builder != nil && udf.Revision != 0 {
			routineCall, err := udf.GetRoutineCall()
			if err != nil {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "SQL routine is not executable: %v", err)
			}
			if err := b.builder.assignRoutineCallsite(routineCall); err != nil {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "%v", err)
			}
			if err := b.builder.recordRoutinePlanDependency(routineCall); err != nil {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "%v", err)
			}
		}
		// The body may never reference an argument, or a later rewrite may
		// remove the entire call. Preserve its sources before either happens.
		if b.builder != nil {
			if err := b.builder.retainSQLUDFSources(boundArgs); err != nil {
				return nil, err
			}
		}
		parserSQLMode := "PIPES_AS_CONCAT"
		if udf.SQLMode != nil {
			parserSQLMode = *udf.SQLMode
		}
		guardRemap := requiresUDFSourceValidation || b.builder != nil && len(b.builder.zeroScalarPrograms) > 0
		sql, udfArgs, err := b.expandSQLUdfArguments(udf.Body, boundArgs, parserSQLMode, guardRemap)
		if err != nil {
			return nil, err
		}
		restoreUdfArgs := b.pushSQLUdfArguments(udfArgs)
		defer restoreUdfArgs()
		substmts, bodyExpr, queryBody, err := function.ParseSQLUdfBody(b.GetContext(), sql, 1, parserSQLMode)
		if err != nil {
			return nil, err
		}
		defer func() {
			for _, stmt := range substmts {
				stmt.Free()
			}
		}()
		var valueQuery *tree.Select
		if returnValues != nil {
			// select e1, ..., eN: value k is column k of the body.
			if valueQuery, err = selectSQLUdfValue(b.GetContext(), name, substmts, queryBody, len(returnValues), valueIndex); err != nil {
				return nil, err
			}
			bound := validateBoundResult
			validateBoundResult = func(expr *plan.Expr) (*plan.Expr, error) {
				declared := returnValues[valueIndex].Type()
				if !makeTypeByPlan2Expr(expr).Eq(declared) {
					if expr, err = appendCastBeforeExpr(b.GetContext(), expr, makePlan2Type(&declared)); err != nil {
						return nil, err
					}
				}
				return bound(expr)
			}
		}
		var unused []*plan.Expr
		if requiresUDFSourceValidation || len(udfArgs) < len(boundArgs) {
			used := make(map[*plan.Expr]struct{}, len(udfArgs))
			for _, arg := range udfArgs {
				used[arg] = struct{}{}
				if !requiresUDFSourceValidation || !queryBody {
					continue
				}
				needsRemap, err := udfArgumentNeedsZeroScalarRemap(b.builder, arg)
				if err != nil {
					return nil, err
				}
				if needsRemap {
					return nil, moerr.NewNYI(b.GetContext(), "SQL UDF query body with a correlated scalar LIMIT 0 argument")
				}
			}
			for _, arg := range boundArgs {
				if _, ok := used[arg]; !ok {
					unused = append(unused, arg)
				}
			}
			if requiresUDFSourceValidation && len(unused) != 0 && b.builder.zeroScalarPolicy != zeroScalarDisabled {
				sources, err := collectUDFArgumentAuthorizationSources(b.builder, unused, nil)
				if err != nil {
					return nil, err
				}
				if err := b.builder.validateZeroScalarSpecialSources(sources); err != nil {
					return nil, err
				}
				if err := b.builder.retainZeroScalarAuthorizationSources(sources); err != nil {
					return nil, err
				}
				if len(sources) != 0 {
					b.builder.zeroScalarRetentionGeneration++
				}
			}
		}
		finishSQLCall := func(expr *plan.Expr) (*plan.Expr, error) {
			result, err := validateBoundResult(expr)
			if err != nil {
				return nil, err
			}
			_, project := b.impl.(*ProjectionBinder)
			if project && b.ctx != nil && b.ctx.discardSQLUDFProjection {
				// Keep diagnostics and dependencies, but don't let flattening
				// turn the discarded call's subqueries into executable joins.
				if err := b.builder.retainSQLUDFSources([]*plan.Expr{result}); err != nil {
					return nil, err
				}
				null := makePlan2NullConstExprWithType()
				null.Typ = result.Typ
				null.Typ.NotNullable = false
				return null, nil
			}
			return b.evaluateUnusedSQLUDFArgs(unused, result)
		}
		if valueBinder, ok := b.impl.(*DefaultBinder); ok && valueBinder.allowSubquery &&
			b.builder != nil && b.builder.valuesSubqueryBinding.rows != nil {
			// The caller's VALUES AST does not contain subqueries introduced by
			// a SQL UDF. Inspect the parsed expression as well as query bodies,
			// before either binder can create a relational branch. SQL spelling
			// and wrappers must not bypass the statement's admission boundary.
			if queryBody || valueExprContainsSubquery(bodyExpr) {
				return nil, moerr.NewNotSupported(b.GetContext(),
					"SQL UDF subqueries in INSERT VALUES are not supported; use an explicit scalar subquery")
			}
		}
		// The call arguments already belong to the caller. Only the SQL body
		// receives the UDF's persisted policy, including its child query binder.
		caller := b.sysCtx
		b.sysCtx = function.WithPersistedJSONDecimalBinding(
			function.WithPersistedRadixBinding(
				function.WithPersistedPowerBinding(caller, udf.LegacyPower),
				!udf.RadixMagnitude,
			),
			!udf.ExactJSONDecimal,
		)
		defer func() { b.sysCtx = caller }()
		if b.builder != nil && b.builder.compCtx != nil {
			cc := b.builder.compCtx
			previous := cc.GetContext()
			cc.SetContext(function.WithPersistedJSONDecimalBinding(
				function.WithPersistedRadixBinding(
					function.WithPersistedPowerBinding(previous, udf.LegacyPower),
					!udf.RadixMagnitude,
				),
				!udf.ExactJSONDecimal,
			))
			defer cc.SetContext(previous)
		}
		if !queryBody {
			expr, err := b.impl.BindExpr(bodyExpr, depth, false)
			if err != nil {
				return nil, err
			}
			return finishSQLCall(expr)
		}
		query := substmts[0]
		if valueQuery != nil {
			if scalar, ok := b.builder.sqlUdfValueScalar(valueQuery); ok {
				// select ek alone is ek: bind it in place, as an expression
				// body, so an aggregate or table function can call it.
				expr, err := b.impl.BindExpr(scalar, depth, false)
				if err != nil {
					return nil, err
				}
				return finishSQLCall(expr)
			}
			query = valueQuery
		}
		expr, err := b.impl.BindSubquery(tree.NewSubquery(query, false), false)
		if err != nil {
			return nil, err
		}
		return finishSQLCall(expr)
	case string(tree.PYTHON):
		expr, err := b.bindPythonUdf(udf, astArgs, depth, returnValues, valueIndex)
		if err != nil {
			return nil, err
		}
		return expr, nil
	case string(tree.STARLARK), string(tree.JQ), string(tree.C), string(tree.LIB):
		expr, err := b.bindScriptUdf(udf, boundArgs, returnValues, valueIndex)
		if err != nil {
			return nil, err
		}
		return validateBoundResult(expr)
	default:
		return nil, moerr.NewInvalidArg(b.GetContext(), "function language", udf.Language)
	}
}

func (builder *QueryBuilder) retainSQLUDFSources(args []*plan.Expr) error {
	for _, arg := range args {
		if !hasSubquery(arg) && arg.GetDependent() == nil {
			continue
		}
		sources, err := collectUDFArgumentAuthorizationSources(builder, args, nil)
		if err != nil {
			return err
		}
		return builder.retainZeroScalarAuthorizationSources(sources)
	}
	return nil
}

// Use a searched CASE with a total, non-null condition for each omitted
// argument. IS NULL always returns a boolean, even for a NULL input. Its
// IS NOT NULL test therefore demands the input without changing the body
// value, duplicating the body or casting unrelated argument types together.
func (b *baseBinder) evaluateUnusedSQLUDFArgs(args []*plan.Expr, body *plan.Expr) (*plan.Expr, error) {
	var guard *plan.Expr
	for _, arg := range args {
		if arg.GetLit() != nil || arg.GetCol() != nil || arg.GetCorr() != nil || arg.GetP() != nil {
			continue
		}
		if sub := arg.GetSub(); sub != nil && b.builder != nil && b.builder.scalarRootZeroNeedsDependent(sub) {
			continue
		}
		// A join would check cardinality even for rows that skip this call
		// or a conditional branch inside the argument itself.
		if hasSubquery(arg) {
			var err error
			arg, err = b.builder.bindGuardedSubqueries(arg, b.conditionalSQLUDFCall, guardedSubqueryScope{memo: make(map[int32]*plan.Expr)})
			if err != nil {
				return nil, err
			}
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
	result, err := BindFuncExprImplByPlanExpr(b.GetContext(), "case", []*plan.Expr{guard, body})
	if err != nil {
		return nil, err
	}
	// Binary provenance can be known at bind time (a literal) or arise at
	// execution (a parameter or user variable). Only transparent leaf values
	// need the internal overload.
	source := plan.GuardedValueSource(body)
	if source.GetLit().GetIsBin() || source.GetP() != nil || source.GetV() != nil {
		if err := RequirePersistedProtocolVersion(b.GetContext(), b.GetProcess(), defines.MORPCVersion135); err != nil {
			return nil, err
		}
		result.GetF().Func.Obj = function.EncodeOverloadID(function.CASE, plan.GuardedLiteralCaseOverload)
	}
	return result, nil
}

// expandSQLUdfArguments replaces each $n parameter with an identifier that is
// provably absent from the original UDF body. The identifier is resolved from
// sqlUdfArgs while the parsed body is bound, so a column argument keeps its
// outer-query identity even when an inner table exposes a column with the same
// name. Checking the entire body (including quotes and comments) is deliberately
// conservative: absence from the raw text guarantees that no user-authored
// identifier in the parsed tree can be captured by the marker.
func (b *baseBinder) expandSQLUdfArguments(sql string, args []*plan.Expr, sqlMode string, guardRemap bool) (string, map[string]*plan.Expr, error) {
	if len(args) == 0 {
		return sql, nil, nil
	}

	var callID uint64
	if b.builder != nil {
		b.builder.nextSQLUdfCallID++
		callID = b.builder.nextSQLUdfCallID
	}

	markers := make(map[string]*plan.Expr, len(args))
	markerByOrdinal := make(map[int]string, len(args))
	foldedBody := strings.ToLower(sql)
	var repeatedErr error
	markerForOrdinal := func(ordinal int) string {
		if name, ok := markerByOrdinal[ordinal]; ok {
			if guardRemap && repeatedErr == nil {
				needsRemap, err := udfArgumentNeedsZeroScalarRemap(b.builder, args[ordinal-1])
				if err != nil {
					repeatedErr = err
				} else if needsRemap {
					repeatedErr = moerr.NewNYI(b.GetContext(), "SQL UDF with a repeated correlated scalar LIMIT 0 argument")
				}
			}
			// Copies of a repeated argument refer to the same subquery plan.
			// Flatten each child only once before its bindings are remapped.
			if repeatedErr == nil && b.builder != nil && hasSubquery(args[ordinal-1]) {
				repeatedErr = plan.VisitExprTree(args[ordinal-1], func(e *plan.Expr) error {
					if e.GetSub() == nil || e.AuxId < 0 {
						return nil
					}
					id, err := b.allocateVolatileExprMemoID()
					if err == nil {
						e.AuxId = id
					}
					return err
				})
			}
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
	return rewritten, markers, repeatedErr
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
	previousToken := 0
	for {
		token, value := scanSQLToken(scanner, &previousToken)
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

// RewriteSQLUdfBodyPreservingArguments keeps bare positional parameters
// distinct from SQL identifiers while a caller parses and formats the body.
func RewriteSQLUdfBodyPreservingArguments(body, sqlMode, targetDatabase string, rewrite func(string) (string, error)) (string, error) {
	if !strings.Contains(body, "$") {
		return rewrite(body)
	}
	prefix := "__mo_clone_udf_arg_"
	lowerBody := strings.ToLower(body)
	lowerDatabase := strings.ToLower(targetDatabase)
	for i := 0; strings.Contains(lowerBody, prefix) || strings.Contains(lowerDatabase, prefix); i++ {
		prefix = fmt.Sprintf("__mo_clone_udf_arg_%d_", i)
	}
	markers := make(map[string]string)
	protected := replaceSQLUdfArgMarkers(body, math.MaxInt, sqlMode, func(ordinal int) string {
		digits := strconv.Itoa(ordinal)
		name := prefix + digits
		markers[name] = "$" + digits
		return "`" + name + "`"
	})
	rewritten, err := rewrite(protected)
	if err != nil || len(markers) == 0 {
		return rewritten, err
	}
	if rewritten == protected {
		return body, nil
	}
	scanner := mysqlparser.NewScannerWithSQLMode(dialect.MYSQL, rewritten, mysqlparser.ParseSQLModeFlags(sqlMode))
	defer mysqlparser.PutScanner(scanner)
	var result strings.Builder
	result.Grow(len(rewritten))
	written, previousToken := 0, 0
	for {
		token, name := scanSQLToken(scanner, &previousToken)
		if token == 0 || token == mysqlparser.LEX_ERROR {
			break
		}
		if original, ok := markers[name]; token == mysqlparser.QUOTE_ID && ok {
			// Generated names contain no escapes and the formatter quotes
			// each one with a single backtick on either side.
			start := scanner.Pos - len(name) - 2
			result.WriteString(rewritten[written:start])
			result.WriteString(original)
			written = scanner.Pos
		}
	}
	result.WriteString(rewritten[written:])
	return result.String(), nil
}

// SQLUdfBodyReferencesPower finds a possible POW call in the executable SQL.
// The invocation scanner distinguishes quoted identifiers, literal strings,
// and executable comments. Ambiguous identifier-plus-parenthesis syntax can
// retain a marker; failing to mark a real call would change its semantics.
func SQLUdfBodyReferencesPower(body, sqlMode string) bool {
	if !strings.Contains(strings.ToLower(body), "pow") {
		return false
	}
	scanner := mysqlparser.NewScannerWithSQLMode(dialect.MYSQL, body, mysqlparser.ParseSQLModeFlags(sqlMode))
	defer mysqlparser.PutScanner(scanner)
	previousToken := 0
	powerName := false
	started := false
	for {
		lastToken := previousToken
		token, name := scanSQLToken(scanner, &previousToken)
		switch token {
		case 0, mysqlparser.LEX_ERROR:
			return false
		case ';':
			// The binder consumes only the first nonempty statement.
			if !started {
				continue
			}
			return false
		case '(':
			if powerName {
				return true
			}
		}
		started = true
		// WITH [RECURSIVE] introduces a CTE declaration, whose leading
		// identifier can be followed by a parenthesized column list.
		powerName = token == mysqlparser.ID && lastToken != '.' && lastToken != mysqlparser.WITH && lastToken != mysqlparser.RECURSIVE &&
			(strings.EqualFold(name, "pow") || strings.EqualFold(name, "power"))
	}
}

// SQLBodyReferencesRadix conservatively detects SQL text that could own a
// radix DECIMAL cast. Marking an extra literal is harmless; missing one would
// make a new stored body rebind as a historical definition. Scan the complete
// body (including multi-statement procedures) with its authoring SQL mode.
func SQLBodyReferencesRadix(body, sqlMode string) bool {
	return sqlBodyReferencesRadix(body, sqlMode, false)
}

// SQLProcedureBodyReferencesRadix also covers dynamic PREPARE: the inner SQL
// may be quoted, computed, or supplied by a caller at runtime. The authoring
// policy must not depend on whether its text is visible to the outer scanner.
func SQLProcedureBodyReferencesRadix(body, sqlMode string) bool {
	return sqlBodyReferencesRadix(body, sqlMode, true)
}

func sqlBodyReferencesRadix(body, sqlMode string, allowPrepare bool) bool {
	scanner := mysqlparser.NewScannerWithSQLMode(dialect.MYSQL, body, mysqlparser.ParseSQLModeFlags(sqlMode))
	defer mysqlparser.PutScanner(scanner)
	previousToken := 0
	for {
		token, _ := scanSQLToken(scanner, &previousToken)
		switch token {
		case 0:
			return false
		case mysqlparser.HEXNUM, mysqlparser.BIT_LITERAL, mysqlparser.LEX_ERROR:
			return true
		case mysqlparser.PREPARE:
			if allowPrepare {
				return true
			}
		}
	}
}

// SQLBodyReferencesJSONDecimal conservatively detects SQL UDF text that could
// evaluate a JSON-to-DECIMAL conversion. Marking an extra routine is harmless;
// missing one would rebind a freshly authored body under the released policy.
func SQLBodyReferencesJSONDecimal(body, sqlMode string) bool {
	return sqlBodyReferencesJSONDecimal(body, sqlMode, false)
}

// SQLProcedureBodyReferencesJSONDecimal also covers DML/DDL targets (whose
// DECIMAL column types live only in the catalog) and dynamic PREPARE text.
func SQLProcedureBodyReferencesJSONDecimal(body, sqlMode string) bool {
	return sqlBodyReferencesJSONDecimal(body, sqlMode, true)
}

// SQLMayReplayDifferentJSONDecimalCast reports whether replaying retained
// prepared SQL text without its historical procedure policy could rebind a
// JSON-to-DECIMAL cast under exact semantics.
func SQLMayReplayDifferentJSONDecimalCast(body, sqlMode string) bool {
	return sqlBodyReferencesJSONDecimal(body, sqlMode, true)
}

func sqlBodyReferencesJSONDecimal(body, sqlMode string, allowDMLAndPrepare bool) bool {
	scanner := mysqlparser.NewScannerWithSQLMode(dialect.MYSQL, body, mysqlparser.ParseSQLModeFlags(sqlMode))
	defer mysqlparser.PutScanner(scanner)
	previousToken := 0
	for {
		token, name := scanSQLToken(scanner, &previousToken)
		switch token {
		case 0:
			return false
		case mysqlparser.DECIMAL, mysqlparser.NUMERIC,
			mysqlparser.JSON, mysqlparser.JSON_TABLE,
			mysqlparser.JSON_ARRAYAGG, mysqlparser.JSON_OBJECTAGG,
			mysqlparser.ARROW, mysqlparser.LONG_ARROW,
			mysqlparser.LEX_ERROR:
			return true
		case mysqlparser.ID:
			if strings.HasPrefix(strings.ToLower(name), "json_") {
				return true
			}
		case mysqlparser.INSERT, mysqlparser.UPDATE, mysqlparser.REPLACE,
			mysqlparser.MERGE, mysqlparser.LOAD, mysqlparser.CREATE,
			mysqlparser.ALTER, mysqlparser.PREPARE:
			if allowDMLAndPrepare {
				return true
			}
		}
	}
}

// SQLMayReplayDifferentRadixCast is the narrow migration guard for retained
// historical SQL. Only a syntax-owned HEX/BIT operand of a decimal CAST is
// interpreted differently by the new binder. Cover CAST, CONVERT and native
// :: syntax, including a parenthesized literal. A lexical error is unknown,
// so retain the source handle instead of guessing its replay semantics.
//
// This intentionally does not classify quoted strings, comments, a standalone
// radix value, or a cast of an ordinary value as a historical radix cast.
func SQLMayReplayDifferentRadixCast(body, sqlMode string) bool {
	scanner := mysqlparser.NewScannerWithSQLMode(dialect.MYSQL, body, mysqlparser.ParseSQLModeFlags(sqlMode))
	defer mysqlparser.PutScanner(scanner)
	// The historical coefficient denotes magnitude * 10^-scale,
	// while current binding denotes the magnitude itself. Their exact
	// values agree iff the scale or magnitude is zero. Require a valid
	// target and a nonempty literal (empty binary follows another path).
	// A nonzero magnitude also must fit the declared precision; otherwise
	// the two conversion/error policies need not be replay-equivalent.
	lossless := func(raw string, width, scale int) bool {
		if scale < 0 || width <= 0 || width > 65 || scale > width || len(raw) <= 2 {
			return false
		}
		base, limit := 16, 64
		if raw[1] == 'b' || raw[1] == 'B' {
			base, limit = 2, 256
		}
		digits := strings.TrimLeft(raw[2:], "0")
		if len(digits) > limit {
			return false
		}
		var magnitude big.Int
		if digits != "" {
			if _, ok := magnitude.SetString(digits, base); !ok {
				return false
			}
		}
		if magnitude.Sign() == 0 {
			return true
		}
		return scale == 0 && len(magnitude.String()) <= width
	}
	// Preserve lexical lookahead (including executable comments) in the
	// same token stream rather than indexing raw SQL around a token.
	type scannedToken struct {
		kind, previous int
		value          string
	}
	var lookahead *scannedToken
	previousToken := 0
	next := func() scannedToken {
		if lookahead != nil {
			t := *lookahead
			lookahead = nil
			return t
		}
		last := previousToken
		token, value := scanSQLToken(scanner, &previousToken)
		return scannedToken{kind: token, previous: last, value: value}
	}
	// Read exactly the DECIMAL target's optional length/scale grammar.
	// Its balanced parentheses do not alter the enclosing expression stack.
	decimalTarget := func(raw string) bool {
		width, scale := 10, 0
		t := next()
		if t.kind != '(' {
			lookahead = &t
			return lossless(raw, width, scale)
		}
		w := next()
		var err error
		if w.kind != mysqlparser.INTEGRAL {
			return false
		}
		width, err = strconv.Atoi(w.value)
		if err != nil {
			return false
		}
		t = next()
		if t.kind == ',' {
			n := next()
			if n.kind != mysqlparser.INTEGRAL {
				return false
			}
			scale, err = strconv.Atoi(n.value)
			if err != nil {
				return false
			}
			t = next()
		}
		return t.kind == ')' && lossless(raw, width, scale)
	}
	const (
		empty = iota
		radix
		other
	)
	type frame struct {
		kind, content int
		literal       string
	}
	var stack []frame
	note := func(content int, literal string) {
		if len(stack) == 0 {
			return
		}
		f := &stack[len(stack)-1]
		if f.content == empty {
			f.content = content
			f.literal = literal
		} else {
			f.content = other
			f.literal = ""
		}
	}
	operand, target := "", ""
	for {
		t := next()
		token, last := t.kind, t.previous
		switch token {
		case 0:
			return len(stack) != 0
		case mysqlparser.LEX_ERROR:
			return true
		}
		if target != "" && (token == mysqlparser.DECIMAL || token == mysqlparser.NUMERIC) {
			if !decimalTarget(target) {
				return true
			}
			target, operand = "", ""
			note(other, "")
			continue
		}
		target = ""
		switch token {
		case '(':
			stack = append(stack, frame{kind: last})
			operand = ""
		case ')':
			if len(stack) == 0 {
				return true // unknown syntax
			}
			f := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			operand = ""
			if f.content == radix && f.kind != mysqlparser.CAST && f.kind != mysqlparser.CONVERT && f.kind != mysqlparser.ID {
				operand = f.literal
				note(radix, operand)
			} else {
				note(other, "")
			}
		case mysqlparser.HEXNUM, mysqlparser.BIT_LITERAL:
			operand = ""
			if last != mysqlparser.UNDERSCORE_BINARY {
				operand = t.value
				note(radix, operand)
			} else {
				note(other, "")
			}
		case mysqlparser.AS, ',':
			if len(stack) > 0 {
				f := stack[len(stack)-1]
				if f.content == radix && ((token == mysqlparser.AS && f.kind == mysqlparser.CAST) ||
					(token == ',' && f.kind == mysqlparser.CONVERT)) {
					target = f.literal
				}
			}
			note(other, "")
			operand = ""
		case mysqlparser.TYPECAST:
			target = operand
			note(other, "")
			operand = ""
		default:
			note(other, "")
			operand = ""
		}
	}
}

// scanSQLToken keeps secondary SQL scans consistent with qualified identifiers.
func scanSQLToken(scanner *mysqlparser.Scanner, previousToken *int) (int, string) {
	var token int
	var value string
	if *previousToken == int('.') {
		token, value = scanner.ScanAfterDot()
	} else {
		token, value = scanner.Scan()
	}
	*previousToken = token
	return token, value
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
			expr, correlated := correlateSQLUdfArgument(arg, depth)
			if correlated {
				for inner := b.ctx; inner != nil && inner != ctx; inner = inner.parent {
					inner.isCorrelated = true
				}
			}
			return expr, true
		}
		// Preserve argument lookup even on a default-binder scope, while
		// declaration-only ancestors do not add a correlated query level.
		if ctx == b.ctx || ctx.binder != nil {
			depth++
		}
	}
	return nil, false
}

func correlateSQLUdfArgument(arg *plan.Expr, depth int32) (*plan.Expr, bool) {
	expr := DeepCopyExpr(arg)
	correlated := false

	var rewrite func(*plan.Expr)
	rewrite = func(current *plan.Expr) {
		if current == nil {
			return
		}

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
		case *plan.Expr_Lit:
			rewrite(item.Lit.Src)
		case *plan.Expr_F:
			for _, child := range item.F.Args {
				rewrite(child)
			}
		case *plan.Expr_W:
			rewrite(item.W.WindowFunc)
			for _, child := range item.W.PartitionBy {
				rewrite(child)
			}
			for _, orderBy := range item.W.OrderBy {
				if orderBy != nil {
					rewrite(orderBy.Expr)
				}
			}
			if item.W.Frame != nil {
				if item.W.Frame.Start != nil {
					rewrite(item.W.Frame.Start.Val)
				}
				if item.W.Frame.End != nil {
					rewrite(item.W.Frame.End.Val)
				}
			}
		case *plan.Expr_Sub:
			rewrite(item.Sub.Child)
		case *plan.Expr_List:
			for _, child := range item.List.List {
				rewrite(child)
			}
		}
	}

	rewrite(expr)
	return expr, correlated
}

// bindScriptUdf binds a Starlark or jq function call as a routine call: its
// arguments are the call's, cast to the declared types, and its RoutineCall
// carries the catalog body, which the expression executor binds to the
// language's registered runtime. The call keeps the id of the language's
// built-in (function.ScriptUdfFunctionID), so the planner sees what it saw
// before: an internal, volatile call. The revision enters the plan's routine
// dependencies, so a cached plan is rebuilt after REPLACE or DROP.
//
// For value valueIndex (0-based) of a multi-value function, returnValues, the
// call yields that value, and carries every value's type.
func (b *baseBinder) bindScriptUdf(udf *function.Udf, args []*plan.Expr, returnValues []function.ReturnValue, valueIndex int) (*plan.Expr, error) {
	ctx := b.GetContext()
	label := function.ScriptLanguageLabel(udf.Language)
	fid, name, err := function.ScriptUdfFunctionID(udf.Language)
	if err != nil {
		return nil, err
	}
	routineCall, err := udf.GetRoutineCall()
	if err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "%s routine is not executable: %v", label, err)
	}
	// A script call has no call site id: its runtime keeps no state per call
	// site, and two calls of one function on the same arguments stay the
	// same expression.
	if b.builder != nil {
		if err := b.builder.recordRoutinePlanDependency(routineCall); err != nil {
			return nil, moerr.NewInvalidInputf(ctx, "%v", err)
		}
	}
	argTypes := udf.GetArgsType()
	if len(argTypes) != len(args) {
		return nil, moerr.NewInvalidInputf(ctx, "%s routine expects %d arguments, got %d", label, len(argTypes), len(args))
	}
	callArgs := make([]*plan.Expr, len(args))
	for i, arg := range args {
		if !makeTypeByPlan2Expr(arg).Eq(argTypes[i]) {
			if arg, err = appendCastBeforeExpr(ctx, arg, makePlan2Type(&argTypes[i])); err != nil {
				return nil, err
			}
		}
		callArgs[i] = arg
	}
	retType := udf.GetRetType()
	if returnValues != nil {
		retType = returnValues[valueIndex].Type()
	}
	routineCall.ReturnType = makePlan2Type(&retType)
	expr := &plan.Expr{
		Typ: makePlan2Type(&retType),
		Expr: &plan.Expr_F{F: &plan.Function{
			Func:        &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0), ObjName: name},
			Args:        callArgs,
			RoutineCall: routineCall,
		}},
	}
	if returnValues == nil {
		return expr, nil
	}
	return selectFunctionValue(ctx, expr, returnValues, valueIndex)
}

// For value valueIndex (0-based) of a multi-value function, returnValues, the
// call yields that value, and carries every value's type.
func (b *baseBinder) bindPythonUdf(udf *function.Udf, astArgs []tree.Expr, depth int32, returnValues []function.ReturnValue, valueIndex int) (*plan.Expr, error) {
	if len(astArgs) != len(udf.GetArgsType()) {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "Python routine %s expects %d arguments, got %d", udf.Db, len(udf.GetArgsType()), len(astArgs))
	}
	args := make([]*Expr, len(astArgs))
	for idx, arg := range astArgs {
		expr, err := b.impl.BindExpr(arg, depth, false)
		if err != nil {
			return nil, err
		}
		args[idx] = expr
	}
	return b.bindPythonUdfCall(udf, args, returnValues, valueIndex)
}

// bindPythonUdfCall is bindPythonUdf of bound arguments.
func (b *baseBinder) bindPythonUdfCall(udf *function.Udf, args []*Expr, returnValues []function.ReturnValue, valueIndex int) (*plan.Expr, error) {
	if len(args) != len(udf.GetArgsType()) {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "Python routine %s expects %d arguments, got %d", udf.Db, len(udf.GetArgsType()), len(args))
	}
	var err error
	for idx, expr := range args {
		required := udf.GetArgsType()[idx]
		actual := makeTypeByPlan2Expr(expr)
		if !actual.Eq(required) {
			canCast, _ := function.PythonUdfArgTypeMatch([]types.Type{actual}, []types.Type{required})
			if !canCast {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "Python routine argument %d has type %s, expected %s", idx+1, actual.String(), required.String())
			}
			expr, err = appendCastBeforeExpr(b.GetContext(), expr, makePlan2Type(&required))
			if err != nil {
				return nil, err
			}
		}
		args[idx] = expr
	}
	// Execution identity is intentionally absent from the persisted plan. A
	// prepared plan can be executed many times; the physical evaluator creates
	// a fresh statement fence from the current process/query identity.
	routineCall, err := udf.GetRoutineCall()
	if err != nil {
		// RETURNING has its own semantic prohibition for external routines.
		// Preserve that deterministic SQL diagnostic even when a test or a
		// partially upgraded catalog supplies a Python descriptor without the
		// executable identity that the normal path requires.
		if b.builder != nil && b.builder.bindingReturningProjection &&
			strings.Contains(err.Error(), "stable catalog identity") {
			return nil, returningNotSupported(b.builder, "external UDF in RETURNING expression")
		}
		return nil, moerr.NewInvalidInputf(b.GetContext(), "Python routine is not executable: %v", err)
	}
	if b.builder != nil {
		if err := b.builder.assignRoutineCallsite(routineCall); err != nil {
			return nil, moerr.NewInvalidInputf(b.GetContext(), "%v", err)
		}
		if err := b.builder.recordRoutinePlanDependency(routineCall); err != nil {
			return nil, moerr.NewInvalidInputf(b.GetContext(), "%v", err)
		}
	}
	retType := udf.GetRetPlanType()
	if returnValues != nil {
		selected := returnValues[valueIndex].Type()
		selectedType := makePlan2Type(&selected)
		retType = &selectedType
		routineCall.ReturnType = *DeepCopyType(retType)
	}
	expr := &plan.Expr{
		Typ: *retType,
		Expr: &plan.Expr_F{F: &plan.Function{
			Func:        &plan.ObjectRef{Obj: function.EncodeOverloadID(function.PYTHON_UDF, 0), ObjName: "python_user_defined_function"},
			Args:        args,
			RoutineCall: routineCall,
		}},
	}
	if returnValues == nil {
		return expr, nil
	}
	return selectFunctionValue(b.GetContext(), expr, returnValues, valueIndex)
}

func isFindInSetName(name string) bool {
	return strings.EqualFold(name, "find_in_set") || strings.EqualFold(name, "findinset")
}

func rewriteFindInSetStoredOperand(args []*Expr) ([]*Expr, bool) {
	if len(args) != 2 || args[1] == nil {
		return args, false
	}

	var (
		bitmap     *Expr
		storageTyp *plan.Type
	)
	if isSetDisplayValueExpr(args[1]) {
		fn := args[1].GetF()
		if len(fn.Args) != 2 || fn.Args[1] == nil || !isSetPlanType(&fn.Args[1].Typ) {
			return args, false
		}
		storageTyp = DeepCopyType(&fn.Args[1].Typ)
		var ok bool
		bitmap, ok = storedSetBitmapExpr(args[1])
		if !ok {
			return args, false
		}
	} else if isSetPlanType(&args[1].Typ) {
		storageTyp = DeepCopyType(&args[1].Typ)
		bitmap = DeepCopyExpr(args[1])
		bitmap.Typ.Enumvalues = ""
	} else {
		return args, false
	}

	rewritten := make([]*Expr, 0, 3)
	rewritten = append(rewritten, args[0], bitmap)
	rewritten = append(rewritten, makePlan2StringConstExprWithType(storageTyp.Enumvalues))
	return rewritten, true
}

// rewriteFindInSetSetProvenance converts a visible SET value that crossed a
// query boundary back to its stored bitmap before FIND_IN_SET is bound.  A
// direct SET column is handled structurally by bindFuncExprImplByPlanExpr;
// this path is for derived tables/views, whose output is a VARCHAR ColRef but
// whose BindContext still records the source SET definition.
func rewriteFindInSetSetProvenance(
	ctx context.Context, builder *QueryBuilder, bindCtx *BindContext, args []*Expr,
) ([]*Expr, bool, error) {
	if bindCtx == nil || len(args) != 2 || args[1] == nil || isSetDisplayValueExpr(args[1]) {
		return args, false, nil
	}

	storageType := bindCtx.mysqlSpecialOrderTypeForExpr(args[1])
	if !isSetPlanType(storageType) {
		return args, false, nil
	}
	if bindCtx.mysqlSpecialCanonicalTypeForExpr(args[1]) != nil {
		bitmap, err := makeCanonicalSetValue(ctx, args[1], storageType)
		if err != nil {
			return nil, false, err
		}
		return []*Expr{args[0], bitmap, makePlan2StringConstExprWithType(storageType.Enumvalues)}, true, nil
	}
	if builder != nil && setTypeHasEmptyMember(storageType) {
		if bitmap, ok := builder.materializeProjectedSetBitmap(args[1], nil); ok {
			rewritten := make([]*Expr, 0, 3)
			rewritten = append(rewritten, args[0], bitmap)
			rewritten = append(rewritten, makePlan2StringConstExprWithType(storageType.Enumvalues))
			return rewritten, true, nil
		}
	}

	_, valueToIndex, _, err := mysqlSpecialTypeFuncNames(storageType)
	if err != nil {
		return nil, false, err
	}
	bitmap, err := BindFuncExprImplByPlanExpr(ctx, valueToIndex, []*Expr{
		makePlan2StringConstExprWithType(storageType.Enumvalues),
		DeepCopyExpr(args[1]),
	})
	if err != nil {
		return nil, false, err
	}
	// This is an ordinary physical bitmap inside the hidden overload.  Do not
	// let a later SET-aware assignment/cast treat it as a display value again.
	bitmap.Typ.Enumvalues = ""

	rewritten := make([]*Expr, 0, 3)
	rewritten = append(rewritten, args[0], bitmap)
	rewritten = append(rewritten, makePlan2StringConstExprWithType(storageType.Enumvalues))
	return rewritten, true, nil
}

// Children were already bound; only the temporal call itself and casts added
// by the current overload resolver need a warning-free materialization proof.
func foldTemporalTextConstant(proc *process.Process, expr *Expr) *Expr {
	// The enclosing integer consumer has not bound yet. Preserve an explicit
	// temporal CAST's value owner through IF/CASE argument binding; ordinary
	// optimizer folding can run after its integer policy has been lowered.
	if temporalIntegerSource(expr) && isExplicitPreparedCast(expr) {
		return expr
	}
	return materializeTemporalTextConstant(proc, expr)
}

// materializeTemporalTextConstant keeps expr when folding fails or would warn.
func materializeTemporalTextConstant(proc *process.Process, expr *Expr) *Expr {
	if !function.IsTemporalTextDiagnosticCall(expr) {
		return expr
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(expr), proc, false, true)
	if err != nil || folded == nil {
		return expr
	}
	return folded
}

func bindFuncExprAndConstFold(ctx context.Context, proc *process.Process, name string, args []*Expr) (*plan.Expr, error) {
	return bindFuncExprAndConstFoldInternal(ctx, proc, name, args, true, false, nil)
}

func bindBoundFuncExprAndConstFoldWithObserver(
	ctx context.Context,
	proc *process.Process,
	name string,
	args []*Expr,
	observer func(*plan.Expr) error,
) (*plan.Expr, error) {
	return bindFuncExprAndConstFoldInternal(ctx, proc, name, args, false, false, observer)
}

func bindBoundFuncExprAndConstFoldWithInternalFunctionArgs(
	ctx context.Context, proc *process.Process, name string, args []*Expr,
) (*plan.Expr, error) {
	return bindFuncExprAndConstFoldInternal(ctx, proc, name, args, false, true, nil)
}

func bindFuncExprAndConstFoldInternal(
	ctx context.Context,
	proc *process.Process,
	name string,
	args []*Expr,
	descendFunctions bool,
	allowInternalFunctionArgs bool,
	observer func(*plan.Expr) error,
) (*plan.Expr, error) {
	return bindFuncExprAndConstFoldWithNumericInOperand(
		ctx, proc, name, args, descendFunctions, allowInternalFunctionArgs, observer, nil)
}

func bindFuncExprAndConstFoldWithNumericInOperand(
	ctx context.Context,
	proc *process.Process,
	name string,
	args []*Expr,
	descendFunctions bool,
	allowInternalFunctionArgs bool,
	observer func(*plan.Expr) error,
	numericInLeft *Expr,
) (*plan.Expr, error) {
	if err := validateJSONSearchEscape(ctx, proc, name, args); err != nil {
		return nil, err
	}
	// The two comparison folders run ConstantFold on non-literal constant
	// operands before the resolver, and a constant expression of a stored
	// definition can wrap a side-effect builtin (CAST(enable_fault_injection()
	// AS CHAR) against a DECIMAL column passes the string-type guard, the
	// numeric cast the float guard): under the publication binding marker no
	// operand executes. Skipping the folds keeps overload selection intact
	// for everything binding can observe: each folder returns an expression
	// of the input type (the float folder requires the folded type to equal
	// the candidate's, the decimal-string folder requires the folded literal
	// to stay a MySQL string), so the overload resolver sees the same
	// argument types and picks the same overload; only the value
	// materialization is left to the subscriber's own compile, which
	// executes these folders as usual.
	if !defines.IsNoEvaluationViewBinding(ctx) {
		foldFloatComparisonConstants(proc, name, args)
		if err := foldDecimalStringComparisonConstants(ctx, proc, name, args); err != nil {
			return nil, err
		}
	}
	// Geometry SRID arguments are the one fold-backed consumer whose shape
	// the marker's early return below visibly changes: the decode behind
	// this call needs a constant integer, an ordinary build folds constant
	// expressions to that literal during the nested binding of the
	// argument, and the marked probe must meet the same literal or a valid
	// stored definition is misclassified as broken. The guarded fold executes
	// nothing beyond the literal arithmetic of the ordinary fold switch's
	// own operator set, so the marker's no-evaluation contract keeps
	// covering every other function of the definition.
	foldGeometrySRIDConstArg(proc, name, args)
	retExpr, err := bindFuncExprImplByPlanExpr(
		ctx, proc, name, args, descendFunctions, nil, nil, allowInternalFunctionArgs, numericInLeft)
	if err != nil {
		return nil, err
	}
	// String-length source inference runs after the resolver and evaluates
	// the length argument of the left/right/repeat/lpad/rpad/substring
	// family through EvaluateConstantExpression, so a constant length of a
	// stored definition can wrap a side-effect builtin (LEFT('abc',
	// CAST(enable_fault_injection() AS SIGNED)) executes the builtin at bind
	// time). Under the publication binding marker no length executes, and
	// skipping the inference leaves every contract observable at binding
	// unchanged: the annotation is additive metadata (it writes the
	// PreparedNumeric.StringDomainSource witness of the output expression and
	// never mutates the expression's own type), so overload selection, the
	// bound types and the binding verdict are exactly what an unmarked build
	// starts from, and the subscriber's ordinary compile infers and folds as
	// usual.
	if !defines.IsNoEvaluationViewBinding(ctx) {
		annotateStringLengthSource(retExpr, proc)
	}
	if observer != nil {
		if err := observer(retExpr); err != nil {
			return nil, err
		}
	}

	if defines.IsNoEvaluationViewBinding(ctx) {
		// Publication scope validation binds the persisted metadata of an
		// existing view and must not evaluate any expression of it: the fold
		// stages behind this switch - the executor-backed comparison folders
		// before the resolver, and the string-length inference after it - are
		// skipped under that marker. Every existing definition was fully
		// validated when it was created, the folders cannot change an
		// argument's type (see above), the skipped inference writes only
		// additive witness metadata, and the fold-backed checks here depend
		// only on literal forms that schema drift can not change, so binding
		// alone remains the probe's complete and faithful answer.
		return retExpr, nil
	}

	switch retExpr.GetF().GetFunc().GetObjName() {
	case "regexp_instr":
		if args := retExpr.GetF().Args; len(args) >= 5 {
			if err := validateRegexpInstrReturnOption(ctx, proc, args[4]); err != nil {
				return nil, err
			}
		}

	case "ntile":
		// The bucket count is execution configuration. Keep prepared parameters
		// intact, but reject expressions whose value can vary with the input row.
		args := retExpr.GetF().Args
		if len(args) != 1 || !function.IsRuntimeConstant(args[0]) {
			return nil, moerr.NewWrongArguments(ctx, "ntile")
		}

	case "nth_value":
		if err := validateNthValueArgs(ctx, proc, retExpr.GetF().Args); err != nil {
			return nil, err
		}

	case "+", "-", "*", "/", "div", "%", "mod", "unary_minus", "unary_plus", "unary_tilde", "cast", "serial", "serial_full":
		if proc != nil {
			tmpexpr, _ := foldBoundConstant(ctx, DeepCopyExpr(retExpr), proc)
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
		if proc == nil {
			goto between_fallback
		}
		// The between kernel has no vector implementation; vectors bind as >= and <=.
		if types.T(retExpr.GetF().Args[0].Typ.Id).IsArray() {
			goto between_fallback
		}

		fnArgs := retExpr.GetF().Args

		arg1, err := foldBoundConstant(ctx, fnArgs[1], proc)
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

		arg2, err := foldBoundConstant(ctx, fnArgs[2], proc)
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

		// Only static bounds can establish their order at bind time. A
		// throwaway comparison of markers cannot fold and must not add a
		// value dependency to an otherwise reusable closed range.
		if !containsDynamicParam(arg1) && !containsDynamicParam(arg2) {
			rangeCheckFn, _ := BindFuncExprImplByPlanExpr(ctx, "<=", []*plan.Expr{arg1, arg2})
			rangeCheckRes, _ := foldBoundConstant(ctx, rangeCheckFn, proc)
			rangeCheckVal := rangeCheckRes.GetLit()
			if rangeCheckVal == nil || !rangeCheckVal.GetBval() {
				goto between_fallback
			}
		}

		// The final fold can fail (e.g. '1.5' BETWEEN 1 AND 20 casts the
		// string operand to INT). Surface the error like the >=/<= form does;
		// discarding it would bind a nil expression.
		retExpr, err = foldBoundConstant(ctx, retExpr, proc)
		if err != nil {
			return nil, err
		}

	case "in_range":
		if proc == nil {
			return nil, moerr.NewInvalidInput(ctx, "can't use in_range without proc")
		}

		fnArgs := retExpr.GetF().Args

		arg3, err := foldBoundConstant(ctx, fnArgs[3], proc)
		if err != nil {
			return nil, err
		}
		fnArgs[3] = arg3

		flagLit := arg3.GetLit()
		if arg3.Typ.Id != int32(types.T_uint8) || flagLit == nil {
			return nil, moerr.NewInvalidInput(ctx, "4th argument of in_range must be unsigned tinyint literal")
		}
		flag := flagLit.GetU8Val()

		arg1, err := foldBoundConstant(ctx, fnArgs[1], proc)
		if err != nil {
			return nil, err
		}
		fnArgs[1] = arg1

		// DECIMAL256 constants can remain executable casts because scalar
		// Literal has no DECIMAL256 representation. Check constancy rather
		// than requiring one particular folded representation.
		if arg1.Typ.Id == int32(types.T_any) || !function.IsConstant(arg1, false) {
			return nil, moerr.NewInvalidInput(ctx, "2nd argument of in_range must be constant")
		}

		arg2, err := foldBoundConstant(ctx, fnArgs[2], proc)
		if err != nil {
			return nil, err
		}
		fnArgs[2] = arg2

		if arg2.Typ.Id == int32(types.T_any) || !function.IsConstant(arg2, false) {
			return nil, moerr.NewInvalidInput(ctx, "3rd argument of in_range must be constant")
		}

		fnName := "<="
		if flag != 0 {
			fnName = "<"
		}
		rangeCheckFn, _ := BindFuncExprImplByPlanExpr(ctx, fnName, []*plan.Expr{arg1, arg2})
		rangeCheckRes, _ := foldBoundConstant(ctx, rangeCheckFn, proc)
		rangeCheckVal := rangeCheckRes.GetLit()
		if rangeCheckVal == nil {
			return nil, moerr.NewInvalidInput(ctx, "2nd and 3rd arguments not comparable")
		}
		if !rangeCheckVal.GetBval() {
			retExpr = DeepCopyExpr(kAlwaysFalseExpr)
		} else {
			retExpr, _ = foldBoundConstant(ctx, retExpr, proc)
		}
	}

	return retExpr, nil

between_fallback:
	expanded, err := bindBetweenAsComparisons(ctx, retExpr.GetF().Args)
	if err != nil {
		return nil, err
	}
	return foldBoundConstant(ctx, expanded, proc)
}

// MySQL checks a constant return option even when no rows reach the matcher.
// Probe the bound integer conversion without folding away runtime diagnostics.
func validateRegexpInstrReturnOption(ctx context.Context, proc *process.Process, option *Expr) error {
	if lit := option.GetLit(); lit != nil {
		if !lit.Isnull && !function.ValidRegexpInstrReturnOption(lit.GetI64Val()) {
			return moerr.NewRegexpReturnOptionError(ctx)
		}
		return nil
	}
	if proc == nil || !function.IsConstantArgument(option) {
		return nil
	}

	proc = processForBoundExpr(ctx, option, proc)
	vec, free, _, err := rule.EvaluateConstantExpression(proc, option, batch.EmptyForConstFoldBatch)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) && integerArgumentConversionOverflow(proc, option) {
			return moerr.NewRegexpReturnOptionError(ctx)
		}
		return err
	}
	defer free()
	if vec != nil && vec.Length() == 1 && !vec.IsNull(0) &&
		!function.ValidRegexpInstrReturnOption(vector.GetFixedAtWithTypeCheck[int64](vec, 0)) {
		return moerr.NewRegexpReturnOptionError(ctx)
	}
	return nil
}

// validateNthValueArgs enforces MySQL's bind-time contract for NTH_VALUE:
// the offset must be a constant positive integer, positional parameter, or
// direct user variable. Folding first keeps valid constant expressions, such
// as 1 + 1, compatible with MySQL. Dynamic values are checked at execution.
func validateNthValueArgs(ctx context.Context, proc *process.Process, args []*plan.Expr) error {
	if len(args) != 2 {
		return moerr.NewWrongArguments(ctx, "nth_value")
	}

	if variable := args[1].GetV(); isDirectDynamicParam(args[1]) ||
		(variable != nil && !variable.System) {
		// Keep the dynamic source intact so execution can validate its type and
		// value after binding. A dynamic NULL is handled as a NULL result.
		return nil
	}
	if lit := args[1].GetLit(); lit != nil && lit.Isnull && lit.GetSrc().GetP() != nil {
		// Execute-time materialization retains marker provenance for a dynamic
		// NULL. A literal NULL in the original SQL has no such source and is
		// still rejected below.
		return nil
	}
	if proc == nil {
		return moerr.NewWrongArguments(ctx, "nth_value")
	}

	offset, err := foldBoundConstant(ctx, args[1], proc)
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
	if percentile == nil || isNullExpr(percentile) ||
		!IsPercentileConfigExpr(percentile) {
		return moerr.NewInvalidInput(ctx,
			"percentile argument of approx_percentile must be a non-null constant or parameter")
	}
	return nil
}

// validateVectorMatmulArgs requires the topk, queries and options arguments of
// vector_matmul to be non-null constants, parameters or variables.
func validateVectorMatmulArgs(ctx context.Context, args []*Expr) error {
	if len(args) == 2 {
		// The data arguments: the binder took the configuration out.
		return nil
	}
	if len(args) != 4 && len(args) != 5 {
		return moerr.NewInvalidInputf(ctx, "vector_matmul requires 4 or 5 arguments, got %d", len(args))
	}
	for _, i := range VectorMatmulConfigArgs(len(args)) {
		arg := args[i]
		if arg == nil || isNullExpr(arg) || !IsVectorMatmulConfigExpr(arg) {
			return moerr.NewInvalidInput(ctx,
				"topk, queries and options arguments of vector_matmul must be non-null constants, parameters or variables")
		}
	}
	return nil
}

// VectorMatmulConfigArgs returns the positions of vector_matmul's configuration
// arguments for a call with n arguments.
func VectorMatmulConfigArgs(n int) []int {
	if n == 5 {
		return []int{0, 3, 4}
	}
	return []int{0, 3}
}

// IsVectorMatmulConfigExpr reports whether expr can be evaluated without an input row,
// to the same value wherever it is evaluated: a constant, a prepared parameter, a variable,
// or a function over them that is neither volatile nor real-time related.
func IsVectorMatmulConfigExpr(expr *Expr) bool {
	if expr == nil {
		return false
	}
	if function.IsConstant(expr, false) {
		return true
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_P, *plan.Expr_V, *plan.Expr_T:
		return true
	case *plan.Expr_F:
		// a cast or other function over parameters, e.g. CAST(? AS BIGINT)
		if e.F == nil || e.F.Func == nil {
			return false
		}
		f, ok := function.GetFunctionByIdWithoutError(e.F.Func.GetObj())
		if !ok || f.IsVolatile() || f.IsRealTimeRelated() {
			return false
		}
		for _, arg := range e.F.Args {
			if !IsVectorMatmulConfigExpr(arg) {
				return false
			}
		}
		return true
	}
	return false
}

// validateOrderedPercentileArgs enforces the scalar MVP contract for the
// ordered-set percentile aggregates. The aggregate executor consumes the
// percentile as compile-time configuration, while the first argument is the
// value expression ordered by WITHIN GROUP.
func validateOrderedPercentileArgs(ctx context.Context, name string, args []*Expr) error {
	if len(args) == 1 {
		// The data argument: the binder took the percentile out.
		return nil
	}
	if len(args) != 2 {
		return moerr.NewInvalidInputf(ctx, "%s requires a value and a percentile argument", name)
	}
	percentile := args[1]
	if percentile == nil || isNullExpr(percentile) ||
		!IsPercentileConfigExpr(percentile) {
		return moerr.NewInvalidInputf(ctx,
			"percentile argument of %s must be a non-null constant or parameter", name)
	}
	return nil
}

// validateQuantileExactWeightedArgs enforces the flat three-argument contract
// of quantileExactWeighted: [value, weight, level]. The level is stripped into
// execution-invariant aggregate configuration exactly like the ordered-set
// percentiles' percentile argument; the value and weight remain row arguments.
func validateQuantileExactWeightedArgs(ctx context.Context, name string, args []*Expr) error {
	if len(args) == 2 {
		// The data arguments: the binder took the level out.
		return nil
	}
	if len(args) != 3 {
		return moerr.NewInvalidInputf(ctx,
			"%s requires a value, a weight, and a level argument", name)
	}
	level := args[2]
	if level == nil || isNullExpr(level) || !IsPercentileConfigExpr(level) {
		return moerr.NewInvalidInputf(ctx,
			"level argument of %s must be a non-null constant or parameter in [0,1]", name)
	}
	return nil
}

// IsPercentileConfigExpr reports whether expr can be evaluated without an
// input row and is safe to use as execution-invariant percentile
// configuration. Existing foldable constants remain supported. Prepared
// expressions deliberately admit only numeric literals, markers, arithmetic,
// and numeric casts; this excludes columns, variables, subqueries, and
// unrelated or volatile functions from aggregate configuration.
func IsPercentileConfigExpr(expr *Expr) bool {
	if expr == nil {
		return false
	}
	if function.IsFoldCandidate(expr, false) {
		return true
	}
	return isPreparedPercentileExpr(expr)
}

func isPreparedPercentileExpr(expr *Expr) bool {
	if expr == nil {
		return false
	}
	switch value := expr.Expr.(type) {
	case *plan.Expr_P:
		return true
	case *plan.Expr_Lit:
		return !value.Lit.GetIsnull() && makeTypeByPlan2Expr(expr).IsNumeric()
	case *plan.Expr_Vec:
		return rule.IsDecimal256ScalarConstant(expr)
	case *plan.Expr_F:
		if value.F == nil || value.F.Func == nil || !makeTypeByPlan2Expr(expr).IsNumeric() {
			return false
		}
		functionID, _ := function.DecodeOverloadID(value.F.Func.GetObj())
		switch functionID {
		case function.CAST:
			return len(value.F.Args) == 2 && isPreparedPercentileExpr(value.F.Args[0]) &&
				value.F.Args[1].GetT() != nil
		case function.UNARY_PLUS, function.UNARY_MINUS:
			return len(value.F.Args) == 1 && isPreparedPercentileExpr(value.F.Args[0])
		case function.PLUS, function.MINUS, function.MULTI, function.DIV,
			function.INTEGER_DIV, function.MOD:
			if len(value.F.Args) != 2 {
				return false
			}
			return isPreparedPercentileExpr(value.F.Args[0]) &&
				isPreparedPercentileExpr(value.F.Args[1])
		}
	}
	return false
}

// normalizePercentileParam gives an untyped prepared marker expression a
// numeric type accepted by the target percentile overload. Preserve supported
// numeric expression types so exact DECIMAL configuration reaches range
// validation and the rational percentile codec without FLOAT64 rounding.
func normalizePercentileParam(ctx context.Context, name string, args []*Expr) error {
	if strings.EqualFold(name, NameQuantileExactWeighted) {
		if len(args) != 3 || !isPreparedPercentileExpr(args[2]) ||
			function.IsConstant(args[2], false) {
			return nil
		}
		if percentileParamTypeSupported(name, makeTypeByPlan2Expr(args[2])) {
			return nil
		}
		floatType := types.T_float64.ToType()
		level, err := appendCastBeforeExpr(ctx, args[2], makePlan2Type(&floatType))
		if err != nil {
			return err
		}
		args[2] = level
		return nil
	}
	if (name != NameApproxPercentile && name != NamePercentileCont && name != NamePercentileDisc) ||
		len(args) != 2 || !isPreparedPercentileExpr(args[1]) || function.IsConstant(args[1], false) {
		return nil
	}
	if percentileParamTypeSupported(name, makeTypeByPlan2Expr(args[1])) {
		return nil
	}

	floatType := types.T_float64.ToType()
	percentile, err := appendCastBeforeExpr(ctx, args[1], makePlan2Type(&floatType))
	if err != nil {
		return err
	}
	args[1] = percentile
	return nil
}

func percentileParamTypeSupported(name string, typ types.Type) bool {
	if name == NameApproxPercentile {
		switch typ.Oid {
		case types.T_int32, types.T_int64, types.T_float32, types.T_float64,
			types.T_decimal64, types.T_decimal128:
			return true
		default:
			return false
		}
	}
	return typ.IsNumeric() && typ.Oid != types.T_decimal256
}

// Lists without a common exact type retain the existing REAL coercion for
// numeric/text pairs. A singleton follows the scalar comparison rules.
func bindMixedInListComparison(
	ctx context.Context,
	operator string,
	left, right *Expr,
	exactSingleComparison bool,
) (*plan.Expr, error) {
	operands := []*Expr{left, right}
	if exactSingleComparison {
		if err := normalizeDecimalStringLiteralComparisonArgs(ctx, operator, operands); err != nil {
			return nil, err
		}
	}
	left, right = operands[0], operands[1]
	// Use the stored ordinal or bitmap only when the display call describes
	// its own storage domain. Explicit conversions may have a different or
	// nullable member definition that the comparison must preserve.
	if isNumericInCandidate(right) && validMySQLSpecialDisplayCall(left.GetF()) {
		if raw, ok := storedMySQLSpecialTypeExpr(left); ok {
			left = raw
		}
	}
	leftType := makeTypeByPlan2Expr(left)
	rightType := makeTypeByPlan2Expr(right)
	stringLeftNumericRight := leftType.Oid.IsMySQLString() && (rightType.IsNumeric() || rightType.Oid == types.T_bool)
	numericLeftStringRight := rightType.Oid.IsMySQLString() && (leftType.IsNumeric() || leftType.Oid == types.T_bool)
	_, directStringRight := decimalStringLiteralValue(right)
	// a bf16/float16/float8/float4 operand binds as a single comparison, which rounds a
	// numeral text literal to the column type
	if leftType.Oid.IsLowPrecisionFloat() {
		numericLeftStringRight = false
	}
	if stringLeftNumericRight || (!exactSingleComparison && numericLeftStringRight && directStringRight) {
		targetType := types.T_float64.ToType()
		operands = []*Expr{left, right}
		for i := range operands {
			var err error
			operands[i], err = appendCastBeforeExpr(ctx, operands[i], makePlan2Type(&targetType))
			if err != nil {
				return nil, err
			}
		}
		left, right = operands[0], operands[1]
	}
	operands = []*Expr{left, right}
	return BindFuncExprImplByPlanExpr(ctx, operator, operands)
}

// preparedRegexpStringDomainCheckModes identifies operands whose string domain
// is owned by the current EXECUTE rather than by the prepared plan. Keep this
// expression-aware: parameter markers are represented as TEXT while cached,
// so their Type alone cannot distinguish them from a statically text value.
func preparedRegexpStringDomainCheckModes(
	name string, args []*Expr,
) []function.StringDomainCheckMode {
	stringOperands := preparedRegexpCompatibilityStringOperandCount(name, len(args))
	if stringOperands == 0 {
		return nil
	}

	var modes []function.StringDomainCheckMode
	for i := 0; i < stringOperands; i++ {
		arg := args[i]
		if arg == nil || !preparedExprStringDomainDependsOnRuntime(arg) || isExplicitPreparedCast(arg) {
			continue
		}
		if modes == nil {
			modes = make([]function.StringDomainCheckMode, len(args))
		}
		modes[i] = function.StringDomainCheckDeferred
	}
	return modes
}

func (b *baseBinder) markPreparedStringDomainSubquerySources(name string, args []*Expr) {
	stringOperands := preparedRegexpCompatibilityStringOperandCount(name, len(args))
	for i := 0; i < stringOperands; i++ {
		b.markPreparedStringDomainSubquerySource(args[i], make(map[[2]int32]struct{}))
	}
}

// annotateStringDomainSources retains the source expression for a derived
// column whenever that source can carry a runtime string-domain override.
// Physical table columns remain represented by their declared type; derived
// projections need their expression lineage because control-flow common types
// may be binary-shaped even when a selected row is text.
func (b *baseBinder) annotateStringDomainSources(args []*Expr) {
	visited := make(map[[2]int32]struct{})
	memo := make(map[[2]int32]*Expr)
	for _, arg := range args {
		b.annotateStringDomainSource(arg, visited, memo)
	}
}

func (b *baseBinder) annotateStringDomainSource(
	expr *Expr,
	visited map[[2]int32]struct{},
	memo map[[2]int32]*Expr,
) {
	if expr == nil {
		return
	}
	if col := expr.GetCol(); col != nil {
		if b.builder == nil || b.builder.qry == nil {
			return
		}
		var source *Expr
		if b.ctx != nil && (col.RelPos == b.ctx.groupTag || col.RelPos == b.ctx.aggregateTag || col.RelPos == b.ctx.windowTag) {
			source = b.pendingColumnSource(col)
		} else {
			nodeID, ok := b.builder.tag2NodeID[col.RelPos]
			if !ok || nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) {
				return
			}
			node := b.builder.qry.Nodes[nodeID]
			if node == nil || col.ColPos < 0 {
				return
			}
			outputs := node.ProjectList
			if node.NodeType == plan.Node_AGG && len(node.BindingTags) > 0 {
				if col.RelPos == node.BindingTags[0] {
					outputs = node.GroupBy
				} else if len(node.BindingTags) > 1 && col.RelPos == node.BindingTags[1] {
					outputs = node.AggList
				}
			}
			if node.NodeType == plan.Node_WINDOW && node.WindowIdx == col.ColPos && len(node.WinSpecList) > 0 {
				source = node.WinSpecList[0].GetW().GetWindowFunc()
			} else {
				if int(col.ColPos) >= len(outputs) {
					return
				}
				source = outputs[col.ColPos]
			}
		}
		if fn := source.GetF(); IsBuiltinFunction(fn, function.MAX, function.MIN) && len(fn.Args) == 1 {
			// MIN/MAX preserve the selected input's domain and CAST ownership.
			// Do not summarize an aggregate as an unrelated generic function.
			source = fn.Args[0]
		}
		key := [2]int32{col.RelPos, col.ColPos}
		if witness, ok := memo[key]; ok {
			if witness != nil {
				ensurePreparedNumericMetadata(expr).StringDomainSource = DeepCopyExpr(witness)
			}
			return
		}
		if _, seen := visited[key]; seen {
			return
		}
		visited[key] = struct{}{}
		defer delete(visited, key)
		if source == nil || source == expr {
			memo[key] = nil
			return
		}
		// Numeric and other non-string projections cannot carry a runtime string
		// domain. Skip them before walking their lineage; this keeps ordinary
		// derived arithmetic out of the provenance path entirely.
		if possibleStringDomainsForExpr(source) == 0 {
			memo[key] = nil
			return
		}
		b.annotateStringDomainSource(source, visited, memo)
		if source.GetCol() != nil &&
			source.GetPreparedNumeric().GetStringDomainSource() == nil {
			// A direct physical column has no runtime override to preserve. Keep
			// its static binary domain eligible for the existing fast path.
			memo[key] = nil
			return
		}
		domains := possibleStringDomainsForExpr(source)
		if domains != 0 {
			// Keep only the domain summary, not a recursively copied expression
			// graph. Derived projections can be chained or referenced repeatedly;
			// copying their full annotated source at every boundary makes plan
			// metadata grow exponentially while the consumer only needs the
			// text/binary domain set.
			witness := stringDomainSourceWitness(source, domains)
			memo[key] = witness
			if witness != nil {
				ensurePreparedNumericMetadata(expr).StringDomainSource = DeepCopyExpr(witness)
			}
		} else {
			memo[key] = nil
		}
		return
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			b.annotateStringDomainSource(arg, visited, memo)
		}
		return
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			b.annotateStringDomainSource(item, visited, memo)
		}
		return
	}
	if sub := expr.GetSub(); sub != nil {
		b.annotateStringDomainSource(sub.Child, visited, memo)
		if !types.T(expr.Typ.Id).IsMySQLString() || sub.Typ != plan.SubqueryRef_SCALAR ||
			b.builder == nil || b.builder.qry == nil || sub.NodeId < 0 || int(sub.NodeId) >= len(b.builder.qry.Nodes) {
			return
		}
		key := [2]int32{sub.NodeId, -1}
		if _, seen := visited[key]; seen {
			return
		}
		visited[key] = struct{}{}
		defer delete(visited, key)
		node := b.builder.qry.Nodes[sub.NodeId]
		if node == nil || len(node.ProjectList) == 0 {
			return
		}
		source := node.ProjectList[0]
		b.annotateStringDomainSource(source, visited, memo)
		if (source.GetCol() != nil || source.GetSub() != nil) &&
			source.GetPreparedNumeric().GetStringDomainSource() == nil {
			return // A physical field, including a nested scalar projection, stays compatible.
		}
		if domains := possibleStringDomainsForExpr(source); domains != 0 {
			// Keep static CAST provenance too: it must be checked even before
			// PREPARE or constant folding, rather than deferred until EXECUTE.
			ensurePreparedNumericMetadata(expr).StringDomainSource = stringDomainSourceWitness(source, domains)
		}
	}
}

// markPreparedStringDomainSubquerySource records only lineage that expression
// traversal loses when a scalar subquery with a real input is flattened to a
// ColRef. Direct markers and ordinary nested functions retain their own
// provenance and need no metadata.
func (b *baseBinder) markPreparedStringDomainSubquerySource(
	expr *plan.Expr, visited map[[2]int32]struct{},
) bool {
	if expr == nil || isExplicitPreparedCast(expr) {
		return false
	}
	if expr.GetP() != nil || expr.GetV() != nil ||
		(expr.GetF() == nil && expr.GetPreparedNumeric().GetStringDomainSource() != nil) {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		dynamic := false
		for _, arg := range fn.Args {
			dynamic = b.markPreparedStringDomainSubquerySource(arg, visited) || dynamic
		}
		return dynamic && preparedFunctionStringDomainDependsOnRuntimeParam(expr)
	}
	if list := expr.GetList(); list != nil {
		dynamic := false
		for _, item := range list.List {
			dynamic = b.markPreparedStringDomainSubquerySource(item, visited) || dynamic
		}
		return dynamic
	}
	if col := expr.GetCol(); col != nil {
		if b.builder == nil || b.builder.qry == nil {
			return false
		}
		nodeID, ok := b.builder.tag2NodeID[col.RelPos]
		if !ok || nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) {
			return false
		}
		node := b.builder.qry.Nodes[nodeID]
		if node == nil || col.ColPos < 0 || int(col.ColPos) >= len(node.ProjectList) {
			return false
		}
		key := [2]int32{nodeID, col.ColPos}
		if _, seen := visited[key]; seen {
			return false
		}
		visited[key] = struct{}{}
		source := node.ProjectList[col.ColPos]
		if !b.markPreparedStringDomainSubquerySource(source, visited) {
			return false
		}
		// A derived-table or CTE projection is represented by a ColRef before
		// scalar-subquery flattening. Retain its domain-producing expression on
		// that reference; keeping only the ColRef would lose the source again
		// when the query graph is copied and rebound at EXECUTE.
		domains := possibleStringDomainsForExpr(source)
		if domains == 0 {
			domains = possibleStringDomainText | possibleStringDomainBinary
		}
		ensurePreparedNumericMetadata(expr).StringDomainSource =
			stringDomainSourceWitness(source, domains)
		return true
	}
	sub := expr.GetSub()
	if sub == nil {
		return false
	}
	if sub.Typ != plan.SubqueryRef_SCALAR || b.builder == nil || b.builder.qry == nil ||
		sub.NodeId < 0 || int(sub.NodeId) >= len(b.builder.qry.Nodes) {
		return b.markPreparedStringDomainSubquerySource(sub.Child, visited)
	}
	key := [2]int32{sub.NodeId, -1}
	if _, seen := visited[key]; seen {
		return false
	}
	visited[key] = struct{}{}
	node := b.builder.qry.Nodes[sub.NodeId]
	if node == nil {
		return false
	}
	// A scalar subquery has exactly one visible result. Internal projection
	// columns are implementation details and must never become its type owner.
	if len(node.ProjectList) > 0 &&
		b.markPreparedStringDomainSubquerySource(node.ProjectList[0], visited) {
		metadata := ensurePreparedNumericMetadata(expr)
		domains := possibleStringDomainsForExpr(node.ProjectList[0])
		if domains == 0 {
			domains = possibleStringDomainText | possibleStringDomainBinary
		}
		metadata.StringDomainSource = stringDomainSourceWitness(node.ProjectList[0], domains)
		return true
	}
	return false
}

// stringDomainSourceWitness is a compact, persisted representation of the
// information needed by execute-time string-domain resolution. It keeps the
// relevant parameter markers and static domain leaves, but deliberately does
// not copy the source's derived-column graph. For source-preserving string
// functions it retains a small function skeleton: a COALESCE summary would
// erase the function's implicit numeric/date-to-string conversion boundary.
// Every expression returned here is metadata only; it is never executed as a
// query expression.
func stringDomainSourceWitness(source *Expr, domains uint8) *Expr {
	if source == nil || domains == 0 {
		return nil
	}
	if _, marker := preparedParamPosition(source); marker {
		// A scalar or derived projection of one marker keeps PARAM_ITEM
		// provenance even when this execution has a concrete binary domain.
		return DeepCopyExpr(source)
	}
	if domains == possibleStringDomainText|possibleStringDomainBinary {
		declared := regexpDeclaredStringType(source)
		if declared.Oid == types.T_varbinary && regexpOwnsBinaryCast(source) {
			// A proven binary CAST declaration is execution-invariant. Preserve
			// its bound/ownership rather than replacing it with unbounded empty
			// text/binary leaves. Execution still retains every real marker.
			witness := makePlan2VarBinaryConstExprWithType("")
			witness.Typ = makePlan2Type(&declared)
			witness.Typ.Id = int32(types.T_binary)
			return witness
		}
		if witness, ok := stringDomainSourceFunctionWitness(source); ok {
			return witness
		}
		collector := stringDomainWitnessCollector{
			seen: make(map[string]struct{}),
		}
		collector.collect(source, make(map[*Expr]struct{}))
		witness := collector.witness(source, domains)
		// The summary's empty leaves retain domains but have no width. Carry
		// the static BLOB declaration alongside them for downstream slices.
		if declared.Oid == types.T_blob && declared.Width > 0 && len(collector.args) == 0 &&
			witness.GetPreparedNumeric().GetStringDomainSource() == nil &&
			!preparedExprStringDomainDependsOnRuntime(source) {
			ensurePreparedNumericMetadata(witness).StringDomainSource = stringDeclarationWitnessArg(source)
		}
		return witness
	}
	witness := makePlan2StringConstExprWithType("")
	witness.Typ = stringDomainWitnessType(source, domains)
	lit := witness.GetLit()
	switch domains {
	case possibleStringDomainText:
		lit.LiteralForm = plan.StringLiteralForm_STRING_LITERAL_TEXT
	case possibleStringDomainBinary:
		lit.LiteralForm = plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER
	default:
		witness.Typ = stringDomainWitnessType(source, possibleStringDomainBinary)
		lit.LiteralForm = plan.StringLiteralForm_STRING_LITERAL_TEXT
		binary := makePlan2VarBinaryConstExprWithType("")
		binary.GetLit().LiteralForm = plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER
		lit.Src = binary
	}
	return witness
}

func stringDomainSourceFunctionWitness(source *Expr) (*Expr, bool) {
	fn := source.GetF()
	if fn == nil || fn.Func == nil {
		return nil, false
	}
	name := strings.ToLower(fn.Func.GetObjName())
	sourceIndex, _ := preparedStringDomainSourceIndex(name, len(fn.Args))
	if sourceIndex < 0 || !preparedExprStringDomainDependsOnRuntime(fn.Args[sourceIndex]) {
		return nil, false
	}

	args := make([]*Expr, len(fn.Args))
	for i, arg := range fn.Args {
		if i == sourceIndex {
			domains := possibleStringDomainsForExpr(arg)
			if domains == 0 {
				domains = possibleStringDomainText | possibleStringDomainBinary
			}
			args[i] = stringDomainSourceWitness(arg, domains)
			continue
		}
		args[i] = compactStringDomainWitnessArg(arg)
	}
	witness := plan.NewFunctionExpr(source.Typ, &plan.ObjectRef{ObjName: fn.Func.GetObjName()}, args)
	// Missing-input boundaries need runtime lineage and the independent local
	// declaration. Function metadata never contains that lineage itself.
	if declaration := source.GetPreparedNumeric().GetStringDomainSource(); declaration != nil {
		ensurePreparedNumericMetadata(witness).StringDomainSource = DeepCopyExpr(declaration)
	}
	return witness, true
}

// Bind a string transformation against its real declaration, not an internal
// TEXT representation. Merely relabeling the result loses binary semantics for
// case conversion, byte offsets and reversal. Inferred BLOBs are not declarations.
func (b *baseBinder) bindStringSourceDeclaration(name string, args []*Expr) ([]*Expr, error) {
	if name == "field" {
		// Its dedicated binder reconciles retained CASE facts and numeric
		// contracts. A readonly declaration preview must not preempt that owner.
		return args, nil
	}
	if preparedRegexpCompatibilityStringOperandCount(name, len(args)) > 0 {
		// REGEXP must inspect original BINARY ownership, including rejected
		// fixed casts. A representation cast must not hide that SQL authority.
		return args, nil
	}
	pos, declaredCollation := preparedStringDomainSourceIndex(name, len(args))
	var resolver *preparedFieldStringResolver
	result, copied := args, false
	for i, arg := range args {
		kind := fieldStringStaticDomain(arg).kind
		if kind != fieldStringText && kind != fieldStringBinary {
			continue
		}
		if kind == fieldStringText && b.stringSourceIsPlainText(arg) {
			continue
		}
		if _, numeric := function.IntegerArgumentTarget(name, i); numeric {
			// Numeric roles already own source conversion. In particular,
			// SECOND may retain a fractional string until interval normalization;
			// consuming its binary declaration here would truncate that value.
			continue
		}
		if kind == fieldStringBinary && possibleStringDomainsForExpr(arg) == possibleStringDomainBinary {
			continue
		}
		// Input-domain selection and result ownership are different contracts:
		// LEFT/REVERSE forward their selected row, while e.g. LPAD owns its
		// result declaration even though it uses character input offsets.
		declaredResult := isPreparedCommonValueFunction(name) && preparedStringResultOwnsDeclaration(arg)
		// References alone are not materialization. A conditional's binary
		// contributors must own its declaration before consuming row domains.
		materialized := b.stringSourceHasDeclarationBoundary(arg, nil, nil)
		declaration := materialized || declaredResult || isPadSpaceComparisonFunction(name)
		switch name {
		case "locate", "instr", "like", "ilike", "find_in_set", "bit_count":
			declaration = true
		}
		// A binary-shaped value can still carry a TEXT row override. Do not
		// recast values whose runtime representation is already proven binary.
		if kind == fieldStringBinary && !declaration {
			continue
		}
		if !declaration && (i != pos || !declaredCollation &&
			possibleStringDomainsForExpr(arg) == possibleStringDomainText|possibleStringDomainBinary) {
			continue
		}
		if resolver == nil {
			resolver = newPreparedFieldStringResolver(b)
			resolver.readOnly = true
		}
		domain := fieldStringArgumentDeclaration(resolver.expr(arg))
		if domain.kind != fieldStringBinary || domain.inferredBinary {
			continue
		}
		blobType := types.T_blob.ToType()
		target := makePlan2Type(&blobType)
		if kind == fieldStringBinary {
			// Keep the complete declaration, including plan-only collation
			// provenance, when consuming a row-domain override. A runtime Type
			// round trip would silently demote an explicit COLLATE.
			target = arg.Typ
			if target.Id == int32(types.T_binary) {
				target.Id = int32(types.T_varbinary) // fixed transport must not add padding
			} else if target.Id == int32(types.T_varchar) && target.Width <= 0 {
				// A binary-charset VARCHAR transport has no declared capacity.
				// CAST1 VARCHAR(0) would truncate it to empty, not consume its
				// row-domain override. Use the unbounded byte representation.
				target.Id, target.Width, target.Scale = int32(types.T_blob), 0, 0
			}
		}
		converted, err := appendExplicitCastBeforeExpr(b.GetContext(), arg, target)
		if err != nil {
			return nil, err
		}
		b.rememberPreparedFieldReturnSource(converted, preparedFieldReturnSource{value: arg})
		if !copied {
			result, copied = append([]*Expr(nil), args...), true
		}
		result[i] = converted
	}
	return result, nil
}

func preparedStringResultOwnsDeclaration(source *Expr) bool {
	for inner := preparedFieldPrivateCastSource(source, 0); inner != nil; inner = preparedFieldPrivateCastSource(source, 0) {
		source = inner
	}
	fn := source.GetF()
	if fn == nil || isPreparedStringConditional(source) {
		return false
	}
	_, _, owns := preparedStringDomainContract(fn.GetFunc().GetObjName(), len(fn.Args))
	return owns
}

func isPreparedStringConditional(expr *Expr) bool {
	fn := expr.GetF()
	return fn != nil && (numericFunctionHasSelectiveContext(fn.GetFunc().GetObjName()) || fn.GetFunc().GetObjName() == "iff")
}

// stringSourceIsPlainText is a narrow allocation-free proof for ordinary SQL.
// It only follows the existing forwarding contract through the binder's argument
// tree, never a projection/alias graph. Unknown provenance uses the full resolver.
func (b *baseBinder) stringSourceIsPlainText(expr *Expr) bool {
	if b.builder == nil || b.builder.isPrepareStatement || preparedBindingState(b.GetContext()) != nil {
		return false
	}
	for expr != nil {
		if expr.GetPreparedNumeric().GetStringDomainSource() != nil {
			return false
		}
		if lit := expr.GetLit(); lit != nil {
			return fieldStringStaticDomain(expr).kind == fieldStringText && !lit.Isnull &&
				lit.Src == nil && lit.LiteralForm == plan.StringLiteralForm_STRING_LITERAL_TEXT
		}
		if col := expr.GetCol(); col != nil {
			if fieldStringStaticDomain(expr).kind != fieldStringText || b.pendingColumnSource(col) != nil ||
				b.builder.qry == nil || col.ColPos < 0 {
				return false
			}
			nodeID, ok := b.builder.tag2NodeID[col.RelPos]
			if !ok || nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) {
				return false
			}
			node := b.builder.qry.Nodes[nodeID]
			if node == nil || node.NodeType != plan.Node_TABLE_SCAN || node.TableDef == nil || int(col.ColPos) >= len(node.TableDef.Cols) ||
				fieldStringStaticDomain(&Expr{Typ: node.TableDef.Cols[col.ColPos].GetTyp()}).kind != fieldStringText {
				return false
			}
			if int(col.ColPos) < len(node.ProjectList) {
				// Even a scan can already have a representation projection. Only
				// its direct self-reference is a leaf; other owners need resolution.
				source := node.ProjectList[col.ColPos]
				ref := source.GetCol()
				return ref != nil && ref.RelPos == col.RelPos && ref.ColPos == col.ColPos &&
					source.GetPreparedNumeric().GetStringDomainSource() == nil && fieldStringStaticDomain(source).kind == fieldStringText
			}
			return true
		}
		fn := expr.GetF()
		if fn == nil || fn.Func == nil {
			return false
		}
		// A forwarder inherits its source declaration, not an intermediate
		// transport type. Binder names are canonical; other spellings may miss.
		pos, _, owns := preparedStringDomainContract(fn.Func.ObjName, len(fn.Args))
		if pos < 0 || owns {
			return false
		}
		expr = fn.Args[pos]
	}
	return false
}

// Inspect the binding-time owner, not the ColRef/SubqueryRef representation.
// Unary nodes in one query block expose LIMIT and relational boundaries; a
// scalar query's own row selection is not derived-table materialization.
func (b *baseBinder) stringSourceHasDeclarationBoundary(expr *Expr, scalarScope *BindContext, visiting map[[2]int32]bool) bool {
	if source := preparedFieldPrivateCastSource(expr, 3); source != nil {
		return true
	}
	if source := preparedFieldPrivateCastSource(expr, 0); source != nil {
		return b.stringSourceHasDeclarationBoundary(source, scalarScope, visiting)
	}
	if fn := expr.GetF(); fn != nil && fn.GetFunc().GetObjName() == "case" {
		if source := expr.GetPreparedNumeric().GetStringDomainSource(); source != nil {
			// Lowered NULLIF publishes a compact first-result proof, not a CASE
			// declaration. Its comparison never owns the returned value's domain.
			return b.stringSourceHasDeclarationBoundary(source, scalarScope, visiting)
		}
	}
	if isPreparedStringConditional(expr) {
		// The common binary type does not materialize a selected text arm.
		// An explicit COLLATE still owns the whole result.
		if stringDerivationRank(expr) != 0 && selectedTextValue(expr, nil) {
			return false
		}
		// A bound P/V value owns its frozen row domain; its binary transport
		// type is not an independent SQL binary declaration. Reuse the result-
		// operand witness, which excludes predicates and honors explicit casts.
		resolver := newPreparedFieldStringResolver(b)
		resolver.readOnly = true
		collector := resolver.collectStringDeclaration(expr)
		if collector.hasStrongerTextDeclaration() {
			return false
		}
		// A variable alone keeps its frozen row domain. When declarations
		// compete, a binary variable has the same rank as a binary column.
		return len(collector.args) == 0 || collector.staticDomains&possibleStringDomainBinary != 0 ||
			collector.textRank != 0 && collector.binaryRank != 0
	}
	if b.builder == nil || b.builder.qry == nil {
		return false
	}
	var nodeID, pos int32
	if col := expr.GetCol(); col != nil {
		var ok bool
		nodeID, ok = b.builder.tag2NodeID[col.RelPos]
		if !ok {
			return false
		}
		pos = col.ColPos
	} else if sub := expr.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR {
		nodeID = sub.NodeId
	} else {
		return false
	}
	if nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) || pos < 0 {
		return false
	}
	node := b.builder.qry.Nodes[nodeID]
	if node == nil {
		return false
	}
	// CTE rebinding can temporarily expose back-references between projection
	// aliases. Bound this traversal by output identity, not Expr pointer identity.
	key := [2]int32{nodeID, pos}
	if visiting[key] {
		return false
	}
	if visiting == nil {
		visiting = make(map[[2]int32]bool)
	}
	visiting[key] = true
	defer delete(visiting, key)
	var scope *BindContext
	if int(nodeID) < len(b.builder.ctxByNode) {
		scope = b.builder.ctxByNode[nodeID]
	}
	// DISTINCT, windows and set reconciliation own their declarations even
	// inside a scalar query; only its row-selection boundary is transparent.
	if isPreparedSetOperationNode(node.NodeType) || scope != nil && (scope.isDistinct || len(scope.windows) > 0 ||
		len(scope.groups) > 0 && (expr.GetSub() != nil || scope == scalarScope) && !b.builder.scalarGroupHasSingleInputRow(scope)) {
		return true
	}
	if expr.GetSub() != nil {
		if len(node.ProjectList) == 0 {
			return false
		}
		return b.stringSourceHasDeclarationBoundary(node.ProjectList[0], scope, visiting)
	}
	if (scalarScope == nil || scope != scalarScope) && b.builder.queryBlockOwnsStringDeclaration(node, scope) {
		return true
	}
	if int(pos) < len(node.ProjectList) && node.ProjectList[pos] != expr {
		return b.stringSourceHasDeclarationBoundary(node.ProjectList[pos], scalarScope, visiting)
	}
	return false
}

// queryBlockOwnsStringDeclaration inspects relational boundaries within one
// bound query block, before optimizations such as LIMIT pushdown.
func (builder *QueryBuilder) queryBlockOwnsStringDeclaration(node *Node, scope *BindContext) bool {
	if scope != nil && (scope.hasHaving || len(scope.groups) > 0 || len(scope.aggregates) > 0) {
		return true
	}
	for current := node; current != nil; {
		if current.Limit != nil || current.Offset != nil || current.RankOption != nil || isPreparedSetOperationNode(current.NodeType) {
			return true
		}
		switch current.NodeType {
		case plan.Node_AGG, plan.Node_WINDOW, plan.Node_DISTINCT, plan.Node_MATERIAL, plan.Node_VALUE_SCAN:
			return true
		case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT, plan.Node_PARTITION:
			if len(current.Children) != 1 {
				break
			}
			child := current.Children[0]
			if child >= 0 && int(child) < len(builder.ctxByNode) && builder.ctxByNode[child] == scope {
				current = builder.qry.Nodes[child]
				continue
			}
		}
		break
	}
	return false
}

// A scalar GROUP BY can disappear when its direct scan is fixed to at most
// one row. Reuse strict physical key proofs, not GROUP BY's logical FD cache.
func (builder *QueryBuilder) scalarGroupHasSingleInputRow(scope *BindContext) bool {
	if !scope.fullGroupByInputReady || len(scope.bindings) != 1 || scope.groupingFuncAllowed {
		return false
	}
	binding := scope.bindings[0]
	if binding == nil || binding.nodeId < 0 || int(binding.nodeId) >= len(builder.qry.Nodes) {
		return false
	}
	scan := builder.qry.Nodes[binding.nodeId]
	if scan == nil || scan.NodeType != plan.Node_TABLE_SCAN || len(scan.BindingTags) != 1 || scan.BindingTags[0] != binding.tag {
		return false
	}
	for _, key := range sqlEqualityCompatibleScanUniqueKeys(scan.TableDef) {
		complete := true
		for _, pos := range key.columnPositions {
			if !filterListFixesKeyColumn(scope.whereFilters, binding.tag, pos, scan.TableDef.Cols[pos].Typ) {
				complete = false
				break
			}
		}
		if complete {
			return true
		}
	}
	return false
}

// A statement-stable operand alone does not prove a unique lookup. Require
// one key identity domain and equal precision. For example, DATETIME and
// TIMESTAMP comparisons can map distinct local times in a DST gap to the
// same instant.
func filterListFixesKeyColumn(filters []*Expr, tag, pos int32, stored Type) bool {
	for _, filter := range filters {
		fn := filter.GetF()
		args := fn.GetArgs()
		if fn.GetFunc().GetObjName() != "=" || len(args) != 2 || args[0] == nil || args[1] == nil ||
			!sqlEqualityJoinUsesOneIdentityDomain(args[0].Typ, args[1].Typ) || args[0].Typ.Scale != args[1].Typ.Scale {
			continue
		}
		for side, arg := range args {
			if exprIsCol(arg, tag, pos) && fullGroupBySameValueType(arg.Typ, stored) &&
				isMySQLFullGroupBySingleValueExpr(args[1-side]) {
				return true
			}
		}
	}
	return false
}

// Preserve the source-index API used by collation binding. The single mapping
// additionally separates the input contract from ownership of the result.
func preparedStringDomainSourceIndex(name string, arity int) (index int, declaredCollation bool) {
	index, declaredCollation, _ = preparedStringDomainContract(name, arity)
	return
}

func preparedStringDomainContract(name string, arity int) (index int, declaredCollation, declaredResult bool) {
	switch name {
	case "lower", "to_lower", "lcase", "upper", "to_upper", "ucase":
		if arity == 0 {
			return -1, true, false
		}
		return 0, true, false
	case "substring", "substr", "mid", "left", "right", "reverse", "repeat", "rpad":
		if arity == 0 {
			return -1, false, false
		}
		return 0, false, false
	case "substring_index", "replace", "insert", "split_part", "lpad":
		if arity == 0 {
			return -1, false, true
		}
		return 0, false, true
	case "trim":
		if arity <= 2 {
			return -1, false, false
		}
		return 2, false, false
	case "coalesce":
		return -1, false, false
	default:
		return -1, false, true
	}
}

func compactStringDomainWitnessArg(arg *Expr) *Expr {
	if arg == nil {
		return nil
	}
	if preparedExprStringDomainDependsOnRuntime(arg) {
		domains := possibleStringDomainsForExpr(arg)
		if domains != 0 {
			return stringDomainSourceWitness(arg, domains)
		}
	}
	if arg.GetLit() != nil {
		return DeepCopyExpr(arg)
	}
	if value, signed, ok := regexpConstantInteger(arg); ok {
		var constant *Expr
		if signed {
			constant = makePlan2Int64ConstExprWithType(int64(value))
		} else {
			constant = makePlan2Uint64ConstExprWithType(value)
		}
		constant.Typ = arg.Typ
		return constant
	}
	// The witness is never evaluated. NULL marks an unknown value: a synthetic
	// zero would falsely prove a constant SUBSTRING/LEFT/RIGHT length.
	return stringDeclarationWitnessArg(arg)
}

func stringDomainWitnessType(source *Expr, domains uint8) plan.Type {
	typ := source.Typ
	declared := regexpDeclaredStringType(source)
	if declared.Oid.IsMySQLString() {
		// Retain the logical length class too, not just the current value's
		// domain. Variable/function BLOB declarations must survive projection.
		typ = makePlan2Type(&declared)
		if declared.Oid == types.T_varbinary && types.T(source.Typ.Id) == types.T_binary {
			// T_binary expression literals are the compact CAST ownership tag;
			// ordinary specialized VARBINARY parameter literals are not CASTs.
			typ.Id = int32(types.T_binary)
		}
	}
	if domains == possibleStringDomainText &&
		types.StaticStringDomain(makeTypeByPlan2Expr(source)) == types.StringDomainBinary {
		typ.Id = int32(types.T_varchar)
		typ.Charset = uint32(types.CharsetUTF8)
	}
	if domains == possibleStringDomainBinary &&
		types.StaticStringDomain(makeTypeByPlan2Expr(source)) == types.StringDomainText {
		typ.Id = int32(types.T_varbinary)
		typ.Charset = uint32(types.CharsetBinary)
	}
	return typ
}

type stringDomainWitnessCollector struct {
	args          []*Expr
	seen          map[string]struct{}
	staticDomains uint8
	// An independent result owner cannot prove its domain from transport alone.
	opaqueDeclaration bool
	// Rank + 1 leaves zero for an absent declaration. These scalar facts are
	// binding-local and never enter the persisted source witness.
	textRank, binaryRank uint32
	resolver             *preparedFieldStringResolver
}

func (r *preparedFieldStringResolver) collectStringDeclaration(expr *Expr) stringDomainWitnessCollector {
	collector := stringDomainWitnessCollector{seen: make(map[string]struct{}), resolver: r}
	collector.collectResult(expr, make(map[*Expr]struct{}), true)
	return collector
}

func (c *stringDomainWitnessCollector) hasStrongerTextDeclaration() bool {
	return c.textRank != 0 && (!c.opaqueDeclaration || c.textRank == 1) &&
		(c.binaryRank == 0 || c.binaryRank > c.textRank)
}

func (c *stringDomainWitnessCollector) addStaticDomain(expr *Expr, domains uint8, declaration bool) {
	if declaration {
		domains = c.addDeclarationRank(expr, domains)
	}
	c.staticDomains |= domains
}

func (c *stringDomainWitnessCollector) addDeclarationRank(expr *Expr, domains uint8) uint8 {
	collation, ok := collationForExpression(expr)
	if ok && collation.rank == 0 {
		// Explicit COLLATE owns the declaration even when a folded literal
		// retains its original byte spelling for other (numeric) consumers.
		domains = possibleStringDomainText
		if collation.charset == uint32(types.CharsetBinary) {
			domains = possibleStringDomainBinary
		}
	}
	if !ok {
		// A missing declaration cannot be ranked below a known TEXT peer.
		c.opaqueDeclaration = c.opaqueDeclaration || domains&possibleStringDomainBinary != 0
		return domains
	}
	rank := collation.rank + 1
	if domains&possibleStringDomainText != 0 && (c.textRank == 0 || rank < c.textRank) {
		c.textRank = rank
	}
	if domains&possibleStringDomainBinary != 0 && (c.binaryRank == 0 || rank < c.binaryRank) {
		c.binaryRank = rank
	}
	return domains
}

// A flat summary retains marker identities and scalar domains, never the value
// graph. With no markers the caller supplies the conservative fallback domains.
func (c *stringDomainWitnessCollector) witness(source *Expr, fallback uint8) *Expr {
	args := append([]*Expr(nil), c.args...)
	domains := c.staticDomains
	if len(args) == 0 {
		domains = fallback
	}
	if domains&possibleStringDomainText != 0 {
		text := makePlan2StringConstExprWithType("")
		text.GetLit().LiteralForm = plan.StringLiteralForm_STRING_LITERAL_TEXT
		args = append(args, text)
	}
	if domains&possibleStringDomainBinary != 0 {
		binary := makePlan2VarBinaryConstExprWithType("")
		binary.GetLit().LiteralForm = plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER
		args = append(args, binary)
	}
	if len(args) == 0 {
		return nil
	}
	if len(args) == 1 {
		return args[0]
	}
	witness := plan.NewFunctionExpr(source.Typ, &plan.ObjectRef{ObjName: "coalesce"}, args)
	if source.GetPreparedNumeric().GetStringDomainSource() != nil {
		// Keep the independent local declaration without copying a value graph.
		ensurePreparedNumericMetadata(witness).StringDomainSource = stringDeclarationWitnessArg(source)
	}
	return witness
}

func (c *stringDomainWitnessCollector) addMarker(expr *Expr) {
	if expr == nil {
		return
	}
	var key string
	var marker *Expr
	switch {
	case expr.GetP() != nil && expr.GetP().Pos >= 0:
		position := expr.GetP().Pos
		key = fmt.Sprintf("p:%d", position)
		marker = &Expr{Typ: expr.Typ, Expr: &plan.Expr_P{
			P: &plan.ParamRef{Pos: position},
		}}
	case expr.GetV() != nil:
		variable := expr.GetV()
		key = fmt.Sprintf("v:%s:%t:%t", variable.Name, variable.System, variable.Global)
		marker = &Expr{Typ: expr.Typ, Expr: &plan.Expr_V{
			V: &plan.VarRef{
				Name: variable.Name, System: variable.System, Global: variable.Global,
			},
		}}
	}
	if marker == nil {
		return
	}
	if _, ok := c.seen[key]; ok {
		return
	}
	c.seen[key] = struct{}{}
	c.args = append(c.args, marker)
}

func (c *stringDomainWitnessCollector) collect(expr *Expr, visited map[*Expr]struct{}) {
	c.collectResult(expr, visited, false)
}

// declaration distinguishes value-source authority from runtime type dependence:
// frozen variables still own their row domains, while allocating functions own
// their result declarations even when their input's domain can change.
func (c *stringDomainWitnessCollector) collectResult(expr *Expr, visited map[*Expr]struct{}, declaration bool) {
	if expr == nil {
		return
	}
	if _, ok := visited[expr]; ok {
		return
	}
	visited[expr] = struct{}{}
	if source := stringDomainWitness(expr); expr.GetF() == nil && source != nil {
		c.collectResult(source, visited, declaration)
		return
	}
	if expr.GetP() != nil || expr.GetV() != nil {
		c.addMarker(expr)
		if declaration && expr.GetV() != nil {
			c.addDeclarationRank(expr, possibleStringDomainsForType(makeTypeByPlan2Expr(expr)))
		}
		return
	}
	if lit := expr.GetLit(); lit != nil {
		if !lit.Isnull {
			domains := possibleStringDomainsForType(makeTypeByPlan2Expr(expr))
			switch lit.LiteralForm {
			case plan.StringLiteralForm_STRING_LITERAL_TEXT:
				domains = possibleStringDomainText
			case plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER,
				plan.StringLiteralForm_STRING_LITERAL_HEX,
				plan.StringLiteralForm_STRING_LITERAL_BIT:
				domains = possibleStringDomainBinary
			}
			c.addStaticDomain(expr, domains, declaration)
		}
		c.collectResult(lit.Src, visited, declaration)
		return
	}
	if sub := expr.GetSub(); sub != nil {
		if sub.Child != nil {
			c.collectResult(sub.Child, visited, declaration)
		} else {
			c.addStaticDomain(expr, possibleStringDomainText|possibleStringDomainBinary, declaration)
		}
		return
	}
	if col := expr.GetCol(); col != nil {
		c.addStaticDomain(expr, possibleStringDomainsForType(makeTypeByPlan2Expr(expr)), declaration)
		return
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		c.addStaticDomain(expr, possibleStringDomainsForType(makeTypeByPlan2Expr(expr)), declaration)
		return
	}

	name := strings.ToLower(fn.Func.GetObjName())
	if name == "cast" {
		// COLLATE uses CAST0, but its explicit rank is still a declaration.
		// A later transport cast that merely inherits that rank is not.
		explicitCollation := declaration && expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0 &&
			len(fn.Args) > 0 && !expr.Typ.SameCollation(fn.Args[0].Typ)
		if fn.GetSyntaxExplicitCast() || explicitCollation {
			c.addStaticDomain(expr, possibleStringDomainsForType(makeTypeByPlan2Expr(expr)), declaration)
			return
		}
		_, overload := function.DecodeOverloadID(fn.Func.GetObj())
		if overload != 0 || len(fn.Args) == 0 {
			c.addStaticDomain(expr, possibleStringDomainsForType(makeTypeByPlan2Expr(expr)), declaration)
			return
		}
		if possibleStringDomainsForType(makeTypeByPlan2Expr(fn.Args[0])) != 0 {
			c.collectResult(fn.Args[0], visited, declaration)
		} else {
			c.staticDomains |= possibleStringDomainText
		}
		return
	}
	if declaration && name == "case" {
		if source := stringDomainWitness(expr); source != nil {
			c.collectResult(source, visited, declaration)
			return
		}
	}
	if declaration && !isPreparedStringConditional(expr) {
		if source, _, ownsResult := preparedStringDomainContract(name, len(fn.Args)); ownsResult {
			domains := possibleStringDomainsForType(makeTypeByPlan2Expr(expr))
			opaque := true
			if source >= 0 && c.resolver != nil {
				// Independent ownership is not synonymous with BINARY. Use the
				// existing logical declaration resolver, not a transport type or
				// the selected row's domain, for allocating results such as LPAD.
				switch fieldStringArgumentDeclaration(c.resolver.expr(expr)).kind {
				case fieldStringText:
					domains, opaque = possibleStringDomainText, false
				case fieldStringBinary:
					domains, opaque = possibleStringDomainBinary, false
				}
			}
			c.opaqueDeclaration = c.opaqueDeclaration || opaque
			c.addStaticDomain(expr, domains, declaration)
			return
		}
	}
	switch name {
	case "if", "iff":
		for _, arg := range fn.Args[1:] {
			if preparedExprStringDomainDependsOnRuntime(arg) {
				c.staticDomains |= possibleStringDomainText
			}
			c.collectResult(arg, visited, declaration)
		}
		return
	case "case":
		for i := 1; i < len(fn.Args); i += 2 {
			if preparedExprStringDomainDependsOnRuntime(fn.Args[i]) {
				c.staticDomains |= possibleStringDomainText
			}
			c.collectResult(fn.Args[i], visited, declaration)
		}
		if len(fn.Args)%2 == 1 {
			if preparedExprStringDomainDependsOnRuntime(fn.Args[len(fn.Args)-1]) {
				c.staticDomains |= possibleStringDomainText
			}
			c.collectResult(fn.Args[len(fn.Args)-1], visited, declaration)
		}
		return
	case "coalesce", "ifnull", "greatest", "least":
		for _, arg := range fn.Args {
			if preparedExprStringDomainDependsOnRuntime(arg) {
				c.staticDomains |= possibleStringDomainText
			}
			c.collectResult(arg, visited, declaration)
		}
		return
	case "nullif":
		if len(fn.Args) > 0 {
			if preparedExprStringDomainDependsOnRuntime(fn.Args[0]) {
				c.staticDomains |= possibleStringDomainText
			}
			c.collectResult(fn.Args[0], visited, declaration)
		}
		return
	}
	if stringOperands := preparedRegexpResultStringOperandCount(name, len(fn.Args)); stringOperands > 0 {
		for i := 0; i < stringOperands; i++ {
			if preparedExprStringDomainDependsOnRuntime(fn.Args[i]) {
				c.staticDomains |= possibleStringDomainText
			}
			c.collectResult(fn.Args[i], visited, declaration)
		}
		return
	}
	sourceIndex, _ := preparedStringDomainSourceIndex(name, len(fn.Args))
	if sourceIndex >= 0 && sourceIndex < len(fn.Args) {
		if preparedExprStringDomainDependsOnRuntime(fn.Args[sourceIndex]) {
			// A string-producing function implicitly converts numeric runtime
			// parameters before returning them. Keep one text leaf in the compact
			// common-domain witness so an integer/date marker is not propagated as
			// a numeric operand to an enclosing regexp function.
			c.staticDomains |= possibleStringDomainText
		}
		c.collectResult(fn.Args[sourceIndex], visited, declaration)
		return
	}
	if preparedFunctionStringDomainDependsOnRuntimeParam(expr) {
		for _, arg := range fn.Args {
			if preparedExprStringDomainDependsOnRuntime(arg) {
				c.staticDomains |= possibleStringDomainText
			}
			c.collectResult(arg, visited, declaration)
		}
		return
	}
	c.addStaticDomain(expr, possibleStringDomainsForType(makeTypeByPlan2Expr(expr)), declaration)
}

func preparedExprStringDomainDependsOnRuntime(expr *plan.Expr) bool {
	if expr == nil || isExplicitPreparedCast(expr) {
		return false
	}
	// Real functions keep runtime dependencies in Args; their metadata is
	// only a local declaration, not another dependency tree.
	if source := stringDomainWitness(expr); expr.GetF() == nil && source != nil {
		return preparedExprStringDomainDependsOnRuntime(source)
	}
	return expr.GetP() != nil || expr.GetV() != nil ||
		preparedFunctionStringDomainDependsOnRuntimeParam(expr)
}

func preparedRegexpCompatibilityStringOperandCount(name string, arity int) int {
	stringOperands := 0
	switch name {
	case "reg_match", "not_reg_match", "regexp_instr", "regexp_like", "regexp_substr":
		stringOperands = function.RegexpMatchStringOperandCount
	case "regexp_replace":
		stringOperands = function.RegexpReplaceCompatibilityStringOperandCount
	default:
		return 0
	}
	if stringOperands > arity {
		return arity
	}
	return stringOperands
}

// preparedFunctionStringDomainDependsOnRuntimeParam reports whether rebinding
// a nested function's parameter can change that function's text/binary result
// domain. An overload change alone is insufficient: HEX(?) selects different
// executors for numbers and strings, but every overload still returns text.
func preparedFunctionStringDomainDependsOnRuntimeParam(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if source := stringDomainWitness(expr); expr.GetF() == nil && source != nil {
		return preparedExprStringDomainDependsOnRuntime(source)
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) == 0 {
		return false
	}

	argTypes := make([]types.Type, len(fn.Args))
	dynamicArgs := make([]int, 0, len(fn.Args))
	for i, arg := range fn.Args {
		if arg == nil {
			return false
		}
		argTypes[i] = makeTypeByPlan2Expr(arg)
		if isExplicitPreparedCast(arg) {
			continue
		}
		if preparedExprStringDomainDependsOnRuntime(arg) {
			dynamicArgs = append(dynamicArgs, i)
		}
	}
	if len(dynamicArgs) == 0 {
		return false
	}

	preparedDomain := types.StaticStringDomain(makeTypeByPlan2Expr(expr))
	if preparedRegexpResultDomainDependsOnDynamicOperands(
		fn.Func.GetObjName(), fn.Args, dynamicArgs, preparedDomain) {
		return true
	}
	for _, dynamicArg := range dynamicArgs {
		candidates := preparedRuntimeParamTypeCandidates()
		if fn.Args[dynamicArg].GetP() == nil && fn.Args[dynamicArg].GetV() == nil {
			// A nested child has already established that only its result string
			// domain is dynamic. Do not substitute the child's raw parameter
			// types here: HEX(?) may change overload, but still always yields text.
			candidates = []types.Type{types.T_text.ToType(), types.T_varbinary.ToType()}
		}
		for _, candidate := range candidates {
			candidateArgs := append([]types.Type(nil), argTypes...)
			candidateArgs[dynamicArg] = candidate
			resolved, ok := function.GetFunctionByNameWithoutError(fn.Func.GetObjName(), candidateArgs)
			if ok && types.StaticStringDomain(resolved.GetReturnType()) != preparedDomain {
				return true
			}
		}
	}
	return false
}

// preparedRegexpResultDomainDependsOnDynamicOperands models the result-domain
// transfer performed by the REGEXP execution kernels. SUBSTR and REPLACE select
// binary mode only from their subject-pattern pair; REPLACE's replacement is a
// compatibility operand but never owns the result domain. Model that
// two-element lattice directly instead of trying one parameter type at a time.
// The latter cannot discover a legal binary/binary state when each intermediate
// binary/text combination is rejected by static regexp compatibility checks.
func preparedRegexpResultDomainDependsOnDynamicOperands(
	name string,
	args []*plan.Expr,
	dynamicArgs []int,
	preparedDomain types.StringDomain,
) bool {
	stringOperands := preparedRegexpResultStringOperandCount(name, len(args))
	if stringOperands == 0 {
		return false
	}

	dynamic := make([]bool, stringOperands)
	for _, position := range dynamicArgs {
		if position >= 0 && position < stringOperands {
			dynamic[position] = true
		}
	}

	hasDynamicDomain := false
	hasKnownBinary := false
	for position := 0; position < stringOperands; position++ {
		if dynamic[position] {
			hasDynamicDomain = true
			continue
		}
		if types.StaticStringDomain(makeTypeByPlan2Expr(args[position])) == types.StringDomainBinary {
			hasKnownBinary = true
		}
	}

	canReturnText := !hasKnownBinary
	canReturnBinary := hasKnownBinary || hasDynamicDomain
	return (preparedDomain == types.StringDomainText && canReturnBinary) ||
		(preparedDomain == types.StringDomainBinary && canReturnText)
}

func preparedRegexpResultStringOperandCount(name string, arity int) int {
	switch name {
	case "regexp_substr", "regexp_replace":
		return min(function.RegexpMatchStringOperandCount, arity)
	default:
		return 0
	}
}

func BindFuncExprImplByPlanExpr(ctx context.Context, name string, args []*Expr) (*plan.Expr, error) {
	return bindFuncExprImplByPlanExpr(ctx, nil, name, args, true, nil, nil, false, nil)
}

func preparedBetweenHasMixedNumericText(ctx context.Context, args []*Expr) bool {
	state := preparedBindingState(ctx)
	if state == nil || len(args) != 3 {
		return false
	}
	hasText, hasNumericMarker, hasTextMarker, hasNumeric := false, false, false, false
	for i, arg := range args {
		if arg == nil {
			continue
		}
		hasText = hasText || types.T(arg.Typ.Id).IsMySQLString()
		hasNumeric = hasNumeric || types.T(arg.Typ.Id).ToType().IsNumeric()
		if i == 0 && arg.AuxId < 0 && arg.Typ.Id == int32(types.T_float64) {
			if fn := arg.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" &&
				len(fn.Args) > 0 && types.T(fn.Args[0].Typ.Id).IsMySQLString() {
				hasText = true
			}
		}
		if marker := arg.GetP(); marker != nil {
			binding, ok := state.bindingForPosition(marker.Pos)
			hasNumericMarker = hasNumericMarker || ok && binding.Type.IsNumeric()
			hasTextMarker = hasTextMarker || ok && binding.Type.Oid.IsMySQLString()
		}
	}
	return hasText && hasNumericMarker || hasTextMarker && hasNumeric
}

func anyLowPrecisionFloat(argsType []types.Type) bool {
	for _, typ := range argsType {
		if typ.Oid.IsLowPrecisionFloat() {
			return true
		}
	}
	return false
}

func bindBetweenAsComparisons(ctx context.Context, args []*Expr) (*Expr, error) {
	return bindRangeComparisons(ctx, nil, args)
}

// During initial binding, pass the same folding context as two scalar
// comparisons. Optimizer rewrites receive operands that are already bound.
func bindRangeComparisons(ctx context.Context, proc *process.Process, args []*Expr) (*Expr, error) {
	left, err := bindFuncExprAndConstFold(ctx, proc, ">=", []*Expr{DeepCopyExpr(args[0]), args[1]})
	if err != nil {
		return nil, err
	}
	right, err := bindFuncExprAndConstFold(ctx, proc, "<=", []*Expr{args[0], args[2]})
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(ctx, "and", []*Expr{left, right})
}

func bindPreparedFuncExprImplByPlanExpr(
	ctx context.Context,
	originalBoundExpr *Expr,
	name string,
	args []*Expr,
	stringDomainModes []function.StringDomainCheckMode,
) (*plan.Expr, error) {
	if stringDomainModes == nil && preparedRegexpCompatibilityStringOperandCount(name, len(args)) > 0 {
		// PREPARE may defer compatibility for parameter-owned domains, but this
		// path runs only after the current EXECUTE values have been bound. An
		// explicit mode vector prevents cached ParamRefs from deferring the check
		// again and preserves direct-marker/domainless provenance separately.
		stringDomainModes = make([]function.StringDomainCheckMode, len(args))
	}
	return rebindFuncExprImplByPlanExpr(
		ctx, originalBoundExpr.GetF(), name, args, stringDomainModes, originalBoundExpr, true)
}

func rebindFuncExprImplByPlanExpr(
	ctx context.Context,
	original *plan.Function,
	name string,
	args []*Expr,
	stringDomainModes []function.StringDomainCheckMode,
	originalBoundExpr *Expr,
	allowInternalFunctionArgs bool,
) (*Expr, error) {
	ctx = function.WithBoundPowerBinding(ctx, original.GetFunc().GetObj())
	ctx = function.WithBoundTrimBinding(ctx, original.GetFunc().GetObj())
	ctx = function.WithBoundJSONDecimalBinding(ctx, original.GetFunc().GetObj())
	bound, err := bindFuncExprImplByPlanExpr(
		ctx, nil, name, args, true, stringDomainModes, originalBoundExpr, allowInternalFunctionArgs, nil)
	if err == nil && plan.IsGuardedLiteralCase(original) {
		bound.GetF().Func.Obj = original.Func.Obj
	}
	return bound, err
}

func bindFuncExprImplByPlanExpr(
	ctx context.Context,
	proc *process.Process,
	name string,
	args []*Expr,
	descendFunctions bool,
	stringDomainModes []function.StringDomainCheckMode,
	originalBoundExpr *Expr,
	allowInternalFunctionArgs bool,
	numericInLeft *Expr,
) (*plan.Expr, error) {
	if err := validateJSONSearchEscape(ctx, nil, name, args); err != nil {
		return nil, err
	}
	var err error
	if name == "prefix_in" {
		rowArgs, err := preparePrefixInArgs(ctx, args)
		if err != nil {
			return nil, err
		}
		if rowArgs != nil {
			return bindFuncExprImplByPlanExpr(ctx, proc, "prefix_in_row", rowArgs, descendFunctions, nil, nil, allowInternalFunctionArgs, nil)
		}
	}
	// The unsigned-DECIMAL admission entries exist only for the plan-composed
	// assignment boundary. Their retType mirrors the source type, so a public
	// call with an ANY-typed source (for example a bare NULL) would publish an
	// ANY result node and panic executor result allocation in
	// vector/functionTools.go. Persisted-boundary rebinding carries
	// allowInternalFunctionArgs and must keep resolving these names.
	if isUnsignedDecimalAdmissionName(name) && !allowInternalFunctionArgs {
		return nil, moerr.NewInvalidInputf(
			ctx, "function %s is plan-internal and cannot be called directly", name)
	}
	if name == "bit_count" && len(args) == 1 && args[0] != nil {
		if fn := originalBoundExpr.GetF(); fn != nil && fn.Func != nil {
			fid, overload := function.DecodeOverloadID(fn.Func.Obj)
			if fid == function.BIT_COUNT && len(fn.Args) == 1 && fn.Args[0].Typ.Id == args[0].Typ.Id &&
				function.IsBitCountFloatOverload(overload) {
				return bindBitCountFloatOverload(ctx, args, overload)
			}
		}
	}
	preparedCalendarResult := preparedRawCalendarResult(ctx, name, args)
	// Validate before rewriting or converting argument metadata. Checked public
	// binding must not turn an unknown identity into a MustTypeFromPlan panic.
	for _, arg := range args {
		if arg != nil {
			if err := arg.Typ.ValidateCollation(); err != nil {
				return nil, err
			}
		}
	}
	if args, err = promoteRuneArguments(ctx, name, args); err != nil {
		return nil, err
	}
	if newName, newArgs, folded, ok := rewriteRuneOverlongComparison(name, args); ok {
		if folded != nil {
			return folded, nil
		}
		return bindFuncExprImplByPlanExpr(ctx, proc, newName, newArgs, descendFunctions, nil, nil, allowInternalFunctionArgs, nil)
	}
	if strings.EqualFold(name, "crc32") && len(args) == 1 && args[0] != nil &&
		types.T(args[0].Typ.Id) == types.T_json {
		// New JSON bindings hash the visible JSON document. Keep CRC32's
		// original execution identity so old persisted calls still hash their
		// original binary argument. An explicit TEXT cast preserves JSON string
		// quoting and does not impose VARCHAR's expression-width limit.
		target := types.T_text.ToType()
		cast, castErr := appendExplicitCastBeforeExpr(ctx, args[0], makePlan2Type(&target))
		if castErr != nil {
			return nil, castErr
		}
		args = append([]*Expr(nil), args...)
		args[0] = cast
	}
	if name == "between" && len(args) == 3 &&
		(preparedBetweenHasMixedNumericText(ctx, args) || types.T(args[0].Typ.Id).IsLowPrecisionFloat()) &&
		(!containsVolatileFunction(args[0]) || args[0].AuxId < 0) {
		return bindBetweenAsComparisons(ctx, args)
	}
	args, err = rewriteEnumTextPredicate(ctx, name, args, nil)
	if err != nil {
		return nil, err
	}
	args, err = normalizeExpressionCollations(ctx, name, args)
	if err != nil {
		return nil, err
	}
	args = relabelCoercibleBinaryBranches(name, args)
	// HEX/BIT literals have a VARCHAR-shaped type but an exact unsigned numeric
	// domain. Preserve their provenance before either prepared consumers or the
	// type-only SUM/AVG fallback converts strings to DOUBLE. Ordinary binary
	// strings retain their string-prefix semantics.
	if isPreparedNumericAggregate(name, len(args)) && isBinaryNumericLiteral(args[0]) {
		unsigned := types.T_uint64.ToType()
		arg, err := appendCastBeforeExpr(ctx, args[0], makePlan2Type(&unsigned))
		if err != nil {
			return nil, err
		}
		args = []*Expr{arg}
	}
	if name == "timestampadd" && len(args) == 3 && temporalDirectMarker(args[2]) {
		args = append([]*Expr(nil), args...)
		args[2], err = bindTemporalMarkerConsumer(ctx, args[2], types.New(types.T_datetime, 6, 6))
		if err != nil {
			return nil, err
		}
	}
	args, err = bindPreparedConsumerArguments(ctx, name, args)
	if err != nil {
		return nil, err
	}
	args, err = bindPreparedGeometrySRID(ctx, name, args)
	if err != nil {
		return nil, err
	}
	if (strings.EqualFold(name, "extractvalue") || strings.EqualFold(name, "updatexml")) && len(args) >= 2 {
		if !isXMLXPathConstant(args[1]) {
			return nil, moerr.NewInvalidInput(ctx, "Only constant XPATH queries are supported")
		}
	}
	if name == "timestampadd" {
		args, err = bindTimestampAddSecond(ctx, args)
		if err != nil {
			return nil, err
		}
	}
	// DUMP/LOAD verifies old SQL origins against their historical physical
	// signature. AST-level suppression alone is insufficient: this second
	// binding pass would insert new private INT64 casts into the old tree.
	if !usesReleasedIntegerArguments(ctx, name) {
		args, err = bindIntegerFunctionArguments(ctx, name, args)
		if err != nil {
			return nil, err
		}
	}
	rejectIntervalArgs := rejectBoundIntervalFunctionArgs
	if descendFunctions {
		rejectIntervalArgs = rejectStandaloneIntervalFunctionArgs
	}
	if name == NameApproxPercentile {
		if err = validateApproxPercentileArgs(ctx, args); err != nil {
			return nil, err
		}
	}
	if name == NameVectorMatmul {
		if err = validateVectorMatmulArgs(ctx, args); err != nil {
			return nil, err
		}
	}
	if name == NamePercentileCont || name == NamePercentileDisc {
		if err = validateOrderedPercentileArgs(ctx, name, args); err != nil {
			return nil, err
		}
	}
	if strings.EqualFold(name, NameQuantileExactWeighted) {
		if err = validateQuantileExactWeightedArgs(ctx, name, args); err != nil {
			return nil, err
		}
	}
	if err = normalizePercentileParam(ctx, name, args); err != nil {
		return nil, err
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
	if name == "between" && decimalTextRange(args) {
		expanded, err := normalizeDecimalRange(ctx, proc, args)
		if err != nil || expanded != nil {
			return expanded, err
		}
	}
	if err := normalizeDecimalStringLiteralComparisonArgs(ctx, name, args); err != nil {
		return nil, err
	}
	if err := normalizeUnresolvedParamComparisonArgs(ctx, name, args); err != nil {
		return nil, err
	}
	if err := normalizeDecimalParamInArgs(ctx, name, args); err != nil {
		return nil, err
	}
	if err := normalizeTimeStringComparisonArgs(ctx, name, args); err != nil {
		return nil, err
	}
	dateRangeExpr, err := normalizeDateStringComparisonArgs(ctx, name, args)
	if err != nil {
		return nil, err
	}
	if dateRangeExpr != nil {
		return dateRangeExpr, nil
	}
	datetimeRangeExpr, err := normalizeDatetimeStringComparisonArgs(ctx, name, args)
	if err != nil {
		return nil, err
	}
	if datetimeRangeExpr != nil {
		return datetimeRangeExpr, nil
	}
	if strings.EqualFold(name, "inet_ntoa") {
		if err := normalizeInetNtoaBinaryPlanLiteral(ctx, args); err != nil {
			return nil, err
		}
	}
	// HEX/BIT literals are stored as raw bytes in a VARCHAR-shaped plan
	// expression. BIN and CONV treat non-empty values up to eight bytes as
	// unsigned numeric values, while ordinary string and binary-string operands
	// use the numeric-prefix path. Preserve that syntax distinction before
	// overload resolution; once the literal is cast to a fixed-width numeric
	// vector the execution path no longer has to infer its meaning from payload
	// bytes (for example, 0xff must be 255, not zero). CONV uses BIT so its
	// direct numeric exception is kept even when from_base is not 10.
	// MySQL returns NULL for an empty HEX/BIT value and zero for a value wider
	// than its 64-bit numeric contract. Keep the empty value on the string path
	// and materialize the wide case as zero; routing either through the binary
	// cast would otherwise return an error or turn the empty value into 0.
	if (name == "bin" || name == "conv") && len(args) > 0 && isBinaryNumericLiteral(args[0]) {
		literal := plan.NumericLiteralSource(args[0])
		payloadLen := len(literal.GetSval())
		switch {
		case payloadLen == 0:
			// Keep the raw empty literal on the string path so BIN/CONV return
			// NULL instead of the numeric zero produced by a binary cast.
		case payloadLen > 8:
			// A raw HEX/BIT value wider than uint64 evaluates to zero for these
			// functions in MySQL. The result is independent of the requested
			// base, so a typed zero is sufficient and avoids a cast error.
			args[0], err = replaceGuardedLiteral(ctx, args[0], makePlan2Uint64ConstExprWithType(0))
			if err != nil {
				return nil, err
			}
		default:
			target := types.T_uint64.ToType()
			if name == "conv" {
				target = types.T_bit.ToType()
			}
			args[0], err = appendCastBeforeExpr(ctx, args[0], makePlan2Type(&target))
			if err != nil {
				return nil, err
			}
		}
	}
	if isFindInSetName(name) {
		switch len(args) {
		case 2:
			var rewritten bool
			args, rewritten = rewriteFindInSetStoredOperand(args)
			if rewritten {
				allowInternalFunctionArgs = true
			}
		case 3:
			if !allowInternalFunctionArgs {
				return nil, moerr.NewInvalidArg(ctx, "function "+name, len(args))
			}
		default:
			return nil, moerr.NewInvalidArg(ctx, "function "+name, len(args))
		}
	}
	if name == moEnumCastValueToIndexFun && len(args) == 3 && args[2] != nil && args[2].Typ.Id == int32(types.T_bool) {
		mode := args[2].GetLit()
		if !allowInternalFunctionArgs || args[2].Typ.Id != int32(types.T_bool) ||
			mode == nil || !mode.GetBval() {
			return nil, moerr.NewInvalidArg(ctx, "function "+name, len(args))
		}
	}
	if name == "member of" {
		if len(args) > 0 {
			args[0], err = makeEnumOrSetDisplayValue(ctx, args[0])
			if err != nil {
				return nil, err
			}
		}
	}

	switch name {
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
	case "=", "<=>", "<", "<=", ">", ">=", "<>":
		// why not append cast function?
		if err := convertValueIntoBool(name, args, false); err != nil {
			return nil, err
		}
		if err := quoteJSONComparisonStringParam(ctx, name, args); err != nil {
			return nil, err
		}

		// A source-scale mismatch can change ordered comparisons as well as
		// equality. Mark every affected comparison before any narrowing; retain
		// the legacy constant-folding optimization only for = and <>.
		if len(args) == 2 && name != "<=>" {
			markDecimalComparisonProtocolRequirement(nil, args)
			if name == "=" || name == "<>" {
				alwaysFalse := isDecimalComparisonAlwaysFalse(ctx, args[0], args[1])
				columnNotNullable := decimalComparisonColumnIsNotNullable(args)
				if alwaysFalse && !columnNotNullable {
					// The legacy binder would fold this comparison, but SQL NULL
					// semantics require retaining it for a nullable column. Preserve
					// the decimal fence on the source literal for persisted views.
					markDecimalComparisonLiteralRequirement(args)
				}
				if name == "=" && columnNotNullable && alwaysFalse {
					// Equality with incompatible precision is always false
					result := makePlan2BoolConstExprWithType(false)
					markDecimalComparisonProtocolRequirement(result, args)
					return result, nil
				}
				if name == "<>" && columnNotNullable && alwaysFalse {
					// Inequality with incompatible precision is always true
					result := makePlan2BoolConstExprWithType(true)
					markDecimalComparisonProtocolRequirement(result, args)
					return result, nil
				}
			}
		}
	case "date_add", "date_sub":
		if preparedDateFunctionArgs(originalBoundExpr, name, args) {
			// A template's raw marker may specialize to an epoch number or a
			// typed calendar. Preserve main's TIMESTAMP source interpretation
			// before returning to raw arithmetic and the template's result cast.
			if rawPreparedCalendarMarker(originalBoundExpr.GetF().Args[0]) {
				source := unwrapPreparedImplicitCast(args[0], true)
				// Runtime DATE/DATETIME casts materialize a typed source, not
				// a provisional marker cast. Keep that domain when selecting
				// the calendar consumer, especially for DATE plus HOUR.
				if args[0].Typ.Id == int32(types.T_date) || args[0].Typ.Id == int32(types.T_datetime) {
					source = args[0]
				}
				oid := types.T(source.Typ.Id)
				if oid != types.T_any && !oid.IsMySQLString() {
					value, e := bindTemporalMarkerConsumer(ctx, source, types.New(types.T_datetime, 6, 6))
					if e != nil {
						return nil, e
					}
					args[0], e = appendCastBeforeExpr(ctx, value, plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen})
					if e != nil {
						return nil, e
					}
				}
			}
			args[2] = DeepCopyExpr(originalBoundExpr.GetF().Args[2])
			if args[0].Typ.Id == int32(types.T_time) && types.T(args[1].Typ.Id).IsInteger() {
				unit, _ := dateFunctionUnitFromPlanExpr(args[2])
				if isTimeCompoundIntervalUnit(unit) {
					// An integer COM_STMT_EXECUTE value is a compact compound
					// spelling. Rebinding directly to the old INT64 overload
					// would pass MINUTE_SECOND to arithmetic, which only accepts
					// normalized units. Keep this source on the raw path.
					args[1], err = appendCastBeforeExpr(ctx, args[1], plan.Type{
						Id: int32(types.T_varchar), Width: types.MaxVarcharLen,
					})
					if err != nil {
						return nil, err
					}
				}
			}
			break
		}
		// rewrite date_add/date_sub function
		// date_add(col_name, "1 day"), will rewrite to date_add(col_name, number, unit)
		// Prepared execution rebinds the already-rewritten internal three-argument
		// form after replacing a parameter marker. Do not run the SQL-syntax
		// two-argument rewrite a second time; ordinary callers still cannot bind
		// the internal overload directly.
		if allowInternalFunctionArgs && len(args) == 3 {
			break
		}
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
	case "uuid", "uuid_v7", "uuid_v1", "uuid_v6":
		// uuid(interval 1 minute) generates an id whose embedded timestamp is
		// the evaluation-time wall clock shifted by the interval; rewrite the
		// INTERVAL expression to (count, unit) args like date_add does. The
		// resulting (count, unit) overload is internal — reject direct
		// multi-argument calls like uuid_v7(5, 3) so only the rewrite above
		// can reach it.
		if len(args) == 1 && args[0].Typ.Id == int32(types.T_interval) {
			args, err = resetIntervalFunction(ctx, args[0])
			if err != nil {
				return nil, err
			}
		} else if len(args) > 1 {
			return nil, moerr.NewInvalidArg(ctx, name+" function needs zero or one arg", len(args))
		}
	case "tmrank":
		// tmrank's public form is tmrank(v, INTERVAL n unit). Consume the raw
		// T_interval argument HERE -- before overload resolution and before
		// the publish-time standalone-interval postcondition -- and publish
		// the internal (v, count, unit) shape the catalog registers, exactly
		// as date_add publishes its converted overload (issue #29947).
		// Rebinding of the saved internal form (prepared re-binding and
		// projection refresh, both allowInternalFunctionArgs) passes through
		// so the registered overload re-resolves with refreshed types; the
		// grammar makes direct three-argument spellings unreachable from user
		// SQL, and ordinary binding still rejects them here.
		if allowInternalFunctionArgs && len(args) == 3 {
			break
		}
		if len(args) != 2 || args[1] == nil ||
			args[1].Typ.Id != int32(types.T_interval) {
			return nil, moerr.NewInvalidArg(ctx, "tmrank function needs one value argument and one INTERVAL width", len(args))
		}
		countSlot, unitSlot, convErr := bindTmRankWidthArgument(ctx, proc, args[1], "tmrank")
		if convErr != nil {
			return nil, convErr
		}
		args = []*Expr{args[0], countSlot, unitSlot}
	case "mo_win_truncate":
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, "truncate function need two args", len(args))
		}
		if types.T(args[0].Typ.Id) == types.T_timestamp {
			if timeWindowIntervalUsesMicrosecond(args[1]) && args[0].Typ.Scale < 6 {
				args[0].Typ.Scale = 6
			}
		} else {
			sourceType := makeTypeByPlan2Expr(args[0])
			targetType := types.T_datetime.ToType()
			function.SetTargetScaleFromSource(&sourceType, &targetType)
			if timeWindowIntervalUsesMicrosecond(args[1]) && targetType.Scale < 6 {
				targetType.Scale = 6
			}
			args[0], err = appendCastBeforeExpr(ctx, args[0], makePlan2Type(&targetType))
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
		} else if args[0].Typ.Id == int32(types.T_time) && args[1].Typ.Id == int32(types.T_interval) {
			// TIME +/- INTERVAL is DATE_ADD/DATE_SUB(TIME, ...), as in MySQL.
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_interval) && args[1].Typ.Id == int32(types.T_time) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[1], args[0])
		} else if intervalArithmeticTextOperand(args[0]) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_add"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if args[0].Typ.Id == int32(types.T_interval) && intervalArithmeticTextOperand(args[1]) {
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
		} else if isCollatedTextPlanType(args[0]) && isCollatedTextPlanType(args[1]) &&
			!isOctFunctionPlanExpr(args[0]) && !isOctFunctionPlanExpr(args[1]) {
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
		} else if args[0].Typ.Id == int32(types.T_time) && args[1].Typ.Id == int32(types.T_interval) {
			name = "date_sub"
			args, err = resetDateFunctionArgs(ctx, args[0], args[1])
		} else if intervalArithmeticTextOperand(args[0]) && args[1].Typ.Id == int32(types.T_interval) {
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
	case "unary_plus":
		// MySQL's parser drops unary plus, so +<temporal> keeps the operand's
		// native value and type instead of looking for a numeric overload.
		if len(args) == 1 && isUnaryPlusTemporalOperand(args[0]) {
			return args[0], nil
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
		if args[0].Typ.Id == int32(types.T_decimal128) || args[0].Typ.Id == int32(types.T_decimal64) ||
			args[0].Typ.Id == int32(types.T_decimal256) {
			// OCT reads the integer prefix of the decimal's exact text.
			// Going through FLOAT64 loses digits above 2^53.
			targetType := types.T_varchar.ToType()
			args[0], err = appendCastBeforeExpr(ctx, args[0], plan.Type{
				Id:          int32(types.T_varchar),
				Width:       targetType.Width,
				NotNullable: args[0].Typ.NotNullable,
			})
			if err != nil {
				return nil, err
			}
		}
	case "bit_and", "bit_or", "bit_xor":
		if len(args) != 1 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
		if storage, ok := storedMySQLSpecialTypeExpr(args[0]); ok {
			// ENUM/SET display labels must not enter the string conversion.
			// Resolve their ordinals/bitmaps through the existing integer domains.
			args[0] = storage
		} else {
			argType := makeTypeByPlan2Expr(args[0])
			if isBitwiseAggregateConversionInput(argType) {
				targetType := types.T_int64.ToType()
				args[0], err = appendBitwiseAggregateCastBeforeExpr(ctx, args[0], makePlan2Type(&targetType))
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
		if preparedStrToDateArgs(originalBoundExpr, name, args) {
			if len(args) == 3 {
				args[2] = DeepCopyExpr(originalBoundExpr.GetF().Args[2])
			} else {
				args = append(args, DeepCopyExpr(originalBoundExpr.GetF().Args[2]))
			}
			break
		}
		if len(args) != 2 {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}

		if !types.T(args[1].Typ.Id).IsMySQLString() && args[1].Typ.Id != int32(types.T_any) {
			return nil, moerr.NewInvalidArg(ctx, name+" function have invalid input args length", len(args))
		}
		if exprC := args[1].GetLit(); exprC != nil && !exprC.Isnull {
			sval, ok := exprC.Value.(*plan.Literal_Sval)
			if !ok {
				return nil, moerr.NewInvalidArg(ctx, name+" format", args[1])
			}
			tp, fsp := ExtractToDateReturnType(sval.Sval)
			args = append(args, makePlan2DateConstNullExprWithScale(tp, int32(fsp)))
		} else {
			// Lower dynamic formats to the legacy three-argument overload. This
			// keeps serialized plans executable by older CNs during rolling upgrades.
			args = append(args, makePlan2DateConstNullExprWithScale(types.T_datetime, 6))
		}
	case "unix_timestamp":
		if len(args) == 1 {
			if types.T(args[0].Typ.Id).IsMySQLString() {
				if exprC := args[0].GetLit(); exprC != nil {
					sval := exprC.Value.(*plan.Literal_Sval)
					tp := judgeUnixTimestampReturnType(sval.Sval)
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

		if rightList := args[1].GetList(); rightList != nil {
			if !partitionIn && len(rightList.List) > 1 && types.T(args[0].Typ.Id).IsDecimal() {
				expanded, err := normalizeDecimalIn(ctx, proc, name, args)
				if err != nil || expanded != nil {
					return expanded, err
				}
			}
			exactSingleComparison := len(rightList.List) == 1
			args[0], err = appendPadSpaceComparisonCastIfNeeded(ctx, args[0])
			if err != nil {
				return nil, err
			}
			typLeft := makeTypeByPlan2Expr(args[0])
			leftIsConstNull := typLeft.Oid == types.T_any && args[0].GetLit() != nil && args[0].GetLit().Isnull
			var inExprList, orExprList []*plan.Expr
			exactIntegerList := args[0].GetCol() != nil && typLeft.Oid.IsInteger()
			for _, item := range rightList.List {
				if !integerColumnStringLiteralFits(args[0], item) &&
					!(item.GetLit() != nil && makeTypeByPlan2Expr(item).Oid.IsInteger() && checkNoNeedCast(ctx, makeTypeByPlan2Expr(item), typLeft, item)) {
					exactIntegerList = false
					break
				}
			}

			for _, rightVal := range rightList.List {
				if _, ok := rightVal.Expr.(*plan.Expr_List); ok && !partitionIn {
					return nil, moerr.NewOperandColumns(ctx, 1)
				}
				if leftIsConstNull && !partitionIn {
					orExprList = append(orExprList, rightVal)
					continue
				}
				if numericInLeft != nil && isNumericInCandidate(rightVal) {
					orExprList = append(orExprList, rightVal)
					continue
				}
				inExpr, guardedInteger := rightVal, false
				if !partitionIn && len(rightList.List) > 1 && !exactIntegerList &&
					!checkNoNeedCast(ctx, makeTypeByPlan2Expr(rightVal), typLeft, rightVal) {
					if state := preparedBindingState(ctx); state != nil && state.selectStatement {
						inExpr, guardedInteger, err = bindPreparedIntegerValue(ctx, args[0], rightVal)
						if err != nil {
							return nil, err
						}
					}
				}
				// bf16/float16/float8/float4 items stay in the OR list, whose equalities
				// narrow in-range literals to the column type
				if partitionIn || exactIntegerList || guardedInteger ||
					(!typLeft.Oid.IsLowPrecisionFloat() && checkNoNeedCast(ctx, makeTypeByPlan2Expr(rightVal), typLeft, rightVal)) {
					// Keep the partition-IN coercion path unchanged. Ordinary IN can
					// retain an already same-typed constant cast; casting UUID to UUID
					// is both redundant and unsupported.
					if partitionIn || !makeTypeByPlan2Expr(inExpr).Eq(typLeft) {
						inExpr, err = appendCastBeforeExpr(ctx, inExpr, args[0].Typ)
						if err != nil {
							return nil, err
						}
					}
					inExpr, err = appendPadSpaceComparisonCastIfNeeded(ctx, inExpr)
					if err != nil {
						return nil, err
					}
					inExprList = append(inExprList, inExpr)
				} else {
					orExprList = append(orExprList, rightVal)
				}
			}

			// Use the positive IN comparison for SET bitmaps. A standalone
			// != can lose its exclusion when scan filters merge numeric domains.
			// Negate just that comparison to retain per-item AND filtering.
			mixedSetNotIn := name == "not_in" && (numericInLeft != nil ||
				isSetDisplayValueExpr(args[0]) && validMySQLSpecialDisplayCall(args[0].GetF()) && isMixedNumericInList(name, args))

			var newExpr *plan.Expr

			if len(inExprList) > 1 || partitionIn {
				rightList.List = inExprList
				inArgs, err := rewriteEnumTextPredicate(ctx, name, args, nil)
				if err != nil {
					return nil, err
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
				exprType.NotNullable = function.DeduceNotNullableForBinding(ctx, funcID, inArgs)
				newExpr = plan.NewFunctionExpr(exprType, getFunctionObjRef(funcID, name), inArgs)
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
			operator, combine := "=", "or"
			if name == "not_in" {
				operator, combine = "!=", "and"
			}
			for _, candidate := range orExprList {
				source := args[0]
				if numericInLeft != nil && isNumericInCandidate(candidate) {
					source = numericInLeft
				}
				left := DeepCopyExpr(source)
				left.AuxId = source.AuxId
				op := operator
				negateBitmap := mixedSetNotIn && isNumericInCandidate(candidate)
				if negateBitmap {
					op = "="
				}
				comparison, err := bindMixedInListComparison(ctx, op, left, candidate, exactSingleComparison)
				if err == nil && negateBitmap {
					comparison, err = BindFuncExprImplByPlanExpr(ctx, "not", []*Expr{comparison})
				}
				if err != nil {
					return nil, err
				}
				expanded = append(expanded, comparison)
			}
			return combinePlanExprsBalanced(ctx, combine, expanded)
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

	// OCT returns VARCHAR for compatibility with MySQL, but its result is still
	// a numeric string when consumed by arithmetic.  The generic string-plus
	// compatibility rule above intentionally rewrites VARCHAR + VARCHAR to
	// CONCAT, so direct OCT operands must enter the numeric operator lattice
	// explicitly.  Keep this narrow: ordinary text expressions must retain the
	// existing MatrixOne string-plus behavior.
	if isOctNumericContextFunction(name) {
		args, err = castOctFunctionArgsForNumericContext(ctx, args)
		if err != nil {
			return nil, err
		}
	}

	if name == "convert" {
		if err := bindConvertUsingCharset(ctx, args); err != nil {
			return nil, err
		}
	}
	if err := normalizeLagLeadOffsetParam(ctx, name, args); err != nil {
		return nil, err
	}
	if err := validateLagLeadOffsetLiteral(ctx, name, args); err != nil {
		return nil, err
	}

	// get args(exprs) & types
	argsLength := len(args)
	argsType := make([]types.Type, argsLength)
	for idx, expr := range args {
		argsType[idx] = makeTypeByPlan2Expr(expr)
	}
	if dateTarget, ok := dateFallbackType(name, args, argsType); ok {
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
	if err := normalizeNonConstantTemporalComparisonArgs(ctx, name, args, argsType); err != nil {
		return nil, err
	}

	var funcID int64
	var returnType types.Type
	var argsCastType []types.Type

	// get function definition
	lookupTypes := argsType
	if name == "json_quote" && len(args) == 1 {
		switch {
		case isUnresolvedPreparedParam(ctx, args[0]):
			// PREPARE metadata uses MySQL's maximum VARCHAR character bound. This
			// synthetic lookup type must not become an execution cast: the direct
			// ParamRef lets execute-time rebinding consume the complete value.
			lookupTypes = []types.Type{types.NewWithCharset(
				types.T_varchar, types.MaxVarcharLen/utf8.UTFMax, 0, types.CharsetUTF8)}
		case isNullExpr(args[0]) || (args[0].GetP() != nil && args[0].Typ.Id == int32(types.T_any)):
			// A static NULL has zero input characters, so JSON_QUOTE adds only the
			// two framing quotes to its nullable result bound.
			lookupTypes = []types.Type{types.NewWithCharset(
				types.T_varchar, 0, 0, types.CharsetUTF8)}
		}
	}
	// A prepared TIME boundary may already be represented by a decimal cast.
	// Resolve from its existing TIME provenance, as the ordinary binder does;
	// that envelope is not a genuine DECIMAL arithmetic domain.
	if isPreparedTemporalIntegerArithmetic(name) {
		hasTemporalPeer := false
		for i, arg := range args {
			if peer, ok := preparedTemporalNumericPeer(arg); ok && peer.Oid.IsDecimal() {
				// Copy once before changing a TIME lookup; argsType describes
				// the unchanged executable operands used later in this binder.
				if &lookupTypes[0] == &argsType[0] {
					lookupTypes = append([]types.Type(nil), lookupTypes...)
				}
				lookupTypes[i] = types.New(types.T_time, 0, peer.Scale)
				hasTemporalPeer = true
			}
		}
		if hasTemporalPeer {
			for i, arg := range args {
				cast := arg.GetF()
				if cast == nil || cast.Func == nil || cast.Func.ObjName != "cast" ||
					isExplicitPreparedCast(arg) || len(cast.Args) == 0 ||
					!types.T(cast.Args[0].Typ.Id).IsInteger() {
					continue
				}
				// The boundary cast executes the complete integer operand, but
				// overload lookup must retain that operand's original domain.
				lookupTypes[i] = makeTypeByPlan2Expr(cast.Args[0])
			}
		}
	}
	// MOD literal refinement is metadata-only; its existing casts must retain
	// the integer's full storage domain.
	if name == "+" || name == "-" || name == "*" {
		// Refinement is copy-on-write: keep argsType and the original lookup
		// immutable so runtime parameters can restore their declared domains.
		originalLookup := lookupTypes
		lookupTypes = refineDecimalArithmeticLiteralLookupTypes(name, args, lookupTypes)
		if original := originalBoundExpr.GetF(); original != nil && original.Func != nil &&
			strings.EqualFold(original.Func.ObjName, name) && len(original.Args) == len(args) {
			// EXECUTE values keep their declared domains; a materialized marker
			// is not a weak SQL literal even when it has no retained ParamRef.
			for i, original := range original.Args {
				if lookupTypes[i] != originalLookup[i] && (isExplicitPreparedCast(original) || len(preparedNumericValueParamPositions(original)) > 0) {
					lookupTypes[i] = originalLookup[i]
				}
			}
		}
	}
	var fGet function.FuncGetResult
	if stringDomainModes == nil {
		if state := preparedBindingState(ctx); state != nil {
			lookupTypes, stringDomainModes, err = preparedRegexpLookupDomains(ctx, name, args, lookupTypes, state.stringDomainParamLookup)
			if err != nil {
				return nil, err
			}
		} else {
			stringDomainModes = preparedRegexpStringDomainCheckModes(name, args)
		}
	}
	for i := 0; i < preparedRegexpCompatibilityStringOperandCount(name, len(args)); i++ {
		if !regexpOwnsBinaryCast(args[i]) || (i < len(stringDomainModes) &&
			stringDomainModes[i] == function.StringDomainCheckParamMarker) {
			continue
		}
		declared := regexpDeclaredStringType(args[i])
		if declared.Oid != types.T_varbinary && declared.Oid != types.T_blob {
			continue
		}
		// A fixed result declaration dominates runtime branch/value provenance.
		if stringDomainModes == nil {
			stringDomainModes = make([]function.StringDomainCheckMode, len(args))
		}
		stringDomainModes[i] = function.StringDomainCheckBinaryCast
		if declared.Oid == types.T_blob {
			stringDomainModes[i] = function.StringDomainCheckBinaryBlob
		}
	}
	if stringDomainModes != nil {
		fGet, err = function.GetFunctionByNameWithStringDomainCheckModes(
			ctx, name, lookupTypes, stringDomainModes)
	} else {
		fGet, err = function.GetFunctionByName(ctx, name, lookupTypes)
	}
	if err == nil && name == "bit_count" && len(lookupTypes) == 1 {
		if policy := bitCountDumpPolicy(ctx); policy != nil {
			oid := lookupTypes[0].Oid
			if coerced, ok := fGet.ShouldDoImplicitTypeCast(); ok {
				oid = coerced[0].Oid
			}
			if overload := releasedBitCountFloatOverload(oid); overload >= 0 {
				policy.sawFloat = true
				if policy.legacy {
					fGet, err = function.GetFunctionByNameWithOverload(ctx, name, lookupTypes, overload)
				}
			}
		}
	}
	if err == nil && isStatementDigestFunction(name) && len(args) == 1 && args[0] != nil {
		targetID, targetOverload := function.DecodeOverloadID(fGet.GetEncodedOverloadID())
		allowPublic := false
		if args[0].GetLit() != nil {
			if originalBoundExpr == nil {
				allowPublic = function.IsStatementDigestLiteralArg(ctx)
			} else if fn := originalBoundExpr.GetF(); fn != nil && fn.Func != nil {
				fid, overload := function.DecodeOverloadID(fn.Func.Obj)
				if fid == targetID &&
					!function.IsStatementDigestUndisclosedOverload(overload) {
					allowPublic = true
				}
			}
		}
		if !allowPublic {
			fGet, err = function.GetFunctionByNameWithOverload(
				ctx, name, lookupTypes, function.StatementDigestUndisclosedOverload(targetOverload))
		}
	}
	if err != nil {
		if name == "between" {
			return bindBetweenAsComparisons(ctx, args)
		}

		// A not-supported result is also the AST binder's signal to try UDF
		// resolution. Do not let a raw INTERVAL pseudo-value cross that
		// boundary. Other resolver failures, especially ErrInvalidArg from a
		// known builtin, are the established public diagnostic and must pass
		// through unchanged.
		if moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
			if intervalErr := rejectIntervalArgs(ctx, name, args); intervalErr != nil {
				return nil, intervalErr
			}
		}

		return nil, err
	}
	// Every successful function binding must consume the pseudo-type before it
	// can be published. Check this only after overload resolution so a known
	// builtin can preserve its established invalid-argument diagnostic (for
	// example GREATEST(INTERVAL, DATE) or INT + sub-day INTERVAL). Either
	// resolution fails normally or this postcondition prevents a raw interval
	// list from escaping in a successfully bound expression.
	if err := rejectIntervalArgs(ctx, name, args); err != nil {
		return nil, err
	}

	funcID = fGet.GetEncodedOverloadID()
	returnType = fGet.GetReturnType()
	if name == "mod" || name == "%" {
		metadataTypes := refineDecimalArithmeticLiteralLookupTypes(name, args, argsType)
		returnType = function.DecimalModReturnType(metadataTypes, returnType)
	}
	argsCastType, _ = fGet.ShouldDoImplicitTypeCast()
	// Literal-domain refinement participates in overload lookup, so the
	// physical arguments must honor a refined OID even when the selected
	// overload itself requires no additional cast.  In particular, leaving an
	// integer literal uncast after resolving DECIMAL + DECIMAL makes the decimal
	// kernel consume an integer vector with decimal scale semantics.
	if len(argsCastType) == 0 &&
		(name == "+" || name == "-" || name == "*") &&
		!sameFunctionArgumentTypes(argsType, lookupTypes) {
		argsCastType = lookupTypes
	}
	// CONVERT's executor consumes a VARCHAR cast, but its declared result bound
	// belongs to the pre-cast source type. Derive metadata before inserting the
	// execution cast so fixed numeric/temporal/UUID widths are not replaced by
	// VARCHAR(65535) and spuriously promoted to BLOB.
	if name == "convert" {
		returnType = function.ConvertReturnTypeForBinder(argsType)
	}
	if name == "convert_tz" && len(argsType) > 0 {
		// The implicit DATETIME cast used for overload lookup loses the source
		// precision. A constant string has the precision of its parsed value,
		// while a temporal column retains its declared precision.
		scale := argsType[0].Scale
		if argsType[0].Oid.IsMySQLString() {
			scale = 0
			if lit := args[0].GetLit(); lit != nil && !lit.Isnull {
				if value, ok := lit.Value.(*plan.Literal_Sval); ok {
					if _, err := types.ParseDatetime(value.Sval, MaxFsp); err == nil {
						scale = datetimeLiteralScale(value.Sval)
					}
				}
			}
		}
		returnType.Oid = types.T_datetime
		returnType.Scale = scale
		returnType.Width = scale
	}
	adjustControlFlowMetadata(name, args, argsType, &returnType, argsCastType)
	adjustDateFormatMetadata(ctx, name, args, &returnType)

	// Optimization: avoid casting columns in comparisons to preserve index usage
	switch name {
	case "=", "<", "<=", ">", ">=", "<>", "!=", "<=>":
		// != and <=> take this path only for bf16/float16/float8/float4 operands
		// (rounding the literal) and RuneX operands (packing it)
		if (name == "!=" || name == "<=>") && !anyLowPrecisionFloat(argsType) &&
			!argsType[0].Oid.IsRune() && (len(argsType) < 2 || !argsType[1].Oid.IsRune()) {
			break
		}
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

					// a RuneX column compares natively with a text literal it holds
					if colOid.IsRune() {
						return otherExpr != nil && checkNoNeedCast(ctx, otherType, colType, otherExpr)
					}

					// bf16/float16/float8/float4: a numeric literal inside the type's finite
					// range compares in the column's precision, rounded as a stored value is,
					// so a value equals the literal it was inserted from
					if colOid.IsLowPrecisionFloat() {
						if otherExpr == nil {
							return false
						}
						if !(otherOid.IsFloat() || otherOid.IsDecimal() || otherOid.IsInteger() || otherOid.IsMySQLString()) {
							return false
						}
						// the literal rounded as the CAST that narrows it rounds it; a value that
						// CAST rejects keeps the wide comparison
						v, ok := lowPrecisionLiteral(otherExpr)
						return ok && v.fits(colOid)
					}

					// For integers, check if constant value is within column type range
					if colOid.IsInteger() && otherOid.IsInteger() {
						// Use checkNoNeedCast to verify value range
						if otherExpr != nil && otherExpr.GetLit() != nil {
							return checkNoNeedCast(ctx, otherType, colType, otherExpr)
						}
						// v4.2 compared an integer expression to a column in the
						// column's domain even when the expression could be wider.
						return integerDomainFits(otherOid, colOid) || function.V42TableDumpBinding(ctx)
					}

					if colOid.IsInteger() && otherOid.IsDecimal() {
						return exactDecimalIntegerFits(otherExpr, colOid)
					}

					if (colOid == types.T_float32 && otherOid != types.T_float32) ||
						((colOid == types.T_float32 || colOid == types.T_float64) && colType.Width > 0 && colType.Scale >= 0) {
						// Mixed numeric comparisons resolve to DOUBLE. A row-dependent
						// peer cannot prove that narrowing it to FLOAT preserves results.
						return checkNoNeedCast(ctx, otherType, colType, otherExpr)
					}

					// For float types, check if conversion is safe
					if (colOid == types.T_float32 || colOid == types.T_float64) &&
						(otherOid == types.T_float32 || otherOid == types.T_float64 || otherOid.IsDecimal() || otherOid.IsInteger()) {
						// For literals, use checkNoNeedCast to verify range
						if otherExpr != nil && otherExpr.GetLit() != nil {
							return checkNoNeedCast(ctx, otherType, colType, otherExpr)
						}
						if preparedSourceBindings(ctx) == nil {
							return true
						}
						return colOid == types.T_float64 && otherOid == types.T_float32
					}

					// For decimal types, check scale compatibility
					if colOid.IsDecimal() && otherOid.IsDecimal() {
						// Reusing the column type is safe only when it can hold both
						// the integral and fractional parts of the other operand. A
						// scale-only check can narrow a Decimal256 expression back to
						// Decimal128 and overflow before the comparison is evaluated.
						colIntegralWidth := colType.Width - colType.Scale
						otherIntegralWidth := otherType.Width - otherType.Scale
						if colIntegralWidth < otherIntegralWidth {
							return false
						}
						if colType.Scale >= otherType.Scale {
							return true
						}
						// Check if the other value (constant) has trailing zeros that can be truncated
						if otherExpr != nil && hasTrailingZeros(otherExpr, otherType, colType.Scale) {
							return true
						}
						return false
					}
					if colOid.IsDecimal() && (otherOid == types.T_float32 || otherOid == types.T_float64) {
						return checkNoNeedCast(ctx, otherType, colType, otherExpr)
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

	refineDecimalRoundingReturnType(name, args, argsType, &returnType, function.LegacyDecimalIntermediatePrecision(ctx))

	// Geometry constructors with an explicit SRID argument record the SRID in
	// the result type's Width (geometry cells store bare WKB, so SRID lives in
	// the type). A direct prepared marker is admitted for the WKB constructor
	// and ST_SRID setter; ResetParamRefRule binds and validates its value at
	// execute time, while row-varying expressions remain unsupported.
	if returnType.Oid == types.T_geometry || returnType.Oid == types.T_geometry32 {
		switch name {
		case "st_geomfromtext", "st_geomfromwkb", "st_geomfrombinary", "st_geometryfromtext", "st_geometryfromwkb", "st_pointfromtext",
			"st_linefromtext", "st_polygonfromtext", "st_mpointfromtext", "st_mlinefromtext",
			"st_mpolyfromtext", "st_geomcollfromtext", "st_pointfromgeohash",
			"st_geomfromgeojson":
			if len(args) >= 2 {
				sourceIsNull := len(args) > 0 && geometrySRIDSourceIsNull(ctx, args[0])
				lit, ok := args[len(args)-1].Expr.(*plan.Expr_Lit)
				if !ok || lit.Lit == nil {
					if (name == "st_geomfromwkb" || name == "st_geomfrombinary" || name == "st_geometryfromwkb") &&
						isDirectPreparedGeometrySRIDArg(args[len(args)-1]) {
						returnType.Width = 0
						break
					}
					return nil, moerr.NewInvalidInput(ctx, "the SRID argument of a geometry constructor must be a constant integer")
				}
				iv, isNull, ok := geometrySRIDLiteralValue(lit.Lit)
				if !ok {
					return nil, moerr.NewInvalidInput(ctx, "the SRID argument of a geometry constructor must be a constant integer")
				}
				if isNull {
					returnType.Width = 0
					break
				}
				if sourceIsNull {
					// The SQL NULL geometry is the result regardless of the SRID
					// value. Do not report an SRID range error before NULL
					// propagation has a chance to take effect.
					returnType.Width = 0
					break
				}
				if err := validateGeometrySRID(iv); err != nil {
					return nil, err
				}
				returnType.Width = encodeGeometrySRIDWidth(uint32(iv), true)
			}
		case "st_srid":
			if len(args) == 2 {
				sourceIsNull := geometrySRIDSourceIsNull(ctx, args[0])
				lit, ok := args[1].Expr.(*plan.Expr_Lit)
				if !ok || lit.Lit == nil {
					if isDirectPreparedGeometrySRIDArg(args[1]) {
						returnType.Width = 0
						break
					}
					return nil, moerr.NewInvalidInput(ctx, "the SRID argument of ST_SRID must be a constant integer")
				}
				iv, isNull, ok := geometrySRIDLiteralValue(lit.Lit)
				if !ok {
					return nil, moerr.NewInvalidInput(ctx, "the SRID argument of ST_SRID must be a constant integer")
				}
				if isNull {
					returnType.Width = 0
					break
				}
				if sourceIsNull {
					returnType.Width = 0
					break
				}
				if err := validateGeometrySRID(iv); err != nil {
					return nil, err
				}
				returnType.Width = encodeGeometrySRIDWidth(uint32(iv), true)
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
				if checkNoNeedCast(ctx, argsType[0], argsType[1], args[0]) || integerColumnStringLiteralFits(args[1], args[0]) {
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
			if checkNoNeedCast(ctx, argsType[1], argsType[0], args[1]) || integerColumnStringLiteralFits(args[0], args[1]) {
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
			if argsType[0].IsVarlen() && checkNoNeedCast(ctx, argsType[1], argsType[0], args[1]) {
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
		if checkNoNeedCast(ctx, argsType[1], argsType[0], args[1]) && checkNoNeedCast(ctx, argsType[2], argsType[0], args[2]) {
			argsCastType = []types.Type{argsType[0], argsType[0], argsType[0]}
			fGet, err = function.GetFunctionByName(ctx, name, argsCastType)
			if err != nil {
				return nil, err
			}
			funcID = fGet.GetEncodedOverloadID()
		}

	case "in_range":
		if checkNoNeedCast(ctx, argsType[1], argsType[0], args[1]) && checkNoNeedCast(ctx, argsType[2], argsType[0], args[2]) {
			argsCastType = []types.Type{argsType[0], argsType[0], argsType[0], argsType[3]}
			fGet, err = function.GetFunctionByName(ctx, name, argsCastType)
			if err != nil {
				return nil, err
			}
			funcID = fGet.GetEncodedOverloadID()
		}

	case "timediff":
		if len(argsType) == len(argsCastType) {
			for i := range argsType {
				if int(argsType[i].Oid) == int(types.T_time) && int(argsCastType[i].Oid) == int(types.T_datetime) {
					return nil, moerr.NewInvalidInput(ctx, name+" function have invalid input args type")
				}
			}
		}
		if len(argsType) == 2 && types.T(argsType[0].Oid).IsMySQLString() && types.T(argsType[1].Oid).IsMySQLString() {
			// String columns and markers can carry any supported fraction. Only
			// validated literals can narrow the declared TIME precision.
			sourceArgs := args
			if originalBoundExpr != nil && originalBoundExpr.GetF() != nil && len(originalBoundExpr.GetF().Args) == 2 {
				sourceArgs = originalBoundExpr.GetF().Args
			}
			fsp := int32(0)
			for _, arg := range sourceArgs {
				literalFSP, ok := timediffLiteralFSP(arg)
				if !ok {
					fsp = 6
					break
				}
				fsp = max(fsp, literalFSP)
			}
			returnType.Scale = fsp
		}
		// CTAS and view materialization use Width as the persisted temporal
		// precision marker. Keep the string TIMEDIFF overload's FSP visible.
		returnType.Width = returnType.Scale

	case "time":
		if len(args) == 1 {
			source := args[0]
			if originalBoundExpr != nil && originalBoundExpr.Typ.Id == int32(types.T_time) {
				// A prepared handle keeps its bound result precision across
				// executions even when the current argument is re-materialized.
				returnType.Scale = originalBoundExpr.Typ.Scale
			} else if source.GetP() != nil || argsType[0].Oid == types.T_any {
				returnType.Scale = 6
			} else if types.T(argsType[0].Oid).IsMySQLString() {
				// The value of a string column or marker is unknown at bind time.
				// A validated literal can advertise its exact fractional width.
				returnType.Scale = 6
				if literal := source.GetLit(); literal != nil && !literal.Isnull {
					if text, ok := literal.GetValue().(*plan.Literal_Sval); ok && strings.TrimSpace(text.Sval) == "" {
						returnType.Scale = 0
					} else if fsp, ok := temporalLiteralFSP(source, false, function.ParseTimeExpressionText); ok {
						returnType.Scale = fsp
					}
				}
			}
			// CTAS and view DDL use Width when materializing temporal FSP.
			// Keep it aligned with the result's Scale so fractional values do
			// not become TIME(0) columns with hidden microseconds.
			returnType.Width = returnType.Scale
		}

	case "addtime", "subtime":
		// A direct prepared parameter has TIME(6) result metadata in MySQL.
		// Keep the string overload and its physical argument: an implicit cast
		// would reject invalid values before the function can return NULL.
		if len(args) == 2 && temporalDirectMarkerArgument(args, originalBoundExpr, 0) {
			returnType = types.New(types.T_time, 0, 6)
		} else if len(args) == 2 && (argsType[0].Oid == types.T_time || argsType[0].Oid == types.T_datetime || argsType[0].Oid == types.T_timestamp) {
			// A string duration contributes its known literal precision, or
			// FSP6 when its value is only available during execution.
			durationFSP := argsType[1].Scale
			if argsType[1].Oid.IsMySQLString() {
				durationFSP = 6
				if literalFSP, ok := timestampPairLiteralFSP(args[1], false); ok {
					durationFSP = literalFSP
				}
			}
			returnType.Scale = max(returnType.Scale, durationFSP)
		}
		if originalBoundExpr != nil {
			returnType.Scale = max(returnType.Scale, originalBoundExpr.Typ.Scale)
		}
		if returnType.Oid == types.T_time || returnType.Oid == types.T_datetime || returnType.Oid == types.T_timestamp {
			returnType.Scale = min(max(returnType.Scale, 0), 6)
			returnType.Width = returnType.Scale
		}

	case "maketime":
		// Hex and bit literals are represented as VARCHAR literals carrying
		// IsBin. Integral seconds retain TIME(0) metadata even when overload
		// resolution casts them to FLOAT, whose result advertises TIME(6).
		if len(args) == 3 {
			if literal := plan.NumericLiteralSource(args[2]); literal != nil && literal.IsBin {
				returnType.Scale = 0
			} else if types.T(args[2].Typ.Id).IsInteger() {
				returnType.Scale = 0
			}
		}
		returnType.Width = returnType.Scale

	case "from_unixtime":
		if len(args) == 1 && temporalDirectMarkerArgument(args, originalBoundExpr, 0) {
			returnType.Width, returnType.Scale = 6, 6
		}

	case "sec_to_time":
		returnType.Width = returnType.Scale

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

	case "current_timestamp", "now", "localtime", "localtimestamp", "sysdate", "current_time", "curtime":
		// The overloads use the default FSP because their return-type callback
		// receives only argument types. A literal FSP is nevertheless known at
		// bind time and must be reflected in the plan metadata. For a runtime
		// FSP expression, retain the timestamp family's conservative six-digit
		// bound; with no argument, the overload's MySQL default FSP=0 remains in
		// effect.
		if len(args) == 1 {
			if fsp, ok := temporalFunctionFSPFromPlanExpr(args[0]); ok {
				returnType.Scale = fsp
			} else if returnType.Oid == types.T_timestamp {
				returnType.Scale = 6
			}
		} else if len(args) == 0 && ctx.Value(tableDumpLegacyClockKey{}) != nil {
			switch name {
			case "current_timestamp", "now", "localtime", "localtimestamp":
				returnType.Scale = 6
			}
		}

	case "timestamp":
		if len(args) == 1 {
			if argsType[0].Oid == types.T_any || argsType[0].Oid.IsMySQLString() {
				returnType.Scale = 6
				if !temporalDirectMarkerArgument(args, originalBoundExpr, 0) {
					if fsp, ok := timestampPairLiteralFSP(args[0], true); ok {
						returnType.Scale = fsp
					}
				}
			}
			returnType.Width = returnType.Scale
		}
		// The pair overload advertises FSP=6 for string columns and parameters,
		// whose values are unknown while binding. For a direct string literal,
		// MySQL derives DATETIME(fsp) from the parsed value's fractional digits.
		if len(args) == 2 {
			fsp := int32(0)
			for i := range args {
				argumentFSP := argsType[i].Scale
				if argsType[i].Oid == types.T_any {
					argumentFSP = 6
				} else if types.T(args[i].Typ.Id) == types.T_varchar ||
					types.T(args[i].Typ.Id) == types.T_char ||
					types.T(args[i].Typ.Id) == types.T_text {
					argumentFSP = 6
					if literalFSP, ok := timestampPairLiteralFSP(args[i], i == 0); ok {
						argumentFSP = literalFSP
					}
				}
				if argumentFSP > fsp {
					fsp = argumentFSP
				}
			}
			returnType.Width = fsp
			returnType.Scale = fsp
		}

	case "timestampadd":
		if len(args) >= 3 {
			inputType := argsType[2]
			switch inputType.Oid {
			case types.T_date, types.T_datetime, types.T_timestamp:
				unit, known := timestampAddUnitFromPlanExpr(args[0])
				if !known {
					// A runtime unit can still be MICROSECOND, so retain a safe
					// upper bound until execution resolves it.
					if inputType.Oid == types.T_date {
						returnType = types.T_datetime.ToTypeWithScale(6)
					} else {
						// MySQL's temporal arithmetic returns DATETIME for a
						// TIMESTAMP operand. Keep the wall-clock result domain
						// independent from the source's timezone-aware storage type.
						returnType.Oid = types.T_datetime
						returnType.Scale = inputType.Scale
						if returnType.Scale < 6 {
							returnType.Scale = 6
						}
					}
					break
				}

				if inputType.Oid == types.T_date {
					if timestampAddDateUnit(unit) {
						returnType = types.T_date.ToType()
					} else {
						returnType = types.T_datetime.ToTypeWithScale(0)
						if unit == types.MicroSecond {
							returnType.Scale = 6
						}
					}
				} else {
					returnType.Oid = types.T_datetime
					returnType.Scale = inputType.Scale
					if unit == types.MicroSecond && returnType.Scale < 6 {
						returnType.Scale = 6
					}
				}
			}
		}

	case "date_add", "date_sub":
		if len(args) == 3 {
			inputType := argsType[0]
			switch inputType.Oid {
			case types.T_datetime, types.T_timestamp, types.T_time:
				returnType.Oid, returnType.Scale, returnType.Width = inputType.Oid, inputType.Scale, inputType.Width
				if inputType.Oid == types.T_timestamp {
					returnType.Oid = types.T_datetime
				}
				unit, known := dateFunctionUnitFromPlanExpr(args[2])
				if !known || unit == types.MicroSecond ||
					(inputType.Oid == types.T_time && argsType[1].Oid != types.T_int64 && unit != types.Hour_Minute) {
					if returnType.Scale < 6 {
						returnType.Scale = 6
					}
					if returnType.Width < returnType.Scale {
						returnType.Width = returnType.Scale
					}
				}
			}
		}

	case "repeat":
		refineRepeatLiteralReturnType(args, &returnType)

	case "substring", "substr", "mid":
		if argsType[0].Oid != types.T_blob {
			refineSubstringLiteralReturnType(args, &returnType)
		}

	case "left", "right":
		if argsType[0].Oid != types.T_blob {
			refineLeftRightLiteralReturnType(args, &returnType)
		}

	case "hex":
		// Keep the slice's BLOB type for its other consumers. HEX needs only
		// its proven payload bound to choose the result's metadata.
		if len(args) == 1 && argsType[0].Oid == types.T_blob {
			if bounded, ok := boundedBinaryBlobSliceType(args[0]); ok {
				if resolved, ok := function.GetFunctionByNameWithoutError(name, []types.Type{bounded}); ok {
					returnType = resolved.GetReturnType()
				}
			}
		}

	case "lpad", "rpad":
		refinePadLiteralReturnType(args, &returnType)

	case "python_user_defined_function":
		size := (argsLength - 2) / 2
		args = args[:size+1]
		argsLength = len(args)
		argsType = argsType[:size+1]
		if len(argsCastType) > 0 {
			argsCastType = argsCastType[:size+1]
		}

	case "lead", "lag":
		// For lead/lag window functions, the value argument (1st arg) and the
		// default value (3rd arg) must share one common result type, mirroring
		// MySQL: narrowing the default to the value type truncates longer
		// string defaults and rounds decimal ones (issue #29974).
		if len(args) >= 3 && !argsType[2].Eq(returnType) {
			if len(argsCastType) == 0 {
				argsCastType = append([]types.Type(nil), argsType...)
			}
			commonType, ok, typeErr := reconcileLagLeadDefaultType(ctx, args[2], argsType[0], argsType[2])
			if typeErr != nil {
				return nil, typeErr
			}
			if ok {
				// CHAR 重载的固定容量不能代表另一分支的完整字符串域。
				// 先规范为可扩容的 VARCHAR，再统一推导容量和 LOB 家族。
				if commonType.Oid == types.T_char {
					commonType.Oid = types.T_varchar
				} else if commonType.Oid == types.T_binary {
					// 固定 BINARY cast 会补 NUL，不能作为可变长度值的公共域。
					// BLOB 保留输入字节（包括原本的 NUL），并复用下方容量推导。
					commonType = types.New(types.T_blob, commonType.Width, 0)
				}
				// COALESCE's mixed string/numeric overload starts with a generic
				// VARCHAR capacity. Refine known display bounds, but never shrink
				// TEXT/BLOB (including their width-zero/unknown domains) to VARCHAR.
				if commonType.Oid == types.T_varchar || commonType.Oid == types.T_text || commonType.Oid == types.T_blob {
					// 重建公共字符串类型不能重置原有排序身份；字符集与版本必须一起传递。
					commonType = types.MergeStringCollationMetadata(commonType, []types.Type{argsType[0], argsType[2]})
					adjustControlFlowVarcharMetadata(args, argsType, []int{0, 2}, &commonType)
					// An ordinary TEXT result has width zero even for bounded
					// character inputs. Derive their capacity from the inputs
					// below. Other conversions (e.g. JSON) may be unbounded.
					bothText := isCharacterStringType(args[0].Typ.Id) && isCharacterStringType(args[2].Typ.Id)
					unbounded := commonType.Width == 0 && !bothText
					for _, idx := range []int{0, 2} {
						if argsType[idx].Oid == types.T_blob {
							// 提升家族时也要保留 BLOB 的二进制类型身份。
							commonType = types.New(types.T_blob, commonType.Width, 0)
						} else if argsType[idx].Oid == types.T_text && commonType.Oid != types.T_blob {
							commonType.Oid = types.T_text
						}
						if argsType[idx].Oid == types.T_text || argsType[idx].Oid == types.T_blob {
							unbounded = unbounded || argsType[idx].Width == 0
						}
					}
					for _, idx := range []int{0, 2} {
						if !argsType[idx].Oid.IsMySQLString() {
							continue
						}
						width := int64(argsType[idx].Width)
						if _, known := controlFlowStringWidth(args[idx], argsType[idx]); !known {
							unbounded = true
						}
						// VARCHAR/CHAR widths count characters, LOB limits count
						// bytes. Convert only when the final family is a LOB.
						if (commonType.Oid == types.T_text || commonType.Oid == types.T_blob) &&
							(argsType[idx].Oid == types.T_char || argsType[idx].Oid == types.T_varchar) {
							width *= int64(controlFlowMaxBytesPerCharacter(argsType[idx].Charset))
						}
						commonType.Width = max(commonType.Width, int32(min(width, int64(types.MaxLongTextLen))))
					}
					if unbounded {
						// Width zero casts are unbounded at runtime, but persist as
						// ordinary TEXT/BLOB with a 65535-byte assignment limit.
						// Publish the largest SQL-valid LOB domain instead.
						if commonType.Oid == types.T_varchar {
							commonType.Oid = types.T_text
						}
						commonType.Width = types.MaxLongTextLen
					} else if commonType.Oid == types.T_text || commonType.Oid == types.T_blob {
						// Use a real SQL subtype, never an arbitrary byte count
						// which would be exported as a narrower ordinary TEXT/BLOB.
						switch {
						case commonType.Width <= types.MaxTinyTextLen:
							commonType.Width = types.MaxTinyTextLen
						case commonType.Width <= types.MaxStringSize:
							commonType.Width = 0 // Proven to fit ordinary TEXT/BLOB.
						case commonType.Width <= types.MaxMediumTextLen:
							commonType.Width = types.MaxMediumTextLen
						default:
							commonType.Width = types.MaxLongTextLen
						}
					}
				}
				returnType = commonType
				argsCastType[0] = commonType
				argsCastType[2] = commonType
			} else {
				// Fallback for the domainless NULL default and irreconcilable
				// types: keep the historical narrowing of the default value.
				argsCastType[2] = returnType
			}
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
				// BOOL has no direct DECIMAL cast. Preserve its numeric 0/1
				// value through INT64 before applying the window's exact domain.
				if (name == "lag" || name == "lead") && argsType[idx].Oid == types.T_bool && castType.Oid.IsDecimal() {
					integerType := types.T_int64.ToType()
					args[idx], err = appendCastBeforeExpr(ctx, args[idx], makePlan2Type(&integerType))
					if err != nil {
						return nil, err
					}
				}
				// BIT 到字符串的直接转换保留位载荷字节；这些函数把 BIT
				// 视为无符号数值，因此先转 UINT64，再生成完整十进制字符串。
				if argsType[idx].Oid == types.T_bit &&
					(((name == "least" || name == "greatest") &&
						(castType.Oid == types.T_char || castType.Oid == types.T_varchar || castType.Oid == types.T_text)) ||
						((name == "lag" || name == "lead") && castType.Oid.IsMySQLString())) {
					uint64Type := types.T_uint64.ToType()
					args[idx], err = appendCastBeforeExpr(ctx, args[idx], makePlan2Type(&uint64Type))
					if err != nil {
						return nil, err
					}
				}
				typ := makePlan2Type(&castType)
				if castType.Oid.IsMySQLString() && args[idx].Typ.CollationCoercibilitySet {
					// Overload adaptation (including width promotion) is transparent
					// to provenance. Runtime types do not carry these plan fields.
					typ.CollationCoercibility = args[idx].Typ.CollationCoercibility
					typ.CollationCoercibilitySet = true
					typ.CollationMergeConflict = args[idx].Typ.CollationMergeConflict
				}
				if isPadSpaceComparisonFunction(name) &&
					argsType[idx].DeclaredType().Oid == types.T_char && castType.Oid == types.T_varchar {
					args[idx], err = appendComparisonCastBeforeExpr(ctx, args[idx], typ)
				} else if (isDecimalComparisonOperator(name) || name == "between") &&
					argsType[idx].Oid.IsMySQLString() && castType.Oid == types.T_time {
					// A TIME column's string boundary retains comparison policy;
					// expression CAST's invalid-to-NULL behavior does not apply.
					args[idx], err = appendComparisonCastBeforeExpr(ctx, args[idx], typ)
				} else if name == "char" &&
					(argsType[idx].Oid == types.T_float32 || argsType[idx].Oid == types.T_float64) &&
					castType.Oid == types.T_int64 {
					// MySQL's CHAR(float) uses the DOUBLE round-to-even contract.
					// The ordinary implicit float-to-integer cast is intentionally
					// round-half-away-from-zero for other SQL expressions, so keep this
					// correction local to CHAR instead of changing global arithmetic or
					// cast semantics.
					args[idx], err = appendExplicitCastBeforeExpr(ctx, args[idx], typ)
				} else if mysqlNumericPrefixBitwiseArg(name, idx, len(args), argsType[idx], castType) ||
					mysqlNumericPrefixFunctionArg(name, idx, len(args), argsType[idx], castType) {
					args[idx], err = appendComparisonCastBeforeExpr(ctx, args[idx], typ)
				} else if name == "json_objectagg" && idx == 0 && argsType[idx].Oid == types.T_json {
					// Member names use serialized JSON. An implicit cast would
					// conflate the JSON string "10" with the number 10.
					args[idx], err = appendExplicitCastBeforeExpr(ctx, args[idx], typ)
				} else if (name == "lag" || name == "lead") && argsType[idx].Oid == types.T_json && castType.Oid == types.T_blob {
					// Only this value/default boundary needs JSON's serialized document.
					// An implicit JSON string cast would remove quotes, while a JSON
					// result would encode the binary branch as base64.
					args[idx], err = appendExplicitCastBeforeExpr(ctx, args[idx], typ)
				} else {
					args[idx], err = appendCastBeforeExpr(ctx, args[idx], typ)
				}
				if err != nil {
					return nil, err
				}
			}
		}
	}
	if isPadSpaceComparisonFunction(name) {
		for idx := range args {
			args[idx], err = appendPadSpaceComparisonCastIfNeeded(ctx, args[idx])
			if err != nil {
				return nil, err
			}
		}
	}
	// Temporal precision is also the display width stored in derived schemas.
	// Keep the two metadata fields aligned after unit-dependent refinement.
	switch name {
	case "date_add", "date_sub", "timestampadd", "str_to_date", "to_date":
		if returnType.Oid == types.T_datetime || returnType.Oid == types.T_timestamp || returnType.Oid == types.T_time {
			returnType.Width = returnType.Scale
		}
	}

	// return new expr
	Typ := makePlan2Type(&returnType)
	if name == "serial_extract" && returnType.Oid == types.T_enum {
		// The runtime type omits ENUM members. Preserve the declared result
		// domain so assignment restores the stored ordinal without converting
		// it through a different (or empty) domain.
		Typ.Enumvalues = args[2].Typ.Enumvalues
	}
	Typ.NotNullable = function.DeduceNotNullableForBinding(ctx, funcID, args)
	if err := setExpressionCollation(ctx, name, args, &Typ); err != nil {
		return nil, err
	}
	if returnType.Oid == types.T_char || returnType.Oid == types.T_varchar || returnType.Oid == types.T_text {
		for _, idx := range padSpaceValueArgumentIndexes(name, len(args)) {
			if hasPadSpaceStringProvenance(args[idx]) {
				Typ.PadSpace = true
				break
			}
		}
	}
	result := &Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: getFunctionObjRef(funcID, name),
				Args: args,
			},
		},
		Typ: Typ,
	}
	if preparedCalendarResult != nil {
		// Keep raw components until arithmetic owns its row diagnostics, then
		// preserve the prepared consumer's independently inferred result type.
		return appendCastBeforeExpr(ctx, result, makePlan2Type(preparedCalendarResult))
	}
	return result, nil
}

// XPath configuration is execution-invariant, not merely constant within one
// vector batch. Prepared markers are rebound on every execution; columns and
// session variables must not become admissible because a batch has one row.
func isXMLXPathConstant(expr *Expr) bool {
	if expr == nil {
		return false
	}
	if expr.GetP() != nil {
		return true
	}
	if function.IsFoldCandidate(expr, false) {
		return true
	}
	f := expr.GetF()
	if f == nil || f.Func == nil {
		return false
	}
	ov, ok := function.GetFunctionByIdWithoutError(f.Func.Obj)
	if !ok || ov.IsVolatile() || ov.IsRealTimeRelated() {
		return false
	}
	for _, arg := range f.Args {
		if !isXMLXPathConstant(arg) {
			return false
		}
	}
	return true
}

func isJSONSearchName(name string) bool {
	return len(name) == len("json_search") && (name == "json_search" || strings.ToLower(name) == "json_search")
}

// validateJSONSearchEscape enforces the binder-owned constant escape contract.
// The folded value also supplies the mode-dependent empty-escape diagnostic
// before runtime document NULL can suppress it.
func validateJSONSearchEscape(
	ctx context.Context,
	proc *process.Process,
	name string,
	args []*Expr,
) error {
	if len(args) < 4 || args[3] == nil || !isJSONSearchName(name) {
		return nil
	}
	escape := args[3]
	if !function.IsConstantArgument(escape) {
		return moerr.NewWrongArguments(ctx, "json_search")
	}
	escapeType, err := types.TypeFromPlan(escape.Typ)
	if err != nil {
		return err
	}
	if function.JSONSearchNumericStringArgument(escapeType) {
		// LIKE validates the escape after converting its scalar value to text.
		target := types.T_varchar.ToType()
		cast, err := appendCastBeforeExpr(ctx, escape, target.PlanType())
		if err != nil {
			return err
		}
		escape = cast
		escapeType = target
		args[3] = cast
	}
	if defines.IsNoEvaluationViewBinding(ctx) {
		return nil
	}
	binaryEscape := types.StaticStringDomain(escapeType) == types.StringDomainBinary
	if proc == nil || escape.GetLit() != nil {
		return validateJSONSearchEscapeValue(ctx, proc, escape.GetLit(), binaryEscape)
	}

	// Evaluate the entire expression so CASE and other lazy functions retain
	// their branch semantics. A metadata-only bind never reaches this path.
	vec, free, warned, err := rule.EvaluateConstantExpression(
		processForBoundExpr(ctx, escape, proc), escape, batch.EmptyForConstFoldBatch)
	if err != nil {
		return err
	}
	defer free()
	if vec == nil || vec.Length() != 1 {
		return moerr.NewWrongArguments(ctx, "json_search")
	}
	literal := rule.GetConstantValue(vec, false, 0, rule.ExprStringSource(escape, proc))
	if literal == nil {
		return moerr.NewWrongArguments(ctx, "json_search")
	}
	if err := validateJSONSearchEscapeValue(ctx, proc, literal, binaryEscape); err != nil {
		return err
	}
	if warned {
		// Preserve execution diagnostics without skipping escape validation.
		return nil
	}
	rule.PreserveFoldedLiteralStringDomain(escape, literal)
	folded := *escape
	folded.Expr = &plan.Expr_Lit{Lit: literal}
	args[3] = &folded
	return nil
}

func validateJSONSearchEscapeValue(
	ctx context.Context,
	proc *process.Process,
	literal *plan.Literal,
	binaryEscape bool,
) error {
	if literal == nil || literal.Isnull {
		return nil
	}
	value, ok := literal.Value.(*plan.Literal_Sval)
	if !ok || !function.ValidJSONSearchEscape([]byte(value.Sval), binaryEscape || literal.IsBin) {
		return moerr.NewWrongArguments(ctx, "json_search")
	}
	if value.Sval != "" || proc == nil {
		return nil
	}
	mode := proc.GetSessionInfo().SqlMode
	if resolver := proc.GetResolveVariableFunc(); resolver != nil {
		if resolved, err := resolver("sql_mode", true, false); err == nil {
			if sessionMode, ok := resolved.(string); ok {
				mode = sessionMode
			}
		}
	}
	if mode == process.EmptySqlModeSentinel {
		mode = ""
	}
	if mysqlparser.HasSQLMode(mode, "NO_BACKSLASH_ESCAPES") {
		return moerr.NewWrongArguments(ctx, "json_search")
	}
	return nil
}

// reconcileLagLeadDefaultType refines COALESCE's common domain for LAG/LEAD.
// Decimal values must retain their scale and have room for the default's
// integer digits; a literal needs only its actual digits, while a column or
// parameter requires its full type domain. An unrepresentable exact domain
// is an error, not permission to fall back to a narrowing cast.
func reconcileLagLeadDefaultType(ctx context.Context, defaultExpr *Expr, valueArg, defaultArg types.Type) (types.Type, bool, error) {
	if valueArg.Oid == types.T_any {
		if defaultArg.Oid == types.T_any {
			return types.Type{}, false, nil
		}
		// A domainless value NULL does not require a TEXT result. The typed
		// default supplies the only value domain and therefore the result type.
		valueArg = defaultArg
	} else if defaultArg.Oid == types.T_any {
		// Keep the historical value-domain handling for a domainless default.
		return types.Type{}, false, nil
	}
	if (valueArg.Oid == types.T_json && (defaultArg.Oid == types.T_binary || defaultArg.Oid == types.T_varbinary || defaultArg.Oid == types.T_blob)) ||
		(defaultArg.Oid == types.T_json && (valueArg.Oid == types.T_binary || valueArg.Oid == types.T_varbinary || valueArg.Oid == types.T_blob)) {
		// JSON's binary casts preserve an opaque payload when JSON is the result.
		// A binary common domain instead carries the serialized JSON document and
		// the other branch's original bytes, including non-UTF-8 and NUL bytes.
		return types.New(types.T_blob, 0, 0), true, nil
	}
	valueWidth, valueTemporal := temporalDisplayWidthForVarchar(valueArg)
	defaultWidth, defaultTemporal := temporalDisplayWidthForVarchar(defaultArg)
	if valueTemporal && defaultTemporal {
		if (valueArg.Oid == types.T_time) != (defaultArg.Oid == types.T_time) {
			// TIME 是带符号的时长，不是日期上的时刻。转换成 DATE 会丢值，
			// 转成 DATETIME 又会引入今天；用有界字符串保留两个完整值域。
			return types.New(types.T_varchar, max(valueWidth, defaultWidth), 0), true, nil
		}
		oid := valueArg.Oid
		if oid != defaultArg.Oid {
			// 日期类混合使用范围更宽的 DATETIME，不能收窄为 DATE/TIMESTAMP。
			oid = types.T_datetime
		}
		scale := max(valueArg.Scale, defaultArg.Scale)
		return types.New(oid, scale, scale), true, nil
	}
	if valueTemporal != defaultTemporal {
		scalar, temporalWidth := valueArg, defaultWidth
		if valueTemporal {
			scalar, temporalWidth = defaultArg, valueWidth
		}
		if scalar.IsNumeric() || scalar.Oid == types.T_bool || scalar.Oid == types.T_year {
			// 数值不是编码后的日期；用显示域合并，避免时间解析造成 NULL、
			// 报错或舍入。FLOAT 无已知显示上界时保持未知容量。
			width, known := controlFlowStringWidth(nil, scalar)
			switch scalar.Oid {
			case types.T_bit:
				width, known = 20, true
			case types.T_year:
				width, known = 4, true
			case types.T_bool:
				width, known = 1, true
			}
			if known {
				return types.New(types.T_varchar, max(width, temporalWidth), 0), true, nil
			}
			return types.New(types.T_varchar, 0, 0), true, nil
		}
	}
	if (valueArg.IsNumeric() && defaultArg.Oid == types.T_bool) ||
		(valueArg.Oid == types.T_bool && defaultArg.IsNumeric()) {
		// A Boolean contributes 0/1 to a numeric value domain. COALESCE's
		// Boolean overload instead truth-converts the numeric operand.
		numeric := valueArg
		digits := int32(1)
		if valueArg.Oid == types.T_bool {
			numeric = defaultArg
		} else if lit := defaultExpr.GetLit(); lit != nil {
			if value, ok := lit.Value.(*plan.Literal_Bval); lit.Isnull || (ok && !value.Bval) {
				digits = 0
			}
		}
		if !numeric.Oid.IsDecimal() {
			return numeric, true, nil
		}
		common, ok := mergeExactDecimalComparisonType(makePlan2Type(&numeric), plan.Type{Width: digits})
		if !ok || common.Width > 65 {
			return types.Type{}, false, moerr.NewOutOfRange(ctx, "DECIMAL", "LAG/LEAD common precision exceeds SQL limit 65")
		}
		return types.New(types.T(common.Id), common.Width, common.Scale), true, nil
	}
	if (valueArg.Oid == types.T_bit || valueArg.Oid == types.T_year) && defaultArg.Oid.IsDecimal() {
		// 将 DECIMAL 对齐到前面；原默认表达式不是 BIT/YEAR 源值，
		// 因此交换后按完整声明域合并，不借用错误的字面量宽度。
		valueArg, defaultArg = defaultArg, valueArg
		defaultExpr = nil
	}
	if valueArg.Oid.IsDecimal() && (defaultArg.Oid.IsInteger() || defaultArg.Oid == types.T_bit || defaultArg.Oid == types.T_year) {
		// Zero fits even DECIMAL(M,M); it needs no extra integer digit.
		digits, known := decimalIntegerWidth(defaultExpr, defaultArg, true)
		if defaultArg.Oid == types.T_bit && !known {
			bits := defaultArg.Width
			if bits <= 0 || bits > 64 {
				bits = 64
			}
			digits = int32(len(strconv.FormatUint(math.MaxUint64>>uint(64-bits), 10)))
		}
		if defaultArg.Oid == types.T_year && !known {
			// YEAR 的完整年份域最多四位，不按物理整数重载丢弃小数。
			digits = 4
		}
		if lit := defaultExpr.GetLit(); lit != nil && lit.Isnull {
			digits = 0
		}
		common, ok := mergeExactDecimalComparisonType(makePlan2Type(&valueArg), plan.Type{Width: digits})
		// The shared exact-arithmetic helper permits 76 internal digits, but
		// this public result must remain expressible in persisted SQL DDL.
		if !ok || common.Width > 65 {
			return types.Type{}, false, moerr.NewOutOfRange(ctx, "DECIMAL", "LAG/LEAD common precision exceeds SQL limit 65")
		}
		return types.New(types.T(common.Id), common.Width, common.Scale), true, nil
	}
	// YEAR 的完整值域可由 INT16 表示，但不能用 YEAR 接收普通数值。
	if valueArg.Oid == types.T_year && defaultArg.IsNumeric() {
		valueArg = types.T_int16.ToType()
	}
	if defaultArg.Oid == types.T_year && valueArg.IsNumeric() {
		defaultArg = types.T_int16.ToType()
	}
	// BIT's payload is an unsigned integer. Resolve other numeric mixtures
	// using that domain instead of the physical BIT overload's cast costs.
	if valueArg.Oid == types.T_bit && defaultArg.IsNumeric() {
		valueArg = types.T_uint64.ToType()
	}
	if defaultArg.Oid == types.T_bit && valueArg.IsNumeric() {
		defaultArg = types.T_uint64.ToType()
	}
	resolved, err := function.GetFunctionByName(ctx, "coalesce", []types.Type{valueArg, defaultArg})
	if err != nil {
		if defaultArg.Oid.IsDecimal() && (valueArg.Oid.IsDecimal() || valueArg.Oid.IsInteger()) {
			return types.Type{}, false, moerr.NewOutOfRange(ctx, "DECIMAL", "LAG/LEAD common precision exceeds SQL limit 65")
		}
		return types.Type{}, false, nil
	}
	// Cast targets carry the aligned decimal scale and string capacity.
	ret := resolved.GetReturnType()
	if targets, shouldCast := resolved.ShouldDoImplicitTypeCast(); shouldCast && len(targets) == 2 {
		ret = targets[0]
	}
	if ret.Oid == types.T_any {
		return types.Type{}, false, nil
	}
	// COALESCE 按转换成本选择的数值/布尔/时间重载会丢失字符串内容。
	// 窗口必须保留两个分支的值域，不能因未使用的默认值改写源值。
	// 先选未知容量的字符串域，再由调用方统一推导容量及 SQL LOB 子类型。
	// BOOL 在 mixedStringNumericToVarchar 中按数值处理（issue #31294），
	// 其 VARCHAR(65535) 结果同样不能收窄另一分支的 TEXT/BLOB 值域。
	boolMixedString := (valueArg.Oid == types.T_bool && defaultArg.Oid.IsMySQLString()) ||
		(defaultArg.Oid == types.T_bool && valueArg.Oid.IsMySQLString())
	if (!ret.Oid.IsMySQLString() || boolMixedString) && (valueArg.Oid.IsMySQLString() || defaultArg.Oid.IsMySQLString()) {
		if valueArg.Oid == types.T_blob || defaultArg.Oid == types.T_blob ||
			valueArg.Oid == types.T_binary || defaultArg.Oid == types.T_binary ||
			valueArg.Oid == types.T_varbinary || defaultArg.Oid == types.T_varbinary {
			return types.New(types.T_blob, 0, 0), true, nil
		}
		return types.New(types.T_varchar, 0, 0), true, nil
	}
	if ret.Oid.IsDecimal() && ret.Width > 65 {
		return types.Type{}, false, moerr.NewOutOfRange(ctx, "DECIMAL", "LAG/LEAD common precision exceeds SQL limit 65")
	}
	return ret, true, nil
}

func sameFunctionArgumentTypes(left, right []types.Type) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !left[i].Eq(right[i]) {
			return false
		}
	}
	return true
}

// refineDecimalRoundingReturnType applies the exact-numeric metadata rules
// which depend on a constant digits argument and therefore cannot be expressed
// by an overload's type-only return callback.
func refineDecimalRoundingReturnType(name string, args []*plan.Expr, argsType []types.Type, returnType *types.Type, legacyPrecision bool) {
	if len(argsType) == 0 || !argsType[0].IsDecimal() {
		return
	}
	input := argsType[0]
	integerDigits := input.Width - input.Scale
	if !legacyPrecision && len(args) == 2 && args[1].GetLit() == nil {
		switch name {
		case "round":
			// Nearest rounding can grow the coefficient by one digit.
			returnType.Width = min(input.Width+1, maxDecimalPrecisionForRounding(input.Oid))
		case "ceil", "ceiling", "floor":
			// Directed rounding can reach any supported position. Until the
			// runtime constant is known, retain the full family bound and scale.
			returnType.Width = maxDecimalPrecisionForRounding(input.Oid)
		}
		return
	}

	switch name {
	case "ceil", "ceiling", "floor":
		digits := int64(0)
		if len(args) == 2 {
			literal := args[1].GetLit()
			if literal == nil || literal.Isnull {
				return
			}
			value, ok := literal.GetValue().(*plan.Literal_I64Val)
			if !ok {
				return
			}
			digits = value.I64Val
		} else if len(args) != 1 {
			return
		}

		// Keep the decimal physical type so a plan produced by an upgraded CN
		// remains executable by older CNs during a rolling upgrade.  Only the
		// precision and scale metadata may be refined here.
		if digits >= int64(input.Scale) {
			return
		}
		resultScale := int32(0)
		if digits > 0 {
			resultScale = int32(digits)
		}
		precision := integerDigits + resultScale + 1 // reserve a carry digit
		if digits < 0 && !legacyPrecision {
			// CEIL(1, -35) is 10^35 regardless of the input precision.
			// Bound the position before negating, including INT64_MIN. The
			// existing execution guards still reject unsupported positions.
			position := max(digits, -int64(maxDecimalPrecisionForRounding(input.Oid)))
			precision = max(precision, 1-int32(position))
		}
		if precision < 1 {
			precision = 1
		}
		// A carry may require one more integer digit, but the result keeps the
		// input decimal family for rolling-upgrade compatibility. Do not publish
		// metadata wider than that family can represent (in particular,
		// DECIMAL(65,0) with a negative digits argument must stay precision 65).
		precision = min(precision, maxDecimalPrecisionForRounding(input.Oid))
		returnType.Width = precision
		returnType.Scale = resultScale

	case "round", "truncate":
		digits := int64(0)
		if len(args) == 2 {
			literal := args[1].GetLit()
			if literal == nil || literal.Isnull {
				return
			}
			value, ok := literal.GetValue().(*plan.Literal_I64Val)
			if !ok {
				return
			}
			digits = value.I64Val
		} else if len(args) != 1 {
			return
		}

		// Keep the conservative negative-D envelope, but reserve an integer
		// carry for ROUND: e.g. a precision-30 product can round to 10^30.
		// TRUNCATE cannot carry. Retain the existing decimal family and cap.
		if digits < 0 {
			if name == "round" && !legacyPrecision {
				returnType.Width = max(input.Width, min(integerDigits+1, maxDecimalPrecisionForRounding(input.Oid)))
			}
			returnType.Scale = 0
			return
		}
		if digits >= int64(input.Scale) {
			return
		}

		resultScale := int32(digits)
		precision := integerDigits + resultScale
		if name == "round" {
			precision++ // reserve a carry digit
		}
		if precision < 1 {
			precision = 1
		}
		returnType.Width = precision
		returnType.Scale = resultScale
	}
}

func maxDecimalPrecisionForRounding(oid types.T) int32 {
	switch oid {
	case types.T_decimal64:
		return 18
	case types.T_decimal128:
		return 38
	case types.T_decimal256:
		return 65
	default:
		return 1
	}
}

func isCollatedTextPlanType(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch types.T(expr.Typ.Id) {
	case types.T_char, types.T_varchar, types.T_text:
		return true
	default:
		return false
	}
}

func isOctFunctionPlanExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.GetObjName(), "oct")
}

func isOctNumericContextFunction(name string) bool {
	switch name {
	case "+", "-", "*", "/", "%", "div", "mod", "unary_minus":
		return true
	default:
		return false
	}
}

func castOctFunctionArgsForNumericContext(ctx context.Context, args []*plan.Expr) ([]*plan.Expr, error) {
	floatType := types.T_float64.ToType()
	for idx, arg := range args {
		if !isOctFunctionPlanExpr(arg) {
			continue
		}
		cast, err := appendCastBeforeExpr(ctx, arg, makePlan2Type(&floatType))
		if err != nil {
			return nil, err
		}
		args[idx] = cast
	}
	return args, nil
}

func refineRepeatLiteralReturnType(args []*plan.Expr, returnType *types.Type) {
	if len(args) != 2 {
		return
	}
	countLiteral := args[1].GetLit()
	if countLiteral == nil {
		return
	}
	count, ok := literalSignedValue(countLiteral)
	if !ok || count < 0 {
		return
	}
	binary := returnType.Charset == types.CharsetBinary
	sourceWidth, known := stringExprBound(args[0], binary)
	if !known {
		return
	}
	if sourceWidth != 0 && uint64(count) > math.MaxUint64/sourceWidth {
		return
	}
	refineKnownStringResultType(returnType, sourceWidth*uint64(count), binary)
}

func refineSubstringLiteralReturnType(args []*plan.Expr, returnType *types.Type) {
	if len(args) != 2 && len(args) != 3 {
		return
	}

	if possibleStringDomainsForExpr(args[0]) != possibleStringDomainBinary {
		if len(args) == 3 {
			refineCharacterSliceLiteralWidth(args[0], args[2], returnType)
		}
		return
	}
	binary := true

	var (
		bound      uint64
		boundKnown bool
	)
	if len(args) == 3 {
		if length, known := binarySubstringLengthBound(args[2].GetLit()); known {
			if length == 0 {
				refineKnownStringResultType(returnType, 0, binary)
				return
			}
			bound = length
			boundKnown = true
		}
	}

	if sourceBound, known := stringExprBound(args[0], binary); known {
		// The source bound remains sound for a dynamic start; a literal start
		// can only tighten it further.
		if startBound, startKnown := binarySubstringStartBound(sourceBound, args[1].GetLit()); startKnown && startBound < sourceBound {
			sourceBound = startBound
		}
		if !boundKnown || sourceBound < bound {
			bound = sourceBound
		}
		boundKnown = true
	}

	if !boundKnown {
		return
	}

	// Binary SUBSTRING is byte-preserving. The source bound, a constant start,
	// and a constant length are independent truthful upper bounds, even when
	// one of the other inputs is dynamic or the source declaration is wider
	// than the aggregate limit.
	refineKnownStringResultType(returnType, bound, binary)
}

// boundedBinaryBlobSliceType obtains a byte bound without changing the slice
// expression's declared BLOB type, or its overload and execution arguments.
func boundedBinaryBlobSliceType(expr *plan.Expr) (types.Type, bool) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) == 0 ||
		possibleStringDomainsForExpr(fn.Args[0]) != possibleStringDomainBinary {
		return types.Type{}, false
	}
	bounded := types.T_blob.ToType()
	switch strings.ToLower(fn.Func.GetObjName()) {
	case "substring", "substr", "mid":
		refineSubstringLiteralReturnType(fn.Args, &bounded)
	case "left", "right":
		refineLeftRightLiteralReturnType(fn.Args, &bounded)
	default:
		return types.Type{}, false
	}
	return bounded, bounded.Oid == types.T_varbinary
}

// refineLeftRightLiteralReturnType narrows LEFT/RIGHT when the requested
// length is a constant.  The result cannot exceed either that length or the
// source's proven bound; an unknown length keeps the overload's conservative
// metadata.
func refineLeftRightLiteralReturnType(args []*plan.Expr, returnType *types.Type) {
	if len(args) != 2 {
		return
	}
	if possibleStringDomainsForExpr(args[0]) != possibleStringDomainBinary {
		refineCharacterSliceLiteralWidth(args[0], args[1], returnType)
		return
	}
	binary := true
	length, known := binarySubstringLengthBound(args[1].GetLit())
	if !known {
		return
	}
	if sourceBound, sourceKnown := stringExprBound(args[0], binary); sourceKnown && sourceBound < length {
		length = sourceBound
	}
	refineKnownStringResultType(returnType, length, binary)
}

// Character slices count runes, not bytes. Refine only a proven bounded text
// domain, preserving the overload's result family and charset. In particular,
// mixed-domain and unresolved prepared sources must remain conservative.
func refineCharacterSliceLiteralWidth(source, length *plan.Expr, returnType *types.Type) {
	if possibleStringDomainsForExpr(source) != possibleStringDomainText {
		return
	}
	if width, narrowed := function.CharacterSliceLiteralWidth(source, length.GetLit(), *returnType); narrowed {
		returnType.Width = width
	}
}

const (
	possibleStringDomainText uint8 = 1 << iota
	possibleStringDomainBinary
)

// possibleStringDomainsForExpr describes the domains that can reach a string
// expression at runtime. Static binary type alone is insufficient: implicit
// casts inserted for IF/CASE/COALESCE preserve the selected branch's runtime
// domain, and prepared/user-variable values can change domain after binding.
// Narrow byte metadata only when the expression is proven binary for every
// non-NULL value.
func possibleStringDomainsForExpr(expr *plan.Expr) uint8 {
	if expr == nil {
		return 0
	}
	staticDomains := possibleStringDomainsForType(makeTypeByPlan2Expr(expr))
	if lit := expr.GetLit(); lit != nil {
		if lit.Isnull {
			return 0
		}
		domains := staticDomains
		switch lit.LiteralForm {
		case plan.StringLiteralForm_STRING_LITERAL_TEXT:
			domains = possibleStringDomainText
		case plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER,
			plan.StringLiteralForm_STRING_LITERAL_HEX,
			plan.StringLiteralForm_STRING_LITERAL_BIT:
			domains = possibleStringDomainBinary
		}
		if lit.Src != nil {
			domains |= possibleStringDomainsForExpr(lit.Src)
		}
		return domains
	}

	if source := stringDomainWitness(expr); expr.GetF() == nil && source != nil {
		sourceDomains := possibleStringDomainsForExpr(source)
		if sourceDomains != 0 {
			return sourceDomains
		}
	}
	if expr.GetP() != nil || expr.GetV() != nil {
		return possibleStringDomainText | possibleStringDomainBinary
	}
	if subquery := expr.GetSub(); subquery != nil {
		if domains := possibleStringDomainsForExpr(subquery.Child); domains != 0 {
			return domains
		}
		return possibleStringDomainText | possibleStringDomainBinary
	}

	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return staticDomains
	}
	// Frozen routine calls contain only user arguments. Their exact result
	// type owns the representation; builtin overload checkers expect another
	// argument layout and must not reinterpret this call.
	if call := fn.GetRoutineCall(); call != nil {
		return possibleStringDomainsForType(makeTypeByPlan2Type(call.ReturnType))
	}
	name := strings.ToLower(fn.Func.GetObjName())
	if name == "cast" {
		// A numeric (or other non-string) result cannot carry a string-domain
		// witness, even when an implicit cast's input has a string origin.
		if staticDomains == 0 {
			return 0
		}
		if fn.GetSyntaxExplicitCast() {
			return staticDomains
		}
		_, overload := function.DecodeOverloadID(fn.Func.GetObj())
		if overload != 0 {
			return staticDomains
		}
		if len(fn.Args) == 0 {
			return staticDomains
		}
		argDomains := possibleStringDomainsForExpr(fn.Args[0])
		if possibleStringDomainsForType(makeTypeByPlan2Expr(fn.Args[0])) != 0 {
			return argDomains
		}
		if argDomains == possibleStringDomainText|possibleStringDomainBinary {
			return argDomains
		}
		// An implicit cast from a scalar to a string has text semantics even
		// when control-flow reconciliation chose a binary-shaped target type.
		return possibleStringDomainText
	}

	var selected []*plan.Expr
	switch name {
	case "if", "iff":
		if len(fn.Args) > 1 {
			selected = fn.Args[1:]
			// A constant condition makes the other branch unreachable.  Keep
			// its string domain out of the result proof so a byte-preserving
			// function outside IF can narrow metadata for the selected binary
			// value.  Unknown and non-boolean conditions remain conservative.
			if selectedBranch, ok := constantIfBranch(fn.Args); ok {
				selected = []*plan.Expr{selectedBranch}
			}
		}
	case "case":
		for i := 1; i < len(fn.Args); i += 2 {
			selected = append(selected, fn.Args[i])
		}
		if len(fn.Args)%2 == 1 {
			selected = append(selected, fn.Args[len(fn.Args)-1])
		}
	case "coalesce", "ifnull", "greatest", "least":
		selected = fn.Args
	}
	if len(selected) > 0 {
		domains := uint8(0)
		for _, arg := range selected {
			domains |= possibleStringDomainsForExpr(arg)
		}
		if domains != 0 {
			return domains
		}
		return staticDomains
	}

	// These functions preserve the effective domain of their value source;
	// follow that source instead of trusting their common static return type.
	sourceIndex, _ := preparedStringDomainSourceIndex(name, len(fn.Args))
	if sourceIndex >= 0 && sourceIndex < len(fn.Args) {
		return possibleStringDomainsForExpr(fn.Args[sourceIndex])
	}
	if preparedFunctionStringDomainDependsOnRuntimeParam(expr) {
		// Some string-producing functions (notably REGEXP_SUBSTR/REPLACE)
		// transfer the subject/pattern domain without being one of the simple
		// source-preserving functions above. Keep their runtime dependency
		// visible to the compact witness.
		return possibleStringDomainText | possibleStringDomainBinary
	}

	if staticDomains == possibleStringDomainBinary {
		// An input-independent binary producer (e.g. an opaque tuple encoder)
		// already owns its representation. Ask the registry with TEXT inputs;
		// no second function whitelist or representation CAST is necessary.
		textInputs := make([]types.Type, len(fn.Args))
		for i := range textInputs {
			textInputs[i] = types.T_text.ToType()
		}
		if resolved, ok := function.GetFunctionByNameWithoutError(name, textInputs); ok &&
			types.StaticStringDomain(resolved.GetReturnType()) == types.StringDomainBinary {
			return possibleStringDomainBinary
		}
		// An unrecognized binary-returning function may attach row-level text
		// provenance, so fail closed rather than narrowing its result.
		return possibleStringDomainText | possibleStringDomainBinary
	}
	return staticDomains
}

func constantIfBranch(args []*plan.Expr) (*plan.Expr, bool) {
	if len(args) < 3 {
		return nil, false
	}
	lit := args[0].GetLit()
	if lit == nil || lit.Isnull {
		return nil, false
	}
	condition, ok := lit.Value.(*plan.Literal_Bval)
	if !ok {
		return nil, false
	}
	if condition.Bval {
		return args[1], true
	}
	return args[2], true
}

func possibleStringDomainsForType(typ types.Type) uint8 {
	if !typ.Oid.IsMySQLString() {
		return 0
	}
	if types.StaticStringDomain(typ) == types.StringDomainBinary {
		return possibleStringDomainBinary
	}
	return possibleStringDomainText
}

func binarySubstringLengthBound(lit *plan.Literal) (uint64, bool) {
	if lit == nil || lit.Isnull {
		return 0, false
	}
	if signed, ok := literalSignedValue(lit); ok {
		if signed <= 0 {
			return 0, true
		}
		return uint64(signed), true
	}
	if unsigned, ok := literalUnsignedValue(lit); ok {
		return unsigned, true
	}
	return 0, false
}

func binarySubstringStartBound(sourceBound uint64, lit *plan.Literal) (uint64, bool) {
	if lit == nil || lit.Isnull {
		return 0, false
	}
	if signed, ok := literalSignedValue(lit); ok {
		if signed == 0 {
			return 0, true
		}
		if signed > 0 {
			offset := uint64(signed - 1)
			if offset >= sourceBound {
				return 0, true
			}
			return sourceBound - offset, true
		}

		// Avoid overflowing when taking the magnitude of MinInt64.
		magnitude := uint64(-(signed + 1)) + 1
		if magnitude > sourceBound {
			return 0, true
		}
		return magnitude, true
	}
	if unsigned, ok := literalUnsignedValue(lit); ok {
		if unsigned == 0 {
			return 0, true
		}
		offset := unsigned - 1
		if offset >= sourceBound {
			return 0, true
		}
		return sourceBound - offset, true
	}
	return 0, false
}

func refinePadLiteralReturnType(args []*plan.Expr, returnType *types.Type) {
	if len(args) != 3 {
		return
	}
	targetLiteral := args[1].GetLit()
	if targetLiteral == nil {
		return
	}
	target, ok := literalSignedValue(targetLiteral)
	if !ok || target < 0 {
		return
	}
	if returnType.Charset != types.CharsetBinary {
		refineKnownStringResultType(returnType, uint64(target), false)
		return
	}
	sourceRuneBytes, sourceKnown := binaryExprMaxRuntimeRuneBytes(args[0])
	padRuneBytes, padKnown := binaryExprMaxRuntimeRuneBytes(args[2])
	if !sourceKnown || !padKnown {
		return
	}
	if width, ok := padResultByteBound(target, max(sourceRuneBytes, padRuneBytes)); ok {
		refineKnownStringResultType(returnType, width, true)
	}
}

// PAD emits at most target units. A unit is one byte in binary evaluation
// and at most one encoded rune in text evaluation.
func padResultByteBound(target int64, maxBytesPerUnit uint64) (uint64, bool) {
	if target < 0 || maxBytesPerUnit != 0 && uint64(target) > math.MaxUint64/maxBytesPerUnit {
		return 0, false
	}
	return uint64(target) * maxBytesPerUnit, true
}

func binaryExprMaxRuntimeRuneBytes(expr *plan.Expr) (uint64, bool) {
	if lit := expr.GetLit(); lit != nil && !lit.Isnull {
		if value, ok := lit.GetValue().(*plan.Literal_Sval); ok {
			var bound uint64
			for input := value.Sval; len(input) > 0; {
				r, size := utf8.DecodeRuneInString(input)
				encoded := uint64(size)
				if r == utf8.RuneError && size == 1 {
					encoded = uint64(utf8.RuneLen(utf8.RuneError))
				}
				bound = max(bound, encoded)
				input = input[size:]
			}
			return bound, true
		}
	}
	if expr.Typ.Width <= 0 || types.T(expr.Typ.Id) == types.T_blob {
		// PAD's target is a character count. Every runtime rune occupies at most
		// UTFMax encoded bytes even when the source declaration itself is
		// unbounded, so a constant target still gives a finite payload bound.
		return uint64(utf8.UTFMax), true
	}
	if oid := types.T(expr.Typ.Id); oid == types.T_char || oid == types.T_varchar {
		// Binary-charset CHAR/VARCHAR width remains a character count.
		return uint64(utf8.UTFMax), true
	}
	// Native binary widths count bytes. Invalid UTF-8 bytes become the
	// three-byte RuneError; valid UTF-8 can consume up to four source bytes.
	return min(max(uint64(expr.Typ.Width), uint64(utf8.RuneLen(utf8.RuneError))), uint64(utf8.UTFMax)), true
}

func stringExprBound(expr *plan.Expr, binary bool) (uint64, bool) {
	if binary {
		return binaryExprByteBound(expr)
	}
	return function.TextSourceCharacterBound(expr)
}

func binaryExprByteBound(expr *plan.Expr) (uint64, bool) {
	if lit := expr.GetLit(); lit != nil && !lit.Isnull {
		if value, ok := lit.GetValue().(*plan.Literal_Sval); ok {
			return uint64(len(value.Sval)), true
		}
	}
	width := expr.Typ.Width
	if width > 0 && types.T(expr.Typ.Id) != types.T_blob {
		if oid := types.T(expr.Typ.Id); oid == types.T_char || oid == types.T_varchar {
			if uint64(width) > math.MaxUint64/uint64(utf8.UTFMax) {
				return 0, false
			}
			return uint64(width) * uint64(utf8.UTFMax), true
		}
		return uint64(width), true
	}
	return 0, false
}

func refineKnownStringResultType(returnType *types.Type, width uint64, binary bool) {
	if binary {
		if width <= uint64(types.MaxVarBinaryLen) {
			*returnType = types.T_varbinary.ToType()
			returnType.Width = int32(width)
			returnType.Charset = types.CharsetBinary
		}
		return
	}
	if width <= uint64(types.MaxVarcharLen) {
		charset := returnType.Charset
		version := returnType.CollationVersion
		*returnType = types.NewWithCharset(types.T_varchar, int32(width), 0, charset)
		if version != types.CollationVersionLegacy {
			returnType.CollationVersion = version
		}
	}
}

func bindConvertUsingCharset(ctx context.Context, args []*plan.Expr) error {
	if len(args) != 2 {
		return moerr.NewInvalidArg(ctx, "convert function needs two args", len(args))
	}

	charsetLiteral := args[1].GetLit()
	if charsetLiteral == nil || charsetLiteral.Isnull {
		return moerr.NewInvalidInput(ctx, "CONVERT USING requires a constant character set")
	}

	charset, ok := collation.ResolveCharset(charsetLiteral.GetSval())
	if !ok {
		return moerr.NewInvalidInputf(ctx, "unsupported character set '%s' for CONVERT USING", charsetLiteral.GetSval())
	}

	// The parser lowers the USING name to a synthetic string literal. Record the
	// selected charset on that argument so the overload's return-type callback
	// can carry it into the bound result without inspecting expression values.
	args[1].Typ.Charset = uint32(charset)
	return nil
}

// normalizeNonConstantTemporalComparisonArgs keeps both sides of equality and
// ordering keys in one physical domain when neither side is a runtime
// constant. Hash joins, shuffle keys, and runtime filters consume comparison
// operands as keys instead of invoking the scalar comparison function, so raw
// DATETIME and TIMESTAMP encodings cannot safely remain cross-typed there.
// Column-versus-runtime-constant predicates stay cross-typed so storage can
// see the raw column and apply the timezone-aware pruning path.
func normalizeNonConstantTemporalComparisonArgs(
	ctx context.Context,
	name string,
	args []*Expr,
	argsType []types.Type,
) error {
	switch name {
	case "=", "<", "<=", ">", ">=", "<>":
	default:
		return nil
	}
	if len(args) != 2 || len(argsType) != 2 ||
		!((argsType[0].Oid == types.T_datetime && argsType[1].Oid == types.T_timestamp) ||
			(argsType[0].Oid == types.T_timestamp && argsType[1].Oid == types.T_datetime)) ||
		isRuntimeConstExpr(args[0]) || isRuntimeConstExpr(args[1]) {
		return nil
	}

	datetimeIndex, timestampIndex := 0, 1
	if argsType[0].Oid == types.T_timestamp {
		datetimeIndex, timestampIndex = 1, 0
	}
	targetType := argsType[timestampIndex]
	// The key conversion changes the time basis without rounding the DATETIME.
	targetType.Scale = max(targetType.Scale, argsType[datetimeIndex].Scale)
	casted, err := appendCastBeforeExpr(ctx, args[datetimeIndex], makePlan2Type(&targetType))
	if err != nil {
		return err
	}
	args[datetimeIndex] = casted
	argsType[datetimeIndex] = targetType
	return nil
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

// temporalFunctionFSPFromPlanExpr extracts an optional literal FSP for the
// current-time family. Unlike UTC_TIME/UTC_TIMESTAMP, MySQL permits a runtime
// integer expression here, so an unknown expression keeps the overload's
// conservative default metadata rather than being rejected during binding.
func temporalFunctionFSPFromPlanExpr(expr *Expr) (int32, bool) {
	literal := expr.GetLit()
	if literal == nil || literal.Isnull {
		return 0, false
	}
	fsp, ok := literal.GetValue().(*plan.Literal_I64Val)
	if !ok || fsp.I64Val < 0 || fsp.I64Val > 6 {
		return 0, false
	}
	return int32(fsp.I64Val), true
}

func timestampPairLiteralFSP(expr *Expr, datetime bool) (int32, bool) {
	return temporalLiteralFSP(expr, datetime, types.ParseTime)
}

func temporalLiteralFSP(expr *Expr, datetime bool, parseTime func(string, int32) (types.Time, error)) (int32, bool) {
	literal := expr.GetLit()
	if literal == nil || literal.Isnull {
		return 0, false
	}
	value, ok := literal.GetValue().(*plan.Literal_Sval)
	if !ok {
		return 0, false
	}
	text := strings.TrimSpace(value.Sval)
	if datetime {
		if parsed, err := types.ParseDatetime(text, 6); err != nil || parsed == types.ZeroDatetime {
			return 0, false
		}
	} else {
		if text == "" {
			return 0, false
		}
		if strings.IndexByte(text, 'T') >= 0 {
			parsed, err := types.ParseDatetime(text, 6)
			if err != nil || parsed == types.ZeroDatetime {
				return 0, false
			}
		} else {
			parseText := text
			dateTimeText := false
			if space := strings.IndexByte(text, ' '); space >= 0 {
				day := text[:space]
				if strings.HasPrefix(day, "-") {
					day = day[1:]
					parseText = text[1:]
				}
				if day == "" {
					return 0, false
				}
				if _, err := strconv.ParseUint(day, 10, 64); err != nil {
					parsed, datetimeErr := types.ParseDatetime(text, 6)
					if datetimeErr != nil || parsed == types.ZeroDatetime {
						return 0, false
					}
					dateTimeText = true
				}
			}
			if !dateTimeText {
				if _, err := parseTime(parseText, 6); err != nil {
					return 0, false
				}
			}
		}
	}

	dot := strings.IndexByte(text, '.')
	if dot < 0 {
		return 0, true
	}
	digits := len(text) - dot - 1
	if digits > 6 {
		digits = 6
	}
	return int32(digits), true
}

func timediffLiteralFSP(expr *Expr) (int32, bool) {
	literal := expr.GetLit()
	if literal == nil || literal.Isnull {
		return 0, false
	}
	value, ok := literal.GetValue().(*plan.Literal_Sval)
	if !ok {
		return 0, false
	}
	if dot := strings.IndexByte(value.Sval, '.'); dot >= 0 {
		for i := dot + 1; i < len(value.Sval); i++ {
			if value.Sval[i] < '0' || value.Sval[i] > '9' {
				return 0, false
			}
		}
	}
	if fsp, ok := timestampPairLiteralFSP(expr, false); ok {
		return fsp, true
	}
	return timestampPairLiteralFSP(expr, true)
}

func timestampAddUnitFromPlanExpr(expr *Expr) (types.IntervalType, bool) {
	literal := expr.GetLit()
	if literal == nil || literal.Isnull {
		return 0, false
	}
	value, ok := literal.GetValue().(*plan.Literal_Sval)
	if !ok {
		return 0, false
	}
	unit, err := types.IntervalTypeOf(strings.ToUpper(value.Sval))
	return unit, err == nil
}

func dateFunctionUnitFromPlanExpr(expr *Expr) (types.IntervalType, bool) {
	lit := expr.GetLit()
	if lit == nil || lit.Isnull {
		return 0, false
	}
	v, ok := lit.GetValue().(*plan.Literal_I64Val)
	if !ok {
		return 0, false
	}
	u := types.IntervalType(v.I64Val)
	return u, u > types.IntervalTypeInvalid && u < types.IntervalTypeMax
}

func preparedDateFunctionArgs(original *Expr, name string, args []*Expr) bool {
	if original == nil || len(args) != 3 {
		return false
	}
	fn := original.GetF()
	if fn == nil || fn.Func == nil || !strings.EqualFold(fn.Func.ObjName, name) || len(fn.Args) != 3 {
		return false
	}
	_, ok := dateFunctionUnitFromPlanExpr(fn.Args[2])
	return ok
}

func isTimeCompoundIntervalUnit(unit types.IntervalType) bool {
	switch unit {
	case types.Second_MicroSecond, types.Minute_MicroSecond,
		types.Minute_Second, types.Hour_MicroSecond,
		types.Hour_Second, types.Hour_Minute:
		return true
	default:
		return false
	}
}

func preparedStrToDateArgs(original *Expr, name string, args []*Expr) bool {
	if original == nil {
		return false
	}
	fn := original.GetF()
	if fn == nil || fn.Func == nil || !strings.EqualFold(fn.Func.ObjName, name) ||
		(len(fn.Args) != len(args) && !(len(fn.Args) == 3 && len(args) == 2)) {
		return false
	}
	if len(fn.Args) == 2 {
		return false
	}
	if len(fn.Args) != 3 || fn.Args[2] == nil || fn.Args[2].GetLit() == nil || !fn.Args[2].GetLit().Isnull {
		return false
	}
	switch types.T(fn.Args[2].Typ.Id) {
	case types.T_date, types.T_datetime, types.T_time:
		return true
	}
	return false
}

func timestampAddDateUnit(unit types.IntervalType) bool {
	return unit == types.Day || unit == types.Week || unit == types.Month ||
		unit == types.Quarter || unit == types.Year
}

// adjustControlFlowMetadata keeps MySQL-visible metadata for conditional
// expressions precise after overload selection.  The overload resolver only
// sees types, whereas a literal branch has a narrower domain than its default
// INT64 representation.  Keep this adjustment here, rather than in the
// shared type-check helpers, so column/parameter expressions retain their
// conservative runtime capacity and unrelated functions are unaffected.
func adjustControlFlowMetadata(name string, args []*Expr, argTypes []types.Type, returnType *types.Type, argsCastType []types.Type) {
	valueIndexes := controlFlowValueIndexes(name, len(args))
	if len(valueIndexes) == 0 {
		return
	}

	conservativeReturnType := *returnType
	changed := false
	switch {
	case returnType.Oid == types.T_text:
		// TEXT width bounds storage. Keep the wider result for CTAS without
		// copying a branch whose only change is a larger byte capacity.
		if len(argsCastType) != len(args) || len(argTypes) != len(args) {
			return
		}
		for _, idx := range valueIndexes {
			src, dst := argTypes[idx], argsCastType[idx]
			// Zero denotes ordinary TEXT on a destination. A zero-width
			// source expression has no proven byte bound.
			if dst.Width == 0 {
				dst.Width = types.MaxStringSize
			}
			widens := dst.Width == types.MaxLongTextLen || src.Width > 0 && src.Width < dst.Width
			if src.Oid != types.T_text || !widens {
				continue
			}
			dst.Width = src.Width
			if src.Eq(dst) {
				argsCastType[idx] = src
			}
		}
		return
	case returnType.Oid == types.T_varchar:
		changed = adjustControlFlowVarcharMetadata(args, argTypes, valueIndexes, returnType)
	case returnType.Oid == types.T_varbinary:
		changed = adjustControlFlowBinaryMetadata(args, argTypes, valueIndexes, returnType)
	case returnType.Oid.IsDecimal():
		changed = adjustControlFlowDecimalLiteralMetadata(args, argTypes, valueIndexes, returnType)
	case returnType.Oid == types.T_datetime || returnType.Oid == types.T_timestamp || returnType.Oid == types.T_time:
		changed = adjustControlFlowTemporalMetadata(argTypes, valueIndexes, returnType)
	}

	if !changed || len(argsCastType) != len(args) {
		return
	}

	// VARCHAR width is character metadata, while normal casts enforce Width in
	// bytes. Restore the overload's conservative target rather than its
	// intermediate type-check target, which may already have been narrowed by a
	// different value branch. Decimal widths describe the runtime decimal
	// representation, so their existing cast synchronization remains safe.
	if returnType.Oid == types.T_varchar {
		for _, idx := range valueIndexes {
			argsCastType[idx] = conservativeReturnType
		}
		return
	}
	if returnType.Oid == types.T_varbinary {
		for _, idx := range valueIndexes {
			argsCastType[idx] = *returnType
		}
		return
	}
	if returnType.Oid.IsDecimal() {
		for _, idx := range valueIndexes {
			argsCastType[idx] = *returnType
		}
		return
	}
	if returnType.Oid == types.T_datetime || returnType.Oid == types.T_timestamp || returnType.Oid == types.T_time {
		for _, idx := range valueIndexes {
			argsCastType[idx] = *returnType
		}
	}
}

func adjustControlFlowTemporalMetadata(argTypes []types.Type, valueIndexes []int, returnType *types.Type) bool {
	maxScale := returnType.Scale
	for _, idx := range valueIndexes {
		if idx >= len(argTypes) {
			return false
		}
		switch argTypes[idx].Oid {
		case types.T_time, types.T_datetime, types.T_timestamp:
			if argTypes[idx].Scale > maxScale {
				maxScale = argTypes[idx].Scale
			}
		}
	}
	if maxScale < 0 {
		maxScale = 0
	}
	changed := maxScale != returnType.Scale
	if maxScale > 0 && returnType.Width != maxScale {
		changed = true
	}
	if !changed {
		return false
	}
	returnType.Scale = maxScale
	if maxScale > 0 {
		// Width is the plan's persisted temporal precision marker. Keep it in
		// lockstep with Scale so CTAS/view metadata cannot regress to FSP 0.
		returnType.Width = maxScale
	}
	return true
}

// adjustDateFormatMetadata starts with MySQL's format-dependent result length
// for a literal DATE_FORMAT/TIME_FORMAT pattern and widens directives where
// MatrixOne's temporal domain can produce longer values. Dynamic patterns
// retain the overload's conservative VARCHAR capacity because their output
// bound is not known at bind time.
func adjustDateFormatMetadata(ctx context.Context, name string, args []*Expr, returnType *types.Type) {
	if (name != "date_format" && name != "time_format") ||
		len(args) != 2 || returnType.Oid != types.T_varchar {
		return
	}
	format := args[1].GetLit()
	if format == nil || format.Isnull {
		return
	}
	value, ok := format.Value.(*plan.Literal_Sval)
	if !ok {
		return
	}
	returnType.Width = mysqlDateFormatWidthForCalendar(name, value.Sval, !function.LegacyIncompleteTemporalStrings(ctx))
}

func mysqlDateFormatWidth(name, format string) int32 {
	return mysqlDateFormatWidthForCalendar(name, format, true)
}

func mysqlDateFormatWidthForCalendar(name, format string, rawCalendar bool) int32 {
	width := int64(0)
	add := func(value int64) {
		width = min(width+value, int64(types.MaxVarcharLen))
	}
	isTimeFormat := name == "time_format"
	// timeFormat prefixes one sign for every non-empty format when its input
	// is negative. The input sign is not known while binding, so reserve it
	// even when the individual directive has a fixed-width result.
	if isTimeFormat && format != "" {
		add(1)
	}
	maxTimeHourWidth := int64(len(strconv.FormatInt(int64(types.MaxHourInTime), 10)))
	for i := 0; i < len(format); i++ {
		if format[i] != '%' || i == len(format)-1 {
			add(1)
			continue
		}
		i++
		switch format[i] {
		case 'M', 'W':
			add(64)
		case 'D', 'Y':
			add(4)
		case 'x', 'X':
			if isTimeFormat || !rawCalendar {
				add(4)
			} else {
				// Raw calendar week-years can wrap zero to uint32 max.
				// The formatter's four-digit padding is only a minimum.
				add(10)
			}
		case 'a', 'b':
			add(32)
		case 'j':
			add(3)
		case 'U', 'u', 'V':
			if isTimeFormat {
				add(2)
			} else {
				// MatrixOne preserves MySQL's 613566757 zero-date week
				// sentinel, which is wider than an ordinary two-digit week.
				add(9)
			}
		case 'v':
			if isTimeFormat || !rawCalendar {
				add(2)
			} else {
				add(9)
			}
		case 'y', 'm', 'd', 'h', 'I', 'i', 'l', 'p', 'S', 's', 'c', 'e':
			add(2)
		case 'k', 'H':
			if isTimeFormat {
				add(maxTimeHourWidth)
			} else {
				add(7)
			}
		case 'r':
			add(11)
		case 'T':
			if isTimeFormat {
				// The hour is not restricted to two digits for MatrixOne TIME.
				add(maxTimeHourWidth + int64(len(":59:59")))
			} else {
				add(8)
			}
		case 'f':
			add(6)
		default:
			add(1)
		}
	}
	return int32(width)
}

func timeWindowIntervalUsesMicrosecond(expr *Expr) bool {
	list := expr.GetList()
	if list == nil || len(list.List) < 2 {
		return false
	}
	lit := list.List[1].GetLit()
	if lit == nil {
		return false
	}
	unit, err := types.IntervalTypeOf(lit.GetSval())
	return err == nil && unit == types.MicroSecond
}

// dateFallbackType keeps a selected non-NULL fallback from being parsed as a
// DATE. Only conditional value arms participate, never predicates or UNION.
func dateFallbackType(name string, args []*Expr, typs []types.Type) (types.Type, bool) {
	switch name {
	case "coalesce", "case", "if", "iff":
	default:
		return types.Type{}, false
	}
	var hasDate, hasBytes bool
	width := int32(len("2006-01-02"))
	for _, i := range controlFlowValueIndexes(name, len(args)) {
		t := typs[i]
		// typeswitch:partial this fallback is only for DATE with VARBINARY; other temporal types keep their existing rules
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
			hasBytes = true
		default:
			return types.Type{}, false
		}
		// A zero-width expression may have an unknown bound. Only an
		// actual empty literal can safely contribute zero bytes.
		if t.Width < 0 || t.Width > types.MaxVarBinaryLen || (t.Width == 0 && args[i].GetLit() == nil) {
			return types.Type{}, false
		}
		width = max(width, t.Width)
	}
	return types.New(types.T_varbinary, width, 0), hasDate && hasBytes
}

func controlFlowValueIndexes(name string, argsLength int) []int {
	valueIndexes := make([]int, 0, argsLength)
	switch name {
	case "if", "iff":
		if argsLength == 3 {
			valueIndexes = append(valueIndexes, 1, 2)
		}
	case "case":
		for i := 1; i < argsLength; i += 2 {
			valueIndexes = append(valueIndexes, i)
		}
		if argsLength%2 == 1 {
			valueIndexes = append(valueIndexes, argsLength-1)
		}
	case "coalesce":
		for i := 0; i < argsLength; i++ {
			valueIndexes = append(valueIndexes, i)
		}
	}
	return valueIndexes
}

// adjustControlFlowVarcharMetadata derives one bound across every value
// branch. String/numeric/temporal subfamilies must not independently narrow a
// shared return type: the widest proven display bound wins, and any unknown
// relevant branch keeps the overload's conservative capacity.
func adjustControlFlowVarcharMetadata(args []*Expr, argTypes []types.Type, valueIndexes []int, returnType *types.Type) bool {
	hasString := false
	hasConvertible := false
	width := int32(0)
	for _, idx := range valueIndexes {
		if idx >= len(argTypes) {
			return false
		}
		// NULL does not contribute a runtime display value.  Every other arm
		// participates in the implicit VARCHAR cast selected by the overload,
		// even when its type is outside the string/numeric/temporal families.
		// Therefore only NULL may be ignored here; an unsupported display bound
		// must retain the overload's conservative VARCHAR capacity.
		if controlFlowNullExpr(args[idx]) {
			continue
		}
		// a RuneX displays as the CHAR / VARCHAR it stands for
		typ := argTypes[idx].DeclaredType()
		var (
			candidate int32
			known     bool
		)
		if typ.Oid.IsMySQLString() {
			hasString = true
			candidate, known = controlFlowStringWidth(args[idx], typ)
		} else if typ.Oid.IsInteger() || typ.Oid.IsFloat() || typ.Oid.IsDecimal() {
			hasConvertible = true
			candidate, known = controlFlowStringWidth(args[idx], typ)
		} else if temporalWidth, ok := temporalDisplayWidthForVarchar(typ); ok {
			hasConvertible = true
			candidate, known = temporalWidth, true
		} else {
			return false
		}
		if !known {
			// Width zero is used both by exact empty literals and by types whose
			// runtime display capacity is unknown (for example TEXT or FLOAT).
			// Do not turn the latter into a narrow implicit cast target.
			return false
		}
		if candidate > width {
			width = candidate
		}
	}
	if hasString && hasConvertible && width > 0 {
		changed := returnType.Width != width
		returnType.Width = width
		return changed
	}
	return false
}

// adjustControlFlowBinaryMetadata narrows a binary/character conditional
// result only when every character branch is a known literal. The result is
// VARBINARY, so a character branch's declared width must first be converted
// from characters to bytes using its effective charset. MatrixOne currently
// exposes UTF-8 text as utf8mb4 on the wire and in persisted view metadata;
// CharsetLegacy is only the zero-value marker on pre-collation plans, not a
// promise that the client session uses utf8mb3. Keep the advertised utf8mb4
// bound for that legacy identity as well. New text expressions carry
// CharsetUTF8/CharsetUTF8MB4Bin and use the same utf8mb4 bound; native
// utf8_unicode_ci retains its three-byte utf8mb3 repertoire.
func adjustControlFlowBinaryMetadata(args []*Expr, argTypes []types.Type, valueIndexes []int, returnType *types.Type) bool {
	hasBinary := false
	hasCharacter := false
	width := int32(0)
	for _, idx := range valueIndexes {
		if idx >= len(argTypes) || controlFlowNullExpr(args[idx]) {
			continue
		}
		typ := argTypes[idx].DeclaredType()
		switch typ.Oid {
		case types.T_binary, types.T_varbinary:
			hasBinary = true
			if typ.Width > width {
				width = typ.Width
			}
		case types.T_char, types.T_varchar:
			hasCharacter = true
			lit := args[idx].GetLit()
			if lit == nil || lit.Isnull {
				return false
			}
			value, ok := lit.Value.(*plan.Literal_Sval)
			if !ok {
				return false
			}
			candidate := int32(0)
			maxBytesPerCharacter := controlFlowMaxBytesPerCharacter(typ.Charset)
			if typ.Width > 0 && typ.Width <= types.MaxVarBinaryLen/maxBytesPerCharacter {
				candidate = typ.Width * maxBytesPerCharacter
			} else if typ.Width > 0 {
				candidate = types.MaxVarBinaryLen
			}
			if byteWidth := int32(len(value.Sval)); byteWidth > candidate {
				candidate = byteWidth
			}
			if candidate > width {
				width = candidate
			}
		default:
			return false
		}
	}
	if !hasBinary || !hasCharacter || width <= 0 || width >= returnType.Width {
		return false
	}
	returnType.Width = width
	return true
}

func controlFlowMaxBytesPerCharacter(charset uint8) int32 {
	switch charset {
	case types.CharsetBinary:
		return 1
	case types.CharsetLegacy:
		// CharsetLegacy is the zero value in plans written before collation
		// metadata became meaningful. MatrixOne's effective/public text charset
		// is utf8mb4, so use its four-byte bound instead of treating this
		// historical marker as an explicit utf8mb3 setting.
		return int32(utf8.UTFMax)
	case types.CharsetUTF8, types.CharsetUTF8MB4Bin:
		// Both explicit text identities are utf8mb4 in MatrixOne. This is the
		// effective charset of newly bound literals and view expressions, so a
		// two-character literal has an eight-byte VARBINARY capacity.
		return int32(utf8.UTFMax)
	case types.CharsetUTF8MB3UnicodeCI:
		return 3
	case types.CharsetUTF8MB4UnicodeCI:
		return int32(utf8.UTFMax)
	default:
		// Unknown identities can come from a plan produced by a newer node. Keep
		// the public utf8mb4 capacity until that identity is understood rather
		// than understate a value that may contain four-byte UTF-8 code points.
		return int32(utf8.UTFMax)
	}
}

func controlFlowNullExpr(expr *Expr) bool {
	// Only a direct NULL literal is neutral for MySQL conditional-expression
	// metadata. A cast gives NULL a declared type, so CAST(NULL AS CHAR(N))
	// must contribute CHAR(N)'s display width.
	return isNullLiteralExpr(expr)
}

func temporalDisplayWidthForVarchar(typ types.Type) (int32, bool) {
	switch typ.Oid {
	case types.T_date:
		return 10, true
	case types.T_time:
		// Time.String2 can format the complete MatrixOne TIME range, including
		// its optional sign and a ten-digit hour field.  The scale determines
		// the fractional suffix; this is a real upper bound, unlike a zero type
		// width on variable-size values such as JSON.
		width := int32(len(strconv.FormatInt(int64(types.MaxHourInTime), 10)) + 7)
		if typ.Scale > 0 {
			width += 1 + typ.Scale
		}
		return width, true
	case types.T_datetime, types.T_timestamp:
		if typ.Scale > 0 {
			return 20 + typ.Scale, true
		}
		return 19, true
	default:
		return 0, false
	}
}

func adjustControlFlowDecimalLiteralMetadata(args []*Expr, argTypes []types.Type, valueIndexes []int, returnType *types.Type) bool {
	hasDecimal := false
	hasIntegerLiteral := false
	maxIntegral := int32(0)
	maxScale := int32(0)

	for _, idx := range valueIndexes {
		if idx >= len(argTypes) {
			return false
		}
		typ := argTypes[idx]
		switch {
		case typ.Oid.IsDecimal():
			hasDecimal = true
			integral := typ.Width - typ.Scale
			if integral > maxIntegral {
				maxIntegral = integral
			}
			if typ.Scale > maxScale {
				maxScale = typ.Scale
			}
		case typ.Oid.IsInteger():
			integral, literal := decimalIntegerWidth(args[idx], typ)
			if integral > maxIntegral {
				maxIntegral = integral
			}
			hasIntegerLiteral = hasIntegerLiteral || literal
		}
	}

	if !hasDecimal || !hasIntegerLiteral {
		return false
	}
	precision := maxIntegral + maxScale
	// This is a metadata narrowing pass.  If another branch needs more room
	// than the overload already selected, leave its conservative type intact.
	if precision <= 0 || precision > returnType.Width {
		return false
	}
	changed := returnType.Width != precision || returnType.Scale != maxScale
	returnType.Width = precision
	returnType.Scale = maxScale
	return changed
}

// zeroWithoutIntegerDigit is used when testing whether a default fits a
// declared decimal domain. Other consumers retain zero's display precision.
func decimalIntegerWidth(expr *Expr, typ types.Type, zeroWithoutIntegerDigit ...bool) (int32, bool) {
	lit := expr.GetLit()
	if lit == nil || lit.Isnull {
		return integerDecimalDigits(typ.Oid), false
	}

	decimalDigits := func(value string) int32 {
		value = strings.TrimPrefix(value, "-")
		if value == "0" && len(zeroWithoutIntegerDigit) > 0 && zeroWithoutIntegerDigit[0] {
			return 0
		}
		return int32(len(value))
	}
	switch value := lit.Value.(type) {
	case *plan.Literal_I8Val:
		return decimalDigits(strconv.FormatInt(int64(value.I8Val), 10)), true
	case *plan.Literal_I16Val:
		return decimalDigits(strconv.FormatInt(int64(value.I16Val), 10)), true
	case *plan.Literal_I32Val:
		return decimalDigits(strconv.FormatInt(int64(value.I32Val), 10)), true
	case *plan.Literal_I64Val:
		return decimalDigits(strconv.FormatInt(value.I64Val, 10)), true
	case *plan.Literal_U8Val:
		return decimalDigits(strconv.FormatUint(uint64(value.U8Val), 10)), true
	case *plan.Literal_U16Val:
		return decimalDigits(strconv.FormatUint(uint64(value.U16Val), 10)), true
	case *plan.Literal_U32Val:
		return decimalDigits(strconv.FormatUint(uint64(value.U32Val), 10)), true
	case *plan.Literal_U64Val:
		return decimalDigits(strconv.FormatUint(value.U64Val, 10)), true
	default:
		return integerDecimalDigits(typ.Oid), false
	}
}

// controlFlowStringWidth reports a display bound only when it is safe to use
// that bound as the target of an implicit cast.  A zero type width alone is not
// a bound: TEXT/BLOB columns and default-width floating expressions use it to
// mean that their runtime capacity is unknown.
func controlFlowStringWidth(expr *Expr, typ types.Type) (int32, bool) {
	if typ.Oid.IsMySQLString() {
		if typ.Width > 0 || expr.GetLit() != nil {
			return typ.Width, true
		}
		return 0, false
	}
	if typ.Oid.IsDecimal() {
		if typ.Width <= 0 {
			return 0, false
		}
		return decimalDisplayWidth(typ), true
	}
	if lit := expr.GetLit(); lit != nil && !lit.Isnull {
		switch value := lit.Value.(type) {
		case *plan.Literal_I8Val:
			return signedIntegerLiteralWidth(int64(value.I8Val)), true
		case *plan.Literal_I16Val:
			return signedIntegerLiteralWidth(int64(value.I16Val)), true
		case *plan.Literal_I32Val:
			return signedIntegerLiteralWidth(int64(value.I32Val)), true
		case *plan.Literal_I64Val:
			return signedIntegerLiteralWidth(value.I64Val), true
		case *plan.Literal_U8Val:
			return int32(len(strconv.FormatUint(uint64(value.U8Val), 10))), true
		case *plan.Literal_U16Val:
			return int32(len(strconv.FormatUint(uint64(value.U16Val), 10))), true
		case *plan.Literal_U32Val:
			return int32(len(strconv.FormatUint(uint64(value.U32Val), 10))), true
		case *plan.Literal_U64Val:
			return int32(len(strconv.FormatUint(value.U64Val, 10))), true
		}
	}
	if typ.Oid.IsInteger() {
		width := integerDecimalDigits(typ.Oid)
		if typ.Oid.IsSignedInt() {
			width++
		}
		return width, true
	}
	return 0, false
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

func integerDecimalDigits(oid types.T) int32 {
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

// decimalComparisonFloat64 matches the executor's DECIMAL-to-DOUBLE CAST.
// The approximate types conversion helpers are suitable for estimates, not
// proofs that change the comparison domain.
func decimalComparisonFloat64[T interface {
	types.Decimal64 | types.Decimal128
	Format(int32) string
}](value T, scale int32) float64 {
	result, err := strconv.ParseFloat(value.Format(scale), 64)
	if err != nil {
		return math.NaN()
	}
	return result
}

func floatingComparisonConstant(expr *Expr) (float64, bool) {
	if expr == nil || (expr.Typ.Id != int32(types.T_float64) && expr.Typ.Id != int32(types.T_float32)) {
		return 0, false
	}
	if literal := expr.GetLit(); literal != nil && !literal.Isnull {
		if value, ok := literal.GetValue().(*plan.Literal_Fval); ok {
			return float64(value.Fval), true
		}
		if value, ok := literal.GetValue().(*plan.Literal_Dval); ok {
			return value.Dval, true
		}
	}
	fn := expr.GetF()
	if expr.Typ.Id != int32(types.T_float64) || fn == nil || fn.Func == nil || fn.Func.GetObjName() != "cast" || len(fn.Args) != 2 {
		return 0, false
	}
	if expr.Typ.Width != 0 || expr.Typ.Scale >= 0 {
		// DOUBLE(M,D) can round the source before the comparison.
		return 0, false
	}
	source := fn.Args[0]
	if inner := source.GetF(); inner != nil && inner.Func != nil && inner.Func.GetObjName() == "cast" &&
		len(inner.Args) == 2 && !isExplicitPreparedCast(source) {
		if text := inner.Args[0].GetLit(); text != nil &&
			text.LiteralForm == plan.StringLiteralForm_STRING_LITERAL_TEXT &&
			types.T(inner.Args[0].Typ.Id).IsMySQLString() {
			switch types.T(source.Typ.Id) {
			case types.T_decimal64:
				decimal, err := types.ParseDecimal64(text.GetSval(), source.Typ.Width, source.Typ.Scale)
				if err == nil {
					return decimalComparisonFloat64(decimal, source.Typ.Scale), true
				}
			case types.T_decimal128:
				decimal, err := types.ParseDecimal128(text.GetSval(), source.Typ.Width, source.Typ.Scale)
				if err == nil {
					return decimalComparisonFloat64(decimal, source.Typ.Scale), true
				}
			}
		}
	}
	literal := source.GetLit()
	if literal == nil || literal.Isnull {
		return 0, false
	}
	switch value := literal.GetValue().(type) {
	case *plan.Literal_I64Val:
		return float64(value.I64Val), true
	case *plan.Literal_U64Val:
		return float64(value.U64Val), true
	case *plan.Literal_Dval:
		return value.Dval, true
	case *plan.Literal_Decimal64Val:
		if value.Decimal64Val != nil {
			return decimalComparisonFloat64(types.Decimal64(value.Decimal64Val.A), fn.Args[0].Typ.Scale), true
		}
	case *plan.Literal_Decimal128Val:
		if value.Decimal128Val != nil {
			coefficient := types.Decimal128{B0_63: uint64(value.Decimal128Val.A), B64_127: uint64(value.Decimal128Val.B)}
			return decimalComparisonFloat64(coefficient, fn.Args[0].Typ.Scale), true
		}
	}
	return 0, false
}

// A native DECIMAL equality is equivalent to the usual DOUBLE comparison only
// when exactly one value at the column's scale converts to the peer DOUBLE.
// Conversion is monotone, so checking the adjacent representable DECIMAL
// values rules out every other value in the column domain.
func decimalFloatComparisonHasUniqueValue(value float64, column types.Type) bool {
	if math.IsNaN(value) || math.IsInf(value, 0) || column.Scale < 0 {
		return false
	}
	switch column.Oid {
	case types.T_decimal64:
		candidate, err := types.Decimal64FromFloat64(value, column.Width, column.Scale)
		if err != nil || decimalComparisonFloat64(candidate, column.Scale) != value {
			return false
		}
		return decimalComparisonFloat64(candidate-1, column.Scale) != value &&
			decimalComparisonFloat64(candidate+1, column.Scale) != value
	case types.T_decimal128:
		candidate, err := types.Decimal128FromFloat64(value, column.Width, column.Scale)
		if err != nil || decimalComparisonFloat64(candidate, column.Scale) != value {
			return false
		}
		previous, err := candidate.Add128(types.Decimal128{B0_63: 1}.Minus())
		if err != nil || decimalComparisonFloat64(previous, column.Scale) == value {
			return false
		}
		next, err := candidate.Add128(types.Decimal128{B0_63: 1})
		return err == nil && decimalComparisonFloat64(next, column.Scale) != value
	default:
		return false
	}
}

// foldFloatComparisonConstants lets the shared admission check inspect numeric
// constants without treating arbitrary expressions as safe narrowing conversions.
// Reuse the executor-backed folder; prepared and volatile sources stay intact.
func foldFloatComparisonConstants(proc *process.Process, name string, args []*Expr) {
	if proc == nil {
		return
	}
	fold := func(column, candidate *Expr) *Expr {
		if column.GetCol() == nil || !types.T(column.Typ.Id).IsFloat() || candidate.GetLit() != nil {
			return candidate
		}
		oid := types.T(candidate.Typ.Id)
		if (!oid.IsInteger() && !oid.IsFloat() && oid != types.T_decimal64 && oid != types.T_decimal128) ||
			!staticIntegerComparisonPeer(candidate) {
			return candidate
		}
		folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(candidate), proc, false, true)
		if err == nil && folded != nil && folded.Typ.Id == candidate.Typ.Id &&
			folded.GetLit() != nil && !folded.GetLit().Isnull {
			return folded
		}
		return candidate
	}
	if isDecimalComparisonOperator(name) && len(args) == 2 {
		args[1] = fold(args[0], args[1])
		args[0] = fold(args[1], args[0])
	} else if (name == "in" || name == "not_in") && len(args) == 2 {
		if list := args[1].GetList(); list != nil {
			for i, item := range list.List {
				list.List[i] = fold(args[0], item)
			}
		}
	} else if (name == "between" && len(args) == 3) || (name == "in_range" && len(args) == 4) {
		args[1] = fold(args[0], args[1])
		args[2] = fold(args[0], args[2])
	}
}

// foldDecimalStringComparisonConstants materializes only deterministic string
// constants before the generic numeric overload resolver can erase their exact
// value. Runtime expressions retain the existing REAL comparison domain.
func foldDecimalStringComparisonConstants(
	ctx context.Context,
	proc *process.Process,
	name string,
	args []*Expr,
) error {
	if proc == nil || len(args) != 2 {
		return nil
	}

	foldPair := func(pair []*Expr) error {
		for stringPos, decimalPos := range []int{1, 0} {
			candidate, peer := pair[stringPos], pair[decimalPos]
			if candidate == nil || peer == nil ||
				!types.T(candidate.Typ.Id).IsMySQLString() ||
				!types.T(peer.Typ.Id).IsDecimal() || candidate.GetLit() != nil {
				continue
			}
			folded := foldDecimalText(proc, candidate)
			value, ok := decimalStringLiteralValue(folded)
			if !ok {
				continue
			}
			normalized, err := normalizeExactDecimalStringComparisonPair(
				ctx, pair, stringPos, decimalPos, value)
			if err != nil {
				return err
			}
			if normalized {
				return nil
			}
			pair[stringPos] = folded
			return nil
		}
		return nil
	}

	if isDecimalComparisonOperator(name) {
		return foldPair(args)
	}
	if name != "in" && name != "not_in" {
		return nil
	}
	list := args[1].GetList()
	if list == nil || len(list.List) != 1 {
		return nil
	}
	pair := []*Expr{args[0], list.List[0]}
	err := foldPair(pair)
	args[0], list.List[0] = pair[0], pair[1]
	return err
}

func isDecimalComparisonOperator(name string) bool {
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
		return true
	default:
		return false
	}
}

// A complete decimal string literal paired with DECIMAL has an exact numeric domain.
// Resolve that domain before the generic string/numeric cast matrix selects
// FLOAT64, which cannot distinguish adjacent DECIMAL values above 2^53. Keep
// explicit character casts in the expression, but cast their result to the
// literal's natural DECIMAL type so a narrower peer cannot truncate the value.
func normalizeDecimalStringLiteralComparisonArgs(ctx context.Context, name string, args []*Expr) error {
	if !isDecimalComparisonOperator(name) || len(args) != 2 {
		return nil
	}

	for stringPos, decimalPos := range []int{1, 0} {
		if !types.T(args[decimalPos].Typ.Id).IsDecimal() {
			continue
		}
		value, ok := decimalStringLiteralValue(args[stringPos])
		if !ok {
			continue
		}
		normalized, err := normalizeExactDecimalStringComparisonPair(
			ctx, args, stringPos, decimalPos, value)
		if err != nil {
			return err
		}
		if normalized {
			return nil
		}
	}
	return nil
}

func normalizeExactDecimalStringComparisonPair(
	ctx context.Context,
	args []*Expr,
	stringPos int,
	decimalPos int,
	value string,
) (bool, error) {
	decimalExpr, domain := exactDecimalText(args[stringPos], value)
	if decimalExpr == nil {
		return false, nil
	}
	target, ok := mergeExactDecimalComparisonType(args[decimalPos].Typ, domain)
	if !ok {
		var err error
		floatType := makePlan2Type(&types.Type{Oid: types.T_float64})
		for pos := range args {
			argTarget := floatType
			argTarget.NotNullable = args[pos].Typ.NotNullable
			args[pos], err = appendCastBeforeExpr(ctx, args[pos], argTarget)
			if err != nil {
				return false, err
			}
		}
		return true, nil
	}

	converted, err := castDecimalText(ctx, decimalExpr, domain)
	if err != nil {
		return false, err
	}
	args[stringPos] = converted
	if err := castDecimalOperands(ctx, args, target); err != nil {
		return false, err
	}
	return true, nil
}

func mergeExactDecimalComparisonType(left, right plan.Type) (plan.Type, bool) {
	leftIntegral := max(int64(left.Width)-int64(left.Scale), 0)
	rightIntegral := max(int64(right.Width)-int64(right.Scale), 0)
	scale := max(int64(left.Scale), int64(right.Scale))
	width := max(leftIntegral, rightIntegral) + scale
	maxWidth := int64(types.T_decimal256.ToType().Width)
	if width <= 0 || width > maxWidth || scale > maxWidth {
		return plan.Type{}, false
	}

	oid := types.T_decimal64
	if width > int64(types.T_decimal64.ToType().Width) {
		oid = types.T_decimal128
	}
	if width > int64(types.T_decimal128.ToType().Width) {
		oid = types.T_decimal256
	}
	if types.T(left.Id) == types.T_decimal256 || types.T(right.Id) == types.T_decimal256 {
		oid = types.T_decimal256
	} else if oid == types.T_decimal64 &&
		(types.T(left.Id) == types.T_decimal128 || types.T(right.Id) == types.T_decimal128) {
		oid = types.T_decimal128
	}
	return plan.Type{Id: int32(oid), Width: int32(width), Scale: int32(scale)}, true
}

func sameDecimalComparisonType(left, right plan.Type) bool {
	return left.Id == right.Id && left.Width == right.Width && left.Scale == right.Scale
}

func decimalStringEffectiveDomain(expr *Expr) types.StringDomain {
	if expr == nil {
		return types.StringDomainNone
	}
	staticDomain := types.StaticStringDomain(makeTypeByPlan2Expr(expr))
	literal := expr.GetLit()
	if literal == nil {
		return staticDomain
	}
	switch literal.LiteralForm {
	case plan.StringLiteralForm_STRING_LITERAL_NONE:
		return staticDomain
	case plan.StringLiteralForm_STRING_LITERAL_TEXT:
		return types.StringDomainText
	case plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER,
		plan.StringLiteralForm_STRING_LITERAL_HEX,
		plan.StringLiteralForm_STRING_LITERAL_BIT:
		return types.StringDomainBinary
	default:
		return types.StringDomainNone
	}
}

// decimalStringLiteralValue recognizes effective-text literals and transparent
// binder-inserted text cast chains rooted in one. Explicit casts and static
// binary targets are value/domain boundaries; raw hex/bit forms remain on their
// existing runtime numeric interpretation.
func decimalStringLiteralValue(expr *Expr) (string, bool) {
	if expr == nil || decimalStringEffectiveDomain(expr) != types.StringDomainText {
		return "", false
	}
	if literal := expr.GetLit(); literal != nil {
		value, ok := literal.Value.(*plan.Literal_Sval)
		if !ok || literal.Isnull || literal.IsBin {
			return "", false
		}
		return value.Sval, true
	}
	if isExplicitPreparedCast(expr) {
		return "", false
	}

	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.GetObjName() != "cast" || len(fn.Args) != 2 {
		return "", false
	}
	return decimalStringLiteralValue(fn.Args[0])
}

// refineDecimalArithmeticLiteralLookupTypes removes the conservative full
// Decimal128 width from direct numeric literals before arithmetic overload
// selection. The stored literal value supplies a tighter bound; retaining a
// synthetic DECIMAL(38,s) bound would make a weak literal such as 0.5 force an
// otherwise narrow prepared expression into Decimal256.
func refineDecimalArithmeticLiteralLookupTypes(name string, args []*Expr, inputs []types.Type) []types.Type {
	if len(args) != 2 || len(inputs) != 2 || (name != "+" && name != "-" && name != "*" && name != "mod" && name != "%") {
		return inputs
	}
	hasDecimalInput := inputs[0].Oid.IsDecimal() || inputs[1].Oid.IsDecimal()
	result := inputs
	changed := false
	for i, expr := range args {
		var lit *plan.Literal
		var literalExpr *Expr
		for current := expr; current != nil; {
			// A syntax-explicit cast declares the value's arithmetic domain. Do
			// not replace DECIMAL(38,18) with metadata inferred from its source
			// spelling, which can otherwise create an invalid width < scale cast.
			if isExplicitPreparedCast(current) {
				break
			}
			if value := current.GetLit(); value != nil {
				// A folded runtime value keeps its source domain. Follow the
				// source before deciding it is a direct numeric literal;
				// parameters and explicit casts are not weak literals.
				if value.Src != nil {
					current = value.Src
					continue
				}
				lit = value
				literalExpr = current
				break
			}
			cast := current.GetF()
			if cast == nil || cast.Func.ObjName != "cast" || len(cast.Args) == 0 {
				break
			}
			current = cast.Args[0]
		}
		if lit == nil || lit.Isnull {
			continue
		}
		// Multiplication and MOD use the exact bound of a direct integer literal.
		// Addition/subtraction retain the established integer-domain coercion.
		// Columns and syntax-explicit casts retain their declared domains.
		if (name == "*" || name == "mod" || name == "%") && hasDecimalInput && inputs[i].IsIntOrUint() {
			width, exact := decimalIntegerWidth(literalExpr, inputs[i])
			if !exact || width <= 0 {
				continue
			}
			if !changed {
				result = append([]types.Type(nil), inputs...)
				changed = true
			}
			oid := types.T_decimal64
			if width > types.T_decimal64.ToType().Width {
				oid = types.T_decimal128
			}
			result[i] = types.New(oid, width, 0)
			continue
		}
		if !inputs[i].Oid.IsDecimal() {
			continue
		}
		var formatted string
		switch value := lit.Value.(type) {
		case *plan.Literal_Decimal64Val:
			formatted = types.Decimal64(value.Decimal64Val.A).Format(inputs[i].Scale)
		case *plan.Literal_Decimal128Val:
			formatted = types.Decimal128{
				B0_63:   uint64(value.Decimal128Val.A),
				B64_127: uint64(value.Decimal128Val.B),
			}.Format(inputs[i].Scale)
		case *plan.Literal_Sval:
			_, _, canonical, exact := PreparedDecimalRuntimeDomains(value.Sval)
			if !exact {
				continue
			}
			parseWidth := max(inputs[i].Width, inputs[i].Scale, int32(1))
			parsed, err := types.ParseDecimal256(canonical, parseWidth, inputs[i].Scale)
			if err != nil {
				continue
			}
			formatted = parsed.Format(inputs[i].Scale)
		default:
			continue
		}
		width := int32(0)
		for _, ch := range formatted {
			if ch >= '0' && ch <= '9' {
				width++
			}
		}
		unsigned := strings.TrimPrefix(formatted, "-")
		if strings.HasPrefix(unsigned, "0.") && width > 1 {
			// DECIMAL precision excludes the display-only zero to the left of
			// the decimal point. The scale itself remains a lower bound.
			width--
		}
		width = max(width, inputs[i].Scale, int32(1))
		if width <= 0 || width >= inputs[i].Width {
			continue
		}
		if !changed {
			result = append([]types.Type(nil), inputs...)
			changed = true
		}
		result[i].Width = width
	}
	return result
}

// An unresolved PREPARE parameter derives its numeric comparison domain
// from the other operand, in either order. Bound execution parameters and
// ordinary strings retain their actual source domains.
func normalizeUnresolvedParamComparisonArgs(ctx context.Context, name string, args []*Expr) error {
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
		if len(args) != 2 {
			return nil
		}
	default:
		return nil
	}

	for paramPos, peerPos := range []int{1, 0} {
		if !isUnresolvedPreparedParam(ctx, args[paramPos]) || !makeTypeByPlan2Expr(args[peerPos]).IsNumeric() {
			continue
		}
		castExpr, err := appendCastBeforeExpr(ctx, args[paramPos], args[peerPos].Typ)
		if err != nil {
			return err
		}
		args[paramPos] = castExpr
		return nil
	}
	return nil
}

// normalizeDecimalParamInArgs gives a direct prepared marker on the left of IN
// a provisional DECIMAL envelope when a list member supplies that domain.
// Parameters inside a DECIMAL-left list need no treatment here: the generic IN
// binder already recognizes direct numeric parameters and gives each one the
// left type while preserving a single typed list.
func normalizeDecimalParamInArgs(ctx context.Context, name string, args []*Expr) error {
	if (name != "in" && name != "not_in") || len(args) != 2 {
		return nil
	}
	list := args[1].GetList()
	if list == nil {
		return nil
	}

	if isUnresolvedPreparedParam(ctx, args[0]) {
		// Inspect the complete list before choosing a provisional envelope.
		// DECIMAL mixed with any approximate member has one FLOAT64 common
		// domain; selecting an earlier DECIMAL item would freeze the marker and
		// violate the precision/rounding behavior of the complete IN list.
		for _, item := range list.List {
			if item != nil && types.T(item.Typ.Id).IsFloat() {
				var err error
				floatType := makePlan2Type(&types.Type{Oid: types.T_float64})
				args[0], err = appendCastBeforeExpr(ctx, args[0], floatType)
				return err
			}
		}
		for _, item := range list.List {
			if item != nil && types.T(item.Typ.Id).IsDecimal() {
				var err error
				args[0], err = appendCastBeforeExpr(ctx, args[0], item.Typ)
				if err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}

// MySQL compares DATE values with strings in the DATETIME domain, so the
// string keeps any time-of-day it carries instead of being truncated to a
// pure date. Binary comparisons and BETWEEN share one literal-eligibility
// rule (isDateComparisonStringLiteral): character string literals and
// binary-introducer (_binary'...') literals qualify, because MySQL coerces
// both to DATETIME in temporal comparisons. A string keeps the DATE domain
// (and its column/index fast path) only when both domains are proven
// equivalent for it: the canonical
// datetime parser accepts it with a zero time-of-day AND the DATE cast
// parser accepts it with the same calendar date, because the DATE domain
// then only drops that zero time portion and DATE promotes to midnight. Any
// other datetime-parseable string literal promotes the comparison to
// DATETIME(6); strings the datetime parser rejects keep the existing
// DATE-domain behavior, including its error reporting.
//
// BETWEEN applies the same per-bound rule. When both bounds are datetime
// parseable string literals and at least one promotes, both bounds cast to
// DATETIME(6) and the fused range evaluates in one uniform domain. A fused
// range cannot honor a promoting bound otherwise: its shared cast domain
// would truncate that bound's time portion, while NOT BETWEEN — which
// rewrites to two independent comparisons before function binding — would
// preserve it, so a row could satisfy both expr BETWEEN a AND b and expr
// NOT BETWEEN a AND b. The positive range therefore expands to the same
// independent comparisons NOT BETWEEN uses, and each bound converts exactly
// as it would in a standalone comparison. That expansion rebinds the left
// operand in each comparison, so a volatile left operand (for example
// nextval) must carry a binder-issued evaluation memo (markVolatileInLeft)
// that shares one evaluation between both copies; without a memo the range
// keeps its fused single-evaluation form. The returned expression replaces
// the fused range; it is nil when the range keeps its original form.
func normalizeDateStringComparisonArgs(ctx context.Context, name string, args []*Expr) (*Expr, error) {
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
		if len(args) != 2 {
			return nil, nil
		}
		for _, pos := range []int{0, 1} {
			if args[pos].Typ.Id != int32(types.T_date) || !isDateComparisonStringLiteral(args[1-pos]) {
				continue
			}
			promote, _ := dateStringLiteralPromotion(args[1-pos])
			if !promote {
				return nil, nil
			}
			castExpr, err := appendCastBeforeExpr(ctx, args[1-pos], makePlan2Type(datetimeMaxScaleType()))
			if err != nil {
				return nil, err
			}
			args[1-pos] = castExpr
			return nil, nil
		}
	case "between":
		castBothBounds, expandRange := dateStringBetweenNormalization(args)
		if castBothBounds {
			for _, pos := range []int{1, 2} {
				castExpr, err := appendCastBeforeExpr(ctx, args[pos], makePlan2Type(datetimeMaxScaleType()))
				if err != nil {
					return nil, err
				}
				args[pos] = castExpr
			}
			return nil, nil
		}
		if !expandRange {
			return nil, nil
		}
		// The expanded range rebinds its left operand once per comparison. A
		// volatile left operand must arrive with an evaluation memo assigned by
		// the binder (markVolatileInLeft); without one the expansion would
		// evaluate it twice, so the range keeps its fused single-evaluation
		// form instead.
		if containsVolatileFunction(args[0]) && args[0].AuxId >= 0 {
			return nil, nil
		}
		return bindBetweenAsComparisons(ctx, args)
	}
	return nil, nil
}

// dateStringBetweenNormalization decides how a BETWEEN range with a
// DATE-typed left operand and string-literal bounds normalizes (see
// normalizeDateStringComparisonArgs). castBothBounds keeps the fused range
// and casts both bounds to DATETIME(6), which is possible only when both
// bounds are datetime parseable. expandRange rewrites the range to the same
// independent comparisons NOT BETWEEN uses. The binder consults the same
// decision so a volatile left operand receives an evaluation memo exactly
// when the range will expand.
func dateStringBetweenNormalization(args []*Expr) (castBothBounds bool, expandRange bool) {
	if len(args) != 3 || args[0].Typ.Id != int32(types.T_date) {
		return false, false
	}
	promote1, parseable1 := dateStringLiteralPromotion(args[1])
	promote2, parseable2 := dateStringLiteralPromotion(args[2])
	return temporalStringBetweenNormalization(promote1, parseable1, promote2, parseable2)
}

// temporalStringBetweenNormalization is the shared fused-versus-expanded
// policy for temporal string bounds. DATE and DATETIME keep their distinct
// per-bound promotion rules but cannot diverge on the resulting range shape.
func temporalStringBetweenNormalization(promote1, parseable1, promote2, parseable2 bool) (castBothBounds bool, expandRange bool) {
	if !promote1 && !promote2 {
		return false, false
	}
	if parseable1 && parseable2 {
		return true, false
	}
	return false, true
}

// dateStringLiteralPromotion inspects an eligible string literal compared
// with a DATE operand (character string or binary-introducer literal; see
// isDateComparisonStringLiteral). promote is true when the string parses as a datetime
// and the DATE domain would change the outcome: either the string carries a
// non-zero time-of-day (which the DATE cast silently drops), or the DATE
// cast parser rejects the string or parses it to a different calendar day
// (for example the compact 'YYYYMMDDHHMMSS' form, which ParseDateCast
// refuses). datetimeParseable reports whether the canonical datetime parser
// accepts the string at all; BETWEEN consults it to decide whether both
// bounds can share one DATETIME domain or the range must expand to
// independent comparisons. Strings that fail the datetime parse keep the
// existing DATE-domain behavior, including its error reporting.
func dateStringLiteralPromotion(expr *Expr) (promote bool, datetimeParseable bool) {
	if !isDateComparisonStringLiteral(expr) {
		return false, false
	}
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || lit.IsBin {
		return false, false
	}
	text, ok := lit.Value.(*plan.Literal_Sval)
	if !ok {
		return false, false
	}
	dt, err := types.ParseDatetime(text.Sval, 6)
	if err != nil {
		return false, false
	}
	if dt.Hour() != 0 || dt.Minute() != 0 || dt.Sec() != 0 || dt.MicroSec() != 0 {
		return true, true
	}
	date, err := types.ParseDateCast(text.Sval)
	if err != nil || date != dt.ToDate() {
		return true, true
	}
	return false, true
}

func datetimeMaxScaleType() *types.Type {
	datetimeType := types.T_datetime.ToTypeWithScale(6)
	return &datetimeType
}

// MySQL preserves a string literal's fractional seconds when comparing it
// with DATETIME, even when the DATETIME operand has a smaller scale. Promote
// only a literal whose value would change if rounded to the column scale;
// lossless literals keep the existing column domain and index fast path.
// BETWEEN uses the same per-bound decision as the independent comparisons
// produced by NOT BETWEEN. Both parseable bounds can keep the fused range with
// DATETIME(6) casts while the column retains its declared domain and fast path;
// a mixed bound requires expansion to independent comparisons.
func normalizeDatetimeStringComparisonArgs(ctx context.Context, name string, args []*Expr) (*Expr, error) {
	if tableDumpPreDatetimeFractionalComparison(ctx) {
		return nil, nil
	}
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
		if len(args) != 2 {
			return nil, nil
		}
		for _, pos := range []int{0, 1} {
			if args[pos] == nil || args[1-pos] == nil || args[pos].Typ.Id != int32(types.T_datetime) {
				continue
			}
			promote, _ := datetimeStringLiteralPromotion(args[1-pos], args[pos].Typ.Scale)
			if !promote {
				continue
			}
			castExpr, err := appendCastBeforeExpr(ctx, args[1-pos], makePlan2Type(datetimeMaxScaleType()))
			if err != nil {
				return nil, err
			}
			args[1-pos] = castExpr
			return nil, nil
		}
	case "between":
		castBothBounds, expandRange := datetimeStringBetweenNormalization(args)
		if castBothBounds {
			for _, pos := range []int{1, 2} {
				castExpr, err := appendCastBeforeExpr(ctx, args[pos], makePlan2Type(datetimeMaxScaleType()))
				if err != nil {
					return nil, err
				}
				args[pos] = castExpr
			}
			return nil, nil
		}
		if !expandRange {
			return nil, nil
		}
		// Keep a volatile operand single-evaluated when no binder-issued memo is
		// available. The query binder assigns the shared memo before this hook.
		if containsVolatileFunction(args[0]) && args[0].AuxId >= 0 {
			return nil, nil
		}
		return bindBetweenAsComparisons(ctx, args)
	}
	return nil, nil
}

// datetimeStringBetweenNormalization mirrors the DATE range decision using
// the DATETIME column scale. The binder consults the same decision before
// expansion so both comparisons share one evaluation of a volatile operand.
func datetimeStringBetweenNormalization(args []*Expr) (castBothBounds bool, expandRange bool) {
	if len(args) != 3 || args[0] == nil || args[1] == nil || args[2] == nil ||
		args[0].Typ.Id != int32(types.T_datetime) {
		return false, false
	}
	scale := args[0].Typ.Scale
	promote1, parseable1 := datetimeStringLiteralPromotion(args[1], scale)
	promote2, parseable2 := datetimeStringLiteralPromotion(args[2], scale)
	return temporalStringBetweenNormalization(promote1, parseable1, promote2, parseable2)
}

func datetimeStringLiteralPromotion(expr *Expr, scale int32) (promote bool, datetimeParseable bool) {
	if scale < 0 || scale > 6 || !isDateComparisonStringLiteral(expr) {
		return false, false
	}
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || lit.IsBin {
		return false, false
	}
	text, ok := lit.Value.(*plan.Literal_Sval)
	if !ok {
		return false, false
	}
	fullPrecision, err := types.ParseDatetime(text.Sval, 6)
	if err != nil {
		return false, false
	}
	columnPrecision, err := types.ParseDatetime(text.Sval, scale)
	if err != nil {
		return false, true
	}
	return fullPrecision != columnPrecision, true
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

// isDateComparisonStringLiteral reports whether expr is a string literal
// eligible for DATE comparison normalization. Character string literals
// qualify; so do binary-introducer (_binary'...') literals, because MySQL
// coerces their string content to DATETIME in temporal comparisons exactly
// like character strings. Binary comparisons and BETWEEN share this one
// rule so NOT BETWEEN stays the exact negation of BETWEEN.
func isDateComparisonStringLiteral(expr *Expr) bool {
	return isCharacterStringLiteral(expr) || isBinaryIntroducerStringLiteral(expr)
}

// isBinaryIntroducerStringLiteral reports whether expr is a _binary'...'
// literal: a VARBINARY constant carrying string content. Hex and bit
// literals (IsBin) are excluded.
func isBinaryIntroducerStringLiteral(expr *Expr) bool {
	if expr.Typ.Id != int32(types.T_varbinary) {
		return false
	}
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || lit.IsBin {
		return false
	}
	_, ok := lit.Value.(*plan.Literal_Sval)
	return ok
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

// quoteJSONComparisonStringParam binds a string (or not yet typed) parameter
// compared with a JSON value. Equality binds like the equivalent character
// string literal, which compares the JSON operand as VARCHAR, in either
// operand order. Other parameters and orderings bind as a JSON string.
// Typed numeric and Boolean parameters need no rewrite: they bind like
// literals of their type.
func quoteJSONComparisonStringParam(ctx context.Context, name string, args []*Expr) error {
	if len(args) != 2 {
		return nil
	}
	for i := range args {
		param, other := args[i], args[1-i]
		if other.Typ.Id != int32(types.T_json) || !isDirectDynamicParam(param) {
			continue
		}
		oid := types.T(param.Typ.Id)
		if oid != types.T_any && !oid.IsMySQLString() {
			continue
		}
		switch name {
		case "=", "<=>", "<>", "!=":
			switch oid {
			case types.T_any, types.T_char, types.T_varchar, types.T_text, types.T_blob:
				varcharType := types.T_varchar.ToType()
				var err error
				args[1-i], err = appendCastBeforeExpr(ctx, other, makePlan2Type(&varcharType))
				return err
			}
		}
		quoted, err := BindFuncExprImplByPlanExpr(ctx, "json_quote", []*Expr{param})
		if err != nil {
			return err
		}
		jsonType := types.T_json.ToType()
		args[i], err = appendCastBeforeExpr(ctx, quoted, makePlan2Type(&jsonType))
		return err
	}
	return nil
}

func isDirectDynamicParam(expr *Expr) bool {
	_, ok := expr.Expr.(*plan.Expr_P)
	return ok
}

// Integer column comparisons may use exact constant conversion. This proof
// is lexical and range-checked; dynamic sources and derived numeric values
// continue through the ordinary comparison domain.
func integerColumnStringLiteralFits(column, value *Expr) bool {
	if column.GetCol() == nil || !types.T(column.Typ.Id).IsInteger() {
		return false
	}
	switch types.T(value.Typ.Id) {
	case types.T_char, types.T_varchar, types.T_text:
	default:
		return false
	}
	lit := value.GetLit()
	if lit == nil || lit.Isnull || lit.IsBin || lit.Src != nil {
		return false
	}
	text, ok := lit.Value.(*plan.Literal_Sval)
	if !ok {
		return false
	}
	token := strings.Trim(text.Sval, " \t\n\r\v\f")
	oid := types.T(column.Typ.Id)
	bits := oid.TypeLen() * 8
	if oid.IsUnsignedInt() {
		_, err := strconv.ParseUint(strings.TrimPrefix(token, "+"), 10, bits)
		return err == nil
	}
	_, err := strconv.ParseInt(token, 10, bits)
	return err == nil
}

func isUnresolvedPreparedParam(ctx context.Context, expr *Expr) bool {
	return expr != nil && expr.GetP() != nil && expr.Typ.Id == int32(types.T_text) &&
		preparedBindingState(ctx) == nil
}

// A prepared LAG/LEAD offset has TEXT as its transport type, but the window
// executor consumes integer vectors. Give a bare marker the same integer
// computation type as an explicit CAST(? AS SIGNED), while leaving literals,
// columns, and explicitly typed expressions on their existing binding path.
func normalizeLagLeadOffsetParam(ctx context.Context, name string, args []*Expr) error {
	if (name != "lag" && name != "lead") || len(args) < 2 || !isDirectDynamicParam(args[1]) {
		return nil
	}

	int64Type := types.T_int64.ToType()
	offset, err := appendCastBeforeExpr(ctx, args[1], makePlan2Type(&int64Type))
	if err != nil {
		return err
	}
	args[1] = offset
	return nil
}

// LAG/LEAD offsets must be non-NULL, non-negative integers. Prepared markers
// are normalized to int64 above and checked before execution or plan filling;
// row-dependent integer expressions are checked after evaluation by the
// window operator.
func validateLagLeadOffsetLiteral(ctx context.Context, name string, args []*Expr) error {
	if (name != "lag" && name != "lead") || len(args) < 2 {
		return nil
	}

	offsetExpr := args[1]
	if lagLeadArgumentIsNullLiteral(offsetExpr) || !types.T(offsetExpr.Typ.Id).IsInteger() {
		return moerr.NewWrongArguments(ctx, name)
	}
	lit := offsetExpr.GetLit()
	if lit != nil {
		if offset, ok := literalSignedValue(lit); ok && offset < 0 {
			return moerr.NewWrongArguments(ctx, name)
		}
	}
	return nil
}

func lagLeadArgumentIsNullLiteral(expr *Expr) bool {
	for expr != nil {
		if lit := expr.GetLit(); lit != nil {
			return lit.Isnull
		}
		fn := expr.GetF()
		if fn == nil || fn.GetFunc().GetObjName() != "cast" || len(fn.Args) == 0 {
			return false
		}
		expr = fn.Args[0]
	}
	return false
}

func (b *baseBinder) bindNumVal(astExpr *tree.NumVal, typ Type) (*Expr, error) {
	if b.inetNtoaNumericLiteralContext {
		switch astExpr.ValType {
		case tree.P_hexnum, tree.P_bit:
			return b.bindInetNtoaBinaryLiteral(astExpr, typ)
		}
	}
	// over_int64_err := moerr.NewInternalError(b.GetContext(), "", "Constants over int64 will support in future version.")
	// rewrite the hexnum process logic
	// for float64, if the number is over 1<<53-1,it will lost, so if typ is float64,
	// don't cast 0xXXXX as float64, use the uint64
	returnDecimalExpr := func(val string) (*Expr, error) {
		ctx := b.GetContext()
		if typ.IsEmpty() {
			return makePlan2DecimalExprWithType(ctx, val)
		}
		if function.LegacyPowerForTableDump(ctx) {
			return appendCastBeforeExpr(ctx, makePlan2ReleasedDecimalSourceExpr(val), typ)
		}
		canonical := val
		var normalizedWidth int32
		if normalized, width, _, ok := normalizePlainDecimalLiteral(val); ok {
			canonical = normalized
			normalizedWidth = width
		}
		source := canonical
		isDecimalTarget := types.T(typ.Id).IsDecimal()
		if !isDecimalTarget {
			source = val
		}
		return appendCastBeforeExpr(ctx,
			makePlan2DecimalSourceExpr(source,
				isDecimalTarget && decimalLiteralRequiresV82(val, canonical, normalizedWidth)), typ)
	}

	returnRawLiteralExpr := func(val string, form plan.StringLiteralForm) (*Expr, error) {
		isBin := form == plan.StringLiteralForm_STRING_LITERAL_HEX ||
			form == plan.StringLiteralForm_STRING_LITERAL_BIT
		expr := makePlan2StringConstExprWithType(val, isBin)
		ctx := b.GetContext()
		if isBin && ctx != nil && ctx.Value(releasedRadixMetadataKey{}) != nil {
			// Released radix literals carried IsBin but no charset or
			// literal-form provenance. Scope this reconstruction to a
			// table-dump proof of the actual historical syntax.
			expr.Typ.Charset = 0
			expr.GetLit().LiteralForm = plan.StringLiteralForm_STRING_LITERAL_NONE
		} else {
			expr.GetLit().LiteralForm = form
		}
		if !typ.IsEmpty() {
			isFloat := types.T(typ.Id).IsFloat()
			return appendCastBeforeExpr(b.GetContext(), expr, typ, isBin, isFloat)
		}
		return expr, nil
	}
	returnBinaryIntroducerExpr := func(val string) (*Expr, error) {
		expr := makePlan2VarBinaryConstExprWithType(val)
		expr.GetLit().LiteralForm = plan.StringLiteralForm_STRING_LITERAL_BINARY_INTRODUCER
		if !typ.IsEmpty() {
			return appendCastBeforeExpr(b.GetContext(), expr, typ)
		}
		return expr, nil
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
		sourceLiteral := astExpr.String()
		literal := sourceLiteral
		var normalizedWidth int32
		if canonical, width, _, ok := normalizePlainDecimalLiteral(sourceLiteral); ok {
			literal = canonical
			normalizedWidth = width
		}
		if !typ.IsEmpty() {
			if typ.Id == int32(types.T_decimal64) {
				d64, err := types.ParseDecimal64(literal, typ.Width, typ.Scale)
				if err != nil {
					return nil, err
				}
				expr := plan.NewLiteralExpr(typ, &Const{
					Isnull: false,
					Value: &plan.Literal_Decimal64Val{
						Decimal64Val: &plan.Decimal64{A: int64(d64)},
					},
				})
				markDecimalLiteralRequiresV82(expr, sourceLiteral, literal, normalizedWidth)
				return expr, nil
			}
			if typ.Id == int32(types.T_decimal128) {
				d128, err := types.ParseDecimal128(literal, typ.Width, typ.Scale)
				if err != nil {
					return nil, err
				}
				a := int64(d128.B0_63)
				b := int64(d128.B64_127)
				expr := plan.NewLiteralExpr(typ, &Const{
					Isnull: false,
					Value: &plan.Literal_Decimal128Val{
						Decimal128Val: &plan.Decimal128{A: a, B: b},
					},
				})
				markDecimalLiteralRequiresV82(expr, sourceLiteral, literal, normalizedWidth)
				return expr, nil
			}
			source := literal
			isDecimalTarget := types.T(typ.Id).IsDecimal()
			if !isDecimalTarget {
				source = sourceLiteral
			}
			return appendCastBeforeExpr(b.GetContext(),
				makePlan2DecimalSourceExpr(source,
					isDecimalTarget && decimalLiteralRequiresV82(sourceLiteral, literal, normalizedWidth)), typ)
		}
		// Smart type selection for untyped decimal literals
		// Choose decimal64 if value fits, otherwise decimal128
		if isPlainDecimalLiteral(literal) &&
			decimalLiteralPrecision(literal) > types.T_decimal128.ToType().Width {
			return makePlan2DecimalExprWithType(b.GetContext(), sourceLiteral)
		}
		d128, scale, err := types.Parse128(literal)
		if err != nil {
			return makePlan2DecimalExprWithType(b.GetContext(), sourceLiteral)
		}

		// Check if value fits in decimal64 (18 digits precision)
		// decimal64 max: 999999999999999999 (18 nines)
		maxDecimal64 := uint64(999999999999999999)
		useDecimal64 := d128.B64_127 == 0 && d128.B0_63 <= maxDecimal64 && scale <= 18

		if useDecimal64 {
			d64 := types.Decimal64(d128.B0_63)
			expr := plan.NewLiteralExpr(plan.Type{Id: int32(types.T_decimal64), Width: 18, Scale: scale, NotNullable: true}, &Const{
				Isnull: false,
				Value: &plan.Literal_Decimal64Val{
					Decimal64Val: &plan.Decimal64{A: int64(d64)},
				},
			})
			markDecimalLiteralRequiresV82(expr, sourceLiteral, literal, normalizedWidth)
			return expr, nil
		}

		// Use decimal128 for higher precision
		a := int64(d128.B0_63)
		b := int64(d128.B64_127)
		expr := plan.NewLiteralExpr(plan.Type{Id: int32(types.T_decimal128), Width: 38, Scale: scale, NotNullable: true}, &Const{
			Isnull: false,
			Value: &plan.Literal_Decimal128Val{
				Decimal128Val: &plan.Decimal128{A: a, B: b},
			},
		})
		markDecimalLiteralRequiresV82(expr, sourceLiteral, literal, normalizedWidth)
		return expr, nil
	case tree.P_float64:
		originString := astExpr.String()
		if !typ.IsEmpty() && types.T(typ.Id).IsDecimal() {
			return returnDecimalExpr(originString)
		}
		// A plain decimal is exact SQL numeric syntax. Keep the decimal error
		// visible when it cannot be represented, instead of silently changing
		// the value to an approximate float64. Scientific notation retains its
		// existing float path because its effective decimal precision depends on
		// the exponent.
		if isPlainDecimalLiteral(originString) {
			return returnDecimalExpr(originString)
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
		return returnRawLiteralExpr(string(bytes), plan.StringLiteralForm_STRING_LITERAL_HEX)
	case tree.P_ScoreBinaryHexnum:
		s := astExpr.String()[2:]
		if len(s)%2 != 0 {
			s = string('0') + s
		}
		bytes, _ := hex.DecodeString(s)
		return returnBinaryIntroducerExpr(string(bytes))
	case tree.P_ScoreBinary:
		return returnBinaryIntroducerExpr(astExpr.String())
	case tree.P_bit:
		s := astExpr.String()[2:]
		bytes, _ := util.DecodeBinaryString(s)
		return returnRawLiteralExpr(string(bytes), plan.StringLiteralForm_STRING_LITERAL_BIT)
	case tree.P_char:
		expr := makePlan2StringConstExprWithType(astExpr.String())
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

// isDirectInetNtoaNumericLiteral limits the INET_NTOA literal override to the
// literal expression that is its argument. Applying the context to an entire
// argument subtree would silently change nested function semantics, e.g.
// INET_NTOA(CONCAT(X'31')) would make CONCAT see a number instead of its normal
// binary string. Unary +/- remain part of the direct numeric-literal form.
func isDirectInetNtoaNumericLiteral(expr tree.Expr) bool {
	expr = stripNameConstParens(expr)
	switch value := expr.(type) {
	case *tree.NumVal:
		switch value.ValType {
		case tree.P_hexnum, tree.P_bit,
			tree.P_int64, tree.P_uint64, tree.P_decimal, tree.P_float64:
			return true
		default:
			return false
		}
	case *tree.UnaryExpr:
		if value.Op != tree.UNARY_PLUS && value.Op != tree.UNARY_MINUS {
			return false
		}
		return isDirectInetNtoaNumericLiteral(value.Expr)
	default:
		return false
	}
}

// bindInetNtoaBinaryLiteral retains MySQL's numeric interpretation of HEX/BIT
// literals for INET_NTOA. The generic literal binder intentionally represents
// the same syntax as a binary string for functions where byte semantics are
// required, so this conversion is kept local to INET_NTOA.
func (b *baseBinder) bindInetNtoaBinaryLiteral(astExpr *tree.NumVal, typ Type) (*Expr, error) {
	digits := strings.TrimSpace(astExpr.String())
	base := 16
	switch astExpr.ValType {
	case tree.P_bit:
		base = 2
	}
	if len(digits) >= 2 && digits[0] == '0' &&
		((base == 16 && (digits[1] == 'x' || digits[1] == 'X')) ||
			(base == 2 && (digits[1] == 'b' || digits[1] == 'B'))) {
		digits = digits[2:]
	}
	if digits == "" {
		return makePlan2Uint64ConstExprWithType(0), nil
	}
	value, ok := new(big.Int).SetString(digits, base)
	if !ok {
		return nil, moerr.NewInvalidInputf(b.GetContext(), "invalid binary numeric literal '%s'", astExpr.String())
	}
	var expr *Expr
	if value.BitLen() > 64 {
		// Any value wider than UINT64 is outside INET_NTOA's valid IPv4
		// range. A typed maximum keeps the error-to-NULL behavior in the
		// existing numeric executor without introducing a new wide vector.
		expr = makePlan2Uint64ConstExprWithType(math.MaxUint64)
	} else {
		expr = makePlan2Uint64ConstExprWithType(value.Uint64())
	}
	if !typ.IsEmpty() {
		return appendCastBeforeExpr(b.GetContext(), expr, typ)
	}
	return expr, nil
}

// GetContext returns the binder's owning context with the D11 statement
// compatibility scalar attached, so the condition admission sites (IF/CASE
// typing, the boolean-context rewrites) see the same one-scalar decision the
// BindContext resolved. A resolved scalar overrides anything inherited on
// sysCtx; contexts without the scalar (tests, DUMP origin validation) keep
// the MySQL-compatible default, matching the resolver's default.
func (b *baseBinder) GetContext() context.Context {
	if b.ctx != nil && b.ctx.mysqlConditionalBooleanContractsValid {
		return function.WithMySQLConditionalBooleanContracts(b.sysCtx, b.ctx.mysqlConditionalBooleanContracts)
	}
	return b.sysCtx
}

// GetProcess exposes the compile session's process to the window-function
// binder surface so constant-expression folding uses the same deterministic
// evaluation engine (proc, mpool, sql_mode) as the rest of binding. The
// builder-less stub contexts used by unit tests report no process and the
// callers fall back to a bare-literal check.
func (b *baseBinder) GetProcess() *process.Process {
	if b == nil || b.builder == nil || b.builder.compCtx == nil {
		return nil
	}
	return b.builder.compCtx.GetProcess()
}

// --- util functions ----

// isBitwiseAggregateConversionInput selects only MySQL numeric-evaluation
// inputs for BIT_AND/OR/XOR. Keep native numeric, BIT, and binary-string
// aggregate paths untouched; binary strings must not be routed through an
// integer conversion.
func isBitwiseAggregateConversionInput(t types.Type) bool {
	if t.Charset == types.CharsetBinary {
		return false
	}
	switch t.Oid {
	case types.T_any,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_float32, types.T_float64,
		types.T_bf16, types.T_float16, types.T_float8, types.T_float4,
		types.T_char, types.T_varchar, types.T_text,
		types.T_date, types.T_datetime, types.T_timestamp, types.T_time, types.T_year:
		return true
	default:
		return false
	}
}

func appendBitwiseAggregateCastBeforeExpr(ctx context.Context, expr *Expr, toType Type) (*Expr, error) {
	return appendCastBeforeExprWithOverload(ctx, expr, toType, 4)
}

func appendCastBeforeExpr(ctx context.Context, expr *Expr, toType Type, isBin ...bool) (*Expr, error) {
	if expr != nil && types.T(expr.Typ.Id).IsDateRelate() &&
		(types.T(toType.Id) == types.T_decimal256 ||
			(types.T(toType.Id).IsFloat() && !function.IfTypeCastSupported(types.T(expr.Typ.Id), types.T(toType.Id)))) {
		// Bridge widening and unsupported floating targets through Decimal128.
		// Supported direct casts already preserve packed temporal values and
		// fractions, without an intermediate vector or decimal text conversion.
		intermediate := types.New(types.T_decimal128, 38, max(expr.Typ.Scale, 0))
		var err error
		expr, err = appendCastBeforeExprWithOverload(ctx, expr, makePlan2Type(&intermediate), 0)
		if err != nil {
			return nil, err
		}
	}
	return appendCastBeforeExprWithOverload(ctx, expr, toType, 0, isBin...)
}

func appendExplicitCastBeforeExpr(ctx context.Context, expr *Expr, toType Type) (*Expr, error) {
	return appendTemporalIntegerCast(ctx, expr, toType, nil)
}

// appendSyntaxExplicitCastBeforeExpr records syntax provenance while retaining
// legacy overload 0 except for typed DATE conversions, which need overload 1's
// SQL-mode-sensitive zero-date policy.
func appendSyntaxExplicitCastBeforeExpr(ctx context.Context, expr *Expr, toType Type) (*Expr, error) {
	overload := int32(0)
	if types.T(toType.Id) == types.T_date &&
		(types.T(expr.Typ.Id) == types.T_date || types.T(expr.Typ.Id) == types.T_datetime) {
		// The typed zero-date sentinel needs the expression CAST policy. The
		// existing explicit overload keeps it distinct from assignment casts.
		overload = 1
	}
	cast, err := appendCastBeforeExprWithOverload(ctx, expr, toType, overload)
	if err != nil {
		return nil, err
	}
	if fn := cast.GetF(); fn != nil && fn.Func != nil && fn.Func.GetObjName() == "cast" {
		fn.SyntaxExplicitCast = true
	}
	return cast, nil
}

func appendComparisonCastBeforeExpr(ctx context.Context, expr *Expr, toType Type) (*Expr, error) {
	if types.T(expr.Typ.Id).IsMySQLString() && types.T(toType.Id).IsMySQLString() &&
		expr.Typ.Charset == toType.Charset && expr.Typ.CollationVersion == toType.CollationVersion &&
		expr.Typ.CollationCoercibilitySet && !toType.CollationCoercibilitySet {
		// Comparison canonicalization changes representation, not collation
		// priority. PAD SPACE and window adapters rebuild targets from runtime
		// types, which omit these plan-only fields. Keep an already resolved
		// target's provenance when the caller supplies one.
		toType.CollationCoercibility = expr.Typ.CollationCoercibility
		toType.CollationCoercibilitySet = true
		toType.CollationMergeConflict = expr.Typ.CollationMergeConflict
	}
	return appendCastBeforeExprWithOverload(ctx, expr, toType, 2)
}

func appendSetOperationCastBeforeExpr(ctx context.Context, expr *Expr, toType Type) (*Expr, error) {
	return appendCastBeforeExprWithOverload(ctx, expr, toType, 3)
}

// hasPadSpaceStringProvenance identifies value-selecting string expressions
// that can expose representation-only CHAR padding after implicit promotion.
// Do not recurse through byte-transforming functions such as CONCAT: spaces
// produced there are part of the expression result rather than CHAR storage.
func hasPadSpaceStringProvenance(expr *Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Typ.PadSpace {
		return true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	if fn.Func.ObjName == "cast" && len(fn.Args) > 0 {
		fromType := makeTypeByPlan2Expr(fn.Args[0]).DeclaredType()
		toType := makeTypeByPlan2Expr(expr)
		if fromType.Oid == types.T_char &&
			(toType.Oid == types.T_varchar || toType.Oid == types.T_text) {
			return true
		}
		// LEAST/GREATEST compare through overload 2 before returning one of the
		// values. Follow that comparison-only wrapper so a value-selecting
		// parent can retain the source value's PAD SPACE provenance.
		return isCastOverload(expr, 2) && hasPadSpaceStringProvenance(fn.Args[0])
	}
	for _, idx := range padSpaceValueArgumentIndexes(fn.Func.ObjName, len(fn.Args)) {
		if hasPadSpaceStringProvenance(fn.Args[idx]) {
			return true
		}
	}
	return false
}

// padSpaceValueArgumentIndexes returns only arguments whose bytes can become
// the function result. In particular, max_by's order and tie arguments must
// not taint the first-argument value returned by the aggregate.
func padSpaceValueArgumentIndexes(name string, argsLength int) []int {
	switch name {
	case "case", "coalesce", "if", "iff":
		return controlFlowValueIndexes(name, argsLength)
	case "ifnull":
		if argsLength == 2 {
			return []int{0, 1}
		}
	case "lag", "lead":
		if argsLength >= 3 {
			return []int{0, 2}
		}
		if argsLength > 0 {
			return []int{0}
		}
	case "first_value", "last_value", "nth_value",
		"any_value", "min", "max", "max_by", "max_by_non_null":
		if argsLength > 0 {
			return []int{0}
		}
	case "least", "greatest":
		indexes := make([]int, argsLength)
		for i := range indexes {
			indexes[i] = i
		}
		return indexes
	}
	return nil
}

func appendPadSpaceComparisonCastIfNeeded(ctx context.Context, expr *Expr) (*Expr, error) {
	argType := makeTypeByPlan2Expr(expr)
	if (argType.Oid == types.T_varchar || argType.Oid == types.T_text) &&
		hasPadSpaceStringProvenance(expr) && !isCastOverload(expr, 2) {
		return appendComparisonCastBeforeExpr(ctx, expr, makePlan2Type(&argType))
	}
	return expr, nil
}

// appendPadSpaceWindowKeyCastIfNeeded canonicalizes direct CHAR window keys
// into the same PAD SPACE comparison domain as promoted string keys.
func appendPadSpaceWindowKeyCastIfNeeded(ctx context.Context, expr *Expr) (*Expr, error) {
	if isCastOverload(expr, 2) {
		return expr, nil
	}
	argType := makeTypeByPlan2Expr(expr).DeclaredType()
	if argType.Oid == types.T_char {
		targetType := argType
		targetType.Oid = types.T_varchar
		return appendComparisonCastBeforeExpr(ctx, expr, makePlan2Type(&targetType))
	}
	return appendPadSpaceComparisonCastIfNeeded(ctx, expr)
}

func isCastOverload(expr *Expr, overloadID int32) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" {
		return false
	}
	_, actualOverloadID := function.DecodeOverloadID(fn.Func.Obj)
	return actualOverloadID == overloadID
}

func isPadSpaceComparisonFunction(name string) bool {
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=", "between",
		"strcmp", "field", "least", "greatest":
		return true
	default:
		return false
	}
}

// Short duration literals retain overload zero in both eras. They cannot
// identify a historical binding when mixed with a fresh TIME expression.
func shortTimeLiteral(expr *Expr) bool {
	return expr.GetLit() != nil && len(expr.GetLit().GetSval()) < 14
}

func appendCastBeforeExprWithOverload(
	ctx context.Context, expr *Expr, toType Type, overloadID int32, isBin ...bool,
) (*Expr, error) {
	fromPadSpace := expr != nil &&
		(types.T(expr.Typ.Id) == types.T_char || hasPadSpaceStringProvenance(expr))
	expr, rewritten, err := rewriteMySQLSpecialTypeDisplayCast(ctx, expr, toType)
	if err != nil {
		return nil, err
	}
	if rewritten {
		return expr, nil
	}
	toType.NotNullable = expr.Typ.NotNullable
	// JSON literal null is a SQL NULL when converted to a numeric type, even
	// when the source JSON column is declared NOT NULL. Keep that runtime
	// contract in the plan so DISTINCT aggregate rewrites retain the null key.
	if types.T(expr.Typ.Id) == types.T_json && makeTypeByPlan2Type(toType).IsNumeric() {
		toType.NotNullable = false
	}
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
	typ.PadSpace = false
	if !typ.CollationCoercibilitySet && types.T(typ.Id).IsMySQLString() &&
		types.StaticStringDomain(makeTypeByPlan2Type(typ)) == types.StringDomainBinary {
		// A CAST result carries MySQL's IMPLICIT coercibility (2). Constant
		// folding replaces this cast with a literal that keeps only this Typ,
		// so without the stamp a folded CAST(x AS BINARY) drops to a coercible
		// literal (4) and loses to a column's collation instead of tying with
		// it byte-wise (issue #31175).
		typ.CollationCoercibility, typ.CollationCoercibilitySet = 2, true
	}
	if overloadID <= 1 && fromPadSpace &&
		(types.T(typ.Id) == types.T_varchar || types.T(typ.Id) == types.T_text) {
		typ.PadSpace = true
	}
	if len(isBin) == 2 && isBin[0] && isBin[1] {
		typ.Id = int32(types.T_uint64)
	}
	targetArg := &Expr{
		Typ: typ,
		Expr: &plan.Expr_T{
			T: &plan.TargetType{},
		},
	}
	args := []*Expr{expr, targetArg}
	id := fGet.GetEncodedOverloadID()
	// A short literal cannot contain YYYYMMDDhhmmss. Keep its existing
	// catalog identity so unchanged duration constants round-trip exactly.
	if id == function.EncodeOverloadID(function.CAST, function.TextTimeCastOverload) && shortTimeLiteral(expr) {
		id = function.EncodeOverloadID(function.CAST, 0)
	}
	typ.NotNullable = function.DeduceNotNullableForBinding(ctx, id, args)
	targetArg.Typ.NotNullable = typ.NotNullable
	return &Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: getFunctionObjRef(id, "cast"),
				Args: args,
			},
		},
		Typ: typ,
	}, nil
}

func rewriteMySQLSpecialTypeDisplayCast(ctx context.Context, expr *Expr, toType Type) (*Expr, bool, error) {
	if isSetDisplayValueExpr(expr) && types.T(toType.Id).IsInteger() && !isSetPlanType(&toType) {
		// SET columns are wrapped with cast_set_index_to_value during column
		// binding so ordinary projections expose their labels. Integer casts
		// require the stored bitmap instead; casting the label is both incorrect
		// and lossy for SET definitions that contain an empty member.
		if bitmap, ok := storedSetBitmapExpr(expr); ok {
			return bitmap, false, nil
		}
	}
	if types.T(toType.Id) == types.T_bool && function.MySQLConditionalBooleanContracts(ctx) {
		// D11 gate: this whole BOOL-target block binds with the MySQL
		// storage-truth contracts; a native-mode statement falls through to the
		// pre-contract behavior below, so explicit CAST ... AS BOOL keeps the
		// base bind/execute outcome byte-identically.
		// MySQL BIT (b'..') and HEX (x'..' / 0x..) literals are numeric bit
		// strings: a boolean context evaluates their payload numerically instead
		// of re-parsing the raw bytes as text. Fold the constant so logical
		// operators, CASE WHEN and predicates match the numeric semantics
		// arithmetic already gives these literals. Binary introducer strings are
		// excluded on purpose; they keep ordinary string truthiness.
		if isBinaryNumericLiteral(expr) {
			if literal := plan.NumericLiteralSource(expr); literal != nil && !literal.Isnull {
				nonzero := false
				for _, b := range []byte(literal.GetSval()) {
					if b != 0 {
						nonzero = true
						break
					}
				}
				// The folded BOOL constant is already the boolean value; the
				// pending cast must not wrap it again.
				replacement, err := replaceGuardedLiteral(ctx, expr, makePlan2BoolConstExprWithType(nonzero))
				return replacement, true, err
			}
		}
		// Boolean contracts (WHERE/HAVING/ON predicates, AND/OR/NOT, CASE WHEN,
		// IS TRUE/FALSE) follow MySQL numeric truth: the stored ENUM ordinal or
		// SET bitmap is the number that decides truthiness. Casting the display
		// label would fail parsing valid nonzero rows' text labels. Hand the
		// storage value to the pending BOOL cast instead.
		if isEnumOrSetDisplayValueExpr(expr) {
			if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
				return raw, false, nil
			}
		}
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
	if isEnumPlanType(&expr.Typ) && expr.Typ.EnumCollation != 0 {
		display.Typ.Charset = expr.Typ.EnumCollation
		display.Typ.CollationVersion = 0
		if types.IsUnicodeCollation(uint8(expr.Typ.EnumCollation)) {
			display.Typ.CollationVersion = uint32(types.CollationVersionV1)
		}
		display.Typ.CollationCoercibility = 2
		display.Typ.CollationCoercibilitySet = true
	}
	return display, nil
}

func storedSetBitmapExpr(expr *Expr) (*Expr, bool) {
	if !isSetDisplayValueExpr(expr) {
		return expr, false
	}
	fn := expr.GetF()
	if len(fn.Args) != 2 || fn.Args[1] == nil {
		return expr, false
	}
	bitmap := DeepCopyExpr(fn.Args[1])
	// The hidden projection is the physical uint64 representation, not a SQL
	// SET value. Clear the member metadata so downstream assignment treats it
	// as an ordinary bitmap and does not convert it back through SET semantics.
	bitmap.Typ.Enumvalues = ""
	return bitmap, true
}

// storedMySQLSpecialTypeExpr removes the presentation wrapper that column
// binding adds for ENUM and SET.  The wrapper is appropriate for ordinary
// string contexts, but numeric contracts must consume the stored ENUM ordinal
// or SET bitmap.  Keep this narrowly structural: only the wrappers made by
// makeEnumOrSetDisplayValue are unwrapped.
func storedMySQLSpecialTypeExpr(expr *Expr) (*Expr, bool) {
	if isSetDisplayValueExpr(expr) {
		return storedSetBitmapExpr(expr)
	}
	if expr == nil {
		return expr, false
	}
	fn := expr.GetF()
	if !validMySQLSpecialDisplayCall(fn) {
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
	// Numeric aggregates and BIT_COUNT consume ENUM ordinals and SET bitmaps.
	// Resolve storage even when a display string matches a string overload.
	if usesMySQLSpecialNumericInput(name, len(args)) {
		return rawArgs
	}

	// The display-bound operands describe the contract selected for this SQL
	// expression.  In particular, resolving a raw ENUM against a string can
	// itself select a numeric comparison rule, so do not use the raw overload
	// to decide whether the caller asked for numeric semantics.
	displayTypes := make([]types.Type, len(args))
	for i, arg := range args {
		displayTypes[i] = makeTypeByPlan2Expr(arg)
	}
	resolved, err := function.GetFunctionByName(ctx, name, displayTypes)
	if err != nil {
		return useStoredMySQLSpecialTypesForNumericInList(name, args, rawArgs)
	}
	targets, shouldCast := resolved.ShouldDoImplicitTypeCast()
	if !shouldCast || len(targets) != len(rawArgs) {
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

func usesMySQLSpecialNumericInput(name string, argCount int) bool {
	if argCount != 1 {
		return false
	}
	switch name {
	case "sum", "avg", "bit_and", "bit_or", "bit_xor", "bit_count":
		return true
	default:
		return false
	}
}

// An IN list is represented as a plan.ExprList and is not assigned one scalar
// cast target by the function registry.  Its already-bound member types are
// therefore the operand contract: use the stored value only when every member
// is numeric. Mixed lists select the comparison domain for each candidate.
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
	for _, member := range list.List {
		if !makeTypeByPlan2Expr(member).IsNumeric() {
			return false
		}
	}
	return true
}

// useStoredMySQLSpecialTypesForNumericSubquery applies the numeric operand
// contract in both directions. Subquery references expose one scalar type for
// single-column results, so tuple comparisons inspect the original bound
// operands position-by-position rather than the tuple type itself.
func (b *baseBinder) useStoredMySQLSpecialTypesForNumericSubquery(
	left, subqueryExpr *Expr,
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
			recovered, changed, err := storedMySQLSpecialNumericExpr(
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
		recovered, changed, err := storedMySQLSpecialNumericExpr(
			b.GetContext(), b.ctx, left,
		)
		if err != nil {
			return nil, err
		}
		if changed {
			rewrittenLeft = recovered
		}
	}

	var rewrittenProjects []*Expr
	for i, project := range projectList {
		if project == nil || !numericSubqueryOperandAt(left, i) {
			continue
		}
		recovered, changed, err := storedMySQLSpecialNumericProject(
			b.GetContext(), subCtx, project, int32(i),
		)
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
		node.ProjectList = rewrittenProjects
		if rowSize == 1 {
			subqueryExpr.Typ = rewrittenProjects[0].Typ
		}
		if subCtx != nil {
			var rewrittenResults []*Expr
			for i := range rewrittenProjects {
				if i >= len(subCtx.results) || rewrittenProjects[i] == projectList[i] {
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

func storedMySQLSpecialNumericExpr(
	ctx context.Context, bindCtx *BindContext, expr *Expr,
) (*Expr, bool, error) {
	if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
		return raw, true, nil
	}
	if bindCtx == nil {
		return expr, false, nil
	}
	storageType := bindCtx.mysqlSpecialOrderTypeForExpr(expr)
	if storageType == nil || !mysqlSpecialNumericTypeReversible(storageType) {
		return expr, false, nil
	}
	recovered, err := makeMySQLSpecialNumericValue(ctx, expr, storageType)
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
	if bindCtx == nil {
		return expr, false, nil
	}
	storageType := bindCtx.mysqlSpecialOrderTypeForProject(projectPos)
	if storageType == nil || !mysqlSpecialNumericTypeReversible(storageType) {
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
	return fn != nil && fn.Func != nil && fn.Func.ObjName == moSetCastIndexToValueFun
}

func isEnumOrSetDisplayValueExpr(expr *Expr) bool {
	if isSetDisplayValueExpr(expr) {
		return true
	}
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && fn.Func.ObjName == moEnumCastIndexToValueFun
}

func quoteEnumOrSetDisplayValueAsJSON(ctx context.Context, expr *Expr) (*Expr, error) {
	quoted, err := BindFuncExprImplByPlanExpr(ctx, "json_quote", []*Expr{expr})
	if err != nil {
		return nil, err
	}
	quoted.Typ.NotNullable = expr.Typ.NotNullable
	return makePlan2CastExpr(ctx, quoted, plan.Type{
		Id:          int32(types.T_json),
		NotNullable: expr.Typ.NotNullable,
	})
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
	// a bf16, float16, float8 or float4 value is an interval as its float32 value
	if types.T(firstExpr.Typ.Id).IsLowPrecisionFloat() {
		if firstExpr, err = appendCastBeforeExpr(ctx, firstExpr, plan.Type{Id: int32(types.T_float32)}); err != nil {
			return nil, err
		}
	}
	markerDate := temporalDirectMarker(dateExpr)
	if markerDate {
		if rawPreparedCalendarMarker(dateExpr) {
			dateExpr, err = appendCastBeforeExpr(ctx, unwrapPreparedImplicitCast(dateExpr, true), plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen})
		} else {
			target := preparedCalendarMarkerResult(ctx, dateExpr, timestampAddDateUnit(intervalType) || intervalType == types.Year_Month)
			dateExpr, err = bindTemporalMarkerConsumer(ctx, dateExpr, target)
		}
		if err != nil {
			return nil, err
		}
	}
	if dateExpr.Typ.Id == int32(types.T_time) {
		// Check the SQL unit before a string or marker can be normalized to
		// MICROSECOND. Calendar units have no stable TIME result semantics.
		switch intervalType {
		case types.MicroSecond, types.Second, types.Minute, types.Hour,
			types.Second_MicroSecond, types.Minute_MicroSecond,
			types.Minute_Second, types.Hour_MicroSecond,
			types.Hour_Second, types.Hour_Minute:
		default:
			return nil, moerr.NewInvalidArg(ctx, "time interval unit", intervalType)
		}

		// Integers use their canonical digit spelling in compound fields.
		// Other values retain their actual source type for row-wise TIME
		// normalization, where NULL and overflow diagnostics are distinguishable.
		switch intervalType {
		case types.Second_MicroSecond, types.Minute_MicroSecond,
			types.Minute_Second, types.Hour_MicroSecond,
			types.Hour_Second, types.Hour_Minute:
			switch firstExpr.Typ.Id {
			case int32(types.T_int8), int32(types.T_int16), int32(types.T_int32), int32(types.T_int64),
				int32(types.T_uint8), int32(types.T_uint16), int32(types.T_uint32), int32(types.T_uint64),
				int32(types.T_any):
				firstExpr, err = appendCastBeforeExpr(ctx, firstExpr, plan.Type{
					Id: int32(types.T_varchar), Width: types.MaxVarcharLen,
				})
				if err != nil {
					return nil, err
				}
			}
		}
		switch types.T(firstExpr.Typ.Id) {
		case types.T_char, types.T_varchar, types.T_text,
			types.T_float32, types.T_float64,
			types.T_decimal64, types.T_decimal128, types.T_decimal256:
			return []*Expr{dateExpr, firstExpr, makePlan2Int64ConstExprWithType(int64(intervalType))}, nil
		}
	}
	// Calendar DAY uses integral days; SECOND truncates to microseconds.
	// Preserve the evaluated source type so DECIMAL DAY can round while
	// floating/text DAY truncate. TIME retains its separate raw contract above.
	if dateExpr.Typ.Id != int32(types.T_time) && (intervalType == types.Day || intervalType == types.Second) {
		switch types.T(firstExpr.Typ.Id) {
		case types.T_char, types.T_varchar, types.T_text, types.T_any,
			types.T_float32, types.T_float64,
			types.T_decimal64, types.T_decimal128, types.T_decimal256:
			number, err := BindFuncExprImplByPlanExpr(ctx, "to_calendar_interval", []*Expr{
				firstExpr, makePlan2Int64ConstExprWithType(int64(intervalType)),
			})
			if err != nil {
				return nil, err
			}
			unit := intervalType
			if intervalType == types.Second {
				unit = types.MicroSecond
				if dateExpr.Typ.Id == int32(types.T_date) {
					dateExpr, err = appendCastBeforeExpr(ctx, dateExpr, plan.Type{Id: int32(types.T_datetime)})
					if err != nil {
						return nil, err
					}
				}
			}
			return []*Expr{dateExpr, number, makePlan2Int64ConstExprWithType(int64(unit))}, nil
		}
	}

	if numberExpr, returnType, handled, err := bindStringIntervalExpr(ctx, firstExpr, intervalType); err != nil {
		return nil, err
	} else if handled {
		// "date '2020-10-10' - interval 1 Hour"  will return datetime
		// so we rewrite "date '2020-10-10' - interval 1 Hour"  to  "date_add(datetime, 1, hour)"
		if !markerDate && dateExpr.Typ.Id == int32(types.T_date) {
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
			numberExpr,
			makePlan2Int64ConstExprWithType(int64(returnType)),
		}, nil
	}

	// "date '2020-10-10' - interval 1 Hour"  will return datetime
	// so we rewrite "date '2020-10-10' - interval 1 Hour"  to  "date_add(datetime, 1, hour)"
	if !markerDate && dateExpr.Typ.Id == int32(types.T_date) {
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
	// Compound numeric fields have the same grammar for every supported
	// temporal result family. The old fallthrough cast to INT64 discarded the
	// compound unit and interpreted values such as 1.5 HOUR_SECOND as 2us.
	switch intervalType {
	case types.Second_MicroSecond, types.Minute_MicroSecond, types.Minute_Second,
		types.Hour_MicroSecond, types.Hour_Second, types.Hour_Minute,
		types.Day_MicroSecond, types.Day_Second, types.Day_Minute, types.Day_Hour,
		types.Year_Month:
		switch types.T(firstExpr.Typ.Id) {
		case types.T_float32, types.T_float64,
			types.T_decimal64, types.T_decimal128, types.T_decimal256:
			numberExpr, returnType, err := bindTypedNumericIntervalExpr(ctx, firstExpr, intervalType)
			if err != nil {
				return nil, err
			}
			return []*Expr{dateExpr, numberExpr, makePlan2Int64ConstExprWithType(int64(returnType))}, nil
		case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
			types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
			stringExpr, err := appendCastBeforeExpr(ctx, firstExpr, plan.Type{
				Id: int32(types.T_varchar), Width: types.MaxVarcharLen,
			})
			if err != nil {
				return nil, err
			}
			numberExpr, returnType, _, err := bindStringIntervalExpr(ctx, stringExpr, intervalType)
			if err != nil {
				return nil, err
			}
			return []*Expr{dateExpr, numberExpr, makePlan2Int64ConstExprWithType(int64(returnType))}, nil
		}
	}

	// A CAST must contribute its evaluated value. Safe constant decimal
	// expressions retain exact bind-time folding; overflow is deferred so an
	// unselected CASE branch cannot fail while binding.
	isTimeUnit := intervalType == types.Second || intervalType == types.Minute ||
		intervalType == types.Hour || intervalType == types.Day
	isDecimalOrFloat := firstExpr.Typ.Id == int32(types.T_decimal64) ||
		firstExpr.Typ.Id == int32(types.T_decimal128) ||
		firstExpr.Typ.Id == int32(types.T_decimal256) ||
		firstExpr.Typ.Id == int32(types.T_float32) ||
		firstExpr.Typ.Id == int32(types.T_float64)
	if isTimeUnit {
		// Exact constant DECIMAL normalization preserves the established plan
		// representation and protocol marker. An unrepresentable value must
		// reach execution so an inactive CASE arm cannot fail during binding.
		if finalValue, _, handled, err := normalizeDecimalIntervalValue(firstExpr, intervalType); err == nil && handled {
			return []*Expr{dateExpr, makeDecimalIntervalValueExpr(firstExpr, finalValue),
				makePlan2Int64ConstExprWithType(int64(types.MicroSecond))}, nil
		}
		// Only a genuine FLOAT literal may be folded. Unwrapping a CAST's
		// child changes the value and is the source of the old -1.5 -> -15s bug.
		if lit := firstExpr.GetLit(); lit != nil {
			var value float64
			var ok bool
			switch v := lit.Value.(type) {
			case *plan.Literal_Dval:
				value, ok = v.Dval, true
			case *plan.Literal_Fval:
				value, ok = float64(v.Fval), true
			}
			if ok {
				multiplier, _ := intervalMicrosecondMultiplier(intervalType)
				microseconds := math.Round(value * float64(multiplier))
				if microseconds >= math.MinInt64 && microseconds < float64(math.MaxInt64) {
					return []*Expr{dateExpr, makeDecimalIntervalValueExpr(firstExpr, int64(microseconds)),
						makePlan2Int64ConstExprWithType(int64(types.MicroSecond))}, nil
				}
			}
		}
	}
	if (isTimeUnit || intervalType == types.MicroSecond) && isDecimalOrFloat {
		numberExpr, returnType, err := bindTypedNumericIntervalExpr(ctx, firstExpr, intervalType)
		if err != nil {
			return nil, err
		}
		return []*Expr{dateExpr, numberExpr, makePlan2Int64ConstExprWithType(int64(returnType))}, nil
	}

	numberExpr, err := appendCastBeforeExpr(ctx, firstExpr, plan.Type{Id: int32(types.T_int64)})
	if err != nil {
		return nil, err
	}

	return []*Expr{
		dateExpr,
		numberExpr,
		makePlan2Int64ConstExprWithType(int64(intervalType)),
	}, nil
}

func bindTypedNumericIntervalExpr(ctx context.Context, expr *Expr, intervalType types.IntervalType) (*Expr, types.IntervalType, error) {
	_, normalizedType, err := types.NormalizeInterval("0", intervalType)
	if err != nil {
		return nil, types.IntervalTypeInvalid, err
	}
	switch intervalType {
	case types.Second, types.Minute, types.Hour, types.Day,
		types.Minute_Second, types.Hour_Second, types.Day_Second:
		normalizedType = types.MicroSecond
	}
	numberExpr, err := BindFuncExprImplByPlanExpr(ctx, "to_interval_microsecond", []*Expr{
		expr, makePlan2Int64ConstExprWithType(int64(intervalType)),
	})
	return numberExpr, normalizedType, err
}

// bindStringIntervalExpr keeps VARCHAR/CHAR/TEXT interval semantics identical for
// literals and column expressions. Dynamic values are normalized row-by-row at
// execution time instead of using a normal VARCHAR -> INT64 cast.
func bindStringIntervalExpr(ctx context.Context, expr *Expr, intervalType types.IntervalType) (*Expr, types.IntervalType, bool, error) {
	if expr.Typ.Id != int32(types.T_varchar) && expr.Typ.Id != int32(types.T_char) &&
		expr.Typ.Id != int32(types.T_text) {
		return nil, types.IntervalTypeInvalid, false, nil
	}
	if lit := expr.GetLit(); lit != nil {
		if lit.Isnull {
			null := makePlan2Int64ConstExprWithType(0)
			null.GetLit().Isnull = true
			null.Typ.NotNullable = false
			return null, intervalType, true, nil
		}
		number, normalizedType, overflow, err := types.NormalizeIntervalWithOverflow(lit.GetSval(), intervalType)
		if err != nil {
			if !overflow {
				null := makePlan2Int64ConstExprWithType(0)
				null.GetLit().Isnull = true
				null.Typ.NotNullable = false
				return null, intervalType, true, nil
			}
			// Preserve a provably out-of-domain count until arithmetic can
			// determine whether the row is active and its base is non-NULL.
			number, normalizedType = math.MinInt64, intervalType
		}
		return makePlan2Int64ConstExprWithType(number), normalizedType, true, nil
	}

	// A dynamic expression needs one result unit for every row. Fractional
	// values of these units normalize to microseconds, so whole values must
	// use that same unit too.
	_, normalizedType, err := types.NormalizeInterval("0", intervalType)
	if err != nil {
		return nil, types.IntervalTypeInvalid, false, err
	}
	switch intervalType {
	case types.Second, types.Minute, types.Hour, types.Day,
		types.Minute_Second, types.Hour_Second, types.Day_Second:
		normalizedType = types.MicroSecond
	}
	numberExpr, err := BindFuncExprImplByPlanExpr(ctx, "to_interval_microsecond", []*Expr{
		expr,
		makePlan2Int64ConstExprWithType(int64(intervalType)),
	})
	if err != nil {
		return nil, types.IntervalTypeInvalid, false, err
	}
	return numberExpr, normalizedType, true, nil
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
	strType := makeGeneratedPlan2Type(types.T_char, 0, 0, false)
	strExpr := plan.NewLiteralExpr(strType, &Const{
		Value: &plan.Literal_Sval{
			Sval: "day",
		},
	})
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

	if numberExpr, returnType, handled, err := bindStringIntervalExpr(ctx, firstExpr, intervalType); err != nil {
		return nil, err
	} else if handled {
		return []*Expr{
			numberExpr,
			makePlan2Int64ConstExprWithType(int64(returnType)),
		}, nil
	}

	// For time units (SECOND, MINUTE, HOUR, DAY), we need to handle decimal/float values
	// by converting them to microseconds. Check if firstExpr is a literal with decimal/float type.
	isTimeUnit := intervalType == types.Second || intervalType == types.Minute ||
		intervalType == types.Hour || intervalType == types.Day
	if isTimeUnit {
		if finalValue, _, handled, err := normalizeDecimalIntervalValue(firstExpr, intervalType); err != nil {
			return nil, err
		} else if handled {
			return []*Expr{
				makeDecimalIntervalValueExpr(firstExpr, finalValue),
				makePlan2Int64ConstExprWithType(int64(types.MicroSecond)),
			}, nil
		}
	}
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
				d64 := types.Decimal64(d64val.Decimal64Val.A)
				scale := firstExpr.Typ.Scale
				if scale < 0 {
					scale = 0
				}
				floatVal = types.Decimal64ToFloat64(d64, scale)
				hasValue = true
			} else if d128val, ok := lit.Value.(*plan.Literal_Decimal128Val); ok {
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
				makeDecimalIntervalValueExpr(firstExpr, finalValue),
				// Use MicroSecond type since we've converted to microseconds
				makePlan2Int64ConstExprWithType(int64(types.MicroSecond)),
			}, nil
		}
	}

	numberExpr, err := appendCastBeforeExpr(ctx, firstExpr, plan.Type{Id: int32(types.T_int64)})
	if err != nil {
		return nil, err
	}

	return []*Expr{
		numberExpr,
		makePlan2Int64ConstExprWithType(int64(intervalType)),
	}, nil
}

// intervalArithmeticTextOperand reports whether the non-INTERVAL operand of
// `expr +/- INTERVAL n unit` is evaluated like DATE_ADD/DATE_SUB's first
// argument: any MySQL string type (CHAR, VARCHAR, TEXT, BINARY, BLOB...) or a
// prepared-statement parameter marker, whose value is only known at EXECUTE.
// DATE_ADD/DATE_SUB already accept all of these; the operator spelling must
// not depend on which string type or protocol supplied the value.
func intervalArithmeticTextOperand(expr *Expr) bool {
	return types.T(expr.Typ.Id).IsMySQLString() || temporalDirectMarker(expr)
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
				return nil, moerr.NewInternalError(ctx, "tuple length mismatch")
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
			return nil, moerr.NewInternalError(ctx, "IN list must contain tuples")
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
	if fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" && !fn.SyntaxExplicitCast &&
		len(fn.Args) == 2 && fn.Args[1].GetT() != nil &&
		arg.Typ.CollationCoercibilitySet && arg.Typ.CollationCoercibility == 0 {
		// COLLATE binds as a cast with explicit collation provenance. Validate
		// its operand recursively instead of admitting arbitrary foldable code.
		return validNameConstValueExpr(fn.Args[0], allowCanonicalStringCast)
	}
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
	case *tree.CollateExpr:
		return validNameConstLiteralValueAst(value.Expr, allowCanonicalStringCast)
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

// replaceGuardedLiteral substitutes a binder-computed value without dropping
// the UDF argument evaluations that produce it. The replacement is computed,
// so it uses an ordinary CASE rather than the literal-provenance overload.
func replaceGuardedLiteral(ctx context.Context, source, replacement *Expr) (*Expr, error) {
	if !plan.IsGuardedLiteralCase(source.GetF()) {
		return replacement, nil
	}
	args := source.GetF().Args
	body, err := replaceGuardedLiteral(ctx, args[1], replacement)
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(ctx, "case", []*Expr{args[0], body})
}

func isBinaryNumericLiteral(expr *Expr) bool {
	if expr == nil {
		return false
	}
	literal := plan.NumericLiteralSource(expr)
	if literal == nil || !literal.IsBin {
		return false
	}
	switch literal.LiteralForm {
	case plan.StringLiteralForm_STRING_LITERAL_HEX,
		plan.StringLiteralForm_STRING_LITERAL_BIT:
		return true
	default:
		return false
	}
}

// normalizeInetNtoaBinaryPlanLiteral mirrors the AST-side HEX/BIT handling for
// callers that already own a plan expression. The literal payload is big
// endian for both forms, so SetBytes preserves the numeric value even when the
// value has leading zero bytes. Binary introducer strings are deliberately not
// included: unlike HEX/BIT literals, they retain ordinary string-prefix
// semantics in INET_NTOA.
func normalizeInetNtoaBinaryPlanLiteral(ctx context.Context, args []*Expr) error {
	if len(args) != 1 || !isBinaryNumericLiteral(args[0]) {
		return nil
	}
	literal := plan.NumericLiteralSource(args[0])
	payload := []byte(literal.GetSval())
	if len(payload) == 0 {
		return nil
	}
	value := new(big.Int).SetBytes(payload)
	number := value.Uint64()
	if value.BitLen() > 64 {
		number = math.MaxUint64
	}
	var err error
	args[0], err = replaceGuardedLiteral(ctx, args[0], makePlan2Uint64ConstExprWithType(number))
	return err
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
	if b.integerArgumentSourceContext || b.suppressDefaultValueBindType {
		return plan.Type{}
	}
	var typ plan.Type
	if d, ok := b.impl.(*DefaultBinder); ok {
		typ = d.typ
	} else if r, ok := b.impl.(*ReplaceValueBinder); ok {
		typ = r.typ
	}
	// A numeric, hex or bit literal is not a vector value: a vector column type is not
	// its binding type, so CAST(X'...' AS BLOB) keeps the BLOB binary vector input.
	if types.T(typ.Id).IsArray() {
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

func isUnaryPlusTemporalOperand(expr *Expr) bool {
	switch types.T(expr.Typ.Id) {
	case types.T_date, types.T_time, types.T_datetime, types.T_timestamp:
		return true
	}
	return false
}

// BindDefaultFunc resolves DEFAULT(col_name) at bind time against catalog column
// metadata without registering a row-level column reference.
func (b *baseBinder) BindDefaultFunc(astExpr *tree.UnresolvedName, depth int32) (*plan.Expr, error) {
	if astExpr == nil {
		return nil, moerr.NewInvalidInput(b.GetContext(), "invalid argument to DEFAULT function")
	}
	if b.ctx == nil {
		return nil, moerr.NewBadFieldError(b.GetContext(), astExpr.ColNameOrigin(), "field list")
	}

	col := astExpr.ColName()
	table := astExpr.TblName()
	db := astExpr.DbName()
	name := tree.String(astExpr, dialect.MYSQL)

	colPos := NotFound
	var resolvedBinding *Binding

	if len(table) == 0 {
		if binding, ok := b.ctx.bindingByCol[col]; ok {
			if binding == nil {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", name)
			}
			resolvedBinding = binding
			colPos = binding.colIdByName[col]
		}
	} else {
		binding, ambiguous := b.builder.resolveTableBinding(b.ctx, db, table)
		if ambiguous {
			return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous table reference '%s'", table)
		}
		if binding != nil {
			resolvedBinding = binding
			colPos = binding.FindColumn(col)
			if colPos == AmbiguousName {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "ambiguous column reference '%v'", name)
			}
			if colPos == NotFound {
				return nil, moerr.NewBadFieldError(b.GetContext(), astExpr.ColNameOrigin(), "field list")
			}
		}
	}

	if resolvedBinding == nil || colPos == NotFound {
		parent := b.ctx.parent
		for parent != nil && parent.binder == nil {
			parent = parent.parent
		}
		if parent != nil {
			return parent.binder.BindDefaultFunc(astExpr, depth+1)
		}
		return nil, moerr.NewBadFieldError(b.GetContext(), qualifiedInsertColumnName(astExpr), "field list")
	}

	if int(colPos) < len(resolvedBinding.colIsHidden) && resolvedBinding.colIsHidden[colPos] {
		return nil, moerr.NewBadFieldError(b.GetContext(), qualifiedInsertColumnName(astExpr), "field list")
	}

	displayCol := astExpr.ColNameOrigin()
	if int(colPos) < len(resolvedBinding.originCols) && resolvedBinding.originCols[colPos] != "" {
		displayCol = resolvedBinding.originCols[colPos]
	}

	var proc *process.Process
	if b.builder != nil && b.builder.compCtx != nil {
		proc = b.builder.compCtx.GetProcess()
	}

	if resolvedBinding.virtualTimestampTable != nil && int(colPos) < len(resolvedBinding.virtualTimestampTable.Cols) {
		return resolveColumnDefaultFuncExpr(
			b.GetContext(),
			resolvedBinding.virtualTimestampTable.Cols[colPos],
			displayCol,
			resolvedBinding.virtualTimestampTable.DbName,
			proc,
		)
	}

	if resolvedBinding.nodeId >= 0 && b.builder != nil && int(resolvedBinding.nodeId) < len(b.builder.qry.Nodes) {
		if int(colPos) >= len(resolvedBinding.outputColumnProvenance) {
			return nil, moerr.NewNoDefaultForField(b.GetContext(), displayCol)
		}
		prov := resolvedBinding.outputColumnProvenance[colPos]
		if prov.DefaultFuncField == defaultFuncMissingDefault {
			return nil, moerr.NewNoDefaultForField(b.GetContext(), displayCol)
		}

		node := b.builder.qry.Nodes[resolvedBinding.nodeId]
		if node.TableDef != nil {
			if int(colPos) >= len(node.TableDef.Cols) {
				return nil, moerr.NewNoDefaultForField(b.GetContext(), displayCol)
			}
			colDef := node.TableDef.Cols[colPos]
			if colDef != nil && colDef.Hidden {
				return nil, moerr.NewBadFieldError(b.GetContext(), qualifiedInsertColumnName(astExpr), "field list")
			}
			return resolveColumnDefaultFuncExpr(
				b.GetContext(),
				colDef,
				displayCol,
				node.TableDef.DbName,
				proc,
			)
		}

		hasSource := prov.State == ProvenanceSingleSource && prov.Source != nil
		// An ordinary projected column retains its declared default (including
		// NOT NULL without a default). Computed fields and generated values
		// only acquire a default when a query block materializes them.
		if !hasSource || (prov.DefaultFuncField != defaultFuncNoField && (prov.Source.Metadata.IsGenerated ||
			isDefaultFuncExpressionDefault(prov.Source.Metadata.Default, prov.Source.Metadata.Typ))) {
			switch prov.DefaultFuncField {
			case defaultFuncNullableField:
				return typedNullExpr(*resolvedBinding.types[colPos]), nil
			case defaultFuncStrictStringField:
				if function.StrictSqlModeForAssignment(proc) {
					return typedNullExpr(*resolvedBinding.types[colPos]), nil
				}
				fallthrough
			case defaultFuncNotNullField:
				if expr, ok := implicitGeneratedColFillExpr(b.GetContext(), *resolvedBinding.types[colPos]); ok {
					return expr, nil
				}
			}
			return nil, moerr.NewNoDefaultForField(b.GetContext(), displayCol)
		}
		meta := prov.Source.Metadata
		if prov.DefaultFuncField == defaultFuncNoField && meta.Name != "" {
			displayCol = meta.Name
		}
		srcCol := &plan.ColDef{Name: displayCol, Typ: meta.Typ, Default: meta.Default}
		if meta.SourceNotNullable {
			srcCol.Typ.NotNullable = true
		}
		if meta.IsGenerated {
			srcCol.GeneratedCol = &plan.GeneratedCol{}
		}
		return resolveColumnDefaultFuncExpr(
			b.GetContext(), srcCol, displayCol, meta.OwnerDb, proc,
		)
	}

	return nil, moerr.NewNoDefaultForField(b.GetContext(), displayCol)
}

func resolveColumnDefaultFuncExpr(
	ctx context.Context,
	col *plan.ColDef,
	displayColName string,
	ownerDb string,
	proc *process.Process,
) (*plan.Expr, error) {
	if col == nil || col.GeneratedCol != nil {
		return nil, moerr.NewNoDefaultForField(ctx, displayColName)
	}
	if isDefaultFuncExpressionDefault(col.Default, col.Typ) {
		return nil, moerr.NewDefaultAsValGenerated(ctx)
	}
	if isTemporalNowDefault(col.Default, col.Typ) {
		if !col.Typ.NotNullable && col.Default.NullAbility {
			return typedNullExpr(col.Typ), nil
		}
		return temporalZeroDefaultExpr(ctx, col.Typ)
	}
	if col.Default == nil || col.Default.Expr == nil {
		if col.Typ.AutoIncr {
			return autoIncrImplicitDefaultExpr(ctx, col.Typ)
		}
		if col.Typ.NotNullable || (col.Default != nil && !col.Default.NullAbility) {
			return nil, moerr.NewNoDefaultForField(ctx, displayColName)
		}
		return typedNullExpr(col.Typ), nil
	}
	defExpr, err := getDefaultExprForAssignment(ctx, col, ownerDb, proc, false)
	if err != nil {
		return nil, err
	}
	if isEnumOrSetPlanType(&col.Typ) && defExpr != nil {
		if defExpr.GetLit() == nil {
			if folded, ok, foldErr := foldConstEnumOrSetDefaultExpr(ctx, col.Typ, defExpr, proc); foldErr != nil {
				return nil, foldErr
			} else if ok {
				return folded, nil
			}
		} else if defExpr.Typ.Enumvalues == "" {
			typ := col.Typ
			typ.NotNullable = !defExpr.GetLit().Isnull
			defExpr.Typ = typ
		}
	}
	return defExpr, nil
}

func typedNullExpr(typ plan.Type) *plan.Expr {
	typ.NotNullable = false
	return plan.NewLiteralExpr(typ, &Const{Isnull: true})
}

func temporalZeroDefaultExpr(ctx context.Context, typ plan.Type) (*plan.Expr, error) {
	var expr *plan.Expr
	// typeswitch:partial CURRENT_TIMESTAMP defaults only apply to datetime/timestamp/date/time
	switch types.T(typ.Id) {
	case types.T_datetime:
		expr = makePlan2DateTimeConstExprWithType(int64(types.ZeroDatetime))
	case types.T_timestamp:
		expr = makePlan2TimestampConstExprWithType(int64(types.ZeroTimestamp))
	case types.T_date:
		expr = makePlan2DateConstExprWithType(int32(types.ZeroDate))
	case types.T_time:
		expr = makePlan2TimeConstExprWithType(0)
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unsupported temporal default column type %v", types.T(typ.Id))
	}
	expr.Typ = typ
	return expr, nil
}

func autoIncrImplicitDefaultExpr(ctx context.Context, typ plan.Type) (*plan.Expr, error) {
	var expr *plan.Expr
	// typeswitch:partial AUTO_INCREMENT only supports standard float32/float64
	switch types.T(typ.Id) {
	case types.T_int8:
		expr = makePlan2Int8ConstExprWithType(0)
	case types.T_int16:
		expr = makePlan2Int16ConstExprWithType(0)
	case types.T_int32:
		expr = makePlan2Int32ConstExprWithType(0)
	case types.T_int64:
		expr = makePlan2Int64ConstExprWithType(0)
	case types.T_uint8:
		expr = makePlan2Uint8ConstExprWithType(0)
	case types.T_uint16:
		expr = makePlan2Uint16ConstExprWithType(0)
	case types.T_uint32:
		expr = makePlan2Uint32ConstExprWithType(0)
	case types.T_uint64:
		expr = makePlan2Uint64ConstExprWithType(0)
	case types.T_float32:
		expr = makePlan2Float32ConstExprWithType(0)
	case types.T_float64:
		expr = makePlan2Float64ConstExprWithType(0)
	default:
		return nil, moerr.NewInvalidInputf(ctx, "unsupported auto_increment column type %v", types.T(typ.Id))
	}
	typ.AutoIncr = false
	expr.Typ = typ
	return expr, nil
}

func unwrapDefaultWrapperExpr(expr *plan.Expr) *plan.Expr {
	inner := expr
	for inner != nil {
		fn := inner.GetF()
		if fn == nil || fn.Func == nil {
			return inner
		}
		switch strings.ToLower(fn.Func.ObjName) {
		case "cast", "cast_strict", "cast_assign", "cast_ignore",
			"unary_plus", "unary_minus",
			"unsigned_decimal_admission", "unsigned_decimal_admission_strict", "unsigned_decimal_admission_ignore":
			if len(fn.Args) > 0 {
				inner = fn.Args[0]
				continue
			}
		case "cast_value_to_index", "cast_index_value_to_index",
			"cast_set_value_to_index", "cast_set_index_value_to_index":
			if len(fn.Args) >= 2 {
				inner = fn.Args[1]
				continue
			}
		}
		return inner
	}
	return nil
}

func isTemporalNowDefault(def *plan.Default, typ plan.Type) bool {
	if def == nil || def.Expr == nil || isGeneratedExpressionDefault(def) || len(collectRefColPos(def.Expr)) > 0 {
		return false
	}
	// typeswitch:partial CURRENT_TIMESTAMP defaults only apply to datetime/timestamp/date/time
	switch types.T(typ.Id) {
	case types.T_datetime, types.T_timestamp, types.T_date, types.T_time:
	default:
		return false
	}
	inner := unwrapDefaultWrapperExpr(def.Expr)
	if inner == nil {
		return false
	}
	fn := inner.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	switch strings.ToLower(fn.Func.ObjName) {
	case "now", "current_timestamp", "localtime", "localtimestamp":
		return true
	default:
		return false
	}
}

func isDefaultFuncExpressionDefault(def *plan.Default, typ plan.Type) bool {
	if def == nil {
		return false
	}
	if isGeneratedExpressionDefault(def) || len(collectRefColPos(def.Expr)) > 0 {
		return true
	}
	if def.Expr == nil {
		return false
	}
	if isTemporalNowDefault(def, typ) {
		return false
	}
	inner := unwrapDefaultWrapperExpr(def.Expr)
	if inner == nil {
		return true
	}
	_, isLit := inner.Expr.(*plan.Expr_Lit)
	return !isLit
}

func resolveTableDefColumnDefaultFuncExpr(
	ctx context.Context,
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *plan.TableDef,
	astExpr *tree.UnresolvedName,
) (*plan.Expr, error) {
	if tableDef == nil {
		return nil, moerr.NewBadFieldError(ctx, qualifiedInsertColumnName(astExpr), "field list")
	}
	lowerCaseTableNames := int64(1)
	if bindCtx != nil {
		lowerCaseTableNames = bindCtx.lower
	} else if builder != nil && builder.compCtx != nil {
		lowerCaseTableNames = builder.compCtx.GetLowerCaseTableNames()
	}
	if err := validateInsertColumnQualifiers(ctx, []*tree.UnresolvedName{astExpr},
		tableDef.DbName, tableDef.Name, lowerCaseTableNames); err != nil {
		return nil, err
	}
	colName := astExpr.ColName()
	var colDef *plan.ColDef
	if tableDef.Name2ColIndex != nil {
		if idx, ok := tableDef.Name2ColIndex[colName]; ok && int(idx) < len(tableDef.Cols) {
			colDef = tableDef.Cols[idx]
		}
	} else {
		for _, c := range tableDef.Cols {
			if c != nil && strings.EqualFold(c.Name, colName) {
				colDef = c
				break
			}
		}
	}
	if colDef == nil || colDef.Hidden {
		return nil, moerr.NewBadFieldError(ctx, qualifiedInsertColumnName(astExpr), "field list")
	}
	var proc *process.Process
	if builder != nil && builder.compCtx != nil {
		proc = builder.compCtx.GetProcess()
	}
	return resolveColumnDefaultFuncExpr(
		ctx,
		colDef,
		astExpr.ColNameOrigin(),
		tableDef.DbName,
		proc,
	)
}
