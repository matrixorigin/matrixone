// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func (b *baseBinder) bindQueryPublicationArithmetic(name string, args []*Expr) (*Expr, error) {
	if len(args) == 1 && (name == "unary_plus" || name == "unary_minus") {
		oid := types.T(args[0].Typ.Id)
		if oid.IsInteger() || oid.IsDecimal() || oid.IsFloat() {
			return nil, nil
		}
		return nil, moerr.NewNotSupported(b.GetContext(), "mixed unary arithmetic in a query publication")
	}
	if len(args) != 2 {
		return nil, nil
	}
	binding := b.builder.queryPublication
	ctx := b.GetContext()
	left, right := types.T(args[0].Typ.Id), types.T(args[1].Typ.Id)
	if (name == "/" || name == "%" || name == "div") && (isNullExpr(args[0]) || isNullExpr(args[1])) {
		return bindQueryPublicationGuardedDivisor(ctx, name, args)
	}
	switch name {
	case "/":
		if (left.IsDecimal() || right.IsDecimal()) && !left.IsFloat() && !right.IsFloat() {
			// Keep the original overload for definitions already in the catalog.
			if binding.newDefinition {
				return nil, moerr.NewNotSupported(ctx, "DECIMAL division (/) in a query publication")
			}
			return bindQueryPublicationDivide(ctx, args, binding.divPrecision)
		}
		return bindQueryPublicationGuardedDivisor(ctx, name, args)
	case "div":
		if left.IsInteger() && right.IsInteger() {
			if binding.newDefinition && !queryPublicationIntegralDivideIsCompatible(args[0], args[1]) {
				return nil, moerr.NewNotSupported(ctx, "integer DIV with incompatible operand types in a query publication")
			}
			return bindQueryPublicationIntegralDivide(ctx, args)
		}
		if (left.IsDecimal() || right.IsDecimal()) && !left.IsFloat() && !right.IsFloat() {
			return bindQueryPublicationExactIntegerDivide(ctx, args)
		}
		if left == types.T_bit || right == types.T_bit {
			return nil, moerr.NewNotSupported(ctx, "BIT integer division in a query publication")
		}
		return bindQueryPublicationGuardedDivisor(ctx, name, args)
	case "%":
		if (left.IsDecimal() || right.IsDecimal()) && !left.IsFloat() && !right.IsFloat() {
			return bindQueryPublicationExactModulo(ctx, args)
		}
		return bindQueryPublicationGuardedDivisor(ctx, name, args)
	case "+", "-", "*":
		if (left.IsDecimal() || right.IsDecimal()) && !left.IsFloat() && !right.IsFloat() {
			return bindQueryPublicationDecimalArithmetic(ctx, name, args)
		}
		if !left.IsInteger() || !right.IsInteger() {
			return nil, nil
		}
		unsigned := left.IsUnsignedInt() || right.IsUnsignedInt()
		signedSubtraction := name == "-" && unsigned && mysql.HasSQLMode(binding.sqlMode, "NO_UNSIGNED_SUBTRACTION")
		if name == "-" {
			if !signedSubtraction && (left == right || left != types.T_uint64 && right != types.T_uint64) {
				return nil, nil
			}
		} else if left == right && (left == types.T_int64 || left == types.T_uint64) {
			// These operands already have the full physical domain. Main
			// keeps the left operand's computed display width and scale.
			return nil, nil
		}
		out := types.T_int64
		if unsigned && !signedSubtraction {
			out = types.T_uint64
		}
		if (left.IsSignedInt() && right.IsSignedInt()) || (out == types.T_uint64 && left.IsUnsignedInt() && right.IsUnsignedInt()) {
			widened := MakePlan2TypeValue(&types.Type{Oid: out, Width: 64, Scale: -1})
			return bindQueryPublicationInteger(ctx, name, args, widened, widened)
		}
		// Mixed operands cannot first be coerced to a signed/unsigned BIGINT:
		// which domain the result uses does not constrain each input's value.
		precision := int32(21)
		if name == "*" {
			precision = 40
		}
		decimal := types.T_decimal128
		if precision > 38 {
			decimal = types.T_decimal256
		}
		work := Type{Id: int32(decimal), Width: precision}
		result := Type{Id: int32(out), Width: 64, Scale: -1}
		return bindQueryPublicationInteger(ctx, name, args, work, result)
	}
	return nil, nil
}

func queryPublicationIntegralDivideIsCompatible(dividend, divisor *Expr) bool {
	left, right := types.T(dividend.Typ.Id), types.T(divisor.Typ.Id)
	if left.IsUnsignedInt() && right.IsSignedInt() {
		// Ordinary DIV can return a negative quotient that the private overload rejects.
		literal := divisor.GetLit()
		if literal == nil {
			return false
		}
		value, ok := literalSignedValue(literal)
		if !ok || value < 0 {
			return false
		}
	}
	if (left == types.T_int64 || left == types.T_uint64) && right != types.T_int64 && right != types.T_uint64 {
		// A narrow divisor can select DOUBLE or change the MinInt64 boundary.
		// Signed literals in the int32 range stay exact through either route.
		if literal := dividend.GetLit(); left == types.T_int64 && literal != nil {
			value, ok := literalSignedValue(literal)
			return ok && value >= math.MinInt32 && value <= math.MaxInt32
		}
		return false
	}
	return true
}

// The publisher expression is a SELECT even when the consumer is an INSERT
// SELECT. A zero divisor must remain NULL in either context.
func bindQueryPublicationGuardedDivisor(ctx context.Context, name string, args []*Expr) (*Expr, error) {
	expression, err := BindFuncExprImplByPlanExpr(ctx, name, args)
	if err != nil {
		return nil, err
	}
	folded := expression.GetF()
	if folded == nil {
		// The ordinary binder folds an explicit NULL operand in / and %.
		return expression, nil
	}
	bound := folded.Args
	target := bound[1].Typ
	oid := types.T(target.Id)
	if !oid.IsInteger() && !oid.IsFloat() && !oid.IsDecimal() && oid != types.T_bool && oid != types.T_bit && oid != types.T_year {
		return nil, moerr.NewNotSupported(ctx, "query publication divisor type")
	}
	target.NotNullable = false
	f := getFunctionObjRef(function.EncodeOverloadID(function.NULLIF, 0), "nullif")
	bound[1] = &Expr{Typ: target, Expr: &pb.Expr_F{F: &pb.Function{Func: f, Args: []*Expr{bound[1]}}}}
	expression.Typ.NotNullable = false
	return expression, nil
}

func bindQueryPublicationIntegralDivide(ctx context.Context, args []*Expr) (*Expr, error) {
	converted := make([]*Expr, len(args))
	for i, arg := range args {
		oid := types.T_int64
		if types.T(arg.Typ.Id).IsUnsignedInt() {
			oid = types.T_uint64
		}
		if arg.Typ.Id == int32(oid) {
			converted[i] = arg
			continue
		}
		var err error
		converted[i], err = appendCastBeforeExpr(ctx, arg, Type{Id: int32(oid)})
		if err != nil {
			return nil, err
		}
	}
	f := getFunctionObjRef(function.EncodeOverloadID(function.INTEGER_DIV, function.QueryPublicationIntegerDivideOverload), "div")
	return &Expr{Typ: Type{Id: int32(types.T_int64)},
		Expr: &pb.Expr_F{F: &pb.Function{Func: f, Args: converted}}}, nil
}

func bindQueryPublicationExactIntegerDivide(ctx context.Context, args []*Expr) (*Expr, error) {
	var operandWidths, operandScales [2]int32
	out := types.T_int64
	for i, arg := range args {
		oid := types.T(arg.Typ.Id)
		if !oid.IsDecimal() && !oid.IsInteger() && oid != types.T_bool {
			return nil, moerr.NewNotSupported(ctx, "mixed decimal integer division in a query publication")
		}
		operandWidths[i], operandScales[i] = queryPublicationExactDigits(arg.Typ)
		if oid.IsUnsignedInt() {
			out = types.T_uint64
		}
	}
	width := min(max(operandWidths[0]-operandScales[0]+operandScales[1], int32(1)), int32(19))
	if out == types.T_int64 {
		width++
	}
	converted := make([]*Expr, len(args))
	for i, arg := range args {
		var err error
		converted[i], err = appendCastBeforeExpr(ctx, arg, Type{
			Id: int32(types.T_decimal256), Width: operandWidths[i], Scale: operandScales[i],
		})
		if err != nil {
			return nil, err
		}
	}
	f := getFunctionObjRef(function.EncodeOverloadID(function.INTEGER_DIV, function.QueryPublicationIntegerDivideOverload), "div")
	return &Expr{Typ: Type{Id: int32(out), Width: width},
		Expr: &pb.Expr_F{F: &pb.Function{Func: f, Args: converted}}}, nil
}

func bindQueryPublicationExactModulo(ctx context.Context, args []*Expr) (*Expr, error) {
	var width, scale int32
	for _, arg := range args {
		oid := types.T(arg.Typ.Id)
		digits, fractional := queryPublicationExactDigits(arg.Typ)
		if !oid.IsDecimal() && !oid.IsInteger() && oid != types.T_bool {
			return nil, moerr.NewNotSupported(ctx, "mixed decimal modulo in a query publication")
		}
		if arg.Typ.Width == 24 && (oid == types.T_int32 || oid == types.T_uint32) {
			digits = 7
			if oid == types.T_uint32 {
				digits = 8
			}
		}
		width, scale = max(width, digits), max(scale, fractional)
	}
	expression, err := bindQueryPublicationGuardedDivisor(ctx, "%", args)
	if err != nil {
		return nil, err
	}
	if types.T(expression.Typ.Id).IsDecimal() {
		expression.Typ.Width, expression.Typ.Scale = width, scale
	}
	return expression, nil
}

func bindQueryPublicationDecimalArithmetic(ctx context.Context, name string, args []*Expr) (*Expr, error) {
	left, right := types.T(args[0].Typ.Id), types.T(args[1].Typ.Id)
	carrier := types.T_decimal128
	if left == types.T_decimal256 || right == types.T_decimal256 {
		carrier = types.T_decimal256
	} else if left == types.T_decimal64 && right == types.T_decimal64 && name != "*" {
		// Main keeps the released Decimal64 addition and subtraction envelope.
		return BindFuncExprImplByPlanExpr(ctx, name, args)
	}
	var declared, widths, scales [2]int32
	for i, arg := range args {
		oid := types.T(arg.Typ.Id)
		declared[i], scales[i] = queryPublicationExactDigits(arg.Typ)
		if declared[i] == 0 {
			return nil, moerr.NewNotSupported(ctx, "mixed decimal arithmetic in a query publication")
		}
		widths[i] = declared[i]
		if oid == types.T_decimal64 && widths[i] == 18 {
			widths[i] = 19
		} else if name == "*" && oid == types.T_decimal128 && widths[i] == 38 {
			widths[i] = 39
		}
	}
	scale := max(scales[0], scales[1])
	width := max(widths[0]-scales[0], widths[1]-scales[1]) + scale + 1
	if name == "*" {
		width = widths[0] + widths[1]
		if carrier == types.T_decimal128 && declared[0]+declared[1] <= 38 && width > 38 {
			// Main retains the released checked Decimal128 multiply envelope.
			return BindFuncExprImplByPlanExpr(ctx, name, args)
		}
	}
	if width > 38 {
		carrier = types.T_decimal256
	}
	converted := make([]*Expr, len(args))
	for i, arg := range args {
		var err error
		converted[i], err = appendCastBeforeExpr(ctx, arg, Type{Id: int32(carrier), Width: declared[i], Scale: scales[i]})
		if err != nil {
			return nil, err
		}
	}
	expression, err := BindFuncExprImplByPlanExpr(ctx, name, converted)
	if err != nil {
		return nil, err
	}
	expression.Typ.Width = min(width, int32(65))
	return expression, nil
}

func bindQueryPublicationInteger(ctx context.Context, name string, args []*Expr, target, output Type) (*Expr, error) {
	converted := make([]*Expr, len(args))
	for i, arg := range args {
		var err error
		converted[i], err = appendCastBeforeExpr(ctx, arg, target)
		if err != nil {
			return nil, err
		}
	}
	expression, err := BindFuncExprImplByPlanExpr(ctx, name, converted)
	if err != nil {
		return nil, err
	}
	if expression.Typ.Id == output.Id {
		return expression, nil
	}
	return appendCastBeforeExpr(ctx, expression, output)
}

func bindQueryPublicationDivide(ctx context.Context, args []*Expr, increment int32) (*Expr, error) {
	leftWidth, leftScale := queryPublicationExactDigits(args[0].Typ)
	rightWidth, rightScale := queryPublicationExactDigits(args[1].Typ)
	if leftWidth == 0 || rightWidth == 0 {
		return nil, moerr.NewNotSupported(ctx, "mixed decimal division in a query publication")
	}
	scale := min(leftScale+increment, int32(30))
	width := max(scale, min(leftWidth+rightScale+increment, int32(65)))
	physical := types.T_decimal128
	if width > 38 || leftWidth > 38 || rightWidth > 38 {
		physical = types.T_decimal256
	}
	converted := make([]*Expr, 2)
	for i, arg := range args {
		digits, argScale := queryPublicationExactDigits(arg.Typ)
		target := Type{Id: int32(physical), Width: digits, Scale: argScale}
		var err error
		converted[i], err = appendCastBeforeExpr(ctx, arg, target)
		if err != nil {
			return nil, err
		}
	}
	f := getFunctionObjRef(function.EncodeOverloadID(function.DIV, function.QueryPublicationDivideOverload), "/")
	return &Expr{Typ: Type{Id: int32(physical), Width: width, Scale: scale},
		Expr: &pb.Expr_F{F: &pb.Function{Func: f, Args: converted}}}, nil
}

func queryPublicationExactDigits(t Type) (int32, int32) {
	oid := types.T(t.Id)
	if oid.IsDecimal() {
		width := t.Width
		if width <= 0 {
			width = oid.ToType().Width
		}
		return width, max(t.Scale, int32(0))
	}
	switch oid {
	case types.T_int8, types.T_uint8:
		return 3, 0
	case types.T_int16, types.T_uint16:
		return 5, 0
	case types.T_int32, types.T_uint32:
		return 10, 0
	case types.T_int64:
		return 19, 0
	case types.T_uint64, types.T_bit:
		return 20, 0
	case types.T_bool:
		return 1, 0
	default:
		return 0, 0
	}
}
