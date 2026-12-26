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
	"math/big"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func (b *baseBinder) bindQueryPublicationArithmetic(name string, args []*Expr) (*Expr, queryPublicationIntegerDomain, error) {
	binding := b.builder.queryPublication
	ctx := function.WithNoUnsignedSubtraction(b.GetContext(), mysql.HasSQLMode(binding.sqlMode, mysql.SQLModeNoUnsignedSubtraction))
	var domain queryPublicationIntegerDomain
	if binding.newDefinition {
		var err error
		domain, err = binding.checkIntegerArithmetic(ctx, name, args)
		if err != nil {
			return nil, domain, err
		}
	}
	// Binding a guarded divisor can replace its arguments with casts.
	var originalArgs [2]*Expr
	copy(originalArgs[:], args)
	expr, err := b.bindFrozenQueryPublicationArithmetic(name, args)
	if err != nil || !binding.newDefinition || domain.ordinary.Oid != types.T_any || len(args) != 2 ||
		expr == nil || !types.T(expr.Typ.Id).IsDecimal() || isNullExpr(expr) {
		return expr, domain, err
	}
	switch name {
	case "+", "-", "*", "%":
	default:
		return expr, domain, nil
	}

	// Integer-derived expressions that passed the range checks above can
	// keep their frozen types. Use their ordinary types when resolving a
	// parent with a DECIMAL operand outside that proven integer domain.
	operands := []types.Type{binding.integerDomain(originalArgs[0]).ordinary, binding.integerDomain(originalArgs[1]).ordinary}
	ordinary, err := function.GetFunctionByName(ctx, name, operands)
	if err != nil {
		return nil, domain, err
	}
	out := ordinary.GetReturnType()
	// Keep the ordinary type of a remainder for any enclosing arithmetic.
	// The remainder itself keeps its existing binding.
	if name != "%" && (out.Oid != types.T(expr.Typ.Id) || out.Scale != expr.Typ.Scale) {
		return nil, domain, moerr.NewNotSupported(b.GetContext(), "DECIMAL "+name+" with incompatible result type in a query publication")
	}
	if name == "*" && queryPublicationBitMultiplyWidens(operands, ordinary, expr) {
		return nil, domain, moerr.NewNotSupported(b.GetContext(), "DECIMAL * with incompatible BIT operand in a query publication")
	}
	domain.ordinary = out
	return expr, domain, nil
}

func queryPublicationBitMultiplyWidens(operands []types.Type, ordinary function.FuncGetResult, frozen *Expr) bool {
	casts, ok := ordinary.ShouldDoImplicitTypeCast()
	if !ok {
		return false
	}
	for i, operand := range operands {
		if operand.Oid != types.T_bit || types.T(frozen.GetF().Args[i].Typ.Id) == types.T_decimal64 {
			continue
		}
		// A Decimal64 cast treats BIT's high bit as a sign bit. Preserve the
		// registration guard for frozen narrow products when ordinary
		// multiplication now widens the BIT cast to Decimal128.
		if casts[i].Oid == types.T_decimal64 ||
			(operands[1-i].Oid == types.T_decimal64 && frozen.Typ.Width < ordinary.GetReturnType().Width) {
			return true
		}
	}
	return false
}

func (b *baseBinder) bindFrozenQueryPublicationArithmetic(name string, args []*Expr) (*Expr, error) {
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
			if binding.newDefinition && (left.IsUnsignedInt() || right.IsUnsignedInt()) {
				return nil, moerr.NewNotSupported(ctx, "DECIMAL DIV with an unsigned integer in a query publication")
			}
			if binding.newDefinition && !binding.decimalIntegerDivideIsCompatible(args) {
				return nil, moerr.NewNotSupported(ctx, "integer DIV with incompatible operand types in a query publication")
			}
			if binding.newDefinition && !binding.decimalIntegerDivideDomainIsCompatible(ctx, args) {
				return nil, moerr.NewNotSupported(ctx, "DECIMAL DIV with incompatible operand range in a query publication")
			}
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
		signedSubtraction := name == "-" && unsigned && mysql.HasSQLMode(binding.sqlMode, mysql.SQLModeNoUnsignedSubtraction)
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

// The ordinary type is separate from the frozen type. A parent must check
// 4.2's coercions even when publication binding has widened a child to UINT64.
type queryPublicationIntegerDomain struct {
	ordinary types.Type
	bounds   integerExpressionRange
	mixed    bool
}

func (b *queryPublicationBinding) integerDomain(expr *Expr) queryPublicationIntegerDomain {
	if domain, ok := b.integerArithmetic[expr]; ok {
		return domain
	}
	ordinary := makeTypeByPlan2Expr(expr)
	bounds, ok := integerExpressionBounds(expr)
	if !ok {
		bounds, _ = integerTypeRange(ordinary.Oid)
	}
	return queryPublicationIntegerDomain{ordinary: ordinary, bounds: bounds}
}

func (b *queryPublicationBinding) checkIntegerArithmetic(ctx context.Context, name string, args []*Expr) (queryPublicationIntegerDomain, error) {
	switch name {
	case "unary_plus":
		if len(args) == 1 {
			return b.integerArithmetic[args[0]], nil
		}
		return queryPublicationIntegerDomain{}, nil
	case "unary_minus":
		if len(args) == 1 {
			return b.checkIntegerNegation(ctx, args[0])
		}
		return queryPublicationIntegerDomain{}, nil
	case "+", "-", "*", "%":
	default:
		return queryPublicationIntegerDomain{}, nil
	}
	if len(args) != 2 || isNullExpr(args[0]) || isNullExpr(args[1]) {
		return queryPublicationIntegerDomain{}, nil
	}
	left, right := types.T(args[0].Typ.Id), types.T(args[1].Typ.Id)
	signedSubtraction := name == "-" && left.IsInteger() && right.IsInteger() &&
		(left.IsUnsignedInt() || right.IsUnsignedInt()) && mysql.HasSQLMode(b.sqlMode, mysql.SQLModeNoUnsignedSubtraction)

	leftDomain, rightDomain := b.integerDomain(args[0]), b.integerDomain(args[1])
	if !(left.IsInteger() || left.IsDecimal() && leftDomain.bounds.min != nil) ||
		!(right.IsInteger() || right.IsDecimal() && rightDomain.bounds.min != nil) {
		return queryPublicationIntegerDomain{}, nil
	}
	mixed := left.IsSignedInt() && right.IsUnsignedInt() || right.IsSignedInt() && left.IsUnsignedInt()
	check := leftDomain.mixed || rightDomain.mixed
	switch name {
	case "+", "*":
		check = check || mixed
	case "-":
		check = check || mixed && (left == types.T_uint64 || right == types.T_uint64)
	case "%":
		check = check || mixed && (left != leftDomain.ordinary.Oid || right != rightDomain.ordinary.Oid)
	}

	ordinary, err := function.GetFunctionByName(ctx, name, []types.Type{leftDomain.ordinary, rightDomain.ordinary})
	if err != nil {
		return queryPublicationIntegerDomain{}, err
	}
	out := ordinary.GetReturnType()
	if (name == "+" || name == "*") && !mixed && left.IsInteger() && right.IsInteger() &&
		out.Oid.IsInteger() && out.Oid != types.T_int64 && out.Oid != types.T_uint64 {
		// The frozen operation widens to BIGINT. Even in-range values can
		// select a different overload when used by an enclosing expression.
		return queryPublicationIntegerDomain{}, moerr.NewNotSupported(ctx, "narrow integer "+name+" in a query publication")
	}
	// Negating BIGINT UNSIGNED starts an exact, scale-zero decimal
	// expression. Its frozen arithmetic can use DECIMAL256 even when the
	// ordinary expression and all its intermediate results use DECIMAL128.
	trackDecimal := !check && out.Oid == types.T_decimal128 && (left.IsDecimal() || right.IsDecimal())
	if trackDecimal {
		// A child with the same integer type in both bindings may already
		// overflow, but each successful result still fits that type.
		if leftDomain.bounds.min == nil && left == leftDomain.ordinary.Oid {
			leftDomain.bounds, _ = integerTypeRange(left)
		}
		if rightDomain.bounds.min == nil && right == rightDomain.ordinary.Oid {
			rightDomain.bounds, _ = integerTypeRange(right)
		}
	}
	bounds := queryPublicationArithmeticBounds(name, leftDomain.bounds, rightDomain.bounds)
	// If the original operator could overflow, the result is not a safe
	// source of value bounds for an enclosing operation.
	if ordinaryRange, ok := integerTypeRange(out.Oid); ok &&
		(bounds.min == nil || !bounds.within(ordinaryRange)) {
		bounds = integerExpressionRange{}
	}
	if signedSubtraction {
		// The frozen subtraction uses signed BIGINT. Registration must compare it
		// to the ordinary overload selected under the same SQL mode.
		if out.Oid != types.T_int64 {
			return queryPublicationIntegerDomain{}, moerr.NewNotSupported(ctx, "integer subtraction with incompatible result type under NO_UNSIGNED_SUBTRACTION in a query publication")
		}
		// Both bindings reject overflow. Each successful result fits in
		// BIGINT even if the operands cannot prove a narrower range.
		if bounds.min == nil {
			bounds, _ = integerTypeRange(out.Oid)
		}
		return queryPublicationIntegerDomain{ordinary: out, bounds: bounds}, nil
	}
	if trackDecimal && name != "%" && (bounds.min == nil || !queryPublicationIntegerBoundsFitDecimal128(bounds)) {
		return queryPublicationIntegerDomain{}, moerr.NewNotSupported(ctx, "integer-derived decimal "+name+" in a query publication")
	}
	if check && (bounds.min == nil || !queryPublicationIntegerOperandsFit(ordinary, leftDomain.bounds, rightDomain.bounds) ||
		out.Oid == types.T_decimal128 && !queryPublicationIntegerBoundsFitDecimal128(bounds) ||
		!queryPublicationFrozenIntegerArithmeticFits(ctx, name, args, bounds, leftDomain.bounds, rightDomain.bounds)) {
		message := "mixed signed and unsigned integer " + name + " in a query publication"
		if name == "%" {
			message = "modulo with mixed signed and widened unsigned arithmetic in a query publication"
		}
		return queryPublicationIntegerDomain{}, moerr.NewNotSupported(ctx, message)
	}
	return queryPublicationIntegerDomain{ordinary: out, bounds: bounds, mixed: check}, nil
}

func (b *queryPublicationBinding) checkIntegerNegation(ctx context.Context, arg *Expr) (queryPublicationIntegerDomain, error) {
	domain := b.integerDomain(arg)
	if !domain.mixed && domain.ordinary.Oid.IsDecimal() && domain.bounds.min == nil {
		// Decimal negation preserves its input type, including the ordinary
		// type of a remainder with a widened operand.
		return b.integerArithmetic[arg], nil
	}
	if !domain.mixed && domain.ordinary.Oid != types.T_uint64 && !domain.ordinary.Oid.IsDecimal() {
		return queryPublicationIntegerDomain{}, nil
	}
	input := domain.ordinary
	if input.Oid == types.T_uint64 {
		if lit := arg.GetLit(); lit != nil && lit.GetU64Val() == 1<<63 {
			// The ordinary binder recognizes this literal as MinInt64.
			return queryPublicationIntegerDomain{}, nil
		}
		if domain.bounds.min == nil && !domain.mixed {
			domain.bounds, _ = integerTypeRange(input.Oid)
		}
		input = makeTypeByPlan2Type(Type{Id: int32(types.T_decimal128)})
	}
	ordinary, err := function.GetFunctionByName(ctx, "unary_minus", []types.Type{input})
	if err != nil {
		return queryPublicationIntegerDomain{}, err
	}
	domain.ordinary = ordinary.GetReturnType()
	if domain.bounds.min == nil {
		return queryPublicationIntegerDomain{}, moerr.NewNotSupported(ctx, "unary minus with widened integer arithmetic in a query publication")
	}
	domain.bounds = integerExpressionRange{new(big.Int).Neg(domain.bounds.max), new(big.Int).Neg(domain.bounds.min)}
	if ordinaryRange, ok := integerTypeRange(domain.ordinary.Oid); ok && !domain.bounds.within(ordinaryRange) {
		return queryPublicationIntegerDomain{}, moerr.NewNotSupported(ctx, "unary minus with widened integer arithmetic in a query publication")
	}
	return domain, nil
}

func (b *queryPublicationBinding) decimalIntegerDivideIsCompatible(args []*Expr) bool {
	left, right := b.integerDomain(args[0]), b.integerDomain(args[1])
	if !(left.mixed || right.mixed) || left.ordinary.Oid != types.T_int64 || !right.ordinary.Oid.IsInteger() ||
		right.ordinary.Oid == types.T_int64 || right.ordinary.Oid == types.T_uint64 {
		return true
	}
	// The ordinary overload may convert BIGINT to DOUBLE for a narrow
	// divisor even when publication binding has a DECIMAL dividend.
	return left.bounds.min != nil && left.bounds.min.IsInt64() && left.bounds.max.IsInt64() &&
		left.bounds.min.Int64() >= math.MinInt32 && left.bounds.max.Int64() <= math.MaxInt32
}

func (b *queryPublicationBinding) decimalIntegerDivideDomainIsCompatible(ctx context.Context, args []*Expr) bool {
	domains := [2]queryPublicationIntegerDomain{b.integerDomain(args[0]), b.integerDomain(args[1])}
	sources := []types.Type{domains[0].ordinary, domains[1].ordinary}
	if !sources[0].Oid.IsDecimal() && !sources[1].Oid.IsDecimal() {
		// Integer-derived operands are checked by decimalIntegerDivideIsCompatible.
		return true
	}
	ordinary, err := function.GetFunctionByName(ctx, "div", sources)
	if err != nil {
		return false
	}
	operands := sources
	if targets, cast := ordinary.ShouldDoImplicitTypeCast(); cast {
		operands = targets
	}
	for i, operand := range operands {
		_, frozenScale := exactDecimalDigits(args[i].Typ)
		if !operand.Oid.IsDecimal() || operand.Scale != frozenScale {
			return false
		}
		if sources[i].Oid.IsDecimal() && sources[i].Oid != operand.Oid && sources[i].Width > operand.Width {
			// The ordinary cast can enforce a narrower width than the frozen cast.
			return false
		}
	}
	scaleDifference := operands[1].Scale - operands[0].Scale
	shifts := [2]int32{max(scaleDifference, 0), max(-scaleDifference, 0)}
	var alignedBits [2]int
	var trailingDivisorZeros uint
	for i, arg := range args {
		coefficient, exact := queryPublicationDivCoefficientBound(arg, domains[i])
		if coefficient == nil {
			return false
		}
		var power big.Int
		power.Exp(big.NewInt(10), big.NewInt(int64(shifts[i])), nil)
		coefficient.Mul(coefficient, &power)
		alignedBits[i] = coefficient.BitLen()
		if i == 1 {
			trailingDivisorZeros = uint(shifts[i])
			if exact {
				trailingDivisorZeros = coefficient.TrailingZeroBits()
			}
		}
	}
	// Decimal256 aligns coefficients in signed arithmetic. Truncating
	// division doubles the dividend, and its multiword path can double a
	// trial divisor up to twice that value.
	maxDividendBits := 254
	if alignedBits[1] > 64 {
		maxDividendBits = 253
	}
	if alignedBits[0] > maxDividendBits || alignedBits[1] > 255 {
		return false
	}
	if alignedBits[0] <= 64 || alignedBits[1] <= 64 || max(shifts[0], shifts[1]) >= 39 {
		// A one-word dividend cannot reach the approximate quotient for a
		// multiword divisor. An alignment of 39 places always moves a
		// nonzero coefficient beyond Decimal128.
		return true
	}
	if shifts[1] > 0 && alignedBits[0] >= 128 {
		// Scaling only the divisor can leave the minimum Decimal128
		// dividend in the narrow kernel, where its magnitude is unrepresentable.
		return false
	}
	// Decimal256 can also take the Decimal128 path for batches of small
	// coefficients. Its quotient is exact if normalizing the multiword
	// divisor discards only zero bits.
	return uint(min(alignedBits[1], 127)-64) <= trailingDivisorZeros
}

// queryPublicationDivCoefficientBound returns an absolute upper bound and
// whether that magnitude is exact. A nil bound means the type is unsupported.
func queryPublicationDivCoefficientBound(arg *Expr, domain queryPublicationIntegerDomain) (*big.Int, bool) {
	var magnitude big.Int
	oid := domain.ordinary.Oid
	if oid == types.T_bool {
		return magnitude.SetInt64(1), false
	}
	if !oid.IsDecimal() && !oid.IsInteger() {
		return nil, false
	}
	if coefficient, ok := decimalLiteralCoefficient(arg); ok {
		magnitude.SetString(coefficient.Format(0), 10)
		magnitude.Abs(&magnitude)
		return &magnitude, true
	}
	bounds := domain.bounds
	if bounds.min == nil && oid.IsInteger() {
		// A child can lose a narrower range when its operands could
		// overflow. Its successful results still fit the ordinary type.
		bounds, _ = integerTypeRange(oid)
	}
	if domain.ordinary.Scale <= 0 && bounds.min != nil {
		var other big.Int
		magnitude.Abs(bounds.min)
		other.Abs(bounds.max)
		if other.Cmp(&magnitude) > 0 {
			magnitude.Set(&other)
		}
		return &magnitude, bounds.min.Cmp(bounds.max) == 0
	}
	// A cast or arithmetic operator can carry a larger coefficient than
	// its declared width. Use the physical type's range for dynamic values.
	if oid.IsDecimal() {
		magnitude.SetInt64(1)
		return magnitude.Lsh(&magnitude, uint(oid.TypeLen()*8-1)), false
	}
	return nil, false
}

func queryPublicationFrozenIntegerArithmeticFits(ctx context.Context, name string, args []*Expr, result, left, right integerExpressionRange) bool {
	leftType, rightType := makeTypeByPlan2Expr(args[0]), makeTypeByPlan2Expr(args[1])
	if leftType.Oid.IsInteger() && rightType.Oid.IsInteger() &&
		(name == "+" || name == "*" || name == "-" && leftType.Oid != rightType.Oid &&
			(leftType.Oid == types.T_uint64 || rightType.Oid == types.T_uint64)) {
		// The publication's integer rewrite uses BIGINT or BIGINT UNSIGNED.
		out := types.T_int64
		if leftType.Oid.IsUnsignedInt() || rightType.Oid.IsUnsignedInt() {
			out = types.T_uint64
		}
		domain, _ := integerTypeRange(out)
		return result.within(domain)
	}
	frozen, err := function.GetFunctionByName(ctx, name, []types.Type{leftType, rightType})
	if err != nil || !queryPublicationIntegerOperandsFit(frozen, left, right) {
		return false
	}
	if domain, ok := integerTypeRange(frozen.GetReturnType().Oid); ok {
		return result.within(domain)
	}
	if frozen.GetReturnType().Oid == types.T_decimal128 {
		return queryPublicationIntegerBoundsFitDecimal128(result)
	}
	return frozen.GetReturnType().Oid.IsDecimal()
}

func queryPublicationIntegerBoundsFitDecimal128(bounds integerExpressionRange) bool {
	// Use the 127-bit magnitude limit of scale-zero DECIMAL128 multiplication
	// for tracked results, which may be negated or multiplied again.
	return bounds.min.BitLen() <= 127 && bounds.max.BitLen() <= 127
}

func queryPublicationIntegerOperandsFit(ordinary function.FuncGetResult, left, right integerExpressionRange) bool {
	targets, cast := ordinary.ShouldDoImplicitTypeCast()
	if !cast {
		return true
	}
	for i, bounds := range [...]integerExpressionRange{left, right} {
		if domain, ok := integerTypeRange(targets[i].Oid); ok && !bounds.within(domain) {
			return false
		}
	}
	return true
}

func queryPublicationArithmeticBounds(name string, left, right integerExpressionRange) integerExpressionRange {
	if left.min == nil || right.min == nil {
		return integerExpressionRange{}
	}
	switch name {
	case "+":
		return integerExpressionRange{new(big.Int).Add(left.min, right.min), new(big.Int).Add(left.max, right.max)}
	case "-":
		return integerExpressionRange{new(big.Int).Sub(left.min, right.max), new(big.Int).Sub(left.max, right.min)}
	case "*":
		products := [...]*big.Int{
			new(big.Int).Mul(left.min, right.min), new(big.Int).Mul(left.min, right.max),
			new(big.Int).Mul(left.max, right.min), new(big.Int).Mul(left.max, right.max),
		}
		bounds := integerExpressionRange{products[0], products[0]}
		for _, product := range products[1:] {
			if product.Cmp(bounds.min) < 0 {
				bounds.min = product
			}
			if product.Cmp(bounds.max) > 0 {
				bounds.max = product
			}
		}
		return bounds
	case "%":
		// A remainder has the dividend's sign and is smaller in magnitude
		// than the divisor. A zero divisor contributes only NULL.
		magnitude := new(big.Int).Abs(right.min)
		if other := new(big.Int).Abs(right.max); other.Cmp(magnitude) > 0 {
			magnitude = other
		}
		if magnitude.Sign() > 0 {
			magnitude.Sub(magnitude, big.NewInt(1))
		}
		minimum, maximum := new(big.Int), new(big.Int)
		if left.min.Sign() < 0 {
			minimum.Neg(magnitude)
			if minimum.Cmp(left.min) < 0 {
				minimum.Set(left.min)
			}
		}
		if left.max.Sign() > 0 {
			maximum.Set(magnitude)
			if maximum.Cmp(left.max) > 0 {
				maximum.Set(left.max)
			}
		}
		return integerExpressionRange{minimum, maximum}
	}
	return integerExpressionRange{}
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
		operandWidths[i], operandScales[i] = exactDecimalDigits(arg.Typ)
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
		digits, fractional := exactDecimalDigits(arg.Typ)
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
		declared[i], scales[i] = exactDecimalDigits(arg.Typ)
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
	leftWidth, leftScale := exactDecimalDigits(args[0].Typ)
	rightWidth, rightScale := exactDecimalDigits(args[1].Typ)
	if leftWidth == 0 || rightWidth == 0 {
		return nil, moerr.NewNotSupported(ctx, "mixed decimal division in a query publication")
	}
	scale := min(leftScale+increment, int32(30))
	width := max(scale, min(leftWidth+rightScale+increment, int32(65)))
	physical := types.T_decimal128
	if width > 38 || leftWidth > 38 || rightWidth > 38 {
		physical = types.T_decimal256
	}
	return bindScaledDivide(ctx, args, Type{Id: int32(physical), Width: width, Scale: scale}, function.QueryPublicationDivideOverload)
}

// Both precision-bound overloads use the same argument conversions and carry
// the result scale in the plan. Their rounding and SQL mode contracts differ.
func bindScaledDivide(ctx context.Context, args []*Expr, output Type, overload int32) (*Expr, error) {
	converted := make([]*Expr, 2)
	for i, arg := range args {
		digits, argScale := exactDecimalDigits(arg.Typ)
		target := Type{Id: output.Id, Width: digits, Scale: argScale}
		var err error
		converted[i], err = appendCastBeforeExpr(ctx, arg, target)
		if err != nil {
			return nil, err
		}
	}
	f := getFunctionObjRef(function.EncodeOverloadID(function.DIV, overload), "/")
	return &Expr{Typ: output,
		Expr: &pb.Expr_F{F: &pb.Function{Func: f, Args: converted}}}, nil
}

func exactDecimalDigits(t Type) (int32, int32) {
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
