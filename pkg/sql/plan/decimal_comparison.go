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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func foldDecimalText(proc *process.Process, expr *Expr) *Expr {
	if proc == nil || !function.IsConstant(expr, false) {
		return nil
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(expr), proc, false, true)
	if err != nil || folded.GetLit() == nil || !types.T(folded.Typ.Id).IsMySQLString() {
		return nil
	}
	return folded
}

// A comparison needs the significant digits of the value, not its storage
// precision. Zero fits every DECIMAL even when all digits are fractional.
// This is a capacity requirement, never the type of a stored DECIMAL.
func decimalTextDomain(value string) (Type, string, bool) {
	typ, _, canonical, ok := parseDecimalLiteral(value, decimalForComparison)
	if !ok {
		return Type{}, "", false
	}
	return makePlan2Type(&typ), canonical, true
}

// Leave prefixes and non-SQL whitespace to the runtime conversion and its
// diagnostics. Retain explicit casts and other value-changing expressions.
func exactDecimalText(source *Expr, value string) (*Expr, Type) {
	trimmed := strings.Trim(value, " \t\n\v\f\r")
	if strings.TrimSpace(value) != trimmed {
		return nil, Type{}
	}
	domain, canonical, ok := decimalTextDomain(trimmed)
	if !ok {
		return nil, Type{}
	}
	if source.GetLit() != nil && canonical != value {
		source = makePlan2StringConstExprWithType(canonical)
	}
	return source, domain
}

func exactDecimalTextOperand(ctx context.Context, proc *process.Process, expr *Expr) (*Expr, Type) {
	if !constantDecimalText(expr) {
		return nil, Type{}
	}
	text := expr
	if expr.GetLit() == nil && !defines.IsNoEvaluationViewBinding(ctx) {
		text = foldDecimalText(proc, expr)
	}
	if isNullLiteralExpr(text) {
		return text, Type{}
	}
	value, ok := decimalStringLiteralValue(text)
	if !ok {
		return nil, Type{}
	}
	return exactDecimalText(expr, value)
}

// Parse text at its natural precision before widening. Narrow constants can
// then fold to numeric literals even if the common type is DECIMAL256.
func castDecimalText(ctx context.Context, expr *Expr, domain Type) (*Expr, error) {
	domain.Width = max(domain.Width, 1)
	return appendCastBeforeExpr(ctx, expr, domain)
}

func castDecimalOperands(ctx context.Context, operands []*Expr, target Type) error {
	for i, expr := range operands {
		if sameDecimalComparisonType(expr.Typ, target) {
			continue
		}
		converted, err := appendCastBeforeExpr(ctx, expr, target)
		if err != nil {
			return err
		}
		operands[i] = converted
	}
	return nil
}

// An unresolved marker also has a text type. Keep it intact until EXECUTE
// supplies the value, source type and numeric-prefix policy.
func constantDecimalText(expr *Expr) bool {
	return types.T(expr.Typ.Id).IsMySQLString() && !isNullLiteralExpr(expr) &&
		decimalStringEffectiveDomain(expr) == types.StringDomainText && function.IsConstant(expr, false)
}

func decimalTextRange(args []*Expr) bool {
	if len(args) != 3 {
		return false
	}
	if types.T(args[0].Typ.Id).IsDecimal() {
		return constantDecimalText(args[1]) || constantDecimalText(args[2])
	}
	return (types.T(args[1].Typ.Id).IsDecimal() || types.T(args[2].Typ.Id).IsDecimal()) &&
		constantDecimalText(args[0])
}

func normalizeDecimalRange(ctx context.Context, proc *process.Process, args []*Expr) (*Expr, error) {
	// Splitting the range would type an unresolved bound as a scalar
	// comparison parameter and change its conversion diagnostics at EXECUTE.
	if isUnresolvedPreparedParam(ctx, args[1]) || isUnresolvedPreparedParam(ctx, args[2]) {
		return nil, nil
	}
	if types.T(args[0].Typ.Id).IsDecimal() {
		set, err := exactDecimalSet(ctx, proc, "between", args[0], args[1:])
		if err != nil {
			return nil, err
		}
		if set != nil {
			copy(args, set)
			return nil, nil
		}
	}
	// Mixed bounds can require different domains. Use the same comparisons
	// as NOT BETWEEN without duplicating an unprotected volatile expression.
	if containsVolatileFunction(args[0]) && args[0].AuxId >= 0 {
		return nil, nil
	}
	return bindRangeComparisons(ctx, proc, args)
}

func normalizeDecimalIn(ctx context.Context, proc *process.Process, name string, args []*Expr) (*Expr, error) {
	list := args[1].GetList()
	set, err := exactDecimalSet(ctx, proc, name, args[0], list.List)
	if err != nil || set == nil {
		return nil, err
	}
	if len(set) > 1 {
		args[0], list.List = set[0], set[1:]
		// IN infers nullability from the tuple, not its individual elements.
		args[1].Typ.NotNullable = !slices.ContainsFunc(list.List, func(e *Expr) bool {
			return !e.Typ.NotNullable
		})
		return nil, nil
	}

	// Every candidate lies between representable values. A singleton range
	// at any of them is empty on this column and still propagates NULL.
	v := list.List[0]
	empty, err := bindFuncExprAndConstFold(ctx, proc, "between", []*Expr{args[0], v, DeepCopyExpr(v)})
	if err != nil || name == "in" {
		return empty, err
	}
	return BindFuncExprImplByPlanExpr(ctx, "not", []*Expr{empty})
}

// exactDecimalSet returns the left operand followed by its exact peers.
// A nil set keeps the original coercion. A lone column means no IN
// candidate can match.
func exactDecimalSet(ctx context.Context, proc *process.Process, name string, left *Expr, values []*Expr) ([]*Expr, error) {
	if !slices.ContainsFunc(values, constantDecimalText) {
		return nil, nil
	}
	set := make([]*Expr, len(values)+1)
	set[0] = left
	target := left.Typ
	for i, value := range values {
		set[i+1] = value
		if isNullLiteralExpr(value) {
			continue
		}
		typ := value.Typ
		oid := types.T(typ.Id)
		if oid.IsMySQLString() {
			set[i+1], typ = exactDecimalTextOperand(ctx, proc, value)
			if set[i+1] == nil {
				return nil, nil
			}
			if isNullLiteralExpr(set[i+1]) {
				continue
			}
			converted, err := castDecimalText(ctx, set[i+1], typ)
			if err != nil {
				return nil, err
			}
			set[i+1] = converted
		} else {
			if !(oid.IsInteger() || oid.IsDecimal()) || !function.IsConstantArgument(value) {
				return nil, nil
			}
			if oid.IsInteger() {
				// Use the literal's digits when available. A constant expression
				// fits its declared integer domain without evaluating it here.
				width, _ := decimalIntegerWidth(value, makeTypeByPlan2Expr(value), true)
				typ = Type{Width: width}
			}
		}
		var ok bool
		target, ok = mergeExactDecimalComparisonType(target, typ)
		if !ok {
			return nil, nil
		}
	}
	// Check the complete domain first. Pruning a candidate earlier could
	// change the coercion of a later mixed or unrepresentable operand.
	col := left.Typ
	if left.GetCol() != nil && target.Scale > col.Scale && target.Width-target.Scale == col.Width-col.Scale {
		if aligned := alignDecimalColumn(name, set, values); aligned != nil {
			set, target = aligned, col
		}
	}
	if err := castDecimalOperands(ctx, set, target); err != nil {
		return nil, err
	}
	return set, nil
}

// Keep indexed columns bare. A normalized text literal with excess scale
// lies strictly between two column values. It can never match IN, and an
// inclusive range can move its endpoints inward to the column scale.
func alignDecimalColumn(name string, set, values []*Expr) []*Expr {
	col := set[0].Typ
	out := make([]*Expr, 1, len(set))
	out[0] = set[0]
	for i, arg := range set[1:] {
		if isNullLiteralExpr(arg) || arg.Typ.Scale <= col.Scale {
			out = append(out, arg)
			continue
		}
		if values[i].GetLit() == nil || !types.T(values[i].Typ.Id).IsMySQLString() {
			return nil
		}
		if name != "between" {
			continue
		}
		bound := decimalColumnBound(unwrapCast(arg).GetLit().GetSval(), col, i == 0)
		if bound == nil {
			return nil
		}
		out = append(out, bound)
	}
	return out
}

func decimalColumnBound(text string, col Type, lower bool) *Expr {
	value, scale, err := types.Parse256(text)
	if err != nil || scale <= col.Scale {
		return nil
	}
	units, err := value.ScaleTruncate(col.Scale - scale)
	if err != nil {
		return nil
	}
	// Truncation already gives ceil for negative lower bounds and floor
	// for positive upper bounds. The other two cases need one more unit.
	one := types.Decimal256FromInt64(1)
	if lower && !value.Sign() {
		units, err = units.Add256(one)
	} else if !lower && value.Sign() {
		units, err = units.Sub256(one)
	}
	if err != nil || len(strings.TrimPrefix(units.Format(0), "-")) > int(col.Width) {
		return nil
	}
	return makePlan2StringConstExprWithType(units.Format(col.Scale))
}
