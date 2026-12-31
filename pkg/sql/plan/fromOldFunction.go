// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"unicode"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// From old function code, and they were only used by plan.

const (
	// MaxFsp is the maximum digit of fractional seconds part.
	MaxFsp = 6
)

func ExtractToDateReturnType(format string) (tp types.T, fsp int) {
	return extractToDateReturnType(format, false)
}

func extractToDateReturnType(format string, legacy bool) (tp types.T, fsp int) {
	isTime, isDate := getTimeFormatType(format, legacy)
	if isTime && !isDate {
		tp = types.T_time
	} else if !isTime && isDate {
		tp = types.T_date
	} else {
		tp = types.T_datetime
	}
	if containsMicrosecondFormat(format) {
		fsp = MaxFsp
	}
	return tp, fsp
}

type legacyJSONTextComparisonKey struct{}
type legacyStrToDateBindingKey struct{}
type legacyPeriodBindingKey struct{}
type legacyEpochBindingKey struct{}
type legacyFormatBindingKey struct{}
type legacyJSONCastBindingKey struct{}
type legacyJSONStringEqualityKey struct{}
type legacyIntegerCastBindingKey struct{}
type legacyBinBindingKey struct{}

// Restore the saved function semantics when rebinding schema SQL.
// The released binder used the same mode for every call in an expression.
func schemaExprRebindContext(ctx context.Context, expr *Expr) context.Context {
	ctx, legacyJSONEquality := schemaExprBindings(ctx, expr)
	if legacyJSONEquality {
		ctx = context.WithValue(ctx, legacyJSONStringEqualityKey{}, true)
	}
	return ctx
}

// Internal replay can reuse the old comparison rule. Standalone CREATE
// detects whether the saved plan relies on it and spells out each cast in SQL.
func schemaExprBindings(ctx context.Context, expr *Expr) (context.Context, bool) {
	var legacyJSONText, realJSONText bool
	var legacyStrToDate, legacyPeriod, legacyEpoch, legacyFormat, legacyIntegerCast bool
	var legacyJSONCast, explicitJSONCast bool
	var legacyJSONEquality, stringScalar bool
	var binComparison bool
	_ = visitPlanExprTree(expr, func(node *Expr) error {
		call := node.GetF()
		obj := call.GetFunc().GetObj()
		id, slot := function.DecodeOverloadID(obj)
		if id == function.COLLATION_UTF8_BIN_KEY || id == function.COLLATION_UTF8_BIN_COMPARE {
			binComparison = true
		}
		if id == function.CAST && node.Typ.Id == int32(types.T_json) {
			legacyJSONCast = legacyJSONCast || slot == 0
			explicitJSONCast = explicitJSONCast || slot == 1
		}
		switch id {
		case function.JSON_STRING_SCALAR:
			stringScalar = true
		case function.EQUAL, function.NOT_EQUAL, function.NULL_SAFE_EQUAL:
			if len(call.GetArgs()) != 2 || call.Args[0].GetTyp().Id != int32(types.T_varchar) ||
				call.Args[1].GetTyp().Id != int32(types.T_varchar) {
				break
			}
			for _, arg := range call.Args {
				if cast := catalogImplicitCast(arg); cast != nil && cast.Args[0].Typ.Id == int32(types.T_json) {
					legacyJSONEquality = true
				}
			}
		}
		if id == function.FROM_UNIXTIME {
			switch slot {
			case 0, 4:
				// Only the released matcher coerced text to integer seconds.
				if len(call.Args) > 0 {
					if cast := catalogImplicitCast(call.Args[0]); cast != nil && types.T(cast.Args[0].Typ.Id).IsMySQLString() {
						legacyEpoch = true
					}
				}
			case 2, 3:
				legacyEpoch = legacyEpoch || node.Typ.Width == 0
			case 6, 7:
				// Fresh fractional formatters wrap the one-argument call.
				legacyEpoch = true
			}
		}
		switch id {
		case function.JSON_NUMERIC_COMPARE, function.JSON_NUMERIC_KEY:
			realJSONText = realJSONText || slot == 2
		case function.EQUAL, function.NOT_EQUAL, function.NULL_SAFE_EQUAL, function.LESS_THAN,
			function.LESS_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL, function.BETWEEN:
			for _, arg := range call.GetArgs() {
				if cast := catalogImplicitCast(arg); cast != nil && makeTypeByPlan2Expr(arg).IsNumeric() &&
					isUnquotedJSONExtract(cast.Args[0]) {
					legacyJSONText = true
				}
			}
		}
		if id == function.CAST && slot == 1 && !call.SyntaxExplicitCast &&
			types.T(node.Typ.Id).IsInteger() && len(call.Args) == 2 {
			source := types.T(call.Args[0].Typ.Id)
			if source.IsMySQLString() || source == types.T_datalink {
				legacyIntegerCast = true
			}
		}
		legacyStrToDate = legacyStrToDate || (id == function.STR_TO_DATE && len(call.Args) == 3 && call.Args[2].GetLit().GetIsnull())
		legacyPeriod = legacyPeriod || function.IsLegacyPeriodOverload(obj)
		legacyFormat = legacyFormat || (id == function.FORMAT && (slot == 0 || slot == 1))
		return nil
	})
	// A replay can add the binary selector to a released column. Don't
	// introduce PAD SPACE into an existing bytewise comparison on rebind.
	if expr != nil {
		ctx = context.WithValue(ctx, legacyBinBindingKey{}, !binComparison)
	}
	// Released JSON CAST syntax used overload 0. A fresh expression may
	// contain both an implicit JSON assignment cast (0) and an explicit
	// CAST (1). The saved explicit overload identifies the newer binding
	// mode for the expression.
	if legacyJSONCast || explicitJSONCast {
		ctx = context.WithValue(ctx, legacyJSONCastBindingKey{}, legacyJSONCast && !explicitJSONCast)
	}
	// v4.2.9 implicitly cast JSON to VARCHAR in string equality. A fresh
	// expression can also contain a user-written text cast alongside a
	// string scalar. Keep the fresh binding in that case.
	if stringScalar {
		legacyJSONEquality = false
	}
	if legacyIntegerCast {
		ctx = context.WithValue(ctx, legacyIntegerCastBindingKey{}, true)
	}
	if legacyFormat {
		ctx = context.WithValue(ctx, legacyFormatBindingKey{}, true)
	}
	if legacyEpoch {
		ctx = context.WithValue(ctx, legacyEpochBindingKey{}, true)
	}
	if legacyStrToDate {
		ctx = context.WithValue(ctx, legacyStrToDateBindingKey{}, true)
	}
	if legacyPeriod {
		ctx = context.WithValue(ctx, legacyPeriodBindingKey{}, true)
	}
	// Released comparisons coerced ->> through the ordinary overload's
	// implicit numeric cast. Never replace a saved REAL key or range.
	// Rebind the original SQL and retain the full binding identity check.
	if legacyJSONText && !realJSONText {
		ctx = context.WithValue(ctx, legacyJSONTextComparisonKey{}, true)
	}
	return ctx, legacyJSONEquality
}

func exprHasJSONStringScalar(expr *Expr) bool {
	found := false
	_ = visitPlanExprTree(expr, func(node *Expr) error {
		if id, _ := function.DecodeOverloadID(node.GetF().GetFunc().GetObj()); id == function.JSON_STRING_SCALAR {
			found = true
		}
		return nil
	})
	return found
}

func exprHasFreshIntegerCast(expr *Expr) bool {
	found := false
	_ = visitPlanExprTree(expr, func(node *Expr) error {
		if fn := node.GetF(); fn != nil && fn.SyntaxExplicitCast {
			found = true
		}
		return nil
	})
	return found
}

// Saved-declaration proof can bind with the released temporal coercions.
type legacyTemporalComparisonBindingKey struct{}

func bindLegacyTemporalComparisonArgs(ctx context.Context, name string, args []*Expr, argTypes []types.Type) error {
	switch name {
	case "=", "<", "<=", ">", ">=", "<>", "<=>":
	default:
		return nil
	}
	// v4.2.9's null-safe equality picked timestamp via its fixed cast
	// rule, even for constants. Other comparisons used a separate
	// binder rule for nonconstant mixed temporal operands.
	if len(args) != 2 || (name != "<=>" && (isRuntimeConstExpr(args[0]) || isRuntimeConstExpr(args[1]))) {
		return nil
	}
	datetime, timestamp := 0, 1
	if argTypes[0].Oid == types.T_timestamp {
		datetime, timestamp = 1, 0
	}
	if argTypes[datetime].Oid != types.T_datetime || argTypes[timestamp].Oid != types.T_timestamp {
		return nil
	}
	target := argTypes[timestamp]
	cast, err := appendCastBeforeExpr(ctx, args[datetime], makePlan2Type(&target))
	if err != nil {
		return err
	}
	args[datetime], argTypes[datetime] = cast, target
	return nil
}

// The third STR_TO_DATE argument is an internal return-type marker, not a
// SQL argument. Released plans stored a typed NULL there. A newly bound plan
// uses a typed zero to opt into ordinal and week parsing while retaining the
// persisted overload identity.
func makeStrToDateResultMarker(t types.T, scale int32) *Expr {
	marker := makePlan2DateConstNullExpr(t)
	marker.Typ.Scale = scale
	switch t {
	case types.T_date:
		marker.Expr = makePlan2DateConstExpr(0)
	case types.T_time:
		marker.Expr = makePlan2TimeConstExpr(0)
	case types.T_datetime:
		marker.Expr = makePlan2DateTimeConstExpr(0)
	}
	return marker
}

func containsMicrosecondFormat(format string) bool {
	format = trimWhiteSpace(format)
	var token string
	var succ bool
	for {
		token, format, succ = nextFormatToken(format)
		if len(token) == 0 || !succ {
			return false
		}
		if token == "%f" {
			return true
		}
	}
}

// getTimeFormatType checks the type(Time, Date or Datetime) of a format string.
func getTimeFormatType(format string, legacy bool) (isTime, isDate bool) {
	format = trimWhiteSpace(format)
	var token string
	var succ bool
	for {
		token, format, succ = nextFormatToken(format)
		if len(token) == 0 {
			break
		}
		if !succ {
			isTime, isDate = false, false
			break
		}
		if len(token) >= 2 && token[0] == '%' {
			switch token[1] {
			case 'h', 'H', 'i', 'I', 's', 'S', 'k', 'l', 'f', 'r', 'T':
				isTime = true
			case 'y', 'Y', 'm', 'M', 'c', 'b', 'D', 'd', 'e':
				isDate = true
			case 'j', 'a', 'W', 'w', 'U', 'u', 'V', 'v', 'X', 'x':
				isDate = isDate || !legacy
			}
		}
		if isTime && isDate {
			break
		}
	}
	return
}

func trimWhiteSpace(input string) string {
	for i, c := range input {
		if !unicode.IsSpace(c) {
			return input[i:]
		}
	}
	return ""
}

func nextFormatToken(format string) (token string, remain string, success bool) {
	if len(format) == 0 {
		return "", "", true
	}

	// Just one character.
	if len(format) == 1 {
		if format[0] == '%' {
			return "", "", false
		}
		return format, "", true
	}

	// More than one character.
	if format[0] == '%' {
		return format[:2], format[2:], true
	}

	return format[:1], format[1:], true
}
