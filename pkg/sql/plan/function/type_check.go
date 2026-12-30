// Copyright 2021 - 2022 Matrix Origin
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

package function

import (
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// a fixed type cast rule for
// 1. Plus Sub Multi
// 2. Equal NotEqual
// 3. >= > < <=
// 4. Mod
func fixedTypeCastRule1(s1, s2 types.Type) (bool, types.Type, types.Type) {
	// MySQL evaluates ENUM by its 1-based index in numeric contexts.  Treat it
	// as uint16 while selecting binary arithmetic and numeric comparison rules;
	// the later cast still starts from T_enum and preserves NULL handling.
	enumLeft := s1.Oid == types.T_enum
	enumRight := s2.Oid == types.T_enum
	if enumLeft {
		s1 = types.T_uint16.ToType()
	}
	if enumRight {
		s2 = types.T_uint16.ToType()
	}
	// The scalar low-precision float types (bf16/float16/float8/float4) all fit
	// losslessly in float32, so binary arithmetic and comparison treat them as
	// float32 while selecting the coercion rule; the operand is then cast from its
	// low-precision type to the chosen target, mirroring the T_enum treatment above.
	lowPrec := false
	if isLowPrecFloat(s1.Oid) {
		s1 = types.T_float32.ToType()
		lowPrec = true
	}
	if isLowPrecFloat(s2.Oid) {
		s2 = types.T_float32.ToType()
		lowPrec = true
	}
	// float32+float32 has no diagonal cast rule (equal types normally need no cast),
	// so a low-precision pair that both normalized to float32 must still be cast from
	// its low-precision type. Force that cast to float32 here.
	if lowPrec && s1.Oid == types.T_float32 && s2.Oid == types.T_float32 {
		return true, s1, s2
	}
	// An ENUM normalized to uint16 and paired with a SMALLINT UNSIGNED operand
	// lands on the same uint16/uint16 diagonal, which carries no cast rule
	// either, so the pair was reported as "no cast needed" even though the
	// ENUM operand still must be cast from its original T_enum type to
	// execute: = and <=> then bound the mismatched physical vectors and
	// panicked in the comparison kernel, while < <= > >= and + - * %
	// rejected the pair at bind time. Mirror the float32 diagonal: force the
	// uint16 targets only when exactly one operand was originally ENUM. An
	// ENUM/ENUM pair keeps its direct same-identity comparison and a plain
	// uint16 pair stays cast-free; every other mix keeps the Table-registered
	// routes below (uint8, uint32, signed integers, floats and T_any).
	if enumLeft != enumRight && s1.Oid == types.T_uint16 && s2.Oid == types.T_uint16 {
		return true, s1, s2
	}
	check := fixedBinaryCastRule1[s1.Oid][s2.Oid]
	if check.cast {
		t1, t2 := check.left.ToType(), check.right.ToType()
		// special case: null + type, null + null, type + null
		if s1.Oid == types.T_any && s2.Oid == types.T_any {
			return true, t1, t2
		}
		if s1.Oid == types.T_any {
			return true, s2, s2
		}
		if s2.Oid == types.T_any {
			return true, s1, s1
		}

		// too bad.
		// but how to make sure we can let `time = varchar` always right if we want to convert varchar to be time.
		if t1.Oid.IsDateRelate() {
			if t1.Oid == t2.Oid {
				if s1.Oid == t1.Oid {
					return true, s1, s1
				} else if s2.Oid == t2.Oid {
					return true, s2, s2
				}
			}
		}

		if t1.Oid.IsArray() {
			if t1.Oid == t2.Oid {
				if s1.Oid == t1.Oid {
					return true, s1, s1
				} else if s2.Oid == t2.Oid {
					return true, s2, s2
				}
			}
		}

		SetTargetScaleFromSource(&s1, &t1)
		SetTargetScaleFromSource(&s2, &t2)
		if t1.Oid == t2.Oid && t1.Oid.IsDecimal() &&
			(s1.Oid.IsMySQLString() || s2.Oid.IsMySQLString()) {
			targets := []types.Type{t1, t2}
			setMaxScaleForAll(targets)
			t1, t2 = targets[0], targets[1]
		}

		if (t1.Oid.IsArrayRelate() && t2.IsNumeric()) || (t1.IsNumeric() && t2.Oid.IsArrayRelate()) {
			// Vector <Op> Scalar or
			// Scalar <Op> Vector
			if t1.Oid.IsArrayRelate() {
				switch t1.Oid {
				case types.T_array_float32:
					return true, s1, types.T_float32.ToType()
				case types.T_array_float64:
					return true, s1, types.T_float64.ToType()
				}

			} else {
				switch t1.Oid {
				case types.T_array_float32:
					return true, s2, types.T_float32.ToType()
				case types.T_array_float64:
					return true, s2, types.T_float64.ToType()
				}
			}
		}

		return true, t1, t2
	}
	return false, s1, s2
}

// arithmeticTypeCastRule1 applies the fixed coercion rules used by the four
// arithmetic operators. BIT values are stored and executed as uint64,
// so pairing BIT with a signed bigint must use the same exact DECIMAL128
// domain as UINT64 with a signed bigint. Keeping this adjustment here, rather
// than changing fixedTypeCastRule1, leaves comparison coercion unchanged.
// promoteBlockScaledVector maps vecf8/vecf4 to vecf32 of the same dimension; arithmetic
// on them runs as vecf32 (no native arithmetic, like the scalar float8/float4).
func promoteBlockScaledVector(t types.Type) (types.Type, bool) {
	if t.Oid.IsBlockScaledArray() {
		return types.New(types.T_array_float32, t.Width, 0), true
	}
	return t, false
}

func arithmeticTypeCastRule1(s1, s2 types.Type) (bool, types.Type, types.Type) {
	var promoted1, promoted2 bool
	s1, promoted1 = promoteBlockScaledVector(s1)
	s2, promoted2 = promoteBlockScaledVector(s2)
	// JSON is a dynamic scalar domain. Numeric arithmetic must retain its
	// fractional values instead of borrowing an integer peer's domain.
	hasJSON := s1.Oid == types.T_json || s2.Oid == types.T_json
	s1, s2 = numericJSONType(s1), numericJSONType(s2)
	if temporalArithmeticUsesFloat(s1, s2) {
		// Temporal values participate as packed numeric values. Approximate or
		// string operands select DOUBLE without discarding fractional seconds.
		return true, types.T_float64.ToType(), types.T_float64.ToType()
	}
	if s1.Oid == types.T_bit && s2.Oid == types.T_int64 {
		s1.Oid = types.T_uint64
	} else if s1.Oid == types.T_int64 && s2.Oid == types.T_bit {
		s2.Oid = types.T_uint64
	}
	cast, left, right := fixedTypeCastRule1(s1, s2)
	left, right = widenArithmeticDecimalIntegerTargets(s1, s2, left, right)
	if !cast && (promoted1 || promoted2) {
		// vecf32 op vecf32 has no cast rule; a promoted operand must still be cast.
		return true, s1, s2
	}
	return cast || hasJSON, left, right
}

// Arithmetic operands need an executable common physical decimal type, but
// retain their individual scales (unlike comparison coefficient alignment).
// Only widen an integer's insufficient synthesized target; declared assignment
// casts and already sufficient arithmetic targets keep their existing domains.
func widenArithmeticDecimalIntegerTargets(s1, s2, left, right types.Type) (types.Type, types.Type) {
	if !left.Oid.IsDecimal() || !right.Oid.IsDecimal() {
		return left, right
	}
	targets := [2]types.Type{left, right}
	widen := false
	for i, source := range [2]types.Type{s1, s2} {
		source = decimalComparisonSource(source)
		if source.IsIntOrUint() && targets[i].Width > 0 {
			required := integerIntegralWidth(source.Oid) + targets[i].Scale
			if required > targets[i].Width {
				targets[i].Width = required
				widen = true
			}
		}
	}
	if !widen {
		return left, right
	}
	oid := left.Oid
	if right.Oid.TypeLen() > oid.TypeLen() {
		oid = right.Oid
	}
	for _, target := range targets {
		var ok bool
		oid, ok = decimalTypeForRequiredWidth(oid, target.Width)
		if !ok {
			return left, right
		}
	}
	// A promoted pair shares its precision envelope as well as its physical
	// representation, just like the existing fixed decimal coercions. Keep
	// the operand scales separate: arithmetic aligns them in its own kernel.
	width := max(targets[0].Width, targets[1].Width)
	for i := range targets {
		targets[i].Oid = oid
		targets[i].Size = int32(oid.TypeLen())
		targets[i].Width = width
	}
	return targets[0], targets[1]
}

func temporalArithmeticUsesFloat(left, right types.Type) bool {
	return (left.Oid.IsDateRelate() && (right.Oid.IsFloat() || right.Oid.IsMySQLString())) ||
		(right.Oid.IsDateRelate() && (left.Oid.IsFloat() || left.Oid.IsMySQLString()))
}

// enumAsDouble makes check read an ENUM operand as its member number of type
// DOUBLE. If check cannot pair the other operand with DOUBLE, it is read as
// BIGINT UNSIGNED if it is BIT and as DOUBLE if it is FLOAT.
func enumAsDouble(
	check func([]overload, []types.Type) checkResult,
) func([]overload, []types.Type) checkResult {
	return func(overloads []overload, inputs []types.Type) checkResult {
		if !hasOperandType(inputs, types.T_enum) {
			return check(overloads, inputs)
		}
		inputs = replaceOperandType(inputs, types.T_enum, types.T_float64.ToType())
		result := check(overloads, inputs)
		if result.status == failedFunctionParametersWrong {
			inputs = replaceOperandType(inputs, types.T_bit, types.T_uint64.ToType())
			inputs = replaceOperandType(inputs, types.T_float32, types.T_float64.ToType())
			result = check(overloads, inputs)
		}
		if result.status == succeedMatched {
			return newCheckResultWithCast(result.idx, inputs)
		}
		return result
	}
}

// enumAsExactInteger makes the check of DIV read an ENUM operand as its member
// number, in exact arithmetic only. Next to an unsigned operand the number is a
// DECIMAL, which selects the overload with a BIGINT UNSIGNED result; otherwise
// it is a BIGINT. An operand that DIV would divide as DOUBLE is refused, since
// the truncated quotient can be wrong: 7 DIV '0.07' would be 99.
func enumAsExactInteger(
	check func([]overload, []types.Type) checkResult,
) func([]overload, []types.Type) checkResult {
	return func(overloads []overload, inputs []types.Type) checkResult {
		if !hasOperandType(inputs, types.T_enum) {
			return check(overloads, inputs)
		}
		inputs = replaceOperandType(inputs, types.T_bit, types.T_uint64.ToType())
		inputs = replaceOperandType(inputs, types.T_year, types.T_int64.ToType())
		number := types.T_int64.ToType()
		if slices.ContainsFunc(inputs, func(t types.Type) bool { return t.Oid.IsUnsignedInt() }) {
			number = types.New(types.T_decimal64, 5, 0) // at most 65535
		}
		inputs = replaceOperandType(inputs, types.T_enum, number)
		result := check(overloads, inputs)
		if result.status == succeedMatched {
			result = newCheckResultWithCast(result.idx, inputs)
		}
		if slices.ContainsFunc(result.finalType, func(t types.Type) bool { return t.Oid.IsFloat() }) {
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		}
		return result
	}
}

func hasOperandType(inputs []types.Type, oid types.T) bool {
	return slices.ContainsFunc(inputs, func(t types.Type) bool { return t.Oid == oid })
}

// replaceOperandType returns a copy of inputs with each type from replaced by to.
func replaceOperandType(inputs []types.Type, from types.T, to types.Type) []types.Type {
	inputs = slices.Clone(inputs)
	for i := range inputs {
		if inputs[i].Oid == from {
			inputs[i] = to
		}
	}
	return inputs
}

// a fixed type cast rule for
//  1. Div
//  2. IntegerDiv
func fixedTypeCastRule2(s1, s2 types.Type) (bool, types.Type, types.Type) {
	var promoted1, promoted2 bool
	s1, promoted1 = promoteBlockScaledVector(s1)
	s2, promoted2 = promoteBlockScaledVector(s2)
	if promoted1 || promoted2 {
		if cast, left, right := fixedTypeCastRule2(s1, s2); cast {
			return true, left, right
		}
		return true, s1, s2
	}
	lowPrec := false
	if isLowPrecFloat(s1.Oid) {
		s1 = types.T_float32.ToType()
		lowPrec = true
	}
	if isLowPrecFloat(s2.Oid) {
		s2 = types.T_float32.ToType()
		lowPrec = true
	}
	hasJSON := s1.Oid == types.T_json || s2.Oid == types.T_json
	s1, s2 = numericJSONType(s1), numericJSONType(s2)
	if temporalArithmeticUsesFloat(s1, s2) {
		return true, types.T_float64.ToType(), types.T_float64.ToType()
	}
	// float32+float32 has no diagonal cast rule (equal types need none), so a
	// low-precision pair that both normalized to float32 must still be cast.
	if lowPrec && s1.Oid == types.T_float32 && s2.Oid == types.T_float32 {
		return true, s1, s2
	}
	check := fixedBinaryCastRule2[s1.Oid][s2.Oid]
	if check.cast {
		t1, t2 := check.left.ToType(), check.right.ToType()

		// special case: null + type, null + null, type + null
		if s1.Oid == types.T_any && s2.Oid == types.T_any {
			return true, t1, t2
		}
		if s1.Oid == types.T_any {
			return true, s2, s2
		}
		if s2.Oid == types.T_any {
			return true, s1, s1
		}

		if t1.Oid.IsDateRelate() {
			if t1.Oid == t2.Oid {
				if s1.Oid == t1.Oid {
					return true, s1, s1
				} else if s2.Oid == t2.Oid {
					return true, s2, s2
				}
			}
		}

		SetTargetScaleFromSource(&s1, &t1)
		SetTargetScaleFromSource(&s2, &t2)
		if t1.Oid == t2.Oid && t1.Oid.IsDecimal() &&
			(s1.Oid.IsMySQLString() || s2.Oid.IsMySQLString()) {
			targets := []types.Type{t1, t2}
			setMaxScaleForAll(targets)
			t1, t2 = targets[0], targets[1]
		}

		if t1.Oid.IsArrayRelate() && t2.IsNumeric() {
			// Vector / Scalar => Vector
			switch t1.Oid {
			case types.T_array_float32:
				return true, s1, types.T_float32.ToType()
			case types.T_array_float64:
				return true, s1, types.T_float64.ToType()
			}

		}

		return true, t1, t2
	}
	// / widens mixed floating operands, including JSON read as DOUBLE.
	// DIV binds a native FLOAT/DOUBLE pair directly before this fallback.
	// Let the normal low-precision retry widen only the low-precision
	// operand to FLOAT first, so DIV keeps the mixed physical types too.
	if (hasJSON || !lowPrec) && s1.Oid != s2.Oid && s1.Oid.IsFloat() && s2.Oid.IsFloat() {
		return true, types.T_float64.ToType(), types.T_float64.ToType()
	}
	return hasJSON, s1, s2
}

// Integer division needs the same full integer input domain as +, -, * and %.
// Keep this separate from /, whose decimal_division rules choose operand
// precision from the original packed temporal types.
func integerDivTypeCastRule(s1, s2 types.Type) (bool, types.Type, types.Type) {
	cast, left, right := fixedTypeCastRule2(s1, s2)
	left, right = widenArithmeticDecimalIntegerTargets(s1, s2, left, right)
	return cast, left, right
}

func numericJSONType(source types.Type) types.Type {
	if source.Oid == types.T_json {
		return types.T_float64.ToType()
	}
	return source
}

type matchCheckStatus int

const (
	matchDirectly matchCheckStatus = 0
	matchByCast   matchCheckStatus = 1
	matchFailed   matchCheckStatus = 2
)

// a fixed type match method.
func fixedTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	return fixedTypeMatchExcept(overloads, inputs, -1)
}

// The DATETIME overload is for native DATETIME values. UNIX_TIMESTAMP
// does not accept a bare duration as a calendar instant.
func unixTimestampTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 0 {
		return fixedTypeMatchOnly(overloads, inputs, 0)
	}
	if len(inputs) == 1 && inputs[0].Oid == types.T_datetime {
		return fixedTypeMatchOnly(overloads, inputs, 8)
	}
	result := fixedTypeMatch(overloads[5:8], inputs)
	if result.status == succeedMatched || result.status == succeedWithCast {
		result.idx += 5
	}
	return result
}

func legacyUnixTimestampTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 1 && inputs[0].Oid == types.T_datetime {
		return fixedTypeMatchOnly(overloads, inputs, 4)
	}
	return fixedTypeMatch(overloads[:4], inputs)
}

// Native temporal inputs avoid formatting and reparsing. Other inputs retain
// the historical character coercion (including numeric and NULL arguments).
func lastDayTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 1 {
		// typeswitch:partial only TIME needs conversion to DATE here. DATETIME keeps its native overload.
		if inputs[0].Oid == types.T_date || inputs[0].Oid == types.T_time {
			return fixedTypeMatchOnly(overloads, inputs, 2)
		}
		if inputs[0].Oid == types.T_datetime {
			return fixedTypeMatchOnly(overloads, inputs, 3)
		}
	}
	return fixedTypeMatch(overloads[:2], inputs)
}

// TIMESTAMPDIFF measures complete elapsed units. A DATE cast of a TIME
// operand would lose the sub-day remainder before computing the difference.
func timestampDiffTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 3 && (inputs[1].Oid == types.T_time || inputs[2].Oid == types.T_time) &&
		isTemporalContextSource(inputs[1].Oid) && isTemporalContextSource(inputs[2].Oid) {
		if inputs[0].Oid == types.T_char {
			return fixedTypeMatchOnly(overloads, inputs, 4)
		}
		return fixedTypeMatchOnly(overloads, inputs, 0)
	}
	return fixedTypeMatch(overloads, inputs)
}

// Persisted 4.2 expressions keep overloads 0..4 and their original physical
// results. Only newly bound EXTRACT expressions select the numeric results.
func extractNumericTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	// A marker or text column must reach the same tolerant parser as a
	// VARCHAR literal. Choosing DATETIME by overload order would reject
	// durations and partial/zero calendars before EXTRACT sees them.
	if len(inputs) == 2 && (inputs[1].Oid.IsMySQLString() || inputs[1].Oid == types.T_any) {
		r := fixedTypeMatch(overloads[8:9], inputs)
		if r.status == succeedMatched || r.status == succeedWithCast {
			r.idx += 8
		}
		return r
	}
	r := fixedTypeMatch(overloads[5:], inputs)
	if r.status == succeedMatched || r.status == succeedWithCast {
		r.idx += 5
	}
	return r
}

func addTimeTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	return timeArithmeticTypeMatch(overloads, inputs, 9)
}

func subTimeTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	return timeArithmeticTypeMatch(overloads, inputs, 11)
}

func timeArithmeticTypeMatch(overloads []overload, inputs []types.Type, legacyCount int) checkResult {
	r := fixedTypeMatch(overloads[:legacyCount], inputs)
	if len(inputs) == 2 && r.status == succeedWithCast && len(r.finalType) == 2 &&
		(r.finalType[1].Oid == types.T_varchar || r.finalType[1].Oid == types.T_char) {
		switch inputs[1].Oid {
		case types.T_time:
			// Preserve the duration's declared precision through the text cast
			// so the result scale and operand parser retain fractional seconds.
			r.finalType[1].Scale = inputs[1].Scale
		case types.T_float32, types.T_float64,
			types.T_bf16, types.T_float16, types.T_float8, types.T_float4:
			// FLOAT has no declared decimal scale, but its duration can carry
			// microseconds. The implicit text cast must not force FSP 0.
			r.finalType[1].Scale = 6
		}
	}
	if (r.status == succeedMatched || r.status == succeedWithCast) && r.idx >= 6 {
		// The input signatures are unchanged; string results are appended
		// after the legacy DATETIME-producing string overloads.
		r.idx += legacyCount - 6
	}
	return r
}

// inetNtoaTypeMatch keeps native numeric inputs on their existing, allocation-
// free executors while routing value-domain inputs through INET_NTOA's local
// dynamic executor. This is deliberately a function-local matcher: adding
// BOOL/temporal/string conversions to the global implicit-cast lattice would
// silently change unrelated overload resolution.
func inetNtoaTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 1 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	prefer := inputs[0].Oid
	switch prefer {
	case types.T_any, types.T_bool, types.T_date, types.T_datetime, types.T_timestamp,
		types.T_time, types.T_year, types.T_json, types.T_char, types.T_varchar, types.T_text,
		types.T_binary, types.T_varbinary, types.T_blob:
		for i, over := range overloads {
			if len(over.args) == 1 && over.args[0] == prefer {
				return newCheckResultWithSuccess(i)
			}
		}
	}
	return fixedTypeMatch(overloads, inputs)
}

// fixedTypeMatchExcept is the fixed matcher with one overload omitted. Keeping
// the original overload slice avoids planner-time allocations for matchers
// that need to reserve a dedicated string overload.
func fixedTypeMatchExcept(overloads []overload, inputs []types.Type, excluded int) checkResult {
	return fixedTypeMatchSelection(overloads, inputs, excluded, -1)
}

func fixedTypeMatchOnly(overloads []overload, inputs []types.Type, selected int) checkResult {
	return fixedTypeMatchSelection(overloads, inputs, -1, selected)
}

func fixedTypeMatchSelection(overloads []overload, inputs []types.Type, excluded, selected int) checkResult {
	minIndex := -1
	minCost := math.MaxInt
	for i, ov := range overloads {
		if i == excluded || (selected >= 0 && i != selected) {
			continue
		}
		if len(ov.args) != len(inputs) {
			continue
		}

		sta, cos := tryToMatch(inputs, ov.args)
		if sta == matchFailed {
			continue
		} else if sta == matchDirectly {
			return newCheckResultWithSuccess(i)
		} else {
			if cos < minCost {
				minIndex = i
				minCost = cos
			}
		}
	}
	if minIndex == -1 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}

	castType := make([]types.Type, len(inputs))
	ov := overloads[minIndex]
	for i := range castType {
		if ov.args[i] == inputs[i].Oid {
			castType[i] = inputs[i]
		} else {
			castType[i] = ov.args[i].ToType()
			if ov.args[i] == types.T_varchar && !inputs[i].Oid.IsMySQLString() {
				castType[i] = formattedScalarStringType(inputs[i])
			}
			SetTargetScaleFromSource(&inputs[i], &castType[i])
			if isCollatedTextType(inputs[i].Oid) && isCollatedTextType(castType[i].Oid) {
				// CHAR/VARCHAR/TEXT conversions change the storage shape, not the
				// collation. Retaining it here prevents an implicit overload cast
				// from erasing metadata before a derived-string return callback runs.
				castType[i].Charset = inputs[i].Charset
				castType[i].CollationVersion = inputs[i].CollationVersion
			}
		}
	}
	return newCheckResultWithCast(minIndex, castType)
}

// userLevelLockTypeMatch preserves the historical DOUBLE coercion for all
// non-decimal timeout arguments, while dispatching DECIMAL inputs without an
// intermediate DOUBLE conversion. MySQL's Item_decimal and Item_float use
// different integer-conversion rules, so merging these domains loses SQL
// literal semantics.
func userLevelLockTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 2 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	selected := 0 // the existing FLOAT64 overload remains the compatibility path
	switch inputs[1].Oid {
	case types.T_decimal64:
		selected = 1
	case types.T_decimal128:
		selected = 2
	case types.T_decimal256:
		selected = 3
	}
	return fixedTypeMatchOnly(overloads, inputs, selected)
}

// binTypeMatch keeps the existing integer, float, and string fast paths while
// routing types whose numeric representation is decided by their runtime
// vector (including prepared parameters) through the dynamic BIN executor.
// This is intentionally local to BIN: adding temporal/decimal/BOOL casts to
// the global implicit-cast table would change overload resolution for unrelated
// operators.
func binTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 1 || len(overloads) == 0 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	stringOverload := -1
	dynamicOverload := -1
	for i, ov := range overloads {
		if len(ov.args) == 1 && ov.args[0] == types.T_varchar {
			if stringOverload == -1 {
				stringOverload = i
			}
		}
		if len(ov.args) == 1 && ov.args[0] == types.T_any {
			if dynamicOverload == -1 {
				dynamicOverload = i
			}
		}
	}
	if stringOverload == -1 {
		return fixedTypeMatch(overloads, inputs)
	}
	if inputs[0].Oid == types.T_any {
		if dynamicOverload >= 0 {
			return newCheckResultWithSuccess(dynamicOverload)
		}
		return newCheckResultWithCast(stringOverload, []types.Type{types.T_varchar.ToType()})
	}
	if inputs[0].Oid.IsMySQLString() {
		return newCheckResultWithSuccess(stringOverload)
	}
	if dynamicOverload >= 0 {
		switch inputs[0].Oid {
		case types.T_bool,
			types.T_bit,
			types.T_decimal64, types.T_decimal128, types.T_decimal256,
			types.T_date, types.T_datetime, types.T_time, types.T_timestamp,
			types.T_year:
			return newCheckResultWithSuccess(dynamicOverload)
		}
	}

	return fixedTypeMatchExcept(overloads, inputs, stringOverload)
}

// fixedTypeMatchWithBoolNumericCast applies MySQL's numeric-context rule for
// BOOL only to callers that explicitly opt in.  BOOL is intentionally not
// added to fixedCanImplicitCastRule globally: that table is shared by
// unrelated functions where changing overload resolution would be a silent
// compatibility regression (for example string/bit and binary functions).
//
// The matcher first resolves BOOL as INT64 so overload ordering remains the
// same as for an integer literal.  It then returns the selected overload's
// actual target type, forcing a real BOOL cast at execution time.  This keeps
// direct BOOL expressions and prepared parameters on the same path while
// preserving the existing string fallback for functions that do not opt in.
func fixedTypeMatchWithBoolNumericCast(overloads []overload, inputs []types.Type) checkResult {
	hasBool := false
	for _, input := range inputs {
		if input.Oid == types.T_bool {
			hasBool = true
			break
		}
	}
	if !hasBool {
		return fixedTypeMatch(overloads, inputs)
	}

	normalized := append([]types.Type(nil), inputs...)
	for i := range normalized {
		if normalized[i].Oid == types.T_bool {
			normalized[i] = types.T_int64.ToType()
		}
	}

	matched := fixedTypeMatch(overloads, normalized)
	if matched.status != succeedMatched && matched.status != succeedWithCast {
		// Preserve the ordinary checker's behavior when this overload set has a
		// non-numeric BOOL-compatible path.
		return fixedTypeMatch(overloads, inputs)
	}

	selected := overloads[matched.idx]
	for i, input := range inputs {
		if input.Oid != types.T_bool {
			continue
		}
		target := selected.args[i]
		if !target.ToType().IsNumeric() || !IfTypeCastSupported(types.T_bool, target) {
			return fixedTypeMatch(overloads, inputs)
		}
	}

	if matched.status == succeedWithCast {
		finalTypes := append([]types.Type(nil), matched.finalType...)
		for i, input := range inputs {
			if input.Oid == types.T_bool {
				finalTypes[i] = selected.args[i].ToType()
				SetTargetScaleFromSource(&normalized[i], &finalTypes[i])
			}
		}
		return newCheckResultWithCast(matched.idx, finalTypes)
	}

	finalTypes := make([]types.Type, len(inputs))
	for i, input := range inputs {
		finalTypes[i] = input
		if input.Oid == types.T_bool {
			finalTypes[i] = selected.args[i].ToType()
			SetTargetScaleFromSource(&normalized[i], &finalTypes[i])
		}
	}
	return newCheckResultWithCast(matched.idx, finalTypes)
}

// isTemporalContextSource deliberately excludes YEAR: its numeric coercions
// have their own existing rules.
func isTemporalContextSource(oid types.T) bool {
	return oid == types.T_date || oid == types.T_datetime || oid == types.T_time || oid == types.T_timestamp
}

// fixedTypeMatchWithTemporalNumericCast opts the value argument of selected
// mathematical functions into MySQL's DOUBLE temporal domain. Do not add these
// conversions to the global implicit table: value branches and unrelated
// overload sets must retain their existing resolution. Control arguments keep
// their ordinary integer-argument rules, including the BOOL adapter.
func fixedTypeMatchWithTemporalNumericCast(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 0 || !isTemporalContextSource(inputs[0].Oid) {
		return fixedTypeMatchWithBoolNumericCast(overloads, inputs)
	}
	return temporalNumericTypeMatch(overloads, inputs)
}

// CEIL/FLOOR retain their historical non-temporal (including BOOL) fallback.
func ceilFloorTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 0 || !isTemporalContextSource(inputs[0].Oid) {
		return fixedTypeMatch(overloads, inputs)
	}
	return temporalNumericTypeMatch(overloads, inputs)
}

func temporalNumericTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	normalized := append([]types.Type(nil), inputs...)
	normalized[0] = types.New(types.T_float64, 0, inputs[0].Scale)
	matched := fixedTypeMatchWithBoolNumericCast(overloads, normalized)
	if matched.status == succeedMatched {
		return newCheckResultWithCast(matched.idx, normalized)
	}
	return matched
}

// isLogicalBoolOperand reports whether one type can serve as an operand of the
// logical operators AND/OR/XOR/NOT, whose arguments are a boolean context. It
// accepts every type the fixed implicit-cast table converts to BOOL and,
// additionally, BIT and temporal values: MySQL evaluates their numeric value
// in a boolean context (non-zero is TRUE, zero is FALSE, NULL stays NULL).
// Execution casts preserve fractional TIME truthiness and zero-date sentinels.
//
// The BIT acceptance is deliberately kept inside these boolean argument
// positions: adding BIT->BOOL to the global implicit-cast table would also
// change overload and value-result selection in CASE/IF/COALESCE, where BOOL
// is the only type reachable from both BIT and BOOL (BOOL has no implicit
// numeric target), so a non-zero BIT value would silently collapse to TRUE.
func isLogicalBoolOperand(t types.Type) bool {
	if t.Oid == types.T_bool || t.Oid == types.T_bit || isTemporalContextSource(t.Oid) {
		return true
	}
	can, _ := fixedImplicitTypeCast(t, types.T_bool)
	return can
}

// logicalOperatorTypeCheck is the shared checker for the multiary logical
// operators AND/OR: every argument must be a boolean-context operand (see
// isLogicalBoolOperand), and non-BOOL arguments are cast to BOOL. Temporal
// and BIT acceptance stays local to these boolean argument positions.
func logicalOperatorTypeCheck(overloads []overload, inputs []types.Type) checkResult {
	cost := 0
	for _, source := range inputs {
		if source.Oid != types.T_bool {
			if !isLogicalBoolOperand(source) {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			cost++
		}
	}

	if cost == 0 {
		return newCheckResultWithSuccess(0)
	}

	castTypes := make([]types.Type, len(inputs))
	boolType := types.T_bool.ToType()
	for i := range castTypes {
		castTypes[i] = boolType
	}
	return newCheckResultWithCast(0, castTypes)
}

// logicalFixedTypeMatch accepts BIT and temporal arguments only at logical
// argument positions. Arity and all other domains still use the fixed matcher.
func logicalFixedTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	return logicalContextTypeMatch(overloads, inputs, true)
}

// IS predicates opt in only temporal inputs, preserving their existing BIT
// behavior independently from NOT/XOR.
func temporalPredicateTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	return logicalContextTypeMatch(overloads, inputs, false)
}

func logicalContextTypeMatch(overloads []overload, inputs []types.Type, acceptBit bool) checkResult {
	needsContextCast := func(oid types.T) bool {
		return isTemporalContextSource(oid) || (acceptBit && oid == types.T_bit)
	}
	hasContextSource := false
	for _, input := range inputs {
		if needsContextCast(input.Oid) {
			hasContextSource = true
			break
		}
	}
	if !hasContextSource {
		return fixedTypeMatch(overloads, inputs)
	}

	normalized := append([]types.Type(nil), inputs...)
	for i := range normalized {
		if needsContextCast(normalized[i].Oid) {
			normalized[i] = types.T_bool.ToType()
		}
	}
	matched := fixedTypeMatch(overloads, normalized)
	if matched.status != succeedMatched && matched.status != succeedWithCast {
		return matched
	}

	boolType := types.T_bool.ToType()
	if matched.status == succeedWithCast {
		finalTypes := append([]types.Type(nil), matched.finalType...)
		for i, input := range inputs {
			if needsContextCast(input.Oid) {
				finalTypes[i] = boolType
			}
		}
		return newCheckResultWithCast(matched.idx, finalTypes)
	}

	finalTypes := make([]types.Type, len(inputs))
	for i, input := range inputs {
		finalTypes[i] = input
		if needsContextCast(input.Oid) {
			finalTypes[i] = boolType
		}
	}
	return newCheckResultWithCast(matched.idx, finalTypes)
}

// binaryTypeMatch keeps encoded overload 0 for persisted release expressions.
// Fresh name binding selects overload 1 and retains each source string's byte
// domain instead of coercing wide BLOB values through VARCHAR first.
func binaryTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	matched := stringDomainFixedTypeMatch(overloads[1:], inputs)
	if matched.status == succeedMatched || matched.status == succeedWithCast {
		matched.idx++
	}
	return matched
}

// stringDomainFixedTypeMatch keeps every MySQL string input in its original
// OID/width/charset while applying the ordinary fixed matcher to control
// arguments. Varlena string executors can consume every string family; casting
// them through VARCHAR would truncate BLOB and erase the binary domain before
// return-type derivation.
func stringDomainFixedTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	return stringDomainFixedTypeMatchIf(overloads, inputs, func(oid types.T) bool { return oid.IsMySQLString() })
}

// lengthTypeMatch admits a native BIT argument for the LENGTH/OCTET_LENGTH
// and CHAR_LENGTH family. MySQL evaluates these functions over the BIT value's
// fixed-width binary string form: Field_bit::val_str materializes ceil(M/8)
// big-endian bytes with leading zero bytes preserved, in the binary charset,
// so the result depends on the declared width M, not on the stored value. The
// dedicated BIT overload carries that semantics and reads M from the input
// vector's type; a cast to a plain binary string would erase M, so the
// matcher binds the exact BIT overload instead of rewriting the input. BIT
// stays out of the string targets of fixedCanImplicitCastRule for the same
// reason BOOL does: that table is shared by unrelated functions where
// changing overload resolution would be a silent compatibility regression.
func lengthTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 1 || inputs[0].Oid != types.T_bit {
		return stringDomainFixedTypeMatch(overloads, inputs)
	}
	return fixedTypeMatch(overloads, inputs)
}

// spatialDistanceTypeMatch keeps the historical integer third argument for
// ST_DISTANCE while making a statically string-backed third argument select
// the MySQL length-unit overload. fixedTypeMatch treats both conversions as
// equally valid and then lets registration order choose the SRID overload,
// which makes a TEXT column containing "kilometre" fail at execution time.
// T_any remains ambiguous and intentionally follows the legacy SRID overload;
// the prepared execution rebinder can select the unit overload once the value
// domain is known.
func spatialDistanceTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	// The two-argument Fréchet/Hausdorff contracts were corrected to use
	// geodetic meters for SRID 4326. Keep overloads 0/1 as the historical
	// planar identities for old serialized plans, and select the new 4/5
	// identities for newly bound SQL. ST_DISTANCE has no such two-argument
	// replacement, so the shape check below leaves it on the ordinary matcher.
	if len(inputs) == 2 {
		for i := 4; i < len(overloads); i++ {
			if len(overloads[i].args) == 2 &&
				overloads[i].args[0] == inputs[0].Oid &&
				overloads[i].args[1] == inputs[1].Oid {
				return newCheckResultWithSuccess(i)
			}
		}
	}
	if len(inputs) == 3 && inputs[2].Oid.IsMySQLString() {
		return stringDomainFixedTypeMatch(overloads, inputs)
	}
	return fixedTypeMatch(overloads, inputs)
}

// crc32TypeMatch retains CRC32's historical acceptance of every varlen type
// while extending the function to scalar values through the normal formatted
// string cast. The executor hashes the resulting bytes, so changing the
// matcher must not make JSON/vector inputs (which are also varlen internally)
// stop binding.
func crc32TypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 1 && (inputs[0].IsVarlen() || inputs[0].Oid == types.T_any) {
		return newCheckResultWithSuccess(0)
	}
	return stringDomainFixedTypeMatch(overloads, inputs)
}

const (
	// RegexpMatchStringOperandCount is the subject-pattern pair that owns
	// matching and any string result domain for every REGEXP function.
	RegexpMatchStringOperandCount = 2
	// RegexpReplaceCompatibilityStringOperandCount additionally includes the
	// replacement in REGEXP_REPLACE's charset compatibility check.
	RegexpReplaceCompatibilityStringOperandCount = 3
)

// regexpStringDomainFixedTypeMatch applies the MySQL REGEXP two-stage
// contract. Statically known binary and nonbinary strings cannot participate
// in one regexp call, while T_any parameter markers and ordinary NULL remain
// unresolved until execution. The normal string-domain matcher then preserves
// every accepted operand instead of erasing its domain through VARCHAR casts.
func regexpStringDomainFixedTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	return regexpStringDomainFixedTypeMatchN(overloads, inputs, RegexpMatchStringOperandCount, nil)
}

func regexpStringDomainTypeMatchWithModes(
	overloads []overload, inputs []types.Type, modes []StringDomainCheckMode,
) checkResult {
	return regexpStringDomainFixedTypeMatchN(overloads, inputs, RegexpMatchStringOperandCount, modes)
}

// regexpReplaceStringDomainFixedTypeMatch includes the replacement string in
// the same compatibility domain as the subject and pattern.
func regexpReplaceStringDomainFixedTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	return regexpStringDomainFixedTypeMatchN(
		overloads, inputs, RegexpReplaceCompatibilityStringOperandCount, nil)
}

func regexpReplaceStringDomainTypeMatchWithModes(
	overloads []overload, inputs []types.Type, modes []StringDomainCheckMode,
) checkResult {
	return regexpStringDomainFixedTypeMatchN(
		overloads, inputs, RegexpReplaceCompatibilityStringOperandCount, modes)
}

func regexpStringDomainFixedTypeMatchN(
	overloads []overload, inputs []types.Type, stringOperands int, modes []StringDomainCheckMode,
) checkResult {
	matched := stringDomainFixedTypeMatch(overloads, inputs)
	if matched.status != succeedMatched && matched.status != succeedWithCast {
		return matched
	}

	var firstText, firstBinaryTrigger types.Type
	hasText, hasBinaryTrigger := false, false
	if stringOperands > len(inputs) {
		stringOperands = len(inputs)
	}
	for i := 0; i < stringOperands; i++ {
		mode := StringDomainCheckKnown
		if i < len(modes) {
			mode = modes[i]
		}
		if mode == StringDomainCheckDeferred || mode == StringDomainCheckDomainless {
			continue
		}
		operand := inputs[i]
		if mode == StringDomainCheckBinaryCast {
			operand.Oid, operand.Charset = types.T_varbinary, types.CharsetBinary
		} else if mode == StringDomainCheckBinaryBlob {
			operand.Oid, operand.Charset = types.T_blob, types.CharsetBinary
		}
		domain := types.StaticStringDomain(operand)
		if domain == types.StringDomainNone {
			// T_any is the binder-visible representation of both an ordinary
			// untyped NULL and a parameter marker. Non-string scalars are also
			// regexp-compatible through the ordinary string conversion path.
			continue
		}
		switch domain {
		case types.StringDomainText:
			if hasBinaryTrigger {
				return newCheckResultWithCharacterSetMismatch(
					regexpCharsetName(firstBinaryTrigger), regexpCharsetName(operand))
			}
			if !hasText {
				firstText, hasText = operand, true
			}
		case types.StringDomainBinary:
			// MySQL's is_binary_string() is narrower than its binary-compatible
			// domain: only MYSQL_TYPE_VARCHAR with the binary charset is a 3995
			// trigger. Physical BINARY (MYSQL_TYPE_STRING), BLOB, and direct
			// PARAM_ITEM values do not trigger it. CAST AS BINARY is a VARCHAR
			// expression in MySQL even though MO executes it with T_binary.
			if mode == StringDomainCheckParamMarker || operand.Oid != types.T_varbinary {
				continue
			}
			if hasText {
				return newCheckResultWithCharacterSetMismatch(
					regexpCharsetName(firstText), regexpCharsetName(operand))
			}
			if !hasBinaryTrigger {
				firstBinaryTrigger, hasBinaryTrigger = operand, true
			}
		default:
			continue
		}
		if hasText && hasBinaryTrigger {
			return newCheckResultWithCharacterSetMismatch(
				regexpCharsetName(firstText), regexpCharsetName(firstBinaryTrigger))
		}
	}
	return matched
}

func regexpCharsetName(typ types.Type) string {
	if types.StaticStringDomain(typ) == types.StringDomainBinary {
		return "binary"
	}
	switch typ.Charset {
	case types.CharsetUTF8:
		return "utf8mb4_general_ci"
	case types.CharsetUTF8MB3UnicodeCI:
		return "utf8_unicode_ci"
	case types.CharsetUTF8MB4UnicodeCI:
		return "utf8mb4_unicode_ci"
	case types.CharsetUTF8MB4Bin, types.CharsetLegacy:
		return "utf8mb4_bin"
	default:
		return "utf8mb4"
	}
}

func stringDomainFixedTypeMatchIf(overloads []overload, inputs []types.Type, preserve func(types.T) bool) checkResult {
	// Never let an earlier castable overload shadow an exact overload.
	for overloadIndex, ov := range overloads {
		if len(ov.args) != len(inputs) {
			continue
		}
		if status, _ := tryToMatch(inputs, ov.args); status == matchDirectly {
			return newCheckResultWithSuccess(overloadIndex)
		}
	}

	minIndex, minCost := -1, math.MaxInt
	var minTargets []types.Type
	minNeedsCast := false
	for overloadIndex, ov := range overloads {
		if len(ov.args) != len(inputs) {
			continue
		}
		targets := make([]types.Type, len(inputs))
		needsCast, matched, cost := false, true, 0
		for i, expected := range ov.args {
			if expected.IsMySQLString() && preserve(inputs[i].Oid) {
				targets[i] = inputs[i]
				continue
			}
			status, castCost := tryToMatch([]types.Type{inputs[i]}, []types.T{expected})
			if status == matchFailed {
				matched = false
				break
			}
			cost += castCost
			if status == matchByCast {
				needsCast = true
				targets[i] = expected.ToType()
				if expected == types.T_varchar && !inputs[i].Oid.IsMySQLString() {
					targets[i] = formattedScalarStringType(inputs[i])
				}
				SetTargetScaleFromSource(&inputs[i], &targets[i])
			} else {
				targets[i] = inputs[i]
			}
		}
		if matched && cost < minCost {
			minIndex, minCost = overloadIndex, cost
			minTargets, minNeedsCast = targets, needsCast
		}
	}
	if minIndex == -1 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	if minNeedsCast {
		return newCheckResultWithCast(minIndex, minTargets)
	}
	return newCheckResultWithSuccess(minIndex)
}

func isCollatedTextType(oid types.T) bool {
	return oid == types.T_char || oid == types.T_varchar || oid == types.T_text
}

// a fixed type match method without any type convert. (const null exception)
// if all parameters were `constant null`, match the first one whose number of parameters was same.
func fixedDirectlyTypeMatch(overload []overload, inputs []types.Type) checkResult {
	for i, o := range overload {
		if len(o.args) != len(inputs) {
			continue
		}
		allSame := true
		allNull := true
		for j := range o.args {
			if inputs[j].Oid == types.T_any {
				continue
			}
			allNull = false
			if o.args[j] != inputs[j].Oid {
				allSame = false
				break
			}
		}
		if allSame || allNull {
			return newCheckResultWithSuccess(i)
		}
	}
	return newCheckResultWithFailure(failedFunctionParametersWrong)
}

func unaryTildeTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 1 {
		switch inputs[0].Oid {
		case types.T_char, types.T_varchar, types.T_text, types.T_enum:
			for i, overload := range overloads {
				if len(overload.args) == 1 && overload.args[0] == types.T_int64 {
					return newCheckResultWithCast(i, []types.Type{types.T_int64.ToType()})
				}
			}
		}
	}
	return fixedDirectlyTypeMatch(overloads, inputs)
}

func isBitwiseBinaryStringType(oid types.T) bool {
	switch oid {
	case types.T_binary, types.T_varbinary, types.T_blob:
		return true
	default:
		return false
	}
}

func bitShiftTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	// The first four overloads are the existing numeric signatures. Keep their
	// matching behavior isolated so adding bytewise overloads cannot make a
	// numeric or textual left operand bind to a binary implementation.
	numericOverloads := overloads
	if len(numericOverloads) > 4 {
		numericOverloads = numericOverloads[:4]
	}
	if len(inputs) != 2 || !isBitwiseBinaryStringType(inputs[0].Oid) {
		return fixedTypeMatch(numericOverloads, inputs)
	}

	bestIndex := -1
	bestCost := math.MaxInt
	for i, candidate := range overloads {
		if len(candidate.args) != 2 || candidate.args[0] != inputs[0].Oid {
			continue
		}
		status, cost := tryToMatch([]types.Type{inputs[1]}, []types.T{candidate.args[1]})
		if status == matchDirectly {
			return newCheckResultWithSuccess(i)
		}
		if status != matchFailed && cost < bestCost {
			bestIndex = i
			bestCost = cost
		}
	}
	if bestIndex == -1 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}

	return newCheckResultWithCast(bestIndex, []types.Type{
		inputs[0],
		overloads[bestIndex].args[1].ToType(),
	})
}

// return whether `from` can match `to` implicitly, and match cost.
func tryToMatch(from []types.Type, to []types.T) (sta matchCheckStatus, cost int) {
	if len(from) != len(to) {
		return matchFailed, -1
	}
	l := len(from)
	for i, source := range from {
		if source.Oid == to[i] {
			cost += 0
		} else {
			can, c := fixedImplicitTypeCast(source, to[i])
			if !can {
				return matchFailed, -1
			}
			if c == 1 {
				cost += c
			} else {
				cost += c * l
			}
		}
	}
	if cost == 0 {
		return matchDirectly, cost
	}
	return matchByCast, cost
}

// a fixed type implicit cast rule
// return can cast or not and cast cost.
func fixedImplicitTypeCast(from types.Type, to types.T) (canCast bool, cost int) {
	if from.Oid == types.T_any {
		return true, 1
	}
	rule := fixedCanImplicitCastRule[from.Oid].toList[to]
	return rule.canCast, rule.preferLevel
}

// Opaque aggregate states use bytes from any SQL string domain. Keep their
// physical ABI VARBINARY without imposing the SQL default width on the state.
func opaqueStateTypeCheck(inputs []types.Type, failure overloadCheckSituation) checkResult {
	if len(inputs) == 1 {
		if inputs[0].Oid == types.T_varbinary {
			return newCheckResultWithSuccess(0)
		}
		if inputs[0].Oid == types.T_any || inputs[0].Oid.IsMySQLString() {
			target := types.T_varbinary.ToType()
			target.Width = 0
			return newCheckResultWithCast(0, []types.Type{target})
		}
	}
	return newCheckResultWithFailure(failure)
}

// a fixed type check method for Agg(only one column).
// do not do any implicit type conversion.
func fixedUnaryAggTypeCheck(inputs []types.Type, supported []types.T) checkResult {
	if len(inputs) == 1 && len(supported) > 0 {
		t := inputs[0]
		// if select agg(null), just match the first one.
		if t.Oid == types.T_any {
			return newCheckResultWithCast(0, []types.Type{supported[0].ToType()})
		}
		for _, supportT := range supported {
			if t.Oid == supportT {
				return newCheckResultWithSuccess(0)
			}
		}
	}
	return newCheckResultWithFailure(failedAggParametersWrong)
}

var fixedBinaryCastRule1 [300][300]tarTypes
var fixedBinaryCastRule2 [300][300]tarTypes
var fixedCanImplicitCastRule [300]implicitTypeCastRule

func SetTargetScaleFromSource(source, target *types.Type) {
	if source.Oid == target.Oid {
		target.Width = source.Width
		target.Scale = source.Scale
		return
	}

	if target.IsFloat() {
		if source.IsInt() || source.IsUInt() {
			target.Scale = 0
		} else if source.IsFloat() || source.IsDecimal() {
			if target.Oid == types.T_float32 {
				// significant figures of float32 are 7
				target.Scale = int32(math.Min(float64(source.Scale), 7))
			} else if target.Oid == types.T_float64 {
				// significant figures of float64 are 16
				target.Scale = int32(math.Min(float64(source.Scale), 16))
			}
		} else {
			target.Scale = -1
		}
	}

	if target.Oid == types.T_datetime {
		if source.Oid.IsMySQLString() {
			target.Scale = 6
		} else if source.Oid.IsDateRelate() {
			target.Scale = source.Scale
		}
		return
	}

	if target.Oid == types.T_time {
		if source.Oid.IsMySQLString() {
			target.Scale = 6
		} else if source.Oid.IsDateRelate() {
			target.Scale = source.Scale
		}
		return
	}

	if target.Oid == types.T_timestamp {
		if source.Oid.IsMySQLString() {
			target.Scale = 6
		} else if source.Oid.IsDateRelate() {
			target.Scale = source.Scale
		}
		return
	}

	if target.Oid == types.T_decimal64 {
		if source.Oid == types.T_decimal64 {
			target.Scale = source.Scale
		} else if source.Oid.IsInteger() {
			target.Scale = 0
		} else if source.Oid.IsFloat() {
			// When converting float to decimal64, use a reasonable scale
			// float32 has ~7 significant digits, float64 has ~16 significant digits
			if source.Oid == types.T_float32 {
				target.Scale = 7
			} else if source.Oid == types.T_float64 {
				target.Scale = 16
			}
		} else if source.Oid.IsDateRelate() {
			target.Scale = source.Scale
		}
		return
	}

	if target.Oid == types.T_decimal128 {
		if source.Oid == types.T_decimal64 || source.Oid == types.T_decimal128 {
			target.Scale = source.Scale
		} else if source.Oid.IsInteger() {
			target.Scale = 0
		} else if source.Oid.IsFloat() {
			// When converting float to decimal128, use a reasonable scale
			// float32 has ~7 significant digits, float64 has ~16 significant digits
			if source.Oid == types.T_float32 {
				target.Scale = 7
			} else if source.Oid == types.T_float64 {
				target.Scale = 16
			}
		} else if source.Oid.IsDateRelate() {
			target.Scale = source.Scale
		}
		return
	}

	if target.Oid == types.T_decimal256 {
		if source.Oid == types.T_decimal64 || source.Oid == types.T_decimal128 || source.Oid == types.T_decimal256 {
			target.Scale = source.Scale
		} else if source.Oid.IsInteger() {
			target.Scale = 0
		} else if source.Oid.IsFloat() {
			if source.Oid == types.T_float32 {
				target.Scale = 7
			} else if source.Oid == types.T_float64 {
				target.Scale = 16
			}
		} else if source.Oid.IsDateRelate() {
			target.Scale = source.Scale
		}
		return
	}
}

func isTemporalFSPType(oid types.T) bool {
	return oid == types.T_time || oid == types.T_datetime || oid == types.T_timestamp
}

// commonTemporalType makes the FSP part of conditional-type resolution rather
// than leaving it to whichever branch happens to win overload ordering. A
// temporal value with a larger FSP must not be cast through a scale-zero
// target, otherwise the executor loses fractional digits before CASE/IF or
// COALESCE can select the branch.
func commonTemporalType(result types.Type, source []types.Type) types.Type {
	if !isTemporalFSPType(result.Oid) {
		return result
	}
	maxScale := result.Scale
	if maxScale < 0 {
		maxScale = 0
	}
	for _, typ := range source {
		if isTemporalFSPType(typ.Oid) && typ.Scale > maxScale {
			maxScale = typ.Scale
		}
	}
	result.Scale = maxScale
	// Plan temporal widths are the display/FSP marker. A default overload type
	// has width zero; materialize the selected precision there, while retaining
	// a caller-provided physical/test width when it is already meaningful.
	if maxScale > 0 && result.Width <= 0 {
		result.Width = maxScale
	}
	return result
}

func needTemporalMetadataCast(source []types.Type, target types.Type) bool {
	if !isTemporalFSPType(target.Oid) {
		return false
	}
	for _, typ := range source {
		if typ.Oid != target.Oid || typ.Scale != target.Scale {
			return true
		}
	}
	return false
}

func setMaxScaleFromSource(t *types.Type, source []types.Type) {
	for i := range source {
		if source[i].Oid == t.Oid {
			if source[i].Scale > t.Scale {
				t.Scale = source[i].Scale
			}
		}
	}
}

func setSafeDecimalWidthAndScaleFromSource(t *types.Type, source []types.Type) bool {
	if !t.Oid.IsDecimal() {
		return true
	}
	hasDecimalOrInteger := false
	maxScale := int32(0)
	maxIntegralWidth := int32(0)

	for i := range source {
		if source[i].Oid.IsDecimal() {
			if !hasDecimalOrInteger {
				maxScale = source[i].Scale
				maxIntegralWidth = source[i].Width - source[i].Scale
				if maxIntegralWidth < 0 {
					maxIntegralWidth = 0
				}
				hasDecimalOrInteger = true
			}
			if source[i].Scale > maxScale {
				maxScale = source[i].Scale
			}
			integralWidth := source[i].Width - source[i].Scale
			if integralWidth > maxIntegralWidth {
				maxIntegralWidth = integralWidth
			}
			continue
		}

		if source[i].IsIntOrUint() || source[i].Oid == types.T_bool {
			hasDecimalOrInteger = true
			// TRUE/FALSE occupy exactly one integral digit as 0/1.
			integralWidth := int32(1)
			if source[i].IsIntOrUint() {
				integralWidth = integerIntegralWidth(source[i].Oid)
			}
			if integralWidth > maxIntegralWidth {
				maxIntegralWidth = integralWidth
			}
		}
	}
	if !hasDecimalOrInteger {
		return true
	}

	requiredWidth := maxIntegralWidth + maxScale
	oid, ok := decimalTypeForRequiredWidth(t.Oid, requiredWidth)
	if !ok {
		return false
	}
	t.Oid = oid
	t.Size = int32(t.Oid.TypeLen())
	t.Scale = maxScale
	t.Width = requiredWidth
	return true
}

func decimalTypeForRequiredWidth(oid types.T, requiredWidth int32) (types.T, bool) {
	switch oid {
	case types.T_decimal64:
		if requiredWidth <= types.T_decimal64.ToType().Width {
			return types.T_decimal64, true
		}
		if requiredWidth <= types.T_decimal128.ToType().Width {
			return types.T_decimal128, true
		}
		if requiredWidth <= types.T_decimal256.ToType().Width {
			return types.T_decimal256, true
		}
		return oid, false
	case types.T_decimal128:
		if requiredWidth <= types.T_decimal128.ToType().Width {
			return types.T_decimal128, true
		}
		if requiredWidth <= types.T_decimal256.ToType().Width {
			return types.T_decimal256, true
		}
		return oid, false
	case types.T_decimal256:
		return types.T_decimal256, requiredWidth <= types.T_decimal256.ToType().Width
	default:
		return oid, true
	}
}

func integerIntegralWidth(oid types.T) int32 {
	switch oid {
	case types.T_int8:
		return 3
	case types.T_uint8:
		return 3
	case types.T_int16:
		return 5
	case types.T_uint16:
		return 5
	case types.T_int32:
		return 10
	case types.T_uint32:
		return 10
	case types.T_int64:
		return 19
	case types.T_uint64:
		return 20
	default:
		return 0
	}
}

func setMaxScaleForAll(source []types.Type) {
	maxScale := int32(math.MinInt32)
	maxWidth := int32(math.MinInt32)
	for _, t := range source {
		if t.Scale > maxScale {
			maxScale = t.Scale
		}
		if t.Width > maxWidth {
			maxWidth = t.Width
		}
	}
	for k := range source {
		source[k].Scale = maxScale
		source[k].Width = maxWidth
	}
}

func initFixed1() {
	// cast [0] + [1] ==> [2] + [3]
	ru := [][4]types.T{
		{types.T_any, types.T_any, types.T_int64, types.T_int64},
		{types.T_any, types.T_uuid, types.T_uuid, types.T_uuid},
		{types.T_any, types.T_bool, types.T_bool, types.T_bool},
		{types.T_any, types.T_int8, types.T_int8, types.T_int8},
		{types.T_any, types.T_int16, types.T_int16, types.T_int16},
		{types.T_any, types.T_int32, types.T_int32, types.T_int32},
		{types.T_any, types.T_int64, types.T_int64, types.T_int64},
		{types.T_any, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_any, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_any, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_any, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_any, types.T_float32, types.T_float32, types.T_float32},
		{types.T_any, types.T_float64, types.T_float64, types.T_float64},
		{types.T_any, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_any, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_any, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_any, types.T_date, types.T_date, types.T_date},
		{types.T_any, types.T_time, types.T_time, types.T_time},
		{types.T_any, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_any, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_any, types.T_year, types.T_year, types.T_year},
		{types.T_any, types.T_char, types.T_char, types.T_char},
		{types.T_any, types.T_varchar, types.T_varchar, types.T_varchar},
		{types.T_any, types.T_binary, types.T_binary, types.T_binary},
		{types.T_any, types.T_varbinary, types.T_varbinary, types.T_varbinary},
		{types.T_any, types.T_blob, types.T_blob, types.T_blob},
		{types.T_any, types.T_text, types.T_text, types.T_text},
		{types.T_any, types.T_json, types.T_json, types.T_json},
		{types.T_bool, types.T_any, types.T_bool, types.T_bool},
		// MySQL treats TRUE/FALSE as 1/0 next to a FLOAT/DOUBLE.
		{types.T_bool, types.T_float32, types.T_float64, types.T_float64},
		{types.T_bool, types.T_float64, types.T_float64, types.T_float64},
		{types.T_bool, types.T_int8, types.T_int8, types.T_int8},
		{types.T_bool, types.T_int16, types.T_int16, types.T_int16},
		{types.T_bool, types.T_int32, types.T_int32, types.T_int32},
		{types.T_bool, types.T_int64, types.T_int64, types.T_int64},
		{types.T_bool, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_bool, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_bool, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_bool, types.T_uint64, types.T_uint64, types.T_uint64},
		// MySQL treats TRUE/FALSE as 1/0 next to a DECIMAL; bind exactly like
		// the INT8/INT64 rows so the BOOL operand joins the decimal domain.
		{types.T_bool, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_bool, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_bool, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal64, types.T_bool, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_bool, types.T_decimal128, types.T_decimal128},
		{types.T_decimal256, types.T_bool, types.T_decimal256, types.T_decimal256},
		{types.T_bool, types.T_char, types.T_bool, types.T_bool},
		{types.T_bool, types.T_varchar, types.T_bool, types.T_bool},
		{types.T_bool, types.T_binary, types.T_bool, types.T_bool},
		{types.T_bool, types.T_varbinary, types.T_bool, types.T_bool},
		{types.T_bool, types.T_blob, types.T_bool, types.T_bool},
		{types.T_bool, types.T_text, types.T_bool, types.T_bool},
		{types.T_bool, types.T_json, types.T_bool, types.T_bool},
		{types.T_int8, types.T_any, types.T_int8, types.T_int8},
		{types.T_int8, types.T_bool, types.T_int8, types.T_int8},
		{types.T_int8, types.T_int16, types.T_int16, types.T_int16},
		{types.T_int8, types.T_int32, types.T_int32, types.T_int32},
		{types.T_int8, types.T_int64, types.T_int64, types.T_int64},
		{types.T_int8, types.T_uint8, types.T_int16, types.T_int16},
		{types.T_int8, types.T_uint16, types.T_int32, types.T_int32},
		{types.T_int8, types.T_uint32, types.T_int64, types.T_int64},
		{types.T_int8, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_int8, types.T_float32, types.T_float64, types.T_float64},
		{types.T_int8, types.T_float64, types.T_float64, types.T_float64},
		{types.T_int8, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_int8, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_int8, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_int8, types.T_date, types.T_int64, types.T_int64},
		{types.T_int8, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_int8, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_int8, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_int8, types.T_char, types.T_int8, types.T_int8},
		{types.T_int8, types.T_varchar, types.T_int8, types.T_int8},
		{types.T_int8, types.T_binary, types.T_int8, types.T_int8},
		{types.T_int8, types.T_varbinary, types.T_int8, types.T_int8},
		{types.T_int8, types.T_blob, types.T_int8, types.T_int8},
		{types.T_int8, types.T_text, types.T_int8, types.T_int8},
		{types.T_int16, types.T_any, types.T_int16, types.T_int16},
		{types.T_int16, types.T_bool, types.T_int16, types.T_int16},
		{types.T_int16, types.T_int8, types.T_int16, types.T_int16},
		{types.T_int16, types.T_int32, types.T_int32, types.T_int32},
		{types.T_int16, types.T_int64, types.T_int64, types.T_int64},
		{types.T_int16, types.T_uint8, types.T_int32, types.T_int32},
		{types.T_int16, types.T_uint16, types.T_int32, types.T_int32},
		{types.T_int16, types.T_uint32, types.T_int32, types.T_int32},
		{types.T_int16, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_int16, types.T_float32, types.T_float64, types.T_float64},
		{types.T_int16, types.T_float64, types.T_float64, types.T_float64},
		{types.T_int16, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_int16, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_int16, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_int16, types.T_date, types.T_int64, types.T_int64},
		{types.T_int16, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_int16, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_int16, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_int16, types.T_char, types.T_int16, types.T_int16},
		{types.T_int16, types.T_varchar, types.T_int16, types.T_int16},
		{types.T_int16, types.T_binary, types.T_int16, types.T_int16},
		{types.T_int16, types.T_varbinary, types.T_int16, types.T_int16},
		{types.T_int16, types.T_blob, types.T_int16, types.T_int16},
		{types.T_int16, types.T_text, types.T_int16, types.T_int16},
		{types.T_int32, types.T_any, types.T_int32, types.T_int32},
		{types.T_int32, types.T_bool, types.T_int32, types.T_int32},
		{types.T_int32, types.T_int8, types.T_int32, types.T_int32},
		{types.T_int32, types.T_int16, types.T_int32, types.T_int32},
		{types.T_int32, types.T_int64, types.T_int64, types.T_int64},
		{types.T_int32, types.T_uint8, types.T_int64, types.T_int64},
		{types.T_int32, types.T_uint16, types.T_int64, types.T_int64},
		{types.T_int32, types.T_uint32, types.T_int64, types.T_int64},
		{types.T_int32, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_int32, types.T_float32, types.T_float64, types.T_float64},
		{types.T_int32, types.T_float64, types.T_float64, types.T_float64},
		{types.T_int32, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_int32, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_int32, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_int32, types.T_date, types.T_int64, types.T_int64},
		{types.T_int32, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_int32, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_int32, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_int32, types.T_char, types.T_int32, types.T_int32},
		{types.T_int32, types.T_varchar, types.T_int32, types.T_int32},
		{types.T_int32, types.T_binary, types.T_int32, types.T_int32},
		{types.T_int32, types.T_varbinary, types.T_int32, types.T_int32},
		{types.T_int32, types.T_blob, types.T_int32, types.T_int32},
		{types.T_int32, types.T_text, types.T_int32, types.T_int32},
		{types.T_int64, types.T_any, types.T_int64, types.T_int64},
		{types.T_int64, types.T_bool, types.T_int64, types.T_int64},
		{types.T_int64, types.T_int8, types.T_int64, types.T_int64},
		{types.T_int64, types.T_int16, types.T_int64, types.T_int64},
		{types.T_int64, types.T_int32, types.T_int64, types.T_int64},
		{types.T_int64, types.T_uint8, types.T_int64, types.T_int64},
		{types.T_int64, types.T_uint16, types.T_int64, types.T_int64},
		{types.T_int64, types.T_uint32, types.T_int64, types.T_int64},
		{types.T_int64, types.T_uint64, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_float32, types.T_float64, types.T_float64},
		{types.T_int64, types.T_float64, types.T_float64, types.T_float64},
		{types.T_int64, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_int64, types.T_date, types.T_int64, types.T_int64},
		{types.T_int64, types.T_year, types.T_int64, types.T_int64},
		{types.T_int64, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_int64, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_char, types.T_int64, types.T_int64},
		{types.T_int64, types.T_varchar, types.T_int64, types.T_int64},
		{types.T_int64, types.T_binary, types.T_int64, types.T_int64},
		{types.T_int64, types.T_varbinary, types.T_int64, types.T_int64},
		{types.T_int64, types.T_blob, types.T_int64, types.T_int64},
		{types.T_int64, types.T_text, types.T_int64, types.T_int64},
		{types.T_uint8, types.T_any, types.T_uint8, types.T_uint8},
		{types.T_uint8, types.T_bool, types.T_uint8, types.T_uint8},
		{types.T_uint8, types.T_int8, types.T_int16, types.T_int16},
		{types.T_uint8, types.T_int16, types.T_int32, types.T_int32},
		{types.T_uint8, types.T_int32, types.T_int64, types.T_int64},
		{types.T_uint8, types.T_int64, types.T_int64, types.T_int64},
		{types.T_uint8, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_uint8, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_uint8, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_uint8, types.T_float32, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_float64, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_uint8, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_uint8, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_uint8, types.T_date, types.T_int64, types.T_int64},
		{types.T_uint8, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_uint8, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_uint8, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_uint8, types.T_char, types.T_uint8, types.T_uint8},
		{types.T_uint8, types.T_varchar, types.T_uint8, types.T_uint8},
		{types.T_uint8, types.T_binary, types.T_uint8, types.T_uint8},
		{types.T_uint8, types.T_varbinary, types.T_uint8, types.T_uint8},
		{types.T_uint8, types.T_blob, types.T_uint8, types.T_uint8},
		{types.T_uint8, types.T_text, types.T_uint8, types.T_uint8},
		{types.T_uint16, types.T_any, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_bool, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_int8, types.T_int16, types.T_int16},
		{types.T_uint16, types.T_int16, types.T_int32, types.T_int32},
		{types.T_uint16, types.T_int32, types.T_int64, types.T_int64},
		{types.T_uint16, types.T_int64, types.T_int64, types.T_int64},
		{types.T_uint16, types.T_uint8, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_uint16, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_uint16, types.T_float32, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_float64, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_uint16, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_uint16, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_uint16, types.T_date, types.T_int64, types.T_int64},
		{types.T_uint16, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_uint16, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_uint16, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_uint16, types.T_char, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_varchar, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_binary, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_varbinary, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_blob, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_text, types.T_uint16, types.T_uint16},
		{types.T_uint32, types.T_any, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_bool, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_int8, types.T_int16, types.T_int16},
		{types.T_uint32, types.T_int16, types.T_int32, types.T_int32},
		{types.T_uint32, types.T_int32, types.T_int64, types.T_int64},
		{types.T_uint32, types.T_int64, types.T_int64, types.T_int64},
		{types.T_uint32, types.T_uint8, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_uint16, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_uint32, types.T_float32, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_float64, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_uint32, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_uint32, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_uint32, types.T_date, types.T_int64, types.T_int64},
		{types.T_uint32, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_uint32, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_uint32, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_uint32, types.T_char, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_varchar, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_binary, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_varbinary, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_blob, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_text, types.T_uint32, types.T_uint32},
		{types.T_uint64, types.T_any, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_bool, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_int8, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_int16, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_int32, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_uint8, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_uint16, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_uint32, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_float32, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_float64, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_uint64, types.T_date, types.T_int64, types.T_int64},
		{types.T_uint64, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_uint64, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_char, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_varchar, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_binary, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_varbinary, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_blob, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_text, types.T_uint64, types.T_uint64},
		{types.T_float32, types.T_any, types.T_float32, types.T_float32},
		{types.T_float32, types.T_bool, types.T_float64, types.T_float64},
		{types.T_float32, types.T_int8, types.T_float64, types.T_float64},
		{types.T_float32, types.T_int16, types.T_float64, types.T_float64},
		{types.T_float32, types.T_int32, types.T_float64, types.T_float64},
		{types.T_float32, types.T_int64, types.T_float64, types.T_float64},
		{types.T_float32, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_float32, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_float32, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_float32, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_float32, types.T_float64, types.T_float64, types.T_float64},
		// Balanced approach: float32 + decimal → float64 for all operations
		// Rationale: float32 has only 7 decimal digits precision, insufficient for large decimal values
		// float64 provides 15-16 digits precision, balancing performance and accuracy
		// This applies to comparison, arithmetic, and multiplication operations
		{types.T_float32, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_float32, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_float32, types.T_decimal256, types.T_float64, types.T_float64},
		{types.T_float32, types.T_char, types.T_float32, types.T_float32},
		{types.T_float32, types.T_varchar, types.T_float32, types.T_float32},
		{types.T_float32, types.T_binary, types.T_float32, types.T_float32},
		{types.T_float32, types.T_varbinary, types.T_float32, types.T_float32},
		{types.T_float32, types.T_blob, types.T_float32, types.T_float32},
		{types.T_float32, types.T_text, types.T_float32, types.T_float32},
		{types.T_float64, types.T_any, types.T_float64, types.T_float64},
		{types.T_float64, types.T_bool, types.T_float64, types.T_float64},
		{types.T_float64, types.T_int8, types.T_float64, types.T_float64},
		{types.T_float64, types.T_int16, types.T_float64, types.T_float64},
		{types.T_float64, types.T_int32, types.T_float64, types.T_float64},
		{types.T_float64, types.T_int64, types.T_float64, types.T_float64},
		{types.T_float64, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_float64, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_float64, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_float64, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_float64, types.T_float32, types.T_float64, types.T_float64},
		{types.T_float64, types.T_time, types.T_float64, types.T_float64},
		{types.T_float64, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_float64, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_float64, types.T_decimal256, types.T_float64, types.T_float64},
		{types.T_float64, types.T_char, types.T_float64, types.T_float64},
		{types.T_float64, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_float64, types.T_binary, types.T_float64, types.T_float64},
		{types.T_float64, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_float64, types.T_blob, types.T_float64, types.T_float64},
		{types.T_float64, types.T_text, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_any, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_int8, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_int16, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_int32, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_uint8, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_uint16, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_uint32, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_uint64, types.T_decimal128, types.T_decimal128},
		// Symmetric rule: decimal64 vs float32 → convert to float64 (see comment above for rationale)
		{types.T_decimal64, types.T_float32, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_float64, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal64, types.T_date, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_datetime, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_timestamp, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_char, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_binary, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_blob, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_text, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_any, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_int8, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_int16, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_int32, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_uint8, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_uint16, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_uint32, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_uint64, types.T_decimal128, types.T_decimal128},
		// Symmetric rule: decimal128 vs float32 → convert to float64 (see comment above for rationale)
		{types.T_decimal128, types.T_float32, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_float64, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal128, types.T_date, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_time, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_char, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_binary, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_blob, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_text, types.T_float64, types.T_float64},
		{types.T_decimal256, types.T_any, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_int8, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_int16, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_int32, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_int64, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_uint8, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_uint16, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_uint32, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_uint64, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_float32, types.T_float64, types.T_float64},
		{types.T_decimal256, types.T_float64, types.T_float64, types.T_float64},
		{types.T_decimal256, types.T_decimal64, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_decimal128, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_date, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_time, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_datetime, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_timestamp, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_char, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_varchar, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_binary, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_varbinary, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_blob, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_text, types.T_decimal256, types.T_decimal256},
		{types.T_date, types.T_any, types.T_date, types.T_date},
		{types.T_date, types.T_int8, types.T_int64, types.T_int64},
		{types.T_date, types.T_int16, types.T_int64, types.T_int64},
		{types.T_date, types.T_int32, types.T_int64, types.T_int64},
		{types.T_date, types.T_int64, types.T_int64, types.T_int64},
		{types.T_date, types.T_uint8, types.T_int64, types.T_int64},
		{types.T_date, types.T_uint16, types.T_int64, types.T_int64},
		{types.T_date, types.T_uint32, types.T_int64, types.T_int64},
		{types.T_date, types.T_uint64, types.T_int64, types.T_int64},
		{types.T_date, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_date, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_date, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_date, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_date, types.T_char, types.T_date, types.T_date},
		{types.T_date, types.T_varchar, types.T_date, types.T_date},
		{types.T_date, types.T_binary, types.T_date, types.T_date},
		{types.T_date, types.T_varbinary, types.T_date, types.T_date},
		{types.T_date, types.T_blob, types.T_date, types.T_date},
		{types.T_date, types.T_text, types.T_date, types.T_date},
		{types.T_time, types.T_any, types.T_time, types.T_time},
		{types.T_time, types.T_int8, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_int16, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_int32, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_int64, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_uint8, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_uint16, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_uint32, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_uint64, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_float64, types.T_float64, types.T_float64},
		{types.T_time, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_time, types.T_char, types.T_time, types.T_time},
		{types.T_time, types.T_varchar, types.T_time, types.T_time},
		{types.T_time, types.T_binary, types.T_time, types.T_time},
		{types.T_time, types.T_varbinary, types.T_time, types.T_time},
		{types.T_time, types.T_blob, types.T_time, types.T_time},
		{types.T_time, types.T_text, types.T_time, types.T_time},
		{types.T_datetime, types.T_any, types.T_datetime, types.T_datetime},
		{types.T_datetime, types.T_int8, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_int16, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_int32, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_uint8, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_uint16, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_uint32, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_uint64, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_datetime, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_date, types.T_datetime, types.T_datetime},
		{types.T_datetime, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_datetime, types.T_char, types.T_datetime, types.T_datetime},
		{types.T_datetime, types.T_varchar, types.T_datetime, types.T_datetime},
		{types.T_datetime, types.T_binary, types.T_datetime, types.T_datetime},
		{types.T_datetime, types.T_varbinary, types.T_datetime, types.T_datetime},
		{types.T_datetime, types.T_blob, types.T_datetime, types.T_datetime},
		{types.T_datetime, types.T_text, types.T_datetime, types.T_datetime},
		{types.T_timestamp, types.T_any, types.T_timestamp, types.T_timestamp},
		{types.T_timestamp, types.T_int8, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_int16, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_int32, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_uint8, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_uint16, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_uint32, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_uint64, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_timestamp, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_date, types.T_timestamp, types.T_timestamp},
		{types.T_timestamp, types.T_datetime, types.T_timestamp, types.T_timestamp},
		{types.T_timestamp, types.T_char, types.T_timestamp, types.T_timestamp},
		{types.T_timestamp, types.T_varchar, types.T_timestamp, types.T_timestamp},
		{types.T_timestamp, types.T_binary, types.T_timestamp, types.T_timestamp},
		{types.T_timestamp, types.T_varbinary, types.T_timestamp, types.T_timestamp},
		{types.T_timestamp, types.T_blob, types.T_timestamp, types.T_timestamp},
		{types.T_timestamp, types.T_text, types.T_timestamp, types.T_timestamp},
		{types.T_year, types.T_any, types.T_year, types.T_year},
		{types.T_year, types.T_year, types.T_year, types.T_year},
		{types.T_year, types.T_int8, types.T_int64, types.T_int64},
		{types.T_year, types.T_int16, types.T_int64, types.T_int64},
		{types.T_year, types.T_int32, types.T_int64, types.T_int64},
		{types.T_year, types.T_int64, types.T_int64, types.T_int64},
		{types.T_year, types.T_uint8, types.T_int64, types.T_int64},
		{types.T_year, types.T_uint16, types.T_int64, types.T_int64},
		{types.T_year, types.T_uint32, types.T_int64, types.T_int64},
		{types.T_year, types.T_uint64, types.T_int64, types.T_int64},
		{types.T_year, types.T_float32, types.T_float64, types.T_float64},
		{types.T_year, types.T_float64, types.T_float64, types.T_float64},
		{types.T_year, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_year, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_year, types.T_char, types.T_year, types.T_year},
		{types.T_year, types.T_varchar, types.T_year, types.T_year},
		{types.T_year, types.T_binary, types.T_year, types.T_year},
		{types.T_year, types.T_varbinary, types.T_year, types.T_year},
		{types.T_year, types.T_blob, types.T_year, types.T_year},
		{types.T_year, types.T_text, types.T_year, types.T_year},
		{types.T_char, types.T_any, types.T_char, types.T_char},
		{types.T_char, types.T_bool, types.T_bool, types.T_bool},
		{types.T_char, types.T_int8, types.T_int8, types.T_int8},
		{types.T_char, types.T_int16, types.T_int16, types.T_int16},
		{types.T_char, types.T_int32, types.T_int32, types.T_int32},
		{types.T_char, types.T_int64, types.T_int64, types.T_int64},
		{types.T_char, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_char, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_char, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_char, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_char, types.T_float32, types.T_float32, types.T_float32},
		{types.T_char, types.T_float64, types.T_float64, types.T_float64},
		{types.T_char, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_char, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_char, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_char, types.T_date, types.T_date, types.T_date},
		{types.T_char, types.T_time, types.T_time, types.T_time},
		{types.T_char, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_char, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_char, types.T_varchar, types.T_varchar, types.T_varchar},
		{types.T_char, types.T_uuid, types.T_uuid, types.T_uuid},
		{types.T_char, types.T_binary, types.T_char, types.T_char},
		{types.T_char, types.T_varbinary, types.T_char, types.T_char},
		{types.T_char, types.T_blob, types.T_char, types.T_char},
		{types.T_char, types.T_text, types.T_char, types.T_char},
		{types.T_varchar, types.T_any, types.T_varchar, types.T_varchar},
		{types.T_varchar, types.T_bool, types.T_bool, types.T_bool},
		{types.T_varchar, types.T_int8, types.T_int8, types.T_int8},
		{types.T_varchar, types.T_int16, types.T_int16, types.T_int16},
		{types.T_varchar, types.T_int32, types.T_int32, types.T_int32},
		{types.T_varchar, types.T_int64, types.T_int64, types.T_int64},
		{types.T_varchar, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_varchar, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_varchar, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_varchar, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_varchar, types.T_float32, types.T_float32, types.T_float32},
		{types.T_varchar, types.T_float64, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_varchar, types.T_date, types.T_date, types.T_date},
		{types.T_varchar, types.T_time, types.T_time, types.T_time},
		{types.T_varchar, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_varchar, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_varchar, types.T_char, types.T_varchar, types.T_varchar},
		{types.T_varchar, types.T_uuid, types.T_uuid, types.T_uuid},
		{types.T_varchar, types.T_binary, types.T_varchar, types.T_varchar},
		{types.T_varchar, types.T_varbinary, types.T_varchar, types.T_varchar},
		{types.T_varchar, types.T_blob, types.T_varchar, types.T_varchar},
		{types.T_varchar, types.T_text, types.T_varchar, types.T_varchar},
		{types.T_varchar, types.T_array_float32, types.T_array_float32, types.T_array_float32},
		{types.T_varchar, types.T_array_float64, types.T_array_float64, types.T_array_float64},
		{types.T_varchar, types.T_array_bf16, types.T_array_bf16, types.T_array_bf16},
		{types.T_varchar, types.T_array_float8, types.T_array_float8, types.T_array_float8},
		{types.T_varchar, types.T_array_float4, types.T_array_float4, types.T_array_float4},
		{types.T_varchar, types.T_array_float16, types.T_array_float16, types.T_array_float16},
		{types.T_varchar, types.T_array_int8, types.T_array_int8, types.T_array_int8},
		{types.T_varchar, types.T_array_uint8, types.T_array_uint8, types.T_array_uint8},
		{types.T_json, types.T_any, types.T_json, types.T_json},
		{types.T_json, types.T_bool, types.T_bool, types.T_bool},
		{types.T_json, types.T_int8, types.T_int8, types.T_int8},
		{types.T_json, types.T_int16, types.T_int16, types.T_int16},
		{types.T_json, types.T_int32, types.T_int32, types.T_int32},
		{types.T_json, types.T_int64, types.T_int64, types.T_int64},
		{types.T_json, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_json, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_json, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_json, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_json, types.T_float32, types.T_float32, types.T_float32},
		{types.T_json, types.T_float64, types.T_float64, types.T_float64},
		{types.T_json, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_json, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_json, types.T_date, types.T_date, types.T_date},
		{types.T_json, types.T_time, types.T_time, types.T_time},
		{types.T_json, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_json, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_json, types.T_char, types.T_varchar, types.T_varchar},
		{types.T_json, types.T_varchar, types.T_varchar, types.T_varchar},
		{types.T_json, types.T_uuid, types.T_uuid, types.T_uuid},
		{types.T_json, types.T_binary, types.T_json, types.T_json},
		{types.T_json, types.T_varbinary, types.T_json, types.T_json},
		{types.T_json, types.T_blob, types.T_varchar, types.T_varchar},
		{types.T_json, types.T_text, types.T_varchar, types.T_varchar},
		{types.T_uuid, types.T_any, types.T_uuid, types.T_uuid},
		{types.T_uuid, types.T_char, types.T_uuid, types.T_uuid},
		{types.T_uuid, types.T_varchar, types.T_uuid, types.T_uuid},
		{types.T_uuid, types.T_binary, types.T_uuid, types.T_uuid},
		{types.T_uuid, types.T_varbinary, types.T_uuid, types.T_uuid},
		{types.T_uuid, types.T_blob, types.T_uuid, types.T_uuid},
		{types.T_uuid, types.T_text, types.T_uuid, types.T_uuid},
		{types.T_binary, types.T_any, types.T_binary, types.T_binary},
		{types.T_binary, types.T_bool, types.T_bool, types.T_bool},
		{types.T_binary, types.T_int8, types.T_int8, types.T_int8},
		{types.T_binary, types.T_int16, types.T_int16, types.T_int16},
		{types.T_binary, types.T_int32, types.T_int32, types.T_int32},
		{types.T_binary, types.T_int64, types.T_int64, types.T_int64},
		{types.T_binary, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_binary, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_binary, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_binary, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_binary, types.T_float32, types.T_float32, types.T_float32},
		{types.T_binary, types.T_float64, types.T_float64, types.T_float64},
		{types.T_binary, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_binary, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_binary, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_binary, types.T_date, types.T_date, types.T_date},
		{types.T_binary, types.T_time, types.T_time, types.T_time},
		{types.T_binary, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_binary, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_binary, types.T_char, types.T_char, types.T_char},
		{types.T_binary, types.T_varchar, types.T_varchar, types.T_varchar},
		{types.T_binary, types.T_uuid, types.T_uuid, types.T_uuid},
		{types.T_binary, types.T_varbinary, types.T_varbinary, types.T_varbinary},
		{types.T_binary, types.T_blob, types.T_blob, types.T_blob},
		{types.T_binary, types.T_text, types.T_blob, types.T_blob},
		{types.T_varbinary, types.T_any, types.T_varbinary, types.T_varbinary},
		{types.T_varbinary, types.T_bool, types.T_bool, types.T_bool},
		{types.T_varbinary, types.T_int8, types.T_int8, types.T_int8},
		{types.T_varbinary, types.T_int16, types.T_int16, types.T_int16},
		{types.T_varbinary, types.T_int32, types.T_int32, types.T_int32},
		{types.T_varbinary, types.T_int64, types.T_int64, types.T_int64},
		{types.T_varbinary, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_varbinary, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_varbinary, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_varbinary, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_varbinary, types.T_float32, types.T_float32, types.T_float32},
		{types.T_varbinary, types.T_float64, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_varbinary, types.T_date, types.T_date, types.T_date},
		{types.T_varbinary, types.T_time, types.T_time, types.T_time},
		{types.T_varbinary, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_varbinary, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_varbinary, types.T_char, types.T_char, types.T_char},
		{types.T_varbinary, types.T_varchar, types.T_varchar, types.T_varchar},
		{types.T_varbinary, types.T_uuid, types.T_uuid, types.T_uuid},
		{types.T_varbinary, types.T_binary, types.T_varbinary, types.T_varbinary},
		{types.T_varbinary, types.T_blob, types.T_varbinary, types.T_varbinary},
		{types.T_varbinary, types.T_text, types.T_varbinary, types.T_varbinary},
		{types.T_blob, types.T_any, types.T_blob, types.T_blob},
		{types.T_blob, types.T_bool, types.T_bool, types.T_bool},
		{types.T_blob, types.T_int8, types.T_int8, types.T_int8},
		{types.T_blob, types.T_int16, types.T_int16, types.T_int16},
		{types.T_blob, types.T_int32, types.T_int32, types.T_int32},
		{types.T_blob, types.T_int64, types.T_int64, types.T_int64},
		{types.T_blob, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_blob, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_blob, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_blob, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_blob, types.T_float32, types.T_float32, types.T_float32},
		{types.T_blob, types.T_float64, types.T_float64, types.T_float64},
		{types.T_blob, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_blob, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_blob, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_blob, types.T_date, types.T_date, types.T_date},
		{types.T_blob, types.T_time, types.T_time, types.T_time},
		{types.T_blob, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_blob, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_blob, types.T_char, types.T_char, types.T_char},
		{types.T_blob, types.T_varchar, types.T_varchar, types.T_varchar},
		{types.T_blob, types.T_uuid, types.T_uuid, types.T_uuid},
		{types.T_blob, types.T_binary, types.T_blob, types.T_blob},
		{types.T_blob, types.T_varbinary, types.T_varbinary, types.T_varbinary},
		{types.T_blob, types.T_text, types.T_blob, types.T_blob},
		{types.T_text, types.T_any, types.T_text, types.T_text},
		{types.T_text, types.T_bool, types.T_bool, types.T_bool},
		{types.T_text, types.T_int8, types.T_int8, types.T_int8},
		{types.T_text, types.T_int16, types.T_int16, types.T_int16},
		{types.T_text, types.T_int32, types.T_int32, types.T_int32},
		{types.T_text, types.T_int64, types.T_int64, types.T_int64},
		{types.T_text, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_text, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_text, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_text, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_text, types.T_float32, types.T_float32, types.T_float32},
		{types.T_text, types.T_float64, types.T_float64, types.T_float64},
		{types.T_text, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_text, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_text, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_text, types.T_date, types.T_date, types.T_date},
		{types.T_text, types.T_time, types.T_time, types.T_time},
		{types.T_text, types.T_datetime, types.T_datetime, types.T_datetime},
		{types.T_text, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_text, types.T_char, types.T_char, types.T_char},
		{types.T_text, types.T_varchar, types.T_varchar, types.T_varchar},
		{types.T_text, types.T_uuid, types.T_uuid, types.T_uuid},
		{types.T_text, types.T_binary, types.T_blob, types.T_blob},
		{types.T_text, types.T_varbinary, types.T_varbinary, types.T_varbinary},
		{types.T_text, types.T_blob, types.T_blob, types.T_blob},
		{types.T_array_float32, types.T_varchar, types.T_array_float32, types.T_array_float32},
		{types.T_array_float32, types.T_array_float64, types.T_array_float64, types.T_array_float64},
		{types.T_array_float64, types.T_varchar, types.T_array_float64, types.T_array_float64},
		{types.T_array_float64, types.T_array_float32, types.T_array_float64, types.T_array_float64},
		{types.T_array_float32, types.T_text, types.T_array_float32, types.T_array_float32},
		{types.T_text, types.T_array_float32, types.T_array_float32, types.T_array_float32},
		{types.T_array_float64, types.T_text, types.T_array_float64, types.T_array_float64},
		{types.T_text, types.T_array_float64, types.T_array_float64, types.T_array_float64},
		// narrow vector types: string<->narrow for comparison/equality only.
		// (No scalar-arithmetic rules below are added for these types, so + - * /
		// still fail to resolve — arithmetic requires an explicit CAST to vecf32.)
		{types.T_array_bf16, types.T_varchar, types.T_array_bf16, types.T_array_bf16},
		{types.T_array_bf16, types.T_text, types.T_array_bf16, types.T_array_bf16},
		{types.T_text, types.T_array_bf16, types.T_array_bf16, types.T_array_bf16},
		{types.T_array_float8, types.T_varchar, types.T_array_float8, types.T_array_float8},
		{types.T_array_float8, types.T_text, types.T_array_float8, types.T_array_float8},
		{types.T_text, types.T_array_float8, types.T_array_float8, types.T_array_float8},
		{types.T_array_float4, types.T_varchar, types.T_array_float4, types.T_array_float4},
		{types.T_array_float4, types.T_text, types.T_array_float4, types.T_array_float4},
		{types.T_text, types.T_array_float4, types.T_array_float4, types.T_array_float4},
		{types.T_array_float16, types.T_varchar, types.T_array_float16, types.T_array_float16},
		{types.T_array_float16, types.T_text, types.T_array_float16, types.T_array_float16},
		{types.T_text, types.T_array_float16, types.T_array_float16, types.T_array_float16},
		{types.T_array_int8, types.T_varchar, types.T_array_int8, types.T_array_int8},
		{types.T_array_int8, types.T_text, types.T_array_int8, types.T_array_int8},
		{types.T_text, types.T_array_int8, types.T_array_int8, types.T_array_int8},
		{types.T_array_uint8, types.T_varchar, types.T_array_uint8, types.T_array_uint8},
		{types.T_array_uint8, types.T_text, types.T_array_uint8, types.T_array_uint8},
		{types.T_text, types.T_array_uint8, types.T_array_uint8, types.T_array_uint8},

		/** VEC <Op> Scalar => VEC **/
		// VECF32 <Op> Scalar => VECF32
		{types.T_array_float32, types.T_uint8, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_uint16, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_uint32, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_uint64, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_int8, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_int16, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_int32, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_int64, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_float32, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_float64, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_decimal64, types.T_array_float32, types.T_float32},
		// VECF64 <Op> Scalar => VECF64
		{types.T_array_float64, types.T_uint8, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_uint16, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_uint32, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_uint64, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_int8, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_int16, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_int32, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_int64, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_float32, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_float64, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_decimal64, types.T_array_float64, types.T_float64},
		// Scalar <Op> VECF32 => VECF32
		{types.T_uint8, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_uint16, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_uint32, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_uint64, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_int8, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_int16, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_int32, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_int64, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_float32, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_float64, types.T_array_float32, types.T_float32, types.T_array_float32},
		{types.T_decimal64, types.T_array_float32, types.T_float32, types.T_array_float32},
		// Scalar <Op> VECF64 => VECF64
		{types.T_uint8, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_uint16, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_uint32, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_uint64, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_int8, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_int16, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_int32, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_int64, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_float32, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_float64, types.T_array_float64, types.T_float64, types.T_array_float64},
		{types.T_decimal64, types.T_array_float64, types.T_float64, types.T_array_float64},
		// bit -> xx
		{types.T_bit, types.T_any, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_bool, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_int8, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_int16, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_int32, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_int64, types.T_int64, types.T_int64},
		{types.T_bit, types.T_uint8, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_uint16, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_uint32, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_uint64, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_float32, types.T_float64, types.T_float64},
		{types.T_bit, types.T_float64, types.T_float64, types.T_float64},
		{types.T_bit, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_bit, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_bit, types.T_date, types.T_int64, types.T_int64},
		{types.T_bit, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_bit, types.T_datetime, types.T_decimal64, types.T_decimal64},
		{types.T_bit, types.T_timestamp, types.T_decimal64, types.T_decimal64},
		{types.T_bit, types.T_char, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_varchar, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_binary, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_varbinary, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_blob, types.T_uint64, types.T_uint64},
		{types.T_bit, types.T_text, types.T_uint64, types.T_uint64},
		// xx -> bit
		{types.T_any, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_bool, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_int8, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_int16, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_int32, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_int64, types.T_bit, types.T_int64, types.T_int64},
		{types.T_uint8, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_uint16, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_uint32, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_float32, types.T_bit, types.T_float64, types.T_float64},
		{types.T_float64, types.T_bit, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_bit, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_bit, types.T_decimal128, types.T_decimal128},
		{types.T_date, types.T_bit, types.T_int64, types.T_int64},
		{types.T_time, types.T_bit, types.T_decimal64, types.T_decimal64},
		{types.T_datetime, types.T_bit, types.T_decimal64, types.T_decimal64},
		{types.T_timestamp, types.T_bit, types.T_decimal64, types.T_decimal64},
		{types.T_char, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_varchar, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_binary, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_varbinary, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_blob, types.T_bit, types.T_uint64, types.T_uint64},
		{types.T_text, types.T_bit, types.T_uint64, types.T_uint64},
		// T_TS -> xx
		{types.T_TS, types.T_varchar, types.T_varchar, types.T_varchar},
		{types.T_TS, types.T_timestamp, types.T_timestamp, types.T_timestamp},
		{types.T_TS, types.T_int64, types.T_int64, types.T_int64},
		// xx -> T_TS
		{types.T_varchar, types.T_TS, types.T_varchar, types.T_varchar},
		{types.T_timestamp, types.T_TS, types.T_timestamp, types.T_timestamp},
		{types.T_int64, types.T_TS, types.T_int64, types.T_int64},
	}

	for _, r := range ru {
		addFixedBinaryCastRule1(r[0], r[1], r[2], r[3])
	}
}

func initFixed2() {
	ru := [][4]types.T{
		{types.T_any, types.T_any, types.T_float64, types.T_float64},
		{types.T_any, types.T_bool, types.T_float64, types.T_float64},
		{types.T_any, types.T_int8, types.T_float64, types.T_float64},
		{types.T_any, types.T_int16, types.T_float64, types.T_float64},
		{types.T_any, types.T_int32, types.T_float64, types.T_float64},
		{types.T_any, types.T_int64, types.T_float64, types.T_float64},
		{types.T_any, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_any, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_any, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_any, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_any, types.T_float32, types.T_float64, types.T_float64},
		{types.T_any, types.T_float64, types.T_float64, types.T_float64},
		{types.T_any, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_any, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_any, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_any, types.T_date, types.T_float64, types.T_float64},
		{types.T_any, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_any, types.T_datetime, types.T_decimal64, types.T_decimal64},
		{types.T_any, types.T_timestamp, types.T_decimal64, types.T_decimal64},
		{types.T_any, types.T_char, types.T_float64, types.T_float64},
		{types.T_any, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_any, types.T_binary, types.T_float64, types.T_float64},
		{types.T_any, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_any, types.T_blob, types.T_float64, types.T_float64},
		{types.T_any, types.T_text, types.T_float64, types.T_float64},
		{types.T_any, types.T_json, types.T_float64, types.T_float64},
		{types.T_bool, types.T_any, types.T_float64, types.T_float64},
		// MySQL treats TRUE/FALSE as 1/0 next to a FLOAT/DOUBLE.
		{types.T_bool, types.T_float32, types.T_float64, types.T_float64},
		{types.T_bool, types.T_float64, types.T_float64, types.T_float64},
		{types.T_bool, types.T_int8, types.T_int8, types.T_int8},
		{types.T_bool, types.T_int16, types.T_int16, types.T_int16},
		{types.T_bool, types.T_int32, types.T_int32, types.T_int32},
		{types.T_bool, types.T_int64, types.T_int64, types.T_int64},
		{types.T_bool, types.T_uint8, types.T_uint8, types.T_uint8},
		{types.T_bool, types.T_uint16, types.T_uint16, types.T_uint16},
		{types.T_bool, types.T_uint32, types.T_uint32, types.T_uint32},
		{types.T_bool, types.T_uint64, types.T_uint64, types.T_uint64},
		// MySQL treats TRUE/FALSE as 1/0 next to a DECIMAL. Bind only the
		// pairs this table already binds for integer operands: the DECIMAL256
		// dividend direction is not bound for INT64 either, so BOOL keeps the
		// same contract instead of binding wider than an integer.
		{types.T_bool, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_bool, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_bool, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal64, types.T_bool, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_bool, types.T_decimal128, types.T_decimal128},
		{types.T_decimal256, types.T_bool, types.T_decimal256, types.T_decimal256},
		{types.T_int8, types.T_any, types.T_float64, types.T_float64},
		{types.T_int8, types.T_bool, types.T_int8, types.T_int8},
		{types.T_int8, types.T_int8, types.T_float64, types.T_float64},
		{types.T_int8, types.T_int16, types.T_float64, types.T_float64},
		{types.T_int8, types.T_int32, types.T_float64, types.T_float64},
		{types.T_int8, types.T_int64, types.T_float64, types.T_float64},
		{types.T_int8, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_int8, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_int8, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_int8, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_int8, types.T_float32, types.T_float64, types.T_float64},
		{types.T_int8, types.T_float64, types.T_float64, types.T_float64},
		{types.T_int8, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_int8, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_int8, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_int8, types.T_date, types.T_int64, types.T_int64},
		{types.T_int8, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_int8, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_int8, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_int8, types.T_char, types.T_float64, types.T_float64},
		{types.T_int8, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_int8, types.T_binary, types.T_float64, types.T_float64},
		{types.T_int8, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_int8, types.T_blob, types.T_float64, types.T_float64},
		{types.T_int8, types.T_text, types.T_float64, types.T_float64},
		{types.T_int16, types.T_any, types.T_float64, types.T_float64},
		{types.T_int16, types.T_bool, types.T_int16, types.T_int16},
		{types.T_int16, types.T_int8, types.T_float64, types.T_float64},
		{types.T_int16, types.T_int16, types.T_float64, types.T_float64},
		{types.T_int16, types.T_int32, types.T_float64, types.T_float64},
		{types.T_int16, types.T_int64, types.T_float64, types.T_float64},
		{types.T_int16, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_int16, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_int16, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_int16, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_int16, types.T_float32, types.T_float64, types.T_float64},
		{types.T_int16, types.T_float64, types.T_float64, types.T_float64},
		{types.T_int16, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_int16, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_int16, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_int16, types.T_date, types.T_int64, types.T_int64},
		{types.T_int16, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_int16, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_int16, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_int16, types.T_char, types.T_float64, types.T_float64},
		{types.T_int16, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_int16, types.T_binary, types.T_float64, types.T_float64},
		{types.T_int16, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_int16, types.T_blob, types.T_float64, types.T_float64},
		{types.T_int16, types.T_text, types.T_float64, types.T_float64},
		{types.T_int32, types.T_any, types.T_float64, types.T_float64},
		{types.T_int32, types.T_bool, types.T_int32, types.T_int32},
		{types.T_int32, types.T_int8, types.T_float64, types.T_float64},
		{types.T_int32, types.T_int16, types.T_float64, types.T_float64},
		{types.T_int32, types.T_int32, types.T_float64, types.T_float64},
		{types.T_int32, types.T_int64, types.T_float64, types.T_float64},
		{types.T_int32, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_int32, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_int32, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_int32, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_int32, types.T_float32, types.T_float64, types.T_float64},
		{types.T_int32, types.T_float64, types.T_float64, types.T_float64},
		{types.T_int32, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_int32, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_int32, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_int32, types.T_date, types.T_int64, types.T_int64},
		{types.T_int32, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_int32, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_int32, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_int32, types.T_char, types.T_float64, types.T_float64},
		{types.T_int32, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_int32, types.T_binary, types.T_float64, types.T_float64},
		{types.T_int32, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_int32, types.T_blob, types.T_float64, types.T_float64},
		{types.T_int32, types.T_text, types.T_float64, types.T_float64},
		{types.T_int64, types.T_any, types.T_float64, types.T_float64},
		{types.T_int64, types.T_bool, types.T_int64, types.T_int64},
		{types.T_int64, types.T_int8, types.T_float64, types.T_float64},
		{types.T_int64, types.T_int16, types.T_float64, types.T_float64},
		{types.T_int64, types.T_int32, types.T_float64, types.T_float64},
		{types.T_int64, types.T_int64, types.T_float64, types.T_float64},
		{types.T_int64, types.T_uint8, types.T_int64, types.T_int64},
		{types.T_int64, types.T_uint16, types.T_int64, types.T_int64},
		{types.T_int64, types.T_uint32, types.T_int64, types.T_int64},
		{types.T_int64, types.T_uint64, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_float32, types.T_float64, types.T_float64},
		{types.T_int64, types.T_float64, types.T_float64, types.T_float64},
		{types.T_int64, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_int64, types.T_date, types.T_int64, types.T_int64},
		{types.T_int64, types.T_year, types.T_int64, types.T_int64},
		{types.T_int64, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_int64, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_int64, types.T_char, types.T_float64, types.T_float64},
		{types.T_int64, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_int64, types.T_binary, types.T_float64, types.T_float64},
		{types.T_int64, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_int64, types.T_blob, types.T_float64, types.T_float64},
		{types.T_int64, types.T_text, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_any, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_bool, types.T_uint8, types.T_uint8},
		{types.T_uint8, types.T_int8, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_int16, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_int32, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_int64, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_float32, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_float64, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_uint8, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_uint8, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_uint8, types.T_date, types.T_int64, types.T_int64},
		{types.T_uint8, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_uint8, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_uint8, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_uint8, types.T_char, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_binary, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_blob, types.T_float64, types.T_float64},
		{types.T_uint8, types.T_text, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_any, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_bool, types.T_uint16, types.T_uint16},
		{types.T_uint16, types.T_int8, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_int16, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_int32, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_int64, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_float32, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_float64, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_uint16, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_uint16, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_uint16, types.T_date, types.T_int64, types.T_int64},
		{types.T_uint16, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_uint16, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_uint16, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_uint16, types.T_char, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_binary, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_blob, types.T_float64, types.T_float64},
		{types.T_uint16, types.T_text, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_any, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_bool, types.T_uint32, types.T_uint32},
		{types.T_uint32, types.T_int8, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_int16, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_int32, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_int64, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_float32, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_float64, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_uint32, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_uint32, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_uint32, types.T_date, types.T_int64, types.T_int64},
		{types.T_uint32, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_uint32, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_uint32, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_uint32, types.T_char, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_binary, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_blob, types.T_float64, types.T_float64},
		{types.T_uint32, types.T_text, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_any, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_bool, types.T_uint64, types.T_uint64},
		{types.T_uint64, types.T_int8, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_int16, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_int32, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_float32, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_float64, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_uint64, types.T_date, types.T_int64, types.T_int64},
		{types.T_uint64, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_uint64, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_uint64, types.T_char, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_binary, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_blob, types.T_float64, types.T_float64},
		{types.T_uint64, types.T_text, types.T_float64, types.T_float64},
		{types.T_float32, types.T_any, types.T_float64, types.T_float64},
		{types.T_float32, types.T_bool, types.T_float64, types.T_float64},
		{types.T_float32, types.T_int8, types.T_float64, types.T_float64},
		{types.T_float32, types.T_int16, types.T_float64, types.T_float64},
		{types.T_float32, types.T_int32, types.T_float64, types.T_float64},
		{types.T_float32, types.T_int64, types.T_float64, types.T_float64},
		{types.T_float32, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_float32, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_float32, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_float32, types.T_uint64, types.T_float64, types.T_float64},
		// Balanced approach: float32 + decimal → float64 for arithmetic operations
		// Rationale: float32 has only 7 decimal digits precision, insufficient for large decimal values
		// float64 provides 15-16 digits precision, balancing performance and accuracy
		// Note: Comparison operators still use float32 for performance (see comparison type rules)
		{types.T_float32, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_float32, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_float32, types.T_decimal256, types.T_float64, types.T_float64},
		{types.T_float32, types.T_char, types.T_float64, types.T_float64},
		{types.T_float32, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_float32, types.T_binary, types.T_float64, types.T_float64},
		{types.T_float32, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_float32, types.T_blob, types.T_float64, types.T_float64},
		{types.T_float32, types.T_text, types.T_float64, types.T_float64},
		{types.T_float64, types.T_any, types.T_float64, types.T_float64},
		{types.T_float64, types.T_bool, types.T_float64, types.T_float64},
		{types.T_float64, types.T_int8, types.T_float64, types.T_float64},
		{types.T_float64, types.T_int16, types.T_float64, types.T_float64},
		{types.T_float64, types.T_int32, types.T_float64, types.T_float64},
		{types.T_float64, types.T_int64, types.T_float64, types.T_float64},
		{types.T_float64, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_float64, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_float64, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_float64, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_float64, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_float64, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_float64, types.T_decimal256, types.T_float64, types.T_float64},
		{types.T_float64, types.T_char, types.T_float64, types.T_float64},
		{types.T_float64, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_float64, types.T_binary, types.T_float64, types.T_float64},
		{types.T_float64, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_float64, types.T_blob, types.T_float64, types.T_float64},
		{types.T_float64, types.T_text, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_any, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_int8, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_int16, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_int32, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_uint8, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_uint16, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_uint32, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_uint64, types.T_decimal128, types.T_decimal128},
		// Symmetric rule: decimal64 vs float32 → convert to float64 (see comment above for rationale)
		{types.T_decimal64, types.T_float32, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_float64, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_decimal64, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal64, types.T_date, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_time, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_datetime, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_timestamp, types.T_decimal64, types.T_decimal64},
		{types.T_decimal64, types.T_char, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_binary, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_blob, types.T_float64, types.T_float64},
		{types.T_decimal64, types.T_text, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_any, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_int8, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_int16, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_int32, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_uint8, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_uint16, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_uint32, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_uint64, types.T_decimal128, types.T_decimal128},
		// Symmetric rule: decimal128 vs float32 → convert to float64 (see comment above for rationale)
		{types.T_decimal128, types.T_float32, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_float64, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_decimal64, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal128, types.T_date, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_time, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_datetime, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_timestamp, types.T_decimal128, types.T_decimal128},
		{types.T_decimal128, types.T_char, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_varchar, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_binary, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_varbinary, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_blob, types.T_float64, types.T_float64},
		{types.T_decimal128, types.T_text, types.T_float64, types.T_float64},
		{types.T_decimal256, types.T_any, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_int8, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_int16, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_int32, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_int64, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_uint8, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_uint16, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_uint32, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_uint64, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_float32, types.T_float64, types.T_float64},
		{types.T_decimal256, types.T_float64, types.T_float64, types.T_float64},
		{types.T_decimal256, types.T_decimal64, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_decimal128, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_date, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_time, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_datetime, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_timestamp, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_char, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_varchar, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_binary, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_varbinary, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_blob, types.T_decimal256, types.T_decimal256},
		{types.T_decimal256, types.T_text, types.T_decimal256, types.T_decimal256},
		{types.T_date, types.T_any, types.T_int64, types.T_int64},
		{types.T_date, types.T_int8, types.T_int64, types.T_int64},
		{types.T_date, types.T_int16, types.T_int64, types.T_int64},
		{types.T_date, types.T_int32, types.T_int64, types.T_int64},
		{types.T_date, types.T_int64, types.T_int64, types.T_int64},
		{types.T_date, types.T_uint8, types.T_int64, types.T_int64},
		{types.T_date, types.T_uint16, types.T_int64, types.T_int64},
		{types.T_date, types.T_uint32, types.T_int64, types.T_int64},
		{types.T_date, types.T_uint64, types.T_int64, types.T_int64},
		{types.T_date, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_date, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_time, types.T_any, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_int8, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_int16, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_int32, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_int64, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_uint8, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_uint16, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_uint32, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_uint64, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_time, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_any, types.T_decimal64, types.T_decimal64},
		{types.T_datetime, types.T_int8, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_int16, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_int32, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_uint8, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_uint16, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_uint32, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_uint64, types.T_decimal128, types.T_decimal128},
		{types.T_datetime, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_datetime, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_any, types.T_decimal64, types.T_decimal64},
		{types.T_timestamp, types.T_int8, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_int16, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_int32, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_int64, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_uint8, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_uint16, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_uint32, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_uint64, types.T_decimal128, types.T_decimal128},
		{types.T_timestamp, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_timestamp, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_year, types.T_any, types.T_float64, types.T_float64},
		{types.T_year, types.T_int8, types.T_float64, types.T_float64},
		{types.T_year, types.T_int16, types.T_float64, types.T_float64},
		{types.T_year, types.T_int32, types.T_float64, types.T_float64},
		{types.T_year, types.T_int64, types.T_float64, types.T_float64},
		{types.T_year, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_year, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_year, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_year, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_year, types.T_float32, types.T_float64, types.T_float64},
		{types.T_year, types.T_float64, types.T_float64, types.T_float64},
		{types.T_year, types.T_decimal64, types.T_decimal64, types.T_decimal64},
		{types.T_year, types.T_decimal128, types.T_decimal128, types.T_decimal128},
		{types.T_char, types.T_any, types.T_float64, types.T_float64},
		{types.T_char, types.T_int8, types.T_float64, types.T_float64},
		{types.T_char, types.T_int16, types.T_float64, types.T_float64},
		{types.T_char, types.T_int32, types.T_float64, types.T_float64},
		{types.T_char, types.T_int64, types.T_float64, types.T_float64},
		{types.T_char, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_char, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_char, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_char, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_char, types.T_float32, types.T_float64, types.T_float64},
		{types.T_char, types.T_float64, types.T_float64, types.T_float64},
		{types.T_char, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_char, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_char, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_varchar, types.T_any, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_int8, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_int16, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_int32, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_int64, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_float32, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_float64, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_varchar, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		//A
		{types.T_varchar, types.T_array_float32, types.T_array_float32, types.T_array_float32},
		{types.T_varchar, types.T_array_float64, types.T_array_float64, types.T_array_float64},
		{types.T_varchar, types.T_array_bf16, types.T_array_bf16, types.T_array_bf16},
		{types.T_varchar, types.T_array_float16, types.T_array_float16, types.T_array_float16},
		{types.T_varchar, types.T_array_int8, types.T_array_int8, types.T_array_int8},
		{types.T_varchar, types.T_array_uint8, types.T_array_uint8, types.T_array_uint8},
		{types.T_binary, types.T_any, types.T_float64, types.T_float64},
		{types.T_binary, types.T_int8, types.T_float64, types.T_float64},
		{types.T_binary, types.T_int16, types.T_float64, types.T_float64},
		{types.T_binary, types.T_int32, types.T_float64, types.T_float64},
		{types.T_binary, types.T_int64, types.T_float64, types.T_float64},
		{types.T_binary, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_binary, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_binary, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_binary, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_binary, types.T_float32, types.T_float64, types.T_float64},
		{types.T_binary, types.T_float64, types.T_float64, types.T_float64},
		{types.T_binary, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_binary, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_binary, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_varbinary, types.T_any, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_int8, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_int16, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_int32, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_int64, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_float32, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_float64, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_varbinary, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_blob, types.T_any, types.T_float64, types.T_float64},
		{types.T_blob, types.T_int8, types.T_float64, types.T_float64},
		{types.T_blob, types.T_int16, types.T_float64, types.T_float64},
		{types.T_blob, types.T_int32, types.T_float64, types.T_float64},
		{types.T_blob, types.T_int64, types.T_float64, types.T_float64},
		{types.T_blob, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_blob, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_blob, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_blob, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_blob, types.T_float32, types.T_float64, types.T_float64},
		{types.T_blob, types.T_float64, types.T_float64, types.T_float64},
		{types.T_blob, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_blob, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_blob, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		{types.T_json, types.T_any, types.T_float64, types.T_float64},
		{types.T_json, types.T_int8, types.T_float64, types.T_float64},
		{types.T_json, types.T_int16, types.T_float64, types.T_float64},
		{types.T_json, types.T_int32, types.T_float64, types.T_float64},
		{types.T_json, types.T_int64, types.T_float64, types.T_float64},
		{types.T_json, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_json, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_json, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_json, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_json, types.T_float32, types.T_float64, types.T_float64},
		{types.T_json, types.T_float64, types.T_float64, types.T_float64},
		{types.T_json, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_json, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_text, types.T_any, types.T_float64, types.T_float64},
		{types.T_text, types.T_int8, types.T_float64, types.T_float64},
		{types.T_text, types.T_int16, types.T_float64, types.T_float64},
		{types.T_text, types.T_int32, types.T_float64, types.T_float64},
		{types.T_text, types.T_int64, types.T_float64, types.T_float64},
		{types.T_text, types.T_uint8, types.T_float64, types.T_float64},
		{types.T_text, types.T_uint16, types.T_float64, types.T_float64},
		{types.T_text, types.T_uint32, types.T_float64, types.T_float64},
		{types.T_text, types.T_uint64, types.T_float64, types.T_float64},
		{types.T_text, types.T_float32, types.T_float64, types.T_float64},
		{types.T_text, types.T_float64, types.T_float64, types.T_float64},
		{types.T_text, types.T_decimal64, types.T_float64, types.T_float64},
		{types.T_text, types.T_decimal128, types.T_float64, types.T_float64},
		{types.T_text, types.T_decimal256, types.T_decimal256, types.T_decimal256},
		//B
		{types.T_array_float32, types.T_varchar, types.T_array_float32, types.T_array_float32},
		{types.T_array_float32, types.T_array_float32, types.T_array_float32, types.T_array_float32},
		{types.T_array_float64, types.T_varchar, types.T_array_float64, types.T_array_float64},
		{types.T_array_float64, types.T_array_float32, types.T_array_float64, types.T_array_float64},
		// narrow vector types: narrow<->string for comparison/equality only.
		{types.T_array_bf16, types.T_varchar, types.T_array_bf16, types.T_array_bf16},
		{types.T_array_bf16, types.T_array_bf16, types.T_array_bf16, types.T_array_bf16},
		{types.T_array_float16, types.T_varchar, types.T_array_float16, types.T_array_float16},
		{types.T_array_float16, types.T_array_float16, types.T_array_float16, types.T_array_float16},
		{types.T_array_int8, types.T_varchar, types.T_array_int8, types.T_array_int8},
		{types.T_array_int8, types.T_array_int8, types.T_array_int8, types.T_array_int8},
		{types.T_array_uint8, types.T_varchar, types.T_array_uint8, types.T_array_uint8},
		{types.T_array_uint8, types.T_array_uint8, types.T_array_uint8, types.T_array_uint8},
		/** VEC <Op> Scalar => VEC **/
		// VECF32 <Op> Scalar => VECF32
		{types.T_array_float32, types.T_int32, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_int64, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_float32, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_float64, types.T_array_float32, types.T_float32},
		{types.T_array_float32, types.T_decimal64, types.T_array_float32, types.T_float32},
		// VECF64 <Op> Scalar => VECF64
		{types.T_array_float64, types.T_int32, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_int64, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_float32, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_float64, types.T_array_float64, types.T_float64},
		{types.T_array_float64, types.T_decimal64, types.T_array_float64, types.T_float64},
	}

	for _, r := range ru {
		addFixedBinaryCastRule2(r[0], r[1], r[2], r[3])
	}
}

func initFixed3() {
	type toRule struct {
		toType      types.T
		preferLevel int
	}

	type rule struct {
		from   types.T
		toList []toRule
	}

	implicitCastSupported := []rule{
		{
			from: types.T_bool,
			toList: []toRule{
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_int8,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 1},
				{toType: types.T_int32, preferLevel: 1},
				{toType: types.T_int64, preferLevel: 1},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 1},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_int16,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 1},
				{toType: types.T_int64, preferLevel: 1},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 1},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_int32,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 1},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_int64,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_uint8,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 1},
				{toType: types.T_uint32, preferLevel: 1},
				{toType: types.T_uint64, preferLevel: 1},
				{toType: types.T_float32, preferLevel: 1},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_uint16,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 1},
				{toType: types.T_uint64, preferLevel: 1},
				{toType: types.T_float32, preferLevel: 1},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_uint32,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 1},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 1},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_uint64,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 1},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_float32,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_float64,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_decimal64,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal128, preferLevel: 1},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_decimal128,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 2},
				{toType: types.T_decimal256, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_decimal256,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 1},
				{toType: types.T_decimal64, preferLevel: 2},
				{toType: types.T_decimal128, preferLevel: 2},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_date,
			toList: []toRule{
				{toType: types.T_datetime, preferLevel: 1},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_time,
			toList: []toRule{
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_datetime, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_datetime,
			toList: []toRule{
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_timestamp,
			toList: []toRule{
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_datetime, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_year,
			toList: []toRule{
				{toType: types.T_int64, preferLevel: 1},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
			},
		},

		{
			from: types.T_char,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 1},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 2},
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_time, preferLevel: 2},
				{toType: types.T_datetime, preferLevel: 2},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 1},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_varchar,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 1},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 2},
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_time, preferLevel: 2},
				{toType: types.T_datetime, preferLevel: 2},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 1},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
				//C
				{toType: types.T_array_float32, preferLevel: 2},
				{toType: types.T_array_float64, preferLevel: 2},
				{toType: types.T_array_bf16, preferLevel: 2},
				{toType: types.T_array_float16, preferLevel: 2},
				{toType: types.T_array_int8, preferLevel: 2},
				{toType: types.T_array_uint8, preferLevel: 2},
			},
		},

		{
			from: types.T_uuid,
			toList: []toRule{
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_binary,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 2},
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_time, preferLevel: 2},
				{toType: types.T_datetime, preferLevel: 2},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 1},
				{toType: types.T_blob, preferLevel: 1},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_varbinary,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 2},
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_time, preferLevel: 2},
				{toType: types.T_datetime, preferLevel: 2},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 1},
				{toType: types.T_blob, preferLevel: 1},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_blob,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 2},
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_time, preferLevel: 2},
				{toType: types.T_datetime, preferLevel: 2},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},

		{
			from: types.T_text,
			toList: []toRule{
				{toType: types.T_bool, preferLevel: 2},
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 2},
				{toType: types.T_date, preferLevel: 2},
				{toType: types.T_time, preferLevel: 2},
				{toType: types.T_datetime, preferLevel: 2},
				{toType: types.T_timestamp, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_array_float32, preferLevel: 2},
				{toType: types.T_array_float64, preferLevel: 2},
				{toType: types.T_array_bf16, preferLevel: 2},
				{toType: types.T_array_float16, preferLevel: 2},
				{toType: types.T_array_int8, preferLevel: 2},
				{toType: types.T_array_uint8, preferLevel: 2},
			},
		},
		{
			from: types.T_enum,
			toList: []toRule{
				{toType: types.T_int8, preferLevel: 2},
				{toType: types.T_int16, preferLevel: 2},
				{toType: types.T_int32, preferLevel: 2},
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint16, preferLevel: 1},
				{toType: types.T_uint8, preferLevel: 2},
				{toType: types.T_uint32, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 2},
				{toType: types.T_uint128, preferLevel: 2},
				{toType: types.T_float32, preferLevel: 2},
				{toType: types.T_float64, preferLevel: 2},
				{toType: types.T_decimal64, preferLevel: 2},
				{toType: types.T_decimal128, preferLevel: 2},
				{toType: types.T_decimal256, preferLevel: 2},
				{toType: types.T_char, preferLevel: 2},
				{toType: types.T_varchar, preferLevel: 2},
				{toType: types.T_binary, preferLevel: 2},
				{toType: types.T_varbinary, preferLevel: 2},
				{toType: types.T_blob, preferLevel: 2},
				{toType: types.T_text, preferLevel: 2},
			},
		},
		{
			from: types.T_array_float32,
			toList: []toRule{
				{toType: types.T_array_float64, preferLevel: 2},
			},
		},
		{
			from: types.T_array_float64,
			toList: []toRule{
				{toType: types.T_array_float32, preferLevel: 1},
			},
		},
		{
			from: types.T_bit,
			toList: []toRule{
				{toType: types.T_int64, preferLevel: 2},
				{toType: types.T_uint64, preferLevel: 1},
			},
		},
	}

	for _, r := range implicitCastSupported {
		for _, to := range r.toList {
			addFixedImplicitTypeCastRule(r.from, to.toType, to.preferLevel)
		}
	}
	// A RuneX (docs/design/20261204-rune-types.md) has no function overloads
	// of its own beyond comparison: it is promoted to VARCHAR first, else to
	// where CHAR goes. CHAR drops its trailing spaces when stored, so the
	// VARCHAR has the same text.
	for _, from := range []types.T{types.T_rune1, types.T_rune2, types.T_rune3, types.T_rune4} {
		for to, rule := range fixedCanImplicitCastRule[types.T_char].toList {
			if rule.canCast {
				addFixedImplicitTypeCastRule(from, types.T(to), max(rule.preferLevel, 2))
			}
		}
		addFixedImplicitTypeCastRule(from, types.T_varchar, 1)
		addFixedImplicitTypeCastRule(from, types.T_char, 2)
	}
	// bf16, float16, float8 and float4 have no function overloads of their own: they widen
	// to float32 (exact), then float64, then follow float32's integer and string targets.
	for _, from := range []types.T{types.T_bf16, types.T_float16, types.T_float8, types.T_float4} {
		addFixedImplicitTypeCastRule(from, types.T_float32, 1)
		addFixedImplicitTypeCastRule(from, types.T_float64, 2)
		for _, to := range []types.T{
			types.T_int8, types.T_int16, types.T_int32, types.T_int64,
			types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
			types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_blob, types.T_text,
		} {
			addFixedImplicitTypeCastRule(from, to, 3)
		}
	}
}

type tarTypes struct {
	cast  bool
	left  types.T
	right types.T
}

type implicitTypeCastRule struct {
	from   types.T
	toList [300]struct {
		canCast     bool
		preferLevel int // 1 is the highest prefer level.
	}
}

func addFixedBinaryCastRule1(sourceLeft, sourceRight types.T, targetLeft, targetRight types.T) {
	fixedBinaryCastRule1[sourceLeft][sourceRight] = tarTypes{
		cast:  true,
		left:  targetLeft,
		right: targetRight,
	}
}

func addFixedBinaryCastRule2(sourceLeft, sourceRight types.T, targetLeft, targetRight types.T) {
	fixedBinaryCastRule2[sourceLeft][sourceRight] = tarTypes{
		cast:  true,
		left:  targetLeft,
		right: targetRight,
	}
}

func addFixedImplicitTypeCastRule(fromType types.T, toType types.T, preferLevel int) {
	fixedCanImplicitCastRule[fromType].from = fromType
	fixedCanImplicitCastRule[fromType].toList[toType].canCast = true
	fixedCanImplicitCastRule[fromType].toList[toType].preferLevel = preferLevel
}

// Strings must reach their function before calendar conversion can erase zero
// components. Restrict non-string inputs to released overloads so numeric and
// typed temporal coercion does not change when adding the string signatures.
func incompleteCalendarTypeMatch(overloads []overload, inputs []types.Type, legacy int, positions ...int) checkResult {
	for _, position := range positions {
		if position < len(inputs) && (inputs[position].Oid.IsMySQLString() || inputs[position].Oid == types.T_any) {
			r := fixedTypeMatch(overloads[legacy:], inputs)
			if r.status == succeedMatched || r.status == succeedWithCast {
				r.idx += legacy
			}
			return r
		}
	}
	return fixedTypeMatch(overloads[:legacy], inputs)
}
func incompleteDateFormatTypeMatch(o []overload, i []types.Type) checkResult {
	return incompleteCalendarTypeMatch(o, i, 2, 0)
}
func incompleteToDaysTypeMatch(o []overload, i []types.Type) checkResult {
	return incompleteCalendarTypeMatch(o, i, 1, 0)
}
func incompleteToSecondsTypeMatch(o []overload, i []types.Type) checkResult {
	return incompleteCalendarTypeMatch(o, i, 1, 0)
}
func incompleteDayofweekTypeMatch(o []overload, i []types.Type) checkResult {
	return incompleteCalendarTypeMatch(o, i, 3, 0)
}
func incompleteWeekTypeMatch(o []overload, i []types.Type) checkResult {
	return incompleteCalendarTypeMatch(o, i, 4, 0)
}
func incompleteDatediffTypeMatch(o []overload, i []types.Type) checkResult {
	if len(i) != 2 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	raw := func(t types.T) bool { return t.IsMySQLString() || t == types.T_any }
	a, b := raw(i[0].Oid), raw(i[1].Oid)
	selected := 0
	if a && b {
		selected = 1
	} else if a {
		selected = 2
	} else if b {
		selected = 3
	}
	return fixedTypeMatchOnly(o, i, selected)
}
