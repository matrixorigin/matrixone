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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// SQLUDFGuardID is an internal two-argument CASE. Ordinary SQL CASE
// expressions always resolve to overload 0.
const SQLUDFGuardID int64 = CASE<<32 | 1

func multiplyNeedsWideDecimal(typ types.Type) bool {
	return typ.Oid == types.T_int64 || typ.Oid == types.T_uint64 ||
		(typ.Oid == types.T_bit && (typ.Width <= 0 || typ.Width > 59))
}

func comparisonTypeCastRule(left, right types.Type) (bool, types.Type, types.Type) {
	if isDatetimeTimestampComparison(left, right) {
		return false, left, right
	}
	// MySQL compares an ENUM ordinal with DECIMAL through DOUBLE. This is
	// separate from explicit integer casts and from arithmetic result typing.
	if (left.Oid == types.T_enum && right.Oid.IsDecimal()) ||
		(right.Oid == types.T_enum && left.Oid.IsDecimal()) {
		return true, types.T_float64.ToType(), types.T_float64.ToType()
	}
	hasCast, castLeft, castRight := fixedTypeCastRule1(left, right)
	if castLeft.Oid.IsDecimal() && castRight.Oid.IsDecimal() &&
		(!integerDecimalTargetHoldsDomain(left, castLeft) || !integerDecimalTargetHoldsDomain(right, castRight)) {
		// Integer -> DECIMAL casts enforce the target width (#30367, #34559).
		// A synthesized comparison target that cannot hold an integer
		// operand's domain (e.g. BIGINT/TIME as DECIMAL64(18,0)) is replaced
		// by one common domain holding both operands. Sufficient targets keep
		// their width and scale.
		if target, ok := decimalComparisonTarget([]types.Type{castLeft, castRight}, []types.Type{left, right}); ok {
			return true, target, target
		}
	}
	return hasCast, castLeft, castRight
}

// integerDecimalTargetHoldsDomain reports whether a synthesized DECIMAL
// target can represent every value of an integer-family source, including
// BIT(n). Non-integer sources and zero-width (undeclared precision) targets
// always qualify.
func integerDecimalTargetHoldsDomain(source, target types.Type) bool {
	digits, ok := IntegerDecimalDigits(source)
	return !ok || target.Width <= 0 || digits <= target.Width-target.Scale
}

func hasDecimalComparisonIntegerSource(inputs []types.Type) bool {
	for _, input := range inputs {
		if _, ok := IntegerDecimalDigits(input); ok {
			return true
		}
	}
	return false
}

func isDatetimeTimestampComparison(left, right types.Type) bool {
	return left.Oid == types.T_datetime && right.Oid == types.T_timestamp ||
		left.Oid == types.T_timestamp && right.Oid == types.T_datetime
}

// TemporalComparisonOverload is used for freshly bound mixed DATETIME/TIMESTAMP
// and temporal/text comparisons. Released plans use slot 0. Main uses slot 1
// for collation.
const TemporalComparisonOverload = 2

func temporalComparisonOverload(run executeLogicOfOverload) overload {
	return fixedOverload(TemporalComparisonOverload, nil, types.T_bool, run)
}

func isTemporalComparisonFunction(id int32) bool {
	switch id {
	case EQUAL, NULL_SAFE_EQUAL, NOT_EQUAL, GREAT_THAN, GREAT_EQUAL, LESS_THAN, LESS_EQUAL, BETWEEN:
		return true
	}
	return false
}

func IsFullPrecisionTemporalComparison(id int64) bool {
	fid, slot := DecodeOverloadID(id)
	return slot == TemporalComparisonOverload && isTemporalComparisonFunction(fid)
}

func temporalComparisonTypes(inputs []types.Type) bool {
	hasDatetime, hasTimestamp := false, false
	for _, typ := range inputs {
		switch typ.Oid {
		case types.T_datetime:
			hasDatetime = true
		case types.T_timestamp:
			hasTimestamp = true
		default:
			return false
		}
	}
	return hasDatetime && hasTimestamp
}

// decimalComparisonTarget derives a physical domain that can hold every
// integral digit and the greatest fractional scale of its operands.
func decimalComparisonTarget(targets, inputs []types.Type) (types.Type, bool) {
	target := targets[0]
	sources := make([]types.Type, len(inputs))
	for i, input := range inputs {
		if targets[i].Oid.TypeLen() > target.Oid.TypeLen() {
			target = targets[i]
		}
		_, integer := IntegerDecimalDigits(input)
		if input.Oid.IsDecimal() || integer {
			sources[i] = input
			if input.Oid.IsDecimal() && input.Width <= 0 {
				sources[i].Width = input.Oid.ToType().Width
			}
		} else {
			sources[i] = targets[i]
		}
	}
	ok := setSafeDecimalWidthAndScaleFromSource(&target, sources)
	return target, ok
}

func nullSafeEqualityTypeCheck(overloads []overload, inputs []types.Type) checkResult {
	// UPDATE compares the stored WKB, so both operands must use the same
	// coordinate width. Ordinary spatial comparisons have separate semantics.
	if len(inputs) == 2 {
		g, other := inputs[0], inputs[1]
		if g.Oid == types.T_any {
			g, other = other, g
		}
		if g.Oid == types.T_geometry || g.Oid == types.T_geometry32 {
			if other.Oid == types.T_any {
				// Give a literal NULL its peer's WKB width and SRID metadata.
				return newCheckResultWithCast(0, []types.Type{g, g})
			}
			if other.Oid == g.Oid {
				return newCheckResultWithSuccess(0)
			}
		}
	}
	return equalityTypeCheck(overloads, inputs)
}

// equalityTypeCheck keeps equality and null-safe equality in a common physical
// domain. Raising only scale can overflow the old coefficient representation.
func equalityTypeCheck(_ []overload, inputs []types.Type) checkResult {
	if len(inputs) != 2 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	hasCast, left, right := comparisonTypeCastRule(inputs[0], inputs[1])
	if !equalAndNotEqualOperatorSupports(left, right) {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	targets := []types.Type{left, right}
	if left.Oid.IsDecimal() && right.Oid.IsDecimal() &&
		(hasCast || left.Oid != right.Oid || left.Scale != right.Scale) {
		target, ok := decimalComparisonTarget(targets, inputs)
		if !ok {
			// Match main's checked-cast boundary when the full common domain
			// cannot fit any fixed decimal type.
			target = types.New(types.T_decimal256, types.T_decimal256.ToType().Width, max(left.Scale, right.Scale))
		}
		return newCheckResultWithCast(0, []types.Type{target, target})
	}
	if hasCast {
		return newCheckResultWithCast(0, targets)
	}
	return newCheckResultWithSuccess(0)
}

// Reserve the first six LIKE signatures for released plans. Bind new
// expressions to distinct overload IDs without changing the SQL function ID.
func makeLikeOperator() FuncNew {
	makeOverloads := func(newOp func() executeLogicOfOverload) []overload {
		overloads := make([]overload, 0, 6)
		for _, withEscape := range []bool{false, true} {
			for _, oid := range []types.T{types.T_char, types.T_varchar, types.T_text} {
				args := []types.T{oid, oid}
				if withEscape {
					args = append(args, types.T_varchar)
				}
				overloads = append(overloads, overload{
					overloadId: len(overloads),
					args:       args,
					retType:    func([]types.Type) types.Type { return types.T_bool.ToType() },
					newOp:      newOp,
				})
			}
		}
		return overloads
	}
	return versionedBuiltin(FuncNew{
		functionId: LIKE,
		class:      plan.Function_STRICT,
		layout:     BINARY_LOGICAL_OPERATOR,
		Overloads:  makeOverloads(func() executeLogicOfOverload { return newOpBuiltInRegexp().legacyLikeFn }),
	}, makeOverloads(func() executeLogicOfOverload { return newOpBuiltInRegexp().likeFn }))
}

func bitwiseResult(parameters []types.Type) types.Type {
	return bitwiseBinaryScalarResultType(parameters[0])
}

// Plans encode positions, so append new entries only. Keep the legacy
// IDs (including both uses of 24) and the different enum slots.
// Bind concrete method values in the factories to avoid capturing a
// generic dictionary in every query's executor.
func membershipOperator(id int) FuncNew {
	class := plan.Function_STRICT
	overloads := make([]overload, 0, 29)
	add := func(legacyID int, oid types.T, in, notIn func() executeLogicOfOverload) {
		factory := in
		if id == NOT_IN {
			factory = notIn
		}
		overloads = append(overloads, overload{
			overloadId: legacyID, args: []types.T{oid, oid},
			retType: fixedResult(types.T_bool), newOp: factory,
		})
	}
	addString := func(legacyID int, oid types.T) {
		add(legacyID, oid,
			func() executeLogicOfOverload { return newOpOperatorStrIn().operatorIn },
			func() executeLogicOfOverload { return newOpOperatorStrIn().operatorNotIn },
		)
	}
	add(0, types.T_uint8,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[uint8]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[uint8]().operatorNotIn },
	)
	add(1, types.T_uint16,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[uint16]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[uint16]().operatorNotIn },
	)
	add(2, types.T_uint32,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[uint32]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[uint32]().operatorNotIn },
	)
	add(3, types.T_uint64,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[uint64]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[uint64]().operatorNotIn },
	)
	add(4, types.T_int8,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[int8]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[int8]().operatorNotIn },
	)
	add(5, types.T_int16,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[int16]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[int16]().operatorNotIn },
	)
	add(6, types.T_int32,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[int32]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[int32]().operatorNotIn },
	)
	add(7, types.T_int64,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[int64]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[int64]().operatorNotIn },
	)
	add(8, types.T_float32,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[float32]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[float32]().operatorNotIn },
	)
	add(9, types.T_float64,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[float64]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[float64]().operatorNotIn },
	)
	add(10, types.T_decimal64,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Decimal64]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Decimal64]().operatorNotIn },
	)
	add(11, types.T_decimal128,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Decimal128]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Decimal128]().operatorNotIn },
	)
	add(100, types.T_decimal256,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Decimal256]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Decimal256]().operatorNotIn },
	)
	addString(12, types.T_varchar)
	addString(13, types.T_char)
	add(14, types.T_date,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Date]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Date]().operatorNotIn },
	)
	add(15, types.T_datetime,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Datetime]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Datetime]().operatorNotIn },
	)
	add(16, types.T_bool,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[bool]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[bool]().operatorNotIn },
	)
	add(17, types.T_timestamp,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Timestamp]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Timestamp]().operatorNotIn },
	)
	addString(18, types.T_blob)
	add(19, types.T_uuid,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Uuid]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Uuid]().operatorNotIn },
	)
	addString(20, types.T_text)
	add(21, types.T_time,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Time]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Time]().operatorNotIn },
	)
	addString(22, types.T_binary)
	addString(23, types.T_varbinary)
	add(24, types.T_year,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.MoYear]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.MoYear]().operatorNotIn },
	)
	if id == IN {
		class |= plan.Function_ZONEMAPPABLE
		addString(24, types.T_array_float32)
		addString(25, types.T_array_float64)
	}
	add(101, types.T_enum,
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Enum]().operatorIn },
		func() executeLogicOfOverload { return newOpOperatorFixedIn[types.Enum]().operatorNotIn },
	)
	return FuncNew{
		functionId: id, class: class, layout: IN_PREDICATE,
		checkFn: fixedDirectlyTypeMatch, Overloads: overloads,
	}
}

var supportedOperators = []FuncNew{
	// operator `=`
	// return true if a = b, return false if a != b, return null if one of a and b is null
	{
		functionId: EQUAL,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     COMPARISON_OPERATOR,
		checkFn:    equalityTypeCheck,

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, equalFn),
			{}, // Slot 1 is reserved on main.
			temporalComparisonOverload(fullPrecisionTemporalComparison(equalFn, func(a, b types.Timestamp) bool { return a == b })),
		},
	},

	// operator `<=>`
	// return true if a = b, return false if a != b, handle nulls as values
	{
		functionId: NULL_SAFE_EQUAL,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     COMPARISON_OPERATOR,
		checkFn:    nullSafeEqualityTypeCheck,

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, nullSafeEqualFn),
			{}, // Slot 1 is reserved on main.
			temporalComparisonOverload(fullPrecisionTemporalNullSafeEqual),
		},
	},

	// operator `>`
	// return a > b, if any one of a and b is null, return null.
	{
		functionId: GREAT_THAN,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     COMPARISON_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if jsonOrderingWithStringNotSupported(inputs) {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				has, t1, t2 := comparisonTypeCastRule(inputs[0], inputs[1])
				if has {
					if otherCompareOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if otherCompareOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, greatThanFn),
			{}, // Slot 1 is reserved on main.
			temporalComparisonOverload(fullPrecisionTemporalComparison(greatThanFn, func(a, b types.Timestamp) bool { return a > b })),
		},
	},

	// operator `>=`
	// return a >= b, if any one of a and b is null, return null.
	{
		functionId: GREAT_EQUAL,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     COMPARISON_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if jsonOrderingWithStringNotSupported(inputs) {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				has, t1, t2 := comparisonTypeCastRule(inputs[0], inputs[1])
				if has {
					if otherCompareOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if otherCompareOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, greatEqualFn),
			{}, // Slot 1 is reserved on main.
			temporalComparisonOverload(fullPrecisionTemporalComparison(greatEqualFn, func(a, b types.Timestamp) bool { return a >= b })),
		},
	},

	// operator `<`
	// return a < b, if any one of a and b is null, return null.
	{
		functionId: LESS_THAN,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     COMPARISON_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if jsonOrderingWithStringNotSupported(inputs) {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				has, t1, t2 := comparisonTypeCastRule(inputs[0], inputs[1])
				if has {
					if otherCompareOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if otherCompareOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, lessThanFn),
			{}, // Slot 1 is reserved on main.
			temporalComparisonOverload(fullPrecisionTemporalComparison(lessThanFn, func(a, b types.Timestamp) bool { return a < b })),
		},
	},

	// operator `<=`
	// return a <= b, if any one of a and b is null, return null.
	{
		functionId: LESS_EQUAL,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     COMPARISON_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if jsonOrderingWithStringNotSupported(inputs) {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				has, t1, t2 := comparisonTypeCastRule(inputs[0], inputs[1])
				if has {
					if otherCompareOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if otherCompareOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, lessEqualFn),
			{}, // Slot 1 is reserved on main.
			temporalComparisonOverload(fullPrecisionTemporalComparison(lessEqualFn, func(a, b types.Timestamp) bool { return a <= b })),
		},
	},

	// operator `between`
	{
		functionId: BETWEEN,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     BETWEEN_AND_EXPRESSION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 3 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			if jsonOrderingWithStringNotSupported([]types.Type{inputs[0], inputs[1]}) ||
				jsonOrderingWithStringNotSupported([]types.Type{inputs[0], inputs[2]}) {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}

			has0, t01, t1 := comparisonTypeCastRule(inputs[0], inputs[1])
			has1, t02, t2 := comparisonTypeCastRule(inputs[0], inputs[2])
			if t01.Oid != t02.Oid {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}

			if t01.Oid == types.T_decimal64 || t01.Oid == types.T_decimal128 || t01.Oid == types.T_decimal256 {
				if t01.Scale != t1.Scale || t02.Scale != t2.Scale {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				// betweenImpl compares raw coefficients. A widened integer
				// comparison domain is derived per pair, so it must not leave
				// the two pairs with different scales.
				if t01.Scale != t02.Scale && hasDecimalComparisonIntegerSource(inputs) {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
			}

			if has0 || has1 {
				if otherCompareOperatorSupports(t01, t1) && otherCompareOperatorSupports(t01, t2) {
					return newCheckResultWithCast(0, []types.Type{t01, t1, t2})
				}
			} else {
				if otherCompareOperatorSupports(t01, t1) && otherCompareOperatorSupports(t01, t2) {
					return newCheckResultWithSuccess(0)
				}
			}

			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, betweenImpl),
			{}, // Slot 1 is reserved on main.
			temporalComparisonOverload(fullPrecisionTemporalBetween),
		},
	},

	// operator `!=`
	// return a != b, if any one of a and b is null, return null.
	{
		functionId: NOT_EQUAL,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				has, t1, t2 := comparisonTypeCastRule(inputs[0], inputs[1])
				if has {
					if equalAndNotEqualOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if equalAndNotEqualOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, notEqualFn),
			{}, // Slot 1 is reserved on main.
			temporalComparisonOverload(fullPrecisionTemporalComparison(notEqualFn, func(a, b types.Timestamp) bool { return a != b })),
		},
	},

	// operator `not`
	{
		functionId: NOT,
		class:      plan.Function_STRICT,
		layout:     UNARY_LOGICAL_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool}, types.T_bool, notFn),
		},
	},

	// operator `and`
	{
		functionId: AND,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     MULTIARY_LOGICAL_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			cost := 0
			for _, source := range inputs {
				if source.Oid != types.T_bool {
					can, _ := fixedImplicitTypeCast(source, types.T_bool)
					if !can {
						return newCheckResultWithFailure(failedFunctionParametersWrong)
					}
					cost++
				}
			}

			if cost == 0 {
				return newCheckResultWithSuccess(0)
			} else {
				castTypes := make([]types.Type, len(inputs))
				boolType := types.T_bool.ToType()
				for i := range castTypes {
					castTypes[i] = boolType
				}
				return newCheckResultWithCast(0, castTypes)
			}
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, opMultiAnd),
		},
	},

	// operator `or`
	{
		functionId: OR,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     MULTIARY_LOGICAL_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			cost := 0
			for _, source := range inputs {
				if source.Oid != types.T_bool {
					can, _ := fixedImplicitTypeCast(source, types.T_bool)
					if !can {
						return newCheckResultWithFailure(failedFunctionParametersWrong)
					}
					cost++
				}
			}

			if cost == 0 {
				return newCheckResultWithSuccess(0)
			} else {
				castTypes := make([]types.Type, len(inputs))
				boolType := types.T_bool.ToType()
				for i := range castTypes {
					castTypes[i] = boolType
				}
				return newCheckResultWithCast(0, castTypes)
			}
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, opMultiOr),
		},
	},

	// operator `xor`
	{
		functionId: XOR,
		class:      plan.Function_STRICT,
		layout:     BINARY_LOGICAL_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool, types.T_bool}, types.T_bool, xorFn),
		},
	},

	// operator `like`
	makeLikeOperator(),

	// operator `in`
	membershipOperator(IN),

	// operator `not in`
	membershipOperator(NOT_IN),

	// operator `+`
	// return a + b, return null if any of a and b is null.
	{
		functionId: PLUS,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     BINARY_ARITHMETIC_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if isMixedUnsignedInteger(inputs[0], inputs[1]) {
					return newCheckResultWithCast(2, integerDomainOperands(inputs))
				}
				has, t1, t2 := addSubTypeCastRule(inputs[0], inputs[1])
				if has {
					if plusOperatorSupportsVectorScalar(t1, t2) {
						return newCheckResultWithCast(1, []types.Type{t1, t2})
					} else if plusOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if plusOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					if parameters[0].Oid.IsDecimal() {
						return decimalAddSubResultType(parameters[0], parameters[1])
					}
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload { return plusFn },
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					// (Vector + Scalar) or (Scalar + Vector) => Vector
					if parameters[0].Oid.IsArrayRelate() {
						return parameters[0]
					} else {
						return parameters[1]
					}
				},
				newOp: func() executeLogicOfOverload {
					return plusFnVectorScalar
				},
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_uint64, 64, -1)
				},
				newOp: func() executeLogicOfOverload { return mixedUnsignedPlusFn },
			},
		},
	},

	// operator `-`
	// return a - b, return null if any of a and b is null.
	{
		functionId: MINUS,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     BINARY_ARITHMETIC_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if isMixedUnsignedInteger(inputs[0], inputs[1]) {
					return newCheckResultWithCast(2, integerDomainOperands(inputs))
				}
				has, t1, t2 := addSubTypeCastRule(inputs[0], inputs[1])
				if has {
					if minusOperatorSupportsVectorScalar(t1, t2) {
						return newCheckResultWithCast(1, []types.Type{t1, t2})
					} else if minusOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if minusOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					if parameters[0].Oid.IsDecimal() {
						return decimalAddSubResultType(parameters[0], parameters[1])
					}
					if parameters[0].Oid == types.T_date || parameters[0].Oid == types.T_datetime || parameters[0].Oid == types.T_year {
						return types.T_int64.ToType()
					}
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload { return minusFn },
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					// (Vector - Scalar) => Vector
					return parameters[0]

				},
				newOp: func() executeLogicOfOverload {
					return minusFnVectorScalar
				},
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_uint64, 64, -1)
				},
				newOp: func() executeLogicOfOverload { return mixedUnsignedMinusFn },
			},
			{
				overloadId: 3,
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_int64, 64, -1)
				},
				newOp: func() executeLogicOfOverload { return signedUnsignedMinusFn },
			},
		},
	},

	// operator `*`
	// return a * b. return null if any of parameters is null.
	{
		functionId: MULTI,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     BINARY_ARITHMETIC_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if isMixedUnsignedInteger(inputs[0], inputs[1]) {
					return newCheckResultWithCast(2, integerDomainOperands(inputs))
				}
				has, t1, t2 := arithmeticTypeCastRule1(inputs[0], inputs[1])
				if has {
					// Multiply-specific: when coercion promotes intN×D64 to
					// D128×D128, downgrade to D64×D64. The d64Mul kernel produces
					// D128 output so overflow is impossible, and it's ~4× faster
					// than d128Mul (1 vs 4 hardware MUL instructions).
					// A signed/unsigned BIGINT or BIT(60..64) needs
					// more than 18 decimal digits. BIT(59) still fits.
					if t1.Oid == types.T_decimal128 && t2.Oid == types.T_decimal128 {
						i0, i1 := inputs[0].Oid, inputs[1].Oid
						hasD64 := i0 == types.T_decimal64 || i1 == types.T_decimal64
						noD128 := i0 != types.T_decimal128 && i1 != types.T_decimal128
						noWideInt := !multiplyNeedsWideDecimal(inputs[0]) && !multiplyNeedsWideDecimal(inputs[1])
						if hasD64 && noD128 && noWideInt {
							t1 = types.T_decimal64.ToType()
							t2 = types.T_decimal64.ToType()
							SetTargetScaleFromSource(&inputs[0], &t1)
							SetTargetScaleFromSource(&inputs[1], &t2)
						}
					}
					if multiOperatorSupportsVectorScalar(t1, t2) {
						return newCheckResultWithCast(1, []types.Type{t1, t2})
					} else if multiOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if multiOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					if parameters[0].Oid.IsDecimal() {
						return decimalMulResultType(parameters[0], parameters[1])
					}
					if parameters[0].Oid == types.T_year {
						return types.T_int64.ToType()
					}
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload { return multiFn },
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					// (Vector * Scalar) or (Scalar * Vector) => Vector
					if parameters[0].Oid.IsArrayRelate() {
						return parameters[0]
					} else {
						return parameters[1]
					}
				},
				newOp: func() executeLogicOfOverload {
					return multiFnVectorScalar
				},
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_uint64, 64, -1)
				},
				newOp: func() executeLogicOfOverload { return mixedUnsignedMultiFn },
			},
		},
	},

	// operator `/`
	// return a / b if b was not zero. return null if any of a and b is null.
	{
		functionId: DIV,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     BINARY_ARITHMETIC_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				has, t1, t2 := arithmeticTypeCastRule2(inputs[0], inputs[1])
				if has {
					if divOperatorSupportsVectorScalar(t1, t2) {
						return newCheckResultWithCast(1, []types.Type{t1, t2})
					} else if divOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if divOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					if parameters[0].Oid == types.T_decimal256 || parameters[1].Oid == types.T_decimal256 {
						scale := int32(12)
						scale1 := parameters[0].Scale
						if scale > scale1+6 {
							scale = scale1 + 6
						}
						if scale < scale1 {
							scale = scale1
						}
						return types.New(types.T_decimal256, 65, scale)
					}
					if parameters[0].Oid.IsDecimal() {
						scale := int32(12)
						scale1 := parameters[0].Scale
						if scale1 > scale {
							scale = scale1
						}
						if scale1+6 < scale {
							scale = scale1 + 6
						}
						return types.New(types.T_decimal128, 38, scale)
					}
					if parameters[0].Oid == types.T_year {
						return types.T_float64.ToType()
					}
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload { return divFn },
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					// Vector / Scalar => Vector
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return divFnVectorScalar

				},
			},
			typedOverload(QueryPublicationDivideOverload, nil, ReturnFirstArgType, queryPublicationDivide),
			typedOverload(WorkingDivideOverload, nil, ReturnFirstArgType, workingDivide),
		},
	},

	{
		functionId: DECIMAL_DIV_SCALE,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		Overloads:  []overload{fixedOverload(0, []types.T{types.T_int64, types.T_int64, types.T_int64}, types.T_int64, decimalDivScale)},
	},

	// operator `div`
	// return integer part of a / b if b was not zero.
	// return null if any of parameters was null.
	{
		functionId: INTEGER_DIV,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     BINARY_ARITHMETIC_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				// First check if types directly support DIV
				if integerDivOperatorSupports(inputs[0], inputs[1]) {
					return newCheckResultWithSuccess(0)
				}
				// Then check with type casting
				has, t1, t2 := arithmeticTypeCastRule2(inputs[0], inputs[1])
				if has && integerDivOperatorSupports(t1, t2) {
					return newCheckResultWithCast(0, []types.Type{t1, t2})
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_int64, integerDivFn),
			fixedOverload(DecimalIntegerDivUnsignedOverload, nil, types.T_uint64, decimalIntegerDivUnsignedFn),
			fixedOverload(QueryPublicationIntegerDivideOverload, nil, types.T_int64, queryPublicationIntegerDivide),
		},
	},

	// operator `mod`
	{
		functionId: MOD,
		class:      plan.Function_STRICT,
		layout:     BINARY_ARITHMETIC_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				has, t1, t2 := arithmeticTypeCastRule1(inputs[0], inputs[1])
				if has {
					if modOperatorSupports(t1, t2) {
						return newCheckResultWithCast(0, []types.Type{t1, t2})
					}
				} else {
					if modOperatorSupports(inputs[0], inputs[1]) {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					typ := parameters[0]
					if typ.Oid.IsDecimal() {
						if typ.Scale < parameters[1].Scale {
							typ.Scale = parameters[1].Scale
						}
					}
					return typ
				},
				newOp: func() executeLogicOfOverload { return modFn },
			},
		},
	},

	// SQL NULLIF is expanded by the binder. Frozen publisher arithmetic
	// uses this single-input overload to replace a numeric zero with NULL.
	{
		functionId: NULLIF,
		layout:     STANDARD_FUNCTION,
		Overloads:  []overload{typedOverload(0, nil, ReturnFirstArgType, queryPublicationNullIfZero)},
	},

	// operator `unary_plus`
	// e.g : select +a;
	{
		functionId: UNARY_PLUS,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     UNARY_ARITHMETIC_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			typedOverload(0, []types.T{types.T_uint8}, ReturnFirstArgType, operatorUnaryPlus[uint8]),
			typedOverload(1, []types.T{types.T_uint16}, ReturnFirstArgType, operatorUnaryPlus[uint16]),
			typedOverload(2, []types.T{types.T_uint32}, ReturnFirstArgType, operatorUnaryPlus[uint32]),
			typedOverload(3, []types.T{types.T_uint64}, ReturnFirstArgType, operatorUnaryPlus[uint64]),
			typedOverload(4, []types.T{types.T_int8}, ReturnFirstArgType, operatorUnaryPlus[int8]),
			typedOverload(5, []types.T{types.T_int16}, ReturnFirstArgType, operatorUnaryPlus[int16]),
			typedOverload(6, []types.T{types.T_int32}, ReturnFirstArgType, operatorUnaryPlus[int32]),
			typedOverload(7, []types.T{types.T_int64}, ReturnFirstArgType, operatorUnaryPlus[int64]),
			typedOverload(8, []types.T{types.T_float32}, ReturnFirstArgType, operatorUnaryPlus[float32]),
			typedOverload(9, []types.T{types.T_float64}, ReturnFirstArgType, operatorUnaryPlus[float64]),
			typedOverload(10, []types.T{types.T_decimal64}, ReturnFirstArgType, operatorUnaryPlus[types.Decimal64]),
			typedOverload(10, []types.T{types.T_decimal128}, ReturnFirstArgType, operatorUnaryPlus[types.Decimal128]),
			typedOverload(100, []types.T{types.T_decimal256}, ReturnFirstArgType, operatorUnaryPlus[types.Decimal256]),
		},
	},

	// operator `unary_minus`
	// e.g : select -a;
	{
		functionId: UNARY_MINUS,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     UNARY_ARITHMETIC_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			typedOverload(0, []types.T{types.T_int8}, ReturnFirstArgType, operatorUnaryMinus[int8]),
			typedOverload(1, []types.T{types.T_int16}, ReturnFirstArgType, operatorUnaryMinus[int16]),
			typedOverload(2, []types.T{types.T_int32}, ReturnFirstArgType, operatorUnaryMinus[int32]),
			typedOverload(3, []types.T{types.T_int64}, ReturnFirstArgType, operatorUnaryMinus[int64]),
			typedOverload(4, []types.T{types.T_float32}, ReturnFirstArgType, operatorUnaryMinus[float32]),
			typedOverload(5, []types.T{types.T_float64}, ReturnFirstArgType, operatorUnaryMinus[float64]),
			typedOverload(6, []types.T{types.T_decimal64}, ReturnFirstArgType, operatorUnaryMinusDecimal64),
			typedOverload(7, []types.T{types.T_decimal128}, ReturnFirstArgType, operatorUnaryMinusDecimal128),
			typedOverload(100, []types.T{types.T_decimal256}, ReturnFirstArgType, operatorUnaryMinusDecimal256),
		},
	},

	// operator `unary_tilde`
	{
		functionId: UNARY_TILDE,
		class:      plan.Function_STRICT,
		layout:     UNARY_ARITHMETIC_OPERATOR,
		checkFn:    unaryTildeTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_int8}, types.T_uint64, operatorUnaryTilde[int8]),
			fixedOverload(1, []types.T{types.T_int16}, types.T_uint64, operatorUnaryTilde[int16]),
			fixedOverload(2, []types.T{types.T_int32}, types.T_uint64, operatorUnaryTilde[int32]),
			fixedOverload(3, []types.T{types.T_int64}, types.T_uint64, operatorUnaryTilde[int64]),
			fixedOverload(4, []types.T{types.T_uint8}, types.T_uint64, operatorUnaryTilde[uint8]),
			fixedOverload(5, []types.T{types.T_uint16}, types.T_uint64, operatorUnaryTilde[uint16]),
			fixedOverload(6, []types.T{types.T_uint32}, types.T_uint64, operatorUnaryTilde[uint32]),
			fixedOverload(7, []types.T{types.T_uint64}, types.T_uint64, operatorUnaryTilde[uint64]),
			typedOverload(8, []types.T{types.T_binary}, bitwiseResult, operatorOpBitwiseBinaryNotFn),
			typedOverload(9, []types.T{types.T_varbinary}, bitwiseResult, operatorOpBitwiseBinaryNotFn),
			typedOverload(10, []types.T{types.T_blob}, bitwiseResult, operatorOpBitwiseBinaryNotFn),
		},
	},

	// operator `case X then Y case X1 then Y1 ... (else Z)`
	{
		functionId: CASE,
		class:      plan.Function_NONE,
		layout:     CASE_WHEN_EXPRESSION,
		checkFn:    caseCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return caseFn },
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return sqlUDFGuard },
			},
		},
	},

	// operator `coalesce`
	{
		functionId: COALESCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    coalesceCheck,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, CoalesceStr),
			fixedOverload(1, []types.T{types.T_char}, types.T_char, CoalesceStr),
			fixedOverload(2, []types.T{types.T_int8}, types.T_int8, CoalesceGeneral[int8]),
			fixedOverload(3, []types.T{types.T_int16}, types.T_int16, CoalesceGeneral[int16]),
			fixedOverload(4, []types.T{types.T_int32}, types.T_int32, CoalesceGeneral[int32]),
			fixedOverload(5, []types.T{types.T_int64}, types.T_int64, CoalesceGeneral[int64]),
			fixedOverload(6, []types.T{types.T_uint8}, types.T_uint8, CoalesceGeneral[uint8]),
			fixedOverload(7, []types.T{types.T_uint16}, types.T_uint16, CoalesceGeneral[uint16]), fixedOverload(8, []types.T{types.T_uint32}, types.T_uint32, CoalesceGeneral[uint32]),
			fixedOverload(9, []types.T{types.T_uint64}, types.T_uint64, CoalesceGeneral[uint64]),
			fixedOverload(10, []types.T{types.T_float32}, types.T_float32, CoalesceGeneral[float32]),
			fixedOverload(11, []types.T{types.T_float64}, types.T_float64, CoalesceGeneral[float64]),
			fixedOverload(12, []types.T{types.T_bool}, types.T_bool, CoalesceGeneral[bool]),
			{
				overloadId: 13,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					ret := parameters[0]
					setMaxScaleFromSource(&ret, parameters)
					return ret
				},
				newOp: func() executeLogicOfOverload { return CoalesceGeneral[types.Datetime] },
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					ret := types.T_timestamp.ToType()
					setMaxScaleFromSource(&ret, parameters)
					return ret
				},
				newOp: func() executeLogicOfOverload { return CoalesceGeneral[types.Timestamp] },
			},
			typedOverload(15, []types.T{types.T_decimal64}, ReturnFirstArgType, CoalesceGeneral[types.Decimal64]),
			typedOverload(16, []types.T{types.T_decimal128}, ReturnFirstArgType, CoalesceGeneral[types.Decimal128]),
			typedOverload(100, []types.T{types.T_decimal256}, ReturnFirstArgType, CoalesceGeneral[types.Decimal256]),
			fixedOverload(17, []types.T{types.T_date}, types.T_date, CoalesceGeneral[types.Date]),
			fixedOverload(18, []types.T{types.T_uuid}, types.T_uuid, CoalesceGeneral[types.Uuid]),
			{
				overloadId: 19,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					ret := types.T_time.ToType()
					setMaxScaleFromSource(&ret, parameters)
					return ret
				},
				newOp: func() executeLogicOfOverload { return CoalesceGeneral[types.Time] },
			},
			fixedOverload(20, []types.T{types.T_json}, types.T_json, CoalesceStr),
			fixedOverload(21, []types.T{types.T_blob}, types.T_blob, CoalesceStr),
			fixedOverload(22, []types.T{types.T_text}, types.T_text, CoalesceStr),
			fixedOverload(23, []types.T{types.T_array_float32}, types.T_array_float32, CoalesceStr),
			fixedOverload(24, []types.T{types.T_array_float64}, types.T_array_float64, CoalesceStr),
			fixedOverload(25, []types.T{types.T_array_bf16}, types.T_array_bf16, CoalesceStr),
			fixedOverload(26, []types.T{types.T_array_float16}, types.T_array_float16, CoalesceStr),
			fixedOverload(27, []types.T{types.T_array_int8}, types.T_array_int8, CoalesceStr),
			fixedOverload(28, []types.T{types.T_array_uint8}, types.T_array_uint8, CoalesceStr),
		},
	},

	// operator `cast`
	// TODO: we need to migrate the old code later on.
	{
		functionId: CAST,
		class:      plan.Function_STRICT,
		layout:     CAST_EXPRESSION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			// cast-operator should check param types strictly
			if len(inputs) == 2 {
				if IfTypeCastSupported(inputs[0].Oid, inputs[1].Oid) {
					return newCheckResultWithSuccess(0)
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return NewCast },
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return NewExplicitCast },
			},
			// IDs 2 and 3 are comparison and set-operation casts on main.
			// Leave them unregistered on 4.2 so CAST4 keeps its main identity.
			BitwiseAggregateCastOverload: {
				overloadId: int(BitwiseAggregateCastOverload),
				retType:    func(parameters []types.Type) types.Type { return parameters[1] },
				newOp:      func() executeLogicOfOverload { return newBitwiseAggregateCast },
			},
			ExactDecimalCastOverload: {
				overloadId: int(ExactDecimalCastOverload),
				retType:    func(parameters []types.Type) types.Type { return parameters[1] },
				newOp:      func() executeLogicOfOverload { return exactDecimal256To128 },
			},
			NumericPrefixCastOverload: {
				overloadId: int(NumericPrefixCastOverload),
				retType:    func(parameters []types.Type) types.Type { return parameters[1] },
				newOp:      func() executeLogicOfOverload { return numericPrefixComparisonCast },
			},
			WidenFloatCastOverload: {
				overloadId: int(WidenFloatCastOverload),
				retType:    func(parameters []types.Type) types.Type { return parameters[1] },
				newOp:      func() executeLogicOfOverload { return widenFloatCast },
			},
		},
	},

	// operator `cast_strict`
	{
		functionId: CAST_STRICT,
		class:      plan.Function_STRICT,
		layout:     CAST_EXPRESSION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			// cast_strict is internal assignment conversion. Character targets
			// reject over-width values; temporal targets preserve zero sentinels
			// so the write boundary can apply the statement's SQL-mode policy.
			// FROM_UNIXTIME requests full numeric-token validation only for
			// its text conversion. Ordinary CAST and assignment stay unchanged.
			if len(inputs) == 2 && inputs[1].Oid == types.T_decimal256 {
				switch inputs[0].Oid {
				case types.T_char, types.T_varchar, types.T_text:
					return newCheckResultWithSuccess(0)
				}
			}
			if len(inputs) == 2 && isStrictAssignmentCastTarget(inputs[1].Oid) {
				if IfTypeCastSupported(inputs[0].Oid, inputs[1].Oid) {
					return newCheckResultWithSuccess(0)
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return NewStrictCast },
			},
		},
	},

	// operator `cast_assign`
	// DML assignment uses runtime sql_mode for string widths and YEAR values.
	// The volatile overload prevents constant folding before the mode is known.
	{
		functionId: CAST_ASSIGN,
		class:      plan.Function_STRICT,
		layout:     CAST_EXPRESSION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 || len(inputs) == 3 && inputs[1].Oid.IsInteger() && inputs[2].Oid.IsMySQLString() {
				if IfTypeCastSupported(inputs[0].Oid, inputs[1].Oid) {
					return newCheckResultWithSuccess(0)
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return NewAssignCast },
			},
		},
	},

	// operator `cast_ignore`
	// INSERT/UPDATE IGNORE adjusts invalid assignments and records warnings.
	{
		functionId: CAST_IGNORE,
		class:      plan.Function_STRICT,
		layout:     CAST_EXPRESSION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 || len(inputs) == 3 && inputs[1].Oid.IsInteger() && inputs[2].Oid.IsMySQLString() {
				if IfTypeCastSupported(inputs[0].Oid, inputs[1].Oid) {
					return newCheckResultWithSuccess(0)
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return NewAssignIgnoreCast },
			},
		},
	},

	// operator `bit_cast`
	{
		functionId: BIT_CAST,
		class:      plan.Function_STRICT,
		layout:     CAST_EXPRESSION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				tid := inputs[0].Oid
				if tid == types.T_binary || tid == types.T_varbinary || tid == types.T_blob {
					if inputs[1].IsFixedLen() {
						return newCheckResultWithSuccess(0)
					}
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(paramTypes []types.Type) types.Type {
					return paramTypes[1]
				},
				newOp: func() executeLogicOfOverload { return BitCast },
			},
		},
	},

	// operator `is`
	{
		functionId: IS,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool, types.T_bool}, types.T_bool, operatorOpIs),
		},
	},

	// operator `is not`
	{
		functionId: ISNOT,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool, types.T_bool}, types.T_bool, operatorOpIsNot),
		},
	},

	// operator `is null`
	{
		functionId: ISNULL,
		class:      plan.Function_PRODUCE_NO_NULL | plan.Function_ZONEMAPPABLE,
		layout:     IS_EXPRESSION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, operatorOpIsNull),
		},
	},

	// operator `is not null`
	{
		functionId: ISNOTNULL,
		class:      plan.Function_PRODUCE_NO_NULL | plan.Function_ZONEMAPPABLE,
		layout:     IS_NOT_EXPRESSION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, operatorOpIsNotNull),
		},
	},

	// operator `is true`
	{
		functionId: ISTRUE,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     IS_EXPRESSION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool}, types.T_bool, operatorIsTrue),
		},
	},

	// operator `is not true`
	{
		functionId: ISNOTTRUE,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     IS_NOT_EXPRESSION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool}, types.T_bool, operatorIsNotTrue),
		},
	},

	// operator `is false`
	{
		functionId: ISFALSE,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     IS_EXPRESSION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool}, types.T_bool, operatorIsFalse),
		},
	},

	// operator `is not false`
	{
		functionId: ISNOTFALSE,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     IS_NOT_EXPRESSION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool}, types.T_bool, operatorIsNotFalse),
		},
	},

	// operator `&`
	{
		functionId: OP_BIT_AND,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_int64, types.T_int64}, types.T_uint64, operatorOpBitAndInt64Fn),
			fixedOverload(1, []types.T{types.T_binary, types.T_binary}, types.T_binary, operatorOpBitAndStrFn),
			fixedOverload(2, []types.T{types.T_varbinary, types.T_varbinary}, types.T_varbinary, operatorOpBitAndStrFn),
			fixedOverload(3, []types.T{types.T_uint64, types.T_uint64}, types.T_uint64, operatorOpBitAndUint64Fn),
			fixedOverload(4, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, operatorOpBitAndUint64Int64Fn),
			fixedOverload(5, []types.T{types.T_int64, types.T_uint64}, types.T_uint64, operatorOpBitAndInt64Uint64Fn),
		},
	},

	// operator `|`
	{
		functionId: OP_BIT_OR,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_int64, types.T_int64}, types.T_uint64, operatorOpBitOrInt64Fn),
			fixedOverload(1, []types.T{types.T_binary, types.T_binary}, types.T_binary, operatorOpBitOrStrFn),
			fixedOverload(2, []types.T{types.T_varbinary, types.T_varbinary}, types.T_varbinary, operatorOpBitOrStrFn),
			fixedOverload(3, []types.T{types.T_uint64, types.T_uint64}, types.T_uint64, operatorOpBitOrUint64Fn),
			fixedOverload(4, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, operatorOpBitOrUint64Int64Fn),
			fixedOverload(5, []types.T{types.T_int64, types.T_uint64}, types.T_uint64, operatorOpBitOrInt64Uint64Fn),
		},
	},

	// operator `^`
	{
		functionId: OP_BIT_XOR,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_int64, types.T_int64}, types.T_uint64, operatorOpBitXorInt64Fn),
			fixedOverload(1, []types.T{types.T_binary, types.T_binary}, types.T_binary, operatorOpBitXorStrFn),
			fixedOverload(2, []types.T{types.T_varbinary, types.T_varbinary}, types.T_varbinary, operatorOpBitXorStrFn),
			fixedOverload(3, []types.T{types.T_uint64, types.T_uint64}, types.T_uint64, operatorOpBitXorUint64Fn),
			fixedOverload(4, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, operatorOpBitXorUint64Int64Fn),
			fixedOverload(5, []types.T{types.T_int64, types.T_uint64}, types.T_uint64, operatorOpBitXorInt64Uint64Fn),
		},
	},

	// operator `<<`
	{
		functionId: OP_BIT_SHIFT_LEFT,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    bitShiftTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_int64, types.T_int64}, types.T_uint64, operatorOpBitShiftLeftInt64Fn),
			fixedOverload(1, []types.T{types.T_uint64, types.T_uint64}, types.T_uint64, operatorOpBitShiftLeftUint64Fn),
			fixedOverload(2, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, operatorOpBitShiftLeftUint64Int64Fn),
			fixedOverload(3, []types.T{types.T_int64, types.T_uint64}, types.T_uint64, operatorOpBitShiftLeftInt64Uint64Fn),
			typedOverload(4, []types.T{types.T_binary, types.T_int64}, bitwiseResult, operatorOpBitShiftLeftBinaryInt64Fn),
			typedOverload(5, []types.T{types.T_binary, types.T_uint64}, bitwiseResult, operatorOpBitShiftLeftBinaryUint64Fn),
			typedOverload(6, []types.T{types.T_varbinary, types.T_int64}, bitwiseResult, operatorOpBitShiftLeftBinaryInt64Fn),
			typedOverload(7, []types.T{types.T_varbinary, types.T_uint64}, bitwiseResult, operatorOpBitShiftLeftBinaryUint64Fn),
			typedOverload(8, []types.T{types.T_blob, types.T_int64}, bitwiseResult, operatorOpBitShiftLeftBinaryInt64Fn),
			typedOverload(9, []types.T{types.T_blob, types.T_uint64}, bitwiseResult, operatorOpBitShiftLeftBinaryUint64Fn),
		},
	},

	// operator `>>`
	{
		functionId: OP_BIT_SHIFT_RIGHT,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    bitShiftTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_int64, types.T_int64}, types.T_uint64, operatorOpBitShiftRightInt64Fn),
			fixedOverload(1, []types.T{types.T_uint64, types.T_uint64}, types.T_uint64, operatorOpBitShiftRightUint64Fn),
			fixedOverload(2, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, operatorOpBitShiftRightUint64Int64Fn),
			fixedOverload(3, []types.T{types.T_int64, types.T_uint64}, types.T_uint64, operatorOpBitShiftRightInt64Uint64Fn),
			typedOverload(4, []types.T{types.T_binary, types.T_int64}, bitwiseResult, operatorOpBitShiftRightBinaryInt64Fn),
			typedOverload(5, []types.T{types.T_binary, types.T_uint64}, bitwiseResult, operatorOpBitShiftRightBinaryUint64Fn),
			typedOverload(6, []types.T{types.T_varbinary, types.T_int64}, bitwiseResult, operatorOpBitShiftRightBinaryInt64Fn),
			typedOverload(7, []types.T{types.T_varbinary, types.T_uint64}, bitwiseResult, operatorOpBitShiftRightBinaryUint64Fn),
			typedOverload(8, []types.T{types.T_blob, types.T_int64}, bitwiseResult, operatorOpBitShiftRightBinaryInt64Fn),
			typedOverload(9, []types.T{types.T_blob, types.T_uint64}, bitwiseResult, operatorOpBitShiftRightBinaryUint64Fn),
		},
	},
}

func isStrictAssignmentCastTarget(target types.T) bool {
	switch target {
	case types.T_char, types.T_varchar, types.T_date, types.T_datetime, types.T_timestamp, types.T_year:
		return true
	default:
		return false
	}
}
