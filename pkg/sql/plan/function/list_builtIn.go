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
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/ctl"
	fj "github.com/matrixorigin/matrixone/pkg/sql/plan/function/fault"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func strictBuiltin(id int, overloads ...overload) FuncNew {
	return FuncNew{
		functionId: id, class: plan.Function_STRICT, layout: STANDARD_FUNCTION,
		checkFn: fixedTypeMatch, Overloads: overloads,
	}
}

// All overloads with the same fixed result can share a resolver. Build
// them once, before the catalog, so lookups need no cache or locking.
var defaultResults = func() (results [256]func([]types.Type) types.Type) {
	for oid := range results {
		if typ, ok := types.T(oid).TryToType(); ok {
			results[oid] = func([]types.Type) types.Type { return typ }
		}
	}
	return results
}()

func fixedResult(oid types.T) func([]types.Type) types.Type {
	result := defaultResults[oid]
	if result == nil {
		// A nil resolver denotes an unregistered slot in persisted plans.
		panic("invalid fixed return type: " + oid.String())
	}
	return result
}

func fixedOverload(id int, args []types.T, result types.T, fn executeLogicOfOverload) overload {
	return typedOverload(id, args, fixedResult(result), fn)
}

// typedOverload is for stateless implementations only. Stateful operators
// supply their own newOp factory to keep execution state local to a query.
// The declared overload ID can differ from its position in the list.
func typedOverload(id int, args []types.T, result func([]types.Type) types.Type, fn executeLogicOfOverload) overload {
	return overload{
		overloadId: id, args: args, retType: result,
		newOp: func() executeLogicOfOverload { return fn },
	}
}

func (ov overload) asVolatile() overload {
	ov.volatile = true
	return ov
}

func (ov overload) asRealTime() overload {
	ov.realTimeRelated = true
	return ov
}

func normalizeL2Overload[T types.ArrayElement](id int, input types.T) overload {
	return overload{
		overloadId: id,
		args:       []types.T{input},
		retType: func(args []types.Type) types.Type {
			if input == types.T_array_int8 || input == types.T_array_uint8 {
				return types.New(types.T_array_float32, args[0].Width, args[0].Scale)
			}
			return args[0]
		},
		newOp: func() executeLogicOfOverload { return NormalizeL2Array[T] },
	}
}

func formatOverload(id, arity int, fn executeLogicOfOverload) overload {
	return fixedOverload(id, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}[:arity], types.T_varchar, fn)
}

func jsonConstructorSupportsType(oid types.T) bool {
	switch oid {
	case types.T_any,
		types.T_bool,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_char, types.T_varchar, types.T_text,
		types.T_json,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_binary, types.T_varbinary, types.T_blob,
		types.T_year, types.T_bit, types.T_enum, types.T_geometry, types.T_uuid,
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8:
		return true
	default:
		return false
	}
}

func uuidSwapFlagTypeSupported(typ types.Type) bool {
	return typ.Oid == types.T_bool ||
		typ.IsIntOrUint() ||
		typ.IsFloat() ||
		typ.IsDecimal() ||
		typ.Oid.IsMySQLString()
}

// wkbConstructor builds a typed WKB geometry constructor function definition
// (ST_PointFromWKB, ...) accepting varchar/blob/varbinary input.
func wkbConstructor(id int, fn executeLogicOfOverload) FuncNew {
	mk := func(t types.T, oid int) overload {
		return fixedOverload(oid, []types.T{t}, types.T_geometry, fn)
	}
	return strictBuiltin(id, mk(types.T_varchar, 0), mk(types.T_blob, 1), mk(types.T_varbinary, 2))
}

func versionedBuiltin(fn FuncNew, latest []overload) FuncNew {
	firstCurrent := len(fn.Overloads)
	for i := range latest {
		latest[i].overloadId += firstCurrent
	}
	fn.Overloads = append(fn.Overloads, latest...)
	fn.checkFn = func(overloads []overload, inputs []types.Type) checkResult {
		result := fixedTypeMatch(overloads[firstCurrent:], inputs)
		if result.status == succeedMatched || result.status == succeedWithCast {
			result.idx += firstCurrent
		}
		return result
	}
	return fn
}

// Keep the seven released signatures in catalog order.
var periodSignatures = [...][2]types.T{
	{types.T_int64, types.T_int64},
	{types.T_uint64, types.T_int64},
	{types.T_int64, types.T_uint64},
	{types.T_uint64, types.T_uint64},
	{types.T_float64, types.T_int64},
	{types.T_int64, types.T_float64},
	{types.T_float64, types.T_float64},
}

func IsLegacyPeriodOverload(id int64) bool {
	fid, slot := DecodeOverloadID(id)
	return (fid == PERIOD_ADD || fid == PERIOD_DIFF) && slot >= 0 && slot < int32(len(periodSignatures))
}

func LegacyPeriodOverloadIndex(id int64) (int32, bool) {
	fid, slot := DecodeOverloadID(id)
	count := int32(len(periodSignatures))
	if (fid == PERIOD_ADD || fid == PERIOD_DIFF) && slot >= count && slot < 2*count {
		return slot - count, true
	}
	return 0, false
}

func versionedPeriodBuiltin(id int, legacy, current executeLogicOfOverload) FuncNew {
	overloads := func(exec executeLogicOfOverload) []overload {
		result := make([]overload, len(periodSignatures))
		for i, signature := range periodSignatures {
			result[i] = fixedOverload(i, []types.T{signature[0], signature[1]}, types.T_int64, exec)
		}
		return result
	}
	return versionedBuiltin(FuncNew{
		functionId: id,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		Overloads:  overloads(legacy),
	}, overloads(current))
}

func compressionBuiltin(id int, fn executeLogicOfOverload) FuncNew {
	// Overload order is part of the catalog format.
	overloads := make([]overload, 0, 4)
	for i, typ := range [...]types.T{types.T_varchar, types.T_char, types.T_text, types.T_blob} {
		overloads = append(overloads, fixedOverload(i, []types.T{typ}, types.T_blob, fn))
	}
	return strictBuiltin(id, overloads...)
}

var supportedStringBuiltIns = []FuncNew{
	strictBuiltin(MO_DATABASE_COLLATION, fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, databaseCollation)),
	strictBuiltin(MO_VIEW_SQL,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, viewSQL),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar}, types.T_varchar, viewSQL),
	),
	strictBuiltin(ASCII,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_uint8, AsciiString),
		fixedOverload(1, []types.T{types.T_char}, types.T_uint8, AsciiString),
		fixedOverload(2, []types.T{types.T_text}, types.T_uint8, AsciiString),
		fixedOverload(3, []types.T{types.T_int8}, types.T_uint8, AsciiInt[int8]),
		fixedOverload(4, []types.T{types.T_int16}, types.T_uint8, AsciiInt[int16]),
		fixedOverload(5, []types.T{types.T_int32}, types.T_uint8, AsciiInt[int32]),
		fixedOverload(6, []types.T{types.T_int64}, types.T_uint8, AsciiInt[int64]),
		fixedOverload(7, []types.T{types.T_uint8}, types.T_uint8, AsciiUint[uint8]),
		fixedOverload(8, []types.T{types.T_uint16}, types.T_uint8, AsciiUint[uint16]),
		fixedOverload(9, []types.T{types.T_uint32}, types.T_uint8, AsciiUint[uint32]),
		fixedOverload(10, []types.T{types.T_uint64}, types.T_uint8, AsciiUint[uint64]),
	),

	// function `binary`
	{
		functionId: BINARY,
		class:      plan.Function_STRICT,
		layout:     CAST_EXPRESSION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_binary, Binary),
		},
	},

	strictBuiltin(ORD,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, Ord),
		fixedOverload(1, []types.T{types.T_char}, types.T_int64, Ord),
		fixedOverload(2, []types.T{types.T_text}, types.T_int64, Ord),
		fixedOverload(3, []types.T{types.T_binary}, types.T_int64, Ord),
		fixedOverload(4, []types.T{types.T_varbinary}, types.T_int64, Ord),
		fixedOverload(5, []types.T{types.T_blob}, types.T_int64, Ord),
	),

	strictBuiltin(BIT_LENGTH, fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, BitLengthFunc)),

	// function `concat`
	{
		functionId: CONCAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    builtInConcatCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					for _, p := range parameters {
						if p.Oid == types.T_binary || p.Oid == types.T_varbinary || p.Oid == types.T_blob {
							return types.T_blob.ToType()
						}
					}
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload { return builtInConcat },
			},
		},
	},

	// function `char`
	{
		functionId: CHAR,
		layout:     STANDARD_FUNCTION,
		checkFn:    builtInCharCheck,

		Overloads: []overload{
			fixedOverload(0, nil, types.T_varchar, builtInChar),
		},
	},

	// function `concat_ws`
	{
		functionId: CONCAT_WS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    concatWsCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					for _, p := range parameters {
						if p.Oid == types.T_binary || p.Oid == types.T_varbinary || p.Oid == types.T_blob {
							return types.T_blob.ToType()
						}
					}
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload { return ConcatWs },
			},
		},
	},

	strictBuiltin(CONVERT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_varchar, builtInConvertUsingCharset).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar, types.T_bool}, types.T_varchar, builtInConvertUsingCharset).asVolatile().asRealTime(),
	),

	strictBuiltin(EMPTY, fixedOverload(0, []types.T{types.T_char}, types.T_bool, Empty)),

	strictBuiltin(ENDSWITH, fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_bool, EndsWith)),

	strictBuiltin(EXTRACT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_datetime}, types.T_varchar, ExtractFromDatetime),
		fixedOverload(1, []types.T{types.T_varchar, types.T_date}, types.T_uint32, ExtractFromDate),
		fixedOverload(2, []types.T{types.T_varchar, types.T_time}, types.T_varchar, ExtractFromTime),
		fixedOverload(3, []types.T{types.T_varchar, types.T_varchar}, types.T_varchar, ExtractFromVarchar),
		fixedOverload(4, []types.T{types.T_varchar, types.T_timestamp}, types.T_varchar, ExtractFromTimestamp),
	),

	// function `elt`
	{
		functionId: ELT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    eltCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					// Return type is varchar (or the widest string type)
					for _, p := range parameters[1:] {
						if p.Oid == types.T_binary || p.Oid == types.T_varbinary || p.Oid == types.T_blob {
							return types.T_blob.ToType()
						}
					}
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Elt
				},
			},
		},
	},

	// function `make_set`
	{
		functionId: MAKE_SET,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    makeSetCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					// Return type is varchar (or the widest string type)
					for _, p := range parameters[1:] {
						if p.Oid == types.T_binary || p.Oid == types.T_varbinary || p.Oid == types.T_blob {
							return types.T_blob.ToType()
						}
					}
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MakeSet
				},
			},
		},
	},

	// function `export_set`
	{
		functionId: EXPORT_SET,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    exportSetCheck,

		Overloads: []overload{
			fixedOverload(0, nil, types.T_varchar, ExportSet),
		},
	},

	// function `field`
	{
		functionId: FIELD,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fieldCheck,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_char}, types.T_uint64, FieldString),
			fixedOverload(1, []types.T{types.T_int8}, types.T_uint64, FieldNumber[int8]),
			fixedOverload(2, []types.T{types.T_int16}, types.T_uint64, FieldNumber[int16]),
			fixedOverload(3, []types.T{types.T_int32}, types.T_uint64, FieldNumber[int32]),
			fixedOverload(4, []types.T{types.T_int64}, types.T_uint64, FieldNumber[int64]),
			fixedOverload(5, []types.T{types.T_uint8}, types.T_uint64, FieldNumber[uint8]),
			fixedOverload(6, []types.T{types.T_uint16}, types.T_uint64, FieldNumber[uint16]),
			fixedOverload(7, []types.T{types.T_uint32}, types.T_uint64, FieldNumber[uint32]),
			fixedOverload(8, []types.T{types.T_uint64}, types.T_uint64, FieldNumber[uint64]),
			fixedOverload(9, []types.T{types.T_float32}, types.T_uint64, FieldNumber[float32]),
			fixedOverload(10, []types.T{types.T_float64}, types.T_uint64, FieldNumber[float64]),
		},
	},

	// function `findinset`, `find_in_set`
	strictBuiltin(FINDINSET, fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_uint64, FindInSet)),

	// function `format`
	{
		functionId: FORMAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    formatCheck,

		Overloads: []overload{
			// 0/1 must reproduce the values in released generated columns and
			// indexes. The remaining pairs are selected by formatCheck.
			formatOverload(0, 2, formatLegacy),
			formatOverload(1, 3, formatLegacy),
			formatOverload(2, 2, formatExact),
			formatOverload(3, 3, formatExact),
			formatOverload(4, 2, formatFloat32),
			formatOverload(5, 3, formatFloat32),
			formatOverload(6, 2, FormatWith2Args),
			formatOverload(7, 3, FormatWith3Args),
		},
	},

	// function `greatest`
	{
		functionId: GREATEST,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		// typechecking: always success
		checkFn: leastGreatestCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload { return greatestFn },
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload { return greatestTemporalFn },
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload { return greatestJSONTemporalFn },
			},
			{
				overloadId: 3,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload { return greatestYearNumericFn },
			},
		},
	},

	// function `ilike`: slot 0 retains the released two-argument fast paths.
	{
		functionId: ILIKE,
		class:      plan.Function_STRICT,
		layout:     BINARY_ARITHMETIC_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if inputs[0].Oid.IsMySQLString() && inputs[1].Oid.IsMySQLString() {
					return newCheckResultWithSuccess(2)
				}
			} else if len(inputs) == 3 {
				if inputs[0].Oid.IsMySQLString() && inputs[1].Oid.IsMySQLString() && inputs[2].Oid.IsMySQLString() {
					return newCheckResultWithSuccess(1)
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType:    fixedResult(types.T_bool),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().legacyILikeFn },
			},
			{
				overloadId: 1,
				retType:    fixedResult(types.T_bool),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().iLikeFn },
			},
			{
				overloadId: 2,
				retType:    fixedResult(types.T_bool),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().iLikeFn },
			},
		},
	},

	strictBuiltin(INSTR, fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, Instr)),

	// function `json_extract`
	{
		functionId: JSON_EXTRACT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonExtractCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonExtract().jsonExtract },
			},
		},
	},

	// function `json_extract_string`
	{
		functionId: JSON_EXTRACT_STRING,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonExtractCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType:    fixedResult(types.T_varchar),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonExtract().jsonExtractString },
			},
		},
	},

	// function `json_extract_float64`
	{
		functionId: JSON_EXTRACT_FLOAT64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonExtractCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType:    fixedResult(types.T_float64),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonExtract().jsonExtractFloat64 },
			},
		},
	},

	{
		functionId: JSON_NUMERIC_COMPARE,
		class:      plan.Function_PRODUCE_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonNumericCompareCheck,
		Overloads: []overload{fixedOverload(0, nil, types.T_int64, jsonNumericCompare), {
			// Unquoted text against a prepared parameter.
			overloadId:           1,
			rowScopedDiagnostics: true,
			retType:              func([]types.Type) types.Type { return types.T_int64.ToType() },
			newOp:                func() executeLogicOfOverload { return jsonTextParamCompare },
		}, {
			overloadId:           2,
			rowScopedDiagnostics: true,
			retType:              fixedResult(types.T_bool),
			newOp:                func() executeLogicOfOverload { return jsonTextBetween },
		}},
	},

	{
		functionId: JSON_NUMERIC_KEY,
		class:      plan.Function_PRODUCE_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonNumericKeyCheck,
		Overloads: []overload{fixedOverload(0, nil, types.T_varbinary, jsonNumericKey), {
			overloadId: 1,
			args:       []types.T{types.T_json},
			retType:    func([]types.Type) types.Type { return types.New(types.T_decimal128, 20, 0) },
			newOp:      func() executeLogicOfOverload { return jsonIntegerKey },
		}, {
			overloadId:           2,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_varchar},
			retType:              fixedResult(types.T_float64),
			newOp:                func() executeLogicOfOverload { return jsonTextRealKey },
		}, fixedOverload(3, []types.T{types.T_float32}, types.T_float64, jsonScaledFloatKey)},
	},

	{
		functionId: JSON_STRING_SCALAR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		// Preserve VARCHAR slot 0. A cast to VARCHAR would truncate TEXT
		// before the encoder sees the complete comparison key.
		Overloads: []overload{
			jsonStringScalarOverload(0, types.T_varchar),
			jsonStringScalarOverload(1, types.T_text),
			jsonStringScalarOverload(2, types.T_char),
		},
	},

	// internal normalization for prepared JSON ordering parameters
	strictBuiltin(INTERNAL_JSON_ORDERING_PARAM,
		fixedOverload(0, []types.T{types.T_text}, types.T_json, normalizeJsonOrderingParam),
	),

	strictBuiltin(JSON_QUOTE, fixedOverload(0, []types.T{types.T_varchar}, types.T_json, JsonQuote)),

	strictBuiltin(JSON_UNQUOTE,
		fixedOverload(0, []types.T{types.T_json}, types.T_varchar, JsonUnquote),
		fixedOverload(1, []types.T{types.T_varchar}, types.T_varchar, JsonUnquote),
		fixedOverload(2, []types.T{types.T_char}, types.T_varchar, JsonUnquote),
		fixedOverload(3, []types.T{types.T_text}, types.T_varchar, JsonUnquote),
	),

	// function `json_row`
	{
		functionId: JSON_ROW,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		// typechecking: always success
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType:    fixedResult(types.T_varchar),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonRow().jsonRow },
			},
		},
	},

	// function `json_array`
	{
		functionId: JSON_ARRAY,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		// typechecking: always success (variadic)
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			for _, input := range inputs {
				if !jsonConstructorSupportsType(input.Oid) {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonArray().jsonArray },
			},
		},
	},

	// function `json_object`
	{
		functionId: JSON_OBJECT,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs)%2 != 0 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			for _, input := range inputs {
				if !jsonConstructorSupportsType(input.Oid) {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonObject().jsonObject },
			},
		},
	},

	// function `json_type`
	{
		functionId: JSON_TYPE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 {
				if inputs[0].Oid == types.T_json || inputs[0].Oid.IsMySQLString() || inputs[0].Oid == types.T_any {
					return newCheckResultWithSuccess(0)
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType:    fixedResult(types.T_varchar),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonType().jsonType },
			},
		},
	},

	strictBuiltin(JSON_VALID,
		fixedOverload(0, []types.T{types.T_json}, types.T_bool, JsonValid),
		fixedOverload(1, []types.T{types.T_varchar}, types.T_bool, JsonValid),
		fixedOverload(2, []types.T{types.T_char}, types.T_bool, JsonValid),
		fixedOverload(3, []types.T{types.T_text}, types.T_bool, JsonValid),
	),

	strictBuiltin(JSON_LENGTH,
		fixedOverload(0, []types.T{types.T_json}, types.T_int64, JsonLength),
		fixedOverload(1, []types.T{types.T_varchar}, types.T_int64, JsonLength),
		fixedOverload(2, []types.T{types.T_json, types.T_varchar}, types.T_int64, JsonLength),
		fixedOverload(3, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, JsonLength),
	),

	strictBuiltin(JSON_KEYS,
		fixedOverload(0, []types.T{types.T_json}, types.T_json, JsonKeys),
		fixedOverload(1, []types.T{types.T_varchar}, types.T_json, JsonKeys),
		fixedOverload(2, []types.T{types.T_json, types.T_varchar}, types.T_json, JsonKeys),
		fixedOverload(3, []types.T{types.T_varchar, types.T_varchar}, types.T_json, JsonKeys),
	),

	strictBuiltin(JSON_PRETTY,
		fixedOverload(0, []types.T{types.T_json}, types.T_varchar, JsonPretty),
		fixedOverload(1, []types.T{types.T_varchar}, types.T_varchar, JsonPretty),
	),

	strictBuiltin(JSON_SCHEMA_VALID,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_bool, JsonSchemaValid),
		fixedOverload(1, []types.T{types.T_json, types.T_json}, types.T_bool, JsonSchemaValid),
		fixedOverload(2, []types.T{types.T_varchar, types.T_json}, types.T_bool, JsonSchemaValid),
		fixedOverload(3, []types.T{types.T_json, types.T_varchar}, types.T_bool, JsonSchemaValid),
	),

	// function `json_schema_validation_report`
	strictBuiltin(JSON_SCHEMA_VALID_REPORT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_json, JsonSchemaValidationReport),
		fixedOverload(1, []types.T{types.T_json, types.T_json}, types.T_json, JsonSchemaValidationReport),
		fixedOverload(2, []types.T{types.T_varchar, types.T_json}, types.T_json, JsonSchemaValidationReport),
		fixedOverload(3, []types.T{types.T_json, types.T_varchar}, types.T_json, JsonSchemaValidationReport),
	),

	strictBuiltin(JSON_VALUE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_varchar, JsonValue),
		fixedOverload(1, []types.T{types.T_json, types.T_varchar}, types.T_varchar, JsonValue),
	),
	// function `json_contains`
	{
		functionId: JSON_CONTAINS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonContainsCheckFn,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType:    fixedResult(types.T_int64),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonContains().jsonContains },
			},
		},
	},
	// function `json_overlaps`
	{
		functionId: JSON_OVERLAPS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonOverlapsCheckFn,

		Overloads: []overload{
			fixedOverload(0, []types.T{}, types.T_int64, jsonOverlaps),
		},
	},
	// Internal implementation of the MySQL MEMBER [OF] JSON operator.
	{
		functionId: INTERNAL_JSON_MEMBER_OF,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonMemberOfCheckFn,

		Overloads: []overload{
			fixedOverload(0, []types.T{}, types.T_int64, jsonMemberOf),
		},
	},
	// function `json_contains_path`
	{
		functionId: JSON_CONTAINS_PATH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonContainsPathCheckFn,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType:    fixedResult(types.T_int64),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonContainsPath().jsonContainsPath },
			},
		},
	},
	strictBuiltin(ADDTIME,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_time, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
		overload{
			overloadId: 1,
			args:       []types.T{types.T_time, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
		overload{
			overloadId: 2,
			args:       []types.T{types.T_datetime, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
		overload{
			overloadId: 3,
			args:       []types.T{types.T_datetime, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
		overload{
			overloadId: 4,
			args:       []types.T{types.T_timestamp, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_timestamp, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
		overload{
			overloadId: 5,
			args:       []types.T{types.T_timestamp, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_timestamp, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
		overload{
			overloadId: 6,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
		overload{
			overloadId: 7,
			args:       []types.T{types.T_char, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
		overload{
			overloadId: 8,
			args:       []types.T{types.T_text, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return AddTime },
		},
	),

	strictBuiltin(SUBTIME,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_time, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 1,
			args:       []types.T{types.T_time, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 2,
			args:       []types.T{types.T_datetime, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 3,
			args:       []types.T{types.T_datetime, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 4,
			args:       []types.T{types.T_timestamp, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_timestamp, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 5,
			args:       []types.T{types.T_timestamp, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_timestamp, 0, parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 6,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 7,
			args:       []types.T{types.T_char, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 8,
			args:       []types.T{types.T_varchar, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 9,
			args:       []types.T{types.T_char, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
		overload{
			overloadId: 10,
			args:       []types.T{types.T_text, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return SubTime },
		},
	),

	// function `conv`
	{
		functionId: CONV,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 3 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			// First parameter can be any type (string or numeric)
			// Second and third parameters must be int64, but NULL constants arrive as ANY
			if (inputs[1].Oid != types.T_int64 && inputs[1].Oid != types.T_any) ||
				(inputs[2].Oid != types.T_int64 && inputs[2].Oid != types.T_any) {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(1, []types.T{types.T_char, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(2, []types.T{types.T_text, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(3, []types.T{types.T_int8, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(4, []types.T{types.T_int16, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(5, []types.T{types.T_int32, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(6, []types.T{types.T_int64, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(7, []types.T{types.T_uint8, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(8, []types.T{types.T_uint16, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(9, []types.T{types.T_uint32, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(10, []types.T{types.T_uint64, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(11, []types.T{types.T_float32, types.T_int64, types.T_int64}, types.T_varchar, Conv),
			fixedOverload(12, []types.T{types.T_float64, types.T_int64, types.T_int64}, types.T_varchar, Conv),
		},
	},

	strictBuiltin(JQ,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInJq().jq },
		},
	),

	strictBuiltin(TRY_JQ,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInJq().tryJq },
		},
	),

	strictBuiltin(WASM,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_varchar, wasm),
	),

	strictBuiltin(TRY_WASM,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_varchar, tryWasm),
	),

	strictBuiltin(ONNX_RUN,
		overload{
			// model as raw varbinary bytes. volatile like load_file: the
			// model argument may be a datalink URL (see the scheme
			// coercion note in func_builtin_onnx.go) whose target file can
			// change, so calls must not be constant-folded at plan time.
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varbinary, types.T_varchar, types.T_varchar, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_json.ToType()
			},
			newOpWithFree: func() (executeLogicOfOverload, executeResetOfOverload, executeFreeOfOverload, executeRetainedBytesOfOverload) {
				op := newOpOnnxRun()
				return op.onnxRun, op.Reset, op.Close, nil
			},
		},
		overload{
			// model as a datalink to a file in a stage
			overloadId: 1,
			volatile:   true,
			args:       []types.T{types.T_datalink, types.T_varchar, types.T_varchar, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_json.ToType()
			},
			newOpWithFree: func() (executeLogicOfOverload, executeResetOfOverload, executeFreeOfOverload, executeRetainedBytesOfOverload) {
				op := newOpOnnxRun()
				return op.onnxRun, op.Reset, op.Close, nil
			},
		},
	),

	strictBuiltin(STARLARK,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInStarlark().starlark },
		},
	),

	strictBuiltin(TRY_STARLARK,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInStarlark().tryStarlark },
		},
	),

	strictBuiltin(LLM_CHAT,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInLlmFunction().llmChat },
		},
	),

	strictBuiltin(LLM_EMBEDDING,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_array_float32),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInLlmFunction().llmEmbedding },
		},
	),

	//function `json_set`
	{
		functionId: JSON_SET,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonSetCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json, types.T_varchar, types.T_any},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonSet().buildJsonSet },
			},
		},
	},

	// function `json_insert`
	{
		functionId: JSON_INSERT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonSetCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json, types.T_varchar, types.T_any},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonSet().buildJsonInsert },
			},
		},
	},

	// function `json_replace`
	{
		functionId: JSON_REPLACE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonSetCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json, types.T_varchar, types.T_any},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonSet().buildJsonReplace },
			},
		},
	},

	// function `json_array_append`
	{
		functionId: JSON_ARRAY_APPEND,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonSetCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json, types.T_varchar, types.T_any},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonSet().buildJsonArrayAppend },
			},
		},
	},

	// function `json_array_insert`
	{
		functionId: JSON_ARRAY_INSERT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonSetCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json, types.T_varchar, types.T_any},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonSet().buildJsonArrayInsert },
			},
		},
	},

	// function `json_remove`
	{
		functionId: JSON_REMOVE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonRemoveCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json, types.T_varchar},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonRemove().buildJsonRemove },
			},
		},
	},

	// function `json_merge_patch`
	{
		functionId: JSON_MERGE_PATCH,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonMergeCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonMerge().buildJsonMergePatch },
			},
		},
	},

	// function `json_merge_preserve`
	{
		functionId: JSON_MERGE_PRESERVE,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonMergeCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonMerge().buildJsonMergePreserve },
			},
		},
	},

	// function `json_length`
	{
		functionId: JSON_LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonLengthCheckFn,
		Overloads: []overload{
			fixedOverload(0, []types.T{}, types.T_int64, jsonLength),
		},
	},

	// function `json_depth`
	{
		functionId: JSON_DEPTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonDepthCheckFn,
		Overloads: []overload{
			fixedOverload(0, []types.T{}, types.T_int64, JsonDepth),
		},
	},

	// function `json_search`
	{
		functionId: JSON_SEARCH,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonSearchCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType:    fixedResult(types.T_json),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInJsonSearch().jsonSearch },
			},
		},
	},

	// function `least`
	{
		functionId: LEAST,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		// typechecking: always success
		checkFn: leastGreatestCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload { return leastFn },
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload { return leastTemporalFn },
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload { return leastJSONTemporalFn },
			},
			{
				overloadId: 3,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload { return leastYearNumericFn },
			},
		},
	},

	strictBuiltin(LEFT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64}, types.T_varchar, Left),
		fixedOverload(1, []types.T{types.T_char, types.T_int64}, types.T_char, Left),
	),

	strictBuiltin(RIGHT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64}, types.T_varchar, Right),
		fixedOverload(1, []types.T{types.T_char, types.T_int64}, types.T_char, Right),
	),

	strictBuiltin(LENGTH,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, Length),
		fixedOverload(1, []types.T{types.T_char}, types.T_int64, Length),
		fixedOverload(2, []types.T{types.T_text}, types.T_int64, Length),
		fixedOverload(3, []types.T{types.T_blob}, types.T_int64, Length),
		fixedOverload(4, []types.T{types.T_bit}, types.T_int64, LengthBit),
	),

	// function `length_utf8`, `char_length`
	strictBuiltin(LENGTH_UTF8,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_uint64, LengthUTF8),
		fixedOverload(1, []types.T{types.T_char}, types.T_uint64, LengthUTF8),
		fixedOverload(2, []types.T{types.T_text}, types.T_uint64, LengthUTF8),
		fixedOverload(3, []types.T{types.T_binary}, types.T_uint64, LengthBinary),
		fixedOverload(4, []types.T{types.T_varbinary}, types.T_uint64, LengthBinary),
		fixedOverload(5, []types.T{types.T_blob}, types.T_uint64, LengthBinary),
		fixedOverload(6, []types.T{types.T_bit}, types.T_int64, LengthBit),
	),

	strictBuiltin(LPAD,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64, types.T_varchar}, types.T_varchar, builtInLpad),
		fixedOverload(1, []types.T{types.T_blob, types.T_int64, types.T_blob}, types.T_blob, builtInLpad),
		fixedOverload(2, []types.T{types.T_blob, types.T_int64, types.T_varchar}, types.T_blob, builtInLpad),
	),

	strictBuiltin(LTRIM,
		fixedOverload(0, []types.T{types.T_char}, types.T_varchar, Ltrim),
		fixedOverload(0, []types.T{types.T_blob}, types.T_blob, Ltrim),
	),

	// function `not_reg_match`
	{
		functionId: NOT_REG_MATCH,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType:    fixedResult(types.T_bool),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInNotRegMatch },
			},
		},
	},

	strictBuiltin(REPLACE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_varchar, Replace),
	),

	strictBuiltin(INSERT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64, types.T_int64, types.T_varchar}, types.T_varchar, Insert),
		fixedOverload(1, []types.T{types.T_char, types.T_int64, types.T_int64, types.T_char}, types.T_varchar, Insert),
	),

	// function `reg_match`
	{
		functionId: REG_MATCH,
		class:      plan.Function_STRICT,
		layout:     COMPARISON_OPERATOR,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType:    fixedResult(types.T_bool),
				newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegMatch },
			},
		},
	},

	strictBuiltin(REGEXP_INSTR,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_int64),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpInstr },
		},
		overload{
			overloadId: 1,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
			retType:    fixedResult(types.T_int64),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpInstr },
		},
		overload{
			overloadId: 2,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
			retType:    fixedResult(types.T_int64),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpInstr },
		},
		overload{
			overloadId: 3,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_int64},
			retType:    fixedResult(types.T_int64),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpInstr },
		},
		overload{
			overloadId: 4,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_int64, types.T_varchar},
			retType:    fixedResult(types.T_int64),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpInstr },
		},
	),

	strictBuiltin(REGEXP_LIKE,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_bool),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpLike },
		},
		overload{
			overloadId: 1,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_bool),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpLike },
		},
	),

	strictBuiltin(REGEXP_REPLACE,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpReplace },
		},
		overload{
			overloadId: 1,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpReplace },
		},
		overload{
			overloadId: 2,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpReplace },
		},
		overload{
			overloadId: 3,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpReplace },
		},
	),

	strictBuiltin(REGEXP_SUBSTR,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpSubstr },
		},

		overload{
			overloadId: 1,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpSubstr },
		},

		overload{
			overloadId: 2,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpSubstr },
		},
		overload{
			overloadId: 3,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
			retType:    fixedResult(types.T_varchar),
			newOp:      func() executeLogicOfOverload { return newOpBuiltInRegexp().builtInRegexpSubstr },
		},
	),

	strictBuiltin(REPEAT, fixedOverload(0, []types.T{types.T_varchar, types.T_int64}, types.T_varchar, builtInRepeat)),

	strictBuiltin(REVERSE,
		fixedOverload(0, []types.T{types.T_char}, types.T_varchar, Reverse),
		fixedOverload(1, []types.T{types.T_varchar}, types.T_varchar, Reverse),
		fixedOverload(2, []types.T{types.T_blob}, types.T_blob, Reverse),
	),

	strictBuiltin(RPAD,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64, types.T_varchar}, types.T_varchar, builtInRpad),
		fixedOverload(1, []types.T{types.T_blob, types.T_int64, types.T_blob}, types.T_blob, builtInRpad),
		fixedOverload(2, []types.T{types.T_blob, types.T_int64, types.T_varchar}, types.T_blob, builtInRpad),
	),

	strictBuiltin(RTRIM,
		fixedOverload(0, []types.T{types.T_char}, types.T_varchar, Rtrim),
		fixedOverload(0, []types.T{types.T_blob}, types.T_blob, Rtrim),
	),

	// function `serial`
	{
		functionId: SERIAL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) > 0 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOpWithFree: func() (executeLogicOfOverload, executeResetOfOverload, executeFreeOfOverload, executeRetainedBytesOfOverload) {
					opSerial := newOpSerial()
					return opSerial.BuiltInSerial, opSerial.Reset, opSerial.Close, opSerial.RetainedBytes
				},
			},
		},
	},

	// function `serial_full`
	{
		functionId: SERIAL_FULL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) > 0 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOpWithFree: func() (executeLogicOfOverload, executeResetOfOverload, executeFreeOfOverload, executeRetainedBytesOfOverload) {
					opSerial := newOpSerial()
					return opSerial.BuiltInSerialFull, opSerial.Reset, opSerial.Close, opSerial.RetainedBytes
				},
			},
		},
	},

	// function `serial_extract`
	{
		functionId: SERIAL_EXTRACT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 3 {
				if inputs[0].Oid == types.T_varchar &&
					inputs[1].Oid == types.T_int64 {
					return newCheckResultWithSuccess(0)
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},
		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					result := parameters[2]
					// BINARY's -1 scale requests padding for CAST, not tuple decoding.
					if result.Oid == types.T_binary && result.Scale == -1 {
						result.Scale = 0
					}
					return result
				},
				newOp: func() executeLogicOfOverload {
					return builtInSerialExtract
				},
			},
		},
	},

	strictBuiltin(SPACE,
		fixedOverload(0, []types.T{types.T_uint64}, types.T_varchar, SpaceNumber[uint64]),
		fixedOverload(1, []types.T{types.T_int64}, types.T_varchar, SpaceNumber[int64]),
	),

	strictBuiltin(SPLIT_PART,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_uint32}, types.T_varchar, SplitPart),
	),

	strictBuiltin(STARTSWITH, fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_bool, StartsWith)),

	// function `prefix_eq`
	{
		functionId: PREFIX_EQ,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_bool, PrefixEq),
		},
	},

	// function `prefix_in`
	{
		functionId: PREFIX_IN,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType:    fixedResult(types.T_bool),
				newOp:      func() executeLogicOfOverload { return newImplPrefixIn().doPrefixIn },
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_tuple},
				retType:    fixedResult(types.T_bool),
				newOp:      func() executeLogicOfOverload { return newImplPrefixIn().doPrefixIn },
			},
		},
	},

	// function `prefix_in_row`
	{
		functionId: PREFIX_IN_ROW,
		// Paired column extrema do not bound row-wise prefix matches.
		class:  plan.Function_STRICT,
		layout: STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) < 2 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			// String vectors share the same varlena representation, including
			// TEXT-typed prepared parameters. T_any represents a NULL literal.
			for _, input := range inputs {
				if input.Oid != types.T_any && !input.Oid.IsMySQLString() {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_bool, prefixInRowList),
		},
	},

	// function `prefix_between`
	{
		functionId: PREFIX_BETWEEN,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_bool, PrefixBetween),
		},
	},

	// operator `in_range`
	{
		functionId: IN_RANGE,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 4 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}

			if inputs[3].Oid != types.T_uint8 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}

			has0, t01, t1 := fixedTypeCastRule1(inputs[0], inputs[1])
			has1, t02, t2 := fixedTypeCastRule1(inputs[0], inputs[2])
			if t01.Oid != t02.Oid {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}

			if t01.Oid.IsDecimal() {
				target, ok := decimalComparisonTarget([]types.Type{t01, t1, t2}, inputs[:3])
				if !ok {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				if !inputs[0].Eq(target) || !inputs[1].Eq(target) || !inputs[2].Eq(target) {
					return newCheckResultWithCast(0, []types.Type{target, target, target, inputs[3]})
				}
			}

			if has0 || has1 {
				if otherCompareOperatorSupports(t01, t1) && otherCompareOperatorSupports(t01, t2) {
					return newCheckResultWithCast(0, []types.Type{t01, t1, t2, inputs[3]})
				}
			} else {
				if otherCompareOperatorSupports(t01, t1) && otherCompareOperatorSupports(t01, t2) {
					return newCheckResultWithSuccess(0)
				}
			}

			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_bool, inRangeImpl),
		},
	},

	// function `prefix_in_range`
	{
		functionId: PREFIX_IN_RANGE,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_uint8}, types.T_bool, PrefixInRange),
		},
	},

	// to_base64
	strictBuiltin(TO_BASE64,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_text, ToBase64),
		fixedOverload(1, []types.T{types.T_array_float32}, types.T_text, ToBase64),
		fixedOverload(2, []types.T{types.T_array_float64}, types.T_text, ToBase64),
	),

	// from_base64
	strictBuiltin(FROM_BASE64, fixedOverload(0, []types.T{types.T_varchar}, types.T_blob, FromBase64)),

	// vecf32_from_base64
	strictBuiltin(VECF32_FROM_BASE64,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_array_float32, VecFromBase64[float32]),
	),

	// vecf64_from_base64
	strictBuiltin(VECF64_FROM_BASE64,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_array_float64, VecFromBase64[float64]),
	),

	// vecbf16_from_base64
	strictBuiltin(VECBF16_FROM_BASE64,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_array_bf16, VecFromBase64[types.BF16]),
	),

	// vecf16_from_base64
	strictBuiltin(VECF16_FROM_BASE64,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_array_float16, VecFromBase64[types.Float16]),
	),

	// vecint8_from_base64
	strictBuiltin(VECINT8_FROM_BASE64, fixedOverload(0, []types.T{types.T_varchar}, types.T_array_int8, VecFromBase64[int8])),

	// vecuint8_from_base64
	strictBuiltin(VECUINT8_FROM_BASE64,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_array_uint8, VecFromBase64[uint8]),
	),

	compressionBuiltin(COMPRESS, Compress),
	compressionBuiltin(COMPRESS_V2, CompressV2),
	compressionBuiltin(UNCOMPRESS_V2, UncompressV2),

	// uncompress
	strictBuiltin(UNCOMPRESS,
		fixedOverload(0, []types.T{types.T_blob}, types.T_blob, Uncompress),
		fixedOverload(1, []types.T{types.T_varchar}, types.T_blob, Uncompress),
		fixedOverload(2, []types.T{types.T_char}, types.T_blob, Uncompress),
		fixedOverload(3, []types.T{types.T_text}, types.T_blob, Uncompress),
	),

	// uncompressed_length
	strictBuiltin(UNCOMPRESSED_LENGTH,
		fixedOverload(0, []types.T{types.T_blob}, types.T_int64, UncompressedLength),
		fixedOverload(1, []types.T{types.T_varchar}, types.T_int64, UncompressedLength),
		fixedOverload(2, []types.T{types.T_char}, types.T_int64, UncompressedLength),
		fixedOverload(3, []types.T{types.T_text}, types.T_int64, UncompressedLength),
	),

	// random_bytes
	strictBuiltin(RANDOM_BYTES,
		overload{
			overloadId:    0,
			args:          []types.T{types.T_int64},
			volatile:      true,
			allowInSchema: true,
			retType:       fixedResult(types.T_blob),
			newOp:         func() executeLogicOfOverload { return RandomBytes },
		},
		overload{
			overloadId:    1,
			args:          []types.T{types.T_uint64},
			volatile:      true,
			allowInSchema: true,
			retType:       fixedResult(types.T_blob),
			newOp:         func() executeLogicOfOverload { return RandomBytes },
		},
	),

	// validate_password_strength
	strictBuiltin(VALIDATE_PASSWORD_STRENGTH,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, ValidatePasswordStrength),
		fixedOverload(1, []types.T{types.T_char}, types.T_int64, ValidatePasswordStrength),
		fixedOverload(2, []types.T{types.T_text}, types.T_int64, ValidatePasswordStrength),
	),

	// strcmp
	strictBuiltin(STRCMP, fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int8, StrCmp)),

	// function `substring`, `substr`, `mid`
	strictBuiltin(SUBSTRING,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64}, types.T_varchar, SubStringWith2Args),
		fixedOverload(1, []types.T{types.T_char, types.T_int64}, types.T_char, SubStringWith2Args),
		fixedOverload(2, []types.T{types.T_varchar, types.T_int64, types.T_int64}, types.T_varchar, SubStringWith3Args),
		fixedOverload(3, []types.T{types.T_char, types.T_int64, types.T_int64}, types.T_char, SubStringWith3Args),
		fixedOverload(4, []types.T{types.T_blob, types.T_int64, types.T_int64}, types.T_blob, SubStringWith3Args),
		fixedOverload(5, []types.T{types.T_text, types.T_int64, types.T_int64}, types.T_text, SubStringWith3Args),
		fixedOverload(6, []types.T{types.T_blob, types.T_int64}, types.T_blob, SubStringWith2Args),
	),

	// function `substring_index`
	{
		functionId: SUBSTRING_INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch, // TODO:

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_float64}, types.T_varchar, SubStrIndex[float64]),
			fixedOverload(1, []types.T{types.T_varchar, types.T_varchar, types.T_uint64}, types.T_varchar, SubStrIndex[uint64]),
			fixedOverload(1, []types.T{types.T_varchar, types.T_varchar, types.T_int64}, types.T_varchar, SubStrIndex[int64]),
		},
	},

	strictBuiltin(ENCODE, fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_blob, Encode)),

	strictBuiltin(DECODE, fixedOverload(0, []types.T{types.T_blob, types.T_varchar}, types.T_varchar, Decode)),

	strictBuiltin(AES_ENCRYPT,
		overload{
			overloadId:       0,
			args:             []types.T{types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESEncrypt },
		},
		overload{
			overloadId:       1,
			args:             []types.T{types.T_char, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESEncrypt },
		},
		overload{
			overloadId:       2,
			args:             []types.T{types.T_text, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESEncrypt },
		},
		overload{
			overloadId:       3,
			args:             []types.T{types.T_blob, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESEncrypt },
		},
		overload{
			overloadId:       4,
			args:             []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESEncrypt },
		},
		overload{
			overloadId:       5,
			args:             []types.T{types.T_char, types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESEncrypt },
		},
		overload{
			overloadId:       6,
			args:             []types.T{types.T_text, types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESEncrypt },
		},
		overload{
			overloadId:       7,
			args:             []types.T{types.T_blob, types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESEncrypt },
		},
	),

	strictBuiltin(AES_DECRYPT,
		overload{
			overloadId:       0,
			args:             []types.T{types.T_blob, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESDecrypt },
		},
		overload{
			overloadId:       1,
			args:             []types.T{types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESDecrypt },
		},
		overload{
			overloadId:       2,
			args:             []types.T{types.T_char, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESDecrypt },
		},
		overload{
			overloadId:       3,
			args:             []types.T{types.T_text, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESDecrypt },
		},
		overload{
			overloadId:       4,
			args:             []types.T{types.T_blob, types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESDecrypt },
		},
		overload{
			overloadId:       5,
			args:             []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESDecrypt },
		},
		overload{
			overloadId:       6,
			args:             []types.T{types.T_char, types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESDecrypt },
		},
		overload{
			overloadId:       7,
			args:             []types.T{types.T_text, types.T_varchar, types.T_varchar},
			retType:          fixedResult(types.T_blob),
			sessionDependent: true,
			newOp:            func() executeLogicOfOverload { return AESDecrypt },
		},
	),

	strictBuiltin(TRIM,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_varchar, Trim),
	),

	// function `lower`, `to_lower`
	strictBuiltin(LOWER, typedOverload(0, []types.T{types.T_varchar}, ReturnFirstArgType, builtInToLower)),

	// function `upper`, `to_upper`
	strictBuiltin(UPPER, typedOverload(0, []types.T{types.T_varchar}, ReturnFirstArgType, builtInToUpper)),

	strictBuiltin(LOCATE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, buildInLocate2Args),
		fixedOverload(1, []types.T{types.T_char, types.T_char}, types.T_int64, buildInLocate2Args),
		fixedOverload(2, []types.T{types.T_varchar, types.T_varchar, types.T_int64}, types.T_int64, buildInLocate3Args),
		fixedOverload(3, []types.T{types.T_char, types.T_char, types.T_int64}, types.T_int64, buildInLocate3Args),
	),

	// function `position`
	// POSITION(substr IN str) is a synonym for LOCATE(substr, str)
	{
		functionId: POSITION,
		class:      plan.Function_STRICT,
		layout:     POSITION_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, buildInLocate2Args),
			fixedOverload(1, []types.T{types.T_char, types.T_char}, types.T_int64, buildInLocate2Args),
		},
	},

	// function `quote`
	{
		functionId: QUOTE,
		layout:     STANDARD_FUNCTION,
		checkFn:    quoteTypeMatch,

		// v4.2.9 persisted 356/0..2. Before supporting upgrades from this
		// 4.2 release to main, reserve 356/3..5 there for main's Quote.
		Overloads: []overload{
			quoteOverload(0, types.T_varchar, QuoteLegacy),
			quoteOverload(1, types.T_char, QuoteLegacy),
			quoteOverload(2, types.T_text, QuoteLegacy),
			quoteOverload(3, types.T_varchar, Quote),
			quoteOverload(4, types.T_char, Quote),
			quoteOverload(5, types.T_text, Quote),
		},
	},

	strictBuiltin(ST_ASTEXT,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_varchar, StAsText),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_varchar, StAsText),
	),

	// function `st_aswkb` / `st_asbinary`
	strictBuiltin(ST_ASWKB,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_blob, StAsWKB),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_blob, StAsWKB),
	),

	// function `st_geomfromwkb` / `st_geomfrombinary`
	strictBuiltin(ST_GEOMFROMWKB,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_geometry, StGeomFromWKB),
		fixedOverload(1, []types.T{types.T_blob}, types.T_geometry, StGeomFromWKB),
		fixedOverload(2, []types.T{types.T_varbinary}, types.T_geometry, StGeomFromWKB),
	),

	// numeric point constructors: st_point(x, y) -> GEOMETRY,
	// st_point32(x, y) -> GEOMETRY32 (x = X/longitude, y = Y/latitude).
	strictBuiltin(ST_POINT, fixedOverload(0, []types.T{types.T_float64, types.T_float64}, types.T_geometry, StPoint)),
	strictBuiltin(ST_POINT32, fixedOverload(0, []types.T{types.T_float64, types.T_float64}, types.T_geometry32, StPoint32)),

	// typed text constructors: st_pointfromtext, st_linefromtext, ...
	strictBuiltin(ST_POINTFROMTEXT, fixedOverload(0, []types.T{types.T_varchar}, types.T_geometry, StPointFromText)),
	strictBuiltin(ST_LINEFROMTEXT, fixedOverload(0, []types.T{types.T_varchar}, types.T_geometry, StLineFromText)),
	strictBuiltin(ST_POLYFROMTEXT, fixedOverload(0, []types.T{types.T_varchar}, types.T_geometry, StPolyFromText)),
	strictBuiltin(ST_MPOINTFROMTEXT, fixedOverload(0, []types.T{types.T_varchar}, types.T_geometry, StMPointFromText)),
	strictBuiltin(ST_MLINEFROMTEXT, fixedOverload(0, []types.T{types.T_varchar}, types.T_geometry, StMLineFromText)),
	strictBuiltin(ST_MPOLYFROMTEXT, fixedOverload(0, []types.T{types.T_varchar}, types.T_geometry, StMPolyFromText)),
	strictBuiltin(ST_GEOMCOLLFROMTEXT, fixedOverload(0, []types.T{types.T_varchar}, types.T_geometry, StGeomCollFromText)),

	// typed WKB constructors: st_pointfromwkb, st_linefromwkb, ...
	wkbConstructor(ST_POINTFROMWKB, StPointFromWKB),
	wkbConstructor(ST_LINEFROMWKB, StLineFromWKB),
	wkbConstructor(ST_POLYFROMWKB, StPolyFromWKB),
	wkbConstructor(ST_MPOINTFROMWKB, StMPointFromWKB),
	wkbConstructor(ST_MLINEFROMWKB, StMLineFromWKB),
	wkbConstructor(ST_MPOLYFROMWKB, StMPolyFromWKB),
	wkbConstructor(ST_GEOMCOLLFROMWKB, StGeomCollFromWKB),

	// point / misc: st_longitude, st_latitude, st_swapxy, st_validate, st_makeenvelope, st_distance_sphere
	strictBuiltin(ST_LONGITUDE,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_float64, StLongitude),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_float32, StLongitude32),
	),
	strictBuiltin(ST_LATITUDE,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_float64, StLatitude),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_float32, StLatitude32),
	),
	strictBuiltin(ST_SWAPXY,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StSwapXY),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StSwapXY),
	),
	strictBuiltin(ST_VALIDATE,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StValidate),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StValidate),
	),
	strictBuiltin(ST_MAKEENVELOPE,
		fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_geometry, StMakeEnvelope),
	),
	strictBuiltin(ST_DISTANCE_SPHERE,
		fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_float64, StDistanceSphere),
		fixedOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, types.T_float32, StDistanceSphere32),
	),

	// GeoHash: st_geohash, st_latfromgeohash, st_longfromgeohash, st_pointfromgeohash
	strictBuiltin(ST_GEOHASH,
		fixedOverload(0, []types.T{types.T_geometry, types.T_int64}, types.T_varchar, StGeoHashFromPoint),
		fixedOverload(1, []types.T{types.T_float64, types.T_float64, types.T_int64}, types.T_varchar, StGeoHashFromLonLat),
	),
	strictBuiltin(ST_LATFROMGEOHASH, fixedOverload(0, []types.T{types.T_varchar}, types.T_float64, StLatFromGeoHash)),
	strictBuiltin(ST_LONGFROMGEOHASH, fixedOverload(0, []types.T{types.T_varchar}, types.T_float64, StLongFromGeoHash)),
	strictBuiltin(ST_POINTFROMGEOHASH,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64}, types.T_geometry, StPointFromGeoHash),
	),

	// MBR predicates: bounding-box comparisons over two geometries -> bool.
	strictBuiltin(MBRCONTAINS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBRContains)),
	strictBuiltin(MBRCOVEREDBY, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBRCoveredBy)),
	strictBuiltin(MBRCOVERS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBRCovers)),
	strictBuiltin(MBRDISJOINT, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBRDisjoint)),
	strictBuiltin(MBREQUALS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBREquals)),
	strictBuiltin(MBRINTERSECTS,
		fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBRIntersects),
	),
	strictBuiltin(MBROVERLAPS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBROverlaps)),
	strictBuiltin(MBRTOUCHES, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBRTouches)),
	strictBuiltin(MBRWITHIN, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, MBRWithin)),

	// GeoJSON: st_asgeojson, st_geomfromgeojson
	strictBuiltin(ST_ASGEOJSON,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_varchar, StAsGeoJSON),
		fixedOverload(1, []types.T{types.T_geometry, types.T_int64}, types.T_varchar, StAsGeoJSONPrec),
		fixedOverload(2, []types.T{types.T_geometry32}, types.T_varchar, StAsGeoJSON),
		fixedOverload(3, []types.T{types.T_geometry32, types.T_int64}, types.T_varchar, StAsGeoJSONPrec),
	),
	strictBuiltin(ST_GEOMFROMGEOJSON,
		// Single-arg form defaults to SRID 4326 (per MySQL). SRID lives in
		// the type Width as srid+1, so 4326 -> 4327.
		overload{overloadId: 0, args: []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				t := types.T_geometry.ToType()
				t.Width = 4327
				return t
			},
			newOp: func() executeLogicOfOverload { return StGeomFromGeoJSON }},
		fixedOverload(1, []types.T{types.T_varchar, types.T_int64}, types.T_geometry, StGeomFromGeoJSONWithSRID),
	),

	// Constructive ops: st_convexhull, st_simplify, st_collect.
	strictBuiltin(ST_CONVEXHULL,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StConvexHull),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StConvexHull),
	),
	strictBuiltin(ST_SIMPLIFY,
		typedOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StSimplify),
		typedOverload(1, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StSimplify),
	),
	strictBuiltin(ST_COLLECT,
		typedOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StCollect),
		typedOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StCollect),
	),

	// Buffer: st_buffer(geom, distance [, segs_per_quarter]).
	strictBuiltin(ST_BUFFER,
		typedOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StBuffer),
		typedOverload(1, []types.T{types.T_geometry, types.T_float64, types.T_int64}, geometryResultType, StBufferQS),
		typedOverload(2, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StBuffer),
		typedOverload(3, []types.T{types.T_geometry32, types.T_float64, types.T_int64}, geometryResultType, StBufferQS),
	),

	// S2 geometry cell functions. A CellId is BIGINT UNSIGNED (uint64).
	// See docs/design/s2h3_funcs.md.
	strictBuiltin(S2_CELLID,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_uint64, S2CellId),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_uint64, S2CellId),
	),
	strictBuiltin(S2_CELLID_LEVEL, fixedOverload(0, []types.T{types.T_uint64}, types.T_int32, S2CellIdLevel)),
	strictBuiltin(S2_CELLID_CENTER, fixedOverload(0, []types.T{types.T_uint64}, types.T_geometry, S2CellIdCenter)),
	strictBuiltin(S2_CELLID_AREA, fixedOverload(0, []types.T{types.T_uint64}, types.T_float64, S2CellIdArea)),
	strictBuiltin(S2_CELLID_PARENT,
		fixedOverload(0, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, S2CellIdParent),
	),
	strictBuiltin(S2_CELLID_EDGENEIGHBORS, fixedOverload(0, []types.T{types.T_uint64}, types.T_json, S2CellIdEdgeNeighbors)),
	strictBuiltin(S2_CELLID_ALLNEIGHBORS, fixedOverload(0, []types.T{types.T_uint64}, types.T_json, S2CellIdAllNeighbors)),
	strictBuiltin(S2_CELLID_ARENEIGHBORS,
		fixedOverload(0, []types.T{types.T_uint64, types.T_uint64}, types.T_bool, S2CellIdAreNeighbors),
	),

	// H3 hexagonal index functions. An H3Index is BIGINT UNSIGNED (uint64).
	// See docs/design/s2h3_funcs.md.
	strictBuiltin(H3_H3INDEX,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_uint64, H3H3Index),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_uint64, H3H3Index),
		fixedOverload(2, []types.T{types.T_geometry, types.T_int64}, types.T_uint64, H3H3IndexWithRes),
		fixedOverload(3, []types.T{types.T_geometry32, types.T_int64}, types.T_uint64, H3H3IndexWithRes),
	),
	strictBuiltin(H3_H3INDEX_RESOLUTION, fixedOverload(0, []types.T{types.T_uint64}, types.T_int32, H3H3IndexResolution)),
	strictBuiltin(H3_H3INDEX_CENTER, fixedOverload(0, []types.T{types.T_uint64}, types.T_geometry, H3H3IndexCenter)),
	strictBuiltin(H3_H3INDEX_BOUNDARY, fixedOverload(0, []types.T{types.T_uint64}, types.T_geometry, H3H3IndexBoundary)),
	strictBuiltin(H3_H3INDEX_PARENT,
		fixedOverload(0, []types.T{types.T_uint64}, types.T_uint64, H3H3IndexParent),
		fixedOverload(1, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, H3H3IndexParentAtRes),
	),
	strictBuiltin(H3_H3INDEX_NEIGHBORS, fixedOverload(0, []types.T{types.T_uint64}, types.T_json, H3H3IndexNeighbors)),
	strictBuiltin(H3_H3INDEX_ARENEIGHBORS,
		fixedOverload(0, []types.T{types.T_uint64, types.T_uint64}, types.T_bool, H3H3IndexAreNeighbors),
	),

	// Boolean overlay: st_union, st_intersection, st_difference, st_symdifference.
	strictBuiltin(ST_UNION,
		typedOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StUnion),
		typedOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StUnion),
	),
	strictBuiltin(ST_INTERSECTION,
		typedOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StIntersection),
		typedOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StIntersection),
	),
	strictBuiltin(ST_DIFFERENCE,
		typedOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StDifference),
		typedOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StDifference),
	),
	strictBuiltin(ST_SYMDIFFERENCE,
		typedOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StSymDifference),
		typedOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StSymDifference),
	),

	// Discrete curve distances: st_frechetdistance, st_hausdorffdistance.
	strictBuiltin(ST_FRECHETDISTANCE,
		fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_float64, StFrechetDistance),
		fixedOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, types.T_float32, StFrechetDistance32),
	),
	strictBuiltin(ST_HAUSDORFFDISTANCE,
		fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_float64, StHausdorffDistance),
		fixedOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, types.T_float32, StHausdorffDistance32),
	),

	// Linear referencing: st_lineinterpolatepoint(s), st_pointatdistance.
	strictBuiltin(ST_LINEINTERPOLATEPOINT,
		typedOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StLineInterpolatePoint),
		typedOverload(1, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StLineInterpolatePoint),
	),
	strictBuiltin(ST_LINEINTERPOLATEPOINTS,
		typedOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StLineInterpolatePoints),
		typedOverload(1, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StLineInterpolatePoints),
	),
	strictBuiltin(ST_POINTATDISTANCE,
		typedOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StPointAtDistance),
		typedOverload(1, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StPointAtDistance),
	),

	strictBuiltin(ST_GEOMFROMTEXT,
		typedOverload(0, []types.T{types.T_varchar}, geometryResultType, StGeomFromText),
		typedOverload(1, []types.T{types.T_char}, geometryResultType, StGeomFromText),
		typedOverload(2, []types.T{types.T_text}, geometryResultType, StGeomFromText),
		typedOverload(3, []types.T{types.T_varchar, types.T_int64}, geometryResultType, StGeomFromTextWithSRID),
		typedOverload(4, []types.T{types.T_char, types.T_int64}, geometryResultType, StGeomFromTextWithSRID),
		typedOverload(5, []types.T{types.T_text, types.T_int64}, geometryResultType, StGeomFromTextWithSRID),
	),

	strictBuiltin(ST_GEOMETRYTYPE,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_varchar, StGeometryType),
		overload{
			// GEOMETRY32 reports the same type names; the type code lives
			// in the WKB header, independent of the float32/float64 width.
			overloadId: 1,
			args:       []types.T{types.T_geometry32},
			retType: func(parameters []types.Type) types.Type {
				return types.T_varchar.ToType()
			},
			newOp: func() executeLogicOfOverload {
				return StGeometryType
			},
		},
	),

	strictBuiltin(ST_X,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_float64, StX),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_float32, StX32),
	),

	strictBuiltin(ST_Y,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_float64, StY),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_float32, StY32),
	),

	strictBuiltin(ST_NUMGEOMETRIES,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_int64, StNumGeometries),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_int64, StNumGeometries),
	),

	strictBuiltin(ST_GEOMETRYN,
		typedOverload(0, []types.T{types.T_geometry, types.T_int64}, geometryResultType, StGeometryN),
		typedOverload(1, []types.T{types.T_geometry32, types.T_int64}, geometryResultType, StGeometryN),
	),

	strictBuiltin(ST_ISEMPTY,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_bool, StIsEmpty),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_bool, StIsEmpty),
	),

	strictBuiltin(ST_DISTANCE,
		fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_float64, StDistance),
		fixedOverload(1, []types.T{types.T_geometry, types.T_geometry, types.T_int64}, types.T_float64, StDistanceWithSRID),
		fixedOverload(2, []types.T{types.T_geometry32, types.T_geometry32}, types.T_float32, StDistance32),
		fixedOverload(3, []types.T{types.T_geometry32, types.T_geometry32, types.T_int64}, types.T_float32, StDistanceWithSRID32),
	),

	strictBuiltin(ST_SRID,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_uint32, StSRID),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_uint32, StSRID),
	),

	strictBuiltin(ST_LENGTH,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_float64, StLength),
		fixedOverload(1, []types.T{types.T_geometry, types.T_int64}, types.T_float64, StLengthWithSRID),
		fixedOverload(2, []types.T{types.T_geometry32}, types.T_float32, StLength32),
		fixedOverload(3, []types.T{types.T_geometry32, types.T_int64}, types.T_float32, StLengthWithSRID32),
	),

	strictBuiltin(ST_AREA,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_float64, StArea),
		fixedOverload(1, []types.T{types.T_geometry, types.T_int64}, types.T_float64, StAreaWithSRID),
		fixedOverload(2, []types.T{types.T_geometry32}, types.T_float32, StArea32),
		fixedOverload(3, []types.T{types.T_geometry32, types.T_int64}, types.T_float32, StAreaWithSRID32),
	),

	strictBuiltin(ST_CONTAINS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StContains)),

	strictBuiltin(ST_WITHIN, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StWithin)),

	strictBuiltin(ST_INTERSECTS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StIntersects)),

	strictBuiltin(ST_DISJOINT, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StDisjoint)),

	strictBuiltin(ST_TOUCHES, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StTouches)),

	strictBuiltin(ST_CROSSES, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StCrosses)),

	strictBuiltin(ST_OVERLAPS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StOverlaps)),

	strictBuiltin(ST_EQUALS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StEquals)),

	strictBuiltin(ST_COVERS, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StCovers)),

	strictBuiltin(ST_COVEREDBY, fixedOverload(0, []types.T{types.T_geometry, types.T_geometry}, types.T_bool, StCoveredBy)),

	strictBuiltin(ST_STARTPOINT,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StStartPoint),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StStartPoint),
	),

	strictBuiltin(ST_ENDPOINT,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StEndPoint),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StEndPoint),
	),

	strictBuiltin(ST_POINTN,
		typedOverload(0, []types.T{types.T_geometry, types.T_int64}, geometryResultType, StPointN),
		typedOverload(1, []types.T{types.T_geometry32, types.T_int64}, geometryResultType, StPointN),
	),

	strictBuiltin(ST_EXTERIORRING,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StExteriorRing),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StExteriorRing),
	),

	strictBuiltin(ST_NUMINTERIORRINGS,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_int64, StNumInteriorRings),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_int64, StNumInteriorRings),
	),

	strictBuiltin(ST_INTERIORRINGN,
		typedOverload(0, []types.T{types.T_geometry, types.T_int64}, geometryResultType, StInteriorRingN),
		typedOverload(1, []types.T{types.T_geometry32, types.T_int64}, geometryResultType, StInteriorRingN),
	),

	strictBuiltin(ST_NUMPOINTS,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_int64, StNumPoints),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_int64, StNumPoints),
	),

	strictBuiltin(ST_ISCLOSED,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_bool, StIsClosed),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_bool, StIsClosed),
	),

	strictBuiltin(ST_ISCOLLECTION,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_bool, StIsCollection),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_bool, StIsCollection),
	),

	strictBuiltin(ST_DIMENSION,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_int64, StDimension),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_int64, StDimension),
	),

	strictBuiltin(ST_ISSIMPLE,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_bool, StIsSimple),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_bool, StIsSimple),
	),

	strictBuiltin(ST_ISRING,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_bool, StIsRing),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_bool, StIsRing),
	),

	strictBuiltin(ST_ENVELOPE,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StEnvelope),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StEnvelope),
	),

	strictBuiltin(ST_CENTROID,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StCentroid),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StCentroid),
	),

	strictBuiltin(ST_BOUNDARY,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StBoundary),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StBoundary),
	),

	strictBuiltin(ST_ISVALID,
		fixedOverload(0, []types.T{types.T_geometry}, types.T_bool, StIsValid),
		fixedOverload(1, []types.T{types.T_geometry32}, types.T_bool, StIsValid),
	),

	strictBuiltin(ST_POINTONSURFACE,
		typedOverload(0, []types.T{types.T_geometry}, geometryResultType, StPointOnSurface),
		typedOverload(1, []types.T{types.T_geometry32}, geometryResultType, StPointOnSurface),
	),

	strictBuiltin(SOUNDEX,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, Soundex),
		fixedOverload(1, []types.T{types.T_char}, types.T_varchar, Soundex),
		fixedOverload(2, []types.T{types.T_text}, types.T_varchar, Soundex),
	),

	// function `sha2`
	{
		functionId: SHA2,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    sha2TypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_int64}, types.T_varchar, SHA2Func),
		},
	},
}

var supportedArrayOperations = []FuncNew{

	strictBuiltin(SUMMATION,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_array_float32},
			retType: func(parameters []types.Type) types.Type {
				// NOTE summation(vecf32) --> float64
				return types.T_float64.ToType()
			},
			newOp: func() executeLogicOfOverload {
				return SummationArray[float32]
			},
		},
		fixedOverload(1, []types.T{types.T_array_float64}, types.T_float64, SummationArray[float64]),
	),

	strictBuiltin(L1_NORM,
		fixedOverload(0, []types.T{types.T_array_float32}, types.T_float64, L1NormArray[float32]),
		fixedOverload(1, []types.T{types.T_array_float64}, types.T_float64, L1NormArray[float64]),
	),

	strictBuiltin(L2_NORM,
		fixedOverload(0, []types.T{types.T_array_float32}, types.T_float64, L2NormArray[float32]),
		fixedOverload(1, []types.T{types.T_array_float64}, types.T_float64, L2NormArray[float64]),
	),

	strictBuiltin(VECTOR_DIMS,
		fixedOverload(0, []types.T{types.T_array_float32}, types.T_int64, VectorDimsArray[float32]),
		fixedOverload(1, []types.T{types.T_array_float64}, types.T_int64, VectorDimsArray[float64]),
		fixedOverload(2, []types.T{types.T_array_bf16}, types.T_int64, VectorDimsArray[types.BF16]),
		fixedOverload(3, []types.T{types.T_array_float16}, types.T_int64, VectorDimsArray[types.Float16]),
		fixedOverload(4, []types.T{types.T_array_int8}, types.T_int64, VectorDimsArray[int8]),
		fixedOverload(5, []types.T{types.T_array_uint8}, types.T_int64, VectorDimsArray[uint8]),
	),

	strictBuiltin(INNER_PRODUCT,
		fixedOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, types.T_float64, InnerProductArray[float32]),
		fixedOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, types.T_float64, InnerProductArray[float64]),
		fixedOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, types.T_float64, InnerProductArrayViaF32[types.BF16]),
		fixedOverload(3, []types.T{types.T_array_float16, types.T_array_float16}, types.T_float64, InnerProductArrayViaF32[types.Float16]),
		fixedOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, types.T_float64, InnerProductArrayViaF32[int8]),
		fixedOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, types.T_float64, InnerProductArrayViaF32[uint8]),
	),

	strictBuiltin(COSINE_SIMILARITY,
		fixedOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, types.T_float64, CosineSimilarityArray[float32]),
		fixedOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, types.T_float64, CosineSimilarityArray[float64]),
		fixedOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, types.T_float64, CosineSimilarityArrayViaF32[types.BF16]),
		fixedOverload(3, []types.T{types.T_array_float16, types.T_array_float16}, types.T_float64, CosineSimilarityArrayViaF32[types.Float16]),
		fixedOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, types.T_float64, CosineSimilarityArrayViaF32[int8]),
		fixedOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, types.T_float64, CosineSimilarityArrayViaF32[uint8]),
	),

	strictBuiltin(L2_DISTANCE,
		fixedOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, types.T_float64, L2DistanceArray[float32]),
		fixedOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, types.T_float64, L2DistanceArray[float64]),
		fixedOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, types.T_float64, L2DistanceArrayViaF32[types.BF16]),
		fixedOverload(3, []types.T{types.T_array_float16, types.T_array_float16}, types.T_float64, L2DistanceArrayViaF32[types.Float16]),
		fixedOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, types.T_float64, L2DistanceArrayViaF32[int8]),
		fixedOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, types.T_float64, L2DistanceArrayViaF32[uint8]),
	),

	strictBuiltin(L2_DISTANCE_XC,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_array_float32, types.T_array_float32},
			retType:    fixedResult(types.T_float64),
			newOp:      func() executeLogicOfOverload { return newXCallFunction(XCALL_L2DISTANCE_F32).XCall },
		},
		overload{
			overloadId: 1,
			args:       []types.T{types.T_array_float64, types.T_array_float64},
			retType:    fixedResult(types.T_float64),
			newOp:      func() executeLogicOfOverload { return newXCallFunction(XCALL_L2DISTANCE_F64).XCall },
		},
	),

	strictBuiltin(L2_DISTANCE_SQ,
		fixedOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, types.T_float64, L2DistanceSqArray[float32]),
		fixedOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, types.T_float64, L2DistanceSqArray[float64]),
		fixedOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, types.T_float64, L2DistanceSqArrayViaF32[types.BF16]),
		fixedOverload(3, []types.T{types.T_array_float16, types.T_array_float16}, types.T_float64, L2DistanceSqArrayViaF32[types.Float16]),
		fixedOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, types.T_float64, L2DistanceSqArrayViaF32[int8]),
		fixedOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, types.T_float64, L2DistanceSqArrayViaF32[uint8]),
	),

	strictBuiltin(L2_DISTANCE_SQ_XC,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_array_float32, types.T_array_float32},
			retType:    fixedResult(types.T_float64),
			newOp:      func() executeLogicOfOverload { return newXCallFunction(XCALL_L2DISTANCE_SQ_F32).XCall },
		},
		overload{
			overloadId: 1,
			args:       []types.T{types.T_array_float64, types.T_array_float64},
			retType:    fixedResult(types.T_float64),
			newOp:      func() executeLogicOfOverload { return newXCallFunction(XCALL_L2DISTANCE_SQ_F64).XCall },
		},
	),

	strictBuiltin(COSINE_DISTANCE,
		fixedOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, types.T_float64, CosineDistanceArray[float32]),
		fixedOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, types.T_float64, CosineDistanceArray[float64]),
		fixedOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, types.T_float64, CosineDistanceArrayViaF32[types.BF16]),
		fixedOverload(3, []types.T{types.T_array_float16, types.T_array_float16}, types.T_float64, CosineDistanceArrayViaF32[types.Float16]),
		fixedOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, types.T_float64, CosineDistanceArrayViaF32[int8]),
		fixedOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, types.T_float64, CosineDistanceArrayViaF32[uint8]),
	),
	strictBuiltin(NORMALIZE_L2,
		normalizeL2Overload[float32](1, types.T_array_float32),
		normalizeL2Overload[float64](2, types.T_array_float64),
		normalizeL2Overload[types.BF16](3, types.T_array_bf16),
		normalizeL2Overload[types.Float16](4, types.T_array_float16),
		normalizeL2Overload[int8](5, types.T_array_int8),
		normalizeL2Overload[uint8](6, types.T_array_uint8),
	),
	// function `subvector`
	strictBuiltin(SUB_VECTOR,
		fixedOverload(0, []types.T{types.T_array_float32, types.T_int64}, types.T_array_float32, SubVectorWith2Args[float32]),
		fixedOverload(1, []types.T{types.T_array_float64, types.T_int64}, types.T_array_float64, SubVectorWith2Args[float64]),
		fixedOverload(2, []types.T{types.T_array_float32, types.T_int64, types.T_int64}, types.T_array_float32, SubVectorWith3Args[float32]),
		fixedOverload(3, []types.T{types.T_array_float64, types.T_int64, types.T_int64}, types.T_array_float64, SubVectorWith3Args[float64]),
	),
}

var supportedMathBuiltIns = []FuncNew{
	strictBuiltin(ABS,
		fixedOverload(0, []types.T{types.T_int64}, types.T_int64, AbsInt64),
		fixedOverload(1, []types.T{types.T_uint64}, types.T_uint64, AbsUInt64),
		fixedOverload(2, []types.T{types.T_float64}, types.T_float64, AbsFloat64),
		typedOverload(3, []types.T{types.T_decimal64}, ReturnFirstArgType, AbsDecimal64),
		typedOverload(4, []types.T{types.T_decimal128}, ReturnFirstArgType, AbsDecimal128),
		typedOverload(5, []types.T{types.T_decimal256}, ReturnFirstArgType, AbsDecimal256),
		typedOverload(6, []types.T{types.T_array_float32}, ReturnFirstArgType, AbsArray[float32]),
		typedOverload(7, []types.T{types.T_array_float64}, ReturnFirstArgType, AbsArray[float64]),
	),
	strictBuiltin(SQRT,
		fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInSqrt),
		fixedOverload(1, []types.T{types.T_array_float32}, types.T_array_float64, builtInSqrtArray[float32]),
		fixedOverload(2, []types.T{types.T_array_float64}, types.T_array_float64, builtInSqrtArray[float64]),
	),
	strictBuiltin(SIGN,
		fixedOverload(0, []types.T{types.T_int64}, types.T_int64, SignInt64),
		fixedOverload(1, []types.T{types.T_uint64}, types.T_int64, SignUInt64),
		fixedOverload(2, []types.T{types.T_float64}, types.T_int64, SignFloat64),
		fixedOverload(3, []types.T{types.T_decimal64}, types.T_int64, SignDecimal64),
		fixedOverload(4, []types.T{types.T_decimal128}, types.T_int64, SignDecimal128),
		fixedOverload(5, []types.T{types.T_decimal256}, types.T_int64, SignDecimal256),
	),
	strictBuiltin(ACOS, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInACos)),

	strictBuiltin(ASIN, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInASin)),

	strictBuiltin(ATAN,
		fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInATan),

		fixedOverload(1, []types.T{types.T_float64, types.T_float64}, types.T_float64, builtInATan2),
	),

	strictBuiltin(ATAN2, fixedOverload(0, []types.T{types.T_float64, types.T_float64}, types.T_float64, builtInATan2)),

	strictBuiltin(DEGREES, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInDegrees)),

	strictBuiltin(RADIANS, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInRadians)),

	strictBuiltin(BIN,
		fixedOverload(0, []types.T{types.T_uint8}, types.T_varchar, Bin[uint8]),
		fixedOverload(1, []types.T{types.T_uint16}, types.T_varchar, Bin[uint16]),
		fixedOverload(2, []types.T{types.T_uint32}, types.T_varchar, Bin[uint32]),
		fixedOverload(3, []types.T{types.T_uint64}, types.T_varchar, Bin[uint64]),
		fixedOverload(4, []types.T{types.T_int8}, types.T_varchar, Bin[int8]),
		fixedOverload(5, []types.T{types.T_int16}, types.T_varchar, Bin[int16]),
		fixedOverload(6, []types.T{types.T_int32}, types.T_varchar, Bin[int32]),
		fixedOverload(7, []types.T{types.T_int64}, types.T_varchar, Bin[int64]),
		fixedOverload(8, []types.T{types.T_float32}, types.T_varchar, BinFloat[float32]),
		fixedOverload(9, []types.T{types.T_float64}, types.T_varchar, BinFloat[float64]),
	),

	// function `bit_count`
	{
		functionId: BIT_COUNT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 1 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			switch inputs[0].Oid {
			case types.T_any:
				return newCheckResultWithCast(0, []types.Type{types.T_int64.ToType()})
			case types.T_binary, types.T_varbinary, types.T_blob:
				return newCheckResultWithSuccess(14)
			case types.T_char, types.T_varchar, types.T_text:
				return newCheckResultWithSuccess(13)
			}
			return fixedTypeMatch(overloads, inputs)
		},

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_uint8}, types.T_uint64, BitCountInteger[uint8]),
			fixedOverload(1, []types.T{types.T_uint16}, types.T_uint64, BitCountInteger[uint16]),
			fixedOverload(2, []types.T{types.T_uint32}, types.T_uint64, BitCountInteger[uint32]),
			fixedOverload(3, []types.T{types.T_uint64}, types.T_uint64, BitCountInteger[uint64]),
			fixedOverload(4, []types.T{types.T_int8}, types.T_uint64, BitCountInteger[int8]),
			fixedOverload(5, []types.T{types.T_int16}, types.T_uint64, BitCountInteger[int16]),
			fixedOverload(6, []types.T{types.T_int32}, types.T_uint64, BitCountInteger[int32]),
			fixedOverload(7, []types.T{types.T_int64}, types.T_uint64, BitCountInteger[int64]),
			fixedOverload(8, []types.T{types.T_float32}, types.T_uint64, BitCountFloat[float32]),
			fixedOverload(9, []types.T{types.T_float64}, types.T_uint64, BitCountFloat[float64]),
			fixedOverload(10, []types.T{types.T_decimal64}, types.T_uint64, BitCountDecimal64),
			fixedOverload(11, []types.T{types.T_decimal128}, types.T_uint64, BitCountDecimal128),
			fixedOverload(12, []types.T{types.T_decimal256}, types.T_uint64, BitCountDecimal256),
			fixedOverload(13, []types.T{types.T_varchar}, types.T_uint64, BitCountNonBinaryString),
			fixedOverload(14, []types.T{types.T_varbinary}, types.T_uint64, BitCountBinaryString),
		},
	},

	// function `ceil`, `ceiling`
	{
		functionId: CEIL,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_uint64}, types.T_uint64, CeilUint64),
			fixedOverload(1, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, CeilUint64),
			fixedOverload(2, []types.T{types.T_int64}, types.T_int64, CeilInt64),
			fixedOverload(3, []types.T{types.T_int64, types.T_int64}, types.T_int64, CeilInt64),
			fixedOverload(4, []types.T{types.T_float64}, types.T_float64, CeilFloat64),
			fixedOverload(5, []types.T{types.T_float64, types.T_int64}, types.T_float64, CeilFloat64),
			typedOverload(6, []types.T{types.T_decimal64}, ReturnFirstArgType, CeilDecimal64),
			typedOverload(7, []types.T{types.T_decimal64, types.T_int64}, ReturnFirstArgType, CeilDecimal64),
			typedOverload(8, []types.T{types.T_decimal128}, ReturnFirstArgType, CeilDecimal128),
			typedOverload(9, []types.T{types.T_decimal128, types.T_int64}, ReturnFirstArgType, CeilDecimal128),
			typedOverload(10, []types.T{types.T_decimal256}, ReturnFirstArgType, CeilDecimal256),
			typedOverload(11, []types.T{types.T_decimal256, types.T_int64}, ReturnFirstArgType, CeilDecimal256),
			fixedOverload(12, []types.T{types.T_varchar}, types.T_float64, CeilStr),
		},
	},

	strictBuiltin(COS, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInCos)),

	strictBuiltin(COT, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInCot)),

	// function `crc32`
	{
		functionId: CRC32,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 && (inputs[0].IsVarlen() || inputs[0].Oid == types.T_any) {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType:    fixedResult(types.T_uint32),
				newOp:      func() executeLogicOfOverload { return newCrc32ExecContext().builtInCrc32 },
			},
		},
	},

	strictBuiltin(EXP, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInExp)),

	// function `floor`
	{
		functionId: FLOOR,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_uint64}, types.T_uint64, FloorUInt64),
			fixedOverload(1, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, FloorUInt64),
			fixedOverload(2, []types.T{types.T_int64}, types.T_int64, FloorInt64),
			fixedOverload(3, []types.T{types.T_int64, types.T_int64}, types.T_int64, FloorInt64),
			fixedOverload(4, []types.T{types.T_float64}, types.T_float64, FloorFloat64),
			fixedOverload(5, []types.T{types.T_float64, types.T_int64}, types.T_float64, FloorFloat64),
			typedOverload(6, []types.T{types.T_decimal64}, ReturnFirstArgType, FloorDecimal64),
			typedOverload(7, []types.T{types.T_decimal64, types.T_int64}, ReturnFirstArgType, FloorDecimal64),
			typedOverload(8, []types.T{types.T_decimal128}, ReturnFirstArgType, FloorDecimal128),
			typedOverload(9, []types.T{types.T_decimal128, types.T_int64}, ReturnFirstArgType, FloorDecimal128),
			typedOverload(10, []types.T{types.T_decimal256}, ReturnFirstArgType, FloorDecimal256),
			typedOverload(11, []types.T{types.T_decimal256, types.T_int64}, ReturnFirstArgType, FloorDecimal256),
			fixedOverload(12, []types.T{types.T_varchar}, types.T_float64, FloorStr),
		},
	},

	strictBuiltin(HEX,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, HexString),
		fixedOverload(1, []types.T{types.T_char}, types.T_varchar, HexString),
		fixedOverload(2, []types.T{types.T_int64}, types.T_varchar, HexInt64),
		fixedOverload(3, []types.T{types.T_uint64}, types.T_varchar, HexUint64),
		fixedOverload(4, []types.T{types.T_float32}, types.T_varchar, HexFloat32),
		fixedOverload(5, []types.T{types.T_float64}, types.T_varchar, HexFloat64),
		fixedOverload(6, []types.T{types.T_array_float32}, types.T_varchar, HexArray),
		fixedOverload(7, []types.T{types.T_array_float64}, types.T_varchar, HexArray),
	),

	strictBuiltin(UNHEX, fixedOverload(0, []types.T{types.T_varchar}, types.T_blob, Unhex)),

	strictBuiltin(MD5, fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, Md5)),

	strictBuiltin(LN, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInLn)),

	strictBuiltin(LOG,
		fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInLn),
		fixedOverload(1, []types.T{types.T_float64, types.T_float64}, types.T_float64, builtInLog),
	),

	strictBuiltin(LOG2, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInLog2)),

	strictBuiltin(LOG10, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInLog10)),

	strictBuiltin(OCT,
		fixedOverload(0, []types.T{types.T_uint8}, types.T_decimal128, Oct[uint8]),
		fixedOverload(1, []types.T{types.T_uint16}, types.T_decimal128, Oct[uint16]),
		fixedOverload(2, []types.T{types.T_uint32}, types.T_decimal128, Oct[uint32]),
		fixedOverload(3, []types.T{types.T_uint64}, types.T_decimal128, Oct[uint64]),
		fixedOverload(4, []types.T{types.T_int8}, types.T_decimal128, Oct[int8]),
		fixedOverload(5, []types.T{types.T_int16}, types.T_decimal128, Oct[int16]),
		fixedOverload(6, []types.T{types.T_int32}, types.T_decimal128, Oct[int32]),
		fixedOverload(7, []types.T{types.T_int64}, types.T_decimal128, Oct[int64]),
		fixedOverload(8, []types.T{types.T_float32}, types.T_decimal128, OctFloat[float32]),
		fixedOverload(9, []types.T{types.T_float64}, types.T_decimal128, OctFloat[float64]),
		fixedOverload(10, []types.T{types.T_date}, types.T_decimal128, OctDate),
		fixedOverload(11, []types.T{types.T_datetime}, types.T_decimal128, OctDatetime),
		fixedOverload(12, []types.T{types.T_varchar}, types.T_decimal128, OctString),
		fixedOverload(13, []types.T{types.T_char}, types.T_decimal128, OctString),
		fixedOverload(14, []types.T{types.T_text}, types.T_decimal128, OctString),
	),

	// function `PI`
	{
		functionId: PI,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{}, types.T_float64, Pi),
		},
	},

	// function `power`
	strictBuiltin(POW, fixedOverload(0, []types.T{types.T_float64, types.T_float64}, types.T_float64, Power)),

	// function `rand`, `rand(1)`
	strictBuiltin(RANDOM,
		//{
		//	overloadId:     0,
		//	args:           []types.T{types.T_int64},
		//	cannotParallel: true,
		//	volatile:       true,
		//	retType: func(parameters []types.Type) types.Type {
		//		return types.T_float64.ToType()
		//	},
		//	newOp: func() executeLogicOfOverload {
		//		return newOpBuiltInRand().builtInRand
		//	},
		//},

		fixedOverload(0, nil, types.T_float64, builtInRand).asVolatile(),
	),

	// function `round`
	{
		functionId: ROUND,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_uint64}, types.T_uint64, RoundUint64),
			fixedOverload(1, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, RoundUint64),
			fixedOverload(2, []types.T{types.T_int64}, types.T_int64, RoundInt64),
			fixedOverload(3, []types.T{types.T_int64, types.T_int64}, types.T_int64, RoundInt64),
			fixedOverload(4, []types.T{types.T_float64}, types.T_float64, RoundFloat64),
			fixedOverload(5, []types.T{types.T_float64, types.T_int64}, types.T_float64, RoundFloat64),
			typedOverload(6, []types.T{types.T_decimal64}, ReturnFirstArgType, RoundDecimal64),
			typedOverload(7, []types.T{types.T_decimal64, types.T_int64}, ReturnFirstArgType, RoundDecimal64),
			typedOverload(8, []types.T{types.T_decimal128}, ReturnFirstArgType, RoundDecimal128),
			typedOverload(9, []types.T{types.T_decimal128, types.T_int64}, ReturnFirstArgType, RoundDecimal128),
			typedOverload(10, []types.T{types.T_decimal256}, ReturnFirstArgType, RoundDecimal256),
			typedOverload(11, []types.T{types.T_decimal256, types.T_int64}, ReturnFirstArgType, RoundDecimal256),
		},
	},

	strictBuiltin(TRUNCATE,
		fixedOverload(0, []types.T{types.T_uint64}, types.T_uint64, TruncateUint64),
		fixedOverload(1, []types.T{types.T_uint64, types.T_int64}, types.T_uint64, TruncateUint64),
		fixedOverload(2, []types.T{types.T_int64}, types.T_int64, TruncateInt64),
		fixedOverload(3, []types.T{types.T_int64, types.T_int64}, types.T_int64, TruncateInt64),
		fixedOverload(4, []types.T{types.T_float64}, types.T_float64, TruncateFloat64),
		fixedOverload(5, []types.T{types.T_float64, types.T_int64}, types.T_float64, TruncateFloat64),
		typedOverload(6, []types.T{types.T_decimal64}, ReturnFirstArgType, TruncateDecimal64),
		typedOverload(7, []types.T{types.T_decimal64, types.T_int64}, ReturnFirstArgType, TruncateDecimal64),
		typedOverload(8, []types.T{types.T_decimal128}, ReturnFirstArgType, TruncateDecimal128),
		typedOverload(9, []types.T{types.T_decimal128, types.T_int64}, ReturnFirstArgType, TruncateDecimal128),
		typedOverload(10, []types.T{types.T_decimal256}, ReturnFirstArgType, TruncateDecimal256),
		typedOverload(11, []types.T{types.T_decimal256, types.T_int64}, ReturnFirstArgType, TruncateDecimal256),
	),

	strictBuiltin(SIN, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInSin)),

	strictBuiltin(SINH, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInSinh)),

	strictBuiltin(TAN, fixedOverload(0, []types.T{types.T_float64}, types.T_float64, builtInTan)),
}

var supportedDateAndTimeBuiltIns = []FuncNew{

	// function `ts_to_time`
	{
		functionId: TS_TO_TIME,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 && inputs[0].Oid == types.T_TS {
				return newCheckResultWithSuccess(0)
			}
			if len(inputs) == 2 && inputs[0].Oid == types.T_TS && inputs[1].Oid == types.T_int64 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId:      0,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_timestamp.ToType()
					typ.Scale = 6
					return typ
				},
				newOp: func() executeLogicOfOverload { return TSToTimestamp },
			},
		},
	},

	// function `convert_tz`
	{
		functionId: CONVERT_TZ,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_datetime, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload { return ConvertTz },
			},
		},
	},

	// function `current_date`, `curdate`
	strictBuiltin(CURRENT_DATE, fixedOverload(0, nil, types.T_date, CurrentDate).asRealTime()),

	// function `utc_date`, `utc_date()`
	strictBuiltin(UTC_DATE, fixedOverload(0, nil, types.T_date, UtcDate).asRealTime()),

	// function `current_timestamp`, `now`
	{
		functionId: CURRENT_TIMESTAMP,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 0 {
				return newCheckResultWithSuccess(0)
			}
			if len(inputs) == 1 && inputs[0].Oid == types.T_int64 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId:      0,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_timestamp.ToType()
					if len(parameters) != 0 {
						// Literal precision is narrowed by the binder. Dynamic FSP can use all six digits.
						typ.Width, typ.Scale = 6, 6
					}
					return typ
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentTimestamp
				},
			},
		},
	},

	// function `localtime`, `localtime()` - synonym for NOW()
	{
		functionId: LOCALTIME,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 0 {
				return newCheckResultWithSuccess(0)
			}
			if len(inputs) == 1 && inputs[0].Oid == types.T_int64 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId:      0,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_timestamp.ToType()
					if len(parameters) != 0 {
						// Literal precision is narrowed by the binder. Dynamic FSP can use all six digits.
						typ.Width, typ.Scale = 6, 6
					}
					return typ
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentTimestamp
				},
			},
		},
	},

	// function `sysdate` (execute timestamp)
	{
		functionId: SYSDATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 0 {
				return newCheckResultWithSuccess(0)
			}
			if len(inputs) == 1 && inputs[0].Oid == types.T_int64 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId:      0,
				realTimeRelated: true,
				volatile:        true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_timestamp.ToType()
					typ.Scale = 6
					return typ
				},
				newOp: func() executeLogicOfOverload { return builtInSysdate },
			},
		},
	},

	// function `current_time`, `curtime`
	{
		functionId: CURRENT_TIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 0 {
				return newCheckResultWithSuccess(0)
			}
			if len(inputs) == 1 && inputs[0].Oid == types.T_int64 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId:      0,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_time.ToType()
					typ.Scale = 0
					return typ
				},
				newOp: func() executeLogicOfOverload { return builtInCurrentTime },
			},
		},
	},

	// function `utc_time`, `utc_time([fsp])`
	{
		functionId: UTC_TIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 0 {
				return newCheckResultWithSuccess(0)
			}
			if len(inputs) == 1 && inputs[0].Oid == types.T_int64 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId:      0,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_time.ToType()
					// If a parameter is provided, use its value as scale (handled at runtime)
					// For planning purposes, default to scale 0
					typ.Scale = 0
					return typ
				},
				newOp: func() executeLogicOfOverload {
					return builtInUtcTime
				},
			},
		},
	},

	// function `date`
	{
		functionId: DATE,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_date}, types.T_date, DateToDate),
			fixedOverload(1, []types.T{types.T_time}, types.T_date, TimeToDate),
			fixedOverload(2, []types.T{types.T_datetime}, types.T_date, DatetimeToDate),
			fixedOverload(3, []types.T{types.T_varchar}, types.T_date, DateStringToDate),
			fixedOverload(4, []types.T{types.T_char}, types.T_date, DateStringToDate),
		},
	},

	strictBuiltin(DATE_ADD,
		fixedOverload(0, []types.T{types.T_date, types.T_int64, types.T_int64}, types.T_date, DateAdd),
		overload{
			overloadId: 1,
			args:       []types.T{types.T_datetime, types.T_int64, types.T_int64},
			retType: func(parameters []types.Type) types.Type {
				return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
			},
			newOp: func() executeLogicOfOverload { return DatetimeAdd },
		},
		fixedOverload(2, []types.T{types.T_varchar, types.T_int64, types.T_int64}, types.T_varchar, DateStringAdd),
		fixedOverload(3, []types.T{types.T_char, types.T_int64, types.T_int64}, types.T_char, DateStringAdd),
		fixedOverload(4, []types.T{types.T_timestamp, types.T_int64, types.T_int64}, types.T_timestamp, TimestampAdd),
		fixedOverload(5, []types.T{types.T_time, types.T_int64, types.T_int64}, types.T_time, TimeAdd),
		fixedOverload(6, []types.T{types.T_text, types.T_int64, types.T_int64}, types.T_text, DateStringAdd),
		fixedOverload(7, []types.T{types.T_int32, types.T_int64, types.T_int64}, types.T_int32, DateIntAdd),
	),

	strictBuiltin(DATE_FORMAT,
		fixedOverload(0, []types.T{types.T_datetime, types.T_varchar}, types.T_varchar, DateFormat),
		fixedOverload(1, []types.T{types.T_datetime, types.T_char}, types.T_varchar, DateFormat),
	),

	strictBuiltin(TIME_FORMAT,
		fixedOverload(0, []types.T{types.T_time, types.T_varchar}, types.T_varchar, TimeFormat),
		fixedOverload(1, []types.T{types.T_time, types.T_char}, types.T_varchar, TimeFormat),
	),

	strictBuiltin(TIMESTAMPADD,
		overload{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_int64, types.T_date},
			retType: func(parameters []types.Type) types.Type {
				// A dynamic unit can promote a DATE input to DATETIME.
				// TimestampAddDate narrows calendar-only batches to DATE.
				return types.T_datetime.ToType()
			},
			newOp: func() executeLogicOfOverload {
				return TimestampAddDate
			},
		},
		overload{
			overloadId: 1,
			args:       []types.T{types.T_varchar, types.T_int64, types.T_datetime},
			retType: func(parameters []types.Type) types.Type {
				scale := parameters[2].Scale
				return types.New(types.T_datetime, scale, scale)
			},
			newOp: func() executeLogicOfOverload { return TimestampAddDatetime },
		},
		overload{
			overloadId: 2,
			args:       []types.T{types.T_varchar, types.T_int64, types.T_timestamp},
			retType: func(parameters []types.Type) types.Type {
				scale := parameters[2].Scale
				return types.New(types.T_timestamp, scale, scale)
			},
			newOp: func() executeLogicOfOverload { return TimestampAddTimestamp },
		},
		overload{
			overloadId: 3,
			args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				// MySQL behavior: When input is string literal, return VARCHAR/CHAR type (not DATETIME)
				// This matches MySQL where TIMESTAMPADD with string input returns CHAR/VARCHAR
				// The actual value format (DATE or DATETIME) depends on input string format and unit
				return types.T_varchar.ToType()
			},
			newOp: func() executeLogicOfOverload {
				return TimestampAddString
			},
		},
		fixedOverload(4, []types.T{types.T_char, types.T_int64, types.T_date}, types.T_datetime, TimestampAddDate),
		overload{
			overloadId: 5,
			args:       []types.T{types.T_char, types.T_int64, types.T_datetime},
			retType: func(parameters []types.Type) types.Type {
				scale := parameters[2].Scale
				return types.New(types.T_datetime, scale, scale)
			},
			newOp: func() executeLogicOfOverload { return TimestampAddDatetime },
		},
		overload{
			overloadId: 6,
			args:       []types.T{types.T_char, types.T_int64, types.T_timestamp},
			retType: func(parameters []types.Type) types.Type {
				scale := parameters[2].Scale
				return types.New(types.T_timestamp, scale, scale)
			},
			newOp: func() executeLogicOfOverload { return TimestampAddTimestamp },
		},
		fixedOverload(7, []types.T{types.T_char, types.T_int64, types.T_char}, types.T_datetime, TimestampAddString),
	),

	// function `date_sub`
	{
		functionId: DATE_SUB,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_date, types.T_int64, types.T_int64}, types.T_date, DateSub),
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload { return DatetimeSub },
			},
			fixedOverload(2, []types.T{types.T_varchar, types.T_int64, types.T_int64}, types.T_varchar, DateStringSub),
			fixedOverload(3, []types.T{types.T_char, types.T_int64, types.T_int64}, types.T_char, DateStringSub),
			fixedOverload(4, []types.T{types.T_timestamp, types.T_int64, types.T_int64}, types.T_timestamp, TimestampSub),
			fixedOverload(5, []types.T{types.T_text, types.T_int64, types.T_int64}, types.T_text, DateStringSub),
			fixedOverload(6, []types.T{types.T_time, types.T_int64, types.T_int64}, types.T_time, TimeSub),
			fixedOverload(7, []types.T{types.T_int32, types.T_int64, types.T_int64}, types.T_int32, DateIntSub),
		},
	},

	strictBuiltin(DATEDIFF,
		overload{
			overloadId: 0,
			volatile:   true, // TODO: why true.
			args:       []types.T{types.T_date, types.T_date},
			retType: func(parameters []types.Type) types.Type {
				return types.T_int64.ToType()
			},
			newOp: func() executeLogicOfOverload {
				return builtInDateDiff
			},
		},
	),

	strictBuiltin(DAY,
		fixedOverload(0, []types.T{types.T_date}, types.T_uint8, DateToDay),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_uint8, DatetimeToDay),
	),

	// function `day_of_year`
	strictBuiltin(DAYOFYEAR, fixedOverload(0, []types.T{types.T_date}, types.T_uint16, DayOfYear)),

	// function `from_unixtime`
	{
		functionId: FROM_UNIXTIME,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fromUnixTimeTypeCheck,

		Overloads: []overload{
			typedOverload(0, []types.T{types.T_int64}, fromUnixTimeReturnType, FromUnixTimeInt64),
			typedOverload(1, []types.T{types.T_uint64}, fromUnixTimeReturnType, FromUnixTimeUint64),
			typedOverload(2, []types.T{types.T_float64}, fromUnixTimeReturnType, FromUnixTimeFloat64),
			typedOverload(3, []types.T{types.T_decimal256}, fromUnixTimeReturnType, FromUnixTimeDecimal256),
			fixedOverload(4, []types.T{types.T_int64, types.T_varchar}, types.T_varchar, FromUnixTimeInt64Format),
			fixedOverload(5, []types.T{types.T_uint64, types.T_varchar}, types.T_varchar, FromUnixTimeUint64Format),
			fixedOverload(6, []types.T{types.T_float64, types.T_varchar}, types.T_varchar, FromUnixTimeFloat64Format),
			fixedOverload(7, []types.T{types.T_decimal256, types.T_varchar}, types.T_varchar, FromUnixTimeDecimal256Format),
		},
	},

	strictBuiltin(HOUR,
		fixedOverload(0, []types.T{types.T_timestamp}, types.T_uint8, TimestampToHour),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_uint8, DatetimeToHour),
		fixedOverload(2, []types.T{types.T_time}, types.T_uint32, TimeToHour),
	),

	strictBuiltin(MINUTE,
		fixedOverload(0, []types.T{types.T_timestamp}, types.T_uint8, TimestampToMinute),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_uint8, DatetimeToMinute),
		fixedOverload(2, []types.T{types.T_time}, types.T_uint8, TimeToMinute),
	),

	strictBuiltin(MO_LOG_DATE, fixedOverload(0, []types.T{types.T_varchar}, types.T_date, builtInMoLogDate).asVolatile()),

	strictBuiltin(PURGE_LOG,
		fixedOverload(0, []types.T{types.T_varchar, types.T_date}, types.T_varchar, builtInPurgeLog).asVolatile(),
	),

	strictBuiltin(MO_ADMIN_NAME,
		fixedOverload(0, []types.T{types.T_int64}, types.T_varchar, builtInInternalGetAdminName).asVolatile(),
	),

	// function `mo_feature_registry_upsert`
	{
		functionId: MO_FEATURE_REGISTRY_UPSERT,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_bool}, types.T_varchar, MoFeatureRegistryUpsert).asVolatile(),
		},
	},

	// function `mo_feature_limit_upsert`
	{
		functionId: MO_FEATURE_LIMIT_UPSERT,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_int64, types.T_varchar, types.T_varchar, types.T_int64}, types.T_varchar, MoFeatureLimitUpsert).asVolatile(),
		},
	},

	strictBuiltin(MO_CU,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64}, types.T_float64, buildInMOCU).asVolatile(),
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64, types.T_varchar}, types.T_float64, buildInMOCU).asVolatile(),
	),
	strictBuiltin(MO_CU_V1,
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64}, types.T_float64, buildInMOCUv1).asVolatile(),
		fixedOverload(0, []types.T{types.T_varchar, types.T_int64, types.T_varchar}, types.T_float64, buildInMOCUv1).asVolatile(),
	),

	strictBuiltin(MO_EXPLAIN_PHY,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_varchar, buildInM0ExplainPhy).asVolatile(),
		fixedOverload(0, []types.T{types.T_text, types.T_varchar}, types.T_varchar, buildInM0ExplainPhy).asVolatile(),
	),

	strictBuiltin(MONTH,
		fixedOverload(0, []types.T{types.T_date}, types.T_uint8, DateToMonth),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_uint8, DatetimeToMonth),
		fixedOverload(2, []types.T{types.T_varchar}, types.T_uint8, DateStringToMonth),
	),

	strictBuiltin(TIME_TO_SEC, fixedOverload(0, []types.T{types.T_time}, types.T_int64, TimeToSec)),

	strictBuiltin(QUARTER,
		fixedOverload(0, []types.T{types.T_date}, types.T_uint8, DateToQuarter),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_uint8, DatetimeToQuarter),
		fixedOverload(2, []types.T{types.T_timestamp}, types.T_uint8, TimestampToQuarter),
		fixedOverload(3, []types.T{types.T_varchar}, types.T_uint8, DateStringToQuarter),
	),

	strictBuiltin(SECOND,
		fixedOverload(0, []types.T{types.T_timestamp}, types.T_uint8, TimestampToSecond),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_uint8, DatetimeToSecond),
		fixedOverload(2, []types.T{types.T_time}, types.T_uint8, TimeToSecond),
	),

	strictBuiltin(DAYNAME,
		fixedOverload(0, []types.T{types.T_date}, types.T_varchar, DateToDayName),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_varchar, DatetimeToDayName),
		fixedOverload(2, []types.T{types.T_timestamp}, types.T_varchar, TimestampToDayName),
		fixedOverload(3, []types.T{types.T_varchar}, types.T_varchar, DateStringToDayName),
	),

	strictBuiltin(MONTHNAME,
		fixedOverload(0, []types.T{types.T_date}, types.T_varchar, DateToMonthName),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_varchar, DatetimeToMonthName),
		fixedOverload(2, []types.T{types.T_timestamp}, types.T_varchar, TimestampToMonthName),
		fixedOverload(3, []types.T{types.T_varchar}, types.T_varchar, DateStringToMonthName),
	),

	strictBuiltin(DAYOFMONTH,
		fixedOverload(0, []types.T{types.T_date}, types.T_uint8, DateToDay),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_uint8, DatetimeToDay),
		fixedOverload(2, []types.T{types.T_timestamp}, types.T_uint8, TimestampToDay),
		fixedOverload(3, []types.T{types.T_varchar}, types.T_uint8, DateStringToDay),
	),

	strictBuiltin(MICROSECOND,
		fixedOverload(0, []types.T{types.T_timestamp}, types.T_int64, TimestampToMicrosecond),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_int64, DatetimeToMicrosecond),
		fixedOverload(2, []types.T{types.T_time}, types.T_int64, TimeToMicrosecond),
		fixedOverload(3, []types.T{types.T_varchar}, types.T_int64, StringToMicrosecond),
		fixedOverload(4, []types.T{types.T_char}, types.T_int64, StringToMicrosecond),
		fixedOverload(5, []types.T{types.T_text}, types.T_int64, StringToMicrosecond),
	),

	// function `str_to_date`, `to_date`
	strictBuiltin(STR_TO_DATE,
		overload{
			overloadId:           0,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_varchar, types.T_varchar, types.T_datetime},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_datetime, 0, normalizeStrToDateScale(parameters[2].Scale))
			},

			newOp: func() executeLogicOfOverload { return builtInStrToDatetime },
		},

		overload{
			overloadId:           1,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_varchar, types.T_varchar, types.T_date},
			retType:              fixedResult(types.T_date),

			newOp: func() executeLogicOfOverload { return builtInStrToDate },
		},

		overload{
			overloadId:           2,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_varchar, types.T_varchar, types.T_time},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, normalizeStrToDateScale(parameters[2].Scale))
			},

			newOp: func() executeLogicOfOverload { return builtInStrToTime },
		},
	),

	strictBuiltin(TIME,
		fixedOverload(0, []types.T{types.T_time}, types.T_time, TimeToTime),
		fixedOverload(1, []types.T{types.T_date}, types.T_time, DateToTime),
		fixedOverload(2, []types.T{types.T_datetime}, types.T_time, DatetimeToTime),
		fixedOverload(3, []types.T{types.T_int64}, types.T_time, Int64ToTime),
		fixedOverload(4, []types.T{types.T_decimal128}, types.T_time, Decimal128ToTime),
		fixedOverload(5, []types.T{types.T_varchar}, types.T_time, DateStringToTime),
		fixedOverload(6, []types.T{types.T_char}, types.T_time, DateStringToTime),
		fixedOverload(7, []types.T{types.T_text}, types.T_time, DateStringToTime),
		fixedOverload(8, []types.T{types.T_blob}, types.T_time, DateStringToTime),
		fixedOverload(9, []types.T{types.T_timestamp}, types.T_time, TimestampToTime),
	),

	strictBuiltin(TIMEDIFF,
		typedOverload(0, []types.T{types.T_time, types.T_time}, ReturnFirstArgType, TimeDiff[types.Time]),
		overload{
			overloadId: 1,
			args:       []types.T{types.T_datetime, types.T_datetime},
			retType: func(parameters []types.Type) types.Type {
				t := types.T_time.ToType()
				t.Scale = parameters[0].Scale
				return t
			},
			newOp: func() executeLogicOfOverload { return TimeDiff[types.Datetime] },
		},
		overload{
			overloadId: 2,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return TimeDiffString },
		},
		overload{
			overloadId: 3,
			args:       []types.T{types.T_char, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return TimeDiffString },
		},
		overload{
			overloadId: 4,
			args:       []types.T{types.T_varchar, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return TimeDiffString },
		},
		overload{
			overloadId: 5,
			args:       []types.T{types.T_char, types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return TimeDiffString },
		},
		overload{
			overloadId: 6,
			args:       []types.T{types.T_text, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return TimeDiffString },
		},
		overload{
			overloadId: 7,
			args:       []types.T{types.T_varchar, types.T_text},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return TimeDiffString },
		},
		overload{
			overloadId: 8,
			args:       []types.T{types.T_text, types.T_text},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_time, 0, 6)
			},
			newOp: func() executeLogicOfOverload { return TimeDiffString },
		},
	),

	strictBuiltin(TIMESTAMP,
		fixedOverload(0, []types.T{types.T_date}, types.T_timestamp, DateToTimestamp),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_timestamp, DatetimeToTimestamp),
		fixedOverload(2, []types.T{types.T_timestamp}, types.T_timestamp, TimestampToTimestamp),
		fixedOverload(3, []types.T{types.T_varchar}, types.T_timestamp, DateStringToTimestamp),
		fixedOverload(4, []types.T{types.T_char}, types.T_timestamp, DateStringToTimestamp),
	),

	strictBuiltin(TIMESTAMPDIFF,
		fixedOverload(0, []types.T{types.T_varchar, types.T_datetime, types.T_datetime}, types.T_int64, TimestampDiff),
		fixedOverload(1, []types.T{types.T_varchar, types.T_date, types.T_date}, types.T_int64, TimestampDiffDate),
		fixedOverload(2, []types.T{types.T_varchar, types.T_timestamp, types.T_timestamp}, types.T_int64, TimestampDiffTimestamp),
		fixedOverload(3, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_int64, TimestampDiffString),
		fixedOverload(4, []types.T{types.T_char, types.T_datetime, types.T_datetime}, types.T_int64, TimestampDiff),
		fixedOverload(5, []types.T{types.T_char, types.T_date, types.T_date}, types.T_int64, TimestampDiffDate),
		fixedOverload(6, []types.T{types.T_char, types.T_timestamp, types.T_timestamp}, types.T_int64, TimestampDiffTimestamp),
		fixedOverload(7, []types.T{types.T_char, types.T_varchar, types.T_varchar}, types.T_int64, TimestampDiffString),
		fixedOverload(8, []types.T{types.T_varchar, types.T_date, types.T_varchar}, types.T_int64, TimestampDiffDateString),
		fixedOverload(9, []types.T{types.T_varchar, types.T_varchar, types.T_date}, types.T_int64, TimestampDiffStringDate),
		fixedOverload(10, []types.T{types.T_varchar, types.T_timestamp, types.T_date}, types.T_int64, TimestampDiffTimestampDate),
		fixedOverload(11, []types.T{types.T_varchar, types.T_date, types.T_timestamp}, types.T_int64, TimestampDiffDateTimestamp),
	),

	strictBuiltin(TO_DAYS, fixedOverload(0, []types.T{types.T_datetime}, types.T_int64, builtInToDays)),

	strictBuiltin(FROM_DAYS, fixedOverload(0, []types.T{types.T_int64}, types.T_date, builtInFromDays)),

	strictBuiltin(GET_FORMAT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_varchar, GetFormat),
		fixedOverload(1, []types.T{types.T_char, types.T_char}, types.T_varchar, GetFormat),
		fixedOverload(2, []types.T{types.T_varchar, types.T_char}, types.T_varchar, GetFormat),
		fixedOverload(3, []types.T{types.T_char, types.T_varchar}, types.T_varchar, GetFormat),
	),

	strictBuiltin(TO_SECONDS, fixedOverload(0, []types.T{types.T_datetime}, types.T_int64, builtInToSeconds)),

	// function `unix_timestamp`
	{
		functionId: UNIX_TIMESTAMP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    unixTimestampTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{}, types.T_int64, builtInUnixTimestamp).asVolatile(),
			// Persisted v4.2 overloads retain their released NULL and result contracts.
			fixedOverload(1, []types.T{types.T_timestamp}, types.T_int64, builtInUnixTimestampLegacy).asVolatile(),
			fixedOverload(2, []types.T{types.T_varchar, types.T_int64}, types.T_int64, builtInUnixTimestampVarcharToInt64Legacy).asVolatile(),
			{
				overloadId: 3,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_decimal128, 38, 6)
				},
				newOp: func() executeLogicOfOverload { return builtInUnixTimestampVarcharToDecimal128Legacy },
			},
			{}, // Reserve main's legacy DATETIME ID. It was never released on 4.2.
			{
				overloadId: 5,
				volatile:   true,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					if len(parameters) > 0 && parameters[0].Scale > 0 {
						return types.New(types.T_decimal128, 38, 6)
					}
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload { return builtInUnixTimestamp },
			},
			fixedOverload(6, []types.T{types.T_varchar, types.T_int64}, types.T_int64, builtInUnixTimestampVarcharToInt64).asVolatile(),
			{
				overloadId: 7,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_decimal128, 38, 6)
				},
				newOp: func() executeLogicOfOverload { return builtInUnixTimestampVarcharToDecimal128 },
			},
		},
	},

	// function `utc_timestamp`
	{
		functionId: UTC_TIMESTAMP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 0 {
				return newCheckResultWithSuccess(0)
			}
			if len(inputs) == 1 && inputs[0].Oid == types.T_int64 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId:      0,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					// Default scale is 0 (matching MySQL behavior)
					// The actual scale will be set in the function implementation based on the parameter value
					scale := int32(0)
					if len(parameters) == 1 && parameters[0].Oid == types.T_int64 {
						// Scale is provided as a parameter, but we can't get the actual value here
						// during type checking. Default to 0, the actual scale will be validated
						// and set in the function implementation.
						scale = 0
					}
					typ := types.T_datetime.ToType()
					typ.Scale = scale
					return typ
				},
				newOp: func() executeLogicOfOverload {
					return UTCTimestamp
				},
			},
		},
	},

	strictBuiltin(WEEK,
		fixedOverload(0, []types.T{types.T_date}, types.T_uint8, DateToWeek),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_uint8, DatetimeToWeek),
		fixedOverload(2, []types.T{types.T_date, types.T_int64}, types.T_uint8, DateToWeek),
		fixedOverload(3, []types.T{types.T_datetime, types.T_int64}, types.T_uint8, DatetimeToWeek),
	),

	strictBuiltin(WEEKOFYEAR,
		fixedOverload(0, []types.T{types.T_date}, types.T_int64, DateToWeekOfYear),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_int64, DatetimeToWeekOfYear),
		fixedOverload(2, []types.T{types.T_timestamp}, types.T_int64, TimestampToWeekOfYear),
		fixedOverload(3, []types.T{types.T_varchar}, types.T_int64, DateStringToWeekOfYear),
	),

	strictBuiltin(WEEKDAY,
		fixedOverload(0, []types.T{types.T_date}, types.T_int64, DateToWeekday),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_int64, DatetimeToWeekday),
	),

	strictBuiltin(DAYOFWEEK,
		fixedOverload(0, []types.T{types.T_date}, types.T_int64, DateToDayOfWeek),
		fixedOverload(1, []types.T{types.T_datetime}, types.T_int64, DatetimeToDayOfWeek),
		fixedOverload(2, []types.T{types.T_timestamp}, types.T_int64, TimestampToDayOfWeek),
	),

	strictBuiltin(YEARWEEK,
		fixedOverload(0, []types.T{types.T_date}, types.T_int64, YearWeekDate),
		fixedOverload(1, []types.T{types.T_date, types.T_int64}, types.T_int64, YearWeekDate),
		fixedOverload(2, []types.T{types.T_datetime}, types.T_int64, YearWeekDatetime),
		fixedOverload(3, []types.T{types.T_datetime, types.T_int64}, types.T_int64, YearWeekDatetime),
		fixedOverload(4, []types.T{types.T_timestamp}, types.T_int64, YearWeekTimestamp),
		fixedOverload(5, []types.T{types.T_timestamp, types.T_int64}, types.T_int64, YearWeekTimestamp),
		fixedOverload(6, []types.T{types.T_varchar}, types.T_int64, YearWeekString),
		fixedOverload(7, []types.T{types.T_varchar, types.T_int64}, types.T_int64, YearWeekString),
		fixedOverload(8, []types.T{types.T_char}, types.T_int64, YearWeekString),
		fixedOverload(9, []types.T{types.T_char, types.T_int64}, types.T_int64, YearWeekString),
		fixedOverload(10, []types.T{types.T_text}, types.T_int64, YearWeekString),
		fixedOverload(11, []types.T{types.T_text, types.T_int64}, types.T_int64, YearWeekString),
	),

	// function `year`
	{
		functionId: YEAR,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_date}, types.T_int64, DateToYear),
			fixedOverload(1, []types.T{types.T_datetime}, types.T_int64, DatetimeToYear),
			fixedOverload(2, []types.T{types.T_varchar}, types.T_int64, DateStringToYear),
		},
	},

	// function `date_trunc`
	{
		functionId: DATE_TRUNC,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    dateTruncCheck,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_datetime}, types.T_datetime, DateTrunc),
			fixedOverload(1, []types.T{types.T_varchar, types.T_date}, types.T_date, DateTruncDate),
			fixedOverload(2, []types.T{types.T_varchar, types.T_timestamp}, types.T_timestamp, DateTruncTimestamp),
		},
	},
}

// Keep fractional seconds exact when binding FROM_UNIXTIME, including
// UNIX_TIMESTAMP's DECIMAL(38,6). A double loses microseconds near the limit.
func fromUnixTimeTypeCheck(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 1 && len(inputs) != 2 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	input := inputs[0]
	text := input.Oid == types.T_char || input.Oid == types.T_varchar || input.Oid == types.T_text
	if text {
		inputs = append([]types.Type(nil), inputs...)
		inputs[0] = types.T_decimal256.ToTypeWithScale(6)
	} else if !input.Oid.IsDecimal() || input.Scale < 0 || input.Scale > 6 {
		// Leave wider fractions on the released conversion path.
		return fixedTypeMatch(overloads, inputs)
	}
	// The decimal overloads are shared with persisted expressions on both branches.
	i := 3
	if len(inputs) == 2 {
		i = 7
	}
	match := fixedTypeMatch(overloads[i:i+1], inputs)
	if text && match.status == succeedMatched {
		return newCheckResultWithCast(i, inputs)
	}
	match.idx = i
	return match
}

func fromUnixTimeReturnType(parameters []types.Type) types.Type {
	scale := int32(0)
	if len(parameters) > 0 {
		switch parameters[0].Oid {
		case types.T_float32, types.T_float64:
			scale = 6
		case types.T_decimal64, types.T_decimal128, types.T_decimal256:
			scale = parameters[0].Scale
			if scale > 6 {
				scale = 6
			}
			if scale < 0 {
				scale = 0
			}
		}
	}
	return types.New(types.T_datetime, scale, scale)
}

func makeTimeReturnType(parameters []types.Type) types.Type {
	scale := parameters[2].Scale
	if scale < 0 {
		scale = 6
	} else if scale > 6 {
		scale = 6
	}
	return types.T_time.ToTypeWithScale(scale)
}

func isMakeTimeTextType(oid types.T) bool {
	// Binary inputs must take the numeric cast path so hex/bit literal byte
	// semantics are consumed before function-expression evaluation clears IsBin.
	switch oid {
	case types.T_binary, types.T_varbinary, types.T_blob:
		return false
	default:
		return oid.IsMySQLString()
	}
}

func makeTimeCheck(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 3 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	exactSecond := isMakeTimeTextType(inputs[2].Oid) || inputs[2].Oid.IsDecimal()
	exactHour := inputs[0].Oid.IsDecimal()
	exactMinute := inputs[1].Oid.IsDecimal()
	if !isMakeTimeTextType(inputs[0].Oid) && !isMakeTimeTextType(inputs[1].Oid) && !exactHour && !exactMinute && !exactSecond {
		return fixedTypeMatch(overloads, inputs)
	}

	targetOids := []types.T{types.T_float64, types.T_float64, types.T_float64}
	if isMakeTimeTextType(inputs[0].Oid) {
		targetOids[0] = types.T_varchar
	} else if exactHour {
		if inputs[0].Oid == types.T_decimal256 {
			targetOids[0] = types.T_decimal256
		} else {
			targetOids[0] = types.T_decimal128
		}
	}
	if isMakeTimeTextType(inputs[1].Oid) {
		targetOids[1] = types.T_varchar
	} else if exactMinute {
		if inputs[1].Oid == types.T_decimal256 {
			targetOids[1] = types.T_decimal256
		} else {
			targetOids[1] = types.T_decimal128
		}
	}
	if exactSecond {
		targetOids[2] = types.T_varchar
	}
	status, _ := tryToMatch(inputs, targetOids)
	if status == matchFailed {
		return fixedTypeMatch(overloads, inputs)
	}

	for i, ov := range overloads {
		if len(ov.args) != len(targetOids) || ov.args[0] != targetOids[0] || ov.args[1] != targetOids[1] || ov.args[2] != targetOids[2] {
			continue
		}
		if status == matchDirectly && !exactSecond {
			return newCheckResultWithSuccess(i)
		}
		targets := make([]types.Type, len(inputs))
		for j := range targets {
			if inputs[j].Oid == targetOids[j] {
				targets[j] = inputs[j]
			} else {
				targets[j] = targetOids[j].ToType()
				SetTargetScaleFromSource(&inputs[j], &targets[j])
			}
		}
		if exactSecond {
			if inputs[2].Oid.IsDecimal() {
				targets[2].Scale = inputs[2].Scale
			} else {
				targets[2].Scale = -1
			}
		}
		return newCheckResultWithCast(i, targets)
	}
	return newCheckResultWithFailure(failedFunctionParametersWrong)
}

var supportedControlBuiltIns = []FuncNew{
	strictBuiltin(ADD_FAULT_POINT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_varchar}, types.T_bool, AddFaultPoint).asVolatile(),
	),

	// function `disable_fault_injection`
	{
		functionId: DISABLE_FAULT_INJECTION,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:    0,
				args:          []types.T{},
				volatile:      true,
				allowInSchema: true,
				retType:       fixedResult(types.T_bool),
				newOp:         func() executeLogicOfOverload { return DisableFaultInjection },
			},
		},
	},

	// function `enable_fault_injection`
	{
		functionId: ENABLE_FAULT_INJECTION,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:    0,
				args:          []types.T{},
				volatile:      true,
				allowInSchema: true,
				retType:       fixedResult(types.T_bool),
				newOp:         func() executeLogicOfOverload { return EnableFaultInjection },
			},
		},
	},

	strictBuiltin(FAULT_INJECT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_varchar, FaultInject).asVolatile().asRealTime(),
	),

	strictBuiltin(MO_LOGTAIL_APPLIED_TIME,
		fixedOverload(0, []types.T{}, types.T_varchar, moLogtailAppliedTime).asVolatile().asRealTime(),
	),

	strictBuiltin(MO_CTL,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_varchar, MoCtl).asVolatile().asRealTime(),
	),

	// function `mo_enable_memory_usage_detail`
	{
		functionId: MO_ENABLE_MEMORY_USAGE_DETAIL,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, MoEnableMemUsageDetail).asVolatile(),
		},
	},

	// function `mo_disable_memory_usage_detail`
	{
		functionId: MO_DISABLE_MEMORY_USAGE_DETAIL,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, MoDisableMemUsageDetail).asVolatile(),
		},
	},

	// function `remove_fault_point`
	{
		functionId: REMOVE_FAULT_POINT,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_bool, RemoveFaultPoint).asVolatile(),
		},
	},

	strictBuiltin(SLEEP,
		fixedOverload(0, []types.T{types.T_uint64}, types.T_uint8, Sleep[uint64]).asVolatile().asRealTime(),
		fixedOverload(0, []types.T{types.T_float64}, types.T_uint8, Sleep[float64]).asVolatile().asRealTime(),
	),
	strictBuiltin(GET_LOCK,
		fixedOverload(0, []types.T{types.T_varchar, types.T_float64}, types.T_int64, GetLock).asVolatile().asRealTime(),
	),

	strictBuiltin(RELEASE_LOCK,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, ReleaseLock).asVolatile().asRealTime(),
	),

	strictBuiltin(IS_FREE_LOCK,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, IsFreeLock).asVolatile().asRealTime(),
	),

	strictBuiltin(IS_USED_LOCK,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_uint64, IsUsedLock).asVolatile().asRealTime(),
	),

	strictBuiltin(RELEASE_ALL_LOCKS, fixedOverload(0, []types.T{}, types.T_int64, ReleaseAllLocks).asVolatile().asRealTime()),
	// function `trigger_fault_point`
	{
		functionId: TRIGGER_FAULT_POINT,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, TriggerFaultPoint).asVolatile().asRealTime(),
		},
	},

	// function `MO_WIN_TRUNCATE`
	{
		functionId: MO_WIN_TRUNCATE,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_datetime, types.T_int64, types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_datetime.ToTypeWithScale(parameters[0].Scale)
					if typ.Scale > 0 {
						typ.Width = typ.Scale
					}
					return typ
				},
				newOp: func() executeLogicOfOverload { return Truncate },
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_timestamp, types.T_int64, types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_timestamp.ToTypeWithScale(parameters[0].Scale)
					if typ.Scale > 0 {
						typ.Width = typ.Scale
					}
					return typ
				},
				newOp: func() executeLogicOfOverload { return TruncateTimestamp },
			},
		},
	},

	// function `MO_WIN_DIVISOR`
	{
		functionId: MO_WIN_DIVISOR,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_int64, types.T_int64, types.T_int64, types.T_int64}, types.T_int64, Divisor).asVolatile().asRealTime(),
		},
	},

	strictBuiltin(LAST_DAY,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, LastDay),
		fixedOverload(1, []types.T{types.T_char}, types.T_varchar, LastDay),
	),

	strictBuiltin(MAKEDATE, fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_varchar, MakeDateString)),

	// function `MAKETIME`
	{
		functionId: MAKETIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    makeTimeCheck,
		Overloads: []overload{
			typedOverload(0, []types.T{types.T_int64, types.T_int64, types.T_int64}, makeTimeReturnType, MakeTime),
			typedOverload(1, []types.T{types.T_uint64, types.T_uint64, types.T_uint64}, makeTimeReturnType, MakeTime),
			typedOverload(2, []types.T{types.T_float64, types.T_float64, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(3, []types.T{types.T_int32, types.T_int32, types.T_int32}, makeTimeReturnType, MakeTime),
			typedOverload(4, []types.T{types.T_uint32, types.T_uint32, types.T_uint32}, makeTimeReturnType, MakeTime),
			typedOverload(5, []types.T{types.T_varchar, types.T_float64, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(6, []types.T{types.T_float64, types.T_varchar, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(7, []types.T{types.T_varchar, types.T_varchar, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(8, []types.T{types.T_float64, types.T_float64, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(9, []types.T{types.T_varchar, types.T_float64, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(10, []types.T{types.T_float64, types.T_varchar, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(11, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(12, []types.T{types.T_decimal128, types.T_float64, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(13, []types.T{types.T_decimal128, types.T_varchar, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(14, []types.T{types.T_decimal128, types.T_decimal128, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(15, []types.T{types.T_decimal128, types.T_float64, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(16, []types.T{types.T_decimal128, types.T_varchar, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(17, []types.T{types.T_decimal128, types.T_decimal128, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(18, []types.T{types.T_float64, types.T_decimal128, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(19, []types.T{types.T_varchar, types.T_decimal128, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(20, []types.T{types.T_float64, types.T_decimal128, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(21, []types.T{types.T_varchar, types.T_decimal128, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(22, []types.T{types.T_decimal256, types.T_float64, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(23, []types.T{types.T_decimal256, types.T_varchar, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(24, []types.T{types.T_decimal256, types.T_decimal128, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(25, []types.T{types.T_decimal256, types.T_decimal256, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(26, []types.T{types.T_decimal256, types.T_float64, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(27, []types.T{types.T_decimal256, types.T_varchar, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(28, []types.T{types.T_decimal256, types.T_decimal128, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(29, []types.T{types.T_decimal256, types.T_decimal256, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(30, []types.T{types.T_float64, types.T_decimal256, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(31, []types.T{types.T_varchar, types.T_decimal256, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(32, []types.T{types.T_decimal128, types.T_decimal256, types.T_float64}, makeTimeReturnType, MakeTime),
			typedOverload(33, []types.T{types.T_float64, types.T_decimal256, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(34, []types.T{types.T_varchar, types.T_decimal256, types.T_varchar}, makeTimeReturnType, MakeTime),
			typedOverload(35, []types.T{types.T_decimal128, types.T_decimal256, types.T_varchar}, makeTimeReturnType, MakeTime),
		},
	},

	versionedPeriodBuiltin(PERIOD_ADD, legacyPeriodAdd, PeriodAdd),
	versionedPeriodBuiltin(PERIOD_DIFF, legacyPeriodDiff, PeriodDiff),

	strictBuiltin(SEC_TO_TIME,
		fixedOverload(0, []types.T{types.T_int64}, types.T_time, SecToTime),
		fixedOverload(1, []types.T{types.T_uint64}, types.T_time, SecToTime),
		fixedOverload(2, []types.T{types.T_float64}, types.T_time, SecToTime),
	),
}

var supportedOthersBuiltIns = []FuncNew{
	strictBuiltin(BUILD_VERSION, fixedOverload(0, nil, types.T_timestamp, BuildVersion).asRealTime()),

	strictBuiltin(CHARSET, fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, Charset).asVolatile().asRealTime()),

	strictBuiltin(COLLATION,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, Collation).asVolatile().asRealTime(),
	),

	strictBuiltin(INET6_ATON,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_varbinary, Inet6Aton).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_char}, types.T_varbinary, Inet6Aton).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_text}, types.T_varbinary, Inet6Aton).asVolatile().asRealTime(),
	),

	strictBuiltin(INET6_NTOA,
		fixedOverload(0, []types.T{types.T_varbinary}, types.T_varchar, Inet6Ntoa).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_binary}, types.T_varchar, Inet6Ntoa).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_blob}, types.T_varchar, Inet6Ntoa).asVolatile().asRealTime(),
	),

	strictBuiltin(INET_ATON,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_uint64, InetAton).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_char}, types.T_uint64, InetAton).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_text}, types.T_uint64, InetAton).asVolatile().asRealTime(),
	),

	strictBuiltin(INET_NTOA,
		fixedOverload(0, []types.T{types.T_uint64}, types.T_varchar, InetNtoa).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_uint32}, types.T_varchar, InetNtoa).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_int64}, types.T_varchar, InetNtoa).asVolatile().asRealTime(),
		fixedOverload(3, []types.T{types.T_int32}, types.T_varchar, InetNtoa).asVolatile().asRealTime(),
	),

	// function `interval`
	{
		functionId: INTERVAL,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    builtInIntervalCheck,
		Overloads: []overload{
			fixedOverload(0, nil, types.T_int64, builtInInterval),
		},
	},

	strictBuiltin(IS_IPV4,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, IsIPv4).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_char}, types.T_int64, IsIPv4).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_text}, types.T_int64, IsIPv4).asVolatile().asRealTime(),
	),

	strictBuiltin(IS_IPV6,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, IsIPv6).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_char}, types.T_int64, IsIPv6).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_text}, types.T_int64, IsIPv6).asVolatile().asRealTime(),
	),

	strictBuiltin(IS_IPV4_COMPAT,
		fixedOverload(0, []types.T{types.T_varbinary}, types.T_int64, IsIPv4Compat).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_binary}, types.T_int64, IsIPv4Compat).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_blob}, types.T_int64, IsIPv4Compat).asVolatile().asRealTime(),
	),

	strictBuiltin(IS_IPV4_MAPPED,
		fixedOverload(0, []types.T{types.T_varbinary}, types.T_int64, IsIPv4Mapped).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_binary}, types.T_int64, IsIPv4Mapped).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_blob}, types.T_int64, IsIPv4Mapped).asVolatile().asRealTime(),
	),

	strictBuiltin(CONNECTION_ID, fixedOverload(0, []types.T{}, types.T_uint64, ConnectionID).asRealTime()),

	strictBuiltin(CURRENT_ACCOUNT_ID, fixedOverload(0, []types.T{}, types.T_uint32, builtInCurrentAccountID)),

	strictBuiltin(CURRENT_ACCOUNT_NAME, fixedOverload(0, []types.T{}, types.T_varchar, builtInCurrentAccountName)),

	strictBuiltin(CURRENT_ROLE, fixedOverload(0, []types.T{}, types.T_varchar, builtInCurrentRole)),

	strictBuiltin(CURRENT_ROLE_ID, fixedOverload(0, []types.T{}, types.T_uint32, builtInCurrentRoleID)),

	strictBuiltin(CURRENT_USER_ID, fixedOverload(0, []types.T{}, types.T_uint32, builtInCurrentUserID)),

	strictBuiltin(CURRENT_ROLE_NAME, fixedOverload(0, []types.T{}, types.T_varchar, builtInCurrentRoleName).asRealTime()),

	strictBuiltin(CURRENT_USER_NAME, fixedOverload(0, []types.T{}, types.T_varchar, builtInCurrentUserName)),

	// function `Database`, `schema`
	strictBuiltin(DATABASE, fixedOverload(0, nil, types.T_varchar, builtInDatabase).asVolatile().asRealTime()),

	strictBuiltin(FOUND_ROWS, fixedOverload(0, []types.T{}, types.T_uint64, FoundRows).asVolatile()),

	strictBuiltin(GIT_VERSION, fixedOverload(0, nil, types.T_varchar, GitVersion).asRealTime()),

	// function `hash_value`
	// XXX may be used for hash bucket splitting
	{
		functionId: HASH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) > 0 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_int64, builtInHash),
		},
	},

	// function `hash_partition`
	{
		functionId: HASH_PARTITION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) > 0 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_uint64, builtInHashPartition),
		},
	},

	// function `name_const`
	{
		functionId: NAME_CONST,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) != 2 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					if parameters[1].Oid == types.T_any {
						return types.T_varchar.ToType()
					}
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return builtInNameConst },
			},
		},
	},

	// function `icu_version`
	strictBuiltin(ICULIBVERSION, fixedOverload(0, []types.T{}, types.T_varchar, ICULIBVersion)),

	// function `if`, `iff`
	{
		functionId: IFF,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    iffCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() executeLogicOfOverload { return iffFn },
			},
		},
	},

	// function `internal_auto_increment`
	// 'internal_auto_increment' is used to obtain the current auto_increment column value of the table under the specified database
	strictBuiltin(INTERNAL_AUTO_INCREMENT,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_uint64, builtInInternalAutoIncrement).asVolatile(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_uint64, builtInInternalAutoIncrement).asVolatile(),
	),

	// function `mo_is_legacy_temporary_table`
	// Used by catalog metadata predicates while pre-marker temporary rows can
	// remain alive across an asynchronous tenant upgrade.
	{
		functionId: MO_IS_LEGACY_TEMPORARY_TABLE,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar}, types.T_bool, builtInIsLegacyTemporaryTable),
		},
	},

	{
		functionId: IVF_EXACT_PK_IN,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    checkIvfExactPKIn,
		Overloads: []overload{
			{
				overloadId: 0,
				retType: func([]types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOpWithFree: newIvfExactPKIn,
			},
		},
	},

	{
		functionId: CONSTRAINT_KEY,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		Overloads: []overload{
			typedOverload(0, []types.T{types.T_float32}, constraintKeyType, floatConstraintKey[float32]),
			typedOverload(1, []types.T{types.T_float64}, constraintKeyType, floatConstraintKey[float64]),
			typedOverload(2, []types.T{types.T_varchar}, constraintKeyType, tupleConstraintKey),
			typedOverload(3, []types.T{types.T_varbinary}, constraintKeyType, tupleConstraintKey),
		},
	},
	{
		functionId: INDEX_BINARY_PREFIX,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			typedOverload(0, []types.T{types.T_varbinary, types.T_int64}, ReturnFirstArgType, IndexBinaryPrefix),
			fixedOverload(1, []types.T{types.T_binary, types.T_int64}, types.T_varbinary, IndexBinaryPrefix),
			fixedOverload(2, []types.T{types.T_blob, types.T_int64}, types.T_varbinary, IndexBinaryPrefix),
		},
	},
	{
		functionId: IVF_F32_L2_SCORE,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_float64},
			retType:    fixedResult(types.T_float64),
			newOp: func() executeLogicOfOverload {
				return func(inputs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
					return opUnaryFixedToFixed(inputs, result, proc, length, metric.RoundDistanceToElemDomain, selectList)
				}
			},
		}, {
			overloadId: 1,
			args:       []types.T{types.T_float64, types.T_varchar},
			retType:    fixedResult(types.T_float64),
			newOp: func() executeLogicOfOverload {
				return func(inputs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
					return opBinaryFixedStrToFixedWithErrorCheck(inputs, result, proc, length, metric.SQLDistanceF64, selectList)
				}
			},
		}, fixedOverload(2, []types.T{types.T_array_float64, types.T_array_float64}, types.T_float64, ivfF64RankInnerProduct)},
	},

	strictBuiltin(MO_INDEX_SUB_PART,
		// Retained prefix length of one index part from
		// mo_catalog.mo_indexes.algo_params; SQL NULL without a
		// retained prefix.
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, builtInInternalIndexSubPart).asVolatile(),
	),

	strictBuiltin(INTERNAL_CHAR_LENGTH,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, builtInInternalCharLength).asVolatile(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, builtInInternalCharLength).asVolatile(),
	),

	strictBuiltin(INTERNAL_CHAR_SIZE,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, builtInInternalCharSize).asVolatile(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, builtInInternalCharSize).asVolatile(),
	),

	strictBuiltin(INTERNAL_COLUMN_CHARACTER_SET,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, builtInInternalCharacterSet).asVolatile(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, builtInInternalCharacterSet).asVolatile(),
		fixedOverload(2, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar}, types.T_int64, builtInInternalCharacterSet).asVolatile(),
	),

	strictBuiltin(INTERNAL_DATETIME_SCALE,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, builtInInternalDatetimeScale).asVolatile(),
	),

	strictBuiltin(INTERNAL_NUMERIC_PRECISION,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, builtInInternalNumericPrecision).asVolatile(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, builtInInternalNumericPrecision).asVolatile(),
	),

	strictBuiltin(INTERNAL_NUMERIC_SCALE,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, builtInInternalNumericScale).asVolatile(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, builtInInternalNumericScale).asVolatile(),
	),

	strictBuiltin(LAST_INSERT_ID,
		fixedOverload(0, []types.T{}, types.T_uint64, LastInsertID).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_uint64}, types.T_uint64, SetLastInsertID).asVolatile().asRealTime(),
	),

	// function `last_kafka_message_id`: the offset of the last message a
	// completed Kafka external-table scan returned in this session (NULL
	// before any scan). Feed it back as __mo_read_start_id for exactly-once
	// chaining. See docs/cn/kafka_exttab.md.
	strictBuiltin(LAST_KAFKA_MESSAGE_ID,
		fixedOverload(0, []types.T{}, types.T_int64, builtInLastKafkaMessageID).asVolatile().asRealTime(),
	),

	// function `last_query_id`, `last_uuid`
	strictBuiltin(LAST_QUERY_ID,
		fixedOverload(0, []types.T{}, types.T_varchar, LastQueryIDWithoutParam).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_int64}, types.T_varchar, LastQueryID).asVolatile().asRealTime(),
	),

	// function `load_file`
	// confused function.
	strictBuiltin(LOAD_FILE,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_text, LoadFile).asVolatile(),
		fixedOverload(1, []types.T{types.T_char}, types.T_text, LoadFile).asVolatile(),
		fixedOverload(2, []types.T{types.T_datalink}, types.T_text, LoadFileDatalink).asVolatile(),
	),

	{
		functionId: CHECK_ASYNC_DATALINK_SOURCE,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads:  []overload{fixedOverload(0, []types.T{types.T_datalink, types.T_bool}, types.T_bool, CheckAsyncDatalinkSource).asVolatile()},
	},
	// function `load_text`
	// Like load_file but returns the datalink's EXTRACTED plain text (PDF/DOCX
	// parsed via GetPlainText), not the raw bytes — so it yields the same text the
	// fulltext index build indexes. Used by fulltext2 CDC datalink resolution.
	strictBuiltin(LOAD_TEXT,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_text, LoadText).asVolatile(),
		fixedOverload(1, []types.T{types.T_char}, types.T_text, LoadText).asVolatile(),
		fixedOverload(2, []types.T{types.T_datalink}, types.T_text, LoadText).asVolatile(),
	),

	// function `save_file`
	// confused function.
	strictBuiltin(SAVE_FILE,
		fixedOverload(0, []types.T{types.T_datalink, types.T_varchar}, types.T_int64, WriteFileDatalink).asVolatile(),
		fixedOverload(1, []types.T{types.T_datalink, types.T_char}, types.T_int64, WriteFileDatalink).asVolatile(),
		fixedOverload(2, []types.T{types.T_datalink, types.T_text}, types.T_int64, WriteFileDatalink).asVolatile(),
	),

	// function `mo_memory_usage`
	{
		functionId: MO_MEMORY_USAGE,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, MoMemUsage).asVolatile().asRealTime(),
		},
	},
	// function `mo_memory`
	{
		functionId: MO_MEMORY,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, MoMemory).asVolatile().asRealTime(),
		},
	},
	// function `mo_cpu`
	{
		functionId: MO_CPU,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, MoCPU).asVolatile().asRealTime(),
		},
	},
	// function `mo_cpu_dump`
	{
		functionId: MO_CPU_DUMP,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, MoCPUDump).asVolatile().asRealTime(),
		},
	},

	strictBuiltin(MO_SHOW_VISIBLE_BIN,
		fixedOverload(0, []types.T{types.T_varchar, types.T_uint8}, types.T_varchar, builtInMoShowVisibleBin).asVolatile(),
	),

	strictBuiltin(MO_SHOW_VISIBLE_BIN_ENUM,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_varchar, builtInMoShowVisibleBinEnum).asVolatile(),
	),

	// function `mo_show_col_qunique`
	strictBuiltin(MO_SHOW_COL_UNIQUE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_bool, builtInMoShowColUnique).asVolatile(),
	),

	strictBuiltin(UNICODE_CI_KEY,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_varbinary, unicodeCIKey),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, unicodeCICompare),
		overload{overloadId: 2, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, retType: fixedResult(types.T_bool), newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
	),
	strictBuiltin(UNICODE_CI_LIKE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_bool, unicodeCILike),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_bool, unicodeCICharacterLike),
		fixedOverload(2, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_bool}, types.T_bool, unicodeCICharacterLike),
	),
	strictBuiltin(ENUM_GENERAL_CI_KEY, fixedOverload(0, []types.T{types.T_varchar}, types.T_varbinary, enumGeneralCIKey)),
	strictBuiltin(ENUM_GENERAL_CI_COMPARE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, enumGeneralCICompare), overload{
			overloadId: 1,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_bool),
			newOp:      func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) },
		},
	),
	{
		functionId: ENUM_PARAM_COMPARE,
		class:      plan.Function_PRODUCE_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads:  []overload{fixedOverload(0, []types.T{types.T_enum, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_bool, types.T_int64, types.T_int64}, types.T_int64, memberParamCompare[types.Enum]).asVolatile(), fixedOverload(1, []types.T{types.T_uint64, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_bool, types.T_int64, types.T_int64}, types.T_int64, memberParamCompare[uint64]).asVolatile()},
	},
	strictBuiltin(COLLATION_UTF8_BIN_KEY,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_varbinary, collationUTF8BinKey),
	),
	strictBuiltin(COLLATION_UTF8_BIN_COMPARE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, collationUTF8BinCompare), overload{
			overloadId: 1,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    fixedResult(types.T_bool),
			newOp:      func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) },
		},
	),

	strictBuiltin(CAST_INDEX_TO_VALUE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_enum}, types.T_varchar, CastIndexToValue).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_enum, types.T_int64}, types.T_varchar, CastIndexToValue).asVolatile().asRealTime(),
	),

	strictBuiltin(CAST_VALUE_TO_INDEX,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_enum, castReleasedValueToIndex).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar, types.T_int64}, types.T_enum, castReleasedValueToIndex).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64}, types.T_enum, CastValueToIndex).asVolatile().asRealTime(),
		fixedOverload(3, []types.T{types.T_varchar, types.T_enum, types.T_int64, types.T_int64,
			types.T_varchar, types.T_int64}, types.T_enum, castEnumToEnum).asVolatile().asRealTime(),
		fixedOverload(4, []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar}, types.T_enum, CastValueToIndex).asVolatile().asRealTime(),
	),

	// Internal conversion of an ENUM display value to its canonical ordinal.
	strictBuiltin(ENUM_DISPLAY_TO_INDEX,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_int64}, types.T_enum, EnumDisplayToIndex).asVolatile().asRealTime(),
	),

	strictBuiltin(CAST_INDEX_VALUE_TO_INDEX,
		fixedOverload(0, []types.T{types.T_varchar, types.T_uint16}, types.T_enum, CastIndexValueToIndex).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_uint16, types.T_int64}, types.T_enum, CastIndexValueToIndex).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_varchar, types.T_int64}, types.T_enum, castNumericToEnum[int64]).asVolatile().asRealTime(),
		fixedOverload(3, []types.T{types.T_varchar, types.T_uint64}, types.T_enum, castNumericToEnum[uint64]).asVolatile().asRealTime(),
		fixedOverload(4, []types.T{types.T_varchar, types.T_int64, types.T_int64}, types.T_enum, castNumericToEnum[int64]).asVolatile().asRealTime(),
		fixedOverload(5, []types.T{types.T_varchar, types.T_uint64, types.T_int64}, types.T_enum, castNumericToEnum[uint64]).asVolatile().asRealTime(),
		fixedOverload(6, []types.T{types.T_varchar, types.T_float64}, types.T_enum, castNumericToEnum[float64]).asVolatile().asRealTime(),
		fixedOverload(7, []types.T{types.T_varchar, types.T_float64, types.T_int64}, types.T_enum, castNumericToEnum[float64]).asVolatile().asRealTime(),
	),

	strictBuiltin(CAST_INDEX_TO_SET_VALUE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_uint64}, types.T_varchar, CastSetIndexToValue).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_uint64, types.T_int64}, types.T_varchar, CastSetIndexToValue).asVolatile().asRealTime(),
	),

	strictBuiltin(CAST_SET_VALUE_TO_INDEX,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_uint64, CastSetValueToIndex).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_varchar, types.T_int64}, types.T_uint64, CastSetValueToIndex).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64}, types.T_uint64, CastSetValueToIndex).asVolatile().asRealTime(),
		fixedOverload(3, []types.T{types.T_varchar, types.T_uint64, types.T_varchar, types.T_int64, types.T_int64}, types.T_uint64, castSetToSet).asVolatile().asRealTime(),
	),

	strictBuiltin(CAST_SET_INDEX_VALUE_TO_INDEX,
		fixedOverload(0, []types.T{types.T_varchar, types.T_uint64}, types.T_uint64, CastSetIndexValueToIndex).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{types.T_varchar, types.T_uint64, types.T_int64}, types.T_uint64, CastSetIndexValueToIndex).asVolatile().asRealTime(),
		fixedOverload(2, []types.T{types.T_varchar, types.T_int64, types.T_int64}, types.T_uint64, castNumericToSet[int64]).asVolatile().asRealTime(),
		fixedOverload(3, []types.T{types.T_varchar, types.T_float64, types.T_int64}, types.T_uint64, castNumericToSet[float64]).asVolatile().asRealTime(),
	),

	strictBuiltin(CAST_GEOMETRY_TO_SUBTYPE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_geometry}, types.T_geometry, CastGeometryToSubtype).asVolatile().asRealTime(),
		overload{
			// GEOMETRY32 source (e.g. inserting st_point32(...) into a
			// point32 subtype column). The eval re-encodes float32 WKB via the
			// "32:" prefix the binder adds to the subtype metadata.
			overloadId:      1,
			args:            []types.T{types.T_varchar, types.T_geometry32},
			volatile:        true,
			realTimeRelated: true,
			retType: func(parameters []types.Type) types.Type {
				return types.T_geometry32.ToType()
			},
			newOp: func() executeLogicOfOverload {
				return CastGeometryToSubtype
			},
		},
	),

	strictBuiltin(CAST_JSON_TO_ARRAY,
		fixedOverload(0, []types.T{types.T_varchar, types.T_json}, types.T_json, CastJsonToArray).asVolatile().asRealTime(),
	),

	strictBuiltin(CAST_NANO_TO_TIMESTAMP,
		fixedOverload(0, []types.T{types.T_int64}, types.T_varchar, CastNanoToTimestamp).asVolatile().asRealTime(),
	),

	strictBuiltin(CAST_RANGE_VALUE_UNIT,
		fixedOverload(0, []types.T{types.T_uint8, types.T_varchar}, types.T_int64, CastRangeValueUnit),
	),

	strictBuiltin(MO_TABLE_ROWS,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, MoTableRows).asVolatile().asRealTime(),
	),

	strictBuiltin(MO_TABLE_SIZE,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar}, types.T_int64, MoTableSize).asVolatile().asRealTime(),
	),

	strictBuiltin(MO_TABLE_COL_MAX,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_varchar, MoTableColMax).asVolatile().asRealTime(),
	),

	strictBuiltin(MO_TABLE_COL_MIN,
		fixedOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, types.T_varchar, MoTableColMin).asVolatile().asRealTime(),
	),

	strictBuiltin(ROLES_GRAPHML, fixedOverload(0, []types.T{}, types.T_varchar, RolesGraphml)),

	strictBuiltin(ROW_COUNT, fixedOverload(0, []types.T{}, types.T_int64, RowCount).asVolatile().asRealTime()),

	// sequence related functions
	strictBuiltin(NEXTVAL, fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, Nextval).asVolatile().asRealTime()),
	strictBuiltin(SETVAL,
		fixedOverload(0, []types.T{
			types.T_varchar,
			types.T_varchar,
		}, types.T_varchar, Setval).asVolatile().asRealTime(),
		fixedOverload(1, []types.T{
			types.T_varchar,
			types.T_varchar,
			types.T_bool,
		}, types.T_varchar, Setval).asVolatile().asRealTime(),
	),
	strictBuiltin(CURRVAL, fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, Currval).asVolatile().asRealTime()),
	// function lastval
	strictBuiltin(LASTVAL, fixedOverload(0, nil, types.T_varchar, Lastval).asVolatile().asRealTime()),

	// function `user`, `system_user`, "current_user", "session_user"
	strictBuiltin(USER, fixedOverload(0, []types.T{}, types.T_varchar, User).asVolatile()),

	// esql_tvf / sql_tvf connection management. Volatile so the connect side
	// effect runs and is never constant-folded.
	{
		functionId: ESQL_TVF_CONNECT,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, builtInEsqlTvfConnect).asVolatile(),
		},
	},
	{
		functionId: SQL_TVF_CONNECT,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, builtInSqlTvfConnect).asVolatile(),
		},
	},
	{
		functionId: ESQL_TVF_DISCONNECT,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_bool, builtInEsqlTvfDisconnect).asVolatile(),
		},
	},
	{
		functionId: SQL_TVF_DISCONNECT,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_bool, builtInSqlTvfDisconnect).asVolatile(),
		},
	},
	strictBuiltin(UUID, fixedOverload(0, nil, types.T_uuid, builtInUUID).asVolatile()),

	strictBuiltin(IS_UUID,
		fixedOverload(0, []types.T{types.T_varchar}, types.T_bool, builtInIsUUID),
		fixedOverload(1, []types.T{types.T_text}, types.T_bool, builtInIsUUID),
	),

	// function `uuid_to_bin`
	{
		functionId: UUID_TO_BIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 1 && len(inputs) != 2 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			castTypes := make([]types.Type, len(inputs))
			copy(castTypes, inputs)
			needCast := false
			if !inputs[0].Oid.IsMySQLString() {
				castTypes[0] = types.T_varchar.ToType()
				needCast = true
			}
			if len(inputs) == 2 && !uuidSwapFlagTypeSupported(inputs[1]) {
				castTypes[1] = types.T_float64.ToType()
				needCast = true
			}
			if needCast {
				return newCheckResultWithCast(0, castTypes)
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_varbinary, builtInUUIDToBin),
		},
	},

	// function `bin_to_uuid`
	{
		functionId: BIN_TO_UUID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 1 && len(inputs) != 2 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			castTypes := make([]types.Type, len(inputs))
			copy(castTypes, inputs)
			needCast := false
			switch inputs[0].Oid {
			case types.T_binary, types.T_varbinary, types.T_blob:
			default:
				castTypes[0] = types.T_varbinary.ToType()
				needCast = true
			}
			if len(inputs) == 2 && !uuidSwapFlagTypeSupported(inputs[1]) {
				castTypes[1] = types.T_float64.ToType()
				needCast = true
			}
			if needCast {
				return newCheckResultWithCast(0, castTypes)
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_varchar, builtInBinToUUID),
		},
	},

	// function `values`
	{
		functionId: VALUES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			typedOverload(0, nil, ReturnFirstArgType, Values),
		},
	},

	strictBuiltin(VERSION, fixedOverload(0, nil, types.T_varchar, Version).asRealTime()),

	// function `assert`
	{
		functionId: ASSERT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 3 {
				if inputs[0].Oid != types.T_bool || !inputs[1].Oid.IsMySQLString() || !inputs[2].Oid.IsMySQLString() {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				return newCheckResultWithSuccess(2)
			}

			if len(inputs) == 4 {
				if inputs[0].Oid != types.T_bool || !inputs[1].Oid.IsMySQLString() || !inputs[2].Oid.IsMySQLString() || !inputs[3].Oid.IsMySQLString() {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				return newCheckResultWithSuccess(1)
			}

			if len(inputs) == 2 {
				if inputs[0].Oid != types.T_bool || !inputs[1].Oid.IsMySQLString() {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType:    fixedResult(types.T_bool),
				newOp: func() executeLogicOfOverload {
					return func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) error {
						checkFlags := vector.GenerateFunctionFixedTypeParameter[bool](parameters[0])
						errMsgs := vector.GenerateFunctionStrParameter(parameters[1])
						value2, null := errMsgs.GetStrValue(0)
						if null {
							return moerr.NewInternalError(proc.Ctx, "the second parameter of assert() should not be null")
						}
						errMsg := functionUtil.QuickBytesToStr(value2)

						res := vector.MustFunctionResult[bool](result)
						for i := uint64(0); i < uint64(length); i++ {
							flag, isNull := checkFlags.GetValue(i)
							if isNull || !flag {
								return moerr.NewInternalError(proc.Ctx, errMsg)
							}
							res.AppendMustValue(true)
						}
						return nil
					}
				},
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) error {
						checkFlags := vector.GenerateFunctionFixedTypeParameter[bool](parameters[0])
						sourceValues := vector.GenerateFunctionStrParameter(parameters[1])
						columnNames := vector.GenerateFunctionStrParameter(parameters[2])
						columnTypes := vector.GenerateFunctionStrParameter(parameters[3])
						// do a safe check
						if columnNames.WithAnyNullValue() {
							return moerr.NewInternalError(proc.Ctx, "the third parameter of assert() should not be null")
						}
						res := vector.MustFunctionResult[bool](result)
						loopLength := uint64(length)

						// bad design.
						castFlag := parameters[1].GetType().Width == types.MaxVarcharLen
						if castFlag {
							for i := uint64(0); i < loopLength; i++ {
								flag, null1 := checkFlags.GetValue(i)
								if null1 || !flag {
									value, null2 := sourceValues.GetStrValue(i)
									col, _ := columnNames.GetStrValue(i)
									coltypes, _ := columnTypes.GetStrValue(i)
									if !null2 {
										tuples, _, schema, err := types.DecodeTuple(value)
										scales := make([]int32, max(len(coltypes), len(schema)))
										for j := range coltypes {
											scales[j] = int32(coltypes[j])
										}
										if err == nil { // complex key
											return moerr.NewDuplicateEntry(proc.Ctx, tuples.ErrString(scales), string(col))
										}
										return moerr.NewDuplicateEntry(proc.Ctx, string(value), string(col))
									}
									return moerr.NewBadNullError(proc.Ctx, string(col))
								}
								res.AppendMustValue(true)
							}
						} else {
							for i := uint64(0); i < loopLength; i++ {
								flag, null1 := checkFlags.GetValue(i)
								if null1 || !flag {
									value, null2 := sourceValues.GetStrValue(i)
									col, _ := columnNames.GetStrValue(i)
									if !null2 {
										return moerr.NewDuplicateEntry(proc.Ctx, string(value), string(col))
									}
									return moerr.NewBadNullError(proc.Ctx, string(col))
								}
								res.AppendMustValue(true)
							}
						}
						return nil
					}
				},
			},
			{
				overloadId: 2,
				retType:    fixedResult(types.T_bool),
				newOp: func() executeLogicOfOverload {
					return func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) error {
						checkFlags := vector.GenerateFunctionFixedTypeParameter[bool](parameters[0])
						errMsgs := vector.GenerateFunctionStrParameter(parameters[1])
						errTypes := vector.GenerateFunctionStrParameter(parameters[2])
						value2, null := errMsgs.GetStrValue(0)
						if null {
							return moerr.NewInternalError(proc.Ctx, "the second parameter of assert() should not be null")
						}
						errMsg := functionUtil.QuickBytesToStr(value2)
						value3, null := errTypes.GetStrValue(0)
						if null {
							return moerr.NewInternalError(proc.Ctx, "the third parameter of assert() should not be null")
						}
						errType := functionUtil.QuickBytesToStr(value3)

						res := vector.MustFunctionResult[bool](result)
						for i := uint64(0); i < uint64(length); i++ {
							flag, isNull := checkFlags.GetValue(i)
							if isNull || !flag {
								if errType == "bad_null" {
									return moerr.NewBadNullError(proc.Ctx, errMsg)
								}
								if errType == "fk_ignore_no_referenced_row" || errType == "fk_ignore_row_is_referenced" {
									code := moerr.ER_NO_REFERENCED_ROW_2
									if errType == "fk_ignore_row_is_referenced" {
										code = moerr.ER_ROW_IS_REFERENCED_2
									}
									if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil {
										warnings.AddWarning(code, func() string { return errMsg })
									}
									res.AppendMustValue(false)
									continue
								}
								if errType == "fk_no_referenced_row" {
									return moerr.NewErrFKNoReferencedRow2(proc.Ctx)
								}
								if errType == "fk_row_is_referenced" {
									return moerr.NewErrFKRowIsReferenced(proc.Ctx)
								}
								if errType == "unsupported_dml" {
									return moerr.NewUnsupportedDML(proc.Ctx, "%s", errMsg)
								}
								if errType == "fk_ambiguous_parent_mapping" || errType == "fk_action_not_supported" {
									return moerr.NewNotSupported(proc.Ctx, errMsg)
								}
								return moerr.NewInternalError(proc.Ctx, errMsg)
							}
							res.AppendMustValue(true)
						}
						return nil
					}
				},
			},
			{
				overloadId:       DroppedDefaultOverload,
				sessionDependent: true,
				retType:          func(args []types.Type) types.Type { return args[1] },
				newOp:            func() executeLogicOfOverload { return droppedDefault },
			},
		},
	},

	// function `_check_constraint_assert`
	{
		functionId: CHECK_CONSTRAINT_ASSERT,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_bool, types.T_varchar}, types.T_bool, checkConstraintAssert),
			{
				// The third argument selects row rejection at the planner's
				// CHECK filter. An enclosing statement cannot change overload 0.
				overloadId: 1,
				args:       []types.T{types.T_bool, types.T_varchar, types.T_bool},
				volatile:   true,
				retType:    func([]types.Type) types.Type { return types.T_bool.ToType() },
				newOp:      func() executeLogicOfOverload { return checkConstraintAssert },
			},
			fixedOverload(2, []types.T{types.T_bool, types.T_varchar, types.T_bool, types.T_int64}, types.T_bool, checkConstraintAssert).asVolatile(),
		},
	},

	// function `isempty`
	{
		functionId: ISEMPTY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 1 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType:    fixedResult(types.T_bool),
				newOp: func() executeLogicOfOverload {
					return func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) error {
						isEmpty := parameters[0].Length() == 0
						res := vector.MustFunctionResult[bool](result)
						for i := uint64(0); i < uint64(length); i++ {
							res.AppendMustValue(isEmpty)
						}
						return nil
					}
				},
			},
		},
	},

	// function `not_in_rows`
	{
		functionId: NOT_IN_ROWS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 2 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			if inputs[0].Oid != types.T_Rowid || inputs[1].Oid != types.T_Rowid {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) error {
						leftRow := vector.GenerateFunctionFixedTypeParameter[types.Rowid](parameters[0])
						rightRow := vector.GenerateFunctionFixedTypeParameter[types.Rowid](parameters[1])
						res := vector.MustFunctionResult[bool](result)

						var rightRowIdMap map[types.Rowid]struct{}
						if rightRow.WithAnyNullValue() {
							rightRowIdMap = make(map[types.Rowid]struct{})
						} else {
							// XXX not sure, but row_id may not be duplicated I think.
							rightRowIdMap = make(map[types.Rowid]struct{}, length)
						}

						loopLength := uint64(length)
						for i := uint64(0); i < loopLength; i++ {
							rightRowId, isNull := rightRow.GetValue(i)
							if !isNull {
								rightRowIdMap[rightRowId] = struct{}{}
							}
						}

						for i := uint64(0); i < loopLength; i++ {
							leftRowId, isNull := leftRow.GetValue(i)
							notInRows := false
							if !isNull {
								if _, ok := rightRowIdMap[leftRowId]; !ok {
									notInRows = true
								}
							}
							res.AppendMustValue(notInRows)
						}
						return nil
					}
				},
			},
		},
	},

	// function `python_user_defined_function`
	{
		functionId: PYTHON_UDF,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    checkPythonUdf,
		Overloads: []overload{
			{
				overloadId:    0,
				volatile:      true,
				allowInSchema: true,
				retType:       pythonUdfRetType,
				newOp:         func() executeLogicOfOverload { return runPythonUdf },
			},
		},
	},

	strictBuiltin(BITMAP_BIT_POSITION, fixedOverload(0, []types.T{types.T_uint64}, types.T_uint64, BitmapBitPosition)),

	strictBuiltin(BITMAP_BUCKET_NUMBER, fixedOverload(0, []types.T{types.T_uint64}, types.T_uint64, BitmapBucketNumber)),

	strictBuiltin(BITMAP_COUNT, fixedOverload(0, []types.T{types.T_varbinary}, types.T_uint64, BitmapCount)),

	// function `HLL_CARDINALITY`
	{
		functionId: HLL_CARDINALITY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 1 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			switch inputs[0].Oid {
			case types.T_any:
				return newCheckResultWithCast(0, []types.Type{types.T_varbinary.ToType()})
			case types.T_binary, types.T_varbinary, types.T_blob:
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, nil, types.T_uint64, HllCardinality),
		},
	},

	strictBuiltin(SHA1, fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, SHA1Func)),

	// function 'grouping'
	{
		functionId: GROUPING,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) >= 1 {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		Overloads: []overload{
			fixedOverload(0, []types.T{types.T_varchar}, types.T_int64, GroupingFunc),
		},
	},

	// function `FULLTEXT_MATCH`
	{
		functionId: FULLTEXT_MATCH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: fulltextOverloads,
	},
	{
		functionId: FULLTEXT_MATCH_SCORE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: fulltextOverloads,
	},

	strictBuiltin(MO_TUPLE_EXPR, fixedOverload(0, []types.T{types.T_varchar}, types.T_varchar, MoTupleExpr)),
}

// Both MATCH variants return a score. They share these read-only
// signatures in plan order, first by key count and then by key type.
var fulltextOverloads = func() []overload {
	keys := [...]types.T{types.T_varchar, types.T_char, types.T_text, types.T_json, types.T_datalink}
	const n = len(keys)
	overloads := make([]overload, 0, n+n*n+n*n*n)
	add := func(args ...types.T) {
		overloads = append(overloads, overload{
			overloadId: len(overloads),
			args:       args,
			retType:    fixedResult(types.T_float32),
			newOp:      func() executeLogicOfOverload { return fullTextMatchScore },
		})
	}
	for _, a := range keys {
		add(types.T_varchar, types.T_int64, a)
	}
	for _, a := range keys {
		for _, b := range keys {
			add(types.T_varchar, types.T_int64, a, b)
		}
	}
	for _, a := range keys {
		for _, b := range keys {
			for _, c := range keys {
				add(types.T_varchar, types.T_int64, a, b, c)
			}
		}
	}
	return overloads
}()

func MoCtl(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) (err error) {
	return ctl.MoCtl(ivecs, result, proc, length)
}

func FaultInject(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) (err error) {
	return fj.FaultInject(ivecs, result, proc, length)
}

func jsonStringScalarOverload(id int, arg types.T) overload {
	return fixedOverload(id, []types.T{arg}, types.T_json, jsonStringScalar)
}

func quoteOverload(id int, arg types.T, fn executeLogicOfOverload) overload {
	return fixedOverload(id, []types.T{arg}, types.T_varchar, fn)
}

func quoteTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	// Match only current signatures, then restore the registry index.
	const firstCurrent = 3
	match := fixedTypeMatch(overloads[firstCurrent:], inputs)
	if match.status == succeedMatched || match.status == succeedWithCast {
		match.idx += firstCurrent
	}
	return match
}

func checkConstraintAssert(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) error {
	checkFlags := vector.GenerateFunctionFixedTypeParameter[bool](parameters[0])
	errMsgs := vector.GenerateFunctionStrParameter(parameters[1])
	value, null := errMsgs.GetStrValue(0)
	if null {
		return moerr.NewInternalError(proc.Ctx, "the CHECK constraint error message should not be null")
	}
	errMsg := functionUtil.QuickBytesToStr(value)
	res := vector.MustFunctionResult[bool](result)
	warnings := proc.GetWarningDiagnosticBatch()
	for i := uint64(0); i < uint64(length); i++ {
		flag, isNull := checkFlags.GetValue(i)
		if isNull || !flag {
			ignore := false
			if len(parameters) >= 3 {
				mode, null := vector.GenerateFunctionFixedTypeParameter[bool](parameters[2]).GetValue(i)
				ignore = !null && mode
			}
			if !ignore {
				return moerr.NewConstraintViolation(proc.Ctx, errMsg)
			}
			if warnings != nil {
				if len(parameters) == 4 {
					ordinal, _ := vector.GenerateFunctionFixedTypeParameter[int64](parameters[3]).GetValue(i)
					warnings.AddConstraintWarning(moerr.ER_CHECK_CONSTRAINT_VIOLATED, func() (string, bool) { return errMsg, true }, uint64(ordinal))
				} else {
					warnings.AddConstraintWarning(moerr.ER_CHECK_CONSTRAINT_VIOLATED, func() (string, bool) { return errMsg, true })
				}
			}
			res.AppendMustValue(false)
			continue
		}
		res.AppendMustValue(true)
	}
	return nil
}
