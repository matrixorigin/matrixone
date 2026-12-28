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

func formatOverload(id, arity int, fn executeLogicOfOverload) overload {
	return overload{
		overloadId: id,
		args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar}[:arity],
		retType:    func([]types.Type) types.Type { return types.T_varchar.ToType() },
		newOp:      func() executeLogicOfOverload { return fn },
	}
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
		return overload{
			overloadId: oid,
			args:       []types.T{t},
			retType:    func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
			newOp:      func() executeLogicOfOverload { return fn },
		}
	}
	return FuncNew{
		functionId: id,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads:  []overload{mk(types.T_varchar, 0), mk(types.T_blob, 1), mk(types.T_varbinary, 2)},
	}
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
			result[i] = overload{
				overloadId: i,
				args:       []types.T{signature[0], signature[1]},
				retType:    func([]types.Type) types.Type { return types.T_int64.ToType() },
				newOp:      func() executeLogicOfOverload { return exec },
			}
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
		overloads = append(overloads, overload{
			overloadId: i,
			args:       []types.T{typ},
			retType:    func([]types.Type) types.Type { return types.T_blob.ToType() },
			newOp:      func() executeLogicOfOverload { return fn },
		})
	}
	return FuncNew{
		functionId: id,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads:  overloads,
	}
}

var supportedStringBuiltIns = []FuncNew{
	{
		functionId: MO_DATABASE_COLLATION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType:    func([]types.Type) types.Type { return types.T_varchar.ToType() },
			newOp:      func() executeLogicOfOverload { return databaseCollation },
		}},
	},
	{functionId: MO_VIEW_SQL, class: plan.Function_STRICT, layout: STANDARD_FUNCTION, checkFn: fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_varchar.ToType() }, newOp: func() executeLogicOfOverload { return viewSQL }},
			{overloadId: 1, args: []types.T{types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_varchar.ToType() }, newOp: func() executeLogicOfOverload { return viewSQL }},
		}},
	// function `ascii`
	{
		functionId: ASCII,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		// I think we can just set them as one overload but not so much.
		// but if so, we should rewrite a `checkFn` for this function.
		// maybe you can see how I refactor the +, -, cast and so on.
		// but I just do the simple copy here.
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiString
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiString
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiString
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiInt[int8]
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiInt[int16]
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiInt[int32]
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiInt[int64]
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiUint[uint8]
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiUint[uint16]
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiUint[uint32]
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AsciiUint[uint64]
				},
			},
		},
	},

	// function `binary`
	{
		functionId: BINARY,
		class:      plan.Function_STRICT,
		layout:     CAST_EXPRESSION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_binary.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Binary
				},
			},
		},
	},

	// function `ord`
	{
		functionId: ORD,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Ord
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Ord
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Ord
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_binary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Ord
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Ord
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Ord
				},
			},
		},
	},

	// function `bit_length`
	{
		functionId: BIT_LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar}, // old is t_char, I think t_varchar is more suitable.
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitLengthFunc
				},
			},
		},
	},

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
				newOp: func() executeLogicOfOverload {
					return builtInConcat
				},
			},
		},
	},

	// function `char`
	{
		functionId: CHAR,
		layout:     STANDARD_FUNCTION,
		checkFn:    builtInCharCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInChar
				},
			},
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
				newOp: func() executeLogicOfOverload {
					return ConcatWs
				},
			},
		},
	},

	// function `convert`
	{
		functionId: CONVERT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInConvertUsingCharset
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_bool},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInConvertUsingCharset
				},
			},
		},
	},

	// function `empty`
	{
		functionId: EMPTY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Empty
				},
			},
		},
	},

	// function `endswith`
	{
		functionId: ENDSWITH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return EndsWith
				},
			},
		},
	},

	// function `extract`
	{
		functionId: EXTRACT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ExtractFromDatetime
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ExtractFromDate
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ExtractFromTime
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ExtractFromVarchar
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varchar, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ExtractFromTimestamp
				},
			},
		},
	},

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
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ExportSet
				},
			},
		},
	},

	// function `field`
	{
		functionId: FIELD,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fieldCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldString
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[int8]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[int16]
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[int32]
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[int64]
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[uint8]
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[uint16]
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[uint32]
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[uint64]
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[float32]
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FieldNumber[float64]
				},
			},
		},
	},

	// function `findinset`, `find_in_set`
	{
		functionId: FINDINSET,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FindInSet
				},
			},
		},
	},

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
				newOp: func() executeLogicOfOverload {
					return greatestFn
				},
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return greatestTemporalFn
				},
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return greatestJSONTemporalFn
				},
			},
			{
				overloadId: 3,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return greatestYearNumericFn
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().legacyILikeFn
				},
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().iLikeFn
				},
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().iLikeFn
				},
			},
		},
	},

	// function `instr`
	{
		functionId: INSTR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Instr
				},
			},
		},
	},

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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonExtract().jsonExtract
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonExtract().jsonExtractString
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonExtract().jsonExtractFloat64
				},
			},
		},
	},

	{
		functionId: JSON_NUMERIC_COMPARE,
		class:      plan.Function_PRODUCE_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonNumericCompareCheck,
		Overloads: []overload{{
			overloadId: 0,
			retType:    func([]types.Type) types.Type { return types.T_int64.ToType() },
			newOp:      func() executeLogicOfOverload { return jsonNumericCompare },
		}},
	},

	{
		functionId: JSON_NUMERIC_KEY,
		class:      plan.Function_PRODUCE_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonNumericKeyCheck,
		Overloads: []overload{{
			overloadId: 0,
			retType:    func([]types.Type) types.Type { return types.T_varbinary.ToType() },
			newOp:      func() executeLogicOfOverload { return jsonNumericKey },
		}, {
			overloadId: 1,
			args:       []types.T{types.T_json},
			retType:    func([]types.Type) types.Type { return types.New(types.T_decimal128, 20, 0) },
			newOp:      func() executeLogicOfOverload { return jsonIntegerKey },
		}},
	},

	// internal normalization for prepared JSON ordering parameters
	{
		functionId: INTERNAL_JSON_ORDERING_PARAM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return normalizeJsonOrderingParam
				},
			},
		},
	},

	// function `json_quote`
	{
		functionId: JSON_QUOTE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonQuote
				},
			},
		},
	},

	// function `json_unquote`
	{
		functionId: JSON_UNQUOTE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonUnquote
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonUnquote
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonUnquote
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonUnquote
				},
			},
		},
	},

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
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonRow().jsonRow
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonArray().jsonArray
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonObject().jsonObject
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonType().jsonType
				},
			},
		},
	},

	// function `json_valid`
	{
		functionId: JSON_VALID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonValid
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonValid
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonValid
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonValid
				},
			},
		},
	},

	// function `json_length`
	{
		functionId: JSON_LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonLength
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonLength
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonLength
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonLength
				},
			},
		},
	},

	// function `json_keys`
	{
		functionId: JSON_KEYS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonKeys
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonKeys
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonKeys
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonKeys
				},
			},
		},
	},

	// function `json_pretty`
	{
		functionId: JSON_PRETTY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonPretty
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonPretty
				},
			},
		},
	},

	// function `json_schema_valid`
	{
		functionId: JSON_SCHEMA_VALID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonSchemaValid
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_json, types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonSchemaValid
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonSchemaValid
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonSchemaValid
				},
			},
		},
	},

	// function `json_schema_validation_report`
	{
		functionId: JSON_SCHEMA_VALID_REPORT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonSchemaValidationReport
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_json, types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonSchemaValidationReport
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonSchemaValidationReport
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonSchemaValidationReport
				},
			},
		},
	},

	// function `json_value`
	{
		functionId: JSON_VALUE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonValue
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonValue
				},
			},
		},
	},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonContains().jsonContains
				},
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
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return jsonOverlaps
				},
			},
		},
	},
	// Internal implementation of the MySQL MEMBER [OF] JSON operator.
	{
		functionId: INTERNAL_JSON_MEMBER_OF,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonMemberOfCheckFn,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return jsonMemberOf
				},
			},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonContainsPath().jsonContainsPath
				},
			},
		},
	},
	// function `addtime`
	{
		functionId: ADDTIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_time, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_time, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_datetime, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_timestamp, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_timestamp, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_timestamp, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return AddTime
				},
			},
		},
	},

	// function `subtime`
	{
		functionId: SUBTIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_time, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_time, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_datetime, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_timestamp, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_timestamp, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_timestamp, 0, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_varchar, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return SubTime
				},
			},
		},
	},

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
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int8, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int16, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_uint8, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_uint16, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_uint32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_uint64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_float32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_float64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Conv
				},
			},
		},
	},

	// function `jq`
	{
		functionId: JQ,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJq().jq
				},
			},
		},
	},

	// function `try_jq`
	{
		functionId: TRY_JQ,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJq().tryJq
				},
			},
		},
	},

	// function `wasm`
	{
		functionId: WASM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return wasm
				},
			},
		},
	},

	// function `try_wasm`
	{
		functionId: TRY_WASM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return tryWasm
				},
			},
		},
	},

	// function `onnx_run`
	{
		functionId: ONNX_RUN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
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
			{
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
		},
	},

	// function `starlark`
	{
		functionId: STARLARK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInStarlark().starlark
				},
			},
		},
	},

	// function `try_starlark`
	{
		functionId: TRY_STARLARK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInStarlark().tryStarlark
				},
			},
		},
	},

	// function `llm_chat`
	{
		functionId: LLM_CHAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInLlmFunction().llmChat
				},
			},
		},
	},

	// function `llm_embedding`
	{
		functionId: LLM_EMBEDDING,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInLlmFunction().llmEmbedding
				},
			},
		},
	},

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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonSet().buildJsonSet
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonSet().buildJsonInsert
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()

				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonSet().buildJsonReplace
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonSet().buildJsonArrayAppend
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonSet().buildJsonArrayInsert
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonRemove().buildJsonRemove
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonMerge().buildJsonMergePatch
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonMerge().buildJsonMergePreserve
				},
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
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return jsonLength
				},
			},
		},
	},

	// function `json_depth`
	{
		functionId: JSON_DEPTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonDepthCheckFn,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return JsonDepth
				},
			},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInJsonSearch().jsonSearch
				},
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
				newOp: func() executeLogicOfOverload {
					return leastFn
				},
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return leastTemporalFn
				},
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return leastJSONTemporalFn
				},
			},
			{
				overloadId: 3,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return leastYearNumericFn
				},
			},
		},
	},

	// function `left`
	{
		functionId: LEFT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Left
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_char.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Left
				},
			},
		},
	},

	// function `right`
	{
		functionId: RIGHT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Right
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_char.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Right
				},
			},
		},
	},

	// function `length`
	{
		functionId: LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Length
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Length
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Length
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Length
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_bit},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LengthBit
				},
			},
		},
	},

	// function `length_utf8`, `char_length`
	{
		functionId: LENGTH_UTF8,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LengthUTF8
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LengthUTF8
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LengthUTF8
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_binary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LengthBinary
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LengthBinary
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LengthBinary
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_bit},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LengthBit
				},
			},
		},
	},

	// function `lpad`
	{
		functionId: LPAD,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInLpad
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_blob, types.T_int64, types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInLpad
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInLpad
				},
			},
		},
	},

	// function `ltrim`
	{
		functionId: LTRIM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Ltrim
				},
			},
			{
				overloadId: 0,
				args:       []types.T{types.T_blob},
				retType: func(parameter []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Ltrim
				},
			},
		},
	},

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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInNotRegMatch
				},
			},
		},
	},

	// function `replace`
	{
		functionId: REPLACE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Replace
				},
			},
		},
	},

	// function `insert`
	{
		functionId: INSERT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Insert
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Insert
				},
			},
		},
	},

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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegMatch
				},
			},
		},
	},

	// function `regexp_instr`
	{
		functionId: REGEXP_INSTR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpInstr
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpInstr
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpInstr
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpInstr
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpInstr
				},
			},
		},
	},

	// function `regexp_like`
	{
		functionId: REGEXP_LIKE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpLike
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpLike
				},
			},
		},
	},

	// function `regexp_replace`
	{
		functionId: REGEXP_REPLACE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpReplace
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpReplace
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpReplace
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpReplace
				},
			},
		},
	},

	// function `regexp_substr`
	{
		functionId: REGEXP_SUBSTR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpSubstr
				},
			},

			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpSubstr
				},
			},

			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpSubstr
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newOpBuiltInRegexp().builtInRegexpSubstr
				},
			},
		},
	},

	// function `repeat`
	{
		functionId: REPEAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInRepeat
				},
			},
		},
	},

	// function `reverse`
	{
		functionId: REVERSE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Reverse
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Reverse
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob},
				retType: func(parameter []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Reverse
				},
			},
		},
	},

	// function `rpad`
	{
		functionId: RPAD,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInRpad
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_blob, types.T_int64, types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInRpad
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInRpad
				},
			},
		},
	},

	// function `rtrim`
	{
		functionId: RTRIM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Rtrim
				},
			},
			{
				overloadId: 0,
				args:       []types.T{types.T_blob},
				retType: func(parameter []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Rtrim
				},
			},
		},
	},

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

	// function `space`
	{
		functionId: SPACE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SpaceNumber[uint64]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SpaceNumber[int64]
				},
			},
		},
	},

	// function `split_part`
	{
		functionId: SPLIT_PART,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SplitPart
				},
			},
		},
	},

	// function `startswith`
	{
		functionId: STARTSWITH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StartsWith
				},
			},
		},
	},

	// function `prefix_eq`
	{
		functionId: PREFIX_EQ,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return PrefixEq
				},
			},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newImplPrefixIn().doPrefixIn
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_tuple},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newImplPrefixIn().doPrefixIn
				},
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
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return prefixInRowList
				},
			},
		},
	},

	// function `prefix_between`
	{
		functionId: PREFIX_BETWEEN,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return PrefixBetween
				},
			},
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
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return inRangeImpl
				},
			},
		},
	},

	// function `prefix_in_range`
	{
		functionId: PREFIX_IN_RANGE,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return PrefixInRange
				},
			},
		},
	},

	// to_base64
	{
		functionId: TO_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ToBase64
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ToBase64
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ToBase64
				},
			},
		},
	},

	// from_base64
	{
		functionId: FROM_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FromBase64
				},
			},
		},
	},

	// vecf32_from_base64
	{
		functionId: VECF32_FROM_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return VecFromBase64[float32]
				},
			},
		},
	},

	// vecf64_from_base64
	{
		functionId: VECF64_FROM_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return VecFromBase64[float64]
				},
			},
		},
	},

	// vecbf16_from_base64
	{
		functionId: VECBF16_FROM_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_bf16.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return VecFromBase64[types.BF16]
				},
			},
		},
	},

	// vecf16_from_base64
	{
		functionId: VECF16_FROM_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float16.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return VecFromBase64[types.Float16]
				},
			},
		},
	},

	// vecint8_from_base64
	{
		functionId: VECINT8_FROM_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_int8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return VecFromBase64[int8]
				},
			},
		},
	},

	// vecuint8_from_base64
	{
		functionId: VECUINT8_FROM_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return VecFromBase64[uint8]
				},
			},
		},
	},

	compressionBuiltin(COMPRESS, Compress),
	compressionBuiltin(COMPRESS_V2, CompressV2),
	compressionBuiltin(UNCOMPRESS_V2, UncompressV2),

	// uncompress
	{
		functionId: UNCOMPRESS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Uncompress
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Uncompress
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Uncompress
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Uncompress
				},
			},
		},
	},

	// uncompressed_length
	{
		functionId: UNCOMPRESSED_LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return UncompressedLength
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return UncompressedLength
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return UncompressedLength
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return UncompressedLength
				},
			},
		},
	},

	// random_bytes
	{
		functionId: RANDOM_BYTES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:    0,
				args:          []types.T{types.T_int64},
				volatile:      true,
				allowInSchema: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RandomBytes
				},
			},
			{
				overloadId:    1,
				args:          []types.T{types.T_uint64},
				volatile:      true,
				allowInSchema: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RandomBytes
				},
			},
		},
	},

	// validate_password_strength
	{
		functionId: VALIDATE_PASSWORD_STRENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ValidatePasswordStrength
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ValidatePasswordStrength
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ValidatePasswordStrength
				},
			},
		},
	},

	// strcmp
	{
		functionId: STRCMP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StrCmp
				},
			},
		},
	},

	// function `substring`, `substr`, `mid`
	{
		functionId: SUBSTRING,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStringWith2Args
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_char.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStringWith2Args
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStringWith3Args
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_char.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStringWith3Args
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_blob, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStringWith3Args
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStringWith3Args
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_blob, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStringWith2Args
				},
			},
		},
	},

	// function `substring_index`
	{
		functionId: SUBSTRING_INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch, // TODO:

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStrIndex[float64]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStrIndex[uint64]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubStrIndex[int64]
				},
			},
		},
	},

	// function `encode`
	{
		functionId: ENCODE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Encode
				},
			},
		},
	},

	// function `decode`
	{
		functionId: DECODE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_blob, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Decode
				},
			},
		},
	},

	// function `aes_encrypt`
	{
		functionId: AES_ENCRYPT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESEncrypt
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESEncrypt
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESEncrypt
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_blob, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESEncrypt
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESEncrypt
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_char, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESEncrypt
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_text, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESEncrypt
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_blob, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESEncrypt
				},
			},
		},
	},

	// function `aes_decrypt`
	{
		functionId: AES_DECRYPT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_blob, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESDecrypt
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESDecrypt
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESDecrypt
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESDecrypt
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_blob, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESDecrypt
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESDecrypt
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_char, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESDecrypt
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_text, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				sessionDependent: true,
				newOp: func() executeLogicOfOverload {
					return AESDecrypt
				},
			},
		},
	},

	// function `trim`
	{
		functionId: TRIM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Trim
				},
			},
		},
	},

	// function `lower`, `to_lower`
	{
		functionId: LOWER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return builtInToLower
				},
			},
		},
	},

	// function `upper`, `to_upper`
	{
		functionId: UPPER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return builtInToUpper
				},
			},
		},
	},

	// function `locate`
	{
		functionId: LOCATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInLocate2Args
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInLocate2Args
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInLocate3Args
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInLocate3Args
				},
			},
		},
	},

	// function `position`
	// POSITION(substr IN str) is a synonym for LOCATE(substr, str)
	{
		functionId: POSITION,
		class:      plan.Function_STRICT,
		layout:     POSITION_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInLocate2Args
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInLocate2Args
				},
			},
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

	// function `st_astext`
	{
		functionId: ST_ASTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StAsText
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StAsText
				},
			},
		},
	},

	// function `st_aswkb` / `st_asbinary`
	{
		functionId: ST_ASWKB,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StAsWKB
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StAsWKB
				},
			},
		},
	},

	// function `st_geomfromwkb` / `st_geomfrombinary`
	{
		functionId: ST_GEOMFROMWKB,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromWKB
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromWKB
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromWKB
				},
			},
		},
	},

	// numeric point constructors: st_point(x, y) -> GEOMETRY,
	// st_point32(x, y) -> GEOMETRY32 (x = X/longitude, y = Y/latitude).
	{
		functionId: ST_POINT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StPoint }},
		},
	},
	{
		functionId: ST_POINT32,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry32.ToType() },
				newOp:   func() executeLogicOfOverload { return StPoint32 }},
		},
	},

	// typed text constructors: st_pointfromtext, st_linefromtext, ...
	{
		functionId: ST_POINTFROMTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StPointFromText }},
		},
	},
	{
		functionId: ST_LINEFROMTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StLineFromText }},
		},
	},
	{
		functionId: ST_POLYFROMTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StPolyFromText }},
		},
	},
	{
		functionId: ST_MPOINTFROMTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StMPointFromText }},
		},
	},
	{
		functionId: ST_MLINEFROMTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StMLineFromText }},
		},
	},
	{
		functionId: ST_MPOLYFROMTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StMPolyFromText }},
		},
	},
	{
		functionId: ST_GEOMCOLLFROMTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StGeomCollFromText }},
		},
	},

	// typed WKB constructors: st_pointfromwkb, st_linefromwkb, ...
	wkbConstructor(ST_POINTFROMWKB, StPointFromWKB),
	wkbConstructor(ST_LINEFROMWKB, StLineFromWKB),
	wkbConstructor(ST_POLYFROMWKB, StPolyFromWKB),
	wkbConstructor(ST_MPOINTFROMWKB, StMPointFromWKB),
	wkbConstructor(ST_MLINEFROMWKB, StMLineFromWKB),
	wkbConstructor(ST_MPOLYFROMWKB, StMPolyFromWKB),
	wkbConstructor(ST_GEOMCOLLFROMWKB, StGeomCollFromWKB),

	// point / misc: st_longitude, st_latitude, st_swapxy, st_validate, st_makeenvelope, st_distance_sphere
	{
		functionId: ST_LONGITUDE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:   func() executeLogicOfOverload { return StLongitude }},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				newOp:   func() executeLogicOfOverload { return StLongitude32 }},
		},
	},
	{
		functionId: ST_LATITUDE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:   func() executeLogicOfOverload { return StLatitude }},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				newOp:   func() executeLogicOfOverload { return StLatitude32 }},
		},
	},
	{
		functionId: ST_SWAPXY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StSwapXY }},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StSwapXY }},
		},
	},
	{
		functionId: ST_VALIDATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StValidate }},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StValidate }},
		},
	},
	{
		functionId: ST_MAKEENVELOPE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StMakeEnvelope }},
		},
	},
	{
		functionId: ST_DISTANCE_SPHERE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:   func() executeLogicOfOverload { return StDistanceSphere }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				newOp:   func() executeLogicOfOverload { return StDistanceSphere32 }},
		},
	},

	// GeoHash: st_geohash, st_latfromgeohash, st_longfromgeohash, st_pointfromgeohash
	{
		functionId: ST_GEOHASH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				newOp:   func() executeLogicOfOverload { return StGeoHashFromPoint }},
			{overloadId: 1, args: []types.T{types.T_float64, types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				newOp:   func() executeLogicOfOverload { return StGeoHashFromLonLat }},
		},
	},
	{
		functionId: ST_LATFROMGEOHASH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:   func() executeLogicOfOverload { return StLatFromGeoHash }},
		},
	},
	{
		functionId: ST_LONGFROMGEOHASH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:   func() executeLogicOfOverload { return StLongFromGeoHash }},
		},
	},
	{
		functionId: ST_POINTFROMGEOHASH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StPointFromGeoHash }},
		},
	},

	// MBR predicates: bounding-box comparisons over two geometries -> bool.
	{
		functionId: MBRCONTAINS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBRContains }},
		},
	},
	{
		functionId: MBRCOVEREDBY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBRCoveredBy }},
		},
	},
	{
		functionId: MBRCOVERS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBRCovers }},
		},
	},
	{
		functionId: MBRDISJOINT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBRDisjoint }},
		},
	},
	{
		functionId: MBREQUALS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBREquals }},
		},
	},
	{
		functionId: MBRINTERSECTS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBRIntersects }},
		},
	},
	{
		functionId: MBROVERLAPS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBROverlaps }},
		},
	},
	{
		functionId: MBRTOUCHES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBRTouches }},
		},
	},
	{
		functionId: MBRWITHIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return MBRWithin }},
		},
	},

	// GeoJSON: st_asgeojson, st_geomfromgeojson
	{
		functionId: ST_ASGEOJSON,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				newOp:   func() executeLogicOfOverload { return StAsGeoJSON }},
			{overloadId: 1, args: []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				newOp:   func() executeLogicOfOverload { return StAsGeoJSONPrec }},
			{overloadId: 2, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				newOp:   func() executeLogicOfOverload { return StAsGeoJSON }},
			{overloadId: 3, args: []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				newOp:   func() executeLogicOfOverload { return StAsGeoJSONPrec }},
		},
	},
	{
		functionId: ST_GEOMFROMGEOJSON,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			// Single-arg form defaults to SRID 4326 (per MySQL). SRID lives in
			// the type Width as srid+1, so 4326 -> 4327.
			{overloadId: 0, args: []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					t := types.T_geometry.ToType()
					t.Width = 4327
					return t
				},
				newOp: func() executeLogicOfOverload { return StGeomFromGeoJSON }},
			{overloadId: 1, args: []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return StGeomFromGeoJSONWithSRID }},
		},
	},

	// Constructive ops: st_convexhull, st_simplify, st_collect.
	{
		functionId: ST_CONVEXHULL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StConvexHull }},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StConvexHull }},
		},
	},
	{
		functionId: ST_SIMPLIFY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StSimplify }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StSimplify }},
		},
	},
	{
		functionId: ST_COLLECT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StCollect }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StCollect }},
		},
	},

	// Buffer: st_buffer(geom, distance [, segs_per_quarter]).
	{
		functionId: ST_BUFFER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StBuffer }},
			{overloadId: 1, args: []types.T{types.T_geometry, types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StBufferQS }},
			{overloadId: 2, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StBuffer }},
			{overloadId: 3, args: []types.T{types.T_geometry32, types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StBufferQS }},
		},
	},

	// S2 geometry cell functions. A CellId is BIGINT UNSIGNED (uint64).
	// See docs/design/s2h3_funcs.md.
	{
		functionId: S2_CELLID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellId }},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellId }},
		},
	},
	{
		functionId: S2_CELLID_LEVEL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_int32.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellIdLevel }},
		},
	},
	{
		functionId: S2_CELLID_CENTER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellIdCenter }},
		},
	},
	{
		functionId: S2_CELLID_AREA,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellIdArea }},
		},
	},
	{
		functionId: S2_CELLID_PARENT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellIdParent }},
		},
	},
	{
		functionId: S2_CELLID_EDGENEIGHBORS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_json.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellIdEdgeNeighbors }},
		},
	},
	{
		functionId: S2_CELLID_ALLNEIGHBORS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_json.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellIdAllNeighbors }},
		},
	},
	{
		functionId: S2_CELLID_ARENEIGHBORS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64, types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return S2CellIdAreNeighbors }},
		},
	},

	// H3 hexagonal index functions. An H3Index is BIGINT UNSIGNED (uint64).
	// See docs/design/s2h3_funcs.md.
	{
		functionId: H3_H3INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3Index }},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3Index }},
			{overloadId: 2, args: []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexWithRes }},
			{overloadId: 3, args: []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexWithRes }},
		},
	},
	{
		functionId: H3_H3INDEX_RESOLUTION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_int32.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexResolution }},
		},
	},
	{
		functionId: H3_H3INDEX_CENTER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexCenter }},
		},
	},
	{
		functionId: H3_H3INDEX_BOUNDARY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexBoundary }},
		},
	},
	{
		functionId: H3_H3INDEX_PARENT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexParent }},
			{overloadId: 1, args: []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexParentAtRes }},
		},
	},
	{
		functionId: H3_H3INDEX_NEIGHBORS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_json.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexNeighbors }},
		},
	},
	{
		functionId: H3_H3INDEX_ARENEIGHBORS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_uint64, types.T_uint64},
				retType: func(parameters []types.Type) types.Type { return types.T_bool.ToType() },
				newOp:   func() executeLogicOfOverload { return H3H3IndexAreNeighbors }},
		},
	},

	// Boolean overlay: st_union, st_intersection, st_difference, st_symdifference.
	{
		functionId: ST_UNION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StUnion }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StUnion }},
		},
	},
	{
		functionId: ST_INTERSECTION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StIntersection }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StIntersection }},
		},
	},
	{
		functionId: ST_DIFFERENCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StDifference }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StDifference }},
		},
	},
	{
		functionId: ST_SYMDIFFERENCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StSymDifference }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StSymDifference }},
		},
	},

	// Discrete curve distances: st_frechetdistance, st_hausdorffdistance.
	{
		functionId: ST_FRECHETDISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:   func() executeLogicOfOverload { return StFrechetDistance }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				newOp:   func() executeLogicOfOverload { return StFrechetDistance32 }},
		},
	},
	{
		functionId: ST_HAUSDORFFDISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:   func() executeLogicOfOverload { return StHausdorffDistance }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				newOp:   func() executeLogicOfOverload { return StHausdorffDistance32 }},
		},
	},

	// Linear referencing: st_lineinterpolatepoint(s), st_pointatdistance.
	{
		functionId: ST_LINEINTERPOLATEPOINT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StLineInterpolatePoint }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StLineInterpolatePoint }},
		},
	},
	{
		functionId: ST_LINEINTERPOLATEPOINTS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StLineInterpolatePoints }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StLineInterpolatePoints }},
		},
	},
	{
		functionId: ST_POINTATDISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StPointAtDistance }},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				newOp:   func() executeLogicOfOverload { return StPointAtDistance }},
		},
	},

	// function `st_geomfromtext`
	{
		functionId: ST_GEOMFROMTEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromText
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromText
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromText
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromTextWithSRID
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromTextWithSRID
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StGeomFromTextWithSRID
				},
			},
		},
	},

	// function `st_geometrytype`
	{
		functionId: ST_GEOMETRYTYPE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StGeometryType
				},
			},
			{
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
		},
	},

	// function `st_x`
	{
		functionId: ST_X,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StX
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StX32
				},
			},
		},
	},

	// function `st_y`
	{
		functionId: ST_Y,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StY
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StY32
				},
			},
		},
	},

	// function `st_numgeometries`
	{
		functionId: ST_NUMGEOMETRIES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StNumGeometries
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StNumGeometries
				},
			},
		},
	},

	// function `st_geometryn`
	{
		functionId: ST_GEOMETRYN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StGeometryN
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StGeometryN
				},
			},
		},
	},

	// function `st_isempty`
	{
		functionId: ST_ISEMPTY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsEmpty
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsEmpty
				},
			},
		},
	},

	// function `st_distance`
	{
		functionId: ST_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StDistance
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry, types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StDistanceWithSRID
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StDistance32
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_geometry32, types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StDistanceWithSRID32
				},
			},
		},
	},

	// function `st_srid`
	{
		functionId: ST_SRID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StSRID
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StSRID
				},
			},
		},
	},

	// function `st_length`
	{
		functionId: ST_LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StLength
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StLengthWithSRID
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StLength32
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StLengthWithSRID32
				},
			},
		},
	},

	// function `st_area`
	{
		functionId: ST_AREA,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StArea
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StAreaWithSRID
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StArea32
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StAreaWithSRID32
				},
			},
		},
	},

	// function `st_contains`
	{
		functionId: ST_CONTAINS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StContains
				},
			},
		},
	},

	// function `st_within`
	{
		functionId: ST_WITHIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StWithin
				},
			},
		},
	},

	// function `st_intersects`
	{
		functionId: ST_INTERSECTS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIntersects
				},
			},
		},
	},

	// function `st_disjoint`
	{
		functionId: ST_DISJOINT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StDisjoint
				},
			},
		},
	},

	// function `st_touches`
	{
		functionId: ST_TOUCHES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StTouches
				},
			},
		},
	},

	// function `st_crosses`
	{
		functionId: ST_CROSSES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StCrosses
				},
			},
		},
	},

	// function `st_overlaps`
	{
		functionId: ST_OVERLAPS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StOverlaps
				},
			},
		},
	},

	// function `st_equals`
	{
		functionId: ST_EQUALS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StEquals
				},
			},
		},
	},

	// function `st_covers`
	{
		functionId: ST_COVERS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StCovers
				},
			},
		},
	},

	// function `st_coveredby`
	{
		functionId: ST_COVEREDBY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StCoveredBy
				},
			},
		},
	},

	// function `st_startpoint`
	{
		functionId: ST_STARTPOINT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StStartPoint
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StStartPoint
				},
			},
		},
	},

	// function `st_endpoint`
	{
		functionId: ST_ENDPOINT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StEndPoint
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StEndPoint
				},
			},
		},
	},

	// function `st_pointn`
	{
		functionId: ST_POINTN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StPointN
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StPointN
				},
			},
		},
	},

	// function `st_exteriorring`
	{
		functionId: ST_EXTERIORRING,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StExteriorRing
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StExteriorRing
				},
			},
		},
	},

	// function `st_numinteriorrings`
	{
		functionId: ST_NUMINTERIORRINGS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StNumInteriorRings
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StNumInteriorRings
				},
			},
		},
	},

	// function `st_interiorringn`
	{
		functionId: ST_INTERIORRINGN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StInteriorRingN
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StInteriorRingN
				},
			},
		},
	},

	// function `st_numpoints`
	{
		functionId: ST_NUMPOINTS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StNumPoints
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StNumPoints
				},
			},
		},
	},

	// function `st_isclosed`
	{
		functionId: ST_ISCLOSED,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsClosed
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsClosed
				},
			},
		},
	},

	// function `st_iscollection`
	{
		functionId: ST_ISCOLLECTION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsCollection
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsCollection
				},
			},
		},
	},

	// function `st_dimension`
	{
		functionId: ST_DIMENSION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StDimension
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StDimension
				},
			},
		},
	},

	// function `st_issimple`
	{
		functionId: ST_ISSIMPLE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsSimple
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsSimple
				},
			},
		},
	},

	// function `st_isring`
	{
		functionId: ST_ISRING,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsRing
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsRing
				},
			},
		},
	},

	// function `st_envelope`
	{
		functionId: ST_ENVELOPE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StEnvelope
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StEnvelope
				},
			},
		},
	},

	// function `st_centroid`
	{
		functionId: ST_CENTROID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StCentroid
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StCentroid
				},
			},
		},
	},

	// function `st_boundary`
	{
		functionId: ST_BOUNDARY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StBoundary
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StBoundary
				},
			},
		},
	},

	// function `st_isvalid`
	{
		functionId: ST_ISVALID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsValid
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StIsValid
				},
			},
		},
	},

	// function `st_pointonsurface`
	{
		functionId: ST_POINTONSURFACE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StPointOnSurface
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				newOp: func() executeLogicOfOverload {
					return StPointOnSurface
				},
			},
		},
	},

	// function `soundex`
	{
		functionId: SOUNDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Soundex
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Soundex
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Soundex
				},
			},
		},
	},

	// function `sha2`
	{
		functionId: SHA2,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    sha2TypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SHA2Func
				},
			},
		},
	},
}

var supportedArrayOperations = []FuncNew{

	// function `summation`
	{
		functionId: SUMMATION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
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
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SummationArray[float64]
				},
			},
		},
	},

	// function `l1_norm`
	{
		functionId: L1_NORM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return L1NormArray[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return L1NormArray[float64]
				},
			},
		},
	},

	// function `l2_norm`
	{
		functionId: L2_NORM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return L2NormArray[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return L2NormArray[float64]
				},
			},
		},
	},

	// function `vector_dims`
	{
		functionId: VECTOR_DIMS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return VectorDimsArray[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return VectorDimsArray[float64]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				newOp:      func() executeLogicOfOverload { return VectorDimsArray[types.BF16] },
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				newOp:      func() executeLogicOfOverload { return VectorDimsArray[types.Float16] },
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				newOp:      func() executeLogicOfOverload { return VectorDimsArray[int8] },
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				newOp:      func() executeLogicOfOverload { return VectorDimsArray[uint8] },
			},
		},
	},

	// function `inner_product`
	{
		functionId: INNER_PRODUCT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InnerProductArray[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InnerProductArray[float64]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return InnerProductArrayViaF32[types.BF16] },
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return InnerProductArrayViaF32[types.Float16] },
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return InnerProductArrayViaF32[int8] },
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return InnerProductArrayViaF32[uint8] },
			},
		},
	},

	// function `cosine_similarity`
	{
		functionId: COSINE_SIMILARITY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CosineSimilarityArray[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CosineSimilarityArray[float64]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return CosineSimilarityArrayViaF32[types.BF16] },
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return CosineSimilarityArrayViaF32[types.Float16] },
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return CosineSimilarityArrayViaF32[int8] },
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return CosineSimilarityArrayViaF32[uint8] },
			},
		},
	},

	// function `l2_distance`
	{
		functionId: L2_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return L2DistanceArray[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return L2DistanceArray[float64]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return L2DistanceArrayViaF32[types.BF16] },
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return L2DistanceArrayViaF32[types.Float16] },
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return L2DistanceArrayViaF32[int8] },
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return L2DistanceArrayViaF32[uint8] },
			},
		},
	},

	// function `l2_distance_xc`
	{
		functionId: L2_DISTANCE_XC,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newXCallFunction(XCALL_L2DISTANCE_F32).XCall
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newXCallFunction(XCALL_L2DISTANCE_F64).XCall
				},
			},
		},
	},

	// function `l2_distance_sq`
	{
		functionId: L2_DISTANCE_SQ,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return L2DistanceSqArray[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return L2DistanceSqArray[float64]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return L2DistanceSqArrayViaF32[types.BF16] },
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return L2DistanceSqArrayViaF32[types.Float16] },
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return L2DistanceSqArrayViaF32[int8] },
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return L2DistanceSqArrayViaF32[uint8] },
			},
		},
	},

	// function `l2_distance_sq_xc`
	{
		functionId: L2_DISTANCE_SQ_XC,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newXCallFunction(XCALL_L2DISTANCE_SQ_F32).XCall
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newXCallFunction(XCALL_L2DISTANCE_SQ_F64).XCall
				},
			},
		},
	},

	// function `cosine_distance`
	{
		functionId: COSINE_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CosineDistanceArray[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CosineDistanceArray[float64]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return CosineDistanceArrayViaF32[types.BF16] },
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return CosineDistanceArrayViaF32[types.Float16] },
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return CosineDistanceArrayViaF32[int8] },
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				newOp:      func() executeLogicOfOverload { return CosineDistanceArrayViaF32[uint8] },
			},
		},
	},
	// function `normalize_l2`
	{
		functionId: NORMALIZE_L2,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return NormalizeL2Array[float32]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return NormalizeL2Array[float64]
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return parameters[0] },
				newOp:      func() executeLogicOfOverload { return NormalizeL2Array[types.BF16] },
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return parameters[0] },
				newOp:      func() executeLogicOfOverload { return NormalizeL2Array[types.Float16] },
			},
			{
				// int8/uint8 normalize to a unit vector, which cannot be represented
				// in an integer type — the result widens to vecf32 (same dimension).
				overloadId: 5,
				args:       []types.T{types.T_array_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_array_float32, parameters[0].Width, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload { return NormalizeL2Array[int8] },
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_array_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_array_float32, parameters[0].Width, parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload { return NormalizeL2Array[uint8] },
			},
		},
	},
	// function `subvector`
	{
		functionId: SUB_VECTOR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubVectorWith2Args[float32]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubVectorWith2Args[float64]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_float32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubVectorWith3Args[float32]
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SubVectorWith3Args[float64]
				},
			},
		},
	},
}

var supportedMathBuiltIns = []FuncNew{
	// function `abs`
	{
		functionId: ABS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AbsInt64
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AbsUInt64
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AbsFloat64
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return AbsDecimal64
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return AbsDecimal128
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return AbsDecimal256
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return AbsArray[float32]
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return AbsArray[float64]
				},
			},
		},
	},
	// function `sqrt`
	{
		functionId: SQRT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInSqrt
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInSqrtArray[float32]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInSqrtArray[float64]
				},
			},
		},
	},
	// function `sign`
	{
		functionId: SIGN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SignInt64
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SignUInt64
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SignFloat64
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SignDecimal64
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SignDecimal128
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SignDecimal256
				},
			},
		},
	},
	// function `acos`
	{
		functionId: ACOS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInACos
				},
			},
		},
	},

	// function `asin`
	{
		functionId: ASIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInASin
				},
			},
		},
	},

	// function `atan`
	{
		functionId: ATAN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInATan
				},
			},

			{
				overloadId: 1,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInATan2
				},
			},
		},
	},

	// function `atan2`
	{
		functionId: ATAN2,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInATan2
				},
			},
		},
	},

	// function `degrees`
	{
		functionId: DEGREES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInDegrees
				},
			},
		},
	},

	// function `radians`
	{
		functionId: RADIANS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInRadians
				},
			},
		},
	},

	// function `bin`
	{
		functionId: BIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Bin[uint8]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Bin[uint16]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Bin[uint32]
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Bin[uint64]
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Bin[int8]
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Bin[int16]
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Bin[int32]
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Bin[int64]
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BinFloat[float32]
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BinFloat[float64]
				},
			},
		},
	},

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
			{
				overloadId: 0,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountInteger[uint8]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountInteger[uint16]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountInteger[uint32]
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountInteger[uint64]
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountInteger[int8]
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountInteger[int16]
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountInteger[int32]
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountInteger[int64]
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountFloat[float32]
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountFloat[float64]
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountDecimal64
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountDecimal128
				},
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountDecimal256
				},
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountNonBinaryString
				},
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitCountBinaryString
				},
			},
		},
	},

	// function `ceil`, `ceiling`
	{
		functionId: CEIL,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CeilUint64
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CeilUint64
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CeilInt64
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CeilInt64
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CeilFloat64
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CeilFloat64
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return CeilDecimal64
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return CeilDecimal64
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return CeilDecimal128
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return CeilDecimal128
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return CeilDecimal256
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal256, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return CeilDecimal256
				},
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CeilStr
				},
			},
		},
	},

	// function `cos`
	{
		functionId: COS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCos
				},
			},
		},
	},

	// function `cot`
	{
		functionId: COT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCot
				},
			},
		},
	},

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
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return newCrc32ExecContext().builtInCrc32
				},
			},
		},
	},

	// function `exp`
	{
		functionId: EXP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInExp
				},
			},
		},
	},

	// function `floor`
	{
		functionId: FLOOR,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FloorUInt64
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FloorUInt64
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FloorInt64
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FloorInt64
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FloorFloat64
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FloorFloat64
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return FloorDecimal64
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return FloorDecimal64
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return FloorDecimal128
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return FloorDecimal128
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return FloorDecimal256
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal256, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return FloorDecimal256
				},
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FloorStr
				},
			},
		},
	},

	// function `hex`
	{
		functionId: HEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HexString
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HexString
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HexInt64
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HexUint64
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HexFloat32
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HexFloat64
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HexArray
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HexArray
				},
			},
		},
	},

	// function `unhex`
	{
		functionId: UNHEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Unhex
				},
			},
		},
	},

	// function `md5`
	{
		functionId: MD5,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Md5
				},
			},
		},
	},

	// function `ln`
	{
		functionId: LN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInLn
				},
			},
		},
	},

	// function `log`
	{
		functionId: LOG,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInLn
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInLog
				},
			},
		},
	},

	// function `log2`
	{
		functionId: LOG2,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInLog2
				},
			},
		},
	},

	// function `log10`
	{
		functionId: LOG10,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInLog10
				},
			},
		},
	},

	// function `oct`
	{
		functionId: OCT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Oct[uint8]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Oct[uint16]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Oct[uint32]
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Oct[uint64]
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Oct[int8]
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Oct[int16]
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Oct[int32]
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Oct[int64]
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return OctFloat[float32]
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return OctFloat[float64]
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return OctDate
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return OctDatetime
				},
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return OctString
				},
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return OctString
				},
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_decimal128.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return OctString
				},
			},
		},
	},

	// function `PI`
	{
		functionId: PI,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Pi
				},
			},
		},
	},

	// function `power`
	{
		functionId: POW,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Power
				},
			},
		},
	},

	// function `rand`, `rand(1)`
	{
		functionId: RANDOM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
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

			{
				overloadId: 0,
				args:       nil,
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInRand
				},
			},
		},
	},

	// function `round`
	{
		functionId: ROUND,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RoundUint64
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RoundUint64
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RoundInt64
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RoundInt64
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RoundFloat64
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RoundFloat64
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return RoundDecimal64
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return RoundDecimal64
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return RoundDecimal128
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return RoundDecimal128
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return RoundDecimal256
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal256, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return RoundDecimal256
				},
			},
		},
	},

	// function `truncate`
	{
		functionId: TRUNCATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TruncateUint64
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TruncateUint64
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TruncateInt64
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TruncateInt64
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TruncateFloat64
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TruncateFloat64
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return TruncateDecimal64
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return TruncateDecimal64
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return TruncateDecimal128
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return TruncateDecimal128
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return TruncateDecimal256
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal256, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return TruncateDecimal256
				},
			},
		},
	},

	// function `sin`
	{
		functionId: SIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInSin
				},
			},
		},
	},

	// function `sinh`
	{
		functionId: SINH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInSinh
				},
			},
		},
	},

	// function `tan`
	{
		functionId: TAN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInTan
				},
			},
		},
	},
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
				newOp: func() executeLogicOfOverload {
					return TSToTimestamp
				},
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
				newOp: func() executeLogicOfOverload {
					return ConvertTz
				},
			},
		},
	},

	// function `current_date`, `curdate`
	{
		functionId: CURRENT_DATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            nil,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CurrentDate
				},
			},
		},
	},

	// function `utc_date`, `utc_date()`
	{
		functionId: UTC_DATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            nil,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return UtcDate
				},
			},
		},
	},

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
				newOp: func() executeLogicOfOverload {
					return builtInSysdate
				},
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
				newOp: func() executeLogicOfOverload {
					return builtInCurrentTime
				},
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
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToDate
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeToDate
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToDate
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToDate
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToDate
				},
			},
		},
	},

	// function `date_add`
	{
		functionId: DATE_ADD,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateAdd
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeAdd
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringAdd
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_char.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringAdd
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampAdd
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_time, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeAdd
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringAdd
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateIntAdd
				},
			},
		},
	},

	// function `date_format`
	{
		functionId: DATE_FORMAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_datetime, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateFormat
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateFormat
				},
			},
		},
	},

	// function `time_format`
	{
		functionId: TIME_FORMAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_time, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeFormat
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_time, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeFormat
				},
			},
		},
	},

	// function `timestampadd`
	{
		functionId: TIMESTAMPADD,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					// Return DATETIME type to match MySQL behavior
					// MySQL behavior: DATE input + date unit → DATE output, DATE input + time unit → DATETIME output
					// Since retType cannot know the runtime unit at compile time, return DATETIME conservatively
					// At runtime, TimestampAddDate will use TempSetType appropriately:
					// - For time units: DATETIME with scale 0 (HOUR/MINUTE/SECOND) or 6 (MICROSECOND)
					// - For date units: DATETIME with scale 0, but formatted as DATE when time is 00:00:00
					return types.T_datetime.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampAddDate
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[2].Scale
					return types.New(types.T_datetime, scale, scale)
				},
				newOp: func() executeLogicOfOverload {
					return TimestampAddDatetime
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[2].Scale
					return types.New(types.T_timestamp, scale, scale)
				},
				newOp: func() executeLogicOfOverload {
					return TimestampAddTimestamp
				},
			},
			{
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
			{
				overloadId: 4,
				args:       []types.T{types.T_char, types.T_int64, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampAddDate
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_char, types.T_int64, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[2].Scale
					return types.New(types.T_datetime, scale, scale)
				},
				newOp: func() executeLogicOfOverload {
					return TimestampAddDatetime
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_char, types.T_int64, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[2].Scale
					return types.New(types.T_timestamp, scale, scale)
				},
				newOp: func() executeLogicOfOverload {
					return TimestampAddTimestamp
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_char, types.T_int64, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampAddString
				},
			},
		},
	},

	// function `date_sub`
	{
		functionId: DATE_SUB,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateSub
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeSub
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringSub
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_char.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringSub
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampSub
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringSub
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_time, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeSub
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateIntSub
				},
			},
		},
	},

	// function `datediff`
	{
		functionId: DATEDIFF,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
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
		},
	},

	// function `day`
	{
		functionId: DAY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToDay
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToDay
				},
			},
		},
	},

	// function `day_of_year`
	{
		functionId: DAYOFYEAR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint16.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DayOfYear
				},
			},
		},
	},

	// function `from_unixtime`
	{
		functionId: FROM_UNIXTIME,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fromUnixTimeTypeCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType:    fromUnixTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return FromUnixTimeInt64
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				retType:    fromUnixTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return FromUnixTimeUint64
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64},
				retType:    fromUnixTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return FromUnixTimeFloat64
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_decimal256},
				retType:    fromUnixTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return FromUnixTimeDecimal256
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FromUnixTimeInt64Format
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_uint64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FromUnixTimeUint64Format
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_float64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FromUnixTimeFloat64Format
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal256, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FromUnixTimeDecimal256Format
				},
			},
		},
	},

	// function `hour`
	{
		functionId: HOUR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToHour
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToHour
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeToHour
				},
			},
		},
	},

	// function `minute`
	{
		functionId: MINUTE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToMinute
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToMinute
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeToMinute
				},
			},
		},
	},

	// function `mo_log_date`
	{
		functionId: MO_LOG_DATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInMoLogDate
				},
			},
		},
	},

	// function `purge_log`
	{
		functionId: PURGE_LOG,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInPurgeLog
				},
			},
		},
	},

	// function `mo_admin_name`
	{
		functionId: MO_ADMIN_NAME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalGetAdminName
				},
			},
		},
	},

	// function `mo_feature_registry_upsert`
	{
		functionId: MO_FEATURE_REGISTRY_UPSERT,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_bool},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoFeatureRegistryUpsert
				},
			},
		},
	},

	// function `mo_feature_limit_upsert`
	{
		functionId: MO_FEATURE_LIMIT_UPSERT,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_int64, types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoFeatureLimitUpsert
				},
			},
		},
	},

	// function `mo_cu`
	{
		functionId: MO_CU,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInMOCU
				},
			},
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInMOCU
				},
			},
		},
	},
	{
		functionId: MO_CU_V1,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInMOCUv1
				},
			},
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInMOCUv1
				},
			},
		},
	},

	// function `mo_explain_phy`
	{
		functionId: MO_EXPLAIN_PHY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInM0ExplainPhy
				},
			},
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return buildInM0ExplainPhy
				},
			},
		},
	},

	// function `month`
	{
		functionId: MONTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToMonth
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToMonth
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToMonth
				},
			},
		},
	},

	// function `time_to_sec`
	{
		functionId: TIME_TO_SEC,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeToSec
				},
			},
		},
	},

	// function `quarter`
	{
		functionId: QUARTER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToQuarter
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToQuarter
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToQuarter
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToQuarter
				},
			},
		},
	},

	// function `second`
	{
		functionId: SECOND,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToSecond
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToSecond
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeToSecond
				},
			},
		},
	},

	// function `dayname`
	{
		functionId: DAYNAME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToDayName
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToDayName
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToDayName
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToDayName
				},
			},
		},
	},

	// function `monthname`
	{
		functionId: MONTHNAME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToMonthName
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToMonthName
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToMonthName
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToMonthName
				},
			},
		},
	},

	// function `dayofmonth`
	{
		functionId: DAYOFMONTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToDay
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToDay
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToDay
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToDay
				},
			},
		},
	},

	// function `microsecond`
	{
		functionId: MICROSECOND,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToMicrosecond
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToMicrosecond
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeToMicrosecond
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StringToMicrosecond
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StringToMicrosecond
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return StringToMicrosecond
				},
			},
		},
	},

	// function `str_to_date`, `to_date`
	{
		functionId: STR_TO_DATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:           0,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_varchar, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, normalizeStrToDateScale(parameters[2].Scale))
				},

				newOp: func() executeLogicOfOverload {
					return builtInStrToDatetime
				},
			},

			{
				overloadId:           1,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},

				newOp: func() executeLogicOfOverload {
					return builtInStrToDate
				},
			},

			{
				overloadId:           2,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_varchar, types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, normalizeStrToDateScale(parameters[2].Scale))
				},

				newOp: func() executeLogicOfOverload {
					return builtInStrToTime
				},
			},
		},
	},

	// function `time`
	{
		functionId: TIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimeToTime
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToTime
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToTime
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Int64ToTime
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Decimal128ToTime
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToTime
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToTime
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToTime
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToTime
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToTime
				},
			},
		},
	},

	// function `timediff`
	{
		functionId: TIMEDIFF,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_time, types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiff[types.Time]
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					t := types.T_time.ToType()
					t.Scale = parameters[0].Scale
					return t
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiff[types.Datetime]
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiffString
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiffString
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varchar, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiffString
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiffString
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiffString
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_varchar, types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiffString
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_text, types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, 6)
				},
				newOp: func() executeLogicOfOverload {
					return TimeDiffString
				},
			},
		},
	},

	// function `timestamp`
	{
		functionId: TIMESTAMP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToTimestamp
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToTimestamp
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToTimestamp
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToTimestamp
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToTimestamp
				},
			},
		},
	},

	// function `timestampdiff`
	{
		functionId: TIMESTAMPDIFF,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_datetime, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiff
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_date, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffDate
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_timestamp, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffTimestamp
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffString
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char, types.T_datetime, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiff
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_char, types.T_date, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffDate
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_char, types.T_timestamp, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffTimestamp
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_char, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffString
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_varchar, types.T_date, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffDateString
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffStringDate
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_varchar, types.T_timestamp, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffTimestampDate
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_varchar, types.T_date, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampDiffDateTimestamp
				},
			},
		},
	},

	// function `to_days`
	{
		functionId: TO_DAYS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInToDays
				},
			},
		},
	},

	// function `from_days`
	{
		functionId: FROM_DAYS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInFromDays
				},
			},
		},
	},

	// function `get_format`
	{
		functionId: GET_FORMAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return GetFormat
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return GetFormat
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return GetFormat
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return GetFormat
				},
			},
		},
	},

	// function `to_seconds`
	{
		functionId: TO_SECONDS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInToSeconds
				},
			},
		},
	},

	// function `unix_timestamp`
	{
		functionId: UNIX_TIMESTAMP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    unixTimestampTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInUnixTimestamp
				},
			},
			// Persisted v4.2 overloads retain their released NULL and result contracts.
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInUnixTimestampLegacy
				},
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInUnixTimestampVarcharToInt64Legacy
				},
			},
			{
				overloadId: 3,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_decimal128, 38, 6)
				},
				newOp: func() executeLogicOfOverload {
					return builtInUnixTimestampVarcharToDecimal128Legacy
				},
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
				newOp: func() executeLogicOfOverload {
					return builtInUnixTimestamp
				},
			},
			{
				overloadId: 6,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInUnixTimestampVarcharToInt64
				},
			},
			{
				overloadId: 7,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_decimal128, 38, 6)
				},
				newOp: func() executeLogicOfOverload {
					return builtInUnixTimestampVarcharToDecimal128
				},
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

	// function `week`
	{
		functionId: WEEK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToWeek
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToWeek
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_date, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToWeek
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_datetime, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToWeek
				},
			},
		},
	},

	// function `weekofyear`
	{
		functionId: WEEKOFYEAR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToWeekOfYear
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToWeekOfYear
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToWeekOfYear
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToWeekOfYear
				},
			},
		},
	},

	// function `weekday`
	{
		functionId: WEEKDAY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToWeekday
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToWeekday
				},
			},
		},
	},

	// function `dayofweek`
	{
		functionId: DAYOFWEEK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToDayOfWeek
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToDayOfWeek
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TimestampToDayOfWeek
				},
			},
		},
	},

	// function `yearweek`
	{
		functionId: YEARWEEK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekDate
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_date, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekDate
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekDatetime
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_datetime, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekDatetime
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekTimestamp
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_timestamp, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekTimestamp
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekString
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekString
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekString
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekString
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekString
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_text, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return YearWeekString
				},
			},
		},
	},

	// function `year`
	{
		functionId: YEAR,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateToYear
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DatetimeToYear
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateStringToYear
				},
			},
		},
	},

	// function `date_trunc`
	{
		functionId: DATE_TRUNC,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    dateTruncCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateTrunc
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateTruncDate
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DateTruncTimestamp
				},
			},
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
	// function `add_fault_point`
	{
		functionId: ADD_FAULT_POINT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return AddFaultPoint
				},
			},
		},
	},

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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return DisableFaultInjection
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return EnableFaultInjection
				},
			},
		},
	},

	// function `fault_inject`
	{
		functionId: FAULT_INJECT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FaultInject
				},
			},
		},
	},

	// function `mo_logtail_applied_time`
	{
		functionId: MO_LOGTAIL_APPLIED_TIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return moLogtailAppliedTime
				},
			},
		},
	},

	// function `mo_ctl`
	{
		functionId: MO_CTL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoCtl
				},
			},
		},
	},

	// function `mo_enable_memory_usage_detail`
	{
		functionId: MO_ENABLE_MEMORY_USAGE_DETAIL,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoEnableMemUsageDetail
				},
			},
		},
	},

	// function `mo_disable_memory_usage_detail`
	{
		functionId: MO_DISABLE_MEMORY_USAGE_DETAIL,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoDisableMemUsageDetail
				},
			},
		},
	},

	// function `remove_fault_point`
	{
		functionId: REMOVE_FAULT_POINT,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RemoveFaultPoint
				},
			},
		},
	},

	// function `sleep`
	{
		functionId: SLEEP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_uint64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Sleep[uint64]
				},
			},
			{
				overloadId:      0,
				args:            []types.T{types.T_float64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameter []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Sleep[float64]
				},
			},
		},
	},
	// function `get_lock`
	{
		functionId: GET_LOCK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_float64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return GetLock
				},
			},
		},
	},

	// function `release_lock`
	{
		functionId: RELEASE_LOCK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ReleaseLock
				},
			},
		},
	},

	// function `is_free_lock`
	{
		functionId: IS_FREE_LOCK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsFreeLock
				},
			},
		},
	},

	// function `is_used_lock`
	{
		functionId: IS_USED_LOCK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsUsedLock
				},
			},
		},
	},

	// function `release_all_locks`
	{
		functionId: RELEASE_ALL_LOCKS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ReleaseAllLocks
				},
			},
		},
	},
	// function `trigger_fault_point`
	{
		functionId: TRIGGER_FAULT_POINT,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return TriggerFaultPoint
				},
			},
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
				newOp: func() executeLogicOfOverload {
					return Truncate
				},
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
				newOp: func() executeLogicOfOverload {
					return TruncateTimestamp
				},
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
			{
				overloadId:      0,
				args:            []types.T{types.T_int64, types.T_int64, types.T_int64, types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Divisor
				},
			},
		},
	},

	// function `LAST_DAY`
	{
		functionId: LAST_DAY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LastDay
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LastDay
				},
			},
		},
	},

	// function `MAKEDATE`
	{
		functionId: MAKEDATE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MakeDateString
				},
			},
		},
	},

	// function `MAKETIME`
	{
		functionId: MAKETIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    makeTimeCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64, types.T_int64, types.T_int64},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_uint64, types.T_uint64},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64, types.T_float64, types.T_float64},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int32, types.T_int32, types.T_int32},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_uint32, types.T_uint32, types.T_uint32},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_varchar, types.T_float64, types.T_float64},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_float64, types.T_varchar, types.T_float64},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_float64},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_float64, types.T_float64, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_varchar, types.T_float64, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_float64, types.T_varchar, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp: func() executeLogicOfOverload {
					return MakeTime
				},
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_decimal128, types.T_float64, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_decimal128, types.T_varchar, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_decimal128, types.T_decimal128, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 15,
				args:       []types.T{types.T_decimal128, types.T_float64, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 16,
				args:       []types.T{types.T_decimal128, types.T_varchar, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 17,
				args:       []types.T{types.T_decimal128, types.T_decimal128, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 18,
				args:       []types.T{types.T_float64, types.T_decimal128, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 19,
				args:       []types.T{types.T_varchar, types.T_decimal128, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 20,
				args:       []types.T{types.T_float64, types.T_decimal128, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 21,
				args:       []types.T{types.T_varchar, types.T_decimal128, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 22,
				args:       []types.T{types.T_decimal256, types.T_float64, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 23,
				args:       []types.T{types.T_decimal256, types.T_varchar, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 24,
				args:       []types.T{types.T_decimal256, types.T_decimal128, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 25,
				args:       []types.T{types.T_decimal256, types.T_decimal256, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 26,
				args:       []types.T{types.T_decimal256, types.T_float64, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 27,
				args:       []types.T{types.T_decimal256, types.T_varchar, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 28,
				args:       []types.T{types.T_decimal256, types.T_decimal128, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 29,
				args:       []types.T{types.T_decimal256, types.T_decimal256, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 30,
				args:       []types.T{types.T_float64, types.T_decimal256, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 31,
				args:       []types.T{types.T_varchar, types.T_decimal256, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 32,
				args:       []types.T{types.T_decimal128, types.T_decimal256, types.T_float64},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 33,
				args:       []types.T{types.T_float64, types.T_decimal256, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 34,
				args:       []types.T{types.T_varchar, types.T_decimal256, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
			{
				overloadId: 35,
				args:       []types.T{types.T_decimal128, types.T_decimal256, types.T_varchar},
				retType:    makeTimeReturnType,
				newOp:      func() executeLogicOfOverload { return MakeTime },
			},
		},
	},

	versionedPeriodBuiltin(PERIOD_ADD, legacyPeriodAdd, PeriodAdd),
	versionedPeriodBuiltin(PERIOD_DIFF, legacyPeriodDiff, PeriodDiff),

	// function `sec_to_time`
	{
		functionId: SEC_TO_TIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SecToTime
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SecToTime
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SecToTime
				},
			},
		},
	},
}

var supportedOthersBuiltIns = []FuncNew{
	// function `build_version`
	{
		functionId: BUILD_VERSION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            nil,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BuildVersion
				},
			},
		},
	},

	// function `charset`
	{
		functionId: CHARSET,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Charset
				},
			},
		},
	},

	// function `collation`
	{
		functionId: COLLATION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Collation
				},
			},
		},
	},

	// function `inet6_aton`
	{
		functionId: INET6_ATON,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Inet6Aton
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_char},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Inet6Aton
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_text},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Inet6Aton
				},
			},
		},
	},

	// function `inet6_ntoa`
	{
		functionId: INET6_NTOA,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varbinary},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Inet6Ntoa
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_binary},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Inet6Ntoa
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_blob},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Inet6Ntoa
				},
			},
		},
	},

	// function `inet_aton`
	{
		functionId: INET_ATON,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InetAton
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_char},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InetAton
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_text},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InetAton
				},
			},
		},
	},

	// function `inet_ntoa`
	{
		functionId: INET_NTOA,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_uint64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InetNtoa
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_uint32},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InetNtoa
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InetNtoa
				},
			},
			{
				overloadId:      3,
				args:            []types.T{types.T_int32},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return InetNtoa
				},
			},
		},
	},

	// function `interval`
	{
		functionId: INTERVAL,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    builtInIntervalCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInterval
				},
			},
		},
	},

	// function `is_ipv4`
	{
		functionId: IS_IPV4,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_char},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_text},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4
				},
			},
		},
	},

	// function `is_ipv6`
	{
		functionId: IS_IPV6,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv6
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_char},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv6
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_text},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv6
				},
			},
		},
	},

	// function `is_ipv4_compat`
	{
		functionId: IS_IPV4_COMPAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varbinary},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4Compat
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_binary},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4Compat
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_blob},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4Compat
				},
			},
		},
	},

	// function `is_ipv4_mapped`
	{
		functionId: IS_IPV4_MAPPED,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varbinary},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4Mapped
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_binary},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4Mapped
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_blob},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IsIPv4Mapped
				},
			},
		},
	},

	// function `connection_id`
	{
		functionId: CONNECTION_ID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{},
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ConnectionID
				},
			},
		},
	},

	// function `current_account_id`
	{
		functionId: CURRENT_ACCOUNT_ID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentAccountID
				},
			},
		},
	},

	// function `current_account_name`
	{
		functionId: CURRENT_ACCOUNT_NAME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentAccountName
				},
			},
		},
	},

	// function `current_role`
	{
		functionId: CURRENT_ROLE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentRole
				},
			},
		},
	},

	// function `current_role_id`
	{
		functionId: CURRENT_ROLE_ID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentRoleID
				},
			},
		},
	},

	// function `current_user_id`
	{
		functionId: CURRENT_USER_ID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentUserID
				},
			},
		},
	},

	// function `current_role_name`
	{
		functionId: CURRENT_ROLE_NAME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{},
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentRoleName
				},
			},
		},
	},

	// function `current_user_name`
	{
		functionId: CURRENT_USER_NAME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInCurrentUserName
				},
			},
		},
	},

	// function `Database`, `schema`
	{
		functionId: DATABASE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            nil,
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInDatabase
				},
			},
		},
	},

	// function `found_rows`
	{
		functionId: FOUND_ROWS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return FoundRows
				},
			},
		},
	},

	// function `git_version`
	{
		functionId: GIT_VERSION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            nil,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return GitVersion
				},
			},
		},
	},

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
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInHash
				},
			},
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
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInHashPartition
				},
			},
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
				newOp: func() executeLogicOfOverload {
					return builtInNameConst
				},
			},
		},
	},

	// function `icu_version`
	{
		functionId: ICULIBVERSION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return ICULIBVersion
				},
			},
		},
	},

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
				newOp: func() executeLogicOfOverload {
					return iffFn
				},
			},
		},
	},

	// function `internal_auto_increment`
	// 'internal_auto_increment' is used to obtain the current auto_increment column value of the table under the specified database
	{
		functionId: INTERNAL_AUTO_INCREMENT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalAutoIncrement
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalAutoIncrement
				},
			},
		},
	},

	// function `mo_is_legacy_temporary_table`
	// Used by catalog metadata predicates while pre-marker temporary rows can
	// remain alive across an asynchronous tenant upgrade.
	{
		functionId: MO_IS_LEGACY_TEMPORARY_TABLE,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInIsLegacyTemporaryTable
				},
			},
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
			{overloadId: 0, args: []types.T{types.T_float32}, retType: constraintKeyType, newOp: func() executeLogicOfOverload { return floatConstraintKey[float32] }},
			{overloadId: 1, args: []types.T{types.T_float64}, retType: constraintKeyType, newOp: func() executeLogicOfOverload { return floatConstraintKey[float64] }},
			{overloadId: 2, args: []types.T{types.T_varchar}, retType: constraintKeyType, newOp: func() executeLogicOfOverload { return tupleConstraintKey }},
			{overloadId: 3, args: []types.T{types.T_varbinary}, retType: constraintKeyType, newOp: func() executeLogicOfOverload { return tupleConstraintKey }},
		},
	},
	{
		functionId: INDEX_BINARY_PREFIX,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varbinary, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return IndexBinaryPrefix
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_binary, types.T_int64},
				retType: func(_ []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IndexBinaryPrefix
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob, types.T_int64},
				retType: func(_ []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return IndexBinaryPrefix
				},
			},
		},
	},
	{
		functionId: IVF_F32_L2_SCORE,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_float64},
			retType:    func([]types.Type) types.Type { return types.T_float64.ToType() },
			newOp: func() executeLogicOfOverload {
				return func(inputs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
					return opUnaryFixedToFixed(inputs, result, proc, length, metric.RoundDistanceToElemDomain, selectList)
				}
			},
		}, {
			overloadId: 1,
			args:       []types.T{types.T_float64, types.T_varchar},
			retType:    func([]types.Type) types.Type { return types.T_float64.ToType() },
			newOp: func() executeLogicOfOverload {
				return func(inputs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
					return opBinaryFixedStrToFixedWithErrorCheck(inputs, result, proc, length, metric.SQLDistanceF64, selectList)
				}
			},
		}, {
			overloadId: 2,
			args:       []types.T{types.T_array_float64, types.T_array_float64},
			retType:    func([]types.Type) types.Type { return types.T_float64.ToType() },
			newOp:      func() executeLogicOfOverload { return ivfF64RankInnerProduct },
		}},
	},

	// function `mo_index_sub_part`
	{
		functionId: MO_INDEX_SUB_PART,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			// Retained prefix length of one index part from
			// mo_catalog.mo_indexes.algo_params; SQL NULL without a
			// retained prefix.
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalIndexSubPart
				},
			},
		},
	},

	// function `internal_char_length`
	{
		functionId: INTERNAL_CHAR_LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalCharLength
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalCharLength
				},
			},
		},
	},

	// function `internal_char_size`
	{
		functionId: INTERNAL_CHAR_SIZE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalCharSize
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalCharSize
				},
			},
		},
	},

	// function `internal_column_character_set`
	{
		functionId: INTERNAL_COLUMN_CHARACTER_SET,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalCharacterSet
				},
			},
			{overloadId: 1, volatile: true, args: []types.T{types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return builtInInternalCharacterSet }},
			{overloadId: 2, volatile: true, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return builtInInternalCharacterSet }},
		},
	},

	// function `internal_datetime_scale`
	{
		functionId: INTERNAL_DATETIME_SCALE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalDatetimeScale
				},
			},
		},
	},

	// function `internal_numeric_precision`
	{
		functionId: INTERNAL_NUMERIC_PRECISION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalNumericPrecision
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalNumericPrecision
				},
			},
		},
	},

	// function `internal_numeric_scale`
	{
		functionId: INTERNAL_NUMERIC_SCALE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalNumericScale
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInInternalNumericScale
				},
			},
		},
	},

	// function `last_insert_id`
	{
		functionId: LAST_INSERT_ID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				realTimeRelated: true,
				newOp: func() executeLogicOfOverload {
					return LastInsertID
				},
			},
			{overloadId: 1, args: []types.T{types.T_uint64}, volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return SetLastInsertID }},
		},
	},

	// function `last_kafka_message_id`: the offset of the last message a
	// completed Kafka external-table scan returned in this session (NULL
	// before any scan). Feed it back as __mo_read_start_id for exactly-once
	// chaining. See docs/cn/kafka_exttab.md.
	{
		functionId: LAST_KAFKA_MESSAGE_ID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				realTimeRelated: true,
				newOp: func() executeLogicOfOverload {
					return builtInLastKafkaMessageID
				},
			},
		},
	},

	// function `last_query_id`, `last_uuid`
	{
		functionId: LAST_QUERY_ID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LastQueryIDWithoutParam
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LastQueryID
				},
			},
		},
	},

	// function `load_file`
	// confused function.
	{
		functionId: LOAD_FILE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LoadFile
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LoadFile
				},
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_datalink},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LoadFileDatalink
				},
			},
		},
	},

	{
		functionId: CHECK_ASYNC_DATALINK_SOURCE,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0, volatile: true,
			args:    []types.T{types.T_datalink, types.T_bool},
			retType: func(_ []types.Type) types.Type { return types.T_bool.ToType() },
			newOp:   func() executeLogicOfOverload { return CheckAsyncDatalinkSource },
		}},
	},
	// function `load_text`
	// Like load_file but returns the datalink's EXTRACTED plain text (PDF/DOCX
	// parsed via GetPlainText), not the raw bytes — so it yields the same text the
	// fulltext index build indexes. Used by fulltext2 CDC datalink resolution.
	{
		functionId: LOAD_TEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LoadText
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LoadText
				},
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_datalink},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return LoadText
				},
			},
		},
	},

	// function `save_file`
	// confused function.
	{
		functionId: SAVE_FILE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_datalink, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return WriteFileDatalink
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_datalink, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return WriteFileDatalink
				},
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_datalink, types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return WriteFileDatalink
				},
			},
		},
	},

	// function `mo_memory_usage`
	{
		functionId: MO_MEMORY_USAGE,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				volatile:        true,
				realTimeRelated: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoMemUsage
				},
			},
		},
	},
	// function `mo_memory`
	{
		functionId: MO_MEMORY,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId:      0,
				volatile:        true,
				realTimeRelated: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoMemory
				},
			},
		},
	},
	// function `mo_cpu`
	{
		functionId: MO_CPU,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId:      0,
				volatile:        true,
				realTimeRelated: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoCPU
				},
			},
		},
	},
	// function `mo_cpu_dump`
	{
		functionId: MO_CPU_DUMP,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId:      0,
				volatile:        true,
				realTimeRelated: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoCPUDump
				},
			},
		},
	},

	// function `mo_show_visible_bin`
	{
		functionId: MO_SHOW_VISIBLE_BIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInMoShowVisibleBin
				},
			},
		},
	},

	// function `mo_show_visible_bin_enum`
	{
		functionId: MO_SHOW_VISIBLE_BIN_ENUM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInMoShowVisibleBinEnum
				},
			},
		},
	},

	// function `mo_show_col_qunique`
	{
		functionId: MO_SHOW_COL_UNIQUE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInMoShowColUnique
				},
			},
		},
	},

	{
		functionId: UNICODE_CI_KEY,
		class:      plan.Function_STRICT, layout: STANDARD_FUNCTION, checkFn: fixedTypeMatch,
		Overloads: []overload{{overloadId: 0, args: []types.T{types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCIKey }},
			{overloadId: 1, args: []types.T{types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICompare }},
			{overloadId: 2, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
			// TEXT and mixed TEXT/VARCHAR signatures retain the full input Varlena.
			{overloadId: 3, args: []types.T{types.T_text}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCIKey }},
			{overloadId: 4, args: []types.T{types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICompare }},
			{overloadId: 5, args: []types.T{types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICompare }},
			{overloadId: 6, args: []types.T{types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICompare }},
			{overloadId: 7, args: []types.T{types.T_text, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
			{overloadId: 8, args: []types.T{types.T_varchar, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
			{overloadId: 9, args: []types.T{types.T_text, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
			{overloadId: 10, args: []types.T{types.T_varchar, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
			{overloadId: 11, args: []types.T{types.T_text, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
			{overloadId: 12, args: []types.T{types.T_varchar, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
			{overloadId: 13, args: []types.T{types.T_text, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUnicodeCI) }},
		},
	},
	{
		functionId: UNICODE_CI_LIKE,
		class:      plan.Function_STRICT, layout: STANDARD_FUNCTION, checkFn: fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCILike }},
			{overloadId: 1, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 2, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			// TEXT and mixed TEXT/VARCHAR signatures retain the full input Varlena.
			{overloadId: 3, args: []types.T{types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCILike }},
			{overloadId: 4, args: []types.T{types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCILike }},
			{overloadId: 5, args: []types.T{types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCILike }},
			{overloadId: 6, args: []types.T{types.T_text, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 7, args: []types.T{types.T_varchar, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 8, args: []types.T{types.T_text, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 9, args: []types.T{types.T_varchar, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 10, args: []types.T{types.T_text, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 11, args: []types.T{types.T_varchar, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 12, args: []types.T{types.T_text, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 13, args: []types.T{types.T_text, types.T_varchar, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 14, args: []types.T{types.T_varchar, types.T_text, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 15, args: []types.T{types.T_text, types.T_text, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 16, args: []types.T{types.T_varchar, types.T_varchar, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 17, args: []types.T{types.T_text, types.T_varchar, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 18, args: []types.T{types.T_varchar, types.T_text, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
			{overloadId: 19, args: []types.T{types.T_text, types.T_text, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCICharacterLike }},
		},
	},
	{
		functionId: UCA0900_AI_CI_KEY,
		class:      plan.Function_STRICT, layout: STANDARD_FUNCTION, checkFn: fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AIKey }},
			{overloadId: 1, args: []types.T{types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICompare }},
			{overloadId: 2, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUCA0900AI) }},
			{overloadId: 3, args: []types.T{types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AIKey }},
			{overloadId: 4, args: []types.T{types.T_varchar, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICompare }},
			{overloadId: 5, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900Between }},
			// TEXT and mixed TEXT/VARCHAR signatures retain the full input Varlena.
			{overloadId: 6, args: []types.T{types.T_text}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AIKey }},
			{overloadId: 7, args: []types.T{types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICompare }},
			{overloadId: 8, args: []types.T{types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICompare }},
			{overloadId: 9, args: []types.T{types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICompare }},
			{overloadId: 10, args: []types.T{types.T_text, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUCA0900AI) }},
			{overloadId: 11, args: []types.T{types.T_varchar, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUCA0900AI) }},
			{overloadId: 12, args: []types.T{types.T_text, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUCA0900AI) }},
			{overloadId: 13, args: []types.T{types.T_varchar, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUCA0900AI) }},
			{overloadId: 14, args: []types.T{types.T_text, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUCA0900AI) }},
			{overloadId: 15, args: []types.T{types.T_varchar, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUCA0900AI) }},
			{overloadId: 16, args: []types.T{types.T_text, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(compareUCA0900AI) }},
			{overloadId: 17, args: []types.T{types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AIKey }},
			{overloadId: 18, args: []types.T{types.T_text, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICompare }},
			{overloadId: 19, args: []types.T{types.T_varchar, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICompare }},
			{overloadId: 20, args: []types.T{types.T_text, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICompare }},
			{overloadId: 21, args: []types.T{types.T_text, types.T_varchar, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900Between }},
			{overloadId: 22, args: []types.T{types.T_varchar, types.T_text, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900Between }},
			{overloadId: 23, args: []types.T{types.T_text, types.T_text, types.T_varchar, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900Between }},
			{overloadId: 24, args: []types.T{types.T_varchar, types.T_varchar, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900Between }},
			{overloadId: 25, args: []types.T{types.T_text, types.T_varchar, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900Between }},
			{overloadId: 26, args: []types.T{types.T_varchar, types.T_text, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900Between }},
			{overloadId: 27, args: []types.T{types.T_text, types.T_text, types.T_text, types.T_bool}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900Between }},
		},
	},
	{
		functionId: UNICODE_CI_ORDER_KEY,
		class:      plan.Function_STRICT, layout: STANDARD_FUNCTION, checkFn: fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCIOrderKey }},
			// TEXT and mixed TEXT/VARCHAR signatures retain the full input Varlena.
			{overloadId: 1, args: []types.T{types.T_text}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return unicodeCIOrderKey }},
		},
	},
	{
		functionId: UCA0900_AI_CI_LIKE,
		class:      plan.Function_STRICT, layout: STANDARD_FUNCTION, checkFn: fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICharacterLike }},
			// TEXT and mixed TEXT/VARCHAR signatures retain the full input Varlena.
			{overloadId: 1, args: []types.T{types.T_text, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICharacterLike }},
			{overloadId: 2, args: []types.T{types.T_varchar, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICharacterLike }},
			{overloadId: 3, args: []types.T{types.T_text, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICharacterLike }},
			{overloadId: 4, args: []types.T{types.T_varchar, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICharacterLike }},
			{overloadId: 5, args: []types.T{types.T_text, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICharacterLike }},
			{overloadId: 6, args: []types.T{types.T_varchar, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICharacterLike }},
			{overloadId: 7, args: []types.T{types.T_text, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return uca0900AICharacterLike }},
		},
	},
	{
		functionId: ENUM_GENERAL_CI_KEY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType:    func([]types.Type) types.Type { return types.T_varbinary.ToType() },
				newOp:      func() executeLogicOfOverload { return enumGeneralCIKey },
			},
			// Collation validation can return TEXT without changing its visible OID.
			{overloadId: 1, args: []types.T{types.T_text}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return enumGeneralCIKey }},
		},
	},
	{
		functionId: ENUM_GENERAL_CI_COMPARE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType:    func([]types.Type) types.Type { return types.T_int64.ToType() },
				newOp:      func() executeLogicOfOverload { return enumGeneralCICompare },
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType:    func([]types.Type) types.Type { return types.T_bool.ToType() },
				newOp:      func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) },
			},
			// Collation validation can return TEXT without changing its visible OID.
			{overloadId: 2, args: []types.T{types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return enumGeneralCICompare }},
			{overloadId: 3, args: []types.T{types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return enumGeneralCICompare }},
			{overloadId: 4, args: []types.T{types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return enumGeneralCICompare }},
			{overloadId: 5, args: []types.T{types.T_text, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) }},
			{overloadId: 6, args: []types.T{types.T_varchar, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) }},
			{overloadId: 7, args: []types.T{types.T_text, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) }},
			{overloadId: 8, args: []types.T{types.T_varchar, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) }},
			{overloadId: 9, args: []types.T{types.T_text, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) }},
			{overloadId: 10, args: []types.T{types.T_varchar, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) }},
			{overloadId: 11, args: []types.T{types.T_text, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareGeneralCI) }},
		},
	},
	{
		functionId: ENUM_PARAM_COMPARE,
		class:      plan.Function_PRODUCE_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_enum, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_bool, types.T_int64, types.T_int64},
			retType:    func([]types.Type) types.Type { return types.T_int64.ToType() },
			newOp:      func() executeLogicOfOverload { return enumParamCompare },
		}},
	},
	{
		functionId: COLLATION_UTF8_BIN_KEY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType:    func([]types.Type) types.Type { return types.T_varbinary.ToType() },
				newOp:      func() executeLogicOfOverload { return collationUTF8BinKey },
			},
			// Collation validation can return TEXT without changing its visible OID.
			{overloadId: 1, args: []types.T{types.T_text}, retType: func([]types.Type) types.Type { return types.T_varbinary.ToType() }, newOp: func() executeLogicOfOverload { return collationUTF8BinKey }},
		},
	},
	{
		functionId: COLLATION_UTF8_BIN_COMPARE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType:    func([]types.Type) types.Type { return types.T_int64.ToType() },
				newOp:      func() executeLogicOfOverload { return collationUTF8BinCompare },
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType:    func([]types.Type) types.Type { return types.T_bool.ToType() },
				newOp:      func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) },
			},
			// Collation validation can return TEXT without changing its visible OID.
			{overloadId: 2, args: []types.T{types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return collationUTF8BinCompare }},
			{overloadId: 3, args: []types.T{types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return collationUTF8BinCompare }},
			{overloadId: 4, args: []types.T{types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, newOp: func() executeLogicOfOverload { return collationUTF8BinCompare }},
			{overloadId: 5, args: []types.T{types.T_text, types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) }},
			{overloadId: 6, args: []types.T{types.T_varchar, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) }},
			{overloadId: 7, args: []types.T{types.T_text, types.T_text, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) }},
			{overloadId: 8, args: []types.T{types.T_varchar, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) }},
			{overloadId: 9, args: []types.T{types.T_text, types.T_varchar, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) }},
			{overloadId: 10, args: []types.T{types.T_varchar, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) }},
			{overloadId: 11, args: []types.T{types.T_text, types.T_text, types.T_text}, retType: func([]types.Type) types.Type { return types.T_bool.ToType() }, newOp: func() executeLogicOfOverload { return collatedBetween(collation.CompareUTF8Bin) }},
		},
	},

	// function `cast_index_to_value`
	{
		functionId: CAST_INDEX_TO_VALUE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_enum},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastIndexToValue
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_enum, types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastIndexToValue
				},
			},
		},
	},

	// function `cast_value_to_index`
	{
		functionId: CAST_VALUE_TO_INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_enum.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return castReleasedValueToIndex
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_enum.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return castReleasedValueToIndex
				},
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType:         func(parameters []types.Type) types.Type { return types.T_enum.ToType() },
				newOp:           func() executeLogicOfOverload { return CastValueToIndex },
			},
			{
				overloadId: 3,
				args: []types.T{types.T_varchar, types.T_enum, types.T_int64, types.T_int64,
					types.T_varchar, types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType:         func(parameters []types.Type) types.Type { return types.T_enum.ToType() },
				newOp:           func() executeLogicOfOverload { return castEnumToEnum },
			},
			{
				overloadId: 4, args: []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_enum.ToType() },
				newOp:   func() executeLogicOfOverload { return CastValueToIndex },
			},
		},
	},

	// Internal conversion of an ENUM display value to its canonical ordinal.
	{
		functionId: ENUM_DISPLAY_TO_INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64},
			volatile:        true,
			realTimeRelated: true,
			retType: func(parameters []types.Type) types.Type {
				return types.T_enum.ToType()
			},
			newOp: func() executeLogicOfOverload {
				return EnumDisplayToIndex
			},
		}},
	},

	// function `cast_index_value_to_index`
	{
		functionId: CAST_INDEX_VALUE_TO_INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_uint16},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_enum.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastIndexValueToIndex
				},
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_uint16, types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_enum.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastIndexValueToIndex
				},
			},
			{
				overloadId: 2, args: []types.T{types.T_varchar, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_enum.ToType() },
				newOp:   func() executeLogicOfOverload { return castNumericToEnum[int64] },
			},
			{
				overloadId: 3, args: []types.T{types.T_varchar, types.T_uint64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_enum.ToType() },
				newOp:   func() executeLogicOfOverload { return castNumericToEnum[uint64] },
			},
			{
				overloadId: 4, args: []types.T{types.T_varchar, types.T_int64, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_enum.ToType() },
				newOp:   func() executeLogicOfOverload { return castNumericToEnum[int64] },
			},
			{
				overloadId: 5, args: []types.T{types.T_varchar, types.T_uint64, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_enum.ToType() },
				newOp:   func() executeLogicOfOverload { return castNumericToEnum[uint64] },
			},
			{
				overloadId: 6, args: []types.T{types.T_varchar, types.T_float64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_enum.ToType() },
				newOp:   func() executeLogicOfOverload { return castNumericToEnum[float64] },
			},
			{
				overloadId: 7, args: []types.T{types.T_varchar, types.T_float64, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_enum.ToType() },
				newOp:   func() executeLogicOfOverload { return castNumericToEnum[float64] },
			},
		},
	},

	// function `cast_index_to_set_value`
	{
		functionId: CAST_INDEX_TO_SET_VALUE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_uint64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastSetIndexToValue
				},
			},
			{
				overloadId: 1, args: []types.T{types.T_varchar, types.T_uint64, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_varchar.ToType() },
				newOp:   func() executeLogicOfOverload { return CastSetIndexToValue },
			},
		},
	},

	// function `cast_set_value_to_index`
	{
		functionId: CAST_SET_VALUE_TO_INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastSetValueToIndex
				},
			},
			{
				overloadId: 1, args: []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return CastSetValueToIndex },
			},
			{
				overloadId: 2, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return CastSetValueToIndex },
			},
			{
				overloadId: 3, args: []types.T{types.T_varchar, types.T_uint64, types.T_varchar, types.T_int64, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return castSetToSet },
			},
		},
	},

	// function `cast_set_index_value_to_index`
	{
		functionId: CAST_SET_INDEX_VALUE_TO_INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_uint64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastSetIndexValueToIndex
				},
			},
			{
				overloadId: 1, args: []types.T{types.T_varchar, types.T_uint64, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return CastSetIndexValueToIndex },
			},
			{
				overloadId: 2, args: []types.T{types.T_varchar, types.T_int64, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return castNumericToSet[int64] },
			},
			{
				overloadId: 3, args: []types.T{types.T_varchar, types.T_float64, types.T_int64},
				volatile: true, realTimeRelated: true,
				retType: func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:   func() executeLogicOfOverload { return castNumericToSet[float64] },
			},
		},
	},

	// function `cast_geometry_to_subtype`
	{
		functionId: CAST_GEOMETRY_TO_SUBTYPE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_geometry},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastGeometryToSubtype
				},
			},
			{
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
		},
	},

	// function `cast_json_to_array`
	{
		functionId: CAST_JSON_TO_ARRAY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_json},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastJsonToArray
				},
			},
		},
	},

	// function `cast_nano_to_timestamp`
	{
		functionId: CAST_NANO_TO_TIMESTAMP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_int64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastNanoToTimestamp
				},
			},
		},
	},

	// function `cast_range_value_unit`
	{
		functionId: CAST_RANGE_VALUE_UNIT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint8, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return CastRangeValueUnit
				},
			},
		},
	},

	// function `mo_table_rows`
	{
		functionId: MO_TABLE_ROWS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoTableRows
				},
			},
		},
	},

	// function `mo_table_size`
	{
		functionId: MO_TABLE_SIZE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoTableSize
				},
			},
		},
	},

	// function `mo_table_col_max`
	{
		functionId: MO_TABLE_COL_MAX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoTableColMax
				},
			},
		},
	},

	// function `mo_table_col_min`
	{
		functionId: MO_TABLE_COL_MIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoTableColMin
				},
			},
		},
	},

	// function `roles_graphml`
	{
		functionId: ROLES_GRAPHML,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RolesGraphml
				},
			},
		},
	},

	// function `row_count`
	{
		functionId: ROW_COUNT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return RowCount
				},
			},
		},
	},

	// sequence related functions
	// function `nextval`
	{
		functionId: NEXTVAL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Nextval
				},
			},
		},
	},
	// function `setval`
	{
		functionId: SETVAL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args: []types.T{
					types.T_varchar,
					types.T_varchar,
				},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Setval
				},
			},
			{
				overloadId: 1,
				args: []types.T{
					types.T_varchar,
					types.T_varchar,
					types.T_bool,
				},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Setval
				},
			},
		},
	},
	// function `currval`
	{
		functionId: CURRVAL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Currval
				},
			},
		},
	},
	// function lastval
	{
		functionId: LASTVAL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            nil,
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Lastval
				},
			},
		},
	},

	// function `user`, `system_user`, "current_user", "session_user"
	{
		functionId: USER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{},
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return User
				},
			},
		},
	},

	// esql_tvf / sql_tvf connection management. Volatile so the connect side
	// effect runs and is never constant-folded.
	{
		functionId: ESQL_TVF_CONNECT,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInEsqlTvfConnect
				},
			},
		},
	},
	{
		functionId: SQL_TVF_CONNECT,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInSqlTvfConnect
				},
			},
		},
	},
	{
		functionId: ESQL_TVF_DISCONNECT,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInEsqlTvfDisconnect
				},
			},
		},
	},
	{
		functionId: SQL_TVF_DISCONNECT,
		class:      plan.Function_NONE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInSqlTvfDisconnect
				},
			},
		},
	},
	// function `uuid`
	{
		functionId: UUID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uuid.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInUUID
				},
			},
		},
	},

	// function `is_uuid`
	{
		functionId: IS_UUID,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInIsUUID
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInIsUUID
				},
			},
		},
	},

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
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInUUIDToBin
				},
			},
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
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return builtInBinToUUID
				},
			},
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
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				newOp: func() executeLogicOfOverload {
					return Values
				},
			},
		},
	},

	// function `version`
	{
		functionId: VERSION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            nil,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return Version
				},
			},
		},
	},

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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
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
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_bool, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_bool.ToType()
			},
			newOp: func() executeLogicOfOverload {
				return func(
					parameters []*vector.Vector,
					result vector.FunctionResultWrapper,
					proc *process.Process,
					length int,
					_ *FunctionSelectList,
				) error {
					checkFlags := vector.GenerateFunctionFixedTypeParameter[bool](parameters[0])
					errMsgs := vector.GenerateFunctionStrParameter(parameters[1])
					value, null := errMsgs.GetStrValue(0)
					if null {
						return moerr.NewInternalError(
							proc.Ctx,
							"the CHECK constraint error message should not be null",
						)
					}
					errMsg := functionUtil.QuickBytesToStr(value)
					res := vector.MustFunctionResult[bool](result)
					for i := uint64(0); i < uint64(length); i++ {
						flag, isNull := checkFlags.GetValue(i)
						if isNull || !flag {
							return moerr.NewConstraintViolation(proc.Ctx, errMsg)
						}
						res.AppendMustValue(true)
					}
					return nil
				}
			},
		}},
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
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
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
				newOp: func() executeLogicOfOverload {
					return runPythonUdf
				},
			},
		},
	},

	// function `BITMAP_BIT_POSITION`
	{
		functionId: BITMAP_BIT_POSITION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitmapBitPosition
				},
			},
		},
	},

	// function `BITMAP_BUCKET_NUMBER`
	{
		functionId: BITMAP_BUCKET_NUMBER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitmapBucketNumber
				},
			},
		},
	},

	// function `BITMAP_COUNT`
	{
		functionId: BITMAP_COUNT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return BitmapCount
				},
			},
		},
	},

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
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return HllCardinality
				},
			},
		},
	},

	// function `SHA1`
	{
		functionId: SHA1,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return SHA1Func
				},
			},
		},
	},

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
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return GroupingFunc
				},
			},
		},
	},

	// function `FULLTEXT_MATCH`
	{
		functionId: FULLTEXT_MATCH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: fulltext_expand_overload(types.T_float32),
	},
	{
		functionId: FULLTEXT_MATCH_SCORE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: fulltext_expand_overload(types.T_float32),
	},

	// function `mo_tuple_expr`
	{
		functionId: MO_TUPLE_EXPR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() executeLogicOfOverload {
					return MoTupleExpr
				},
			},
		},
	},
}

// fulltext_match supports varchar, char and text.  Expand the function signature to all possible combination of input types
func fulltext_expand_overload(rettyp types.T) []overload {

	overloads := make([]overload, 0)
	supported_types := []types.T{types.T_varchar, types.T_char, types.T_text, types.T_json, types.T_datalink}
	curr := 0

	prefix_types := []types.T{types.T_varchar, types.T_int64}

	// single key
	for _, t := range supported_types {
		o := overload{
			overloadId: curr,
			args:       append(prefix_types, t),
			retType: func(parameters []types.Type) types.Type {
				return rettyp.ToType()
			},
			newOp: func() executeLogicOfOverload {
				if rettyp == types.T_bool {
					return fullTextMatch
				} else {
					return fullTextMatchScore
				}
			},
		}

		overloads = append(overloads, o)
		curr += 1
	}

	// two keys
	for _, t1 := range supported_types {
		for _, t2 := range supported_types {
			o := overload{
				overloadId: curr,
				args:       append(prefix_types, []types.T{t1, t2}...),
				retType: func(parameters []types.Type) types.Type {
					return rettyp.ToType()
				},
				newOp: func() executeLogicOfOverload {
					if rettyp == types.T_bool {
						return fullTextMatch
					} else {
						return fullTextMatchScore
					}
				},
			}

			overloads = append(overloads, o)
			curr += 1
		}
	}

	// three keys
	for _, t1 := range supported_types {
		for _, t2 := range supported_types {
			for _, t3 := range supported_types {
				o := overload{
					overloadId: curr,
					args:       append(prefix_types, []types.T{t1, t2, t3}...),
					retType: func(parameters []types.Type) types.Type {
						return rettyp.ToType()
					},
					newOp: func() executeLogicOfOverload {
						if rettyp == types.T_bool {
							return fullTextMatch
						} else {
							return fullTextMatchScore
						}
					},
				}

				overloads = append(overloads, o)
				curr += 1
			}
		}
	}

	// up to 3 keys for now.  add more combination below.

	return overloads
}

func MoCtl(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) (err error) {
	return ctl.MoCtl(ivecs, result, proc, length)
}

func FaultInject(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) (err error) {
	return fj.FaultInject(ivecs, result, proc, length)
}

func quoteOverload(id int, arg types.T, fn executeLogicOfOverload) overload {
	return overload{
		overloadId: id,
		args:       []types.T{arg},
		retType:    func([]types.Type) types.Type { return types.T_varchar.ToType() },
		newOp:      func() executeLogicOfOverload { return fn },
	}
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
