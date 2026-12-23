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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
)

var supportedAggInNewFramework = []FuncNew{
	{
		functionId:                   COUNT,
		class:                        plan.Function_AGG | plan.Function_PRODUCE_NO_NULL,
		hasExecutableCTASTypeDefault: true,
		layout:                       STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) >= 1 {
				// Build a cast list matching the number of arguments; a T_any
				// argument (e.g. a NULL literal in COUNT(DISTINCT NULL, col))
				// casts to int64. Returning a shorter cast list than the number
				// of args would fail with "cast types length not match args length".
				kk := make([]types.Type, len(inputs))
				needCast := false
				for i, in := range inputs {
					if in.Oid == types.T_any {
						needCast = true
						kk[i] = types.T_int64.ToType()
						continue
					}
					kk[i] = in
				}
				if needCast {
					return newCheckResultWithCast(0, kk)
				}
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedAggParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				aggName: "count",
			},
		},
	},

	{
		functionId:                   STARCOUNT,
		class:                        plan.Function_AGG | plan.Function_PRODUCE_NO_NULL,
		hasExecutableCTASTypeDefault: true,
		layout:                       STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 {
				if inputs[0].Oid == types.T_any {
					return newCheckResultWithCast(0, []types.Type{types.T_int64.ToType()})
				}
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedAggParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				aggName: "count(*)",
			},
		},
	},

	{
		functionId: MIN,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return minMaxTypeCheck(inputs)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    ReturnFirstArgType,
				aggName:    "min",
			},
		},
	},

	{
		functionId: MAX,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return minMaxTypeCheck(inputs)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    ReturnFirstArgType,
				aggName:    "max",
			},
		},
	},

	{
		functionId: SUM,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return sumAvgTypeCheck(inputs)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.SumReturnType,
				aggName:    "sum",
			},
		},
	},

	{
		functionId: AVG,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return sumAvgTypeCheck(inputs)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.AvgReturnType,
				aggName:    "avg",
			},
		},
	},

	{
		functionId: AVG_TW_CACHE,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return fixedUnaryAggTypeCheck(inputs, aggexec.AvgTwCacheSupportedTypes)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.AvgTwCacheReturnType,
				aggName:    "avg_tw_cache",
			},
		},
	},

	{
		functionId: AVG_TW_RESULT,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return fixedUnaryAggTypeCheck(inputs, aggexec.AvgTwResultSupportedTypes)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.AvgTwResultReturnType,
				aggName:    "avg_tw_result",
			},
		},
	},

	{
		functionId: GROUP_CONCAT,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) > 0 {
				kk := make([]types.Type, len(inputs))
				needCast := false
				for i, in := range inputs {
					if in.Oid == types.T_any {
						needCast = true
						kk[i] = types.T_text.ToType()
						continue
					}
					if !aggexec.IsGroupConcatSupported(in) {
						return newCheckResultWithFailure(failedAggParametersWrong)
					}

					kk[i] = in
				}
				if needCast {
					return newCheckResultWithCast(0, kk)
				}
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedAggParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.GroupConcatReturnType,
				aggName:    "group_concat",
			},
		},
	},

	{
		functionId: JSON_ARRAYAGG,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) != 1 {
				return newCheckResultWithFailure(failedAggParametersWrong)
			}
			if inputs[0].Oid == types.T_any {
				return newCheckResultWithCast(0, []types.Type{types.T_text.ToType()})
			}
			if widened, ok := jsonAggWidenedType(inputs[0]); ok {
				return newCheckResultWithCast(0, []types.Type{widened})
			}
			return newCheckResultWithSuccess(0)
		},
		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				aggName: "json_arrayagg",
			},
		},
	},

	{
		functionId: JSON_OBJECTAGG,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) != 2 {
				return newCheckResultWithFailure(failedAggParametersWrong)
			}
			key := inputs[0]
			val := inputs[1]
			switch {
			case key.Oid == types.T_any:
				key = types.T_varchar.ToType()
			case key.Oid == types.T_json:
				key = types.T_text.ToType()
			case key.IsNumeric() && key.Oid != types.T_bit:
				// BIT is included in IsNumeric, but remains outside the
				// conventional numeric-key compatibility set.
				key = types.T_varchar.ToType()
			case !key.Oid.IsMySQLString():
				return newCheckResultWithFailure(failedAggParametersWrong)
			}
			if widened, ok := jsonAggWidenedType(val); ok {
				val = widened
			}
			return newCheckResultWithCast(0, []types.Type{key, val})
		},
		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				aggName: "json_objectagg",
			},
		},
	},

	{
		functionId: APPROX_COUNT,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 {
				if inputs[0].Oid == types.T_any {
					return newCheckResultWithCast(0, []types.Type{types.T_uint64.ToType()})
				}
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedAggParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				aggName: "approx_count",
			},
		},
	},

	// todo: it's a better way to rewrite `approx_count_distinct` to `approx_count(distinct col)`?. not sure.
	{
		functionId: APPROX_COUNT_DISTINCT,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 {
				if inputs[0].Oid == types.T_any {
					return newCheckResultWithCast(0, []types.Type{types.T_uint64.ToType()})
				}
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedAggParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				aggName: "approx_count_distinct",
			},
		},
	},

	// function `__mo_uda`: a call of a CREATE AGGREGATE aggregate. Only the
	// binder creates one, with the aggregate's definition as its
	// configuration and the result type the definition gives, so no
	// argument types select it by name.
	{
		functionId: UDA,
		class:      plan.Function_AGG | plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},
		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    ReturnFirstArgType,
				aggName:    UdaFunctionName,
			},
		},
	},

	{
		functionId: ANY_VALUE,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return fixedUnaryAggTypeCheck(inputs, AnyValueSupportedTypes)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    ReturnFirstArgType,
				aggName:    "any_value",
			},
		},
	},

	{
		functionId:                   BIT_AND,
		class:                        plan.Function_AGG | plan.Function_PRODUCE_NO_NULL,
		hasExecutableCTASTypeDefault: true,
		layout:                       STANDARD_FUNCTION,
		checkFn:                      bitOpsAggTypeCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    BitOpsReturnType,
				aggName:    "bit_and",
			},
		},
	},

	{
		functionId:                   BIT_OR,
		class:                        plan.Function_AGG | plan.Function_PRODUCE_NO_NULL,
		hasExecutableCTASTypeDefault: true,
		layout:                       STANDARD_FUNCTION,
		checkFn:                      bitOpsAggTypeCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    BitOpsReturnType,
				aggName:    "bit_or",
			},
		},
	},

	{
		functionId:                   BIT_XOR,
		class:                        plan.Function_AGG | plan.Function_PRODUCE_NO_NULL,
		hasExecutableCTASTypeDefault: true,
		layout:                       STANDARD_FUNCTION,
		checkFn:                      bitOpsAggTypeCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    BitOpsReturnType,
				aggName:    "bit_xor",
			},
		},
	},

	{
		functionId: VAR_POP,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return mysqlNumericAggTypeCheck(inputs)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.VarStdDevReturnType,
				aggName:    "var_pop",
			},
		},
	},

	{
		functionId: STDDEV_POP,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return mysqlNumericAggTypeCheck(inputs)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.VarStdDevReturnType,
				aggName:    "stddev_pop",
			},
		},
	},

	{
		functionId: VAR_SAMPLE,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return mysqlNumericAggTypeCheck(inputs)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.VarStdDevReturnType,
				aggName:    "var_sample",
			},
		},
	},

	{
		functionId: STDDEV_SAMPLE,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return mysqlNumericAggTypeCheck(inputs)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.VarStdDevReturnType,
				aggName:    "stddev_sample",
			},
		},
	},

	{
		functionId: MEDIAN,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 && inputs[0].Oid == types.T_decimal256 &&
				(inputs[0].Width >= 76 || inputs[0].Scale >= 76) {
				return newCheckResultWithFailure(failedAggParametersWrong)
			}
			return fixedUnaryAggTypeCheck(inputs, aggexec.MedianSupportedType)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.MedianReturnType,
				aggName:    "median",
			},
		},
	},
	{
		functionId: APPROX_PERCENTILE,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			// (value, percentile), or (value) once the binder has taken the
			// percentile into the aggregate's configuration
			if len(inputs) != 1 && len(inputs) != 2 {
				return newCheckResultWithFailure(failedAggParametersWrong)
			}

			finalTypes := append([]types.Type(nil), inputs...)
			needCast := false
			if finalTypes[0].Oid == types.T_any {
				finalTypes[0] = aggexec.MedianSupportedType[0].ToType()
				needCast = true
			} else if !slices.Contains(aggexec.MedianSupportedType, finalTypes[0].Oid) {
				return newCheckResultWithFailure(failedAggParametersWrong)
			}

			// check Arg[1]: must be a supported integer, float, or decimal type
			if len(finalTypes) == 2 {
				switch finalTypes[1].Oid {
				case types.T_any:
					finalTypes[1] = types.T_float64.ToType()
					needCast = true
				case types.T_int32, types.T_int64, types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128:
				default:
					return newCheckResultWithFailure(failedAggParametersWrong)
				}
			}

			if needCast {
				return newCheckResultWithCast(0, finalTypes)
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.ApproxPercentileReturnType,
				aggName:    "approx_percentile",
			},
		},
	},
	{
		functionId: VECTOR_MATMUL,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			// vector_matmul(topk, id, vec, queries [, options]); queries is a JSON array of
			// vectors or a BLOB of little-endian float32 values, options a JSON object as
			// text or JSON. Once the binder has taken topk, queries and options into
			// the aggregate's configuration, the call is (id, vec).
			if len(inputs) == 2 {
				if !aggexec.VectorMatmulIDSupported(inputs[0].Oid) ||
					!aggexec.VectorMatmulVecSupported(inputs[1].Oid) {
					return newCheckResultWithFailure(failedAggParametersWrong)
				}
				return newCheckResultWithSuccess(0)
			}
			if len(inputs) != 4 && len(inputs) != 5 {
				return newCheckResultWithFailure(failedAggParametersWrong)
			}
			finalTypes := append([]types.Type(nil), inputs...)
			needCast := false
			switch {
			case finalTypes[0].Oid == types.T_int64:
			case finalTypes[0].Oid == types.T_any || finalTypes[0].Oid.IsInteger() || finalTypes[0].Oid.IsMySQLString():
				// a prepared parameter is typed as text at PREPARE
				finalTypes[0] = types.T_int64.ToType()
				needCast = true
			default:
				return newCheckResultWithFailure(failedAggParametersWrong)
			}
			for i := 3; i < len(finalTypes); i++ {
				switch finalTypes[i].Oid {
				case types.T_char, types.T_varchar, types.T_text, types.T_json:
				case types.T_blob:
					// queries as little-endian float32 values
					if i != 3 {
						return newCheckResultWithFailure(failedAggParametersWrong)
					}
				case types.T_any:
					finalTypes[i] = types.T_varchar.ToType()
					needCast = true
				default:
					return newCheckResultWithFailure(failedAggParametersWrong)
				}
			}
			if !aggexec.VectorMatmulIDSupported(finalTypes[1].Oid) ||
				!aggexec.VectorMatmulVecSupported(finalTypes[2].Oid) {
				return newCheckResultWithFailure(failedAggParametersWrong)
			}
			if needCast {
				return newCheckResultWithCast(0, finalTypes)
			}
			return newCheckResultWithSuccess(0)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.VectorMatmulReturnType,
				aggName:    "vector_matmul",
			},
		},
	},
	{
		functionId: PERCENTILE_CONT,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn:    orderedSetPercentileContCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.PercentileContReturnType,
				aggName:    "percentile_cont",
			},
		},
	},
	{
		functionId: PERCENTILE_DISC,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn:    orderedSetPercentileCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.PercentileDiscReturnType,
				aggName:    "percentile_disc",
			},
		},
	},

	// function `QUANTILE_EXACT_WEIGHTED`: exact weighted percentile aggregate.
	// Exact weighted percentile over (value, weight) rows; the third argument
	// is stripped into compile-time aggregate configuration.
	{
		functionId: QUANTILE_EXACT_WEIGHTED,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn:    quantileExactWeightedCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType:    aggexec.QuantileExactWeightedReturnType,
				aggName:    "quantileExactWeighted",
			},
		},
	},

	// function `BITMAP_CONSTRUCT_AGG`
	{
		functionId: BITMAP_CONSTRUCT_AGG,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return fixedUnaryAggTypeCheck(inputs, []types.T{types.T_uint64})
		},

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},

				isAgg:   true,
				aggName: "bitmap_construct_agg",
			},
		},
	},

	// function `BITMAP_OR_AGG`
	{
		functionId: BITMAP_OR_AGG,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return opaqueStateTypeCheck(inputs, failedAggParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},

				isAgg:   true,
				aggName: "bitmap_or_agg",
			},
		},
	},

	// function `HLL_ADD_AGG`
	{
		functionId: HLL_ADD_AGG,
		class:      plan.Function_AGG | plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 1 {
				if inputs[0].Oid == types.T_any {
					return newCheckResultWithCast(0, []types.Type{types.T_uint64.ToType()})
				}
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedAggParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},
				aggName: "hll_add_agg",
			},
		},
	},

	// function `HLL_MERGE_AGG`
	{
		functionId: HLL_MERGE_AGG,
		class:      plan.Function_AGG | plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return opaqueStateTypeCheck(inputs, failedAggParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				isAgg:      true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varbinary.ToType()
				},
				aggName: "hll_merge_agg",
			},
		},
	},
	{
		functionId: MAX_BY,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn:    maxByTypeCheck,
		Overloads: []overload{{
			overloadId: 0,
			isAgg:      true,
			retType:    ReturnFirstArgType,
			aggName:    "max_by",
		}},
	},
	{
		functionId: MAX_BY_NON_NULL,
		class:      plan.Function_AGG,
		layout:     STANDARD_FUNCTION,
		checkFn:    maxByTypeCheck,
		Overloads: []overload{{
			overloadId: 0,
			isAgg:      true,
			retType:    ReturnFirstArgType,
			aggName:    "max_by_non_null",
		}},
	},
}

func maxByTypeCheck(_ []overload, inputs []types.Type) checkResult {
	if len(inputs) != 3 {
		return newCheckResultWithFailure(failedAggParametersWrong)
	}
	casts := append([]types.Type(nil), inputs...)
	needCast := false
	for i := range casts {
		if casts[i].Oid == types.T_any {
			needCast = true
			if i == 0 {
				casts[i] = types.T_varchar.ToType()
			} else {
				casts[i] = types.T_int64.ToType()
			}
		}
	}
	// Only MIN/MAX have typed JSON key comparison. MAX_BY may return JSON,
	// but its ordering and tie keys must not reach the bytewise fallback.
	if !typeInList(casts[0].Oid, AnyValueSupportedTypes) ||
		casts[1].Oid == types.T_json || casts[2].Oid == types.T_json ||
		!typeInList(casts[1].Oid, MinMaxSupportedTypes) ||
		!typeInList(casts[2].Oid, MinMaxSupportedTypes) {
		return newCheckResultWithFailure(failedAggParametersWrong)
	}
	if needCast {
		return newCheckResultWithCast(0, casts)
	}
	return newCheckResultWithSuccess(0)
}

func typeInList(typ types.T, supported []types.T) bool {
	for _, candidate := range supported {
		if typ == candidate {
			return true
		}
	}
	return false
}

// BIT's storage domain is unsigned, but its legacy aggregate state is not
// widened. Bind through the existing UINT64 aggregate instead of changing the
// interpretation of old BIT partial states or treating BIT width as precision.
func sumAvgTypeCheck(inputs []types.Type) checkResult {
	if len(inputs) == 1 && inputs[0].Oid == types.T_enum {
		// MySQL consumes ENUM ordinals in the approximate aggregate domain.
		return newCheckResultWithCast(0, []types.Type{types.T_float64.ToType()})
	}
	if len(inputs) == 1 && inputs[0].Oid == types.T_bit {
		return newCheckResultWithCast(0, []types.Type{types.T_uint64.ToType()})
	}
	if len(inputs) == 1 && inputs[0].Oid == types.T_json {
		return newCheckResultWithCast(0, []types.Type{types.T_float64.ToType()})
	}
	// The low-precision float types have no native aggregate; widen to float32
	// (lossless) so SUM/AVG run on float32 and return float64, mirroring the
	// enum/bit widening above.
	if len(inputs) == 1 && isLowPrecFloat(inputs[0].Oid) {
		return newCheckResultWithCast(0, []types.Type{types.T_float32.ToType()})
	}
	if len(inputs) == 1 && (inputs[0].Oid.IsMySQLString() || inputs[0].Oid.IsDateRelate()) {
		return mysqlNumericAggTypeCheck(inputs)
	}
	// Preserve the existing numeric domains and bare NULL's UINT8 binding.
	return fixedUnaryAggTypeCheck(inputs, SumSupportedTypes)
}

// minMaxTypeCheck widens a low-precision float input to float32 (lossless) so MIN/MAX
// order by float value via the float32 executor -- newGenericMinMaxExec compares the
// raw uint bits, which do not order floats. Other types keep native MIN/MAX support.
func minMaxTypeCheck(inputs []types.Type) checkResult {
	if len(inputs) == 1 && isLowPrecFloat(inputs[0].Oid) {
		return newCheckResultWithCast(0, []types.Type{types.T_float32.ToType()})
	}
	return fixedUnaryAggTypeCheck(inputs, MinMaxSupportedTypes)
}

// mysqlNumericAggTypeCheck supplies MySQL numeric domains for statistical
// aggregates. BOOL uses 0/1 and ENUM uses its ordinal. SUM/AVG only delegate
// string and temporal inputs here, preserving their separate BOOL mode gate.
// JSON resolves to DOUBLE; SQL binding supplies its warning conversion.
func mysqlNumericAggTypeCheck(inputs []types.Type) checkResult {
	if len(inputs) != 1 {
		return newCheckResultWithFailure(failedAggParametersWrong)
	}

	t := inputs[0]
	switch {
	case t.Oid == types.T_bool:
		return newCheckResultWithCast(0, []types.Type{types.T_int8.ToType()})
	case t.Oid == types.T_enum:
		return newCheckResultWithCast(0, []types.Type{types.T_uint16.ToType()})
	case t.Oid == types.T_json:
		return newCheckResultWithCast(0, []types.Type{types.T_float64.ToType()})
	case t.Oid == types.T_any:
		return newCheckResultWithCast(0, []types.Type{types.T_float64.ToType()})
	case typeInList(t.Oid, SumSupportedTypes):
		return newCheckResultWithSuccess(0)
	case t.Oid.IsMySQLString():
		return newCheckResultWithCast(0, []types.Type{types.T_float64.ToType()})
	case t.Oid == types.T_date || t.Oid == types.T_time ||
		t.Oid == types.T_datetime || t.Oid == types.T_timestamp:
		scale := int32(0)
		if t.Oid != types.T_date {
			scale = t.Scale
		}
		return newCheckResultWithCast(0, []types.Type{
			types.New(types.T_decimal128, 38, scale),
		})
	default:
		return newCheckResultWithFailure(failedAggParametersWrong)
	}
}

var SumSupportedTypes = []types.T{
	types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
	types.T_int8, types.T_int16, types.T_int32, types.T_int64,
	types.T_float32, types.T_float64,
	types.T_decimal64, types.T_decimal128, types.T_decimal256,
	types.T_bit, types.T_year,
}

var MinMaxSupportedTypes = []types.T{
	types.T_rune1, types.T_rune2, types.T_rune3, types.T_rune4,
	types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
	types.T_int8, types.T_int16, types.T_int32, types.T_int64,
	types.T_float32, types.T_float64,
	types.T_date, types.T_datetime,
	types.T_timestamp, types.T_time, types.T_year,
	types.T_decimal64, types.T_decimal128, types.T_decimal256,
	types.T_bool,
	types.T_bit,
	types.T_varchar, types.T_char, types.T_blob, types.T_text, types.T_datalink,
	types.T_uuid,
	types.T_binary, types.T_varbinary,
	types.T_json,
}

var AnyValueSupportedTypes = []types.T{
	types.T_rune1, types.T_rune2, types.T_rune3, types.T_rune4,
	types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
	types.T_int8, types.T_int16, types.T_int32, types.T_int64,
	types.T_float32, types.T_float64,
	types.T_date, types.T_datetime,
	types.T_timestamp, types.T_time,
	types.T_decimal64, types.T_decimal128, types.T_decimal256,
	types.T_bit, types.T_year,
	types.T_bool,
	types.T_bit,
	types.T_varchar, types.T_char, types.T_blob, types.T_text, types.T_datalink,
	types.T_uuid,
	types.T_binary, types.T_varbinary, types.T_json,
	types.T_array_float32, types.T_array_float64,
	types.T_array_bf16, types.T_array_float16,
	types.T_array_int8, types.T_array_uint8,
	types.T_array_float8, types.T_array_float4,
	types.T_geometry, types.T_geometry32,
	types.T_enum,
	types.T_Rowid,
}

func ReturnFirstArgType(typs []types.Type) types.Type {
	return typs[0]
}

var BitOpsSupportedTypes = []types.T{
	types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
	types.T_int8, types.T_int16, types.T_int32, types.T_int64,
	types.T_binary, types.T_varbinary, types.T_blob,
	types.T_bit,
}

func bitOpsAggTypeCheck(_ []overload, inputs []types.Type) checkResult {
	if len(inputs) == 1 && inputs[0].Oid == types.T_enum {
		return newCheckResultWithCast(0, []types.Type{types.T_uint16.ToType()})
	}
	if len(inputs) == 1 && aggexec.IsBitwiseAggregateOperandTooWide(inputs[0]) {
		return newCheckResultWithFailure(failedBitwiseAggregateOperandsSize)
	}
	return fixedUnaryAggTypeCheck(inputs, BitOpsSupportedTypes)
}

var BitOpsReturnType = func(typs []types.Type) types.Type {
	if typs[0].Oid == types.T_binary || typs[0].Oid == types.T_varbinary || typs[0].Oid == types.T_blob {
		return typs[0]
	}
	return types.T_uint64.ToType()
}

// jsonAggWidenedType maps bf16/float16/float8/float4 to float32, vecf8/vecf4 to vecf32
// of the same dimension and a RuneX to the CHAR / VARCHAR it stands for: the types the
// JSON aggregates render. ok is false otherwise.
func jsonAggWidenedType(t types.Type) (types.Type, bool) {
	switch {
	case t.Oid.IsLowPrecisionFloat():
		return types.T_float32.ToType(), true
	case t.Oid.IsBlockScaledArray():
		return types.New(types.T_array_float32, t.Width, 0), true
	case t.Oid.IsRune():
		// a RuneX is aggregated as the CHAR / VARCHAR it stores
		return t.RuneStringType(), true
	}
	return t, false
}
