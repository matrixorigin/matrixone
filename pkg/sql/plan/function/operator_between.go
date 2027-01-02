// Copyright 2023 Matrix Origin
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

package function

import (
	"bytes"
	"sort"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

func betweenImpl(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	if isMixedDatetimeTimestampTypes(parameters) {
		return opBetweenDatetimeTimestamp(parameters, vector.MustFunctionResult[bool](result), proc, length, true)
	}
	oid := parameters[0].GetType().Oid
	if (oid.IsMySQLString() || oid == types.T_datalink) &&
		(!parameters[1].IsConst() || !parameters[2].IsConst() || parameters[1].IsConstNull() || parameters[2].IsConstNull()) {
		return betweenStringRows(parameters, result, length, selectList, bytes.Compare)
	}
	return evalConstantRange(parameters, result, length, false)
}

func isMixedDatetimeTimestampTypes(parameters []*vector.Vector) bool {
	if len(parameters) != 3 {
		return false
	}
	hasDatetime, hasTimestamp := false, false
	for _, parameter := range parameters {
		switch parameter.GetType().Oid {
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

func fullPrecisionTemporalBetween(parameters []*vector.Vector, result vector.FunctionResultWrapper,
	proc *process.Process, length int, _ *FunctionSelectList) error {
	rs := vector.MustFunctionResult[bool](result)
	if isMixedDatetimeTimestampTypes(parameters) {
		return opBetweenDatetimeTimestamp(parameters, rs, proc, length, false)
	}
	if parameters[0].GetType().Oid == types.T_timestamp {
		return opBetweenTemporal[types.Timestamp, types.Timestamp, types.Timestamp](parameters, rs, length, false,
			func(value, lower types.Timestamp) bool { return value >= lower },
			func(value, upper types.Timestamp) bool { return value <= upper })
	}
	return opBetweenTemporal[types.Datetime, types.Datetime, types.Datetime](parameters, rs, length, false,
		func(value, lower types.Datetime) bool { return value >= lower },
		func(value, upper types.Datetime) bool { return value <= upper })
}

func opBetweenDatetimeTimestamp(
	parameters []*vector.Vector,
	result *vector.FunctionResult[bool],
	proc *process.Process,
	length int,
	legacy bool,
) error {
	zone := proc.GetSessionInfo().TimeZone
	valueScale, lowerScale, upperScale := int32(6), int32(6), int32(6)
	if legacy {
		valueScale = parameters[0].GetType().Scale
		lowerScale = parameters[1].GetType().Scale
		upperScale = parameters[2].GetType().Scale
	}

	switch {
	case parameters[0].GetType().Oid == types.T_datetime &&
		parameters[1].GetType().Oid == types.T_datetime:
		return opBetweenTemporal[types.Datetime, types.Datetime, types.Timestamp](
			parameters, result, length, legacy,
			func(value, lower types.Datetime) bool { return value >= lower },
			func(value types.Datetime, upper types.Timestamp) bool {
				return value.ToTimestamp(zone).TruncateToScale(upperScale) <= upper
			})
	case parameters[0].GetType().Oid == types.T_datetime &&
		parameters[2].GetType().Oid == types.T_datetime:
		return opBetweenTemporal[types.Datetime, types.Timestamp, types.Datetime](
			parameters, result, length, legacy,
			func(value types.Datetime, lower types.Timestamp) bool {
				return value.ToTimestamp(zone).TruncateToScale(lowerScale) >= lower
			},
			func(value, upper types.Datetime) bool { return value <= upper })
	case parameters[0].GetType().Oid == types.T_datetime:
		return opBetweenDatetimeAndTimestampBounds(
			parameters, result, zone, lowerScale, length, legacy,
		)
	case parameters[0].GetType().Oid == types.T_timestamp &&
		parameters[1].GetType().Oid == types.T_timestamp:
		return opBetweenTemporal[types.Timestamp, types.Timestamp, types.Datetime](
			parameters, result, length, legacy,
			func(value, lower types.Timestamp) bool { return value >= lower },
			func(value types.Timestamp, upper types.Datetime) bool {
				return value <= upper.ToTimestamp(zone).TruncateToScale(valueScale)
			})
	case parameters[0].GetType().Oid == types.T_timestamp &&
		parameters[2].GetType().Oid == types.T_timestamp:
		return opBetweenTemporal[types.Timestamp, types.Datetime, types.Timestamp](
			parameters, result, length, legacy,
			func(value types.Timestamp, lower types.Datetime) bool {
				return value >= lower.ToTimestamp(zone).TruncateToScale(valueScale)
			},
			func(value, upper types.Timestamp) bool { return value <= upper })
	default:
		return opBetweenTemporal[types.Timestamp, types.Datetime, types.Datetime](
			parameters, result, length, legacy,
			func(value types.Timestamp, lower types.Datetime) bool {
				return value >= lower.ToTimestamp(zone).TruncateToScale(valueScale)
			},
			func(value types.Timestamp, upper types.Datetime) bool {
				return value <= upper.ToTimestamp(zone).TruncateToScale(valueScale)
			})
	}
}

// The pre-existing BETWEEN cast rule converted the value using the lower
// comparison's target type, then reused that value for the upper comparison.
// Preserve that observable precision contract while keeping the plan operands
// cross-typed so storage can still see an unwrapped DATETIME column.
func opBetweenDatetimeAndTimestampBounds(
	parameters []*vector.Vector,
	result *vector.FunctionResult[bool],
	zone *time.Location,
	timestampScale int32,
	length int,
	legacy bool,
) error {
	valueParam := vector.GenerateFunctionFixedTypeParameter[types.Datetime](parameters[0])
	lowerParam := vector.GenerateFunctionFixedTypeParameter[types.Timestamp](parameters[1])
	upperParam := vector.GenerateFunctionFixedTypeParameter[types.Timestamp](parameters[2])
	resultVector := result.GetResultVector()
	values := vector.MustFixedColNoTypeCheck[bool](resultVector)
	resultNulls := resultVector.GetNulls()

	for i := uint64(0); i < uint64(length); i++ {
		value, valueNull := valueParam.GetValue(i)
		lower, lowerNull := lowerParam.GetValue(i)
		upper, upperNull := upperParam.GetValue(i)
		if valueNull || legacy && (lowerNull || upperNull) {
			resultNulls.Add(i)
			continue
		}
		instant := value.ToTimestamp(zone).TruncateToScale(timestampScale)
		if !lowerNull && instant < lower || !upperNull && instant > upper {
			values[i] = false
		} else if lowerNull || upperNull {
			resultNulls.Add(i)
		} else {
			values[i] = true
		}
	}
	return nil
}

func opBetweenTemporal[
	V types.Datetime | types.Timestamp,
	L types.Datetime | types.Timestamp,
	U types.Datetime | types.Timestamp,
](
	parameters []*vector.Vector,
	result *vector.FunctionResult[bool],
	length int,
	legacy bool,
	matchesLower func(V, L) bool,
	matchesUpper func(V, U) bool,
) error {
	valueParam := vector.GenerateFunctionFixedTypeParameter[V](parameters[0])
	lowerParam := vector.GenerateFunctionFixedTypeParameter[L](parameters[1])
	upperParam := vector.GenerateFunctionFixedTypeParameter[U](parameters[2])
	resultVector := result.GetResultVector()
	values := vector.MustFixedColNoTypeCheck[bool](resultVector)
	resultNulls := resultVector.GetNulls()

	for i := uint64(0); i < uint64(length); i++ {
		value, valueNull := valueParam.GetValue(i)
		lower, lowerNull := lowerParam.GetValue(i)
		upper, upperNull := upperParam.GetValue(i)
		if valueNull || legacy && (lowerNull || upperNull) {
			resultNulls.Add(i)
			continue
		}
		if !lowerNull && !matchesLower(value, lower) || !upperNull && !matchesUpper(value, upper) {
			values[i] = false
		} else if lowerNull || upperNull {
			resultNulls.Add(i)
		} else {
			values[i] = true
		}
	}
	return nil
}

func collatedBetween(compare func(string, string) int) executeLogicOfOverload {
	return func(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
		return betweenStringRows(args, result, rows, selected, func(a, b []byte) int {
			return compare(functionUtil.QuickBytesToStr(a), functionUtil.QuickBytesToStr(b))
		})
	}
}

func betweenStringRows(parameters []*vector.Vector, result vector.FunctionResultWrapper, length int, selected *FunctionSelectList, compare func([]byte, []byte) int) error {
	value := vector.GenerateFunctionStrParameter(parameters[0])
	lower := vector.GenerateFunctionStrParameter(parameters[1])
	upper := vector.GenerateFunctionStrParameter(parameters[2])
	out := vector.MustFunctionResult[bool](result)
	for i := uint64(0); i < uint64(length); i++ {
		v, vn := value.GetStrValue(i)
		lo, ln := lower.GetStrValue(i)
		hi, hn := upper.GetStrValue(i)
		// SQL (v >= lo AND v <= hi): a known false wins over UNKNOWN.
		outside := (!ln && compare(v, lo) < 0) || (!hn && compare(v, hi) > 0)
		null := selected.Contains(i) || vn || (!outside && (ln || hn))
		if err := out.Append(!outside, null); err != nil {
			return err
		}
	}
	return nil
}

func inRangeImpl(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, _ *FunctionSelectList) error {
	return evalConstantRange(parameters, result, length, false)
}

// BETWEEN supplies two inclusive bounds. IN_RANGE adds a flag whose low
// two bits open the lower and upper endpoints, respectively.
func evalConstantRange(parameters []*vector.Vector, result vector.FunctionResultWrapper, length int, prefix bool) error {
	if length == 0 {
		return nil
	}
	value := parameters[0]
	vec := result.GetResultVector()
	if value.IsConstNull() || parameters[1].IsNull(0) || parameters[2].IsNull(0) ||
		(len(parameters) == 4 && parameters[3].IsNull(0)) {
		nulls.AddRange(vec.GetNulls(), 0, uint64(length))
		return nil
	}
	values := vector.MustFixedColWithTypeCheck[bool](vec)[:length]
	if value.HasNull() {
		nulls.Set(vec.GetNulls(), value.GetNulls())
	}
	var flag uint8
	if len(parameters) == 4 {
		flag = vector.GetFixedAtWithTypeCheck[uint8](parameters[3], 0)
		// An unsupported flag matches nothing. Do this before binary search
		// can mask off high bits, and overwrite any previous batch's values.
		if flag > 3 {
			clear(values)
			return nil
		}
	}
	out := values
	if value.IsConst() {
		out = values[:1]
	}
	switch value.GetType().Oid {
	case types.T_bool:
		rangeBool(parameters, out, flag)

	case types.T_bit:
		rangeOrdered[uint64](parameters, out, flag)
	case types.T_int8:
		rangeOrdered[int8](parameters, out, flag)
	case types.T_int16:
		rangeOrdered[int16](parameters, out, flag)
	case types.T_int32:
		rangeOrdered[int32](parameters, out, flag)
	case types.T_int64:
		rangeOrdered[int64](parameters, out, flag)
	case types.T_uint8:
		rangeOrdered[uint8](parameters, out, flag)
	case types.T_uint16:
		rangeOrdered[uint16](parameters, out, flag)
	case types.T_uint32:
		rangeOrdered[uint32](parameters, out, flag)
	case types.T_uint64:
		rangeOrdered[uint64](parameters, out, flag)
	case types.T_float32:
		rangeOrdered[float32](parameters, out, flag)
	case types.T_float64:
		rangeOrdered[float64](parameters, out, flag)
	case types.T_date:
		rangeOrdered[types.Date](parameters, out, flag)
	case types.T_datetime:
		rangeOrdered[types.Datetime](parameters, out, flag)
	case types.T_time:
		rangeOrdered[types.Time](parameters, out, flag)
	case types.T_timestamp:
		rangeOrdered[types.Timestamp](parameters, out, flag)

	case types.T_uuid:
		rangeCompared(parameters, out, flag, types.CompareUuid)
	case types.T_decimal64:
		rangeCompared(parameters, out, flag, types.CompareDecimal64)
	case types.T_decimal128:
		rangeCompared(parameters, out, flag, types.CompareDecimal128)
	case types.T_decimal256:
		rangeCompared(parameters, out, flag, types.CompareDecimal256)
	case types.T_Rowid:
		rangeCompared(parameters, out, flag, func(lhs, rhs types.Rowid) int {
			return lhs.Compare(&rhs)
		})

	case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_binary, types.T_varbinary, types.T_datalink:
		rangeBytes(parameters, out, flag, prefix)
	default:
		panic("unreached code")
	}

	if value.IsConst() {
		for i := 1; i < length; i++ {
			values[i] = out[0]
		}
	}
	return nil
}

func rangeBool(args []*vector.Vector, out []bool, flag uint8) {
	values := vector.MustFixedColWithTypeCheck[bool](args[0])
	lo := vector.GetFixedAtWithTypeCheck[bool](args[1], 0)
	hi := vector.GetFixedAtWithTypeCheck[bool](args[2], 0)
	// False precedes true. Decide membership just once for each value.
	includeFalse := !lo && flag&1 == 0 && (hi || flag&2 == 0)
	includeTrue := hi && flag&2 == 0 && (!lo || flag&1 == 0)
	if includeFalse == includeTrue {
		for i := range out {
			out[i] = includeTrue
		}
	} else if includeTrue {
		copy(out, values)
	} else {
		for i := range out {
			out[i] = !values[i]
		}
	}
}

// The upper index is exclusive. Equal or reversed bounds can leave an empty interval.
func fillSortedRange(out []bool, start, end int) {
	clear(out[:start])
	for i := start; i < end; i++ {
		out[i] = true
	}
	clear(out[end:])
}

func rangeOrdered[T constraints.Integer | constraints.Float](args []*vector.Vector, out []bool, flag uint8) {
	values := vector.MustFixedColWithTypeCheck[T](args[0])
	lo := vector.GetFixedAtWithTypeCheck[T](args[1], 0)
	hi := vector.GetFixedAtWithTypeCheck[T](args[2], 0)
	if args[0].GetSorted() && !args[0].HasNull() {
		start := sort.Search(len(out), func(i int) bool {
			if flag&1 != 0 {
				return values[i] > lo
			}
			return values[i] >= lo
		})
		end := sort.Search(len(out), func(i int) bool {
			if flag&2 != 0 {
				return values[i] >= hi
			}
			return values[i] > hi
		})
		fillSortedRange(out, start, end)
		return
	}
	// Keep the endpoint choice outside the numeric loop.
	switch flag {
	case 0:
		for i := range out {
			out[i] = values[i] >= lo && values[i] <= hi
		}
	case 1:
		for i := range out {
			out[i] = values[i] > lo && values[i] <= hi
		}
	case 2:
		for i := range out {
			out[i] = values[i] >= lo && values[i] < hi
		}
	case 3:
		for i := range out {
			out[i] = values[i] > lo && values[i] < hi
		}
	}
}

// An open endpoint excludes equality, so the comparison must be at least
// +1 at the lower bound or at most -1 at the upper bound.
func rangeCompared[T types.FixedSizeTExceptStrType](args []*vector.Vector, out []bool, flag uint8, compare func(T, T) int) {
	values := vector.MustFixedColWithTypeCheck[T](args[0])
	lo := vector.GetFixedAtWithTypeCheck[T](args[1], 0)
	hi := vector.GetFixedAtWithTypeCheck[T](args[2], 0)
	minLower, maxUpper := int(flag&1), -int(flag>>1)
	if args[0].GetSorted() && !args[0].HasNull() {
		start := sort.Search(len(out), func(i int) bool { return compare(values[i], lo) >= minLower })
		end := sort.Search(len(out), func(i int) bool { return compare(values[i], hi) > maxUpper })
		fillSortedRange(out, start, end)
		return
	}
	for i := range out {
		out[i] = compare(values[i], lo) >= minLower && compare(values[i], hi) <= maxUpper
	}
}

func rangeBytes(args []*vector.Vector, out []bool, flag uint8, prefix bool) {
	compare := bytes.Compare
	if prefix {
		compare = types.PrefixCompare
	}
	values, area := vector.MustVarlenaRawData(args[0])
	lo, hi := args[1].GetBytesAt(0), args[2].GetBytesAt(0)
	minLower, maxUpper := int(flag&1), -int(flag>>1)
	if args[0].GetSorted() && !args[0].HasNull() {
		start := sort.Search(len(out), func(i int) bool { return compare(values[i].GetByteSlice(area), lo) >= minLower })
		end := sort.Search(len(out), func(i int) bool { return compare(values[i].GetByteSlice(area), hi) > maxUpper })
		fillSortedRange(out, start, end)
		return
	}
	if args[0].HasNull() {
		nsp := args[0].GetNulls()
		for i := range out {
			if nsp.Contains(uint64(i)) {
				out[i] = false
				continue
			}
			v := values[i].GetByteSlice(area)
			out[i] = compare(v, lo) >= minLower && compare(v, hi) <= maxUpper
		}
		return
	}
	// Keep comparisons direct in the dense loop.
	for i := range out {
		v := values[i].GetByteSlice(area)
		if prefix {
			out[i] = types.PrefixCompare(v, lo) >= minLower && types.PrefixCompare(v, hi) <= maxUpper
		} else {
			out[i] = bytes.Compare(v, lo) >= minLower && bytes.Compare(v, hi) <= maxUpper
		}
	}
}
