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

package function

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

func isStorageIntegerOid(oid types.T) bool {
	switch oid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		return true
	}
	return false
}

// Integer assignment adjusts a typed source to the target column boundary
// only when SQL mode or IGNORE permits it. Use an exact integer domain so a
// UINT64 source never passes through FLOAT64 before it is clipped.
func clampIntegerAssignmentSource(proc *process.Process, source *vector.Vector, target types.T,
	result vector.FunctionResultWrapper, length int) error {
	switch source.GetType().Oid {
	case types.T_int8:
		return clampIntegerAssignmentTarget(proc, vector.GenerateFunctionFixedTypeParameter[int8](source), target, result, length)
	case types.T_int16:
		return clampIntegerAssignmentTarget(proc, vector.GenerateFunctionFixedTypeParameter[int16](source), target, result, length)
	case types.T_int32:
		return clampIntegerAssignmentTarget(proc, vector.GenerateFunctionFixedTypeParameter[int32](source), target, result, length)
	case types.T_int64:
		return clampIntegerAssignmentTarget(proc, vector.GenerateFunctionFixedTypeParameter[int64](source), target, result, length)
	case types.T_uint8:
		return clampIntegerAssignmentTarget(proc, vector.GenerateFunctionFixedTypeParameter[uint8](source), target, result, length)
	case types.T_uint16:
		return clampIntegerAssignmentTarget(proc, vector.GenerateFunctionFixedTypeParameter[uint16](source), target, result, length)
	case types.T_uint32:
		return clampIntegerAssignmentTarget(proc, vector.GenerateFunctionFixedTypeParameter[uint32](source), target, result, length)
	case types.T_uint64, types.T_bit:
		return clampIntegerAssignmentTarget(proc, vector.GenerateFunctionFixedTypeParameter[uint64](source), target, result, length)
	}
	return moerr.NewInternalError(proc.Ctx, "unsupported integer assignment source")
}

func clampIntegerAssignmentTarget[S constraints.Integer](proc *process.Process,
	source vector.FunctionParameterWrapper[S], target types.T, result vector.FunctionResultWrapper,
	length int) error {
	switch target {
	case types.T_int8:
		return appendClampedIntegerAssignment(proc, source, vector.MustFunctionResult[int8](result), length)
	case types.T_int16:
		return appendClampedIntegerAssignment(proc, source, vector.MustFunctionResult[int16](result), length)
	case types.T_int32:
		return appendClampedIntegerAssignment(proc, source, vector.MustFunctionResult[int32](result), length)
	case types.T_int64:
		return appendClampedIntegerAssignment(proc, source, vector.MustFunctionResult[int64](result), length)
	case types.T_uint8:
		return appendClampedIntegerAssignment(proc, source, vector.MustFunctionResult[uint8](result), length)
	case types.T_uint16:
		return appendClampedIntegerAssignment(proc, source, vector.MustFunctionResult[uint16](result), length)
	case types.T_uint32:
		return appendClampedIntegerAssignment(proc, source, vector.MustFunctionResult[uint32](result), length)
	case types.T_uint64:
		return appendClampedIntegerAssignment(proc, source, vector.MustFunctionResult[uint64](result), length)
	}
	return moerr.NewInternalError(proc.Ctx, "unsupported integer assignment target")
}

func appendClampedIntegerAssignment[S, D constraints.Integer](proc *process.Process,
	source vector.FunctionParameterWrapper[S], result *vector.FunctionResult[D], length int) error {
	var zero D
	bits := integerAssignmentBitSize(result.GetType(), int(unsafe.Sizeof(zero)*8))
	signed := ^zero < zero
	maximum := uint64(math.MaxUint64)
	minimumMagnitude := uint64(0)
	if signed {
		minimumMagnitude = uint64(1) << (bits - 1)
		maximum = minimumMagnitude - 1
	} else if bits < 64 {
		maximum = (uint64(1) << bits) - 1
	}
	// Source signedness is fixed for the vector. Select conversion before the row loop.
	var sourceZero S
	sourceMagnitude := func(value S) (bool, uint64) {
		return false, uint64(value)
	}
	if ^sourceZero < sourceZero {
		sourceMagnitude = func(value S) (bool, uint64) {
			return signedIntegerMagnitude(int64(value))
		}
	}
	// The destination and diagnostic state are fixed for this vector; only the row varies.
	rangeWarning := newIntegerAssignmentRangeWarning(proc, result.GetType())
	for row := 0; row < length; row++ {
		value, isNull := source.GetValue(uint64(row))
		if isNull {
			if err := result.Append(zero, true); err != nil {
				return err
			}
			continue
		}
		negative, magnitude := sourceMagnitude(value)
		clipped := negative && (!signed || magnitude > minimumMagnitude) ||
			!negative && magnitude > maximum
		var converted D
		switch {
		case negative && !signed:
			converted = 0
		case negative && magnitude > minimumMagnitude:
			converted = D(-int64(minimumMagnitude))
		case negative:
			converted = D(-int64(magnitude))
		case magnitude > maximum:
			converted = D(maximum)
		default:
			converted = D(magnitude)
		}
		if clipped {
			rangeWarning.append(uint64(row))
		}
		if err := result.Append(converted, false); err != nil {
			return err
		}
	}
	return nil
}

func integerAssignmentBitSize(target types.Type, storageBits int) int {
	if target.IsMediumInt() {
		return int(target.Width)
	}
	return storageBits
}

func mediumIntAssignmentTypeName(target types.Type) string {
	if target.Oid == types.T_uint32 {
		return "mediumint unsigned"
	}
	return "mediumint"
}

type integerAssignmentRangeWarning struct {
	appender   warningDiagnosticAppender
	targetName string
	format     string
	rowOffset  uint64
}

func newIntegerAssignmentRangeWarning(proc *process.Process, target types.Type) integerAssignmentRangeWarning {
	if proc == nil {
		return integerAssignmentRangeWarning{}
	}
	appender, ok := proc.GetWarningSink().(warningDiagnosticAppender)
	if !ok {
		return integerAssignmentRangeWarning{}
	}
	warning := integerAssignmentRangeWarning{
		appender:  appender,
		format:    "Out of range value for %s assignment at row %d",
		rowOffset: proc.WarningRowOffset,
	}
	if target.IsMediumInt() {
		warning.format = "Out of range value for column '%s' at row %d"
		warning.targetName = "mediumint"
	} else {
		warning.targetName = target.Oid.String()
	}
	return warning
}

func (warning integerAssignmentRangeWarning) append(row uint64) {
	if warning.appender == nil {
		return
	}
	warning.appender.AppendWarningDiagnostic(moerr.ER_WARN_DATA_OUT_OF_RANGE,
		fmt.Sprintf(warning.format, warning.targetName, warning.rowOffset+row+1))
}

func appendIntegerAssignmentRangeWarning(proc *process.Process, target types.Type, row uint64) {
	newIntegerAssignmentRangeWarning(proc, target).append(row)
}

// Quoted radix text follows the legacy integer grammar. If the narrower
// MEDIUMINT parse fails on range, only a valid physical-width parse may be
// adjusted. Malformed text or values outside that grammar still fail.
func retryMediumIntRadixText[I constraints.Integer](
	ctx context.Context, proc *process.Process, target types.Type, text string, parseErr error,
	mode castMode, row uint64, parse func(string, int) (I, error),
) (I, bool, error) {
	if !errors.Is(parseErr, strconv.ErrRange) || !isAssignmentSpecialNumericSyntax(text) {
		return 0, false, parseErr
	}
	value, err := parse(text, 32)
	if err != nil {
		return value, false, err
	}
	if mode == castModeStrictStringWidth {
		return value, false, moerr.NewOutOfRangef(ctx, mediumIntAssignmentTypeName(target), "value '%d'", value)
	}
	minimum, maximum, _ := target.MediumIntBounds()
	appendIntegerAssignmentRangeWarning(proc, target, row)
	return I(min(max(int64(value), minimum), maximum)), true, nil
}

// A binary literal carries a big-endian unsigned magnitude. Check the range
// while reading the bytes so neither a uint64 nor the physical target wraps.
func binaryToIntegerAssignment[I constraints.Integer](ctx context.Context, proc *process.Process,
	source vector.FunctionParameterWrapper[types.Varlena], result *vector.FunctionResult[I],
	bits, length int, mode castMode,
) error {
	var zero I
	target := result.GetType()
	if ^zero < zero {
		bits--
	}
	maximum := maxBitValue(bits)
	for row := range length {
		raw, isNull := source.GetStrValue(uint64(row))
		if isNull {
			if err := result.Append(zero, true); err != nil {
				return err
			}
			continue
		}
		var magnitude uint64
		overflow := false
		for _, b := range raw {
			if magnitude > maximum>>8 {
				overflow = true
				break
			}
			magnitude = (magnitude << 8) | uint64(b)
		}
		if overflow || magnitude > maximum {
			if mode == castModeStrictStringWidth {
				return moerr.NewOutOfRangef(ctx, target.String(), "value 0x%x", raw)
			}
			magnitude = maximum
			appendIntegerAssignmentRangeWarning(proc, target, uint64(row))
		}
		if err := result.Append(I(magnitude), false); err != nil {
			return err
		}
	}
	return nil
}

func signedIntegerMagnitude(value int64) (bool, uint64) {
	if value < 0 {
		return true, uint64(-(value + 1)) + 1
	}
	return false, uint64(value)
}

// asksSqlModeLate reports whether the conversion of an assignment needs the SQL
// mode only for a number out of range. ON DUPLICATE KEY UPDATE converts one row
// at a time, and there the mode costs more than the conversion.
func asksSqlModeLate(parameters []*vector.Vector) bool {
	if !isStorageIntegerOid(parameters[1].GetType().Oid) {
		return false
	}
	// typeswitch:partial the sources of the two functions with assignmentStrictness
	switch parameters[0].GetType().Oid {
	case types.T_float32, types.T_float64, types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return true
	}
	return false
}

// isOneFittingText reports whether the assignment converts one text that has no
// more bytes than the column has bytes or characters. The SQL mode matters only for
// a text that is too long. A batch asks for the mode only once, so it is not checked.
func isOneFittingText(parameters []*vector.Vector, length int) bool {
	from, target := parameters[0], parameters[1].GetType()
	if length != 1 || !from.GetType().Oid.IsMySQLString() || !target.Oid.IsMySQLString() && !target.Oid.IsRune() {
		return false
	}
	width, isBytes := stringFamilyByteWidth(*target)
	if !isBytes {
		width = int(target.Width)
	}
	return from.IsNull(0) || len(from.GetBytesAt(0)) <= width
}

// assignmentStrictness asks for the SQL mode at most once per batch.
type assignmentStrictness struct {
	mode  castMode
	known bool
}

func (s *assignmentStrictness) isStrict(proc *process.Process) bool {
	if s.mode == castModeAssignment && !s.known {
		s.known = true
		if isStrictSqlMode(proc) {
			s.mode = castModeStrictStringWidth
		}
	}
	return s.mode == castModeStrictStringWidth
}

// Keep ordinary decimal casts unchanged: assignment alone adjusts the exact
// rounded integer to the destination column range.
func decimalToIntegerAssignment[D types.Decimal64 | types.Decimal128 | types.Decimal256](
	proc *process.Process, source vector.FunctionParameterWrapper[D], target types.T,
	result vector.FunctionResultWrapper, length int,
	mode castMode, round func(D, int32) string,
) error {
	switch target {
	case types.T_int8:
		return roundDecimalAssignment(proc, source, vector.MustFunctionResult[int8](result), length, mode, round)
	case types.T_int16:
		return roundDecimalAssignment(proc, source, vector.MustFunctionResult[int16](result), length, mode, round)
	case types.T_int32:
		return roundDecimalAssignment(proc, source, vector.MustFunctionResult[int32](result), length, mode, round)
	case types.T_int64:
		return roundDecimalAssignment(proc, source, vector.MustFunctionResult[int64](result), length, mode, round)
	case types.T_uint8:
		return roundDecimalAssignment(proc, source, vector.MustFunctionResult[uint8](result), length, mode, round)
	case types.T_uint16:
		return roundDecimalAssignment(proc, source, vector.MustFunctionResult[uint16](result), length, mode, round)
	case types.T_uint32:
		return roundDecimalAssignment(proc, source, vector.MustFunctionResult[uint32](result), length, mode, round)
	case types.T_uint64:
		return roundDecimalAssignment(proc, source, vector.MustFunctionResult[uint64](result), length, mode, round)
	default:
		return moerr.NewInternalError(proc.Ctx, "non-integer assignment destination")
	}
}

func roundDecimalAssignment[D types.Decimal64 | types.Decimal128 | types.Decimal256, I constraints.Integer](
	proc *process.Process, source vector.FunctionParameterWrapper[D], result *vector.FunctionResult[I],
	length int, mode castMode, round func(D, int32) string,
) error {
	var zero I
	bits := integerAssignmentBitSize(result.GetType(), int(unsafe.Sizeof(zero)*8))
	signed := ^zero < zero
	rangeType, rangeValueFormat := result.GetType().String(), "value %s"
	if result.GetType().IsMediumInt() {
		rangeType, rangeValueFormat = mediumIntAssignmentTypeName(result.GetType()), "value '%s'"
	} else if signed {
		// Keep the established signed DECIMAL error text.
		rangeType, rangeValueFormat = fmt.Sprintf("%T", zero), "value '%s'"
	}
	strict := assignmentStrictness{mode: mode}
	for i := 0; i < length; i++ {
		value, isNull := source.GetValue(uint64(i))
		if isNull {
			if err := result.Append(zero, true); err != nil {
				return err
			}
			continue
		}
		rounded := round(value, source.GetType().Scale)
		var converted I
		var outOfRange bool
		if signed {
			integer, err := strconv.ParseInt(rounded, 10, bits)
			if err != nil && !errors.Is(err, strconv.ErrRange) {
				return moerr.NewOutOfRangef(proc.Ctx, rangeType, rangeValueFormat, rounded)
			}
			converted, outOfRange = I(integer), err != nil
		} else if len(rounded) > 0 && rounded[0] == '-' {
			converted, outOfRange = 0, rounded != "-0"
		} else {
			integer, err := strconv.ParseUint(rounded, 10, bits)
			if err != nil && !errors.Is(err, strconv.ErrRange) {
				return moerr.NewOutOfRangef(proc.Ctx, rangeType, rangeValueFormat, rounded)
			}
			converted, outOfRange = I(integer), err != nil
		}
		if outOfRange {
			if strict.isStrict(proc) {
				return moerr.NewOutOfRangef(proc.Ctx, rangeType, rangeValueFormat, rounded)
			}
			appendIntegerAssignmentRangeWarning(proc, result.GetType(), uint64(i))
		}
		if err := result.Append(converted, false); err != nil {
			return err
		}
	}
	return nil
}

func floatToIntegerAssignment[F constraints.Float](proc *process.Process, source vector.FunctionParameterWrapper[F], target types.T, result vector.FunctionResultWrapper, length int, mode castMode) error {
	switch target {
	case types.T_int8:
		return roundFloatAssignment(proc, source, vector.MustFunctionResult[int8](result), length, mode)
	case types.T_int16:
		return roundFloatAssignment(proc, source, vector.MustFunctionResult[int16](result), length, mode)
	case types.T_int32:
		return roundFloatAssignment(proc, source, vector.MustFunctionResult[int32](result), length, mode)
	case types.T_int64:
		return roundFloatAssignment(proc, source, vector.MustFunctionResult[int64](result), length, mode)
	case types.T_uint8:
		return roundFloatAssignment(proc, source, vector.MustFunctionResult[uint8](result), length, mode)
	case types.T_uint16:
		return roundFloatAssignment(proc, source, vector.MustFunctionResult[uint16](result), length, mode)
	case types.T_uint32:
		return roundFloatAssignment(proc, source, vector.MustFunctionResult[uint32](result), length, mode)
	case types.T_uint64:
		return roundFloatAssignment(proc, source, vector.MustFunctionResult[uint64](result), length, mode)
	default:
		return moerr.NewInternalError(proc.Ctx, "non-integer assignment destination")
	}
}

func roundFloatAssignment[F constraints.Float, I constraints.Integer](proc *process.Process, source vector.FunctionParameterWrapper[F], result *vector.FunctionResult[I], length int, mode castMode) error {
	var zero I
	bits := integerAssignmentBitSize(result.GetType(), int(unsafe.Sizeof(zero)*8))
	lower, upper := 0.0, math.Ldexp(1, bits)
	signed := ^zero < zero
	if signed {
		upper = math.Ldexp(1, bits-1)
		lower = -upper
	}
	strict := assignmentStrictness{mode: mode}
	for i := 0; i < length; i++ {
		value, isNull := source.GetValue(uint64(i))
		if isNull {
			if err := result.Append(zero, true); err != nil {
				return err
			}
			continue
		}
		rounded := math.RoundToEven(float64(value))
		// Exclusive powers-of-two bounds avoid rounding MaxInt64/MaxUint64 up
		// to the first unrepresentable integer during a float comparison.
		if math.IsNaN(rounded) {
			return moerr.NewOutOfRangef(proc.Ctx, result.GetType().String(), "value %v", value)
		}
		if rounded < lower || rounded >= upper {
			if strict.isStrict(proc) {
				if result.GetType().IsMediumInt() {
					return moerr.NewOutOfRangef(proc.Ctx, mediumIntAssignmentTypeName(result.GetType()), "value '%v'", rounded)
				}
				return moerr.NewOutOfRangef(proc.Ctx, result.GetType().String(), "value %v", value)
			}
			appendIntegerAssignmentRangeWarning(proc, result.GetType(), uint64(i))
			var clipped I
			if rounded < lower {
				if signed {
					clipped = I(int64(lower))
				}
			} else if signed {
				clipped = I(uint64(upper) - 1)
			} else if bits == 64 {
				maximum := uint64(math.MaxUint64)
				clipped = I(maximum)
			} else {
				clipped = I(uint64(upper) - 1)
			}
			if err := result.Append(clipped, false); err != nil {
				return err
			}
			continue
		}
		if err := result.Append(I(rounded), false); err != nil {
			return err
		}
	}
	return nil
}
