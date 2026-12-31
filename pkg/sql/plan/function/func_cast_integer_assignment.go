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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

// StrictSqlModeForAssignment gives VALUES planning the same default and
// session resolution as the runtime assignment cast.
func StrictSqlModeForAssignment(proc *process.Process) bool {
	return isStrictSqlMode(proc)
}

// Represent the rounded source as a sign and an exact unsigned magnitude.
// The overflow bit distinguishes UINT64_MAX from larger values.
type integerAssignmentValue struct {
	negative     bool
	magnitude    uint64
	overflow     bool
	invalidFloat bool
}

type integerAssignmentReader func(uint64) (integerAssignmentValue, bool, error)

func integerAssignmentFromNumber[S constraints.Integer](value S) integerAssignmentValue {
	if value < 0 {
		return integerAssignmentValue{negative: true, magnitude: uint64(-(value + 1)) + 1}
	}
	return integerAssignmentValue{magnitude: uint64(value)}
}

func integerAssignmentFromFloat[F constraints.Float](value F) integerAssignmentValue {
	rounded := math.Round(float64(value))
	magnitude := math.Abs(rounded)
	if math.IsNaN(magnitude) {
		return integerAssignmentValue{invalidFloat: true}
	}
	if magnitude >= math.Exp2(64) {
		return integerAssignmentValue{negative: rounded < 0, overflow: true}
	}
	return integerAssignmentValue{negative: rounded < 0, magnitude: uint64(magnitude)}
}

func integerAssignmentFixedReader[S types.FixedSizeTExceptStrType](source *vector.Vector, convert func(S) integerAssignmentValue) integerAssignmentReader {
	values := vector.GenerateFunctionFixedTypeParameter[S](source)
	return func(row uint64) (integerAssignmentValue, bool, error) {
		value, null := values.GetValue(row)
		if null {
			return integerAssignmentValue{}, true, nil
		}
		return convert(value), false, nil
	}
}

// Ordinary strings use the integer grammar. Only prepared numeric values
// may carry fractional or exponent notation in their transport text.
func parseIntegerAssignmentText(text string, kind vector.PrepareParamKind) (integerAssignmentValue, error) {
	text = strings.TrimSpace(text)
	switch kind {
	case vector.PrepareParamFloat, vector.PrepareParamFloat32:
		value, err := parsePreparedFloat(text, kind)
		if err != nil {
			return integerAssignmentValue{}, err
		}
		return integerAssignmentFromFloat(value), nil
	case vector.PrepareParamDecimal:
		return parseIntegerAssignmentDecimal(text)
	case vector.PrepareParamBoolean:
		if boolean, err := strconv.ParseBool(text); err == nil {
			if boolean {
				return integerAssignmentValue{magnitude: 1}, nil
			}
			return integerAssignmentValue{}, nil
		}
	}
	token, err := parseCastNumericToken(text)
	if err != nil {
		return integerAssignmentValue{}, err
	}
	// ParseUint can report range before examining the suffix. Validate the
	// complete token independently before classifying numeric overflow.
	for _, c := range token.digits {
		var digit int
		switch {
		case c >= '0' && c <= '9':
			digit = int(c - '0')
		case c >= 'a' && c <= 'f':
			digit = int(c-'a') + 10
		case c >= 'A' && c <= 'F':
			digit = int(c-'A') + 10
		default:
			return integerAssignmentValue{}, strconv.ErrSyntax
		}
		if digit >= token.base {
			return integerAssignmentValue{}, strconv.ErrSyntax
		}
	}
	magnitude, err := strconv.ParseUint(token.digits, token.base, 64)
	overflow := errors.Is(err, strconv.ErrRange)
	return integerAssignmentValue{negative: token.negative && (magnitude != 0 || overflow), magnitude: magnitude, overflow: overflow}, ignoreIntegerAssignmentRange(err)
}

// Round exact prepared decimal text without allocating an unbounded power of
// ten or converting through FLOAT64.
func parseIntegerAssignmentDecimal(text string) (integerAssignmentValue, error) {
	prefix, _, ok := scanDecimalFloatPrefix(text)
	if !ok || len(prefix) != len(text) {
		return integerAssignmentValue{}, strconv.ErrSyntax
	}
	digits, power, negative := decimalPrefixParts(text, int64(len(text))+64)
	if digits == "" {
		return integerAssignmentValue{}, nil
	}
	places := int64(len(digits)) + power
	if places > 20 {
		return integerAssignmentValue{negative: negative, overflow: true}, nil
	}
	if places < 0 {
		return integerAssignmentValue{}, nil
	}
	var whole string
	roundUp := false
	if places < int64(len(digits)) {
		whole = digits[:places]
		roundUp = digits[places] >= '5'
	} else {
		whole = digits + strings.Repeat("0", int(places)-len(digits))
	}
	if whole == "" {
		whole = "0"
	}
	magnitude, err := strconv.ParseUint(whole, 10, 64)
	overflow := errors.Is(err, strconv.ErrRange)
	if roundUp {
		if magnitude == math.MaxUint64 {
			overflow = true
		} else {
			magnitude++
		}
	}
	return integerAssignmentValue{negative: negative && (overflow || magnitude != 0), magnitude: magnitude, overflow: overflow}, ignoreIntegerAssignmentRange(err)
}

func ignoreIntegerAssignmentRange(err error) error {
	if errors.Is(err, strconv.ErrRange) {
		return nil
	}
	return err
}

func integerAssignmentStringReader(proc *process.Process, source *vector.Vector, target types.T) integerAssignmentReader {
	values := vector.GenerateFunctionStrParameter(source)
	binary := source.GetIsBin()
	return func(row uint64) (integerAssignmentValue, bool, error) {
		raw, null := values.GetStrValue(row)
		if null {
			return integerAssignmentValue{}, true, nil
		}
		if binary && len(raw) != 0 {
			var magnitude uint64
			for _, b := range raw {
				if magnitude > math.MaxUint64>>8 {
					return integerAssignmentValue{overflow: true}, false, nil
				}
				magnitude = magnitude<<8 | uint64(b)
			}
			return integerAssignmentValue{magnitude: magnitude}, false, nil
		}
		text := string(raw)
		value, err := parseIntegerAssignmentText(text, source.GetPrepareParamKind())
		if err != nil {
			// Preserve the existing lexical-conversion error for malformed
			// numeric text. Range errors alone participate in adjustment.
			name := "cast to int"
			if target.IsUnsignedInt() {
				name = fmt.Sprintf("cast to uint%d", target.ToType().Size*8)
			}
			return value, false, moerr.NewInvalidArg(integerAssignmentContext(proc), name, strings.TrimSpace(text))
		}
		return value, false, nil
	}
}

func integerAssignmentDecimalReader[D types.Decimal64 | types.Decimal128 | types.Decimal256](source *vector.Vector, round func(D, int32) string) integerAssignmentReader {
	values := vector.GenerateFunctionFixedTypeParameter[D](source)
	scale := source.GetType().Scale
	return func(row uint64) (integerAssignmentValue, bool, error) {
		value, null := values.GetValue(row)
		if null {
			return integerAssignmentValue{}, true, nil
		}
		rounded := round(value, scale)
		magnitude, err := strconv.ParseUint(strings.TrimPrefix(rounded, "-"), 10, 64)
		return integerAssignmentValue{negative: strings.HasPrefix(rounded, "-") && rounded != "-0", magnitude: magnitude, overflow: errors.Is(err, strconv.ErrRange)}, false, ignoreIntegerAssignmentRange(err)
	}
}

func castIntegerAssignment(proc *process.Process, source *vector.Vector, target types.T, result vector.FunctionResultWrapper, length int, selection *FunctionSelectList, column string) (bool, error) {
	var read integerAssignmentReader
	switch source.GetType().Oid {
	case types.T_int8:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[int8])
	case types.T_int16:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[int16])
	case types.T_int32:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[int32])
	case types.T_int64:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[int64])
	case types.T_uint8:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[uint8])
	case types.T_uint16:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[uint16])
	case types.T_uint32:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[uint32])
	case types.T_uint64, types.T_bit:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[uint64])
	case types.T_year:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[types.MoYear])
	case types.T_enum:
		read = integerAssignmentFixedReader(source, integerAssignmentFromNumber[types.Enum])
	case types.T_float32:
		read = integerAssignmentFixedReader(source, integerAssignmentFromFloat[float32])
	case types.T_float64:
		read = integerAssignmentFixedReader(source, integerAssignmentFromFloat[float64])
	case types.T_decimal64:
		read = integerAssignmentDecimalReader(source, decimal64RoundedIntegerString)
	case types.T_decimal128:
		read = integerAssignmentDecimalReader(source, decimal128RoundedIntegerString)
	case types.T_decimal256:
		read = integerAssignmentDecimalReader(source, decimal256RoundedIntegerString)
	case types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob:
		read = integerAssignmentStringReader(proc, source, target)
	default:
		return false, nil
	}
	switch target {
	case types.T_int8:
		return true, appendIntegerAssignment(proc, read, vector.MustFunctionResult[int8](result), length, selection, column)
	case types.T_int16:
		return true, appendIntegerAssignment(proc, read, vector.MustFunctionResult[int16](result), length, selection, column)
	case types.T_int32:
		return true, appendIntegerAssignment(proc, read, vector.MustFunctionResult[int32](result), length, selection, column)
	case types.T_int64:
		return true, appendIntegerAssignment(proc, read, vector.MustFunctionResult[int64](result), length, selection, column)
	case types.T_uint8:
		return true, appendIntegerAssignment(proc, read, vector.MustFunctionResult[uint8](result), length, selection, column)
	case types.T_uint16:
		return true, appendIntegerAssignment(proc, read, vector.MustFunctionResult[uint16](result), length, selection, column)
	case types.T_uint32:
		return true, appendIntegerAssignment(proc, read, vector.MustFunctionResult[uint32](result), length, selection, column)
	case types.T_uint64:
		return true, appendIntegerAssignment(proc, read, vector.MustFunctionResult[uint64](result), length, selection, column)
	}
	return false, nil
}

func appendIntegerAssignment[D constraints.Integer](proc *process.Process, read integerAssignmentReader, result *vector.FunctionResult[D], length int, selection *FunctionSelectList, column string) error {
	var zero D
	bits := int(util.UnsafeSizeOf[D]() * 8)
	signed := ^zero < zero
	maximum := uint64(math.MaxUint64) >> (64 - bits)
	var minimumMagnitude uint64
	if signed {
		minimumMagnitude = uint64(1) << (bits - 1)
		maximum = minimumMagnitude - 1
	}
	warnings := proc.GetWarningDiagnosticBatch()
	for row := uint64(0); row < uint64(length); row++ {
		if functionRowSkipped(selection, row) {
			if err := result.Append(zero, true); err != nil {
				return err
			}
			continue
		}
		value, null, err := read(row)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrInvalidArg) {
				return err
			}
			return moerr.NewInvalidArg(integerAssignmentContext(proc), "integer assignment", err.Error())
		}
		if null {
			if err := result.Append(zero, true); err != nil {
				return err
			}
			continue
		}
		limit := maximum
		if value.negative {
			limit = minimumMagnitude
		}
		clipped := value.invalidFloat || value.overflow || value.magnitude > limit
		if clipped {
			if warnings != nil {
				ordinal := proc.WarningRowNumber(row)
				warnings.AddIntegerAssignmentWarning(ordinal, proc.WarningColumnGroup, proc.WarningColumnOrdinal, func() string {
					if column != "" {
						return fmt.Sprintf("Out of range value for column '%s': %s assignment at row %d", column, result.GetType().Oid.String(), ordinal)
					}
					return fmt.Sprintf("Out of range value for %s assignment at row %d", result.GetType().Oid.String(), ordinal)
				})
			}
			value.magnitude = limit
			if value.invalidFloat {
				value.magnitude = 0
			}
		}
		converted := D(value.magnitude)
		if value.negative {
			converted = -converted
		}
		if err := result.Append(converted, false); err != nil {
			return err
		}
	}
	return nil
}

func integerAssignmentContext(proc *process.Process) context.Context {
	if proc == nil {
		return context.Background()
	}
	return proc.Ctx
}

// Decode numeric parameter transport before using the legacy strict string
// conversion. Genuine strings must retain their original lexical grammar.
func strictIntegerAssignmentText(text string, kind vector.PrepareParamKind) (string, error) {
	switch kind {
	case vector.PrepareParamFloat, vector.PrepareParamFloat32:
		value, err := parsePreparedFloat(text, kind)
		if err != nil {
			return text, err
		}
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return text, strconv.ErrRange
		}
		return strconv.FormatFloat(math.Round(value), 'f', 0, 64), nil
	case vector.PrepareParamDecimal:
		value, err := parseIntegerAssignmentDecimal(text)
		if err != nil {
			return text, err
		}
		if value.overflow {
			return text, strconv.ErrRange
		}
		rounded := strconv.FormatUint(value.magnitude, 10)
		if value.negative {
			rounded = "-" + rounded
		}
		return rounded, nil
	case vector.PrepareParamBoolean:
		if boolean, err := strconv.ParseBool(text); err == nil {
			if boolean {
				return "1", nil
			}
			return "0", nil
		}
		return text, nil
	default:
		return text, nil
	}
}
