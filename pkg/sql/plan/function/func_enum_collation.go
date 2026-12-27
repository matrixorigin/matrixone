// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// These keys are transient: persisted ENUM and index values remain ordinals.
func enumGeneralCIKey(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	input := vector.GenerateFunctionStrParameter(args[0])
	out := vector.MustFunctionResult[types.Varlena](result)
	var scratch []byte
	for row := uint64(0); row < uint64(rows); row++ {
		value, null := input.GetStrValue(row)
		null = null || selected.Contains(row)
		scratch = scratch[:0]
		if !null {
			if len(value) > math.MaxInt/4 {
				return moerr.NewInvalidInputNoCtx("ENUM comparison key is too large")
			}
			text := strings.TrimRight(functionUtil.QuickBytesToStr(value), " ")
			scratch = collation.AppendGeneralCIKey(scratch, text)
		}
		if err := out.AppendBytes(scratch, null); err != nil {
			return err
		}
	}
	return nil
}

func enumGeneralCICompare(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	left := vector.GenerateFunctionStrParameter(args[0])
	right := vector.GenerateFunctionStrParameter(args[1])
	out := vector.MustFunctionResult[int64](result)
	for row := uint64(0); row < uint64(rows); row++ {
		l, ln := left.GetStrValue(row)
		r, rn := right.GetStrValue(row)
		null := ln || rn || selected.Contains(row)
		var cmp int64
		if !null {
			cmp = int64(collation.CompareGeneralCI(functionUtil.QuickBytesToStr(l), functionUtil.QuickBytesToStr(r)))
		}
		if err := out.Append(cmp, null); err != nil {
			return err
		}
	}
	return nil
}

func collationUTF8BinKey(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	input := vector.GenerateFunctionStrParameter(args[0])
	out := vector.MustFunctionResult[types.Varlena](result)
	for row := uint64(0); row < uint64(rows); row++ {
		value, null := input.GetStrValue(row)
		null = null || selected.Contains(row)
		if !null {
			for len(value) != 0 && value[len(value)-1] == ' ' {
				value = value[:len(value)-1]
			}
		}
		if err := out.AppendBytes(value, null); err != nil {
			return err
		}
	}
	return nil
}

func collationUTF8BinCompare(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	left := vector.GenerateFunctionStrParameter(args[0])
	right := vector.GenerateFunctionStrParameter(args[1])
	out := vector.MustFunctionResult[int64](result)
	for row := uint64(0); row < uint64(rows); row++ {
		l, ln := left.GetStrValue(row)
		r, rn := right.GetStrValue(row)
		null := ln || rn || selected.Contains(row)
		var cmp int64
		if !null {
			cmp = int64(collation.CompareUTF8Bin(functionUtil.QuickBytesToStr(l), functionUtil.QuickBytesToStr(r)))
		}
		if err := out.Append(cmp, null); err != nil {
			return err
		}
	}
	return nil
}

// enumParamNumber describes a runtime numeric parameter relative to the
// uint16 ordinal domain. Parsing happens once for a constant parameter.
type enumParamNumber struct {
	outside    int // -1 below zero, +1 above the largest ordinal
	integer    uint64
	fractional bool
}

func parseEnumParamNumber(input string, kind vector.PrepareParamKind) (enumParamNumber, error) {
	if kind == vector.PrepareParamBoolean {
		value, _, err := preparedBooleanToBit(input)
		return enumParamNumber{integer: value}, err
	}
	if kind == vector.PrepareParamFloat || kind == vector.PrepareParamFloat32 || kind == vector.PrepareParamDecimal {
		if kind == vector.PrepareParamDecimal && !validDecimalParameter(input) {
			return enumParamNumber{}, moerr.NewInvalidInputNoCtx("invalid numeric ENUM comparison parameter")
		}
		v, err := parsePreparedFloat(input, kind)
		if (err != nil && !errors.Is(err, strconv.ErrRange)) || math.IsNaN(v) {
			return enumParamNumber{}, moerr.NewInvalidInputNoCtx("invalid numeric ENUM comparison parameter")
		}
		if v < 0 {
			return enumParamNumber{outside: -1}, nil
		}
		if v > float64(types.MaxEnumLen) {
			return enumParamNumber{outside: 1}, nil
		}
		integer := uint64(v)
		return enumParamNumber{integer: integer, fractional: v != float64(integer)}, nil
	}
	if kind != vector.PrepareParamInteger {
		return enumParamNumber{}, moerr.NewInvalidInputNoCtx("unsupported numeric ENUM comparison parameter")
	}
	// Scan the integer rather than allocating a potentially unbounded number
	// from a client-supplied parameter; every valid ordinal fits in uint16.
	negative := false
	if strings.HasPrefix(input, "-") || strings.HasPrefix(input, "+") {
		negative = input[0] == '-'
		input = input[1:]
	}
	var integer uint64
	var digits int
	var nonzero, tooLarge bool
	for i := 0; i < len(input); i++ {
		c := input[i]
		if c < '0' || c > '9' {
			return enumParamNumber{}, moerr.NewInvalidInputNoCtx("invalid numeric ENUM comparison parameter")
		}
		digits++
		nonzero = nonzero || c != '0'
		if !tooLarge {
			integer = integer*10 + uint64(c-'0')
			tooLarge = integer > uint64(types.MaxEnumLen)
		}
	}
	if digits == 0 {
		return enumParamNumber{}, moerr.NewInvalidInputNoCtx("invalid numeric ENUM comparison parameter")
	}
	if negative && nonzero {
		return enumParamNumber{outside: -1}, nil
	}
	if tooLarge {
		return enumParamNumber{outside: 1}, nil
	}
	return enumParamNumber{integer: integer}, nil
}

// DECIMAL parameters are text on the wire. Validate decimal syntax before
// ParseFloat so Go-specific numeric forms cannot change SQL semantics.
func validDecimalParameter(s string) bool {
	i := 0
	if i < len(s) && (s[i] == '-' || s[i] == '+') {
		i++
	}
	digits, dot := 0, false
	for i < len(s) {
		c := s[i]
		if c >= '0' && c <= '9' {
			digits++
			i++
			continue
		}
		if c == '.' && !dot {
			dot = true
			i++
			continue
		}
		break
	}
	if digits == 0 {
		return false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '-' || s[i] == '+') {
			i++
		}
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(s)
}

func (n enumParamNumber) compare(ordinal types.Enum) int64 {
	if n.outside != 0 {
		return -int64(n.outside)
	}
	if uint64(ordinal) < n.integer {
		return -1
	}
	if uint64(ordinal) > n.integer {
		return 1
	}
	if n.fractional {
		return -1
	}
	return 0
}

// A numeric user variable may be assigned text after PREPARE. Its numeric
// comparison uses the string's DOUBLE prefix, including zero for non-numbers.
func parseEnumNumericString(input string) (enumParamNumber, bool, error) {
	prefix, _, ok := scanDecimalFloatPrefix(input)
	if !ok {
		return enumParamNumber{}, true, nil
	}
	truncated := skipASCIISpace(input, skipASCIISpace(input, 0)+len(prefix)) != len(input)
	number, err := parseEnumParamNumber(prefix, vector.PrepareParamFloat)
	return number, truncated, err
}

// enumParamCompare keeps the source category of a prepared parameter until
// execution: numeric parameters compare with the ordinal, text parameters
// compare with the displayed label under its resolved collation. The final
// boolean operator compares this three-way result with zero.
func enumParamCompare(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	if rows == 0 {
		return nil
	}
	ordinals := vector.GenerateFunctionFixedTypeParameter[types.Enum](args[0])
	parameters := vector.GenerateFunctionStrParameter(args[1])
	identities := vector.GenerateFunctionFixedTypeParameter[int64](args[4])
	nullSafe := vector.GenerateFunctionFixedTypeParameter[bool](args[5])
	boundKinds := vector.GenerateFunctionFixedTypeParameter[int64](args[6])
	warningIDs := vector.GenerateFunctionFixedTypeParameter[int64](args[7])
	out := vector.MustFunctionResult[int64](result)
	kind := args[1].GetPrepareParamKind()
	boundKind, boundNull := boundKinds.GetValue(0)
	if boundKind < -1 || boundKind > int64(vector.PrepareParamBinaryString) {
		return moerr.NewInvalidInputNoCtx("invalid bound user variable type")
	}
	coerceNumericText := !boundNull && boundKind >= 0 && !vector.PrepareParamKind(boundKind).IsString() && kind.IsString()
	warningID, _ := warningIDs.GetValue(0)
	var domain enumDomainParameter
	if kind.IsString() && !coerceNumericText {
		if err := domain.initVectors(args[2], args[3], rows); err != nil {
			return err
		}
	}
	var cached enumParamNumber
	hasCached := false
	for row := uint64(0); row < uint64(rows); row++ {
		ordinal, ordinalNull := ordinals.GetValue(row)
		param, paramNull := parameters.GetStrValue(row)
		identity, identityNull := identities.GetValue(row)
		safe, safeNull := nullSafe.GetValue(row)
		null := selected.Contains(row) || identityNull || safeNull || boundNull
		var cmp int64
		if ordinalNull || paramNull {
			if !safe {
				null = true
			} else if ordinalNull != paramNull {
				cmp = 1
			}
		} else if !null && (!kind.IsString() || coerceNumericText) {
			if !hasCached || !args[1].IsConst() {
				var err error
				input := functionUtil.QuickBytesToStr(param)
				if coerceNumericText {
					var truncated bool
					cached, truncated, err = parseEnumNumericString(input)
					if truncated && err == nil && warningID > 0 && warningID <= math.MaxUint32 && proc != nil {
						if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil {
							warnings.AddExpressionWarning(uint32(warningID), moerr.ER_TRUNCATED_WRONG_VALUE, func() string {
								return fmt.Sprintf("Truncated incorrect DOUBLE value: '%.128s'", input)
							})
						}
					}
				} else {
					cached, err = parseEnumParamNumber(input, kind)
				}
				if err != nil {
					return err
				}
				hasCached = args[1].IsConst()
			}
			cmp = cached.compare(ordinal)
		} else if !null {
			members, domainNull, err := domain.get(row)
			if err != nil {
				return err
			}
			if domainNull {
				if err := out.Append(0, true); err != nil {
					return err
				}
				continue
			}
			left := ""
			if ordinal != 0 {
				left, err = members.Value(ordinal)
				if err != nil {
					return err
				}
			}
			right := functionUtil.QuickBytesToStr(param)
			// SQL EXECUTE binds a string marker to its resolved collation.
			// Its input may retain binary bytes without a binary comparison
			// domain. A binary user variable carries that domain in its kind.
			binary := kind == vector.PrepareParamBinaryString
			switch {
			case identity == int64(types.EnumCollationGeneralCI) && !binary:
				cmp = int64(collation.CompareGeneralCI(left, right))
			case identity == int64(types.EnumCollationUTF8Bin) && !binary:
				cmp = int64(collation.CompareUTF8Bin(left, right))
			case identity == int64(unicodeCI.ID()) && !binary:
				cmp = int64(compareUnicodeCI(left, right))
			default:
				cmp = int64(strings.Compare(left, right))
			}
		}
		if err := out.Append(cmp, null); err != nil {
			return err
		}
	}
	return nil
}
