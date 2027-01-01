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
	"cmp"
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

// A SET bitmap is an unsigned integer, so its integer and DECIMAL comparisons
// must stay exact across all 64 bits. ENUM vs DECIMAL uses DOUBLE, as does a
// floating-point parameter with either type.
type memberParamNumber struct {
	integer    uint64
	fractional bool
	outside    int // -1 below zero, +1 above MaxUint64
	double     float64
	asDouble   bool
}

func parseMemberParamNumber(input string, kind vector.PrepareParamKind, isSet bool) (memberParamNumber, error) {
	switch kind {
	case vector.PrepareParamBoolean:
		value, _, err := preparedBooleanToBit(input)
		return memberParamNumber{integer: value}, err
	case vector.PrepareParamInteger:
		negative := strings.HasPrefix(input, "-")
		if negative || strings.HasPrefix(input, "+") {
			input = input[1:]
		}
		if input == "" {
			break
		}
		// ParseUint can report range before examining a malformed suffix.
		for i := 0; i < len(input); i++ {
			if !isASCIIDigit(input[i]) {
				return memberParamNumber{}, moerr.NewInvalidInputNoCtx("invalid integer comparison parameter")
			}
		}
		return exactMemberNumber(strings.TrimLeft(input, "0"), 0, negative), nil
	case vector.PrepareParamDecimal:
		if !validDecimalParameter(input) {
			break
		}
		if isSet {
			return exactMemberNumber(decimalPrefixParts(input, int64(len(input))+64)), nil
		}
		fallthrough
	case vector.PrepareParamFloat, vector.PrepareParamFloat32:
		v, err := parsePreparedFloat(input, kind)
		if (err == nil || errors.Is(err, strconv.ErrRange)) && !math.IsNaN(v) {
			return memberParamNumber{double: v, asDouble: true}, nil
		}
	}
	return memberParamNumber{}, moerr.NewInvalidInputNoCtx("invalid numeric ENUM/SET comparison parameter")
}

func validDecimalParameter(s string) bool {
	prefix, _, ok := scanDecimalFloatPrefix(s)
	return ok && len(prefix) == len(s)
}

// digits has no leading zeroes. Only the whole part (at most 20 digits) and
// whether a nonzero remainder exists are needed to order an unsigned value.
func exactMemberNumber(digits string, power int64, negative bool) memberParamNumber {
	if digits == "" {
		return memberParamNumber{}
	}
	if negative {
		return memberParamNumber{outside: -1}
	}
	places := int64(len(digits)) + power
	if places > 20 {
		return memberParamNumber{outside: 1}
	}
	if places <= 0 {
		return memberParamNumber{fractional: true}
	}
	fractional := false
	if power < 0 {
		fractional = strings.TrimRight(digits[places:], "0") != ""
		digits = digits[:places]
	} else if power > 0 {
		digits += strings.Repeat("0", int(power))
	}
	whole, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return memberParamNumber{outside: 1}
	}
	return memberParamNumber{integer: whole, fractional: fractional}
}

func (n memberParamNumber) compare(value uint64) int64 {
	if n.asDouble {
		return int64(cmp.Compare(float64(value), n.double))
	}
	if n.outside != 0 {
		return -int64(n.outside)
	}
	if value == n.integer && n.fractional {
		return -1
	}
	return int64(cmp.Compare(value, n.integer))
}

// A numeric user variable may be assigned text after PREPARE. Its numeric
// comparison uses the string's DOUBLE prefix, including zero for non-numbers.
func parseMemberNumericString(input string) (memberParamNumber, bool, error) {
	prefix, _, ok := scanDecimalFloatPrefix(input)
	if !ok {
		return memberParamNumber{}, true, nil
	}
	truncated := skipASCIISpace(input, skipASCIISpace(input, 0)+len(prefix)) != len(input)
	number, err := parseMemberParamNumber(prefix, vector.PrepareParamFloat, false)
	return number, truncated, err
}

// The definition and its storage collation are plan constants, independent
// of the comparison collation. Decode them once per text batch.
func comparisonSetDomain(args []*vector.Vector) (*types.SetDomain, error) {
	if !args[2].IsConst() || !args[3].IsConst() {
		return nil, moerr.NewInvalidInputNoCtx("SET comparison requires a constant domain")
	}
	definition, null := vector.GenerateFunctionStrParameter(args[2]).GetStrValue(0)
	identity, null, err := newSetCollationArg(args, 3).get(0, null)
	if err != nil || null {
		return nil, err
	}
	return types.GetSetDomain(functionUtil.QuickBytesToStr(definition), identity)
}

// A member comparison selects its domain once the parameter kind is known.
// Numeric inputs need neither a domain lookup nor label formatting. The SQL
// operator compares the three-way result with zero.
func memberParamCompare[T types.Enum | uint64](args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, rows int, selected *FunctionSelectList) error {
	if rows == 0 {
		return nil
	}
	values := vector.GenerateFunctionFixedTypeParameter[T](args[0])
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
	isSet := args[0].GetType().Oid == types.T_uint64
	text := kind.IsString() && !coerceNumericText
	var domain enumDomainParameter
	var set *types.SetDomain
	if text {
		if isSet {
			var err error
			set, err = comparisonSetDomain(args)
			if err != nil {
				return err
			}
		} else if err := domain.initVectors(args[2], args[3], rows); err != nil {
			return err
		}
	}
	var cached memberParamNumber
	hasCached := false
	for row := uint64(0); row < uint64(rows); row++ {
		value, valueNull := values.GetValue(row)
		param, paramNull := parameters.GetStrValue(row)
		identity, identityNull := identities.GetValue(row)
		safe, safeNull := nullSafe.GetValue(row)
		null := selected.Contains(row) || identityNull || safeNull || boundNull
		var cmp int64
		if valueNull || paramNull {
			if !safe {
				null = true
			} else if valueNull != paramNull {
				cmp = 1
			}
		} else if !null && !text {
			if !hasCached || !args[1].IsConst() {
				var err error
				input := functionUtil.QuickBytesToStr(param)
				if coerceNumericText {
					var truncated bool
					cached, truncated, err = parseMemberNumericString(input)
					if truncated && err == nil && warningID > 0 && warningID <= math.MaxUint32 && proc != nil {
						if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil {
							warnings.AddExpressionWarning(uint32(warningID), moerr.ER_TRUNCATED_WRONG_VALUE, func() string {
								return fmt.Sprintf("Truncated incorrect DOUBLE value: '%.128s'", input)
							})
						}
					}
				} else {
					cached, err = parseMemberParamNumber(input, kind, isSet)
				}
				if err != nil {
					return err
				}
				hasCached = args[1].IsConst()
			}
			cmp = cached.compare(uint64(value))
		} else if !null {
			var left string
			var err error
			if isSet {
				null = set == nil
				if !null {
					left, err = set.FormatValue(uint64(value))
				}
			} else {
				var members types.EnumMembers
				members, null, err = domain.get(row)
				if err == nil && !null && value != 0 {
					left, err = members.Value(types.Enum(value))
				}
			}
			if err != nil {
				return err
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
