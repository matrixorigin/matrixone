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
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/ctl"
	fj "github.com/matrixorigin/matrixone/pkg/sql/plan/function/fault"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func jsonQuoteTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) == 1 && inputs[0].Oid == types.T_any {
		// T_any does not carry enough identity to distinguish a prepared marker
		// from a SQL NULL. The binder resolves those expressions with explicit
		// metadata-only lookup types before they reach the function registry.
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	return stringDomainFixedTypeMatch(overloads, inputs)
}

func jsonQuoteReturnType(parameters []types.Type) types.Type {
	if len(parameters) != 1 {
		result := types.T_text.ToType()
		result.Width = types.MaxLongTextLen
		result.Charset = types.CharsetUTF8MB4Bin
		return result
	}

	bound := declaredTextCharacterBound(parameters[0])
	bound = addStringResultBounds(multiplyStringResultBound(bound, 6), stringResultBound{bytes: 2})
	if bound.unknown {
		result := types.T_text.ToType()
		result.Width = types.MaxLongTextLen
		result.Charset = types.CharsetUTF8MB4Bin
		return result
	}
	if bound.bytes <= uint64(types.MaxVarcharLen) {
		return types.NewWithCharset(types.T_varchar, int32(bound.bytes), 0, types.CharsetUTF8MB4Bin)
	}

	if bound.bytes > math.MaxUint64/utf8.UTFMax {
		bound.bytes = uint64(types.MaxLongTextLen)
	} else {
		bound.bytes *= utf8.UTFMax
	}
	protocolBytes := bound.bytes
	if protocolBytes > uint64(types.MaxLongTextLen) {
		protocolBytes = uint64(types.MaxLongTextLen)
	}
	return types.NewWithCharset(types.T_text, int32(protocolBytes), 0, types.CharsetUTF8MB4Bin)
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

// uuidSwapFlagTypeSupported reports a swap flag the flag getter reads directly; a bf16,
// float16, float8 or float4 flag is cast to float64 first.
func uuidSwapFlagTypeSupported(typ types.Type) bool {
	return typ.Oid == types.T_bool ||
		typ.IsIntOrUint() ||
		(typ.IsFloat() && !typ.Oid.IsLowPrecisionFloat()) ||
		typ.IsDecimal() ||
		typ.Oid.IsMySQLString()
}

func serializedTupleReturnType(_ []types.Type) types.Type {
	typ := types.T_varchar.ToType()
	typ.Charset = types.CharsetBinary
	return typ
}

func physicalCollationKeyReturnType(_ []types.Type) types.Type {
	typ := types.T_varbinary.ToType()
	typ.Charset = types.CharsetBinary
	return typ
}

// Decimal epochs must reach the exact decimal overload. The generic numeric
// cast costs tie decimal-to-float with decimal widening and pick the first
// overload, losing both decimal digits and declared fractional precision.
func fromUnixTimeTypeCheck(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) > 0 && inputs[0].Oid.IsDecimal() {
		for i, candidate := range overloads {
			if len(candidate.args) == len(inputs) && candidate.args[0] == types.T_decimal256 {
				matched := fixedTypeMatch(overloads[i:i+1], inputs)
				matched.idx = i
				return matched
			}
		}
	}
	return fixedTypeMatch(overloads, inputs)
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

func concatReturnType(parameters []types.Type) types.Type {
	return mergedDerivedStringReturnType(parameters, 0)
}

func concatWsReturnType(parameters []types.Type) types.Type {
	binary := hasBinaryStringDomain(parameters)
	bound := concatTextResultBound(parameters, 1)
	if binary {
		bound = concatResultBound(parameters, 1)
	}
	if len(parameters) > 2 {
		separator := declaredTextCharacterBound(parameters[0])
		if binary {
			separator = formattedStringByteBound(parameters[0])
		}
		bound = addStringResultBounds(bound, multiplyStringResultBound(separator, uint64(len(parameters)-2)))
	}
	if binary {
		return binaryStringResultType(bound)
	}
	return textStringResultType(bound, types.MergeStringCharset(parameters, types.CharsetUTF8))
}

func stringResultTypeForDomains(parameters []types.Type, sourceIndices []int, bound stringResultBound) types.Type {
	if len(sourceIndices) == 0 || sourceIndices[0] < 0 || sourceIndices[0] >= len(parameters) {
		return types.T_varchar.ToType()
	}
	for _, sourceIndex := range sourceIndices {
		if sourceIndex >= 0 && sourceIndex < len(parameters) &&
			types.StaticStringDomain(parameters[sourceIndex]) == types.StringDomainBinary {
			return binaryStringResultType(bound)
		}
	}
	return textStringResultType(bound, parameters[sourceIndices[0]].Charset)
}

func stringResultTypeForDomain(parameters []types.Type, sourceIndex int, bound stringResultBound) types.Type {
	return stringResultTypeForDomains(parameters, []int{sourceIndex}, bound)
}

func expandingStringReturnType(parameters []types.Type, sourceIndex int) types.Type {
	return stringResultTypeForDomain(parameters, sourceIndex, unknownStringResultBound())
}

func caseConversionReturnType(parameters []types.Type) types.Type {
	if len(parameters) == 0 {
		return types.T_varchar.ToType()
	}
	source := parameters[0]
	withRevision := func(result types.Type) types.Type {
		return types.MergeStringCollationMetadata(result, []types.Type{source})
	}
	if types.StaticStringDomain(source) == types.StringDomainBinary {
		return withRevision(binaryStringResultType(declaredStringByteBound(source)))
	}
	switch source.Oid {
	case types.T_char, types.T_varchar:
		return withRevision(textStringResultType(declaredTextCharacterBound(source), source.Charset))
	case types.T_text:
		if source.Width == types.MaxTinyTextLen {
			// Case conversion preserves rune count. Express bounded TINYTEXT as
			// VARCHAR characters instead of inventing a non-persistable TEXT width.
			return withRevision(types.NewWithCharset(types.T_varchar, source.Width, 0, source.Charset))
		}
		// Wider TEXT families cannot express the potentially expanded byte bound
		// with a standard persistent subtype marker. Unknown is safer than a cap.
		result := types.T_text.ToType()
		result.Charset = source.Charset
		return withRevision(result)
	default:
		return types.T_varchar.ToType()
	}
}

func jsonUnquoteReturnType(parameters []types.Type) types.Type {
	if len(parameters) != 1 {
		return types.T_varchar.ToType()
	}
	source := parameters[0]
	switch source.Oid {
	case types.T_char, types.T_varchar:
		// JSON_UNQUOTE always produces utf8mb4_bin text.  The source width is
		// still the correct persistent bound for the passthrough path, but the
		// input collation must not leak into the result metadata.
		return types.NewWithCharset(types.T_varchar, source.Width, 0, types.CharsetUTF8MB4Bin)
	case types.T_text:
		return types.NewWithCharset(types.T_text, source.Width, 0, types.CharsetUTF8MB4Bin)
	default:
		return types.NewWithCharset(types.T_varchar, types.T_varchar.ToType().Width, 0, types.CharsetUTF8MB4Bin)
	}
}

// jsonUnquoteTypeMatch keeps the original string domain visible to the
// executor.  In particular, a binary value must reach JsonUnquote unchanged
// so a NULL binary row can propagate NULL while a non-NULL binary row gets the
// charset error at execution time.  Non-string scalar values are rejected
// before the generic string cast path can turn DATE/TIME/etc. into text.
func jsonUnquoteTypeMatch(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 1 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	input := inputs[0]
	if input.Oid != types.T_any && input.Oid != types.T_json && !input.Oid.IsMySQLString() {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	return stringDomainFixedTypeMatchIf(overloads, inputs, func(oid types.T) bool {
		return oid.IsMySQLString()
	})
}

func replacementStringReturnType(parameters []types.Type) types.Type {
	if len(parameters) < 3 {
		return types.T_varchar.ToType()
	}
	boundFor := declaredTextCharacterBound
	if types.StaticStringDomain(parameters[0]) == types.StringDomainBinary {
		boundFor = declaredStringByteBound
	}
	source := boundFor(parameters[0])
	replacement := boundFor(parameters[2])
	if replacement.unknown || source.unknown {
		return stringResultTypeForDomain(parameters, 0, unknownStringResultBound())
	}
	factor := max(uint64(1), replacement.bytes)
	return stringResultTypeForDomain(parameters, 0, multiplyStringResultBound(source, factor))
}

func insertStringReturnType(parameters []types.Type) types.Type {
	if len(parameters) < 4 {
		return types.T_varchar.ToType()
	}
	boundFor := declaredTextCharacterBound
	if types.StaticStringDomain(parameters[0]) == types.StringDomainBinary {
		boundFor = declaredStringByteBound
	}
	return stringResultTypeForDomain(parameters, 0,
		addStringResultBounds(boundFor(parameters[0]), boundFor(parameters[3])))
}

// commonConditionalStringType keeps the common physical text type selected by
// CASE/IF/COALESCE while deriving width and collation from every value branch.
// Their checkers may rebuild CHAR/VARCHAR/TEXT with ToType while aligning
// branches, so this helper is used both for cast targets and return callbacks.
func commonConditionalStringType(result types.Type, source []types.Type) types.Type {
	switch result.Oid {
	case types.T_char, types.T_varchar, types.T_text:
		result = types.MergeStringCollationMetadata(result, source)
	default:
		return result
	}

	allText := true
	hasText := false
	hasUnboundedText := false
	maxWidth := int32(-1)
	for _, typ := range source {
		switch typ.Oid {
		case types.T_any:
			// An untyped NULL has no width or collation of its own.
		case types.T_char, types.T_varchar:
			hasText = true
			if typ.Width > maxWidth {
				maxWidth = typ.Width
			}
		case types.T_uuid:
			if width := formattedScalarStringType(typ).Width; width > maxWidth {
				maxWidth = width
			}
		case types.T_text:
			hasText = true
			// Width zero is ordinary unbounded TEXT. The non-zero values are
			// persisted TINYTEXT/MEDIUMTEXT/LONGTEXT markers and must remain
			// bounded when all conditional branches carry the same family.
			switch typ.Width {
			case types.MaxTinyTextLen, types.MaxMediumTextLen, types.MaxLongTextLen:
				// A persisted TEXT-family subtype marker is a proven bound.
			default:
				// Width zero is plain TEXT; any other value is an unknown legacy
				// representation. Both must fail closed to unbounded TEXT.
				hasUnboundedText = true
			}
			if typ.Width > maxWidth {
				maxWidth = typ.Width
			}
		default:
			allText = false
		}
	}
	if hasText && allText {
		if result.Oid == types.T_text && hasUnboundedText {
			result.Width = 0
		} else if maxWidth >= 0 {
			result.Width = maxWidth
		}
	}
	return result
}

func caseReturnType(parameters []types.Type) types.Type {
	if len(parameters) < 2 {
		return types.T_varchar.ToType()
	}
	values := make([]types.Type, 0, (len(parameters)+1)/2)
	for i := 1; i < len(parameters); i += 2 {
		values = append(values, parameters[i])
	}
	if len(parameters)%2 == 1 {
		values = append(values, parameters[len(parameters)-1])
	}
	if result := commonTemporalType(parameters[1], values); isTemporalFSPType(result.Oid) {
		return result
	}
	return commonConditionalStringType(parameters[1], values)
}

func iffReturnType(parameters []types.Type) types.Type {
	if len(parameters) < 3 {
		return types.T_varchar.ToType()
	}
	if result := commonTemporalType(parameters[1], parameters[1:3]); isTemporalFSPType(result.Oid) {
		return result
	}
	return commonConditionalStringType(parameters[1], parameters[1:3])
}

func coalesceStringReturnType(resultOID types.T, parameters []types.Type) types.Type {
	if result := commonTemporalType(resultOID.ToType(), parameters); isTemporalFSPType(result.Oid) {
		return result
	}
	return commonConditionalStringType(resultOID.ToType(), parameters)
}

func coalesceTemporalReturnType(resultOID types.T, parameters []types.Type) types.Type {
	return commonTemporalType(resultOID.ToType(), parameters)
}

func makeSetReturnType(parameters []types.Type) types.Type {
	if len(parameters) <= 1 {
		return types.T_varchar.ToType()
	}
	binary := hasBinaryStringDomain(parameters[1:])
	bound := concatTextResultBound(parameters, 1)
	if binary {
		bound = concatResultBound(parameters, 1)
	}
	bound = addStringResultBounds(bound, stringResultBound{bytes: uint64(len(parameters) - 2)})
	if binary {
		return binaryStringResultType(bound)
	}
	return textStringResultType(bound, types.MergeStringCharset(parameters[1:], types.CharsetUTF8))
}

func exportSetReturnType(parameters []types.Type) types.Type {
	if len(parameters) < 3 {
		return types.T_varchar.ToType()
	}
	binary := hasBinaryStringDomain(parameters[1:])
	boundFor := declaredTextCharacterBound
	if binary {
		boundFor = formattedStringByteBound
	}
	on := boundFor(parameters[1])
	off := boundFor(parameters[2])
	value := on
	if off.unknown || (!value.unknown && off.bytes > value.bytes) {
		value = off
	}
	separator := stringResultBound{bytes: 1}
	if len(parameters) > 3 {
		separator = boundFor(parameters[3])
	}
	bound := addStringResultBounds(
		multiplyStringResultBound(value, 64),
		multiplyStringResultBound(separator, 63),
	)
	if binary {
		return binaryStringResultType(bound)
	}
	return textStringResultType(bound, types.MergeStringCharset(parameters[1:], types.CharsetUTF8))
}

func quoteReturnType(parameters []types.Type) types.Type {
	if len(parameters) == 0 {
		return types.T_varchar.ToType()
	}
	binary := types.StaticStringDomain(parameters[0]) == types.StringDomainBinary
	bound := declaredTextCharacterBound(parameters[0])
	if binary {
		bound = declaredStringByteBound(parameters[0])
	}
	bound = addStringResultBounds(multiplyStringResultBound(bound, 2), stringResultBound{bytes: 2})
	// QUOTE(NULL) returns the four-byte string "NULL", even when the input
	// declaration has a zero-width VARCHAR/VARBINARY bound. Keep the declared
	// result type able to describe that branch while preserving unknown bounds.
	if !bound.unknown && bound.bytes < 4 {
		bound.bytes = 4
	}
	if binary {
		// QUOTE always returns a character string. Binary input changes the byte
		// bound, but not the result domain exposed to callers.
		return textStringResultType(bound, types.CharsetUTF8)
	}
	return textStringResultType(bound, parameters[0].Charset)
}

func selectedStringReturnType(parameters []types.Type, start int) types.Type {
	if start < 0 || start > len(parameters) {
		return types.T_text.ToType()
	}
	binary := hasBinaryStringDomain(parameters[start:])
	bound := stringResultBound{}
	for _, parameter := range parameters[start:] {
		candidate := declaredTextCharacterBound(parameter)
		if binary {
			candidate = formattedStringByteBound(parameter)
		}
		if candidate.unknown {
			bound = candidate
			break
		}
		if candidate.bytes > bound.bytes {
			bound = candidate
		}
	}
	if binary {
		return binaryStringResultType(bound)
	}
	return textStringResultType(bound, types.MergeStringCharset(parameters[start:], types.CharsetUTF8))
}

func mergedDerivedStringReturnType(parameters []types.Type, start int) types.Type {
	if start < 0 || start > len(parameters) {
		return types.T_text.ToType()
	}
	if hasBinaryStringDomain(parameters[start:]) {
		return binaryStringResultType(concatResultBound(parameters, start))
	}
	return textStringResultType(
		concatTextResultBound(parameters, start),
		types.MergeStringCharset(parameters[start:], types.CharsetUTF8),
	)
}

func derivedStringReturnType(parameters []types.Type, sourceIndex int, resultOID types.T) types.Type {
	if sourceIndex < 0 || sourceIndex >= len(parameters) {
		return resultOID.ToType()
	}
	if types.StaticStringDomain(parameters[sourceIndex]) == types.StringDomainBinary {
		return binaryStringResultType(declaredStringByteBound(parameters[sourceIndex]))
	}
	return textStringResultType(declaredTextCharacterBound(parameters[sourceIndex]), parameters[sourceIndex].Charset)
}

// regexpSubstrReturnType derives the result bound from the subject and the
// effective text/binary domain from the subject-pattern matching pair. Other
// string operands may participate in compatibility checks, but cannot change
// the matcher or result domain.
func regexpSubstrReturnType(parameters []types.Type) types.Type {
	if len(parameters) == 0 {
		return types.T_varchar.ToType()
	}
	operandCount := min(RegexpMatchStringOperandCount, len(parameters))
	if hasBinaryStringDomain(parameters[:operandCount]) {
		return binaryStringResultType(declaredStringByteBound(parameters[0]))
	}
	return textStringResultType(
		declaredTextCharacterBound(parameters[0]), parameters[0].Charset)
}

// regexpReplaceReturnType keeps the SUBSTR domain rule but accounts for
// replacement expansion. A non-empty regexp can still match zero width at
// every source boundary, so S+(S+1)*R is the conservative maximum for a
// replace-all call. The callback cannot inspect the occurrence value and must
// therefore use the replace-all bound for every arity.
func regexpReplaceReturnType(parameters []types.Type) types.Type {
	if len(parameters) < 3 {
		return types.T_varchar.ToType()
	}
	operandCount := min(RegexpMatchStringOperandCount, len(parameters))
	binary := hasBinaryStringDomain(parameters[:operandCount])

	var source, replacement stringResultBound
	if binary {
		source = declaredStringByteBound(parameters[0])
		replacement = declaredStringByteBound(parameters[2])
	} else {
		source = declaredTextCharacterBound(parameters[0])
		if types.StaticStringDomain(parameters[2]) == types.StringDomainBinary {
			// Windows-1252 conversion maps each replacement byte to one result
			// character in a text-domain match.
			replacement = declaredStringByteBound(parameters[2])
		} else {
			replacement = declaredTextCharacterBound(parameters[2])
		}
	}
	bound := unknownStringResultBound()
	if !source.unknown && !replacement.unknown {
		matchBound := addStringResultBounds(source, stringResultBound{bytes: 1})
		if !matchBound.unknown {
			bound = addStringResultBounds(
				source,
				multiplyStringResultBound(replacement, matchBound.bytes),
			)
		}
	}
	if binary {
		return binaryStringResultType(bound)
	}
	return textStringResultType(bound, parameters[0].Charset)
}

// ConvertReturnTypeForBinder derives CONVERT metadata from the source types
// before the executor's implicit VARCHAR cast is inserted.
func ConvertReturnTypeForBinder(parameters []types.Type) types.Type {
	return convertReturnType(parameters)
}

func convertReturnType(parameters []types.Type) types.Type {
	if len(parameters) < 2 {
		return types.T_text.ToType()
	}
	if parameters[1].Charset == types.CharsetBinary {
		return binaryStringResultType(formattedStringByteBound(parameters[0]))
	}
	bound := formattedStringByteBound(parameters[0])
	if parameters[0].Oid.IsMySQLString() {
		bound = declaredTextCharacterBound(parameters[0])
	}
	return textStringResultType(bound, parameters[1].Charset)
}

// wkbConstructor builds a typed WKB geometry constructor function definition
// (ST_PointFromWKB, ...) accepting varchar/blob/varbinary input.
func wkbConstructor(id int, fn executeLogicOfOverload) FuncNew {
	mk := func(t types.T, oid int) overload {
		return overload{
			overloadId: oid,
			args:       []types.T{t},
			retType:    func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
			eval:       fn,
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

var supportedStringBuiltIns = []FuncNew{
	// MySQL Performance Schema formatting functions evaluate in the DOUBLE domain.
	{
		functionId: FORMAT_BYTES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType:    func([]types.Type) types.Type { return types.T_varchar.ToType() },
				eval:       formatBytes,
			},
		},
	},
	{
		functionId: FORMAT_PICO_TIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType:    func([]types.Type) types.Type { return types.T_varchar.ToType() },
				eval:       formatPicoTime,
			},
		},
	},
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
					return types.T_int32.ToType()
				},
				eval: AsciiString,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiString,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiString,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiInt[int8],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiInt[int16],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiInt[int32],
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiInt[int64],
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiUint[uint8],
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiUint[uint16],
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiUint[uint32],
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: AsciiUint[uint64],
			},
		},
	},

	// function `binary`
	{
		functionId: BINARY,
		class:      plan.Function_STRICT,
		layout:     CAST_EXPRESSION,
		checkFn:    binaryTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_binary.ToType()
				},
				eval: BinaryLegacy,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return binaryStringResultType(declaredStringByteBound(parameters[0]))
				},
				eval: Binary,
			},
		},
	},

	// function `ord`
	{
		functionId: ORD,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Ord,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Ord,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Ord,
			},
		},
	},

	// function `bit_length`
	{
		functionId: BIT_LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar}, // old is t_char, I think t_varchar is more suitable.
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: BitLengthFunc,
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
				retType:    concatReturnType,
				eval:       builtInConcat,
			},
		},
	},

	// function `char`
	{
		functionId:        CHAR,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64, mode: integerBitPatternParameter, variadic: true}},
		layout:            STANDARD_FUNCTION,
		checkFn:           builtInCharCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return binaryStringResultType(stringResultBound{bytes: uint64(len(parameters)) * 4})
				},
				eval: builtInChar,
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
				retType:    concatWsReturnType,
				eval:       ConcatWs,
			},
		},
	},

	// function `convert`
	{
		functionId: CONVERT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         convertReturnType,
				eval:            builtInConvertUsingCharset,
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
				eval: Empty,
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
				eval: EndsWith,
			},
		},
	},

	// function `extract`
	{
		functionId: EXTRACT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    extractNumericTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: legacyExtract,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				eval: legacyExtractFromDate,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: legacyExtract,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: legacyExtract,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varchar, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: legacyExtract,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_varchar, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: ExtractFromDatetime,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: ExtractFromDate,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_varchar, types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: ExtractFromTime,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: ExtractFromVarchar,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_varchar, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: ExtractFromTimestamp,
			},
		},
	},

	// function `elt`
	{
		functionId:        ELT,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           eltCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return selectedStringReturnType(parameters, 1)
				},
				eval: Elt,
			},
			{
				overloadId: 1,
				retType:    jsonStringConsumerReturnType,
				eval:       Elt,
			},
		},
	},

	// function `make_set`
	{
		functionId:        MAKE_SET,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64, mode: integerBitPatternParameter}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           makeSetCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return makeSetReturnType(parameters)
				},
				eval: MakeSet,
			},
		},
	},

	// function `export_set`
	{
		functionId:        EXPORT_SET,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64, mode: integerBitPatternParameter}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           exportSetCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return exportSetReturnType(parameters)
				},
				eval: ExportSet,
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
				eval: FieldString,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[int8],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[int16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[int32],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[int64],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[uint8],
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[uint16],
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[uint32],
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[uint64],
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[float32],
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldNumber[float64],
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldDecimal128,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldDecimal256,
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FieldInteger,
			},
		},
	},

	// function `findinset`, `find_in_set`
	{
		functionId: FINDINSET,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		// Keep every MySQL string operand in its original domain instead of
		// casting it through VARCHAR: the executor routes byte-wise when
		// either operand is a binary string (issue #31175 review), and a
		// conversion cast would erase that domain for non-constant operands.
		checkFn: stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: FindInSet,
			},
			{
				overloadId: 1,
				// Internal form for a SET second operand:
				// (search string, stored bitmap, SET definition). The
				// definition is planner metadata and is never part of the
				// public FIND_IN_SET SQL arity.
				args: []types.T{types.T_varchar, types.T_uint64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: FindInSet,
			},
		},
	},

	// function `format`
	{
		functionId:        FORMAT,
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           formatIntegerCheck,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		bindingOverloads:  []int{2, 3},

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: FormatWith2Args,
			},
			{
				overloadId:           1,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: FormatWith3Args,
			},
			{
				overloadId: FormatIntegerPrecisionOverload,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType:    func([]types.Type) types.Type { return types.T_varchar.ToType() },
				eval:       formatIntegerPrecision,
			},
			{
				overloadId:           FormatIntegerPrecisionLocaleOverload,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType:              func([]types.Type) types.Type { return types.T_varchar.ToType() },
				eval:                 formatIntegerPrecision,
			},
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
				eval: greatestFn,
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				eval: greatestTemporalFn,
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				eval: greatestJSONTemporalFn,
			},
			{
				overloadId: 3,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				eval: greatestYearNumericFn,
			},
			{
				overloadId: LeastGreatestCollationOverload,
				retType:    leastGreatestReturnType,
				eval:       greatestCollatedFn,
			},
		},
	},

	// function `ilike`
	{
		functionId: ILIKE,
		class:      plan.Function_STRICT,
		layout:     BINARY_ARITHMETIC_OPERATOR,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 {
				if inputs[0].Oid.IsMySQLString() && inputs[1].Oid.IsMySQLString() {
					return newCheckResultWithSuccess(0)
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().iLikeFn}
				},
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().iLikeFn}
				},
			},
		},
	},

	// function `instr`
	{
		functionId: INSTR,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Instr,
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonExtract().jsonExtract}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonExtract().jsonExtractString}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonExtract().jsonExtractFloat64}
				},
			},
		},
	},

	// function `json_quote`
	{
		functionId: JSON_QUOTE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonQuoteTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType:    jsonQuoteReturnType,
				eval:       JsonQuote,
			},
		},
	},

	// function `json_unquote`
	{
		functionId: JSON_UNQUOTE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonUnquoteTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType:    jsonUnquoteReturnType,
				eval:       JsonUnquote,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType:    jsonUnquoteReturnType,
				eval:       JsonUnquote,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_char},
				retType:    jsonUnquoteReturnType,
				eval:       JsonUnquote,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_text},
				retType:    jsonUnquoteReturnType,
				eval:       JsonUnquote,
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonRow().jsonRow}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonArray().jsonArray}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonObject().jsonObject}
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
					return newCheckResultWithSuccess(1)
				}
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},

		// Persisted expressions decode the released 456/0 identity directly.
		// Fresh SQL binds 456/1; neither overload ordinal can be moved or reused.
		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonType().jsonTypeLegacy}
				},
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonType().jsonType}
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
				eval: JsonValid,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: JsonValid,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: JsonValid,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: JsonValid,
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
				eval: JsonLength,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: JsonLength,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: JsonLength,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: JsonLength,
			},
		},
	},

	// function `json_storage_size`
	{
		functionId: JSON_STORAGE_SIZE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStorageTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: JsonStorageSize,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: JsonStorageSize,
			},
		},
	},

	// function `json_storage_free`
	{
		functionId: JSON_STORAGE_FREE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStorageTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: JsonStorageFree,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: JsonStorageFree,
			},
		},
	},

	// function `json_agg_to_double` — internal MySQL warning-conversion
	// boundary for SUM/AVG/VAR_*/STDDEV_* over JSON operands.
	{
		functionId: JSON_AGG_TO_DOUBLE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: JsonAggToDouble,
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
				eval: JsonKeys,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				eval: JsonKeys,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				eval: JsonKeys,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				eval: JsonKeys,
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
				eval: JsonPretty,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: JsonPretty,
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
				eval: JsonSchemaValid,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_json, types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: JsonSchemaValid,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: JsonSchemaValid,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: JsonSchemaValid,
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
				eval: JsonSchemaValidationReport,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_json, types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				eval: JsonSchemaValidationReport,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_json},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				eval: JsonSchemaValidationReport,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				eval: JsonSchemaValidationReport,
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
				eval: JsonValue,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_json, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: JsonValue,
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonContains().jsonContains}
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
				eval: jsonOverlaps,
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
				eval: jsonMemberOf,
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonContainsPath().jsonContainsPath}
				},
			},
		},
	},
	// function `addtime`
	{
		functionId: ADDTIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    addTimeTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_time, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_time, 0, scale)
				},
				eval: AddTime,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_time, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_time, 0, scale)
				},
				eval: AddTime,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_datetime, 0, scale)
				},
				eval: AddTime,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_datetime, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_datetime, 0, scale)
				},
				eval: AddTime,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_datetime, scale, scale)
				},
				eval: AddTime,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_timestamp, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_datetime, scale, scale)
				},
				eval: AddTime,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				eval: legacyAddTimeString,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				eval: legacyAddTimeString,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				eval: legacyAddTimeString,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_varchar, 29, 6)
				},
				eval: AddTime,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_varchar, 29, 6)
				},
				eval: AddTime,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_varchar, 29, 6)
				},
				eval: AddTime,
			},
		},
	},

	// function `subtime`
	{
		functionId: SUBTIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    subTimeTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_time, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_time, 0, scale)
				},
				eval: SubTime,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_time, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_time, 0, scale)
				},
				eval: SubTime,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_datetime, 0, scale)
				},
				eval: SubTime,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_datetime, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_datetime, 0, scale)
				},
				eval: SubTime,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_datetime, scale, scale)
				},
				eval: SubTime,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_timestamp, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					scale := parameters[0].Scale
					if parameters[1].Scale > scale {
						scale = parameters[1].Scale
					}
					return types.New(types.T_datetime, scale, scale)
				},
				eval: SubTime,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				eval: legacySubTimeString,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				eval: legacySubTimeString,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_varchar, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				eval: legacySubTimeString,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				eval: legacySubTimeString,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_datetime, 0, 6)
				},
				eval: legacySubTimeString,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_varchar, 29, 6)
				},
				eval: SubTime,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_varchar, 29, 6)
				},
				eval: SubTime,
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_varchar, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_varchar, 29, 6)
				},
				eval: SubTime,
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_varchar, 29, 6)
				},
				eval: SubTime,
			},
			{
				overloadId: 15,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_varchar, 29, 6)
				},
				eval: SubTime,
			},
		},
	},

	// function `conv`
	{
		functionId:        CONV,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}, {position: 2, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           convTypeCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int8, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int16, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_uint8, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_uint16, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_uint32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_uint64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_float32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_float64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
			},
			{
				// Conv dispatches the first vector at execution time for an
				// untyped NULL or prepared marker. Ordinary typed inputs keep
				// the existing overloads above.
				overloadId: 13,
				args:       []types.T{types.T_any, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return convReturnType(parameters)
				},
				eval: Conv,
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJq().jq}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJq().tryJq}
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
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() Execution {
					op := newOpBuiltInWasm()
					return Execution{Eval: op.wasm, Reset: op.Reset, Free: op.Close}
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
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				newOp: func() Execution {
					op := newOpBuiltInWasm()
					return Execution{Eval: op.tryWasm, Reset: op.Reset, Free: op.Close}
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
				newOp: func() Execution {
					op := newOpOnnxRun()
					return Execution{Eval: op.onnxRun, Reset: op.Reset, Free: op.Close}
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
				newOp: func() Execution {
					op := newOpOnnxRun()
					return Execution{Eval: op.onnxRun, Reset: op.Reset, Free: op.Close}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInStarlark().starlark}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInStarlark().tryStarlark}
				},
			},
		},
	},

	// function `__mo_starlark_udf`: the id a CREATE FUNCTION ... LANGUAGE
	// starlark call carries; the executor runs the call's RoutineCall. A
	// stored expression may still call it as (catalog body, NULL of the return
	// type, declared arguments): it runs the body on the Starlark runtime.
	{
		functionId: STARLARK_UDF,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    scriptUdfTypeCheck(scriptTypeSupported(udf.LanguageStarlark)),
		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() Execution {
					op := newOpScriptUdfAlias(udf.LanguageStarlark)
					return Execution{Eval: op.eval, Free: op.free}
				},
				newMultiOp: func() executeMultiLogicOfOverload {
					return newOpScriptUdfAlias(udf.LanguageStarlark).evalMulti
				},
			},
		},
	},

	// function `__mo_jq_udf`: the same, for LANGUAGE jq
	{
		functionId: JQ_UDF,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    scriptUdfTypeCheck(scriptTypeSupported(udf.LanguageJq)),
		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return parameters[1]
				},
				newOp: func() Execution {
					op := newOpScriptUdfAlias(udf.LanguageJq)
					return Execution{Eval: op.eval, Free: op.free}
				},
				newMultiOp: func() executeMultiLogicOfOverload {
					return newOpScriptUdfAlias(udf.LanguageJq).evalMulti
				},
			},
		},
	},

	// function `__mo_native_udf`: the id a CREATE FUNCTION ... LANGUAGE C or
	// LIB call carries; the executor runs the call's RoutineCall. No stored
	// expression calls it any other way.
	{
		functionId: NATIVE_UDF,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn: func([]overload, []types.Type) checkResult {
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},
		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_any.ToType()
				},
				eval: func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error {
					return moerr.NewInternalErrorNoCtx("a native function call has no routine")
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInLlmFunction().llmChat}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInLlmFunction().llmEmbedding}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonSet().buildJsonSet}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonSet().buildJsonInsert}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonSet().buildJsonReplace}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonSet().buildJsonArrayAppend}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonSet().buildJsonArrayInsert}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonRemove().buildJsonRemove}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonMerge().buildJsonMergePatch}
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
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInJsonMerge().buildJsonMergePreserve}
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
				eval: jsonLength,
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
				eval: JsonDepth,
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
				eval: leastFn,
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				eval: leastTemporalFn,
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				eval: leastJSONTemporalFn,
			},
			{
				overloadId: 3,
				retType: func(parameters []types.Type) types.Type {
					return leastGreatestReturnType(parameters)
				},
				eval: leastYearNumericFn,
			},
			{
				overloadId: LeastGreatestCollationOverload,
				retType:    leastGreatestReturnType,
				eval:       leastCollatedFn,
			},
		},
	},

	// function `left`
	{
		functionId:        LEFT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: Left,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_char)
				},
				eval: Left,
			},
		},
	},

	// function `right`
	{
		functionId:        RIGHT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: Right,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_char)
				},
				eval: Right,
			},
		},
	},

	// function `length`
	{
		functionId: LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    lengthTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Length,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Length,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Length,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Length,
			},
			{
				// BIT(M) counts its fixed-width binary string form:
				// ceil(M/8) bytes for every non-NULL value.
				overloadId: 4,
				args:       []types.T{types.T_bit},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: LengthBit,
			},
		},
	},

	// function `length_utf8`, `char_length`
	{
		functionId: LENGTH_UTF8,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    lengthTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: LengthUTF8,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: LengthUTF8,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: LengthUTF8,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_binary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: LengthBinary,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: LengthBinary,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: LengthBinary,
			},
			{
				// BIT(M) counts its fixed-width binary string form:
				// ceil(M/8) bytes, and the binary charset is single-byte,
				// so the character count equals the byte count.
				overloadId: 6,
				args:       []types.T{types.T_bit},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: LengthBit,
			},
		},
	},

	// function `lpad`
	{
		functionId:        LPAD,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return expandingStringReturnType(parameters, 0)
				},
				eval: builtInLpad,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_blob, types.T_int64, types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: builtInLpad,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: builtInLpad,
			},
		},
	},

	// function `ltrim`
	{
		functionId: LTRIM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: Ltrim,
			},
			{
				overloadId: 0,
				args:       []types.T{types.T_blob},
				retType: func(parameter []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: Ltrim,
			},
		},
	},

	// function `not_reg_match`
	{
		functionId:          NOT_REG_MATCH,
		class:               plan.Function_STRICT,
		layout:              COMPARISON_OPERATOR,
		checkFn:             regexpStringDomainFixedTypeMatch,
		stringDomainCheckFn: regexpStringDomainTypeMatchWithModes,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInNotRegMatch}
				},
			},
		},
	},

	// function `replace`
	{
		functionId: REPLACE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return replacementStringReturnType(parameters)
				},
				eval: Replace,
			},
		},
	},

	// function `insert`
	{
		functionId:        INSERT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}, {position: 2, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return insertStringReturnType(parameters)
				},
				eval: Insert,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return insertStringReturnType(parameters)
				},
				eval: Insert,
			},
		},
	},

	// function `reg_match`
	{
		functionId:          REG_MATCH,
		class:               plan.Function_STRICT,
		layout:              COMPARISON_OPERATOR,
		checkFn:             regexpStringDomainFixedTypeMatch,
		stringDomainCheckFn: regexpStringDomainTypeMatchWithModes,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegMatch}
				},
			},
		},
	},

	// function `regexp_instr`
	{
		functionId:          REGEXP_INSTR,
		class:               plan.Function_STRICT,
		integerParameters:   []integerParameter{{position: 2, target: types.T_int64}, {position: 3, target: types.T_int64}, {position: 4, target: types.T_int64}},
		layout:              STANDARD_FUNCTION,
		checkFn:             regexpStringDomainFixedTypeMatch,
		stringDomainCheckFn: regexpStringDomainTypeMatchWithModes,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_int8, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
		},
	},

	// function `regexp_like`
	{
		functionId:          REGEXP_LIKE,
		class:               plan.Function_STRICT,
		layout:              STANDARD_FUNCTION,
		checkFn:             regexpStringDomainFixedTypeMatch,
		stringDomainCheckFn: regexpStringDomainTypeMatchWithModes,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpLike}
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpLike}
				},
			},
		},
	},

	// function `regexp_replace`
	{
		functionId:          REGEXP_REPLACE,
		class:               plan.Function_STRICT,
		integerParameters:   []integerParameter{{position: 3, target: types.T_int64}, {position: 4, target: types.T_int64}},
		layout:              STANDARD_FUNCTION,
		checkFn:             regexpReplaceStringDomainFixedTypeMatch,
		stringDomainCheckFn: regexpReplaceStringDomainTypeMatchWithModes,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return regexpReplaceReturnType(parameters)
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpReplace}
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return regexpReplaceReturnType(parameters)
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpReplace}
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return regexpReplaceReturnType(parameters)
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpReplace}
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return regexpReplaceReturnType(parameters)
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpReplace}
				},
			},
		},
	},

	// function `regexp_substr`
	{
		functionId:          REGEXP_SUBSTR,
		class:               plan.Function_STRICT,
		integerParameters:   []integerParameter{{position: 2, target: types.T_int64}, {position: 3, target: types.T_int64}},
		layout:              STANDARD_FUNCTION,
		checkFn:             regexpStringDomainFixedTypeMatch,
		stringDomainCheckFn: regexpStringDomainTypeMatchWithModes,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return regexpSubstrReturnType(parameters)
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpSubstr}
				},
			},

			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return regexpSubstrReturnType(parameters)
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpSubstr}
				},
			},

			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return regexpSubstrReturnType(parameters)
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpSubstr}
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return regexpSubstrReturnType(parameters)
				},
				newOp: func() Execution {
					return Execution{Eval: newOpBuiltInRegexp().builtInRegexpSubstr}
				},
			},
		},
	},

	// function `repeat`
	{
		functionId:        REPEAT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return expandingStringReturnType(parameters, 0)
				},
				eval: builtInRepeat,
			},
		},
	},

	// function `reverse`
	{
		functionId: REVERSE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: Reverse,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: Reverse,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob},
				retType: func(parameter []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: Reverse,
			},
		},
	},

	// function `rpad`
	{
		functionId:        RPAD,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return expandingStringReturnType(parameters, 0)
				},
				eval: builtInRpad,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_blob, types.T_int64, types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: builtInRpad,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: builtInRpad,
			},
		},
	},

	// function `rtrim`
	{
		functionId: RTRIM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: Rtrim,
			},
			{
				overloadId: 0,
				args:       []types.T{types.T_blob},
				retType: func(parameter []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: Rtrim,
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
				retType:    serializedTupleReturnType,
				newOp: func() Execution {
					opSerial := newOpSerial()
					return Execution{Eval: opSerial.BuiltInSerial, Reset: opSerial.Reset, Free: opSerial.Close, Retained: opSerial.RetainedBytes}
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
				retType:    serializedTupleReturnType,
				newOp: func() Execution {
					opSerial := newOpSerial()
					return Execution{Eval: opSerial.BuiltInSerialFull, Reset: opSerial.Reset, Free: opSerial.Close, Retained: opSerial.RetainedBytes}
				},
			},
		},
	},

	// function `physical_serial`
	// Internal only: index maintenance needs the persisted comparison-key
	// representation, while generic SERIAL must preserve original values.
	{
		functionId: PHYSICAL_SERIAL,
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
				retType:    serializedTupleReturnType,
				newOp: func() Execution {
					opSerial := newOpSerial()
					return Execution{Eval: opSerial.BuiltInPhysicalSerial, Reset: opSerial.Reset, Free: opSerial.Close, Retained: opSerial.RetainedBytes}
				},
			},
		},
	},

	// function `physical_serial_full`
	{
		functionId: PHYSICAL_SERIAL_FULL,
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
				retType:    serializedTupleReturnType,
				newOp: func() Execution {
					opSerial := newOpSerial()
					return Execution{Eval: opSerial.BuiltInPhysicalSerialFull, Reset: opSerial.Reset, Free: opSerial.Close, Retained: opSerial.RetainedBytes}
				},
			},
		},
	},

	// function `physical_collation_key`
	// Internal only: materialize the one-part key used by a secondary index.
	{
		functionId: PHYSICAL_COLLATION_KEY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_char},
				retType:    physicalCollationKeyReturnType,
				eval:       BuiltInPhysicalCollationKey,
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
				eval: builtInSerialExtract,
			},
		},
	},

	// function `space`
	{
		functionId:        SPACE,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}},
		bindingOverloads:  []int{1},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_text, types.MaxLongTextLen, 0)
				},
				eval: SpaceNumber[uint64],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_text, types.MaxLongTextLen, 0)
				},
				eval: SpaceNumber[int64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_text, types.MaxLongTextLen, 0)
				},
				eval: SpaceDecimal64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_text, types.MaxLongTextLen, 0)
				},
				eval: SpaceDecimal128,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_text, types.MaxLongTextLen, 0)
				},
				eval: SpaceDecimal256,
			},
		},
	},

	// function `split_part`
	{
		functionId:        SPLIT_PART,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 2, target: types.T_int64, physicalTarget: types.T_uint32}},
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: SplitPart,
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
				eval: StartsWith,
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
				eval: PrefixEq,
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
				newOp: func() Execution {
					return Execution{Eval: newImplPrefixIn().doPrefixIn}
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_tuple},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newImplPrefixIn().doPrefixIn}
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: prefixInScalar,
			},
		},
	},

	// Row-dependent candidates cannot use the shared candidate-set matcher or
	// zone-map extrema: neither represents pairs of values from the same row.
	{
		functionId: PREFIX_IN_ROW,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) < 2 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			for _, input := range inputs {
				if !input.Oid.IsMySQLString() && input.Oid != types.T_any {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
			}
			return newCheckResultWithSuccess(0)
		},
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    func([]types.Type) types.Type { return types.T_bool.ToType() },
			eval:       prefixInRow,
		}},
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
				eval: PrefixBetween,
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
			if t01.Oid.IsDecimal() && t02.Oid.IsDecimal() {
				targets := []types.Type{t01, t1, t2}
				aligned, ok := alignDecimalComparisonTypes(targets, inputs[:3])
				if !ok {
					return newCheckResultWithFailure(failedFunctionParametersWrong)
				}
				t01, t1, t2 = targets[0], targets[1], targets[2]
				has0 = has0 || aligned
			} else if t01.Oid != t02.Oid {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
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
				eval: inRangeImpl,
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
				eval: PrefixInRange,
			},
		},
	},

	// to_base64
	{
		functionId: TO_BASE64,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType:    base64ReturnType,
				eval:       ToBase64,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: ToBase64,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: ToBase64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_binary},
				retType:    base64ReturnType,
				eval:       ToBase64,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varbinary},
				retType:    base64ReturnType,
				eval:       ToBase64,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_blob},
				retType:    base64ReturnType,
				eval:       ToBase64,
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
				eval: FromBase64,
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
				eval: VecFromBase64[float32],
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
				eval: VecFromBase64[float64],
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
				eval: VecFromBase64[types.BF16],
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
				eval: VecFromBase64[types.Float16],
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
				eval: VecFromBase64[int8],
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
				eval: VecFromBase64[uint8],
			},
		},
	},

	// compress
	{
		functionId: COMPRESS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStringConsumerUnaryDomainTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return compressReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Compress,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return compressReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Compress,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return compressReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Compress,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return compressReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Compress,
			},
		},
	},

	// uncompress
	{
		functionId: UNCOMPRESS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		// Invalid inputs produce execution-attempt diagnostics, so constants must
		// not be evaluated while planning.
		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_blob},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: Uncompress,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: Uncompress,
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_char},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: Uncompress,
			},
			{
				overloadId:      3,
				args:            []types.T{types.T_text},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: Uncompress,
			},
		},
	},

	// uncompressed_length
	{
		functionId: UNCOMPRESSED_LENGTH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_blob},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: UncompressedLength,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: UncompressedLength,
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_char},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: UncompressedLength,
			},
			{
				overloadId:      3,
				args:            []types.T{types.T_text},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: UncompressedLength,
			},
		},
	},

	// random_bytes
	{
		functionId:        RANDOM_BYTES,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}},
		bindingOverloads:  []int{0},
		layout:            STANDARD_FUNCTION,
		checkFn:           randomBytesCheck,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: RandomBytes,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: RandomBytes,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_any},
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: RandomBytes,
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
				eval: ValidatePasswordStrength,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: ValidatePasswordStrength,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: ValidatePasswordStrength,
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
					return types.T_int32.ToType()
				},
				eval: StrCmp,
			},
		},
	},

	// function `substring`, `substr`, `mid`
	{
		functionId:        SUBSTRING,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}, {position: 2, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: SubStringWith2Args,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_char)
				},
				eval: SubStringWith2Args,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: SubStringWith3Args,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_char)
				},
				eval: SubStringWith3Args,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_blob, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: SubStringWith3Args,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_text)
				},
				eval: SubStringWith3Args,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_blob, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: SubStringWith2Args,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_binary, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_binary)
				},
				eval: SubStringWith2Args,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_varbinary, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varbinary)
				},
				eval: SubStringWith2Args,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_binary, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_binary)
				},
				eval: SubStringWith3Args,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_varbinary, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varbinary)
				},
				eval: SubStringWith3Args,
			},
		},
	},

	// function `substring_index`
	{
		functionId:        SUBSTRING_INDEX,
		integerParameters: []integerParameter{{position: 2, target: types.T_int64}},
		bindingOverloads:  []int{2},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: SubStrIndex[float64],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: SubStrIndex[uint64],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_varchar)
				},
				eval: SubStrIndex[int64],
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
				eval: Encode,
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
				eval: Decode,
			},
		},
	},

	// function `aes_encrypt`
	{
		functionId: AES_ENCRYPT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: aesOverloads(false),
	},

	// function `aes_decrypt`
	{
		functionId: AES_DECRYPT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: aesOverloads(true),
	},

	// function `trim`
	{
		functionId: TRIM,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,
		// Expressions stored with a table address overload 0.
		bindingOverloads: []int{trimLeadingFirstOverload},

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 2, types.T_varchar)
				},
				eval: trimLegacy,
			},
			{
				overloadId: trimLeadingFirstOverload,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 2, types.T_varchar)
				},
				eval: Trim,
			},
		},
	},

	// function `lower`, `to_lower`
	{
		functionId: LOWER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return caseConversionReturnType(parameters)
				},
				eval: builtInToLower,
			},
		},
	},

	// function `upper`, `to_upper`
	{
		functionId: UPPER,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return caseConversionReturnType(parameters)
				},
				eval: builtInToUpper,
			},
		},
	},

	// function `locate`
	{
		functionId:        LOCATE,
		integerParameters: []integerParameter{{position: 2, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: buildInLocate2Args,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: buildInLocate2Args,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: buildInLocate3Args,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: buildInLocate3Args,
			},
		},
	},

	// function `position`
	// POSITION(substr IN str) is a synonym for LOCATE(substr, str)
	{
		functionId: POSITION,
		class:      plan.Function_STRICT,
		layout:     POSITION_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: buildInLocate2Args,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: buildInLocate2Args,
			},
		},
	},

	// function `quote`
	{
		functionId: QUOTE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStringConsumerUnaryDomainTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return quoteReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Quote,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return quoteReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Quote,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return quoteReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Quote,
			},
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
				eval: StAsText,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: StAsText,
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
				eval: StAsWKB,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				eval: StAsWKB,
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
				eval: StGeomFromWKB,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				eval: StGeomFromWKB,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				eval: StGeomFromWKB,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				eval: StGeomFromWKBWithSRID,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_blob, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				eval: StGeomFromWKBWithSRID,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_varbinary, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				eval: StGeomFromWKBWithSRID,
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
				eval:    StPoint},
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
				eval:    StPoint32},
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
				eval:    StPointFromText},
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
				eval:    StLineFromText},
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
				eval:    StPolyFromText},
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
				eval:    StMPointFromText},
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
				eval:    StMLineFromText},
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
				eval:    StMPolyFromText},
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
				eval:    StGeomCollFromText},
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
				eval:    StLongitude},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StLongitude32},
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
				eval:    StLatitude},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StLatitude32},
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
				eval:    StSwapXY},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StSwapXY},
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
				eval:    StValidate},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StValidate},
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
				eval:    StMakeEnvelope},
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
				eval:    StDistanceSphere},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StDistanceSphere32},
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
				eval:    StGeoHashFromPoint},
			{overloadId: 1, args: []types.T{types.T_float64, types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				eval:    StGeoHashFromLonLat},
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
				eval:    StLatFromGeoHash},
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
				eval:    StLongFromGeoHash},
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
				eval:    StPointFromGeoHash},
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
				eval:    MBRContains},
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
				eval:    MBRCoveredBy},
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
				eval:    MBRCovers},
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
				eval:    MBRDisjoint},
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
				eval:    MBREquals},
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
				eval:    MBRIntersects},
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
				eval:    MBROverlaps},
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
				eval:    MBRTouches},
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
				eval:    MBRWithin},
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
				eval:    StAsGeoJSON},
			{overloadId: 1, args: []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				eval:    StAsGeoJSONPrec},
			{overloadId: 2, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				eval:    StAsGeoJSON},
			{overloadId: 3, args: []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_varchar.ToType() },
				eval:    StAsGeoJSONPrec},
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
				eval: StGeomFromGeoJSON},
			{overloadId: 1, args: []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_geometry.ToType() },
				eval:    StGeomFromGeoJSONWithSRID},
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
				eval:    StConvexHull},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StConvexHull},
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
				eval:    StSimplify},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StSimplify},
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
				eval:    StCollect},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StCollect},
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
				eval:    StBuffer},
			{overloadId: 1, args: []types.T{types.T_geometry, types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StBufferQS},
			{overloadId: 2, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StBuffer},
			{overloadId: 3, args: []types.T{types.T_geometry32, types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StBufferQS},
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
				eval:    S2CellId},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				eval:    S2CellId},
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
				eval:    S2CellIdLevel},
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
				eval:    S2CellIdCenter},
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
				eval:    S2CellIdArea},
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
				eval:    S2CellIdParent},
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
				eval:    S2CellIdEdgeNeighbors},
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
				eval:    S2CellIdAllNeighbors},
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
				eval:    S2CellIdAreNeighbors},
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
				eval:    H3H3Index},
			{overloadId: 1, args: []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				eval:    H3H3Index},
			{overloadId: 2, args: []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				eval:    H3H3IndexWithRes},
			{overloadId: 3, args: []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				eval:    H3H3IndexWithRes},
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
				eval:    H3H3IndexResolution},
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
				eval:    H3H3IndexCenter},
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
				eval:    H3H3IndexBoundary},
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
				eval:    H3H3IndexParent},
			{overloadId: 1, args: []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				eval:    H3H3IndexParentAtRes},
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
				eval:    H3H3IndexNeighbors},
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
				eval:    H3H3IndexAreNeighbors},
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
				eval:    StUnion},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StUnion},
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
				eval:    StIntersection},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StIntersection},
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
				eval:    StDifference},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StDifference},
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
				eval:    StSymDifference},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StSymDifference},
		},
	},

	// Discrete curve distances: st_frechetdistance, st_hausdorffdistance.
	{
		functionId: ST_FRECHETDISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    spatialDistanceTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:    StFrechetDistance},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StFrechetDistance32},
			{overloadId: 2, args: []types.T{types.T_geometry, types.T_geometry, types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:    StFrechetDistanceWithUnit},
			{overloadId: 3, args: []types.T{types.T_geometry32, types.T_geometry32, types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StFrechetDistanceWithUnit32},
			{overloadId: 4, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:    StFrechetDistanceGeodetic},
			{overloadId: 5, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StFrechetDistanceGeodetic32},
		},
	},
	{
		functionId: ST_HAUSDORFFDISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    spatialDistanceTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:    StHausdorffDistance},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StHausdorffDistance32},
			{overloadId: 2, args: []types.T{types.T_geometry, types.T_geometry, types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:    StHausdorffDistanceWithUnit},
			{overloadId: 3, args: []types.T{types.T_geometry32, types.T_geometry32, types.T_varchar},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StHausdorffDistanceWithUnit32},
			{overloadId: 4, args: []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:    StHausdorffDistanceGeodetic},
			{overloadId: 5, args: []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type { return types.T_float32.ToType() },
				eval:    StHausdorffDistanceGeodetic32},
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
				eval:    StLineInterpolatePoint},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StLineInterpolatePoint},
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
				eval:    StLineInterpolatePoints},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StLineInterpolatePoints},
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
				eval:    StPointAtDistance},
			{overloadId: 1, args: []types.T{types.T_geometry32, types.T_float64},
				retType: func(parameters []types.Type) types.Type { return geometryResultType(parameters) },
				eval:    StPointAtDistance},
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
				eval: StGeomFromText,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StGeomFromText,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StGeomFromText,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StGeomFromTextWithSRID,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StGeomFromTextWithSRID,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StGeomFromTextWithSRID,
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
				eval: StGeometryType,
			},
			{
				// GEOMETRY32 reports the same type names; the type code lives
				// in the WKB header, independent of the float32/float64 width.
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: StGeometryType,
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
				eval: StX,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StX32,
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
				eval: StY,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StY32,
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
				eval: StNumGeometries,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: StNumGeometries,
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
				eval: StGeometryN,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StGeometryN,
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
				eval: StIsEmpty,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: StIsEmpty,
			},
		},
	},

	// function `st_distance`
	{
		functionId: ST_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    spatialDistanceTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_geometry, types.T_geometry},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: StDistance,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry, types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: StDistanceWithSRID,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_geometry32, types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StDistance32,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_geometry32, types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StDistanceWithSRID32,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_geometry, types.T_geometry, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: StDistanceWithUnit,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_geometry32, types.T_geometry32, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StDistanceWithUnit32,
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
				eval: StSRID,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				eval: StSRID,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_geometry, types.T_int64},
				retType:    geometrySetSRIDResultType,
				eval:       StSRIDWithSRID,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType:    geometrySetSRIDResultType,
				eval:       StSRIDWithSRID,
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
				eval: StLength,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: StLengthWithSRID,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StLength32,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StLengthWithSRID32,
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
				eval: StArea,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: StAreaWithSRID,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StArea32,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float32.ToType()
				},
				eval: StAreaWithSRID32,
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
				eval: StContains,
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
				eval: StWithin,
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
				eval: StIntersects,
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
				eval: StDisjoint,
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
				eval: StTouches,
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
				eval: StCrosses,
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
				eval: StOverlaps,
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
				eval: StEquals,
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
				eval: StCovers,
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
				eval: StCoveredBy,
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
				eval: StStartPoint,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StStartPoint,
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
				eval: StEndPoint,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StEndPoint,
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
				eval: StPointN,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StPointN,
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
				eval: StExteriorRing,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StExteriorRing,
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
				eval: StNumInteriorRings,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: StNumInteriorRings,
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
				eval: StInteriorRingN,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StInteriorRingN,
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
				eval: StNumPoints,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: StNumPoints,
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
				eval: StIsClosed,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: StIsClosed,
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
				eval: StIsCollection,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: StIsCollection,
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
				eval: StDimension,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: StDimension,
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
				eval: StIsSimple,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: StIsSimple,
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
				eval: StIsRing,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: StIsRing,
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
				eval: StEnvelope,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StEnvelope,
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
				eval: StCentroid,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StCentroid,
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
				eval: StBoundary,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StBoundary,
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
				eval: StIsValid,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: StIsValid,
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
				eval: StPointOnSurface,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_geometry32},
				retType: func(parameters []types.Type) types.Type {
					return geometryResultType(parameters)
				},
				eval: StPointOnSurface,
			},
		},
	},

	// function `soundex`
	{
		functionId: SOUNDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStringConsumerUnaryDomainTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return soundexReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Soundex,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return soundexReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Soundex,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return soundexReturnType(jsonStringConsumerResultParameters(parameters))
				},
				eval: Soundex,
			},
		},
	},

	// function `sha2`
	{
		functionId:        SHA2,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		bindingOverloads:  []int{0},
		layout:            STANDARD_FUNCTION,
		checkFn:           jsonStringConsumerUnaryDomainTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return fixedVarcharReturnType(128)
				},
				eval: SHA2Func,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: SHA2StringLengthFunc,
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
				eval: SummationArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: SummationArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       SummationNarrowArray[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       SummationNarrowArray[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       SummationNarrowArray[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       SummationNarrowArray[uint8],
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
				eval: L1NormArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: L1NormArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L1NormNarrowArray[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L1NormNarrowArray[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L1NormNarrowArray[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L1NormNarrowArray[uint8],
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
				eval: L2NormArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: L2NormArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2NormNarrowArray[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2NormNarrowArray[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2NormNarrowArray[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2NormNarrowArray[uint8],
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
				eval: VectorDimsArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: VectorDimsArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       VectorDimsArray[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       VectorDimsArray[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       VectorDimsArray[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       VectorDimsArray[uint8],
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_array_float8},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       VectorDimsVecBlock,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_array_float4},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       VectorDimsVecBlock,
			},
		},
	},

	// function `inner_product`
	{
		functionId: INNER_PRODUCT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: InnerProductArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: InnerProductArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       InnerProductArrayViaF32[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       InnerProductArrayViaF32[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       InnerProductArrayViaF32[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       InnerProductArrayViaF32[uint8],
			},
		}, vecBlockBinaryOverloads(6, InnerProductVecBlock)...),
	},

	// function `cosine_similarity`
	{
		functionId: COSINE_SIMILARITY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: CosineSimilarityArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: CosineSimilarityArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       CosineSimilarityArrayViaF32[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       CosineSimilarityArrayViaF32[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       CosineSimilarityArrayViaF32[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       CosineSimilarityArrayViaF32[uint8],
			},
		}, vecBlockBinaryOverloads(6, CosineSimilarityVecBlock)...),
	},

	// function `l1_distance`
	{
		functionId: L1_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: L1DistanceArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: L1DistanceArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L1DistanceArrayViaF32[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L1DistanceArrayViaF32[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L1DistanceArrayViaF32[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L1DistanceArrayViaF32[uint8],
			},
		}, vecBlockBinaryOverloads(6, L1DistanceVecBlock)...),
	},

	// function `l2_distance`
	{
		functionId: L2_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: L2DistanceArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: L2DistanceArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2DistanceArrayViaF32[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2DistanceArrayViaF32[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2DistanceArrayViaF32[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2DistanceArrayViaF32[uint8],
			},
		}, vecBlockBinaryOverloads(6, L2DistanceVecBlock)...),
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
				newCallableOp: newXCallOp(XCALL_L2DISTANCE_F32),
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newCallableOp: newXCallOp(XCALL_L2DISTANCE_F64),
			},
		},
	},

	// function `l2_distance_sq`
	{
		functionId: L2_DISTANCE_SQ,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: L2DistanceSqArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: L2DistanceSqArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2DistanceSqArrayViaF32[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2DistanceSqArrayViaF32[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2DistanceSqArrayViaF32[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       L2DistanceSqArrayViaF32[uint8],
			},
		}, vecBlockBinaryOverloads(6, L2DistanceSqVecBlock)...),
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
				newCallableOp: newXCallOp(XCALL_L2DISTANCE_SQ_F32),
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				newCallableOp: newXCallOp(XCALL_L2DISTANCE_SQ_F64),
			},
		},
	},

	// function `cosine_distance`
	{
		functionId: COSINE_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: CosineDistanceArray[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: CosineDistanceArray[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_bf16, types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       CosineDistanceArrayViaF32[types.BF16],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float16, types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       CosineDistanceArrayViaF32[types.Float16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_int8, types.T_array_int8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       CosineDistanceArrayViaF32[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_uint8, types.T_array_uint8},
				retType:    func(parameters []types.Type) types.Type { return types.T_float64.ToType() },
				eval:       CosineDistanceArrayViaF32[uint8],
			},
		}, vecBlockBinaryOverloads(6, CosineDistanceVecBlock)...),
	},
	// function `vecblock_json`: the exact text of a vecf8/vecf4 value
	{
		functionId: VECBLOCK_JSON,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float8},
				retType:    func(parameters []types.Type) types.Type { return types.T_text.ToType() },
				eval:       VecBlockJSON,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float4},
				retType:    func(parameters []types.Type) types.Type { return types.T_text.ToType() },
				eval:       VecBlockJSON,
			},
		},
	},
	// function `vecblock_binary`: the stored cell of a vecf8/vecf4 value
	{
		functionId: VECBLOCK_BINARY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float8},
				retType:    func(parameters []types.Type) types.Type { return types.T_blob.ToType() },
				eval:       VecBlockBinary,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float4},
				retType:    func(parameters []types.Type) types.Type { return types.T_blob.ToType() },
				eval:       VecBlockBinary,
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
				eval: NormalizeL2Array[float32],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: NormalizeL2Array[float64],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_bf16},
				retType:    func(parameters []types.Type) types.Type { return parameters[0] },
				eval:       NormalizeL2Array[types.BF16],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_array_float16},
				retType:    func(parameters []types.Type) types.Type { return parameters[0] },
				eval:       NormalizeL2Array[types.Float16],
			},
			{
				// int8/uint8 normalize to a unit vector, which cannot be represented
				// in an integer type — the result widens to vecf32 (same dimension).
				overloadId: 5,
				args:       []types.T{types.T_array_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_array_float32, parameters[0].Width, parameters[0].Scale)
				},
				eval: NormalizeL2Array[int8],
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_array_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_array_float32, parameters[0].Width, parameters[0].Scale)
				},
				eval: NormalizeL2Array[uint8],
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_array_float8},
				retType:    func(parameters []types.Type) types.Type { return parameters[0] },
				eval:       NormalizeL2VecBlock,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_array_float4},
				retType:    func(parameters []types.Type) types.Type { return parameters[0] },
				eval:       NormalizeL2VecBlock,
			},
		},
	},
	// function `subvector`
	{
		functionId:        SUB_VECTOR,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}, {position: 2, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_array_float32, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float32.ToType()
				},
				eval: SubVectorWith2Args[float32],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float64.ToType()
				},
				eval: SubVectorWith2Args[float64],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_float32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float32.ToType()
				},
				eval: SubVectorWith3Args[float32],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_array_float64, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_array_float64.ToType()
				},
				eval: SubVectorWith3Args[float64],
			},
			// narrow vectors are sliced as they are, so the result keeps their type
			{
				overloadId: 4,
				args:       []types.T{types.T_array_bf16, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_array_bf16.ToType() },
				eval:       SubVectorWith2Args[types.BF16],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_array_float16, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_array_float16.ToType() },
				eval:       SubVectorWith2Args[types.Float16],
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_array_int8, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_array_int8.ToType() },
				eval:       SubVectorWith2Args[int8],
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_array_uint8, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_array_uint8.ToType() },
				eval:       SubVectorWith2Args[uint8],
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_array_bf16, types.T_int64, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_array_bf16.ToType() },
				eval:       SubVectorWith3Args[types.BF16],
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_array_float16, types.T_int64, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_array_float16.ToType() },
				eval:       SubVectorWith3Args[types.Float16],
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_array_int8, types.T_int64, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_array_int8.ToType() },
				eval:       SubVectorWith3Args[int8],
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_array_uint8, types.T_int64, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_array_uint8.ToType() },
				eval:       SubVectorWith3Args[uint8],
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
		checkFn:    fixedTypeMatchWithTemporalNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: AbsInt64,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: AbsUInt64,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: AbsFloat64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: AbsDecimal64,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: AbsDecimal128,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: AbsDecimal256,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: AbsArray[float32],
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: AbsArray[float64],
			},
		},
	},
	// function `sqrt`
	{
		functionId: SQRT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithTemporalNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInSqrt,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_array_float64, parameters[0].Width, 0)
				},
				eval: builtInSqrtArray[float32],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_array_float64, parameters[0].Width, 0)
				},
				eval: builtInSqrtArray[float64],
			},
		},
	},
	// function `sign`
	{
		functionId: SIGN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithTemporalNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: SignInt64,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: SignUInt64,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: SignFloat64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: SignDecimal64,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: SignDecimal128,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: SignDecimal256,
			},
		},
	},
	// function `acos`
	{
		functionId: ACOS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInACos,
			},
		},
	},

	// function `asin`
	{
		functionId: ASIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInASin,
			},
		},
	},

	// function `atan`
	{
		functionId: ATAN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInATan,
			},

			{
				overloadId: 1,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInATan2,
			},
		},
	},

	// function `atan2`
	{
		functionId: ATAN2,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInATan2,
			},
		},
	},

	// function `degrees`
	{
		functionId: DEGREES,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInDegrees,
			},
		},
	},

	// function `radians`
	{
		functionId: RADIANS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInRadians,
			},
		},
	},

	// function `bin`
	{
		functionId: BIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    binTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: Bin[uint8],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: Bin[uint16],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: Bin[uint32],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: Bin[uint64],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: Bin[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: Bin[int16],
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: Bin[int32],
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: Bin[int64],
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: BinFloat[float32],
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: BinFloat[float64],
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: BinString,
			},
			{
				// BIN keeps a runtime-owned path for prepared parameters and
				// scalar types whose MySQL numeric representation is not a
				// fixed-width integer vector (BOOL, DECIMAL, and temporal types).
				overloadId: 11,
				args:       []types.T{types.T_any},
				retType: func(parameters []types.Type) types.Type {
					return binReturnType(parameters)
				},
				eval: BinDynamic,
			},
		},
	},

	// function `bit_count`
	{
		functionId:        BIT_COUNT,
		integerParameters: []integerParameter{{position: 0, mode: temporalOnlyIntegerParameter}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			if len(inputs) != 1 {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
			switch inputs[0].Oid {
			case types.T_any:
				// MySQL resolves an untyped BIT_COUNT parameter as a binary
				// string and reparses the expression only when execution supplies
				// a numeric type. Choosing BIGINT here silently changes "64" from
				// seven set input bits to one numeric set bit.
				return newCheckResultWithCast(14, []types.Type{types.T_varbinary.ToType()})
			case types.T_binary, types.T_varbinary, types.T_blob:
				return newCheckResultWithSuccess(14)
			case types.T_char, types.T_varchar, types.T_text:
				return newCheckResultWithSuccess(13)
			}
			// Type-only lookup uses expression conversion. The binder
			// explicitly selects rounding for native floating fields.
			match := fixedTypeMatch(overloads[:bitCountTruncatedFloat32Overload], inputs)
			switch match.idx {
			case BitCountRoundedFloat32Overload:
				match.idx = bitCountTruncatedFloat32Overload
			case BitCountRoundedFloat64Overload:
				match.idx = bitCountTruncatedFloat64Overload
			}
			return match
		},

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountInteger[uint8],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountInteger[uint16],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountInteger[uint32],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountInteger[uint64],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountInteger[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountInteger[int16],
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountInteger[int32],
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountInteger[int64],
			},
			{
				overloadId: BitCountRoundedFloat32Overload,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: bitCountRoundedFloat[float32],
			},
			{
				overloadId: BitCountRoundedFloat64Overload,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: bitCountRoundedFloat[float64],
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountDecimal64,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountDecimal128,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountDecimal256,
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_varchar},
				// Values remain deterministic, but conversion diagnostics belong
				// to every evaluated row, including selected literal branches.
				rowScopedDiagnostics: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountNonBinaryString,
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: BitCountBinaryString,
			},
			{
				overloadId: bitCountTruncatedFloat32Overload,
				args:       []types.T{types.T_float32},
				retType:    func([]types.Type) types.Type { return types.T_uint64.ToType() },
				eval:       bitCountTruncatedFloat[float32],
			},
			{
				overloadId: bitCountTruncatedFloat64Overload,
				args:       []types.T{types.T_float64},
				retType:    func([]types.Type) types.Type { return types.T_uint64.ToType() },
				eval:       bitCountTruncatedFloat[float64],
			},
			{
				// Match the reference x86 FLOAT field conversion on signed overflow.
				overloadId: BitCountFloat32FieldOverload,
				args:       []types.T{types.T_float32},
				retType:    func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:      func() Execution { return Execution{Eval: bitCountFloatField[float32](0x1p63, math.MinInt64, false)} },
			},
			{
				// DOUBLE field conversion emits one truncation warning per selected row
				// when MySQL's signed integer conversion clamps either boundary.
				overloadId:           BitCountFloat64FieldOverload,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_float64},
				retType:              func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp: func() Execution {
					return Execution{Eval: bitCountFloatField[float64](0x1.fffffffffffffp62, math.MaxInt64, true)}
				},
			},
			{
				overloadId:           BitCountFloat32ExpressionOverload,
				args:                 []types.T{types.T_float32},
				rowScopedDiagnostics: true,
				retType:              func([]types.Type) types.Type { return types.T_uint64.ToType() },
				eval:                 bitCountFloatExpression[float32],
			},
			{
				overloadId:           BitCountFloat64ExpressionOverload,
				args:                 []types.T{types.T_float64},
				rowScopedDiagnostics: true,
				retType:              func([]types.Type) types.Type { return types.T_uint64.ToType() },
				eval:                 bitCountFloatExpression[float64],
			},
			{
				// Real literals clamp at 2^63 without a field warning.
				overloadId: BitCountFloat64LiteralOverload,
				args:       []types.T{types.T_float64},
				retType:    func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp: func() Execution {
					return Execution{Eval: bitCountFloatField[float64](0x1p63, math.MaxInt64, false)}
				},
			},
			{
				// MySQL rounds a REAL parameter, then converts to longlong.
				// Match the signed overflow result of that reference path.
				overloadId: BitCountFloat64ParamOverload,
				args:       []types.T{types.T_float64},
				retType:    func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp: func() Execution {
					return Execution{Eval: bitCountFloatField[float64](0x1p63, math.MinInt64, false)}
				},
			},
		},
	},

	// function `ceil`, `ceiling`
	{
		functionId:        CEIL,
		class:             plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           ceilFloorTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: CeilUint64,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: CeilUint64,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: CeilInt64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: CeilInt64,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: CeilFloat64,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: CeilFloat64,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: CeilDecimal64,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: CeilDecimal64,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: CeilDecimal128,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: CeilDecimal128,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: CeilDecimal256,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal256, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: CeilDecimal256,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: CeilStr,
			},
		},
	},

	// function `cos`
	{
		functionId: COS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInCos,
			},
		},
	},

	// function `cot`
	{
		functionId: COT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInCot,
			},
		},
	},

	// function `crc32`
	{
		functionId: CRC32,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		// Format non-string scalars as SQL strings, but preserve every
		// historical varlen input (including JSON and vectors) and its domain.
		checkFn: crc32TypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: newCrc32ExecContext().builtInCrc32}
				},
			},
		},
	},

	// function `exp`
	{
		functionId: EXP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInExp,
			},
		},
	},

	// function `floor`
	{
		functionId:        FLOOR,
		class:             plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           ceilFloorTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FloorUInt64,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FloorUInt64,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: FloorInt64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: FloorInt64,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: FloorFloat64,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: FloorFloat64,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: FloorDecimal64,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: FloorDecimal64,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: FloorDecimal128,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: FloorDecimal128,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: FloorDecimal256,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal256, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: FloorDecimal256,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: FloorStr,
			},
		},
	},

	// function `hex`
	{
		functionId:        HEX,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64, mode: numericOnlyIntegerParameter}},
		bindingOverloads:  []int{0, 1, 2, 3, 6, 7},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return stringHexReturnType(parameters)
				},
				eval: HexString,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return stringHexReturnType(parameters)
				},
				eval: HexString,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexInt64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexUint64,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexLegacyFloat32,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexLegacyFloat64,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_array_float32},
				retType: func(parameters []types.Type) types.Type {
					return arrayHexReturnType(parameters)
				},
				eval: HexArray,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_array_float64},
				retType: func(parameters []types.Type) types.Type {
					return arrayHexReturnType(parameters)
				},
				eval: HexArray,
			},
			{
				overloadId: HexMySQLNumericOverloadStart,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexDecimal64,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexDecimal128,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexDecimal256,
			},
			{
				overloadId: HexFloat32Overload,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexFloat32,
			},
			{
				overloadId: HexFloat64Overload,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexFloat64,
			},
			{
				overloadId: HexExplicitFloat32Overload,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexExplicitFloat32,
			},
			{
				overloadId: HexExplicitFloat64Overload,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return numericHexReturnType(parameters)
				},
				eval: HexExplicitFloat64,
			},
		},
	},

	// function `unhex`
	{
		functionId: UNHEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    stringDomainFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return unhexReturnType(parameters)
				},
				eval: Unhex,
			},
		},
	},

	// function `md5`
	{
		functionId: MD5,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStringConsumerUnaryFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return fixedVarcharReturnType(32)
				},
				eval: Md5,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return fixedVarcharReturnType(32)
				},
				eval: Md5,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return fixedVarcharReturnType(32)
				},
				eval: Md5,
			},
		},
	},

	// function `ln`
	{
		functionId: LN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId:           0,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInLn,
			},
		},
	},

	// function `log`
	{
		functionId: LOG,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId:           0,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInLn,
			},
			{
				overloadId:           1,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInLog,
			},
		},
	},

	// function `log2`
	{
		functionId: LOG2,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId:           0,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInLog2,
			},
		},
	},

	// function `log10`
	{
		functionId: LOG10,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId:           0,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInLog10,
			},
		},
	},

	// function `oct`
	{
		functionId: OCT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    octTypeCheck,

		Overloads: withLegacyOctOverloads([]overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[uint8],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint16},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[uint16],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[uint32],
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[uint64],
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int8},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[int8],
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int16},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[int16],
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[int32],
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[int64],
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctFloat[float32],
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctFloat[float64],
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctDate,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctDatetime,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctString,
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctString,
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctString,
			},
			{
				overloadId: 15,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctTime,
			},
			{
				overloadId: 16,
				args:       []types.T{types.T_bit},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: Oct[uint64],
			},
			{
				overloadId: 17,
				args:       []types.T{types.T_binary},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctString,
			},
			{
				overloadId: 18,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctString,
			},
			{
				overloadId: 19,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return octalResultType(parameters)
				},
				eval: OctString,
			},
		}),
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
				eval: Pi,
			},
		},
	},

	// function `power`
	{
		functionId: POW,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,
		// Persisted expressions from v4.2.9 address overload 0.
		bindingOverloads: []int{powerNullOnNonFiniteOverload},

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: powerLegacy,
			},
			{
				overloadId: powerNullOnNonFiniteOverload,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: Power,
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

			{
				overloadId: 0,
				args:       nil,
				volatile:   true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInRand,
			},
		},
	},

	// function `round`
	{
		functionId:        ROUND,
		class:             plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatchWithTemporalNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: RoundUint64,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: RoundUint64,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: RoundInt64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: RoundInt64,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: RoundFloat64,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: RoundFloat64,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: RoundDecimal64,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: RoundDecimal64,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: RoundDecimal128,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: RoundDecimal128,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: RoundDecimal256,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal256, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: RoundDecimal256,
			},
		},
	},

	// function `truncate`
	{
		functionId:        TRUNCATE,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatchWithTemporalNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: TruncateUint64,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: TruncateUint64,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TruncateInt64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TruncateInt64,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: TruncateFloat64,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: TruncateFloat64,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: TruncateDecimal64,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: TruncateDecimal64,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: TruncateDecimal128,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_decimal128, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: TruncateDecimal128,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: TruncateDecimal256,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_decimal256, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: TruncateDecimal256,
			},
		},
	},

	// function `sin`
	{
		functionId: SIN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInSin,
			},
		},
	},

	// function `sinh`
	{
		functionId: SINH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInSinh,
			},
		},
	},

	// function `tan`
	{
		functionId: TAN,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInTan,
			},
		},
	},

	// function `tanh`
	{
		functionId: TANH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInTanh,
			},
		},
	},

	// function `cosh`
	{
		functionId: COSH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInCosh,
			},
		},
	},

	// function `asinh`
	{
		functionId: ASINH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInASinh,
			},
		},
	},

	// function `acosh`
	{
		functionId: ACOSH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInACosh,
			},
		},
	},

	// function `atanh`
	{
		functionId: ATANH,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatchWithBoolNumericCast,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: builtInATanh,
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
			if len(inputs) == 2 && inputs[0].Oid == types.T_TS &&
				(inputs[1].Oid == types.T_int64 || inputs[1].Oid == types.T_any) {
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
				eval: TSToTimestamp,
			},
		},
	},

	// function `convert_tz`
	{
		functionId: CONVERT_TZ,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_datetime, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
				},
				eval: ConvertTz,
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
				eval: CurrentDate,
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
				eval: UtcDate,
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
					typ.Scale = 0
					return typ
				},
				eval: builtInCurrentTimestamp,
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
					typ.Scale = 0
					return typ
				},
				eval: builtInCurrentTimestamp,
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
					typ.Scale = 0
					return typ
				},
				eval: builtInSysdate,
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
				eval: builtInCurrentTime,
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
				eval: builtInUtcTime,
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
				eval: DateToDate,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: TimeToDate,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: DatetimeToDate,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: DateStringToDate,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: DateStringToDate,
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
				eval: DateAdd,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: DatetimeAdd,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: DateStringAdd,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_char.ToType()
				},
				eval: DateStringAdd,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
				},
				eval: TimestampAdd,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_time, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				eval: TimeAdd,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: DateStringAdd,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: DateIntAdd,
			},
			// Raw interval parsing is deterministic for its inputs. Keeping these
			// overloads foldable also lets statement-constant JOIN diagnostics
			// retain one execution owner; genuinely row-scoped inputs stay dynamic.
			{overloadId: 8, args: []types.T{types.T_time, types.T_varchar, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeAddRaw},
			{overloadId: 9, args: []types.T{types.T_time, types.T_char, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeAddRaw},
			{overloadId: 10, args: []types.T{types.T_time, types.T_text, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeAddRaw},
			{overloadId: 11, args: []types.T{types.T_time, types.T_float32, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeAddRaw},
			{overloadId: 12, args: []types.T{types.T_time, types.T_float64, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeAddRaw},
			{overloadId: 13, args: []types.T{types.T_time, types.T_decimal64, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeAddRaw},
			{overloadId: 14, args: []types.T{types.T_time, types.T_decimal128, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeAddRaw},
			{overloadId: 15, args: []types.T{types.T_time, types.T_decimal256, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeAddRaw},
		},
	},

	// function `date_format`
	{
		functionId: DATE_FORMAT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    incompleteDateFormatTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_datetime, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: DateFormat,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: DateFormat,
			},
			{overloadId: 2, args: []types.T{types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_varchar.ToType() }, eval: DateFormat},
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
				eval: TimeFormat,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_time, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: TimeFormat,
			},
		},
	},

	// function `timestampadd`
	{
		functionId:        TIMESTAMPADD,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,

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
					// The binder refines the scale when the unit literal is available.
					return types.T_datetime.ToType()
				},
				eval: TimestampAddDate,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[2].Scale)
				},
				eval: TimestampAddDatetime,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[2].Scale)
				},
				eval: TimestampAddTimestamp,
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
				eval: TimestampAddString,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char, types.T_int64, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return parameters[2]
				},
				eval: TimestampAddDate,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_char, types.T_int64, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[2].Scale)
				},
				eval: TimestampAddDatetime,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_char, types.T_int64, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[2].Scale)
				},
				eval: TimestampAddTimestamp,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_char, types.T_int64, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: TimestampAddString,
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
				eval: DateSub,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: DatetimeSub,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: DateStringSub,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_char.ToType()
				},
				eval: DateStringSub,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
				},
				eval: TimestampSub,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: DateStringSub,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_time, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				eval: TimeSub,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_int32, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: DateIntSub,
			},
			{overloadId: 8, args: []types.T{types.T_time, types.T_varchar, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeSubRaw},
			{overloadId: 9, args: []types.T{types.T_time, types.T_char, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeSubRaw},
			{overloadId: 10, args: []types.T{types.T_time, types.T_text, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeSubRaw},
			{overloadId: 11, args: []types.T{types.T_time, types.T_float32, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeSubRaw},
			{overloadId: 12, args: []types.T{types.T_time, types.T_float64, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeSubRaw},
			{overloadId: 13, args: []types.T{types.T_time, types.T_decimal64, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeSubRaw},
			{overloadId: 14, args: []types.T{types.T_time, types.T_decimal128, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeSubRaw},
			{overloadId: 15, args: []types.T{types.T_time, types.T_decimal256, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_time.ToType() }, eval: TimeSubRaw},
		},
	},

	// function `datediff`
	{
		functionId: DATEDIFF,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    incompleteDatediffTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_date, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInDateDiff,
			},
			{overloadId: 1, args: []types.T{types.T_varchar, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: stringDateDiff},
			{overloadId: 2, args: []types.T{types.T_varchar, types.T_date}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: stringDateDiff},
			{overloadId: 3, args: []types.T{types.T_date, types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: stringDateDiff},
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
				eval: DateToDay,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DatetimeToDay,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar},
				retType: func([]types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DateStringToDay,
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
					return types.T_int32.ToType()
				},
				eval: DayOfYear,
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
				eval:       FromUnixTimeInt64,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				retType:    fromUnixTimeReturnType,
				eval:       FromUnixTimeUint64,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64},
				retType:    fromUnixTimeReturnType,
				eval:       FromUnixTimeFloat64,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_decimal256},
				retType:    fromUnixTimeReturnType,
				eval:       FromUnixTimeDecimal256,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: FromUnixTimeInt64Format,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_uint64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: FromUnixTimeUint64Format,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_float64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: FromUnixTimeFloat64Format,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal256, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: FromUnixTimeDecimal256Format,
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
				eval: TimestampToHour,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DatetimeToHour,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				eval: TimeToHour,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				eval: StringToHour,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				eval: StringToHour,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				eval: StringToHour,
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
				eval: TimestampToMinute,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DatetimeToMinute,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: TimeToMinute,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: StringToMinute,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: StringToMinute,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: StringToMinute,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: builtInMoLogDate,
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
				eval: builtInPurgeLog,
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
				eval: builtInInternalGetAdminName,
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
				eval: MoFeatureRegistryUpsert,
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
				eval: MoFeatureLimitUpsert,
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
				eval: buildInMOCU,
			},
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: buildInMOCU,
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
				eval: buildInMOCUv1,
			},
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_float64.ToType()
				},
				eval: buildInMOCUv1,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: buildInM0ExplainPhy,
			},
			{
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: buildInM0ExplainPhy,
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
				eval: DateToMonth,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DatetimeToMonth,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DateStringToMonth,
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
				eval: TimeToSec,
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
				eval: DateToQuarter,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DatetimeToQuarter,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: TimestampToQuarter,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DateStringToQuarter,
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
				eval: TimestampToSecond,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DatetimeToSecond,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: TimeToSecond,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: StringToSecond,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: StringToSecond,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: StringToSecond,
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
				eval: DateToDayName,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: DatetimeToDayName,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: TimestampToDayName,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: DateStringToDayName,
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
				eval: DateToMonthName,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: DatetimeToMonthName,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: TimestampToMonthName,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: DateStringToMonthName,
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
				eval: DateToDay,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DatetimeToDay,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: TimestampToDay,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: DateStringToDay,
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
				eval: TimestampToMicrosecond,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: DatetimeToMicrosecond,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimeToMicrosecond,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: StringToMicrosecond,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: StringToMicrosecond,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: StringToMicrosecond,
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

				eval: builtInStrToDatetime,
			},

			{
				overloadId:           1,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},

				eval: builtInStrToDate,
			},

			{
				overloadId:           2,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_varchar, types.T_time},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 0, normalizeStrToDateScale(parameters[2].Scale))
				},

				eval: builtInStrToTime,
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
					return types.T_time.ToTypeWithScale(parameters[0].Scale)
				},
				eval: TimeToTime,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				eval: DateToTime,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(parameters[0].Scale)
				},
				eval: DatetimeToTime,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToType()
				},
				eval: Int64ToTime,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(min(max(parameters[0].Scale, 0), 6))
				},
				eval: Decimal128ToTime,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(6)
				},
				eval: DateStringToTime,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(6)
				},
				eval: DateStringToTime,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(6)
				},
				eval: DateStringToTime,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(6)
				},
				eval: DateStringToTime,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(parameters[0].Scale)
				},
				eval: TimestampToTime,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(min(max(parameters[0].Scale, 0), 6))
				},
				eval: Decimal256ToTime,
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
					scale := max(parameters[0].Scale, parameters[1].Scale)
					return types.T_time.ToTypeWithScale(scale)
				},
				eval: TimeDiff[types.Time],
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_time.ToTypeWithScale(max(parameters[0].Scale, parameters[1].Scale))
				},
				eval: TimeDiff[types.Datetime],
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 6, 6)
				},
				eval: TimeDiffString,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 6, 6)
				},
				eval: TimeDiffString,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varchar, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 6, 6)
				},
				eval: TimeDiffString,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 6, 6)
				},
				eval: TimeDiffString,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_text, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 6, 6)
				},
				eval: TimeDiffString,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_varchar, types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 6, 6)
				},
				eval: TimeDiffString,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_text, types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_time, 6, 6)
				},
				eval: TimeDiffString,
			},
		},
	},

	// function `timestamp`
	{
		functionId:       TIMESTAMP,
		class:            plan.Function_STRICT,
		layout:           STANDARD_FUNCTION,
		checkFn:          timestampPairTypeCheck,
		bindingOverloads: []int{6, 7, 8, 9, 10, 5},

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				eval: DateToTimestamp,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				eval: DatetimeToTimestamp,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				eval: TimestampToTimestamp,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				eval: DateStringToTimestamp,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				eval: DateStringToTimestamp,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_any, types.T_any},
				retType:    timestampPairReturnType,
				eval:       timestampWithTime,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_date},
				retType:    timestampPairReturnType,
				eval:       timestampAsDatetime,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_datetime},
				retType:    timestampPairReturnType,
				eval:       timestampAsDatetime,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_timestamp},
				retType:    timestampPairReturnType,
				eval:       timestampAsDatetime,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_varchar},
				retType:    timestampPairReturnType,
				eval:       timestampAsDatetime,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_char},
				retType:    timestampPairReturnType,
				eval:       timestampAsDatetime,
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
				eval: TimestampDiff,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_date, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffDate,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_timestamp, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffTimestamp,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffString,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_char, types.T_datetime, types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiff,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_char, types.T_date, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffDate,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_char, types.T_timestamp, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffTimestamp,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_char, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffString,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_varchar, types.T_date, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffDateString,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffStringDate,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_varchar, types.T_timestamp, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffTimestampDate,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_varchar, types.T_date, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampDiffDateTimestamp,
			},
		},
	},

	// function `to_days`
	{
		functionId: TO_DAYS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    incompleteToDaysTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInToDays,
			},
			{overloadId: 1, args: []types.T{types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: stringToDays},
		},
	},

	// function `from_days`
	{
		functionId:        FROM_DAYS,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: builtInFromDays,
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
				eval: GetFormat,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: GetFormat,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: GetFormat,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_char, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: GetFormat,
			},
		},
	},

	// function `to_seconds`
	{
		functionId: TO_SECONDS,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    incompleteToSecondsTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInToSeconds,
			},
			{overloadId: 1, args: []types.T{types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: stringToSeconds},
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInUnixTimestamp,
			},
			{
				overloadId:      1,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					if len(parameters) > 0 && parameters[0].Scale > 0 {
						return types.New(types.T_decimal128, 38, 6)
					}
					return types.T_int64.ToType()
				},
				eval: builtInUnixTimestampLegacy,
			},
			{
				overloadId:      2,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInUnixTimestampVarcharToInt64Legacy,
			},
			{
				overloadId:      3,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_decimal128, 38, 6)
				},
				eval: builtInUnixTimestampVarcharToDecimal128Legacy,
			},
			{
				overloadId:      4,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					if parameters[0].Scale > 0 {
						return types.New(types.T_decimal128, 38, 6)
					}
					return types.T_int64.ToType()
				},
				eval: builtInUnixTimestampDatetimeLegacy,
			},
			// IDs 0..4 belong to persisted expressions. New bindings use these
			// range-corrected overloads without changing old defaults on upgrade.
			{
				overloadId:      5,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					if len(parameters) > 0 && parameters[0].Scale > 0 {
						return types.New(types.T_decimal128, 38, 6)
					}
					return types.T_int64.ToType()
				},
				eval: builtInUnixTimestamp,
			},
			{
				overloadId:      6,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInUnixTimestampVarcharToInt64,
			},
			{
				overloadId:      7,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_decimal128, 38, 6)
				},
				eval: builtInUnixTimestampVarcharToDecimal128,
			},
			{
				overloadId:      8,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					if parameters[0].Scale > 0 {
						return types.New(types.T_decimal128, 38, 6)
					}
					return types.T_int64.ToType()
				},
				eval: builtInUnixTimestampDatetime,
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
				eval: UTCTimestamp,
			},
		},
	},

	// function `week`
	{
		functionId:        WEEK,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           incompleteWeekTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_date},
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: DateToWeek,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_datetime},
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: DatetimeToWeek,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_date, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: DateToWeek,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_datetime, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: DatetimeToWeek,
			},
			{overloadId: 4, args: []types.T{types.T_varchar}, realTimeRelated: true, retType: func([]types.Type) types.Type { return types.T_int32.ToType() }, eval: stringWeek},
			{overloadId: 5, args: []types.T{types.T_varchar, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int32.ToType() }, eval: stringWeek},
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
				eval: DateToWeekOfYear,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: DatetimeToWeekOfYear,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampToWeekOfYear,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: DateStringToWeekOfYear,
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
				eval: DateToWeekday,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: DatetimeToWeekday,
			},
		},
	},

	// function `dayofweek`
	{
		functionId: DAYOFWEEK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    incompleteDayofweekTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: DateToDayOfWeek,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: DatetimeToDayOfWeek,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: TimestampToDayOfWeek,
			},
			{overloadId: 3, args: []types.T{types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: stringDayOfWeek},
		},
	},

	// function `yearweek`
	{
		functionId:        YEARWEEK,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekDate,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_date, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekDate,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekDatetime,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_datetime, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekDatetime,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekTimestamp,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_timestamp, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekTimestamp,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekString,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekString,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekString,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_char, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekString,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekString,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_text, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: YearWeekString,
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
				eval: DateToYear,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: DatetimeToYear,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: DateStringToYear,
			},
		},
	},

	// XML errors/warnings belong to execution, including literal-only queries.
	{
		functionId: EXTRACTVALUE, class: plan.Function_STRICT, layout: STANDARD_FUNCTION,
		checkFn: xmlFunctionCheck,
		Overloads: []overload{{overloadId: 0, args: []types.T{types.T_varchar, types.T_varchar},
			volatile: true, executionStable: true, retType: xmlFunctionReturnType, eval: ExtractValue}},
	},
	{
		functionId: UPDATEXML, class: plan.Function_STRICT, layout: STANDARD_FUNCTION,
		checkFn: xmlFunctionCheck,
		Overloads: []overload{{overloadId: 0, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			volatile: true, executionStable: true, retType: xmlFunctionReturnType, eval: UpdateXML}},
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
				eval: DateTrunc,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_date},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: DateTruncDate,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_timestamp},
				retType: func(parameters []types.Type) types.Type {
					return types.T_timestamp.ToType()
				},
				eval: DateTruncTimestamp,
			},
		},
	},
}

func makeTimeReturnType(parameters []types.Type) types.Type {
	scale := parameters[2].Scale
	if parameters[2].Oid == types.T_float32 || parameters[2].Oid == types.T_float64 || scale < 0 {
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

const secToTimeTemporalFloatOverload = 4

func secToTimeReturnType(parameters []types.Type) types.Type {
	scale := parameters[0].Scale
	switch parameters[0].Oid {
	case types.T_int64, types.T_uint64:
		scale = 0
	case types.T_float32, types.T_float64:
		scale = 6
	default:
		if scale < 0 {
			scale = 6
		} else if scale > 6 {
			scale = 6
		}
	}
	return types.T_time.ToTypeWithScale(scale)
}

func secToTimeTemporalReturnType(parameters []types.Type) types.Type {
	scale := parameters[0].Scale
	if scale < 0 {
		scale = 6
	} else if scale > 6 {
		scale = 6
	}
	return types.T_time.ToTypeWithScale(scale)
}

func secToTimeCheck(overloads []overload, inputs []types.Type) checkResult {
	if len(inputs) != 1 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}
	if isTemporalContextSource(inputs[0].Oid) {
		matched := temporalNumericTypeMatch(overloads, inputs)
		if matched.status == succeedWithCast && matched.idx == 2 {
			// The temporal conversion retains its source scale. Keep the
			// ordinary FLOAT64 overload's scale-6 metadata unchanged.
			matched.idx = secToTimeTemporalFloatOverload
		}
		return matched
	}
	if !isMakeTimeTextType(inputs[0].Oid) && !inputs[0].Oid.IsDecimal() {
		return fixedTypeMatch(overloads, inputs)
	}

	status, _ := tryToMatch(inputs, []types.T{types.T_varchar})
	if status == matchFailed {
		return fixedTypeMatch(overloads, inputs)
	}
	for i, ov := range overloads {
		if len(ov.args) != 1 || ov.args[0] != types.T_varchar {
			continue
		}
		target := types.T_varchar.ToType()
		if inputs[0].Oid.IsDecimal() {
			target.Scale = inputs[0].Scale
		} else {
			target.Scale = -1
		}
		return newCheckResultWithCast(i, []types.Type{target})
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
				eval: AddFaultPoint,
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
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: DisableFaultInjection,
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
				overloadId: 0,
				args:       []types.T{},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: EnableFaultInjection,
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
				eval: FaultInject,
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
				eval: moLogtailAppliedTime,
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
				eval: MoCtl,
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
				eval: MoEnableMemUsageDetail,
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
				eval: MoDisableMemUsageDetail,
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
				eval: RemoveFaultPoint,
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
				eval: Sleep[uint64],
			},
			{
				overloadId:      0,
				args:            []types.T{types.T_float64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameter []types.Type) types.Type {
					return types.T_uint8.ToType()
				},
				eval: Sleep[float64],
			},
		},
	},
	// function `get_lock`
	{
		functionId: GET_LOCK,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    userLevelLockTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar, types.T_float64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: GetLock,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_decimal64},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: GetLock,
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_varchar, types.T_decimal128},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: GetLock,
			},
			{
				overloadId:      3,
				args:            []types.T{types.T_varchar, types.T_decimal256},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: GetLock,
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
				eval: ReleaseLock,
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
				eval: IsFreeLock,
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
				eval: IsUsedLock,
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
				eval: ReleaseAllLocks,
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
				eval: TriggerFaultPoint,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_datetime.ToTypeWithScale(parameters[0].Scale)
					if typ.Scale > 0 {
						typ.Width = typ.Scale
					}
					return typ
				},
				eval: Truncate,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_timestamp, types.T_int64, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					typ := types.T_timestamp.ToTypeWithScale(parameters[0].Scale)
					if typ.Scale > 0 {
						typ.Width = typ.Scale
					}
					return typ
				},
				eval: TruncateTimestamp,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: Divisor,
			},
		},
	},

	// function `LAST_DAY`
	{
		functionId: LAST_DAY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    lastDayTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: LastDay,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_date.ToType()
				},
				eval: LastDay,
			},
			{overloadId: 2, args: []types.T{types.T_date},
				retType: func([]types.Type) types.Type { return types.T_date.ToType() },
				eval:    LastDay},
			{overloadId: 3, args: []types.T{types.T_datetime},
				retType: func([]types.Type) types.Type { return types.T_date.ToType() },
				eval:    LastDay},
		},
	},

	// function `MAKEDATE`
	{
		functionId:        MAKEDATE,
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}, {position: 1, target: types.T_int64}},
		bindingOverloads:  []int{2},
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar},
				retType:    func([]types.Type) types.Type { return types.T_varchar.ToType() },
				eval:       MakeDateString,
			},
			{
				overloadId: MakeDateIntegerOverload,
				args:       []types.T{types.T_int64, types.T_int64},
				retType:    func([]types.Type) types.Type { return types.T_varchar.ToType() },
				eval:       makeDateInteger,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64, types.T_int64},
				retType:    func([]types.Type) types.Type { return types.T_date.ToType() },
				eval:       makeDateIntegerDate,
			},
		},
	},

	// function `MAKETIME`
	{
		functionId:        MAKETIME,
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           makeTimeIntegerCheck,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}, {position: 1, target: types.T_int64}},
		bindingOverloads:  []int{0, 36, 37, 38},
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64, types.T_int64, types.T_int64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_uint64, types.T_uint64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64, types.T_float64, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int32, types.T_int32, types.T_int32},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_uint32, types.T_uint32, types.T_uint32},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_varchar, types.T_float64, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_float64, types.T_varchar, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_float64, types.T_float64, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_varchar, types.T_float64, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_float64, types.T_varchar, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_decimal128, types.T_float64, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_decimal128, types.T_varchar, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_decimal128, types.T_decimal128, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 15,
				args:       []types.T{types.T_decimal128, types.T_float64, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 16,
				args:       []types.T{types.T_decimal128, types.T_varchar, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 17,
				args:       []types.T{types.T_decimal128, types.T_decimal128, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 18,
				args:       []types.T{types.T_float64, types.T_decimal128, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 19,
				args:       []types.T{types.T_varchar, types.T_decimal128, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 20,
				args:       []types.T{types.T_float64, types.T_decimal128, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 21,
				args:       []types.T{types.T_varchar, types.T_decimal128, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 22,
				args:       []types.T{types.T_decimal256, types.T_float64, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 23,
				args:       []types.T{types.T_decimal256, types.T_varchar, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 24,
				args:       []types.T{types.T_decimal256, types.T_decimal128, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 25,
				args:       []types.T{types.T_decimal256, types.T_decimal256, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 26,
				args:       []types.T{types.T_decimal256, types.T_float64, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 27,
				args:       []types.T{types.T_decimal256, types.T_varchar, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 28,
				args:       []types.T{types.T_decimal256, types.T_decimal128, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 29,
				args:       []types.T{types.T_decimal256, types.T_decimal256, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 30,
				args:       []types.T{types.T_float64, types.T_decimal256, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 31,
				args:       []types.T{types.T_varchar, types.T_decimal256, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 32,
				args:       []types.T{types.T_decimal128, types.T_decimal256, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 33,
				args:       []types.T{types.T_float64, types.T_decimal256, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 34,
				args:       []types.T{types.T_varchar, types.T_decimal256, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: 35,
				args:       []types.T{types.T_decimal128, types.T_decimal256, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: MakeTimeIntegerFloatOverload,
				args:       []types.T{types.T_int64, types.T_int64, types.T_float64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: MakeTimeIntegerExactOverload,
				args:       []types.T{types.T_int64, types.T_int64, types.T_varchar},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
			{
				overloadId: MakeTimeIntegerUnsignedOverload,
				args:       []types.T{types.T_int64, types.T_int64, types.T_uint64},
				retType:    makeTimeReturnType,
				eval:       MakeTime,
			},
		},
	},

	// function `period_add`
	{
		functionId:        PERIOD_ADD,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}, {position: 1, target: types.T_int64}},
		bindingOverloads:  []int{0},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodAdd,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodAdd,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64, types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodAdd,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64, types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodAdd,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodAdd,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodAdd,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodAdd,
			},
		},
	},

	// function `period_diff`
	{
		functionId:        PERIOD_DIFF,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}, {position: 1, target: types.T_int64}},
		bindingOverloads:  []int{0},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodDiff,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodDiff,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64, types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodDiff,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_uint64, types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodDiff,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodDiff,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_int64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodDiff,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_float64, types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: PeriodDiff,
			},
		},
	},

	// function `sec_to_time`
	{
		functionId: SEC_TO_TIME,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    secToTimeCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_int64},
				retType:    secToTimeReturnType,
				eval:       SecToTime,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				retType:    secToTimeReturnType,
				eval:       SecToTime,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_float64},
				retType:    secToTimeReturnType,
				eval:       SecToTime,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar},
				retType:    secToTimeReturnType,
				eval:       SecToTime,
			},
			{
				overloadId: secToTimeTemporalFloatOverload,
				args:       []types.T{types.T_float64},
				retType:    secToTimeTemporalReturnType,
				eval:       SecToTime,
			},
		},
	},
}

func fkIgnoreCheckBuiltin(id int) FuncNew {
	return FuncNew{
		functionId: id,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId:      0,
			args:            []types.T{types.T_bool},
			volatile:        true,
			executionStable: true,
			retType: func([]types.Type) types.Type {
				return types.T_bool.ToType()
			},
			eval: fkIgnoreCheck,
		}},
	}
}

var supportedOthersBuiltIns = []FuncNew{
	{functionId: TO_CALENDAR_INTERVAL, class: plan.Function_STRICT,
		layout: STANDARD_FUNCTION, checkFn: fixedTypeMatch, Overloads: calendarIntervalOverloads()},
	{
		functionId: TIMESTAMPADD_SECOND_INTERVAL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: TimestampAddSecondInterval},
			{overloadId: 1, args: []types.T{types.T_char}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: TimestampAddSecondInterval},
			{overloadId: 2, args: []types.T{types.T_text}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: TimestampAddSecondInterval},
			{overloadId: 3, args: []types.T{types.T_float32}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: TimestampAddSecondInterval},
			{overloadId: 4, args: []types.T{types.T_float64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: TimestampAddSecondInterval},
			{overloadId: 5, args: []types.T{types.T_decimal64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: TimestampAddSecondInterval},
			{overloadId: 6, args: []types.T{types.T_decimal128}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: TimestampAddSecondInterval},
			{overloadId: 7, args: []types.T{types.T_decimal256}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: TimestampAddSecondInterval},
		},
	},
	{
		functionId: TO_INTERVAL_MICROSECOND,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{overloadId: 0, args: []types.T{types.T_varchar, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: ToIntervalMicrosecond},
			{overloadId: 1, args: []types.T{types.T_char, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: ToIntervalMicrosecond},
			{overloadId: 2, args: []types.T{types.T_text, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: ToIntervalMicrosecond},
			{overloadId: 3, args: []types.T{types.T_float32, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: ToIntervalMicrosecond},
			{overloadId: 4, args: []types.T{types.T_float64, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: ToIntervalMicrosecond},
			{overloadId: 5, args: []types.T{types.T_decimal64, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: ToIntervalMicrosecond},
			{overloadId: 6, args: []types.T{types.T_decimal128, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: ToIntervalMicrosecond},
			{overloadId: 7, args: []types.T{types.T_decimal256, types.T_int64}, retType: func([]types.Type) types.Type { return types.T_int64.ToType() }, eval: ToIntervalMicrosecond},
		},
	},
	// Internal helper used by the interval binder for dynamic string values.
	{
		functionId: TO_INTERVAL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       ToInterval,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       ToInterval,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text, types.T_int64},
				retType:    func(parameters []types.Type) types.Type { return types.T_int64.ToType() },
				eval:       ToInterval,
			},
		},
	},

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
				eval: BuildVersion,
			},
		},
	},

	// function `charset`
	{
		functionId: CHARSET,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    charsetAndCollationTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_any},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: Charset,
			},
		},
	},

	// function `collation`
	{
		functionId: COLLATION,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    charsetAndCollationTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_any},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: Collation,
			},
		},
	},

	// IP conversion and classification functions depend only on their operands.
	// Keep every overload foldable so they can be used in generated columns.
	// function `inet6_aton`
	{
		functionId: INET6_ATON,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return fixedBinaryResultType(16)
				},
				eval: Inet6Aton,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return fixedBinaryResultType(16)
				},
				eval: Inet6Aton,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return fixedBinaryResultType(16)
				},
				eval: Inet6Aton,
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
				overloadId: 0,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return inet6NtoaReturnType(parameters)
				},
				eval: Inet6Ntoa,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_binary},
				retType: func(parameters []types.Type) types.Type {
					return inet6NtoaReturnType(parameters)
				},
				eval: Inet6Ntoa,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return inet6NtoaReturnType(parameters)
				},
				eval: Inet6Ntoa,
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
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: InetAton,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: InetAton,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: InetAton,
			},
		},
	},

	// function `inet_ntoa`
	{
		functionId: INET_NTOA,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    inetNtoaTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uint64},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint32},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_int32},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_float64},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 5,
				args:       []types.T{types.T_float32},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 6,
				args:       []types.T{types.T_decimal64},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 7,
				args:       []types.T{types.T_decimal128},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 8,
				args:       []types.T{types.T_decimal256},
				retType: func(parameters []types.Type) types.Type {
					return inetNtoaReturnType(parameters)
				},
				eval: InetNtoa,
			},
			{
				overloadId: 9,
				args:       []types.T{types.T_any},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 10,
				args:       []types.T{types.T_bool},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 11,
				args:       []types.T{types.T_date},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 12,
				args:       []types.T{types.T_datetime},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 13,
				args:       []types.T{types.T_timestamp},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 14,
				args:       []types.T{types.T_time},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 15,
				args:       []types.T{types.T_json},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 16,
				args:       []types.T{types.T_char},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 17,
				args:       []types.T{types.T_varchar},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 18,
				args:       []types.T{types.T_text},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 19,
				args:       []types.T{types.T_binary},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 20,
				args:       []types.T{types.T_varbinary},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 21,
				args:       []types.T{types.T_blob},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
			},
			{
				overloadId: 22,
				args:       []types.T{types.T_year},
				retType:    inetNtoaReturnType,
				eval:       InetNtoaDynamic,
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
				eval: builtInInterval,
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
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4,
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
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv6,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv6,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv6,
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
				overloadId: 0,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4Compat,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_binary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4Compat,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4Compat,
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
				overloadId: 0,
				args:       []types.T{types.T_varbinary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4Mapped,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_binary},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4Mapped,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_blob},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int32.ToType()
				},
				eval: IsIPv4Mapped,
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
				eval: ConnectionID,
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
				eval: builtInCurrentAccountID,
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
				eval: builtInCurrentAccountName,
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
				eval: builtInCurrentRole,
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
				overloadId:      0,
				args:            []types.T{},
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint32.ToType()
				},
				eval: builtInCurrentRoleID,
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
				eval: builtInCurrentUserID,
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
				eval: builtInCurrentRoleName,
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
				eval: builtInCurrentUserName,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: builtInDatabase,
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
				overloadId:      0,
				args:            []types.T{},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: FoundRows,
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
				eval: GitVersion,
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
				eval: builtInHash,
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
				eval: builtInHashPartition,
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
				eval: builtInNameConst,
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
				eval: ICULIBVersion,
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
				retType:    iffReturnType,
				eval:       iffFn,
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
				eval: builtInInternalAutoIncrement,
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
				eval: builtInIsLegacyTemporaryTable,
			},
		},
	},

	// Classify catalog rows for metadata listings without resolving a relation.
	{
		functionId: MO_IS_PHYSICAL_INDEX,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: builtInIsPhysicalIndex,
			},
		},
	},

	// function `mo_view_definition`
	// Used only by information_schema.VIEWS to provide a parser-aware read path
	// for legacy ViewData rows that predate the frozen definition field.
	{
		functionId: MO_VIEW_DEFINITION,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: builtInViewDefinition,
			},
		},
	},

	// function `mo_view_check_option`
	// Shares the parser-aware legacy read path with mo_view_definition so the
	// separate information_schema column remains consistent with its SELECT.
	{
		functionId: MO_VIEW_CHECK_OPTION,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: builtInViewCheckOption,
			},
		},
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalIndexSubPart,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalCharLength,
			},
			// Declared ENUM/SET labels derive the label-aware character
			// metadata of information_schema.COLUMNS.
			{
				overloadId:      1,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalCharLength,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalCharSize,
			},
			// Declared ENUM/SET labels derive the label-aware octet metadata
			// of information_schema.COLUMNS.
			{
				overloadId:      1,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalCharSize,
			},
		},
	},

	// Protocol 118 metadata consumer for the persistent table-default pair.
	{
		functionId: INTERNAL_TABLE_COLLATION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar},
			retType:         func([]types.Type) types.Type { return types.New(types.T_varchar, 64, 0) },
			eval:            builtInInternalTableCollation,
		}},
	},

	// function `internal_column_character_set`
	{
		functionId: INTERNAL_COLUMN_CHARACTER_SET,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalCharacterSet,
			},
		},
	},

	{
		functionId:  TEMPORAL_DATETIME_BOUND,
		runtimeOnly: true,
		class:       plan.Function_INTERNAL | plan.Function_PRODUCE_NO_NULL | plan.Function_ZONEMAPPABLE,
		layout:      STANDARD_FUNCTION,
		checkFn:     fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0, args: []types.T{types.T_timestamp, types.T_int32, types.T_int32, types.T_int32},
			executionStable: true, realTimeRelated: true,
			retType: func([]types.Type) types.Type { return types.T_datetime.ToType() },
			eval:    temporalDatetimeBound,
		}},
	},
	{
		functionId:  TEMPORAL_TIMESTAMP_BOUND,
		runtimeOnly: true,
		class:       plan.Function_INTERNAL | plan.Function_PRODUCE_NO_NULL | plan.Function_ZONEMAPPABLE,
		layout:      STANDARD_FUNCTION,
		checkFn:     fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0, args: []types.T{types.T_datetime, types.T_int32, types.T_int32, types.T_int32},
			executionStable: true, realTimeRelated: true,
			retType: func([]types.Type) types.Type { return types.T_timestamp.ToType() },
			eval:    temporalTimestampBound,
		}},
	},

	// function `internal_datetime_scale`
	{
		functionId: INTERNAL_DATETIME_SCALE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalDatetimeScale,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalNumericPrecision,
			},
			// Declared ENUM/SET labels suppress SET's bitmap backing-store
			// numeric identity.
			{
				overloadId:      1,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalNumericPrecision,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalNumericScale,
			},
			// Declared ENUM/SET labels suppress SET's bitmap backing-store
			// numeric identity.
			{
				overloadId:      1,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: builtInInternalNumericScale,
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
				overloadId:      0,
				args:            []types.T{},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				realTimeRelated: true,
				eval:            LastInsertID,
			},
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
				eval:            builtInLastKafkaMessageID,
			},
		},
	},

	// function `last_query_id`, `last_uuid`
	{
		functionId:        LAST_QUERY_ID,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: LastQueryIDWithoutParam,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: LastQueryID,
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
				eval: LoadFile,
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: LoadFile,
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_datalink},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: LoadFileDatalink,
			},
		},
	},

	// function `unzip_file`
	{
		functionId: UNZIP_FILE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				volatile:   true,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: unzipFile(openUnzipFilePath)}
				},
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: unzipFile(openUnzipFilePath)}
				},
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_datalink},
				retType: func(parameters []types.Type) types.Type {
					return types.T_blob.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: unzipFile(openUnzipFileDatalink)}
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
			eval:    CheckAsyncDatalinkSource,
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
				eval: LoadText,
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: LoadText,
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_datalink},
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: LoadText,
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
				eval: WriteFileDatalink,
			},
			{
				overloadId: 1,
				volatile:   true,
				args:       []types.T{types.T_datalink, types.T_char},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: WriteFileDatalink,
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_datalink, types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: WriteFileDatalink,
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
				eval: MoMemUsage,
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
				eval: MoMemory,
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
				eval: MoCPU,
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
				eval: MoCPUDump,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_uint8},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: builtInMoShowVisibleBin,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: builtInMoShowVisibleBinEnum,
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
				overloadId:      0,
				volatile:        true,
				executionStable: true,
				args:            []types.T{types.T_varchar, types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: builtInMoShowColUnique,
			},
		},
	},

	{
		functionId: ENUM_GENERAL_CI_KEY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType:    func([]types.Type) types.Type { return types.T_varbinary.ToType() },
			eval:       enumGeneralCIKey,
		}},
	},
	{
		functionId: ENUM_GENERAL_CI_COMPARE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    func([]types.Type) types.Type { return types.T_int64.ToType() },
			eval:       enumGeneralCICompare,
		}},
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: CastIndexToValue,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_enum, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func([]types.Type) types.Type { return types.T_varchar.ToType() },
				eval:            castTaggedEnumIndexToValue,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_enum.ToType()
				},
				eval: CastValueToIndex,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func([]types.Type) types.Type { return types.T_enum.ToType() },
				eval:            castTaggedEnumValueToIndex,
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func([]types.Type) types.Type { return types.T_enum.ToType() },
				eval:            castCollatedEnumValueToIndex,
			},
			{
				overloadId: 3,
				args: []types.T{types.T_varchar, types.T_enum, types.T_int64, types.T_int64,
					types.T_varchar, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func([]types.Type) types.Type { return types.T_enum.ToType() },
				eval:            castEnumToEnum,
			},
			{
				overloadId:      4,
				args:            []types.T{types.T_varchar, types.T_enum, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func([]types.Type) types.Type { return types.T_enum.ToType() },
				eval:            validateEnumOrdinal,
			},
		},
	},

	// A released 4.2 expression can carry this exact overload.
	{
		functionId: ENUM_DISPLAY_TO_INDEX,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         func(parameters []types.Type) types.Type { return types.T_enum.ToType() },
			eval:            EnumDisplayToIndex,
		}},
	},

	// function `mo_enum_ignore_fill` (plan-internal, no SQL name)
	{
		functionId: MO_ENUM_IGNORE_FILL,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_enum, types.T_enum},
				retType:    func([]types.Type) types.Type { return types.T_enum.ToType() },
				eval:       enumIgnoreFill,
			},
		},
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_enum.ToType()
				},
				eval: CastIndexValueToIndex,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_uint16, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func([]types.Type) types.Type { return types.T_enum.ToType() },
				eval:            castTaggedEnumIndexValueToIndex,
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_varchar, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func(parameters []types.Type) types.Type { return types.T_enum.ToType() },
				eval:            castIntegerToEnum[int64],
			},

			{
				overloadId:      3,
				args:            []types.T{types.T_varchar, types.T_uint64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func(parameters []types.Type) types.Type { return types.T_enum.ToType() },
				eval:            castIntegerToEnum[uint64],
			},
			{
				overloadId:      4,
				args:            []types.T{types.T_varchar, types.T_int64, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func([]types.Type) types.Type { return types.T_enum.ToType() },
				eval:            castTaggedIntegerToEnum[int64],
			},
			{
				overloadId:      5,
				args:            []types.T{types.T_varchar, types.T_uint64, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func([]types.Type) types.Type { return types.T_enum.ToType() },
				eval:            castTaggedIntegerToEnum[uint64],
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: CastSetIndexToValue,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: CastSetValueToIndex,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: CastSetIndexValueToIndex,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
				eval:            castIntegerToSet[int64],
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry.ToType()
				},
				eval: CastGeometryToSubtype,
			},
			{
				// GEOMETRY32 source (e.g. inserting st_point32(...) into a
				// point32 subtype column). The eval re-encodes float32 WKB via the
				// "32:" prefix the binder adds to the subtype metadata.
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_geometry32},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_geometry32.ToType()
				},
				eval: CastGeometryToSubtype,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_json.ToType()
				},
				eval: CastJsonToArray,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: CastNanoToTimestamp,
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
				eval: CastRangeValueUnit,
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
				eval: MoTableRows,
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
				eval: MoTableSize,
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
				eval: MoTableColMax,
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
				eval: MoTableColMin,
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
				eval: RolesGraphml,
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
				executionStable: true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_int64.ToType()
				},
				eval: RowCount,
			},
		},
	},

	// sequence related functions
	// function `nextval`
	{
		functionId: NEXTVAL,
		class:      plan.Function_STRICT,
		layout:     UNKNOW_KIND_FUNCTION,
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
				eval: Nextval,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: Nextval,
			},
		},
	},
	// function `setval`
	{
		functionId: SETVAL,
		class:      plan.Function_STRICT,
		layout:     UNKNOW_KIND_FUNCTION,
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
				eval: Setval,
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
				eval: Setval,
			},
			{
				overloadId: 2,
				args: []types.T{
					types.T_varchar,
					types.T_varchar,
					types.T_bool,
					types.T_varchar,
				},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: Setval,
			},
		},
	},
	// function `currval`
	{
		functionId: CURRVAL,
		class:      plan.Function_STRICT,
		layout:     UNKNOW_KIND_FUNCTION,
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
				eval: Currval,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: Currval,
			},
		},
	},
	// function lastval
	{
		functionId: LASTVAL,
		class:      plan.Function_STRICT,
		layout:     UNKNOW_KIND_FUNCTION,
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
				eval: Lastval,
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
				overloadId:      0,
				args:            []types.T{},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_varchar.ToType()
				},
				eval: User,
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
				eval: builtInEsqlTvfConnect,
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
				eval: builtInSqlTvfConnect,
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
				eval: builtInEsqlTvfDisconnect,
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
				eval: builtInSqlTvfDisconnect,
			},
		},
	},
	// function `uuid_short`
	{
		functionId: UUID_SHORT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0,
			volatile:   true,
			retType:    func(parameters []types.Type) types.Type { return types.T_uint64.ToType() },
			eval:       builtInUUIDShort,
		}},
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
				eval: builtInUUID,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uuid.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: makeBuiltInUUIDBoundary(7)}
				},
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uuid.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: makeBuiltInUUIDShifted(7)}
				},
			},
		},
	},

	// function `uuid_v1`
	{
		functionId: UUID_V1,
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
				eval: builtInUUIDV1,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uuid.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: makeBuiltInUUIDBoundary(1)}
				},
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uuid.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: makeBuiltInUUIDShifted(1)}
				},
			},
		},
	},

	// function `uuid_v4`
	{
		functionId: UUID_V4,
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
				eval: builtInUUIDV4,
			},
		},
	},

	// function `uuid_v6`
	{
		functionId: UUID_V6,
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
				eval: builtInUUIDV6,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uuid.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: makeBuiltInUUIDBoundary(6)}
				},
			},
			{
				overloadId: 2,
				volatile:   true,
				args:       []types.T{types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return types.T_uuid.ToType()
				},
				newOp: func() Execution {
					return Execution{Eval: makeBuiltInUUIDShifted(6)}
				},
			},
		},
	},

	// function `uuid_extract_version`
	{
		functionId: UUID_EXTRACT_VERSION,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uuid},
				retType: func(parameters []types.Type) types.Type {
					return types.T_int16.ToType()
				},
				eval: builtInUUIDExtractVersion,
			},
		},
	},

	// function `uuid_extract_timestamp`
	{
		functionId: UUID_EXTRACT_TIMESTAMP,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_uuid},
				retType: func(parameters []types.Type) types.Type {
					return types.New(types.T_timestamp, 6, 6)
				},
				eval: builtInUUIDExtractTimestamp,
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
				eval: builtInIsUUID,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_text},
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: builtInIsUUID,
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
					return fixedBinaryResultType(16)
				},
				eval: builtInUUIDToBin,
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
				eval: builtInBinToUUID,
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
				eval: Values,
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
				eval: Version,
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
				eval: func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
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
				},
			},
			{
				overloadId: 1,
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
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
								return moerr.NewInternalError(proc.Ctx, fmt.Sprintf("column '%s' cannot be null", string(col)))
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
								return moerr.NewInternalError(proc.Ctx, fmt.Sprintf("column '%s' cannot be null", string(col)))
							}
							res.AppendMustValue(true)
						}
					}
					return nil
				},
			},
			{
				overloadId: 2,
				retType: func(parameters []types.Type) types.Type {
					return types.T_bool.ToType()
				},
				eval: func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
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
							if errType == "unsupported_dml" {
								return moerr.NewUnsupportedDML(proc.Ctx, "%s", errMsg)
							}
							if errType == "odku_pk_mutation" {
								return moerr.NewUnsupportedDML(proc.Ctx, "update primary key on duplicate")
							}
							if errType == "fk_no_referenced_row" {
								return moerr.NewErrFKNoReferencedRow2(proc.Ctx)
							}
							if errType == "fk_row_is_referenced" {
								return moerr.NewErrFKRowIsReferenced(proc.Ctx)
							}
							if errType == "fk_ambiguous_parent_mapping" {
								return moerr.NewNotSupported(proc.Ctx, errMsg)
							}
							return moerr.NewInternalError(proc.Ctx, errMsg)
						}
						res.AppendMustValue(true)
					}
					return nil
				},
			},
		},
	},

	fkIgnoreCheckBuiltin(LOAD_FK_IGNORE_CHECK),
	fkIgnoreCheckBuiltin(FK_IGNORE_CHECK),

	{
		functionId: STATEMENT_DIGEST_TEXT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStringConsumerUnaryFixedTypeMatch,
		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: StatementDigestText,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_text},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: StatementDigestText,
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_blob},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: StatementDigestText,
			},
			{
				overloadId:      3,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: StatementDigestTextUndisclosed,
			},
			{
				overloadId:      4,
				args:            []types.T{types.T_text},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: StatementDigestTextUndisclosed,
			},
			{
				overloadId:      5,
				args:            []types.T{types.T_blob},
				volatile:        true,
				executionStable: true,
				retType: func(parameters []types.Type) types.Type {
					return types.T_text.ToType()
				},
				eval: StatementDigestTextUndisclosed,
			},
		},
	},

	{
		functionId: STATEMENT_DIGEST,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStringConsumerUnaryFixedTypeMatch,
		Overloads: []overload{
			{
				overloadId:      0,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				executionStable: true,
				retType:         func([]types.Type) types.Type { return types.New(types.T_varchar, 64, 0) },
				eval:            StatementDigest,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_text},
				volatile:        true,
				executionStable: true,
				retType:         func([]types.Type) types.Type { return types.New(types.T_varchar, 64, 0) },
				eval:            StatementDigest,
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_blob},
				volatile:        true,
				executionStable: true,
				retType:         func([]types.Type) types.Type { return types.New(types.T_varchar, 64, 0) },
				eval:            StatementDigest,
			},
			{
				overloadId:      3,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				executionStable: true,
				retType:         func([]types.Type) types.Type { return types.New(types.T_varchar, 64, 0) },
				eval:            StatementDigestUndisclosed,
			},
			{
				overloadId:      4,
				args:            []types.T{types.T_text},
				volatile:        true,
				executionStable: true,
				retType:         func([]types.Type) types.Type { return types.New(types.T_varchar, 64, 0) },
				eval:            StatementDigestUndisclosed,
			},
			{
				overloadId:      5,
				args:            []types.T{types.T_blob},
				volatile:        true,
				executionStable: true,
				retType:         func([]types.Type) types.Type { return types.New(types.T_varchar, 64, 0) },
				eval:            StatementDigestUndisclosed,
			},
		},
	},

	{
		functionId: MO_ASSERT_SNAPSHOT_AFTER,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_text},
			volatile:   true,
			retType: func([]types.Type) types.Type {
				return types.T_bool.ToType()
			},
			eval: moAssertSnapshotAfter,
		}},
	},

	// function `_check_constraint_assert`
	{
		functionId: CHECK_CONSTRAINT_ASSERT,
		class:      plan.Function_INTERNAL | plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_bool, types.T_varchar},
			// This function has a per-row diagnostic side effect in INSERT
			// IGNORE. Folding a constant result would evaluate it once and lose
			// one warning for every additional input row.
			volatile:        true,
			executionStable: true,
			retType: func(parameters []types.Type) types.Type {
				return types.T_bool.ToType()
			},
			eval: func(
				parameters []*vector.Vector,
				result vector.FunctionResultWrapper,
				proc *process.Process,
				length int,
			) error {
				flags, message := parameters[0], parameters[1]
				if message.IsNull(0) {
					return moerr.NewInternalError(
						proc.Ctx,
						"the CHECK constraint error message should not be null",
					)
				}
				res := vector.MustFunctionResult[bool](result)
				var errMsg string
				var warnings process.WarningAccumulator
				for i := range length {
					// A SQL CHECK accepts TRUE and UNKNOWN.
					ok := flags.IsNull(uint64(i)) || vector.GetFixedAtNoTypeCheck[bool](flags, i)
					if !ok {
						if warnings.Total == 0 {
							// The diagnostic can outlive the input vector.
							errMsg = string(message.GetBytesAt(0))
							if !statementIgnore(proc) {
								return moerr.NewConstraintViolation(proc.Ctx, errMsg)
							}
							warnings.SetWarningRetentionForProcess(proc)
							defer warnings.Reset()
						}
						warnings.Add(moerr.ER_CHECK_CONSTRAINT_VIOLATED, errMsg)
					}
					res.AppendMustValue(ok)
				}
				if warnings.Total != 0 {
					warnings.Flush(proc)
				}
				return nil
			},
		}},
	},

	{
		functionId: NOT_NULL_ASSERT,
		class:      plan.Function_INTERNAL | plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn: func(_ []overload, inputs []types.Type) checkResult {
			if len(inputs) == 2 && inputs[1].Oid == types.T_varchar {
				return newCheckResultWithSuccess(0)
			}
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		},
		Overloads: []overload{{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			retType: func([]types.Type) types.Type {
				return types.T_bool.ToType()
			},
			eval: func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
				input, column := parameters[0], parameters[1]
				res := vector.MustFunctionResult[bool](result)
				if length > 0 && input.HasNull() {
					if column.IsNull(0) {
						return moerr.NewInternalError(proc.Ctx, "the NOT NULL constraint column name should not be null")
					}
					err := moerr.NewBadNullError(proc.Ctx, string(column.GetBytesAt(0)))
					if !statementIgnore(proc) {
						return err
					}
					// Preserve the assertion's filter result and one warning
					// per rejected row when the statement uses IGNORE.
					var warnings process.WarningAccumulator
					warnings.SetWarningRetentionForProcess(proc)
					defer warnings.Reset()
					for i := range length {
						ok := !input.IsNull(uint64(i))
						if !ok {
							warnings.Add(err.MySQLCode(), err.Error())
						}
						res.AppendMustValue(ok)
					}
					warnings.Flush(proc)
					return nil
				}
				for range length {
					res.AppendMustValue(true)
				}
				return nil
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
				eval: func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
					isEmpty := parameters[0].Length() == 0
					res := vector.MustFunctionResult[bool](result)
					for i := uint64(0); i < uint64(length); i++ {
						res.AppendMustValue(isEmpty)
					}
					return nil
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
				eval: func(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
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
				},
			},
		},
	},

	// function `python_user_defined_function`
	{
		functionId: PYTHON_UDF,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    checkPythonUdf,
		Overloads: []overload{
			{
				overloadId: 0,
				retType:    pythonUdfRetType,
				// A Python routine is user code.  It may observe invocation
				// context or maintain process-local state, so planning must never
				// execute it once and broadcast the result to all rows.
				volatile: true,
				eval:     rejectPythonJSONPlan,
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
				eval: BitmapBitPosition,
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
				eval: BitmapBucketNumber,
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
				eval: BitmapCount,
			},
		},
	},

	// function `HLL_CARDINALITY`
	{
		functionId: HLL_CARDINALITY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn: func(overloads []overload, inputs []types.Type) checkResult {
			return opaqueStateTypeCheck(inputs, failedFunctionParametersWrong)
		},

		Overloads: []overload{
			{
				overloadId: 0,
				retType: func(parameters []types.Type) types.Type {
					return types.T_uint64.ToType()
				},
				eval: HllCardinality,
			},
		},
	},

	// function `SHA1`
	{
		functionId: SHA1,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    jsonStringConsumerUnaryFixedTypeMatch,

		Overloads: []overload{
			{
				overloadId: 0,
				args:       []types.T{types.T_varchar},
				retType: func(parameters []types.Type) types.Type {
					return fixedVarcharReturnType(40)
				},
				eval: SHA1Func,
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
				eval: GroupingFunc,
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
				eval: MoTupleExpr,
			},
		},
	},
}

func fullTextEvaluator(result types.T) executeLogicOfOverload {
	if result == types.T_bool {
		return fullTextMatch
	}
	return fullTextMatchScore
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
			eval: fullTextEvaluator(rettyp),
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
				eval: fullTextEvaluator(rettyp),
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
					eval: fullTextEvaluator(rettyp),
				}

				overloads = append(overloads, o)
				curr += 1
			}
		}
	}

	// up to 3 keys for now.  add more combination below.

	return overloads
}

func MoCtl(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) (err error) {
	return ctl.MoCtl(ivecs, result, proc, length)
}

func FaultInject(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) (err error) {
	return fj.FaultInject(ivecs, result, proc, length)
}
