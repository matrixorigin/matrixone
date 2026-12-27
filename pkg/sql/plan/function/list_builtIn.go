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
	strictBuiltin(FORMAT_BYTES, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsVarchar, formatBytes),
	}),
	strictBuiltin(FORMAT_PICO_TIME, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsVarchar, formatPicoTime),
	}),
	// function `ascii`
	strictBuiltin(ASCII, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsInt32, AsciiString),
		scalarOverload(1, []types.T{types.T_char}, returnsInt32, AsciiString),
		scalarOverload(2, []types.T{types.T_text}, returnsInt32, AsciiString),
		scalarOverload(3, []types.T{types.T_int8}, returnsInt32, AsciiInt[int8]),
		scalarOverload(4, []types.T{types.T_int16}, returnsInt32, AsciiInt[int16]),
		scalarOverload(5, []types.T{types.T_int32}, returnsInt32, AsciiInt[int32]),
		scalarOverload(6, []types.T{types.T_int64}, returnsInt32, AsciiInt[int64]),
		scalarOverload(7, []types.T{types.T_uint8}, returnsInt32, AsciiUint[uint8]),
		scalarOverload(8, []types.T{types.T_uint16}, returnsInt32, AsciiUint[uint16]),
		scalarOverload(9, []types.T{types.T_uint32}, returnsInt32, AsciiUint[uint32]),
		scalarOverload(10, []types.T{types.T_uint64}, returnsInt32, AsciiUint[uint64]),
	}),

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
	strictBuiltin(ORD, stringDomainFixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsInt64, Ord),
		scalarOverload(1, []types.T{types.T_char}, returnsInt64, Ord),
		scalarOverload(2, []types.T{types.T_text}, returnsInt64, Ord),
	}),

	// function `bit_length`
	strictBuiltin(BIT_LENGTH, stringDomainFixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar}, // old is t_char, I think t_varchar is more suitable.
			retType:    returnsInt64,
			eval:       BitLengthFunc,
		},
	}),

	// function `concat`
	strictBuiltin(CONCAT, builtInConcatCheck, []overload{
		{
			overloadId: 0,
			retType:    concatReturnType,
			eval:       builtInConcat,
		},
	}),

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
	strictBuiltin(CONCAT_WS, concatWsCheck, []overload{
		scalarOverload(0, []types.T{}, concatWsReturnType, ConcatWs),
	}),

	// function `convert`
	strictBuiltin(CONVERT, stringDomainFixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         convertReturnType,
			eval:            builtInConvertUsingCharset,
		},
	}),

	// function `empty`
	strictBuiltin(EMPTY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_char}, returnsBool, Empty),
	}),

	// function `endswith`
	strictBuiltin(ENDSWITH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsBool, EndsWith),
	}),

	// function `extract`
	strictBuiltin(EXTRACT, extractNumericTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_datetime}, returnsVarchar, legacyExtract),
		scalarOverload(1, []types.T{types.T_varchar, types.T_date}, returnsUint32, legacyExtractFromDate),
		scalarOverload(2, []types.T{types.T_varchar, types.T_time}, returnsVarchar, legacyExtract),
		scalarOverload(3, []types.T{types.T_varchar, types.T_varchar}, returnsVarchar, legacyExtract),
		scalarOverload(4, []types.T{types.T_varchar, types.T_timestamp}, returnsVarchar, legacyExtract),
		scalarOverload(5, []types.T{types.T_varchar, types.T_datetime}, returnsInt64, ExtractFromDatetime),
		scalarOverload(6, []types.T{types.T_varchar, types.T_date}, returnsInt64, ExtractFromDate),
		scalarOverload(7, []types.T{types.T_varchar, types.T_time}, returnsInt64, ExtractFromTime),
		scalarOverload(8, []types.T{types.T_varchar, types.T_varchar}, returnsInt64, ExtractFromVarchar),
		scalarOverload(9, []types.T{types.T_varchar, types.T_timestamp}, returnsInt64, ExtractFromTimestamp),
	}),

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
				retType:    makeSetReturnType,
				eval:       MakeSet,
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
				retType:    exportSetReturnType,
				eval:       ExportSet,
			},
		},
	},

	// function `field`
	strictBuiltin(FIELD, fieldCheck, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_char}, returnsUint64, FieldString),
		scalarOverload(1, []types.T{types.T_int8}, returnsUint64, FieldNumber[int8]),
		scalarOverload(2, []types.T{types.T_int16}, returnsUint64, FieldNumber[int16]),
		scalarOverload(3, []types.T{types.T_int32}, returnsUint64, FieldNumber[int32]),
		scalarOverload(4, []types.T{types.T_int64}, returnsUint64, FieldNumber[int64]),
		scalarOverload(5, []types.T{types.T_uint8}, returnsUint64, FieldNumber[uint8]),
		scalarOverload(6, []types.T{types.T_uint16}, returnsUint64, FieldNumber[uint16]),
		scalarOverload(7, []types.T{types.T_uint32}, returnsUint64, FieldNumber[uint32]),
		scalarOverload(8, []types.T{types.T_uint64}, returnsUint64, FieldNumber[uint64]),
		scalarOverload(9, []types.T{types.T_float32}, returnsUint64, FieldNumber[float32]),
		scalarOverload(10, []types.T{types.T_float64}, returnsUint64, FieldNumber[float64]),
		scalarOverload(11, []types.T{types.T_decimal128}, returnsUint64, FieldDecimal128),
		scalarOverload(12, []types.T{types.T_decimal256}, returnsUint64, FieldDecimal256),
		scalarOverload(13, []types.T{types.T_int64}, returnsUint64, FieldInteger),
	}),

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
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsInt32, FindInSet),
			{
				overloadId: 1,
				// Internal form for a SET second operand:
				// (search string, stored bitmap, SET definition). The
				// definition is planner metadata and is never part of the
				// public FIND_IN_SET SQL arity.
				args:    []types.T{types.T_varchar, types.T_uint64, types.T_varchar},
				retType: returnsInt32,
				eval:    FindInSet,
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
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsVarchar, FormatWith2Args),
			{
				overloadId:           1,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType:              returnsVarchar,
				eval:                 FormatWith3Args,
			},
			scalarOverload(FormatIntegerPrecisionOverload, []types.T{types.T_varchar, types.T_int64}, returnsVarchar, formatIntegerPrecision),
			{
				overloadId:           FormatIntegerPrecisionLocaleOverload,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_varchar, types.T_int64, types.T_varchar},
				retType:              returnsVarchar,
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
				retType:    leastGreatestReturnType,
				eval:       greatestFn,
			},
			{
				overloadId: 1,
				retType:    leastGreatestReturnType,
				eval:       greatestTemporalFn,
			},
			{
				overloadId: 2,
				retType:    leastGreatestReturnType,
				eval:       greatestJSONTemporalFn,
			},
			{
				overloadId: 3,
				retType:    leastGreatestReturnType,
				eval:       greatestYearNumericFn,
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
				retType:    returnsBool,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().iLikeFn}
				},
			},
			{
				overloadId: 1,
				retType:    returnsBool,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().iLikeFn}
				},
			},
		},
	},

	// function `instr`
	strictBuiltin(INSTR, stringDomainFixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsInt64, Instr),
	}),

	// function `json_extract`
	strictBuiltin(JSON_EXTRACT, jsonExtractCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonExtract().jsonExtract}
			},
		},
	}),

	// function `json_extract_string`
	strictBuiltin(JSON_EXTRACT_STRING, jsonExtractCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{},
			retType:    returnsVarchar,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonExtract().jsonExtractString}
			},
		},
	}),

	// function `json_extract_float64`
	strictBuiltin(JSON_EXTRACT_FLOAT64, jsonExtractCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{},
			retType:    returnsFloat64,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonExtract().jsonExtractFloat64}
			},
		},
	}),

	// function `json_quote`
	strictBuiltin(JSON_QUOTE, jsonQuoteTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, jsonQuoteReturnType, JsonQuote),
	}),

	// function `json_unquote`
	strictBuiltin(JSON_UNQUOTE, jsonUnquoteTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_json}, jsonUnquoteReturnType, JsonUnquote),
		scalarOverload(1, []types.T{types.T_varchar}, jsonUnquoteReturnType, JsonUnquote),
		scalarOverload(2, []types.T{types.T_char}, jsonUnquoteReturnType, JsonUnquote),
		scalarOverload(3, []types.T{types.T_text}, jsonUnquoteReturnType, JsonUnquote),
	}),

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
				retType:    returnsVarchar,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInJsonRow().jsonRow}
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
				retType:    returnsJSON,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInJsonArray().jsonArray}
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
				retType:    returnsJSON,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInJsonObject().jsonObject}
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
				retType:    returnsVarchar,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInJsonType().jsonTypeLegacy}
				},
			},
			{
				overloadId: 1,
				retType:    returnsVarchar,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInJsonType().jsonType}
				},
			},
		},
	},

	// function `json_valid`
	strictBuiltin(JSON_VALID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_json}, returnsBool, JsonValid),
		scalarOverload(1, []types.T{types.T_varchar}, returnsBool, JsonValid),
		scalarOverload(2, []types.T{types.T_char}, returnsBool, JsonValid),
		scalarOverload(3, []types.T{types.T_text}, returnsBool, JsonValid),
	}),

	// function `json_storage_size`
	strictBuiltin(JSON_STORAGE_SIZE, jsonStorageTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_json}, returnsInt64, JsonStorageSize),
		scalarOverload(1, []types.T{types.T_varchar}, returnsInt64, JsonStorageSize),
	}),

	// function `json_storage_free`
	strictBuiltin(JSON_STORAGE_FREE, jsonStorageTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_json}, returnsInt64, JsonStorageFree),
		scalarOverload(1, []types.T{types.T_varchar}, returnsInt64, JsonStorageFree),
	}),

	// function `json_agg_to_double` — internal MySQL warning-conversion
	// boundary for SUM/AVG/VAR_*/STDDEV_* over JSON operands.
	strictBuiltin(JSON_AGG_TO_DOUBLE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_json}, returnsFloat64, JsonAggToDouble),
	}),

	// function `json_keys`
	strictBuiltin(JSON_KEYS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_json}, returnsJSON, JsonKeys),
		scalarOverload(1, []types.T{types.T_varchar}, returnsJSON, JsonKeys),
		scalarOverload(2, []types.T{types.T_json, types.T_varchar}, returnsJSON, JsonKeys),
		scalarOverload(3, []types.T{types.T_varchar, types.T_varchar}, returnsJSON, JsonKeys),
	}),

	// function `json_pretty`
	strictBuiltin(JSON_PRETTY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_json}, returnsVarchar, JsonPretty),
		scalarOverload(1, []types.T{types.T_varchar}, returnsVarchar, JsonPretty),
	}),

	// function `json_schema_valid`
	strictBuiltin(JSON_SCHEMA_VALID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsBool, JsonSchemaValid),
		scalarOverload(1, []types.T{types.T_json, types.T_json}, returnsBool, JsonSchemaValid),
		scalarOverload(2, []types.T{types.T_varchar, types.T_json}, returnsBool, JsonSchemaValid),
		scalarOverload(3, []types.T{types.T_json, types.T_varchar}, returnsBool, JsonSchemaValid),
	}),

	// function `json_schema_validation_report`
	strictBuiltin(JSON_SCHEMA_VALID_REPORT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsJSON, JsonSchemaValidationReport),
		scalarOverload(1, []types.T{types.T_json, types.T_json}, returnsJSON, JsonSchemaValidationReport),
		scalarOverload(2, []types.T{types.T_varchar, types.T_json}, returnsJSON, JsonSchemaValidationReport),
		scalarOverload(3, []types.T{types.T_json, types.T_varchar}, returnsJSON, JsonSchemaValidationReport),
	}),

	// function `json_value`
	strictBuiltin(JSON_VALUE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsVarchar, JsonValue),
		scalarOverload(1, []types.T{types.T_json, types.T_varchar}, returnsVarchar, JsonValue),
	}),
	// function `json_contains`
	strictBuiltin(JSON_CONTAINS, jsonContainsCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{},
			retType:    returnsInt64,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonContains().jsonContains}
			},
		},
	}),
	// function `json_overlaps`
	strictBuiltin(JSON_OVERLAPS, jsonOverlapsCheckFn, []overload{
		scalarOverload(0, []types.T{}, returnsInt64, jsonOverlaps),
	}),
	// Internal implementation of the MySQL MEMBER [OF] JSON operator.
	strictBuiltin(INTERNAL_JSON_MEMBER_OF, jsonMemberOfCheckFn, []overload{
		scalarOverload(0, []types.T{}, returnsInt64, jsonMemberOf),
	}),
	// function `json_contains_path`
	strictBuiltin(JSON_CONTAINS_PATH, jsonContainsPathCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{},
			retType:    returnsInt64,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonContainsPath().jsonContainsPath}
			},
		},
	}),
	// function `addtime`
	strictBuiltin(ADDTIME, addTimeTypeMatch, []overload{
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
	}),

	// function `subtime`
	strictBuiltin(SUBTIME, subTimeTypeMatch, []overload{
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
	}),

	// function `conv`
	{
		functionId:        CONV,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}, {position: 2, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           convTypeCheck,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_varchar, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(1, []types.T{types.T_char, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(2, []types.T{types.T_text, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(3, []types.T{types.T_int8, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(4, []types.T{types.T_int16, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(5, []types.T{types.T_int32, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(6, []types.T{types.T_int64, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(7, []types.T{types.T_uint8, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(8, []types.T{types.T_uint16, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(9, []types.T{types.T_uint32, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(10, []types.T{types.T_uint64, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(11, []types.T{types.T_float32, types.T_int64, types.T_int64}, convReturnType, Conv),
			scalarOverload(12, []types.T{types.T_float64, types.T_int64, types.T_int64}, convReturnType, Conv),
			{
				// Conv dispatches the first vector at execution time for an
				// untyped NULL or prepared marker. Ordinary typed inputs keep
				// the existing overloads above.
				overloadId: 13,
				args:       []types.T{types.T_any, types.T_int64, types.T_int64},
				retType:    convReturnType,
				eval:       Conv,
			},
		},
	},

	// function `jq`
	strictBuiltin(JQ, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    returnsVarchar,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJq().jq}
			},
		},
	}),

	// function `try_jq`
	strictBuiltin(TRY_JQ, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    returnsVarchar,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJq().tryJq}
			},
		},
	}),

	// function `wasm`
	strictBuiltin(WASM, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    returnsVarchar,
			newOp: func() scalarOp {
				op := newOpBuiltInWasm()
				return scalarOp{Eval: op.wasm, Reset: op.Reset, Free: op.Close}
			},
		},
	}),

	// function `try_wasm`
	strictBuiltin(TRY_WASM, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    returnsVarchar,
			newOp: func() scalarOp {
				op := newOpBuiltInWasm()
				return scalarOp{Eval: op.tryWasm, Reset: op.Reset, Free: op.Close}
			},
		},
	}),

	// function `onnx_run`
	strictBuiltin(ONNX_RUN, fixedTypeMatch, []overload{
		{
			// model as raw varbinary bytes. volatile like load_file: the
			// model argument may be a datalink URL (see the scheme
			// coercion note in func_builtin_onnx.go) whose target file can
			// change, so calls must not be constant-folded at plan time.
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varbinary, types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				op := newOpOnnxRun()
				return scalarOp{Eval: op.onnxRun, Reset: op.Reset, Free: op.Close}
			},
		},
		{
			// model as a datalink to a file in a stage
			overloadId: 1,
			volatile:   true,
			args:       []types.T{types.T_datalink, types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				op := newOpOnnxRun()
				return scalarOp{Eval: op.onnxRun, Reset: op.Reset, Free: op.Close}
			},
		},
	}),

	// function `starlark`
	strictBuiltin(STARLARK, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    returnsVarchar,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInStarlark().starlark}
			},
		},
	}),

	// function `try_starlark`
	strictBuiltin(TRY_STARLARK, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    returnsVarchar,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInStarlark().tryStarlark}
			},
		},
	}),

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
				newOp: func() scalarOp {
					op := newOpScriptUdfAlias(udf.LanguageStarlark)
					return scalarOp{Eval: op.eval, Free: op.free}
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
				newOp: func() scalarOp {
					op := newOpScriptUdfAlias(udf.LanguageJq)
					return scalarOp{Eval: op.eval, Free: op.free}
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
	strictBuiltin(LLM_CHAT, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar},
			retType:    returnsVarchar,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInLlmFunction().llmChat}
			},
		},
	}),

	// function `llm_embedding`
	strictBuiltin(LLM_EMBEDDING, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_array_float32.ToType()
			},
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInLlmFunction().llmEmbedding}
			},
		},
	}),

	//function `json_set`
	strictBuiltin(JSON_SET, jsonSetCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_json, types.T_varchar, types.T_any},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonSet().buildJsonSet}
			},
		},
	}),

	// function `json_insert`
	strictBuiltin(JSON_INSERT, jsonSetCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_json, types.T_varchar, types.T_any},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonSet().buildJsonInsert}
			},
		},
	}),

	// function `json_replace`
	strictBuiltin(JSON_REPLACE, jsonSetCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_json, types.T_varchar, types.T_any},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonSet().buildJsonReplace}
			},
		},
	}),

	// function `json_array_append`
	strictBuiltin(JSON_ARRAY_APPEND, jsonSetCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_json, types.T_varchar, types.T_any},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonSet().buildJsonArrayAppend}
			},
		},
	}),

	// function `json_array_insert`
	strictBuiltin(JSON_ARRAY_INSERT, jsonSetCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_json, types.T_varchar, types.T_any},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonSet().buildJsonArrayInsert}
			},
		},
	}),

	// function `json_remove`
	strictBuiltin(JSON_REMOVE, jsonRemoveCheckFn, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_json, types.T_varchar},
			retType:    returnsJSON,
			newOp: func() scalarOp {
				return scalarOp{Eval: newOpBuiltInJsonRemove().buildJsonRemove}
			},
		},
	}),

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
				retType:    returnsJSON,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInJsonMerge().buildJsonMergePatch}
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
				retType:    returnsJSON,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInJsonMerge().buildJsonMergePreserve}
				},
			},
		},
	},

	// function `json_length`
	strictBuiltin(JSON_LENGTH, jsonLengthCheckFn, []overload{
		scalarOverload(0, []types.T{}, returnsInt64, JsonLength),
	}),

	// function `json_depth`
	strictBuiltin(JSON_DEPTH, jsonDepthCheckFn, []overload{
		scalarOverload(0, []types.T{}, returnsInt64, JsonDepth),
	}),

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
				retType:    leastGreatestReturnType,
				eval:       leastFn,
			},
			{
				overloadId: 1,
				retType:    leastGreatestReturnType,
				eval:       leastTemporalFn,
			},
			{
				overloadId: 2,
				retType:    leastGreatestReturnType,
				eval:       leastJSONTemporalFn,
			},
			{
				overloadId: 3,
				retType:    leastGreatestReturnType,
				eval:       leastYearNumericFn,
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
	strictBuiltin(LENGTH, lengthTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsInt64, Length),
		scalarOverload(1, []types.T{types.T_char}, returnsInt64, Length),
		scalarOverload(2, []types.T{types.T_text}, returnsInt64, Length),
		scalarOverload(3, []types.T{types.T_blob}, returnsInt64, Length),
		{
			// BIT(M) counts its fixed-width binary string form:
			// ceil(M/8) bytes for every non-NULL value.
			overloadId: 4,
			args:       []types.T{types.T_bit},
			retType:    returnsInt64,
			eval:       LengthBit,
		},
	}),

	// function `length_utf8`, `char_length`
	strictBuiltin(LENGTH_UTF8, lengthTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsInt64, LengthUTF8),
		scalarOverload(1, []types.T{types.T_char}, returnsInt64, LengthUTF8),
		scalarOverload(2, []types.T{types.T_text}, returnsInt64, LengthUTF8),
		scalarOverload(3, []types.T{types.T_binary}, returnsInt64, LengthBinary),
		scalarOverload(4, []types.T{types.T_varbinary}, returnsInt64, LengthBinary),
		scalarOverload(5, []types.T{types.T_blob}, returnsInt64, LengthBinary),
		{
			// BIT(M) counts its fixed-width binary string form:
			// ceil(M/8) bytes, and the binary charset is single-byte,
			// so the character count equals the byte count.
			overloadId: 6,
			args:       []types.T{types.T_bit},
			retType:    returnsInt64,
			eval:       LengthBit,
		},
	}),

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
			scalarOverload(1, []types.T{types.T_blob, types.T_int64, types.T_blob}, returnsBlob, builtInLpad),
			scalarOverload(2, []types.T{types.T_blob, types.T_int64, types.T_varchar}, returnsBlob, builtInLpad),
		},
	},

	// function `ltrim`
	strictBuiltin(LTRIM, stringDomainFixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return derivedStringReturnType(parameters, 0, types.T_varchar)
			},
			eval: Ltrim,
		},
		scalarOverload(0, []types.T{types.T_blob}, returnsBlob, Ltrim),
	}),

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
				retType:    returnsBool,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInNotRegMatch}
				},
			},
		},
	},

	// function `replace`
	strictBuiltin(REPLACE, stringDomainFixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, replacementStringReturnType, Replace),
	}),

	// function `insert`
	{
		functionId:        INSERT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}, {position: 2, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_varchar, types.T_int64, types.T_int64, types.T_varchar}, insertStringReturnType, Insert),
			scalarOverload(1, []types.T{types.T_char, types.T_int64, types.T_int64, types.T_char}, insertStringReturnType, Insert),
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
				retType:    returnsBool,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegMatch}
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
				retType:    returnsInt64,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType:    returnsInt64,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType:    returnsInt64,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_int8},
				retType:    returnsInt64,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
				},
			},
			{
				overloadId: 4,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_int8, types.T_varchar},
				retType:    returnsInt64,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpInstr}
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
				retType:    returnsBool,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpLike}
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
				retType:    returnsBool,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpLike}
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
				retType:    regexpReplaceReturnType,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpReplace}
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64},
				retType:    regexpReplaceReturnType,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpReplace}
				},
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType:    regexpReplaceReturnType,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpReplace}
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				retType:    regexpReplaceReturnType,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpReplace}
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
				retType:    regexpSubstrReturnType,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpSubstr}
				},
			},

			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64},
				retType:    regexpSubstrReturnType,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpSubstr}
				},
			},

			{
				overloadId: 2,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
				retType:    regexpSubstrReturnType,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpSubstr}
				},
			},
			{
				overloadId: 3,
				args:       []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64, types.T_varchar},
				retType:    regexpSubstrReturnType,
				newOp: func() scalarOp {
					return scalarOp{Eval: newOpBuiltInRegexp().builtInRegexpSubstr}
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
	strictBuiltin(REVERSE, stringDomainFixedTypeMatch, []overload{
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
		scalarOverload(2, []types.T{types.T_blob}, returnsBlob, Reverse),
	}),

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
			scalarOverload(1, []types.T{types.T_blob, types.T_int64, types.T_blob}, returnsBlob, builtInRpad),
			scalarOverload(2, []types.T{types.T_blob, types.T_int64, types.T_varchar}, returnsBlob, builtInRpad),
		},
	},

	// function `rtrim`
	strictBuiltin(RTRIM, stringDomainFixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_char},
			retType: func(parameters []types.Type) types.Type {
				return derivedStringReturnType(parameters, 0, types.T_varchar)
			},
			eval: Rtrim,
		},
		scalarOverload(0, []types.T{types.T_blob}, returnsBlob, Rtrim),
	}),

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
				newOp: func() scalarOp {
					opSerial := newOpSerial()
					return scalarOp{Eval: opSerial.BuiltInSerial, Reset: opSerial.Reset, Free: opSerial.Close, Retained: opSerial.RetainedBytes}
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
				newOp: func() scalarOp {
					opSerial := newOpSerial()
					return scalarOp{Eval: opSerial.BuiltInSerialFull, Reset: opSerial.Reset, Free: opSerial.Close, Retained: opSerial.RetainedBytes}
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
				newOp: func() scalarOp {
					opSerial := newOpSerial()
					return scalarOp{Eval: opSerial.BuiltInPhysicalSerial, Reset: opSerial.Reset, Free: opSerial.Close, Retained: opSerial.RetainedBytes}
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
				newOp: func() scalarOp {
					opSerial := newOpSerial()
					return scalarOp{Eval: opSerial.BuiltInPhysicalSerialFull, Reset: opSerial.Reset, Free: opSerial.Close, Retained: opSerial.RetainedBytes}
				},
			},
		},
	},

	// function `physical_collation_key`
	// Internal only: materialize the one-part key used by a secondary index.
	strictBuiltin(PHYSICAL_COLLATION_KEY, stringDomainFixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_char}, physicalCollationKeyReturnType, BuiltInPhysicalCollationKey),
	}),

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
	strictBuiltin(STARTSWITH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsBool, StartsWith),
	}),

	// function `prefix_eq`
	{
		functionId: PREFIX_EQ,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsBool, PrefixEq),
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
				retType:    returnsBool,
				newOp: func() scalarOp {
					return scalarOp{Eval: newImplPrefixIn().doPrefixIn}
				},
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_varchar, types.T_tuple},
				retType:    returnsBool,
				newOp: func() scalarOp {
					return scalarOp{Eval: newImplPrefixIn().doPrefixIn}
				},
			},
			scalarOverload(2, []types.T{types.T_varchar, types.T_varbinary}, returnsBool, prefixInScalar),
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
		Overloads: []overload{scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsBool, prefixInRow)},
	},

	// function `prefix_between`
	{
		functionId: PREFIX_BETWEEN,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedDirectlyTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, returnsBool, PrefixBetween),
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
				retType:    returnsBool,
				eval:       inRangeImpl,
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
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_uint8}, returnsBool, PrefixInRange),
		},
	},

	// to_base64
	strictBuiltin(TO_BASE64, stringDomainFixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, base64ReturnType, ToBase64),
		scalarOverload(1, []types.T{types.T_array_float32}, returnsText, ToBase64),
		scalarOverload(2, []types.T{types.T_array_float64}, returnsText, ToBase64),
		scalarOverload(3, []types.T{types.T_binary}, base64ReturnType, ToBase64),
		scalarOverload(4, []types.T{types.T_varbinary}, base64ReturnType, ToBase64),
		scalarOverload(5, []types.T{types.T_blob}, base64ReturnType, ToBase64),
	}),

	// from_base64
	strictBuiltin(FROM_BASE64, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsBlob, FromBase64),
	}),

	// vecf32_from_base64
	strictBuiltin(VECF32_FROM_BASE64, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_array_float32.ToType()
			},
			eval: VecFromBase64[float32],
		},
	}),

	// vecf64_from_base64
	strictBuiltin(VECF64_FROM_BASE64, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_array_float64.ToType()
			},
			eval: VecFromBase64[float64],
		},
	}),

	// vecbf16_from_base64
	strictBuiltin(VECBF16_FROM_BASE64, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_array_bf16.ToType()
			},
			eval: VecFromBase64[types.BF16],
		},
	}),

	// vecf16_from_base64
	strictBuiltin(VECF16_FROM_BASE64, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_array_float16.ToType()
			},
			eval: VecFromBase64[types.Float16],
		},
	}),

	// vecint8_from_base64
	strictBuiltin(VECINT8_FROM_BASE64, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_array_int8.ToType()
			},
			eval: VecFromBase64[int8],
		},
	}),

	// vecuint8_from_base64
	strictBuiltin(VECUINT8_FROM_BASE64, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_array_uint8.ToType()
			},
			eval: VecFromBase64[uint8],
		},
	}),

	// compress
	strictBuiltin(COMPRESS, jsonStringConsumerUnaryDomainTypeMatch, []overload{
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
	}),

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
				retType:         returnsBlob,
				eval:            Uncompress,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar},
				volatile:        true,
				executionStable: true,
				retType:         returnsBlob,
				eval:            Uncompress,
			},
			{
				overloadId:      2,
				args:            []types.T{types.T_char},
				volatile:        true,
				executionStable: true,
				retType:         returnsBlob,
				eval:            Uncompress,
			},
			{
				overloadId:      3,
				args:            []types.T{types.T_text},
				volatile:        true,
				executionStable: true,
				retType:         returnsBlob,
				eval:            Uncompress,
			},
		},
	},

	// uncompressed_length
	strictBuiltin(UNCOMPRESSED_LENGTH, stringDomainFixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_blob},
			volatile:        true,
			executionStable: true,
			retType:         returnsInt64,
			eval:            UncompressedLength,
		},
		{
			overloadId:      1,
			args:            []types.T{types.T_varchar},
			volatile:        true,
			executionStable: true,
			retType:         returnsInt64,
			eval:            UncompressedLength,
		},
		{
			overloadId:      2,
			args:            []types.T{types.T_char},
			volatile:        true,
			executionStable: true,
			retType:         returnsInt64,
			eval:            UncompressedLength,
		},
		{
			overloadId:      3,
			args:            []types.T{types.T_text},
			volatile:        true,
			executionStable: true,
			retType:         returnsInt64,
			eval:            UncompressedLength,
		},
	}),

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
				retType:    returnsBlob,
				eval:       RandomBytes,
			},
			{
				overloadId: 1,
				args:       []types.T{types.T_uint64},
				volatile:   true,
				retType:    returnsBlob,
				eval:       RandomBytes,
			},
			{
				overloadId: 2,
				args:       []types.T{types.T_any},
				volatile:   true,
				retType:    returnsBlob,
				eval:       RandomBytes,
			},
		},
	},

	// validate_password_strength
	strictBuiltin(VALIDATE_PASSWORD_STRENGTH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsInt64, ValidatePasswordStrength),
		scalarOverload(1, []types.T{types.T_char}, returnsInt64, ValidatePasswordStrength),
		scalarOverload(2, []types.T{types.T_text}, returnsInt64, ValidatePasswordStrength),
	}),

	// strcmp
	strictBuiltin(STRCMP, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsInt32, StrCmp),
	}),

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
			scalarOverload(4, []types.T{types.T_blob, types.T_int64, types.T_int64}, returnsBlob, SubStringWith3Args),
			{
				overloadId: 5,
				args:       []types.T{types.T_text, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return derivedStringReturnType(parameters, 0, types.T_text)
				},
				eval: SubStringWith3Args,
			},
			scalarOverload(6, []types.T{types.T_blob, types.T_int64}, returnsBlob, SubStringWith2Args),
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
	strictBuiltin(ENCODE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsBlob, Encode),
	}),

	// function `decode`
	strictBuiltin(DECODE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_blob, types.T_varchar}, returnsVarchar, Decode),
	}),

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
	strictBuiltin(LOWER, stringDomainFixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, caseConversionReturnType, builtInToLower),
	}),

	// function `upper`, `to_upper`
	strictBuiltin(UPPER, stringDomainFixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, caseConversionReturnType, builtInToUpper),
	}),

	// function `locate`
	{
		functionId:        LOCATE,
		integerParameters: []integerParameter{{position: 2, target: types.T_int64}},
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           stringDomainFixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsInt64, buildInLocate2Args),
			scalarOverload(1, []types.T{types.T_char, types.T_char}, returnsInt64, buildInLocate2Args),
			scalarOverload(2, []types.T{types.T_varchar, types.T_varchar, types.T_int64}, returnsInt64, buildInLocate3Args),
			scalarOverload(3, []types.T{types.T_char, types.T_char, types.T_int64}, returnsInt64, buildInLocate3Args),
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
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsInt64, buildInLocate2Args),
			scalarOverload(1, []types.T{types.T_char, types.T_char}, returnsInt64, buildInLocate2Args),
		},
	},

	// function `quote`
	strictBuiltin(QUOTE, jsonStringConsumerUnaryDomainTypeMatch, []overload{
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
	}),

	// function `st_astext`
	strictBuiltin(ST_ASTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsVarchar, StAsText),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsVarchar, StAsText),
	}),

	// function `st_aswkb` / `st_asbinary`
	strictBuiltin(ST_ASWKB, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsBlob, StAsWKB),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsBlob, StAsWKB),
	}),

	// function `st_geomfromwkb` / `st_geomfrombinary`
	strictBuiltin(ST_GEOMFROMWKB, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsGeometry, StGeomFromWKB),
		scalarOverload(1, []types.T{types.T_blob}, returnsGeometry, StGeomFromWKB),
		scalarOverload(2, []types.T{types.T_varbinary}, returnsGeometry, StGeomFromWKB),
		scalarOverload(3, []types.T{types.T_varchar, types.T_int64}, returnsGeometry, StGeomFromWKBWithSRID),
		scalarOverload(4, []types.T{types.T_blob, types.T_int64}, returnsGeometry, StGeomFromWKBWithSRID),
		scalarOverload(5, []types.T{types.T_varbinary, types.T_int64}, returnsGeometry, StGeomFromWKBWithSRID),
	}),

	// numeric point constructors: st_point(x, y) -> GEOMETRY,
	// st_point32(x, y) -> GEOMETRY32 (x = X/longitude, y = Y/latitude).
	strictBuiltin(ST_POINT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_float64, types.T_float64}, returnsGeometry, StPoint),
	}),
	strictBuiltin(ST_POINT32, fixedTypeMatch, []overload{
		{overloadId: 0, args: []types.T{types.T_float64, types.T_float64},
			retType: func(parameters []types.Type) types.Type { return types.T_geometry32.ToType() },
			eval:    StPoint32},
	}),

	// typed text constructors: st_pointfromtext, st_linefromtext, ...
	strictBuiltin(ST_POINTFROMTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsGeometry, StPointFromText),
	}),
	strictBuiltin(ST_LINEFROMTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsGeometry, StLineFromText),
	}),
	strictBuiltin(ST_POLYFROMTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsGeometry, StPolyFromText),
	}),
	strictBuiltin(ST_MPOINTFROMTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsGeometry, StMPointFromText),
	}),
	strictBuiltin(ST_MLINEFROMTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsGeometry, StMLineFromText),
	}),
	strictBuiltin(ST_MPOLYFROMTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsGeometry, StMPolyFromText),
	}),
	strictBuiltin(ST_GEOMCOLLFROMTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsGeometry, StGeomCollFromText),
	}),

	// typed WKB constructors: st_pointfromwkb, st_linefromwkb, ...
	wkbConstructor(ST_POINTFROMWKB, StPointFromWKB),
	wkbConstructor(ST_LINEFROMWKB, StLineFromWKB),
	wkbConstructor(ST_POLYFROMWKB, StPolyFromWKB),
	wkbConstructor(ST_MPOINTFROMWKB, StMPointFromWKB),
	wkbConstructor(ST_MLINEFROMWKB, StMLineFromWKB),
	wkbConstructor(ST_MPOLYFROMWKB, StMPolyFromWKB),
	wkbConstructor(ST_GEOMCOLLFROMWKB, StGeomCollFromWKB),

	// point / misc: st_longitude, st_latitude, st_swapxy, st_validate, st_makeenvelope, st_distance_sphere
	strictBuiltin(ST_LONGITUDE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsFloat64, StLongitude),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsFloat32, StLongitude32),
	}),
	strictBuiltin(ST_LATITUDE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsFloat64, StLatitude),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsFloat32, StLatitude32),
	}),
	strictBuiltin(ST_SWAPXY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StSwapXY),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StSwapXY),
	}),
	strictBuiltin(ST_VALIDATE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StValidate),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StValidate),
	}),
	strictBuiltin(ST_MAKEENVELOPE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsGeometry, StMakeEnvelope),
	}),
	strictBuiltin(ST_DISTANCE_SPHERE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsFloat64, StDistanceSphere),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, returnsFloat32, StDistanceSphere32),
	}),

	// GeoHash: st_geohash, st_latfromgeohash, st_longfromgeohash, st_pointfromgeohash
	strictBuiltin(ST_GEOHASH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_int64}, returnsVarchar, StGeoHashFromPoint),
		scalarOverload(1, []types.T{types.T_float64, types.T_float64, types.T_int64}, returnsVarchar, StGeoHashFromLonLat),
	}),
	strictBuiltin(ST_LATFROMGEOHASH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsFloat64, StLatFromGeoHash),
	}),
	strictBuiltin(ST_LONGFROMGEOHASH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsFloat64, StLongFromGeoHash),
	}),
	strictBuiltin(ST_POINTFROMGEOHASH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_int64}, returnsGeometry, StPointFromGeoHash),
	}),

	// MBR predicates: bounding-box comparisons over two geometries -> bool.
	strictBuiltin(MBRCONTAINS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBRContains),
	}),
	strictBuiltin(MBRCOVEREDBY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBRCoveredBy),
	}),
	strictBuiltin(MBRCOVERS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBRCovers),
	}),
	strictBuiltin(MBRDISJOINT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBRDisjoint),
	}),
	strictBuiltin(MBREQUALS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBREquals),
	}),
	strictBuiltin(MBRINTERSECTS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBRIntersects),
	}),
	strictBuiltin(MBROVERLAPS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBROverlaps),
	}),
	strictBuiltin(MBRTOUCHES, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBRTouches),
	}),
	strictBuiltin(MBRWITHIN, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, MBRWithin),
	}),

	// GeoJSON: st_asgeojson, st_geomfromgeojson
	strictBuiltin(ST_ASGEOJSON, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsVarchar, StAsGeoJSON),
		scalarOverload(1, []types.T{types.T_geometry, types.T_int64}, returnsVarchar, StAsGeoJSONPrec),
		scalarOverload(2, []types.T{types.T_geometry32}, returnsVarchar, StAsGeoJSON),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_int64}, returnsVarchar, StAsGeoJSONPrec),
	}),
	strictBuiltin(ST_GEOMFROMGEOJSON, fixedTypeMatch, []overload{
		// Single-arg form defaults to SRID 4326 (per MySQL). SRID lives in
		// the type Width as srid+1, so 4326 -> 4327.
		{overloadId: 0, args: []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				t := types.T_geometry.ToType()
				t.Width = 4327
				return t
			},
			eval: StGeomFromGeoJSON},
		scalarOverload(1, []types.T{types.T_varchar, types.T_int64}, returnsGeometry, StGeomFromGeoJSONWithSRID),
	}),

	// Constructive ops: st_convexhull, st_simplify, st_collect.
	strictBuiltin(ST_CONVEXHULL, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StConvexHull),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StConvexHull),
	}),
	strictBuiltin(ST_SIMPLIFY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StSimplify),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StSimplify),
	}),
	strictBuiltin(ST_COLLECT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StCollect),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StCollect),
	}),

	// Buffer: st_buffer(geom, distance [, segs_per_quarter]).
	strictBuiltin(ST_BUFFER, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StBuffer),
		scalarOverload(1, []types.T{types.T_geometry, types.T_float64, types.T_int64}, geometryResultType, StBufferQS),
		scalarOverload(2, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StBuffer),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_float64, types.T_int64}, geometryResultType, StBufferQS),
	}),

	// S2 geometry cell functions. A CellId is BIGINT UNSIGNED (uint64).
	// See docs/design/s2h3_funcs.md.
	strictBuiltin(S2_CELLID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsUint64, S2CellId),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsUint64, S2CellId),
	}),
	strictBuiltin(S2_CELLID_LEVEL, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsInt32, S2CellIdLevel),
	}),
	strictBuiltin(S2_CELLID_CENTER, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsGeometry, S2CellIdCenter),
	}),
	strictBuiltin(S2_CELLID_AREA, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsFloat64, S2CellIdArea),
	}),
	strictBuiltin(S2_CELLID_PARENT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64, types.T_int64}, returnsUint64, S2CellIdParent),
	}),
	strictBuiltin(S2_CELLID_EDGENEIGHBORS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsJSON, S2CellIdEdgeNeighbors),
	}),
	strictBuiltin(S2_CELLID_ALLNEIGHBORS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsJSON, S2CellIdAllNeighbors),
	}),
	strictBuiltin(S2_CELLID_ARENEIGHBORS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64, types.T_uint64}, returnsBool, S2CellIdAreNeighbors),
	}),

	// H3 hexagonal index functions. An H3Index is BIGINT UNSIGNED (uint64).
	// See docs/design/s2h3_funcs.md.
	strictBuiltin(H3_H3INDEX, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsUint64, H3H3Index),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsUint64, H3H3Index),
		scalarOverload(2, []types.T{types.T_geometry, types.T_int64}, returnsUint64, H3H3IndexWithRes),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_int64}, returnsUint64, H3H3IndexWithRes),
	}),
	strictBuiltin(H3_H3INDEX_RESOLUTION, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsInt32, H3H3IndexResolution),
	}),
	strictBuiltin(H3_H3INDEX_CENTER, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsGeometry, H3H3IndexCenter),
	}),
	strictBuiltin(H3_H3INDEX_BOUNDARY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsGeometry, H3H3IndexBoundary),
	}),
	strictBuiltin(H3_H3INDEX_PARENT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsUint64, H3H3IndexParent),
		scalarOverload(1, []types.T{types.T_uint64, types.T_int64}, returnsUint64, H3H3IndexParentAtRes),
	}),
	strictBuiltin(H3_H3INDEX_NEIGHBORS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsJSON, H3H3IndexNeighbors),
	}),
	strictBuiltin(H3_H3INDEX_ARENEIGHBORS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64, types.T_uint64}, returnsBool, H3H3IndexAreNeighbors),
	}),

	// Boolean overlay: st_union, st_intersection, st_difference, st_symdifference.
	strictBuiltin(ST_UNION, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StUnion),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StUnion),
	}),
	strictBuiltin(ST_INTERSECTION, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StIntersection),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StIntersection),
	}),
	strictBuiltin(ST_DIFFERENCE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StDifference),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StDifference),
	}),
	strictBuiltin(ST_SYMDIFFERENCE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, geometryResultType, StSymDifference),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, geometryResultType, StSymDifference),
	}),

	// Discrete curve distances: st_frechetdistance, st_hausdorffdistance.
	strictBuiltin(ST_FRECHETDISTANCE, spatialDistanceTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsFloat64, StFrechetDistance),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, returnsFloat32, StFrechetDistance32),
		scalarOverload(2, []types.T{types.T_geometry, types.T_geometry, types.T_varchar}, returnsFloat64, StFrechetDistanceWithUnit),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_geometry32, types.T_varchar}, returnsFloat32, StFrechetDistanceWithUnit32),
		scalarOverload(4, []types.T{types.T_geometry, types.T_geometry}, returnsFloat64, StFrechetDistanceGeodetic),
		scalarOverload(5, []types.T{types.T_geometry32, types.T_geometry32}, returnsFloat32, StFrechetDistanceGeodetic32),
	}),
	strictBuiltin(ST_HAUSDORFFDISTANCE, spatialDistanceTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsFloat64, StHausdorffDistance),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_geometry32}, returnsFloat32, StHausdorffDistance32),
		scalarOverload(2, []types.T{types.T_geometry, types.T_geometry, types.T_varchar}, returnsFloat64, StHausdorffDistanceWithUnit),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_geometry32, types.T_varchar}, returnsFloat32, StHausdorffDistanceWithUnit32),
		scalarOverload(4, []types.T{types.T_geometry, types.T_geometry}, returnsFloat64, StHausdorffDistanceGeodetic),
		scalarOverload(5, []types.T{types.T_geometry32, types.T_geometry32}, returnsFloat32, StHausdorffDistanceGeodetic32),
	}),

	// Linear referencing: st_lineinterpolatepoint(s), st_pointatdistance.
	strictBuiltin(ST_LINEINTERPOLATEPOINT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StLineInterpolatePoint),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StLineInterpolatePoint),
	}),
	strictBuiltin(ST_LINEINTERPOLATEPOINTS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StLineInterpolatePoints),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StLineInterpolatePoints),
	}),
	strictBuiltin(ST_POINTATDISTANCE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_float64}, geometryResultType, StPointAtDistance),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_float64}, geometryResultType, StPointAtDistance),
	}),

	// function `st_geomfromtext`
	strictBuiltin(ST_GEOMFROMTEXT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, geometryResultType, StGeomFromText),
		scalarOverload(1, []types.T{types.T_char}, geometryResultType, StGeomFromText),
		scalarOverload(2, []types.T{types.T_text}, geometryResultType, StGeomFromText),
		scalarOverload(3, []types.T{types.T_varchar, types.T_int64}, geometryResultType, StGeomFromTextWithSRID),
		scalarOverload(4, []types.T{types.T_char, types.T_int64}, geometryResultType, StGeomFromTextWithSRID),
		scalarOverload(5, []types.T{types.T_text, types.T_int64}, geometryResultType, StGeomFromTextWithSRID),
	}),

	// function `st_geometrytype`
	strictBuiltin(ST_GEOMETRYTYPE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsVarchar, StGeometryType),
		{
			// GEOMETRY32 reports the same type names; the type code lives
			// in the WKB header, independent of the float32/float64 width.
			overloadId: 1,
			args:       []types.T{types.T_geometry32},
			retType:    returnsVarchar,
			eval:       StGeometryType,
		},
	}),

	// function `st_x`
	strictBuiltin(ST_X, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsFloat64, StX),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsFloat32, StX32),
	}),

	// function `st_y`
	strictBuiltin(ST_Y, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsFloat64, StY),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsFloat32, StY32),
	}),

	// function `st_numgeometries`
	strictBuiltin(ST_NUMGEOMETRIES, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsInt64, StNumGeometries),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsInt64, StNumGeometries),
	}),

	// function `st_geometryn`
	strictBuiltin(ST_GEOMETRYN, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_int64}, geometryResultType, StGeometryN),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_int64}, geometryResultType, StGeometryN),
	}),

	// function `st_isempty`
	strictBuiltin(ST_ISEMPTY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsBool, StIsEmpty),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsBool, StIsEmpty),
	}),

	// function `st_distance`
	strictBuiltin(ST_DISTANCE, spatialDistanceTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsFloat64, StDistance),
		scalarOverload(1, []types.T{types.T_geometry, types.T_geometry, types.T_int64}, returnsFloat64, StDistanceWithSRID),
		scalarOverload(2, []types.T{types.T_geometry32, types.T_geometry32}, returnsFloat32, StDistance32),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_geometry32, types.T_int64}, returnsFloat32, StDistanceWithSRID32),
		scalarOverload(4, []types.T{types.T_geometry, types.T_geometry, types.T_varchar}, returnsFloat64, StDistanceWithUnit),
		scalarOverload(5, []types.T{types.T_geometry32, types.T_geometry32, types.T_varchar}, returnsFloat32, StDistanceWithUnit32),
	}),

	// function `st_srid`
	strictBuiltin(ST_SRID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsUint32, StSRID),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsUint32, StSRID),
		scalarOverload(2, []types.T{types.T_geometry, types.T_int64}, geometrySetSRIDResultType, StSRIDWithSRID),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_int64}, geometrySetSRIDResultType, StSRIDWithSRID),
	}),

	// function `st_length`
	strictBuiltin(ST_LENGTH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsFloat64, StLength),
		scalarOverload(1, []types.T{types.T_geometry, types.T_int64}, returnsFloat64, StLengthWithSRID),
		scalarOverload(2, []types.T{types.T_geometry32}, returnsFloat32, StLength32),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_int64}, returnsFloat32, StLengthWithSRID32),
	}),

	// function `st_area`
	strictBuiltin(ST_AREA, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsFloat64, StArea),
		scalarOverload(1, []types.T{types.T_geometry, types.T_int64}, returnsFloat64, StAreaWithSRID),
		scalarOverload(2, []types.T{types.T_geometry32}, returnsFloat32, StArea32),
		scalarOverload(3, []types.T{types.T_geometry32, types.T_int64}, returnsFloat32, StAreaWithSRID32),
	}),

	// function `st_contains`
	strictBuiltin(ST_CONTAINS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StContains),
	}),

	// function `st_within`
	strictBuiltin(ST_WITHIN, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StWithin),
	}),

	// function `st_intersects`
	strictBuiltin(ST_INTERSECTS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StIntersects),
	}),

	// function `st_disjoint`
	strictBuiltin(ST_DISJOINT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StDisjoint),
	}),

	// function `st_touches`
	strictBuiltin(ST_TOUCHES, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StTouches),
	}),

	// function `st_crosses`
	strictBuiltin(ST_CROSSES, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StCrosses),
	}),

	// function `st_overlaps`
	strictBuiltin(ST_OVERLAPS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StOverlaps),
	}),

	// function `st_equals`
	strictBuiltin(ST_EQUALS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StEquals),
	}),

	// function `st_covers`
	strictBuiltin(ST_COVERS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StCovers),
	}),

	// function `st_coveredby`
	strictBuiltin(ST_COVEREDBY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_geometry}, returnsBool, StCoveredBy),
	}),

	// function `st_startpoint`
	strictBuiltin(ST_STARTPOINT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StStartPoint),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StStartPoint),
	}),

	// function `st_endpoint`
	strictBuiltin(ST_ENDPOINT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StEndPoint),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StEndPoint),
	}),

	// function `st_pointn`
	strictBuiltin(ST_POINTN, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_int64}, geometryResultType, StPointN),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_int64}, geometryResultType, StPointN),
	}),

	// function `st_exteriorring`
	strictBuiltin(ST_EXTERIORRING, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StExteriorRing),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StExteriorRing),
	}),

	// function `st_numinteriorrings`
	strictBuiltin(ST_NUMINTERIORRINGS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsInt64, StNumInteriorRings),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsInt64, StNumInteriorRings),
	}),

	// function `st_interiorringn`
	strictBuiltin(ST_INTERIORRINGN, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry, types.T_int64}, geometryResultType, StInteriorRingN),
		scalarOverload(1, []types.T{types.T_geometry32, types.T_int64}, geometryResultType, StInteriorRingN),
	}),

	// function `st_numpoints`
	strictBuiltin(ST_NUMPOINTS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsInt64, StNumPoints),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsInt64, StNumPoints),
	}),

	// function `st_isclosed`
	strictBuiltin(ST_ISCLOSED, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsBool, StIsClosed),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsBool, StIsClosed),
	}),

	// function `st_iscollection`
	strictBuiltin(ST_ISCOLLECTION, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsBool, StIsCollection),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsBool, StIsCollection),
	}),

	// function `st_dimension`
	strictBuiltin(ST_DIMENSION, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsInt64, StDimension),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsInt64, StDimension),
	}),

	// function `st_issimple`
	strictBuiltin(ST_ISSIMPLE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsBool, StIsSimple),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsBool, StIsSimple),
	}),

	// function `st_isring`
	strictBuiltin(ST_ISRING, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsBool, StIsRing),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsBool, StIsRing),
	}),

	// function `st_envelope`
	strictBuiltin(ST_ENVELOPE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StEnvelope),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StEnvelope),
	}),

	// function `st_centroid`
	strictBuiltin(ST_CENTROID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StCentroid),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StCentroid),
	}),

	// function `st_boundary`
	strictBuiltin(ST_BOUNDARY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StBoundary),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StBoundary),
	}),

	// function `st_isvalid`
	strictBuiltin(ST_ISVALID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, returnsBool, StIsValid),
		scalarOverload(1, []types.T{types.T_geometry32}, returnsBool, StIsValid),
	}),

	// function `st_pointonsurface`
	strictBuiltin(ST_POINTONSURFACE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_geometry}, geometryResultType, StPointOnSurface),
		scalarOverload(1, []types.T{types.T_geometry32}, geometryResultType, StPointOnSurface),
	}),

	// function `soundex`
	strictBuiltin(SOUNDEX, jsonStringConsumerUnaryDomainTypeMatch, []overload{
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
	}),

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
			scalarOverload(1, []types.T{types.T_varchar, types.T_varchar}, returnsVarchar, SHA2StringLengthFunc),
		},
	},
}

var supportedArrayOperations = []FuncNew{

	// function `summation`
	strictBuiltin(SUMMATION, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_array_float32},
			retType: func(parameters []types.Type) types.Type {
				// NOTE summation(vecf32) --> float64
				return types.T_float64.ToType()
			},
			eval: SummationArray[float32],
		},
		scalarOverload(1, []types.T{types.T_array_float64}, returnsFloat64, SummationArray[float64]),
		scalarOverload(2, []types.T{types.T_array_bf16}, returnsFloat64, SummationNarrowArray[types.BF16]),
		scalarOverload(3, []types.T{types.T_array_float16}, returnsFloat64, SummationNarrowArray[types.Float16]),
		scalarOverload(4, []types.T{types.T_array_int8}, returnsFloat64, SummationNarrowArray[int8]),
		scalarOverload(5, []types.T{types.T_array_uint8}, returnsFloat64, SummationNarrowArray[uint8]),
	}),

	// function `l1_norm`
	strictBuiltin(L1_NORM, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_array_float32}, returnsFloat64, L1NormArray[float32]),
		scalarOverload(1, []types.T{types.T_array_float64}, returnsFloat64, L1NormArray[float64]),
		scalarOverload(2, []types.T{types.T_array_bf16}, returnsFloat64, L1NormNarrowArray[types.BF16]),
		scalarOverload(3, []types.T{types.T_array_float16}, returnsFloat64, L1NormNarrowArray[types.Float16]),
		scalarOverload(4, []types.T{types.T_array_int8}, returnsFloat64, L1NormNarrowArray[int8]),
		scalarOverload(5, []types.T{types.T_array_uint8}, returnsFloat64, L1NormNarrowArray[uint8]),
	}),

	// function `l2_norm`
	strictBuiltin(L2_NORM, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_array_float32}, returnsFloat64, L2NormArray[float32]),
		scalarOverload(1, []types.T{types.T_array_float64}, returnsFloat64, L2NormArray[float64]),
		scalarOverload(2, []types.T{types.T_array_bf16}, returnsFloat64, L2NormNarrowArray[types.BF16]),
		scalarOverload(3, []types.T{types.T_array_float16}, returnsFloat64, L2NormNarrowArray[types.Float16]),
		scalarOverload(4, []types.T{types.T_array_int8}, returnsFloat64, L2NormNarrowArray[int8]),
		scalarOverload(5, []types.T{types.T_array_uint8}, returnsFloat64, L2NormNarrowArray[uint8]),
	}),

	// function `vector_dims`
	strictBuiltin(VECTOR_DIMS, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_array_float32}, returnsInt64, VectorDimsArray[float32]),
		scalarOverload(1, []types.T{types.T_array_float64}, returnsInt64, VectorDimsArray[float64]),
		scalarOverload(2, []types.T{types.T_array_bf16}, returnsInt64, VectorDimsArray[types.BF16]),
		scalarOverload(3, []types.T{types.T_array_float16}, returnsInt64, VectorDimsArray[types.Float16]),
		scalarOverload(4, []types.T{types.T_array_int8}, returnsInt64, VectorDimsArray[int8]),
		scalarOverload(5, []types.T{types.T_array_uint8}, returnsInt64, VectorDimsArray[uint8]),
		scalarOverload(6, []types.T{types.T_array_float8}, returnsInt64, VectorDimsVecBlock),
		scalarOverload(7, []types.T{types.T_array_float4}, returnsInt64, VectorDimsVecBlock),
	}),

	// function `inner_product`
	{
		functionId: INNER_PRODUCT,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			scalarOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, returnsFloat64, InnerProductArray[float32]),
			scalarOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, returnsFloat64, InnerProductArray[float64]),
			scalarOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, returnsFloat64, InnerProductArrayViaF32[types.BF16]),
			scalarOverload(3, []types.T{types.T_array_float16, types.T_array_float16},
				returnsFloat64, InnerProductArrayViaF32[types.Float16]),
			scalarOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, returnsFloat64, InnerProductArrayViaF32[int8]),
			scalarOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, returnsFloat64, InnerProductArrayViaF32[uint8]),
		}, vecBlockBinaryOverloads(6, InnerProductVecBlock)...),
	},

	// function `cosine_similarity`
	{
		functionId: COSINE_SIMILARITY,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			scalarOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, returnsFloat64, CosineSimilarityArray[float32]),
			scalarOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, returnsFloat64, CosineSimilarityArray[float64]),
			scalarOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, returnsFloat64, CosineSimilarityArrayViaF32[types.BF16]),
			scalarOverload(3, []types.T{types.T_array_float16, types.T_array_float16},
				returnsFloat64, CosineSimilarityArrayViaF32[types.Float16]),
			scalarOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, returnsFloat64, CosineSimilarityArrayViaF32[int8]),
			scalarOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, returnsFloat64, CosineSimilarityArrayViaF32[uint8]),
		}, vecBlockBinaryOverloads(6, CosineSimilarityVecBlock)...),
	},

	// function `l1_distance`
	{
		functionId: L1_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			scalarOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, returnsFloat64, L1DistanceArray[float32]),
			scalarOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, returnsFloat64, L1DistanceArray[float64]),
			scalarOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, returnsFloat64, L1DistanceArrayViaF32[types.BF16]),
			scalarOverload(3, []types.T{types.T_array_float16, types.T_array_float16},
				returnsFloat64, L1DistanceArrayViaF32[types.Float16]),
			scalarOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, returnsFloat64, L1DistanceArrayViaF32[int8]),
			scalarOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, returnsFloat64, L1DistanceArrayViaF32[uint8]),
		}, vecBlockBinaryOverloads(6, L1DistanceVecBlock)...),
	},

	// function `l2_distance`
	{
		functionId: L2_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			scalarOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, returnsFloat64, L2DistanceArray[float32]),
			scalarOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, returnsFloat64, L2DistanceArray[float64]),
			scalarOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, returnsFloat64, L2DistanceArrayViaF32[types.BF16]),
			scalarOverload(3, []types.T{types.T_array_float16, types.T_array_float16},
				returnsFloat64, L2DistanceArrayViaF32[types.Float16]),
			scalarOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, returnsFloat64, L2DistanceArrayViaF32[int8]),
			scalarOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, returnsFloat64, L2DistanceArrayViaF32[uint8]),
		}, vecBlockBinaryOverloads(6, L2DistanceVecBlock)...),
	},

	// function `l2_distance_xc`
	strictBuiltin(L2_DISTANCE_XC, fixedTypeMatch, []overload{
		{
			overloadId:    0,
			args:          []types.T{types.T_array_float32, types.T_array_float32},
			retType:       returnsFloat64,
			newCallableOp: newXCallOp(XCALL_L2DISTANCE_F32),
		},
		{
			overloadId:    1,
			args:          []types.T{types.T_array_float64, types.T_array_float64},
			retType:       returnsFloat64,
			newCallableOp: newXCallOp(XCALL_L2DISTANCE_F64),
		},
	}),

	// function `l2_distance_sq`
	{
		functionId: L2_DISTANCE_SQ,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			scalarOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, returnsFloat64, L2DistanceSqArray[float32]),
			scalarOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, returnsFloat64, L2DistanceSqArray[float64]),
			scalarOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, returnsFloat64, L2DistanceSqArrayViaF32[types.BF16]),
			scalarOverload(3, []types.T{types.T_array_float16, types.T_array_float16},
				returnsFloat64, L2DistanceSqArrayViaF32[types.Float16]),
			scalarOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, returnsFloat64, L2DistanceSqArrayViaF32[int8]),
			scalarOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, returnsFloat64, L2DistanceSqArrayViaF32[uint8]),
		}, vecBlockBinaryOverloads(6, L2DistanceSqVecBlock)...),
	},

	// function `l2_distance_sq_xc`
	strictBuiltin(L2_DISTANCE_SQ_XC, fixedTypeMatch, []overload{
		{
			overloadId:    0,
			args:          []types.T{types.T_array_float32, types.T_array_float32},
			retType:       returnsFloat64,
			newCallableOp: newXCallOp(XCALL_L2DISTANCE_SQ_F32),
		},
		{
			overloadId:    1,
			args:          []types.T{types.T_array_float64, types.T_array_float64},
			retType:       returnsFloat64,
			newCallableOp: newXCallOp(XCALL_L2DISTANCE_SQ_F64),
		},
	}),

	// function `cosine_distance`
	{
		functionId: COSINE_DISTANCE,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: append([]overload{
			scalarOverload(0, []types.T{types.T_array_float32, types.T_array_float32}, returnsFloat64, CosineDistanceArray[float32]),
			scalarOverload(1, []types.T{types.T_array_float64, types.T_array_float64}, returnsFloat64, CosineDistanceArray[float64]),
			scalarOverload(2, []types.T{types.T_array_bf16, types.T_array_bf16}, returnsFloat64, CosineDistanceArrayViaF32[types.BF16]),
			scalarOverload(3, []types.T{types.T_array_float16, types.T_array_float16},
				returnsFloat64, CosineDistanceArrayViaF32[types.Float16]),
			scalarOverload(4, []types.T{types.T_array_int8, types.T_array_int8}, returnsFloat64, CosineDistanceArrayViaF32[int8]),
			scalarOverload(5, []types.T{types.T_array_uint8, types.T_array_uint8}, returnsFloat64, CosineDistanceArrayViaF32[uint8]),
		}, vecBlockBinaryOverloads(6, CosineDistanceVecBlock)...),
	},
	// function `vecblock_json`: the exact text of a vecf8/vecf4 value
	strictBuiltin(VECBLOCK_JSON, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_array_float8}, returnsText, VecBlockJSON),
		scalarOverload(1, []types.T{types.T_array_float4}, returnsText, VecBlockJSON),
	}),
	// function `vecblock_binary`: the stored cell of a vecf8/vecf4 value
	strictBuiltin(VECBLOCK_BINARY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_array_float8}, returnsBlob, VecBlockBinary),
		scalarOverload(1, []types.T{types.T_array_float4}, returnsBlob, VecBlockBinary),
	}),

	// function `normalize_l2`
	strictBuiltin(NORMALIZE_L2, fixedTypeMatch, []overload{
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
	}),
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
	strictBuiltin(ABS, fixedTypeMatchWithTemporalNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_int64}, returnsInt64, AbsInt64),
		scalarOverload(1, []types.T{types.T_uint64}, returnsUint64, AbsUInt64),
		scalarOverload(2, []types.T{types.T_float64}, returnsFloat64, AbsFloat64),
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
	}),
	// function `sqrt`
	strictBuiltin(SQRT, fixedTypeMatchWithTemporalNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInSqrt),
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
	}),
	// function `sign`
	strictBuiltin(SIGN, fixedTypeMatchWithTemporalNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_int64}, returnsInt64, SignInt64),
		scalarOverload(1, []types.T{types.T_uint64}, returnsInt64, SignUInt64),
		scalarOverload(2, []types.T{types.T_float64}, returnsInt64, SignFloat64),
		scalarOverload(3, []types.T{types.T_decimal64}, returnsInt64, SignDecimal64),
		scalarOverload(4, []types.T{types.T_decimal128}, returnsInt64, SignDecimal128),
		scalarOverload(5, []types.T{types.T_decimal256}, returnsInt64, SignDecimal256),
	}),
	// function `acos`
	strictBuiltin(ACOS, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInACos),
	}),

	// function `asin`
	strictBuiltin(ASIN, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInASin),
	}),

	// function `atan`
	strictBuiltin(ATAN, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInATan),

		scalarOverload(1, []types.T{types.T_float64, types.T_float64}, returnsFloat64, builtInATan2),
	}),

	// function `atan2`
	strictBuiltin(ATAN2, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64, types.T_float64}, returnsFloat64, builtInATan2),
	}),

	// function `degrees`
	strictBuiltin(DEGREES, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInDegrees),
	}),

	// function `radians`
	strictBuiltin(RADIANS, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInRadians),
	}),

	// function `bin`
	strictBuiltin(BIN, binTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint8}, binReturnType, Bin[uint8]),
		scalarOverload(1, []types.T{types.T_uint16}, binReturnType, Bin[uint16]),
		scalarOverload(2, []types.T{types.T_uint32}, binReturnType, Bin[uint32]),
		scalarOverload(3, []types.T{types.T_uint64}, binReturnType, Bin[uint64]),
		scalarOverload(4, []types.T{types.T_int8}, binReturnType, Bin[int8]),
		scalarOverload(5, []types.T{types.T_int16}, binReturnType, Bin[int16]),
		scalarOverload(6, []types.T{types.T_int32}, binReturnType, Bin[int32]),
		scalarOverload(7, []types.T{types.T_int64}, binReturnType, Bin[int64]),
		scalarOverload(8, []types.T{types.T_float32}, binReturnType, BinFloat[float32]),
		scalarOverload(9, []types.T{types.T_float64}, binReturnType, BinFloat[float64]),
		scalarOverload(10, []types.T{types.T_varchar}, returnsVarchar, BinString),
		{
			// BIN keeps a runtime-owned path for prepared parameters and
			// scalar types whose MySQL numeric representation is not a
			// fixed-width integer vector (BOOL, DECIMAL, and temporal types).
			overloadId: 11,
			args:       []types.T{types.T_any},
			retType:    binReturnType,
			eval:       BinDynamic,
		},
	}),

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
			scalarOverload(0, []types.T{types.T_uint8}, returnsUint64, BitCountInteger[uint8]),
			scalarOverload(1, []types.T{types.T_uint16}, returnsUint64, BitCountInteger[uint16]),
			scalarOverload(2, []types.T{types.T_uint32}, returnsUint64, BitCountInteger[uint32]),
			scalarOverload(3, []types.T{types.T_uint64}, returnsUint64, BitCountInteger[uint64]),
			scalarOverload(4, []types.T{types.T_int8}, returnsUint64, BitCountInteger[int8]),
			scalarOverload(5, []types.T{types.T_int16}, returnsUint64, BitCountInteger[int16]),
			scalarOverload(6, []types.T{types.T_int32}, returnsUint64, BitCountInteger[int32]),
			scalarOverload(7, []types.T{types.T_int64}, returnsUint64, BitCountInteger[int64]),
			scalarOverload(BitCountRoundedFloat32Overload, []types.T{types.T_float32}, returnsUint64, bitCountRoundedFloat[float32]),
			scalarOverload(BitCountRoundedFloat64Overload, []types.T{types.T_float64}, returnsUint64, bitCountRoundedFloat[float64]),
			scalarOverload(10, []types.T{types.T_decimal64}, returnsUint64, BitCountDecimal64),
			scalarOverload(11, []types.T{types.T_decimal128}, returnsUint64, BitCountDecimal128),
			scalarOverload(12, []types.T{types.T_decimal256}, returnsUint64, BitCountDecimal256),
			{
				overloadId: 13,
				args:       []types.T{types.T_varchar},
				// Values remain deterministic, but conversion diagnostics belong
				// to every evaluated row, including selected literal branches.
				rowScopedDiagnostics: true,
				retType:              returnsUint64,
				eval:                 BitCountNonBinaryString,
			},
			scalarOverload(14, []types.T{types.T_varbinary}, returnsUint64, BitCountBinaryString),
			scalarOverload(bitCountTruncatedFloat32Overload, []types.T{types.T_float32}, returnsUint64, bitCountTruncatedFloat[float32]),
			scalarOverload(bitCountTruncatedFloat64Overload, []types.T{types.T_float64}, returnsUint64, bitCountTruncatedFloat[float64]),
			{
				// Match the reference x86 FLOAT field conversion on signed overflow.
				overloadId: BitCountFloat32FieldOverload,
				args:       []types.T{types.T_float32},
				retType:    func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp:      func() scalarOp { return scalarOp{Eval: bitCountFloatField[float32](0x1p63, math.MinInt64, false)} },
			},
			{
				// DOUBLE field conversion emits one truncation warning per selected row
				// when MySQL's signed integer conversion clamps either boundary.
				overloadId:           BitCountFloat64FieldOverload,
				rowScopedDiagnostics: true,
				args:                 []types.T{types.T_float64},
				retType:              func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp: func() scalarOp {
					return scalarOp{Eval: bitCountFloatField[float64](0x1.fffffffffffffp62, math.MaxInt64, true)}
				},
			},
			{
				overloadId:           BitCountFloat32ExpressionOverload,
				args:                 []types.T{types.T_float32},
				rowScopedDiagnostics: true,
				retType:              returnsUint64,
				eval:                 bitCountFloatExpression[float32],
			},
			{
				overloadId:           BitCountFloat64ExpressionOverload,
				args:                 []types.T{types.T_float64},
				rowScopedDiagnostics: true,
				retType:              returnsUint64,
				eval:                 bitCountFloatExpression[float64],
			},
			{
				// Real literals clamp at 2^63 without a field warning.
				overloadId: BitCountFloat64LiteralOverload,
				args:       []types.T{types.T_float64},
				retType:    func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp: func() scalarOp {
					return scalarOp{Eval: bitCountFloatField[float64](0x1p63, math.MaxInt64, false)}
				},
			},
			{
				// MySQL rounds a REAL parameter, then converts to longlong.
				// Match the signed overflow result of that reference path.
				overloadId: BitCountFloat64ParamOverload,
				args:       []types.T{types.T_float64},
				retType:    func([]types.Type) types.Type { return types.T_uint64.ToType() },
				newOp: func() scalarOp {
					return scalarOp{Eval: bitCountFloatField[float64](0x1p63, math.MinInt64, false)}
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
			scalarOverload(0, []types.T{types.T_uint64}, returnsUint64, CeilUint64),
			scalarOverload(1, []types.T{types.T_uint64, types.T_int64}, returnsUint64, CeilUint64),
			scalarOverload(2, []types.T{types.T_int64}, returnsInt64, CeilInt64),
			scalarOverload(3, []types.T{types.T_int64, types.T_int64}, returnsInt64, CeilInt64),
			scalarOverload(4, []types.T{types.T_float64}, returnsFloat64, CeilFloat64),
			scalarOverload(5, []types.T{types.T_float64, types.T_int64}, returnsFloat64, CeilFloat64),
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
			scalarOverload(12, []types.T{types.T_varchar}, returnsFloat64, CeilStr),
		},
	},

	// function `cos`
	strictBuiltin(COS, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInCos),
	}),

	// function `cot`
	strictBuiltin(COT, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInCot),
	}),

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
				retType:    returnsUint64,
				newOp: func() scalarOp {
					return scalarOp{Eval: newCrc32ExecContext().builtInCrc32}
				},
			},
		},
	},

	// function `exp`
	strictBuiltin(EXP, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInExp),
	}),

	// function `floor`
	{
		functionId:        FLOOR,
		class:             plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           ceilFloorTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_uint64}, returnsUint64, FloorUInt64),
			scalarOverload(1, []types.T{types.T_uint64, types.T_int64}, returnsUint64, FloorUInt64),
			scalarOverload(2, []types.T{types.T_int64}, returnsInt64, FloorInt64),
			scalarOverload(3, []types.T{types.T_int64, types.T_int64}, returnsInt64, FloorInt64),
			scalarOverload(4, []types.T{types.T_float64}, returnsFloat64, FloorFloat64),
			scalarOverload(5, []types.T{types.T_float64, types.T_int64}, returnsFloat64, FloorFloat64),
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
			scalarOverload(12, []types.T{types.T_varchar}, returnsFloat64, FloorStr),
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
			scalarOverload(0, []types.T{types.T_varchar}, stringHexReturnType, HexString),
			scalarOverload(1, []types.T{types.T_char}, stringHexReturnType, HexString),
			scalarOverload(2, []types.T{types.T_int64}, numericHexReturnType, HexInt64),
			scalarOverload(3, []types.T{types.T_uint64}, numericHexReturnType, HexUint64),
			scalarOverload(4, []types.T{types.T_float32}, numericHexReturnType, HexLegacyFloat32),
			scalarOverload(5, []types.T{types.T_float64}, numericHexReturnType, HexLegacyFloat64),
			scalarOverload(6, []types.T{types.T_array_float32}, arrayHexReturnType, HexArray),
			scalarOverload(7, []types.T{types.T_array_float64}, arrayHexReturnType, HexArray),
			scalarOverload(HexMySQLNumericOverloadStart, []types.T{types.T_decimal64}, numericHexReturnType, HexDecimal64),
			scalarOverload(9, []types.T{types.T_decimal128}, numericHexReturnType, HexDecimal128),
			scalarOverload(10, []types.T{types.T_decimal256}, numericHexReturnType, HexDecimal256),
			scalarOverload(HexFloat32Overload, []types.T{types.T_float32}, numericHexReturnType, HexFloat32),
			scalarOverload(HexFloat64Overload, []types.T{types.T_float64}, numericHexReturnType, HexFloat64),
			scalarOverload(HexExplicitFloat32Overload, []types.T{types.T_float32}, numericHexReturnType, HexExplicitFloat32),
			scalarOverload(HexExplicitFloat64Overload, []types.T{types.T_float64}, numericHexReturnType, HexExplicitFloat64),
		},
	},

	// function `unhex`
	strictBuiltin(UNHEX, stringDomainFixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, unhexReturnType, Unhex),
	}),

	// function `md5`
	strictBuiltin(MD5, jsonStringConsumerUnaryFixedTypeMatch, []overload{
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
	}),

	// function `ln`
	strictBuiltin(LN, fixedTypeMatchWithBoolNumericCast, []overload{
		{
			overloadId:           0,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_float64},
			retType:              returnsFloat64,
			eval:                 builtInLn,
		},
	}),

	// function `log`
	strictBuiltin(LOG, fixedTypeMatchWithBoolNumericCast, []overload{
		{
			overloadId:           0,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_float64},
			retType:              returnsFloat64,
			eval:                 builtInLn,
		},
		{
			overloadId:           1,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_float64, types.T_float64},
			retType:              returnsFloat64,
			eval:                 builtInLog,
		},
	}),

	// function `log2`
	strictBuiltin(LOG2, fixedTypeMatchWithBoolNumericCast, []overload{
		{
			overloadId:           0,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_float64},
			retType:              returnsFloat64,
			eval:                 builtInLog2,
		},
	}),

	// function `log10`
	strictBuiltin(LOG10, fixedTypeMatchWithBoolNumericCast, []overload{
		{
			overloadId:           0,
			rowScopedDiagnostics: true,
			args:                 []types.T{types.T_float64},
			retType:              returnsFloat64,
			eval:                 builtInLog10,
		},
	}),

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
			scalarOverload(0, []types.T{}, returnsFloat64, Pi),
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
			scalarOverload(0, []types.T{types.T_float64, types.T_float64}, returnsFloat64, powerLegacy),
			scalarOverload(powerNullOnNonFiniteOverload, []types.T{types.T_float64, types.T_float64}, returnsFloat64, Power),
		},
	},

	// function `rand`, `rand(1)`
	strictBuiltin(RANDOM, fixedTypeMatch, []overload{

		{
			overloadId: 0,
			args:       nil,
			volatile:   true,
			retType:    returnsFloat64,
			eval:       builtInRand,
		},
	}),

	// function `round`
	{
		functionId:        ROUND,
		class:             plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatchWithTemporalNumericCast,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_uint64}, returnsUint64, RoundUint64),
			scalarOverload(1, []types.T{types.T_uint64, types.T_int64}, returnsUint64, RoundUint64),
			scalarOverload(2, []types.T{types.T_int64}, returnsInt64, RoundInt64),
			scalarOverload(3, []types.T{types.T_int64, types.T_int64}, returnsInt64, RoundInt64),
			scalarOverload(4, []types.T{types.T_float64}, returnsFloat64, RoundFloat64),
			scalarOverload(5, []types.T{types.T_float64, types.T_int64}, returnsFloat64, RoundFloat64),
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
			scalarOverload(0, []types.T{types.T_uint64}, returnsUint64, TruncateUint64),
			scalarOverload(1, []types.T{types.T_uint64, types.T_int64}, returnsUint64, TruncateUint64),
			scalarOverload(2, []types.T{types.T_int64}, returnsInt64, TruncateInt64),
			scalarOverload(3, []types.T{types.T_int64, types.T_int64}, returnsInt64, TruncateInt64),
			scalarOverload(4, []types.T{types.T_float64}, returnsFloat64, TruncateFloat64),
			scalarOverload(5, []types.T{types.T_float64, types.T_int64}, returnsFloat64, TruncateFloat64),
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
	strictBuiltin(SIN, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInSin),
	}),

	// function `sinh`
	strictBuiltin(SINH, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInSinh),
	}),

	// function `tan`
	strictBuiltin(TAN, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInTan),
	}),

	// function `tanh`
	strictBuiltin(TANH, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInTanh),
	}),

	// function `cosh`
	strictBuiltin(COSH, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInCosh),
	}),

	// function `asinh`
	strictBuiltin(ASINH, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInASinh),
	}),

	// function `acosh`
	strictBuiltin(ACOSH, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInACosh),
	}),

	// function `atanh`
	strictBuiltin(ATANH, fixedTypeMatchWithBoolNumericCast, []overload{
		scalarOverload(0, []types.T{types.T_float64}, returnsFloat64, builtInATanh),
	}),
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
	strictBuiltin(CONVERT_TZ, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_datetime, types.T_varchar, types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return types.T_datetime.ToTypeWithScale(parameters[0].Scale)
			},
			eval: ConvertTz,
		},
	}),

	// function `current_date`, `curdate`
	strictBuiltin(CURRENT_DATE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            nil,
			realTimeRelated: true,
			retType:         returnsDate,
			eval:            CurrentDate,
		},
	}),

	// function `utc_date`, `utc_date()`
	strictBuiltin(UTC_DATE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            nil,
			realTimeRelated: true,
			retType:         returnsDate,
			eval:            UtcDate,
		},
	}),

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
			scalarOverload(0, []types.T{types.T_date}, returnsDate, DateToDate),
			scalarOverload(1, []types.T{types.T_time}, returnsDate, TimeToDate),
			scalarOverload(2, []types.T{types.T_datetime}, returnsDate, DatetimeToDate),
			scalarOverload(3, []types.T{types.T_varchar}, returnsDate, DateStringToDate),
			scalarOverload(4, []types.T{types.T_char}, returnsDate, DateStringToDate),
		},
	},

	// function `date_add`
	strictBuiltin(DATE_ADD, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date, types.T_int64, types.T_int64}, returnsDate, DateAdd),
		{
			overloadId: 1,
			args:       []types.T{types.T_datetime, types.T_int64, types.T_int64},
			retType: func(parameters []types.Type) types.Type {
				return parameters[0]
			},
			eval: DatetimeAdd,
		},
		scalarOverload(2, []types.T{types.T_varchar, types.T_int64, types.T_int64}, returnsVarchar, DateStringAdd),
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
		scalarOverload(5, []types.T{types.T_time, types.T_int64, types.T_int64}, returnsTime, TimeAdd),
		scalarOverload(6, []types.T{types.T_text, types.T_int64, types.T_int64}, returnsText, DateStringAdd),
		scalarOverload(7, []types.T{types.T_int32, types.T_int64, types.T_int64}, returnsInt32, DateIntAdd),
		// Raw interval parsing is deterministic for its inputs. Keeping these
		// overloads foldable also lets statement-constant JOIN diagnostics
		// retain one execution owner; genuinely row-scoped inputs stay dynamic.
		scalarOverload(8, []types.T{types.T_time, types.T_varchar, types.T_int64}, returnsTime, TimeAddRaw),
		scalarOverload(9, []types.T{types.T_time, types.T_char, types.T_int64}, returnsTime, TimeAddRaw),
		scalarOverload(10, []types.T{types.T_time, types.T_text, types.T_int64}, returnsTime, TimeAddRaw),
		scalarOverload(11, []types.T{types.T_time, types.T_float32, types.T_int64}, returnsTime, TimeAddRaw),
		scalarOverload(12, []types.T{types.T_time, types.T_float64, types.T_int64}, returnsTime, TimeAddRaw),
		scalarOverload(13, []types.T{types.T_time, types.T_decimal64, types.T_int64}, returnsTime, TimeAddRaw),
		scalarOverload(14, []types.T{types.T_time, types.T_decimal128, types.T_int64}, returnsTime, TimeAddRaw),
		scalarOverload(15, []types.T{types.T_time, types.T_decimal256, types.T_int64}, returnsTime, TimeAddRaw),
	}),

	// function `date_format`
	strictBuiltin(DATE_FORMAT, incompleteDateFormatTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_datetime, types.T_varchar}, returnsVarchar, DateFormat),
		scalarOverload(1, []types.T{types.T_datetime, types.T_char}, returnsVarchar, DateFormat),
		scalarOverload(2, []types.T{types.T_varchar, types.T_varchar}, returnsVarchar, DateFormat),
	}),

	// function `time_format`
	strictBuiltin(TIME_FORMAT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_time, types.T_varchar}, returnsVarchar, TimeFormat),
		scalarOverload(1, []types.T{types.T_time, types.T_char}, returnsVarchar, TimeFormat),
	}),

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
			scalarOverload(7, []types.T{types.T_char, types.T_int64, types.T_char}, returnsVarchar, TimestampAddString),
		},
	},

	// function `date_sub`
	{
		functionId: DATE_SUB,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_date, types.T_int64, types.T_int64}, returnsDate, DateSub),
			{
				overloadId: 1,
				args:       []types.T{types.T_datetime, types.T_int64, types.T_int64},
				retType: func(parameters []types.Type) types.Type {
					return parameters[0]
				},
				eval: DatetimeSub,
			},
			scalarOverload(2, []types.T{types.T_varchar, types.T_int64, types.T_int64}, returnsVarchar, DateStringSub),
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
			scalarOverload(5, []types.T{types.T_text, types.T_int64, types.T_int64}, returnsText, DateStringSub),
			scalarOverload(6, []types.T{types.T_time, types.T_int64, types.T_int64}, returnsTime, TimeSub),
			scalarOverload(7, []types.T{types.T_int32, types.T_int64, types.T_int64}, returnsInt32, DateIntSub),
			scalarOverload(8, []types.T{types.T_time, types.T_varchar, types.T_int64}, returnsTime, TimeSubRaw),
			scalarOverload(9, []types.T{types.T_time, types.T_char, types.T_int64}, returnsTime, TimeSubRaw),
			scalarOverload(10, []types.T{types.T_time, types.T_text, types.T_int64}, returnsTime, TimeSubRaw),
			scalarOverload(11, []types.T{types.T_time, types.T_float32, types.T_int64}, returnsTime, TimeSubRaw),
			scalarOverload(12, []types.T{types.T_time, types.T_float64, types.T_int64}, returnsTime, TimeSubRaw),
			scalarOverload(13, []types.T{types.T_time, types.T_decimal64, types.T_int64}, returnsTime, TimeSubRaw),
			scalarOverload(14, []types.T{types.T_time, types.T_decimal128, types.T_int64}, returnsTime, TimeSubRaw),
			scalarOverload(15, []types.T{types.T_time, types.T_decimal256, types.T_int64}, returnsTime, TimeSubRaw),
		},
	},

	// function `datediff`
	strictBuiltin(DATEDIFF, incompleteDatediffTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_date, types.T_date},
			retType:         returnsInt64,
			eval:            builtInDateDiff,
		},
		scalarOverload(1, []types.T{types.T_varchar, types.T_varchar}, returnsInt64, stringDateDiff),
		scalarOverload(2, []types.T{types.T_varchar, types.T_date}, returnsInt64, stringDateDiff),
		scalarOverload(3, []types.T{types.T_date, types.T_varchar}, returnsInt64, stringDateDiff),
	}),

	// function `day`
	strictBuiltin(DAY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsUint8, DateToDay),
		scalarOverload(1, []types.T{types.T_datetime}, returnsUint8, DatetimeToDay),
		scalarOverload(2, []types.T{types.T_varchar}, returnsUint8, DateStringToDay),
	}),

	// function `day_of_year`
	strictBuiltin(DAYOFYEAR, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsInt32, DayOfYear),
	}),

	// function `from_unixtime`
	{
		functionId: FROM_UNIXTIME,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fromUnixTimeTypeCheck,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_int64}, fromUnixTimeReturnType, FromUnixTimeInt64),
			scalarOverload(1, []types.T{types.T_uint64}, fromUnixTimeReturnType, FromUnixTimeUint64),
			scalarOverload(2, []types.T{types.T_float64}, fromUnixTimeReturnType, FromUnixTimeFloat64),
			scalarOverload(3, []types.T{types.T_decimal256}, fromUnixTimeReturnType, FromUnixTimeDecimal256),
			scalarOverload(4, []types.T{types.T_int64, types.T_varchar}, returnsVarchar, FromUnixTimeInt64Format),
			scalarOverload(5, []types.T{types.T_uint64, types.T_varchar}, returnsVarchar, FromUnixTimeUint64Format),
			scalarOverload(6, []types.T{types.T_float64, types.T_varchar}, returnsVarchar, FromUnixTimeFloat64Format),
			scalarOverload(7, []types.T{types.T_decimal256, types.T_varchar}, returnsVarchar, FromUnixTimeDecimal256Format),
		},
	},

	// function `hour`
	strictBuiltin(HOUR, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_timestamp}, returnsUint8, TimestampToHour),
		scalarOverload(1, []types.T{types.T_datetime}, returnsUint8, DatetimeToHour),
		scalarOverload(2, []types.T{types.T_time}, returnsUint32, TimeToHour),
		scalarOverload(3, []types.T{types.T_varchar}, returnsUint32, StringToHour),
		scalarOverload(4, []types.T{types.T_char}, returnsUint32, StringToHour),
		scalarOverload(5, []types.T{types.T_text}, returnsUint32, StringToHour),
	}),

	// function `minute`
	strictBuiltin(MINUTE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_timestamp}, returnsUint8, TimestampToMinute),
		scalarOverload(1, []types.T{types.T_datetime}, returnsUint8, DatetimeToMinute),
		scalarOverload(2, []types.T{types.T_time}, returnsUint8, TimeToMinute),
		scalarOverload(3, []types.T{types.T_varchar}, returnsUint8, StringToMinute),
		scalarOverload(4, []types.T{types.T_char}, returnsUint8, StringToMinute),
		scalarOverload(5, []types.T{types.T_text}, returnsUint8, StringToMinute),
	}),

	// function `mo_log_date`
	strictBuiltin(MO_LOG_DATE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar},
			retType:         returnsDate,
			eval:            builtInMoLogDate,
		},
	}),

	// function `purge_log`
	strictBuiltin(PURGE_LOG, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_date},
			retType:    returnsVarchar,
			eval:       builtInPurgeLog,
		},
	}),

	// function `mo_admin_name`
	strictBuiltin(MO_ADMIN_NAME, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_int64},
			retType:    returnsVarchar,
			eval:       builtInInternalGetAdminName,
		},
	}),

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
				retType:    returnsVarchar,
				eval:       MoFeatureRegistryUpsert,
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
				retType:    returnsVarchar,
				eval:       MoFeatureLimitUpsert,
			},
		},
	},

	// function `mo_cu`
	strictBuiltin(MO_CU, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_int64},
			retType:    returnsFloat64,
			eval:       buildInMOCU,
		},
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
			retType:    returnsFloat64,
			eval:       buildInMOCU,
		},
	}),
	strictBuiltin(MO_CU_V1, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_int64},
			retType:    returnsFloat64,
			eval:       buildInMOCUv1,
		},
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_int64, types.T_varchar},
			retType:    returnsFloat64,
			eval:       buildInMOCUv1,
		},
	}),

	// function `mo_explain_phy`
	strictBuiltin(MO_EXPLAIN_PHY, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_varchar},
			retType:         returnsVarchar,
			eval:            buildInM0ExplainPhy,
		},
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_text, types.T_varchar},
			retType:         returnsVarchar,
			eval:            buildInM0ExplainPhy,
		},
	}),

	// function `month`
	strictBuiltin(MONTH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsUint8, DateToMonth),
		scalarOverload(1, []types.T{types.T_datetime}, returnsUint8, DatetimeToMonth),
		scalarOverload(2, []types.T{types.T_varchar}, returnsUint8, DateStringToMonth),
	}),

	// function `time_to_sec`
	strictBuiltin(TIME_TO_SEC, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_time}, returnsInt64, TimeToSec),
	}),

	// function `quarter`
	strictBuiltin(QUARTER, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsUint8, DateToQuarter),
		scalarOverload(1, []types.T{types.T_datetime}, returnsUint8, DatetimeToQuarter),
		scalarOverload(2, []types.T{types.T_timestamp}, returnsUint8, TimestampToQuarter),
		scalarOverload(3, []types.T{types.T_varchar}, returnsUint8, DateStringToQuarter),
	}),

	// function `second`
	strictBuiltin(SECOND, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_timestamp}, returnsUint8, TimestampToSecond),
		scalarOverload(1, []types.T{types.T_datetime}, returnsUint8, DatetimeToSecond),
		scalarOverload(2, []types.T{types.T_time}, returnsUint8, TimeToSecond),
		scalarOverload(3, []types.T{types.T_varchar}, returnsUint8, StringToSecond),
		scalarOverload(4, []types.T{types.T_char}, returnsUint8, StringToSecond),
		scalarOverload(5, []types.T{types.T_text}, returnsUint8, StringToSecond),
	}),

	// function `dayname`
	strictBuiltin(DAYNAME, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsVarchar, DateToDayName),
		scalarOverload(1, []types.T{types.T_datetime}, returnsVarchar, DatetimeToDayName),
		scalarOverload(2, []types.T{types.T_timestamp}, returnsVarchar, TimestampToDayName),
		scalarOverload(3, []types.T{types.T_varchar}, returnsVarchar, DateStringToDayName),
	}),

	// function `monthname`
	strictBuiltin(MONTHNAME, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsVarchar, DateToMonthName),
		scalarOverload(1, []types.T{types.T_datetime}, returnsVarchar, DatetimeToMonthName),
		scalarOverload(2, []types.T{types.T_timestamp}, returnsVarchar, TimestampToMonthName),
		scalarOverload(3, []types.T{types.T_varchar}, returnsVarchar, DateStringToMonthName),
	}),

	// function `dayofmonth`
	strictBuiltin(DAYOFMONTH, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsUint8, DateToDay),
		scalarOverload(1, []types.T{types.T_datetime}, returnsUint8, DatetimeToDay),
		scalarOverload(2, []types.T{types.T_timestamp}, returnsUint8, TimestampToDay),
		scalarOverload(3, []types.T{types.T_varchar}, returnsUint8, DateStringToDay),
	}),

	// function `microsecond`
	strictBuiltin(MICROSECOND, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_timestamp}, returnsInt64, TimestampToMicrosecond),
		scalarOverload(1, []types.T{types.T_datetime}, returnsInt64, DatetimeToMicrosecond),
		scalarOverload(2, []types.T{types.T_time}, returnsInt64, TimeToMicrosecond),
		scalarOverload(3, []types.T{types.T_varchar}, returnsInt64, StringToMicrosecond),
		scalarOverload(4, []types.T{types.T_char}, returnsInt64, StringToMicrosecond),
		scalarOverload(5, []types.T{types.T_text}, returnsInt64, StringToMicrosecond),
	}),

	// function `str_to_date`, `to_date`
	strictBuiltin(STR_TO_DATE, fixedTypeMatch, []overload{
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
			retType:              returnsDate,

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
	}),

	// function `time`
	strictBuiltin(TIME, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_time},
			retType: func(parameters []types.Type) types.Type {
				return types.T_time.ToTypeWithScale(parameters[0].Scale)
			},
			eval: TimeToTime,
		},
		scalarOverload(1, []types.T{types.T_date}, returnsTime, DateToTime),
		{
			overloadId: 2,
			args:       []types.T{types.T_datetime},
			retType: func(parameters []types.Type) types.Type {
				return types.T_time.ToTypeWithScale(parameters[0].Scale)
			},
			eval: DatetimeToTime,
		},
		scalarOverload(3, []types.T{types.T_int64}, returnsTime, Int64ToTime),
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
	}),

	// function `timediff`
	strictBuiltin(TIMEDIFF, fixedTypeMatch, []overload{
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
	}),

	// function `timestamp`
	{
		functionId:       TIMESTAMP,
		class:            plan.Function_STRICT,
		layout:           STANDARD_FUNCTION,
		checkFn:          timestampPairTypeCheck,
		bindingOverloads: []int{6, 7, 8, 9, 10, 5},

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_date}, returnsTimestamp, DateToTimestamp),
			scalarOverload(1, []types.T{types.T_datetime}, returnsTimestamp, DatetimeToTimestamp),
			scalarOverload(2, []types.T{types.T_timestamp}, returnsTimestamp, TimestampToTimestamp),
			scalarOverload(3, []types.T{types.T_varchar}, returnsTimestamp, DateStringToTimestamp),
			scalarOverload(4, []types.T{types.T_char}, returnsTimestamp, DateStringToTimestamp),
			scalarOverload(5, []types.T{types.T_any, types.T_any}, timestampPairReturnType, timestampWithTime),
			scalarOverload(6, []types.T{types.T_date}, timestampPairReturnType, timestampAsDatetime),
			scalarOverload(7, []types.T{types.T_datetime}, timestampPairReturnType, timestampAsDatetime),
			scalarOverload(8, []types.T{types.T_timestamp}, timestampPairReturnType, timestampAsDatetime),
			scalarOverload(9, []types.T{types.T_varchar}, timestampPairReturnType, timestampAsDatetime),
			scalarOverload(10, []types.T{types.T_char}, timestampPairReturnType, timestampAsDatetime),
		},
	},

	// function `timestampdiff`
	strictBuiltin(TIMESTAMPDIFF, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_datetime, types.T_datetime}, returnsInt64, TimestampDiff),
		scalarOverload(1, []types.T{types.T_varchar, types.T_date, types.T_date}, returnsInt64, TimestampDiffDate),
		scalarOverload(2, []types.T{types.T_varchar, types.T_timestamp, types.T_timestamp}, returnsInt64, TimestampDiffTimestamp),
		scalarOverload(3, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, returnsInt64, TimestampDiffString),
		scalarOverload(4, []types.T{types.T_char, types.T_datetime, types.T_datetime}, returnsInt64, TimestampDiff),
		scalarOverload(5, []types.T{types.T_char, types.T_date, types.T_date}, returnsInt64, TimestampDiffDate),
		scalarOverload(6, []types.T{types.T_char, types.T_timestamp, types.T_timestamp}, returnsInt64, TimestampDiffTimestamp),
		scalarOverload(7, []types.T{types.T_char, types.T_varchar, types.T_varchar}, returnsInt64, TimestampDiffString),
		scalarOverload(8, []types.T{types.T_varchar, types.T_date, types.T_varchar}, returnsInt64, TimestampDiffDateString),
		scalarOverload(9, []types.T{types.T_varchar, types.T_varchar, types.T_date}, returnsInt64, TimestampDiffStringDate),
		scalarOverload(10, []types.T{types.T_varchar, types.T_timestamp, types.T_date}, returnsInt64, TimestampDiffTimestampDate),
		scalarOverload(11, []types.T{types.T_varchar, types.T_date, types.T_timestamp}, returnsInt64, TimestampDiffDateTimestamp),
	}),

	// function `to_days`
	strictBuiltin(TO_DAYS, incompleteToDaysTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_datetime}, returnsInt64, builtInToDays),
		scalarOverload(1, []types.T{types.T_varchar}, returnsInt64, stringToDays),
	}),

	// function `from_days`
	{
		functionId:        FROM_DAYS,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_int64}, returnsDate, builtInFromDays),
		},
	},

	// function `get_format`
	strictBuiltin(GET_FORMAT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsVarchar, GetFormat),
		scalarOverload(1, []types.T{types.T_char, types.T_char}, returnsVarchar, GetFormat),
		scalarOverload(2, []types.T{types.T_varchar, types.T_char}, returnsVarchar, GetFormat),
		scalarOverload(3, []types.T{types.T_char, types.T_varchar}, returnsVarchar, GetFormat),
	}),

	// function `to_seconds`
	strictBuiltin(TO_SECONDS, incompleteToSecondsTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_datetime}, returnsInt64, builtInToSeconds),
		scalarOverload(1, []types.T{types.T_varchar}, returnsInt64, stringToSeconds),
	}),

	// function `unix_timestamp`
	strictBuiltin(UNIX_TIMESTAMP, unixTimestampTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{},
			retType:         returnsInt64,
			eval:            builtInUnixTimestamp,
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
			retType:         returnsInt64,
			eval:            builtInUnixTimestampVarcharToInt64Legacy,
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
			retType:         returnsInt64,
			eval:            builtInUnixTimestampVarcharToInt64,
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
	}),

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
				retType:         returnsInt32,
				eval:            DateToWeek,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_datetime},
				realTimeRelated: true,
				retType:         returnsInt32,
				eval:            DatetimeToWeek,
			},
			scalarOverload(2, []types.T{types.T_date, types.T_int64}, returnsInt32, DateToWeek),
			scalarOverload(3, []types.T{types.T_datetime, types.T_int64}, returnsInt32, DatetimeToWeek),
			{overloadId: 4, args: []types.T{types.T_varchar}, realTimeRelated: true, retType: returnsInt32, eval: stringWeek},
			scalarOverload(5, []types.T{types.T_varchar, types.T_int64}, returnsInt32, stringWeek),
		},
	},

	// function `weekofyear`
	strictBuiltin(WEEKOFYEAR, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsInt64, DateToWeekOfYear),
		scalarOverload(1, []types.T{types.T_datetime}, returnsInt64, DatetimeToWeekOfYear),
		scalarOverload(2, []types.T{types.T_timestamp}, returnsInt64, TimestampToWeekOfYear),
		scalarOverload(3, []types.T{types.T_varchar}, returnsInt64, DateStringToWeekOfYear),
	}),

	// function `weekday`
	strictBuiltin(WEEKDAY, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsInt64, DateToWeekday),
		scalarOverload(1, []types.T{types.T_datetime}, returnsInt64, DatetimeToWeekday),
	}),

	// function `dayofweek`
	strictBuiltin(DAYOFWEEK, incompleteDayofweekTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_date}, returnsInt64, DateToDayOfWeek),
		scalarOverload(1, []types.T{types.T_datetime}, returnsInt64, DatetimeToDayOfWeek),
		scalarOverload(2, []types.T{types.T_timestamp}, returnsInt64, TimestampToDayOfWeek),
		scalarOverload(3, []types.T{types.T_varchar}, returnsInt64, stringDayOfWeek),
	}),

	// function `yearweek`
	{
		functionId:        YEARWEEK,
		class:             plan.Function_STRICT,
		integerParameters: []integerParameter{{position: 1, target: types.T_int64}},
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_date}, returnsInt64, YearWeekDate),
			scalarOverload(1, []types.T{types.T_date, types.T_int64}, returnsInt64, YearWeekDate),
			scalarOverload(2, []types.T{types.T_datetime}, returnsInt64, YearWeekDatetime),
			scalarOverload(3, []types.T{types.T_datetime, types.T_int64}, returnsInt64, YearWeekDatetime),
			scalarOverload(4, []types.T{types.T_timestamp}, returnsInt64, YearWeekTimestamp),
			scalarOverload(5, []types.T{types.T_timestamp, types.T_int64}, returnsInt64, YearWeekTimestamp),
			scalarOverload(6, []types.T{types.T_varchar}, returnsInt64, YearWeekString),
			scalarOverload(7, []types.T{types.T_varchar, types.T_int64}, returnsInt64, YearWeekString),
			scalarOverload(8, []types.T{types.T_char}, returnsInt64, YearWeekString),
			scalarOverload(9, []types.T{types.T_char, types.T_int64}, returnsInt64, YearWeekString),
			scalarOverload(10, []types.T{types.T_text}, returnsInt64, YearWeekString),
			scalarOverload(11, []types.T{types.T_text, types.T_int64}, returnsInt64, YearWeekString),
		},
	},

	// function `year`
	{
		functionId: YEAR,
		class:      plan.Function_STRICT | plan.Function_ZONEMAPPABLE,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_date}, returnsInt64, DateToYear),
			scalarOverload(1, []types.T{types.T_datetime}, returnsInt64, DatetimeToYear),
			scalarOverload(2, []types.T{types.T_varchar}, returnsInt64, DateStringToYear),
		},
	},

	// XML errors/warnings belong to execution, including literal-only queries.
	strictBuiltin(EXTRACTVALUE, xmlFunctionCheck, []overload{{overloadId: 0, args: []types.T{types.T_varchar, types.T_varchar},
		volatile: true, executionStable: true, retType: xmlFunctionReturnType, eval: ExtractValue}}),
	strictBuiltin(UPDATEXML, xmlFunctionCheck, []overload{{overloadId: 0, args: []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
		volatile: true, executionStable: true, retType: xmlFunctionReturnType, eval: UpdateXML}}),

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
			scalarOverload(1, []types.T{types.T_varchar, types.T_date}, returnsDate, DateTruncDate),
			scalarOverload(2, []types.T{types.T_varchar, types.T_timestamp}, returnsTimestamp, DateTruncTimestamp),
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
	strictBuiltin(ADD_FAULT_POINT, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_int64, types.T_varchar},
			retType:    returnsBool,
			eval:       AddFaultPoint,
		},
	}),

	// function `disable_fault_injection`
	{
		functionId: DISABLE_FAULT_INJECTION,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{}, returnsBool, DisableFaultInjection),
		},
	},

	// function `enable_fault_injection`
	{
		functionId: ENABLE_FAULT_INJECTION,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{}, returnsBool, EnableFaultInjection),
		},
	},

	// function `fault_inject`
	strictBuiltin(FAULT_INJECT, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            FaultInject,
		},
	}),

	// function `mo_logtail_applied_time`
	strictBuiltin(MO_LOGTAIL_APPLIED_TIME, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            moLogtailAppliedTime,
		},
	}),

	// function `mo_ctl`
	strictBuiltin(MO_CTL, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            MoCtl,
		},
	}),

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
				retType:    returnsVarchar,
				eval:       MoEnableMemUsageDetail,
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
				retType:    returnsVarchar,
				eval:       MoDisableMemUsageDetail,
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
				retType:    returnsBool,
				eval:       RemoveFaultPoint,
			},
		},
	},

	// function `sleep`
	strictBuiltin(SLEEP, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_uint64},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsUint8,
			eval:            Sleep[uint64],
		},
		{
			overloadId:      0,
			args:            []types.T{types.T_float64},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsUint8,
			eval:            Sleep[float64],
		},
	}),
	// function `get_lock`
	strictBuiltin(GET_LOCK, userLevelLockTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_float64},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            GetLock,
		},
		{
			overloadId:      1,
			args:            []types.T{types.T_varchar, types.T_decimal64},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            GetLock,
		},
		{
			overloadId:      2,
			args:            []types.T{types.T_varchar, types.T_decimal128},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            GetLock,
		},
		{
			overloadId:      3,
			args:            []types.T{types.T_varchar, types.T_decimal256},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            GetLock,
		},
	}),

	// function `release_lock`
	strictBuiltin(RELEASE_LOCK, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            ReleaseLock,
		},
	}),

	// function `is_free_lock`
	strictBuiltin(IS_FREE_LOCK, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            IsFreeLock,
		},
	}),

	// function `is_used_lock`
	strictBuiltin(IS_USED_LOCK, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsUint64,
			eval:            IsUsedLock,
		},
	}),

	// function `release_all_locks`
	strictBuiltin(RELEASE_ALL_LOCKS, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            ReleaseAllLocks,
		},
	}),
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
				retType:         returnsInt64,
				eval:            TriggerFaultPoint,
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
				retType:         returnsInt64,
				eval:            Divisor,
			},
		},
	},

	// function `LAST_DAY`
	strictBuiltin(LAST_DAY, lastDayTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsDate, LastDay),
		scalarOverload(1, []types.T{types.T_char}, returnsDate, LastDay),
		scalarOverload(2, []types.T{types.T_date}, returnsDate, LastDay),
		scalarOverload(3, []types.T{types.T_datetime}, returnsDate, LastDay),
	}),

	// function `MAKEDATE`
	{
		functionId:        MAKEDATE,
		class:             plan.Function_STRICT,
		layout:            STANDARD_FUNCTION,
		checkFn:           fixedTypeMatch,
		integerParameters: []integerParameter{{position: 0, target: types.T_int64}, {position: 1, target: types.T_int64}},
		bindingOverloads:  []int{2},
		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsVarchar, MakeDateString),
			scalarOverload(MakeDateIntegerOverload, []types.T{types.T_int64, types.T_int64}, returnsVarchar, makeDateInteger),
			scalarOverload(2, []types.T{types.T_int64, types.T_int64}, returnsDate, makeDateIntegerDate),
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
			scalarOverload(0, []types.T{types.T_int64, types.T_int64, types.T_int64}, makeTimeReturnType, MakeTime),
			scalarOverload(1, []types.T{types.T_uint64, types.T_uint64, types.T_uint64}, makeTimeReturnType, MakeTime),
			scalarOverload(2, []types.T{types.T_float64, types.T_float64, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(3, []types.T{types.T_int32, types.T_int32, types.T_int32}, makeTimeReturnType, MakeTime),
			scalarOverload(4, []types.T{types.T_uint32, types.T_uint32, types.T_uint32}, makeTimeReturnType, MakeTime),
			scalarOverload(5, []types.T{types.T_varchar, types.T_float64, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(6, []types.T{types.T_float64, types.T_varchar, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(7, []types.T{types.T_varchar, types.T_varchar, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(8, []types.T{types.T_float64, types.T_float64, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(9, []types.T{types.T_varchar, types.T_float64, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(10, []types.T{types.T_float64, types.T_varchar, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(11, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(12, []types.T{types.T_decimal128, types.T_float64, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(13, []types.T{types.T_decimal128, types.T_varchar, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(14, []types.T{types.T_decimal128, types.T_decimal128, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(15, []types.T{types.T_decimal128, types.T_float64, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(16, []types.T{types.T_decimal128, types.T_varchar, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(17, []types.T{types.T_decimal128, types.T_decimal128, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(18, []types.T{types.T_float64, types.T_decimal128, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(19, []types.T{types.T_varchar, types.T_decimal128, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(20, []types.T{types.T_float64, types.T_decimal128, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(21, []types.T{types.T_varchar, types.T_decimal128, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(22, []types.T{types.T_decimal256, types.T_float64, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(23, []types.T{types.T_decimal256, types.T_varchar, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(24, []types.T{types.T_decimal256, types.T_decimal128, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(25, []types.T{types.T_decimal256, types.T_decimal256, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(26, []types.T{types.T_decimal256, types.T_float64, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(27, []types.T{types.T_decimal256, types.T_varchar, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(28, []types.T{types.T_decimal256, types.T_decimal128, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(29, []types.T{types.T_decimal256, types.T_decimal256, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(30, []types.T{types.T_float64, types.T_decimal256, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(31, []types.T{types.T_varchar, types.T_decimal256, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(32, []types.T{types.T_decimal128, types.T_decimal256, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(33, []types.T{types.T_float64, types.T_decimal256, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(34, []types.T{types.T_varchar, types.T_decimal256, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(35, []types.T{types.T_decimal128, types.T_decimal256, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(MakeTimeIntegerFloatOverload, []types.T{types.T_int64, types.T_int64, types.T_float64}, makeTimeReturnType, MakeTime),
			scalarOverload(MakeTimeIntegerExactOverload, []types.T{types.T_int64, types.T_int64, types.T_varchar}, makeTimeReturnType, MakeTime),
			scalarOverload(MakeTimeIntegerUnsignedOverload, []types.T{types.T_int64, types.T_int64, types.T_uint64},
				makeTimeReturnType, MakeTime),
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
			scalarOverload(0, []types.T{types.T_int64, types.T_int64}, returnsInt64, PeriodAdd),
			scalarOverload(1, []types.T{types.T_uint64, types.T_int64}, returnsInt64, PeriodAdd),
			scalarOverload(2, []types.T{types.T_int64, types.T_uint64}, returnsInt64, PeriodAdd),
			scalarOverload(3, []types.T{types.T_uint64, types.T_uint64}, returnsInt64, PeriodAdd),
			scalarOverload(4, []types.T{types.T_float64, types.T_int64}, returnsInt64, PeriodAdd),
			scalarOverload(5, []types.T{types.T_int64, types.T_float64}, returnsInt64, PeriodAdd),
			scalarOverload(6, []types.T{types.T_float64, types.T_float64}, returnsInt64, PeriodAdd),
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
			scalarOverload(0, []types.T{types.T_int64, types.T_int64}, returnsInt64, PeriodDiff),
			scalarOverload(1, []types.T{types.T_uint64, types.T_int64}, returnsInt64, PeriodDiff),
			scalarOverload(2, []types.T{types.T_int64, types.T_uint64}, returnsInt64, PeriodDiff),
			scalarOverload(3, []types.T{types.T_uint64, types.T_uint64}, returnsInt64, PeriodDiff),
			scalarOverload(4, []types.T{types.T_float64, types.T_int64}, returnsInt64, PeriodDiff),
			scalarOverload(5, []types.T{types.T_int64, types.T_float64}, returnsInt64, PeriodDiff),
			scalarOverload(6, []types.T{types.T_float64, types.T_float64}, returnsInt64, PeriodDiff),
		},
	},

	// function `sec_to_time`
	strictBuiltin(SEC_TO_TIME, secToTimeCheck, []overload{
		scalarOverload(0, []types.T{types.T_int64}, secToTimeReturnType, SecToTime),
		scalarOverload(1, []types.T{types.T_uint64}, secToTimeReturnType, SecToTime),
		scalarOverload(2, []types.T{types.T_float64}, secToTimeReturnType, SecToTime),
		scalarOverload(3, []types.T{types.T_varchar}, secToTimeReturnType, SecToTime),
		scalarOverload(secToTimeTemporalFloatOverload, []types.T{types.T_float64}, secToTimeTemporalReturnType, SecToTime),
	}),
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
	strictBuiltin(TIMESTAMPADD_SECOND_INTERVAL, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsInt64, TimestampAddSecondInterval),
		scalarOverload(1, []types.T{types.T_char}, returnsInt64, TimestampAddSecondInterval),
		scalarOverload(2, []types.T{types.T_text}, returnsInt64, TimestampAddSecondInterval),
		scalarOverload(3, []types.T{types.T_float32}, returnsInt64, TimestampAddSecondInterval),
		scalarOverload(4, []types.T{types.T_float64}, returnsInt64, TimestampAddSecondInterval),
		scalarOverload(5, []types.T{types.T_decimal64}, returnsInt64, TimestampAddSecondInterval),
		scalarOverload(6, []types.T{types.T_decimal128}, returnsInt64, TimestampAddSecondInterval),
		scalarOverload(7, []types.T{types.T_decimal256}, returnsInt64, TimestampAddSecondInterval),
	}),
	strictBuiltin(TO_INTERVAL_MICROSECOND, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_int64}, returnsInt64, ToIntervalMicrosecond),
		scalarOverload(1, []types.T{types.T_char, types.T_int64}, returnsInt64, ToIntervalMicrosecond),
		scalarOverload(2, []types.T{types.T_text, types.T_int64}, returnsInt64, ToIntervalMicrosecond),
		scalarOverload(3, []types.T{types.T_float32, types.T_int64}, returnsInt64, ToIntervalMicrosecond),
		scalarOverload(4, []types.T{types.T_float64, types.T_int64}, returnsInt64, ToIntervalMicrosecond),
		scalarOverload(5, []types.T{types.T_decimal64, types.T_int64}, returnsInt64, ToIntervalMicrosecond),
		scalarOverload(6, []types.T{types.T_decimal128, types.T_int64}, returnsInt64, ToIntervalMicrosecond),
		scalarOverload(7, []types.T{types.T_decimal256, types.T_int64}, returnsInt64, ToIntervalMicrosecond),
	}),
	// Internal helper used by the interval binder for dynamic string values.
	strictBuiltin(TO_INTERVAL, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar, types.T_int64}, returnsInt64, ToInterval),
		scalarOverload(1, []types.T{types.T_char, types.T_int64}, returnsInt64, ToInterval),
		scalarOverload(2, []types.T{types.T_text, types.T_int64}, returnsInt64, ToInterval),
	}),

	// function `build_version`
	strictBuiltin(BUILD_VERSION, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            nil,
			realTimeRelated: true,
			retType:         returnsTimestamp,
			eval:            BuildVersion,
		},
	}),

	// function `charset`
	{
		functionId: CHARSET,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    charsetAndCollationTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_any}, returnsVarchar, Charset),
		},
	},

	// function `collation`
	{
		functionId: COLLATION,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    charsetAndCollationTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_any}, returnsVarchar, Collation),
		},
	},

	// IP conversion and classification functions depend only on their operands.
	// Keep every overload foldable so they can be used in generated columns.
	// function `inet6_aton`
	strictBuiltin(INET6_ATON, fixedTypeMatch, []overload{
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
	}),

	// function `inet6_ntoa`
	strictBuiltin(INET6_NTOA, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varbinary}, inet6NtoaReturnType, Inet6Ntoa),
		scalarOverload(1, []types.T{types.T_binary}, inet6NtoaReturnType, Inet6Ntoa),
		scalarOverload(2, []types.T{types.T_blob}, inet6NtoaReturnType, Inet6Ntoa),
	}),

	// function `inet_aton`
	strictBuiltin(INET_ATON, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsUint64, InetAton),
		scalarOverload(1, []types.T{types.T_char}, returnsUint64, InetAton),
		scalarOverload(2, []types.T{types.T_text}, returnsUint64, InetAton),
	}),

	// function `inet_ntoa`
	strictBuiltin(INET_NTOA, inetNtoaTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, inetNtoaReturnType, InetNtoa),
		scalarOverload(1, []types.T{types.T_uint32}, inetNtoaReturnType, InetNtoa),
		scalarOverload(2, []types.T{types.T_int64}, inetNtoaReturnType, InetNtoa),
		scalarOverload(3, []types.T{types.T_int32}, inetNtoaReturnType, InetNtoa),
		scalarOverload(4, []types.T{types.T_float64}, inetNtoaReturnType, InetNtoa),
		scalarOverload(5, []types.T{types.T_float32}, inetNtoaReturnType, InetNtoa),
		scalarOverload(6, []types.T{types.T_decimal64}, inetNtoaReturnType, InetNtoa),
		scalarOverload(7, []types.T{types.T_decimal128}, inetNtoaReturnType, InetNtoa),
		scalarOverload(8, []types.T{types.T_decimal256}, inetNtoaReturnType, InetNtoa),
		scalarOverload(9, []types.T{types.T_any}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(10, []types.T{types.T_bool}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(11, []types.T{types.T_date}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(12, []types.T{types.T_datetime}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(13, []types.T{types.T_timestamp}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(14, []types.T{types.T_time}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(15, []types.T{types.T_json}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(16, []types.T{types.T_char}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(17, []types.T{types.T_varchar}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(18, []types.T{types.T_text}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(19, []types.T{types.T_binary}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(20, []types.T{types.T_varbinary}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(21, []types.T{types.T_blob}, inetNtoaReturnType, InetNtoaDynamic),
		scalarOverload(22, []types.T{types.T_year}, inetNtoaReturnType, InetNtoaDynamic),
	}),

	// function `interval`
	{
		functionId: INTERVAL,
		class:      plan.Function_PRODUCE_NO_NULL,
		layout:     STANDARD_FUNCTION,
		checkFn:    builtInIntervalCheck,
		Overloads: []overload{
			{
				overloadId: 0,
				retType:    returnsInt64,
				eval:       builtInInterval,
			},
		},
	},

	// function `is_ipv4`
	strictBuiltin(IS_IPV4, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsInt32, IsIPv4),
		scalarOverload(1, []types.T{types.T_char}, returnsInt32, IsIPv4),
		scalarOverload(2, []types.T{types.T_text}, returnsInt32, IsIPv4),
	}),

	// function `is_ipv6`
	strictBuiltin(IS_IPV6, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsInt32, IsIPv6),
		scalarOverload(1, []types.T{types.T_char}, returnsInt32, IsIPv6),
		scalarOverload(2, []types.T{types.T_text}, returnsInt32, IsIPv6),
	}),

	// function `is_ipv4_compat`
	strictBuiltin(IS_IPV4_COMPAT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varbinary}, returnsInt32, IsIPv4Compat),
		scalarOverload(1, []types.T{types.T_binary}, returnsInt32, IsIPv4Compat),
		scalarOverload(2, []types.T{types.T_blob}, returnsInt32, IsIPv4Compat),
	}),

	// function `is_ipv4_mapped`
	strictBuiltin(IS_IPV4_MAPPED, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varbinary}, returnsInt32, IsIPv4Mapped),
		scalarOverload(1, []types.T{types.T_binary}, returnsInt32, IsIPv4Mapped),
		scalarOverload(2, []types.T{types.T_blob}, returnsInt32, IsIPv4Mapped),
	}),

	// function `connection_id`
	strictBuiltin(CONNECTION_ID, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			realTimeRelated: true,
			retType:         returnsUint64,
			eval:            ConnectionID,
		},
	}),

	// function `current_account_id`
	strictBuiltin(CURRENT_ACCOUNT_ID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{}, returnsUint32, builtInCurrentAccountID),
	}),

	// function `current_account_name`
	strictBuiltin(CURRENT_ACCOUNT_NAME, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{}, returnsVarchar, builtInCurrentAccountName),
	}),

	// function `current_role`
	strictBuiltin(CURRENT_ROLE, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{}, returnsVarchar, builtInCurrentRole),
	}),

	// function `current_role_id`
	strictBuiltin(CURRENT_ROLE_ID, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			realTimeRelated: true,
			retType:         returnsUint32,
			eval:            builtInCurrentRoleID,
		},
	}),

	// function `current_user_id`
	strictBuiltin(CURRENT_USER_ID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{}, returnsUint32, builtInCurrentUserID),
	}),

	// function `current_role_name`
	strictBuiltin(CURRENT_ROLE_NAME, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            builtInCurrentRoleName,
		},
	}),

	// function `current_user_name`
	strictBuiltin(CURRENT_USER_NAME, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{}, returnsVarchar, builtInCurrentUserName),
	}),

	// function `Database`, `schema`
	strictBuiltin(DATABASE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            nil,
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            builtInDatabase,
		},
	}),

	// function `found_rows`
	strictBuiltin(FOUND_ROWS, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			volatile:        true,
			executionStable: true,
			retType:         returnsUint64,
			eval:            FoundRows,
		},
	}),

	// function `git_version`
	strictBuiltin(GIT_VERSION, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            nil,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            GitVersion,
		},
	}),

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
				retType:    returnsInt64,
				eval:       builtInHash,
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
				retType:    returnsUint64,
				eval:       builtInHashPartition,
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
	strictBuiltin(ICULIBVERSION, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{}, returnsVarchar, ICULIBVersion),
	}),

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
	strictBuiltin(INTERNAL_AUTO_INCREMENT, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar, types.T_varchar},
			retType:    returnsUint64,
			eval:       builtInInternalAutoIncrement,
		},
	}),

	// function `mo_is_legacy_temporary_table`
	// Used by catalog metadata predicates while pre-marker temporary rows can
	// remain alive across an asynchronous tenant upgrade.
	{
		functionId: MO_IS_LEGACY_TEMPORARY_TABLE,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,

		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar, types.T_varchar},
				returnsBool, builtInIsLegacyTemporaryTable),
		},
	},

	// Classify catalog rows for metadata listings without resolving a relation.
	{
		functionId: MO_IS_PHYSICAL_INDEX,
		class:      plan.Function_INTERNAL | plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{
			scalarOverload(0, []types.T{types.T_varchar, types.T_varchar, types.T_varchar}, returnsBool, builtInIsPhysicalIndex),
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
			scalarOverload(0, []types.T{types.T_varchar}, returnsText, builtInViewDefinition),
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
			scalarOverload(0, []types.T{types.T_varchar}, returnsVarchar, builtInViewCheckOption),
		},
	},

	// function `mo_index_sub_part`
	strictBuiltin(MO_INDEX_SUB_PART, fixedTypeMatch, []overload{
		// Retained prefix length of one index part from
		// mo_catalog.mo_indexes.algo_params; SQL NULL without a
		// retained prefix.
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalIndexSubPart,
		},
	}),

	// function `internal_char_length`
	strictBuiltin(INTERNAL_CHAR_LENGTH, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalCharLength,
		},
		// Declared ENUM/SET labels derive the label-aware character
		// metadata of information_schema.COLUMNS.
		{
			overloadId:      1,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalCharLength,
		},
	}),

	// function `internal_char_size`
	strictBuiltin(INTERNAL_CHAR_SIZE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalCharSize,
		},
		// Declared ENUM/SET labels derive the label-aware octet metadata
		// of information_schema.COLUMNS.
		{
			overloadId:      1,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalCharSize,
		},
	}),

	// Protocol 118 metadata consumer for the persistent table-default pair.
	strictBuiltin(INTERNAL_TABLE_COLLATION, fixedTypeMatch, []overload{{
		overloadId:      0,
		volatile:        true,
		executionStable: true,
		args:            []types.T{types.T_varchar},
		retType:         func([]types.Type) types.Type { return types.New(types.T_varchar, 64, 0) },
		eval:            builtInInternalTableCollation,
	}}),

	// function `internal_column_character_set`
	strictBuiltin(INTERNAL_COLUMN_CHARACTER_SET, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalCharacterSet,
		},
	}),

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
			retType: returnsTimestamp,
			eval:    temporalTimestampBound,
		}},
	},

	// function `internal_datetime_scale`
	strictBuiltin(INTERNAL_DATETIME_SCALE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalDatetimeScale,
		},
	}),

	// function `internal_numeric_precision`
	strictBuiltin(INTERNAL_NUMERIC_PRECISION, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalNumericPrecision,
		},
		// Declared ENUM/SET labels suppress SET's bitmap backing-store
		// numeric identity.
		{
			overloadId:      1,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalNumericPrecision,
		},
	}),

	// function `internal_numeric_scale`
	strictBuiltin(INTERNAL_NUMERIC_SCALE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalNumericScale,
		},
		// Declared ENUM/SET labels suppress SET's bitmap backing-store
		// numeric identity.
		{
			overloadId:      1,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_varchar},
			retType:         returnsInt64,
			eval:            builtInInternalNumericScale,
		},
	}),

	// function `last_insert_id`
	strictBuiltin(LAST_INSERT_ID, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			volatile:        true,
			executionStable: true,
			retType:         returnsUint64,
			realTimeRelated: true,
			eval:            LastInsertID,
		},
	}),

	// function `last_kafka_message_id`: the offset of the last message a
	// completed Kafka external-table scan returned in this session (NULL
	// before any scan). Feed it back as __mo_read_start_id for exactly-once
	// chaining. See docs/cn/kafka_exttab.md.
	strictBuiltin(LAST_KAFKA_MESSAGE_ID, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			volatile:        true,
			retType:         returnsInt64,
			realTimeRelated: true,
			eval:            builtInLastKafkaMessageID,
		},
	}),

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
				retType:         returnsVarchar,
				eval:            LastQueryIDWithoutParam,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_int64},
				volatile:        true,
				executionStable: true,
				realTimeRelated: true,
				retType:         returnsVarchar,
				eval:            LastQueryID,
			},
		},
	},

	// function `load_file`
	// confused function.
	strictBuiltin(LOAD_FILE, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar},
			retType:    returnsText,
			eval:       LoadFile,
		},
		{
			overloadId: 1,
			volatile:   true,
			args:       []types.T{types.T_char},
			retType:    returnsText,
			eval:       LoadFile,
		},
		{
			overloadId: 2,
			volatile:   true,
			args:       []types.T{types.T_datalink},
			retType:    returnsText,
			eval:       LoadFileDatalink,
		},
	}),

	// function `unzip_file`
	strictBuiltin(UNZIP_FILE, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar},
			retType:    returnsBlob,
			newOp: func() scalarOp {
				return scalarOp{Eval: unzipFile(openUnzipFilePath)}
			},
		},
		{
			overloadId: 1,
			volatile:   true,
			args:       []types.T{types.T_char},
			retType:    returnsBlob,
			newOp: func() scalarOp {
				return scalarOp{Eval: unzipFile(openUnzipFilePath)}
			},
		},
		{
			overloadId: 2,
			volatile:   true,
			args:       []types.T{types.T_datalink},
			retType:    returnsBlob,
			newOp: func() scalarOp {
				return scalarOp{Eval: unzipFile(openUnzipFileDatalink)}
			},
		},
	}),

	{
		functionId: CHECK_ASYNC_DATALINK_SOURCE,
		class:      plan.Function_INTERNAL,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0, volatile: true,
			args:    []types.T{types.T_datalink, types.T_bool},
			retType: returnsBool,
			eval:    CheckAsyncDatalinkSource,
		}},
	},
	// function `load_text`
	// Like load_file but returns the datalink's EXTRACTED plain text (PDF/DOCX
	// parsed via GetPlainText), not the raw bytes — so it yields the same text the
	// fulltext index build indexes. Used by fulltext2 CDC datalink resolution.
	strictBuiltin(LOAD_TEXT, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_varchar},
			retType:    returnsText,
			eval:       LoadText,
		},
		{
			overloadId: 1,
			volatile:   true,
			args:       []types.T{types.T_char},
			retType:    returnsText,
			eval:       LoadText,
		},
		{
			overloadId: 2,
			volatile:   true,
			args:       []types.T{types.T_datalink},
			retType:    returnsText,
			eval:       LoadText,
		},
	}),

	// function `save_file`
	// confused function.
	strictBuiltin(SAVE_FILE, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			args:       []types.T{types.T_datalink, types.T_varchar},
			retType:    returnsInt64,
			eval:       WriteFileDatalink,
		},
		{
			overloadId: 1,
			volatile:   true,
			args:       []types.T{types.T_datalink, types.T_char},
			retType:    returnsInt64,
			eval:       WriteFileDatalink,
		},
		{
			overloadId: 2,
			volatile:   true,
			args:       []types.T{types.T_datalink, types.T_text},
			retType:    returnsInt64,
			eval:       WriteFileDatalink,
		},
	}),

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
				retType:         returnsVarchar,
				eval:            MoMemUsage,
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
				retType:         returnsInt64,
				eval:            MoMemory,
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
				retType:         returnsInt64,
				eval:            MoCPU,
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
				retType:         returnsVarchar,
				eval:            MoCPUDump,
			},
		},
	},

	// function `mo_show_visible_bin`
	strictBuiltin(MO_SHOW_VISIBLE_BIN, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_uint8},
			retType:         returnsVarchar,
			eval:            builtInMoShowVisibleBin,
		},
	}),

	// function `mo_show_visible_bin_enum`
	strictBuiltin(MO_SHOW_VISIBLE_BIN_ENUM, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_varchar},
			retType:         returnsVarchar,
			eval:            builtInMoShowVisibleBinEnum,
		},
	}),

	// function `mo_show_col_qunique`
	strictBuiltin(MO_SHOW_COL_UNIQUE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			volatile:        true,
			executionStable: true,
			args:            []types.T{types.T_varchar, types.T_varchar},
			retType:         returnsBool,
			eval:            builtInMoShowColUnique,
		},
	}),

	strictBuiltin(ENUM_GENERAL_CI_KEY, fixedTypeMatch, []overload{scalarOverload(0, []types.T{types.T_varchar}, returnsVarbinary, enumGeneralCIKey)}),
	strictBuiltin(ENUM_GENERAL_CI_COMPARE, fixedTypeMatch, []overload{scalarOverload(0, []types.T{types.T_varchar, types.T_varchar}, returnsInt64, enumGeneralCICompare)}),

	// function `cast_index_to_value`
	strictBuiltin(CAST_INDEX_TO_VALUE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_enum},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            CastIndexToValue,
		},
		{
			overloadId:      1,
			args:            []types.T{types.T_varchar, types.T_enum, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            castTaggedEnumIndexToValue,
		},
	}),

	// function `cast_value_to_index`
	strictBuiltin(CAST_VALUE_TO_INDEX, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            CastValueToIndex,
		},
		{
			overloadId:      1,
			args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            castTaggedEnumValueToIndex,
		},
		{
			overloadId:      2,
			args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            castCollatedEnumValueToIndex,
		},
		{
			overloadId: 3,
			args: []types.T{types.T_varchar, types.T_enum, types.T_int64, types.T_int64,
				types.T_varchar, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            castEnumToEnum,
		},
		{
			overloadId:      4,
			args:            []types.T{types.T_varchar, types.T_enum, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            validateEnumOrdinal,
		},
	}),

	// A released 4.2 expression can carry this exact overload.
	strictBuiltin(ENUM_DISPLAY_TO_INDEX, fixedTypeMatch, []overload{{
		overloadId:      0,
		args:            []types.T{types.T_varchar, types.T_varchar, types.T_int64},
		volatile:        true,
		executionStable: true,
		realTimeRelated: true,
		retType:         returnsEnum,
		eval:            EnumDisplayToIndex,
	}}),

	// function `mo_enum_ignore_fill` (plan-internal, no SQL name)
	strictBuiltin(MO_ENUM_IGNORE_FILL, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_enum, types.T_enum}, returnsEnum, enumIgnoreFill),
	}),

	// function `cast_index_value_to_index`
	strictBuiltin(CAST_INDEX_VALUE_TO_INDEX, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_uint16},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            CastIndexValueToIndex,
		},
		{
			overloadId:      1,
			args:            []types.T{types.T_varchar, types.T_uint16, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            castTaggedEnumIndexValueToIndex,
		},
		{
			overloadId:      2,
			args:            []types.T{types.T_varchar, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            castIntegerToEnum[int64],
		},

		{
			overloadId:      3,
			args:            []types.T{types.T_varchar, types.T_uint64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            castIntegerToEnum[uint64],
		},
		{
			overloadId:      4,
			args:            []types.T{types.T_varchar, types.T_int64, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            castTaggedIntegerToEnum[int64],
		},
		{
			overloadId:      5,
			args:            []types.T{types.T_varchar, types.T_uint64, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsEnum,
			eval:            castTaggedIntegerToEnum[uint64],
		},
	}),

	// function `cast_index_to_set_value`
	strictBuiltin(CAST_INDEX_TO_SET_VALUE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_uint64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            CastSetIndexToValue,
		},
	}),

	// function `cast_set_value_to_index`
	strictBuiltin(CAST_SET_VALUE_TO_INDEX, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsUint64,
			eval:            CastSetValueToIndex,
		},
	}),

	// function `cast_set_index_value_to_index`
	strictBuiltin(CAST_SET_INDEX_VALUE_TO_INDEX, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_uint64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsUint64,
			eval:            CastSetIndexValueToIndex,
		},
		{
			overloadId:      1,
			args:            []types.T{types.T_varchar, types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsUint64,
			eval:            castIntegerToSet[int64],
		},
	}),

	// function `cast_geometry_to_subtype`
	strictBuiltin(CAST_GEOMETRY_TO_SUBTYPE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_geometry},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsGeometry,
			eval:            CastGeometryToSubtype,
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
	}),

	// function `cast_json_to_array`
	strictBuiltin(CAST_JSON_TO_ARRAY, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_json},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsJSON,
			eval:            CastJsonToArray,
		},
	}),

	// function `cast_nano_to_timestamp`
	strictBuiltin(CAST_NANO_TO_TIMESTAMP, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_int64},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            CastNanoToTimestamp,
		},
	}),

	// function `cast_range_value_unit`
	strictBuiltin(CAST_RANGE_VALUE_UNIT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint8, types.T_varchar}, returnsInt64, CastRangeValueUnit),
	}),

	// function `mo_table_rows`
	strictBuiltin(MO_TABLE_ROWS, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            MoTableRows,
		},
	}),

	// function `mo_table_size`
	strictBuiltin(MO_TABLE_SIZE, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            MoTableSize,
		},
	}),

	// function `mo_table_col_max`
	strictBuiltin(MO_TABLE_COL_MAX, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            MoTableColMax,
		},
	}),

	// function `mo_table_col_min`
	strictBuiltin(MO_TABLE_COL_MIN, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar, types.T_varchar, types.T_varchar},
			volatile:        true,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            MoTableColMin,
		},
	}),

	// function `roles_graphml`
	strictBuiltin(ROLES_GRAPHML, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{}, returnsVarchar, RolesGraphml),
	}),

	// function `row_count`
	strictBuiltin(ROW_COUNT, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			volatile:        true,
			executionStable: true,
			realTimeRelated: true,
			retType:         returnsInt64,
			eval:            RowCount,
		},
	}),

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
				retType:         returnsVarchar,
				eval:            Nextval,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType:         returnsVarchar,
				eval:            Nextval,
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
				retType:         returnsVarchar,
				eval:            Setval,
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
				retType:         returnsVarchar,
				eval:            Setval,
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
				retType:         returnsVarchar,
				eval:            Setval,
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
				retType:         returnsVarchar,
				eval:            Currval,
			},
			{
				overloadId:      1,
				args:            []types.T{types.T_varchar, types.T_varchar},
				volatile:        true,
				realTimeRelated: true,
				retType:         returnsVarchar,
				eval:            Currval,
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
				retType:         returnsVarchar,
				eval:            Lastval,
			},
		},
	},

	// function `user`, `system_user`, "current_user", "session_user"
	strictBuiltin(USER, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{},
			volatile:        true,
			executionStable: true,
			retType:         returnsVarchar,
			eval:            User,
		},
	}),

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
				retType:    returnsVarchar,
				eval:       builtInEsqlTvfConnect,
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
				retType:    returnsVarchar,
				eval:       builtInSqlTvfConnect,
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
				retType:    returnsBool,
				eval:       builtInEsqlTvfDisconnect,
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
				retType:    returnsBool,
				eval:       builtInSqlTvfDisconnect,
			},
		},
	},
	// function `uuid_short`
	strictBuiltin(UUID_SHORT, fixedTypeMatch, []overload{{
		overloadId: 0,
		volatile:   true,
		retType:    returnsUint64,
		eval:       builtInUUIDShort,
	}}),
	// function `uuid`
	strictBuiltin(UUID, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			retType:    returnsUUID,
			eval:       builtInUUID,
		},
		{
			overloadId: 1,
			args:       []types.T{types.T_datetime},
			retType:    returnsUUID,
			newOp: func() scalarOp {
				return scalarOp{Eval: makeBuiltInUUIDBoundary(7)}
			},
		},
		{
			overloadId: 2,
			volatile:   true,
			args:       []types.T{types.T_int64, types.T_int64},
			retType:    returnsUUID,
			newOp: func() scalarOp {
				return scalarOp{Eval: makeBuiltInUUIDShifted(7)}
			},
		},
	}),

	// function `uuid_v1`
	strictBuiltin(UUID_V1, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			retType:    returnsUUID,
			eval:       builtInUUIDV1,
		},
		{
			overloadId: 1,
			args:       []types.T{types.T_datetime},
			retType:    returnsUUID,
			newOp: func() scalarOp {
				return scalarOp{Eval: makeBuiltInUUIDBoundary(1)}
			},
		},
		{
			overloadId: 2,
			volatile:   true,
			args:       []types.T{types.T_int64, types.T_int64},
			retType:    returnsUUID,
			newOp: func() scalarOp {
				return scalarOp{Eval: makeBuiltInUUIDShifted(1)}
			},
		},
	}),

	// function `uuid_v4`
	strictBuiltin(UUID_V4, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			retType:    returnsUUID,
			eval:       builtInUUIDV4,
		},
	}),

	// function `uuid_v6`
	strictBuiltin(UUID_V6, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			volatile:   true,
			retType:    returnsUUID,
			eval:       builtInUUIDV6,
		},
		{
			overloadId: 1,
			args:       []types.T{types.T_datetime},
			retType:    returnsUUID,
			newOp: func() scalarOp {
				return scalarOp{Eval: makeBuiltInUUIDBoundary(6)}
			},
		},
		{
			overloadId: 2,
			volatile:   true,
			args:       []types.T{types.T_int64, types.T_int64},
			retType:    returnsUUID,
			newOp: func() scalarOp {
				return scalarOp{Eval: makeBuiltInUUIDShifted(6)}
			},
		},
	}),

	// function `uuid_extract_version`
	strictBuiltin(UUID_EXTRACT_VERSION, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_uuid},
			retType: func(parameters []types.Type) types.Type {
				return types.T_int16.ToType()
			},
			eval: builtInUUIDExtractVersion,
		},
	}),

	// function `uuid_extract_timestamp`
	strictBuiltin(UUID_EXTRACT_TIMESTAMP, fixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_uuid},
			retType: func(parameters []types.Type) types.Type {
				return types.New(types.T_timestamp, 6, 6)
			},
			eval: builtInUUIDExtractTimestamp,
		},
	}),

	// function `is_uuid`
	strictBuiltin(IS_UUID, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsBool, builtInIsUUID),
		scalarOverload(1, []types.T{types.T_text}, returnsBool, builtInIsUUID),
	}),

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
				retType:    returnsVarchar,
				eval:       builtInBinToUUID,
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
	strictBuiltin(VERSION, fixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            nil,
			realTimeRelated: true,
			retType:         returnsVarchar,
			eval:            Version,
		},
	}),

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
				retType:    returnsBool,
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
				retType:    returnsBool,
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
				retType:    returnsBool,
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

	strictBuiltin(STATEMENT_DIGEST_TEXT, jsonStringConsumerUnaryFixedTypeMatch, []overload{
		{
			overloadId:      0,
			args:            []types.T{types.T_varchar},
			volatile:        true,
			executionStable: true,
			retType:         returnsText,
			eval:            StatementDigestText,
		},
		{
			overloadId:      1,
			args:            []types.T{types.T_text},
			volatile:        true,
			executionStable: true,
			retType:         returnsText,
			eval:            StatementDigestText,
		},
		{
			overloadId:      2,
			args:            []types.T{types.T_blob},
			volatile:        true,
			executionStable: true,
			retType:         returnsText,
			eval:            StatementDigestText,
		},
		{
			overloadId:      3,
			args:            []types.T{types.T_varchar},
			volatile:        true,
			executionStable: true,
			retType:         returnsText,
			eval:            StatementDigestTextUndisclosed,
		},
		{
			overloadId:      4,
			args:            []types.T{types.T_text},
			volatile:        true,
			executionStable: true,
			retType:         returnsText,
			eval:            StatementDigestTextUndisclosed,
		},
		{
			overloadId:      5,
			args:            []types.T{types.T_blob},
			volatile:        true,
			executionStable: true,
			retType:         returnsText,
			eval:            StatementDigestTextUndisclosed,
		},
	}),

	strictBuiltin(STATEMENT_DIGEST, jsonStringConsumerUnaryFixedTypeMatch, []overload{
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
	}),

	{
		functionId: MO_ASSERT_SNAPSHOT_AFTER,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads: []overload{{
			overloadId: 0,
			args:       []types.T{types.T_text},
			volatile:   true,
			retType:    returnsBool,
			eval:       moAssertSnapshotAfter,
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
			retType:         returnsBool,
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
				retType:    returnsBool,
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
				retType:    returnsBool,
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
	strictBuiltin(BITMAP_BIT_POSITION, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsUint64, BitmapBitPosition),
	}),

	// function `BITMAP_BUCKET_NUMBER`
	strictBuiltin(BITMAP_BUCKET_NUMBER, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_uint64}, returnsUint64, BitmapBucketNumber),
	}),

	// function `BITMAP_COUNT`
	strictBuiltin(BITMAP_COUNT, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varbinary}, returnsUint64, BitmapCount),
	}),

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
				retType:    returnsUint64,
				eval:       HllCardinality,
			},
		},
	},

	// function `SHA1`
	strictBuiltin(SHA1, jsonStringConsumerUnaryFixedTypeMatch, []overload{
		{
			overloadId: 0,
			args:       []types.T{types.T_varchar},
			retType: func(parameters []types.Type) types.Type {
				return fixedVarcharReturnType(40)
			},
			eval: SHA1Func,
		},
	}),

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
			scalarOverload(0, []types.T{types.T_varchar}, returnsInt64, GroupingFunc),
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
	strictBuiltin(MO_TUPLE_EXPR, fixedTypeMatch, []overload{
		scalarOverload(0, []types.T{types.T_varchar}, returnsVarchar, MoTupleExpr),
	}),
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
