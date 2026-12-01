// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"bytes"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	jsonSearchMaxResultPaths = 1 << 20
	jsonSearchMaxResultBytes = types.MaxBlobLen
)

func jsonSearchTypeSupported(typ types.Type, argument int) bool {
	if typ.Oid == types.T_any {
		return true
	}
	if typ.Oid == types.T_json && argument <= 2 {
		return true
	}
	if (argument == 1 || argument == 2 || argument >= 4) && JSONSearchScalarStringArgument(typ) {
		return true
	}
	return typ.Oid.IsMySQLString()
}

// JSONSearchNumericStringArgument reports the numeric and Boolean escape inputs.
func JSONSearchNumericStringArgument(typ types.Type) bool {
	return typ.Oid == types.T_bool || typ.IsNumeric() && typ.Oid != types.T_bit
}

// JSONSearchScalarStringArgument reports non-JSON scalars accepted as modes, patterns or paths.
func JSONSearchScalarStringArgument(typ types.Type) bool {
	switch typ.Oid {
	case types.T_date, types.T_time, types.T_datetime, types.T_timestamp, types.T_year:
		return true
	default:
		return JSONSearchNumericStringArgument(typ)
	}
}

func jsonSearchCastText(input *vector.Vector, proc *process.Process, length int) (vector.FunctionResultWrapper, error) {
	termType := types.T_varchar.ToType()
	cast := NewCast
	if input.GetType().Oid == types.T_json {
		termType = types.T_text.ToType()
		cast = NewExplicitCast
	}
	target := vector.NewVec(termType, proc.Mp())
	defer target.Free(proc.Mp())
	converted := vector.NewFunctionResultWrapper(termType, proc.Mp())
	if err := converted.PreExtendAndReset(length); err != nil {
		converted.Free()
		return nil, err
	}
	if err := cast([]*vector.Vector{input, target}, converted, proc, length); err != nil {
		converted.Free()
		return nil, err
	}
	return converted, nil
}

func jsonSearchScalarTextAt(input *vector.Vector, row int, proc *process.Process) (string, bool, error) {
	// Only cast the row that reached this argument. Earlier NULLs can skip it.
	window, err := input.WindowByLogicalRows(row, row+1)
	if err != nil {
		return "", false, err
	}
	converted, err := jsonSearchCastText(window, proc, 1)
	if err != nil {
		return "", false, err
	}
	defer converted.Free()
	value := converted.GetResultVector()
	if value.IsNull(0) {
		return "", true, nil
	}
	return string(value.GetBytesAt(0)), false, nil
}

func jsonSearchCheckFn(_ []overload, inputs []types.Type) checkResult {
	if len(inputs) < 3 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}

	castTypes := make([]types.Type, 0, len(inputs))
	needCast := false
	for i, input := range inputs {
		if !jsonSearchTypeSupported(input, i) {
			return newCheckResultWithFailure(failedFunctionParametersWrong)
		}
		if input.Oid == types.T_any {
			input = types.T_varchar.ToType()
			needCast = true
		}
		castTypes = append(castTypes, input)
	}
	if needCast {
		return newCheckResultWithCast(0, castTypes)
	}
	return newCheckResultWithSuccess(0)
}

func jsonSearchCheckPreparedInputTypes(
	inputs []*vector.Vector,
	proc *process.Process,
	length int,
) error {
	for argument, input := range inputs {
		if input == nil || jsonSearchTypeSupported(*input.GetType(), argument) {
			continue
		}
		for row := 0; row < length; row++ {
			physicalRow := row
			if input.IsConst() {
				physicalRow = 0
			}
			if input.IsNull(uint64(physicalRow)) {
				continue
			}
			return moerr.NewInvalidArg(proc.Ctx, "json_search argument", argument+1)
		}
	}
	return nil
}

func jsonSearchParseDocument(
	proc *process.Process,
	input *vector.Vector,
	raw []byte,
	isBinary bool,
) (bytejson.ByteJson, error) {
	if isBinary {
		return bytejson.Null, moerr.NewInvalidJSONCharset(proc.Ctx, "binary")
	}
	if input.GetType().Oid == types.T_json {
		document := types.DecodeJson(raw)
		if !bytejson.IsValidByteJson(document) {
			return bytejson.Null, moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid JSON document")
		}
		if err := bytejson.ValidateJSONDocumentDepth(document); err != nil {
			return bytejson.Null, err
		}
		return document, nil
	}
	document, err := types.ParseSliceToByteJsonWithDepthLimit(raw, bytejson.JSONDocumentMaxNestingDepth)
	if err != nil {
		if bytejson.IsJSONDocumentDepthError(err) {
			return bytejson.Null, err
		}
		return bytejson.Null, moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid JSON document")
	}
	return document, nil
}

// ValidateJSONSearchDocuments checks the active rows before evaluating a
// computed mode.
func ValidateJSONSearchDocuments(proc *process.Process, input *vector.Vector, isBin bool, length int, selected *bitmap.Bitmap) error {
	if !jsonSearchTypeSupported(*input.GetType(), 0) {
		return moerr.NewInvalidArg(proc.Ctx, "json_search argument", 1)
	}
	values := vector.GenerateFunctionStrParameter(input)
	isBinary := isBinaryStringVector(input, isBin)
	if input.IsConst() && length > 0 {
		raw, null := values.GetStrValue(0)
		if null {
			return nil
		}
		_, err := jsonSearchParseDocument(proc, input, raw, isBinary)
		return err
	}
	for row := 0; row < length; row++ {
		if selected != nil && !selected.Contains(uint64(row)) {
			continue
		}
		if raw, null := values.GetStrValue(uint64(row)); !null {
			if _, err := jsonSearchParseDocument(proc, input, raw, isBinary); err != nil {
				return err
			}
		}
	}
	return nil
}

// ValidJSONSearchEscape checks the length in the escape's string domain.
func ValidJSONSearchEscape(value []byte, binary bool) bool {
	if binary {
		return len(value) <= 1
	}
	return utf8.Valid(value) && utf8.RuneCount(value) <= 1
}

func jsonSearchEscape(
	parameters []*vector.Vector,
	binary bool,
	proc *process.Process,
	length int,
) ([]byte, error) {
	if len(parameters) < 4 {
		if likeNoBackslashEscapes(proc) {
			return nil, nil
		}
		return []byte{DefaultEscapeChar}, nil
	}

	input := parameters[3]
	null := input.IsNull(0)
	var value []byte
	if !null {
		value = input.GetBytesAt(0)
	}
	// Binding proves the expression is row-independent. A constant that must
	// report diagnostics can still arrive as a flat vector after execution.
	if !input.IsConst() {
		for row := 1; row < length; row++ {
			rowNull := input.IsNull(uint64(row))
			if rowNull != null || !rowNull && !bytes.Equal(value, input.GetBytesAt(row)) {
				return nil, moerr.NewWrongArguments(proc.Ctx, "json_search")
			}
		}
	}
	if null {
		return []byte{DefaultEscapeChar}, nil
	}
	if !ValidJSONSearchEscape(value, binary) {
		return nil, moerr.NewWrongArguments(proc.Ctx, "json_search")
	}
	if len(value) == 0 {
		if likeNoBackslashEscapes(proc) {
			return nil, moerr.NewWrongArguments(proc.Ctx, "json_search")
		}
		return nil, nil
	}
	return value, nil
}

func JSONSearch(
	parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
) error {
	if len(parameters) < 3 {
		return moerr.NewWrongArguments(proc.Ctx, "json_search")
	}
	if length == 0 {
		return nil
	}
	if err := jsonSearchCheckPreparedInputTypes(parameters, proc, length); err != nil {
		return err
	}

	documentWrapper := vector.GenerateFunctionStrParameter(parameters[0])
	modeInput := parameters[1]
	var modeWrapper vector.FunctionParameterWrapper[types.Varlena]
	if modeInput.GetType().Oid != types.T_json && !JSONSearchScalarStringArgument(*modeInput.GetType()) {
		modeWrapper = vector.GenerateFunctionStrParameter(modeInput)
	}
	termInput := parameters[2]
	binaryPattern := isBinaryStringVector(termInput, result.ArgumentIsBin(2))
	fold := likeFoldModeFor(termInput.GetType().Charset)
	if termInput.GetType().Oid == types.T_json || JSONSearchScalarStringArgument(*termInput.GetType()) {
		converted, err := jsonSearchCastText(termInput, proc, length)
		if err != nil {
			return err
		}
		defer converted.Free()
		termInput = converted.GetResultVector()
		fold = likeFoldNone
	}
	termWrapper := vector.GenerateFunctionStrParameter(termInput)
	pathStart := 3
	if len(parameters) >= 4 {
		pathStart = 4
	}
	pathWrappers := make([]vector.FunctionParameterWrapper[types.Varlena], len(parameters)-pathStart)
	binaryPaths := make([]bool, len(pathWrappers))
	for i := range pathWrappers {
		argument := i + pathStart
		if JSONSearchScalarStringArgument(*parameters[argument].GetType()) {
			continue
		}
		pathWrappers[i] = vector.GenerateFunctionStrParameter(parameters[argument])
		binaryPaths[i] = isBinaryStringVector(parameters[argument], result.ArgumentIsBin(argument))
	}
	binaryDocument := isBinaryStringVector(parameters[0], result.ArgumentIsBin(0))
	rs := vector.MustFunctionResult[types.Varlena](result)
	regexpSet := newOpBuiltInRegexp().regMap

	escapeBytes, err := jsonSearchEscape(parameters, binaryPattern, proc, length)
	if err != nil {
		return err
	}
	escapeEnabled := len(escapeBytes) != 0
	var escape rune
	if escapeEnabled && !binaryPattern {
		escape, _ = utf8.DecodeRune(escapeBytes)
	}
	compiledBinary := compiledByteLikePattern{mp: proc.Mp(), ctx: proc.Ctx}
	if binaryPattern {
		defer compiledBinary.free()
	}
	binaryPatternReady := false
	for row := 0; row < length; row++ {
		rawDocument, documentNull := documentWrapper.GetStrValue(uint64(row))
		if documentNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		document, err := jsonSearchParseDocument(proc, parameters[0], rawDocument, binaryDocument)
		if err != nil {
			return err
		}

		var modeText string
		var modeNull bool
		if modeWrapper == nil {
			modeText, modeNull, err = jsonSearchScalarTextAt(modeInput, row, proc)
			if err != nil {
				return err
			}
		} else {
			rawMode, null := modeWrapper.GetStrValue(uint64(row))
			modeText, modeNull = string(rawMode), null
		}
		if modeNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		if !utf8.ValidString(modeText) {
			return moerr.NewInvalidArg(proc.Ctx, "json_search", "one_or_all must be one or all")
		}
		var one bool
		switch {
		case strings.EqualFold(modeText, "one"):
			one = true
		case strings.EqualFold(modeText, "all"):
		default:
			return moerr.NewWrongArguments(proc.Ctx, "json_search")
		}

		paths := make([]*bytejson.Path, 0, max(1, len(pathWrappers)))
		if len(pathWrappers) == 0 {
			paths = append(paths, bytejson.NewRecursiveSearchPath())
		} else {
			for i, wrapper := range pathWrappers {
				if wrapper == nil {
					text, pathNull, err := jsonSearchScalarTextAt(parameters[pathStart+i], row, proc)
					if err != nil {
						return err
					}
					if pathNull {
						paths = nil
						break
					}
					path, err := bytejson.ParseSearchPath(text)
					if err != nil {
						return err
					}
					paths = append(paths, &path)
					continue
				}
				rawPath, pathNull := wrapper.GetStrValue(uint64(row))
				if pathNull {
					paths = nil
					break
				}
				if binaryPaths[i] {
					return moerr.NewInvalidJSONCharset(proc.Ctx, "binary")
				}
				if !utf8.Valid(rawPath) {
					return moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid path expression")
				}
				path, parseErr := bytejson.ParseSearchPath(string(rawPath))
				if parseErr != nil {
					return parseErr
				}
				paths = append(paths, &path)
			}
			if paths == nil {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
				continue
			}
		}

		term, termNull := termWrapper.GetStrValue(uint64(row))
		if termNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		if !binaryPattern && !utf8.Valid(term) {
			return moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid search string")
		}

		var match func([]byte) (bool, error)
		switch {
		case binaryPattern:
			if !termInput.IsConst() || !binaryPatternReady {
				if err := compiledBinary.reset(term, escapeBytes, escapeEnabled); err != nil {
					return err
				}
				binaryPatternReady = true
			}
			match = compiledBinary.match
		case fold == likeFoldUnicodeCI:
			matchText := unicodeLikeMatchFn(proc.Ctx, true, escape, escapeEnabled)
			match = func(value []byte) (bool, error) {
				return matchText(value, term)
			}
		default:
			pattern, err := regexpSet.prepareLikeRegexp(term, escape, escapeEnabled, fold)
			if err != nil {
				return err
			}
			if pattern == nil {
				return moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid search pattern")
			}
			match = func(value []byte) (bool, error) {
				return pattern.Match(likeFoldValue(fold, value)), nil
			}
		}
		locations, err := document.SearchStringPaths(
			proc.Ctx,
			paths,
			match,
			one,
			jsonSearchMaxResultPaths,
			jsonSearchMaxResultBytes,
		)
		if err != nil {
			return err
		}
		if len(locations) == 0 {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		var output bytejson.ByteJson
		if len(locations) == 1 {
			output, err = bytejson.CreateByteJSON(locations[0])
		} else {
			values := make([]any, len(locations))
			for i := range locations {
				values[i] = locations[i]
			}
			output, err = bytejson.CreateByteJSON(values)
		}
		if err != nil {
			return err
		}
		encoded, err := types.EncodeJson(output)
		if err != nil {
			return err
		}
		if len(encoded) > jsonSearchMaxResultBytes {
			return moerr.NewInvalidInput(proc.Ctx, "JSON_SEARCH result exceeds the byte limit")
		}
		if err := rs.AppendBytes(encoded, false); err != nil {
			return err
		}
	}
	return nil
}
