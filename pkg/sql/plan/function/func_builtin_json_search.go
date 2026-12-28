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
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const jsonSearchMaxResultBytes = types.MaxBlobLen

func jsonSearchTypeSupported(typ types.Type, argument int) bool {
	if typ.Oid == types.T_any {
		return true
	}
	if typ.Oid == types.T_json && argument != 3 || typ.Oid == types.T_bit && argument == 2 {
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

func jsonSearchTextCast(oid types.T) (types.Type, executeLogicOfOverload) {
	switch oid {
	case types.T_json:
		return types.T_text.ToType(), NewExplicitCast
	case types.T_bit:
		return JSONSearchBitPatternType(), NewExplicitCast
	default:
		return types.T_varchar.ToType(), NewCast
	}
}

func jsonSearchCastText(input *vector.Vector, proc *process.Process, length int, targetType types.Type, cast executeLogicOfOverload) (vector.FunctionResultWrapper, error) {
	target := vector.NewVec(targetType, proc.Mp())
	defer target.Free(proc.Mp())
	converted := vector.NewFunctionResultWrapper(targetType, proc.Mp())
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

// JSONSearchBitPatternType uses the explicit BIT-to-BINARY cast, which
// preserves the column's full width and byte order.
func JSONSearchBitPatternType() types.Type {
	typ := types.T_binary.ToType()
	typ.Width, typ.Scale = -1, -1
	typ.Charset = types.CharsetBinary
	return typ
}

func jsonSearchScalarTextReader(input *vector.Vector, proc *process.Process) func(int) (string, bool, error) {
	targetType, cast := jsonSearchTextCast(input.GetType().Oid)
	return func(row int) (string, bool, error) {
		// A NULL mode or path short-circuits without a window or cast. A
		// non-NULL scalar is formatted only when validation reaches this row.
		if input.IsNull(uint64(row)) {
			return "", true, nil
		}
		window, err := input.WindowByLogicalRows(row, row+1)
		if err != nil {
			return "", false, err
		}
		converted, err := jsonSearchCastText(window, proc, 1, targetType, cast)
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

func jsonSearchCheckArgumentType(
	input *vector.Vector,
	proc *process.Process,
	length int,
	argument int,
	selected *bitmap.Bitmap,
) error {
	if input == nil || jsonSearchTypeSupported(*input.GetType(), argument) {
		return nil
	}
	for row := 0; row < length; row++ {
		if err := CheckJSONExtractRow(proc.Ctx, row); err != nil {
			return err
		}
		if selected != nil && !selected.Contains(uint64(row)) {
			continue
		}
		if !input.IsNull(uint64(row)) {
			return moerr.NewInvalidArg(proc.Ctx, "json_search argument", argument+1)
		}
	}
	return nil
}

func jsonSearchDocumentParser(
	proc *process.Process,
	oid types.T,
	isBinary bool,
) func([]byte) (bytejson.ByteJson, error) {
	if isBinary {
		return func([]byte) (bytejson.ByteJson, error) {
			return bytejson.Null, moerr.NewInvalidJSONCharset(proc.Ctx, "binary")
		}
	}
	if oid == types.T_json {
		return func(raw []byte) (bytejson.ByteJson, error) {
			document := types.DecodeJson(raw)
			if !bytejson.IsValidByteJson(document) {
				return bytejson.Null, moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid JSON document")
			}
			if err := bytejson.ValidateJSONDocumentDepth(document); err != nil {
				return bytejson.Null, err
			}
			return document, nil
		}
	}
	return func(raw []byte) (bytejson.ByteJson, error) {
		document, err := types.ParseSliceToByteJsonWithDepthLimit(raw, bytejson.JSONDocumentMaxNestingDepth)
		if err != nil {
			if bytejson.IsJSONDocumentDepthError(err) {
				return bytejson.Null, err
			}
			return bytejson.Null, moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid JSON document")
		}
		return document, nil
	}
}

// ValidateJSONSearchDocuments checks the active rows before evaluating a
// computed mode.
func ValidateJSONSearchDocuments(proc *process.Process, input *vector.Vector, isBin bool, length int, selected *bitmap.Bitmap) error {
	if err := proc.Ctx.Err(); err != nil {
		return err
	}
	if !jsonSearchTypeSupported(*input.GetType(), 0) {
		return moerr.NewInvalidArg(proc.Ctx, "json_search argument", 1)
	}
	values := vector.GenerateFunctionStrParameter(input)
	parseDocument := jsonSearchDocumentParser(proc, input.GetType().Oid, isBinaryStringVector(input, isBin))
	if input.IsConst() && length > 0 {
		raw, null := values.GetStrValue(0)
		if null {
			return nil
		}
		if _, err := parseDocument(raw); err != nil {
			return err
		}
		return proc.Ctx.Err()
	}
	for row := 0; row < length; row++ {
		if err := CheckJSONExtractRow(proc.Ctx, row); err != nil {
			return err
		}
		if selected != nil && !selected.Contains(uint64(row)) {
			continue
		}
		if raw, null := values.GetStrValue(uint64(row)); !null {
			if _, err := parseDocument(raw); err != nil {
				return err
			}
		}
	}
	return proc.Ctx.Err()
}

func jsonSearchModeReader(input *vector.Vector, proc *process.Process) func(int) (bool, bool, error) {
	var textAt func(int) (string, bool, error)
	if input.GetType().Oid == types.T_json || JSONSearchScalarStringArgument(*input.GetType()) {
		textAt = jsonSearchScalarTextReader(input, proc)
	} else {
		values := vector.GenerateFunctionStrParameter(input)
		textAt = func(row int) (string, bool, error) {
			value, null := values.GetStrValue(uint64(row))
			return string(value), null, nil
		}
	}
	return func(row int) (bool, bool, error) {
		text, null, err := textAt(row)
		if err != nil || null {
			return false, null, err
		}
		if !utf8.ValidString(text) {
			return false, false, moerr.NewInvalidArg(proc.Ctx, "json_search", "one_or_all must be one or all")
		}
		switch strings.ToLower(text) {
		case "one":
			return true, false, nil
		case "all":
			return false, false, nil
		default:
			return false, false, moerr.NewWrongArguments(proc.Ctx, "json_search")
		}
	}
}

type jsonSearchReadPath func(int) (*bytejson.Path, *mpool.CapacityLease, error)

func jsonSearchPathReader(input *vector.Vector, proc *process.Process, isBin bool, mp *mpool.MPool) jsonSearchReadPath {
	var textAt func(int) (string, bool, error)
	if input.GetType().Oid == types.T_json || JSONSearchScalarStringArgument(*input.GetType()) {
		textAt = jsonSearchScalarTextReader(input, proc)
	} else {
		values := vector.GenerateFunctionStrParameter(input)
		binaryPath := isBinaryStringVector(input, isBin)
		textAt = func(row int) (string, bool, error) {
			raw, null := values.GetStrValue(uint64(row))
			if null {
				return "", true, nil
			}
			if binaryPath {
				return "", false, moerr.NewInvalidJSONCharset(proc.Ctx, "binary")
			}
			if !utf8.Valid(raw) {
				return "", false, moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid path expression")
			}
			// The input vector outlives the search of this row.
			return util.UnsafeBytesToString(raw), false, nil
		}
	}
	return func(row int) (*bytejson.Path, *mpool.CapacityLease, error) {
		if err := proc.Ctx.Err(); err != nil {
			return nil, nil, err
		}
		// JSON is the only variable-width scalar cast. Admit its text
		// conversion before rendering (a control byte can expand to six).
		if mp.IsView() && input.GetType().Oid == types.T_json && !input.IsNull(uint64(row)) {
			scratch, err := mp.ReservePinnedCapacity(16 * uint64(len(input.GetBytesAt(row))))
			if err != nil {
				return nil, nil, err
			}
			defer scratch.Release()
		}
		text, null, err := textAt(row)
		if err != nil || null {
			return nil, nil, err
		}
		var lease *mpool.CapacityLease
		if mp.IsView() {
			lease, err = mp.ReservePinnedCapacity(bytejson.SearchPathCapacity(text))
			if err != nil {
				return nil, nil, err
			}
		}
		path, err := bytejson.ParseSearchPath(proc.Ctx, text)
		if err != nil {
			lease.Release()
			return nil, nil, err
		}
		return &path, lease, nil
	}
}

// AdvanceJSONSearchRows validates an already evaluated mode or path before
// evaluating a later expression, dropping only rows that reached SQL NULL.
func AdvanceJSONSearchRows(proc *process.Process, input *vector.Vector, isBin bool, length int, selected *bitmap.Bitmap, argument int, mp *mpool.MPool) error {
	if err := proc.Ctx.Err(); err != nil {
		return err
	}
	if err := jsonSearchCheckArgumentType(input, proc, length, argument, selected); err != nil {
		return err
	}
	var check func(int) (bool, error)
	if argument == 1 {
		read := jsonSearchModeReader(input, proc)
		check = func(row int) (bool, error) {
			_, null, err := read(row)
			return null, err
		}
	} else {
		read := jsonSearchPathReader(input, proc, isBin, mp)
		check = func(row int) (bool, error) {
			path, lease, err := read(row)
			lease.Release()
			return path == nil, err
		}
	}
	for row := 0; row < length; row++ {
		if err := CheckJSONExtractRow(proc.Ctx, row); err != nil {
			return err
		}
		if !selected.Contains(uint64(row)) {
			continue
		}
		null, err := check(row)
		if err != nil {
			return err
		}
		if null {
			selected.Remove(uint64(row))
		}
	}
	return proc.Ctx.Err()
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
			if err := CheckJSONExtractRow(proc.Ctx, row); err != nil {
				return nil, err
			}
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
	if err := proc.Ctx.Err(); err != nil {
		return err
	}
	if len(parameters) < 3 {
		return moerr.NewWrongArguments(proc.Ctx, "json_search")
	}
	if length == 0 {
		return nil
	}
	for argument, input := range parameters {
		if err := jsonSearchCheckArgumentType(input, proc, length, argument, nil); err != nil {
			return err
		}
	}

	documentWrapper := vector.GenerateFunctionStrParameter(parameters[0])
	readMode := jsonSearchModeReader(parameters[1], proc)
	termInput := parameters[2]
	bitPattern := termInput.GetType().Oid == types.T_bit
	binaryPattern := bitPattern || isBinaryStringVector(termInput, result.ArgumentIsBin(2))
	fold := likeFoldModeFor(termInput.GetType().Charset)
	if bitPattern || termInput.GetType().Oid == types.T_json || JSONSearchScalarStringArgument(*termInput.GetType()) {
		targetType, cast := jsonSearchTextCast(termInput.GetType().Oid)
		converted, err := jsonSearchCastText(termInput, proc, length, targetType, cast)
		if err != nil {
			return err
		}
		defer converted.Free()
		termInput = converted.GetResultVector()
		fold = likeFoldNone
	}
	termWrapper := vector.GenerateFunctionStrParameter(termInput)
	rs := vector.MustFunctionResult[types.Varlena](result)
	mp := rs.MPool()
	npaths := max(0, len(parameters)-4)
	if npaths > 0 && mp.IsView() {
		// Reader closures and path pointers live for the batch.
		lease, err := mp.ReservePinnedCapacity(192 * uint64(npaths))
		if err != nil {
			return err
		}
		defer lease.Release()
	}
	readPaths := make([]jsonSearchReadPath, npaths)
	for i := range readPaths {
		argument := i + 4
		readPaths[i] = jsonSearchPathReader(parameters[argument], proc, result.ArgumentIsBin(argument), mp)
	}
	paths := make([]*bytejson.Path, max(1, npaths))
	if npaths == 0 {
		paths[0] = bytejson.NewRecursiveSearchPath()
	}
	parseDocument := jsonSearchDocumentParser(proc, parameters[0].GetType().Oid, isBinaryStringVector(parameters[0], result.ArgumentIsBin(0)))

	binaryEscape := len(parameters) >= 4 && isBinaryStringVector(parameters[3], result.ArgumentIsBin(3))
	escapeBytes, err := jsonSearchEscape(parameters, binaryEscape, proc, length)
	if err != nil {
		return err
	}
	escapeEnabled := len(escapeBytes) != 0
	var escape rune
	if escapeEnabled {
		switch {
		case binaryPattern:
			// MySQL's binary comparator takes the first native byte of an
			// escape already validated in its own character set.
			escapeBytes = escapeBytes[:1]
		case binaryEscape:
			escape = rune(escapeBytes[0])
		default:
			escape, _ = utf8.DecodeRune(escapeBytes)
		}
	}
	var reserve func(uint64) (func(), error)
	// An expression can attach its account to the result while the process
	// still holds the base pool.
	if mp.IsView() {
		reserve = func(size uint64) (func(), error) {
			lease, err := mp.ReservePinnedCapacity(size)
			if err != nil {
				return nil, err
			}
			return lease.Release, nil
		}
	}
	var prepareMatcher func([]byte) (func([]byte) (bool, error), error)
	switch {
	case binaryPattern:
		compiled := compiledByteLikePattern{mp: mp, ctx: proc.Ctx}
		defer compiled.free()
		prepareMatcher = func(term []byte) (func([]byte) (bool, error), error) {
			if err := compiled.reset(term, escapeBytes, escapeEnabled); err != nil {
				return nil, err
			}
			return compiled.match, nil
		}
	default:
		// Use the same bounded segment search as LIKE. In particular, a
		// mixed segment that fits Shift-And never pays anchor retry costs.
		weight := collation.CharWeightFunc(func(dst []uint32, value []byte) ([]uint32, int) {
			r, n := utf8.DecodeRune(value)
			return append(dst, uint32(r)), n
		})
		switch fold {
		case likeFoldGeneralCI:
			weight = collation.GeneralCICharWeight
		case likeFoldUnicodeCI:
			weight = collation.UCA400CharWeight
		}
		var releasePattern func()
		defer func() {
			if releasePattern != nil {
				releasePattern()
			}
		}()
		prepareMatcher = func(term []byte) (func([]byte) (bool, error), error) {
			if !utf8.Valid(term) {
				return nil, moerr.NewInvalidArg(proc.Ctx, "json_search", "invalid search string")
			}
			if reserve != nil {
				if releasePattern != nil {
					releasePattern()
					releasePattern = nil
				}
				// The shared tokenizer retains token and literal weight slices.
				undo, err := reserve(128 * uint64(max(1, len(term))))
				if err != nil {
					return nil, err
				}
				releasePattern = undo
			}
			tokens, err := collation.TokenizeLikePattern(proc.Ctx, term, escape, escapeEnabled, weight)
			if err != nil {
				return nil, err
			}
			return func(value []byte) (bool, error) {
				if reserve != nil {
					// Per-character weight slices are scoped to one leaf.
					undo, err := reserve(64 * uint64(max(1, len(value))))
					if err != nil {
						return false, err
					}
					defer undo()
				}
				matched, err := collation.MatchLikePattern(proc.Ctx, tokens, value, weight)
				if _, ok := err.(*collation.LikeResourceLimitError); ok {
					return false, moerr.NewInternalErrorNoCtx(err.Error())
				}
				return matched, err
			}, nil
		}
	}
	if termInput.IsConst() {
		prepare := prepareMatcher
		var cached func([]byte) (bool, error)
		prepareMatcher = func(term []byte) (func([]byte) (bool, error), error) {
			if cached == nil {
				var err error
				cached, err = prepare(term)
				if err != nil {
					return nil, err
				}
			}
			return cached, nil
		}
	}
	// Keep all active filters charged together only until this row finishes.
	searchRow := func(row int) (bool, error) {
		rawDocument, documentNull := documentWrapper.GetStrValue(uint64(row))
		if documentNull {
			return false, nil
		}
		document, err := parseDocument(rawDocument)
		if err != nil {
			return false, err
		}
		one, modeNull, err := readMode(row)
		if err != nil || modeNull {
			return false, err
		}
		for i, readPath := range readPaths {
			path, lease, err := readPath(row)
			if err != nil || path == nil {
				return false, err
			}
			if lease != nil {
				defer lease.Release()
			}
			paths[i] = path
		}
		term, termNull := termWrapper.GetStrValue(uint64(row))
		if termNull {
			return false, nil
		}
		match, err := prepareMatcher(term)
		if err != nil {
			return false, err
		}
		return document.WriteSearchStringPaths(
			proc.Ctx, paths, match, one, jsonSearchMaxResultBytes, reserve, rs.AppendBytesWithWriter,
		)
	}
	for row := 0; row < length; row++ {
		if err := proc.Ctx.Err(); err != nil {
			return err
		}
		found, err := searchRow(row)
		clear(paths[:npaths])
		if err != nil {
			return err
		}
		if !found {
			if err := proc.Ctx.Err(); err != nil {
				return err
			}
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
		}
	}
	return proc.Ctx.Err()
}
