// Copyright 2026 Matrix Origin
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
	"context"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexp"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type jsonSearchPatternCache struct {
	valid         bool
	text          string
	escape        rune
	escapeEnabled bool
	reg           *regexp.Regexp
}

type opBuiltInJsonSearch struct {
	regMap       regexpSet
	modeCache    jsonContainsPathModeCache
	pathCache    []jsonContainsPathPathCache
	patternCache jsonSearchPatternCache
}

func newOpBuiltInJsonSearch() *opBuiltInJsonSearch {
	return &opBuiltInJsonSearch{
		regMap: regexpSet{
			mp: make(map[regexpCacheKey]*regexp.Regexp, mapSizeForRegexp),
		},
	}
}

func jsonSearchDocumentArgumentError(ctx context.Context, typ types.Type, binarySource bool) error {
	if binarySource || (typ.Oid.IsMySQLString() && !jsonDepthStringTypeSupported(typ)) {
		return moerr.NewInvalidJSONCharset(ctx, "binary")
	}
	return moerr.NewInvalidTypeForJSONParam(ctx, 1, "json_search")
}

func jsonSearchCheckFn(_ []overload, inputs []types.Type) checkResult {
	if len(inputs) < 3 {
		return newCheckResultWithFailure(failedFunctionParametersWrong)
	}

	ts := make([]types.Type, len(inputs))
	allMatch := true

	switch {
	case inputs[0].Oid == types.T_any:
		ts[0] = types.T_varchar.ToType()
		allMatch = false
	case inputs[0].Oid == types.T_json || inputs[0].Oid.IsMySQLString():
		// Allow binary/varbinary/blob expressions through binding so SQL NULL
		// rows return SQL NULL while non-NULL binary values raise 3144 at eval.
		ts[0] = inputs[0]
	default:
		return newCheckResultWithInvalidJSONArgument(1)
	}

	for i := 1; i < len(inputs); i++ {
		switch {
		case inputs[i].Oid.IsMySQLString():
			ts[i] = inputs[i]
		case inputs[i].Oid == types.T_any:
			ts[i] = types.T_varchar.ToType()
			allMatch = false
		default:
			if canCast, _ := fixedImplicitTypeCast(inputs[i], types.T_varchar); canCast {
				ts[i] = types.T_varchar.ToType()
				allMatch = false
			} else {
				return newCheckResultWithFailure(failedFunctionParametersWrong)
			}
		}
	}

	if allMatch {
		return newCheckResultWithSuccess(0)
	}
	return newCheckResultWithCast(0, ts)
}

func jsonSearchProcCtx(proc *process.Process) context.Context {
	if proc != nil && proc.Ctx != nil {
		return proc.Ctx
	}
	return context.Background()
}

func jsonSearchCheckPreparedDocRow(input *vector.Vector, ctx context.Context, row uint64) error {
	if input == nil {
		return nil
	}
	if jsonDepthTypeSupported(*input.GetType()) && !input.GetIsBin() &&
		input.GetPrepareParamKind() == vector.PrepareParamNone {
		return nil
	}
	if input.IsNull(row) {
		return nil
	}
	binarySource := input.GetIsBin() || input.GetPrepareParamKind() == vector.PrepareParamBinaryString
	return jsonSearchDocumentArgumentError(ctx, *input.GetType(), binarySource)
}

func jsonSearchResolveRuntimeEscape(
	parameters []*vector.Vector,
	proc *process.Process,
	ctx context.Context,
) (rune, bool, error) {
	if len(parameters) < 4 {
		if sessionNoBackslashEscapes(proc) {
			return 0, false, nil
		}
		return DefaultEscapeChar, true, nil
	}

	escVec := parameters[3]
	if !escVec.IsConst() {
		return 0, false, moerr.NewWrongArguments(ctx, "ESCAPE")
	}
	if escVec.IsConstNull() {
		return DefaultEscapeChar, true, nil
	}
	escWrapper := vector.GenerateFunctionStrParameter(escVec)
	escBytes, isNull := escWrapper.GetStrValue(0)
	if isNull {
		return DefaultEscapeChar, true, nil
	}
	if len(escBytes) == 0 {
		return 0, false, nil
	}
	if !utf8.Valid(escBytes) || utf8.RuneCount(escBytes) > 1 {
		return 0, false, moerr.NewWrongArguments(ctx, "ESCAPE")
	}
	escRune, _ := utf8.DecodeRune(escBytes)
	return escRune, true, nil
}

func (op *opBuiltInJsonSearch) getMode(
	ctx context.Context,
	modeVec *vector.Vector,
	wrapper vector.FunctionParameterWrapper[types.Varlena],
	row uint64,
) (jsonContainsPathMode, bool, error) {
	if modeVec.IsConst() && op.modeCache.valid {
		modeBytes, modeNull := wrapper.GetStrValue(0)
		if modeNull && op.modeCache.isNull {
			return op.modeCache.mode, true, nil
		}
		if !modeNull && !op.modeCache.isNull && op.modeCache.text == string(modeBytes) {
			return op.modeCache.mode, false, nil
		}
	}

	modeBytes, modeNull := wrapper.GetStrValue(row)
	if modeNull {
		if modeVec.IsConst() {
			op.modeCache = jsonContainsPathModeCache{valid: true, isNull: true}
		}
		return jsonContainsPathOne, true, nil
	}

	modeText := string(modeBytes)
	var mode jsonContainsPathMode
	switch {
	case strings.EqualFold(modeText, "one"):
		mode = jsonContainsPathOne
	case strings.EqualFold(modeText, "all"):
		mode = jsonContainsPathAll
	default:
		return jsonContainsPathOne, false, moerr.NewJSONBadOneOrAllArg(ctx, "json_search")
	}
	if modeVec.IsConst() {
		op.modeCache = jsonContainsPathModeCache{valid: true, text: modeText, mode: mode}
	}
	return mode, false, nil
}

func (op *opBuiltInJsonSearch) getPath(
	ctx context.Context,
	pathVec *vector.Vector,
	wrapper vector.FunctionParameterWrapper[types.Varlena],
	row uint64,
	index int,
) (*bytejson.Path, bool, error) {
	cache := &op.pathCache[index]
	if pathVec.IsConst() && cache.valid {
		pathBytes, pathNull := wrapper.GetStrValue(0)
		if pathNull && cache.isNull {
			return nil, true, nil
		}
		if !pathNull && !cache.isNull && cache.text == string(pathBytes) {
			return cache.path, false, nil
		}
	}

	pathBytes, pathNull := wrapper.GetStrValue(row)
	if pathNull {
		if pathVec.IsConst() {
			*cache = jsonContainsPathPathCache{valid: true, isNull: true}
		}
		return nil, true, nil
	}

	pathText := string(pathBytes)
	path, err := bytejson.ParseSearchJsonPath(pathText)
	if err != nil {
		return nil, false, moerr.NewInvalidJSONPath(ctx)
	}
	if pathVec.IsConst() {
		*cache = jsonContainsPathPathCache{valid: true, text: pathText, path: &path}
	}
	return &path, false, nil
}

func (op *opBuiltInJsonSearch) getPatternMatcher(
	searchVec *vector.Vector,
	searchBytes []byte,
	escape rune,
	escapeEnabled bool,
) (*regexp.Regexp, error) {
	if searchVec.IsConst() && op.patternCache.valid &&
		op.patternCache.escape == escape &&
		op.patternCache.escapeEnabled == escapeEnabled &&
		op.patternCache.text == string(searchBytes) {
		return op.patternCache.reg, nil
	}

	reg, err := op.regMap.prepareLikeRegexp(searchBytes, escape, escapeEnabled, false, false)
	if err != nil {
		return nil, err
	}
	if searchVec.IsConst() {
		op.patternCache = jsonSearchPatternCache{
			valid:         true,
			text:          string(searchBytes),
			escape:        escape,
			escapeEnabled: escapeEnabled,
			reg:           reg,
		}
	}
	return reg, nil
}

func (op *opBuiltInJsonSearch) jsonSearch(
	parameters []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
) error {
	ctx := jsonSearchProcCtx(proc)
	rs := vector.MustFunctionResult[types.Varlena](result)

	if selectList != nil && selectList.IgnoreAllRow() {
		for i := 0; i < length; i++ {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
		}
		return nil
	}

	docVec := parameters[0]
	modeVec := parameters[1]
	searchVec := parameters[2]
	docWrapper := vector.GenerateFunctionStrParameter(docVec)
	modeWrapper := vector.GenerateFunctionStrParameter(modeVec)
	searchWrapper := vector.GenerateFunctionStrParameter(searchVec)

	numPaths := 0
	if len(parameters) > 4 {
		numPaths = len(parameters) - 4
	}
	var pathWrappers []vector.FunctionParameterWrapper[types.Varlena]
	var rowPaths []*bytejson.Path
	if numPaths > 0 {
		pathWrappers = make([]vector.FunctionParameterWrapper[types.Varlena], numPaths)
		for j := 0; j < numPaths; j++ {
			pathWrappers[j] = vector.GenerateFunctionStrParameter(parameters[j+4])
		}
		if len(op.pathCache) != numPaths {
			op.pathCache = make([]jsonContainsPathPathCache, numPaths)
		}
		rowPaths = make([]*bytejson.Path, numPaths)
	}

	checkCancelled := func() error {
		return ctx.Err()
	}

	docIsJSON := docVec.GetType().Oid == types.T_json
	escapeResolved := false
	var escapeRune rune
	var escapeEnabled bool

rowLoop:
	for i := uint64(0); i < uint64(length); i++ {
		if selectList != nil && !selectList.ShouldEvalAllRow() && selectList.Contains(i) {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		if err := checkCancelled(); err != nil {
			return err
		}
		if err := jsonSearchCheckPreparedDocRow(docVec, ctx, i); err != nil {
			return err
		}

		docBytes, docNull := docWrapper.GetStrValue(i)
		if docNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		var doc bytejson.ByteJson
		var err error
		if docIsJSON {
			if len(docBytes) == 0 {
				return moerr.NewInvalidArg(ctx, "json_search", "invalid JSON document")
			}
			doc = types.DecodeJson(docBytes)
		} else {
			doc, err = types.ParseSliceToByteJsonWithDepthLimit(docBytes, bytejson.JSONDocumentMaxNestingDepth)
			if err != nil {
				if bytejson.IsJSONDocumentDepthError(err) {
					return err
				}
				return moerr.NewInvalidJSONTextInParam(ctx, 1, "json_search")
			}
		}

		mode, modeNull, err := op.getMode(ctx, modeVec, modeWrapper, i)
		if err != nil {
			return err
		}
		if modeNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		if !escapeResolved {
			escapeRune, escapeEnabled, err = jsonSearchResolveRuntimeEscape(parameters, proc, ctx)
			if err != nil {
				return err
			}
			escapeResolved = true
		}

		for j := 0; j < numPaths; j++ {
			path, pathNull, err := op.getPath(ctx, parameters[j+4], pathWrappers[j], i, j)
			if err != nil {
				return err
			}
			if pathNull {
				if err := rs.AppendBytes(nil, true); err != nil {
					return err
				}
				continue rowLoop
			}
			rowPaths[j] = path
		}

		searchBytes, searchNull := searchWrapper.GetStrValue(i)
		if searchNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		reg, err := op.getPatternMatcher(searchVec, searchBytes, escapeRune, escapeEnabled)
		if err != nil {
			return err
		}
		matchFn := func(candidate []byte) (bool, error) {
			return reg.Match(candidate), nil
		}

		locations, err := doc.Search(rowPaths, mode == jsonContainsPathOne, matchFn, checkCancelled)
		if err != nil {
			return err
		}
		if len(locations) == 0 {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		if err := rs.AppendByteJson(bytejson.BuildJSONSearchResult(locations), false); err != nil {
			return err
		}
	}
	return nil
}
