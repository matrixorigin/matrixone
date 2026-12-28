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
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestJSONSearchRegistrationAndTypeCheck(t *testing.T) {
	ctx := context.Background()
	for _, args := range [][]types.Type{
		{types.T_json.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		{types.T_text.ToType(), types.T_char.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
		{types.T_json.ToType(), types.T_varchar.ToType(), types.T_int64.ToType()},
		{types.T_json.ToType(), types.T_varchar.ToType(), types.T_json.ToType()},
		{types.T_json.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_json.ToType()},
		{types.T_json.ToType(), types.T_int64.ToType(), types.T_varchar.ToType()},
		{types.T_any.ToType(), types.T_any.ToType(), types.T_any.ToType()},
	} {
		resolved, err := GetFunctionByName(ctx, "json_search", args)
		require.NoError(t, err)
		require.Equal(t, int32(JSON_SEARCH), resolved.fid)
		require.Equal(t, types.T_json, resolved.retType.Oid)
	}

	for _, args := range [][]types.Type{
		{types.T_json.ToType(), types.T_varchar.ToType()},
		{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
	} {
		_, err := GetFunctionByName(ctx, "json_search", args)
		require.Error(t, err)
	}

	overload, err := GetFunctionByName(ctx, "json_search", []types.Type{
		types.T_json.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
	})
	require.NoError(t, err)
	require.False(t, DeduceNotNullable(overload.GetEncodedOverloadID(), nil))
}

func TestJSONSearchOneAllAndLocations(t *testing.T) {
	proc := testutil.NewProcess(t)
	document := `{"a":["x","x"],"one potato":{"x":"x"},"nested":[{"x":"x"}],"n":1,"bool":true,"z":null}`

	vec := runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{document}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"one"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"x"}, nil),
		},
		types.T_json.ToType(), JSONSearch)
	require.Equal(t, `"$.a[0]"`, jsonVectorRowString(t, vec, 0))

	vec = runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_json.ToType(), []string{mustJsonBinaryString(t, document)}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"one"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"x"}, nil),
		},
		types.T_json.ToType(), JSONSearch)
	require.Equal(t, `"$.a[0]"`, jsonVectorRowString(t, vec, 0))

	vec = runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{document}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"ALL"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"x"}, nil),
		},
		types.T_json.ToType(), JSONSearch)
	require.JSONEq(t, `["$.a[0]","$.a[1]","$.nested[0].x","$.\"one potato\".x"]`,
		jsonVectorRowString(t, vec, 0))

	vec = runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{document}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"all"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"x"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.a[*]"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.a[1]"}, nil),
		},
		types.T_json.ToType(), JSONSearch)
	require.JSONEq(t, `["$.a[0]","$.a[1]"]`, jsonVectorRowString(t, vec, 0))
}

func TestJSONSearchAllSingleMatchIsScalar(t *testing.T) {
	proc := testutil.NewProcess(t)
	vec := runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"a":"x"}`}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"all"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"x"}, nil),
		}, types.T_json.ToType(), JSONSearch)
	require.Equal(t, `"$.a"`, jsonVectorRowString(t, vec, 0))
}

func TestJSONSearchCaseNullAndLikeEscapes(t *testing.T) {
	proc := testutil.NewProcess(t)
	document := `["abc","ABC","a_b","a%b","a\\b"]`
	binaryPattern := types.T_varchar.ToType()
	binaryPattern.Charset = types.CharsetUTF8MB4Bin

	vec := runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{document}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"all"}, nil),
			NewFunctionTestConstInput(binaryPattern, []string{"abc"}, nil),
		},
		types.T_json.ToType(), JSONSearch)
	require.JSONEq(t, `"$[0]"`, jsonVectorRowString(t, vec, 0))

	vec = runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{document}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"all"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a!_b"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"!"}, nil),
		},
		types.T_json.ToType(), JSONSearch)
	require.JSONEq(t, `"$[2]"`, jsonVectorRowString(t, vec, 0))

	vec = runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{document}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"all"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`a\%b`}, nil),
		},
		types.T_json.ToType(), JSONSearch)
	require.JSONEq(t, `"$[3]"`, jsonVectorRowString(t, vec, 0))

	vec = runJsonFunctionForTest(t, proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{document}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"all"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"no-match"}, nil),
		},
		types.T_json.ToType(), JSONSearch)
	require.True(t, vec.IsNull(0))
}

func TestJSONSearchUnicodePatternVariesByRow(t *testing.T) {
	proc := testutil.NewProcess(t)
	patternType := types.T_varchar.ToType()
	patternType.Charset = types.CharsetUTF8MB4UnicodeCI
	doc := `["É","Å"]`
	vec := runJsonFunctionForTest(t, proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{doc, doc, doc}, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"one"}, nil),
		NewFunctionTestInput(patternType, []string{"e", "a", "z"}, nil),
	}, types.T_json.ToType(), JSONSearch)
	require.Equal(t, `"$[0]"`, jsonVectorRowString(t, vec, 0))
	require.Equal(t, `"$[1]"`, jsonVectorRowString(t, vec, 1))
	require.True(t, vec.IsNull(2))
}

func TestJSONSearchFlatEscapeVectorMustBeUniform(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		name   string
		escape []string
		fail   bool
	}{
		{name: "uniform", escape: []string{"!", "!"}},
		{name: "varying", escape: []string{"!", "?"}, fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := types.T_varchar.ToType()
			fc := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(text, []string{`["a_b"]`, `["a_b"]`}, nil),
					NewFunctionTestConstInput(text, []string{"one"}, nil),
					NewFunctionTestConstInput(text, []string{"a!_b"}, nil),
					NewFunctionTestInput(text, tc.escape, nil),
				}, NewFunctionTestResult(types.T_json.ToType(), tc.fail, nil, nil), JSONSearch)
			defer fc.Free()
			require.NoError(t, fc.result.PreExtendAndReset(2))
			err := fc.fn(fc.parameters, fc.result, proc, 2)
			if tc.fail {
				require.ErrorContains(t, err, "Incorrect arguments to json_search")
				return
			}
			require.NoError(t, err)
			for row := range 2 {
				require.Equal(t, `"$[0]"`, jsonVectorRowString(t, fc.result.GetResultVector(), uint64(row)))
			}
		})
	}
}

func TestJSONSearchDocumentAndPathOrdering(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tt := range []struct {
		name         string
		document     string
		documentNull bool
		mode         string
		modeNull     bool
		term         string
		termNull     bool
		path         string
		pathNull     bool
		withPath     bool
		wantError    string
		wantNull     bool
	}{
		{name: "document null suppresses invalid mode", documentNull: true, mode: "invalid", term: "x", wantNull: true},
		{name: "invalid document precedes mode", document: "not json", mode: "invalid", term: "x", wantError: "invalid JSON document"},
		{name: "invalid mode precedes term null", document: `{"a":"x"}`, mode: "invalid", termNull: true, wantError: "Incorrect arguments to json_search"},
		{name: "malformed path precedes null term", document: `{"a":"x"}`, mode: "one", termNull: true, path: "not-a-path", withPath: true, wantError: "invalid json path"},
		{name: "null term with valid path returns null", document: `{"a":"x"}`, mode: "one", termNull: true, path: "$.a", withPath: true, wantNull: true},
		{name: "null path returns null", document: `{"a":"x"}`, mode: "one", term: "x", pathNull: true, withPath: true, wantNull: true},
		{name: "malformed path errors", document: `{"a":"x"}`, mode: "one", term: "x", path: "not-a-path", withPath: true, wantError: "invalid json path"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tt.document}, []bool{tt.documentNull}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tt.mode}, []bool{tt.modeNull}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tt.term}, []bool{tt.termNull}),
			}
			if tt.withPath {
				inputs = append(inputs,
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{tt.path}, []bool{tt.pathNull}),
				)
			}
			fc := NewFunctionTestCase(
				proc,
				inputs,
				NewFunctionTestResult(types.T_json.ToType(), tt.wantError != "", nil, nil),
				JSONSearch,
			)
			defer fc.Free()
			require.NoError(t, fc.result.PreExtendAndReset(1))
			err := fc.fn(fc.parameters, fc.result, proc, 1)
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantNull, fc.result.GetResultVector().IsNull(0))
		})
	}
}

func TestJSONSearchPreparedNumericPattern(t *testing.T) {
	proc := testutil.NewProcess(t)
	document, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(`[1,"1"]`), 1, proc.Mp())
	require.NoError(t, err)
	defer document.Free(proc.Mp())
	mode, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("one"), 1, proc.Mp())
	require.NoError(t, err)
	defer mode.Free(proc.Mp())
	input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer input.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(input, int64(1), false, proc.Mp()))

	result := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(1))
	require.NoError(t, JSONSearch([]*vector.Vector{document, mode, input}, result, proc, 1))
	require.Equal(t, `"$[1]"`, types.DecodeJson(result.GetResultVector().GetBytesAt(0)).String())
}

func TestJSONSearchNumericModeOrder(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		name         string
		document     string
		documentNull bool
		modeNull     bool
		wantError    string
	}{
		{name: "null document bypasses numeric mode", documentNull: true},
		{name: "numeric mode is null", document: `["x"]`, modeNull: true},
		{name: "numeric mode is invalid", document: `["x"]`, wantError: "Incorrect arguments to json_search"},
		{name: "document error takes precedence", document: "not json", wantError: "invalid JSON document"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testCase := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.document}, []bool{tc.documentNull}),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, []bool{tc.modeNull}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"x"}, nil),
			}, NewFunctionTestResult(types.T_json.ToType(), tc.wantError != "", nil, nil), JSONSearch)
			defer testCase.Free()
			require.NoError(t, testCase.result.PreExtendAndReset(1))
			err := testCase.fn(testCase.parameters, testCase.result, proc, 1)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.True(t, testCase.result.GetResultVector().IsNull(0))
		})
	}
}

func TestJSONSearchPreparedTextAndBinaryProvenance(t *testing.T) {
	proc := testutil.NewProcess(t)
	document, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(`{"a":"x"}`), 1, proc.Mp())
	require.NoError(t, err)
	defer document.Free(proc.Mp())
	mode, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("one"), 1, proc.Mp())
	require.NoError(t, err)
	defer mode.Free(proc.Mp())

	term := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer term.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(term, []byte("x"), false, proc.Mp()))

	result := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(1))
	require.NoError(t, JSONSearch(
		[]*vector.Vector{document, mode, term}, result, proc, 1))
	require.Equal(t, `"$.a"`, jsonVectorRowString(t, result.GetResultVector(), 0))

	term.ResetWithSameType()
	require.NoError(t, vector.AppendBytes(term, []byte("x"), false, proc.Mp()))
	result.SetArgumentIsBin([]bool{false, false, true})
	require.NoError(t, result.PreExtendAndReset(1))
	require.NoError(t, JSONSearch(
		[]*vector.Vector{document, mode, term}, result, proc, 1))
	require.Equal(t, `"$.a"`, jsonVectorRowString(t, result.GetResultVector(), 0))

	result.SetArgumentIsBin([]bool{true, false, false})
	require.NoError(t, result.PreExtendAndReset(1))
	require.ErrorContains(t, JSONSearch(
		[]*vector.Vector{document, mode, term}, result, proc, 1), "CHARACTER SET 'binary'")

	nullTerm := vector.NewConstNull(types.T_int64.ToType(), 1, proc.Mp())
	defer nullTerm.Free(proc.Mp())
	result.SetArgumentIsBin(nil)
	require.NoError(t, result.PreExtendAndReset(1))
	require.NoError(t, JSONSearch(
		[]*vector.Vector{document, mode, nullTerm}, result, proc, 1))
	require.True(t, result.GetResultVector().IsNull(0))
}

func TestJSONSearchErrorDoesNotPoisonReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	document := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	mode := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	term := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer document.Free(proc.Mp())
	defer mode.Free(proc.Mp())
	defer term.Free(proc.Mp())

	result := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
	defer result.Free()

	run := func(doc, matchMode, search string) error {
		document.ResetWithSameType()
		mode.ResetWithSameType()
		term.ResetWithSameType()
		require.NoError(t, vector.AppendBytes(document, []byte(doc), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(mode, []byte(matchMode), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(term, []byte(search), false, proc.Mp()))
		require.NoError(t, result.PreExtendAndReset(1))
		return JSONSearch(
			[]*vector.Vector{document, mode, term},
			result,
			proc,
			1,
		)
	}

	require.Error(t, run(`{"a":"x"}`, "invalid", "x"))
	require.NoError(t, run(`{"a":"x"}`, "one", "x"))
	require.Equal(t, `"$.a"`, jsonVectorRowString(t, result.GetResultVector(), 0))
}

func TestJSONSearchPreservesDocumentDepthError(t *testing.T) {
	proc := testutil.NewProcess(t)
	tooDeep := strings.Repeat(`{"a":`, bytejson.JSONDocumentMaxNestingDepth+1) +
		`"x"` + strings.Repeat(`}`, bytejson.JSONDocumentMaxNestingDepth+1)
	fc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{tooDeep}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"one"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"x"}, nil),
		},
		NewFunctionTestResult(types.T_json.ToType(), true, nil, nil),
		JSONSearch,
	)
	defer fc.Free()
	require.NoError(t, fc.result.PreExtendAndReset(1))
	err := fc.fn(fc.parameters, fc.result, proc, 1)
	require.ErrorContains(t, err, "nesting depth exceeds 100")
}

func TestJSONSearchBitPatternUsesDeclaredWidth(t *testing.T) {
	proc := testutil.NewProcess(t)
	bit := types.T_bit.ToType()
	bit.Width = 16
	testCase := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`["x","\u0000x","\u0000X"]`}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"one"}, nil),
			NewFunctionTestInput(bit, []uint64{0x78, 0x58}, nil),
		},
		NewFunctionTestResult(types.T_json.ToType(), false, nil, nil),
		JSONSearch,
	)
	defer testCase.Free()
	require.NoError(t, testCase.result.PreExtendAndReset(2))
	require.NoError(t, testCase.fn(testCase.parameters, testCase.result, proc, 2))
	out := testCase.result.GetResultVector()
	require.Equal(t, `"$[1]"`, jsonVectorRowString(t, out, 0))
	require.Equal(t, `"$[2]"`, jsonVectorRowString(t, out, 1))
}

func TestJSONSearchNullScalarDoesNotAllocate(t *testing.T) {
	proc := testutil.NewProcess(t)
	numeric := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer numeric.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(numeric, int64(0), true, proc.Mp()))
	require.NoError(t, vector.AppendFixed(numeric, int64(1), false, proc.Mp()))

	mode := jsonSearchModeReader(numeric, proc)
	path := jsonSearchPathReader(numeric, proc, false, proc.Mp())
	_, null, err := mode(0)
	require.NoError(t, err)
	require.True(t, null)
	parsed, _, err := path(0)
	require.NoError(t, err)
	require.Nil(t, parsed)
	require.Zero(t, testing.AllocsPerRun(20, func() {
		_, _, _ = mode(0)
		_, _, _ = path(0)
	}))
	_, _, err = mode(1)
	require.ErrorContains(t, err, "Incorrect arguments to json_search")
	_, _, err = path(1)
	require.ErrorContains(t, err, "invalid json path '1'")
}

func TestJSONSearchReservesTemporaryPathsInResultAccount(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"` + strings.Repeat("a", 8192) + `":"x"}`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"one"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"x"}, nil),
	}
	fc := NewFunctionTestCase(proc, inputs, NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JSONSearch)
	defer fc.Free()
	require.False(t, proc.Mp().IsView())

	for _, tc := range []struct {
		name      string
		limit     uint64
		wantError bool
	}{
		{"reject temporary growth", 12 << 10, true},
		{"release temporary paths after writing", 128 << 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry, err := mpool.NewAllocationAccountRegistry(1, 32)
			require.NoError(t, err)
			account, err := registry.Open(tc.limit)
			require.NoError(t, err)
			pool, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)
			out := vector.NewFunctionResultWrapper(types.T_json.ToType(), pool)
			defer func() {
				out.Free()
				require.Zero(t, account.Snapshot().Used)
			}()
			require.NoError(t, out.PreExtendAndReset(1))

			err = JSONSearch(fc.parameters, out, proc, 1)
			if tc.wantError {
				require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
				return
			}
			require.NoError(t, err)
			require.Equal(t, `"$.`+strings.Repeat("a", 8192)+`"`, jsonVectorRowString(t, out.GetResultVector(), 0))
		})
	}
}

func TestJSONSearchBinaryMatcherUsesResultAccount(t *testing.T) {
	proc := testutil.NewProcess(t)
	pattern := strings.Repeat("x", 8192)
	fc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`["x"]`}, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"one"}, nil),
		NewFunctionTestConstInput(types.T_varbinary.ToType(), []string{pattern}, nil),
	}, NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JSONSearch)
	defer fc.Free()

	registry, err := mpool.NewAllocationAccountRegistry(1, 32)
	require.NoError(t, err)
	account, err := registry.Open(8 << 10)
	require.NoError(t, err)
	pool, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	out := vector.NewFunctionResultWrapper(types.T_json.ToType(), pool)
	defer func() {
		out.Free()
		require.Zero(t, account.Snapshot().Used)
	}()
	require.NoError(t, out.PreExtendAndReset(1))
	used := account.Snapshot().Used
	require.ErrorIs(t, JSONSearch(fc.parameters, out, proc, 1), mpool.ErrAllocationAccountCapacity)
	require.Equal(t, used, account.Snapshot().Used)
}

func TestJSONSearchUnicodeMixedSegment(t *testing.T) {
	proc := testutil.NewProcess(t)
	text := types.T_varchar.ToType()
	pattern := text
	pattern.Charset = types.CharsetUTF8MB4UnicodeCI
	prefix := strings.Repeat("É", 65536) + "界"
	out := runJsonFunctionForTest(t, proc, []FunctionTestInput{
		NewFunctionTestInput(text, []string{"[\"" + prefix + "\"]", "[\"" + prefix + "z_\"]"}, nil),
		NewFunctionTestConstInput(text, []string{"one"}, nil),
		NewFunctionTestConstInput(pattern, []string{"%" + strings.Repeat("e", 1024) + "_z!_%"}, nil),
		NewFunctionTestConstInput(text, []string{"!"}, nil),
	}, types.T_json.ToType(), JSONSearch)
	require.True(t, out.IsNull(0))
	require.Equal(t, "\"$[0]\"", jsonVectorRowString(t, out, 1))
}

func TestJSONSearchAnchorWorkLimit(t *testing.T) {
	// Same over-mask-budget segment as TestMatchLikePatternAnchorSearchResourceLimit.
	var term strings.Builder
	term.WriteString("%" + strings.Repeat("a_", 11200))
	for _, r := range "abcdefghijklmnopqrstuvwxyz0123456789αβγδεζηθικλμνξοπρστυφχψωабвгдежзийклмнопрстуфхцчшщъыьэюя" {
		term.WriteRune(r)
		term.WriteByte('_')
	}
	term.WriteByte('%')
	proc := testutil.NewProcess(t)
	text := types.T_varchar.ToType()
	pattern := text
	pattern.Charset = types.CharsetUTF8MB4UnicodeCI
	fc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(text, []string{"[\"" + strings.Repeat("a", 24200) + "\"]"}, nil),
		NewFunctionTestConstInput(text, []string{"one"}, nil),
		NewFunctionTestConstInput(pattern, []string{term.String()}, nil),
	}, NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JSONSearch)
	defer fc.Free()
	require.ErrorContains(t, JSONSearch(fc.parameters, fc.result, proc, 1), "LIKE pattern resource limit exceeded: total anchor-search work bound")
}

func TestJSONSearchFilterAccountAndReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	registry, err := mpool.NewAllocationAccountRegistry(1, 32)
	require.NoError(t, err)
	account, err := registry.Open(16 << 10)
	require.NoError(t, err)
	pool, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	out := vector.NewFunctionResultWrapper(types.T_json.ToType(), pool)
	defer func() {
		out.Free()
		require.Zero(t, account.Snapshot().Used)
	}()
	run := func(paths ...FunctionTestInput) error {
		t.Helper()
		args := make([]FunctionTestInput, 0, 4+len(paths))
		args = append(args,
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"{}"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"one"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"x"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"!"}, nil),
		)
		fc := NewFunctionTestCase(proc, append(args, paths...), NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JSONSearch)
		defer fc.Free()
		require.NoError(t, out.PreExtendAndReset(1))
		err := JSONSearch(fc.parameters, out, proc, 1)
		if err == nil {
			require.True(t, out.GetResultVector().IsNull(0))
		}
		return err
	}
	path := func(s string) FunctionTestInput {
		return NewFunctionTestInput(types.T_varchar.ToType(), []string{s}, nil)
	}
	short := path("$.a")
	require.NoError(t, run(short))
	used := account.Snapshot().Used
	long := "$" + strings.Repeat(".a", 65536)
	for _, filter := range []FunctionTestInput{path(long), NewFunctionTestConstInput(types.T_varchar.ToType(), []string{long}, nil)} {
		require.ErrorIs(t, run(short, filter), mpool.ErrAllocationAccountCapacity)
		require.Equal(t, used, account.Snapshot().Used)
	}
	// Either filter fits on its own. Keeping both must charge both.
	medium := path("$" + strings.Repeat(".a", 43))
	require.NoError(t, run(medium))
	require.ErrorIs(t, run(medium, medium), mpool.ErrAllocationAccountCapacity)
	require.Equal(t, used, account.Snapshot().Used)
	require.NoError(t, run(short, NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{true})))
	require.Equal(t, used, account.Snapshot().Used)
	require.ErrorContains(t, run(short, path("$[")), "invalid json path")
	require.Equal(t, used, account.Snapshot().Used)
	require.NoError(t, run(short, short))
	require.Equal(t, used, account.Snapshot().Used)
}

func TestJSONSearchCanceledNullBatch(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithCancel(proc.Ctx)
	cancel()
	proc.Ctx = ctx
	for _, nullArg := range []int{0, 1, 2, 4} {
		args := make([]FunctionTestInput, 0, 5)
		for i, value := range []string{"{}", "one", "x", "!", "$.a"} {
			args = append(args, NewFunctionTestInput(types.T_varchar.ToType(), []string{value, value}, []bool{i == nullArg, i == nullArg}))
		}
		fc := NewFunctionTestCase(proc, args, NewFunctionTestResult(types.T_json.ToType(), false, nil, nil), JSONSearch)
		defer fc.Free()
		out := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
		defer out.Free()
		require.NoError(t, out.PreExtendAndReset(2))
		require.ErrorIs(t, JSONSearch(fc.parameters, out, proc, 2), context.Canceled, "NULL argument %d", nullArg)
	}
}
