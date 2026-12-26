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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestJsonSearchRegistrationAndTypeCheck(t *testing.T) {
	ctx := context.Background()

	// Valid document types with 3..5 arguments (including binary string types,
	// which defer non-NULL rejection to row evaluation so NULL binary rows yield NULL).
	for _, docType := range []types.Type{
		types.T_json.ToType(),
		types.T_char.ToType(),
		types.T_varchar.ToType(),
		types.T_text.ToType(),
		types.T_binary.ToType(),
		types.T_varbinary.ToType(),
		types.T_blob.ToType(),
		{Oid: types.T_varchar, Size: 24, Width: 16, Charset: types.CharsetBinary},
		types.T_any.ToType(),
	} {
		resolved, err := GetFunctionByName(ctx, "json_search", []types.Type{
			docType,
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
			types.T_any.ToType(),
			types.T_varchar.ToType(),
		})
		require.NoError(t, err, docType)
		require.Equal(t, int32(JSON_SEARCH), resolved.fid)
		require.Equal(t, int32(0), resolved.overloadId)
		require.Equal(t, types.T_json, resolved.retType.Oid)
		require.False(t, DeduceNotNullable(resolved.GetEncodedOverloadID(), []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_json), NotNullable: true}},
			{Typ: plan.Type{Id: int32(types.T_varchar), NotNullable: true}},
			{Typ: plan.Type{Id: int32(types.T_varchar), NotNullable: true}},
		}))
	}

	// Non-string scalar search/escape args cast to varchar.
	resolved, err := GetFunctionByName(ctx, "json_search", []types.Type{
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_int64.ToType(),
		types.T_int64.ToType(),
	})
	require.NoError(t, err)
	require.True(t, resolved.needCast)
	require.Equal(t, types.T_varchar, resolved.targetTypes[2].Oid)
	require.Equal(t, types.T_varchar, resolved.targetTypes[3].Oid)

	// Unsupported non-document argument type that cannot cast to varchar.
	_, err = GetFunctionByName(ctx, "json_search", []types.Type{
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_array_float32.ToType(),
	})
	require.Error(t, err)

	// Arity < 3 raises ER_WRONG_PARAMCOUNT_TO_NATIVE_FCT (1582 / 42000).
	for _, count := range []int{0, 1, 2} {
		args := make([]types.Type, count)
		for i := range args {
			args[i] = types.T_varchar.ToType()
		}
		_, err := GetFunctionByName(ctx, "json_search", args)
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr)
		require.Equal(t, uint16(1582), moErr.MySQLCode(), err)
		require.Equal(t, "42000", moErr.SqlState())
	}

	// Unsupported non-string/non-json document domains raise 3146 at bind time.
	for _, typ := range []types.Type{
		types.T_int64.ToType(),
		types.T_bool.ToType(),
		types.T_float64.ToType(),
		types.T_date.ToType(),
	} {
		_, err := GetFunctionByName(ctx, "json_search", []types.Type{
			typ,
			types.T_varchar.ToType(),
			types.T_varchar.ToType(),
		})
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr, typ)
		require.Equal(t, uint16(3146), moErr.MySQLCode(), typ)
		require.Equal(t, "22032", moErr.SqlState(), typ)
	}
}

func runJsonSearchEval(
	t *testing.T,
	proc *process.Process,
	op *opBuiltInJsonSearch,
	inputs []*vector.Vector,
	length int,
	selectList *FunctionSelectList,
) (string, bool, error) {
	t.Helper()
	res := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(length))
	err := op.jsonSearch(inputs, res, proc, length, selectList)
	if err != nil {
		return "", false, err
	}
	vec := res.GetResultVector()
	if vec.IsNull(0) {
		return "", true, nil
	}
	return types.DecodeJson(vec.GetBytesAt(0)).String(), false, nil
}

func TestJsonSearchExecutionMatrix(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)

	makeStrVec := func(val string, isNull, isConst bool) *vector.Vector {
		if isConst {
			if isNull {
				return vector.NewConstNull(types.T_varchar.ToType(), 1, proc.Mp())
			}
			v, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(val), 1, proc.Mp())
			require.NoError(t, err)
			return v
		}
		v := vector.NewVec(types.T_varchar.ToType())
		require.NoError(t, vector.AppendBytes(v, []byte(val), isNull, proc.Mp()))
		return v
	}

	op := newOpBuiltInJsonSearch()

	// Normal mode 3-arg omitted escape defaults to '\'.
	docV := makeStrVec(`["a%b", "a\\XYZb", "a_b", "中😀文", "a.b[0](x)^$+*?{|}\\"]`, false, true)
	defer docV.Free(proc.Mp())
	modeOne := makeStrVec("ONE", false, true)
	defer modeOne.Free(proc.Mp())
	modeAll := makeStrVec("aLl", false, true)
	defer modeAll.Free(proc.Mp())
	patEscPct := makeStrVec(`a\%b`, false, true)
	defer patEscPct.Free(proc.Mp())

	got, isNull, err := runJsonSearchEval(t, proc, op, []*vector.Vector{docV, modeOne, patEscPct}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[0]"`, got)

	// 3-arg omitted escape under NO_BACKSLASH_ESCAPES disables escaping.
	proc.Base.SessionInfo.SqlMode = "NO_BACKSLASH_ESCAPES"
	got, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docV, modeOne, patEscPct}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[1]"`, got)
	proc.Base.SessionInfo.SqlMode = ""

	// Explicit NULL 4th arg selects '\', empty "" disables escaping, multi-byte 1-rune 'é' works.
	escNull := makeStrVec("", true, true)
	defer escNull.Free(proc.Mp())
	got, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docV, modeOne, patEscPct, escNull}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[0]"`, got)

	escEmpty := makeStrVec("", false, true)
	defer escEmpty.Free(proc.Mp())
	got, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docV, modeOne, patEscPct, escEmpty}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[1]"`, got)

	escMultiByte := makeStrVec("é", false, true)
	defer escMultiByte.Free(proc.Mp())
	patMultiByte := makeStrVec("aé_b", false, true)
	defer patMultiByte.Free(proc.Mp())
	got, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docV, modeOne, patMultiByte, escMultiByte}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[2]"`, got)

	// Unicode '_' wildcard matches one full code point (emoji) and regex metacharacters match literally.
	patUnicode := makeStrVec("中_文", false, true)
	defer patUnicode.Free(proc.Mp())
	got, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docV, modeOne, patUnicode}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[3]"`, got)

	patMeta := makeStrVec(`a.b[0](x)^$+*?{|}\`, false, true)
	defer patMeta.Free(proc.Mp())
	got, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docV, modeOne, patMeta, escEmpty}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[4]"`, got)

	// Trailing-escape-enabled matches a literal trailing escape character.
	docTrail := makeStrVec(`["a", "a\\", "a\\\\"]`, false, true)
	defer docTrail.Free(proc.Mp())
	patTrail := makeStrVec(`a\`, false, true)
	defer patTrail.Free(proc.Mp())
	got, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docTrail, modeAll, patTrail}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[1]"`, got)

	// F2 + R2-F2: Codepoint-exact path validation, JSON unicode escape decoding
	// on unquoted members, and quoting for JSON_SEARCH paths.
	docUni := makeStrVec(`{"a": "hit", "a0": "hit", "×": "hit", "😀": "hit", "à": "hit", "Ⅰ": "hit", "a\"b": "hit"}`, false, true)
	defer docUni.Free(proc.Mp())
	patUniHit := makeStrVec("hit", false, true)
	defer patUniHit.Free(proc.Mp())
	escUniBS := makeStrVec(`\`, false, true)
	defer escUniBS.Free(proc.Mp())

	for _, tc := range []struct {
		path string
		want string
	}{
		{`$.a`, `"$.a"`},
		{`$.\u0061`, `"$.a"`},
		{`$.a\u0030`, `"$.a0"`},
		{` $.à `, `"$.à"`},
		{`$.\u00e0`, `"$.à"`},
		{`$.Ⅰ`, `"$.Ⅰ"`},
		{`$**.à`, `"$.à"`},
		{`$."×"`, `"$.\"×\""`},
		{`$."\u00d7"`, `"$.\"×\""`},
		{`$."😀"`, `"$.\"😀\""`},
		{`$."a\"b"`, `"$.\"a\\\"b\""`},
		{`$.*`, `["$.a", "$.\"a\\\"b\"", "$.a0", "$.\"×\"", "$.à", "$.Ⅰ", "$.\"😀\""]`},
	} {
		pVec := makeStrVec(tc.path, false, true)
		got, isNull, err = runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), []*vector.Vector{docUni, modeAll, patUniHit, escUniBS, pVec}, 1, nil)
		pVec.Free(proc.Mp())
		require.NoError(t, err, tc.path)
		require.False(t, isNull, tc.path)
		require.Equal(t, tc.want, got, tc.path)
	}

	for _, badPath := range []string{
		`$.×`,
		`$.\u00d7`,
		`$.😀`,
		`$.\uD83D\uDE00`,
		`$.\uD800`,
		`$.\u0030a`,
		`$.a\u0020b`,
		`$.a\"b`,
		`$.a\nb`,
		`$.a\`,
		`$.`,
		``,
		`no-dollar`,
		`$a`,
		`$**`,
		`$."unterminated`,
		`$."bad\`,
		`$."\uD800"`,
		string([]byte{'$', '.', 0xff}),
	} {
		pVec := makeStrVec(badPath, false, true)
		_, _, err = runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), []*vector.Vector{docUni, modeOne, patUniHit, escUniBS, pVec}, 1, nil)
		pVec.Free(proc.Mp())
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr, badPath)
		require.Equal(t, uint16(3143), moErr.MySQLCode(), badPath)
		require.Equal(t, "42000", moErr.SqlState(), badPath)
	}

	// Case sensitivity: "A%B" does not match "a%b".
	patUpper := makeStrVec(`A\%B`, false, true)
	defer patUpper.Free(proc.Mp())
	_, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docV, modeAll, patUpper}, 1, nil)
	require.NoError(t, err)
	require.True(t, isNull)

	// Typed JSON input + multi-row batch + selectList masking.
	jsonVec := vector.NewVec(types.T_json.ToType())
	defer jsonVec.Free(proc.Mp())
	bj1, err := types.ParseStringToByteJson(`{"a": "hit", "b": "hit"}`)
	require.NoError(t, err)
	bj2, err := types.ParseStringToByteJson(`{"c": "miss"}`)
	require.NoError(t, err)
	raw1, err := types.EncodeJson(bj1)
	require.NoError(t, err)
	raw2, err := types.EncodeJson(bj2)
	require.NoError(t, err)
	require.NoError(t, vector.AppendBytes(jsonVec, raw1, false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(jsonVec, raw2, false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(jsonVec, nil, true, proc.Mp()))

	patHit := makeStrVec("hit", false, true)
	defer patHit.Free(proc.Mp())
	res := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(3))
	require.NoError(t, op.jsonSearch([]*vector.Vector{jsonVec, modeAll, patHit}, res, proc, 3, &FunctionSelectList{
		AnyNull:    true,
		SelectList: []bool{true, true, false},
	}))
	outVec := res.GetResultVector()
	require.False(t, outVec.IsNull(0))
	require.Equal(t, `["$.a", "$.b"]`, types.DecodeJson(outVec.GetBytesAt(0)).String())
	require.True(t, outVec.IsNull(1))
	require.True(t, outVec.IsNull(2))

	// IgnoreAllRow short-circuit.
	resIgnore := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
	defer resIgnore.Free()
	require.NoError(t, resIgnore.PreExtendAndReset(2))
	require.NoError(t, op.jsonSearch([]*vector.Vector{jsonVec, modeAll, patHit}, resIgnore, proc, 2, &FunctionSelectList{AllNull: true}))
	require.True(t, resIgnore.GetResultVector().IsNull(0))
	require.True(t, resIgnore.GetResultVector().IsNull(1))

	// RunFunctionDirectly exercises the registered overload's newOp and const caching across multiple rows.
	resolved, err := GetFunctionByName(proc.Ctx, "json_search", []types.Type{
		types.T_json.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	})
	require.NoError(t, err)
	pathRoot := makeStrVec("$", false, true)
	defer pathRoot.Free(proc.Mp())
	escBS := makeStrVec(`\`, false, true)
	defer escBS.Free(proc.Mp())
	directVec, err := RunFunctionDirectly(proc, resolved.GetEncodedOverloadID(), []*vector.Vector{jsonVec, modeAll, patHit, escBS, pathRoot}, 3)
	require.NoError(t, err)
	defer directVec.Free(proc.Mp())
	require.False(t, directVec.IsNull(0))
	require.Equal(t, `["$.a", "$.b"]`, types.DecodeJson(directVec.GetBytesAt(0)).String())
	require.True(t, directVec.IsNull(1))
	require.True(t, directVec.IsNull(2))

	// Const cache hits for NULL mode and NULL path across a 2-row batch.
	modeNullConst := makeStrVec("", true, true)
	defer modeNullConst.Free(proc.Mp())
	pathNullConst := makeStrVec("", true, true)
	defer pathNullConst.Free(proc.Mp())
	resNullCache := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
	defer resNullCache.Free()
	require.NoError(t, resNullCache.PreExtendAndReset(2))
	require.NoError(t, newOpBuiltInJsonSearch().jsonSearch([]*vector.Vector{jsonVec, modeNullConst, patHit}, resNullCache, proc, 2, nil))
	require.True(t, resNullCache.GetResultVector().IsNull(0))
	require.True(t, resNullCache.GetResultVector().IsNull(1))

	resNullPath := vector.NewFunctionResultWrapper(types.T_json.ToType(), proc.Mp())
	defer resNullPath.Free()
	require.NoError(t, resNullPath.PreExtendAndReset(2))
	require.NoError(t, newOpBuiltInJsonSearch().jsonSearch([]*vector.Vector{jsonVec, modeAll, patHit, escBS, pathNullConst}, resNullPath, proc, 2, nil))
	require.True(t, resNullPath.GetResultVector().IsNull(0))
	require.True(t, resNullPath.GetResultVector().IsNull(1))
}

func TestJsonSearchRuntimeDiagnosticsAndPrecedence(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)

	makeConst := func(val string, isNull bool) *vector.Vector {
		if isNull {
			return vector.NewConstNull(types.T_varchar.ToType(), 1, proc.Mp())
		}
		v, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(val), 1, proc.Mp())
		require.NoError(t, err)
		return v
	}

	docValid := makeConst(`{"a": "hit"}`, false)
	defer docValid.Free(proc.Mp())
	docBad := makeConst(`{bad}`, false)
	defer docBad.Free(proc.Mp())
	docNull := makeConst("", true)
	defer docNull.Free(proc.Mp())
	modeOne := makeConst("one", false)
	defer modeOne.Free(proc.Mp())
	modeBad := makeConst("two", false)
	defer modeBad.Free(proc.Mp())
	modeNull := makeConst("", true)
	defer modeNull.Free(proc.Mp())
	patHit := makeConst("hit", false)
	defer patHit.Free(proc.Mp())
	patNull := makeConst("", true)
	defer patNull.Free(proc.Mp())
	escBackslash := makeConst(`\`, false)
	defer escBackslash.Free(proc.Mp())
	escMulti := makeConst("ab", false)
	defer escMulti.Free(proc.Mp())
	pathGood := makeConst("$.a", false)
	defer pathGood.Free(proc.Mp())
	pathBad := makeConst("$[", false)
	defer pathBad.Free(proc.Mp())
	pathNull := makeConst("", true)
	defer pathNull.Free(proc.Mp())

	op := newOpBuiltInJsonSearch()

	// NULL doc/mode/search_str/path produce SQL NULL in exact MySQL 8.0 order.
	pathDollar := makeConst("$", false)
	defer pathDollar.Free(proc.Mp())

	for _, tc := range []struct {
		name string
		args []*vector.Vector
	}{
		{"null-doc-before-bad-mode-and-path", []*vector.Vector{docNull, modeBad, patNull, escBackslash, pathBad}},
		{"null-mode-before-bad-path", []*vector.Vector{docValid, modeNull, patHit, escBackslash, pathBad}},
		{"null-search-with-valid-path", []*vector.Vector{docValid, modeOne, patNull, escBackslash, pathDollar}},
		{"null-search-with-null-path-before-bad-path", []*vector.Vector{docValid, modeOne, patNull, escBackslash, pathNull, pathBad}},
		{"null-path-after-matching-path-in-one", []*vector.Vector{docValid, modeOne, patHit, escBackslash, pathGood, pathNull}},
		{"null-path-before-bad-path", []*vector.Vector{docValid, modeOne, patHit, escBackslash, pathNull, pathBad}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, isNull, err := runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), tc.args, 1, nil)
			require.NoError(t, err)
			require.True(t, isNull)
		})
	}

	// Non-constant escape vector rejected with 1210.
	nonConstEsc := vector.NewVec(types.T_varchar.ToType())
	defer nonConstEsc.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(nonConstEsc, []byte("!"), false, proc.Mp()))

	// Prepared param integer and binary document errors.
	prepInt := makeConst("42", false)
	defer prepInt.Free(proc.Mp())
	prepInt.SetPrepareParamKind(vector.PrepareParamInteger)

	prepBin := makeConst(`["a"]`, false)
	defer prepBin.Free(proc.Mp())
	prepBin.SetPrepareParamKind(vector.PrepareParamBinaryString)

	// Binary typed vectors: NULL returns SQL NULL, non-NULL returns 3144/22032.
	for _, binType := range []types.Type{
		types.T_binary.ToType(),
		types.T_varbinary.ToType(),
		types.T_blob.ToType(),
		{Oid: types.T_varchar, Size: 24, Width: 16, Charset: types.CharsetBinary},
	} {
		nullBin := vector.NewConstNull(binType, 1, proc.Mp())
		_, isNull, err := runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), []*vector.Vector{nullBin, modeOne, patHit}, 1, nil)
		nullBin.Free(proc.Mp())
		require.NoError(t, err, binType)
		require.True(t, isNull, binType)

		nonNullBin, err := vector.NewConstBytes(binType, []byte(`["hit"]`), 1, proc.Mp())
		require.NoError(t, err)
		_, _, err = runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), []*vector.Vector{nonNullBin, modeOne, patHit}, 1, nil)
		nonNullBin.Free(proc.Mp())
		var moErr *moerr.Error
		require.ErrorAs(t, err, &moErr, binType)
		require.Equal(t, uint16(3144), moErr.MySQLCode(), binType)
		require.Equal(t, "22032", moErr.SqlState(), binType)
	}

	// CR 6508482395: Reversed numeric and last-relative ranges raise 3143/42000
	// even after an earlier matching path or when search_str is NULL; equal and
	// mixed-origin ranges remain valid.
	docArr := makeConst(`["hit","other"]`, false)
	defer docArr.Free(proc.Mp())
	pathIdx0 := makeConst("$[0]", false)
	defer pathIdx0.Free(proc.Mp())
	pathRev21 := makeConst("$[2 to 1]", false)
	defer pathRev21.Free(proc.Mp())
	pathRev10 := makeConst("$[1 to 0]", false)
	defer pathRev10.Free(proc.Mp())
	pathRevLast := makeConst("$[last to last-1]", false)
	defer pathRevLast.Free(proc.Mp())
	pathRevLast12 := makeConst("$[last-1 to last-2]", false)
	defer pathRevLast12.Free(proc.Mp())
	pathNoSpaceBeforeTo := makeConst("$[0to 1]", false)
	defer pathNoSpaceBeforeTo.Free(proc.Mp())
	pathNoSpaceAfterTo := makeConst("$[0 to1]", false)
	defer pathNoSpaceAfterTo.Free(proc.Mp())
	pathUpperTo := makeConst("$[0 TO 1]", false)
	defer pathUpperTo.Free(proc.Mp())
	pathRevTab21 := makeConst("$[2\tto\n1]", false)
	defer pathRevTab21.Free(proc.Mp())
	pathRevTabLast := makeConst("$[last\tto\nlast-1]", false)
	defer pathRevTabLast.Free(proc.Mp())
	pathCtrlBackspace := makeConst("$[0\x08to 1]", false)
	defer pathCtrlBackspace.Free(proc.Mp())

	for _, tc := range []struct {
		name  string
		args  []*vector.Vector
		code  uint16
		state string
	}{
		{"invalid-json-text-before-null-mode", []*vector.Vector{docBad, modeNull, patHit}, 3141, "22032"},
		{"bad-one-or-all-before-null-search", []*vector.Vector{docValid, modeBad, patNull}, 3154, "42000"},
		{"invalid-path-before-null-search", []*vector.Vector{docValid, modeOne, patNull, escBackslash, pathBad}, 3143, "42000"},
		{"valid-then-invalid-path-before-null-search", []*vector.Vector{docValid, modeOne, patNull, escBackslash, pathDollar, pathBad}, 3143, "42000"},
		{"invalid-path-after-match-in-one", []*vector.Vector{docValid, modeOne, patHit, escBackslash, pathGood, pathBad}, 3143, "42000"},
		{"invalid-path-before-null-path", []*vector.Vector{docValid, modeOne, patHit, escBackslash, pathBad, pathNull}, 3143, "42000"},
		{"reversed-numeric-range-after-match-in-one", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathIdx0, pathRev21}, 3143, "42000"},
		{"reversed-numeric-range-single", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathRev21}, 3143, "42000"},
		{"reversed-numeric-range-null-search", []*vector.Vector{docArr, modeOne, patNull, escBackslash, pathRev21}, 3143, "42000"},
		{"reversed-numeric-range-1-to-0", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathRev10}, 3143, "42000"},
		{"reversed-last-range-last-to-last-1", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathRevLast}, 3143, "42000"},
		{"reversed-last-range-last-1-to-last-2", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathRevLast12}, 3143, "42000"},
		{"range-missing-ws-before-to", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathNoSpaceBeforeTo}, 3143, "42000"},
		{"range-missing-ws-after-to", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathNoSpaceAfterTo}, 3143, "42000"},
		{"range-uppercase-TO", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathUpperTo}, 3143, "42000"},
		{"reversed-numeric-range-with-tab-newline", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathRevTab21}, 3143, "42000"},
		{"reversed-last-range-with-tab-newline", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathRevTabLast}, 3143, "42000"},
		{"range-control-char-backspace-before-to", []*vector.Vector{docArr, modeOne, patHit, escBackslash, pathCtrlBackspace}, 3143, "42000"},
		{"multi-rune-escape", []*vector.Vector{docValid, modeOne, patHit, escMulti}, 1210, "HY000"},
		{"non-const-escape", []*vector.Vector{docValid, modeOne, patHit, nonConstEsc}, 1210, "HY000"},
		{"prepared-int-doc", []*vector.Vector{prepInt, modeOne, patHit}, 3146, "22032"},
		{"prepared-binary-doc", []*vector.Vector{prepBin, modeOne, patHit}, 3144, "22032"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), tc.args, 1, nil)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, tc.code, moErr.MySQLCode(), err)
			require.Equal(t, tc.state, moErr.SqlState(), err)
		})
	}

	// Valid equal-endpoint, mixed-origin, and ASCII-whitespace range controls.
	for _, tc := range []struct {
		path string
		pat  string
		want string
		null bool
	}{
		{"$[0 to 0]", "hit", `"$[0]"`, false},
		{"$[1 to 1]", "other", `"$[1]"`, false},
		{"$[last to last]", "other", `"$[1]"`, false},
		{"$[last-1 to last-1]", "hit", `"$[0]"`, false},
		{"$[0 to last]", "hit", `"$[0]"`, false},
		{"$[1 to last-1]", "other", "", true},
		{"$[last-1 to 1]", "hit", `"$[0]"`, false},
		{"$[0\tto 1]", "hit", `"$[0]"`, false},
		{"$[0\nto\r1]", "other", `"$[1]"`, false},
		{"$[0\vto\f1]", "hit", `"$[0]"`, false},
		{" \t\n$[\tlast\r-\v1\fto\nlast\t]\r\n ", "hit", `"$[0]"`, false},
	} {
		pVec := makeConst(tc.path, false)
		patVec := makeConst(tc.pat, false)
		got, isNull, err := runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), []*vector.Vector{docArr, modeOne, patVec, escBackslash, pVec}, 1, nil)
		pVec.Free(proc.Mp())
		patVec.Free(proc.Mp())
		require.NoError(t, err, tc.path)
		require.Equal(t, tc.null, isNull, tc.path)
		if !tc.null {
			require.Equal(t, tc.want, got, tc.path)
		}
	}

	// Nesting depth limit enforced on text JSON AND incrementally on typed T_json.
	tooDeepText := strings.Repeat(`{"a":`, bytejson.JSONDocumentMaxNestingDepth+1) + `"x"` +
		strings.Repeat(`}`, bytejson.JSONDocumentMaxNestingDepth+1)
	tooDeep := makeConst(tooDeepText, false)
	defer tooDeep.Free(proc.Mp())
	_, _, err := runJsonSearchEval(t, proc, op, []*vector.Vector{tooDeep, modeOne, patHit}, 1, nil)
	require.Error(t, err)
	require.True(t, bytejson.IsJSONDocumentDepthError(err), err)

	// F5(b): Typed T_json enforces depth incrementally during Search so 'one'
	// short-circuits on $[0] without traversing an over-limit sibling, while
	// searching into the over-limit sibling still raises the exact depth error.
	deepSiblingBJ, err := bytejson.ParseFromString(
		`["hit",` + strings.Repeat("[", bytejson.JSONDocumentMaxNestingDepth+2) + `"late"` + strings.Repeat("]", bytejson.JSONDocumentMaxNestingDepth+2) + `]`,
	)
	require.NoError(t, err)
	deepSiblingRaw, err := types.EncodeJson(deepSiblingBJ)
	require.NoError(t, err)
	deepSiblingVec, err := vector.NewConstBytes(types.T_json.ToType(), deepSiblingRaw, 1, proc.Mp())
	require.NoError(t, err)
	defer deepSiblingVec.Free(proc.Mp())

	got, isNull, err := runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), []*vector.Vector{deepSiblingVec, modeOne, patHit}, 1, nil)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, `"$[0]"`, got)

	patLate := makeConst("late", false)
	defer patLate.Free(proc.Mp())
	_, _, err = runJsonSearchEval(t, proc, newOpBuiltInJsonSearch(), []*vector.Vector{deepSiblingVec, modeOne, patLate}, 1, nil)
	require.Error(t, err)
	require.True(t, bytejson.IsJSONDocumentDepthError(err), err)

	// Empty T_json payload returns invalid argument error.
	emptyJSON, err := vector.NewConstBytes(types.T_json.ToType(), nil, 1, proc.Mp())
	require.NoError(t, err)
	defer emptyJSON.Free(proc.Mp())
	_, _, err = runJsonSearchEval(t, proc, op, []*vector.Vector{emptyJSON, modeOne, patHit}, 1, nil)
	require.Error(t, err)

	// Prepared integer NULL row produces SQL NULL rather than type error.
	prepIntNull := vector.NewConstNull(types.T_varchar.ToType(), 1, proc.Mp())
	defer prepIntNull.Free(proc.Mp())
	prepIntNull.SetPrepareParamKind(vector.PrepareParamInteger)
	_, isNull, err = runJsonSearchEval(t, proc, op, []*vector.Vector{prepIntNull, modeOne, patHit}, 1, nil)
	require.NoError(t, err)
	require.True(t, isNull)

	// Cancelled process context stops evaluation immediately.
	cancelCtx, cancel := context.WithCancel(proc.Ctx)
	cancel()
	origCtx := proc.Ctx
	proc.Ctx = cancelCtx
	_, _, err = runJsonSearchEval(t, proc, op, []*vector.Vector{docValid, modeOne, patHit}, 1, nil)
	proc.Ctx = origCtx
	require.ErrorIs(t, err, context.Canceled)

	// Nil proc falls back cleanly to context.Background().
	require.NotNil(t, jsonSearchProcCtx(nil))
	require.NoError(t, jsonSearchCheckPreparedDocRow(nil, context.Background(), 0))
}
