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
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
	"vitess.io/vitess/go/mysql/collations/colldata"
)

func lookupExecOverload(t *testing.T, name string, argTypes []types.Type) (executeLogicOfOverload, types.Type) {
	t.Helper()
	fr, err := GetFunctionByName(t.Context(), name, argTypes)
	require.NoError(t, err, name)
	ov, err := GetFunctionById(t.Context(), fr.GetEncodedOverloadID())
	require.NoError(t, err, name)
	fn, _, _, _ := ov.GetExecuteMethod()
	return fn, fr.GetReturnType()
}

func runBytesUnary(t *testing.T, name string, inputs []string, nulls []bool, selected *FunctionSelectList) ([][]byte, []bool) {
	t.Helper()
	proc := testutil.NewProcess(t)
	fn, retType := lookupExecOverload(t, name, []types.Type{types.T_varchar.ToType()})
	vec := vector.NewVec(types.T_varchar.ToType())
	defer vec.Free(proc.Mp())
	for i, s := range inputs {
		isNull := len(nulls) > i && nulls[i]
		require.NoError(t, vector.AppendBytes(vec, []byte(s), isNull, proc.Mp()))
	}
	res := vector.NewFunctionResultWrapper(retType, proc.Mp())
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(len(inputs)))
	require.NoError(t, fn([]*vector.Vector{vec}, res, proc, len(inputs), selected))
	outVec := res.GetResultVector()
	got := make([][]byte, len(inputs))
	gotNulls := make([]bool, len(inputs))
	for i := range inputs {
		if outVec.GetNulls().Contains(uint64(i)) {
			gotNulls[i] = true
			continue
		}
		got[i] = append([]byte(nil), outVec.GetBytesAt(i)...)
	}
	return got, gotNulls
}

func runInt64Binary(t *testing.T, name string, lefts, rights []string, leftNulls, rightNulls []bool, selected *FunctionSelectList) ([]int64, []bool) {
	t.Helper()
	proc := testutil.NewProcess(t)
	fn, retType := lookupExecOverload(t, name, []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()})
	lvec := vector.NewVec(types.T_varchar.ToType())
	rvec := vector.NewVec(types.T_varchar.ToType())
	defer lvec.Free(proc.Mp())
	defer rvec.Free(proc.Mp())
	for i := range lefts {
		ln := len(leftNulls) > i && leftNulls[i]
		rn := len(rightNulls) > i && rightNulls[i]
		require.NoError(t, vector.AppendBytes(lvec, []byte(lefts[i]), ln, proc.Mp()))
		require.NoError(t, vector.AppendBytes(rvec, []byte(rights[i]), rn, proc.Mp()))
	}
	res := vector.NewFunctionResultWrapper(retType, proc.Mp())
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(len(lefts)))
	require.NoError(t, fn([]*vector.Vector{lvec, rvec}, res, proc, len(lefts), selected))
	outVec := res.GetResultVector()
	vals := vector.MustFixedColWithTypeCheck[int64](outVec)
	got := make([]int64, len(lefts))
	gotNulls := make([]bool, len(lefts))
	for i := range lefts {
		if outVec.GetNulls().Contains(uint64(i)) {
			gotNulls[i] = true
			continue
		}
		got[i] = vals[i]
	}
	return got, gotNulls
}

func runBoolTernary(t *testing.T, name string, a, b, c []string, an, bn, cn []bool, selected *FunctionSelectList) ([]bool, []bool) {
	t.Helper()
	proc := testutil.NewProcess(t)
	fn, retType := lookupExecOverload(t, name, []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()})
	vecs := make([]*vector.Vector, 3)
	cols := [][]string{a, b, c}
	nullCols := [][]bool{an, bn, cn}
	for k := range 3 {
		vecs[k] = vector.NewVec(types.T_varchar.ToType())
		defer vecs[k].Free(proc.Mp())
		for i := range cols[k] {
			isNull := len(nullCols[k]) > i && nullCols[k][i]
			require.NoError(t, vector.AppendBytes(vecs[k], []byte(cols[k][i]), isNull, proc.Mp()))
		}
	}
	res := vector.NewFunctionResultWrapper(retType, proc.Mp())
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(len(a)))
	require.NoError(t, fn(vecs, res, proc, len(a), selected))
	outVec := res.GetResultVector()
	vals := vector.MustFixedColWithTypeCheck[bool](outVec)
	got := make([]bool, len(a))
	gotNulls := make([]bool, len(a))
	for i := range a {
		if outVec.GetNulls().Contains(uint64(i)) {
			gotNulls[i] = true
			continue
		}
		got[i] = vals[i]
	}
	return got, gotNulls
}

func cmpSign(v int) int {
	switch {
	case v < 0:
		return -1
	case v > 0:
		return 1
	default:
		return 0
	}
}

func TestCollationU0000Controls(t *testing.T) {
	// Verify Vitess colldata U+0000 weight semantics directly.
	c0900 := colldata.Lookup(255)
	cUni := colldata.Lookup(224)
	require.NotNil(t, c0900)
	require.NotNil(t, cUni)

	// UCA 9.0.0 NO PAD: U+0000 is ignorable, trailing spaces are NOT ignored.
	require.Equal(t, 0, c0900.Collate([]byte{0x00}, []byte(""), false))
	require.Equal(t, 0, c0900.Collate([]byte("a\x00b"), []byte("ab"), false))
	require.Less(t, c0900.Collate([]byte{0x00}, []byte(" "), false), 0)
	require.Less(t, c0900.Collate([]byte("a"), []byte("a "), false), 0)
	require.Empty(t, c0900.WeightString(nil, []byte{0x00}, 0))
	require.NotEmpty(t, c0900.WeightString(nil, []byte(" "), 0))

	// UCA 4.0.0 PAD SPACE: U+0000 is ignorable, trailing spaces ARE ignored.
	require.Empty(t, cUni.WeightString(nil, []byte{0x00}, 0))
	require.Equal(t, cUni.WeightString(nil, []byte("a\x00b"), 0), cUni.WeightString(nil, []byte("ab"), 0))

	// Existing general_ci and utf8mb4_bin controls: U+0000 is NOT equal to '' and sorts before ''.
	require.Less(t, collation.CompareGeneralCI("\x00", ""), 0)
	require.Equal(t, 0, collation.CompareGeneralCI("a", "a "))
	require.Less(t, collation.CompareUTF8Bin("\x00", ""), 0)
	require.Equal(t, 0, collation.CompareUTF8Bin("a", "a "))

	genKeys, _ := runBytesUnary(t, "_enum_general_ci_key", []string{"\x00", ""}, nil, nil)
	require.NotEqual(t, genKeys[0], genKeys[1])
	binKeys, _ := runBytesUnary(t, "_collation_utf8_bin_key", []string{"\x00", ""}, nil, nil)
	require.NotEqual(t, binKeys[0], binKeys[1])
	uniKeys, _ := runBytesUnary(t, "_unicode_ci_key", []string{"\x00", "", " ", "a\x00b", "ab"}, nil, nil)
	require.Equal(t, uniKeys[0], uniKeys[1])
	require.Equal(t, uniKeys[0], uniKeys[2])
	require.Equal(t, uniKeys[3], uniKeys[4])
}

func TestUCA0900AICIFunctions(t *testing.T) {
	samples := []string{
		"", "\x00", "\x00\x00", " ", "  ", "\t", "!",
		"a", "A", "a ", "a\x00", "a\x00b", "ab", "a\t", "a!",
		"B", "café", "CAFE", "Cafe\u0301", "straße", "STRASSE", "😀",
	}

	keys, keyNulls := runBytesUnary(t, "_uca0900_ai_ci_key", samples, nil, nil)
	for i := range samples {
		require.False(t, keyNulls[i])
	}
	// Specific #34980 NO PAD + U+0000 assertions.
	require.Equal(t, keys[0], keys[1], "'' == '\\0'")
	require.Equal(t, keys[0], keys[2], "'' == '\\0\\0'")
	require.NotEqual(t, keys[1], keys[3], "'\\0' != ' ' under NO PAD")
	require.Less(t, bytes.Compare(keys[1], keys[3]), 0, "'\\0' < ' '")
	require.NotEqual(t, keys[7], keys[9], "'a' != 'a ' under NO PAD")
	require.Equal(t, keys[7], keys[10], "'a' == 'a\\0'")
	require.Equal(t, keys[11], keys[12], "'a\\0b' == 'ab'")
	require.Equal(t, keys[16], keys[17], "'café' == 'CAFE'")
	require.Equal(t, keys[19], keys[20], "'straße' == 'STRASSE'")

	// Pairwise compare overload matches key bytewise order.
	var lefts, rights []string
	var wantSigns []int
	for i := range samples {
		for j := range samples {
			lefts = append(lefts, samples[i])
			rights = append(rights, samples[j])
			wantSigns = append(wantSigns, bytes.Compare(keys[i], keys[j]))
		}
	}
	cmps, cmpNulls := runInt64Binary(t, "_uca0900_ai_ci_key", lefts, rights, nil, nil, nil)
	for i := range wantSigns {
		require.False(t, cmpNulls[i])
		require.Equal(t, wantSigns[i], cmpSign(int(cmps[i])), "%q vs %q", lefts[i], rights[i])
	}

	// NULL and FunctionSelectList handling for key & compare (SelectList[i]==false skips row i).
	sel := &FunctionSelectList{SelectList: []bool{true, false, true}}
	_, kn := runBytesUnary(t, "_uca0900_ai_ci_key", []string{"a", "b", ""}, []bool{false, false, true}, sel)
	require.Equal(t, []bool{false, true, true}, kn)
	_, cn := runInt64Binary(t, "_uca0900_ai_ci_key", []string{"a", "b", "c"}, []string{"A", "b", ""}, []bool{false, false, false}, []bool{false, false, true}, sel)
	require.Equal(t, []bool{false, true, true}, cn)

	// 3-arg BETWEEN overload.
	vals, bn := runBoolTernary(t, "_uca0900_ai_ci_key",
		[]string{"\x00", "", " ", "a ", "a\x00b", "\x00", "\x00"},
		[]string{"", "\x00", "\x00", "a", "ab", "", ""},
		[]string{"", "\x00", "", "a", "ab", "", "a"},
		[]bool{false, false, false, false, false, true, false},
		[]bool{false, false, false, false, false, false, true},
		[]bool{false, false, false, false, false, false, false},
		nil,
	)
	require.Equal(t, []bool{false, false, false, false, false, true, true}, bn)
	require.Equal(t, []bool{true, true, false, false, true}, vals[:5])
}

func TestUnicodeCIOrderKey(t *testing.T) {
	samples := []string{
		"\t", "\x00", "", " ", "  ", "!",
		"a", "A", "a ", "a  ", "a\x00", "a\x00b", "ab",
		"a\t", "a \t", "a  \t", "a!", "a !", "a  !",
		"B", "café", "CAFE", "straße", "STRASSE",
	}

	orderKeys, orderNulls := runBytesUnary(t, "_unicode_ci_order_key", samples, nil, nil)
	for i := range samples {
		require.False(t, orderNulls[i])
	}
	// Verify pairwise bytewise order of _unicode_ci_order_key matches 2-arg _unicode_ci_key comparator.
	var lefts, rights []string
	var keySigns []int
	for i := range samples {
		for j := range samples {
			lefts = append(lefts, samples[i])
			rights = append(rights, samples[j])
			keySigns = append(keySigns, bytes.Compare(orderKeys[i], orderKeys[j]))
		}
	}
	cmps, cmpNulls := runInt64Binary(t, "_unicode_ci_key", lefts, rights, nil, nil, nil)
	for i := range keySigns {
		require.False(t, cmpNulls[i])
		require.Equal(t, cmpSign(int(cmps[i])), keySigns[i], "%q vs %q", lefts[i], rights[i])
	}

	// Specific PAD SPACE + U+0000 ordering checks.
	require.Less(t, bytes.Compare(orderKeys[0], orderKeys[1]), 0, "'\\t' < '\\0'")
	require.Equal(t, orderKeys[1], orderKeys[2], "'\\0' == ''")
	require.Equal(t, orderKeys[1], orderKeys[3], "'\\0' == ' '")
	require.Equal(t, orderKeys[6], orderKeys[8], "'a' == 'a '")
	require.Less(t, bytes.Compare(orderKeys[13], orderKeys[6]), 0, "'a\\t' < 'a'")
	require.Less(t, bytes.Compare(orderKeys[6], orderKeys[16]), 0, "'a' < 'a!'")

	sel := &FunctionSelectList{SelectList: []bool{true, false, true}}
	_, kn := runBytesUnary(t, "_unicode_ci_order_key", []string{"a", "b", ""}, []bool{false, false, true}, sel)
	require.Equal(t, []bool{false, true, true}, kn)
}

func TestUCA0900AICILike(t *testing.T) {
	proc := testutil.NewProcess(t)
	fn, retType := lookupExecOverload(t, "_uca0900_ai_ci_like", []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()})
	inputs := []string{
		"\x00", "café", "a ", "a\x00b", "É_", "ß", "S",
		"\x00", "\x00", "a\x00b", "ab", "a\x00b", "",
	}
	patterns := []string{
		"", "CAFE", "a", "ab", "e!_", "_", "s%",
		"\x00", "!\x00", "a\x00b", "a\x00b", "a_b", "%%",
	}
	inNulls := []bool{
		false, false, false, false, false, false, false,
		false, false, false, false, false, true,
	}
	want := []bool{
		false, true, false, false, true, true, true,
		true, true, true, false, true,
	}
	v0 := vector.NewVec(types.T_varchar.ToType())
	v1 := vector.NewVec(types.T_varchar.ToType())
	v2, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("!"), len(inputs), proc.Mp())
	require.NoError(t, err)
	defer v0.Free(proc.Mp())
	defer v1.Free(proc.Mp())
	defer v2.Free(proc.Mp())
	for i := range inputs {
		require.NoError(t, vector.AppendBytes(v0, []byte(inputs[i]), inNulls[i], proc.Mp()))
		require.NoError(t, vector.AppendBytes(v1, []byte(patterns[i]), false, proc.Mp()))
	}
	res := vector.NewFunctionResultWrapper(retType, proc.Mp())
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(len(inputs)))
	require.NoError(t, fn([]*vector.Vector{v0, v1, v2}, res, proc, len(inputs), nil))
	outVec := res.GetResultVector()
	vals := vector.MustFixedColWithTypeCheck[bool](outVec)
	nulls := make([]bool, len(inputs))
	for i := range inputs {
		nulls[i] = outVec.GetNulls().Contains(uint64(i))
	}
	require.Equal(t, inNulls, nulls)
	require.Equal(t, want, vals[:len(want)])

	// Exercise context cancellation path on _uca0900_ai_ci_like.
	cancelProc := testutil.NewProcess(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cancelProc.Ctx = ctx
	cv0 := vector.NewVec(types.T_varchar.ToType())
	cv1 := vector.NewVec(types.T_varchar.ToType())
	cv2, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("!"), 1, cancelProc.Mp())
	require.NoError(t, err)
	defer cv0.Free(cancelProc.Mp())
	defer cv1.Free(cancelProc.Mp())
	defer cv2.Free(cancelProc.Mp())
	require.NoError(t, vector.AppendBytes(cv0, []byte("a"), false, cancelProc.Mp()))
	require.NoError(t, vector.AppendBytes(cv1, []byte("%"), false, cancelProc.Mp()))
	cres := vector.NewFunctionResultWrapper(retType, cancelProc.Mp())
	defer cres.Free()
	require.NoError(t, cres.PreExtendAndReset(1))
	require.ErrorIs(t, fn([]*vector.Vector{cv0, cv1, cv2}, cres, cancelProc, 1, nil), context.Canceled)
}

func TestUCA0900ASCSKeyCompareBetween(t *testing.T) {
	proc := testutil.NewProcess(t)
	keyFn, keyRet := lookupExecOverload(t, "_uca0900_ai_ci_key", []types.Type{types.T_varchar.ToType(), types.T_bool.ToType()})
	cmpFn, cmpRet := lookupExecOverload(t, "_uca0900_ai_ci_key", []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_bool.ToType()})
	btwFn, btwRet := lookupExecOverload(t, "_uca0900_ai_ci_key", []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_bool.ToType()})

	inputs := []string{"", "\x00", " ", "a", "a\x00", "A", "á", "a ", "a\x00b", "ab"}
	vIn := vector.NewVec(types.T_varchar.ToType())
	vTrue, err := vector.NewConstFixed(types.T_bool.ToType(), true, len(inputs), proc.Mp())
	require.NoError(t, err)
	defer vIn.Free(proc.Mp())
	defer vTrue.Free(proc.Mp())
	for _, s := range inputs {
		require.NoError(t, vector.AppendBytes(vIn, []byte(s), false, proc.Mp()))
	}
	res := vector.NewFunctionResultWrapper(keyRet, proc.Mp())
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(len(inputs)))
	require.NoError(t, keyFn([]*vector.Vector{vIn, vTrue}, res, proc, len(inputs), nil))
	outVec := res.GetResultVector()
	keys := make([][]byte, len(inputs))
	for i := range inputs {
		keys[i] = append([]byte(nil), outVec.GetBytesAt(i)...)
	}

	// U+0000 is ignorable at all 3 UCA 9.0.0 levels; case, accent, and trailing space stay distinct.
	require.Equal(t, keys[0], keys[1], "'' == '\\0'")
	require.Equal(t, keys[3], keys[4], "'a' == 'a\\0'")
	require.Equal(t, keys[8], keys[9], "'a\\0b' == 'ab'")
	require.NotEqual(t, keys[3], keys[5], "'a' != 'A'")
	require.Less(t, bytes.Compare(keys[3], keys[5]), 0, "'a' < 'A' under utf8mb4_0900_as_cs")
	require.NotEqual(t, keys[3], keys[6], "'a' != 'á'")
	require.NotEqual(t, keys[3], keys[7], "'a' != 'a ' (NO PAD)")
	require.Less(t, bytes.Compare(keys[1], keys[2]), 0, "'\\0' < ' '")

	// Verify 3-arg compare agrees with key byte order across all pairs.
	lefts := []string{"\x00", "a", "A", "a", "a", "a\x00b"}
	rights := []string{"", "A", "a", "á", "a ", "ab"}
	wantSigns := []int{0, -1, 1, -1, -1, 0}
	vL := vector.NewVec(types.T_varchar.ToType())
	vR := vector.NewVec(types.T_varchar.ToType())
	vFlag, err := vector.NewConstFixed(types.T_bool.ToType(), true, len(lefts), proc.Mp())
	require.NoError(t, err)
	defer vL.Free(proc.Mp())
	defer vR.Free(proc.Mp())
	defer vFlag.Free(proc.Mp())
	for i := range lefts {
		require.NoError(t, vector.AppendBytes(vL, []byte(lefts[i]), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(vR, []byte(rights[i]), false, proc.Mp()))
	}
	cmpRes := vector.NewFunctionResultWrapper(cmpRet, proc.Mp())
	defer cmpRes.Free()
	require.NoError(t, cmpRes.PreExtendAndReset(len(lefts)))
	require.NoError(t, cmpFn([]*vector.Vector{vL, vR, vFlag}, cmpRes, proc, len(lefts), nil))
	cmps := vector.MustFixedColWithTypeCheck[int64](cmpRes.GetResultVector())
	for i, want := range wantSigns {
		require.Equal(t, want, cmpSign(int(cmps[i])), "%q vs %q", lefts[i], rights[i])
	}

	// Verify 4-arg BETWEEN under utf8mb4_0900_as_cs ('a' < 'A' < 'b').
	bVals := []string{"a", "A", "a\x00", "B", "a "}
	bLo := []string{"a", "a", "a", "a", "a"}
	bHi := []string{"A", "A", "a", "A", "a"}
	wantBtw := []bool{true, true, true, false, false}
	v0 := vector.NewVec(types.T_varchar.ToType())
	v1 := vector.NewVec(types.T_varchar.ToType())
	v2 := vector.NewVec(types.T_varchar.ToType())
	v3, err := vector.NewConstFixed(types.T_bool.ToType(), true, len(bVals), proc.Mp())
	require.NoError(t, err)
	defer v0.Free(proc.Mp())
	defer v1.Free(proc.Mp())
	defer v2.Free(proc.Mp())
	defer v3.Free(proc.Mp())
	for i := range bVals {
		require.NoError(t, vector.AppendBytes(v0, []byte(bVals[i]), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(v1, []byte(bLo[i]), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(v2, []byte(bHi[i]), false, proc.Mp()))
	}
	btwRes := vector.NewFunctionResultWrapper(btwRet, proc.Mp())
	defer btwRes.Free()
	require.NoError(t, btwRes.PreExtendAndReset(len(bVals)))
	require.NoError(t, btwFn([]*vector.Vector{v0, v1, v2, v3}, btwRes, proc, len(bVals), nil))
	gotBtw := vector.MustFixedColWithTypeCheck[bool](btwRes.GetResultVector())
	require.Equal(t, wantBtw, gotBtw[:len(wantBtw)])
}

func TestR33CollationValidationCast(t *testing.T) {
	longASCII := strings.Repeat("a", 65535) + "b"
	longUTF8 := strings.Repeat("é", 65536) + "界"
	invalid := longASCII[:65535] + "\xff"
	for _, tc := range []struct {
		name           string
		from, to       types.Type
		values         []string
		constant, null bool
		selected       *FunctionSelectList
		code           uint16
	}{
		{"text", types.T_text.ToType(), types.T_text.ToType(), []string{longASCII, longUTF8}, false, false, nil, 0},
		{"varchar", types.New(types.T_varchar, 12, 0), types.New(types.T_varchar, 12, 0), []string{longASCII, longUTF8}, false, false, nil, 0},
		{"char", types.T_char.ToType(), types.New(types.T_char, 12, 0), []string{longASCII, longUTF8}, false, false, nil, 0},
		{"invalid_tail", types.T_blob.ToType(), types.T_text.ToType(), []string{invalid}, false, false, nil, moerr.ErrCannotConvertString},
		{"const", types.T_blob.ToType(), types.T_text.ToType(), []string{longUTF8, longUTF8}, true, false, nil, 0},
		{"const_invalid", types.T_text.ToType(), types.T_text.ToType(), []string{invalid, invalid}, true, false, nil, moerr.ErrCannotConvertString},
		{"const_late_active", types.T_blob.ToType(), types.T_text.ToType(), []string{invalid, invalid}, true, false, &FunctionSelectList{AnyNull: true, SelectList: []bool{false, true}}, moerr.ErrCannotConvertString},
		{"skipped_invalid", types.T_blob.ToType(), types.T_text.ToType(), []string{invalid, longUTF8}, false, false, &FunctionSelectList{AnyNull: true, SelectList: []bool{false, true}}, 0},
		{"all_skipped", types.T_blob.ToType(), types.T_text.ToType(), []string{invalid, invalid}, true, false, &FunctionSelectList{AnyNull: true, AllNull: true, SelectList: []bool{false, false}}, 0},
		{"const_null", types.T_blob.ToType(), types.T_text.ToType(), []string{"", ""}, true, true, nil, 0},
		{"null", types.T_blob.ToType(), types.T_text.ToType(), []string{""}, false, true, nil, 0},
		{"invalid_source", types.T_int64.ToType(), types.T_text.ToType(), nil, false, false, nil, moerr.ErrInternal},
		{"invalid_target", types.T_blob.ToType(), types.T_blob.ToType(), nil, false, false, nil, moerr.ErrInternal},
		{"invalid_charset", types.T_blob.ToType(), types.T_varchar.ToType(), nil, false, false, nil, moerr.ErrInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			tc.to.Charset = types.CharsetUTF8
			if tc.name == "invalid_charset" {
				tc.to.Charset = types.CharsetBinary
			}
			ov, err := GetFunctionById(t.Context(), encodeOverloadID(CAST, CollationValidationCastOverload))
			require.NoError(t, err)
			fn, _, _, _ := ov.GetExecuteMethod()
			var from *vector.Vector
			if tc.constant {
				if tc.null {
					from = vector.NewConstNull(tc.from, len(tc.values), proc.Mp())
				} else {
					from, err = vector.NewConstBytes(tc.from, []byte(tc.values[0]), len(tc.values), proc.Mp())
					require.NoError(t, err)
				}
			} else {
				from = vector.NewVec(tc.from)
				for _, value := range tc.values {
					require.NoError(t, vector.AppendBytes(from, []byte(value), tc.null, proc.Mp()))
				}
			}
			defer from.Free(proc.Mp())
			target := vector.NewVec(tc.to)
			defer target.Free(proc.Mp())
			res := vector.NewFunctionResultWrapper(tc.to, proc.Mp())
			defer res.Free()
			require.NoError(t, res.PreExtendAndReset(len(tc.values)))
			err = fn([]*vector.Vector{from, target}, res, proc, len(tc.values), tc.selected)
			if tc.code != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.code), "%v", err)
				if tc.code == moerr.ErrCannotConvertString {
					require.Equal(t, uint16(3854), err.(*moerr.Error).MySQLCode())
				}
				return
			}
			require.NoError(t, err)
			got := res.GetResultVector()
			require.Equal(t, tc.to, *got.GetType())
			for i, value := range tc.values {
				if tc.selected != nil && tc.selected.Contains(uint64(i)) {
					continue
				}
				require.Equal(t, tc.null, got.GetNulls().Contains(uint64(i)))
				if !tc.null {
					require.True(t, value == string(got.GetBytesAt(i)), "row %d: bytes changed", i)
				}
			}
		})
	}
}
