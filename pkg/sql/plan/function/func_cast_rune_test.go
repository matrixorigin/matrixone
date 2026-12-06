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
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// runCast casts src to typ with cast, and returns the result vector, which
// the caller frees.
func runCast(
	t *testing.T, proc *process.Process, src *vector.Vector, typ types.Type,
	cast func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error,
) (*vector.Vector, error) {
	result := vector.NewFunctionResultWrapper(typ, proc.Mp())
	require.NoError(t, result.PreExtendAndReset(src.Length()))
	target := vector.NewConstNull(typ, src.Length(), proc.Mp())
	defer target.Free(proc.Mp())
	if err := cast([]*vector.Vector{src, target}, result, proc, src.Length()); err != nil {
		result.Free()
		return nil, err
	}
	return result.GetResultVector(), nil
}

// stringVector makes a vector of typ from strs, with nil for NULL.
func stringVector(t *testing.T, proc *process.Process, typ types.Type, strs []*string) *vector.Vector {
	vec := vector.NewVec(typ, proc.Mp())
	for _, s := range strs {
		if s == nil {
			require.NoError(t, vector.AppendBytes(vec, nil, true, proc.Mp()))
		} else {
			require.NoError(t, vector.AppendBytes(vec, []byte(*s), false, proc.Mp()))
		}
	}
	return vec
}

func vectorStrings(vec *vector.Vector) []*string {
	out := make([]*string, vec.Length())
	for i := range out {
		if vec.IsNull(uint64(i)) {
			continue
		}
		s := vec.GetStringAt(i)
		out[i] = &s
	}
	return out
}

func strp(s string) *string { return &s }

// TestRuneCastRoundTrip casts strings to every RuneX type and back.
func TestRuneCastRoundTrip(t *testing.T) {
	proc := testutil.NewProcess(t)
	values := []string{"", "a", "ab ", "中é", "a😀b", " x", "abcd", "a\x00", "\x00b\x00"}
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		for _, varchar := range []bool{false, true} {
			rt, ok := types.NewRuneType(x, varchar, types.CharsetUTF8)
			require.True(t, ok)
			var in, want []*string
			for _, s := range values {
				if int32(len([]rune(s))) > x {
					continue
				}
				in = append(in, strp(s))
				if !varchar {
					s = strings.TrimRight(s, " ")
				}
				want = append(want, strp(s))
			}
			in = append(in, nil)
			want = append(want, nil)

			src := stringVector(t, proc, types.T_varchar.ToType(), in)
			runes, err := runCast(t, proc, src, rt, NewCast)
			require.NoError(t, err, rt.String())
			require.Equal(t, rt.Oid, runes.GetType().Oid)

			back, err := runCast(t, proc, runes, types.T_varchar.ToType(), NewCast)
			require.NoError(t, err)
			require.Equal(t, want, vectorStrings(back), "%s varchar=%v", rt.Oid, varchar)
			exact, err := runCast(t, proc, runes, rt.RuneStringType(), NewCast)
			require.NoError(t, err)
			require.Equal(t, want, vectorStrings(exact), "%s declared string", rt.Oid)

			// to every other RuneX that holds the values, and back
			wide, _ := types.NewRuneType(types.MaxRuneLen, varchar, types.CharsetUTF8)
			wider, err := runCast(t, proc, runes, wide, NewCast)
			require.NoError(t, err)
			back2, err := runCast(t, proc, wider, types.T_varchar.ToType(), NewCast)
			require.NoError(t, err)
			require.Equal(t, want, vectorStrings(back2))

			for _, v := range []*vector.Vector{src, runes, back, exact, wider, back2} {
				v.Free(proc.Mp())
			}
		}
	}
	require.Zero(t, proc.Mp().CurrNB())
}

// The direct RuneX-to-declared-string cast must preserve CHAR padding and
// broadcast constants and NULLs exactly like the general cast path.
func TestRuneCastDeclaredStringConstantPadding(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		require.Equal(t, "sql_mode", name)
		return "PAD_CHAR_TO_FULL_LENGTH", nil
	})
	rt, ok := types.NewRuneType(4, false, types.CharsetUTF8)
	require.True(t, ok)
	value, err := types.ParseRune[types.Rune4]([]byte("é"), false)
	require.NoError(t, err)
	constant, err := vector.NewConstFixed(rt, value, 3, proc.Mp())
	require.NoError(t, err)
	null := vector.NewConstNull(rt, 3, proc.Mp())
	actual, err := runCast(t, proc, constant, rt.RuneStringType(), NewCast)
	require.NoError(t, err)
	require.Equal(t, []*string{strp("é   "), strp("é   "), strp("é   ")}, vectorStrings(actual))
	nulls, err := runCast(t, proc, null, rt.RuneStringType(), NewCast)
	require.NoError(t, err)
	require.Equal(t, []*string{nil, nil, nil}, vectorStrings(nulls))
	for _, v := range []*vector.Vector{constant, null, actual, nulls} {
		v.Free(proc.Mp())
	}
	require.Zero(t, proc.Mp().CurrNB())
}

// TestRuneCastNumbersAndErrors casts numbers through RuneX, and checks that a
// value a RuneX cannot hold fails as it does for the CHAR(N) it stands for.
func TestRuneCastNumbersAndErrors(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()

	rt, _ := types.NewRuneType(3, true, types.CharsetUTF8)
	nums := vector.NewVec(types.T_int64.ToType(), mp)
	for _, n := range []int64{0, 7, -12, 999} {
		require.NoError(t, vector.AppendFixed(nums, n, false, mp))
	}
	runes, err := runCast(t, proc, nums, rt, NewCast)
	require.NoError(t, err)
	strs, err := runCast(t, proc, runes, types.T_varchar.ToType(), NewCast)
	require.NoError(t, err)
	require.Equal(t, []*string{strp("0"), strp("7"), strp("-12"), strp("999")}, vectorStrings(strs))
	ints, err := runCast(t, proc, runes, types.T_int64.ToType(), NewCast)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 7, -12, 999}, vector.MustFixedColNoTypeCheck[int64](ints))

	// a NUL is stored like any other character, and casts back unchanged
	nul := stringVector(t, proc, types.T_varchar.ToType(), []*string{strp("a\x00"), strp("\x00"), strp("\x00b\x00")})
	nulRunes, err := runCast(t, proc, nul, rt, NewCast)
	require.NoError(t, err)
	back, err := runCast(t, proc, nulRunes, types.T_varchar.ToType(), NewCast)
	require.NoError(t, err)
	require.Equal(t, []*string{strp("a\x00"), strp("\x00"), strp("\x00b\x00")}, vectorStrings(back))

	// over-length assignment fails in strict mode, as CHAR(3) does
	long := stringVector(t, proc, types.T_varchar.ToType(), []*string{strp("abcdef")})
	_, err = runCast(t, proc, long, rt, NewStrictCast)
	require.Error(t, err)
	_, wantErr := runCast(t, proc, long, rt.RuneStringType(), NewStrictCast)
	require.Error(t, wantErr)
	require.Equal(t, wantErr.Error(), err.Error())

	for _, v := range []*vector.Vector{nums, runes, strs, ints, nul, nulRunes, back, long} {
		v.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// TestRuneBindsAsString: every function with a CHAR or VARCHAR parameter
// and no RuneX overload of its own binds a RuneX argument as the CHAR(N) / VARCHAR(N) the RuneX stands for:
// the same overload and the same result type.
func TestRuneBindsAsString(t *testing.T) {
	ctx := context.Background()
	names := make([]string, 0, len(functionIdRegister))
	for name := range functionIdRegister {
		names = append(names, name)
	}
	slices.Sort(names)
	checked := 0
	for _, name := range names {
		fid := functionIdRegister[name]
		for _, ov := range allSupportedFunctions[fid].Overloads {
			for _, varchar := range []bool{false, true} {
				strOid := types.T_char
				if varchar {
					strOid = types.T_varchar
				}
				if !slices.Contains(ov.args, strOid) {
					continue
				}
				for _, x := range []int32{1, 4} {
					rt, _ := types.NewRuneType(x, varchar, types.CharsetUTF8)
					var asString, asRunes []types.Type
					for _, a := range ov.args {
						typ, ok := a.TryToType()
						if !ok {
							typ = types.T_any.ToType()
						}
						if a == strOid {
							asString = append(asString, rt.RuneStringType())
							asRunes = append(asRunes, rt)
							continue
						}
						asString = append(asString, typ)
						asRunes = append(asRunes, typ)
					}
					want, wantErr := GetFunctionByName(ctx, name, asString)
					got, err := GetFunctionByName(ctx, name, asRunes)
					what := name + "(" + types.T(rt.Oid).String() + ")"
					if wantErr != nil {
						continue // a type mix the function refuses anyway
					}
					require.NoError(t, err, what)
					if slices.ContainsFunc(allSupportedFunctions[fid].Overloads[got.overloadId].args, types.T.IsRune) {
						continue // a RuneX overload of its own: IN, NOT IN
					}
					require.Equal(t, want.overloadId, got.overloadId, what)
					require.Equal(t, want.retType, got.retType, what)
					checked++
				}
			}
		}
	}
	require.Greater(t, checked, 100)
}
