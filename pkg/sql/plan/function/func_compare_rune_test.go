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
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestDictComparisonWithoutFlatten(t *testing.T) {
	const n = 8192
	for _, tc := range []struct {
		name string
		typ  types.Type
		fn   executeLogicOfOverload
	}{
		{"rune", types.T_rune1.ToType(), equalFn},
		{"prefix", types.T_varchar.ToType(), PrefixEq},
	} {
		for _, nullable := range []bool{false, true} {
			t.Run(tc.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				mp := proc.Mp()
				src := vector.NewVec(tc.typ, mp)
				defer src.Free(mp)
				for i := 0; i < n; i++ {
					null := nullable && i%11 == 3
					if tc.typ.Oid == types.T_rune1 {
						require.NoError(t, vector.AppendFixed(src, types.Rune1{'a' + rune(i%7)}, null, mp))
					} else {
						require.NoError(t, vector.AppendBytes(src, []byte{"abcdefg"[i%7]}, null, mp))
					}
				}
				encoded := vector.NewVec(tc.typ, mp)
				defer encoded.Free(mp)
				ok, err := vector.EncodeDict(encoded, src, mp)
				require.NoError(t, err)
				require.True(t, ok)
				bs, err := encoded.MarshalBinary()
				require.NoError(t, err)
				var borrowed vector.Vector
				require.NoError(t, borrowed.UnmarshalBinary(bs))
				reg, err := mpool.NewAllocationAccountRegistry(1, 64)
				require.NoError(t, err)
				acct, err := reg.Open(16 << 10)
				require.NoError(t, err)
				q, err := mp.WithAccount(acct, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
				require.NoError(t, err)
				borrowed.ChargeFlattenTo(q)
				constant := constOf(t, proc, src, n)
				defer constant.Free(mp)
				check := func(fn executeLogicOfOverload, a, b, x, y *vector.Vector) {
					require.Equal(t, evalBool(t, proc, fn, []*vector.Vector{a, b}, n), evalBool(t, proc, fn, []*vector.Vector{x, y}, n))
					require.True(t, borrowed.IsDict())
				}
				check(tc.fn, src, constant, &borrowed, constant)
				if tc.typ.Oid == types.T_rune1 {
					check(equalFn, constant, src, constant, &borrowed)
					check(lessThanFn, src, src, src, &borrowed)
					check(equalFn, src, src, &borrowed, encoded)
				}
				acct.Seal()
				_, err = reg.Finalize(acct)
				require.NoError(t, err)
			})
		}
	}
}

// randomRuneStrings returns n values of at most x code points, about one in
// seven NULL, from a small alphabet with spaces and multi-byte code points
// so equal values and equal prefixes are common.
func randomRuneStrings(rng *rand.Rand, n, x int) []*string {
	alphabet := []rune{' ', 'a', 'b', 'é', '中', 0x10ffff, 0x7f}
	out := make([]*string, n)
	for i := range out {
		if rng.Intn(7) == 0 {
			continue
		}
		rs := make([]rune, rng.Intn(x+1))
		for j := range rs {
			rs[j] = alphabet[rng.Intn(len(alphabet))]
		}
		s := string(rs)
		out[i] = &s
	}
	return out
}

// evalBool runs a boolean kernel and returns its values, with NULL as -1.
func evalBool(t *testing.T, proc *process.Process, fn executeLogicOfOverload, params []*vector.Vector, length int) []int {
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(length))
	require.NoError(t, fn(params, result, proc, length))
	vec := result.GetResultVector()
	out := make([]int, length)
	for i := range out {
		switch {
		case vec.IsNull(uint64(i)):
			out[i] = -1
		case vector.GetFixedAtNoTypeCheck[bool](vec, i):
			out[i] = 1
		}
	}
	return out
}

// constOf returns a constant vector of the first row of vec.
func constOf(t *testing.T, proc *process.Process, vec *vector.Vector, length int) *vector.Vector {
	c := vector.NewVec(*vec.GetType(), proc.Mp())
	require.NoError(t, vector.GetConstSetFunction(*vec.GetType(), proc.Mp())(c, vec, 0, length))
	return c
}

// TestRuneCompareMatchesVarchar: every comparison kernel, BETWEEN and IN
// give on RuneX operands what they give on the same values as VARCHAR, for
// columns and constants.
func TestRuneCompareMatchesVarchar(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	rng := rand.New(rand.NewSource(3))
	const n = 300
	kernels := map[string]executeLogicOfOverload{
		"=": equalFn, "<>": notEqualFn, "<": lessThanFn, "<=": lessEqualFn,
		">": greatThanFn, ">=": greatEqualFn, "<=>": nullSafeEqualFn,
	}
	// RuneX backs only bytewise-collated columns (D3)
	varchar := types.T_varchar.ToType()
	varchar.Charset = types.CharsetLegacy
	for x := 1; x <= types.MaxRuneLen; x++ {
		rt, _ := types.NewRuneType(int32(x), true, types.CharsetLegacy)
		var strVecs, runeVecs []*vector.Vector
		for i := 0; i < 3; i++ {
			s := stringVector(t, proc, varchar, randomRuneStrings(rng, n, x))
			r, err := runCast(t, proc, s, rt, NewCast)
			require.NoError(t, err)
			strVecs = append(strVecs, s)
			runeVecs = append(runeVecs, r)
		}
		// a constant from a non-null row
		for i := 0; i < n; i++ {
			if !strVecs[1].IsNull(uint64(i)) {
				require.NoError(t, strVecs[1].Copy(strVecs[1], 0, int64(i), mp))
				require.NoError(t, runeVecs[1].Copy(runeVecs[1], 0, int64(i), mp))
				break
			}
		}
		strConst, runeConst := constOf(t, proc, strVecs[1], n), constOf(t, proc, runeVecs[1], n)

		for name, fn := range kernels {
			for _, right := range []int{1, -1} {
				sp := []*vector.Vector{strVecs[0], strVecs[1]}
				rp := []*vector.Vector{runeVecs[0], runeVecs[1]}
				if right < 0 {
					sp[1], rp[1] = strConst, runeConst
				}
				want := evalBool(t, proc, fn, sp, n)
				got := evalBool(t, proc, fn, rp, n)
				require.Equal(t, want, got, "%s %s const=%v", rt.Oid, name, right < 0)
			}
		}
		// BETWEEN
		want := evalBool(t, proc, betweenImpl, strVecs, n)
		got := evalBool(t, proc, betweenImpl, runeVecs, n)
		require.Equal(t, want, got, "%s between", rt.Oid)

		// in_range with constant bounds, for every open / closed flag
		strHigh, runeHigh := constOf(t, proc, strVecs[0], n), constOf(t, proc, runeVecs[0], n)
		for flag := uint8(0); flag < 4; flag++ {
			flagVec, err := vector.NewConstFixed(types.T_uint8.ToType(), flag, n, mp)
			require.NoError(t, err)
			want := evalBool(t, proc, inRangeImpl, []*vector.Vector{strVecs[2], strConst, strHigh, flagVec}, n)
			got := evalBool(t, proc, inRangeImpl, []*vector.Vector{runeVecs[2], runeConst, runeHigh, flagVec}, n)
			require.Equal(t, want, got, "%s in_range flag %d", rt.Oid, flag)
			flagVec.Free(mp)
		}
		strHigh.Free(mp)
		runeHigh.Free(mp)

		// IN and NOT IN a list of the values of strVecs[2]
		inRunes := map[types.T]func() (executeLogicOfOverload, executeLogicOfOverload){
			types.T_rune1: func() (executeLogicOfOverload, executeLogicOfOverload) {
				return newOpOperatorFixedIn[types.Rune1]().operatorIn, newOpOperatorFixedIn[types.Rune1]().operatorNotIn
			},
			types.T_rune2: func() (executeLogicOfOverload, executeLogicOfOverload) {
				return newOpOperatorFixedIn[types.Rune2]().operatorIn, newOpOperatorFixedIn[types.Rune2]().operatorNotIn
			},
			types.T_rune3: func() (executeLogicOfOverload, executeLogicOfOverload) {
				return newOpOperatorFixedIn[types.Rune3]().operatorIn, newOpOperatorFixedIn[types.Rune3]().operatorNotIn
			},
			types.T_rune4: func() (executeLogicOfOverload, executeLogicOfOverload) {
				return newOpOperatorFixedIn[types.Rune4]().operatorIn, newOpOperatorFixedIn[types.Rune4]().operatorNotIn
			},
		}
		in, notIn := inRunes[rt.Oid]()
		require.Equal(t,
			evalBool(t, proc, newOpOperatorStrIn().operatorIn, []*vector.Vector{strVecs[0], strVecs[2]}, n),
			evalBool(t, proc, in, []*vector.Vector{runeVecs[0], runeVecs[2]}, n), "%s in", rt.Oid)
		require.Equal(t,
			evalBool(t, proc, newOpOperatorStrIn().operatorNotIn, []*vector.Vector{strVecs[0], strVecs[2]}, n),
			evalBool(t, proc, notIn, []*vector.Vector{runeVecs[0], runeVecs[2]}, n), "%s not in", rt.Oid)

		for _, v := range append(append(strVecs, runeVecs...), strConst, runeConst) {
			v.Free(mp)
		}
	}
	require.Zero(t, mp.CurrNB())
}

// TestRuneComparisonTypes checks the D6 binding rules.
func TestRuneComparisonTypes(t *testing.T) {
	c1, _ := types.NewRuneType(1, false, types.CharsetUTF8)
	c3, _ := types.NewRuneType(3, false, types.CharsetUTF8)
	v1, _ := types.NewRuneType(1, true, types.CharsetUTF8)

	has, l, r := comparisonTypeCastRule(c1, c1)
	require.False(t, has)
	require.Equal(t, c1, l)
	require.Equal(t, c1, r)
	require.True(t, equalAndNotEqualOperatorSupports(l, r))
	require.True(t, otherCompareOperatorSupports(l, r))

	has, l, r = comparisonTypeCastRule(c1, c3)
	require.True(t, has)
	require.Equal(t, c3, l)
	require.Equal(t, c3, r)
	has, l, r = comparisonTypeCastRule(c3, c1)
	require.True(t, has)
	require.Equal(t, c3, l)
	require.Equal(t, c3, r)

	// CHAR vs VARCHAR kind, and RuneX vs a string, compare as strings
	for _, other := range []types.Type{v1, types.New(types.T_varchar, 10, 0), types.T_text.ToType()} {
		has, l, r = comparisonTypeCastRule(c1, other)
		require.True(t, has)
		require.False(t, l.Oid.IsRune())
		require.False(t, r.Oid.IsRune())
		require.True(t, equalAndNotEqualOperatorSupports(l, r), "%s %s", l, r)
	}
	require.False(t, equalAndNotEqualOperatorSupports(c1, c3))
	require.False(t, otherCompareOperatorSupports(c1, v1.RuneStringType()))
}
