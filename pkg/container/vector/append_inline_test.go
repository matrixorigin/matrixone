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

package vector

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// generalAppend is the append without the inline path.
func generalAppend(t *testing.T, vec *Vector, val []byte, mp *mpool.MPool) {
	var va types.Varlena
	val = bytes.Clone(val)
	require.NoError(t, BuildVarlenaFromByteSlice(vec, &va, &val, mp))
	require.NoError(t, appendOneOwnedVarlena(vec, va, mp))
}

func requireSameVarlenas(t *testing.T, want, got *Vector) {
	require.Equal(t, want.length, got.length)
	n := want.length * types.VarlenaSize
	require.Equal(t, want.data[:n], got.data[:n])
	require.Equal(t, want.area, got.area)
	require.Equal(t, want.nsp.ToArray(), got.nsp.ToArray())
}

func TestAppendInlineMatchesGeneralAppend(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	source := make([]byte, 32)
	for i := range source {
		source[i] = byte(0xff - i)
	}
	for _, reserve := range []int{0, 5, 64} {
		t.Run(fmt.Sprint(reserve), func(t *testing.T) {
			want, got := NewVec(types.T_varchar.ToType(), mp), NewVec(types.T_varchar.ToType(), mp)
			defer want.Free(mp)
			defer got.Free(mp)
			result := NewFunctionResultWrapper(types.T_varchar.ToType(), mp)
			defer result.Free()
			fr := MustFunctionResult[types.Varlena](result)
			for _, v := range []*Vector{want, got} {
				if reserve > 0 {
					require.NoError(t, v.PreExtend(reserve, mp))
				}
			}
			require.NoError(t, fr.PreExtendAndReset(reserve))
			// The second round reuses rows that hold area descriptors.
			for round := range 2 {
				want.ResetWithSameType()
				got.ResetWithSameType()
				require.NoError(t, fr.PreExtendAndReset(reserve))
				for i := range 40 {
					val := bytes.Repeat([]byte{'z'}, 60)
					if round == 1 {
						val = source[i%8 : i%8+i%25]
					}
					if i%7 == 6 {
						require.NoError(t, AppendBytes(want, nil, true, mp))
						require.NoError(t, AppendBytes(got, nil, true, mp))
						require.NoError(t, fr.AppendBytes(nil, true))
						continue
					}
					generalAppend(t, want, val, mp)
					require.NoError(t, AppendBytes(got, val, false, mp))
					require.NoError(t, fr.AppendBytes(val, false))
				}
				requireSameVarlenas(t, want, got)
				requireSameVarlenas(t, want, result.GetResultVector())
			}
		})
	}
}

func TestAppendInlineConditions(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := NewVec(types.T_varchar.ToType(), mp)
	defer vec.Free(mp)
	require.False(t, vec.appendInline([]byte("a"), mp), "no reserved row")
	require.NoError(t, vec.PreExtend(4, mp))
	require.False(t, vec.appendInline(make([]byte, types.VarlenaInlineSize+1), mp), "not inline")
	require.False(t, vec.appendInline([]byte("a"), nil), "no pool")
	other := mpool.MustNewZero()
	defer mpool.DeleteMPool(other)
	require.False(t, vec.appendInline([]byte("a"), other), "foreign pool")
	require.Zero(t, vec.length)
	require.True(t, vec.appendInline(make([]byte, types.VarlenaInlineSize), mp))
	require.Equal(t, 1, vec.length)
	require.Error(t, AppendBytes(vec, []byte("a"), false, other))
	require.Equal(t, 1, vec.length)

	// Even with space for another row, a constant result replaces row zero.
	result := NewFunctionResultWrapper(types.T_varchar.ToType(), mp)
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(8))
	constant := result.GetResultVector()
	require.NoError(t, SetConstBytes(constant, []byte("k"), 3, mp))
	require.False(t, constant.appendInline([]byte("a"), mp))
	require.Error(t, appendOneBytes(constant, []byte("a"), false, mp))
	require.NoError(t, MustFunctionResult[types.Varlena](result).AppendBytes([]byte("b"), false))
	require.True(t, constant.IsConst())
	require.Equal(t, 3, constant.Length())
	require.Equal(t, "b", constant.GetStringAt(2))

	readOnly := NewVecWithData(types.T_varchar.ToType(), 0, make([]byte, 4*types.VarlenaSize), nil, nil)
	require.False(t, readOnly.appendInline([]byte("a"), nil))
	require.Error(t, AppendBytes(readOnly, []byte("a"), false, mp))
}

func TestAppendInlineDictDestination(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	flat := NewVec(types.T_varchar.ToType(), mp)
	defer flat.Free(mp)
	for i := range 4096 {
		require.NoError(t, AppendBytes(flat, []byte{'a' + byte(i%3)}, false, mp))
	}
	dict := NewVec(types.T_varchar.ToType(), mp)
	defer dict.Free(mp)
	ok, err := EncodeDict(dict, flat, mp)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, dict.appendInline([]byte("new"), mp))
	require.NoError(t, AppendBytes(dict, []byte("new"), false, mp))
	generalAppend(t, flat, []byte("new"), mp)
	require.Equal(t, FLAT, dict.class)
	require.Equal(t, flat.length, dict.length)
	for i := range flat.length {
		require.Equal(t, flat.GetBytesAt(i), dict.GetBytesAt(i))
	}
	last := flat.length - 1
	require.Equal(t, MustFixedColNoTypeCheck[types.Varlena](flat)[last], MustFixedColNoTypeCheck[types.Varlena](dict)[last])
}

func TestAppendInlineAliasedValue(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for size := 1; size <= types.VarlenaInlineSize+1; size++ {
		// The slot of row 1 starts at byte 24: place the value before, across
		// and behind its start.
		for offset := 1; offset < 3*types.VarlenaSize; offset++ {
			func() {
				vec := NewVec(types.T_varchar.ToType(), mp)
				defer vec.Free(mp)
				require.NoError(t, vec.PreExtend(8, mp))
				require.NoError(t, AppendBytes(vec, []byte("0123456789abcdefghijklm"), false, mp))
				spare := vec.data[:cap(vec.data)]
				for i := types.VarlenaSize; i < len(spare); i++ {
					spare[i] = byte(i)
				}
				val := spare[offset : offset+size]
				want := bytes.Clone(val)
				require.NoError(t, AppendBytes(vec, val, false, mp))
				require.Equal(t, want, vec.GetBytesAt(1))
				require.Equal(t, "0123456789abcdefghijklm", string(vec.GetBytesAt(0)))
			}()
		}
	}
	require.Zero(t, mp.CurrNB())
}

func TestAppendInlineFailedGrowth(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	vec := NewVec(types.T_varchar.ToType(), mp)
	defer vec.Free(mp)
	for err == nil {
		length := vec.length
		if err = AppendBytes(vec, []byte("ab"), false, mp); err != nil {
			require.Equal(t, length, vec.length)
			require.Empty(t, vec.area)
			require.Equal(t, "ab", string(vec.GetBytesAt(length-1)))
		}
	}
}

func TestFunctionResultInlineUnicodeValidation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := types.NewWithCharset(types.T_varchar, 12, 0, types.CharsetUTF8MB4UnicodeCI)
	result := NewFunctionResultWrapper(typ, mp)
	defer result.Free()
	fr := MustFunctionResult[types.Varlena](result)
	require.NoError(t, fr.PreExtendAndReset(4))
	require.Error(t, fr.AppendBytes([]byte("a\xff"), false))
	require.Zero(t, result.GetResultVector().Length())
	require.NoError(t, fr.AppendBytes([]byte("é"), false))
	require.Equal(t, "é", string(result.GetResultVector().GetBytesAt(0)))
}
