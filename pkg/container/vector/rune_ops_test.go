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
	"slices"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// runeTestStrings are distinct VARCHAR(4) values in no particular order.
var runeTestStrings = []string{"b", "", "a", "中", "a ", "ab", "\U0010ffff", "abcd", "é", "a中😀"}

// runeVector builds a VARCHAR(x) RuneX vector of the strings that fit,
// with a NULL after every third row; it returns the strings, with "" for NULL
// rows, and the NULL rows.
func runeVector(t *testing.T, x int32, mp *mpool.MPool) (*Vector, []string, []bool) {
	return runeVectorOf(t, x, types.CharsetLegacy, mp)
}

func runeVectorOf(t *testing.T, x int32, charset uint8, mp *mpool.MPool) (*Vector, []string, []bool) {
	typ, ok := types.NewRuneType(x, true, charset)
	require.True(t, ok)
	appendText, err := TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
	require.NoError(t, err)
	vec := NewVec(typ, mp)
	var strs []string
	var isNull []bool
	for _, s := range runeTestStrings {
		if len([]rune(s)) > int(x) {
			continue
		}
		if len(strs)%3 == 2 {
			require.NoError(t, AppendAny(vec, nil, true, mp))
			strs = append(strs, "")
			isNull = append(isNull, true)
		}
		require.NoError(t, appendText(vec, s, mp))
		strs = append(strs, s)
		isNull = append(isNull, false)
	}
	return vec, strs, isNull
}

func vectorTexts(vec *Vector) []string {
	out := make([]string, vec.Length())
	for i := range out {
		if vec.IsNull(uint64(i)) {
			continue
		}
		out[i] = types.ValueText(*vec.GetType(), GetAny(vec, i, false))
	}
	return out
}

// TestRuneTypeOps exercises the vector operations of every RuneX type
// against the strings they hold.
func TestRuneTypeOps(t *testing.T) {
	mp := mpool.MustNewZero()
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		vec, strs, isNull := runeVector(t, x, mp)
		typ := *vec.GetType()
		name := typ.Oid.String()
		require.Equal(t, strs, vectorTexts(vec), name)
		require.True(t, SupportsSQLCompare(typ.Oid), name)
		require.NotEmpty(t, vec.String(), name)

		// raw bytes are the fixed encoding, and read back
		for i := range strs {
			if isNull[i] {
				continue
			}
			raw := vec.GetRawBytesAt(i)
			require.Len(t, raw, 4*int(x), name)
			require.Equal(t, strs[i], types.ValueText(typ, types.DecodeValue(raw, typ.Oid)), name)
		}

		// Dup, Marshal / Unmarshal, Union and Shrink keep the values
		dup, err := vec.Dup(mp)
		require.NoError(t, err)
		require.Equal(t, strs, vectorTexts(dup), name)
		data, err := vec.MarshalBinary()
		require.NoError(t, err)
		back := NewVec(typ, mp)
		require.NoError(t, back.UnmarshalBinaryWithCopy(data, mp))
		require.Equal(t, strs, vectorTexts(back), name)

		sels := []int64{int64(len(strs) - 1), 0}
		union := NewVec(typ, mp)
		require.NoError(t, union.Union(vec, sels, mp))
		require.Equal(t, []string{strs[len(strs)-1], strs[0]}, vectorTexts(union), name)
		require.NoError(t, dup.ShrinkByRows([]int64{0}, mp))
		require.Equal(t, strs[:1], vectorTexts(dup), name)

		// constant from a row
		con := NewVec(typ, mp)
		require.NoError(t, GetConstSetFunction(typ, mp)(con, vec, 0, 3))
		require.True(t, con.IsConst(), name)
		require.Equal(t, strs[0], types.ValueText(typ, GetAny(con, 0, false)), name)

		// SQL order is UTF-8 byte order, NULLs first ascending
		compare, err := NewSQLCompare(typ, false, false)
		require.NoError(t, err)
		col := NewSQLColumn(vec)
		for i := range strs {
			for j := range strs {
				want := bytes.Compare([]byte(strs[i]), []byte(strs[j]))
				switch {
				case isNull[i] && isNull[j]:
					want = 0
				case isNull[i]:
					want = -1
				case isNull[j]:
					want = 1
				}
				require.Equal(t, want, compare(col, int64(i), col, int64(j)), "%s: %q vs %q", name, strs[i], strs[j])
			}
		}

		// min and max of the non-null rows
		var nonNull []string
		for i, s := range strs {
			if !isNull[i] {
				nonNull = append(nonNull, s)
			}
		}
		slices.Sort(nonNull)
		ok, minv, maxv := vec.GetMinMaxValue()
		require.True(t, ok, name)
		require.Equal(t, nonNull[0], types.ValueText(typ, types.DecodeValue(minv, typ.Oid)), name)
		require.Equal(t, nonNull[len(nonNull)-1], types.ValueText(typ, types.DecodeValue(maxv, typ.Oid)), name)

		// in-place sort orders the non-null values
		sorted, err := vec.Dup(mp)
		require.NoError(t, err)
		require.NoError(t, sorted.InplaceSort(mp))
		var got []string
		for i, s := range vectorTexts(sorted) {
			if !sorted.IsNull(uint64(i)) {
				got = append(got, s)
			}
		}
		require.Equal(t, nonNull, got, name)

		for _, v := range []*Vector{vec, dup, back, union, con, sorted} {
			v.Free(mp)
		}
	}
	require.Zero(t, mp.CurrNB())
}

// TestRuneCollatedSQLOrder: the SQL order of a RuneX of a case-insensitive
// collation is the order of the VARCHAR it stands for; its identity
// comparison stays bytewise.
func TestRuneCollatedSQLOrder(t *testing.T) {
	mp := mpool.MustNewZero()
	extra := []string{"A", "B", "a ", "\t"}
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		vec, strs, isNull := runeVectorOf(t, x, types.CharsetUTF8, mp)
		typ := *vec.GetType()
		appendText, err := TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
		require.NoError(t, err)
		for _, s := range extra {
			if len([]rune(s)) <= int(x) {
				require.NoError(t, appendText(vec, s, mp))
				strs = append(strs, s)
				isNull = append(isNull, false)
			}
		}
		order := types.StringOrderCompare(typ.RuneStringType())
		compare, err := NewSQLCompare(typ, false, false)
		require.NoError(t, err)
		identity, err := NewSQLIdentityCompare(typ, false, false)
		require.NoError(t, err)
		col := NewSQLColumn(vec)
		for i := range strs {
			for j := range strs {
				if isNull[i] || isNull[j] {
					continue
				}
				require.Equal(t, order([]byte(strs[i]), []byte(strs[j])), compare(col, int64(i), col, int64(j)), "%q vs %q", strs[i], strs[j])
				require.Equal(t, bytes.Compare([]byte(strs[i]), []byte(strs[j])), identity(col, int64(i), col, int64(j)), "%q vs %q", strs[i], strs[j])
			}
		}
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// TestRuneTextAppenderRejects checks that a RuneX column refuses what it
// cannot hold (too long, invalid UTF-8) but holds a NUL, and that a CHAR drops trailing spaces while a VARCHAR keeps
// them.
func TestRuneTextAppenderRejects(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, varchar := range []bool{false, true} {
		typ, _ := types.NewRuneType(2, varchar, types.CharsetUTF8)
		appendText, err := TextAppender(typ, types.TextParseOptions{})
		require.NoError(t, err)
		vec := NewVec(typ, mp)
		require.Error(t, appendText(vec, "abc", mp))
		require.Error(t, appendText(vec, "\xff", mp))
		require.Equal(t, 0, vec.Length())
		if varchar {
			require.NoError(t, appendText(vec, "a ", mp))
			require.Equal(t, []string{"a "}, vectorTexts(vec))
		} else {
			require.NoError(t, appendText(vec, "a    ", mp))
			require.Equal(t, []string{"a"}, vectorTexts(vec))
		}
		// a NUL is a character like any other, and a CHAR keeps it
		require.NoError(t, appendText(vec, "a\x00", mp))
		require.NoError(t, appendText(vec, "\x00", mp))
		require.Equal(t, []string{"a\x00", "\x00"}, vectorTexts(vec)[1:])
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// TestRuneTextVector: the text vector of a RuneX vector is the CHAR(N) /
// VARCHAR(N) vector of its texts, with its NULLs and constness.
func TestRuneTextVector(t *testing.T) {
	mp := mpool.MustNewZero()
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		vec, strs, isNull := runeVectorOf(t, x, types.CharsetUTF8, mp)
		typ := *vec.GetType()
		text, err := RuneTextVector(vec, false, mp)
		require.NoError(t, err)
		require.Equal(t, typ.RuneStringType(), *text.GetType())
		require.Equal(t, vec.Length(), text.Length())
		for i, s := range strs {
			require.Equal(t, isNull[i], text.IsNull(uint64(i)))
			if !isNull[i] {
				require.Equal(t, s, text.GetStringAt(i))
			}
		}

		con := NewVec(typ, mp)
		require.NoError(t, GetConstSetFunction(typ, mp)(con, vec, int64(len(strs)-1), 5))
		conText, err := RuneTextVector(con, false, mp)
		require.NoError(t, err)
		require.True(t, conText.IsConst())
		require.Equal(t, 5, conText.Length())
		require.Equal(t, strs[len(strs)-1], conText.GetStringAt(3))

		null := NewConstNull(typ, 4, mp)
		nullText, err := RuneTextVector(null, false, mp)
		require.NoError(t, err)
		require.True(t, nullText.IsConstNull())
		require.Equal(t, 4, nullText.Length())

		for _, v := range []*Vector{vec, text, con, conText, null, nullText} {
			v.Free(mp)
		}
	}
	require.Zero(t, mp.CurrNB())
}

// TestRuneTextVectorPadChar: under PAD_CHAR_TO_FULL_LENGTH a CHAR(N) text is
// padded with spaces to N characters, a VARCHAR(N) text is not.
func TestRuneTextVectorPadChar(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, varchar := range []bool{false, true} {
		typ, _ := types.NewRuneType(4, varchar, types.CharsetUTF8)
		vec := NewVec(typ, mp)
		appendText, err := TextAppender(typ, types.TextParseOptions{})
		require.NoError(t, err)
		for _, s := range []string{"", "中é", "abcd"} {
			require.NoError(t, appendText(vec, s, mp))
		}
		require.NoError(t, AppendAny(vec, nil, true, mp))
		text, err := RuneTextVector(vec, true, mp)
		require.NoError(t, err)
		want := []string{"    ", "中é  ", "abcd"}
		if varchar {
			want = []string{"", "中é", "abcd"}
		}
		for i, s := range want {
			require.Equal(t, s, text.GetStringAt(i))
		}
		require.True(t, text.IsNull(3))
		text.Free(mp)
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}
