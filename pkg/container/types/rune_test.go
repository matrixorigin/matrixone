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

package types

import (
	"bytes"
	"math/rand"
	"slices"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

var runeOids = []T{T_rune1, T_rune2, T_rune3, T_rune4}

// boundary code points: ASCII, the 1/2/3/4-byte UTF-8 limits, the largest
func runeSamples() []string {
	return []string{"", " ", "a", "z", "\u007f", "\u0080", "߿", "ࠀ",
		"￿", "\U00010000", "\U0010ffff", "é", "中"}
}

func TestRuneTraits(t *testing.T) {
	for i, oid := range runeOids {
		x := i + 1
		require.True(t, oid.IsRune())
		require.False(t, oid.IsMySQLString())
		require.Equal(t, x, oid.RuneLen())
		require.Equal(t, 4*x, oid.TypeLen())
		require.Equal(t, 4*x, oid.FixedLength())
		require.True(t, oid.IsFixedLen())
		got, ok := RuneOidForLen(int32(x))
		require.True(t, ok)
		require.Equal(t, oid, got)
		require.Equal(t, CharsetUTF8, CharsetType(oid))
	}
	for _, n := range []int32{-1, 0, 5} {
		_, ok := RuneOidForLen(n)
		require.False(t, ok)
		_, ok = NewRuneType(n, false, CharsetUTF8)
		require.False(t, ok)
	}
	require.Zero(t, T_char.RuneLen())
	require.False(t, T_char.IsRune())
}

func TestRuneTypeRendering(t *testing.T) {
	for n := int32(1); n <= MaxRuneLen; n++ {
		for _, varchar := range []bool{false, true} {
			typ, ok := NewRuneType(n, varchar, CharsetUTF8)
			require.True(t, ok)
			require.Equal(t, varchar, typ.IsRuneVarchar())
			want := New(T_char, n, 0)
			if varchar {
				want = New(T_varchar, n, 0)
			}
			want.Charset = CharsetUTF8
			require.Equal(t, want, typ.RuneStringType())

			sql, ok := FormatSQLColumnType(typ)
			require.True(t, ok)
			wantSQL, _ := FormatSQLColumnType(want)
			require.Equal(t, wantSQL, sql)
			require.Equal(t, want.DescString(), typ.DescString())

			// the declared kind and width survive the catalog encoding
			data, err := typ.Marshal()
			require.NoError(t, err)
			var back Type
			require.NoError(t, back.Unmarshal(data))
			require.Equal(t, typ, back)
			require.True(t, typ.Eq(back))
			require.Equal(t, typ, DecodeType(EncodeType(&typ)))
			require.NoError(t, typ.ValidateCollation())
			// and the plan type
			pt := typ.PlanType()
			require.NoError(t, pt.ValidateCollation())
			fromPlan, err := TypeFromPlan(pt)
			require.NoError(t, err)
			require.Equal(t, typ, fromPlan)
		}
	}
	a, _ := NewRuneType(2, false, CharsetUTF8)
	b, _ := NewRuneType(2, true, CharsetUTF8)
	require.False(t, a.Eq(b), "CHAR(2) and VARCHAR(2) are different types")
	require.Equal(t, CharsetUTF8, NewWithCharset(T_rune1, 1, 0, CharsetUTF8).Charset)
}

// slots returns the n slots of a value holding the code points cps: each
// code point as is, then RuneFill.
func slots(n int, cps ...rune) []rune {
	r := make([]rune, n)
	for i := range r {
		r[i] = RuneFill
	}
	for i, c := range cps {
		r[i] = c
	}
	return r
}

func TestPackRunes(t *testing.T) {
	cases := []struct {
		in   string
		keep bool
		n    int
		want []rune
		err  string
	}{
		{in: "", n: 1, want: []rune{RuneFill}},
		{in: "a", n: 1, want: []rune{0x61}},
		{in: "ab", n: 4, want: []rune{0x61, 0x62, RuneFill, RuneFill}},
		{in: "a中😀", n: 3, want: []rune{0x61, 0x4e2d, 0x1f600}},
		{in: "\U0010ffff", n: 1, want: []rune{0x10ffff}},
		// CHAR drops trailing spaces, VARCHAR keeps them
		{in: "a  ", n: 1, want: slots(1, 'a')},
		{in: "a  ", n: 3, keep: true, want: slots(3, 'a', ' ', ' ')},
		{in: "   ", n: 2, want: []rune{RuneFill, RuneFill}},
		{in: " a", n: 2, want: slots(2, ' ', 'a')},
		{in: "a ", n: 1, keep: true, err: "Src length 2 is larger than Dest length 1"},
		{in: "abcde", n: 4, err: "Src length 5 is larger than Dest length 4"},
		// NUL is a character like any other: alone, leading, inside,
		// trailing (a CHAR drops trailing spaces, not NULs), and repeated
		{in: "\x00", n: 1, want: []rune{0}},
		{in: "\x00", n: 4, keep: true, want: slots(4, 0)},
		{in: "\x00a", n: 2, want: slots(2, 0, 'a')},
		{in: "a\x00b", n: 3, keep: true, want: slots(3, 'a', 0, 'b')},
		{in: "x\x00", n: 2, want: slots(2, 'x', 0)},
		{in: "x\x00 ", n: 2, want: slots(2, 'x', 0)},
		{in: "\x00\x00\x00\x00", n: 4, keep: true, want: slots(4, 0, 0, 0, 0)},
		{in: "\x00\x00", n: 1, err: "Src length 2 is larger than Dest length 1"},
		{in: "\xff", n: 1, err: "invalid utf8"},
		{in: "a\xc3", n: 4, err: "invalid utf8"},
	}
	for _, c := range cases {
		dst := make([]rune, c.n)
		for i := range dst {
			dst[i] = 0xdead // PackRunes fills unused slots with RuneFill
		}
		err := PackRunes(dst, []byte(c.in), c.keep)
		if c.err != "" {
			require.ErrorContains(t, err, c.err, "%q", c.in)
			continue
		}
		require.NoError(t, err, "%q", c.in)
		require.Equal(t, c.want, dst, "%q", c.in)
		want := c.in
		if !c.keep {
			want = string(bytes.TrimRight([]byte(c.in), " "))
		}
		require.Equal(t, want, string(AppendRunesUTF8(nil, dst)))
		require.Equal(t, utf8.RuneCountInString(want), RunesLen(dst))
	}
}

// randomRuneString returns up to n code points drawn from a small alphabet
// that includes spaces and multi-byte code points, so equal prefixes are
// common.
func randomRuneString(rng *rand.Rand, n int) string {
	alphabet := []rune{' ', 'a', 'b', 'é', '中', 0x10ffff, 0x7f, 0x80, 0, 1}
	k := rng.Intn(n + 1)
	rs := make([]rune, k)
	for i := range rs {
		rs[i] = alphabet[rng.Intn(len(alphabet))]
	}
	return string(rs)
}

// TestRuneOrderMatchesBytes: every comparison of RuneX values orders them
// as bytes.Compare orders their UTF-8 text.
func TestRuneOrderMatchesBytes(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	for _, oid := range runeOids {
		x := oid.RuneLen()
		strs := runeSamples()
		for i := 0; i < 300; i++ {
			strs = append(strs, randomRuneString(rng, x))
		}
		typ, _ := NewRuneType(int32(x), true, CharsetUTF8)
		raws := map[string][]byte{}
		for _, s := range strs {
			if utf8.RuneCountInString(s) > x {
				continue
			}
			v, err := ParseValue(typ, s, nil)
			require.NoError(t, err)
			raws[s] = EncodeValue(v, oid)
			require.Len(t, raws[s], 4*x)
			require.Equal(t, s, ValueText(typ, DecodeValue(raws[s], oid)))
		}
		cmp := RawComparator(oid)
		for a, ra := range raws {
			for b, rb := range raws {
				want := bytes.Compare([]byte(a), []byte(b))
				require.Equal(t, want, cmp(ra, rb, 0, 0), "%q vs %q", a, b)
				require.Equal(t, want, CompareRaw(ra, rb, oid, 0, 0), "%q vs %q", a, b)
				fa, ok := RawToFloat64(typ, ra)
				require.True(t, ok)
				fb, _ := RawToFloat64(typ, rb)
				if want < 0 {
					require.LessOrEqual(t, fa, fb, "%q vs %q: statistics order", a, b)
				}
			}
		}
	}
}

func TestRuneTypedCompare(t *testing.T) {
	check := func(a, b string) {
		want := bytes.Compare([]byte(a), []byte(b))
		r1, _ := ParseRune[Rune4]([]byte(a), true)
		r2, _ := ParseRune[Rune4]([]byte(b), true)
		require.Equal(t, want, RuneCompare(r1, r2), "%q vs %q", a, b)
		require.Equal(t, want, RuneAscCompare(r1, r2))
		require.Equal(t, -want, RuneDescCompare(r1, r2))
		require.Equal(t, want, CompareRunes(runeSlots(&r1), runeSlots(&r2)))
	}
	for _, a := range runeSamples() {
		for _, b := range runeSamples() {
			check(a, b)
		}
	}
	// values of different widths compare as if zero-extended
	short, _ := ParseRune[Rune1]([]byte("a"), true)
	long, _ := ParseRune[Rune3]([]byte("ab"), true)
	same, _ := ParseRune[Rune3]([]byte("a"), true)
	require.Equal(t, -1, CompareRunes(runeSlots(&short), runeSlots(&long)))
	require.Equal(t, 1, CompareRunes(runeSlots(&long), runeSlots(&short)))
	require.Zero(t, CompareRunes(runeSlots(&short), runeSlots(&same)))
	require.Zero(t, rawCompareRunes(EncodeFixed(short), EncodeFixed(same), 0, 0))
	require.Equal(t, -1, rawCompareRunes(EncodeFixed(short), EncodeFixed(long), 0, 0))

	for _, s := range []string{"", "a", "ab", "a中", "a中😀"} {
		r, err := ParseRune[Rune4]([]byte(s), true)
		require.NoError(t, err)
		require.Equal(t, s, r.String())
	}
	r1, _ := ParseRune[Rune1]([]byte("é"), false)
	r2, _ := ParseRune[Rune2]([]byte("é "), false)
	r3, _ := ParseRune[Rune3]([]byte("a"), false)
	require.Equal(t, "é", r1.String())
	require.Equal(t, "é", r2.String())
	require.Equal(t, "a", r3.String())
}

func TestRuneValueText(t *testing.T) {
	for _, oid := range runeOids {
		x := int32(oid.RuneLen())
		for _, varchar := range []bool{false, true} {
			typ, _ := NewRuneType(x, varchar, CharsetUTF8)
			for _, s := range runeSamples() {
				v, err := ParseValue(typ, s, time.UTC)
				require.NoError(t, err)
				want := s
				if !varchar {
					want = string(bytes.TrimRight([]byte(s), " "))
				}
				require.Equal(t, want, ValueText(typ, v))
				lit, err := AppendSQLLiteral(nil, typ, v, time.UTC)
				require.NoError(t, err)
				require.Equal(t, string(appendQuoted(nil, want)), string(lit))
				kind, ok := StringConversionKindForType(oid)
				require.True(t, ok)
				require.Equal(t, StringConversionString, kind)
			}
			_, err := ParseValue(typ, "abcde", time.UTC)
			require.Error(t, err)
		}
	}
	// a parse function from the generic entry point
	typ, _ := NewRuneType(2, true, CharsetUTF8)
	parse, err := ParseFunc[Rune2](typ, TextParseOptions{})
	require.NoError(t, err)
	v, err := parse("ab")
	require.NoError(t, err)
	require.Equal(t, Rune2{'a', 'b'}, v)
	empty, err := parse("")
	require.NoError(t, err)
	require.Equal(t, Rune2{RuneFill, RuneFill}, empty)
	require.Equal(t, []byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, AppendEmptyRune(nil, 8))
	require.Equal(t, AppendEmptyRune(nil, 8), EncodeFixed(empty), "RuneFill (-1) is stored as 0xFF bytes")
	require.Equal(t, []byte{0x61, 0, 0, 0, 0, 0, 0, 0}, EncodeFixed(Rune2{'a', 0}), "'a' NUL")
	// the all-zero value is two NULs, not the empty string
	require.Equal(t, "\x00\x00", string(RuneToBytes(nil, Rune2{})))
	require.True(t, slices.Contains(AllOids(), T_rune2))
}

// TestRuneRawUTF8: the UTF-8 text read from a value's raw bytes, or from
// the value itself, is its text, for every RuneX.
func TestRuneRawUTF8(t *testing.T) {
	for _, oid := range runeOids {
		x := oid.RuneLen()
		typ, _ := NewRuneType(int32(x), true, CharsetUTF8)
		for _, s := range runeSamples() {
			if utf8.RuneCountInString(s) > x {
				continue
			}
			v, err := ParseValue(typ, s, nil)
			require.NoError(t, err)
			require.Equal(t, s, string(AppendRawRuneUTF8([]byte("p"), EncodeValue(v, oid))[1:]))
			got, ok := AppendRuneValueUTF8(nil, v)
			require.True(t, ok)
			require.Equal(t, s, string(got))
		}
	}
	_, ok := AppendRuneValueUTF8(nil, "a")
	require.False(t, ok)
}

// TestRuneStorageType: CHAR(N) / VARCHAR(N), N <= 4, of a bytewise
// collation is stored as RuneN of the same kind, and is declared back as
// itself; anything else keeps its type.
func TestRuneStorageType(t *testing.T) {
	for n := int32(1); n <= MaxRuneLen+1; n++ {
		for _, oid := range []T{T_char, T_varchar} {
			for _, charset := range []uint8{CharsetLegacy, CharsetUTF8MB4Bin, CharsetUTF8, CharsetBinary,
				CharsetUTF8MB4UnicodeCI, CharsetUTF8MB3UnicodeCI} {
				str := New(oid, n, 0)
				str.Charset = charset
				if IsUnicodeCollation(charset) {
					str.CollationVersion = CollationVersionV1
				}
				typ, ok := str.RuneStorageType()
				bytewise := charset == CharsetLegacy || charset == CharsetUTF8MB4Bin || charset == CharsetUTF8
				require.Equal(t, n <= MaxRuneLen && bytewise, ok, "%s(%d) charset %d", oid, n, charset)
				if !ok {
					require.Equal(t, str, str.DeclaredType())
					continue
				}
				require.Equal(t, int(n), typ.Oid.RuneLen())
				require.Equal(t, oid == T_varchar, typ.IsRuneVarchar())
				require.Equal(t, str, typ.DeclaredType())
			}
		}
	}
	for _, typ := range []Type{T_text.ToType(), T_int32.ToType(), New(T_binary, 2, 0)} {
		_, ok := typ.RuneStorageType()
		require.False(t, ok)
		require.Equal(t, typ, typ.DeclaredType())
	}
}

// TestPackerEncodeRawRune: a RuneX key packs exactly as its text.
func TestPackerEncodeRawRune(t *testing.T) {
	for _, oid := range runeOids {
		typ, _ := NewRuneType(int32(oid.RuneLen()), true, CharsetUTF8)
		for _, s := range runeSamples() {
			if utf8.RuneCountInString(s) > oid.RuneLen() {
				continue
			}
			v, err := ParseValue(typ, s, nil)
			require.NoError(t, err)
			got, want := NewPacker(), NewPacker()
			got.EncodeRawRune(EncodeValue(v, oid))
			want.EncodeStringType([]byte(s))
			require.Equal(t, want.Bytes(), got.Bytes(), "%q", s)
			got.Close()
			want.Close()
		}
	}
}
