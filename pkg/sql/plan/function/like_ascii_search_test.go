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
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// The searcher must find exactly what bytes.Index finds after the fold the
// byte paths apply. The alphabet puts letters next to the bytes that differ
// from a letter only in bit 0x20 ('@' and '`', '[' and '{'), so a wrong mask
// shows up as a false match.
func TestASCIISegmentIndexMatchesFoldedIndex(t *testing.T) {
	const alphabet = "aAbBsSzZ@`[{_ 09^~"
	upper := func(b []byte) []byte {
		out, _ := appendASCIICaseFold(nil, b, 'a')
		return out
	}
	r := rand.New(rand.NewSource(42))
	random := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = alphabet[r.Intn(len(alphabet))]
		}
		return b
	}
	for iter := 0; iter < 200000; iter++ {
		row := random(r.Intn(48))
		var needle []byte
		if len(row) > 0 && r.Intn(2) == 0 {
			// Often a real substring, so matches are frequent.
			from := r.Intn(len(row))
			needle = append(needle, row[from:from+r.Intn(len(row)-from)+1]...)
			if r.Intn(2) == 0 {
				needle = random(len(needle)) // same length, likely a near miss
			}
		} else {
			needle = random(r.Intn(13))
		}
		for _, caseless := range []bool{false, true} {
			folded := needle
			if caseless {
				folded = upper(needle)
			}
			s, ok := newASCIISegment(folded, caseless)
			require.True(t, ok)
			want := bytes.Index(row, needle)
			if caseless {
				want = bytes.Index(upper(row), folded)
			}
			require.Equal(t, want, s.index(row), "row %q needle %q caseless %v", row, needle, caseless)
		}
	}
}

func TestASCIISegmentRejectsNonASCII(t *testing.T) {
	_, ok := newASCIISegment([]byte("SPÉCIAL"), true)
	require.False(t, ok)
	_, ok = asciiSegments([][]byte{[]byte("A"), []byte("\xff")}, likeFoldGeneralCI)
	require.False(t, ok)
	_, ok = asciiSegments([][]byte{[]byte("A")}, likeFoldUnicodeCI)
	require.False(t, ok, "the unicode_ci weight matcher owns its patterns")
	require.True(t, isASCII([]byte(strings.Repeat("special requests ", 3))))
	require.False(t, isASCII([]byte(strings.Repeat("a", 17)+"é")))
	require.False(t, isASCII([]byte("é")))
}

// LIKE through the vector entry point, against the regexp matcher, on rows
// that take the ASCII searcher and rows that fall back to the fold: non-ASCII
// rows still match by their general_ci weights (é = E, ſ = S).
func TestLikeASCIISearchAgainstRegexp(t *testing.T) {
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	values := []string{
		"", "s", "special", "SPECIAL", "sPeCiAl requests", "specia", "pecial",
		"carefully final deposits detect slyly special requests",
		"carefully final deposits detect slyly special reques",
		"requests special", "special requests special", "specialrequests",
		"@pecial", "`pecial", "[x{", "{x[", "s@s`s", "xxxxxxxxxxxxxxxxspecialrequests",
		"Spécial requests", "special requêsts", "ſpecial requests", "\xffspecial requests",
		strings.Repeat("s", 40) + "special" + strings.Repeat("r", 40) + "requests",
	}
	generalCI := types.NewWithCharset(types.T_varchar, 256, 0, types.CharsetUTF8)
	for _, pattern := range []string{
		"%special%", "%SPECIAL%", "%special%requests%", "%requests%special%",
		"%s%", "%@%", "%`%", "%[x{%", "%{x[%", "%s@s`%", "%pecial%requests%",
		"%special%%requests%", "%ſpecial%",
	} {
		for _, tc := range []struct {
			name string
			fold likeFoldMode
			fn   func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error
		}{
			{"LIKE general_ci", likeFoldGeneralCI, op.likeFn},
			{"ILIKE", likeFoldILike, op.iLikeFn},
		} {
			want := make([]bool, len(values))
			for row, value := range values {
				var err error
				want[row], err = op.regMap.regularMatchForLikeOpWithEscape(
					[]byte(pattern), []byte(value), DefaultEscapeChar, true, tc.fold)
				require.NoError(t, err)
			}
			tcc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(generalCI, values, nil),
				NewFunctionTestConstInput(generalCI, []string{pattern}, nil),
			}, NewFunctionTestResult(types.T_bool.ToType(), false, want, nil), tc.fn)
			ok, info := tcc.Run()
			tcc.Free()
			require.True(t, ok, "%s %q: %s", tc.name, pattern, info)
		}
	}
}

func BenchmarkLikeQ13Comment(b *testing.B) {
	// TPC-H o_comment-like rows: mostly misses, frequent 's'.
	rows := []string{
		"furiously special foxes haggle furiously blithely ironic deposits",
		"slyly final packages sleep. carefully express requests nag",
		"special pinto beans use quickly furiously regular requests. quickly",
		"silent deposits sleep slyly. bold, silent sheaves wake",
	}
	for _, mode := range []struct {
		name string
		fold likeFoldMode
	}{{"ascii", likeFoldGeneralCI}} {
		b.Run(mode.name, func(b *testing.B) {
			segments, ok := asciiSegments([][]byte{[]byte("SPECIAL"), []byte("REQUESTS")}, mode.fold)
			require.True(b, ok)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				row := []byte(rows[i&3])
				if isASCII(row) {
					_ = matchASCIISegments(row, segments)
				}
			}
		})
	}
	b.Run("fold+index", func(b *testing.B) {
		fold := likeRowFolder(likeFoldGeneralCI)
		subpats := [][]byte{[]byte("SPECIAL"), []byte("REQUESTS")}
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			v := fold([]byte(rows[i&3]))
			for _, sp := range subpats {
				at := bytes.Index(v, sp)
				if at < 0 {
					break
				}
				v = v[at+len(sp):]
			}
		}
	})
}
