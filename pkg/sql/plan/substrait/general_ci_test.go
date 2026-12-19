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

package substrait

import (
	"context"
	"hash/fnv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/stretchr/testify/require"
)

// Sirius generated its weight table from MO's and pins the same digest; a
// change to MO's table must regenerate Sirius's (src/collation/general_ci.hpp).
func TestGeneralCIWeightDigestMatchesSirius(t *testing.T) {
	h := fnv.New64a()
	for r := rune(0); r <= 0xFFFF; r++ {
		w := collation.GeneralCIWeightRune(r)
		_, _ = h.Write([]byte{byte(w), byte(w >> 8)})
	}
	require.Equal(t, generalCIWeightDigest, h.Sum64())
}

// engineLike is the engine's LIKE: no escape character, '_' one UTF-8
// character, '%' any run of characters.
func engineLike(value, pattern string) bool {
	if pattern == "" {
		return value == ""
	}
	r, size := utf8.DecodeRuneInString(pattern)
	switch r {
	case '%':
		for i := 0; ; {
			if engineLike(value[i:], pattern[1:]) {
				return true
			}
			if i == len(value) {
				return false
			}
			_, n := utf8.DecodeRuneInString(value[i:])
			i += n
		}
	case '_':
		if value == "" {
			return false
		}
		_, n := utf8.DecodeRuneInString(value)
		return engineLike(value[n:], pattern[1:])
	default:
		return strings.HasPrefix(value, pattern[:size]) && engineLike(value[size:], pattern[size:])
	}
}

// The engine's LIKE of the folded value against the rewritten pattern must be
// MO's utf8mb4_general_ci LIKE, whose per-character matcher is the oracle.
func TestSiriusLikePatternMatchesGeneralCILike(t *testing.T) {
	ctx := context.Background()
	values := []string{"", "a", "A", "ab", "AB", "aB c", "é", "E", "eté", "ETE", "a%b", "a_b", "a\\b", "100%",
		"\xff", "a\xffb", "\xe2\x82", "😀", "\xef\xbf\xbd", "a\nb", "Customer#000000001", "customer#9"}
	patterns := []string{"", "%", "_", "a", "A%", "%b", "a_b", "_B%", "%É%", "e_e", "a\\%b", "a\\_b", "a\\\\b",
		"100\\%", "a\\b", "ab\\", "\\", "%\xff%", "a\xffb", "_\xff_", "😀", "\xef\xbf\xbd", "a%%b", "%\n%",
		"customer#%", "CUSTOMER#0%", "%#9"}
	for _, pattern := range patterns {
		rewritten, ok := siriusLikePattern(pattern, true)
		tokens, err := collation.TokenizeLikePattern(ctx, []byte(pattern), '\\', true, collation.GeneralCICharWeight)
		require.NoError(t, err)
		if !ok {
			// Only an escaped wildcard has no engine equivalent.
			require.True(t, strings.Contains(pattern, `\%`) || strings.Contains(pattern, `\_`), pattern)
			continue
		}
		for _, value := range values {
			want, err := collation.MatchLikePattern(ctx, tokens, []byte(value), collation.GeneralCICharWeight)
			require.NoError(t, err)
			folded := string(collation.AppendGeneralCIFold(nil, []byte(value)))
			require.Equal(t, want, engineLike(folded, rewritten), "value %q pattern %q rewritten %q", value, pattern, rewritten)
		}
	}
}

// Over bytewise text the pattern only loses MO's escapes.
func TestSiriusLikePatternBytewise(t *testing.T) {
	for _, tc := range []struct {
		pattern, want string
		ok            bool
	}{
		{"Customer#%", "Customer#%", true},
		{"%BRASS", "%BRASS", true},
		{`a\b`, "ab", true},
		{`50\\`, `50\`, true},
		{`ends\`, `ends\`, true},
		{`100\%`, "", false},
		{`a\_b`, "", false},
		{"\xffa%", "\xffa%", true},
	} {
		got, ok := siriusLikePattern(tc.pattern, false)
		require.Equal(t, tc.ok, ok, tc.pattern)
		require.Equal(t, tc.want, got, tc.pattern)
	}
}
