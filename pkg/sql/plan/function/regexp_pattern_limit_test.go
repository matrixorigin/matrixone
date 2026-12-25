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
	"testing"

	"github.com/stretchr/testify/require"
)

func Test_BuiltIn_Regexp2SmallLimitBoundaries(t *testing.T) {
	// 1. Wide-multiline anchor rewrite exact boundary (unguarded non-initial caret):
	// prefix "(?m)" (4) + "(?=a)" (5) + "a" (1) + wideCaret (52) = 62 bytes.
	t.Run("anchor_rewrite_exact_boundary", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		_, _, err := op.regMap.compilePredicateMatcherWithLimit("(?=a)a^", "m", 61)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, op.regMap.extended)

		_, ext, err := op.regMap.compilePredicateMatcherWithLimit("(?=a)a^", "m", 62)
		require.NoError(t, err)
		require.NotNil(t, ext)
		require.Len(t, op.regMap.extended, 1)
	})

	// 2. Wide-multiline anchor rewrite WITH CRLF start guard:
	// prefix "(?m)" (4) + guard "(?!(?<=\r)(?=\n))" (17) + "(?=b)" (5) + wideCaret (52) + "b" (1) = 79 bytes.
	t.Run("crlf_guarded_exact_boundary", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		_, _, err := op.regMap.compilePredicateMatcherWithLimit("(?=b)^b", "m", 78)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, op.regMap.extended)

		// Tiny budget smaller than prefix + guard fails before allocation.
		_, _, err = op.regMap.compilePredicateMatcherWithLimit("(?=b)^b", "m", 10)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, op.regMap.extended)

		_, ext, err := op.regMap.compilePredicateMatcherWithLimit("(?=b)^b", "m", 79)
		require.NoError(t, err)
		require.NotNil(t, ext)
		require.Len(t, op.regMap.extended, 1)
	})

	// 3. Quote translation \Q...\E expansion exact boundary:
	// "(?=a)" (5) + 5 escaped dots (10) = 15 bytes (raw length = 14).
	t.Run("quote_translation_exact_boundary", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		_, _, err := op.regMap.compilePredicateMatcherWithLimit(`(?=a)\Q.....\E`, "", 14)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, op.regMap.extended)

		_, ext, err := op.regMap.compilePredicateMatcherWithLimit(`(?=a)\Q.....\E`, "", 15)
		require.NoError(t, err)
		require.NotNil(t, ext)
		require.Len(t, op.regMap.extended, 1)
	})

	// 4. Non-rewritten extended pattern exact boundary with flag prefix:
	// prefix "(?i)" (4) + "a(?=b)" (6) = 10 bytes.
	t.Run("non_rewritten_prefix_boundary", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		_, _, err := op.regMap.compilePredicateMatcherWithLimit("a(?=b)", "i", 9)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, op.regMap.extended)

		_, ext, err := op.regMap.compilePredicateMatcherWithLimit("a(?=b)", "i", 10)
		require.NoError(t, err)
		require.NotNil(t, ext)
		require.Len(t, op.regMap.extended, 1)
	})

	// 5. Quote pre-check when raw quote payload already exceeds remaining budget.
	t.Run("quote_raw_exceeds_remaining_budget", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		_, _, err := op.regMap.compilePredicateMatcherWithLimit(`(?=a)\Qabcdef\E`, "", 10)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, op.regMap.extended)
	})
}

func Test_BuiltIn_Regexp2LexerTokenEdgeCases(t *testing.T) {
	// Verify escape token widths outside and inside character classes.
	for _, tc := range []struct {
		pat     string
		inClass bool
		want    int
	}{
		{`\`, false, 1},
		{`\U\r^b1234`, false, 2},
		{`\U00000041`, false, 2},
		{`\U]\r^b1234`, true, 2},
		{`\x0D`, false, 4},
		{`\xZZ`, false, 2},
		{`\x{0D}`, false, 6},
		{`\x{ZZ}`, false, 2},
		{`\u000D`, false, 6},
		{`\uZZZZ`, false, 2},
		{`\cM`, false, 3},
		{`\c^`, false, 3},
		{`\c!`, false, 2},
		{`\p{Ll}`, false, 6},
		{`\pL`, false, 3},
		{`\p!`, false, 2},
		{`\k<e>`, false, 5},
		{`\k'e'`, false, 5},
		{`\k<e>`, true, 2},
		{`\015`, false, 4},
		{`\n`, false, 2},
	} {
		require.Equal(t, tc.want, regexp2EscapeTokenLen(tc.pat, 0, tc.inClass), "pat=%q inClass=%v", tc.pat, tc.inClass)
	}

	// Verify char-class boundaries matching pinned dlclark/regexp2@v1.10.0.
	require.Equal(t, 12, regexp2CharClassEnd(`[[:alpha:]$]x`, 0))
	require.Equal(t, 13, regexp2CharClassEnd(`[[:^digit:]$]x`, 0))
	require.Equal(t, 4, regexp2CharClassEnd(`[[.]x`, 0))
	require.Equal(t, 4, regexp2CharClassEnd(`[[=]x`, 0))
	require.Equal(t, 9, regexp2CharClassEnd(`[[:alpha]x`, 0))
	require.Equal(t, 9, regexp2CharClassEnd(`[a-z-[b]]x`, 0))
	require.Equal(t, 7, regexp2CharClassEnd(`[a-[b]]x`, 0))
	require.Equal(t, 8, regexp2CharClassEnd(`[\d-[0]]x`, 0))
	require.Equal(t, 11, regexp2CharClassEnd(`[\x61-\x7a]x`, 0))
	require.Equal(t, 7, regexp2CharClassEnd(`[a-z\-]x`, 0))
	require.Equal(t, 9, regexp2CharClassEnd(`[[:alpha:`, 0))
	require.Equal(t, 4, regexp2CharClassEnd(`[abc`, 0))
	require.Equal(t, 12, regexp2CharClassEnd("[a-é--[]^]]\r^b(?=1)", 0))
	require.Equal(t, 13, regexp2CharClassEnd(`[é-ÿ--[]^]]x`, 0))
	require.Equal(t, 10, regexp2CharClassEnd(`[a-é-[b]]x`, 0))
	require.Equal(t, 8, regexp2CharClassEnd(`[é-[b]]x`, 0))
	require.Equal(t, 11, regexp2CharClassEnd(`[a-é-[]^]]x`, 0))
	require.Equal(t, 16, regexp2CharClassEnd(`[a-\u00e9--[]^]]x`, 0))

	// Verify inline option header parsing edge cases.
	_, _, _, _, ok := regexp2InlineOptions("(", 0, false, false)
	require.False(t, ok)
	_, _, _, _, ok = regexp2InlineOptions("(?m", 0, false, false)
	require.False(t, ok)
	next, m, x, scoped, ok := regexp2InlineOptions("(?-m+ixs:a)", 0, true, false)
	require.True(t, ok)
	require.Equal(t, 9, next)
	require.False(t, m)
	require.True(t, x)
	require.True(t, scoped)
}
