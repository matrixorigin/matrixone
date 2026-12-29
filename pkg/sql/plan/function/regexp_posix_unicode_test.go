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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRegexpPosixUnicodeTranslation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pattern string
		want    string
	}{
		{name: "alpha", pattern: `[[:alpha:]]`, want: `[\p{L}\p{Nl}\p{Other_Alphabetic}]`},
		{name: "digit", pattern: `[[:digit:]]`, want: `[\p{Nd}]`},
		{name: "negated_digit", pattern: `[^[:digit:]]`, want: `[^\p{Nd}]`},
		{name: "inner_negated_digit", pattern: `[[:^digit:]]`, want: `[\P{Nd}]`},
		{name: "mixed", pattern: `[_[:alpha:][:digit:]]`, want: `[_\p{L}\p{Nl}\p{Other_Alphabetic}\p{Nd}]`},
		{name: "unrelated_before_alpha", pattern: `[[:space:][:alpha:]]`, want: `[[:space:]\p{L}\p{Nl}\p{Other_Alphabetic}]`},
		{name: "escaped_open", pattern: `[\[:alpha:]]`, want: `[\[:alpha:]]`},
		{name: "quoted_literal", pattern: `\Q[[:alpha:]]\E`, want: `\[\[:alpha:\]\]`},
		{name: "unrelated_class", pattern: `[[:alnum:]]`, want: `[[:alnum:]]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := translateRegexp2Pattern(tc.pattern, false)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	// Byte-oriented patterns retain their existing ASCII classes and must not
	// acquire Unicode property escapes, which the binary grammar rejects.
	got, err := translateRegexp2Pattern(`[[:alpha:]][:digit:]`, true)
	require.NoError(t, err)
	require.Equal(t, `[[:alpha:]][:digit:]`, got)
}

func TestRegexpPosixUnicodeMatch(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name      string
		pattern   string
		subject   string
		matchType string
		binary    bool
		want      bool
	}{
		{name: "ascii_alpha", pattern: `^[[:alpha:]]$`, subject: "e", want: true},
		{name: "ascii_digit", pattern: `^[[:digit:]]$`, subject: "1", want: true},
		{name: "unicode_alpha", pattern: `^[[:alpha:]]$`, subject: "é", want: true},
		{name: "unicode_digit", pattern: `^[[:digit:]]$`, subject: "١", want: true},
		{name: "alpha_rejects_ascii_digit", pattern: `^[[:alpha:]]$`, subject: "1", want: false},
		{name: "alpha_rejects_unicode_digit", pattern: `^[[:alpha:]]$`, subject: "١", want: false},
		{name: "digit_rejects_ascii_alpha", pattern: `^[[:digit:]]$`, subject: "e", want: false},
		{name: "digit_rejects_unicode_alpha", pattern: `^[[:digit:]]$`, subject: "é", want: false},
		{name: "digit_rejects_non_decimal_number", pattern: `^[[:digit:]]$`, subject: "²", want: false},
		{name: "explicit_letter_property", pattern: `^\p{L}$`, subject: "é", want: true},
		{name: "explicit_decimal_property", pattern: `^\p{Nd}$`, subject: "١", want: true},
		{name: "explicit_number_property_control", pattern: `^\p{N}$`, subject: "²", want: true},
		{name: "mixed", pattern: `^[[:alpha:]][[:digit:]]$`, subject: "é١", want: true},
		{name: "mixed_ascii", pattern: `^[[:alpha:]][[:digit:]]$`, subject: "e1", want: true},
		{name: "mixed_rejects_extra", pattern: `^[[:alpha:]][[:digit:]]$`, subject: "é١x", want: false},
		{name: "outer_negated_alpha", pattern: `^[^[:alpha:]]+$`, subject: "١1", want: true},
		{name: "outer_negated_alpha_rejects", pattern: `^[^[:alpha:]]+$`, subject: "é1", want: false},
		{name: "inner_negated_digit", pattern: `^[[:^digit:]]+$`, subject: "ée", want: true},
		{name: "inner_negated_digit_rejects", pattern: `^[[:^digit:]]+$`, subject: "é١", want: false},
		{name: "class_with_literal", pattern: `^[_[:alpha:]]+$`, subject: "_é", want: true},
		{name: "quoted_literal", pattern: `^\Q[[:alpha:]]\E$`, subject: "[[:alpha:]]", want: true},
		{name: "quoted_literal_not_class", pattern: `^\Q[[:alpha:]]\E$`, subject: "é", want: false},
		{name: "case_flag", pattern: `^[[:alpha:]]$`, subject: "É", matchType: "i", want: true},
		{name: "binary_alpha_high_bytes", pattern: `^[[:alpha:]]+$`, subject: "é", binary: true, want: false},
		{name: "binary_digit_high_bytes", pattern: `^[[:digit:]]+$`, subject: "١", binary: true, want: false},
		{name: "binary_alpha_ascii", pattern: `^[[:alpha:]]+$`, subject: "e", binary: true, want: true},
		{name: "binary_digit_ascii", pattern: `^[[:digit:]]+$`, subject: "1", binary: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	// Repeating on one regexpSet exercises the existing pattern/match-type/
	// binary cache keys rather than recreating a matcher for each assertion.
	require.Contains(t, rs.mp, regexpCacheKey{pattern: `^[[:alpha:]]$`})
	require.Contains(t, rs.mp, regexpCacheKey{pattern: `^[[:alpha:]]$`, matchType: "i"})
}

func TestRegexpPosixUnicodeOperationsAndErrors(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap

	matched, got, err := rs.regularSubstrWithMatchType(`[[:alpha:]]+`, "12é١", 1, 1, false, "")
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "é", got)

	at, err := rs.regularInstrWithMatchType(`[[:digit:]]+`, "é١x", 1, 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, int64(2), at)
	at, err = rs.regularInstrWithMatchType(`[[:digit:]]+`, "é١x", 1, 1, 1, false, "")
	require.NoError(t, err)
	require.Equal(t, int64(3), at)

	replaced, err := rs.regularReplaceWithMatchType(`[[:alpha:]]|[[:digit:]]`, "é1١", "X", 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, "XXX", replaced)

	for _, pattern := range []string{`[[:alpha:]`, `[[:digit:]`, `[[:unknown:]]`, `[[:alpha:]]\`, `^[[:unknown:][:alpha:]]$`, `^[[:space:][:alpha:]$`, `^[[:unknown[:alpha:]]$`} {
		t.Run(pattern, func(t *testing.T) {
			_, err := rs.regularMatchWithMode(pattern, "é", false)
			require.Error(t, err)
		})
	}
}

func TestRegexpPosixUnicodeMixedClasses(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool

		want bool
	}{
		{name: "space_then_alpha", pattern: `^[[:space:][:alpha:]]$`, subject: "é", want: true},
		{name: "alpha_then_space", pattern: `^[[:alpha:][:space:]]$`, subject: "é", want: true},
		{name: "punct_then_digit", pattern: `^[[:punct:][:digit:]]$`, subject: "١", want: true},
		{name: "digit_then_punct", pattern: `^[[:digit:][:punct:]]$`, subject: "١", want: true},
		{name: "outer_negated_space_alpha", pattern: `^[^[:space:][:alpha:]]$`, subject: "é", want: false},
		{name: "outer_negated_punct_digit", pattern: `^[^[:punct:][:digit:]]$`, subject: "١", want: false},
		{name: "space_control", pattern: `^[[:space:][:alpha:]]$`, subject: " ", want: true},
		{name: "punct_control", pattern: `^[[:punct:][:digit:]]$`, subject: "!", want: true},
		{name: "leading_literal_bracket_alpha", pattern: `^[][:space:][:alpha:]]$`, subject: "é", want: true},
		{name: "leading_literal_bracket", pattern: `^[][:space:][:alpha:]]$`, subject: "]", want: true},
		{name: "leading_literal_bracket_reversed", pattern: `^[][:alpha:][:space:]]$`, subject: "é", want: true},
		{name: "quoted_mixed_literal", pattern: `^\Q[[:space:][:alpha:]]\E$`, subject: "[[:space:][:alpha:]]", want: true},
		{name: "quoted_mixed_not_class", pattern: `^\Q[[:space:][:alpha:]]\E$`, subject: "é", want: false},
		{name: "escaped_literal", pattern: `^\[\[:space:]\[:alpha:\]\]$`, subject: "[[:space:][:alpha:]]", want: true},
		{name: "escaped_literal_not_class", pattern: `^\[\[:space:]\[:alpha:\]\]$`, subject: "é", want: false},
		{name: "non_target_space", pattern: `^[[:space:]]$`, subject: "é", want: false},
		{name: "non_target_punct", pattern: `^[[:punct:]]$`, subject: "١", want: false},
		{name: "binary_space_alpha_high_bytes", pattern: `^[[:space:][:alpha:]]$`, subject: "é", binary: true, want: false},
		{name: "binary_punct_digit_high_bytes", pattern: `^[[:punct:][:digit:]]$`, subject: "١", binary: true, want: false},
		{name: "binary_space_control", pattern: `^[[:space:][:alpha:]]$`, subject: " ", binary: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	// An unknown token must not hide a later target from routing, but the
	// compiler still rejects the unknown class.

	_, err := rs.regularMatchWithMode(`^[[:unknown:][:alpha:]]$`, "é", false)
	require.Error(t, err)
}

func TestRegexpPosixUnicodeAlphabetic(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		want    bool
	}{
		{name: "ordinary_letter", pattern: `^[[:alpha:]]$`, subject: "é", want: true},
		{name: "ascii_letter", pattern: `^[[:alpha:]]$`, subject: "e", want: true},
		{name: "letter_number", pattern: `^[[:alpha:]]$`, subject: "Ⅰ", want: true},
		{name: "letter_number_explicit_property", pattern: `^\p{Nl}$`, subject: "Ⅰ", want: true},
		{name: "letter_number_is_not_decimal", pattern: `^[[:digit:]]$`, subject: "Ⅰ", want: false},
		{name: "letter_number_outer_negation", pattern: `^[^[:alpha:]]$`, subject: "Ⅰ", want: false},
		{name: "letter_number_inner_negation", pattern: `^[[:^alpha:]]$`, subject: "Ⅰ", want: false},
		{name: "other_alphabetic_greek", pattern: `^[[:alpha:]]$`, subject: "\u0345", want: true},
		{name: "other_alphabetic_greek_explicit_property", pattern: `^\p{Other_Alphabetic}(?=)$`, subject: "\u0345", want: true},
		{name: "other_alphabetic_greek_case_sensitive_letter_control", pattern: `^\p{L}$`, subject: "\u0345", want: false},
		{name: "other_alphabetic_greek_inner_negation", pattern: `^[[:^alpha:]]$`, subject: "\u0345", want: false},
		{name: "other_alphabetic_hebrew", pattern: `^[[:alpha:]]$`, subject: "\u05b0", want: true},
		{name: "other_alphabetic_hebrew_outer_negation", pattern: `^[^[:alpha:]]$`, subject: "\u05b0", want: false},
		{name: "non_alphabetic_mark", pattern: `^[[:alpha:]]$`, subject: "\u0300", want: false},
		{name: "non_alphabetic_mark_explicit_property", pattern: `^\p{M}$`, subject: "\u0300", want: true},
		{name: "non_alphabetic_mark_outer_negation", pattern: `^[^[:alpha:]]$`, subject: "\u0300", want: true},
		{name: "non_alphabetic_mark_inner_negation", pattern: `^[[:^alpha:]]$`, subject: "\u0300", want: true},
		{name: "decimal_alpha", pattern: `^[[:alpha:]]$`, subject: "١", want: false},
		{name: "decimal_digit", pattern: `^[[:digit:]]$`, subject: "١", want: true},
		{name: "decimal_outer_negation", pattern: `^[^[:alpha:]]$`, subject: "١", want: true},
		{name: "decimal_inner_negation", pattern: `^[[:^alpha:]]$`, subject: "١", want: true},
		{name: "mixed_inner_negation_letter_number", pattern: `^[x[:^alpha:]]$`, subject: "Ⅰ", want: false},
		{name: "mixed_inner_negation_other_alphabetic", pattern: `^[x[:^alpha:]]$`, subject: "\u0345", want: false},
		{name: "mixed_inner_negation_mark", pattern: `^[x[:^alpha:]]$`, subject: "\u0300", want: true},
		{name: "mixed_inner_negation_decimal", pattern: `^[x[:^alpha:]]$`, subject: "١", want: true},
		{name: "mixed_inner_negation_literal", pattern: `^[x[:^alpha:]]$`, subject: "x", want: true},
		{name: "mixed_inner_negation_letter", pattern: `^[x[:^alpha:]]$`, subject: "é", want: false},
		{name: "outer_negated_mixed_letter", pattern: `^[^x[:^alpha:]]$`, subject: "é", want: true},
		{name: "outer_negated_mixed_letter_number", pattern: `^[^x[:^alpha:]]$`, subject: "Ⅰ", want: true},
		{name: "outer_negated_mixed_other_alphabetic", pattern: `^[^x[:^alpha:]]$`, subject: "\u05b0", want: true},
		{name: "outer_negated_mixed_literal", pattern: `^[^x[:^alpha:]]$`, subject: "x", want: false},
		{name: "outer_negated_mixed_mark", pattern: `^[^x[:^alpha:]]$`, subject: "\u0300", want: false},
		{name: "outer_negated_mixed_decimal", pattern: `^[^x[:^alpha:]]$`, subject: "١", want: false},
		{name: "inner_negation_with_digit_letter", pattern: `^[[:^alpha:][:digit:]]$`, subject: "é", want: false},
		{name: "inner_negation_with_digit_letter_number", pattern: `^[[:^alpha:][:digit:]]$`, subject: "Ⅰ", want: false},
		{name: "inner_negation_with_digit_mark", pattern: `^[[:^alpha:][:digit:]]$`, subject: "\u0300", want: true},
		{name: "inner_negation_with_digit_decimal", pattern: `^[[:^alpha:][:digit:]]$`, subject: "١", want: true},
		{name: "outer_negation_with_digit_letter", pattern: `^[^[:^alpha:][:digit:]]$`, subject: "é", want: true},
		{name: "outer_negation_with_digit_letter_number", pattern: `^[^[:^alpha:][:digit:]]$`, subject: "Ⅰ", want: true},
		{name: "outer_negation_with_digit_other_alphabetic", pattern: `^[^[:^alpha:][:digit:]]$`, subject: "\u0345", want: true},
		{name: "outer_negation_with_digit_mark", pattern: `^[^[:^alpha:][:digit:]]$`, subject: "\u0300", want: false},
		{name: "outer_negation_with_digit_decimal", pattern: `^[^[:^alpha:][:digit:]]$`, subject: "١", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, false, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRegexpPosixUnicodeAlphabeticMultiline(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	// Nl and Other_Alphabetic are redundant inside an alpha union. Their
	// presence must not disable the established CRLF-interior suppression for
	// this live negated class.
	for _, pattern := range []string{
		`^(?:[^[:alpha:]\p{Nl}]|\nx)`,
		`^(?:[^[:alpha:]\p{Other_Alphabetic}]|\nx)`,
	} {
		t.Run(pattern, func(t *testing.T) {
			got, err := rs.regularLikeWithMode(pattern, "a\r\nxb", "m", false)
			require.NoError(t, err)
			require.False(t, got)
		})
	}
}

func TestRegexpPosixUnicodeClassLiterals(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	escapedBracketPattern := "^[^" + `\]` + `[:alpha:]]$`
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool

		want bool
	}{
		{name: "negated_bracket_alpha_letter", pattern: `^[^][:alpha:]]$`, subject: "é", want: false},
		{name: "negated_bracket_alpha_bracket", pattern: `^[^][:alpha:]]$`, subject: "]", want: false},
		{name: "negated_bracket_alpha_digit", pattern: `^[^][:alpha:]]$`, subject: "1", want: true},
		{name: "negated_bracket_digit_unicode", pattern: `^[^][:digit:]]$`, subject: "١", want: false},
		{name: "negated_bracket_digit_letter", pattern: `^[^][:digit:]]$`, subject: "x", want: true},
		{name: "escaped_bracket_alpha_digit", pattern: escapedBracketPattern, subject: "1", want: true},
		{name: "escaped_bracket_alpha_bracket", pattern: escapedBracketPattern, subject: "]", want: false},
		{name: "escaped_bracket_alpha_letter", pattern: escapedBracketPattern, subject: "é", want: false},
		{name: "second_caret_is_literal", pattern: `^[^^]$`, subject: "1", want: true},
		{name: "second_caret_rejects_caret", pattern: `^[^^]$`, subject: "^", want: false},
		{name: "binary_negated_bracket_digit", pattern: `^[^][:alpha:]]$`, subject: "1", binary: true, want: true},
		{name: "binary_negated_bracket_bracket", pattern: `^[^][:alpha:]]$`, subject: "]", binary: true, want: false},
		{name: "binary_negated_bracket_alpha", pattern: `^[^][:alpha:]]$`, subject: "e", binary: true, want: false},
		{name: "caret_literal_x", pattern: `^[[:^alpha:]^x]$`, subject: "x", want: true},
		{name: "caret_literal_caret", pattern: `^[[:^alpha:]^x]$`, subject: "^", want: true},
		{name: "caret_literal_digit", pattern: `^[[:^alpha:]^x]$`, subject: "1", want: true},
		{name: "caret_literal_rejects_y", pattern: `^[[:^alpha:]^x]$`, subject: "y", want: false},
		{name: "caret_literal_rejects_other_alpha", pattern: `^[[:^alpha:]^x]$`, subject: "é", want: false},
		{name: "outer_caret_rejects_x", pattern: `^[^[:^alpha:]^x]$`, subject: "x", want: false},
		{name: "outer_caret_rejects_caret", pattern: `^[^[:^alpha:]^x]$`, subject: "^", want: false},
		{name: "outer_caret_rejects_digit", pattern: `^[^[:^alpha:]^x]$`, subject: "1", want: false},
		{name: "outer_caret_accepts_y", pattern: `^[^[:^alpha:]^x]$`, subject: "y", want: true},
		{name: "outer_caret_accepts_other_alpha", pattern: `^[^[:^alpha:]^x]$`, subject: "é", want: true},
		{name: "repeated_caret_and_digit", pattern: `^(?:[[:^alpha:]^x])+$`, subject: "x^1", want: true},
		{name: "repeated_caret_rejects_other_alpha", pattern: `^(?:[[:^alpha:]^x])+$`, subject: "xy", want: false},
		{name: "existing_range_y", pattern: `^[[:^alpha:]a-z]$`, subject: "y", want: true},
		{name: "existing_range_rejects_other_alpha", pattern: `^[[:^alpha:]a-z]$`, subject: "é", want: false},
		{name: "existing_range_digit", pattern: `^[[:^alpha:]a-z]$`, subject: "1", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	// The hyphen cannot form a range with a POSIX token. Removing that token
	// must not turn the original syntax error into a valid a-z range.
	_, err := rs.regularMatchWithPureMatchType(`^[a-[:^alpha:]z]$`, "1", false, "")
	require.Error(t, err)
}

func TestRegexpPosixUnicodeOrdinaryClassMembers(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool

		want bool
	}{
		{name: "dot_digit", pattern: `^[[.a][[:digit:]]$`, subject: ".١", want: true},
		{name: "reordered_dot_digit", pattern: `^[.a[][[:digit:]]$`, subject: ".١", want: true},
		{name: "dot_digit_rejects_first_member", pattern: `^[[.a][[:digit:]]$`, subject: "x١", want: false},
		{name: "dot_digit_rejects_alpha", pattern: `^[[.a][[:digit:]]$`, subject: ".é", want: false},
		{name: "equals_digit", pattern: `^[[=a][[:digit:]]$`, subject: "=١", want: true},
		{name: "reordered_equals_digit", pattern: `^[=a[][[:digit:]]$`, subject: "=١", want: true},
		{name: "dot_lookahead", pattern: `^[[.a](?=x)x$`, subject: ".x", want: true},
		{name: "equals_lookahead", pattern: `^[[=a](?=x)x$`, subject: "=x", want: true},
		{name: "negated_dot_digit", pattern: `^[^[.a][[:digit:]]$`, subject: "x١", want: true},
		{name: "negated_dot_rejects_member", pattern: `^[^[.a][[:digit:]]$`, subject: ".١", want: false},
		{name: "multiple_classes", pattern: `^[[.a][=b][[:alpha:]][[:digit:]]$`, subject: ".bé١", want: true},
		{name: "multiple_classes_rejects_extra", pattern: `^[[.a][=b][[:alpha:]][[:digit:]]$`, subject: ".bxé١", want: false},
		{name: "repeated_ordinary_openers", pattern: `^[[.[.[=a][[:digit:]]$`, subject: ".١", want: true},
		{name: "escaped_open", pattern: `^[\[.a][[:digit:]]$`, subject: "[١", want: true},
		{name: "quoted_literal", pattern: `^\Q[[.a]\E[[:digit:]]$`, subject: "[[.a]١", want: true},
		{name: "binary_dot_ascii", pattern: `^[[.a][[:digit:]]$`, subject: ".1", binary: true, want: true},
		{name: "binary_dot_unicode", pattern: `^[[.a][[:digit:]]$`, subject: ".١", binary: true, want: false},
		{name: "binary_equals_ascii", pattern: `^[[=a][[:digit:]]$`, subject: "=1", binary: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, pattern := range []string{`^[[.a][[:digit:]]$`, `^[[=a][[:digit:]]$`} {
		end, closed := regexpCharClassEndWithStatus(pattern, 1)
		require.True(t, closed)
		require.Equal(t, len(`^[[.a]`), end)
	}
	translated, err := translateRegexp2Pattern(`^[[.a][[:digit:]]$`, false)
	require.NoError(t, err)
	require.Equal(t, `^[[.a][\p{Nd}]$`, translated)

	for _, pattern := range []string{`^[[.a][[:digit:]$`, `^[[=a][[:digit:]$`, `^[[.a][[:unknown:]]$`} {
		t.Run("malformed"+pattern, func(t *testing.T) {
			_, err := rs.regularMatchWithPureMatchType(pattern, ".1", false, "")
			require.Error(t, err)
		})
	}
}

func TestRegexpPosixUnicodeUngreedy(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool

		want string
	}{
		{name: "ordinary_greedy", pattern: `[[:digit:]]+`, subject: "123", want: "123"},
		{name: "global_ungreedy", pattern: `(?U)[[:digit:]]+`, subject: "123", want: "1"},
		{name: "ascii_class_control", pattern: `(?U)[0-9]+`, subject: "123", want: "1"},
		{name: "ungreedy_lazy_suffix", pattern: `(?U)[[:digit:]]+?`, subject: "123", want: "123"},
		{name: "scoped_ungreedy", pattern: `(?U:[[:digit:]]+)`, subject: "123", want: "1"},
		{name: "scoped_lazy_suffix", pattern: `(?U:[[:digit:]]+?)`, subject: "123", want: "123"},
		{name: "global_disabled", pattern: `(?U)(?-U)[[:digit:]]+`, subject: "123", want: "123"},
		{name: "scoped_disabled", pattern: `(?U:(?-U:[[:digit:]]+))`, subject: "123", want: "123"},
		{name: "nested_reenabled", pattern: `(?-U:(?U:[[:digit:]]+))`, subject: "123", want: "1"},
		{name: "mixed_flags_alpha", pattern: `(?iU)[[:alpha:]]+`, subject: "éÉ", want: "é"},
		{name: "mixed_flags_disabled", pattern: `(?iU)(?-U)[[:alpha:]]+`, subject: "éÉ", want: "éÉ"},
		{name: "bounded_ungreedy", pattern: `(?U)[[:digit:]]{2,3}`, subject: "1234", want: "12"},
		{name: "bounded_lazy_suffix", pattern: `(?U)[[:digit:]]{2,3}?`, subject: "1234", want: "123"},
		{name: "exact_bounded", pattern: `(?U)[[:digit:]]{2}`, subject: "1234", want: "12"},
		{name: "unicode_digit", pattern: `(?U)[[:digit:]]+`, subject: "١٢٣", want: "١"},
		{name: "unicode_alpha", pattern: `(?U)[[:alpha:]]+`, subject: "éÉ", want: "é"},
		{name: "negated_digit", pattern: `(?U)[^[:digit:]]+`, subject: "abc", want: "a"},
		{name: "free_spacing_combination", pattern: `(?Ux)[[:digit:]]+`, subject: "123", want: "1"},
		{name: "disable_preserves_case_flag", pattern: `(?i-U)[[:alpha:]]+`, subject: "éÉ", want: "éÉ"},
		{name: "binary_ungreedy", pattern: `(?U)[[:digit:]]+`, subject: "123", binary: true, want: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			matched, got, err := rs.regularSubstrWithMatchType(tc.pattern, tc.subject, 1, 1, tc.binary, "")
			require.NoError(t, err)
			require.True(t, matched)
			require.Equal(t, tc.want, got)
		})
	}

	for _, tc := range []struct {
		name    string
		pattern string
		want    string
	}{
		{name: "translate_global", pattern: `(?U)[[:digit:]]+`, want: `[\p{Nd}]+?`},
		{name: "translate_lazy", pattern: `(?U)[[:digit:]]+?`, want: `[\p{Nd}]+`},
		{name: "translate_scoped", pattern: `(?U:[[:digit:]]+)`, want: `(?:[\p{Nd}]+?)`},
		{name: "translate_mixed", pattern: `(?iU)[[:alpha:]]+`, want: `(?i)[\p{L}\p{Nl}\p{Other_Alphabetic}]+?`},
		{name: "translate_disabled", pattern: `(?U)(?-U)[[:digit:]]+`, want: `[\p{Nd}]+`},
		{name: "translate_lookahead", pattern: `(?U)(?=x)[[:digit:]]+`, want: `(?=x)[\p{Nd}]+?`},
		{name: "scoped_flags_restore_together", pattern: `(?iU)(?x-U:[[:digit:]]+)[[:digit:]]+`, want: `(?i)(?x:[\p{Nd}]+)[\p{Nd}]+?`},
		{name: "translate_bounded", pattern: `(?U)[[:digit:]]{2,3}`, want: `[\p{Nd}]{2,3}?`},
		{name: "translate_disable_preserves_case", pattern: `(?i-U)[[:alpha:]]+`, want: `(?i)[\p{L}\p{Nl}\p{Other_Alphabetic}]+`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := translateRegexp2Pattern(tc.pattern, false)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, pattern := range []string{`(?U)[[:digit:]`, `(?U)[[:unknown:]]+`, `(?U)[[:digit:]]{3,2}`} {
		t.Run("invalid"+pattern, func(t *testing.T) {
			_, _, err := rs.regularSubstrWithMatchType(pattern, "123", 1, 1, false, "")
			require.Error(t, err)
		})
	}
}

func TestRegexpPosixUnicodeUngreedyOptional(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool

		want string
	}{
		{name: "optional_zero_prefix", pattern: `(?U)[[:digit:]]?x`, subject: "x", want: "x"},
		{name: "optional_consume", pattern: `(?U)[[:digit:]]?x`, subject: "1x", want: "1x"},
		{name: "optional_alnum", pattern: `(?U)[[:digit:]]?[[:alnum:]]`, subject: "1x", want: "1"},
		{name: "optional_digits", pattern: `(?U)[[:digit:]]?[[:digit:]]`, subject: "12", want: "1"},
		{name: "optional_explicit_greedy", pattern: `(?U)[[:digit:]]??[[:digit:]]`, subject: "12", want: "12"},
		{name: "optional_explicit_greedy_alnum", pattern: `(?U)[[:digit:]]??[[:alnum:]]`, subject: "1x", want: "1x"},
		{name: "optional_ordinary", pattern: `[[:digit:]]?[[:digit:]]`, subject: "12", want: "12"},
		{name: "optional_scoped", pattern: `(?U:[[:digit:]]?)[[:digit:]]`, subject: "12", want: "1"},
		{name: "optional_scoped_disabled", pattern: `(?U:(?-U:[[:digit:]]?))[[:digit:]]`, subject: "12", want: "12"},
		{name: "optional_nested_reenabled", pattern: `(?-U:(?U:[[:digit:]]?))[[:digit:]]`, subject: "12", want: "1"},
		{name: "escaped_lparen", pattern: `(?U)\(?[[:alpha:](]`, subject: "(a", want: "("},
		{name: "escaped_lparen_without_literal", pattern: `(?U)\(?[[:alpha:](]`, subject: "a", want: "a"},
		{name: "group_zero_prefix", pattern: `(?U)(?:[[:digit:]])?x`, subject: "x", want: "x"},
		{name: "group_lookahead", pattern: `(?U)(?=[[:digit:]]x)[[:digit:]]?x`, subject: "1x", want: "1x"},
		{name: "binary_optional_zero", pattern: `(?U)[[:digit:]]?x`, subject: "x", binary: true, want: "x"},
		{name: "binary_optional_consume", pattern: `(?U)[[:digit:]]?x`, subject: "1x", binary: true, want: "1x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			matched, got, err := rs.regularSubstrWithMatchType(tc.pattern, tc.subject, 1, 1, tc.binary, "")
			require.NoError(t, err)
			require.True(t, matched)
			require.Equal(t, tc.want, got)
		})
	}

	for _, tc := range []struct {
		name    string
		pattern string
		want    string
	}{
		{name: "translate_optional", pattern: `(?U)[[:digit:]]?x`, want: `[\p{Nd}]??x`},
		{name: "translate_explicit_greedy", pattern: `(?U)[[:digit:]]??[[:digit:]]`, want: `[\p{Nd}]?[\p{Nd}]`},
		{name: "translate_escaped_lparen", pattern: `(?U)\(?[[:alpha:](]`, want: `\(??[\p{L}\p{Nl}\p{Other_Alphabetic}(]`},
		{name: "translate_group", pattern: `(?U)(?=x)x?`, want: `(?=x)x??`},
		{name: "translate_scoped", pattern: `(?U:[[:digit:]]?)[[:digit:]]`, want: `(?:[\p{Nd}]??)[\p{Nd}]`},
		{name: "translate_plus_unchanged", pattern: `(?U)[[:digit:]]+`, want: `[\p{Nd}]+?`},
		{name: "translate_bounded_unchanged", pattern: `(?U)[[:digit:]]{2,3}`, want: `[\p{Nd}]{2,3}?`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := translateRegexp2Pattern(tc.pattern, false)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, pattern := range []string{`(?U)?`, `(?U)??`, `?`} {
		t.Run("invalid_leading"+pattern, func(t *testing.T) {
			_, _, err := rs.regularSubstrWithMatchType(pattern, "x", 1, 1, false, "")
			require.Error(t, err)
		})
	}
}

func TestRegexpPosixUnicodeWordBoundaryAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	const pattern = `\b[[:digit:]]$`

	for _, tc := range []struct {
		name   string
		suffix string
		want   bool
	}{
		{name: "unicode_letter_digit", suffix: "é1", want: false},
		{name: "ascii_letter_digit", suffix: "A1", want: false},
		{name: "ascii_space_digit", suffix: " 1", want: true},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(pattern, tc.suffix, false, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_large", func(t *testing.T) {
			subject := strings.Repeat("x", regexp2MaxSubjectBytes) + tc.suffix

			got, err := rs.regularMatchWithPureMatchType(pattern, subject, false, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRegexpPosixUnicodeSpaceAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap

	for _, tc := range []struct {
		name    string
		pattern string
		suffix  string
		want    bool
	}{
		{name: "ascii_space", pattern: `[[:space:]][[:digit:]]$`, suffix: " 1", want: true},
		{name: "nbsp", pattern: `[[:space:]][[:digit:]]$`, suffix: "\u00a01", want: true},
		{name: "nonspace", pattern: `[[:space:]][[:digit:]]$`, suffix: "x1", want: false},
		{name: "nel_is_not_ecma_space", pattern: `[[:space:]][[:digit:]]$`, suffix: "\u00851", want: false},
		{name: "feff_is_ecma_space", pattern: `[[:space:]][[:digit:]]$`, suffix: "\ufeff1", want: true},
		{name: "outer_negated_nbsp", pattern: `[^[:space:][:digit:]]$`, suffix: "\u00a0", want: false},
		{name: "outer_negated_ascii_space", pattern: `[^[:space:][:digit:]]$`, suffix: " ", want: false},
		{name: "outer_negated_nonspace", pattern: `[^[:space:][:digit:]]$`, suffix: "x", want: true},
		{name: "inner_negated_nbsp", pattern: `[[:^space:]][[:digit:]]$`, suffix: "\u00a01", want: false},
		{name: "inner_negated_ascii_space", pattern: `[[:^space:]][[:digit:]]$`, suffix: " 1", want: false},
		{name: "inner_negated_nonspace", pattern: `[[:^space:]][[:digit:]]$`, suffix: "x1", want: true},
		{name: "inner_negated_nel", pattern: `[[:^space:]][[:digit:]]$`, suffix: "\u00851", want: true},
		{name: "inner_negated_feff", pattern: `[[:^space:]][[:digit:]]$`, suffix: "\ufeff1", want: false},
		{name: "quoted_space_literal", pattern: `\Q[[:space:]]\E[[:digit:]]$`, suffix: "[[:space:]]1", want: true},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.suffix, false, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_large", func(t *testing.T) {
			subject := strings.Repeat("x", regexp2MaxSubjectBytes) + tc.suffix

			got, err := rs.regularMatchWithPureMatchType(tc.pattern, subject, false, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRegexpPosixUnicodeLargeSubject(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	largeDigit := strings.Repeat("x", regexp2MaxSubjectBytes) + "1"
	largeAlpha := strings.Repeat("x", regexp2MaxSubjectBytes) + "é"
	largeNonmatch := strings.Repeat("x", regexp2MaxSubjectBytes+1)

	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool
		want    bool
	}{
		{name: "digit_at_end", pattern: `[[:digit:]]$`, subject: largeDigit, want: true},
		{name: "alpha_multibyte_at_end", pattern: `[[:alpha:]]$`, subject: largeAlpha, want: true},
		{name: "digit_nonmatch", pattern: `[[:digit:]]$`, subject: largeNonmatch, want: false},
		{name: "outer_negated_digit", pattern: `^[^[:digit:]]+$`, subject: largeNonmatch, want: true},
		{name: "outer_negated_digit_nonmatch", pattern: `^[^[:digit:]]+$`, subject: largeDigit, want: false},
		{name: "mixed_inner_negated_alpha", pattern: `[x[:^alpha:]]$`, subject: largeDigit, want: true},
		{name: "mixed_inner_negated_alpha_nonmatch", pattern: `[x[:^alpha:]]$`, subject: largeAlpha, want: false},
		{name: "outer_negated_mixed_inner_alpha", pattern: `^[^x[:^alpha:]]+$`, subject: strings.Repeat("é", regexp2MaxSubjectBytes/2) + "é", want: true},
		{name: "literal_bracket", pattern: `[][:digit:]]$`, subject: strings.Repeat("x", regexp2MaxSubjectBytes) + "]", want: true},
		{name: "case_insensitive", pattern: `(?i)[[:alpha:]]$`, subject: strings.Repeat("x", regexp2MaxSubjectBytes) + "É", want: true},
		{name: "case_insensitive_inner_negation", pattern: `(?i)[x[:^alpha:]]$`, subject: largeDigit, want: true},
		{name: "case_insensitive_inner_negation_reject", pattern: `(?i)[x[:^alpha:]]$`, subject: largeAlpha, want: false},
		{name: "case_insensitive_outer_mixed", pattern: `(?i)[^x[:^alpha:]]$`, subject: largeAlpha, want: true},
		{name: "other_alphabetic_at_end", pattern: `[[:alpha:]]$`, subject: strings.Repeat("x", regexp2MaxSubjectBytes) + "\u0345", want: true},
		{name: "other_alphabetic_inner_negation", pattern: `[[:^alpha:]]$`, subject: strings.Repeat("x", regexp2MaxSubjectBytes) + "\u0345", want: false},
		{name: "non_alphabetic_mark_inner_negation", pattern: `[[:^alpha:]]$`, subject: strings.Repeat("x", regexp2MaxSubjectBytes) + "\u0300", want: true},
		{name: "escaped_bracket", pattern: `[\][:digit:]]$`, subject: strings.Repeat("x", regexp2MaxSubjectBytes) + "]", want: true},
		{name: "binary_control", pattern: `[[:digit:]]$`, subject: largeDigit, binary: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	matched, got, err := rs.regularSubstrWithMatchType(`[[:alpha:]]$`, largeAlpha, 1, 1, false, "")
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "é", got)
	at, err := rs.regularInstrWithMatchType(`[[:digit:]]$`, largeDigit, 1, 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, int64(regexp2MaxSubjectBytes+1), at)
	at, err = rs.regularInstrWithMatchType(`[[:digit:]]$`, largeDigit, int64(regexp2MaxSubjectBytes+1), 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, int64(regexp2MaxSubjectBytes+1), at)
	at, err = rs.regularInstrWithMatchType(`[[:alpha:]]$`, largeAlpha, 1, 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, int64(regexp2MaxSubjectBytes+1), at)
	replaced, err := rs.regularReplaceWithMatchType(`[[:digit:]]$`, largeDigit, "X", 1, 1, false, "")
	require.NoError(t, err)
	require.Len(t, replaced, len(largeDigit))
	require.Equal(t, "X", replaced[len(replaced)-1:])
	replaced, err = rs.regularReplaceWithMatchType(`[[:digit:]]$`, largeDigit, "<$0>", 1, 1, false, "")
	require.NoError(t, err)
	require.Equal(t, "<1>", replaced[len(replaced)-3:])

	matched, got, err = rs.regularSubstrWithMatchType(`(?U)[[:digit:]]+`, strings.Repeat("1", regexp2MaxSubjectBytes+1), 1, 1, false, "")
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "1", got)

	// A small subject still uses the regexp2 cache entry after the large
	// subject used its separate RE2 entry, and vice versa.
	matched, err = rs.regularMatchWithPureMatchType(`[[:alpha:]]$`, "é", false, "")
	require.NoError(t, err)
	require.True(t, matched)
	require.Contains(t, rs.mp, regexpCacheKey{pattern: `[[:alpha:]]$`})
	matched, err = rs.regularMatchWithPureMatchType(`[[:alpha:]]$`, largeAlpha, false, "")
	require.NoError(t, err)
	require.True(t, matched)

	// POSIX translation must not admit a large subject to a pattern that
	// independently requires the bounded compatibility engine.
	_, err = rs.regularMatchWithPureMatchType(`(?=[[:digit:]])[[:digit:]]`, largeDigit, false, "")
	require.ErrorContains(t, err, "regular expression subject exceeds the maximum supported size")
	_, err = rs.regularMatchWithPureMatchType(`[[:alpha:]`, largeAlpha, false, "")
	require.Error(t, err)
}

func TestRegexpPosixUnicodeUpperNegationAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	const pattern = `[[:^upper:]][[:digit:]]$`

	for _, tc := range []struct {
		name      string
		pattern   string
		suffix    string
		matchType string
		want      bool
	}{
		{name: "ascii_lower_fold", pattern: pattern, suffix: "a1", matchType: "i", want: false},
		{name: "ascii_upper_fold", pattern: pattern, suffix: "A1", matchType: "i", want: false},
		{name: "punctuation_fold", pattern: pattern, suffix: "!1", matchType: "i", want: true},
		{name: "digit_fold", pattern: pattern, suffix: "11", matchType: "i", want: true},
		{name: "unicode_lower_control", pattern: pattern, suffix: "é1", matchType: "i", want: true},
		{name: "unicode_upper_control", pattern: pattern, suffix: "É1", matchType: "i", want: true},
		{name: "ascii_k_lower_fold", pattern: pattern, suffix: "k1", matchType: "i", want: false},
		{name: "ascii_k_upper_fold", pattern: pattern, suffix: "K1", matchType: "i", want: false},
		{name: "unicode_kelvin_fold", pattern: pattern, suffix: "\u212a1", matchType: "i", want: false},
		{name: "unicode_long_s_fold", pattern: pattern, suffix: "\u017f1", matchType: "i", want: false},
		{name: "case_sensitive_lower", pattern: pattern, suffix: "a1", matchType: "", want: true},
		{name: "case_sensitive_upper", pattern: pattern, suffix: "A1", matchType: "", want: false},
		{name: "case_sensitive_punctuation", pattern: pattern, suffix: "!1", matchType: "", want: true},
		{name: "inline_fold", pattern: `(?i)[[:^upper:]][[:digit:]]$`, suffix: "a1", want: false},
		{name: "inline_fold_disabled", pattern: `(?i)(?-i:[[:^upper:]])[[:digit:]]$`, suffix: "a1", want: true},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.suffix, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_large", func(t *testing.T) {
			subject := strings.Repeat("x", regexp2MaxSubjectBytes) + tc.suffix

			got, err := rs.regularMatchWithPureMatchType(tc.pattern, subject, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	t.Run("ascii_fold_alphabet", func(t *testing.T) {
		prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
		for upper := 'A'; upper <= 'Z'; upper++ {
			for _, r := range []rune{upper, upper + ('a' - 'A')} {
				suffix := string(r) + "1"
				got, err := rs.regularMatchWithPureMatchType(pattern, suffix, false, "i")
				require.NoError(t, err)
				require.Falsef(t, got, "ordinary rune %U", r)
				got, err = rs.regularMatchWithPureMatchType(pattern, prefix+suffix, false, "i")
				require.NoError(t, err)
				require.Falsef(t, got, "large rune %U", r)
			}
		}
	})

	t.Run("malformed", func(t *testing.T) {
		malformed := `[[:^upper:]`
		for _, subject := range []string{"a1", strings.Repeat("x", regexp2MaxSubjectBytes) + "a1"} {
			_, err := rs.regularMatchWithPureMatchType(malformed, subject, false, "i")
			require.Error(t, err)
		}
	})
}

func TestRegexpPosixUnicodeCaseFoldNegationVariants(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap

	for _, tc := range []struct {
		name    string
		pattern string
		suffix  string
		want    bool
	}{
		{name: "inner_lower_ascii", pattern: `[[:^lower:]][[:digit:]]$`, suffix: "a1", want: false},
		{name: "inner_lower_punctuation", pattern: `[[:^lower:]][[:digit:]]$`, suffix: "!1", want: true},
		{name: "outer_upper_ascii", pattern: `[^[:^upper:]][[:digit:]]$`, suffix: "a1", want: true},
		{name: "outer_upper_punctuation", pattern: `[^[:^upper:]][[:digit:]]$`, suffix: "!1", want: false},
		{name: "union_upper_ascii", pattern: `[x[:^upper:]][[:digit:]]$`, suffix: "a1", want: false},
		{name: "union_upper_literal", pattern: `[x[:^upper:]][[:digit:]]$`, suffix: "x1", want: true},
		{name: "union_upper_punctuation", pattern: `[x[:^upper:]][[:digit:]]$`, suffix: "!1", want: true},
		{name: "union_upper_positive_member", pattern: `[A[:^upper:]][[:digit:]]$`, suffix: "a1", want: true},
		{name: "mixed_upper_digit_ascii", pattern: `[[:^upper:][:digit:]][[:digit:]]$`, suffix: "a1", want: false},
		{name: "mixed_upper_digit_punctuation", pattern: `[[:^upper:][:digit:]][[:digit:]]$`, suffix: "!1", want: true},
		{name: "mixed_upper_space_nbsp", pattern: `[[:^upper:][:space:]][[:digit:]]$`, suffix: "\u00a01", want: true},
		{name: "mixed_upper_negated_alpha", pattern: `[[:^upper:][:^alpha:]][[:digit:]]$`, suffix: "a1", want: false},
		{name: "mixed_upper_positive_alpha", pattern: `[[:^upper:][:alpha:]][[:digit:]]$`, suffix: "a1", want: true},
		{name: "scoped_fold_enabled", pattern: `(?-i:(?i:[[:^upper:]]))[[:digit:]]$`, suffix: "a1", want: false},
		{name: "scoped_fold_disabled", pattern: `(?i:(?-i:[[:^upper:]]))[[:digit:]]$`, suffix: "a1", want: true},
		{name: "quoted_upper_token", pattern: `\Q[[:^upper:]]\E[[:digit:]]$`, suffix: "[[:^upper:]]1", want: true},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.suffix, false, "i")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_large", func(t *testing.T) {
			subject := strings.Repeat("x", regexp2MaxSubjectBytes) + tc.suffix
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, subject, false, "i")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRegexpPosixUnicodeCaseFoldControlEscape(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		escape  string
		subject string
	}{
		{name: "uppercase_control", escape: `\cA`, subject: "\x011"},
		{name: "lowercase_control", escape: `\cz`, subject: "\x1a1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pattern := `[` + tc.escape + `[:^upper:]][[:digit:]]$`

			got, err := rs.regularMatchWithPureMatchType(pattern, tc.subject, false, "i")
			require.NoError(t, err)
			require.True(t, got)
			got, err = rs.regularMatchWithPureMatchType(pattern, tc.subject, false, "")
			require.NoError(t, err)
			require.True(t, got)
		})
	}

	_, err := rs.regularMatchWithPureMatchType(`[\c1[:^upper:]][[:digit:]]$`, "11", false, "i")
	require.Error(t, err)
}

func TestRegexpPosixUnicodeFoldedLiteralPairAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	patterns := []struct {
		name      string
		pattern   string
		sensitive map[string]bool
	}{
		{
			name:    "upper_range",
			pattern: `[^[:^upper:]B-Z][[:digit:]]$`,
			sensitive: map[string]bool{
				"a1": false, "A1": true, "b1": false, "B1": false, "!1": false,
			},
		},
		{
			name:    "lower_range",
			pattern: `[^[:^lower:]b-z][[:digit:]]$`,
			sensitive: map[string]bool{
				"a1": true, "A1": false, "b1": false, "B1": false, "!1": false,
			},
		},
	}
	subjects := []struct {
		name   string
		suffix string
		fold   bool
	}{
		{name: "a_lower", suffix: "a1", fold: true},
		{name: "A_upper", suffix: "A1", fold: true},
		{name: "b_lower", suffix: "b1", fold: false},
		{name: "B_upper", suffix: "B1", fold: false},
		{name: "punctuation", suffix: "!1", fold: false},
	}
	for _, pc := range patterns {
		for _, sc := range subjects {
			t.Run(pc.name+"_"+sc.name+"_ordinary_fold", func(t *testing.T) {
				got, err := rs.regularMatchWithPureMatchType(pc.pattern, sc.suffix, false, "i")
				require.NoError(t, err)
				require.Equal(t, sc.fold, got)
			})
			t.Run(pc.name+"_"+sc.name+"_large_fold", func(t *testing.T) {
				subject := strings.Repeat("x", regexp2MaxSubjectBytes) + sc.suffix

				got, err := rs.regularMatchWithPureMatchType(pc.pattern, subject, false, "i")
				require.NoError(t, err)
				require.Equal(t, sc.fold, got)
			})
			t.Run(pc.name+"_"+sc.name+"_ordinary_sensitive", func(t *testing.T) {
				got, err := rs.regularMatchWithPureMatchType(pc.pattern, sc.suffix, false, "")
				require.NoError(t, err)
				require.Equal(t, pc.sensitive[sc.suffix], got)
			})
			t.Run(pc.name+"_"+sc.name+"_large_sensitive", func(t *testing.T) {
				subject := strings.Repeat("x", regexp2MaxSubjectBytes) + sc.suffix
				got, err := rs.regularMatchWithPureMatchType(pc.pattern, subject, false, "")
				require.NoError(t, err)
				require.Equal(t, pc.sensitive[sc.suffix], got)
			})
		}
	}
}

func TestRegexpPosixUnicodeFoldedClassCompatibilityEscapes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name      string
		pattern   string
		subject   string
		matchType string
		want      bool
	}{
		{name: "unicode_hex_fold", pattern: `(?=.)[\u0041[:^upper:]][[:digit:]]$`, subject: "a1", matchType: "i", want: true},
		{name: "unicode_hex_sensitive", pattern: `(?=.)[\u0041[:^upper:]][[:digit:]]$`, subject: "a1", want: true},
		{name: "unicode_hex_outer_fold", pattern: `(?=.)[^[:^upper:]\u0041][[:digit:]]$`, subject: "a1", matchType: "i", want: false},
		{name: "backspace_outer_fold", pattern: `(?=.)[^[:^upper:]\b][[:digit:]]$`, subject: "a1", matchType: "i", want: true},
		{name: "backspace_outer_reject", pattern: `(?=.)[^[:^upper:]\b][[:digit:]]$`, subject: "\x011", matchType: "i", want: false},
		{name: "backspace_outer_sensitive_lower", pattern: `(?=.)[^[:^upper:]\b][[:digit:]]$`, subject: "a1", want: false},
		{name: "backspace_outer_sensitive_upper", pattern: `(?=.)[^[:^upper:]\b][[:digit:]]$`, subject: "A1", want: true},
		{name: "escape_range_fold", pattern: `(?=.)[\e0-9[:^upper:]][[:digit:]]$`, subject: "\x1b1", matchType: "i", want: true},
		{name: "escape_range_fold_reject_letter", pattern: `(?=.)[\e0-9[:^upper:]][[:digit:]]$`, subject: "a1", matchType: "i", want: false},
		{name: "escape_range_sensitive_lower", pattern: `(?=.)[\e0-9[:^upper:]][[:digit:]]$`, subject: "a1", want: true},
		{name: "escape_range_sensitive_upper", pattern: `(?=.)[\e0-9[:^upper:]][[:digit:]]$`, subject: "A1", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	for _, pattern := range []string{
		`(?=.)[\u00G1[:^upper:]][[:digit:]]$`,
		`(?=.)[\u12[:^upper:]][[:digit:]]$`,
		`(?=.)[\c1[:^upper:]][[:digit:]]$`,
	} {
		t.Run("invalid"+pattern, func(t *testing.T) {
			_, err := rs.regularMatchWithPureMatchType(pattern, "11", false, "i")
			require.Error(t, err)
		})
	}
}

func TestRegexpPosixUnicodeFoldedCaseMembershipAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	const upper = `[[:upper:]][[:digit:]]$`
	const lower = `[[:lower:]][[:digit:]]$`

	for _, tc := range []struct {
		name      string
		pattern   string
		suffix    string
		matchType string
		want      bool
	}{
		{name: "positive_upper_long_s", pattern: upper, suffix: "\u017f1", matchType: "i", want: true},
		{name: "positive_upper_kelvin", pattern: upper, suffix: "\u212a1", matchType: "i", want: true},
		{name: "positive_upper_ascii_lower", pattern: upper, suffix: "a1", matchType: "i", want: true},
		{name: "positive_upper_ascii_upper", pattern: upper, suffix: "A1", matchType: "i", want: true},
		{name: "positive_upper_punctuation", pattern: upper, suffix: "@1", matchType: "i", want: false},
		{name: "positive_upper_unicode_nonmember", pattern: upper, suffix: "é1", matchType: "i", want: false},
		{name: "positive_lower_long_s", pattern: lower, suffix: "\u017f1", matchType: "i", want: true},
		{name: "positive_lower_kelvin", pattern: lower, suffix: "\u212a1", matchType: "i", want: true},
		{name: "positive_lower_ascii", pattern: lower, suffix: "a1", matchType: "i", want: true},
		{name: "outer_upper_long_s", pattern: `[^[:upper:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: false},
		{name: "outer_upper_punctuation", pattern: `[^[:upper:]][[:digit:]]$`, suffix: "@1", matchType: "i", want: true},
		{name: "outer_lower_long_s", pattern: `[^[:lower:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: false},
		{name: "inner_upper_long_s", pattern: `[[:^upper:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: false},
		{name: "inner_lower_long_s", pattern: `[[:^lower:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: false},
		{name: "union_upper_long_s", pattern: `[![:upper:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: true},
		{name: "union_upper_literal", pattern: `[![:upper:]][[:digit:]]$`, suffix: "!1", matchType: "i", want: true},
		{name: "union_upper_punctuation", pattern: `[![:upper:]][[:digit:]]$`, suffix: "@1", matchType: "i", want: false},
		{name: "union_lower_long_s", pattern: `[![:lower:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: true},
		{name: "outer_union_upper_long_s", pattern: `[^![:upper:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: false},
		{name: "outer_union_upper_punctuation", pattern: `[^![:upper:]][[:digit:]]$`, suffix: "@1", matchType: "i", want: true},
		{name: "outer_union_upper_literal", pattern: `[^![:upper:]][[:digit:]]$`, suffix: "!1", matchType: "i", want: false},
		{name: "union_inner_upper_long_s", pattern: `[![:^upper:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: false},
		{name: "union_inner_upper_punctuation", pattern: `[![:^upper:]][[:digit:]]$`, suffix: "@1", matchType: "i", want: true},
		{name: "outer_union_inner_lower_long_s", pattern: `[^![:^lower:]][[:digit:]]$`, suffix: "\u017f1", matchType: "i", want: true},
		{name: "outer_union_inner_lower_punctuation", pattern: `[^![:^lower:]][[:digit:]]$`, suffix: "@1", matchType: "i", want: false},
		{name: "case_sensitive_upper_long_s", pattern: upper, suffix: "\u017f1", want: false},
		{name: "case_sensitive_lower_long_s", pattern: lower, suffix: "\u017f1", want: false},
		{name: "case_sensitive_upper_ascii", pattern: upper, suffix: "A1", want: true},
		{name: "case_sensitive_lower_ascii", pattern: lower, suffix: "a1", want: true},
		{name: "case_sensitive_outer_upper_long_s", pattern: `[^[:upper:]][[:digit:]]$`, suffix: "\u017f1", want: true},
		{name: "case_sensitive_inner_upper_long_s", pattern: `[[:^upper:]][[:digit:]]$`, suffix: "\u017f1", want: true},
		{name: "multiline_fold_flag", pattern: upper, suffix: "\u017f1", matchType: "im", want: true},
		{name: "inline_fold", pattern: `(?i)[[:upper:]][[:digit:]]$`, suffix: "\u017f1", want: true},
		{name: "scoped_fold_enabled", pattern: `(?-i:(?i:[[:upper:]]))[[:digit:]]$`, suffix: "\u017f1", want: true},
		{name: "scoped_fold_disabled", pattern: `(?i:(?-i:[[:upper:]]))[[:digit:]]$`, suffix: "\u017f1", want: false},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.suffix, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_large", func(t *testing.T) {
			subject := prefix + tc.suffix

			got, err := rs.regularMatchWithPureMatchType(tc.pattern, subject, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	t.Run("malformed", func(t *testing.T) {
		for _, subject := range []string{"\u017f1", prefix + "\u017f1"} {
			_, err := rs.regularMatchWithPureMatchType(`[[:upper:]`, subject, false, "i")
			require.Error(t, err)
		}
	})
}

func TestRegexpPosixUnicodeFoldedNamedClassMembershipAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)

	classes := []struct {
		name              string
		punctuationMember bool
	}{
		{name: "alnum", punctuationMember: false},
		{name: "word", punctuationMember: false},
		{name: "ascii", punctuationMember: true},
		{name: "graph", punctuationMember: true},
		{name: "print", punctuationMember: true},
	}
	for _, class := range classes {
		positive := `[[:` + class.name + `:]][[:digit:]]$`
		innerNegated := `[[:^` + class.name + `:]][[:digit:]]$`
		outerNegated := `[^[:` + class.name + `:]][[:digit:]]$`
		union := `[![:` + class.name + `:]][[:digit:]]$`
		unionInnerNegated := `[![:^` + class.name + `:]][[:digit:]]$`
		outerUnion := `[^![:` + class.name + `:]][[:digit:]]$`
		outerUnionInnerNegated := `[^![:^` + class.name + `:]][[:digit:]]$`
		for _, tc := range []struct {
			name    string
			pattern string
			want    bool
		}{
			{name: "positive", pattern: positive, want: true},
			{name: "inner_negated", pattern: innerNegated, want: false},
			{name: "outer_negated", pattern: outerNegated, want: false},
			{name: "union", pattern: union, want: true},
			{name: "union_inner_negated", pattern: unionInnerNegated, want: false},
			{name: "outer_union", pattern: outerUnion, want: false},
			{name: "outer_union_inner_negated", pattern: outerUnionInnerNegated, want: true},
		} {
			checkPosixMatchSizes(t, &rs, prefix, class.name+"_"+tc.name+"_long_s", tc.pattern, "\u017f1", "i", tc.want)
		}
		checkPosixMatchSizes(t, &rs, prefix, class.name+"_positive_kelvin", positive, "\u212a1", "i", true)
		checkPosixMatchSizes(t, &rs, prefix, class.name+"_positive_unicode_nonmember", positive, "é1", "i", false)
		checkPosixMatchSizes(t, &rs, prefix, class.name+"_positive_punctuation", positive, "@1", "i", class.punctuationMember)
		checkPosixMatchSizes(t, &rs, prefix, class.name+"_inner_negated_punctuation", innerNegated, "@1", "i", !class.punctuationMember)
		checkPosixMatchSizes(t, &rs, prefix, class.name+"_outer_negated_punctuation", outerNegated, "@1", "i", !class.punctuationMember)
		checkPosixMatchSizes(t, &rs, prefix, class.name+"_case_sensitive_long_s", positive, "\u017f1", "", false)
		checkPosixMatchSizes(t, &rs, prefix, class.name+"_case_sensitive_inner_negated_long_s", innerNegated, "\u017f1", "", true)
		checkPosixMatchSizes(t, &rs, prefix, class.name+"_case_sensitive_outer_negated_long_s", outerNegated, "\u017f1", "", true)
		t.Run(class.name+"_binary_long_s", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(positive, "\u017f1", true, "i")
			require.NoError(t, err)
			require.False(t, got)
		})
	}

	checkPosixMatchSizes(t, &rs, prefix, "word_underscore", `[[:word:]][[:digit:]]$`, "_1", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "ascii_space", `[[:ascii:]][[:digit:]]$`, " 1", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "graph_space", `[[:graph:]][[:digit:]]$`, " 1", "i", false)
	checkPosixMatchSizes(t, &rs, prefix, "print_space", `[[:print:]][[:digit:]]$`, " 1", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "graph_tab", `[[:graph:]][[:digit:]]$`, "\t1", "i", false)
	checkPosixMatchSizes(t, &rs, prefix, "print_tab", `[[:print:]][[:digit:]]$`, "\t1", "i", false)
	checkPosixMatchSizes(t, &rs, prefix, "unicode_alpha_digit", `[[:alpha:]][[:digit:]]$`, "é１", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "space_nbsp_control", `[[:space:]][[:digit:]]$`, "\u00a01", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "upper_long_s_control", `[[:upper:]][[:digit:]]$`, "\u017f1", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "lower_long_s_control", `[[:lower:]][[:digit:]]$`, "\u017f1", "i", true)

	t.Run("malformed", func(t *testing.T) {
		for _, class := range classes {
			pattern := `[[:` + class.name + `:]`
			for _, subject := range []string{"\u017f1", prefix + "\u017f1"} {
				_, err := rs.regularMatchWithPureMatchType(pattern, subject, false, "i")
				require.Error(t, err)
			}
		}
	})
}

func TestRegexpPosixUnicodeFoldedLiteralRangesAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	const foldedRange = `#[a-z][[:digit:]]$`
	const complementedRange = `#[^a-z][[:digit:]]$`

	for _, tc := range []struct {
		name      string
		pattern   string
		suffix    string
		matchType string
		want      bool
	}{
		{name: "range_dotted_i", pattern: foldedRange, suffix: "#İ1", matchType: "i", want: false},
		{name: "range_ascii_I", pattern: foldedRange, suffix: "#I1", matchType: "i", want: true},
		{name: "range_ascii_i", pattern: foldedRange, suffix: "#i1", matchType: "i", want: true},
		{name: "range_long_s", pattern: foldedRange, suffix: "#ſ1", matchType: "i", want: true},
		{name: "range_kelvin", pattern: foldedRange, suffix: "#K1", matchType: "i", want: true},
		{name: "range_dotless_i", pattern: foldedRange, suffix: "#ı1", matchType: "i", want: false},
		{name: "range_unicode_e", pattern: foldedRange, suffix: "#é1", matchType: "i", want: false},
		{name: "range_punctuation", pattern: foldedRange, suffix: "#@1", matchType: "i", want: false},
		{name: "complement_dotted_i", pattern: complementedRange, suffix: "#İ1", matchType: "i", want: true},
		{name: "complement_ascii_I", pattern: complementedRange, suffix: "#I1", matchType: "i", want: false},
		{name: "complement_long_s", pattern: complementedRange, suffix: "#ſ1", matchType: "i", want: false},
		{name: "complement_kelvin", pattern: complementedRange, suffix: "#K1", matchType: "i", want: false},
		{name: "complement_dotless_i", pattern: complementedRange, suffix: "#ı1", matchType: "i", want: true},
		{name: "complement_unicode_e", pattern: complementedRange, suffix: "#é1", matchType: "i", want: true},
		{name: "complement_punctuation", pattern: complementedRange, suffix: "#@1", matchType: "i", want: true},
		{name: "range_dotted_i_sensitive", pattern: foldedRange, suffix: "#İ1", matchType: "", want: false},
		{name: "range_ascii_I_sensitive", pattern: foldedRange, suffix: "#I1", matchType: "", want: false},
		{name: "range_long_s_sensitive", pattern: foldedRange, suffix: "#ſ1", matchType: "", want: false},
		{name: "range_kelvin_sensitive", pattern: foldedRange, suffix: "#K1", matchType: "", want: false},
		{name: "range_ascii_i_sensitive", pattern: foldedRange, suffix: "#i1", matchType: "", want: true},
		{name: "complement_dotted_i_sensitive", pattern: complementedRange, suffix: "#İ1", matchType: "", want: true},
		{name: "complement_ascii_I_sensitive", pattern: complementedRange, suffix: "#I1", matchType: "", want: true},
		{name: "complement_long_s_sensitive", pattern: complementedRange, suffix: "#ſ1", matchType: "", want: true},
		{name: "range_dotted_i_multiline", pattern: foldedRange, suffix: "#İ1", matchType: "im", want: false},
	} {
		checkPosixMatchSizes(t, &rs, prefix, tc.name, tc.pattern, tc.suffix, tc.matchType, tc.want)
	}
	checkPosixMatchSizes(t, &rs, prefix, "inline_fold_dotted_i", `(?i)#[a-z][[:digit:]]$`, "#İ1", "", false)
	checkPosixMatchSizes(t, &rs, prefix, "inline_fold_long_s", `(?i)#[a-z][[:digit:]]$`, "#ſ1", "", true)
	checkPosixMatchSizes(t, &rs, prefix, "scoped_fold_disabled_ascii_I", `(?i:(?-i:#[a-z]))[[:digit:]]$`, "#I1", "i", false)
	checkPosixMatchSizes(t, &rs, prefix, "scoped_fold_disabled_ascii_i", `(?i:(?-i:#[a-z]))[[:digit:]]$`, "#i1", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "prior_alnum_long_s", `[[:alnum:]][[:digit:]]$`, "ſ1", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "prior_alnum_inner_negated", `[[:^alnum:]][[:digit:]]$`, "ſ1", "i", false)
	checkPosixMatchSizes(t, &rs, prefix, "prior_upper_long_s", `[[:upper:]][[:digit:]]$`, "ſ1", "i", true)
	checkPosixMatchSizes(t, &rs, prefix, "prior_nbsp_space", `[[:space:]][[:digit:]]$`, "\u00a01", "i", true)

	t.Run("binary_controls", func(t *testing.T) {
		for _, tc := range []struct {
			suffix string
			want   bool
		}{
			{suffix: "#I1", want: true}, {suffix: "#i1", want: true},
			{suffix: "#ſ1", want: false}, {suffix: "#İ1", want: false}, {suffix: "#K1", want: false},
		} {
			for _, large := range []bool{false, true} {
				subject := tc.suffix
				if large {
					subject = prefix + subject
				}
				got, err := rs.regularMatchWithPureMatchType(foldedRange, subject, true, "i")
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		}
	})

	t.Run("no_posix_engine_controls", func(t *testing.T) {
		for _, tc := range []struct {
			suffix string
			want   bool
		}{
			{suffix: "#İ1", want: false}, {suffix: "#I1", want: true},
			{suffix: "#ſ1", want: true}, {suffix: "#K1", want: true},
		} {
			for _, large := range []bool{false, true} {
				subject := tc.suffix
				if large {
					subject = prefix + subject
				}

				got, err := rs.regularMatchWithPureMatchType(`#[a-z]1$`, subject, false, "i")
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		}
	})

	t.Run("genuine_compatibility_engine", func(t *testing.T) {
		pattern := `(?=#[a-z][[:digit:]]$)#[a-z][[:digit:]]$`
		for _, suffix := range []string{"#İ1", "#ſ1"} {
			got, err := rs.regularMatchWithPureMatchType(pattern, suffix, false, "i")
			require.NoError(t, err)
			require.True(t, got)

			_, err = rs.regularMatchWithPureMatchType(pattern, prefix+suffix, false, "i")
			require.ErrorContains(t, err, "regular expression subject exceeds the maximum supported size")
		}
	})

	t.Run("malformed", func(t *testing.T) {
		for _, subject := range []string{"#i1", prefix + "#i1"} {
			_, err := rs.regularMatchWithPureMatchType(`#[a-z][[:digit:]`, subject, false, "i")
			require.Error(t, err)
		}
	})
}

func TestRegexpPosixUnicodeFoldedLiteralSetsAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	const literalSet = `#[ij][[:digit:]]$`
	const literalRange = `#[i-j][[:digit:]]$`

	for _, tc := range []struct {
		name      string
		pattern   string
		suffix    string
		matchType string
		want      bool
	}{
		{name: "set_dotted_i", pattern: literalSet, suffix: "#İ1", matchType: "i", want: false},
		{name: "set_ascii_I", pattern: literalSet, suffix: "#I1", matchType: "i", want: true},
		{name: "set_ascii_J", pattern: literalSet, suffix: "#J1", matchType: "i", want: true},
		{name: "set_unrelated", pattern: literalSet, suffix: "#a1", matchType: "i", want: false},
		{name: "complement_set_dotted_i", pattern: `#[^ij][[:digit:]]$`, suffix: "#İ1", matchType: "i", want: true},
		{name: "complement_set_ascii_I", pattern: `#[^ij][[:digit:]]$`, suffix: "#I1", matchType: "i", want: false},
		{name: "complement_set_unrelated", pattern: `#[^ij][[:digit:]]$`, suffix: "#a1", matchType: "i", want: true},
		{name: "range_dotted_i", pattern: literalRange, suffix: "#İ1", matchType: "i", want: false},
		{name: "range_ascii_I", pattern: literalRange, suffix: "#I1", matchType: "i", want: true},
		{name: "complement_range_dotted_i", pattern: `#[^i-j][[:digit:]]$`, suffix: "#İ1", matchType: "i", want: true},
		{name: "singleton_dotted_i", pattern: `#[i][[:digit:]]$`, suffix: "#İ1", matchType: "i", want: false},
		{name: "singleton_complement_dotted_i", pattern: `#[^i][[:digit:]]$`, suffix: "#İ1", matchType: "i", want: true},
		{name: "escaped_set_dotted_i", pattern: `#[\x69\x6A][[:digit:]]$`, suffix: "#İ1", matchType: "i", want: false},
		{name: "escaped_set_ascii_I", pattern: `#[\x69\x6A][[:digit:]]$`, suffix: "#I1", matchType: "i", want: true},
		{name: "escaped_complement_dotted_i", pattern: `#[^\x69\x6A][[:digit:]]$`, suffix: "#İ1", matchType: "i", want: true},
		{name: "mixed_range_dotted_i", pattern: `#[i-j@][[:digit:]]$`, suffix: "#İ1", matchType: "i", want: false},
		{name: "mixed_range_literal_at", pattern: `#[i-j@][[:digit:]]$`, suffix: "#@1", matchType: "i", want: true},
		{name: "set_ascii_I_sensitive", pattern: literalSet, suffix: "#I1", want: false},
		{name: "set_ascii_i_sensitive", pattern: literalSet, suffix: "#i1", want: true},
	} {
		checkPosixMatchSizes(t, &rs, prefix, tc.name, tc.pattern, tc.suffix, tc.matchType, tc.want)
	}
	checkPosixMatchSizes(t, &rs, prefix, "inline_fold_dotted_i", `(?i)#[ij][[:digit:]]$`, "#İ1", "", false)
	checkPosixMatchSizes(t, &rs, prefix, "scoped_fold_disabled_ascii_I", `(?i:(?-i:#[ij]))[[:digit:]]$`, "#I1", "i", false)
	checkPosixMatchSizes(t, &rs, prefix, "scoped_fold_disabled_ascii_i", `(?i:(?-i:#[ij]))[[:digit:]]$`, "#i1", "i", true)

	t.Run("binary_controls", func(t *testing.T) {
		for _, tc := range []struct {
			suffix string
			want   bool
		}{
			{suffix: "#I1", want: true}, {suffix: "#i1", want: true},
			{suffix: "#J1", want: true}, {suffix: "#İ1", want: false},
		} {
			for _, large := range []bool{false, true} {
				subject := tc.suffix
				if large {
					subject = prefix + subject
				}
				got, err := rs.regularMatchWithPureMatchType(literalSet, subject, true, "i")
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		}
	})

	t.Run("genuine_compatibility_engine", func(t *testing.T) {
		pattern := `(?=#[ij][[:digit:]]$)#[ij][[:digit:]]$`
		got, err := rs.regularMatchWithPureMatchType(pattern, "#İ1", false, "i")
		require.NoError(t, err)
		require.True(t, got)

		_, err = rs.regularMatchWithPureMatchType(pattern, prefix+"#İ1", false, "i")
		require.ErrorContains(t, err, "regular expression subject exceeds the maximum supported size")
	})

	t.Run("malformed_and_bounded", func(t *testing.T) {
		for _, subject := range []string{"#i1", prefix + "#i1"} {
			_, err := rs.regularMatchWithPureMatchType(`#[ij][[:digit:]`, subject, false, "i")
			require.Error(t, err)
		}
		pattern := `(?i)` + strings.Repeat(`[ij]`, 32) + `[[:digit:]]$`
		got, err := translateRegexp2Pattern(pattern, false)
		require.NoError(t, err)
		require.LessOrEqual(t, len(got), regexp2MaxTranslatedPatternBytes)
	})
}

func TestRegexpPosixUnicodeFoldedUnbracketedLiteralsAcrossSubjectSizes(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	const literal = `#[[:digit:]]i$`
	const class = `#[[:digit:]][i]$`

	for _, tc := range []struct {
		name, pattern, suffix, matchType string
		want                             bool
	}{
		{name: "literal_dotted_i", pattern: literal, suffix: "#1İ", matchType: "i", want: false},
		{name: "class_dotted_i", pattern: class, suffix: "#1İ", matchType: "i", want: false},
		{name: "literal_ascii_I", pattern: literal, suffix: "#1I", matchType: "i", want: true},
		{name: "class_ascii_I", pattern: class, suffix: "#1I", matchType: "i", want: true},
		{name: "literal_ascii_i", pattern: literal, suffix: "#1i", matchType: "i", want: true},
		{name: "class_ascii_i", pattern: class, suffix: "#1i", matchType: "i", want: true},
		{name: "literal_unrelated", pattern: literal, suffix: "#1a", matchType: "i", want: false},
		{name: "class_unrelated", pattern: class, suffix: "#1a", matchType: "i", want: false},
		{name: "literal_dotless_i", pattern: literal, suffix: "#1ı", matchType: "i", want: false},
		{name: "escaped_dotted_i", pattern: `#[[:digit:]]\x69$`, suffix: "#1İ", matchType: "i", want: false},
		{name: "escaped_class_dotted_i", pattern: `#[[:digit:]][\x69]$`, suffix: "#1İ", matchType: "i", want: false},
		{name: "adjacent_dotted_i", pattern: `#[[:digit:]]ij$`, suffix: "#1İJ", matchType: "i", want: false},
		{name: "adjacent_class_dotted_i", pattern: `#[[:digit:]][i][j]$`, suffix: "#1İJ", matchType: "i", want: false},
		{name: "quantified_dotted_i", pattern: `#[[:digit:]]i+$`, suffix: "#1İ", matchType: "i", want: false},
		{name: "quantified_class_dotted_i", pattern: `#[[:digit:]][i]+$`, suffix: "#1İ", matchType: "i", want: false},
		{name: "literal_kelvin", pattern: `#[[:digit:]]k$`, suffix: "#1K", matchType: "i", want: true},
		{name: "literal_long_s", pattern: `#[[:digit:]]s$`, suffix: "#1ſ", matchType: "i", want: true},
		{name: "full_fold_sharp_s", pattern: `#[[:digit:]]ß$`, suffix: "#1SS", matchType: "i", want: true},
		{name: "full_fold_sharp_s_literal", pattern: `#[[:digit:]]ß$`, suffix: "#1ß", matchType: "i", want: true},
		{name: "literal_ascii_I_sensitive", pattern: literal, suffix: "#1I", want: false},
		{name: "literal_ascii_i_sensitive", pattern: literal, suffix: "#1i", want: true},
	} {
		checkPosixMatchSizes(t, &rs, prefix, tc.name, tc.pattern, tc.suffix, tc.matchType, tc.want)
	}
	checkPosixMatchSizes(t, &rs, prefix, "scoped_dotted_i", `(?i:#[[:digit:]]i)$`, "#1İ", "", false)
	checkPosixMatchSizes(t, &rs, prefix, "scoped_class_dotted_i", `(?i:#[[:digit:]][i])$`, "#1İ", "", false)
	checkPosixMatchSizes(t, &rs, prefix, "scoped_disabled_ascii_I", `(?i:(?-i:#[[:digit:]]i))$`, "#1I", "i", false)
	checkPosixMatchSizes(t, &rs, prefix, "scoped_disabled_ascii_i", `(?i:(?-i:#[[:digit:]]i))$`, "#1i", "i", true)

	t.Run("binary_controls", func(t *testing.T) {
		for _, tc := range []struct {
			suffix string
			want   bool
		}{
			{suffix: "#1I", want: true}, {suffix: "#1i", want: true},
			{suffix: "#1İ", want: false}, {suffix: "#1a", want: false},
		} {
			for _, large := range []bool{false, true} {
				subject := tc.suffix
				if large {
					subject = prefix + subject
				}
				got, err := rs.regularMatchWithPureMatchType(literal, subject, true, "i")
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		}
	})

	t.Run("genuine_compatibility_engine", func(t *testing.T) {
		pattern := `(?=#[[:digit:]]i$)#[[:digit:]]i$`
		got, err := rs.regularMatchWithPureMatchType(pattern, "#1İ", false, "i")
		require.NoError(t, err)
		require.True(t, got)

		_, err = rs.regularMatchWithPureMatchType(pattern, prefix+"#1İ", false, "i")
		require.ErrorContains(t, err, "regular expression subject exceeds the maximum supported size")
	})

	t.Run("malformed_and_bounded", func(t *testing.T) {
		for _, subject := range []string{"#1i", prefix + "#1i"} {
			_, err := rs.regularMatchWithPureMatchType(`#[[:digit:]]i($`, subject, false, "i")
			require.Error(t, err)
		}
		pattern := `(?i)#[[:digit:]]` + strings.Repeat(`i`, 32) + `$`
		got, err := translateRegexp2Pattern(pattern, false)
		require.NoError(t, err)
		require.LessOrEqual(t, len(got), regexp2MaxTranslatedPatternBytes)
	})
}

func checkPosixMatchSizes(t *testing.T, rs *regexpSet, prefix, name, pattern, suffix, flags string, want bool) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		for _, pad := range []string{"", prefix} {
			got, err := rs.regularMatchWithPureMatchType(pattern, pad+suffix, false, flags)
			require.NoError(t, err, "prefix length %d", len(pad))
			require.Equal(t, want, got, "prefix length %d", len(pad))
		}
	})
}

func TestRegexpPosixUnicodeConsumers(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	for _, tc := range []struct {
		pattern, suffix string
		want            bool
	}{
		{`[[:^upper:]][[:digit:]]$`, "a1", false},
		{`[[:^upper:]][[:digit:]]$`, "!1", true},
		{`[[:upper:]][[:digit:]]$`, "ſ1", true},
		{`[[:alnum:]][[:digit:]]$`, "ſ1", true},
		{`#[a-z][[:digit:]]$`, "#ſ1", true},
		{`#[a-z][[:digit:]]$`, "#İ1", false},
		{`#[ij][[:digit:]]$`, "#I1", true},
		{`#[ij][[:digit:]]$`, "#İ1", false},
		{`#[[:digit:]]i$`, "#1I", true},
		{`#[[:digit:]]i$`, "#1İ", false},
	} {
		t.Run(tc.pattern+"_"+tc.suffix, func(t *testing.T) {
			key := regexpCacheKey{pattern: tc.pattern, matchType: "i"}
			for _, pad := range []string{"", prefix} {
				subject := pad + tc.suffix
				matched, got, err := rs.regularSubstrWithMatchType(tc.pattern, subject, 1, 1, false, "i")
				require.NoError(t, err)
				require.Equal(t, tc.want, matched)
				re := rs.mp[key]
				require.NotNil(t, re)
				at, err := rs.regularInstrWithMatchType(tc.pattern, subject, 1, 1, 0, false, "i")
				require.NoError(t, err)
				replaced, err := rs.regularReplaceWithMatchType(tc.pattern, subject, "X", 1, 0, false, "i")
				require.NoError(t, err)
				if tc.want {
					require.Equal(t, tc.suffix, got)
					require.Equal(t, int64(len(pad)+1), at)
					require.Equal(t, pad+"X", replaced)
				} else {
					require.Empty(t, got)
					require.Zero(t, at)
					require.Equal(t, subject, replaced)
				}
				require.Same(t, re, rs.mp[key])
			}
		})
	}
	require.Empty(t, rs.icu)
}

func TestRegexpPosixUnicodeMatcherReuse(t *testing.T) {
	const pattern = `#[[:digit:]](?P<v>i)$`
	rs := newOpBuiltInRegexp().regMap
	key := regexpCacheKey{pattern: pattern, matchType: "i"}
	for _, size := range []int{3, regexp2MaxSubjectBytes - 1, regexp2MaxSubjectBytes, regexp2MaxSubjectBytes + 1} {
		subject := strings.Repeat("x", size-3) + "#1I"
		before := rs.mp[key]
		got, err := rs.regularMatchWithPureMatchType(pattern, subject, false, "i")
		require.NoError(t, err)
		require.True(t, got)
		require.NotNil(t, rs.mp[key])
		if before != nil {
			require.Same(t, before, rs.mp[key])
		}
	}
	require.Len(t, rs.mp, 1)
	require.Empty(t, rs.icu)
	for _, token := range []string{"[:alpha:]", "[:^alpha:]"} {
		_, _, err := translateUnicodePOSIX("[" + strings.Repeat(token, 1024) + "]")
		require.ErrorContains(t, err, "exceeds the maximum supported size")
	}
}

func TestRegexpPosixUnicodeLiteralHyphenAfterExpandedMember(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name, pattern, subject, matchType string
		binary                            bool
		want                              bool
	}{
		{name: "target_hyphen", pattern: `^[[:digit:][:space:]-+]$`, subject: "-", want: true},
		{name: "target_plus", pattern: `^[[:digit:][:space:]-+]$`, subject: "+", want: true},
		{name: "target_space", pattern: `^[[:digit:][:space:]-+]$`, subject: " ", want: true},
		{name: "target_nbsp", pattern: `^[[:digit:][:space:]-+]$`, subject: "\u00a0", want: true},
		{name: "target_digit", pattern: `^[[:digit:][:space:]-+]$`, subject: "1", want: true},
		{name: "target_nonmatch", pattern: `^[[:digit:][:space:]-+]$`, subject: "x", want: false},
		{name: "start_hyphen", pattern: `^[-+[:space:][:digit:]]$`, subject: "-", want: true},
		{name: "start_plus", pattern: `^[-+[:space:][:digit:]]$`, subject: "+", want: true},
		{name: "end_hyphen", pattern: `^[[:digit:][:space:]+-]$`, subject: "-", want: true},
		{name: "end_plus", pattern: `^[[:digit:][:space:]+-]$`, subject: "+", want: true},
		{name: "negated_hyphen", pattern: `^[^[:digit:][:space:]-+]$`, subject: "-", want: false},
		{name: "negated_space", pattern: `^[^[:digit:][:space:]-+]$`, subject: " ", want: false},
		{name: "negated_nonmatch", pattern: `^[^[:digit:][:space:]-+]$`, subject: "x", want: true},
		{name: "after_posix_hyphen", pattern: `^[[:space:]-a]$`, subject: "-", want: true},
		{name: "after_posix_letter", pattern: `^[[:space:]-a]$`, subject: "a", want: true},
		{name: "after_posix_plus_reject", pattern: `^[[:space:]-a]$`, subject: "+", want: false},
		{name: "between_posix", pattern: `^[[:digit:]-[:space:]]$`, subject: "-", want: true},
		{name: "escaped_hyphen", pattern: `^[[:digit:][:space:]\-+]$`, subject: "-", want: true},
		{name: "escaped_plus", pattern: `^[[:digit:][:space:]\-+]$`, subject: "+", want: true},
		{name: "real_range_a", pattern: `^[[:digit:]a-z[:space:]]$`, subject: "a", want: true},
		{name: "real_range_m", pattern: `^[[:digit:]a-z[:space:]]$`, subject: "m", want: true},
		{name: "real_range_hyphen_reject", pattern: `^[[:digit:]a-z[:space:]]$`, subject: "-", want: false},
		{name: "quoted_literal", pattern: `^\Q[[:digit:][:space:]-+]\E$`, subject: "[[:digit:][:space:]-+]", want: true},
		{name: "binary_hyphen", pattern: `^[[:digit:][:space:]-+]$`, subject: "-", binary: true, want: true},
		{name: "binary_space", pattern: `^[[:digit:][:space:]-+]$`, subject: " ", binary: true, want: true},
		{name: "binary_nbsp_reject", pattern: `^[[:digit:][:space:]-+]$`, subject: "\u00a0", binary: true, want: false},
		{name: "property_letter", pattern: `^[[:digit:][:space:]\p{Letter}-+]$`, subject: "é", matchType: "i", want: true},
		{name: "property_hyphen", pattern: `^[[:digit:][:space:]\p{Letter}-+]$`, subject: "-", matchType: "i", want: true},
		{name: "fold_case_compat_hyphen", pattern: `(?i)(?=.)^[[:upper:][:space:]-+]$`, subject: "-", want: true},
		{name: "fold_case_compat_plus", pattern: `(?i)(?=.)^[[:upper:][:space:]-+]$`, subject: "+", want: true},
		{name: "fold_case_compat_space", pattern: `(?i)(?=.)^[[:upper:][:space:]-+]$`, subject: " ", want: true},
		{name: "fold_case_compat_upper", pattern: `(?i)(?=.)^[[:upper:][:space:]-+]$`, subject: "A", want: true},
		{name: "fold_case_compat_digit_reject", pattern: `(?i)(?=.)^[[:upper:][:space:]-+]$`, subject: "1", want: false},
		{name: "fold_case_compat_negated", pattern: `(?i)(?=.)^[^[:upper:][:space:]-+]$`, subject: "1", want: true},
		{name: "fold_case_compat_negated_hyphen", pattern: `(?i)(?=.)^[^[:upper:][:space:]-+]$`, subject: "-", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	translated, changed, err := translateUnicodePOSIX(`^[[:digit:][:space:]-+]$`)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, `^[`+`\p{Nd}`+regexpRE2SpaceClass+`\-+]$`, translated)
	_, err = rs.regularMatchWithPureMatchType(`^[a-[:space:]z[:digit:]]$`, "a", false, "")
	require.Error(t, err)

	matched, got, err := rs.regularSubstrWithMatchType(`^[[:digit:][:space:]-+]$`, "-", 1, 1, false, "")
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "-", got)
	at, err := rs.regularInstrWithMatchType(`^[[:digit:][:space:]-+]$`, "-", 1, 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, int64(1), at)
	replaced, err := rs.regularReplaceWithMatchType(`^[[:digit:][:space:]-+]$`, "-", "X", 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, "X", replaced)
}
