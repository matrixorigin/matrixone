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

func TestRegexpPosixUnicodeTranslation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pattern string
		want    string
	}{
		{name: "alpha", pattern: `[[:alpha:]]`, want: `[\p{L}\p{Nl}\p{Other_Alphabetic}]`},
		{name: "digit", pattern: `[[:digit:]]`, want: `[\p{Nd}]`},
		{name: "negated_alpha", pattern: `[[:^alpha:]]`, want: `[\s\S-[\p{L}\p{Nl}\p{Other_Alphabetic}]]`},
		{name: "negated_digit", pattern: `[^[:digit:]]`, want: `[^\p{Nd}]`},
		{name: "inner_negated_digit", pattern: `[[:^digit:]]`, want: `[\P{Nd}]`},
		{name: "mixed", pattern: `[_[:alpha:][:digit:]]`, want: `[_\p{L}\p{Nl}\p{Other_Alphabetic}\p{Nd}]`},
		{name: "mixed_inner_negated_alpha", pattern: `[x[:^alpha:]]`, want: `[\s\S-[\p{L}\p{Nl}\p{Other_Alphabetic}-[x\p{Nd}]]]`},
		{name: "outer_negated_mixed_inner_negated_alpha", pattern: `[^x[:^alpha:]]`, want: `[\p{L}\p{Nl}\p{Other_Alphabetic}-[x\p{Nd}]]`},
		{name: "inner_negated_alpha_with_digit", pattern: `[[:^alpha:][:digit:]]`, want: `[\s\S-[\p{L}\p{Nl}\p{Other_Alphabetic}-[\p{Nd}\p{Nd}]]]`},
		{name: "outer_negated_inner_negated_alpha_with_digit", pattern: `[^[:^alpha:][:digit:]]`, want: `[\p{L}\p{Nl}\p{Other_Alphabetic}-[\p{Nd}\p{Nd}]]`},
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

func TestRegexpPosixUnicodeRouting(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		pattern string
		binary  bool
		want    bool
	}{
		{name: "text_alpha", pattern: `[[:alpha:]]`, want: true},
		{name: "text_digit", pattern: `[[:digit:]]`, want: true},
		{name: "text_negated", pattern: `[[:^alpha:]]`, want: true},
		{name: "binary_alpha", pattern: `[[:alpha:]]`, binary: true, want: false},
		{name: "binary_digit", pattern: `[[:digit:]]`, binary: true, want: false},
		{name: "escaped_literal", pattern: `\Q[[:alpha:]]\E`, want: false},
		{name: "unrelated_class", pattern: `[[:alnum:]]`, want: false},
		{name: "unknown_class", pattern: `[[:unknown:]]`, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, rs.requiresRegexp2(tc.pattern, "", tc.binary))
		})
	}
}

func TestRegexpPosixUnicodeMatch(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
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
	require.NotNil(t, rs.icu)
	require.GreaterOrEqual(t, len(rs.icu), 2)
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}

func TestRegexpPosixUnicodeOperationsAndErrors(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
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
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}

func TestRegexpPosixUnicodeMixedClassRouting(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool
		route   bool
		want    bool
	}{
		{name: "space_then_alpha", pattern: `^[[:space:][:alpha:]]$`, subject: "é", route: true, want: true},
		{name: "alpha_then_space", pattern: `^[[:alpha:][:space:]]$`, subject: "é", route: true, want: true},
		{name: "punct_then_digit", pattern: `^[[:punct:][:digit:]]$`, subject: "١", route: true, want: true},
		{name: "digit_then_punct", pattern: `^[[:digit:][:punct:]]$`, subject: "١", route: true, want: true},
		{name: "outer_negated_space_alpha", pattern: `^[^[:space:][:alpha:]]$`, subject: "é", route: true, want: false},
		{name: "outer_negated_punct_digit", pattern: `^[^[:punct:][:digit:]]$`, subject: "١", route: true, want: false},
		{name: "space_control", pattern: `^[[:space:][:alpha:]]$`, subject: " ", route: true, want: true},
		{name: "punct_control", pattern: `^[[:punct:][:digit:]]$`, subject: "!", route: true, want: true},
		{name: "leading_literal_bracket_alpha", pattern: `^[][:space:][:alpha:]]$`, subject: "é", route: true, want: true},
		{name: "leading_literal_bracket", pattern: `^[][:space:][:alpha:]]$`, subject: "]", route: true, want: true},
		{name: "leading_literal_bracket_reversed", pattern: `^[][:alpha:][:space:]]$`, subject: "é", route: true, want: true},
		{name: "quoted_mixed_literal", pattern: `^\Q[[:space:][:alpha:]]\E$`, subject: "[[:space:][:alpha:]]", route: false, want: true},
		{name: "quoted_mixed_not_class", pattern: `^\Q[[:space:][:alpha:]]\E$`, subject: "é", route: false, want: false},
		{name: "escaped_literal", pattern: `^\[\[:space:]\[:alpha:\]\]$`, subject: "[[:space:][:alpha:]]", route: false, want: true},
		{name: "escaped_literal_not_class", pattern: `^\[\[:space:]\[:alpha:\]\]$`, subject: "é", route: false, want: false},
		{name: "non_target_space", pattern: `^[[:space:]]$`, subject: "é", route: false, want: false},
		{name: "non_target_punct", pattern: `^[[:punct:]]$`, subject: "١", route: false, want: false},
		{name: "binary_space_alpha_high_bytes", pattern: `^[[:space:][:alpha:]]$`, subject: "é", binary: true, route: false, want: false},
		{name: "binary_punct_digit_high_bytes", pattern: `^[[:punct:][:digit:]]$`, subject: "١", binary: true, route: false, want: false},
		{name: "binary_space_control", pattern: `^[[:space:][:alpha:]]$`, subject: " ", binary: true, route: false, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.route, rs.requiresRegexp2(tc.pattern, "", tc.binary))
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	// An unknown token must not hide a later target from routing, but the
	// compiler still rejects the unknown class.
	require.True(t, rs.requiresRegexp2(`^[[:unknown:][:alpha:]]$`, "", false))
	_, err := rs.regularMatchWithMode(`^[[:unknown:][:alpha:]]$`, "é", false)
	require.Error(t, err)
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}

func TestRegexpPosixUnicodeAlphabetic(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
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
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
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
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	escapedBracketPattern := "^[^" + `\]` + `[:alpha:]]$`
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool
		route   bool
		want    bool
	}{
		{name: "negated_bracket_alpha_letter", pattern: `^[^][:alpha:]]$`, subject: "é", route: true, want: false},
		{name: "negated_bracket_alpha_bracket", pattern: `^[^][:alpha:]]$`, subject: "]", route: true, want: false},
		{name: "negated_bracket_alpha_digit", pattern: `^[^][:alpha:]]$`, subject: "1", route: true, want: true},
		{name: "negated_bracket_digit_unicode", pattern: `^[^][:digit:]]$`, subject: "١", route: true, want: false},
		{name: "negated_bracket_digit_letter", pattern: `^[^][:digit:]]$`, subject: "x", route: true, want: true},
		{name: "escaped_bracket_alpha_digit", pattern: escapedBracketPattern, subject: "1", route: true, want: true},
		{name: "escaped_bracket_alpha_bracket", pattern: escapedBracketPattern, subject: "]", route: true, want: false},
		{name: "escaped_bracket_alpha_letter", pattern: escapedBracketPattern, subject: "é", route: true, want: false},
		{name: "second_caret_is_literal", pattern: `^[^^]$`, subject: "1", route: false, want: true},
		{name: "second_caret_rejects_caret", pattern: `^[^^]$`, subject: "^", route: false, want: false},
		{name: "binary_negated_bracket_digit", pattern: `^[^][:alpha:]]$`, subject: "1", binary: true, route: false, want: true},
		{name: "binary_negated_bracket_bracket", pattern: `^[^][:alpha:]]$`, subject: "]", binary: true, route: false, want: false},
		{name: "binary_negated_bracket_alpha", pattern: `^[^][:alpha:]]$`, subject: "e", binary: true, route: false, want: false},
		{name: "caret_literal_x", pattern: `^[[:^alpha:]^x]$`, subject: "x", route: true, want: true},
		{name: "caret_literal_caret", pattern: `^[[:^alpha:]^x]$`, subject: "^", route: true, want: true},
		{name: "caret_literal_digit", pattern: `^[[:^alpha:]^x]$`, subject: "1", route: true, want: true},
		{name: "caret_literal_rejects_y", pattern: `^[[:^alpha:]^x]$`, subject: "y", route: true, want: false},
		{name: "caret_literal_rejects_other_alpha", pattern: `^[[:^alpha:]^x]$`, subject: "é", route: true, want: false},
		{name: "outer_caret_rejects_x", pattern: `^[^[:^alpha:]^x]$`, subject: "x", route: true, want: false},
		{name: "outer_caret_rejects_caret", pattern: `^[^[:^alpha:]^x]$`, subject: "^", route: true, want: false},
		{name: "outer_caret_rejects_digit", pattern: `^[^[:^alpha:]^x]$`, subject: "1", route: true, want: false},
		{name: "outer_caret_accepts_y", pattern: `^[^[:^alpha:]^x]$`, subject: "y", route: true, want: true},
		{name: "outer_caret_accepts_other_alpha", pattern: `^[^[:^alpha:]^x]$`, subject: "é", route: true, want: true},
		{name: "repeated_caret_and_digit", pattern: `^(?:[[:^alpha:]^x])+$`, subject: "x^1", route: true, want: true},
		{name: "repeated_caret_rejects_other_alpha", pattern: `^(?:[[:^alpha:]^x])+$`, subject: "xy", route: true, want: false},
		{name: "existing_range_y", pattern: `^[[:^alpha:]a-z]$`, subject: "y", route: true, want: true},
		{name: "existing_range_rejects_other_alpha", pattern: `^[[:^alpha:]a-z]$`, subject: "é", route: true, want: false},
		{name: "existing_range_digit", pattern: `^[[:^alpha:]a-z]$`, subject: "1", route: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.route, rs.requiresRegexp2(tc.pattern, "", tc.binary))
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	// The hyphen cannot form a range with a POSIX token. Removing that token
	// must not turn the original syntax error into a valid a-z range.
	_, err := rs.regularMatchWithPureMatchType(`^[a-[:^alpha:]z]$`, "1", false, "")
	require.Error(t, err)
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}

func TestRegexpPosixUnicodeOrdinaryClassMembers(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		binary  bool
		route   bool
		want    bool
	}{
		{name: "review_dot_digit", pattern: `^[[.a][[:digit:]]$`, subject: ".١", route: true, want: true},
		{name: "reordered_dot_digit", pattern: `^[.a[][[:digit:]]$`, subject: ".١", route: true, want: true},
		{name: "dot_digit_rejects_first_member", pattern: `^[[.a][[:digit:]]$`, subject: "x١", route: true, want: false},
		{name: "dot_digit_rejects_alpha", pattern: `^[[.a][[:digit:]]$`, subject: ".é", route: true, want: false},
		{name: "equals_digit", pattern: `^[[=a][[:digit:]]$`, subject: "=١", route: true, want: true},
		{name: "reordered_equals_digit", pattern: `^[=a[][[:digit:]]$`, subject: "=١", route: true, want: true},
		{name: "review_dot_lookahead", pattern: `^[[.a](?=x)x$`, subject: ".x", route: true, want: true},
		{name: "equals_lookahead", pattern: `^[[=a](?=x)x$`, subject: "=x", route: true, want: true},
		{name: "negated_dot_digit", pattern: `^[^[.a][[:digit:]]$`, subject: "x١", route: true, want: true},
		{name: "negated_dot_rejects_member", pattern: `^[^[.a][[:digit:]]$`, subject: ".١", route: true, want: false},
		{name: "multiple_classes", pattern: `^[[.a][=b][[:alpha:]][[:digit:]]$`, subject: ".bé١", route: true, want: true},
		{name: "multiple_classes_rejects_extra", pattern: `^[[.a][=b][[:alpha:]][[:digit:]]$`, subject: ".bxé١", route: true, want: false},
		{name: "repeated_ordinary_openers", pattern: `^[[.[.[=a][[:digit:]]$`, subject: ".١", route: true, want: true},
		{name: "escaped_open", pattern: `^[\[.a][[:digit:]]$`, subject: "[١", route: true, want: true},
		{name: "quoted_literal", pattern: `^\Q[[.a]\E[[:digit:]]$`, subject: "[[.a]١", route: true, want: true},
		{name: "binary_dot_ascii", pattern: `^[[.a][[:digit:]]$`, subject: ".1", binary: true, route: false, want: true},
		{name: "binary_dot_unicode", pattern: `^[[.a][[:digit:]]$`, subject: ".١", binary: true, route: false, want: false},
		{name: "binary_equals_ascii", pattern: `^[[=a][[:digit:]]$`, subject: "=1", binary: true, route: false, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.route, rs.requiresRegexp2(tc.pattern, "", tc.binary))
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
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}
