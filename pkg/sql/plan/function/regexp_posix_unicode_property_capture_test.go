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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegexpPosixUnicodePropertyEscapeTokensAcrossSubjectSizes(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	for _, tc := range []struct {
		name, pattern, suffix, matchType string
		want                             bool
	}{
		{name: "short_positive", pattern: `#[[:digit:]](?P<v>\pL)$`, suffix: "#1é", matchType: "i", want: true},
		{name: "short_positive_unnamed", pattern: `#[[:digit:]]\pL$`, suffix: "#1é", matchType: "i", want: true},
		{name: "short_positive_ascii", pattern: `#[[:digit:]](?P<v>\pL)$`, suffix: "#1E", matchType: "i", want: true},
		{name: "short_positive_nonmatch", pattern: `#[[:digit:]](?P<v>\pL)$`, suffix: "#11", matchType: "i", want: false},
		{name: "short_negated", pattern: `#[[:digit:]](?P<v>\PL)$`, suffix: "#11", matchType: "i", want: true},
		{name: "short_negated_nonmatch", pattern: `#[[:digit:]](?P<v>\PL)$`, suffix: "#1é", matchType: "i", want: false},
		{name: "short_number", pattern: `#[[:digit:]](?P<v>\pN)$`, suffix: "#1١", matchType: "i", want: true},
		{name: "braced_positive", pattern: `#[[:digit:]](?P<v>\p{L})$`, suffix: "#1é", matchType: "i", want: true},
		{name: "braced_negated", pattern: `#[[:digit:]](?P<v>\P{L})$`, suffix: "#11", matchType: "i", want: true},
		{name: "class_positive", pattern: `#[[:digit:]](?P<v>[\pL])$`, suffix: "#1é", matchType: "i", want: true},
		{name: "class_negated", pattern: `#[[:digit:]](?P<v>[\PL])$`, suffix: "#11", matchType: "i", want: true},
		{name: "scoped_sensitive", pattern: `#[[:digit:]](?P<v>(?-i:\pL))$`, suffix: "#1é", matchType: "i", want: true},
		{name: "case_sensitive", pattern: `#[[:digit:]](?P<v>\pL)$`, suffix: "#1é", matchType: "", want: true},
		{name: "escaped_property_text", pattern: `#[[:digit:]](?P<v>\\pL)$`, suffix: `#1\pL`, matchType: "i", want: true},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.suffix, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_large", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, prefix+tc.suffix, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	for _, pattern := range []string{
		`#[[:digit:]](?P<v>\p)$`,
		`#[[:digit:]](?P<v>\p{)$`,
		`#[[:digit:]](?P<v>\p{NotAProperty})$`,
		`#[[:digit:]](?P<v>\pQ)$`,
	} {
		for _, subject := range []string{"#1é", prefix + "#1é"} {
			_, err := rs.regularMatchWithPureMatchType(pattern, subject, false, "i")
			require.Error(t, err, pattern)
		}
	}
	for _, tc := range []struct{ pattern, want string }{
		{pattern: `(?i)#[[:digit:]]\pL$`, want: `(?i)#[\p{Nd}]\pL$`},
		{pattern: `(?i)#[[:digit:]]\PL$`, want: `(?i)#[\p{Nd}]\PL$`},
		{pattern: `(?i)#[[:digit:]][\pL]$`, want: `(?i)#[\p{Nd}][\pL]$`},
	} {
		got, err := translateRegexp2Pattern(tc.pattern, false)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}

func TestRegexpPosixUnicodeRepeatedCaptureNamesAcrossSubjectSizes(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	const repeated = `#(?P<v>[[:digit:]])(?P<v>i)$`
	for _, tc := range []struct {
		name, pattern, suffix, replacement, matchType, want string
		ordinaryError, largeError                           string
		binary                                              bool
	}{
		{name: "positional_and_first_name", pattern: repeated, suffix: "#1I", replacement: `$1/$2/${v}`, matchType: "i", want: "1/I/1"},
		{name: "numeric_braces", pattern: repeated, suffix: "#1I", replacement: `${1}/${2}/${v}`, matchType: "i", ordinaryError: "invalid replacement template", largeError: "invalid replacement template"},
		{name: "literal_dollar", pattern: repeated, suffix: "#1I", replacement: `$$$1/${v}/$2`, matchType: "i", ordinaryError: "invalid replacement template", largeError: "invalid replacement template"},
		{name: "literal_escape", pattern: repeated, suffix: "#1I", replacement: `\$$1/${v}/$2`, matchType: "i", want: "$1/1/I"},
		{name: "angle_openers", pattern: `#(?<v>[[:digit:]])(?<v>i)$`, suffix: "#1I", replacement: `$1/$2/${v}`, matchType: "i", want: "1/I/1", largeError: "regular expression subject exceeds the maximum supported size"},
		{name: "quote_openers", pattern: `#(?'v'[[:digit:]])(?'v'i)$`, suffix: "#1I", replacement: `$1/$2/${v}`, matchType: "i", want: "1/I/1"},
		{name: "mixed_unnamed", pattern: `#(?P<v>[[:digit:]])(i)(?P<v>)$`, suffix: "#1I", replacement: `$1/$2/$3/${v}`, matchType: "i", want: "1/I//1"},
		{name: "unmatched_optional", pattern: `#(?P<v>[[:digit:]])(?P<v>X)?$`, suffix: "#1", replacement: `$1/$2/${v}`, matchType: "i", want: "1//1"},
		{name: "quantified_first_capture", pattern: `#(?P<v>[[:digit:]])+(?P<v>i)$`, suffix: "#12I", replacement: `$1/$2/${v}`, matchType: "i", want: "2/I/2"},
		{name: "scoped_sensitive", pattern: `#(?P<v>[[:digit:]])(?P<v>(?-i:i))$`, suffix: "#1i", replacement: `$1/$2/${v}`, matchType: "i", want: "1/i/1"},
		{name: "case_sensitive", pattern: repeated, suffix: "#1i", replacement: `$1/$2/${v}`, matchType: "", want: "1/i/1"},
		{name: "binary", pattern: repeated, suffix: "#1I", replacement: `$1/$2/${v}`, matchType: "i", want: "1/I/1", binary: true},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularReplaceWithMatchType(tc.pattern, tc.suffix, tc.replacement, 1, 0, tc.binary, tc.matchType)
			if tc.ordinaryError != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.ordinaryError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_large", func(t *testing.T) {
			got, err := rs.regularReplaceWithMatchType(tc.pattern, prefix+tc.suffix, tc.replacement, 1, 0, tc.binary, tc.matchType)
			if tc.largeError != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.largeError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, prefix+tc.want, got)
		})
	}

	t.Run("consumers_and_cache", func(t *testing.T) {
		for _, large := range []bool{false, true} {
			subject := "#1I"
			if large {
				subject = prefix + subject
			}
			matched, err := rs.regularMatchWithPureMatchType(repeated, subject, false, "i")
			require.NoError(t, err)
			require.True(t, matched)
			matched, got, err := rs.regularSubstrWithMatchType(repeated, subject, 1, 1, false, "i")
			require.NoError(t, err)
			require.True(t, matched)
			require.Equal(t, "#1I", got)
			at, err := rs.regularInstrWithMatchType(repeated, subject, 1, 1, 0, false, "i")
			require.NoError(t, err)
			require.Equal(t, int64(len(subject)-len("#1I")+1), at)
		}
		key := regexpCacheKey{pattern: repeated, matchType: "i"}
		matcher := rs.mp[key]
		require.NotNil(t, matcher)
		require.Equal(t, 2, matcher.NumSubexp())
		require.Equal(t, 1, matcher.SubexpIndex("v"))

		cacheEntries := len(rs.mp)
		for range 3 {
			got, err := rs.regularReplaceWithMatchType(repeated, "#1I", `$1/$2/${v}`, 1, 0, false, "i")
			require.NoError(t, err)
			require.Equal(t, "1/I/1", got)
		}
		require.Same(t, matcher, rs.mp[key])

		require.Len(t, rs.mp, cacheEntries)
	})
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}

func TestRegexpPosixUnicodeRepeatedCaptureNameSyntaxControls(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	for _, tc := range []struct {
		name, pattern, subject, replacement, want string
		largeError                                string
	}{
		{name: "literal_backslash", pattern: `#(?P<v>[[:digit:]])(?P<v>i)\\k<v>$`, subject: `#1I\k<v>`, replacement: `$1/$2/${v}`, want: "1/I/1"},
		{name: "quoted_literal", pattern: `#(?P<v>[[:digit:]])(?P<v>i)\Q\k<v>\E$`, subject: `#1I\k<v>`, replacement: `$1/$2/${v}`, want: "1/I/1"},
		{name: "class_literal", pattern: `#(?P<v>[[:digit:]])(?P<v>i)[\\k<v>]+$`, subject: `#1I\k<v>`, replacement: `$1/$2/${v}`, want: "1/I/1"},
		{name: "x_comment", pattern: "(?x)[#](?P<v>[[:digit:]])(?P<v>i)# \\k<v>\n$", subject: "#1I", replacement: `$1/$2/${v}`, want: "1/I/1", largeError: "regular expression subject exceeds the maximum supported size"},
		{name: "user_defined_collision", pattern: `#(?P<v>[[:digit:]])(?P<v>i)(?P<MoDup2>X)$`, subject: "#1IX", replacement: `$1/$2/$3/${v}/${MoDup2}`, want: "1/I/X/1/X"},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularReplaceWithMatchType(tc.pattern, tc.subject, tc.replacement, 1, 0, false, "i")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_large", func(t *testing.T) {
			got, err := rs.regularReplaceWithMatchType(tc.pattern, prefix+tc.subject, tc.replacement, 1, 0, false, "i")
			if tc.largeError != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.largeError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, prefix+tc.want, got)
		})
	}

	t.Run("true_named_backreference", func(t *testing.T) {
		pattern := `#(?P<v>[[:digit:]])(?P<v>i)\k<v>$`
		matched, err := rs.regularMatchWithPureMatchType(pattern, "#1II", false, "i")
		require.NoError(t, err)
		require.True(t, matched)
		_, err = rs.regularMatchWithPureMatchType(pattern, prefix+"#1II", false, "i")
		require.Error(t, err)
		require.Contains(t, err.Error(), "regular expression subject exceeds the maximum supported size")
	})

	t.Run("undefined_synthetic_reference", func(t *testing.T) {
		pattern := `#(?P<v>[[:digit:]])(?P<v>i)\k<MoDup2>$`
		_, err := rs.regularMatchWithPureMatchType(pattern, "#1II", false, "i")
		require.Error(t, err)
	})

	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}

func TestRegexpPosixUnicodePropertyFolding(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	large := strings.Repeat("x", regexp2MaxSubjectBytes)
	for _, tc := range []struct {
		property, suffix, flags string
		want                    bool
	}{
		{`\p{Lt}`, "A", "i", false},
		{`\p{Lt}`, "Ǆ", "i", true},
		{`\p{Lt}`, "ǅ", "", true},
		{`\p{Lt}`, "ǆ", "i", true},
		{`\p{Lt}`, "ǆ", "", false},
		{`\P{Lt}`, "A", "i", true},
		{`\P{Lt}`, "Ǆ", "i", false},
		{`\p{Letter}`, "é", "i", true},
		{`\p{Letter}`, "7", "i", false},
		{`\p{Lu}`, "a", "i", true},
	} {
		pattern := `#[[:digit:]]` + tc.property + "$"
		for _, prefix := range []string{"", large} {
			got, err := rs.regularMatchWithPureMatchType(pattern, prefix+"#１"+tc.suffix, false, tc.flags)
			if assert.NoError(t, err, "%q flags=%q prefix=%d", pattern, tc.flags, len(prefix)) {
				assert.Equal(t, tc.want, got, "%q suffix=%q flags=%q prefix=%d", pattern, tc.suffix, tc.flags, len(prefix))
			}
		}
	}
}

func TestRegexpPosixUnicodeMalformedNestedSubtraction(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, pattern := range []string{
		`^(?<v>x)[^[:digit:]-[0]`,
		`^(?<v>x)[^[:upper:][:digit:]-[0]`,
	} {
		for _, matchType := range []string{"", "i"} {
			for _, subject := range []string{"x0", "x1", "x!"} {
				_, err := rs.regularMatchWithPureMatchType(pattern, subject, false, matchType)
				assert.Error(t, err, "pattern=%q subject=%q flags=%q", pattern, subject, matchType)
			}
		}
	}
}

func TestRegexpPosixUnicodeNestedSubtraction(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	const target = `^(?<v>[[:upper:][:digit:]-[0]])$`
	for _, tc := range []struct {
		name, pattern, subject, matchType string
		binary, want                      bool
	}{
		{name: "target_one", pattern: target, subject: "1", matchType: "i", want: true},
		{name: "target_zero", pattern: target, subject: "0", matchType: "i", want: false},
		{name: "target_trailing_bracket", pattern: target, subject: "1]", matchType: "i", want: false},
		{name: "target_other_digit", pattern: target, subject: "2", matchType: "i", want: true},
		{name: "target_upper", pattern: target, subject: "A", matchType: "i", want: true},
		{name: "target_lower", pattern: target, subject: "a", matchType: "i", want: true},
		{name: "case_sensitive_one", pattern: target, subject: "1", matchType: "", want: true},
		{name: "case_sensitive_zero", pattern: target, subject: "0", matchType: "", want: false},
		{name: "case_sensitive_upper", pattern: target, subject: "A", matchType: "", want: true},
		{name: "case_sensitive_lower", pattern: target, subject: "a", matchType: "", want: false},
		{name: "binary_one", pattern: target, subject: "1", matchType: "i", binary: true, want: true},
		{name: "binary_zero", pattern: target, subject: "0", matchType: "i", binary: true, want: false},
		{name: "nested_empty_subtractor_zero", pattern: `^(?<v>[[:digit:]-[0-[0]]])$`, subject: "0", matchType: "i", want: true},
		{name: "nested_empty_subtractor_one", pattern: `^(?<v>[[:digit:]-[0-[0]]])$`, subject: "1", matchType: "i", want: true},
		{name: "outer_negation_zero", pattern: `^(?<v>[^[:upper:][:digit:]-[0]])$`, subject: "0", matchType: "i", want: true},
		{name: "nested_nonalpha_digit", pattern: `^(?<v>[[:digit:]-[[:^alpha:]]])$`, subject: "1", matchType: "", want: false},
		{name: "nested_nonalpha_zero", pattern: `^(?<v>[[:digit:]-[[:^alpha:]]])$`, subject: "0", matchType: "", want: false},
		{name: "nested_nonalpha_punctuation", pattern: `^(?<v>[[:digit:]-[[:^alpha:]]])$`, subject: "!", matchType: "", want: false},
		{name: "outer_nested_nonalpha_digit", pattern: `^(?<v>[^[:digit:]-[[:^alpha:]]])$`, subject: "1", matchType: "", want: true},
		{name: "outer_nested_nonalpha_punctuation", pattern: `^(?<v>[^[:digit:]-[[:^alpha:]]])$`, subject: "!", matchType: "", want: true},
		{name: "alpha_subtract_nonalpha_digit", pattern: `^(?<v>[[:alpha:]-[[:^alpha:]]])$`, subject: "1", matchType: "", want: false},
		{name: "alpha_subtract_nonalpha_letter", pattern: `^(?<v>[[:alpha:]-[[:^alpha:]]])$`, subject: "A", matchType: "", want: true},
		{name: "alpha_subtract_nonalpha_unicode_letter", pattern: `^(?<v>[[:alpha:]-[[:^alpha:]]])$`, subject: "é", matchType: "", want: true},
		{name: "upper_subtract_nonalpha_digit", pattern: `^(?<v>[[:upper:]-[[:^alpha:]]])$`, subject: "1", matchType: "", want: false},
		{name: "upper_subtract_nonalpha_upper", pattern: `^(?<v>[[:upper:]-[[:^alpha:]]])$`, subject: "A", matchType: "", want: true},
		{name: "upper_subtract_nonalpha_lower", pattern: `^(?<v>[[:upper:]-[[:^alpha:]]])$`, subject: "a", matchType: "", want: false},
		{name: "escaped_hyphen_digit", pattern: `^(?<v>[[:digit:]\-[[:^alpha:]]])$`, subject: "1", matchType: "", want: true},
		{name: "escaped_hyphen_punctuation", pattern: `^(?<v>[[:digit:]\-[[:^alpha:]]])$`, subject: "!", matchType: "", want: true},
		{name: "escaped_hyphen_literal", pattern: `^(?<v>[[:digit:]\-[[:^alpha:]]])$`, subject: "-", matchType: "", want: true},
		{name: "escaped_hyphen_letter", pattern: `^(?<v>[[:digit:]\-[[:^alpha:]]])$`, subject: "A", matchType: "", want: false},
		{name: "escaped_hyphen_union_digit", pattern: `^(?<v>[[:digit:]\-[:^alpha:]])$`, subject: "1", matchType: "", want: true},
		{name: "escaped_hyphen_union_literal", pattern: `^(?<v>[[:digit:]\-[:^alpha:]])$`, subject: "-", matchType: "", want: true},
		{name: "escaped_hyphen_union_letter", pattern: `^(?<v>[[:digit:]\-[:^alpha:]])$`, subject: "A", matchType: "", want: false},
		{name: "escaped_hyphen_posix_union_lower_sensitive", pattern: `^(?<v>[[:digit:]\-[:^alpha:]])$`, subject: "a", matchType: "", want: false},
		{name: "escaped_hyphen_posix_union_lower_folded", pattern: `^(?<v>[[:digit:]\-[:^alpha:]])$`, subject: "a", matchType: "i", want: false},
		{name: "escaped_hyphen_trailing_dash_b_sensitive", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "b", matchType: "", want: false},
		{name: "escaped_hyphen_trailing_dash_a_sensitive", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "a", matchType: "", want: true},
		{name: "escaped_hyphen_trailing_dash_c_sensitive", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "c", matchType: "", want: true},
		{name: "escaped_hyphen_trailing_dash_literal_sensitive", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "-", matchType: "", want: true},
		{name: "escaped_hyphen_trailing_dash_digit_sensitive", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "1", matchType: "", want: true},
		{name: "escaped_hyphen_trailing_dash_b_folded", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "b", matchType: "i", want: false},
		{name: "escaped_hyphen_trailing_dash_a_folded", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "a", matchType: "i", want: true},
		{name: "escaped_hyphen_trailing_dash_c_folded", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "c", matchType: "i", want: true},
		{name: "escaped_hyphen_trailing_dash_literal_folded", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "-", matchType: "i", want: true},
		{name: "escaped_hyphen_trailing_dash_digit_folded", pattern: `^(?<v>[[:digit:]\-[a-]c])$`, subject: "1", matchType: "i", want: true},
		{name: "escaped_hyphen_posix_union_colon_sensitive", pattern: `^(?<v>[[:digit:]\-[:^alpha:]])$`, subject: ":", matchType: "", want: true},
		{name: "escaped_hyphen_posix_union_colon_folded", pattern: `^(?<v>[[:digit:]\-[:^alpha:]])$`, subject: ":", matchType: "i", want: true},
		{name: "outer_negation_one", pattern: `^(?<v>[^[:upper:][:digit:]-[0]])$`, subject: "1", matchType: "i", want: false},
		{name: "outer_negation_lower", pattern: `^(?<v>[^[:upper:][:digit:]-[0]])$`, subject: "a", matchType: "i", want: false},
		{name: "outer_negation_punctuation", pattern: `^(?<v>[^[:upper:][:digit:]-[0]])$`, subject: "!", matchType: "i", want: true},
		{name: "inner_negation_zero", pattern: `^(?<v>[[:upper:][:digit:]-[^0]])$`, subject: "0", matchType: "i", want: true},
		{name: "inner_negation_one", pattern: `^(?<v>[[:upper:][:digit:]-[^0]])$`, subject: "1", matchType: "i", want: false},
		{name: "range_subtract_lower", pattern: `^(?<v>[a-z-[b]])$`, subject: "b", matchType: "i", want: false},
		{name: "range_subtract_upper", pattern: `^(?<v>[a-z-[b]])$`, subject: "B", matchType: "i", want: false},
		{name: "range_remaining_fold", pattern: `^(?<v>[a-z-[b]])$`, subject: "A", matchType: "i", want: true},
		{name: "literal_hyphen_posix_adjacency", pattern: `^[[:digit:]-[:space:]]$`, subject: "-", matchType: "i", want: true},
		{name: "literal_hyphen_after_expanded_member", pattern: `^[[:upper:][:space:]-+]$`, subject: "-", matchType: "i", want: true},
		{name: "escaped_union_upper_digit_sensitive_one", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "1", matchType: "", want: true},
		{name: "escaped_union_upper_digit_sensitive_trailing", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "1]", matchType: "", want: false},
		{name: "escaped_union_upper_digit_sensitive_hyphen", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "-", matchType: "", want: true},
		{name: "escaped_union_upper_digit_sensitive_lower", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "a", matchType: "", want: false},
		{name: "escaped_union_upper_digit_sensitive_zero", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "0", matchType: "", want: true},
		{name: "escaped_union_upper_digit_folded_one", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "1", matchType: "i", want: true},
		{name: "escaped_union_upper_digit_folded_trailing", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "1]", matchType: "i", want: false},
		{name: "escaped_union_upper_digit_folded_hyphen", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "-", matchType: "i", want: true},
		{name: "escaped_union_upper_digit_folded_lower", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "a", matchType: "i", want: true},
		{name: "escaped_union_upper_digit_folded_zero", pattern: `^(?<v>[[:upper:][:digit:]\-[0]])$`, subject: "0", matchType: "i", want: true},
		{name: "escaped_union_digit_a_sensitive_one", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "1", matchType: "", want: true},
		{name: "escaped_union_digit_a_sensitive_trailing", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "1]", matchType: "", want: false},
		{name: "escaped_union_digit_a_sensitive_hyphen", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "-", matchType: "", want: true},
		{name: "escaped_union_digit_a_sensitive_a", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "a", matchType: "", want: true},
		{name: "escaped_union_digit_a_sensitive_zero", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "0", matchType: "", want: true},
		{name: "escaped_union_digit_a_folded_one", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "1", matchType: "i", want: true},
		{name: "escaped_union_digit_a_folded_trailing", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "1]", matchType: "i", want: false},
		{name: "escaped_union_digit_a_folded_hyphen", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "-", matchType: "i", want: true},
		{name: "escaped_union_digit_a_folded_a", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "a", matchType: "i", want: true},
		{name: "escaped_union_digit_a_folded_zero", pattern: `^(?<v>[[:digit:]\-[a]])$`, subject: "0", matchType: "i", want: true},
		{name: "property_subtract_sensitive", pattern: `^(?<v>[\p{Lu}-[A]])$`, subject: "B", matchType: "", want: true},
		{name: "property_subtract_removed", pattern: `^(?<v>[\p{Lu}-[A]])$`, subject: "A", matchType: "", want: false},
		{name: "property_subtract_folded", pattern: `^(?<v>[\p{Lu}-[A]])$`, subject: "a", matchType: "i", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, tc.binary, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, class := range []string{`[[:upper:][:digit:]-[0]]`, `[[:digit:]-[0-[0]]]`, `[[:digit:]-[:space:]]`, `[[:digit:]\-[[:^alpha:]]]`, `[[:upper:][:digit:]\-[0]]`, `[[:digit:]\-[a]]`} {
		end, closed := regexpCharClassEndWithStatus(class, 0)
		require.True(t, closed, class)
		require.Equal(t, len(class), end, class)
		end, closed = skipRegexpClass(class, true)
		require.True(t, closed, class)
		require.Equal(t, len(class), end, class)
	}
	translated, err := translateRegexp2Pattern(`(?i)`+target, false)
	require.NoError(t, err)
	require.Equal(t, `(?i)^(?<v>[[:upper:]\p{Nd}-[0]])$`, translated)
	translated, err = translateRegexp2Pattern(`(?i)^(?<v>[^[:upper:][:digit:]-[0]])$`, false)
	require.NoError(t, err)
	require.Equal(t, `(?i)^(?<v>[\s\S-[[:upper:]\p{Nd}-[0]]])$`, translated)
	translated, err = translateRegexp2Pattern(`^(?<v>[[:digit:]-[[:^alpha:]]])$`, false)
	require.NoError(t, err)
	require.Equal(t, `^(?<v>[\p{Nd}-[`+regexpRE2NotAlphabetic+`]])$`, translated)
	translated, err = translateRegexp2Pattern(`^(?<v>[[:digit:]\-[[:^alpha:]]])$`, false)
	require.NoError(t, err)
	require.Equal(t, `^(?<v>[\p{Nd}\-`+regexpRE2NotAlphabetic+`])$`, translated)
	translated, err = translateRegexp2Pattern(`^(?<v>[[:digit:]\-[:^alpha:]])$`, false)
	require.NoError(t, err)
	require.Equal(t, `^(?<v>[\p{Nd}\-`+regexpRE2NotAlphabetic+`])$`, translated)
	translated, err = translateRegexp2Pattern(`^(?<v>[[:upper:][:digit:]\-[0]])$`, false)
	require.NoError(t, err)
	require.Equal(t, `^(?<v>[[:upper:]\p{Nd}\-0])$`, translated)
	translated, err = translateRegexp2Pattern(`^(?<v>[[:digit:]\-[a]])$`, false)
	require.NoError(t, err)
	require.Equal(t, `^(?<v>[\p{Nd}\-a])$`, translated)

	matched, got, err := rs.regularSubstrWithMatchType(target, "1", 1, 1, false, "i")
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "1", got)
	at, err := rs.regularInstrWithMatchType(target, "1", 1, 1, 0, false, "i")
	require.NoError(t, err)
	require.Equal(t, int64(1), at)
	replaced, err := rs.regularReplaceWithMatchType(target, "1", `<${v}>`, 1, 0, false, "i")
	require.NoError(t, err)
	require.Equal(t, "<1>", replaced)
	replaced, err = rs.regularReplaceWithMatchType(target, "0", `<${v}>`, 1, 0, false, "i")
	require.NoError(t, err)
	require.Equal(t, "0", replaced)

	key := regexpCacheKey{pattern: target, matchType: "i"}
	matcher := rs.icu[key]
	require.NotNil(t, matcher)
	cacheEntries := len(rs.icu)
	for range 3 {
		matched, err := rs.regularMatchWithPureMatchType(target, "1", false, "i")
		require.NoError(t, err)
		require.True(t, matched)
	}
	require.Same(t, matcher, rs.icu[key])
	require.Len(t, rs.icu, cacheEntries)

	for _, pattern := range []string{
		`^(?<v>[[:upper:][:digit:]-[0]x])$`,
		`^(?<v>[[:upper:][:digit:]-[0]$`,
		`^(?<v>x)[^[:digit:]-[0`,
		`^(?<v>x)[^[:upper:][:digit:]-[0`,
	} {
		_, err := rs.regularMatchWithPureMatchType(pattern, "1", false, "i")
		require.Error(t, err, pattern)
	}
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}
