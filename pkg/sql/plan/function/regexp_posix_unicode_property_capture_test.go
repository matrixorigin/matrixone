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

func TestRegexpCompatibilityCategoryUnion(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name, pattern, subject, matchType string
		want                              bool
	}{
		{name: "target_order", pattern: `^(?<v>[\P{Lu}[:alpha:]])$`, subject: "A", want: true},
		{name: "reversed_order", pattern: `^(?<v>[[:alpha:]\P{Lu}])$`, subject: "A", want: true},
		{name: "unicode_target_order", pattern: `^(?<v>[\P{Lu}[:alpha:]])$`, subject: "É", want: true},
		{name: "complement_only_rejects", pattern: `^(?<v>[\P{Lu}])$`, subject: "A", want: false},
		{name: "later_member_rejects", pattern: `^(?<v>[\P{Lu}[:digit:]])$`, subject: "A", want: false},
		{name: "outer_negation", pattern: `^(?<v>[^\P{Lu}[:alpha:]])$`, subject: "A", want: false},
		{name: "repeated_complements", pattern: `^(?<v>[^\P{Lu}\P{Ll}])$`, subject: "A", want: false},
		{name: "space_category_union", pattern: `^(?<v>[\S[:space:]])$`, subject: " ", want: true},
		{name: "word_category_union", pattern: `^(?<v>[\W[:alpha:]])$`, subject: "A", want: true},
		{name: "case_folded_control", pattern: `^(?<v>[\P{Lu}[:alpha:]])$`, subject: "A", matchType: "i", want: true},
		{name: "ordinary_re2_control", pattern: `^[[:alpha:]]$`, subject: "A", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	const target = `^(?<v>[\P{Lu}[:alpha:]])$`
	matched, got, err := rs.regularSubstrWithMatchType(target, "A", 1, 1, false, "")
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "A", got)
	at, err := rs.regularInstrWithMatchType(target, "A", 1, 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, int64(1), at)
	replaced, err := rs.regularReplaceWithMatchType(target, "A", `<${v}>`, 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, "<A>", replaced)
}

func TestRegexpCompatibilityFoldedWhiteSpace(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	const target = `^(?<v>[[:upper:][:digit:]\p{White_Space}])$`
	for _, tc := range []struct {
		name, pattern, subject, matchType string
		want                              bool
	}{
		{name: "space_folded", pattern: target, subject: " ", matchType: "i", want: true},
		{name: "space_sensitive", pattern: target, subject: " ", want: true},
		{name: "zs_nbsp_folded", pattern: target, subject: "\u00a0", matchType: "i", want: true},
		{name: "zs_nbsp_sensitive", pattern: target, subject: "\u00a0", want: true},
		{name: "lower_sensitive", pattern: target, subject: "a", want: false},
		{name: "lower_folded", pattern: target, subject: "a", matchType: "i", want: true},
		{name: "punctuation_sensitive", pattern: target, subject: "!", want: false},
		{name: "punctuation_folded", pattern: target, subject: "!", matchType: "i", want: false},
		{name: "zs_property_control", pattern: `^(?<v>[[:upper:][:digit:]\p{Zs}])$`, subject: "\u00a0", matchType: "i", want: true},
		{name: "standalone_property_control", pattern: `^(?<v>\p{White_Space})$`, subject: " ", matchType: "i", want: true},
		{name: "complement_punctuation", pattern: `^(?<v>[[:upper:]\P{White_Space}])$`, subject: "!", matchType: "i", want: true},
		{name: "complement_space", pattern: `^(?<v>[[:upper:]\P{White_Space}])$`, subject: " ", matchType: "i", want: false},
		{name: "complement_sensitive", pattern: `^(?<v>[[:upper:]\P{White_Space}])$`, subject: "!", want: true},
		{name: "escaped_property_literal", pattern: `^(?<v>[[:upper:]\\p{White_Space}])$`, subject: `\`, matchType: "i", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	for _, matchType := range []string{"", "i"} {
		_, err := rs.regularMatchWithPureMatchType(`^(?<v>[[:upper:]\p{WhiteSpace}])$`, " ", false, matchType)
		require.Error(t, err)
	}

	matched, got, err := rs.regularSubstrWithMatchType(target, " ", 1, 1, false, "i")
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, " ", got)
	at, err := rs.regularInstrWithMatchType(target, " ", 1, 1, 0, false, "i")
	require.NoError(t, err)
	require.Equal(t, int64(1), at)
	replaced, err := rs.regularReplaceWithMatchType(target, " ", `<${v}>`, 1, 0, false, "i")
	require.NoError(t, err)
	require.Equal(t, "< >", replaced)

	key := regexpCacheKey{pattern: target, matchType: "i"}
	matcher := rs.icu[key]
	require.NotNil(t, matcher)
	cacheEntries := len(rs.icu)
	for range 3 {
		matched, err := rs.regularMatchWithPureMatchType(target, " ", false, "i")
		require.NoError(t, err)
		require.True(t, matched)
	}
	require.Same(t, matcher, rs.icu[key])
	require.Len(t, rs.icu, cacheEntries)
}

func TestRegexpCompatibilityFoldedBinaryProperties(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	const (
		dash            = `^(?<v>[[:upper:][:digit:]\p{Dash}])$`
		dashComplement  = `^(?<v>[[:ascii:]\P{Dash}])$`
		other           = `^(?<v>[[:ascii:]\p{Other_Alphabetic}])$`
		otherComplement = `^(?<v>[[:ascii:]\P{Other_Alphabetic}])$`
	)
	for _, tc := range []struct {
		name, pattern, subject, matchType string
		want                              bool
	}{
		{name: "dash_folded", pattern: dash, subject: "\u2014", matchType: "i", want: true},
		{name: "dash_sensitive", pattern: dash, subject: "\u2014", want: true},
		{name: "dash_upper_folded", pattern: dash, subject: "A", matchType: "i", want: true},
		{name: "dash_digit_sensitive", pattern: dash, subject: "1", want: true},
		{name: "dash_lower_sensitive", pattern: dash, subject: "a", want: false},
		{name: "dash_lower_folded", pattern: dash, subject: "a", matchType: "i", want: true},
		{name: "dash_punctuation_folded", pattern: dash, subject: "#", matchType: "i", want: false},
		{name: "dash_complement_folded", pattern: dashComplement, subject: "\u2014", matchType: "i", want: false},
		{name: "dash_complement_sensitive", pattern: dashComplement, subject: "\u2014", want: false},
		{name: "dash_complement_snowman", pattern: dashComplement, subject: "\u2603", matchType: "i", want: true},
		{name: "dash_outer_folded", pattern: `^(?<v>[^[:ascii:]\P{Dash}])$`, subject: "\u2014", matchType: "i", want: true},
		{name: "dash_outer_sensitive", pattern: `^(?<v>[^[:ascii:]\P{Dash}])$`, subject: "\u2014", want: true},
		{name: "dash_outer_snowman", pattern: `^(?<v>[^[:ascii:]\P{Dash}])$`, subject: "\u2603", matchType: "i", want: false},
		{name: "other_combining_folded", pattern: other, subject: "\u0345", matchType: "i", want: true},
		{name: "other_combining_sensitive", pattern: other, subject: "\u0345", want: true},
		{name: "other_capital_iota_folded", pattern: other, subject: "\u0399", matchType: "i", want: true},
		{name: "other_capital_iota_sensitive", pattern: other, subject: "\u0399", want: false},
		{name: "other_small_iota_folded", pattern: other, subject: "\u03b9", matchType: "i", want: true},
		{name: "other_small_iota_sensitive", pattern: other, subject: "\u03b9", want: false},
		{name: "other_ascii_folded", pattern: other, subject: "A", matchType: "i", want: true},
		{name: "other_snowman_folded", pattern: other, subject: "\u2603", matchType: "i", want: false},
		{name: "other_complement_combining_folded", pattern: otherComplement, subject: "\u0345", matchType: "i", want: false},
		{name: "other_complement_combining_sensitive", pattern: otherComplement, subject: "\u0345", want: false},
		{name: "other_complement_capital_iota_folded", pattern: otherComplement, subject: "\u0399", matchType: "i", want: false},
		{name: "other_complement_capital_iota_sensitive", pattern: otherComplement, subject: "\u0399", want: true},
		{name: "other_complement_small_iota_folded", pattern: otherComplement, subject: "\u03b9", matchType: "i", want: false},
		{name: "other_complement_small_iota_sensitive", pattern: otherComplement, subject: "\u03b9", want: true},
		{name: "other_complement_snowman", pattern: otherComplement, subject: "\u2603", matchType: "i", want: true},
		{name: "other_outer_capital_iota_folded", pattern: `^(?<v>[^[:ascii:]\P{Other_Alphabetic}])$`, subject: "\u0399", matchType: "i", want: true},
		{name: "other_outer_capital_iota_sensitive", pattern: `^(?<v>[^[:ascii:]\P{Other_Alphabetic}])$`, subject: "\u0399", want: false},
		{name: "other_outer_combining_folded", pattern: `^(?<v>[^[:ascii:]\P{Other_Alphabetic}])$`, subject: "\u0345", matchType: "i", want: true},
		{name: "escaped_property_text_folded", pattern: `^(?<v>[[:upper:]\\p{Dash}])$`, subject: `\`, matchType: "i", want: true},
		{name: "escaped_property_text_sensitive", pattern: `^(?<v>[[:upper:]\\p{Dash}])$`, subject: `\`, want: true},
		{name: "escaped_property_not_dash", pattern: `^(?<v>[[:upper:]\\p{Dash}])$`, subject: "\u2014", matchType: "i", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	for _, tc := range []struct {
		name, pattern, suffix, matchType string
		want                             bool
	}{
		{name: "dash", pattern: `(?<v>[[:upper:][:digit:]\p{Dash}])$`, suffix: "\u2014", matchType: "i", want: true},
		{name: "dash_sensitive", pattern: `(?<v>[[:upper:][:digit:]\p{Dash}])$`, suffix: "\u2014", want: true},
		{name: "other_folded_iota", pattern: `(?<v>[[:ascii:]\p{Other_Alphabetic}])$`, suffix: "\u0399", matchType: "i", want: true},
		{name: "other_sensitive_iota", pattern: `(?<v>[[:ascii:]\p{Other_Alphabetic}])$`, suffix: "\u0399", want: false},
		{name: "other_complement_folded_iota", pattern: `(?<v>[[:ascii:]\P{Other_Alphabetic}])$`, suffix: "\u0399", matchType: "i", want: false},
		{name: "other_complement_sensitive_iota", pattern: `(?<v>[[:ascii:]\P{Other_Alphabetic}])$`, suffix: "\u0399", want: true},
	} {
		t.Run(tc.name+"_ordinary", func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.suffix, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
		t.Run(tc.name+"_at_limit", func(t *testing.T) {
			atLimit := strings.Repeat("x", regexp2MaxSubjectBytes-len(tc.suffix)) + tc.suffix
			_, err := rs.regularMatchWithPureMatchType(tc.pattern, atLimit, false, tc.matchType)
			require.ErrorContains(t, err, "regular expression evaluation exceeds the maximum supported backtracking state")
		})
		t.Run(tc.name+"_above_limit", func(t *testing.T) {
			_, err := rs.regularMatchWithPureMatchType(tc.pattern, prefix+tc.suffix, false, tc.matchType)
			require.ErrorContains(t, err, "regular expression subject exceeds the maximum supported size")
		})
	}

	largeRE2, err := rs.regularMatchWithPureMatchType(`([[:upper:][:digit:]])$`, prefix+"A", false, "i")
	require.NoError(t, err)
	require.True(t, largeRE2)

	for _, matchType := range []string{"", "i"} {
		_, err := rs.regularMatchWithPureMatchType(`^(?<v>[[:upper:]\p{Definitely_Not_A_Property}])$`, "A", false, matchType)
		require.Error(t, err)
	}

	matched, got, err := rs.regularSubstrWithMatchType(dash, "\u2014", 1, 1, false, "i")
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "\u2014", got)
	at, err := rs.regularInstrWithMatchType(dash, "\u2014", 1, 1, 0, false, "i")
	require.NoError(t, err)
	require.Equal(t, int64(1), at)
	replaced, err := rs.regularReplaceWithMatchType(dash, "\u2014", `<${v}>`, 1, 0, false, "i")
	require.NoError(t, err)
	require.Equal(t, "<\u2014>", replaced)

	key := regexpCacheKey{pattern: dash, matchType: "i"}
	matcher := rs.icu[key]
	require.NotNil(t, matcher)
	cacheEntries := len(rs.icu)
	for range 3 {
		matched, err := rs.regularMatchWithPureMatchType(dash, "\u2014", false, "i")
		require.NoError(t, err)
		require.True(t, matched)
	}
	require.Same(t, matcher, rs.icu[key])
	require.Len(t, rs.icu, cacheEntries)
	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}

func TestRegexpCompatibilityFoldedBinaryPropertyBounds(t *testing.T) {
	for _, token := range []string{`\p{Other_Alphabetic}`, `\P{Other_Alphabetic}`} {
		member, err := translateRegexp2FoldProperties(token)
		require.NoError(t, err)
		require.NotEmpty(t, member)
		repetitions := regexp2MaxTranslatedPatternBytes/len(member) + 1
		_, err = translateRegexp2FoldProperties(strings.Repeat(token, repetitions))
		require.ErrorContains(t, err, "translated regular expression pattern exceeds the maximum supported size")
	}
}

func TestRegexpCompatibilityFoldedPropertyComplement(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, property := range []string{"Lu", "Ll", "Lt"} {
		pattern := `^(?<v>[\P{` + property + `}])$`
		for _, tc := range []struct {
			subject string
			want    bool
		}{
			{subject: "A", want: property == "Lt"},
			{subject: "a", want: property == "Lt"},
			{subject: "ℂ", want: property != "Lu"},
			{subject: "İ", want: property != "Lu"},
			{subject: "ı", want: property != "Ll"},
			{subject: "Ǆ", want: false},
			{subject: "ǅ", want: false},
			{subject: "ǆ", want: false},
			{subject: "1", want: true},
		} {
			t.Run(property+"/"+tc.subject, func(t *testing.T) {
				got, err := rs.regularMatchWithPureMatchType(pattern, tc.subject, false, "i")
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			})
		}
	}
	for _, tc := range []struct {
		name, pattern, subject, matchType string
		want                              bool
	}{
		{name: "standalone_folded_A", pattern: `^(?<v>\P{Lu})$`, subject: "A", matchType: "i", want: false},
		{name: "standalone_folded_a", pattern: `^(?<v>\P{Lu})$`, subject: "a", matchType: "i", want: false},
		{name: "standalone_sensitive_a", pattern: `^(?<v>\P{Lu})$`, subject: "a", want: true},
		{name: "class_folded_A", pattern: `^(?<v>[\P{Lu}])$`, subject: "A", matchType: "i", want: false},
		{name: "class_sensitive_a", pattern: `^(?<v>[\P{Lu}])$`, subject: "a", want: true},
		{name: "union_folded_A", pattern: `^(?<v>[\P{Lu}[:digit:]])$`, subject: "A", matchType: "i", want: false},
		{name: "union_reversed_folded_A", pattern: `^(?<v>[[:digit:]\P{Lu}])$`, subject: "A", matchType: "i", want: false},
		{name: "outer_folded_A", pattern: `^(?<v>[^\P{Lu}\P{Ll}])$`, subject: "A", matchType: "i", want: true},
		{name: "subtraction_folded_A", pattern: `^(?<v>[\P{Lu}-[1]])$`, subject: "A", matchType: "i", want: false},
		{name: "subtraction_folded_two", pattern: `^(?<v>[\P{Lu}-[2]])$`, subject: "2", matchType: "i", want: false},
		{name: "subtraction_folded_one", pattern: `^(?<v>[\P{Lu}-[2]])$`, subject: "1", matchType: "i", want: true},
		{name: "explicit_union_sensitive", pattern: `^(?<v>[\P{Lu}[:alpha:]])$`, subject: "A", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, false, tc.matchType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRegexpCompatibilityFoldedPropertyBoundaries(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		pattern, subject string
		want             bool
	}{
		{`^(?<v>[[:upper:]\p{White_Space}-+])$`, "-", true},
		{`^(?<v>[[:upper:]\p{White_Space}-+])$`, "+", true},
		{`^(?<v>[[:upper:]\p{White_Space}-+])$`, "0", false},
		{`^(?<v>[[:upper:]\P{Dash}-+])$`, "-", true},
		{`^(?<v>[[:upper:]a-z\p{White_Space}])$`, " ", true},
		{`^(?<v>[[:upper:]\-\p{White_Space}])$`, "-", true},
		{`(?<v>[[:upper:]\p{White_Space}])$`, strings.Repeat("0", (64<<10)-1) + " ", true},
	} {
		got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.subject, false, "i")
		require.NoError(t, err, tc.pattern)
		require.Equal(t, tc.want, got, tc.pattern)
	}
	// A property is a set, never the upper bound of a character range.
	_, err := rs.regularMatchWithPureMatchType(`^(?<v>[[:upper:]!-\p{Dash}])$`, "!", false, "i")
	require.Error(t, err)

	// The byte limit alone does not authorize an unbounded runner stack.
	_, err = rs.regularMatchWithPureMatchType(`(?<v>[[:upper:]\p{White_Space}])$`, strings.Repeat("0", regexp2MaxSubjectBytes-1)+" ", false, "i")
	require.ErrorContains(t, err, "backtracking state")
}

func TestRegexpCompatibilityFoldedPropertyRomanNumerals(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, prop := range []string{"Other_Lowercase", "Other_Uppercase"} {
		for _, extra := range []string{"", "[:ascii:]"} {
			for _, sign := range []string{"p", "P"} {
				pattern := "^(?<v>[\\" + sign + "{" + prop + "}[:digit:]" + extra + "])$"
				for _, subject := range []string{"Ⅰ", "ⅰ", "Ⅳ", "ⅳ", "①", "7"} {
					roman := subject != "①" && subject != "7"
					for _, flag := range []string{"i", ""} {
						want := roman
						if flag == "" && roman {
							want = (subject == "Ⅰ" || subject == "Ⅳ") == (prop == "Other_Uppercase")
						}
						if sign == "P" {
							want = !want
						}
						got, err := rs.regularMatchWithPureMatchType(pattern, subject, false, flag)
						require.NoError(t, err)
						if got != (want || subject == "7") {
							t.Errorf("%s on %s under %s returned %v", pattern, subject, flag, got)
						}
					}
				}
			}
		}
	}
}
