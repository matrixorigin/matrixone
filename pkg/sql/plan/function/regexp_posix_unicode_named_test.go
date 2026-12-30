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

func TestRegexpPosixUnicodeFoldedNamedCaptureHeadersAcrossSubjectSizes(t *testing.T) {
	beforeActiveBytes := regexp2ActiveSubjectBytes.Load()
	rs := newOpBuiltInRegexp().regMap
	prefix := strings.Repeat("x", regexp2MaxSubjectBytes)
	const named = `#[[:digit:]](?P<v>i)$`
	const unnamed = `#[[:digit:]](i)$`

	runBoth := func(name, pattern, suffix, matchType string, want bool) {
		t.Run(name+"_ordinary", func(t *testing.T) {

			got, err := rs.regularMatchWithPureMatchType(pattern, suffix, false, matchType)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
		t.Run(name+"_large", func(t *testing.T) {
			subject := prefix + suffix

			got, err := rs.regularMatchWithPureMatchType(pattern, subject, false, matchType)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}

	for _, tc := range []struct {
		name, pattern, suffix, matchType string
		want                             bool
	}{
		{name: "named_ascii_I", pattern: named, suffix: "#1I", matchType: "i", want: true},
		{name: "named_ascii_i", pattern: named, suffix: "#1i", matchType: "i", want: true},
		{name: "named_unicode_digit", pattern: named, suffix: "#١I", matchType: "i", want: true},
		{name: "named_unicode_digit_dotted", pattern: named, suffix: "#١İ", matchType: "i", want: false},
		{name: "named_dotted_i", pattern: named, suffix: "#1İ", matchType: "i", want: false},
		{name: "named_nonmatch", pattern: named, suffix: "#1X", matchType: "i", want: false},
		{name: "unnamed_ascii_I", pattern: unnamed, suffix: "#1I", matchType: "i", want: true},
		{name: "unnamed_unicode_digit", pattern: unnamed, suffix: "#١I", matchType: "i", want: true},
		{name: "unnamed_dotted_i", pattern: unnamed, suffix: "#1İ", matchType: "i", want: false},
		{name: "named_sensitive_i", pattern: named, suffix: "#1i", matchType: "", want: true},
		{name: "named_sensitive_I", pattern: named, suffix: "#1I", matchType: "", want: false},
		{name: "named_escaped_ascii_I", pattern: `#[[:digit:]](?P<v>\x69)$`, suffix: "#1I", matchType: "i", want: true},
		{name: "named_escaped_dotted_i", pattern: `#[[:digit:]](?P<v>\x69)$`, suffix: "#1İ", matchType: "i", want: false},
		{name: "named_scoped_disabled_i", pattern: `#[[:digit:]](?P<v>(?-i:i))$`, suffix: "#1i", matchType: "i", want: true},
		{name: "named_scoped_disabled_I", pattern: `#[[:digit:]](?P<v>(?-i:i))$`, suffix: "#1I", matchType: "i", want: false},
	} {
		runBoth(tc.name, tc.pattern, tc.suffix, tc.matchType, tc.want)
	}

	t.Run("compatible_header_controls", func(t *testing.T) {
		for _, tc := range []struct {
			name, pattern, suffix string
			want                  bool
		}{
			{name: "angle_ascii_I", pattern: `#[[:digit:]](?<v>i)$`, suffix: "#1I", want: true},
			// Angle-named captures retain the compatibility engine's full-fold behavior.
			{name: "angle_dotted_i", pattern: `#[[:digit:]](?<v>i)$`, suffix: "#1İ", want: true},
			{name: "quote_ascii_I", pattern: `#[[:digit:]](?'v'i)$`, suffix: "#1I", want: true},
			{name: "quote_dotted_i", pattern: `#[[:digit:]](?'v'i)$`, suffix: "#1İ", want: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := rs.regularMatchWithPureMatchType(tc.pattern, tc.suffix, false, "i")
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			})
		}
	})

	t.Run("consumers_and_cache", func(t *testing.T) {
		for _, large := range []bool{false, true} {
			name := "ordinary"
			subject := "#1I"
			if large {
				name = "large"
				subject = prefix + subject
			}
			t.Run(name, func(t *testing.T) {
				matched, got, err := rs.regularSubstrWithMatchType(named, subject, 1, 1, false, "i")
				require.NoError(t, err)
				require.True(t, matched)
				require.Equal(t, "#1I", got)
				at, err := rs.regularInstrWithMatchType(named, subject, 1, 1, 0, false, "i")
				require.NoError(t, err)
				require.Equal(t, int64(len(subject)-len("#1I")+1), at)
				replaced, err := rs.regularReplaceWithMatchType(named, subject, "<${v}>", 1, 0, false, "i")
				require.NoError(t, err)
				require.Equal(t, subject[:len(subject)-len("#1I")]+"<I>", replaced)
			})
		}
		for _, large := range []bool{false, true} {
			subject := "#1İ"
			if large {
				subject = prefix + subject
			}
			matched, _, err := rs.regularSubstrWithMatchType(named, subject, 1, 1, false, "i")
			require.NoError(t, err)
			require.False(t, matched)
			at, err := rs.regularInstrWithMatchType(named, subject, 1, 1, 0, false, "i")
			require.NoError(t, err)
			require.Zero(t, at)
			replaced, err := rs.regularReplaceWithMatchType(named, subject, "X", 1, 0, false, "i")
			require.NoError(t, err)
			require.Equal(t, subject, replaced)
		}
		key := regexpCacheKey{pattern: named, matchType: "i"}
		matcher := rs.mp[key]
		require.NotNil(t, matcher)

		cacheEntries := len(rs.mp)
		for range 3 {
			matched, err := rs.regularMatchWithPureMatchType(named, "#1I", false, "i")
			require.NoError(t, err)
			require.True(t, matched)
		}
		require.Same(t, matcher, rs.mp[key])

		require.Len(t, rs.mp, cacheEntries)
		require.Contains(t, rs.mp, regexpCacheKey{pattern: named, matchType: "i"})
	})

	t.Run("malformed_headers", func(t *testing.T) {
		for _, pattern := range []string{
			`#[[:digit:]](?P<vi)$`,
			`#[[:digit:]](?P<>i)$`,
			`#[[:digit:]](?P<v i>i)$`,
		} {
			for _, subject := range []string{"#1i", prefix + "#1i"} {
				_, err := rs.regularMatchWithPureMatchType(pattern, subject, false, "i")
				require.Error(t, err, pattern)
			}
		}
	})

	require.Equal(t, beforeActiveBytes, regexp2ActiveSubjectBytes.Load())
}
