// Copyright 2021 - 2022 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

func TestRegexpExtendedSearch(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		pat, str string
		pos, n   int64
		want     string
	}{
		{`(?<=a)界`, "a界z", 2, 1, "界"},
		{`(a)\1(?=b)`, "aab", 1, 1, "aa"},
		{`(?=.)`, "甲乙", 1, 2, ""},
		{`(?<=.)$`, "甲乙", 3, 1, ""},
		{`\X`, "👨‍👩‍👧x", 1, 1, "👨‍👩‍👧"},
		{`\X`, "e\u0301x", 1, 2, "x"},
		{`\X`, "e\u0301x", 2, 1, "\u0301"},
		{`a++(?=b)`, "aaab", 1, 1, "aaa"},
	} {
		ok, v, err := rs.regularSubstr(tc.pat, tc.str, tc.pos, tc.n)
		require.NoError(t, err, tc.pat)
		require.True(t, ok, tc.pat)
		require.Equal(t, tc.want, v, tc.pat)
	}
	for _, tc := range []struct {
		pat, str string
		pos, occ int64
		ret      int8
		want     int64
	}{
		{`a(?=b)`, "ab", 1, 1, 0, 1},
		{`(?<=a)b`, "ab", 2, 1, 0, 0},
		{`a(?=c)`, "中bac", 2, 1, 1, 4},
		{`(?=.)`, "甲乙丙", 1, 3, 0, 3},
		{`\X`, "e\u0301x", 1, 2, 0, 3},
	} {
		v, err := rs.regularInstr(tc.pat, tc.str, tc.pos, tc.occ, tc.ret)
		require.NoError(t, err, tc.pat)
		require.Equal(t, tc.want, v, tc.pat)
	}
}

func TestRegexpExtendedReplace(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		pat, str, repl string
		pos, n         int64
		want           string
	}{
		{`(?<=a)b`, "abc", "X", 1, 0, "aXc"},
		{`(?<=a)b`, "abc", "X", 2, 0, "aXc"},
		{`a(?=([0-9]))`, "a1a2", "X$1", 1, 0, "X11X22"},
		{`a(?=([0-9]))`, "a1a2", "X$1", 1, 2, "a1X22"},
		{`(?=(b)?)`, "a", "X$1", 1, 0, "XaX"},
		{`(?=.)`, "界甲", "~", 1, 0, "~界~甲"},
		{`(?=x)`, "a", "$8", 1, 0, "a"},
		{`\X`, "a👨‍👩‍👦e\u0301", "X", 1, 0, "XXX"},
	} {
		v, err := rs.regularReplace(tc.pat, tc.str, tc.repl, tc.pos, tc.n)
		require.NoError(t, err, tc.pat)
		require.Equal(t, tc.want, v, tc.pat)
	}
	for _, pat := range []string{"(?=a)", "a"} {
		_, err := rs.regularReplace(pat, "a", "$8", 1, 0)
		var diagnostic *moerr.Error
		require.ErrorAs(t, err, &diagnostic)
		require.Equal(t, moerr.ErrInvalidInput, diagnostic.ErrorCode())
		require.Equal(t, moerr.ER_REGEXP_INDEX_OUTOFBOUNDS_ERROR, diagnostic.MySQLCode())
		require.Equal(t, "HY000", diagnostic.SqlState())
	}
	_, re, err := rs.compilePredicateMatcher(`(?=.)`, "")
	require.NoError(t, err)
	_, err = regexp2Replace(re, "a", "123", 0, 0, 3)
	require.ErrorContains(t, err, "maximum supported size")
	_, err = regexp2NthMatch(re, strings.Repeat("x", 1<<20+1), 0, 1)
	require.ErrorContains(t, err, "1 MiB")
}

func TestRegexpGraphemeSubjectIsolation(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		str  string
		want bool
	}{
		{"e\u0301", true}, {"xy", false}, {"😀", true}, {"👩‍👩‍👧‍👧", true}, {"", false}, {"\r\n", true},
	} {
		ok, err := rs.matchPredicate(`^\X$`, tc.str, false)
		require.NoError(t, err)
		require.Equal(t, tc.want, ok, tc.str)
	}
	require.Empty(t, rs.extended)
	_, err := rs.matchPredicate(`\X`, strings.Repeat("x", 64<<10+1), false)
	require.ErrorContains(t, err, "64 KiB")
	_, _, err = rs.compileRegexpForSubject(`\X`, "", "e\u0301", 12)
	require.ErrorContains(t, err, "maximum supported size")
	ok, err := rs.matchPredicate(`(?=\\X)\Q\X\E`, `\X`, false)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestRegexpExtendedMixedCaptureOrder(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct{ subject, pattern, replacement, want string }{
		{"ab", `(?<first>a)(b)(?=$)`, `$1-$2`, "a-b"},
		{"ab", `(?<first>a)(b)(?=$)`, `${first}-$2`, "a-b"},
		{"abcde", `(a)(?<mid>b)(c)(?<last>d)(e)(?=$)`, `$1$2$3$4$5`, "abcde"},
		{"ab", `(?=(?<first>a))(a)(b)`, `$1-$2-$3`, "a-a-b"},
		{"ab", `(?<=a)(?<first>b)()`, `$1-$2`, "ab-"},
		{"aba", `(?<first>a)(b)\1`, `$1-$2`, "a-b"},
		{"abb", `(?<first>a)(b)\2`, `$1-$2`, "a-b"},
		{"(ab", `[(](?<first>a)(b)(?=$)`, `$2-$1`, "b-a"},
		{"(ab", `\Q(\E(?<first>a)(b)(?=$)`, `$2-$1`, "b-a"},
		{"ab", "(?x)(?<first>a) # (text)\n (b)(?=$)", `$2-$1`, "b-a"},
		{"a", `(?<first>a)(b)?(?=$)`, `$1-$2`, "a-"},
	} {
		got, err := rs.regularReplace(tc.pattern, tc.subject, tc.replacement, 1, 0)
		require.NoError(t, err, tc.pattern)
		require.Equal(t, tc.want, got, tc.pattern)
	}
	const pat = `(?<first>a)(b)(?=$)`
	_, _, err := rs.compilePredicateMatcherWithLimit(pat, "i", len(pat)+4)
	require.ErrorContains(t, err, "maximum supported size")
}

func TestRegexpExtendedConditionalCaptureCompatibility(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		pattern, subject string
		want             bool
	}{
		{`(?=(?<cap>a))a(?(1)a|b)`, "aa", true},
		{`(?=(?<cap>a))a(?(cap)a|b)`, "aa", true},
		{`(?=(?<cap>a))a(b)?(?(1)X|Y)`, "aY", true},
		{`(?=(?<cap>a))a(b)?(?(1)X|Y)`, "abX", true},
		{`(?=.)^(?<cap>a)?(?(cap)b|c)$`, "c", true},
		{`(?=.)^(?<cap>a)?(?(cap)b|c)$`, "ac", false},
	} {
		got, err := rs.matchPredicate(tc.pattern, tc.subject, false)
		require.NoError(t, err, tc.pattern)
		require.Equal(t, tc.want, got, tc.pattern)
	}
}
