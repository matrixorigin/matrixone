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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRegexpPossessivePredicates(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		pat, str string
		want     bool
	}{
		{`^a++b$`, "aaab", true},
		{`^a++a$`, "aaa", false},
		{`^a*+b$`, "b", true},
		{`^(?=a)a++b$`, "aaab", true},
		{`^(a*?)b++b$`, "aabb", false},
		{`^a*+a$`, "a", false},
		{`^a?+b$`, "ab", true},
		{`^a?+a$`, "a", false},
		{`^a{1,3}+b$`, "aab", true},
		{`^a{1,3}+a$`, "aa", false},
		{`^a{2}+b$`, "aab", true},
		{`^a{2,}+a$`, "aaa", false},
		{`^[a+*?}]++b$`, "a+*?}b", true},
		{`^[[:alpha:]]++b$`, "ab", false},
		{`^\+++b$`, "+++b", true},
		{`^\x61++a$`, "aa", false},
		{`^\p{L}++b$`, "界b", false},
		{`^界😀++😀$`, "界😀😀", false},
		{`^(ab)++b$`, "ababb", true},
		{`^(?<part>a++)b$`, "aaab", true},
		{`^(?<part>a++)a$`, "aaa", false},
		{`^(?<part>ab)++b$`, "ababb", true},
		{`^(?P<part>a)++a$`, "aaa", false},
		{`^(?'part'a)++b$`, "aaab", true},
		{`^(a|ab)++c$`, "abc", false},
		{`^(?:a++b)++c$`, "abababc", true},
		{`^(a)++\1$`, "aa", false},
		{`^\Qa++\Eb++$`, "a++bbb", true},
		{`a(?#++ ignored)b++$`, "abbb", true},
		{"^(?x:a # ++ ignored\n b++)$", "abbb", true},
	} {
		t.Run(tc.pat, func(t *testing.T) {
			linear, extended, err := rs.compilePredicateMatcher(tc.pat, "")
			require.NoError(t, err)
			require.Nil(t, linear)
			require.NotNil(t, extended)
			require.Equal(t, 100*time.Millisecond, extended.MatchTimeout)
			match, err := extended.MatchString(tc.str)
			require.NoError(t, err)
			require.Equal(t, tc.want, match)
		})
	}
}

func TestRegexpPossessivePreservesOtherSyntax(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, pat := range []string{`^a+?a$`, `^a*?a$`, `^a??a$`, `^\+\+$`, `^\Qa++\E$`, `^[a++]$`} {
		linear, extended, err := rs.compilePredicateMatcher(pat, "")
		require.NoError(t, err, pat)
		require.NotNil(t, linear, pat)
		require.Nil(t, extended, pat)
	}
	for _, pat := range []string{`++`, `a+++`, `a++?`, `a*?+`, `a{3,1}+`, `(a++`, `[a++`, `(?x)a++ +`, `a++(?#comment)+`} {
		linear, extended, err := rs.compilePredicateMatcher(pat, "")
		require.Error(t, err, pat)
		require.Nil(t, linear, pat)
		require.Nil(t, extended, pat)
	}
}

func TestRegexpPossessivePatternLimit(t *testing.T) {
	const pat = `界++`
	const rewritten = `(?>界+)`
	rs := newOpBuiltInRegexp().regMap
	_, _, err := rs.compilePredicateMatcherWithLimit(pat, "", len(pat)-1)
	require.ErrorContains(t, err, "maximum supported size")
	_, _, err = rs.compilePredicateMatcherWithLimit(pat, "i", len(rewritten)+len("(?i)")-1)
	require.ErrorContains(t, err, "maximum supported size")
	linear, extended, err := rs.compilePredicateMatcherWithLimit(pat, "i", len(rewritten)+len("(?i)"))
	require.NoError(t, err)
	require.Nil(t, linear)
	require.NotNil(t, extended)
}
