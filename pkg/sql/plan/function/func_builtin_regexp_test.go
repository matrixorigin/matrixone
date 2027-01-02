// Copyright 2022 Matrix Origin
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
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/internal/regexp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func Test_BuiltIn_RegularInstr(t *testing.T) {
	op := newOpBuiltInRegexp()

	cs := []struct {
		pat       string
		str       string
		pos       int64
		ocr       int64
		retOption int8
		expected  int64
	}{
		{pat: "at", str: "Cat", pos: 1, ocr: 1, retOption: 0, expected: 2},
		{pat: "^at", str: "at", pos: 1, ocr: 1, retOption: 0, expected: 1},
		{pat: "Cat", str: "Cat Cat", pos: 2, ocr: 1, retOption: 0, expected: 5},
		{pat: "Cat", str: "Cat Cat", pos: 3, ocr: 1, retOption: 0, expected: 5},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 1, ocr: 1, retOption: 0, expected: 1},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 2, ocr: 1, retOption: 0, expected: 5},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 6, ocr: 1, retOption: 0, expected: 16},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 1, ocr: 1, retOption: 0, expected: 1},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 1, ocr: 2, retOption: 0, expected: 5},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 1, ocr: 3, retOption: 0, expected: 16},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 2, ocr: 1, retOption: 0, expected: 5},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 2, ocr: 2, retOption: 0, expected: 16},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 2, ocr: 3, retOption: 0, expected: 0},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 1, ocr: 1, retOption: 1, expected: 4},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 1, ocr: 2, retOption: 1, expected: 8},
		{pat: "C.t", str: "Cat City is SO Cute!", pos: 1, ocr: 3, retOption: 1, expected: 19},
	}

	for i, c := range cs {
		v, err := op.regMap.regularInstr(c.pat, c.str, c.pos, c.ocr, c.retOption)
		require.NoError(t, err)
		require.Equal(t, c.expected, v, i)
	}

	_, err := op.regMap.regularInstr("at", "Cat", 100, 1, 0)
	require.True(t, err != nil)
}

func Test_BuiltIn_RegexpMultibytePositions(t *testing.T) {
	op := newOpBuiltInRegexp()
	const subject = "甲😀乙😀丙"

	for _, tc := range []struct {
		pos        int64
		occurrence int64
		retOption  int8
		want       int64
	}{
		{pos: 1, occurrence: 1, retOption: 0, want: 2},
		{pos: 1, occurrence: 1, retOption: 1, want: 3},
		{pos: 1, occurrence: 2, retOption: 0, want: 4},
		{pos: 1, occurrence: 2, retOption: 1, want: 5},
		{pos: 3, occurrence: 1, retOption: 0, want: 4},
	} {
		got, err := op.regMap.regularInstr("😀", subject, tc.pos, tc.occurrence, tc.retOption)
		require.NoError(t, err, tc)
		require.Equal(t, tc.want, got, tc)
	}

	match, got, err := op.regMap.regularSubstr("😀", subject, 3, 1)
	require.NoError(t, err)
	require.True(t, match)
	require.Equal(t, "😀", got)

	got, err = op.regMap.regularReplace("😀", subject, "X", 3, 1)
	require.NoError(t, err)
	require.Equal(t, "甲😀乙X丙", got)
	got, err = op.regMap.regularReplace("😀", subject, "X", 3, 0)
	require.NoError(t, err)
	require.Equal(t, "甲😀乙X丙", got)

	for _, pos := range []int64{0, 7} {
		_, err = op.regMap.regularInstr("😀", subject, pos, 1, 0)
		require.Error(t, err, pos)
		_, _, err = op.regMap.regularSubstr("😀", subject, pos, 1)
		require.Error(t, err, pos)
		_, err = op.regMap.regularReplace("😀", subject, "X", pos, 1)
		require.Error(t, err, pos)
	}

	_, err = op.regMap.regularInstr("😀", subject, 6, 1, 0)
	require.Error(t, err)
	match, got, err = op.regMap.regularSubstr("😀", subject, 6, 1)
	require.NoError(t, err)
	require.False(t, match)
	require.Empty(t, got)
	got, err = op.regMap.regularReplace("😀", subject, "X", 6, 1)
	require.NoError(t, err)
	require.Equal(t, subject, got)
}

func Test_BuiltIn_RegexpEndPosition(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name, subject, pattern, matchType string
		pos                               int64
		binary, extended, matched         bool
		wantSubstr, wantReplace           string
	}{
		{name: "ascii_last", subject: "ab", pattern: ".", pos: 2, matched: true, wantSubstr: "b", wantReplace: "aX"},
		{name: "ascii_end", subject: "ab", pattern: ".", pos: 3, wantReplace: "ab"},
		{name: "chinese_last", subject: "你好", pattern: ".", pos: 2, matched: true, wantSubstr: "好", wantReplace: "你X"},
		{name: "chinese_end", subject: "你好", pattern: ".", pos: 3, wantReplace: "你好"},
		{name: "single_character_end", subject: "猫", pattern: "$", pos: 2, matched: true, wantReplace: "猫X"},
		{name: "supplementary_last", subject: "a😀", pattern: ".", pos: 2, matched: true, wantSubstr: "😀", wantReplace: "aX"},
		{name: "supplementary_end", subject: "a😀", pattern: "$", pos: 3, matched: true, wantReplace: "a😀X"},
		{name: "invalid_utf8_end", subject: "中\xff", pattern: "$", pos: 3, matched: true, wantReplace: "中\xffX"},
		{name: "binary_last_byte", subject: "中", pattern: ".", pos: 3, binary: true, matched: true, wantSubstr: "\xad", wantReplace: "\xe4\xb8X"},
		{name: "binary_end", subject: "中", pattern: "$", pos: 4, binary: true, matched: true, wantReplace: "中X"},
		{name: "binary_fold_end", subject: "中\xc9", pattern: "$", matchType: "i", pos: 5, binary: true, matched: true, wantReplace: "中\xc9X"},
		{name: "end_anchor", subject: "ab", pattern: "$", pos: 3, matched: true, wantReplace: "abX"},
		{name: "empty_repeat", subject: "ab", pattern: "a*", pos: 3, matched: true, wantReplace: "abX"},
		{name: "begin_anchor", subject: "ab", pattern: "^", pos: 3, wantReplace: "ab"},
		{name: "empty_subject_anchors", subject: "ab", pattern: "^$", pos: 3, wantReplace: "ab"},
		{name: "lookbehind", subject: "ab", pattern: "(?<=b)$", pos: 3, extended: true, matched: true, wantReplace: "abX"},
		{name: "lookahead", subject: "ab", pattern: "(?=.)", pos: 3, extended: true, wantReplace: "ab"},
		{name: "empty_subject_match", pattern: "^$", pos: 1, matched: true},
		{name: "empty_subject_no_match", pattern: ".", pos: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.extended, rs.requiresRegexp2(tc.pattern, tc.matchType, tc.binary))
			t.Run("substr", func(t *testing.T) {
				matched, got, err := rs.regularSubstrWithMatchType(tc.pattern, tc.subject, tc.pos, 1, tc.binary, tc.matchType)
				require.NoError(t, err)
				require.Equal(t, tc.matched, matched)
				require.Equal(t, tc.wantSubstr, got)
			})
			t.Run("replace", func(t *testing.T) {
				got, err := rs.regularReplaceWithMatchType(tc.pattern, tc.subject, "X", tc.pos, 1, tc.binary, tc.matchType)
				require.NoError(t, err)
				require.Equal(t, tc.wantReplace, got)
			})
		})
	}
}

func Test_BuiltIn_RegexpEndPositionOccurrenceAndTemplate(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, tc := range []struct {
		name, pattern, noMatch string
	}{
		{name: "ordinary", pattern: "$", noMatch: "."},
		{name: "extended", pattern: "(?<=b)$", noMatch: "(?=.)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			matched, got, err := rs.regularSubstr(tc.pattern, "ab", 3, 2)
			require.NoError(t, err)
			require.False(t, matched)
			require.Empty(t, got)

			for occurrence, want := range []string{"abX", "abX", "ab"} {
				got, err = rs.regularReplace(tc.pattern, "ab", "X", 3, int64(occurrence))
				require.NoError(t, err, occurrence)
				require.Equal(t, want, got, occurrence)
			}
			got, err = rs.regularReplace(tc.pattern, "ab", "<$0>", 3, 0)
			require.NoError(t, err)
			require.Equal(t, "ab<>", got)
			got, err = rs.regularReplace(tc.noMatch, "ab", "$9", 3, 0)
			require.NoError(t, err)
			require.Equal(t, "ab", got)
			got, err = rs.regularReplace(tc.pattern, "ab", "$9", 3, 2)
			require.NoError(t, err)
			require.Equal(t, "ab", got)
			_, err = rs.regularReplace(tc.pattern, "ab", "$9", 3, 1)
			require.Error(t, err)
			require.False(t, moerr.IsMoErrCode(err, moerr.ErrRegexpIndexOutOfBounds))
		})
	}
}

func Test_BuiltIn_RegexpEndPositionBounds(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	checkPositionError := func(t *testing.T, err error, function string, pos int64) {
		t.Helper()
		var e *moerr.Error
		require.ErrorAs(t, err, &e)
		if function != "regexp_instr" && pos < 1 {
			require.EqualValues(t, 1583, e.MySQLCode())
			require.Equal(t, "42000", e.SqlState())
			require.Equal(t, fmt.Sprintf("Incorrect parameters in the call to native function '%s'", function), e.Error())
		} else {
			require.EqualValues(t, 3686, e.MySQLCode())
			require.Equal(t, "HY000", e.SqlState())
			require.Equal(t, "Index out of bounds in regular expression search.", e.Error())
		}
	}
	for _, tc := range []struct {
		name, subject, pattern string
		length                 int64
		binary                 bool
	}{
		{name: "text", subject: "你好", pattern: ".", length: 2},
		{name: "empty", pattern: "^$"},
		{name: "binary", subject: "中", pattern: "$", length: 3, binary: true},
		{name: "extended_text", subject: "ab", pattern: "(?<=b)$", length: 2},
		{name: "extended_binary", subject: "中", pattern: "(?<=.)$", length: 3, binary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, pos := range []int64{math.MinInt64, -1, 0, tc.length + 2, math.MaxInt64} {
				_, _, err := rs.regularSubstrWithMode(tc.pattern, tc.subject, pos, 1, tc.binary)
				checkPositionError(t, err, "regexp_substr", pos)
				_, err = rs.regularReplaceWithMode(tc.pattern, tc.subject, "X", pos, 1, tc.binary)
				checkPositionError(t, err, "regexp_replace", pos)
			}
			for _, pos := range []int64{math.MinInt64, -1, 0} {
				_, err := rs.regularInstrWithMode(tc.pattern, tc.subject, pos, 1, 0, tc.binary)
				checkPositionError(t, err, "regexp_instr", pos)
			}
			if tc.length > 0 {
				_, err := rs.regularInstrWithMode(tc.pattern, tc.subject, tc.length+1, 1, 0, tc.binary)
				checkPositionError(t, err, "regexp_instr", tc.length+1)
			}
		})
	}

	index, err := rs.regularInstr(".", "ab", 2, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 3, index)
	_, err = rs.regularInstr("$", "ab", 3, 1, 0)
	checkPositionError(t, err, "regexp_instr", 3)
	index, err = rs.regularInstr("(?<=a)b", "ab", 2, 1, 0)
	require.NoError(t, err)
	require.Zero(t, index)
	matched, got, err := rs.regularSubstr("(?<=a)b", "ab", 2, 1)
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "b", got)
	index, err = rs.regularInstr("(?=^$)", "", math.MaxInt64, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, int64(math.MaxInt64), index)
}

func Test_BuiltIn_RegexpEndPositionMixedVector(t *testing.T) {
	proc := testutil.NewProcess(t)
	text, integer := types.T_varchar.ToType(), types.T_int64.ToType()
	op := newOpBuiltInRegexp()

	// A match, no match, an empty match, then one NULL per input column across
	// the two functions. The NULL replacement row has a non-NULL SUBSTR.
	subject := NewFunctionTestInput(text, []string{"ab", "ab", "ab", "", "ab", "ab", "ab", "ab", "ab"},
		[]bool{false, false, false, true, false, false, false, false, false})
	pattern := NewFunctionTestInput(text, []string{".", ".", "(?<=b)$", "$", "", "$", "$", "$", "$"},
		[]bool{false, false, false, false, true, false, false, false, false})
	replacement := NewFunctionTestInput(text, []string{"X", "X", "X", "X", "X", "", "X", "X", "X"},
		[]bool{false, false, false, false, false, true, false, false, false})
	position := NewFunctionTestInput(integer, []int64{2, 3, 3, 3, 3, 3, 0, 3, 3},
		[]bool{false, false, false, false, false, false, true, false, false})
	occurrence := NewFunctionTestInput(integer, []int64{1, 1, 1, 1, 1, 1, 1, 0, 1},
		[]bool{false, false, false, false, false, false, false, true, false})
	matchType := NewFunctionTestInput(text, []string{"c", "c", "c", "c", "c", "c", "c", "c", ""},
		[]bool{false, false, false, false, false, false, false, false, true})
	checkFunction(t, proc, op.builtInRegexpSubstr,
		NewFunctionTestResult(text, false, []string{"b", "", "", "", "", "", "", "", ""},
			[]bool{false, true, false, true, true, false, true, true, true}),
		subject, pattern, position, occurrence, matchType)
	checkFunction(t, proc, op.builtInRegexpReplace,
		NewFunctionTestResult(text, false, []string{"aX", "ab", "abX", "", "", "", "", "", ""},
			[]bool{false, false, false, true, true, true, true, true, true}),
		subject, pattern, replacement, position, occurrence, matchType)
}

func Test_BuiltIn_RegexpEndPositionArgumentErrors(t *testing.T) {
	proc := testutil.NewProcess(t)
	text, integer := types.T_varchar.ToType(), types.T_int64.ToType()
	op := newOpBuiltInRegexp()
	for _, tc := range []struct {
		name, pattern, matchType string
	}{
		{name: "empty_pattern"},
		{name: "invalid_pattern", pattern: "["},
		{name: "invalid_match_type", pattern: ".", matchType: "z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subject := NewFunctionTestInput(text, []string{"ab"}, nil)
			pattern := NewFunctionTestInput(text, []string{tc.pattern}, nil)
			pos := NewFunctionTestInput(integer, []int64{3}, nil)
			matchType := NewFunctionTestInput(text, []string{tc.matchType}, nil)
			result := NewFunctionTestResult(text, false, nil, nil)

			substr := NewFunctionTestCase(proc, []FunctionTestInput{
				subject, pattern, pos, NewFunctionTestInput(integer, []int64{1}, nil), matchType,
			}, result, op.builtInRegexpSubstr)
			defer substr.Free()
			_, substrErr := substr.DebugRun()

			replace := NewFunctionTestCase(proc, []FunctionTestInput{
				subject, pattern, NewFunctionTestInput(text, []string{"X"}, nil),
				pos, NewFunctionTestInput(integer, []int64{1}, nil), matchType,
			}, result, op.builtInRegexpReplace)
			defer replace.Free()
			_, replaceErr := replace.DebugRun()

			for fn, err := range map[string]error{"regexp_substr": substrErr, "regexp_replace": replaceErr} {
				require.Error(t, err)
				require.False(t, moerr.IsMoErrCode(err, moerr.ErrRegexpIndexOutOfBounds))
				if tc.matchType != "" {
					require.EqualError(t, err, "Incorrect arguments to "+fn)
				}
			}
		})
	}
}

func Test_BuiltIn_RegexpReplaceStartsAtRequestedPosition(t *testing.T) {
	op := newOpBuiltInRegexp()
	for _, tc := range []struct {
		name        string
		pattern     string
		subject     string
		replacement string
		position    int64
		occurrence  int64
		want        string
	}{
		{name: "overlap_first", pattern: "aa", subject: "aaa", replacement: "X", position: 2, occurrence: 1, want: "aX"},
		{name: "overlap_all", pattern: "aa", subject: "aaa", replacement: "X", position: 2, occurrence: 0, want: "aX"},
		{name: "begin_anchor_keeps_original_context", pattern: "^", subject: "abc", replacement: "X", position: 2, occurrence: 0, want: "abc"},
		{name: "anchor_alternative_does_not_steal_overlap", pattern: "aaa|^|aa", subject: "aaa", replacement: "X", position: 2, occurrence: 1, want: "aX"},
		{name: "multiline_anchor_keeps_previous_newline", pattern: "(?m)^b", subject: "a\nb", replacement: "X", position: 3, occurrence: 1, want: "a\nX"},
		{name: "zero_width_match_abutting_discarded_match", pattern: "(?m)a|$", subject: "a\nb", replacement: "X", position: 2, occurrence: 1, want: "aX\nb"},
		{name: "zero_width_after_nonempty_match", pattern: "b*", subject: "ab", replacement: "X", position: 2, occurrence: 0, want: "aXX"},
		{name: "zero_width_all_from_start", pattern: "a*", subject: "abc", replacement: "X", position: 1, occurrence: 0, want: "XXbXcX"},
		{name: "zero_width_all_after_position", pattern: "a*", subject: "abc", replacement: "X", position: 2, occurrence: 0, want: "aXbXcX"},
		{name: "open_quote_replace_all", pattern: "(a)\\Q.", subject: "a.a.", replacement: "$1", position: 1, occurrence: 0, want: "aa"},
		{name: "open_quote_selected_after_position", pattern: "(a)\\Q.", subject: "xa.a.", replacement: "$1", position: 2, occurrence: 1, want: "xaa."},
		{name: "open_quote_replace_all_after_position", pattern: "(a)\\Q.", subject: "xa.a.", replacement: "$1", position: 2, occurrence: 0, want: "xaa"},
		{name: "explicit_quote_close", pattern: "(a)\\Q.\\E", subject: "a.a.", replacement: "$1", position: 1, occurrence: 0, want: "aa"},
		{name: "escaped_backslash_before_open_quote", pattern: "(a)\\\\\\Q.", subject: "a\\.a\\.", replacement: "$1", position: 1, occurrence: 0, want: "aa"},
		{name: "quoted_backslash_before_terminator", pattern: "(a)\\Q\\\\E", subject: "a\\a\\", replacement: "$1", position: 1, occurrence: 0, want: "aa"},
		{name: "quoted_backslash_terminator_after_position", pattern: "(a)\\Q\\\\E", subject: "xa\\a\\", replacement: "X", position: 2, occurrence: 0, want: "xXX"},
		{name: "escaped_backslash_two_byte_control", pattern: "(a)\\\\\\Q.", subject: "a\\\\.a\\\\.", replacement: "X", position: 2, occurrence: 0, want: "a\\\\.a\\\\."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := op.regMap.regularReplace(tc.pattern, tc.subject, tc.replacement, tc.position, tc.occurrence)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	quotedPattern := "(a)\\Q."
	position, err := op.regMap.regularInstr(quotedPattern, "xa.a.", 2, 2, 0)
	require.NoError(t, err)
	require.Equal(t, int64(4), position)
	matched, part, err := op.regMap.regularSubstr(quotedPattern, "xa.a.", 2, 2)
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "a.", part)
	quotedBackslashPattern := "(a)\\Q\\\\E"
	position, err = op.regMap.regularInstr(quotedBackslashPattern, "xa\\a\\", 2, 2, 0)
	require.NoError(t, err)
	require.Equal(t, int64(4), position)
	matched, part, err = op.regMap.regularSubstr(quotedBackslashPattern, "xa\\a\\", 2, 2)
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "a\\", part)
	binaryResult, err := op.regMap.regularReplaceWithMode(
		quotedBackslashPattern, "a\\a\\", "X", 1, 0, true)
	require.NoError(t, err)
	require.Equal(t, "XX", binaryResult)

	got, err := op.regMap.regularReplace("^$", "", "X", 1, 0)
	require.NoError(t, err)
	require.Empty(t, got, "MySQL leaves an empty REGEXP_REPLACE subject unchanged")
}

func Test_BuiltIn_RegexpReplaceCaptureTemplate(t *testing.T) {
	op := newOpBuiltInRegexp()
	tests := []struct {
		name        string
		pattern     string
		subject     string
		replacement string
		position    int64
		occurrence  int64
		want        string
	}{
		{name: "swap_groups", pattern: "(a)(b)", subject: "ab", replacement: "$2$1", position: 1, occurrence: 0, want: "ba"},
		{name: "whole_match", pattern: "(ab)", subject: "ab", replacement: "$0", position: 1, occurrence: 1, want: "ab"},
		{name: "greedy_multi_digit", pattern: "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)(l)", subject: "abcdefghijkl", replacement: "$12", position: 1, occurrence: 1, want: "l"},
		{name: "greedy_fallback", pattern: "(a)", subject: "a", replacement: "$12", position: 1, occurrence: 1, want: "a2"},
		{name: "leading_zero_group", pattern: "(a)", subject: "a", replacement: "$01", position: 1, occurrence: 1, want: "a"},
		{name: "leading_zero_fallback", pattern: "(a)", subject: "a", replacement: "$09", position: 1, occurrence: 1, want: "a9"},
		{name: "unmatched_optional_group", pattern: "(a)?b", subject: "b", replacement: "$1x", position: 1, occurrence: 1, want: "x"},
		{name: "named_group", pattern: "(?P<word>[a-z]+)", subject: "matrix", replacement: "<$" + "{word}>", position: 1, occurrence: 1, want: "<matrix>"},
		{name: "escaped_dollar", pattern: "(a)", subject: "a", replacement: "\\$1", position: 1, occurrence: 1, want: "$1"},
		{name: "escaped_backslash", pattern: "(a)", subject: "a", replacement: "\\\\", position: 1, occurrence: 1, want: "\\"},
		{name: "trailing_escape", pattern: "(a)", subject: "a", replacement: "tail\\", position: 1, occurrence: 1, want: "tail"},
		{name: "position_all", pattern: "(a)", subject: "aab", replacement: "<$1>", position: 2, occurrence: 0, want: "a<a>b"},
		{name: "selected_occurrence", pattern: "(a)", subject: "aab", replacement: "<$1>", position: 1, occurrence: 2, want: "a<a>b"},
		{name: "boundary_overlapping_match", pattern: "(aa)", subject: "aaa", replacement: "<$1>", position: 2, occurrence: 1, want: "a<aa>"},
		{name: "anchor_keeps_original_context", pattern: "^(a)", subject: "ab", replacement: "<$1>", position: 2, occurrence: 0, want: "ab"},
		{name: "zero_width_empty_capture", pattern: "(?P<empty>)", subject: "ab", replacement: "[$1]", position: 1, occurrence: 0, want: "[]a[]b[]"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := op.regMap.regularReplaceWithMatchType(
				tc.pattern, tc.subject, tc.replacement, tc.position, tc.occurrence, false, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, replacement := range []string{"$", "$$", "$x", "$" + "{}", "$" + "{missing}", "$2"} {
		t.Run("invalid_"+replacement, func(t *testing.T) {
			_, err := op.regMap.regularReplace("(a)", "a", replacement, 1, 0)
			require.Error(t, err)

			got, err := op.regMap.regularReplace("z", "a", replacement, 1, 0)
			require.NoError(t, err, "replacement is not evaluated when no match is selected")
			require.Equal(t, "a", got)
		})
	}
	got, err := op.regMap.regularReplace("(a)", "a", "$9", 1, 2)
	require.NoError(t, err, "an out-of-range occurrence does not evaluate the replacement")
	require.Equal(t, "a", got)

	// Issue #31175 design r4: capture-bearing duplicate alternatives are
	// never deduplicated — group numbering is user-observable through
	// replacement references. On the case-fold path the rewrite retains
	// both (ss) branches, so $3 resolves and the unmatched group expands
	// empty, exactly like the unrewritten engine verdict.
	t.Run("dedup_retains_capture_numbering", func(t *testing.T) {
		got, err := op.regMap.regularReplaceWithMatchType(
			"((ss)|(ss))", "ss", "[$1][$2][$3]", 1, 1, false, "i")
		require.NoError(t, err)
		require.Equal(t, "[ss][ss][]", got)
	})

	binarySubject := string([]byte{0x00, 0xff, 0xc3, 0x28})
	got, err = op.regMap.regularReplaceWithMatchType(
		".", binarySubject, "[$0]", 1, 0, true, "")
	require.NoError(t, err)
	want := []byte{'[', 0x00, ']', '[', 0xff, ']', '[', 0xc3, ']', '[', 0x28, ']'}
	require.Equal(t, string(want), got, "binary captures preserve NUL and invalid UTF-8 bytes")

	pureMatchType, err := getPureMatchType("regexp_like", "i")
	require.NoError(t, err)
	got, err = op.regMap.regularReplaceWithMatchType(
		string([]byte{0xe9}), string([]byte{0xc9}), "<$0>", 1, 1, true, pureMatchType)
	require.NoError(t, err)
	require.Equal(t, string([]byte{'<', 0xc9, '>'}), got,
		"binary case-folding must emit the original captured byte")

	largeReplacement := strings.Repeat("$0", 10000)
	got, err = op.regMap.regularReplace("(a)", "a", largeReplacement, 1, 1)
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("a", 10000), got)
}

func Test_BuiltIn_RegexpReplaceOutputLimit(t *testing.T) {
	op := newOpBuiltInRegexp()
	reg, _, err := op.regMap.getRegularMatcherInfoWithMode("(a)", false)
	require.NoError(t, err)
	got, err := op.regMap.regularReplaceWithTemplate(
		reg, "(a)", "a", "$1$1", 0, 0, false, "", 2)
	require.NoError(t, err)
	require.Equal(t, "aa", got, "exactly-at-limit output is accepted")
	_, err = op.regMap.regularReplaceWithTemplate(
		reg, "(a)", "a", "$1$1", 0, 0, false, "", 1)
	require.Error(t, err, "one byte below the required output is rejected before construction")

	regA, _, err := op.regMap.getRegularMatcherInfoWithMode("a", false)
	require.NoError(t, err)
	got, err = op.regMap.regexpReplaceLiteralWithLimit(
		regA, "a", "aaaa", "aa", 0, 0, false, "", 8)
	require.NoError(t, err)
	require.Equal(t, "aaaaaaaa", got)
	_, err = op.regMap.regexpReplaceLiteralWithLimit(
		regA, "a", "aaaa", "aa", 0, 0, false, "", 7)
	require.Error(t, err)

	regZ, _, err := op.regMap.getRegularMatcherInfoWithMode("z", false)
	require.NoError(t, err)
	got, err = op.regMap.regularReplaceWithTemplate(
		regZ, "z", "a", "$999", 0, 0, false, "", 1)
	require.NoError(t, err, "a no-match result stays unchanged and does not parse an invalid template")
	require.Equal(t, "a", got)

	maxInt := int(^uint(0) >> 1)
	_, ok := regexpReplaceOutputUpperBound(maxInt, maxInt)
	require.False(t, ok, "the allocation bound must reject arithmetic overflow")
}

func Test_BuiltIn_RegexpValueFunctionsHonorMatchType(t *testing.T) {
	op := newOpBuiltInRegexp()
	pureMatchType := func(input string) string {
		t.Helper()
		pure, err := getPureMatchType("regexp_like", input)
		require.NoError(t, err, input)
		return pure
	}

	for _, tc := range []struct {
		name string
		mode string
		want int64
	}{
		{name: "case_insensitive", mode: "i", want: 1},
		{name: "case_sensitive", mode: "c", want: 5},
		{name: "rightmost_c_wins", mode: "ic", want: 5},
		{name: "rightmost_i_wins", mode: "ci", want: 1},
	} {
		t.Run("instr_"+tc.name, func(t *testing.T) {
			got, err := op.regMap.regularInstrWithMatchType(
				"abc", "Abc abc", 1, 1, 0, false, pureMatchType(tc.mode))
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	instrGot, err := op.regMap.regularInstrWithMatchType(
		"^b", "a\nb", 1, 1, 0, false, pureMatchType("m"))
	require.NoError(t, err)
	require.EqualValues(t, 3, instrGot)
	instrGot, err = op.regMap.regularInstrWithMatchType(
		"^b", "a\nb", 1, 1, 0, false, pureMatchType("c"))
	require.NoError(t, err)
	require.Zero(t, instrGot)
	instrGot, err = op.regMap.regularInstrWithMatchType(
		"^", "a\nb", 1, 2, 0, false, pureMatchType("m"))
	require.NoError(t, err)
	require.EqualValues(t, 3, instrGot, "the second multiline zero-width anchor is still a match")

	for _, tc := range []struct {
		name string
		mode string
		want string
	}{
		{name: "case_insensitive", mode: "i", want: "Abc"},
		{name: "case_sensitive", mode: "c", want: "abc"},
		{name: "multiline_anchor_after_position", mode: "m", want: "b"},
	} {
		t.Run("substr_"+tc.name, func(t *testing.T) {
			subject, pattern, pos := "Abc abc", "abc", int64(1)
			if tc.mode == "m" {
				subject, pattern, pos = "a\nb", "^b", 3
			}
			matched, got, err := op.regMap.regularSubstrWithMatchType(
				pattern, subject, pos, 1, false, pureMatchType(tc.mode))
			require.NoError(t, err)
			require.True(t, matched)
			require.Equal(t, tc.want, got)
		})
	}
	matched, substrGot, err := op.regMap.regularSubstrWithMatchType(
		"^b", "a\nb", 3, 1, false, pureMatchType("c"))
	require.NoError(t, err)
	require.False(t, matched)
	require.Empty(t, substrGot)
	matched, substrGot, err = op.regMap.regularSubstrWithMatchType(
		"^", "a\nb", 3, 1, false, pureMatchType("m"))
	require.NoError(t, err)
	require.True(t, matched, "a zero-width match is distinct from no match")
	require.Empty(t, substrGot)

	for _, tc := range []struct {
		name string
		mode string
		want string
	}{
		{name: "case_insensitive", mode: "i", want: "X X"},
		{name: "case_sensitive", mode: "c", want: "Abc X"},
	} {
		t.Run("replace_"+tc.name, func(t *testing.T) {
			got, err := op.regMap.regularReplaceWithMatchType(
				"abc", "Abc abc", "X", 1, 0, false, pureMatchType(tc.mode))
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	replaceGot, err := op.regMap.regularReplaceWithMatchType(
		"^b", "a\nb", "X", 3, 1, false, pureMatchType("m"))
	require.NoError(t, err)
	require.Equal(t, "a\nX", replaceGot,
		"the position-aware iterator must compile its wrapped matcher with match_type flags")
	replaceGot, err = op.regMap.regularReplaceWithMatchType(
		"aa", "aaa", "X", 2, 1, false, pureMatchType("c"))
	require.NoError(t, err)
	require.Equal(t, "aX", replaceGot, "a discarded overlap must not suppress a match starting at pos")
	replaceGot, err = op.regMap.regularReplaceWithMatchType(
		"^", "a\nb", "X", 3, 1, false, pureMatchType("m"))
	require.NoError(t, err)
	require.Equal(t, "a\nXb", replaceGot, "a zero-width multiline match at pos remains observable")

	for _, tc := range []struct {
		name string
		mode string
		want int64
	}{
		{name: "binary_i_folds_windows_1252_bytes", mode: "i", want: 2},
		{name: "binary_c_preserves_byte_case", mode: "c", want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subject := string([]byte{0x78, 0xc9})
			pattern := string([]byte{0xe9})
			got, err := op.regMap.regularInstrWithMatchType(
				pattern, subject, 1, 1, 0, true, pureMatchType(tc.mode))
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	binarySubject := string([]byte{0x78, 0xc9})
	binaryPattern := string([]byte{0xe9})
	matched, substrGot, err = op.regMap.regularSubstrWithMatchType(
		binaryPattern, binarySubject, 1, 1, true, pureMatchType("i"))
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, string([]byte{0xc9}), substrGot)
	replaceGot, err = op.regMap.regularReplaceWithMatchType(
		binaryPattern, binarySubject, "X", 1, 0, true, pureMatchType("i"))
	require.NoError(t, err)
	require.Equal(t, "xX", replaceGot)

	// UTF-8-looking bytes are still byte positions for binary operands, including
	// a start position inside the first encoded character.
	binarySubject, binaryPattern = "中中", "中"
	instrGot, err = op.regMap.regularInstrWithMatchType(
		binaryPattern, binarySubject, 2, 1, 0, true, pureMatchType("i"))
	require.NoError(t, err)
	require.EqualValues(t, 4, instrGot)
	matched, substrGot, err = op.regMap.regularSubstrWithMatchType(
		binaryPattern, binarySubject, 2, 1, true, pureMatchType("i"))
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, "中", substrGot)
	replaceGot, err = op.regMap.regularReplaceWithMatchType(
		binaryPattern, binarySubject, "X", 2, 1, true, pureMatchType("i"))
	require.NoError(t, err)
	require.Equal(t, "中X", replaceGot)
}

func TestRegexpMatchTypeParser(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  string
	}{
		{input: "u", want: "u"},
		{input: "mu", want: "mu"},
		{input: "nu", want: "su"},
		{input: "ic", want: ""},
		{input: "ci", want: "i"},
	} {
		got, err := getPureMatchType("regexp_like", tc.input)
		require.NoError(t, err, tc.input)
		require.Equal(t, tc.want, got, tc.input)
	}
	_, err := getPureMatchType("regexp_like", "z")
	require.Error(t, err)
}

func Test_BuiltIn_RegexpPositiveOccurrenceReturnsOnlyRequestedMatch(t *testing.T) {
	op := newOpBuiltInRegexp()
	const subject = "aaaaaaaaaaaaaaaa"

	for _, binary := range []bool{false, true} {
		reg, err := op.regMap.getRegularMatcherWithMode("a", binary)
		require.NoError(t, err)
		match, found, err := op.regMap.regexpNthMatchAtOrAfter(reg, "a", subject, 12, binary, 1)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, [2]int{12, 13}, match,
			"only the requested match is retained, binary=%v", binary)
	}

	got, err := op.regMap.regularReplace("a", subject, "X", 13, 0)
	require.NoError(t, err)
	require.Equal(t, "aaaaaaaaaaaaXXXX", got)
}

func Test_BuiltIn_RegexpStartAwareIteratorMatchesFreshSearchForContextFreePatterns(t *testing.T) {
	op := newOpBuiltInRegexp()
	const subject = "aba中a"
	for _, pattern := range []string{"a", "a+", ".", "中|b", "[ab]+"} {
		reg, err := op.regMap.getRegularMatcher(pattern)
		require.NoError(t, err)
		for _, start := range []int{0, 1, 2, 3, 6} {
			for _, limit := range []int{1, 2, -1} {
				expected := reg.FindAllStringIndex(subject[start:], limit)
				for i := range expected {
					expected[i][0] += start
					expected[i][1] += start
				}
				actual := make([][]int, 0, len(expected))
				visitLimit := int64(limit)
				if limit < 0 {
					visitLimit = 0
				}
				err := op.regMap.regexpVisitAtOrAfter(
					reg, pattern, subject, start, false, visitLimit,
					func(matchStart, matchEnd int) {
						actual = append(actual, []int{matchStart, matchEnd})
					})
				require.NoError(t, err)
				require.Len(t, actual, len(expected),
					"pattern=%q start=%d limit=%d", pattern, start, limit)
				for i := range expected {
					require.Equal(t, expected[i], actual[i],
						"pattern=%q start=%d limit=%d match=%d", pattern, start, limit, i)
				}
			}
		}
	}
}

func Test_BuiltIn_RegexpZeroWidthIterationUsesMySQLSequence(t *testing.T) {
	op := newOpBuiltInRegexp()
	for _, tc := range []struct {
		pattern    string
		subject    string
		position   int64
		occurrence int64
		want       int64
	}{
		{pattern: "a*", subject: "abc", position: 1, occurrence: 2, want: 2},
		{pattern: "b*", subject: "abc", position: 2, occurrence: 2, want: 3},
	} {
		got, err := op.regMap.regularInstr(tc.pattern, tc.subject, tc.position, tc.occurrence, 0)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, "%+v", tc)
	}
}

func Test_BuiltIn_RegexpEmptyMatchMetadataIsBoundedWithMatcherCache(t *testing.T) {
	op := newOpBuiltInRegexp()
	for _, tc := range []struct {
		pattern string
		want    bool
	}{
		{pattern: "a+", want: false},
		{pattern: "a*", want: true},
		{pattern: "^a", want: false},
		{pattern: `\b`, want: true},
		{pattern: "a|$", want: true},
	} {
		_, got, err := op.regMap.getRegularMatcherInfoWithMode(tc.pattern, false)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, tc.pattern)
	}
	for i := 0; i < mapSizeForRegexp*2; i++ {
		_, _, err := op.regMap.getRegularMatcherInfoWithMode(fmt.Sprintf("x%d", i), false)
		require.NoError(t, err)
	}
	require.LessOrEqual(t, len(op.regMap.mp), mapSizeForRegexp)
	require.Equal(t, len(op.regMap.mp), len(op.regMap.mayMatchEmpty))
}

func Test_BuiltIn_RegexpBinaryPositions(t *testing.T) {
	for _, oid := range []types.T{types.T_binary, types.T_varbinary, types.T_blob} {
		t.Run(oid.String(), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			subjectType := types.New(oid, 6, 0)
			patternType := types.New(oid, 3, 0)

			instr := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(subjectType, []string{"中中"}, nil),
					NewFunctionTestInput(patternType, []string{"中"}, nil),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
				},
				NewFunctionTestResult(types.T_int64.ToType(), false, []int64{4}, nil),
				newOpBuiltInRegexp().builtInRegexpInstr)
			ok, info := instr.RunAndFree()
			require.True(t, ok, info)

			instrEnd := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(subjectType, []string{"中中"}, nil),
					NewFunctionTestInput(patternType, []string{"中"}, nil),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, nil),
					NewFunctionTestInput(types.T_int8.ToType(), []int8{1}, nil),
				},
				NewFunctionTestResult(types.T_int64.ToType(), false, []int64{7}, nil),
				newOpBuiltInRegexp().builtInRegexpInstr)
			ok, info = instrEnd.RunAndFree()
			require.True(t, ok, info)

			substr := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(subjectType, []string{"中中"}, nil),
					NewFunctionTestInput(patternType, []string{"中"}, nil),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
				},
				NewFunctionTestResult(types.T_varbinary.ToType(), false, []string{"中"}, nil),
				newOpBuiltInRegexp().builtInRegexpSubstr)
			ok, info = substr.RunAndFree()
			require.True(t, ok, info)

			replace := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(subjectType, []string{"中中"}, nil),
					NewFunctionTestInput(patternType, []string{"中"}, nil),
					NewFunctionTestInput(types.T_varbinary.ToType(), []string{"X"}, nil),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, nil),
				},
				NewFunctionTestResult(types.T_varbinary.ToType(), false, []string{"中X"}, nil),
				newOpBuiltInRegexp().builtInRegexpReplace)
			ok, info = replace.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func Test_BuiltIn_RegexpBinaryMatcherStartsAtEveryByte(t *testing.T) {
	op := newOpBuiltInRegexp()
	subject := string([]byte{0xe4, 0xb8, 0xad, 0xff})

	for pos, want := range [][]byte{{0xe4}, {0xb8}, {0xad}, {0xff}} {
		start, err := op.regMap.regularInstrWithMode(".", subject, int64(pos+1), 1, 0, true)
		require.NoError(t, err)
		require.Equal(t, int64(pos+1), start, "position %d", pos+1)
		end, err := op.regMap.regularInstrWithMode(".", subject, int64(pos+1), 1, 1, true)
		require.NoError(t, err)
		require.Equal(t, int64(pos+2), end, "position %d", pos+1)

		matched, got, err := op.regMap.regularSubstrWithMode(".", subject, int64(pos+1), 1, true)
		require.NoError(t, err)
		require.True(t, matched)
		require.Equal(t, want, []byte(got), "position %d", pos+1)
	}

	for pos := int64(1); pos <= int64(len("中")); pos++ {
		start, err := op.regMap.regularInstrWithMode("^", "中", pos, 1, 0, true)
		require.NoError(t, err)
		require.Equal(t, pos, start, "zero-width position %d", pos)
		end, err := op.regMap.regularInstrWithMode(".*", "中", pos, 1, 1, true)
		require.NoError(t, err)
		require.Equal(t, int64(len("中")+1), end, "match-all position %d", pos)
	}

	got, err := op.regMap.regularReplaceWithMode(".*", "中中", "X", 2, 1, true)
	require.NoError(t, err)
	require.Equal(t, []byte{0xe4, 'X'}, []byte(got))

	got, err = op.regMap.regularReplaceWithMode(".", string([]byte{0xe4}), "中", 1, 0, true)
	require.NoError(t, err)
	require.Equal(t, "中", got)

	for pos := int64(2); pos <= 3; pos++ {
		matched, got, err := op.regMap.regularSubstrWithMode("^|.", "中", pos, 1, true)
		require.NoError(t, err)
		require.True(t, matched)
		require.Equal(t, []byte{[]byte("中")[pos-1]}, []byte(got), "position %d", pos)
	}

	invalid := string([]byte{0xff, 0xfe})
	for pos, want := range [][]byte{{0xff}, {0xfe}} {
		start, err := op.regMap.regularInstrWithMode(".", invalid, int64(pos+1), 1, 0, true)
		require.NoError(t, err)
		require.Equal(t, int64(pos+1), start)

		matched, got, err := op.regMap.regularSubstrWithMode(".", invalid, int64(pos+1), 1, true)
		require.NoError(t, err)
		require.True(t, matched)
		require.Equal(t, want, []byte(got))
	}
}

func Test_BuiltIn_RegexpBinaryPatternByteEscapes(t *testing.T) {
	op := newOpBuiltInRegexp()
	for value := 0x80; value <= 0xff; value++ {
		got, err := op.regMap.regularInstrWithMode(
			fmt.Sprintf(`\x%02X`, value), string([]byte{byte(value)}), 1, 1, 0, true)
		require.NoError(t, err, "byte 0x%02X", value)
		require.Equal(t, int64(1), got, "byte 0x%02X", value)
	}
	for _, tc := range []struct {
		name    string
		pattern string
		subject string
		want    int64
	}{
		{name: "raw byte", pattern: string([]byte{0xff}), subject: string([]byte{0xff}), want: 1},
		{name: "hex byte", pattern: `\xFF`, subject: string([]byte{0xff}), want: 1},
		{name: "braced hex byte", pattern: `\x{FF}`, subject: string([]byte{0xff}), want: 1},
		{name: "octal byte", pattern: `\377`, subject: string([]byte{0xff}), want: 1},
		{name: "byte range", pattern: `[\x80-\xFF]`, subject: string([]byte{0x7f, 0x80}), want: 2},
		{name: "negated byte range", pattern: `[^\x00-\xFE]`, subject: string([]byte{0xfe, 0xff}), want: 2},
		{name: "ascii hex", pattern: `\x41`, subject: "A", want: 1},
		{name: "quoted escape text", pattern: `\Q\xFF\E`, subject: `\xFF`, want: 1},
		{name: "escaped slash", pattern: `\\xFF`, subject: `\xFF`, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := op.regMap.regularInstrWithMode(tc.pattern, tc.subject, 1, 1, 0, true)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	matched, got, err := op.regMap.regularSubstrWithMode(`\xFF`, string([]byte{0xfe, 0xff}), 1, 1, true)
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, []byte{0xff}, []byte(got))

	got, err = op.regMap.regularReplaceWithMode(`[\x80-\xFF]`, string([]byte{0x7f, 0x80, 0xff}), "X", 1, 0, true)
	require.NoError(t, err)
	require.Equal(t, []byte{0x7f, 'X', 'X'}, []byte(got))
}

func Test_BuiltIn_RegexpBinaryPatternCannotAddressInternalAlphabet(t *testing.T) {
	op := newOpBuiltInRegexp()
	for _, pattern := range []string{`\x{100}`, `\x{E080}`, `[\x{E080}]`, `\p{Co}`, `\P{ASCII}`} {
		t.Run(pattern, func(t *testing.T) {
			_, err := op.regMap.regularInstrWithMode(
				pattern, string([]byte{0x80}), 1, 1, 0, true)
			require.Error(t, err)
		})
	}

	// A raw Unicode code point remains its UTF-8 byte sequence in byte mode; it
	// must never alias the single private-use rune representing byte 0x80.
	position, err := op.regMap.regularInstrWithMode(
		"\ue080", string([]byte{0x80}), 1, 1, 0, true)
	require.NoError(t, err)
	require.Zero(t, position)
	position, err = op.regMap.regularInstrWithMode("\ue080", "\ue080", 1, 1, 0, true)
	require.NoError(t, err)
	require.Equal(t, int64(1), position)

	// Quoting makes the property-looking bytes literal, so it remains valid.
	position, err = op.regMap.regularInstrWithMode(
		`\Q\p{Co}\E`, `\p{Co}`, 1, 1, 0, true)
	require.NoError(t, err)
	require.Equal(t, int64(1), position)

	// Unicode regexp behavior remains available for nonbinary text.
	position, err = op.regMap.regularInstr(`\p{Co}`, "\ue080", 1, 1, 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), position)
}

func Test_BuiltIn_RegexpPositionAnchorPolicies(t *testing.T) {
	op := newOpBuiltInRegexp()

	// SUBSTR and REPLACE retain the complete matcher subject, so a nonzero
	// search position must not create a new beginning-of-subject anchor.
	matched, _, err := op.regMap.regularSubstrWithMode("^", "abc", 2, 1, false)
	require.NoError(t, err)
	require.False(t, matched)

	for _, tc := range []struct {
		pattern string
		value   string
		pos     int64
		want    string
		matched bool
	}{
		{pattern: "$", value: "abc", pos: 2, want: "", matched: true},
		{pattern: "(?m)^b", value: "a\nb", pos: 3, want: "b", matched: true},
		{pattern: `\bb`, value: "ab b", pos: 2, want: "b", matched: true},
	} {
		matched, got, err := op.regMap.regularSubstrWithMode(tc.pattern, tc.value, tc.pos, 1, false)
		require.NoError(t, err)
		require.Equal(t, tc.matched, matched, tc.pattern)
		require.Equal(t, tc.want, got, tc.pattern)
	}

	// INSTR follows MySQL's distinct suffix-subject contract. Anchors and word
	// boundaries at pos > 1 are relative to that suffix, and the reported
	// position is translated back to the original subject.
	for _, tc := range []struct {
		name      string
		pattern   string
		value     string
		pos       int64
		binary    bool
		wantStart int64
		wantEnd   int64
	}{
		{name: "text beginning", pattern: "^", value: "abc", pos: 2, wantStart: 2, wantEnd: 2},
		{name: "multiline beginning", pattern: "(?m)^b", value: "abc", pos: 2, wantStart: 2, wantEnd: 3},
		{name: "word boundary", pattern: `\bb`, value: "ab", pos: 2, wantStart: 2, wantEnd: 3},
		{name: "end", pattern: "$", value: "abc", pos: 2, wantStart: 4, wantEnd: 4},
		{name: "binary byte beginning", pattern: "^.", value: "中", pos: 2, binary: true, wantStart: 2, wantEnd: 3},
	} {
		t.Run("instr_"+tc.name, func(t *testing.T) {
			start, err := op.regMap.regularInstrWithMode(
				tc.pattern, tc.value, tc.pos, 1, 0, tc.binary)
			require.NoError(t, err)
			require.Equal(t, tc.wantStart, start)
			end, err := op.regMap.regularInstrWithMode(
				tc.pattern, tc.value, tc.pos, 1, 1, tc.binary)
			require.NoError(t, err)
			require.Equal(t, tc.wantEnd, end)
		})
	}
}

func Test_BuiltIn_RegexpUsesStaticStringDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	op := newOpBuiltInRegexp()
	for _, tc := range []struct {
		name      string
		subject   types.Type
		wantInstr int64
	}{
		{name: "binary", subject: types.T_varbinary.ToType(), wantInstr: 4},
		{name: "text", subject: types.T_varchar.ToType(), wantInstr: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(tc.subject, []string{"中中", "中中"}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"中", "中"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{2, 2}, nil),
			}

			instr := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(types.T_int64.ToType(), false, []int64{tc.wantInstr, tc.wantInstr}, nil),
				op.builtInRegexpInstr)
			defer instr.Free()
			ok, info := instr.Run()
			require.True(t, ok, info)

			substr := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"中", "中"}, nil),
				op.builtInRegexpSubstr)
			defer substr.Free()
			ok, info = substr.Run()
			require.True(t, ok, info)

			replace := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(tc.subject, []string{"中中", "中中"}, nil),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{"中", "中"}, nil),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{"X", "X"}, nil),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{2, 2}, nil),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 1}, nil),
				},
				NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"中X", "中X"}, nil),
				op.builtInRegexpReplace)
			defer replace.Free()
			ok, info = replace.Run()
			require.True(t, ok, info)
		})
	}
}

func Test_BuiltIn_RegexpUsesMatchOperandDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	varchar := types.T_varchar.ToType()
	varbinary := types.T_varbinary.ToType()
	typeFor := func(binary bool) types.Type {
		if binary {
			return varbinary
		}
		return varchar
	}

	for _, tc := range []struct {
		name string
		fn   executeLogicOfOverload
	}{
		{name: "regexp", fn: newOpBuiltInRegexp().builtInRegMatch},
		{name: "not_regexp", fn: newOpBuiltInRegexp().builtInNotRegMatch},
		{name: "regexp_like", fn: newOpBuiltInRegexp().builtInRegexpLike},
	} {
		for _, binary := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/binary=%v", tc.name, binary), func(t *testing.T) {
				want := binary
				if tc.name == "not_regexp" {
					want = !want
				}
				testCase := NewFunctionTestCase(proc,
					[]FunctionTestInput{
						NewFunctionTestInput(varchar, []string{"中"}, nil),
						NewFunctionTestInput(typeFor(binary), []string{".."}, nil),
					},
					NewFunctionTestResult(types.T_bool.ToType(), false, []bool{want}, nil), tc.fn)
				defer testCase.Free()
				ok, info := testCase.Run()
				require.True(t, ok, info)
			})
		}
	}

	for _, binary := range []bool{true, false} {
		wantInstr := int64(2)
		if binary {
			wantInstr = 4
		}
		instr := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(varchar, []string{"中中"}, nil),
				NewFunctionTestInput(typeFor(binary), []string{"中"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
			},
			NewFunctionTestResult(types.T_int64.ToType(), false, []int64{wantInstr}, nil),
			newOpBuiltInRegexp().builtInRegexpInstr)
		ok, info := instr.Run()
		require.True(t, ok, info)
		instr.Free()

		substr := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(varchar, []string{"中中"}, nil),
				NewFunctionTestInput(typeFor(binary), []string{"中"}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{2}, nil),
			},
			NewFunctionTestResult(varchar, false, []string{"中"}, nil),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		ok, info = substr.Run()
		require.True(t, ok, info)
		substr.Free()
	}

	for _, tc := range []struct {
		name            string
		binaryParameter int
		want            []string
	}{
		{name: "subject selects binary matching", binaryParameter: 0, want: []string{"\xff\xff\xff"}},
		{name: "pattern selects binary matching", binaryParameter: 1, want: []string{"\xff\xff\xff"}},
	} {
		t.Run("regexp_replace_"+tc.name, func(t *testing.T) {
			inputTypes := []types.Type{varchar, varchar, varbinary}
			inputTypes[tc.binaryParameter] = varbinary
			replace := NewFunctionTestCase(proc,
				[]FunctionTestInput{
					NewFunctionTestInput(inputTypes[0], []string{"中"}, nil),
					NewFunctionTestInput(inputTypes[1], []string{"."}, nil),
					NewFunctionTestInput(inputTypes[2], []string{"\xff"}, nil),
				},
				NewFunctionTestResult(varchar, false, tc.want, nil),
				newOpBuiltInRegexp().builtInRegexpReplace)
			defer replace.Free()
			ok, info := replace.Run()
			require.True(t, ok, info)
		})
	}

	for _, tc := range []struct {
		name          string
		replacement   string
		want          string
		controlInputs []FunctionTestInput
	}{
		{name: "three arguments", replacement: "\xff", want: "ÿ"},
		{
			name: "four arguments", replacement: "\x80", want: "€",
			controlInputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, nil),
			},
		},
		{
			name: "five arguments", replacement: "中", want: "ä¸­",
			controlInputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{0}, nil),
			},
		},
	} {
		t.Run("regexp_replace_binary_replacement_does_not_select_domain_"+tc.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(varchar, []string{"中"}, nil),
				NewFunctionTestInput(varchar, []string{"."}, nil),
				NewFunctionTestInput(varbinary, []string{tc.replacement}, nil),
			}
			inputs = append(inputs, tc.controlInputs...)
			replace := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(varchar, false, []string{tc.want}, nil),
				newOpBuiltInRegexp().builtInRegexpReplace)
			defer replace.Free()
			ok, info := replace.Run()
			require.True(t, ok, info)
		})
	}

	// A binary replacement must not make the text pattern pass through the
	// binary-regexp validator. This Unicode escape is legal in text mode and
	// intentionally rejected in byte mode.
	replaceWithUnicodePattern := NewFunctionTestCase(proc,
		[]FunctionTestInput{
			NewFunctionTestInput(varchar, []string{"Ā"}, nil),
			NewFunctionTestInput(varchar, []string{`\x{100}`}, nil),
			NewFunctionTestInput(varbinary, []string{"X"}, nil),
		},
		NewFunctionTestResult(varchar, false, []string{"X"}, nil),
		newOpBuiltInRegexp().builtInRegexpReplace)
	defer replaceWithUnicodePattern.Free()
	ok, info := replaceWithUnicodePattern.Run()
	require.True(t, ok, info)
}

func TestRegexpBinaryBytesToText(t *testing.T) {
	for _, tc := range []struct {
		name        string
		replacement string
		want        string
	}{
		{name: "ASCII is unchanged", replacement: "AZ", want: "AZ"},
		{name: "latin1 upper byte", replacement: "\xff", want: "ÿ"},
		{name: "windows 1252 printable byte", replacement: "\x80", want: "€"},
		{name: "windows 1252 undefined byte", replacement: "\x81", want: "\u0081"},
		{name: "ASCII suffix after high byte", replacement: "\xffA", want: "ÿA"},
		{name: "utf8 looking bytes are decoded independently", replacement: "中", want: "ä¸\u00ad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, regexpBinaryBytesToText(tc.replacement))
		})
	}

	windows1252Bytes := make([]byte, 0x20)
	for i := range windows1252Bytes {
		windows1252Bytes[i] = byte(0x80 + i)
	}
	require.Equal(t,
		"€\u0081‚ƒ„…†‡ˆ‰Š‹Œ\u008dŽ\u008f\u0090‘’“”•–—˜™š›œ\u009džŸ",
		regexpBinaryBytesToText(string(windows1252Bytes)))

	latin1Bytes := make([]byte, 0x60)
	latin1Runes := make([]rune, 0, len(latin1Bytes))
	for i := range latin1Bytes {
		latin1Bytes[i] = byte(0xa0 + i)
		latin1Runes = append(latin1Runes, rune(0xa0+i))
	}
	require.Equal(t, string(latin1Runes),
		regexpBinaryBytesToText(string(latin1Bytes)))

	allBytes := make([]byte, 256)
	for i := range allBytes {
		allBytes[i] = byte(i)
	}
	allBinary := string(allBytes)
	encoded := regexpBinaryBytesToText(allBinary)
	require.Equal(t, allBinary, decodeBinaryRegexpText(encoded),
		"the binary i facade must round-trip every possible byte")
	for start := 0; start <= len(allBinary); start++ {
		encoded, encodedStart := encodeBinaryRegexpText(allBinary, start)
		require.Equal(t, allBinary[:start], decodeBinaryRegexpText(encoded[:encodedStart]),
			"position %d must map to an encoded rune boundary", start)
	}

	proc := testutil.NewProcess(t)
	constantBinary, err := vector.NewConstBytes(types.T_blob.ToType(), []byte{0xff}, 2, proc.Mp())
	require.NoError(t, err)
	defer constantBinary.Free(proc.Mp())
	converter := newRegexpReplacementDomainConverter(constantBinary, false)
	require.True(t, converter.mayBeBinary)
	require.True(t, converter.constant)
	require.Equal(t, "\xff", converter.forMatchDomain("\xff", 0, true))
	require.False(t, converter.constantTextConverted,
		"a binary match must not pay for text conversion")
	require.Equal(t, "ÿ", converter.forMatchDomain("\xff", 0, false))
	require.True(t, converter.constantTextConverted)
	require.Equal(t, "ÿ", converter.forMatchDomain("\xff", 1, false),
		"a constant replacement must reuse its converted value across rows")

	constantText, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("中"), 1, proc.Mp())
	require.NoError(t, err)
	defer constantText.Free(proc.Mp())
	textConverter := newRegexpReplacementDomainConverter(constantText, false)
	require.False(t, textConverter.mayBeBinary)
	require.Equal(t, "中", textConverter.forMatchDomain("中", 0, false))
	require.False(t, textConverter.constantTextConverted)
}

func TestRegexpFunctionsPreserveBinaryOverloadDomain(t *testing.T) {
	for _, oid := range []types.T{types.T_binary, types.T_varbinary, types.T_blob} {
		subject := types.New(oid, 32, 0)
		text := types.T_varchar.ToType()
		int64Type := types.T_int64.ToType()
		int8Type := types.T_int8.ToType()
		for _, tc := range []struct {
			name     string
			args     []types.Type
			wantCast bool
		}{
			{name: "ord", args: []types.Type{subject}},
			{name: "regexp_instr", args: []types.Type{subject, subject}},
			{name: "regexp_substr", args: []types.Type{subject, subject}},
			{name: "regexp_replace", args: []types.Type{subject, subject, subject}},
			{name: "regexp_instr", args: []types.Type{subject, subject, int64Type, int64Type, int8Type, text}, wantCast: true},
			{name: "regexp_substr", args: []types.Type{subject, subject, int64Type, int64Type, text}},
			{name: "regexp_replace", args: []types.Type{subject, subject, subject, int64Type, int64Type, text}},
		} {
			resolved := mustResolveFunction(t, context.Background(), tc.name, tc.args)
			_, needsCast := resolved.ShouldDoImplicitTypeCast()
			require.Equal(t, tc.wantCast, needsCast, "%s(%s)", tc.name, oid)
			if tc.name == "regexp_substr" || tc.name == "regexp_replace" {
				require.Equal(t, types.StringDomainBinary, types.StaticStringDomain(resolved.GetReturnType()))
			}
		}
	}
}

func TestRegexpFunctionsRejectStaticMixedStringDomains(t *testing.T) {
	ctx := context.Background()
	text := types.T_varchar.ToType()
	binary := types.T_varbinary.ToType()
	fixedBinary := types.T_binary.ToType()
	blob := types.T_blob.ToType()
	any := types.T_any.ToType()
	int64Type := types.T_int64.ToType()
	int8Type := types.T_int8.ToType()

	for _, tc := range []struct {
		name string
		args []types.Type
	}{
		{name: "reg_match_subject", args: []types.Type{binary, text}},
		{name: "not_reg_match_pattern", args: []types.Type{text, binary}},
		{name: "regexp_like_subject", args: []types.Type{binary, text, text}},
		{name: "regexp_instr_pattern", args: []types.Type{text, binary, int64Type, int64Type, int8Type}},
		{name: "regexp_instr_match_type_pattern", args: []types.Type{text, binary, int64Type, int64Type, int8Type, text}},
		{name: "regexp_substr_subject", args: []types.Type{binary, text, int64Type, int64Type}},
		{name: "regexp_substr_match_type_pattern", args: []types.Type{text, binary, int64Type, int64Type, text}},
		{name: "regexp_replace_subject", args: []types.Type{binary, text, text, int64Type, int64Type}},
		{name: "regexp_replace_pattern", args: []types.Type{text, binary, text}},
		{name: "regexp_replace_replacement", args: []types.Type{text, text, binary}},
		{name: "regexp_replace_match_type_replacement", args: []types.Type{text, text, binary, int64Type, int64Type, text}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			functionName := strings.TrimSuffix(tc.name, "_subject")
			functionName = strings.TrimSuffix(functionName, "_pattern")
			functionName = strings.TrimSuffix(functionName, "_replacement")
			functionName = strings.TrimSuffix(functionName, "_match_type")
			_, err := GetFunctionByName(ctx, functionName, tc.args)
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(moerr.ER_CHARACTER_SET_MISMATCH), moErr.MySQLCode())
			require.Equal(t, "HY000", moErr.SqlState())
		})
	}

	for _, tc := range []struct {
		name string
		args []types.Type
	}{
		{name: "reg_match", args: []types.Type{binary, binary}},
		{name: "regexp_like", args: []types.Type{any, text}},
		{name: "regexp_instr", args: []types.Type{text, any}},
		{name: "regexp_substr", args: []types.Type{any, binary}},
		{name: "regexp_replace", args: []types.Type{binary, any, binary}},
		{name: "regexp_replace", args: []types.Type{any, text, any}},
		{name: "regexp_instr", args: []types.Type{fixedBinary, text}},
		{name: "regexp_instr", args: []types.Type{blob, text}},
		{name: "regexp_replace", args: []types.Type{text, text, blob}},
	} {
		t.Run("accepted_"+tc.name, func(t *testing.T) {
			mustResolveFunction(t, ctx, tc.name, tc.args)
		})
	}
}

func TestRegexpFunctionsHonorStringDomainCheckModes(t *testing.T) {
	ctx := context.Background()
	text := types.T_text.ToType()
	binary := types.T_varbinary.ToType()
	fixedBinary := types.T_binary.ToType()

	resolved, err := GetFunctionByNameWithStringDomainCheckModes(
		ctx, "regexp_substr", []types.Type{text, binary},
		[]StringDomainCheckMode{StringDomainCheckDeferred, StringDomainCheckKnown})
	require.NoError(t, err)
	_, needsCast := resolved.ShouldDoImplicitTypeCast()
	require.False(t, needsCast)
	require.Equal(t, types.StringDomainBinary, types.StaticStringDomain(resolved.GetReturnType()),
		"a fixed binary operand makes binary the only legal result domain")

	_, err = GetFunctionByNameWithStringDomainCheckModes(
		ctx, "regexp_replace", []types.Type{text, text, binary},
		[]StringDomainCheckMode{StringDomainCheckDeferred, StringDomainCheckKnown, StringDomainCheckKnown})
	require.Error(t, err, "known pattern and replacement domains must remain compatible")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCharacterSetMismatch))

	_, err = GetFunctionByNameWithStringDomainCheckModes(
		ctx, "regexp_replace", []types.Type{text, binary, text},
		[]StringDomainCheckMode{StringDomainCheckDeferred, StringDomainCheckDeferred, StringDomainCheckDeferred})
	require.NoError(t, err)

	_, err = GetFunctionByNameWithStringDomainCheckModes(
		ctx, "regexp_instr", []types.Type{text, binary},
		[]StringDomainCheckMode{StringDomainCheckDeferred})
	require.Error(t, err, "a partial mask would silently assign ownership to the wrong argument")

	_, err = GetFunctionByNameWithStringDomainCheckModes(
		ctx, "regexp_instr", []types.Type{text, binary},
		[]StringDomainCheckMode{StringDomainCheckKnown, StringDomainCheckKnown})
	require.Error(t, err, "an execute-time resolved mask must validate every concrete domain")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCharacterSetMismatch))

	for _, tc := range []struct {
		name      string
		args      []types.Type
		modes     []StringDomainCheckMode
		wantError bool
	}{
		{
			name: "binary cast triggers against fixed text",
			args: []types.Type{fixedBinary, text},
			modes: []StringDomainCheckMode{
				StringDomainCheckBinaryCast, StringDomainCheckKnown,
			},
			wantError: true,
		},
		{
			name: "binary cast pattern triggers against fixed text",
			args: []types.Type{text, fixedBinary},
			modes: []StringDomainCheckMode{
				StringDomainCheckKnown, StringDomainCheckBinaryCast,
			},
			wantError: true,
		},
		{
			name: "physical binary field remains compatible with text",
			args: []types.Type{fixedBinary, text},
			modes: []StringDomainCheckMode{
				StringDomainCheckKnown, StringDomainCheckKnown,
			},
		},
		{
			name: "binary cast remains compatible with binary marker",
			args: []types.Type{fixedBinary, binary},
			modes: []StringDomainCheckMode{
				StringDomainCheckBinaryCast, StringDomainCheckParamMarker,
			},
		},
		{
			name: "binary marker does not trigger against fixed text",
			args: []types.Type{binary, text},
			modes: []StringDomainCheckMode{
				StringDomainCheckParamMarker, StringDomainCheckKnown,
			},
		},
		{
			name: "text marker remains incompatible with fixed binary",
			args: []types.Type{text, binary},
			modes: []StringDomainCheckMode{
				StringDomainCheckParamMarker, StringDomainCheckKnown,
			},
			wantError: true,
		},
		{
			name: "binary marker remains compatible with fixed binary",
			args: []types.Type{binary, binary},
			modes: []StringDomainCheckMode{
				StringDomainCheckParamMarker, StringDomainCheckKnown,
			},
		},
		{
			name: "mixed marker domains do not create a static binary trigger",
			args: []types.Type{binary, text},
			modes: []StringDomainCheckMode{
				StringDomainCheckParamMarker, StringDomainCheckParamMarker,
			},
		},
		{
			name: "nested runtime binary still triggers against fixed text",
			args: []types.Type{binary, text},
			modes: []StringDomainCheckMode{
				StringDomainCheckKnown, StringDomainCheckKnown,
			},
			wantError: true,
		},
		{
			name: "bare null contributes no domain",
			args: []types.Type{text, binary},
			modes: []StringDomainCheckMode{
				StringDomainCheckDomainless, StringDomainCheckKnown,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := GetFunctionByNameWithStringDomainCheckModes(
				ctx, "regexp_instr", tc.args, tc.modes)
			if tc.wantError {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrCharacterSetMismatch))
				return
			}
			require.NoError(t, err)
		})
	}

	for _, tc := range []struct {
		name       string
		fn         string
		args       []types.Type
		modes      []StringDomainCheckMode
		wantDomain types.StringDomain
	}{
		{
			name: "substr binary pattern marker owns result domain",
			fn:   "regexp_substr",
			args: []types.Type{types.New(types.T_varchar, 10, 0), binary},
			modes: []StringDomainCheckMode{
				StringDomainCheckParamMarker, StringDomainCheckParamMarker,
			},
			wantDomain: types.StringDomainBinary,
		},
		{
			name: "replace binary subject marker owns result domain",
			fn:   "regexp_replace",
			args: []types.Type{binary, text, text},
			modes: []StringDomainCheckMode{
				StringDomainCheckParamMarker, StringDomainCheckParamMarker, StringDomainCheckParamMarker,
			},
			wantDomain: types.StringDomainBinary,
		},
		{
			name: "replace binary pattern marker owns result domain",
			fn:   "regexp_replace",
			args: []types.Type{text, binary, text},
			modes: []StringDomainCheckMode{
				StringDomainCheckParamMarker, StringDomainCheckParamMarker, StringDomainCheckParamMarker,
			},
			wantDomain: types.StringDomainBinary,
		},
		{
			name: "replace binary replacement marker does not own result domain",
			fn:   "regexp_replace",
			args: []types.Type{text, text, binary},
			modes: []StringDomainCheckMode{
				StringDomainCheckParamMarker, StringDomainCheckParamMarker, StringDomainCheckParamMarker,
			},
			wantDomain: types.StringDomainText,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolved, err := GetFunctionByNameWithStringDomainCheckModes(
				ctx, tc.fn, tc.args, tc.modes)
			require.NoError(t, err)
			require.Equal(t, tc.wantDomain,
				types.StaticStringDomain(resolved.GetReturnType()))
		})
	}
}

func TestRegexpStringDomainCheckModeMatrix(t *testing.T) {
	type operandState struct {
		name    string
		typ     types.Type
		mode    StringDomainCheckMode
		text    bool
		trigger bool
	}
	text := types.T_varchar.ToType()
	binary := types.T_varbinary.ToType()
	states := []operandState{
		{name: "known_text", typ: text, mode: StringDomainCheckKnown, text: true},
		{name: "known_binary", typ: binary, mode: StringDomainCheckKnown, trigger: true},
		{name: "marker_text", typ: text, mode: StringDomainCheckParamMarker, text: true},
		{name: "marker_binary", typ: binary, mode: StringDomainCheckParamMarker},
		{name: "deferred_text", typ: text, mode: StringDomainCheckDeferred},
		{name: "deferred_binary", typ: binary, mode: StringDomainCheckDeferred},
		{name: "domainless_text_shape", typ: text, mode: StringDomainCheckDomainless},
		{name: "domainless_binary_shape", typ: binary, mode: StringDomainCheckDomainless},
	}

	for _, left := range states {
		for _, middle := range states {
			for _, right := range states {
				operands := []operandState{left, middle, right}
				hasText, hasBinaryTrigger := false, false
				args := make([]types.Type, len(operands))
				modes := make([]StringDomainCheckMode, len(operands))
				for i, operand := range operands {
					args[i], modes[i] = operand.typ, operand.mode
					hasText = hasText || operand.text
					hasBinaryTrigger = hasBinaryTrigger || operand.trigger
				}

				_, err := GetFunctionByNameWithStringDomainCheckModes(
					context.Background(), "regexp_replace", args, modes)
				wantError := hasText && hasBinaryTrigger
				if wantError {
					require.Error(t, err, "%s/%s/%s", left.name, middle.name, right.name)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrCharacterSetMismatch), err)
				} else {
					require.NoError(t, err, "%s/%s/%s", left.name, middle.name, right.name)
				}
			}
		}
	}
}

func BenchmarkRegexpReplaceModes(b *testing.B) {
	text := strings.Repeat("abc中", 1024)
	ascii := strings.Repeat("abcx", 1024)
	for _, tc := range []struct {
		name    string
		pattern string
		value   string
		binary  bool
	}{
		{name: "text_utf8", pattern: ".", value: text},
		{name: "binary_ascii", pattern: ".", value: ascii, binary: true},
		{name: "binary_utf8_bytes", pattern: ".", value: text, binary: true},
		{name: "zero_width_text", pattern: "a*", value: strings.Repeat("abc", 1024)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			op := newOpBuiltInRegexp()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := op.regMap.regularReplaceWithMode(tc.pattern, tc.value, "X", 1, 0, tc.binary); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkRegexpPositionNearEndDenseMatches(b *testing.B) {
	const size = 1 << 20
	asciiSubject := strings.Repeat("a", size)
	highByteSubject := strings.Repeat("\xff", size)
	position := int64(size - 7)
	for _, tc := range []struct {
		name       string
		pattern    string
		subject    string
		binary     bool
		replaceAll bool
	}{
		{name: "instr_text", pattern: "a", subject: asciiSubject},
		{name: "instr_binary_ascii", pattern: "a", subject: asciiSubject, binary: true},
		{name: "instr_binary_high_byte", pattern: "\xff", subject: highByteSubject, binary: true},
		{name: "replace_all_text", pattern: "a", subject: asciiSubject, replaceAll: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			op := newOpBuiltInRegexp()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if tc.replaceAll {
					if _, err := op.regMap.regularReplaceWithMode(
						tc.pattern, tc.subject, "X", position, 0, tc.binary); err != nil {
						b.Fatal(err)
					}
					continue
				}
				if _, err := op.regMap.regularInstrWithMode(
					tc.pattern, tc.subject, position, 1, 0, tc.binary); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func Test_BuiltIn_RegexpEmptySubject(t *testing.T) {
	proc := testutil.NewProcess(t)
	op := newOpBuiltInRegexp()

	defaultInputs := []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"", "", "", ""}, []bool{false, false, true, false}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"^$", "x", "^$", "^$"}, []bool{false, false, false, true}),
	}
	for _, tc := range []struct {
		name     string
		fn       executeLogicOfOverload
		expected FunctionTestResult
	}{
		{
			name:     "regexp_instr_default_position",
			fn:       op.builtInRegexpInstr,
			expected: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 0, 0, 0}, []bool{false, false, true, true}),
		},
		{
			name:     "regexp_substr_default_position",
			fn:       op.builtInRegexpSubstr,
			expected: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"", "", "", ""}, []bool{false, true, true, true}),
		},
		{
			name:     "regexp_like_control",
			fn:       op.builtInRegexpLike,
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false, false}, []bool{false, false, true, true}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFunction(t, proc, tc.fn, tc.expected, defaultInputs...)
		})
	}

	explicitInputs := append(defaultInputs[:2:2],
		NewFunctionTestInput(types.T_int64.ToType(), []int64{1, 1, 1, 1}, []bool{false, false, false, false}))
	for _, tc := range []struct {
		name     string
		fn       executeLogicOfOverload
		expected FunctionTestResult
	}{
		{
			name:     "regexp_instr_explicit_position",
			fn:       op.builtInRegexpInstr,
			expected: NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 0, 0, 0}, []bool{false, false, true, true}),
		},
		{
			name:     "regexp_substr_explicit_position",
			fn:       op.builtInRegexpSubstr,
			expected: NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"", "", "", ""}, []bool{false, true, true, true}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFunction(t, proc, tc.fn, tc.expected, explicitInputs...)
		})
	}

	_, err := op.regMap.regularInstr("^$", "", 0, 1, 0)
	require.Error(t, err)
	for _, pos := range []int64{1, 2, 5, 100} {
		index, err := op.regMap.regularInstr("^$", "", pos, 1, 0)
		require.NoError(t, err)
		require.Equal(t, pos, index)
	}
	index, err := op.regMap.regularInstr(".", "", 5, 1, 0)
	require.NoError(t, err)
	require.Zero(t, index)
	index, err = op.regMap.regularInstr("^$", "", 5, 2, 0)
	require.NoError(t, err)
	require.Zero(t, index)
	index, err = op.regMap.regularInstrWithMode("^$", "", 5, 1, 1, true)
	require.NoError(t, err)
	require.Equal(t, int64(5), index)

	for _, pos := range []int64{0, 2} {
		_, _, err = op.regMap.regularSubstr("^$", "", pos, 1)
		require.Error(t, err)
	}

	_, err = op.regMap.regularInstr("^$", "", 1, 0, 0)
	require.NoError(t, err)
	_, err = op.regMap.regularInstr("^$", "", 1, 1, -1)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrWrongArguments), err)
	_, err = op.regMap.regularInstr("^$", "", 1, 1, 2)
	require.Error(t, err)
	_, err = op.regMap.regularInstr("*", "", 1, 1, 0)
	require.Error(t, err)

	for _, tc := range []struct {
		name    string
		subject string
		pattern string
	}{
		{name: "empty_subject", subject: "", pattern: "^$"},
		{name: "nonempty_subject", subject: "Cat", pattern: "Cat"},
	} {
		t.Run("regexp_instr_negative_return_option_"+tc.name, func(t *testing.T) {
			inputs := []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.subject}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.pattern}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, nil),
				NewFunctionTestInput(types.T_int64.ToType(), []int64{1}, nil),
				NewFunctionTestConstInput(types.T_int64.ToType(), []int64{-1}, nil),
			}
			tcc := NewFunctionTestCase(proc, inputs,
				NewFunctionTestResult(types.T_int64.ToType(), false, nil, nil),
				op.builtInRegexpInstr)
			defer tcc.Free()
			_, err := tcc.DebugRun()
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrWrongArguments), err)
		})
	}

	_, _, err = op.regMap.regularSubstr("^$", "", 1, 0)
	require.NoError(t, err)
	_, _, err = op.regMap.regularSubstr("*", "", 1, 1)
	require.Error(t, err)
}

func Test_BuiltIn_RegularLike(t *testing.T) {
	op := newOpBuiltInRegexp()

	cs := []struct {
		pat       string
		str       string
		matchType string
		expected  bool
	}{
		{pat: ".*", str: "Cat", matchType: "c", expected: true},
		{pat: "b+", str: "Cat", matchType: "c", expected: false},
		{pat: "^Ca", str: "Cat", matchType: "c", expected: true},
		{pat: "^Da", str: "Cat", matchType: "c", expected: false},
		{pat: "cat", str: "Cat", matchType: "", expected: false},
		{pat: "cat", str: "Cat", matchType: "i", expected: true},
		{pat: ".", str: "\n", matchType: "", expected: false},
		{pat: ".", str: "\n", matchType: "n", expected: true},
		{pat: "last$", str: "last\nday", matchType: "", expected: false},
		{pat: "last$", str: "last\nday", matchType: "m", expected: true},
		{pat: "abc", str: "ABC", matchType: "icicc", expected: false},
		{pat: "abc", str: "ABC", matchType: "ccici", expected: true},
	}

	for i, c := range cs {
		match, err := op.regMap.regularLike(c.pat, c.str, c.matchType)
		require.NoError(t, err, i)
		require.Equal(t, c.expected, match, i)
	}

	for _, tc := range []struct {
		name      string
		pattern   string
		subject   string
		matchType string
		want      bool
	}{
		{name: "binary honors case insensitive flag", pattern: "a", subject: "A", matchType: "i", want: true},
		{name: "binary honors rightmost insensitive flag", pattern: "a", subject: "A", matchType: "ci", want: true},
		{name: "binary honors rightmost sensitive flag", pattern: "a", subject: "A", matchType: "ic", want: false},
		{name: "binary CP-1252 folds latin one high bytes", pattern: "\xe9", subject: "\xc9", matchType: "i", want: true},
		{name: "binary CP-1252 folds extension high bytes", pattern: "\x9a", subject: "\x8a", matchType: "i", want: true},
		{name: "binary CP-1252 folds escaped high bytes", pattern: `\xE9`, subject: "\xc9", matchType: "i", want: true},
		{name: "binary CP-1252 keeps unrelated high bytes distinct", pattern: "\xff", subject: "\xfe", matchType: "i", want: false},
		{name: "binary high bytes remain sensitive under c", pattern: "\xe9", subject: "\xc9", matchType: "ic", want: false},
		{name: "binary keeps multiline flag", pattern: "^b", subject: "A\nb", matchType: "im", want: true},
		{name: "binary multiline honors insensitive flag", pattern: "^B", subject: "A\nb", matchType: "im", want: true},
		{name: "binary keeps dotall flag", pattern: ".", subject: "\n", matchType: "in", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			match, err := op.regMap.regularLikeWithMode(tc.pattern, tc.subject, tc.matchType, true)
			require.NoError(t, err)
			require.Equal(t, tc.want, match)
		})
	}

	_, err := op.regMap.regularLikeWithMode("a", "A", "ix", true)
	require.Error(t, err, "binary mode must not bypass match_type validation")

}

func Test_BuiltIn_RegexpLikeBinaryCaseSensitivity(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		typ  types.Type
		want bool
	}{
		{types.T_varbinary.ToType(), false},
		{types.T_varchar.ToType(), true},
	} {
		testCase := NewFunctionTestCase(proc,
			[]FunctionTestInput{
				NewFunctionTestInput(tc.typ, []string{"É"}, nil),
				NewFunctionTestInput(tc.typ, []string{"é"}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"i"}, nil),
			},
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{tc.want}, nil),
			newOpBuiltInRegexp().builtInRegexpLike)
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info, tc.typ.String())
	}
}

func Test_BuiltIn_RegexpValueFunctionsRejectEmptyPattern(t *testing.T) {
	proc := testutil.NewProcess(t)
	text := types.T_varchar.ToType()
	int64Type := types.T_int64.ToType()
	int8Type := types.T_int8.ToType()
	nullText := NewFunctionTestInput(text, []string{""}, []bool{true})
	emptyPattern := NewFunctionTestInput(text, []string{""}, []bool{false})
	nullInt64 := NewFunctionTestInput(int64Type, []int64{0}, []bool{true})
	nullInt8 := NewFunctionTestInput(int8Type, []int8{0}, []bool{true})

	for _, tc := range []struct {
		name       string
		fn         executeLogicOfOverload
		inputs     []FunctionTestInput
		resultType types.Type
	}{
		{name: "instr_2", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{nullText, emptyPattern}, resultType: int64Type},
		{name: "instr_3", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{nullText, emptyPattern, nullInt64}, resultType: int64Type},
		{name: "instr_4", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{nullText, emptyPattern, nullInt64, nullInt64}, resultType: int64Type},
		{name: "instr_5", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{nullText, emptyPattern, nullInt64, nullInt64, nullInt8}, resultType: int64Type},
		{name: "substr_2", fn: newOpBuiltInRegexp().builtInRegexpSubstr, inputs: []FunctionTestInput{nullText, emptyPattern}, resultType: text},
		{name: "substr_3", fn: newOpBuiltInRegexp().builtInRegexpSubstr, inputs: []FunctionTestInput{nullText, emptyPattern, nullInt64}, resultType: text},
		{name: "substr_4", fn: newOpBuiltInRegexp().builtInRegexpSubstr, inputs: []FunctionTestInput{nullText, emptyPattern, nullInt64, nullInt64}, resultType: text},
		{name: "replace_3", fn: newOpBuiltInRegexp().builtInRegexpReplace, inputs: []FunctionTestInput{nullText, emptyPattern, nullText}, resultType: text},
		{name: "replace_4", fn: newOpBuiltInRegexp().builtInRegexpReplace, inputs: []FunctionTestInput{nullText, emptyPattern, nullText, nullInt64}, resultType: text},
		{name: "replace_5", fn: newOpBuiltInRegexp().builtInRegexpReplace, inputs: []FunctionTestInput{nullText, emptyPattern, nullText, nullInt64, nullInt64}, resultType: text},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tcc := NewFunctionTestCase(
				proc, tc.inputs, NewFunctionTestResult(tc.resultType, true, nil, nil), tc.fn)
			defer tcc.Free()
			_, err := tcc.DebugRun()
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(moerr.ER_REGEXP_ILLEGAL_ARGUMENT), moErr.MySQLCode())
			require.Equal(t, "HY000", moErr.SqlState())
		})
	}

	for _, call := range []func() error{
		func() error { _, err := newOpBuiltInRegexp().regMap.regularInstr("", "abc", 0, 1, 0); return err },
		func() error { _, _, err := newOpBuiltInRegexp().regMap.regularSubstr("", "abc", 0, 1); return err },
		func() error { _, err := newOpBuiltInRegexp().regMap.regularReplace("", "abc", "X", 0, 0); return err },
	} {
		err := call()
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrRegexpIllegalArgument), err)
	}
}

func Test_BuiltIn_RegexpValidatesPresentArgumentsBeforeNullableResult(t *testing.T) {
	proc := testutil.NewProcess(t)
	text := types.T_varchar.ToType()
	int64Type := types.T_int64.ToType()
	int8Type := types.T_int8.ToType()
	nullText := NewFunctionTestInput(text, []string{""}, []bool{true})
	invalidPattern := NewFunctionTestInput(text, []string{"["}, nil)
	validPattern := NewFunctionTestInput(text, []string{"a"}, nil)
	validText := NewFunctionTestInput(text, []string{"a"}, nil)
	invalidMatchType := NewFunctionTestInput(text, []string{"z"}, nil)
	validMatchType := NewFunctionTestInput(text, []string{"c"}, nil)
	nullInt64 := NewFunctionTestInput(int64Type, []int64{0}, []bool{true})
	nullInt8 := NewFunctionTestInput(int8Type, []int8{0}, []bool{true})

	for _, tc := range []struct {
		name       string
		fn         executeLogicOfOverload
		inputs     []FunctionTestInput
		resultType types.Type
	}{
		{name: "regexp_operator_null_subject", fn: newOpBuiltInRegexp().builtInRegMatch, inputs: []FunctionTestInput{nullText, invalidPattern}, resultType: types.T_bool.ToType()},
		{name: "not_regexp_null_subject", fn: newOpBuiltInRegexp().builtInNotRegMatch, inputs: []FunctionTestInput{nullText, invalidPattern}, resultType: types.T_bool.ToType()},
		{name: "regexp_like_null_subject", fn: newOpBuiltInRegexp().builtInRegexpLike, inputs: []FunctionTestInput{nullText, invalidPattern, validMatchType}, resultType: types.T_bool.ToType()},
		{name: "regexp_like_invalid_match_type_before_null_subject", fn: newOpBuiltInRegexp().builtInRegexpLike, inputs: []FunctionTestInput{nullText, validPattern, invalidMatchType}, resultType: types.T_bool.ToType()},
		{name: "regexp_like_invalid_match_type_before_null_pattern", fn: newOpBuiltInRegexp().builtInRegexpLike, inputs: []FunctionTestInput{validText, nullText, invalidMatchType}, resultType: types.T_bool.ToType()},
		{name: "instr_2_null_subject", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{nullText, invalidPattern}, resultType: int64Type},
		{name: "instr_3_null_position", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{validText, invalidPattern, nullInt64}, resultType: int64Type},
		{name: "instr_4_null_occurrence", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{validText, invalidPattern, NewFunctionTestInput(int64Type, []int64{1}, nil), nullInt64}, resultType: int64Type},
		{name: "instr_5_null_result_option", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{validText, invalidPattern, NewFunctionTestInput(int64Type, []int64{1}, nil), NewFunctionTestInput(int64Type, []int64{1}, nil), nullInt8}, resultType: int64Type},
		{name: "instr_6_invalid_match_type_before_null_subject", fn: newOpBuiltInRegexp().builtInRegexpInstr, inputs: []FunctionTestInput{nullText, validPattern, NewFunctionTestInput(int64Type, []int64{1}, nil), NewFunctionTestInput(int64Type, []int64{1}, nil), NewFunctionTestInput(int8Type, []int8{0}, nil), invalidMatchType}, resultType: int64Type},
		{name: "substr_2_null_subject", fn: newOpBuiltInRegexp().builtInRegexpSubstr, inputs: []FunctionTestInput{nullText, invalidPattern}, resultType: text},
		{name: "substr_3_null_position", fn: newOpBuiltInRegexp().builtInRegexpSubstr, inputs: []FunctionTestInput{validText, invalidPattern, nullInt64}, resultType: text},
		{name: "substr_4_null_occurrence", fn: newOpBuiltInRegexp().builtInRegexpSubstr, inputs: []FunctionTestInput{validText, invalidPattern, NewFunctionTestInput(int64Type, []int64{1}, nil), nullInt64}, resultType: text},
		{name: "substr_5_invalid_match_type_before_null_subject", fn: newOpBuiltInRegexp().builtInRegexpSubstr, inputs: []FunctionTestInput{nullText, validPattern, NewFunctionTestInput(int64Type, []int64{1}, nil), NewFunctionTestInput(int64Type, []int64{1}, nil), invalidMatchType}, resultType: text},
		{name: "replace_3_null_replacement", fn: newOpBuiltInRegexp().builtInRegexpReplace, inputs: []FunctionTestInput{validText, invalidPattern, nullText}, resultType: text},
		{name: "replace_4_null_position", fn: newOpBuiltInRegexp().builtInRegexpReplace, inputs: []FunctionTestInput{validText, invalidPattern, validText, nullInt64}, resultType: text},
		{name: "replace_5_null_occurrence", fn: newOpBuiltInRegexp().builtInRegexpReplace, inputs: []FunctionTestInput{validText, invalidPattern, validText, NewFunctionTestInput(int64Type, []int64{1}, nil), nullInt64}, resultType: text},
		{name: "replace_6_invalid_match_type_before_null_subject", fn: newOpBuiltInRegexp().builtInRegexpReplace, inputs: []FunctionTestInput{nullText, validPattern, validText, NewFunctionTestInput(int64Type, []int64{1}, nil), NewFunctionTestInput(int64Type, []int64{1}, nil), invalidMatchType}, resultType: text},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tcc := NewFunctionTestCase(
				proc, tc.inputs, NewFunctionTestResult(tc.resultType, true, nil, nil), tc.fn)
			defer tcc.Free()
			_, err := tcc.DebugRun()
			require.Error(t, err)
		})
	}

	for _, matchType := range []string{"m", "mu"} {
		t.Run("binary_pattern_null_subject/"+matchType, func(t *testing.T) {
			tcc := NewFunctionTestCase(proc, []FunctionTestInput{
				nullText,
				NewFunctionTestInput(types.T_varbinary.ToType(), []string{`^\x{100}`}, nil),
				NewFunctionTestInput(text, []string{matchType}, nil),
			}, NewFunctionTestResult(types.T_bool.ToType(), true, nil, nil), newOpBuiltInRegexp().builtInRegexpLike)
			defer tcc.Free()
			_, err := tcc.DebugRun()
			require.Error(t, err)
			require.Contains(t, err.Error(), "binary")
		})
	}
	t.Run("valid_binary_pattern_null_subject", func(t *testing.T) {
		checkFunction(t, proc, newOpBuiltInRegexp().builtInRegexpLike,
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, []bool{true}),
			nullText,
			NewFunctionTestInput(types.T_varbinary.ToType(), []string{`^a`}, nil),
			NewFunctionTestInput(text, []string{"m"}, nil),
		)
	})

	nullMatchType := NewFunctionTestInput(text, []string{""}, []bool{true})
	for _, tc := range []struct {
		name       string
		fn         executeLogicOfOverload
		inputs     []FunctionTestInput
		resultType types.Type
		values     any
	}{
		{
			name:       "regexp_like",
			fn:         newOpBuiltInRegexp().builtInRegexpLike,
			inputs:     []FunctionTestInput{nullText, invalidPattern, nullMatchType},
			resultType: types.T_bool.ToType(),
			values:     []bool{false},
		},
		{
			name: "regexp_instr",
			fn:   newOpBuiltInRegexp().builtInRegexpInstr,
			inputs: []FunctionTestInput{
				nullText, invalidPattern,
				NewFunctionTestInput(int64Type, []int64{1}, nil),
				NewFunctionTestInput(int64Type, []int64{1}, nil),
				NewFunctionTestInput(int8Type, []int8{0}, nil),
				nullMatchType,
			},
			resultType: int64Type,
			values:     []int64{0},
		},
		{
			name: "regexp_substr",
			fn:   newOpBuiltInRegexp().builtInRegexpSubstr,
			inputs: []FunctionTestInput{
				nullText, invalidPattern,
				NewFunctionTestInput(int64Type, []int64{1}, nil),
				NewFunctionTestInput(int64Type, []int64{1}, nil),
				nullMatchType,
			},
			resultType: text,
			values:     []string{""},
		},
		{
			name: "regexp_replace",
			fn:   newOpBuiltInRegexp().builtInRegexpReplace,
			inputs: []FunctionTestInput{
				nullText, invalidPattern, validText,
				NewFunctionTestInput(int64Type, []int64{1}, nil),
				NewFunctionTestInput(int64Type, []int64{0}, nil),
				nullMatchType,
			},
			resultType: text,
			values:     []string{""},
		},
	} {
		control := NewFunctionTestCase(
			proc, tc.inputs,
			NewFunctionTestResult(tc.resultType, false, tc.values, []bool{true}),
			tc.fn,
		)
		ok, info := control.RunAndFree()
		require.True(t, ok, "%s: %s", tc.name, info)
	}
}

func Test_BuiltIn_RegexpLikeRejectsEmptyPattern(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tc := range []struct {
		name   string
		inputs []FunctionTestInput
	}{
		{
			name: "two_arguments",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc"}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{false}),
			},
		},
		{
			name: "three_arguments",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc"}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{false}),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"i"}, []bool{false}),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tcc := NewFunctionTestCase(
				proc,
				tc.inputs,
				NewFunctionTestResult(types.T_bool.ToType(), true, []bool{false}, []bool{false}),
				newOpBuiltInRegexp().builtInRegexpLike,
			)
			defer tcc.Free()

			_, err := tcc.DebugRun()
			require.Error(t, err)

			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(3685), moErr.MySQLCode())
			require.Equal(t, "HY000", moErr.SqlState())
			require.Equal(t, "Illegal argument to a regular expression.", moErr.Error())
		})
	}
}

func Test_BuiltIn_RegMatchRejectsEmptyPattern(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tc := range []struct {
		name string
		fn   executeLogicOfOverload
	}{
		{name: "reg_match", fn: newOpBuiltInRegexp().builtInRegMatch},
		{name: "not_reg_match", fn: newOpBuiltInRegexp().builtInNotRegMatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tcc := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc"}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{false}),
				},
				NewFunctionTestResult(types.T_bool.ToType(), true, []bool{false}, []bool{false}),
				tc.fn,
			)
			defer tcc.Free()

			_, err := tcc.DebugRun()
			require.Error(t, err)

			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(3685), moErr.MySQLCode())
			require.Equal(t, "HY000", moErr.SqlState())
			require.Equal(t, "Illegal argument to a regular expression.", moErr.Error())
		})
	}
}

func Test_BuiltIn_RegMatchPreservesNullPattern(t *testing.T) {
	proc := testutil.NewProcess(t)
	checkFunction(t, proc, newOpBuiltInRegexp().builtInRegMatch,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, []bool{true}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
	)
}

func Test_BuiltIn_RegMatchPreservesValidPatterns(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tc := range []struct {
		name     string
		pattern  string
		expected bool
		fn       executeLogicOfOverload
	}{
		{name: "reg_match", pattern: "^a", expected: true, fn: newOpBuiltInRegexp().builtInRegMatch},
		{name: "not_reg_match", pattern: "^z", expected: true, fn: newOpBuiltInRegexp().builtInNotRegMatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFunction(t, proc, tc.fn,
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{tc.expected}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc"}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.pattern}, nil),
			)
		})
	}
}

func Test_BuiltIn_DynamicRegexpPatternCacheOwnsKeys(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tc := range []struct {
		name       string
		resultType types.Type
		want       func(string) any
		fn         func(*opBuiltInRegexp) executeLogicOfOverload
	}{
		{
			name:       "regexp_instr",
			resultType: types.T_int64.ToType(),
			want:       func(string) any { return []int64{1} },
			fn:         func(op *opBuiltInRegexp) executeLogicOfOverload { return op.builtInRegexpInstr },
		},
		{
			name:       "regexp_substr",
			resultType: types.T_varchar.ToType(),
			want:       func(s string) any { return []string{s} },
			fn:         func(op *opBuiltInRegexp) executeLogicOfOverload { return op.builtInRegexpSubstr },
		},
		{
			name:       "regexp_operator",
			resultType: types.T_bool.ToType(),
			want:       func(string) any { return []bool{true} },
			fn:         func(op *opBuiltInRegexp) executeLogicOfOverload { return op.builtInRegMatch },
		},
		{
			name:       "regexp_like_control",
			resultType: types.T_bool.ToType(),
			want:       func(string) any { return []bool{true} },
			fn:         func(op *opBuiltInRegexp) executeLogicOfOverload { return op.builtInRegexpLike },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := newOpBuiltInRegexp()
			tcc := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{"aaaa"}, nil),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{"aaaa"}, nil),
				},
				NewFunctionTestResult(tc.resultType, false, tc.want("aaaa"), nil),
				tc.fn(op),
			)
			defer tcc.Free()

			// 先经生产入口建立惰性缓存，再设置原有的借用键碰撞反例。
			_, err := op.regMap.getRegularMatcher("sentinel")
			require.NoError(t, err)
			pattern, _ := vector.GenerateFunctionStrParameter(tcc.parameters[1]).GetStrValue(0)
			collision := findRegexpCacheHashCollision(t, op.regMap.mp, pattern)
			copy(pattern, "aaaa")

			succeed, errInfo := tcc.Run()
			require.True(t, succeed, errInfo)

			subject, _ := vector.GenerateFunctionStrParameter(tcc.parameters[0]).GetStrValue(0)
			copy(subject, collision)
			copy(pattern, collision)
			tcc.expected.wanted = tc.want(collision)

			succeed, errInfo = tcc.Run()
			require.True(t, succeed, errInfo)
		})
	}
}

// findRegexpCacheHashCollision simulates a vector buffer being reused for the
// next data block. It finds another four-byte pattern whose map hash metadata
// collides with "aaaa", making a borrowed, mutated map key deterministically
// retrieve the regexp compiled for the preceding block.
func findRegexpCacheHashCollision(t *testing.T, cache map[regexpCacheKey]*regexp.Regexp, pattern []byte) string {
	t.Helper()
	require.Equal(t, "aaaa", string(pattern))

	// Keep one stable entry in the map: Go may randomize a map's hash seed when
	// its last entry is deleted, which would invalidate the collision found here.
	cache[regexpCacheKey{pattern: "sentinel"}] = regexp.MustCompile("sentinel")
	key := functionUtil.QuickBytesToStr(pattern)
	cache[regexpCacheKey{pattern: key}] = regexp.MustCompile(key)
	for value := 1; value < 26*26*26*26; value++ {
		n := value
		for i := len(pattern) - 1; i >= 0; i-- {
			pattern[i] = byte('a' + n%26)
			n /= 26
		}

		candidate := functionUtil.QuickBytesToStr(pattern)
		candidateKey := regexpCacheKey{pattern: candidate}
		if cached, ok := cache[candidateKey]; ok && !cached.MatchString(candidate) {
			delete(cache, candidateKey)
			require.Len(t, cache, 1)
			return string(pattern)
		}
	}

	t.Fatal("failed to find regexp cache hash collision")
	return ""
}

type likeSubjectReader struct {
	vector.FunctionParameterWrapper[types.Varlena]
	reads int
}

func (r *likeSubjectReader) GetStrValue(row uint64) ([]byte, bool) {
	r.reads++
	return r.FunctionParameterWrapper.GetStrValue(row)
}

func Test_BuiltIn_LikeRepeatedPercentSkipsSubject(t *testing.T) {
	proc := testutil.NewProcess(t)
	strType := types.T_varchar.ToType()
	subjects := vector.NewVec(strType, proc.Mp())
	defer subjects.Free(proc.Mp())
	require.NoError(t, vector.AppendBytesList(subjects, [][]byte{nil, []byte("é中\n"), nil}, []bool{false, false, true}, proc.Mp()))

	for _, pattern := range []string{"%%", "%%%"} {
		t.Run(pattern, func(t *testing.T) {
			length := subjects.Length()
			pat, err := vector.NewConstBytes(strType, []byte(pattern), length, proc.Mp())
			require.NoError(t, err)
			defer pat.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(length))
			reader := &likeSubjectReader{FunctionParameterWrapper: vector.GenerateFunctionStrParameter(subjects)}

			handled, err := optimizeRuleForLike(proc.Ctx, reader, vector.GenerateFunctionStrParameter(pat), vector.MustFunctionResult[bool](result), length, likeFoldGeneralCI)
			require.NoError(t, err)
			require.True(t, handled, "all-percent pattern must use the vector fast path")
			require.Zero(t, reader.reads, "match-all must skip the subject bytes")
			require.Equal(t, length, result.ResultLength())
			values := result.GetResultVector()
			require.True(t, vector.GetFixedAtNoTypeCheck[bool](values, 0))
			require.True(t, vector.GetFixedAtNoTypeCheck[bool](values, 1))
			require.False(t, values.IsNull(0))
			require.False(t, values.IsNull(1))
			require.True(t, values.IsNull(2))
		})
	}
}

func Test_BuiltIn_LikeUTF8Underscore(t *testing.T) {
	proc := testutil.NewProcess(t)

	testCases := []struct {
		name     string
		pattern  string
		values   []string
		expected []bool
	}{
		{
			name:     "single underscore",
			pattern:  "_",
			values:   []string{"A", "é", "中", "🙂", "ab", ""},
			expected: []bool{true, true, true, true, false, false},
		},
		{
			name:     "leading underscore",
			pattern:  "_tail",
			values:   []string{"Atail", "étail", "中tail", "🙂tail", "abtail", "tail"},
			expected: []bool{true, true, true, true, false, false},
		},
		{
			name:     "trailing underscore",
			pattern:  "head_",
			values:   []string{"headA", "headé", "head中", "head🙂", "headab", "head"},
			expected: []bool{true, true, true, true, false, false},
		},
		{
			name:     "percent then trailing underscore",
			pattern:  "%tail_",
			values:   []string{"tailA", "prefixtailé", "tail中", "prefixtail🙂", "tail", "tailab"},
			expected: []bool{true, true, true, true, false, false},
		},
		{
			name:     "leading underscore then percent",
			pattern:  "_head%",
			values:   []string{"Ahead", "éheadtail", "中head", "🙂headtail", "head", "abhead"},
			expected: []bool{true, true, true, true, false, false},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			checkFunction(t, proc, newOpBuiltInRegexp().likeFn,
				NewFunctionTestResult(types.T_bool.ToType(), false, tc.expected, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), tc.values, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.pattern}, nil),
			)
		})
	}
}

func Test_BuiltIn_LikeTrailingEscapeParity(t *testing.T) {
	testCases := []struct {
		name     string
		pattern  string
		values   []string
		expected []bool
	}{
		{
			name:     "contains escaped backslash",
			pattern:  `%ab\\%`,
			values:   []string{`path ab\ here`, `ab\`, `path abX here`, `ab\%`},
			expected: []bool{true, true, false, true},
		},
		{
			name:     "contains two escaped backslashes",
			pattern:  `%ab\\\\%`,
			values:   []string{`path ab\\ here`, `ab\\`, `path ab\ here`, `ab\\%`},
			expected: []bool{true, true, false, true},
		},
		{
			name:     "prefix escaped backslash",
			pattern:  `ab\\%`,
			values:   []string{`ab\tail`, `ab\`, `xab\`, `abX`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "leading underscore escaped backslash",
			pattern:  `_ab\\%`,
			values:   []string{`xab\tail`, `xab\`, `ab\`, `xabX`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "trailing underscore escaped backslash",
			pattern:  `ab\\_`,
			values:   []string{`ab\X`, `ab\中`, `ab\`, `ab\XX`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "leading percent trailing underscore escaped backslash",
			pattern:  `%ab\\_`,
			values:   []string{`path ab\X`, `ab\中`, `path ab\`, `ab\XX`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "literal percent after one escape",
			pattern:  `%ab\%`,
			values:   []string{`path ab%`, `ab%`, `path ab`, `ab%tail`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "literal percent after three escapes",
			pattern:  `%ab\\\%`,
			values:   []string{`path ab\%`, `ab\%`, `path ab\`, `ab\%tail`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "literal underscore after one escape",
			pattern:  `%ab\_`,
			values:   []string{`path ab_`, `ab_`, `path abX`, `ab_tail`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "literal underscore after three escapes",
			pattern:  `%ab\\\_`,
			values:   []string{`path ab\_`, `ab\_`, `path ab\X`, `ab\_tail`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "two byte escaped percent",
			pattern:  `\%`,
			values:   []string{"%", `\`, `\tail`, ""},
			expected: []bool{true, false, false, false},
		},
		{
			name:     "two byte escaped underscore",
			pattern:  `\_`,
			values:   []string{"_", `\X`, "X", ""},
			expected: []bool{true, false, false, false},
		},
		{
			name:     "escape run starts at first byte",
			pattern:  `\\%`,
			values:   []string{`\`, `\tail`, "%", ""},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "ordinary character after escaped backslash",
			pattern:  `%ab\\c%`,
			values:   []string{`path ab\c here`, `ab\c`, `ab\`, `abc`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "escaped backslash in first segment",
			pattern:  `%a\\b%c%`,
			values:   []string{`a\b c`, `a\\b c`, `a\b`, `ca\b`},
			expected: []bool{true, false, false, false},
		},
		{
			name:     "escaped ordinary character in later segment",
			pattern:  `%%a%%%b\c%%`,
			values:   []string{`a bc`, `a b\c`, `bc a`, `a b`},
			expected: []bool{true, false, false, false},
		},
		{
			name:     "escaped middle underscore uses general matcher",
			pattern:  `%a\_b\\%`,
			values:   []string{`path a_b\ here`, `a_b\`, `path aXb\ here`, `a_bX`},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "unescaped trailing percent",
			pattern:  `%ab%`,
			values:   []string{"path ab here", "ab", "path aX here", ""},
			expected: []bool{true, true, false, false},
		},
		{
			name:     "empty pattern",
			pattern:  "",
			values:   []string{"", `\`, "%", "ab"},
			expected: []bool{true, false, false, false},
		},
	}

	for _, evaluator := range []struct {
		name string
		fn   executeLogicOfOverload
	}{
		{name: "like", fn: newOpBuiltInRegexp().likeFn},
		{name: "ilike", fn: newOpBuiltInRegexp().iLikeFn},
	} {
		t.Run(evaluator.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			for _, tc := range testCases {
				t.Run(tc.name, func(t *testing.T) {
					values := append([]string(nil), tc.values...)
					if evaluator.name == "ilike" {
						for i := range values {
							values[i] = strings.ToUpper(values[i])
						}
					}
					values = append(values, "")
					nullList := make([]bool, len(values))
					nullList[len(values)-1] = true
					expected := append(append([]bool(nil), tc.expected...), false)

					for _, constantPattern := range []bool{true, false} {
						t.Run(fmt.Sprintf("constant_pattern=%t", constantPattern), func(t *testing.T) {
							patterns := make([]string, len(values))
							for i := range patterns {
								patterns[i] = tc.pattern
							}
							pattern := NewFunctionTestInput(types.T_varchar.ToType(), patterns, nil)
							if constantPattern {
								pattern = NewFunctionTestConstInput(types.T_varchar.ToType(), patterns, nil)
							}
							checkFunction(t, proc, evaluator.fn,
								NewFunctionTestResult(types.T_bool.ToType(), false, expected, nullList),
								NewFunctionTestInput(types.T_varchar.ToType(), values, nullList),
								pattern,
							)
						})
					}
				})
			}
		})
	}
}

func Test_BuiltIn_RegularMatchForLikeOp(t *testing.T) {
	op := newOpBuiltInRegexp()

	cs := []struct {
		pat      string
		str      string
		expected bool
	}{
		{pat: "__++%", str: "__++", expected: true},
		{pat: "__\\+", str: "__++__", expected: false},
		{pat: "__+", str: "__++__", expected: false},
		{pat: "a+b", str: "a+b", expected: true},
		{pat: "a+b", str: "ab", expected: false},
		{pat: "__..%", str: "__..x", expected: true},
	}

	for i, c := range cs {
		match, err := op.regMap.regularMatchForLikeOp([]byte(c.pat), []byte(c.str))
		require.NoError(t, err, i)
		require.Equal(t, c.expected, match, i)
	}
}

func Test_BuiltIn_RegularMatchForLikeOpWithEscape(t *testing.T) {
	op := newOpBuiltInRegexp()

	testCases := []struct {
		name          string
		pattern       string
		value         string
		escape        rune
		escapeEnabled bool
		fold          likeFoldMode
		expected      bool
	}{
		{name: "custom escape underscore", pattern: "a!_b", value: "a_b", escape: '!', escapeEnabled: true, expected: true},
		{name: "custom escape percent", pattern: "a!%b", value: "a%b", escape: '!', escapeEnabled: true, expected: true},
		{name: "empty escape", pattern: `a\_b`, value: `a\xb`, escapeEnabled: false, expected: true},
		{name: "unicode escape", pattern: "a界_b", value: "a_b", escape: '界', escapeEnabled: true, expected: true},
		{name: "ilike recognizes escape before folding", pattern: "aX_b", value: "A_B", escape: 'X', escapeEnabled: true, fold: likeFoldILike, expected: true},
		{name: "ilike lowercase escape spelling remains literal", pattern: "axb", value: "AXB", escape: 'X', escapeEnabled: true, fold: likeFoldILike, expected: true},
		{name: "ilike folds kelvin sign", pattern: "k_b", value: "K_B", escape: '!', escapeEnabled: true, fold: likeFoldILike, expected: true},
		{name: "general ci folds accent weight", pattern: "a_b", value: "Á_B", escape: '!', escapeEnabled: true, fold: likeFoldGeneralCI, expected: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			match, err := op.regMap.regularMatchForLikeOpWithEscape(
				[]byte(tc.pattern),
				[]byte(tc.value),
				tc.escape,
				tc.escapeEnabled,
				tc.fold,
			)
			require.NoError(t, err)
			require.Equal(t, tc.expected, match)
		})
	}
}

func Test_BuiltIn_LikeWithEscape(t *testing.T) {
	proc := testutil.NewProcess(t)

	testCases := []struct {
		name     string
		inputs   []FunctionTestInput
		expected FunctionTestResult
		fn       executeLogicOfOverload
	}{
		{
			name: "constant escape",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"a_b", "axb"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a!_b", "a!_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"!", "!"}, nil),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false}, nil),
			fn:       newOpBuiltInRegexp().likeFn,
		},
		{
			name: "empty escape",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"axb"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, nil),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
			fn:       newOpBuiltInRegexp().likeFn,
		},
		{
			name: "null escape disables escaping",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"axb"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
			fn:       newOpBuiltInRegexp().likeFn,
		},
		{
			name: "null escape leaves escape byte literal",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a!_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, nil),
			fn:       newOpBuiltInRegexp().likeFn,
		},
		{
			name: "null escape preserves null value propagation",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, []bool{true}),
			fn:       newOpBuiltInRegexp().likeFn,
		},
		{
			name: "null escape preserves null pattern propagation",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"axb"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, []bool{true}),
			fn:       newOpBuiltInRegexp().likeFn,
		},
		{
			name: "ilike null escape disables escaping",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"AXB"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
			fn:       newOpBuiltInRegexp().iLikeFn,
		},
		{
			name: "nonconstant escape",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a!_b"}, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"!"}, nil),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), true, []bool{false}, nil),
			fn:       newOpBuiltInRegexp().likeFn,
		},
		{
			name: "multicharacter escape",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a!_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"!!"}, nil),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), true, []bool{false}, nil),
			fn:       newOpBuiltInRegexp().likeFn,
		},
		{
			name: "ilike preserves case-sensitive escape recognition",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"A_B", "AXB"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"aX_b", "aX_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"X", "X"}, nil),
			},
			expected: NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false}, nil),
			fn:       newOpBuiltInRegexp().iLikeFn,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			checkFunction(t, proc, tc.fn, tc.expected, tc.inputs...)
		})
	}
}

func Test_BuiltIn_LikeWithEscapeSQLMode(t *testing.T) {
	testCases := []struct {
		name      string
		configure func(*process.Process)
	}{
		{
			name: "runtime resolver",
			configure: func(proc *process.Process) {
				proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
					require.Equal(t, "sql_mode", name)
					require.True(t, system)
					require.False(t, global)
					return "NO_BACKSLASH_ESCAPES", nil
				})
			},
		},
		{
			name: "serialized session fallback",
			configure: func(proc *process.Process) {
				proc.GetSessionInfo().SqlMode = "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			tc.configure(proc)
			checkFunction(t, proc, newOpBuiltInRegexp().likeFn,
				wantFunctionError(types.T_bool.ToType()),
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"axb"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, nil),
			)
		})
	}
}

func Test_BuiltIn_LikeWithNullEscapeSQLMode(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.GetSessionInfo().SqlMode = "NO_BACKSLASH_ESCAPES"
	resolverCalled := false
	proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		resolverCalled = true
		return "NO_BACKSLASH_ESCAPES", nil
	})
	checkFunction(t, proc, newOpBuiltInRegexp().likeFn,
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"axb"}, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
	)
	require.False(t, resolverCalled, "NULL ESCAPE must bypass explicit-empty SQL-mode validation")
}

func Test_BuiltIn_ILikeRejectsInvalidArity(t *testing.T) {
	for _, args := range [][]types.Type{
		nil,
		{types.T_varchar.ToType()},
		{types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType()},
	} {
		_, err := GetFunctionByName(context.Background(), "ilike", args)
		require.Error(t, err)
	}
}

func Test_BuiltIn_RegularReplace(t *testing.T) {
	op := newOpBuiltInRegexp()

	cs := []struct {
		pat      string
		str      string
		repl     string
		pos      int64
		ocr      int64
		expected string
	}{
		{pat: "[0-9]", str: "1abc2", repl: "#", pos: 1, ocr: 1, expected: "#abc2"},
		{pat: "[0-9]", str: "12abc", repl: "#", pos: 2, ocr: 1, expected: "1#abc"},
		{pat: "[0-9]", str: "01234abcde56789", repl: "#", pos: 1, ocr: 1, expected: "#1234abcde56789"},
		{pat: "[09]", str: "01234abcde56789", repl: "#", pos: 1, ocr: 1, expected: "#1234abcde56789"},
		{pat: "[0-9]", str: "abcdefg123456ABC", repl: "", pos: 4, ocr: 0, expected: "abcdefgABC"},
		{pat: "[0-9]", str: "abcDEfg123456ABC", repl: "", pos: 4, ocr: 0, expected: "abcDEfgABC"},
		{pat: "[0-9]", str: "abcDEfg123456ABC", repl: "", pos: 7, ocr: 0, expected: "abcDEfgABC"},
		{pat: "[0-9]", str: "abcDefg123456ABC", repl: "", pos: 10, ocr: 0, expected: "abcDefg12ABC"},
	}

	for i, c := range cs {
		val, err := op.regMap.regularReplace(c.pat, c.str, c.repl, c.pos, c.ocr)
		require.NoError(t, err, i)
		require.Equal(t, c.expected, val, i)
	}
}

func Test_BuiltIn_RegularSubstr(t *testing.T) {
	op := newOpBuiltInRegexp()

	cc := []struct {
		pat      string
		str      string
		pos      int64
		ocr      int64
		expected string
	}{
		{pat: "[a-z]+", str: "abc def ghi", pos: 1, ocr: 1, expected: "abc"},
		{pat: "[a-z]+", str: "abc def ghi", pos: 1, ocr: 3, expected: "ghi"},
		{pat: "[a-z]+", str: "java t point", pos: 2, ocr: 3, expected: "point"},
		{pat: "[a-z]+", str: "my sql function", pos: 1, ocr: 3, expected: "function"},
	}

	for i, c := range cc {
		match, val, err := op.regMap.regularSubstr(c.pat, c.str, c.pos, c.ocr)
		require.NoError(t, err, i)
		require.True(t, match, i)
		require.Equal(t, c.expected, val, i)
	}
}

// TestRegexpWideMultilineReviewFindings pins the mo-bot review on PR #30646:
// (P2) no caret match at end-of-input after a trailing CR/NEL/LS/PS, and
// (P1/P2) anchored multiline predicates short-circuit on the first line and
// large TEXT inputs run without an admission budget, so constant multiline
// predicates and oversized subjects are not regressed by the wide-anchor
// compatibility path (#30210).
func TestRegexpWideMultilineReviewFindings(t *testing.T) {
	op := newOpBuiltInRegexp()

	like := func(pat, str, mt string, binary bool) bool {
		m, err := op.regMap.regularLikeWithMode(pat, str, mt, binary)
		require.NoError(t, err)
		return m
	}

	// P2 terminal anchor: no caret match at end-of-input after a trailing CR.
	require.False(t, like("^$", "a\r", "m", false), "caret at end after trailing CR")
	// Nor after the other MySQL line terminators.
	require.False(t, like("^$", "a\u0085", "m", false), "caret at end after NEL")
	require.False(t, like("^$", "a\u2028", "m", false), "caret at end after LS")
	require.False(t, like("^$", "a\u2029", "m", false), "caret at end after PS")
	// Trailing LF keeps Go RE2's native multiline contract (unchanged).
	require.True(t, like("^$", "a\n", "m", false), "trailing LF unchanged")
	require.True(t, like("^$", "a\r\n", "m", false), "trailing CRLF unchanged")
	// Interior boundaries and the empty input are preserved.
	require.True(t, like("^$", "a\n\n", "m", false), "interior empty line")
	require.True(t, like("^$", "", "m", false), "empty input")
	require.True(t, like("^b$", "a\rb", "m", false), "interior CR line")
	require.True(t, like("^b$", "a\r\nb", "m", false), "interior CRLF line")
	// Binary domain: the same terminal-anchor exclusion on the byte path.
	require.False(t, like("^$", "a\r", "m", true), "binary trailing CR")
	require.False(t, like("^$", "a\x85", "m", true), "binary trailing NEL")
	require.True(t, like("^b$", "a\rb", "m", true), "binary interior CR line")

	// REGEXP_INSTR('a\r', '^', 1, 2, 0, 'm'): only the initial caret exists,
	// so the second occurrence must be 0 (was 3 before the anchor fix).
	got, err := op.regMap.regularInstrWithMatchType("^", "a\r", 1, 2, 0, false, "m")
	require.NoError(t, err)
	require.Equal(t, int64(0), got, "instr occurrence 2 on trailing CR")
	got, err = op.regMap.regularInstrWithMatchType("^", "a\r", 1, 2, 0, true, "m")
	require.NoError(t, err)
	require.Equal(t, int64(0), got, "binary instr occurrence 2 on trailing CR")

	// Every regular syntax remains in the regular engine, independent of size.
	require.False(t, op.regMap.requiresRegexp2(`^a\s`, "m", false))
	require.True(t, op.regMap.requiresRegexp2(`^(a)\1`, "m", false))
	// Oversized subjects stay supported: regular evaluation has no subject admission cap.
	big := strings.Repeat("a", regexp2MaxSubjectBytes+1)
	require.True(t, like("^a", big, "m", false), "oversized MEDIUMTEXT subject")
	require.True(t, like("^a", big+"\r", "m", false), "oversized wide-terminator subject")

	// mo-bot review: ordinary anchors on wide subjects must not hit regexp2's
	// admission memory budget (P1), and the >1MiB path must preserve the
	// multiline contract instead of degrading to LF-only semantics (P2).
	require.True(t, like("^a", strings.Repeat("a", 16384)+"\r", "m", false), "ordinary anchor + CR: no regexp2 admission")
	require.True(t, like("^b$", strings.Repeat("a", 1048575)+"\r"+"b", "m", false), "oversized wide multiline parity with ICU")

	// Per-line positional functions keep byte-accurate results on wide
	// subjects, including terminator preservation in REPLACE.
	got, err = op.regMap.regularInstrWithMatchType("^cd", "ab\rcd", 1, 1, 0, false, "m")
	require.NoError(t, err)
	require.Equal(t, int64(4), got, "instr wide CR: caret after interior terminator")

	found, sub, err := op.regMap.regularSubstrWithMatchType("^b$", "a\nb\rc", 1, 1, false, "m")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "b", sub, "substr wide CR line")

	rep, err := op.regMap.regularReplaceWithMatchType("^b$", "a\r\nb\rc", "Q", 1, 0, false, "m")
	require.NoError(t, err)
	require.Equal(t, "a\r\nQ\rc", rep, "replace preserves CRLF bytes")

	// Wide-terminator interior lines in the text alphabet.
	require.True(t, like("^b$", "a\u0085b", "m", false), "NEL interior line")
	require.True(t, like("^b$", "a\vb", "m", false), "VT interior line")
	require.True(t, like("^b$", "a\fb", "m", false), "FF interior line")
	require.False(t, like("^b$", "a\x85", "m", true), "binary trailing NEL")
	// Binary lines break only on the ASCII controls CR, VT and FF; byte
	// 0x85 never terminates a line in the binary alphabet (#30210).
	require.False(t, like("^b$", "a\x85b", "m", true), "binary NEL interior line")
	require.True(t, like("^b$", "a\vb", "m", true), "binary VT interior line")
	require.True(t, like("^b$", "a\fb", "m", true), "binary FF interior line")

	// A terminator-matching pattern over the size cap fails explicitly when a
	// wide terminator is genuinely present in the subject.
	require.True(t, like("^a.", strings.Repeat("a", regexp2MaxSubjectBytes+1)+"\r", "m", false), "plain dot oversized: regular engine, no admission cap")
	// A subject proven free of line terminators takes the exact RE2 path even
	// for terminator-matching patterns (they cannot match a single-line
	// subject), so an oversized MEDIUMTEXT subject still gets the MySQL
	// verdict instead of an admission error.
	require.False(t, like("^a\rb", big, "m", false), "terminator-matching pattern cannot match a single-line subject")
	// A wide terminator cannot introduce a size restriction for regular syntax.
	require.False(t, like("^a\rb", big+"\r", "m", false))
	require.True(t, like("^a+\rb$", big+"\rb", "m", false))
	// A constant (anchor/operator-free) pattern never needs the wide route:
	// literal matching is multiline-insensitive, so the exact RE2 path
	// answers it on any subject size, with or without terminators.
	require.True(t, like("a\rb", big+"\rb", "m", false), "constant pattern has no multiline-sensitive operators")
}

// Issue #31175: LIKE takes its default case sensitivity from the resolved
// text collation of its subject operand, exactly as LOCATE/INSTR/POSITION
// already do. Case-insensitive collations fold; the legacy byte identity and
// binary string domains keep the byte matcher. ILIKE keeps its historical
// fold-on-every-domain behavior.
func Test_BuiltIn_LikeHonorsCollationCaseFolding(t *testing.T) {
	proc := testutil.NewProcess(t)
	text := types.T_varchar.ToType()
	binary := types.T_varbinary.ToType()

	run := func(t *testing.T, fn executeLogicOfOverload, inputs []FunctionTestInput, want []bool, wantNulls []bool) {
		t.Helper()
		checkFunction(t, proc, fn, NewFunctionTestResult(types.T_bool.ToType(), false, want, wantNulls), inputs...)
	}

	t.Run("row patterns fold", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"a", "ABC", "ab", "aB_c"}, nil),
				NewFunctionTestInput(text, []string{"A", "abc", "a%", "a__c"}, nil),
			},
			[]bool{true, true, true, true}, nil)
	})

	t.Run("constant pattern folds", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"Alice", "BOB", "alice", "al"}, nil),
				NewFunctionTestConstInput(text, []string{"ALICE%", "ALICE%", "ALICE%", "ALICE%"}, nil),
			},
			[]bool{true, false, true, false}, nil)
	})

	t.Run("escape folds only literal runes", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"a_b", "AXB"}, nil),
				NewFunctionTestConstInput(text, []string{"A!_b", "A!_b"}, nil),
				NewFunctionTestConstInput(text, []string{"!", "!"}, nil),
			},
			[]bool{true, false}, nil)
	})

	t.Run("unicode ci charset folds", func(t *testing.T) {
		ucaText := types.T_varchar.ToType()
		ucaText.Charset = types.CharsetUTF8MB4UnicodeCI
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(ucaText, []string{"Apple", "BOB"}, nil),
				NewFunctionTestInput(ucaText, []string{"apple", "bo_"}, nil),
			},
			[]bool{true, true}, nil)
	})

	// MySQL's utf8mb4_general_ci wildcard matcher folds every supplementary
	// character to the 0xFFFD replacement weight (my_tosort_unicode with
	// maxchar 0xFFFF), so distinct supplementary characters compare equal
	// there, while the UCA matcher keeps their code-point identity
	// (my_uca_charcmp). Pin the general_ci parity as the control for the
	// unicode_ci identity repair below (issue #31175 review).
	t.Run("general ci like folds supplementary characters to one weight", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"\U0001F600", "\U0001F600", "x\U0001F600y", "\U0001F600", "\U0001F600\U0001F600", "\U0001F600"}, nil),
				NewFunctionTestInput(text, []string{"\U0001F601", "_", "%\U0001F601%", "__", "_", "\uFFFD"}, nil),
			},
			[]bool{true, true, true, false, false, true}, nil)
	})

	// MySQL's my_uca_charcmp falls back to code-point identity when a
	// character has no collation table weight (wc > maxchar or a weightless
	// page): distinct supplementary characters never match, identical ones
	// still do (issue #31175 review).
	t.Run("unicode ci supplementary characters keep identity constant pattern", func(t *testing.T) {
		ucaText := types.T_varchar.ToType()
		ucaText.Charset = types.CharsetUTF8MB4UnicodeCI
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(ucaText, []string{"\U0001F600", "\U0001F601", "x\U0001F600y", "x\U0001F601y"}, nil),
				NewFunctionTestConstInput(ucaText, []string{"%\U0001F600%", "%\U0001F600%", "%\U0001F600%", "%\U0001F600%"}, nil),
			},
			[]bool{true, false, true, false}, nil)
	})

	t.Run("unicode ci supplementary characters keep identity", func(t *testing.T) {
		ucaText := types.T_varchar.ToType()
		ucaText.Charset = types.CharsetUTF8MB4UnicodeCI
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(ucaText, []string{"\U0001F600", "\U0001F600", "x\U0001F600y", "x\U0001F600y", "\U0001F600", "\U0001F600", "\U00010400"}, nil),
				NewFunctionTestInput(ucaText, []string{"\U0001F601", "_", "%\U0001F600%", "%\U0001F601%", "\uFFFD", "\U0001F600", "\U00010428"}, nil),
			},
			[]bool{false, true, true, false, false, true, false}, nil)
	})

	t.Run("legacy byte identity stays case sensitive", func(t *testing.T) {
		legacy := types.T_varchar.ToType()
		legacy.Charset = types.CharsetLegacy
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(legacy, []string{"a", "ABC"}, nil),
				NewFunctionTestInput(legacy, []string{"A", "abc"}, nil),
			},
			[]bool{false, false}, nil)
	})

	t.Run("binary domain stays case sensitive", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(binary, []string{"a", "ABC"}, nil),
				NewFunctionTestInput(binary, []string{"A", "abc"}, nil),
			},
			[]bool{false, false}, nil)
	})

	t.Run("constant multi percent pattern folds subject", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"David!", "xDyVz", "Da!"}, nil),
				NewFunctionTestConstInput(text, []string{"%D%v%", "%D%v%", "%D%v%"}, nil),
			},
			[]bool{true, true, false}, nil)
	})

	// U+03A3/U+03C3/U+03C2 share one fold orbit: folding upward reaches
	// U+03A3 from all three, matching LOCATE/INSTR/POSITION and the
	// utf8mb4_general_ci weight 0x03A3, while lowercasing keeps the final
	// sigma distinct (issue #31175 review).
	t.Run("sigma family folds row pattern", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"ς", "σ", "Σ"}, nil),
				NewFunctionTestInput(text, []string{"Σ", "ς", "σ"}, nil),
			},
			[]bool{true, true, true}, nil)
	})

	t.Run("sigma family folds constant pattern", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"ς", "σx", "Σ", "xσ"}, nil),
				NewFunctionTestConstInput(text, []string{"Σ%", "Σ%", "Σ%", "Σ%"}, nil),
			},
			[]bool{true, true, true, false}, nil)
	})

	t.Run("sigma family folds constant multi percent", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"ς", "xςy"}, nil),
				NewFunctionTestConstInput(text, []string{"%Σ%", "%Σ%"}, nil),
			},
			[]bool{true, true}, nil)
	})

	t.Run("sigma family folds escaped literal", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"σ_ς", "σxς"}, nil),
				NewFunctionTestConstInput(text, []string{"Σ!_Σ", "Σ!_Σ"}, nil),
				NewFunctionTestConstInput(text, []string{"!", "!"}, nil),
			},
			[]bool{true, false}, nil)
	})

	t.Run("binary pattern operand forces byte match", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"Ab", "ab"}, nil),
				NewFunctionTestInput(binary, []string{"a%", "a%"}, nil),
			},
			[]bool{false, true}, nil)
	})

	// Issue #31175 review: utf8mb4_general_ci LIKE compares per-character
	// collation weights, folding accented and dotless-i pairs (á=a, ı=I,
	// ß=s) without multi-character expansions.
	t.Run("general ci folds collation weights row pattern", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"á", "ı", "ß", "ß", "œ", "æ"}, nil),
				NewFunctionTestInput(text, []string{"a", "I", "s", "ss", "o", "a"}, nil),
			},
			[]bool{true, true, true, false, false, false}, nil)
	})

	t.Run("general ci folds collation weights constant pattern", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"ax", "Áx", "bx"}, nil),
				NewFunctionTestConstInput(text, []string{"á%", "á%", "á%"}, nil),
			},
			[]bool{true, true, false}, nil)
	})

	// Issue #31175 review: utf8mb4_unicode_ci LIKE compares one pattern
	// character against one value character by UCA 4.0.0 primary weights
	// (my_wildcmp_uca), so á=a while ı keeps its own weight and æ is not ae.
	// LIKE never spans an expansion across characters: ß matches neither s
	// nor ss, unlike the whole-key comparison in = and FIND_IN_SET.
	t.Run("unicode ci compares per character weights row pattern", func(t *testing.T) {
		ucaText := types.T_varchar.ToType()
		ucaText.Charset = types.CharsetUTF8MB4UnicodeCI
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(ucaText, []string{"á", "ı", "ß", "ß", "œ", "æ", "ss"}, nil),
				NewFunctionTestInput(ucaText, []string{"a", "I", "ss", "s", "oe", "ae", "ß"}, nil),
			},
			[]bool{true, false, false, false, false, false, false}, nil)
	})

	t.Run("unicode ci compares per character weights constant pattern", func(t *testing.T) {
		ucaText := types.T_varchar.ToType()
		ucaText.Charset = types.CharsetUTF8MB4UnicodeCI
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(ucaText, []string{"ß", "ss", "xss", "s"}, nil),
				NewFunctionTestConstInput(ucaText, []string{"ss", "ss", "ss", "ss"}, nil),
			},
			[]bool{false, true, false, false}, nil)
	})

	t.Run("unicode ci underscore consumes one character", func(t *testing.T) {
		ucaText := types.T_varchar.ToType()
		ucaText.Charset = types.CharsetUTF8MB4UnicodeCI
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(ucaText, []string{"ß", "ss"}, nil),
				NewFunctionTestConstInput(ucaText, []string{"_", "_"}, nil),
			},
			[]bool{true, false}, nil)
	})

	t.Run("unicode ci percent never splits an expansion", func(t *testing.T) {
		ucaText := types.T_varchar.ToType()
		ucaText.Charset = types.CharsetUTF8MB4UnicodeCI
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(ucaText, []string{"xßy", "xssy", "xsy"}, nil),
				NewFunctionTestConstInput(ucaText, []string{"%ss%", "%ss%", "%ss%"}, nil),
			},
			[]bool{false, true, false}, nil)
	})

	t.Run("unicode ci escape folds per character weights", func(t *testing.T) {
		ucaText := types.T_varchar.ToType()
		ucaText.Charset = types.CharsetUTF8MB4UnicodeCI
		run(t, newOpBuiltInRegexp().likeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(ucaText, []string{"á_b", "aXb"}, nil),
				NewFunctionTestConstInput(ucaText, []string{"A!_b", "A!_b"}, nil),
				NewFunctionTestConstInput(ucaText, []string{"!", "!"}, nil),
			},
			[]bool{true, false}, nil)
	})

	// Issue #31175 review: ILIKE keeps its complete Unicode simple-fold
	// equivalence on every domain. The Kelvin and Angstrom signs fold with
	// their letters through the constant, varying-pattern and ESCAPE paths,
	// and the sigma orbit stays together.
	t.Run("ilike folds kelvin angstrom sigma row pattern", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().iLikeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"K", "K", "Å", "Å", "ς", "Σ", "ı"}, nil),
				NewFunctionTestInput(text, []string{"k", "K", "å", "Å", "Σ", "ς", "I"}, nil),
			},
			[]bool{true, true, true, true, true, true, false}, nil)
	})

	t.Run("ilike folds kelvin constant single character", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().iLikeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"K", "K", "x"}, nil),
				NewFunctionTestConstInput(text, []string{"k", "k", "k"}, nil),
			},
			[]bool{true, true, false}, nil)
	})

	t.Run("ilike folds angstrom constant prefix", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().iLikeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"Ång", "ång", "x"}, nil),
				NewFunctionTestConstInput(text, []string{"Å%", "Å%", "Å%"}, nil),
			},
			[]bool{true, true, false}, nil)
	})

	t.Run("ilike folds kelvin escaped literal", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().iLikeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"K_k", "kXk"}, nil),
				NewFunctionTestConstInput(text, []string{"K!_K", "K!_K"}, nil),
				NewFunctionTestConstInput(text, []string{"!", "!"}, nil),
			},
			[]bool{true, false}, nil)
	})

	t.Run("ilike folds sigma constant pattern", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().iLikeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"ς", "σ", "x"}, nil),
				NewFunctionTestConstInput(text, []string{"Σ", "Σ", "Σ"}, nil),
			},
			[]bool{true, true, false}, nil)
	})

	t.Run("ilike still folds binary domains", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().iLikeFn,
			[]FunctionTestInput{
				NewFunctionTestInput(binary, []string{"ABC"}, nil),
				NewFunctionTestInput(binary, []string{"a_c"}, nil),
			},
			[]bool{true}, nil)
	})
}

// Issue #31175: REGEXP/RLIKE and REGEXP_LIKE take their default case
// sensitivity from the resolved text collation of the subject operand. An
// explicit match_type case flag and a binary match domain still override
// that default.
func Test_BuiltIn_RegexpHonorsCollationCaseFolding(t *testing.T) {
	proc := testutil.NewProcess(t)
	text := types.T_varchar.ToType()
	binary := types.T_varbinary.ToType()

	run := func(t *testing.T, fn executeLogicOfOverload, inputs []FunctionTestInput, want []bool, wantNulls []bool) {
		t.Helper()
		checkFunction(t, proc, fn, NewFunctionTestResult(types.T_bool.ToType(), false, want, wantNulls), inputs...)
	}

	t.Run("reg match uniform path folds", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegMatch,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"abc", "abc", "ABC"}, nil),
				NewFunctionTestInput(text, []string{"ABC", "[A-Z]+", "^a"}, nil),
			},
			[]bool{true, true, true}, nil)
	})

	t.Run("reg match row path folds and preserves null", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegMatch,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"abc", ""}, []bool{false, true}),
				NewFunctionTestInput(text, []string{"ABC", "ABC"}, nil),
			},
			[]bool{true, false}, []bool{false, true})
	})

	t.Run("reg match binary domain stays case sensitive", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegMatch,
			[]FunctionTestInput{
				NewFunctionTestInput(binary, []string{"abc"}, nil),
				NewFunctionTestInput(binary, []string{"ABC"}, nil),
			},
			[]bool{false}, nil)
	})

	// The sigma fold orbit (U+03A3/U+03C3/U+03C2) collapses under the
	// engine's case-insensitive flag, matching MySQL's shared 0x03A3 weight.
	t.Run("reg match sigma family folds", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegMatch,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"ς", "σ"}, nil),
				NewFunctionTestInput(text, []string{"Σ", "ς"}, nil),
			},
			[]bool{true, true}, nil)
	})

	t.Run("not reg match folds", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInNotRegMatch,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"abc", "zzz"}, nil),
				NewFunctionTestInput(text, []string{"ABC", "ABC"}, nil),
			},
			[]bool{false, true}, nil)
	})

	t.Run("regexp like two args folds", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegexpLike,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"abc"}, nil),
				NewFunctionTestInput(text, []string{"ABC"}, nil),
			},
			[]bool{true}, nil)
	})

	t.Run("regexp like explicit c overrides collation", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegexpLike,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"abc"}, nil),
				NewFunctionTestInput(text, []string{"ABC"}, nil),
				NewFunctionTestConstInput(text, []string{"c"}, nil),
			},
			[]bool{false}, nil)
	})

	t.Run("regexp like explicit i still folds binary domain", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegexpLike,
			[]FunctionTestInput{
				NewFunctionTestInput(binary, []string{"abc"}, nil),
				NewFunctionTestInput(binary, []string{"ABC"}, nil),
				NewFunctionTestConstInput(binary, []string{"i"}, nil),
			},
			[]bool{true}, nil)
	})

	t.Run("regexp like non case flags keep collation default", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegexpLike,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"ABC"}, nil),
				NewFunctionTestInput(text, []string{"^abc"}, nil),
				NewFunctionTestConstInput(text, []string{"m"}, nil),
			},
			[]bool{true}, nil)
	})

	t.Run("regexp like multiline fold follows icu start ladder", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegexpLike,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"a\r\nxb", "ABC"}, nil),
				NewFunctionTestInput(text, []string{"^\nx", "^abc"}, nil),
				NewFunctionTestConstInput(text, []string{"m", "m"}, nil),
			},
			[]bool{false, true}, nil)
		// An explicit i compiles identically to the ci-collation default
		// under m: the folded initial run leaves the CRLF-interior
		// exemption ladder in both modes (issues #30210 and #31175).
		run(t, newOpBuiltInRegexp().builtInRegexpLike,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"a\r\nxb"}, nil),
				NewFunctionTestInput(text, []string{"^\nx"}, nil),
				NewFunctionTestConstInput(text, []string{"im"}, nil),
			},
			[]bool{false}, nil)
	})

	t.Run("regexp like null match type stays null", func(t *testing.T) {
		run(t, newOpBuiltInRegexp().builtInRegexpLike,
			[]FunctionTestInput{
				NewFunctionTestInput(text, []string{"abc"}, nil),
				NewFunctionTestInput(text, []string{"ABC"}, nil),
				NewFunctionTestConstInput(text, []string{""}, []bool{true}),
			},
			[]bool{false}, []bool{true})
	})
}

// Test_BuiltIn_UnicodeLikeResourceLimit pins the function-layer conversion
// of the collation package's typed anchor-search work-bound error (issue
// #31175 design, invariant 7): pkg/common/collation is stdlib-only and
// reports *collation.LikeResourceLimitError, and unicodeLikeMatchFn
// converts it to a moerr internal error whose message keeps the stable
// SQL-visible prefix "LIKE pattern resource limit exceeded: ". The
// fragmented pattern forces the over-mask-budget anchor fallback with a
// one-character anchor against an all-'a' subject, crossing the
// 4 x words x subjectChars total-work bound.
func Test_BuiltIn_UnicodeLikeResourceLimit(t *testing.T) {
	alphabet := "abcdefghijklmnopqrstuvwxyz0123456789" +
		"αβγδεζηθικλμνξοπρστυφχψω" +
		"абвгдежзийклмнопрстуфхцчшщъыьэюя"
	var sb strings.Builder
	sb.WriteByte('%')
	sb.WriteString(strings.Repeat("a_", 15000))
	for _, r := range alphabet {
		sb.WriteRune(r)
		sb.WriteByte('_')
	}
	sb.WriteByte('%')
	matchFn := unicodeLikeMatchFn(context.Background(), false, '\\', true)
	_, err := matchFn([]byte(strings.Repeat("a", 60000)), []byte(sb.String()))
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal),
		"the resource-limit error must surface as a moerr internal error, got %v", err)
	require.Contains(t, err.Error(),
		"LIKE pattern resource limit exceeded: total anchor-search work bound")
	// Below the bound the same matcher answers exactly: the pattern's exact
	// occurrence matches and an anchor-free subject does not.
	var middle strings.Builder
	middle.WriteString(strings.Repeat("aX", 15000))
	for _, r := range alphabet {
		middle.WriteRune(r)
		middle.WriteByte('X')
	}
	matched, err := matchFn([]byte("q"+middle.String()+"z"), []byte(sb.String()))
	require.NoError(t, err)
	require.True(t, matched)
	matched, err = matchFn([]byte(strings.Repeat("b", 60000)), []byte(sb.String()))
	require.NoError(t, err)
	require.False(t, matched)
}

// Test_BuiltIn_LikeAllocationMeasurement records the representative
// per-row allocations of the ci LIKE paths on constant patterns (the
// independent r4 design review's P3 action): constant-pattern preparation
// is cached per batch. The general_ci path folds every row of a batch into
// one buffer, so a row allocates nothing once the buffer has grown; the
// unicode_ci path allocates per-character subject weight slices, an
// informational figure with no fixed byte bound.
func Test_BuiltIn_LikeAllocationMeasurement(t *testing.T) {
	subject := []byte("Die Straßenfestlichkeit")
	foldRow := likeRowFolder(likeFoldGeneralCI)
	foldRow(subject)
	foldAllocs := testing.AllocsPerRun(200, func() {
		if got := foldRow(subject); string(got) != "DIE STRASENFESTLICHKEIT" {
			t.Fatalf("general_ci fold drifted: %q", got)
		}
	})
	require.Zero(t, foldAllocs, "a general_ci LIKE row fold must reuse the batch buffer")
	unicodeSubject := []byte("Die Straßenfeste")
	matchFn := unicodeLikeMatchFn(context.Background(), true, '\\', true)
	if _, err := matchFn(unicodeSubject, []byte("%straßen%fest_")); err != nil {
		t.Fatal(err)
	}
	unicodeAllocs := testing.AllocsPerRun(200, func() {
		matched, err := matchFn(unicodeSubject, []byte("%straßen%fest_"))
		if err != nil || !matched {
			t.Fatalf("constant-pattern unicode_ci match must succeed: %v %v", matched, err)
		}
	})
	t.Logf("unicode_ci LIKE constant-pattern match: %.1f allocations/row for a %d-byte subject", unicodeAllocs, len(unicodeSubject))
}

func (rs *regexpSet) regularMatchForLikeOp(pat, str []byte) (bool, error) {
	return rs.regularMatchForLikeOpWithEscape(pat, str, DefaultEscapeChar, true, likeFoldNone)
}

func (rs *regexpSet) regularMatchForLikeOpWithEscape(pat, str []byte, escape rune, escapeEnabled bool, fold likeFoldMode) (bool, error) {
	return rs.likeMatchFn(context.Background(), false, escape, escapeEnabled, fold)(str, pat)
}

func TestRegexpOccurrenceSemantics(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, pattern := range []string{"a", "(?=a)a"} {
		for _, n := range []int64{math.MinInt64, -1, 0, 1} {
			at, err := rs.regularInstr(pattern, "baa", 1, n, 0)
			require.NoError(t, err)
			require.EqualValues(t, 2, at)
			found, got, err := rs.regularSubstr(pattern, "baa", 1, n)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, "a", got)
			replaced, err := rs.regularReplace(pattern, "baa", "X", 1, n)
			require.NoError(t, err)
			if n == 0 {
				require.Equal(t, "bXX", replaced)
			} else {
				require.Equal(t, "bXa", replaced)
			}
		}
	}
}
