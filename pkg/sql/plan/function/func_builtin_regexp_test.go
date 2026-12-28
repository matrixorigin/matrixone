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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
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
		{pat: "^b", str: "abc", pos: 2, ocr: 1, retOption: 0, expected: 2},
		{pat: "^b", str: "界b界", pos: 2, ocr: 1, retOption: 1, expected: 3},
		{pat: "^猫", str: "界猫界", pos: 2, ocr: 1, retOption: 0, expected: 2},
		{pat: "^猫", str: "界猫界", pos: 2, ocr: 2, retOption: 0, expected: 0},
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
		match, err := op.regMap.regularLike(c.pat, c.str, c.matchType, false)
		require.NoError(t, err, i)
		require.Equal(t, c.expected, match, i)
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

			require.NoError(t, tcc.result.PreExtendAndReset(tcc.fnLength))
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
		fn   fEvalFn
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

			require.NoError(t, tcc.result.PreExtendAndReset(tcc.fnLength))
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
	tcc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc"}, []bool{false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false}, []bool{true}),
		newOpBuiltInRegexp().builtInRegMatch,
	)

	succeed, errInfo := tcc.Run()
	require.True(t, succeed, errInfo)
}

func Test_BuiltIn_RegMatchPreservesValidPatterns(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, tc := range []struct {
		name     string
		pattern  string
		expected bool
		fn       fEvalFn
	}{
		{name: "reg_match", pattern: "^a", expected: true, fn: newOpBuiltInRegexp().builtInRegMatch},
		{name: "not_reg_match", pattern: "^z", expected: true, fn: newOpBuiltInRegexp().builtInNotRegMatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tcc := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc"}, []bool{false}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.pattern}, []bool{false}),
				},
				NewFunctionTestResult(types.T_bool.ToType(), false, []bool{tc.expected}, []bool{false}),
				tc.fn,
			)

			succeed, errInfo := tcc.Run()
			require.True(t, succeed, errInfo)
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
		name            string
		pattern         string
		value           string
		escape          rune
		escapeEnabled   bool
		caseInsensitive bool
		expected        bool
	}{
		{name: "custom escape underscore", pattern: "a!_b", value: "a_b", escape: '!', escapeEnabled: true, expected: true},
		{name: "custom escape percent", pattern: "a!%b", value: "a%b", escape: '!', escapeEnabled: true, expected: true},
		{name: "empty escape", pattern: `a\_b`, value: `a\xb`, escapeEnabled: false, expected: true},
		{name: "unicode escape", pattern: "a界_b", value: "a_b", escape: '界', escapeEnabled: true, expected: true},
		{name: "ilike recognizes escape before folding", pattern: "aX_b", value: "A_B", escape: 'X', escapeEnabled: true, caseInsensitive: true, expected: true},
		{name: "ilike lowercase escape spelling remains literal", pattern: "axb", value: "AXB", escape: 'X', escapeEnabled: true, caseInsensitive: true, expected: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			match, err := op.regMap.regularMatchForLikeOpWithEscape(
				[]byte(tc.pattern),
				[]byte(tc.value),
				tc.escape,
				tc.escapeEnabled,
				tc.caseInsensitive,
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
		fn       fEvalFn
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
			tcc := NewFunctionTestCase(proc, tc.inputs, tc.expected, tc.fn)
			succeed, errInfo := tcc.Run()
			require.True(t, succeed, errInfo)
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
			tcc := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{"axb"}, nil),
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, nil),
				},
				NewFunctionTestResult(types.T_bool.ToType(), true, []bool{false}, nil),
				newOpBuiltInRegexp().likeFn,
			)
			succeed, errInfo := tcc.Run()
			require.True(t, succeed, errInfo)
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
	tcc := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"axb"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_b"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
		},
		NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true}, nil),
		newOpBuiltInRegexp().likeFn,
	)
	succeed, errInfo := tcc.Run()
	require.True(t, succeed, errInfo)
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
		{pat: "(a)(b)(c)", str: "abcabc", repl: "$3$2$1", pos: 1, ocr: 0, expected: "cbacba"},
		{pat: "(a)(b)?", str: "a ab", repl: "[$0:$2:$1tail]", pos: 1, ocr: 0, expected: "[a::atail] [ab:b:atail]"},
		{pat: "(a)", str: "aaa", repl: "<$1>", pos: 2, ocr: 0, expected: "a<a><a>"},
		{pat: "(a)", str: "aaa", repl: "<$1>", pos: 2, ocr: 2, expected: "aa<a>"},
		{pat: "(a)", str: "a", repl: "$12", pos: 1, ocr: 0, expected: "a2"},
		{pat: "(a)", str: "a", repl: "\\$1", pos: 1, ocr: 0, expected: "$1"},
		{pat: "(?P<name>a)", str: "a", repl: "<${name}>", pos: 1, ocr: 0, expected: "<a>"},
		{pat: "(a)", str: "b", repl: "$2", pos: 1, ocr: 0, expected: "b"},
	}

	for i, c := range cs {
		val, err := op.regMap.regularReplace(c.pat, c.str, c.repl, c.pos, c.ocr)
		require.NoError(t, err, i)
		require.Equal(t, c.expected, val, i)
	}
	_, err := op.regMap.regularReplace("(a)", "a", "$2", 1, 0)
	require.ErrorContains(t, err, "invalid replacement template")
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

func TestRegexpReplaceStartsAtRequestedCharacter(t *testing.T) {
	op := newOpBuiltInRegexp()
	for _, tc := range []struct {
		name, input, pattern, replacement, want string
		pos, occurrence                         int64
	}{
		{"overlap", "aaa", "(aa)", "<$1>", "a<aa>", 2, 0},
		{"literal", "aaa", "aa", "X", "aX", 2, 1},
		{"multibyte", "猫é猫é猫", "(é猫)", "<$1>", "猫<é猫><é猫>", 2, 0},
		{"second", "界aaaaaa", "(aa)", "<$1>", "界aa<aa>aa", 2, 2},
		{"pastMatches", "界aaaaaa", "(aa)", "<$1>", "界aaaaaa", 3, 3},
		{"beginLine", "ab", "^b", "X", "ab", 2, 1},
		{"beginText", "ab", `\A(b)`, "<$1>", "ab", 2, 0},
		{"multiline", "a\nb", "(?m)^b", "X", "a\nX", 2, 1},
		{"laterLine", "a\nb\nb", "(?m)^b", "X", "a\nb\nX", 2, 2},
		{"endLine", "a\nb\nc", "(?m)b$", "X", "a\nX\nc", 2, 1},
		{"endText", "猫ab", `b\z`, "X", "猫aX", 2, 0},
		{"wordBoundary", "ab b", `\bb`, "X", "ab X", 2, 1},
		{"nonWordBoundary", "ab b", `\Bb`, "X", "aX b", 2, 1},
		{"nonWordBoundaryLiteralAll", "ab b", `\Bb`, "X", "aX b", 2, 0},
		{"zeroWidthAtStart", "a b", `\b`, "X", "aX b", 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := op.regMap.regularReplace(tc.pattern, tc.input, tc.replacement, tc.pos, tc.occurrence)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	_, err := op.regMap.regularReplace(".", "猫", "X", 2, 0)
	require.Error(t, err, "a character position cannot start inside a UTF-8 sequence")
}

func TestRegexpCharacterPositionsM4A(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	const input = "猫😀a猫"
	for _, tc := range []struct {
		opt  int8
		want int64
	}{{0, 4}, {1, 5}} {
		got, err := rs.regularInstr("猫", input, 2, 1, tc.opt)
		if err != nil || got != tc.want {
			t.Fatalf("instr %d: got %d, %v", tc.opt, got, err)
		}
	}
	ok, got, err := rs.regularSubstr(".", input, 2, 1)
	if err != nil || !ok || got != "😀" {
		t.Fatalf("substr: got %q, %v", got, err)
	}
	for _, tc := range []struct {
		input string
		end   int64
	}{{"猫", 2}, {input, 5}} {
		match, value, err := rs.regularSubstr(".", tc.input, tc.end, 1)
		require.NoError(t, err)
		require.False(t, match)
		require.Empty(t, value)
		_, _, err = rs.regularSubstr(".", tc.input, tc.end+1, 1)
		require.Error(t, err, "positions beyond the end boundary must be rejected")
	}
}

func TestMixedCaseMatchM4A(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, charset := range []uint8{types.CharsetUTF8, types.CharsetUTF8MB4Bin} {
		typ := types.T_varchar.ToType()
		typ.Charset = charset
		for _, fn := range []fEvalFn{newOpBuiltInRegexp().builtInRegMatch, newOpBuiltInRegexp().likeFn} {
			tc := NewFunctionTestCase(proc, []FunctionTestInput{NewFunctionTestInput(typ, []string{"AbC"}, nil), NewFunctionTestInput(typ, []string{"abc"}, nil)}, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{charset == types.CharsetUTF8}, nil), fn)
			ok, info := tc.Run()
			require.True(t, ok, info)
		}
	}
}

func TestExtendedRegexpPredicates(t *testing.T) {
	rs := newOpBuiltInRegexp().regMap
	for _, pat := range []string{"a(?=b)", "a(?!c)", "(?<=a)b", "(?<!c)b", "(?>a)b", "(a)\\1"} {
		for _, tc := range []struct {
			str      string
			ci, want bool
		}{{"aab", false, true}, {"AAB", true, true}, {"ccc", false, false}} {
			got, err := rs.matchPredicate(pat, tc.str, tc.ci)
			require.NoError(t, err, pat)
			require.Equal(t, tc.want, got, pat)
		}
	}
	ok, err := rs.regularLike("(?>a|ab)c", "abc", "", false)
	require.NoError(t, err)
	require.False(t, ok)
	_, err = rs.matchPredicate("(?=", "test", false)
	require.Error(t, err)
	_, err = rs.matchPredicate("[", "test", false)
	require.Error(t, err)
}

func TestLikeUnderscoreConsumesCharacterInBinCollation(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	text := types.T_varchar.ToType()
	for _, tc := range []struct {
		pattern string
		value   string
	}{
		{"_", "中"},
		{"_x", "中x"},
		{"x_", "x中"},
		{"%x_", "yx中"},
		{"_x%", "中xy"},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			for _, charset := range []uint8{types.CharsetUTF8MB4Bin, types.CharsetBinary} {
				subject := text
				subject.Charset = charset
				for _, constant := range []bool{true, false} {
					pattern := NewFunctionTestInput(text, []string{tc.pattern, tc.pattern, tc.pattern}, nil)
					if constant {
						pattern = NewFunctionTestConstInput(text, []string{tc.pattern}, nil)
					}
					check := NewFunctionTestCase(proc, []FunctionTestInput{
						NewFunctionTestInput(subject, []string{tc.value, "", tc.value}, []bool{false, false, true}),
						pattern,
					}, NewFunctionTestResult(types.T_bool.ToType(), false,
						[]bool{charset == types.CharsetUTF8MB4Bin, false, false}, []bool{false, false, true}),
						newOpBuiltInRegexp().likeFn)
					ok, info := check.RunAndFree()
					require.True(t, ok, "charset %d constant %v: %s", charset, constant, info)
				}
			}
		})
	}
}

func TestRegexpLikeUsesEffectiveCollationUnlessOverridden(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	text := types.T_varchar.ToType()
	for _, tc := range []struct {
		name    string
		charset uint8
		flags   *string
		want    bool
	}{
		{"ci default", types.CharsetUTF8, nil, true},
		{"cs default", types.CharsetUTF8MB4Bin, nil, false},
		{"ci newline flag", types.CharsetUTF8, ptrRegexpMatchType("n"), true},
		{"ci case-sensitive override", types.CharsetUTF8, ptrRegexpMatchType("c"), false},
		{"cs case-insensitive override", types.CharsetUTF8MB4Bin, ptrRegexpMatchType("i"), true},
		{"rightmost c", types.CharsetUTF8, ptrRegexpMatchType("ic"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subject := text
			subject.Charset = tc.charset
			args := []FunctionTestInput{
				NewFunctionTestInput(subject, []string{"AAB"}, nil),
				NewFunctionTestConstInput(text, []string{"a(?=b)"}, nil),
			}
			if tc.flags != nil {
				args = append(args, NewFunctionTestConstInput(text, []string{*tc.flags}, nil))
			}
			check := NewFunctionTestCase(proc, args, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{tc.want}, nil),
				newOpBuiltInRegexp().builtInRegexpLike)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func ptrRegexpMatchType(s string) *string { return &s }

func TestStoredLikeOverloadsKeepReleasedSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	text := types.T_varchar.ToType()
	text.Charset = types.CharsetUTF8MB4Bin

	// Generated-column metadata persists the chosen overload ID. Decode a
	// descriptor with the released slot before exercising it.
	run := func(t *testing.T, id int64, argsTypes []types.Type, values ...string) []bool {
		t.Helper()
		column := &plan.GeneratedCol{
			IsStored: true,
			Expr: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: id},
			}}},
		}
		data, err := types.Encode(column)
		require.NoError(t, err)
		var decoded plan.GeneratedCol
		require.NoError(t, types.Decode(data, &decoded))

		v := vector.NewVec(argsTypes[0])
		defer v.Free(proc.Mp())
		for _, value := range values[1:] {
			require.NoError(t, vector.AppendBytes(v, []byte(value), false, proc.Mp()))
		}
		pattern, err := vector.NewConstBytes(argsTypes[1], []byte(values[0]), v.Length(), proc.Mp())
		require.NoError(t, err)
		defer pattern.Free(proc.Mp())
		inputs := []*vector.Vector{v, pattern}
		if len(argsTypes) == 3 {
			escape, err := vector.NewConstBytes(argsTypes[2], []byte("!"), v.Length(), proc.Mp())
			require.NoError(t, err)
			defer escape.Free(proc.Mp())
			inputs = append(inputs, escape)
		}
		out, err := RunFunctionDirectly(proc, decoded.Expr.GetF().Func.Obj, inputs, v.Length())
		require.NoError(t, err)
		defer out.Free(proc.Mp())
		return append([]bool(nil), vector.MustFixedColNoTypeCheck[bool](out)...)
	}

	for _, tc := range []struct {
		pattern, multibyte, ascii string
	}{
		{"_", "中", "z"},
		{"_x", "中x", "zx"},
		{"x_", "x中", "xz"},
		{"%x_", "yx中", "yxz"},
		{"_x%", "中xy", "zxy"},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			for _, operator := range []struct {
				name         string
				fid, oldSlot int32
				newSlot      int32
			}{
				{"like", LIKE, 1, 7},
				{"ilike", ILIKE, 0, 2},
			} {
				args := []types.Type{text, text}
				fresh, err := GetFunctionByName(t.Context(), operator.name, args)
				require.NoError(t, err)
				require.Equal(t, encodeOverloadID(operator.fid, operator.newSlot), fresh.GetEncodedOverloadID())
				require.Equal(t, []bool{false, true}, run(t, encodeOverloadID(operator.fid, operator.oldSlot), args, tc.pattern, tc.multibyte, tc.ascii))
				require.Equal(t, []bool{true, true}, run(t, fresh.GetEncodedOverloadID(), args, tc.pattern, tc.multibyte, tc.ascii))
			}
		})
	}

	// The released explicit-ESCAPE LIKE path matches text regardless of
	// vector charset. Newly bound binary LIKE matches bytes instead.
	binary := text
	binary.Charset = types.CharsetBinary
	args := []types.Type{binary, text, text}
	fresh, err := GetFunctionByName(t.Context(), "like", args)
	require.NoError(t, err)
	require.Equal(t, encodeOverloadID(LIKE, 10), fresh.GetEncodedOverloadID())
	require.Equal(t, []bool{true, true}, run(t, encodeOverloadID(LIKE, 4), args, "_", "中", "z"))
	require.Equal(t, []bool{false, true}, run(t, fresh.GetEncodedOverloadID(), args, "_", "中", "z"))
}

func Test_BuiltIn_RegexpMatchTypeOverloadParity(t *testing.T) {
	ctx := context.Background()
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()
	i8 := types.T_int8.ToType()

	for _, tc := range []struct {
		name       string
		args       []types.Type
		wantID     int64
		wantRetOID types.T
	}{
		// Existing 4.2-dev overloads must stay unchanged.
		{"regexp_instr_2", []types.Type{str, str}, encodeOverloadID(REGEXP_INSTR, 0), types.T_int64},
		{"regexp_instr_3", []types.Type{str, str, i64}, encodeOverloadID(REGEXP_INSTR, 1), types.T_int64},
		{"regexp_instr_4", []types.Type{str, str, i64, i64}, encodeOverloadID(REGEXP_INSTR, 2), types.T_int64},
		{"regexp_instr_5", []types.Type{str, str, i64, i64, i8}, encodeOverloadID(REGEXP_INSTR, 3), types.T_int64},
		// New main-parity overloadId 4.
		{"regexp_instr_6", []types.Type{str, str, i64, i64, i8, str}, encodeOverloadID(REGEXP_INSTR, 4), types.T_int64},

		{"regexp_like_2", []types.Type{str, str}, encodeOverloadID(REGEXP_LIKE, 0), types.T_bool},
		{"regexp_like_3", []types.Type{str, str, str}, encodeOverloadID(REGEXP_LIKE, 1), types.T_bool},

		{"regexp_replace_3", []types.Type{str, str, str}, encodeOverloadID(REGEXP_REPLACE, 0), types.T_varchar},
		{"regexp_replace_4", []types.Type{str, str, str, i64}, encodeOverloadID(REGEXP_REPLACE, 1), types.T_varchar},
		{"regexp_replace_5", []types.Type{str, str, str, i64, i64}, encodeOverloadID(REGEXP_REPLACE, 2), types.T_varchar},
		// New main-parity overloadId 3.
		{"regexp_replace_6", []types.Type{str, str, str, i64, i64, str}, encodeOverloadID(REGEXP_REPLACE, 3), types.T_varchar},

		{"regexp_substr_2", []types.Type{str, str}, encodeOverloadID(REGEXP_SUBSTR, 0), types.T_varchar},
		{"regexp_substr_3", []types.Type{str, str, i64}, encodeOverloadID(REGEXP_SUBSTR, 1), types.T_varchar},
		{"regexp_substr_4", []types.Type{str, str, i64, i64}, encodeOverloadID(REGEXP_SUBSTR, 2), types.T_varchar},
		// New main-parity overloadId 3.
		{"regexp_substr_5", []types.Type{str, str, i64, i64, str}, encodeOverloadID(REGEXP_SUBSTR, 3), types.T_varchar},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fnName := tc.name[:strings.LastIndex(tc.name, "_")]
			ov, err := GetFunctionByName(ctx, fnName, tc.args)
			require.NoError(t, err)
			require.Equal(t, tc.wantID, ov.GetEncodedOverloadID())
			require.Equal(t, tc.wantRetOID, ov.GetReturnType().Oid)
		})
	}

	// Execute the 3 newly registered overloads directly through the registry.
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	mkStr := func(v string) *vector.Vector {
		vec := vector.NewVec(str)
		require.NoError(t, vector.AppendBytes(vec, []byte(v), false, proc.Mp()))
		t.Cleanup(func() { vec.Free(proc.Mp()) })
		return vec
	}
	mkI64 := func(v int64) *vector.Vector {
		vec := vector.NewVec(i64)
		require.NoError(t, vector.AppendFixed(vec, v, false, proc.Mp()))
		t.Cleanup(func() { vec.Free(proc.Mp()) })
		return vec
	}
	mkI8 := func(v int8) *vector.Vector {
		vec := vector.NewVec(i8)
		require.NoError(t, vector.AppendFixed(vec, v, false, proc.Mp()))
		t.Cleanup(func() { vec.Free(proc.Mp()) })
		return vec
	}

	outInstr, err := RunFunctionDirectly(proc, encodeOverloadID(REGEXP_INSTR, 4),
		[]*vector.Vector{mkStr("Abc abc"), mkStr("abc"), mkI64(1), mkI64(1), mkI8(0), mkStr("i")}, 1)
	require.NoError(t, err)
	defer outInstr.Free(proc.Mp())
	require.Equal(t, int64(1), vector.MustFixedColNoTypeCheck[int64](outInstr)[0])

	outSubstr, err := RunFunctionDirectly(proc, encodeOverloadID(REGEXP_SUBSTR, 3),
		[]*vector.Vector{mkStr("Abc abc"), mkStr("abc"), mkI64(1), mkI64(1), mkStr("i")}, 1)
	require.NoError(t, err)
	defer outSubstr.Free(proc.Mp())
	require.Equal(t, "Abc", outSubstr.GetStringAt(0))

	outReplace, err := RunFunctionDirectly(proc, encodeOverloadID(REGEXP_REPLACE, 3),
		[]*vector.Vector{mkStr("Abc abc"), mkStr("(a)(bc)"), mkStr("$2$1"), mkI64(1), mkI64(0), mkStr("i")}, 1)
	require.NoError(t, err)
	defer outReplace.Free(proc.Mp())
	require.Equal(t, "bcA bca", outReplace.GetStringAt(0))
}

func Test_BuiltIn_RegexpMatchTypeParser(t *testing.T) {
	for _, tc := range []struct {
		input     string
		defaultCI bool
		want      string
	}{
		{"", false, ""},
		{"", true, "i"},
		{"c", false, ""},
		{"c", true, ""},
		{"i", false, "i"},
		{"i", true, "i"},
		{"m", false, "m"},
		{"n", false, "s"},
		{"u", false, "u"},
		{"u", true, "ui"},
		{"cu", true, "u"},
		{"mu", false, "mu"},
		{"nu", false, "su"},
		{"mni", false, "msi"},
		{"mmnniiuu", false, "msui"},
		{"ic", false, ""},
		{"ci", false, "i"},
		{"iiiiiiic", true, ""},
		{"ccici", false, "i"},
	} {
		got, err := getPureMatchType("regexp_like", tc.input, tc.defaultCI)
		require.NoError(t, err, "%q defaultCI=%v", tc.input, tc.defaultCI)
		require.Equal(t, tc.want, got, "%q defaultCI=%v", tc.input, tc.defaultCI)
	}
	for _, bad := range []string{"z", "x", "ix", "invalid"} {
		_, err := getPureMatchType("regexp_like", bad, false)
		require.Error(t, err, bad)
	}
}

func Test_BuiltIn_RegexpInstrMatchType(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()
	i8 := types.T_int8.ToType()

	for _, tc := range []struct {
		name     string
		subject  string
		pattern  string
		pos      int64
		occ      int64
		retOpt   int8
		mt       string
		want     int64
		wantErr  bool
		nullMT   bool
		nullSubj bool
	}{
		{name: "case_insensitive", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, retOpt: 0, mt: "i", want: 1},
		{name: "case_insensitive_end", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, retOpt: 1, mt: "i", want: 4},
		{name: "case_sensitive", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, retOpt: 0, mt: "c", want: 5},
		{name: "rightmost_c", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, retOpt: 0, mt: "ic", want: 5},
		{name: "rightmost_i", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, retOpt: 0, mt: "ci", want: 1},
		{name: "empty_match_type", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, retOpt: 0, mt: "", want: 5},
		{name: "multiline_unix_lf", subject: "a\nb", pattern: "^b", pos: 1, occ: 1, retOpt: 0, mt: "mu", want: 3},
		{name: "multiline_unix_cr", subject: "a\rb", pattern: "^b", pos: 1, occ: 1, retOpt: 0, mt: "mu", want: 0},
		{name: "multiline_zero_width_second", subject: "a\nb", pattern: "^", pos: 1, occ: 2, retOpt: 0, mt: "m", want: 3},
		{name: "dot_matches_newline", subject: "a\nb", pattern: "a.b", pos: 1, occ: 1, retOpt: 0, mt: "n", want: 1},
		{name: "dot_without_n", subject: "a\nb", pattern: "a.b", pos: 1, occ: 1, retOpt: 0, mt: "c", want: 0},
		{name: "combined_mni", subject: "A\nB", pattern: "^a.b$", pos: 1, occ: 1, retOpt: 1, mt: "mni", want: 4},
		{name: "utf8_multibyte_ci", subject: "猫😀a猫", pattern: "A", pos: 2, occ: 1, retOpt: 0, mt: "i", want: 3},
		{name: "utf8_multibyte_ci_end", subject: "猫😀a猫", pattern: "A", pos: 2, occ: 1, retOpt: 1, mt: "i", want: 4},
		{name: "zero_width_after_nonempty", subject: "abc", pattern: "a*", pos: 1, occ: 2, retOpt: 0, mt: "", want: 2},
		{name: "quoted_open_after_pos", subject: "xa.a.", pattern: `(a)\Q.`, pos: 2, occ: 2, retOpt: 0, mt: "", want: 4},
		{name: "empty_subject_match", subject: "", pattern: "^$", pos: 1, occ: 1, retOpt: 0, mt: "", want: 1},
		{name: "empty_subject_no_match", subject: "", pattern: "a", pos: 1, occ: 1, retOpt: 0, mt: "i", want: 0},
		{name: "empty_subject_bad_pos", subject: "", pattern: "a", pos: 2, occ: 1, retOpt: 0, mt: "i", wantErr: true},
		{name: "huge_occurrence_no_oom", subject: "abc", pattern: "a", pos: 1, occ: 1 << 40, retOpt: 0, mt: "i", want: 0},
		{name: "invalid_match_type", subject: "abc", pattern: "a", pos: 1, occ: 1, retOpt: 0, mt: "z", wantErr: true},
		{name: "invalid_match_type_null_subject", subject: "", pattern: "a", pos: 1, occ: 1, retOpt: 0, mt: "z", nullSubj: true, wantErr: true},
		{name: "null_match_type_skips_bad_pattern", subject: "", pattern: "[", pos: 1, occ: 1, retOpt: 0, nullSubj: true, nullMT: true},
		{name: "invalid_pattern", subject: "abc", pattern: "[", pos: 1, occ: 1, retOpt: 0, mt: "i", wantErr: true},
		{name: "bad_pos_zero", subject: "abc", pattern: "a", pos: 0, occ: 1, retOpt: 0, mt: "i", wantErr: true},
		{name: "bad_occurrence", subject: "abc", pattern: "a", pos: 1, occ: 0, retOpt: 0, mt: "i", wantErr: true},
		{name: "nonzero_row_ret_option", subject: "abc", pattern: "a", pos: 1, occ: 1, retOpt: 2, mt: "i", want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subjNulls := []bool{tc.nullSubj}
			mtNulls := []bool{tc.nullMT}
			resNulls := []bool{tc.nullMT || tc.nullSubj}
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(str, []string{tc.subject}, subjNulls),
				NewFunctionTestInput(str, []string{tc.pattern}, nil),
				NewFunctionTestInput(i64, []int64{tc.pos}, nil),
				NewFunctionTestInput(i64, []int64{tc.occ}, nil),
				NewFunctionTestInput(i8, []int8{tc.retOpt}, nil),
				NewFunctionTestInput(str, []string{tc.mt}, mtNulls),
			}, NewFunctionTestResult(i64, tc.wantErr, []int64{tc.want}, resNulls),
				newOpBuiltInRegexp().builtInRegexpInstr)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}

	// Non-const per-row match_type vector including NULL row.
	t.Run("non_const_per_row_match_type", func(t *testing.T) {
		check := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{"Abc abc", "Abc abc", "a\nb", "a\nb", "Abc abc", "Abc abc"}, nil),
			NewFunctionTestInput(str, []string{"abc", "abc", "^b", "a.b", "abc", "abc"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 1, 1, 1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 1, 1, 1, 1}, nil),
			NewFunctionTestInput(i8, []int8{0, 0, 0, 0, 0, 0}, nil),
			NewFunctionTestInput(str, []string{"i", "c", "mu", "n", "", ""}, []bool{false, false, false, false, false, true}),
		}, NewFunctionTestResult(i64, false, []int64{1, 5, 3, 1, 5, 0}, []bool{false, false, false, false, false, true}),
			newOpBuiltInRegexp().builtInRegexpInstr)
		ok, info := check.RunAndFree()
		require.True(t, ok, info)
	})

	// Const NULL match_type fast path.
	t.Run("const_null_match_type", func(t *testing.T) {
		check := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{"Abc", "Def"}, nil),
			NewFunctionTestInput(str, []string{"[", "["}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i8, []int8{0, 0}, nil),
			NewFunctionTestConstInput(str, []string{""}, []bool{true}),
		}, NewFunctionTestResult(i64, false, []int64{0, 0}, []bool{true, true}),
			newOpBuiltInRegexp().builtInRegexpInstr)
		ok, info := check.RunAndFree()
		require.True(t, ok, info)
	})
}

func Test_BuiltIn_RegexpSubstrMatchType(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()

	for _, tc := range []struct {
		name     string
		subject  string
		pattern  string
		pos      int64
		occ      int64
		mt       string
		want     string
		wantNull bool
		wantErr  bool
		nullMT   bool
		nullSubj bool
	}{
		{name: "case_insensitive", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, mt: "i", want: "Abc"},
		{name: "case_sensitive", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, mt: "c", want: "abc"},
		{name: "rightmost_c", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, mt: "ic", want: "abc"},
		{name: "rightmost_i", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, mt: "ci", want: "Abc"},
		{name: "empty_match_type", subject: "Abc abc", pattern: "abc", pos: 1, occ: 1, mt: "", want: "abc"},
		{name: "multiline_after_pos", subject: "a\nb", pattern: "^b", pos: 3, occ: 1, mt: "m", want: "b"},
		{name: "singleline_after_pos_no_match", subject: "a\nb", pattern: "^b", pos: 3, occ: 1, mt: "c", wantNull: true},
		{name: "multiline_zero_width_non_null", subject: "a\nb", pattern: "^", pos: 3, occ: 1, mt: "m", want: ""},
		{name: "dot_matches_newline", subject: "a\nb", pattern: "a.b", pos: 1, occ: 1, mt: "n", want: "a\nb"},
		{name: "unix_lf_only", subject: "a\rb", pattern: "^b", pos: 1, occ: 1, mt: "mu", wantNull: true},
		{name: "utf8_multibyte_ci", subject: "猫😀Ä猫", pattern: "ä", pos: 2, occ: 1, mt: "i", want: "Ä"},
		{name: "quoted_open_after_pos", subject: "xa.a.", pattern: `(a)\Q.`, pos: 2, occ: 2, mt: "", want: "a."},
		{name: "empty_pattern_errors_on_match_type_arity", subject: "abc", pattern: "", pos: 1, occ: 1, mt: "i", wantErr: true},
		{name: "empty_pattern_invalid_match_type_errors", subject: "abc", pattern: "", pos: 1, occ: 1, mt: "z", wantErr: true},
		{name: "invalid_match_type_null_subject", subject: "", pattern: "a", pos: 1, occ: 1, mt: "z", nullSubj: true, wantErr: true},
		{name: "null_match_type_skips_bad_pattern", subject: "", pattern: "[", pos: 1, occ: 1, nullSubj: true, nullMT: true, wantNull: true},
		{name: "invalid_pattern", subject: "abc", pattern: "[", pos: 1, occ: 1, mt: "i", wantErr: true},
		{name: "bad_pos", subject: "abc", pattern: "a", pos: 5, occ: 1, mt: "i", wantErr: true},
		{name: "zero_occurrence", subject: "abc", pattern: "a", pos: 1, occ: 0, mt: "i", want: "a"},
		{name: "huge_occurrence_no_oom", subject: "abc", pattern: "a", pos: 1, occ: 1 << 40, mt: "i", wantNull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(str, []string{tc.subject}, []bool{tc.nullSubj}),
				NewFunctionTestInput(str, []string{tc.pattern}, nil),
				NewFunctionTestInput(i64, []int64{tc.pos}, nil),
				NewFunctionTestInput(i64, []int64{tc.occ}, nil),
				NewFunctionTestInput(str, []string{tc.mt}, []bool{tc.nullMT}),
			}, NewFunctionTestResult(str, tc.wantErr, []string{tc.want}, []bool{tc.wantNull}),
				newOpBuiltInRegexp().builtInRegexpSubstr)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}

	// Non-const per-row match_type vector including NULL row and const NULL fast path.
	t.Run("non_const_and_const_null_match_type", func(t *testing.T) {
		check := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{"Abc", "Abc", "a\nb", "Abc"}, nil),
			NewFunctionTestInput(str, []string{"abc", "abc", "^b", "abc"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 3, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 1, 1}, nil),
			NewFunctionTestInput(str, []string{"i", "c", "m", ""}, []bool{false, false, false, true}),
		}, NewFunctionTestResult(str, false, []string{"Abc", "", "b", ""}, []bool{false, true, false, true}),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		ok, info := check.RunAndFree()
		require.True(t, ok, info)

		constNull := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{"Abc", "Def"}, nil),
			NewFunctionTestInput(str, []string{"[", "["}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestConstInput(str, []string{""}, []bool{true}),
		}, NewFunctionTestResult(str, false, []string{"", ""}, []bool{true, true}),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		ok, info = constNull.RunAndFree()
		require.True(t, ok, info)
	})
}

func Test_BuiltIn_RegexpReplaceMatchTypeAndCaptures(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()

	for _, tc := range []struct {
		name     string
		subject  string
		pattern  string
		repl     string
		pos      int64
		occ      int64
		mt       string
		want     string
		wantNull bool
		wantErr  bool
		nullMT   bool
		nullSubj bool
	}{
		{name: "case_insensitive_all", subject: "Abc abc", pattern: "abc", repl: "X", pos: 1, occ: 0, mt: "i", want: "X X"},
		{name: "case_sensitive_all", subject: "Abc abc", pattern: "abc", repl: "X", pos: 1, occ: 0, mt: "c", want: "Abc X"},
		{name: "rightmost_c", subject: "Abc abc", pattern: "abc", repl: "X", pos: 1, occ: 0, mt: "ic", want: "Abc X"},
		{name: "rightmost_i", subject: "Abc abc", pattern: "abc", repl: "X", pos: 1, occ: 0, mt: "ci", want: "X X"},
		{name: "multiline_after_pos", subject: "a\nb", pattern: "^b", repl: "X", pos: 3, occ: 1, mt: "m", want: "a\nX"},
		{name: "singleline_after_pos_no_match", subject: "a\nb", pattern: "^b", repl: "X", pos: 3, occ: 1, mt: "c", want: "a\nb"},
		{name: "multiline_zero_width_at_pos", subject: "a\nb", pattern: "^", repl: "X", pos: 3, occ: 1, mt: "m", want: "a\nXb"},
		{name: "dot_matches_newline", subject: "a\nb", pattern: "a.b", repl: "X", pos: 1, occ: 0, mt: "n", want: "X"},
		{name: "unix_lf_only", subject: "a\rb", pattern: "^b", repl: "X", pos: 1, occ: 0, mt: "mu", want: "a\rb"},
		{name: "swap_groups_ci", subject: "Ab aB", pattern: "(a)(b)", repl: "$2$1", pos: 1, occ: 0, mt: "i", want: "bA Ba"},
		{name: "whole_match", subject: "Ab", pattern: "(ab)", repl: "<$0>", pos: 1, occ: 1, mt: "i", want: "<Ab>"},
		{name: "greedy_multi_digit", subject: "abcdefghijkl", pattern: "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)(l)", repl: "$12", pos: 1, occ: 1, mt: "", want: "l"},
		{name: "greedy_fallback", subject: "a", pattern: "(a)", repl: "$12", pos: 1, occ: 1, mt: "", want: "a2"},
		{name: "leading_zero_group", subject: "a", pattern: "(a)", repl: "$01", pos: 1, occ: 1, mt: "", want: "a"},
		{name: "leading_zero_fallback", subject: "a", pattern: "(a)", repl: "$09", pos: 1, occ: 1, mt: "", want: "a9"},
		{name: "unmatched_optional_group", subject: "b", pattern: "(a)?b", repl: "$1x", pos: 1, occ: 1, mt: "", want: "x"},
		{name: "named_group", subject: "MATRIX", pattern: "(?P<word>[a-z]+)", repl: "<${word}>", pos: 1, occ: 1, mt: "i", want: "<MATRIX>"},
		{name: "escaped_dollar_occ1", subject: "a", pattern: "(a)", repl: `\$1`, pos: 1, occ: 1, mt: "", want: "$1"},
		{name: "escaped_dollar_all", subject: "aa", pattern: "(a)", repl: `\$1`, pos: 1, occ: 0, mt: "", want: "$1$1"},
		{name: "escaped_backslash", subject: "a", pattern: "(a)", repl: `\\`, pos: 1, occ: 1, mt: "", want: `\`},
		{name: "escaped_backslash_then_group", subject: "a", pattern: "(a)", repl: `\\$1`, pos: 1, occ: 1, mt: "", want: `\a`},
		{name: "backslash_digits_literal", subject: "ab", pattern: "(a)(b)", repl: `\1\0`, pos: 1, occ: 1, mt: "", want: "10"},
		{name: "trailing_backslash", subject: "a", pattern: "(a)", repl: `tail\`, pos: 1, occ: 1, mt: "", want: "tail"},
		{name: "position_all_captures", subject: "aab", pattern: "(a)", repl: "<$1>", pos: 2, occ: 0, mt: "", want: "a<a>b"},
		{name: "selected_occurrence_captures", subject: "aab", pattern: "(a)", repl: "<$1>", pos: 1, occ: 2, mt: "", want: "a<a>b"},
		{name: "boundary_overlap", subject: "aaa", pattern: "(aa)", repl: "<$1>", pos: 2, occ: 1, mt: "", want: "a<aa>"},
		{name: "anchor_original_context", subject: "ab", pattern: "^(a)", repl: "<$1>", pos: 2, occ: 0, mt: "", want: "ab"},
		{name: "zero_width_empty_capture", subject: "ab", pattern: "(?P<empty>)", repl: "[$1]", pos: 1, occ: 0, mt: "", want: "[]a[]b[]"},
		{name: "zero_width_all_from_start", subject: "abc", pattern: "a*", repl: "X", pos: 1, occ: 0, mt: "", want: "XXbXcX"},
		{name: "zero_width_all_after_pos", subject: "abc", pattern: "a*", repl: "X", pos: 2, occ: 0, mt: "", want: "aXbXcX"},
		{name: "zero_width_after_nonempty", subject: "ab", pattern: "b*", repl: "X", pos: 2, occ: 0, mt: "", want: "aXX"},
		{name: "open_quote_all", subject: "a.a.", pattern: `(a)\Q.`, repl: "$1", pos: 1, occ: 0, mt: "", want: "aa"},
		{name: "open_quote_after_pos_one", subject: "xa.a.", pattern: `(a)\Q.`, repl: "$1", pos: 2, occ: 1, mt: "", want: "xaa."},
		{name: "open_quote_after_pos_all", subject: "xa.a.", pattern: `(a)\Q.`, repl: "$1", pos: 2, occ: 0, mt: "", want: "xaa"},
		{name: "quoted_backslash_terminator", subject: `a\a\`, pattern: `(a)\Q\\E`, repl: "$1", pos: 1, occ: 0, mt: "", want: "aa"},
		{name: "utf8_multibyte_ci", subject: "Äbc äbc", pattern: "(äbc)", repl: "<$1>", pos: 1, occ: 0, mt: "i", want: "<Äbc> <äbc>"},
		{name: "literal_no_match_after_pos", subject: "abc", pattern: "z", repl: "X", pos: 2, occ: 0, mt: "", want: "abc"},
		{name: "empty_subject_returns_empty", subject: "", pattern: "^$", repl: "X", pos: 1, occ: 0, mt: "", want: ""},
		{name: "empty_subject_bad_pos", subject: "", pattern: "a", repl: "X", pos: 2, occ: 0, mt: "", wantErr: true},
		{name: "empty_subject_bad_pattern", subject: "", pattern: "[", repl: "X", pos: 1, occ: 0, mt: "", wantErr: true},
		{name: "empty_subject_bad_occ", subject: "", pattern: "a", repl: "X", pos: 1, occ: -1, mt: "", wantErr: true},
		{name: "lazy_bad_template_no_match", subject: "a", pattern: "z", repl: "$9", pos: 1, occ: 0, mt: "", want: "a"},
		{name: "lazy_bad_template_occ_out_of_range", subject: "a", pattern: "(a)", repl: "$9", pos: 1, occ: 2, mt: "", want: "a"},
		{name: "invalid_match_type_null_subject", subject: "", pattern: "a", repl: "X", pos: 1, occ: 0, mt: "z", nullSubj: true, wantErr: true},
		{name: "null_match_type_skips_bad_pattern", subject: "", pattern: "[", repl: "X", pos: 1, occ: 0, nullSubj: true, nullMT: true, wantNull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(str, []string{tc.subject}, []bool{tc.nullSubj}),
				NewFunctionTestInput(str, []string{tc.pattern}, nil),
				NewFunctionTestInput(str, []string{tc.repl}, nil),
				NewFunctionTestInput(i64, []int64{tc.pos}, nil),
				NewFunctionTestInput(i64, []int64{tc.occ}, nil),
				NewFunctionTestInput(str, []string{tc.mt}, []bool{tc.nullMT}),
			}, NewFunctionTestResult(str, tc.wantErr, []string{tc.want}, []bool{tc.wantNull}),
				newOpBuiltInRegexp().builtInRegexpReplace)
			ok, info := check.RunAndFree()
			require.True(t, ok, info)
		})
	}

	// Invalid replacement templates must fail when matched, and stay silent when unmatched.
	op := newOpBuiltInRegexp()
	for _, bad := range []string{"$", "$$", "$x", "${}", "${unclosed", "${missing}", "$2"} {
		t.Run("invalid_template_"+bad, func(t *testing.T) {
			_, err := op.regMap.regularReplace("(a)", "a", bad, 1, 0)
			require.Error(t, err)
			_, err = op.regMap.regularReplace("(a)", "a", bad, 1, 1)
			require.Error(t, err)
			got, err := op.regMap.regularReplace("z", "a", bad, 1, 0)
			require.NoError(t, err)
			require.Equal(t, "a", got)
		})
	}

	// Output size limit (64 MiB): large conservative bounds use two-pass sizing,
	// rejecting oversized results before allocating and accepting bounded results.
	t.Run("output_size_guards", func(t *testing.T) {
		largeRepl := strings.Repeat("$0", 10000)
		got, err := op.regMap.regularReplace("(a)", "a", largeRepl, 1, 1)
		require.NoError(t, err)
		require.Equal(t, strings.Repeat("a", 10000), got)

		// Template > 64 MiB (1024 * 65537 = 67,109,888 > 67,108,864) rejected on all-match & single-occ paths.
		subj1K := strings.Repeat("a", 1024)
		overTemplate := strings.Repeat("$1", 65537)
		_, err = op.regMap.regularReplace("(.*)", subj1K, overTemplate, 1, 0)
		require.Error(t, err)
		_, err = op.regMap.regularReplace("(.*)", subj1K, overTemplate, 1, 1)
		require.Error(t, err)

		// Large conservative bound (> 32 MiB) but small actual output succeeds on template two-pass path.
		sparseSubj := "a" + strings.Repeat("b", 1999)
		wideTemplate := "$1" + strings.Repeat("x", 40000)
		got, err = op.regMap.regularReplace("(a)", sparseSubj, wideTemplate, 1, 0)
		require.NoError(t, err)
		require.Len(t, got, 40001+1999)
		// Invalid template on two-pass large conservative bound fails when matched, stays silent when unmatched.
		_, err = op.regMap.regularReplace("(a)", sparseSubj, "$9"+strings.Repeat("x", 40000), 1, 0)
		require.Error(t, err)
		got, err = op.regMap.regularReplace("(z)", sparseSubj, "$9"+strings.Repeat("x", 40000), 1, 0)
		require.NoError(t, err)
		require.Equal(t, sparseSubj, got)
		// Trailing suffix pushes two-pass template and literal outputs over 64 MiB.
		tailOverSubj := strings.Repeat("a", 1677) + strings.Repeat("b", 40000)
		_, err = op.regMap.regularReplace("(a)", tailOverSubj, "$1"+strings.Repeat("x", 39999), 1, 0)
		require.Error(t, err)
		_, err = op.regMap.regularReplace("a", tailOverSubj, strings.Repeat("x", 40000), 1, 0)
		require.Error(t, err)

		// Literal replacement > 64 MiB rejected; bounded literal replacement succeeds for occ=0 and occ=1.
		wideLiteral := strings.Repeat("x", 40000)
		_, err = op.regMap.regularReplace("a", strings.Repeat("a", 2000), wideLiteral, 1, 0)
		require.Error(t, err)
		got, err = op.regMap.regularReplace("a", sparseSubj, wideLiteral, 1, 0)
		require.NoError(t, err)
		require.Len(t, got, 40000+1999)
		got, err = op.regMap.regularReplace("a", sparseSubj, wideLiteral, 1, 1)
		require.NoError(t, err)
		require.Len(t, got, 40000+1999)
		got, err = op.regMap.regularReplace("z", sparseSubj, wideLiteral, 1, 0)
		require.NoError(t, err)
		require.Equal(t, sparseSubj, got)
		got, err = op.regMap.regularReplace("z", sparseSubj, wideLiteral, 1, 1)
		require.NoError(t, err)
		require.Equal(t, sparseSubj, got)
	})

	// Non-const per-row match_type & const NULL match_type.
	t.Run("non_const_and_const_null_match_type", func(t *testing.T) {
		check := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{"Abc abc", "Abc abc", "a\nb", "Abc"}, nil),
			NewFunctionTestInput(str, []string{"abc", "abc", "^b", "abc"}, nil),
			NewFunctionTestInput(str, []string{"X", "X", "X", "X"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 3, 1}, nil),
			NewFunctionTestInput(i64, []int64{0, 0, 1, 0}, nil),
			NewFunctionTestInput(str, []string{"i", "c", "m", ""}, []bool{false, false, false, true}),
		}, NewFunctionTestResult(str, false, []string{"X X", "Abc X", "a\nX", ""}, []bool{false, false, false, true}),
			newOpBuiltInRegexp().builtInRegexpReplace)
		ok, info := check.RunAndFree()
		require.True(t, ok, info)

		constNull := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{"Abc", "Def"}, nil),
			NewFunctionTestInput(str, []string{"[", "["}, nil),
			NewFunctionTestInput(str, []string{"X", "X"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{0, 0}, nil),
			NewFunctionTestConstInput(str, []string{""}, []bool{true}),
		}, NewFunctionTestResult(str, false, []string{"", ""}, []bool{true, true}),
			newOpBuiltInRegexp().builtInRegexpReplace)
		ok, info = constNull.RunAndFree()
		require.True(t, ok, info)
	})
}

func Test_BuiltIn_RegexpLikeMatchTypeParity(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	boolType := types.T_bool.ToType()

	// Per-row match_type with 'u', 'mu', 'ci', 'ic', NULL.
	check := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(str, []string{"a\nb", "a\rb", "Abc", "Abc", "Abc"}, nil),
		NewFunctionTestInput(str, []string{"^b", "^b", "abc", "abc", "["}, nil),
		NewFunctionTestInput(str, []string{"mu", "mu", "ci", "ic", ""}, []bool{false, false, false, false, true}),
	}, NewFunctionTestResult(boolType, false, []bool{true, false, true, false, false}, []bool{false, false, false, false, true}),
		newOpBuiltInRegexp().builtInRegexpLike)
	ok, info := check.RunAndFree()
	require.True(t, ok, info)

	// Invalid match_type fails even when subject is NULL.
	bad := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(str, []string{""}, []bool{true}),
		NewFunctionTestInput(str, []string{"a"}, nil),
		NewFunctionTestInput(str, []string{"z"}, nil),
	}, NewFunctionTestResult(boolType, true, []bool{false}, nil),
		newOpBuiltInRegexp().builtInRegexpLike)
	ok, info = bad.RunAndFree()
	require.True(t, ok, info)
}

func Test_BuiltIn_RegexpHonorsSelectList(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()
	i8 := types.T_int8.ToType()
	boolType := types.T_bool.ToType()

	maskedSecond := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false}}
	maskedAll := &FunctionSelectList{AnyNull: true, AllNull: true}

	for _, tc := range []struct {
		name     string
		inputs   []FunctionTestInput
		expected FunctionTestResult
		fn       fEvalFn
	}{
		{
			name: "instr_6",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"Abc abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"abc", "["}, nil),
				NewFunctionTestInput(i64, []int64{1, 1}, nil),
				NewFunctionTestInput(i64, []int64{1, 1}, nil),
				NewFunctionTestInput(i8, []int8{0, 0}, nil),
				NewFunctionTestInput(str, []string{"i", "invalid"}, nil),
			},
			expected: NewFunctionTestResult(i64, false, []int64{1, 0}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpInstr,
		},
		{
			name: "instr_3",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"b", "["}, nil),
				NewFunctionTestInput(i64, []int64{1, 0}, nil),
			},
			expected: NewFunctionTestResult(i64, false, []int64{2, 0}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpInstr,
		},
		{
			name: "instr_4",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"b", "["}, nil),
				NewFunctionTestInput(i64, []int64{1, 0}, nil),
				NewFunctionTestInput(i64, []int64{1, 0}, nil),
			},
			expected: NewFunctionTestResult(i64, false, []int64{2, 0}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpInstr,
		},
		{
			name: "substr_5",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"Abc abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"abc", "["}, nil),
				NewFunctionTestInput(i64, []int64{1, 1}, nil),
				NewFunctionTestInput(i64, []int64{1, 1}, nil),
				NewFunctionTestInput(str, []string{"i", "invalid"}, nil),
			},
			expected: NewFunctionTestResult(str, false, []string{"Abc", ""}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpSubstr,
		},
		{
			name: "substr_2",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"b", "["}, nil),
			},
			expected: NewFunctionTestResult(str, false, []string{"b", ""}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpSubstr,
		},
		{
			name: "substr_3",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"b", "["}, nil),
				NewFunctionTestInput(i64, []int64{1, 0}, nil),
			},
			expected: NewFunctionTestResult(str, false, []string{"b", ""}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpSubstr,
		},
		{
			name: "replace_6",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"Abc abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"abc", "["}, nil),
				NewFunctionTestInput(str, []string{"X", "X"}, nil),
				NewFunctionTestInput(i64, []int64{1, 1}, nil),
				NewFunctionTestInput(i64, []int64{0, 0}, nil),
				NewFunctionTestInput(str, []string{"i", "invalid"}, nil),
			},
			expected: NewFunctionTestResult(str, false, []string{"X X", ""}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpReplace,
		},
		{
			name: "replace_3",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"b", "["}, nil),
				NewFunctionTestInput(str, []string{"X", "X"}, nil),
			},
			expected: NewFunctionTestResult(str, false, []string{"aXc", ""}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpReplace,
		},
		{
			name: "replace_4",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"b", "["}, nil),
				NewFunctionTestInput(str, []string{"X", "X"}, nil),
				NewFunctionTestInput(i64, []int64{1, 0}, nil),
			},
			expected: NewFunctionTestResult(str, false, []string{"aXc", ""}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpReplace,
		},
		{
			name: "like_3",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"Abc", "a"}, nil),
				NewFunctionTestInput(str, []string{"abc", "["}, nil),
				NewFunctionTestInput(str, []string{"i", "invalid"}, nil),
			},
			expected: NewFunctionTestResult(boolType, false, []bool{true, false}, []bool{false, true}),
			fn:       newOpBuiltInRegexp().builtInRegexpLike,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ft := NewFunctionTestCase(proc, tc.inputs, tc.expected, tc.fn).WithSelectList(maskedSecond)
			ok, info := ft.RunAndFree()
			require.True(t, ok, info)
		})
	}

	// AllNull selectList masks every row cleanly.
	for _, tc := range []struct {
		name     string
		inputs   []FunctionTestInput
		expected FunctionTestResult
		fn       fEvalFn
	}{
		{
			name: "all_masked_instr",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"a"}, nil),
				NewFunctionTestInput(str, []string{"["}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i8, []int8{0}, nil),
				NewFunctionTestInput(str, []string{"invalid"}, nil),
			},
			expected: NewFunctionTestResult(i64, false, []int64{0}, []bool{true}),
			fn:       newOpBuiltInRegexp().builtInRegexpInstr,
		},
		{
			name: "all_masked_substr",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"a"}, nil),
				NewFunctionTestInput(str, []string{"["}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(str, []string{"invalid"}, nil),
			},
			expected: NewFunctionTestResult(str, false, []string{""}, []bool{true}),
			fn:       newOpBuiltInRegexp().builtInRegexpSubstr,
		},
		{
			name: "all_masked_replace",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"a"}, nil),
				NewFunctionTestInput(str, []string{"["}, nil),
				NewFunctionTestInput(str, []string{"X"}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{0}, nil),
				NewFunctionTestInput(str, []string{"invalid"}, nil),
			},
			expected: NewFunctionTestResult(str, false, []string{""}, []bool{true}),
			fn:       newOpBuiltInRegexp().builtInRegexpReplace,
		},
		{
			name: "all_masked_like",
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"a"}, nil),
				NewFunctionTestInput(str, []string{"["}, nil),
				NewFunctionTestInput(str, []string{"invalid"}, nil),
			},
			expected: NewFunctionTestResult(boolType, false, []bool{false}, []bool{true}),
			fn:       newOpBuiltInRegexp().builtInRegexpLike,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ft := NewFunctionTestCase(proc, tc.inputs, tc.expected, tc.fn).WithSelectList(maskedAll)
			ok, info := ft.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func Test_BuiltIn_RegexpCacheEvictionAndSyntaxEmptyCheck(t *testing.T) {
	op := newOpBuiltInRegexp()
	for i := 0; i < mapSizeForRegexp+10; i++ {
		pat := fmt.Sprintf("pat_%d", i)
		got, err := op.regMap.regularReplace(pat, pat, "X", 1, 0)
		require.NoError(t, err)
		require.Equal(t, "X", got)
	}
	// Exercise alternation / repeat / capture / plus / concat patterns that may or may not match empty.
	for _, tc := range []struct {
		pat, str, repl, want string
	}{
		{"(a|)", "ab", "X", "XXbX"},
		{"a{0,2}", "ab", "X", "XXbX"},
		{"(a*)+", "ab", "X", "XXbX"},
		{"a+b", "ab", "X", "X"},
		{"(a)b", "ab", "X", "X"},
		{"a|b", "ab", "X", "XX"},
	} {
		got, err := op.regMap.regularReplace(tc.pat, tc.str, tc.repl, 1, 0)
		require.NoError(t, err, tc.pat)
		require.Equal(t, tc.want, got, tc.pat)
	}
}

func Test_BuiltIn_RegexpWideMultilineSeparatorMatrix(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()
	i8 := types.T_int8.ToType()
	boolType := types.T_bool.ToType()

	type sepCase struct {
		name      string
		sep       string
		wantMU    bool
		instrPosM int64
	}
	separators := []sepCase{
		{"cr", "\r", false, 3},
		{"lf", "\n", true, 3},
		{"crlf", "\r\n", true, 4},
		{"vt", "\v", false, 3},
		{"ff", "\f", false, 3},
		{"nel", "\u0085", false, 3},
		{"ls", "\u2028", false, 3},
		{"ps", "\u2029", false, 3},
	}

	// Reuse ONE opBuiltInRegexp per function across m -> mu -> m to verify
	// that m and mu never collide in the pattern cache.
	likeOp := newOpBuiltInRegexp()
	instrOp := newOpBuiltInRegexp()
	substrOp := newOpBuiltInRegexp()
	replaceOp := newOpBuiltInRegexp()

	runCase := func(inputs []FunctionTestInput, expected FunctionTestResult, fn fEvalFn) (bool, string) {
		c := NewFunctionTestCase(proc, inputs, expected, fn)
		return c.RunAndFree()
	}

	for _, sc := range separators {
		subject := "a" + sc.sep + "b"
		t.Run(sc.name, func(t *testing.T) {
			for _, mode := range []string{"m", "mu", "m"} {
				wantMatch := mode == "m" || sc.wantMU
				wantInstr := int64(0)
				if wantMatch {
					wantInstr = sc.instrPosM
				}
				wantSubstr := ""
				wantSubstrNull := !wantMatch
				if wantMatch {
					wantSubstr = "b"
				}
				wantReplace := subject
				if wantMatch {
					wantReplace = "a" + sc.sep + "X"
				}

				ok, info := runCase([]FunctionTestInput{
					NewFunctionTestInput(str, []string{subject}, nil),
					NewFunctionTestInput(str, []string{"^b"}, nil),
					NewFunctionTestInput(str, []string{mode}, nil),
				}, NewFunctionTestResult(boolType, false, []bool{wantMatch}, nil),
					likeOp.builtInRegexpLike)
				require.True(t, ok, "like %s/%s: %s", sc.name, mode, info)

				ok, info = runCase([]FunctionTestInput{
					NewFunctionTestInput(str, []string{subject}, nil),
					NewFunctionTestInput(str, []string{"^b"}, nil),
					NewFunctionTestInput(i64, []int64{1}, nil),
					NewFunctionTestInput(i64, []int64{1}, nil),
					NewFunctionTestInput(i8, []int8{0}, nil),
					NewFunctionTestInput(str, []string{mode}, nil),
				}, NewFunctionTestResult(i64, false, []int64{wantInstr}, nil),
					instrOp.builtInRegexpInstr)
				require.True(t, ok, "instr %s/%s: %s", sc.name, mode, info)

				ok, info = runCase([]FunctionTestInput{
					NewFunctionTestInput(str, []string{subject}, nil),
					NewFunctionTestInput(str, []string{"^b"}, nil),
					NewFunctionTestInput(i64, []int64{1}, nil),
					NewFunctionTestInput(i64, []int64{1}, nil),
					NewFunctionTestInput(str, []string{mode}, nil),
				}, NewFunctionTestResult(str, false, []string{wantSubstr}, []bool{wantSubstrNull}),
					substrOp.builtInRegexpSubstr)
				require.True(t, ok, "substr %s/%s: %s", sc.name, mode, info)

				ok, info = runCase([]FunctionTestInput{
					NewFunctionTestInput(str, []string{subject}, nil),
					NewFunctionTestInput(str, []string{"^b"}, nil),
					NewFunctionTestInput(str, []string{"X"}, nil),
					NewFunctionTestInput(i64, []int64{1}, nil),
					NewFunctionTestInput(i64, []int64{0}, nil),
					NewFunctionTestInput(str, []string{mode}, nil),
				}, NewFunctionTestResult(str, false, []string{wantReplace}, nil),
					replaceOp.builtInRegexpReplace)
				require.True(t, ok, "replace %s/%s: %s", sc.name, mode, info)

				// Dollar end-of-line anchor before every separator.
				wantEndMatch := mode == "m" || sc.sep == "\n" || sc.sep == "\r\n"
				if mode == "mu" && sc.sep == "\r\n" {
					// In Unix LF-only mode, a$ does not match before CR in "a\r\nb".
					wantEndMatch = false
				}
				ok, info = runCase([]FunctionTestInput{
					NewFunctionTestInput(str, []string{subject}, nil),
					NewFunctionTestInput(str, []string{"a$"}, nil),
					NewFunctionTestInput(str, []string{mode}, nil),
				}, NewFunctionTestResult(boolType, false, []bool{wantEndMatch}, nil),
					likeOp.builtInRegexpLike)
				require.True(t, ok, "end-anchor %s/%s: %s", sc.name, mode, info)
			}
		})
	}

	// Non-const per-row m vs mu in a single vector batch across all four functions.
	t.Run("non_const_rows_m_vs_mu", func(t *testing.T) {
		subjects := []string{"a\rb", "a\rb", "a\u0085b", "a\u0085b", "a\u2028b", "a\u2028b"}
		patterns := []string{"^b", "^b", "^b", "^b", "^b", "^b"}
		modes := []string{"m", "mu", "m", "mu", "m", "mu"}
		pos1 := []int64{1, 1, 1, 1, 1, 1}
		occ1 := []int64{1, 1, 1, 1, 1, 1}
		occ0 := []int64{0, 0, 0, 0, 0, 0}
		opt0 := []int8{0, 0, 0, 0, 0, 0}
		repls := []string{"X", "X", "X", "X", "X", "X"}

		ok, info := runCase([]FunctionTestInput{
			NewFunctionTestInput(str, subjects, nil),
			NewFunctionTestInput(str, patterns, nil),
			NewFunctionTestInput(str, modes, nil),
		}, NewFunctionTestResult(boolType, false, []bool{true, false, true, false, true, false}, nil),
			newOpBuiltInRegexp().builtInRegexpLike)
		require.True(t, ok, info)

		ok, info = runCase([]FunctionTestInput{
			NewFunctionTestInput(str, subjects, nil),
			NewFunctionTestInput(str, patterns, nil),
			NewFunctionTestInput(i64, pos1, nil),
			NewFunctionTestInput(i64, occ1, nil),
			NewFunctionTestInput(i8, opt0, nil),
			NewFunctionTestInput(str, modes, nil),
		}, NewFunctionTestResult(i64, false, []int64{3, 0, 3, 0, 3, 0}, nil),
			newOpBuiltInRegexp().builtInRegexpInstr)
		require.True(t, ok, info)

		ok, info = runCase([]FunctionTestInput{
			NewFunctionTestInput(str, subjects, nil),
			NewFunctionTestInput(str, patterns, nil),
			NewFunctionTestInput(i64, pos1, nil),
			NewFunctionTestInput(i64, occ1, nil),
			NewFunctionTestInput(str, modes, nil),
		}, NewFunctionTestResult(str, false, []string{"b", "", "b", "", "b", ""}, []bool{false, true, false, true, false, true}),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		require.True(t, ok, info)

		ok, info = runCase([]FunctionTestInput{
			NewFunctionTestInput(str, subjects, nil),
			NewFunctionTestInput(str, patterns, nil),
			NewFunctionTestInput(str, repls, nil),
			NewFunctionTestInput(i64, pos1, nil),
			NewFunctionTestInput(i64, occ0, nil),
			NewFunctionTestInput(str, modes, nil),
		}, NewFunctionTestResult(str, false, []string{"a\rX", "a\rb", "a\u0085X", "a\u0085b", "a\u2028X", "a\u2028b"}, nil),
			newOpBuiltInRegexp().builtInRegexpReplace)
		require.True(t, ok, info)
	})

	// Atomic CRLF, scoped (?-m:...), whole-subject anchors, NFA large input,
	// one-pass executor, and positioned SUBSTR/REPLACE/INSTR with captures.
	t.Run("crlf_atomic_scoped_and_executors", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		for _, tc := range []struct {
			name, pat, subj, mode string
			want                  bool
		}{
			{"crlf_interior_caret_nl_m", `^\n`, "a\r\nb", "m", false},
			{"crlf_interior_empty_line_m", `^$`, "a\r\nb", "m", false},
			{"trailing_cr_no_empty_line", `^$`, "a\r", "m", false},
			{"trailing_lf_empty_line", `^$`, "a\n", "m", true},
			{"scoped_m_off_cr", `(?-m:^b)`, "a\rb", "m", false},
			{"whole_subject_begin_cr", `\Ab`, "a\rb", "m", false},
			{"whole_subject_end_cr", `a\z`, "a\rb", "m", false},
			{"onepass_wide_cr", `\Aa$\r^b\z`, "a\rb", "m", true},
			{"onepass_crlf_atomic", `\Aa\r$\n^b\z`, "a\r\nb", "m", false},
			{"nfa_large_cr_m", `^b`, strings.Repeat("a", 1<<18) + "\rb", "m", true},
			{"nfa_large_cr_mu", `^b`, strings.Repeat("a", 1<<18) + "\rb", "mu", false},
		} {
			got, err := op.regMap.regularLike(tc.pat, tc.subj, tc.mode, false)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, got, tc.name)
		}

		// Positioned SUBSTR and REPLACE with capture expansion after CR.
		ok, info := runCase([]FunctionTestInput{
			NewFunctionTestInput(str, []string{"a\rb", "a\rb"}, nil),
			NewFunctionTestInput(str, []string{"^(b)", "^(b)"}, nil),
			NewFunctionTestInput(str, []string{"<$1>", "<$1>"}, nil),
			NewFunctionTestInput(i64, []int64{3, 3}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(str, []string{"m", "mu"}, nil),
		}, NewFunctionTestResult(str, false, []string{"a\r<b>", "a\rb"}, nil),
			newOpBuiltInRegexp().builtInRegexpReplace)
		require.True(t, ok, info)

		// Suffix-relative INSTR at pos=2 on "a\rb" ("\rb") matches under m, not mu.
		ok, info = runCase([]FunctionTestInput{
			NewFunctionTestInput(str, []string{"a\rb", "a\rb"}, nil),
			NewFunctionTestInput(str, []string{"^b", "^b"}, nil),
			NewFunctionTestInput(i64, []int64{2, 2}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i8, []int8{0, 0}, nil),
			NewFunctionTestInput(str, []string{"m", "mu"}, nil),
		}, NewFunctionTestResult(i64, false, []int64{3, 0}, nil),
			newOpBuiltInRegexp().builtInRegexpInstr)
		require.True(t, ok, info)
	})

	// Extended regexp2 predicate fallback honors m (wide) vs mu (LF-only) and cache separation.
	t.Run("extended_regexp2_predicate_wide_multiline", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		for _, tc := range []struct {
			name, pat, subj, mode string
			want                  bool
		}{
			{"lookahead_cr_m", `(?=[\s\S])^b`, "a\rb", "m", true},
			{"lookahead_cr_mu", `(?=[\s\S])^b`, "a\rb", "mu", false},
			{"lookahead_cr_m_again", `(?=[\s\S])^b`, "a\rb", "m", true},
			{"lookahead_ls_m", `(?=[\s\S])^b`, "a\u2028b", "m", true},
			{"lookahead_ls_mu", `(?=[\s\S])^b`, "a\u2028b", "mu", false},
			{"lookahead_vt_m", `(?=[\s\S])^b`, "a\vb", "m", true},
			{"lookahead_vt_mu", `(?=[\s\S])^b`, "a\vb", "mu", false},
			{"lookahead_dollar_cr_m", `a$(?=[\s\S])`, "a\rb", "m", true},
			{"lookahead_dollar_cr_mu", `a$(?=[\s\S])`, "a\rb", "mu", false},
			{"lookahead_crlf_atomic_m", `(?=[\s\S])^\n`, "a\r\nb", "m", false},
			{"lookahead_scoped_off_m", `(?-m:^b)(?=[\s\S])`, "a\rb", "m", false},
			{"lookahead_charclass_caret", `[^a](?=b)`, "xb", "m", true},
			{"lookahead_quoted_caret", `\Q^\E(?=a)`, "^a", "m", true},
			{"lookahead_comment_and_escaped", `(?#comment)\^(?=a)`, "^a", "m", true},
		} {
			got, err := op.regMap.regularLike(tc.pat, tc.subj, tc.mode, false)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, got, tc.name)
		}
	})
}

func Test_BuiltIn_RegexpMatchTypeRawPatternValidationAndPrecedence(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()
	i8 := types.T_int8.ToType()
	boolType := types.T_bool.ToType()

	// 1. Empty pattern on all 3 new match_type arities MUST return MySQL 3685 illegal argument.
	for _, tc := range []struct {
		name       string
		fn         fEvalFn
		inputs     []FunctionTestInput
		resultType types.Type
		zeroVal    any
	}{
		{
			name: "instr_6_empty_pattern",
			fn:   newOpBuiltInRegexp().builtInRegexpInstr,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc"}, nil),
				NewFunctionTestInput(str, []string{""}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i8, []int8{0}, nil),
				NewFunctionTestInput(str, []string{"i"}, nil),
			},
			resultType: i64,
			zeroVal:    []int64{0},
		},
		{
			name: "substr_5_empty_pattern",
			fn:   newOpBuiltInRegexp().builtInRegexpSubstr,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc"}, nil),
				NewFunctionTestInput(str, []string{""}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(str, []string{"i"}, nil),
			},
			resultType: str,
			zeroVal:    []string{""},
		},
		{
			name: "replace_6_empty_pattern",
			fn:   newOpBuiltInRegexp().builtInRegexpReplace,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{"abc"}, nil),
				NewFunctionTestInput(str, []string{""}, nil),
				NewFunctionTestInput(str, []string{"X"}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{0}, nil),
				NewFunctionTestInput(str, []string{"i"}, nil),
			},
			resultType: str,
			zeroVal:    []string{""},
		},
		{
			name: "instr_6_empty_pattern_null_subject",
			fn:   newOpBuiltInRegexp().builtInRegexpInstr,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{""}, []bool{true}),
				NewFunctionTestInput(str, []string{""}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i8, []int8{0}, nil),
				NewFunctionTestInput(str, []string{"i"}, nil),
			},
			resultType: i64,
			zeroVal:    []int64{0},
		},
		{
			name: "substr_5_empty_pattern_null_subject",
			fn:   newOpBuiltInRegexp().builtInRegexpSubstr,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{""}, []bool{true}),
				NewFunctionTestInput(str, []string{""}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(str, []string{"i"}, nil),
			},
			resultType: str,
			zeroVal:    []string{""},
		},
		{
			name: "replace_6_empty_pattern_null_subject",
			fn:   newOpBuiltInRegexp().builtInRegexpReplace,
			inputs: []FunctionTestInput{
				NewFunctionTestInput(str, []string{""}, []bool{true}),
				NewFunctionTestInput(str, []string{""}, nil),
				NewFunctionTestInput(str, []string{"X"}, nil),
				NewFunctionTestInput(i64, []int64{1}, nil),
				NewFunctionTestInput(i64, []int64{0}, nil),
				NewFunctionTestInput(str, []string{"i"}, nil),
			},
			resultType: str,
			zeroVal:    []string{""},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tcc := NewFunctionTestCase(proc, tc.inputs, NewFunctionTestResult(tc.resultType, true, tc.zeroVal, nil), tc.fn)
			require.NoError(t, tcc.result.PreExtendAndReset(tcc.fnLength))
			_, err := tcc.DebugRun()
			tcc.Free()
			require.Error(t, err)
			var moErr *moerr.Error
			require.ErrorAs(t, err, &moErr)
			require.Equal(t, uint16(3685), moErr.MySQLCode())
		})
	}

	// 2. Non-NULL malformed pattern validated BEFORE nullable-result shortcuts.
	nullStr := NewFunctionTestInput(str, []string{""}, []bool{true})
	nullI64 := NewFunctionTestInput(i64, []int64{0}, []bool{true})
	nullI8 := NewFunctionTestInput(i8, []int8{0}, []bool{true})
	okStr := NewFunctionTestInput(str, []string{"abc"}, nil)
	badPat := NewFunctionTestInput(str, []string{"["}, nil)
	iFlag := NewFunctionTestInput(str, []string{"i"}, nil)
	oneI64 := NewFunctionTestInput(i64, []int64{1}, nil)
	zeroI64 := NewFunctionTestInput(i64, []int64{0}, nil)
	zeroI8 := NewFunctionTestInput(i8, []int8{0}, nil)

	for _, tc := range []struct {
		name       string
		fn         fEvalFn
		inputs     []FunctionTestInput
		resultType types.Type
		zeroVal    any
	}{
		{"instr_6_null_subject_bad_pat", newOpBuiltInRegexp().builtInRegexpInstr, []FunctionTestInput{nullStr, badPat, oneI64, oneI64, zeroI8, iFlag}, i64, []int64{0}},
		{"instr_6_null_pos_bad_pat", newOpBuiltInRegexp().builtInRegexpInstr, []FunctionTestInput{okStr, badPat, nullI64, oneI64, zeroI8, iFlag}, i64, []int64{0}},
		{"instr_6_null_occ_bad_pat", newOpBuiltInRegexp().builtInRegexpInstr, []FunctionTestInput{okStr, badPat, oneI64, nullI64, zeroI8, iFlag}, i64, []int64{0}},
		{"instr_6_null_opt_bad_pat", newOpBuiltInRegexp().builtInRegexpInstr, []FunctionTestInput{okStr, badPat, oneI64, oneI64, nullI8, iFlag}, i64, []int64{0}},
		{"substr_5_null_subject_bad_pat", newOpBuiltInRegexp().builtInRegexpSubstr, []FunctionTestInput{nullStr, badPat, oneI64, oneI64, iFlag}, str, []string{""}},
		{"substr_5_null_pos_bad_pat", newOpBuiltInRegexp().builtInRegexpSubstr, []FunctionTestInput{okStr, badPat, nullI64, oneI64, iFlag}, str, []string{""}},
		{"substr_5_null_occ_bad_pat", newOpBuiltInRegexp().builtInRegexpSubstr, []FunctionTestInput{okStr, badPat, oneI64, nullI64, iFlag}, str, []string{""}},
		{"replace_6_null_subject_bad_pat", newOpBuiltInRegexp().builtInRegexpReplace, []FunctionTestInput{nullStr, badPat, okStr, oneI64, zeroI64, iFlag}, str, []string{""}},
		{"replace_6_null_repl_bad_pat", newOpBuiltInRegexp().builtInRegexpReplace, []FunctionTestInput{okStr, badPat, nullStr, oneI64, zeroI64, iFlag}, str, []string{""}},
		{"replace_6_null_pos_bad_pat", newOpBuiltInRegexp().builtInRegexpReplace, []FunctionTestInput{okStr, badPat, okStr, nullI64, zeroI64, iFlag}, str, []string{""}},
		{"replace_6_null_occ_bad_pat", newOpBuiltInRegexp().builtInRegexpReplace, []FunctionTestInput{okStr, badPat, okStr, oneI64, nullI64, iFlag}, str, []string{""}},
		{"like_3_null_subject_bad_pat", newOpBuiltInRegexp().builtInRegexpLike, []FunctionTestInput{nullStr, badPat, iFlag}, boolType, []bool{false}},
		{"like_3_null_subject_empty_pat", newOpBuiltInRegexp().builtInRegexpLike, []FunctionTestInput{nullStr, NewFunctionTestInput(str, []string{""}, nil), iFlag}, boolType, []bool{false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewFunctionTestCase(proc, tc.inputs, NewFunctionTestResult(tc.resultType, true, tc.zeroVal, nil), tc.fn)
			ok, info := c.RunAndFree()
			require.True(t, ok, info)
		})
	}

	// 3. Controls: NULL pattern -> NULL, valid pattern + NULL subject -> NULL,
	// valid extended regexp2 pattern + NULL subject -> NULL, legacy SUBSTR empty pattern -> NULL.
	for _, tc := range []struct {
		name       string
		fn         fEvalFn
		inputs     []FunctionTestInput
		resultType types.Type
		zeroVal    any
	}{
		{"instr_6_null_pat", newOpBuiltInRegexp().builtInRegexpInstr, []FunctionTestInput{okStr, nullStr, oneI64, oneI64, zeroI8, iFlag}, i64, []int64{0}},
		{"instr_6_valid_pat_null_subj", newOpBuiltInRegexp().builtInRegexpInstr, []FunctionTestInput{nullStr, okStr, oneI64, oneI64, zeroI8, iFlag}, i64, []int64{0}},
		{"substr_5_null_pat", newOpBuiltInRegexp().builtInRegexpSubstr, []FunctionTestInput{okStr, nullStr, oneI64, oneI64, iFlag}, str, []string{""}},
		{"substr_5_valid_pat_null_subj", newOpBuiltInRegexp().builtInRegexpSubstr, []FunctionTestInput{nullStr, okStr, oneI64, oneI64, iFlag}, str, []string{""}},
		{"replace_6_null_pat", newOpBuiltInRegexp().builtInRegexpReplace, []FunctionTestInput{okStr, nullStr, okStr, oneI64, zeroI64, iFlag}, str, []string{""}},
		{"replace_6_valid_pat_null_subj", newOpBuiltInRegexp().builtInRegexpReplace, []FunctionTestInput{nullStr, okStr, okStr, oneI64, zeroI64, iFlag}, str, []string{""}},
		{"like_3_null_pat", newOpBuiltInRegexp().builtInRegexpLike, []FunctionTestInput{okStr, nullStr, iFlag}, boolType, []bool{false}},
		{"like_3_valid_extended_pat_null_subj", newOpBuiltInRegexp().builtInRegexpLike, []FunctionTestInput{nullStr, NewFunctionTestInput(str, []string{"a(?=b)"}, nil), iFlag}, boolType, []bool{false}},
		// Legacy 4.2-dev BVT controls: 2-arg and 4-arg REGEXP_SUBSTR with empty pattern stay NULL.
		{"legacy_substr_2_empty_pat_null", newOpBuiltInRegexp().builtInRegexpSubstr, []FunctionTestInput{okStr, NewFunctionTestInput(str, []string{""}, nil)}, str, []string{""}},
		{"legacy_substr_4_empty_pat_null", newOpBuiltInRegexp().builtInRegexpSubstr, []FunctionTestInput{okStr, NewFunctionTestInput(str, []string{""}, nil), oneI64, oneI64}, str, []string{""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewFunctionTestCase(proc, tc.inputs, NewFunctionTestResult(tc.resultType, false, tc.zeroVal, []bool{true}), tc.fn)
			ok, info := c.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

func Test_BuiltIn_RegexpR3CRLFExtendedAndPrecedence(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()
	i8 := types.T_int8.ToType()
	boolType := types.T_bool.ToType()

	// R2-F1a: #31125 CRLF candidate policy across all four SQL functions and extended regexp2.
	t.Run("r2_f1a_crlf_candidate_policy_all_four_functions", func(t *testing.T) {
		crlfXB := "a\r\nxb"
		crlfB := "a\r\nb"
		crlfLFXB := "a\r\n\nxb"

		// Exempt literal run ^\nx on a\r\nxb under 'm': LIKE=1, INSTR=3, SUBSTR="\nx", REPLACE="a\rZb".
		cLike := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{crlfB, crlfXB, crlfLFXB, crlfLFXB}, nil),
			NewFunctionTestInput(str, []string{`^\n`, `^\nx`, `^\n$\nx`, `^\n\nx`}, nil),
			NewFunctionTestInput(str, []string{"m", "m", "m", "m"}, nil),
		}, NewFunctionTestResult(boolType, false, []bool{false, true, false, true}, nil),
			newOpBuiltInRegexp().builtInRegexpLike)
		ok, info := cLike.RunAndFree()
		require.True(t, ok, info)

		cInstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{crlfB, crlfXB}, nil),
			NewFunctionTestInput(str, []string{`^\n`, `^\nx`}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i8, []int8{0, 0}, nil),
			NewFunctionTestInput(str, []string{"m", "m"}, nil),
		}, NewFunctionTestResult(i64, false, []int64{0, 3}, nil),
			newOpBuiltInRegexp().builtInRegexpInstr)
		ok, info = cInstr.RunAndFree()
		require.True(t, ok, info)

		cSubstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{crlfB, crlfXB}, nil),
			NewFunctionTestInput(str, []string{`^\n`, `^\nx`}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(str, []string{"m", "m"}, nil),
		}, NewFunctionTestResult(str, false, []string{"", "\nx"}, []bool{true, false}),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		ok, info = cSubstr.RunAndFree()
		require.True(t, ok, info)

		cReplace := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{crlfB, crlfXB}, nil),
			NewFunctionTestInput(str, []string{`^\n`, `^\nx`}, nil),
			NewFunctionTestInput(str, []string{"Z", "Z"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{0, 0}, nil),
			NewFunctionTestInput(str, []string{"m", "m"}, nil),
		}, NewFunctionTestResult(str, false, []string{crlfB, "a\rZb"}, nil),
			newOpBuiltInRegexp().builtInRegexpReplace)
		ok, info = cReplace.RunAndFree()
		require.True(t, ok, info)

		// Extended regexp2 fallback shares the exact same CRLF candidate policy.
		op := newOpBuiltInRegexp()
		for _, tc := range []struct {
			name, pat, subj, mode string
			want                  bool
		}{
			{"r2_sealed_single", `(?=[\s\S])^\n`, crlfB, "m", false},
			{"r2_exempt_run_m", `(?=[\s\S])^\nx`, crlfXB, "m", true},
			{"r2_exempt_run_mu", `(?=[\s\S])^\nx`, crlfXB, "mu", false},
			{"r2_assertion_sealed", `(?=[\s\S])^\n$\nx`, crlfLFXB, "m", false},
			{"r2_adjacent_run", `(?=[\s\S])^\n\nx`, crlfLFXB, "m", true},
			{"r2_alternation_interior", `(?=[\s\S])^\n|z`, crlfB, "m", true},
			{"r2_dollar_crlf_interior", `(?=[\s\S])\r$`, crlfB, "m", false},
		} {
			got, err := op.regMap.regularLike(tc.pat, tc.subj, tc.mode, false)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, got, tc.name)
		}
	})

	// R2-F1b: regexp2 free-spacing (?x) comments and nested POSIX/subtraction char classes.
	t.Run("r2_f1b_regexp2_x_comments_and_nested_char_classes", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		for _, tc := range []struct {
			name, pat, subj, mode string
			want                  bool
		}{
			{"x_comment_hides_neg_m_wide", "(?x)(?=b)# (?-m)\n^b", "a\rb", "m", true},
			{"x_comment_hides_neg_m_unix", "(?x)(?=b)# (?-m)\n^b", "a\rb", "mu", false},
			{"x_comment_trailing_no_lf", "(?x)(?=b)^b # trailing comment", "a\rb", "m", true},
			{"x_scoped_comment_hides_neg_m", "(?x:(?=b)# (?-m)\n^b)", "a\rb", "m", true},
			{"x_scoped_comment_restores_off", "(?x:# (?-m)\n)(?=b)#^b", "a\rb", "m", false},
			{"x_disabled_hash_literal", "(?x)(?-x)(?=b)#^b", "a\rb", "m", false},
			{"x_escaped_hash_not_comment", "(?x)\\#(?=b)^b", "a\rb", "m", false},
			{"posix_alpha_plus_dollar_m", `[[:alpha:]$](?=z)`, "$z", "m", true},
			{"posix_alpha_plus_dollar_mu", `[[:alpha:]$](?=z)`, "$z", "mu", true},
			{"posix_digit_plus_caret_dollar", `[[:digit:]^$](?=z)`, "^z", "m", true},
			{"posix_negated_excludes_dollar", `[^[:alpha:]$](?=z)`, "$z", "m", false},
			{"posix_negated_matches_digit", `[^[:alpha:]$](?=z)`, "1z", "m", true},
			{"charclass_leading_close_bracket", `[]a$](?=z)`, "$z", "m", true},
			{"charclass_subtraction_preserves_dollar", `[!-~-[a-z]](?=z)`, "$z", "m", true},
		} {
			got, err := op.regMap.regularLike(tc.pat, tc.subj, tc.mode, false)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, got, tc.name)
		}
	})

	// R2-F2: 5-arg REGEXP_SUBSTR compiles/validates pattern BEFORE pos/occurrence range checks;
	// legacy 4-arg arity preserves existing 4.2-dev range-first precedence.
	t.Run("r2_f2_substr_5arg_pattern_before_range_precedence", func(t *testing.T) {
		runSubstr := func(vecs []*vector.Vector) error {
			res := vector.NewFunctionResultWrapper(str, proc.Mp())
			defer res.Free()
			require.NoError(t, res.PreExtendAndReset(1))
			return newOpBuiltInRegexp().builtInRegexpSubstr(vecs, res, proc, 1, nil)
		}
		mkStr := func(val string, isNull bool) *vector.Vector {
			v := vector.NewVec(str)
			require.NoError(t, vector.AppendBytes(v, []byte(val), isNull, proc.Mp()))
			t.Cleanup(func() { v.Free(proc.Mp()) })
			return v
		}
		mkI64 := func(val int64) *vector.Vector {
			v := vector.NewVec(i64)
			require.NoError(t, vector.AppendFixed(v, val, false, proc.Mp()))
			t.Cleanup(func() { v.Free(proc.Mp()) })
			return v
		}

		// 5-arg malformed pattern + bad pos -> unmatched bracket error (NOT Index out of bounds).
		err := runSubstr([]*vector.Vector{mkStr("abc", false), mkStr("[", false), mkI64(0), mkI64(1), mkStr("i", false)})
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing closing ]")
		require.NotContains(t, err.Error(), "Incorrect parameters")

		// 5-arg malformed pattern + bad occurrence -> unmatched bracket error (NOT Index out of bounds).
		err = runSubstr([]*vector.Vector{mkStr("abc", false), mkStr("[", false), mkI64(1), mkI64(0), mkStr("i", false)})
		require.Error(t, err)
		require.Contains(t, err.Error(), "missing closing ]")
		require.NotContains(t, err.Error(), "Incorrect parameters")

		// A bad position errors, while occurrence zero selects the first match.
		err = runSubstr([]*vector.Vector{mkStr("abc", false), mkStr("abc", false), mkI64(0), mkI64(1), mkStr("i", false)})
		require.Error(t, err)
		require.EqualError(t, err, "Incorrect parameters in the call to native function 'regexp_substr'")

		err = runSubstr([]*vector.Vector{mkStr("abc", false), mkStr("abc", false), mkI64(1), mkI64(0), mkStr("i", false)})
		require.NoError(t, err)

		// Legacy 4-arg control: invalid pos still precedes pattern compile.
		err = runSubstr([]*vector.Vector{mkStr("abc", false), mkStr("[", false), mkI64(0), mkI64(1)})
		require.Error(t, err)
		require.EqualError(t, err, "Incorrect parameters in the call to native function 'regexp_substr'")

		// 5-arg NULL match_type masks malformed pattern and invalid pos -> NULL, no error.
		err = runSubstr([]*vector.Vector{mkStr("abc", false), mkStr("[", false), mkI64(0), mkI64(1), mkStr("", true)})
		require.NoError(t, err)
	})

	// R2-F3: bounded extended regexp2 raw & generated pattern admission with zero cache publication.
	t.Run("r2_f3_extended_pattern_admission_bound", func(t *testing.T) {
		const maxBytes = 1 << 20

		// 1. Raw pattern over 1 MiB rejected before compile with 0 cache publication.
		opRaw := newOpBuiltInRegexp()
		rawOver := "(?=a)" + strings.Repeat("a", maxBytes-4)
		_, err := opRaw.regMap.regularLike(rawOver, "a", "c", false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, opRaw.regMap.extended)

		// 2. Multi-caret anchor rewrite expansion from a tiny 21 KiB raw pattern rejected before allocation.
		opAmp := newOpBuiltInRegexp()
		ampPat := "(?=a)a" + strings.Repeat("^", 21000)
		_, err = opAmp.regMap.regularLike(ampPat, "a", "m", false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, opAmp.regMap.extended)

		// 3. Exact 1-byte anchor expansion boundary (not-initial caret -> no CRLF guard prefix).
		// Expanded bytes = len("(?m)") [4] + len("(?=a)") [5] + pad + len(wideCaret) [52] = pad + 61.
		opAnchor := newOpBuiltInRegexp()
		anchorOver := "(?=a)" + strings.Repeat("a", maxBytes-60) + "^"
		_, err = opAnchor.regMap.regularLike(anchorOver, "a", "m", false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, opAnchor.regMap.extended)

		anchorAt := "(?=a)" + strings.Repeat("a", maxBytes-61) + "^"
		matched, err := opAnchor.regMap.regularLike(anchorAt, "a", "m", false)
		require.NoError(t, err)
		require.False(t, matched)
		require.Len(t, opAnchor.regMap.extended, 1)

		// 4. Exact quote-translation expansion boundary: raw < 1 MiB, escaped > 1 MiB.
		// Expanded bytes = len("(?=a)") [5] + 2*dots.
		opQuote := newOpBuiltInRegexp()
		dotsAt := (maxBytes - 5) / 2
		quoteOver := `(?=a)\Q` + strings.Repeat(".", dotsAt+1) + `\E`
		_, err = opQuote.regMap.regularLike(quoteOver, "a", "c", false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds the maximum supported size")
		require.Empty(t, opQuote.regMap.extended)

		quoteAt := `(?=a)\Q` + strings.Repeat(".", dotsAt) + `\E`
		matched, err = opQuote.regMap.regularLike(quoteAt, "a", "c", false)
		require.NoError(t, err)
		require.False(t, matched)
		require.Len(t, opQuote.regMap.extended, 1)

		// 5. Legacy regular RE2 path stays unconstrained by the regexp2 fallback budget.
		opRE2 := newOpBuiltInRegexp()
		re2Large := strings.Repeat("a", maxBytes+16)
		matched, err = opRE2.regMap.regularLike(re2Large, "a", "c", false)
		require.NoError(t, err)
		require.False(t, matched)
	})

	// Low #1: retained regexp2 compiled source must not alias a mutable zero-copy vector buffer.
	t.Run("low1_regexp2_retained_pattern_ownership", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		buf := []byte("a(?=b)")
		aliased := functionUtil.QuickBytesToStr(buf)
		matched, err := op.regMap.regularLike(aliased, "ab", "c", false)
		require.NoError(t, err)
		require.True(t, matched)
		require.Len(t, op.regMap.extended, 1)

		// Mutate the backing vector bytes in place after compilation and caching.
		copy(buf, "XXXXXX")
		for key, compiled := range op.regMap.extended {
			require.Equal(t, "a(?=b)", key.pattern)
			require.Equal(t, "a(?=b)", compiled.String())
		}
	})
}

func Test_BuiltIn_RegexpR4ClassifierParityAndEscapes(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()
	i8 := types.T_int8.ToType()
	boolType := types.T_bool.ToType()

	// R3-F1a: exact #31125 classifier parity (C1 singleton class, E2 complemented singleton,
	// X1 \v seal, V1 plus vs V2 counted open interval, B1/B3 backrefs, named group prologue).
	t.Run("r3_f1a_c1_singleton_class_all_four_functions", func(t *testing.T) {
		crlfXB := "a\r\nxb"
		c1Pat := `^[\n]x`

		cLike := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{crlfXB, crlfXB}, nil),
			NewFunctionTestInput(str, []string{c1Pat, c1Pat}, nil),
			NewFunctionTestInput(str, []string{"m", "mu"}, nil),
		}, NewFunctionTestResult(boolType, false, []bool{true, false}, nil),
			newOpBuiltInRegexp().builtInRegexpLike)
		ok, info := cLike.RunAndFree()
		require.True(t, ok, info)

		cInstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{crlfXB, crlfXB}, nil),
			NewFunctionTestInput(str, []string{c1Pat, c1Pat}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i8, []int8{0, 0}, nil),
			NewFunctionTestInput(str, []string{"m", "mu"}, nil),
		}, NewFunctionTestResult(i64, false, []int64{3, 0}, nil),
			newOpBuiltInRegexp().builtInRegexpInstr)
		ok, info = cInstr.RunAndFree()
		require.True(t, ok, info)

		cSubstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{crlfXB, crlfXB}, nil),
			NewFunctionTestInput(str, []string{c1Pat, c1Pat}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(str, []string{"m", "mu"}, nil),
		}, NewFunctionTestResult(str, false, []string{"\nx", ""}, []bool{false, true}),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		ok, info = cSubstr.RunAndFree()
		require.True(t, ok, info)

		cReplace := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(str, []string{crlfXB, crlfXB}, nil),
			NewFunctionTestInput(str, []string{c1Pat, c1Pat}, nil),
			NewFunctionTestInput(str, []string{"Z", "Z"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1}, nil),
			NewFunctionTestInput(i64, []int64{0, 0}, nil),
			NewFunctionTestInput(str, []string{"m", "mu"}, nil),
		}, NewFunctionTestResult(str, false, []string{"a\rZb", crlfXB}, nil),
			newOpBuiltInRegexp().builtInRegexpReplace)
		ok, info = cReplace.RunAndFree()
		require.True(t, ok, info)
	})

	t.Run("r3_f1a_descriptor_rows_re2_and_extended", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		for _, tc := range []struct {
			name, pat, subj, mode string
			want                  bool
		}{
			{"e2_complemented_singleton_m", `^[^\x00-\t\x0b-\x{10ffff}]x`, "a\r\nxb", "m", true},
			{"e2_complemented_singleton_mu", `^[^\x00-\t\x0b-\x{10ffff}]x`, "a\r\nxb", "mu", false},
			{"x1_backslash_v_sealed", `^\n\v`, "a\r\n\vb", "m", false},
			{"v1_plus_masked", `(?:^\n)+`, "a\r\nb", "m", false},
			{"v2_counted_open_interval_unmasked", `(?:^\n){1,}`, "a\r\nb", "m", true},
			{"b3_named_backref_seals_lf", `(?=(?<e>))^\n\k<e>x`, "a\r\nxb", "m", false},
			{"b3_named_backref_mu", `(?=(?<e>))^\n\k<e>x`, "a\r\nxb", "mu", false},
			{"b1_numbered_backref_seals_lf", `(?=())^\n\1x`, "a\r\nxb", "m", false},
			{"r2_c1_singleton_class_m", `(?=[\s\S])^[\n]x`, "a\r\nxb", "m", true},
			{"r2_c1_singleton_class_mu", `(?=[\s\S])^[\n]x`, "a\r\nxb", "mu", false},
			{"named_group_prologue_seals", `(?<g>^\n)x(?=b)`, "a\r\nxb", "m", false},
		} {
			got, err := op.regMap.regularLike(tc.pat, tc.subj, tc.mode, false)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, got, tc.name)
		}
	})

	// R3-F1b: escape token scanning matches pinned dlclark/regexp2 outside and inside classes.
	t.Run("r3_f1b_escape_token_scanning_outside_and_inside_classes", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		for _, tc := range []struct {
			name, pat, subj, mode string
			want                  bool
		}{
			{"literal_backslash_U_outside_class_m", `(?=U)\U\r^b1234`, "U\rb1234", "m", true},
			{"literal_backslash_U_outside_class_mu", `(?=U)\U\r^b1234`, "U\rb1234", "mu", false},
			{"literal_backslash_U_inside_class_m", `[\U]\r^b(?=1)1234`, "U\rb1234", "m", true},
			{"literal_backslash_U_inside_class_mu", `[\U]\r^b(?=1)1234`, "U\rb1234", "mu", false},
			{"literal_backslash_U_eight_hex_outside_m", `(?=U)\U00000041\r^b`, "U00000041\rb", "m", true},
			{"literal_backslash_U_eight_hex_outside_mu", `(?=U)\U00000041\r^b`, "U00000041\rb", "mu", false},
			{"hex2_before_caret_m", `(?=a)a\x0D^b`, "a\rb", "m", true},
			{"hex2_before_caret_mu", `(?=a)a\x0D^b`, "a\rb", "mu", false},
			{"hex_brace_before_caret_m", `(?=a)a\x{0D}^b`, "a\rb", "m", true},
			{"unicode4_before_caret_m", `(?=a)a\u000D^b`, "a\rb", "m", true},
			{"control_M_before_caret_m", `(?=a)a\cM^b`, "a\rb", "m", true},
			{"control_caret_not_rewritten_m", `(?=a)a\c^`, "a\x1e", "m", true},
			{"prop_single_letter_before_caret_m", `(?=a)\pL\r^b`, "a\rb", "m", true},
			{"prop_braced_before_caret_m", `(?=a)\p{Ll}\r^b`, "a\rb", "m", true},
			{"named_backref_outside_class_m", `(?=a)(?<g>a)\k<g>\r^b`, "aa\rb", "m", true},
			{"backslash_k_inside_class_does_not_eat_close_m", `[\k<a]\r^b(?=1)`, "k\rb1", "m", true},
			{"backslash_k_inside_class_does_not_eat_close_mu", `[\k<a]\r^b(?=1)`, "k\rb1", "mu", false},
			{"octal_before_caret_m", `(?=a)a\015^b`, "a\rb", "m", true},
		} {
			got, err := op.regMap.regularLike(tc.pat, tc.subj, tc.mode, false)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, got, tc.name)
		}
	})

	// R4-F1b: regexp2 character-class boundaries match pinned dlclark/regexp2@v1.10.0
	// (only [:name:] / [:^name:] is POSIX, never [. or [=; unclosed [:name backtracks).
	t.Run("r4_f1b_regexp2_char_class_boundary_parity", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		for _, tc := range []struct {
			name, pat, subj, mode string
			want                  bool
		}{
			{"literal_bracket_dot_m", `[[.]\r^b(?=1)`, ".\rb1", "m", true},
			{"literal_bracket_dot_mu", `[[.]\r^b(?=1)`, ".\rb1", "mu", false},
			{"literal_bracket_eq_m", `[[=]\r^b(?=1)`, "=\rb1", "m", true},
			{"literal_bracket_eq_mu", `[[=]\r^b(?=1)`, "=\rb1", "mu", false},
			{"unclosed_valid_posix_backtracks_m", `[[:alpha]\r^b(?=1)`, ":\rb1", "m", true},
			{"unclosed_valid_posix_backtracks_mu", `[[:alpha]\r^b(?=1)`, ":\rb1", "mu", false},
			{"posix_alpha_dollar_control_m", `[[:alpha:]$](?=z)`, "$z", "m", true},
			{"posix_negated_digit_dollar_m", `[[:^digit:]$](?=z)`, "$z", "m", true},
			{"subtraction_after_range_m", `[a-z-[b]]\r^b(?=1)`, "a\rb1", "m", true},
			{"subtraction_after_range_mu", `[a-z-[b]]\r^b(?=1)`, "a\rb1", "mu", false},
			{"subtraction_after_single_m", `[a-[b]]\r^b(?=1)`, "a\rb1", "m", true},
			{"subtraction_after_single_mu", `[a-[b]]\r^b(?=1)`, "a\rb1", "mu", false},
			{"subtraction_after_shorthand_m", `[\d-[0]]\r^b(?=1)`, "5\rb1", "m", true},
			{"hex_escape_range_m", `[\x61-\x7a]\r^b(?=1)`, "c\rb1", "m", true},
			{"escaped_dash_literal_m", `[a-z\-]\r^b(?=1)`, "-\rb1", "m", true},
		} {
			got, err := op.regMap.regularLike(tc.pat, tc.subj, tc.mode, false)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, got, tc.name)
		}
		// Unknown POSIX name [[:foo] is rejected by pinned regexp2@v1.10.0 (ErrInvalidCharRange).
		_, err := op.regMap.regularLike(`[[:foo]\r^b(?=1)`, ":\rb1", "m", false)
		require.Error(t, err)
	})

	// R5-F1: regexp2CharClassEnd must advance by full UTF-8 rune width for ordinary
	// atoms and range endpoints so multibyte endpoints do not mis-trigger ranges/subtraction.
	t.Run("r5_f1_utf8_char_class_rune_stepping", func(t *testing.T) {
		op := newOpBuiltInRegexp()
		for _, tc := range []struct {
			name, pat, subj, mode string
			want                  bool
		}{
			{"utf8_range_end_sub_cr_m", `[a-é--[]^]]\r^b(?=1)`, "a\rb1", "m", true},
			{"utf8_range_end_sub_cr_mu", `[a-é--[]^]]\r^b(?=1)`, "a\rb1", "mu", false},
			{"utf8_range_end_sub_dash_member_m", `[a-é--[]^]]\r^b(?=1)`, "-\rb1", "m", true},
			{"utf8_range_end_sub_dash_member_mu", `[a-é--[]^]]\r^b(?=1)`, "-\rb1", "mu", false},
			{"utf8_range_end_sub_lf_m", `[a-é--[]^]]\n^b(?=1)`, "a\nb1", "m", true},
			{"utf8_range_end_sub_lf_mu", `[a-é--[]^]]\n^b(?=1)`, "a\nb1", "mu", true},
			{"utf8_both_endpoints_sub_m", `[é-ÿ--[]^]]\r^b(?=1)`, "é\rb1", "m", true},
			{"utf8_both_endpoints_sub_mu", `[é-ÿ--[]^]]\r^b(?=1)`, "é\rb1", "mu", false},
			{"utf8_range_end_single_dash_sub_m", `[a-é-[b]]\r^b(?=1)`, "a\rb1", "m", true},
			{"utf8_range_end_single_dash_sub_mu", `[a-é-[b]]\r^b(?=1)`, "a\rb1", "mu", false},
			{"utf8_range_end_single_dash_bracket_sub_m", `[a-é-[]^]]\r^b(?=1)`, "a\rb1", "m", true},
			{"utf8_range_end_single_dash_bracket_sub_mu", `[a-é-[]^]]\r^b(?=1)`, "a\rb1", "mu", false},
			{"utf8_escaped_endpoint_sub_m", `[a-\u00e9--[]^]]\r^b(?=1)`, "a\rb1", "m", true},
			{"utf8_escaped_endpoint_sub_mu", `[a-\u00e9--[]^]]\r^b(?=1)`, "a\rb1", "mu", false},
			{"utf8_leading_rbracket_sub_excludes_rbracket_m", `[A-é--[]^]]\r^b(?=1)`, "]\rb1", "m", false},
			{"utf8_leading_rbracket_sub_excludes_caret_m", `[A-é--[]^]]\r^b(?=1)`, "^\rb1", "m", false},
			{"utf8_leading_rbracket_sub_keeps_A_m", `[A-é--[]^]]\r^b(?=1)`, "A\rb1", "m", true},
			{"utf8_leading_rbracket_sub_keeps_A_mu", `[A-é--[]^]]\r^b(?=1)`, "A\rb1", "mu", false},
			{"utf8_posix_plus_sub_control_m", `[[:alpha:]é-[b]]\r^b(?=1)`, "é\rb1", "m", true},
			{"utf8_escaped_dash_shorthand_control_m", `[\dé\-]\r^b(?=1)`, "é\rb1", "m", true},
		} {
			got, err := op.regMap.regularLike(tc.pat, tc.subj, tc.mode, false)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, got, tc.name)
		}
	})
}

func Test_BuiltIn_RegexpMatchTypeSubjectCollationDefault(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	str := types.T_varchar.ToType()
	i64 := types.T_int64.ToType()
	i8 := types.T_int8.ToType()
	boolType := types.T_bool.ToType()

	type flagCase struct {
		name    string
		charset uint8
		flags   string
		wantCI  bool
	}
	for _, tc := range []flagCase{
		// Nonbinary utf8mb4_general_ci keeps CI unless explicitly overridden by c / rightmost c.
		{"general_ci_u", types.CharsetUTF8, "u", true},
		{"general_ci_m", types.CharsetUTF8, "m", true},
		{"general_ci_n", types.CharsetUTF8, "n", true},
		{"general_ci_mu", types.CharsetUTF8, "mu", true},
		{"general_ci_empty", types.CharsetUTF8, "", true},
		{"general_ci_i", types.CharsetUTF8, "i", true},
		{"general_ci_ci", types.CharsetUTF8, "ci", true},
		{"general_ci_iu", types.CharsetUTF8, "iu", true},
		{"general_ci_c", types.CharsetUTF8, "c", false},
		{"general_ci_ic", types.CharsetUTF8, "ic", false},
		{"general_ci_cu", types.CharsetUTF8, "cu", false},
		// Case-sensitive controls: utf8mb4_bin, binary, and legacy unset charset.
		{"utf8mb4_bin_u", types.CharsetUTF8MB4Bin, "u", false},
		{"utf8mb4_bin_m", types.CharsetUTF8MB4Bin, "m", false},
		{"utf8mb4_bin_n", types.CharsetUTF8MB4Bin, "n", false},
		{"utf8mb4_bin_empty", types.CharsetUTF8MB4Bin, "", false},
		{"utf8mb4_bin_c", types.CharsetUTF8MB4Bin, "c", false},
		{"utf8mb4_bin_ic", types.CharsetUTF8MB4Bin, "ic", false},
		{"utf8mb4_bin_i", types.CharsetUTF8MB4Bin, "i", true},
		{"utf8mb4_bin_ci", types.CharsetUTF8MB4Bin, "ci", true},
		{"utf8mb4_bin_iu", types.CharsetUTF8MB4Bin, "iu", true},
		{"binary_u", types.CharsetBinary, "u", false},
		{"binary_i", types.CharsetBinary, "i", true},
		{"legacy_unset_u", 0, "u", false},
		{"legacy_unset_i", 0, "i", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subjType := str
			subjType.Charset = tc.charset

			wantInstr := int64(5)
			wantSubstr := "abc"
			wantReplace := "Abc X"
			wantLikeAbc := false
			if tc.wantCI {
				wantInstr = 1
				wantSubstr = "Abc"
				wantReplace = "X X"
				wantLikeAbc = true
			}

			cInstr := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(subjType, []string{"Abc abc"}, nil),
				NewFunctionTestConstInput(str, []string{"abc"}, nil),
				NewFunctionTestConstInput(i64, []int64{1}, nil),
				NewFunctionTestConstInput(i64, []int64{1}, nil),
				NewFunctionTestConstInput(i8, []int8{0}, nil),
				NewFunctionTestConstInput(str, []string{tc.flags}, nil),
			}, NewFunctionTestResult(i64, false, []int64{wantInstr}, nil),
				newOpBuiltInRegexp().builtInRegexpInstr)
			ok, info := cInstr.RunAndFree()
			require.True(t, ok, "instr: %s", info)

			cSubstr := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(subjType, []string{"Abc abc"}, nil),
				NewFunctionTestConstInput(str, []string{"abc"}, nil),
				NewFunctionTestConstInput(i64, []int64{1}, nil),
				NewFunctionTestConstInput(i64, []int64{1}, nil),
				NewFunctionTestConstInput(str, []string{tc.flags}, nil),
			}, NewFunctionTestResult(str, false, []string{wantSubstr}, nil),
				newOpBuiltInRegexp().builtInRegexpSubstr)
			ok, info = cSubstr.RunAndFree()
			require.True(t, ok, "substr: %s", info)

			cReplace := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(subjType, []string{"Abc abc"}, nil),
				NewFunctionTestConstInput(str, []string{"abc"}, nil),
				NewFunctionTestConstInput(str, []string{"X"}, nil),
				NewFunctionTestConstInput(i64, []int64{1}, nil),
				NewFunctionTestConstInput(i64, []int64{0}, nil),
				NewFunctionTestConstInput(str, []string{tc.flags}, nil),
			}, NewFunctionTestResult(str, false, []string{wantReplace}, nil),
				newOpBuiltInRegexp().builtInRegexpReplace)
			ok, info = cReplace.RunAndFree()
			require.True(t, ok, "replace: %s", info)

			// Test flag precedence with compatible operand domains. Mixed
			// binary/text operands fail before flag processing (3995).
			patternType := str
			if tc.charset == types.CharsetBinary {
				patternType.Charset = types.CharsetBinary
			}
			cLike := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(subjType, []string{"Abc"}, nil),
				NewFunctionTestConstInput(patternType, []string{"abc"}, nil),
				NewFunctionTestConstInput(str, []string{tc.flags}, nil),
			}, NewFunctionTestResult(boolType, false, []bool{wantLikeAbc}, nil),
				newOpBuiltInRegexp().builtInRegexpLike)
			ok, info = cLike.RunAndFree()
			require.True(t, ok, "like: %s", info)
		})
	}

	// Non-const per-row match_type batch on a utf8mb4_general_ci subject.
	t.Run("general_ci_non_const_match_type_batch", func(t *testing.T) {
		ciType := str
		ciType.Charset = types.CharsetUTF8
		subjs := []string{"Abc abc", "Abc abc", "Abc abc", "Abc abc", "Abc abc", "Abc abc", "Abc abc"}
		pats := []string{"abc", "abc", "abc", "abc", "abc", "abc", "abc"}
		repls := []string{"X", "X", "X", "X", "X", "X", "X"}
		pos1 := []int64{1, 1, 1, 1, 1, 1, 1}
		occ1 := []int64{1, 1, 1, 1, 1, 1, 1}
		occ0 := []int64{0, 0, 0, 0, 0, 0, 0}
		opt0 := []int8{0, 0, 0, 0, 0, 0, 0}
		flags := []string{"u", "c", "ic", "ci", "m", "n", ""}

		cInstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, subjs, nil),
			NewFunctionTestInput(str, pats, nil),
			NewFunctionTestInput(i64, pos1, nil),
			NewFunctionTestInput(i64, occ1, nil),
			NewFunctionTestInput(i8, opt0, nil),
			NewFunctionTestInput(str, flags, nil),
		}, NewFunctionTestResult(i64, false, []int64{1, 5, 5, 1, 1, 1, 1}, nil),
			newOpBuiltInRegexp().builtInRegexpInstr)
		ok, info := cInstr.RunAndFree()
		require.True(t, ok, info)

		cSubstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, subjs, nil),
			NewFunctionTestInput(str, pats, nil),
			NewFunctionTestInput(i64, pos1, nil),
			NewFunctionTestInput(i64, occ1, nil),
			NewFunctionTestInput(str, flags, nil),
		}, NewFunctionTestResult(str, false, []string{"Abc", "abc", "abc", "Abc", "Abc", "Abc", "Abc"}, nil),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		ok, info = cSubstr.RunAndFree()
		require.True(t, ok, info)

		cReplace := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, subjs, nil),
			NewFunctionTestInput(str, pats, nil),
			NewFunctionTestInput(str, repls, nil),
			NewFunctionTestInput(i64, pos1, nil),
			NewFunctionTestInput(i64, occ0, nil),
			NewFunctionTestInput(str, flags, nil),
		}, NewFunctionTestResult(str, false, []string{"X X", "Abc X", "Abc X", "X X", "X X", "X X", "X X"}, nil),
			newOpBuiltInRegexp().builtInRegexpReplace)
		ok, info = cReplace.RunAndFree()
		require.True(t, ok, info)
	})

	// Binary flags on subject or pattern override general_ci -> case-sensitive;
	// binary flags on replacement or match_type do NOT alter subject/pattern collation.
	t.Run("binary_subject_or_pattern_controls_only", func(t *testing.T) {
		ciType := str
		ciType.Charset = types.CharsetUTF8

		for _, tc := range []struct {
			name        string
			mutator     func(vecs []*vector.Vector)
			wantInstr   int64
			wantSubstr  string
			wantReplace string
		}{
			{
				name:        "binary_subject",
				mutator:     func(vecs []*vector.Vector) { vecs[0].SetIsBin(true) },
				wantInstr:   5,
				wantSubstr:  "abc",
				wantReplace: "Abc X",
			},
			{
				name:        "binary_pattern",
				mutator:     func(vecs []*vector.Vector) { vecs[1].SetIsBin(true) },
				wantInstr:   5,
				wantSubstr:  "abc",
				wantReplace: "Abc X",
			},
			{
				name:        "prepare_binary_pattern",
				mutator:     func(vecs []*vector.Vector) { vecs[1].SetPrepareParamKind(vector.PrepareParamBinaryString) },
				wantInstr:   5,
				wantSubstr:  "abc",
				wantReplace: "Abc X",
			},
			{
				name: "charset_binary_pattern_without_isbin",
				mutator: func(vecs []*vector.Vector) {
					t := *vecs[1].GetType()
					t.Charset = types.CharsetBinary
					vecs[1].SetType(t)
				},
				wantInstr:   5,
				wantSubstr:  "abc",
				wantReplace: "Abc X",
			},
			{
				name: "binary_non_operand_args_do_not_disable_ci",
				mutator: func(vecs []*vector.Vector) {
					mtType := *vecs[len(vecs)-1].GetType()
					mtType.Charset = types.CharsetBinary
					vecs[len(vecs)-1].SetType(mtType)
					vecs[len(vecs)-1].SetIsBin(true)
					if len(vecs) == 6 && vecs[2].GetType().Oid == types.T_varchar {
						replType := *vecs[2].GetType()
						replType.Charset = types.CharsetBinary
						vecs[2].SetType(replType)
						vecs[2].SetIsBin(true)
					}
				},
				wantInstr:   1,
				wantSubstr:  "Abc",
				wantReplace: "X X",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mkStr := func(typ types.Type, val string) *vector.Vector {
					v := vector.NewVec(typ)
					require.NoError(t, vector.AppendBytes(v, []byte(val), false, proc.Mp()))
					t.Cleanup(func() { v.Free(proc.Mp()) })
					return v
				}
				mkI64 := func(val int64) *vector.Vector {
					v := vector.NewVec(i64)
					require.NoError(t, vector.AppendFixed(v, val, false, proc.Mp()))
					t.Cleanup(func() { v.Free(proc.Mp()) })
					return v
				}
				mkI8 := func(val int8) *vector.Vector {
					v := vector.NewVec(i8)
					require.NoError(t, vector.AppendFixed(v, val, false, proc.Mp()))
					t.Cleanup(func() { v.Free(proc.Mp()) })
					return v
				}

				instrVecs := []*vector.Vector{mkStr(ciType, "Abc abc"), mkStr(str, "abc"), mkI64(1), mkI64(1), mkI8(0), mkStr(str, "u")}
				tc.mutator(instrVecs)
				resI := vector.NewFunctionResultWrapper(i64, proc.Mp())
				defer resI.Free()
				require.NoError(t, resI.PreExtendAndReset(1))
				require.NoError(t, newOpBuiltInRegexp().builtInRegexpInstr(instrVecs, resI, proc, 1, nil))
				require.Equal(t, tc.wantInstr, vector.MustFixedColNoTypeCheck[int64](resI.GetResultVector())[0])

				substrVecs := []*vector.Vector{mkStr(ciType, "Abc abc"), mkStr(str, "abc"), mkI64(1), mkI64(1), mkStr(str, "u")}
				tc.mutator(substrVecs)
				resS := vector.NewFunctionResultWrapper(str, proc.Mp())
				defer resS.Free()
				require.NoError(t, resS.PreExtendAndReset(1))
				require.NoError(t, newOpBuiltInRegexp().builtInRegexpSubstr(substrVecs, resS, proc, 1, nil))
				require.Equal(t, tc.wantSubstr, resS.GetResultVector().GetStringAt(0))

				replaceVecs := []*vector.Vector{mkStr(ciType, "Abc abc"), mkStr(str, "abc"), mkStr(str, "X"), mkI64(1), mkI64(0), mkStr(str, "u")}
				tc.mutator(replaceVecs)
				resR := vector.NewFunctionResultWrapper(str, proc.Mp())
				defer resR.Free()
				require.NoError(t, resR.PreExtendAndReset(1))
				require.NoError(t, newOpBuiltInRegexp().builtInRegexpReplace(replaceVecs, resR, proc, 1, nil))
				require.Equal(t, tc.wantReplace, resR.GetResultVector().GetStringAt(0))
			})
		}
	})

	// Multiline m (wide CR) vs mu (LF-only) combined with utf8mb4_general_ci default.
	t.Run("general_ci_multiline_m_vs_mu", func(t *testing.T) {
		ciType := str
		ciType.Charset = types.CharsetUTF8

		cInstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, []string{"a\rB", "a\rB", "a\nB"}, nil),
			NewFunctionTestInput(str, []string{"^b", "^b", "^b"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 1}, nil),
			NewFunctionTestInput(i8, []int8{0, 0, 0}, nil),
			NewFunctionTestInput(str, []string{"m", "mu", "mu"}, nil),
		}, NewFunctionTestResult(i64, false, []int64{3, 0, 3}, nil),
			newOpBuiltInRegexp().builtInRegexpInstr)
		ok, info := cInstr.RunAndFree()
		require.True(t, ok, info)

		cSubstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, []string{"a\rB", "a\rB", "a\nB"}, nil),
			NewFunctionTestInput(str, []string{"^b", "^b", "^b"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 1}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 1}, nil),
			NewFunctionTestInput(str, []string{"m", "mu", "mu"}, nil),
		}, NewFunctionTestResult(str, false, []string{"B", "", "B"}, []bool{false, true, false}),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		ok, info = cSubstr.RunAndFree()
		require.True(t, ok, info)

		cReplace := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, []string{"a\rB", "a\rB", "a\nB"}, nil),
			NewFunctionTestInput(str, []string{"^b", "^b", "^b"}, nil),
			NewFunctionTestInput(str, []string{"X", "X", "X"}, nil),
			NewFunctionTestInput(i64, []int64{1, 1, 1}, nil),
			NewFunctionTestInput(i64, []int64{0, 0, 0}, nil),
			NewFunctionTestInput(str, []string{"m", "mu", "mu"}, nil),
		}, NewFunctionTestResult(str, false, []string{"a\rX", "a\rB", "a\nX"}, nil),
			newOpBuiltInRegexp().builtInRegexpReplace)
		ok, info = cReplace.RunAndFree()
		require.True(t, ok, info)
	})

	// Legacy arities without match_type keep historical case-sensitive semantics.
	t.Run("legacy_arities_preserved_on_general_ci", func(t *testing.T) {
		ciType := str
		ciType.Charset = types.CharsetUTF8

		cInstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, []string{"Abc abc"}, nil),
			NewFunctionTestConstInput(str, []string{"abc"}, nil),
			NewFunctionTestConstInput(i64, []int64{1}, nil),
			NewFunctionTestConstInput(i64, []int64{1}, nil),
			NewFunctionTestConstInput(i8, []int8{0}, nil),
		}, NewFunctionTestResult(i64, false, []int64{5}, nil),
			newOpBuiltInRegexp().builtInRegexpInstr)
		ok, info := cInstr.RunAndFree()
		require.True(t, ok, info)

		cSubstr := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, []string{"Abc abc"}, nil),
			NewFunctionTestConstInput(str, []string{"abc"}, nil),
			NewFunctionTestConstInput(i64, []int64{1}, nil),
			NewFunctionTestConstInput(i64, []int64{1}, nil),
		}, NewFunctionTestResult(str, false, []string{"abc"}, nil),
			newOpBuiltInRegexp().builtInRegexpSubstr)
		ok, info = cSubstr.RunAndFree()
		require.True(t, ok, info)

		cReplace := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(ciType, []string{"Abc abc"}, nil),
			NewFunctionTestConstInput(str, []string{"abc"}, nil),
			NewFunctionTestConstInput(str, []string{"X"}, nil),
			NewFunctionTestConstInput(i64, []int64{1}, nil),
			NewFunctionTestConstInput(i64, []int64{0}, nil),
		}, NewFunctionTestResult(str, false, []string{"Abc X"}, nil),
			newOpBuiltInRegexp().builtInRegexpReplace)
		ok, info = cReplace.RunAndFree()
		require.True(t, ok, info)
	})
}

func TestRegexpArgumentWireDiagnostics(t *testing.T) {
	op := newOpBuiltInRegexp()
	check := func(err error, code uint16, state string) {
		t.Helper()
		var e *moerr.Error
		require.ErrorAs(t, err, &e)
		require.Equal(t, code, e.MySQLCode())
		require.Equal(t, state, e.SqlState())
	}
	_, err := op.regMap.regularInstr("abc", "abc", 0, 1, 0)
	check(err, 3686, "HY000")
	_, err = op.regMap.regularInstr("abc", "abc", 1, 1, 2)
	check(err, 1210, "HY000")
	_, err = op.regMap.regularInstr("", "abc", 1, 1, 0)
	check(err, 3685, "HY000")
	_, err = op.regMap.regularReplace("abc", "abc", "x", 0, 1)
	check(err, 1583, "42000")
	for _, name := range []string{"regexp_like", "regexp_instr", "regexp_substr", "regexp_replace"} {
		_, err = getPureMatchType(name, "4", false)
		check(err, 1210, "HY000")
		require.EqualError(t, err, "Incorrect arguments to "+name)
	}
	found, value, err := op.regMap.regularSubstr("abc", "abc abc", 1, 0)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "abc", value)
}
