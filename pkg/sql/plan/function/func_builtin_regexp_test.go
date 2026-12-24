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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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
