// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// LIKE needs only a context and pool. Avoid constructing file services or
// replacing a runtime-owned auto-increment service for each test/benchmark.
func newLikeTestProcess(t testing.TB) *process.Process {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(func() {
		proc.Free()
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
		require.Zero(t, mp.OnHeapCurrNB())
	})
	return proc
}

func TestLikePatternPreparation(t *testing.T) {
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp() // Reuse across patterns, batches and escape modes.
	for _, tc := range []struct {
		name, pattern, yes, no string
		escape                 string
		explicit, insensitive  bool
	}{
		{name: "anchored", pattern: "a%b%c", yes: "aXXbYYc", no: "aXXbYYcx"},
		{name: "prefix", pattern: "a%b%", yes: "aXXb", no: "xaXXb"},
		{name: "suffix", pattern: "%a%b", yes: "XXaYYb", no: "XXaYYbx"},
		{name: "no overlap", pattern: "ab%bc", yes: "abbc", no: "abc"},
		{name: "empty segments", pattern: "a%%%b", yes: "ab", no: "a"},
		{name: "underscore", pattern: "%a_b%c", yes: "a🙂bXXc", no: "a🙂🙂bXXc"},
		{name: "newline", pattern: "a_%b", yes: "a\nXXb", no: "ab"},
		{name: "unicode literal", pattern: "目%录%", yes: "目中录", no: "x目中录"},
		{name: "invalid UTF8", pattern: "a\xff_%", yes: "a\xfe🙂", no: "a🙂"},
		{name: "escaped percent", pattern: `a\%b_%`, yes: "a%b🙂", no: "aXXb🙂"},
		{name: "custom escape", pattern: "a!_%b", yes: "a_XXb", no: "axXXb", escape: "!", explicit: true},
		{name: "no escape", pattern: `a\_%b`, yes: "a\\xXXb", no: "axXXb", explicit: true},
		{name: "ILIKE segments", pattern: "A%B%C", yes: "aXXbYYc", no: "xaXXbYYc", insensitive: true},
		{name: "ILIKE escaped partial rune", pattern: "%a%\\\xad%", yes: "A\xad", no: "a中", insensitive: true},
		{name: "ILIKE partial rune", pattern: "%\xa9%", yes: "\xa9", no: "é", insensitive: true},
		{name: "ILIKE literal excludes partial prefix", pattern: "\xe4%", yes: "\xe4B", no: "中B", insensitive: true},
		{name: "ILIKE literal excludes partial suffix", pattern: "%\xad", yes: "A\xad", no: "A中", insensitive: true},
		{name: "ILIKE malformed token overlap", pattern: "%\x83\xbf%", yes: "a\x83\xbf", no: "a\xff", insensitive: true},
		{name: "ILIKE truncated lead", pattern: "%\xe4%", yes: "\xe4", no: "中", insensitive: true},
		{name: "ILIKE standalone malformed bytes", pattern: "%a%\\\xff%", yes: "A\xff", no: "A\xfe", insensitive: true},
		{name: "ILIKE malformed byte", pattern: "\xff", yes: "\xff", no: "\xfe", insensitive: true},
		{name: "ILIKE escaped byte identity", pattern: "%a%\\\xad%", yes: "A\xad", no: "a\ufffd", insensitive: true},
		{name: "ILIKE replacement rune", pattern: "%\ufffd%", yes: "\ufffd", no: "\xff", insensitive: true},
		{name: "ILIKE one malformed character", pattern: "_\xff", yes: "\xfe\xff", no: "\xff", insensitive: true},
		{name: "ILIKE custom escape before malformed byte", pattern: "%界\xff_", yes: "\xff中", no: "\xfe中", escape: "界", explicit: true, insensitive: true},
		{name: "ILIKE replacement escape", pattern: "\xff_", yes: "\xffX", no: "_", escape: "\ufffd", explicit: true, insensitive: true},
		{name: "ILIKE wildcard cannot split malformed byte", pattern: "%ÿ%\xff", yes: "ÿ\xff", no: "\xff\xff", insensitive: true},
		{name: "ILIKE wildcard cannot split replacement", pattern: "%\x00%\ufffd", yes: "\x00\ufffd", no: "\ufffd\ufffd", insensitive: true},
		{name: "ILIKE escaped full rune", pattern: "%a%\\中%", yes: "A中", no: "a\xad", insensitive: true},
		{name: "ILIKE unicode escape", pattern: "a界_%B", yes: "A_XXb", no: "AxXXb", escape: "界", explicit: true, insensitive: true},
		{name: "NUL literal", pattern: "a%\x00%b", yes: "aX\x00Yb", no: "aXYb"},
		{name: "segment limit boundary", pattern: "a%" + strings.Repeat("b", 64) + "%c", yes: "a" + strings.Repeat("b", 64) + "c", no: "abc"},
		{name: "segment limit fallback", pattern: "a%" + strings.Repeat("b", 65) + "%c", yes: "a" + strings.Repeat("b", 65) + "c", no: "abc"},
	} {
		for _, constant := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/constant=%v", tc.name, constant), func(t *testing.T) {
				pattern := NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.pattern, tc.pattern, tc.pattern}, nil)
				if constant {
					pattern = NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.pattern}, nil)
				}
				inputs := []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{tc.yes, tc.no, tc.yes}, []bool{false, false, true}), pattern,
				}
				if tc.explicit {
					inputs = append(inputs, NewFunctionTestConstInput(types.T_varchar.ToType(), []string{tc.escape}, nil))
				}
				fn := op.likeFn
				if tc.insensitive {
					fn = op.iLikeFn
				}
				tcc := NewFunctionTestCase(proc, inputs,
					NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, false, true}), fn)
				defer tcc.Free()
				ok, info := tcc.Run()
				require.True(t, ok, info)
			})
		}
	}
}

func TestLikeCharacterIdentity(t *testing.T) {
	// Removing the escape must not turn two malformed characters into é.
	// Use explicit expectations independent of the regexp's UTF-8 decoding.
	var rs regexpSet
	for _, fold := range []likeFoldMode{likeFoldNone, likeFoldILike} {
		for _, constant := range []bool{true, false} {
			for _, tc := range []struct {
				pattern string
				want    []bool
			}{
				{"%a%\xc3\\\xa9%", []bool{false, false, false, false, false}},
				{"%a%\ufffd%", []bool{false, true, false, false, true}},
				{"%a%\\\xff%", []bool{false, false, true, false, false}},
				{"a_\ufffd", []bool{false, true, false, false, true}},
			} {
				match := rs.likeMatchFn(context.Background(), constant, DefaultEscapeChar, true, fold)
				for i, value := range []string{"aé", "a\ufffd\ufffd", "a\xff", "a\xfe", "a\xfe\ufffd"} {
					got, err := match([]byte(value), []byte(tc.pattern))
					require.NoError(t, err)
					require.Equalf(t, tc.want[i], got, "fold=%d constant=%v value=%x pattern=%x", fold, constant, value, tc.pattern)
				}
			}
		}
	}
}

func TestLikeRowVaryingPatterns(t *testing.T) {
	proc := newLikeTestProcess(t)
	tcc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"abYc", "abYc", "abYc", "abYc", "abYc"}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"a_%c", "a_%d", "x_%c", "a_%c", "a_%c"}, []bool{false, false, false, false, true}),
	}, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false, true, false}, []bool{false, false, false, false, true}), newOpBuiltInRegexp().likeFn)
	defer tcc.Free()
	ok, info := tcc.Run()
	require.True(t, ok, info)
}

// Cancel a real context synchronously at an observable evaluation boundary.
// No goroutine, deadline or production test hook is needed to cancel mid-batch.
type likeCancelAfterChecksContext struct {
	context.Context
	cancel    context.CancelFunc
	remaining int
}

func newLikeCancelAfterChecksContext(t *testing.T, checks int) *likeCancelAfterChecksContext {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &likeCancelAfterChecksContext{Context: ctx, cancel: cancel, remaining: checks}
}

func (ctx *likeCancelAfterChecksContext) Done() <-chan struct{} {
	ctx.remaining--
	if ctx.remaining == 0 {
		ctx.cancel()
	}
	return ctx.Context.Done()
}

func TestLikeRegexpBatchHonorsCancellation(t *testing.T) {
	for _, tc := range []struct {
		name, pattern, value  string
		escape                string
		explicit, insensitive bool
	}{
		{name: "LIKE", pattern: "a_%b", value: "aXXb"},
		{name: "ILIKE", pattern: "A_%B", value: "aXXb", insensitive: true},
		{name: "LIKE ESCAPE", pattern: "a!_%b", value: "a_XXb", explicit: true, escape: "!"},
		{name: "ILIKE ESCAPE", pattern: "A!_%B", value: "a_XXb", explicit: true, escape: "!", insensitive: true},
	} {
		for _, constant := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/constant=%v", tc.name, constant), func(t *testing.T) {
				proc := newLikeTestProcess(t)
				const rows = 3
				values := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
				defer values.Free(proc.Mp())
				for range rows {
					require.NoError(t, vector.AppendBytes(values, []byte(tc.value), false, proc.Mp()))
				}
				var patterns *vector.Vector
				if constant {
					var err error
					patterns, err = vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.pattern), rows, proc.Mp())
					require.NoError(t, err)
				} else {
					patterns = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
					for range rows {
						require.NoError(t, vector.AppendBytes(patterns, []byte(tc.pattern), false, proc.Mp()))
					}
				}
				defer patterns.Free(proc.Mp())
				parameters := []*vector.Vector{values, patterns}
				if tc.explicit {
					escape, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.escape), rows, proc.Mp())
					require.NoError(t, err)
					defer escape.Free(proc.Mp())
					parameters = append(parameters, escape)
				}
				result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
				defer result.Free()
				require.NoError(t, result.PreExtendAndReset(rows))
				ctx := newLikeCancelAfterChecksContext(t, 2)
				proc.Ctx = ctx
				op := newOpBuiltInRegexp()
				fn := op.likeFn
				if tc.insensitive {
					fn = op.iLikeFn
				}
				err := fn(parameters, result, proc, rows)
				require.ErrorIs(t, err, context.Canceled)
				require.Same(t, ctx.Err(), err, "return the original context error")
				matches := vector.MustFixedColNoTypeCheck[bool](result.GetResultVector())
				require.True(t, matches[0], "evaluation must begin before cancellation")
				require.False(t, matches[rows-1], "a canceled batch must not finish successfully")
			})
		}
	}
}

func TestLikeFastPathBatchHonorsCancellation(t *testing.T) {
	for _, tc := range []struct{ name, pattern, value string }{
		{"empty", "", ""},
		{"any", "%", "a"},
		{"one rune", "_", "中"},
		{"one literal", "a", "a"},
		{"literal", "catalog", "catalog"},
		{"leading rune", "_tail", "中tail"},
		{"suffix", "%tail", "prefix_tail"},
		{"trailing rune", "head_", "head中"},
		{"prefix", "head%", "headtail"},
		{"contains", "%mid%", "prefixmidsuffix"},
		{"suffix rune", "%tail_", "prefix_tail中"},
		{"rune prefix", "_head%", "中headtail"},
		{"unanchored segments", "%a%b%", "xaYbZ"},
		{"anchored segments", "a%b%c", "aXbYc"},
	} {
		for _, insensitive := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/insensitive=%v", tc.name, insensitive), func(t *testing.T) {
				proc := newLikeTestProcess(t)
				// The smallest batch crossing the 256-row cancellation interval.
				const rows = 257
				values := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
				defer values.Free(proc.Mp())
				for range rows {
					require.NoError(t, vector.AppendBytes(values, []byte(tc.value), false, proc.Mp()))
				}
				patterns, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.pattern), rows, proc.Mp())
				require.NoError(t, err)
				defer patterns.Free(proc.Mp())
				result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
				defer result.Free()
				require.NoError(t, result.PreExtendAndReset(rows))
				ctx := newLikeCancelAfterChecksContext(t, 2)
				proc.Ctx = ctx
				op := newOpBuiltInRegexp()
				fn := op.likeFn
				if insensitive {
					fn = op.iLikeFn
				}
				err = fn([]*vector.Vector{values, patterns}, result, proc, rows)
				require.ErrorIs(t, err, context.Canceled)
				require.Same(t, ctx.Err(), err)
				matches := vector.MustFixedColNoTypeCheck[bool](result.GetResultVector())
				require.True(t, matches[255], "the first interval must finish before cancellation")
				require.False(t, matches[256], "the second interval must observe cancellation")
			})
		}
	}
}

func TestLikeCancellationPreservesUnevaluatedRows(t *testing.T) {
	for _, insensitive := range []bool{false, true} {
		for _, explicit := range []bool{false, true} {
			for _, mode := range []string{"NULL values", "NULL pattern"} {
				t.Run(fmt.Sprintf("%s/insensitive=%v/escape=%v", mode, insensitive, explicit), func(t *testing.T) {
					proc := newLikeTestProcess(t)
					pattern := NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"a_%b"}, nil)
					if mode == "NULL pattern" {
						pattern = NewFunctionTestConstInput(types.T_varchar.ToType(), []string{""}, []bool{true})
					}
					valueNulls := []bool{false, false, false}
					wantNulls := []bool{true, true, true}
					want := []bool{false, false, false}
					if mode == "NULL values" {
						valueNulls = []bool{true, true, true}
					}
					inputs := []FunctionTestInput{
						NewFunctionTestInput(types.T_varchar.ToType(), []string{"aXXb", "aXXb", "aXXb"}, valueNulls), pattern,
					}
					if explicit {
						inputs = append(inputs, NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"!"}, nil))
					}
					ctx := newLikeCancelAfterChecksContext(t, 2)
					proc.Ctx = ctx
					op := newOpBuiltInRegexp()
					fn := op.likeFn
					if insensitive {
						fn = op.iLikeFn
					}
					tcc := NewFunctionTestCase(proc, inputs,
						NewFunctionTestResult(types.T_bool.ToType(), false, want, wantNulls), fn)
					defer tcc.Free()
					ok, info := tcc.Run()
					require.True(t, ok, info)
					require.NoError(t, ctx.Err(), "NULL rows must not invoke a regexp matcher")
					require.Empty(t, op.regMap.mp, "unevaluated patterns must remain unprepared")
				})
			}
		}
	}
}

// Compare the new anchored segment cases with the unchanged regexp conversion.
// This catches greedy overlap/anchoring errors across empty and repeated '%'.
func TestLikeAnchoredSegmentsAgainstRegexp(t *testing.T) {
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	values := []string{"", "a", "b", "ab", "ba", "aba", "aabb", "ababa", "a\nb", "a中b", "a\xffb"}
	var visit func(string, int)
	visit = func(pattern string, depth int) {
		if strings.Contains(pattern, "%") && (pattern[0] != '%' || pattern[len(pattern)-1] != '%') {
			want := make([]bool, len(values))
			for row, value := range values {
				var err error
				want[row], err = op.regMap.regularMatchForLikeOp([]byte(pattern), []byte(value))
				require.NoError(t, err)
			}
			func() {
				tcc := NewFunctionTestCase(proc, []FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), values, nil),
					NewFunctionTestConstInput(types.T_varchar.ToType(), []string{pattern}, nil),
				}, NewFunctionTestResult(types.T_bool.ToType(), false, want, nil), op.likeFn)
				defer tcc.Free()
				ok, info := tcc.Run()
				require.True(t, ok, "%q: %s", pattern, info)
			}()
		}
		if depth > 0 {
			for _, next := range []string{"a", "b", "%"} {
				visit(pattern+next, depth-1)
			}
		}
	}
	visit("", 5)
}

// The single-pass folds must produce the collation's definition: the
// general_ci weight stream of collation.AppendGeneralCIFold and ILIKE's
// rune-wise ilikeFoldRune, appended after whatever dst already holds. The
// values cross the eight-byte word boundary with a non-ASCII or invalid
// byte at every position.
func TestLikeCaseFoldsMatchDefinitions(t *testing.T) {
	ilikeDefinition := func(value []byte) []byte {
		var folded []byte
		for len(value) > 0 {
			r, size := utf8.DecodeRune(value)
			if r == utf8.RuneError && size == 1 {
				folded = append(folded, value[0])
			} else {
				folded = utf8.AppendRune(folded, ilikeFoldRune(r))
			}
			value = value[size:]
		}
		return folded
	}
	var values [][]byte
	for b := 0; b < 256; b++ {
		values = append(values, []byte{byte(b)})
	}
	ascii := "@AZ[`az{\x7f0 Mixed Case Words!"
	for _, inserted := range []string{"", "é", "ß", "K", "\xff", "中", "🙂"} {
		for n := 0; n <= 19; n++ {
			base := strings.Repeat(ascii, 2)[:n]
			for at := 0; at <= n; at++ {
				values = append(values, []byte(base[:at]+inserted+base[at:]))
				if inserted == "" {
					break
				}
			}
		}
	}
	for _, value := range values {
		general := appendGeneralCILikeFold(nil, value)
		require.Equal(t, string(collation.AppendGeneralCIFold(nil, value)), string(general), "general_ci %q", value)
		ilike := appendILikeFold(nil, value)
		require.Equal(t, string(ilikeDefinition(value)), string(ilike), "ILIKE %q", value)
		if !bytes.ContainsFunc(value, func(r rune) bool { return r >= utf8.RuneSelf }) {
			require.Equal(t, string(bytes.ToUpper(value)), string(general), "ASCII general_ci %q", value)
			require.Equal(t, string(bytes.ToLower(value)), string(ilike), "ASCII ILIKE %q", value)
		}
		dst := make([]byte, 2, 64)
		copy(dst, "#$")
		require.Equal(t, "#$"+string(general), string(appendGeneralCILikeFold(dst, value)))
		require.Equal(t, "#$"+string(ilike), string(appendILikeFold(dst[:2:2], value)))
	}
}

// Every constant-pattern fast path folds a batch's rows into one reused
// buffer. A batch mixing long and short rows, cases and non-ASCII weights
// must answer exactly as the per-row regexp matcher, for every rule. The
// short first row would overwrite a folded pattern sharing that buffer.
func TestLikeFoldedFastPathsAgainstRegexp(t *testing.T) {
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	values := []string{
		"xy", "carefully final deposits detect SPECIAL slyly Requests", "", "s", "S",
		"special", "SPECIAL requests", "Spécial requêsts", "requests special",
		"xspecial", "specialx", "Special_Requests", "ſpecial", "\xffspecial",
		strings.Repeat("Special Requests ", 8), "special requests",
	}
	generalCI := types.NewWithCharset(types.T_varchar, 256, 0, types.CharsetUTF8)
	bin := types.NewWithCharset(types.T_varchar, 256, 0, types.CharsetUTF8MB4Bin)
	for _, pattern := range []string{
		"", "%", "_", "s", "special", "_pecial", "%requests", "special_",
		"special%", "%special%", "%special_", "_pecial%", "%special%requests%",
		"special%requests", "%SPÉCIAL%", `%spe\cial%re\quests%`,
	} {
		for _, tc := range []struct {
			name string
			typ  types.Type
			fold likeFoldMode
			fn   func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error
		}{
			{"LIKE general_ci", generalCI, likeFoldGeneralCI, op.likeFn},
			{"LIKE utf8mb4_bin", bin, likeFoldNone, op.likeFn},
			{"ILIKE", generalCI, likeFoldILike, op.iLikeFn},
		} {
			want := make([]bool, len(values))
			for row, value := range values {
				var err error
				want[row], err = op.regMap.regularMatchForLikeOpWithEscape(
					[]byte(pattern), []byte(value), DefaultEscapeChar, true, tc.fold)
				require.NoError(t, err)
			}
			tcc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(tc.typ, values, nil),
				NewFunctionTestConstInput(tc.typ, []string{pattern}, nil),
			}, NewFunctionTestResult(types.T_bool.ToType(), false, want, nil), tc.fn)
			ok, info := tcc.Run()
			// Decoding may compact a folded copy, never the input vector.
			after := string(tcc.parameters[1].GetBytesAt(0))
			tcc.Free()
			require.Equal(t, pattern, after, tc.name)
			require.True(t, ok, "%s %q: %s", tc.name, pattern, info)
		}
	}
}
