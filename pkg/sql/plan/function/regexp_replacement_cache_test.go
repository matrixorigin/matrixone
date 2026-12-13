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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestRegexpReplaceConstantReplacementTemplateCache(t *testing.T) {
	op := newOpBuiltInRegexp()
	proc := testutil.NewProcess(t)
	newCase := func(replacement string, constant bool) FunctionTestCase {
		replacementInput := NewFunctionTestInput(types.T_varchar.ToType(), []string{"$1", "$2"}, nil)
		if constant {
			replacementInput = NewFunctionTestConstInput(types.T_varchar.ToType(), []string{replacement}, nil)
		}
		expected := []string{"a", "b"}
		if constant {
			expected = []string{"a-", "a-b"}
		}
		return NewFunctionTestCase(
			proc,
			[]FunctionTestInput{
				NewFunctionTestInput(types.T_varchar.ToType(), []string{"a", "ab"}, nil),
				NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"(a)(b)?"}, nil),
				replacementInput,
			},
			NewFunctionTestResult(types.T_varchar.ToType(), false, expected, nil),
			op.builtInRegexpReplace,
		)
	}

	constantCase := newCase("$1-$2", true)
	succeed, info := constantCase.RunAndFree()
	require.True(t, succeed, info)
	require.True(t, op.regMap.replacementTemplateCache.valid)
	require.Equal(t, "$1-$2", op.regMap.replacementTemplateCache.replacement)
	firstTemplate := op.regMap.replacementTemplateCache.template
	require.NotEmpty(t, firstTemplate.program)

	constantCase = newCase("$1-$2", true)
	succeed, info = constantCase.RunAndFree()
	require.True(t, succeed, info)
	secondTemplate := op.regMap.replacementTemplateCache.template
	require.NotEmpty(t, secondTemplate.program)
	require.Same(t, &firstTemplate.program[0], &secondTemplate.program[0],
		"the second constant evaluation must reuse the parsed template")

	dynamicCase := newCase("", false)
	succeed, info = dynamicCase.RunAndFree()
	require.True(t, succeed, info)
	require.Equal(t, "$1-$2", op.regMap.replacementTemplateCache.replacement,
		"dynamic replacements must not replace the constant cache entry")

	escapedCase := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a", "aa"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"(a)"}, nil),
			NewFunctionTestConstInput(types.T_varchar.ToType(), []string{`\$1`}, nil),
		},
		NewFunctionTestResult(types.T_varchar.ToType(), false, []string{"$1", "$1$1"}, nil),
		op.builtInRegexpReplace,
	)
	succeed, info = escapedCase.RunAndFree()
	require.True(t, succeed, info)
	require.False(t, op.regMap.replacementTemplateCache.template.hasGroups)

	op.regMap.replacementTemplateCacheEnabled = true
	_, err := op.regMap.regularReplaceWithMatchType("(a)", "a", "$", 1, 0, false, "")
	require.Error(t, err, "an invalid constant template must retain its error")
	op.regMap.replacementTemplateCacheEnabled = false
	require.Equal(t, `\$1`, op.regMap.replacementTemplateCache.replacement,
		"an invalid template must not overwrite the last valid cache entry")
}

func TestRegexp2ReplaceConstantReplacementTemplateCache(t *testing.T) {
	op := newOpBuiltInRegexp()
	op.regMap.replacementTemplateCacheEnabled = true
	defer func() { op.regMap.replacementTemplateCacheEnabled = false }()

	got, err := op.regMap.regexp2ReplaceWithMatchType("(?=(a))a", "a", "[$1]", 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, "[a]", got)
	firstTemplate := op.regMap.replacementTemplateCache.template
	require.NotEmpty(t, firstTemplate.program)

	got, err = op.regMap.regexp2ReplaceWithMatchType("(?=(a))a", "a", "[$1]", 1, 0, false, "")
	require.NoError(t, err)
	require.Equal(t, "[a]", got)
	secondTemplate := op.regMap.replacementTemplateCache.template
	require.NotEmpty(t, secondTemplate.program)
	require.Same(t, &firstTemplate.program[0], &secondTemplate.program[0],
		"the ICU path must reuse the parsed constant template")
}
