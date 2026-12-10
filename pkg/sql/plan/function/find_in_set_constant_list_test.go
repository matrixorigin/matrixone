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

func TestFindInSetConstantListIndex(t *testing.T) {
	text := types.T_varchar.ToType()
	for _, test := range []struct {
		name         string
		list         string
		needles      []string
		needleNulls  []bool
		want         []uint64
		wantNulls    []bool
		constantNull bool
	}{
		{name: "duplicate members keep first position", list: "a,b,a", needles: []string{"a", "b", "c"}, want: []uint64{1, 2, 0}},
		{name: "empty members keep first position", list: "a,,b,", needles: []string{"", "a", "b", "x"}, want: []uint64{2, 1, 3, 0}},
		{name: "empty list has no members", list: "", needles: []string{"", "a"}, want: []uint64{0, 0}},
		{name: "separator creates empty members", list: ",", needles: []string{"", "a"}, want: []uint64{1, 0}},
		{name: "backslash is literal", list: `a\b,c`, needles: []string{`a\b`, "a", "c"}, want: []uint64{1, 0, 2}},
		{name: "null needle", list: "a,b", needles: []string{"a", "", "b"}, needleNulls: []bool{false, true, false}, want: []uint64{1, 0, 2}, wantNulls: []bool{false, true, false}},
		{name: "null constant list", needles: []string{"a", "b"}, want: []uint64{0, 0}, wantNulls: []bool{true, true}, constantNull: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			listInput := NewFunctionTestConstInput(text, []string{test.list}, nil)
			if test.constantNull {
				listInput = NewFunctionTestConstInput(text, []string{""}, []bool{true})
			}
			caseData := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(text, test.needles, test.needleNulls),
					listInput,
				},
				NewFunctionTestResult(types.T_uint64.ToType(), false, test.want, test.wantNulls),
				FindInSet,
			)
			succeed, info := caseData.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestFindInSetConstantListCollationPosition(t *testing.T) {
	text := types.T_varchar.ToType()
	unicodeText := types.T_varchar.ToType()
	unicodeText.Charset = types.CharsetUTF8MB4UnicodeCI
	legacyText := types.T_varchar.ToType()
	legacyText.Charset = types.CharsetLegacy

	for _, test := range []struct {
		name     string
		listType types.Type
		list     string
		needles  []string
		want     []uint64
	}{
		{name: "general ci earlier fold wins over later exact", listType: text, list: "A,a", needles: []string{"a", "A"}, want: []uint64{1, 1}},
		{name: "unicode ci earlier fold wins over later exact", listType: unicodeText, list: "A,a", needles: []string{"a", "A"}, want: []uint64{1, 1}},
		{name: "unicode ci trailing spaces stay significant", listType: unicodeText, list: "a ,a", needles: []string{"a", "a "}, want: []uint64{2, 1}},
		{name: "legacy byte comparison stays case sensitive", listType: legacyText, list: "a,A", needles: []string{"A", "a"}, want: []uint64{2, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			caseData := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(text, test.needles, nil),
					NewFunctionTestConstInput(test.listType, []string{test.list}, nil),
				},
				NewFunctionTestResult(types.T_uint64.ToType(), false, test.want, nil),
				FindInSet,
			)
			succeed, info := caseData.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestFindInSetDynamicListAfterConstantIndex(t *testing.T) {
	text := types.T_varchar.ToType()
	proc := testutil.NewProcess(t)
	caseData := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(text, []string{"a", "y", "z", ""}, nil),
			NewFunctionTestInput(text, []string{"a,b", "x,y", "a,b", ""}, nil),
		},
		NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{1, 2, 0, 0}, nil),
		FindInSet,
	)
	succeed, info := caseData.RunAndFree()
	require.True(t, succeed, info)
}
