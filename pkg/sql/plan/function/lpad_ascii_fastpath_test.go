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

func TestLPadASCIIFastPathCompatibility(t *testing.T) {
	for _, test := range []struct {
		name       string
		source     string
		sourceNull bool
		target     int64
		targetNull bool
		pad        string
		padNull    bool
		want       string
		wantNull   bool
	}{
		{name: "ASCII padding", source: "abc", target: 7, pad: "xy", want: "xyxyabc"},
		{name: "ASCII truncation", source: "abcdef", target: 4, pad: "xy", want: "abcd"},
		{name: "multi-byte padding", source: "你好", target: 5, pad: "再见", want: "再见再你好"},
		{name: "multi-byte truncation", source: "A🙂B", target: 2, pad: "x", want: "A🙂"},
		{name: "zero length", source: "abc", target: 0, pad: "x", want: ""},
		{name: "negative length returns null", source: "abc", target: -1, pad: "x", wantNull: true},
		{name: "null source", sourceNull: true, target: 5, pad: "x", wantNull: true},
		{name: "null target", source: "abc", targetNull: true, pad: "x", wantNull: true},
		{name: "null pad", source: "abc", target: 5, padNull: true, wantNull: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			caseData := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.source}, []bool{test.sourceNull}),
					NewFunctionTestInput(types.T_int64.ToType(), []int64{test.target}, []bool{test.targetNull}),
					NewFunctionTestInput(types.T_varchar.ToType(), []string{test.pad}, []bool{test.padNull}),
				},
				NewFunctionTestResult(types.T_varchar.ToType(), false, []string{test.want}, []bool{test.wantNull}),
				builtInLpad,
			)
			succeed, info := caseData.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}
