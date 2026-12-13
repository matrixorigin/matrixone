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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func runExportSetConstantBitsTestCase(t *testing.T, inputs []FunctionTestInput, wanted []string, nullList []bool) {
	t.Helper()
	proc := testutil.NewProcess(t)
	caseData := NewFunctionTestCase(
		proc,
		inputs,
		NewFunctionTestResult(types.T_varchar.ToType(), false, wanted, nullList),
		ExportSet,
	)
	caseData.fnLength = len(wanted)
	succeed, info := caseData.RunAndFree()
	require.True(t, succeed, info)
}

func TestExportSetConstantCountPrecomputation(t *testing.T) {
	t.Run("high bits are masked with dynamic output strings", func(t *testing.T) {
		runExportSetConstantBitsTestCase(t, []FunctionTestInput{
			NewFunctionTestConstInput(types.T_uint64.ToType(), []uint64{0xF5}, nil),
			exportSetStringInput([]string{"Y", "y"}, nil),
			exportSetStringInput([]string{"N", "n"}, nil),
			exportSetStringInput([]string{",", ""}, nil),
			exportSetCountInput(types.T_int64.ToType(), []int64{4}, true),
		}, []string{"Y,N,Y,N", "ynyn"}, nil)
	})

	t.Run("constant count is clipped to 64", func(t *testing.T) {
		runExportSetConstantBitsTestCase(t, []FunctionTestInput{
			NewFunctionTestConstInput(types.T_uint64.ToType(), []uint64{^uint64(0)}, nil),
			exportSetStringInput([]string{"Y"}, nil),
			exportSetStringInput([]string{"N"}, nil),
			exportSetStringInput([]string{""}, nil),
			exportSetCountInput(types.T_int64.ToType(), []int64{65}, true),
		}, []string{strings.Repeat("Y", 64)}, nil)
	})
}

func TestExportSetOnCountBoundaries(t *testing.T) {
	require.Equal(t, int64(2), exportSetOnCount(0xF5, 4))
	require.Equal(t, int64(8), exportSetOnCount(^uint64(0), 8))
	require.Equal(t, int64(64), exportSetOnCount(^uint64(0), 64))
	require.Equal(t, int64(0), exportSetOnCount(0, 64))
	require.Equal(t, int64(0), exportSetOnCount(^uint64(0), 0))
	require.Equal(t, int64(0), exportSetOnCount(^uint64(0), -1))
	require.Equal(t, int64(0), exportSetOnCount(^uint64(0), 65))
}

func TestExportSetConstantNullArguments(t *testing.T) {
	t.Run("null constant bits", func(t *testing.T) {
		runExportSetConstantBitsTestCase(t, []FunctionTestInput{
			NewFunctionTestConstInput(types.T_uint64.ToType(), []uint64{0}, []bool{true}),
			exportSetStringInput([]string{"Y", "y"}, nil),
			exportSetStringInput([]string{"N", "n"}, nil),
			exportSetStringInput([]string{",", ""}, nil),
			exportSetCountInput(types.T_int64.ToType(), []int64{4}, true),
		}, []string{"", ""}, []bool{true, true})
	})

	t.Run("null constant number of bits", func(t *testing.T) {
		runExportSetConstantBitsTestCase(t, []FunctionTestInput{
			NewFunctionTestConstInput(types.T_uint64.ToType(), []uint64{5}, nil),
			exportSetStringInput([]string{"Y", "y"}, nil),
			exportSetStringInput([]string{"N", "n"}, nil),
			exportSetStringInput([]string{",", ""}, nil),
			NewFunctionTestConstInput(types.T_int64.ToType(), []int64{4}, []bool{true}),
		}, []string{"", ""}, []bool{true, true})
	})
}

func TestExportSetDynamicParametersAfterConstantPrecompute(t *testing.T) {
	runExportSetTestCase(t, []FunctionTestInput{
		NewFunctionTestInput(types.T_int64.ToType(), []int64{5, 6}, nil),
		exportSetStringInput([]string{"Y", "Y"}, nil),
		exportSetStringInput([]string{"N", "N"}, nil),
		exportSetStringInput([]string{",", ","}, nil),
		NewFunctionTestInput(types.T_int64.ToType(), []int64{4, 4}, nil),
	}, []string{"Y,N,Y,N", "N,Y,Y,N"}, nil)
}
