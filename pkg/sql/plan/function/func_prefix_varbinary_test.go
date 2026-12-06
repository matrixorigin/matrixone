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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestPrefixInVarbinaryCandidate(t *testing.T) {
	_, err := GetFunctionByName(context.Background(), "prefix_in", []types.Type{
		types.T_varchar.ToType(), types.T_varbinary.ToType(),
	})
	require.NoError(t, err)

	proc := testutil.NewProcess(t)
	defer proc.Free()
	fc := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(types.T_varchar.ToType(),
			[]string{"\x00xy", "abc"}, []bool{false, false}),
		NewFunctionTestInput(types.T_varbinary.ToType(),
			[]string{"\x00"}, []bool{false}),
	}, NewFunctionTestResult(types.T_bool.ToType(), false,
		[]bool{true, false}, []bool{false, false}), newImplPrefixIn().doPrefixIn)
	success, info := fc.RunAndFree()
	require.True(t, success, info)
}
