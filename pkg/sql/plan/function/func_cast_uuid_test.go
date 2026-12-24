// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestUUIDIdentityCastAdmission(t *testing.T) {
	require.True(t, IfTypeCastSupported(types.T_uuid, types.T_uuid))
}

func TestUUIDIdentityCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	uuidType := types.T_uuid.ToType()
	first, err := types.ParseUuid("00112233-4455-6677-8899-aabbccddeeff")
	require.NoError(t, err)
	second, err := types.ParseUuid("ffeeddcc-bbaa-9988-7766-554433221100")
	require.NoError(t, err)

	t.Run("vector values and null", func(t *testing.T) {
		values := []types.Uuid{first, second, first}
		nulls := []bool{false, false, true}
		testCase := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(uuidType, values, nulls),
			NewFunctionTestInput(uuidType, []types.Uuid{}, nil),
		}, NewFunctionTestResult(uuidType, false, values, nulls), NewExplicitCast)
		ok, info := testCase.RunAndFree()
		require.True(t, ok, info)
	})

	t.Run("constant input stays typed", func(t *testing.T) {
		testCase := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestConstInput(uuidType, []types.Uuid{first}, nil),
			NewFunctionTestInput(uuidType, []types.Uuid{}, nil),
		}, NewFunctionTestResult(uuidType, false, []types.Uuid{first}, nil), NewExplicitCast)
		defer testCase.Free()
		ok, info := testCase.Run()
		require.True(t, ok, info)
		result := testCase.GetResultVectorDirectly()
		require.Equal(t, uuidType, *result.GetType())
		require.Equal(t, 1, result.Length())
		require.Equal(t, first, vector.GetFixedAtNoTypeCheck[types.Uuid](result, 0))
	})
}
