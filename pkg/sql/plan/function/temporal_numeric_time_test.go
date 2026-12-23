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
	"github.com/stretchr/testify/require"
)

func TestNumericTimeAssignmentCastAdmission(t *testing.T) {
	for _, source := range []types.T{types.T_decimal128, types.T_float64} {
		t.Run(source.String(), func(t *testing.T) {
			require.True(t, IfTypeCastSupported(source, types.T_time))
		})
	}

	// Preserve existing numeric assignment routes without admitting DECIMAL256,
	// whose conversion path does not implement TIME.
	for _, source := range []types.T{types.T_decimal64, types.T_int64} {
		require.True(t, IfTypeCastSupported(source, types.T_time))
	}
	require.False(t, IfTypeCastSupported(types.T_decimal256, types.T_time))
}

func TestTimeDoubleComparisonCoercion(t *testing.T) {
	timeType := types.T_time.ToTypeWithScale(6)
	doubleType := types.T_float64.ToType()
	for _, tc := range []struct {
		name  string
		left  types.Type
		right types.Type
	}{
		{name: "time double", left: timeType, right: doubleType},
		{name: "double time", left: doubleType, right: timeType},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hasCast, left, right := comparisonTypeCastRule(tc.left, tc.right)
			require.True(t, hasCast)
			require.Equal(t, types.T_float64, left.Oid)
			require.Equal(t, types.T_float64, right.Oid)

			for _, operator := range []string{"=", "<=>", "!=", ">", ">=", "<", "<="} {
				t.Run(operator, func(t *testing.T) {
					get, err := GetFunctionByName(context.Background(), operator, []types.Type{tc.left, tc.right})
					require.NoError(t, err)
					targets, shouldCast := get.ShouldDoImplicitTypeCast()
					require.True(t, shouldCast)
					require.Len(t, targets, 2)
					require.Equal(t, types.T_float64, targets[0].Oid)
					require.Equal(t, types.T_float64, targets[1].Oid)
				})
			}
		})
	}

	// The established exact DECIMAL comparison domain must remain unchanged.
	hasCast, left, right := comparisonTypeCastRule(timeType, types.T_decimal128.ToType())
	require.True(t, hasCast)
	require.Equal(t, types.T_decimal128, left.Oid)
	require.Equal(t, types.T_decimal128, right.Oid)
}
