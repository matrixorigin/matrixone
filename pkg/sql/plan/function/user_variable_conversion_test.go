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
	"github.com/stretchr/testify/require"
)

func TestUserVariableNumericConversion(t *testing.T) {
	for _, tc := range []struct {
		value  any
		source vector.PrepareParamKind
		target types.T
		want   string
	}{
		{"08", vector.PrepareParamNone, types.T_int64, "8"},
		{"1x", vector.PrepareParamNone, types.T_int64, "1"},
		{"1e2", vector.PrepareParamNone, types.T_int64, "1"},
		{" -2.9foo", vector.PrepareParamNone, types.T_int64, "-2"},
		{"bogus", vector.PrepareParamNone, types.T_int64, "0"},
		{[]byte("1"), vector.PrepareParamBinaryString, types.T_int64, "1"},
		{"1.9", vector.PrepareParamDecimal, types.T_int64, "2"},
		{"-1.5", vector.PrepareParamDecimal, types.T_int64, "-2"},
		{3.9, vector.PrepareParamFloat, types.T_int64, "4"},
		{uint64(1<<64 - 1), vector.PrepareParamInteger, types.T_int64, "-1"},
		{"9223372036854775808", vector.PrepareParamNone, types.T_int64, "-9223372036854775808"},
		{"1e2x", vector.PrepareParamNone, types.T_float64, "1e2"},
		{"bogus", vector.PrepareParamNone, types.T_float64, "0"},
	} {
		got, err := CoerceUserVariableNumber(tc.value, tc.source, tc.target.ToType())
		require.NoError(t, err, "%v to %s", tc.value, tc.target)
		require.Equal(t, tc.want, got, "%v to %s", tc.value, tc.target)
	}
}
