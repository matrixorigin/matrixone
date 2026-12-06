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
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newPrefixInScalarTestVector(t *testing.T, proc *process.Process, values []string, nulls []bool, constant bool) *vector.Vector {
	t.Helper()
	if constant {
		if nulls[0] {
			return vector.NewConstNull(types.T_varchar.ToType(), len(values), proc.Mp())
		}
		vec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(values[0]), len(values), proc.Mp())
		require.NoError(t, err)
		return vec
	}
	vec := vector.NewVec(types.T_varchar.ToType())
	for i, value := range values {
		require.NoError(t, vector.AppendBytes(vec, []byte(value), nulls[i], proc.Mp()))
	}
	return vec
}

func TestPrefixInScalarRowSemantics(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lhsValues []string
		lhsNulls  []bool
		lhsConst  bool
		rhsValues []string
		rhsNulls  []bool
		rhsConst  bool
		want      []bool
		wantNulls []bool
	}{
		{
			name:      "row_dependent_rhs_does_not_leak_across_rows",
			lhsValues: []string{"abc", "abc", "az", "zz"},
			lhsNulls:  []bool{false, false, false, false},
			rhsValues: []string{"a", "", "z", "z"},
			rhsNulls:  []bool{false, true, false, false},
			want:      []bool{true, false, false, true},
			wantNulls: []bool{false, true, false, false},
		},
		{
			name:      "constant_lhs_with_row_dependent_rhs",
			lhsValues: []string{"abc", "abc", "abc", "abc"},
			lhsNulls:  []bool{false, false, false, false},
			lhsConst:  true,
			rhsValues: []string{"a", "", "z", "ab"},
			rhsNulls:  []bool{false, true, false, false},
			want:      []bool{true, false, false, true},
			wantNulls: []bool{false, true, false, false},
		},
		{
			name:      "constant_rhs_reuses_single_candidate_path",
			lhsValues: []string{"abc", "az", "z", ""},
			lhsNulls:  []bool{false, false, false, true},
			rhsValues: []string{"a", "a", "a", "a"},
			rhsNulls:  []bool{false, false, false, false},
			rhsConst:  true,
			want:      []bool{true, true, false, false},
			wantNulls: []bool{false, false, false, true},
		},
		{
			name:      "all_null_rhs",
			lhsValues: []string{"abc", "z"},
			lhsNulls:  []bool{false, false},
			rhsValues: []string{"", ""},
			rhsNulls:  []bool{true, true},
			want:      []bool{false, false},
			wantNulls: []bool{true, true},
		},
		{
			name:      "lhs_nulls",
			lhsValues: []string{"", "abc"},
			lhsNulls:  []bool{true, false},
			rhsValues: []string{"a", "a"},
			rhsNulls:  []bool{false, false},
			want:      []bool{false, true},
			wantNulls: []bool{true, false},
		},
		{
			name:      "constant_null_lhs",
			lhsValues: []string{"", "", ""},
			lhsNulls:  []bool{true, true, true},
			lhsConst:  true,
			rhsValues: []string{"a", "z", ""},
			rhsNulls:  []bool{false, false, true},
			want:      []bool{false, false, false},
			wantNulls: []bool{true, true, true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			lhs := newPrefixInScalarTestVector(t, proc, tc.lhsValues, tc.lhsNulls, tc.lhsConst)
			defer lhs.Free(proc.Mp())
			rhs := newPrefixInScalarTestVector(t, proc, tc.rhsValues, tc.rhsNulls, tc.rhsConst)
			defer rhs.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(len(tc.lhsValues)))
			require.NoError(t, newImplPrefixIn().doPrefixInScalar(
				[]*vector.Vector{lhs, rhs}, result, proc, len(tc.lhsValues), nil,
			))
			actual := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())
			for i := range tc.lhsValues {
				require.Equal(t, tc.wantNulls[i], result.GetResultVector().GetNulls().Contains(uint64(i)), "row %d NULL", i)
				require.Equal(t, tc.want[i], actual[i], "row %d value", i)
			}
		})
	}
}

func TestPrefixInScalarConstantRHSRebind(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	op := newImplPrefixIn()
	for _, tc := range []struct {
		name     string
		lhs      string
		rhs      string
		rhsNull  bool
		want     bool
		wantNull bool
	}{
		{name: "initial_a", lhs: "az", rhs: "a", want: true},
		{name: "rebind_z", lhs: "zz", rhs: "z", want: true},
		{name: "rebind_z_no_match", lhs: "az", rhs: "z", want: false},
		{name: "rebind_null", lhs: "abc", rhsNull: true, wantNull: true},
		{name: "rebind_a_after_null", lhs: "abc", rhs: "a", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lhs, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.lhs), 3, proc.Mp())
			require.NoError(t, err)
			defer lhs.Free(proc.Mp())
			var rhs *vector.Vector
			if tc.rhsNull {
				rhs = vector.NewConstNull(types.T_varchar.ToType(), 3, proc.Mp())
			} else {
				rhs, err = vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.rhs), 3, proc.Mp())
				require.NoError(t, err)
			}
			defer rhs.Free(proc.Mp())
			result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer result.Free()
			require.NoError(t, result.PreExtendAndReset(3))
			require.NoError(t, op.doPrefixInScalar(
				[]*vector.Vector{lhs, rhs}, result, proc, 3, nil,
			))
			actual := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())
			for i := range 3 {
				require.Equal(t, tc.wantNull, result.GetResultVector().GetNulls().Contains(uint64(i)), "row %d NULL", i)
				require.Equal(t, tc.want, actual[i], "row %d value", i)
			}
		})
	}
}

func TestPrefixInScalarEmptyInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	lhs := vector.NewVec(types.T_varchar.ToType())
	defer lhs.Free(proc.Mp())
	rhs := vector.NewVec(types.T_varchar.ToType())
	defer rhs.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(0))
	require.NoError(t, newImplPrefixIn().doPrefixInScalar(
		[]*vector.Vector{lhs, rhs}, result, proc, 0, nil,
	))
}
