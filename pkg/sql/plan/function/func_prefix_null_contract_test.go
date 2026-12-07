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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type prefixInNullContractCase struct {
	lhsValues []string
	lhsNulls  []bool
	lhsConst  bool
	rhsValues []string
	rhsNulls  []bool
	rhsConst  bool
	rhsSorted bool
	want      []bool
	wantNulls []bool
}

func runPrefixInNullContractCase(t *testing.T, tc prefixInNullContractCase) {
	t.Helper()
	proc := testutil.NewProcess(t)
	defer proc.Free()

	var lhs *vector.Vector
	if tc.lhsConst {
		if tc.lhsNulls[0] {
			lhs = vector.NewConstNull(types.T_varchar.ToType(), len(tc.lhsValues), proc.Mp())
		} else {
			var err error
			lhs, err = vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.lhsValues[0]), len(tc.lhsValues), proc.Mp())
			require.NoError(t, err)
		}
	} else {
		lhs = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		for i, value := range tc.lhsValues {
			require.NoError(t, vector.AppendBytes(lhs, []byte(value), tc.lhsNulls[i], proc.Mp()))
		}
	}
	defer lhs.Free(proc.Mp())

	var rhs *vector.Vector
	if tc.rhsConst {
		if tc.rhsNulls[0] {
			rhs = vector.NewConstNull(types.T_varchar.ToType(), len(tc.rhsValues), proc.Mp())
		} else {
			var err error
			rhs, err = vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.rhsValues[0]), len(tc.rhsValues), proc.Mp())
			require.NoError(t, err)
		}
	} else {
		rhs = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		for i, value := range tc.rhsValues {
			require.NoError(t, vector.AppendBytes(rhs, []byte(value), tc.rhsNulls[i], proc.Mp()))
		}
	}
	defer rhs.Free(proc.Mp())
	rhs.SetSorted(tc.rhsSorted)

	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(lhs.Length()))
	require.NoError(t, newImplPrefixIn().doPrefixIn(
		[]*vector.Vector{lhs, rhs}, result, proc, lhs.Length(),
	))

	actual := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())
	for i := range tc.lhsValues {
		require.Equal(t, tc.wantNulls[i], result.GetResultVector().GetNulls().Contains(uint64(i)), "row %d NULL", i)
		if !tc.wantNulls[i] {
			require.Equal(t, tc.want[i], actual[i], "row %d value", i)
		}
	}
}

func TestPrefixInConstantCandidate(t *testing.T) {
	for _, sorted := range []bool{false, true} {
		for _, tc := range []struct {
			prefix string
			want   []bool
		}{
			{prefix: "aa", want: []bool{true, false, true}},
			{prefix: "", want: []bool{true, true, true}},
		} {
			t.Run(fmt.Sprintf("sorted=%v/prefix=%q", sorted, tc.prefix), func(t *testing.T) {
				runPrefixInNullContractCase(t, prefixInNullContractCase{
					lhsValues: []string{"aa12", "bb22", "aa33"}, lhsNulls: []bool{false, false, false},
					rhsValues: []string{tc.prefix, tc.prefix, tc.prefix}, rhsNulls: []bool{false, false, false},
					rhsConst: true, rhsSorted: sorted, want: tc.want, wantNulls: []bool{false, false, false},
				})
			})
		}
	}
}

func TestPrefixInAllNullCandidate(t *testing.T) {
	for _, constant := range []bool{false, true} {
		t.Run(fmt.Sprintf("constant=%v", constant), func(t *testing.T) {
			runPrefixInNullContractCase(t, prefixInNullContractCase{
				lhsValues: []string{"aa12", "bb22", "aa33"}, lhsNulls: []bool{false, false, false},
				rhsValues: []string{"", "", ""}, rhsNulls: []bool{true, true, true}, rhsConst: constant,
				wantNulls: []bool{true, true, true},
			})
		})
	}
}

func TestPrefixInMixedNullCandidate(t *testing.T) {
	for _, sorted := range []bool{false, true} {
		for _, tc := range []struct {
			prefix    string
			want      []bool
			wantNulls []bool
		}{
			{prefix: "a", want: []bool{true, false, false}, wantNulls: []bool{false, true, true}},
			{prefix: "z", want: []bool{false, false, false}, wantNulls: []bool{true, true, true}},
		} {
			t.Run(fmt.Sprintf("sorted=%v/prefix=%s", sorted, tc.prefix), func(t *testing.T) {
				rhsValues := []string{tc.prefix, ""}
				rhsNulls := []bool{false, true}
				if sorted {
					rhsValues = []string{"", tc.prefix}
					rhsNulls = []bool{true, false}
				}
				runPrefixInNullContractCase(t, prefixInNullContractCase{
					lhsValues: []string{"aa12", "bb22", ""},
					lhsNulls:  []bool{false, false, true},
					rhsValues: rhsValues,
					rhsNulls:  rhsNulls,
					rhsSorted: sorted,
					want:      tc.want,
					wantNulls: tc.wantNulls,
				})
			})
		}
	}
}

func TestPrefixInConstantLHS(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lhsValue  string
		lhsNull   bool
		rhsValues []string
		rhsNulls  []bool
		want      bool
		wantNull  bool
	}{
		{name: "null_lhs", lhsNull: true, rhsValues: []string{"a"}, rhsNulls: []bool{false}, wantNull: true},
		{name: "match", lhsValue: "aa12", rhsValues: []string{"a"}, rhsNulls: []bool{false}, want: true},
		{name: "no_match", lhsValue: "bb22", rhsValues: []string{"z"}, rhsNulls: []bool{false}},
		{name: "mixed_null_no_match", lhsValue: "bb22", rhsValues: []string{"a", ""}, rhsNulls: []bool{false, true}, wantNull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runPrefixInNullContractCase(t, prefixInNullContractCase{
				lhsValues: []string{tc.lhsValue, tc.lhsValue, tc.lhsValue},
				lhsNulls:  []bool{tc.lhsNull, tc.lhsNull, tc.lhsNull},
				lhsConst:  true,
				rhsValues: tc.rhsValues,
				rhsNulls:  tc.rhsNulls,
				want:      []bool{tc.want, tc.want, tc.want},
				wantNulls: []bool{tc.wantNull, tc.wantNull, tc.wantNull},
			})
		})
	}
}

func TestPrefixInEmptyCandidatePreservesLHSNull(t *testing.T) {
	runPrefixInNullContractCase(t, prefixInNullContractCase{
		lhsValues: []string{"aa12", "bb22", ""},
		lhsNulls:  []bool{false, false, true},
		rhsValues: []string{},
		rhsNulls:  []bool{},
		want:      []bool{false, false, false},
		wantNulls: []bool{false, false, true},
	})
}

func TestPrefixInEmptyInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	lhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer lhs.Free(proc.Mp())
	rhs := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	defer rhs.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(0))
	require.NoError(t, newImplPrefixIn().doPrefixIn(
		[]*vector.Vector{lhs, rhs}, result, proc, 0,
	))
	require.NoError(t, prefixInRow([]*vector.Vector{lhs, rhs}, result, proc, 0))
	require.NoError(t, prefixInRow([]*vector.Vector{lhs, rhs, rhs}, result, proc, 0))
	require.Zero(t, result.GetResultVector().Length())
}
