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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestNumericPrefixComparisonCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	src := types.T_varchar.ToType()
	dst := types.New(types.T_decimal128, 22, 1)
	ordinary, err := GetFunctionByName(proc.Ctx, "cast", []types.Type{src, dst})
	require.NoError(t, err)
	require.Equal(t, EncodeOverloadID(CAST, 0), ordinary.GetEncodedOverloadID())
	input := vector.NewVec(src)
	defer input.Free(mp)
	target := vector.NewConstNull(dst, 1, mp)
	defer target.Free(mp)
	// Only the ordering relative to a representable peer is observable.
	cases := []struct {
		text, peer string
		cmp        int
	}{
		{"9007199254740993", "9007199254740992", 1},
		{"  +9.007199254740993e15xyz", "9007199254740993", 0},
		{"18446744073709551615,x", "18446744073709551615", 0},
		{"-9223372036854775808", "-9223372036854775808", 0},
		{"1.000000000000000000000001", "1", 1},
		{"-1.999999999999999999999999", "-2", 1},
		{"-1e-200", "0", -1},
		{"1e200", "18446744073709551615", 1},
		{"-1e200", "-9223372036854775808", -1},
		{strings.Repeat("0", 100) + "23.00", "23", 0},
		{"0." + strings.Repeat("0", 1001) + "1e1002", "1", 0},
		{"1e+", "1", 0},
		{"abc", "0", 0},
		{"", "0", 0},
	}
	for _, tc := range cases {
		require.NoError(t, vector.AppendBytes(input, []byte(tc.text), false, mp))
	}
	require.NoError(t, vector.AppendBytes(input, nil, true, mp))
	out, err := RunFunctionDirectly(proc, EncodeOverloadID(CAST, NumericPrefixCastOverload), []*vector.Vector{input, target}, input.Length())
	require.NoError(t, err)
	defer out.Free(mp)
	values := vector.MustFixedColNoTypeCheck[types.Decimal128](out)
	for i, tc := range cases {
		peer, err := types.ParseDecimal128(tc.peer, dst.Width, dst.Scale)
		require.NoError(t, err)
		require.Equal(t, tc.cmp, values[i].Compare(peer), tc.text)
	}
	require.True(t, out.GetNulls().Contains(uint64(len(cases))))
}
