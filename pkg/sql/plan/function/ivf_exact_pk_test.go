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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestIvfExactPKIn(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	eval, reset, free, _ := newIvfExactPKIn()
	defer func() { require.NoError(t, free()) }()
	run := func(t *testing.T, probe, keys *vector.Vector, want []bool) {
		t.Helper()
		defer probe.Free(mp)
		defer keys.Free(mp)
		data, err := keys.MarshalBinary()
		require.NoError(t, err)
		param, err := vector.NewConstBytes(types.T_text.ToType(), data, probe.Length(), mp)
		require.NoError(t, err)
		defer param.Free(mp)
		res := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
		defer res.Free()
		require.NoError(t, res.PreExtendAndReset(probe.Length()))
		require.NoError(t, eval([]*vector.Vector{probe, param}, res, proc, probe.Length(), nil))
		require.Equal(t, want, vector.MustFixedColNoTypeCheck[bool](res.GetResultVector()))
		require.NoError(t, reset())
	}

	t.Run("binary and null", func(t *testing.T) {
		bin := types.T_varbinary.ToType()
		key := []byte{0, 0x27, 0x5c, 0x80, 0xff}
		build := vector.NewVec(bin)
		probe := vector.NewVec(bin)
		require.NoError(t, vector.AppendBytesList(build, [][]byte{key, {1}}, []bool{false, true}, mp))
		require.NoError(t, vector.AppendBytesList(probe, [][]byte{{1}, key, key, {0, 0x27, 0x5c, 0x80}}, []bool{false, false, true, false}, mp))
		run(t, probe, build, []bool{false, true, false, false})
	})
	t.Run("scaled float and signed zero", func(t *testing.T) {
		typ := types.New(types.T_float32, 8, 2)
		probe, build := vector.NewVec(typ), vector.NewVec(typ)
		selected, other := math.Float32frombits(0x7fc00001), math.Float32frombits(0x7fc00002)
		negativeZero := float32(math.Copysign(0, -1))
		require.NoError(t, vector.AppendFixedList(build, []float32{1.231, negativeZero, selected}, nil, mp))
		require.NoError(t, vector.AppendFixedList(probe, []float32{1.231, 1.234, 1.236, negativeZero, 0, selected, other}, nil, mp))
		run(t, probe, build, []bool{true, false, false, true, false, true, false})
	})
	t.Run("double keys", func(t *testing.T) {
		typ := types.T_float64.ToType()
		probe, build := vector.NewVec(typ), vector.NewVec(typ)
		selected, other := math.Float64frombits(0x7ff8000000000001), math.Float64frombits(0x7ff8000000000002)
		require.NoError(t, vector.AppendFixedList(build, []float64{math.SmallestNonzeroFloat64, 0, selected}, nil, mp))
		require.NoError(t, vector.AppendFixedList(probe, []float64{math.SmallestNonzeroFloat64, 1e90, 0, math.Copysign(0, -1), selected, other}, nil, mp))
		run(t, probe, build, []bool{true, false, true, false, true, false})
	})
}

func TestIvfExactPKRejectsMalformedOrWrongDomain(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.New(types.T_decimal128, 38, 6)
	keys := vector.NewVec(typ)
	defer keys.Free(mp)
	require.NoError(t, vector.AppendFixed(keys, types.Decimal128{B0_63: 51}, false, mp))
	bytes, err := keys.MarshalBinary()
	require.NoError(t, err)

	_, err = ivfKeyMatcher(bytes[:len(bytes)-1], typ)
	require.Error(t, err)
	_, err = ivfKeyMatcher(bytes, types.T_int64.ToType())
	require.ErrorContains(t, err, "incompatible type or shape")
	_, err = ivfKeyMatcher(bytes, types.New(types.T_decimal128, 38, 4))
	require.ErrorContains(t, err, "incompatible type or shape")
}
