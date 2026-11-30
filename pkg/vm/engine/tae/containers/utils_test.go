// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package containers

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/stretchr/testify/require"
)

func TestOneSchemaBatchBuffer(t *testing.T) {
	mp := mpool.MustNewZero()

	attr := []string{"a", "b", "c"}
	typs := []types.Type{types.T_int16.ToType(), types.T_int32.ToType(), types.T_int64.ToType()}

	buffer := NewOneSchemaBatchBuffer(mpool.GB, attr, typs, false)
	require.NotNil(t, buffer)

	var bats []*batch.Batch
	for i := 0; i < 10; i++ {
		bat := buffer.FetchWithTypes(typs, mp)
		bats = append(bats, bat)
		require.NotNil(t, bat)
	}

	for i := range bats {
		buffer.Putback(bats[i], mp)
	}

	bats = bats[:0]
	for i := 0; i < 10; i += 2 {
		bat := buffer.FetchWithTypes(typs, mp)
		require.NotNil(t, bat)
		bats = append(bats, bat)

		bat = buffer.Fetch(mp)
		require.NotNil(t, bat)
		bats = append(bats, bat)
	}

	for i := range bats {
		buffer.Putback(bats[i], mp)
	}

}

func TestGeneralBatchBuffer1(t *testing.T) {
	mp := mpool.MustNewZero()
	buffer := NewGeneralBatchBuffer(mpool.KB*2, false, 1024, 4096)

	typs1 := []types.Type{types.T_int64.ToType(), types.T_int64.ToType(), types.T_char.ToType()}

	typs2 := []types.Type{types.T_int64.ToType(), types.T_char.ToType(), types.T_int64.ToType()}

	bat1 := buffer.FetchWithTypes(typs1, mp)
	require.NotNil(t, bat1)
	curr, high, _, _ := buffer.Usage()
	require.Equal(t, 0, curr)
	require.Equal(t, 0, high)

	// one row size attrs1: 8+8+32=48 bytes
	varlenVal := []byte("11111111111111111111111111111111") // 32 bytes
	for i := 0; i < 100; i++ {
		err := vector.AppendFixed(bat1.Vecs[0], int64(i), false, mp)
		require.NoError(t, err)
		err = vector.AppendFixed(bat1.Vecs[1], int64(i), false, mp)
		require.NoError(t, err)
		err = vector.AppendBytes(bat1.Vecs[2], varlenVal, false, mp)
		require.NoError(t, err)
	}
	buffer.Putback(bat1, mp)

	curr, high, _, _ = buffer.Usage()
	require.Equal(t, 2048, curr)
	require.Equal(t, 2048, high)

	bat2 := buffer.FetchWithTypes(typs2, mp)

	require.Equal(t, 1024, bat2.Vecs[0].Allocated())
	require.Equal(t, 1024, bat2.Vecs[2].Allocated())

	buffer.Putback(bat2, mp)
	require.Equal(t, 2048, curr)
	require.Equal(t, 2048, high)

	buffer.Close(mp) // no panic
	require.Equal(t, int64(0), mp.CurrNB())
}

// TestNarrowArrayValue covers getNonNullValue + UpdateValue for the narrow
// vector array types (vecbf16/vecf16/vecint8/vecuint8). Both switch on the
// element type and previously listed only vecf32/vecf64, so a narrow array
// panicked ("No Support" / "not supported"). All array types are varlen byte
// storage, so the round-trip is read/update as raw bytes.
func TestNarrowArrayValue(t *testing.T) {
	mp := mpool.MustNewZero()

	cases := []struct {
		oid     types.T
		initial []byte
		updated []byte
	}{
		{types.T_array_float16,
			types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{1, 2, 3})),
			types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{4, 5, 6}))},
		{types.T_array_bf16,
			types.ArrayToBytes(types.Float32ToBF16Slice([]float32{1, 2, 3})),
			types.ArrayToBytes(types.Float32ToBF16Slice([]float32{4, 5, 6}))},
		{types.T_array_int8,
			types.ArrayToBytes([]int8{1, 2, 3}), types.ArrayToBytes([]int8{4, 5, 6})},
		{types.T_array_uint8,
			types.ArrayToBytes([]uint8{1, 2, 3}), types.ArrayToBytes([]uint8{4, 5, 6})},
	}

	for _, c := range cases {
		vec := vector.NewVec(types.New(c.oid, 3, 0), mp)
		require.NoError(t, vector.AppendBytes(vec, c.initial, false, mp))

		// read back (was panic "No Support")
		require.Equal(t, c.initial, getNonNullValue(vec, 0).([]byte), c.oid.String())

		// update in place (was panic "not supported"), then read back the new value
		UpdateValue(vec, 0, c.updated, false, mp)
		require.Equal(t, c.updated, getNonNullValue(vec, 0).([]byte), c.oid.String())

		vec.Free(mp)
	}
}

func TestCopyBatch(t *testing.T) {
	require.NoError(t, CopyBatch(&batch.Batch{}, nil, nil))

	src := batch.NewWithVectors(2)
	mp1 := mpool.MustNewZero()

	for i := 0; i < 2; i++ {
		typ := types.T_int64.ToType()
		src.Vecs[i].InitVec(typ, mp1)
		for j := 0; j < 100; j++ {
			require.NoError(t, vector.AppendFixed(src.Vecs[i], int64(j), false, mp1))
		}
	}

	src.SetRowCount(100)

	bat := batch.NewWithSize(2)
	defer bat.Clean(mp1)
	require.NoError(t, CopyBatch(src, bat, mp1))
	require.Equal(t, src.RowCount(), bat.RowCount())

	bat.CleanOnlyData()
	require.NoError(t, CopyBatch(src, bat, mp1))
	require.Equal(t, src.RowCount(), bat.RowCount())

	src.Vecs[0].ResetWithSameType()
	src.Vecs[1].ResetWithSameType()
	for i := 0; i < 70000; i++ {
		require.NoError(t, vector.AppendFixed(src.Vecs[0], int64(i), false, mp1))
		require.NoError(t, vector.AppendFixed(src.Vecs[1], int64(i), false, mp1))
	}
	src.SetRowCount(70000)
	defer src.FreeColumns(mp1)

	mp2 := mpool.MustNewZero()
	bat2 := batch.NewWithSize(2)
	defer bat2.Clean(mp2)
	require.NoError(t, CopyBatch(src, bat2, mp2))
	require.Equal(t, 70000, bat2.RowCount())
	require.Equal(t, int64(69999), vector.GetFixedAtNoTypeCheck[int64](bat2.Vecs[1], 69999))
}

func TestApproxSize(t *testing.T) {
	vec := MakeVector(types.T_uint8.ToType(), common.DefaultAllocator)
	defer ReleaseVector(vec)
	for i := 0; i < 1024; i++ {
		vec.MustAppendValue(uint8(i), false)
	}
	t.Log(approxSize(vec))

	svec := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
	defer ReleaseVector(svec)
	sizeCnt := 0
	for i := 0; i < 1024; i++ {
		l := rand.Intn(100)
		sizeCnt += l
		svec.MustAppendValue([]byte(strings.Repeat("x", l)), false)
	}
	t.Log(approxSize(svec), sizeCnt)
}

// Mutating a read-only vector fails instead of copying it.
func TestMutatingReadOnlyPanics(t *testing.T) {
	mp := mpool.MustNewZero()
	owner := vector.NewVec(types.T_int32.ToType(), mp)
	defer owner.Free(mp)
	require.NoError(t, vector.AppendFixed(owner, int32(1), false, mp))
	view, err := owner.Window(0, 1)
	require.NoError(t, err)
	require.Panics(t, func() { view.MustAppendValue(int32(2), false) })
	require.Panics(t, func() { UpdateValue(view, uint32(0), int32(2), false, view.MPool()) })
	require.Error(t, view.ShrinkByRows([]int64{0}, view.MPool()))
	require.Equal(t, int32(1), owner.GetValue(0), "the owner is untouched")
}
