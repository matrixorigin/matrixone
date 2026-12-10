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

package docfilter

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestExactKeysGloballySortedChunks(t *testing.T) {
	mp := mpool.MustNewZero()
	var chunks [][]byte
	const count = 8192*2 + 1
	for start := 0; start < count; start += 8192 {
		func() {
			v := vector.NewVec(types.T_varchar.ToType(), mp)
			defer v.Free(mp)
			for row := start; row < min(start+8192, count); row++ {
				require.NoError(t, vector.AppendBytes(v, []byte(fmt.Sprintf("key-%06d", count-row-1)), false, mp))
			}
			data, err := v.MarshalBinary()
			require.NoError(t, err)
			chunks = append(chunks, data)
		}()
	}
	released := 0
	keys, err := keycodec.NewKeyPayload(context.Background(), chunks, 0, func() { released++ })
	require.NoError(t, err)
	admission := &recordingMemoryAdmission{grant: true}
	f, err := NewExactKeys(context.Background(), keys, types.T_varchar.ToType(), admission)
	require.NoError(t, err)
	defer f.Free()
	keys.Release() // the message-board owner can retire before readers finish
	require.Zero(t, released)
	require.True(t, f.Exact())
	for row := 0; row < count; row++ {
		require.True(t, f.Test([]byte(fmt.Sprintf("key-%06d", row))), "key %d", row)
	}
	require.False(t, f.Test([]byte("key-999999")))
	share := f.Share()
	require.NotNil(t, share)
	f.Free()
	require.True(t, share.Test([]byte("key-008192")))
	share.Free()
	require.Equal(t, 1, released)
	require.ElementsMatch(t, admission.acquired, admission.released)
	require.Zero(t, mp.CurrNB())
}

func TestExactKeysUsesPrimaryKeyDomain(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_varchar.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendBytes(v, []byte("char-key "), false, mp))
	data, err := v.MarshalBinary()
	require.NoError(t, err)
	keys, err := keycodec.NewKeyPayload(context.Background(), [][]byte{data}, 0, nil)
	require.NoError(t, err)
	defer keys.Release()
	f, err := NewExactKeys(context.Background(), keys, types.T_char.ToType(), nil)
	require.NoError(t, err)
	defer f.Free()
	require.True(t, f.Test([]byte("char-key")))
	require.True(t, f.Test([]byte("char-key    ")))
	require.False(t, f.Test([]byte("different")))
}

func TestExactKeysFloatNullAndCancellation(t *testing.T) {
	mp := mpool.MustNewZero()
	v := vector.NewVec(types.T_float64.ToType(), mp)
	defer v.Free(mp)
	require.NoError(t, vector.AppendFixedList(v, []float64{math.Copysign(0, -1), math.NaN(), 10, 99}, []bool{false, false, false, true}, mp))
	data, err := v.MarshalBinary()
	require.NoError(t, err)
	keys, err := keycodec.NewKeyPayload(context.Background(), [][]byte{data}, 0, nil)
	require.NoError(t, err)
	defer keys.Release()
	f, err := NewExactKeys(context.Background(), keys, types.T_float64.ToType(), nil)
	require.NoError(t, err)
	defer f.Free()
	require.True(t, f.Test(types.EncodeFixed(float64(0))))
	require.True(t, f.Test(types.EncodeFixed(math.Copysign(0, -1))))
	require.False(t, f.Test(types.EncodeFixed(math.NaN())))
	require.False(t, f.Test(types.EncodeFixed(float64(99))))
	require.Equal(t, []uint8{1, 0, 1, 0}, f.TestVector(v, nil), "ordinary float equality still excludes NaN")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	admission := &recordingMemoryAdmission{grant: true}
	_, err = NewExactKeys(ctx, keys, types.T_float64.ToType(), admission)
	require.ErrorIs(t, err, context.Canceled)
	require.ElementsMatch(t, admission.acquired, admission.released)
}

func TestExactSerialFloatKeysPreserveStoredIdentity(t *testing.T) {
	for _, tc := range []struct {
		typ  types.T
		bits [4]uint64 // +0, -0, and two different NaN payloads
	}{
		{types.T_float32, [4]uint64{0, 0x80000000, 0x7fc00001, 0x7fc00002}},
		{types.T_float64, [4]uint64{0, 0x8000000000000000, 0x7ff8000000000001, 0x7ff8000000000002}},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			ctx := context.Background()
			mp := mpool.MustNewZero()
			packedType := types.T_varchar.ToType()
			packedType.Charset = types.CharsetBinary
			keys := vector.NewVec(packedType, mp)
			defer keys.Free(mp)
			var scratch [9]byte
			packer := types.NewPackerWithFixedBuffer(scratch[:])
			// The candidate's raw FLOAT/DOUBLE bytes and the producer's SERIAL(pk)
			// representation are deliberately different inputs to the same filter.
			for _, i := range []int{1, 2} {
				packer.Reset()
				if tc.typ == types.T_float32 {
					packer.EncodeFloat32(math.Float32frombits(uint32(tc.bits[i])))
				} else {
					packer.EncodeFloat64(math.Float64frombits(tc.bits[i]))
				}
				require.NoError(t, vector.AppendBytes(keys, packer.GetBuf(), false, mp))
			}
			require.NoError(t, vector.AppendBytes(keys, nil, true, mp), "NULL is not a malformed serial key")
			data, err := keys.MarshalBinary()
			require.NoError(t, err)
			payload, err := keycodec.NewKeyPayload(ctx, [][]byte{data}, 0, nil)
			require.NoError(t, err)
			defer payload.Release()
			f, err := NewExactSerialFloatKeys(ctx, payload, tc.typ, nil)
			require.NoError(t, err)
			defer f.Free()
			require.True(t, f.Exact())
			for i, bits := range tc.bits {
				raw := types.EncodeFixed(bits)
				if tc.typ == types.T_float32 {
					raw = types.EncodeFixed(uint32(bits))
				}
				require.Equalf(t, i == 1 || i == 2, f.Test(raw), "stored bits: %x", bits)
				require.Zero(t, testing.AllocsPerRun(10, func() { f.Test(raw) }))
			}
			require.False(t, f.Test([]byte{0}), "wrong physical width")
			probe := vector.NewVec(tc.typ.ToType(), mp)
			defer probe.Free(mp)
			for _, bits := range []uint64{tc.bits[0], tc.bits[1], tc.bits[2], tc.bits[3], tc.bits[2]} {
				if tc.typ == types.T_float32 {
					err = vector.AppendFixed(probe, math.Float32frombits(uint32(bits)), false, mp)
				} else {
					err = vector.AppendFixed(probe, math.Float64frombits(bits), false, mp)
				}
				require.NoError(t, err)
			}
			probe.SetNull(4) // backing bits match; NULL must still be a miss
			var constant *vector.Vector
			if tc.typ == types.T_float32 {
				constant, err = vector.NewConstFixed(tc.typ.ToType(), math.Float32frombits(uint32(tc.bits[2])), 3, mp)
			} else {
				constant, err = vector.NewConstFixed(tc.typ.ToType(), math.Float64frombits(tc.bits[2]), 3, mp)
			}
			require.NoError(t, err)
			defer constant.Free(mp)
			check := func(v *vector.Vector, want []uint8, isNull func(int) bool) {
				t.Helper()
				require.Equal(t, want, f.TestVector(v, nil))
				calls := 0
				require.Equal(t, want, f.TestVector(v, func(hit, null bool, row int) {
					require.Equal(t, calls, row)
					require.Equal(t, want[row] != 0, hit)
					require.Equal(t, isNull(row), null)
					calls++
				}))
				require.Equal(t, len(want), calls)
			}
			check(probe, []uint8{0, 1, 1, 0, 0}, func(i int) bool { return i == 4 })
			check(constant, []uint8{1, 1, 1}, func(int) bool { return false })
			for _, n := range []int{0, 3} {
				v := vector.NewConstNull(tc.typ.ToType(), n, mp)
				check(v, make([]uint8, n), func(int) bool { return true })
				v.Free(mp)
			}

			raw := vector.NewVec(packedType, mp)
			defer raw.Free(mp)
			require.NoError(t, vector.AppendBytes(raw, constant.GetRawBytesAt(0), false, mp))
			require.NoError(t, vector.AppendBytes(raw, []byte{0}, false, mp))
			check(raw, []uint8{1, 0}, func(int) bool { return false })
			short := vector.NewVec(types.T_uint16.ToType(), mp)
			defer short.Free(mp)
			require.NoError(t, vector.AppendFixed(short, uint16(0), false, mp))
			check(short, []uint8{0}, func(int) bool { return false })
		})
	}
}

// Measure the required PRE domain build, not just one tuple decode or a Top-K probe.
func BenchmarkExactSerialFloatDomain(b *testing.B) {
	benchmarkExactSerialFloat(b, false)
}

// Measure a storage PK-filter scan separately from construction of its candidate set.
func BenchmarkExactSerialFloatTestVector(b *testing.B) {
	benchmarkExactSerialFloat(b, true)
}

func benchmarkExactSerialFloat(b *testing.B, scan bool) {
	for _, typ := range []types.T{types.T_float32, types.T_float64} {
		b.Run(typ.String(), func(b *testing.B) {
			ctx := context.Background()
			mp := mpool.MustNewZero()
			packed := types.T_varchar.ToType()
			packed.Charset = types.CharsetBinary
			v := vector.NewVec(packed, mp)
			defer v.Free(mp)
			var scratch [9]byte
			p := types.NewPackerWithFixedBuffer(scratch[:])
			for i := range keycodec.KeyChunkRows {
				p.Reset()
				if typ == types.T_float32 {
					p.EncodeFloat32(float32(i))
				} else {
					p.EncodeFloat64(float64(i))
				}
				require.NoError(b, vector.AppendBytes(v, p.GetBuf(), false, mp))
			}
			data, err := v.MarshalBinary()
			require.NoError(b, err)
			keys, err := keycodec.NewKeyPayload(ctx, [][]byte{data}, 0, nil)
			require.NoError(b, err)
			defer keys.Release()
			b.ReportAllocs()
			if scan {
				f, err := NewExactSerialFloatKeys(ctx, keys, typ, nil)
				require.NoError(b, err)
				defer f.Free()
				probe := vector.NewVec(typ.ToType(), mp)
				defer probe.Free(mp)
				for i := range keycodec.KeyChunkRows {
					// Interleave hits and misses in a repeatable block of finite keys.
					value := float64(i) + float64(i%2)/2
					if typ == types.T_float32 {
						require.NoError(b, vector.AppendFixed(probe, float32(value), false, mp))
					} else {
						require.NoError(b, vector.AppendFixed(probe, value, false, mp))
					}
				}
				for b.Loop() {
					f.TestVector(probe, nil)
				}
				return
			}
			for b.Loop() {
				f, err := NewExactSerialFloatKeys(ctx, keys, typ, nil)
				if err != nil {
					b.Fatal(err)
				}
				f.Free()
			}
		})
	}
}

func TestExactSerialFloatKeysAcrossChunksAndMalformed(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	packedType := types.T_varchar.ToType()
	packedType.Charset = types.CharsetBinary
	encodeChunk := func(t *testing.T, rows int, key func(int) []byte) []byte {
		t.Helper()
		v := vector.NewVec(packedType, mp)
		defer v.Free(mp)
		for i := range rows {
			require.NoError(t, vector.AppendBytes(v, key(i), false, mp))
		}
		data, err := v.MarshalBinary()
		require.NoError(t, err)
		return data
	}
	var scratch [9]byte
	packer := types.NewPackerWithFixedBuffer(scratch[:])
	encodeBits := func(bits uint64) []byte {
		packer.Reset()
		packer.EncodeFloat64(math.Float64frombits(bits))
		return packer.GetBuf()
	}
	const n = keycodec.KeyChunkRows
	const negativeZero = uint64(1) << 63
	t.Run("mixed chunks", func(t *testing.T) {
		// Sort and merge reversed unsigned values, then cross the output chunk
		// boundary with the raw sign bit and a negative normal value.
		second := []uint64{negativeZero, 1, math.Float64bits(-1)}
		chunks := [][]byte{
			encodeChunk(t, n, func(i int) []byte { return encodeBits(uint64(2 * (n - i))) }),
			encodeChunk(t, len(second), func(i int) []byte { return encodeBits(second[i]) }),
		}
		keys, err := keycodec.NewKeyPayload(ctx, chunks, 0, nil)
		require.NoError(t, err)
		defer keys.Release()
		f, err := NewExactSerialFloatKeys(ctx, keys, types.T_float64, nil)
		require.NoError(t, err)
		defer f.Free()
		for bits := uint64(1); bits <= 2*n; bits++ {
			require.Equal(t, bits == 1 || bits&1 == 0, f.Test(types.EncodeFixed(bits)))
		}
		for _, bits := range second {
			require.True(t, f.Test(types.EncodeFixed(bits)))
		}
		require.False(t, f.Test(types.EncodeFixed(uint64(0))))
	})

	t.Run("malformed key releases admission", func(t *testing.T) {
		badTag := bytes.Clone(encodeBits(1))
		badTag[0] = 0xff
		data := encodeChunk(t, 3, func(i int) []byte {
			if i == 1 {
				return badTag
			}
			return encodeBits(uint64(i))
		})
		released := 0
		keys, err := keycodec.NewKeyPayload(ctx, [][]byte{data}, 0, func() { released++ })
		require.NoError(t, err)
		admission := &recordingMemoryAdmission{grant: true}
		f, err := NewExactSerialFloatKeys(ctx, keys, types.T_float64, admission)
		keys.Release()
		require.ErrorContains(t, err, "malformed serialized float key")
		require.Nil(t, f)
		require.Equal(t, 1, released)
		require.NotEmpty(t, admission.acquired)
		require.ElementsMatch(t, admission.acquired, admission.released)
	})
	require.Zero(t, mp.CurrNB())
}
