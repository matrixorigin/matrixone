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
	"slices"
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

func marshalExactStringKeys(tb testing.TB, mp *mpool.MPool, typ types.Type, rows []string, nullRows ...int) []byte {
	tb.Helper()
	v := vector.NewVec(typ, mp)
	defer v.Free(mp)
	for i, row := range rows {
		require.NoError(tb, vector.AppendBytes(v, []byte(row), slices.Contains(nullRows, i), mp))
	}
	data, err := v.MarshalBinary()
	require.NoError(tb, err)
	return data
}

func TestExactVarcharBytewiseMembership(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	typ := types.T_varchar.ToType()
	const longKey = "same-prefix-out-of-line-abcdefghijklmnopqrstuvwxyz-"
	first := []string{"\xff\x00", longKey + "z", "", "a\x00", "\x80", "ab\x00c", "abc\x00"}
	second := []string{longKey + "a", "\xff", "abc", "a", longKey + "z", "a\x00\x00\x00"}
	open := func(chunks ...[]byte) MembershipFilter {
		t.Helper()
		keys, err := keycodec.NewKeyPayload(ctx, chunks, 0, nil)
		require.NoError(t, err)
		defer keys.Release()
		f, err := NewExactKeys(ctx, keys, typ, nil)
		require.NoError(t, err)
		t.Cleanup(f.Free)
		return f
	}
	f := open(
		marshalExactStringKeys(t, mp, typ, first),
		marshalExactStringKeys(t, mp, typ, second),
		marshalExactStringKeys(t, mp, typ, []string{""}, 0),
	)

	want := make(map[string]bool)
	for _, key := range slices.Concat(first, second) {
		want[key] = true
	}
	misses := []string{"\x00", "a\x00\x00", "abc\x00\x00", "abc ", "ab\x00d", "same", longKey, longKey + "m", "\x7f", "\xfe", "\xff\xff"}
	for _, probe := range slices.Concat(first, second, misses) {
		require.Equalf(t, want[probe], f.Test([]byte(probe)), "probe %q", probe)
	}
	require.False(t, open(marshalExactStringKeys(t, mp, typ, []string{""}, 0)).Test(nil), "NULL is not an empty string")
}

func TestExactKeysUsesPrimaryKeyDomain(t *testing.T) {
	mp := mpool.MustNewZero()
	// Equivalent CHAR probes must not be rejected by unequal four-byte prefixes.
	data := marshalExactStringKeys(t, mp, types.T_varchar.ToType(), []string{"a   "})
	keys, err := keycodec.NewKeyPayload(context.Background(), [][]byte{data}, 0, nil)
	require.NoError(t, err)
	defer keys.Release()
	f, err := NewExactKeys(context.Background(), keys, types.T_char.ToType(), nil)
	require.NoError(t, err)
	defer f.Free()
	require.True(t, f.Test([]byte("a")))
	require.True(t, f.Test([]byte("a    ")))
	require.False(t, f.Test([]byte("different")))
}

func TestExactVarcharUnicodeMatchesComparator(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	typ := types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8MB4UnicodeCI)
	stored := []string{"Z", "\u00c9", "\u00df", "resume"}
	data := marshalExactStringKeys(t, mp, types.T_varchar.ToType(), stored)
	keys, err := keycodec.NewKeyPayload(ctx, [][]byte{data}, 0, nil)
	require.NoError(t, err)
	defer keys.Release()
	f, err := NewExactKeys(ctx, keys, typ, nil)
	require.NoError(t, err)
	defer f.Free()
	for _, probe := range []string{"e", "E", "\u00e9", "z", "SS", "r\u00e9sum\u00e9", "x", "", "\xff"} {
		value := []byte(probe)
		want := slices.ContainsFunc(stored, func(key string) bool {
			return types.CompareStringValues(typ, []byte(key), value) == 0
		})
		require.Equalf(t, want, f.Test(value), "probe %q", probe)
	}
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
		})
	}
}

// Run unchanged on the baseline and candidate. Both distributions use two
// chunks of equal-length keys, with the same deterministic 50/50 probe mix.
func BenchmarkExactVarcharMembership(b *testing.B) {
	ctx := context.Background()
	typ := types.T_varchar.ToType()
	const n = 2 * keycodec.KeyChunkRows
	for _, name := range []string{"varied-prefix", "shared-prefix"} {
		b.Run(name, func(b *testing.B) {
			key := func(i int) string {
				suffix := uint32(i) * 2654435761
				prefix := suffix
				if name == "shared-prefix" {
					prefix = 0x12345678
				}
				return fmt.Sprintf("%08x%08x-membership-key", prefix, suffix)
			}
			mp := mpool.MustNewZero()
			var chunks [][]byte
			for start := 0; start < n; start += keycodec.KeyChunkRows {
				rows := make([]string, keycodec.KeyChunkRows)
				for i := range rows {
					rows[i] = key(2 * (start + i))
				}
				chunks = append(chunks, marshalExactStringKeys(b, mp, typ, rows))
			}
			keys, err := keycodec.NewKeyPayload(ctx, chunks, 0, nil)
			require.NoError(b, err)
			defer keys.Release()
			b.Run("build", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					f, err := NewExactKeys(ctx, keys, typ, nil)
					if err != nil {
						b.Fatal(err)
					}
					f.Free()
				}
			})
			b.Run("probe", func(b *testing.B) {
				f, err := NewExactKeys(ctx, keys, typ, nil)
				require.NoError(b, err)
				defer f.Free()
				var probes [256][]byte
				for i := range probes {
					probes[i] = []byte(key(2*((i*997)%n) + i%2))
					require.Equal(b, i%2 == 0, f.Test(probes[i]))
				}
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					f.Test(probes[i%len(probes)])
					i++
				}
			})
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
