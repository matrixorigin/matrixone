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

package objectio

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
)

func encodeTestLZ4Block(t testing.TB, raw []byte) []byte {
	t.Helper()
	src, err := compress.Compress(raw, make([]byte, lz4.CompressBlockBound(len(raw))), compress.Lz4)
	require.NoError(t, err)
	require.NotEmpty(t, src)
	return src
}

func TestDecodeLZ4Block(t *testing.T) {
	const threshold = 64 << 10
	raw := bytes.Repeat([]byte("abcde"), threshold/5+1)[:threshold+1]
	for _, size := range []int{threshold - 1, threshold, threshold + 1} {
		src := encodeTestLZ4Block(t, raw[:size])
		dst := make([]byte, size)
		n, err := decodeLZ4Block(src, dst)
		require.NoError(t, err)
		require.Equal(t, size, n)
		require.Equal(t, raw[:size], dst)
	}

	src := encodeTestLZ4Block(t, raw)
	dst := make([]byte, threshold)
	_, err := decodeLZ4Block(src, dst)
	require.ErrorIs(t, err, lz4.ErrInvalidSourceShortBuffer)
	_, err = decodeLZ4Block(src[:len(src)-1], make([]byte, len(raw)))
	require.ErrorIs(t, err, lz4.ErrInvalidSourceShortBuffer)

	// A short final literal sequence is accepted by the original Go decoder
	// but violates liblz4's five-final-literals rule.
	n, err := decodeLZ4Block([]byte{0x10, 'a', 1, 0, 0x10, 'b'}, dst)
	require.NoError(t, err)
	require.Equal(t, "aaaaab", string(dst[:n]))
}

func TestLZ4CorruptMatchReleasesBuffer(t *testing.T) {
	// One literal, a match of size-9 bytes, and eight final literals.
	// Both corruptions below still produce the expected size in stock liblz4.
	const size = 64 << 10
	const extra = size - 9 - 19 // match length beyond the inline 4+15
	src := slices.Concat(
		[]byte{0x1f, 'a', 1, 0},
		bytes.Repeat([]byte{255}, extra/255),
		[]byte{extra % 255, 0x80, 1, 2, 3, 4, 5, 6, 7, 8},
	)
	dst := make([]byte, size)
	n, err := decodeLZ4Block(src, dst)
	require.NoError(t, err)
	require.Equal(t, size, n)

	for _, tc := range []struct {
		name  string
		index int
	}{{"zero offset", 2}, {"match in final token", len(src) - 9}} {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := bytes.Clone(src)
			corrupt[tc.index] ^= 1
			var releases atomic.Int32
			alloc := &trackingCacheDataAllocator{data: &releaseTrackingData{releases: &releases, bytes: dst}}
			ext := NewExtent(compress.Lz4, 0, uint32(len(corrupt)), size)
			data, err := DecompressColumnExtent(t.Context(), corrupt, ext, alloc)
			require.ErrorIs(t, err, lz4.ErrInvalidSourceShortBuffer)
			require.Nil(t, data)
			require.Equal(t, int32(1), releases.Load())
		})
	}
}

func BenchmarkLZ4ColumnExtent(b *testing.B) {
	// Alternate repeated text and unique values, or use high entropy values
	// to exercise the literal-heavy case. Compare with -tags mo_purego_lz4.
	for _, tc := range []struct {
		name string
		rows int
		text bool
	}{{"small", 512, true}, {"text", 8192, true}, {"binary", 8192, false}} {
		b.Run(tc.name, func(b *testing.B) {
			raw := make([]byte, tc.rows*56)
			rng := rand.New(rand.NewPCG(1, 2))
			for i := 0; i < len(raw); i += 8 {
				binary.LittleEndian.PutUint64(raw[i:], rng.Uint64())
			}
			if tc.text {
				for i := 0; i < len(raw); i += 56 {
					copy(raw[i:], "a repeated prefix for each row: ")
				}
			}
			src := encodeTestLZ4Block(b, raw)
			ext := NewExtent(compress.Lz4, 0, uint32(len(src)), uint32(len(raw)))
			alloc := fileservice.DefaultCacheDataAllocator()
			ctx := b.Context()
			data, err := DecompressColumnExtent(ctx, src, ext, alloc)
			require.NoError(b, err)
			equal := bytes.Equal(raw, data.Bytes())
			data.Release()
			require.True(b, equal)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				data, err := DecompressColumnExtent(ctx, src, ext, alloc)
				if err != nil {
					b.Fatal(err)
				}
				data.Release()
			}
		})
	}
}
