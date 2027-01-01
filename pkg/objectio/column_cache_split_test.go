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

package objectio

import (
	"bytes"
	"context"
	"fmt"
	"math/bits"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/require"
)

// sizeClassAllocator reports jemalloc's size classes, four per doubling, over
// the default allocator, so a column a little over a power of two loses a
// quarter to rounding as it does in a MemCache.
type sizeClassAllocator struct {
	fileservice.CacheDataAllocator
}

func (sizeClassAllocator) BackingSize(size int) int {
	if size <= 16 {
		return 16
	}
	if size&(size-1) == 0 {
		return size
	}
	step := 1 << (bits.Len(uint(size)) - 3)
	return (size + step - 1) / step * step
}

func newSizeClassAllocator() fileservice.CacheDataAllocator {
	return sizeClassAllocator{fileservice.DefaultCacheDataAllocator()}
}

func encodeTestColumn(t *testing.T, vec *vector.Vector) []byte {
	payload, err := vec.MarshalBinary()
	require.NoError(t, err)
	header := EncodeIOEntryHeader(&IOEntryHeader{Type: IOET_ColData, Version: IOET_ColumnData_V2})
	return append(append([]byte(nil), header...), payload...)
}

func compressTestColumn(t *testing.T, encoded []byte) []byte {
	compressed, err := compress.Compress(encoded, make([]byte, lz4.CompressBlockBound(len(encoded))), compress.Lz4)
	require.NoError(t, err)
	return compressed
}

func newTestInt64Column(t *testing.T, mp *mpool.MPool, rows int) *vector.Vector {
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(vec, int64(i*7), false, mp))
	}
	return vec
}

func newTestInlineVarcharColumn(t *testing.T, mp *mpool.MPool, rows int) *vector.Vector {
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendBytes(vec, []byte(fmt.Sprintf("MODE%d", i%7)), false, mp))
	}
	return vec
}

func dataSectionSize(vec *vector.Vector) int {
	return vec.Length() * vec.GetType().TypeSize()
}

// exactAllocator reports no rounding.
type exactAllocator struct {
	fileservice.CacheDataAllocator
}

func (exactAllocator) BackingSize(size int) int {
	return size
}

func requireSameColumn(t *testing.T, want, got *vector.Vector) {
	t.Helper()
	require.Equal(t, want.GetType().Oid, got.GetType().Oid)
	require.Equal(t, want.Length(), got.Length())
	for i := 0; i < want.Length(); i++ {
		require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "row %d", i)
	}
}

// A full block of a fixed or inline-varlen column is cut at its data section,
// in both the compressed and uncompressed constructor paths, and every
// objectio reader decodes the same values from the parts as from the
// contiguous encoding.
func TestColumnCacheDataSplitsFullBlocks(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx := context.Background()
	allocator := newSizeClassAllocator()

	for _, tc := range []struct {
		name      string
		vec       *vector.Vector
		validated bool
	}{
		{"int64", newTestInt64Column(t, mp, 8192), false},
		{"varchar", newTestInlineVarcharColumn(t, mp, 8192), true},
	} {
		encoded := encodeTestColumn(t, tc.vec)
		for _, algo := range []uint8{compress.None, compress.Lz4} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, algo), func(t *testing.T) {
				input := encoded
				if algo == compress.Lz4 {
					input = compressTestColumn(t, encoded)
				}
				generic, err := constructorFactory(int64(len(encoded)), algo).Decode(ctx, nil, input, allocator)
				require.NoError(t, err)
				defer generic.Release()
				require.True(t, isSplitColumn(generic), "the generic constructor must retain native split backing")
				require.Equal(t, encoded, generic.Bytes())

				data, err := columnCacheConstructorFactory(int64(len(encoded)), algo).Decode(ctx, nil, input, allocator)
				require.NoError(t, err)
				defer data.Release()

				head, body, tail, validated, ok := splitColumn(data)
				require.True(t, ok, "a full block must be split")
				require.Equal(t, tc.validated, validated)
				_, isBytes := data.(*fileservice.Bytes)
				require.True(t, isBytes, "a split column is one Bytes, no wrapper")
				require.Equal(t, tc.validated, isValidatedVectorCacheData(data))
				require.Equal(t, dataSectionSize(tc.vec), len(body))
				require.Equal(t, int64(len(encoded)), data.Size())
				require.True(t, bytes.Equal(encoded, data.Bytes()))
				require.Less(t,
					allocator.BackingSize(len(body))+len(head)+len(tail),
					allocator.BackingSize(len(encoded)))

				decoded, err := DecodeCached(data, nil)
				require.NoError(t, err)
				requireSameColumn(t, tc.vec, decoded.(*vector.Vector))

				var bound vector.Vector
				require.NoError(t, MustVectorToCached(&bound, data, nil))
				requireSameColumn(t, tc.vec, &bound)

				owned := vector.NewVec(*tc.vec.GetType(), mp)
				require.NoError(t, MustVectorToCachedWithMpool(owned, data, mp))
				requireSameColumn(t, tc.vec, owned)
				owned.Free(mp)

				var scoped vector.Vector
				require.NoError(t, bindCachedVectorForScope(&scoped, data))
				requireSameColumn(t, tc.vec, &scoped)
				if !tc.validated {
					// A fixed column binds the cache allocation without copying.
					require.Same(t, &body[0], &scoped.GetData()[0])
				}

				all := vector.NewVec(*tc.vec.GetType(), mp)
				require.NoError(t, CopyCachedVectorAll(all, data, mp))
				requireSameColumn(t, tc.vec, all)
				all.Free(mp)
			})
		}
	}
}

// A validated varlen column must never hand out its cached bytes to be
// written: DecodeCached and MustVectorToCached bind a private copy.
func TestSplitColumnCacheDataValidatedVarlenIsIsolated(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := newTestInlineVarcharColumn(t, mp, 8192)
	encoded := encodeTestColumn(t, vec)
	data, err := columnCacheConstructorFactory(int64(len(encoded)), compress.None).Decode(
		context.Background(), nil, encoded, newSizeClassAllocator())
	require.NoError(t, err)
	defer data.Release()
	_, body, _, validated, ok := splitColumn(data)
	require.True(t, ok)
	require.True(t, validated)

	decoded, err := DecodeCached(data, nil)
	require.NoError(t, err)
	require.NotSame(t, &body[0], &decoded.(*vector.Vector).GetData()[0])

	var bound vector.Vector
	require.NoError(t, MustVectorToCached(&bound, data, nil))
	require.NotSame(t, &body[0], &bound.GetData()[0])
}

// Columns the split cannot help keep their contiguous encoding: a short
// block, a block whose null bitmap is too large to keep on the Go heap, an
// allocator without rounding, and an entry that is not a column.
func TestColumnCacheDataKeepsUnsplittableEntries(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx := context.Background()

	short := encodeTestColumn(t, newTestInt64Column(t, mp, 100))
	withNulls := newTestInt64Column(t, mp, 8192)
	// The bitmap covers rows up to the last null: 1 KiB, too much for the heap.
	withNulls.GetNulls().Add(8191)
	nullable := encodeTestColumn(t, withNulls)
	full := encodeTestColumn(t, newTestInt64Column(t, mp, 8192))
	notColumn := append([]byte(nil), full...)
	copy(notColumn, EncodeIOEntryHeader(&IOEntryHeader{Type: IOET_BF, Version: IOET_BloomFilter_V2}))

	for _, tc := range []struct {
		name      string
		encoded   []byte
		allocator fileservice.CacheDataAllocator
	}{
		{"short", short, newSizeClassAllocator()},
		{"nulls", nullable, newSizeClassAllocator()},
		{"exact allocator", full, exactAllocator{fileservice.DefaultCacheDataAllocator()}},
		{"not a column", notColumn, newSizeClassAllocator()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, algo := range []uint8{compress.None, compress.Lz4} {
				input := tc.encoded
				if algo == compress.Lz4 {
					input = compressTestColumn(t, tc.encoded)
				}
				data, err := constructorFactory(int64(len(tc.encoded)), algo).Decode(ctx, nil, input, tc.allocator)
				require.NoError(t, err)
				require.False(t, isSplitColumn(data))
				require.True(t, bytes.Equal(tc.encoded, data.Bytes()))
				data.Release()
			}
		})
	}
}

// Rehoming moves only the allocator-backed body; the copy decodes the same
// column and keeps the validation mark.
func TestSplitColumnCacheDataRehome(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := newTestInlineVarcharColumn(t, mp, 8192)
	encoded := encodeTestColumn(t, vec)
	allocator := newSizeClassAllocator()
	data, err := columnCacheConstructorFactory(int64(len(encoded)), compress.None).Decode(
		context.Background(), nil, encoded, allocator)
	require.NoError(t, err)
	defer data.Release()

	var copied []byte
	rehomed := data.(fscache.DataOwnership).RehomeCacheData(func(b []byte) fscache.Data {
		copied = b
		return allocator.CopyToCacheData(context.Background(), b)
	})
	defer rehomed.Release()
	require.Len(t, copied, dataSectionSize(vec))
	require.True(t, isValidatedVectorCacheData(rehomed))
	require.True(t, bytes.Equal(encoded, rehomed.Bytes()))
	var bound vector.Vector
	require.NoError(t, bindCachedVectorForScope(&bound, rehomed))
	requireSameColumn(t, vec, &bound)
}

// Release returns a split column's allocation, and a recycled Bytes must not
// keep the frame of its previous content.
func TestSplitColumnFrameDoesNotOutliveItsContent(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	encoded := encodeTestColumn(t, newTestInt64Column(t, mp, 8192))
	data := toColumnCacheData(context.Background(), encoded, newSizeClassAllocator())
	require.True(t, isSplitColumn(data))
	head, _, tail, _, _ := splitColumn(data)
	require.Equal(t, len(encoded)-dataSectionSize(newTestInt64Column(t, mp, 8192)), len(head)+len(tail))
	require.LessOrEqual(t, len(head)+len(tail), fileservice.BytesFrameSize)

	short := data.Slice(len(encoded) - 1)
	require.NotSame(t, data, short)
	require.False(t, isSplitColumn(short))
	require.True(t, bytes.Equal(encoded[:len(encoded)-1], short.Bytes()))
	short.Release()
	require.Same(t, data, data.Slice(len(encoded)))
	data.Release()
}

func TestCloneCachedVectorSplit(t *testing.T) {
	mp := newDictTestPool(t)
	pool := vector.NewVectorPool(t.Name(), 4, vector.WithMPool(mp))
	defer pool.Close()
	src := newTestInlineVarcharColumn(t, mp, 8192)
	defer src.Free(mp)
	encoded := encodeTestColumn(t, src)
	data, err := columnCacheConstructorFactory(int64(len(encoded)), compress.None).Decode(
		t.Context(), nil, encoded, newSizeClassAllocator())
	require.NoError(t, err)
	require.True(t, isSplitColumn(data))
	cloned, err := CloneCachedVector(data, pool)
	data.Release()
	require.NoError(t, err)
	defer vector.ReleaseVector(cloned)
	requireSameDictColumn(t, src, cloned)
}

// The pool must not keep the buffers of large columns, such as the metadata of
// a large checkpoint.
func TestLargeColumnScratchIsNotPooled(t *testing.T) {
	check := func(size int, pooled bool) {
		scratch, err := getSplitColumnScratch(size)
		require.NoError(t, err)
		defer putSplitColumnScratch(scratch)
		require.Len(t, scratch.buf, size)
		require.Equal(t, pooled, scratch.free == nil)
		require.True(t, !pooled || cap(scratch.buf) <= maxPooledScratch)
	}
	check(maxPooledScratch, true)
	check(maxPooledScratch+1, false)
	for range 100 {
		check(1, true)
	}
}

func TestReadLargeCompressedColumn(t *testing.T) {
	encoded := make([]byte, maxPooledScratch+splitColumnMinData)
	for i := range encoded {
		encoded[i] = byte(i / 100)
	}
	compressed := compressTestColumn(t, encoded)
	allocator := newSizeClassAllocator()
	require.True(t, splitColumnWorthTrying(len(encoded), allocator))
	data, err := constructCacheData(context.Background(), nil, compressed, allocator, int64(len(encoded)), compress.Lz4)
	require.NoError(t, err)
	defer data.Release()
	require.Equal(t, encoded, data.Bytes())
}
