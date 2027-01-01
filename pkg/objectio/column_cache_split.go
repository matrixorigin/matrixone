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
	"context"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// A cached column is its IOEntry header and its vector encoding. A full block
// makes the vector's data section a power of two (8192 rows of 8 bytes are
// 64 KiB), and the 38 bytes of headers around it then cost a quarter more in
// the allocator's next size class. A split column keeps the data section in
// an allocation exactly its size and the bytes around it in the inline frame
// of the same fileservice.Bytes: no allocation more than a contiguous column.

// splitColumnMinData is the smallest data section worth splitting out.
const splitColumnMinData = 4096

// Frame tags of a split column.
const (
	splitColumnUnvalidated uint8 = iota
	// splitColumnValidated marks a varlen column that passed the full vector
	// validator, as validatedVectorCacheData marks a contiguous one: bind it
	// trusted, and never let a consumer write to it.
	splitColumnValidated
)

// splitColumnEncoding cuts encoded, a cached column, at its data section. It
// returns ok false when encoded is not a V2 column, the bytes around the data
// section do not fit a frame or the split saves nothing.
func splitColumnEncoding(encoded []byte, allocator fileservice.CacheDataAllocator) (start, end int, ok bool) {
	if len(encoded) < IOEntryHeaderSize {
		return 0, 0, false
	}
	header := DecodeIOEntryHeader(encoded)
	if header.Type != IOET_ColData || header.Version != IOET_ColumnData_V2 {
		return 0, 0, false
	}
	if len(encoded) > IOEntryHeaderSize && encoded[IOEntryHeaderSize] == vector.DICT {
		// A DICT column is small and is cached whole.
		return 0, 0, false
	}
	start, end, err := vector.BinaryDataSection(encoded[IOEntryHeaderSize:])
	if err != nil {
		return 0, 0, false
	}
	start += IOEntryHeaderSize
	end += IOEntryHeaderSize
	rest := start + len(encoded) - end
	if end-start < splitColumnMinData || rest > fileservice.BytesFrameSize {
		return 0, 0, false
	}
	if allocator.BackingSize(end-start)+rest >= allocator.BackingSize(len(encoded)) {
		return 0, 0, false
	}
	return start, end, true
}

// splitColumnWorthTrying reports whether a column of size encoded bytes loses
// enough to rounding that decompressing it to a scratch buffer first, to see
// whether it splits, pays for the extra copy.
func splitColumnWorthTrying(size int, allocator fileservice.CacheDataAllocator) bool {
	return size >= splitColumnMinData && allocator.BackingSize(size)-size >= size/16
}

// toColumnCacheData copies encoded into cache data, split when that saves
// memory.
func toColumnCacheData(ctx context.Context, encoded []byte, allocator fileservice.CacheDataAllocator) fscache.Data {
	if start, end, ok := splitColumnEncoding(encoded, allocator); ok {
		body := allocator.AllocateCacheDataWithHint(ctx, end-start, malloc.NoClear)
		copy(body.Bytes(), encoded[start:end])
		if fileservice.SetBytesFrame(body, encoded[:start], encoded[end:], splitColumnUnvalidated) {
			return body
		}
		body.Release()
	}
	return allocator.CopyToCacheData(ctx, encoded)
}

// maxPooledScratch is the size of the largest scratch buffer that is kept for
// the next read. The metadata of a large checkpoint has columns of tens of
// megabytes, and the pool would keep one for each P.
const maxPooledScratch = 1 << 20

// columnScratch is a decompression buffer. free is set if it is not pooled.
type columnScratch struct {
	buf  []byte
	free malloc.Deallocator
}

// splitColumnScratch holds decompression buffers, reused across reads.
var splitColumnScratch = sync.Pool{New: func() any { return new(columnScratch) }}

func getSplitColumnScratch(size int) (*columnScratch, error) {
	if size > maxPooledScratch {
		buf, free, err := malloc.GetDefault(nil).Allocate(uint64(size), malloc.NoClear)
		if err != nil {
			return nil, err
		}
		return &columnScratch{buf: buf, free: free}, nil
	}
	scratch := splitColumnScratch.Get().(*columnScratch)
	if cap(scratch.buf) < size {
		scratch.buf = make([]byte, size)
	}
	scratch.buf = scratch.buf[:size]
	return scratch, nil
}

func putSplitColumnScratch(scratch *columnScratch) {
	if scratch.free != nil {
		scratch.free.Deallocate()
		return
	}
	splitColumnScratch.Put(scratch)
}

// splitColumn returns the parts of a split column: head the IOEntry and vector
// headers, body the data section and tail the rest of the vector encoding.
func splitColumn(data fscache.Data) (head, body, tail []byte, validated, ok bool) {
	head, body, tail, tag, ok := fileservice.BytesFrame(data)
	if !ok || len(head) < IOEntryHeaderSize || DecodeIOEntryHeader(head).Type != IOET_ColData {
		return nil, nil, nil, false, false
	}
	return head, body, tail, tag == splitColumnValidated, true
}

func isSplitColumn(data fscache.Data) bool {
	_, _, _, _, ok := splitColumn(data)
	return ok
}

// validateSplitColumn runs the full vector validator over the parts, once,
// before the data can enter the cache, and marks a varlen column validated.
func validateSplitColumn(data fscache.Data) (fscache.Data, error) {
	head, body, tail, _, _ := splitColumn(data)
	var vec vector.Vector
	if err := vec.UnmarshalBinarySplit(head[IOEntryHeaderSize:], body, tail); err != nil {
		return nil, err
	}
	if vec.GetType().IsVarlen() {
		fileservice.SetBytesFrameTag(data, splitColumnValidated)
	}
	return data, nil
}

// bindSplitColumn makes toVec read the parts of a split column: without a
// pool it references them, so the caller keeps the cache entry pinned while
// toVec is read.
func bindSplitColumn(toVec *vector.Vector, data fscache.Data) error {
	head, body, tail, validated, _ := splitColumn(data)
	if validated {
		return toVec.UnmarshalBinarySplitTrusted(head[IOEntryHeaderSize:], body, tail)
	}
	return toVec.UnmarshalBinarySplit(head[IOEntryHeaderSize:], body, tail)
}
