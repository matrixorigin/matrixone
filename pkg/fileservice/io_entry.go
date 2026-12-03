// Copyright 2022 Matrix Origin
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

package fileservice

import (
	"bytes"
	"context"
	"io"
	"os"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// An exact peer lookup already carries the writer's representation.
func (i *IOVector) cacheKey(path string, index int, cacheOnly bool) (fscache.CacheKey, bool) {
	e := &i.Entries[index]
	format := e.ToCacheData.Format
	if i.peerCacheKeys != nil {
		format = i.peerCacheKeys[index].CacheKey.Representation
		if format == "" {
			return fscache.CacheKey{}, false
		}
	} else if e.ToCacheData.Decode == nil {
		if !cacheOnly {
			// FileService.Read must fill the caller's byte or stream destination.
			return fscache.CacheKey{}, false
		}
		if format == "" {
			format = rawCacheFormat
		}
	}
	return fscache.CacheKey{Path: path, Offset: e.Offset, Sz: e.Size, Representation: format},
		cacheableFormat(format)
}

func cacheableFormat(format string) bool {
	return format != "" && len(format) <= maxDecodeCodecBytes
}

func (i *IOEntry) setCachedData(ctx context.Context, allocator CacheDataAllocator) error {
	LogEvent(ctx, str_set_cache_data_begin)
	t0 := time.Now()
	defer func() {
		LogEvent(ctx, str_set_cache_data_end)
		metric.FSReadDurationSetCachedData.Observe(time.Since(t0).Seconds())
	}()
	if i.ToCacheData.Decode == nil {
		return nil
	}
	if len(i.Data) == 0 {
		return nil
	}
	LogEvent(ctx, str_to_cache_data_begin)
	cacheData, err := i.ToCacheData.Decode(ctx, bytes.NewReader(i.Data), i.Data, i.allocatorForDecode(allocator))
	LogEvent(ctx, str_to_cache_data_end)
	if err != nil {
		return err
	}
	if cacheData == nil {
		panic("ToCacheData returns nil cache data")
	}
	i.CachedData = cacheData
	return nil
}

func (i *IOEntry) ReadFromOSFile(ctx context.Context, file *os.File, allocator CacheDataAllocator) (err error) {
	return i.readFrom(ctx, file, allocator)
}

// readFrom fills i with the next i.Size bytes of from.
func (i *IOEntry) readFrom(ctx context.Context, from io.Reader, allocator CacheDataAllocator) (err error) {
	LogEvent(ctx, str_ReadFromOSFile_begin)
	defer LogEvent(ctx, str_ReadFromOSFile_end)

	finally, err := i.prepareData(ctx)
	if err != nil {
		return err
	}
	defer finally(&err)

	r := io.LimitReader(from, i.Size)
	LogEvent(ctx, str_io_readfull_begin)
	n, err := io.ReadFull(r, i.Data)
	LogEvent(ctx, str_io_readfull_end)
	if err != nil {
		return err
	}
	if n != int(i.Size) {
		return io.ErrUnexpectedEOF
	}

	if i.WriterForRead != nil {
		LogEvent(ctx, str_WriterForRead_Write_begin)
		_, err := i.WriterForRead.Write(i.Data)
		LogEvent(ctx, str_WriterForRead_Write_end)
		if err != nil {
			return err
		}
	}
	if i.ReadCloserForRead != nil {
		*i.ReadCloserForRead = io.NopCloser(bytes.NewReader(i.Data))
	}
	if err := i.setCachedData(ctx, allocator); err != nil {
		return err
	}

	// Release the IO buffer early when CachedData holds the decompressed/copied result.
	// After setCachedData, i.Data (compressed/raw IO buffer) is only needed by
	// diskCache.Update (which skips entries with fromCache == diskCache) and
	// ReadCloserForRead (which we guard above). Releasing early avoids holding
	// both compressed and decompressed data simultaneously under high concurrency.
	if i.CachedData != nil && i.ReadCloserForRead == nil && i.releaseData != nil {
		i.releaseData()
		i.releaseData = nil
		i.Data = nil
	}

	i.done = true

	return nil
}

const rawCacheFormat = "fileservice/raw"

// CacheOriginalData preserves the physical bytes of the requested extent.
var CacheOriginalData = CacheDataConstructor{Format: rawCacheFormat, Decode: cacheOriginalData}

func cacheOriginalData(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (cacheData fscache.Data, err error) {
	if len(data) == 0 {
		data, err = io.ReadAll(r)
		if err != nil {
			return
		}
	}
	cacheData = allocator.CopyToCacheData(ctx, data)
	return
}

// ioEntryAllocatorKey allows tests to inject an allocator for a single read.
type ioEntryAllocatorKey struct{}

func (i *IOEntry) prepareData(ctx context.Context) (finally func(err *error), err error) {
	LogEvent(ctx, str_prepareData_begin)
	defer LogEvent(ctx, str_prepareData_end)
	if cap(i.Data) < int(i.Size) {
		allocator, ok := ctx.Value(ioEntryAllocatorKey{}).(malloc.Allocator)
		if !ok {
			allocator = ioAllocator()
		}
		slice, dec, err := allocator.Allocate(uint64(i.Size), malloc.NoHints)
		if err != nil {
			return nil, err
		}
		i.Data = slice
		if i.releaseData != nil {
			i.releaseData()
		}
		i.releaseData = func() {
			dec.Deallocate()
		}
		released := false
		finally = func(err *error) {
			if err == nil || *err == nil || released {
				return
			}
			released = true
			i.Data = nil
			i.releaseData = nil
			if i.ReadCloserForRead != nil {
				*i.ReadCloserForRead = nil
			}
			dec.Deallocate()
		}

	} else {
		i.Data = i.Data[:i.Size]
		finally = noopFinally
	}

	return
}

func noopFinally(*error) {}
