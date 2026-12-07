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

func (i *IOEntry) wantsRawOutput() bool {
	return i.Data != nil || i.hasStreamDestination()
}

func (i *IOEntry) hasStreamDestination() bool {
	return i.WriterForRead != nil || i.ReadCloserForRead != nil
}

// An exact peer lookup already carries the writer's representation.
func (i *IOVector) cacheKey(path string, index int, cacheOnly bool) (fscache.CacheKey, bool) {
	e := &i.Entries[index]
	// A value-cache hit completes only the converted output of a file read.
	if !cacheOnly && (e.ToCacheData.Decode == nil || e.wantsRawOutput()) {
		return fscache.CacheKey{}, false
	}
	format := e.ToCacheData.Format
	if i.peerCacheKeys != nil {
		format = i.peerCacheKeys[index].CacheKey.Representation
		if format == "" {
			return fscache.CacheKey{}, false
		}
	} else if format == "" && e.ToCacheData.Decode == nil {
		format = rawCacheFormat
	}
	return fscache.CacheKey{Path: cleanObjectPath(path), Offset: e.Offset, Sz: e.Size, Representation: format},
		cacheableFormat(format)
}

func cacheableFormat(format string) bool {
	return format != "" && len(format) <= 64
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
	var cacheData fscache.Data
	var err error
	runCallerCode(ctx, func() {
		cacheData, err = i.ToCacheData.Decode(ctx, bytes.NewReader(i.Data), i.Data, i.allocatorForDecode(allocator))
	})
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
	return i.readFromThen(ctx, from, allocator, nil)
}

// readFromThen is readFrom calling copied, when set, once the bytes of from are copied into
// i.Data.
func (i *IOEntry) readFromThen(ctx context.Context, from io.Reader, allocator CacheDataAllocator, copied func()) (err error) {
	LogEvent(ctx, str_ReadFromOSFile_begin)
	defer LogEvent(ctx, str_ReadFromOSFile_end)

	finally, err := i.prepareData(ctx)
	if err != nil {
		return err
	}
	defer finally(&err)

	r := io.LimitReader(ReadWaitTrackerFromContext(ctx).wrapReader(from), i.Size)
	LogEvent(ctx, str_io_readfull_begin)
	n, err := io.ReadFull(r, i.Data)
	LogEvent(ctx, str_io_readfull_end)
	if err != nil {
		return err
	}
	if n != int(i.Size) {
		return io.ErrUnexpectedEOF
	}
	if copied != nil {
		copied()
	}

	if i.WriterForRead != nil {
		LogEvent(ctx, str_WriterForRead_Write_begin)
		var err error
		runCallerCode(ctx, func() { err = writeAll(i.WriterForRead, i.Data) })
		LogEvent(ctx, str_WriterForRead_Write_end)
		if err != nil {
			return err
		}
	}
	if err := i.setCachedData(ctx, allocator); err != nil {
		return err
	}

	if i.ReadCloserForRead != nil {
		// The stream reads the entry's bytes and holds them until it closes.
		release := i.releaseData
		i.releaseData = nil
		if release == nil {
			release = func() {}
		}
		*i.ReadCloserForRead = heldStream(bytes.NewReader(i.Data), int64(len(i.Data)), release)
	} else if i.CachedData != nil && i.releaseData != nil {
		// Release the IO buffer early when CachedData holds the decompressed/copied result.
		// After setCachedData, i.Data (compressed/raw IO buffer) is only needed by
		// diskCache.Update, which skips entries with fromCache == diskCache. Releasing early
		// avoids holding both compressed and decompressed data simultaneously under high
		// concurrency.
		i.releaseData()
		i.releaseData = nil
		i.Data = nil
	}

	i.done = true

	return nil
}

var CacheOriginalData = CacheDataConstructor{Format: rawCacheFormat, Decode: decodeOriginalCacheData}

const rawCacheFormat = "raw"

func decodeOriginalCacheData(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (cacheData fscache.Data, err error) {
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

// writeAll writes data to w, and returns io.ErrShortWrite when w takes fewer bytes without
// an error.
func writeAll(w io.Writer, data []byte) error {
	n, err := w.Write(data)
	if err == nil && n < len(data) {
		err = io.ErrShortWrite
	}
	return err
}
