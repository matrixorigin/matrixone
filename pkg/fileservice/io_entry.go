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
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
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
	return fscache.CacheKey{Path: path, Offset: e.Offset, Sz: e.Size, Representation: format},
		cacheableFormat(format)
}

func cacheableFormat(format string) bool {
	return format != "" && len(format) <= maxDecodeCodecBytes
}

func (i *IOEntry) setCachedData(ctx context.Context, data []byte, allocator CacheDataAllocator) error {
	if i.ToCacheData.Decode == nil || len(data) == 0 {
		return nil
	}
	LogEvent(ctx, str_set_cache_data_begin)
	t0 := time.Now()
	defer func() {
		LogEvent(ctx, str_set_cache_data_end)
		metric.FSReadDurationSetCachedData.Observe(time.Since(t0).Seconds())
	}()
	return i.decode(ctx, bytes.NewReader(data), data, allocator)
}

func (i *IOEntry) decode(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) error {
	LogEvent(ctx, str_to_cache_data_begin)
	value, err := i.ToCacheData.Decode(ctx, r, data, i.allocatorForDecode(allocator))
	LogEvent(ctx, str_to_cache_data_end)
	if err != nil {
		return err
	}
	if value == nil {
		panic("ToCacheData returns nil cache data")
	}
	i.CachedData = value
	return nil
}

// bytesReadCloser clears the borrowed extent when the caller closes the
// reader. A small range may otherwise keep a much larger merged S3 response
// alive for as long as the ReadCloser is retained. Preserve bytes.Reader's
// WriterTo fast path for io.Copy callers.
type bytesReadCloser struct {
	reader atomic.Pointer[bytes.Reader]
}

var _ io.ReadCloser = (*bytesReadCloser)(nil)
var _ io.WriterTo = (*bytesReadCloser)(nil)

func (r *bytesReadCloser) Read(data []byte) (int, error) {
	reader := r.reader.Load()
	if reader == nil {
		return 0, io.EOF
	}
	return reader.Read(data)
}

func (r *bytesReadCloser) WriteTo(w io.Writer) (int64, error) {
	reader := r.reader.Load()
	if reader == nil {
		return 0, nil
	}
	return reader.WriteTo(w)
}

func (r *bytesReadCloser) Close() error {
	r.reader.Store(nil)
	return nil
}

func newBytesReadCloser(data []byte) *bytesReadCloser {
	reader := &bytesReadCloser{}
	reader.reader.Store(bytes.NewReader(data))
	return reader
}

// A buffer has one lifetime even when a copy of its entry publishes a
// different reader. Keep the buffer-only record in the same allocation
// so detaching a stream can restore the original rollback identity.
type readBuffer struct {
	owner readResources
	dec   malloc.Deallocator
	once  sync.Once
}

func newReadBuffer(dec malloc.Deallocator) *readResources {
	b := &readBuffer{dec: dec}
	b.owner.buffer = b
	return &b.owner
}

func (b *readBuffer) release() {
	b.once.Do(func() {
		b.dec.Deallocate()
		b.dec = nil
	})
}

// A materialized stream and its ownership record can share an allocation.
// The bytes.Reader stays separate so Close can drop the borrowed extent.
func (i *IOEntry) publishBytesReader(data []byte) {
	pair := new(struct {
		stream bytesReadCloser
		owner  readResources
	})
	pair.stream.reader.Store(bytes.NewReader(data))
	i.installReader(&pair.owner, &pair.stream)
}

func (i *IOEntry) publishReader(r io.ReadCloser) {
	i.installReader(new(readResources), r)
}

// Publish into a fresh record so an earlier batch still closes its own
// reader, even when the caller reuses the entry or the output slot.
func (i *IOEntry) installReader(owner *readResources, r io.ReadCloser) {
	if i.resources != nil {
		owner.buffer = i.resources.buffer
	}
	owner.reader = r
	i.resources = owner
	*i.ReadCloserForRead = r
}

// Decode before touching the caller's destination. A bad cached representation
// can then fall back to storage without writing the same prefix twice.
func (i *IOEntry) deliverReadBytes(ctx context.Context, data []byte, allocator CacheDataAllocator) error {
	if err := i.setCachedData(ctx, data, allocator); err != nil {
		return err
	}
	if w := i.WriterForRead; w != nil {
		LogEvent(ctx, str_WriterForRead_Write_begin)
		started := time.Now()
		n, err := w.Write(data)
		metric.FSReadDurationWriteToWriter.Observe(time.Since(started).Seconds())
		LogEvent(ctx, str_WriterForRead_Write_end)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
		if err != nil {
			if i.CachedData != nil {
				i.CachedData.Release()
				i.CachedData = nil
			}
			return &readDestinationError{err}
		}
	}
	return nil
}

// readFromBytes borrows an exact extent already materialized by storage.
func (i *IOEntry) readFromBytes(ctx context.Context, data []byte, allocator CacheDataAllocator) error {
	if err := i.deliverReadBytes(ctx, data, allocator); err != nil {
		return unwrapReadDestinationError(err)
	}
	i.dataReset = keepData
	if i.ReadCloserForRead != nil {
		i.publishBytesReader(data)
	} else if i.WriterForRead == nil {
		if i.Data != nil && cap(i.Data) >= len(data) {
			i.Data = append(i.Data[:0], data...)
		} else {
			i.dataReset = discardBorrowed
			if i.Data != nil {
				i.dataReset = restoreRawRequest
			}
			i.Data = data[:len(data):len(data)]
		}
	}
	if i.Size < 0 {
		i.Size = int64(len(data))
		i.resolvedReadToEnd = true
	}
	return nil
}

// fileOffset is the file position of the first byte of data.
func (i *IOEntry) sliceExtent(data []byte, fileOffset int64, file string) ([]byte, error) {
	if i.Size == 0 {
		return nil, moerr.NewEmptyRangeNoCtx(file)
	}
	start := i.Offset - fileOffset
	end := int64(len(data))
	if i.readAtMost {
		if start < 0 {
			return nil, moerr.NewUnexpectedEOFNoCtx(file)
		}
		start = min(start, end)
		if i.Size >= 0 && i.Size < end-start {
			end = start + i.Size
		}
		return data[start:end:end], nil
	}
	if i.Size < 0 {
		if start < 0 || start >= end {
			return nil, moerr.NewEmptyRangeNoCtx(file)
		}
	} else {
		if start < 0 || start > end || i.Size > end-start {
			return nil, moerr.NewUnexpectedEOFNoCtx(file)
		}
		end = start + i.Size
	}
	return data[start:end:end], nil
}

// Cache backends may retry source or conversion failures. A caller's writer
// may have consumed bytes even when it returns an error.
type readDestinationError struct{ error }

func (e *readDestinationError) Unwrap() error { return e.error }

func unwrapReadDestinationError(err error) error {
	if dst, ok := err.(*readDestinationError); ok {
		return dst.error
	}
	return err
}

// A second destination replays the exact input of the writer. Keep small
// extents in memory. A large or unbounded extent uses an anonymous scratch
// file whose storage the OS releases on close, including after a process exit.
func newExtentReplay(size int64) (io.Writer, io.ReadCloser, error) {
	if size >= 0 && size <= rangeReadSmall {
		buf := new(bytes.Buffer)
		return buf, io.NopCloser(buf), nil
	}
	file, err := newReplayFile()
	if err != nil {
		return nil, nil, err
	}
	return file, &readCloser{r: io.NewSectionReader(file, 0, math.MaxInt64), closeFunc: sync.OnceValue(file.Close)}, nil
}

func newReplayFile() (*os.File, error) {
	file, err := os.CreateTemp("", "mo-read-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(file.Name()); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

// Stream into the writer. A converter consumes the same bytes as they are
// delivered, including when the requested range extends to EOF.
func (i *IOEntry) readToWriter(ctx context.Context, r io.Reader, allocator CacheDataAllocator, path string) (err error) {
	if i.ReadCloserForRead != nil {
		sink, replay, openErr := newExtentReplay(i.Size)
		if openErr != nil {
			return openErr
		}
		r = io.TeeReader(r, sink)
		defer func() {
			if err == nil {
				i.publishReader(replay)
			} else {
				_ = replay.Close()
			}
		}()
	}
	// Always deliver through Write, even when the destination embeds a ReaderFrom.
	dst := &errorRecordingWriter{Writer: i.WriterForRead}
	if i.ToCacheData.Decode != nil {
		src := &errorRecordingReader{Reader: r}
		r = src
		limited := &io.LimitedReader{R: src, N: i.Size}
		if i.Size >= 0 {
			r = limited
		}
		err := i.decode(ctx, io.TeeReader(r, dst), nil, allocator)
		// A decoder using io.ReadFull can consume the last byte and discard
		// the error returned by the destination on that same write.
		switch {
		case dst.err != nil:
			err = dst.err
		case src.err != nil:
			err = src.err
		case err == nil && i.Size >= 0 && limited.N != 0:
			err = moerr.NewUnexpectedEOFNoCtx(path)
		}
		if err != nil && i.CachedData != nil {
			i.CachedData.Release()
			i.CachedData = nil
		}
		return err
	}
	var buf []byte
	put := ioBufferPool.Get(&buf)
	defer put.Put()
	n, err := io.CopyBuffer(dst, r, buf)
	if err == nil && i.Size >= 0 && n != i.Size {
		return moerr.NewUnexpectedEOFNoCtx(path)
	}
	return err
}

// Only a caller requesting both a stream and a conversion needs a capture.
type capturedRead struct {
	source io.Reader
	mu     sync.Mutex
	buf    *bytes.Buffer
	err    error
}

func (r *capturedRead) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.buf == nil {
		return 0, io.ErrClosedPipe
	}
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.source.Read(p)
	r.buf.Write(p[:n])
	r.err = err
	return n, err
}

// A range GET can end at the physical EOF before its requested end. A
// successful early Close is allowed. A consumer that reaches EOF must see
// a short fixed extent as an error.
type extentReadCloser struct {
	io.ReadCloser
	remaining  int64
	readAtMost bool
	once       sync.Once
	closeErr   error
}

func (r *extentReadCloser) Close() error {
	r.once.Do(func() { r.closeErr = r.ReadCloser.Close() })
	return r.closeErr
}

func (r *extentReadCloser) Read(p []byte) (int, error) {
	if r.remaining < 0 {
		return r.ReadCloser.Read(p)
	}
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.ReadCloser.Read(p)
	r.remaining -= int64(n)
	if err == io.EOF && r.remaining > 0 && !r.readAtMost {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (i *IOEntry) setReadCloser(ctx context.Context, source io.ReadCloser, allocator CacheDataAllocator) *extentReadCloser {
	raw := &extentReadCloser{ReadCloser: source, remaining: i.Size, readAtMost: i.readAtMost}
	if i.ToCacheData.Decode == nil || i.CachedData != nil {
		i.publishReader(raw)
		return raw
	}
	capture := &capturedRead{source: raw, buf: new(bytes.Buffer)}
	i.publishReader(&readCloser{
		r: capture,
		closeFunc: sync.OnceValue(func() error {
			// Close first so that a blocked source read can return.
			closeErr := raw.Close()
			capture.mu.Lock()
			data, readErr := capture.buf.Bytes(), capture.err
			capture.buf = nil
			capture.mu.Unlock()
			if closeErr != nil {
				return closeErr
			}
			if readErr != nil && readErr != io.EOF {
				return readErr
			}
			if i.Size < 0 && readErr != io.EOF || i.Size >= 0 && int64(len(data)) != i.Size {
				return nil // Caller closed before consuming the extent.
			}
			return i.decode(ctx, bytes.NewReader(data), data, allocator)
		}),
	})
	return raw
}

func (i *IOEntry) ReadFromOSFile(ctx context.Context, file *os.File, allocator CacheDataAllocator) (err error) {
	return unwrapReadDestinationError(i.readFrom(ctx, file, allocator))
}

// readFrom fills i with the next i.Size bytes of from.
func (i *IOEntry) readFrom(ctx context.Context, from io.Reader, allocator CacheDataAllocator) (err error) {
	LogEvent(ctx, str_ReadFromOSFile_begin)
	defer LogEvent(ctx, str_ReadFromOSFile_end)

	keepRaw := i.Data != nil
	finally, err := i.prepareData(ctx)
	if err != nil {
		return err
	}
	defer finally(&err)

	r := io.LimitReader(from, i.Size)
	LogEvent(ctx, str_io_readfull_begin)
	reads := perfcounter.ScanReads(ctx)
	started := reads.Start()
	n, err := io.ReadFull(r, i.Data)
	reads.End(perfcounter.DiskCacheReadNS, started)
	LogEvent(ctx, str_io_readfull_end)
	if err != nil {
		return err
	}
	if n != int(i.Size) {
		return io.ErrUnexpectedEOF
	}

	if err := i.deliverReadBytes(ctx, i.Data, allocator); err != nil {
		return err
	}

	ownsBuffer := i.resources != nil && i.resources.buffer != nil
	if i.ReadCloserForRead != nil {
		if ownsBuffer {
			i.publishBytesReader(i.Data)
		} else {
			// A reader over the caller's own disk buffer stays with the caller.
			*i.ReadCloserForRead = newBytesReadCloser(i.Data)
		}
	} else if ownsBuffer {
		switch {
		case !keepRaw && i.CachedData != nil:
			i.resources.buffer.release()
			i.resources = nil
			i.Data = nil
		case keepRaw && i.WriterForRead == nil:
			// Release the replacement on failure, but keep the raw request.
			i.dataReset = restoreRawRequest
		}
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
		callerData := i.Data
		if i.resources != nil && i.resources.buffer != nil {
			i.resources.buffer.release()
			callerData = nil // The previous backing allocation is no longer valid.
		}
		i.Data = slice
		owner := newReadBuffer(dec)
		i.resources = owner
		finally = func(err *error) {
			if err == nil || *err == nil || i.resources != owner {
				return
			}
			i.Data = callerData
			i.resources = nil
			owner.buffer.release()
		}

	} else {
		i.Data = i.Data[:i.Size]
		finally = noopFinally
	}

	return
}

func noopFinally(*error) {}
