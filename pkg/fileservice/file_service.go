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
	"context"
	"fmt"
	"io"
	"iter"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
)

// FileService is a write-once file system
type FileService interface {
	// Name is file service's name
	// service name is case-insensitive
	Name() string

	// Write writes a new file
	// returns ErrFileExisted if file already existed
	// returns ErrSizeNotMatch if provided size does not match data
	// entries in vector should be written atomically. if write failed, following reads must not succeed.
	Write(ctx context.Context, vector IOVector) error

	// Read reads a file to fill IOEntries
	// returns ErrFileNotFound if requested file not found
	// returns ErrUnexpectedEOF if less data is read than requested size
	// returns ErrEmptyRange if no data at specified offset and size
	// returns ErrEmptyVector if no IOEntry is passed
	Read(ctx context.Context, vector *IOVector) error

	// ReadCache looks up each requested format, defaulting to physical bytes.
	// A hit sets IOEntry.CachedData.
	ReadCache(ctx context.Context, vector *IOVector) error

	// List lists sub-entries in a dir
	List(ctx context.Context, dirPath string) iter.Seq2[*DirEntry, error]

	// Delete deletes multi file
	// returns ErrFileNotFound if requested file not found
	Delete(ctx context.Context, filePaths ...string) error

	// Stat returns infomations about a file
	// returns ErrFileNotFound if requested file not found
	StatFile(ctx context.Context, filePath string) (*DirEntry, error)

	// PrefetchFile prefetches a file
	PrefetchFile(ctx context.Context, filePath string) error

	// Cost returns the cost attr of the file service
	Cost() *CostAttr

	Close(ctx context.Context)
}

// ObjectCopier is an optional FileService capability for copying an object in
// the backing store without streaming its contents through the caller.  The
// boolean result is false when the source and destination backends cannot do a
// server-side copy; callers may then fall back to Read plus Write.
type ObjectCopier interface {
	CopyObject(
		ctx context.Context,
		srcFS FileService,
		srcPath string,
		dstPath string,
	) (copied bool, err error)
}

type IOVector struct {
	// Only a peer cache lookup carries precomputed representation keys.
	peerCacheKeys []*query.RequestCacheKey

	// FilePath indicates where to find the file
	// a path has two parts, service name and file name, separated by ':'
	// service name is optional, if omitted, the receiver FileService will use the default name of the service
	// file name parts are separated by '/'
	// valid characters in file name: 0-9 a-z A-Z / ! - _ . * ' ( )
	// and all printable non-ASCII characters
	// example:
	// s3:a/b/c S3:a/b/c represents the same file 'a/b/c' located in 'S3' service
	FilePath string

	// io entries
	// empty Entries is not allowed
	// when writing, overlapping Entries is not allowed
	Entries []IOEntry

	// ExpireAt specifies the expire time of the file
	// implementations may or may not delete the file after this time
	// zero value means no expire
	ExpireAt time.Time

	// Policy controls policy for the vector
	Policy Policy

	// Caches indicates extra caches to operate on
	Caches []IOVectorCache

	// downloadDeclined is set by the disk cache when some of the entries are in an object
	// being downloaded, but a range read gets them sooner.
	downloadDeclined bool
}

// CacheDataConstructor names the value produced by Decode. Format must include
// any options that change its bytes or validation contract. An unnamed decoder
// runs normally but its result cannot be reused by another read.
type CacheDataConstructor struct {
	Format string
	Decode func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error)
	// Validate takes ownership of a successfully validated peer value. On error
	// the caller releases the input. Local decoders return their validated value.
	Validate CacheDataValidator
}

// A failed batch must detach borrowed extents and preserve explicit raw
// requests, including those that needed a larger disk read buffer.
type dataReset uint8

const (
	keepData dataReset = iota
	discardBorrowed
	restoreRawRequest
)

// readResources is immutable once published. Copies of an IOEntry can
// publish different readers even when they share the original record.
type readResources struct {
	buffer *readBuffer
	reader io.ReadCloser
}

type IOEntry struct {
	// offset in file
	// when writing or mutating, offset can be arbitrary value, gaps between provided data are zero-filled
	// when reading, valid offsets are in range [0, len(file) - 1]
	Offset int64

	// number of bytes to read or write, [1, len(file)]
	// when reading, pass -1 to read to the end of file
	Size int64

	// Raw content. With no stream destination, a non-nil slice requests the
	// file bytes even when ToCacheData is set. Read grows it as needed.
	Data      []byte
	resources *readResources

	// Write the raw extent synchronously. A reader requested on the same entry
	// replays the bytes delivered to the writer.
	WriterForRead io.Writer

	// Set a reader over the raw extent. A bounded stream reports a short source
	// when the caller reaches EOF. With ToCacheData, consume the range
	// and close the reader before using CachedData or releasing the vector.
	ReadCloserForRead *io.ReadCloser

	// when writing, if Reader is not nil, read data from it instead of reading Data field
	// number of bytes to be read is specified by Size field
	// if number of bytes is unknown, set Size field to -1
	ReaderForWrite io.Reader

	// Read returns converted values here when ToCacheData.Decode is supplied.
	// ReadCache returns the value here on a hit.
	CachedData fscache.Data
	// Scoped to the current read and its destination cache.
	decodeAllocator CacheDataAllocator
	// CachedDataSize is the expected size of the final cache representation.
	// Zero means Size. It may differ from Size when ToCacheData decompresses the
	// storage extent before cache admission.
	CachedDataSize int64
	decodeLease    *decodedReadLease
	// ToCacheData constructs an object byte slice from entry contents
	// reader or data must not be retained after returns
	// reader always contains entry contents
	// data may contains entry contents if available
	// if data is empty, the io.Reader must be fully read before returning nil error
	ToCacheData CacheDataConstructor

	// ShareDecoded permits a scoped S3 read to borrow this immutable result
	// until the complete IOVector is released.
	ShareDecoded bool

	// readAtMost allows a raw reader to end cleanly before Size at file EOF.
	readAtMost bool

	// resolvedReadToEnd remembers that Size was derived from a successful
	// read-to-end response. A failed batch must restore the caller's -1
	// request before retrying against a different response.
	resolvedReadToEnd bool
	dataReset         dataReset

	// done indicates whether the entry is filled with data
	// for implementing cascade cache
	done bool

	// fromCache indicates which cache filled the entry
	fromCache IOVectorCache
}

// ReadAtMostEntry returns a raw stream of at most size bytes beginning at
// offset. A negative size reads to EOF; zero remains an invalid empty range.
// Unlike an exact read, a short stream ending in EOF is not an error; errors
// reported by the source are preserved.
func ReadAtMostEntry(offset, size int64, out *io.ReadCloser) IOEntry {
	return IOEntry{Offset: offset, Size: size, ReadCloserForRead: out, readAtMost: true}
}

// WasFromCache reports whether this entry was filled from a cache rather than
// read directly from storage.
func (i IOEntry) WasFromCache() bool { return i.fromCache != nil }

func (i IOEntry) String() string {
	buf := new(strings.Builder)
	buf.WriteString("IOEntry(")
	fmt.Fprintf(buf, "offset = %v", i.Offset)
	fmt.Fprintf(buf, ", size = %v", i.Size)
	buf.WriteString(")")
	return buf.String()
}

type CacheDataAllocator interface {
	AllocateCacheData(ctx context.Context, size int) fscache.Data
	AllocateCacheDataWithHint(ctx context.Context, size int, hints malloc.Hints) fscache.Data
	CopyToCacheData(ctx context.Context, data []byte) fscache.Data
}

type CacheDataValidator func(data fscache.Data) (validated fscache.Data, err error)

// DirEntry is a file or dir
type DirEntry struct {
	// file name, not full path
	Name  string
	IsDir bool
	Size  int64
}

type CostItem uint8

const (
	CostLow CostItem = iota
	CostHigh
)

type CostAttr struct {
	// List is the cost of List from FileService
	List CostItem
}
