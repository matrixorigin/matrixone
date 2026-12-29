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

// FileService is a write-once file system. File-targeting operations require a
// non-empty file component and return ErrFileNotFound for the root path. List
// deliberately accepts an empty directory path to address the service root.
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

	// ReadCache reads cached data if any
	// if cache hit, IOEntry.CachedData will be set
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

// SupportsReadCancellation reports whether a service opts in to read-ahead
// that cancels and joins outstanding reads before returning. Unknown services
// are ineligible because their in-flight storage requests may ignore cancellation.
func SupportsReadCancellation(fs FileService) bool {
	capable, ok := fs.(interface{ SupportsReadCancellation() bool })
	return ok && capable.SupportsReadCancellation()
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
	// versionedPath is internal to a source-validated range read. It is
	// never accepted as a storage path or supplied by a caller.
	versionedPath *Path
	// parsedFor and parsed keep ParsePath(FilePath) from the file service's Read
	// for the cache lookups of the same call; parsedFor is the FilePath parsed.
	parsedFor string
	parsed    Path
	// entryBox is set while Entries comes from the entry pool (UsePooledEntries).
	entryBox *ioEntryBox
	entryGen uint64
	entryCap int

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

	// peerCacheKeys carries exact representations for cache-only RPC reads.
	peerCacheKeys []*query.RequestCacheKey
	// Active generation for data read from a file source.
	sourceRead *cacheRead
	// LocalFS disk updates borrow the read-time publication fence.
	diskSource *fence

	// fillStopped is set by the disk cache when a fill the read joined stopped without
	// bytes of its entries.
	fillStopped bool
	// Lazily shared across cache probes, capture and range groups of one read.
	downloadWait *downloadReadWait
	// A range fallback after a bounded wait must not rejoin the same live download.
	downloadTimedOut bool
	// indexTier is set by the file service on a read whose cache on disk is the index-file
	// cache: the disk cache joins only fills of that cache for it.
	indexTier bool
	// joined is the fills the read joined: one that ended with a storage error for bytes
	// the read needs fails it.
	joined []*cacheFill
}

// CacheDataConstructor identifies the immutable value produced by Decode.
// Format includes all parameters that affect its bytes or validation. An
// unnamed conversion executes but cannot be reused by another read.
type CacheDataConstructor struct {
	Format   string
	Decode   func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error)
	Validate CacheDataValidator
}

type IOEntry struct {
	// offset in file
	// when writing or mutating, offset can be arbitrary value, gaps between provided data are zero-filled
	// when reading, valid offsets are in range [0, len(file) - 1]
	Offset int64

	// number of bytes to read or write, [1, len(file)]
	// when reading, pass -1 to read to the end of file
	Size int64

	// Without a stream destination, non-nil Data requests raw bytes even
	// when ToCacheData is set. Read grows the slice as needed.
	Data        []byte
	releaseData func()

	// when reading, if Writer is not nil, write data to it instead of setting Data field
	WriterForRead io.Writer

	// when reading, if ReadCloser is not nil, set an io.ReadCloser instead of setting Data field.
	// A read empties the slot when it starts: a stream it held before is neither closed nor
	// kept. A read that fails leaves it empty.
	ReadCloserForRead *io.ReadCloser
	// At-most streams may end cleanly before their requested maximum.
	readAtMost bool
	// How to restore the raw destination if another entry fails.
	dataReset dataReset
	// Size holds the result of a read-to-end request until error cleanup.
	resolvedReadToEnd bool

	// when writing, if Reader is not nil, read data from it instead of reading Data field
	// number of bytes to be read is specified by Size field
	// if number of bytes is unknown, set Size field to -1
	ReaderForWrite io.Reader

	// Converted output, independent of raw destinations. A value-only read may
	// complete from the representation cache without reading physical bytes.
	CachedData fscache.Data
	// admitCachedData reserves caller-owned capacity before a memory-cache hit
	// retains its backing. releaseCachedData drops that reservation after the
	// retained cache reference is released. Both are internal FileService
	// ownership hooks and must move with the entry.
	admitCachedData   fscache.DataCachePinAdmission
	releaseCachedData func()
	// Scoped to one Read and its destination cache. Allocation mode is chosen
	// before conversion; actual capacity is reserved by the selected allocator.
	cacheAdmissionOwner *MemCache
	cacheAllocationMode cacheAllocationMode
	// CachedDataSize is the expected size of the final cache representation.
	// Zero means Size. It may differ from Size when ToCacheData decompresses the
	// storage extent before cache admission.
	CachedDataSize int64
	// DecodeSharing is opt-in for immutable conversion results whose lifetime
	// is scoped to this complete IOVector, including its release ticket. Its zero
	// value disables sharing; storing it inline avoids per-read metadata allocation.
	DecodeSharing DecodeSharing
	decodeLease   *decodedReadLease

	// ToCacheData constructs an object byte slice from entry contents
	// reader or data must not be retained after returns
	// reader always contains entry contents
	// data may contains entry contents if available
	// if data is empty, the io.Reader must be fully read before returning nil error
	ToCacheData CacheDataConstructor

	// done indicates whether the entry is filled with data
	// for implementing cascade cache
	done bool

	// fromCache indicates which cache filled the entry
	fromCache IOVectorCache

	// inPrefetchRange marks an entry read within a prefetch range the disk cache
	// stores in its place.
	inPrefetchRange bool

	// A range can include both a new fill and bytes from an earlier read.
	// Such a read is not a full hit, but its reused bytes need validation.
	reusedRange bool

	// PrefetchBounds, when Size > 0 and containing [Offset, Offset+Size), bounds a
	// miss-time BoundedColumnPrefetch tile fetch strictly within this column range.
	// It does not affect disk-cache entry paths or keys.
	PrefetchBounds PrefetchRange
}

// ReadAtMostEntry returns a raw stream limited to size bytes (or EOF for -1).
// Fixed-size file reads remain strict; datalinks can end before the maximum.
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
	// BackingSize returns the physical capacity reserved by a following
	// AllocateCacheData call. It is used to evict before allocating.
	BackingSize(size int) int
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
	etag  string // Optional object LIST metadata, in the provider's wire format.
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
