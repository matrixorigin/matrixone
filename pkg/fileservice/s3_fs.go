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
	"cmp"
	"context"
	"errors"
	"hash/maphash"
	"io"
	"iter"
	"math"
	"os"
	pathpkg "path"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"go.uber.org/zap"
)

// S3FS is a FileService implementation backed by S3
type S3FS struct {
	name string
	// server makes every request to rawStorage.
	server     *objectStorageServer
	rawStorage ObjectStorage
	keyPrefix  string

	memCache *MemCache
	// memCachePostSet is set when the memory cache runs PostSet callbacks in its updates.
	memCachePostSet bool
	diskCache       *DiskCache
	indexFileCache  *IndexFileCache
	remoteCache     *RemoteCache

	perfCounterSets []*perfcounter.CounterSet

	ioMerger     *IOMerger
	decodedReads *decodedReadRegistry
	transports   *httpTransports
	// versions counts the writes and deletes of the objects reads, writes or deletes are
	// under way for.
	versions objectVersions

	parallelMode ParallelMode
}

// key mapping scheme:
// <KeyPrefix>/<file path> -> file content

var _ FileService = new(S3FS)
var _ ObjectIdentityFileService = new(S3FS)

type objectStorageBackend uint8

const (
	objectStorageAWS objectStorageBackend = iota
	objectStorageHDFS
	objectStorageMinio
	objectStorageQCloud
	objectStorageAliyun
	objectStorageDisk
)

// Provider construction and SQL admission must use the same precedence.
func selectObjectStorageBackend(args ObjectStorageArguments) objectStorageBackend {
	switch {
	case args.IsHDFS || strings.HasPrefix(strings.ToLower(args.Endpoint), "hdfs"):
		return objectStorageHDFS
	case args.IsMinio || strings.Contains(args.Endpoint, "ctyunapi.cn"):
		return objectStorageMinio
	case strings.Contains(args.Endpoint, "myqcloud.com"):
		return objectStorageQCloud
	case strings.Contains(args.Endpoint, "aliyuncs.com"):
		return objectStorageAliyun
	case strings.EqualFold(args.Endpoint, "disk"):
		return objectStorageDisk
	default:
		return objectStorageAWS
	}
}

func NewS3FS(
	ctx context.Context,
	args ObjectStorageArguments,
	cacheConfig CacheConfig,
	perfCounterSets []*perfcounter.CounterSet,
	noCache bool,
	noDefaultCredential bool,
) (*S3FS, error) {

	args.NoDefaultCredentials = args.NoDefaultCredentials || noDefaultCredential || args.callerCredentialsOnly
	args.raiseRequestRoom()
	// The room of the server is the connections of its own pool to each host: the
	// process's room split among the services of the process, at least minRequestRoom.
	room := min(cmp.Or(args.MaxConnsPerHost, maxConnsPerHost), int(cmp.Or(args.Concurrency, 1024)))
	room = max(minRequestRoom, room/max(1, int(processServices.Load())))
	if args.MaxConnsPerHost >= 0 && args.Concurrency >= 0 {
		args.MaxConnsPerHost = room
	}

	fs := &S3FS{
		name:            args.Name,
		keyPrefix:       args.KeyPrefix,
		perfCounterSets: perfCounterSets,
		ioMerger:        NewIOMerger(),
		parallelMode:    args.ParallelMode,
		transports:      new(httpTransports),
	}
	args.transports = fs.transports
	built := false
	defer func() {
		// A file service that fails to build closes the idle connections of its
		// transports.
		if !built {
			fs.transports.closeIdleConnections()
		}
	}()

	var err error
	var storage ObjectStorage
	switch selectObjectStorageBackend(args) {

	case objectStorageHDFS:
		// HDFS
		storage, err = NewHDFS(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	case objectStorageMinio:
		// MinIO SDK
		storage, err = NewMinioSDK(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	case objectStorageQCloud:
		// 腾讯云
		storage, err = NewQCloudSDK(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	case objectStorageAliyun:
		// 阿里云
		storage, err = NewAliyunSDK(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	case objectStorageDisk:
		// disk based
		storage, err = newDiskObjectStorage(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	default:
		// AWS SDK
		storage, err = NewAwsSDKv2(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	}

	fs.rawStorage = storage
	fs.server = newObjectStorageServer(storage, room)
	fs.server.setName(args.Name)
	fs.server.memoryLimit = int64(min(uint64(args.ObjectStorageMemory), math.MaxInt64))
	metric.FSObjectStorageRoom.WithLabelValues(args.Name).Set(float64(fs.server.capacity))
	logutil.Info("object storage server",
		zap.String("name", args.Name),
		zap.Int("room", fs.server.capacity),
		zap.Int("background-room", fs.server.backgroundMax),
		zap.Int64("memory", fs.server.memoryLimit),
	)

	// cache
	if !noCache {
		if err := fs.initCaches(ctx, cacheConfig); err != nil {
			return nil, err
		}
		if fs.diskCache != nil {
			fs.diskCache.server = fs.server
			fs.diskCache.prefetchObjects.runWhole = fs.runWholeFill
		}
	}

	built = true
	return fs, nil
}

var _ ObjectCopier = new(S3FS)

// CopyObject performs a provider-side copy when both file services are backed
// by compatible object-store SDKs. It intentionally returns (false, nil) for
// incompatible backends so callers can retain a streaming fallback.
func (s *S3FS) CopyObject(
	ctx context.Context,
	srcFS FileService,
	srcPath string,
	dstPath string,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if _, err := parseFilePathAtService(srcPath, ""); err != nil {
		return false, err
	}
	dstParsed, err := parseFilePathAtService(dstPath, s.name)
	if err != nil {
		return false, err
	}
	src, srcPath, err := resolveS3CopySource(srcFS, srcPath)
	if err != nil || src == nil {
		return false, err
	}
	srcParsed, err := parseFilePathAtService(srcPath, src.name)
	if err != nil {
		return false, err
	}
	if _, ok := s.rawStorage.(objectStorageCopier); !ok {
		return false, nil
	}
	srcKey := src.pathToKey(srcParsed.File)
	dstKey := s.pathToKey(dstParsed.File)
	res, err := s.server.Do(ctx, existsRequest{key: dstKey})
	if err != nil {
		return false, err
	}
	if res.ok {
		return false, moerr.NewFileAlreadyExistsNoCtx(dstPath)
	}
	return DoWithRetryContext(
		ctx,
		"CopyObject",
		func() (bool, error) {
			res, err := s.server.Do(ctx, copyRequest{src: src.rawStorage, srcKey: srcKey, dstKey: dstKey})
			return res.ok, err
		},
		maxRetryAttemps,
		IsRetryableError,
	)
}

func resolveS3CopySource(fs FileService, filePath string) (*S3FS, string, error) {
	switch f := fs.(type) {
	case *S3FS:
		return f, filePath, nil
	case *subPathFS:
		p, err := f.toUpstreamFilePath(filePath)
		if err != nil {
			return nil, "", err
		}
		return resolveS3CopySource(f.upstream, p)
	case *FileServices:
		p, err := parseFilePathAtService(filePath, "")
		if err != nil {
			return nil, "", err
		}
		name := p.Service
		if name == "" {
			name = f.defaultName
		}
		upstream, ok := f.mappings[strings.ToLower(name)]
		if !ok {
			return nil, "", moerr.NewNoServiceNoCtx(name)
		}
		return resolveS3CopySource(upstream, filePath)
	default:
		return nil, "", nil
	}
}

// IsS3BackedFileService reports whether filePath resolves to an S3FS through
// the supplied FileService. Callers that enforce storage-specific policy must
// resolve FileServices and SubPath wrappers instead of relying on the visible
// service name: deployments may give an S3-backed service an arbitrary name.
// Resolution is metadata-only and never opens the object store.
func IsS3BackedFileService(fs FileService, filePath string) bool {
	if fs == nil {
		return false
	}
	s3, _, err := resolveS3CopySource(fs, filePath)
	return err == nil && s3 != nil
}

func (s *S3FS) AllocateCacheData(ctx context.Context, size int) fscache.Data {
	if s.memCache != nil {
		return s.memCache.AllocateCacheData(ctx, size)
	}
	return DefaultCacheDataAllocator().AllocateCacheData(ctx, size)
}

func (s *S3FS) AllocateCacheDataWithHint(ctx context.Context, size int, hints malloc.Hints) fscache.Data {
	if s.memCache != nil {
		return s.memCache.AllocateCacheDataWithHint(ctx, size, hints)
	}
	return DefaultCacheDataAllocator().AllocateCacheDataWithHint(ctx, size, hints)
}

func (s *S3FS) CopyToCacheData(ctx context.Context, data []byte) fscache.Data {
	if s.memCache != nil {
		return s.memCache.CopyToCacheData(ctx, data)
	}
	return DefaultCacheDataAllocator().CopyToCacheData(ctx, data)
}

func (s *S3FS) BackingSize(size int) int {
	if s.memCache != nil {
		return s.memCache.BackingSize(size)
	}
	return DefaultCacheDataAllocator().BackingSize(size)
}

func (s *S3FS) initCaches(ctx context.Context, config CacheConfig) error {
	caches, err := newFileServiceCaches(ctx, config, s.perfCounterSets, s.name, true)
	if err != nil {
		return err
	}
	s.remoteCache = caches.remote
	s.memCache = caches.memory
	s.memCachePostSet = s.memCache != nil && len(config.CacheCallbacks.PostSet) > 0
	s.diskCache = caches.disk
	s.indexFileCache = caches.index
	if s.memCache != nil {
		s.decodedReads = newDecodedReadRegistry(min(int64(*config.MemoryCapacity), s.memCache.cache.Capacity()))
	}
	return nil
}

func (s *S3FS) Name() string {
	return s.name
}

func (s *S3FS) pathToKey(filePath string) string {
	return pathpkg.Join(s.keyPrefix, filePath)
}

func (s *S3FS) keyToPath(key string) string {
	path := strings.TrimPrefix(key, s.keyPrefix)
	path = strings.TrimLeft(path, "/")
	return path
}

func (s *S3FS) List(ctx context.Context, dirPath string) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		ctx, span := trace.Start(ctx, "S3FS.List")
		defer span.End()
		start := time.Now()
		defer func() {
			metric.FSReadDurationList.Observe(time.Since(start).Seconds())
		}()

		path, err := ParsePathAtService(dirPath, s.name)
		if err != nil {
			yield(nil, err)
			return
		}
		prefix := s.pathToKey(path.File)
		if prefix != "" {
			prefix += "/"
		}

		for entry, err := range s.server.list(ctx, prefix) {
			if err != nil {
				yield(nil, err)
				return
			}

			if entry.IsDir {
				filePath := s.keyToPath(entry.Name)
				filePath = strings.TrimRight(filePath, "/")
				_, name := pathpkg.Split(filePath)
				if !yield(&DirEntry{
					Name:  name,
					IsDir: true,
				}, nil) {
					break
				}

			} else {
				filePath := s.keyToPath(entry.Name)
				filePath = strings.TrimRight(filePath, "/")
				_, name := pathpkg.Split(filePath)
				if !yield(&DirEntry{
					Name:  name,
					IsDir: false,
					Size:  entry.Size,
				}, nil) {
					break
				}
			}

		}

	}
}

func (s *S3FS) StatFile(ctx context.Context, filePath string) (*DirEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, span := trace.Start(ctx, "S3FS.StatFile")
	defer span.End()
	start := time.Now()
	defer func() {
		metric.FSReadDurationStat.Observe(time.Since(start).Seconds())
	}()
	path, err := parseFilePathAtService(filePath, s.name)
	if err != nil {
		return nil, err
	}
	key := s.pathToKey(path.File)

	res, err := s.server.Do(ctx, statRequest{key: key})
	if err != nil {
		return nil, err
	}

	return &DirEntry{
		Name:  pathpkg.Base(filePath),
		IsDir: false,
		Size:  res.n,
	}, nil
}

func (s *S3FS) StatFileIdentity(ctx context.Context, filePath string) (ObjectIdentity, error) {
	if err := ctx.Err(); err != nil {
		return ObjectIdentity{}, err
	}
	path, err := parseFilePathAtService(filePath, s.name)
	if err != nil {
		return ObjectIdentity{}, err
	}
	res, err := s.server.Do(ctx, statIdentityRequest{key: s.pathToKey(path.File)})
	if err != nil {
		return ObjectIdentity{}, err
	}
	if err := res.identity.Validate(); err != nil {
		return ObjectIdentity{}, err
	}
	return res.identity, nil
}

func (s *S3FS) OpenReadWithIdentity(
	ctx context.Context,
	filePath string,
	offset, size int64,
	expected ObjectIdentity,
) (io.ReadCloser, error) {
	if err := expected.Validate(); err != nil {
		return nil, err
	}
	if offset < 0 || size == 0 || size < -1 || offset > expected.Size ||
		(size > 0 && size > expected.Size-offset) {
		return nil, moerr.NewInvalidInput(ctx, "conditional read is outside the fixed object identity")
	}
	path, err := parseFilePathAtService(filePath, s.name)
	if err != nil {
		return nil, err
	}
	if _, ok := s.rawStorage.(objectStorageIdentityReader); !ok {
		return nil, moerr.NewNotSupported(ctx, "conditional object storage read")
	}
	end := int64(-1)
	if size > 0 {
		end = offset + size
	}
	return s.openStream(ctx, rangeRead{key: s.pathToKey(path.File), start: offset, end: end, identity: &expected})
}

func (s *S3FS) WholeObjectPreloadSkipped(filePath string, group uint64) bool {
	if s.diskCache == nil {
		return false
	}
	path, err := parseFilePathAtService(filePath, s.name)
	if err != nil {
		return false
	}
	return s.diskCache.preloads.narrowRead(s.diskCache.objectKey(path.File), group, s.diskCache.wholeObjectFits)
}

func (s *S3FS) PrefetchFile(ctx context.Context, filePath string) error {
	return s.prefetchFile(ctx, filePath, 0)
}

// prefetchFile is PrefetchFile, whose split starts a part at splitAt.
func (s *S3FS) prefetchFile(ctx context.Context, filePath string, splitAt int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := parseFilePathAtService(filePath, s.name)
	if err != nil {
		return err
	}
	// An index object is filled only into the index-file cache.
	if s.diskCache == nil || s.indexObject(GetFileServicePolicy(ctx)) && !s.indexObjectFillable(GetFileServicePolicy(ctx)) {
		return nil
	}

	startLock := time.Now()
	defer func() {
		statistic.StatsInfoFromContext(ctx).AddS3FSPrefetchFileIOMergerTimeConsumption(time.Since(startLock))
	}()

	done, _ := s.ioMerger.Merge(s.fullObjectMergeKey(filePath, GetFileServicePolicy(ctx), true), maxIOWaitDuration)
	if done != nil {
		defer done()
	} else {
		// not wait in prefetch, return
		return nil
	}

	// load to disk cache, or to the index-file cache for an object it keeps
	target := s.fillTarget(GetFileServicePolicy(ctx), filePath)
	layout := s.prefetchedSize(path.File, splitAt)
	if target == nil {
		layout = s.cachedObjectSize(path.File, splitAt)
	}
	if err := s.diskCache.fillFileTo(
		withPrefetchFile(withBackgroundRequests(ctx)), path.File,
		func(ctx context.Context) (io.ReadCloser, error) {
			return s.newReadCloser(ctx, filePath)
		},
		true,
		storageFill,
		layout,
		target,
	); err != nil {
		return err
	}
	return nil
}

func (s *S3FS) newReadCloser(ctx context.Context, filePath string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	src := s.source(filePath)
	return &src, nil
}

// source returns the whole object at filePath, read through the server.
func (s *S3FS) source(filePath string) objectSource {
	return objectSource{g: s.server, key: s.pathToKey(filePath), end: -1}
}

// readSources are the shared sources of its bytes a read may take them from instead of
// reading them itself.
type readSources struct {
	// indexRead is set when it reads the index-file cache.
	indexRead bool
	// tier is where it caches the bytes it reads.
	tier cacheTier
	// flights is set when it takes its bytes from the prefetch objects under way that hold
	// them, through readFromFlights.
	flights bool
	// window is set when its range read may read prefetch ranges around it, through
	// prefetchRead, as prefetchUnit allows.
	window bool
	// caches is set when the read caches the bytes it reads in the disk cache: it joins only
	// prefetch objects that cache theirs.
	caches bool
	// fetch is set when its range read takes its bytes from a prefetch object, joined or
	// its own, through fetchRange.
	fetch bool
}

// sourcesFor returns the shared sources a read of vector under ctx may take its bytes from.
func (s *S3FS) sourcesFor(ctx context.Context, vector *IOVector) readSources {
	p := vector.Policy
	// A read that skips the disk cache cannot read what a download puts there. The reads
	// of a download join no prefetch object.
	// A streamed entry past the bytes a prefetch object buffers opens its own reader.
	join := s.diskCache != nil && !p.Any(SkipDiskCacheReads) && !isDownload(ctx) &&
		vector.materializes(s.diskCache.memoryPrefetchMax)
	columns := p.Any(ColumnPrefetch, ExactRead)
	tier := s.tierOf(p)
	return readSources{
		indexRead: s.indexObjectReadable(p),
		tier:      tier,
		flights:   join && columns,
		window:    join && tier == diskTier,
		caches:    p.CacheIOEntry() && tier == diskTier,
		fetch:     join,
	}
}

// firstNeeded returns the least offset of the entries of vector not done.
func firstNeeded(vector *IOVector) int64 {
	first := int64(-1)
	for i := range vector.Entries {
		if e := &vector.Entries[i]; !e.done && (first < 0 || e.Offset < first) {
			first = e.Offset
		}
	}
	return max(first, 0)
}

// prefetchedSize returns the layout of the object of file: the size a prefetch told of,
// or an error when none did, and splitAt.
func (s *S3FS) prefetchedSize(file string, splitAt int64) objectLayout {
	return func(context.Context) (int64, int64, error) {
		if size, ok := s.diskCache.prefetched.size(s.diskCache.objectKey(file)); ok {
			return size, splitAt, nil
		}
		return 0, 0, errObjectSizeUnknown
	}
}

// cachedObjectSize is prefetchedSize, which learns the size of an object none told of
// from object storage when the disk cache holds a range of it from its start, so a fill
// finds the object cached as the range [0, size).
func (s *S3FS) cachedObjectSize(file string, splitAt int64) objectLayout {
	told := s.prefetchedSize(file, splitAt)
	return func(ctx context.Context) (int64, int64, error) {
		size, splitAt, err := told(ctx)
		if err == nil || !s.diskCache.ranges.startsAt0(s.diskCache.objectKey(file)) {
			return size, splitAt, err
		}
		res, err := s.server.Do(ctx, statRequest{key: s.pathToKey(file)})
		if err != nil {
			return 0, 0, errObjectSizeUnknown
		}
		return res.n, 0, nil
	}
}

func (s *S3FS) Write(ctx context.Context, vector IOVector) (err error) {
	defer func() {
		if errors.Is(err, io.EOF) {
			panic("found EOF in Write")
		}
	}()

	if err := ctx.Err(); err != nil {
		return err
	}

	var bytesWritten int
	start := time.Now()
	defer func() {
		metric.FSWriteDurationWrite.Observe(time.Since(start).Seconds())
		metric.S3WriteIOBytesHistogram.Observe(float64(bytesWritten))
	}()

	// check existence
	path, err := parseFilePathAtService(vector.FilePath, s.name)
	if err != nil {
		return err
	}
	// The write keys its object as its object storage key spells it.
	vector.FilePath, path.File = s.canonicalFilePath(vector.FilePath, path.File)
	key := s.pathToKey(path.File)
	existsStart := time.Now()
	exists := false
	if !exclusiveWrite(ctx) {
		var res result
		res, err = s.server.Do(ctx, existsRequest{key: key})
		exists = res.ok
	}
	metric.FSWriteDurationExists.Observe(time.Since(existsStart).Seconds())
	if err != nil {
		return err
	}
	if exists {
		return moerr.NewFileAlreadyExistsNoCtx(vector.FilePath)
	}

	// A path written again: the caches hold nothing of its old object once the write
	// uploads, nothing read of it during the write is published, and a read overlapping
	// the write returns ErrObjectChanged. The write publishes its own cache copy.
	v := s.versions.changeStart(path.File)
	defer s.versions.changeEnd(path.File, v)
	own, ended := s.cacheChangeStart(path.File)
	defer ended()
	if err := s.clearForWrite(ctx, vector.FilePath, path.File); err != nil {
		return err
	}
	bytesWritten, err = s.write(ctx, vector, own)
	return err
}

// cacheChangeStart begins a change of the object at file in the disk and index-file
// caches, and returns the disk cache's change, nil without a disk cache, and its end.
func (s *S3FS) cacheChangeStart(file string) (*objectChange, func()) {
	var own *objectChange
	if s.diskCache != nil {
		own = s.diskCache.changeStart(file)
	}
	var indexChange *objectChange
	indexed := s.cachesIndexObjects()
	if indexed {
		indexChange = s.indexFileCache.changeStart(IndexObjectEntry(file))
	}
	return own, func() {
		if indexed {
			s.indexFileCache.changeEnd(IndexObjectEntry(file), indexChange)
		}
		if s.diskCache != nil {
			s.diskCache.changeEnd(file, own)
		}
	}
}

// canReplayWriteEntries only admits contiguous in-memory input. Streaming
// readers and gaps keep the original upload-capture path.
func canReplayWriteEntries(entries []IOEntry) bool {
	var offset int64
	for _, entry := range entries {
		if entry.ReaderForWrite != nil || entry.Size < 0 || entry.Offset != offset ||
			int64(len(entry.Data)) != entry.Size || entry.Size > math.MaxInt64-offset {
			return false
		}
		offset += entry.Size
	}
	return true
}

// write uploads vector, then fills the disk cache under own, the change of the write.
func (s *S3FS) write(ctx context.Context, vector IOVector, own *objectChange) (bytesWritten int, err error) {
	ctx, span := trace.Start(ctx, "S3FS.write")
	defer span.End()

	path, err := parseFilePathAtService(vector.FilePath, s.name)
	if err != nil {
		return 0, err
	}

	// sort
	slices.SortFunc(vector.Entries, func(a, b IOEntry) int {
		return cmp.Compare(a.Offset, b.Offset)
	})

	// A validated in-memory vector is read with a cursor for both the upload and the
	// cache fill, both during Write, without cloning or mutating its entries.
	size := vector.size()
	writeDiskCache := s.diskCache != nil && !vector.Policy.Any(SkipDiskCacheWrites)
	replayDiskCache := writeDiskCache && size != nil && canReplayWriteEntries(vector.Entries)
	// Bytes the vector holds in memory are written as they are; others are read from it.
	var reader io.Reader
	var body io.ReaderAt
	var n atomic.Int64
	var diskCacheCopy *cacheCopy
	if size != nil && canReplayWriteEntries(vector.Entries) {
		body = entriesBody(vector.Entries)
		n.Store(*size)
	} else {
		reader = newIOEntriesReader(ctx, vector.Entries)
		reader = &countingReader{R: reader, C: &n}
		if writeDiskCache && !replayDiskCache {
			// The bytes read for the upload are copied into a temporary file of the disk
			// cache, removed when the write returns. A file the cache cannot create is a
			// disk-cache error: the write uploads without filling the cache.
			f, err := s.diskCache.createCacheTempFile(s.diskCache.path)
			if err != nil {
				if err := s.diskCache.observeWriteResult(s.diskCache.path, err); err != nil {
					return 0, err
				}
				writeDiskCache = false
			} else {
				diskCacheCopy = &cacheCopy{f: f}
				defer diskCacheCopy.remove()
				reader = io.TeeReader(reader, diskCacheCopy)
			}
		}
		// some SDKs can't handle unknown reader type
		if size != nil {
			reader = io.LimitReader(reader, *size)
		}
	}

	var expire *time.Time
	if !vector.ExpireAt.IsZero() {
		expire = &vector.ExpireAt
	}
	key := s.pathToKey(path.File)
	enableParallel := false
	parallelMode := s.parallelMode
	if mode, ok := parallelModeFromContext(ctx); ok {
		parallelMode = mode
	}
	switch parallelMode {
	case ParallelForce:
		enableParallel = true
	case ParallelAuto:
		if size == nil || *size >= minMultipartPartSize {
			enableParallel = true
		}
	}
	if size == nil {
		logutil.Info("s3 write unknown-size stream",
			zap.String("key", key),
			zap.Uint8("parallel-mode", uint8(parallelMode)),
			zap.Bool("parallel-enabled", enableParallel),
		)
	}

	storageStart := time.Now()
	if err := s.writeObject(ctx, key, reader, body, size, expire, enableParallel && !exclusiveWrite(ctx)); err != nil {
		return 0, err
	}
	metric.FSWriteDurationStorage.Observe(time.Since(storageStart).Seconds())
	bytesWritten = int(n.Load())
	// The cache fill is dropped when another change of the object is counted during the
	// write, or comes after it.
	if own != nil {
		ctx = withOwnChange(ctx, own)
	}

	// write to disk cache
	if writeDiskCache {
		diskCacheStart := time.Now()
		var cacheErr error
		if replayDiskCache {
			consumed := n.Load()
			cacheErr = s.diskCache.fillFile(ctx, vector.FilePath, func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(&replayDataReader{ctx: context.Background(), entries: vector.Entries, remaining: consumed}), nil
			}, true, contentFill, nil)
		} else if diskCacheCopy.err != nil {
			cacheErr = s.diskCache.observeWriteResult(diskCacheCopy.f.Name(), diskCacheCopy.err)
		} else {
			cacheErr = s.diskCache.fillFile(ctx, vector.FilePath, func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(io.NewSectionReader(diskCacheCopy.f, 0, diskCacheCopy.n)), nil
			}, true, contentFill, nil)
		}
		if cacheErr != nil {
			return 0, cacheErr
		}
		metric.FSWriteDurationDiskCacheSet.Observe(time.Since(diskCacheStart).Seconds())
	}

	return bytesWritten, nil
}

// cacheCopy is a temporary file the bytes of a write are copied into for the disk cache.
// A failed write to it ends the copy, not the write: err holds the failure.
type cacheCopy struct {
	f   *os.File
	n   int64
	err error
}

func (c *cacheCopy) Write(p []byte) (int, error) {
	if c.err == nil {
		var n int
		n, c.err = c.f.Write(p)
		c.n += int64(n)
	}
	return len(p), nil
}

// remove closes and removes the file.
func (c *cacheCopy) remove() {
	_ = c.f.Close()
	_ = os.Remove(c.f.Name())
}

// writePartSize is the size of the parts S3FS writes an object in.
var writePartSize int64 = defaultParallelMultipartPartSize

// entriesBody returns the bytes of entries, contiguous from 0 and held in memory, as
// they are.
func entriesBody(entries []IOEntry) io.ReaderAt {
	if len(entries) == 1 {
		return bytes.NewReader(entries[0].Data)
	}
	slices := make(bytesReaderAt, len(entries))
	for i, e := range entries {
		slices[i] = e.Data
	}
	return slices
}

// writeObject writes as the object key the size bytes of body when it is set, which are
// in memory and sent as they are, otherwise the size bytes of r, or all when size is nil.
// Object storage that writes in parts gets each part of r read before its request, at
// once when parallel is set; the disk object storage gets the bytes staged in its own
// temporary file and published by one request; other object storage gets r copied into
// a temporary file of the process first, then sent by one request.
func (s *S3FS) writeObject(ctx context.Context, key string, r io.Reader, body io.ReaderAt, size *int64, expire *time.Time, parallel bool) error {
	concurrency := 1
	if parallel {
		concurrency = runtime.NumCPU()
	}
	options := &ParallelMultipartOption{PartSize: writePartSize, Concurrency: concurrency, Expire: expire}
	switch raw := s.server.raw.(type) {
	case multipartStorage:
		if body != nil {
			return writeBytes(ctx, s.server, key, body, *size, options)
		}
		return writeParts(ctx, s.server, key, r, size, options)
	case *diskObjectStorage:
		if body != nil {
			r = io.NewSectionReader(body, 0, *size)
		}
		tempPath, err := raw.stage(ctx, key, r, size)
		if err != nil {
			return err
		}
		if _, err := s.server.Do(ctx, publishRequest{key: key, tempPath: tempPath}); err != nil {
			_ = os.Remove(tempPath)
			return err
		}
		return nil
	}
	if body != nil {
		_, err := s.server.Do(ctx, putRequest{key: key, body: body, size: *size, expire: expire})
		return err
	}
	f, err := createUnlinkedTemp("mo-fs-write-*")
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	n, err := io.Copy(f, r)
	if err != nil {
		return err
	}
	if size != nil && n != *size {
		return moerr.NewSizeNotMatchNoCtx(key)
	}
	_, err = s.server.Do(ctx, putRequest{key: key, body: f, size: n, expire: expire})
	return err
}

// Read reads the entries of vector. A read during which a write or delete of its object
// was counted, or that ended while one was under way, returns ErrObjectChanged, whether
// it read its entries or failed, unless it found no object: it withholds what it read,
// and the caches it filled are only those the object did not change for. The read keys
// its object as its object storage key spells it, and gives the caller's spelling back
// when it returns. A read that fails, or ends without returning, closes the streams it
// gave its entries; every entry it gave no stream keeps the stream it held.
func (s *S3FS) Read(ctx context.Context, vector *IOVector) (err error) {
	var version readVersion
	if path, perr := parseFilePathAtService(vector.FilePath, s.name); perr == nil {
		if filePath, file := s.canonicalFilePath(vector.FilePath, path.File); file != path.File {
			original := vector.FilePath
			vector.FilePath, path.File = filePath, file
			defer func() { vector.FilePath = original }()
		}
		version = s.versions.begin(path.File)
		defer s.versions.end(path.File, version)
	}
	prior := takeStreams(vector)
	toEnd := readsToEnd(vector)
	returned, rejected := false, false
	defer func() {
		vector.joined = nil
		if err != nil || !returned {
			closeStreams(vector)
		}
		if rejected {
			rejectRead(vector, toEnd)
		}
		restoreStreams(vector, prior)
	}()
	err = s.readEntries(ctx, vector, version)
	returned = true
	if !version.changed() || moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		return err
	}
	rejected = true
	return errors.Join(ErrObjectChanged, moerr.NewInternalErrorNoCtxf("object %s changed during the read", vector.FilePath))
}

// rejectRead releases what a read read, clears the bytes of every entry, so the caller
// holds none of them, and gives the entries at toEnd back their size of -1.
func rejectRead(vector *IOVector, toEnd []int) {
	vector.ReleaseReadResultOnError()
	for i := range vector.Entries {
		e := &vector.Entries[i]
		if e.releaseData != nil {
			e.releaseData()
			e.releaseData = nil
		}
		e.Data = nil
	}
	for _, i := range toEnd {
		vector.Entries[i].Size = -1
	}
}

// readsToEnd returns the indexes of the entries of vector that read to the end of the
// object, or nil when none does.
func readsToEnd(vector *IOVector) []int {
	var toEnd []int
	for i := range vector.Entries {
		if vector.Entries[i].Size < 0 {
			toEnd = append(toEnd, i)
		}
	}
	return toEnd
}

// takeStreams returns the streams the entries of vector hold and clears them, so a stream
// an entry holds afterwards is one the read gave it; nil when no entry reads into a
// stream.
func takeStreams(vector *IOVector) []io.ReadCloser {
	if !slices.ContainsFunc(vector.Entries, func(e IOEntry) bool { return e.ReadCloserForRead != nil }) {
		return nil
	}
	streams := make([]io.ReadCloser, len(vector.Entries))
	for i := range vector.Entries {
		if r := vector.Entries[i].ReadCloserForRead; r != nil {
			streams[i] = *r
			*r = nil
		}
	}
	return streams
}

// restoreStreams gives the entries of vector the read gave no stream their streams of
// prior.
func restoreStreams(vector *IOVector, prior []io.ReadCloser) {
	for i := range prior {
		if r := vector.Entries[i].ReadCloserForRead; r != nil && *r == nil {
			*r = prior[i]
		}
	}
}

// closeStreams closes the streams the read gave the entries of vector and clears them.
func closeStreams(vector *IOVector) {
	for i := range vector.Entries {
		r := vector.Entries[i].ReadCloserForRead
		if r == nil || *r == nil {
			continue
		}
		_ = (*r).Close()
		*r = nil
	}
}

// readEntries reads the entries of vector for Read.
func (s *S3FS) readEntries(ctx context.Context, vector *IOVector, version readVersion) (err error) {
	var mark uint64
	markPending := s.diskCache != nil
	if markPending {
		mark = s.diskCache.readDeletes()
		for i := range vector.Entries {
			vector.Entries[i].readDeletes = mark
		}
	}
	vector.indexTier = s.indexObject(vector.Policy)
	// The disk cache's eviction of whole objects says nothing of an object the index-file
	// cache keeps.
	if vector.Policy.Any(NarrowRead) && !vector.Policy.SkipsFullFilePreloads() &&
		!s.indexObjectFillable(vector.Policy) &&
		s.WholeObjectPreloadSkipped(vector.FilePath, GetPreloadGroup(ctx)) {
		vector.Policy |= SkipFullFilePreloads
	}
	var finishDecode func()
	var decodePrepared bool
	var fillTicket *decodedFillTicket
	var fillAttempted bool
	finishFill := func() {
		ticket := fillTicket
		fillTicket = nil
		ticket.finish()
	}
	defer func() {
		if finishDecode != nil {
			finishDecode()
		}
	}()
	defer finishFill()
	// A merge leader must not wake its waiters until caller-visible cache work
	// has completed. Successful reads publish cache updates before returning,
	// so this defer marks the merge done only after those updates finish.
	// Async disk finalization is intentionally outside this generation: the
	// foreground read only admits that bounded work, and subsequent disk-cache
	// readers use their own bounded wait before falling back to object storage.
	var finishMerge func()
	defer func() {
		if finishMerge != nil {
			finishMerge()
		}
	}()

	// Record S3 IO and netwokIO(un memory IO) time Consumption
	stats := statistic.StatsInfoFromContext(ctx)
	ioStart := time.Now()
	defer func() {
		stats.AddIOAccessTimeConsumption(time.Since(ioStart))
		metric.FSReadDurationTotal.Observe(time.Since(ioStart).Seconds())
	}()

	if err := ctx.Err(); err != nil {
		return err
	}

	ctx = WithEventLogger(ctx)
	LogEvent(ctx, str_s3fs_read, vector)
	defer func() {
		LogEvent(ctx, str_read_return)
		LogSlowEvent(ctx, time.Millisecond*500)
	}()

	if len(vector.Entries) == 0 {
		return moerr.NewEmptyVectorNoCtx()
	}
	vector.resetCacheAdmission()
	// A read that noted a version parsed its path.
	if version.v == nil {
		if _, err := parseFilePathAtService(vector.FilePath, s.name); err != nil {
			return err
		}
	}

	// Run queued IOVectorCache updates only after read work succeeds. Deferring
	// them in registration order runs them in reverse; if one panics or calls
	// runtime.Goexit, the remaining registered updates still run.
	var updatesBuf [4]func(context.Context, *ioGeneration)
	cacheUpdates := updatesBuf[:0]
	var leading *ioGeneration
	finishCacheUpdates := func() error {
		for _, update := range cacheUpdates {
			defer update(ctx, leading)
		}
		return nil
	}

	for _, cache := range vector.Caches {

		t0 := time.Now()
		LogEvent(ctx, str_read_vector_Caches_begin)
		cacheReadErr := readCache(ctx, cache, vector)
		LogEvent(ctx, str_read_vector_Caches_end)
		metric.FSReadDurationReadVectorCache.Observe(time.Since(t0).Seconds())
		if cacheReadErr != nil {
			return cacheReadErr
		}
		if vector.allDone() {
			return finishCacheUpdates()
		}

		cacheUpdates = append(cacheUpdates, func(ctx context.Context, leading *ioGeneration) {
			t0 := time.Now()
			LogEvent(ctx, str_update_vector_Caches_begin)
			if !version.changed() {
				leading.runCallerCode(func() { _ = cache.Update(ctx, vector, false) })
			}
			LogEvent(ctx, str_update_vector_Caches_end)
			metric.FSReadDurationUpdateVectorCache.Observe(time.Since(t0).Seconds())
		})
	}

	mayReadMemoryCache := vector.Policy&SkipMemoryCacheReads == 0
	mayReadDiskCache := vector.Policy&SkipDiskCacheReads == 0
	forceMinimalRangeRead := false
	forcePerEntryRangeRead := false
	rereadDiskCache := false
read_memory_cache:
	if s.memCache != nil {

		t0 := time.Now()
		LogEvent(ctx, str_read_memory_cache_Caches_begin)
		cacheReadErr := readCache(ctx, s.memCache, vector)
		LogEvent(ctx, str_read_memory_cache_Caches_end)
		metric.FSReadDurationReadMemoryCache.Observe(time.Since(t0).Seconds())
		if cacheReadErr != nil {
			return cacheReadErr
		}
		if vector.allDone() {
			return finishCacheUpdates()
		}

		cacheUpdates = append(cacheUpdates, func(ctx context.Context, leading *ioGeneration) {
			t0 := time.Now()
			LogEvent(ctx, str_update_memory_cache_begin)
			version.publish(func() {
				if !s.memCachePostSet {
					_ = s.memCache.Update(ctx, vector, true)
					return
				}
				// The PostSet callbacks are caller code of the read.
				leading.runCallerCode(func() { _ = s.memCache.Update(ctx, vector, true) })
			}, func() {
				_ = s.memCache.DeletePaths(ctx, []string{vector.FilePath})
			})
			LogEvent(ctx, str_update_memory_cache_end)
			metric.FSReadDurationUpdateMemoryCache.Observe(time.Since(t0).Seconds())
		})
	}

read_disk_cache:
	if markPending {
		markPending = false
		// The fills the read makes are not registered or published after a change of
		// the object counted since it began.
		ctx = withDeletesMark(ctx, mark-1)
	}
	if !decodePrepared {
		decodePrepared = true
		finishDecode, fillTicket, fillAttempted, err = s.prepareSharedDecodeForRead(vector)
		if err != nil {
			return err
		}
		if fillAttempted {
			if fillTicket != nil && !fillTicket.leader {
				if err = fillTicket.wait(ctx, sharedDecodeFillWait); err != nil {
					finishFill()
					return err
				}
			}
			if err = readCache(ctx, s.memCache, vector); err != nil {
				finishFill()
				return err
			}
			if vector.allDone() {
				return finishCacheUpdates()
			}
			if fillTicket != nil && !fillTicket.leader {
				// This request did not receive an admitted disk-cache fill. Do
				// not carry its notification participation into remote or S3 IO.
				finishFill()
			}
		}
	}
	if s.sourcesFor(ctx, vector).indexRead {
		if err := s.readIndexObject(ctx, vector); err != nil {
			finishFill()
			return err
		}
		if vector.allDone() {
			return finishCacheUpdates()
		}
	}

	if s.readsDiskCache(vector.Policy) {

		t0 := time.Now()
		LogEvent(ctx, str_read_disk_cache_Caches_begin)
		// Record which entries are not done before reading from disk cache
		undoneBefore := make(map[int]bool)
		for i, entry := range vector.Entries {
			undoneBefore[i] = !entry.done
		}
		cacheReadErr := readCache(ctx, s.diskCache, vector)
		LogEvent(ctx, str_read_disk_cache_Caches_end)
		metric.FSReadDurationReadDiskCache.Observe(time.Since(t0).Seconds())
		if cacheReadErr != nil {
			finishFill()
			return cacheReadErr
		}
		// Count bytes actually read from disk cache (entries that became done and from disk cache)
		var actualDiskReadBytes int64
		for i, entry := range vector.Entries {
			if undoneBefore[i] && entry.done && entry.fromCache == s.diskCache {
				actualDiskReadBytes += entry.Size
			}
		}
		// Record disk read size
		if actualDiskReadBytes > 0 {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.DiskReadSize.Add(actualDiskReadBytes)
			})
		}
		if vector.allDone() {
			return finishCacheUpdates()
		}

		// try to cache IOEntry if not caching the full file, in the disk cache only
		if vector.Policy.CacheIOEntry() && s.tierOf(vector.Policy) == diskTier {
			cacheUpdates = append(cacheUpdates, func(ctx context.Context, _ *ioGeneration) {
				t0 := time.Now()
				LogEvent(ctx, str_update_disk_cache_Caches_begin)
				_ = s.diskCache.Update(ctx, vector, true)
				LogEvent(ctx, str_update_disk_cache_Caches_end)
				metric.FSReadDurationUpdateDiskCache.Observe(time.Since(t0).Seconds())
			})
		}
		finishFill()

	}

	if s.remoteCache != nil {
		t0 := time.Now()
		LogEvent(ctx, str_read_remote_cache_Caches_begin)
		err := readCache(ctx, s.remoteCache, vector)
		LogEvent(ctx, str_read_remote_cache_Caches_end)
		metric.FSReadDurationReadRemoteCache.Observe(time.Since(t0).Seconds())
		if err != nil {
			return err
		}
		if vector.allDone() {
			return finishCacheUpdates()
		}
	}

	// A read the caches do not hold joins the fills of its object waiting to start.
	src := s.sourcesFor(ctx, vector)
	joined := s.joinFills(ctx, vector, src)
	if joined {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	// An exact read of bytes a flight is reading waits for them instead of reading them.
	flights := src.flights
	if flights {
		if path, perr := parseFilePathAtService(vector.FilePath, s.name); perr == nil {
			if err := s.diskCache.readFromFlights(ctx, path.File, vector, src.caches); err != nil {
				finishFill()
				return err
			}
			if vector.allDone() {
				return finishCacheUpdates()
			}
		}
	}

	// A read that joined a download, or read the flights, reads the caches again.
	if joined || flights {
		if err := s.recheckPublished(ctx, vector); err != nil {
			return err
		}
		if vector.allDone() {
			return finishCacheUpdates()
		}
	}

	if vector.fillStopped && !forcePerEntryRangeRead && !forceMinimalRangeRead {
		if _, _, expensive := vector.expensiveMinimalRangeRead(); expensive {
			forcePerEntryRangeRead = true
		} else {
			forceMinimalRangeRead = true
		}
	}
	// An exact read reads its entries apart when one range around them holds other bytes.
	if vector.Policy.Any(ColumnPrefetch, ExactRead) && !forcePerEntryRangeRead && vector.sparse() {
		forcePerEntryRangeRead = true
	}
	if forcePerEntryRangeRead || forceMinimalRangeRead {
		goto read_s3
	}
	if mayReadMemoryCache || mayReadDiskCache {
		// may read caches, merge
		mergeKey := s.readMergeKey(vector)
		if mergeKey.FullObject && !mergeKey.CacheFill {
			// Stream-only reads cannot publish a reusable cache artifact, so
			// serializing them behind an unrelated request only adds head-of-line
			// blocking without eliminating any storage read.
			goto read_s3
		}
		LogEvent(ctx, str_ioMerger_Merge_begin)
		startLock := time.Now()
		done, generation, gen := s.ioMerger.lead(mergeKey)
		if gen != nil {
			leading = gen
			ctx = withMergeLeader(ctx, gen)
		}
		if done != nil {
			finishMerge = done
			stats.AddS3FSReadIOMergerTimeConsumption(time.Since(startLock))
			metric.FSReadDurationIOMerger.Observe(time.Since(startLock).Seconds())
			LogEvent(ctx, str_ioMerger_Merge_initiate)
			LogEvent(ctx, str_ioMerger_Merge_end)
		} else {
			LogEvent(ctx, str_ioMerger_Merge_wait)
			// A full-object read does not wait for the one that holds its merge.
			var completed bool
			var waitErr error
			if !mergeKey.FullObject {
				completed, waitErr = waitForIOGeneration(ctx, mergeKey, generation, maxIOWaitDuration)
			}
			stats.AddS3FSReadIOMergerTimeConsumption(time.Since(startLock))
			metric.FSReadDurationIOMerger.Observe(time.Since(startLock).Seconds())
			LogEvent(ctx, str_ioMerger_Merge_end)
			if waitErr != nil {
				return waitErr
			}
			if !completed && mergeKey.FullObject && mayReadDiskCache && !rereadDiskCache {
				// The download of the merge's holder may be under way by now.
				rereadDiskCache = true
				goto read_disk_cache
			}
			if !completed && mergeKey.FullObject {
				logicalBytes, spanBytes, expensive := vector.expensiveMinimalRangeRead()
				if mergeKey.CacheFill && expensive {
					LogEvent(ctx, str_ioMerger_Merge_wait_expensive_range,
						logicalBytes, spanBytes)
					waitStart := time.Now()
					completed, waitErr = waitForIOGeneration(
						ctx,
						mergeKey,
						generation,
						maxIOWaitDuration,
					)
					waitTime := time.Since(waitStart)
					stats.AddS3FSReadIOMergerTimeConsumption(waitTime)
					metric.FSReadDurationIOMerger.Observe(waitTime.Seconds())
					if waitErr != nil {
						return waitErr
					}
					if !completed {
						forcePerEntryRangeRead = true
						if mayReadMemoryCache {
							goto read_memory_cache
						}
						goto read_disk_cache
					}
					if mayReadMemoryCache {
						goto read_memory_cache
					}
					goto read_disk_cache
				}
				if expensive {
					forcePerEntryRangeRead = true
					goto read_s3
				}
				forceMinimalRangeRead = true
				if rangeKey, ok := s.singleEntryRangeMergeKey(vector); ok {
					LogEvent(ctx, str_ioMerger_Merge_begin)
					rangeMergeStart := time.Now()
					rangeDone, rangeGeneration, rangeGen := s.ioMerger.lead(rangeKey)
					if rangeGen != nil {
						leading = rangeGen
						ctx = withMergeLeader(ctx, rangeGen)
					}
					if rangeDone != nil {
						finishMerge = rangeDone
						stats.AddS3FSReadIOMergerTimeConsumption(time.Since(rangeMergeStart))
						metric.FSReadDurationIOMerger.Observe(time.Since(rangeMergeStart).Seconds())
						LogEvent(ctx, str_ioMerger_Merge_initiate)
						LogEvent(ctx, str_ioMerger_Merge_end)
					} else {
						LogEvent(ctx, str_ioMerger_Merge_wait)
						completed, waitErr = waitForIOGeneration(
							ctx, rangeKey, rangeGeneration, maxIOWaitDuration,
						)
						rangeMergeTime := time.Since(rangeMergeStart)
						stats.AddS3FSReadIOMergerTimeConsumption(rangeMergeTime)
						metric.FSReadDurationIOMerger.Observe(rangeMergeTime.Seconds())
						LogEvent(ctx, str_ioMerger_Merge_end)
						if waitErr != nil {
							return waitErr
						}
						if completed {
							if mayReadMemoryCache {
								goto read_memory_cache
							}
							goto read_disk_cache
						}
					}
				}
				goto read_s3
			}
			if completed {
				if mayReadMemoryCache {
					goto read_memory_cache
				}
				goto read_disk_cache
			}
			// The local bound expired. Do not join the same generation again;
			// make bounded follower progress through the normal range read.
			goto read_s3
		}
	}

read_s3:
	// Count bytes that will be read from S3 (entries that are not done yet)
	var s3ReadBytes int64
	for _, entry := range vector.Entries {
		if !entry.done {
			s3ReadBytes += entry.Size
		}
	}
	s3ReadStart := time.Now()
	if forcePerEntryRangeRead {
		err = s.readEntriesIndividually(ctx, vector)
	} else if s.streamsApart(ctx, vector) {
		err = s.readStreamsApart(ctx, vector, forceMinimalRangeRead)
	} else {
		err = s.read(ctx, vector, forceMinimalRangeRead, false)
	}
	if err != nil {
		return err
	}
	metric.FSReadDurationS3Read.Observe(time.Since(s3ReadStart).Seconds())
	// Record S3 read size (all bytes read from S3)
	if s3ReadBytes > 0 {
		perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
			counter.FileService.S3ReadSize.Add(s3ReadBytes)
		})
	}

	return finishCacheUpdates()
}

// recheckPublished reads the entries of vector not done from what a source the read
// joined, or a fill it gave up, may have published since the caches were read: the
// index-file cache, for an index object, otherwise the disk cache. A flight caches its bytes
// before it ends.
func (s *S3FS) recheckPublished(ctx context.Context, vector *IOVector) error {
	if s.sourcesFor(ctx, vector).indexRead {
		if err := s.readIndexObject(ctx, vector); err != nil || vector.allDone() {
			return err
		}
	}
	if !s.readsDiskCache(vector.Policy) {
		return nil
	}
	return readCache(ctx, s.diskCache, vector)
}

// streamsApart reports whether vector has entries not done that join the fills holding
// their bytes beside streamed entries that do not, so that a read reads each of those
// streamed entries by itself.
func (s *S3FS) streamsApart(ctx context.Context, vector *IOVector) bool {
	if s.diskCache == nil || vector.Policy.Any(SkipDiskCacheReads) || isDownload(ctx) {
		return false
	}
	max := s.diskCache.memoryPrefetchMax
	var joins, streams bool
	for i := range vector.Entries {
		if e := &vector.Entries[i]; !e.done {
			if e.materializes(max) {
				joins = true
			} else {
				streams = true
			}
		}
	}
	return joins && streams
}

// readStreamsApart reads the entries of vector not done that materialize as one vector,
// then each streamed entry that does not by itself.
func (s *S3FS) readStreamsApart(ctx context.Context, vector *IOVector, forceMinimalRangeRead bool) error {
	max := s.diskCache.memoryPrefetchMax
	sub := func(entries []IOEntry) *IOVector {
		return &IOVector{FilePath: vector.FilePath, Entries: entries, ExpireAt: vector.ExpireAt,
			Policy: vector.Policy, indexTier: vector.indexTier}
	}
	var joined, streamed []int
	for i := range vector.Entries {
		if e := &vector.Entries[i]; !e.done {
			if e.materializes(max) {
				joined = append(joined, i)
			} else {
				streamed = append(streamed, i)
			}
		}
	}
	rest := sub(make([]IOEntry, 0, len(joined)))
	firstValidated := int64(math.MaxInt64)
	for _, i := range joined {
		rest.Entries = append(rest.Entries, vector.Entries[i])
		firstValidated = min(firstValidated, vector.Entries[i].Offset)
	}
	err := s.read(ctx, rest, forceMinimalRangeRead, false)
	for j, i := range joined {
		vector.Entries[i] = rest.Entries[j]
	}
	if err != nil {
		return err
	}
	for _, i := range streamed {
		if err := ctx.Err(); err != nil {
			return err
		}
		single := sub([]IOEntry{vector.Entries[i]})
		err := s.read(ctx, single, true, single.Entries[0].Offset > firstValidated)
		vector.Entries[i] = single.Entries[0]
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *S3FS) readEntriesIndividually(ctx context.Context, vector *IOVector) error {
	// Read exact entry ranges when a full-object cache fill cannot serve this
	// request, without fetching the potentially much larger sparse envelope.
	// Only a fully consumed and validated buffered entry proves that later
	// offsets are beyond an otherwise readable object.
	// The entries are read by offset, so an entry beyond the object's end is read after
	// one before it proved the object readable.
	firstValidatedOffset := int64(math.MaxInt64)
	order := make([]int, 0, len(vector.Entries))
	for i := range vector.Entries {
		if !vector.Entries[i].done {
			order = append(order, i)
		}
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return cmp.Compare(vector.Entries[a].Offset, vector.Entries[b].Offset)
	})
	for _, i := range order {
		if err := ctx.Err(); err != nil {
			return err
		}
		single := &IOVector{
			FilePath:  vector.FilePath,
			Entries:   []IOEntry{vector.Entries[i]},
			ExpireAt:  vector.ExpireAt,
			Policy:    vector.Policy,
			indexTier: vector.indexTier,
		}
		if err := s.read(ctx, single, true, single.Entries[0].Offset > firstValidatedOffset); err != nil {
			return err
		}
		vector.Entries[i] = single.Entries[0]
		entry := &vector.Entries[i]
		if !entry.streams() {
			firstValidatedOffset = min(firstValidatedOffset, entry.Offset)
		}
	}
	return nil
}

func (s *S3FS) ReadCache(ctx context.Context, vector *IOVector) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	if len(vector.Entries) == 0 {
		return moerr.NewEmptyVectorNoCtx()
	}
	path, err := parseFilePathAtService(vector.FilePath, s.name)
	if err != nil {
		return err
	}
	if filePath, file := s.canonicalFilePath(vector.FilePath, path.File); file != path.File {
		original := vector.FilePath
		vector.FilePath = filePath
		defer func() { vector.FilePath = original }()
	}

	for _, cache := range vector.Caches {
		if err := readCache(ctx, cache, vector); err != nil {
			return err
		}
		if vector.allDone() {
			return nil
		}
		defer func() {
			if err != nil {
				return
			}
			err = cache.Update(ctx, vector, false)
		}()
	}

	if s.memCache != nil {
		if err := readCache(ctx, s.memCache, vector); err != nil {
			return err
		}
		if vector.allDone() {
			return nil
		}
	}

	return nil
}

func (s *S3FS) read(ctx context.Context, vector *IOVector, forceMinimalRangeRead, laterSparseRange bool) (err error) {
	if vector.allDone() {
		// all cache hit
		return nil
	}

	path, err := parseFilePathAtService(vector.FilePath, s.name)
	if err != nil {
		return err
	}

	min, max, readFullObject := s.readRange(vector)
	// The full-object policy is a disk-cache fill optimization, not a request
	// to download unused bytes when no disk cache can retain them; an index object is
	// cached whole only by a streamed fill. A read of an object with a running fill of a
	// range of it, into its cache, reads its own range, so no fill reads bytes a running
	// fill holds.
	if readFullObject && (forceMinimalRangeRead || s.diskCache == nil ||
		s.tierOf(vector.Policy) == indexTier && !s.shouldStreamFullObjectToDiskCache(vector) ||
		s.diskCache.rangeRunning(path.File, vector.indexTier)) {
		min, max = vector.readMinimalRange()
		readFullObject = false
	}

	// HDFS preserves its envelope read because seeking past EOF returns a
	// backend-specific error rather than HTTP 416.
	if !readFullObject {
		if _, isHDFS := s.rawStorage.(*HDFS); !isHDFS && vector.shouldSplitSparseRead(min, max) {
			return s.readEntriesIndividually(ctx, vector)
		}
	}

	key := s.pathToKey(path.File)
	// The earliest range has already succeeded, so a later 416 is a short object, just as
	// it is for the original envelope read.
	sparseErr := func(err error) error {
		if status, ok := objectStorageStatusCode(err); laterSparseRange && ok && status == 416 {
			return moerr.NewUnexpectedEOFNoCtx(path.File)
		}
		return err
	}
	// rangeOf returns the read of the bytes [min, max), to the end when max is nil.
	rangeOf := func(min, max *int64) rangeRead {
		rr := rangeRead{key: key, start: *min, end: -1}
		if max != nil {
			rr.end = *max
		}
		return rr
	}
	src := objectSource{g: s.server, key: key, end: -1}

	if readFullObject && s.shouldStreamFullObjectToDiskCache(vector) {
		if s.diskCache.fillsUnderWay(path.File) {
			metric.FSPrefetchReadOwnRunningCounter.Inc()
		} else {
			metric.FSPrefetchReadOwnDownloadCounter.Inc()
		}
		done, err := s.readFullObjectToDiskCacheStreaming(ctx, vector, path.File, src)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		// A fill stopped or skipped may have left the bytes cached meanwhile.
		if err := s.recheckPublished(ctx, vector); err != nil || vector.allDone() {
			return err
		}
		// A skipped cache fill does not imply the cache file is readable: another
		// writer may still own its asynchronous publication after releasing the
		// I/O merge. Fetch only the missing ranges instead of reading the whole
		// object again without a cache publication to amortize that read.
		if _, _, expensive := vector.expensiveMinimalRangeRead(); expensive {
			return s.readEntriesIndividually(ctx, vector)
		}
		min, max = vector.readMinimalRange()
		readFullObject = false
	}

	// A range read may take its bytes from cached prefetch ranges and reads of them
	// under way, reading only the missing blocks around it.
	var prefetchContent []byte
	var prefetchReads int
	var fetchedUncached bool
	sources := s.sourcesFor(ctx, vector)
	if !readFullObject && min != nil && max != nil && sources.window {
		if unit, ok := s.diskCache.prefetchUnit(vector); ok {
			content, reads, ok, err := s.diskCache.prefetchRead(ctx, path.File, vector.Policy, vector.Entries, *min, *max, unit, src)
			if err != nil {
				return sparseErr(err)
			}
			prefetchReads = reads
			if ok {
				prefetchContent = content
			}
		}
	}

	// a function to get data lazily
	var contentBytes []byte
	var contentErr error
	var getContentDone bool
	getContent := func(ctx context.Context) (bs []byte, err error) {
		t0 := time.Now()
		LogEvent(ctx, str_get_content_begin)
		defer func() {
			LogEvent(ctx, str_get_content_end, len(bs))
			metric.FSReadDurationGetContent.Observe(time.Since(t0).Seconds())
		}()
		ctx, spanC := trace.Start(ctx, "S3FS.read.getContent")
		defer spanC.End()
		if getContentDone {
			return contentBytes, contentErr
		}
		defer func() {
			contentBytes = bs
			contentErr = err
			getContentDone = true
		}()

		tStart := time.Now()
		var res result
		res, err = s.server.Do(ctx, rangeOf(min, max))
		bs = res.data
		metric.FSReadDurationIOReadAll.Observe(time.Since(tStart).Seconds())
		if err != nil {
			return nil, sparseErr(err)
		}
		return
	}

	// Any other range read takes its bytes from a prefetch object, which other reads of
	// them join. A read that streams an entry to its caller opens its own reader.
	if prefetchContent == nil && !readFullObject && min != nil && max != nil && sources.fetch {
		// The read caches its entries unless the prefetch object caches its bytes.
		policy := vector.Policy
		if sources.tier != diskTier {
			policy |= SkipDiskCacheWrites
		}
		content, ok, cached, err := s.diskCache.fetchRange(ctx, path.File, policy, vector.indexTier, *min, *max, src)
		if err != nil {
			return sparseErr(err)
		}
		if ok {
			prefetchContent, prefetchReads, fetchedUncached = content, 1, !cached
		}
	}
	if prefetchContent != nil {
		contentBytes, getContentDone = prefetchContent, true
	}

	numNotDoneEntries := 0
	defer func() {
		if prefetchContent == nil || prefetchReads > 0 {
			metric.FSReadS3Counter.Add(float64(numNotDoneEntries))
		}
	}()
	for i, entry := range vector.Entries {
		if entry.done {
			continue
		}
		numNotDoneEntries++

		start := entry.Offset - *min

		if entry.Size == 0 {
			return moerr.NewEmptyRangeNoCtx(path.File)
		}

		// a function to get entry data lazily
		getData := func(ctx context.Context) ([]byte, error) {
			LogEvent(ctx, str_get_data_begin)
			t0 := time.Now()
			defer func() {
				LogEvent(ctx, str_get_data_end)
				metric.FSReadDurationGetEntryData.Observe(time.Since(t0).Seconds())
			}()
			ctx, spanD := trace.Start(ctx, "S3FS.reader.getData")
			defer spanD.End()
			if entry.Size < 0 {
				// read to end
				content, err := getContent(ctx)
				if err != nil {
					return nil, err
				}
				if start >= int64(len(content)) {
					return nil, moerr.NewEmptyRangeNoCtx(path.File)
				}
				return content[start:], nil
			}
			content, err := getContent(ctx)
			if err != nil {
				return nil, err
			}
			end := start + entry.Size
			if end > int64(len(content)) {
				return nil, moerr.NewUnexpectedEOFNoCtx(path.File)
			}
			if start == end {
				return nil, moerr.NewEmptyRangeNoCtx(path.File)
			}
			return content[start:end], nil
		}

		setData := true
		var data []byte

		if w := vector.Entries[i].WriterForRead; w != nil {
			setData = false
			if getContentDone {
				// data is ready
				data, err = getData(ctx)
				if err != nil {
					return err
				}
				t0 := time.Now()
				LogEvent(ctx, str_write_writerforread_begin)
				runCallerCode(ctx, func() { err = writeAll(w, data) })
				LogEvent(ctx, str_write_writerforread_end)
				metric.FSReadDurationWriteToWriter.Observe(time.Since(t0).Seconds())
				if err != nil {
					return err
				}

			} else if err := func() error {
				// The range is read before the writer runs; its backing is freed once the
				// writer returns.
				reader, err := s.openStream(ctx, rangeOf(entryRange(entry)))
				if err != nil {
					return sparseErr(err)
				}
				defer reader.Close()
				if err := reader.wait(ctx, true); err != nil {
					return sparseErr(err)
				}
				if entry.Size > 0 && reader.length() < entry.Size {
					return moerr.NewUnexpectedEOFNoCtx(path.File)
				}
				var buf []byte
				put := ioBufferPool.Get(&buf)
				defer put.Put()
				t0 := time.Now()
				LogEvent(ctx, str_io_copybuffer_begin)
				runCallerCode(ctx, func() { _, err = io.CopyBuffer(w, reader, buf) })
				LogEvent(ctx, str_io_copybuffer_end)
				metric.FSReadDurationWriteToWriter.Observe(time.Since(t0).Seconds())
				return err
			}(); err != nil {
				return err
			}
		}

		if ptr := vector.Entries[i].ReadCloserForRead; ptr != nil {
			setData = false
			if getContentDone {
				// data is ready
				data, err = getData(ctx)
				if err != nil {
					return err
				}
				reader, err := s.streamOf(ctx, data)
				if err != nil {
					return err
				}
				*ptr = reader

			} else {
				reader, err := s.openStream(ctx, rangeOf(entryRange(entry)))
				if err != nil {
					return sparseErr(err)
				}
				*ptr = reader
			}
		}

		// set Data field
		if setData {
			data, err = getData(ctx)
			if err != nil {
				return err
			}
			if int64(len(entry.Data)) < entry.Size || entry.Size < 0 {
				entry.Data = data
				if entry.Size < 0 {
					entry.Size = int64(len(data))
				}
			} else {
				copy(entry.Data, data)
			}
		}

		if err = entry.setCachedData(ctx, s); err != nil {
			return err
		}

		entry.inPrefetchRange = prefetchContent != nil && !fetchedUncached
		vector.Entries[i] = entry
	}

	// write to disk cache
	if readFullObject &&
		contentErr == nil &&
		len(contentBytes) > 0 &&
		s.tierOf(vector.Policy) == diskTier {
		t0 := time.Now()
		LogEvent(ctx, str_disk_cache_setfile_begin)
		// The content is not cached after a delete of the object since the read began.
		fillCtx := ctx
		if vector.Entries[0].readDeletes > 0 {
			fillCtx = withDeletesMark(ctx, vector.Entries[0].readDeletes-1)
		}
		err := s.diskCache.setFileContent(fillCtx, vector.FilePath, contentBytes, true)
		LogEvent(ctx, str_disk_cache_setfile_end)
		metric.FSReadDurationSetCachedData.Observe(time.Since(t0).Seconds())
		if err != nil {
			return err
		}
	}

	return nil
}

// entryRange returns the range of entry in the object, to its end when max is nil.
func entryRange(entry IOEntry) (min, max *int64) {
	if entry.Size > 0 {
		max = ptrTo(entry.Offset + entry.Size)
	}
	return &entry.Offset, max
}

func (s *S3FS) shouldStreamFullObjectToDiskCache(vector *IOVector) bool {
	if s.diskCache == nil || s.tierOf(vector.Policy) == noTier {
		return false
	}
	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.done {
			continue
		}
		if entry.Size == 0 {
			return false
		}
		if entry.streams() {
			return false
		}
	}
	return true
}

func (s *S3FS) readMergeKey(vector *IOVector) IOMergeKey {
	min, max, full := s.readRange(vector)
	if full {
		return s.fullObjectMergeKey(vector.FilePath, vector.Policy, s.willCacheFullObject(vector))
	}
	return vector.ioMergeKeyWithRange(IOMergeKey{Path: vector.FilePath, Policy: vector.Policy}, min, max)
}

// fullObjectMergeKey returns the IO-merge key of a whole-object read or fill of filePath
// under policy: a full-object read and a prefetch of the object download the same bytes
// into the same tier, and a fill of each tier has its own key.
func (s *S3FS) fullObjectMergeKey(filePath string, policy Policy, cacheFill bool) IOMergeKey {
	key := IOMergeKey{Path: filePath, FullObject: true, CacheFill: cacheFill}
	if s.tierOf(policy) == indexTier {
		key.Policy = IndexFileObject
	}
	return key
}

func (s *S3FS) singleEntryRangeMergeKey(vector *IOVector) (IOMergeKey, bool) {
	var target *IOEntry
	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.done {
			continue
		}
		if target != nil || entry.Offset < 0 || entry.Size <= 0 ||
			entry.Offset > math.MaxInt64-entry.Size ||
			entry.streams() {
			return IOMergeKey{}, false
		}
		target = entry
	}
	if target == nil {
		return IOMergeKey{}, false
	}

	canPublish := target.ToCacheData != nil && target.cacheAllocationMode != cacheAllocationTransient && s.memCache != nil &&
		!vector.Policy.Any(SkipMemoryCacheReads, SkipMemoryCacheWrites)
	if canPublish && vector.Policy.Any(MemoryCacheNoEvict) && s.memCache.cannotReserveWithoutEviction(target.CachedDataSize) {
		canPublish = false
	}
	if !canPublish {
		canPublish = s.tierOf(vector.Policy) == diskTier && vector.Policy.CacheIOEntry() &&
			!vector.Policy.Any(SkipDiskCacheReads)
	}
	if !canPublish {
		return IOMergeKey{}, false
	}

	return IOMergeKey{
		Path:      vector.FilePath,
		Offset:    target.Offset,
		End:       target.Offset + target.Size,
		Policy:    vector.Policy,
		CacheFill: true,
	}, true
}

func (s *S3FS) willCacheFullObject(vector *IOVector) bool {
	if s.diskCache == nil || s.tierOf(vector.Policy) == noTier {
		return false
	}
	willReadFullObject := false
	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.done {
			continue
		}
		if entry.Size == 0 {
			return false
		}
		if !entry.streams() {
			willReadFullObject = true
		}
	}
	return willReadFullObject
}

func (s *S3FS) readFullObjectToDiskCacheStreaming(
	ctx context.Context,
	vector *IOVector,
	file string,
	src objectSource,
) (done bool, err error) {
	read := newFullObjectDiskCacheReader(vector)

	t0 := time.Now()
	LogEvent(ctx, str_disk_cache_setfile_begin)
	defer LogEvent(ctx, str_disk_cache_setfile_end)
	defer func() { metric.FSReadDurationSetCachedData.Observe(time.Since(t0).Seconds()) }()

	// The download outlives ctx once the reader returned; until then ctx
	// cancels it. It keeps ctx's deadline and ends when the disk cache closes.
	fillCtx, cancelFill := context.WithCancel(context.WithoutCancel(ctx))
	if deadline, ok := ctx.Deadline(); ok {
		fillCtx, cancelFill = context.WithDeadline(fillCtx, deadline)
	}
	// The download is not registered after a delete of the object since the read began.
	if len(vector.Entries) > 0 && vector.Entries[0].readDeletes > 0 {
		fillCtx = withDeletesMark(fillCtx, vector.Entries[0].readDeletes-1)
	}
	stopCancelFill := context.AfterFunc(ctx, cancelFill)
	defer stopCancelFill()
	stopOnClose := func() bool { return false }
	if closing := s.diskCache.pub.ctx; closing != nil {
		stopOnClose = context.AfterFunc(closing, cancelFill)
	}
	type admittedDownload struct {
		download *objectDownload
		file     io.ReaderAt
		// waited ends the read's wait for the download, which starts before it is sent.
		waited func()
	}
	started := make(chan admittedDownload, 1)
	setDone := make(chan error, 1)
	go func() {
		err := s.diskCache.fillFileTo(fillCtx, vector.FilePath, func(ctx context.Context) (io.ReadCloser, error) {
			// The reader holds the download's file before any byte is fetched, so the
			// bytes stay readable whatever the download does next.
			var admitted admittedDownload
			var download *objectDownload
			if fill := fillOf(ctx); fill != nil {
				download = fill.joinableDownload()
			}
			if download != nil {
				if f, ok := download.acquire(); ok {
					admitted = admittedDownload{download: download, file: f, waited: download.idle.wait()}
				}
			}
			started <- admitted
			return &src, nil
		}, true, storageFill, s.prefetchedSize(file, firstNeeded(vector)), s.fillTarget(vector.Policy, vector.FilePath))
		setDone <- err
	}()
	var setErr error
	setFinished := false
	waitSet := func() error {
		if !setFinished {
			setErr, setFinished = <-setDone, true
		}
		stopOnClose()
		cancelFill()
		return setErr
	}

	var admitted admittedDownload
	select {
	case admitted = <-started:
	case setErr = <-setDone:
		setFinished = true
		// A download that started and already ended still has the bytes it wrote.
		select {
		case admitted = <-started:
		default:
		}
	}
	// A delete of the object, a close of the cache, a source that stops sending or one that
	// ends short stops the download, not the read, which then reads its ranges.
	stopped := func(err error) bool {
		return sourceStopped(err) && ctx.Err() == nil
	}
	if admitted.download == nil {
		if err := waitSet(); err != nil {
			if stopped(err) {
				return false, nil
			}
			return true, err
		}
		// SetFile may skip an existing file or a busy publication reservation.
		// The caller must fall back without assuming a cache file is readable.
		return false, nil
	}
	download := admitted.download
	defer admitted.waited()
	defer func() {
		defer download.release()
		read.finish(download, done && err == nil)
	}()

	captured, captureErr := read.capture(ctx, download, admitted.file, file)
	if err := ctx.Err(); err != nil {
		cancelFill()
		_ = waitSet()
		return true, err
	}
	if captureErr != nil {
		// The bytes are read elsewhere once the download ends.
		_ = waitSet()
		return false, nil
	}
	if captured && s.server.takeFill(0) {
		stopCancelFill()
		go func() {
			_ = waitSet()
			s.diskCache.endFill()
		}()
		return true, read.fillVector(ctx, s, file)
	}
	if err := waitSet(); err != nil && !captured {
		if stopped(err) {
			return false, nil
		}
		return true, err
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	if !captured {
		captured, captureErr = read.capture(ctx, download, admitted.file, file)
		if err := ctx.Err(); err != nil {
			return true, err
		}
		if captureErr != nil || !captured && !download.isComplete() {
			// The file is unreadable, or SetFile did not consume the whole reader: the
			// bytes are read elsewhere, without trusting a partial download.
			return false, nil
		}
	}
	return true, read.fillVector(ctx, s, file)
}

type fullObjectDiskCacheReader struct {
	vector   *IOVector
	captures []fullObjectEntryCapture
	toServe  int64
}

type fullObjectEntryCapture struct {
	index  int
	offset int64
	size   int64
	data   bytes.Buffer
	read   bool
}

func newFullObjectDiskCacheReader(vector *IOVector) *fullObjectDiskCacheReader {
	ret := &fullObjectDiskCacheReader{
		vector: vector,
	}
	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.done {
			continue
		}
		ret.captures = append(ret.captures, fullObjectEntryCapture{
			index:  i,
			offset: entry.Offset,
			size:   entry.Size,
		})
	}
	return ret
}

// errCaptureUnreadable is the error of a capture that cannot read the bytes the download
// wrote from its file.
var errCaptureUnreadable = moerr.NewInternalErrorNoCtx("fileservice: download file unreadable")

// capture reads available ranges from the request's admitted file. An incomplete
// object may leave a range partial. It returns ctx's error, or errCaptureUnreadable for a
// file it cannot read.
func (r *fullObjectDiskCacheReader) capture(
	ctx context.Context, download *objectDownload, source io.ReaderAt, file string,
) (bool, error) {
	all := true
	for i := range r.captures {
		c := &r.captures[i]
		if c.read {
			continue
		}
		end := int64(-1)
		if c.size >= 0 {
			end = c.offset + c.size
		}
		// The read that started the download waits for its own bytes as long as its context
		// allows.
		written, ok := download.waitFor(ctx, c.offset, end)
		if ok || download.isComplete() {
			want := written - c.offset
			if c.size >= 0 {
				want = min(want, c.size)
			}
			if want > 0 {
				c.data.Reset()
				n, err := io.Copy(&c.data, io.NewSectionReader(source, c.offset, want))
				if ctxErr := ctx.Err(); ctxErr != nil {
					return false, ctxErr
				}
				if err != nil || n != want {
					return false, errCaptureUnreadable
				}
				if ok {
					r.toServe += n
				}
			}
			c.read = ok
		}
		all = all && c.read
	}
	return all, nil
}

// finish charges captured bytes once, while the request still holds the file.
func (r *fullObjectDiskCacheReader) finish(download *objectDownload, success bool) {
	n := r.toServe
	r.toServe = 0
	if success && n > 0 {
		download.serve(n)
	}
}

func (r *fullObjectDiskCacheReader) fillVector(
	ctx context.Context,
	allocator CacheDataAllocator,
	file string,
) error {
	for i := range r.captures {
		capture := &r.captures[i]
		entry := r.vector.Entries[capture.index]
		if entry.Size == 0 {
			return moerr.NewEmptyRangeNoCtx(file)
		}

		data := capture.data.Bytes()
		if capture.size >= 0 {
			if int64(len(data)) < capture.size {
				return moerr.NewUnexpectedEOFNoCtx(file)
			}
		} else {
			if len(data) == 0 {
				return moerr.NewEmptyRangeNoCtx(file)
			}
			entry.Size = int64(len(data))
		}

		usingCapturedData := int64(len(entry.Data)) < entry.Size
		if usingCapturedData {
			entry.Data = data
		} else {
			copy(entry.Data, data)
		}

		if err := entry.setCachedData(ctx, allocator); err != nil {
			return err
		}
		if usingCapturedData && entry.CachedData != nil && entry.ReadCloserForRead == nil {
			entry.Data = nil
		}
		r.vector.Entries[capture.index] = entry
	}
	metric.FSReadS3Counter.Add(float64(len(r.captures)))
	return nil
}

// Delete deletes the objects of filePaths. It stops their prefetch fills before its
// request, so it never waits for room they hold, makes their cached bytes unreadable,
// and has the publishers remove their cached files without waiting for them.
func (s *S3FS) Delete(ctx context.Context, filePaths ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, span := trace.Start(ctx, "S3FS.Delete")
	defer span.End()

	// Every path is checked before any change starts; each is keyed as its object storage
	// key spells it.
	keys := make([]string, 0, len(filePaths))
	files := make([]string, 0, len(filePaths))
	canonical := make([]string, 0, len(filePaths))
	for _, filePath := range filePaths {
		path, err := parseFilePathAtService(filePath, s.name)
		if err != nil {
			return err
		}
		filePath, file := s.canonicalFilePath(filePath, path.File)
		keys = append(keys, s.pathToKey(file))
		files = append(files, file)
		canonical = append(canonical, filePath)
	}
	filePaths = canonical
	for _, file := range files {
		// Counted when the delete starts and again when it ends.
		v := s.versions.changeStart(file)
		defer s.versions.changeEnd(file, v)
		if s.diskCache != nil {
			// The delete is counted before its fills stop.
			s.diskCache.deletes.deleted(s.diskCache.objectKey(file))
			s.diskCache.dropFills(file)
		}
	}

	_, err := s.server.Do(ctx, deleteRequest{keys: keys})
	return errors.Join(
		err,
		func() error {
			if s.memCache == nil {
				return nil
			}
			return s.memCache.DeletePaths(ctx, filePaths)
		}(),
		func() error {
			if s.diskCache == nil {
				return nil
			}
			return s.diskCache.DeletePaths(ctx, filePaths)
		}(),
		func() error {
			if s.remoteCache == nil {
				return nil
			}
			return s.remoteCache.DeletePaths(ctx, filePaths)
		}(),
		s.deleteIndexObjects(filePaths),
	)
}

// clearForWrite removes the object at filePath, whose path at the service is file, from
// the caches before a write of it uploads: the memory cache at once, the disk cache and
// the index-file cache through their publishers, waiting for them or ctx.
func (s *S3FS) clearForWrite(ctx context.Context, filePath, file string) error {
	if s.memCache != nil {
		if err := s.memCache.DeletePaths(ctx, []string{filePath}); err != nil {
			return err
		}
	}
	if s.diskCache != nil {
		if err := s.diskCache.clearForWrite(ctx, file); err != nil && ctx.Err() != nil {
			return err
		}
	}
	if s.cachesIndexObjects() {
		if err := s.indexFileCache.clearForWrite(ctx, IndexObjectEntry(file)); err != nil && ctx.Err() != nil {
			return err
		}
	}
	return nil
}

// objectVersionStripes is the number of locks the versions of objects share by path.
const objectVersionStripes = 64

// objectVersions holds, by path at the service, the version of each object a read, a
// write or a delete is under way for, and of up to objectVersionsIdle objects of each
// stripe no read or change holds.
type objectVersions struct {
	stripes [objectVersionStripes]struct {
		mu sync.Mutex
		m  map[string]*objectVersion
	}
}

// objectVersionsIdle is the number of versions of a stripe kept while no read or change
// holds them.
const objectVersionsIdle = 16

// objectVersionsIdleScan is the number of versions a hold of a new path looks at for one
// it can take over.
const objectVersionsIdleScan = 4

// objectVersion counts the changes (writes and deletes) of an object and the changes of
// it under way.
type objectVersion struct {
	changes  atomic.Uint64
	changing atomic.Int64
	// holds is the reads and changes under way, guarded by the lock of its stripe.
	holds int
}

// readVersion is an object's change count a read noted. The zero readVersion is of no
// object.
type readVersion struct {
	v       *objectVersion
	changes uint64
}

// objectVersionKey returns the key of the object at path: the path as its object
// storage key spells it.
func objectVersionKey(path string) string {
	if isObjectVersionKey(path) {
		return path
	}
	return strings.TrimLeft(pathpkg.Clean(path), "/")
}

// isObjectVersionKey reports whether path is spelled as objectVersionKey spells it: not
// empty, with no leading or trailing slash, no empty element and no "." or ".." element.
func isObjectVersionKey(path string) bool {
	if path == "" || path[0] == '/' || path[len(path)-1] == '/' {
		return false
	}
	start := 0
	for i := 0; i <= len(path); i++ {
		if i < len(path) && path[i] != '/' {
			continue
		}
		switch path[start:i] {
		case "", ".", "..":
			return false
		}
		start = i + 1
	}
	return true
}

// canonicalFilePath returns filePath, whose file at the service is file, with that file
// spelled as objectFile spells it, and that file.
func (s *S3FS) canonicalFilePath(filePath, file string) (string, string) {
	canonical := s.objectFile(file)
	if canonical == file || !strings.HasSuffix(filePath, file) {
		return filePath, file
	}
	return filePath[:len(filePath)-len(file)] + canonical, canonical
}

// objectFile returns the one spelling of the files of the service whose object storage
// key is the key of file: the key relative to the key prefix.
func (s *S3FS) objectFile(file string) string {
	if isObjectVersionKey(file) {
		return file
	}
	key := s.pathToKey(file)
	prefix := pathpkg.Clean(s.keyPrefix)
	if prefix == "." {
		if key == "." {
			return objectVersionKey(file)
		}
		return key
	}
	if strings.HasPrefix(key, prefix+"/") {
		return key[len(prefix)+1:]
	}
	if key == prefix {
		return objectVersionKey(file)
	}
	// A key outside the prefix is spelled from the prefix: ".." for each element of the
	// prefix past the elements they share.
	prefixElems, keyElems := strings.Split(prefix, "/"), strings.Split(key, "/")
	shared := 0
	for shared < len(prefixElems) && shared < len(keyElems) && prefixElems[shared] == keyElems[shared] {
		shared++
	}
	elems := make([]string, 0, len(prefixElems)-shared+len(keyElems)-shared)
	for range prefixElems[shared:] {
		elems = append(elems, "..")
	}
	return pathpkg.Join(append(elems, keyElems[shared:]...)...)
}

func (o *objectVersions) hold(path string) *objectVersion {
	path = objectVersionKey(path)
	st := &o.stripes[maphash.String(objectDeletesSeed, path)%objectVersionStripes]
	st.mu.Lock()
	defer st.mu.Unlock()
	v := st.m[path]
	if v == nil {
		if st.m == nil {
			st.m = make(map[string]*objectVersion)
		}
		if len(st.m) >= objectVersionsIdle {
			// A version no read or change holds is taken over, counted from zero.
			scanned := 0
			for key, idle := range st.m {
				if idle.holds == 0 {
					delete(st.m, key)
					idle.changes.Store(0)
					idle.changing.Store(0)
					v = idle
					break
				}
				if scanned++; scanned == objectVersionsIdleScan {
					break
				}
			}
		}
		if v == nil {
			v = new(objectVersion)
		}
		st.m[path] = v
	}
	v.holds++
	return v
}

func (o *objectVersions) release(path string, v *objectVersion) {
	path = objectVersionKey(path)
	st := &o.stripes[maphash.String(objectDeletesSeed, path)%objectVersionStripes]
	st.mu.Lock()
	defer st.mu.Unlock()
	if v.holds--; v.holds == 0 && len(st.m) > objectVersionsIdle {
		delete(st.m, path)
	}
}

// begin notes the change count of the object at path for a read.
func (o *objectVersions) begin(path string) readVersion {
	v := o.hold(path)
	return readVersion{v: v, changes: v.changes.Load()}
}

// end ends the read of the object at path that noted r.
func (o *objectVersions) end(path string, r readVersion) {
	o.release(path, r.v)
}

// changeStart counts the start of a write or delete of the object at path.
func (o *objectVersions) changeStart(path string) *objectVersion {
	v := o.hold(path)
	v.changes.Add(1)
	v.changing.Add(1)
	return v
}

// changeEnd counts the end of the change of the object at path that changeStart began.
func (o *objectVersions) changeEnd(path string, v *objectVersion) {
	v.changes.Add(1)
	v.changing.Add(-1)
	o.release(path, v)
}

// changed reports whether a change of the object was counted since r was noted or is
// under way. The zero r never changes.
func (r readVersion) changed() bool {
	if r.v == nil {
		return false
	}
	return r.v.changes.Load() != r.changes || r.v.changing.Load() > 0
}

// publish runs publish unless the object changed since r was noted, and then runs undo
// when the object changed while publish ran. A change counts its start before it removes
// the object from the caches, so a publication either precedes that removal or is
// undone. The zero r runs publish.
func (r readVersion) publish(publish, undo func()) {
	if r.v == nil {
		publish()
		return
	}
	if r.changed() {
		return
	}
	publish()
	if r.changed() {
		undo()
	}
}

var _ ETLFileService = new(S3FS)

func (*S3FS) ETLCompatible() {}

var _ CachingFileService = new(S3FS)

// IndexFileCache returns the index-file cache, or nil.
func (s *S3FS) IndexFileCache() *IndexFileCache {
	return s.indexFileCache
}

func (s *S3FS) Close(ctx context.Context) {
	// The server closes first, so the room a stopped fill frees admits no request; then
	// the idle connections close and every fill stops, before the caches wait for the
	// reads in flight, so a read waiting for a fill ends.
	s.server.close()
	s.transports.closeIdleConnections()
	if s.diskCache != nil {
		s.diskCache.closePrefetches(ctx)
	}
	caches := fileServiceCaches{memory: s.memCache, disk: s.diskCache, index: s.indexFileCache}
	if s.decodedReads != nil {
		s.decodedReads.close(func() { caches.close(ctx) })
	} else {
		caches.close(ctx)
	}
}

func (s *S3FS) FlushCache(ctx context.Context) {
	if s.memCache != nil {
		s.memCache.Flush(ctx)
	}
	if s.diskCache != nil {
		s.diskCache.Flush(ctx)
	}
	if s.indexFileCache != nil {
		s.indexFileCache.disk.Flush(ctx)
	}
}

func (s *S3FS) Cost() *CostAttr {
	return &CostAttr{
		List: CostHigh,
	}
}

// streamDownload reads a range of an object in one request on its own goroutine: into a
// buffer when its size is known and its buffer fits the memory of the server when it
// opens, otherwise into an unlinked temporary file. Its reader reads the bytes as they arrive.
type streamDownload struct {
	cancel context.CancelFunc
	// done is closed once the request ends.
	done chan struct{}
	buf  []byte
	file *os.File
	free func()

	mu sync.Mutex
	// arrived is closed and replaced once more bytes are written or the fill ends.
	arrived chan struct{}
	written int64
	open    bool
	ended   bool
	err     error
	// closeErr is the error closing the body of the read, which Close returns.
	closeErr error
	closed   bool
}

// openStream starts the read rr, which sets neither buf nor file, under ctx and returns
// the reader of its bytes once its request is open, or the error that ended it before.
func (s *S3FS) openStream(ctx context.Context, rr rangeRead) (*streamReader, error) {
	t0 := time.Now()
	defer func() { metric.FSReadDurationGetReader.Observe(time.Since(t0).Seconds()) }()
	f := &streamDownload{arrived: make(chan struct{}), done: make(chan struct{}), free: func() {}}
	if rr.end >= 0 {
		if buf, free := s.streamBuffer(ctx, rr.end-rr.start); buf != nil {
			f.buf, f.free = buf, free
		}
	}
	if f.buf == nil {
		file, err := s.streamFile()
		if err != nil {
			return nil, err
		}
		f.file = file
	}
	rr.buf, rr.file, rr.progress = f.buf, f.file, fillProgress{stream: f}
	ctx, f.cancel = context.WithCancel(ctx)
	go func() {
		_, err := s.server.Do(ctx, rr)
		var source *diskCacheSourceError
		if errors.As(err, &source) {
			err = source.err
		}
		var closeErr *bodyCloseError
		if errors.As(err, &closeErr) {
			f.closeErr, err = closeErr.err, nil
		}
		f.end(err)
	}()
	r := &streamReader{f: f}
	if err := r.wait(ctx, false); err != nil {
		_ = r.Close()
		return nil, err
	}
	runtime.SetFinalizer(r, func(r *streamReader) { _ = r.Close() })
	return r, nil
}

// streamOf returns the reader of a stream of data, which it copies into a buffer taken
// of the memory of the server, or into an unlinked temporary file when that does not fit.
func (s *S3FS) streamOf(ctx context.Context, data []byte) (*streamReader, error) {
	f := &streamDownload{arrived: make(chan struct{}), done: make(chan struct{}), free: func() {},
		cancel: func() {}, written: int64(len(data)), open: true, ended: true}
	if buf, free := s.streamBuffer(ctx, int64(len(data))); buf != nil {
		copy(buf, data)
		f.buf, f.free = buf, free
	} else {
		file, err := s.streamFile()
		if err != nil {
			return nil, err
		}
		if _, err := file.WriteAt(data, 0); err != nil {
			_ = file.Close()
			return nil, err
		}
		f.file = file
	}
	close(f.done)
	r := &streamReader{f: f}
	runtime.SetFinalizer(r, func(r *streamReader) { _ = r.Close() })
	return r, nil
}

// streamBuffer returns a buffer of size bytes taken of the memory of the server, for a
// stream under ctx, and the function freeing it, or nil when size is past the memory limit
// of the disk cache or the buffer does not fit the memory now.
func (s *S3FS) streamBuffer(ctx context.Context, size int64) ([]byte, func()) {
	limit := int64(DefaultDiskPrefetchMemoryMax)
	if s.diskCache != nil {
		limit = s.diskCache.memoryPrefetchMax
	}
	charge, c := flightBufSize(size), requestClassOf(ctx)
	if size > limit || !s.server.takeMemory(charge, c) {
		return nil, nil
	}
	buf := getFlightBuf(size)
	return buf, func() {
		putFlightBuf(buf)
		s.server.freeMemory(charge, c)
	}
}

// streamFile returns an unlinked temporary file in the directory of the disk cache, or in
// the temporary directory of the process without one.
func (s *S3FS) streamFile() (*os.File, error) {
	var file *os.File
	var err error
	if s.diskCache != nil {
		file, err = s.diskCache.createCacheTempFile(s.diskCache.path)
	} else {
		file, err = os.CreateTemp("", "mo-fs-stream-*")
	}
	if err != nil {
		return nil, err
	}
	if err := os.Remove(file.Name()); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func (f *streamDownload) opened() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.open = true
	close(f.arrived)
	f.arrived = make(chan struct{})
}

func (f *streamDownload) wrote(n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.written += n
	close(f.arrived)
	f.arrived = make(chan struct{})
}

// end ends the fill with err.
func (f *streamDownload) end(err error) {
	f.mu.Lock()
	f.ended, f.err = true, err
	close(f.arrived)
	f.mu.Unlock()
	f.cancel()
	close(f.done)
}

// close stops the fill, waits for its request to end, frees its bytes, and returns the
// error closing the body of its read.
func (f *streamDownload) close() error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	f.cancel()
	<-f.done
	f.drop()
	return f.closeErr
}

func (f *streamDownload) drop() {
	if f.file != nil {
		_ = f.file.Close()
	}
	f.free()
}

// streamReader reads the bytes of a streamDownload from its start.
type streamReader struct {
	f         *streamDownload
	off       int64
	closeOnce sync.Once
	closeErr  error
}

func (r *streamReader) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	f := r.f
	for {
		f.mu.Lock()
		written, ended, err, arrived, closed := f.written, f.ended, f.err, f.arrived, f.closed
		f.mu.Unlock()
		if closed {
			return 0, os.ErrClosed
		}
		if r.off < written {
			n := int(min(int64(len(b)), written-r.off))
			if f.buf != nil {
				copy(b, f.buf[r.off:r.off+int64(n)])
			} else if n, err = f.file.ReadAt(b[:n], r.off); err != nil {
				return n, err
			}
			r.off += int64(n)
			return n, nil
		}
		if ended {
			if err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		<-arrived
	}
}

// wait waits until the fill ends, or, unless toEnd, until its request is open, or until
// ctx is done, and returns the error that ended the fill.
func (r *streamReader) wait(ctx context.Context, toEnd bool) error {
	f := r.f
	for {
		f.mu.Lock()
		ended, err, arrived, open := f.ended, f.err, f.arrived, f.open
		f.mu.Unlock()
		if ended {
			return err
		}
		if !toEnd && open {
			return nil
		}
		select {
		case <-arrived:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// length returns the number of bytes of the stream written so far.
func (r *streamReader) length() int64 {
	r.f.mu.Lock()
	defer r.f.mu.Unlock()
	return r.f.written
}

// Close stops the fill, and returns the error closing the body of its read, once ended.
func (r *streamReader) Close() error {
	r.closeOnce.Do(func() {
		runtime.SetFinalizer(r, nil)
		r.closeErr = r.f.close()
	})
	return r.closeErr
}
