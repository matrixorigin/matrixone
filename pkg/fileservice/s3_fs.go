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
	"io"
	"iter"
	"math"
	"net/http"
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
	// streams is the object storage streams read through, outside the server.
	streams         ObjectStorage
	keyPrefix       string
	objectNamespace string
	lastRange       atomic.Pointer[rangeProbe]

	memCache *MemCache
	// memCachePostSet is set when the memory cache runs PostSet callbacks in its updates.
	memCachePostSet bool
	diskCache       *DiskCache
	indexFileCache  *IndexFileCache
	// closeCaches releases the caches once, however many times Close runs.
	closeCaches sync.Once
	remoteCache *RemoteCache

	perfCounterSets []*perfcounter.CounterSet

	ioMerger     *IOMerger
	decodedReads *decodedReadRegistry
	transports   *httpTransports

	parallelMode ParallelMode

	// ghosts holds the objects being deleted, whose reads go to object storage.
	ghosts deleteGhosts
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
	if err := args.checkRequestRoom(); err != nil {
		return nil, err
	}
	if err := args.checkObjectStorageMemory(); err != nil {
		return nil, err
	}
	// The room of the server is the connections of its own pool to each host: the
	// smaller of the caps set by SQL, or the process's room split among the services of
	// the process, at least minRequestRoom.
	room := min(cmp.Or(args.MaxConnsPerHost, maxConnsPerHost), int(cmp.Or(args.Concurrency, 1024)))
	if args.callerCredentialsOnly && (args.MaxConnsPerHost > 0 || args.Concurrency > 0) {
		room = min(cmp.Or(args.MaxConnsPerHost, math.MaxInt), int(cmp.Or(args.Concurrency, math.MaxInt64)))
	} else {
		room = max(minRequestRoom, room/max(1, int(processServices.Load())))
	}
	args.MaxConnsPerHost = room

	fs := &S3FS{
		name:            args.Name,
		keyPrefix:       args.KeyPrefix,
		objectNamespace: args.Endpoint + "\x00" + args.Bucket,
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

	storage, err := newObjectStorage(ctx, args, perfCounterSets)
	if err != nil {
		return nil, err
	}
	// Streams read through the storage with an HTTP transport of their own, sized to the
	// open stream limit, sharing the client and credentials of storage.
	fs.streams = storage
	if s, ok := storage.(objectStorageWithStreams); ok {
		streamArgs := args
		streamArgs.streamConns = int(openStreams.limit())
		fs.streams, err = s.streamStorage(streamArgs)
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
			fs.Close(ctx)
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

// objectStorageWithStreams is an object storage over an HTTP connection pool.
type objectStorageWithStreams interface {
	// streamStorage returns the object storage of streams: the client and credentials of
	// the receiver with an HTTP transport made from args.
	streamStorage(args ObjectStorageArguments) (ObjectStorage, error)
}

// newObjectStorage returns the object storage of the backend of args.
func newObjectStorage(ctx context.Context, args ObjectStorageArguments, perfCounterSets []*perfcounter.CounterSet) (ObjectStorage, error) {
	switch selectObjectStorageBackend(args) {
	case objectStorageHDFS:
		return NewHDFS(ctx, args, perfCounterSets)
	case objectStorageMinio:
		return NewMinioSDK(ctx, args, perfCounterSets)
	case objectStorageQCloud:
		return NewQCloudSDK(ctx, args, perfCounterSets)
	case objectStorageAliyun:
		return NewAliyunSDK(ctx, args, perfCounterSets)
	case objectStorageDisk:
		return newDiskObjectStorage(ctx, args, perfCounterSets)
	default:
		return NewAwsSDKv2(ctx, args, perfCounterSets)
	}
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

func (s *S3FS) SupportsReadCancellation() bool {
	switch s.rawStorage.(type) {
	case *AwsSDKv2, *MinioSDK, *AliyunSDK, *QCloudSDK:
		return true
	default:
		// In particular, HDFS Open and FileReader.Read do not take a context.
		return false
	}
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

			// S3 may return an object for the directory marker itself in
			// Contents. It is not a child of this directory.
			if entry.Name == prefix {
				continue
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
					etag:  entry.etag,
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

// SupportsConcurrentIfMatchReads reports whether the stream backend supports
// context-cancellable reads of the current object with an If-Match condition.
func (s *S3FS) SupportsConcurrentIfMatchReads() bool {
	switch s.streams.(type) {
	case *AwsSDKv2, *QCloudSDK:
		return true
	default:
		return false
	}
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
	if _, ok := s.streams.(objectStorageIdentityReader); !ok {
		return nil, moerr.NewNotSupported(ctx, "conditional object storage read")
	}
	end := int64(-1)
	if size > 0 {
		end = offset + size
	}
	return s.openStream(ctx, s.pathToKey(path.File), offset, end, &expected)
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

// fencePrefetch fences the object at file in the disk cache before it checks for a delete
// of it, so a delete that the check misses trips the fence. It reports false, with nothing
// to release, when the object is being deleted.
func (s *S3FS) fencePrefetch(file string) (*fence, func(), bool) {
	key := s.diskCache.objectKey(file)
	fc := s.diskCache.pub.fence(key)
	release := func() { s.diskCache.pub.unfence(key, fc) }
	if s.ghosts.exist(cleanObjectPath(file)) {
		release()
		return nil, nil, false
	}
	return fc, release, true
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
	if s.diskCache == nil {
		return nil
	}
	fc, release, ok := s.fencePrefetch(path.File)
	if !ok {
		return nil
	}
	defer release()
	// An index object is filled only into the index-file cache.
	if s.indexObject(GetFileServicePolicy(ctx)) && !s.indexObjectFillable(GetFileServicePolicy(ctx)) {
		return nil
	}

	startLock := time.Now()
	defer func() {
		statistic.StatsInfoFromContext(ctx).AddS3FSPrefetchFileIOMergerTimeConsumption(time.Since(startLock))
	}()

	done, _ := s.ioMerger.Merge(s.fullObjectMergeKey(path.File, GetFileServicePolicy(ctx), true), maxIOWaitDuration)
	if done != nil {
		defer done()
	} else {
		// not wait in prefetch, return
		return nil
	}

	// load to disk cache, or to the index-file cache for an object it keeps
	target := s.fillTarget(GetFileServicePolicy(ctx), path.File)
	layout := s.prefetchedSize(path.File, splitAt)
	if target == nil {
		layout = s.cachedObjectSize(path.File, splitAt)
	}
	if err := s.diskCache.fillFileTo(
		withPrefetchFile(withBackgroundRequests(ctx)), path.File,
		func(ctx context.Context) (io.ReadCloser, error) {
			return s.newReadCloser(ctx, path.File)
		},
		true,
		storageFill,
		layout,
		target,
		fc,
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
	// flights is set when it is an exact read, which waits for no merged read.
	flights bool
	// window is set when its range read may read prefetch ranges around it, through
	// readFills, as prefetchUnit allows.
	window bool
	// caches is set when the read caches the bytes it reads in the disk cache: it joins only
	// prefetch objects that cache theirs.
	caches bool
	// fetch is set when its range read takes its bytes from fills, joined or its own,
	// through readFills.
	fetch bool
}

// sourcesFor returns the shared sources a read of vector under ctx may take its bytes from.
func (s *S3FS) sourcesFor(ctx context.Context, vector *IOVector) readSources {
	p := vector.Policy
	// A read that skips the disk cache cannot read what a download puts there; a read of an
	// index object joins the fills of the index-file cache whatever it skips. The reads of
	// a download join no prefetch object, nor do the reads of a stream.
	join := s.diskCache != nil && (!p.Any(SkipDiskCacheReads) || s.indexObject(p)) && !isDownload(ctx) &&
		!vector.streams() && !vector.downloadTimedOut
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

	bytesWritten, err = s.write(ctx, vector)
	return err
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

// write uploads vector, then fills the disk cache.
func (s *S3FS) write(ctx context.Context, vector IOVector) (bytesWritten int, err error) {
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
	// A delete of the object from here drops the write's cache file.
	var written *fence
	if writeDiskCache {
		object := s.diskCache.objectKey(path.File)
		written = s.diskCache.pub.fence(object)
		defer s.diskCache.pub.unfence(object, written)
	}
	// Bytes the vector holds in memory are written as they are; others are read from it.
	var reader io.Reader
	var body io.ReaderAt
	var n atomic.Int64
	var diskCacheCopy *cacheCopy
	if size != nil && canReplayWriteEntries(vector.Entries) {
		body = entriesBody(vector.Entries)
		n.Store(*size)
	} else {
		// A write of the caller's reader to object storage without multipart upload is a
		// stream: it holds a slot of openStreams, taken before anything else, until it ends.
		if s.writesStreams() {
			if err := openStreams.acquire(ctx, 1); err != nil {
				return 0, err
			}
			defer openStreams.release(1)
		}
		reader = newIOEntriesReader(ctx, vector.Entries)
		reader = &countingReader{R: reader, C: &n}
		if writeDiskCache && !replayDiskCache {
			// The bytes read for the upload are copied into a temporary file of the disk
			// cache, removed when the write returns. A file the cache cannot create is a
			// disk-cache error: the write uploads without filling the cache, as it does when
			// its copy is dropped.
			f, err := s.diskCache.createCacheTempFile(s.diskCache.path)
			if err != nil {
				if err := s.diskCache.observeWriteResult(s.diskCache.path, err); err != nil {
					return 0, err
				}
				writeDiskCache = false
			} else {
				diskCacheCopy = &cacheCopy{d: s.diskCache, f: f}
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

	// write to disk cache
	if writeDiskCache {
		diskCacheStart := time.Now()
		var cacheErr error
		switch {
		case replayDiskCache:
			consumed := n.Load()
			cacheErr = s.diskCache.fillFileTo(ctx, vector.FilePath, func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(&replayDataReader{ctx: context.Background(), entries: vector.Entries, remaining: consumed}), nil
			}, true, contentFill, nil, nil, written)
		case diskCacheCopy.dropped:
		case diskCacheCopy.err != nil:
			cacheErr = s.diskCache.observeWriteResult(diskCacheCopy.f.Name(), diskCacheCopy.err)
		default:
			cacheErr = s.diskCache.fillFileTo(ctx, vector.FilePath, func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(io.NewSectionReader(diskCacheCopy.f, 0, diskCacheCopy.n)), nil
			}, true, contentFill, nil, nil, written)
		}
		if cacheErr != nil {
			return 0, cacheErr
		}
		metric.FSWriteDurationDiskCacheSet.Observe(time.Since(diskCacheStart).Seconds())
	}

	return bytesWritten, nil
}

// cacheCopy is a temporary file of d the bytes of a write are copied into for the disk
// cache. A failed write to it ends the copy, not the write: err holds the failure. A copy
// that would take the temporary files of the writes of d past its capacity is dropped:
// its file is emptied and dropped is set.
type cacheCopy struct {
	d       *DiskCache
	f       *os.File
	n       int64
	err     error
	dropped bool
}

func (c *cacheCopy) Write(p []byte) (int, error) {
	if c.err != nil || c.dropped {
		return len(p), nil
	}
	if c.d.writeCopies.Add(int64(len(p))) > c.d.capacityFunc() {
		c.d.writeCopies.Add(-int64(len(p)))
		c.drop()
		return len(p), nil
	}
	n, err := c.f.Write(p)
	c.n += int64(n)
	c.d.writeCopies.Add(int64(n - len(p)))
	c.err = err
	return len(p), nil
}

// drop empties the file and sets dropped.
func (c *cacheCopy) drop() {
	c.dropped = true
	c.d.writeCopies.Add(-c.n)
	c.n = 0
	_ = c.f.Truncate(0)
}

// remove closes and removes the file.
func (c *cacheCopy) remove() {
	c.d.writeCopies.Add(-c.n)
	c.n = 0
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
// temporary file and published by one request; other object storage gets r written as a
// stream, under the slot of openStreams its caller holds and outside the server, staged
// as that object storage does.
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
		if res, err := s.server.Do(ctx, publishRequest{key: key, tempPath: tempPath}); err != nil {
			if !res.ok { // The request was never admitted.
				_ = os.Remove(tempPath)
			}
			return err
		}
		return nil
	}
	if body != nil {
		_, err := s.server.Do(ctx, putRequest{key: key, body: body, size: *size, expire: expire})
		return err
	}
	return s.streams.Write(ctx, key, r, size, expire)
}

// writesStreams reports whether the object storage of s writes the caller's reader as a
// stream: it writes no parts and is not the disk object storage.
func (s *S3FS) writesStreams() bool {
	switch s.server.raw.(type) {
	case multipartStorage, *diskObjectStorage:
		return false
	}
	return true
}

// preferMinimalReadOnMiss reports whether a read of vector under ctx that the caches do
// not hold reads only the range of its entry, not the whole object: one small entry far
// into its object, read under the default policy by a scan that set WithSmallExtentReads.
func (s *S3FS) preferMinimalReadOnMiss(ctx context.Context, v *IOVector) bool {
	if s.memCache == nil || s.diskCache == nil || len(v.Entries) != 1 || v.Policy != 0 {
		return false
	}
	// HDFS rejects a seek past EOF before the full-file path can classify the short read.
	if _, isHDFS := s.rawStorage.(*HDFS); isHDFS {
		return false
	}
	e := &v.Entries[0]
	return e.ToCacheData.Decode != nil && e.ReadCloserForRead == nil && e.WriterForRead == nil &&
		e.Size > 0 && e.Size <= rangeReadSmall && e.Offset >= minExpensiveRangeReadSpan &&
		e.Offset <= math.MaxInt64-e.Size && ctx.Value(smallExtentReadsKey{}) != nil
}

const maxFallbackRangeWait = time.Second

// Read reads the entries of vector, and fails before it reads any, with their
// ReadCloserForRead outputs emptied, when more of them stream than the limit of
// openStreams. A read that fails, or ends without returning, closes the streams it gave
// its entries and leaves their outputs empty.
func (s *S3FS) Read(ctx context.Context, vector *IOVector) (err error) {
	vector.downloadTimedOut = false
	defer vector.releaseSourceRead()
	if restore := vector.restrictAtMostRead(); restore != nil {
		defer restore()
	}
	clearStreams(vector)
	if n, limit := int64(streamEntries(vector)), openStreams.limit(); n > limit {
		return moerr.NewInvalidInputNoCtxf("%d stream entries in one read, at most %d allowed", n, limit)
	}
	// A counted read leaves after every deferred step of the read has run.
	var count countedRead
	defer count.leave()
	returned := false
	defer func() {
		vector.joined = nil
		vector.downloadWait = nil
		vector.downloadTimedOut = false
		if err != nil || !returned {
			closeStreams(vector)
		}
	}()
	path, pathErr := parseFilePathAtService(vector.FilePath, s.name)
	var key string
	rawRanges := s.diskCache != nil && vector.plainRanges()
	disk, local := s.rawStorage.(*diskObjectStorage)
	if pathErr == nil {
		key = cleanObjectPath(path.File)
		retired := s.ghosts.exist(key) || s.cacheRetired(path.File)
		if retired || (rawRanges && !local) {
			defer recordReadTime(ctx, time.Now())
			if !retired && s.repeatedRange(key, vector) {
				var handled bool
				handled, err = s.readRepeatedRange(ctx, vector, path)
				if handled {
					returned = true
					return err
				}
			}
			err = s.readUncached(ctx, vector)
			returned = true
			return err
		}
	}
	err = s.readEntries(ctx, vector, key, pathErr, &count)
	if err == nil && rawRanges && local {
		err = disk.checkRawRanges(ctx, vector, s.pathToKey(path.File), s.diskCache)
	}
	returned = true
	return err
}

// readUncached reads the entries of vector from object storage alone, for an object being
// deleted or a range without a verifiable source. It joins and starts no fill.
func (s *S3FS) readUncached(ctx context.Context, vector *IOVector) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(vector.Entries) == 0 {
		return moerr.NewEmptyVectorNoCtx()
	}
	policy, caches, tier := vector.Policy, vector.Caches, vector.indexTier
	vector.Policy = (policy | SkipAllCache) &^ IndexFileObject
	vector.Caches = nil
	vector.indexTier = false
	defer func() {
		vector.Policy, vector.Caches, vector.indexTier = policy, caches, tier
	}()
	vector.resetCacheAdmission()
	if s.memCache != nil {
		s.memCache.prepareDecodeAllocation(vector)
	}
	apart := vector.Policy.Any(ColumnPrefetch, ExactRead) && vector.sparse()
	return s.readStorageWithStats(ctx, vector, true, apart, false)
}

// streamEntries returns the entries of vector not done that stream.
func streamEntries(vector *IOVector) int {
	n := 0
	for i := range vector.Entries {
		if e := &vector.Entries[i]; !e.done && e.streams() {
			n++
		}
	}
	return n
}

// countRead counts a read of the object of key in, then reports whether the object is being
// deleted.
func (s *S3FS) countRead(count *countedRead, key string) bool {
	count.enter(&s.ghosts, key)
	return s.ghosts.exist(key)
}

// readEntries reads the entries of vector, of the object of key, for Read, counting the read
// in count; pathErr is the error parsing its path.
func (s *S3FS) readEntries(ctx context.Context, vector *IOVector, key string, pathErr error, count *countedRead) (err error) {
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
	var fill readDecodeFill
	defer func() {
		if finishDecode != nil {
			finishDecode()
		}
	}()
	defer fill.finish()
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

	// Record S3 IO and netwokIO(un memory IO) time Consumption. A read the
	// memory cache serves whole on its first lookup, before any wait for
	// another read's IO, is not IO: it is not timed.
	stats := statistic.StatsInfoFromContext(ctx)
	ioStart := time.Now()
	memoryHit, memoryLookups := false, 0
	defer func() {
		if memoryHit {
			return
		}
		recordReadTime(ctx, ioStart)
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
	if pathErr != nil {
		return pathErr
	}

	// Run queued IOVectorCache updates only after read work succeeds. Deferring
	// them in registration order runs them in reverse; if one panics or calls
	// runtime.Goexit, the remaining registered updates still run.
	// A read that may take bytes from caller-supplied caches is counted before it does: it
	// may add them to the memory cache.
	if len(vector.Caches) > 0 && s.countRead(count, key) {
		return s.readUncached(ctx, vector)
	}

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
		cacheReadErr := readFileCache(ctx, cache, vector)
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
			leading.runCallerCode(func() { _ = cache.Update(ctx, vector, false) })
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

		memoryLookups++
		LogEvent(ctx, str_read_memory_cache_Caches_begin)
		cacheReadErr := readFileCache(ctx, s.memCache, vector)
		LogEvent(ctx, str_read_memory_cache_Caches_end)
		if cacheReadErr != nil {
			return cacheReadErr
		}
		if vector.allDone() {
			memoryHit = memoryLookups == 1
			return finishCacheUpdates()
		}

		cacheUpdates = append(cacheUpdates, func(ctx context.Context, leading *ioGeneration) {
			t0 := time.Now()
			LogEvent(ctx, str_update_memory_cache_begin)
			if !s.memCachePostSet {
				_ = s.memCache.Update(ctx, vector, true)
			} else {
				// The PostSet callbacks are caller code of the read.
				leading.runCallerCode(func() { _ = s.memCache.Update(ctx, vector, true) })
			}
			LogEvent(ctx, str_update_memory_cache_end)
			metric.FSReadDurationUpdateMemoryCache.Observe(time.Since(t0).Seconds())
		})
	}

	// A read the memory cache did not serve whole may cache what it reads, in memory or on
	// disk, so it is counted until it returns: a delete of its object completes after it.
	// One begun while the object is being deleted reads object storage.
	if !count.counted && s.countRead(count, key) {
		return s.readUncached(ctx, vector)
	}

read_disk_cache:
	vector.beginSourceRead(s.memCache)
	if !decodePrepared {
		decodePrepared = true
		finishDecode, err = s.prepareSharedDecodeInternal(vector, &fill)
		if err != nil {
			return err
		}
		if fill.entry != nil && (!vector.Policy.Any(SkipDiskCacheReads) && sharedDecodeDiskFillAvailable(s.diskCache, fill.key.path, vector) ||
			s.sharedDecodeIndexFillAvailable(vector)) {
			if err = fill.join(ctx, vector); err != nil {
				return err
			}
			if vector.allDone() {
				return finishCacheUpdates()
			}
		}
	}
	if s.sourcesFor(ctx, vector).indexRead {
		if err := s.readIndexObject(ctx, vector); err != nil {
			fill.finish()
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
		cacheReadErr := readCacheWith(ctx, s.diskCache, vector, func(ctx context.Context, v *IOVector) error {
			return s.diskCache.read(ctx, v, &fill)
		})
		LogEvent(ctx, str_read_disk_cache_Caches_end)
		metric.FSReadDurationReadDiskCache.Observe(time.Since(t0).Seconds())
		if cacheReadErr != nil {
			fill.finish()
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
	}
	// Neither disk tier can publish this read before fallback.
	fill.finish()

	if s.remoteCache != nil {
		t0 := time.Now()
		LogEvent(ctx, str_read_remote_cache_Caches_begin)
		err := readFileCache(ctx, s.remoteCache, vector)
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

	// A read that joined a download reads the caches again.
	if joined {
		if err := s.recheckPublished(ctx, vector); err != nil {
			return err
		}
		if vector.allDone() {
			return finishCacheUpdates()
		}
	}

	// An eligible read neither starts a whole-object fill nor waits for a merged read; it
	// reads its range, and a 416 for it is a short object.
	coldLockRange := s.preferMinimalReadOnMiss(ctx, vector)
	if coldLockRange {
		forceMinimalRangeRead = true
	}
	if (vector.fillStopped || vector.downloadTimedOut) && !forcePerEntryRangeRead && !forceMinimalRangeRead {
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
	// An exact read takes the bytes fills of its cache read from them, and a stream reads
	// its own bytes outside the server, so neither waits for a merged read.
	if forcePerEntryRangeRead || forceMinimalRangeRead || src.flights || vector.streams() {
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
			// Recheck the disk cache before deciding whether to wait for a whole-object fill.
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
				if expensive {
					// Give the whole-object fill a short chance to publish before
					// reading the missing entries separately.
					LogEvent(ctx, str_ioMerger_Merge_wait_expensive_range,
						logicalBytes, spanBytes)
					waitStart := time.Now()
					completed, waitErr = waitForIOGeneration(
						ctx,
						mergeKey,
						generation,
						min(shortIOWaitDuration, maxIOWaitDuration),
					)
					waitTime := time.Since(waitStart)
					stats.AddS3FSReadIOMergerTimeConsumption(waitTime)
					metric.FSReadDurationIOMerger.Observe(waitTime.Seconds())
					if waitErr != nil {
						return waitErr
					}
					if !completed {
						forcePerEntryRangeRead = true
					}
					if mayReadMemoryCache {
						goto read_memory_cache
					}
					goto read_disk_cache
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
							ctx, rangeKey, rangeGeneration, min(maxFallbackRangeWait, maxIOWaitDuration),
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
						// The range leader may still own a fill. Read the missing
						// range directly so readFills cannot rejoin that same GET.
						// Share the entries but keep the original policy for publication.
						direct := *vector
						direct.Policy = (direct.Policy | SkipDiskCache) &^ IndexFileObject
						direct.indexTier = false
						if err = s.readStorageWithStats(ctx, &direct, true, false, false); err != nil {
							return err
						}
						return finishCacheUpdates()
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
	if err = s.readStorageWithStats(ctx, vector, forceMinimalRangeRead, forcePerEntryRangeRead, coldLockRange); err != nil {
		return err
	}
	return finishCacheUpdates()
}

func recordReadTime(ctx context.Context, start time.Time) {
	elapsed := time.Since(start)
	statistic.StatsInfoFromContext(ctx).AddIOAccessTimeConsumption(elapsed)
	metric.FSReadDurationTotal.Observe(elapsed.Seconds())
}

// Count each logical source read once, including uncached reads. readStorage
// may split sparse requests or retry them internally.
func (s *S3FS) readStorageWithStats(ctx context.Context, vector *IOVector, minimal, apart, short416 bool) error {
	var size int64
	for i := range vector.Entries {
		if !vector.Entries[i].done {
			size += vector.Entries[i].Size
		}
	}
	start := time.Now()
	if err := s.readStorage(ctx, vector, minimal, apart, short416); err != nil {
		return err
	}
	recordSourceRead(ctx, start, size)
	return nil
}

func recordSourceRead(ctx context.Context, start time.Time, size int64) {
	metric.FSReadDurationS3Read.Observe(time.Since(start).Seconds())
	if size > 0 {
		perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
			counter.FileService.S3ReadSize.Add(size)
		})
	}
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
	return readCacheWith(ctx, s.diskCache, vector, func(ctx context.Context, v *IOVector) error {
		return s.diskCache.read(ctx, v, nil)
	})
}

// storageGroup is entries of a read that one read of object storage serves.
type storageGroup struct {
	entries []int
	// minimal reads only the range of its entries, never the whole object.
	minimal bool
	// alone is one entry read by itself.
	alone bool
}

// errReadApart is what read returns for a vector whose entries are read each by itself.
var errReadApart = moerr.NewInternalErrorNoCtx("fileservice: read entries apart")

// planStorage returns the groups the entries of vector not done read object storage in,
// in order: with apart, each entry alone, by offset; with a streamed entry beside other
// entries, the entries that do not stream, if any, then each streamed entry alone;
// otherwise keep contiguous entries together except where a column tile expands.
// minimal is set on every group but the entries read alone, which read only their own
// range.
func (s *S3FS) planStorage(ctx context.Context, vector *IOVector, minimal, apart bool) []storageGroup {
	var undone []int
	for i := range vector.Entries {
		if !vector.Entries[i].done {
			undone = append(undone, i)
		}
	}
	alone := func(entries []int) []storageGroup {
		groups := make([]storageGroup, len(entries))
		for j, i := range entries {
			groups[j] = storageGroup{entries: []int{i}, minimal: true, alone: true}
		}
		return groups
	}
	if apart {
		slices.SortStableFunc(undone, func(a, b int) int {
			return cmp.Compare(vector.Entries[a].Offset, vector.Entries[b].Offset)
		})
		return alone(undone)
	}
	if len(undone) > 1 && vector.Policy.Any(BoundedColumnPrefetch) &&
		vector.hasDistinctPrefetchBounds() && s.sourcesFor(ctx, vector).window {
		if unit := s.diskCache.boundedPrefetchUnit(vector); unit > 0 {
			return planBoundedColumns(vector.Entries, undone, unit)
		}
	}
	var joined, streamed []int
	for _, i := range undone {
		if vector.Entries[i].streams() {
			streamed = append(streamed, i)
		} else {
			joined = append(joined, i)
		}
	}
	if len(streamed) > 1 && len(joined) == 0 {
		return alone(streamed)
	}
	if len(joined) > 0 && len(streamed) > 0 {
		return append([]storageGroup{{entries: joined, minimal: minimal}}, alone(streamed)...)
	}
	return []storageGroup{{entries: undone, minimal: minimal}}
}

// planBoundedColumns isolates only entries whose column-relative tile adds bytes.
// Adjacent complete columns can share one exact GET even next to a partial column.
func planBoundedColumns(entries []IOEntry, indices []int, unit int64) []storageGroup {
	slices.SortStableFunc(indices, func(a, b int) int {
		return cmp.Compare(entries[a].Offset, entries[b].Offset)
	})
	var groups []storageGroup
	start := 0
	for j, i := range indices {
		e := &entries[i]
		b := e.PrefetchBounds
		if e.Size >= unit || !validPrefetchBounds(b, e.Offset, e.Size) {
			continue
		}
		end := e.Offset + e.Size
		if (e.Offset-b.Offset)%unit == 0 && end == b.Offset+b.Size {
			continue
		}
		if j > start {
			groups = append(groups, storageGroup{entries: indices[start:j], minimal: true})
		}
		groups = append(groups, storageGroup{entries: indices[j : j+1], minimal: true, alone: true})
		start = j + 1
	}
	if start < len(indices) {
		groups = append(groups, storageGroup{entries: indices[start:], minimal: true})
	}
	return groups
}

// readStorage reads the entries of vector not done from object storage, the groups of
// planStorage in order, a streamed entry by readStream, the others by read; a group read
// finds to read entry by entry is planned again so. Once a group proved the object
// readable, a 416 for a later group past its first byte is a short object: a group
// of several entries proves it from the least offset of its entries, an entry read alone
// that does not stream from its offset. With short416, a 416 for any read is a short
// object.
func (s *S3FS) readStorage(ctx context.Context, vector *IOVector, minimal, apart, short416 bool) error {
	groups := s.planStorage(ctx, vector, minimal, apart)
	// The groups that do not stream are read first; the streamed entries then take their
	// slots at once, so caller code those groups run may open streams of its own.
	streams := func(g storageGroup) bool { return vector.Entries[g.entries[0]].streams() }
	slices.SortStableFunc(groups, func(a, b storageGroup) int {
		switch sa, sb := streams(a), streams(b); {
		case sa == sb:
			return 0
		case sa:
			return 1
		}
		return -1
	})
	var grant streamGrant
	defer grant.releaseRest()
	if len(groups) == 1 && !groups[0].alone {
		if vector.streams() {
			if err := grant.acquire(ctx, 1); err != nil {
				return err
			}
			i := groups[0].entries[0]
			return s.readStream(ctx, vector.FilePath, &vector.Entries[i], false, &grant)
		}
		err := s.read(ctx, vector, minimal, short416)
		if errors.Is(err, errReadApart) {
			return s.readStorage(ctx, vector, true, true, short416)
		}
		return err
	}
	// Only uncached TN data merges opt in. Read the first range normally:
	// it establishes the offset past which a 416 means a short object.
	pair := apart && vector.Policy == SkipAllCache|SplitExpensiveRanges &&
		len(groups) >= 3 && s.SupportsReadCancellation()
	validated := int64(math.MaxInt64)
	for gi := 0; gi < len(groups); gi++ {
		g := groups[gi]
		if err := ctx.Err(); err != nil {
			return err
		}
		if pair && gi+1 < len(groups) {
			i, j := g.entries[0], groups[gi+1].entries[0]
			if vector.Entries[i].Offset > validated {
				if ok, err := s.tryMergeReadPair(ctx, vector, i, j); ok {
					if err != nil {
						return err
					}
					gi++
					continue
				}
			}
		}
		if streams(g) && !grant.taken {
			if err := grant.acquire(ctx, int64(len(groups)-gi)); err != nil {
				return err
			}
		}
		sub := &IOVector{FilePath: vector.FilePath, ExpireAt: vector.ExpireAt, Policy: vector.Policy,
			indexTier: vector.indexTier, joined: vector.joined,
			downloadWait: vector.downloadWait, downloadTimedOut: vector.downloadTimedOut,
			Entries: make([]IOEntry, 0, len(g.entries))}
		for _, i := range g.entries {
			sub.Entries = append(sub.Entries, vector.Entries[i])
		}
		later := short416 || sub.Entries[0].Offset > validated
		var err error
		if sub.streams() {
			i := g.entries[0]
			err = s.readStream(ctx, vector.FilePath, &vector.Entries[i], later, &grant)
			sub.Entries[0] = vector.Entries[i]
		} else {
			err = s.read(ctx, sub, g.minimal, later)
			if errors.Is(err, errReadApart) {
				err = s.readStorage(ctx, sub, true, true, short416)
			}
		}
		vector.downloadWait, vector.downloadTimedOut = sub.downloadWait, sub.downloadTimedOut
		for j, i := range g.entries {
			vector.Entries[i] = sub.Entries[j]
		}
		if err != nil {
			return err
		}
		for _, e := range sub.Entries {
			if !g.alone || !e.streams() {
				validated = min(validated, e.Offset)
			}
		}
	}
	return nil
}

// Limit speculation across all TN merges in this process, in addition to the
// object server's normal request admission. Never wait for a lookahead slot.
var mergeReadAhead = make(chan struct{}, 4)

// tryMergeReadPair overlaps two already planned GETs. Only raw bytes for the
// second range are fetched off-thread: decoders, destinations and errors must
// still be processed in offset order. Neither range can lower validated.
func (s *S3FS) tryMergeReadPair(ctx context.Context, v *IOVector, i, j int) (bool, error) {
	a, b := &v.Entries[i], &v.Entries[j]
	if a.streams() || b.streams() || a.Size <= 0 || b.Size <= 0 ||
		b.Size > 1<<20 || b.Data != nil || b.readAtMost || b.Offset > math.MaxInt64-b.Size {
		return false, nil
	}
	select {
	case mergeReadAhead <- struct{}{}:
	default:
		return false, nil
	}
	defer func() { <-mergeReadAhead }()

	next := IOVector{FilePath: v.FilePath, Policy: v.Policy,
		Entries: []IOEntry{{Offset: b.Offset, Size: b.Size}}}
	child, cancel := context.WithCancel(WithoutReadWaitTracking(ctx))
	done := make(chan struct{})
	var nextErr error
	go func() {
		defer close(done)
		nextErr = s.read(child, &next, true, true)
	}()
	defer func() {
		cancel()
		<-done
	}()

	first := IOVector{FilePath: v.FilePath, Policy: v.Policy, Entries: v.Entries[i : i+1]}
	if err := s.read(ctx, &first, true, true); err != nil {
		return true, err
	}
	wait := ReadWaitTrackerFromContext(ctx)
	start := wait.Start()
	<-done
	wait.Stop(start)
	if err := ctx.Err(); err != nil {
		return true, err
	}
	if nextErr != nil {
		return true, nextErr
	}
	b.borrowData(next.Entries[0].Data)
	return true, b.setCachedData(ctx, s)
}

// readStream reads the streamed entry of vector not done by streams of its bytes: one
// written to its WriterForRead and closed before readStream returns, and one given to its
// ReadCloserForRead. The streams read into no entry.Data, so the entry gets no cached data.
// With later, a 416 is a short object, as is a stream for a writer that ends short of the
// entry.
func (s *S3FS) readStream(ctx context.Context, filePath string, entry *IOEntry, later bool, grant *streamGrant) error {
	path, err := parseFilePathAtService(filePath, s.name)
	if err != nil {
		return err
	}
	if entry.Size == 0 {
		return moerr.NewEmptyRangeNoCtx(path.File)
	}
	if !grant.take() {
		return moerr.NewInternalErrorNoCtx("fileservice: a stream entry without a slot")
	}
	// The entry holds its slot until the stream given to its ReadCloserForRead takes it;
	// the stream for its WriterForRead ends before that one opens.
	held := true
	defer func() {
		if held {
			openStreams.release(1)
		}
	}()
	metric.FSReadS3Counter.Inc()
	key := s.pathToKey(path.File)
	end := int64(-1)
	if entry.Size > 0 && entry.Offset <= math.MaxInt64-entry.Size {
		end = entry.Offset + entry.Size
	}
	open := func(ctx context.Context, release func()) (io.ReadCloser, error) {
		r, err := s.openHeldStream(ctx, key, entry.Offset, end, nil, release)
		if status, ok := objectStorageStatusCode(err); ok && status == http.StatusRequestedRangeNotSatisfiable {
			if entry.readAtMost {
				return &readCloser{r: bytes.NewReader(nil), closeFunc: sync.OnceValue(func() error { release(); return nil })}, nil
			}
			if later {
				return nil, moerr.NewUnexpectedEOFNoCtx(path.File)
			}
		}
		return r, err
	}

	if entry.WriterForRead != nil {
		// Reject a fixed extent known to be short before calling the writer.
		size := newObjectSizeNote()
		r, err := open(withObjectSize(ctx, size), func() {})
		if err != nil {
			return err
		}
		defer r.Close()
		if n := size.size(); !entry.readAtMost && end >= 0 && n >= 0 && end > n {
			return moerr.NewUnexpectedEOFNoCtx(path.File)
		}
		t0 := time.Now()
		LogEvent(ctx, str_io_copybuffer_begin)
		runCallerCode(ctx, func() { err = entry.readToWriter(ctx, r, s, path.File) })
		LogEvent(ctx, str_io_copybuffer_end)
		metric.FSReadDurationWriteToWriter.Observe(time.Since(t0).Seconds())
		if err != nil {
			return err
		}
		// A combined writer and reader replay the same bytes. No second GET.
		return r.Close()
	}

	if entry.ReadCloserForRead != nil {
		r, err := open(ctx, func() { openStreams.release(1) })
		if err != nil {
			return err
		}
		held = false
		if stream, ok := r.(*objectStream); ok && entry.ToCacheData.Decode == nil {
			stream.fixed = !entry.readAtMost && entry.Size >= 0
			stream.remaining = entry.Size
			*entry.ReadCloserForRead = stream
		} else {
			raw := entry.setReadCloser(ctx, r, s)
			raw.verifyEOF = end >= 0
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
	if s.ghosts.exist(cleanObjectPath(path.File)) || s.cacheRetired(path.File) {
		return nil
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

func (s *S3FS) read(ctx context.Context, vector *IOVector, forceMinimalRangeRead, range416IsShortRead bool) (err error) {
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
	// cached whole only by a streamed fill.
	if readFullObject && (forceMinimalRangeRead || s.diskCache == nil ||
		s.tierOf(vector.Policy) == indexTier && !s.shouldStreamFullObjectToDiskCache(vector)) {
		min, max = vector.readMinimalRange()
		readFullObject = false
	}

	// HDFS preserves its envelope read because seeking past EOF returns a
	// backend-specific error rather than HTTP 416.
	if !readFullObject {
		if _, isHDFS := s.rawStorage.(*HDFS); !isHDFS && vector.shouldSplitSparseRead(min, max) {
			return errReadApart
		}
	}

	key := s.pathToKey(path.File)
	// With range416IsShortRead, a 416 is a short object: the range of a cold locking read
	// replaces a whole-object read, a later sparse range an envelope read whose earliest
	// range succeeded.
	sparseErr := func(err error) error {
		if status, ok := objectStorageStatusCode(err); range416IsShortRead && ok && status == 416 {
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
			return errReadApart
		}
		min, max = vector.readMinimalRange()
		readFullObject = false
	}

	// A range read takes its bytes from the cached ranges and the fills of its cache: in
	// the prefetch window around it, as prefetchUnit allows, otherwise as its one range.
	var prefetchContent []byte
	var prefetchReads int
	var fetchedUncached bool
	sources := s.sourcesFor(ctx, vector)
	// An exact read reads its own range.
	if sources.flights && !readFullObject {
		min, max = vector.readMinimalRange()
	}
	if !readFullObject && min != nil && max != nil && (sources.window || sources.fetch) {
		fills := fillRead{filePath: path.File, policy: vector.Policy, index: vector.indexTier, src: src, joined: vector.joined}
		if sources.window {
			if unit, bounds, ok := s.diskCache.boundedPrefetchWindow(vector, *min, *max); ok {
				fills.unit, fills.bounded, fills.bounds, fills.caches = unit, true, bounds, true
				content, reads, ok, _, err := s.diskCache.readFills(ctx, fills, vector, *min, *max)
				if err != nil {
					return sparseErr(err)
				}
				prefetchReads = reads
				if ok {
					prefetchContent = content
				}
			} else if unit, ok := s.diskCache.prefetchUnit(vector); ok {
				fills.unit, fills.caches = unit, true
				content, reads, ok, _, err := s.diskCache.readFills(ctx, fills, vector, *min, *max)
				if err != nil {
					return sparseErr(err)
				}
				prefetchReads = reads
				if ok {
					prefetchContent = content
				}
			}
		}
		if prefetchContent == nil && sources.fetch && !vector.downloadTimedOut {
			// The read caches its entries unless the fills cache their bytes.
			fills.unit, fills.bounded, fills.bounds = 0, false, PrefetchRange{}
			if sources.tier != diskTier {
				fills.policy |= SkipDiskCacheWrites
			}
			fills.caches = fills.policy.CacheIOEntry() && !fills.policy.Any(SkipDiskCacheWrites)
			content, _, ok, cached, err := s.diskCache.readFills(ctx, fills, vector, *min, *max)
			if err != nil {
				return sparseErr(err)
			}
			if ok {
				prefetchContent, prefetchReads, fetchedUncached = content, 1, !cached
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
		wait := ReadWaitTrackerFromContext(ctx)
		start := wait.Start()
		res, err = s.server.Do(ctx, rangeOf(min, max))
		wait.Stop(start)
		bs = res.data
		metric.FSReadDurationIOReadAll.Observe(time.Since(tStart).Seconds())
		if err != nil {
			return nil, sparseErr(err)
		}
		return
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
			content, err := getContent(ctx)
			if err != nil {
				return nil, err
			}
			return entry.sliceExtent(content, *min, path.File)
		}

		// set Data field
		data, err := getData(ctx)
		if err != nil {
			return err
		}
		if int64(len(entry.Data)) < entry.Size || entry.Size < 0 {
			entry.borrowData(data)
			if entry.Size < 0 {
				entry.resolveReadToEnd(len(data))
			}
		} else {
			copy(entry.Data, data)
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
		err := s.diskCache.setFileContent(ctx, vector.FilePath, contentBytes, true)
		LogEvent(ctx, str_disk_cache_setfile_end)
		metric.FSReadDurationSetCachedData.Observe(time.Since(t0).Seconds())
		if err != nil {
			return err
		}
	}

	return nil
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
	// Read vectors may still carry a service prefix or leading slash. Use
	// the same object identity as the disk cache before a download exists.
	if strings.HasPrefix(filePath, "/") || strings.Contains(filePath, ServiceNameSeparator) {
		if path, err := parseFilePathAtService(filePath, s.name); err == nil {
			filePath = path.File
		}
	}
	key := IOMergeKey{Path: cleanObjectPath(filePath), FullObject: true, CacheFill: cacheFill}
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
			entry.Offset > math.MaxInt64-entry.Size {
			return IOMergeKey{}, false
		}
		target = entry
	}
	if target == nil {
		return IOMergeKey{}, false
	}

	canPublish := target.ToCacheData.Decode != nil && target.cacheAllocationMode != cacheAllocationTransient && s.memCache != nil &&
		!vector.Policy.Any(SkipMemoryCacheReads, SkipMemoryCacheWrites)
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
	// The request accounts for time waiting for download progress below.
	// The download worker's own reads can overlap that wait or continue
	// after this request has returned.
	wait := ReadWaitTrackerFromContext(ctx)
	fillCtx, cancelFill := context.WithCancel(WithoutReadWaitTracking(context.WithoutCancel(ctx)))
	if deadline, ok := ctx.Deadline(); ok {
		fillCtx, cancelFill = context.WithDeadlineCause(fillCtx, deadline, moerr.CauseReadCache)
	}
	stopCancelFill := context.AfterFunc(ctx, cancelFill)
	defer stopCancelFill()
	stopOnClose := func() bool { return false }
	if closing := s.diskCache.pub.ctx; closing != nil {
		stopOnClose = context.AfterFunc(closing, cancelFill)
	}
	type admittedDownload struct {
		fill     *cacheFill
		download *objectDownload
		file     io.ReaderAt
		// waited ends the read's wait for the download, which starts before it is sent.
		waited func()
	}
	started := make(chan admittedDownload, 1)
	setDone := make(chan error, 1)
	filePath := vector.FilePath
	layout := s.prefetchedSize(file, firstNeeded(vector))
	target := s.fillTarget(vector.Policy, filePath)
	go func() {
		// The worker owns its context and file lifetime even when the caller
		// stops waiting for an uninterruptible local writeback.
		defer stopOnClose()
		defer cancelFill()
		err := s.diskCache.fillFileTo(fillCtx, filePath, func(ctx context.Context) (io.ReadCloser, error) {
			// The reader holds the download's file before any byte is fetched, so the
			// bytes stay readable whatever the download does next.
			var admitted admittedDownload
			var download *objectDownload
			fill := fillOf(ctx)
			if fill != nil {
				download = fill.joinableDownload()
			}
			if download != nil {
				if f, ok := download.acquire(); ok {
					admitted = admittedDownload{fill: fill, download: download, file: f, waited: download.idle.wait()}
				}
			}
			started <- admitted
			return &src, nil
		}, true, storageFill, layout, target, nil)
		setDone <- err
	}()
	var setErr error
	setFinished := false
	waitSet := func(ctx context.Context, wait *ReadWaitTracker, owned *objectDownload) error {
		if setFinished {
			return setErr
		}
		start := wait.Start()
		defer wait.Stop(start)
		// With no background slot, the initiating read must keep ownership
		// of a progressing fill. Check progress only at expiry, so a stalled
		// worker gets no extra budget and writes never have to reset a timer.
		var timer *time.Timer
		var expiry <-chan time.Time
		var budget time.Duration
		if owned != nil {
			deadline := vector.downloadDeadline(owned, 0)
			budget = deadline.Sub(vector.downloadWait.started)
			timer = time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			expiry = timer.C
		}
		for {
			select {
			case err := <-setDone:
				return err
			case <-ctx.Done():
				cancelFill()
				return ctx.Err()
			case <-expiry:
				owned.mu.Lock()
				left := budget - time.Since(owned.lastWrite)
				owned.mu.Unlock()
				if left > 0 {
					timer.Reset(left)
					continue
				}
				cancelFill()
				return errSourceIdle
			}
		}
	}

	var admitted admittedDownload
	start := wait.Start()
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
	wait.Stop(start)
	// A delete of the object, a close of the cache, a source that stops sending or one that
	// ends short stops the download, not the read, which then reads its ranges.
	stopped := func(err error) bool {
		return sourceStopped(err) && ctx.Err() == nil
	}
	if admitted.download == nil {
		if err := waitSet(ctx, wait, nil); err != nil {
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
	read.fill = admitted.fill
	defer admitted.waited()
	defer func() {
		defer download.release()
		read.finish(download, done && err == nil)
	}()

	captured, captureErr := read.capture(ctx, download, admitted.file, file)
	if err := ctx.Err(); err != nil {
		cancelFill()
		return true, err
	}
	if captureErr != nil && !errors.Is(captureErr, errCaptureUnreadable) {
		err := readFailure(ctx, file, fromSource, captureErr)
		return err != nil, err
	}
	if (captured || vector.downloadTimedOut) && s.server.takeFill(0) {
		stopCancelFill()
		go func() {
			_ = waitSet(context.Background(), nil, nil)
			s.diskCache.endFill()
		}()
		if vector.downloadTimedOut {
			return false, nil
		}
		return true, read.fillVector(ctx, s, file)
	}
	var owned *objectDownload
	if (captured || vector.downloadTimedOut || captureErr != nil) && admitted.fill.boundsReadWait(ctx, download) {
		owned = download
	}
	setResult := waitSet(ctx, wait, owned)
	if err := ctx.Err(); err != nil {
		return true, err
	}
	if captureErr != nil {
		return false, nil
	}
	if !captured && setResult != nil {
		if stopped(setResult) || read.failedOutside(download) {
			return false, nil
		}
		return true, setResult
	}
	if !captured {
		// A fill that finished while we owned it can serve the missing
		// bytes directly from our held file, even before publication.
		if vector.downloadTimedOut && download.isComplete() {
			vector.downloadTimedOut = false
		}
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
	fill     *cacheFill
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

// failedOutside reports whether a failed read of object storage ended download, of a part
// that holds none of the bytes of the captures not read.
func (r *fullObjectDiskCacheReader) failedOutside(download *objectDownload) bool {
	for _, c := range r.captures {
		if c.read {
			continue
		}
		end := int64(math.MaxInt64)
		if c.size >= 0 {
			end = c.offset + c.size
		}
		if !download.failedOutside(c.offset, end) {
			return false
		}
	}
	return true
}

// errCaptureUnreadable is the error of a capture that cannot read the bytes the download
// wrote from its file.
var errCaptureUnreadable = moerr.NewInternalErrorNoCtx("fileservice: download file unreadable")

// capture reads available ranges from the request's admitted file. An incomplete
// object may leave a range partial. A canceled read or a source failure
// fails the capture. An unreadable file returns errCaptureUnreadable.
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
		written, ok, err := r.vector.waitForDownload(ctx, r.fill, download, c.offset, end)
		if err != nil || r.vector.downloadTimedOut {
			return false, err
		}
		if ok || download.isComplete() {
			want := written - c.offset
			if c.size >= 0 {
				want = min(want, c.size)
			}
			if want > 0 {
				c.data.Reset()
				section := io.NewSectionReader(source, c.offset, want)
				n, err := io.Copy(&c.data, ReadWaitTrackerFromContext(ctx).wrapReader(section))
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
			entry.resolveReadToEnd(len(data))
		}

		if int64(len(entry.Data)) < entry.Size {
			entry.borrowData(data)
		} else {
			copy(entry.Data, data)
		}

		if err := entry.setCachedData(ctx, allocator); err != nil {
			return err
		}
		if entry.dataReset == discardBorrowed && entry.CachedData != nil {
			entry.Data = nil
			entry.dataReset = keepData
		}
		r.vector.Entries[capture.index] = entry
	}
	metric.FSReadS3Counter.Add(float64(len(r.captures)))
	return nil
}

// Delete deletes the objects of filePaths. It stops their prefetch fills before its
// request, so it never waits for room they hold, makes their cached bytes unreadable,
// and has the publishers remove their cached files without waiting for them. Until it
// completes, reads of the objects go to object storage and their cache publications are
// dropped; it completes once the reads that began before it end.
func (s *S3FS) Delete(ctx context.Context, filePaths ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, span := trace.Start(ctx, "S3FS.Delete")
	defer span.End()

	// Every path is checked before any fill stops.
	keys := make([]string, 0, len(filePaths))
	files := make([]string, 0, len(filePaths))
	for _, filePath := range filePaths {
		path, err := parseFilePathAtService(filePath, s.name)
		if err != nil {
			return err
		}
		keys = append(keys, s.pathToKey(path.File))
		files = append(files, path.File)
	}
	indexHeld := make([]bool, len(files))
	for i, file := range files {
		indexHeld[i] = s.beginDelete(file)
	}
	defer func() {
		for i, file := range files {
			filePath, held := filePaths[i], indexHeld[i]
			s.ghosts.afterReads(cleanObjectPath(file), filePath, func() { s.endDelete(filePath, file, held) })
		}
	}()
	// Fences are installed before checking whether cached bytes exist: an
	// unfenced publication could otherwise appear just after the check.
	var diskKeys []string
	if s.diskCache != nil {
		for _, file := range files {
			diskKeys = append(diskKeys, s.diskCache.objectKey(file))
		}
	}
	diskRelease, err := s.diskCache.prepareFencedRetirement(diskKeys)
	if err != nil {
		return err
	}
	defer diskRelease()
	indexRelease := func() {}
	if s.indexFileCache != nil {
		var indexKeys []string
		for _, file := range files {
			if dir, ok := s.indexObjectDir(file); ok {
				indexKeys = append(indexKeys, dir)
			}
		}
		indexRelease, err = s.indexFileCache.disk.prepareFencedRetirement(indexKeys)
		if err != nil {
			return err
		}
	}
	defer indexRelease()
	if s.diskCache != nil {
		for _, file := range files {
			s.diskCache.dropFills(file)
		}
	}

	_, err = s.server.Do(ctx, deleteRequest{keys: keys})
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
			return s.diskCache.deletePrepared(ctx, files, diskRelease)
		}(),
		func() error {
			if s.remoteCache == nil {
				return nil
			}
			return s.remoteCache.DeletePaths(ctx, filePaths)
		}(),
		s.deleteIndexObjects(ctx, filePaths, indexRelease),
	)
}

// beginDelete adds the object at file as being deleted: its reads go to object storage,
// and the publications of its cache files begun until endDelete are dropped. Until then,
// the index-file cache, which file services configured with its directory share, misses
// the object's entry for each of them and stays open; it reports whether it holds the
// index-file cache.
func (s *S3FS) beginDelete(file string) (indexHeld bool) {
	if s.diskCache != nil {
		s.diskCache.pub.beginDelete(s.diskCache.objectKey(file))
	}
	if dir, ok := s.indexObjectDir(file); ok {
		indexHeld = retainIndexFileCache(s.indexFileCache)
		s.indexFileCache.disk.pub.beginDelete(dir)
	}
	s.ghosts.add(cleanObjectPath(file))
	return indexHeld
}

// endDelete completes a delete of the object at file, filePath, once the reads that began
// before it ended: it clears the memory cache of what they cached, then ends beginDelete.
func (s *S3FS) endDelete(filePath, file string, indexHeld bool) {
	if s.memCache != nil {
		_ = s.memCache.DeletePaths(context.Background(), []string{filePath})
	}
	s.ghosts.remove(cleanObjectPath(file))
	if s.diskCache != nil {
		s.diskCache.pub.endDelete(s.diskCache.objectKey(file))
	}
	if dir, ok := s.indexObjectDir(file); ok {
		s.indexFileCache.disk.pub.endDelete(dir)
	}
	if indexHeld {
		releaseIndexFileCache(context.Background(), s.indexFileCache)
	}
}

// indexObjectDir returns the entry directory of the object at file in the index-file
// cache, when it keeps objects.
func (s *S3FS) cacheRetired(file string) bool {
	if s.diskCache != nil && s.diskCache.retirements.hasAny() && s.diskCache.retirements.has(s.diskCache.objectKey(file)) {
		return true
	}
	if s.indexFileCache != nil && s.indexFileCache.disk.retirements.hasAny() {
		if dir, ok := s.indexObjectDir(file); ok {
			return s.indexFileCache.disk.retirements.has(dir)
		}
	}
	return false
}

func (s *S3FS) indexObjectDir(file string) (string, bool) {
	if s.indexFileCache == nil {
		return "", false
	}
	dir, err := s.indexFileCache.disk.pathForDir(IndexObjectEntry(file))
	return dir, err == nil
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
	// Stopping admission cannot interrupt an HDFS Open already in progress.
	// Close its source before waiting for the fill that owns the request.
	if closer, ok := s.server.raw.(interface{ Close(context.Context) error }); ok {
		_ = closer.Close(ctx)
	}
	s.transports.closeIdleConnections()
	if s.diskCache != nil {
		s.diskCache.closePrefetches(ctx)
	}
	s.closeCaches.Do(func() {
		caches := fileServiceCaches{memory: s.memCache, disk: s.diskCache, index: s.indexFileCache}
		if s.decodedReads != nil {
			s.decodedReads.close(func() { caches.close(ctx) })
		} else {
			caches.close(ctx)
		}
	})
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

// openStreamsPerCPU is the open streams of object storage in the process per
// runtime.GOMAXPROCS.
const openStreamsPerCPU = 16

// openStreamsMin is the least limit of open streams of object storage in the process.
const openStreamsMin = 256

// openStreamLimit, when positive, is the most open streams of object storage in the
// process; otherwise the most is max(openStreamsMin, runtime.GOMAXPROCS(0) *
// openStreamsPerCPU).
var openStreamLimit atomic.Int64

// openStreams counts the open streams of object storage in the process.
var openStreams openStreamSlots

// openStreamSlots counts open streams. Waiters are granted in arrival order.
type openStreamSlots struct {
	mu      sync.Mutex
	used    int64
	waiters []*openStreamWaiter
}

type openStreamWaiter struct {
	n       int64
	granted chan struct{}
	done    bool
}

// limit returns the most open streams in the process.
func (o *openStreamSlots) limit() int64 {
	if n := openStreamLimit.Load(); n > 0 {
		return n
	}
	return max(openStreamsMin, int64(runtime.GOMAXPROCS(0))*openStreamsPerCPU)
}

// acquire takes n slots at once, waiting in arrival order until they are free or ctx ends.
func (o *openStreamSlots) acquire(ctx context.Context, n int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	o.mu.Lock()
	if len(o.waiters) == 0 && o.used+n <= o.limit() {
		o.used += n
		o.mu.Unlock()
		return nil
	}
	w := &openStreamWaiter{n: n, granted: make(chan struct{})}
	o.waiters = append(o.waiters, w)
	o.mu.Unlock()
	select {
	case <-w.granted:
		return nil
	case <-ctx.Done():
		o.mu.Lock()
		defer o.mu.Unlock()
		if w.done {
			o.used -= w.n
		} else {
			o.waiters = slices.DeleteFunc(o.waiters, func(x *openStreamWaiter) bool { return x == w })
		}
		o.grantLocked()
		return ctx.Err()
	}
}

// release frees n slots.
func (o *openStreamSlots) release(n int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.used -= n
	o.grantLocked()
}

// grantLocked grants the waiters in arrival order while the slots of the first are free.
func (o *openStreamSlots) grantLocked() {
	for len(o.waiters) > 0 && o.used+o.waiters[0].n <= o.limit() {
		w := o.waiters[0]
		o.waiters[0] = nil
		o.waiters = o.waiters[1:]
		w.done = true
		o.used += w.n
		close(w.granted)
	}
}

// streamGrant is the slots of openStreams a read took at once for its streamed entries the
// caches did not serve, of which each entry takes one.
type streamGrant struct {
	n     int64
	taken bool
}

// acquire takes n slots for g at once, waiting in arrival order until they are free or ctx
// ends.
func (g *streamGrant) acquire(ctx context.Context, n int64) error {
	tracker := ReadWaitTrackerFromContext(ctx)
	waitStart := tracker.Start()
	defer tracker.Stop(waitStart)
	if err := openStreams.acquire(ctx, n); err != nil {
		return err
	}
	g.n, g.taken = n, true
	return nil
}

// take takes a slot of g, and reports whether one was left.
func (g *streamGrant) take() bool {
	if g.n == 0 {
		return false
	}
	g.n--
	return true
}

// releaseRest frees the slots of g no entry took.
func (g *streamGrant) releaseRest() {
	if g.n > 0 {
		openStreams.release(g.n)
		g.n = 0
	}
}

// inUse returns the slots taken.
func (o *openStreamSlots) inUse() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.used
}

// objectStream is the body of the one request of a stream, read by its caller. It holds a
// slot of openStreams until the body ends, fails or closes.
type objectStream struct {
	body io.ReadCloser
	// cancel cancels the request of body.
	cancel context.CancelFunc
	// r reads body, timed by the read wait tracker of the read that opened it.
	r io.Reader

	mu sync.Mutex
	// final, once set, is what every read returns: io.EOF or the error that ended the body.
	final  error
	closed bool
	// release, until the body ends, frees the slot the stream holds.
	release  func()
	closeErr error
	// Fixed FileService reads must distinguish a short object from EOF.
	fixed     bool
	remaining int64
}

// openStream returns the stream of the bytes [start, end) of key, to its end when end is
// negative, of the version identity names when set, under ctx, once it holds a slot of
// openStreams and its request through the object storage of streams is open, or the error
// that ended either before.
func (s *S3FS) openStream(ctx context.Context, key string, start, end int64, identity *ObjectIdentity) (io.ReadCloser, error) {
	tracker := ReadWaitTrackerFromContext(ctx)
	waitStart := tracker.Start()
	err := openStreams.acquire(ctx, 1)
	tracker.Stop(waitStart)
	if err != nil {
		return nil, err
	}
	r, err := s.openHeldStream(ctx, key, start, end, identity, func() { openStreams.release(1) })
	if err != nil {
		openStreams.release(1)
	}
	return r, err
}

// openHeldStream is openStream with a slot of openStreams its caller holds: the stream
// calls release once when it ends; when the request does not open, the caller keeps the
// slot.
func (s *S3FS) openHeldStream(ctx context.Context, key string, start, end int64, identity *ObjectIdentity, release func()) (io.ReadCloser, error) {
	t0 := time.Now()
	defer func() { metric.FSReadDurationGetReader.Observe(time.Since(t0).Seconds()) }()
	tracker := ReadWaitTrackerFromContext(ctx)
	waitStart := tracker.Start()
	defer tracker.Stop(waitStart)
	min, max := &start, (*int64)(nil)
	if end >= 0 {
		max = &end
	}
	ctx, cancel := context.WithCancel(ctx)
	ctx = withHTTPTrace(ctx)
	var body io.ReadCloser
	var err error
	if identity != nil {
		body, err = s.streams.(objectStorageIdentityReader).ReadObjectWithIdentity(ctx, key, min, max, *identity)
	} else {
		body, err = s.streams.Read(ctx, key, min, max)
	}
	if err != nil {
		cancel()
		return nil, err
	}
	activeReads.Inc()
	r := &objectStream{body: body, cancel: cancel, r: tracker.wrapReader(body), release: release}
	runtime.SetFinalizer(r, func(r *objectStream) { _ = r.Close() })
	return r, nil
}

func (r *objectStream) Read(b []byte) (int, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, os.ErrClosed
	}
	if err := r.final; err != nil {
		r.mu.Unlock()
		return 0, err
	}
	r.mu.Unlock()
	n, err := r.r.Read(b)
	r.mu.Lock()
	if r.fixed {
		r.remaining -= int64(n)
		if err == io.EOF && r.remaining > 0 {
			err = io.ErrUnexpectedEOF
		}
	}
	if err != nil {
		if r.final == nil {
			r.final = err
		}
		r.endLocked()
	}
	r.mu.Unlock()
	return n, err
}

// endLocked closes the body of r and frees its slot, once.
func (r *objectStream) endLocked() {
	if r.release == nil {
		return
	}
	release := r.release
	r.release = nil
	r.closeErr = r.body.Close()
	r.cancel()
	activeReads.Dec()
	release()
}

// Close ends r and returns the error closing its body.
func (r *objectStream) Close() error {
	runtime.SetFinalizer(r, nil)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	r.endLocked()
	return r.closeErr
}

// streamReader reads the size bytes of at, held where they are, which release gives back
// once it closes.
type streamReader struct {
	at      io.ReaderAt
	size    int64
	release func()

	mu     sync.Mutex
	off    int64
	closed bool
}

// heldStream returns the reader of a stream of the size bytes of at, which release gives
// back once the stream closes.
func heldStream(at io.ReaderAt, size int64, release func()) *streamReader {
	r := &streamReader{at: at, size: size, release: release}
	runtime.SetFinalizer(r, func(r *streamReader) { _ = r.Close() })
	return r
}

func (r *streamReader) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, os.ErrClosed
	}
	if r.off >= r.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(b)), r.size-r.off))
	m, err := r.at.ReadAt(b[:n], r.off)
	r.off += int64(m)
	if m < n {
		if err == nil || err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return m, err
	}
	return m, nil
}

// Close gives back the bytes of r.
func (r *streamReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closed {
		r.closed = true
		runtime.SetFinalizer(r, nil)
		r.release()
		r.at, r.release = nil, nil
	}
	return nil
}
