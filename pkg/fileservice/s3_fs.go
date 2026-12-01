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
	keyPrefix  string
	// restore is the restore from the disk cache that fix-missing starts.
	restore restoreRun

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
	if err := args.checkRequestRoom(); err != nil {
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
	r, err := s.openStream(ctx, rangeRead{key: s.pathToKey(path.File), start: offset, end: end, identity: &expected})
	if err != nil {
		return nil, err
	}
	return r, nil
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
	// flights is set when it is an exact read: its streams read the fills holding them,
	// through joinStreams, and it waits for no merged read.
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
	// a download join no prefetch object.
	// A streamed entry past the bytes a prefetch object buffers opens its own reader.
	join := s.diskCache != nil && (!p.Any(SkipDiskCacheReads) || s.indexObject(p)) && !isDownload(ctx) &&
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

// Read reads the entries of vector. A read that fails, or ends without returning, closes
// the streams it gave its entries and leaves their slots empty.
func (s *S3FS) Read(ctx context.Context, vector *IOVector) (err error) {
	clearStreams(vector)
	returned := false
	defer func() {
		vector.joined = nil
		if err != nil || !returned {
			closeStreams(vector)
		}
	}()
	err = s.readEntries(ctx, vector)
	returned = true
	return err
}

// clearStreams empties the stream slots of the entries of vector, so a stream an entry
// holds afterwards is one the read gave it. A stream a slot held before is not closed.
func clearStreams(vector *IOVector) {
	for i := range vector.Entries {
		if r := vector.Entries[i].ReadCloserForRead; r != nil {
			*r = nil
		}
	}
}

// closeStreams closes the streams the read gave the entries of vector, clears them and
// releases the entry buffers they read.
func closeStreams(vector *IOVector) {
	for i := range vector.Entries {
		e := &vector.Entries[i]
		r := e.ReadCloserForRead
		if r == nil || *r == nil {
			continue
		}
		_ = (*r).Close()
		*r = nil
		if e.releaseData != nil {
			e.releaseData()
			e.releaseData = nil
			e.Data = nil
		}
	}
}

// readEntries reads the entries of vector for Read.
func (s *S3FS) readEntries(ctx context.Context, vector *IOVector) (err error) {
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
	if _, err := parseFilePathAtService(vector.FilePath, s.name); err != nil {
		return err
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

read_disk_cache:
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

	// A read that joined a download reads the caches again.
	if joined {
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
	// An exact read takes the bytes fills of its cache read from them, so it waits for no
	// merged read.
	if forcePerEntryRangeRead || forceMinimalRangeRead || src.flights {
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
	if err = s.readStorage(ctx, vector, forceMinimalRangeRead, forcePerEntryRangeRead); err != nil {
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
// in order: with apart, each entry alone, by offset; with streamed entries that do not take
// their bytes from the fills holding them beside entries that do, the entries that do, then
// each such streamed entry alone; otherwise all of them. minimal is set on every group but
// the entries read alone, which read only their own range.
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
	if s.streamsApart(ctx, vector) {
		max := s.diskCache.memoryPrefetchMax
		var joined, streamed []int
		for _, i := range undone {
			if vector.Entries[i].materializes(max) {
				joined = append(joined, i)
			} else {
				streamed = append(streamed, i)
			}
		}
		return append([]storageGroup{{entries: joined, minimal: minimal}}, alone(streamed)...)
	}
	return []storageGroup{{entries: undone, minimal: minimal}}
}

// readStorage reads the entries of vector not done from object storage, the groups of
// planStorage in order, each by read; a group read finds to read entry by entry is planned
// again so. Once a group proved the object readable, a 416 for an entry read alone past its
// first byte is a short object: a group of several entries proves it from the least
// offset of its entries, an entry read alone that does not stream from its offset.
func (s *S3FS) readStorage(ctx context.Context, vector *IOVector, minimal, apart bool) error {
	groups := s.planStorage(ctx, vector, minimal, apart)
	if len(groups) == 1 && !groups[0].alone {
		err := s.read(ctx, vector, minimal, false)
		if errors.Is(err, errReadApart) {
			return s.readStorage(ctx, vector, true, true)
		}
		return err
	}
	validated := int64(math.MaxInt64)
	for _, g := range groups {
		if err := ctx.Err(); err != nil {
			return err
		}
		sub := &IOVector{FilePath: vector.FilePath, ExpireAt: vector.ExpireAt, Policy: vector.Policy,
			indexTier: vector.indexTier, joined: vector.joined, Entries: make([]IOEntry, 0, len(g.entries))}
		for _, i := range g.entries {
			sub.Entries = append(sub.Entries, vector.Entries[i])
		}
		later := g.alone && sub.Entries[0].Offset > validated
		err := s.read(ctx, sub, g.minimal, later)
		if errors.Is(err, errReadApart) {
			err = s.readStorage(ctx, sub, true, true)
		}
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

func (s *S3FS) ReadCache(ctx context.Context, vector *IOVector) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	if len(vector.Entries) == 0 {
		return moerr.NewEmptyVectorNoCtx()
	}
	if _, err := parseFilePathAtService(vector.FilePath, s.name); err != nil {
		return err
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
			return errReadApart
		}
		min, max = vector.readMinimalRange()
		readFullObject = false
	}

	// A range read takes its bytes from the cached ranges and the fills of its cache: in
	// the prefetch window around it, as prefetchUnit allows, otherwise as its one range. A
	// read that streams an entry to its caller opens its own reader.
	var prefetchContent []byte
	var prefetchReads int
	var fetchedUncached bool
	sources := s.sourcesFor(ctx, vector)
	// An exact read's entry that is only a stream reads a file-backed fill holding it
	// where its bytes are.
	if sources.flights && !readFullObject {
		if err := s.diskCache.joinStreams(ctx, path.File, vector, sources.caches); err != nil {
			return err
		}
		if vector.allDone() {
			return nil
		}
		min, max = vector.readMinimalRange()
	}
	if !readFullObject && min != nil && max != nil && (sources.window || sources.fetch) {
		fills := fillRead{filePath: path.File, policy: vector.Policy, index: vector.indexTier, src: src, joined: vector.joined}
		if sources.window {
			if unit, ok := s.diskCache.prefetchUnit(vector); ok {
				fills.unit, fills.caches = unit, true
				content, reads, ok, _, err := s.diskCache.readFills(ctx, fills, vector.Entries, *min, *max)
				if err != nil {
					return sparseErr(err)
				}
				prefetchReads = reads
				if ok {
					prefetchContent = content
				}
			}
		}
		if prefetchContent == nil && sources.fetch {
			// The read caches its entries unless the fills cache their bytes.
			fills.unit = 0
			if sources.tier != diskTier {
				fills.policy |= SkipDiskCacheWrites
			}
			fills.caches = fills.policy.CacheIOEntry() && !fills.policy.Any(SkipDiskCacheWrites)
			content, _, ok, cached, err := s.diskCache.readFills(ctx, fills, vector.Entries, *min, *max)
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
				// Each part of the range is written once its request ends; the stream's
				// backing is freed once the writer returns.
				reader, err := s.openStream(ctx, rangeOf(entryRange(entry)))
				if err != nil {
					return sparseErr(err)
				}
				defer reader.Close()
				t0 := time.Now()
				LogEvent(ctx, str_io_copybuffer_begin)
				n, err, writeErr := reader.writeTo(ctx, w, entry.Size)
				LogEvent(ctx, str_io_copybuffer_end)
				metric.FSReadDurationWriteToWriter.Observe(time.Since(t0).Seconds())
				if writeErr != nil {
					return writeErr
				}
				if err != nil {
					return sparseErr(err)
				}
				if entry.Size > 0 && n < entry.Size {
					return moerr.NewUnexpectedEOFNoCtx(path.File)
				}
				return nil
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
				reader, err := s.streamOf(ctx, data, func() (io.ReadCloser, error) {
					r, err := s.openStream(ctx, rangeOf(entryRange(entry)))
					if err != nil {
						return nil, sparseErr(err)
					}
					return r, nil
				})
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
		err := s.diskCache.setFileContent(ctx, vector.FilePath, contentBytes, true)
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
	// The request accounts for time waiting for download progress below.
	// The download worker's own reads can overlap that wait or continue
	// after this request has returned.
	wait := ReadWaitTrackerFromContext(ctx)
	fillCtx, cancelFill := context.WithCancel(withoutReadWaitTracking(context.WithoutCancel(ctx)))
	if deadline, ok := ctx.Deadline(); ok {
		fillCtx, cancelFill = context.WithDeadline(fillCtx, deadline)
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
	waitSet := func(wait *ReadWaitTracker) error {
		if !setFinished {
			start := wait.Start()
			setErr, setFinished = <-setDone, true
			wait.Stop(start)
		}
		stopOnClose()
		cancelFill()
		return setErr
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
		if err := waitSet(wait); err != nil {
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
		_ = waitSet(wait)
		return true, err
	}
	if captureErr != nil {
		// The bytes are read elsewhere once the download ends.
		_ = waitSet(wait)
		return false, nil
	}
	if captured && s.server.takeFill(0) {
		stopCancelFill()
		go func() {
			_ = waitSet(nil)
			s.diskCache.endFill()
		}()
		return true, read.fillVector(ctx, s, file)
	}
	if err := waitSet(wait); err != nil && !captured {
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
	if s.diskCache != nil {
		for _, file := range files {
			s.diskCache.dropFills(file)
		}
	}
	var err error
	for _, file := range files {
		if err = s.restore.deleting(ctx, pathpkg.Clean(file)); err != nil {
			break
		}
	}
	if err == nil {
		_, err = s.server.Do(ctx, deleteRequest{keys: keys})
	}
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
		s.deleteIndexObjects(ctx, filePaths),
	)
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
	// the restore stops, the idle connections close and every fill stops, before the
	// caches wait for the reads in flight, so a read waiting for a fill ends.
	s.server.close()
	s.stopRestore(ctx)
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

// streamPartSize is the most bytes one request of a stream reads.
var streamPartSize int64 = 4 << 20

// streamBufs is the most part buffers a stream owns.
const streamBufs = 2

// streamPart is a part of a stream: the bytes one request reads into a buffer of its
// stream.
type streamPart struct {
	// opened is closed once the request is open or ends.
	opened     chan struct{}
	openedOnce sync.Once
	// done is closed once the request ends.
	done chan struct{}
	// promoted, when set, is closed once the caller waits for the part.
	promoted    chan struct{}
	promoteOnce sync.Once
	buf         []byte
	// slot is the index of the buffer of its stream that buf is.
	slot int
	// last is set when the stream ends with this part.
	last bool
	err  error
	// start is where the part starts in the object.
	start int64
	// sized, when set, is the stream whose buffer slot the part takes once its request
	// is open, of at most size bytes.
	sized *objectStream
	size  int64
}

// openedBuf returns the buffer of p once its request is open: when p.sized is set, the
// buffer slot of that stream, taken of at most p.size bytes and at most the bytes of the
// object from the start of p as its size is known then; otherwise nil.
func (p *streamPart) openedBuf() []byte {
	r := p.sized
	if r == nil {
		return nil
	}
	n := p.size
	if end := r.end(); end >= 0 {
		n = max(min(n, end-p.start), 1)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.setBufLocked(p.slot, n)
	p.buf = r.bufs[p.slot][:n]
	return p.buf
}

func (p *streamPart) markOpened() {
	p.openedOnce.Do(func() { close(p.opened) })
}

// promote makes the request of p foreground when it is a background one.
func (p *streamPart) promote() {
	if p.promoted != nil {
		p.promoteOnce.Do(func() { close(p.promoted) })
	}
}

// ended reports whether the request of p ended.
func (p *streamPart) ended() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// objectStream reads the bytes [start, end) of an object, to its end when end is
// negative, as parts of at most streamPartSize bytes. Each part is one request into a
// buffer of the stream, which ends before the part is read. It owns two part buffers,
// one on a server with no background share, outside the memory of the server, until it
// closes. From the caller's second read, or once it is written to a writer, it has a part
// requested into each buffer no part is read from; while its end is unknown, only after
// the part before ended. A buffer whose part the caller read to its end is requested
// into at once. A part the caller
// waits for is a foreground request; a part requested before is a background one until
// the caller waits for it.
type objectStream struct {
	s      *S3FS
	ctx    context.Context
	cancel context.CancelFunc
	rr     rangeRead
	size   *objectSizeNote
	// tracker records the time its reads wait for parts.
	tracker *ReadWaitTracker
	// nbufs is the number of part buffers of the stream.
	nbufs int

	mu sync.Mutex
	// bufs are the part buffers of the stream, nil until known or read into; used is set
	// while a part holds one.
	bufs [streamBufs][]byte
	used [streamBufs]bool
	// identity, once set, is the version of the object every part after the first reads.
	identity *ObjectIdentity
	// next is the start of the next part to request.
	next int64
	// parts are the parts requested and not freed, in order; pos is where the first is
	// read.
	parts []*streamPart
	pos   int
	// readOnce is set once the caller read; readAhead once it reads again or the stream
	// is written to a writer: parts are read ahead into free buffers only from then.
	readOnce  bool
	readAhead bool
	// pastPart is set once a part ended with all its bytes, so the object is longer than
	// a part: from then a stream of unknown length reads ahead too.
	pastPart bool
	closed   bool
	closeErr error
}

// openStream returns the stream of the bytes of rr, which sets neither buf nor file,
// under ctx, once the request of its first part is open, or the error that ended it
// before.
func (s *S3FS) openStream(ctx context.Context, rr rangeRead) (*objectStream, error) {
	t0 := time.Now()
	defer func() { metric.FSReadDurationGetReader.Observe(time.Since(t0).Seconds()) }()
	r := &objectStream{s: s, rr: rr, size: newObjectSizeNote(), next: rr.start,
		tracker: ReadWaitTrackerFromContext(ctx), nbufs: s.server.streamBufs()}
	r.ctx, r.cancel = context.WithCancel(withoutReadWaitTracking(ctx))
	r.mu.Lock()
	p := r.startLocked(true)
	r.mu.Unlock()
	if p != nil {
		start := r.tracker.Start()
		<-p.opened
		r.tracker.Stop(start)
		if p.ended() && p.err != nil {
			_ = r.Close()
			return nil, p.err
		}
	}
	runtime.SetFinalizer(r, func(r *objectStream) { _ = r.Close() })
	return r, nil
}

// streamBufs returns the number of part buffers of a stream of g: one when g has no
// background share, else streamBufs. backgroundMax is set at construction.
func (g *objectStorageServer) streamBufs() int {
	if g.backgroundMax == 0 {
		return 1
	}
	return streamBufs
}

// end returns where the stream ends: its end, the size of the object once known when
// smaller, or -1 when neither is known.
func (r *objectStream) end() int64 {
	end, size := r.rr.end, r.size.size()
	if size >= 0 && (end < 0 || size < end) {
		end = size
	}
	return end
}

// setBufLocked makes buffer slot of r hold at least n bytes.
func (r *objectStream) setBufLocked(slot int, n int64) {
	if int64(cap(r.bufs[slot])) < n {
		putFlightBuf(r.bufs[slot])
		r.bufs[slot] = getStreamBuf(n)
	}
}

// fillLocked requests a part into each free buffer of r as a read ahead.
func (r *objectStream) fillLocked() {
	for r.startLocked(false) != nil {
	}
}

// startLocked requests the part after the last one requested into a free buffer of r,
// as a foreground request when needed, else as a background one until the caller waits
// for it, and returns it; nil when r is closed, has no free buffer or no more parts, or
// while the end of r is unknown and the part before has not ended.
func (r *objectStream) startLocked(needed bool) *streamPart {
	if r.closed {
		return nil
	}
	slot := -1
	for i := range r.nbufs {
		if !r.used[i] {
			slot = i
			break
		}
	}
	if slot < 0 {
		return nil
	}
	end := r.end()
	if n := len(r.parts); n > 0 {
		tail := r.parts[n-1]
		if !tail.ended() {
			if end < 0 && !r.pastPart {
				return nil
			}
		} else if tail.last || tail.err != nil {
			return nil
		}
	}
	start, stop := r.next, r.next+streamPartSize
	if stop < start {
		stop = math.MaxInt64
	}
	if end >= 0 {
		if start >= end {
			return nil
		}
		stop = min(stop, end)
	}
	g := r.s.server
	p := &streamPart{opened: make(chan struct{}), done: make(chan struct{}), slot: slot, start: start}
	r.used[slot] = true
	if end >= 0 {
		r.setBufLocked(slot, stop-start)
	}
	if int64(cap(r.bufs[slot])) >= stop-start {
		p.buf = r.bufs[slot][:stop-start]
	} else {
		p.sized, p.size = r, stop-start
	}
	ctx := r.ctx
	if !needed && requestClassOf(ctx) == foregroundRequest {
		p.promoted = make(chan struct{})
		ctx = withPromotion(ctx, p.promoted)
	}
	first := start == r.rr.start
	if !first && r.identity == nil && r.rr.identity == nil {
		if _, ok := g.raw.(objectStorageIdentityReader); ok {
			if etag := r.size.eTag(); etag != "" {
				r.identity = &ObjectIdentity{ETag: etag, Size: max(r.size.size(), 0)}
			}
		}
	}
	identity := r.identity
	r.next = stop
	r.parts = append(r.parts, p)
	go func() {
		r.runPart(ctx, p, first, identity, start, stop)
		r.mu.Lock()
		if p.err == nil && !p.last {
			r.pastPart = true
		}
		if r.readAhead {
			r.fillLocked()
		}
		r.mu.Unlock()
	}()
	return p
}

// runPart makes the request of p, the bytes [start, stop) of r, under ctx, of the version
// identity names when set, and ends p.
func (r *objectStream) runPart(ctx context.Context, p *streamPart, first bool, identity *ObjectIdentity, start, stop int64) {
	g := r.s.server
	defer p.markOpened()
	defer close(p.done)
	rr := r.rr
	rr.start, rr.end, rr.buf, rr.reportClose = start, stop, p.buf, true
	rr.progress = fillProgress{stream: p}
	if first {
		rr.objectSize = r.size
		rr.firstPart = start == 0 && r.rr.end < 0
	} else if identity != nil {
		rr.identity = identity
	}
	res, err := g.Do(ctx, rr)
	var closeErr *bodyCloseError
	if errors.As(err, &closeErr) {
		r.mu.Lock()
		if r.closeErr == nil {
			r.closeErr = closeErr.err
		}
		r.mu.Unlock()
		err = nil
	}
	if err != nil && (!first || rr.firstPart && errors.Is(err, io.EOF)) && partPastEnd(err) {
		res.n, err = 0, nil
	}
	if err != nil {
		p.err = err
		return
	}
	p.buf = p.buf[:res.n]
	p.last = res.n < stop-start || stop == r.end()
}

// freeFirstLocked frees the buffer of the first part of r, whose request ended.
func (r *objectStream) freeFirstLocked() {
	p := r.parts[0]
	r.used[p.slot] = false
	p.buf = nil
	r.parts[0] = nil
	r.parts = r.parts[1:]
	r.pos = 0
}

// partPastEnd reports whether err answers a part of a stream as starting at or past the
// end of its object.
func partPastEnd(err error) bool {
	if errors.Is(err, io.EOF) {
		return true
	}
	status, ok := objectStorageStatusCode(err)
	return ok && status == http.StatusRequestedRangeNotSatisfiable
}

// chunk copies the next bytes of r into dst, or, with dst nil, returns at most max of
// them, valid until the next call of chunk or Close; it waits for their part. A copy of
// the last bytes of a part that is not the last frees its buffer and requests the next
// part into it.
func (r *objectStream) chunk(dst []byte, max int) ([]byte, int, error) {
	r.mu.Lock()
	r.readAhead = r.readAhead || r.readOnce
	r.readOnce = true
	r.mu.Unlock()
	for {
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return nil, 0, os.ErrClosed
		}
		var p *streamPart
		if len(r.parts) > 0 {
			p = r.parts[0]
		} else {
			p = r.startLocked(true)
		}
		if r.readAhead {
			r.fillLocked()
		}
		if p == nil {
			r.mu.Unlock()
			return nil, 0, io.EOF
		}
		if !p.ended() {
			p.promote()
			r.mu.Unlock()
			start := r.tracker.Start()
			<-p.done
			r.tracker.Stop(start)
			continue
		}
		if p.err != nil {
			r.mu.Unlock()
			return nil, 0, p.err
		}
		if r.pos < len(p.buf) {
			var b []byte
			n := min(max, len(p.buf)-r.pos)
			if dst != nil {
				n = copy(dst, p.buf[r.pos:])
			} else {
				b = p.buf[r.pos : r.pos+n]
			}
			r.pos += n
			if dst != nil && r.pos == len(p.buf) && !p.last {
				r.freeFirstLocked()
				r.fillLocked()
			}
			r.mu.Unlock()
			return b, n, nil
		}
		if p.last {
			r.mu.Unlock()
			return nil, 0, io.EOF
		}
		r.freeFirstLocked()
		r.fillLocked()
		r.mu.Unlock()
	}
}

func (r *objectStream) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	_, n, err := r.chunk(b, len(b))
	return n, err
}

// writeTo writes the bytes of r to w, each part once its request ended, as caller code
// of the read of ctx, and returns the bytes written and the error of r, or of w as
// writeErr. With want positive, it writes nothing of a last part that ends the stream
// short of want bytes.
func (r *objectStream) writeTo(ctx context.Context, w io.Writer, want int64) (n int64, err, writeErr error) {
	r.mu.Lock()
	r.readAhead = true
	r.mu.Unlock()
	for {
		data, _, err := r.chunk(nil, math.MaxInt)
		r.mu.Lock()
		last := err == nil && len(r.parts) > 0 && r.parts[0].last
		r.mu.Unlock()
		if want > 0 && last && n+int64(len(data)) < want {
			return n, nil, nil
		}
		if len(data) > 0 {
			runCallerCode(ctx, func() { writeErr = writeAll(w, data) })
			if writeErr != nil {
				return n, nil, writeErr
			}
			n += int64(len(data))
		}
		if err == io.EOF {
			return n, nil, nil
		}
		if err != nil {
			return n, err, nil
		}
	}
}

// Close stops the parts requested, waits for their requests to end, frees every part
// and the buffers of r, and returns the error closing the body of a request that read
// its bytes.
func (r *objectStream) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return r.closeErr
	}
	r.closed = true
	parts := r.parts
	r.parts = nil
	r.mu.Unlock()
	runtime.SetFinalizer(r, nil)
	r.cancel()
	for _, p := range parts {
		<-p.done
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range parts {
		r.used[p.slot] = false
		p.buf = nil
	}
	for i := range r.bufs {
		putFlightBuf(r.bufs[i])
		r.bufs[i] = nil
	}
	return r.closeErr
}

// streamOf returns the reader of a stream of data, which the read holds, of a copy of it
// in a buffer it owns until it closes: outside the memory of the server when data is at
// most the part buffers of a stream, else charged to it when that fits now. Otherwise it returns open, a stream
// that reads the bytes again.
func (s *S3FS) streamOf(ctx context.Context, data []byte, open func() (io.ReadCloser, error)) (io.ReadCloser, error) {
	size := int64(len(data))
	release := func() {}
	if size > int64(s.server.streamBufs())*streamPartSize {
		charge, c := flightBufSize(size), requestClassOf(ctx)
		if !s.server.takeMemory(charge, c) {
			return open()
		}
		release = func() { s.server.freeMemory(charge, c) }
	}
	buf := getStreamBuf(size)
	copy(buf, data)
	return heldStream(bytes.NewReader(buf), size, func() {
		putFlightBuf(buf)
		release()
	}), nil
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
