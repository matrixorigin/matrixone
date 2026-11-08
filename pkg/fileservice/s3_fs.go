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
	pathpkg "path"
	"runtime"
	"slices"
	"strings"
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
	sqlReadMode     SQLReadMode
	sqlReadProvider string
	name            string
	storage         ObjectStorage
	rawStorage      ObjectStorage
	keyPrefix       string

	memCache    *MemCache
	diskCache   *DiskCache
	remoteCache *RemoteCache
	asyncUpdate bool

	perfCounterSets []*perfcounter.CounterSet

	ioMerger     *IOMerger
	decodedReads *decodedReadRegistry

	parallelMode ParallelMode
}

// key mapping scheme:
// <KeyPrefix>/<file path> -> file content

var _ FileService = new(S3FS)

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

	backend := selectObjectStorageBackend(args)
	fs := &S3FS{
		name:            args.Name,
		keyPrefix:       args.KeyPrefix,
		asyncUpdate:     true,
		perfCounterSets: perfCounterSets,
		ioMerger:        NewIOMerger(),
		parallelMode:    args.ParallelMode,
	}

	fs.sqlReadMode, fs.sqlReadProvider = objectStorageSQLReadSource(backend, args, backend != objectStorageAWS)

	var err error
	switch backend {

	case objectStorageHDFS:
		// HDFS
		fs.storage, err = NewHDFS(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	case objectStorageMinio:
		// MinIO SDK
		fs.storage, err = NewMinioSDK(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	case objectStorageQCloud:
		// 腾讯云
		fs.storage, err = NewQCloudSDK(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	case objectStorageAliyun:
		// 阿里云
		fs.storage, err = NewAliyunSDK(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	case objectStorageDisk:
		// disk based
		fs.storage, err = newDiskObjectStorage(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}

	default:
		storage, err := NewAwsSDKv2(ctx, args, perfCounterSets)
		if err != nil {
			return nil, err
		}
		fs.storage = storage
		// Dynamic SQL services already resolved their provider at admission.
		if !args.callerCredentialsOnly {
			fs.sqlReadProvider = storage.sqlReadProvider()
		}

	}

	fs.rawStorage = fs.storage

	// limit number of concurrent operations
	concurrency := args.Concurrency
	if concurrency == 0 {
		concurrency = 1024
	}
	fs.storage = newObjectStorageSemaphore(
		fs.storage,
		concurrency,
	)

	// metrics
	fs.storage = newObjectStorageMetrics(
		fs.storage,
		"s3",
	)

	// http trace
	fs.storage = newObjectStorageHTTPTrace(fs.storage)

	// cache
	if !noCache {
		if err := fs.initCaches(ctx, cacheConfig); err != nil {
			fs.Close(ctx)
			return nil, err
		}
	}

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
	src, srcPath, err := resolveS3CopySource(srcFS, srcPath)
	if err != nil || src == nil {
		return false, err
	}
	copier, ok := s.storage.(objectStorageCopier)
	if !ok {
		return false, nil
	}
	srcParsed, err := ParsePathAtService(srcPath, src.name)
	if err != nil {
		return false, err
	}
	dstParsed, err := ParsePathAtService(dstPath, s.name)
	if err != nil {
		return false, err
	}
	srcKey := src.pathToKey(srcParsed.File)
	dstKey := s.pathToKey(dstParsed.File)
	exists, err := s.storage.Exists(ctx, dstKey)
	if err != nil {
		return false, err
	}
	if exists {
		return false, moerr.NewFileAlreadyExistsNoCtx(dstPath)
	}
	return DoWithRetryContext(
		ctx,
		"CopyObject",
		func() (bool, error) {
			return copier.CopyObject(ctx, src.rawStorage, srcKey, dstKey)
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
		p, err := f.toUpstreamPath(filePath)
		if err != nil {
			return nil, "", err
		}
		return resolveS3CopySource(f.upstream, p)
	case *FileServices:
		p, err := ParsePathAtService(filePath, "")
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

func (s *S3FS) initCaches(ctx context.Context, config CacheConfig) error {
	config.setDefaults()

	// Init the remote cache first, because the callback needs to be set for mem and disk cache.
	if config.RemoteCacheEnabled {
		if config.QueryClient == nil {
			return moerr.NewInternalError(ctx, "query client is nil")
		}
		s.remoteCache = NewRemoteCache(config.QueryClient, config.KeyRouterFactory)
		s.remoteCache.setAllocator(s)
		logutil.Info("fileservice: remote cache initialized",
			zap.Any("fs-name", s.name),
		)
	}
	// memory cache
	if config.MemoryCapacity != nil &&
		*config.MemoryCapacity > DisableCacheCapacity {
		s.memCache = NewMemCache(
			fscache.ConstCapacity(int64(*config.MemoryCapacity)),
			&config.CacheCallbacks,
			s.perfCounterSets,
			s.name,
		)
		logutil.Info("fileservice: memory cache initialized",
			zap.Any("fs-name", s.name),
			zap.Any("capacity", config.MemoryCapacity),
		)
	}

	// disk cache
	if config.DiskCapacity != nil &&
		*config.DiskCapacity > DisableCacheCapacity &&
		config.DiskPath != nil {
		var err error
		s.diskCache, err = newDiskCacheWithDownloadWait(
			ctx,
			*config.DiskPath,
			fscache.ConstCapacity(int64(*config.DiskCapacity)),
			s.perfCounterSets,
			true,
			nil,
			s.name,
			config.diskDownloadMaxExtraWait(),
		)
		if err != nil {
			return err
		}
		if s.memCache != nil {
			s.diskCache.cacheDataAllocator = s.memCache
		}
		logutil.Info("fileservice: disk cache initialized",
			zap.Any("fs-name", s.name),
			zap.Any("config", config),
		)
	}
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

		for entry, err := range s.storage.List(ctx, prefix) {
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
	ctx, span := trace.Start(ctx, "S3FS.StatFile")
	defer span.End()
	start := time.Now()
	defer func() {
		metric.FSReadDurationStat.Observe(time.Since(start).Seconds())
	}()
	path, err := ParsePathAtService(filePath, s.name)
	if err != nil {
		return nil, err
	}
	key := s.pathToKey(path.File)

	size, err := s.storage.Stat(ctx, key)
	if err != nil {
		return nil, err
	}

	return &DirEntry{
		Name:  pathpkg.Base(filePath),
		IsDir: false,
		Size:  size,
	}, nil
}

func (s *S3FS) PrefetchFile(ctx context.Context, filePath string) error {
	path, err := ParsePathAtService(filePath, s.name)
	if err != nil {
		return err
	}
	if s.diskCache == nil {
		return nil
	}

	startLock := time.Now()
	defer func() {
		statistic.StatsInfoFromContext(ctx).AddS3FSPrefetchFileIOMergerTimeConsumption(time.Since(startLock))
	}()

	done, _ := s.ioMerger.Merge(IOMergeKey{
		Path:       filePath,
		FullObject: true,
		CacheFill:  true,
	}, maxIOWaitDuration)
	if done != nil {
		defer done()
	} else {
		// not wait in prefetch, return
		return nil
	}

	// load to disk cache
	if err := s.diskCache.setFile(
		ctx, path.File,
		func(ctx context.Context) (io.ReadCloser, error) {
			return s.newReadCloser(ctx, path.File)
		},
		s.asyncUpdate,
	); err != nil {
		return err
	}
	return nil
}

func (s *S3FS) newReadCloser(ctx context.Context, filePath string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	key := s.pathToKey(filePath)
	r, err := s.storage.Read(ctx, key, ptrTo[int64](0), (*int64)(nil))
	if err != nil {
		return nil, err
	}

	return r, nil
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
	path, err := ParsePathAtService(vector.FilePath, s.name)
	if err != nil {
		return err
	}
	key := s.pathToKey(path.File)
	existsStart := time.Now()
	exists, err := s.storage.Exists(ctx, key)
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

func (s *S3FS) write(ctx context.Context, vector IOVector) (bytesWritten int, err error) {
	ctx, span := trace.Start(ctx, "S3FS.write")
	defer span.End()

	path, err := ParsePathAtService(vector.FilePath, s.name)
	if err != nil {
		return 0, err
	}

	// sort
	slices.SortFunc(vector.Entries, func(a, b IOEntry) int {
		return cmp.Compare(a.Offset, b.Offset)
	})

	// A validated in-memory vector can be read with a cursor for both the
	// upload and the cache fill, without cloning or mutating its entries.
	size := vector.size()
	writeDiskCache := s.diskCache != nil && !vector.Policy.Any(SkipDiskCacheWrites)
	replayDiskCache := writeDiskCache && vector.Policy.Any(ReplayDataForDiskCache) && size != nil && canReplayWriteEntries(vector.Entries)
	var reader io.Reader
	if replayDiskCache {
		reader = &replayDataReader{ctx: ctx, entries: vector.Entries, remaining: *size}
	} else {
		reader = newIOEntriesReader(ctx, vector.Entries)
	}
	var n atomic.Int64
	reader = &countingReader{R: reader, C: &n}

	var diskCacheBuf *bytes.Buffer
	if writeDiskCache && !replayDiskCache {
		diskCacheBuf = new(bytes.Buffer)
		reader = io.TeeReader(reader, diskCacheBuf)
	}

	// some SDKs can't handle unknown reader type
	if size != nil {
		reader = io.LimitReader(reader, *size)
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

	if pmw, ok := s.storage.(ParallelMultipartWriter); ok && pmw.SupportsParallelMultipart() &&
		enableParallel {
		opt := &ParallelMultipartOption{
			PartSize:    defaultParallelMultipartPartSize,
			Concurrency: runtime.NumCPU(),
			Expire:      expire,
		}
		storageStart := time.Now()
		if err := pmw.WriteMultipartParallel(ctx, key, reader, size, opt); err != nil {
			return 0, err
		}
		metric.FSWriteDurationStorage.Observe(time.Since(storageStart).Seconds())
	} else {
		storageStart := time.Now()
		if err := s.storage.Write(ctx, key, reader, size, expire); err != nil {
			return 0, err
		}
		metric.FSWriteDurationStorage.Observe(time.Since(storageStart).Seconds())
	}
	bytesWritten = int(n.Load())

	// write to disk cache
	if writeDiskCache {
		var openReader func(context.Context) (io.ReadCloser, error)
		if replayDiskCache {
			consumed := n.Load()
			openReader = func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(&replayDataReader{ctx: context.Background(), entries: vector.Entries, remaining: consumed}), nil
			}
		} else {
			content := diskCacheBuf.Bytes()
			openReader = func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(content)), nil
			}
		}
		diskCacheStart := time.Now()
		if err := s.diskCache.setFile(ctx, vector.FilePath, openReader, s.asyncUpdate); err != nil {
			// Object storage has already accepted the write. A failed cache replay
			// cannot turn it into a failed upload.
			logutil.Debug("skip disk cache after upload", zap.Error(err))
		}
		metric.FSWriteDurationDiskCacheSet.Observe(time.Since(diskCacheStart).Seconds())
	}

	return bytesWritten, nil
}

func (s *S3FS) Read(ctx context.Context, vector *IOVector) (err error) {
	var decodeScope *decodedReadScope
	var decodePrepared bool
	var fillTicket *decodedFillTicket
	finishFill := func() {
		ticket := fillTicket
		fillTicket = nil
		ticket.finish()
	}
	defer func() {
		if decodeScope != nil {
			decodeScope.finish()
		}
	}()
	defer finishFill()
	// A merge leader must not wake its waiters until caller-visible cache work
	// has completed. Cache updates are deferred below, so register this defer
	// first and let their later defers run before the merge is marked done.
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

	for _, cache := range vector.Caches {

		t0 := time.Now()
		LogEvent(ctx, str_read_vector_Caches_begin)
		err := readCache(ctx, cache, vector)
		LogEvent(ctx, str_read_vector_Caches_end)
		metric.FSReadDurationReadVectorCache.Observe(time.Since(t0).Seconds())
		if err != nil {
			return err
		}
		if vector.allDone() {
			return nil
		}

		defer func() {
			if err != nil {
				return
			}
			t0 := time.Now()
			LogEvent(ctx, str_update_vector_Caches_begin)
			err = cache.Update(ctx, vector, false)
			LogEvent(ctx, str_update_vector_Caches_end)
			metric.FSReadDurationUpdateVectorCache.Observe(time.Since(t0).Seconds())
		}()
	}

	mayReadMemoryCache := vector.Policy&SkipMemoryCacheReads == 0
	mayReadDiskCache := vector.Policy&SkipDiskCacheReads == 0
	readMode := s3ReadDefault
	forcePerEntryRangeRead := false
	var openedFullFile bool
	vector.downloadDeclined = false
read_memory_cache:
	if s.memCache != nil {

		t0 := time.Now()
		LogEvent(ctx, str_read_memory_cache_Caches_begin)
		err := readCache(ctx, s.memCache, vector)
		LogEvent(ctx, str_read_memory_cache_Caches_end)
		metric.FSReadDurationReadMemoryCache.Observe(time.Since(t0).Seconds())
		if err != nil {
			return err
		}
		if vector.allDone() {
			return nil
		}

		defer func() {
			if err != nil {
				return
			}
			t0 := time.Now()
			LogEvent(ctx, str_update_memory_cache_begin)
			err = s.memCache.Update(ctx, vector, s.asyncUpdate)
			LogEvent(ctx, str_update_memory_cache_end)
			metric.FSReadDurationUpdateMemoryCache.Observe(time.Since(t0).Seconds())
		}()
	}

read_disk_cache:
	var beforeFullFileRead func(context.Context, *IOEntry, string) error
	if !decodePrepared {
		decodePrepared = true
		var fillAttempted bool
		decodeScope, fillTicket, fillAttempted, err = s.prepareSharedDecodeForRead(vector)
		if err != nil {
			return err
		}
		waitForDiskFill := func(ctx context.Context) error {
			if err := fillTicket.wait(ctx, sharedDecodeFillWait); err != nil {
				return err
			}
			if err := readCache(ctx, s.memCache, vector); err != nil {
				return err
			}
			// Release a follower that still needs to read from another cache or storage.
			if !vector.allDone() && fillTicket != nil && !fillTicket.leader {
				finishFill()
			}
			return nil
		}
		if fillAttempted {
			if err := waitForDiskFill(ctx); err != nil {
				return err
			}
			if vector.allDone() {
				return nil
			}
		}
		if decodeScope != nil && decodeScope.checkFullFileFill {
			// The full-file update may publish during DiskCache's path wait.
			// Give the selected range one chance to join before opening the
			// file. Later disk passes keep their existing fallback behavior.
			beforeFullFileRead = func(ctx context.Context, entry *IOEntry, diskPath string) error {
				if entry != &vector.Entries[decodeScope.index] || !s.diskCache.cache.Contains(diskPath) && s.diskCache.download(diskPath) == nil {
					return nil
				}
				ticket, attempted, err := decodeScope.acquireDiskFill(s.memCache)
				if err != nil {
					return err
				}
				fillTicket = ticket
				if attempted {
					return waitForDiskFill(ctx)
				}
				return nil
			}
		}
	}
	if s.diskCache != nil {

		opened, err := s.readDiskCache(ctx, vector, readMode == s3ReadAfterSkippedFill, beforeFullFileRead)
		openedFullFile = openedFullFile || opened
		if err != nil {
			finishFill()
			return err
		}
		if readMode == s3ReadAfterSkippedFill && ctx.Err() != nil {
			return ctx.Err()
		}
		if vector.allDone() {
			return nil
		}
		if decodeScope != nil {
			// A disk-cache conversion error is normally a miss. A caller stop or
			// an observed close is terminal for this read, before any other tier.
			if err = ctx.Err(); err != nil {
				finishFill()
				return err
			}
			if decodeScope.closedDuringDecode {
				finishFill()
				return sharedDecodeClosed()
			}
		}

		if readMode == s3ReadAfterSkippedFill {
			goto read_s3
		}

		// try to cache IOEntry if not caching the full file
		if vector.Policy.CacheIOEntry() {
			defer func() {
				if err != nil {
					return
				}
				t0 := time.Now()
				LogEvent(ctx, str_update_disk_cache_Caches_begin)
				err = s.diskCache.updateAfterRead(ctx, vector, s.asyncUpdate)
				LogEvent(ctx, str_update_disk_cache_Caches_end)
				metric.FSReadDurationUpdateDiskCache.Observe(time.Since(t0).Seconds())
			}()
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
			return nil
		}
	}

	if vector.downloadDeclined && readMode == s3ReadDefault {
		if _, _, expensive := vector.expensiveMinimalRangeRead(); expensive {
			forcePerEntryRangeRead = true
		} else {
			readMode = s3ReadMinimal
		}
	}
	if forcePerEntryRangeRead || readMode == s3ReadMinimal {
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
		waitDuration := maxIOWaitDuration
		if mergeKey.FullObject {
			waitDuration = shortIOWaitDuration
		}
		done, generation := s.ioMerger.merge(mergeKey)
		if done != nil {
			finishMerge = done
			stats.AddS3FSReadIOMergerTimeConsumption(time.Since(startLock))
			metric.FSReadDurationIOMerger.Observe(time.Since(startLock).Seconds())
			LogEvent(ctx, str_ioMerger_Merge_initiate)
			LogEvent(ctx, str_ioMerger_Merge_end)
		} else {
			LogEvent(ctx, str_ioMerger_Merge_wait)
			completed, waitErr := waitForIOGeneration(ctx, mergeKey, generation, waitDuration)
			stats.AddS3FSReadIOMergerTimeConsumption(time.Since(startLock))
			metric.FSReadDurationIOMerger.Observe(time.Since(startLock).Seconds())
			LogEvent(ctx, str_ioMerger_Merge_end)
			if waitErr != nil {
				return waitErr
			}
			if !completed && mergeKey.FullObject {
				logicalBytes, spanBytes, expensive := vector.expensiveMinimalRangeRead()
				if mergeKey.CacheFill && expensive {
					LogEvent(ctx, str_ioMerger_Merge_wait_expensive_range,
						logicalBytes, spanBytes)
					waitStart := time.Now()
					remainingWaitDuration := maxIOWaitDuration - waitDuration
					if remainingWaitDuration > 0 {
						completed, waitErr = waitForIOGeneration(
							ctx,
							mergeKey,
							generation,
							remainingWaitDuration,
						)
					}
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
				readMode = s3ReadMinimal
				if rangeKey, ok := s.singleEntryRangeMergeKey(vector); ok {
					LogEvent(ctx, str_ioMerger_Merge_begin)
					rangeMergeStart := time.Now()
					rangeDone, rangeGeneration := s.ioMerger.merge(rangeKey)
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
	} else {
		err = s.read(ctx, vector, readMode)
		if err == errFullObjectFillSkipped {
			if err = ctx.Err(); err != nil {
				return err
			}
			readMode = s3ReadAfterSkippedFill
			// A full file already opened by this read may have failed a
			// conversion or a read. Advance to storage instead of repeating it.
			if openedFullFile {
				goto read_s3
			}
			goto read_disk_cache
		}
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

	return nil
}

func (s *S3FS) readDiskCache(
	ctx context.Context,
	vector *IOVector,
	fullFileOnly bool,
	beforeFullFileRead func(context.Context, *IOEntry, string) error,
) (openedFullFile bool, err error) {
	// This hook is installed only for a deadline-bound, read-only stream.
	// Its disk files are closed before the cache returns. Any subsequent
	// remote cache or object request runs with its normal concurrency.
	if len(vector.Entries) == 1 && vector.Entries[0].ReadCloserForRead != nil {
		if release, ok := ctx.Value(sqlDiskCacheReadKey{}).(func()); ok {
			if release == nil {
				return false, nil
			}
			defer release()
		}
	}
	diskBytes := func() (total int64) {
		for _, entry := range vector.Entries {
			if entry.done && entry.fromCache == s.diskCache {
				total += entry.Size
			}
		}
		return
	}
	before := diskBytes()
	start := time.Now()
	LogEvent(ctx, str_read_disk_cache_Caches_begin)
	err = readCacheWith(ctx, s.diskCache, vector, func(cacheCtx context.Context, vector *IOVector) error {
		opened, err := s.diskCache.read(cacheCtx, vector, fullFileOnly, beforeFullFileRead)
		openedFullFile = opened
		return err
	})
	LogEvent(ctx, str_read_disk_cache_Caches_end)
	metric.FSReadDurationReadDiskCache.Observe(time.Since(start).Seconds())
	if bytes := diskBytes() - before; bytes > 0 {
		perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
			counter.FileService.DiskReadSize.Add(bytes)
		})
	}
	return openedFullFile, err
}

func (s *S3FS) readEntriesIndividually(ctx context.Context, vector *IOVector) error {
	// Read exact entry ranges when a full-object cache fill cannot serve this
	// request, without fetching the potentially much larger sparse envelope.
	for i := range vector.Entries {
		if vector.Entries[i].done {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		single := &IOVector{
			FilePath: vector.FilePath,
			Entries:  []IOEntry{vector.Entries[i]},
			ExpireAt: vector.ExpireAt,
			Policy:   vector.Policy,
		}
		if err := s.read(ctx, single, s3ReadMinimal); err != nil {
			return err
		}
		vector.Entries[i] = single.Entries[0]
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

type s3ReadMode uint8

const (
	s3ReadDefault s3ReadMode = iota
	s3ReadMinimal
	s3ReadAfterSkippedFill
)
const errFullObjectFillSkipped = errorStr("full-object fill did not supply requested entries")

func (s *S3FS) read(ctx context.Context, vector *IOVector, mode s3ReadMode) (err error) {
	if vector.allDone() {
		// all cache hit
		return nil
	}

	path, err := ParsePathAtService(vector.FilePath, s.name)
	if err != nil {
		return err
	}

	min, max, readFullObject := vector.readRange()
	if readFullObject && mode != s3ReadDefault {
		min, max = vector.readMinimalRange()
		readFullObject = false
	}

	// a function to get an io.ReadCloser
	getReader := func(ctx context.Context, min *int64, max *int64) (io.ReadCloser, error) {
		LogEvent(ctx, str_get_reader_begin)
		t0 := time.Now()
		defer func() {
			LogEvent(ctx, str_get_reader_end)
			metric.FSReadDurationGetReader.Observe(time.Since(t0).Seconds())
		}()
		bytesCounter := new(atomic.Int64)
		ctx, spanR := trace.Start(ctx, "S3FS.read.getReader")
		defer spanR.End()
		key := s.pathToKey(path.File)
		r, err := s.storage.Read(ctx, key, min, max)
		if err != nil {
			return nil, err
		}
		return &readCloser{
			r: &countingReader{
				R: r,
				C: bytesCounter,
			},
			closeFunc: func() error {
				LogEvent(ctx, str_reader_close)
				metric.S3ReadIOBytesHistogram.Observe(float64(bytesCounter.Load()))
				if max != nil {
					rangeReadCosts.observe(bytesCounter.Load(), time.Since(t0))
				}
				return r.Close()
			},
		}, nil
	}

	if readFullObject && s.shouldStreamFullObjectToDiskCache(vector) {
		done, err := s.readFullObjectToDiskCacheStreaming(ctx, vector, path.File, getReader)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		return errFullObjectFillSkipped
	}
	if mode == s3ReadAfterSkippedFill {
		if _, _, expensive := vector.expensiveMinimalRangeRead(); expensive {
			const maxSerialRangeReads = 8
			missing := 0
			for _, e := range vector.Entries {
				if !e.done {
					missing++
				}
			}
			if missing <= maxSerialRangeReads {
				return s.readEntriesIndividually(ctx, vector)
			}
			// Bound round trips for a large sparse miss. Stream the envelope
			// rather than retaining the gaps in memory or creating a cache file.
			r, err := getReader(ctx, min, max)
			if err != nil {
				if isHTTPRangeNotSatisfiable(err) {
					return moerr.NewUnexpectedEOFNoCtx(path.File)
				}
				return err
			}
			defer r.Close()
			stream := newFullObjectDiskCacheReader(vector)
			stream.reader, stream.offset = r, *min
			if _, err := io.Copy(io.Discard, stream); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return stream.fillVector(ctx, s, path.File)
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

		reader, err := getReader(ctx, min, max)
		if err != nil {
			// A valid range starting at or beyond EOF can return HTTP 416
			// instead of an empty body. Use the same per-entry EOF checks below.
			if !readFullObject && *min >= 0 && (max == nil || *min < *max) && isHTTPRangeNotSatisfiable(err) {
				return nil, nil
			}
			return nil, err
		}
		defer reader.Close()
		tStart := time.Now()
		LogEvent(ctx, str_io_readall_begin)
		bs, err = io.ReadAll(reader)
		LogEvent(ctx, str_io_readall_end, len(bs))
		metric.FSReadDurationIOReadAll.Observe(time.Since(tStart).Seconds())
		if err != nil {
			return nil, err
		}

		return
	}

	numNotDoneEntries := 0
	defer func() {
		metric.FSReadS3Counter.Add(float64(numNotDoneEntries))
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
				_, err = w.Write(data)
				LogEvent(ctx, str_write_writerforread_end)
				metric.FSReadDurationWriteToWriter.Observe(time.Since(t0).Seconds())
				if err != nil {
					return err
				}

			} else {
				// get a reader and copy
				min := &entry.Offset
				var max *int64
				if entry.Size > 0 {
					max = ptrTo(entry.Offset + entry.Size)
				}
				reader, err := getReader(ctx, min, max)
				if err != nil {
					return err
				}
				defer reader.Close()
				var buf []byte
				put := ioBufferPool.Get(&buf)
				defer put.Put()
				t0 := time.Now()
				LogEvent(ctx, str_io_copybuffer_begin)
				_, err = io.CopyBuffer(w, reader, buf)
				LogEvent(ctx, str_io_copybuffer_end)
				metric.FSReadDurationWriteToWriter.Observe(time.Since(t0).Seconds())
				if err != nil {
					return err
				}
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
				*ptr = io.NopCloser(bytes.NewReader(data))

			} else {
				// get a new reader
				min := &entry.Offset
				var max *int64
				if entry.Size > 0 {
					max = ptrTo(entry.Offset + entry.Size)
				}
				reader, err := getReader(ctx, min, max)
				if err != nil {
					return err
				}
				ret := &readCloser{
					r:         reader,
					closeFunc: reader.Close,
				}
				// to avoid potential leaks
				runtime.SetFinalizer(ret, func(_ *readCloser) {
					_ = reader.Close() // ignore return
				})
				*ptr = ret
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

		vector.Entries[i] = entry
	}

	// write to disk cache
	if readFullObject &&
		contentErr == nil &&
		len(contentBytes) > 0 &&
		s.diskCache != nil &&
		!vector.Policy.Any(SkipDiskCacheWrites) {
		t0 := time.Now()
		LogEvent(ctx, str_disk_cache_setfile_begin)
		err := s.diskCache.setFile(ctx, vector.FilePath, func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(contentBytes)), nil
		}, s.asyncUpdate)
		LogEvent(ctx, str_disk_cache_setfile_end)
		metric.FSReadDurationSetCachedData.Observe(time.Since(t0).Seconds())
		// All entries, including caller-owned writers, have received their data.
		if err != nil && err != ctx.Err() {
			return err
		}
	}

	return nil
}

func (s *S3FS) shouldStreamFullObjectToDiskCache(vector *IOVector) bool {
	if s.diskCache == nil || vector.Policy.Any(SkipDiskCacheWrites) {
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
		if entry.WriterForRead != nil || entry.ReadCloserForRead != nil {
			return false
		}
	}
	return true
}

func (s *S3FS) readMergeKey(vector *IOVector) IOMergeKey {
	key := vector.ioMergeKey()
	if key.FullObject {
		key.CacheFill = s.willCacheFullObject(vector)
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
			entry.WriterForRead != nil || entry.ReadCloserForRead != nil {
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
		canPublish = s.diskCache != nil && vector.Policy.CacheIOEntry() &&
			!vector.Policy.Any(SkipDiskCacheReads, SkipDiskCacheWrites)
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
	if s.diskCache == nil || vector.Policy.Any(SkipDiskCacheWrites) {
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
		if entry.WriterForRead == nil && entry.ReadCloserForRead == nil {
			willReadFullObject = true
		}
	}
	return willReadFullObject
}

func (s *S3FS) readFullObjectToDiskCacheStreaming(
	ctx context.Context,
	vector *IOVector,
	file string,
	getReader func(context.Context, *int64, *int64) (io.ReadCloser, error),
) (done bool, err error) {
	read := newFullObjectDiskCacheReader(vector)

	t0 := time.Now()
	LogEvent(ctx, str_disk_cache_setfile_begin)
	defer LogEvent(ctx, str_disk_cache_setfile_end)
	defer func() { metric.FSReadDurationSetCachedData.Observe(time.Since(t0).Seconds()) }()

	// The download outlives ctx once the reader returned in async mode; until then ctx
	// cancels it.
	fillCtx, cancelFill := context.WithCancel(context.WithoutCancel(ctx))
	stopCancelFill := context.AfterFunc(ctx, cancelFill)
	stopCloseFill := context.AfterFunc(s.diskCache.downloadContext, cancelFill)
	defer stopCancelFill()
	diskPath := s.diskCache.pathForFile(file)
	filePath := vector.FilePath
	asyncUpdate := s.asyncUpdate
	started := make(chan *objectDownload, 1)
	setDone := make(chan error, 1)
	go func() {
		setDone <- s.diskCache.setFile(fillCtx, filePath, func(context.Context) (io.ReadCloser, error) {
			// The reader holds the download's file before any byte is fetched, so the
			// bytes stay readable whatever the download does next.
			download := s.diskCache.download(diskPath)
			if download != nil {
				if _, ok := download.acquire(); !ok {
					download = nil
				}
			}
			started <- download
			return getReader(fillCtx, ptrTo[int64](0), nil)
		}, asyncUpdate)
	}()
	var setErr error
	setFinished := false
	waitSet := func() error {
		if !setFinished {
			setErr, setFinished = <-setDone, true
		}
		stopCloseFill()
		cancelFill()
		return setErr
	}

	var download *objectDownload
	select {
	case download = <-started:
	case setErr = <-setDone:
		setFinished = true
		// A download that started and already ended still has the bytes it wrote.
		select {
		case download = <-started:
		default:
		}
	}
	if download == nil {
		if err := waitSet(); err != nil {
			return true, err
		}
		// SetFile may skip an existing file or a busy publication reservation.
		// The caller must fall back without assuming a cache file is readable.
		return false, nil
	}
	defer download.release()

	captured := read.captureDownload(ctx, download)
	if err := ctx.Err(); err != nil {
		cancelFill()
		_ = waitSet()
		return true, err
	}
	if captured && asyncUpdate {
		select {
		case backgroundFills <- struct{}{}:
			stopCancelFill()
			go func() {
				_ = waitSet()
				<-backgroundFills
			}()
			return true, read.fillVector(ctx, s, file)
		default:
		}
	}
	if err := waitSet(); err != nil {
		return true, err
	}
	if !captured {
		if !read.captureDownload(ctx, download) && !download.isComplete() {
			// SetFile did not consume the whole reader. Keep the original read path so
			// the caller still gets data without trusting a partial download.
			return false, nil
		}
	}
	return true, read.fillVector(ctx, s, file)
}

// backgroundFills bounds the whole-object downloads that continue after their reader
// returned.
var backgroundFills = make(chan struct{}, 8)

type fullObjectDiskCacheReader struct {
	reader   io.ReadCloser
	vector   *IOVector
	captures []fullObjectEntryCapture
	offset   int64
	eof      bool
	err      error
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

func (r *fullObjectDiskCacheReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 {
		r.capture(p[:n])
		r.offset += int64(n)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	if errors.Is(err, io.EOF) {
		r.eof = true
	}
	return n, err
}

func (r *fullObjectDiskCacheReader) Close() error {
	return r.reader.Close()
}

func (r *fullObjectDiskCacheReader) capture(chunk []byte) {
	chunkStart := r.offset
	chunkEnd := chunkStart + int64(len(chunk))
	for i := range r.captures {
		capture := &r.captures[i]
		start := max(capture.offset, chunkStart)
		end := chunkEnd
		if capture.size >= 0 {
			end = min(capture.offset+capture.size, chunkEnd)
		}
		if start >= end {
			continue
		}
		_, _ = capture.data.Write(chunk[start-chunkStart : end-chunkStart])
	}
}

// captureDownload reads each capture's range from download once it is written, a capture to the
// end of the object once the whole object is. It returns whether every capture holds its
// range; a capture that cannot complete holds what the download wrote of it.
func (r *fullObjectDiskCacheReader) captureDownload(ctx context.Context, download *objectDownload) bool {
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
		written, ok := download.waitFor(ctx, end, maxIOWaitDuration)
		if ok || download.isComplete() {
			want := written - c.offset
			if c.size >= 0 {
				want = min(want, c.size)
			}
			if want > 0 && !r.readRange(download, c, want) {
				all = false
				continue
			}
			c.read = ok
		}
		all = all && c.read
	}
	return all
}

func (r *fullObjectDiskCacheReader) readRange(download *objectDownload, c *fullObjectEntryCapture, n int64) bool {
	f, ok := download.acquire()
	if !ok {
		return false
	}
	defer download.release()
	c.data.Reset()
	_, err := io.Copy(&c.data, io.NewSectionReader(f, c.offset, n))
	return err == nil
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

func (s *S3FS) Delete(ctx context.Context, filePaths ...string) error {
	ctx, span := trace.Start(ctx, "S3FS.Delete")
	defer span.End()

	keys := make([]string, 0, len(filePaths))
	for _, filePath := range filePaths {
		path, err := ParsePathAtService(filePath, s.name)
		if err != nil {
			return err
		}
		keys = append(keys, s.pathToKey(path.File))
	}

	return errors.Join(
		s.storage.Delete(ctx, keys...),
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
			return s.diskCache.deletePathsAfterStorage(ctx, filePaths)
		}(),
		func() error {
			if s.remoteCache == nil {
				return nil
			}
			return s.remoteCache.DeletePaths(ctx, filePaths)
		}(),
	)
}

var _ ETLFileService = new(S3FS)

func (*S3FS) ETLCompatible() {}

var _ CachingFileService = new(S3FS)

func (s *S3FS) Close(ctx context.Context) {
	closeMemory := func() {
		if s.memCache != nil {
			s.memCache.Close(ctx)
		}
	}
	if s.decodedReads != nil {
		s.decodedReads.close(closeMemory)
	} else {
		closeMemory()
	}
	// Only the memory cache is leased by shared decoders. Join the disk
	// generation on every Close so a caller can retry with a live context.
	if s.diskCache != nil {
		s.diskCache.Close(ctx)
	}
	if closer, ok := s.rawStorage.(interface{ Close(context.Context) error }); ok {
		_ = closer.Close(ctx)
	}
}

func (s *S3FS) FlushCache(ctx context.Context) {
	if s.memCache != nil {
		s.memCache.Flush(ctx)
	}
	if s.diskCache != nil {
		s.diskCache.Flush(ctx)
	}
}

func (s *S3FS) SetAsyncUpdate(b bool) {
	s.asyncUpdate = b
}

func (s *S3FS) Cost() *CostAttr {
	return &CostAttr{
		List: CostHigh,
	}
}
