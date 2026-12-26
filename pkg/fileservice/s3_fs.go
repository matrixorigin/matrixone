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
	"encoding/binary"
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
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// S3FS is a FileService implementation backed by S3
type S3FS struct {
	sqlReadMode     SQLReadMode
	sqlReadProvider string
	name            string
	storage         ObjectStorage
	rawStorage      ObjectStorage
	storageSlots    *objectStorageSemaphore
	keyPrefix       string

	memCache    *MemCache
	diskCache   *DiskCache
	remoteCache *RemoteCache
	asyncUpdate bool

	perfCounterSets []*perfcounter.CounterSet

	ioMerger     *IOMerger
	decodedReads *decodedReadRegistry

	parallelMode ParallelMode
	sparseReads  sparseReadBudget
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
	fs.sparseReads = newSparseReadBudget(backend, args.MaxConnsPerHost, concurrency)
	fs.storageSlots = newObjectStorageSemaphore(fs.storage, concurrency)
	fs.storageSlots.active = &fs.sparseReads.pool.active
	fs.storage = fs.storageSlots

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
			s.diskCache.reads = &s.memCache.reads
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

	// Close waits for this fill. Cancel its storage request (including a
	// wait for a read permit) when the cache stops accepting downloads.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.diskCache.downloadContext, cancel)
	defer stop()
	if err := s.diskCache.setFile(
		ctx, path.File,
		func(ctx context.Context) (io.ReadCloser, error) {
			return s.newReadCloser(ctx, path.File)
		},
		s.asyncUpdate, fscache.ReadVersion{},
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
	var path Path
	stage := "exists"
	defer func() {
		if errors.Is(err, io.EOF) {
			// The unparsed vector path can include credentials in its service arguments.
			logutil.Error("S3FS.Write returned EOF", zap.String("path", path.File),
				zap.String("stage", stage), storageErrorField("error", err))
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
	path, err = ParsePathAtService(vector.FilePath, s.name)
	if err != nil {
		return err
	}
	key := s.pathToKey(path.File)
	// Consume the owner's grant before Exists. A delete-and-rewrite after
	// FileAlreadyExists must not inherit permission to confirm an EOF.
	mode := ordinaryWrite
	if _, ok := s.rawStorage.(*AliyunSDK); ok {
		mode = claimObjectWrite(ctx, path.File)
	}
	if mode == freshOutput {
		ctx = context.WithValue(ctx, aliyunConfirmKey{}, key)
	}
	existsStart := time.Now()
	exists, err := s.storage.Exists(ctx, key)
	metric.FSWriteDurationExists.Observe(time.Since(existsStart).Seconds())
	if err != nil {
		if mode == freshOutput && errors.Is(err, io.EOF) {
			// This is the first write to an exclusively allocated name. Only
			// HEAD has run, so the owner can abort without an outstanding PUT.
			logutil.Warn("fresh object existence check failed before PUT",
				zap.String("path", path.File), storageErrorField("error", err))
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return moerr.NewInternalErrorf(ctx, "existence check for %s returned EOF before PUT", path.File)
		}
		return err
	}
	if exists {
		return moerr.NewFileAlreadyExistsNoCtx(vector.FilePath)
	}

	// Snapshot writes keep the ordinary Exists and unresolved EOF behavior.
	// Only the PUT may use the SDK's lost-reply check.
	if mode == confirmSnapshot {
		ctx = context.WithValue(ctx, aliyunConfirmKey{}, key)
	}
	stage = "write"
	bytesWritten, err = s.write(ctx, vector, mode)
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

func (s *S3FS) write(ctx context.Context, vector IOVector, mode objectWriteMode) (bytesWritten int, err error) {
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
	var source *cacheRead
	if writeDiskCache {
		source = s.diskCache.reads.begin(canonicalCachePath(path.File))
		defer source.release()
	}
	largeAliyunPut := mode != ordinaryWrite && size != nil && *size >= smallObjectThreshold
	replayable := (writeDiskCache || largeAliyunPut) && vector.Policy.Any(ReplayDataForDiskCache) &&
		size != nil && canReplayWriteEntries(vector.Entries)
	replayDiskCache := writeDiskCache && replayable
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
		if largeAliyunPut && replayable {
			reader = &aliyunReplayablePut{Reader: reader, entries: vector.Entries}
		}
		storageStart := time.Now()
		if err := s.storage.Write(ctx, key, reader, size, expire); err != nil {
			if mode == freshOutput && errors.Is(err, io.EOF) {
				// The owner publishes references only after Write succeeds and
				// allocates a new key on retry. Even a late PUT stays unreferenced.
				if ctxErr := ctx.Err(); ctxErr != nil {
					return 0, ctxErr
				}
				return 0, moerr.NewInternalErrorf(ctx, "upload of fresh object %s returned EOF without confirmation", path.File)
			}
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
		if err := s.diskCache.setFile(ctx, vector.FilePath, openReader, s.asyncUpdate, source.version()); err != nil {
			// Object storage has already accepted the write. A failed cache replay
			// cannot turn it into a failed upload.
			logutil.Debug("skip disk cache after upload", zap.Error(err))
		}
		metric.FSWriteDurationDiskCacheSet.Observe(time.Since(diskCacheStart).Seconds())
	}

	return bytesWritten, nil
}

func (s *S3FS) preferMinimalReadOnMiss(ctx context.Context, v *IOVector) bool {
	if s.memCache == nil || s.diskCache == nil || len(v.Entries) != 1 || v.Policy != 0 {
		return false
	}
	// HDFS rejects a seek past EOF before the full-file path can classify the short read.
	if _, isHDFS := s.rawStorage.(*HDFS); isHDFS {
		return false
	}
	e := &v.Entries[0]
	return e.ToCacheData.Decode != nil && !e.hasStreamDestination() &&
		e.Size > 0 && e.Size <= rangeReadSmall && e.Offset >= minExpensiveRangeReadSpan &&
		e.Offset <= math.MaxInt64-e.Size && ctx.Value(smallExtentReadsKey{}) != nil
}

func (s *S3FS) Read(ctx context.Context, vector *IOVector) (err error) {
	var decodeScope *decodedReadScope
	var missPrepared bool
	defer func() {
		if decodeScope != nil {
			decodeScope.finish()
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
		logSlowEvent(ctx, 500*time.Millisecond, slowS3Reads, err)
	}()

	// Defers run in reverse order. Wake merge waiters after the cache updates
	// registered below, but before formatting or writing a slow trace. Async
	// disk finalization remains outside the merge generation.
	var finishMerge func()
	defer func() {
		if finishMerge != nil {
			finishMerge()
		}
	}()

	if len(vector.Entries) == 0 {
		return moerr.NewEmptyVectorNoCtx()
	}
	var source *cacheRead
	defer func() { source.release() }()
	mayReadMemoryCache := vector.Policy&SkipMemoryCacheReads == 0
	mayReadDiskCache := vector.Policy&SkipDiskCacheReads == 0
	readMode := s3ReadDefault
	var openedFullFile bool
	var beforeFullFileRead func(context.Context, *IOEntry, string) error
	vector.downloadDeclined = false
	if vector.prepareFileRead(s.memCache) {
		readMode = s3ReadMinimal
		goto read_s3
	}
	if len(vector.Caches) > 0 {
		source = beginCacheRead(vector, s.memCache, s.diskCache)
	}

	for _, cache := range vector.Caches {

		t0 := time.Now()
		LogEvent(ctx, str_read_vector_Caches_begin)
		// Deferred cache updates must see the final Read error. On failure
		// Data may still contain caller scratch, even for a non-empty entry.
		err = readCache(ctx, cache, vector)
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
			_ = cache.Update(ctx, vector, false)
			LogEvent(ctx, str_update_vector_Caches_end)
			metric.FSReadDurationUpdateVectorCache.Observe(time.Since(t0).Seconds())
		}()
	}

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
	}

	// Range leaders recheck memory after acquiring the merge. Followers
	// that already declined a download must not enter its disk wait again.
	// In both cases, fetch any remaining misses directly.
	if readMode == s3ReadMinimal && (finishMerge != nil || vector.downloadDeclined) {
		goto read_s3
	}

read_disk_cache:
	if source == nil {
		source = beginCacheRead(vector, s.memCache, s.diskCache)
	}
	beforeFullFileRead = nil
	if !missPrepared {
		missPrepared = true
		if s.memCache != nil {
			defer func(read *cacheRead) {
				if err != nil {
					return
				}
				t0 := time.Now()
				LogEvent(ctx, str_update_memory_cache_begin)
				// Admission is optional once the caller has its read result.
				_ = s.memCache.update(ctx, vector, read)
				LogEvent(ctx, str_update_memory_cache_end)
				metric.FSReadDurationUpdateMemoryCache.Observe(time.Since(t0).Seconds())
			}(source)
		}
		scope, fillAttempted, prepareErr := s.prepareSharedDecodeForRead(vector, source)
		if prepareErr != nil {
			return prepareErr
		}
		decodeScope = scope
		if fillAttempted {
			if err := scope.waitForDiskFill(ctx, s.memCache); err != nil {
				return err
			}
			if vector.allDone() {
				return nil
			}
		}
		if scope != nil && scope.checkFullFileFill {
			// The full-file update may publish during DiskCache's path wait.
			// Give the selected range one chance to join before opening the
			// file. Later disk passes keep their existing fallback behavior.
			beforeFullFileRead = func(ctx context.Context, entry *IOEntry, diskPath string) error {
				if entry != &vector.Entries[scope.index] || !s.diskCache.hasFullFileOrDownload(ctx, diskPath) {
					return nil
				}
				attempted, err := scope.acquireDiskFill(s.memCache)
				if err != nil {
					return err
				}
				if attempted {
					return scope.waitForDiskFill(ctx, s.memCache)
				}
				return nil
			}
		}
	}
	if s.diskCache != nil {

		var opened bool
		opened, err = s.readDiskCache(ctx, vector, readMode == s3ReadAfterSkippedFill, beforeFullFileRead)
		openedFullFile = openedFullFile || opened
		if err != nil {
			decodeScope.finishDiskFill()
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
				decodeScope.finishDiskFill()
				return err
			}
			if decodeScope.closedDuringDecode {
				decodeScope.finishDiskFill()
				return sharedDecodeClosed()
			}
		}

		if readMode == s3ReadAfterSkippedFill {
			goto read_s3
		}

		// try to cache IOEntry if not caching the full file
		if vector.Policy.CacheIOEntry() {
			defer func(read *cacheRead) {
				if err != nil {
					return
				}
				t0 := time.Now()
				LogEvent(ctx, str_update_disk_cache_Caches_begin)
				_ = s.diskCache.updateAfterRead(ctx, vector, s.asyncUpdate, read.version())
				LogEvent(ctx, str_update_disk_cache_Caches_end)
				metric.FSReadDurationUpdateDiskCache.Observe(time.Since(t0).Seconds())
			}(source)
		}
		decodeScope.finishDiskFill()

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

	// Keep cache hits and decoded memory admission, but don't start or join
	// a whole-file fill for a small cold extent on a locking read.
	if readMode == s3ReadDefault && s.preferMinimalReadOnMiss(ctx, vector) {
		readMode = s3ReadMinimal
	}
	if readMode == s3ReadMinimal {
		goto read_s3
	}
	if vector.downloadDeclined {
		readMode = s3ReadMinimal
	}

merge_read:
	if mayReadMemoryCache || mayReadDiskCache {
		var mergeKey IOMergeKey
		if readMode == s3ReadMinimal {
			var ok bool
			mergeKey, ok = s.fallbackRangeMergeKey(vector)
			if !ok {
				goto read_s3
			}
		} else {
			mergeKey = s.readMergeKey(vector)
		}
		if mergeKey.FullObject && !mergeKey.CacheFill {
			// No full-object fill was scheduled. Let stream destinations progress
			// without waiting for an unrelated reader.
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
			if readMode == s3ReadMinimal {
				// A previous range leader may have published between our
				// initial memory miss and acquiring this generation.
				goto read_memory_cache
			}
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
				batch := planReadBatch(vector.Entries, true)
				logicalBytes, expensive := batch.expensiveSpan()
				if mergeKey.CacheFill && expensive {
					LogEvent(ctx, str_ioMerger_Merge_wait_expensive_range,
						logicalBytes, *batch.end-*batch.start)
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
						readMode = s3ReadMinimal
					}
					if mayReadMemoryCache {
						goto read_memory_cache
					}
					goto read_disk_cache
				}
				// The full-object generation is still busy. Join at most one
				// exact range generation, as for a declined download.
				readMode = s3ReadMinimal
				goto merge_read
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
		if !entry.done && !entry.readAtMost {
			s3ReadBytes += entry.Size
		}
	}
	s3ReadStart := time.Now()
	err = s.read(ctx, vector, readMode == s3ReadDefault, source)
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

func (s *S3FS) ReadCache(ctx context.Context, vector *IOVector) error {
	return readCacheOnly(ctx, vector, s.memCache)
}

type s3ReadMode uint8

const (
	s3ReadDefault s3ReadMode = iota
	s3ReadMinimal
	s3ReadAfterSkippedFill
)
const errFullObjectFillSkipped = errorStr("full-object fill did not supply requested entries")

const (
	maxReadBufferPrealloc = int64(16 << 20)
	// Up to one ordinary I/O buffer, avoid a separate prefix copy.
	smallReadBuffer = 32 << 10
	// Limit the size hint relative to bytes actually received on large reads.
	maxS3ReadAheadFactor = 4
)

// Limit in-flight preallocation across clients. Completed buffers belong
// to the caller, and ordinary incremental reads do not need a reservation.
var s3ReadPreallocBudget = semaphore.NewWeighted(64 << 20)

func readS3Content(src io.Reader, expected int64, budget *semaphore.Weighted) ([]byte, error) {
	if expected < bytes.MinRead || expected > maxReadBufferPrealloc {
		return io.ReadAll(src)
	}
	// Leave space for ReadFrom's EOF probe. Never wait for memory while
	// holding a storage connection or stage a prefix on the fallback path.
	size := expected + bytes.MinRead

	// Small ranges do not need a prefix probe. Avoid an extra copy for this
	// common case while retaining the same nonblocking budget fallback.
	if expected <= smallReadBuffer {
		if !budget.TryAcquire(size) {
			return io.ReadAll(src)
		}
		defer budget.Release(size)
		buf := bytes.NewBuffer(make([]byte, 0, int(size)))
		_, err := buf.ReadFrom(src)
		return buf.Bytes(), err
	}

	// Let ReadAll grow with the response until enough of the body has
	// arrived to justify the hint. A denied reservation keeps the same reader and
	// continues incrementally, so the already-read prefix is never replayed.
	remaining := (expected + maxS3ReadAheadFactor - 1) / maxS3ReadAheadFactor
	var reserved bool
	prefix, err := io.ReadAll(readerFunc(func(p []byte) (int, error) {
		n, err := src.Read(p)
		if err != nil || remaining <= 0 {
			return n, err
		}
		remaining -= int64(n)
		if remaining <= 0 && budget.TryAcquire(size) {
			reserved = true
			// Stop ReadAll at this chunk boundary and resume on body below.
			return n, io.EOF
		}
		return n, err
	}))
	if !reserved {
		return prefix, err
	}
	defer budget.Release(size)
	buf := bytes.NewBuffer(make([]byte, 0, int(size)))
	buf.Write(prefix)
	_, err = buf.ReadFrom(src)
	return buf.Bytes(), err
}

// One record per physical read. The transport reports whether this response
// occupied the last HTTP/1 connection, independently of storage permits.
type s3ReadStats struct {
	bytes    atomic.Int64
	httpFull atomic.Bool
}

// Keep the counter and close bookkeeping in a single reader, without
// allocating a close callback for each GET.
type s3ReadCloser struct {
	countingReader
	closer        io.Closer
	ctx           context.Context
	accountActual bool
}

func (r *s3ReadCloser) Close() error {
	LogEvent(r.ctx, str_reader_close)
	bytesRead := r.C.Load()
	metric.S3ReadIOBytesHistogram.Observe(float64(bytesRead))
	if r.accountActual {
		perfcounter.Update(r.ctx, func(counter *perfcounter.CounterSet) {
			counter.FileService.S3ReadSize.Add(bytesRead)
		})
	}
	return r.closer.Close()
}

func (s *S3FS) read(ctx context.Context, vector *IOVector, allowFullFile bool, source *cacheRead) (err error) {
	if vector.allDone() {
		return nil
	}

	path, err := ParsePathAtService(vector.FilePath, s.name)
	if err != nil {
		return err
	}

	// Return the transport pressure observed by this GET to direct readers.
	getReader := func(ctx context.Context, min *int64, max *int64, accountActual bool) (io.ReadCloser, bool, error) {
		LogEvent(ctx, str_get_reader_begin)
		t0 := time.Now()
		defer func() {
			LogEvent(ctx, str_get_reader_end)
			metric.FSReadDurationGetReader.Observe(time.Since(t0).Seconds())
		}()
		stats := new(s3ReadStats)
		ctx, spanR := trace.Start(ctx, "S3FS.read.getReader")
		defer spanR.End()
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		key := s.pathToKey(path.File)
		reads := perfcounter.ScanReads(ctx)
		started := reads.Start()
		r, err := s.storage.Read(context.WithValue(ctx, httpTraceKey{}, stats), key, min, max)
		reads.End(perfcounter.S3ReadNS, started)
		if err != nil {
			return nil, false, err
		}
		return &s3ReadCloser{
			countingReader: countingReader{R: r, C: &stats.bytes, reads: reads},
			closer:         r, ctx: ctx, accountActual: accountActual,
		}, stats.httpFull.Load(), nil
	}

	if allowFullFile && s.willCacheFullObject(vector) {
		done, err := s.readFullObjectToDiskCacheStreaming(ctx, vector, path.File,
			func(ctx context.Context, min, max *int64) (io.ReadCloser, error) {
				r, _, err := getReader(ctx, min, max, false)
				return r, err
			})
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		return errFullObjectFillSkipped
	}
	for entries := vector.Entries; len(entries) > 0; {
		batch := planReadBatch(entries, true)
		var cachePrefix *cacheRead
		if allowFullFile && s.diskCache != nil && vector.Policy.CacheFullFile() && !vector.Policy.Any(SkipDiskCache) &&
			batch.probeEOF && len(batch.entries) == len(vector.Entries) {
			cachePrefix = source
		}
		if err := s.readBatch(ctx, path.File, batch, len(batch.entries) < len(entries), getReader, cachePrefix); err != nil {
			return err
		}
		entries = entries[len(batch.entries):]
	}
	return nil
}

func (s *S3FS) readBatch(ctx context.Context, file string, batch readBatch, moreBatches bool,
	getReader func(context.Context, *int64, *int64, bool) (io.ReadCloser, bool, error), cachePrefix *cacheRead,
) error {
	entries, min, max := batch.entries, batch.start, batch.end
	plan := batch.sparsePlan()

	bufferedOnly := !batch.hasWriters
	for i := range batch.entries {
		entry := &batch.entries[i]
		if !entry.done && entry.hasStreamDestination() {
			bufferedOnly = false
			break
		}
	}

	// Only a bounded, private batch can be replayed before any callback runs.
	var watchBody bool
	switch s.rawStorage.(type) {
	case *QCloudSDK, *AwsSDKv2, *MinioSDK, *AliyunSDK:
		watchBody = bufferedOnly && max != nil
	}

	var contentBytes []byte
	load := func(readCtx context.Context, start, end *int64, window []s3ReadSpan, content *[]byte) error {
		t0 := time.Now()
		var bytesRead int64
		LogEvent(readCtx, str_get_content_begin)
		defer func() {
			LogEvent(readCtx, str_get_content_end, bytesRead)
			metric.FSReadDurationGetContent.Observe(time.Since(t0).Seconds())
		}()
		readCtx, spanC := trace.Start(readCtx, "S3FS.read.getContent")
		defer spanC.End()
		fetchEnd := end
		if cachePrefix != nil {
			// One lookahead byte distinguishes a complete small object from a prefix.
			fetchEnd = ptrTo(*end + 1)
		}
		var cancel context.CancelCauseFunc
		if watchBody {
			readCtx, cancel = context.WithCancelCause(readCtx)
			defer cancel(nil)
		}
		reader, _, err := getReader(readCtx, start, fetchEnd, false)
		if err != nil {
			if *start >= 0 && (fetchEnd == nil || *start < *fetchEnd) && isHTTPRangeNotSatisfiable(err) {
				return nil // sliceExtent classifies EOF for each logical entry.
			}
			return err
		}
		var src io.Reader = reader
		if watchBody {
			// Start after admission and headers, and cover the SDK's drain on Close.
			var timer *time.Timer
			src, timer = watchBufferedRead(reader, cancel)
			defer timer.Stop()
		}
		defer reader.Close()
		tStart := time.Now()
		LogEvent(readCtx, str_io_readall_begin)
		if len(window) > 1 {
			err = readSparseWindow(readCtx, src, window, file)
			if err == nil {
				bytesRead = *end - *start
			}
		} else {
			if cachePrefix != nil {
				src = io.LimitReader(src, *fetchEnd)
			}
			var expected int64
			if start != nil && fetchEnd != nil && *start >= 0 && *fetchEnd > *start {
				expected = *fetchEnd - *start
			}
			*content, err = readS3Content(src, expected, s3ReadPreallocBudget)
			bytesRead = int64(len(*content))
		}
		LogEvent(readCtx, str_io_readall_end, bytesRead)
		metric.FSReadDurationIOReadAll.Observe(time.Since(tStart).Seconds())
		if watchBody && readCtx.Err() != nil && context.Cause(readCtx) == errBufferedReadStalled &&
			(err == nil || errors.Is(err, context.Canceled)) {
			return errBufferedReadStalled
		}
		if err == nil && end != nil && s.diskCache != nil {
			// Only completed buffered reads measure storage latency.
			s.diskCache.downloads.rangeCost.observe(bytesRead, time.Since(t0))
		}
		if err == nil && cachePrefix != nil && int64(len(*content)) == *end {
			// Publish the complete source before callbacks can modify its bytes.
			return s.diskCache.setFile(readCtx, file, func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(*content)), nil
			}, s.asyncUpdate, cachePrefix.version())
		}
		return err
	}

	prefetchedSparseWindows := false
	getData := func(entry *IOEntry, span *s3ReadSpan, window []s3ReadSpan) ([]byte, error) {
		LogEvent(ctx, str_get_data_begin)
		started := time.Now()
		defer func() {
			LogEvent(ctx, str_get_data_end)
			metric.FSReadDurationGetEntryData.Observe(time.Since(started).Seconds())
		}()
		start, end, content, dataOffset := min, max, &contentBytes, *min
		if span != nil {
			start, end = &window[0].start, &window[len(window)-1].end
			content, dataOffset = &span.data, span.start
		}
		if *content == nil && !(prefetchedSparseWindows && span != nil) {
			if err := retryStalledRead(ctx, func() error {
				*content = nil // A retry can return 416 without writing any bytes.
				return load(ctx, start, end, window, content)
			}); err != nil {
				return nil, err
			}
		}
		return entry.sliceExtent(*content, dataOffset, file)
	}
	if bufferedOnly && len(plan.cuts) > 0 {
		// Even when the pool is busy, finish the entire batch before callbacks.
		// A stalled window must never mix bytes from different attempts.
		if err := retryStalledRead(ctx, func() error {
			// Retry all windows together. A previous attempt may have filled
			// some of them before another stalled.
			for i := range plan.spans {
				plan.spans[i].data = nil
			}
			// Recheck headroom on retry. Return the reservation only after
			// all readers from this attempt have closed.
			windows := len(plan.cuts) + 1
			var group *errgroup.Group
			readCtx := ctx
			if s.sparseReads.tryReserve(windows) {
				defer s.sparseReads.release(windows)
				group, readCtx = errgroup.WithContext(ctx)
			}
			start := 0
			for i := 0; i <= len(plan.cuts); i++ {
				end := len(plan.spans)
				if i < len(plan.cuts) {
					end = plan.cuts[i]
				}
				window := plan.spans[start:end]
				read := func() error {
					return load(readCtx, &window[0].start, &window[len(window)-1].end, window, &window[0].data)
				}
				if group != nil {
					group.Go(read)
				} else if err := read(); err != nil {
					return err
				}
				start = end
			}
			if group != nil {
				return group.Wait()
			}
			return nil
		}); err != nil {
			return err
		}
		prefetchedSparseWindows = true
	}

	// Only look ahead under pressure. A later entry can reuse the current
	// buffer or a loaded sparse span without opening another response.
	needsGET := func(rest []IOEntry) bool {
		for i := range rest {
			e := &rest[i]
			if e.done {
				continue
			}
			if span, _ := plan.forEntry(e); span != nil {
				if span.data == nil {
					return true
				}
			} else if contentBytes == nil || !e.within(*min, max) {
				return true
			}
		}
		return false
	}

	numNotDoneEntries := 0
	defer func() {
		metric.FSReadS3Counter.Add(float64(numNotDoneEntries))
	}()
	for i := range entries {
		entry := &entries[i]
		if entry.done {
			continue
		}
		numNotDoneEntries++
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Size == 0 {
			return moerr.NewEmptyRangeNoCtx(file)
		}
		span, window := plan.forEntry(entry)
		if entry.streamsDirectly(len(entries)) && span == nil && (contentBytes == nil || !entry.within(*min, max)) {
			var end *int64
			if entry.Size > 0 && entry.Offset <= math.MaxInt64-entry.Size {
				end = ptrTo(entry.Offset + entry.Size)
			}
			start := entry.Offset
			reader, httpFull, err := getReader(ctx, &start, end, entry.readAtMost)
			if err != nil {
				if start >= 0 && (end == nil || start < *end) && isHTTPRangeNotSatisfiable(err) {
					if entry.readAtMost {
						if err := ctx.Err(); err != nil {
							return err
						}
						entry.setReadCloser(ctx, io.NopCloser(bytes.NewReader(nil)), s)
						continue
					}
					_, err = entry.sliceExtent(nil, start, file)
				}
				return err
			}
			if entry.WriterForRead != nil {
				t0 := time.Now()
				LogEvent(ctx, str_io_copybuffer_begin)
				err = entry.readToWriter(ctx, reader, s, file)
				_ = reader.Close()
				LogEvent(ctx, str_io_copybuffer_end)
				metric.FSReadDurationWriteToWriter.Observe(time.Since(t0).Seconds())
				if err != nil {
					return err
				}
			} else {
				// Until the vector returns, an unread response can hold both
				// a storage permit and the HTTP connection needed by the next GET.
				if (httpFull || s.storageSlots.full()) && (moreBatches || needsGET(entries[i+1:])) {
					reader, err = replayS3Stream(ctx, reader, entry.Size)
					if err != nil {
						return err
					}
				}
				raw := entry.setReadCloser(ctx, reader, s)
				runtime.SetFinalizer(raw, func(r *extentReadCloser) { _ = r.Close() })
			}
			continue
		}

		data, err := getData(entry, span, window)
		if err != nil {
			return err
		}
		if err := entry.readFromBytes(ctx, data, s); err != nil {
			return err
		}
	}

	return nil
}

// Keep the opened version of the object while returning its storage permit.
// As for dual-output reads, large and unbounded streams use a scratch file.
func replayS3Stream(ctx context.Context, src io.ReadCloser, size int64) (io.ReadCloser, error) {
	dst, replay, err := newExtentReplay(size)
	if err != nil {
		_ = src.Close()
		return nil, err
	}
	var input io.Reader = readerFunc(func(p []byte) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return src.Read(p)
	})
	if size >= 0 {
		input = io.LimitReader(input, size)
	}
	_, err = io.Copy(dst, input)
	if err = cmp.Or(err, src.Close(), ctx.Err()); err != nil {
		_ = replay.Close()
		return nil, err
	}
	return replay, nil
}

func (s *S3FS) readMergeKey(vector *IOVector) IOMergeKey {
	key := vector.ioMergeKey()
	if key.FullObject {
		key.CacheFill = s.willCacheFullObject(vector)
	}
	return key
}

// A range fallback cannot promise a separate disk file while the whole
// object is being filled. Merge only if a memory hit can deliver every
// missing output to a follower.
func (s *S3FS) fallbackRangeMergeKey(vector *IOVector) (IOMergeKey, bool) {
	if s.memCache == nil || s.memCache.closed.Load() || vector.Policy.Any(SkipMemoryCache) {
		return IOMergeKey{}, false
	}
	key := IOMergeKey{Path: vector.FilePath, Policy: vector.Policy, CacheFill: true, Offset: math.MaxInt64}
	capacity := s.memCache.cache.Capacity()
	var total int64
	layout := make([]byte, 0, 64)
	for i := range vector.Entries {
		e := &vector.Entries[i]
		if e.done {
			continue
		}
		k, ok := vector.cacheKey("", i, false)
		if !ok || e.readAtMost || e.Offset < 0 || e.Size <= 0 || e.Offset > math.MaxInt64-e.Size {
			return IOMergeKey{}, false
		}
		size := e.CachedDataSize
		if size == 0 {
			size = e.Size
		}
		if size < 0 || size > capacity-total {
			return IOMergeKey{}, false
		}
		total += size
		key.Offset = min(key.Offset, e.Offset)
		key.End = max(key.End, e.Offset+e.Size)
		// Length-prefix the bounded format so even binary names are unambiguous.
		layout = binary.AppendUvarint(layout, uint64(e.Offset))
		layout = binary.AppendUvarint(layout, uint64(e.Size))
		layout = binary.AppendUvarint(layout, uint64(len(k.Representation)))
		layout = append(layout, k.Representation...)
	}
	if total == 0 || vector.Policy.Any(MemoryCacheNoEvict) && s.memCache.cannotReserveWithoutEviction(total) {
		return IOMergeKey{}, false
	}
	key.rangeLayout = string(layout)
	return key, true
}

func (s *S3FS) willCacheFullObject(vector *IOVector) bool {
	if s.diskCache == nil || !vector.Policy.CacheFullFile() || vector.Policy.Any(SkipDiskCache) {
		return false
	}
	pending := false
	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.done {
			continue
		}
		if entry.Size == 0 || entry.hasStreamDestination() {
			return false
		}
		pending = true
	}
	return pending
}

func (s *S3FS) readFullObjectToDiskCacheStreaming(
	ctx context.Context,
	vector *IOVector,
	file string,
	getReader func(context.Context, *int64, *int64) (io.ReadCloser, error),
) (done bool, err error) {
	stream := newFullObjectDiskCacheReader(vector)
	filePath, asyncUpdate := vector.FilePath, s.asyncUpdate

	t0 := time.Now()
	LogEvent(ctx, str_disk_cache_setfile_begin)
	defer LogEvent(ctx, str_disk_cache_setfile_end)
	defer func() { metric.FSReadDurationSetCachedData.Observe(time.Since(t0).Seconds()) }()

	// The initiating read captures its ranges directly from storage, including
	// when the staging budget refuses a cache fill. Other reads can join the
	// bytes already staged in the disk cache.
	fillCtx, cancelFill := context.WithCancel(context.WithoutCancel(ctx))
	// The fill may outlive this read. Only charge transport completed before
	// handoff, never the background tail or concurrent foreground decode.
	parent := perfcounter.ScanReads(ctx)
	var transport *perfcounter.ScanReadStats
	if parent != nil && asyncUpdate {
		fillCtx, transport = perfcounter.WithScanReadStats(fillCtx)
	}
	accountFill := func() {
		if transport != nil {
			parent.Add(perfcounter.S3ReadNS, transport.Load(perfcounter.S3ReadNS))
		}
	}
	stopRequest := context.AfterFunc(ctx, cancelFill)
	defer stopRequest()
	stopClose := context.AfterFunc(s.diskCache.downloadContext, cancelFill)
	setDone := make(chan error, 1)
	go func() {
		defer stopClose()
		defer cancelFill()
		setDone <- s.diskCache.setFile(fillCtx, filePath, func(context.Context) (io.ReadCloser, error) {
			reader, err := getReader(fillCtx, ptrTo[int64](0), nil)
			if err != nil {
				return nil, err
			}
			stream.reader = reader
			return stream, nil
		}, asyncUpdate, fscache.ReadVersion{})
	}()

	select {
	case <-stream.ready:
		if asyncUpdate && ctx.Err() == nil {
			select {
			case backgroundFills <- struct{}{}:
				stopRequest()
				go func() {
					<-setDone
					<-backgroundFills
				}()
				accountFill()
				return true, stream.fillVector(ctx, s, file)
			default:
			}
		}
		err = <-setDone
	case <-ctx.Done():
		cancelFill()
		<-setDone
		accountFill()
		return true, ctx.Err()
	case err = <-setDone:
	}
	accountFill()
	if err := ctx.Err(); err != nil {
		return true, err
	}
	// A later background fill failure does not invalidate a clean requested prefix.
	if asyncUpdate && stream.complete {
		return true, stream.fillVector(ctx, s, file)
	}
	if err != nil {
		return true, err
	}
	if !stream.eof {
		// SetFile may skip a busy path or an already published file.
		return false, nil
	}
	return true, stream.fillVector(ctx, s, file)
}

// backgroundFills bounds downloads continuing after the initiating read returns.
var backgroundFills = make(chan struct{}, 8)

type fullObjectDiskCacheReader struct {
	reader   io.ReadCloser
	ready    chan struct{}
	complete bool
	end      int64
	vector   *IOVector
	captures []fullObjectEntryCapture
	offset   int64
	eof      bool
}

type fullObjectEntryCapture struct {
	index  int
	offset int64
	size   int64
	data   bytes.Buffer
}

func newFullObjectDiskCacheReader(vector *IOVector) *fullObjectDiskCacheReader {
	ret := &fullObjectDiskCacheReader{
		vector: vector,
		ready:  make(chan struct{}),
	}
	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.done {
			continue
		}
		if entry.Size < 0 || entry.Offset > math.MaxInt64-entry.Size {
			ret.end = -1
		} else if ret.end >= 0 {
			ret.end = max(ret.end, entry.Offset+entry.Size)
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
	if err != nil {
		if !errors.Is(err, io.EOF) {
			// Do not expose the failing chunk to the initiator or a staged reader.
			return 0, err
		}
		r.eof = true
	}
	if n > 0 && !r.complete {
		r.capture(p[:n])
		r.offset += int64(n)
		if r.end >= 0 && r.offset >= r.end {
			r.complete = true
			close(r.ready)
		}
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
		}

		keepRaw := entry.Data != nil
		if err := entry.readFromBytes(ctx, data, allocator); err != nil {
			return err
		}
		if !keepRaw && entry.CachedData != nil {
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

	err := s.storage.Delete(ctx, keys...)
	return invalidateFileCaches(ctx, filePaths, s.diskCache, s.memCache, err)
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
	// HDFS Open cannot observe the request context. Interrupt the backend
	// before waiting for cache fills that may be blocked in it.
	if closer, ok := s.rawStorage.(interface{ Close(context.Context) error }); ok {
		_ = closer.Close(ctx)
	}
	// Only the memory cache is leased by shared decoders. Join the disk
	// generation on every Close so a caller can retry with a live context.
	if s.diskCache != nil {
		s.diskCache.Close(ctx)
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
