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
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/lrucache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

type DiskCache struct {
	reads                *cacheReads
	downloads            diskCacheDownloads
	downloadMaxExtraWait time.Duration
	downloadContext      context.Context
	cancelDownloads      context.CancelFunc

	path               string
	generation         *diskCacheGeneration
	closed             atomic.Bool
	cacheDataAllocator CacheDataAllocator
	perfCounterSets    []*perfcounter.CounterSet

	updatingPaths struct {
		*sync.Cond
		m                  map[string]*diskCachePathUpdate
		readGenerations    map[string]diskCachePathReadGeneration
		nextReadGeneration uint64
		retired            map[string]*byte // failed unlinks and failed range-directory listings
		sourceMutated      bool
		sourceMutations    int
	}
	retiredPaths atomic.Int32 // count, or -1 to bypass this cache generation on overflow

	cache        *lrucache.Cache[string, struct{}]
	capacityFunc fscache.CapacityFunc
	directoryMu  sync.RWMutex

	async         diskCacheAsyncState
	writeFailures diskCacheWriteFailureState
	fileSync      func(*os.File) error
	removeFile    func(string) error // invalidation unlink
	load          struct {
		cancel context.CancelFunc
		done   chan struct{}
	}
	// beforeLoadDirectoryCleanup and beforeCacheTempFileCreate are test-only
	// phase barriers. Production instances leave them nil.
	beforeLoadDirectoryCleanup func(path string)
	beforeCacheTempFileCreate  func()
	// beforeFilePublication is a test-only phase barrier. Production instances
	// leave it nil, so the publication hot path pays only one predictable branch.
	beforeFilePublication func()
	beforeEvictionStart   func(path string)
}

// Keep this type non-zero-sized: pointers to distinct zero-sized allocations
// are not required to have distinct addresses in Go, but the path owner uses
// pointer identity as its generation token.
type diskCachePathUpdate struct {
	_               byte
	evictionPending bool
	deleting        bool
	deletion        *diskCachePathDeletion
}

type diskCachePathDeletion struct {
	done chan struct{}
	err  error // visible after done closes
}

// readGenerations contains only the current generation while at least one Read
// owns an open file for the path. Path mutation removes it before changing the
// pathname; stale readers retain only the scalar id and cannot re-index it.
type diskCachePathReadGeneration struct {
	id      uint64
	readers int
}

type openedDiskCacheFile struct {
	file       *os.File
	generation uint64
}

// NewDiskCache opens a caller-owned scratch directory. FileServices use
// newFileServiceDiskCache to enforce safe reuse across service restarts.
func NewDiskCache(
	ctx context.Context,
	path string,
	capacity fscache.CapacityFunc,
	perfCounterSets []*perfcounter.CounterSet,
	asyncLoad bool,
	cacheDataAllocator CacheDataAllocator,
	name string,
) (ret *DiskCache, err error) {
	return newDiskCacheWithDownloadWait(ctx, path, capacity, perfCounterSets, asyncLoad,
		cacheDataAllocator, name, DefaultDiskDownloadMaxExtraWait, nil)
}

func newDiskCacheWithDownloadWait(
	ctx context.Context,
	path string,
	capacity fscache.CapacityFunc,
	perfCounterSets []*perfcounter.CounterSet,
	asyncLoad bool,
	cacheDataAllocator CacheDataAllocator,
	name string,
	maxExtraWait time.Duration,
	generation *diskCacheGeneration,
) (ret *DiskCache, err error) {
	err = os.MkdirAll(path, 0755)
	if err != nil {
		return nil, err
	}

	if cacheDataAllocator == nil {
		cacheDataAllocator = DefaultCacheDataAllocator()
	}

	inuseBytes, capacityBytes := metric.GetFsCacheBytesGauge(name, "disk")
	capacityBytes.Set(float64(capacity()))

	capacityFunc := func() int64 {
		// read from global size hint
		if n := GlobalDiskCacheSizeHint.Load(); n > 0 {
			return n
		}
		// fallback
		return capacity()
	}

	var cache *lrucache.Cache[string, struct{}]
	ret = &DiskCache{
		reads: new(cacheReads),
		downloads: diskCacheDownloads{
			rate:      downloadRateModel{bytesPerS: 100 << 20},
			rangeCost: rangeReadCostModel{latency: 0.02, bytesPerS: 100 << 20},
		},
		path:               path,
		generation:         generation,
		cacheDataAllocator: cacheDataAllocator,
		perfCounterSets:    perfCounterSets,
		fileSync:           func(file *os.File) error { return file.Sync() },
		removeFile:         os.Remove,

		capacityFunc:         capacityFunc,
		downloadMaxExtraWait: maxExtraWait,
	}
	cache = lrucache.NewWithPrepareEvict(

		capacityFunc,

		func(_ context.Context, _ string, _ struct{}, size int64, _ uint64) { // postSet
			inuseBytes.Add(float64(size))
			capacityBytes.Set(float64(capacityFunc()))
		},

		nil,
		func(path string, _ struct{}, _ int64, _ uint64) func() {
			if ret.beforeEvictionStart != nil {
				ret.beforeEvictionStart(path)
			}
			doneUpdate, ok := ret.startEviction(path)
			if !ok {
				return nil
			}
			return func() {
				defer func() {
					if err := doneUpdate(); err != nil {
						logutil.Error("finish disk cache eviction",
							zap.Any("error", err),
						)
					}
				}()
				if err := ret.removeEvictedFile(path); err != nil {
					logutil.Error("delete disk cache file",
						zap.Any("error", err),
					)
				}
			}
		},
		func(_ context.Context, _ string, _ struct{}, size int64, _ uint64) {
			inuseBytes.Add(float64(-size))
			capacityBytes.Set(float64(capacityFunc()))
		},
	)
	ret.cache = cache
	ret.downloadContext, ret.cancelDownloads = context.WithCancel(context.Background())
	ret.updatingPaths.Cond = sync.NewCond(new(sync.Mutex))
	ret.updatingPaths.m = make(map[string]*diskCachePathUpdate)
	ret.updatingPaths.readGenerations = make(map[string]diskCachePathReadGeneration)
	ret.initAsyncUpdates()
	ret.initWriteFailureState()
	loadCtx, loadCancel := context.WithCancel(ctx)
	ret.load.cancel = loadCancel
	ret.load.done = make(chan struct{})
	runLoad := func() {
		defer func() {
			loadCancel()
			close(ret.load.done)
		}()
		ret.loadCache(loadCtx)
		if generation != nil {
			generation.removeDiscarded()
		}
	}

	if asyncLoad {
		go runLoad()
	} else {
		runLoad()
	}

	if name != "" {
		allDiskCaches.Store(ret, name)
	}

	return ret, nil
}

func (d *DiskCache) loadCache(ctx context.Context) {
	t0 := time.Now()

	works := make(chan string)
	numWorkers := runtime.NumCPU()
	wg := new(sync.WaitGroup)
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case path, ok := <-works:
					if !ok {
						return
					}
					done, owned := d.tryStartUpdateWithCleanup(path, nil)
					if !owned {
						continue
					}
					if info, err := os.Stat(path); err == nil {
						d.cache.SetOldest(ctx, path, struct{}{}, fileSize(info))
					}
					_ = done()
				}
			}
		}()
	}

	var numFiles, numCacheFiles, numTempFiles, numDeleted int

	_ = filepath.WalkDir(d.path, func(path string, entry os.DirEntry, err error) error {
		if ctx.Err() != nil {
			return fs.SkipAll
		}
		numFiles++
		if err != nil {
			return nil //ignore
		}

		if entry.IsDir() {
			if path != d.path {
				if d.beforeLoadDirectoryCleanup != nil {
					d.beforeLoadDirectoryCleanup(path)
				}
				d.removeEmptyDirectory(path)
			}
			return nil

		} else {
			// plain files
			rel, _ := filepath.Rel(d.path, path)
			knownLayout := strings.HasPrefix(rel, "full") || strings.HasPrefix(rel, "ranges"+string(filepath.Separator))
			if !knownLayout || !strings.HasSuffix(entry.Name(), cacheFileSuffix) {
				// not cache file
				if strings.HasSuffix(entry.Name(), cacheFileTempSuffix) {
					numTempFiles++
					// temp file
					info, err := entry.Info()
					if err == nil && time.Since(info.ModTime()) > time.Hour*8 {
						// old temp file
						_ = os.Remove(path)
						numDeleted++
					}
				} else {
					// unknown file
					_ = os.Remove(path)
					numDeleted++
				}
				return nil
			}
		}

		numCacheFiles++
		select {
		case works <- path:
		case <-ctx.Done():
			return fs.SkipAll
		}

		return nil
	})

	close(works)
	wg.Wait()

	logutil.Info("disk cache info loaded",
		zap.Any("all files", numFiles),
		zap.Any("cache files", numCacheFiles),
		zap.Any("temp files", numTempFiles),
		zap.Any("deleted files", numDeleted),
		zap.Any("time", time.Since(t0)),
	)
	if ctx.Err() != nil {
		return
	}

	done := make(chan int64, 1)
	d.cache.Evict(ctx, done, 0)
	target := <-done
	logutil.Info("disk cache evict done",
		zap.Any("target", target),
	)

}

var _ IOVectorCache = new(DiskCache)

func (d *DiskCache) Read(
	ctx context.Context,
	vector *IOVector,
) error {
	_, err := d.read(ctx, vector, false, nil)
	return err
}

func (d *DiskCache) read(
	ctx context.Context,
	vector *IOVector,
	fullFileOnly bool,
	beforeFullFileRead func(context.Context, *IOEntry, string) error,
) (
	openedFullFile bool,
	err error,
) {

	if vector.Policy.Any(SkipDiskCacheReads) {
		return false, nil
	}
	if d.closed.Load() || d.retiredPaths.Load() < 0 {
		return false, ctx.Err()
	}

	var numHit, numRead, numError int64
	defer func() {
		LogEvent(ctx, str_update_metrics_begin)

		metric.FSReadHitDiskCounter.Add(float64(numHit))
		metric.FSReadReadDiskCounter.Add(float64(numRead))
		if numError > 0 {
			metric.FSDiskCacheErrorCounter.Add(float64(numError))
		}
		perfcounter.Update(ctx, func(c *perfcounter.CounterSet) {
			c.FileService.Cache.Read.Add(numRead)
			c.FileService.Cache.Hit.Add(numHit)
			c.FileService.Cache.Disk.Read.Add(numRead)
			c.FileService.Cache.Disk.Hit.Add(numHit)
		}, d.perfCounterSets...)

		LogEvent(ctx, str_update_metrics_end)
	}()

	path, err := parseCachePath(vector.FilePath)
	if err != nil {
		return false, err
	}

	openedFiles := make(map[string]openedDiskCacheFile)
	// All path waits in one Read share a single budget. Start it lazily on the
	// first contended path so uncontended reads do not pay for a timer.
	var waitDeadline time.Time
	defer func() {
		LogEvent(ctx, str_close_disk_files_begin)
		for diskPath, opened := range openedFiles {
			_ = opened.file.Close()
			d.finishPathRead(diskPath, opened.generation)
		}
		LogEvent(ctx, str_close_disk_files_end)
	}()
	openPath := func(diskPath string, timeout time.Duration, fullFileEntry *IOEntry) (opened openedDiskCacheFile, newlyOpened bool, prepareErr error) {
		opened, alreadyOpen := openedFiles[diskPath]
		var generation uint64
		if !alreadyOpen {
			var ok bool
			generation, ok = d.startPathReadWithin(ctx, diskPath, &waitDeadline, timeout)
			if !ok {
				return openedDiskCacheFile{}, false, nil
			}
			defer func() {
				if opened.file == nil {
					d.finishPathRead(diskPath, generation)
				}
			}()
		}
		// The path wait has ended and its lock has been released. A memory
		// hit here can avoid the open without changing the path wait budget.
		if fullFileEntry != nil && beforeFullFileRead != nil {
			err := beforeFullFileRead(ctx, fullFileEntry, diskPath)
			if err != nil || fullFileEntry.done {
				return openedDiskCacheFile{}, false, err
			}
		}
		if alreadyOpen {
			return opened, false, nil
		}
		LogEvent(ctx, str_disk_cache_file_open_begin)
		diskFile, err := os.Open(diskPath)
		LogEvent(ctx, str_disk_cache_file_open_end)
		if err != nil {
			return openedDiskCacheFile{}, false, nil
		}
		// Close can seal and release this generation between acquiring the
		// reader token and opening the pathname. Never use the fd from a
		// path that may now belong to a new generation.
		if d.closed.Load() {
			_ = diskFile.Close()
			return openedDiskCacheFile{}, false, nil
		}
		opened = openedDiskCacheFile{
			file:       diskFile,
			generation: generation,
		}
		openedFiles[diskPath] = opened
		return opened, true, nil
	}

	fullPath := d.pathForFile(path)
	var ranges string
	if !fullFileOnly {
		ranges = d.rangeDirectory(path)
	}
	if fullFileOnly {
		if f, _, _ := openPath(fullPath, 0, nil); f.file == nil {
			return false, ctx.Err()
		}
		openedFullFile = true
	}

	fillEntry := func(entry *IOEntry) (diskErr, prepareErr error) {
		LogEvent(ctx, str_disk_cache_fill_entry_begin)
		defer LogEvent(ctx, str_disk_cache_fill_entry_end)

		if entry.done {
			return nil, nil
		}
		if entry.Size < 0 {
			// ignore size unknown entry
			return nil, nil
		}

		numRead++

		var opened openedDiskCacheFile
		var openedOK bool

		diskPath := fullPath
		if !fullFileOnly {
			// entry file
			diskPath = rangeFilePath(ranges, *entry)
			if f, newlyOpened, _ := openPath(diskPath, shortIOWaitDuration, nil); f.file != nil {
				if newlyOpened {
					opened = f
					openedOK = true
				} else {
					LogEvent(ctx, str_disk_cache_file_seek_begin)
					// An IOEntry cache file contains only this range, so its content
					// always starts at file offset zero. entry.Offset is only valid for
					// a full-object cache file.
					_, err = f.file.Seek(0, io.SeekStart)
					LogEvent(ctx, str_disk_cache_file_seek_end)
					if err == nil {
						opened = f
						openedOK = true
					}
				}
			}
		}

		if !openedOK {
			// try full file
			diskPath = fullPath
			if !fullFileOnly {
				downloading, filled, diskErr, prepareErr := d.readFromDownload(ctx, diskPath, entry, beforeFullFileRead)
				if diskErr != nil || prepareErr != nil {
					return diskErr, prepareErr
				}
				if entry.done && !filled {
					numRead--
					return nil, nil
				}
				if filled {
					entry.fromCache = d
					openedFullFile = true
					numHit++
					return nil, nil
				}
				if downloading {
					vector.downloadDeclined = true
					return nil, nil
				}
			}
			f, _, err := openPath(diskPath, shortIOWaitDuration, entry)
			if err != nil {
				return nil, err
			}
			if entry.done {
				numRead--
				return nil, nil
			}
			if f.file != nil {
				openedFullFile = true
				LogEvent(ctx, str_disk_cache_file_seek_begin)
				_, err = f.file.Seek(entry.Offset, io.SeekStart)
				LogEvent(ctx, str_disk_cache_file_seek_end)
				if err == nil {
					opened = f
					openedOK = true
				}
			}
		}

		if !openedOK {
			// no file available
			return nil, nil
		}
		file := opened.file
		if entry.readAtMost {
			// A short cache file may be corrupt. Recheck the source instead of
			// allocating the entire requested size based on untrusted metadata.
			stat, err := file.Stat()
			if err != nil {
				return err, nil
			}
			offset := int64(0)
			if diskPath == fullPath {
				offset = entry.Offset
			}
			if offset < 0 || offset > stat.Size() || entry.Size > stat.Size()-offset {
				return nil, nil
			}
		}

		LogEvent(ctx, str_disk_cache_update_states_begin)
		if _, ok := d.cache.Get(ctx, diskPath); !ok {
			// set cache
			LogEvent(ctx, str_disk_cache_file_stat_begin)
			stat, err := file.Stat()
			LogEvent(ctx, str_disk_cache_file_stat_end)
			if err != nil {
				return err, nil
			}
			if doneReindex, ok := d.tryStartReadReindex(diskPath, opened.generation); ok {
				var reindexErr error
				func() {
					defer func() { reindexErr = doneReindex() }()
					d.cache.Set(ctx, diskPath, struct{}{}, fileSize(stat))
				}()
				if reindexErr != nil {
					return reindexErr, nil
				}
			}
		}
		LogEvent(ctx, str_disk_cache_update_states_end)

		readOffset, readSize := int64(0), entry.Size
		if diskPath == fullPath {
			readOffset = entry.Offset
		}
		if err := entry.readFrom(ctx, file, d.cacheDataAllocator); err != nil {
			return err, nil
		}
		fadviseDontNeed(file, readOffset, readSize)

		entry.done = true
		entry.fromCache = d
		numHit++

		return nil, nil
	}

	for i := range vector.Entries {
		if err := ctx.Err(); err != nil {
			return openedFullFile, err
		}
		err, prepareErr := fillEntry(&vector.Entries[i])
		if prepareErr != nil {
			return openedFullFile, prepareErr
		}
		if err != nil {
			if _, ok := err.(*readDestinationError); ok {
				return openedFullFile, err
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return openedFullFile, ctxErr
			}
			numError++
			// Retrying a read after allocation exhaustion can allocate again
			// in the backing store's cache-data conversion.
			if errors.Is(err, syscall.ENOMEM) {
				return openedFullFile, err
			}
			logutil.Warn(
				"read disk cache error",
				zap.Any("error", err),
				zap.Any("path", vector.FilePath),
				zap.Any("entry", vector.Entries[i]),
			)
		}
	}

	return openedFullFile, ctx.Err()
}

func (d *DiskCache) Update(ctx context.Context, vector *IOVector, async bool) error {
	read := beginCacheRead(vector, nil, d)
	defer read.release()
	return d.update(ctx, vector, async, read.version())
}

func (d *DiskCache) update(ctx context.Context, vector *IOVector, async bool, version fscache.ReadVersion) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if vector.Policy.Any(SkipDiskCacheWrites) || !version.Current() || d.closed.Load() || d.retiredPaths.Load() < 0 {
		return nil
	}

	path, err := parseCachePath(vector.FilePath)
	if err != nil {
		return err
	}

	// callback
	var onWritten []OnDiskCacheWrittenFunc
	if v := ctx.Value(CtxKeyDiskCacheCallbacks); v != nil {
		onWritten = append(onWritten, v.(*DiskCacheCallbacks).OnWritten...)
	}

	var ranges string
	for _, entry := range vector.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Streaming destinations own the result. Data may still hold caller scratch.
		if entry.hasStreamDestination() || len(entry.Data) == 0 || entry.Size < 0 || entry.fromCache == d {
			continue
		}

		if ranges == "" {
			ranges = d.rangeDirectory(path)
		}
		diskPath := rangeFilePath(ranges, entry)
		if async {
			if d.pathRetired(diskPath) {
				continue // do not copy data into a fill that can never publish
			}
			d.scheduleAsyncUpdate(vector.FilePath, diskPath, entry, onWritten, version)
			continue
		}
		if err := d.updateEntry(ctx, vector.FilePath, diskPath, entry, onWritten, version); err != nil {
			return err
		}
	}

	return nil
}

// The caller has already obtained the data. Cancellation while populating
// the optional cache does not invalidate that successful read.
func (d *DiskCache) updateAfterRead(ctx context.Context, vector *IOVector, async bool, version fscache.ReadVersion) error {
	err := d.update(ctx, vector, async, version)
	if err == ctx.Err() {
		return nil
	}
	return err
}

func (d *DiskCache) updateEntry(
	ctx context.Context,
	filePath string,
	diskPath string,
	entry IOEntry,
	onWritten []OnDiskCacheWrittenFunc,
	version fscache.ReadVersion,
) error {
	written, err := d.writeEntry(ctx, diskPath, entry, nil, version)
	if err != nil || !written {
		return err
	}
	for _, fn := range onWritten {
		fn(filePath, entry)
	}
	return nil
}

func (d *DiskCache) writeEntry(
	ctx context.Context,
	diskPath string,
	entry IOEntry,
	claimPublication func() bool,
	version fscache.ReadVersion,
) (bool, error) {
	written, writeErr := d.writeFileWithFinalizeMode(ctx, diskPath, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(entry.Data)), nil
	}, false, claimPublication, false, version)
	if writeErr != nil {
		return false, d.observeWriteResult(diskPath, writeErr)
	}
	if !written {
		return false, nil
	}
	if err := d.observeWriteResult(diskPath, nil); err != nil {
		return false, err
	}
	return true, nil
}

func (d *DiskCache) writeFile(
	ctx context.Context,
	diskPath string,
	openReader func(context.Context) (io.ReadCloser, error),
) (written bool, err error) {
	return d.writeFileWithFinalizeMode(ctx, diskPath, openReader, false, nil, false, fscache.ReadVersion{})
}

func (d *DiskCache) removeEmptyDirectory(path string) {
	d.directoryMu.Lock()
	defer d.directoryMu.Unlock()
	// os.Remove will not delete a non-empty directory.
	_ = os.Remove(path)
}

func (d *DiskCache) removeEmptyRangeDirectory(path string) {
	dir := filepath.Dir(path)
	if filepath.Dir(dir) == filepath.Join(d.path, "ranges") {
		d.removeEmptyDirectory(dir)
	}
}

func (d *DiskCache) createCacheTempFile(dir string) (*os.File, error) {
	d.directoryMu.RLock()
	defer d.directoryMu.RUnlock()
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	if d.beforeCacheTempFileCreate != nil {
		d.beforeCacheTempFileCreate()
	}
	return os.CreateTemp(dir, "*"+cacheFileTempSuffix)
}

func (d *DiskCache) writeFileWithFinalizeMode(
	ctx context.Context,
	diskPath string,
	openReader func(context.Context) (io.ReadCloser, error),
	asyncFinalize bool,
	claimPublication func() bool,
	trackDownload bool,
	version fscache.ReadVersion,
) (written bool, err error) {
	asyncSlotOwned := false
	if asyncFinalize {
		if d.pathRetired(diskPath) {
			return false, ctx.Err()
		}
		if !d.tryReserveAsyncFileFinalize(diskPath) {
			return false, nil
		}
		asyncSlotOwned = true
		defer func() {
			if asyncSlotOwned {
				d.releaseAsyncFileFinalizeReservation(diskPath)
			}
		}()
	}

	// Register after the admission release so quota recovery and its unlink
	// callbacks finish before Close can hand the directory to another instance.
	defer func() {
		if isDiskFull(err) {
			d.cache.ForceEvictWithWait(ctx, d.capacityFunc()/10)
		}
	}()

	cleanup := func() error { return d.removeUnindexedFile(diskPath) }
	var doneUpdate func() error
	if asyncFinalize {
		var ok bool
		doneUpdate, ok = d.tryStartUpdateWithCleanup(diskPath, cleanup)
		if !ok {
			return false, nil
		}
	} else {
		doneUpdate, err = d.startUpdateWithCleanupContext(ctx, diskPath, cleanup)
		if err == errDiskCachePathRetired {
			return false, nil // the authoritative data remains available
		}
		if err != nil {
			return false, err
		}
	}
	updateOwned := true
	defer func() {
		if updateOwned {
			d.mergeWriteCleanupError(diskPath, &err, doneUpdate())
		}
	}()
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// A delete that raced the storage read either invalidated its source
	// before we took this path, or will retire this owner before returning.
	if !version.Current() {
		return false, nil
	}

	if _, ok := d.cache.Get(ctx, diskPath); ok {
		if _, err := os.Stat(diskPath); err == nil {
			// already exists
			return false, nil
		} else if os.IsNotExist(err) {
			// Repair the missing physical file and replace the existing index
			// after the rewrite so FIFO accounting uses the repaired file size.
		} else {
			return false, err
		}
	}
	stat, err := os.Stat(diskPath)
	if err == nil {
		// file exists
		d.cache.Set(ctx, diskPath, struct{}{}, fileSize(stat))
		return false, nil
	}

	// write data
	f, err := d.createCacheTempFile(filepath.Dir(diskPath))
	if err != nil {
		return false, err
	}
	fileOwned := true
	defer func() {
		if fileOwned {
			d.mergeWriteCleanupError(diskPath, &err, cleanupDiskCacheTempFile(f))
		}
	}()

	var download *objectDownload
	var dst io.Writer = f
	if trackDownload {
		download = d.startDownload(diskPath, f.Name())
	}
	if download != nil {
		dst = downloadProgressWriter{w: f, download: download}
		finishUpdate := doneUpdate
		doneUpdate = func() error {
			// Keep readers able to discover the temporary file until the
			// normal publication/cleanup has finished.
			defer d.finishDownload(diskPath, download)
			return finishUpdate()
		}
	}

	from, err := openReader(ctx)
	if err != nil {
		return false, d.sourceError(ctx, diskPath, err)
	}
	defer from.Close()

	var stage *diskCacheStagingWriter
	if asyncFinalize {
		stage = &diskCacheStagingWriter{cache: d, path: diskPath, file: f, ctx: ctx, writer: dst, download: download}
		dst = stage
	} else {
		// Async full files make room as their temporary file grows.
		forceEvict := int64(0)
		if file, ok := from.(*os.File); ok {
			if info, err := file.Stat(); err == nil {
				forceEvict = fileSize(info)
			}
		}
		d.cache.Evict(ctx, nil, forceEvict)
	}

	// Replay readers can write directly from the caller's input. Track the
	// destination separately so cache write failures remain optional.
	if wt, ok := from.(io.WriterTo); ok {
		dest := &errorRecordingWriter{Writer: dst}
		_, err = wt.WriteTo(dest)
		if dest.err != nil {
			err = dest.err
		} else if err != nil {
			return false, d.sourceError(ctx, diskPath, err)
		}
	} else {
		source := &errorRecordingReader{Reader: from}
		var buf []byte
		put := ioBufferPool.Get(&buf)
		defer put.Put()
		_, err = io.CopyBuffer(dst, source, buf)
		if source.err != nil {
			return false, d.sourceError(ctx, diskPath, source.err)
		}
	}
	if err != nil {
		return false, err
	}

	if download != nil {
		download.end(stage == nil || !stage.skipped)
	}

	if asyncFinalize {
		// The source can return EOF just as the request is canceled. Until the
		// handoff, the caller still owns both the temp file and its admission.
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if stage.skipped {
			return false, nil
		}
		d.scheduleReservedAsyncFileFinalize(diskPath, f, doneUpdate)
		asyncSlotOwned = false
		fileOwned = false
		updateOwned = false
		return true, nil
	}

	if err = d.finalizeFile(ctx, diskPath, f, claimPublication); err != nil {
		return false, err
	}
	fileOwned = false
	return true, nil
}

func (d *DiskCache) finalizeFile(
	ctx context.Context,
	diskPath string,
	f *os.File,
	claimPublication func() bool,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := d.fileSync(f); err != nil {
		return err
	}
	// Sync is an uninterruptible syscall on the supported platforms. Recheck
	// cancellation after it returns so Close cannot publish an async cache file
	// after the cache has entered its terminal generation.
	if err := ctx.Err(); err != nil {
		return err
	}
	fadviseDontNeed(f, 0, 0)

	stat, err := f.Stat()
	if err != nil {
		return err
	}
	size := fileSize(stat)
	tempPath := f.Name()

	if err := f.Close(); err != nil {
		return err
	}
	if d.beforeFilePublication != nil {
		d.beforeFilePublication()
	}
	if claimPublication != nil {
		if !claimPublication() {
			return context.Canceled
		}
	} else if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, diskPath); err != nil {
		return err
	}
	logutil.Debug("disk cache file written",
		zap.Any("path", diskPath),
	)

	if !d.cache.Replace(ctx, diskPath, struct{}{}, size) {
		d.cache.Set(ctx, diskPath, struct{}{}, size)
	}
	if !d.cache.Contains(diskPath) {
		if err := os.Remove(diskPath); err != nil && !os.IsNotExist(err) {
			return err
		}
	}

	return nil
}

func (d *DiskCache) Flush(ctx context.Context) {
	// OnWritten callbacks are post-publication notifications and deliberately
	// outside this barrier, so a callback may safely reenter Flush or Close.
	d.flushAsyncUpdates(ctx)
}

const (
	cacheFileSuffix     = ".mofscache"
	cacheFileTempSuffix = cacheFileSuffix + ".tmp"
)

func rangeFilePath(dir string, entry IOEntry) string {
	if entry.Size < 0 {
		panic("should not cache size -1 entry")
	}
	return filepath.Join(dir, fmt.Sprintf("%d-%d%s", entry.Offset, entry.Size, cacheFileSuffix))
}

// Group ranges by their canonical object, including names with shared prefixes
// or path separators. A deletion can find files even before startup indexing.
func (d *DiskCache) rangeDirectory(path string) string {
	return filepath.Join(d.path, "ranges", fmt.Sprintf("%x", sha256.Sum256([]byte(path))))
}

// IsWholeObjectCached reports a hint from the local disk index without
// reading the file or changing its eviction order.
func IsWholeObjectCached(fs FileService, path string) bool {
	s, ok := fs.(*S3FS)
	return ok && s.diskCache != nil && s.diskCache.containsUsableFile(s.diskCache.pathForFile(canonicalCachePath(path)))
}

func (d *DiskCache) pathForFile(path string) string {
	return filepath.Join(
		d.path,
		fmt.Sprintf("full%s%s", toOSPath(path), cacheFileSuffix),
	)
}

var ErrNotCacheFile = errorStr("not a cache file")

const errDiskCachePathRetired = errorStr("disk cache path is retired")
const maxRetiredDiskCachePaths = 1024

// A failed unlink leaves readable bytes under their old name, even if they are
// not indexed. Keep only unresolved failures, never a history of deleted keys.
// Once the bound is exceeded, bypass this optional cache for its lifetime.
func (d *DiskCache) retirePath(path string, cause error) error {
	d.updatingPaths.L.Lock()
	justDisabled := d.retiredPaths.Load() >= 0
	if justDisabled {
		q := d.updatingPaths.retired
		if q == nil {
			q = make(map[string]*byte)
			d.updatingPaths.retired = q
		}
		if q[path] != nil || len(q) < maxRetiredDiskCachePaths {
			q[path] = new(byte) // exclude a newer failed listing from an older retry
			d.retiredPaths.Store(int32(len(q)))
			d.updatingPaths.Broadcast()
			d.updatingPaths.L.Unlock()
			return errors.Join(moerr.NewInternalErrorNoCtxf("disk cache path %q retired", path), cause)
		}
		d.retiredPaths.Store(-1)
		d.updatingPaths.retired = nil
		d.updatingPaths.Broadcast()
	}
	d.updatingPaths.L.Unlock()
	if justDisabled {
		logutil.Error("disk cache disabled after too many failed invalidations",
			zap.String("cache-path", d.path), zap.Error(cause))
	}
	return errors.Join(moerr.NewInternalErrorNoCtxf("disk cache %q disabled after too many failed invalidations", d.path), cause)
}

func (d *DiskCache) pathRetiredLocked(path string) bool {
	q := d.updatingPaths.retired
	return d.closed.Load() || d.retiredPaths.Load() < 0 || len(q) != 0 && (q[path] != nil || q[filepath.Dir(path)] != nil)
}

func (d *DiskCache) clearRetiredPathLocked(path string) {
	if q := d.updatingPaths.retired; q[path] != nil {
		delete(q, path)
		d.retiredPaths.Store(int32(len(q)))
	}
}

func (d *DiskCache) pathRetired(path string) bool {
	if d.closed.Load() {
		return true
	}
	switch d.retiredPaths.Load() {
	case 0:
		return false
	case -1:
		return true
	}
	d.updatingPaths.L.Lock()
	defer d.updatingPaths.L.Unlock()
	return d.pathRetiredLocked(path)
}

func (d *DiskCache) containsUsableFile(path string) bool {
	return !d.pathRetired(path) && d.cache.Contains(path)
}

func (d *DiskCache) decodeFilePath(diskPath string) (string, error) {
	path, err := filepath.Rel(d.path, diskPath)
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(path, "full") {
		return "", ErrNotCacheFile
	}
	path = strings.TrimPrefix(path, "full")
	path = strings.TrimSuffix(path, cacheFileSuffix)
	return fromOSPath(path), nil
}

func (d *DiskCache) startPathReadWithin(
	ctx context.Context,
	path string,
	deadline *time.Time,
	timeout time.Duration,
) (
	generation uint64,
	ok bool,
) {
	LogEvent(ctx, str_disk_cache_wait_update_complete_begin)
	defer LogEvent(ctx, str_disk_cache_wait_update_complete_end)
	d.updatingPaths.L.Lock()
	if d.pathRetiredLocked(path) {
		d.updatingPaths.L.Unlock()
		return 0, false
	}
	if d.updatingPaths.m[path] == nil {
		completed := ctx.Err() == nil
		if completed {
			generation = d.addPathReaderLocked(path)
		}
		d.updatingPaths.L.Unlock()
		if !completed {
			return 0, false
		}
		return generation, true
	}
	if timeout <= 0 {
		d.updatingPaths.L.Unlock()
		return 0, false
	}
	if deadline.IsZero() {
		*deadline = time.Now().Add(timeout)
	}
	if !time.Now().Before(*deadline) {
		d.updatingPaths.L.Unlock()
		return 0, false
	}
	var cancel context.CancelFunc
	ctx, cancel = context.WithDeadline(ctx, *deadline)
	defer cancel()
	stopWakeup := context.AfterFunc(ctx, func() {
		d.updatingPaths.L.Lock()
		d.updatingPaths.Broadcast()
		d.updatingPaths.L.Unlock()
	})
	for d.updatingPaths.m[path] != nil && ctx.Err() == nil && !d.pathRetiredLocked(path) {
		d.updatingPaths.Wait()
	}
	completed := d.updatingPaths.m[path] == nil && ctx.Err() == nil && !d.pathRetiredLocked(path)
	if completed {
		generation = d.addPathReaderLocked(path)
	}
	d.updatingPaths.L.Unlock()
	stopWakeup()
	if !completed {
		return 0, false
	}
	return generation, true
}

func (d *DiskCache) addPathReaderLocked(path string) uint64 {
	generation, ok := d.updatingPaths.readGenerations[path]
	if !ok {
		d.updatingPaths.nextReadGeneration++
		generation.id = d.updatingPaths.nextReadGeneration
	}
	generation.readers++
	d.updatingPaths.readGenerations[path] = generation
	return generation.id
}

func (d *DiskCache) finishPathRead(
	path string,
	generationID uint64,
) {
	d.updatingPaths.L.Lock()
	if generation, ok := d.updatingPaths.readGenerations[path]; ok && generation.id == generationID {
		generation.readers--
		if generation.readers == 0 {
			delete(d.updatingPaths.readGenerations, path)
		} else {
			d.updatingPaths.readGenerations[path] = generation
		}
	}
	d.updatingPaths.L.Unlock()
}

func (d *DiskCache) invalidatePathReadsLocked(path string) {
	delete(d.updatingPaths.readGenerations, path)
}

func (d *DiskCache) tryStartReadReindex(
	path string,
	generationID uint64,
) (done func() error, ok bool) {
	d.updatingPaths.L.Lock()
	generation, generationOK := d.updatingPaths.readGenerations[path]
	if !generationOK || generation.id != generationID || d.updatingPaths.m[path] != nil || d.pathRetiredLocked(path) {
		d.updatingPaths.L.Unlock()
		return nil, false
	}
	update := new(diskCachePathUpdate)
	d.updatingPaths.m[path] = update
	d.updatingPaths.L.Unlock()
	return d.newPathUpdateDone(path, update, nil), true
}

func (d *DiskCache) isUpdating(path string) bool {
	d.updatingPaths.L.Lock()
	defer d.updatingPaths.L.Unlock()
	return d.updatingPaths.m[path] != nil
}

func (d *DiskCache) startUpdate(path string) (done func()) {
	doneWithError := d.startUpdateWithCleanup(path, nil)
	return func() {
		_ = doneWithError()
	}
}

func (d *DiskCache) startUpdateWithCleanup(path string, cleanup func() error) (done func() error) {
	done, err := d.startUpdateWithCleanupContext(context.Background(), path, cleanup)
	if err != nil {
		panic(err)
	}
	return done
}

func (d *DiskCache) startUpdateWithCleanupContext(
	ctx context.Context,
	path string,
	cleanup func() error,
) (done func() error, err error) {
	d.updatingPaths.L.Lock()
	var stopWakeup func() bool
	if d.updatingPaths.m[path] != nil {
		stopWakeup = context.AfterFunc(ctx, func() {
			d.updatingPaths.L.Lock()
			d.updatingPaths.Broadcast()
			d.updatingPaths.L.Unlock()
		})
	}
	for d.updatingPaths.m[path] != nil && ctx.Err() == nil && !d.pathRetiredLocked(path) {
		d.updatingPaths.Wait()
	}
	err = ctx.Err()
	if err == nil && d.pathRetiredLocked(path) {
		err = errDiskCachePathRetired
	}
	if err != nil {
		d.updatingPaths.L.Unlock()
		if stopWakeup != nil {
			stopWakeup()
		}
		return nil, err
	}
	d.invalidatePathReadsLocked(path)
	update := new(diskCachePathUpdate)
	d.updatingPaths.m[path] = update
	d.updatingPaths.L.Unlock()
	if stopWakeup != nil {
		stopWakeup()
	}
	return d.newPathUpdateDone(path, update, cleanup), nil
}

func (d *DiskCache) tryStartUpdateWithCleanup(
	path string,
	cleanup func() error,
) (done func() error, ok bool) {
	d.updatingPaths.L.Lock()
	if d.updatingPaths.m[path] != nil || d.pathRetiredLocked(path) {
		d.updatingPaths.L.Unlock()
		return nil, false
	}
	d.invalidatePathReadsLocked(path)
	update := new(diskCachePathUpdate)
	d.updatingPaths.m[path] = update
	d.updatingPaths.L.Unlock()
	return d.newPathUpdateDone(path, update, cleanup), true
}

// startEviction either owns the path cleanup or transfers that responsibility
// to the current path owner. Both decisions happen while holding the same lock,
// so eviction cannot be lost between observing and releasing a generation.
func (d *DiskCache) startEviction(path string) (done func() error, ok bool) {
	d.updatingPaths.L.Lock()
	if d.closed.Load() {
		d.updatingPaths.L.Unlock()
		return nil, false
	}
	d.invalidatePathReadsLocked(path)
	if update := d.updatingPaths.m[path]; update != nil {
		update.evictionPending = true
		d.updatingPaths.L.Unlock()
		return nil, false
	}
	update := new(diskCachePathUpdate)
	d.updatingPaths.m[path] = update
	d.updatingPaths.L.Unlock()
	return d.newPathUpdateDone(path, update, nil), true
}

func (d *DiskCache) newPathUpdateDone(
	path string,
	update *diskCachePathUpdate,
	cleanup func() error,
) func() error {
	var once sync.Once
	var cleanupErr error
	return func() error {
		once.Do(func() {
			defer func() {
				cleanupErr = errors.Join(cleanupErr, d.finishPathUpdate(path, update))
			}()
			if cleanup != nil {
				cleanupErr = cleanup()
			}
		})
		return cleanupErr
	}
}

func (d *DiskCache) finishPathUpdate(path string, update *diskCachePathUpdate) (err error) {
	d.updatingPaths.L.Lock()
	for {
		if d.updatingPaths.m[path] != update {
			d.updatingPaths.L.Unlock()
			return err
		}
		if deletion := update.deletion; deletion != nil {
			update.deletion = nil
			d.updatingPaths.L.Unlock()
			deletion.err = d.unlinkDiskPath(path)
			if deletion.err != nil {
				deletion.err = d.retirePath(path, deletion.err)
			}
			d.updatingPaths.L.Lock()
			if deletion.err == nil {
				d.clearRetiredPathLocked(path)
			}
			close(deletion.done)
			err = errors.Join(err, deletion.err)
			continue
		}
		if !update.evictionPending {
			delete(d.updatingPaths.m, path)
			d.updatingPaths.Broadcast()
			d.updatingPaths.L.Unlock()
			return err
		}
		update.evictionPending = false
		d.updatingPaths.L.Unlock()

		err = errors.Join(err, d.removeEvictedFile(path))
		d.updatingPaths.L.Lock()
	}
}

func (d *DiskCache) removeEvictedFile(path string) error {
	if d.cache.Contains(path) {
		return nil
	}
	if err := os.Remove(path); err != nil {
		if !os.IsNotExist(err) {
			return err
		}
	} else {
		metric.FSDiskCacheEvictCounter.Add(1)
	}
	// The eviction owner has proved this file absent. Do not clear a
	// directory fence: unenumerated sibling ranges may still be stale.
	if d.retiredPaths.Load() > 0 {
		d.updatingPaths.L.Lock()
		d.clearRetiredPathLocked(path)
		d.updatingPaths.L.Unlock()
	}
	d.removeEmptyRangeDirectory(path)
	return nil
}

func (d *DiskCache) removeUnindexedFile(path string) error {
	if d.cache.Contains(path) {
		return nil
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	d.removeEmptyRangeDirectory(path)
	return nil
}

var _ FileCache = new(DiskCache)

func (d *DiskCache) SetFile(
	ctx context.Context,
	filePath string,
	openReader func(context.Context) (io.ReadCloser, error),
) error {
	return d.setFile(ctx, filePath, openReader, false, fscache.ReadVersion{})
}

func (d *DiskCache) setFile(
	ctx context.Context,
	filePath string,
	openReader func(context.Context) (io.ReadCloser, error),
	asyncFinalize bool,
	version fscache.ReadVersion,
) error {
	path, err := parseCachePath(filePath)
	if err != nil {
		return err
	}
	diskPath := d.pathForFile(path)
	written, writeErr := d.writeFileWithFinalizeMode(ctx, diskPath, openReader, asyncFinalize, nil, true, version)
	if writeErr != nil {
		return d.observeWriteResult(diskPath, writeErr)
	}
	if !written {
		return nil
	}
	if asyncFinalize {
		// Admission is not a successful disk write. The worker that owns the
		// finalizer is the only authority allowed to report failure or recovery.
		return nil
	}
	return d.observeWriteResult(diskPath, nil)
}

func (d *DiskCache) DeletePaths(
	ctx context.Context,
	paths []string,
) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	canonical, err := canonicalFilePaths(paths)
	if err != nil {
		return err
	}
	finish, err := d.beginSourceMutation()
	if err != nil {
		return err
	}
	defer finish()
	return d.deletePathsAfterStorage(ctx, canonical)
}

// Once storage has deleted a path, cancellation can only stop the wait.
// First revoke publication for queued fills and transfer physical removal to
// the current path owner. Readers cannot open that path until removal finishes.
func (d *DiskCache) deletePathsAfterStorage(ctx context.Context, canonical []string) error {
	d.reads.invalidate(canonical)
	targets, retiredDirs, err := d.diskPathsForDelete(canonical)
	deletions := make([]*diskCachePathDeletion, 0, len(targets))
	for path := range targets {
		deletions = append(deletions, d.beginPathDeletion(path))
	}
	for _, deletion := range deletions {
		select {
		case <-deletion.done:
			err = errors.Join(err, deletion.err)
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
	for _, done := range targets {
		if done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return errors.Join(err, ctx.Err())
			}
		}
	}
	if len(retiredDirs) > 0 {
		// Every enumerated file has now been removed or individually retired.
		// A listing failure changed its directory token and remains fenced,
		// without preventing other objects in this request from recovering.
		d.updatingPaths.L.Lock()
		for dir, generation := range retiredDirs {
			if d.updatingPaths.retired[dir] == generation {
				d.clearRetiredPathLocked(dir)
			}
		}
		d.updatingPaths.L.Unlock()
	}
	return errors.Join(err, ctx.Err())
}

func (d *DiskCache) beginPathDeletion(path string) *diskCachePathDeletion {
	d.updatingPaths.L.Lock()
	d.invalidatePathReadsLocked(path)
	update := d.updatingPaths.m[path]
	ownPath := update == nil
	if ownPath {
		update = new(diskCachePathUpdate)
		d.updatingPaths.m[path] = update
	}
	update.deleting = true
	download := d.download(path)
	if update.deletion == nil {
		update.deletion = &diskCachePathDeletion{done: make(chan struct{})}
	}
	deletion := update.deletion
	d.updatingPaths.L.Unlock()
	if download != nil {
		d.finishDownload(path, download)
	}
	if ownPath {
		_ = d.finishPathUpdate(path, update)
	}
	return deletion
}

func (d *DiskCache) unlinkDiskPath(path string) error {
	if err := d.removeFile(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	d.cache.Delete(context.Background(), path)
	d.removeEmptyRangeDirectory(path)
	return nil
}

func (d *DiskCache) Evict(ctx context.Context, done chan int64) {
	d.cache.Evict(ctx, done, 0)
}

func fileSize(info fs.FileInfo) int64 {
	if sys, ok := info.Sys().(*syscall.Stat_t); ok {
		return int64(sys.Blocks) * 512 // it's always 512, not sys.Blksize
	}
	return info.Size()
}

func (d *DiskCache) Close(ctx context.Context) {
	if g := d.generation; g != nil {
		g.closeOnce.Do(func() {
			d.updatingPaths.L.Lock()
			d.closed.Store(true)
			d.updatingPaths.Broadcast()
			d.updatingPaths.L.Unlock()
			go d.finishGeneration()
		})
		select {
		case <-g.done:
		case <-ctx.Done():
		}
		return
	}
	d.drain(ctx)
}

func (d *DiskCache) drain(ctx context.Context) {
	d.cancelDownloads()
	// A canceled ctx means terminal draining is incomplete. Callers must not
	// reuse the cache directory for a new DiskCache generation until a later
	// Close returns with a live context.
	d.load.cancel()
	d.closeAsyncUpdates(ctx)
	select {
	case <-d.load.done:
	case <-ctx.Done():
	}
	allDiskCaches.Delete(d)
}
