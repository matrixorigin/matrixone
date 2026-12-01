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
	"golang.org/x/sync/semaphore"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/lrucache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// One permit per creator or publisher; retirement and directory cleanup need all.
const directoryExclusive int64 = 1 << 60

type DiskCache struct {
	path               string
	cacheDataAllocator CacheDataAllocator
	perfCounterSets    []*perfcounter.CounterSet

	updatingPaths struct {
		*sync.Cond
		m                  map[string]*diskCachePathUpdate
		readGenerations    map[string]diskCachePathReadGeneration
		nextReadGeneration uint64
	}

	cache        *lrucache.Cache[string, struct{}]
	capacityFunc fscache.CapacityFunc
	preloads     *preloadUsage
	dirEntries   bool
	// held counts the holds on entry directories.
	held                         dirHolds
	directoryGate                *semaphore.Weighted
	rangeStateIO                 *semaphore.Weighted // serializes state-file writes; waiting callers can cancel
	rangeRefsMu                  sync.RWMutex        // guards stripe transitions and delete refs, never held across I/O
	rangeStatePath               string
	rangeNamespace               [16]byte
	rangeNamespaceInitialized    atomic.Bool
	rangeStateStored             atomic.Bool
	rangeStatePersistenceEnabled bool
	rangeDeleteRefs              [diskCacheShardCount]uint32
	deletingPaths                map[string]int // only in-flight deletes; protected by rangeRefsMu
	// diskFullEviction is held by the single eviction that responds to
	// disk-full write failures.
	diskFullEviction     atomic.Bool
	downloads            diskCacheDownloads
	downloadMaxExtraWait time.Duration
	// wholeFills counts whole-object fills in progress; wholeFileMax is the size of
	// the largest whole-object file written.
	wholeFills   atomic.Int64
	wholeFileMax atomic.Int64
	// statFilesystem overrides statDiskCacheFilesystem in tests.
	statFilesystem func(path string) (diskCacheFilesystemStat, bool)

	async         diskCacheAsyncState
	rangeStripes  [diskCacheShardCount]rangeCacheStripe
	writeFailures diskCacheWriteFailureState
	fileSync      func(*os.File) error
	load          struct {
		cancel context.CancelFunc
		done   chan struct{}
	}
	// beforeLoadDirectoryCleanup and beforeCacheTempFileCreate are test-only
	// phase barriers. Production instances leave them nil.
	beforeLoadDirectoryCleanup func(path string)
	beforeCacheTempFileCreate  func()
	// beforeIndexLoadedDirs is a test-only phase barrier before the entry directories found
	// by the load are indexed.
	beforeIndexLoadedDirs func()
	// beforeFilePublication is a test-only phase barrier. Production instances
	// leave it nil, so the publication hot path pays only one predictable branch.
	beforeFilePublication func()
	// beforeCacheDirFileOpen is a test-only hook between the files of one entry open.
	beforeCacheDirFileOpen func()
	// beforeEvictionStart is a test-only hook between an entry leaving the index and its
	// eviction starting.
	beforeEvictionStart func(path string)
}

// Keep this type non-zero-sized: pointers to distinct zero-sized allocations
// are not required to have distinct addresses in Go, but the path owner uses
// pointer identity as its generation token.
type diskCachePathUpdate struct {
	_               byte
	evictionPending bool
	evictionSize    int64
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

func NewDiskCache(
	ctx context.Context,
	path string,
	capacity fscache.CapacityFunc,
	perfCounterSets []*perfcounter.CounterSet,
	asyncLoad bool,
	cacheDataAllocator CacheDataAllocator,
	name string,
) (ret *DiskCache, err error) {
	return newDiskCacheWithMetricScope(ctx, path, capacity, perfCounterSets, asyncLoad, cacheDataAllocator, name, "")
}

func newDiskCacheWithMetricScope(
	ctx context.Context,
	path string,
	capacity fscache.CapacityFunc,
	perfCounterSets []*perfcounter.CounterSet,
	asyncLoad bool,
	cacheDataAllocator CacheDataAllocator,
	name string,
	metricScope string,
) (ret *DiskCache, err error) {
	return newDiskCache(ctx, path, capacity, perfCounterSets, asyncLoad, cacheDataAllocator, name, metricScope,
		diskCacheOptions{downloadMaxExtraWait: DefaultDiskDownloadMaxExtraWait})
}

type diskCacheOptions struct {
	// dirEntries makes directories named with cacheDirSuffix cache entries
	// (IndexFileCache), never evicted while held, and whose
	// capacity does not follow GlobalDiskCacheSizeHint.
	dirEntries bool
	// downloadMaxExtraWait is how much later than a range read a read may get its bytes
	// by waiting for the download of their object.
	downloadMaxExtraWait time.Duration
}

func newDiskCache(
	ctx context.Context,
	path string,
	capacity fscache.CapacityFunc,
	perfCounterSets []*perfcounter.CounterSet,
	asyncLoad bool,
	cacheDataAllocator CacheDataAllocator,
	name string,
	metricScope string,
	opts diskCacheOptions,
) (ret *DiskCache, err error) {

	err = os.MkdirAll(path, 0755)
	if err != nil {
		return nil, err
	}

	if cacheDataAllocator == nil {
		cacheDataAllocator = DefaultCacheDataAllocator()
	}

	inuseBytes, capacityBytes := metric.GetFsCacheBytesGaugeWithScope(metricScope, name, "disk")
	initialCapacity := capacity()
	capacityBytes.Set(float64(initialCapacity))
	// Reserve the fixed state file only when it leaves at least as much room
	// for useful cache data, including when reopening with a smaller capacity.
	rangeStatePersistenceEnabled := !opts.dirEntries && initialCapacity >= 2*int64(rangeCacheStateBytes)
	if n := GlobalDiskCacheSizeHint.Load(); n > 0 && !opts.dirEntries {
		rangeStatePersistenceEnabled = n >= 2*int64(rangeCacheStateBytes)
	}

	capacityFunc := func() int64 {
		// read from global size hint
		if n := GlobalDiskCacheSizeHint.Load(); n > 0 && !opts.dirEntries {
			if ret != nil && ret.rangeStateStored.Load() && ret.rangeStatePersistenceEnabled {
				return max(n-int64(rangeCacheStateBytes), 0)
			}
			return n
		}
		// fallback
		result := capacity()
		if ret != nil && ret.rangeStateStored.Load() && ret.rangeStatePersistenceEnabled {
			return max(result-int64(rangeCacheStateBytes), 0)
		}
		return result
	}

	ret = &DiskCache{
		path:               path,
		rangeStatePath:     filepath.Join(path, rangeCacheStateFile),
		rangeStateIO:       semaphore.NewWeighted(1),
		directoryGate:      semaphore.NewWeighted(directoryExclusive),
		cacheDataAllocator: cacheDataAllocator,
		perfCounterSets:    perfCounterSets,
		fileSync:           func(file *os.File) error { return file.Sync() },

		capacityFunc:                 capacityFunc,
		dirEntries:                   opts.dirEntries,
		downloadMaxExtraWait:         opts.downloadMaxExtraWait,
		preloads:                     newPreloadUsage(),
		rangeStatePersistenceEnabled: rangeStatePersistenceEnabled,
	}
	if err := ret.loadRangeCacheState(); err != nil {
		return nil, err
	}
	capacityForMetric := initialCapacity
	if n := GlobalDiskCacheSizeHint.Load(); n > 0 && !opts.dirEntries {
		capacityForMetric = n
	}
	if ret.rangeStateStored.Load() && ret.rangeStatePersistenceEnabled {
		capacityForMetric = max(capacityForMetric-int64(rangeCacheStateBytes), 0)
	}
	capacityBytes.Set(float64(capacityForMetric))

	postSet := func(_ context.Context, path string, _ struct{}, size int64, _ uint64) {
		o := ret.download(path)
		ret.preloads.cachedDownload(path, o)
		if o != nil {
			if n := o.takeServed(); n > 0 {
				ret.preloads.readDownload(path, o, n)
			}
		}
		inuseBytes.Add(float64(size))
		capacityBytes.Set(float64(capacityFunc()))
	}
	prepareEvict := func(path string, _ struct{}, size int64, _ uint64) func() {
		if ret.beforeEvictionStart != nil {
			ret.beforeEvictionStart(path)
		}
		doneUpdate, ok := ret.startEviction(path, size)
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
			if err := ret.removeEvictedFile(path, size); err != nil {
				logutil.Error("delete disk cache file",
					zap.Any("error", err),
				)
			}
		}
	}
	postEvict := func(_ context.Context, path string, _ struct{}, size int64, _ uint64) {
		ret.preloads.removed(path, size)
		inuseBytes.Add(float64(-size))
		capacityBytes.Set(float64(capacityFunc()))
	}
	ret.cache = lrucache.NewWithPrepareEvict(capacityFunc, postSet, nil, prepareEvict, postEvict)
	if opts.dirEntries {
		ret.cache.SetEvictable(func(path string) bool { return !ret.dirHeld(path) })
	}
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

	type Info struct {
		Path  string
		Entry os.DirEntry
		Dir   bool
	}
	works := make(chan Info)

	var (
		dirsMu sync.Mutex
		dirs   []loadedDir
	)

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
				case work, ok := <-works:
					if !ok {
						return
					}
					if work.Dir {
						size, err := cacheDirSize(work.Path)
						if err != nil {
							continue // ignore
						}
						info, err := work.Entry.Info()
						if err != nil {
							continue // ignore
						}
						dirsMu.Lock()
						dirs = append(dirs, loadedDir{path: work.Path, size: size, lastUse: info.ModTime()})
						dirsMu.Unlock()
						continue
					}
					info, err := work.Entry.Info()
					if err != nil {
						continue // ignore
					}

					d.cache.SetOldest(ctx, work.Path, struct{}{}, int64(fileSize(info)))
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
		if path == d.rangeStatePath || path == d.rangeStatePath+rangeCacheStateTempSuffix {
			return nil
		}

		if entry.IsDir() {
			if path == d.path {
				return nil
			}
			switch name := entry.Name(); {
			case !d.dirEntries:
			case strings.HasSuffix(name, cacheDirTrashSuffix):
				_ = os.RemoveAll(path)
				numDeleted++
				return fs.SkipDir
			case strings.HasSuffix(name, cacheDirTempSuffix):
				numTempFiles++
				info, err := entry.Info()
				if err == nil && time.Since(info.ModTime()) > time.Hour*8 {
					_ = os.RemoveAll(path)
					numDeleted++
				}
				return fs.SkipDir
			case strings.HasSuffix(name, cacheDirSuffix):
				numCacheFiles++
				select {
				case works <- Info{Path: path, Entry: entry, Dir: true}:
				case <-ctx.Done():
					return fs.SkipAll
				}
				return fs.SkipDir
			}
			if d.beforeLoadDirectoryCleanup != nil {
				d.beforeLoadDirectoryCleanup(path)
			}
			d.removeEmptyDirectory(ctx, path)
			return nil

		} else {
			// plain files
			if !strings.HasSuffix(entry.Name(), cacheFileSuffix) {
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
		case works <- Info{
			Path: path, Entry: entry,
		}:
		case <-ctx.Done():
			return fs.SkipAll
		}

		return nil
	})

	close(works)
	wg.Wait()
	if len(dirs) > 0 {
		d.indexLoadedDirs(ctx, dirs)
	}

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

func (d *DiskCache) recordReadCounts(ctx context.Context, numRead, numHit int64) {
	metric.FSReadHitDiskCounter.Add(float64(numHit))
	metric.FSReadReadDiskCounter.Add(float64(numRead))
	perfcounter.Update(ctx, func(c *perfcounter.CounterSet) {
		c.FileService.Cache.Read.Add(numRead)
		c.FileService.Cache.Hit.Add(numHit)
		c.FileService.Cache.Disk.Read.Add(numRead)
		c.FileService.Cache.Disk.Hit.Add(numHit)
	}, d.perfCounterSets...)
}

func (d *DiskCache) Read(
	ctx context.Context,
	vector *IOVector,
) (
	err error,
) {

	if vector.Policy.Any(SkipDiskCacheReads) {
		return nil
	}

	var numHit, numRead, numOpenIOEntry, numOpenFull, numError int64
	defer func() {
		LogEvent(ctx, str_update_metrics_begin)

		d.recordReadCounts(ctx, numRead, numHit)
		if numError > 0 {
			metric.FSDiskCacheErrorCounter.Add(float64(numError))
		}

		LogEvent(ctx, str_update_metrics_end)
	}()

	path, err := ParsePath(vector.FilePath)
	if err != nil {
		return err
	}

	wait := ReadWaitTrackerFromContext(ctx)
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
	openPath := func(diskPath string) (opened openedDiskCacheFile, newlyOpened bool, ok bool) {
		if opened, ok = openedFiles[diskPath]; ok {
			return opened, false, true
		}
		generation, ok := d.startPathReadWithin(
			ctx,
			diskPath,
			&waitDeadline,
			shortIOWaitDuration,
		)
		if !ok {
			return openedDiskCacheFile{}, false, false
		}
		LogEvent(ctx, str_disk_cache_file_open_begin)
		start := wait.Start()
		diskFile, err := os.Open(diskPath)
		wait.Stop(start)
		LogEvent(ctx, str_disk_cache_file_open_end)
		if err != nil {
			d.finishPathRead(diskPath, generation)
			return openedDiskCacheFile{}, false, false
		}
		opened = openedDiskCacheFile{
			file:       diskFile,
			generation: generation,
		}
		openedFiles[diskPath] = opened
		return opened, true, true
	}

	rangeFence := d.readFence(path.File)
	rangeReadable := !rangeFence.active || rangeFence.otherPath
	var rangeDir string
	fillEntry := func(entry *IOEntry) error {
		LogEvent(ctx, str_disk_cache_fill_entry_begin)
		defer LogEvent(ctx, str_disk_cache_fill_entry_end)

		if entry.done {
			return nil
		}
		if entry.Size < 0 {
			// ignore size unknown entry
			return nil
		}

		numRead++

		var opened openedDiskCacheFile
		var openedOK bool

		var diskPath string
		if rangeReadable {
			if rangeDir == "" {
				rangeDir = d.rangeDir(path.File)
			}
			diskPath = rangeFilePath(rangeDir, *entry)
			if f, newlyOpened, ok := openPath(diskPath); ok {
				if newlyOpened {
					opened = f
					openedOK = true
					numOpenIOEntry++
				} else {
					LogEvent(ctx, str_disk_cache_file_seek_begin)
					// An IOEntry cache file contains only this range, so its content
					// always starts at file offset zero. entry.Offset is only valid for
					// a full-object cache file.
					start := wait.Start()
					_, err = f.file.Seek(0, io.SeekStart)
					wait.Stop(start)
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
			diskPath = d.pathForFile(path.File)
			downloading, filled, err := d.readFromDownload(ctx, diskPath, entry)
			if err != nil {
				return err
			}
			if filled {
				entry.done = true
				entry.fromCache = d
				numHit++
				return nil
			}
			if downloading {
				// A range read gets these bytes sooner than the download.
				vector.downloadDeclined = true
				return nil
			}
			if f, newlyOpened, ok := openPath(diskPath); ok {
				if newlyOpened {
					numOpenFull++
				}
				LogEvent(ctx, str_disk_cache_file_seek_begin)
				start := wait.Start()
				_, err = f.file.Seek(entry.Offset, io.SeekStart)
				wait.Stop(start)
				LogEvent(ctx, str_disk_cache_file_seek_end)
				if err == nil {
					opened = f
					openedOK = true
				}
			}
		}

		if !openedOK {
			// no file available
			return nil
		}
		file := opened.file

		LogEvent(ctx, str_disk_cache_update_states_begin)
		if _, ok := d.cache.Get(ctx, diskPath); !ok {
			// set cache
			LogEvent(ctx, str_disk_cache_file_stat_begin)
			start := wait.Start()
			stat, err := file.Stat()
			wait.Stop(start)
			LogEvent(ctx, str_disk_cache_file_stat_end)
			if err != nil {
				return err
			}
			if doneReindex, ok := d.tryStartReadReindex(diskPath, opened.generation); ok {
				var reindexErr error
				func() {
					defer func() { reindexErr = doneReindex() }()
					d.cache.Set(ctx, diskPath, struct{}{}, fileSize(stat))
				}()
				if reindexErr != nil {
					return reindexErr
				}
			}
		}
		LogEvent(ctx, str_disk_cache_update_states_end)

		readOffset, readSize := int64(0), entry.Size
		if diskPath == d.pathForFile(path.File) {
			readOffset = entry.Offset
			d.preloads.read(diskPath, entry.Size)
		}
		if err := entry.ReadFromOSFile(ctx, file, d.cacheDataAllocator); err != nil {
			return err
		}
		fadviseDontNeed(file, readOffset, readSize)

		entry.done = true
		entry.fromCache = d
		numHit++

		return nil
	}

	for i := range vector.Entries {
		if err := fillEntry(&vector.Entries[i]); err != nil {
			numError++
			logutil.Warn(
				"read disk cache error",
				zap.Any("error", err),
				zap.Any("path", vector.FilePath),
				zap.Any("entry", vector.Entries[i]),
			)
			// A process allocation failure is not a cache miss; falling back
			// can immediately fail another allocation in the storage path.
			if errors.Is(err, syscall.ENOMEM) {
				return err
			}
		}
	}

	return nil
}

func (d *DiskCache) Update(
	ctx context.Context,
	vector *IOVector,
	async bool,
) (
	err error,
) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if vector.Policy.Any(SkipDiskCacheWrites) {
		return nil
	}
	path, err := ParsePath(vector.FilePath)
	if err != nil {
		return err
	}
	return d.updateRanges(ctx, vector, async, path.File, d.rangeFence(path.File))
}

func (d *DiskCache) updateRanges(ctx context.Context, vector *IOVector, async bool, path string, fence rangeCacheFence) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.dirEntries {
		return nil
	}
	if vector.Policy.Any(SkipDiskCacheWrites) || !fence.current() {
		return nil
	}

	if d.download(d.pathForFile(path)) != nil {
		// The download caches the whole object.
		return nil
	}

	// callback
	var onWritten []OnDiskCacheWrittenFunc
	if v := ctx.Value(CtxKeyDiskCacheCallbacks); v != nil {
		onWritten = append(onWritten, v.(*DiskCacheCallbacks).OnWritten...)
	}

	for _, entry := range vector.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.WriterForRead != nil || entry.ReadCloserForRead != nil {
			// Streaming results do not guarantee that Data contains source bytes.
			continue
		}
		if len(entry.Data) == 0 {
			// no data
			continue
		}
		if entry.Size < 0 {
			// ignore size unknown entry
			continue
		}
		if entry.fromCache == d || (entry.fromCache != nil && smallLateExtent(&entry)) {
			// A decoded cache hit can leave caller-supplied Data untouched.
			// It is not a source of raw bytes for a shared small range.
			continue
		}

		diskPath := d.pathForIOEntry(path, entry)
		if async {
			d.scheduleAsyncUpdate(vector.FilePath, diskPath, entry, onWritten, fence)
			continue
		}
		if err := d.updateEntry(ctx, vector.FilePath, diskPath, entry, onWritten, fence); err != nil {
			return err
		}
	}

	return nil
}

func (d *DiskCache) updateEntry(
	ctx context.Context,
	filePath string,
	diskPath string,
	entry IOEntry,
	onWritten []OnDiskCacheWrittenFunc,
	fence rangeCacheFence,
) error {
	written, err := d.writeEntry(ctx, diskPath, entry, nil, fence)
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
	fence rangeCacheFence,
) (bool, error) {
	if !fence.current() {
		return false, nil
	}
	// Only an eligible, admitted range write needs a persistent namespace.
	// A delete during initialization must still invalidate the original read.
	if !d.rangeNamespaceInitialized.Load() {
		if err := d.ensureRangeCacheState(ctx); err != nil {
			return false, err
		}
		if !fence.current() {
			return false, nil
		}
	}
	var stale bool
	fence.stripe.mayHaveRanges.Store(true)
	claim := func() bool {
		stale = !fence.current()
		return !stale && (claimPublication == nil || claimPublication())
	}
	written, writeErr := d.writeFileWithFinalizeMode(ctx, diskPath, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(entry.Data)), nil
	}, false, cachePublication{claim: claim, directoryGate: d.directoryGate}, notWholeFill)
	if writeErr != nil {
		// Temp creation may have succeeded before cancellation. Finish the
		// same empty-directory cleanup as an ordinary failed publication.
		d.removeEmptyDirectory(context.WithoutCancel(ctx), filepath.Dir(diskPath))
	}
	if stale && writeErr == context.Canceled {
		return false, nil // Only the optional cache fill was invalidated.
	}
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
	return d.writeFileWithFinalizeMode(ctx, diskPath, openReader, false, cachePublication{}, notWholeFill)
}

func (d *DiskCache) removeEmptyDirectory(ctx context.Context, path string) {
	if err := d.directoryGate.Acquire(ctx, directoryExclusive); err != nil {
		return
	}
	defer d.directoryGate.Release(directoryExclusive)
	// os.Remove will not delete a non-empty directory.
	_ = os.Remove(path)
}

type diskCacheFilesystemStat struct {
	totalBytes     uint64
	availableBytes uint64
	totalInodes    uint64
	freeInodes     uint64
}

// evictForDiskFull frees cache space after a cache write failed because the
// disk is full.
func (d *DiskCache) evictForDiskFull(ctx context.Context, err error) {
	var sourceErr *diskCacheSourceError
	if errors.As(err, &sourceErr) {
		// Reading the source failed; the cache filesystem is not involved.
		return
	}
	kind := classifyDiskFull(err)
	if kind == notDiskFull {
		return
	}
	n := d.capacityFunc() / 10
	if n <= 0 {
		return
	}
	// Concurrent failures observe the same shortage. Each additional eviction
	// would cut another n bytes before the first one has freed anything, so
	// only one runs at a time, and the shortage is checked inside it so that a
	// failure observed before a completed eviction does not evict again.
	if !d.diskFullEviction.CompareAndSwap(false, true) {
		return
	}
	defer d.diskFullEviction.Store(false)
	if kind == diskNoSpace && !d.filesystemExhausted(n) {
		// ENOSPC while blocks and inodes are available comes from a structural
		// limit such as a full directory index. Evicting cannot fix that and
		// would only discard cached data on every failed write.
		return
	}
	d.cache.ForceEvictWithWait(ctx, n)
}

func (d *DiskCache) statFS() (diskCacheFilesystemStat, bool) {
	if d.statFilesystem != nil {
		return d.statFilesystem(d.path)
	}
	return statDiskCacheFilesystem(d.path)
}

func (d *DiskCache) filesystemExhausted(wantBytes int64) bool {
	stat, ok := d.statFS()
	if !ok {
		// Unknown: keep evicting, as before ENOSPC was distinguished.
		return true
	}
	if stat.availableBytes < uint64(wantBytes) {
		return true
	}
	// Filesystems with dynamic inode allocation report zero total inodes.
	// Cross-multiply instead of dividing totalInodes by 100: on a filesystem
	// with under 100 inodes total, that division truncates to zero and
	// freeInodes < 0 can never be true, so zero free inodes would never be
	// recognized as exhaustion.
	return stat.totalInodes > 0 && stat.freeInodes*100 < stat.totalInodes
}

func (d *DiskCache) createCacheTempFile(ctx context.Context, dir string) (*os.File, error) {
	if err := d.directoryGate.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer d.directoryGate.Release(1)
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
	publication cachePublication,
	fill wholeFill,
) (written bool, err error) {
	defer func() {
		d.evictForDiskFull(ctx, err)
	}()
	asyncSlotOwned := false
	if asyncFinalize {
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
	f, err := d.createCacheTempFile(ctx, filepath.Dir(diskPath))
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
	if fill != notWholeFill {
		download = d.startDownload(diskPath, f.Name(), fill == storageFill)
		dst = downloadProgressWriter{w: f, download: download}
		endUpdate := doneUpdate
		doneUpdate = func() error {
			d.finishDownload(diskPath, download)
			return endUpdate()
		}
	}

	from, err := openReader(ctx)
	if err != nil {
		return false, &diskCacheSourceError{err: err}
	}
	defer from.Close()
	source := &diskCacheSourceReader{Reader: from}

	// do eviction before write
	forceEvict := int64(0)
	if file, ok := from.(*os.File); ok {
		// get file size
		info, err := file.Stat()
		if err == nil {
			forceEvict = fileSize(info)
		}
	}
	d.cache.Evict(ctx, nil, forceEvict)

	var buf []byte
	put := ioBufferPool.Get(&buf)
	defer put.Put()
	n, err := io.CopyBuffer(dst, source, buf)
	if download != nil {
		download.end(err == nil)
	}
	if err != nil {
		if source.err != nil {
			return false, &diskCacheSourceError{err: source.err}
		}
		return false, err
	}

	if download != nil {
		d.noteWholeFile(n)
	}

	if asyncFinalize {
		d.scheduleReservedAsyncFileFinalize(diskPath, f, doneUpdate)
		asyncSlotOwned = false
		fileOwned = false
		updateOwned = false
		return true, nil
	}

	if err = d.finalizeFile(ctx, diskPath, f, publication); err != nil {
		return false, err
	}
	fileOwned = false
	return true, nil
}

type cachePublication struct {
	claim         func() bool
	directoryGate *semaphore.Weighted
}

func (p cachePublication) rename(ctx context.Context, src, dst string) error {
	if p.directoryGate != nil {
		if err := p.directoryGate.Acquire(ctx, 1); err != nil {
			return err
		}
		defer p.directoryGate.Release(1)
	}
	if p.claim != nil {
		if !p.claim() {
			return context.Canceled
		}
	} else if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(src, dst)
}

func (d *DiskCache) finalizeFile(
	ctx context.Context,
	diskPath string,
	f *os.File,
	publication cachePublication,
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
	if err := publication.rename(ctx, tempPath, diskPath); err != nil {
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

// Cache files are spread over diskCacheShardCount sub-directories so that no
// single directory accumulates every cached object: filesystems cap the
// entries of one directory independently of free space (ext4 without
// large_dir fails with ENOSPC once a directory's htree index is full).
//
// The shard must be stable across processes and versions, otherwise a restart
// or upgrade would no longer find existing cache files. Do not change the hash
// or the shard count without handling the previous layout.
const (
	diskCacheShardHexDigits = 3
	diskCacheShardCount     = 1 << (4 * diskCacheShardHexDigits)
)

func diskCacheShard(path string) string {
	h := diskCacheShardNumber(path)
	const digits = "0123456789abcdef"
	var shard [diskCacheShardHexDigits]byte
	for i := len(shard) - 1; i >= 0; i-- {
		shard[i] = digits[h&0xf]
		h >>= 4
	}
	return string(shard[:])
}

func diskCacheShardNumber(path string) uint32 {
	// FNV-1a, 32 bit.
	h := uint32(2166136261)
	for i := 0; i < len(path); i++ {
		h ^= uint32(path[i])
		h *= 16777619
	}
	return h % diskCacheShardCount
}

func isDiskCacheShard(name string) bool {
	if len(name) != diskCacheShardHexDigits {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func (d *DiskCache) pathForIOEntry(path string, entry IOEntry) string {
	return rangeFilePath(d.rangeDir(path), entry)
}

// IsWholeObjectCached reports a hint from the local disk index without
// reading the file or changing its eviction order.
func IsWholeObjectCached(fs FileService, path string) bool {
	s, ok := fs.(*S3FS)
	return ok && s.diskCache != nil && s.diskCache.cache.Contains(s.diskCache.pathForFile(path))
}

func (d *DiskCache) pathForFile(path string) string {
	path = canonicalFilePath(path)
	return filepath.Join(
		d.path,
		diskCacheShard(path),
		fmt.Sprintf("full%s%s", toOSPath(path), cacheFileSuffix),
	)
}

// legacyPathForFile reproduces the pre-sharding on-disk name for path, i.e.
// what pathForFile returned before shard directories were introduced. It is
// never written to going forward; it exists solely so removeOnePath can find
// and invalidate a leftover legacy-layout cache file on delete.
func (d *DiskCache) legacyPathForFile(path string) string {
	return filepath.Join(
		d.path,
		fmt.Sprintf("full%s%s", toOSPath(path), cacheFileSuffix),
	)
}

var ErrNotCacheFile = errorStr("not a cache file")

// decodeFilePath accepts both the sharded layout and the unsharded layout
// written by earlier versions, which may still be present after an upgrade.
func (d *DiskCache) decodeFilePath(diskPath string) (string, error) {
	path, err := filepath.Rel(d.path, diskPath)
	if err != nil {
		return "", err
	}
	if shard, rest, ok := strings.Cut(path, string(filepath.Separator)); ok && isDiskCacheShard(shard) {
		path = rest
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
	wait := ReadWaitTrackerFromContext(ctx)
	for d.updatingPaths.m[path] != nil && ctx.Err() == nil {
		start := wait.Start()
		d.updatingPaths.Wait()
		wait.Stop(start)
	}
	completed := d.updatingPaths.m[path] == nil && ctx.Err() == nil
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
	if !generationOK || generation.id != generationID || d.updatingPaths.m[path] != nil {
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

func (d *DiskCache) startUpdateContext(ctx context.Context, path string) (done func(), err error) {
	doneWithError, err := d.startUpdateWithCleanupContext(ctx, path, nil)
	if err != nil {
		return nil, err
	}
	return func() {
		_ = doneWithError()
	}, nil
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
	for d.updatingPaths.m[path] != nil && ctx.Err() == nil {
		d.updatingPaths.Wait()
	}
	if err := ctx.Err(); err != nil {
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
	if d.updatingPaths.m[path] != nil {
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
func (d *DiskCache) startEviction(path string, size int64) (done func() error, ok bool) {
	d.updatingPaths.L.Lock()
	d.invalidatePathReadsLocked(path)
	if update := d.updatingPaths.m[path]; update != nil {
		update.evictionPending = true
		update.evictionSize = size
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
	for {
		d.updatingPaths.L.Lock()
		if d.updatingPaths.m[path] != update {
			d.updatingPaths.L.Unlock()
			return err
		}
		if !update.evictionPending {
			delete(d.updatingPaths.m, path)
			d.updatingPaths.Broadcast()
			d.updatingPaths.L.Unlock()
			return err
		}
		update.evictionPending = false
		size := update.evictionSize
		d.updatingPaths.L.Unlock()

		err = errors.Join(err, d.removeEvictedFile(path, size))
	}
}

func (d *DiskCache) removeEvictedFile(path string, size int64) error {
	if d.cache.Contains(path) {
		return nil
	}
	if d.dirEntries && strings.HasSuffix(path, cacheDirSuffix) {
		return d.removeEvictedDir(path, size)
	}
	if err := d.removeCachePath(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	metric.FSDiskCacheEvictCounter.Add(1)
	return nil
}

func (d *DiskCache) removeUnindexedFile(path string) error {
	if d.cache.Contains(path) {
		return nil
	}
	if err := d.removeCachePath(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

var _ FileCache = new(DiskCache)

func (d *DiskCache) SetFile(
	ctx context.Context,
	filePath string,
	openReader func(context.Context) (io.ReadCloser, error),
) error {
	return d.setFile(ctx, filePath, openReader, false)
}

func (d *DiskCache) setFile(
	ctx context.Context,
	filePath string,
	openReader func(context.Context) (io.ReadCloser, error),
	asyncFinalize bool,
) error {
	return d.fillFile(ctx, filePath, openReader, asyncFinalize, storageFill)
}

// setFileContent caches content already in memory as the whole file of filePath.
func (d *DiskCache) setFileContent(
	ctx context.Context,
	filePath string,
	content []byte,
	asyncFinalize bool,
) error {
	return d.fillFile(ctx, filePath, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(content)), nil
	}, asyncFinalize, contentFill)
}

// wholeFill is how a write fills a disk-cache file.
type wholeFill int

const (
	// notWholeFill writes a range or an index file.
	notWholeFill wholeFill = iota
	// contentFill writes a whole object from bytes in memory.
	contentFill
	// storageFill downloads a whole object from object storage.
	storageFill
)

func (d *DiskCache) fillFile(
	ctx context.Context,
	filePath string,
	openReader func(context.Context) (io.ReadCloser, error),
	asyncFinalize bool,
	fill wholeFill,
) error {
	path, err := ParsePath(filePath)
	if err != nil {
		return err
	}
	diskPath := d.pathForFile(path.File)
	d.wholeFills.Add(1)
	written, writeErr := d.writeFileWithFinalizeMode(ctx, diskPath, openReader, asyncFinalize, cachePublication{}, fill)
	d.wholeFills.Add(-1)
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
	retired, err := d.beginRangeDelete(ctx, paths)
	if err != nil {
		return err
	}
	defer retired.finish()
	return d.deletePathsAfterRangeRetired(ctx, paths)
}

func (d *DiskCache) deletePathsAfterRangeRetired(ctx context.Context, paths []string) (err error) {
	canonical, err := canonicalFilePaths(paths)
	if err != nil {
		return err
	}
	var deleteErrs []error
	for _, path := range canonical {
		if err := d.removeOnePath(ctx, path); err != nil {
			deleteErrs = append(deleteErrs, err)
		}
	}

	switch len(deleteErrs) {
	case 0:
		return nil
	case 1:
		return deleteErrs[0]
	default:
		return errors.Join(deleteErrs...)
	}
}

func (d *DiskCache) removeOnePath(ctx context.Context, path string) (err error) {
	diskPath := d.pathForFile(path)
	doneUpdate, err := d.startUpdateContext(ctx, diskPath)
	if err != nil {
		return err
	}
	defer doneUpdate()
	if err = os.Remove(diskPath); err != nil {
		if !os.IsNotExist(err) {
			return
		}
		err = nil
	}
	if d.cache.Contains(diskPath) {
		d.preloads.deleted(diskPath)
	}
	d.cache.Delete(ctx, diskPath)

	// A pre-upgrade binary may have left a legacy, unsharded cache file for this
	// path (see the sharding comment on pathForFile). Legacy files are never
	// migrated, but they must still be invalidated on delete: otherwise
	// restoreFromDiskCache's directory walk (triggered by -fs-fix-missing /
	// MO_FS_FIX_MISSING) can later read the orphaned legacy file back and
	// resurrect data that was explicitly deleted.
	if legacyPath := d.legacyPathForFile(path); legacyPath != diskPath {
		if err = os.Remove(legacyPath); err != nil {
			if !os.IsNotExist(err) {
				return
			}
			err = nil
		}
		if d.cache.Contains(legacyPath) {
			d.preloads.deleted(legacyPath)
		}
		d.cache.Delete(ctx, legacyPath)
	}

	return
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
