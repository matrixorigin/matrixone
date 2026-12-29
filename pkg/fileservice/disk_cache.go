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
	"io/fs"
	"math"
	"os"
	pathpkg "path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/lrucache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

type DiskCache struct {
	path               string
	cacheDataAllocator CacheDataAllocator
	perfCounterSets    []*perfcounter.CounterSet

	files openFilePool
	// dirKey is the key of the directory of the cache in diskCacheDirs, set by joinDir.
	dirKey string

	cache        *lrucache.Cache[string, struct{}]
	capacityFunc fscache.CapacityFunc
	preloads     *preloadUsage
	ranges       cachedRanges
	dirEntries   bool
	// held counts the holds on entry directories.
	held dirHolds
	// trash holds the entry directories whose removal failed.
	trash       cacheTrash
	directoryMu sync.RWMutex
	// diskFullEviction is held by the single eviction that responds to
	// disk-full write failures.
	diskFullEviction atomic.Bool
	prefetchRange    prefetchRangeConfig
	objectSplit      objectSplitConfig
	// memoryPrefetchMax is the most bytes of a MemoryPrefetchObject.
	memoryPrefetchMax int64
	prefetched        prefetchedObjects
	// server makes the requests of fills; nil when the cache has no object storage.
	server          *objectStorageServer
	prefetchObjects prefetchObjects
	// wholeFills counts whole-object fills in progress; wholeFileMax is the size of
	// the largest whole-object file written.
	wholeFills   atomic.Int64
	wholeFileMax atomic.Int64
	// writeCopies is the bytes of the temporary files writes copy their bytes into.
	writeCopies atomic.Int64
	writeBudget *cacheWriteBudget
	// wholePublications holds, by range file, the whole-object fills publishing it.
	wholePublications sync.Map
	// statFilesystem overrides statDiskCacheFilesystem in tests.
	statFilesystem func(path string) (diskCacheFilesystemStat, bool)

	// pub publishes the files and entry directories written into the cache.
	pub           publisher
	writeFailures diskCacheWriteFailureState
	fileSync      func(*os.File) error
	load          struct {
		cancel context.CancelFunc
		done   chan struct{}
	}
	hooks diskCacheHooks
	// loadDeletes holds the objects deleted while the cache loads its files.
	loadDeletes         loadDeletes
	retirements         *diskRetirements
	loadComplete        atomic.Bool
	retirementSyncDir   func(string) error
	retirementRetryDone chan struct{}
	closeDrainOnce      sync.Once
	loadWalkDir         func(string, fs.WalkDirFunc) error
	// An LRU eviction unregisters a range before its publisher unlinks it.
	pendingEvictions sync.Map
}

// diskCacheHooks are test-only phase barriers; production instances leave them nil.
type diskCacheHooks struct {
	beforeLoadDirectoryCleanup func(path string)
	beforeCacheTempFileCreate  func()
	// beforeIndexLoadedDirs runs before the entry directories found by the load are
	// indexed, beforeLoadFile before a file found by the load is, and
	// beforeRemoveUnlistedDir before an entry directory the load cannot list is removed.
	beforeIndexLoadedDirs   func()
	beforeLoadFile          func(diskPath string)
	beforeRemoveUnlistedDir func(path string)
	// beforeFilePublication, afterPublicationClaim and afterFilePublication run before a
	// file's publication claim, between it and its caching, and after its caching.
	beforeFilePublication func()
	afterPublicationClaim func()
	afterFilePublication  func()
	// beforeCacheDirFileOpen runs between the files of one entry open.
	beforeCacheDirFileOpen func()
}

func runHook(hook func()) {
	if hook != nil {
		hook()
	}
}

func runPathHook(hook func(path string), path string) {
	if hook != nil {
		hook(path)
	}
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
	return newDiskCache(ctx, path, capacity, perfCounterSets, asyncLoad, cacheDataAllocator, name, "", diskCacheOptions{})
}

type diskCacheOptions struct {
	// dirEntries makes directories named with cacheDirSuffix cache entries
	// (IndexFileCache), never evicted while held, and whose
	// capacity does not follow GlobalDiskCacheSizeHint.
	dirEntries bool
	// prefetchRange sets the prefetch ranges of range reads.
	prefetchRange prefetchRangeConfig
	// objectSplit sets the parts a whole-object download reads at once.
	objectSplit objectSplitConfig
	// memoryPrefetchMax is the most bytes of a MemoryPrefetchObject; 0 is
	// DefaultDiskPrefetchMemoryMax.
	memoryPrefetchMax int64
	// openFilesMax is the most cache files kept open for later reads; 0 is
	// DefaultDiskOpenFilesMax, and less keeps none.
	openFilesMax int
	// Test seams for startup and retirement failure paths.
	retirementSyncDir       func(string) error
	retirementRetryInterval time.Duration
	loadWalkDir             func(string, fs.WalkDirFunc) error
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
	capacityBytes.Set(float64(capacity()))

	capacityFunc := func() int64 {
		// read from global size hint
		if n := GlobalDiskCacheSizeHint.Load(); n > 0 && !opts.dirEntries {
			return n
		}
		// fallback
		c := max(capacity()-ret.trash.bytes.Load(), 0)
		if l := ret.trash.limit.Load(); l >= 0 {
			c = min(c, l)
		}
		return c
	}

	ret = &DiskCache{
		path:                path,
		retirementSyncDir:   opts.retirementSyncDir,
		retirementRetryDone: make(chan struct{}),
		loadWalkDir:         opts.loadWalkDir,
		cacheDataAllocator:  cacheDataAllocator,
		perfCounterSets:     perfCounterSets,
		fileSync:            func(file *os.File) error { return file.Sync() },
		writeBudget:         &processCacheWriteBudget,

		capacityFunc:      capacityFunc,
		dirEntries:        opts.dirEntries,
		prefetchRange:     opts.prefetchRange,
		objectSplit:       opts.objectSplit,
		memoryPrefetchMax: cmp.Or(opts.memoryPrefetchMax, DefaultDiskPrefetchMemoryMax),
		preloads:          newPreloadUsage(),
	}
	if ret.retirementSyncDir == nil {
		ret.retirementSyncDir = syncLocalDir
	}
	if ret.loadWalkDir == nil {
		ret.loadWalkDir = filepath.WalkDir
	}
	ret.trash.limit.Store(-1)

	postSet := func(_ context.Context, path string, _ struct{}, size int64, _ uint64) {
		// The file of a whole object is the one its fill publishes.
		if v, ok := ret.wholePublications.Load(path); ok {
			pub := v.(wholePublication)
			o := pub.download
			ret.preloads.cachedDownload(path, pub.key, o)
			if n := o.creditTo(func(n int64) { ret.preloads.readDownload(path, o, n) }); n > 0 {
				ret.preloads.readDownload(path, o, n)
			}
		}
		ret.ranges.add(ret.path, path)
		inuseBytes.Add(float64(size))
		capacityBytes.Set(float64(capacityFunc()))
	}
	prepareEvict := func(path string, _ struct{}, size int64, _ uint64) func() {
		object := ret.ranges.objectOfFile(path)
		token := &pendingDiskEviction{object: object}
		ret.pendingEvictions.Store(path, token)
		return func() {
			ret.pub.queue(object, queuedJob{"evict", path}, func() error {
				err := ret.removeEvictedFile(path, object, size)
				ret.pendingEvictions.CompareAndDelete(path, token)
				if err == nil {
					err = ret.finishRetirement(object)
				}
				if err != nil {
					logutil.Error("delete disk cache file",
						zap.Any("error", err),
					)
				}
				return err
			})
		}
	}
	postEvict := func(_ context.Context, path string, _ struct{}, size int64, _ uint64) {
		ret.preloads.removed(path, size)
		ret.ranges.remove(path)
		// A read may have cached the file again since it was evicted.
		if ret.cache.Contains(path) {
			ret.ranges.add(ret.path, path)
		}
		inuseBytes.Add(float64(-size))
		capacityBytes.Set(float64(capacityFunc()))
	}
	ret.cache = lrucache.NewWithPrepareEvict(capacityFunc, postSet, nil, prepareEvict, postEvict)
	// Eviction passes over stale ranges and held entry directories.
	ret.cache.SetEvictable(func(path string) bool {
		_, stale := ret.ranges.stale.Load(path)
		return !stale && (!opts.dirEntries || !ret.dirHeld(path))
	})
	ret.files.limit = opts.openFilesMax
	ret.pub.init(ret)
	ret.initWriteFailureState()
	loadCtx, loadCancel := context.WithCancel(ctx)
	ret.load.cancel = loadCancel
	ret.load.done = make(chan struct{})
	ret.loadDeletes.setLoading(true)
	runLoad := func() {
		defer func() {
			loadCancel()
			close(ret.load.done)
		}()
		ret.loadCache(loadCtx)
	}

	if err := ret.joinDir(ctx, openDiskRetirements); err != nil {
		loadCancel()
		ret.pub.cancel()
		return nil, err
	}
	go ret.retryRetirements(ret.pub.ctx, cmp.Or(opts.retirementRetryInterval, retirementRetryInterval))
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

// loadFile indexes the range file at diskPath found at startup, unless its object was
// deleted while the cache loads: the delete may have missed a file not yet indexed, so the
// file is removed instead (see removeLoadedFile). A delete after the file is indexed finds
// it. A file not named as a range file of its size is removed.
func (d *DiskCache) loadFile(ctx context.Context, diskPath string, info fs.FileInfo) {
	objectPath, _, _, ok := parseRangeFile(d.path, diskPath, info.Size())
	if !ok {
		_ = os.Remove(diskPath)
		return
	}
	runPathHook(d.hooks.beforeLoadFile, diskPath)
	if d.retirements.has(objectPath) {
		d.removeLoadedFile(objectPath, diskPath, info)
		return
	}
	if !d.indexLoadedFile(ctx, objectPath, diskPath, info) {
		d.removeLoadedFile(objectPath, diskPath, info)
	}
}

// indexLoadedFile indexes the file at diskPath found at startup and reports true, unless
// the object at objectPath was deleted while the cache loads.
func (d *DiskCache) indexLoadedFile(ctx context.Context, objectPath, diskPath string, info fs.FileInfo) bool {
	stripe := d.loadDeletes.stripe(objectPath)
	stripe.RLock()
	defer stripe.RUnlock()
	if d.loadDeletes.has(objectPath) || d.retirements.has(objectPath) {
		return false
	}
	d.cache.SetOldest(ctx, diskPath, struct{}{}, int64(fileSize(info)))
	return true
}

// removeLoadedFile has the publisher remove the file at diskPath of the object at
// objectPath, found at startup, while it is not indexed and is still the file info
// describes.
func (d *DiskCache) removeLoadedFile(objectPath, diskPath string, info fs.FileInfo) {
	// The observed inode may already have been replaced. Only its
	// publisher may mark it stale, after checking it is still the file
	// observed by the loader. Intents begun during load require a physical
	// namespace proof, even when the initial scan completes successfully.
	d.pub.queue(objectPath, queuedJob{"unload", diskPath}, func() error {
		if !d.cache.Contains(diskPath) && sameFileAt(info, diskPath) {
			if d.retirements.has(objectPath) {
				d.ranges.retire(diskPath, objectPath)
				return d.removeRange(diskPath, objectPath)
			}
			_ = os.Remove(diskPath)
			d.files.changed(diskPath)
		}
		return nil
	})
}

// sameFileAt reports whether info describes the file at path.
func sameFileAt(info fs.FileInfo, path string) bool {
	cur, err := os.Lstat(path)
	return err == nil && os.SameFile(info, cur)
}

// reindexRead reports whether the cache file at diskPath that a read opened and the cache
// does not hold may be read, and has the publisher index it while it is still that file.
// Only a file the cache has not loaded yet is: once the cache loads its files, a file it
// does not hold was evicted or deleted. As in loadFile, a file of an object deleted while
// the cache loads is neither read nor indexed: the delete may have missed it.
func (d *DiskCache) reindexRead(ctx context.Context, diskPath, objectPath string, file *os.File) (bool, error) {
	if !d.loadDeletes.isLoading() || d.loadDeletes.has(objectPath) || d.retirements.has(objectPath) {
		return false, nil
	}
	LogEvent(ctx, str_disk_cache_file_stat_begin)
	stat, err := file.Stat()
	LogEvent(ctx, str_disk_cache_file_stat_end)
	if err != nil {
		return false, err
	}
	d.pub.queue(objectPath, queuedJob{"reindex", diskPath}, func() error {
		// As in indexLoadedFile, a delete of the object waits for the indexing, or the
		// indexing sees the delete.
		stripe := d.loadDeletes.stripe(objectPath)
		stripe.RLock()
		defer stripe.RUnlock()
		if !d.cache.Contains(diskPath) && d.loadDeletes.isLoading() && !d.loadDeletes.has(objectPath) && !d.retirements.has(objectPath) &&
			sameFileAt(stat, diskPath) {
			d.cache.Set(context.Background(), diskPath, struct{}{}, fileSize(stat))
		}
		return nil
	})
	return true, nil
}

func (d *DiskCache) loadCache(ctx context.Context) {
	d.loadComplete.Store(false)
	d.loadDeletes.setLoading(true)
	defer func() {
		d.loadDeletes.setLoading(false)
		if ctx.Err() == nil {
			d.recoverRetirements()
		}
	}()
	t0 := time.Now()
	d.startLoading()
	var incomplete atomic.Bool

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
						if os.IsPermission(err) {
							if !os.IsNotExist(err) {
								incomplete.Store(true)
							}
							d.removeUnlistedDir(ctx, work.Path)
							continue
						}
						if err != nil {
							if !os.IsNotExist(err) {
								incomplete.Store(true)
							}
							continue // ignore
						}
						info, err := work.Entry.Info()
						if err != nil {
							if !os.IsNotExist(err) {
								incomplete.Store(true)
							}
							continue // ignore
						}
						d.loadingDir(work.Path, size)
						dirsMu.Lock()
						dirs = append(dirs, loadedDir{path: work.Path, size: size, lastUse: info.ModTime()})
						dirsMu.Unlock()
						continue
					}
					info, err := work.Entry.Info()
					if err != nil {
						if !os.IsNotExist(err) {
							incomplete.Store(true)
						}
						continue // ignore
					}
					d.loadFile(ctx, work.Path, info)
				}
			}
		}()
	}

	var numFiles, numCacheFiles, numTempFiles, numDeleted int

	walkErr := d.loadWalkDir(d.path, func(path string, entry os.DirEntry, err error) error {
		if ctx.Err() != nil {
			return fs.SkipAll
		}
		numFiles++
		if err != nil {
			if !os.IsNotExist(err) {
				incomplete.Store(true)
			}
			return nil //ignore
		}

		if entry.IsDir() {
			if path == filepath.Join(d.path, cacheRetirementDir) {
				return fs.SkipDir
			}
			if path == d.path {
				return nil
			}
			switch name := entry.Name(); {
			case !d.dirEntries:
			case strings.HasSuffix(name, cacheDirTrashSuffix):
				_ = d.removeTrash(path, trashSize(path))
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
			d.removeEmptyDirectory(path)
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
	d.loadingDir("", 0)
	d.loadComplete.Store(ctx.Err() == nil && walkErr == nil && !incomplete.Load())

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

func (d *DiskCache) Read(ctx context.Context, vector *IOVector) error {
	return d.read(ctx, vector, nil)
}

func (d *DiskCache) read(ctx context.Context, vector *IOVector, fill *readDecodeFill) (err error) {
	if vector.Policy.Any(SkipDiskCacheReads) {
		return nil
	}

	var numHit, numRead, numOpenIOEntry, numError int64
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

	path, err := vector.cachePath()
	if err != nil {
		return err
	}
	if d.retirements.hasAny() && d.retirements.has(d.objectKey(path.File)) {
		return nil
	}

	wait := ReadWaitTrackerFromContext(ctx)
	openedFiles := make(map[string]openedDiskCacheFile)
	defer func() {
		LogEvent(ctx, str_close_disk_files_begin)
		for _, opened := range openedFiles {
			d.files.close(opened)
		}
		LogEvent(ctx, str_close_disk_files_end)
	}()

	var key string
	objectKey := func() string {
		if key == "" {
			key = d.objectKey(path.File)
		}
		return key
	}
	openPath := func(diskPath string) (opened openedDiskCacheFile, newlyOpened bool, ok bool) {
		if opened, ok = openedFiles[diskPath]; ok {
			return opened, false, true
		}
		if _, stale := d.ranges.stale.Load(diskPath); stale {
			return openedDiskCacheFile{}, false, false
		}
		start := wait.Start()
		opened, ok = d.files.open(ctx, diskPath)
		wait.Stop(start)
		if !ok {
			if d.cache.Contains(diskPath) {
				d.cachedFileExists(ctx, diskPath)
			}
			return openedDiskCacheFile{}, false, false
		}
		openedFiles[diskPath] = opened
		return opened, true, true
	}
	closePath := func(diskPath string) {
		if opened, ok := openedFiles[diskPath]; ok {
			d.files.close(opened)
			delete(openedFiles, diskPath)
		}
	}
	// holdPath returns the file the read opened at diskPath, holding it until release: a
	// file kept open gets one more hold; another one leaves the read, which opens it
	// again when it needs it.
	holdPath := func(diskPath string) (file *os.File, release func()) {
		opened := openedFiles[diskPath]
		if opened.kept != nil {
			d.files.hold(opened.kept)
			return opened.file, func() { d.files.release(opened.kept) }
		}
		delete(openedFiles, diskPath)
		return opened.file, func() { _ = opened.file.Close() }
	}
	// streamFrom gives entry, which takes its bytes only as a stream, a stream of the
	// sections of the cache files at diskPaths, which it holds until it closes, when every
	// file holds its section. It reports whether it did.
	streamFrom := func(entry *IOEntry, diskPaths []string, sections []fileSection) bool {
		for i, s := range sections {
			stat, err := openedFiles[diskPaths[i]].file.Stat()
			if err != nil || stat.Size() < s.off+s.size {
				return false
			}
		}
		at := make(sectionsAt, len(sections))
		releases := make([]func(), len(sections))
		for i, s := range sections {
			file, release := holdPath(diskPaths[i])
			at[i], releases[i] = io.NewSectionReader(file, s.off, s.size), release
		}
		*entry.ReadCloserForRead = heldStream(at, entry.Size, func() {
			for _, release := range releases {
				release()
			}
		})
		return true
	}

	vector.downloadTimedOut = false
	var downloadWait downloadReadWait
	fillEntry := func(entry *IOEntry) error {
		LogEvent(ctx, str_disk_cache_fill_entry_begin)
		defer LogEvent(ctx, str_disk_cache_fill_entry_end)

		if entry.done {
			return nil
		}
		if entry.Size == 0 {
			return &failingReadError{err: moerr.NewEmptyRangeNoCtx(path.File)}
		}
		if entry.Size < 0 {
			// ignore size unknown entry
			return nil
		}

		numRead++

		var opened openedDiskCacheFile
		var openedOK bool

		// entry file
		diskPath := d.pathForIOEntry(path.File, *entry)
		if f, newlyOpened, ok := openPath(diskPath); ok {
			if newlyOpened {
				numOpenIOEntry++
			}
			opened = f
			openedOK = true
		}

		var downloading bool
		// rangeOffset is where the entry starts in the cached range it is read from.
		var rangeOffset int64
		// Published ranges are read before a fill is joined; when the join finds no fill,
		// they are read again, as a fill publishes before it leaves the registry. The
		// reads of a download join no other, nor does a streamed entry.
		joinable := !isDownload(ctx) && !entry.streams()
		for pass := 0; ; pass++ {
			// try a cached range that contains the entry
			for tried := []string(nil); !openedOK; {
				r, ok := d.ranges.containing(objectKey(), entry.Offset, entry.Size, tried)
				if !ok {
					break
				}
				tried = append(tried, r.diskPath)
				if !d.cache.Contains(r.diskPath) {
					d.ranges.remove(r.diskPath)
					continue
				}
				f, newlyOpened, ok := openPath(r.diskPath)
				if !ok {
					continue
				}
				if newlyOpened {
					numOpenIOEntry++
				}
				diskPath, opened, openedOK = r.diskPath, f, true
				rangeOffset = entry.Offset - r.offset
			}

			// try cached ranges that hold the entry together
			if !openedOK {
				if rs, ok := d.ranges.covering(objectKey(), entry.Offset, entry.Size); ok && len(rs) > 1 {
					readers := make([]io.Reader, 0, len(rs))
					paths := make([]string, 0, len(rs))
					sections := make([]fileSection, 0, len(rs))
					pos, end := entry.Offset, entry.Offset+entry.Size
					for _, r := range rs {
						if !d.cache.Contains(r.diskPath) {
							d.ranges.remove(r.diskPath)
							readers = nil
							break
						}
						f, newlyOpened, ok := openPath(r.diskPath)
						if !ok {
							readers = nil
							break
						}
						if newlyOpened {
							numOpenIOEntry++
						}
						next := min(r.offset+r.size, end)
						readers = append(readers, io.NewSectionReader(f.file, pos-r.offset, next-pos))
						paths = append(paths, r.diskPath)
						sections = append(sections, fileSection{off: pos - r.offset, size: next - pos})
						pos = next
					}
					if readers != nil && entry.streamsOnly() && streamFrom(entry, paths, sections) {
						for _, r := range rs {
							d.cache.Get(ctx, r.diskPath)
						}
						entry.done = true
						entry.fromCache = d
						numHit++
						return nil
					}
					if readers != nil {
						if done, err := fill.beforeRead(ctx, vector, entry); err != nil || done {
							return err
						}
						if local, err := d.readEntryFrom(ctx, entry, io.MultiReader(readers...)); err != nil {
							if local != nil {
								for _, r := range rs {
									d.dropCachedRange(objectKey(), r.diskPath, openedFiles[r.diskPath].file)
									closePath(r.diskPath)
								}
							}
							return err
						}
						for _, r := range rs {
							d.cache.Get(ctx, r.diskPath)
						}
						entry.done = true
						entry.fromCache = d
						numHit++
						return nil
					}
				}
			}

			if openedOK || pass > 0 || !joinable {
				break
			}
			var filled bool
			downloading, filled, err = d.readFromDownload(ctx, objectKey(), &downloadWait, entry, vector, fill)
			if err != nil {
				return err
			}
			if entry.done && !filled {
				return nil
			}
			if filled {
				entry.done = true
				entry.fromCache = d
				numHit++
				return nil
			}
			if downloading {
				break
			}
		}

		if !openedOK && downloading {
			// The fill the read joined stopped without these bytes.
			vector.fillStopped = true
			return nil
		}

		if !openedOK {
			// no file available
			return nil
		}
		if done, err := fill.beforeRead(ctx, vector, entry); err != nil || done {
			return err
		}
		file := opened.file

		LogEvent(ctx, str_disk_cache_update_states_begin)
		if _, ok := d.cache.Get(ctx, diskPath); !ok {
			readable, err := d.reindexRead(ctx, diskPath, objectKey(), file)
			if err != nil {
				return err
			}
			if !readable {
				return nil
			}
		}
		LogEvent(ctx, str_disk_cache_update_states_end)

		readOffset, readSize := rangeOffset, entry.Size
		// Only a file from the object's start can be its whole object.
		if readOffset == entry.Offset {
			d.preloads.read(diskPath, entry.Size)
		}
		if entry.streamsOnly() && streamFrom(entry, []string{diskPath}, []fileSection{{off: readOffset, size: readSize}}) {
			entry.done = true
			entry.fromCache = d
			numHit++
			return nil
		}
		// Reads of a file kept open share it, so each reads at its own offset. A file that
		// fails the read, an entry's or a range's, is removed.
		if local, err := d.readEntryFrom(ctx, entry, io.NewSectionReader(file, readOffset, readSize)); err != nil {
			if local != nil {
				d.dropCachedRange(objectKey(), diskPath, file)
				closePath(diskPath)
			}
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
			// A failed read of object storage by a download the read joined, and an error
			// of the entry, fail the read; an error of the cache itself is ignored.
			var failing *failingReadError
			if errors.As(err, &failing) {
				return failing.err
			}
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

// Update has the publisher publish the entries of vector the cache does not hold; unless
// async is set, it waits for their publications.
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

	if vector.Policy.Any(SkipDiskCacheWrites) || vector.diskSource.isTripped() {
		return nil
	}

	path, err := vector.cachePath()
	if err != nil {
		return err
	}
	if d.wholeFill(d.objectKey(path.File), false) != nil {
		// The fill of the whole object caches it.
		return nil
	}

	for _, entry := range vector.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(entry.Data) == 0 || entry.streams() {
			// no data, or data a stream entry did not read
			continue
		}
		if entry.Size < 0 {
			// ignore size unknown entry
			continue
		}
		if entry.fromCache == d || entry.inPrefetchRange {
			// no need to update
			continue
		}

		diskPath := d.pathForIOEntry(path.File, entry)
		if err := d.writeEntry(ctx, d.objectKey(path.File), diskPath, entry, async, vector.diskSource); err != nil && !async {
			return err
		}
	}

	return nil
}

// writeEntry writes entry, of the object with key, to a file and has the publisher publish
// it. Unless async is set, it waits for the publication.
func (d *DiskCache) writeEntry(ctx context.Context, key, diskPath string, entry IOEntry, async bool, parent *fence) error {
	_, err := d.writeFileTo(ctx, diskPath, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(entry.Data)), nil
	}, async, notWholeFill, nil, diskFillTarget{d: d, diskPath: diskPath}, key, parent)
	if err != nil {
		return d.observeWriteResult(diskPath, err)
	}
	return nil
}

func (d *DiskCache) removeEmptyDirectory(path string) {
	runPathHook(d.hooks.beforeLoadDirectoryCleanup, path)
	d.directoryMu.Lock()
	defer d.directoryMu.Unlock()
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

func (d *DiskCache) createCacheTempFile(dir string) (*os.File, error) {
	d.directoryMu.RLock()
	defer d.directoryMu.RUnlock()
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	runHook(d.hooks.beforeCacheTempFileCreate)
	return os.CreateTemp(dir, "*"+cacheFileTempSuffix)
}

// writeFileTo writes the file of diskPath, of the object with key object, and has the
// publisher of target publish it. Unless async is set, it waits for the publication;
// written reports that the file was published, or, under async, queued.
func (d *DiskCache) writeFileTo(
	ctx context.Context,
	diskPath string,
	openReader func(context.Context) (io.ReadCloser, error),
	async bool,
	fill wholeFill,
	objectSize objectLayout,
	target fillTarget,
	object string,
	parent *fence,
) (written bool, err error) {
	callerCtx := ctx
	defer func() {
		target.cache().evictForDiskFull(callerCtx, err)
	}()
	// A whole-object download is a FilePrefetchObject.
	var whole *cacheFill
	if fill == storageFill {
		_, index := target.(indexFillTarget)
		whole = d.newWholeObject(ctx, diskPath, index)
		defer func() { whole.endWhole(err) }()
	}
	if target.held(ctx) {
		return false, nil
	}
	pub := &target.cache().pub
	fenceKey := object
	if t, ok := target.(indexFillTarget); ok {
		fenceKey = t.dir
	}
	fc, ok := pub.beginFenced(fenceKey)
	if !ok {
		return false, nil
	}
	fc.parent = parent
	if t, ok := target.(*wholeFillTarget); ok {
		t.fence = fc
	}
	w := fileWrite{pub: pub, fence: fc, fenceKey: fenceKey}
	defer func() { d.endFileWrite(diskPath, &w, &err) }()
	// The size of a whole object the disk cache knows is its end before it registers; one
	// its layout learns, after.
	var splitAt int64
	var sized func(int64)
	if fill == storageFill {
		if size, ok := d.prefetched.size(diskPath); ok {
			whole.endAt(size)
		}
		var ok bool
		if ok, err = whole.admitWhole(fc); !ok {
			return false, err
		}
		if fillOf(ctx) != whole {
			ctx = whole.ctx
		}
		splitAt = whole.sizeFrom(objectSize)
		t, isWhole := target.(*wholeFillTarget)
		sized = func(size int64) {
			d.prefetched.storeFenced(diskPath, size, fc)
			if isWhole {
				t.sizeAt(size)
			}
		}
		if end := whole.objectEnd(); end != math.MaxInt64 {
			sized(end)
		}
	}

	p := fillOf(ctx)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// The size of a whole object is known from here.
	if target.held(ctx) {
		return false, nil
	}
	// When the process budget is already full, avoid starting an optional
	// download just to discard it on its first write. The writer itself
	// takes the reservation before every write, including concurrent fills.
	if d.writeBudget.used.Load() >= d.writeBudget.limit {
		return false, nil
	}

	// write data
	f, err := target.createTemp()
	if err != nil {
		return false, err
	}
	writer := &cacheFileWriter{file: f, budget: d.writeBudget, fileSync: d.fileSync}
	w.writer = writer
	var download *objectDownload
	var dst io.Writer = writer
	if fill != notWholeFill {
		// The fill of ctx, or one of the bytes the write path holds.
		own := p
		if own == nil {
			own = d.newContentFill(diskPath)
		}
		download = newObjectDownload(f.Name(), nil)
		w.download = download
		if t, ok := target.(*wholeFillTarget); ok {
			t.download = download
		}
		if !d.startDownload(own, download, fc) {
			download.end(false)
			download.retire()
			return false, nil
		}
		w.finish = func() { d.finishDownload(download, own) }
		own.started(download)
		var to io.Writer = writer
		if fill == contentFill {
			w.staged = &stagedCopy{d: d, w: writer}
			to = w.staged
		}
		dst = downloadProgressWriter{w: to, download: download}
	}

	n, err := d.copyFrom(ctx, openReader, writer, dst, download, whole, splitAt, sized)
	if errors.Is(err, errStagingFull) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	if t, ok := target.(*wholeFillTarget); ok {
		if !t.place(ctx, n) {
			return false, nil
		}
		object = t.key
	}
	if download != nil && fill != rangeFill {
		target.noteWritten(n)
	}
	if whole != nil {
		object = diskPath
	}
	if t, ok := target.(indexFillTarget); ok {
		object = t.dir
	}
	if fc.isTripped() {
		return false, nil
	}

	finish, staged := w.finish, w.staged
	job := &publication{
		diskPath: diskPath,
		object:   object,
		publish: func(ctx context.Context) (bool, error) {
			err := d.finalizeFileTo(ctx, diskPath, writer, func() bool { return pub.claimFenced(fc) }, target, fc, object)
			return err == nil, err
		},
		release: func() error {
			err := writer.cleanup(download)
			staged.release()
			pub.unfence(fenceKey, fc)
			if finish != nil {
				finish()
			}
			return err
		},
	}
	if !async {
		job.done = make(chan publishResult, 1)
	}
	if !pub.submit(ctx, job) {
		return false, ctx.Err()
	}
	w = fileWrite{}
	if whole != nil {
		d.prefetchObjects.mu.Lock()
		whole.handedOff = true
		d.prefetchObjects.mu.Unlock()
	}
	if async {
		return true, nil
	}
	return pub.wait(ctx, job)
}

// copyFrom copies the bytes openReader opens into f, through dst, noting the progress of
// download when set; the bytes of whole, a whole-object download, through copyWhole.
func (d *DiskCache) copyFrom(
	ctx context.Context,
	openReader func(context.Context) (io.ReadCloser, error),
	f *cacheFileWriter,
	dst io.Writer,
	download *objectDownload,
	whole *cacheFill,
	splitAt int64,
	sized func(int64),
) (n int64, err error) {
	readCtx, idle := newIdleReader(ctx)
	defer idle.Close()
	if download != nil {
		defer download.idle.add(idle)()
	}
	from, err := idle.open(func() (io.ReadCloser, error) { return openReader(readCtx) })
	if err != nil {
		err = &diskCacheSourceError{err: err}
		if download != nil {
			download.endWith(false, sourceFailure(readCtx, err))
		}
		return 0, err
	}
	defer from.Close()
	source := &diskCacheSourceReader{Reader: idle}

	if src, ok := from.(*objectSource); ok && download != nil {
		if whole != nil {
			n, err = d.copyWhole(readCtx, f, download, src, whole, splitAt, sized)
		} else {
			end := int64(-1)
			if src.end >= 0 {
				end = src.end - src.start
			}
			n, err = copyPart(readCtx, f, download, src, 0, 0, end)
		}
	} else {
		if download != nil {
			download.begin(0)
		}
		var buf []byte
		put := ioBufferPool.Get(&buf)
		defer put.Put()
		n, err = io.CopyBuffer(dst, source, buf)
		if err != nil && source.err != nil {
			err = &diskCacheSourceError{err: source.err}
		}
	}
	if download != nil {
		download.endWith(err == nil, sourceFailure(readCtx, err))
	}
	return n, err
}

// sourceFailure returns err when it is a failed read of object storage by a fill whose
// context readCtx did not end: it fails the reads waiting for the fill with the error of
// object storage itself, as a read of their own would. A fill stopped (idle, delete,
// close, its query) leaves them to read their own bytes.
func sourceFailure(readCtx context.Context, err error) error {
	var source *diskCacheSourceError
	if err == nil || readCtx.Err() != nil || !errors.As(err, &source) || sourceStopped(err) {
		return nil
	}
	return source.err
}

// sourceErrorRoot follows single-error wrappers. A join remains a distinct
// error because one sentinel cannot account for its other causes.
func sourceErrorRoot(err error) error {
	for next := errors.Unwrap(err); next != nil; next = errors.Unwrap(err) {
		err = next
	}
	return err
}

func isJoinedSourceError(err error) bool {
	_, joined := sourceErrorRoot(err).(interface{ Unwrap() []error })
	return joined
}

func isSingleSourceError(err, target error) bool {
	root := sourceErrorRoot(err)
	_, joined := root.(interface{ Unwrap() []error })
	return !joined && errors.Is(root, target)
}

// sourceStopped reports whether err ends a source without failing the reads of its
// bytes: it was canceled, sent no bytes within the idle timeout, or ended short of its
// range, so the reads read their own bytes.
func sourceStopped(err error) bool {
	root := sourceErrorRoot(err)
	_, joined := root.(interface{ Unwrap() []error })
	return !joined && (errors.Is(root, context.Canceled) || errors.Is(root, errSourceIdle) || errors.Is(root, errSourceShort))
}

// fileWrite is what a write of a cache file holds until it hands the file to its
// publisher.
type fileWrite struct {
	pub *publisher // the publisher the write began a publication of
	// fence is the fence of the publication, of the object fenceKey.
	fence    *fence
	fenceKey string
	// staged charges the bytes of file to the write copies of the disk cache.
	staged   *stagedCopy
	writer   *cacheFileWriter
	download *objectDownload
	// finish ends the download of the file, once the file is published or dropped.
	finish func()
}

// endFileWrite releases what w holds, joining the errors into err.
func (d *DiskCache) endFileWrite(diskPath string, w *fileWrite, err *error) {
	if w.writer != nil {
		d.mergeWriteCleanupError(diskPath, err, w.writer.cleanup(w.download))
	}
	w.staged.release()
	if w.fence != nil {
		w.pub.unfence(w.fenceKey, w.fence)
	}
	if w.finish != nil {
		w.finish()
	}
	if w.pub != nil {
		w.pub.end()
	}
}

// stagedCopy writes the bytes of a write into a cache file, charging them to the write
// copies of d; a write that would take them past the capacity of d fails with
// errStagingFull.
type stagedCopy struct {
	d *DiskCache
	w io.Writer
	n int64
}

func (c *stagedCopy) Write(p []byte) (int, error) {
	if c.d.writeCopies.Add(int64(len(p))) > c.d.capacityFunc() {
		c.d.writeCopies.Add(-int64(len(p)))
		return 0, errStagingFull
	}
	n, err := c.w.Write(p)
	c.n += int64(len(p))
	return n, err
}

// release frees the bytes c charged.
func (c *stagedCopy) release() {
	if c == nil {
		return
	}
	c.d.writeCopies.Add(-c.n)
	c.n = 0
}

// errStagingFull drops an optional cache file whose bytes do not fit a staging budget.
var errStagingFull error = stagingFullError{}

type stagingFullError struct{}

func (stagingFullError) Error() string { return "disk cache staging budget full" }

// finalizeFileTo makes f durable, makes room for it and publishes it into target once
// claimPublication holds.
func (d *DiskCache) finalizeFileTo(
	ctx context.Context,
	diskPath string,
	writer *cacheFileWriter,
	claimPublication func() bool,
	target fillTarget,
	fc *fence,
	object string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f := writer.file
	if err := writer.sync(func() error { return d.fileSync(f) }); err != nil {
		return err
	}
	// Sync is an uninterruptible syscall on the supported platforms. Recheck
	// cancellation after it returns so Close cannot publish a cache file after the cache
	// has entered its terminal generation.
	if err := ctx.Err(); err != nil {
		return err
	}
	tempPath := f.Name()
	if err := f.Close(); err != nil {
		return err
	}
	// The size is read after Close, which frees blocks preallocated past the file's end.
	stat, err := os.Stat(tempPath)
	if err != nil {
		return err
	}
	size := fileSize(stat)
	target.reserve(ctx, size)
	runHook(d.hooks.beforeFilePublication)
	if !claimPublication() {
		return context.Canceled
	}
	runHook(d.hooks.afterPublicationClaim)
	// A range file is indexed only while fc is not tripped; one published once it is, is
	// removed.
	var rangePath string
	switch t := target.(type) {
	case diskFillTarget:
		rangePath = t.diskPath
	case *wholeFillTarget:
		rangePath = t.diskPath
	}
	if rangePath != "" {
		d.ranges.fence(rangePath, object, fc)
		defer d.ranges.unfence(rangePath)
	}
	if err := target.publish(ctx, tempPath, size, fc); err != nil {
		if rangePath != "" {
			d.ranges.restore(rangePath)
		}
		return err
	}
	if rangePath != "" && fc.isTripped() {
		_ = d.removeRange(rangePath, object)
		return context.Canceled
	}
	if rangePath != "" && d.retirements.has(object) {
		// A fresh range can atomically replace an old physical extent.
		// Confirm the replacement before clearing the durable intent.
		if err := d.syncRemovedCacheParent(rangePath); err != nil {
			d.ranges.retire(rangePath, object)
			return err
		}
		if err := d.finishRetirement(object); err != nil {
			return err
		}
	}
	runHook(d.hooks.afterFilePublication)

	return nil
}

// Flush waits until every publication begun is published or dropped, or ctx ends.
func (d *DiskCache) Flush(ctx context.Context) {
	d.pub.flush(ctx)
}

const (
	cacheFileSuffix = ".mofscache"
	// A range file is named rangeFilePrefix, its offset in lowercase hexadecimal, "-",
	// its size in lowercase hexadecimal, rangeFileSeparator, its object path and
	// cacheFileSuffix.
	rangeFilePrefix     = "r"
	rangeFileSeparator  = "_"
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
	// FNV-1a, 32 bit.
	h := uint32(2166136261)
	for i := 0; i < len(path); i++ {
		h ^= uint32(path[i])
		h *= 16777619
	}
	h %= diskCacheShardCount
	const digits = "0123456789abcdef"
	var shard [diskCacheShardHexDigits]byte
	for i := len(shard) - 1; i >= 0; i-- {
		shard[i] = digits[h&0xf]
		h >>= 4
	}
	return string(shard[:])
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
	if entry.Size < 0 {
		panic("should not cache size -1 entry")
	}
	// Different spellings of the same object path (for example "foo/./bar"
	// and "foo/bar") must land on the same disk path, or a delete issued
	// with one spelling leaves a stale entry reachable under another.
	// filepath.Join below already cleans the "N-N..." component,
	// so the shard has to be derived from the same cleaned form or the two
	// spellings would be sharded apart even though the filename collides.
	path = pathpkg.Clean(path)
	const sep = string(filepath.Separator)
	osPath := toOSPath(path)
	dir := diskCacheShard(path)
	if d.path != "" {
		dir = d.path + sep + dir
	}
	var digits [2 * 17]byte
	hex := strconv.AppendInt(digits[:0], entry.Offset, 16)
	hex = append(hex, '-')
	hex = strconv.AppendInt(hex, entry.Size, 16)
	var b strings.Builder
	b.Grow(len(dir) + len(sep) + len(rangeFilePrefix) + len(hex) + len(rangeFileSeparator) + len(osPath) + len(cacheFileSuffix))
	b.WriteString(dir)
	b.WriteString(sep)
	b.WriteString(rangeFilePrefix)
	b.Write(hex)
	b.WriteString(rangeFileSeparator)
	b.WriteString(osPath)
	b.WriteString(cacheFileSuffix)
	return filepath.Clean(b.String())
}

// removeEvictedFile removes, on the publisher, the file of size bytes at path of object,
// evicted, unless path was indexed again. A file it cannot remove is put back in the
// cache, stale.
func (d *DiskCache) removeEvictedFile(path, object string, size int64) error {
	if d.cache.Contains(path) {
		return nil
	}
	if d.dirEntries && strings.HasSuffix(path, cacheDirSuffix) {
		err := d.removeEvictedDir(path, size)
		if err == nil && d.retirements.has(object) {
			err = d.syncRemovedCacheParent(path)
			if err != nil {
				d.ranges.markStale(path, object)
			}
		}
		return err
	}
	err := os.Remove(path)
	d.files.changed(path)
	if err != nil && !os.IsNotExist(err) {
		d.ranges.retire(path, object)
		d.cache.Set(context.Background(), path, struct{}{}, size)
		return err
	}
	if d.retirements.has(object) {
		if err := d.syncRemovedCacheParent(path); err != nil {
			d.ranges.retire(path, object)
			d.cache.Set(context.Background(), path, struct{}{}, size)
			return err
		}
	}
	d.ranges.stale.Delete(path)
	if err == nil {
		metric.FSDiskCacheEvictCounter.Add(1)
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
	async bool,
) error {
	return d.fillFile(ctx, filePath, openReader, async, storageFill, nil)
}

// setFileContent caches content already in memory as the whole object of filePath.
func (d *DiskCache) setFileContent(
	ctx context.Context,
	filePath string,
	content []byte,
	async bool,
) error {
	return d.fillFile(ctx, filePath, func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(content)), nil
	}, async, contentFill, nil)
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
	// rangeFill downloads a range of an object from object storage.
	rangeFill
)

// fillFile caches the whole object of filePath read through openReader; objectSize, when
// set, returns the object's size before a download starts, so a large object downloads
// as parts.
func (d *DiskCache) fillFile(
	ctx context.Context,
	filePath string,
	openReader func(context.Context) (io.ReadCloser, error),
	async bool,
	fill wholeFill,
	objectSize objectLayout,
) error {
	return d.fillFileTo(ctx, filePath, openReader, async, fill, objectSize, nil, nil)
}

// fillFileTo fills the file of the object at filePath and has it published into target,
// the disk cache when nil; unless async is set, it waits for the publication.
func (d *DiskCache) fillFileTo(
	ctx context.Context,
	filePath string,
	openReader func(context.Context) (io.ReadCloser, error),
	async bool,
	fill wholeFill,
	objectSize objectLayout,
	target fillTarget,
	parent *fence,
) error {
	path, err := ParsePath(filePath)
	if err != nil {
		return err
	}
	diskPath := d.objectKey(path.File)
	// Only a fill published into the disk cache takes its room.
	if target == nil {
		target = d.newWholeFillTarget(ctx, path.File)
		d.wholeFills.Add(1)
		defer d.wholeFills.Add(-1)
	}
	// The publisher observes the result of a publication.
	if _, err = d.writeFileTo(ctx, diskPath, openReader, async, fill, objectSize, target, diskPath, parent); err != nil {
		return d.observeWriteResult(diskPath, err)
	}
	return nil
}

// DeletePaths makes the entries of every path of paths unreadable at once and has the
// publisher remove their files without waiting for it; see clearPath. It may wait for
// room in the publisher's queue until ctx ends, and then queues the sweep; see
// removeLater.
func (d *DiskCache) DeletePaths(ctx context.Context, paths []string) error {
	canonical, err := canonicalFilePaths(paths)
	if err != nil {
		return err
	}
	release, err := d.prepareRetirement(canonical)
	if err != nil {
		return err
	}
	return d.deletePrepared(ctx, canonical, release)
}

func (d *DiskCache) deletePrepared(ctx context.Context, canonical []string, release func()) error {
	keys := make([]string, len(canonical))
	for i, path := range canonical {
		keys[i] = d.clearPath(path)
	}
	if release != nil {
		release()
	}
	for _, key := range keys {
		d.pub.removeRangesLater(ctx, key)
	}
	return nil
}

// clearPath stops the fills of the object at path without waiting for them, trips the
// fences of its publications begun, forgets its prefetched size and makes its cached
// ranges stale, so no read opens them. It returns the object's key for the publisher.
func (d *DiskCache) clearPath(path string) string {
	key := d.objectKey(path)
	d.loadDeletes.deleted(key)
	d.pub.trip(key)
	d.stopFills(key)
	d.prefetched.forget(key)
	d.ranges.retireAll(key)
	return key
}

// removeRanges removes the cached ranges of the object with key, stale or not, each one
// whatever the others return, and returns their errors joined. A range whose file is not
// removed stays in the cache, stale.
func (d *DiskCache) removeRanges(key string) error {
	return d.removeRangesBatch([]string{key})
}

// removeRangesBatch runs with publisher ownership of every object in keys.
// Unlink first, then sync each affected parent once; do not forget a stale
// range (or its durable intent) until that range's namespace is durable.
// In particular, an error for one directory must not clear any of its
// objects' retirement intents, even when their physical unlink succeeded.
func (d *DiskCache) removeRangesBatch(keys []string) error {
	objects := make(map[string]struct{}, len(keys))
	paths := make(map[string]string)
	for _, key := range keys {
		objects[key] = struct{}{}
		for _, r := range d.ranges.of(key) {
			paths[r.diskPath] = key
		}
	}
	d.ranges.stale.Range(func(path, key any) bool {
		if _, ok := objects[key.(string)]; ok {
			paths[path.(string)] = key.(string)
		}
		return true
	})

	type removedRange struct{ path, key string }
	parents := make(map[string][]removedRange)
	failed := make(map[string]bool)
	var errs []error
	for path, key := range paths {
		if err := d.unlinkRange(path, key); err != nil {
			failed[key] = true
			errs = append(errs, err)
			continue
		}
		// Explicit delete jobs always establish removal durability, even
		// if an earlier job has already cleared an intent in the meantime.
		parent := filepath.Dir(path)
		parents[parent] = append(parents[parent], removedRange{path, key})
	}
	for _, ranges := range parents {
		if err := d.syncRemovedCacheParent(ranges[0].path); err != nil {
			errs = append(errs, err)
			for _, r := range ranges {
				d.ranges.retire(r.path, r.key)
				failed[r.key] = true
			}
			continue
		}
		for _, r := range ranges {
			d.forgetRange(r.path, true)
		}
	}
	for key := range objects {
		if !failed[key] {
			errs = append(errs, d.finishRetirement(key))
		}
	}
	return errors.Join(errs...)
}

// unlinkRange is the physical phase of removal. Keep metadata until the
// corresponding durability proof is complete.
func (d *DiskCache) unlinkRange(path, key string) error {
	err := os.Remove(path)
	d.files.changed(path)
	if err != nil && !os.IsNotExist(err) {
		d.ranges.retire(path, key)
		return err
	}
	return nil
}

// removeRange removes the cached range file at path of the object with key.
// A range whose file is not durably removed stays in the cache, stale.
func (d *DiskCache) removeRange(path, key string) error {
	if err := d.unlinkRange(path, key); err != nil {
		return err
	}
	durable := d.retirements.has(key)
	if durable {
		if err := d.syncRemovedCacheParent(path); err != nil {
			d.ranges.retire(path, key)
			return err
		}
	}
	d.forgetRange(path, durable)
	return nil
}

func (d *DiskCache) forgetRange(path string, durable bool) {
	if d.cache.Contains(path) {
		d.preloads.deleted(path)
	}
	if durable {
		// The publisher already unlinked and synced this file. Only
		// release the cache entry; do not enqueue a second removal.
		d.cache.DeleteAfterRemoval(context.Background(), path)
	} else {
		d.cache.Delete(context.Background(), path)
	}
	d.ranges.remove(path)
	d.ranges.stale.Delete(path)
}

// removeStale removes the stale files of the objects with keys: their entry directories
// and their range files, each whatever the others return, and returns their errors
// joined.
func (d *DiskCache) removeStale(keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	of := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		of[key] = struct{}{}
	}
	var paths, pathKeys []string
	d.ranges.stale.Range(func(path, key any) bool {
		if _, ok := of[key.(string)]; ok {
			paths = append(paths, path.(string))
			pathKeys = append(pathKeys, key.(string))
		}
		return true
	})
	var errs []error
	for i, path := range paths {
		var err error
		if d.dirEntries && strings.HasSuffix(path, cacheDirSuffix) {
			err = d.removeEntry(path)
		} else {
			err = d.removeRange(path, pathKeys[i])
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	for key := range of {
		if d.retirements.has(key) {
			errs = append(errs, d.finishRetirement(key))
		}
	}
	return errors.Join(errs...)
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
	// A canceled ctx bounds the caller's wait, not directory ownership.
	// Finish draining in the background before letting a peer reclaim
	// retirement markers from this generation.
	d.load.cancel()
	// The loader may still evict; its removals are queued before the publisher is sealed.
	select {
	case <-d.load.done:
	case <-ctx.Done():
	}
	d.pub.seal()
	d.closePrefetches(ctx)
	d.pub.close(ctx)
	// Sealing cancels retries. Keep the established prefetch shutdown
	// order and join the retry owner before releasing directory ownership.
	select {
	case <-d.retirementRetryDone:
	case <-ctx.Done():
	}
	d.files.closeAll()
	// A timed-out Close is not proof that this owner has drained. One
	// terminal waiter continues the existing shutdown, even when the
	// FileService's caller never retries Close.
	if ctx.Err() != nil {
		d.closeDrainOnce.Do(func() { go d.Close(context.Background()) })
		return
	}
	d.leaveDir()
	allDiskCaches.Delete(d)
}

// diskCacheDirs holds the open disk caches of the process by directory.
var diskCacheDirs struct {
	mu      sync.Mutex
	m       map[string][]*DiskCache
	opening map[string]chan struct{}
}

// joinDir registers d before loading any cache files. Only the first owner
// reads markers from disk. A peer must not race the live owner's cleanup
// between listing a long-key marker and reading its contents.
func (d *DiskCache) joinDir(ctx context.Context, open func(string) (*diskRetirements, error)) error {
	key, err := filepath.Abs(d.path)
	if err != nil {
		return err
	}
	diskCacheDirs.mu.Lock()
	for diskCacheDirs.opening[key] != nil {
		ready := diskCacheDirs.opening[key]
		diskCacheDirs.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ready:
		}
		diskCacheDirs.mu.Lock()
	}
	if diskCacheDirs.m == nil {
		diskCacheDirs.m = make(map[string][]*DiskCache)
		diskCacheDirs.opening = make(map[string]chan struct{})
	}
	prior := diskCacheDirs.m[key]
	if len(prior) == 0 {
		// Reserve just this directory. Other directories can join, leave
		// and invalidate objects while recovery performs filesystem I/O.
		ready := make(chan struct{})
		diskCacheDirs.opening[key] = ready
		diskCacheDirs.mu.Unlock()
		d.retirements, err = open(key)
		diskCacheDirs.mu.Lock()
		delete(diskCacheDirs.opening, key)
		close(ready)
		if err != nil {
			diskCacheDirs.mu.Unlock()
			return err
		}
	} else {
		d.retirements = prior[0].retirements
		d.retirements.mu.Lock()
		d.retirements.users++
		d.retirements.membershipEpoch++
		d.retirements.shared = true
		d.retirements.mu.Unlock()
	}
	d.dirKey = key
	caches := append(prior, d)
	diskCacheDirs.m[key] = caches
	if len(caches) > 1 {
		for _, c := range caches {
			c.files.setShared(true)
		}
	}
	diskCacheDirs.mu.Unlock()
	return nil
}

// leaveDir removes d from the disk caches of its directory.
func (d *DiskCache) leaveDir() {
	key := d.dirKey
	if key == "" {
		return
	}
	diskCacheDirs.mu.Lock()
	defer diskCacheDirs.mu.Unlock()
	prior := diskCacheDirs.m[key]
	caches := slices.DeleteFunc(slices.Clone(prior), func(c *DiskCache) bool { return c == d })
	if len(caches) < len(prior) {
		d.retirements.mu.Lock()
		d.retirements.users--
		d.retirements.membershipEpoch++
		d.retirements.mu.Unlock()
	}
	switch len(caches) {
	case 0:
		delete(diskCacheDirs.m, key)
		return
	case 1:
		caches[0].files.setShared(false)
	}
	diskCacheDirs.m[key] = caches
}

// cachedRange is a range of an object cached in a file of its own.
type cachedRange struct {
	diskPath string
	offset   int64
	size     int64
}

// cachedRanges indexes the cached range files by object, so a read can find a cached
// range that contains its own. Reads take no lock: each object's ranges are a snapshot
// that add and remove replace.
type cachedRanges struct {
	mu       sync.Mutex        // held by add and remove
	byObject sync.Map          // object key -> *rangeSnapshot
	objectOf map[string]string // diskPath -> object key, under mu
	// fenced holds, by diskPath, the publication publishing it, under mu: the file is
	// stale until the publication indexes it, which it does not once its fence is tripped.
	fenced map[string]fencedFile
	// stale holds, by diskPath, the object keys of the range files that could not be
	// removed: they stay in the cache for their bytes and are not indexed or read.
	stale sync.Map
}

// rangeSnapshot is the cached ranges of an object, sorted by offset. reach[i] is the index
// of the range among the first i+1 that reaches furthest.
type rangeSnapshot struct {
	ranges []cachedRange
	reach  []int
}

// with returns a snapshot of the ranges of s and r: r is inserted where it sorts, and the
// reach is recomputed from there.
func (s *rangeSnapshot) with(r cachedRange) *rangeSnapshot {
	var old []cachedRange
	var oldReach []int
	if s != nil {
		old, oldReach = s.ranges, s.reach
	}
	at, _ := slices.BinarySearchFunc(old, r.offset, func(x cachedRange, t int64) int { return cmp.Compare(x.offset, t) })
	ranges := make([]cachedRange, len(old)+1)
	copy(ranges, old[:at])
	ranges[at] = r
	copy(ranges[at+1:], old[at:])
	reach := make([]int, len(ranges))
	copy(reach, oldReach[:at])
	fillReach(ranges, reach, at)
	return &rangeSnapshot{ranges: ranges, reach: reach}
}

// without returns a snapshot of the ranges of s but the one at index at, the reach
// recomputed from there.
func (s *rangeSnapshot) without(at int) *rangeSnapshot {
	ranges := slices.Delete(slices.Clone(s.ranges), at, at+1)
	reach := make([]int, len(ranges))
	copy(reach, s.reach[:at])
	fillReach(ranges, reach, at)
	return &rangeSnapshot{ranges: ranges, reach: reach}
}

// fillReach sets reach[i], for i from from on, to the index of the range among the first
// i+1 that reaches furthest.
func fillReach(ranges []cachedRange, reach []int, from int) {
	for i := from; i < len(ranges); i++ {
		reach[i] = i
		if i > 0 && ranges[reach[i-1]].offset+ranges[reach[i-1]].size >= ranges[i].offset+ranges[i].size {
			reach[i] = reach[i-1]
		}
	}
}

func (c *cachedRanges) snapshot(key string) *rangeSnapshot {
	if v, ok := c.byObject.Load(key); ok {
		return v.(*rangeSnapshot)
	}
	return nil
}

// startingBy returns the number of ranges that start at or before pos.
func (s *rangeSnapshot) startingBy(pos int64) int {
	n, _ := slices.BinarySearchFunc(s.ranges, pos+1, func(r cachedRange, t int64) int { return cmp.Compare(r.offset, t) })
	return n
}

// objectKey returns the key of the object at filePath: the disk path of its range files
// without the offset and size. No file is published under it.
// IsWholeObjectCached reports whether the cached ranges of the disk cache of fs cover the
// object at path from 0 to its size, as the disk cache knows it. It reads no file and
// changes no eviction order.
func IsWholeObjectCached(fs FileService, path string) bool {
	s, ok := fs.(*S3FS)
	if !ok || s.diskCache == nil {
		return false
	}
	p, err := ParsePath(path)
	if err != nil {
		return false
	}
	if s.ghosts.exist(cleanObjectPath(p.File)) {
		return false
	}
	return s.diskCache.wholeObjectCached(p.File)
}

// wholeObjectCached reports whether the cached ranges of the object at filePath cover it
// from 0 to its known size.
func (d *DiskCache) wholeObjectCached(filePath string) bool {
	key := d.objectKey(filePath)
	if d.retirements.has(key) {
		return false
	}
	size, ok := d.prefetched.size(key)
	if !ok || size <= 0 {
		return false
	}
	rs, ok := d.ranges.covering(key, 0, size)
	if !ok {
		return false
	}
	for _, r := range rs {
		if _, stale := d.ranges.stale.Load(r.diskPath); stale || !d.cache.Contains(r.diskPath) {
			return false
		}
	}
	return true
}

func (d *DiskCache) objectKey(filePath string) string {
	filePath = pathpkg.Clean(filePath)
	if d.path == "" {
		return filepath.Join(diskCacheShard(filePath), toOSPath(filePath)+cacheFileSuffix)
	}
	const sep = string(filepath.Separator)
	return filepath.Clean(d.path + sep + diskCacheShard(filePath) + sep + toOSPath(filePath) + cacheFileSuffix)
}

// parseRangeFile returns the object key, offset and size of the range file at diskPath
// under the cache directory root, whose length is length.
func parseRangeFile(root, diskPath string, length int64) (key string, offset, size int64, ok bool) {
	rel, err := filepath.Rel(root, diskPath)
	if err != nil {
		return "", 0, 0, false
	}
	shard, name, cut := strings.Cut(rel, string(filepath.Separator))
	if !cut || !isDiskCacheShard(shard) || !strings.HasSuffix(name, cacheFileSuffix) {
		return "", 0, 0, false
	}
	rest, ok := strings.CutPrefix(name, rangeFilePrefix)
	if !ok {
		return "", 0, 0, false
	}
	return parseNamedRange(root, shard, rest, length)
}

// parseNamedRange parses rest, the name of a range file in shard after rangeFilePrefix:
// its offset, "-", its size, rangeFileSeparator and its object path.
func parseNamedRange(root, shard, rest string, length int64) (key string, offset, size int64, ok bool) {
	offsetDigits, rest, ok := strings.Cut(rest, "-")
	if !ok {
		return "", 0, 0, false
	}
	sizeDigits, object, ok := strings.Cut(rest, rangeFileSeparator)
	if !ok {
		return "", 0, 0, false
	}
	offset, ok = parseCanonicalHex(offsetDigits)
	if !ok {
		return "", 0, 0, false
	}
	size, ok = parseCanonicalHex(sizeDigits)
	if !ok || size != length {
		return "", 0, 0, false
	}
	if strings.TrimSuffix(object, cacheFileSuffix) == "" || diskCacheShard(fromOSPath(strings.TrimSuffix(object, cacheFileSuffix))) != shard {
		return "", 0, 0, false
	}
	return filepath.Join(root, shard, object), offset, size, true
}

// parseCanonicalHex parses s, a non-negative int64 in lowercase hexadecimal without
// leading zeros.
func parseCanonicalHex(s string) (int64, bool) {
	v, err := strconv.ParseInt(s, 16, 64)
	if err != nil || v < 0 || strconv.FormatInt(v, 16) != s {
		return 0, false
	}
	return v, true
}

// add indexes the range file at diskPath under root, if it is one.
func (c *cachedRanges) add(root, diskPath string) {
	if !strings.HasSuffix(diskPath, cacheFileSuffix) {
		return
	}
	if rel, err := filepath.Rel(root, diskPath); err != nil {
		return
	} else if _, name, _ := strings.Cut(rel, string(filepath.Separator)); !strings.HasPrefix(name, rangeFilePrefix) {
		return
	}
	info, err := os.Stat(diskPath)
	if err != nil {
		return
	}
	key, offset, size, ok := parseRangeFile(root, diskPath, info.Size())
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.objectOf[diskPath]; ok {
		return
	}
	if f, ok := c.fenced[diskPath]; ok && f.fence.isTripped() {
		c.stale.Store(diskPath, key)
		return
	}
	if _, ok := c.stale.Load(diskPath); ok {
		return
	}
	if c.objectOf == nil {
		c.objectOf = make(map[string]string)
	}
	c.objectOf[diskPath] = key
	c.byObject.Store(key, c.snapshot(key).with(cachedRange{diskPath: diskPath, offset: offset, size: size}))
}

// objectOfFile returns the object key of the range file at diskPath, or diskPath when it
// is not an indexed range file.
func (c *cachedRanges) objectOfFile(diskPath string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if key, ok := c.objectOf[diskPath]; ok {
		return key
	}
	if key, ok := c.stale.Load(diskPath); ok {
		return key.(string)
	}
	return diskPath
}

// fencedFile is a file a publication with fence publishes, of the object with key;
// wasStale is whether the file was stale before.
type fencedFile struct {
	fence    *fence
	key      string
	wasStale bool
}

// fence makes the file at diskPath of the object with key stale while a publication with
// f publishes it, until it indexes the file while f is not tripped (unstale), or unfence.
func (c *cachedRanges) fence(diskPath, key string, f *fence) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fenced == nil {
		c.fenced = make(map[string]fencedFile)
	}
	_, wasStale := c.stale.Load(diskPath)
	c.fenced[diskPath] = fencedFile{fence: f, key: key, wasStale: wasStale}
	c.stale.Store(diskPath, key)
}

// restore makes the file at diskPath, fenced and not published, stale only if it was
// before or its fence is tripped.
func (c *cachedRanges) restore(diskPath string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f, ok := c.fenced[diskPath]; ok && !f.wasStale && !f.fence.isTripped() {
		c.stale.Delete(diskPath)
	}
}

func (c *cachedRanges) unfence(diskPath string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.fenced, diskPath)
}

// unstale makes the file at diskPath no longer stale, unless f is tripped; it reports
// whether it did.
func (c *cachedRanges) unstale(diskPath string, f *fence) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f != nil && f.isTripped() {
		return false
	}
	c.stale.Delete(diskPath)
	return true
}

// markStale makes the file at diskPath of the object with key stale, at once with unstale.
func (c *cachedRanges) markStale(diskPath, key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stale.Store(diskPath, key)
}

// retireAll makes every range file of the object with key stale, and the files being
// published for it, at once with the indexing of its files.
func (c *cachedRanges) retireAll(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for path, f := range c.fenced {
		if f.key == key {
			c.stale.Store(path, key)
		}
	}
	s := c.snapshot(key)
	if s == nil {
		return
	}
	for _, r := range s.ranges {
		c.stale.Store(r.diskPath, key)
		delete(c.objectOf, r.diskPath)
	}
	c.byObject.Delete(key)
}

// retire makes the range file at diskPath of the object with key stale until it is
// removed from stale.
func (c *cachedRanges) retire(diskPath, key string) {
	c.stale.Store(diskPath, key)
	c.remove(diskPath)
}

// staleObjects returns the keys of the objects with stale files, once each.
func (c *cachedRanges) staleObjects() []string {
	seen := make(map[string]struct{})
	var out []string
	c.stale.Range(func(_, k any) bool {
		if _, ok := seen[k.(string)]; !ok {
			seen[k.(string)] = struct{}{}
			out = append(out, k.(string))
		}
		return true
	})
	return out
}

// staleOf returns the stale range files of the object with key.
func (c *cachedRanges) staleOf(key string) []string {
	var out []string
	c.stale.Range(func(path, k any) bool {
		if k.(string) == key {
			out = append(out, path.(string))
		}
		return true
	})
	return out
}

// remove forgets the range file at diskPath.
func (c *cachedRanges) remove(diskPath string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key, ok := c.objectOf[diskPath]
	if !ok {
		return
	}
	delete(c.objectOf, diskPath)
	old := c.snapshot(key)
	if old == nil {
		return
	}
	at := slices.IndexFunc(old.ranges, func(r cachedRange) bool { return r.diskPath == diskPath })
	if at < 0 {
		return
	}
	if len(old.ranges) == 1 {
		c.byObject.Delete(key)
		return
	}
	c.byObject.Store(key, old.without(at))
}

// covering returns cached ranges of the object with key that together hold size bytes
// at offset, in order, each starting where the one before it ends or earlier, or false
// if the cached ranges leave a gap. Each range is the one that reaches furthest of those
// holding the byte where it starts.
func (c *cachedRanges) covering(key string, offset, size int64) ([]cachedRange, bool) {
	s := c.snapshot(key)
	if s == nil {
		return nil, false
	}
	var out []cachedRange
	for pos, end := offset, offset+size; pos < end; {
		best, ok := s.cover(pos)
		if !ok {
			return nil, false
		}
		out = append(out, best)
		pos = best.offset + best.size
	}
	return out, true
}

// covers reports whether the cached ranges of the object with key hold size bytes at
// offset.
func (c *cachedRanges) covers(key string, offset, size int64) bool {
	return c.snapshot(key).covers(offset, size)
}

// covers reports whether the ranges of s hold size bytes at offset.
func (s *rangeSnapshot) covers(offset, size int64) bool {
	if s == nil {
		return false
	}
	for pos, end := offset, offset+size; pos < end; {
		best, ok := s.cover(pos)
		if !ok {
			return false
		}
		pos = best.offset + best.size
	}
	return true
}

// cover returns the range that reaches furthest of those holding the byte at pos, or
// false if none holds it.
func (s *rangeSnapshot) cover(pos int64) (cachedRange, bool) {
	n := s.startingBy(pos)
	if n == 0 {
		return cachedRange{}, false
	}
	best := s.ranges[s.reach[n-1]]
	if best.offset+best.size <= pos {
		return cachedRange{}, false
	}
	return best, true
}

// containing returns the smallest cached range of the object with key that contains
// size bytes at offset, passing over the range files in tried.
func (c *cachedRanges) containing(key string, offset, size int64, tried []string) (cachedRange, bool) {
	s := c.snapshot(key)
	if s == nil {
		return cachedRange{}, false
	}
	return smallestContaining(s.ranges[:s.startingBy(offset)], offset, size, tried)
}

// startsAt0 reports whether a cached range of the object with key starts at offset 0.
func (c *cachedRanges) startsAt0(key string) bool {
	s := c.snapshot(key)
	return s != nil && len(s.ranges) > 0 && s.ranges[0].offset == 0
}

// of returns a copy of the cached ranges of the object with key.
func (c *cachedRanges) of(key string) []cachedRange {
	if s := c.snapshot(key); s != nil {
		return slices.Clone(s.ranges)
	}
	return nil
}

// smallestContaining returns the smallest of ranges that contains size bytes at offset,
// passing over the range files in tried.
func smallestContaining(ranges []cachedRange, offset, size int64, tried []string) (cachedRange, bool) {
	var found cachedRange
	ok := false
	for _, r := range ranges {
		if r.offset <= offset && offset+size <= r.offset+r.size && (!ok || r.size < found.size) &&
			!slices.Contains(tried, r.diskPath) {
			found, ok = r, true
		}
	}
	return found, ok
}

// loadDeletesStripes is the number of locks the deletes of objects share by their disk
// paths while the cache loads.
const loadDeletesStripes = 64

// loadDeletes holds the objects deleted while the cache loads its files: a file of one the
// load finds is removed instead of indexed, since the delete may have missed it.
type loadDeletes struct {
	mu      sync.Mutex
	loading bool
	deletes map[string]struct{}
	// stripes are held shared by the indexing of a file found by the load, and
	// exclusively by a delete, by object disk path.
	stripes [loadDeletesStripes]sync.RWMutex
}

var objectPathSeed = maphash.MakeSeed()

func (o *loadDeletes) stripe(diskPath string) *sync.RWMutex {
	return &o.stripes[maphash.String(objectPathSeed, diskPath)%loadDeletesStripes]
}

// deleted notes a delete of the object at diskPath while the cache loads.
func (o *loadDeletes) deleted(diskPath string) {
	stripe := o.stripe(diskPath)
	stripe.Lock()
	defer stripe.Unlock()
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.loading {
		return
	}
	if o.deletes == nil {
		o.deletes = make(map[string]struct{})
	}
	o.deletes[diskPath] = struct{}{}
}

// has reports whether the object at diskPath was deleted while the cache loads.
func (o *loadDeletes) has(diskPath string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	_, ok := o.deletes[diskPath]
	return ok
}

// setLoading sets whether the cache loads its files; the deletes noted while it loaded are
// forgotten when it ends.
func (o *loadDeletes) setLoading(loading bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.loading = loading
	if !loading {
		o.deletes = nil
	}
}

// isLoading reports whether the cache loads its files.
func (o *loadDeletes) isLoading() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.loading
}

// diskCacheMissingPathsMax is the most paths noted missing; past it they are forgotten.
const diskCacheMissingPathsMax = 1 << 16

// openCacheFile is a cache file kept open for the reads of its path.
type openCacheFile struct {
	file *os.File
	// refs counts the reads holding the file.
	refs int
	// dropped marks a file whose path changed; it is closed once no read holds it.
	dropped bool
	// used is when a read last took the file, in takes.
	used uint64
}

// openFileStripes is the number of counts the changes of paths share by path.
const openFileStripes = 64

// openFilePool keeps, by disk path, the cache files reads opened, so the reads after
// them do not open them again. A change of a path, made by the publisher, drops its file.
type openFilePool struct {
	mu sync.Mutex
	m  map[string]*openCacheFile
	// missing are the paths a read found no file at, until they change.
	missing map[string]struct{}
	takes   uint64
	// limit, when set, is the most files kept instead of DefaultDiskOpenFilesMax; less than
	// 0 keeps none and notes no path missing.
	limit int
	// changes counts the changes of the paths of each stripe: a file opened before a change
	// of its stripe is not kept, nor is its path noted missing.
	changes [openFileStripes]uint64
	// shared is set while another disk cache of the process uses the directory: it keeps
	// no file and notes no path missing.
	shared bool
}

// setShared sets whether another disk cache of the process uses the directory, and, when
// it does, drops the files kept and the paths noted missing. A change counts as a change
// of every path, so no file opened before it is kept, nor its path noted missing.
func (o *openFilePool) setShared(shared bool) {
	o.mu.Lock()
	if o.shared != shared {
		for i := range o.changes {
			o.changes[i]++
		}
	}
	o.shared = shared
	var files []*os.File
	if shared {
		o.missing = nil
		for p := range o.m {
			if f := o.dropLocked(p); f != nil {
				files = append(files, f)
			}
		}
	}
	o.mu.Unlock()
	for _, f := range files {
		_ = f.Close()
	}
}

type openedDiskCacheFile struct {
	file *os.File
	// kept is the file kept open for later reads, when the read holds one.
	kept *openCacheFile
}

func (o *openFilePool) stripe(path string) *uint64 {
	return &o.changes[maphash.String(objectPathSeed, path)%openFileStripes]
}

// seq returns the count of changes of the stripe of path.
func (o *openFilePool) seq(path string) uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return *o.stripe(path)
}

// take returns the file kept open for path, held for a read, or nil.
func (o *openFilePool) take(path string) *openCacheFile {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.takeLocked(path)
}

func (o *openFilePool) takeLocked(path string) *openCacheFile {
	f := o.m[path]
	if f == nil {
		return nil
	}
	f.refs++
	o.takes++
	f.used = o.takes
	return f
}

// keep keeps file open for path, held for the read that opened it, unless the stripe of
// path changed since its count was seq. With the most files kept and all held, it keeps
// nothing. It returns the kept file, or nil.
func (o *openFilePool) keep(path string, seq uint64, file *os.File) *openCacheFile {
	var closeFile *os.File
	defer func() {
		if closeFile != nil {
			_ = closeFile.Close()
		}
	}()
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.limit < 0 || o.shared || o.m[path] != nil || *o.stripe(path) != seq {
		return nil
	}
	if len(o.m) >= cmp.Or(o.limit, DefaultDiskOpenFilesMax) {
		var lru string
		var oldest *openCacheFile
		for p, f := range o.m {
			if f.refs == 0 && (oldest == nil || f.used < oldest.used) {
				lru, oldest = p, f
			}
		}
		if oldest == nil {
			return nil
		}
		delete(o.m, lru)
		closeFile = oldest.file
	}
	if o.m == nil {
		o.m = make(map[string]*openCacheFile)
	}
	o.takes++
	kept := &openCacheFile{file: file, refs: 1, used: o.takes}
	o.m[path] = kept
	return kept
}

// hold holds f, which a read holds, once more.
func (o *openFilePool) hold(f *openCacheFile) {
	o.mu.Lock()
	f.refs++
	o.mu.Unlock()
}

// release ends a read's hold of f, and closes it when it was dropped and no read holds it.
func (o *openFilePool) release(f *openCacheFile) {
	o.mu.Lock()
	f.refs--
	closeIt := f.dropped && f.refs == 0
	o.mu.Unlock()
	if closeIt {
		_ = f.file.Close()
	}
}

// drop forgets kept, the file kept open for path a read took, which path no longer
// holds, and ends the read's hold of it.
func (o *openFilePool) drop(path string, kept *openCacheFile) {
	o.mu.Lock()
	if o.m[path] == kept {
		o.dropLocked(path)
	}
	o.mu.Unlock()
	o.release(kept)
}

// changed counts a change of path, made by the publisher once the file at path is
// renamed in or removed, and drops its file.
func (o *openFilePool) changed(path string) {
	o.mu.Lock()
	*o.stripe(path)++
	f := o.dropLocked(path)
	o.mu.Unlock()
	if f != nil {
		_ = f.Close()
	}
}

// dropLocked forgets the file of path and returns it to close when no read holds it.
func (o *openFilePool) dropLocked(path string) *os.File {
	delete(o.missing, path)
	f := o.m[path]
	if f == nil {
		return nil
	}
	delete(o.m, path)
	f.dropped = true
	if f.refs == 0 {
		return f.file
	}
	return nil
}

// open opens the cache file at path for a read: the file kept open for path, or a new
// one, kept open for later reads. A path noted missing is not opened again until it
// changes.
func (o *openFilePool) open(ctx context.Context, path string) (openedDiskCacheFile, bool) {
	o.mu.Lock()
	kept := o.takeLocked(path)
	_, missing := o.missing[path]
	seq := *o.stripe(path)
	o.mu.Unlock()
	if kept != nil {
		return openedDiskCacheFile{file: kept.file, kept: kept}, true
	}
	if missing {
		return openedDiskCacheFile{}, false
	}
	LogEvent(ctx, str_disk_cache_file_open_begin)
	file, err := os.Open(path)
	LogEvent(ctx, str_disk_cache_file_open_end)
	if err != nil {
		if os.IsNotExist(err) {
			o.mu.Lock()
			if o.limit >= 0 && !o.shared && *o.stripe(path) == seq {
				if o.missing == nil || len(o.missing) >= diskCacheMissingPathsMax {
					o.missing = make(map[string]struct{})
				}
				o.missing[path] = struct{}{}
			}
			o.mu.Unlock()
		}
		return openedDiskCacheFile{}, false
	}
	return openedDiskCacheFile{file: file, kept: o.keep(path, seq, file)}, true
}

// close ends the read of opened.
func (o *openFilePool) close(opened openedDiskCacheFile) {
	if opened.kept == nil {
		_ = opened.file.Close()
		return
	}
	o.release(opened.kept)
}

// closeAll closes the files kept open; no file is kept after it.
func (o *openFilePool) closeAll() {
	o.mu.Lock()
	o.missing = nil
	o.limit = -1
	var files []*os.File
	for p := range o.m {
		if f := o.dropLocked(p); f != nil {
			files = append(files, f)
		}
	}
	o.mu.Unlock()
	for _, f := range files {
		_ = f.Close()
	}
}

// fileSection is a section of a file: size bytes from off.
type fileSection struct {
	off, size int64
}

// sectionsAt reads its sections one after the other as one range.
type sectionsAt []*io.SectionReader

func (s sectionsAt) ReadAt(p []byte, off int64) (int, error) {
	n := 0
	for _, r := range s {
		if off >= r.Size() {
			off -= r.Size()
			continue
		}
		want := min(len(p)-n, int(r.Size()-off))
		m, err := r.ReadAt(p[n:n+want], off)
		n += m
		if m < want {
			if err == nil || err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return n, err
		}
		if n == len(p) {
			return n, nil
		}
		off = 0
	}
	return n, io.EOF
}
