// Copyright 2026 Matrix Origin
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
	"math"
	"math/bits"
	"net/http"
	"os"
	pathpkg "path"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	// The automatic prefetch unit is the bandwidth-delay product of range reads,
	// rounded up to a power of two between prefetchRangeAutoMin and prefetchRangeAutoMax.
	prefetchRangeAutoMin = 64 << 10
	prefetchRangeAutoMax = 8 << 20
	// boundedColumnPrefetchMax caps each miss-time tile read under BoundedColumnPrefetch.
	// It keeps narrow columns (<= 4 MiB) in one GET while bounding wide column tiles so
	// single-block point reads neither amplify GET counts nor create multi-dozen-MiB
	// head-of-line fills.
	boundedColumnPrefetchMax = 4 << 20
)

// prefetchRangeConfig sets the prefetch ranges of range reads.
type prefetchRangeConfig struct {
	// on enables prefetch ranges; only tests turn them off.
	on bool
	// fixed, when positive, is the unit instead of the bandwidth-delay product of range
	// reads.
	fixed int64
}

// unit returns the size of prefetch ranges, 0 when they are off.
func (c prefetchRangeConfig) unit() int64 {
	if !c.on {
		return 0
	}
	if c.fixed > 0 {
		return c.fixed
	}
	return autoPrefetchUnit(rangeReadCosts.bandwidthDelay())
}

func autoPrefetchUnit(bdp int64) int64 {
	if bdp <= prefetchRangeAutoMin {
		return prefetchRangeAutoMin
	}
	if bdp >= prefetchRangeAutoMax {
		return prefetchRangeAutoMax
	}
	return 1 << bits.Len64(uint64(bdp-1))
}

// prefetchUnit returns the prefetch unit for a read of the vector, or false to read
// its ranges alone. Objects with a separator in their path read their ranges alone.
func (d *DiskCache) prefetchUnit(vector *IOVector) (int64, bool) {
	unit := d.prefetchRange.unit()
	if unit <= 0 || vector.Policy.Any(SkipDiskCacheReads, SkipDiskCacheWrites, ColumnPrefetch, ExactRead) || !vector.Policy.CacheIOEntry() {
		return 0, false
	}
	if path, err := ParsePath(vector.FilePath); err != nil || strings.Contains(pathpkg.Clean(path.File), "/") {
		return 0, false
	}
	for i := range vector.Entries {
		e := &vector.Entries[i]
		if !e.done && e.Size <= 0 {
			return 0, false
		}
	}
	return unit, true
}

func validPrefetchBounds(bounds PrefetchRange, offset, size int64) bool {
	if offset < 0 || size <= 0 || offset > math.MaxInt64-size {
		return false
	}
	if bounds.Offset < 0 || bounds.Size <= 0 || bounds.Offset > math.MaxInt64-bounds.Size {
		return false
	}
	return bounds.Offset <= offset && offset+size <= bounds.Offset+bounds.Size
}

func (d *DiskCache) boundedPrefetchUnit(vector *IOVector) int64 {
	if !d.prefetchRange.on {
		return 0
	}
	if !vector.Policy.Any(ColumnPrefetch) || !vector.Policy.Any(BoundedColumnPrefetch) ||
		vector.Policy.Any(SkipDiskCacheReads, SkipDiskCacheWrites, ExactRead) ||
		!vector.Policy.CacheIOEntry() {
		return 0
	}
	if path, err := ParsePath(vector.FilePath); err != nil || strings.Contains(pathpkg.Clean(path.File), "/") {
		return 0
	}
	unit := int64(boundedColumnPrefetchMax)
	if d.prefetchRange.fixed > 0 {
		unit = min(d.prefetchRange.fixed, boundedColumnPrefetchMax)
	}
	return unit
}

// boundedPrefetchWindow returns the column-relative tile width and column bounds for a
// miss-time BoundedColumnPrefetch read, or false when the read must stay exact.
func (d *DiskCache) boundedPrefetchWindow(vector *IOVector, lo, hi int64) (int64, PrefetchRange, bool) {
	unit := d.boundedPrefetchUnit(vector)
	if unit == 0 {
		return 0, PrefetchRange{}, false
	}
	var bounds PrefetchRange
	seen := false
	for i := range vector.Entries {
		e := &vector.Entries[i]
		if e.done {
			continue
		}
		if !validPrefetchBounds(e.PrefetchBounds, e.Offset, e.Size) {
			return 0, PrefetchRange{}, false
		}
		if !seen {
			bounds = e.PrefetchBounds
			seen = true
		} else if e.PrefetchBounds != bounds {
			return 0, PrefetchRange{}, false
		}
	}
	if !seen {
		return 0, PrefetchRange{}, false
	}
	if lo < bounds.Offset || hi <= lo || hi > bounds.Offset+bounds.Size {
		return 0, PrefetchRange{}, false
	}
	if hi-lo >= unit {
		return 0, PrefetchRange{}, false
	}
	return unit, bounds, true
}

const (
	// prefetchBlockMax is the largest block of the grid prefetch ranges are made of.
	prefetchBlockMax = 64 << 10
	// prefetchWindowBlocks is the most blocks a read through prefetch ranges spans.
	prefetchWindowBlocks = 4096
	// prefetchChunk is the most bytes of a prefetch range read at a time.
	prefetchChunk = 64 << 10
)

type blockState int

const (
	blockMissing blockState = iota
	blockCached
	blockInFlight
	// blockJoined is a block another fill was reading when the read began.
	blockJoined
)

// prefetchBlock is a block of a prefetch window, or a piece of one, and where its bytes
// come from.
type prefetchBlock struct {
	lo, hi     int64 // the block's bytes
	start, end int64 // the block's bytes the read takes, or all of them
	tile       int64 // column-relative tile index when r.bounded is set
	needed     bool  // the read takes bytes of the block
	wanted     bool  // the block is in a unit the read takes bytes of
	state      blockState
	cached     cachedRange
	// run is the run of the read reading the block's bytes.
	run *readRun
}

// readRun is a run of blocks a read reads by a fill of its own, or by the fill holding
// their bytes it joined; got is held until the last needed block of the run is copied,
// or, when copyHolds is set, only while a block is copied from it.
type readRun struct {
	first, last int
	got         *cacheFill
	err         error
	release     func()
	copyHolds   bool
}

// fillRead is how a read takes the bytes [lo, hi) of an object from the fills of one
// cache. With unit, the bytes are the blocks of the unit-aligned window around them, and
// the blocks in units the read takes bytes of that are neither cached nor being read are
// read by fills of the read, one for each run of them holding a block the read needs,
// cached and served to other reads as they arrive. Without, the bytes are the one range
// [lo, hi), and the bytes no source holds are read each run by a fill of the read: buffered
// when it fits memory, caching nothing as the read caches its entries; file-backed, caching
// them. A read of the index-file cache, index, takes no bytes the disk cache holds. A read
// that caches, caches, joins only fills whose bytes end cached.
type fillRead struct {
	filePath string
	policy   Policy
	index    bool
	caches   bool
	unit     int64
	bounded  bool
	bounds   PrefetchRange
	src      objectSource
	// joined are the fills the read joined: a storage error one ended with fails the read
	// of its bytes.
	joined []*cacheFill
}

// readFills returns a buffer of the bytes [lo, hi) of the object that holds the bytes of
// the entries not done, the number of fills it started, and whether the fills cache what
// they read. It takes each block it needs from the first source holding it: a cached range
// of its cache, a fill of its cache holding it, a fill of its own. It returns false when
// the bytes are not all read, and the error of a failed read of object storage it waited
// on.
func (d *DiskCache) readFills(ctx context.Context, r fillRead, entries []IOEntry, lo, hi int64) ([]byte, int, bool, bool, error) {
	if lo < 0 || hi <= lo {
		return nil, 0, false, false, nil
	}
	if err := ctx.Err(); err != nil {
		if r.unit > 0 {
			return nil, 0, false, false, nil
		}
		return nil, 0, false, false, err
	}
	diskPath := d.objectKey(r.filePath)
	var ranges []cachedRange
	if !r.index {
		ranges = d.ranges.of(diskPath)
	}
	// newBlock returns the block of the bytes [start, end), of a grid block needed or
	// wanted as given, cached when a cached range holds the bytes the read takes of it.
	newBlock := func(start, end int64, isNeeded, isWanted bool) prefetchBlock {
		b := prefetchBlock{lo: start, hi: end, start: start, end: end, wanted: isWanted}
		if isNeeded && start < hi && lo < end {
			b.needed = true
			b.start, b.end = max(start, lo), min(end, hi)
		}
		if r, ok := smallestContaining(ranges, b.start, b.end-b.start, nil); ok && d.cache.Contains(r.diskPath) {
			b.state, b.cached = blockCached, r
		} else if len(ranges) > 0 && d.ranges.covers(diskPath, b.start, b.end-b.start) {
			b.state = blockCached
		}
		return b
	}

	// The grid: column-relative tiles (when bounded), unit-aligned blocks, or the one range.
	var grid []prefetchBlock
	if r.bounded && r.unit > 0 {
		if !validPrefetchBounds(r.bounds, lo, hi-lo) {
			return nil, 0, false, false, nil
		}
		colStart, colEnd := r.bounds.Offset, r.bounds.Offset+r.bounds.Size
		firstTile := (lo - colStart) / r.unit
		lastTile := (hi - 1 - colStart) / r.unit
		block := min(int64(prefetchBlockMax), r.unit)
		totalBlocks := int64(0)
		for t := firstTile; t <= lastTile; t++ {
			tStart := colStart + t*r.unit
			tEnd := tStart + min(r.unit, colEnd-tStart)
			totalBlocks += (tEnd - tStart + block - 1) / block
			if totalBlocks > prefetchWindowBlocks {
				return nil, 0, false, false, nil
			}
		}
		if totalBlocks <= 0 {
			return nil, 0, false, false, nil
		}
		entryOverlaps := func(a, b int64) bool {
			for i := range entries {
				e := &entries[i]
				if e.ranged() && e.Offset < b && a < e.Offset+e.Size {
					return true
				}
			}
			return false
		}
		grid = make([]prefetchBlock, 0, int(totalBlocks))
		for t := firstTile; t <= lastTile; t++ {
			tStart := colStart + t*r.unit
			tEnd := tStart + min(r.unit, colEnd-tStart)
			tileWanted := entryOverlaps(tStart, tEnd)
			for start := tStart; start < tEnd; {
				end := start + min(block, tEnd-start)
				b := newBlock(start, end, tileWanted && entryOverlaps(start, end), tileWanted)
				b.tile = t
				grid = append(grid, b)
				start = end
			}
		}
	} else {
		block, windowStart, windowEnd := hi-lo, lo, hi
		needed := []bool{true}
		wanted := []bool{true}
		perUnit := 1
		if r.unit > 0 {
			block = int64(prefetchBlockMax)
			if r.unit < block || r.unit%block != 0 {
				block = r.unit
			}
			windowStart = lo / r.unit * r.unit
			windowEnd = (hi + r.unit - 1) / r.unit * r.unit
			if (windowEnd-windowStart)/block > prefetchWindowBlocks {
				return nil, 0, false, false, nil
			}
			n := int((windowEnd - windowStart) / block)
			needed = make([]bool, n)
			for i := range entries {
				e := &entries[i]
				if !e.ranged() {
					continue
				}
				for j := (e.Offset - windowStart) / block; j <= (e.Offset+e.Size-1-windowStart)/block; j++ {
					needed[j] = true
				}
			}
			perUnit = int(r.unit / block)
			wanted = make([]bool, (n+perUnit-1)/perUnit)
			for j := range needed {
				wanted[j/perUnit] = wanted[j/perUnit] || needed[j]
			}
		}
		grid = make([]prefetchBlock, 0, len(needed))
		for j, start := 0, windowStart; start < windowEnd; j, start = j+1, start+block {
			grid = append(grid, newBlock(start, min(start+block, windowEnd), needed[j], wanted[j/perUnit]))
		}
	}

	// Find the bytes being read under one lock: a block a fill holds is joined, and a
	// block fills hold only some bytes of is split into pieces, those they hold joined.
	f := &d.prefetchObjects
	f.mu.Lock()
	if _, ok := f.openLocked(); !ok {
		f.mu.Unlock()
		return nil, 0, false, false, nil
	}
	blocks := make([]prefetchBlock, 0, len(grid))
	for _, b := range grid {
		if b.state != blockMissing {
			blocks = append(blocks, b)
			continue
		}
		pieces := f.coverLocked(diskPath, r.index, b.lo, b.hi, r.caches, nil)
		if len(pieces) == 1 {
			if pieces[0].o != nil {
				b.state = blockJoined
			}
			blocks = append(blocks, b)
			continue
		}
		for _, p := range pieces {
			piece := newBlock(p.start, p.end, b.needed, b.wanted)
			piece.tile = b.tile
			if p.o != nil && piece.state == blockMissing {
				piece.state = blockJoined
			}
			blocks = append(blocks, piece)
		}
	}
	f.mu.Unlock()
	// Bytes a fill the read joined failed to read fail the read.
	for i := range blocks {
		if b := &blocks[i]; b.state == blockMissing && b.needed {
			if err := joinedFillFailure(ctx, r.filePath, r.joined, b.start, b.end); err != nil {
				return nil, 0, false, false, err
			}
		}
	}
	var pending [][2]int
	for i := 0; i < len(blocks); {
		if blocks[i].state != blockMissing || !blocks[i].wanted {
			i++
			continue
		}
		if r.bounded {
			j, hasNeeded := i, false
			tile := blocks[i].tile
			for j < len(blocks) && blocks[j].state == blockMissing && blocks[j].wanted && blocks[j].tile == tile {
				if blocks[j].needed {
					hasNeeded = true
				}
				j++
			}
			if hasNeeded {
				pending = append(pending, [2]int{i, j - 1})
			}
			i = j
			continue
		}
		j, first := i, -1
		for j < len(blocks) && blocks[j].state == blockMissing && blocks[j].wanted {
			if first < 0 && blocks[j].needed {
				first = j
			}
			j++
		}
		if first >= 0 {
			pending = append(pending, [2]int{first, j - 1})
			if first > i {
				pending = append(pending, [2]int{i, first - 1})
			}
		}
		i = j
	}

	// Each run is a fill of the read, registered at once, or the fill holding its bytes it
	// joins.
	var runs []*readRun
	var own []*cacheFill
	for _, pr := range pending {
		start, end := blocks[pr[0]].lo, blocks[pr[1]].hi
		if size, ok := d.prefetched.size(diskPath); ok && r.unit > 0 && start < size && size < end {
			// A run reads to the object's end, not past it.
			end = size
		}
		run := &readRun{first: pr[0], last: pr[1]}
		p := d.ownFill(ctx, r, start, end)
		if p == nil {
			// A read that skips cache writes and does not fit memory only joins.
			f.mu.Lock()
			run.got, run.release = heldLocked(f.joinableLocked(diskPath, r.index, start, end, r.caches))
			f.mu.Unlock()
			if run.got == nil {
				for _, r := range runs {
					r.release()
				}
				return nil, 0, false, false, nil
			}
			runs = append(runs, run)
			continue
		}
		// A concurrent fill may publish and retire after the initial
		// range snapshot. Recheck at registration even for an exact read.
		// Index reads bypass the range cache.
		run.got, run.err = d.registerFill(ctx, p)
		if run.got == p {
			own = append(own, p)
			if r.unit == 0 {
				go p.run(nil)
			}
		}
		run.release = func() {}
		if run.got != nil {
			run.release = sync.OnceFunc(run.got.release)
		}
		if run.got == p && r.unit > 0 && !p.readStarted {
			// A buffered run holds its buffer only while the read copies from it.
			run.copyHolds = true
			run.release()
		}
		for run.last > run.first && blocks[run.last].lo >= p.end {
			run.last--
		}
		runs = append(runs, run)
	}
	defer func() {
		for _, r := range runs {
			r.release()
		}
	}()
	if r.unit > 0 {
		startInOrder(own)
	}
	remaining := make(map[*readRun]int)
	for _, run := range runs {
		for j := run.first; j <= run.last; j++ {
			if blocks[j].needed {
				blocks[j].state, blocks[j].run = blockInFlight, run
				remaining[run]++
			}
		}
		if remaining[run] == 0 {
			run.release()
		}
	}

	// Take the bytes of each needed block, each once it is known to exist, so bytes past
	// the end of the object are never allocated. A fill is released once the last needed
	// block it holds is read.
	// A run can join an existing fill even after planning a cache miss.
	// Only a read served entirely by its own fills is known to be fresh.
	reused := len(own) != len(runs)
	cached := true
	// fromFill returns the bytes of b from the fill reading them, holding it while it reads.
	// It returns nil when they are not read, with the error failing the read.
	fromFill := func(b *prefetchBlock) ([]byte, error) {
		var o *cacheFill
		var release func()
		if run := b.run; run != nil {
			if run.err != nil {
				return nil, readFailure(ctx, r.filePath, fromSource, run.err)
			}
			o = run.got
			release = func() {
				if remaining[run]--; remaining[run] == 0 {
					run.release()
				}
			}
			if run.copyHolds {
				f.mu.Lock()
				if o.done {
					o = nil
				} else {
					o.hold()
					release = o.release
				}
				f.mu.Unlock()
			}
		} else {
			// The read joins the block as it chose to when it planned it.
			f.mu.Lock()
			o, release = heldLocked(f.joinableLocked(diskPath, r.index, b.start, b.end, r.caches))
			f.mu.Unlock()
		}
		var data []byte
		var err error = errPrefetchMissed
		if o != nil {
			data, err = o.readBytes(ctx, b.start, b.end)
		}
		release()
		if err == nil {
			cached = cached && o.caches()
			return data, nil
		}
		// A failed read of object storage fails the read. A fill that caches its bytes and
		// ended before the read reached the block left them in a cached range.
		if err := readFailure(ctx, r.filePath, fromSource, err); err != nil {
			return nil, err
		}
		if r.index || o != nil && !o.caches() {
			return nil, nil
		}
		reused = true
		data, _ = d.cachedBytes(ctx, r.filePath, b.start, b.end)
		return data, nil
	}
	// A window, bounded by prefetchWindowBlocks, holds each block at its offset, past the
	// blocks no entry takes; the pieces of the one range follow each other.
	var out []byte
	if r.unit > 0 {
		out = make([]byte, hi-lo)
	}
	var parts [][]byte
	for i := 0; i < len(blocks); i++ {
		b := &blocks[i]
		if !b.needed {
			continue
		}
		var data []byte
		if b.state == blockCached || b.state == blockJoined {
			reused = true
		}
		switch b.state {
		case blockInFlight, blockJoined:
			var err error
			if data, err = fromFill(b); err != nil {
				return nil, len(own), false, false, err
			}
		case blockCached:
			data, _ = d.cachedBytes(ctx, r.filePath, b.start, b.end)
		}
		if data == nil {
			return nil, len(own), false, false, nil
		}
		if out != nil {
			copy(out[b.start-lo:], data)
			continue
		}
		parts = append(parts, data)
	}
	if out == nil {
		out = parts[0]
		if len(parts) > 1 {
			out = make([]byte, 0, hi-lo)
			for _, part := range parts {
				out = append(out, part...)
			}
		}
	}
	if reused {
		for i := range entries {
			if !entries[i].done {
				entries[i].reusedRange = true
			}
		}
	}
	return out, len(own), true, cached || r.unit > 0, nil
}

// joinedFillFailure returns the storage error a fill of joined failed with for bytes in
// [lo, hi) it held, or nil. A fill that stopped is waited for until it ends.
func joinedFillFailure(ctx context.Context, filePath string, joined []*cacheFill, lo, hi int64) error {
	for _, p := range joined {
		a, b := max(lo, p.start), min(hi, p.end)
		if a >= b {
			continue
		}
		select {
		case <-p.endedCh:
		default:
			if p.live() {
				continue
			}
			wait := ReadWaitTrackerFromContext(ctx)
			start := wait.Start()
			select {
			case <-p.endedCh:
				wait.Stop(start)
			case <-ctx.Done():
				wait.Stop(start)
				return ctx.Err()
			}
		}
		o := p.joinableDownload()
		if o == nil {
			continue
		}
		if err := readFailure(ctx, filePath, fromSource, o.failure(a-p.start, b-p.start)); err != nil {
			return err
		}
	}
	return nil
}

// ownFill returns the fill of the bytes [start, end) of the read r makes, unregistered,
// or nil when the read only joins fills: a read of the one range that skips cache writes
// of bytes that do not fit memory.
func (d *DiskCache) ownFill(ctx context.Context, r fillRead, start, end int64) *cacheFill {
	p := d.newFill(r.filePath, start, end, r.src)
	p.setContext(context.WithoutCancel(ctx))
	p.policy = r.policy
	memory := d.memoryBacked(end-start, requestClassOf(ctx) == backgroundRequest)
	if r.unit > 0 {
		// A buffered run outlives the read; one in a file is stopped once no read uses it
		// before it began.
		p.readStarted = !memory
		return p
	}
	if !memory && r.policy.Any(SkipDiskCacheWrites) {
		return nil
	}
	p.index = r.index
	p.readStarted = true
	p.skipCache, p.joinsCaching, p.noFile = memory, r.caches, r.policy.Any(SkipDiskCacheWrites)
	return p
}

// startInOrder runs the fills, registered, each on its own goroutine, starting each once
// the one before holds room, is file-backed or ended.
func startInOrder(fills []*cacheFill) {
	if len(fills) == 0 {
		return
	}
	go func() {
		for _, p := range fills {
			admitted := make(chan struct{})
			go p.run(func() { close(admitted) })
			<-admitted
		}
	}()
}

// readDownload reads the bytes of download o from off into dst, once they are written. It
// reports whether it read them, and whether the download wrote them.
func readDownload(ctx context.Context, o *objectDownload, off int64, dst []byte) (read, written bool) {
	if _, ok := o.waitFor(ctx, off, off+int64(len(dst))); !ok {
		return false, false
	}
	held, err := o.with(func(f io.ReaderAt) error {
		_, err := f.ReadAt(dst, off)
		return err
	})
	return held && err == nil, true
}

// errPrefetchMissed is returned by a read of a fill that ended without the bytes.
var errPrefetchMissed = moerr.NewInternalErrorNoCtx("fileservice: prefetch object ended without the bytes")

// errPrefetchClosed is the error of a fill the disk cache closed on before it started.
var errPrefetchClosed = moerr.NewInternalErrorNoCtx("fileservice: disk cache closed during a prefetch")

// acquireUntil waits for room of g for a request under ctx until ctx or closing ends.
func acquireUntil(ctx context.Context, g *objectStorageServer, closing context.Context) (*requestRoom, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(closing, cancel)()
	return g.acquire(ctx)
}

// readCachedBytes reads len(dst) bytes at offset of the object at filePath from what the
// disk cache holds of them: the smallest cached range holding them, or the cached ranges
// holding them together. It reports whether it read them.
// cachedBytes returns the bytes [start, end) of the object at filePath from cached
// ranges, allocated only when cached ranges cover them.
func (d *DiskCache) cachedBytes(ctx context.Context, filePath string, start, end int64) ([]byte, bool) {
	key := d.objectKey(filePath)
	if _, ok := smallestContaining(d.ranges.of(key), start, end-start, nil); !ok {
		if !d.ranges.covers(key, start, end-start) {
			return nil, false
		}
	}
	out := make([]byte, end-start)
	if !d.readCachedBytes(ctx, filePath, start, out) {
		return nil, false
	}
	return out, true
}

func (d *DiskCache) readCachedBytes(ctx context.Context, filePath string, offset int64, dst []byte) bool {
	return d.readCachedBytesOf(ctx, d.objectKey(filePath), offset, dst)
}

// readCachedBytesOf is readCachedBytes of the object with key.
func (d *DiskCache) readCachedBytesOf(ctx context.Context, key string, offset int64, dst []byte) bool {
	end := offset + int64(len(dst))
	if r, ok := smallestContaining(d.ranges.of(key), offset, int64(len(dst)), nil); ok && d.cache.Contains(r.diskPath) {
		return d.readCachedRange(ctx, key, r, offset, dst)
	}
	if rs, ok := d.ranges.covering(key, offset, int64(len(dst))); ok {
		for _, r := range rs {
			lo, hi := max(offset, r.offset), min(end, r.offset+r.size)
			if !d.cache.Contains(r.diskPath) || !d.readCachedRange(ctx, key, r, lo, dst[lo-offset:hi-offset]) {
				return false
			}
		}
		return true
	}
	return false
}

// readCachedRange reads len(dst) bytes at offset of the object with key from the cached
// range r. A range it cannot read is dropped.
func (d *DiskCache) readCachedRange(ctx context.Context, key string, r cachedRange, offset int64, dst []byte) bool {
	opened, ok := d.files.open(ctx, r.diskPath)
	if !ok {
		d.cachedFileExists(ctx, r.diskPath)
		return false
	}
	defer d.files.close(opened)
	if _, err := opened.file.ReadAt(dst, offset-r.offset); err != nil {
		d.dropCachedRange(key, r.diskPath, opened.file)
		return false
	}
	d.cache.Get(ctx, r.diskPath)
	return true
}

// dropCachedRange has the publisher remove the cached range at diskPath of the object with
// key, whose file f is short or unreadable, while f is still its file. A range whose file
// is not removed stays in the cache, stale.
func (d *DiskCache) dropCachedRange(key, diskPath string, f *os.File) {
	info, err := f.Stat()
	if err != nil {
		return
	}
	d.pub.queue(key, queuedJob{"repair", diskPath}, func() error {
		if !sameFileAt(info, diskPath) {
			return nil
		}
		err := os.Remove(diskPath)
		d.files.changed(diskPath)
		if err != nil && !os.IsNotExist(err) {
			d.ranges.retire(diskPath, key)
			return err
		}
		d.cache.Delete(context.Background(), diskPath)
		return nil
	})
}

// cachedFileExists reports whether the cache file at diskPath is on disk; when it is
// missing, its index entry is dropped.
func (d *DiskCache) cachedFileExists(ctx context.Context, diskPath string) bool {
	if _, err := os.Stat(diskPath); !os.IsNotExist(err) {
		return true
	}
	d.cache.Delete(ctx, diskPath)
	return false
}

const (
	// flightBufMinShift and flightBufMaxShift bound the power-of-two sizes of the flight
	// buffers kept for reuse; a larger flight allocates its own.
	flightBufMinShift = 16
	flightBufMaxShift = 25
)

// flightBufs keeps released flight buffers for reuse, by power-of-two size.
var flightBufs [flightBufMaxShift - flightBufMinShift + 1]sync.Pool

// flightBufShift returns the power of two of the buffer of a flight of n bytes.
func flightBufShift(n int64) int {
	return max(bits.Len64(uint64(max(n, 1)-1)), flightBufMinShift)
}

// flightBufSize returns the bytes of the buffer of a flight of n bytes.
func flightBufSize(n int64) int64 {
	if shift := flightBufShift(n); shift <= flightBufMaxShift {
		return 1 << shift
	}
	return n
}

// getFlightBuf returns a buffer of n bytes, of capacity flightBufSize(n).
func getFlightBuf(n int64) []byte {
	shift := flightBufShift(n)
	if shift > flightBufMaxShift {
		return make([]byte, n)
	}
	if b, ok := flightBufs[shift-flightBufMinShift].Get().(*[]byte); ok {
		return (*b)[:n]
	}
	return make([]byte, n, 1<<shift)
}

// putFlightBuf keeps b, from getFlightBuf, for reuse.
func putFlightBuf(b []byte) {
	c := int64(cap(b))
	if c == 0 || flightBufSize(c) != c || c > 1<<flightBufMaxShift {
		return
	}
	b = b[:c]
	flightBufs[flightBufShift(c)-flightBufMinShift].Put(&b)
}

// cacheFill is a fill: a download of the bytes [start, end) of an object into one cache,
// the disk cache or, when index is set, the index-file cache. A whole object is the range
// [0, size). From when it is registered until it ends it is in the fills of the disk
// cache: waiting, in the order of the waiting fills, holding nothing, or running. Reads
// join it for the bytes it holds, written into its buffer or its cache file.
type cacheFill struct {
	d                  *DiskCache
	filePath, diskPath string
	index              bool
	src                objectSource
	start, end         int64
	whole              bool
	// content is set on a fill of the whole object from bytes the write path holds, which
	// is registered with its download and ends once its file is published.
	content bool
	// policy is the policy a buffered range is cached under. skipCache leaves a buffered
	// range out of the cache; joinsCaching is then set when the read that starts it caches
	// its entries, so reads that cache join it. noFile is set when it is buffered or reads
	// nothing.
	policy                          Policy
	skipCache, joinsCaching, noFile bool
	// readStarted is set on a fill a read started, which is stopped once no read uses it,
	// no prefetch keeps it and no part of its download began.
	readStarted bool

	// Guarded by the lock of the fills.
	req   ObjectPrefetch
	scans []*PrefetchScan
	seq   uint64
	pos   int // in the waiting fills; -1 when not waiting
	// joiners counts the reads waiting for it to start; splitAt is where the first read
	// that joined it waiting needs its bytes from; joined are the running fills a fill of
	// the whole object takes bytes from, promoted with it.
	joiners int
	splitAt int64
	joined  []*cacheFill
	// queued is set on a fill a prefetch made; running once it started; background while
	// the server counts it among its background fills. When counted is set, endLocked
	// calls reads.Done. A queued whole fill tracks its worker separately instead.
	queued, running, background, counted bool
	// prefetched is set on a whole fill PrefetchFile made.
	prefetched bool
	// kept is set on one a read started that a prefetch relies on. handedOff is set once
	// its file is handed to its publisher: it stays registered until the file is
	// published. done is set once it ended.
	kept, handedOff, done bool
	closing               context.Context
	promoted              chan struct{}

	ctx       context.Context
	cancel    context.CancelFunc
	ready     chan struct{} // closed once reads can join its download, or it ended
	readyOnce sync.Once
	endedCh   chan struct{}
	dropped   atomic.Bool
	// Only the winning owner's first GET or endLocked takes this permit.
	reserved atomic.Pointer[ReadStartup]

	mu          sync.Mutex
	download    *objectDownload
	fileBacking bool // run selected the file path before it opens its download
	holds       int
	// retireDue is set once its download is done: it is retired once no hold is left.
	retireDue   bool
	stopOnClose func() bool
}

type fillCtxKey struct{}

// newFill returns an unregistered fill of the bytes [start, end) of the object at
// filePath, read from src.
func (d *DiskCache) newFill(filePath string, start, end int64, src objectSource) *cacheFill {
	return &cacheFill{d: d, filePath: filePath, diskPath: d.objectKey(filePath), src: src, start: start, end: end, pos: -1,
		ready: make(chan struct{}), endedCh: make(chan struct{}), promoted: make(chan struct{})}
}

func (p *cacheFill) setContext(ctx context.Context) {
	ctx, p.cancel = context.WithCancel(WithoutReadWaitTracking(ctx))
	p.ctx = context.WithValue(ctx, fillCtxKey{}, p)
}

// fillOf returns the fill whose download ctx is of, or nil.
func fillOf(ctx context.Context) *cacheFill {
	p, _ := ctx.Value(fillCtxKey{}).(*cacheFill)
	return p
}

// isDownload reports whether ctx is that of a fill's download.
func isDownload(ctx context.Context) bool { return fillOf(ctx) != nil }

func (p *cacheFill) size() int64 { return p.end - p.start }

func (p *cacheFill) isPromoted() bool {
	select {
	case <-p.promoted:
		return true
	default:
		return false
	}
}

func (p *cacheFill) markReady() { p.readyOnce.Do(func() { close(p.ready) }) }

func (p *cacheFill) stopContext() {
	if p.cancel != nil {
		p.cancel()
	}
}

// live reports whether p was not stopped, or its download wrote every byte and no delete
// of its object stopped it.
func (p *cacheFill) live() bool {
	if p.dropped.Load() {
		return false
	}
	if p.ctx == nil || p.ctx.Err() == nil {
		return true
	}
	o := p.joinableDownload()
	return o != nil && o.isComplete()
}

// hasBytes reports whether its download wrote the bytes [lo, hi), or may still.
func (p *cacheFill) hasBytes(lo, hi int64) bool {
	o := p.joinableDownload()
	return o == nil || o.hasBytes(lo-p.start, hi-p.start)
}

// fileBacked reports whether p writes its bytes into its cache file.
func (p *cacheFill) fileBacked() bool {
	o := p.joinableDownload()
	return o != nil && !o.memory
}

// caches reports whether p caches its bytes: all but a buffered one that skips the cache.
func (p *cacheFill) caches() bool {
	if !p.skipCache {
		return true
	}
	o := p.joinableDownload()
	return !p.noFile && (o == nil || !o.memory)
}

// endsCached reports whether its bytes end cached, by it or by the read that started it:
// a read that caches its bytes joins only one whose bytes end cached.
func (p *cacheFill) endsCached() bool { return !p.skipCache || p.joinsCaching || p.fileBacked() }

func (p *cacheFill) hold() {
	p.mu.Lock()
	p.holds++
	p.mu.Unlock()
}

// release drops a hold. One a read started is stopped when no read uses it, no prefetch
// keeps it and no part of its download began, under the lock joins take, so no join takes
// one that stops. Its download is retired once it is done and no hold is left.
func (p *cacheFill) release() {
	if p.readStarted {
		f := &p.d.prefetchObjects
		f.mu.Lock()
		defer f.mu.Unlock()
	}
	p.mu.Lock()
	p.holds--
	o := p.download
	stop := p.readStarted && !p.kept && p.holds == 0 && (o == nil || !o.hasBegun())
	retire := p.holds == 0 && p.retireDue && o != nil
	p.mu.Unlock()
	if stop {
		p.stopContext()
	}
	if retire {
		o.retire()
	}
}

// readAt waits until p began its download, then reads its bytes [off, off+len(dst)) of
// the object into dst as they arrive. It returns the error p failed with, ctx's, or
// errPrefetchMissed when it ended without them.
// readBytes returns the bytes [off, end) of p once p wrote them; it allocates them only
// then, so a range past the end of the object is not allocated. It fails as readAt does.
func (p *cacheFill) readBytes(ctx context.Context, off, end int64) ([]byte, error) {
	if err := p.waitReady(ctx); err != nil {
		return nil, err
	}
	o := p.joinableDownload()
	if o == nil {
		return nil, errPrefetchMissed
	}
	if _, covered := o.waitFor(ctx, off-p.start, end-p.start); !covered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := o.failure(off-p.start, end-p.start); err != nil {
			return nil, err
		}
		return nil, errPrefetchMissed
	}
	out := make([]byte, end-off)
	if read, _ := readDownload(ctx, o, off-p.start, out); !read {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, errPrefetchMissed
	}
	return out, nil
}

// waitReady waits until p began its download, or ctx ends.
func (p *cacheFill) waitReady(ctx context.Context) error {
	wait := ReadWaitTrackerFromContext(ctx)
	start := wait.Start()
	defer wait.Stop(start)
	p.offerStartup(ctx)
	select {
	case <-p.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *cacheFill) readAt(ctx context.Context, off int64, dst []byte) error {
	if err := p.waitReady(ctx); err != nil {
		return err
	}
	o := p.joinableDownload()
	if o == nil {
		return errPrefetchMissed
	}
	if read, written := readDownload(ctx, o, off-p.start, dst); !read {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A failure that ended the download before it wrote the bytes fails the read.
		if err := o.failure(off-p.start, off-p.start+int64(len(dst))); err != nil && !written {
			return err
		}
		return errPrefetchMissed
	}
	return nil
}

// retireDownload retires the download of p, done, once no hold is left.
func (p *cacheFill) retireDownload() {
	p.mu.Lock()
	p.retireDue = true
	o := p.download
	retire := p.holds == 0 && o != nil
	p.mu.Unlock()
	if retire {
		o.retire()
	}
}

// stop cancels p.
func (p *cacheFill) stop() {
	p.dropped.Store(true)
	p.stopContext()
}

func (p *cacheFill) joinableDownload() *objectDownload {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.download
}

// started gives p its download o, which reads can join from then.
// canBufferForRecovery includes a range registered before its first admission.
func (p *cacheFill) canBufferForRecovery() bool {
	if p.whole || p.size() <= 0 || p.size() > p.d.memoryPrefetchMax || p.src.g == nil {
		return false
	}
	if _, ok := p.src.g.raw.(rangeAttemptStorage); !ok {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.fileBacking && (p.download == nil || p.download.memory)
}

func (p *cacheFill) started(o *objectDownload) {
	p.mu.Lock()
	p.download = o
	p.mu.Unlock()
	p.markReady()
}

// endLocked ends p with err, why it cached nothing: p leaves the waiting fills and the
// fills, unless its file is handed to its publisher, which forgets it once published, and
// frees what it was counted for. It reports false when p had ended.
func (d *DiskCache) endLocked(p *cacheFill, err error) bool {
	if p.done {
		return false
	}
	p.done = true
	if s := p.reserved.Swap(nil); s != nil {
		s.release(true)
	}
	f := &d.prefetchObjects
	if p.pos >= 0 {
		f.waitingFills.remove(p)
		if !p.isPromoted() {
			f.queuedBytes -= p.size()
		}
	}
	if !p.handedOff {
		f.forgetLocked(p)
		p.stopContext()
	}
	if p.background {
		d.server.endFill()
		p.background = false
	}
	if p.queued && p.running && !p.whole {
		d.countPrefetch(p.req, err)
	}
	p.mu.Lock()
	buffered := p.download != nil && p.download.memory
	p.mu.Unlock()
	if buffered {
		p.retireDownload()
	}
	if p.counted {
		p.counted = false
		f.reads.Done()
	}
	close(p.endedCh)
	p.markReady()
	return true
}

// finish ends p with err, why it cached nothing, and starts the waiting fills.
func (p *cacheFill) finish(err error) {
	f := &p.d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	p.d.endLocked(p, err)
	p.d.startFillsLocked()
}

// registerFill registers p, made by a read under ctx, running, and returns it held, for
// the caller to run. It returns instead, held, the fill holding the bytes of p that reads
// can join, promoting it for a foreground read; neither once a non-index range is cached;
// errPrefetchClosed once the cache is closed.
func (d *DiskCache) registerFill(ctx context.Context, p *cacheFill) (*cacheFill, error) {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	closing, ok := f.openLocked()
	if !ok {
		return nil, errPrefetchClosed
	}
	if !p.index && d.ranges.covers(p.diskPath, p.start, p.size()) {
		return nil, nil
	}
	if j := f.holdingLocked(p); j != nil {
		if requestClassOf(ctx) != backgroundRequest {
			d.promoteObjectLocked(j)
		}
		j.hold()
		return j, nil
	}
	p.closing, p.running, p.counted = closing, true, true
	f.registerLocked(p, nil)
	f.reads.Add(1)
	p.hold()
	return p, nil
}

// run downloads the bytes of p, registered and running, and ends it: into a buffer when
// they are at most disk-prefetch-memory-max bytes and the buffer fits the memory of the
// server once its request holds room, then caches them unless skipCache is set; otherwise,
// unless noFile is set, into its cache file. admitted, when set, is called once its
// request holds room, or it is file-backed or ended. The closing of the cache or a delete
// of the object cancels it.
func (p *cacheFill) run(admitted func()) {
	d := p.d
	once := sync.OnceFunc(func() {
		if admitted != nil {
			admitted()
		}
	})
	defer once()
	defer context.AfterFunc(p.closing, p.cancel)()
	if d.memoryBacked(p.size(), requestClassOf(p.ctx) == backgroundRequest) {
		buffered, err := p.runBuffered(once)
		if buffered || err != nil || p.noFile {
			p.finish(err)
			return
		}
	} else if p.noFile {
		p.finish(nil)
		return
	}
	p.mu.Lock()
	p.fileBacking = true
	p.mu.Unlock()
	once()
	d.downloadFile(p)
}

// runBuffered reads the bytes of p into a buffer, once its first request holds
// room and the buffer fits the memory of the server, and caches them unless skipCache is
// set. It reports false, with no error, when the buffer does not fit.
func (p *cacheFill) runBuffered(admitted func()) (bool, error) {
	d := p.d
	room, err := acquireUntil(p.ctx, p.src.g, p.closing)
	if err != nil {
		return false, err
	}
	defer room.end()
	n, charge := p.size(), flightBufSize(p.size())
	if !d.server.takeMemory(charge, room.class) {
		return false, nil
	}
	o := newBufferDownload(getFlightBuf(n), d.server, charge, room.class)
	p.started(o)
	admitted()
	err = p.src.g.readBufferedRange(p.ctx, p.closing, room, p.filePath, rangeRead{
		key: p.src.key, start: p.start, end: p.end, buf: o.buf, progress: fillProgress{download: o},
	})
	written := o.writtenFrom(0)
	failure := err
	if err != nil && (sourceStopped(err) || p.ctx.Err() != nil) {
		failure = nil
	}
	o.endWith(err == nil && written == n, failure)
	if err == nil && written == 0 {
		err = errSourceShort
	}
	if err == nil && !p.skipCache {
		err = d.Update(p.ctx, &IOVector{
			FilePath: p.filePath,
			Policy:   p.policy,
			Entries:  []IOEntry{{Offset: p.start, Size: written, Data: o.buf[:written]}},
		}, false)
	}
	return true, err
}

// prefetchObjects is the fills of the disk cache, in every state, by the disk path of
// their object.
type prefetchObjects struct {
	mu     sync.Mutex
	m      map[string][]*cacheFill
	closed bool
	// waitingFills are the fills waiting to start, in order; queuedBytes are the bytes of
	// the waiting background fills.
	waitingFills fillQueue
	queuedBytes  int64
	fillSeq      uint64
	// fillsMax is the most background fills of the cache run at once, 0 for the server's
	// bound.
	fillsMax int
	// runWhole runs a fill of the whole object.
	runWhole func(context.Context, *cacheFill)
	reads    sync.WaitGroup // running fills
	// closing is canceled when the cache closes; it cancels the running fills.
	closing     context.Context
	cancelReads context.CancelFunc
}

// registerLocked registers p, unless fc, the fence the work that made p took before it
// checked for a delete of the object, is tripped, and reports whether it did. A delete trips
// fc before, under f.mu and before it returns, it stops the fills registered; so a fill a
// delete does not stop is one registered after the delete stopped fills, which downloads
// only after it registers. A fill a read makes has no fence: the read is counted before
// it checks for a delete.
func (f *prefetchObjects) registerLocked(p *cacheFill, fc *fence) bool {
	if fc.isTripped() {
		return false
	}
	if f.m == nil {
		f.m = make(map[string][]*cacheFill)
	}
	f.m[p.diskPath] = append(f.m[p.diskPath], p)
	return true
}

func (f *prefetchObjects) forgetLocked(p *cacheFill) {
	fills := slices.DeleteFunc(f.m[p.diskPath], func(o *cacheFill) bool { return o == p })
	if len(fills) == 0 {
		delete(f.m, p.diskPath)
	} else {
		f.m[p.diskPath] = fills
	}
}

// openLocked returns the context the closing of the cache cancels, or false once the cache
// is closed.
func (f *prefetchObjects) openLocked() (context.Context, bool) {
	if f.closed {
		return nil, false
	}
	if f.closing == nil {
		f.closing, f.cancelReads = context.WithCancel(context.Background())
	}
	return f.closing, true
}

// heldLocked holds o, when set, for a read that joins it, promoting it, and returns it with
// the function releasing it once.
func heldLocked(o *cacheFill) (*cacheFill, func()) {
	if o == nil {
		return nil, func() {}
	}
	o.d.promoteObjectLocked(o)
	o.hold()
	return o, sync.OnceFunc(o.release)
}

// stopFills ends the waiting fills of the object at diskPath and stops the others,
// without waiting for them.
func (d *DiskCache) stopFills(diskPath string) {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, p := range slices.Clone(f.m[diskPath]) {
		if p.pos >= 0 {
			d.endLocked(p, nil)
		} else {
			p.stop()
		}
	}
	d.startFillsLocked()
}

// closePrefetches ends the waiting fills, stops the others at once and waits for them, or
// ctx.
func (d *DiskCache) closePrefetches(ctx context.Context) {
	f := &d.prefetchObjects
	f.mu.Lock()
	f.closed = true
	for _, g := range f.waitingFills.groups {
		for len(g.fills) > 0 {
			d.endLocked(g.fills[0], nil)
		}
	}
	for _, fills := range f.m {
		for _, p := range fills {
			p.stop()
		}
	}
	cancelReads := f.cancelReads
	f.mu.Unlock()
	if cancelReads != nil {
		cancelReads()
	}
	done := make(chan struct{})
	go func() {
		f.reads.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// joinsLocked reports whether a read of the bytes [lo, hi) of the cache index names may
// join o: o is a live fill of that cache holding them and, when cached is set, whose bytes
// end cached.
func joinsLocked(o *cacheFill, index bool, lo, hi int64, cached bool) bool {
	return o.start <= lo && hi <= o.end && o.index == index && o.live() && o.hasBytes(lo, hi) &&
		(!cached || o.endsCached())
}

// joinableLocked returns the first fill of diskPath, in the order they registered, that
// joinsLocked allows for a read of [lo, hi).
func (f *prefetchObjects) joinableLocked(diskPath string, index bool, lo, hi int64, cached bool) *cacheFill {
	for _, o := range f.m[diskPath] {
		if joinsLocked(o, index, lo, hi, cached) {
			return o
		}
	}
	return nil
}

// coverPiece is a piece of a read's bytes, [start, end), and the fill holding them that
// the read joins, nil when none does.
type coverPiece struct {
	start, end int64
	o          *cacheFill
}

// coverLocked splits [lo, hi) into pieces in order: each run of bytes a fill of diskPath
// that joinsLocked allows holds, taking at each byte the one that holds the most bytes from
// it, and each run of bytes none holds. A whole download joins only running fills.
func (f *prefetchObjects) coverLocked(diskPath string, index bool, lo, hi int64, cached bool, whole *cacheFill) []coverPiece {
	var held []*cacheFill
	pastSelf := false
	for _, o := range f.m[diskPath] {
		if whole != nil {
			// Whole downloads can overlap while the object size is being
			// learned. Only join earlier ones in registration order so two
			// downloads cannot wait for each other's unwritten bytes.
			// Range fills fetch their own bytes and can be joined in either order.
			if o == whole {
				pastSelf = true
				continue
			}
			if !o.running || (pastSelf && o.whole) {
				continue
			}
		}
		if o.start < hi && lo < o.end && joinsLocked(o, index, max(o.start, lo), min(o.end, hi), cached) {
			held = append(held, o)
		}
	}
	var pieces []coverPiece
	for pos := lo; pos < hi; {
		var best *cacheFill
		next := hi
		for _, o := range held {
			if o.start <= pos && pos < o.end {
				if best == nil || o.end > best.end {
					best = o
				}
			} else if o.start > pos {
				next = min(next, o.start)
			}
		}
		if best != nil {
			next = min(best.end, hi)
		}
		pieces = append(pieces, coverPiece{start: pos, end: next, o: best})
		pos = next
	}
	return pieces
}

// holdingLocked returns the fill other than p, of its object and cache, holding the bytes
// of p that p joins instead of downloading them: one reads can join that caches them, or a
// live one that caches them and has them or may still.
func (f *prefetchObjects) holdingLocked(p *cacheFill) *cacheFill {
	for _, o := range f.m[p.diskPath] {
		if o == p || o.index != p.index || !o.live() {
			continue
		}
		end := p.end
		if p.whole && o.whole && !o.content {
			// A queued fill may still be waiting for a slot or the merge key.
			// It can yield to PrefetchFile, so the leader cannot delegate to
			// it or infer EOF from it until its download exists.
			if o.queued && (p.prefetched || end == math.MaxInt64) && o.joinableDownload() == nil {
				continue
			}
			// A whole download can learn its end before publishing the size hint.
			if o.running && end == math.MaxInt64 {
				end = o.end
			}
		}
		if joinsLocked(o, p.index, p.start, end, !p.skipCache || p.joinsCaching) ||
			o.start <= p.start && end <= o.end && !o.skipCache && o.hasBytes(p.start, end) {
			return o
		}
	}
	return nil
}

// newWholeObject returns the fill of the whole object at diskPath, into the index-file
// cache when index is set: the fill of ctx when it is that fill, otherwise a new one,
// unregistered, downloaded under ctx.
func (d *DiskCache) newWholeObject(ctx context.Context, diskPath string, index bool) *cacheFill {
	if p := fillOf(ctx); p != nil && p.whole && p.diskPath == diskPath && p.index == index && p.running {
		return p
	}
	p := &cacheFill{d: d, diskPath: diskPath, index: index, end: math.MaxInt64, whole: true, pos: -1,
		ready: make(chan struct{}), endedCh: make(chan struct{}), promoted: make(chan struct{})}
	p.prefetched = ctx.Value(prefetchFileKey{}) != nil
	if requestClassOf(ctx) == backgroundRequest && promotionOf(ctx) == nil {
		ctx = withPromotion(ctx, p.promoted)
	}
	p.setContext(ctx)
	return p
}

type prefetchFileKey struct{}

// withPrefetchFile returns ctx under which the whole fill a write of a file makes is one
// PrefetchFile made.
func withPrefetchFile(ctx context.Context) context.Context {
	return context.WithValue(ctx, prefetchFileKey{}, true)
}

// newContentFill returns the unregistered fill of the whole object at diskPath from the
// bytes the write path holds, which registers with its download.
func (d *DiskCache) newContentFill(diskPath string) *cacheFill {
	p := &cacheFill{d: d, diskPath: diskPath, end: math.MaxInt64, whole: true, content: true, pos: -1,
		ready: make(chan struct{}), endedCh: make(chan struct{}), promoted: make(chan struct{})}
	p.setContext(context.Background())
	return p
}

// sizeFrom sets the end of p, the fill of a whole object, at the object's size layout
// gives, and returns where a read needs its bytes from first; the end stays unknown when
// layout does not tell the size.
func (p *cacheFill) sizeFrom(layout objectLayout) (splitAt int64) {
	if layout == nil {
		return 0
	}
	size, splitAt, err := layout(p.ctx)
	if err != nil {
		return 0
	}
	p.endAt(size)
	return splitAt
}

// wholeFill returns the live registered fill of the whole object at diskPath whose download
// started, of the index-file cache when index is set, or nil.
func (d *DiskCache) wholeFill(diskPath string, index bool) *cacheFill {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.wholeFillLocked(diskPath, index)
}

func (f *prefetchObjects) wholeFillLocked(diskPath string, index bool) *cacheFill {
	for _, p := range f.m[diskPath] {
		if p.whole && p.index == index && p.live() && p.joinableDownload() != nil {
			return p
		}
	}
	return nil
}

// objectEnd returns the end of p: the object's size for the fill of a whole object, or
// math.MaxInt64 while it is not known.
func (p *cacheFill) objectEnd() int64 {
	f := &p.d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	return p.end
}

// endAt sets the end of p, the fill of a whole object, at the object's size.
func (p *cacheFill) endAt(size int64) {
	if size <= 0 {
		return
	}
	f := &p.d.prefetchObjects
	f.mu.Lock()
	p.end = size
	f.mu.Unlock()
}

// admitWhole registers p, a whole-object download, unless a prefetch registered it. It
// reports false when the download is skipped, as for bytes another fill of its cache
// holds, or with why it stopped; a delete of the object or the closing of the cache stops
// it as a cancel does. It is skipped, promoting no other fill, when fc, the fence of its
// publication, is tripped before it registers.
func (p *cacheFill) admitWhole(fc *fence) (bool, error) {
	d := p.d
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := p.ctx.Err(); err != nil {
		return false, err
	}
	closing, ok := f.openLocked()
	if !ok {
		return false, context.Canceled
	}
	if !p.running && fc.isTripped() {
		return false, nil
	}
	if j := f.holdingLocked(p); j != nil {
		if requestClassOf(p.ctx) != backgroundRequest {
			d.promoteObjectLocked(j)
		}
		return false, nil
	}
	if !p.running {
		if !f.registerLocked(p, fc) {
			return false, nil
		}
		p.closing, p.running, p.counted = closing, true, true
		f.reads.Add(1)
	}
	p.stopOnClose = context.AfterFunc(p.closing, p.cancel)
	return true, nil
}

// endWhole ends p, a whole-object download, with why it cached nothing.
func (p *cacheFill) endWhole(err error) {
	if p.stopOnClose == nil {
		if !p.running {
			p.cancel()
		}
		return
	}
	p.stopOnClose()
	p.finish(err)
}

// downloadFile downloads the bytes of p, a fill, from its source into a file, waits for
// the publication of the file, and ends p.
func (d *DiskCache) downloadFile(p *cacheFill) {
	var err error
	defer func() { p.finish(err) }()
	start, end := p.start, p.end
	diskPath := d.pathForIOEntry(p.filePath, IOEntry{Offset: start, Size: end - start})
	key := d.objectKey(p.filePath)
	src := p.src
	src.start, src.end = start, end
	// A source that ends before its range does ends at the object's size, which a later run
	// of the object ends at.
	src.ended = func(size int64) {
		if size > start {
			d.storeFillSize(p, key, size)
		}
	}
	openReader := func(context.Context) (io.ReadCloser, error) { return &src, nil }
	layout := func(context.Context) (int64, int64, error) { return end - start, 0, nil }
	_, err = d.writeFileTo(p.ctx, diskPath, openReader, false, rangeFill, layout, diskFillTarget{d: d, diskPath: diskPath}, key, nil)
	if err != nil {
		err = d.observeWriteResult(diskPath, err)
	}
}

// storeFillSize records size as the size of the object with key, learned by p, while p is
// registered and no delete stopped it: a delete stops the registered fills, then forgets
// sizes.
func (d *DiskCache) storeFillSize(p *cacheFill, key string, size int64) {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	if !p.dropped.Load() && slices.Contains(f.m[p.diskPath], p) {
		d.prefetched.store(key, size)
	}
}

// fileFill returns the live file-backed fill of the object at objectPath, of the
// index-file cache when index is set, holding the bytes [lo, hi), and its download.
func (d *DiskCache) fileFill(objectPath string, index bool, lo, hi int64) (*cacheFill, *objectDownload) {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, p := range f.m[objectPath] {
		if o := p.joinableDownload(); o != nil && !o.memory && joinsLocked(p, index, lo, hi, false) {
			return p, o
		}
	}
	return nil, nil
}

var errObjectSizeUnknown = moerr.NewInternalErrorNoCtx("object size unknown")

// prefetchedObjectsMax is the most object sizes kept; past it they are dropped.
const prefetchedObjectsMax = 1 << 16

// prefetchedObjects holds, by disk path, the size of each object a prefetch told of.
type prefetchedObjects struct {
	mu sync.Mutex
	m  map[string]int64
}

// forget drops the size of the object at diskPath, which is deleted.
func (o *prefetchedObjects) forget(diskPath string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.m, diskPath)
}

func (o *prefetchedObjects) store(diskPath string, size int64) {
	o.storeFenced(diskPath, size, nil)
}

// storeFenced is store, unless f is tripped; a delete trips f before it forgets the size.
func (o *prefetchedObjects) storeFenced(diskPath string, size int64, f *fence) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if f != nil && f.isTripped() {
		return
	}
	if o.m == nil || len(o.m) >= prefetchedObjectsMax {
		o.m = make(map[string]int64)
	}
	o.m[diskPath] = size
}

func (o *prefetchedObjects) size(diskPath string) (int64, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	size, ok := o.m[diskPath]
	return size, ok
}

func init() {
	http.HandleFunc("/debug/prefetch_objects", func(w http.ResponseWriter, _ *http.Request) {
		allDiskCaches.Range(func(k, v any) bool {
			fmt.Fprintf(w, "disk cache %v\n", v)
			k.(*DiskCache).writePrefetchObjects(w)
			return true
		})
	})
}

// writePrefetchObjects writes the fills of d, one a line: its backing, object, bytes and
// state, then the bytes of the waiting background fills and the room and memory of the
// server. It copies them under the lock and writes them after.
func (d *DiskCache) writePrefetchObjects(w io.Writer) {
	f := &d.prefetchObjects
	f.mu.Lock()
	var lines []string
	for diskPath, fills := range f.m {
		for _, p := range fills {
			kind, state := "fill", "waiting for room"
			if o := p.joinableDownload(); o != nil {
				kind, state = map[bool]string{true: "memory", false: "file"}[o.memory], "running"
			}
			if p.pos >= 0 {
				state = "waiting"
			}
			if p.isPromoted() {
				state += ", foreground"
			}
			lines = append(lines, fmt.Sprintf("  %s %s [%d, %d) %s", kind, diskPath, p.start, p.end, state))
		}
	}
	queued := f.queuedBytes
	f.mu.Unlock()
	sort.Strings(lines)
	for _, l := range lines {
		fmt.Fprintln(w, l)
	}
	fmt.Fprintf(w, "  queued background fill bytes %d of %d\n", queued, d.fillQueueLimit())
	if g := d.server; g != nil {
		used := g.memoryInUse()
		fmt.Fprintf(w, "  memory foreground %d background %d of %d\n", used[foregroundRequest], used[backgroundRequest], g.memoryBudget())
		running, waiting := g.counts()
		fmt.Fprintf(w, "  requests of %d: foreground running %d waiting %d, background running %d of %d waiting %d\n",
			g.capacity, running[foregroundRequest], waiting[foregroundRequest],
			running[backgroundRequest], g.backgroundMax, waiting[backgroundRequest])
	}
}
