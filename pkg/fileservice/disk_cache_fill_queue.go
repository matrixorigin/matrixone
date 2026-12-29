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
	"cmp"
	"container/heap"
	"context"
	"errors"
	"slices"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

// ObjectPrefetch asks to download, ahead of the read, the object at FilePath, of Size
// bytes, which the read reaches at Due, in Unix nanoseconds, and of whose Blocks blocks
// it reads Reads, 0 when unknown. The download is dropped if Scan ends before it starts.
// With Ranges, only those ranges of the object, of Size bytes in all, are downloaded.
type ObjectPrefetch struct {
	FilePath string
	Size     int64
	Due      int64
	Reads    int
	Blocks   int
	Ranges   []PrefetchRange
	Scan     *PrefetchScan
	// indexObject publishes the download of the whole object into the index-file cache.
	indexObject bool
	startup     *ReadStartup
}

// PrefetchRange is a range of an object.
type PrefetchRange struct {
	Offset int64
	Size   int64
}

// PrefetchScan is the read prefetches are for. A nil PrefetchScan never ends.
type PrefetchScan struct {
	ended atomic.Bool
}

// End ends the read: its downloads not started are dropped.
func (s *PrefetchScan) End() {
	if s != nil {
		s.ended.Store(true)
	}
}

func (s *PrefetchScan) live() bool {
	return s == nil || !s.ended.Load()
}

// share returns, in tenths, the share of the object's blocks the read reads.
func (r ObjectPrefetch) share() int {
	if r.Blocks <= 0 || r.Reads <= 0 || r.Reads >= r.Blocks {
		return 10
	}
	return r.Reads * 10 / r.Blocks
}

// unionRanges returns the ranges holding the bytes of a, in order, those that overlap or
// touch made one.
func unionRanges(a []PrefetchRange) []PrefetchRange {
	all := slices.Clone(a)
	slices.SortFunc(all, func(x, y PrefetchRange) int { return cmp.Compare(x.Offset, y.Offset) })
	out := all[:0]
	for _, r := range all {
		if r.Size <= 0 {
			continue
		}
		if n := len(out); n > 0 && r.Offset <= out[n-1].Offset+out[n-1].Size {
			last := &out[n-1]
			last.Size = max(last.Offset+last.Size, r.Offset+r.Size) - last.Offset
			continue
		}
		out = append(out, r)
	}
	return out
}

// subtractRange returns the parts of ranges outside [start, end).
func subtractRange(ranges []PrefetchRange, start, end int64) []PrefetchRange {
	var out []PrefetchRange
	for _, r := range ranges {
		lo, hi := r.Offset, r.Offset+r.Size
		if hi <= start || lo >= end {
			out = append(out, r)
			continue
		}
		if lo < start {
			out = append(out, PrefetchRange{Offset: lo, Size: start - lo})
		}
		if hi > end {
			out = append(out, PrefetchRange{Offset: end, Size: hi - end})
		}
	}
	return out
}

// ObjectPrefetcher is a file service that downloads objects ahead of the reads that need
// them.
type ObjectPrefetcher interface {
	// PrefetchObject queues req and returns without waiting for it.
	PrefetchObject(ctx context.Context, req ObjectPrefetch) error
}

var _ ObjectPrefetcher = new(S3FS)

// fillKey identifies the fills of an object into one cache: the disk cache, or the
// index-file cache when index is set.
type fillKey struct {
	diskPath string
	index    bool
}

// liveScan reports whether a read joined p, waiting, or a scan p is for has not ended.
func (p *cacheFill) liveScan() bool {
	return p.joiners > 0 || slices.ContainsFunc(p.scans, (*PrefetchScan).live)
}

// before reports whether p starts before o: it is foreground and o is not, the read reads
// a larger share of it, a read reaches it sooner, or as soon and it was asked for first.
func (p *cacheFill) before(o *cacheFill) bool {
	if a, b := p.isPromoted(), o.isPromoted(); a != b {
		return a
	}
	if a, b := p.req.share(), o.req.share(); a != b {
		return a > b
	}
	if p.req.Due != o.req.Due {
		return p.req.Due < o.req.Due
	}
	return p.seq < o.seq
}

// merge merges into p, waiting, the request req for bytes it holds: the sooner due time,
// the larger share and its scan.
func (p *cacheFill) merge(req ObjectPrefetch) {
	p.req.Due = min(p.req.Due, req.Due)
	if req.share() > p.req.share() {
		p.req.Reads, p.req.Blocks = req.Reads, req.Blocks
	}
	p.scans = slices.DeleteFunc(p.scans, func(s *PrefetchScan) bool { return !s.live() })
	if !slices.Contains(p.scans, req.Scan) {
		p.scans = append(p.scans, req.Scan)
	}
}

// holdsNeeded reports whether p holds bytes of an entry of vector not done.
func (p *cacheFill) holdsNeeded(vector *IOVector) bool {
	for i := range vector.Entries {
		e := &vector.Entries[i]
		if !e.done && (e.Size < 0 || p.start < e.Offset+e.Size) && e.Offset < p.end {
			return true
		}
	}
	return false
}

type fillHeap []*cacheFill

func (h fillHeap) Len() int           { return len(h) }
func (h fillHeap) Less(i, j int) bool { return h[i].before(h[j]) }
func (h fillHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].pos, h[j].pos = i, j
}
func (h *fillHeap) Push(x any) {
	p := x.(*cacheFill)
	p.pos = len(*h)
	*h = append(*h, p)
}
func (h *fillHeap) Pop() any {
	old := *h
	p := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	p.pos = -1
	return p
}

// Eligibility is shared by all fills with the same startup budget. Keep only
// their best fill in the competition for room, ordered by the same priority
// as within a group. A blocked group remains visible to eviction and close.
// All operations are under prefetchObjects.mu.
type fillQueue struct {
	groups map[*ReadStartup]*fillGroup // nil key for ordinary prefetches
	ready  fillHeads
}

type fillGroup struct {
	fills fillHeap
	pos   int // in ready, or -1 while waiting for the startup wakeup
}

type fillHeads []*fillGroup

func (h fillHeads) Len() int           { return len(h) }
func (h fillHeads) Less(i, j int) bool { return h[i].fills[0].before(h[j].fills[0]) }
func (h fillHeads) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].pos, h[j].pos = i, j
}
func (h *fillHeads) Push(x any) {
	g := x.(*fillGroup)
	g.pos = len(*h)
	*h = append(*h, g)
}
func (h *fillHeads) Pop() any {
	last := len(*h) - 1
	g := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	g.pos = -1
	return g
}

func (q *fillQueue) push(p *cacheFill) {
	s := p.req.startup
	g := q.groups[s]
	if g == nil {
		if q.groups == nil {
			q.groups = make(map[*ReadStartup]*fillGroup)
		}
		g = &fillGroup{pos: -1}
		q.groups[s] = g
	}
	heap.Push(&g.fills, p)
	if len(g.fills) == 1 {
		heap.Push(&q.ready, g)
	} else if p.pos == 0 && g.pos >= 0 {
		heap.Fix(&q.ready, g.pos)
	}
}

func (q *fillQueue) remove(p *cacheFill) {
	s := p.req.startup
	g := q.groups[s]
	head := p.pos == 0
	heap.Remove(&g.fills, p.pos)
	if len(g.fills) == 0 {
		if g.pos >= 0 {
			heap.Remove(&q.ready, g.pos)
		}
		if s != nil { // reuse the ordinary queue, never retain a query
			delete(q.groups, s)
		}
	} else if head && g.pos >= 0 {
		heap.Fix(&q.ready, g.pos)
	}
}

func (q *fillQueue) fix(p *cacheFill) {
	g := q.groups[p.req.startup]
	heap.Fix(&g.fills, p.pos)
	if g.pos >= 0 && p.pos == 0 {
		heap.Fix(&q.ready, g.pos)
	}
}

func (q *fillQueue) wake(s *ReadStartup) {
	if g := q.groups[s]; g != nil && g.pos < 0 && len(g.fills) != 0 {
		heap.Push(&q.ready, g)
	}
}

func (q *fillQueue) all(yield func(*cacheFill) bool) {
	for _, g := range q.groups {
		for _, p := range g.fills {
			if !yield(p) {
				return
			}
		}
	}
}

// rangeFillPolicy is the policy a fill of ranges caches them under.
const rangeFillPolicy = SkipMemoryCacheWrites | SkipFullFilePreloads | ColumnPrefetch

// addFills makes waiting background fills of the bytes req asks for, have reporting
// whether they are cached. Bytes a waiting fill of the same cache holds merge into it,
// bytes a running fill holds need nothing more, and the other bytes get fills of their
// own. It changes no fill once fc, the fence of the prefetch, is tripped.
func (d *DiskCache) addFills(req ObjectPrefetch, have bool, src objectSource, fc *fence) {
	if have {
		d.countCached()
		return
	}
	key := fillKey{diskPath: d.objectKey(req.FilePath), index: req.indexObject}
	var pieces []PrefetchRange
	if len(req.Ranges) > 0 {
		size, sized := d.prefetched.size(key.diskPath)
		for _, r := range req.Ranges {
			if sized && r.Offset < size && size < r.Offset+r.Size {
				// A range ends at the object's known end, not past it.
				r.Size = size - r.Offset
			}
			if !d.ranges.covers(key.diskPath, r.Offset, r.Size) {
				pieces = append(pieces, r)
			}
		}
		if pieces = unionRanges(pieces); len(pieces) == 0 {
			return
		}
	}
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || fc.isTripped() {
		return
	}
	defer d.startFillsLocked()
	if pieces == nil {
		d.addWholeLocked(req, key, src, fc)
		return
	}
	for _, o := range f.m[key.diskPath] {
		if len(pieces) == 0 {
			break
		}
		if o.index != key.index || !o.live() || !o.endsCached() {
			continue
		}
		held := subtractRange(pieces, o.start, o.end)
		if slices.Equal(held, pieces) {
			continue
		}
		if o.queued {
			metric.FSPrefetchMergedCounter.Inc()
		}
		if o.pos >= 0 {
			o.merge(req)
			f.waitingFills.fix(o)
		} else {
			o.kept = true
		}
		pieces = held
	}
	for _, r := range pieces {
		p := d.newFill(req.FilePath, r.Offset, r.Offset+r.Size, src)
		p.req, p.index = req, key.index
		d.pushFillLocked(p, fc)
	}
}

// countCached counts a prefetch found cached and starts the waiting fills that can start.
func (d *DiskCache) countCached() {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	defer d.startFillsLocked()
	metric.FSPrefetchCachedCounter.Inc()
}

// addWholeLocked is addFills of req, a request of the whole object of key, the range
// [0, req.Size): it merges into a live fill of the cache holding those bytes, waiting, or
// is a fill of its own.
func (d *DiskCache) addWholeLocked(req ObjectPrefetch, key fillKey, src objectSource, fc *fence) {
	f := &d.prefetchObjects
	whole := d.newFill(req.FilePath, 0, req.Size, src)
	whole.req, whole.index, whole.whole = req, key.index, true
	for _, o := range f.m[key.diskPath] {
		if o.index == key.index && o.live() && o.start <= whole.start && whole.end <= o.end {
			metric.FSPrefetchMergedCounter.Inc()
			if o.pos >= 0 {
				o.merge(req)
				f.waitingFills.fix(o)
			} else {
				o.kept = true
			}
			return
		}
	}
	d.pushFillLocked(whole, fc)
}

// pushFillLocked registers p, a new waiting background fill of a prefetch whose fence is
// fc, unless it does not fit the bytes of the waiting background fills, and reports
// whether it did.
func (d *DiskCache) pushFillLocked(p *cacheFill, fc *fence) bool {
	f := &d.prefetchObjects
	if !d.roomLocked(p) {
		metric.FSPrefetchDroppedCounter.Inc()
		return false
	}
	if !f.registerLocked(p, fc) {
		return false
	}
	f.fillSeq++
	p.seq, p.queued = f.fillSeq, true
	if !slices.Contains(p.scans, p.req.Scan) {
		p.scans = append(p.scans, p.req.Scan)
	}
	f.waitingFills.push(p)
	f.queuedBytes += p.size()
	metric.FSPrefetchQueuedCounter.Inc()
	return true
}

// fillQueueLimit is the most bytes of waiting background fills: half the disk cache keeps.
func (d *DiskCache) fillQueueLimit() int64 { return d.capacityFunc() / 2 }

// roomLocked reports whether p fits the bytes of the waiting background fills, after
// dropping those whose scans all ended and no read joined, then the last in order while p
// starts before it.
func (d *DiskCache) roomLocked(p *cacheFill) bool {
	f := &d.prefetchObjects
	limit := d.fillQueueLimit()
	if p.size() > limit {
		return false
	}
	for f.queuedBytes+p.size() > limit {
		var last *cacheFill
		for o := range f.waitingFills.all {
			if o.isPromoted() {
				continue
			}
			if !o.liveScan() {
				last = o
				break
			}
			if last == nil || last.before(o) {
				last = o
			}
		}
		if last == nil || last.liveScan() && !p.before(last) {
			return false
		}
		d.dropLocked(last)
	}
	return true
}

// dropLocked drops p, waiting.
func (d *DiskCache) dropLocked(p *cacheFill) {
	if p.liveScan() {
		metric.FSPrefetchDroppedCounter.Inc()
	} else {
		metric.FSPrefetchEndedCounter.Inc()
	}
	d.endLocked(p, nil)
}

// memoryBacked reports whether a fill of n bytes is made to be held in memory: it is at
// most memoryPrefetchMax bytes and its buffer fits the memory of the server for its class
// now. Its buffer is taken only once its request is admitted, if it still fits.
func (d *DiskCache) memoryBacked(n int64, background bool) bool {
	c := foregroundRequest
	if background {
		c = backgroundRequest
	}
	return n <= d.memoryPrefetchMax && d.server.memoryFits(flightBufSize(n), c)
}

// startFillsLocked starts eligible fills in priority order. Skip a saturated
// query without holding shared background room or blocking another scan.
func (d *DiskCache) startFillsLocked() {
	f := &d.prefetchObjects
	q := &f.waitingFills
	for len(q.ready) > 0 && !f.closed {
		p := q.ready[0].fills[0]
		if !p.liveScan() {
			d.dropLocked(p)
			continue
		}
		background := !p.isPromoted()
		s := p.req.startup
		held, eligible := s.reserveFill(d, !background)
		if !eligible {
			// reserveFill registered a wakeup before we park the group.
			// The callback also takes f.mu, so no release can be missed.
			heap.Pop(&q.ready)
			continue
		}
		if background && !d.server.takeFill(f.fillsMax) {
			s.release(held)
			return
		}
		if background {
			f.queuedBytes -= p.size()
		}
		p.background = background
		d.startFillLocked(p, s, held)
	}
}

// startFillLocked claims a queued fill on behalf of exactly one owner. Its
// requests are background until it is promoted and wait in its order: its share, then its
// due time. A fill of a range that finds its bytes cached or held by another fill ends
// instead.
func (d *DiskCache) startFillLocked(p *cacheFill, s *ReadStartup, held bool) {
	f := &d.prefetchObjects
	f.waitingFills.remove(p)
	if held {
		p.reserved.Store(s)
	}
	if !p.index && d.rangesCover(p) {
		metric.FSPrefetchCachedCounter.Inc()
		d.endLocked(p, nil)
		return
	}
	if o := f.holdingLocked(p); o != nil {
		o.kept = true
		metric.FSPrefetchMergedCounter.Inc()
		d.endLocked(p, nil)
		return
	}
	p.closing, _ = f.openLocked()
	p.running = true
	p.policy = rangeFillPolicy
	ctx := WithReadStartup(context.Background(), s)
	p.setContext(withRequestOrder(withPromotion(ctx, p.promoted), requestOrder{share: p.req.share(), due: p.req.Due}))
	if !p.whole {
		p.counted = true
		f.reads.Add(1)
		go p.run(nil)
		return
	}
	// A whole download can end its fill before runWhole records the outcome.
	// Close must wait for the worker without delaying readers of the fill.
	run := f.runWhole
	f.reads.Go(func() {
		defer context.AfterFunc(p.closing, p.cancel)()
		run(p.ctx, p)
		p.finish(nil)
	})
}

// rangesCover reports whether cached ranges of the disk cache hold the bytes of p.
func (d *DiskCache) rangesCover(p *cacheFill) bool {
	return d.ranges.covers(p.diskPath, p.start, p.size())
}

// endFill ends a background fill the server counted, and starts the waiting fills.
func (d *DiskCache) endFill() {
	d.server.endFill()
	d.startFills(nil)
}

func (d *DiskCache) startFills(s *ReadStartup) {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	if s != nil {
		f.waitingFills.wake(s)
	}
	d.startFillsLocked()
}

// promoteObjectLocked makes p, which a read joins, foreground, with the fills it joined:
// it starts before every background fill and leaves the bytes of the waiting background
// fills, and its requests are foreground. Memory it took stays charged to the class it was
// taken in.
func (d *DiskCache) promoteObjectLocked(p *cacheFill) {
	if p.isPromoted() {
		return
	}
	close(p.promoted)
	for _, o := range p.joined {
		d.promoteObjectLocked(o)
	}
	if p.pos >= 0 {
		f := &d.prefetchObjects
		metric.FSPrefetchMissedCounter.Inc()
		f.queuedBytes -= p.size()
		f.waitingFills.fix(p)
		// Retry even a parked group to register foreground demand.
		f.waitingFills.wake(p.req.startup)
		d.startFillsLocked()
	}
}

// promoteObject promotes p, which a read joins.
func (d *DiskCache) promoteObject(p *cacheFill) {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	d.promoteObjectLocked(p)
}

// A foreground reader can start a prefetch blocked on another query's
// startup. Wait in the reader itself, without a cache lock, a list of
// readers on the fill, or a global fill slot. The original scan remains
// eligible through startFillsLocked.
func (p *cacheFill) offerStartup(ctx context.Context) {
	if p.req.startup == nil {
		return
	}
	d := p.d
	s := d.server.readStartup(ctx)
	if s == p.req.startup {
		return
	}
	f := &d.prefetchObjects
	f.mu.Lock()
	queued := p.pos >= 0 && p.isPromoted()
	f.mu.Unlock()
	if !queued {
		return
	}
	held, err := s.wait(ctx, foregroundRequest, d.server.closedCh, p.ready)
	if err != nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if p.pos < 0 || f.closed || ctx.Err() != nil {
		s.release(held)
		return
	}
	d.startFillLocked(p, s, held)
}

// joinFills joins the fills a prefetch made of the cache of vector, waiting or running
// before reads can join their downloads, that hold bytes it needs: each is promoted, and
// the read waits until reads can join what it downloads, it ends, or ctx ends. A waiting
// fill starts at the first block the read needs. It reports whether it joined one.
func (s *S3FS) joinFills(ctx context.Context, vector *IOVector, src readSources) bool {
	if !src.fetch {
		return false
	}
	path, err := parseFilePathAtService(vector.FilePath, s.name)
	if err != nil {
		return false
	}
	d := s.diskCache
	index := s.indexObject(vector.Policy)
	f := &d.prefetchObjects
	f.mu.Lock()
	var joined []*cacheFill
	for _, p := range f.m[d.objectKey(path.File)] {
		if !p.queued || p.dropped.Load() || p.index != index || p.joinableDownload() != nil || !p.holdsNeeded(vector) {
			continue
		}
		p.joiners++
		if p.pos >= 0 && !p.isPromoted() {
			p.splitAt = firstNeeded(vector)
		}
		joined = append(joined, p)
	}
	for _, p := range joined {
		d.promoteObjectLocked(p)
	}
	f.mu.Unlock()
	if len(joined) == 0 {
		return false
	}
	vector.joined = append(vector.joined, joined...)
	for _, p := range joined {
		p.offerStartup(ctx)
		select {
		case <-p.ready:
		case <-ctx.Done():
		}
	}
	f.mu.Lock()
	for _, p := range joined {
		if p.joiners--; p.pos >= 0 && !p.liveScan() {
			d.dropLocked(p)
		}
	}
	f.mu.Unlock()
	return true
}

// dropFills ends waiting fills and stops running prefetches. A buffered HTTP
// fill made by a reader can also reopen while Delete is in flight, so stop it
// before the delete request takes room.
func (d *DiskCache) dropFills(filePath string) {
	key := d.objectKey(filePath)
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, p := range slices.Clone(f.m[key]) {
		if p.pos >= 0 {
			d.endLocked(p, nil)
		} else if p.queued || p.prefetched {
			p.stop()
		} else if p.canBufferForRecovery() {
			p.stop()
		}
	}
	d.startFillsLocked()
}

// fillsUnderWay reports whether a fill of the object at filePath runs.
func (d *DiskCache) fillsUnderWay(filePath string) bool {
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.ContainsFunc(f.m[d.objectKey(filePath)], func(p *cacheFill) bool { return p.pos < 0 })
}

func (s *S3FS) PrefetchObject(ctx context.Context, req ObjectPrefetch) error {
	// A fill keys an object by its path at the service, whatever its spelling.
	path, err := parseFilePathAtService(req.FilePath, s.name)
	if err != nil {
		return nil
	}
	req.FilePath = path.File
	if s.diskCache == nil || req.Size <= 0 || !req.Scan.live() {
		return nil
	}
	// A prefetch adds no fill once a delete trips its fence.
	fc, release, ok := s.fencePrefetch(req.FilePath)
	if !ok {
		return nil
	}
	defer release()
	// An object the index-file cache holds is not downloaded into the disk cache, nor one
	// that cannot fill it.
	if policy := GetFileServicePolicy(ctx); s.indexObject(policy) {
		if s.indexObjectReadable(policy) && s.indexObjectHeld(req.FilePath) {
			return nil
		}
		// No cache holds the ranges of an index object.
		if len(req.Ranges) > 0 || !s.indexObjectFillable(policy) {
			return nil
		}
		req.indexObject = true
	}
	// Keep the admission budget, not the originating query or its cancellation.
	req.startup = s.server.readStartup(ctx)
	have := s.haveObject(req)
	var src objectSource
	if !have {
		src = s.source(req.FilePath)
	}
	s.diskCache.addFills(req, have, src, fc)
	return nil
}

// haveObject reports whether the whole object of req is cached or being downloaded, or
// whether cached ranges cover the ranges req needs. A request of the whole object marks a
// cached one used. The cache's index is trusted: a cached file is not checked on disk.
func (s *S3FS) haveObject(req ObjectPrefetch) bool {
	path, err := parseFilePathAtService(req.FilePath, s.name)
	if err != nil {
		return true
	}
	// A download into the index-file cache is had only once that cache holds the object.
	if req.indexObject && s.cachesIndexObjects() {
		return s.indexObjectHeld(req.FilePath)
	}
	// A fill of the index-file cache does not fill the disk cache.
	key := s.diskCache.objectKey(path.File)
	if s.diskCache.wholeFill(key, false) != nil {
		return true
	}
	snap := s.diskCache.ranges.snapshot(key)
	size, sized := s.diskCache.prefetched.size(key)
	// A range ends at the object's known end, not past it.
	end := func(r PrefetchRange) int64 {
		if sized && r.Offset < size && size < r.Offset+r.Size {
			return size
		}
		return r.Offset + r.Size
	}
	if len(req.Ranges) > 0 {
		for _, r := range req.Ranges {
			if !snap.covers(r.Offset, end(r)-r.Offset) {
				return false
			}
		}
		return true
	}
	// The whole object is the range [0, size).
	wholeEnd := end(PrefetchRange{Offset: 0, Size: req.Size})
	if !snap.covers(0, wholeEnd) {
		return false
	}
	ctx := context.Background()
	for pos := int64(0); pos < wholeEnd; {
		r, _ := snap.cover(pos)
		s.diskCache.cache.Get(ctx, r.diskPath)
		pos = r.offset + r.size
	}
	return true
}

// runWholeFill downloads the whole object of q at its known size, from the block of its
// split.
func (s *S3FS) runWholeFill(ctx context.Context, q *cacheFill) {
	req := q.req
	ctx = withBackgroundRequests(ctx)
	if req.Size > 0 {
		s.diskCache.storeFillSize(q, s.diskCache.objectKey(req.FilePath), req.Size)
	}
	if req.indexObject {
		ctx = WithFileServicePolicy(ctx, GetFileServicePolicy(ctx)|IndexFileObject)
	}
	s.diskCache.countPrefetch(req, s.prefetchFile(ctx, req.FilePath, q.splitAt))
}

// countPrefetch counts the outcome of the prefetch of req that ended with err: a prefetch
// stopped, or of an object no longer in object storage, ended.
func (d *DiskCache) countPrefetch(req ObjectPrefetch, err error) {
	switch {
	case err == nil:
		metric.FSPrefetchDownloadedCounter.Inc()
	case errors.Is(err, context.Canceled) || moerr.IsMoErrCode(err, moerr.ErrFileNotFound):
		metric.FSPrefetchEndedCounter.Inc()
	default:
		metric.FSPrefetchFailedCounter.Inc()
		logutil.Debug("fileservice: prefetch object", zap.String("path", req.FilePath), zap.Error(err))
	}
}
