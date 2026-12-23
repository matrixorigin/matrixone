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

package readutil

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"go.uber.org/zap"
)

const (
	// scanPaceMin is how far a scan goes before its own pace is used.
	scanPaceMinBlocks = 8
	scanPaceMinTime   = 50 * time.Millisecond
	// scanPaceWeight is the weight of a scan's pace in the pace of scans.
	scanPaceWeight = 0.2
	// aheadPrefetches is how many prefetches ahead of a scan wait for its goroutine.
	aheadPrefetches = BatchPrefetchSize
)

// scanPaces is the average pace of the scans, in blocks a second.
var scanPaces atomic.Uint64

func init() {
	scanPaces.Store(math.Float64bits(100))
}

// ScanPrefetch is the prefetch state of one scan: what its prefetches are for, and where
// and when its pace is measured from.
type ScanPrefetch struct {
	scan       *fileservice.PrefetchScan
	paceStart  time.Time
	paceCursor int
	// reached is the object the scan reads, when entered.
	reached objectio.ObjectId
	entered bool
	ahead   *aheadWorker
}

// aheadWorker makes the prefetches ahead of a scan on a goroutine that runs while they wait.
type aheadWorker struct {
	mu      sync.Mutex
	queue   []aheadPrefetch
	running bool
	wg      sync.WaitGroup
	stop    context.Context
	cancel  context.CancelFunc
}

// aheadPrefetch is a prefetch ahead of a scan: the columns seqNums of the object of blk,
// due at due, for scan.
type aheadPrefetch struct {
	ctx     context.Context
	fs      fileservice.FileService
	blk     objectio.BlockInfo
	seqNums []uint16
	due     int64
	scan    *fileservice.PrefetchScan
}

// add queues req, or drops it when aheadPrefetches prefetches wait, and starts the
// goroutine when it is not running.
func (w *aheadWorker) add(req aheadPrefetch) {
	w.mu.Lock()
	if len(w.queue) >= aheadPrefetches {
		w.mu.Unlock()
		return
	}
	w.queue = append(w.queue, req)
	start := !w.running
	w.running = true
	w.mu.Unlock()
	if start {
		w.wg.Add(1)
		go w.run()
	}
}

// run makes the queued prefetches until none waits or the worker stops.
func (w *aheadWorker) run() {
	defer w.wg.Done()
	for w.stop.Err() == nil {
		w.mu.Lock()
		if len(w.queue) == 0 {
			w.queue, w.running = nil, false
			w.mu.Unlock()
			return
		}
		req := w.queue[0]
		w.queue[0] = aheadPrefetch{}
		w.queue = w.queue[1:]
		w.mu.Unlock()
		ctx, cancel := context.WithCancel(req.ctx)
		stop := context.AfterFunc(w.stop, cancel)
		prefetchColumns(ctx, req.fs, &req.blk, req.seqNums, req.due, req.scan)
		stop()
		cancel()
	}
}

// Scan returns what the scan's prefetches are for.
func (p *ScanPrefetch) Scan() *fileservice.PrefetchScan {
	if p.scan == nil {
		p.scan = new(fileservice.PrefetchScan)
	}
	return p.scan
}

// InitializedForTest reports whether this scan's prefetch state has been
// initialized and not yet cleared by End. It is intended for tests verifying
// whether prefetch code paths were entered before reader Close cancels async
// work.
func (p *ScanPrefetch) InitializedForTest() bool {
	return p.scan != nil || p.ahead != nil
}

// End ends the scan's prefetches and its pace: it stops the goroutine of its prefetches
// ahead and waits for it.
func (p *ScanPrefetch) End() {
	if p.ahead != nil {
		p.ahead.cancel()
		p.ahead.wg.Wait()
	}
	p.scan.End()
	*p = ScanPrefetch{}
}

// Pace returns the blocks a second the scan reads, at cursor: its own pace once it has
// read enough to measure it, which counts toward the pace of scans, or that pace before.
func (p *ScanPrefetch) Pace(now time.Time, cursor int) float64 {
	if p.paceStart.IsZero() {
		p.paceStart, p.paceCursor = now, cursor
	}
	blocks, elapsed := cursor-p.paceCursor, now.Sub(p.paceStart)
	average := math.Float64frombits(scanPaces.Load())
	if blocks < scanPaceMinBlocks || elapsed < scanPaceMinTime {
		return average
	}
	pace := float64(blocks) / elapsed.Seconds()
	scanPaces.Store(math.Float64bits((1-scanPaceWeight)*average + scanPaceWeight*pace))
	return pace
}

// Reach prefetches, due now, the columns seqNums of the object of blk when the scan enters
// it: a queued prefetch of them moves up, a dropped one is queued again, and one cached or
// under way is left, so the scan's reads of the object join one download.
func (p *ScanPrefetch) Reach(
	ctx context.Context, fs fileservice.FileService, blk *objectio.BlockInfo, seqNums []uint16,
) {
	obj := *blk.BlockID.Object()
	if p.entered && p.reached == obj {
		return
	}
	p.reached, p.entered = obj, true
	p.PrefetchColumns(ctx, fs, blk, seqNums, time.Now().UnixNano())
}

// PrefetchColumns prefetches the ranges that hold the columns seqNums across all the
// blocks of the object of blk, due at due. It prefetches nothing when fs prefetches no
// objects, or the object records no ranges for the columns.
func (p *ScanPrefetch) PrefetchColumns(
	ctx context.Context, fs fileservice.FileService, blk *objectio.BlockInfo, seqNums []uint16, due int64,
) {
	prefetchColumns(ctx, fs, blk, seqNums, due, p.Scan())
}

// PrefetchColumnsAhead makes the prefetch of PrefetchColumns on the scan's goroutine of
// prefetches ahead, so the scan does not wait for the object's metadata. It drops the
// prefetch when aheadPrefetches prefetches wait for the goroutine. The scan works while the
// goroutine waits, so that wait is not reported as the scan's.
func (p *ScanPrefetch) PrefetchColumnsAhead(
	ctx context.Context, fs fileservice.FileService, blk *objectio.BlockInfo, seqNums []uint16, due int64,
) {
	if _, ok := fs.(fileservice.ObjectPrefetcher); !ok {
		return
	}
	if p.ahead == nil {
		p.ahead = new(aheadWorker)
		p.ahead.stop, p.ahead.cancel = context.WithCancel(context.Background())
	}
	ctx = fileservice.WithoutReadWaitTracking(ctx)
	p.ahead.add(aheadPrefetch{ctx: ctx, fs: fs, blk: *blk, seqNums: seqNums, due: due, scan: p.Scan()})
}

func prefetchColumns(
	ctx context.Context, fs fileservice.FileService, blk *objectio.BlockInfo, seqNums []uint16, due int64,
	scan *fileservice.PrefetchScan,
) {
	prefetcher, ok := fs.(fileservice.ObjectPrefetcher)
	if !ok {
		return
	}
	ranges, bytes, recorded, err := ColumnRanges(ctx, fs, blk, seqNums)
	if err != nil {
		logutil.Debug("prefetch columns", zap.String("blk", blk.String()), zap.Error(err))
		return
	}
	if !recorded || len(ranges) == 0 {
		return
	}
	err = prefetcher.PrefetchObject(ctx, fileservice.ObjectPrefetch{
		FilePath: blk.MetaLocation().Name().String(),
		Size:     bytes, Due: due, Ranges: ranges, Scan: scan,
	})
	if err != nil {
		logutil.Debug("prefetch columns", zap.String("blk", blk.String()), zap.Error(err))
	}
}

// ColumnRanges returns the ranges that hold the columns seqNums across all the blocks of
// the object of blk, and their bytes in all. It returns false when the object stores a
// column of seqNums without recording its range.
func ColumnRanges(
	ctx context.Context, fs fileservice.FileService, blk *objectio.BlockInfo, seqNums []uint16,
) ([]fileservice.PrefetchRange, int64, bool, error) {
	loc := blk.MetaLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
	if err != nil {
		return nil, 0, false, err
	}
	data := meta.MustDataMeta()
	var ranges []fileservice.PrefetchRange
	var bytes int64
	recorded := true
	for _, seq := range seqNums {
		if seq > data.BlockHeader().MaxSeqnum() {
			continue
		}
		ext := data.MustGetColumn(seq).Location()
		if ext.Length() == 0 {
			recorded = false
			continue
		}
		ranges = append(ranges, fileservice.PrefetchRange{Offset: int64(ext.Offset()), Size: int64(ext.Length())})
		bytes += int64(ext.Length())
	}
	return ranges, bytes, recorded, nil
}
