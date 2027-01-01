// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package runtimefilter

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

// A join-build domain with a planned key bitmap starts with its bloom filter
// like any other. Early in its probe scan one worker may build an exact bitmap
// of the keys, which is tested faster, from the join's finished hash tables.
// The bitmap takes the bloom filter's memory, so the domain never holds more
// than without it.
//
// The scan starts in a trial of at most localDomainTrialBatches batches per
// worker. The first worker that finds the tables ready decides for all, from
// counts alone; without a decision by then the bloom filter stays for good, and
// so it does for every other reason not to fill. A worker notes that end of the
// trial in its own probe and from then on tests like a domain without a planned
// bitmap.
//
// The overwrite is safe because of two rules:
//   - During the trial a worker tests the bloom filter only between setting its
//     own busy flag and clearing it, and only if it sees localDomainTrial after
//     setting it.
//   - The worker that fills changes localDomainTrial to localDomainFilling
//     first, then waits until every flag is clear, and only then writes. The
//     trial can also end with localDomainBloomOnly, but only one of the two
//     changes succeeds.
//
// The atomics are sequentially consistent: either the worker sees the
// announcement and stays out, or the filling worker sees its flag. A worker that
// meets a fill sleeps until it has ended or its statement is canceled. It never
// passes a batch untested: the reader copies only the rows that pass, and the
// memory of a scan may not suffice for the whole block. A fill always ends: it
// waits only for running tests, and a test only computes. It takes no lock and
// waits for nothing, and its worker clears the flag also when it panics.
//
// After the first write there is no way back to the bloom filter, so a cancel no
// longer stops the fill. Only a panic can end it there. It leaves
// localDomainBroken, which ends the statement: rows never pass for want of a
// filter.
const (
	localDomainTrial int32 = iota
	localDomainBloomOnly
	localDomainFilling
	localDomainBitmapReady
	localDomainBroken
)

const (
	// localDomainTrialBatches bounds what a scan without a fill pays: that many
	// batches per worker with a busy flag and counters of its own.
	localDomainTrialBatches = 256
	// A worker decides only after this many batches and rows read of its own,
	// so that no odd block decides for the scan.
	localDomainDecideBatches = 4
	localDomainDecideRows    = localDomainDecideBatches * LocalDomainBatchRows
	// localDomainRunSample is how many keys of each of those batches are
	// compared with their neighbor.
	localDomainRunSample = 1024

	// What a fill costs, in picoseconds: a build row is read for the range of the
	// keys and then written, while the other workers wait. These and
	// localDomainRowSavesPs are the less favorable values of two machines
	// (BenchmarkLocalDomainFillCosts with -cpu 10).
	localDomainRangeRowPs = 660
	localDomainWriteRowPs = 1030
	// localDomainSmallFilterBytes separates the filters for which
	// localDomainRowSavesPs has a value.
	localDomainSmallFilterBytes = 1 << 20
	// The saving must be this many times the cost, for a scan whose later rows
	// are not like its first.
	localDomainFillMargin = 2

	// A bitmap of up to 128 KiB is tested faster than any bloom filter. A
	// larger one must not exceed 5/4 of the bloom filter's size: measured with
	// 1 to 80 threads it is then 21% to 80% faster, but even or slower from
	// 2.4 times the size on (issue #35462).
	localDomainSmallBitmapBytes = 128 << 10
)

// LocalDomainFillReason says how the trial ended.
type LocalDomainFillReason int64

const (
	LocalDomainFillDone LocalDomainFillReason = iota
	// LocalDomainFillTableGone: a join worker had already freed its table.
	LocalDomainFillTableGone
	// LocalDomainFillKeyMismatch: the tables do not hold exactly the keys the
	// bloom filter was given.
	LocalDomainFillKeyMismatch
	// LocalDomainFillWideRange: the bitmap of the keys' range would be larger
	// than the bloom filter's memory, or so large that it is not faster.
	LocalDomainFillWideRange
	// LocalDomainFillTooDear: the rows to come would not earn the fill back.
	LocalDomainFillTooDear
	// LocalDomainFillRuns: the probe keys come in runs of equal keys, of which
	// the bloom filter tests one.
	LocalDomainFillRuns
	// LocalDomainFillTrialOver: the trial ended before the tables were ready or
	// the fill was announced.
	LocalDomainFillTrialOver
	LocalDomainFillCanceled
)

type localDomainBitmap struct {
	planned bool
	// workers is the number of scan workers that test the filter.
	workers int
	state   atomic.Int32
	// claimed is set by the worker that decides about the fill.
	claimed atomic.Bool
	// offered is set once every source has offered its table.
	offered atomic.Bool
	// listed counts the rows in the block lists of the probe scan. It is
	// complete before the scan starts.
	listed atomic.Int64
	// filter is set before localDomainBitmapReady is.
	filter *docfilter.CbitmapFilter
	// decision describes the end of the trial. Only the worker that claimed it
	// writes and reads it.
	decision LocalDomainBitmapStats
	// done is closed when the only fill has ended.
	done chan struct{}

	mu     sync.Mutex
	offers int
	// rows counts the rows of the offered tables. It is complete, and no
	// longer changes, once offered is set.
	rows   int64
	tables []localDomainTable
	probes []*LocalDomainProbe
}

// localDomainTable is a published hash table of the join and the position of
// the key in its batches. The domain holds no reference: it must not keep the
// table's memory longer than the join does.
type localDomainTable struct {
	table  *message.JoinMap
	column int
}

// localDomainTestHook, set by tests only, runs at the named steps.
var localDomainTestHook func(step string)

func localDomainStep(step string) {
	if localDomainTestHook != nil {
		localDomainTestHook(step)
	}
}

// PlanBitmap lets the domain replace its bloom filter by a bitmap. Call it
// before any source or probe uses the domain.
func (d *LocalDomain) PlanBitmap() {
	d.bitmap.planned = true
	d.bitmap.done = make(chan struct{})
}

// AddProbeRows adds rows to the rows the probe scan has in its block list.
func (d *LocalDomain) AddProbeRows(rows int64) {
	d.bitmap.listed.Add(rows)
}

// ProbeRows returns the sum of AddProbeRows.
func (d *LocalDomain) ProbeRows() int64 { return d.bitmap.listed.Load() }

// WantsProbeRows reports whether AddProbeRows is of use.
func (d *LocalDomain) WantsProbeRows() bool {
	return d.bitmap.planned && d.bitmap.state.Load() == localDomainTrial
}

// OfferTable tells the domain that a source has published its hash table,
// whose batches hold its rows, with the keys in column. table is nil for a
// source without rows. The caller need not own a reference, and must not offer a
// table before it is published.
func (d *LocalDomain) OfferTable(table *message.JoinMap, column int, rows int64) {
	b := &d.bitmap
	if !b.planned {
		return
	}
	d.mu.RLock()
	expected := d.expected
	d.mu.RUnlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if table != nil {
		b.tables = append(b.tables, localDomainTable{table: table, column: column})
		b.rows += rows
	}
	b.offers++
	if b.offers == expected {
		b.offered.Store(true)
	}
}

// DeclineBitmap keeps the bloom filter for good: the calling source has no
// table in memory that holds its keys, or a probe of the domain has a fallback.
// It takes the place of a source's OfferTable, without which no fill can start.
func (d *LocalDomain) DeclineBitmap() {
	d.bitmap.state.CompareAndSwap(localDomainTrial, localDomainBloomOnly)
}

// LocalDomainProbe tests rows for one scan worker. It is not safe for
// concurrent use. It is 64 bytes, so it is alone in its cache line on CPUs with
// 64-byte lines, and fits the memory that the domain reserves per scan worker
// (see NewSizedLocalDomain).
type LocalDomainProbe struct {
	domain *LocalDomain
	bloom  *bloomfilter.BlockedFilter
	// rows were tested by the bitmap.
	rows int64
	// read and tested count, during the trial, the rows this worker's scan has
	// read and those that reached the filter. The worker that decides reads
	// them.
	read, tested atomic.Int64
	// busy is written twice per batch of the trial and read by the worker that
	// fills.
	busy atomic.Bool
	// batches counts the batches of the trial, readyAt is the first of them
	// that found the tables ready.
	batches, readyAt uint16
	// sampled keys were compared with their neighbor, distinct differ from it.
	sampled, distinct uint16
	// bloomForGood: the trial is over for this worker, or there is none.
	bloomForGood bool
	decided      bool
	sortedBlock  bool
	ordered      *docfilter.CbitmapFilter
}

// LocalDomainBitmapStats are one worker's counters. Decided is 1 for the worker
// that ended the trial, and the fields after it describe that end: ReadyBatch
// is the first of its batches that found the tables ready, 0 for none.
type LocalDomainBitmapStats struct {
	Rows       int64
	Decided    int64
	ReadyBatch int64
	Bytes      int64
	Time       time.Duration
	Reason     LocalDomainFillReason
}

// LocalDomainIdle is the part of process.Analyzer that takes a wait's start.
type LocalDomainIdle interface{ WaitStop(start time.Time) }

// LocalDomainTestResult says what Test did with a batch.
type LocalDomainTestResult int

const (
	// LocalDomainTested: the mask is written.
	LocalDomainTested LocalDomainTestResult = iota
	// LocalDomainStopped: the statement must end. Either ctx was canceled during
	// a fill, or a fill has broken the filter.
	LocalDomainStopped
	// LocalDomainNoFilter: the domain cannot filter these rows, nor any later.
	LocalDomainNoFilter
)

func localDomainTested(ok bool) LocalDomainTestResult {
	if ok {
		return LocalDomainTested
	}
	return LocalDomainNoFilter
}

// NewProbe returns a scan worker's access to the filter that Wait returned.
func (d *LocalDomain) NewProbe(bloom *bloomfilter.BlockedFilter) *LocalDomainProbe {
	b := &d.bitmap
	p := &LocalDomainProbe{domain: d, bloom: bloom, bloomForGood: !b.planned}
	// Wait observed the last Complete. Both representations are immutable
	// until all probes have stopped.
	if o := d.ordered; o != nil && o.ready && bloom != nil {
		p.ordered = o.filter
	}
	if b.planned {
		// A probe added after a fill collected the flags sees its
		// announcement: the lock orders the two.
		b.mu.Lock()
		if b.probes == nil {
			b.probes = make([]*LocalDomainProbe, 0, b.workers)
		}
		b.probes = append(b.probes, p)
		b.mu.Unlock()
	}
	return p
}

// Stats returns the worker's bitmap counters.
func (p *LocalDomainProbe) Stats() LocalDomainBitmapStats {
	s := LocalDomainBitmapStats{}
	if p.decided {
		s = p.domain.bitmap.decision
		s.Decided, s.ReadyBatch = 1, int64(p.readyAt)
	}
	s.Rows = p.rows
	return s
}

// WantsRowsRead reports whether Test uses its argument read.
func (p *LocalDomainProbe) WantsRowsRead() bool { return !p.bloomForGood }

// PreferSelected reports whether gathering count keys costs less than a
// full probe. Call it only after the probe has settled on the Bloom filter.
// Keep the quarter limit for small filters. With larger filters the worst
// measured case without runs saved 18% at a third but under 10% at two
// fifths, including mask conversion and gathering.
func (p *LocalDomainProbe) PreferSelected(keys *vector.Vector, count int) bool {
	n := keys.Length()
	if count <= n/4 {
		return true
	}
	if count > n/3 || p.bloom.Bytes() <= localDomainSmallFilterBytes {
		return false
	}
	// Sample only where the limit could change. The full probe keeps
	// compacting runs when at most half the first chunk starts a run.
	sampled, runs := docfilter.DistinctNeighbors(keys, localDomainRunSample)
	return runs*2 > sampled
}

// TestSelected tests rows by rank only once the bloom filter can no longer
// be overwritten. During a bitmap trial, fill or use, fall back to Test so
// that its coordination, cancellation and usage counts are unchanged.
func (p *LocalDomainProbe) TestSelected(vec *vector.Vector, rows []int64, mask []uint8) bool {
	return p.bloomForGood && p.bloom.TestSelectedInto(vec, rows, mask)
}

// Test writes to mask, for each row of vec, 1 if its key may be a build key
// and 0 if it is not. read is the number of rows this worker's scan has read so
// far, whether or not they reached a test. ctx ends the wait for a fill, and a
// fill that has not begun to write. idle, if not nil, is told of the wait.
func (p *LocalDomainProbe) Test(ctx context.Context, vec *vector.Vector, mask []uint8, read int64, idle LocalDomainIdle) LocalDomainTestResult {
	if p.bloomForGood {
		if p.ordered != nil && (p.sortedBlock || vec.GetSorted()) && p.testOrdered(vec, mask) {
			return LocalDomainTested
		}
		return localDomainTested(p.bloom.TestFixedVectorInto(vec, mask))
	}
	b := &p.domain.bitmap
	for {
		switch b.state.Load() {
		case localDomainTrial:
			// The batches before this one decide. A scan that has stopped
			// testing, because the filter rejects too few rows, calls no more
			// and so fills nothing.
			if p.decides() {
				p.decide(ctx)
				continue
			}
			entered, ok := p.testInTrial(vec, mask)
			if !entered {
				continue
			}
			if ok {
				p.count(vec, read)
			}
			return localDomainTested(ok)
		case localDomainBloomOnly:
			p.bloomForGood = true
			return localDomainTested(p.bloom.TestFixedVectorInto(vec, mask))
		case localDomainFilling:
			if !p.waitForFill(ctx, idle) {
				return LocalDomainStopped
			}
		case localDomainBitmapReady:
			ok := b.filter.TestFixedVectorInto(vec, mask)
			if ok {
				p.rows += int64(vec.Length())
			}
			return localDomainTested(ok)
		default:
			return LocalDomainStopped
		}
	}
}

// waitForFill sleeps until the fill has ended. It returns false if ctx is
// canceled before.
func (p *LocalDomainProbe) waitForFill(ctx context.Context, idle LocalDomainIdle) bool {
	if idle != nil {
		defer idle.WaitStop(time.Now())
	}
	select {
	case <-p.domain.bitmap.done:
		return true
	case <-ctx.Done():
		return false
	}
}

// testInTrial tests vec with the bloom filter unless the trial is over.
func (p *LocalDomainProbe) testInTrial(vec *vector.Vector, mask []uint8) (entered, ok bool) {
	p.busy.Store(true)
	defer p.busy.Store(false)
	if p.domain.bitmap.state.Load() != localDomainTrial {
		return false, false
	}
	localDomainStep("test")
	return true, p.bloom.TestFixedVectorInto(vec, mask)
}

// decides reports whether this worker must decide about the fill now.
func (p *LocalDomainProbe) decides() bool {
	return p.batches >= localDomainDecideBatches && p.read.Load() >= localDomainDecideRows &&
		p.domain.bitmap.offered.Load() && p.domain.bitmap.claimed.CompareAndSwap(false, true)
}

// count counts a batch of the trial. The worker's last batch ends the trial for
// all, also if another worker is about to announce a fill.
func (p *LocalDomainProbe) count(vec *vector.Vector, read int64) {
	b := &p.domain.bitmap
	p.batches++
	p.read.Store(read)
	p.tested.Add(int64(vec.Length()))
	if p.batches <= localDomainDecideBatches {
		sampled, distinct := docfilter.DistinctNeighbors(vec, localDomainRunSample)
		p.sampled += uint16(sampled)
		p.distinct += uint16(distinct)
	}
	if p.readyAt == 0 && b.offered.Load() {
		p.readyAt = p.batches
	}
	if p.batches >= localDomainTrialBatches && b.state.CompareAndSwap(localDomainTrial, localDomainBloomOnly) &&
		b.claimed.CompareAndSwap(false, true) {
		p.decided = true
		b.decision.Reason = LocalDomainFillTrialOver
	}
}

// decide ends the trial: it fills the bitmap or keeps the bloom filter.
func (p *LocalDomainProbe) decide(ctx context.Context) {
	b := &p.domain.bitmap
	p.decided = true
	switch {
	case 2*int(p.distinct) <= int(p.sampled):
		b.decision.Reason = LocalDomainFillRuns
	case !p.fillPays():
		b.decision.Reason = LocalDomainFillTooDear
	default:
		p.fill(ctx)
		return
	}
	b.state.CompareAndSwap(localDomainTrial, localDomainBloomOnly)
}

// fillPays reports whether the rows to come earn back a fill.
func (p *LocalDomainProbe) fillPays() bool {
	b := &p.domain.bitmap
	b.mu.Lock()
	probes := b.probes
	b.mu.Unlock()
	read, tested := int64(0), int64(0)
	for _, probe := range probes {
		read, tested = read+probe.read.Load(), tested+probe.tested.Load()
	}
	return localDomainFillPays(b.listed.Load()-read, float64(tested)/float64(max(read, 1)), localDomainRowSavesPs(p.bloom.Bytes()), b.rows, b.workers)
}

// localDomainRowSavesPs is how much faster a row is tested by a bitmap than by a
// bloom filter of the given size, in picoseconds: the larger filter does not fit
// the caches near a core.
func localDomainRowSavesPs(filterBytes uint64) float64 {
	if filterBytes <= localDomainSmallFilterBytes {
		return 500
	}
	return 600
}

// localDomainFillPays compares the saving on the rows still to be read, of
// which the share tested reaches the filter, with the cost of a fill.
func localDomainFillPays(toRead int64, tested, rowSavesPs float64, buildRows int64, workers int) bool {
	saves := float64(toRead) * min(tested, 1) * rowSavesPs
	costs := float64(buildRows) * (localDomainRangeRowPs + localDomainWriteRowPs*float64(workers))
	return saves > localDomainFillMargin*costs
}

// fill replaces the bloom filter by a bitmap of the same keys.
func (p *LocalDomainProbe) fill(ctx context.Context) {
	b := &p.domain.bitmap
	start := time.Now()
	after := localDomainBloomOnly // the state if the fill ends early
	b.mu.Lock()
	tables := b.tables
	b.tables = nil
	b.mu.Unlock()
	lent := 0
	defer func() {
		b.state.Store(after)
		close(b.done)
		for _, t := range tables[:lent] {
			t.table.Return()
		}
		b.decision.Time = time.Since(start)
	}()
	for _, t := range tables {
		if !t.table.TryLend() {
			b.decision.Reason = LocalDomainFillTableGone
			return
		}
		lent++
	}
	b.decision.Reason = p.fillFrom(ctx, tables, &after)
}

// fillFrom checks everything that can speak against the bitmap while the
// bloom filter is still in use, and then overwrites it. It keeps in after the
// state that the domain must have when it returns or panics.
func (p *LocalDomainProbe) fillFrom(ctx context.Context, tables []localDomainTable, after *int32) LocalDomainFillReason {
	b := &p.domain.bitmap
	base, nbits, reason := p.keyRange(ctx, tables)
	if reason != LocalDomainFillDone {
		return reason
	}
	storage := p.bloom.Storage()
	bytes, _ := docfilter.CbitmapBytes(nbits)
	if !b.state.CompareAndSwap(localDomainTrial, localDomainFilling) {
		return LocalDomainFillTrialOver
	}
	localDomainStep("announced")
	if !p.testsEnded(ctx) {
		return LocalDomainFillCanceled
	}
	*after = localDomainBroken
	localDomainStep("overwrite")
	filter, err := docfilter.NewCbitmapFilterIn(storage, base, nbits)
	if err != nil { // nothing is written
		*after = localDomainBloomOnly
		return LocalDomainFillWideRange
	}
	// Do not stop for a cancel now: this worker's may not be the others', and
	// they would lose the filter.
	for _, t := range tables {
		for _, bat := range t.table.GetBatches() {
			filter.AddFixedVector(bat.Vecs[t.column])
		}
	}
	b.filter, *after = filter, localDomainBitmapReady
	b.decision.Bytes = int64(bytes)
	return LocalDomainFillDone
}

// keyRange returns the range of the tables' keys, after checking that they are
// the keys the bloom filter was given.
func (p *LocalDomainProbe) keyRange(ctx context.Context, tables []localDomainTable) (base, nbits uint64, reason LocalDomainFillReason) {
	lo, hi, count := ^uint64(0), uint64(0), int64(0)
	for _, t := range tables {
		for _, bat := range t.table.GetBatches() {
			localDomainStep("range")
			if ctx.Err() != nil {
				return 0, 0, LocalDomainFillCanceled
			}
			if t.column >= len(bat.Vecs) || bat.Vecs[t.column] == nil || bat.Vecs[t.column].GetType().Oid != p.domain.typ {
				return 0, 0, LocalDomainFillKeyMismatch
			}
			vec := bat.Vecs[t.column]
			l, h, n, ok := docfilter.IntegerKeyRange(vec)
			if !ok {
				return 0, 0, LocalDomainFillKeyMismatch
			}
			if n == 0 {
				continue
			}
			if vec.IsConst() {
				n = vec.Length()
			}
			lo, hi, count = min(lo, l), max(hi, h), count+int64(n)
			if !p.bitmapFits(hi - lo) {
				return 0, 0, LocalDomainFillWideRange
			}
		}
	}
	if count == 0 || count != p.domain.buildRows.Load() {
		return 0, 0, LocalDomainFillKeyMismatch
	}
	return lo, hi - lo + 1, LocalDomainFillDone
}

// bitmapFits reports whether a bitmap of width+1 values fits the bloom
// filter's memory and is tested faster than the bloom filter.
func (p *LocalDomainProbe) bitmapFits(width uint64) bool {
	if width >= docfilter.MaxCbitmapBits || width/8 >= max(localDomainSmallBitmapBytes, p.bloom.Bytes()/4*5) {
		return false
	}
	bytes, ok := docfilter.CbitmapBytes(width + 1)
	return ok && bytes <= uint64(len(p.bloom.Storage()))
}

// testsEnded yields until no worker tests the bloom filter. It returns false if
// ctx is canceled before.
func (p *LocalDomainProbe) testsEnded(ctx context.Context) bool {
	b := &p.domain.bitmap
	b.mu.Lock()
	probes := b.probes
	b.mu.Unlock()
	for _, probe := range probes {
		for probe.busy.Load() {
			if ctx.Err() != nil {
				return false
			}
			runtime.Gosched()
		}
	}
	localDomainStep("waited")
	return ctx.Err() == nil
}
