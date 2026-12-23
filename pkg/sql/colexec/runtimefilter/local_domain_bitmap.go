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
// like any other. Once its probe scan has read enough rows, one scan worker
// builds an exact bitmap of the keys, which is tested faster, from the join's
// finished hash tables. The bitmap takes the bloom filter's memory, so the
// domain never holds more than without it.
//
// The overwrite is safe because of two rules:
//   - A worker tests the bloom filter only between setting its own busy flag
//     and clearing it, and only if it sees localDomainBloom after setting it.
//   - The worker that fills announces localDomainFilling first, then waits
//     until every flag is clear, and only then writes.
//
// The atomics are sequentially consistent: either the worker sees the
// announcement and stays out, or the filling worker sees its flag. Nothing
// blocks while a flag is set. The other workers wait for the fill; it waits
// for running tests only, so nobody waits for a worker that waits.
//
// Once no fill can start any more, or the only one ended before its first
// write, the state is localDomainBloomOnly and the flags are no longer needed.
//
// After the first write there is no way back to the bloom filter. A fill that
// ends there without a bitmap (a canceled statement, a panic) leaves
// localDomainUnfiltered: every row passes, and the join itself rejects it.
const (
	localDomainBloom int32 = iota
	localDomainBloomOnly
	localDomainFilling
	localDomainBitmapReady
	localDomainUnfiltered
)

const (
	// The scan must have tested this many rows per build row before a fill
	// starts, so that a query that stops early never pays for one.
	localDomainFillAfter = 4
	// This many rows per build row must still be to come before the build rows
	// are read for the range of their keys, which one worker does while the
	// others go on. Whether the bitmap is then built depends on measured times
	// (see fillPays).
	localDomainFillAhead = 8
	// localDomainBitmapPs is about what testing a row of the bitmap takes, in
	// picoseconds (measured 420 to 510 on arm64).
	localDomainBitmapPs = 500
	// localDomainTimedRows is the smallest batch whose test is timed, and one
	// batch in localDomainTimedEvery is.
	localDomainTimedRows  = 4096
	localDomainTimedEvery = 4
	// A fill needs this many timed batches, of which the fastest counts: one
	// batch whose worker lost its CPU must not start a fill.
	localDomainTimedBatches = 4
	// localDomainTestWait is how long a fill waits for the tests that run when
	// it is announced. A test takes microseconds, but a worker can lose its CPU
	// in one: the bloom filter then stays, since nothing is written yet.
	localDomainTestWait = 200 * time.Microsecond
	// A bitmap of up to 128 KiB is tested faster than any bloom filter. A
	// larger one must not exceed 5/4 of the bloom filter's size: measured with
	// 1 to 80 threads it is then 21% to 80% faster, but even or slower from
	// 2.4 times the size on (issue #35462).
	localDomainSmallBitmapBytes = 128 << 10
)

// LocalDomainFillReason says how a started fill ended.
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
	// LocalDomainFillTestRunning: a test did not end within
	// localDomainTestWait.
	LocalDomainFillTestRunning
	LocalDomainFillCanceled
)

type localDomainBitmap struct {
	planned bool
	// workers is the number of scan workers that test the filter.
	workers int
	state   atomic.Int32
	// claimed is set by the worker that starts the only fill.
	claimed atomic.Bool
	// offered is set once every source has offered its table.
	offered atomic.Bool
	// tested counts the rows tested until a fill starts, listed the rows in
	// the block lists of the probe scan.
	tested, listed atomic.Int64
	// bloomPs is the shortest time a timed batch took in the bloom filter, in
	// picoseconds per row; 0 before the first. The shortest, because a worker
	// that loses its CPU during a test must not make the bitmap look better.
	bloomPs atomic.Int64
	// timed counts the timed batches.
	timed atomic.Int32
	// forced, set by tests only, takes the place of the measured times.
	forced *bool
	// testWait is localDomainTestWait, except in tests.
	testWait time.Duration
	// done is closed when the only fill has ended.
	done chan struct{}
	// filter is set before localDomainBitmapReady is.
	filter *docfilter.CbitmapFilter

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

// WantsProbeRows reports whether AddProbeRows is of use.
func (d *LocalDomain) WantsProbeRows() bool { return d.bitmap.planned }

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

// ForceFillForTest makes every fill pay or not pay, whatever the clock says,
// and lets it wait for running tests without a limit. Call it before any probe
// uses the domain.
func (d *LocalDomain) ForceFillForTest(pays bool) {
	d.bitmap.forced, d.bitmap.testWait = &pays, time.Hour
}

// DeclineBitmap keeps the bloom filter for good: the calling source has no
// table in memory that holds its keys. It takes the place of the source's
// OfferTable, without which no fill can start.
func (d *LocalDomain) DeclineBitmap() {
	d.bitmap.state.Store(localDomainBloomOnly)
}

// LocalDomainProbe tests rows for one scan worker. It is not safe for
// concurrent use.
type LocalDomainProbe struct {
	domain *LocalDomain
	bloom  *bloomfilter.BlockedFilter
	stats  LocalDomainBitmapStats
	// busy is written twice per batch by its worker and read by the one that
	// fills. The probe is 64 bytes, so it is alone in its cache line on CPUs
	// with 64-byte lines, and fits the memory that the domain reserves per
	// scan worker (see NewSizedLocalDomain).
	busy atomic.Bool
	// batches counts this worker's tests of the bloom filter, modulo 256.
	batches uint8
}

// LocalDomainBitmapStats are one worker's counters. Fills is 1 for the worker
// that started the fill, and the fields after it describe that fill.
type LocalDomainBitmapStats struct {
	Rows   int64
	Fills  int64
	Bytes  int64
	Time   time.Duration
	Reason LocalDomainFillReason
}

// NewProbe returns a scan worker's access to the filter that Wait returned.
func (d *LocalDomain) NewProbe(bloom *bloomfilter.BlockedFilter) *LocalDomainProbe {
	p := &LocalDomainProbe{domain: d, bloom: bloom}
	if b := &d.bitmap; b.planned {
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
func (p *LocalDomainProbe) Stats() LocalDomainBitmapStats { return p.stats }

// Test writes to mask, for each row of vec, 1 if its key may be a build key
// and 0 if it is not. It returns false when it cannot filter vec or the domain
// has no filter any more; every row must then pass.
func (p *LocalDomainProbe) Test(ctx context.Context, vec *vector.Vector, mask []uint8) (bool, error) {
	b := &p.domain.bitmap
	if !b.planned {
		return p.bloom.TestFixedVectorInto(vec, mask), nil
	}
	for {
		switch b.state.Load() {
		case localDomainBloom:
			entered, ok := p.testBloom(vec, mask)
			if !entered {
				continue
			}
			if ok && p.fillDue(int64(vec.Length())) {
				p.fill(ctx)
			}
			return ok, nil
		case localDomainBloomOnly:
			return p.bloom.TestFixedVectorInto(vec, mask), nil
		case localDomainFilling:
			select {
			case <-b.done:
			case <-ctx.Done():
				return false, context.Cause(ctx)
			}
		case localDomainBitmapReady:
			ok := b.filter.TestFixedVectorInto(vec, mask)
			if ok {
				p.stats.Rows += int64(vec.Length())
			}
			return ok, nil
		default:
			return false, nil
		}
	}
}

// testBloom tests vec with the bloom filter unless a fill is announced.
func (p *LocalDomainProbe) testBloom(vec *vector.Vector, mask []uint8) (entered, ok bool) {
	p.busy.Store(true)
	defer p.busy.Store(false)
	if p.domain.bitmap.state.Load() != localDomainBloom {
		return false, false
	}
	localDomainStep("test")
	p.batches++
	if rows := int64(vec.Length()); rows >= localDomainTimedRows && p.batches%localDomainTimedEvery == 1 {
		start := time.Now()
		ok = p.bloom.TestFixedVectorInto(vec, mask)
		p.domain.bitmap.addBloomTime(time.Since(start), rows)
		return true, ok
	}
	return true, p.bloom.TestFixedVectorInto(vec, mask)
}

// addBloomTime records that the bloom filter took d to test rows rows.
func (b *localDomainBitmap) addBloomTime(d time.Duration, rows int64) {
	b.timed.Add(1)
	ps := max(d.Nanoseconds()*1000/rows, 1)
	for old := b.bloomPs.Load(); old == 0 || ps < old; old = b.bloomPs.Load() {
		if b.bloomPs.CompareAndSwap(old, ps) {
			return
		}
	}
}

// fillPays reports whether the rows to come earn back a fill, given that one
// read of the build rows takes rangeTime. The other workers wait while the fill
// reads them again and sets their bits, which takes up to about twice as long.
// How much a row saves is not a constant: the bloom filter tests a run of equal
// keys once, so on sorted keys it is about as fast as the bitmap.
func (b *localDomainBitmap) fillPays(rangeTime time.Duration) bool {
	if b.forced != nil {
		return *b.forced
	}
	saved := float64(b.listed.Load()-b.tested.Load()) * float64(b.bloomPs.Load()-localDomainBitmapPs) / 1000
	return saved > 2*float64(rangeTime.Nanoseconds())*float64(b.workers)
}

// fillDue counts rows tested rows and reports whether the caller must fill.
// It decides once: if too few rows are to come, they only get fewer.
func (p *LocalDomainProbe) fillDue(rows int64) bool {
	b := &p.domain.bitmap
	tested := b.tested.Add(rows)
	if !b.offered.Load() {
		return false
	}
	if tested < localDomainFillAfter*b.rows {
		return false
	}
	if b.listed.Load()-tested < localDomainFillAhead*b.rows {
		if b.claimed.CompareAndSwap(false, true) {
			b.state.Store(localDomainBloomOnly)
		}
		return false
	}
	if b.forced == nil && b.timed.Load() < localDomainTimedBatches {
		return false
	}
	return b.claimed.CompareAndSwap(false, true)
}

// fill replaces the bloom filter by a bitmap of the same keys.
func (p *LocalDomainProbe) fill(ctx context.Context) {
	b := &p.domain.bitmap
	start := time.Now()
	p.stats.Fills = 1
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
		p.stats.Time = time.Since(start)
	}()
	for _, t := range tables {
		if !t.table.TryLend() {
			p.stats.Reason = LocalDomainFillTableGone
			return
		}
		lent++
	}
	p.stats.Reason = p.fillFrom(ctx, tables, &after)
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
	b.state.Store(localDomainFilling)
	localDomainStep("announced")
	if !p.waitForTests(ctx) {
		if ctx.Err() != nil {
			return LocalDomainFillCanceled
		}
		return LocalDomainFillTestRunning
	}
	*after = localDomainUnfiltered
	localDomainStep("overwrite")
	filter, err := docfilter.NewCbitmapFilterIn(storage, base, nbits)
	if err != nil {
		return LocalDomainFillWideRange
	}
	for _, t := range tables {
		for _, bat := range t.table.GetBatches() {
			if ctx.Err() != nil {
				return LocalDomainFillCanceled
			}
			filter.AddFixedVector(bat.Vecs[t.column])
		}
	}
	b.filter, *after = filter, localDomainBitmapReady
	p.stats.Bytes = int64(bytes)
	return LocalDomainFillDone
}

// keyRange returns the range of the tables' keys, after checking that they are
// the keys the bloom filter was given. It stops at the first batch after which
// the fill, at the speed so far, would not pay.
func (p *LocalDomainProbe) keyRange(ctx context.Context, tables []localDomainTable) (base, nbits uint64, reason LocalDomainFillReason) {
	b := &p.domain.bitmap
	start, read := time.Now(), int64(0)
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
			if n > 0 {
				if vec.IsConst() {
					n = vec.Length()
				}
				lo, hi, count = min(lo, l), max(hi, h), count+int64(n)
				if !p.bitmapFits(hi - lo) {
					return 0, 0, LocalDomainFillWideRange
				}
			}
			read += int64(vec.Length())
			if all := float64(max(b.rows, read)) / float64(max(read, 1)); !b.fillPays(time.Duration(float64(time.Since(start)) * all)) {
				return 0, 0, LocalDomainFillTooDear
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

// waitForTests waits until no worker tests the bloom filter. It returns false
// after localDomainTestWait or when ctx is canceled.
func (p *LocalDomainProbe) waitForTests(ctx context.Context) bool {
	b := &p.domain.bitmap
	b.mu.Lock()
	probes := b.probes
	b.mu.Unlock()
	start := time.Now()
	for _, probe := range probes {
		for spins := 0; probe.busy.Load(); spins++ {
			if ctx.Err() != nil || time.Since(start) > b.testWait {
				return false
			}
			if spins < 100 {
				runtime.Gosched()
			} else {
				time.Sleep(20 * time.Microsecond)
			}
		}
	}
	return ctx.Err() == nil
}
