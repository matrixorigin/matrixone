// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package runtimefilter

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const LocalDomainQueryCap uint64 = 64 << 20
const LocalDomainBatchRows = 8192

type LocalDomainPassReason uint8

const (
	LocalDomainActive LocalDomainPassReason = iota
	LocalDomainBudgetRefused
	LocalDomainAllocationRefused
	LocalDomainUnsupported
	LocalDomainPartial
	LocalDomainUnprofitable
	LocalDomainClosed
	// Every target of the domain is filtered by a preferred domain instead.
	LocalDomainReplaced
)

type LocalDomainSnapshot struct {
	Ordered       *OrderedBitmapStats
	EstimatedRows int64
	ObservedRows  int64
	FilterBytes   uint64
	PeakBytes     uint64
	Expected      int
	Finished      int
	PassReason    LocalDomainPassReason
}

// LocalDomain owns one complete integer domain for one execution generation.
// Compile closes it only after every source and probe scope has stopped.
type LocalDomain struct {
	// mu guards the domain's state. Sources add keys to the filter under its
	// read lock, all at once (see LocalDomainSource.AddVector); every state
	// change takes the write lock, so none overlaps an add.
	mu sync.RWMutex
	// locks, set when the domain has more than one source, lets the sources
	// add to the filter at the same time.
	locks         *bloomfilter.BlockedFilterLocks
	typ           types.T
	peak          uint64
	estimatedRows int64
	// filterKeys is the number of keys the filter is sized for.
	filterKeys  int64
	maxProbeNDV float64
	// maxPass is the largest fraction of probe keys the domain may pass and
	// still be worth probing: build keys / probe NDV must stay below it.
	maxPass     float64
	maxSources  int
	expected    int
	finished    int
	sources     []*LocalDomainSource
	generation  *process.ExecutionResourceGeneration
	board       *message.MessageBoard
	reservation *localDomainReservation
	// borrowed is the reservation of the domain that this one replaces, held
	// while this domain's memory is charged to it.
	borrowed *localDomainReservation
	// admission, when set, admits this domain together with the query's others.
	admission *LocalDomainAdmission
	// refused records that the domain was denied its memory.
	refused    bool
	bloom      *bloomfilter.BlockedFilter
	pass       bool
	passReason LocalDomainPassReason
	sealed     bool
	closed     bool
	err        error
	// nonempty, buildRows and buildTime are updated by sources under the read
	// lock. buildTime is the sum over sources of the time each spent adding,
	// waits for stripe locks included, plus the seal: with sources that add
	// at the same time it exceeds the elapsed time.
	nonempty  atomic.Bool
	buildRows atomic.Int64
	buildTime atomic.Int64 // nanoseconds
	done      chan struct{}
	// bitmap replaces bloom while probes run, if the planner asked for it.
	bitmap           localDomainBitmap
	exactJoin        bool
	fallbackReplaced bool
	// ordered retains both representations for sorted and unordered blocks.
	ordered *orderedBitmap
}

// localDomainReservation is a domain's memory reservation. The domains that
// replace its owner run on it too, and domains close in any order, so each
// holds it until its own memory is freed; the last holder returns it.
type localDomainReservation struct {
	memory  *process.ExecutionTransientMemoryReservation
	holders atomic.Int32
}

func newLocalDomainReservation(memory *process.ExecutionTransientMemoryReservation) *localDomainReservation {
	r := &localDomainReservation{memory: memory}
	r.holders.Store(1)
	return r
}

// hold adds a holder; the caller must be one already.
func (r *localDomainReservation) hold() *localDomainReservation {
	r.holders.Add(1)
	return r
}

func (r *localDomainReservation) release() {
	if r != nil && r.holders.Add(-1) == 0 {
		r.memory.Release()
	}
}

// LocalDomainBinding is immutable compile-owned routing metadata. It contains no
// borrowed vector or payload and must never be serialized to another CN.
type LocalDomainBinding struct {
	Domain   *LocalDomain
	Column   string
	ProbeNDV float64
	// Unless, on a probe binding, is the domain preferred for this target:
	// the probe uses Domain only when Unless has no filter the target can use
	// (refused its memory, or PASS) or stops applying it for rejecting too few
	// rows.
	Unless *LocalDomain
}

type LocalDomainSource struct {
	owner    *LocalDomain
	complete bool
	// scratch is this source's working memory for striped adds, from its
	// first add until it completes. The domain's peak accounts for one per
	// source.
	scratch *bloomfilter.BlockedFilterScratch
}

func NewLocalDomain(typ types.T, rows int64, sources, probes int, maxProbeNDV float64) (*LocalDomain, uint64) {
	return NewSizedLocalDomain(typ, rows, rows, sources, probes, maxProbeNDV)
}

// NewSizedLocalDomain is NewLocalDomain with a filter sized for filterKeys
// keys rather than for the estimated rows.
func NewSizedLocalDomain(typ types.T, rows, filterKeys int64, sources, probes int, maxProbeNDV float64) (*LocalDomain, uint64) {
	switch typ {
	case types.T_int16, types.T_int32, types.T_int64, types.T_uint16, types.T_uint32, types.T_uint64:
	default:
		return nil, 0
	}
	if rows <= 0 || filterKeys < rows || filterKeys >= 1_000_000_001 || sources <= 0 || probes <= 0 || sources > 1<<16 || probes > 1<<16 ||
		maxProbeNDV <= 1 || math.IsNaN(maxProbeNDV) || math.IsInf(maxProbeNDV, 0) {
		return nil, 0
	}
	bytes, ok := bloomfilter.BlockedFilterBytes(filterKeys)
	if !ok {
		return nil, 0
	}
	peak := bytes + uint64(probes)*(LocalDomainBatchRows*9+256) + uint64(sources)*128
	if sources > 1 {
		// Sources that add at the same time share the stripe locks, and each
		// holds a scratch of its own while it adds.
		peak += bloomfilter.BlockedFilterLocksBytes + uint64(sources)*bloomfilter.BlockedFilterScratchBytes
	}
	if peak > LocalDomainQueryCap {
		return nil, 0
	}
	return &LocalDomain{typ: typ, peak: peak, estimatedRows: rows, filterKeys: filterKeys, maxProbeNDV: maxProbeNDV, maxSources: sources,
		maxPass: ScanDomainMaxPass, done: make(chan struct{}), bitmap: localDomainBitmap{workers: probes}}, peak
}

// ScanDomainMaxPass bounds a scan-sourced domain: its probe scan would
// otherwise start at once, so waiting for the source must reject most rows.
const ScanDomainMaxPass = .1

// SetMaxPass sets the largest fraction of probe keys the domain may pass
// (build keys / probe NDV) before it gives up as unprofitable. Call it
// before any source or probe uses the domain.
func (d *LocalDomain) SetMaxPass(fraction float64) {
	if fraction > 0 && fraction < 1 {
		d.maxPass = fraction
	}
}

// ExpectedProfitable reports whether the estimated build keys stay below the
// domain's bound, so that it is expected to complete with a filter.
func (d *LocalDomain) ExpectedProfitable() bool {
	return float64(d.estimatedRows)/d.maxProbeNDV < d.maxPass
}

func (d *LocalDomain) prepare(proc *process.Process) error {
	g, err := proc.GetExecutionResourceBudget()
	if err != nil {
		d.mu.Lock()
		d.err = err
		d.disableLocked(LocalDomainPartial)
		d.mu.Unlock()
		return err
	}
	if d.admission != nil {
		d.admission.admit(proc, g)
	}
	if err := d.reserve(proc, g, d.peak); err != nil {
		return err
	}
	d.allocate(proc)
	return nil
}

// reserve binds the domain to the execution generation and reserves size
// bytes there, once: its peak memory, or less when another reservation covers
// the rest. A refused reservation disables the domain without error.
func (d *LocalDomain) reserve(proc *process.Process, g *process.ExecutionResourceGeneration, size uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || proc.GetMessageBoard() == nil {
		return moerr.NewInvalidStateNoCtx("invalid local domain generation")
	}
	if d.generation != nil {
		if d.generation != g || d.board != proc.GetMessageBoard() {
			return moerr.NewInvalidStateNoCtx("local domain generation mismatch")
		}
		return d.err
	}
	if o := d.ordered; o != nil && o.reservation != nil && o.generation != g {
		return moerr.NewInvalidStateNoCtx("ordered bitmap generation mismatch")
	}
	d.generation, d.board = g, proc.GetMessageBoard()
	memory, err := g.ReserveTransientMemory(size)
	if err == nil {
		d.reservation = newLocalDomainReservation(memory)
	} else {
		if ClassifyOptionalFallback(err) != OptionalFallbackBudgetAdmission {
			d.err = err
			d.disableLocked(LocalDomainPartial)
			return err
		}
		d.refused = true
		d.disableLocked(LocalDomainBudgetRefused)
	}
	return nil
}

// allocate creates the filter of a reserved domain that is still to run, on
// huge pages if the statement asked for them. The domain's reservation covers
// the filter either way.
func (d *LocalDomain) allocate(proc *process.Process) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.pass || d.closed || d.bloom != nil || d.reservation == nil {
		return
	}
	var ok bool
	if proc.HugePagesEnabled() {
		d.bloom, ok = bloomfilter.NewHugeBlockedFilter(d.filterKeys)
	} else {
		d.bloom, ok = bloomfilter.NewBlockedFilter(d.filterKeys)
	}
	if !ok {
		d.refused = true
		d.disableLocked(LocalDomainAllocationRefused)
	}
}

// AdmissionRefused reports whether the prepared domain was denied its memory.
func (d *LocalDomain) AdmissionRefused() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.refused
}

// lend returns the domain's reservation, held for the caller to release, or
// nil unless the domain has its memory and is still to run.
func (d *LocalDomain) lend() *localDomainReservation {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.reservation == nil || d.pass || d.closed {
		return nil
	}
	return d.reservation.hold()
}

// borrow makes the domain a holder of the lent reservation until it returns
// its own memory.
func (d *LocalDomain) borrow(lent *localDomainReservation) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.closed && d.borrowed == nil {
		d.borrowed = lent.hold()
	}
}

// freeLocked frees the filter and then returns the memory reserved for it, in
// this order: the filter may be a mapping that only the reservation covers.
func (d *LocalDomain) freeLocked() {
	if d.bloom != nil {
		d.bloom.Free()
		d.bloom = nil
	}
	d.reservation.release()
	d.borrowed.release()
	d.reservation, d.borrowed = nil, nil
}

// replace retires a reserved domain whose every target another domain
// filters. The replacing domains run on its reservation
// (localDomainReplacement).
func (d *LocalDomain) replace() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.closed {
		d.disableLocked(LocalDomainReplaced)
	}
}

// refuse withdraws a domain no operator has used yet and returns its memory.
func (d *LocalDomain) refuse() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return
	}
	d.refused = true
	d.disableLocked(LocalDomainBudgetRefused)
	d.freeLocked()
}

// LocalDomainAdmission admits the domains of one query in one step when a
// join-build domain is preferred for a target that a scan domain also covers.
// Each domain otherwise reserves its memory when its first operator starts, so
// a preferred domain could take the memory a baseline domain needs, and the
// scan would lose a filter it has without the preference. Here every baseline
// domain reserves first, in planner order; a preferred domain gets only what
// they leave. A target whose preferred domain is refused keeps its baseline
// domain (LocalDomainBinding.Unless).
//
// The reservations held at any moment stay within what the compiler admitted
// under LocalDomainQueryCap: a preferred domain is reserved beside every
// baseline domain, except one that replaces a baseline domain, which runs on
// that domain's reservation.
type LocalDomainAdmission struct {
	mu        sync.Mutex
	done      bool
	baseline  []*LocalDomain
	preferred []*LocalDomain
	replaced  []localDomainReplacement
}

// localDomainReplacement is a baseline domain and the preferred domains that
// cover every target of it. Only one side runs, so the preferred domains are
// charged to the reservation shared already has, which they then hold as well,
// and reserve only what they need beyond it: reserving them in full first and
// releasing shared afterwards would hold both sides for a moment, and
// releasing shared first could lose its memory to another operator if a
// preferred domain then failed.
type localDomainReplacement struct {
	shared *LocalDomain
	by     []*LocalDomain
}

// admit replaces shared if every preferred domain gets its memory and its
// filter; otherwise it withdraws them all and shared runs.
func (r *localDomainReplacement) admit(proc *process.Process, g *process.ExecutionResourceGeneration) {
	lent := r.shared.lend()
	if lent == nil {
		// Nothing to take over: the preferred domains reserve on their own.
		return
	}
	defer lent.release()
	credit := r.shared.peak
	covered := true
	for _, d := range r.by {
		use := min(credit, d.peak)
		credit -= use
		if d.reserve(proc, g, d.peak-use) == nil {
			if use > 0 {
				d.borrow(lent)
			}
			d.allocate(proc)
		}
		covered = covered && d.Enabled()
	}
	if covered {
		r.shared.replace()
		// Compile declined bitmap trials on behalf of the fallback.
		// Only now do we know that it cannot take over from this build.
		for _, d := range r.by {
			d.fallbackReplaced = true
		}
		return
	}
	for _, d := range r.by {
		d.refuse()
	}
}

// NewLocalDomainAdmission joins baseline and preferred domains, none of them
// prepared yet, into one admission.
func NewLocalDomainAdmission(baseline, preferred []*LocalDomain) *LocalDomainAdmission {
	a := &LocalDomainAdmission{baseline: baseline, preferred: preferred}
	for _, d := range baseline {
		d.admission = a
	}
	for _, d := range preferred {
		d.admission = a
	}
	return a
}

// Replace declares that the preferred domains by cover every target of the
// baseline domain shared. If all of them are admitted, shared does not run
// and they use its reservation.
func (a *LocalDomainAdmission) Replace(shared *LocalDomain, by ...*LocalDomain) {
	a.replaced = append(a.replaced, localDomainReplacement{shared: shared, by: by})
}

// admit runs once, on the first operator that prepares any member. A member's
// own failure is recorded on it and returned by its own prepare.
func (a *LocalDomainAdmission) admit(proc *process.Process, g *process.ExecutionResourceGeneration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done {
		return
	}
	a.done = true
	for _, d := range a.baseline {
		_ = d.reserve(proc, g, d.peak)
	}
	for i := range a.replaced {
		a.replaced[i].admit(proc, g)
	}
	// Reserving again is a no-op for the domains of a replacement.
	for _, d := range a.preferred {
		if d.reserve(proc, g, d.peak) == nil {
			d.allocate(proc)
		}
	}
	for _, d := range a.baseline {
		d.allocate(proc)
	}
}

func (d *LocalDomain) PrepareProbe(proc *process.Process) error { return d.prepare(proc) }

func (d *LocalDomain) KeyType() types.T { return d.typ }

func (d *LocalDomain) Enabled() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.pass && !d.closed && d.err == nil
}

func (d *LocalDomain) Begin(proc *process.Process, id, count int) (*LocalDomainSource, error) {
	var begin time.Time
	if d.ordered != nil {
		begin = time.Now()
	}
	if err := d.prepare(proc); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || count <= 0 || count > d.maxSources || id < 0 || id >= count {
		return nil, moerr.NewInvalidStateNoCtx("invalid local domain source identity")
	}
	// Measure actual overlap, excluding ordinary admission and allocation.
	if o := d.ordered; o != nil && o.end.After(begin) {
		if begin.Before(o.start) {
			begin = o.start
		}
		o.wait += o.end.Sub(begin)
	}
	if d.expected == 0 {
		d.expected = count
		d.sources = make([]*LocalDomainSource, count)
		if count > 1 {
			d.locks = new(bloomfilter.BlockedFilterLocks)
		}
	} else if d.expected != count {
		return nil, moerr.NewInvalidStateNoCtx("inconsistent local domain source count")
	}
	if d.sources[id] != nil {
		return nil, moerr.NewInvalidStateNoCtx("duplicate local domain source")
	}
	p := &LocalDomainSource{owner: d}
	d.sources[id] = p
	return p, nil
}

func (d *LocalDomain) disableLocked(reason LocalDomainPassReason) {
	if !d.pass {
		d.passReason = reason
	}
	d.pass = true
	if !d.sealed {
		d.ordered.close()
		d.sealed = true
		close(d.done)
	}
}

func (d *LocalDomain) Disable() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.disableLocked(LocalDomainUnsupported)
}

func (p *LocalDomainSource) AddVector(ctx context.Context, vec *vector.Vector, rows int) error {
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	d := p.owner
	// The sources of a domain (the copies of a join's hash build) add their
	// keys at the same time: under the read lock, each stripe of the filter
	// under its own lock, so one source's adds seldom wait for another's
	// (TPC-H Q7's 10 builds of 1.2M keys each into one 16 MiB filter).
	d.mu.RLock()
	reason, err := p.addVectorShared(vec, rows)
	o := d.ordered
	discard := o != nil && o.filter != nil && o.failed.Load()
	d.mu.RUnlock()
	if reason != LocalDomainActive || discard {
		d.mu.Lock()
		if reason != LocalDomainActive && !d.closed {
			d.disableLocked(reason)
		} else if discard && !d.sealed {
			// No add can still be writing, and no probe has seen the set.
			o.close()
		}
		d.mu.Unlock()
	}
	return err
}

// addVectorShared adds vec's keys under the domain's read lock. It returns the
// reason to disable the domain for, or LocalDomainActive.
func (p *LocalDomainSource) addVectorShared(vec *vector.Vector, rows int) (LocalDomainPassReason, error) {
	d := p.owner
	if p.complete || d.closed {
		return LocalDomainActive, moerr.NewInvalidStateNoCtx("local domain source is complete")
	}
	if d.pass {
		return LocalDomainActive, nil
	}
	if vec == nil || vec.GetType().Oid != d.typ || rows < 0 || rows > LocalDomainBatchRows ||
		(!vec.IsConst() && vec.Length() != rows) || (vec.IsConst() && rows > 0 && vec.Length() == 0) {
		return LocalDomainUnsupported, nil
	}
	if rows == 0 || vec.IsConstNull() {
		if rows > 0 && d.ordered != nil {
			d.ordered.failed.Store(true)
		}
		return LocalDomainActive, nil
	}
	keys := rows
	if !vec.IsConst() {
		keys -= vec.GetNulls().CountRange(0, uint64(rows))
	}
	total := d.buildRows.Add(int64(keys))
	if float64(total)/d.maxProbeNDV >= d.maxPass {
		// PASS needs no complete-domain proof. Stop optional work as soon
		// as every target is already unprofitable; normal query work continues.
		return LocalDomainUnprofitable, nil
	}
	start := time.Now()
	var added bool
	if d.locks == nil {
		added = d.bloom.AddVector(vec)
	} else {
		if p.scratch == nil {
			p.scratch = new(bloomfilter.BlockedFilterScratch)
		}
		added = p.scratch.AddVector(d.bloom, vec, d.locks)
	}
	d.buildTime.Add(int64(time.Since(start)))
	if !added {
		return LocalDomainUnsupported, nil
	}
	if d.ordered != nil {
		d.ordered.add(vec, total)
	}
	if keys > 0 {
		d.nonempty.Store(true)
	}
	return LocalDomainActive, nil
}

// Complete returns the time this producer spent applying buffered hashes.
// Repeated completion, abandoned inputs and unbuffered sources return zero.
func (p *LocalDomainSource) Complete(pass bool) time.Duration {
	if p == nil {
		return 0
	}
	d := p.owner
	d.mu.Lock()
	defer d.mu.Unlock()
	if p.complete {
		return 0
	}
	var flushTime time.Duration
	// The write lock excludes every add and Close. Publish this source's
	// tails before counting it finished, unless the domain is passing all
	// rows (including after a concurrent Close).
	if p.scratch != nil && !pass && !d.sealed {
		start := time.Now()
		p.scratch.Flush(d.bloom, d.locks)
		flushTime = time.Since(start)
		d.buildTime.Add(int64(flushTime))
	}
	p.complete = true
	p.scratch = nil
	d.finished++
	if pass {
		d.disableLocked(LocalDomainPartial)
	}
	if d.finished == d.expected && !d.sealed {
		if d.bitmap.state.Load() == localDomainBitmapReady {
			// The build has already replaced the unpublished Bloom storage.
			d.sealed = true
			close(d.done)
			return flushTime
		}
		// The filter was sized from the planner's estimate before any key
		// arrived; fit it to the keys added, so probes touch less memory.
		start := time.Now()
		keys := d.fitBloom()
		// More keys than the filter was sized for leave it passing absent
		// keys too: the domain passes its keys plus that share of the rest.
		// It must still pass under maxPass, as AddVector requires of the
		// keys alone.
		fpr := d.bloom.FalsePositiveRate()
		d.buildTime.Add(int64(time.Since(start)))
		if keys+fpr*(1-keys) >= d.maxPass {
			d.disableLocked(LocalDomainUnprofitable)
			return flushTime
		}
		if o := d.ordered; o != nil {
			o.ready = d.nonempty.Load() && o.filter != nil && !o.failed.Load()
			if !o.ready {
				o.close()
			}
		}
		d.sealed = true
		close(d.done)
	}
	return flushTime
}

// fitBloom sizes the filter from the final build cardinality before
// either publishing it or reusing its storage for an exact set.
func (d *LocalDomain) fitBloom() float64 {
	rows := d.buildRows.Load()
	keys := min(1, float64(rows)/d.maxProbeNDV)
	fit := rows
	// At 10 bits per key about 1% of absent keys pass. For a domain
	// covering less than half that, false positives can dominate the
	// rows a reader copies. Aim for 12.5 bits per key when the existing
	// allocation permits it. At most 64K keys, rounded up to a power of
	// two in blocks, keeps even the larger filter within 128 KiB.
	// Keep the usual size for a planned bitmap's trial.
	if !d.bitmap.planned && rows <= 1<<16 && keys < 0.005 {
		fit += rows / 4
	}
	d.bloom.Shrink(fit)
	return keys
}

func (d *LocalDomain) Wait(ctx context.Context) (*bloomfilter.BlockedFilter, bool, error) {
	select {
	case <-ctx.Done():
		return nil, false, context.Cause(ctx)
	case <-d.done:
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if ctx.Err() != nil {
		return nil, false, context.Cause(ctx)
	}
	if d.closed || d.pass {
		return nil, false, d.err
	}
	return d.bloom, !d.nonempty.Load(), nil
}

// Stats returns the keys observed, the build time summed over the sources
// (not elapsed time: concurrent sources each count their own, see buildTime)
// and the reserved bytes.
func (d *LocalDomain) Stats() (rows int64, buildTime time.Duration, bytes uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.buildRows.Load(), time.Duration(d.buildTime.Load()), d.peak
}

// ProbeEligible must only authorize use of completed immutable membership.
// Unknown cost hints and partial/PASS domains never authorize rejection.
func (d *LocalDomain) ProbeEligible(ndv float64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return ndv > 1 && !math.IsNaN(ndv) && !math.IsInf(ndv, 0) && !d.closed && !d.pass &&
		d.expected > 0 && d.finished == d.expected && float64(d.buildRows.Load())/ndv < d.maxPass
}

func (d *LocalDomain) Snapshot() LocalDomainSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	bytes := uint64(0)
	if d.bloom != nil {
		bytes = d.bloom.Bytes()
	}
	var ordered *OrderedBitmapStats
	if o := d.ordered; o != nil && o.attempted {
		ordered = &OrderedBitmapStats{}
		// A completed clear records admission even if an invalid build
		// has since returned the unused payload and reservation.
		if !o.end.IsZero() {
			ordered.Charge, ordered.Ready = o.charge, o.ready
			ordered.Clear, ordered.Wait, ordered.Fill = o.end.Sub(o.start), o.wait, time.Duration(o.fill.Load())
		}
	}
	return LocalDomainSnapshot{Ordered: ordered, EstimatedRows: d.estimatedRows, ObservedRows: d.buildRows.Load(),
		FilterBytes: bytes, PeakBytes: d.peak, Expected: d.expected, Finished: d.finished, PassReason: d.passReason}
}

func (d *LocalDomain) Close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return
	}
	d.ordered.close()
	d.closed = true
	d.disableLocked(LocalDomainClosed)
	if d.bitmap.filter != nil {
		d.bitmap.filter.Free()
		d.bitmap.filter = nil
	}
	d.freeLocked()
}
