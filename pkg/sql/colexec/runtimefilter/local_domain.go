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
)

type LocalDomainSnapshot struct {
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
	mu            sync.Mutex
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
	reservation *process.ExecutionTransientMemoryReservation
	bloom       *bloomfilter.BlockedFilter
	pass        bool
	passReason  LocalDomainPassReason
	sealed      bool
	closed      bool
	err         error
	nonempty    bool
	buildRows   int64
	buildTime   time.Duration
	done        chan struct{}
}

// LocalDomainBinding is immutable compile-owned routing metadata. It contains no
// borrowed vector or payload and must never be serialized to another CN.
type LocalDomainBinding struct {
	Domain   *LocalDomain
	Column   string
	ProbeNDV float64
}

type LocalDomainSource struct {
	owner    *LocalDomain
	complete bool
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
	if peak > LocalDomainQueryCap {
		return nil, 0
	}
	return &LocalDomain{typ: typ, peak: peak, estimatedRows: rows, filterKeys: filterKeys, maxProbeNDV: maxProbeNDV, maxSources: sources,
		maxPass: ScanDomainMaxPass, done: make(chan struct{})}, peak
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

func (d *LocalDomain) prepare(proc *process.Process) error {
	g, err := proc.GetExecutionResourceBudget()
	if err != nil {
		d.mu.Lock()
		d.err = err
		d.disableLocked(LocalDomainPartial)
		d.mu.Unlock()
		return err
	}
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
	d.generation, d.board = g, proc.GetMessageBoard()
	d.reservation, err = g.ReserveTransientMemory(d.peak)
	if err != nil {
		if ClassifyOptionalFallback(err) != OptionalFallbackBudgetAdmission {
			d.err = err
			d.disableLocked(LocalDomainPartial)
			return err
		}
		d.disableLocked(LocalDomainBudgetRefused)
		return nil
	}
	var ok bool
	d.bloom, ok = bloomfilter.NewBlockedFilter(d.filterKeys)
	if !ok {
		d.disableLocked(LocalDomainAllocationRefused)
	}
	return nil
}

func (d *LocalDomain) PrepareProbe(proc *process.Process) error { return d.prepare(proc) }

func (d *LocalDomain) KeyType() types.T { return d.typ }

func (d *LocalDomain) Enabled() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.pass && !d.closed && d.err == nil
}

func (d *LocalDomain) Begin(proc *process.Process, id, count int) (*LocalDomainSource, error) {
	if err := d.prepare(proc); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || count <= 0 || count > d.maxSources || id < 0 || id >= count {
		return nil, moerr.NewInvalidStateNoCtx("invalid local domain source identity")
	}
	if d.expected == 0 {
		d.expected = count
		d.sources = make([]*LocalDomainSource, count)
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
	d.mu.Lock()
	defer d.mu.Unlock()
	if p.complete || d.closed {
		return moerr.NewInvalidStateNoCtx("local domain source is complete")
	}
	if d.pass {
		return nil
	}
	if vec == nil || vec.GetType().Oid != d.typ || rows < 0 || rows > LocalDomainBatchRows ||
		(!vec.IsConst() && vec.Length() != rows) || (vec.IsConst() && rows > 0 && vec.Length() == 0) {
		d.disableLocked(LocalDomainUnsupported)
		return nil
	}
	if rows == 0 || vec.IsConstNull() {
		return nil
	}
	keys := rows
	if !vec.IsConst() {
		keys -= vec.GetNulls().CountRange(0, uint64(rows))
	}
	d.buildRows += int64(keys)
	if float64(d.buildRows)/d.maxProbeNDV >= d.maxPass {
		// PASS needs no complete-domain proof. Stop optional work as soon
		// as every target is already unprofitable; normal query work continues.
		d.disableLocked(LocalDomainUnprofitable)
		return nil
	}
	start := time.Now()
	added := d.bloom.AddVector(vec)
	d.buildTime += time.Since(start)
	if !added {
		d.disableLocked(LocalDomainUnsupported)
		return nil
	}
	if keys > 0 {
		d.nonempty = true
	}
	return nil
}

func (p *LocalDomainSource) Complete(pass bool) {
	if p == nil {
		return
	}
	d := p.owner
	d.mu.Lock()
	defer d.mu.Unlock()
	if p.complete {
		return
	}
	p.complete = true
	d.finished++
	if pass {
		d.disableLocked(LocalDomainPartial)
	}
	if d.finished == d.expected && !d.sealed {
		// The filter was sized from the planner's estimate before any key
		// arrived; fit it to the keys added, so probes touch less memory.
		start := time.Now()
		d.bloom.Shrink(d.buildRows)
		// More keys than the filter was sized for leave it passing absent
		// keys too: the domain passes its keys plus that share of the rest.
		// It must still pass under maxPass, as AddVector requires of the
		// keys alone.
		keys := min(1, float64(d.buildRows)/d.maxProbeNDV)
		fpr := d.bloom.FalsePositiveRate()
		d.buildTime += time.Since(start)
		if keys+fpr*(1-keys) >= d.maxPass {
			d.disableLocked(LocalDomainUnprofitable)
			return
		}
		d.sealed = true
		close(d.done)
	}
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
	return d.bloom, !d.nonempty, nil
}

func (d *LocalDomain) Stats() (rows int64, buildTime time.Duration, bytes uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.buildRows, d.buildTime, d.peak
}

// ProbeEligible must only authorize use of completed immutable membership.
// Unknown cost hints and partial/PASS domains never authorize rejection.
func (d *LocalDomain) ProbeEligible(ndv float64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return ndv > 1 && !math.IsNaN(ndv) && !math.IsInf(ndv, 0) && !d.closed && !d.pass &&
		d.expected > 0 && d.finished == d.expected && float64(d.buildRows)/ndv < d.maxPass
}

func (d *LocalDomain) Snapshot() LocalDomainSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	bytes := uint64(0)
	if d.bloom != nil {
		bytes = d.bloom.Bytes()
	}
	return LocalDomainSnapshot{EstimatedRows: d.estimatedRows, ObservedRows: d.buildRows,
		FilterBytes: bytes, PeakBytes: d.peak, Expected: d.expected, Finished: d.finished, PassReason: d.passReason}
}

func (d *LocalDomain) Close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return
	}
	d.closed = true
	d.disableLocked(LocalDomainClosed)
	if d.bloom != nil {
		d.bloom.Free()
		d.bloom = nil
	}
	if d.reservation != nil {
		d.reservation.Release()
		d.reservation = nil
	}
}
