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

package runtimefilter

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// At most one additional allocation per query, independent of the ordinary
// domain cap. The Bloom remains available even after a successful fill.
const orderedBitmapCap uint64 = 80 << 20

type OrderedBitmapPlan struct {
	Score                    float64
	base, span, size, charge uint64
	rowLimit                 float64
}

// OrderedBitmapCost estimates nanoseconds saved on dense ordered blocks.
// Use the full build input, even when the Bloom was sized for fewer keys.
// At ten workers, distinct probes of a 32 MiB Bloom saved over 10 ns/key
// in replay and 9 ns/key of scan work in SQL. The accompanying parallel
// fill cost under 5 ns/key in SQL. Price both at 8 ns to allow for variation.
// Repeated probes saved less and sparse builds cost up to 15 ns/key.
func (d *LocalDomain) OrderedBitmapCost(lo, hi int64, rows, buildRows float64, unique bool) OrderedBitmapPlan {
	if d.typ != types.T_int64 || d.bitmap.planned || d.maxSources < 2 || d.bitmap.workers < 2 ||
		buildRows <= 0 || math.IsInf(buildRows, 0) || math.IsNaN(buildRows) ||
		lo < 0 || hi <= lo || hi >= 1<<53 || rows <= 0 || math.IsInf(rows, 0) || math.IsNaN(rows) {
		return OrderedBitmapPlan{}
	}
	span := uint64(hi-lo) + 1
	size, ok := docfilter.CbitmapBytes(span)
	if !ok || size > orderedBitmapCap {
		return OrderedBitmapPlan{}
	}
	backing, err := malloc.BackingSize(malloc.GetDefault(nil), size)
	metadata := 4096 + uint64(d.bitmap.workers)*64 // view, ownership and worker snapshots
	if err != nil || metadata > orderedBitmapCap || backing > orderedBitmapCap-metadata {
		return OrderedBitmapPlan{}
	}
	charge := backing + metadata
	saving, insert := 1.0, 15.0
	if b, ok := bloomfilter.BlockedFilterBytes(d.filterKeys); unique && ok && b == 32<<20 {
		saving, insert = 8, 8
	}
	net := rows*saving/float64(min(10, d.bitmap.workers)) - 0.22*float64(charge)
	cost := insert / float64(min(10, d.maxSources))
	if net <= cost*math.Ceil(buildRows) || math.IsInf(net, 0) {
		return OrderedBitmapPlan{}
	}
	return OrderedBitmapPlan{Score: net - cost*math.Ceil(buildRows), base: uint64(lo), span: span, size: size, charge: charge, rowLimit: net / cost}
}

type orderedBitmap struct {
	OrderedBitmapPlan
	attempted   bool
	generation  *process.ExecutionResourceGeneration
	reservation *process.OptionalMemoryReservation
	dealloc     malloc.Deallocator
	filter      *docfilter.CbitmapFilter
	failed      atomic.Bool
	ready       bool
	start, end  time.Time
	wait        time.Duration
	fill        atomic.Int64
}

// PlanOrderedBitmap is called once on the winning domain before execution.
func (d *LocalDomain) PlanOrderedBitmap(plan OrderedBitmapPlan) {
	if plan.Score > 0 {
		d.ordered = &orderedBitmap{OrderedBitmapPlan: plan}
	}
}

// PrepareOrderedBitmap runs before any pipeline starts, never in Begin.
// The execution budget protects recovery capacity. Keep room for ordinary
// domains that have not yet requested their memory.
func (d *LocalDomain) PrepareOrderedBitmap(proc *process.Process) error {
	o := d.ordered
	if o == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if o.attempted || d.pass || d.closed || d.expected != 0 {
		return nil
	}
	o.attempted = true
	// Leave ordinary admission and Bloom allocation on the first operator.
	// Even a refusal would otherwise serialize a full Bloom clear at startup.
	g, err := proc.GetExecutionResourceBudget()
	if err != nil || d.generation != nil && d.generation != g {
		return err
	}
	// Leave room for all ordinary domains and for the next physical
	// sample to see this native payload without MPool backing credit.
	r, err := g.ReserveOptionalMemory(o.charge, LocalDomainQueryCap+o.charge)
	if err != nil {
		if ClassifyOptionalFallback(err) == OptionalFallbackBudgetAdmission {
			return nil
		}
		return err
	}
	if r == nil {
		return nil
	}
	o.start = time.Now()
	buf, free, err := malloc.GetDefault(nil).Allocate(o.size, malloc.NoClear)
	if err != nil || uint64(len(buf)) < o.size {
		if free != nil {
			free.Deallocate()
		}
		r.Release()
		return nil
	}
	f, err := docfilter.NewCbitmapFilterIn(buf, o.base, o.span)
	if err != nil {
		free.Deallocate()
		r.Release()
		return err
	}
	o.filter, o.reservation, o.dealloc, o.generation = f, r, free, g
	o.end = time.Now()
	return nil
}

func (o *orderedBitmap) close() {
	if o != nil && o.filter != nil {
		o.filter.Free()
		o.dealloc.Deallocate()
		o.reservation.Release()
		o.filter, o.dealloc, o.reservation, o.generation = nil, nil, nil, nil
	}
}

// The ordinary filter gets every batch. Under the domain read lock, a
// single unsupported batch or missed bound permanently invalidates only
// the second representation. Writers can still be inside AddInt64Atomic.
func (o *orderedBitmap) add(v *vector.Vector, total int64) {
	if o.filter == nil {
		return
	}
	start := time.Now()
	if float64(total) >= o.rowLimit || !o.filter.AddInt64Atomic(v) {
		o.failed.Store(true)
	}
	o.fill.Add(time.Since(start).Nanoseconds())
}

type OrderedBitmapStats struct {
	Charge            uint64
	Clear, Wait, Fill time.Duration
	Ready             bool
}

// SortedBlockHint lets early membership use the same block order information
// as the vector returned on an ordinary read. The hint is private to a probe.
func (p *LocalDomainProbe) SortedBlockHint() *bool {
	if p == nil || p.ordered == nil {
		return nil
	}
	return &p.sortedBlock
}

// testOrdered tests only a dense run of the leading sort key. The
// endpoints decide locality, never membership. Each key is range checked.
func (p *LocalDomainProbe) testOrdered(v *vector.Vector, mask []uint8) bool {
	n := v.Length()
	if n < 1024 || v.GetType().Oid != types.T_int64 || v.IsConst() || v.IsDict() || v.HasNull() {
		return false
	}
	data := v.GetData()
	if n > len(data)/8 {
		return false
	}
	// Bias the signed endpoints so a run crossing zero has an unsigned,
	// non-wrapping distance even at the extremes of int64.
	keys := types.DecodeSlice[uint64](data)[:n]
	lo, hi := keys[0]^(1<<63), keys[n-1]^(1<<63)
	if hi < lo || hi-lo > 8*uint64(n) || !p.ordered.TestFixedVectorInto(v, mask) {
		return false
	}
	p.rows += int64(len(keys))
	return true
}
