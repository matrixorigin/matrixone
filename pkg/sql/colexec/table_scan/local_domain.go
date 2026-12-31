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

package table_scan

import (
	"context"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type localDomainSourceState struct {
	producer *runtimefilter.LocalDomainSource
	column   int
	rows     int64
	elapsed  time.Duration
}

type localDomainProbeState struct {
	domain *runtimefilter.LocalDomain
	// unless is the domain preferred for this target: this probe stands by
	// while that one filters (see localDomainStandby).
	unless   *runtimefilter.LocalDomain
	bloom    *bloomfilter.BlockedFilter
	probe    *runtimefilter.LocalDomainProbe
	column   int
	mask     []uint8
	tested   int64
	rejected int64
	bypassed int64
	pass     bool
	ndv      float64
	reason   runtimefilter.LocalDomainPassReason
	snapshot runtimefilter.LocalDomainSnapshot
	// Rows for which the exact predicate ran before the key test.
	exactFirst int64
}

func (tableScan *TableScan) localDomainColumn(name string) int {
	index := -1
	for i, attr := range tableScan.Attrs {
		if strings.EqualFold(attr, name) {
			if index >= 0 {
				return -1
			}
			index = i
		}
	}
	return index
}

func (tableScan *TableScan) prepareLocalDomains(proc *process.Process) error {
	tableScan.ctr.domainsReady, tableScan.ctr.domainEmpty = false, false
	for _, binding := range tableScan.LocalDomainBuilds {
		column := tableScan.localDomainColumn(binding.Column)
		if column < 0 || column >= len(tableScan.Types) || tableScan.Types[column].Id != int32(binding.Domain.KeyType()) {
			binding.Domain.Disable()
			continue
		}
		producer, err := binding.Domain.Begin(proc, int(tableScan.ParallelID), max(1, int(tableScan.GetMaxParallel())))
		if err != nil {
			return err
		}
		if !binding.Domain.Enabled() {
			tableScan.recordLocalDomainSnapshot(binding.Domain.Snapshot(), 0)
			producer.Complete(true)
			continue
		}
		tableScan.ctr.domainSources = append(tableScan.ctr.domainSources, localDomainSourceState{producer: producer, column: column})
	}
	for _, binding := range tableScan.LocalDomainProbes {
		if binding.ProbeNDV <= 1 || math.IsNaN(binding.ProbeNDV) || math.IsInf(binding.ProbeNDV, 0) {
			if tableScan.ParallelID == 0 {
				tableScan.OpAnalyzer.GetOpStats().AddExtraStat("RuntimeDomainInvalidProbeNDV", 1)
			}
			continue
		}
		column := tableScan.localDomainColumn(binding.Column)
		if column < 0 || column >= len(tableScan.Types) || tableScan.Types[column].Id != int32(binding.Domain.KeyType()) {
			binding.Domain.Disable()
			continue
		}
		if err := binding.Domain.PrepareProbe(proc); err != nil {
			return err
		}
		if !binding.Domain.Enabled() {
			// A replaced domain was never meant to filter this target.
			if snapshot := binding.Domain.Snapshot(); snapshot.PassReason != runtimefilter.LocalDomainReplaced {
				tableScan.recordLocalDomainSnapshot(snapshot, binding.ProbeNDV)
			}
			continue
		}
		tableScan.ctr.domainProbes = append(tableScan.ctr.domainProbes, localDomainProbeState{
			domain: binding.Domain, unless: binding.Unless, column: column, ndv: binding.ProbeNDV,
			mask: make([]uint8, runtimefilter.LocalDomainBatchRows),
		})
	}
	if len(tableScan.ctr.domainProbes) > 0 {
		tableScan.ctr.domainRows = make([]int64, 0, runtimefilter.LocalDomainBatchRows)
	}
	return nil
}

func (tableScan *TableScan) waitLocalDomains(proc *process.Process) error {
	if tableScan.ctr.domainsReady {
		return nil
	}
	probes := tableScan.ctr.domainProbes
	wait := func(p *localDomainProbeState) error {
		var empty bool
		var err error
		start := time.Now()
		p.bloom, empty, err = p.domain.Wait(proc.Ctx)
		tableScan.OpAnalyzer.WaitStop(start)
		if err != nil {
			return err
		}
		p.snapshot = p.domain.Snapshot()
		p.reason = p.snapshot.PassReason
		if p.bloom != nil && !p.domain.ProbeEligible(p.ndv) {
			p.bloom, empty = nil, false
			p.reason = runtimefilter.LocalDomainUnprofitable
		}
		tableScan.ctr.domainEmpty = tableScan.ctr.domainEmpty || empty
		p.pass = p.bloom == nil
		if !p.pass {
			p.probe = p.domain.NewProbe(p.bloom)
		}
		return nil
	}
	// A fallback waits too, as it would without the preferred domain: the
	// scan may need its filter at any batch.
	for i := range probes {
		if err := wait(&probes[i]); err != nil {
			return err
		}
	}
	for i := range probes {
		tableScan.localDomainStandby(&probes[i])
	}
	tableScan.ctr.domainsReady = true
	return nil
}

// localDomainStandby reports whether p is a fallback that stays out of the
// scan because the domain preferred for its target is filtering. It takes over
// once that domain has no filter for the target or stops applying it: refused
// its memory, PASS once its source was read, or switched off for rejecting too
// few rows. The two key sets are not known to contain one another, so the
// fallback may still reject rows the preferred filter passed.
func (tableScan *TableScan) localDomainStandby(p *localDomainProbeState) bool {
	if p.unless == nil {
		return false
	}
	for i := range tableScan.ctr.domainProbes {
		o := &tableScan.ctr.domainProbes[i]
		if o.domain == p.unless && o.column == p.column && o.unless == nil && !o.pass {
			return true
		}
	}
	p.unless = nil
	return false
}

func (tableScan *TableScan) applyLocalDomains(proc *process.Process) error {
	bat := tableScan.ctr.buf
	for i := range tableScan.ctr.domainSources {
		s := &tableScan.ctr.domainSources[i]
		start := time.Now()
		if err := s.producer.AddVector(proc.Ctx, bat.Vecs[s.column], bat.RowCount()); err != nil {
			return err
		}
		s.elapsed += time.Since(start)
		s.rows += int64(bat.RowCount())
	}
	if tableScan.ctr.membershipApplied {
		return nil
	}
	rows, all, err := tableScan.selectLocalDomains(proc, bat)
	tableScan.retireReaderMembership(proc)
	if err != nil || all {
		return err
	}
	if len(rows) == bat.RowCount() {
		return nil
	}
	return shrinkPopulatedVecs(bat, rows, tableScan.mp(proc))
}

// selectLocalDomains returns a borrowed mapping without mutating payload. The
// reader consumes it before invoking another predicate callback.
func (tableScan *TableScan) selectLocalDomains(proc *process.Process, bat *batch.Batch) ([]int64, bool, error) {
	var combined []uint8
	var first *localDomainProbeState
	for i := range tableScan.ctr.domainProbes {
		p := &tableScan.ctr.domainProbes[i]
		if tableScan.localDomainStandby(p) {
			continue
		}
		if p.pass || bat.RowCount() > len(p.mask) {
			p.bypassed += int64(bat.RowCount())
			continue
		}
		if first != nil {
			// A second active domain needs the first domain's own count
			// before AND changes its mask. With one domain, count and collect
			// selected rows together in the final pass instead.
			rejected := int64(0)
			for _, keep := range combined {
				if keep == 0 {
					rejected++
				}
			}
			first.recordRejections(rejected)
			first = nil
		}
		vec := bat.Vecs[p.column]
		matched := false
		if vec.GetType().Oid == p.domain.KeyType() && ((!vec.IsConst() && vec.Length() == bat.RowCount()) || vec.IsConst() && vec.Length() > 0) {
			read := int64(0)
			if p.probe.WantsRowsRead() {
				read = tableScan.OpAnalyzer.GetOpStats().InputRows
			}
			switch p.probe.Test(proc.Ctx, vec, p.mask, read, tableScan.OpAnalyzer) {
			case runtimefilter.LocalDomainTested:
				matched = true
			case runtimefilter.LocalDomainStopped:
				if err := context.Cause(proc.Ctx); err != nil {
					return nil, false, err
				}
				return nil, false, moerr.NewInternalErrorNoCtx("a join key filter was left incomplete")
			}
		}
		if !matched {
			p.pass = true
			p.bypassed += int64(bat.RowCount())
			continue
		}
		mask := p.mask[:bat.RowCount()]
		if vec.IsConst() && vec.Length() != bat.RowCount() && len(mask) > 0 {
			value := mask[0]
			for row := range mask {
				mask[row] = value
			}
		}
		p.tested += int64(len(mask))
		// The filter already clears NULLs (including const NULL) and
		// broadcasts a constant over its declared logical vector length.
		if combined == nil {
			combined, first = mask, p
		} else {
			rejected := int64(0)
			for row, keep := range mask {
				if keep == 0 {
					rejected++
				}
				combined[row] &= keep
			}
			p.recordRejections(rejected)
		}
	}
	if combined == nil {
		return nil, true, nil
	}
	tableScan.ctr.domainRows = appendNonZeroRows(tableScan.ctr.domainRows[:0], combined)
	if first != nil {
		first.recordRejections(int64(len(combined) - len(tableScan.ctr.domainRows)))
	}
	return tableScan.ctr.domainRows, len(tableScan.ctr.domainRows) == bat.RowCount(), nil
}

// appendNonZeroRows appends to rows the index of every non-zero entry of mask.
// A per-row branch on the mask mispredicts whenever the filter's verdicts look
// random, so the mask is read eight rows at a time: a word that keeps nothing
// is skipped, and any other word turns into an 8-bit set whose kept row
// offsets come from a table. All eight slots are written unconditionally and
// the output advances by the number of kept rows.
func appendNonZeroRows(rows []int64, mask []uint8) []int64 {
	base := len(rows)
	rows = slices.Grow(rows, len(mask))[:base+len(mask)]
	out := rows[base:]
	n, i := 0, 0
	for ; i+8 <= len(mask); i += 8 {
		w := binary.LittleEndian.Uint64(mask[i : i+8])
		if w == 0 {
			continue
		}
		set := nonZeroByteSet(w)
		offsets := &nonZeroRowOffsets[set]
		// n <= i, so the word's at most eight outputs fit in out[n:n+8].
		o := (*[8]int64)(out[n : n+8])
		row := int64(i)
		o[0] = row + int64(offsets[0])
		o[1] = row + int64(offsets[1])
		o[2] = row + int64(offsets[2])
		o[3] = row + int64(offsets[3])
		o[4] = row + int64(offsets[4])
		o[5] = row + int64(offsets[5])
		o[6] = row + int64(offsets[6])
		o[7] = row + int64(offsets[7])
		n += bits.OnesCount8(set)
	}
	for ; i < len(mask); i++ {
		out[n] = int64(i)
		if mask[i] != 0 {
			n++
		}
	}
	return rows[:base+n]
}

// nonZeroByteSet returns a set whose bit j is 1 when byte j of w (little
// endian) is non-zero.
func nonZeroByteSet(w uint64) uint8 {
	const low7, high = 0x7f7f7f7f7f7f7f7f, 0x8080808080808080
	// The top bit of each byte is set iff the byte is non-zero.
	t := (((w & low7) + low7) | w) & high
	// Gather the eight top bits into one byte, byte j to bit j.
	return uint8(((t >> 7) * 0x0102040810204080) >> 56)
}

// nonZeroRowOffsets[set] lists the positions of set's 1 bits in increasing
// order; the unused tail repeats the last position (any value in 0..7 works).
var nonZeroRowOffsets = func() (t [256][8]uint8) {
	for set := range t {
		k := 0
		for j := range 8 {
			if set&(1<<j) != 0 {
				t[set][k] = uint8(j)
				k++
			}
		}
	}
	return t
}()

func (p *localDomainProbeState) recordRejections(rejected int64) {
	p.rejected += rejected
	if p.tested >= runtimefilter.LocalDomainBatchRows && p.rejected*10 < p.tested {
		p.pass = true
	}
}

// prepareReaderMembership lets the reader test the join keys before it copies
// the other columns. A scan without filters has no reader request of its own;
// it gets one here for as long as a domain is live, and retireReaderMembership
// removes it. A scan that reads nothing but tested keys keeps the plain read.
func (tableScan *TableScan) prepareReaderMembership(proc *process.Process) {
	request := tableScan.ctr.readerFilter
	if len(tableScan.ctr.domainProbes) == 0 || tableScan.ctr.padCharToFullLength {
		return
	}
	unfiltered := request == nil && len(tableScan.ctr.allFilterExecutors) == 0
	if unfiltered {
		if len(tableScan.Attrs) != len(tableScan.Types) {
			return
		}
	} else if request == nil || request.Select == nil || len(tableScan.ctr.allFilterExecutors) == 0 {
		return
	}
	needed := make([]bool, len(tableScan.Types))
	for _, exprs := range [][]*plan.Expr{tableScan.RuntimeFilterExprs, tableScan.FilterExprs} {
		for _, expr := range exprs {
			if !CollectFilterColumnPositions(expr, needed) {
				return
			}
		}
	}
	predicateColumns := make([]int, 0, len(tableScan.Types))
	for column, used := range needed {
		if used {
			predicateColumns = append(predicateColumns, column)
		}
	}
	var membershipColumns []int
	for _, probe := range tableScan.ctr.domainProbes {
		if !probe.pass {
			membershipColumns = append(membershipColumns, probe.column)
			needed[probe.column] = true
		}
	}
	if len(membershipColumns) == 0 || (!unfiltered && len(predicateColumns) == 0) {
		return
	}
	if unfiltered && !slices.Contains(needed, false) {
		// Every column is a tested key, so there is no copy to save, and
		// gathering the kept keys costs more than copying the whole column.
		return
	}
	if unfiltered {
		tableScan.ctr.readerFilter = tableScan.newReaderFilter(proc, tableScan.mp(proc), nil)
		tableScan.setReaderSelect(proc)
		tableScan.ctr.domainOnlyReader = true
		request = tableScan.ctr.readerFilter
	}
	slices.Sort(membershipColumns)
	request.Membership = &engine.ReaderMembershipFilter{
		Columns: slices.Compact(membershipColumns), PredicateColumns: predicateColumns,
		// Runtime predicates are installed before Prepare; validate the actual
		// executable chain here rather than relying on earlier logical filters.
		PredicatesTotal: plan2.LocalDomainPredicatesAreTotal(tableScan.FilterExprs) && plan2.LocalDomainPredicatesAreTotal(tableScan.RuntimeFilterExprs),
	}
	if len(tableScan.ctr.domainProbes) == 1 {
		request.Membership.SortedBlock = tableScan.ctr.domainProbes[0].probe.SortedBlockHint()
	}
	if request.Membership.PredicatesTotal && request.Exact != nil {
		// Keep the exact program for its mask, without copying payload for
		// rows the domain will reject. Retirement restores the ordinary read.
		tableScan.ctr.parkedExact, request.Exact = request.Exact, nil
		if len(predicateColumns) == 1 && types.T(tableScan.Types[predicateColumns[0]].Id).IsFixedLen() &&
			len(tableScan.ctr.domainProbes) == 1 {
			tableScan.preparePredicateFirst(request.Membership)
		}
	}
	tableScan.ctr.earlyColumns = tableScan.ctr.earlyColumns[:0]
	tableScan.ctr.lateColumns = tableScan.ctr.lateColumns[:0]
	for column := range needed {
		// A scan without filters reads every column anyway, so one lookup
		// fetches them all. Its other columns still count as late: only the
		// kept rows are copied.
		if needed[column] || unfiltered {
			tableScan.ctr.earlyColumns = append(tableScan.ctr.earlyColumns, column)
		}
		if !needed[column] {
			tableScan.ctr.lateColumns = append(tableScan.ctr.lateColumns, column)
		}
	}
	// Membership changes publication policy; refresh the cached projection proof.
	tableScan.ctr.columnUsesReady = false
	request.Membership.Select = func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
		if request.Exact != nil || !tableScan.ctr.filterReadMetrics {
			tableScan.recordFilterInput(bat, loaded)
		} else {
			tableScan.recordMembershipKeyInput(bat, loaded, request.Membership.PredicateColumns)
		}
		rows, all, err := tableScan.selectLocalDomains(proc, bat)
		if err != nil {
			return engine.ReaderFilterResult{}, err
		}
		tableScan.ctr.membershipApplied = true
		request.Membership.InputRows += int64(bat.RowCount())
		if all {
			request.Membership.OutputRows += int64(bat.RowCount())
		} else {
			request.Membership.OutputRows += int64(len(rows))
		}
		return engine.ReaderFilterResult{Sels: rows, All: all}, nil
	}
}

// A sparse mask saves enough probes to pay for decoding its row list and
// gathering the surviving keys. On a broad block, keep testing membership
// first for a few blocks before sampling again in case the distribution
// changes. The counter belongs to this worker's prepared request.
func (tableScan *TableScan) preparePredicateFirst(member *engine.ReaderMembershipFilter) {
	probe := &tableScan.ctr.domainProbes[0]
	cooldown := 0
	member.SelectBoth = func(bat *batch.Batch, early []int) ([]int64, int, bool) {
		n := bat.RowCount()
		// While a bitmap is possible the full probe owns the trial
		// counts and any wait for its fill.
		if n < 1024 || n > len(probe.mask) || probe.pass || probe.probe.WantsRowsRead() {
			return nil, 0, false
		}
		if cooldown != 0 {
			cooldown--
			return nil, 0, false
		}
		keys := bat.Vecs[probe.column]
		if keys.GetType().Oid != probe.domain.KeyType() || keys.IsConst() || keys.IsDict() {
			return nil, 0, false
		}
		kept, count, ok := tableScan.ctr.parkedExact.SelectRows(bat.Vecs, n)
		if !ok || !probe.probe.PreferSelected(keys, count) {
			cooldown = 15
			return nil, 0, false
		}
		rows := bitmap.AppendRows(kept, tableScan.ctr.domainRows[:0])
		if !probe.probe.TestSelected(keys, rows, probe.mask) {
			return nil, 0, false
		}
		out := rows[:0]
		for i, keep := range probe.mask[:count] {
			if keep != 0 {
				out = append(out, rows[i])
			}
		}
		tableScan.recordFilterInput(bat, early)
		tableScan.ctr.filterLateMaterialized = len(early) < len(tableScan.Types)
		tableScan.ctr.membershipApplied = true
		member.InputRows += int64(count)
		member.OutputRows += int64(len(out))
		probe.exactFirst += int64(n)
		probe.tested += int64(count)
		probe.recordRejections(int64(count - len(out)))
		return out, count, true
	}
}

// A scan without filters tests its domain in the reader only while the domain
// keeps few enough rows. Testing first saves the whole copy of every untested
// column, but the key test costs more there than on the copied batch, and the
// kept rows are gathered value by value. Each untested column therefore raises
// the share of rows the domain may keep. A varlen column, whose copy is the
// dearest, allows the largest share at once.
const (
	domainOnlyReaderMaxKeep       = 0.25
	domainOnlyReaderKeepPerColumn = 0.05
)

// domainOnlyMaxKeep returns the largest share of rows the domain of a scan
// without filters may keep. Its late columns are the untested ones.
func (tableScan *TableScan) domainOnlyMaxKeep() float64 {
	for _, column := range tableScan.ctr.lateColumns {
		if types.T(tableScan.Types[column].Id).FixedLength() < 0 {
			return domainOnlyReaderMaxKeep
		}
	}
	return min(domainOnlyReaderMaxKeep, domainOnlyReaderKeepPerColumn*float64(len(tableScan.ctr.lateColumns)))
}

// domainOnlyReadKeepsTooMany reports whether the reader request of a scan
// without filters does not pay. The scan then reads plainly and applies its
// domains to the batch.
func (tableScan *TableScan) domainOnlyReadKeepsTooMany() bool {
	if !tableScan.ctr.domainOnlyReader {
		return false
	}
	member := tableScan.ctr.readerFilter.Membership
	return member.InputRows > 0 &&
		float64(member.OutputRows) > tableScan.domainOnlyMaxKeep()*float64(member.InputRows)
}

// retireReaderMembership runs after ReadWithFilter, including empty results.
// No reader callback or borrowed map is live at this boundary.
func (tableScan *TableScan) retireReaderMembership(proc *process.Process) {
	request := tableScan.ctr.readerFilter
	if request == nil || request.Membership == nil {
		return
	}
	bypass := request.Membership.Bypass
	active := false
	for i := range tableScan.ctr.domainProbes {
		if bypass && !tableScan.ctr.domainOnlyReader {
			tableScan.ctr.domainProbes[i].pass = true
		}
		active = active || !tableScan.ctr.domainProbes[i].pass
	}
	if active && !bypass && !tableScan.domainOnlyReadKeepsTooMany() {
		return
	}
	tableScan.recordReaderMembershipStats()
	if bypass && tableScan.OpAnalyzer != nil {
		tableScan.OpAnalyzer.GetOpStats().AddExtraStat("RuntimeDomainReaderCapacityFallback", 1)
	}
	request.FreeMembership(proc.Mp())
	request.Membership = nil
	if tableScan.ctr.parkedExact != nil {
		request.Exact, tableScan.ctr.parkedExact = tableScan.ctr.parkedExact, nil
	}
	tableScan.ctr.columnUsesReady = false
	tableScan.configureLateMaterialization()
	if tableScan.ctr.domainOnlyReader {
		// Go back to the plain read. The request holds no cache pins, since
		// every column it reads is owned.
		tableScan.endDomainOnlyReader()
		if bypass {
			// The last block was read plainly too; its domains are still to
			// be applied.
			tableScan.ctr.membershipApplied = false
		}
		return
	}
	if len(tableScan.ctr.earlyColumns) == 0 {
		for column := range tableScan.Types {
			tableScan.ctr.earlyColumns = append(tableScan.ctr.earlyColumns, column)
		}
	}
}

// endDomainOnlyReader drops the request of a scan without filters. The output
// batch keeps the rows gathered from the last block until the next read.
func (tableScan *TableScan) endDomainOnlyReader() {
	if tableScan.ctr.domainOnlyReader {
		tableScan.ctr.readerFilter, tableScan.ctr.domainOnlyReader = nil, false
		tableScan.ctr.freeGathered = true
	}
}

// cleanOutput empties the output batch for the next read. The first plain read
// after a domain-only one starts without the gathered rows' memory, which a
// plain read would not have kept.
func (tableScan *TableScan) cleanOutput(proc *process.Process) {
	if tableScan.ctr.freeGathered {
		tableScan.ctr.freeGathered = false
		tableScan.ctr.buf.FreeColumns(tableScan.mp(proc))
	}
	tableScan.ctr.buf.CleanOnlyData()
}

func (tableScan *TableScan) recordReaderMembershipStats() {
	request := tableScan.ctr.readerFilter
	if request == nil || request.Membership == nil || request.Membership.InputRows == 0 {
		return
	}
	if tableScan.OpAnalyzer != nil {
		stats := tableScan.OpAnalyzer.GetOpStats()
		stats.AddExtraStat("RuntimeDomainReaderInputRows", request.Membership.InputRows)
		stats.AddExtraStat("RuntimeDomainReaderSurvivingRows", request.Membership.OutputRows)
	}
	request.Membership.InputRows, request.Membership.OutputRows = 0, 0
}

func (tableScan *TableScan) releaseLocalDomains() {
	tableScan.recordReaderMembershipStats()
	for _, source := range tableScan.ctr.domainSources {
		source.producer.Complete(true)
		if tableScan.OpAnalyzer != nil {
			stats := tableScan.OpAnalyzer.GetOpStats()
			stats.AddExtraStat("RuntimeDomainBuildRows", source.rows)
			stats.AddExtraStat("RuntimeDomainBuildElapsedNs", int64(source.elapsed))
		}
	}
	for _, probe := range tableScan.ctr.domainProbes {
		// A fallback that never took over did not filter this scan.
		if tableScan.OpAnalyzer != nil && probe.unless == nil {
			tableScan.recordLocalDomainSnapshot(probe.snapshot, probe.ndv)
			stats := tableScan.OpAnalyzer.GetOpStats()
			if tableScan.ParallelID == 0 && probe.reason == runtimefilter.LocalDomainUnprofitable {
				stats.AddExtraStat("RuntimeDomainProbeUnprofitable", 1)
			}
			if probe.exactFirst != 0 {
				stats.AddExtraStat("RuntimeDomainPredicateFirstRows", probe.exactFirst)
			}
			stats.AddExtraStat("RuntimeDomainTestedRows", probe.tested)
			stats.AddExtraStat("RuntimeDomainRejectedRows", probe.rejected)
			stats.AddExtraStat("RuntimeDomainBypassedRows", probe.bypassed)
			if probe.probe != nil {
				s := probe.probe.Stats()
				if s.Rows != 0 {
					stats.AddExtraStat("RuntimeDomainBitmapRows", s.Rows)
				}
				if s.Decided != 0 {
					stats.AddExtraStat("RuntimeDomainBitmapDecided", s.Decided)
					stats.AddExtraStat("RuntimeDomainBitmapReadyBatch", s.ReadyBatch)
					stats.AddExtraStat("RuntimeDomainBitmapBytes", s.Bytes)
					stats.AddExtraStat("RuntimeDomainBitmapFillNs", int64(s.Time))
					stats.AddExtraStat("RuntimeDomainBitmapDeclined", int64(s.Reason))
				}
			}
		}
	}
	tableScan.ctr.domainSources, tableScan.ctr.domainProbes, tableScan.ctr.domainRows = nil, nil, nil
	tableScan.LocalDomainBuilds, tableScan.LocalDomainProbes = nil, nil
	tableScan.ctr.domainsReady, tableScan.ctr.domainEmpty = false, false
}

func (tableScan *TableScan) recordLocalDomainSnapshot(snapshot runtimefilter.LocalDomainSnapshot, ndv float64) {
	if tableScan.ParallelID != 0 || tableScan.OpAnalyzer == nil {
		return
	}
	stats := tableScan.OpAnalyzer.GetOpStats()
	stats.AddExtraStat("RuntimeDomainEstimatedBuildRows", snapshot.EstimatedRows)
	stats.AddExtraStat("RuntimeDomainObservedBuildKeys", snapshot.ObservedRows)
	stats.AddExtraStat("RuntimeDomainFilterBytes", int64(snapshot.FilterBytes))
	stats.AddExtraStat("RuntimeDomainPeakReservedBytes", int64(snapshot.PeakBytes))
	stats.AddExtraStat("RuntimeDomainExpectedSources", int64(snapshot.Expected))
	stats.AddExtraStat("RuntimeDomainFinishedSources", int64(snapshot.Finished))
	if o := snapshot.Ordered; o != nil {
		if o.Charge == 0 {
			stats.AddExtraStat("RuntimeDomainOrderedRefused", 1)
		} else {
			stats.AddExtraStat("RuntimeDomainOrderedBytes", int64(o.Charge))
			stats.AddExtraStat("RuntimeDomainOrderedClearNs", int64(o.Clear))
			stats.AddExtraStat("RuntimeDomainOrderedFillNs", int64(o.Fill))
			stats.AddExtraStat("RuntimeDomainOrderedWaitNs", int64(o.Wait))
			// ExtraStats omits zero values. Report a positive confirmation too.
			if o.Wait == 0 {
				stats.AddExtraStat("RuntimeDomainOrderedNoWait", 1)
			}
			if o.Ready {
				stats.AddExtraStat("RuntimeDomainOrderedReady", 1)
			}
		}
	}
	stats.AddExtraStat("RuntimeDomainPassReason", int64(snapshot.PassReason))
	if ndv > 0 {
		value := int64(math.MaxInt64)
		if ndv < float64(math.MaxInt64) {
			value = int64(ndv)
		}
		stats.AddExtraStat("RuntimeDomainProbeNDV", value)
	}
}
