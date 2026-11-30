// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package group

import (
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
)

const witnessSlots = colexec.DefaultBatchSize

// Every occupied slot points to an already committed witness, not merely to
// pending input or an unsaved hash-table row. Eviction only loses pruning.
type membershipWitness struct {
	input               int
	keyState, flagState *vector.Vector
	compact             *batch.Batch
	observeSeed         uint32
	seedProof           uint64
	cooldown, delay     int
	seen, skipped       int
}

func (g *Group) prepareMembership() {
	if g.MembershipThreshold <= 0 || !g.NeedEval || g.DynamicGrouping || g.SortRollup ||
		len(g.GroupBy) != 2 || len(g.GroupByHashKey) != 0 ||
		(len(g.GroupingFlag) != 0 && (len(g.GroupingFlag) != len(g.GroupBy) || hasInactiveGroupingColumn(g.GroupingFlag))) ||
		g.MembershipKeyIndex < 0 || g.MembershipKeyIndex >= len(g.GroupBy) ||
		len(g.Aggs) != 1 || g.Aggs[0].GetAggID() != aggexec.AggIdOfCountStar {
		return
	}
	key := g.GroupBy[g.MembershipKeyIndex]
	if key.GetCol() == nil || types.T(key.Typ.Id) != types.T_int32 {
		return
	}
	for _, e := range g.GroupBy {
		ref := e.GetCol()
		if ref == nil || ref.RelPos != 0 || ref.ColPos < 0 || ref.ColPos > 1 ||
			(types.T(e.Typ.Id) != types.T_int32 && types.T(e.Typ.Id) != types.T_date) {
			return
		}
	}
	g.membership = &membershipWitness{input: int(key.GetCol().ColPos), observeSeed: 1}
}

func (g *Group) releaseMembership() {
	m := g.membership
	if m == nil {
		return
	}
	if m.keyState != nil {
		m.keyState.Free(g.ctr.mp)
	}
	if m.flagState != nil {
		m.flagState.Free(g.ctr.mp)
	}
	if m.compact != nil {
		m.compact.Clean(g.ctr.mp)
	}
	g.membership = nil
}

func (g *Group) activateMembership() bool {
	m := g.membership
	m.keyState = vector.NewOffHeapVecWithType(types.T_uint64.ToType())
	m.flagState = vector.NewOffHeapVecWithType(types.T_uint8.ToType())
	for _, v := range []*vector.Vector{m.keyState, m.flagState} {
		if err := v.SetAllocationAccount(g.ctr.groupByAllocation); err != nil {
			g.releaseMembership()
			return false
		}
		if err := v.PreExtend(witnessSlots, g.ctr.mp); err != nil {
			g.releaseMembership()
			return false
		}
		v.SetLength(witnessSlots)
	}
	clear(vector.MustFixedColNoTypeCheck[uint64](m.keyState))
	m.compact = batch.NewWithSize(2)
	return true
}

func witnessSlot(key uint64) uint32 {
	x := uint32(key)
	x ^= x >> 16
	x *= 0x7feb352d
	x ^= x >> 15
	x *= 0x846ca68b
	x ^= x >> 16
	return x & (witnessSlots - 1)
}

// A full x identity plus a validity bit; NULL never contributes a cache key.
func witnessKey(x int32) uint64 { return uint64(uint32(x)) | 1<<32 }

// This hook is solely on raw successful BatchFill, not capacity retries or
// spill reload/partial merges. Never release or overwrite the exact count.
func (g *Group) observeMembership(offset int, ids []uint64) {
	m := g.membership
	if m.cooldown > 0 || len(ids) == 0 {
		return
	}
	if len(g.ctr.aggList) != 1 || g.ctr.aggList[0].IsDistinct() {
		return
	}
	counter, ok := g.ctr.aggList[0].(interface{ CommittedStarCount(uint64) int64 })
	if !ok {
		return
	}
	v := g.ctr.groupByEvaluate.Vec[g.MembershipKeyIndex]
	if v.IsConst() || v.IsDictionary() || v.GetType().Oid != types.T_int32 {
		return
	}
	x := vector.MustFixedColNoTypeCheck[int32](v)
	if offset+len(ids) > len(x) {
		return
	}
	at := func(i int) (uint64, bool) {
		if ids[i] == 0 || ids[i] == aggexec.GroupNotMatched || v.IsNull(uint64(offset+i)) ||
			counter.CommittedStarCount(ids[i]) < g.MembershipThreshold {
			return 0, false
		}
		return witnessKey(x[offset+i]), true
	}
	if m.keyState == nil || m.seedProof == 0 {
		// On cold distributions the original exact aggregate runs unchanged;
		// consult only one committed result per unit of up to 256 rows.
		m.observeSeed = m.observeSeed*1664525 + 1013904223
		key, hit := at(int(uint64(m.observeSeed) * uint64(len(ids)) >> 32))
		if !hit {
			return
		}
		if m.seedProof == 0 {
			m.seedProof = key
			return
		}
		if m.keyState == nil && !g.activateMembership() {
			return
		}
		c := vector.MustFixedColNoTypeCheck[uint64](m.keyState)
		c[witnessSlot(m.seedProof)] = m.seedProof
		c[witnessSlot(key)] = key
	} else {
		c := vector.MustFixedColNoTypeCheck[uint64](m.keyState)
		for i := range ids {
			if key, hit := at(i); hit {
				c[witnessSlot(key)] = key
			}
		}
	}
}

// Only suppress future raw input. Previously confirmed rows, including
// pending/finished spill partitions, remain in the original exact protocol.
func (g *Group) filterMembership(b *batch.Batch) *batch.Batch {
	m := g.membership
	if m.cooldown > 0 {
		m.cooldown--
		return b
	}
	if m.keyState == nil || m.seedProof == 0 {
		return b
	}
	n := b.RowCount()
	if n == 0 || n > witnessSlots || len(b.Vecs) != 2 {
		return b
	}
	for _, v := range b.Vecs {
		if v == nil || v.IsDictionary() || v.IsConst() || v.HasGrouping() ||
			(v.GetType().Oid != types.T_int32 && v.GetType().Oid != types.T_date) {
			return b
		}
	}
	key := b.Vecs[m.input]
	if key.GetType().Oid != types.T_int32 {
		return b
	}
	x := vector.MustFixedColNoTypeCheck[int32](key)
	if n > len(x) {
		return b
	}
	slots := vector.MustFixedColNoTypeCheck[uint64](m.keyState)
	flags := vector.MustFixedColNoTypeCheck[uint8](m.flagState)[:n]
	kept := 0
	for i, v := range x[:n] {
		k := witnessKey(v)
		if !key.IsNull(uint64(i)) && slots[witnessSlot(k)] == k {
			flags[i] = 0
		} else {
			flags[i] = 1
			kept++
		}
	}
	m.seen += n
	m.skipped += n - kept
	if m.seen >= 8*colexec.DefaultBatchSize {
		if m.skipped < m.seen/16 {
			// An unprofitable trial returns to sampling with bounded backoff.
			m.seedProof = 0
			m.delay = min(max(1, 2*m.delay), hashmap.UnitLimit)
			m.cooldown = m.delay
		} else {
			m.delay = 0
		}
		m.seen, m.skipped = 0, 0
	}
	if kept == n {
		return b
	}
	if kept == 0 {
		return nil
	}
	m.compact.CleanOnlyData()
	for i, src := range b.Vecs {
		dst := m.compact.Vecs[i]
		if dst == nil {
			dst = vector.NewOffHeapVecWithType(*src.GetType())
			m.compact.Vecs[i] = dst
			if err := dst.SetAllocationAccount(g.ctr.groupByAllocation); err != nil {
				g.releaseMembership()
				return b
			}
		}
		if err := dst.UnionBatch(src, 0, n, flags, g.ctr.mp); err != nil {
			g.releaseMembership()
			return b
		}
	}
	m.compact.SetRowCount(kept)
	return m.compact
}
