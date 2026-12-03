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

package hashjoin

import (
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

type lookupProbeState struct {
	eligible, prefer bool
	unverified       int
	parent           *HashJoin // borrowed for one synchronous vm.ChildrenCall, never owns a map
	col              int
}

// A strict inner lookup on a unique build that only emits input columns is
// an existence filter. Two adjacent filters on separate input columns
// commute, provided neither has expressions, diagnostics or dependencies
// whose evaluation could be hidden. Both joins still execute normally.
func strictIntLookup(j *HashJoin) bool {
	if j == nil || j.JoinType != plan.Node_INNER || j.IsRightJoin || j.IsShuffle || !j.HashOnPK || j.NonEqCond != nil ||
		j.recursiveProbe || j.JoinDiagnostic != nil || j.OwnsConstantFilterDiagnostics || j.EmitCompressedRowCount || j.ExistenceOnly || j.CanSkipProbe || len(j.RuntimeFilterSpecs) != 0 ||
		len(j.EqConds) != 2 || len(j.EqConds[0]) != 1 || len(j.EqConds[1]) != 1 {
		return false
	}
	for _, side := range j.EqConds {
		if side[0] == nil || side[0].GetCol() == nil || types.T(side[0].Typ.Id) != types.T_int32 {
			return false
		}
	}
	for _, r := range j.ResultCols {
		if r.Rel != 0 {
			return false
		}
	}
	return true
}
func (p *HashJoin) lendLookup(c *HashJoin) bool {
	if c.siblingLookup.parent != nil || !c.siblingLookup.eligible || p.ctr.mp == nil || p.ctr.spillEngine != nil || p.ctr.leftBat != nil {
		return false
	}
	idx := int(p.EqConds[0][0].GetCol().ColPos)
	if idx < 0 || idx >= len(c.ResultCols) {
		return false
	}
	pos := int(c.ResultCols[idx].Pos)
	if pos < 0 || pos == int(c.EqConds[0][0].GetCol().ColPos) {
		return false
	}
	c.siblingLookup.parent = p
	c.siblingLookup.col = pos
	return true
}
func (j *HashJoin) probeLookupChunk(start, n int) ([]uint64, []int64, bool) {
	p := j.siblingLookup.parent
	c := &j.ctr
	if c.mp == nil || c.spillEngine != nil || c.skipProbe || !c.probeHashOnPK || c.rightRowCnt <= p.ctr.rightRowCnt ||
		p.ctr.rightRowCnt <= 0 || j.siblingLookup.col >= len(c.leftBat.Vecs) || len(c.eqCondVecs) != 1 {
		return nil, nil, false
	}
	if start == 0 {
		j.siblingLookup.prefer = false
		j.siblingLookup.unverified = 0
	} else if !j.siblingLookup.prefer {
		return nil, nil, false
	}
	raw, inner := c.leftBat.Vecs[j.siblingLookup.col], c.eqCondVecs[0]
	if c.itr == p.ctr.itr {
		return nil, nil, false
	}
	outer, _, ok := hashmap.FindInt32Subset(p.ctr.itr, raw, start, n, nil)
	if !ok {
		return nil, nil, false
	}
	parentHits := 0
	for _, hit := range outer[:n] {
		if hit != 0 {
			parentHits++
		}
	}
	if start != 0 && parentHits >= n-parentHits {
		// At most N-P rows can avoid a parent verification; the P parent
		// hits alone already cost that much. No child selectivity can win.
		j.siblingLookup.prefer = false
		return nil, nil, false
	}
	j.siblingLookup.unverified += parentHits
	if start == 0 || j.siblingLookup.unverified >= hashmap.UnitLimit {
		// A reordered chunk can waste at most P probes (child hits include
		// all joint hits). After one chunk's worth of possible overhead,
		// measure both orders again, even if the parent hit rate is stable.
		j.siblingLookup.unverified = 0
		original, valid, ok := hashmap.FindInt32Subset(c.itr, inner, start, n, nil)
		if !ok {
			return nil, nil, false
		}
		childHits, both := 0, 0
		for k := range n {
			if outer[k] != 0 {
				if original[k] != 0 {
					both++
				}
			}
			if original[k] != 0 {
				childHits++
			}
		}
		// The parent still verifies every surviving row. For the same n rows,
		// ordinary order probes n + childHits keys; early lookup probes
		// n + parentHits + both. Require a measured reduction, not just a
		// smaller parent hit rate.
		if parentHits+both >= childHits {
			j.siblingLookup.prefer = false
			return original, valid, true
		}
		j.siblingLookup.prefer = true
		// Both lookups are already known for the sample; do not probe twice.
		for i := range n {
			if outer[i] == 0 {
				original[i] = 0
			}
		}
		return original, valid, true
	}
	return hashmap.FindInt32Subset(c.itr, inner, start, n, outer)
}
