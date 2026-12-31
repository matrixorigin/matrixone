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

package hashjoin

import (
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// CanProbeExactKeySet reports whether a hit produces one probe row.
// INNER needs the uniqueness proof. Keep SEMI under the same contract
// without changing its separate, potentially approximate runtime filter.
func (hashJoin *HashJoin) CanProbeExactKeySet(parent *HashJoin) bool {
	// Adjacent lookups can exchange iterators to test the more
	// selective key first or avoid gathering the child's payload.
	// An exact set has no iterator to lend or use for that exchange.
	if strictIntLookup(hashJoin) && strictIntLookup(parent) {
		return false
	}
	if hashJoin.NumChildren() == 1 {
		child, _ := hashJoin.GetChildren(0).(*HashJoin)
		if plainLookup(hashJoin) && plainLookup(child) && child.HashOnPK {
			return false
		}
	}
	return hashJoin.probesExactKeyOnly()
}

func (hashJoin *HashJoin) probesExactKeyOnly() bool {
	if !hashJoin.HashOnPK || !(hashJoin.IsInner() || hashJoin.IsLeftSemi()) || hashJoin.IsRightJoin || hashJoin.IsShuffle ||
		hashJoin.NonEqCond != nil || hashJoin.JoinDiagnostic != nil || hashJoin.OwnsConstantFilterDiagnostics ||
		hashJoin.EmitCompressedRowCount || hashJoin.ExistenceOnly || hashJoin.CanSkipProbe || len(hashJoin.RuntimeFilterSpecs) != 0 ||
		len(hashJoin.EqConds) != 2 || len(hashJoin.EqConds[0]) != 1 || len(hashJoin.EqConds[1]) != 1 {
		return false
	}
	for _, col := range hashJoin.ResultCols {
		if col.Rel != 0 {
			return false
		}
	}
	l, r := hashJoin.EqConds[0][0], hashJoin.EqConds[1][0]
	return l.GetCol() != nil && r.GetCol() != nil && l.Typ.Id == r.Typ.Id && types.T(l.Typ.Id).IsInteger()
}

// The scan can stop testing a domain at any batch. Recheck every probe
// key here, using a fixed mask instead of widening keys or making row IDs.
func (ctr *container) probeExactKeySet(j *HashJoin, proc *process.Process, set *docfilter.CbitmapFilter, result *vm.CallResult) error {
	mp, err := j.resultMP(proc)
	if err != nil {
		return err
	}
	if err := ctr.evalJoinCondition(ctr.leftBat, proc); err != nil {
		return err
	}
	var scratch [8]outputArea
	areas := ctr.outputAreas(scratch[:0], ctr.checkProbeArea)
	var hits [hashmap.UnitLimit]byte
	var window vector.Vector
	keys := ctr.eqCondVecs[0]
	total, limit := ctr.leftBat.RowCount(), ctr.maxOutputRows()
	out := 0
	for ctr.lastIdx < total && out < limit {
		start := ctr.lastIdx
		n := min(len(hits), total-start, limit-out)
		if keys.IsConst() {
			// A scalar key (including its NULL bit) can cover the whole batch.
			if err := keys.WindowInto(&window, 0, 1); err != nil {
				return err
			}
			window.SetLength(n)
		} else if err := keys.WindowInto(&window, start, start+n); err != nil {
			return err
		}
		if !set.TestFixedVectorInto(&window, hits[:n]) {
			return moerr.NewInternalErrorNoCtx("hash join: invalid exact probe key")
		}
		rows := j.uniqueLeftRows[:0]
		var prev outputRow
		for i, hit := range hits[:n] {
			if hit == 0 {
				continue
			}
			pos := int64(start + i)
			if len(areas) != 0 {
				row := outputRow{left: ctr.leftBat, leftRow: pos}
				if !areas.reserve(j.ResultCols, row, prev, out+len(rows) > 0) {
					n = i
					limit = out + len(rows)
					break
				}
				prev = row
			}
			rows = append(rows, pos)
		}
		if len(rows) > 0 {
			for i, c := range j.ResultCols {
				if err := ctr.resBat.Vecs[i].Union(ctr.leftBat.Vecs[c.Pos], rows, mp); err != nil {
					return err
				}
			}
		}
		ctr.lastIdx += n
		out += len(rows)
	}
	if ctr.lastIdx == total {
		ctr.leftBat = nil
		ctr.lastIdx = 0
	}
	ctr.resBat.SetRowCount(out)
	result.Batch = ctr.resBat
	return nil
}
