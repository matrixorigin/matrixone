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
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// residualPairChunk bounds the candidate pairs evaluated by one residual call.
const residualPairChunk = hashmap.UnitLimit

// marksBuildByResidualPairs reports whether the probe only has to mark which
// build rows have a partner that satisfies the residual condition: RIGHT SEMI
// and RIGHT ANTI emit build rows after the probe, from rightRowsMatched, and
// never emit a pair. Such a probe can evaluate the residual for many pairs at
// once, and can skip a build row once it is marked.
func (hashJoin *HashJoin) marksBuildByResidualPairs() bool {
	return hashJoin.NonEqCond != nil && (hashJoin.IsRightSemi() || hashJoin.IsRightAnti())
}

// markBuildMatchesByPairs consumes the rest of the current hash chunk. It
// collects every (probe row, build row) candidate whose build row is not yet
// matched, evaluates the residual condition over them residualPairChunk pairs
// at a time, and marks the build rows of the pairs that qualify.
//
// Rows are matched exactly as the row-at-a-time path matches them; only the
// evaluation order changes, which SQL leaves unspecified.
func (ctr *container) markBuildMatchesByPairs(proc *process.Process) error {
	for ; ctr.vsIdx < len(ctr.vs); ctr.vsIdx, ctr.lastIdx = ctr.vsIdx+1, ctr.lastIdx+1 {
		z, v := ctr.zvs[ctr.vsIdx], ctr.vs[ctr.vsIdx]
		if z == 0 || v == 0 {
			continue
		}
		idx := int32(v - 1)
		candidates := []int32{idx}
		if !ctr.probeHashOnPK {
			candidates = ctr.mp.GetSels(uint64(idx))
		}
		for _, sel := range candidates {
			if ctr.rightRowsMatched.Contains(uint64(sel)) {
				continue
			}
			ctr.pairProbeRows = append(ctr.pairProbeRows, int64(ctr.lastIdx))
			ctr.pairBuildRows = append(ctr.pairBuildRows, sel)
			if len(ctr.pairBuildRows) == residualPairChunk {
				if err := ctr.evalResidualPairs(proc); err != nil {
					return err
				}
			}
		}
	}
	return ctr.evalResidualPairs(proc)
}

// evalResidualPairs evaluates the residual condition over the collected pairs
// and marks the build row of every pair for which it is true.
func (ctr *container) evalResidualPairs(proc *process.Process) error {
	n := len(ctr.pairBuildRows)
	if n == 0 {
		return nil
	}
	defer func() {
		ctr.pairProbeRows = ctr.pairProbeRows[:0]
		ctr.pairBuildRows = ctr.pairBuildRows[:0]
	}()

	mp := proc.Mp()
	if ctr.pairBats[0] == nil {
		ctr.pairBats[0] = newResidualPairBatch(ctr.leftBat, mp)
		ctr.pairBats[1] = newResidualPairBatch(ctr.rightBats[0], mp)
	}
	left, right := ctr.pairBats[0], ctr.pairBats[1]
	for i, vec := range left.Vecs {
		vec.CleanOnlyData()
		if err := vec.Union(ctr.leftBat.Vecs[i], ctr.pairProbeRows, mp); err != nil {
			return err
		}
	}
	for i, vec := range right.Vecs {
		vec.CleanOnlyData()
		if err := ctr.appendBuildColumn(vec, int32(i), ctr.pairBuildRows, mp); err != nil {
			return err
		}
	}
	left.SetRowCount(n)
	right.SetRowCount(n)

	res, err := ctr.nonEqCondExec.Eval(proc, ctr.pairBats[:], nil)
	if err != nil {
		return err
	}
	if res.IsConstNull() {
		return nil
	}
	qualified := vector.MustFixedColWithTypeCheck[bool](res)
	if res.IsConst() {
		if qualified[0] {
			for _, sel := range ctr.pairBuildRows {
				ctr.rightRowsMatched.Add(uint64(sel))
			}
		}
		return nil
	}
	nulls := res.GetNulls()
	for i, sel := range ctr.pairBuildRows {
		if qualified[i] && !nulls.Contains(uint64(i)) {
			ctr.rightRowsMatched.Add(uint64(sel))
		}
	}
	return nil
}

// newResidualPairBatch makes empty flat vectors of bat's column types.
func newResidualPairBatch(bat *batch.Batch, mp *mpool.MPool) *batch.Batch {
	pairs := batch.NewWithSize(bat.VectorCount())
	for i, vec := range bat.Vecs {
		pairs.Vecs[i] = vector.NewVec(*vec.GetType(), mp)
	}
	return pairs
}

func (ctr *container) cleanResidualPairs(proc *process.Process) {
	for i := range ctr.pairBats {
		if ctr.pairBats[i] != nil {
			ctr.pairBats[i].Clean(proc.Mp())
			ctr.pairBats[i] = nil
		}
	}
	ctr.pairProbeRows = nil
	ctr.pairBuildRows = nil
}
