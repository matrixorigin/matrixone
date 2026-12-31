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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// LEFT, FULL OUTER and left SINGLE joins whose build keys are distinct and that
// have no other condition give exactly one output row per probe row, in probe
// order: the build row of its key, or NULLs where it has none. The row path
// (appendOutputRow) copies such output one value per row and column; this
// path copies it in batches instead, with the same rows, order and result
// batch boundaries:
//   - build columns take one UnionRowsFrom per Find chunk, in which a row
//     without a match reads a one-row NULL vector (a chunk without any match
//     appends NULLs directly);
//   - fixed-width probe columns take one range copy per result batch, in
//     finishLeftUniqueBatch;
//   - string probe columns take one range copy per Find chunk, as in
//     appendUniqueMatches; a constant one is copied row by row, as the row
//     path does.
//
// A LEFT join that builds on its preserved side runs as a RIGHT join here and
// has appendUniqueMatches already. Joins with repeated build keys or another
// condition keep the row path: they need the row lists and the condition per
// pair.

// leftUniqueJoin reports whether the join type and result columns allow the
// path above. The probe decides the rest per call: distinct build keys, no
// other condition, no output area checks.
func leftUniqueJoin(hashJoin *HashJoin) bool {
	switch hashJoin.JoinType {
	case plan.Node_LEFT, plan.Node_SINGLE:
		if hashJoin.IsRightJoin {
			return false
		}
	case plan.Node_OUTER:
		// Both orientations preserve every probe row.
	default:
		return false
	}
	for _, rp := range hashJoin.ResultCols {
		if rp.Rel != 0 && rp.Rel != 1 {
			return false
		}
	}
	return true
}

// appendLeftUniqueChunk appends the output rows of the next count probe rows
// of the current Find chunk, from ctr.lastIdx and ctr.vsIdx on.
func (ctr *container) appendLeftUniqueChunk(hashJoin *HashJoin, resMP *mpool.MPool, count int) error {
	// FULL OUTER emits unmatched build rows in finalize, even when no
	// build columns are projected. Mark only this call's part of the chunk.
	if ctr.probeTrackBuildMatches {
		for i := range count {
			pos := ctr.vsIdx + i
			if ctr.zvs[pos] != 0 && ctr.vs[pos] != 0 {
				ctr.rightRowsMatched.Add(ctr.vs[pos] - 1)
			}
		}
	}
	if ctr.leftUniqueRows == 0 {
		ctr.leftUniqueFirst = ctr.lastIdx
	}
	ctr.leftUniqueRows += count
	if err := ctr.appendLeftUniqueBuildRows(hashJoin, resMP, count); err != nil {
		return err
	}
	start := ctr.lastIdx
	for j, rp := range hashJoin.ResultCols {
		if rp.Rel != 0 {
			continue
		}
		src := ctr.leftBat.Vecs[rp.Pos]
		if !src.GetType().IsVarlen() {
			continue // in finishLeftUniqueBatch
		}
		dst := ctr.resBat.Vecs[j]
		if src.IsConst() {
			// As the row path: a constant string gets its own payload in
			// every row (one payload shared by all rows costs the encoder a
			// map of offsets), and a constant NULL gets empty descriptors.
			if src.IsConstNull() {
				if err := vector.AppendMultiFixed(dst, 0, true, count, resMP); err != nil {
					return err
				}
				continue
			}
			for i := range count {
				if err := dst.UnionOne(src, int64(start+i), resMP); err != nil {
					return err
				}
			}
			continue
		}
		from := dst.Length()
		if start == 0 && count == src.Length() {
			// As in appendUniqueMatches: a whole flat varlena copy may keep
			// unreferenced area bytes, so select the rows instead.
			rows := &hashJoin.uniqueLeftRows
			for i := range count {
				rows[i] = int64(i)
			}
			if err := dst.Union(src, rows[:count], resMP); err != nil {
				return err
			}
		} else if err := dst.UnionBatch(src, int64(start), count, nil, resMP); err != nil {
			return err
		}
		if src.GetNulls().Any() {
			clearNullDescriptors(dst, from)
		}
	}
	return nil
}

// clearNullDescriptors empties the varlena descriptors of the NULL rows of v
// from row from on, as UnionOne leaves them: a reused result vector can still
// hold descriptors of earlier rows there, which the encoder would otherwise
// copy the column to clear.
func clearNullDescriptors(v *vector.Vector, from int) {
	nulls := v.GetNulls()
	col := vector.MustFixedColNoTypeCheck[types.Varlena](v)
	for i := from; i < len(col); i++ {
		if nulls.Contains(uint64(i)) {
			col[i] = types.Varlena{}
		}
	}
}

// leftUniqueGatherRows is the fewest rows that take a batch copy: a probe
// call with fewer rows left keeps the row path, and a smaller chunk takes the
// row path's appends for its build values, because a gather has a setup cost
// per column.
const leftUniqueGatherRows = 8

// appendLeftUniqueBuildRows appends the build values of count probe rows:
// the row of each match, NULL for a row without one. Each build column takes
// one UnionRowsFrom over the build vectors of the rows, with a one-row NULL
// vector for a row without a match: its work grows with the rows of the
// chunk alone, not with the number of build batches.
func (ctr *container) appendLeftUniqueBuildRows(hashJoin *HashJoin, resMP *mpool.MPool, count int) error {
	if !hashJoin.NeedBuildBatches() {
		return nil
	}
	batches, rows := &hashJoin.uniqueLeftRows, &hashJoin.uniqueRightRows
	matched := 0
	for i := range count {
		pos := ctr.vsIdx + i
		if ctr.zvs[pos] != 0 && ctr.vs[pos] != 0 {
			batches[i], rows[i] = ctr.locateBuildRow(int64(ctr.vs[pos] - 1))
			matched++
			continue
		}
		batches[i], rows[i] = -1, 0
	}
	var srcs [hashmap.UnitLimit]*vector.Vector
	for j, rp := range hashJoin.ResultCols {
		if rp.Rel != 1 {
			continue
		}
		dst := ctr.resBat.Vecs[j]
		if count < leftUniqueGatherRows {
			// The row path's appends.
			for i := range count {
				var err error
				if batches[i] < 0 {
					err = dst.UnionNull(resMP)
				} else {
					err = dst.UnionOne(ctr.rightBats[batches[i]].Vecs[rp.Pos], rows[i], resMP)
				}
				if err != nil {
					return err
				}
			}
			continue
		}
		if matched == 0 {
			// NULLs as UnionNull appends them: a reused string column gets
			// empty descriptors, not the old ones.
			if err := vector.AppendMultiFixed(dst, 0, true, count, resMP); err != nil {
				return err
			}
			continue
		}
		// The NULL vector is made only for a chunk that needs it, so a chunk
		// whose rows all match charges nothing more than the row path.
		var null *vector.Vector
		if matched < count {
			var err error
			if null, err = ctr.leftUniqueNull(hashJoin, j, rp.Pos, resMP); err != nil {
				return err
			}
		}
		for i := range count {
			if batches[i] < 0 {
				srcs[i], rows[i] = null, 0
			} else {
				srcs[i] = ctr.rightBats[batches[i]].Vecs[rp.Pos]
			}
		}
		if err := dst.UnionRowsFrom(srcs[:count], rows[:count], resMP); err != nil {
			return err
		}
	}
	return nil
}

// leftUniqueNull returns the one-row NULL vector of result column j, a build
// column of type RightTypes[pos], made on first use and freed with the
// result batch.
func (ctr *container) leftUniqueNull(hashJoin *HashJoin, j int, pos int32, resMP *mpool.MPool) (*vector.Vector, error) {
	if ctr.leftUniqueNulls == nil {
		ctr.leftUniqueNulls = make([]*vector.Vector, len(hashJoin.ResultCols))
	}
	if null := ctr.leftUniqueNulls[j]; null != nil {
		return null, nil
	}
	null := vector.NewVec(hashJoin.RightTypes[pos], resMP)
	if err := null.UnionNull(resMP); err != nil {
		null.Free(resMP)
		return nil, err
	}
	ctr.leftUniqueNulls[j] = null
	return null, nil
}

// finishLeftUniqueBatch copies the fixed-width probe columns of the result
// batch's rows, one range per column, before the batch is returned.
func (ctr *container) finishLeftUniqueBatch(hashJoin *HashJoin, resMP *mpool.MPool) error {
	if ctr.leftUniqueRows == 0 {
		return nil
	}
	for j, rp := range hashJoin.ResultCols {
		if rp.Rel != 0 {
			continue
		}
		src := ctr.leftBat.Vecs[rp.Pos]
		if src.GetType().IsVarlen() {
			continue
		}
		if err := ctr.resBat.Vecs[j].UnionBatch(src, int64(ctr.leftUniqueFirst), ctr.leftUniqueRows, nil, resMP); err != nil {
			return err
		}
	}
	ctr.leftUniqueRows = 0
	return nil
}
