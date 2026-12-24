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
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// A LEFT join and a left SINGLE join whose build keys are distinct and that
// have no other condition give exactly one output row per probe row, in probe
// order: the build row of its key, or NULLs where it has none. The row path
// (appendOutputRow) copies such output one value per row and column; this
// path copies it in batches instead, with the same rows, order and result
// batch boundaries:
//   - build columns take one gather per Find chunk (UnionFromSourcesOrNull),
//     in which a row without a match is a NullSource entry;
//   - fixed-width probe columns take one range copy per result batch, in
//     finishLeftUniqueBatch;
//   - string probe columns take one range copy per Find chunk, as in
//     appendUniqueMatches.
//
// A LEFT join that builds on its preserved side runs as a RIGHT join here and
// has appendUniqueMatches already. Joins with repeated build keys or another
// condition keep the row path: they need the row lists and the condition per
// pair.

// leftUniqueJoin reports whether the join type and result columns allow the
// path above. The probe decides the rest per call: distinct build keys, no
// other condition, no output area checks.
func leftUniqueJoin(hashJoin *HashJoin) bool {
	if hashJoin.IsRightJoin || (hashJoin.JoinType != plan.Node_LEFT && hashJoin.JoinType != plan.Node_SINGLE) {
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
		if start == 0 && count == src.Length() && !src.IsConst() {
			// As in appendUniqueMatches: a whole flat varlena copy may keep
			// unreferenced area bytes, so select the rows instead.
			rows := &hashJoin.uniqueLeftRows
			for i := range count {
				rows[i] = int64(i)
			}
			if err := dst.Union(src, rows[:count], resMP); err != nil {
				return err
			}
			continue
		}
		if err := dst.UnionBatch(src, int64(start), count, nil, resMP); err != nil {
			return err
		}
	}
	return nil
}

// leftUniqueGatherRows is the fewest rows that take a batch copy: a probe
// call with fewer rows left keeps the row path, and a smaller chunk takes the
// row path's appends for its build values (as in appendBuildPayloadRows),
// because a gather has a setup cost per column.
const leftUniqueGatherRows = 8

// appendLeftUniqueBuildRows appends the build values of count probe rows:
// the row of each match, NULL for a row without one.
func (ctr *container) appendLeftUniqueBuildRows(hashJoin *HashJoin, resMP *mpool.MPool, count int) error {
	if !hashJoin.NeedBuildBatches() {
		return nil
	}
	batches, rows := &hashJoin.uniqueLeftRows, &hashJoin.uniqueRightRows
	for i := range count {
		pos := ctr.vsIdx + i
		if ctr.zvs[pos] != 0 && ctr.vs[pos] != 0 {
			batches[i], rows[i] = ctr.locateBuildRow(int64(ctr.vs[pos] - 1))
			continue
		}
		batches[i], rows[i] = vector.NullSource, 0
	}
	// A gather reads a column index over every build batch, which the first
	// request builds per join map. Build values are appended row by row until
	// those appends reach the number of build batches, so that the index costs
	// at most what they did; then every chunk of enough rows gathers.
	gather := count >= leftUniqueGatherRows &&
		(ctr.leftUniqueGathers || ctr.leftUniqueRowAppends >= len(ctr.rightBats))
	if gather {
		ctr.leftUniqueGathers = true
	} else {
		ctr.leftUniqueRowAppends += count
	}
	for j, rp := range hashJoin.ResultCols {
		if rp.Rel != 1 {
			continue
		}
		dst := ctr.resBat.Vecs[j]
		if gather {
			if sources := ctr.mp.ColumnSources(int(rp.Pos)); sources != nil {
				if err := dst.UnionFromSourcesOrNull(sources, batches[:count], rows[:count], resMP); err != nil {
					return err
				}
				continue
			}
		}
		// A small chunk, a join map whose index would not pay off yet, or a
		// constant or DICT build column: the row path's appends.
		for i := range count {
			var err error
			if batches[i] == vector.NullSource {
				err = dst.UnionNull(resMP)
			} else {
				err = dst.UnionOne(ctr.rightBats[batches[i]].Vecs[rp.Pos], rows[i], resMP)
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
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
