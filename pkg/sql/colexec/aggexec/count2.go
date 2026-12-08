// Copyright 2024 Matrix Origin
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

package aggexec

import (
	"math"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

type countStarExec struct {
	aggExec
	extra int64
}

func (exec *countStarExec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	x, y := exec.getXY(uint64(groupIndex))
	vals := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[0])
	vals[y] += 1
	return nil
}

func (exec *countStarExec) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	x, y := exec.getXY(uint64(groupIndex))
	vals := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[0])
	vals[y] += int64(vectors[0].Length())
	return nil
}

func (exec *countStarExec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	exec.countRows(groups)
	return nil
}

// BatchFillCounted adds the caller's row counts (CountGroupRows) to a state
// of a few groups, which then needs no count of its own.
func (exec *countStarExec) BatchFillCounted(offset int, groups []uint64, vectors []*vector.Vector, counts *[RowCountSlots]int64) error {
	if !narrowDenseApplies(exec.state, false) {
		return exec.BatchFill(offset, groups, vectors)
	}
	exec.addCounts(counts)
	return nil
}

// addCounts adds counts[g] to the count of group g, for every group of the
// state's only chunk.
func (ae *aggExec) addCounts(counts *[RowCountSlots]int64) {
	vals := chunkArr[int64](ae.state[0].vecs[0])
	for g := 1; g <= int(ae.state[0].length); g++ {
		vals[g-1] += counts[g]
	}
}

func (exec *countStarExec) Merge(next AggFuncExec, groupIdx1, groupIdx2 int) error {
	return exec.BatchMerge(next, groupIdx2, []uint64{uint64(groupIdx1 + 1)})
}

func (exec *countStarExec) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	other := next.(*countStarExec)
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		g1 := grp - 1
		g2 := uint64(offset + i)
		x1 := int(g1 >> aggBatchSizeShift)
		y1 := g1 & aggBatchSizeMask
		x2 := int(g2 >> aggBatchSizeShift)
		y2 := g2 & aggBatchSizeMask
		vals1 := chunkArr[int64](exec.state[x1].vecs[0])
		vals2 := chunkRows[int64](other.state[x2].vecs[0])
		vals1[y1] += vals2[y2]
	}
	return nil
}

func (exec *countStarExec) SetExtraInformation(partialResult any, _ int) error {
	exec.extra = partialResult.(int64)
	return nil
}

func (exec *countStarExec) Flush() ([]*vector.Vector, error) {
	// transfer vector to result
	vecs := make([]*vector.Vector, len(exec.state))
	for i := range vecs {
		vecs[i] = exec.state[i].vecs[0]
		exec.state[i].vecs[0] = nil
		exec.state[i].length = 0
		exec.state[i].capacity = 0

		if exec.extra != 0 {
			vals := vector.MustFixedColNoTypeCheck[int64](vecs[i])
			for j := range vals {
				vals[j] += exec.extra
			}
		}
	}
	return vecs, nil
}

type countColumnExec struct {
	aggExec
	extra                 int64
	distinctContributions []*vector.Vector
	// nullRows counts the rows where the argument is NULL instead
	// (AggIdOfCountNullRows): a COUNT(x) is then the rows of its group less
	// those, and a column without NULLs costs nothing per row.
	nullRows bool
	// plain is neither DISTINCT nor nullRows, so a fill of a plain COUNT(x)
	// tests one flag before it counts, as it did before nullRows.
	plain bool
}

func (exec *countColumnExec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	return exec.BatchFill(row, []uint64{uint64(groupIndex + 1)}, vectors)
}

func (exec *countColumnExec) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	vec := vectors[0]
	rows := 0
	if exec.plain {
		// Every row goes to one group, so the count is its rows that are
		// not NULL.
		rows = bulkNonNullRows(vec)
	} else if exec.IsDistinct() {
		return exec.bulkFillDistinctArgs(groupIndex, vectors)
	} else {
		// nullRows
		rows = vec.Length() - bulkNonNullRows(vec)
	}
	x, y := exec.getXY(uint64(groupIndex))
	vals := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[0])
	vals[y] += int64(rows)
	return nil
}

// bulkNonNullRows is the number of rows of vec that are not NULL.
// A constant's rows are all NULL or all not; its bitmap says nothing.
// SetLength shortens a vector and leaves the NULLs of the rows it drops in
// the bitmap, so only the NULLs of the rows the vector still has count.
// A bitmap without NULLs is not read.
func bulkNonNullRows(vec *vector.Vector) int {
	rows := vec.Length()
	switch {
	case vec.IsConstNull():
		rows = 0
	case vec.IsConst():
	case vec.HasNull():
		rows -= vec.GetNulls().CountRange(0, uint64(rows))
	}
	return rows
}

func (exec *countColumnExec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if !exec.plain {
		if exec.IsDistinct() {
			return exec.batchFillArgs(offset, groups, vectors, true)
		}
		exec.batchFillNullRows(offset, groups, vectors[0])
		return nil
	}

	// A column without NULLs counts as COUNT(*) does. The NULL-aware loop
	// runs only for a batch that has one. A constant that is not NULL has
	// none, whatever its bitmap holds.
	vec := vectors[0]
	switch {
	case vec.IsConstNull():
	case vec.IsConst() || !vec.HasNull():
		exec.countRows(groups)
	default:
		exec.countNonNullRows(groups, offset, vec.GetNulls().GetBitmap())
	}
	return nil
}

// batchFillNullRows is BatchFill of a count of NULL rows: a batch without
// NULLs adds nothing.
func (exec *countColumnExec) batchFillNullRows(offset int, groups []uint64, vec *vector.Vector) {
	switch {
	case vec.IsConstNull():
		exec.countRows(groups)
	case vec.IsConst() || !vec.HasNull():
	default:
		exec.countNullRows(groups, offset, vec.GetNulls().GetBitmap())
	}
}

// BatchFillCounted is BatchFill given the rows of each group: a batch with
// no NULLs counts them as COUNT(*) does. A count of NULL rows never takes
// them: BatchFill adds nothing for a batch without NULLs.
func (exec *countColumnExec) BatchFillCounted(offset int, groups []uint64, vectors []*vector.Vector, counts *[RowCountSlots]int64) error {
	vec := vectors[0]
	if !exec.plain || vec.IsConstNull() || (!vec.IsConst() && vec.HasNull()) || !narrowDenseApplies(exec.state, false) {
		return exec.BatchFill(offset, groups, vectors)
	}
	exec.addCounts(counts)
	return nil
}

// countNullRows adds each NULL row to its group, one bitmap word at a time:
// the cost is in the NULLs, not the rows.
func (ae *aggExec) countNullRows(groups []uint64, offset int, nulls *bitmap.Bitmap) {
	for len(groups) > 0 {
		part, word := countWord(groups, offset, nulls)
		for ; word != 0; word &= word - 1 {
			i := bits.TrailingZeros64(word)
			if i >= len(part) {
				// The word's other rows are not in this fill.
				break
			}
			if group := part[i]; group != GroupNotMatched {
				g := group - 1
				chunkArr[int64](ae.state[g>>aggBatchSizeShift].vecs[0])[g&aggBatchSizeMask]++
			}
		}
		groups = groups[len(part):]
		offset += len(part)
	}
}

func (exec *countColumnExec) Merge(next AggFuncExec, groupIdx1, groupIdx2 int) error {
	return exec.BatchMerge(next, groupIdx2, []uint64{uint64(groupIdx1 + 1)})
}

const (
	// countTableSlots is the size of a local count table. Slot 0 takes the
	// rows that do not count; slot g takes group id g.
	countTableSlots = 32
	countTableMask  = countTableSlots - 1
	// countTableGroups is the largest state that counts through local
	// tables.
	countTableGroups = countTableSlots - 1
	// countTableRows keeps the uint16 counters of the four tables, which
	// take the rows in turn, from wrapping.
	countTableRows = 1 << 16
	// countMinRows is the batch size from which the loops that count four
	// rows at a time pay for their setup.
	countMinRows = 16
)

// countTables are four local count tables that take the rows in turn.
type countTables [4][countTableSlots]uint16

// countRows adds one to the count of each group in groups that is matched.
// It is the COUNT of a batch without NULLs: COUNT(*), and COUNT(col) when the
// batch of col has none.
//
// Adding one to a group's count in the state waits for the add before it to
// the same count, so rows of one group in a row count several times slower
// than rows of different groups. A state in one chunk therefore counts four
// rows at a time and keeps what repeats out of the state: a run of one group
// in a register, and the rows of a state of few groups, which repeat within
// a few rows whatever their order, in local tables.
func (ae *aggExec) countRows(groups []uint64) {
	if len(ae.state) == 1 && len(groups) >= countMinRows {
		vals := chunkArr[int64](ae.state[0].vecs[0])[:ae.state[0].length]
		if len(vals) <= countTableGroups {
			countFewGroups(vals, groups)
		} else {
			countManyGroups(vals, groups)
		}
		return
	}
	lastX := -1
	var vals []int64
	for _, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		g := group - 1
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			vals = chunkArr[int64](ae.state[x].vecs[0])
		}
		vals[g&aggBatchSizeMask]++
	}
}

// countFewGroups counts into vals, the state of at most countTableGroups
// groups. Four rows of one group lengthen a run; other rows go to the local
// tables.
func countFewGroups(vals []int64, groups []uint64) {
	// The run is kept in two variables so that it stays in registers.
	var runGroup uint64
	var runRows int64
	for len(groups) > 0 {
		part := groups[:min(len(groups), countTableRows)]
		groups = groups[len(part):]
		var local countTables
		i := 0
		for ; i+4 <= len(part); i += 4 {
			a, b, c, d := part[i], part[i+1], part[i+2], part[i+3]
			if (a^b)|(a^c)|(a^d) == 0 {
				if a != runGroup {
					if runGroup != GroupNotMatched {
						vals[runGroup-1] += runRows
					}
					runGroup, runRows = a, 0
				}
				runRows += 4
				continue
			}
			local[0][a&countTableMask]++
			local[1][b&countTableMask]++
			local[2][c&countTableMask]++
			local[3][d&countTableMask]++
		}
		for _, group := range part[i:] {
			local[0][group&countTableMask]++
		}
		local.addTo(vals)
	}
	if runGroup != GroupNotMatched {
		vals[runGroup-1] += runRows
	}
}

// addTo adds the tables to vals.
func (local *countTables) addTo(vals []int64) {
	for g := range vals {
		vals[g] += int64(local[0][g+1]) + int64(local[1][g+1]) + int64(local[2][g+1]) + int64(local[3][g+1])
	}
}

// countManyGroups counts into vals, one state chunk. Four rows of one group
// lengthen a run; other rows each add one to their group.
func countManyGroups(vals []int64, groups []uint64) {
	var runGroup uint64
	var runRows int64
	i := 0
	for ; i+4 <= len(groups); i += 4 {
		a, b, c, d := groups[i], groups[i+1], groups[i+2], groups[i+3]
		if (a^b)|(a^c)|(a^d) == 0 {
			if a != runGroup {
				if runGroup != GroupNotMatched {
					vals[runGroup-1] += runRows
				}
				runGroup, runRows = a, 0
			}
			runRows += 4
			continue
		}
		if a != GroupNotMatched {
			vals[a-1]++
		}
		if b != GroupNotMatched {
			vals[b-1]++
		}
		if c != GroupNotMatched {
			vals[c-1]++
		}
		if d != GroupNotMatched {
			vals[d-1]++
		}
	}
	if runGroup != GroupNotMatched {
		vals[runGroup-1] += runRows
	}
	for _, group := range groups[i:] {
		if group != GroupNotMatched {
			vals[group-1]++
		}
	}
}

// countNonNullRows adds one to the count of each group in groups that is
// matched and whose row, offset+i, is not in nulls. It is the COUNT(col) of
// a batch that has NULLs. A state in one chunk takes the rows of one bitmap
// word at a time: a word without NULLs counts as a batch without NULLs does.
func (ae *aggExec) countNonNullRows(groups []uint64, offset int, nulls *bitmap.Bitmap) {
	if len(ae.state) == 1 && len(groups) >= countMinRows {
		vals := chunkArr[int64](ae.state[0].vecs[0])[:ae.state[0].length]
		if len(vals) <= countTableGroups {
			countFewGroupsNonNull(vals, groups, offset, nulls)
		} else {
			countManyGroupsNonNull(vals, groups, offset, nulls)
		}
		return
	}
	lastX := -1
	var vals []int64
	for i, group := range groups {
		if group == GroupNotMatched || nulls.Contains(uint64(offset+i)) {
			continue
		}
		g := group - 1
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			vals = chunkArr[int64](ae.state[x].vecs[0])
		}
		vals[g&aggBatchSizeMask]++
	}
}

// countWord returns the rows of groups that share the bitmap word of the
// row offset, and that word with the row at bit 0.
func countWord(groups []uint64, offset int, nulls *bitmap.Bitmap) ([]uint64, uint64) {
	bit := uint(offset) & 63
	return groups[:min(len(groups), 64-int(bit))], nulls.Word(offset>>6) >> bit
}

// countFewGroupsNonNull counts into vals, the state of at most
// countTableGroups groups, through the local tables. A NULL row goes to
// slot 0.
func countFewGroupsNonNull(vals []int64, groups []uint64, offset int, nulls *bitmap.Bitmap) {
	for len(groups) > 0 {
		rows := groups[:min(len(groups), countTableRows)]
		groups = groups[len(rows):]
		var local countTables
		for len(rows) > 0 {
			part, word := countWord(rows, offset, nulls)
			if word == 0 {
				i := 0
				for ; i+4 <= len(part); i += 4 {
					local[0][part[i]&countTableMask]++
					local[1][part[i+1]&countTableMask]++
					local[2][part[i+2]&countTableMask]++
					local[3][part[i+3]&countTableMask]++
				}
				for _, group := range part[i:] {
					local[0][group&countTableMask]++
				}
			} else {
				for i, group := range part {
					// All ones for a row that is not NULL.
					keep := -(^word >> uint(i) & 1)
					local[i&3][group&countTableMask&keep]++
				}
			}
			rows = rows[len(part):]
			offset += len(part)
		}
		local.addTo(vals)
	}
}

// countManyGroupsNonNull counts into vals, one state chunk.
func countManyGroupsNonNull(vals []int64, groups []uint64, offset int, nulls *bitmap.Bitmap) {
	for len(groups) > 0 {
		part, word := countWord(groups, offset, nulls)
		if word == 0 {
			countManyGroups(vals, part)
		} else {
			for i, group := range part {
				if group != GroupNotMatched {
					vals[group-1] += int64(^word >> uint(i) & 1)
				}
			}
		}
		groups = groups[len(part):]
		offset += len(part)
	}
}

func (exec *countColumnExec) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	if exec.IsDistinct() {
		nextExec := next.(*countColumnExec)
		return exec.batchMergeArgs(&nextExec.aggExec, offset, groups, true)
	}

	other := next.(*countColumnExec)
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		g1 := grp - 1
		g2 := uint64(offset + i)
		x1 := int(g1 >> aggBatchSizeShift)
		y1 := g1 & aggBatchSizeMask
		x2 := int(g2 >> aggBatchSizeShift)
		y2 := g2 & aggBatchSizeMask
		vals1 := chunkArr[int64](exec.state[x1].vecs[0])
		vals2 := chunkRows[int64](other.state[x2].vecs[0])
		vals1[y1] += vals2[y2]
	}
	return nil
}

func (exec *countColumnExec) SetExtraInformation(partialResult any, _ int) error {
	exec.extra = partialResult.(int64)
	return nil
}

func (exec *countColumnExec) Flush() (_ []*vector.Vector, retErr error) {
	vecs := make([]*vector.Vector, len(exec.state))
	defer func() {
		if retErr != nil {
			for _, v := range vecs {
				if v != nil {
					v.Free(exec.mp)
				}
			}
		}
	}()
	if exec.IsDistinct() {
		if exec.extra != 0 {
			panic(moerr.NewInternalErrorNoCtx("extra is not supported for distinct count"))
		}

		for i := range vecs {
			var err error
			vecs[i], err = exec.allocation.newVector(types.T_int64.ToType(), exec.mp)
			if err != nil {
				return nil, err
			}
			if err := vecs[i].PreExtend(int(exec.state[i].length), exec.mp); err != nil {
				return nil, err
			}
			vecs[i].SetLength(int(exec.state[i].length))
			vals := vector.MustFixedColNoTypeCheck[int64](vecs[i])
			for j := range vals {
				vals[j] += int64(exec.state[i].argCnt[j])
				if i < len(exec.distinctContributions) &&
					exec.distinctContributions[i] != nil {
					contributions := vector.MustFixedColNoTypeCheck[int64](
						exec.distinctContributions[i])
					if contributions[j] > math.MaxInt64-vals[j] {
						return nil, moerr.NewInternalErrorNoCtx(
							"count distinct result overflow")
					}
					vals[j] += contributions[j]
				}
			}
		}
	} else {
		for i := range vecs {
			vecs[i] = exec.state[i].vecs[0]
			exec.state[i].vecs[0] = nil
			exec.state[i].length = 0
			exec.state[i].capacity = 0
			if exec.extra != 0 {
				vals := vector.MustFixedColNoTypeCheck[int64](vecs[i])
				for j := range vals {
					vals[j] += int64(exec.extra)
				}
			}
		}
	}
	return vecs, nil
}

func (exec *countColumnExec) Free() {
	if exec == nil {
		return
	}
	for i := range exec.distinctContributions {
		if exec.distinctContributions[i] != nil {
			exec.distinctContributions[i].Free(exec.mp)
			exec.distinctContributions[i] = nil
		}
	}
	exec.distinctContributions = nil
	exec.aggExec.Free()
}

func makeCount(
	mp *mpool.MPool, isStar bool,
	aggID int64, isDistinct bool,
	params []types.Type) AggFuncExec {
	if isStar {
		return newCountStarExec(mp, aggID, isDistinct, params)
	}
	return newCountColumnExec(mp, aggID, isDistinct, params)
}

func newCountStarExec(mp *mpool.MPool, aggID int64, isDistinct bool, params []types.Type) AggFuncExec {
	var exec countStarExec
	exec.mp = mp
	exec.aggInfo = aggInfo{
		aggId:      aggID,
		isDistinct: false, // count(*) is does not need to know anything of distinct
		argTypes:   params,
		retType:    types.T_int64.ToType(),
		stateTypes: []types.Type{types.T_int64.ToType()},
		emptyNull:  false,
		saveArg:    false,
	}
	return &exec
}

func newCountColumnExec(mp *mpool.MPool, aggID int64, isDistinct bool, params []types.Type) AggFuncExec {
	var exec countColumnExec
	exec.mp = mp
	exec.nullRows = aggID == AggIdOfCountNullRows
	exec.plain = !isDistinct && !exec.nullRows
	exec.aggInfo = aggInfo{
		aggId:      aggID,
		isDistinct: isDistinct,
		argTypes:   params,
		retType:    types.T_int64.ToType(),
		stateTypes: []types.Type{types.T_int64.ToType()},
		emptyNull:  false,
		saveArg:    isDistinct,
	}
	return &exec
}
