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
}

func (exec *countColumnExec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	return exec.BatchFill(row, []uint64{uint64(groupIndex + 1)}, vectors)
}

func (exec *countColumnExec) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	if exec.IsDistinct() {
		return exec.bulkFillDistinctArgs(groupIndex, vectors)
	}
	// Every row goes to one group, so the count is the rows that are not NULL.
	x, y := exec.getXY(uint64(groupIndex))
	vals := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[0])
	vals[y] += int64(vectors[0].Length() - vectors[0].NullCount())
	return nil
}

func (exec *countColumnExec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.IsDistinct() {
		return exec.batchFillArgs(offset, groups, vectors, true)
	}

	// A column without NULLs counts as COUNT(*) does. The NULL-aware loop
	// runs only for a batch that has one.
	vec := vectors[0]
	switch {
	case vec.IsConstNull():
	case !vec.HasNull():
		exec.countRows(groups)
	default:
		exec.countNonNullRows(groups, offset, vec.GetNulls().GetBitmap())
	}
	return nil
}

func (exec *countColumnExec) Merge(next AggFuncExec, groupIdx1, groupIdx2 int) error {
	return exec.BatchMerge(next, groupIdx2, []uint64{uint64(groupIdx1 + 1)})
}

// countPackedGroups is the largest state that countPacked counts: one byte
// of a register for each group.
const countPackedGroups = 8

// countRows adds one to the count of each group in groups that is matched.
// It is the COUNT of a batch without NULLs: COUNT(*), and COUNT(col) when the
// batch of col has none.
//
// Adding one to a group's count in the state waits for the add before it to
// the same count, so rows of one group in a row count several times slower
// than rows of different groups. A state in one chunk therefore keeps the
// counts that repeat in registers: countPacked for a few groups, which repeat
// whatever their order, and countRuns otherwise.
func (ae *aggExec) countRows(groups []uint64) {
	if len(ae.state) == 1 {
		vals := chunkArr[int64](ae.state[0].vecs[0])[:ae.state[0].length]
		if len(vals) <= countPackedGroups {
			countPacked(vals, groups)
		} else {
			countRuns(vals, groups)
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

// countPacked counts the rows of at most countPackedGroups groups in the
// bytes of two registers, which take the rows in turn, and adds the bytes to
// vals before one can pass 255. An unmatched row shifts its one out of the
// register.
func countPacked(vals []int64, groups []uint64) {
	for len(groups) > 0 {
		part := groups[:min(len(groups), 2*math.MaxUint8)]
		groups = groups[len(part):]
		var even, odd uint64
		i := 0
		for ; i+2 <= len(part); i += 2 {
			even += 1 << ((part[i] - 1) << 3)
			odd += 1 << ((part[i+1] - 1) << 3)
		}
		if i < len(part) {
			even += 1 << ((part[i] - 1) << 3)
		}
		for g := range vals {
			vals[g] += int64(even>>(uint(g)<<3)&math.MaxUint8) + int64(odd>>(uint(g)<<3)&math.MaxUint8)
		}
	}
}

// countRuns counts into vals, one state chunk, four rows at a time. Four
// rows of the group before them, or of one group, only lengthen a run that a
// register counts; any other four rows each add one to their group.
func countRuns(vals []int64, groups []uint64) {
	var prev uint64 // the group of the last run
	var run int64   // its rows not yet in vals
	i := 0
	for ; i+4 <= len(groups); i += 4 {
		a, b, c, d := groups[i], groups[i+1], groups[i+2], groups[i+3]
		if (a^prev)|(b^prev)|(c^prev)|(d^prev) == 0 {
			run += 4
			continue
		}
		if run != 0 {
			if prev != GroupNotMatched {
				vals[prev-1] += run
			}
			run = 0
		}
		if (a^b)|(a^c)|(a^d) == 0 {
			prev, run = a, 4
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
	if run != 0 && prev != GroupNotMatched {
		vals[prev-1] += run
	}
	for _, group := range groups[i:] {
		if group != GroupNotMatched {
			vals[group-1]++
		}
	}
}

// countNonNullRows adds one to the count of each group in groups that is
// matched and whose row, offset+i, is not in nulls. It is the COUNT(col) of
// a batch that has NULLs. It takes the rows of one bitmap word at a time: a
// word without NULLs counts as a batch without NULLs does.
func (ae *aggExec) countNonNullRows(groups []uint64, offset int, nulls *bitmap.Bitmap) {
	for len(groups) > 0 {
		bit := uint(offset) & 63
		part := groups[:min(len(groups), 64-int(bit))]
		// Bit i of word is row i of part.
		word := nulls.Word(offset>>6) >> bit
		if word == 0 {
			ae.countRows(part)
		} else {
			ae.countRowsExcept(part, word)
		}
		groups = groups[len(part):]
		offset += len(part)
	}
}

// countRowsExcept adds one to the count of each group in groups, at most 64
// rows, that is matched and whose bit in nulls is clear.
func (ae *aggExec) countRowsExcept(groups []uint64, nulls uint64) {
	if len(ae.state) == 1 {
		vals := chunkArr[int64](ae.state[0].vecs[0])
		for i, group := range groups {
			if group != GroupNotMatched {
				vals[group-1] += int64(^nulls >> uint(i) & 1)
			}
		}
		return
	}
	lastX := -1
	var vals []int64
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		g := group - 1
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			vals = chunkArr[int64](ae.state[x].vecs[0])
		}
		vals[g&aggBatchSizeMask] += int64(^nulls >> uint(i) & 1)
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
