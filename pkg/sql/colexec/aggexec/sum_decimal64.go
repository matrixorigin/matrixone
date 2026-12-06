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

package aggexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// sumDecimal64Exec is the SUM of a group operator over a Decimal64 argument
// whose result is a Decimal128. Its state is the sum of each group and
// nothing else: SUM needs no count. A group that has seen no value is NULL in
// the state, which is also its result.
//
// Sliding windows, which take rows back out, and DISTINCT stay with
// sumDecimal64FastExec.
type sumDecimal64Exec struct {
	aggExec
}

func (*sumDecimal64Exec) sourcePreservingMerge() {}

// groupSumDecimal64 reports whether the group operator's SUM over param runs
// on sumDecimal64Exec.
func groupSumDecimal64(aggID int64, isDistinct bool, param []types.Type) bool {
	return aggID == AggIdOfSum && !isDistinct && len(param) == 1 &&
		param[0].Oid == types.T_decimal64 && SumReturnType(param).Oid == types.T_decimal128
}

func newSumDecimal64Exec(mp *mpool.MPool, aggID int64, param types.Type) *sumDecimal64Exec {
	var exec sumDecimal64Exec
	exec.mp = mp
	sumType := SumReturnType([]types.Type{param})
	exec.aggInfo = aggInfo{
		aggId:      aggID,
		argTypes:   []types.Type{param},
		retType:    sumType,
		stateTypes: []types.Type{sumType},
		emptyNull:  true,
	}
	return &exec
}

func widenDecimal64(v types.Decimal64) types.Decimal128 {
	return types.Decimal128{B0_63: uint64(v), B64_127: uint64(int64(v) >> 63)}
}

// add adds v to the sum of the zero-based group, which then has a value.
func (exec *sumDecimal64Exec) add(group uint64, v types.Decimal128) {
	state := exec.state[group>>aggBatchSizeShift].vecs[0]
	row := group & aggBatchSizeMask
	sums := chunkArr[types.Decimal128](state)
	sums[row] = sums[row].Add128Unchecked(v)
	if state.IsNull(row) {
		state.UnsetNull(row)
	}
}

func (exec *sumDecimal64Exec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if groupIndex < 0 || vec.IsNull(uint64(row)) {
		return nil
	}
	exec.add(uint64(groupIndex), widenDecimal64(vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, row)))
	return nil
}

func (exec *sumDecimal64Exec) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	vec := vectors[0]
	n := vec.Length()
	if n == 0 || vec.IsConstNull() {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
	var sum types.Decimal128
	switch {
	case vec.IsConst():
		v := widenDecimal64(vals[0])
		for range n {
			sum = sum.Add128Unchecked(v)
		}
	case !vec.HasNull():
		for _, v := range vals[:n] {
			sum = sum.Add128Unchecked(widenDecimal64(v))
		}
	default:
		nulls := vec.GetNulls().GetBitmap()
		values := 0
		for i, v := range vals[:n] {
			if !nulls.Contains(uint64(i)) {
				sum = sum.Add128Unchecked(widenDecimal64(v))
				values++
			}
		}
		if values == 0 {
			return nil
		}
	}
	exec.add(uint64(groupIndex), sum)
	return nil
}

func (exec *sumDecimal64Exec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	if len(groups) == 0 || vec.IsConstNull() {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
	nulls := vec.GetNulls().GetBitmap()
	if len(exec.state) > 1 {
		exec.sumChunks(offset, groups, vals, nulls)
		return nil
	}
	state := exec.state[0].vecs[0]
	sums := chunkArr[types.Decimal128](state)
	if vec.IsConst() || vec.HasNull() {
		sumEach(sums, offset, groups, vals, nulls)
	} else {
		sumRuns(sums, groups, vals[offset:offset+len(groups)])
	}
	// The loops above write nothing but sums. While some group still has no
	// value, the groups of this batch that got one are marked here; once
	// every group has one, a batch costs only the look at the state's NULLs,
	// a word for 64 groups, which a batch too small to pay for it skips.
	empty := state.GetNulls().GetBitmap()
	if live := uint64(exec.state[0].length); live > 64*uint64(len(groups)) || empty.CountRange(0, live) > 0 {
		for i, group := range groups {
			if group != GroupNotMatched && !nulls.Contains(uint64(offset+i)) && empty.Contains(group-1) {
				empty.Remove(group - 1)
			}
		}
	}
	return nil
}

// Adding to a group's sum in the state waits for the add before it to the
// same sum, so rows of one group in a row would add several times slower than
// rows of different groups. The loops below therefore sum such rows in a
// register and add them to the state once, when the group changes.

// sumRuns adds vals[i] to sums[groups[i]-1], the sums of the only state
// chunk, for rows without NULLs, four rows at a time: four rows of one group
// lengthen a run, other rows each add to their group.
func sumRuns(sums []types.Decimal128, groups []uint64, vals []types.Decimal64) {
	var runGroup uint64
	var run types.Decimal128
	i := 0
	for ; i+4 <= len(groups); i += 4 {
		a, b, c, d := groups[i], groups[i+1], groups[i+2], groups[i+3]
		if (a^b)|(a^c)|(a^d) == 0 {
			if a != runGroup {
				if runGroup != GroupNotMatched {
					sums[runGroup-1] = sums[runGroup-1].Add128Unchecked(run)
				}
				runGroup, run = a, types.Decimal128{}
			}
			run = run.Add128Unchecked(widenDecimal64(vals[i])).
				Add128Unchecked(widenDecimal64(vals[i+1])).
				Add128Unchecked(widenDecimal64(vals[i+2])).
				Add128Unchecked(widenDecimal64(vals[i+3]))
			continue
		}
		if a != GroupNotMatched {
			sums[a-1] = sums[a-1].Add128Unchecked(widenDecimal64(vals[i]))
		}
		if b != GroupNotMatched {
			sums[b-1] = sums[b-1].Add128Unchecked(widenDecimal64(vals[i+1]))
		}
		if c != GroupNotMatched {
			sums[c-1] = sums[c-1].Add128Unchecked(widenDecimal64(vals[i+2]))
		}
		if d != GroupNotMatched {
			sums[d-1] = sums[d-1].Add128Unchecked(widenDecimal64(vals[i+3]))
		}
	}
	if runGroup != GroupNotMatched {
		sums[runGroup-1] = sums[runGroup-1].Add128Unchecked(run)
	}
	for ; i < len(groups); i++ {
		if group := groups[i]; group != GroupNotMatched {
			sums[group-1] = sums[group-1].Add128Unchecked(widenDecimal64(vals[i]))
		}
	}
}

// sumEach is sumRuns for a column with NULLs or a constant, whose one value
// is vals[0]. It takes the rows of one word of the NULL bitmap at a time:
// those of a word without NULLs go to sumRuns, the others one by one, where
// a run is the rows of one group that follow each other once NULL and
// unmatched rows are left out.
func sumEach(sums []types.Decimal128, offset int, groups []uint64, vals []types.Decimal64, nulls *bitmap.Bitmap) {
	constMask := -min(1, len(vals)-1)
	var runGroup uint64
	var run types.Decimal128
	for start := 0; start < len(groups); {
		row := offset + start
		bit := row & 63
		word := nulls.Word(row>>6) >> uint(bit)
		end := min(len(groups), start+64-bit)
		if word == 0 && constMask != 0 {
			sumRuns(sums, groups[start:end], vals[row:offset+end])
			start = end
			continue
		}
		for i, group := range groups[start:end] {
			if group == GroupNotMatched || word>>uint(i)&1 != 0 {
				continue
			}
			v := widenDecimal64(vals[(row+i)&constMask])
			if group == runGroup {
				run = run.Add128Unchecked(v)
				continue
			}
			if runGroup != GroupNotMatched {
				sums[runGroup-1] = sums[runGroup-1].Add128Unchecked(run)
			}
			runGroup, run = group, v
		}
		start = end
	}
	if runGroup != GroupNotMatched {
		sums[runGroup-1] = sums[runGroup-1].Add128Unchecked(run)
	}
}

// sumChunks is sumEach for a state of several chunks.
func (exec *sumDecimal64Exec) sumChunks(offset int, groups []uint64, vals []types.Decimal64, nulls *bitmap.Bitmap) {
	constMask := -min(1, len(vals)-1)
	var runGroup uint64
	var run types.Decimal128
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || nulls.Contains(uint64(row)) {
			continue
		}
		v := widenDecimal64(vals[row&constMask])
		if group == runGroup {
			run = run.Add128Unchecked(v)
			continue
		}
		if runGroup != GroupNotMatched {
			exec.add(runGroup-1, run)
		}
		runGroup, run = group, v
	}
	if runGroup != GroupNotMatched {
		exec.add(runGroup-1, run)
	}
}

func (exec *sumDecimal64Exec) Merge(next AggFuncExec, groupIdx1, groupIdx2 int) error {
	return exec.BatchMerge(next, groupIdx2, []uint64{uint64(groupIdx1 + 1)})
}

func (exec *sumDecimal64Exec) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	other := next.(*sumDecimal64Exec)
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		from := uint64(offset + i)
		state := other.state[from>>aggBatchSizeShift].vecs[0]
		if state.IsNull(from & aggBatchSizeMask) {
			continue
		}
		exec.add(group-1, chunkRows[types.Decimal128](state)[from&aggBatchSizeMask])
	}
	return nil
}

func (exec *sumDecimal64Exec) SetExtraInformation(any, int) error {
	return nil
}

func (exec *sumDecimal64Exec) Flush() ([]*vector.Vector, error) {
	// The state is the result, without the NULL marks of the rows the chunk
	// never grew into: a result whose groups all have a value has no NULLs.
	vecs := make([]*vector.Vector, len(exec.state))
	for i := range vecs {
		vecs[i] = exec.state[i].vecs[0]
		if empty := vecs[i].GetNulls(); empty.Len() > int64(exec.state[i].length) {
			nulls.RemoveRange(empty, uint64(exec.state[i].length), uint64(empty.Len()))
		}
		exec.state[i].vecs[0] = nil
		exec.state[i].length = 0
		exec.state[i].capacity = 0
	}
	return vecs, nil
}
