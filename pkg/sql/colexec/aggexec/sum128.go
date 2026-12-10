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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// sum128Exec is the SUM of a group operator whose result is a Decimal128 and
// whose argument is a 64- or 32-bit integer: INT32, INT64, UINT64, or a
// DECIMAL64, which is an int64 scaled by its type. Its state is the sum of
// each group and nothing else: SUM needs no count. A group that has seen no
// value is NULL in the state, which is also its result.
//
// The sums are 128-bit integers, the bits of a Decimal128. Fewer than 2^63
// values of 64 bits cannot reach 2^127, so no add overflows.
//
// Sliding windows, which take rows back out, and DISTINCT stay with the
// executors makeAgg builds.
type sum128Exec[A int32 | int64 | uint64] struct {
	aggExec
}

// sumDecimal64Exec sums DECIMAL64 and INT64 arguments.
type sumDecimal64Exec = sum128Exec[int64]

func (*sum128Exec[A]) sourcePreservingMerge() {}

// groupSum128 reports whether the group operator's SUM over param runs on
// sum128Exec.
func groupSum128(aggID int64, isDistinct bool, param []types.Type) bool {
	if aggID != AggIdOfSum || isDistinct || len(param) != 1 {
		return false
	}
	// typeswitch:partial the arguments whose SUM is a Decimal128 of their integer
	switch param[0].Oid {
	case types.T_int32, types.T_int64, types.T_uint64:
		return true
	case types.T_decimal64:
		return SumReturnType(param).Oid == types.T_decimal128
	}
	return false
}

// newGroupSum128Exec returns the sum128Exec for param, which groupSum128
// accepts.
func newGroupSum128Exec(mp *mpool.MPool, aggID int64, param types.Type) AggFuncExec {
	// typeswitch:partial the arguments groupSum128 accepts
	switch param.Oid {
	case types.T_int32:
		return newSum128Exec[int32](mp, aggID, param)
	case types.T_uint64:
		return newSum128Exec[uint64](mp, aggID, param)
	}
	return newSum128Exec[int64](mp, aggID, param)
}

func newSumDecimal64Exec(mp *mpool.MPool, aggID int64, param types.Type) *sumDecimal64Exec {
	return newSum128Exec[int64](mp, aggID, param)
}

func newSum128Exec[A int32 | int64 | uint64](mp *mpool.MPool, aggID int64, param types.Type) *sum128Exec[A] {
	var exec sum128Exec[A]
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

// widen128 returns v as a 128-bit integer.
func widen128[A int32 | int64 | uint64](v A) types.Decimal128 {
	var high uint64
	if A(0)-1 < 0 { // a signed A extends its sign
		high = uint64(int64(v) >> 63)
	}
	return types.Decimal128{B0_63: uint64(v), B64_127: high}
}

// add adds v to the sum of the zero-based group, which then has a value.
func (exec *sum128Exec[A]) add(group uint64, v types.Decimal128) {
	state := exec.state[group>>aggBatchSizeShift].vecs[0]
	row := group & aggBatchSizeMask
	sums := chunkArr[types.Decimal128](state)
	sums[row] = sums[row].Add128Unchecked(v)
	if state.IsNull(row) {
		state.UnsetNull(row)
	}
}

func (exec *sum128Exec[A]) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if groupIndex < 0 || vec.IsNull(uint64(row)) {
		return nil
	}
	exec.add(uint64(groupIndex), widen128(vector.GetFixedAtNoTypeCheck[A](vec, row)))
	return nil
}

func (exec *sum128Exec[A]) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	return exec.bulkFillRange(groupIndex, 0, vectors[0].Length(), vectors)
}

// bulkFillRange adds the n rows of vectors[0] from offset to the zero-based
// group.
func (exec *sum128Exec[A]) bulkFillRange(groupIndex, offset, n int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if n == 0 || vec.IsConstNull() {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	var sum types.Decimal128
	switch {
	case vec.IsConst():
		v := widen128(vals[0])
		for range n {
			sum = sum.Add128Unchecked(v)
		}
	case !vec.HasNull():
		for _, v := range vals[offset : offset+n] {
			sum = sum.Add128Unchecked(widen128(v))
		}
	default:
		nulls := vec.GetNulls().GetBitmap()
		values := 0
		for i, v := range vals[offset : offset+n] {
			if !nulls.Contains(uint64(offset + i)) {
				sum = sum.Add128Unchecked(widen128(v))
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

// noRowNulls is the row NULLs of a constant that is not NULL: none. It is
// never written.
var noRowNulls bitmap.Bitmap

// rowNulls returns the NULLs of vec's rows for a vector that is not a
// constant NULL. A constant that is not NULL has none, whatever its bitmap
// holds: a vector made constant keeps the NULLs of the rows it had.
func rowNulls(vec *vector.Vector) *bitmap.Bitmap {
	if vec.IsConst() {
		return &noRowNulls
	}
	return vec.GetNulls().GetBitmap()
}

func (exec *sum128Exec[A]) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	if len(groups) == 0 || vec.IsConstNull() {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	nulls := rowNulls(vec)
	if len(exec.state) > 1 {
		exec.sumChunks(offset, groups, vals, nulls)
		return nil
	}
	state := exec.state[0].vecs[0]
	sums := chunkArr[types.Decimal128](state)
	if vec.IsConst() || vec.HasNull() {
		sumEach(sums, offset, groups, vals, nulls)
	} else {
		sumRunsAny(sums, groups, vals[offset:offset+len(groups)])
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
func sumRuns[A int32 | int64 | uint64](sums []types.Decimal128, groups []uint64, vals []A) {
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
			run = run.Add128Unchecked(widen128(vals[i])).
				Add128Unchecked(widen128(vals[i+1])).
				Add128Unchecked(widen128(vals[i+2])).
				Add128Unchecked(widen128(vals[i+3]))
			continue
		}
		if a != GroupNotMatched {
			sums[a-1] = sums[a-1].Add128Unchecked(widen128(vals[i]))
		}
		if b != GroupNotMatched {
			sums[b-1] = sums[b-1].Add128Unchecked(widen128(vals[i+1]))
		}
		if c != GroupNotMatched {
			sums[c-1] = sums[c-1].Add128Unchecked(widen128(vals[i+2]))
		}
		if d != GroupNotMatched {
			sums[d-1] = sums[d-1].Add128Unchecked(widen128(vals[i+3]))
		}
	}
	if runGroup != GroupNotMatched {
		sums[runGroup-1] = sums[runGroup-1].Add128Unchecked(run)
	}
	for ; i < len(groups); i++ {
		if group := groups[i]; group != GroupNotMatched {
			sums[group-1] = sums[group-1].Add128Unchecked(widen128(vals[i]))
		}
	}
}

// sumRuns64Bits bounds the values sumLocal64 takes: each is in
// [-2^sumRuns64Bits, 2^sumRuns64Bits), so a sum of up to sumRuns64Rows of
// them stays in int64. A DECIMAL(15) is below 10^15 < 2^50.
const (
	sumRuns64Bits = 50
	sumRuns64Rows = 1 << (63 - sumRuns64Bits)
	// sumLocalGroups is the most groups sumLocal64 sums in its own array,
	// whose length is a power of two above it: a mask, not a bounds check,
	// keeps each index in range.
	sumLocalGroups = 16
	sumLocalMask   = 31
)

// sumRunsAny sums vals into sums by groups: with sumLocal64 for a few groups
// when every value is within its bound, else with sumRuns.
func sumRunsAny[A int32 | int64 | uint64](sums []types.Decimal128, groups []uint64, vals []A) {
	if len(sums) <= sumLocalGroups && len(groups) <= sumRuns64Rows {
		switch v := any(vals).(type) {
		case []int64:
			if sumLocal64(sums, groups, v) {
				return
			}
		case []int32:
			if sumLocal64(sums, groups, v) {
				return
			}
		}
	}
	sumRuns(sums, groups, vals)
}

// sumLocal64 is sumRuns for at most sumLocalGroups groups and sumRuns64Rows
// rows, in int64: a run in a register, as in sumRuns, and the other rows in
// an array of the call's sums per group, where slot 0 takes GroupNotMatched
// rows and is dropped, so the row loop needs no test for them. The sums go to
// the state, widened, once at the end. It writes nothing and returns false
// when some value is outside [-2^sumRuns64Bits, 2^sumRuns64Bits); adding
// 2^sumRuns64Bits moves that range onto [0, 2^(sumRuns64Bits+1)), so a value
// outside it sets a higher bit of out.
func sumLocal64[A int32 | int64](sums []types.Decimal128, groups []uint64, vals []A) bool {
	const off = 1 << sumRuns64Bits
	var part [sumLocalMask + 1]int64
	var out uint64
	var runGroup uint64
	var run int64
	i := 0
	for ; i+4 <= len(groups); i += 4 {
		g := groups[i : i+4 : i+4]
		x := vals[i : i+4 : i+4]
		a, b, c, d := g[0], g[1], g[2], g[3]
		v0, v1, v2, v3 := int64(x[0]), int64(x[1]), int64(x[2]), int64(x[3])
		out |= (uint64(v0) + off) | (uint64(v1) + off) | (uint64(v2) + off) | (uint64(v3) + off)
		if (a^b)|(a^c)|(a^d) == 0 {
			if a != runGroup {
				part[runGroup&sumLocalMask] += run
				runGroup, run = a, 0
			}
			run += (v0 + v1) + (v2 + v3)
			continue
		}
		part[a&sumLocalMask] += v0
		part[b&sumLocalMask] += v1
		part[c&sumLocalMask] += v2
		part[d&sumLocalMask] += v3
	}
	part[runGroup&sumLocalMask] += run
	for ; i < len(groups); i++ {
		v := int64(vals[i])
		out |= uint64(v) + off
		part[groups[i]&sumLocalMask] += v
	}
	if out>>(sumRuns64Bits+1) != 0 {
		return false
	}
	for g, sum := range part[1 : len(sums)+1] {
		sums[g] = sums[g].Add128Unchecked(widen128(sum))
	}
	return true
}

// sumEach is sumRuns for a column with NULLs or a constant, whose one value
// is vals[0]. It takes the rows of one word of the NULL bitmap at a time:
// those of a word without NULLs go to sumRuns, the others one by one, where
// a run is the rows of one group that follow each other once NULL and
// unmatched rows are left out.
func sumEach[A int32 | int64 | uint64](sums []types.Decimal128, offset int, groups []uint64, vals []A, nulls *bitmap.Bitmap) {
	constMask := -min(1, len(vals)-1)
	var runGroup uint64
	var run types.Decimal128
	for start := 0; start < len(groups); {
		row := offset + start
		bit := row & 63
		word := nulls.Word(row>>6) >> uint(bit)
		end := min(len(groups), start+64-bit)
		if word == 0 && constMask != 0 {
			sumRunsAny(sums, groups[start:end], vals[row:offset+end])
			start = end
			continue
		}
		for i, group := range groups[start:end] {
			if group == GroupNotMatched || word>>uint(i)&1 != 0 {
				continue
			}
			v := widen128(vals[(row+i)&constMask])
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
func (exec *sum128Exec[A]) sumChunks(offset int, groups []uint64, vals []A, nulls *bitmap.Bitmap) {
	constMask := -min(1, len(vals)-1)
	var runGroup uint64
	var run types.Decimal128
	chunk := sum128Chunk{x: -1}
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || nulls.Contains(uint64(row)) {
			continue
		}
		v := widen128(vals[row&constMask])
		if group == runGroup {
			run = run.Add128Unchecked(v)
			continue
		}
		if runGroup != GroupNotMatched {
			chunk.add(&exec.aggExec, runGroup-1, run)
		}
		runGroup, run = group, v
	}
	if runGroup != GroupNotMatched {
		chunk.add(&exec.aggExec, runGroup-1, run)
	}
}

// sum128Chunk is add for the runs of one fill. Successive runs mostly fall in
// one state chunk, so it keeps that chunk's sums and NULLs rather than
// looking the chunk's vector up for every run.
type sum128Chunk struct {
	x     int
	sums  []types.Decimal128
	empty *bitmap.Bitmap
}

// add adds v to the sum of the zero-based group, which then has a value.
func (c *sum128Chunk) add(exec *aggExec, group uint64, v types.Decimal128) {
	if x := int(group >> aggBatchSizeShift); x != c.x {
		state := exec.state[x].vecs[0]
		c.x, c.sums, c.empty = x, chunkArr[types.Decimal128](state), state.GetNulls().GetBitmap()
	}
	row := group & aggBatchSizeMask
	c.sums[row] = c.sums[row].Add128Unchecked(v)
	if c.empty.Contains(row) {
		c.empty.Remove(row)
	}
}

func (exec *sum128Exec[A]) Merge(next AggFuncExec, groupIdx1, groupIdx2 int) error {
	return exec.BatchMerge(next, groupIdx2, []uint64{uint64(groupIdx1 + 1)})
}

func (exec *sum128Exec[A]) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	other := next.(*sum128Exec[A])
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

func (exec *sum128Exec[A]) SetExtraInformation(any, int) error {
	return nil
}

func (exec *sum128Exec[A]) Flush() ([]*vector.Vector, error) {
	vecs := make([]*vector.Vector, len(exec.state))
	for i := range vecs {
		vecs[i] = resultRows(exec.state[i].vecs[0])
		exec.state[i].vecs[0] = nil
		exec.state[i].length = 0
		exec.state[i].capacity = 0
	}
	return vecs, nil
}
