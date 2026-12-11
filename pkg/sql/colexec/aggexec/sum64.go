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
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// sum64Arg is an argument whose SUM is a 64-bit value of its kind: INT8,
// INT16 and YEAR sum in an int64, UINT8, UINT16 and UINT32 in a uint64, and
// FLOAT32 and FLOAT64 in a float64.
type sum64Arg interface {
	int8 | int16 | types.MoYear | uint8 | uint16 | uint32 | float32 | float64
}

type sum64Value interface {
	int64 | uint64 | float64
}

// sum64Exec is the SUM of a group operator over a sum64Arg. Its state is the
// sum of each group and nothing else: SUM needs no count. A group that has
// seen no value is NULL in the state, which is also its result.
//
// An integer sum that leaves its type is an error, as it is for the
// executor makeAgg builds; a float sum reaches an infinity instead. That
// executor adds what a fill holds for a group to the group's sum in one
// add, so a fill fails when a sum and the fill's rows of its group leave
// the type together, whatever their order: +10 and -10 for one group cancel
// even beside a sum that +10 alone would push out. A batch has fewer than
// 2^31 rows of at most 32 bits, which no 64-bit sum of them leaves, so only
// the add to the state can.
//
// The loops below add rows to the state as they come, without a table of
// the fill's groups, and let the adds wrap. A wrapped integer sum is still
// the right one whenever the true one is in the type, so a fill in which no
// add wrapped is done. Only one in which some add did is looked at again,
// by fillLeavesType.
//
// Integer adds are exact, so their order does not matter. Float adds are
// not, and a float SUM adds in the order of the executor makeAgg builds:
// each fill sums its rows of a group in row order, from zero, and adds that
// to the group's sum. Any other order turns some finite sum into an
// infinity that this one keeps finite. floatFill does it without a table
// probed for each row.
//
// UINT64 values may, so BIT, whose SUM is a uint64, stays with the executor
// makeAgg builds, as do sliding windows and DISTINCT.
type sum64Exec[A sum64Arg, T sum64Value] struct {
	aggExec
}

func (*sum64Exec[A, T]) sourcePreservingMerge() {}

// groupSum64 reports whether the group operator's SUM over param runs on
// sum64Exec.
func groupSum64(aggID int64, isDistinct bool, param []types.Type) bool {
	if aggID != AggIdOfSum || isDistinct || len(param) != 1 {
		return false
	}
	// typeswitch:partial the arguments of sum64Arg
	switch param[0].Oid {
	case types.T_int8, types.T_int16, types.T_year,
		types.T_uint8, types.T_uint16, types.T_uint32,
		types.T_float32, types.T_float64:
		return true
	}
	return false
}

// newGroupSum64Exec returns the sum64Exec for param, which groupSum64
// accepts.
func newGroupSum64Exec(mp *mpool.MPool, aggID int64, param types.Type) AggFuncExec {
	// typeswitch:partial the arguments of sum64Arg
	switch param.Oid {
	case types.T_int8:
		return newSum64Exec[int8, int64](mp, aggID, param)
	case types.T_int16:
		return newSum64Exec[int16, int64](mp, aggID, param)
	case types.T_year:
		return newSum64Exec[types.MoYear, int64](mp, aggID, param)
	case types.T_uint8:
		return newSum64Exec[uint8, uint64](mp, aggID, param)
	case types.T_uint16:
		return newSum64Exec[uint16, uint64](mp, aggID, param)
	case types.T_uint32:
		return newSum64Exec[uint32, uint64](mp, aggID, param)
	case types.T_float32:
		return newSum64Exec[float32, float64](mp, aggID, param)
	}
	return newSum64Exec[float64, float64](mp, aggID, param)
}

func newSum64Exec[A sum64Arg, T sum64Value](mp *mpool.MPool, aggID int64, param types.Type) *sum64Exec[A, T] {
	var exec sum64Exec[A, T]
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

// addSum returns sum + v, and whether that leaves T. An integer sum leaves it
// when it moves against v: lower for a positive v, higher for a negative one,
// as a uint64 can only by a carry. A float sum never does: it reaches an
// infinity.
func addSum[T sum64Value](sum, v T) (T, bool) {
	s := sum + v
	if isFloat[T]() {
		return s, false
	}
	return s, (s < sum) != (v < 0)
}

// isFloat reports whether T is float64; the compiler resolves it for each
// instantiation.
func isFloat[T sum64Value]() bool {
	return T(1)/2 != 0
}

func sumOutOfRange[T sum64Value](sum, v T) error {
	name := "int64"
	if T(0)-1 > 0 {
		name = "uint64"
	}
	return moerr.NewOutOfRangeNoCtxf(name, "(%v + %v)", sum, v)
}

// add adds v to the sum of the zero-based group, which then has a value.
func (exec *sum64Exec[A, T]) add(group uint64, v T) error {
	state := exec.state[group>>aggBatchSizeShift].vecs[0]
	row := group & aggBatchSizeMask
	sums := chunkArr[T](state)
	s, out := addSum(sums[row], v)
	if out {
		return sumOutOfRange(sums[row], v)
	}
	sums[row] = s
	if state.IsNull(row) {
		state.UnsetNull(row)
	}
	return nil
}

func (exec *sum64Exec[A, T]) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if groupIndex < 0 || vec.IsNull(uint64(row)) {
		return nil
	}
	return exec.add(uint64(groupIndex), T(vector.GetFixedAtNoTypeCheck[A](vec, row)))
}

func (exec *sum64Exec[A, T]) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	return exec.bulkFillRange(groupIndex, 0, vectors[0].Length(), vectors)
}

// bulkFillRange adds the n rows of vectors[0] from offset to the zero-based
// group.
func (exec *sum64Exec[A, T]) bulkFillRange(groupIndex, offset, n int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if n == 0 || vec.IsConstNull() {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	var sum T
	switch {
	case vec.IsConst():
		v := T(vals[0])
		for range n {
			sum += v
		}
	case !vec.HasNull():
		for _, v := range vals[offset : offset+n] {
			sum += T(v)
		}
	default:
		nulls := vec.GetNulls().GetBitmap()
		values := 0
		for i, v := range vals[offset : offset+n] {
			if !nulls.Contains(uint64(offset + i)) {
				sum += T(v)
				values++
			}
		}
		if values == 0 {
			return nil
		}
	}
	return exec.add(uint64(groupIndex), sum)
}

func (exec *sum64Exec[A, T]) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	if len(groups) == 0 || vec.IsConstNull() {
		return nil
	}
	if isFloat[T]() {
		exec.batchFillFloat(offset, groups, vec)
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	nulls := rowNulls(vec)
	if len(exec.state) > 1 {
		return exec.sumChunks(offset, groups, vals, nulls)
	}
	state := exec.state[0].vecs[0]
	sums := chunkArr[T](state)
	var wrapped bool
	if vec.IsConst() || vec.HasNull() {
		wrapped = sum64Each(sums, offset, groups, vals, nulls)
	} else {
		wrapped = sum64Runs(sums, groups, vals[offset:offset+len(groups)])
	}
	if wrapped {
		if err := fillLeavesType(func(group uint64) T { return sums[group] }, offset, groups, vals, nulls); err != nil {
			return err
		}
	}
	// As in sum128Exec: the groups of this batch that got a value are marked
	// while some group still has none.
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

// floatFillGroup is a group a float fill reaches: its sum before the fill,
// and the fill's own sum for it.
type floatFillGroup struct {
	group     uint64 // zero-based
	sum, fill float64
}

// batchFillFloat is BatchFill of a float SUM. Its floatFill keeps a
// floatFillGroup for each group of the fill, at most one per row, in an
// array on the stack, so that the executor holds no memory beyond its
// state. The group operator fills at most hashmap.UnitLimit rows; a longer
// fill adds as fills of that many rows.
func (exec *sum64Exec[A, T]) batchFillFloat(offset int, groups []uint64, vec *vector.Vector) {
	if len(groups) > hashmap.UnitLimit {
		for start := 0; start < len(groups); start += hashmap.UnitLimit {
			exec.batchFillFloat(offset+start, groups[start:min(start+hashmap.UnitLimit, len(groups))], vec)
		}
		return
	}
	// A fill reaches at most one entry per row or live group. Do not clear a
	// full table for a few groups; keep the same fill and commit boundaries.
	entries := len(groups)
	if len(exec.state) == 1 {
		entries = min(entries, int(exec.state[0].length))
	}
	switch {
	case entries <= 1:
		var table [1]floatFillGroup
		exec.floatFill(offset, groups, vec, table[:0])
	case entries <= 16:
		var table [16]floatFillGroup
		exec.floatFill(offset, groups, vec, table[:0])
	case entries <= 64:
		var table [64]floatFillGroup
		exec.floatFill(offset, groups, vec, table[:0])
	default:
		var table [hashmap.UnitLimit]floatFillGroup
		exec.floatFill(offset, groups, vec, table[:0])
	}
}

// floatFill adds the rows of a fill to a float SUM, as the executor makeAgg
// builds does: each group's rows in row order, from zero, and that to the
// group's sum. table, empty, has room for a group per row. While the fill
// runs, the slot of each group it reaches holds, instead of the group's
// sum, the index of the group's floatFillGroup in table, as a float's bits.
// A slot holds an index only if the entry at that index is the slot's
// group: an entry is only made for a group whose slot then takes its
// index, so a sum cannot pass for one. Rows of one group that follow each
// other add in a register, in a loop of their own.
func (exec *sum64Exec[A, T]) floatFill(offset int, groups []uint64, vec *vector.Vector, table []floatFillGroup) {
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	constMask := -min(1, len(vals)-1)
	nulls := rowNulls(vec)
	hasNull := !nulls.IsEmpty()
	plain := !hasNull && constMask != 0
	table = table[:cap(table)]
	entries := uint64(0)
	lastChunk := -1
	var slots []float64
	for i := 0; i < len(groups); {
		group := groups[i]
		if group == GroupNotMatched || hasNull && nulls.Contains(uint64(offset+i)) {
			i++
			continue
		}
		g := group - 1
		if x := int(g >> aggBatchSizeShift); x != lastChunk {
			lastChunk = x
			slots = chunkArr[float64](exec.state[x].vecs[0])
		}
		y := g & aggBatchSizeMask
		at := math.Float64bits(slots[y])
		if at >= entries || table[at].group != g {
			at = entries
			table[at] = floatFillGroup{group: g, sum: slots[y]}
			entries++
			slots[y] = math.Float64frombits(at)
		}
		run := table[at].fill
		if plain {
			for ; i < len(groups) && groups[i] == group; i++ {
				run += float64(vals[offset+i])
			}
		} else {
			for ; i < len(groups) && groups[i] == group; i++ {
				if !hasNull || !nulls.Contains(uint64(offset+i)) {
					run += float64(vals[(offset+i)&constMask])
				}
			}
		}
		table[at].fill = run
	}
	lastChunk = -1
	var marks *bitmap.Bitmap
	for _, t := range table[:entries] {
		if x := int(t.group >> aggBatchSizeShift); x != lastChunk {
			lastChunk = x
			state := exec.state[x].vecs[0]
			slots = chunkArr[float64](state)
			marks = state.GetNulls().GetBitmap()
		}
		y := t.group & aggBatchSizeMask
		slots[y] = t.sum + t.fill
		if marks.Contains(y) {
			marks.Remove(y)
		}
	}
}

// addTo adds v to sums[group-1] and reports whether the add wrapped.
func addTo[T sum64Value](sums []T, group uint64, v T) bool {
	s, out := addSum(sums[group-1], v)
	sums[group-1] = s
	return out
}

// fillLeavesType is called after a fill in which some add to the state
// wrapped. It returns the error of the first group whose sum before the fill
// and the fill's rows of it leave T together, and nil when every group's
// sum is in T, in which case the wrapped adds have left the right sums.
// sum returns the current sum of a zero-based group.
//
// The fill's own sum for a group is exact in T, and so is the sum before
// the fill, which is the current one less it: integer adds wrap around.
func fillLeavesType[A sum64Arg, T sum64Value](sum func(group uint64) T, offset int, groups []uint64, vals []A, nulls *bitmap.Bitmap) error {
	constMask := -min(1, len(vals)-1)
	fills := make(map[uint64]T)
	var order []uint64
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || nulls.Contains(uint64(row)) {
			continue
		}
		fill, seen := fills[group]
		if !seen {
			order = append(order, group)
		}
		fills[group] = fill + T(vals[row&constMask])
	}
	for _, group := range order {
		fill := fills[group]
		before := sum(group-1) - fill
		if _, out := addSum(before, fill); out {
			return sumOutOfRange(before, fill)
		}
	}
	return nil
}

// sum64Runs is sumRuns of sum128Exec for sum64Exec. It reports whether an
// add to the state wrapped.
func sum64Runs[A sum64Arg, T sum64Value](sums []T, groups []uint64, vals []A) bool {
	var runGroup uint64
	var run T
	wrapped := false
	i := 0
	for ; i+4 <= len(groups); i += 4 {
		a, b, c, d := groups[i], groups[i+1], groups[i+2], groups[i+3]
		if (a^b)|(a^c)|(a^d) == 0 {
			if a != runGroup {
				if runGroup != GroupNotMatched && addTo(sums, runGroup, run) {
					wrapped = true
				}
				runGroup, run = a, 0
			}
			run += T(vals[i]) + T(vals[i+1]) + T(vals[i+2]) + T(vals[i+3])
			continue
		}
		if a != GroupNotMatched && addTo(sums, a, T(vals[i])) {
			wrapped = true
		}
		if b != GroupNotMatched && addTo(sums, b, T(vals[i+1])) {
			wrapped = true
		}
		if c != GroupNotMatched && addTo(sums, c, T(vals[i+2])) {
			wrapped = true
		}
		if d != GroupNotMatched && addTo(sums, d, T(vals[i+3])) {
			wrapped = true
		}
	}
	if runGroup != GroupNotMatched && addTo(sums, runGroup, run) {
		wrapped = true
	}
	for ; i < len(groups); i++ {
		if group := groups[i]; group != GroupNotMatched && addTo(sums, group, T(vals[i])) {
			wrapped = true
		}
	}
	return wrapped
}

// sum64Each is sumEach of sum128Exec for sum64Exec. It reports whether an
// add to the state wrapped.
func sum64Each[A sum64Arg, T sum64Value](sums []T, offset int, groups []uint64, vals []A, nulls *bitmap.Bitmap) bool {
	constMask := -min(1, len(vals)-1)
	var runGroup uint64
	var run T
	wrapped := false
	for start := 0; start < len(groups); {
		row := offset + start
		bit := row & 63
		word := nulls.Word(row>>6) >> uint(bit)
		end := min(len(groups), start+64-bit)
		if word == 0 && constMask != 0 {
			if sum64Runs(sums, groups[start:end], vals[row:offset+end]) {
				wrapped = true
			}
			start = end
			continue
		}
		for i, group := range groups[start:end] {
			if group == GroupNotMatched || word>>uint(i)&1 != 0 {
				continue
			}
			v := T(vals[(row+i)&constMask])
			if group == runGroup {
				run += v
				continue
			}
			if runGroup != GroupNotMatched && addTo(sums, runGroup, run) {
				wrapped = true
			}
			runGroup, run = group, v
		}
		start = end
	}
	if runGroup != GroupNotMatched && addTo(sums, runGroup, run) {
		wrapped = true
	}
	return wrapped
}

// sumChunks is sum64Each for a state of several chunks.
func (exec *sum64Exec[A, T]) sumChunks(offset int, groups []uint64, vals []A, nulls *bitmap.Bitmap) error {
	constMask := -min(1, len(vals)-1)
	var runGroup uint64
	var run T
	wrapped := false
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || nulls.Contains(uint64(row)) {
			continue
		}
		v := T(vals[row&constMask])
		if group == runGroup {
			run += v
			continue
		}
		if runGroup != GroupNotMatched && exec.addWrapping(runGroup-1, run) {
			wrapped = true
		}
		runGroup, run = group, v
	}
	if runGroup != GroupNotMatched && exec.addWrapping(runGroup-1, run) {
		wrapped = true
	}
	if !wrapped {
		return nil
	}
	return fillLeavesType(func(group uint64) T {
		return chunkArr[T](exec.state[group>>aggBatchSizeShift].vecs[0])[group&aggBatchSizeMask]
	}, offset, groups, vals, nulls)
}

// addWrapping is add for the rows of a fill: it lets the add wrap and
// reports whether it did.
func (exec *sum64Exec[A, T]) addWrapping(group uint64, v T) bool {
	state := exec.state[group>>aggBatchSizeShift].vecs[0]
	row := group & aggBatchSizeMask
	sums := chunkArr[T](state)
	s, out := addSum(sums[row], v)
	sums[row] = s
	if state.IsNull(row) {
		state.UnsetNull(row)
	}
	return out
}

func (exec *sum64Exec[A, T]) Merge(next AggFuncExec, groupIdx1, groupIdx2 int) error {
	return exec.BatchMerge(next, groupIdx2, []uint64{uint64(groupIdx1 + 1)})
}

func (exec *sum64Exec[A, T]) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	other := next.(*sum64Exec[A, T])
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		from := uint64(offset + i)
		state := other.state[from>>aggBatchSizeShift].vecs[0]
		if state.IsNull(from & aggBatchSizeMask) {
			continue
		}
		if err := exec.add(group-1, chunkRows[T](state)[from&aggBatchSizeMask]); err != nil {
			return err
		}
	}
	return nil
}

func (exec *sum64Exec[A, T]) SetExtraInformation(any, int) error {
	return nil
}

func (exec *sum64Exec[A, T]) Flush() ([]*vector.Vector, error) {
	vecs := make([]*vector.Vector, len(exec.state))
	for i := range vecs {
		vecs[i] = resultRows(exec.state[i].vecs[0])
		exec.state[i].vecs[0] = nil
		exec.state[i].length = 0
		exec.state[i].capacity = 0
	}
	return vecs, nil
}
