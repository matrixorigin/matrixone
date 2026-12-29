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

// Narrow decimal sum states.
//
// A decimal SUM or AVG declares a state wide enough for any input: Decimal128
// for Decimal64 arguments, Decimal256 for Decimal128 ones. Most sums fit 64
// bits. With many groups the state does not fit the cache, and its width sets
// the cost of each row's random access to it, so an executor may keep each
// group's sum in an int64 instead, the same unscaled integer, and widen it
// when a sum stops fitting.
//
// Each chunk's first state vector says how the chunk stores its sums: as
// narrowStateType, or as stateTypes[0], the declared type. aggInfo.narrowState
// picks the form of chunks allocated next. The executor writes a narrow chunk
// only through its narrow-aware fill paths, which check every add; any other
// path that reads the sums as the declared type first widens every chunk
// (widenNarrowChunks), and so does a fill whose add would overflow.
//
// Nothing outside the executor sees a narrow chunk. Writers of the
// intermediate and spill formats read each chunk through wireChunk, which
// gives a narrow chunk's sums in the declared type, so both formats are
// unchanged; readers decode into chunks of the declared type
// (storesStateTypes), and a decoded executor allocates declared-type chunks
// from then on.

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

var narrowStateType = types.T_int64.ToType()

// isNarrow reports whether a state vector holds narrow sums.
func isNarrow(vec *vector.Vector) bool {
	return vec.GetType().Oid == types.T_int64
}

// storesStateTypes reports whether every state vector of ag has its declared
// type, so that a decoder may reuse it.
func (ag *aggState) storesStateTypes(info *aggInfo) bool {
	for i, vec := range ag.vecs {
		if vec == nil || vec.GetType().Oid != info.stateTypes[i].Oid {
			return false
		}
	}
	return true
}

// narrowChunk reports whether chunk ag stores narrow sums for info.
func narrowChunk(ag *aggState, info *aggInfo) bool {
	return len(ag.vecs) != 0 && ag.vecs[0] != nil &&
		info.stateTypes[0].Oid != types.T_int64 && isNarrow(ag.vecs[0])
}

// wireChunk returns chunk i for a writer: the chunk itself, or, for a narrow
// chunk, a view whose first state vector holds the same sums in the declared
// type. The view is valid until the next call or Free.
func (ae *aggExec) wireChunk(i int) (*aggState, error) {
	ag := &ae.state[i]
	if !narrowChunk(ag, &ae.aggInfo) {
		return ag, nil
	}
	if ae.wireScratch == nil {
		vec, err := ag.allocation.newVector(ae.stateTypes[0], ae.mp)
		if err != nil {
			return nil, err
		}
		ae.wireScratch = vec
	}
	if err := widenSums(ae.wireScratch, ag.vecs[0], ae.mp); err != nil {
		return nil, err
	}
	ae.wireView = *ag
	ae.wireView.vecs = append(ae.wireView.vecs[:0:0], ag.vecs...)
	ae.wireView.vecs[0] = ae.wireScratch
	return &ae.wireView, nil
}

func (ae *aggExec) freeWireScratch() {
	if ae.wireScratch != nil {
		ae.wireScratch.Free(ae.mp)
		ae.wireScratch = nil
	}
	ae.wireView = aggState{}
}

// widenNarrowChunks makes every chunk, active or standby, store its sums in
// the declared type, and every chunk allocated later too. A chunk that fails
// to widen stays narrow and keeps its sums, so after an error the state is
// still consistent, and the caller fails the query.
func (ae *aggExec) widenNarrowChunks() error {
	ae.narrowState = false
	if !ae.mayHoldNarrow {
		return nil
	}
	for _, chunks := range [][]aggState{ae.state, ae.standby} {
		for i := range chunks {
			ag := &chunks[i]
			if !narrowChunk(ag, &ae.aggInfo) {
				continue
			}
			wide, err := ag.allocation.newVector(ae.stateTypes[0], ae.mp)
			if err != nil {
				return err
			}
			// Keep the physical capacity: a single-group chunk reserves
			// more than its logical capacity.
			if err = wide.PreExtend(max(int(ag.capacity), ag.vecs[0].Capacity()), ae.mp); err == nil {
				err = widenSums(wide, ag.vecs[0], ae.mp)
			}
			if err != nil {
				wide.Free(ae.mp)
				return err
			}
			ag.vecs[0].Free(ae.mp)
			ag.vecs[0] = wide
		}
	}
	ae.mayHoldNarrow = false
	return nil
}

// widenIfNarrow widens a state that may hold narrow sums, before a path that
// reads them as the declared type.
func (ae *aggExec) widenIfNarrow() error {
	if !ae.mayHoldNarrow {
		return nil
	}
	return ae.widenNarrowChunks()
}

// widenSums sets dst, a vector of a decimal state type, to the narrow sums of
// src: the same rows, values and NULLs.
func widenSums(dst, src *vector.Vector, mp *mpool.MPool) error {
	n := src.Length()
	dst.CleanOnlyData()
	if err := dst.PreExtend(n, mp); err != nil {
		return err
	}
	if srcNulls := src.GetNulls(); !srcNulls.IsEmpty() {
		if err := dst.PreExtendNulls(int(srcNulls.Len()), mp); err != nil {
			return err
		}
		dst.GetNulls().Or(srcNulls)
	}
	dst.SetLength(n)
	from := vector.MustFixedColNoTypeCheck[int64](src)[:n]
	// typeswitch:partial decimal SUM/AVG states are decimal128 or decimal256 (sumAvgDecimalState); a decimal64 input sums in decimal128
	switch dst.GetType().Oid {
	case types.T_decimal128:
		to := vector.MustFixedColNoTypeCheck[types.Decimal128](dst)[:n]
		for i, v := range from {
			to[i] = types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
		}
	case types.T_decimal256:
		to := vector.MustFixedColNoTypeCheck[types.Decimal256](dst)[:n]
		for i, v := range from {
			sign := uint64(v >> 63)
			to[i] = types.Decimal256{B0_63: uint64(v), B64_127: sign, B128_191: sign, B192_255: sign}
		}
	default:
		return moerr.NewInternalErrorNoCtxf("no narrow form for state type %s", dst.GetType())
	}
	return nil
}

// narrowValue returns a decimal state value as an int64 when it fits.
func narrowValue[S sumAvgDecimalState](v S) (int64, bool) {
	switch x := any(v).(type) {
	case types.Decimal128:
		return int64(x.B0_63), x.B64_127 == uint64(int64(x.B0_63)>>63)
	case types.Decimal256:
		sign := uint64(int64(x.B0_63) >> 63)
		return int64(x.B0_63), x.B64_127 == sign && x.B128_191 == sign && x.B192_255 == sign
	}
	return 0, false
}

// addNarrow returns a+b, and false when it overflows int64.
func addNarrow(a, b int64) (int64, bool) {
	s := a + b
	return s, (a^s)&(b^s) >= 0
}

// narrow128 returns the signed 128-bit value hi:lo as an int64 when it fits.
func narrow128(lo, hi uint64) (int64, bool) {
	return int64(lo), hi == uint64(int64(lo)>>63)
}

// addSum adds v, one group's sum over some rows, to the SUM state of group
// (x, y). A narrow chunk takes it when it and the new sum fit int64;
// otherwise the state is widened first.
func (exec *sumAvgDecExec[A, S]) addSum(x int, y uint64, v S) error {
	vec := exec.state[x].vecs[0]
	if isNarrow(vec) {
		if n, ok := narrowValue(v); ok {
			sums := vector.MustFixedColNoTypeCheck[int64](vec)
			if vec.IsNull(y) {
				vec.UnsetNull(y)
				sums[y] = n
				return nil
			}
			if t, ok := addNarrow(sums[y], n); ok {
				sums[y] = t
				return nil
			}
		}
		if err := exec.widenNarrowChunks(); err != nil {
			return err
		}
		vec = exec.state[x].vecs[0]
	}
	sums := chunkArr[S](vec)
	if vec.IsNull(y) {
		vec.UnsetNull(y)
		sums[y] = v
		return nil
	}
	var err error
	sums[y], err = decimalStateAdd(sums[y], v)
	return err
}

// addAvg adds v, one group's sum over count rows, to the AVG state of group
// (x, y), as addSum does.
func (exec *sumAvgDecExec[A, S]) addAvg(x int, y uint64, v S, count int64) error {
	vec := exec.state[x].vecs[0]
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
	if isNarrow(vec) {
		if n, ok := narrowValue(v); ok {
			sums := vector.MustFixedColNoTypeCheck[int64](vec)
			if t, ok := addNarrow(sums[y], n); ok {
				sums[y] = t
				cnts[y] += count
				return nil
			}
		}
		if err := exec.widenNarrowChunks(); err != nil {
			return err
		}
		vec = exec.state[x].vecs[0]
	}
	sums := chunkArr[S](vec)
	var err error
	if sums[y], err = decimalStateAdd(sums[y], v); err != nil {
		return err
	}
	cnts[y] += count
	return nil
}

// narrowDecimalArgument reports whether an executor keeps narrow sums: for
// decimal arguments, whose sums mostly fit int64. Integer arguments keep
// their own int64 paths, and a DISTINCT state saves its arguments instead.
func narrowDecimalArgument[A sumAvgDecimalArg]() bool {
	var a A
	switch any(a).(type) {
	case types.Decimal64, types.Decimal128:
		return true
	}
	return false
}

// narrowArg returns an argument's unscaled value as an int64 when it fits;
// a sum state keeps the argument's scale.
func narrowArg[A sumAvgDecimalArg](v A) (int64, bool) {
	switch x := any(v).(type) {
	case types.Decimal64:
		return int64(x), true
	case types.Decimal128:
		return narrow128(x.B0_63, x.B64_127)
	}
	return 0, false
}

const narrowSumChunks = 64

// tryNarrowSum prepares typed chunk views before mutating any accumulator.
func (exec *sumAvgDecExec[A, S]) tryNarrowSum(offset int, groups []uint64, args []A, vec *vector.Vector) (int, bool) {
	type view struct {
		cells     []int64
		nullOwner *vector.Vector
	}
	var dir [narrowSumChunks]view
	for i := range exec.state {
		if len(exec.state[i].vecs) == 0 {
			return 0, false
		}
		chunk := exec.state[i].vecs[0]
		if chunk == nil || !isNarrow(chunk) {
			return 0, false
		}
		dir[i].cells = vector.MustFixedColNoTypeCheck[int64](chunk)
		if chunk.HasNull() {
			dir[i].nullOwner = chunk
		}
	}
	hasNull := vec != nil && vec.HasNull()
	for i, grp := range groups {
		if grp == GroupNotMatched || (hasNull && vec.IsNull(uint64(offset+i))) {
			continue
		}
		v, ok := narrowArg(args[offset+i])
		if !ok {
			return i, true
		}
		g := grp - 1
		chunk := &dir[g>>aggBatchSizeShift]
		y := g & aggBatchSizeMask
		if chunk.nullOwner != nil && chunk.nullOwner.IsNull(y) {
			chunk.nullOwner.UnsetNull(y)
			chunk.cells[y] = v
			continue
		}
		n, ok := addNarrow(chunk.cells[y], v)
		if !ok {
			return i, true
		}
		chunk.cells[y] = n
	}
	return len(groups), true
}

// batchFillNarrowRows adds each row straight to its group's narrow sum, and for
// an AVG to its count. It returns the number of rows it added, all of them unless a row's value does
// not fit int64, its sum would overflow, or its chunk is not narrow; the
// caller then widens the state and adds the remaining rows.
//
// It needs no combining of a call's rows by group, as batchFillSum and
// batchFillAvg do before their wide adds: an int64 add costs no more than combining, and the
// rows of one group in a call reach the same cache line.
func (exec *sumAvgDecExec[A, S]) batchFillNarrowRows(offset int, groups []uint64, vec *vector.Vector) int {
	args, _, isConst := fixedAggregateInput[A](vec)
	return exec.fillNarrowArgs(offset, groups, args, vec, isConst)
}

// A nil vector indicates a non-NULL coefficient slice. The sum state
// still has its own NULLs until each group receives a value.
func (exec *sumAvgDecExec[A, S]) fillNarrowArgs(offset int, groups []uint64, args []A, vec *vector.Vector, isConst bool) int {
	if exec.isSum && !isConst && len(exec.state) <= narrowSumChunks && len(groups) >= len(exec.state) {
		if done, ok := exec.tryNarrowSum(offset, groups, args, vec); ok {
			return done
		}
	}
	hasNull := vec != nil && vec.HasNull()
	lastX := -1
	var sumVec *vector.Vector
	var sums, cnts []int64
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		row := offset + i
		if hasNull && vec.IsNull(uint64(row)) {
			continue
		}
		if isConst {
			row = 0
		}
		v, ok := narrowArg(args[row])
		if !ok {
			return i
		}
		g := grp - 1
		if x := int(g >> aggBatchSizeShift); x != lastX {
			sumVec = exec.state[x].vecs[0]
			if !isNarrow(sumVec) {
				return i
			}
			lastX = x
			sums = vector.MustFixedColNoTypeCheck[int64](sumVec)
			if !exec.isSum {
				cnts = vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
			}
		}
		y := g & aggBatchSizeMask
		if sumVec.IsNull(y) {
			// Only a SUM's sum starts NULL; an AVG's starts at 0.
			sumVec.UnsetNull(y)
			sums[y] = v
			continue
		}
		t, ok := addNarrow(sums[y], v)
		if !ok {
			return i
		}
		sums[y] = t
		if cnts != nil {
			cnts[y]++
		}
	}
	return len(groups)
}

// addDecimal64Sum adds v, one group's sum over count rows, to group (x, y) of
// a sumDecimal64FastExec state. A narrow chunk takes it when it and the new
// sum fit int64; otherwise the state is widened first. A Decimal128 sum of
// Decimal64 values cannot overflow, so the wide add is unchecked.
func (exec *sumDecimal64FastExec) addDecimal64Sum(x int, y uint64, v types.Decimal128, count int64) error {
	vec := exec.state[x].vecs[0]
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
	if isNarrow(vec) {
		if n, ok := narrow128(v.B0_63, v.B64_127); ok {
			sums := vector.MustFixedColNoTypeCheck[int64](vec)
			if t, ok := addNarrow(sums[y], n); ok {
				sums[y] = t
				cnts[y] += count
				return nil
			}
		}
		if err := exec.widenNarrowChunks(); err != nil {
			return err
		}
		vec = exec.state[x].vecs[0]
	}
	sums := chunkArr[types.Decimal128](vec)
	sums[y] = sums[y].Add128Unchecked(v)
	cnts[y] += count
	return nil
}

// batchFillNarrowRows is sumAvgDecExec.batchFillNarrowRows for a sumDecimal64FastExec: it
// adds each row straight to its group's narrow sum and count, and returns the
// number of rows added.
func (exec *sumDecimal64FastExec) batchFillNarrowRows(offset int, groups []uint64, vec *vector.Vector) int {
	vals := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
	constMask := -min(1, len(vals)-1)
	hasNull := vec.HasNull()
	lastX := -1
	var sums, cnts []int64
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		row := offset + i
		if hasNull && vec.IsNull(uint64(row)) {
			continue
		}
		g := grp - 1
		if x := int(g >> aggBatchSizeShift); x != lastX {
			sumVec := exec.state[x].vecs[0]
			if !isNarrow(sumVec) {
				return i
			}
			lastX = x
			sums = vector.MustFixedColNoTypeCheck[int64](sumVec)
			cnts = vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
		}
		y := g & aggBatchSizeMask
		t, ok := addNarrow(sums[y], int64(vals[row&constMask]))
		if !ok {
			return i
		}
		sums[y] = t
		cnts[y]++
	}
	return len(groups)
}
