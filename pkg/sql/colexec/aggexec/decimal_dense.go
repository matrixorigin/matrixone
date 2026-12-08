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

package aggexec

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// Group IDs already address a dense resident state. Small grouped aggregates
// can use them directly instead of constructing another hash table per call.
func (exec *sumDecimal64FastExec) batchFillDense(offset int, groups []uint64, vec *vector.Vector) error {
	if vec.IsConstNull() || len(groups) == 0 {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
	constMask := -min(1, len(vals)-1)
	hasNull := vec.HasNull()
	nulls := vec.GetNulls()
	var localSums [256]types.Decimal128
	var counts [256]int64
	var touched [256]uint8
	n := 0
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		row := offset + i
		if hasNull && nulls.Contains(uint64(row)) {
			continue
		}
		g := group - 1
		raw := vals[row&constMask]
		val := types.Decimal128{B0_63: uint64(raw), B64_127: uint64(int64(raw) >> 63)}
		if counts[g] == 0 {
			touched[n] = uint8(g)
			n++
			localSums[g] = val
		} else {
			localSums[g] = localSums[g].Add128Unchecked(val)
		}
		counts[g]++
	}
	sums := chunkArr[types.Decimal128](exec.state[0].vecs[0])
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])
	for _, g := range touched[:n] {
		sums[g] = sums[g].Add128Unchecked(localSums[g])
		cnts[g] += counts[g]
	}
	return nil
}

func (exec *sumAvgDecExec[A, S]) batchFillDense(offset int, groups []uint64, vec *vector.Vector) error {
	if vec.IsConstNull() || len(groups) == 0 {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	if done, err := exec.batchFillNarrow(offset, groups, vec); done {
		return err
	}
	if done, err := exec.batchFillDense192(offset, groups, vec, vals); done {
		return err
	}
	constMask := -min(1, len(vals)-1)
	scale := exec.aggInfo.argTypes[0].Scale
	hasNull := vec.HasNull()
	nulls := vec.GetNulls()
	var localSums [256]S
	var counts [256]int64
	var touched [256]uint8
	n := 0
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		row := offset + i
		if hasNull && nulls.Contains(uint64(row)) {
			continue
		}
		g := group - 1
		val := decimalStateFromArg[A, S](vals[row&constMask], scale)
		if counts[g] == 0 {
			touched[n] = uint8(g)
			n++
			localSums[g] = val
		} else if exec.localAddSafe {
			localSums[g] = decimalStateAddUnchecked(localSums[g], val)
		} else {
			var err error
			if localSums[g], err = decimalStateAdd(localSums[g], val); err != nil {
				return err
			}
		}
		counts[g]++
	}
	sums := chunkArr[S](exec.state[0].vecs[0])
	sumVec := exec.state[0].vecs[0]
	if exec.isSum {
		for _, g := range touched[:n] {
			if sumVec.IsNull(uint64(g)) {
				sumVec.UnsetNull(uint64(g))
				sums[g] = localSums[g]
			} else {
				var err error
				if sums[g], err = decimalStateAdd(sums[g], localSums[g]); err != nil {
					return err
				}
			}
		}
	} else {
		cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])
		for _, g := range touched[:n] {
			var err error
			if sums[g], err = decimalStateAdd(sums[g], localSums[g]); err != nil {
				return err
			}
			cnts[g] += counts[g]
		}
	}
	return nil
}

// batchFillNarrow is batchFillDense for decimal arguments whose values and
// per-group sums over the call fit int64, whatever their declared type: it
// sums them in a narrowDense and adds each group's total to the state once,
// with the same checked add the general loop uses for its local sums. It
// returns false, before changing any state, when the call does not qualify
// or a value or sum does not fit; the caller then takes its general path.
func (exec *sumAvgDecExec[A, S]) batchFillNarrow(offset int, groups []uint64, vec *vector.Vector) (bool, error) {
	return exec.batchFillNarrowCounted(offset, groups, vec, nil)
}

// batchFillNarrowCounted is batchFillNarrow taking each group's row count
// from counts, when it is not nil, for a Decimal64 argument.
func (exec *sumAvgDecExec[A, S]) batchFillNarrowCounted(offset int, groups []uint64, vec *vector.Vector, counts *[RowCountSlots]int64) (bool, error) {
	if !narrowDenseApplies(exec.state, vec.HasNull()) {
		return false, nil
	}
	vals := vector.MustFixedColNoTypeCheck[A](vec)
	constMask := -min(1, len(vals)-1)
	var d narrowDense
	var fits bool
	// Integer arguments keep their own executors' paths.
	switch args := any(vals).(type) {
	case []types.Decimal64:
		fits = d.fillDecimal64(groups, args, offset, constMask, counts)
	case []types.Decimal128:
		fits = d.addDecimal128(groups, args, offset, constMask)
	case []types.Decimal256:
		fits = d.addDecimal256(groups, args, offset, constMask)
	}
	if !fits {
		return false, nil
	}
	return true, exec.foldNarrow(&d)
}

// foldNarrow adds each group's total in d to its state, with the same
// checked add the general loop uses for its local sums.
func (exec *sumAvgDecExec[A, S]) foldNarrow(d *narrowDense) error {
	sumVec := exec.state[0].vecs[0]
	sums := chunkArr[S](sumVec)
	var cnts []int64
	if !exec.isSum {
		cnts = vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])
	}
	for g := 1; g <= int(exec.state[0].length); g++ {
		lo, hi, count := d.total(g)
		if count == 0 {
			continue
		}
		y := uint64(g - 1)
		total := decimalStateFromArg[types.Decimal128, S](types.Decimal128{B0_63: lo, B64_127: hi}, 0)
		if exec.isSum && sumVec.IsNull(y) {
			sumVec.UnsetNull(y)
			sums[y] = total
			continue
		}
		var err error
		if sums[y], err = decimalStateAdd(sums[y], total); err != nil {
			return err
		}
		if cnts != nil {
			cnts[y] += count
		}
	}
	return nil
}

// denseSum192 is one group's sum over a BatchFill call, as a 192-bit two's
// complement integer: lo and hi are its low 128 bits and top the rest. Every
// value added is at most 2^127 in magnitude, so even 2^63 of them stay within
// 2^190 and the sum never overflows: the row loop needs no check.
type denseSum192 struct {
	lo, hi uint64
	top    int64
	count  int64
}

// add adds the signed 128-bit value hi:lo.
func (s *denseSum192) add(lo, hi uint64) {
	var carry uint64
	s.lo, carry = bits.Add64(s.lo, lo, 0)
	s.hi, carry = bits.Add64(s.hi, hi, carry)
	s.top += int64(carry) + int64(hi)>>63
	s.count++
}

// decimal256 sign-extends the sum to 256 bits.
func (s *denseSum192) decimal256() types.Decimal256 {
	return types.Decimal256{
		B0_63:    s.lo,
		B64_127:  s.hi,
		B128_191: uint64(s.top),
		B192_255: uint64(s.top >> 63),
	}
}

// batchFillDense192 is batchFillDense for a Decimal256 state whose arguments
// fit 128 bits: Decimal128 arguments, and Decimal256 arguments whose summed
// values all do. It sums each group's rows exactly, as the general loop does
// when its local sums do not overflow, so it adds the same totals to the state
// and fails the call when one overflows it. It returns false, before changing
// any state, when it does not apply.
func (exec *sumAvgDecExec[A, S]) batchFillDense192(offset int, groups []uint64, vec *vector.Vector, vals []A) (bool, error) {
	var state S
	if _, ok := any(state).(types.Decimal256); !ok {
		return false, nil
	}
	var np *bitmap.Bitmap
	if vec.HasNull() {
		np = vec.GetNulls().GetBitmap()
	}
	constMask := -min(1, len(vals)-1)
	// BatchFill takes this path only for at most 256 groups. Few groups take
	// a smaller buffer: each call zeroes it, and the group operator's calls
	// are at most 256 rows.
	var local []denseSum192
	if n := exec.state[0].length; n <= 16 {
		var buf [16]denseSum192
		local = buf[:n]
	} else {
		var buf [256]denseSum192
		local = buf[:n]
	}
	switch args := any(vals).(type) {
	case []types.Decimal128:
		sumDecimal128Dense(local, offset, groups, args, constMask, np)
	case []types.Decimal256:
		if !sumDecimal256Dense(local, offset, groups, args, constMask, np) {
			return false, nil
		}
	default:
		return false, nil
	}
	return true, exec.addDenseSums192(local)
}

// addDenseSums192 adds each group's sum over the call to the state, once.
func (exec *sumAvgDecExec[A, S]) addDenseSums192(local []denseSum192) error {
	sumVec := exec.state[0].vecs[0]
	sums := chunkArr[types.Decimal256](sumVec)
	var cnts []int64
	if !exec.isSum {
		cnts = vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])
	}
	for g := range local {
		s := &local[g]
		if s.count == 0 {
			continue
		}
		if exec.isSum && sumVec.IsNull(uint64(g)) {
			sumVec.UnsetNull(uint64(g))
			sums[g] = s.decimal256()
			continue
		}
		var err error
		if sums[g], err = sums[g].Add256(s.decimal256()); err != nil {
			return err
		}
		if cnts != nil {
			cnts[g] += s.count
		}
	}
	return nil
}

// sumDecimal128Dense adds each matched non-null row to its group's sum.
func sumDecimal128Dense(sums []denseSum192, offset int, groups []uint64, vals []types.Decimal128, constMask int, np *bitmap.Bitmap) {
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		row := offset + i
		if np != nil && np.Contains(uint64(row)) {
			continue
		}
		v := &vals[row&constMask]
		sums[group-1].add(v.B0_63, v.B64_127)
	}
}

// sumDecimal256Dense is sumDecimal128Dense over the low 128 bits of each
// value. It stops and returns false at the first summed value that does not
// fit 128 bits, that is, whose high 128 bits are not the sign extension of
// its low 128 bits.
func sumDecimal256Dense(sums []denseSum192, offset int, groups []uint64, vals []types.Decimal256, constMask int, np *bitmap.Bitmap) bool {
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		row := offset + i
		if np != nil && np.Contains(uint64(row)) {
			continue
		}
		v := &vals[row&constMask]
		sign := uint64(int64(v.B64_127) >> 63)
		if v.B128_191 != sign || v.B192_255 != sign {
			return false
		}
		sums[group-1].add(v.B0_63, v.B64_127)
	}
	return true
}
