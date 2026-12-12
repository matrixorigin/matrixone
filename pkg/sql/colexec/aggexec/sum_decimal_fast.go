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

// Specialized non-generic SUM/AVG executors for Decimal64 and Decimal128 inputs.
// Eliminates interface boxing, type switches, and per-add overflow checks.

import (
	"encoding/binary"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// The public dispatcher sends SUM/AVG operations whose result requires
// Decimal256 to newSumAvgDecExec. Keep the explicitly Decimal128 fast
// executors internally self-consistent as well: their state and their SUM
// result must both describe the Decimal128 values they physically store.
// This also keeps direct fast-executor tests useful for the checked
// Decimal128 overflow paths.
func decimal128FastSumType(param, sumType types.Type) types.Type {
	if sumType.Oid == types.T_decimal256 {
		return types.New(types.T_decimal128, maxDecimal128Precision, param.Scale)
	}
	return sumType
}

// ---- Decimal64 SUM/AVG ----

type sumDecimal64FastExec struct {
	*aggExec
	isSum bool
}

func (exec *sumDecimal64FastExec) addWindowRow(row int, vectors []*vector.Vector) error {
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	vec := vectors[0]
	if windowRowIsNull(vec, row) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	raw := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)[row]
	value := types.Decimal128{B0_63: uint64(raw), B64_127: uint64(int64(raw) >> 63)}
	sums := chunkArr[types.Decimal128](exec.state[0].vecs[0])
	sums[0] = sums[0].Add128Unchecked(value)
	vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])[0]++
	return nil
}

func (exec *sumDecimal64FastExec) removeWindowRow(row int, vectors []*vector.Vector) error {
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	vec := vectors[0]
	if windowRowIsNull(vec, row) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])
	if cnts[0] <= 0 {
		return moerr.NewInternalErrorNoCtx("sliding SUM/AVG state is empty")
	}
	raw := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)[row]
	value := types.Decimal128{B0_63: uint64(raw), B64_127: uint64(int64(raw) >> 63)}
	sums := chunkArr[types.Decimal128](exec.state[0].vecs[0])
	sums[0] = sums[0].Add128Unchecked(value.Minus())
	cnts[0]--
	if cnts[0] == 0 {
		sums[0] = types.Decimal128{}
	}
	return nil
}

// sumDecimal64FastDef is SUM or AVG of a DECIMAL64 whose SUM is a
// DECIMAL128. The state is the sum and the count of each group: the count
// says whether a SUM has a value, and divides an AVG. Sums are kept in int64
// until one does not fit (narrow_state.go).
func sumDecimal64FastDef(isSum bool, param types.Type) *AggregateDef {
	fastSumTyp := decimal128FastSumType(param, SumReturnType([]types.Type{param}))
	rt := fastSumTyp
	if !isSum {
		rt = AvgReturnType([]types.Type{param})
	}
	kernel := func(s *States) sumDecimal64FastExec {
		return sumDecimal64FastExec{aggExec: s.ae, isSum: isSum}
	}
	return &AggregateDef{
		Name:   "sum_decimal64_fast",
		Args:   []types.Type{param},
		Result: rt,
		State: []StateColumn{
			{Type: fastSumTyp, Init: InitZero},
			{Type: types.T_int64.ToType(), Init: InitZero},
		},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			exec := kernel(s)
			if len(groups) == 1 {
				return exec.Fill(int(groups[0])-1, offset, args)
			}
			return exec.BatchFill(offset, groups, args)
		},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			exec := kernel(dst)
			return exec.BatchMerge(src.ae, srcOffset, groups)
		},
		Final: func(s *States, chunk int, out *vector.Vector) error {
			return sumCountFinal(s.ae, isSum, chunk, out)
		},
		Kernels: AggregateKernels{
			StepGroup: func(s *States, group uint64, offset, n int, args []*vector.Vector) error {
				exec := kernel(s)
				return exec.bulkFillRange(group, offset, n, args)
			},
			StepCounted: func(s *States, offset int, groups []uint64, args []*vector.Vector, counts *[RowCountSlots]int64) error {
				exec := kernel(s)
				return exec.BatchFillCounted(offset, groups, args, counts)
			},
			PrefersInt64: func(s *States) bool {
				exec := kernel(s)
				return exec.PrefersInt64Input()
			},
			StepInt64: func(s *States, offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error {
				exec := kernel(s)
				return exec.BatchFillInt64(offset, groups, vals, counts)
			},
			SlidingAdd: func(s *States, row int, args []*vector.Vector, _ *int64) error {
				exec := kernel(s)
				return exec.addWindowRow(row, args)
			},
			SlidingRemove: func(s *States, row int, args []*vector.Vector, _ *int64) error {
				exec := kernel(s)
				return exec.removeWindowRow(row, args)
			},
		},
		Props: AggregateProps{NarrowState: true},
	}
}

// sumCountFinal appends the SUM or AVG of each group of a chunk whose state
// is a DECIMAL128 sum and a count.
func sumCountFinal(ae *aggExec, isSum bool, chunk int, out *vector.Vector) error {
	st := &ae.state[chunk]
	sums := vector.MustFixedColNoTypeCheck[types.Decimal128](st.vecs[0])
	cnts := vector.MustFixedColNoTypeCheck[int64](st.vecs[1])
	scale, resultType := ae.argTypes[0].Scale, ae.retType
	return appendFinal(out, int(st.length), func(j int) (types.Decimal128, bool, error) {
		if cnts[j] == 0 {
			return types.Decimal128{}, false, nil
		}
		if isSum {
			return sums[j], true, nil
		}
		avg, err := decAvg[types.Decimal128](sums[j], cnts[j], scale, resultType)
		return avg, true, err
	})
}

func (exec *sumDecimal64FastExec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	vec := vectors[0]
	if groupIndex == -1 || vec.IsNull(uint64(row)) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	x, y := groupIndex>>aggBatchSizeShift, uint64(groupIndex)&aggBatchSizeMask
	raw := vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, row)
	value := types.Decimal128{B0_63: uint64(raw), B64_127: uint64(int64(raw) >> 63)}
	sums := chunkArr[types.Decimal128](exec.state[x].vecs[0])
	sums[y] = sums[y].Add128Unchecked(value)
	vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])[y]++
	return nil
}

// bulkFillRange adds rows offset to offset+n-1 to the zero-based group.
func (exec *sumDecimal64FastExec) bulkFillRange(g uint64, offset, n int, vectors []*vector.Vector) error {
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	vec := vectors[0]
	if vec.IsConstNull() || n == 0 {
		return nil
	}

	vals := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
	constMask := -min(1, len(vals)-1)
	hasNull := vec.HasNull()
	var np *bitmap.Bitmap
	if hasNull {
		np = vec.GetNulls().GetBitmap()
	}

	x := int(g >> aggBatchSizeShift)
	y := g & aggBatchSizeMask
	sums := chunkArr[types.Decimal128](exec.state[x].vecs[0])
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])

	var localSum types.Decimal128
	var localCnt int64
	for i := offset; i < offset+n; i++ {
		if hasNull && np.Contains(uint64(i)) {
			continue
		}
		raw := vals[i&constMask]
		val := types.Decimal128{B0_63: uint64(raw), B64_127: uint64(int64(raw) >> 63)}
		if localCnt == 0 {
			localSum = val
		} else {
			localSum = localSum.Add128Unchecked(val)
		}
		localCnt++
	}
	if localCnt == 0 {
		return nil
	}
	sums[y] = sums[y].Add128Unchecked(localSum)
	cnts[y] += localCnt
	return nil
}

func (exec *sumDecimal64FastExec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if vectors[0].IsConst() && vectors[0].IsConstNull() {
		return nil
	}
	if done, err := exec.batchFillNarrowCounted(offset, groups, vectors[0], nil); done {
		return err
	}
	// Keep the original general-path frame unchanged. Small admitted states
	// can use their dense group IDs as direct local accumulator indices.
	if len(exec.state) == 1 && exec.state[0].length > 0 && exec.state[0].length <= 256 {
		return exec.batchFillDenseGroups(offset, groups, vectors)
	}
	return exec.batchFill(offset, groups, vectors)
}

// BatchFillCounted is BatchFill taking the rows of each group from counts
// on its narrow path.
func (exec *sumDecimal64FastExec) BatchFillCounted(offset int, groups []uint64, vectors []*vector.Vector, counts *[RowCountSlots]int64) error {
	if !vectors[0].IsConstNull() {
		if done, err := exec.batchFillNarrowCounted(offset, groups, vectors[0], counts); done {
			return err
		}
	}
	return exec.BatchFill(offset, groups, vectors)
}

// batchFillNarrow sums the call in int64 (narrowDense) and adds each group's
// total to its Decimal128 state once. It returns false, before changing any
// state, when the call does not qualify or a sum overflows int64; the caller
// then takes its general path, which adds the same totals.
func (exec *sumDecimal64FastExec) batchFillNarrow(offset int, groups []uint64, vec *vector.Vector) (bool, error) {
	return exec.batchFillNarrowCounted(offset, groups, vec, nil)
}

// batchFillNarrowCounted is batchFillNarrow taking each group's row count
// from counts when it is not nil.
func (exec *sumDecimal64FastExec) batchFillNarrowCounted(offset int, groups []uint64, vec *vector.Vector, counts *[RowCountSlots]int64) (bool, error) {
	if !narrowDenseApplies(exec.state, vec.HasNull()) {
		return false, nil
	}
	vals := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
	var d narrowDense
	if !d.fillDecimal64(groups, vals, offset, -min(1, len(vals)-1), counts) {
		return false, nil
	}
	return true, exec.foldNarrow(&d)
}

// foldNarrow adds each group's total in d to its state.
func (exec *sumDecimal64FastExec) foldNarrow(d *narrowDense) error {
	for g := 1; g <= int(exec.state[0].length); g++ {
		lo, hi, count := d.total(g)
		if count == 0 {
			continue
		}
		if err := exec.addDecimal64Sum(0, uint64(g-1), types.Decimal128{B0_63: lo, B64_127: hi}, count); err != nil {
			return err
		}
	}
	return nil
}

func (exec *sumDecimal64FastExec) batchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if len(exec.state) == 1 && exec.state[0].length <= 256 {
		return exec.batchFillDense(offset, groups, vectors[0])
	}
	if exec.mayHoldNarrow {
		done := exec.batchFillNarrowRows(offset, groups, vectors[0])
		if done == len(groups) {
			return nil
		}
		if err := exec.widenNarrowChunks(); err != nil {
			return err
		}
		offset, groups = offset+done, groups[done:]
	}
	vec := vectors[0]
	vals := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
	constMask := -min(1, len(vals)-1)
	hasNull := vec.HasNull()
	var np *bitmap.Bitmap
	if hasNull {
		np = vec.GetNulls().GetBitmap()
	}

	const maxSlots = 255
	var slotOf [256]uint8
	var localSums [maxSlots]types.Decimal128
	var localCnts [maxSlots]int64
	var localGrps [maxSlots]uint64
	nSlots := 0
	for i := 0; i < len(slotOf); i += 8 {
		binary.LittleEndian.PutUint64(slotOf[i:i+8], ^uint64(0))
	}
	fallbackLastX := -1
	var fallbackSums []types.Decimal128
	var fallbackCnts []int64

	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		idx := i + offset
		if hasNull && np.Contains(uint64(idx)) {
			continue
		}
		g := grp - 1
		raw := vals[idx&constMask]
		val := types.Decimal128{B0_63: uint64(raw), B64_127: uint64(int64(raw) >> 63)}
		// Once the local table is full, probing it can scan nearly all 256
		// slots per row. Direct updates still compose with the deferred scatter
		// below, including when the group already has a local entry.
		if nSlots >= maxSlots {
			x := int(g >> aggBatchSizeShift)
			y := g & aggBatchSizeMask
			if x != fallbackLastX {
				fallbackLastX = x
				fallbackSums = chunkArr[types.Decimal128](exec.state[x].vecs[0])
				fallbackCnts = vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
			}
			fallbackSums[y] = fallbackSums[y].Add128Unchecked(val)
			fallbackCnts[y]++
			continue
		}

		for h := uint8(g) ^ uint8(g>>8); ; h++ {
			s := slotOf[h]
			if s == 0xFF {
				slotOf[h] = uint8(nSlots)
				localGrps[nSlots] = g
				localSums[nSlots] = val
				localCnts[nSlots] = 1
				nSlots++
				break
			}
			if localGrps[s] == g {
				localSums[s] = localSums[s].Add128Unchecked(val)
				localCnts[s]++
				break
			}
		}
	}

	lastX := -1
	var sums []types.Decimal128
	var cnts []int64
	for s := 0; s < nSlots; s++ {
		g := localGrps[s]
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			sums = chunkArr[types.Decimal128](exec.state[x].vecs[0])
			cnts = vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
		}
		y := g & aggBatchSizeMask
		sums[y] = sums[y].Add128Unchecked(localSums[s])
		cnts[y] += localCnts[s]
	}
	return nil
}

func (exec *sumDecimal64FastExec) batchFillDenseGroups(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	vals := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
	constMask := -min(1, len(vals)-1)
	var np *bitmap.Bitmap
	if vec.HasNull() {
		np = vec.GetNulls().GetBitmap()
	}

	var localSums [256]types.Decimal128
	var localCnts [256]int64
	var touched [256]uint8
	nTouched := 0
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		idx := i + offset
		if np != nil && np.Contains(uint64(idx)) {
			continue
		}
		g := grp - 1
		raw := vals[idx&constMask]
		value := types.Decimal128{B0_63: uint64(raw), B64_127: uint64(int64(raw) >> 63)}
		if localCnts[g] == 0 {
			touched[nTouched] = uint8(g)
			nTouched++
			localSums[g] = value
		} else {
			localSums[g] = localSums[g].Add128Unchecked(value)
		}
		localCnts[g]++
	}

	for _, g := range touched[:nTouched] {
		if err := exec.addDecimal64Sum(0, uint64(g), localSums[g], localCnts[g]); err != nil {
			return err
		}
	}
	return nil
}

func (exec *sumDecimal64FastExec) BatchMerge(other *aggExec, offset int, groups []uint64) error {
	if err := exec.widenIfNarrow(); err != nil {
		return err
	}
	if err := other.widenIfNarrow(); err != nil {
		return err
	}

	lastX1, lastX2 := -1, -1
	var sums1 []types.Decimal128
	var sums2 []types.Decimal128
	var cnts1, cnts2 []int64
	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}

		g1 := grp - 1
		g2 := uint64(offset + i)
		x1 := int(g1 >> aggBatchSizeShift)
		x2 := int(g2 >> aggBatchSizeShift)
		if x1 != lastX1 {
			lastX1 = x1
			sums1 = chunkArr[types.Decimal128](exec.state[x1].vecs[0])
			cnts1 = vector.MustFixedColNoTypeCheck[int64](exec.state[x1].vecs[1])
		}
		if x2 != lastX2 {
			lastX2 = x2
			sums2 = chunkRows[types.Decimal128](other.state[x2].vecs[0])
			cnts2 = vector.MustFixedColNoTypeCheck[int64](other.state[x2].vecs[1])
		}
		y1 := g1 & aggBatchSizeMask
		y2 := g2 & aggBatchSizeMask

		sums1[y1] = sums1[y1].Add128Unchecked(sums2[y2])
		cnts1[y1] += cnts2[y2]
	}
	return nil
}

// ---- Decimal128 SUM/AVG ----

type sumDecimal128FastExec struct {
	*aggExec
	isSum         bool
	overflowCheck bool // true when input precision > 28 (SUM can overflow)
}

// sumDecimal128FastDef is SUM or AVG of a DECIMAL128 whose SUM is a
// DECIMAL128, with the state of sumDecimal64FastDef.
func sumDecimal128FastDef(isSum bool, param types.Type) *AggregateDef {
	fastSumTyp := decimal128FastSumType(param, SumReturnType([]types.Type{param}))
	rt := fastSumTyp
	if !isSum {
		rt = AvgReturnType([]types.Type{param})
	}
	// Width <= 28: max input value ~ 10^28; overflow requires ~17 billion
	// rows per group. Width > 28: overflow is reachable with fewer rows, so
	// use checked Add128.
	overflowCheck := param.Width > 28
	kernel := func(s *States) sumDecimal128FastExec {
		return sumDecimal128FastExec{aggExec: s.ae, isSum: isSum, overflowCheck: overflowCheck}
	}
	return &AggregateDef{
		Name:   "sum_decimal128_fast",
		Args:   []types.Type{param},
		Result: rt,
		State: []StateColumn{
			{Type: fastSumTyp, Init: InitZero},
			{Type: types.T_int64.ToType(), Init: InitZero},
		},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			exec := kernel(s)
			if len(groups) == 1 {
				return exec.Fill(int(groups[0])-1, offset, args)
			}
			return exec.BatchFill(offset, groups, args)
		},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			exec := kernel(dst)
			return exec.BatchMerge(src.ae, srcOffset, groups)
		},
		Final: func(s *States, chunk int, out *vector.Vector) error {
			return sumCountFinal(s.ae, isSum, chunk, out)
		},
		Kernels: AggregateKernels{
			StepGroup: func(s *States, group uint64, offset, n int, args []*vector.Vector) error {
				exec := kernel(s)
				return exec.bulkFillRange(group, offset, n, args)
			},
			PrefersInt64: func(s *States) bool {
				exec := kernel(s)
				return exec.PrefersInt64Input()
			},
			StepInt64: func(s *States, offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error {
				exec := kernel(s)
				return exec.BatchFillInt64(offset, groups, vals, counts)
			},
		},
	}
}

func (exec *sumDecimal128FastExec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if groupIndex == -1 || vec.IsNull(uint64(row)) {
		return nil
	}
	if vec.IsConst() {
		row = 0
	}
	x, y := groupIndex>>aggBatchSizeShift, uint64(groupIndex)&aggBatchSizeMask
	value := vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, row)
	sums := chunkArr[types.Decimal128](exec.state[x].vecs[0])
	if exec.overflowCheck {
		var err error
		if sums[y], err = sums[y].Add128(value); err != nil {
			return err
		}
	} else {
		sums[y] = sums[y].Add128Unchecked(value)
	}
	vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])[y]++
	return nil
}

// bulkFillRange adds rows offset to offset+n-1 to the zero-based group.
func (exec *sumDecimal128FastExec) bulkFillRange(g uint64, offset, n int, vectors []*vector.Vector) error {
	vec := vectors[0]
	if vec.IsConstNull() || n == 0 {
		return nil
	}

	vals := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
	constMask := -min(1, len(vals)-1)
	hasNull := vec.HasNull()
	var np *bitmap.Bitmap
	if hasNull {
		np = vec.GetNulls().GetBitmap()
	}
	checked := exec.overflowCheck

	x := int(g >> aggBatchSizeShift)
	y := g & aggBatchSizeMask
	sums := chunkArr[types.Decimal128](exec.state[x].vecs[0])
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])

	var localSum types.Decimal128
	var localCnt int64
	for i := offset; i < offset+n; i++ {
		if hasNull && np.Contains(uint64(i)) {
			continue
		}
		val := vals[i&constMask]
		if localCnt == 0 {
			localSum = val
		} else {
			if checked {
				var err error
				if localSum, err = localSum.Add128(val); err != nil {
					return err
				}
			} else {
				localSum = localSum.Add128Unchecked(val)
			}
		}
		localCnt++
	}
	if localCnt == 0 {
		return nil
	}
	if checked {
		var err error
		if sums[y], err = sums[y].Add128(localSum); err != nil {
			return err
		}
	} else {
		sums[y] = sums[y].Add128Unchecked(localSum)
	}
	cnts[y] += localCnt
	return nil
}

func (exec *sumDecimal128FastExec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if done, err := exec.batchFillNarrow(offset, groups, vectors[0]); done {
		return err
	}
	return exec.batchFill(offset, groups, vectors)
}

// batchFillNarrow is sumDecimal64FastExec.batchFillNarrow for Decimal128
// arguments whose values fit int64. It adds each group's total with the
// overflow check batchFill applies to its local sums.
func (exec *sumDecimal128FastExec) batchFillNarrow(offset int, groups []uint64, vec *vector.Vector) (bool, error) {
	if vec.IsConstNull() || !narrowDenseApplies(exec.state, vec.HasNull()) {
		return false, nil
	}
	vals := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
	var d narrowDense
	if !d.addDecimal128(groups, vals, offset, -min(1, len(vals)-1)) {
		return false, nil
	}
	return true, exec.foldNarrow(&d)
}

// foldNarrow adds each group's total in d to its state, with the overflow
// check batchFill applies to its local sums.
func (exec *sumDecimal128FastExec) foldNarrow(d *narrowDense) error {
	sums := chunkArr[types.Decimal128](exec.state[0].vecs[0])
	cnts := vector.MustFixedColNoTypeCheck[int64](exec.state[0].vecs[1])
	for g := 1; g <= int(exec.state[0].length); g++ {
		lo, hi, count := d.total(g)
		if count == 0 {
			continue
		}
		total := types.Decimal128{B0_63: lo, B64_127: hi}
		if exec.overflowCheck {
			var err error
			if sums[g-1], err = sums[g-1].Add128(total); err != nil {
				return err
			}
		} else {
			sums[g-1] = sums[g-1].Add128Unchecked(total)
		}
		cnts[g-1] += count
	}
	return nil
}

func (exec *sumDecimal128FastExec) batchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	vec := vectors[0]
	if vec.IsConstNull() {
		return nil
	}
	vals := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
	constMask := -min(1, len(vals)-1)
	hasNull := vec.HasNull()
	var np *bitmap.Bitmap
	if hasNull {
		np = vec.GetNulls().GetBitmap()
	}
	checked := exec.overflowCheck

	const maxSlots = 255
	var slotOf [256]uint8
	var localSums [maxSlots]types.Decimal128
	var localCnts [maxSlots]int64
	var localGrps [maxSlots]uint64
	nSlots := 0
	for i := range slotOf {
		slotOf[i] = 0xFF
	}

	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}
		idx := i + offset
		if hasNull && np.Contains(uint64(idx)) {
			continue
		}
		g := grp - 1
		val := vals[idx&constMask]

		for h := uint8(g) ^ uint8(g>>8); ; h++ {
			s := slotOf[h]
			if s == 0xFF {
				if nSlots >= maxSlots {
					x := int(g >> aggBatchSizeShift)
					y := g & aggBatchSizeMask
					sums := chunkArr[types.Decimal128](exec.state[x].vecs[0])
					if checked {
						var err error
						if sums[y], err = sums[y].Add128(val); err != nil {
							return err
						}
					} else {
						sums[y] = sums[y].Add128Unchecked(val)
					}
					vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])[y]++
					break
				}
				slotOf[h] = uint8(nSlots)
				localGrps[nSlots] = g
				localSums[nSlots] = val
				localCnts[nSlots] = 1
				nSlots++
				break
			}
			if localGrps[s] == g {
				if checked {
					var err error
					if localSums[s], err = localSums[s].Add128(val); err != nil {
						return err
					}
				} else {
					localSums[s] = localSums[s].Add128Unchecked(val)
				}
				localCnts[s]++
				break
			}
		}
	}

	lastX := -1
	var sums []types.Decimal128
	var cnts []int64
	for s := 0; s < nSlots; s++ {
		g := localGrps[s]
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			sums = chunkArr[types.Decimal128](exec.state[x].vecs[0])
			cnts = vector.MustFixedColNoTypeCheck[int64](exec.state[x].vecs[1])
		}
		y := g & aggBatchSizeMask
		if checked {
			var err error
			if sums[y], err = sums[y].Add128(localSums[s]); err != nil {
				return err
			}
		} else {
			sums[y] = sums[y].Add128Unchecked(localSums[s])
		}
		cnts[y] += localCnts[s]
	}
	return nil
}

func (exec *sumDecimal128FastExec) BatchMerge(other *aggExec, offset int, groups []uint64) error {

	for i, grp := range groups {
		if grp == GroupNotMatched {
			continue
		}

		x1, y1 := exec.getXY(grp - 1)
		x2, y2 := other.getXY(uint64(i) + uint64(offset))
		sums1 := vector.MustFixedColNoTypeCheck[types.Decimal128](exec.state[x1].vecs[0])
		sums2 := vector.MustFixedColNoTypeCheck[types.Decimal128](other.state[x2].vecs[0])
		cnts1 := vector.MustFixedColNoTypeCheck[int64](exec.state[x1].vecs[1])
		cnts2 := vector.MustFixedColNoTypeCheck[int64](other.state[x2].vecs[1])

		if exec.overflowCheck {
			var err error
			sums1[y1], err = sums1[y1].Add128(sums2[y2])
			if err != nil {
				return err
			}
		} else {
			sums1[y1] = sums1[y1].Add128Unchecked(sums2[y2])
		}
		cnts1[y1] += cnts2[y2]
	}
	return nil
}
