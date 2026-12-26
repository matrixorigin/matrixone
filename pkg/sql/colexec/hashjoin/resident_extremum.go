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
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Borrowed from a directly consuming Group for one synchronous ChildrenCall.
type residentExtremum struct {
	groups hashmap.Iterator
	agg    aggexec.GroupAggFuncExec
	value  int32
	rows   int
}

// CallWithExtremum may feed repeated matches straight to the caller's MIN/MAX.
// Only real build matches may reach Group, including on first occurrence.
func (hashJoin *HashJoin) CallWithExtremum(proc *process.Process, analyzer process.Analyzer, key, arg *plan.Expr, groups hashmap.Iterator, agg aggexec.GroupAggFuncExec) (vm.CallResult, int, error) {
	if value, ok := hashJoin.extremumColumn(key, arg); ok {
		hashJoin.extremum = residentExtremum{groups: groups, agg: agg, value: value}
		defer func() { hashJoin.extremum = residentExtremum{} }()
	}
	result, err := vm.ChildrenCall(hashJoin, proc, analyzer)
	return result, hashJoin.extremum.rows, err
}

func (hashJoin *HashJoin) extremumColumn(key, arg *plan.Expr) (int32, bool) {
	if !hashJoin.IsRightOuter() || !hashJoin.IsRightJoin || !hashJoin.HashOnPK || hashJoin.NonEqCond != nil || hashJoin.IsShuffle || hashJoin.recursiveProbe ||
		hashJoin.JoinDiagnostic != nil || hashJoin.OwnsConstantFilterDiagnostics || hashJoin.CanSkipProbe ||
		len(hashJoin.EqConds) != 2 || len(hashJoin.EqConds[0]) != 1 || len(hashJoin.EqConds[1]) != 1 ||
		key.GetCol() == nil || arg.GetCol() == nil || !types.T(key.Typ.Id).IsInteger() {
		return 0, false
	}
	k, v := key.GetCol().ColPos, arg.GetCol().ColPos
	if k < 0 || v < 0 || int(k) >= len(hashJoin.ResultCols) || int(v) >= len(hashJoin.ResultCols) {
		return 0, false
	}
	probe, build := hashJoin.EqConds[0][0], hashJoin.EqConds[1][0]
	value := hashJoin.ResultCols[v]
	return value.Pos, probe.GetCol() != nil && build.GetCol() != nil && probe.Typ.Id == key.Typ.Id && build.Typ.Id == key.Typ.Id &&
		hashJoin.ResultCols[k] == colexec.NewResultPos(1, build.GetCol().ColPos) && value.Rel == 0 && value.Pos >= 0
}

// During probe, a group in this worker can only have come from a prior
// match on this build. Its match bit is already set. Finalization has not
// emitted any null-extended rows. Never carry this proof across partitions.
func (hashJoin *HashJoin) probeExtremum(result *vm.CallResult) error {
	ctr, e := &hashJoin.ctr, &hashJoin.extremum
	if ctr.spillEngine != nil || ctr.itr == nil || !ctr.probeHashOnPK || ctr.lastIdx != 0 || ctr.probeState != psNextBatch ||
		ctr.leftBat.HasSelection() || int(e.value) >= len(ctr.leftBat.Vecs) || len(ctr.eqCondVecs) != 1 {
		return nil
	}
	key := ctr.eqCondVecs[0]
	args := ctr.leftBat.Vecs[e.value : e.value+1]
	if key.IsDict() || key.IsConstNull() || args[0].IsDict() {
		return nil
	}
	n := ctr.leftBat.RowCount()
	if n > colexec.DefaultBatchSize || key.Length() != n || args[0].Length() != n {
		return nil
	}
	for e.groups != nil && ctr.lastIdx < n {
		offset := ctr.lastIdx
		size := min(hashmap.UnitLimit, n-offset)
		// Each hit avoids materializing a key and a measure. Each hole
		// can require another key probe. Stop when the latter outnumber
		// or tie the saved values, or when the join finds any new group.
		minHits := size/3 + 1 // 2 * hits > size - hits
		ids, hits, err := hashmap.FindInIntSubset(e.groups, ctr.itr, offset, size, minHits, ctr.eqCondVecs)
		if err != nil {
			return err
		}
		if ids == nil {
			break
		}
		if err = e.agg.PreflightBatchFill(offset, ids, args); err != nil {
			if mpool.IsRetryableAllocationCapacity(err) {
				return nil
			}
			return err
		}
		if err = e.agg.BatchFill(offset, ids, args); err != nil {
			return err
		}
		e.rows += hits
		ctr.lastIdx += size
	}
	if ctr.lastIdx == 0 && n > hashmap.UnitLimit && n <= ctr.maxOutputRows() && len(hashJoin.ResultCols) == 2 &&
		ctr.probeTrackBuildMatches && ctr.rightRowsMatched != nil && !ctr.checkProbeArea && !ctr.checkBuildArea && !key.IsConst() && !key.HasNull() {
		return hashJoin.projectMatchingRuns(result, key, args[0])
	}
	return nil
}

// A new key need not force a copy when the whole projection is equal to
// the probe. Verify one row per run using the real join map. Only after all
// runs match can we publish the bitmap and lend both vectors to Group
// until the next child call. The probe input retains ownership.
// Unmatched build rows still go through SyncBitmap and Finalize.
func (hashJoin *HashJoin) projectMatchingRuns(result *vm.CallResult, key, value *vector.Vector) error {
	ctr := &hashJoin.ctr
	// Reuse the join's selection scratch as a flat, read-only key vector
	// for a single Find. No input vector is modified.
	buf := types.EncodeSlice(hashJoin.uniqueLeftRows[:])
	var runs *vector.Vector
	switch key.GetType().TypeSize() {
	case 1:
		runs = integerRuns[uint8](buf, key)
	case 2:
		runs = integerRuns[uint16](buf, key)
	case 4:
		runs = integerRuns[uint32](buf, key)
	case 8:
		runs = integerRuns[uint64](buf, key)
	}
	if runs == nil {
		return nil
	}
	ids, valid, err := ctr.itr.Find(0, runs.Length(), []*vector.Vector{runs})
	if err != nil {
		return err
	}
	for i, id := range ids {
		if valid[i] == 0 || id == 0 {
			return nil
		}
	}
	for _, id := range ids {
		ctr.rightRowsMatched.Add(id - 1)
	}
	out := batch.NewWithSize(2)
	for i, col := range hashJoin.ResultCols {
		if col.Rel == 1 {
			out.Vecs[i] = key
		} else {
			out.Vecs[i] = value
		}
	}
	out.SetRowCount(ctr.leftBat.RowCount())
	result.Batch = out
	ctr.leftBat = nil
	return nil
}

func integerRuns[T uint8 | uint16 | uint32 | uint64](buf []byte, key *vector.Vector) *vector.Vector {
	values := vector.MustFixedColNoTypeCheck[T](key)
	dst := types.DecodeSlice[T](buf)[:hashmap.UnitLimit]
	// A full batch fits the scratch only if its average run is at least
	// this long. Compare adjacent keys in bulk for constant stretches.
	const stride = colexec.DefaultBatchSize / hashmap.UnitLimit
	n := 0
	for len(values) > 0 {
		size := min(stride, len(values))
		block := values[:size]
		values = values[size:]
		if block[0] == block[size-1] && bytes.Equal(types.EncodeSlice(block[1:]), types.EncodeSlice(block[:size-1])) {
			block = block[:1]
		}
		for _, v := range block {
			if n > 0 && v == dst[n-1] {
				continue
			}
			if n == len(dst) {
				return nil
			}
			dst[n] = v
			n++
		}
	}
	return vector.NewVecWithData(*key.GetType(), n, types.EncodeSlice(dst[:n]), nil, nil)
}
