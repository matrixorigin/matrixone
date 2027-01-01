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

package hashbuild

import (
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// SetFullLookup selects the unfiltered broadcast build that a recursive
// lookup join reuses across rounds. The caller sets it after Prepare.
func (hashBuild *HashBuild) SetFullLookup(full bool) {
	hashBuild.ctr.hashmapBuilder.fullLookup = full && !hashBuild.canSpill() && hashBuild.RuntimeFilterSpec == nil
}

type lookupRun struct {
	end   int32 // exclusive physical row offset across all batches
	group int32 // zero based
}

// buildLookupRuns hashes just the first key of each run. Batch boundaries
// split runs. The same key may recur anywhere in the input.
func (hb *HashmapBuilder) buildLookupRuns(proc *process.Process, itr hashmap.Iterator) (bool, error) {
	n := hb.InputBatchRowCount
	// The final dense index needs one contiguous int32 per input row.
	if n < hashmap.HashMapSizeThreshHold || int64(n) > mpool.MaxAllocationSize()/4 ||
		len(hb.keyExprs) != 1 || hb.keyExprs[0].GetCol() == nil {
		return false, nil
	}
	col := hb.keyExprs[0].GetCol().ColPos
	bats := hb.Batches.Buf
	// Reject scattered keys before allocating. The hard bound below also
	// protects against a clustered prefix followed by unrelated keys.
	const minRun = 16
	for i, b := range bats {
		if err := checkHashBuildCanceled(proc); err != nil {
			return false, err
		}
		v := b.Vecs[col]
		if v.GetType().Oid != types.T_int64 || v.IsConst() || v.IsDict() || v.HasNull() ||
			v.Length() != b.RowCount() || b.RowCount() == 0 {
			return false, nil
		}
		if i == 0 || i == len(bats)/2 || i == len(bats)-1 {
			keys := vector.MustFixedColWithTypeCheck[int64](v)
			sample := min(len(keys), hashmap.UnitLimit)
			changes := 0
			for j := 1; j < sample; j++ {
				if keys[j] != keys[j-1] {
					changes++
				}
			}
			if (i == 0 && sample < minRun) || changes > sample/minRun {
				return false, nil
			}
		}
	}

	// At most half a byte per input row, replacing eight bytes of temporary
	// pairs. Finish checking eligibility before modifying the hash table.
	if err := checkHashBuildCanceled(proc); err != nil {
		return false, err
	}
	buf, err := mpool.MakeSliceAccounted[lookupRun](n/minRun, proc.Mp(), hb.mapAllocationAccount,
		mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteGroupSels)
	if err != nil {
		return false, err
	}
	defer mpool.FreeSlice(proc.Mp(), buf)
	runs := buf[:0]
	var base int
	for _, b := range bats {
		if err := checkHashBuildCanceled(proc); err != nil {
			return false, err
		}
		keys := vector.MustFixedColWithTypeCheck[int64](b.Vecs[col])
		for i := 0; i < len(keys); {
			if len(runs) == cap(runs) {
				return false, nil
			}
			key := keys[i]
			i++
			for i < len(keys) && keys[i] == key {
				i++
			}
			runs = append(runs, lookupRun{end: int32(base + i)})
		}
		base += len(keys)
	}
	if base != n {
		return false, process.ErrExecutionResourceInvalid
	}

	// Grow with distinct keys, never with the (possibly much larger)
	// number of runs. Insert in scan order to preserve group IDs.
	var input [1]*vector.Vector
	start, batchIdx := 0, 0
	base = 0
	for i, r := range runs {
		// Any single insertion can resize and rehash the entire table.
		if err := checkHashBuildCanceled(proc); err != nil {
			return false, err
		}
		if start-base == bats[batchIdx].RowCount() {
			base = start
			batchIdx++
		}
		input[0] = bats[batchIdx].Vecs[col]
		groups, _, err := itr.Insert(start-base, 1, input[:])
		if err != nil {
			return false, err
		}
		runs[i].group = int32(groups[0] - 1)
		start = int(r.end)
	}

	if err := checkHashBuildCanceled(proc); err != nil {
		return false, err
	}
	return true, hb.fillLookupRows(proc, runs)
}

func (hb *HashmapBuilder) fillLookupRows(proc *process.Process, runs []lookupRun) error {
	offsets, rows, err := hb.Sels.InitDense(proc.Ctx, int(hb.GetGroupCount()), hb.InputBatchRowCount, proc.Mp(),
		hb.mapAllocationAccount, HashBuildAllocationSiteGroupSels)
	if err != nil {
		return err
	}
	var row int32
	for i, r := range runs {
		if i%(hashmap.UnitLimit*32) == 0 {
			if err := checkHashBuildCanceled(proc); err != nil {
				return err
			}
		}
		offsets[r.group+1] += r.end - row
		row = r.end
	}
	for i := 1; i < len(offsets); i++ {
		if i%(hashmap.UnitLimit*32) == 0 {
			if err := checkHashBuildCanceled(proc); err != nil {
				return err
			}
		}
		offsets[i] += offsets[i-1]
	}
	// Scatter in input order. Each cursor becomes the group's end.
	row = 0
	for i, r := range runs {
		if i%hashmap.UnitLimit == 0 {
			if err := checkHashBuildCanceled(proc); err != nil {
				return err
			}
		}
		pos := offsets[r.group]
		for ; row < r.end; row++ {
			rows[pos] = row
			pos++
		}
		offsets[r.group] = pos
	}
	copy(offsets[1:], offsets)
	offsets[0] = 0
	return checkHashBuildCanceled(proc)
}
