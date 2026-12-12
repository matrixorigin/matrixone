// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package window

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Every specification must be streamable. A partitioned or ordered window
// still uses the general window engine and its frame validation.
func (window *Window) streamingRowNumber() bool {
	if len(window.WinSpecList) == 0 {
		return false
	}
	for _, e := range window.WinSpecList {
		s := e.GetW()
		if s == nil || s.Name != "row_number" || len(s.PartitionBy) != 0 || len(s.OrderBy) != 0 {
			return false
		}
		f := s.WindowFunc.GetF()
		if f == nil || f.GetFunc().GetObjName() != "row_number" || len(f.Args) != 0 {
			return false
		}
	}
	return true
}

func (window *Window) ActivatesAllocationAccountLifecycle() bool { return window.streamingRowNumber() }

func (window *Window) SetAllocationAccount(a *mpool.AllocationAccount) error {
	if a == nil || a.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if window.ordinalAccount != nil && window.ordinalAccount != a {
		return mpool.ErrAllocationAccountMismatch
	}
	if window.ctr.ordinalOutput != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	s, e := vector.NewAllocationAccountSelection(a, mpool.AllocationOwnerMin, 1, 2, 3, 4)
	if e != nil {
		return e
	}
	window.ordinalAccount = a
	window.ordinalAllocation = s
	return nil
}

func (window *Window) ClearAllocationAccount(a *mpool.AllocationAccount) error {
	if window.ordinalAccount == nil {
		return nil
	}
	if window.ordinalAccount != a {
		return mpool.ErrAllocationAccountMismatch
	}
	if window.ctr.ordinalOutput != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	window.ordinalAccount = nil
	window.ordinalAllocation = nil
	return nil
}

func (ctr *container) clearRowNumber(proc *process.Process) {
	if out := ctr.ordinalOutput; out != nil {
		clear(out.Vecs[:ctr.ordinalStart])
		out.Clean(proc.Mp())
		ctr.ordinalOutput = nil
	}
	ctr.ordinalCount = 0
}

// The previous batch is dead. If its buffer is too small, growing it
// would copy obsolete values and charge both buffers to the same account.
func (window *Window) reserveOrdinal(v *vector.Vector, n int, mp *mpool.MPool) (*vector.Vector, error) {
	if v != nil && v.Capacity() >= n {
		v.CleanOnlyData()
		return v, nil
	}
	v.Free(mp)
	typ := types.T_int64.ToType()
	if window.ordinalAllocation == nil {
		v = vector.NewVec(typ)
	} else {
		var err error
		v, err = vector.NewOffHeapVecWithTypeAndAllocation(typ, window.ordinalAllocation)
		if err != nil {
			return nil, err
		}
	}
	if err := v.PreExtend(n, mp); err != nil {
		v.Free(mp)
		return nil, err
	}
	return v, nil
}

func (window *Window) callRowNumber(proc *process.Process) (vm.CallResult, error) {
	c := &window.ctr
	if err, canceled := vm.CancelCheck(proc); canceled {
		return vm.CancelResult, err
	}
	// The wrapper does not own the child columns. Detach before advancing it.
	if c.ordinalOutput != nil {
		clear(c.ordinalOutput.Vecs[:c.ordinalStart])
	}
	result, err := vm.ChildrenCall(window.GetChildren(0), proc, window.OpAnalyzer)
	if err != nil || result.Batch == nil || result.Batch.IsEmpty() || result.Batch.Last() {
		return result, err
	}
	input := result.Batch
	n := input.RowCount()
	if int64(n) > math.MaxInt64-c.ordinalCount {
		return vm.CancelResult, moerr.NewInternalError(proc.Ctx, "ROW_NUMBER exceeds INT64")
	}
	if c.ordinalOutput == nil {
		c.ordinalStart = len(input.Vecs)
		c.ordinalOutput = batch.NewWithSize(c.ordinalStart + len(window.WinSpecList))
	}
	// All specifications produce the same non-null sequence. Each needs
	// its own storage, but only the first needs to generate the values.
	ordinals := c.ordinalOutput.Vecs[c.ordinalStart:]
	for i := range ordinals {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return vm.CancelResult, err
		}
		ordinals[i], err = window.reserveOrdinal(ordinals[i], n, proc.Mp())
		if err != nil {
			return vm.CancelResult, err
		}
		col := vector.MustFixedColAsSlice[int64](ordinals[i], n)
		if i == 0 {
			for j := range col {
				if err := checkCanceled(proc, j); err != nil {
					return vm.CancelResult, err
				}
				col[j] = c.ordinalCount + int64(j) + 1
			}
		} else {
			copy(col, vector.MustFixedColNoTypeCheck[int64](ordinals[0]))
		}
		ordinals[i].SetLength(n)
	}
	copy(c.ordinalOutput.Vecs[:c.ordinalStart], input.Vecs)
	c.ordinalOutput.SetRowCount(n)
	c.ordinalCount += int64(n)
	result.Batch = c.ordinalOutput
	return result, nil
}
