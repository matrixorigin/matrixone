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

package loopjoin

import (
	"encoding/binary"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const loopJoinAllocationSiteSingleWitness mpool.AllocationSite = 122

type singleProbeWitness struct {
	matches int
	batch   int
	row     int
	valid   bool
}

// A witness belongs to one build generation. Its key is the exact probe
// input representation, so it can be reused without reinterpreting any SQL
// type or collation. NULL and all-zero data have dedicated slots.
type singleProbeMemo struct {
	table     hashtable.Int64HashMap
	witnesses []singleProbeWitness
	column    int
}

func newSingleProbeMemo(join *LoopJoin, proc *process.Process, rows int) *singleProbeMemo {
	column := int32(-1)
	if !scalarProbeMemoColumn(join.NonEqCond, &column) || column < 0 || int(column) >= len(join.LeftTypes) {
		return nil
	}
	typ := join.LeftTypes[column]
	if typ.IsVarlen() || typ.TypeSize() > 8 || typ.TypeSize() <= 0 {
		return nil
	}
	selection, err := hashtable.NewAllocationAccountSelection(
		join.allocationAccount, hashbuild.HashBuildAllocationOwner,
		hashbuild.HashBuildAllocationSiteHashCell, hashbuild.HashBuildAllocationSiteHashDescriptor)
	if err != nil {
		return nil
	}
	count := min(rows, colexec.DefaultBatchSize)
	memo := &singleProbeMemo{column: int(column)}
	if err = memo.table.InitWithAllocation(proc.Mp(), selection); err != nil {
		return nil
	}
	memo.witnesses, err = mpool.MakeSliceAccounted[singleProbeWitness](count+2, proc.Mp(),
		join.allocationAccount, hashbuild.HashBuildAllocationOwner, loopJoinAllocationSiteSingleWitness)
	if err != nil {
		memo.table.Free()
		return nil
	}
	clear(memo.witnesses)
	return memo
}

func scalarProbeMemoColumn(expr *plan.Expr, column *int32) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		col := item.Col
		if col.RelPos == 0 {
			if *column >= 0 && *column != col.ColPos {
				return false
			}
			*column = col.ColPos
		}
		return col.RelPos == 0 || col.RelPos == 1
	case *plan.Expr_F:
		if item.F.Func == nil || function.GetFunctionIsVolatileOrRealTimeRelatedByName(item.F.Func.ObjName) {
			return false
		}
		for _, arg := range item.F.Args {
			if !scalarProbeMemoColumn(arg, column) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		for _, arg := range item.List.List {
			if !scalarProbeMemoColumn(arg, column) {
				return false
			}
		}
		return true
	case *plan.Expr_Lit, *plan.Expr_T, *plan.Expr_P:
		return true
	default:
		return false
	}
}

func (memo *singleProbeMemo) slot(
	probe *batch.Batch, row int, mp *mpool.MPool, account *mpool.AllocationAccount,
) *singleProbeWitness {
	values := probe.Vecs[memo.column]
	if values.IsNull(uint64(row)) {
		return &memo.witnesses[0]
	}
	var data [8]byte
	copy(data[:], values.GetRawBytesAt(row))
	key := binary.LittleEndian.Uint64(data[:])
	if key == 0 {
		return &memo.witnesses[1]
	}
	// The table accepts a precomputed key. This permutation spreads low
	// bits for probing and is injective, unlike a hash-only comparison.
	key ^= key >> 33
	key *= 0xff51afd7ed558ccd
	key ^= key >> 33
	keys := [1]uint64{key}
	var slots [1]uint64
	memo.table.FindBatch(1, keys[:], nil, slots[:])
	if slots[0] == 0 {
		count := len(memo.witnesses) - 2
		if memo.table.Cardinality() >= uint64(count) {
			if count == colexec.DefaultBatchSize {
				return nil
			}
			witnesses, err := mpool.MakeSliceAccounted[singleProbeWitness](
				min(count*2, colexec.DefaultBatchSize)+2, mp, account,
				hashbuild.HashBuildAllocationOwner, loopJoinAllocationSiteSingleWitness)
			if err != nil {
				return nil
			}
			copy(witnesses, memo.witnesses)
			clear(witnesses[len(memo.witnesses):])
			mpool.FreeSlice(mp, memo.witnesses)
			memo.witnesses = witnesses
		}
		if err := memo.table.InsertBatch(1, keys[:], nil, slots[:]); err != nil {
			return nil
		}
	}
	return &memo.witnesses[slots[0]+1]
}

func (ctr *container) freeSingleProbeMemo(mp *mpool.MPool) {
	if memo := ctr.singleProbeMemo; memo != nil {
		memo.table.Free()
		mpool.FreeSlice(mp, memo.witnesses)
		ctr.singleProbeMemo = nil
	}
	ctr.singleProbeMemoChecked = false
}
