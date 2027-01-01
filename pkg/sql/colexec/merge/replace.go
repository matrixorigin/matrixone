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

package merge

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	winnerHashCells mpool.AllocationSite = iota + 8
	winnerHashDescriptors
	winnerKeyScratch
	winnerRowData
)

func (merge *Merge) ActivatesAllocationAccountLifecycle() bool { return merge.ReplaceWinners }

func (merge *Merge) SetAllocationAccount(account *mpool.AllocationAccount) error {
	if !merge.ReplaceWinners {
		return nil
	}
	if account == nil || account.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if merge.ctr.winnerAccount != nil && merge.ctr.winnerAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	merge.ctr.winnerAccount = account
	return nil
}

func (merge *Merge) ClearAllocationAccount(account *mpool.AllocationAccount) error {
	if merge.ctr.winnerAccount == nil {
		return nil
	}
	if merge.ctr.winnerAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if merge.ctr.winners != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	merge.ctr.winnerAccount = nil
	return nil
}

type replaceWinners struct {
	mp   *mpool.MPool
	lost bitmap.Bitmap
}

func (merge *Merge) freeWinners() {
	if w := merge.ctr.winners; w != nil {
		w.lost.Free()
		merge.ctr.winners = nil
	}
}

type replaceOwners struct {
	keys hashmap.HashMap
	iter hashmap.Iterator
	last *vector.Vector
}

func (w *replaceWinners) newOwner(t *types.Type, hash *hashtable.AllocationAccountSelection, scratch *hashmap.IteratorAllocation) (replaceOwners, error) {
	var o replaceOwners
	if t.IsIntOrUint() {
		h, err := hashmap.NewIntHashMapWithAllocation(false, w.mp.Base(), hash)
		if err != nil {
			return o, err
		}
		o.keys, o.iter = h, h.NewIterator()
	} else {
		h, err := hashmap.NewStrHashMapWithAllocations(false, w.mp.Base(), hash, scratch)
		if err != nil {
			return o, err
		}
		o.keys, o.iter = h, h.NewIterator()
	}
	o.last = vector.NewVec(types.T_uint64.ToType(), w.mp)
	return o, nil
}

// Read all claims, including those of already displaced rows. The ordinal,
// not the order in which parallel producers arrive, decides each conflict.
func (w *replaceWinners) collect(merge *Merge, proc *process.Process) error {
	account := merge.ctr.winnerAccount
	hash, err := hashtable.NewAllocationAccountSelection(account, mpool.AllocationOwnerDML, winnerHashCells, winnerHashDescriptors)
	if err != nil {
		return err
	}
	scratch, err := hashmap.NewIteratorAllocation(account, mpool.AllocationOwnerDML, winnerKeyScratch)
	if err != nil {
		return err
	}
	w.mp, err = proc.Mp().WithAccount(account, mpool.AllocationOwnerDML, winnerRowData, mpool.AllocationCapacityClassDefault)
	if err != nil {
		return err
	}
	w.lost.Init(w.mp)
	var owners []replaceOwners
	defer func() {
		for _, o := range owners {
			hashmap.IteratorClearOwner(o.iter)
			o.keys.Free()
			o.last.Free(w.mp)
		}
	}()
	for pos := 0; ; pos++ {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		b, end, err := merge.MaterializedSource.Next(proc.Ctx, merge.MaterializedReaderID, pos)
		if err != nil {
			return err
		}
		if end {
			return merge.MaterializedSource.RewindReader(merge.MaterializedReaderID)
		}
		if len(b.Vecs) < 3 || b.Vecs[len(b.Vecs)-1].GetType().Oid != types.T_uint64 {
			b.Clean(merge.MaterializedSource.ReaderMP())
			return moerr.NewInternalErrorNoCtx("invalid REPLACE key stream")
		}
		if owners == nil {
			for i := range len(b.Vecs) - 1 {
				owner, err := w.newOwner(b.Vecs[i].GetType(), hash, scratch)
				if err != nil {
					b.Clean(merge.MaterializedSource.ReaderMP())
					return err
				}
				owners = append(owners, owner)
			}
		}
		err = w.claim(b, owners)
		b.Clean(merge.MaterializedSource.ReaderMP())
		if err != nil {
			return err
		}
	}
}

func (w *replaceWinners) claim(b *batch.Batch, owners []replaceOwners) error {
	if len(owners)+1 != len(b.Vecs) {
		return moerr.NewInternalErrorNoCtx("inconsistent REPLACE key stream")
	}
	ordinal := b.Vecs[len(owners)]
	for i, o := range owners {
		if err := o.keys.PreAlloc(uint64(b.RowCount())); err != nil {
			return err
		}
		if err := o.last.PreExtend(b.RowCount(), w.mp); err != nil {
			return err
		}
		for start := 0; start < b.RowCount(); start += hashmap.UnitLimit {
			n := min(hashmap.UnitLimit, b.RowCount()-start)
			ids, valid, err := o.iter.Insert(start, n, b.Vecs[i:i+1])
			if err != nil {
				return err
			}
			// Group IDs are dense and one-based, as are input ordinals.
			prev := o.last.Length()
			o.last.SetLength(int(o.keys.GroupCount()))
			last := vector.MustFixedColNoTypeCheck[uint64](o.last)
			clear(last[prev:])
			for j, id := range ids {
				if valid[j] == 0 {
					continue
				}
				ord := vector.GetFixedAtNoTypeCheck[uint64](ordinal, start+j)
				old := last[id-1]
				last[id-1] = max(old, ord)
				if old == 0 {
					continue
				}
				ord = min(old, ord)
				if err := w.lost.TryExpandWithSize(int(ord) + 1); err != nil {
					return err
				}
				w.lost.Add(ord)
			}
		}
	}
	return nil
}

func (merge *Merge) nextWinnerBatch(proc *process.Process) (vm.CallResult, error) {
	if merge.ctr.winners == nil {
		merge.ctr.winners = &replaceWinners{}
		if err := merge.ctr.winners.collect(merge, proc); err != nil {
			merge.freeWinners()
			return vm.CancelResult, err
		}
	}
	result := vm.NewCallResult()
	for {
		b, end, err := merge.MaterializedSource.NextShared(proc.Ctx, merge.MaterializedReaderID)
		if err != nil {
			return vm.CancelResult, err
		}
		if end {
			result.Status = vm.ExecStop
			return result, nil
		}
		merge.ctr.materializedBatch = b
		if !merge.ctr.winners.lost.IsEmpty() {
			if err := merge.ctr.winners.filter(b, merge.MaterializedSource.ReaderMP(), proc); err != nil {
				return vm.CancelResult, err
			}
		}
		if b.RowCount() > 0 {
			result.Batch = b
			return result, nil
		}
		merge.cleanMaterializedBatch(proc)
	}
}

func (w *replaceWinners) filter(b *batch.Batch, mp *mpool.MPool, proc *process.Process) error {
	var discard bitmap.Bitmap
	if err := discard.InitWithSize(int64(b.RowCount()), w.mp); err != nil {
		return err
	}
	defer discard.Free()
	ord := b.Vecs[len(b.Vecs)-1]
	for i := range b.RowCount() {
		if w.lost.Contains(vector.GetFixedAtNoTypeCheck[uint64](ord, i)) {
			discard.Add(uint64(i))
		}
	}
	if !discard.IsEmpty() {
		if err := b.ShrinkByMask(&discard, true, 0, mp); err != nil {
			return err
		}
		proc.RecordReplaceDisplacements(discard.Count())
	}
	return nil
}
