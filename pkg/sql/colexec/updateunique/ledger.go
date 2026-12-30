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

package updateunique

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

const updateLedgerAllocationOwner mpool.AllocationOwner = 1

const (
	updateLedgerHashCell mpool.AllocationSite = iota + 1
	updateLedgerHashDescriptor
	updateLedgerVectorData
	updateLedgerVectorArea
	updateLedgerVectorNulls
	updateLedgerVectorGrouping
	updateLedgerIteratorScratch
)

// updateKeyLedgerAllocations are shared by the key ledgers of one owner.
type updateKeyLedgerAllocations struct {
	hash     *hashtable.AllocationAccountSelection
	vector   *vector.AllocationAccountSelection
	iterator *hashmap.IteratorAllocation
}

func newUpdateKeyLedgerAllocations(account *mpool.AllocationAccount) (*updateKeyLedgerAllocations, error) {
	hash, err := hashtable.NewAllocationAccountSelection(account, updateLedgerAllocationOwner, updateLedgerHashCell, updateLedgerHashDescriptor)
	if err != nil {
		return nil, err
	}
	vectors, err := vector.NewAllocationAccountSelection(account, updateLedgerAllocationOwner,
		updateLedgerVectorData, updateLedgerVectorArea, updateLedgerVectorNulls, updateLedgerVectorGrouping)
	if err != nil {
		return nil, err
	}
	iterator, err := hashmap.NewIteratorAllocation(account, updateLedgerAllocationOwner, updateLedgerIteratorScratch)
	if err != nil {
		return nil, err
	}
	return &updateKeyLedgerAllocations{hash: hash, vector: vectors, iterator: iterator}, nil
}

// One ledger per constraint and execution. INSERT IGNORE and REPLACE old
// rows need membership only. REPLACE inputs use live for the latest position. UPDATE tracks
// original and live owner counts, including inactive participants.
type updateKeyLedger struct {
	keys     hashmap.HashMap
	iter     hashmap.Iterator
	original *vector.Vector
	live     *vector.Vector
	keyType  types.Type
	mp       *mpool.MPool
	alloc    *updateKeyLedgerAllocations
}

func newInsertKeyLedger(mp *mpool.MPool, alloc *updateKeyLedgerAllocations) (*updateKeyLedger, error) {
	if mp == nil || alloc == nil || alloc.hash == nil || alloc.vector == nil || alloc.iterator == nil {
		return nil, mpool.ErrAllocationAccountInvalid
	}
	return &updateKeyLedger{mp: mp, alloc: alloc}, nil
}

func newOwnerKeyLedger(mp *mpool.MPool, alloc *updateKeyLedgerAllocations) (*updateKeyLedger, error) {
	l, err := newInsertKeyLedger(mp, alloc)
	if err != nil {
		return nil, err
	}
	l.live, err = vector.NewOffHeapVecWithTypeAndAllocation(types.T_int64.ToType(), alloc.vector)
	if err != nil {
		l.close(mp)
		return nil, err
	}
	return l, nil
}

func newUpdateKeyLedger(mp *mpool.MPool, alloc *updateKeyLedgerAllocations) (*updateKeyLedger, error) {
	l, err := newOwnerKeyLedger(mp, alloc)
	if err != nil {
		return nil, err
	}
	l.original, err = vector.NewOffHeapVecWithTypeAndAllocation(types.T_int64.ToType(), alloc.vector)
	if err != nil {
		l.close(mp)
		return nil, err
	}
	return l, nil
}

func (l *updateKeyLedger) close(mp *mpool.MPool) {
	if l == nil {
		return
	}
	if l.iter != nil {
		hashmap.IteratorClearOwner(l.iter)
		l.iter = nil
	}
	if l.keys != nil {
		l.keys.Free()
		l.keys = nil
	}
	if l.original != nil {
		l.original.Free(mp)
		l.original = nil
	}
	if l.live != nil {
		l.live.Free(mp)
		l.live = nil
	}
	l.alloc = nil
	l.mp = nil
}

// The first batch supplies the actual comparison type. As in hash build,
// a fixed key fitting in one word needs no string encoding or key arena.
func (l *updateKeyLedger) checkKey(key *vector.Vector, row int) error {
	if l == nil || l.alloc == nil || key == nil || row < 0 || row >= key.Length() {
		return moerr.NewInternalErrorNoCtx("invalid unique key")
	}
	typ := *key.GetType()
	if l.iter != nil {
		if !l.keyType.Eq(typ) {
			return moerr.NewInternalErrorNoCtx("unique key type changed")
		}
		return nil
	}
	if typ.IsFixedLen() && typ.TypeSize() > 0 && typ.TypeSize() <= 8 {
		keys, err := hashmap.NewIntHashMapWithCapacity(false, l.mp, l.alloc.hash, key.Length())
		if err != nil {
			return err
		}
		l.keys, l.iter = keys, keys.NewIterator()
	} else {
		keys, err := hashmap.NewStrHashMapWithCapacity(false, l.mp, l.alloc.hash, l.alloc.iterator, key.Length())
		if err != nil {
			return err
		}
		l.keys, l.iter = keys, keys.NewIterator()
	}
	l.keyType = typ
	return nil
}

// find returns -1 for a NULL or absent key. NULL never reserves a UNIQUE key.
func (l *updateKeyLedger) find(key *vector.Vector, row int) (int, error) {
	if err := l.checkKey(key, row); err != nil {
		return -1, err
	}
	if key.IsNull(uint64(row)) {
		return -1, nil
	}
	groups, nonnull, err := l.iter.Find(row, 1, []*vector.Vector{key})
	if err != nil {
		return -1, err
	}
	if nonnull[0] == 0 || groups[0] == 0 {
		return -1, nil
	}
	group := int(groups[0] - 1)
	if l.original == nil {
		return group, nil
	}
	if group < 0 || group >= l.original.Length() || group >= l.live.Length() {
		return -1, moerr.NewInternalErrorNoCtx("invalid repeated UPDATE key owner")
	}
	return group, nil
}

func (l *updateKeyLedger) insert(mp *mpool.MPool, key *vector.Vector, row int) (int, error) {
	if err := l.checkKey(key, row); err != nil {
		return -1, err
	}
	if key.IsNull(uint64(row)) {
		return -1, nil
	}
	groups, nonnull, err := l.iter.Insert(row, 1, []*vector.Vector{key})
	if err != nil {
		return -1, err
	}
	if nonnull[0] == 0 || groups[0] == 0 {
		return -1, nil
	}
	group := int(groups[0] - 1)
	if l.original == nil {
		return group, nil
	}
	if group == l.original.Length() {
		if err = vector.AppendFixed(l.original, int64(0), false, mp); err != nil {
			return -1, err
		}
		if err = vector.AppendFixed(l.live, int64(0), false, mp); err != nil {
			return -1, err
		}
	}
	if group < 0 || group >= l.original.Length() || group >= l.live.Length() {
		return -1, moerr.NewInternalErrorNoCtx("invalid repeated UPDATE key owner")
	}
	return group, nil
}

// Both REPLACE decisions use the same ordered group IDs. A callback
// sees one hash block and the number of groups assigned before it.
func (l *updateKeyLedger) visitGroups(ctx context.Context, key *vector.Vector, rows int,
	visit func(start int, prior uint64, groups []uint64, nonnull []int64) error) error {
	if err := l.checkKey(key, 0); err != nil {
		return err
	}
	for start := 0; start < rows; start += hashmap.UnitLimit {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		n := min(hashmap.UnitLimit, rows-start)
		prior := l.keys.GroupCount()
		groups, nonnull, err := l.iter.Insert(start, n, []*vector.Vector{key})
		if err != nil {
			return err
		}
		if err := visit(start, prior, groups[:n], nonnull[:n]); err != nil {
			return err
		}
	}
	return nil
}

// Claims within each constraint are independent. Visit groups in input
// order and only clear decisions, so a loss on one key is permanent even
// when a later row displaces the winner on a different key.
func (l *updateKeyLedger) replace(ctx context.Context, mp *mpool.MPool, key *vector.Vector, offset int, accepted *vector.Vector) error {
	winners := vector.MustFixedColNoTypeCheck[bool](accepted)
	return l.visitGroups(ctx, key, accepted.Length()-offset, func(start int, prior uint64, groups []uint64, nonnull []int64) error {
		// Group IDs follow first occurrence. Until the first NULL or
		// duplicate, group g always belongs to row g-1.
		count := int(l.keys.GroupCount())
		if count == offset+start+len(groups) {
			return nil
		}
		if added := count - l.live.Length(); added > 0 {
			if err := vector.AppendMultiFixed(l.live, int64(-1), false, added, mp); err != nil {
				return err
			}
		}
		owners := vector.MustFixedColNoTypeCheck[int64](l.live)
		for row, group := range groups {
			if nonnull[row] == 0 || group == 0 {
				continue
			}
			if prev := owners[group-1]; prev >= 0 {
				winners[prev] = false
			} else if group <= prior {
				// The original owner predates the explicit mapping.
				winners[group-1] = false
			}
			owners[group-1] = int64(offset + start + row)
		}
		return nil
	})
}

// The input has one row per physical participant. Distinct legacy rows can
// share a normalized floating key, including when only some of them move.
func (l *updateKeyLedger) addParticipant(mp *mpool.MPool, original, current *vector.Vector, row int, counted bool) error {
	if err := l.addOwner(mp, original, row, l.original, counted); err != nil {
		return err
	}
	return l.addOwner(mp, current, row, l.live, counted)
}

func (l *updateKeyLedger) addOwner(mp *mpool.MPool, key *vector.Vector, row int, counts *vector.Vector, counted bool) error {
	group, err := l.insert(mp, key, row)
	if err != nil || group < 0 {
		return err
	}
	n := vector.GetFixedAtNoTypeCheck[int64](counts, group)
	if !counted && n != 0 {
		return moerr.NewInternalErrorNoCtx("duplicate repeated UPDATE key")
	}
	return vector.SetFixedAtNoTypeCheck(counts, group, n+1)
}

type updateKeyCandidate struct {
	ledger       *updateKeyLedger
	current      *vector.Vector
	proposed     *vector.Vector
	row          int
	snapshotHits int64
}

func (c updateKeyCandidate) conflicts() (bool, error) {
	l := c.ledger
	group, err := l.find(c.proposed, c.row)
	if err != nil || c.proposed.IsNull(uint64(c.row)) {
		return false, err
	}
	if group < 0 {
		return c.snapshotHits > 0, nil
	}
	if c.current == nil {
		return true, nil
	}
	// Snapshot owners outside this stage cannot have released the key.
	if c.snapshotHits > vector.GetFixedAtNoTypeCheck[int64](l.original, group) {
		return true, nil
	}
	live := vector.GetFixedAtNoTypeCheck[int64](l.live, group)
	if live != 1 {
		return live > 0, nil
	}
	// Exactly one decision per participant, so its own current key is
	// still reserved until this candidate has passed every constraint.
	current, err := l.find(c.current, c.row)
	return current != group, err
}

func (c updateKeyCandidate) move(mp *mpool.MPool) error {
	l := c.ledger
	if c.current == nil {
		_, err := l.insert(mp, c.proposed, c.row)
		return err
	}
	group, err := l.find(c.current, c.row)
	if err != nil {
		return err
	}
	if group < 0 && !c.current.IsNull(uint64(c.row)) {
		return moerr.NewInternalErrorNoCtx("missing current repeated UPDATE key")
	}
	if group >= 0 {
		n := vector.GetFixedAtNoTypeCheck[int64](l.live, group)
		if n == 0 {
			return moerr.NewInternalErrorNoCtx("invalid current repeated UPDATE key owner")
		}
		if err = vector.SetFixedAtNoTypeCheck(l.live, group, n-1); err != nil {
			return err
		}
	}
	group, err = l.insert(mp, c.proposed, c.row)
	if err != nil || group < 0 {
		return err
	}
	if vector.GetFixedAtNoTypeCheck[int64](l.live, group) != 0 {
		return moerr.NewInternalErrorNoCtx("repeated UPDATE key was not admitted")
	}
	return vector.SetFixedAtNoTypeCheck(l.live, group, int64(1))
}

// acceptUpdateKeys checks all constraints before releasing or reserving any
// key. If an allocation fails while applying an accepted candidate, the caller
// must discard the stage without publishing its output.
func acceptUpdateKeys(mp *mpool.MPool, candidates []updateKeyCandidate) (bool, error) {
	return acceptUpdateKeysWithWarning(mp, candidates, nil)
}

func acceptUpdateKeysWithWarning(mp *mpool.MPool, candidates []updateKeyCandidate, onConflict func(int)) (bool, error) {
	for i, candidate := range candidates {
		conflict, err := candidate.conflicts()
		if err != nil {
			return false, err
		}
		if conflict {
			if onConflict != nil {
				onConflict(i)
			}
			return false, nil
		}
	}
	for _, candidate := range candidates {
		if err := candidate.move(mp); err != nil {
			return false, err
		}
	}
	return true, nil
}
