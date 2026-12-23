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

package hashtable

import (
	"math"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

const (
	directPageBits  = 12
	directPageSlots = 1 << directPageBits
	directPageMask  = directPageSlots - 1
	directPageBytes = directPageSlots * 4
	// directBytesPerGroup bounds the index to the memory an Int64HashMap
	// needs at load factor 1/2 (16-byte cells). Below directFloorBytes the
	// bound does not apply: that covers the first page of a few interleaved
	// key runs and the directory, and keeps small key domains direct in any
	// order.
	directBytesPerGroup = 32
	directFloorBytes    = 1 << 20
	directPointerBytes  = bits.UintSize / 8 // one page pointer
	// maxHashChunk is the largest number of keys of one insert plan.
	maxHashChunk = 256
)

type directPage = [directPageSlots]uint32

// Int64DirectMap gives encoded Int64HashMap keys the same dense values without
// hashing: the key itself selects a slot in a paged array. Pages exist only
// where keys occurred, so the index suits keys that arrive clustered, such as
// a scan in primary-key order. CommitInsertBatch refuses growth that would
// cost more than a hash table; the owner then moves the keys to one with
// TransferTo. Values are the same either way, so the move is invisible to the
// users of the values.
type Int64DirectMap struct {
	mp      *mpool.MPool
	account *AllocationAccountSelection
	// pages[i] holds keys [(basePage+i)<<directPageBits, ...); nil when
	// no key of that page occurred.
	pages    []*directPage
	basePage uint64
	pageCnt  uint64
	// firstPage and lastPage are the ends of the existing pages. The
	// directory may reach further, because it grows ahead.
	firstPage, lastPage uint64
	elemCnt             uint64
	// skipped counts keys that were left out of the input and will never
	// arrive; see AddSkipped.
	skipped uint64
}

// NewInt64DirectMap creates an empty index in place of the empty ht, whose
// cells it frees; TransferTo rebuilds them. Its memory has the provenance of
// ht's cells.
func NewInt64DirectMap(ht *Int64HashMap) (*Int64DirectMap, error) {
	if ht.elemCnt != 0 {
		return nil, mpool.ErrAllocationAccountInvalid
	}
	dm := &Int64DirectMap{mp: ht.mp, account: ht.account}
	ht.Free()
	return dm, nil
}

func (dm *Int64DirectMap) Cardinality() uint64 { return dm.elemCnt }

func (dm *Int64DirectMap) Size() int64 {
	return int64(uint64(len(dm.pages))*directPointerBytes + dm.pageCnt*directPageBytes)
}

func (dm *Int64DirectMap) Free() {
	for i, page := range dm.pages {
		if page != nil {
			freeHashTableCellSlice(dm.mp, page[:], false)
			dm.pages[i] = nil
		}
	}
	freeHashTableDescriptorSlice(dm.mp, dm.pages, dm.account)
	dm.pages, dm.basePage, dm.pageCnt, dm.elemCnt, dm.skipped = nil, 0, 0, 0, 0
	dm.firstPage, dm.lastPage = 0, 0
}

// AddSkipped counts n more keys for the memory bound: distinct keys that a scan
// has dropped before they got here. If it is called before the keys that
// followed them, the index stays at least as long as it would have with all
// keys, because it never needs more pages for fewer keys (see planDirectory).
// Its bound stays the one for the number of all keys.
func (dm *Int64DirectMap) AddSkipped(n uint64) {
	dm.skipped += n
}

func (dm *Int64DirectMap) find(key uint64) uint64 {
	// A key below basePage wraps to an index past the directory.
	index := key>>directPageBits - dm.basePage
	if index >= uint64(len(dm.pages)) {
		return 0
	}
	if page := dm.pages[index]; page != nil {
		return uint64(page[key&directPageMask])
	}
	return 0
}

// FindBatch looks keys up as Int64HashMap.FindBatch does: 0 means absent.
func (dm *Int64DirectMap) FindBatch(keys []uint64, values []uint64) {
	for row, key := range keys {
		values[row] = dm.find(key)
	}
}

// PlanInsertBatch computes, without changing the index, the value of every
// key: its existing value, or the next free value in row order for the first
// row of a new key. Rows with zero zValues are skipped when useRing is set.
func (dm *Int64DirectMap) PlanInsertBatch(
	base uint64,
	zValues []int64,
	keys []uint64,
	values []uint64,
	inserted []uint8,
	useRing bool,
) (uint64, error) {
	n := len(keys)
	if base != dm.elemCnt {
		return 0, mpool.ErrAllocationAccountInvariant
	}
	if len(values) < n || len(inserted) < n || useRing && len(zValues) < n {
		return 0, mpool.ErrAllocationAccountInvalid
	}
	clear(inserted[:n])
	var planned [512]uint16
	const plannedMask = len(planned) - 1
	next := base
	prev := -1
rows:
	for row, key := range keys {
		if useRing && zValues[row] == 0 {
			values[row] = 0
			continue
		}
		// Keys sorted by a primary-key prefix repeat in runs.
		if prev >= 0 && keys[prev] == key {
			values[row] = values[prev]
			prev = row
			continue
		}
		prev = row
		if value := dm.find(key); value != 0 {
			values[row] = value
			continue
		}
		for bucket := int(key*0x9E3779B97F4A7C15>>55) & plannedMask; ; bucket = (bucket + 1) & plannedMask {
			entry := planned[bucket]
			if entry == 0 {
				next++
				values[row] = next
				inserted[row] = 1
				planned[bucket] = uint16(row + 1)
				continue rows
			}
			if keys[entry-1] == key {
				values[row] = values[entry-1]
				continue rows
			}
		}
	}
	return next - base, nil
}

// CommitInsertBatch publishes a plan of PlanInsertBatch. It returns false and
// changes nothing when the new keys would cost more memory than the index is
// allowed; on an allocation error it also changes nothing.
func (dm *Int64DirectMap) CommitInsertBatch(
	base uint64,
	keys []uint64,
	values []uint64,
	inserted []uint8,
) (bool, error) {
	n := len(keys)
	if base != dm.elemCnt || len(values) < n || len(inserted) < n {
		return false, mpool.ErrAllocationAccountInvariant
	}
	// Validate the whole plan and collect the pages it needs before any
	// allocation, so a rejected plan leaves no trace.
	var missing [256]uint64
	missingCnt := 0
	next := base
	minPage, maxPage := uint64(math.MaxUint64), uint64(0)
	for row, flag := range inserted[:n] {
		if flag == 0 {
			continue
		}
		next++
		key := keys[row]
		if flag != 1 || values[row] != next || dm.find(key) != 0 {
			return false, mpool.ErrAllocationAccountInvariant
		}
		page := key >> directPageBits
		minPage, maxPage = min(minPage, page), max(maxPage, page)
		if index := page - dm.basePage; index < uint64(len(dm.pages)) && dm.pages[index] != nil {
			continue
		}
		if missingCnt > 0 && missing[missingCnt-1] == page {
			continue
		}
		known := false
		for _, other := range missing[:missingCnt] {
			if other == page {
				known = true
				break
			}
		}
		if !known {
			if missingCnt == len(missing) {
				return false, nil
			}
			missing[missingCnt] = page
			missingCnt++
		}
	}
	more := next - base
	if more == 0 {
		return true, nil
	}
	if next > math.MaxUint32 {
		return false, nil
	}

	newBase, newLen, fits := dm.planDirectory(minPage, maxPage, next, uint64(missingCnt))
	if !fits {
		return false, nil
	}

	pages := dm.pages
	if newBase != dm.basePage || newLen != uint64(len(dm.pages)) {
		var err error
		pages, err = makeHashTableDescriptorSlice[*directPage](
			int(newLen), dm.mp, dm.account, dm.descriptorSite())
		if err != nil {
			return false, err
		}
		clear(pages)
		// The new directory covers every existing page, but maybe not all of
		// the room that the old one had.
		from := max(dm.basePage, newBase)
		to := min(dm.basePage+uint64(len(dm.pages)), newBase+newLen)
		if from < to {
			copy(pages[from-newBase:], dm.pages[from-dm.basePage:to-dm.basePage])
		}
	}
	for i, page := range missing[:missingCnt] {
		cells, err := makeHashTableCellSlice[uint32](
			directPageSlots, dm.mp, dm.account, dm.cellSite(), false)
		if err != nil {
			for _, done := range missing[:i] {
				freeHashTableCellSlice(dm.mp, pages[done-newBase][:], false)
				pages[done-newBase] = nil
			}
			if len(pages) != len(dm.pages) || newBase != dm.basePage {
				freeHashTableDescriptorSlice(dm.mp, pages, dm.account)
			}
			return false, err
		}
		clear(cells)
		pages[page-newBase] = (*directPage)(cells)
	}
	if newBase != dm.basePage || newLen != uint64(len(dm.pages)) {
		freeHashTableDescriptorSlice(dm.mp, dm.pages, dm.account)
	}
	dm.pages, dm.basePage = pages, newBase
	for _, page := range missing[:missingCnt] {
		if dm.pageCnt == 0 {
			dm.firstPage, dm.lastPage = page, page
		}
		dm.firstPage, dm.lastPage = min(dm.firstPage, page), max(dm.lastPage, page)
		dm.pageCnt++
	}
	for row, flag := range inserted[:n] {
		if flag == 0 {
			continue
		}
		key := keys[row]
		slot := &dm.pages[key>>directPageBits-newBase][key&directPageMask]
		if *slot != 0 {
			// Two rows of the plan claim one key. Undo the rows written so
			// far; the new pages stay as empty pages.
			for prior, written := range inserted[:row] {
				if written != 0 {
					key := keys[prior]
					dm.pages[key>>directPageBits-newBase][key&directPageMask] = 0
				}
			}
			return false, mpool.ErrAllocationAccountInvariant
		}
		*slot = uint32(values[row])
	}
	dm.elemCnt = next
	return true, nil
}

// planDirectory returns the directory that covers pages [minPage, maxPage]
// besides the current one, and whether it and needPages more pages stay
// within the memory bound for groups keys. It prefers geometric growth, so a
// scan that advances one page at a time copies the directory a logarithmic
// number of times, and falls back to the exact extent near the bound.
func (dm *Int64DirectMap) planDirectory(
	minPage, maxPage, groups, needPages uint64,
) (base, length uint64, fits bool) {
	if dm.skipped > 0 {
		// Without the skipped keys a chunk reaches further into the input. With
		// them, the chunk that ends behind its last key could have had this
		// many groups more.
		groups += dm.skipped + maxHashChunk
	}
	limit := max(uint64(directFloorBytes), directBytesPerGroup*groups)
	within := func(base, end uint64) bool {
		length := end - base
		return length <= limit/directPointerBytes &&
			length*directPointerBytes+(dm.pageCnt+needPages)*directPageBytes <= limit
	}
	if len(dm.pages) == 0 {
		return minPage, maxPage + 1 - minPage, within(minPage, maxPage+1)
	}
	span := uint64(len(dm.pages))
	base, end := min(dm.basePage, minPage), max(dm.basePage+span, maxPage+1)
	grownBase, grownEnd := base, end
	if base < dm.basePage {
		grownBase = min(base, dm.basePage-min(dm.basePage, span))
	}
	if end > dm.basePage+span {
		grownEnd = max(end, dm.basePage+2*span)
	}
	if within(grownBase, grownEnd) {
		return grownBase, grownEnd - grownBase, true
	}
	if within(base, end) {
		return base, end - base, true
	}
	if dm.skipped == 0 {
		return 0, 0, false
	}
	// The room that the directory has grown ahead must not decide here: only
	// without it do fewer keys never need a larger directory.
	base, end = minPage, maxPage+1
	if dm.pageCnt > 0 {
		base, end = min(base, dm.firstPage), max(end, dm.lastPage+1)
	}
	return base, end - base, within(base, end)
}

// TransferTo moves every key of the index into ht, the table it was created
// from, with room for additional more keys. ht gets the same values. On error
// neither map changes; on success the index still holds its keys for the
// caller to free.
func (dm *Int64DirectMap) TransferTo(ht *Int64HashMap, additional uint64) error {
	if ht.cells != nil || additional > math.MaxUint64-dm.elemCnt {
		return mpool.ErrAllocationAccountInvariant
	}
	if err := ht.InitWithAllocation(dm.mp, dm.account); err != nil {
		return err
	}
	if err := ht.ResizeWithPlan(ht.PlanResize(dm.elemCnt + additional)); err != nil {
		ht.Free()
		return err
	}
	dm.forEachKey(func(hashes, values []uint64) {
		for i, hash := range hashes {
			cell := ht.findEmptyCell(hash)
			cell.Key, cell.Mapped = hash, values[i]
		}
	})
	ht.elemCnt = dm.elemCnt
	return nil
}

// FillGroupHashes returns the hash Int64HashMap would store for each value,
// indexed by value-1, so spill partitions do not depend on the index kind.
func (dm *Int64DirectMap) FillGroupHashes(dst []uint64) []uint64 {
	dst = dst[:dm.elemCnt]
	dm.forEachKey(func(hashes, values []uint64) {
		for i, hash := range hashes {
			dst[values[i]-1] = hash
		}
	})
	return dst
}

// forEachKey passes the Int64HashMap hashes and values of all keys in batches.
func (dm *Int64DirectMap) forEachKey(fn func(hashes, values []uint64)) {
	var keys, hashes, values [256]uint64
	n := 0
	flush := func() {
		if n > 0 {
			hashInt64Keys(keys[:n], hashes[:n])
			fn(hashes[:n], values[:n])
			n = 0
		}
	}
	for i, page := range dm.pages {
		if page == nil {
			continue
		}
		first := (dm.basePage + uint64(i)) << directPageBits
		for slot, value := range page {
			if value != 0 {
				keys[n], values[n] = first|uint64(slot), uint64(value)
				n++
				if n == len(keys) {
					flush()
				}
			}
		}
	}
	flush()
}

func (dm *Int64DirectMap) cellSite() mpool.AllocationSite {
	if dm.account == nil {
		return 0
	}
	return dm.account.cellSite
}

func (dm *Int64DirectMap) descriptorSite() mpool.AllocationSite {
	if dm.account == nil {
		return 0
	}
	return dm.account.descriptorSite
}
