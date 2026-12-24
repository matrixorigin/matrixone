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

package hashtable

// A lookup without a match is the most expensive one in a large table: it
// waits for memory and walks to the next empty cell, which is far in a full
// table. A miss filter answers most of these lookups from 16 bits per key,
// which fit into the CPU cache.
const (
	// missFilterWindow is how many lookups decide about the next ones.
	missFilterWindow = 4096
	// missFilterMaxKeys bounds the filter to 16 MiB. A larger one would wait
	// for memory itself.
	missFilterMaxKeys = 8 << 20
	// missFilterBuildShare delays the filter until a reader has missed as often
	// as a quarter of the table's cells. The filter is built from all cells,
	// which takes about as long as that many misses.
	missFilterBuildShare = 4
	missFilterBatch      = 256
)

// missFilter is a blocked Bloom filter: each key sets two bits of one word. It
// never changes after it is published.
type missFilter struct {
	words []uint64
	mask  uint64
	keys  uint64 // keys of the table when the filter was built
}

// missFilterSlot picks the word and the bits of a key. All of them come from
// the part of the first state word above the bits that pick its cell. The other
// state words are far from random for short keys.
func missFilterSlot(state *[3]uint64) (word, bits uint64) {
	h := state[0]
	return h >> 28, 1<<(h>>58) | 1<<(h>>52&63)
}

// FilteredLookups looks keys up for one reader of a table. It uses the table's
// miss filter while most of the reader's lookups find nothing. The readers of
// a table share its filter.
type FilteredLookups struct {
	total, totalMisses int
	window, misses     int // of the current window
	filtered           bool
}

// FindStringBatch does what ht.FindStringBatch does.
func (l *FilteredLookups) FindStringBatch(ht *StringHashMap, states [][3]uint64, keys [][]byte, values []uint64) {
	if len(ht.cells) == 1 || ht.elemCnt > missFilterMaxKeys {
		ht.FindStringBatch(states, keys, values)
		return
	}
	var filter *missFilter
	if l.filtered {
		filter = ht.missFilterFor(l)
	}
	if filter != nil {
		BytesBatchGenHashStates(&keys[0], &states[0], len(keys))
		ht.findFiltered(filter, states[:len(keys)], values)
	} else {
		ht.FindStringBatch(states, keys, values)
	}

	misses := 0 // not l.misses, which would be written for every miss
	for _, value := range values[:len(keys)] {
		if value == 0 {
			misses++
		}
	}
	l.misses += misses
	l.total += len(keys)
	if l.window += len(keys); l.window >= missFilterWindow {
		l.filtered = 2*l.misses > l.window
		l.totalMisses += l.misses
		l.window, l.misses = 0, 0
	}
}

// missFilterFor returns the table's filter. The first reader that has missed
// often enough, and more often than not, builds it, while the others go on
// without. It is nil when it is not there yet, when there is no memory for it,
// or when keys were added.
func (ht *StringHashMap) missFilterFor(l *FilteredLookups) *missFilter {
	filter := ht.filter.Load()
	if filter == nil {
		if uint64(l.totalMisses) < ht.cellCnt/missFilterBuildShare || 2*l.totalMisses <= l.total ||
			!ht.filterTried.CompareAndSwap(false, true) {
			return nil
		}
		if filter = ht.buildMissFilter(); filter == nil {
			return nil
		}
		ht.filter.Store(filter)
	}
	if filter.keys != ht.elemCnt {
		return nil
	}
	return filter
}

func (ht *StringHashMap) buildMissFilter() *missFilter {
	count := uint64(1)
	for 4*count < ht.elemCnt { // at least 16 bits per key
		count <<= 1
	}
	words, err := makeHashTableDescriptorSlice[uint64](int(count), ht.mp, ht.account, ht.descriptorSite())
	if err != nil {
		return nil // the filter only saves time
	}
	filter := &missFilter{words: words, mask: count - 1, keys: ht.elemCnt}
	for _, block := range ht.cells {
		for i := range block {
			if block[i].Mapped != 0 {
				word, bits := missFilterSlot(&block[i].HashState)
				words[word&filter.mask] |= bits
			}
		}
	}
	return filter
}

// freeMissFilter is for the owner of the table, when no reader is left.
func (ht *StringHashMap) freeMissFilter() {
	if filter := ht.filter.Swap(nil); filter != nil {
		freeHashTableDescriptorSlice(ht.mp, filter.words, ht.account)
	}
	ht.filterTried.Store(false)
}

func (ht *StringHashMap) findFiltered(filter *missFilter, states [][3]uint64, values []uint64) {
	var rows [missFilterBatch]uint16
	for len(states) > 0 {
		n := min(len(states), missFilterBatch)
		maybe := 0
		for i := range states[:n] {
			values[i] = 0
			word, bits := missFilterSlot(&states[i])
			rows[maybe] = uint16(i)
			if filter.words[word&filter.mask]&bits == bits {
				maybe++
			}
		}
		for start := 0; start < maybe; start += probeGroup {
			group := rows[start:min(maybe, start+probeGroup)]
			ht.prefetchProbeRows(states, group)
			for _, row := range group {
				values[row] = ht.findCell(&states[row]).Mapped
			}
		}
		states, values = states[n:], values[n:]
	}
}
