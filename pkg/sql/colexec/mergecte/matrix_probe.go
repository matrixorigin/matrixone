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

package mergecte

import (
	"math"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
)

// A full serial insertion unit reserves room for its length in both
// numbering tables before inserting. Once a whole large batch added no
// numbers, another unit of existing numbers cannot allocate. Both iterators
// have also grown to a full unit. Borrow that same storage for two readers.
func (k *bitMatrix) canProbe(vecs []*vector.Vector, n int) bool {
	if k.ctr.dedupWorkers < 2 || k.denseRows < defaultSplitRows || n < parallelRows || n > colexec.DefaultBatchSize {
		return false
	}
	a, b := k.columns[0].table.GroupCount(), k.columns[1].table.GroupCount()
	if a < 2 || a > math.MaxUint16 || b == 0 || b > math.MaxUint32 ||
		uint64(k.pairs-k.nullPairs) < (a*b+7)/8 {
		return false
	}
	// Another local query can arrive after the compiler chose the DOP.
	if marker := moruntime.QueryConcurrencyMarkerFromContext(k.proc.GetTopContext()); marker != nil && marker.Tracker.Active() > 1 {
		return false
	}
	for _, v := range vecs {
		// First access to a dictionary can modify it. Number NULLs serially.
		if v.IsDict() || v.HasNull() {
			return false
		}
	}
	return true
}

// probe borrows one iterator and its fixed numbering array per reader. The
// split is a serial unit boundary. A nil result on either side discards both
// lists before any mutation, including on a failed lookup.
func (k *bitMatrix) probe(vecs []*vector.Vector, start, n, split int) [2][]uint64 {
	var second []uint64
	var wg sync.WaitGroup
	wg.Go(func() { second = k.findPairs(1, vecs, start, split, n) })
	first := k.findPairs(0, vecs, start, 0, split)
	wg.Wait()
	if first == nil || second == nil {
		return [2][]uint64{}
	}
	return [2][]uint64{first, second}
}

// The first half holds source numbers while the iterator looks up targets.
// The second records possible winners in input order, with the offset in the
// batch in the top 16 bits, source in the next 16 and target in the low 32.
func (k *bitMatrix) findPairs(w int, vecs []*vector.Vector, start, lo, hi int) []uint64 {
	col := &k.columns[w]
	it := col.iterator
	defer hashmap.IteratorChangeOwner(it, col.table)
	const step = hashmap.UnitLimit / 2
	sources := col.numbers[:step]
	misses := col.numbers[step:step]
	for from := lo; from < hi; from += step {
		count := min(step, hi-from)
		hashmap.IteratorChangeOwner(it, k.columns[0].table)
		ids, _, err := it.Find(start+from, count, vecs[:1])
		if err != nil {
			return nil
		}
		copy(sources, ids)
		hashmap.IteratorChangeOwner(it, k.columns[1].table)
		targets, _, err := it.Find(start+from, count, vecs[1:])
		if err != nil {
			return nil
		}
		for i, target := range targets {
			source := sources[i]
			// Number zero means unknown here, even if NULL bits are set.
			row := k.rows[source]
			if source == 0 || target == 0 || target/64 >= uint64(len(row)) {
				return nil
			}
			if row[target/64]&(1<<(target%64)) != 0 {
				continue
			}
			if len(misses) == cap(misses) {
				return nil
			}
			misses = append(misses, uint64(from+i)<<48|source<<32|target)
		}
	}
	return misses
}

// insertProbed consumes two complete lists in input order. Keep insertUnit's
// boundaries even for known duplicates. A move before a unit gives packed
// keys that unit first, then the remaining suffix, just as insertUnit does.
func (k *bitMatrix) insertProbed(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap, split int, hints [2][]uint64) error {
	misses := hints[0]
	for i := 0; i < n; i += hashmap.UnitLimit {
		rows := min(n-i, hashmap.UnitLimit)
		if k.columns[0].full(rows, k.maxNumbers) || k.columns[1].full(rows, k.maxNumbers) || k.large() && k.moveFits() {
			if err := k.convert(); err != nil {
				return err
			}
			if err := k.packed.insert(vecs, start+i, rows, inserted); err != nil {
				return err
			}
			return k.insertSerial(vecs, start+i+rows, n-i-rows, inserted)
		}
		if i == split {
			misses = hints[1]
		}
		for len(misses) > 0 && int(misses[0]>>48) < i+rows {
			m := misses[0]
			misses = misses[1:]
			// Both readers saw the original bits. Recheck for an earlier winner.
			source, target := uint16(m>>32), uint32(m)
			row := k.rows[source]
			word, bit := target/64, uint64(1)<<(target%64)
			if row[word]&bit == 0 {
				row[word] |= bit
				k.pairs++
				inserted.Add(uint64(start) + (m >> 48))
			}
		}
		// Even a single new bit can change the packed size at this boundary.
		if (k.sparse(0, 0, 0) || k.large()) && k.moveFits() {
			if err := k.convert(); err != nil {
				return err
			}
			return k.insertSerial(vecs, start+i+rows, n-i-rows, inserted)
		}
	}
	return nil
}
