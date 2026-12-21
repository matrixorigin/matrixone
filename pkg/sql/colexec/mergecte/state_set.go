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
	"runtime"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
)

const (
	// defaultSplitRows is the number of rows inserted after which a set of
	// hash states is split over several workers, so that a short recursion
	// keeps one table and no workers.
	defaultSplitRows = 1 << 14
	// parallelRows is the fewest rows of a batch for which the workers are
	// woken. A smaller batch costs less than waking them.
	parallelRows = 4096
	// maxDedupWorkers bounds the tables, and so the workers, of one set.
	maxDedupWorkers = 8
	// maxSplitKeys is the most keys a table may hold to be split: moving
	// more would cost more than splitting can win back soon.
	maxSplitKeys = 1 << 22
	// moveBatch is the number of keys a worker moves at once in a split.
	moveBatch = 256
	// skipRow is the table of a row not to insert.
	skipRow = 0xff
)

// hashRows writes the states of rows [from, to) of a batch to states[:to-from].
// Several workers call it at once, each with its own number w and rows.
type hashRows[S state] func(w, from, to int, states []S) error

// stateSet deduplicates keys given by their hash states. Its key set inserts
// rows UnitLimit at a time, with buffers of that size, into one table. Once
// splitRows rows have been inserted, its keys move to one table per worker,
// and every large batch is inserted by all workers at once: each hashes a
// share of the rows and then inserts the rows of its table. The one table is
// kept until the first such batch is in. If that batch fails, the set goes
// back to the one table; if a later one fails before it changes a table, as
// for want of memory for its larger buffers, the set frees them and inserts
// every batch UnitLimit rows at a time from then on, each row into its table. A key's table is chosen by the
// high bits of the first word of its state, as the tables index their cells
// by the low bits. The rows of a key keep their order, so the first of them is
// the one marked new, as on one table.
type stateSet[S state] struct {
	newTable  func() (stateTable[S], error)
	scratch   scratch
	tables    []stateTable[S]
	workers   int
	splitRows int
	inserted  int
	// crew inserts into the tables once there are several.
	crew *crew
	// hashAlone tells that hashing on several workers failed, and onHashAlone
	// releases what those workers held for it. narrow tells that inserting
	// on all workers failed. unsplit is the one table before the split, kept
	// until the first batch is in the split tables.
	hashAlone   bool
	onHashAlone func()
	narrow      bool
	unsplit     stateTable[S]
	// The rows, states, tables and values of UnitLimit rows inserted at once.
	chunkRows   [hashmap.UnitLimit]int32
	chunkStates [hashmap.UnitLimit]S
	chunkParts  [hashmap.UnitLimit]uint8
	values      [hashmap.UnitLimit]uint64

	// The buffers of a batch on several tables, which grow with the batches:
	// its states, each row's table, and its rows and states by table.
	states      []S
	splitValues []uint64
	part        []uint8
	rows        []int32
	sorted      []S
	// How many rows each worker hashed for each table, where each table's
	// rows start in rows and sorted, and how many of them are new keys.
	counts [][maxDedupWorkers]int
	parts  []int
	news   []int
	errs   []error
}

// newStateSet creates the set with one table. workers and splitRows of 0
// take the defaults.
func newStateSet[S state](
	newTable func() (stateTable[S], error),
	sc scratch,
	workers int,
	splitRows int,
) (*stateSet[S], error) {
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if splitRows <= 0 {
		splitRows = defaultSplitRows
	}
	table, err := newTable()
	if err != nil {
		return nil, err
	}
	return &stateSet[S]{
		newTable:  newTable,
		scratch:   sc,
		tables:    []stateTable[S]{table},
		workers:   min(workers, maxDedupWorkers),
		splitRows: splitRows,
	}, nil
}

// wide reports whether a batch of n rows is inserted by all workers at once,
// as from the batch on which the set splits.
func (s *stateSet[S]) wide(n int) bool {
	s.inserted += n
	if n < parallelRows || s.narrow {
		return false
	}
	if len(s.tables) == 1 && s.workers > 1 && s.inserted >= s.splitRows &&
		s.tables[0].cardinality() <= maxSplitKeys {
		if err := s.splitTables(n); err != nil {
			// The one table is still whole: go on with it alone.
			s.workers = 1
		}
	}
	return len(s.tables) > 1
}

// settle ends a batch inserted on all workers, which changed a table or not
// and failed or not, and reports whether the batch is to be inserted again
// UnitLimit rows at a time.
func (s *stateSet[S]) settle(changed bool, err error) (bool, error) {
	switch {
	case err == nil:
		if s.unsplit != nil {
			s.unsplit.free()
			s.unsplit = nil
		}
		return false, nil
	case s.unsplit != nil:
		// The first batch after the split: the one table has not changed.
		s.undoSplit()
		return true, nil
	case changed:
		return false, err
	}
	s.goNarrow()
	return true, nil
}

// goNarrow makes the set insert UnitLimit rows at a time from now on, and
// frees what inserting on all workers held. It reports whether it freed
// anything.
func (s *stateSet[S]) goNarrow() bool {
	held := !s.narrow && (len(s.tables) > 1 || !s.hashAlone)
	s.narrow = true
	s.alone()
	s.stopCrew()
	s.freeScratch()
	return held
}

// alone makes the set hash on one worker from now on, and releases what the
// others held for it.
func (s *stateSet[S]) alone() {
	if !s.hashAlone {
		s.hashAlone = true
		if s.onHashAlone != nil {
			s.onHashAlone()
		}
	}
}

// insertChunk inserts at most UnitLimit states whose take is not 0, all with
// a nil take, each into its table, and marks the new ones in inserted, at
// start + their index.
func (s *stateSet[S]) insertChunk(states []S, take []int64, start int, inserted *bitmap.Bitmap) error {
	if len(s.tables) == 1 {
		return insertNew(s.tables[0], states, take, s.values[:len(states)], start, inserted)
	}
	keys := s.keys()
	err := s.insertParts(states, take, start, inserted)
	if err != nil && s.keys() == keys && s.goNarrow() {
		// What inserting on all workers held may be what the tables need.
		err = s.insertParts(states, take, start, inserted)
	}
	return err
}

// keys is the number of keys in the tables.
func (s *stateSet[S]) keys() uint64 {
	var keys uint64
	for _, table := range s.tables {
		keys += table.cardinality()
	}
	return keys
}

// insertParts is insertChunk on several tables.
func (s *stateSet[S]) insertParts(states []S, take []int64, start int, inserted *bitmap.Bitmap) error {
	// Put the rows of each table together, in their order.
	var next [maxDedupWorkers + 1]int
	parts := s.chunkParts[:len(states)]
	for i := range states {
		parts[i] = skipRow
		if take == nil || take[i] != 0 {
			parts[i] = s.tableOf(stateWord(&states[i]))
			next[parts[i]+1]++
		}
	}
	for p := range s.tables {
		next[p+1] += next[p]
	}
	for i, p := range parts {
		if p != skipRow {
			s.chunkRows[next[p]], s.chunkStates[next[p]] = int32(i), states[i]
			next[p]++
		}
	}
	from := 0
	for p, table := range s.tables {
		to := next[p]
		if from == to {
			continue
		}
		known := table.cardinality()
		values := s.values[from:to]
		if err := table.insert(nil, s.chunkStates[from:to], values); err != nil {
			return err
		}
		for i, value := range values {
			if value > known {
				known++
				inserted.Add(uint64(start + int(s.chunkRows[from+i])))
			}
		}
		from = to
	}
	return nil
}

// insertBatch hashes n rows on all workers and inserts the states of those
// whose take is not 0, all with a nil take, into the tables. It marks the rows
// of new keys in inserted, at start + their index; of the rows of one key, the
// first. It reports whether it changed a table, which it does not when it
// fails before inserting.
func (s *stateSet[S]) insertBatch(n int, hash hashRows[S], take []int64, start int, inserted *bitmap.Bitmap) (bool, error) {
	if err := s.grow(n); err != nil {
		return false, err
	}
	// Alone, every share is hashed with the scratch of the first worker.
	hashParallel := !s.hashAlone
	if err := s.run(hashParallel, func(w int) error {
		worker := 0
		if hashParallel {
			worker = w
		}
		return s.hashShare(w, worker, n, hash, take)
	}); err != nil {
		return false, err
	}
	s.locateTables()
	keys := s.keys()
	if err := s.run(true, func(p int) error { return s.insertTable(p, n) }); err != nil {
		// A table that failed to grow did not change.
		return s.keys() != keys, err
	}
	for p := range s.tables {
		for _, row := range s.rows[s.parts[p] : s.parts[p]+s.news[p]] {
			inserted.Add(uint64(start + int(row)))
		}
	}
	return true, nil
}

// grow makes room for a batch of n rows on several tables.
func (s *stateSet[S]) grow(n int) error {
	if err := growScratch(s.scratch, &s.states, n); err != nil {
		return err
	}
	if err := growScratch(s.scratch, &s.splitValues, n); err != nil {
		return err
	}
	if err := growScratch(s.scratch, &s.part, n); err != nil {
		return err
	}
	if err := growScratch(s.scratch, &s.rows, n); err != nil {
		return err
	}
	return growScratch(s.scratch, &s.sorted, n)
}

func (s *stateSet[S]) freeScratch() {
	freeScratch(s.scratch, &s.states)
	freeScratch(s.scratch, &s.splitValues)
	freeScratch(s.scratch, &s.part)
	freeScratch(s.scratch, &s.rows)
	freeScratch(s.scratch, &s.sorted)
}

// tableOf returns the table of a state's first word.
func (s *stateSet[S]) tableOf(word uint64) uint8 {
	return uint8((word >> 32) * uint64(len(s.tables)) >> 32)
}

// hashShare hashes share w of the n rows, as the given worker, and finds their
// tables. A share is whole UnitLimit rows but the last, so that a key set
// hashes the chunks it would hash alone.
func (s *stateSet[S]) hashShare(w, worker, n int, hash hashRows[S], take []int64) error {
	chunks := (n + hashmap.UnitLimit - 1) / hashmap.UnitLimit
	from := min(n, w*chunks/len(s.tables)*hashmap.UnitLimit)
	to := min(n, (w+1)*chunks/len(s.tables)*hashmap.UnitLimit)
	if err := hash(worker, from, to, s.states[from:to]); err != nil {
		return err
	}
	var counts [maxDedupWorkers]int
	part := s.part[from:to]
	switch states := any(s.states[from:to]).(type) {
	case [][3]uint64:
		for i := range states {
			part[i] = s.tableOf(states[i][0])
		}
	case []uint64:
		for i := range states {
			part[i] = s.tableOf(states[i])
		}
	}
	for i := range part {
		if take != nil && take[from+i] == 0 {
			part[i] = skipRow
			continue
		}
		counts[part[i]]++
	}
	for p := range s.tables {
		s.counts[p][w] = counts[p]
	}
	return nil
}

// locateTables sets where each table's rows start: after those of the tables
// before it.
func (s *stateSet[S]) locateTables() {
	from := 0
	for p := range s.tables {
		s.parts[p] = from
		for _, count := range s.counts[p][:len(s.tables)] {
			from += count
		}
	}
}

// insertTable finds the rows of table p and inserts them, in their order, and
// moves the rows of its new keys to the front of its rows, their number in
// news[p].
func (s *stateSet[S]) insertTable(p, n int) error {
	from := s.parts[p]
	to := from
	for _, count := range s.counts[p][:len(s.tables)] {
		to += count
	}
	rows, sorted := s.rows[from:to], s.sorted[from:to]
	k := 0
	for i, part := range s.part[:n] {
		if int(part) == p {
			rows[k], sorted[k] = int32(i), s.states[i]
			k++
		}
	}
	table := s.tables[p]
	next := table.cardinality()
	values := s.splitValues[from:to]
	if err := insertChunks(table, nil, sorted, values); err != nil {
		return err
	}
	news := 0
	for i, value := range values {
		if value > next {
			next++
			rows[news] = rows[i]
			news++
		}
	}
	s.news[p] = news
	return nil
}

// run calls f for each table, in parallel each on a worker of the crew, and
// returns the first error.
func (s *stateSet[S]) run(parallel bool, f func(p int) error) error {
	call := func(p int) { s.errs[p] = f(p) }
	if parallel {
		s.crew.run(call)
	} else {
		for p := range s.tables {
			call(p)
		}
	}
	for _, err := range s.errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// splitTables copies the keys of the one table to a table per worker and makes
// room for a batch of n rows. Every key is new in its table. The one table is
// kept in unsplit. When it fails, the one table is kept and all else is freed.
func (s *stateSet[S]) splitTables(n int) (err error) {
	old := s.tables[0]
	s.tables = make([]stateTable[S], s.workers)
	s.unsplit = old
	defer func() {
		if err != nil {
			s.undoSplit()
		}
	}()
	s.counts = make([][maxDedupWorkers]int, s.workers)
	s.parts = make([]int, s.workers)
	s.news = make([]int, s.workers)
	s.errs = make([]error, s.workers)
	for p := range s.tables {
		if s.tables[p], err = s.newTable(); err != nil {
			return err
		}
	}
	if err = s.grow(n); err != nil {
		return err
	}
	s.crew = newCrew(s.workers)
	return s.run(true, func(p int) error { return s.moveKeys(old, p) })
}

// undoSplit goes back to the one table, which has not changed since the split,
// and frees the split tables, workers and buffers. The set stays on one table.
func (s *stateSet[S]) undoSplit() {
	s.stopCrew()
	s.alone()
	for _, table := range s.tables {
		if table != nil {
			table.free()
		}
	}
	s.tables = []stateTable[S]{s.unsplit}
	s.unsplit = nil
	s.freeScratch()
	s.counts, s.parts, s.news, s.errs = nil, nil, nil, nil
	s.workers = 1
}

// moveKeys inserts the keys of old that belong to table p.
func (s *stateSet[S]) moveKeys(old stateTable[S], p int) error {
	table := s.tables[p]
	// A table gets about its share of the keys.
	if err := table.reserve(old.cardinality() / uint64(len(s.tables))); err != nil {
		return err
	}
	var states [moveBatch]S
	var values [moveBatch]uint64
	n := 0
	if err := old.each(func(state *S) error {
		if int(s.tableOf(stateWord(state))) != p {
			return nil
		}
		states[n] = *state
		if n++; n < moveBatch {
			return nil
		}
		n = 0
		return table.insert(nil, states[:], values[:])
	}); err != nil {
		return err
	}
	return table.insert(nil, states[:n], values[:n])
}

// size is the memory of the tables and of the buffers that grow with the
// batches.
func (s *stateSet[S]) size() int64 {
	size := s.tableSize()
	if s.unsplit != nil {
		size += s.unsplit.size()
	}
	elem := stateBytes[S]()
	return size + scratchSize(s.states, elem) + scratchSize(s.splitValues, 8) +
		scratchSize(s.part, 1) + scratchSize(s.rows, 4) + scratchSize(s.sorted, elem)
}

// tableSize is the memory of the tables.
func (s *stateSet[S]) tableSize() int64 {
	var size int64
	for _, table := range s.tables {
		if table != nil {
			size += table.size()
		}
	}
	return size
}

func (s *stateSet[S]) stopCrew() {
	if s.crew != nil {
		s.crew.stop()
		s.crew = nil
	}
}

func (s *stateSet[S]) free() {
	s.stopCrew()
	if s.unsplit != nil {
		s.unsplit.free()
		s.unsplit = nil
	}
	for _, table := range s.tables {
		if table != nil {
			table.free()
		}
	}
	s.tables = nil
	s.freeScratch()
}
