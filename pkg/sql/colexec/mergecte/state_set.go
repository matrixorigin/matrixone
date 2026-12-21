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
	// moveBatch is the number of keys a worker moves at once in a split.
	moveBatch = 256
	// skipRow is the table of a row not to insert.
	skipRow = 0xff
)

// hashRows writes the states of rows [from, to) of a batch to states[from:to].
// Several workers call it at once, each with its own number w and rows.
type hashRows[S state] func(w, from, to int, states []S) error

// stateSet deduplicates keys given by their hash states. It starts as one
// table. Once splitRows rows have been inserted, its keys move to one table
// per worker, and every large batch is inserted by all workers: each hashes a
// share of the rows and then inserts the rows of its table. A key's table is
// chosen by the high bits of the first word of its state, as the tables index
// their cells by the low bits. The rows of a key keep their order, so the
// first of them is the one marked new, as on one table.
type stateSet[S state] struct {
	newTable  func() (stateTable[S], error)
	scratch   scratch
	tables    []stateTable[S]
	workers   int
	splitRows int
	inserted  int
	// crew inserts into the tables once there are several.
	crew *crew

	// The buffers that grow with the batches. The rows of a batch by table: each row's table, how many rows each
	// worker hashed for each table, and where each table's rows start in
	// rows and sorted. A table's first news rows are those of new keys.
	states []S
	values []uint64
	part   []uint8
	counts [][maxDedupWorkers]int
	parts  []int
	news   []int
	errs   []error
	rows   []int32
	sorted []S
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

// insert hashes n rows and inserts the states of those whose take is not 0,
// all with a nil take. It marks the rows of new keys in inserted, at start +
// their index; of the rows of one key, the first.
func (s *stateSet[S]) insert(n int, hash hashRows[S], take []int64, start int, inserted *bitmap.Bitmap) error {
	if err := s.grow(n); err != nil {
		return err
	}
	s.inserted += n
	if len(s.tables) == 1 && s.workers > 1 && s.inserted >= s.splitRows && n >= parallelRows {
		if err := s.split(); err != nil {
			// The one table is still whole: go on with it alone.
			s.workers = 1
		}
	}
	if len(s.tables) == 1 {
		states := s.states[:n]
		if err := hash(0, 0, n, states); err != nil {
			return err
		}
		return insertNew(s.tables[0], states, take, s.values[:n], start, inserted)
	}
	// A small batch is inserted by this goroutine alone, table by table,
	// with the scratch of the first worker.
	parallel := n >= parallelRows
	if err := s.run(parallel, func(w int) error {
		worker := 0
		if parallel {
			worker = w
		}
		return s.hashShare(w, worker, n, hash, take)
	}); err != nil {
		return err
	}
	if err := s.run(parallel, func(p int) error { return s.insertTable(p, n) }); err != nil {
		return err
	}
	for p := range s.tables {
		for _, row := range s.rows[s.parts[p] : s.parts[p]+s.news[p]] {
			inserted.Add(uint64(start + int(row)))
		}
	}
	return nil
}

// grow makes room for n rows in the scratch; for their tables too once there
// are several tables.
func (s *stateSet[S]) grow(n int) error {
	if err := growScratch(s.scratch, &s.states, n); err != nil {
		return err
	}
	if err := growScratch(s.scratch, &s.values, n); err != nil {
		return err
	}
	if len(s.tables) == 1 {
		return nil
	}
	if err := growScratch(s.scratch, &s.part, n); err != nil {
		return err
	}
	if err := growScratch(s.scratch, &s.rows, n); err != nil {
		return err
	}
	return growScratch(s.scratch, &s.sorted, n)
}

// tableOf returns the table of a state's first word.
func (s *stateSet[S]) tableOf(word uint64) uint8 {
	return uint8((word >> 32) * uint64(len(s.tables)) >> 32)
}

// hashShare hashes share w of the n rows, as the given worker, and finds their
// tables.
func (s *stateSet[S]) hashShare(w, worker, n int, hash hashRows[S], take []int64) error {
	from, to := w*n/len(s.tables), (w+1)*n/len(s.tables)
	if err := hash(worker, from, to, s.states); err != nil {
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

// insertTable inserts the rows of table p, in their order, after the rows of
// the tables before it, and moves the rows of its new keys to the front of
// its rows, their number in news[p].
func (s *stateSet[S]) insertTable(p, n int) error {
	from := 0
	for q := range p {
		for _, count := range s.counts[q][:len(s.tables)] {
			from += count
		}
	}
	to := from
	for _, count := range s.counts[p][:len(s.tables)] {
		to += count
	}
	s.parts[p] = from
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
	values := s.values[from:to]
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

// split moves the keys of the one table to a table per worker. Every key is
// new in its table. When it fails, the one table is kept.
func (s *stateSet[S]) split() (err error) {
	old := s.tables[0]
	tables := make([]stateTable[S], s.workers)
	s.tables = tables
	defer func() {
		if err != nil {
			s.stopCrew()
			for _, table := range tables {
				if table != nil {
					table.free()
				}
			}
			s.tables = []stateTable[S]{old}
		}
	}()
	s.counts = make([][maxDedupWorkers]int, s.workers)
	s.parts = make([]int, s.workers)
	s.news = make([]int, s.workers)
	s.errs = make([]error, s.workers)
	for p := range tables {
		if tables[p], err = s.newTable(); err != nil {
			return err
		}
	}
	if err = s.grow(len(s.states)); err != nil {
		return err
	}
	s.crew = newCrew(s.workers)
	if err = s.run(true, func(p int) error { return s.moveKeys(old, p) }); err != nil {
		return err
	}
	old.free()
	return nil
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
	var err error
	if eachErr := old.each(func(state *S) {
		if err != nil || int(s.tableOf(stateWord(state))) != p {
			return
		}
		states[n] = *state
		if n++; n == moveBatch {
			err = table.insert(nil, states[:n], values[:n])
			n = 0
		}
	}); eachErr != nil {
		return eachErr
	}
	if err != nil {
		return err
	}
	return table.insert(nil, states[:n], values[:n])
}

func (s *stateSet[S]) size() int64 {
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
	for _, table := range s.tables {
		if table != nil {
			table.free()
		}
	}
	s.tables = nil
	freeScratch(s.scratch, &s.states)
	freeScratch(s.scratch, &s.values)
	freeScratch(s.scratch, &s.part)
	freeScratch(s.scratch, &s.rows)
	freeScratch(s.scratch, &s.sorted)
}
