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
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
)

// state is the hash state of a key: 192 bits for the table of strings, 64
// for the table of integers. Either tells keys apart, and its first word
// spreads them.
type state interface {
	[3]uint64 | uint64
}

// stateTable is a table of keys given by their states.
type stateTable[S state] interface {
	// insert inserts the states whose take is not 0, all with a nil take,
	// and sets values to their keys' numbers: a new key gets the next one.
	insert(take []int64, states []S, values []uint64) error
	// reserve makes room for n more keys.
	reserve(n uint64) error
	// setLoadScale makes the table one of scale that share their keys.
	setLoadScale(scale uint64)
	// each calls f with the state of every key, until f fails.
	each(f func(*S) error) error
	cardinality() uint64
	size() int64
	free()
}

// stringTable holds 192-bit states.
type stringTable struct{ t *hashtable.StringHashMap }

func (t stringTable) insert(take []int64, states [][3]uint64, values []uint64) error {
	return t.t.InsertHashStates(take, states, values)
}

func (t stringTable) reserve(n uint64) error { return t.t.ResizeOnDemand(n) }

func (t stringTable) setLoadScale(scale uint64) { t.t.SetLoadScale(scale) }

func (t stringTable) each(f func(*[3]uint64) error) error {
	var it hashtable.StringHashMapIterator
	it.Init(t.t)
	for range t.t.Cardinality() {
		cell, err := it.Next()
		if err != nil {
			return err
		}
		if err := f(&cell.HashState); err != nil {
			return err
		}
	}
	return nil
}

func (t stringTable) cardinality() uint64 { return t.t.Cardinality() }
func (t stringTable) size() int64         { return t.t.Size() }
func (t stringTable) free()               { t.t.Free() }

// intTable holds 64-bit states.
type intTable struct{ t *hashtable.Int64HashMap }

func (t intTable) insert(take []int64, states []uint64, values []uint64) error {
	return t.t.InsertHashes(take, states, values)
}

func (t intTable) reserve(n uint64) error { return t.t.ResizeOnDemand(int(n)) }

func (t intTable) setLoadScale(scale uint64) { t.t.SetLoadScale(scale) }

func (t intTable) each(f func(*uint64) error) error {
	var it hashtable.Int64HashMapIterator
	it.Init(t.t)
	for range t.t.Cardinality() {
		cell, err := it.Next()
		if err != nil {
			return err
		}
		if err := f(&cell.Key); err != nil {
			return err
		}
	}
	return nil
}

func (t intTable) cardinality() uint64 { return t.t.Cardinality() }
func (t intTable) size() int64         { return t.t.Size() }
func (t intTable) free()               { t.t.Free() }

// stateWord returns the first word of a state.
func stateWord[S state](s *S) uint64 {
	switch s := any(s).(type) {
	case *[3]uint64:
		return s[0]
	case *uint64:
		// The CRC hash of an integer keeps its high bits.
		return hashtable.Mix64(*s)
	}
	return 0
}

// stateBytes is the size of a state.
func stateBytes[S state]() int64 {
	var s S
	if _, ok := any(s).(uint64); ok {
		return 8
	}
	return 24
}

// insertNew inserts the states of the rows whose take is not 0, all with a nil
// take, and marks the new ones in inserted, at start + their index.
func insertNew[S state](table stateTable[S], states []S, take []int64, values []uint64, start int, inserted *bitmap.Bitmap) error {
	next := table.cardinality()
	done, err := insertChunks(table, take, states, values, hashmap.UnitLimit)
	// Within the rows, a new key gets the next number. The rows of the
	// chunks that went in are marked even when a later one failed.
	for i, value := range values[:done] {
		if (take == nil || take[i] != 0) && value > next {
			next++
			inserted.Add(uint64(start + i))
		}
	}
	return err
}

// scratch allocates the buffers that grow with the batches, charged to the
// operator as its tables are.
type scratch struct {
	mp         *mpool.MPool
	allocation *colexec.SetOperationAllocation
}

// growScratch makes *s at least n long.
func growScratch[T any](sc scratch, s *[]T, n int) error {
	next, err := colexec.GrowSetOperationSlice(*s, n, sc.mp, sc.allocation)
	if err != nil {
		return err
	}
	*s = next
	return nil
}

// scratchSize is the memory of *s.
func scratchSize[T any](s []T, elem int64) int64 { return int64(cap(s)) * elem }

func freeScratch[T any](sc scratch, s *[]T) {
	if cap(*s) > 0 {
		mpool.FreeSlice(sc.mp, *s)
	}
	*s = nil
}

// insertChunks inserts states as table.insert does, chunk at a time, so that a
// table grows for the new keys of a batch and not for its rows. It returns how
// many states it inserted: a chunk goes in whole or not at all.
func insertChunks[S state](table stateTable[S], take []int64, states []S, values []uint64, chunk int) (int, error) {
	for i := 0; i < len(states); i += chunk {
		end := min(len(states), i+chunk)
		var takeChunk []int64
		if take != nil {
			takeChunk = take[i:end]
		}
		if err := table.insert(takeChunk, states[i:end], values[i:end]); err != nil {
			return i, err
		}
	}
	return len(states), nil
}
