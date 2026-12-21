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
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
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
	// each calls f with the state of every key.
	each(f func(*S)) error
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

func (t stringTable) each(f func(*[3]uint64)) error {
	var it hashtable.StringHashMapIterator
	it.Init(t.t)
	for range t.t.Cardinality() {
		cell, err := it.Next()
		if err != nil {
			return err
		}
		f(&cell.HashState)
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

func (t intTable) each(f func(*uint64)) error {
	var it hashtable.Int64HashMapIterator
	it.Init(t.t)
	for range t.t.Cardinality() {
		cell, err := it.Next()
		if err != nil {
			return err
		}
		f(&cell.Key)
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
		return *s
	}
	return 0
}

// insertNew inserts the states of the rows whose take is not 0, all with a nil
// take, and marks the new ones in inserted, at start + their index.
func insertNew[S state](table stateTable[S], states []S, take []int64, values []uint64, start int, inserted *bitmap.Bitmap) error {
	next := table.cardinality()
	if err := table.insert(take, states, values); err != nil {
		return err
	}
	// Within the rows, a new key gets the next number.
	for i, value := range values {
		if (take == nil || take[i] != 0) && value > next {
			next++
			inserted.Add(uint64(start + i))
		}
	}
	return nil
}
