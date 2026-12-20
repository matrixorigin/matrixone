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

import (
	"encoding/binary"
	"fmt"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/stretchr/testify/require"
)

const (
	filterTestKeys  = 200_000
	filterTestBatch = 256
)

// idKeys returns the keys of ids first, first+1, ... of width bytes. They look
// like ids in a database: two small numbers with the same high bits, and no
// mixing that would hide a filter that takes its bits from a bad place.
func idKeys(first, n, width int) [][]byte {
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = make([]byte, width)
		id := uint64(first + i)
		binary.LittleEndian.PutUint64(keys[i], 1<<44|id>>9)
		binary.LittleEndian.PutUint64(keys[i][8:], 1<<43|id&511)
	}
	return keys
}

func newFilterTestMap(t testing.TB, mp *mpool.MPool, width int) *StringHashMap {
	ht := new(StringHashMap)
	require.NoError(t, ht.Init(mp))
	states, values := make([][3]uint64, filterTestBatch), make([]uint64, filterTestBatch)
	for first := 0; first < filterTestKeys; first += filterTestBatch {
		n := min(filterTestBatch, filterTestKeys-first)
		require.NoError(t, ht.InsertStringBatch(states, idKeys(first, n, width), values))
	}
	require.Greater(t, len(ht.cells), 1)
	return ht
}

// lookUp looks n keys up, of which those below filterTestKeys are present, and
// checks every value.
func lookUp(t testing.TB, ht *StringHashMap, l *FilteredLookups, first, n, width int) {
	states, values := make([][3]uint64, filterTestBatch), make([]uint64, filterTestBatch)
	for ; n > 0; n, first = n-filterTestBatch, first+filterTestBatch {
		count := min(n, filterTestBatch)
		l.FindStringBatch(ht, states, idKeys(first, count, width), values)
		for i, value := range values[:count] {
			want := uint64(first + i + 1)
			if first+i >= filterTestKeys {
				want = 0
			}
			if value != want {
				t.Errorf("key %d: value %d, want %d", first+i, value, want)
				return
			}
		}
	}
}

func TestMissFilterFollowsTheMisses(t *testing.T) {
	for _, width := range []int{16, 17, 24, 40} {
		t.Run(fmt.Sprintf("width %d", width), func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			ht := newFilterTestMap(t, mp, width)
			defer ht.Free()

			var l FilteredLookups
			lookUp(t, ht, &l, 0, filterTestKeys, width)
			require.False(t, l.filtered)
			require.Nil(t, ht.filter.Load(), "no filter while all keys are found")

			lookUp(t, ht, &l, filterTestKeys, 3*filterTestKeys/4, width)
			require.True(t, l.filtered)
			require.Nil(t, ht.filter.Load(), "no filter while fewer keys are missing than found")
			lookUp(t, ht, &l, filterTestKeys, filterTestKeys/2, width)
			filter := ht.filter.Load()
			require.NotNil(t, filter)
			require.GreaterOrEqual(t, 64*len(filter.words), 16*filterTestKeys)

			passed, states := 0, make([][3]uint64, filterTestBatch)
			for first := filterTestKeys; first < 2*filterTestKeys; first += filterTestBatch {
				keys := idKeys(first, filterTestBatch, width)
				BytesBatchGenHashStates(&keys[0], &states[0], len(keys))
				for i := range states {
					word, bits := missFilterSlot(&states[i])
					if filter.words[word&filter.mask]&bits == bits {
						passed++
					}
				}
			}
			require.Less(t, passed, filterTestKeys/20, "the filter stops the misses")

			lookUp(t, ht, &l, 0, 4*missFilterWindow, width)
			require.False(t, l.filtered, "found keys turn it off")
			lookUp(t, ht, &l, filterTestKeys-missFilterWindow, 3*missFilterWindow+7, width)
			require.Same(t, filter, ht.filter.Load())
		})
	}
}

func TestMissFilterWaitsForEnoughMisses(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ht := newFilterTestMap(t, mp, 16)
	defer ht.Free()
	need := int(ht.cellCnt / missFilterBuildShare)
	var l FilteredLookups
	lookUp(t, ht, &l, filterTestKeys, need, 16)
	require.True(t, l.filtered)
	require.Nil(t, ht.filter.Load())
	lookUp(t, ht, &l, filterTestKeys, 1, 16)
	require.NotNil(t, ht.filter.Load())

	// A second reader needs no lookups of its own to use it, only its misses.
	var second FilteredLookups
	lookUp(t, ht, &second, filterTestKeys, 2*missFilterWindow, 16)
	require.True(t, second.filtered)
}

// Batches of any length, in which a few keys are present, through the filter.
func TestMissFilterFindsTheFewPresentKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ht := newFilterTestMap(t, mp, 16)
	defer ht.Free()
	var l FilteredLookups
	lookUp(t, ht, &l, filterTestKeys, filterTestKeys, 16)
	require.NotNil(t, ht.filter.Load())
	for _, n := range []int{1, 15, 16, 17, 255, missFilterBatch, missFilterBatch + 1, 3*missFilterBatch + 5} {
		for _, every := range []int{3, 13, n} {
			keys, missing := idKeys(0, n, 16), idKeys(filterTestKeys, n, 16)
			for i := range keys {
				if i%every != every-1 {
					keys[i] = missing[i]
				}
			}
			require.True(t, l.filtered)
			states, values := make([][3]uint64, n), make([]uint64, n)
			l.FindStringBatch(ht, states, keys, values)
			for i, value := range values {
				want := uint64(0)
				if i%every == every-1 {
					want = uint64(i + 1)
				}
				require.Equal(t, want, value, "%d keys, row %d", n, i)
			}
		}
	}
}

// A key that is added after the filter was built must be found.
func TestMissFilterIsNotUsedForAChangedTable(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ht := newFilterTestMap(t, mp, 16)
	defer ht.Free()
	var l FilteredLookups
	lookUp(t, ht, &l, filterTestKeys, 1<<18, 16)
	require.NotNil(t, ht.filter.Load())

	keys, states, values := idKeys(1<<30, 100, 16), make([][3]uint64, 100), make([]uint64, 100)
	require.NoError(t, ht.InsertStringBatch(states, keys, values))
	require.True(t, l.filtered)
	clear(values)
	l.FindStringBatch(ht, states, keys, values)
	for i, value := range values {
		require.Equal(t, uint64(filterTestKeys+i+1), value)
	}
}

func TestMissFilterIsSharedByConcurrentReaders(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ht := newFilterTestMap(t, mp, 16)
	defer ht.Free()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var l FilteredLookups
			lookUp(t, ht, &l, filterTestKeys/2, 2*filterTestKeys, 16)
		})
	}
	wg.Wait()
	require.NotNil(t, ht.filter.Load())
}

// The filter is charged to the table's account and returned with the table.
// Without memory for it the lookups go on as before.
func TestMissFilterMemory(t *testing.T) {
	const filterBytes = 512 << 10
	for _, spare := range []uint64{2 * filterBytes, filterBytes / 2} {
		t.Run(fmt.Sprintf("spare %d", spare), func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			registry, err := mpool.NewAllocationAccountRegistry(1, 4096)
			require.NoError(t, err)
			measure := newFilterTestMap(t, mp, 16)
			size := uint64(measure.Size())
			measure.Free()
			account, err := registry.Open(size + spare)
			require.NoError(t, err)
			selection, err := NewAllocationAccountSelection(account, 1, 1, 2)
			require.NoError(t, err)
			ht := new(StringHashMap)
			require.NoError(t, ht.InitWithAllocation(mp, selection))
			require.NoError(t, ht.ResizeOnDemand(filterTestKeys))
			states, values := make([][3]uint64, filterTestBatch), make([]uint64, filterTestBatch)
			for first := 0; first < filterTestKeys; first += filterTestBatch {
				n := min(filterTestBatch, filterTestKeys-first)
				require.NoError(t, ht.InsertStringBatch(states, idKeys(first, n, 16), values))
			}
			before := mp.CurrNB()
			var l FilteredLookups
			lookUp(t, ht, &l, filterTestKeys/2, 2*filterTestKeys, 16)
			require.True(t, ht.filterTried.Load())
			if spare > filterBytes {
				require.Len(t, ht.filter.Load().words, filterBytes/8)
				require.GreaterOrEqual(t, mp.CurrNB(), before+filterBytes)
			} else {
				require.Nil(t, ht.filter.Load())
				require.Equal(t, before, mp.CurrNB())
			}
			ht.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}
