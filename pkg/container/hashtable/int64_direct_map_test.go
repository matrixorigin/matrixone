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
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/stretchr/testify/require"
)

func newTestDirectMap(t *testing.T, selection *AllocationAccountSelection) (*Int64HashMap, *Int64DirectMap) {
	t.Helper()
	ht := &Int64HashMap{}
	require.NoError(t, ht.InitWithAllocation(mpool.MustNewZero(), selection))
	dm, err := NewInt64DirectMap(ht)
	require.NoError(t, err)
	return ht, dm
}

// hashesOf returns the hashes the hash table gives keys. The table's batch
// calls hash only when the first hash is zero, so these need no key pointer.
func hashesOf(keys []uint64) []uint64 {
	hashes := make([]uint64, len(keys))
	hashInt64Keys(keys, hashes)
	return hashes
}

// insertDirect publishes one chunk and returns its values and whether the
// index accepted it.
func insertDirect(t *testing.T, dm *Int64DirectMap, keys []uint64) ([]uint64, bool, error) {
	t.Helper()
	values := make([]uint64, len(keys))
	inserted := make([]uint8, len(keys))
	base := dm.Cardinality()
	_, err := dm.PlanInsertBatch(base, nil, keys, values, inserted, false)
	require.NoError(t, err)
	published, err := dm.CommitInsertBatch(base, keys, values, inserted)
	return values, published, err
}

func TestInt64DirectMapGivesFirstSeenValuesAndHashTableHashes(t *testing.T) {
	interleaved := func() []uint64 {
		// Three ascending runs, like scans of three key ranges arriving
		// together, each key repeated like the lines of one order.
		var keys []uint64
		for i := uint64(0); i < 6000; i++ {
			for run := uint64(0); run < 3; run++ {
				key := run<<24 + i*4
				keys = append(keys, key, key, key)
			}
		}
		return keys
	}
	descending := func() []uint64 {
		var keys []uint64
		for key := uint64(1 << 20); key > 1<<20-30000; key-- {
			keys = append(keys, key)
		}
		return keys
	}
	top := func() []uint64 {
		var keys []uint64
		for key := uint64(math.MaxUint64); key > math.MaxUint64-9000; key -= 3 {
			keys = append(keys, key, key-1)
		}
		return keys
	}
	for name, keys := range map[string][]uint64{
		"interleaved runs": interleaved(),
		"descending":       descending(),
		"top of the range": top(),
	} {
		t.Run(name, func(t *testing.T) {
			ht, dm := newTestDirectMap(t, nil)
			defer ht.Free()
			defer dm.Free()
			want := map[uint64]uint64{}
			var firstSeen []uint64
			for start := 0; start < len(keys); start += 256 {
				chunk := keys[start:min(start+256, len(keys))]
				values, published, err := insertDirect(t, dm, chunk)
				require.NoError(t, err)
				require.True(t, published)
				for row, key := range chunk {
					if _, ok := want[key]; !ok {
						want[key] = uint64(len(want) + 1)
						firstSeen = append(firstSeen, key)
					}
					require.Equal(t, want[key], values[row])
				}
			}
			require.Equal(t, uint64(len(want)), dm.Cardinality())

			// Spill partitions use these hashes, so they must be the hash
			// table's for the same values.
			var reference Int64HashMap
			require.NoError(t, reference.Init(mpool.MustNewZero()))
			defer reference.Free()
			for start := 0; start < len(firstSeen); start += 256 {
				chunk := firstSeen[start:min(start+256, len(firstSeen))]
				require.NoError(t, reference.InsertBatch(len(chunk),
					hashesOf(chunk), nil, make([]uint64, len(chunk))))
			}
			require.Equal(t,
				reference.FillGroupHashes(make([]uint64, len(want))),
				dm.FillGroupHashes(make([]uint64, len(want))))

			// Moving to the hash table keeps every value and numbering
			// continues after it.
			require.NoError(t, dm.TransferTo(ht, 1))
			require.Equal(t, dm.Cardinality(), ht.Cardinality())
			found := make([]uint64, 256)
			for start := 0; start < len(firstSeen); start += 256 {
				chunk := firstSeen[start:min(start+256, len(firstSeen))]
				ht.FindBatch(len(chunk), hashesOf(chunk), nil, found[:len(chunk)])
				for row, key := range chunk {
					require.Equal(t, want[key], found[row])
				}
			}
			fresh := []uint64{keys[0] ^ 1<<62}
			values := make([]uint64, 1)
			require.NoError(t, ht.InsertBatch(1, hashesOf(fresh), nil, values))
			require.Equal(t, uint64(len(want)+1), values[0])
		})
	}
}

func TestInt64DirectMapPlanSkipsRingRowsAndRepeats(t *testing.T) {
	ht, dm := newTestDirectMap(t, nil)
	defer ht.Free()
	defer dm.Free()
	keys := []uint64{7, 7, 0, 9, 7, 9}
	zValues := []int64{1, 1, 0, 1, 1, 1}
	values := make([]uint64, len(keys))
	inserted := make([]uint8, len(keys))
	more, err := dm.PlanInsertBatch(0, zValues, keys, values, inserted, true)
	require.NoError(t, err)
	require.Equal(t, uint64(2), more)
	require.Equal(t, []uint64{1, 1, 0, 2, 1, 2}, values)
	require.Equal(t, []uint8{1, 0, 0, 1, 0, 0}, inserted)
	published, err := dm.CommitInsertBatch(0, keys, values, inserted)
	require.NoError(t, err)
	require.True(t, published)
	found := make([]uint64, len(keys))
	dm.FindBatch(keys, found)
	require.Equal(t, []uint64{1, 1, 0, 2, 1, 2}, found)

	// A stale base is refused before anything changes.
	_, err = dm.PlanInsertBatch(0, nil, []uint64{11}, values, inserted, false)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountInvariant)
}

func TestInt64DirectMapRefusesKeysTooSparseForIt(t *testing.T) {
	ht, dm := newTestDirectMap(t, nil)
	defer ht.Free()
	defer dm.Free()
	_, published, err := insertDirect(t, dm, []uint64{1, 2, 3})
	require.NoError(t, err)
	require.True(t, published)
	size := dm.Size()

	// Each key needs its own page, and 256 pages exceed what three groups
	// may cost.
	sparse := make([]uint64, 256)
	for row := range sparse {
		sparse[row] = uint64(row+1) << 32
	}
	_, published, err = insertDirect(t, dm, sparse)
	require.NoError(t, err)
	require.False(t, published)
	require.Equal(t, uint64(3), dm.Cardinality())
	require.Equal(t, size, dm.Size())
	found := make([]uint64, len(sparse))
	dm.FindBatch(sparse, found)
	require.Equal(t, make([]uint64, len(sparse)), found)
	dm.FindBatch([]uint64{1, 2, 3}, found[:3])
	require.Equal(t, []uint64{1, 2, 3}, found[:3])
}

// Two of every 1,024 dense keys arrive, as after a scan that dropped the others.
// The index must stay as with all keys, but not for keys that nobody skipped.
func TestInt64DirectMapCountsSkippedKeys(t *testing.T) {
	for _, tc := range []struct {
		name    string
		spread  uint64 // distance of two keys
		skipped uint64
		stays   bool
	}{
		{"dense, not counted", 1, 0, false},
		{"dense", 1, 1022, true},
		{"one key in seven slots", 7, 1022, true},
		{"few skipped", 1, 30, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ht, dm := newTestDirectMap(t, nil)
			defer ht.Free()
			defer dm.Free()
			published := true
			for i := uint64(0); i < 4096 && published; i++ {
				dm.AddSkipped(tc.skipped)
				first := i * 1024 * tc.spread
				var err error
				_, published, err = insertDirect(t, dm, []uint64{first, first + 1023*tc.spread})
				require.NoError(t, err)
			}
			require.Equal(t, tc.stays, published)
		})
	}
}

// The index must never give up a key domain earlier than with all keys, and not
// take more memory than all keys may. Several scans take turns; each batch
// drops some of its keys and is inserted in chunks of 256, as Group does.
func TestInt64DirectMapStaysAsLongAsWithAllKeys(t *testing.T) {
	const batches, batchKeys, chunk = 48, 2048, maxHashChunk
	left := 0
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 1))
		allTable, all := newTestDirectMap(t, nil)
		fewTable, few := newTestDirectMap(t, nil)
		scans := make([]uint64, 1+rng.IntN(4))
		for i := range scans {
			scans[i] = uint64(i) << 22
		}
		// The bound is one key in 8 slots: a page of 16 KiB
		// needs 512 keys. Stay close to it, sometimes above and sometimes below.
		widest := 8 + rng.IntN(16)
		allStays, fewStays := true, true
		for b := 0; b < batches && allStays; b++ {
			next := &scans[rng.IntN(len(scans))]
			spread, keep := widest/2+rng.IntN(widest), rng.Float64()*rng.Float64()
			keys := make([]uint64, batchKeys)
			var kept []uint64
			var at []int // position in keys
			for i := range keys {
				*next += uint64(1 + rng.IntN(spread))
				keys[i] = *next
				if rng.Float64() < keep || i == 0 || i == batchKeys-1 {
					kept, at = append(kept, *next), append(at, i)
				}
			}
			// allUntil is the number of keys that the full index took.
			allUntil := 0
			for ; allUntil < batchKeys && allStays; allUntil += chunk {
				_, published, err := insertDirect(t, all, keys[allUntil:allUntil+chunk])
				require.NoError(t, err)
				if allStays = published; !published {
					break
				}
			}
			few.AddSkipped(uint64(batchKeys - len(kept)))
			for i := 0; i < len(kept); i += chunk {
				end := min(i+chunk, len(kept))
				_, published, err := insertDirect(t, few, kept[i:end])
				require.NoError(t, err)
				if !published {
					fewStays = false
					require.GreaterOrEqual(t, at[end-1], allUntil, "seed %d batch %d", seed, b)
					break
				}
			}
			require.LessOrEqual(t, few.Size(), int64(max(directFloorBytes,
				directBytesPerGroup*((b+1)*batchKeys+chunk))), "seed %d batch %d", seed, b)
			if !fewStays {
				require.False(t, allStays)
			}
		}
		if !allStays {
			left++
		}
		all.Free()
		few.Free()
		allTable.Free()
		fewTable.Free()
	}
	// Both outcomes must occur, or the test compares nothing.
	require.Greater(t, left, 30)
	require.Less(t, left, 270)
}

// One missing key moves the next page into an earlier chunk, where the keys
// before it do not pay for that page yet. With all keys the page's own chunk does.
func TestInt64DirectMapSkippedKeyShiftsChunks(t *testing.T) {
	const paid, chunks = 156, 157 // paid chunks fill 77 pages; page 78 needs 39,956 keys
	keys := make([]uint64, chunks*maxHashChunk)
	for i := range keys {
		switch {
		case i < 9*directPageSlots:
			keys[i] = uint64(i)
		case i < paid*maxHashChunk:
			page := 9 + (i-9*directPageSlots)*68/(paid*maxHashChunk-9*directPageSlots)
			keys[i] = uint64(page*directPageSlots + i%directPageSlots)
		default:
			keys[i] = uint64(77*directPageSlots + i%directPageSlots)
		}
	}
	for skipped := range uint64(2) {
		ht, dm := newTestDirectMap(t, nil)
		defer ht.Free()
		defer dm.Free()
		dm.AddSkipped(skipped)
		for chunk := range slices.Chunk(keys[skipped:], maxHashChunk) {
			_, published, err := insertDirect(t, dm, chunk)
			require.NoError(t, err)
			require.True(t, published, "%d skipped, %d keys", skipped, dm.Cardinality())
		}
	}
}

func TestInt64DirectMapFailedAllocationChangesNothing(t *testing.T) {
	// Room for the first page and its directory, and less than two more.
	registry, account, selection := newHashTableAllocation(t, 2*directPageBytes+1024, 64)
	ht, dm := newTestDirectMap(t, selection)
	require.Zero(t, account.Snapshot().Used)
	_, published, err := insertDirect(t, dm, []uint64{1, 2})
	require.NoError(t, err)
	require.True(t, published)
	used, size := account.Snapshot().Used, dm.Size()

	// Pages 1 and 2: the directory grows and the second page is refused.
	_, published, err = insertDirect(t, dm, []uint64{directPageSlots, 2 * directPageSlots})
	require.True(t, mpool.IsRetryableAllocationCapacity(err), "%v", err)
	require.False(t, published)
	require.Equal(t, used, account.Snapshot().Used)
	require.Equal(t, size, dm.Size())
	require.Equal(t, uint64(2), dm.Cardinality())
	found := make([]uint64, 2)
	dm.FindBatch([]uint64{directPageSlots, 2 * directPageSlots}, found)
	require.Equal(t, []uint64{0, 0}, found)

	// The hash table still fits next to the page, and takes the keys.
	require.NoError(t, dm.TransferTo(ht, 2))
	dm.Free()
	ht.FindBatch(2, hashesOf([]uint64{1, 2}), nil, found)
	require.Equal(t, []uint64{1, 2}, found)
	ht.Free()
	completeHashTableAllocation(t, registry, account)
}
