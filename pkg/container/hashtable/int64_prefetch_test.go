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

package hashtable

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/stretchr/testify/require"
)

// newInt64TestMap fills a map with keys distinct, nonzero hashes in batches
// of 256 and returns the hashes.
func newInt64TestMap(tb testing.TB, keys int, rng *rand.Rand) (*Int64HashMap, []uint64) {
	mp := mpool.MustNewNoLock(tb.Name())
	ht := new(Int64HashMap)
	require.NoError(tb, ht.Init(mp))
	tb.Cleanup(func() {
		ht.Free()
		mpool.DeleteMPool(mp)
	})
	seen := make(map[uint64]struct{}, keys)
	hashes := make([]uint64, 0, keys)
	for len(hashes) < keys {
		h := rng.Uint64()
		if _, dup := seen[h]; h == 0 || dup {
			continue
		}
		seen[h] = struct{}{}
		hashes = append(hashes, h)
	}
	values := make([]uint64, 256)
	for start := 0; start < keys; start += 256 {
		chunk := hashes[start:min(keys, start+256)]
		require.NoError(tb, ht.InsertBatch(len(chunk), chunk, nil, values[:len(chunk)]))
	}
	return ht, hashes
}

// findBatchByCell is the lookup without prefetching, for reference.
func (ht *Int64HashMap) findBatchByCell(hashes, values []uint64) {
	for i, hash := range hashes {
		values[i] = ht.findCell(hash).Mapped
	}
}

// The prefetching lookup finds what findCell finds, for every group size and
// batch length, over hits, misses and long collision chains, and reads the
// table only.
func TestInt64HashMapPrefetchedFindMatchesFindCell(t *testing.T) {
	rng := rand.New(rand.NewSource(31))
	ht, present := newInt64TestMap(t, 300_000, rng)
	require.Greater(t, len(ht.cells), 1, "the table must span several segments")
	probe := make([]uint64, 0, 4096)
	for len(probe) < cap(probe) {
		if rng.Intn(4) == 0 {
			probe = append(probe, rng.Uint64()|1) // almost surely absent
		} else {
			probe = append(probe, present[rng.Intn(len(present))])
		}
	}
	want := make([]uint64, len(probe))
	ht.findBatchByCell(probe, want)
	elem, version := ht.elemCnt, ht.version
	for _, group := range []int{1, 7, probeGroup, maxProbeGroup} {
		for _, n := range []int{0, 1, group - 1, group, group + 1, 255, 256, len(probe)} {
			if n < 0 {
				continue
			}
			got := make([]uint64, n)
			ht.findBatchPrefetched(probe[:n], got, group)
			require.Equal(t, want[:n], got, "group %d n %d", group, n)
		}
	}
	got := make([]uint64, len(probe))
	ht.FindBatch(len(probe), append([]uint64(nil), probe...), nil, got)
	require.Equal(t, want, got)
	require.Equal(t, elem, ht.elemCnt)
	require.Equal(t, version, ht.version)
}

// Chains that wrap the mask and cross segment boundaries, on tiny segments.
func TestInt64HashMapPrefetchedFindSegmentLayouts(t *testing.T) {
	// Pool cells: lookup prefetches them.
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	cells, err := mpool.MakeSlice[Int64HashMapCell](16, mp, true)
	require.NoError(t, err)
	defer mpool.FreeSlice(mp, cells)
	cells[15] = Int64HashMapCell{Key: 15, Mapped: 1}
	cells[0] = Int64HashMapCell{Key: 31, Mapped: 2}
	cells[1] = Int64HashMapCell{Key: 47, Mapped: 3}
	cells[7] = Int64HashMapCell{Key: 7, Mapped: 4}
	cells[8] = Int64HashMapCell{Key: 23, Mapped: 5}
	before := append([]Int64HashMapCell(nil), cells...)
	ht := Int64HashMap{mp: mp, blockCellCntBits: 3, cellCntMask: 15, cellCnt: 16, elemCnt: 5}
	ht.cells = [][]Int64HashMapCell{cells[:8], cells[8:]}
	hashes := []uint64{15, 31, 47, 63, 7, 23, 39, 15, 1, 0, 16}
	for _, group := range []int{1, 2, 3, maxProbeGroup} {
		got := make([]uint64, len(hashes))
		ht.findBatchPrefetched(hashes, got, group)
		require.Equal(t, []uint64{1, 2, 3, 0, 4, 5, 0, 1, 0, 0, 0}, got, "group %d", group)
	}
	require.Equal(t, before, cells)

	// The single-block loop must also walk past occupied, unequal keys
	// after wrapping, including when the sought hash itself is zero.
	ht.blockCellCntBits = 4
	ht.cells = [][]Int64HashMapCell{cells}
	want, got := make([]uint64, len(hashes)), make([]uint64, len(hashes))
	for _, mapped := range []uint64{0, 6} {
		cells[2] = Int64HashMapCell{Key: 0, Mapped: mapped}
		copy(before, cells)
		ht.findBatchByCell(hashes, want)
		ht.FindBatch(len(hashes), hashes, nil, got)
		require.Equal(t, want, got)
		require.Equal(t, before, cells)
	}
}

// BenchmarkInt64HashMapProbe looks up present keys in random order, 256 at
// a time as the hash join probe does, in tables from cache-sized to far
// larger than the last-level cache.
func BenchmarkInt64HashMapProbe(b *testing.B) {
	for _, keys := range []int{100_000, 1 << 20, 4 << 20, 14 << 20} {
		rng := rand.New(rand.NewSource(32))
		ht, present := newInt64TestMap(b, keys, rng)
		probe := make([]uint64, 1<<20)
		for i := range probe {
			probe[i] = present[rng.Intn(len(present))]
		}
		values := make([]uint64, 256)
		name := fmt.Sprintf("keys=%d/MB=%d", keys, ht.cellCnt*intCellSize>>20)
		run := func(b *testing.B, find func(hashes, values []uint64)) {
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				find(probe[i:i+256], values)
				if i += 256; i == len(probe) {
					i = 0
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*256), "ns/key")
		}
		b.Run(name+"/plain", func(b *testing.B) { run(b, ht.findBatchByCell) })
		for _, group := range []int{8, 16, 32, 64, 128} {
			b.Run(fmt.Sprintf("%s/prefetch%d", name, group), func(b *testing.B) {
				run(b, func(h, v []uint64) { ht.findBatchPrefetched(h, v, group) })
			})
		}
	}
}

// insertBatchByCell is the insert without prefetching, for reference.
func (ht *Int64HashMap) insertBatchByCell(zValues []int64, hashes, values []uint64) {
	for i, hash := range hashes {
		if zValues != nil && zValues[i] == 0 {
			continue
		}
		cell := ht.findCell(hash)
		if cell.Mapped == 0 {
			ht.elemCnt++
			cell.Key = hash
			cell.Mapped = ht.elemCnt
		}
		values[i] = cell.Mapped
	}
}

// The prefetching insert builds the same table, and returns the same
// mappings, as the plain insert: for every group size, with duplicates
// inside and across batches, skipped rows, and batches of every length.
func TestInt64HashMapPrefetchedInsertMatchesPlain(t *testing.T) {
	rng := rand.New(rand.NewSource(33))
	hashes := make([]uint64, 200_000)
	for i := range hashes {
		hashes[i] = rng.Uint64() % 150_000 // duplicates; includes 0 rarely
	}
	zValues := make([]int64, len(hashes))
	for i := range zValues {
		if rng.Intn(10) != 0 {
			zValues[i] = 1
		}
	}
	build := func(prefetch bool, group int, ring bool) (*Int64HashMap, []uint64) {
		mp := mpool.MustNewNoLock(t.Name())
		ht := new(Int64HashMap)
		require.NoError(t, ht.Init(mp))
		t.Cleanup(func() {
			ht.Free()
			mpool.DeleteMPool(mp)
		})
		require.NoError(t, ht.ResizeOnDemand(len(hashes)))
		require.Greater(t, len(ht.cells), 1)
		values := make([]uint64, len(hashes))
		for start, size := 0, 1; start < len(hashes); start, size = start+size, size%300+1 {
			end := min(len(hashes), start+size)
			var z []int64
			if ring {
				z = zValues[start:end]
			}
			if prefetch {
				ht.insertBatchPrefetched(z, hashes[start:end], values[start:end], group)
			} else {
				ht.insertBatchByCell(z, hashes[start:end], values[start:end])
			}
		}
		return ht, values
	}
	for _, ring := range []bool{false, true} {
		want, wantValues := build(false, 0, ring)
		for _, group := range []int{1, 5, probeGroup, maxProbeGroup} {
			got, gotValues := build(true, group, ring)
			require.Equal(t, wantValues, gotValues, "ring %v group %d", ring, group)
			require.Equal(t, want.elemCnt, got.elemCnt)
			for b := range want.cells {
				require.Equal(t, want.cells[b], got.cells[b], "ring %v group %d block %d", ring, group, b)
			}
		}
	}
}

// BenchmarkInt64HashMapBuild inserts keys, 256 at a time as the hash build
// does, into a table sized beforehand, so the numbers exclude resizing.
func BenchmarkInt64HashMapBuild(b *testing.B) {
	for _, keys := range []int{1 << 20, 14 << 20} {
		rng := rand.New(rand.NewSource(34))
		hashes := make([]uint64, keys)
		for i := range hashes {
			hashes[i] = rng.Uint64() | 1
		}
		values := make([]uint64, 256)
		for _, mode := range []string{"plain", "prefetch16"} {
			b.Run(fmt.Sprintf("keys=%d/%s", keys, mode), func(b *testing.B) {
				for b.Loop() {
					b.StopTimer()
					mp := mpool.MustNewNoLock(b.Name())
					ht := new(Int64HashMap)
					require.NoError(b, ht.Init(mp))
					require.NoError(b, ht.ResizeOnDemand(keys))
					b.StartTimer()
					for start := 0; start < keys; start += 256 {
						chunk := hashes[start:min(keys, start+256)]
						if mode == "plain" {
							ht.insertBatchByCell(nil, chunk, values)
						} else {
							ht.insertBatchPrefetched(nil, chunk, values, 16)
						}
					}
					b.StopTimer()
					ht.Free()
					mpool.DeleteMPool(mp)
					b.StartTimer()
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*keys), "ns/key")
			})
		}
	}
}
