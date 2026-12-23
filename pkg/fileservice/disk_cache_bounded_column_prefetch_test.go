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

package fileservice

import (
	"bytes"
	"context"
	"io"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type offsetReadStorage struct {
	ObjectStorage
	base int64
	data []byte

	mu    sync.Mutex
	reads []jpRead
}

func (s *offsetReadStorage) Read(_ context.Context, key string, from, to *int64) (io.ReadCloser, error) {
	start := int64(0)
	end := int64(-1)
	if from != nil {
		start = *from
	}
	if to != nil {
		end = *to
	}
	s.mu.Lock()
	s.reads = append(s.reads, jpRead{key: key, start: start, end: end})
	s.mu.Unlock()
	relStart := start - s.base
	relEnd := end - s.base
	return io.NopCloser(bytes.NewReader(s.data[relStart:relEnd])), nil
}

func boundedColumnRead(t *testing.T, fs *S3FS, filePath string, policy Policy, entries []IOEntry) [][]byte {
	t.Helper()
	vec := &IOVector{
		FilePath: filePath,
		Policy:   policy,
		Entries:  entries,
	}
	require.NoError(t, fs.Read(context.Background(), vec))
	out := make([][]byte, len(vec.Entries))
	for i := range vec.Entries {
		out[i] = slices.Clone(vec.Entries[i].Data)
	}
	vec.Release()
	return out
}

func TestBoundedColumnPrefetchNarrowAndWideTiles(t *testing.T) {
	const (
		unit    = int64(256 << 10) // 256 KiB test tile width
		objSize = 2 << 20          // 2 MiB object
	)

	t.Run("narrow_column_single_get_and_warm_disk_hit", func(t *testing.T) {
		fs, s, data, _ := jpUnitFS(t, unit, objSize)
		key := fs.pathToKey("object")
		// Unaligned column start at 64 bytes, smaller than one tile (200 KiB < 256 KiB).
		bounds := PrefetchRange{Offset: 64, Size: 200 << 10}
		policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)

		// Miss in the middle of the narrow column should issue exactly ONE whole-column GET
		// strictly inside [64, 64+200KiB) — no split-at-first and no leak into adjacent bytes.
		e1 := IOEntry{Offset: 64 + (110 << 10), Size: 16 << 10, PrefetchBounds: bounds}
		got1 := boundedColumnRead(t, fs, "object", policy, []IOEntry{e1})
		require.Equal(t, data[e1.Offset:e1.Offset+e1.Size], got1[0])
		probeWaitIdle(t, fs)
		fs.diskCache.Flush(context.Background())

		reads := s.readsOf(key)
		require.Len(t, reads, 1, "middle-of-tile miss must produce one contiguous tile GET, not split-at-first")
		require.Equal(t, bounds.Offset, reads[0].start)
		require.Equal(t, bounds.Offset+bounds.Size, reads[0].end)

		// Second read of a different block in the same column must hit DiskCache with 0 S3 GETs.
		e2 := IOEntry{Offset: 64 + (8 << 10), Size: 16 << 10, PrefetchBounds: bounds}
		got2 := boundedColumnRead(t, fs, "object", policy, []IOEntry{e2})
		require.Equal(t, data[e2.Offset:e2.Offset+e2.Size], got2[0])
		require.Len(t, s.readsOf(key), 1, "second block in cached column tile must not hit object storage")
	})

	t.Run("wide_column_unaligned_starts_and_tile_straddle", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			unit     int64
			colStart int64
			colSize  int64
		}{
			{name: "col_start_64", unit: 256 << 10, colStart: 64, colSize: 900 << 10},
			{name: "col_start_64k_minus_1", unit: 256 << 10, colStart: (64 << 10) - 1, colSize: 900 << 10},
			{name: "non_64k_divisible_unit", unit: 100_000, colStart: 64, colSize: 350_000},
			{name: "sub_64k_unit", unit: 32 << 10, colStart: 64, colSize: 150 << 10},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fs, s, data, _ := jpUnitFS(t, tc.unit, objSize)
				key := fs.pathToKey("object")
				bounds := PrefetchRange{Offset: tc.colStart, Size: tc.colSize}
				policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)

				// 1. Mid-tile miss inside tile 1: single contiguous GET for tile 1.
				t1Start := tc.colStart + tc.unit
				t1End := min(tc.colStart+tc.colSize, t1Start+tc.unit)
				mid := IOEntry{Offset: t1Start + tc.unit/2, Size: tc.unit / 8, PrefetchBounds: bounds}
				got := boundedColumnRead(t, fs, "object", policy, []IOEntry{mid})
				require.Equal(t, data[mid.Offset:mid.Offset+mid.Size], got[0])
				probeWaitIdle(t, fs)

				reads := s.readsOf(key)
				require.Len(t, reads, 1)
				require.Equal(t, t1Start, reads[0].start)
				require.Equal(t, t1End, reads[0].end)
				require.LessOrEqual(t, reads[0].end-reads[0].start, tc.unit)

				// 2. Entry straddling boundary between tile 1 (cached) and tile 2 (missing):
				// only tile 2 is fetched, strictly <= unit and clipped to colEnd.
				straddleOff := t1End - tc.unit/8
				straddleSize := tc.unit / 4
				straddle := IOEntry{Offset: straddleOff, Size: straddleSize, PrefetchBounds: bounds}
				gotS := boundedColumnRead(t, fs, "object", policy, []IOEntry{straddle})
				require.Equal(t, data[straddleOff:straddleOff+straddleSize], gotS[0])
				probeWaitIdle(t, fs)

				reads = s.readsOf(key)
				require.Len(t, reads, 2)
				t2Start := tc.colStart + 2*tc.unit
				t2End := min(tc.colStart+tc.colSize, t2Start+tc.unit)
				require.Equal(t, t2Start, reads[1].start)
				require.Equal(t, t2End, reads[1].end)
				require.LessOrEqual(t, reads[1].end-reads[1].start, tc.unit)

				// 3. Cold straddle across two uncached tiles (tile 0 & tile 1 on a fresh FS):
				// must split into two tile GETs, each strictly <= unit.
				fs2, s2, data2, _ := jpUnitFS(t, tc.unit, objSize)
				key2 := fs2.pathToKey("object")
				coldStraddleOff := tc.colStart + tc.unit - tc.unit/8
				coldStraddle := IOEntry{Offset: coldStraddleOff, Size: tc.unit / 4, PrefetchBounds: bounds}
				gotCS := boundedColumnRead(t, fs2, "object", policy, []IOEntry{coldStraddle})
				require.Equal(t, data2[coldStraddleOff:coldStraddleOff+coldStraddle.Size], gotCS[0])
				probeWaitIdle(t, fs2)

				reads2 := s2.readsOf(key2)
				require.Len(t, reads2, 2, "cold straddle across two tiles must produce two bounded tile GETs")
				for _, r := range reads2 {
					require.GreaterOrEqual(t, r.start, bounds.Offset)
					require.LessOrEqual(t, r.end, bounds.Offset+bounds.Size)
					require.LessOrEqual(t, r.end-r.start, tc.unit)
				}
			})
		}
	})
}

func TestBoundedColumnPrefetchGuardsAndCaps(t *testing.T) {
	const (
		unit    = int64(256 << 10)
		objSize = 2 << 20
	)

	t.Run("policy_and_bounds_guards_stay_exact", func(t *testing.T) {
		bounds := PrefetchRange{Offset: 64, Size: 200 << 10}
		e := IOEntry{Offset: 64 + (32 << 10), Size: 8 << 10, PrefetchBounds: bounds}

		for _, tc := range []struct {
			name   string
			policy Policy
			entry  IOEntry
			unitOn bool
		}{
			{
				name:   "column_prefetch_without_bounded",
				policy: SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch,
				entry:  e,
				unitOn: true,
			},
			{
				name:   "exact_read_overrides_bounded",
				policy: SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch | ExactRead,
				entry:  e,
				unitOn: true,
			},
			{
				name:   "skip_disk_cache_writes",
				policy: SkipFullFilePreloads | SkipMemoryCache | SkipDiskCacheWrites | ColumnPrefetch | BoundedColumnPrefetch,
				entry:  e,
				unitOn: true,
			},
			{
				name:   "zero_bounds",
				policy: SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch,
				entry:  IOEntry{Offset: e.Offset, Size: e.Size},
				unitOn: true,
			},
			{
				name:   "entry_outside_bounds",
				policy: SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch,
				entry:  IOEntry{Offset: e.Offset, Size: e.Size, PrefetchBounds: PrefetchRange{Offset: 64, Size: 16 << 10}},
				unitOn: true,
			},
			{
				name:   "prefetch_range_disabled",
				policy: SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch,
				entry:  e,
				unitOn: false,
			},
			{
				name:   "oversized_single_entry_not_expanded",
				policy: SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch,
				entry: IOEntry{
					Offset:         64,
					Size:           unit + (32 << 10),
					PrefetchBounds: PrefetchRange{Offset: 64, Size: 1 << 20},
				},
				unitOn: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				u := unit
				if !tc.unitOn {
					u = 0
				}
				fs, s, data, _ := jpUnitFS(t, u, objSize)
				key := fs.pathToKey("object")
				got := boundedColumnRead(t, fs, "object", tc.policy, []IOEntry{tc.entry})
				require.Equal(t, data[tc.entry.Offset:tc.entry.Offset+tc.entry.Size], got[0])
				probeWaitIdle(t, fs)

				reads := s.readsOf(key)
				require.Len(t, reads, 1)
				require.Equal(t, tc.entry.Offset, reads[0].start)
				require.Equal(t, tc.entry.Offset+tc.entry.Size, reads[0].end)
			})
		}
	})

	t.Run("fixed_larger_than_4mib_is_clamped_to_4mib", func(t *testing.T) {
		const bigSize = 6 << 20
		fs, s, data, _ := jpUnitFS(t, 8<<20, bigSize)
		key := fs.pathToKey("object")
		bounds := PrefetchRange{Offset: 64, Size: bigSize - 64}
		policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)
		e := IOEntry{Offset: 64 + (1 << 20), Size: 64 << 10, PrefetchBounds: bounds}
		got := boundedColumnRead(t, fs, "object", policy, []IOEntry{e})
		require.Equal(t, data[e.Offset:e.Offset+e.Size], got[0])
		probeWaitIdle(t, fs)
		fs.diskCache.Flush(context.Background())

		reads := s.readsOf(key)
		require.Len(t, reads, 1)
		require.Equal(t, int64(64), reads[0].start)
		require.Equal(t, int64(64)+boundedColumnPrefetchMax, reads[0].end)
	})

	for _, tc := range []struct {
		name    string
		count   int
		skip    Policy
		partial bool
	}{
		{name: "adjacent_complete_pair", count: 2},
		{name: "adjacent_complete_eight", count: 8},
		{name: "adjacent_partial_without_disk_cache", count: 2, skip: SkipDiskCache, partial: true},
		{name: "adjacent_partial_without_disk_writes", count: 2, skip: SkipDiskCacheWrites, partial: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, s, data, _ := jpUnitFS(t, unit, objSize)
			policy := SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch | tc.skip
			entries := make([]IOEntry, tc.count)
			const size = 128 << 10
			for i := range entries {
				offset := int64(64 + i*size)
				entries[i] = IOEntry{Offset: offset, Size: size, PrefetchBounds: PrefetchRange{Offset: offset, Size: size}}
			}
			if tc.partial {
				entries[0].Offset += size / 2
				entries[0].Size /= 2
				entries[1].Size /= 2
			}
			got := boundedColumnRead(t, fs, "object", policy, entries)
			for i, e := range entries {
				require.Equal(t, data[e.Offset:e.Offset+e.Size], got[i])
			}
			probeWaitIdle(t, fs)
			reads := s.readsOf(fs.pathToKey("object"))
			require.Len(t, reads, 1)
			require.Equal(t, entries[0].Offset, reads[0].start)
			last := entries[len(entries)-1]
			require.Equal(t, last.Offset+last.Size, reads[0].end)
		})
	}

	t.Run("adjacent_complete_pair_then_partial_column", func(t *testing.T) {
		fs, s, data, _ := jpUnitFS(t, unit, objSize)
		policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)
		const size = 128 << 10
		entries := []IOEntry{
			{Offset: 0, Size: size, PrefetchBounds: PrefetchRange{Size: size}},
			{Offset: size, Size: size, PrefetchBounds: PrefetchRange{Offset: size, Size: size}},
			{Offset: 2 * size, Size: size / 2, PrefetchBounds: PrefetchRange{Offset: 2 * size, Size: size}},
		}
		got := boundedColumnRead(t, fs, "object", policy, entries)
		for i, e := range entries {
			require.Equal(t, data[e.Offset:e.Offset+e.Size], got[i])
		}
		probeWaitIdle(t, fs)
		reads := s.readsOf(fs.pathToKey("object"))
		require.Len(t, reads, 2)
		require.Equal(t, int64(0), reads[0].start)
		require.Equal(t, int64(2*size), reads[0].end)
		require.Equal(t, int64(2*size), reads[1].start)
		require.Equal(t, int64(3*size), reads[1].end)
	})

	t.Run("touching_boundary_blocks_of_distinct_columns_split_per_entry", func(t *testing.T) {
		fs, s, data, _ := jpUnitFS(t, unit, objSize)
		key := fs.pathToKey("object")
		col0 := PrefetchRange{Offset: 64, Size: 128 << 10}
		col1 := PrefetchRange{Offset: 64 + (128 << 10), Size: 128 << 10}
		// Last 8 KiB of col0 physically touches first 8 KiB of col1 (sparse() == false).
		e0 := IOEntry{Offset: col0.Offset + col0.Size - (8 << 10), Size: 8 << 10, PrefetchBounds: col0}
		e1 := IOEntry{Offset: col1.Offset, Size: 8 << 10, PrefetchBounds: col1}
		policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)

		got := boundedColumnRead(t, fs, "object", policy, []IOEntry{e0, e1})
		require.Equal(t, data[e0.Offset:e0.Offset+e0.Size], got[0])
		require.Equal(t, data[e1.Offset:e1.Offset+e1.Size], got[1])
		probeWaitIdle(t, fs)
		fs.diskCache.Flush(context.Background())

		reads := s.readsOf(key)
		require.Len(t, reads, 2, "touching entries with distinct PrefetchBounds must split per column")
		require.Equal(t, col0.Offset, reads[0].start)
		require.Equal(t, col0.Offset+col0.Size, reads[0].end)
		require.Equal(t, col1.Offset, reads[1].start)
		require.Equal(t, col1.Offset+col1.Size, reads[1].end)
	})

	t.Run("touching_distinct_bounds_not_split_under_exact_read_or_without_column_prefetch", func(t *testing.T) {
		col0 := PrefetchRange{Offset: 64, Size: 128 << 10}
		col1 := PrefetchRange{Offset: 64 + (128 << 10), Size: 128 << 10}
		e0 := IOEntry{Offset: col0.Offset + col0.Size - (8 << 10), Size: 8 << 10, PrefetchBounds: col0}
		e1 := IOEntry{Offset: col1.Offset, Size: 8 << 10, PrefetchBounds: col1}

		for _, tc := range []struct {
			name   string
			policy Policy
		}{
			{
				name:   "exact_read_and_bounded_without_column_prefetch",
				policy: SkipFullFilePreloads | SkipMemoryCache | ExactRead | BoundedColumnPrefetch,
			},
			{
				name:   "exact_read_overrides_column_and_bounded_prefetch",
				policy: SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch | ExactRead,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fs, s, data, _ := jpUnitFS(t, unit, objSize)
				key := fs.pathToKey("object")
				got := boundedColumnRead(t, fs, "object", tc.policy, []IOEntry{e0, e1})
				require.Equal(t, data[e0.Offset:e0.Offset+e0.Size], got[0])
				require.Equal(t, data[e1.Offset:e1.Offset+e1.Size], got[1])
				probeWaitIdle(t, fs)

				reads := s.readsOf(key)
				require.Len(t, reads, 1, "touching entries must remain one coalesced GET when BoundedColumnPrefetch is inactive")
				require.Equal(t, e0.Offset, reads[0].start)
				require.Equal(t, e1.Offset+e1.Size, reads[0].end)
			})
		}
	})
}

func TestBoundedColumnPrefetchConcurrencyPartialCacheFileBackedAndShortObject(t *testing.T) {
	const (
		unit    = int64(256 << 10)
		objSize = 2 << 20
	)

	t.Run("concurrent_misses_join_one_tile_fill", func(t *testing.T) {
		fs, s, data, _ := jpUnitFS(t, unit, objSize)
		key := fs.pathToKey("object")
		bounds := PrefetchRange{Offset: 64, Size: 1 << 20}
		policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)

		st := newJPStall(64 << 10)
		release := sync.OnceFunc(func() { close(st.release) })
		defer release()
		var once sync.Once
		s.stall = func(r jpRead) *jpStall {
			var got *jpStall
			if r.key == key {
				once.Do(func() { got = st })
			}
			return got
		}

		e1 := IOEntry{Offset: 64 + (16 << 10), Size: 16 << 10, PrefetchBounds: bounds}
		e2 := IOEntry{Offset: 64 + (160 << 10), Size: 16 << 10, PrefetchBounds: bounds}

		res1 := make(chan []byte, 1)
		res2 := make(chan []byte, 1)
		go func() { res1 <- boundedColumnRead(t, fs, "object", policy, []IOEntry{e1})[0] }()
		require.Eventually(t, func() bool { return st.sent.Load() >= st.after }, 5*time.Second, time.Millisecond)

		go func() { res2 <- boundedColumnRead(t, fs, "object", policy, []IOEntry{e2})[0] }()
		// e1 bytes [64+16K, 64+32K) already streamed in before stall at 64K!
		select {
		case got1 := <-res1:
			require.Equal(t, data[e1.Offset:e1.Offset+e1.Size], got1)
		case <-time.After(5 * time.Second):
			t.Fatal("first reader did not receive already-streamed prefix bytes")
		}
		// Only e2 can be waiting for bytes after e1 has returned.
		diskPath := fs.diskCache.objectKey("object")
		require.Eventually(t, func() bool {
			return memoryWaiters(fs, diskPath) == 1
		}, 5*time.Second, time.Millisecond, "second reader must join the stalled tile")
		release()

		select {
		case got2 := <-res2:
			require.Equal(t, data[e2.Offset:e2.Offset+e2.Size], got2)
		case <-time.After(5 * time.Second):
			t.Fatal("second reader did not finish after stall release")
		}
		probeWaitIdle(t, fs)
		require.Len(t, s.readsOf(key), 1, "concurrent misses in same tile must coalesce into one GET")
	})

	t.Run("partially_cached_tile_only_fetches_missing_slice", func(t *testing.T) {
		fs, s, data, _ := jpUnitFS(t, unit, objSize)
		key := fs.pathToKey("object")
		bounds := PrefetchRange{Offset: 64, Size: 512 << 10}
		// Seed [64, 64+64KiB) into DiskCache via exact read first.
		seed := IOEntry{Offset: 64, Size: 64 << 10}
		gotSeed := boundedColumnRead(t, fs, "object", Policy(SkipFullFilePreloads|SkipMemoryCache|ExactColumnsRead), []IOEntry{seed})
		require.Equal(t, data[seed.Offset:seed.Offset+seed.Size], gotSeed[0])
		probeWaitIdle(t, fs)
		fs.diskCache.Flush(context.Background())
		require.Len(t, s.readsOf(key), 1)
		require.True(t, fs.diskCache.ranges.covers(fs.diskCache.objectKey("object"), seed.Offset, seed.Size))

		// Bounded read inside the same tile [64, 64+256KiB) must only fetch [64+64KiB, 64+256KiB).
		e := IOEntry{Offset: 64 + (128 << 10), Size: 16 << 10, PrefetchBounds: bounds}
		got := boundedColumnRead(t, fs, "object", Policy(SkipFullFilePreloads|SkipMemoryCache|ColumnPrefetch|BoundedColumnPrefetch), []IOEntry{e})
		require.Equal(t, data[e.Offset:e.Offset+e.Size], got[0])
		probeWaitIdle(t, fs)
		fs.diskCache.Flush(context.Background())

		reads := s.readsOf(key)
		require.Len(t, reads, 2)
		require.Equal(t, int64(64+(64<<10)), reads[1].start)
		require.Equal(t, int64(64)+unit, reads[1].end)
	})

	t.Run("file_backed_tile_caches_and_serves_follow_up", func(t *testing.T) {
		fs, s, data, _ := jpUnitFS(t, unit, objSize)
		fs.diskCache.memoryPrefetchMax = 64 << 10 // force file-backed fill for 256 KiB tile
		key := fs.pathToKey("object")
		bounds := PrefetchRange{Offset: 64, Size: 512 << 10}
		policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)

		e1 := IOEntry{Offset: 64 + (100 << 10), Size: 16 << 10, PrefetchBounds: bounds}
		got1 := boundedColumnRead(t, fs, "object", policy, []IOEntry{e1})
		require.Equal(t, data[e1.Offset:e1.Offset+e1.Size], got1[0])
		probeWaitIdle(t, fs)
		fs.diskCache.Flush(context.Background())
		require.Len(t, s.readsOf(key), 1)

		e2 := IOEntry{Offset: 64 + (200 << 10), Size: 16 << 10, PrefetchBounds: bounds}
		got2 := boundedColumnRead(t, fs, "object", policy, []IOEntry{e2})
		require.Equal(t, data[e2.Offset:e2.Offset+e2.Size], got2[0])
		require.Len(t, s.readsOf(key), 1)
	})

	t.Run("known_prefetched_size_trims_tile_end", func(t *testing.T) {
		const shortSize = 180 << 10
		fs, s, data, _ := jpUnitFS(t, unit, shortSize)
		key := fs.pathToKey("object")
		fs.diskCache.prefetched.store(fs.diskCache.objectKey("object"), shortSize)
		bounds := PrefetchRange{Offset: 64, Size: 200 << 10} // claims past actual size
		policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)

		e := IOEntry{Offset: 64 + (32 << 10), Size: 16 << 10, PrefetchBounds: bounds}
		got := boundedColumnRead(t, fs, "object", policy, []IOEntry{e})
		require.Equal(t, data[e.Offset:e.Offset+e.Size], got[0])
		probeWaitIdle(t, fs)
		fs.diskCache.Flush(context.Background())

		reads := s.readsOf(key)
		require.Len(t, reads, 1)
		require.Equal(t, int64(64), reads[0].start)
		require.Equal(t, int64(shortSize), reads[0].end)
	})

	t.Run("valid_prefetch_bounds_overflow_safety", func(t *testing.T) {
		require.False(t, validPrefetchBounds(PrefetchRange{Offset: math.MaxInt64 - 10, Size: 20}, math.MaxInt64-5, 4))
		require.False(t, validPrefetchBounds(PrefetchRange{Offset: 0, Size: 100}, math.MaxInt64-5, 10))
		require.False(t, validPrefetchBounds(PrefetchRange{Offset: -1, Size: 100}, 0, 10))
		require.False(t, validPrefetchBounds(PrefetchRange{Offset: 0, Size: 0}, 0, 10))
		require.True(t, validPrefetchBounds(PrefetchRange{Offset: 64, Size: 100}, 64, 100))
	})

	t.Run("near_max_int64_bounds_do_not_overflow_tile_grid", func(t *testing.T) {
		const (
			colLen = int64(1024)
			base   = math.MaxInt64 - colLen
		)
		fs, _, _, _ := jpUnitFS(t, boundedColumnPrefetchMax, 4096)
		payload := make([]byte, colLen)
		for i := range payload {
			payload[i] = byte((i*31 + 7) & 0xff)
		}
		store := &offsetReadStorage{ObjectStorage: fs.server.raw, base: base, data: payload}
		fs.server.raw = store

		bounds := PrefetchRange{Offset: base, Size: colLen}
		e := IOEntry{Offset: base, Size: 128, PrefetchBounds: bounds}
		policy := Policy(SkipFullFilePreloads | SkipMemoryCache | ColumnPrefetch | BoundedColumnPrefetch)
		got := boundedColumnRead(t, fs, "object", policy, []IOEntry{e})
		require.Equal(t, payload[:128], got[0])
		probeWaitIdle(t, fs)

		store.mu.Lock()
		reads := slices.Clone(store.reads)
		store.mu.Unlock()
		require.Len(t, reads, 1)
		require.Equal(t, base, reads[0].start)
		require.Equal(t, int64(math.MaxInt64), reads[0].end)
	})
}
