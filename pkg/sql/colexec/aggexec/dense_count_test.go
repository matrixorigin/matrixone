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

package aggexec

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

// The register count gives exactly what the lanes in memory give: every slot,
// zero where no row is, for any length and any mix of ids 0 to 7.
func TestCountGroupRowsPackedMatchesLanes(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	check := func(name string, groups []uint64) {
		var want, got [RowCountSlots]int64
		for g := range got {
			got[g] = -1 // every slot must be written
		}
		require.True(t, countGroupRowsLanes(&want, groups), name)
		require.True(t, countGroupRowsPacked(&got, groups), name)
		require.Equal(t, want, got, name)
		require.True(t, CountGroupRows(&got, groups, packedCountGroups), name)
		require.Equal(t, want, got, name)
	}
	for n := 0; n <= 600; n++ {
		groups := make([]uint64, n)
		for i := range groups {
			groups[i] = uint64(rng.Intn(8))
		}
		check(fmt.Sprintf("random ids, %d rows", n), groups)
	}
	// A field holds 255: one group fills a field at the bounds of a part.
	for _, n := range []int{255, 256, 503, 504, 505, 1007, 1008, 1009, 2000} {
		for _, id := range []uint64{0, 1, 7} {
			groups := make([]uint64, n)
			for i := range groups {
				groups[i] = id
			}
			check(fmt.Sprintf("one group %d, %d rows", id, n), groups)
		}
	}
	alternating := make([]uint64, 1001)
	for i := range alternating {
		alternating[i] = uint64(1 + i%2)
	}
	check("two groups alternating", alternating)
	var runs []uint64
	for len(runs) < 1500 {
		id, n := uint64(rng.Intn(8)), 1+rng.Intn(300)
		for range n {
			runs = append(runs, id)
		}
	}
	check("runs", runs)
}

// An id of 8 to 31 leaves the register count, and the lanes count it: the
// caller gets counts, not false. An id of 32 or more gives false, as before.
func TestCountGroupRowsPackedFallsBack(t *testing.T) {
	for _, id := range []uint64{8, 9, RowCountSlots - 1} {
		for _, pos := range []int{0, 150, 299} {
			groups := make([]uint64, 300)
			for i := range groups {
				groups[i] = uint64(1 + i%3)
			}
			groups[pos] = id
			var want, got [RowCountSlots]int64
			require.True(t, countGroupRowsLanes(&want, groups))
			require.False(t, countGroupRowsPacked(&got, groups))
			require.True(t, CountGroupRows(&got, groups, packedCountGroups), "id %d at %d", id, pos)
			require.Equal(t, want, got, "id %d at %d", id, pos)
		}
	}
	var counts [RowCountSlots]int64
	require.False(t, CountGroupRows(&counts, []uint64{1, 2, RowCountSlots}, packedCountGroups))
	require.False(t, CountGroupRows(&counts, []uint64{1, 2, RowCountSlots}, RowCountGroups))
}

func TestCountsInRegisters(t *testing.T) {
	require.True(t, countsInRegisters(0))
	require.True(t, countsInRegisters(1))
	require.True(t, countsInRegisters(7))
	require.False(t, countsInRegisters(8))
	require.False(t, countsInRegisters(RowCountGroups))
}

// countPatterns are fills of group ids like those of a group operator's state
// with few groups (ids are 1-based).
func countPatterns(rows int) map[string][]uint64 {
	rng := rand.New(rand.NewSource(7))
	fill := func(next func(i int) uint64) []uint64 {
		g := make([]uint64, rows)
		for i := range g {
			g[i] = next(i)
		}
		return g
	}
	runsOf := func(n int, groups int) []uint64 {
		return fill(func(i int) uint64 { return uint64(1 + (i/n)%groups) })
	}
	p := map[string][]uint64{
		"one group":     fill(func(int) uint64 { return 1 }),
		"sorted 4":      fill(func(i int) uint64 { return uint64(1 + i*4/rows) }),
		"runs of 4":     runsOf(4, 4),
		"runs of 12":    runsOf(12, 4),
		"runs of 64":    runsOf(64, 4),
		"runs of 1000":  runsOf(1000, 4),
		"random runs 8": nil,
		"random 2":      fill(func(int) uint64 { return uint64(1 + rng.Intn(2)) }),
		"random 4":      fill(func(int) uint64 { return uint64(1 + rng.Intn(4)) }),
		"random 7":      fill(func(int) uint64 { return uint64(1 + rng.Intn(7)) }),
		"random 8":      fill(func(int) uint64 { return uint64(1 + rng.Intn(8)) }),
		"random 16":     fill(func(int) uint64 { return uint64(1 + rng.Intn(16)) }),
	}
	var r []uint64
	for len(r) < rows {
		id, n := uint64(1+rng.Intn(4)), 1+rng.Intn(15)
		for range n {
			r = append(r, id)
		}
	}
	p["random runs 8"] = r[:rows]
	// TPC-H Q1: four groups with shares of 25, 25, 49 and 1 percent, about a
	// third of the four-row steps in one group.
	q1 := make([]uint64, 0, rows)
	for len(q1) < rows {
		var id uint64
		switch x := rng.Intn(100); {
		case x < 25:
			id = 1
		case x < 50:
			id = 2
		case x < 99:
			id = 3
		default:
			id = 4
		}
		n := 1
		if rng.Intn(100) < 35 {
			n = 4
		}
		for range n {
			q1 = append(q1, id)
		}
	}
	p["tpch q1 rows"] = q1[:rows]
	return p
}

// countGroupRowsLanesCopy is countGroupRowsLanes, copied: a benchmark control
// that shows what code position alone does to the same loop.
func countGroupRowsLanesCopy(counts *[RowCountSlots]int64, groups []uint64) bool {
	var lanes [2][RowCountSlots]int64
	var seen uint64
	m := len(groups) &^ 1
	for i := 0; i < m; i += 2 {
		g := groups[i : i+2 : i+2]
		seen |= g[0] | g[1]
		lanes[0][g[0]&narrowDenseMask]++
		lanes[1][g[1]&narrowDenseMask]++
	}
	if m < len(groups) {
		seen |= groups[m]
		lanes[0][groups[m]&narrowDenseMask]++
	}
	if seen >= RowCountSlots {
		return false
	}
	for g := range counts {
		counts[g] = lanes[0][g] + lanes[1][g]
	}
	return true
}

// BenchmarkCountGroupRowsMany times states of 8 to 31 groups, which keep the
// lanes: the new call against main's loop and main's loop against its copy.
func BenchmarkCountGroupRowsMany(b *testing.B) {
	rng := rand.New(rand.NewSource(11))
	for _, ngroups := range []int{8, 12, 16, 31} {
		for _, rows := range []int{1, 8, 16, 48, 256} {
			groups := make([]uint64, rows)
			for i := range groups {
				groups[i] = uint64(1 + rng.Intn(ngroups))
			}
			var counts [RowCountSlots]int64
			b.Run(fmt.Sprintf("groups=%d/rows=%d/lanes", ngroups, rows), func(b *testing.B) {
				for range b.N {
					countGroupRowsLanes(&counts, groups)
				}
			})
			b.Run(fmt.Sprintf("groups=%d/rows=%d/copy", ngroups, rows), func(b *testing.B) {
				for range b.N {
					countGroupRowsLanesCopy(&counts, groups)
				}
			})
			b.Run(fmt.Sprintf("groups=%d/rows=%d/new", ngroups, rows), func(b *testing.B) {
				for range b.N {
					countRowsAsCaller(&counts, groups, ngroups)
				}
			})
		}
	}
}

// BenchmarkCountGroupRows times the pass alone: the lanes in memory (main's
// loop) against the register count, per fill of 256 rows and of short fills.
func BenchmarkCountGroupRows(b *testing.B) {
	for _, rows := range []int{256, 48, 16, 8, 1} {
		for name, groups := range countPatterns(rows) {
			if rows != 256 && name != "tpch q1 rows" && name != "random 4" {
				continue
			}
			ngroups := 0
			for _, g := range groups {
				ngroups = max(ngroups, int(g))
			}
			var counts [RowCountSlots]int64
			b.Run(fmt.Sprintf("%s/rows=%d/lanes", name, rows), func(b *testing.B) {
				for range b.N {
					countGroupRowsLanes(&counts, groups)
				}
			})
			b.Run(fmt.Sprintf("%s/rows=%d/new", name, rows), func(b *testing.B) {
				for range b.N {
					countRowsAsCaller(&counts, groups, ngroups)
				}
			})
		}
	}
}

// countRowsAsCaller counts as Group.rowCounts does.
func countRowsAsCaller(counts *[RowCountSlots]int64, groups []uint64, ngroups int) bool {
	return CountGroupRows(counts, groups, ngroups)
}
