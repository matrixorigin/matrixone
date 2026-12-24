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

package aggexec

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// narrowDenseGroups is the most groups a narrowDense accumulates. Group IDs
// are 1-based, and slot 0 takes the rows of GroupNotMatched, so the row loops
// need no branch for them. The arrays are sized to the next power of two so a
// mask, not a bounds check, keeps each index in range.
const (
	narrowDenseGroups = 16
	narrowDenseSlots  = 32
	narrowDenseMask   = narrowDenseSlots - 1
)

// narrowDense is one BatchFill call's per-group sums and row counts in int64,
// the fast path of a decimal SUM whose values fit 64 bits. Consecutive rows
// often belong to the same group, and one accumulator per group would make
// each row wait for the previous row's store to the same slot; the row loops
// spread rows over lanes (even and odd rows to lanes 0 and 1, or, summing
// alone, four rows to lanes 0 to 3), which shortens that chain.
//
// A row loop fails, and the caller discards the whole call's sums and takes
// its general path, when a value does not fit int64 or a lane sum overflows.
// Every add is checked, so a failure is never silent.
//
// A call declares one on its stack: at 1.5 KiB, zeroing it costs a few bytes
// per row of the group operator's 256-row calls, and the executor keeps no
// scratch that a copy of it could share.
type narrowDense struct {
	sum [4][narrowDenseSlots]int64
	cnt [2][narrowDenseSlots]int64
}

// total returns group g's (1-based) sum as a 128-bit two's complement value,
// and its row count. Adding the four int64 lanes in 128 bits cannot overflow.
func (d *narrowDense) total(g int) (lo, hi uint64, count int64) {
	for lane := range d.sum {
		x := d.sum[lane][g]
		var carry uint64
		lo, carry = bits.Add64(lo, uint64(x), 0)
		hi += uint64(x>>63) + carry
	}
	return lo, hi, d.cnt[0][g] + d.cnt[1][g]
}

// RowCountSlots is the length of the row counts a counted fill takes
// (RowCountFiller, Int64DecimalFiller): one per group id below it.
// RowCountGroups is the most groups an aggregate's state may hold for its
// fill to use the counts; with more it counts for itself, and a caller need
// not count.
const (
	RowCountSlots  = narrowDenseSlots
	RowCountGroups = narrowDenseGroups
)

// RowCountFiller is implemented by aggregates whose fast path can take the
// caller's count of each group's rows instead of counting them: a caller
// filling several aggregates with the same groups counts them once
// (CountGroupRows).
type RowCountFiller interface {
	// BatchFillCounted is BatchFill given counts: counts[g] is the number
	// of i with groups[i] == g, for every g.
	BatchFillCounted(offset int, groups []uint64, vectors []*vector.Vector, counts *[RowCountSlots]int64) error
}

// TakesRowCounts reports whether agg's BatchFillCounted uses the counts it is
// given. A COUNT(x) that counts the rows where x is NULL
// (AggIdOfCountNullRows) does not: it adds nothing for a batch without NULLs.
func TakesRowCounts(agg AggFuncExec) bool {
	if exec, ok := agg.(*groupAggExec); ok {
		return exec.takesRowCounts()
	}
	_, ok := agg.(RowCountFiller)
	return ok
}

// CountGroupRows sets counts[g] to the number of i with groups[i] == g, for
// every g below RowCountSlots, for a state of ngroups groups. It returns
// false, and counts is not to be used, when a group id is not below
// RowCountSlots.
func CountGroupRows(counts *[RowCountSlots]int64, groups []uint64, ngroups int) bool {
	if countsInRegisters(ngroups) && countGroupRowsPacked(counts, groups) {
		return true
	}
	return countGroupRowsLanes(counts, groups)
}

// packedCountGroups is the most groups countGroupRowsPacked counts: ids 0
// (no group) to 7 fit the eight 8-bit fields of a uint64.
const packedCountGroups = 7

// packedCountPart is the most rows counted between two unpacks: 126 four-row
// steps add at most 252 to a field, and the up to 3 rows after the last step
// add to one register: 255, the most a field holds.
const packedCountPart = 504

func countsInRegisters(ngroups int) bool {
	return ngroups <= packedCountGroups
}

// countGroupRowsPacked counts in registers instead of in memory: with few
// groups consecutive rows hit the same counter, and counters in memory make
// each increment wait for the store before it. Rows i and i+2 add to register
// a, rows i+1 and i+3 to register b, one 8-bit field per group id. It returns
// false when an id is 8 or more; counts is then not to be used.
func countGroupRowsPacked(counts *[RowCountSlots]int64, groups []uint64) bool {
	*counts = [RowCountSlots]int64{}
	var seen uint64
	for len(groups) > 0 {
		part := groups[:min(len(groups), packedCountPart)]
		groups = groups[len(part):]
		var a, b uint64
		i := 0
		for ; i+4 <= len(part); i += 4 {
			g := part[i : i+4 : i+4]
			g0, g1, g2, g3 := g[0], g[1], g[2], g[3]
			seen |= g0 | g1 | g2 | g3
			a += 1<<((g0&7)*8) + 1<<((g2&7)*8)
			b += 1<<((g1&7)*8) + 1<<((g3&7)*8)
		}
		for ; i < len(part); i++ {
			seen |= part[i]
			a += 1 << ((part[i] & 7) * 8)
		}
		for g := 0; g <= packedCountGroups; g++ {
			counts[g] += int64(a>>(8*g)&0xff) + int64(b>>(8*g)&0xff)
		}
	}
	return seen <= packedCountGroups
}

// countGroupRowsLanes counts in two lanes of counters in memory, for any id
// below RowCountSlots.
func countGroupRowsLanes(counts *[RowCountSlots]int64, groups []uint64) bool {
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

// fillDecimal64 is addDecimal64, taking the row counts from counts when the
// caller gives them (CountGroupRows) rather than counting each row again.
func (d *narrowDense) fillDecimal64(groups []uint64, vals []types.Decimal64, offset, constMask int, counts *[RowCountSlots]int64) bool {
	if counts == nil {
		return d.addDecimal64(groups, vals, offset, constMask)
	}
	if !d.sumDecimal64(groups, vals, offset, constMask) {
		return false
	}
	copy(d.cnt[0][:], counts[:])
	return true
}

// sumDecimal64 is addDecimal64 without the row counts: rows i to i+3 go to
// lanes 0 to 3, so a group's consecutive rows rarely wait on one another,
// and no row stores a count. It fails, as addDecimal64 does, when a lane
// sum overflows.
func (d *narrowDense) sumDecimal64(groups []uint64, vals []types.Decimal64, offset, constMask int) bool {
	var ovf int64
	if constMask == 0 {
		v := int64(vals[0])
		for _, grp := range groups {
			g := grp & narrowDenseMask
			s := d.sum[0][g]
			t := s + v
			ovf |= (s ^ t) & (v ^ t)
			d.sum[0][g] = t
		}
		return ovf >= 0
	}
	vals = vals[offset : offset+len(groups)]
	m := len(groups) &^ 3
	for i := 0; i < m; i += 4 {
		g := groups[i : i+4 : i+4]
		x := vals[i : i+4 : i+4]
		g0, g1, g2, g3 := g[0]&narrowDenseMask, g[1]&narrowDenseMask, g[2]&narrowDenseMask, g[3]&narrowDenseMask
		v0, v1, v2, v3 := int64(x[0]), int64(x[1]), int64(x[2]), int64(x[3])
		s0, s1, s2, s3 := d.sum[0][g0], d.sum[1][g1], d.sum[2][g2], d.sum[3][g3]
		t0, t1, t2, t3 := s0+v0, s1+v1, s2+v2, s3+v3
		ovf |= (s0 ^ t0) & (v0 ^ t0)
		ovf |= (s1 ^ t1) & (v1 ^ t1)
		ovf |= (s2 ^ t2) & (v2 ^ t2)
		ovf |= (s3 ^ t3) & (v3 ^ t3)
		d.sum[0][g0], d.sum[1][g1], d.sum[2][g2], d.sum[3][g3] = t0, t1, t2, t3
	}
	for i := m; i < len(groups); i++ {
		g := groups[i] & narrowDenseMask
		v := int64(vals[i])
		s := d.sum[0][g]
		t := s + v
		ovf |= (s ^ t) & (v ^ t)
		d.sum[0][g] = t
	}
	return ovf >= 0
}

// narrowDenseApplies reports whether a call can take a narrowDense path: its
// executor has one state chunk of at most narrowDenseGroups groups, and its
// argument has no NULL (the row loops do not test a null bitmap).
func narrowDenseApplies(state []aggState, hasNull bool) bool {
	return len(state) == 1 && state[0].length > 0 && state[0].length <= narrowDenseGroups && !hasNull
}

// addDecimal64 adds row offset+i of vals to group groups[i]. constMask is 0
// for a constant vector, else -1.
func (d *narrowDense) addDecimal64(groups []uint64, vals []types.Decimal64, offset, constMask int) bool {
	var ovf int64
	m := len(groups) &^ 1
	for i := 0; i < m; i += 2 {
		g0, g1 := groups[i]&narrowDenseMask, groups[i+1]&narrowDenseMask
		v0 := int64(vals[(offset+i)&constMask])
		v1 := int64(vals[(offset+i+1)&constMask])
		s0, s1 := d.sum[0][g0], d.sum[1][g1]
		t0, t1 := s0+v0, s1+v1
		ovf |= (s0 ^ t0) & (v0 ^ t0)
		ovf |= (s1 ^ t1) & (v1 ^ t1)
		d.sum[0][g0], d.sum[1][g1] = t0, t1
		d.cnt[0][g0]++
		d.cnt[1][g1]++
	}
	if m < len(groups) {
		g := groups[m] & narrowDenseMask
		v := int64(vals[(offset+m)&constMask])
		s := d.sum[0][g]
		t := s + v
		ovf |= (s ^ t) & (v ^ t)
		d.sum[0][g] = t
		d.cnt[0][g]++
	}
	return ovf >= 0
}

// addDecimal128 is addDecimal64 over Decimal128 values. It fails at the end
// of the call when any value's high word is not the sign extension of its
// low word, that is, when the value does not fit int64.
func (d *narrowDense) addDecimal128(groups []uint64, vals []types.Decimal128, offset, constMask int) bool {
	var ovf int64
	var wide uint64
	m := len(groups) &^ 1
	for i := 0; i < m; i += 2 {
		g0, g1 := groups[i]&narrowDenseMask, groups[i+1]&narrowDenseMask
		x0 := &vals[(offset+i)&constMask]
		x1 := &vals[(offset+i+1)&constMask]
		v0, v1 := int64(x0.B0_63), int64(x1.B0_63)
		wide |= (x0.B64_127 ^ uint64(v0>>63)) | (x1.B64_127 ^ uint64(v1>>63))
		s0, s1 := d.sum[0][g0], d.sum[1][g1]
		t0, t1 := s0+v0, s1+v1
		ovf |= (s0 ^ t0) & (v0 ^ t0)
		ovf |= (s1 ^ t1) & (v1 ^ t1)
		d.sum[0][g0], d.sum[1][g1] = t0, t1
		d.cnt[0][g0]++
		d.cnt[1][g1]++
	}
	if m < len(groups) {
		g := groups[m] & narrowDenseMask
		x := &vals[(offset+m)&constMask]
		v := int64(x.B0_63)
		wide |= x.B64_127 ^ uint64(v>>63)
		s := d.sum[0][g]
		t := s + v
		ovf |= (s ^ t) & (v ^ t)
		d.sum[0][g] = t
		d.cnt[0][g]++
	}
	return ovf >= 0 && wide == 0
}

// addDecimal256 is addDecimal128 over Decimal256 values: each value's three
// high words must be the sign extension of its low word.
func (d *narrowDense) addDecimal256(groups []uint64, vals []types.Decimal256, offset, constMask int) bool {
	var ovf int64
	var wide uint64
	m := len(groups) &^ 1
	for i := 0; i < m; i += 2 {
		g0, g1 := groups[i]&narrowDenseMask, groups[i+1]&narrowDenseMask
		x0 := &vals[(offset+i)&constMask]
		x1 := &vals[(offset+i+1)&constMask]
		v0, v1 := int64(x0.B0_63), int64(x1.B0_63)
		e0, e1 := uint64(v0>>63), uint64(v1>>63)
		wide |= (x0.B64_127 ^ e0) | (x0.B128_191 ^ e0) | (x0.B192_255 ^ e0)
		wide |= (x1.B64_127 ^ e1) | (x1.B128_191 ^ e1) | (x1.B192_255 ^ e1)
		s0, s1 := d.sum[0][g0], d.sum[1][g1]
		t0, t1 := s0+v0, s1+v1
		ovf |= (s0 ^ t0) & (v0 ^ t0)
		ovf |= (s1 ^ t1) & (v1 ^ t1)
		d.sum[0][g0], d.sum[1][g1] = t0, t1
		d.cnt[0][g0]++
		d.cnt[1][g1]++
	}
	if m < len(groups) {
		g := groups[m] & narrowDenseMask
		x := &vals[(offset+m)&constMask]
		v := int64(x.B0_63)
		e := uint64(v >> 63)
		wide |= (x.B64_127 ^ e) | (x.B128_191 ^ e) | (x.B192_255 ^ e)
		s := d.sum[0][g]
		t := s + v
		ovf |= (s ^ t) & (v ^ t)
		d.sum[0][g] = t
		d.cnt[0][g]++
	}
	return ovf >= 0 && wide == 0
}

// countRows adds one to group groups[i]'s count for every row: COUNT(*)'s
// dense path. It cannot fail.
func (d *narrowDense) countRows(groups []uint64) {
	m := len(groups) &^ 1
	for i := 0; i < m; i += 2 {
		d.cnt[0][groups[i]&narrowDenseMask]++
		d.cnt[1][groups[i+1]&narrowDenseMask]++
	}
	if m < len(groups) {
		d.cnt[0][groups[m]&narrowDenseMask]++
	}
}
