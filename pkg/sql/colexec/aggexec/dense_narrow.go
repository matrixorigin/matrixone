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
// each row wait for the previous row's store to the same slot; even rows go
// to lane 0 and odd rows to lane 1, which halves that chain.
//
// A row loop fails, and the caller discards the whole call's sums and takes
// its general path, when a value does not fit int64 or a lane sum overflows.
// Every add is checked, so a failure is never silent.
//
// A call declares one on its stack: at 1 KiB, zeroing it costs a few bytes
// per row of the group operator's 256-row calls, and the executor keeps no
// scratch that a copy of it could share.
type narrowDense struct {
	sum [2][narrowDenseSlots]int64
	cnt [2][narrowDenseSlots]int64
}

// total returns group g's (1-based) sum as a 128-bit two's complement value,
// and its row count. Adding the two int64 lanes in 128 bits cannot overflow.
func (d *narrowDense) total(g int) (lo, hi uint64, count int64) {
	a, b := d.sum[0][g], d.sum[1][g]
	lo, carry := bits.Add64(uint64(a), uint64(b), 0)
	hi = uint64(a>>63) + uint64(b>>63) + carry
	return lo, hi, d.cnt[0][g] + d.cnt[1][g]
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
