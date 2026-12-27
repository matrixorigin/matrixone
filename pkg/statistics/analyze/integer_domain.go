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

package analyze

import (
	"encoding/binary"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
)

const (
	MaxIntegerDomains = 2
	integerDomainSize = 1 << 16
)

// IntegerDomain records membership independently of the ordinary row sample.
// While max-min < 2^16, the low 16 bits uniquely identify a value. This lets
// workers merge by OR even when a smaller minimum arrives late.
type IntegerDomain struct {
	oid         types.T
	sign        uint64
	lo, hi      uint64
	nulls, rows uint64
	invalid     bool
	ring        [integerDomainSize / 8]byte
}

func NewIntegerDomain(oid types.T) *IntegerDomain {
	if !oid.IsInteger() {
		return nil
	}
	d := &IntegerDomain{oid: oid, lo: ^uint64(0)}
	if oid.IsSignedInt() {
		d.sign = 1 << (oid.TypeLen()*8 - 1)
	}
	return d
}

// Observe takes the fixed-width storage bytes already read by ANALYZE.
func (d *IntegerDomain) Observe(raw []byte, isNull bool) {
	if d.invalid {
		return
	}
	if isNull {
		d.nulls++
		return
	}
	var key uint64
	switch len(raw) {
	case 8:
		key = binary.LittleEndian.Uint64(raw)
	case 4:
		key = uint64(binary.LittleEndian.Uint32(raw))
	case 2:
		key = uint64(binary.LittleEndian.Uint16(raw))
	case 1:
		key = uint64(raw[0])
	default:
		d.invalid = true
		return
	}
	key ^= d.sign
	d.lo, d.hi = min(d.lo, key), max(d.hi, key)
	if d.hi-d.lo >= integerDomainSize {
		d.invalid = true
		return
	}
	d.rows++
	d.ring[uint16(key)>>3] |= 1 << (key & 7)
}

func (d *IntegerDomain) Merge(part *IntegerDomain) {
	if d.invalid || part == nil || part.invalid || d.oid != part.oid {
		d.invalid = true
		return
	}
	d.nulls += part.nulls
	if part.rows == 0 {
		return
	}
	d.lo, d.hi = min(d.lo, part.lo), max(d.hi, part.hi)
	if d.hi-d.lo >= integerDomainSize {
		d.invalid = true
		return
	}
	d.rows += part.rows
	for i, b := range part.ring[:] {
		d.ring[i] |= b
	}
}

// Distribution owns its compact bytes. A partial scan, all-NULL column or
// overwide interval cannot supply evidence for a join.
func (d *IntegerDomain) Distribution(name string, seq uint32, population uint64) *statsinfo.IntegerDomain {
	if d == nil || d.invalid || d.rows == 0 || d.rows > population || d.nulls != population-d.rows {
		return nil
	}
	span := uint32(d.hi-d.lo) + 1
	bitmap := make([]byte, (span+7)/8)
	for i := range bitmap {
		key := uint16(d.lo) + uint16(8*i)
		window := uint16(d.ring[key>>3]) | uint16(d.ring[(key+8)>>3])<<8
		bitmap[i] = byte(window >> (key & 7))
	}
	// The last byte can wrap around to the first bits of a nearly full ring.
	bitmap[len(bitmap)-1] &= 0xff >> ((-span) & 7)
	return &statsinfo.IntegerDomain{Name: name, Seqnum: seq, TypeId: uint32(d.oid), Base: d.lo,
		Span: span, Bitmap: bitmap, NullRows: d.nulls, NonNullRows: d.rows}
}

// IntegerDomainNDV validates the entire summary before using its set bits.
func IntegerDomainNDV(d *statsinfo.IntegerDomain, population uint64) (uint64, bool) {
	if d == nil || d.Name == "" || d.Span == 0 || d.Span > integerDomainSize ||
		len(d.Bitmap) != int((d.Span+7)/8) || d.NonNullRows > population || d.NullRows != population-d.NonNullRows {
		return 0, false
	}
	oid := types.T(d.TypeId)
	if uint32(oid) != d.TypeId || !oid.IsInteger() {
		return 0, false
	}
	maxKey := uint64(1)<<(8*oid.TypeLen()) - 1
	last := d.Span - 1
	if d.Base > maxKey || uint64(last) > maxKey-d.Base ||
		d.Bitmap[0]&1 == 0 || d.Bitmap[last/8]>>(last&7) != 1 {
		return 0, false
	}
	var count uint64
	for _, b := range d.Bitmap {
		count += uint64(bits.OnesCount8(b))
	}
	return count, count <= d.NonNullRows
}

// IntegerDomainContains compares two validated domains with possibly
// unaligned bases. Each byte in the subset spans at most two bytes in sup.
func IntegerDomainContains(sup, sub *statsinfo.IntegerDomain) bool {
	if sup.TypeId != sub.TypeId || sub.Base < sup.Base || sub.Span > sup.Span ||
		sub.Base-sup.Base > uint64(sup.Span-sub.Span) {
		return false
	}
	offset := int(sub.Base - sup.Base)
	for i, b := range sub.Bitmap {
		j := offset/8 + i
		window := uint16(sup.Bitmap[j])
		if j+1 < len(sup.Bitmap) {
			window |= uint16(sup.Bitmap[j+1]) << 8
		}
		if b&^byte(window>>(offset&7)) != 0 {
			return false
		}
	}
	return true
}
