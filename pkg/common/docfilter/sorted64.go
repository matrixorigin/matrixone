// Copyright 2021 Matrix Origin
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

package docfilter

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// TagSorted64 marks an exact, sorted uint64 membership set. The payload is
// [count uint64][count sorted uint64 values], all little-endian. Unlike
// CRoaring, this representation has no opaque C allocation: the transported
// payload is also the live probe structure. That makes memory linear and
// visible to Go while still allowing the C vector-search callback to binary
// search it directly.
const TagSorted64 byte = 4

// Sorted64Filter is an exact integer membership filter backed directly by its
// canonical [count][values] payload. Reconstructed from the wire (New), it
// aliases the transported Go bytes; built for a C consumer (NewForC), the
// payload is a native buffer, which cgo/membership.h binary-searches in place.
// Shares keep the payload alive until the last reader releases it.
type Sorted64Filter struct {
	data          []byte
	vals          []uint64 // the values, when data is an aligned native buffer
	dealloc       malloc.Deallocator
	refcnt        refs.Count
	memoryRelease func()
}

var (
	_ MembershipFilter = (*Sorted64Filter)(nil)
	_ CFilter          = (*Sorted64Filter)(nil)
)

// BuildSorted64Bytes builds a canonical exact integer set. The returned slice
// is allocated as uint64 words, so its first byte is suitably aligned for the
// C search bridge; the wire format remains explicitly little-endian on every
// supported MO target.
func BuildSorted64Bytes(v *vector.Vector) ([]byte, error) {
	return buildSorted64Bytes(v, false)
}

// buildSorted64TaggedBytes builds the transport form without allocating a
// second payload-sized Go slice merely to prepend the tag.
func buildSorted64TaggedBytes(v *vector.Vector) ([]byte, error) {
	return buildSorted64Bytes(v, true)
}

func buildSorted64Bytes(v *vector.Vector, tagged bool) ([]byte, error) {
	if v == nil || !SupportsBitset(*v.GetType()) {
		return nil, moerr.NewInternalErrorNoCtx("sorted64: integer vector required")
	}

	valueOffset := 1
	if tagged {
		// Reserve one aligned word. After sorting, the canonical payload is
		// shifted left seven bytes in the same allocation to make room for the
		// one-byte tag.
		valueOffset = 2
	}
	nonNullCount := integerValueCountUpperBound(v)
	maxInt := uint64(^uint(0) >> 1)
	if nonNullCount > maxInt/8-uint64(valueOffset) {
		return nil, moerr.NewInternalErrorNoCtx(
			"sorted64: payload size overflow")
	}
	nonNullRows := int(nonNullCount)
	words := make([]uint64, nonNullRows+valueOffset)
	count := 0
	eachIntegerKey(v, func(k uint64) {
		words[valueOffset+count] = k
		count++
	})

	values := words[valueOffset : valueOffset+count]
	slices.Sort(values)
	unique := 0
	for _, value := range values {
		if unique == 0 || value != values[unique-1] {
			values[unique] = value
			unique++
		}
	}
	countWord := valueOffset - 1
	words[countWord] = uint64(unique)
	words = words[:valueOffset+unique]

	data := types.EncodeSlice(words)
	// The words are in host order; the format is little-endian. Keep the check
	// local so a big-endian port cannot silently emit native-order words.
	payloadOffset := countWord * 8
	if binary.LittleEndian.Uint64(data[payloadOffset:payloadOffset+8]) != uint64(unique) {
		return nil, moerr.NewInternalErrorNoCtx("sorted64: unsupported byte order")
	}
	if tagged {
		payloadBytes := (unique + 1) * 8
		copy(data[1:1+payloadBytes], data[8:8+payloadBytes])
		data[0] = TagSorted64
		data = data[:1+payloadBytes]
	} else {
		data = data[payloadOffset:]
	}
	return data, nil
}

// NewSorted64Filter validates and aliases a canonical payload. The caller must
// keep using the returned filter (rather than mutating data); the filter itself
// owns the slice reference for its complete shared lifetime.
func NewSorted64Filter(data []byte) (*Sorted64Filter, error) {
	if len(data) < 8 || len(data)%8 != 0 {
		return nil, moerr.NewInternalErrorNoCtx("sorted64: invalid payload length")
	}
	count := binary.LittleEndian.Uint64(data[:8])
	if count > uint64((len(data)-8)/8) || 8+count*8 != uint64(len(data)) {
		return nil, moerr.NewInternalErrorNoCtx("sorted64: invalid cardinality")
	}
	for i := uint64(1); i < count; i++ {
		previous := binary.LittleEndian.Uint64(data[8+i*8-8 : 8+i*8])
		current := binary.LittleEndian.Uint64(data[8+i*8 : 8+i*8+8])
		if previous >= current {
			return nil, moerr.NewInternalErrorNoCtx("sorted64: values are not strictly ordered")
		}
	}
	f := &Sorted64Filter{data: data}
	f.refcnt.Store(1)
	return f, nil
}

// newNativeSorted64Filter allocates a native payload for up to capacity values;
// finish sets its count.
func newNativeSorted64Filter(capacity uint64, release func()) (*Sorted64Filter, error) {
	if capacity > uint64(math.MaxInt/8)-1 {
		return nil, moerr.NewInternalErrorNoCtx("sorted64: payload size overflow")
	}
	buf, dealloc, err := allocNative(int(capacity+1) * 8)
	if err != nil {
		return nil, err
	}
	f := &Sorted64Filter{data: buf, dealloc: dealloc, memoryRelease: release}
	f.refcnt.Store(1)
	return f, nil
}

// finish sorts and deduplicates the first n values of a native payload and
// records the count.
func (f *Sorted64Filter) finish(n int) {
	words := nativeWords(f.data)
	vals := words[1 : 1+n]
	slices.Sort(vals)
	vals = slices.Compact(vals)
	words[0] = uint64(len(vals))
	f.data = f.data[:(len(vals)+1)*8]
	f.vals = vals
}

func (f *Sorted64Filter) cardinality() int {
	return int(binary.LittleEndian.Uint64(f.data[:8]))
}

func (f *Sorted64Filter) valueAt(i int) uint64 {
	offset := 8 + i*8
	return binary.LittleEndian.Uint64(f.data[offset : offset+8])
}

func (f *Sorted64Filter) contains(value uint64) bool {
	if f.vals != nil {
		_, ok := slices.BinarySearch(f.vals, value)
		return ok
	}
	lo, hi := 0, f.cardinality()
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if f.valueAt(m) < value {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo < f.cardinality() && f.valueAt(lo) == value
}

func (f *Sorted64Filter) testKeys(keys []uint64, res []uint8) {
	for i, k := range keys {
		if f.contains(k) {
			res[i] = 1
		}
	}
}

func (f *Sorted64Filter) Test(data []byte) bool {
	if !f.Valid() {
		return false
	}
	return f.contains(rawIntToUint64(data))
}

func (f *Sorted64Filter) TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	if !f.Valid() {
		return nil
	}
	return probeIntegers(f, v, cb)
}

func (f *Sorted64Filter) Valid() bool {
	return f != nil && len(f.data) >= 8 && f.refcnt.Load() > 0
}

func (f *Sorted64Filter) Exact() bool { return true }

func (f *Sorted64Filter) SharePointer() *Sorted64Filter {
	f.refcnt.Add(1)
	return f
}

func (f *Sorted64Filter) Share() MembershipFilter { return f.SharePointer() }

func (f *Sorted64Filter) Free() {
	if f != nil && f.refcnt.TryRelease() {
		if f.dealloc != nil {
			f.dealloc.Deallocate()
			f.dealloc = nil
		}
		f.data, f.vals = nil, nil
		if f.memoryRelease != nil {
			f.memoryRelease()
			f.memoryRelease = nil
		}
	}
}

// CBytes returns the native [count][values] payload for the C search bridge,
// or nil when the payload is Go memory (a filter reconstructed from the wire),
// which C must not retain: the bridges reject that (CMembershipOf).
func (f *Sorted64Filter) CBytes() []byte {
	if !f.Valid() || f.dealloc == nil {
		return nil
	}
	return f.data
}

func (f *Sorted64Filter) CKind() byte { return TagSorted64 }
