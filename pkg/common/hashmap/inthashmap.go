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

package hashmap

import (
	"bytes"
	"io"
	"math/bits"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func init() {
	zeroUint64 = make([]uint64, UnitLimit)
	zeroUint32 = make([]uint32, UnitLimit)
}

func NewIntHashMap(hasNull bool, memPool *mpool.MPool) (*IntHashMap, error) {
	return NewIntHashMapWithAllocation(hasNull, memPool, nil)
}

func NewIntHashMapWithAllocation(
	hasNull bool,
	memPool *mpool.MPool,
	allocation *hashtable.AllocationAccountSelection,
) (*IntHashMap, error) {
	mp := &hashtable.Int64HashMap{}
	if err := mp.InitWithAllocation(memPool, allocation); err != nil {
		return nil, err
	}
	return &IntHashMap{
		rows:    0,
		hasNull: hasNull,
		hashMap: mp,
	}, nil
}

func (m *IntHashMap) NewIterator() *intHashMapIterator {
	return &intHashMapIterator{
		mp: m,
	}
}

func (m *IntHashMap) NewTransactionalIterator() TransactionalIterator {
	return &transactionalIntIterator{
		intHashMapIterator: m.NewIterator(),
	}
}

// SetRejectNaN makes FLOAT NaN keys non-matching, as required by SQL join
// equality. It must be selected before inserting the first row.
func (m *IntHashMap) SetRejectNaN() error {
	if m == nil || m.rows != 0 || m.direct != nil {
		return mpool.ErrAllocationAccountInvalid
	}
	m.rejectNaN = true
	return nil
}

// SetHugePages chooses whether the table's large cell blocks are mapped on
// huge pages; see hashtable.Int64HashMap.SetHugePages. It must be chosen
// before the map grows. Direct-index pages are always allocated.
func (m *IntHashMap) SetHugePages(on bool) error {
	return m.hashMap.SetHugePages(on)
}

// EnableDirectIndex makes the map index keys directly, without hashing (see
// hashtable.Int64DirectMap), until they grow too sparse for that and move to
// the hash table. Both forms give the same values and FillGroupHashes. It must
// be selected before inserting the first row, and only without NULL keys: a
// NULL marker shifts every encoded value by a byte, 256 slots apart.
func (m *IntHashMap) EnableDirectIndex() error {
	if m == nil || m.hashMap == nil || m.rows != 0 || m.hasNull ||
		m.rejectNaN || m.direct != nil {
		return mpool.ErrAllocationAccountInvalid
	}
	direct, err := hashtable.NewInt64DirectMap(m.hashMap)
	if err != nil {
		return err
	}
	m.direct = direct
	return nil
}

// DirectIndexed reports whether the keys are still in the direct index.
func (m *IntHashMap) DirectIndexed() bool {
	return m != nil && m.direct != nil
}

// AddSkippedGroups counts n groups that were left out of the input when the
// map decides whether its keys are dense enough for the direct index.
func (m *IntHashMap) AddSkippedGroups(n int64) {
	if m.direct != nil && n > 0 {
		m.direct.AddSkipped(uint64(n))
	}
}

// leaveDirectIndex moves the keys to the hash table, with room for additional
// more. On error the map is unchanged.
func (m *IntHashMap) leaveDirectIndex(additional uint64) error {
	if m.direct == nil {
		return nil
	}
	if err := m.direct.TransferTo(m.hashMap, additional); err != nil {
		return err
	}
	m.direct.Free()
	m.direct = nil
	return nil
}

func (m *IntHashMap) HasNull() bool {
	return m.hasNull
}

func (m *IntHashMap) Free() {
	if m.direct != nil {
		m.direct.Free()
		m.direct = nil
	}
	m.hashMap.Free()
}

// PreAlloc admits hash growth. The direct index allocates its pages when a
// plan commits, because the pages depend on the keys.
func (m *IntHashMap) PreAlloc(n uint64) error {
	if m.direct != nil {
		return nil
	}
	return m.hashMap.ResizeWithPlan(m.hashMap.PlanResize(n))
}

func (m *IntHashMap) SetResizeAdmission(admit hashtable.ResizeAdmission) {
	m.hashMap.SetResizeAdmission(admit)
}

func (m *IntHashMap) GroupCount() uint64 {
	return m.rows
}

func (m *IntHashMap) AddGroup() {
	m.rows++
}

func (m *IntHashMap) AddGroups(rows uint64) {
	m.rows += rows
}

func (m *IntHashMap) Size() int64 {
	// TODO: add the size of the other IntHashMap parts
	if m.hashMap == nil {
		return 0
	}
	if m.direct != nil {
		return m.hashMap.Size() + m.direct.Size()
	}
	return m.hashMap.Size()
}

func (m *IntHashMap) Cardinality() uint64 {
	if m.direct != nil {
		return m.direct.Cardinality()
	}
	return m.hashMap.Cardinality()
}

func (itr *intHashMapIterator) encodeHashKeys(vecs []*vector.Vector, start, count int) {
	if len(vecs) == 1 && !itr.mp.hasNull {
		vec := vecs[0]
		// A single fixed key begins at byte zero; the iterator has
		// already cleared the unused bytes. Floats need canonicalization.
		typ := vec.GetType()
		size := typ.TypeSize()
		if !vec.IsConst() && !typ.IsFloat() && (size == 8 || size == 4) {
			if size == 8 {
				copy(types.EncodeSlice(itr.keys[:count]), vec.GetData()[start*8:(start+count)*8])
			} else {
				for i, val := range vector.MustFixedColNoTypeCheck[uint32](vec)[start : start+count] {
					*(*uint32)(unsafe.Pointer(&itr.keys[i])) = val
				}
			}
			// Non-matching NULLs must retain the zero key and zero weight.
			// Visit only the set bits in this (possibly unaligned) window.
			if vec.GetNulls().Any() {
				bm := vec.GetNulls().GetBitmap()
				end := min(start+count, int(bm.Len()))
				for base := start &^ 63; base < end; base += 64 {
					for word := bm.Word(base / 64); word != 0; word &= word - 1 {
						if i := base + bits.TrailingZeros64(word) - start; uint(i) < uint(count) {
							itr.keys[i], itr.zValues[i] = 0, 0
						}
					}
				}
			}
			return
		}
	}
	for _, vec := range vecs {

		switch vec.GetType().TypeSize() {
		case 1:
			fillKeys[uint8](itr, vec, 1, start, count)
		case 2:
			fillKeys[uint16](itr, vec, 2, start, count)
		case 4:
			if vec.GetType().Oid == types.T_float32 {
				fillFloat32Keys(itr, vec, start, count)
			} else {
				fillKeys[uint32](itr, vec, 4, start, count)
			}
		case 8:
			if vec.GetType().Oid == types.T_float64 {
				fillFloat64Keys(itr, vec, start, count)
			} else {
				fillKeys[uint64](itr, vec, 8, start, count)
			}
		default:
			if !vec.IsConst() && vec.GetArea() == nil {
				fillVarlenaKey(itr, vec, start, count)
			} else {
				fillStrKey(itr, vec, start, count)
			}
		}
	}
}

func fillFloat32Keys(itr *intHashMapIterator, vec *vector.Vector, start, n int) {
	keys := itr.keys
	keyOffs := itr.keyOffs
	if vec.IsConstNull() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
				keyOffs[i]++
			}
		} else {
			for i := 0; i < n; i++ {
				itr.zValues[i] = 0
			}
		}
		return
	}

	values := vector.MustFixedColNoTypeCheck[float32](vec)
	scale := vec.GetType().Scale
	if vec.IsConst() {
		var bits uint32
		if scale > 0 {
			bits = keycodec.NewFloat32Codec(scale).CanonicalBits(values[0])
		} else {
			bits = keycodec.CanonicalFloat32Bits(values[0])
		}
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) = bits
			}
			uint32AddScalar(1+uint32(types.T_float32.TypeLen()), keyOffs[:n], keyOffs[:n])
		} else {
			for i := 0; i < n; i++ {
				*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = bits
			}
			uint32AddScalar(uint32(types.T_float32.TypeLen()), keyOffs[:n], keyOffs[:n])
		}
		return
	}
	if scale <= 0 {
		fillUnscaledFloat32Keys(itr, vec, values, start, n)
		return
	}
	codec := keycodec.NewFloat32Codec(scale)
	if !vec.GetNulls().Any() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) =
					codec.CanonicalBits(values[i+start])
			}
			uint32AddScalar(1+uint32(types.T_float32.TypeLen()), keyOffs[:n], keyOffs[:n])
		} else {
			for i := 0; i < n; i++ {
				*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) =
					codec.CanonicalBits(values[i+start])
			}
			uint32AddScalar(uint32(types.T_float32.TypeLen()), keyOffs[:n], keyOffs[:n])
		}
		return
	}

	nsp := vec.GetNulls()
	if itr.mp.hasNull {
		for i := 0; i < n; i++ {
			if nsp.Contains(uint64(i + start)) {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
				keyOffs[i]++
			} else {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) =
					codec.CanonicalBits(values[i+start])
				keyOffs[i] += 1 + uint32(types.T_float32.TypeLen())
			}
		}
	} else {
		for i := 0; i < n; i++ {
			if nsp.Contains(uint64(i + start)) {
				itr.zValues[i] = 0
				continue
			}
			*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) =
				codec.CanonicalBits(values[i+start])
			keyOffs[i] += uint32(types.T_float32.TypeLen())
		}
	}
}

func fillUnscaledFloat32Keys(
	itr *intHashMapIterator,
	vec *vector.Vector,
	values []float32,
	start, n int,
) {
	keys := itr.keys
	keyOffs := itr.keyOffs
	if !vec.GetNulls().Any() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) =
					keycodec.CanonicalFloat32Bits(values[i+start])
			}
			uint32AddScalar(1+uint32(types.T_float32.TypeLen()), keyOffs[:n], keyOffs[:n])
		} else {
			for i := 0; i < n; i++ {
				*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) =
					keycodec.CanonicalFloat32Bits(values[i+start])
			}
			uint32AddScalar(uint32(types.T_float32.TypeLen()), keyOffs[:n], keyOffs[:n])
		}
		return
	}

	nsp := vec.GetNulls()
	if itr.mp.hasNull {
		for i := 0; i < n; i++ {
			if nsp.Contains(uint64(i + start)) {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
				keyOffs[i]++
			} else {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) =
					keycodec.CanonicalFloat32Bits(values[i+start])
				keyOffs[i] += 1 + uint32(types.T_float32.TypeLen())
			}
		}
	} else {
		for i := 0; i < n; i++ {
			if nsp.Contains(uint64(i + start)) {
				itr.zValues[i] = 0
				continue
			}
			*(*uint32)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) =
				keycodec.CanonicalFloat32Bits(values[i+start])
			keyOffs[i] += uint32(types.T_float32.TypeLen())
		}
	}
}

func fillFloat64Keys(itr *intHashMapIterator, vec *vector.Vector, start, n int) {
	keys := itr.keys
	keyOffs := itr.keyOffs
	if vec.IsConstNull() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
				keyOffs[i]++
			}
		} else {
			for i := 0; i < n; i++ {
				itr.zValues[i] = 0
			}
		}
		return
	}

	values := vector.MustFixedColNoTypeCheck[float64](vec)
	if vec.IsConst() {
		bits := keycodec.CanonicalFloat64Bits(values[0])
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*uint64)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) = bits
			}
			uint32AddScalar(1+uint32(types.T_float64.TypeLen()), keyOffs[:n], keyOffs[:n])
		} else {
			for i := 0; i < n; i++ {
				*(*uint64)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = bits
			}
			uint32AddScalar(uint32(types.T_float64.TypeLen()), keyOffs[:n], keyOffs[:n])
		}
		return
	}

	if !vec.GetNulls().Any() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*uint64)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) =
					keycodec.CanonicalFloat64Bits(values[i+start])
			}
			uint32AddScalar(1+uint32(types.T_float64.TypeLen()), keyOffs[:n], keyOffs[:n])
		} else {
			for i := 0; i < n; i++ {
				*(*uint64)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) =
					keycodec.CanonicalFloat64Bits(values[i+start])
			}
			uint32AddScalar(uint32(types.T_float64.TypeLen()), keyOffs[:n], keyOffs[:n])
		}
		return
	}

	nsp := vec.GetNulls()
	if itr.mp.hasNull {
		for i := 0; i < n; i++ {
			if nsp.Contains(uint64(i + start)) {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
				keyOffs[i]++
			} else {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*uint64)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) =
					keycodec.CanonicalFloat64Bits(values[i+start])
				keyOffs[i] += 1 + uint32(types.T_float64.TypeLen())
			}
		}
	} else {
		for i := 0; i < n; i++ {
			if nsp.Contains(uint64(i + start)) {
				itr.zValues[i] = 0
				continue
			}
			*(*uint64)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) =
				keycodec.CanonicalFloat64Bits(values[i+start])
			keyOffs[i] += uint32(types.T_float64.TypeLen())
		}
	}
}

func fillKeys[T types.FixedSizeT](itr *intHashMapIterator, vec *vector.Vector, size uint32, start int, n int) {
	keys := itr.keys
	keyOffs := itr.keyOffs
	if vec.IsConstNull() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
				keyOffs[i]++
			}
		} else {
			for i := 0; i < n; i++ {
				itr.zValues[i] = 0
			}
		}
	} else if vec.IsConst() {
		ptr := vector.GetPtrAt[T](vec, 0)
		// The old code was too stupid and would lead to out-of-bounds writing
		if !itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*T)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = *ptr
			}
			uint32AddScalar(size, keyOffs[:n], keyOffs[:n])
		} else {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*T)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) = *ptr
			}
			uint32AddScalar(1+size, keyOffs[:n], keyOffs[:n])
		}
	} else if !vec.GetNulls().Any() {
		values := vector.MustFixedColNoTypeCheck[T](vec)[start : start+n]
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				*(*T)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) = values[i]
			}
			uint32AddScalar(1+size, keyOffs[:n], keyOffs[:n])
		} else {
			for i := 0; i < n; i++ {
				*(*T)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = values[i]
			}
			uint32AddScalar(size, keyOffs[:n], keyOffs[:n])
		}
	} else {
		nsp := vec.GetNulls()
		values := vector.MustFixedColNoTypeCheck[T](vec)[start : start+n]
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				if nsp.Contains(uint64(i + start)) {
					*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
					keyOffs[i]++
				} else {
					*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
					*(*T)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i]+1)) = values[i]
					keyOffs[i] += 1 + size
				}
			}
		} else {
			for i := 0; i < n; i++ {
				if nsp.Contains(uint64(i + start)) {
					itr.zValues[i] = 0
					continue
				}
				*(*T)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = values[i]
				keyOffs[i] += size
			}
		}
	}
}

func fillVarlenaKey(itr *intHashMapIterator, vec *vector.Vector, start int, n int) {
	keys := itr.keys
	keyOffs := itr.keyOffs
	vcol, _ := vector.MustVarlenaRawData(vec)
	isChar := vec.GetType().Oid == types.T_char
	if !vec.GetNulls().Any() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				v := vcol[i+start].ByteSlice()
				if isChar {
					v = keycodec.CanonicalCharValue(v)
				}
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				copy(unsafe.Slice((*byte)(unsafe.Pointer(&keys[i])), 8)[keyOffs[i]+1:], v)
				keyOffs[i] += uint32(len(v) + 1)
			}
		} else {
			for i := 0; i < n; i++ {
				v := vcol[i+start].ByteSlice()
				if isChar {
					v = keycodec.CanonicalCharValue(v)
				}
				copy(unsafe.Slice((*byte)(unsafe.Pointer(&keys[i])), 8)[keyOffs[i]:], v)
				keyOffs[i] += uint32(len(v))
			}
		}
	} else {
		nsp := vec.GetNulls()
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				if nsp.Contains(uint64(i + start)) {
					*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
					keyOffs[i]++
				} else {
					v := vcol[i+start].ByteSlice()
					if isChar {
						v = keycodec.CanonicalCharValue(v)
					}
					*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
					copy(unsafe.Slice((*byte)(unsafe.Pointer(&keys[i])), 8)[keyOffs[i]+1:], v)
					keyOffs[i] += uint32(len(v) + 1)
				}
			}
		} else {
			for i := 0; i < n; i++ {
				if nsp.Contains(uint64(i + start)) {
					itr.zValues[i] = 0
					continue
				}
				v := vcol[i+start].ByteSlice()
				if isChar {
					v = keycodec.CanonicalCharValue(v)
				}
				copy(unsafe.Slice((*byte)(unsafe.Pointer(&keys[i])), 8)[keyOffs[i]:], v)
				keyOffs[i] += uint32(len(v))
			}
		}
	}
}

func fillStrKey(itr *intHashMapIterator, vec *vector.Vector, start int, n int) {
	keys := itr.keys
	keyOffs := itr.keyOffs
	isChar := vec.GetType().Oid == types.T_char
	if vec.IsConstNull() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
				keyOffs[i]++
			}
		} else {
			for i := 0; i < n; i++ {
				itr.zValues[i] = 0
			}
		}
	} else if !vec.GetNulls().Any() {
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				v := vec.GetBytesAt(i + start)
				if isChar {
					v = keycodec.CanonicalCharValue(v)
				}
				*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
				copy(unsafe.Slice((*byte)(unsafe.Pointer(&keys[i])), 8)[keyOffs[i]+1:], v)
				keyOffs[i] += uint32(len(v) + 1)
			}
		} else {
			for i := 0; i < n; i++ {
				v := vec.GetBytesAt(i + start)
				if isChar {
					v = keycodec.CanonicalCharValue(v)
				}
				copy(unsafe.Slice((*byte)(unsafe.Pointer(&keys[i])), 8)[keyOffs[i]:], v)
				keyOffs[i] += uint32(len(v))
			}
		}
	} else {
		nsp := vec.GetNulls()
		if itr.mp.hasNull {
			for i := 0; i < n; i++ {
				v := vec.GetBytesAt(i + start)
				if nsp.Contains(uint64(i + start)) {
					*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 1
					keyOffs[i]++
				} else {
					if isChar {
						v = keycodec.CanonicalCharValue(v)
					}
					*(*int8)(unsafe.Add(unsafe.Pointer(&keys[i]), keyOffs[i])) = 0
					copy(unsafe.Slice((*byte)(unsafe.Pointer(&keys[i])), 8)[keyOffs[i]+1:], v)
					keyOffs[i] += uint32(len(v) + 1)
				}
			}
		} else {
			for i := 0; i < n; i++ {
				v := vec.GetBytesAt(i + start)
				if nsp.Contains(uint64(i + start)) {
					itr.zValues[i] = 0
					continue
				}
				if isChar {
					v = keycodec.CanonicalCharValue(v)
				}
				copy(unsafe.Slice((*byte)(unsafe.Pointer(&keys[i])), 8)[keyOffs[i]:], v)
				keyOffs[i] += uint32(len(v))
			}
		}
	}
}

func uint32AddScalar(x uint32, ys, rs []uint32) []uint32 {
	for i, y := range ys {
		rs[i] = x + y
	}
	return rs
}

func (m *IntHashMap) MarshalBinary() ([]byte, error) {
	var buf bytes.Buffer
	if _, err := m.WriteTo(&buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (m *IntHashMap) UnmarshalBinary(data []byte, mp *mpool.MPool) error {
	r := bytes.NewReader(data)
	_, err := m.UnmarshalFrom(r, mp)
	return err
}

func (m *IntHashMap) WriteTo(w io.Writer) (int64, error) {
	var n int64
	// The payload format is the hash table's.
	if err := m.leaveDirectIndex(0); err != nil {
		return 0, err
	}

	// Historical payloads used 0/1 for hasNull. Bit one extends that byte with
	// the join-only NaN admission contract while keeping old payloads readable.
	flags := byte(0)
	if m.hasNull {
		flags |= 1
	}
	if m.rejectNaN {
		flags |= 2
	}
	if _, err := w.Write([]byte{flags}); err != nil {
		return 0, err
	}
	n++

	// Serialize rows (8 bytes)
	rowsBytes := types.EncodeUint64(&m.rows)
	wn, err := w.Write(rowsBytes)
	if err != nil {
		return 0, err
	}
	n += int64(wn)

	// Serialize the underlying Int64HashMap
	subn, err := m.hashMap.WriteTo(w)
	if err != nil {
		return 0, err
	}
	n += subn

	return n, nil
}

func (m *IntHashMap) UnmarshalFrom(r io.Reader, mp *mpool.MPool) (int64, error) {
	var n int64

	// Deserialize key-domain flags.
	b := make([]byte, 1)
	rn, err := io.ReadFull(r, b)
	if err != nil {
		return 0, err
	}
	n += int64(rn)
	if b[0]&^byte(3) != 0 {
		return 0, mpool.ErrAllocationAccountInvalid
	}
	m.hasNull = b[0]&1 != 0
	m.rejectNaN = b[0]&2 != 0

	// Deserialize rows
	rowsData := make([]byte, 8)
	if rn, err = io.ReadFull(r, rowsData); err != nil {
		return 0, err
	}
	n += int64(rn)
	m.rows = types.DecodeUint64(rowsData)

	// Deserialize the underlying Int64HashMap
	if m.direct != nil {
		m.direct.Free()
		m.direct = nil
	}
	m.hashMap = &hashtable.Int64HashMap{}
	subn, err := m.hashMap.UnmarshalFrom(r, mp)
	if err != nil {
		return 0, err
	}
	n += subn

	return n, nil
}

func (m *IntHashMap) FillGroupHashes(dst []uint64) []uint64 {
	if m.direct != nil {
		return m.direct.FillGroupHashes(dst)
	}
	return m.hashMap.FillGroupHashes(dst)
}
