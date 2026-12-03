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

package docfilter

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"math"
	"reflect"
	"slices"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// exactKeys retains one globally sorted, chunked directory of key addresses,
// or of raw bits for serialized float row identities. Two-level binary search
// probes one complete exact set without creating a whole-build vector.
type exactKeys struct {
	keys             *keycodec.KeyPayload
	views            []vector.Vector
	rows             [][]uint64
	typ              types.Type
	serialFloatProbe types.T
	prefixedVarchar  bool
	refs             refs.Count
	release          func()
}

func (f *exactKeys) value(address uint64) []byte {
	return f.views[address/keycodec.KeyChunkRows].GetRawBytesAt(int(address % keycodec.KeyChunkRows))
}

// Put a byte-ordered prefix in the unused high half of a chunk address. Zero
// padding preserves order when prefixes differ; equal prefixes (including a
// short key and its NUL extension) still require the full byte comparison.
func varcharPrefix(value []byte) uint32 {
	if len(value) >= 4 {
		return binary.BigEndian.Uint32(value)
	}
	var prefix [4]byte
	copy(prefix[:], value)
	return binary.BigEndian.Uint32(prefix[:])
}

func (f *exactKeys) varcharValue(entry uint64) []byte {
	address := uint32(entry)
	return f.views[address/keycodec.KeyChunkRows].GetBytesAt(int(address % keycodec.KeyChunkRows))
}

func (f *exactKeys) compare(left, right []byte) int {
	if f.typ.Oid.IsMySQLString() {
		return types.CompareStringValues(f.typ, left, right)
	}
	if f.typ.Oid == types.T_float32 {
		codec := keycodec.NewFloat32Codec(f.typ.Scale)
		return cmp.Compare(codec.CanonicalBits(types.DecodeFixed[float32](left)), codec.CanonicalBits(types.DecodeFixed[float32](right)))
	}
	if f.typ.Oid == types.T_float64 {
		return cmp.Compare(keycodec.CanonicalFloat64Bits(types.DecodeFixed[float64](left)), keycodec.CanonicalFloat64Bits(types.DecodeFixed[float64](right)))
	}
	return bytes.Compare(left, right)
}

func (f *exactKeys) notJoinable(value []byte) bool {
	return f.typ.Oid == types.T_float32 && math.IsNaN(float64(types.DecodeFixed[float32](value))) || f.typ.Oid == types.T_float64 && math.IsNaN(types.DecodeFixed[float64](value))
}

// NewExactKeys creates a host-reader filter for non-integer primary keys.
// Native integer consumers use NewForCKeys/BuildKeysWithMemoryAdmission instead.
// The payload must remain owned by the caller throughout construction.
func NewExactKeys(ctx context.Context, keys *keycodec.KeyPayload, typ types.Type, admission MemoryAdmission) (MembershipFilter, error) {
	// typeswitch:partial exact scalar runtime filters support float32/64, not the low-precision float family.
	if keys == nil || !types.MembershipKeyTypeCompatible(keys.Type().Oid, typ.Oid) || (!keycodec.SupportsExactRawRuntimeFilter(typ.Oid) && typ.Oid != types.T_float32 && typ.Oid != types.T_float64) {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: unsupported exact key domain")
	}
	return newExactKeys(ctx, keys, typ, 0, admission)
}

// NewExactSerialFloatKeys probes fixed-width float keys against a payload of
// SERIAL(float) results. Unlike SQL float equality, this domain distinguishes
// signed zero and NaN payloads. IVF uses it to filter stored row identities.
func NewExactSerialFloatKeys(ctx context.Context, keys *keycodec.KeyPayload, probeType types.T, admission MemoryAdmission) (MembershipFilter, error) {
	if keys == nil || keys.Type().Oid != types.T_varchar || keys.Type().Charset != types.CharsetBinary ||
		(probeType != types.T_float32 && probeType != types.T_float64) { // typeswitch:partial the raw-bit codec below only decodes FLOAT and DOUBLE keys.
		return nil, moerr.NewInvalidInputNoCtx("docfilter: invalid serialized float key domain")
	}
	return newExactKeys(ctx, keys, keys.Type(), probeType, admission)
}

func newExactKeys(ctx context.Context, keys *keycodec.KeyPayload, typ types.Type, serialFloatProbe types.T, admission MemoryAdmission) (MembershipFilter, error) {
	n, parts := keys.Rows(), uint64(keys.ChunkCount())
	rowParts := (n + 8191) / 8192
	// Include Go allocation rounding and both descriptor directories. Scratch
	// has its own lease and is released after the bounded-run merge completes.
	finalBytes := n*8 + parts*uint64(reflect.TypeFor[vector.Vector]().Size()) + rowParts*40 + 512
	scratchBytes := n*8 + parts*64 + 512
	if finalBytes > math.MaxInt64 || scratchBytes > math.MaxInt64 {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: exact key size overflow")
	}
	release, err := acquireMemory(admission, int64(finalBytes))
	if err != nil {
		return nil, err
	}
	f := &exactKeys{keys: keys, typ: typ, serialFloatProbe: serialFloatProbe, release: release}
	if !keys.Retain() {
		if release != nil {
			release()
		}
		return nil, moerr.NewInvalidStateNoCtx("docfilter: exact keys were released")
	}
	f.refs.Store(1)
	complete := false
	defer func() {
		if !complete {
			f.Free()
		}
	}()
	scratchRelease, err := acquireMemory(admission, int64(scratchBytes))
	if err != nil {
		return nil, err
	}
	if scratchRelease != nil {
		defer scratchRelease()
	}
	f.views = make([]vector.Vector, keys.ChunkCount())
	runs := make([][]uint64, len(f.views))
	compareRows := func(a, b uint64) int { return f.compare(f.value(a), f.value(b)) }
	// Guard by chunk count, not live rows: a payload may have short chunks.
	f.prefixedVarchar = serialFloatProbe == 0 && typ.Oid == types.T_varchar &&
		!types.IsUnicodeCollation(typ.Charset) && parts <= (1<<32)/keycodec.KeyChunkRows
	if f.prefixedVarchar {
		compareRows = func(a, b uint64) int {
			if x, y := a>>32, b>>32; x != y {
				return cmp.Compare(x, y)
			}
			return bytes.Compare(f.varcharValue(a), f.varcharValue(b))
		}
	}
	var packedWidth int
	var packedTag byte
	if serialFloatProbe != 0 {
		// Determine the exact single-field layout from the existing serializer.
		// A different tuple shape must not look like a valid membership set.
		var buf [9]byte
		p := types.NewPackerWithFixedBuffer(buf[:])
		if serialFloatProbe == types.T_float32 {
			p.EncodeFloat32(0)
		} else {
			p.EncodeFloat64(0)
		}
		packedWidth, packedTag = len(p.GetBuf()), p.GetBuf()[0]
		compareRows = cmp.Compare[uint64]
	}
	part := 0
	err = keys.VisitEncoded(ctx, func(data []byte) error {
		v := &f.views[part]
		if err := v.UnmarshalBinaryTrusted(data); err != nil {
			return err
		}
		run := make([]uint64, 0, v.Length())
		for row := 0; row < v.Length(); row++ {
			if v.IsNull(uint64(row)) {
				continue
			}
			value := v.GetRawBytesAt(row)
			if serialFloatProbe != 0 {
				// Decode once on build, instead of allocating or comparing in the
				// packed domain for every persisted/in-memory candidate probe.
				if len(value) != packedWidth || value[0] != packedTag {
					return moerr.NewInvalidInputNoCtx("docfilter: malformed serialized float key")
				}
				x, _, err := types.UnpackNthElement(value, 0)
				if err != nil {
					return err
				}
				if serialFloatProbe == types.T_float32 {
					run = append(run, uint64(math.Float32bits(x.(float32))))
				} else {
					run = append(run, math.Float64bits(x.(float64)))
				}
			} else if !f.notJoinable(value) {
				address := uint64(part)*keycodec.KeyChunkRows + uint64(row)
				if f.prefixedVarchar {
					address |= uint64(varcharPrefix(value)) << 32
				}
				run = append(run, address)
			}
		}
		slices.SortFunc(run, compareRows)
		runs[part] = run
		part++
		return nil
	})
	if err != nil {
		return nil, err
	}
	positions := make([]int, len(runs))
	heap := make([]int, 0, len(runs))
	less := func(a, b int) bool {
		return compareRows(runs[a][positions[a]], runs[b][positions[b]]) < 0
	}
	down := func(root int) {
		for {
			child := root*2 + 1
			if child >= len(heap) {
				return
			}
			if child+1 < len(heap) && less(heap[child+1], heap[child]) {
				child++
			}
			if !less(heap[child], heap[root]) {
				return
			}
			heap[root], heap[child] = heap[child], heap[root]
			root = child
		}
	}
	for i, run := range runs {
		if len(run) != 0 {
			heap = append(heap, i)
		}
	}
	for i := len(heap)/2 - 1; i >= 0; i-- {
		down(i)
	}
	f.rows = make([][]uint64, 0, int(rowParts))
	var tail []uint64
	for len(heap) != 0 {
		if len(tail) == cap(tail) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			tail = make([]uint64, 0, int(min(n, 8192)))
			f.rows = append(f.rows, tail)
		}
		i := heap[0]
		tail = append(tail, runs[i][positions[i]])
		f.rows[len(f.rows)-1] = tail
		n--
		positions[i]++
		if positions[i] == len(runs[i]) {
			runs[i] = nil
			heap[0] = heap[len(heap)-1]
			heap = heap[:len(heap)-1]
		}
		if len(heap) != 0 {
			down(0)
		}
	}
	complete = true
	return f, nil
}

func (f *exactKeys) Test(value []byte) bool {
	if !f.Valid() || f.notJoinable(value) {
		return false
	}
	if f.prefixedVarchar {
		return f.testPrefixedVarchar(value)
	}
	if f.serialFloatProbe != 0 {
		var bits uint64
		// typeswitch:partial NewExactSerialFloatKeys admits only 4-byte FLOAT and 8-byte DOUBLE keys.
		switch f.serialFloatProbe {
		case types.T_float32:
			if len(value) != 4 {
				return false
			}
			bits = uint64(types.DecodeFixed[uint32](value))
		case types.T_float64:
			if len(value) != 8 {
				return false
			}
			bits = types.DecodeFixed[uint64](value)
		}
		i := sort.Search(len(f.rows), func(i int) bool { row := f.rows[i]; return row[len(row)-1] >= bits })
		if i == len(f.rows) {
			return false
		}
		_, found := slices.BinarySearch(f.rows[i], bits)
		return found
	}
	i := sort.Search(len(f.rows), func(i int) bool { row := f.rows[i]; return f.compare(f.value(row[len(row)-1]), value) >= 0 })
	if i == len(f.rows) {
		return false
	}
	rows := f.rows[i]
	j := sort.Search(len(rows), func(j int) bool { return f.compare(f.value(rows[j]), value) >= 0 })
	return j < len(rows) && f.compare(f.value(rows[j]), value) == 0
}

func (f *exactKeys) testPrefixedVarchar(value []byte) bool {
	prefix := varcharPrefix(value)
	compare := func(entry uint64, key []byte) int {
		if p := uint32(entry >> 32); p != prefix {
			return cmp.Compare(p, prefix)
		}
		return bytes.Compare(f.varcharValue(entry), key)
	}
	i := sort.Search(len(f.rows), func(i int) bool {
		row := f.rows[i]
		return compare(row[len(row)-1], value) >= 0
	})
	if i == len(f.rows) {
		return false
	}
	_, found := slices.BinarySearchFunc(f.rows[i], value, compare)
	return found
}

func (f *exactKeys) TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	result := make([]uint8, v.Length())
	for row := 0; row < v.Length(); row++ {
		null := v.IsNull(uint64(row))
		found := !null && f.Test(v.GetRawBytesAt(row))
		if found {
			result[row] = 1
		}
		if cb != nil {
			cb(found, null, row)
		}
	}
	return result
}

func (f *exactKeys) Valid() bool { return f != nil && f.refs.Load() > 0 }
func (f *exactKeys) Exact() bool { return true }
func (f *exactKeys) Share() MembershipFilter {
	if !f.refs.TryRetain() {
		return nil
	}
	return f
}
func (f *exactKeys) Free() {
	if f == nil || !f.refs.TryRelease() {
		return
	}
	for i := range f.views {
		f.views[i].Free(nil)
	}
	f.views = nil
	f.rows = nil
	f.keys.Release()
	f.keys = nil
	if f.release != nil {
		f.release()
		f.release = nil
	}
}
