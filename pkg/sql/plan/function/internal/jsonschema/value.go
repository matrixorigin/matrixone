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

package jsonschema

import (
	"bytes"
	"context"
	"math"
	"math/bits"
	"reflect"
	"sort"
)

// Kind identifies the JSON Schema Draft 4 value category.
type Kind uint8

const (
	KindNull Kind = iota
	KindBool
	KindInt64
	KindUint64
	KindFloat64
	KindString
	KindArray
	KindObject
)

// Value is a read-only view of a JSON value.
//
// Implementations MUST guarantee:
//   - ObjectKey(i) returns keys in strictly ascending lexicographical byte order.
//   - ObjectLookup(key) distinguishes a missing key (found=false) from JSON null
//     (KindNull, found=true).
//   - Any []byte slices returned by StringBytes or ObjectKey are borrowed only
//     for the duration of the current call; Compile must copy everything it keeps.
type Value interface {
	Kind() Kind
	Bool() bool
	Int64() int64
	Uint64() uint64
	Float64() float64
	// StringScratchBytes bounds the transient allocation made by StringBytes.
	// Borrowed UTF-8 needs no reservation.
	StringScratchBytes() int
	StringBytes() ([]byte, error)
	ArrayLen() int
	ArrayElem(i int) (Value, error)
	ObjectLen() int
	ObjectKey(i int) []byte
	ObjectVal(i int) (Value, error)
	ObjectLookup(key []byte) (Value, bool, error)
	ByteSize() int
}

type sentinelError string

func (e sentinelError) Error() string {
	return string(e)
}

const (
	errCompileBudgetExceeded    sentinelError = "JSON Schema compiled size exceeds budget"
	errValidationBudgetExceeded sentinelError = "JSON Schema validation work exceeds budget"
	errAuxMemoryBudgetExceeded  sentinelError = "JSON Schema validation auxiliary memory exceeds budget"
)

// ownedMember is a single self-owned key/value pair inside ownedValue.
type ownedMember struct {
	key []byte
	val *ownedValue
}

// ownedValue is an immutable, self-owned copy of a JSON value used inside
// CompiledSchema (for enum sets) so cached schemas never alias batch vectors.
type ownedValue struct {
	kind  Kind
	b     bool
	i     int64
	u     uint64
	f     float64
	str   []byte
	elems []*ownedValue
	props []ownedMember // strictly sorted by key
	size  int
}

func (v *ownedValue) Kind() Kind                     { return v.kind }
func (v *ownedValue) Bool() bool                     { return v.b }
func (v *ownedValue) Int64() int64                   { return v.i }
func (v *ownedValue) Uint64() uint64                 { return v.u }
func (v *ownedValue) Float64() float64               { return v.f }
func (v *ownedValue) StringScratchBytes() int        { return 0 }
func (v *ownedValue) StringBytes() ([]byte, error)   { return v.str, nil }
func (v *ownedValue) ArrayLen() int                  { return len(v.elems) }
func (v *ownedValue) ArrayElem(i int) (Value, error) { return v.elems[i], nil }
func (v *ownedValue) ObjectLen() int                 { return len(v.props) }
func (v *ownedValue) ObjectKey(i int) []byte         { return v.props[i].key }
func (v *ownedValue) ObjectVal(i int) (Value, error) { return v.props[i].val, nil }
func (v *ownedValue) ByteSize() int                  { return v.size }

func (v *ownedValue) ObjectLookup(key []byte) (Value, bool, error) {
	idx := sort.Search(len(v.props), func(i int) bool {
		return bytes.Compare(v.props[i].key, key) >= 0
	})
	if idx < len(v.props) && bytes.Equal(v.props[idx].key, key) {
		return v.props[idx].val, true, nil
	}
	return nil, false, nil
}

var ownedValueBaseBytes = (int(reflect.TypeFor[ownedValue]().Size()) + 31) &^ 31

const ownedMemberBaseBytes = 40

func cloneToOwned(ctx context.Context, v Value, depth int, budget *compileBudget) (*ownedValue, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if depth > MaxNestingDepth && isContainerKind(v.Kind()) {
		return nil, errDepthExceeded
	}
	if err := budget.chargeBytes(ownedValueBaseBytes); err != nil {
		return nil, err
	}
	out := &ownedValue{kind: v.Kind(), size: ownedValueBaseBytes}
	switch v.Kind() {
	case KindNull:
		return out, nil
	case KindBool:
		out.b = v.Bool()
		return out, nil
	case KindInt64:
		out.i = v.Int64()
		return out, nil
	case KindUint64:
		out.u = v.Uint64()
		return out, nil
	case KindFloat64:
		out.f = v.Float64()
		return out, nil
	case KindString:
		src, err := budget.stringBytes(v)
		if err != nil {
			return nil, err
		}
		if err := budget.chargeBytes(len(src)); err != nil {
			return nil, err
		}
		out.str = append([]byte(nil), src...)
		out.size += len(src)
		return out, nil
	case KindArray:
		n := v.ArrayLen()
		sliceBytes := n * 8
		if err := budget.chargeBytes(sliceBytes); err != nil {
			return nil, err
		}
		out.elems = make([]*ownedValue, n)
		out.size += sliceBytes
		for i := 0; i < n; i++ {
			if i&63 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			elem, err := v.ArrayElem(i)
			if err != nil {
				return nil, err
			}
			cloned, err := cloneToOwned(ctx, elem, depth+1, budget)
			if err != nil {
				return nil, err
			}
			out.elems[i] = cloned
			out.size += cloned.size
		}
		return out, nil
	case KindObject:
		n := v.ObjectLen()
		sliceBytes := n * ownedMemberBaseBytes
		if err := budget.chargeBytes(sliceBytes); err != nil {
			return nil, err
		}
		out.props = make([]ownedMember, n)
		out.size += sliceBytes
		for i := 0; i < n; i++ {
			if i&63 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			k := v.ObjectKey(i)
			if err := budget.chargeBytes(len(k)); err != nil {
				return nil, err
			}
			val, err := v.ObjectVal(i)
			if err != nil {
				return nil, err
			}
			cloned, err := cloneToOwned(ctx, val, depth+1, budget)
			if err != nil {
				return nil, err
			}
			out.props[i] = ownedMember{
				key: append([]byte(nil), k...),
				val: cloned,
			}
			out.size += len(k) + cloned.size
		}
		return out, nil
	default:
		return out, nil
	}
}

// numberVal holds an immutable numeric parameter extracted at schema compile time.
type numberVal struct {
	kind Kind // KindInt64, KindUint64, or KindFloat64
	i    int64
	u    uint64
	f    float64
}

func numberFromValue(v Value) (numberVal, bool) {
	switch v.Kind() {
	case KindInt64:
		return numberVal{kind: KindInt64, i: v.Int64()}, true
	case KindUint64:
		return numberVal{kind: KindUint64, u: v.Uint64()}, true
	case KindFloat64:
		return numberVal{kind: KindFloat64, f: v.Float64()}, true
	default:
		return numberVal{}, false
	}
}

func (n numberVal) asFloat64() float64 {
	switch n.kind {
	case KindInt64:
		return float64(n.i)
	case KindUint64:
		return float64(n.u)
	default:
		return n.f
	}
}

func (n numberVal) isPositive() bool {
	switch n.kind {
	case KindInt64:
		return n.i > 0
	case KindUint64:
		return n.u > 0
	case KindFloat64:
		return n.f > 0 && !math.IsNaN(n.f) && !math.IsInf(n.f, 0)
	default:
		return false
	}
}

// compareBound compares doc against a compiled numeric bound following
// MySQL 8.0.45 RapidJSON semantics: exact signed/unsigned when both are
// integers; double comparison when either side is KindFloat64.
func compareBound(doc, bound numberVal) int {
	if doc.kind == KindFloat64 || bound.kind == KindFloat64 {
		a, b := doc.asFloat64(), bound.asFloat64()
		switch {
		case a < b:
			return -1
		case a > b:
			return 1
		default:
			return 0
		}
	}
	return compareIntegers(doc, bound)
}

func compareIntegers(a, b numberVal) int {
	switch {
	case a.kind == KindInt64 && b.kind == KindInt64:
		if a.i < b.i {
			return -1
		}
		if a.i > b.i {
			return 1
		}
		return 0
	case a.kind == KindUint64 && b.kind == KindUint64:
		if a.u < b.u {
			return -1
		}
		if a.u > b.u {
			return 1
		}
		return 0
	case a.kind == KindInt64 && b.kind == KindUint64:
		if a.i < 0 {
			return -1
		}
		au := uint64(a.i)
		if au < b.u {
			return -1
		}
		if au > b.u {
			return 1
		}
		return 0
	default: // a Uint64, b Int64
		if b.i < 0 {
			return 1
		}
		bu := uint64(b.i)
		if a.u < bu {
			return -1
		}
		if a.u > bu {
			return 1
		}
		return 0
	}
}

// isMultipleOf implements MySQL 8.0.45 RapidJSON multipleOf semantics:
// exact unsigned modulo for integer pairs, and RapidJSON CheckDoubleMultipleOf
// (schema.h:1642-1655) when either operand is KindFloat64.
func isMultipleOf(doc, div numberVal) bool {
	if doc.kind != KindFloat64 && div.kind != KindFloat64 {
		var divU uint64
		if div.kind == KindInt64 {
			if div.i <= 0 {
				return true
			}
			divU = uint64(div.i)
		} else {
			if div.u == 0 {
				return true
			}
			divU = div.u
		}
		var docMag uint64
		if doc.kind == KindInt64 {
			if doc.i < 0 {
				// Two's complement negation avoids overflow on math.MinInt64.
				docMag = uint64(0) - uint64(doc.i)
			} else {
				docMag = uint64(doc.i)
			}
		} else {
			docMag = doc.u
		}
		return docMag%divU == 0
	}

	q := math.Abs(doc.asFloat64()) / math.Abs(div.asFloat64())
	if math.IsInf(q, 0) || math.IsNaN(q) {
		return false
	}
	rounded := math.Floor(q + 0.5)
	diff := math.Abs(rounded - q)
	// 0x1p-52 is IEEE 754 DBL_EPSILON; 0x1p-1022 is C DBL_MIN (smallest normal positive float64).
	return diff <= (q+rounded)*0x1p-52 || diff < 0x1p-1022
}

const (
	numTagNegInt  byte = 1
	numTagPosInt  byte = 2
	numTagFloat   byte = 3
	numTagNegZero byte = 4

	minInt64Float    = -9223372036854775808.0
	uint64LimitFloat = 18446744073709551616.0
)

// canonicalNumberKey maps any JSON number into an equivalence key aligned with
// MySQL 8.0.45 RapidJSON:
//   - exact 64-bit signed/unsigned integers retain full precision;
//   - finite float64 values that represent an exact integer in [-2^63, 2^64) map
//     to the same key as that integer (e.g., 1.0 == 1, 2^55.0 == 2^55);
//   - DOUBLE(-0.0) maps to numTagNegZero, distinct from 0 and 0.0 (verified on
//     MySQL 8.0.45 Phase 0).
func canonicalNumberKey(v Value) (byte, uint64) {
	switch v.Kind() {
	case KindInt64:
		i := v.Int64()
		if i < 0 {
			return numTagNegInt, uint64(i)
		}
		return numTagPosInt, uint64(i)
	case KindUint64:
		return numTagPosInt, v.Uint64()
	case KindFloat64:
		f := v.Float64()
		if f == 0 {
			if math.Signbit(f) {
				return numTagNegZero, 0
			}
			return numTagPosInt, 0
		}
		if f < 0 && f >= minInt64Float && math.Trunc(f) == f {
			return numTagNegInt, uint64(int64(f))
		}
		if f > 0 && f < uint64LimitFloat && math.Trunc(f) == f {
			return numTagPosInt, uint64(f)
		}
		return numTagFloat, math.Float64bits(f)
	default:
		return 0, 0
	}
}

func isNumericKind(k Kind) bool {
	return k == KindInt64 || k == KindUint64 || k == KindFloat64
}

// mix64 is splitmix64 finalizer for avalanche mixing.
func mix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func hashBytes64(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return mix64(h ^ uint64(len(b)))
}

type workBudget struct {
	visitsLeft   int64
	equalityLeft int64
	auxBytesUsed int64
	auxBytesCap  int64
}

func (b *workBudget) chargeVisit(n int64) error {
	if b == nil {
		return nil
	}
	b.visitsLeft -= n
	if b.visitsLeft < 0 {
		return errValidationBudgetExceeded
	}
	return nil
}

func (b *workBudget) chargeEquality(n int64) error {
	if b == nil {
		return nil
	}
	b.equalityLeft -= n
	if b.equalityLeft < 0 {
		return errValidationBudgetExceeded
	}
	return nil
}

func (b *workBudget) chargeAuxBytes(n int64) error {
	if b == nil {
		return nil
	}
	b.auxBytesUsed += n
	if b.auxBytesUsed > b.auxBytesCap {
		return errAuxMemoryBudgetExceeded
	}
	return nil
}

func (b *workBudget) stringBytes(v Value) ([]byte, error) {
	if err := b.chargeAuxBytes(int64(v.StringScratchBytes())); err != nil {
		return nil, err
	}
	return v.StringBytes()
}

func hashValue(ctx context.Context, v Value, depth int, wb *workBudget) (uint64, error) {
	if err := wb.chargeEquality(1); err != nil {
		return 0, err
	}
	if depth > MaxNestingDepth && isContainerKind(v.Kind()) {
		return 0, errDepthExceeded
	}
	switch v.Kind() {
	case KindNull:
		return mix64(0x1111111111111111), nil
	case KindBool:
		if v.Bool() {
			return mix64(0x2222222222222222), nil
		}
		return mix64(0x3333333333333333), nil
	case KindInt64, KindUint64, KindFloat64:
		tag, payload := canonicalNumberKey(v)
		return mix64((uint64(tag) << 56) ^ mix64(payload)), nil
	case KindString:
		s, err := wb.stringBytes(v)
		if err != nil {
			return 0, err
		}
		return mix64(0x4444444444444444 ^ hashBytes64(s)), nil
	case KindArray:
		n := v.ArrayLen()
		h := mix64(0x5555555555555555 ^ uint64(n))
		for i := 0; i < n; i++ {
			if i&63 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			elem, err := v.ArrayElem(i)
			if err != nil {
				return 0, err
			}
			eh, err := hashValue(ctx, elem, depth+1, wb)
			if err != nil {
				return 0, err
			}
			h = mix64(bits.RotateLeft64(h, 13) ^ eh ^ uint64(i))
		}
		return h, nil
	case KindObject:
		n := v.ObjectLen()
		var sum uint64
		for i := 0; i < n; i++ {
			if i&63 == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			kh := hashBytes64(v.ObjectKey(i))
			val, err := v.ObjectVal(i)
			if err != nil {
				return 0, err
			}
			vh, err := hashValue(ctx, val, depth+1, wb)
			if err != nil {
				return 0, err
			}
			// Asymmetric additive combination avoids XOR self-cancellation.
			sum += mix64(kh ^ bits.RotateLeft64(vh, 17))
		}
		return mix64(0x6666666666666666 ^ uint64(n) ^ sum), nil
	default:
		return 0, nil
	}
}

func valuesEqual(ctx context.Context, a, b Value, depth int, wb *workBudget) (bool, error) {
	if err := wb.chargeEquality(1); err != nil {
		return false, err
	}
	if depth > MaxNestingDepth && (isContainerKind(a.Kind()) || isContainerKind(b.Kind())) {
		return false, errDepthExceeded
	}
	ka, kb := a.Kind(), b.Kind()
	if isNumericKind(ka) && isNumericKind(kb) {
		ta, pa := canonicalNumberKey(a)
		tb, pb := canonicalNumberKey(b)
		return ta == tb && pa == pb, nil
	}
	if ka != kb {
		return false, nil
	}
	switch ka {
	case KindNull:
		return true, nil
	case KindBool:
		return a.Bool() == b.Bool(), nil
	case KindString:
		sa, err := wb.stringBytes(a)
		if err != nil {
			return false, err
		}
		sb, err := wb.stringBytes(b)
		if err != nil {
			return false, err
		}
		return bytes.Equal(sa, sb), nil
	case KindArray:
		n := a.ArrayLen()
		if n != b.ArrayLen() {
			return false, nil
		}
		for i := 0; i < n; i++ {
			if i&63 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			ea, err := a.ArrayElem(i)
			if err != nil {
				return false, err
			}
			eb, err := b.ArrayElem(i)
			if err != nil {
				return false, err
			}
			eq, err := valuesEqual(ctx, ea, eb, depth+1, wb)
			if err != nil || !eq {
				return false, err
			}
		}
		return true, nil
	case KindObject:
		n := a.ObjectLen()
		if n != b.ObjectLen() {
			return false, nil
		}
		// Both Value implementations guarantee strictly ascending object keys.
		for i := 0; i < n; i++ {
			if i&63 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			if !bytes.Equal(a.ObjectKey(i), b.ObjectKey(i)) {
				return false, nil
			}
			va, err := a.ObjectVal(i)
			if err != nil {
				return false, err
			}
			vb, err := b.ObjectVal(i)
			if err != nil {
				return false, err
			}
			eq, err := valuesEqual(ctx, va, vb, depth+1, wb)
			if err != nil || !eq {
				return false, err
			}
		}
		return true, nil
	default:
		return false, nil
	}
}
