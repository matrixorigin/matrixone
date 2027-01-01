// Copyright 2022 Matrix Origin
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

package function

import (
	"bytes"
	"encoding/binary"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"golang.org/x/exp/constraints"
)

type TGenericOfIn interface {
	constraints.Integer | constraints.Float | bool | types.Uuid |
		types.Time | types.Timestamp | types.Date | types.Datetime | types.Decimal64 | types.Decimal128 | types.Decimal256 | types.MoYear |
		types.RuneT
}

type opOperatorFixedIn[T TGenericOfIn] struct {
	ready        bool
	hasNull      bool
	shortDecimal bool
	mp           map[T]bool
}

type opOperatorStrIn struct {
	ready    bool
	hasNull  bool
	padSpace bool
	// short marks a list that may fit a shortStringSet. The first large batch
	// builds the set from the owned keys of mp, or clears the mark.
	short       bool
	mp          map[string]bool
	set         *shortStringSet
	containsKey func([]byte) bool
}

func newOpOperatorFixedIn[T TGenericOfIn]() *opOperatorFixedIn[T] {
	op := new(opOperatorFixedIn[T])
	op.ready = false
	return op
}

func newOpOperatorStrIn() *opOperatorStrIn {
	op := new(opOperatorStrIn)
	op.ready = false
	return op
}

func (op *opOperatorFixedIn[T]) init(tuple *vector.Vector) {
	op.ready = true
	op.hasNull = false

	if tuple.IsConstNull() {
		op.hasNull = true
		op.mp = make(map[T]bool)
		return
	}
	p := vector.GenerateFunctionFixedTypeParameter[T](tuple)

	if tuple.IsConst() {
		v, null := p.GetValue(0)
		if null {
			op.hasNull = true
			op.mp = make(map[T]bool)
			return
		}
		op.mp = make(map[T]bool, 1)
		op.mp[v] = true
		return
	}

	op.mp = make(map[T]bool, tuple.Length())
	for i := uint64(0); i < uint64(tuple.Length()); i++ {
		v, null := p.GetValue(i)
		if null {
			op.hasNull = true
			continue
		}
		op.mp[v] = true
	}
	// Check the original size, not just the number of distinct keys. A
	// duplicate-heavy input can leave a large, sparsely populated map.
	op.shortDecimal = tuple.GetType().Oid.IsDecimal() && !op.hasNull && tuple.Length() <= maxLinearDecimalIn
}

func (op *opOperatorStrIn) init(left, tuple *vector.Vector) {
	op.ready = true
	op.hasNull = false
	op.short, op.set, op.mp = false, nil, nil
	typ := *tuple.GetType()
	// The left operand is the resolved comparison domain for an IN
	// expression. A prepared/literal list can arrive with the transport
	// charset, so deriving the key type from the list alone silently drops a
	// native Unicode collation. Keep a Unicode type from either side and prefer
	// the left operand when both sides already agree on the domain.
	if left != nil && (types.IsUnicodeCollation(left.GetType().Charset) ||
		!types.IsUnicodeCollation(typ.Charset)) {
		typ = *left.GetType()
	}
	op.padSpace = typ.Oid == types.T_char || tuple.GetType().Oid == types.T_char
	if tuple.IsConstNull() {
		op.hasNull = true
		op.containsKey = func([]byte) bool { return false }
		return
	}
	n := tuple.Length()
	if tuple.IsConst() {
		n = 1
	}
	insert, contains, keys := bindInKeys(typ, op.padSpace, n)
	op.containsKey = contains
	op.mp = keys
	p := vector.GenerateFunctionStrParameter(tuple)
	for i := uint64(0); i < uint64(n); i++ {
		v, null := p.GetStrValue(i)
		if null {
			op.hasNull = true
			continue
		}
		insert(v)
	}
	// Check the original size, not just the number of distinct keys, as for
	// decimals: a duplicate-heavy list can leave a large, sparse map.
	// The set compares bytes, which is not how vector elements compare.
	op.short = !op.hasNull && !tuple.IsConst() && tuple.Length() <= maxShortStringIn &&
		!types.IsUnicodeCollation(typ.Charset) && !typ.Oid.IsArray()
}

func bindInKeys(typ types.Type, padSpace bool, n int) (insert func([]byte), contains func([]byte) bool, keys map[string]bool) {
	// A pair of alternatives is common after OR-to-IN. Compare short lists
	// directly, avoiding a canonical copy and a map lookup for every row.
	if n <= 2 {
		// typeswitch:partial Other vector types use the bound codec below.
		switch typ.Oid {
		case types.T_array_float32:
			insert, contains = bindShortVectorIn[float32](4)
			return insert, contains, nil
		case types.T_array_float64:
			insert, contains = bindShortVectorIn[float64](8)
			return insert, contains, nil
		}
	}
	keys = make(map[string]bool)
	if typ.Oid.IsArray() {
		appendKey := keycodec.BindCanonicalValue(typ).Append
		var scratch []byte
		keyBytes := func(v []byte) []byte {
			scratch = appendKey(scratch[:0], v)
			return scratch
		}
		// Only list values need the extra check. A skipped NaN is a miss,
		// not a SQL NULL. Insertions own their keys and probes borrow scratch.
		selfEqual := BindVectorSelfEqual(typ)
		insert = func(v []byte) {
			if selfEqual(v) {
				keys[string(keyBytes(v))] = true
			}
		}
		return insert, func(v []byte) bool { return keys[string(keyBytes(v))] }, keys
	}
	keyBytes := bindStringInKey(typ.Charset, padSpace)
	return func(v []byte) { keys[string(keyBytes(v))] = true },
		func(v []byte) bool { return keys[string(keyBytes(v))] },
		keys
}

func bindShortVectorIn[T constraints.Float](size int) (insert func([]byte), contains func([]byte) bool) {
	var list [][]T
	insert = func(v []byte) {
		if len(v)%size == 0 {
			list = append(list, slices.Clone(types.BytesToArray[T](v)))
		}
	}
	contains = func(v []byte) bool {
		if len(v)%size != 0 {
			return false
		}
		probe := types.BytesToArray[T](v)
		for _, candidate := range list {
			if floatArrayEqual(probe, candidate) {
				return true
			}
		}
		return false
	}
	return insert, contains
}

func bindStringInKey(charset uint8, padSpace bool) func([]byte) []byte {
	if types.IsUnicodeCollation(charset) {
		// Keep the same tagged domain as equality, including invalid inputs.
		return func(v []byte) []byte {
			if padSpace {
				v = bytes.TrimRight(v, " ")
			}
			return types.CollationKeyOrOriginal(charset, v)
		}
	}
	if padSpace {
		return func(v []byte) []byte { return bytes.TrimRight(v, " ") }
	}
	return func(v []byte) []byte { return v }
}

// BindVectorSelfEqual checks whether a vector can participate in a SQL
// equality key. Unlike grouping, element-wise equality never matches NaN.
func BindVectorSelfEqual(typ types.Type) func([]byte) bool {
	// typeswitch:partial Only floating arrays that admit NaN need a guard.
	switch typ.Oid {
	case types.T_array_float32:
		return vectorSelfEqual(typ, floatArrayEqual[float32])
	case types.T_array_float64:
		return vectorSelfEqual(typ, floatArrayEqual[float64])
	case types.T_array_bf16:
		return vectorSelfEqual(typ, narrowFloatArrayEqual[types.BF16])
	case types.T_array_float16:
		return vectorSelfEqual(typ, narrowFloatArrayEqual[types.Float16])
	}
	return func([]byte) bool { return true }
}

func vectorSelfEqual[T types.ArrayElement](typ types.Type, equal func([]T, []T) bool) func([]byte) bool {
	size := typ.GetArrayElementSize()
	return func(v []byte) bool {
		if len(v)%size != 0 {
			return false
		}
		values := types.BytesToArray[T](v)
		return equal(values, values)
	}
}

func (op *opOperatorFixedIn[T]) operatorIn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if !op.ready {
		op.init(parameters[1])
	}

	if op.shortDecimal && length > 1 && !parameters[0].IsConst() && !parameters[0].IsDict() {
		return op.probeShortDecimals(parameters[0], result.GetResultVector(), length, false)
	}

	p := vector.GenerateFunctionFixedTypeParameter[T](parameters[0])
	rs := vector.MustFunctionResult[bool](result)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := p.GetValue(i)
		if null {
			if err := rs.Append(false, true); err != nil {
				return err
			}
		} else {
			_, ok := op.mp[v]
			if !ok && op.hasNull {
				if err := rs.Append(false, true); err != nil {
					return err
				}
				continue
			}
			if err := rs.Append(ok, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (op *opOperatorFixedIn[T]) operatorNotIn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if !op.ready {
		op.init(parameters[1])
	}

	if op.shortDecimal && length > 1 && !parameters[0].IsConst() && !parameters[0].IsDict() {
		return op.probeShortDecimals(parameters[0], result.GetResultVector(), length, true)
	}

	p := vector.GenerateFunctionFixedTypeParameter[T](parameters[0])
	rs := vector.MustFunctionResult[bool](result)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := p.GetValue(i)
		if null {
			if err := rs.Append(false, true); err != nil {
				return err
			}
		} else {
			_, ok := op.mp[v]
			if !ok && op.hasNull {
				if err := rs.Append(false, true); err != nil {
					return err
				}
				continue
			}
			if err := rs.Append(!ok, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// For short decimal lists, comparing a few full-width keys costs less
// than hashing every probe. Longer lists retain the ordinary map lookup.
const maxLinearDecimalIn = 4

func (op *opOperatorFixedIn[T]) probeShortDecimals(probe, result *vector.Vector, length int, negate bool) error {
	// The list has no NULLs, so only a NULL probe can yield NULL. A shortened
	// batch may still have NULL bits beyond its logical length.
	if probe.HasNull() {
		if err := nulls.TryExpand(result.GetNulls(), length); err != nil {
			return err
		}
		result.GetNulls().GetBitmap().OrBounded(probe.GetNulls().GetBitmap(), int64(length))
	}
	// Read the owned keys once per batch. The list vector may already have
	// been reused, and we need no second persistent copy of its values.
	var keys [maxLinearDecimalIn]T
	members := keys[:0]
	for key := range op.mp {
		members = append(members, key)
	}
	// The parameter wrapper also handles decimal widening.
	values := vector.GenerateFunctionFixedTypeParameter[T](probe).UnSafeGetAllValue()[:length]
	output := vector.MustFixedColWithTypeCheck[bool](result)[:length]
	for i, v := range values {
		output[i] = slices.Contains(members, v) != negate
	}
	return nil
}

func (op *opOperatorStrIn) operatorIn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if !op.ready {
		op.init(parameters[0], parameters[1])
	}
	if op.short && length >= minShortStringRows && op.useShortSet(parameters[0]) {
		return op.probeShortSet(parameters[0], result.GetResultVector(), length, false)
	}

	result.UseOptFunctionParamFrame(1)
	p := vector.OptGetBytesParamFromWrapper(result, 0, parameters[0])
	rs := vector.MustFunctionResult[bool](result)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := p.GetStrValue(i)
		if null {
			if err := rs.Append(false, true); err != nil {
				return err
			}
		} else {
			ok := op.containsKey(v)
			if !ok && op.hasNull {
				if err := rs.Append(false, true); err != nil {
					return err
				}
				continue
			}
			if err := rs.Append(ok, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (op *opOperatorStrIn) operatorNotIn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if !op.ready {
		op.init(parameters[0], parameters[1])
	}
	if op.short && length >= minShortStringRows && op.useShortSet(parameters[0]) {
		return op.probeShortSet(parameters[0], result.GetResultVector(), length, true)
	}

	result.UseOptFunctionParamFrame(1)
	p := vector.OptGetBytesParamFromWrapper(result, 0, parameters[0])
	rs := vector.MustFunctionResult[bool](result)
	for i := uint64(0); i < uint64(length); i++ {
		v, null := p.GetStrValue(i)
		if null {
			if err := rs.Append(false, true); err != nil {
				return err
			}
		} else {
			ok := op.containsKey(v)
			if !ok && op.hasNull {
				if err := rs.Append(false, true); err != nil {
					return err
				}
				continue
			}
			if err := rs.Append(!ok, false); err != nil {
				return err
			}
		}
	}
	return nil
}

const (
	// maxShortStringIn is the longest list, maxShortStringLen the longest
	// member in bytes that a shortStringSet holds.
	maxShortStringIn  = 8
	maxShortStringLen = 7
	// minShortStringRows is the smallest batch that builds or probes the set.
	minShortStringRows = 64
	shortStringSlots   = 32
	// A key is zero or has the member's length as its lowest non-zero byte, so
	// no key has all bits set.
	emptyShortString = ^uint64(0)
)

// shortStringSet holds a few short strings, each as one word and in a slot of
// its own: a lookup is one multiplication, one load and one comparison,
// whatever the list or the probe holds.
type shortStringSet struct {
	multiplier uint64
	slots      [shortStringSlots]uint64
}

// shortStringKey packs a string of n <= maxShortStringLen bytes. The low byte
// of word is n and the string follows; the shift drops the bytes behind it.
func shortStringKey(word uint64, n uint8) uint64 {
	return word << ((8 * (maxShortStringLen - n)) & 63)
}

// packShortString builds the key of a string that is not in a descriptor.
func packShortString[T string | []byte](value T) uint64 {
	var word [8]byte
	word[0] = byte(len(value))
	copy(word[1:], value)
	return shortStringKey(binary.LittleEndian.Uint64(word[:]), word[0])
}

// newShortStringSet looks for a multiplier that gives every member a slot of
// its own. It returns nil if a member is too long or no multiplier fits.
func newShortStringSet(members map[string]bool) *shortStringSet {
	var buf [maxShortStringIn]uint64
	keys := buf[:0]
	for member := range members {
		if len(member) > maxShortStringLen {
			return nil
		}
		keys = append(keys, packShortString(member))
	}
	set := &shortStringSet{multiplier: 0x9e3779b97f4a7c15}
next:
	for range 128 {
		// The next pseudo-random odd multiplier. Evenly spaced ones would all
		// fail for the same evenly spaced keys.
		set.multiplier *= 0x5851f42d4c957f2d
		set.multiplier ^= set.multiplier >> 31 &^ 1
		for i := range set.slots {
			set.slots[i] = emptyShortString
		}
		for _, key := range keys {
			slot := set.slot(key)
			if *slot != emptyShortString {
				continue next
			}
			*slot = key
		}
		return set
	}
	return nil
}

func (s *shortStringSet) slot(key uint64) *uint64 {
	return &s.slots[key*s.multiplier>>59]
}

// useShortSet reports whether the set of a short list serves this probe. It
// builds the set for the first flat probe.
func (op *opOperatorStrIn) useShortSet(probe *vector.Vector) bool {
	if probe.IsConst() || probe.IsDict() {
		return false
	}
	if op.set == nil {
		op.set = newShortStringSet(op.mp)
		op.short = op.set != nil
	}
	return op.short
}

// probeShortSet evaluates a flat batch. The list has no NULLs, so only a NULL
// probe yields NULL.
func (op *opOperatorStrIn) probeShortSet(probe, result *vector.Vector, length int, negate bool) error {
	probeNulls := probe.GetNulls()
	if probe.HasNull() {
		if err := nulls.TryExpand(result.GetNulls(), length); err != nil {
			return err
		}
		// A shortened batch may have NULL bits beyond its logical length.
		result.GetNulls().GetBitmap().OrBounded(probeNulls.GetBitmap(), int64(length))
	}
	values, area := vector.MustVarlenaRawData(probe)
	output := vector.MustFixedColWithTypeCheck[bool](result)[:length]
	if op.padSpace {
		op.set.probePadded(values[:length], area, probeNulls, output, negate)
	} else {
		op.set.probeExact(values[:length], output, negate)
	}
	return nil
}

// probeExact compares every byte. A value in the area is longer than any
// member, so its length alone decides and the area is not read.
func (s *shortStringSet) probeExact(values []types.Varlena, output []bool, negate bool) {
	output = output[:len(values)]
	for i := range values {
		// The first word is the length byte and up to seven bytes of the value.
		// Reading it is safe for a NULL row too: it does not touch the area.
		word := binary.LittleEndian.Uint64(values[i][:8])
		n := uint8(word)
		if n > maxShortStringLen {
			output[i] = negate
			continue
		}
		key := shortStringKey(word, n)
		output[i] = (*s.slot(key) == key) != negate
	}
}

// probePadded ignores trailing spaces, which can make a value of any stored
// length as short as a member.
func (s *shortStringSet) probePadded(values []types.Varlena, area []byte, probeNulls *nulls.Nulls, output []bool, negate bool) {
	output = output[:len(values)]
	for i := range values {
		value := &values[i]
		word := binary.LittleEndian.Uint64(value[:8])
		n := uint8(word)
		if n <= types.VarlenaInlineSize {
			for n > 0 && value[n] == ' ' {
				n--
			}
			if n > maxShortStringLen {
				output[i] = negate
				continue
			}
			key := shortStringKey(word&^0xff|uint64(n), n)
			output[i] = (*s.slot(key) == key) != negate
			continue
		}
		// The descriptor of a NULL row may point anywhere.
		found := false
		if !probeNulls.Contains(uint64(i)) {
			trimmed := bytes.TrimRight(value.GetByteSlice(area), " ")
			if len(trimmed) <= maxShortStringLen {
				key := packShortString(trimmed)
				found = *s.slot(key) == key
			}
		}
		output[i] = found != negate
	}
}

// An integer list is a bounded exact bitmap when it is sorted and dense, a
// short slice compared in turn, or otherwise an integerSet. hasNull records a
// NULL in the list. Each IN expression allocates one operator; keep its fields
// within the 64-byte size class so short lists do not pay for the set.
type opOperatorIntegerIn[T constraints.Integer] struct {
	ready   bool
	hasNull bool
	// linear marks a short list kept in small; a few comparisons per row cost
	// less than a hash lookup. small may be empty (an empty or all-NULL list).
	linear bool
	lower  uint64
	bits   *bitmap.Bitmap
	small  []T
	set    *integerSet[T]
}

// maxLinearIntegerIn is the longest list probed by comparison. Longer lists
// use the bitmap when it fits, otherwise the set. On arm64 (Neoverse X925)
// eight comparisons beat a Go map lookup clearly; at 16 a probe that misses
// is already slower than the map.
const maxLinearIntegerIn = 8

func newOpOperatorIntegerIn[T constraints.Integer]() *opOperatorIntegerIn[T] {
	return new(opOperatorIntegerIn[T])
}

// free releases the bitmap; it is the overload's free hook.
func (op *opOperatorIntegerIn[T]) free() error {
	if op.bits != nil {
		op.bits.Free()
		op.bits = nil
	}
	return nil
}

func newIntegerIn[T constraints.Integer](negate bool) scalarOp {
	op := newOpOperatorIntegerIn[T]()
	if negate {
		return scalarOp{Eval: op.operatorNotIn, Free: op.free}
	}
	return scalarOp{Eval: op.operatorIn, Free: op.free}
}

// initBitmap builds the bitmap from mp, or reports false to use the map.
func (op *opOperatorIntegerIn[T]) initBitmap(tuple *vector.Vector, mp *mpool.MPool) bool {
	const maxBitmapBits = 64 * 1024 * 8
	if tuple.IsConst() || tuple.Length() < 16 || !tuple.GetSorted() || tuple.GetNulls().Any() {
		return false
	}
	values := vector.MustFixedColWithTypeCheck[T](tuple)
	lower := uint64(values[0])
	span := uint64(values[len(values)-1]) - lower
	// Subtract in the unsigned domain before adding one, including signed
	// endpoints. Reject huge spans before length arithmetic or allocation.
	// Rounded storage must also fit one uint64 word per input value.
	if span >= maxBitmapBits || span/64 >= uint64(len(values)) {
		return false
	}
	bits := new(bitmap.Bitmap)
	if bits.InitWithSize(int64(span)+1, mp) != nil {
		// Without the bitmap the operator falls back to the map.
		return false
	}
	op.lower = lower
	op.bits = bits
	for _, v := range values {
		op.bits.Add(uint64(v) - lower)
	}
	op.ready = true
	return true
}

// initLinear keeps a short list's non-NULL values, or reports false to use
// the set. It copies them: the list vector may be reused after this call.
func (op *opOperatorIntegerIn[T]) initLinear(tuple *vector.Vector) bool {
	if !tuple.IsConstNull() && !tuple.IsConst() && tuple.Length() > maxLinearIntegerIn {
		return false
	}
	op.ready, op.linear, op.hasNull = true, true, false
	if tuple.IsConstNull() {
		op.hasNull = true
		return true
	}
	values := vector.MustFixedColWithTypeCheck[T](tuple)
	if tuple.IsConst() {
		values = values[:1]
	}
	nulls := tuple.GetNulls()
	op.small = make([]T, 0, len(values))
	for i, v := range values {
		if !tuple.IsConst() && nulls.Contains(uint64(i)) {
			op.hasNull = true
			continue
		}
		op.small = append(op.small, v)
	}
	return true
}

// initSet builds the set from a flat list's non-NULL values; initLinear has
// taken constant lists. The set owns its copy of the values.
func (op *opOperatorIntegerIn[T]) initSet(tuple *vector.Vector) {
	op.ready, op.hasNull = true, false
	values := vector.MustFixedColWithTypeCheck[T](tuple)
	nulls := tuple.GetNulls()
	op.set = newIntegerSet[T](len(values))
	for i, v := range values {
		if nulls.Contains(uint64(i)) {
			op.hasNull = true
			continue
		}
		op.set.add(v)
	}
}

func (op *opOperatorIntegerIn[T]) containsLinear(v T) bool {
	for _, member := range op.small {
		if member == v {
			return true
		}
	}
	return false
}

// contains is the per-row lookup for the paths outside the flat loops.
func (op *opOperatorIntegerIn[T]) contains(v T) bool {
	if op.bits != nil {
		return op.bits.Contains(uint64(v) - op.lower)
	}
	if op.linear {
		return op.containsLinear(v)
	}
	return op.set.contains(v)
}

func (op *opOperatorIntegerIn[T]) operatorIn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return op.eval(parameters, result, proc, length, false)
}

func (op *opOperatorIntegerIn[T]) operatorNotIn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return op.eval(parameters, result, proc, length, true)
}

func (op *opOperatorIntegerIn[T]) eval(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, negate bool) error {
	if !op.ready && !op.initBitmap(parameters[1], proc.Mp()) && !op.initLinear(parameters[1]) {
		op.initSet(parameters[1])
	}
	probe := parameters[0]
	rs := result.GetResultVector()
	resultNulls := rs.GetNulls()
	if probe.IsConstNull() {
		resultNulls.AddRange(0, uint64(length))
		return nil
	}
	values := vector.MustFixedColWithTypeCheck[T](probe)
	output := vector.MustFixedColWithTypeCheck[bool](rs)[:length]
	if probe.IsConst() {
		found := op.contains(values[0])
		if !found && op.hasNull {
			resultNulls.AddRange(0, uint64(length))
		} else {
			for i := range output {
				output[i] = found != negate
			}
		}
		return nil
	}
	// Nullable probes must skip membership work for NULL rows: a sparse map
	// lookup can cost more than the entire NULL-result path.
	probeNulls := probe.GetNulls()
	if probeNulls.Any() {
		// A NULL probe row is a NULL result. Set them all at once: a call per
		// row to add each one cost more than the rest of the loop. Copy only
		// the rows of this batch: a LIMIT shortens a vector without clearing
		// its NULL bits past the new length, and copying those would grow
		// the result's bitmap to the probe's full size and count NULLs past
		// its rows.
		if err := nulls.TryExpand(resultNulls, length); err != nil {
			return err
		}
		resultNulls.GetBitmap().OrBounded(probeNulls.GetBitmap(), int64(length))
		for i, v := range values[:length] {
			if probeNulls.Contains(uint64(i)) {
				continue
			}
			found := op.contains(v)
			output[i] = found != negate
			if !found && op.hasNull {
				resultNulls.Add(uint64(i))
			}
		}
		return nil
	}
	// Keep representation and vector-shape decisions outside the hot loop.
	// PreExtendAndReset owns result allocation and length, as for comparisons.
	if op.bits != nil {
		for i, v := range values[:length] {
			output[i] = op.bits.Contains(uint64(v)-op.lower) != negate
		}
	} else if op.linear {
		for i, v := range values[:length] {
			found := op.containsLinear(v)
			output[i] = found != negate
			if !found && op.hasNull {
				resultNulls.Add(uint64(i))
			}
		}
	} else {
		set := op.set
		for i, v := range values[:length] {
			found := set.contains(v)
			output[i] = found != negate
			if !found && op.hasNull {
				resultNulls.Add(uint64(i))
			}
		}
	}
	return nil
}
