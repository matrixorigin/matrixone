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

package vector

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// dictCase builds a FLAT vector of rows rows drawing from ndv distinct values;
// every nullEvery-th row is NULL (0: none).
type dictCase struct {
	name      string
	typ       types.Type
	rows      int
	ndv       int
	nullEvery int
}

func dictValue(typ types.Type, k int) []byte {
	switch typ.Oid {
	case types.T_int32:
		v := int32(k*7919 - 100)
		return types.EncodeInt32(&v)
	case types.T_int64:
		v := int64(k)*1_000_003 - 5
		return types.EncodeInt64(&v)
	case types.T_decimal128:
		v := types.Decimal128{B0_63: uint64(k) * 31, B64_127: uint64(k % 3)}
		return types.EncodeDecimal128(&v)
	case types.T_text:
		// Inline strings only: the table kernel copies descriptors.
		return []byte(fmt.Sprintf("SHIP %d", k))
	default:
		// Mix inline and long strings.
		if k%2 == 0 {
			return []byte(fmt.Sprintf("v%d", k))
		}
		return []byte(fmt.Sprintf("a long value that is not inline %d %s", k, strings.Repeat("x", k%5)))
	}
}

func buildDictSource(t *testing.T, c dictCase, mp *mpool.MPool, rng *rand.Rand) *Vector {
	v := NewVec(c.typ, mp)
	for i := 0; i < c.rows; i++ {
		isNull := c.nullEvery > 0 && i%c.nullEvery == 0
		val := dictValue(c.typ, rng.Intn(c.ndv))
		var err error
		if c.typ.IsVarlen() {
			err = AppendBytes(v, val, isNull, mp)
		} else {
			switch c.typ.Oid {
			case types.T_int32:
				err = AppendFixed(v, types.DecodeInt32(val), isNull, mp)
			case types.T_int64:
				err = AppendFixed(v, types.DecodeInt64(val), isNull, mp)
			case types.T_decimal128:
				err = AppendFixed(v, types.DecodeDecimal128(val), isNull, mp)
			}
		}
		require.NoError(t, err)
	}
	return v
}

// requireSameDictRows checks every row of got against want through the value
// accessors.
func requireSameDictRows(t *testing.T, want, got *Vector) {
	t.Helper()
	require.Equal(t, want.Length(), got.Length())
	for i := 0; i < want.Length(); i++ {
		isNull := want.IsNull(uint64(i))
		require.Equal(t, isNull, got.IsNull(uint64(i)), "row %d", i)
		if isNull {
			continue
		}
		require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "row %d", i)
		if want.typ.IsVarlen() {
			require.Equal(t, want.GetStringAt(i), got.GetStringAt(i))
			require.Equal(t, want.UnsafeGetStringAt(i), got.UnsafeGetStringAt(i))
			bs, err := got.GetBytesAtChecked(i)
			require.NoError(t, err)
			require.Equal(t, want.GetBytesAt(i), bs)
		}
	}
}

var dictCases = []dictCase{
	{name: "int32", typ: types.T_int32.ToType(), rows: 8192, ndv: 50},
	{name: "int64-nulls", typ: types.T_int64.ToType(), rows: 8192, ndv: 11, nullEvery: 7},
	{name: "decimal128", typ: types.New(types.T_decimal128, 38, 2), rows: 5000, ndv: 9},
	{name: "varchar", typ: types.T_varchar.ToType(), rows: 8192, ndv: 7},
	{name: "varchar-nulls", typ: types.T_varchar.ToType(), rows: 2405, ndv: 4, nullEvery: 3},
	{name: "char-max", typ: types.T_char.ToType(), rows: 8192, ndv: 163},
	{name: "text-inline-nulls", typ: types.T_text.ToType(), rows: 8192, ndv: 25, nullEvery: 5},
}

func TestDictEntryLimit(t *testing.T) {
	require.Equal(t, 0, DictEntryLimit(0))
	require.Equal(t, 0, DictEntryLimit(50))
	require.Equal(t, 1, DictEntryLimit(51))
	require.Equal(t, 163, DictEntryLimit(8192))
	require.Equal(t, 48, DictEntryLimit(2405))
	require.Equal(t, DictMaxEntries, DictEntryLimit(1<<20))
	require.False(t, DictTypeEligible(types.T_int16.ToType()))
	require.False(t, DictTypeEligible(types.T_bool.ToType()))
	require.True(t, DictTypeEligible(types.T_int32.ToType()))
	require.True(t, DictTypeEligible(types.T_varchar.ToType()))
}

func TestDictEncodeRoundTrip(t *testing.T) {
	for _, c := range dictCases {
		t.Run(c.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			rng := rand.New(rand.NewSource(1))
			src := buildDictSource(t, c, mp, rng)
			dict := NewVec(c.typ, mp)
			ok, err := EncodeDict(dict, src, mp)
			require.NoError(t, err)
			require.True(t, ok)
			require.True(t, dict.IsDict())
			require.False(t, dict.IsReadOnly())
			require.LessOrEqual(t, dict.DictLen(), c.ndv)
			require.Equal(t, c.rows+len(dict.area), dict.Size())
			requireSameDictRows(t, src, dict)

			// The wire form validates and reads back, both as a reference
			// and as an owned copy.
			bs, err := dict.MarshalBinary()
			require.NoError(t, err)
			require.Equal(t, byte(DICT), bs[0])
			var ref Vector
			require.NoError(t, ref.UnmarshalBinary(bs))
			require.True(t, ref.IsDict())
			require.True(t, ref.IsReadOnly())
			requireSameDictRows(t, src, &ref)
			owned := NewVec(c.typ, mp)
			require.NoError(t, owned.UnmarshalBinaryWithCopy(bs, mp))
			require.True(t, owned.IsDict())
			requireSameDictRows(t, src, owned)

			// Copies leave the dictionary.
			dup, err := dict.Dup(mp)
			require.NoError(t, err)
			require.False(t, dup.IsDict())
			requireSameDictRows(t, src, dup)
			clone, err := dict.CloneWindow(10, 200, mp)
			require.NoError(t, err)
			require.False(t, clone.IsDict())
			want, err := src.CloneWindow(10, 200, mp)
			require.NoError(t, err)
			requireSameDictRows(t, want, clone)

			// A whole-column accessor flattens in place.
			require.True(t, dict.IsDict())
			raw := dict.UnsafeGetRawData()
			require.False(t, dict.IsDict())
			require.Len(t, raw, c.rows*c.typ.TypeSize())
			requireSameDictRows(t, src, dict)
			owned.GetData()
			require.False(t, owned.IsDict())
			requireSameDictRows(t, src, owned)
			ownedCount, borrowed := DictFlattenCounts()
			require.GreaterOrEqual(t, ownedCount, int64(2))
			require.GreaterOrEqual(t, borrowed, int64(0))

			for _, v := range []*Vector{src, dict, owned, dup, clone, want} {
				v.Free(mp)
			}
			ref.Free(nil)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestDictEncodeDeclines(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(2))
	for _, c := range []dictCase{
		{name: "too-many", typ: types.T_int64.ToType(), rows: 8192, ndv: 1000},
		{name: "over-2pct", typ: types.T_int64.ToType(), rows: 1000, ndv: 40},
		{name: "short", typ: types.T_int32.ToType(), rows: 50, ndv: 1},
	} {
		src := buildDictSource(t, c, mp, rng)
		dst := NewVec(c.typ, mp)
		ok, err := EncodeDict(dst, src, mp)
		require.NoError(t, err, c.name)
		require.False(t, ok, c.name)
		require.False(t, dst.IsDict())
		require.Zero(t, dst.Allocated())
		src.Free(mp)
		dst.Free(mp)
	}
	// Two-byte types are never encoded.
	src := NewVec(types.T_int16.ToType(), mp)
	for i := 0; i < 1000; i++ {
		require.NoError(t, AppendFixed(src, int16(i%2), false, mp))
	}
	dst := NewVec(types.T_int16.ToType(), mp)
	ok, err := EncodeDict(dst, src, mp)
	require.NoError(t, err)
	require.False(t, ok)
	src.Free(mp)
	dst.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestDictCanonical(t *testing.T) {
	mp := mpool.MustNewZero()
	typ := types.T_varchar.ToType()
	enc := func(order []int) *Vector {
		src := NewVec(typ, mp)
		for i := 0; i < 600; i++ {
			require.NoError(t, AppendBytes(src, dictValue(typ, order[i%len(order)]), false, mp))
		}
		dst := NewVec(typ, mp)
		ok, err := EncodeDict(dst, src, mp)
		require.NoError(t, err)
		require.True(t, ok)
		src.Free(mp)
		return dst
	}
	a := enc([]int{1, 2, 3, 4, 5})
	b := enc([]int{5, 3, 1, 4, 2})
	require.Equal(t, a.area, b.area)
	require.Equal(t, uint32(dictFlagCanonical), dictFlags(a.area))
	a.Free(mp)
	b.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestDictValidationRejectsCorruption(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(3))
	c := dictCase{typ: types.T_varchar.ToType(), rows: 1000, ndv: 4, nullEvery: 5}
	src := buildDictSource(t, c, mp, rng)
	dict := NewVec(c.typ, mp)
	ok, err := EncodeDict(dict, src, mp)
	require.NoError(t, err)
	require.True(t, ok)
	good, err := dict.MarshalBinary()
	require.NoError(t, err)
	codes, _, err := BinaryDataSection(good)
	require.NoError(t, err)
	areaStart := codes + c.rows + 4
	nonNull := 1 // row 0 is NULL, row 1 is not

	mutate := func(f func(bs []byte)) []byte {
		bs := bytes.Clone(good)
		f(bs)
		return bs
	}
	cases := map[string][]byte{
		"code-out-of-range":  mutate(func(bs []byte) { bs[codes+nonNull] = 200 }),
		"null-code-on-value": mutate(func(bs []byte) { bs[codes+nonNull] = DictNullCode }),
		"value-code-on-null": mutate(func(bs []byte) { bs[codes] = 0 }),
		"ndv-too-large": mutate(func(bs []byte) {
			binary.NativeEndian.PutUint32(bs[areaStart:], DictMaxEntries+1)
		}),
		"unknown-flag": mutate(func(bs []byte) {
			binary.NativeEndian.PutUint32(bs[areaStart+4:], 2)
		}),
		"unsorted": mutate(func(bs []byte) {
			// Swap the first two inline entries.
			e := areaStart + dictHeaderSize
			tmp := bytes.Clone(bs[e : e+types.VarlenaSize])
			copy(bs[e:], bs[e+types.VarlenaSize:e+2*types.VarlenaSize])
			copy(bs[e+types.VarlenaSize:], tmp)
		}),
		"class": mutate(func(bs []byte) { bs[0] = dictRef }),
	}
	for name, bs := range cases {
		var v Vector
		require.Error(t, v.UnmarshalBinary(bs), name)
	}
	// A long-string descriptor pointing past the area is caught too.
	long := -1
	var view Vector
	dict.DictEntries(&view)
	for c := 0; c < view.Length(); c++ {
		if d := GetFixedAtNoTypeCheck[types.Varlena](&view, c); !d.IsSmall() {
			long = c
			break
		}
	}
	require.GreaterOrEqual(t, long, 0)
	bad := mutate(func(bs []byte) {
		d := areaStart + dictHeaderSize + long*types.VarlenaSize
		binary.NativeEndian.PutUint32(bs[d+4:], 1<<20)
	})
	var v Vector
	require.Error(t, v.UnmarshalBinary(bad))

	src.Free(mp)
	dict.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// A borrowed DICT vector is read-only; a flatten makes it an owned FLAT
// vector of the pool it was borrowed with.
func TestDictBorrowedFlattenIsChargedAndOwned(t *testing.T) {
	cache := mpool.MustNewZero()
	query := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(4))
	for _, c := range dictCases {
		t.Run(c.name, func(t *testing.T) {
			src := buildDictSource(t, c, cache, rng)
			dict := NewVec(c.typ, cache)
			ok, err := EncodeDict(dict, src, cache)
			require.NoError(t, err)
			require.True(t, ok)
			bs, err := dict.MarshalBinary()
			require.NoError(t, err)

			var v Vector
			require.NoError(t, v.UnmarshalBinary(bs))
			v.ChargeFlattenTo(query)
			require.True(t, v.IsReadOnly())
			require.Error(t, AppendBytes(&v, []byte("x"), false, query))
			require.Error(t, v.UnionOne(src, 0, query))
			require.Zero(t, query.CurrNB())

			// Re-marshalling a borrowed vector writes plain DICT.
			again, err := v.MarshalBinary()
			require.NoError(t, err)
			require.Equal(t, bs, again)

			_ = v.UnsafeGetRawData()
			require.False(t, v.IsDict())
			require.False(t, v.IsReadOnly())
			require.Equal(t, query, v.MPool())
			require.NotZero(t, query.CurrNB())
			requireSameDictRows(t, src, &v)
			// It is a normal owned vector now.
			require.NoError(t, v.UnionOne(&v, 1, query))
			v.Free(query)
			require.Zero(t, query.CurrNB())

			// Freeing an unflattened borrowed vector frees nothing.
			var w Vector
			require.NoError(t, w.UnmarshalBinary(bs))
			w.ChargeFlattenTo(query)
			w.Free(nil)
			require.True(t, w.IsReadOnly())

			// Cleaning one makes it an empty read-only vector again.
			var x Vector
			require.NoError(t, x.UnmarshalBinary(bs))
			x.ChargeFlattenTo(query)
			x.CleanOnlyData()
			require.False(t, x.IsDict())
			require.True(t, x.IsReadOnly())
			require.Zero(t, x.Length())

			src.Free(cache)
			dict.Free(cache)
			require.Zero(t, cache.CurrNB())
			require.Zero(t, query.CurrNB())
		})
	}
}

func TestDictSQLCompareReadsValues(t *testing.T) {
	for _, c := range dictCases {
		t.Run(c.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			makePair := func(seed int64) (*Vector, *Vector) {
				src := buildDictSource(t, c, mp, rand.New(rand.NewSource(seed)))
				dict := NewVec(c.typ, mp)
				ok, err := EncodeDict(dict, src, mp)
				require.NoError(t, err)
				require.True(t, ok)
				t.Cleanup(func() { src.Free(mp); dict.Free(mp) })
				return src, dict
			}
			x, dx := makePair(1)
			y, dy := makePair(2)
			a, b := NewSQLColumn(x), NewSQLColumn(y)
			da, db := NewSQLColumn(dx), NewSQLColumn(dy)
			for _, cmp := range []SQLCompare{
				mustSQLCompare(t, c.typ, false, false),
				mustSQLCompare(t, c.typ, true, true),
				mustSQLIdentityCompare(t, c.typ),
			} {
				for i := range int64(c.rows) {
					j := (i + 1) % int64(c.rows)
					want := cmp(a, i, b, j)
					require.Equal(t, want, cmp(da, i, db, j))
					require.Equal(t, want, cmp(a, i, db, j))
					require.Equal(t, want, cmp(da, i, b, j))
				}
			}
			require.True(t, dx.IsDict() && dy.IsDict())
		})
	}
}

func TestDictSQLColumnAccountCapacity(t *testing.T) {
	cache := mpool.MustNewZero()
	query := mpool.MustNewZero()
	c := dictCase{typ: types.T_int32.ToType(), rows: 8192, ndv: 7}
	src := buildDictSource(t, c, cache, rand.New(rand.NewSource(4)))
	defer src.Free(cache)
	dict := NewVec(c.typ, cache)
	defer dict.Free(cache)
	ok, err := EncodeDict(dict, src, cache)
	require.NoError(t, err)
	require.True(t, ok)
	bs, err := dict.MarshalBinary()
	require.NoError(t, err)

	reg, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := reg.Open(16 << 10) // Flattening 8192 int32 values needs 32 KiB.
	require.NoError(t, err)
	q, err := query.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	var v Vector
	require.NoError(t, v.UnmarshalBinary(bs))
	v.ChargeFlattenTo(q)
	require.ErrorIs(t, v.Flatten(), mpool.ErrAllocationAccountCapacity)

	cmp, err := NewSQLCompare(c.typ, false, false)
	require.NoError(t, err)
	col := NewSQLColumn(&v)
	require.Zero(t, cmp(col, 0, NewSQLColumn(src), 0))
	require.True(t, v.IsDict())

	// A whole-slice accessor still has to materialize the column.
	var recovered *moerr.Error
	func() {
		defer func() {
			if p := recover(); p != nil {
				recovered = moerr.ConvertPanicError(t.Context(), p)
			}
		}()
		MustFixedColNoTypeCheck[int32](&v)
	}()
	require.NotNil(t, recovered)
	require.Equal(t, moerr.ErrMPoolCapacity, recovered.ErrorCode())
	require.Equal(t, moerr.ER_ENGINE_OUT_OF_MEMORY, recovered.MySQLCode())
	require.True(t, mpool.IsRetryableAllocationCapacity(recovered))
	require.ErrorContains(t, recovered, mpool.ErrAllocationAccountCapacity.Error())
	require.True(t, v.IsDict())
	requireSameDictRows(t, src, &v)
	require.Zero(t, query.CurrNB())
	account.Seal()
	_, err = reg.Finalize(account)
	require.NoError(t, err)
}

func TestDictWithoutPoolDoesNotFlatten(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(5))
	c := dictCases[0]
	src := buildDictSource(t, c, mp, rng)
	dict := NewVec(c.typ, mp)
	ok, err := EncodeDict(dict, src, mp)
	require.NoError(t, err)
	require.True(t, ok)
	bs, err := dict.MarshalBinary()
	require.NoError(t, err)
	var ref Vector
	require.NoError(t, ref.UnmarshalBinary(bs))
	require.Error(t, ref.Flatten())
	require.Panics(t, func() { MustFixedColNoTypeCheck[int32](&ref) })
	// Its windows stay DICT and read through the dictionary.
	w, err := ref.Window(100, 300)
	require.NoError(t, err)
	require.True(t, w.IsDict())
	want, err := src.CloneWindow(100, 300, mp)
	require.NoError(t, err)
	requireSameDictRows(t, want, w)
	w.Free(nil)
	ref.Free(nil)
	want.Free(mp)
	src.Free(mp)
	dict.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestDictWindowOfOwnedFlattensSource(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(6))
	c := dictCases[3]
	src := buildDictSource(t, c, mp, rng)
	dict := NewVec(c.typ, mp)
	ok, err := EncodeDict(dict, src, mp)
	require.NoError(t, err)
	require.True(t, ok)
	w, err := dict.Window(5, 50)
	require.NoError(t, err)
	require.False(t, dict.IsDict())
	require.False(t, w.IsDict())
	want, err := src.CloneWindow(5, 50, mp)
	require.NoError(t, err)
	requireSameDictRows(t, want, w)
	w.Free(nil)
	for _, v := range []*Vector{src, dict, want} {
		v.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// Every union entry point gives the same rows from a DICT source as from its
// FLAT original, and leaves the source DICT.
func TestDictUnionSources(t *testing.T) {
	for _, c := range dictCases {
		t.Run(c.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			rng := rand.New(rand.NewSource(7))
			src := buildDictSource(t, c, mp, rng)
			dict := NewVec(c.typ, mp)
			ok, err := EncodeDict(dict, src, mp)
			require.NoError(t, err)
			require.True(t, ok)

			mask := bitmap.Bitmap{}
			require.NoError(t, mask.InitWithSize(int64(c.rows), mp))
			var sels []int64
			var flags []uint8
			for i := 0; i < c.rows; i++ {
				if rng.Intn(5) == 0 {
					mask.Add(uint64(i))
					sels = append(sels, int64(i))
				}
			}
			for i := 0; i < 100; i++ {
				flags = append(flags, uint8(rng.Intn(2)))
			}
			ops := map[string]func(dst, w *Vector) error{
				"mask":     func(dst, w *Vector) error { return dst.UnionByMask(w, &mask, mp) },
				"sels":     func(dst, w *Vector) error { return dst.Union(w, sels, mp) },
				"batch":    func(dst, w *Vector) error { return dst.UnionBatch(w, 17, 300, nil, mp) },
				"flags":    func(dst, w *Vector) error { return dst.UnionBatch(w, 9, 100, flags, mp) },
				"one":      func(dst, w *Vector) error { return dst.UnionOne(w, 3, mp) },
				"multi":    func(dst, w *Vector) error { return dst.UnionMulti(w, 4, 7, mp) },
				"unionall": func(dst, w *Vector) error { return GetUnionAllFunction(c.typ, mp)(dst, w) },
			}
			for name, op := range ops {
				want := NewVec(c.typ, mp)
				got := NewVec(c.typ, mp)
				// Start from a non-empty destination.
				require.NoError(t, want.UnionOne(src, 1, mp), name)
				require.NoError(t, got.UnionOne(src, 1, mp), name)
				require.NoError(t, op(want, src), name)
				require.NoError(t, op(got, dict), name)
				require.True(t, dict.IsDict(), name)
				require.False(t, got.IsDict(), name)
				requireSameDictRows(t, want, got)
				want.Free(mp)
				got.Free(mp)
			}
			mask.Free()
			src.Free(mp)
			dict.Free(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
}

// Appending to an owned DICT vector flattens it first.
func TestDictDestinationFlattens(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(8))
	c := dictCases[1]
	src := buildDictSource(t, c, mp, rng)
	dict := NewVec(c.typ, mp)
	ok, err := EncodeDict(dict, src, mp)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, src.UnionOne(src, 2, mp))
	require.NoError(t, dict.UnionOne(dict, 2, mp))
	require.False(t, dict.IsDict())
	requireSameDictRows(t, src, dict)
	require.NoError(t, AppendFixed(src, int64(42), false, mp))
	require.NoError(t, AppendFixed(dict, int64(42), false, mp))
	requireSameDictRows(t, src, dict)
	src.Free(mp)
	dict.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestDictFunctionParameters(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(9))

	c := dictCases[1] // int64 with NULLs
	src := buildDictSource(t, c, mp, rng)
	dict := NewVec(c.typ, mp)
	ok, err := EncodeDict(dict, src, mp)
	require.NoError(t, err)
	require.True(t, ok)
	want := GenerateFunctionFixedTypeParameter[int64](src)
	got := GenerateFunctionFixedTypeParameter[int64](dict)
	require.IsType(t, &FunctionParameterDict[int64]{}, got)
	require.True(t, got.WithAnyNullValue())
	for i := uint64(0); i < uint64(c.rows); i++ {
		wv, wn := want.GetValue(i)
		gv, gn := got.GetValue(i)
		require.Equal(t, wn, gn)
		if !wn {
			require.Equal(t, wv, gv)
		}
	}
	require.True(t, ReuseFunctionFixedTypeParameter(dict, got))
	all := got.UnSafeGetAllValue()
	require.False(t, dict.IsDict())
	require.Len(t, all, c.rows)
	for i := uint64(0); i < uint64(c.rows); i++ {
		wv, wn := want.GetValue(i)
		gv, gn := got.GetValue(i)
		require.Equal(t, wn, gn)
		if !wn {
			require.Equal(t, wv, gv)
		}
	}
	// A FLAT vector does not reuse a DICT wrapper.
	require.False(t, ReuseFunctionFixedTypeParameter(dict, &FunctionParameterDict[int64]{typ: *dict.GetType()}))
	src.Free(mp)
	dict.Free(mp)

	c = dictCases[4] // varchar with NULLs
	src = buildDictSource(t, c, mp, rng)
	dict = NewVec(c.typ, mp)
	ok, err = EncodeDict(dict, src, mp)
	require.NoError(t, err)
	require.True(t, ok)
	wantS := GenerateFunctionStrParameter(src)
	gotS := GenerateFunctionStrParameter(dict)
	require.IsType(t, &FunctionParameterDict[types.Varlena]{}, gotS)
	check := func() {
		for i := uint64(0); i < uint64(c.rows); i++ {
			wv, wn := wantS.GetStrValue(i)
			gv, gn := gotS.GetStrValue(i)
			require.Equal(t, wn, gn)
			if !wn {
				require.Equal(t, wv, gv)
			}
		}
	}
	check()
	require.True(t, ReuseFunctionStrParameter(dict, gotS))
	check()
	gotS.UnSafeGetAllValue()
	require.False(t, dict.IsDict())
	check()
	src.Free(mp)
	dict.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestDictResets(t *testing.T) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(10))
	c := dictCases[0]
	src := buildDictSource(t, c, mp, rng)
	for _, reset := range []func(v *Vector){
		func(v *Vector) { v.CleanOnlyData() },
		func(v *Vector) { v.ResetWithSameType() },
		func(v *Vector) { v.Reset(c.typ) },
	} {
		dict := NewVec(c.typ, mp)
		ok, err := EncodeDict(dict, src, mp)
		require.NoError(t, err)
		require.True(t, ok)
		reset(dict)
		require.False(t, dict.IsDict())
		require.Zero(t, dict.Length())
		// The vector is reusable as FLAT.
		require.NoError(t, dict.UnionBatch(src, 0, 100, nil, mp))
		want, err := src.CloneWindow(0, 100, mp)
		require.NoError(t, err)
		requireSameDictRows(t, want, dict)
		want.Free(mp)
		dict.Free(mp)
	}
	src.Free(mp)
	require.Zero(t, mp.CurrNB())
}

// The size a cache predicts before encoding matches the encoded size, but for
// the bytes of long strings, which it leaves out, and the NULL bitmap's
// rounding.
func TestDictMarshalSizeEstimate(t *testing.T) {
	for _, c := range dictCases {
		t.Run(c.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			src := buildDictSource(t, c, mp, rand.New(rand.NewSource(3)))
			dict := NewVec(c.typ, mp)
			ok, err := EncodeDict(dict, src, mp)
			require.NoError(t, err)
			require.True(t, ok)
			size, err := dict.MarshalBinarySize()
			require.NoError(t, err)
			estimate := DictMarshalSizeEstimate(c.typ, c.rows, dict.DictLen(), c.nullEvery > 0)
			long := len(dict.area) - dictHeaderSize - dict.DictLen()*c.typ.TypeSize()
			require.LessOrEqual(t, estimate, size)
			require.LessOrEqual(t, size-estimate, long+(c.rows+63)/64*8, "estimate %d, size %d", estimate, size)
			if long == 0 && c.nullEvery == 0 {
				require.Equal(t, size, estimate)
			}
			src.Free(mp)
			dict.Free(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestCopyDictKeepsCodes(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	src := NewVec(types.T_varchar.ToType(), mp)
	defer src.Free(mp)
	long := strings.Repeat("x", 40) // a dictionary entry stored out of line
	for i := range 500 {
		require.NoError(t, AppendBytes(src, []byte([]string{"AIR", long, "MAIL"}[i%3]), i%7 == 3, mp))
	}
	coded := NewVec(*src.GetType(), mp)
	defer coded.Free(mp)
	ok, err := EncodeDict(coded, src, mp)
	require.NoError(t, err)
	require.True(t, ok)

	dst := NewVec(*src.GetType(), mp)
	defer dst.Free(mp)
	ok, err = CopyDict(dst, src, mp)
	require.NoError(t, err)
	require.False(t, ok, "a FLAT source is not copied")
	require.Zero(t, dst.Length())

	for range 2 {
		dst.CleanOnlyData()
		ok, err = CopyDict(dst, coded, mp)
		require.NoError(t, err)
		require.True(t, ok)
		require.True(t, dst.IsDict())
		require.Equal(t, coded.DictCodes(), dst.DictCodes())
		for i := range src.Length() {
			require.Equal(t, src.IsNull(uint64(i)), dst.IsNull(uint64(i)))
			require.Equal(t, src.GetBytesAt(i), dst.GetBytesAt(i))
		}
	}
	_, err = CopyDict(dst, coded, mp)
	require.Error(t, err, "the destination holds rows")
	// The copy owns its bytes: flattening it leaves the source coded.
	require.NoError(t, dst.Flatten())
	require.True(t, coded.IsDict())
	require.Equal(t, long, dst.GetStringAt(1))
}

// A copy into a vector that held a larger block, flat or coded, keeps none of
// that block's capacity: the destination holds exactly the new copy.
func TestCopyDictRetiresLargerCapacity(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	coded := func(rows int, entries []string) *Vector {
		flat := NewVec(types.T_varchar.ToType(), mp)
		defer flat.Free(mp)
		for i := range rows {
			require.NoError(t, AppendBytes(flat, []byte(entries[i%len(entries)]), false, mp))
		}
		v := NewVec(*flat.GetType(), mp)
		ok, err := EncodeDict(v, flat, mp)
		require.NoError(t, err)
		require.True(t, ok)
		return v
	}
	wide := make([]string, 0, 150)
	for i := range 150 { // under the 2% distinct-value bound of 8192 rows
		wide = append(wide, fmt.Sprintf("%04d%s", i, strings.Repeat("w", 1000)))
	}
	large := coded(8192, wide)
	defer large.Free(mp)
	small := coded(500, []string{"AIR", "MAIL", "SHIP"})
	defer small.Free(mp)
	requireExact := func(t *testing.T, dst *Vector) {
		t.Helper()
		require.Equal(t, small.Length(), cap(dst.data))
		require.Equal(t, len(small.area), cap(dst.area))
		require.Equal(t, small.DictCodes(), dst.DictCodes())
	}

	t.Run("after a larger dictionary", func(t *testing.T) {
		dst := NewVec(*large.GetType(), mp)
		defer dst.Free(mp)
		ok, err := CopyDict(dst, large, mp)
		require.NoError(t, err)
		require.True(t, ok)
		dst.CleanOnlyData()
		before := mp.CurrNB()
		ok, err = CopyDict(dst, small, mp)
		require.NoError(t, err)
		require.True(t, ok)
		requireExact(t, dst)
		require.Less(t, mp.CurrNB(), before)
	})
	t.Run("after a flat block", func(t *testing.T) {
		dst := NewVec(*large.GetType(), mp)
		defer dst.Free(mp)
		for i := range 8192 {
			require.NoError(t, AppendBytes(dst, []byte(wide[i%len(wide)]), false, mp))
		}
		dst.CleanOnlyData()
		ok, err := CopyDict(dst, small, mp)
		require.NoError(t, err)
		require.True(t, ok)
		requireExact(t, dst)
	})
	t.Run("same size reuses", func(t *testing.T) {
		dst := NewVec(*small.GetType(), mp)
		defer dst.Free(mp)
		ok, err := CopyDict(dst, small, mp)
		require.NoError(t, err)
		require.True(t, ok)
		data, area := &dst.data[0], &dst.area[0]
		dst.CleanOnlyData()
		ok, err = CopyDict(dst, small, mp)
		require.NoError(t, err)
		require.True(t, ok)
		require.Same(t, data, &dst.data[0])
		require.Same(t, area, &dst.area[0])
	})
}
