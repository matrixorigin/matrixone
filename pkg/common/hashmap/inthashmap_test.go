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
	"io"
	"math"
	"testing"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestLegacyIteratorFootprintExcludesTransactionalPlan(t *testing.T) {
	sliceSize := unsafe.Sizeof([]byte(nil))
	require.Equal(t,
		unsafe.Sizeof((*IntHashMap)(nil))+6*sliceSize,
		unsafe.Sizeof(intHashMapIterator{}))
	require.Equal(t,
		3*unsafe.Sizeof((*StrHashMap)(nil))+6*sliceSize+unsafe.Sizeof(hashtable.FilteredLookups{}),
		unsafe.Sizeof(strHashmapIterator{}))
}

func TestIntHashMapInexactBatchHash(t *testing.T) {
	hash, exact := hashtable.Int64BatchHash, hashtable.Int64BatchHashExact
	t.Cleanup(func() {
		hashtable.Int64BatchHash, hashtable.Int64BatchHashExact = hash, exact
	})
	hashtable.Int64BatchHashExact = false
	hashtable.Int64BatchHash = func(_ unsafe.Pointer, hashes *uint64, n int) {
		clear(unsafe.Slice(hashes, n))
	}

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	keys := vector.NewVec(types.T_int64.ToType(), mp)
	defer keys.Free(mp)
	require.NoError(t, vector.AppendFixedList(keys, []int64{0, -1, 0, 1 << 40}, nil, mp))
	vecs := []*vector.Vector{keys}
	t.Run("join", func(t *testing.T) {
		m, err := NewIntHashMap(false, mp)
		require.NoError(t, err)
		defer m.Free()
		it := m.NewIterator()
		_, _, err = it.Insert(0, 3, vecs)
		require.NoError(t, err)
		got, _, err := it.Find(0, 4, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 1, 0}, got)
	})
	for _, name := range []string{"group", "direct transfer"} {
		t.Run(name, func(t *testing.T) {
			m, err := NewIntHashMap(false, mp)
			require.NoError(t, err)
			defer m.Free()
			if name == "direct transfer" {
				require.NoError(t, m.EnableDirectIndex())
			}
			it := m.NewTransactionalIterator()
			var plan InsertPlan
			require.Equal(t, []uint64{1}, planAndCommit(t, m, it, &plan, 0, 1, vecs))
			require.Equal(t, []uint64{2, 1, 3}, planAndCommit(t, m, it, &plan, 1, 3, vecs))
			require.False(t, m.DirectIndexed())
			got, _, err := it.Find(0, 4, vecs)
			require.NoError(t, err)
			require.Equal(t, []uint64{1, 2, 1, 3}, got)
		})
	}
}

func TestIntHashMapRejectsJoinNaN(t *testing.T) {
	mp := mpool.MustNewZero()
	m, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	require.NoError(t, m.SetRejectNaN())
	defer func() {
		m.Free()
		require.Zero(t, mp.CurrNB())
	}()

	keys := vector.NewVec(types.T_float64.ToType(), mp)
	defer keys.Free(mp)
	require.NoError(t, vector.AppendFixed(keys, math.NaN(), false, mp))
	require.NoError(t, vector.AppendFixed(keys, float64(7), false, mp))

	values, zValues, err := m.NewIterator().Insert(0, 2, []*vector.Vector{keys})
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1}, values)
	require.Equal(t, []int64{1, 1}, zValues)

	encoded, err := m.MarshalBinary()
	require.NoError(t, err)
	restored := &IntHashMap{}
	require.NoError(t, restored.UnmarshalBinary(encoded, mp))
	defer restored.Free()
	require.True(t, restored.rejectNaN)

	values, zValues, err = restored.NewIterator().Find(0, 2, []*vector.Vector{keys})
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1}, values)
	require.Equal(t, []int64{1, 1}, zValues)

	constNaN, err := vector.NewConstFixed(types.T_float64.ToType(), math.NaN(), 2, mp)
	require.NoError(t, err)
	defer constNaN.Free(mp)
	values, zValues, err = restored.NewIterator().Find(
		0, 2, []*vector.Vector{constNaN},
	)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 0}, values)
	require.Equal(t, []int64{1, 1}, zValues)
}

func TestIntHashMapCharUsesPadSpaceEquality(t *testing.T) {
	mp := mpool.MustNewZero()
	m, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer func() {
		m.Free()
		require.Zero(t, mp.CurrNB())
	}()

	values := vector.NewVec(types.New(types.T_char, 4, 0), mp)
	defer values.Free(mp)
	for _, value := range []string{"a", "a ", "a  ", "b"} {
		require.NoError(t, vector.AppendBytes(values, []byte(value), false, mp))
	}

	groups, _, err := m.NewIterator().Insert(0, values.Length(), []*vector.Vector{values})
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 1, 1, 2}, groups)
	groups, _, err = m.NewIterator().Find(0, values.Length(), []*vector.Vector{values})
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 1, 1, 2}, groups)

	constant, err := vector.NewConstBytes(
		types.New(types.T_char, 4, 0), []byte("a "), 3, mp)
	require.NoError(t, err)
	defer constant.Free(mp)
	groups, _, err = m.NewIterator().Find(0, constant.Length(), []*vector.Vector{constant})
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 1, 1}, groups)
}

func TestIntHashMapPreviewInsertMatchesPublication(t *testing.T) {
	mp := mpool.MustNewZero()
	hashMap, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer func() {
		hashMap.Free()
		require.Zero(t, mp.CurrNB())
	}()

	existing := vector.NewVec(types.T_int32.ToType(), mp)
	input := vector.NewVec(types.T_int32.ToType(), mp)
	defer existing.Free(mp)
	defer input.Free(mp)
	require.NoError(t, vector.AppendFixed(existing, int32(7), false, mp))
	require.NoError(t, vector.AppendFixedList(
		input, []int32{7, 8, 8, 9}, nil, mp))

	iterator := hashMap.NewTransactionalIterator()
	_, _, err = iterator.Insert(0, 1, []*vector.Vector{existing})
	require.NoError(t, err)
	var plan InsertPlan
	err = iterator.PreviewInsert(
		0, input.Length(), []*vector.Vector{input},
		hashMap.GroupCount(), &plan)
	require.NoError(t, err)
	previewValues := append([]uint64(nil), plan.Values()...)
	require.Equal(t, []uint64{1, 2, 2, 3}, previewValues)
	require.Equal(t, []uint8{0, 1, 0, 1}, plan.Inserted())
	require.Equal(t, uint64(2), plan.NewGroups())
	require.Equal(t, uint64(1), hashMap.GroupCount())

	values, _, err := iterator.CommitPreview(&plan)
	require.NoError(t, err)
	require.Equal(t, previewValues, values)
	require.Equal(t, uint64(3), hashMap.GroupCount())

	err = iterator.PreviewInsert(
		0, input.Length(), []*vector.Vector{input},
		hashMap.GroupCount(), &plan)
	require.NoError(t, err)
	require.Zero(t, plan.NewGroups())
	plan.complete = false
	_, _, err = iterator.CommitPreview(&plan)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountInvariant)

	err = iterator.PreviewInsert(
		0, input.Length(), []*vector.Vector{input},
		hashMap.GroupCount(), &plan)
	require.NoError(t, err)
	values, _, err = iterator.CommitPreview(&plan)
	require.NoError(t, err)
	require.Equal(t, previewValues, values)
	require.Equal(t, uint64(3), hashMap.GroupCount())
}

func TestIntHashMapFlatAndConstKeysShareIdentity(t *testing.T) {
	t.Run("int32", func(t *testing.T) { testFlatAndConstHashKeys[int32](t, types.T_int32) })
	t.Run("bit", func(t *testing.T) { testFlatAndConstHashKeys[uint64](t, types.T_bit) })
	t.Run("int64", func(t *testing.T) { testFlatAndConstHashKeys[int64](t, types.T_int64) })
	t.Run("uint64", func(t *testing.T) { testFlatAndConstHashKeys[uint64](t, types.T_uint64) })
	t.Run("datetime", func(t *testing.T) { testFlatAndConstHashKeys[types.Datetime](t, types.T_datetime) })
	t.Run("decimal64", func(t *testing.T) { testFlatAndConstHashKeys[types.Decimal64](t, types.T_decimal64) })
	t.Run("time", func(t *testing.T) { testFlatAndConstHashKeys[types.Time](t, types.T_time) })
	t.Run("timestamp", func(t *testing.T) { testFlatAndConstHashKeys[types.Timestamp](t, types.T_timestamp) })
}

func testFlatAndConstHashKeys[T interface{ ~int32 | ~int64 | ~uint64 }](t *testing.T, oid types.T) {
	t.Helper()
	mp := mpool.MustNewZero()
	owner, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	t.Cleanup(func() {
		owner.Free()
		require.Zero(t, mp.CurrNB())
	})
	itr := owner.NewTransactionalIterator()
	for _, value := range []uint64{0, 1} {
		constant, err := vector.NewConstFixed(oid.ToType(), T(value), 1, mp)
		require.NoError(t, err)
		t.Cleanup(func() { constant.Free(mp) })
		_, _, err = itr.Insert(0, 1, []*vector.Vector{constant})
		require.NoError(t, err)
	}
	flat := vector.NewVec(oid.ToType(), mp)
	t.Cleanup(func() { flat.Free(mp) })
	sign := uint64(1) << (oid.TypeLen()*8 - 1)
	raw := []uint64{99, 0, math.MaxUint64, math.MaxUint64, sign, sign - 1, 1, 88}
	input := make([]T, len(raw))
	for i, value := range raw {
		input[i] = T(value)
	}
	require.NoError(t, vector.AppendFixedList(flat, input, nil, mp))
	vecs := []*vector.Vector{flat}
	var plan InsertPlan
	require.NoError(t, itr.PreviewInsert(1, 6, vecs, owner.GroupCount(), &plan))
	want := []uint64{1, 3, 3, 4, 5, 2}
	require.Equal(t, want, plan.Values())
	require.Equal(t, []uint8{0, 1, 0, 1, 1, 0}, plan.Inserted())
	require.Equal(t, uint64(2), owner.GroupCount())

	// Commit may resize and replan. It must use its own encoded hashes,
	// even if the caller changes the input vector after preview.
	data := vector.MustFixedColNoTypeCheck[T](flat)
	data[2] = 123
	before := owner.Size()
	require.NoError(t, owner.PreAlloc(1024))
	require.Greater(t, owner.Size(), before, "exercise replanning after table growth")
	values, _, err := itr.CommitPreview(&plan)
	require.NoError(t, err)
	require.Equal(t, want, values)
	data[2] = input[2]
	values, _, err = itr.Find(1, 6, vecs)
	require.NoError(t, err)
	require.Equal(t, want, values)

	// A borrowed window exposes the same logical keys from a shifted backing
	// slice; the fast path must use its local row coordinates.
	window, err := flat.WindowByLogicalRows(1, 7)
	require.NoError(t, err)
	t.Cleanup(func() { window.Free(mp) })
	values, _, err = itr.Find(0, 6, []*vector.Vector{window})
	require.NoError(t, err)
	require.Equal(t, want, values)

	// Skip only NULLs inside the requested slice.
	flat.GetNulls().Add(0)
	values, zValues, err := itr.Find(1, 6, vecs)
	require.NoError(t, err)
	require.Equal(t, want, values)
	require.Equal(t, []int64{1, 1, 1, 1, 1, 1}, zValues)
	flat.GetNulls().Add(3)
	_, zValues, err = itr.Find(1, 6, vecs)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 1, 0, 1, 1, 1}, zValues)
}

func TestIntHashMapPreviewInsertGrowsBeforePublication(t *testing.T) {
	mp := mpool.MustNewZero()
	hashMap, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer func() {
		hashMap.Free()
		require.Zero(t, mp.CurrNB())
	}()

	input := vector.NewVec(types.T_int32.ToType(), mp)
	defer input.Free(mp)
	values := make([]int32, UnitLimit)
	for i := range values {
		values[i] = int32(i + 1)
	}
	require.NoError(t, vector.AppendFixedList(input, values, nil, mp))
	iterator := hashMap.NewTransactionalIterator()
	var plan InsertPlan
	err = iterator.PreviewInsert(
		0, len(values), []*vector.Vector{input}, 0, &plan)
	require.NoError(t, err)
	preview := append([]uint64(nil), plan.Values()...)
	require.Equal(t, uint64(len(values)), plan.NewGroups())
	expected := make([]uint64, len(values))
	for i := range expected {
		expected[i] = uint64(i + 1)
	}
	require.Equal(t, expected, append([]uint64(nil), preview...))
	require.Zero(t, hashMap.GroupCount())

	published, _, err := iterator.CommitPreview(&plan)
	require.NoError(t, err)
	require.Equal(t, preview, published)
	require.Equal(t, uint64(len(values)), hashMap.GroupCount())
}

func TestNullableGroupsPreserveCollidingMasks(t *testing.T) {
	mp := mpool.MustNewZero()
	m, err := NewIntHashMap(true, mp)
	require.NoError(t, err)
	defer func() {
		m.Free()
		require.Zero(t, mp.CurrNB())
	}()
	v := vector.NewVec(types.T_uint64.ToType(), mp)
	defer v.Free(mp)
	// The non-NULL word cancels the mixer's mask term for a single NULL.
	// Equal hashes must not collapse the two keys, including after a resize.
	const collision = 0x9e3779b97f4a7c15
	require.NoError(t, vector.AppendFixedList(v, []uint64{7, collision, 0, 9, collision}, nil, mp))
	v.GetNulls().Add(0)
	v.GetNulls().Add(3)
	it := m.NewTransactionalIterator()
	var plan InsertPlan
	for _, added := range []uint64{3, 0} {
		base := m.GroupCount()
		require.NoError(t, PreviewNullableGroups(it, 0, v.Length(), []*vector.Vector{v}, base, &plan))
		require.Equal(t, added, plan.NewGroups())
		require.Equal(t, base, m.GroupCount())
		ids, _, err := it.CommitPreview(&plan)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 3, 1, 2}, ids)
		if added != 0 {
			require.NoError(t, m.PreAlloc(4096))
		}
	}
	hashes := m.FillNullableGroupHashes(make([]uint64, 3))
	require.Equal(t, hashes[0], hashes[1])
	buckets := make([]uint8, 3)
	m.FillNullableGroupBuckets(buckets, 3, 56)
	for i, h := range hashes {
		require.Equal(t, uint8(h*3>>56), buckets[i])
	}
}

func TestIntHashMapPreviewInsertRejectNaN(t *testing.T) {
	mp := mpool.MustNewZero()
	hashMap, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	require.NoError(t, hashMap.SetRejectNaN())
	defer func() {
		hashMap.Free()
		require.Zero(t, mp.CurrNB())
	}()
	input := vector.NewVec(types.T_float64.ToType(), mp)
	defer input.Free(mp)
	require.NoError(t, vector.AppendFixedList(input,
		[]float64{math.NaN(), 1, math.NaN()}, nil, mp))

	iterator := hashMap.NewTransactionalIterator()
	var plan InsertPlan
	err = iterator.PreviewInsert(
		0, input.Length(), []*vector.Vector{input}, 0, &plan)
	require.NoError(t, err)
	preview := append([]uint64(nil), plan.Values()...)
	require.Equal(t, []uint64{0, 1, 0}, append([]uint64(nil), preview...))
	require.Equal(t, []uint8{0, 1, 0}, plan.Inserted())
	require.Equal(t, uint64(1), plan.NewGroups())
	published, zValues, err := iterator.CommitPreview(&plan)
	require.NoError(t, err)
	require.Equal(t, preview, published)
	require.Equal(t, []int64{1, 1, 1}, append([]int64(nil), zValues...))
	require.Equal(t, uint64(1), hashMap.GroupCount())
}

func TestIntHashMapInsertPlanRejectsWrongOrInvalidatedIterator(t *testing.T) {
	mp := mpool.MustNewZero()
	first, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	second, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer func() {
		first.Free()
		second.Free()
		require.Zero(t, mp.CurrNB())
	}()

	input := vector.NewVec(types.T_int64.ToType(), mp)
	defer input.Free(mp)
	require.NoError(t, vector.AppendFixedList(input, []int64{7, 8}, nil, mp))
	vecs := []*vector.Vector{input}
	firstIterator := first.NewTransactionalIterator()
	secondIterator := second.NewTransactionalIterator()
	var plan InsertPlan
	require.NoError(t, firstIterator.PreviewInsert(0, 2, vecs, 0, &plan))
	_, _, err = secondIterator.CommitPreview(&plan)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountInvariant)
	require.Zero(t, first.GroupCount())
	require.Zero(t, second.GroupCount())

	_, _, err = firstIterator.Find(0, 2, vecs)
	require.NoError(t, err)
	_, _, err = firstIterator.CommitPreview(&plan)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountInvariant)
	require.Zero(t, first.GroupCount())

	require.NoError(t, firstIterator.PreviewInsert(0, 2, vecs, 0, &plan))
	_, _, err = firstIterator.CommitPreview(&plan)
	require.NoError(t, err)
	require.Equal(t, uint64(2), first.GroupCount())
}

func TestIntHashMap_Iterator(t *testing.T) {
	{
		m := mpool.MustNewZero()
		mp, err := NewIntHashMap(false, m)
		require.NoError(t, err)
		rowCount := 10
		vecs := []*vector.Vector{
			newVector(rowCount, types.T_int32.ToType(), m, false, []int32{
				-1, -1, -1, 2, 2, 2, 3, 3, 3, 4,
			}),
			newVector(rowCount, types.T_uint32.ToType(), m, false, []uint32{
				1, 1, 1, 2, 2, 2, 3, 3, 3, 4,
			}),
		}
		itr := mp.NewIterator()
		vs, _, err := itr.Insert(0, rowCount, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 1, 1, 2, 2, 2, 3, 3, 3, 4}, vs)
		vs, _, err = itr.Find(0, rowCount, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 1, 1, 2, 2, 2, 3, 3, 3, 4}, vs)
		for _, vec := range vecs {
			vec.Free(m)
		}
		mp.Free()
		require.Equal(t, int64(0), m.Stats().NumCurrBytes.Load())
	}
	{
		m := mpool.MustNewZero()
		mp, err := NewIntHashMap(true, m)
		require.NoError(t, err)
		ts := []types.Type{
			types.New(types.T_int8, 0, 0),
			types.New(types.T_int16, 0, 0),
		}
		vecs := newVectorsWithNull(ts, false, Rows, m)
		itr := mp.NewIterator()
		vs, _, err := itr.Insert(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 1, 3, 1, 4, 1, 5, 1, 6}, vs[:Rows])
		vs, _, err = itr.Find(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 1, 3, 1, 4, 1, 5, 1, 6}, vs[:Rows])
		for _, vec := range vecs {
			vec.Free(m)
		}
		mp.Free()
		require.Equal(t, int64(0), m.Stats().NumCurrBytes.Load())
	}
	{
		m := mpool.MustNewZero()
		mp, err := NewIntHashMap(true, m)
		require.NoError(t, err)
		ts := []types.Type{
			types.New(types.T_int64, 0, 0),
		}
		vecs := newVectorsWithNull(ts, false, Rows, m)
		itr := mp.NewIterator()
		vs, _, err := itr.Insert(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 1, 3, 1, 4, 1, 5, 1, 6}, vs[:Rows])
		vs, _, err = itr.Find(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 1, 3, 1, 4, 1, 5, 1, 6}, vs[:Rows])
		for _, vec := range vecs {
			vec.Free(m)
		}
		mp.Free()
		require.Equal(t, int64(0), m.Stats().NumCurrBytes.Load())
	}
	{
		m := mpool.MustNewZero()
		mp, err := NewIntHashMap(true, m)
		require.NoError(t, err)
		ts := []types.Type{
			types.New(types.T_char, 1, 0),
		}
		vecs := newVectorsWithNull(ts, false, Rows, m)
		itr := mp.NewIterator()
		vs, _, err := itr.Insert(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 1, 3, 1, 4, 1, 5, 1, 6}, vs[:Rows])
		vs, _, err = itr.Find(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 1, 3, 1, 4, 1, 5, 1, 6}, vs[:Rows])
		for _, vec := range vecs {
			vec.Free(m)
		}
		mp.Free()
		require.Equal(t, int64(0), m.Stats().NumCurrBytes.Load())
	}
	{
		m := mpool.MustNewZero()
		mp, err := NewIntHashMap(true, m)
		require.NoError(t, err)
		ts := []types.Type{
			types.New(types.T_char, 1, 0),
		}
		vecs := newVectors(ts, false, Rows, m)
		itr := mp.NewIterator()
		vs, _, err := itr.Insert(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, vs[:Rows])
		vs, _, err = itr.Find(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, vs[:Rows])
		for _, vec := range vecs {
			vec.Free(m)
		}
		mp.Free()
		require.Equal(t, int64(0), m.Stats().NumCurrBytes.Load())
	}
	{
		m := mpool.MustNewZero()
		mp, err := NewIntHashMap(false, m)
		require.NoError(t, err)
		ts := []types.Type{
			types.New(types.T_char, 1, 0),
		}
		vecs := newVectorsWithNull(ts, false, Rows, m)
		itr := mp.NewIterator()
		vs, _, err := itr.Insert(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{0, 1, 0, 2, 0, 3, 0, 4, 0, 5}, vs[:Rows])
		vs, _, err = itr.Find(0, Rows, vecs)
		require.NoError(t, err)
		require.Equal(t, []uint64{0, 1, 0, 2, 0, 3, 0, 4, 0, 5}, vs[:Rows])
		for _, vec := range vecs {
			vec.Free(m)
		}
		mp.Free()
		require.Equal(t, int64(0), m.Stats().NumCurrBytes.Load())
	}
}

func TestIntHashMap_MarshalUnmarshal(t *testing.T) {
	m := mpool.MustNewZero()
	defer func() {
		require.Equal(t, int64(0), m.Stats().NumCurrBytes.Load())
	}()

	t.Run("Empty Map", func(t *testing.T) {
		mp, err := NewIntHashMap(false, m)
		require.NoError(t, err)
		defer mp.Free()

		data, err := mp.MarshalBinary()
		require.NoError(t, err)

		unmarshaledMp := &IntHashMap{}
		err = unmarshaledMp.UnmarshalBinary(data, m)
		require.NoError(t, err)
		defer unmarshaledMp.Free()

		require.Equal(t, uint64(0), unmarshaledMp.GroupCount())
		require.Equal(t, mp.HasNull(), unmarshaledMp.HasNull())
	})

	t.Run("Single Element (No Nulls)", func(t *testing.T) {
		mp, err := NewIntHashMap(false, m)
		require.NoError(t, err)
		defer mp.Free()

		rowCount := 1
		vecs := []*vector.Vector{
			newVector(rowCount, types.T_int64.ToType(), m, false, []int64{12345}),
		}
		defer func() {
			for _, vec := range vecs {
				vec.Free(m)
			}
		}()

		itr := mp.NewIterator()
		vs, _, err := itr.Insert(0, rowCount, vecs)
		require.NoError(t, err)
		expectedMappedValue := vs
		expectedGroupCount := mp.GroupCount()

		data, err := mp.MarshalBinary()
		require.NoError(t, err)

		unmarshaledMp := &IntHashMap{}
		err = unmarshaledMp.UnmarshalBinary(data, m)
		require.NoError(t, err)
		defer unmarshaledMp.Free()

		require.Equal(t, expectedGroupCount, unmarshaledMp.GroupCount())
		require.Equal(t, mp.HasNull(), unmarshaledMp.HasNull())

		foundVs, _, err := unmarshaledMp.NewIterator().Find(0, rowCount, vecs)
		require.NoError(t, err)
		require.Equal(t, expectedMappedValue, foundVs)
	})

	t.Run("Multiple Elements (With Resize, With Nulls, Mixed Types)", func(t *testing.T) {
		mp, err := NewIntHashMap(true, m) // Test with nulls enabled
		require.NoError(t, err)
		defer mp.Free()

		numElements := 128
		ts := []types.Type{
			types.New(types.T_int32, 0, 0),
			types.New(types.T_uint32, 0, 0),
		}
		vecs := newVectorsWithNull(ts, true, numElements, m) // Random data with nulls
		defer func() {
			for _, vec := range vecs {
				vec.Free(m)
			}
		}()

		itr := mp.NewIterator()
		originalVs, originalZvs, err := itr.Insert(0, numElements, vecs)
		require.NoError(t, err)
		expectedGroupCount := mp.GroupCount()

		data, err := mp.MarshalBinary()
		require.NoError(t, err)

		unmarshaledMp := &IntHashMap{}
		err = unmarshaledMp.UnmarshalBinary(data, m)
		require.NoError(t, err)
		defer unmarshaledMp.Free()

		require.Equal(t, expectedGroupCount, unmarshaledMp.GroupCount())
		require.Equal(t, mp.HasNull(), unmarshaledMp.HasNull())

		foundVs, foundZvs, err := unmarshaledMp.NewIterator().Find(0, numElements, vecs)
		require.NoError(t, err)
		for i := 0; i < numElements; i++ {
			require.Equal(t, originalVs[i], foundVs[i], "Mismatch at index %d for mapped value", i)
			require.Equal(t, originalZvs[i], foundZvs[i], "Mismatch at index %d for zValue", i)
		}
	})

	t.Run("bad input", func(t *testing.T) {
		var m IntHashMap
		err := m.UnmarshalBinary(nil, nil)
		if err != io.EOF {
			t.Fatal()
		}
		err = m.UnmarshalBinary([]byte{1, 0}, nil)
		if err != io.ErrUnexpectedEOF {
			t.Fatalf("got %v", err)
		}
		err = m.UnmarshalBinary([]byte{1, 1, 2, 3, 4, 5, 6, 7, 8, 0}, nil)
		if err != io.ErrUnexpectedEOF {
			t.Fatalf("got %v", err)
		}
	})

}

// A preview is speculative until commit. An absent proposed group may occur
// more than once and precede the next accepted key. Its ID must never leak
// into the dense mapping, even if the same unit is retried.
func TestPreviewMatchedIntGroups(t *testing.T) {
	for _, direct := range []bool{false, true} {
		t.Run(map[bool]string{false: "hash", true: "direct"}[direct], func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer func() { require.Zero(t, mp.CurrNB()) }()
			g, err := NewIntHashMap(false, mp)
			require.NoError(t, err)
			defer g.Free()
			if direct {
				require.NoError(t, g.EnableDirectIndex())
			}
			b, err := NewIntHashMap(false, mp)
			require.NoError(t, err)
			defer b.Free()
			vec := vector.NewVec(types.T_int64.ToType(), mp)
			defer vec.Free(mp)
			for _, k := range []int64{7, 0, 9, 5, -11, 0, 7, -11, 9, 0, 4, 5, 7, 4, -11, 9, 7} {
				require.NoError(t, vector.AppendFixed(vec, k, false, mp))
			}
			v := []*vector.Vector{vec}
			group, build := g.NewTransactionalIterator(), b.NewIterator()
			_, _, err = build.Insert(0, 4, v)
			require.NoError(t, err)
			_, _, err = group.Insert(0, 1, v)
			require.NoError(t, err)
			var plan InsertPlan
			for range 2 {
				matched, missed, err := PreviewMatchedIntGroups(group, build, 4, 9, v, g.GroupCount(), &plan)
				require.NoError(t, err)
				require.Equal(t, 3, missed)
				require.Equal(t, []uint64{2, 3, 2, 4}, matched)
				require.Equal(t, uint64(1), g.GroupCount())
				require.Equal(t, uint64(3), plan.NewGroups())
				require.True(t, plan.complete, "space is available for all verified proposals")
				require.Equal(t, []uint64{0, 2, 1, 0, 3, 2, 0, 4, 1}, plan.Values())
				require.Equal(t, []uint8{0, 1, 0, 0, 1, 0, 0, 1, 0}, plan.Inserted())
			}
			ids, _, err := group.CommitPreview(&plan)
			require.NoError(t, err)
			require.Equal(t, []uint64{0, 2, 1, 0, 3, 2, 0, 4, 1}, ids)
			require.Equal(t, uint64(4), g.GroupCount())
			for _, tc := range []struct {
				start, missed int
				want          []uint64
			}{{13, 2, []uint64{0, 0}}, {15, 0, []uint64{3, 1}}, {0, 0, []uint64{1, 2, 3, 4}}} {
				_, missed, err := PreviewMatchedIntGroups(group, build, tc.start, len(tc.want), v, g.GroupCount(), &plan)
				require.NoError(t, err)
				require.Equal(t, tc.missed, missed)
				require.Zero(t, plan.NewGroups())
				ids, _, err = group.CommitPreview(&plan)
				require.NoError(t, err)
				require.Equal(t, tc.want, ids)
				require.Equal(t, uint64(4), g.GroupCount())
			}
		})
	}
}

func TestPreviewMatchedIntGroupsDirectMigration(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	g, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer g.Free()
	require.NoError(t, g.EnableDirectIndex())
	b, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer b.Free()
	k := vector.NewVec(types.T_uint64.ToType(), mp)
	defer k.Free(mp)
	require.NoError(t, vector.AppendFixedList(k, []uint64{0, 1 << 61, 42, 42, 42, 42, 0, 0, 1 << 61, 42, 0, 0, 42, 42}, nil, mp))
	vecs := []*vector.Vector{k}
	group, build := g.NewTransactionalIterator(), b.NewIterator()
	_, _, err = build.Insert(0, 2, vecs)
	require.NoError(t, err)
	var plan InsertPlan
	_, missed, err := PreviewMatchedIntGroups(group, build, 2, 12, vecs, 0, &plan)
	require.NoError(t, err)
	require.Equal(t, 7, missed)
	require.Equal(t, []uint64{0, 0, 0, 0, 1, 1, 2, 0, 1, 1, 0, 0}, plan.Values())
	require.Equal(t, []uint8{0, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0}, plan.Inserted())
	ids, _, err := group.CommitPreview(&plan)
	require.NoError(t, err)
	require.False(t, g.DirectIndexed())
	require.Equal(t, []uint64{0, 0, 0, 0, 1, 1, 2, 0, 1, 1, 0, 0}, ids)
	ids, _, err = group.Find(0, 3, vecs)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 0}, ids)
}

// The group table grows independently of the already-built index. The
// selection includes repeated rejected rows, collisions and arbitrary order.
func TestPreviewMatchedIntGroupsResize(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	group, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer group.Free()
	build, err := NewIntHashMap(false, mp)
	require.NoError(t, err)
	defer build.Free()
	g, b := group.NewTransactionalIterator(), build.NewIterator()
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	vecs := []*vector.Vector{v}
	const keys = 32 * UnitLimit
	for i := 0; i < keys; i++ {
		require.NoError(t, vector.AppendFixed(v, int64(keys-1-i), false, mp))
	}
	for i := 0; i < keys; i += UnitLimit {
		_, _, err = b.Insert(i, UnitLimit, vecs)
		require.NoError(t, err)
	}
	want := make(map[int64]uint64)
	var plan InsertPlan
	for start := 0; start < 2*keys; start += UnitLimit {
		out := make([]uint64, UnitLimit)
		missing := 0
		for j := range out {
			key := int64((start + j) * 1009 % (keys + keys/2))
			if j%11 == 0 {
				key = 1
			}
			if j%13 == 0 {
				key = -1
			}
			// Alternate scattered units and unequal runs. The runs start
			// with a resident key and mix new keys with repeated misses.
			if start/UnitLimit%2 == 1 && j < UnitLimit/2 {
				switch {
				case j < 17:
					key = 1
				case j < 43:
					key = -1
				case j < 68:
					key = int64(start / UnitLimit)
				case j < 93:
					key = -2
				default:
					key = int64(start / UnitLimit)
				}
			}
			require.NoError(t, vector.AppendFixed(v, key, false, mp))
			if key < 0 || key >= keys {
				missing++
				continue
			}
			if want[key] == 0 {
				want[key] = uint64(len(want) + 1)
			}
			out[j] = want[key]
		}
		_, missed, err := PreviewMatchedIntGroups(g, b, keys+start, UnitLimit, vecs, group.GroupCount(), &plan)
		require.NoError(t, err)
		require.Equal(t, missing, missed)
		require.Equal(t, out, plan.Values())
		require.NoError(t, group.PreAlloc(plan.NewGroups()))
		got, _, err := g.CommitPreview(&plan)
		require.NoError(t, err)
		require.Equal(t, out, got)
		require.EqualValues(t, len(want), group.GroupCount())
	}
}
