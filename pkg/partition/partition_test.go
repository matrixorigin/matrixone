// Copyright 2022 Matrix Origin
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

package partition

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestPartition(t *testing.T) {
	mp := mpool.MustNewZero()
	v0 := vector.NewVec(types.T_int8.ToType(), mp)
	vector.AppendFixedList(v0, []int8{3, 4, 5, 6, 7, 8}, nil, mp)
	partitions := make([]int64, 2)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v0)
	require.Equal(t, []int64{0, 1}, partitions)
	v0.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v0)
	require.Equal(t, []int64{0, 1}, partitions)

	v1 := vector.NewVec(types.T_int16.ToType(), mp)
	vector.AppendFixedList(v1, []int16{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v1)
	require.Equal(t, []int64{0, 1}, partitions)
	v0.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v1)
	require.Equal(t, []int64{0, 1}, partitions)

	v2 := vector.NewVec(types.T_int32.ToType(), mp)
	vector.AppendFixedList(v2, []int32{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v2)
	require.Equal(t, []int64{0, 1}, partitions)
	v2.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v2)
	require.Equal(t, []int64{0, 1}, partitions)

	v3 := vector.NewVec(types.T_int64.ToType(), mp)
	vector.AppendFixedList(v3, []int64{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v3)
	require.Equal(t, []int64{0, 1}, partitions)
	v3.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v3)
	require.Equal(t, []int64{0, 1}, partitions)

	v4 := vector.NewVec(types.T_uint8.ToType(), mp)
	vector.AppendFixedList(v4, []uint8{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v4)
	require.Equal(t, []int64{0, 1}, partitions)
	v4.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v4)
	require.Equal(t, []int64{0, 1}, partitions)

	v5 := vector.NewVec(types.T_uint16.ToType(), mp)
	vector.AppendFixedList(v5, []uint16{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v5)
	require.Equal(t, []int64{0, 1}, partitions)
	v5.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v5)
	require.Equal(t, []int64{0, 1}, partitions)

	v6 := vector.NewVec(types.T_uint32.ToType(), mp)
	vector.AppendFixedList(v6, []uint32{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v6)
	require.Equal(t, []int64{0, 1}, partitions)
	v6.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v6)
	require.Equal(t, []int64{0, 1}, partitions)

	v7 := vector.NewVec(types.T_uint64.ToType(), mp)
	vector.AppendFixedList(v7, []uint64{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v7)
	require.Equal(t, []int64{0, 1}, partitions)
	v7.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v7)
	require.Equal(t, []int64{0, 1}, partitions)

	v8 := vector.NewVec(types.T_date.ToType(), mp)
	vector.AppendFixedList(v8, []types.Date{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v8)
	require.Equal(t, []int64{0, 1}, partitions)
	v8.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v8)
	require.Equal(t, []int64{0, 1}, partitions)

	v9 := vector.NewVec(types.T_float32.ToType(), mp)
	vector.AppendFixedList(v9, []float32{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v9)
	require.Equal(t, []int64{0, 1}, partitions)
	v9.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v9)
	require.Equal(t, []int64{0, 1}, partitions)

	v10 := vector.NewVec(types.T_float64.ToType(), mp)
	vector.AppendFixedList(v10, []float64{3, 4, 5, 6, 7, 8}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v10)
	require.Equal(t, []int64{0, 1}, partitions)
	v10.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v10)
	require.Equal(t, []int64{0, 1}, partitions)

	v11 := vector.NewVec(types.T_char.ToType(), mp)
	vector.AppendStringList(v11, []string{"hello", "Gut", "konichiwa", "nihao", "nihao", "nihao", "nihao"}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v10)
	require.Equal(t, []int64{0, 1}, partitions)
	v11.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v11)
	require.Equal(t, []int64{0, 1}, partitions)

	// Keep this vector-only package independent of process/service test fixtures.
	v12 := vector.NewVec(types.T_bit.ToType(), mp)
	defer v12.Free(mp)
	require.NoError(t, vector.AppendFixedList(v12, []uint64{3, 4, 5, 6, 7, 8}, nil, mp))
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v12)
	require.Equal(t, []int64{0, 1}, partitions)
	v12.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v12)
	require.Equal(t, []int64{0, 1}, partitions)

	v13 := vector.NewVec(types.T_blob.ToType(), mp)
	_ = vector.AppendStringList(v13, []string{"abc", "def", "xyz", "abc", "def", "xyz"}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v13)
	require.Equal(t, []int64{0, 1}, partitions)
	v13.GetNulls().Add(1)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v13)
	require.Equal(t, []int64{0, 1}, partitions)

	v14 := vector.NewVec(types.T_binary.ToType(), mp)
	_ = vector.AppendStringList(v14, []string{"abc", "def", "xyz", "abc", "def", "xyz"}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v14)
	require.Equal(t, []int64{0, 1}, partitions)

	v15 := vector.NewVec(types.T_varbinary.ToType(), mp)
	_ = vector.AppendStringList(v15, []string{"abc", "def", "xyz", "abc", "def", "xyz"}, nil, mp)
	Partition([]int64{1, 3, 5}, []bool{false, false, false}, partitions, v15)
	require.Equal(t, []int64{0, 1}, partitions)

}

func TestPartitionConstantKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	untyped := vector.NewConstNull(types.T_any.ToType(), 4, mp)
	defer untyped.Free(mp)
	typed := vector.NewConstNull(types.T_int32.ToType(), 4, mp)
	defer typed.Free(mp)
	value, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), 4, mp)
	require.NoError(t, err)
	defer value.Free(mp)

	for _, partition := range []struct {
		name string
		run  func([]int64, []bool, []int64, *vector.Vector) []int64
	}{{"group", Partition}, {"order", PartitionForOrder}} {
		t.Run(partition.name, func(t *testing.T) {
			for _, vec := range []*vector.Vector{untyped, typed, value} {
				require.Empty(t, partition.run(nil, nil, []int64{99}, vec))
				require.Equal(t, []int64{0}, partition.run([]int64{0}, []bool{false, true}, nil, vec))
				sels := []int64{3, 1, 0, 2}
				diffs := []bool{false, true, false, true}
				require.Equal(t, []int64{0, 1, 3}, partition.run(sels, diffs, []int64{99}, vec))
				require.Equal(t, []bool{true, true, false, true}, diffs)
			}
			unsupported := vector.NewVec(types.T_any.ToType(), mp)
			defer unsupported.Free(mp)
			unsupported.SetLength(1)
			func() {
				defer func() {
					err, ok := recover().(error)
					require.True(t, ok)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
				}()
				partition.run([]int64{0}, []bool{false}, nil, unsupported)
			}()
		})
	}
}

func TestPartitionForOrderTreatsNaNPayloadsAsPeers(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_float64.ToType(), mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendFixedList(vec, []float64{
		math.Copysign(0, -1), 0,
		math.Float64frombits(0x7ff8000000000001),
		math.Float64frombits(0x7ff8000000000002),
	}, nil, mp))
	sels := []int64{0, 1, 2, 3}

	identityDiffs := make([]bool, len(sels))
	require.Equal(t, []int64{0, 2, 3}, Partition(sels, identityDiffs, nil, vec))

	orderDiffs := make([]bool, len(sels))
	require.Equal(t, []int64{0, 2}, PartitionForOrder(sels, orderDiffs, nil, vec))
}

func TestPartitionForOrderUnicodeCollationPeers(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8MB4UnicodeCI), mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendStringList(vec, []string{"Z", "a", "A", "b"}, nil, mp))

	sels := []int64{1, 2, 3, 0}
	diffs := make([]bool, len(sels))
	require.Equal(t, []int64{0, 2, 3}, PartitionForOrder(sels, diffs, nil, vec))
}

func TestPartitionForOrderGeneralCIPeers(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8), mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendStringList(vec, []string{"A", "a", "b", "C", "c"}, nil, mp))

	sels := []int64{0, 1, 2, 3, 4}
	orderDiffs := make([]bool, len(sels))
	require.Equal(t, []int64{0, 2, 3}, PartitionForOrder(sels, orderDiffs, nil, vec),
		"utf8mb4_general_ci folds case for ORDER BY peers")

	// GROUP BY value identity keeps byte semantics; case-insensitive equality
	// is tracked separately from #31174.
	identityDiffs := make([]bool, len(sels))
	require.Equal(t, []int64{0, 1, 2, 3, 4}, Partition(sels, identityDiffs, nil, vec))
}

func TestPartitionForOrderKeepsBytePeersForBinaryCollation(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.NewWithCharset(types.T_varchar, 64, 0, types.CharsetUTF8MB4Bin), mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendStringList(vec, []string{"A", "a"}, nil, mp))

	sels := []int64{0, 1}
	diffs := make([]bool, len(sels))
	require.Equal(t, []int64{0, 1}, PartitionForOrder(sels, diffs, nil, vec))
}

func TestPartitionForOrderJSONNumericPeers(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_json.ToType(), mp)
	defer vec.Free(mp)
	for _, text := range []string{"1", "1.0", "2"} {
		value, err := bytejson.ParseFromString(text)
		require.NoError(t, err)
		encoded, err := value.Marshal()
		require.NoError(t, err)
		require.NoError(t, vector.AppendBytes(vec, encoded, false, mp))
	}

	sels := []int64{0, 1, 2}
	diffs := make([]bool, len(sels))
	require.Equal(t, []int64{0, 2}, PartitionForOrder(sels, diffs, nil, vec))
}

// TestPartitionAccumulatesDiffs verifies that successive Partition calls on
// the same diffs slice OR new boundaries on top of existing ones rather than
// overwriting them. This is the contract relied on by ORDER BY multi-key sort
// in pkg/sql/colexec/order/order.go::sortAndSend (and similarly by window).
//
// Regression test for issue #24248: ORDER BY a, b on rows where the primary
// key has adjacent NULLs would lose the secondary boundary because the
// "both NULL" case used to overwrite diffs[i] = false.
func TestPartitionAccumulatesDiffs(t *testing.T) {
	mp := mpool.MustNewZero()

	t.Run("fixed_width_null_null_preserves_prior_boundary", func(t *testing.T) {
		// Simulates the multi-key path in sortAndSend.
		// First key: int32 [1, 1, 2, 2] → boundary at indices 0 and 2.
		k1 := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(k1, []int32{1, 1, 2, 2}, nil, mp))

		// Second key: int32 with all NULLs → on its own would be one
		// partition, but it must NOT erase k1's boundaries.
		k2 := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(k2, []int32{0, 0, 0, 0},
			[]bool{true, true, true, true}, mp))

		sels := []int64{0, 1, 2, 3}
		ds := make([]bool, len(sels))
		ps := make([]int64, 0, 4)

		ps = Partition(sels, ds, ps, k1)
		require.Equal(t, []int64{0, 2}, ps)
		ps = Partition(sels, ds, ps, k2)
		require.Equal(t, []int64{0, 2}, ps,
			"both-NULL second key must not erase first key's boundary")
	})

	t.Run("fixed_width_const_preserves_prior_boundary", func(t *testing.T) {
		// First key: int32 [1, 1, 2, 2].
		k1 := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(k1, []int32{1, 1, 2, 2}, nil, mp))

		// Second key: const non-null. Must preserve k1's boundaries.
		k2, err := vector.NewConstFixed(types.T_int32.ToType(), int32(7), 4, mp)
		require.NoError(t, err)

		sels := []int64{0, 1, 2, 3}
		ds := make([]bool, len(sels))
		ps := make([]int64, 0, 4)

		ps = Partition(sels, ds, ps, k1)
		require.Equal(t, []int64{0, 2}, ps)
		ps = Partition(sels, ds, ps, k2)
		require.Equal(t, []int64{0, 2}, ps, "const second key must not collapse partitions")
	})

	for _, typ := range []types.T{types.T_any, types.T_int32} {
		t.Run(typ.String()+"_const_null_preserves_boundaries", func(t *testing.T) {
			k := vector.NewConstNull(typ.ToType(), 4, mp)
			defer k.Free(mp)
			sels := []int64{3, 0, 2, 1}
			diffs := []bool{false, false, true, false, true}
			require.Equal(t, []int64{0, 2}, Partition(sels, diffs, nil, k))
			require.Equal(t, []bool{true, false, true, false, true}, diffs)
			require.Equal(t, []int64{0, 2}, PartitionForOrder(sels, diffs, nil, k))
			require.Empty(t, Partition(nil, nil, []int64{7}, k))
			require.Equal(t, []int64{0}, PartitionForOrder(sels, make([]bool, 4), nil, k))
		})
	}

	t.Run("bytes_null_null_preserves_prior_boundary", func(t *testing.T) {
		k1 := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(k1, []int32{1, 1, 2, 2}, nil, mp))

		k2 := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendStringList(k2,
			[]string{"", "", "", ""},
			[]bool{true, true, true, true}, mp))

		sels := []int64{0, 1, 2, 3}
		ds := make([]bool, len(sels))
		ps := make([]int64, 0, 4)

		ps = Partition(sels, ds, ps, k1)
		require.Equal(t, []int64{0, 2}, ps)
		ps = Partition(sels, ds, ps, k2)
		require.Equal(t, []int64{0, 2}, ps,
			"both-NULL bytes second key must not erase first key's boundary")
	})

	t.Run("bytes_const_preserves_prior_boundary", func(t *testing.T) {
		k1 := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(k1, []int32{1, 1, 2, 2}, nil, mp))

		k2, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("x"), 4, mp)
		require.NoError(t, err)

		sels := []int64{0, 1, 2, 3}
		ds := make([]bool, len(sels))
		ps := make([]int64, 0, 4)

		ps = Partition(sels, ds, ps, k1)
		require.Equal(t, []int64{0, 2}, ps)
		ps = Partition(sels, ds, ps, k2)
		require.Equal(t, []int64{0, 2}, ps, "const bytes second key must not collapse")
	})

	t.Run("fixed_width_or_with_existing_diff", func(t *testing.T) {
		// Both keys contribute new boundaries; final partitioning is the union.
		k1 := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(k1, []int32{1, 1, 2, 2}, nil, mp))
		k2 := vector.NewVec(types.T_int32.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(k2, []int32{5, 6, 7, 7}, nil, mp))

		sels := []int64{0, 1, 2, 3}
		ds := make([]bool, len(sels))
		ps := make([]int64, 0, 4)

		ps = Partition(sels, ds, ps, k1)
		require.Equal(t, []int64{0, 2}, ps)
		ps = Partition(sels, ds, ps, k2)
		require.Equal(t, []int64{0, 1, 2}, ps)
	})
}

func TestPartitionJSONValueIdentity(t *testing.T) {
	mp := mpool.MustNewZero()

	jsonVec := func(values ...any) *vector.Vector {
		vec := vector.NewVec(types.T_json.ToType(), mp)
		for _, v := range values {
			if s, ok := v.(string); ok {
				bj, err := types.ParseStringToByteJson(s)
				require.NoError(t, err)
				data, err := bj.Marshal()
				require.NoError(t, err)
				require.NoError(t, vector.AppendBytes(vec, data, false, mp))
			} else {
				require.NoError(t, vector.AppendBytes(vec, nil, true, mp))
			}
		}
		return vec
	}

	run := func(vec *vector.Vector, n int) []int64 {
		sels := make([]int64, n)
		for i := range sels {
			sels[i] = int64(i)
		}
		diffs := make([]bool, n)
		partitions := make([]int64, 0, n)
		return Partition(sels, diffs, partitions, vec)
	}

	// JSON value identity: 1, 1.0 and a repeated 1 are one partition;
	// 2, 2.0 one partition; NULL forms its own trailing group.
	vec := jsonVec("1", "1.0", "1", "2", "2.0", nil)
	require.Equal(t, []int64{0, 3, 5}, run(vec, 6))

	// Objects compare by member semantics, arrays by element semantics:
	// {"a":1} equals {"a":1.0} and [1] equals [1.0], but an object never
	// equals an array.
	vec2 := jsonVec(`{"a":1}`, `{"a":1.0}`, `[1]`, `[1.0]`)
	require.Equal(t, []int64{0, 2}, run(vec2, 4))

	// Scoped change: non-JSON strings keep byte-identity partitioning.
	sv := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(sv, []byte("1"), false, mp))
	require.NoError(t, vector.AppendBytes(sv, []byte("1.0"), false, mp))
	require.Equal(t, []int64{0, 1}, run(sv, 2))
}

// Types without a case of their own are partitioned by their SQL order.
func TestPartitionGeometry(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, oid := range []types.T{types.T_geometry, types.T_geometry32} {
		v := vector.NewVec(oid.ToType(), mp)
		for _, val := range []string{"a", "a", "", "", "b"} {
			require.NoError(t, vector.AppendBytes(v, []byte(val), val == "", mp))
		}
		sels, diffs := []int64{2, 3, 0, 1, 4}, make([]bool, 5)
		require.Equal(t, []int64{0, 2, 4}, Partition(sels, diffs, nil, v))
		// boundaries of an earlier key stay
		require.Equal(t, []int64{0, 2, 3, 4}, PartitionForOrder(sels, []bool{true, false, false, true, false}, nil, v))
		require.Empty(t, Partition(nil, nil, nil, v))
		v.Free(mp)
	}
	require.Zero(t, mp.CurrNB())

	tuple := vector.NewVec(types.Type{Oid: types.T_tuple, Size: types.VarlenaSize}, mp)
	tuple.SetLength(1)
	require.Panics(t, func() { Partition([]int64{0}, make([]bool, 1), nil, tuple) })
}
