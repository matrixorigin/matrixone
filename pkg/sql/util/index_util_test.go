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

package util

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestBuildIndexTableName(t *testing.T) {
	tests := []struct {
		indexNames     string
		uniques        bool
		indexTableName string
	}{
		{
			indexNames:     "a",
			uniques:        true,
			indexTableName: catalog.PrefixIndexTableName + "unique_",
		},
		{
			indexNames:     "b",
			uniques:        false,
			indexTableName: catalog.PrefixIndexTableName + "secondary_",
		},
	}
	for _, test := range tests {
		unique := test.uniques
		ctx := context.TODO()
		indexTableName, err := BuildIndexTableName(ctx, unique)
		require.Equal(t, indexTableName[:len(test.indexTableName)], test.indexTableName)
		require.Equal(t, err, nil)
	}
}

func TestBuildIndexBatch(t *testing.T) {
	for _, tc := range []struct {
		typ    types.T
		values any
	}{
		{types.T_int64, []int64{10, 11, 12}},
		{types.T_uint32, []uint32{1, 2, 3}},
		{types.T_float64, []float64{math.Copysign(0, -1), 1, 13}},
		{types.T_date, []types.Date{100, 200, 300}},
		{types.T_array_float32, [][]float32{{1, 2, 3, 4, 5}, {2, 3, 4, 5, 6}, {3, 4, 5, 6, 7}}},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			mp := proc.Mp()
			in := batch.NewWithSize(2)
			defer in.Clean(mp)
			in.Vecs[0] = testutil.NewVector(3, types.T_int64.ToType(), mp, false, []int64{10, 20, 30})
			in.Vecs[1] = testutil.NewVector(3, tc.typ.ToType(), mp, false, tc.values)
			in.SetRowCount(3)
			var packers PackerList
			defer packers.Free()
			for _, parts := range [][]int32{{1}, {1, 0}} {
				out := batch.NewWithSize(2)
				defer out.Clean(mp)
				keyType := tc.typ.ToType()
				if len(parts) > 1 {
					keyType = types.T_varchar.ToType()
				}
				out.Vecs[0] = vector.NewVec(keyType)
				out.Vecs[1] = vector.NewVec(types.T_int64.ToType())
				want := in.Vecs[1]
				if len(parts) > 1 {
					var err error
					want, err = function.RunFunctionDirectly(proc, function.SerialFunctionEncodeID, []*vector.Vector{in.Vecs[1], in.Vecs[0]}, 3)
					require.NoError(t, err)
					defer want.Free(mp)
				}
				for _, keep := range [][]int{{0, 1, 2}, {0, 2}} {
					out.CleanOnlyData()
					if len(keep) == 2 {
						in.Vecs[1].SetNull(1)
					}
					require.NoError(t, BuildIndexBatch(in, out, parts, 0, &packers, true, proc))
					require.Equal(t, len(keep), out.RowCount())
					for i, row := range keep {
						require.Equal(t, want.GetRawBytesAt(row), out.Vecs[0].GetRawBytesAt(i))
						require.Equal(t, in.Vecs[0].GetRawBytesAt(row), out.Vecs[1].GetRawBytesAt(i))
					}
				}
				in.Vecs[1].GetNulls().Clear()
			}
		})
	}
}

func TestCompoundIndexTupleAlignment(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	mp := proc.Mp()
	const n = 4
	in := batch.NewWithSize(5)
	defer in.Clean(mp)
	var err error
	in.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), int64(42), n, mp)
	require.NoError(t, err)
	in.Vecs[1] = vector.NewVec(types.T_uuid.ToType())
	in.Vecs[2], err = vector.NewConstBytes(types.T_varchar.ToType(), []byte("x\x00y"), n, mp)
	require.NoError(t, err)
	in.Vecs[3] = vector.NewVec(types.T_int64.ToType())
	in.Vecs[4] = vector.NewVec(types.T_Rowid.ToType())
	for i := range n {
		require.NoError(t, vector.AppendFixed(in.Vecs[1], types.Uuid{byte(i + 1)}, i == 1, mp))
		require.NoError(t, vector.AppendFixed(in.Vecs[3], int64(100+i), false, mp))
		require.NoError(t, vector.AppendFixed(in.Vecs[4], types.Rowid{byte(20 + i)}, false, mp))
	}
	in.SetRowCount(n)
	out := batch.NewWithSize(3)
	defer out.Clean(mp)
	out.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
	out.Vecs[1] = vector.NewVec(types.T_int64.ToType())
	out.Vecs[2] = vector.NewVec(types.T_Rowid.ToType())
	var packers PackerList
	defer packers.Free()
	check := func(unique bool, keep ...int) {
		t.Helper()
		out.CleanOnlyData()
		require.NoError(t, BuildIndexBatch(in, out, []int32{0, 1, 2}, 3, &packers, unique, proc))
		require.Equal(t, len(keep), out.RowCount())
		id := function.SerialFullFunctionEncodeID
		if unique {
			id = function.SerialFunctionEncodeID
		}
		want, err := function.RunFunctionDirectly(proc, id, in.Vecs[:3], n)
		require.NoError(t, err)
		defer want.Free(mp)
		for i, row := range keep {
			require.Equal(t, want.GetBytesAt(row), out.Vecs[0].GetBytesAt(i))
			require.Equal(t, in.Vecs[3].GetRawBytesAt(row), out.Vecs[1].GetRawBytesAt(i))
			require.Equal(t, in.Vecs[4].GetRawBytesAt(row), out.Vecs[2].GetRawBytesAt(i))
		}
	}
	check(true, 0, 2, 3)
	check(false, 0, 1, 2, 3)
	in.Vecs[1].GetNulls().Clear()
	check(true, 0, 1, 2, 3)
	require.NoError(t, vector.SetConstNull(in.Vecs[0], n, mp))
	check(true)
	check(false, 0, 1, 2, 3)
}

func TestTuplePackersRecoverAfterInvalidComponent(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer mpool.DeleteMPool(proc.Mp())
	defer proc.Free()
	mp := proc.Mp()
	v := testutil.NewVector(2, types.T_int64.ToType(), mp, false, []int64{7, 8})
	defer v.Free(mp)
	invalid := vector.NewVec(types.T_Rowid.ToType())
	defer invalid.Free(mp)
	var packers PackerList
	defer packers.Free()
	for i := range 2 {
		require.NoError(t, vector.AppendFixed(invalid, types.Rowid{byte(i)}, false, mp))
		_, _, err := XXHashVectors([]*vector.Vector{v, invalid}, proc, &packers, nil)
		require.Error(t, err)
		for _, p := range packers.ps {
			require.Empty(t, p.GetBuf())
		}
	}
}

func TestUniqueIndexDecimal256(t *testing.T) {
	values := []types.Decimal256{
		(types.Decimal256{B0_63: 1}).Minus(),
		{B128_191: 1}, {}, {B192_255: 1}, {B64_127: 1},
	}
	for _, nullable := range []bool{false, true} {
		name := "without_null"
		if nullable {
			name = "mixed_null"
		}
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			decimal := vector.NewVec(types.New(types.T_decimal256, 65, 2))
			defer decimal.Free(proc.Mp())
			require.NoError(t, vector.AppendFixedList(decimal, values, nil, proc.Mp()))
			other := vector.NewVec(types.T_int64.ToType())
			defer other.Free(proc.Mp())
			require.NoError(t, vector.AppendFixedList(other, []int64{7, 7, 7, 7, 7}, nil, proc.Mp()))
			kept := []int{0, 1, 2, 3, 4}
			if nullable {
				decimal.GetNulls().Add(2)
				other.GetNulls().Add(4)
				kept = []int{0, 1, 3}
			}
			out := vector.NewVec(types.T_varchar.ToType())
			defer out.Free(proc.Mp())
			var packers PackerList
			defer packers.Free()
			removed := new(nulls.Nulls)
			err := serializeIndex([]*vector.Vector{decimal, other}, out, proc, &packers, removed)
			require.NoError(t, err)
			require.Equal(t, len(kept), out.Length())
			for i := range values {
				require.Equal(t, nullable && (i == 2 || i == 4), removed.Contains(uint64(i)))
			}
			for i, sourceRow := range kept {
				tuple, schema, err := types.UnpackWithSchema(out.GetBytesAt(i))
				require.NoError(t, err)
				require.Equal(t, []types.T{types.T_decimal256, types.T_int64}, schema)
				require.Equal(t, types.Tuple{values[sourceRow], int64(7)}, tuple)
				for j := 0; j < i; j++ {
					require.NotEqual(t, out.GetBytesAt(j), out.GetBytesAt(i), "distinct decimal components must not collapse to the same unique key")
				}
			}
		})
	}
}

func TestIndexOwnerSelection(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	in := batch.NewWithSize(2)
	defer in.Clean(mp)
	keys := []types.Decimal256{(types.Decimal256{B0_63: 1}).Minus(), {B128_191: 1}, {}, {B192_255: 1}}
	owners := []types.Decimal256{{B128_191: 1}, {B128_191: 2}, {B128_191: 3}, {B128_191: 4}}
	in.Vecs[0] = vector.NewVec(types.New(types.T_decimal256, 65, 2))
	in.Vecs[1] = vector.NewVec(types.New(types.T_decimal256, 65, 0))
	require.NoError(t, vector.AppendFixedList(in.Vecs[0], keys, nil, mp))
	require.NoError(t, vector.AppendFixedList(in.Vecs[1], owners, nil, mp))
	in.SetRowCount(len(keys))
	out := batch.NewWithSize(2)
	defer out.Clean(mp)
	for i, v := range in.Vecs {
		out.Vecs[i] = vector.NewVec(*v.GetType())
	}
	check := func(wantKeys, wantOwners []types.Decimal256) {
		t.Helper()
		out.CleanOnlyData()
		require.NoError(t, BuildIndexBatch(in, out, []int32{0}, 1, nil, true, proc))
		require.Equal(t, len(wantKeys), out.RowCount())
		for i, want := range [][]types.Decimal256{wantKeys, wantOwners} {
			v := out.Vecs[i]
			require.Equal(t, *in.Vecs[i].GetType(), *v.GetType())
			require.False(t, v.HasNull())
			require.Equal(t, len(want), v.Length())
			if len(want) > 0 {
				require.Equal(t, want, vector.MustFixedColNoTypeCheck[types.Decimal256](v))
			}
		}
	}
	check(keys, owners)
	in.Vecs[0].GetNulls().Add(0, 2)
	check([]types.Decimal256{keys[1], keys[3]}, []types.Decimal256{owners[1], owners[3]})
	in.Vecs[0].Free(mp)
	in.Vecs[0] = vector.NewConstNull(types.New(types.T_decimal256, 65, 2), len(keys), mp)
	check(nil, nil)
}

func TestIsIndexTableName(t *testing.T) {
	tests := []struct {
		name      string
		tableName string
		expected  bool
	}{
		{
			name:      "test01",
			tableName: "__mo_index_unique_c1d278ec-bfd6-11ed-9e9d-000c29203f30",
			expected:  true,
		},
		{
			name:      "test02",
			tableName: "something_random",
			expected:  false,
		},
		{
			name:      "test03",
			tableName: "",
			expected:  false,
		},
		{
			name:      "test04",
			tableName: "normal_table_001",
			expected:  false,
		},
		{
			name:      "test05",
			tableName: "__mo_index_unique_c1d278ec-bfd6",
			expected:  false,
		},
		{
			name:      "test06",
			tableName: "secondary_idx_5678",
			expected:  false,
		},
		{
			name:      "test07",
			tableName: "__mo_index_secondary_c1d278ec-bfd6-11ed-9e9d-000c29203f30",
			expected:  true,
		},
		{
			name:      "test08",
			tableName: "__mo_index_secondary_c1d278ec-bfd6-11ed-9e9d",
			expected:  false,
		},
		{
			name:      "test09",
			tableName: "__mo_index_unique_",
			expected:  false,
		},
		{
			name:      "test10",
			tableName: "__mo_index_secondary_",
			expected:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsIndexTableName(tt.tableName)
			if result != tt.expected {
				t.Errorf("IsIndexTableName(%s) = %v, expected %v", tt.tableName, result, tt.expected)
			}
		})
	}
}

func TestXXHashVectors(t *testing.T) {
	proc := testutil.NewProcess(t)

	vecs1 := []*vector.Vector{
		testutil.NewVector(3, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2, 3}),
		testutil.NewVector(3, types.T_varchar.ToType(), proc.Mp(), false, []string{"1", "2", "3"}),
		testutil.NewVector(3, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2, 3}),
	}

	vecs2 := []*vector.Vector{
		testutil.NewVector(3, types.T_int64.ToType(), proc.Mp(), false, []int64{4, 5, 6}),
		testutil.NewVector(3, types.T_varchar.ToType(), proc.Mp(), false, []string{"4", "5", "6"}),
		testutil.NewVector(3, types.T_int64.ToType(), proc.Mp(), false, []int64{4, 5, 6}),
	}

	vecs3 := []*vector.Vector{
		testutil.NewVector(6, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2, 3, 4, 5, 6}),
		testutil.NewVector(6, types.T_varchar.ToType(), proc.Mp(), false, []string{"1", "2", "3", "4", "5", "6"}),
		testutil.NewVector(6, types.T_int64.ToType(), proc.Mp(), false, []int64{1, 2, 3, 4, 5, 6}),
	}

	var packers PackerList

	hashCode1, rowCount1, err := XXHashVectors(vecs1, proc, &packers, nil)
	require.NoError(t, err)
	require.Equal(t, 3, rowCount1)
	require.Equal(t, 3, len(hashCode1))

	hashCode2, rowCount2, err := XXHashVectors(vecs2, proc, &packers, nil)
	require.NoError(t, err)
	require.Equal(t, 3, rowCount2)
	require.Equal(t, 3, len(hashCode2))

	hashCode3, rowCount3, err := XXHashVectors(vecs3, proc, &packers, nil)
	require.NoError(t, err)
	require.Equal(t, 6, rowCount3)
	require.Equal(t, 6, len(hashCode3))

	require.Equal(t, hashCode1, hashCode3[:3])
	require.Equal(t, hashCode2, hashCode3[3:])
}
