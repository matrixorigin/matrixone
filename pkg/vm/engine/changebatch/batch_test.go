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

package changebatch

import (
	"bytes"
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestInsertColumns(t *testing.T) {
	// The table ordinal includes rowid, the batch ordinal omits only rowid,
	// and the sink can omit more columns. These are three different spaces.
	hidden := &plan.ColDef{Name: catalog.CPrimaryKeyColName, Hidden: true}
	def := &plan.TableDef{
		Cols:          []*plan.ColDef{{Name: "a"}, {Name: "rid", Typ: plan.Type{Id: int32(types.T_Rowid)}}, {Name: "b"}, hidden, {Name: "tail"}},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"a", "b"}},
		Name2ColIndex: map[string]int32{hidden.Name: 3},
	}
	check := func(wantTS, wantPK int) {
		t.Helper()
		ts, pk, err := InsertColumns(def)
		require.NoError(t, err)
		require.Equal(t, wantTS, ts)
		require.Equal(t, wantPK, pk)
	}
	check(4, 2)
	def.Name2ColIndex[hidden.Name] = 2
	_, _, err := InsertColumns(def)
	require.ErrorContains(t, err, "mapping")
	def.Name2ColIndex = nil
	def.Cols[1] = &plan.ColDef{Name: catalog.Row_ID}
	check(4, 2)
	def.Cols[1] = hidden
	_, _, err = InsertColumns(def)
	require.ErrorContains(t, err, "duplicate primary key")
	def.Cols = []*plan.ColDef{{Name: "id"}, {Name: "value"}, {Name: "ts"}}
	def.Pkey = &plan.PrimaryKeyDef{Names: []string{"id"}}
	check(2, 0)
}

func testPool(t *testing.T) *mpool.MPool {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB())
	})
	return mp
}

func TestValidateKeys(t *testing.T) {
	mp := testPool(t)
	require.NoError(t, ValidateKeys(nil, 1, 0))
	bat := batch.NewWithSize(2)
	defer bat.Clean(mp)
	require.Error(t, ValidateKeys(bat, -1, 0))
	require.Error(t, ValidateKeys(bat, 1, 2))
	require.Error(t, ValidateKeys(bat, 1, 1))
	require.Error(t, ValidateKeys(bat, 1, 0))
	ts := vector.NewVec(types.T_TS.ToType(), mp)
	bat.Vecs[1] = ts
	require.Error(t, ValidateKeys(bat, 1, 0))
	pk := vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[0] = pk
	require.NoError(t, ValidateKeys(bat, 1, 0))
	require.Error(t, ValidateKeys(bat, 0, 1))
	for i := range 3 {
		require.NoError(t, vector.AppendFixed(pk, int32(i), false, mp))
	}
	bat.SetRowCount(3)
	require.Error(t, ValidateKeys(bat, 1, 0))
	commit := types.BuildTS(99, 0)
	for i := 1; i <= 3; i++ {
		require.NoError(t, vector.AppendFixed(ts, commit, false, mp))
		row := make([]any, 3)
		err := ReadRow(t.Context(), bat, 2, row, []int{1, 0, 1})
		if i == 2 {
			require.Error(t, ValidateKeys(bat, 1, 0))
			require.ErrorContains(t, err, "vector 1")
		} else {
			require.NoError(t, ValidateKeys(bat, 1, 0))
			require.NoError(t, err)
			require.Equal(t, []any{commit, int32(2), commit}, row)
			require.Error(t, ReadRow(t.Context(), bat, 3, row[:1], []int{1}))
		}
	}
	ts.SetNull(2)
	require.Error(t, ValidateKeys(bat, 1, 0))
	ts.Free(mp)
	bat.Vecs[1] = vector.NewConstNull(types.T_TS.ToType(), 3, mp)
	require.Error(t, ValidateKeys(bat, 1, 0))
	bat.Vecs[1].Free(mp)
	scalar, err := vector.NewConstFixed(types.T_TS.ToType(), commit, 3, mp)
	require.NoError(t, err)
	bat.Vecs[1] = scalar
	require.NoError(t, ValidateKeys(bat, 1, 0))
	bat.SetRowCount(2)
	require.Error(t, ValidateKeys(bat, 1, 0))
}

func TestReadRowProjection(t *testing.T) {
	mp := testPool(t)
	ctx := context.Background()
	var row []any
	func() {
		bat := batch.NewWithSize(6)
		defer bat.Clean(mp)
		val := vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[0] = val
		c, err := vector.NewConstFixed(types.T_int32.ToType(), int32(9), 1, mp)
		require.NoError(t, err)
		bat.Vecs[1] = c
		bat.Vecs[2] = vector.NewConstNull(types.T_geometry.ToType(), 2, mp)
		bat.Vecs[3] = vector.NewVec(types.T_varbinary.ToType(), mp)
		// A flat, untyped NULL column is not exportable via vector.ExportValue.
		bat.Vecs[4] = vector.NewVec(types.T_any.ToType(), mp)
		bat.Vecs[4].SetLength(2)
		bat.Vecs[4].SetNull(0)
		bat.Vecs[4].SetNull(1)
		// Leave the final unselected slot nil.
		for i := range 2 {
			require.NoError(t, vector.AppendFixed(val, int32(i+1), false, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[3], bytes.Repeat([]byte{byte(i + 10)}, 64), false, mp))
		}
		bat.SetRowCount(2)
		row = []any{nil, nil, "stale", nil, nil}
		mapping := []int{0, 1, 2, 3, 0}
		require.NoError(t, ReadRow(ctx, bat, 1, row, mapping))
		require.Equal(t, []int{0, 1, 2, 3, 0}, mapping)
		want := []any{int32(2), int32(9), nil, bytes.Repeat([]byte{11}, 64), int32(2)}
		require.Equal(t, want, row)
		prefix := make([]any, 4)
		require.NoError(t, ReadRow(ctx, bat, 1, prefix, nil))
		require.Equal(t, want[:4], prefix)
		// Exported values must survive both an overwrite and source release.
		clear(bat.Vecs[3].GetBytesAt(1))
		require.Equal(t, want, row)
		require.NoError(t, ReadRow(ctx, nil, -1, nil, []int{}))
		one := make([]any, 1)
		require.Error(t, ReadRow(ctx, nil, 0, one, nil))
		require.Error(t, ReadRow(ctx, bat, 0, one, []int{}))
		require.Error(t, ReadRow(ctx, bat, 0, make([]any, 7), nil))
		require.Error(t, ReadRow(ctx, bat, -1, one, nil))
		require.Error(t, ReadRow(ctx, bat, 2, one, nil))
		require.ErrorContains(t, ReadRow(ctx, bat, 0, one, []int{4}), "unsupported type")
		for _, i := range []int{-1, 5, 6} {
			require.Error(t, ReadRow(ctx, bat, 0, one, []int{i}))
		}
	}()
	require.Equal(t, bytes.Repeat([]byte{11}, 64), row[3])
}
