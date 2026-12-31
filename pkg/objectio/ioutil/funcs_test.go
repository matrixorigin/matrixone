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

package ioutil

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

func TestEvalDeleteMaskFromDNCreatedTombstonesAbortColumnCompatibility(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	blockID := types.Blockid{}
	rowIDs := vector.NewVec(objectio.RowidType, mp)
	commitTS := vector.NewVec(objectio.TSType, mp)
	for _, offset := range []uint32{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(rowIDs, types.NewRowid(&blockID, offset), false, mp))
		require.NoError(t, vector.AppendFixed(commitTS, types.BuildTS(1, 0), false, mp))
	}
	defer rowIDs.Free(mp)
	defer commitTS.Free(mp)

	t.Run("legacy checkpoint without abort column", func(t *testing.T) {
		abortColumn := vector.NewConstNull(types.T_bool.ToType(), 3, mp)
		defer abortColumn.Free(mp)

		rows, err := EvalDeleteMaskFromDNCreatedTombstones(
			rowIDs, commitTS, abortColumn, objectio.BlockObject{}, types.BuildTSForTest(2, 0), &blockID,
		)
		require.NoError(t, err)
		require.True(t, rows.IsValid())
		require.True(t, rows.Contains(1))
		require.True(t, rows.Contains(2))
		require.True(t, rows.Contains(3))
		rows.Release()
	})

	t.Run("current checkpoint with abort column", func(t *testing.T) {
		abortColumn := vector.NewVec(types.T_bool.ToType(), mp)
		for _, aborted := range []bool{false, true, false} {
			require.NoError(t, vector.AppendFixed(abortColumn, aborted, false, mp))
		}
		defer abortColumn.Free(mp)

		rows, err := EvalDeleteMaskFromDNCreatedTombstones(
			rowIDs, commitTS, abortColumn, objectio.BlockObject{}, types.BuildTSForTest(2, 0), &blockID,
		)
		require.NoError(t, err)
		require.True(t, rows.IsValid())
		require.True(t, rows.Contains(1))
		require.False(t, rows.Contains(2))
		require.True(t, rows.Contains(3))
		rows.Release()
	})

	t.Run("missing commit timestamp returns an error", func(t *testing.T) {
		missingCommitTS := vector.NewConstNull(types.T_TS.ToType(), 3, mp)
		abortColumn := vector.NewConstNull(types.T_bool.ToType(), 3, mp)
		defer missingCommitTS.Free(mp)
		defer abortColumn.Free(mp)

		rows, err := EvalDeleteMaskFromDNCreatedTombstones(
			rowIDs, missingCommitTS, abortColumn, objectio.BlockObject{}, types.BuildTSForTest(2, 0), &blockID,
		)
		require.ErrorContains(t, err, "commit-ts column is unavailable")
		require.False(t, rows.IsValid())
	})
}

func TestValidateTombstoneCommitTSColumn(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	valid := vector.NewVec(types.T_TS.ToType(), mp)
	for i := int64(1); i <= 3; i++ {
		require.NoError(t, vector.AppendFixed(valid, types.BuildTS(i, 0), false, mp))
	}
	column, err := ValidateTombstoneCommitTSColumn(3, valid)
	require.NoError(t, err)
	require.True(t, column.IsPresent())
	require.Equal(t, types.BuildTS(1, 0), column.At(0))
	require.Equal(t, types.BuildTS(3, 0), column.At(2))
	valid.Free(mp)

	missing := vector.NewConstNull(types.T_TS.ToType(), 3, mp)
	_, err = ValidateTombstoneCommitTSColumn(3, missing)
	require.ErrorContains(t, err, "unavailable")
	missing.Free(mp)

	partial := vector.NewVec(types.T_TS.ToType(), mp)
	require.NoError(t, vector.AppendFixed(partial, types.BuildTS(1, 0), false, mp))
	_, err = ValidateTombstoneCommitTSColumn(3, partial)
	require.ErrorContains(t, err, "1 rows, expected 3")
	partial.Free(mp)

	shortBacking := vector.NewVec(types.T_TS.ToType(), mp)
	require.NoError(t, vector.AppendFixed(shortBacking, types.BuildTS(1, 0), false, mp))
	shortBacking.SetLength(3)
	_, err = ValidateTombstoneCommitTSColumn(3, shortBacking)
	require.ErrorContains(t, err, "backing bytes")
	shortBacking.Free(mp)

	nullCommitTS := vector.NewVec(types.T_TS.ToType(), mp)
	require.NoError(t, vector.AppendFixed(nullCommitTS, types.BuildTS(1, 0), true, mp))
	_, err = ValidateTombstoneCommitTSColumn(1, nullCommitTS)
	require.ErrorContains(t, err, "contains null rows")
	nullCommitTS.Free(mp)

	wrongType := vector.NewVec(types.T_int64.ToType(), mp)
	_, err = ValidateTombstoneCommitTSColumn(0, wrongType)
	require.ErrorContains(t, err, "expected TS")
	wrongType.Free(mp)

	constant, err := vector.NewConstFixed(types.T_TS.ToType(), types.BuildTS(1, 0), 3, mp)
	require.NoError(t, err)
	column, err = ValidateTombstoneCommitTSColumn(3, constant)
	require.NoError(t, err)
	require.True(t, column.IsPresent())
	require.Equal(t, types.BuildTS(1, 0), column.At(0))
	require.Equal(t, types.BuildTS(1, 0), column.At(2))
	constant.Free(mp)
}

func TestValidateTombstoneAbortColumn(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	legacy := vector.NewConstNull(types.T_bool.ToType(), 3, mp)
	column, err := ValidateTombstoneAbortColumn(3, legacy)
	require.NoError(t, err)
	require.False(t, column.IsPresent())
	legacy.Free(mp)

	partial := vector.NewVec(types.T_bool.ToType(), mp)
	require.NoError(t, vector.AppendFixed(partial, true, false, mp))
	_, err = ValidateTombstoneAbortColumn(3, partial)
	require.Error(t, err)
	partial.Free(mp)

	wrongType := vector.NewVec(types.T_int8.ToType(), mp)
	_, err = ValidateTombstoneAbortColumn(3, wrongType)
	require.Error(t, err)
	wrongType.Free(mp)

	nullAbort := vector.NewVec(types.T_bool.ToType(), mp)
	require.NoError(t, vector.AppendFixed(nullAbort, false, true, mp))
	_, err = ValidateTombstoneAbortColumn(1, nullAbort)
	require.Error(t, err)
	nullAbort.Free(mp)

	constAbort, err := vector.NewConstFixed(types.T_bool.ToType(), true, 3, mp)
	require.NoError(t, err)
	column, err = ValidateTombstoneAbortColumn(3, constAbort)
	require.NoError(t, err)
	require.True(t, column.IsPresent())
	require.True(t, column.IsAborted(0))
	require.True(t, column.IsAborted(2))
	constAbort.Free(mp)

	constNull := vector.NewConstNull(types.T_bool.ToType(), 3, mp)
	column, err = ValidateTombstoneAbortColumn(3, constNull)
	require.NoError(t, err)
	require.False(t, column.IsPresent())
	constNull.Free(mp)

	empty := vector.NewVec(types.T_bool.ToType(), mp)
	_, err = ValidateTombstoneAbortColumn(3, empty)
	require.Error(t, err)
	empty.Free(mp)
}

func TestTombstoneLookup(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	data := batch.NewWithTypes([]types.Type{objectio.RowidType, objectio.TSType, types.T_bool.ToType()}, mp)
	defer data.Clean(mp)
	var first, second types.Blockid
	second[0] = 1
	id := func(n uint32) types.Rowid { return types.NewRowid(&first, n) }
	other := types.NewRowid(&second, 1)
	// The same row can occur several times. Neither an aborted nor a
	// future version decides visibility of the rest of the equal range.
	for _, d := range []struct {
		row     types.Rowid
		ts      int64
		aborted bool
	}{
		{id(1), 1, true}, {id(1), 7, false}, {id(1), 5, false},
		{id(255), 6, false}, {id(256), 4, true},
		{id(65536), 1, false}, {other, 8, false},
	} {
		require.NoError(t, vector.AppendFixed(data.Vecs[0], d.row, false, mp))
		require.NoError(t, vector.AppendFixed(data.Vecs[1], types.BuildTS(d.ts, 0), false, mp))
		require.NoError(t, vector.AppendFixed(data.Vecs[2], d.aborted, false, mp))
	}
	data.SetRowCount(data.Vecs[0].Length())
	tn, err := NewTombstoneLookup(data, false)
	require.NoError(t, err)
	cn, err := NewTombstoneLookup(&batch.Batch{Vecs: data.Vecs[:1]}, true)
	require.NoError(t, err)
	snapshot := types.BuildTS(5, 0)
	for _, tc := range []struct {
		row    types.Rowid
		tn, cn bool
	}{
		{other, false, true}, {id(0), false, false}, {id(1), true, true},
		{id(2), false, false}, {id(256), false, true}, {id(255), false, true},
		{id(65536), true, true}, {types.NewRowid(&second, 2), false, false},
	} {
		require.Equal(t, tc.tn, tn.IsDeleted(&tc.row, &snapshot))
		require.Equal(t, tc.cn, cn.IsDeleted(&tc.row, &snapshot))
	}
}

func BenchmarkTombstoneLookup(b *testing.B) {
	var block types.Blockid
	rows := make([]types.Rowid, objectio.BlockMaxRows)
	for i := range rows {
		rows[i] = types.NewRowid(&block, uint32(2*i))
	}
	lookup := TombstoneLookup{rows: rows}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		row := types.NewRowid(&block, uint32(i%(2*len(rows))))
		if lookup.IsDeleted(&row, nil) != (i%2 == 0) {
			b.Fatal("unexpected tombstone match")
		}
	}
}
