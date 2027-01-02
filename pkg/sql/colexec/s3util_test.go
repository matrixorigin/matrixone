// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package colexec

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/vm/process"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/mergeutil"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestSortKey(t *testing.T) {
	proc := testutil.NewProc(t)
	proc.Ctx = context.TODO()
	batch1 := &batch.Batch{
		Vecs: []*vector.Vector{
			testutil.MakeUint16Vector([]uint16{1, 2, 0}, nil, proc.Mp()),
		},
	}
	batch1.SetRowCount(3)
	err := SortByKey(proc, batch1, 0, false, proc.Mp())
	require.NoError(t, err)
	cols := vector.ExpandFixedCol[uint16](batch1.Vecs[0])
	for i := range cols {
		require.Equal(t, int(cols[i]), i)
	}

	batch2 := &batch.Batch{
		Vecs: []*vector.Vector{
			testutil.MakeTextVector([]string{"b", "a", "c"}, nil, proc.Mp()),
		},
	}
	batch2.SetRowCount(3)
	res := []string{"a", "b", "c"}
	err = SortByKey(proc, batch2, 0, false, proc.Mp())
	require.NoError(t, err)
	cols2 := vector.ExpandStrCol(batch2.Vecs[0])
	for i := range cols {
		require.Equal(t, cols2[i], res[i])
	}
}

func TestSetStatsCNCreated(t *testing.T) {
	proc := testutil.NewProc(t)
	ctx := proc.Ctx

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), proc.Mp())
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), proc.Mp())

	for i := 0; i < 100; i++ {
		row := types.RandomRowid()
		err := vector.AppendFixed[types.Rowid](bat.Vecs[0], row, false, proc.GetMPool())
		require.NoError(t, err)

		err = vector.AppendFixed[int32](bat.Vecs[1], int32(i), false, proc.GetMPool())
		require.NoError(t, err)
	}
	bat.SetRowCount(100)

	fs, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
	require.NoError(t, err)

	s3writer := NewCNS3TombstoneWriter(proc.Mp(), fs, types.T_int32.ToType(), -1)

	err = s3writer.Write(ctx, bat)
	require.NoError(t, err)

	stats, err := s3writer.Sync(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, len(stats))

	require.True(t, stats[0].GetCNCreated())
	require.Equal(t, uint32(1), stats[0].BlkCnt())
	require.Equal(t, uint32(bat.Vecs[0].Length()), stats[0].Rows())

}

func TestMergeSortBatches(t *testing.T) {
	pool, err := mpool.NewMPool("", mpool.GB, mpool.NoFixed)
	require.NoError(t, err)
	var restult *batch.Batch
	sinker := func(bat *batch.Batch) (*batch.Batch, error) {
		var err2 error
		if restult != nil {
			restult.Clean(pool)
		}
		restult, err2 = bat.Dup(pool)
		bat.CleanOnlyData()
		return bat, err2
	}
	// Test bool
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_bool.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], true, false, pool)
		vector.AppendFixed(bat2.Vecs[1], false, false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{1, 2}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []bool{false, true}, vector.MustFixedColWithTypeCheck[bool](restult.Vecs[1]))
	}
	// Test int8
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_int8.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], int8(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], int8(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []int8{1, 2}, vector.MustFixedColWithTypeCheck[int8](restult.Vecs[1]))
	}
	// Test int16
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_int16.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], int16(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], int16(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []int16{1, 2}, vector.MustFixedColWithTypeCheck[int16](restult.Vecs[1]))
	}
	// Test uint8
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_uint8.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], uint8(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], uint8(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []uint8{1, 2}, vector.MustFixedColWithTypeCheck[uint8](restult.Vecs[1]))
	}
	// Test uint16
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_uint16.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], uint16(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], uint16(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []uint16{1, 2}, vector.MustFixedColWithTypeCheck[uint16](restult.Vecs[1]))
	}
	// Test uint32
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_uint32.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], uint32(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], uint32(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []uint32{1, 2}, vector.MustFixedColWithTypeCheck[uint32](restult.Vecs[1]))
	}
	// Test bit
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_bit.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], uint64(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], uint64(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []uint64{1, 2}, vector.MustFixedColWithTypeCheck[uint64](restult.Vecs[1]))
	}
	// Test float32
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_float32.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], float32(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], float32(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []float32{1, 2}, vector.MustFixedColWithTypeCheck[float32](restult.Vecs[1]))
	}
	// Test float64
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_float64.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], float64(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], float64(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []float64{1, 2}, vector.MustFixedColWithTypeCheck[float64](restult.Vecs[1]))
	}
	// Test date
	{
		bat1 := batch.NewWithSize(2)
		defer bat1.Clean(pool)
		bat1.SetVector(0, vector.NewVec(types.T_int32.ToType(), pool))
		bat1.SetVector(1, vector.NewVec(types.T_date.ToType(), pool))
		bat2, err := bat1.Dup(pool)
		require.NoError(t, err)
		buffer, err := bat1.Dup(pool)
		defer buffer.Clean(pool)
		require.NoError(t, err)
		vector.AppendFixed(bat1.Vecs[1], types.Date(1), false, pool)
		vector.AppendFixed(bat2.Vecs[1], types.Date(2), false, pool)
		vector.AppendFixed(bat1.Vecs[0], int32(2), false, pool)
		vector.AppendFixed(bat2.Vecs[0], int32(1), false, pool)

		bats := []*batch.Batch{bat1, bat2}
		buffer, err = mergeutil.MergeSortBatches(
			bats,
			1,
			buffer,
			sinker,
			pool,
			func(idx int) {
				bats[idx].Clean(pool)
				bats[idx] = nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, restult.Vecs[0].Length(), 2)
		require.Equal(t, restult.Vecs[1].Length(), 2)
		require.Equal(t, []int32{2, 1}, vector.MustFixedColWithTypeCheck[int32](restult.Vecs[0]))
		require.Equal(t, []types.Date{1, 2}, vector.MustFixedColWithTypeCheck[types.Date](restult.Vecs[1]))
	}
}

func TestS3Writer_SortAndSync(t *testing.T) {
	pool, err := mpool.NewMPool("", mpool.GB, mpool.NoFixed)
	require.NoError(t, err)
	t.Cleanup(func() {
		defer mpool.DeleteMPool(pool)
		require.Zero(t, pool.CurrNB())
	})

	bat := batch.NewWithSize(2)
	t.Cleanup(func() { bat.Clean(pool) })
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), pool)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), pool)

	for i := 0; i < 10; i++ {
		row := types.RandomRowid()
		err = vector.AppendFixed[types.Rowid](bat.Vecs[0], row, false, pool)
		require.NoError(t, err)

		err = vector.AppendFixed[int32](bat.Vecs[1], int32(i), false, pool)
		require.NoError(t, err)
	}
	bat.SetRowCount(10)

	// test no data to flush
	{
		proc := testutil.NewProc(t)
		ctx := proc.Ctx

		fs, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
		require.NoError(t, err)

		s3writer := NewCNS3TombstoneWriter(proc.Mp(), fs, types.T_int32.ToType(), -1)
		t.Cleanup(func() { require.NoError(t, s3writer.Close()) })

		s, err := s3writer.Sync(ctx)
		require.NoError(t, err)
		require.Nil(t, s)

		fmt.Println(s3writer.String())
	}

	// test no SHARED service err
	{
		proc := testutil.NewProc(t)
		ctx := proc.Ctx

		s3writer := NewCNS3TombstoneWriter(proc.Mp(), proc.GetFileService(), types.T_int32.ToType(), -1)
		t.Cleanup(func() { require.NoError(t, s3writer.Close()) })
		err = s3writer.Write(ctx, bat)
		require.NoError(t, err)

		_, err = s3writer.Sync(ctx)
		require.Equal(t, err.(*moerr.Error).ErrorCode(), moerr.ErrNoService)

		fmt.Println(s3writer.String())
	}

	// test normal flush
	{
		proc := testutil.NewProc(t)
		ctx := proc.Ctx

		fs, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
		require.NoError(t, err)

		s3writer := NewCNS3TombstoneWriter(proc.Mp(), fs, types.T_int32.ToType(), -1)
		t.Cleanup(func() { require.NoError(t, s3writer.Close()) })

		err = s3writer.Write(ctx, bat)
		require.NoError(t, err)

		_, err = s3writer.Sync(ctx)
		require.NoError(t, err)

		fmt.Println(s3writer.String())
	}

	// test data size larger than object size limit
	{
		pool, err := mpool.NewMPool("", mpool.GB, mpool.NoFixed)
		require.NoError(t, err)
		t.Cleanup(func() {
			defer mpool.DeleteMPool(pool)
			require.Zero(t, pool.CurrNB())
		})

		proc := testutil.NewProc(
			t,
			testutil.WithMPool(pool))
		ctx := proc.Ctx

		bat2 := batch.NewWithSize(2)
		t.Cleanup(func() { bat2.Clean(pool) })
		bat2.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), pool)
		bat2.Vecs[1] = vector.NewVec(types.T_int32.ToType(), pool)

		previousLimit := objectio.ObjectSizeLimit
		objectio.SetObjectSizeLimit(mpool.KB)
		t.Cleanup(func() { objectio.SetObjectSizeLimit(previousLimit) })
		cnt := (objectio.ObjectSizeLimit) / types.RowidSize * 3

		for i := 0; i < cnt; i++ {
			row := types.RandomRowid()
			err = vector.AppendFixed[types.Rowid](bat2.Vecs[0], row, false, pool)
			require.NoError(t, err)

			err = vector.AppendFixed[int32](bat2.Vecs[1], int32(i), false, pool)
			require.NoError(t, err)
		}
		bat2.SetRowCount(cnt)

		fs, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
		require.NoError(t, err)
		s3writer := NewCNS3TombstoneWriter(proc.Mp(), fs, types.T_int32.ToType(), -1)
		t.Cleanup(func() { require.NoError(t, s3writer.Close()) })

		err = s3writer.Write(ctx, bat2)
		require.NoError(t, err)

		_, err = s3writer.Sync(ctx)
		require.Equal(t, err.(*moerr.Error).ErrorCode(), moerr.ErrTooLargeObjectSize)

		fmt.Println(s3writer.String())
	}
}

func TestGetSharedFSFromProc(t *testing.T) {
	{
		proc := testutil.NewProc(t)
		fs, err := GetSharedFSFromProc(proc)
		require.NoError(t, err)
		require.NotNil(t, fs)
		require.NotEmpty(t, fs.Name())
	}

	{
		proc := &process.Process{
			Base: &process.BaseProcess{
				FileService: nil,
			},
		}

		fs, err := GetSharedFSFromProc(proc)
		require.NotNil(t, err)
		require.Nil(t, fs)
	}
}

// TestRelayedDeleteAttrs pins that a relayed delete batch is named by its
// layout: a leading rowid column is a row delete, anything else the
// tombstone object stats batch.
func TestRelayedDeleteAttrs(t *testing.T) {
	mp := mpool.MustNewZero()

	rows := batch.NewWithSize(2)
	rows.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	rows.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	defer rows.Clean(mp)
	require.Equal(t, DeleteRowsAttrs, RelayedDeleteAttrs(rows))

	stats := AllocCNS3ResultBat(true, mp)
	defer stats.Clean(mp)
	require.Equal(t, CNS3TombstoneResultAttrs, RelayedDeleteAttrs(stats))
}

func TestExpandObjectStatsColumnFailure(t *testing.T) {
	const limit = 1 << 20
	mp, err := mpool.NewMPool(t.Name(), limit, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()) }()
	oid := objectio.NewObjectid()
	obj := objectio.NewObjectStatsWithObjectID(&oid, false, false, false)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(obj, 1))
	require.NoError(t, objectio.SetObjectStatsRowCnt(obj, 1))
	// Reuse just one column so the other fails. A successful stats append
	// used to overwrite a block error. A failed one left a stray block.
	for _, warm := range []int{0, 1} {
		out := AllocCNS3ResultBat(false, mp)
		defer out.Clean(mp)
		require.NoError(t, vector.AppendBytes(out.Vecs[warm], obj.Marshal(), false, mp))
		out.CleanOnlyData()
		held, err := mp.Alloc(limit-int(mp.CurrNB()), true)
		require.NoError(t, err)
		err = ExpandObjectStatsToBatch(mp, false, out, true, *obj)
		mp.Free(held)
		require.Errorf(t, err, "warm column %d", warm)
		require.Zero(t, out.Vecs[0].Length())
		require.Zero(t, out.Vecs[1].Length())
		require.Zero(t, out.RowCount())
		require.NoError(t, ExpandObjectStatsToBatch(mp, false, out, true, *obj))
		require.Equal(t, 1, out.RowCount())
		require.Equal(t, 1, out.Vecs[1].Length())
	}
}

func TestExpandObjectStatsRollback(t *testing.T) {
	const limit = 1 << 20
	mp, err := mpool.NewMPool(t.Name(), limit, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()) }()
	oid := objectio.NewObjectid()
	obj := objectio.NewObjectStatsWithObjectID(&oid, false, false, false)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(obj, 2))
	require.NoError(t, objectio.SetObjectStatsRowCnt(obj, objectio.BlockMaxRows+1))
	for _, tombstone := range []bool{false, true} {
		out := AllocCNS3ResultBat(tombstone, mp)
		defer out.Clean(mp)
		require.NoError(t, ExpandObjectStatsToBatch(mp, tombstone, out, false, *obj))
		prefix := out.RowCount()
		stats := out.Vecs[len(out.Vecs)-1]
		input := make([]objectio.ObjectStats, 128)
		for i := range input {
			input[i] = *obj
		}
		held, err := mp.Alloc(limit-int(mp.CurrNB()), true)
		require.NoError(t, err)
		err = ExpandObjectStatsToBatch(mp, tombstone, out, true, input...)
		mp.Free(held)
		require.Error(t, err)
		require.Equal(t, prefix, out.RowCount())
		require.Equal(t, prefix, out.Vecs[0].Length())
		require.Equal(t, 1, stats.Length())
		require.Equal(t, obj.Marshal(), stats.GetBytesAt(0))
		require.False(t, input[0].GetCNCreated())
		require.NoError(t, ExpandObjectStatsToBatch(mp, tombstone, out, true, input...))
		require.Equal(t, prefix*(1+len(input)), out.RowCount())
		require.Equal(t, 1+len(input), stats.Length())
		require.True(t, input[0].GetCNCreated())
		require.Equal(t, input[0].Marshal(), stats.GetBytesAt(1))
	}
}
