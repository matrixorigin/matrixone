// Copyright 2021-2024 Matrix Origin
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

package readutil

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

func tombstoneStatsForBlockRange(minBlock, maxBlock objectio.Blockid) objectio.ObjectStats {
	minRow := types.NewRowid(&minBlock, 0)
	maxRow := types.NewRowid(&maxBlock, objectio.BlockMaxRows-1)
	zm := index.NewZM(types.T_Rowid, 0)
	if err := zm.Update(minRow); err != nil {
		panic(err)
	}
	if err := zm.Update(maxRow); err != nil {
		panic(err)
	}
	stats := objectio.NewObjectStats()
	if err := objectio.SetObjectStatsSortKeyZoneMap(stats, zm); err != nil {
		panic(err)
	}
	return *stats
}

func TestBlockScopedTombstoneData(t *testing.T) {
	objectID := objectio.NewObjectid()
	irrelevantBlock := objectio.NewBlockidWithObjectID(&objectID, 1)
	selectedBlock := objectio.NewBlockidWithObjectID(&objectID, 2)
	afterSelectedBlock := objectio.NewBlockidWithObjectID(&objectID, 3)

	tombstones := NewBlockScopedTombstoneData([]objectio.Blockid{
		selectedBlock,
		selectedBlock,
	})
	rowids := make([]types.Rowid, 0, 10_002)
	for row := range uint32(10_000) {
		rowids = append(rowids, types.NewRowid(&irrelevantBlock, row))
	}
	rowids = append(
		rowids,
		types.NewRowid(&selectedBlock, 7),
		types.NewRowid(&selectedBlock, 9),
	)
	require.NoError(t, tombstones.AppendInMemory(rowids...))
	require.Len(t, tombstones.rowids, 2)

	irrelevant := tombstoneStatsForBlockRange(irrelevantBlock, irrelevantBlock)
	relevant := tombstoneStatsForBlockRange(selectedBlock, selectedBlock)
	afterSelected := tombstoneStatsForBlockRange(afterSelectedBlock, afterSelectedBlock)
	spanning := tombstoneStatsForBlockRange(irrelevantBlock, afterSelectedBlock)
	for range 1_000 {
		require.NoError(t, tombstones.AppendFiles(irrelevant, afterSelected))
	}
	// A broad or unusable zone map must fail open.
	require.NoError(t, tombstones.AppendFiles(relevant, spanning, objectio.ObjectStats{}))
	require.Equal(t, 3, tombstones.files.Len())

	tombstones.SortInMemory()
	left := applyToRows(t, []int64{7, 8, 9}, func(rows *bitmap.Bitmap) {
		tombstones.ApplyInMemTombstones(&selectedBlock, rows, nil)
	})
	require.Equal(t, []int64{8}, left)
	left = applyToRows(t, []int64{0, 1}, func(rows *bitmap.Bitmap) {
		tombstones.ApplyInMemTombstones(&irrelevantBlock, rows, nil)
	})
	require.Equal(t, []int64{0, 1}, left)
}

func TestTombstoneData1(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute*5)
	defer cancel()
	rt := runtime.DefaultRuntime()
	name := t.Name()
	runtime.SetupServiceBasedRuntime(name, rt)
	ioutil.Start(name)
	defer ioutil.Stop(name)

	proc := testutil.NewProc(t)

	fs, err := fileservice.Get[fileservice.FileService](proc.GetFileService(), defines.SharedFileServiceName)
	require.NoError(t, err)

	var stats []objectio.ObjectStats

	var tombstoneRowIds []types.Rowid
	int32Type := types.T_int32.ToType()
	for i := 0; i < 3; i++ {
		writer := colexec.NewCNS3TombstoneWriter(
			proc.Mp(), fs, int32Type, -1,
		)
		require.NoError(t, err)
		bat := NewCNTombstoneBatch(
			&int32Type,
			objectio.HiddenColumnSelection_None, proc.Mp(),
		)
		for j := 0; j < 10; j++ {
			row := types.RandomRowid()
			tombstoneRowIds = append(tombstoneRowIds, row)
			vector.AppendFixed[types.Rowid](bat.Vecs[0], row, false, proc.GetMPool())
			vector.AppendFixed[int32](bat.Vecs[1], int32(j), false, proc.GetMPool())
		}

		bat.SetRowCount(bat.Vecs[0].Length())

		err = writer.Write(ctx, bat)
		require.NoError(t, err)

		ss, err := writer.Sync(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, len(ss))
		require.False(t, ss[0].IsZero())

		stats = append(stats, ss...)
	}

	var stats1, stats2, stats3 objectio.ObjectStats
	stats1 = stats[0]
	stats2 = stats[1]
	stats3 = stats[2]

	obj1 := objectio.NewObjectid()
	obj2 := objectio.NewObjectid()
	blk1_0 := objectio.NewBlockidWithObjectID(&obj1, 0)
	blk1_1 := objectio.NewBlockidWithObjectID(&obj1, 1)
	blk1_2 := objectio.NewBlockidWithObjectID(&obj1, 2)
	blk2_0 := objectio.NewBlockidWithObjectID(&obj2, 0)

	rowids := make([]types.Rowid, 0)
	for i := 0; i < 4; i++ {
		rowid := types.NewRowid(&blk1_0, uint32(i))
		rowids = append(rowids, rowid)
		rowid = types.NewRowid(&blk2_0, uint32(i))
		rowids = append(rowids, rowid)
	}

	// Test AppendInMemory and AppendFiles and SortInMemory
	tombstones1 := NewEmptyTombstoneData()
	err = tombstones1.AppendInMemory(rowids...)
	require.Nil(t, err)
	err = tombstones1.AppendFiles(stats1, stats2)
	require.Nil(t, err)

	deleteMask := objectio.GetReusableBitmap()
	defer deleteMask.Release()
	tombstones1.PrefetchTombstones(ctx, name, fs, nil)
	for i := range tombstoneRowIds {
		sIdx := i / int(stats1.Rows())
		if sIdx == 2 {
			continue
		}

		bid := tombstoneRowIds[i].BorrowBlockID()
		exist, err := tombstones1.HasBlockTombstone(ctx, bid, fs)
		require.NoError(t, err)
		require.True(t, exist)

		maxTS := types.MaxTs()
		// With rows, the deleted rows are removed from rows; without, they
		// are added to the mask.
		offset := int64(tombstoneRowIds[i].GetRowOffset())
		left := rowsMask(t, []int64{offset}, int(offset)+1)
		err = tombstones1.ApplyPersistedTombstones(ctx, fs, &maxTS, bid, left, &deleteMask)
		require.NoError(t, err)
		require.Equal(t, 0, left.Count())
		err = tombstones1.ApplyPersistedTombstones(ctx, fs, &maxTS, bid, nil, &deleteMask)
		require.NoError(t, err)
		require.Equal(t, 1, deleteMask.Count())
		deleteMask.Clear()
	}

	selectedPersistedBlock := tombstoneRowIds[0].CloneBlockID()
	scopedPersisted := NewBlockScopedTombstoneData([]objectio.Blockid{selectedPersistedBlock})
	require.NoError(t, scopedPersisted.AppendFiles(stats1))
	require.Equal(t, 1, scopedPersisted.files.Len())
	maxTS := types.MaxTs()
	offset0 := int64(tombstoneRowIds[0].GetRowOffset())
	scopedLeft := rowsMask(t, []int64{offset0}, int(offset0)+1)
	err = scopedPersisted.ApplyPersistedTombstones(
		ctx,
		fs,
		&maxTS,
		&selectedPersistedBlock,
		scopedLeft,
		&deleteMask,
	)
	require.NoError(t, err)
	require.Empty(t, rowsOf(scopedLeft))
	err = scopedPersisted.ApplyPersistedTombstones(
		ctx,
		fs,
		&maxTS,
		&selectedPersistedBlock,
		nil,
		&deleteMask,
	)
	require.NoError(t, err)
	require.Equal(t, 1, deleteMask.Count())
	deleteMask.Clear()

	tombstones1.SortInMemory()
	last := tombstones1.rowids[0]
	for i := 1; i < len(tombstones1.rowids); i++ {
		require.True(t, last.LE(&tombstones1.rowids[i]))
	}

	tombstones2 := NewEmptyTombstoneData()
	rowids = rowids[:0]
	for i := 0; i < 3; i++ {
		rowid := types.NewRowid(&blk1_1, uint32(i))
		rowids = append(rowids, rowid)
		rowid = types.NewRowid(&blk1_2, uint32(i))
		rowids = append(rowids, rowid)
	}
	err = tombstones2.AppendInMemory(rowids...)
	require.Nil(t, err)
	err = tombstones2.AppendFiles(stats3)
	require.Nil(t, err)
	tombstones2.SortInMemory()
	last = tombstones2.rowids[0]
	for i := 1; i < len(tombstones2.rowids); i++ {
		require.True(t, last.LE(&tombstones2.rowids[i]))
	}

	// Test Merge
	tombstones1.Merge(tombstones2)
	tombstones1.SortInMemory()
	last = tombstones1.rowids[0]
	for i := 1; i < len(tombstones1.rowids); i++ {
		require.True(t, last.LE(&tombstones1.rowids[i]))
	}

	// Test MarshalBinary and UnmarshalBinary
	var w bytes.Buffer
	err = tombstones1.MarshalBinaryWithBuffer(&w)
	require.NoError(t, err)

	tombstonesCopy, err := UnmarshalTombstoneData(w.Bytes())
	require.NoError(t, err)
	require.Equal(t, tombstones1.Type(), tombstonesCopy.Type())

	require.Equal(t, tombstones1.String(), tombstonesCopy.String())

	// Test AppendInMemory
	// inMemTombstones:
	//    blk1_0: [0, 1, 2, 3],
	//    blk1_1: [0, 1, 2],
	//    blk1_2: [0, 1, 2],
	//    blk2_0: [0, 1, 2, 3]

	// case 1: target is blk1_3 and rowsOffset is [0, 1, 2, 3]
	// expect: left is [0, 1, 2, 3]. no rows are deleted
	target := types.NewBlockidWithObjectID(&obj1, 3)
	rowsOffset := []int64{0, 1, 2, 3}
	inMemLeft := applyToRows(t, rowsOffset, func(rows *bitmap.Bitmap) {
		tombstones1.ApplyInMemTombstones(&target, rows, nil)
	})
	require.Equal(t, inMemLeft, rowsOffset)

	// case 2: target is blk1_3 and deleted rows is [5]
	// expect: left is [], deleted rows is [5]. no rows are deleted
	deleted := objectio.GetReusableBitmap()
	defer deleted.Release()
	deleted.Add(5)
	tombstones1.ApplyInMemTombstones(
		&target,
		nil,
		&deleted,
	)
	require.True(t, deleted.Contains(5))
	require.True(t, deleted.Count() == 1)

	// case 3: target is blk2_0 and rowsOffset is [2, 3, 4]
	// expect: left is [4]. [2, 3] are deleted
	target = types.NewBlockidWithObjectID(&obj2, 0)
	rowsOffset = []int64{2, 3, 4}
	inMemLeft = applyToRows(t, rowsOffset, func(rows *bitmap.Bitmap) {
		tombstones1.ApplyInMemTombstones(&target, rows, nil)
	})
	require.Equal(t, []int64{4}, inMemLeft)

	// case 4: target is blk1_1 and deleted rows is [4]
	// expect: left is [], deleted rows is [0,1,2,4].
	target = types.NewBlockidWithObjectID(&obj1, 1)
	deleted.Clear()
	deleted.Add(4)
	tombstones1.ApplyInMemTombstones(
		&target,
		nil,
		&deleted,
	)
	require.True(t, deleted.Contains(0))
	require.True(t, deleted.Contains(1))
	require.True(t, deleted.Contains(2))
	require.True(t, deleted.Contains(4))
	require.Equal(t, 4, deleted.Count())
}

func TestRowIdsToRows(t *testing.T) {

	objId := types.NewObjectid()
	blkId := types.NewBlockidWithObjectID(&objId, 1)

	rowIds := make([]types.Rowid, 0, 10)
	for i := 0; i < 10; i++ {
		row := types.NewRowid(&blkId, uint32(i))
		rowIds = append(rowIds, row)
	}

	skipMask := objectio.GetReusableBitmap()
	skipMask.Add(1)
	skipMask.Add(3)

	// RowIdsToRows only sets rows, so repeated calls on fresh bitmaps of the
	// block's rows must agree.
	rowsOfRowIds := func() []int64 {
		rows := rowsMask(t, []int64{}, len(rowIds))
		RowIdsToRows(rowIds, skipMask, rows)
		return rowsOf(rows)
	}
	left1 := rowsOfRowIds()
	left2 := rowsOfRowIds()
	left3 := rowsOfRowIds()

	expect := []int{0, 2, 4, 5, 6, 7, 8, 9}

	require.Equal(t, len(expect), len(left1))
	require.Equal(t, len(expect), len(left2))
	require.Equal(t, len(expect), len(left3))

	for i := 0; i < len(expect); i++ {
		require.Equal(t, expect[i], int(left1[i]))
		require.Equal(t, expect[i], int(left2[i]))
		require.Equal(t, expect[i], int(left3[i]))
	}
}
