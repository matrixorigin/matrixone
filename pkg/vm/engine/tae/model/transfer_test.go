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

package model

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTransferPage(t *testing.T) {
	ctx := context.Background()
	sid := objectio.NewSegmentid()
	src := ID{
		BlockID: *objectio.NewBlockid(sid, 1, 0),
	}
	dest := ID{
		BlockID: *objectio.NewBlockid(sid, 2, 0),
	}
	createdObjs := []*objectio.ObjectId{objectio.NewObjectidWithSegmentIDAndNum(sid, 2)}

	tmpFS, err := fileservice.NewTmpFileService("tmp", t.TempDir(), fileservice.TmpFileGCInterval)
	require.NoError(t, err)
	defer tmpFS.Close(ctx)
	memo1 := NewTransferHashPage(&src, time.Now(), false, tmpFS, ttl, diskTTL, createdObjs)
	assert.Zero(t, memo1.RefCount())

	transferMap := make(api.TransferMap, 10)
	for i := 0; i < 10; i++ {
		transferMap[i] = api.TransferDestPos{
			BlkIdx: 0,
			RowIdx: uint32(i),
		}
	}
	memo1.Train(transferMap)

	pinned := memo1.Pin()
	assert.Equal(t, int64(1), memo1.RefCount())
	pinned.Close()
	assert.Zero(t, memo1.RefCount())

	now := time.Now()
	tmpFS, err = fileservice.NewTmpFileService("tmp", t.TempDir(), fileservice.TmpFileGCInterval)
	require.NoError(t, err)
	defer tmpFS.Close(ctx)
	memo2 := NewTransferHashPage(&src, now, false, tmpFS, ttl, diskTTL, createdObjs)
	defer memo2.Close()
	assert.Zero(t, memo2.RefCount())

	transferMap = make(api.TransferMap, 10)
	for i := 0; i < 10; i++ {
		transferMap[i] = api.TransferDestPos{
			BlkIdx: 0,
			RowIdx: uint32(i),
		}
	}
	memo2.Train(transferMap)

	assert.True(t, memo2.TTL() == 0)

	for i := 0; i < 10; i++ {
		rowID, ok := memo2.Transfer(uint32(i))
		assert.True(t, ok)
		blockId, offset := rowID.Decode()
		assert.Equal(t, dest.BlockID, *blockId)
		assert.Equal(t, uint32(i), offset)
	}
}

func TestTransferTable(t *testing.T) {
	ctx := context.Background()
	table, _ := NewTransferTable[*TransferHashPage](ctx, objectio.TmpNewFileservice(ctx, "data"))
	defer table.Close()
	sid := objectio.NewSegmentid()

	id1 := ID{BlockID: *objectio.NewBlockid(sid, 1, 0)}
	id2 := ID{BlockID: *objectio.NewBlockid(sid, 2, 0)}
	createdObjs := []*objectio.ObjectId{objectio.NewObjectidWithSegmentIDAndNum(sid, 2)}

	now := time.Now()
	tmpFS, err := fileservice.NewTmpFileService("tmp", t.TempDir(), fileservice.TmpFileGCInterval)
	require.NoError(t, err)
	defer tmpFS.Close(ctx)
	page1 := NewTransferHashPage(&id1, now, false, tmpFS, ttl, 2*time.Second, createdObjs)
	transferMap := make(api.TransferMap, 10)
	for i := 0; i < 10; i++ {
		transferMap[i] = api.TransferDestPos{
			BlkIdx: 0,
			RowIdx: uint32(i),
		}
	}
	page1.Train(transferMap)

	assert.False(t, table.AddPage(page1))
	assert.True(t, table.AddPage(page1))
	assert.Equal(t, int64(1), page1.RefCount())

	_, err = table.Pin(id2)
	assert.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	pinned, err := table.Pin(id1)
	assert.NoError(t, err)

	assert.Equal(t, int64(2), pinned.Item().RefCount())

	table.RunTTL()
	assert.Equal(t, 1, table.Len())
	// Advance the page's logical age instead of making the test depend on wall
	// clock scheduling. The first RunTTL above still covers the unexpired path.
	page1.SetBornTS(time.Now().Add(-page1.diskTTL - time.Second))
	table.RunTTL()
	assert.Equal(t, 0, table.Len())

	assert.Equal(t, int64(1), pinned.Item().RefCount())
	pinned.Close()
	assert.Equal(t, int64(0), pinned.Item().RefCount())
}

func TestTransferTableRollbackRetryKeepsNewPage(t *testing.T) {
	ctx := context.Background()
	tmpFS, err := fileservice.NewTmpFileService("tmp", t.TempDir(), fileservice.TmpFileGCInterval)
	require.NoError(t, err)
	defer tmpFS.Close(ctx)

	id := ID{BlockID: *objectio.NewBlockid(objectio.NewSegmentid(), 1, 0)}
	table := &HashPageTable{pages: make(map[ID]*refs.PinnedItem[*TransferHashPage])}
	oldPage := NewTransferHashPage(&id, time.Now(), false, tmpFS, ttl, diskTTL, nil)
	require.False(t, table.AddPage(oldPage))
	require.True(t, table.DeletePage(&id))

	newPage := NewTransferHashPage(&id, time.Now(), false, tmpFS, ttl, diskTTL, nil)
	require.False(t, table.AddPage(newPage))
	table.RunTTL()
	require.Zero(t, oldPage.RefCount())
	require.Equal(t, 1, table.Len())
	pinned, err := table.Pin(id)
	require.NoError(t, err)
	require.Same(t, newPage, pinned.Item())
	pinned.Close()
	table.Close()
	require.Zero(t, newPage.RefCount())
}

func TestTransferTableCloseReleasesDeletedPage(t *testing.T) {
	ctx := context.Background()
	tmpFS, err := fileservice.NewTmpFileService("tmp", t.TempDir(), fileservice.TmpFileGCInterval)
	require.NoError(t, err)
	defer tmpFS.Close(ctx)

	id := ID{BlockID: *objectio.NewBlockid(objectio.NewSegmentid(), 1, 0)}
	table := &HashPageTable{pages: make(map[ID]*refs.PinnedItem[*TransferHashPage])}
	page := NewTransferHashPage(&id, time.Now(), false, tmpFS, ttl, diskTTL, nil)
	require.False(t, table.AddPage(page))
	require.True(t, table.DeletePage(&id))
	table.Close()
	require.Zero(t, page.RefCount())
}

// The table's reference to an expired page is dropped once, whoever else gets at
// the table between the two steps of RunTTL.
func TestTransferTableTTLReleasesExpiredPageOnce(t *testing.T) {
	ctx := context.Background()
	tmpFS, err := fileservice.NewTmpFileService("tmp", t.TempDir(), fileservice.TmpFileGCInterval)
	require.NoError(t, err)
	defer tmpFS.Close(ctx)

	for _, c := range []struct {
		name    string
		between func(*HashPageTable, *ID)
	}{
		{"none", func(*HashPageTable, *ID) {}},
		{"delete", func(table *HashPageTable, id *ID) { table.DeletePage(id) }},
		{"close", func(table *HashPageTable, _ *ID) { table.Close() }},
		{"another TTL", func(table *HashPageTable, _ *ID) { table.RunTTL() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			id := ID{BlockID: *objectio.NewBlockid(objectio.NewSegmentid(), 1, 0)}
			table := &HashPageTable{pages: make(map[ID]*refs.PinnedItem[*TransferHashPage])}
			expired := time.Now().Add(-2 * diskTTL)
			page := NewTransferHashPage(&id, expired, false, tmpFS, ttl, diskTTL, nil)
			require.False(t, table.AddPage(page))
			pinned, err := table.Pin(id) // a transaction reads the page
			require.NoError(t, err)

			mem, disk := table.prepareTTL()
			c.between(table, &id)
			table.executeTTL(mem, disk)
			table.RunTTL()
			table.Close()
			require.Zero(t, table.Len())
			require.Equal(t, int64(1), page.RefCount(), "the transaction keeps its reference")
			pinned.Close()
			require.Zero(t, page.RefCount())
		})
	}
}

func TestTransferPageTrainDetachedOwnsCopy(t *testing.T) {
	ctx := context.Background()
	sid := objectio.NewSegmentid()
	src := ID{
		BlockID: *objectio.NewBlockid(sid, 1, 0),
	}
	createdObjs := []*objectio.ObjectId{objectio.NewObjectidWithSegmentIDAndNum(sid, 2)}

	tmpFS, err := fileservice.NewTmpFileService("tmp", t.TempDir(), fileservice.TmpFileGCInterval)
	require.NoError(t, err)
	defer tmpFS.Close(ctx)

	page := NewTransferHashPage(&src, time.Now(), false, tmpFS, ttl, diskTTL, createdObjs)
	defer page.Close()

	transferMap := make(api.TransferMap, 2)
	transferMap[0] = api.TransferDestPos{ObjIdx: 0, BlkIdx: 0, RowIdx: 7}
	transferMap[1] = api.TransferDestPos{ObjIdx: 0, BlkIdx: 0, RowIdx: 9}

	page.TrainDetached(transferMap)

	transferMap[0] = api.TransferDestPos{ObjIdx: api.NoTransfer, BlkIdx: 99, RowIdx: 99}
	transferMap[1] = api.TransferDestPos{ObjIdx: api.NoTransfer, BlkIdx: 99, RowIdx: 99}

	rowID, ok := page.Transfer(0)
	assert.True(t, ok)
	blockID, offset := rowID.Decode()
	assert.Equal(t, createdObjs[0], blockID.Object())
	assert.Equal(t, uint32(7), offset)

	rowID, ok = page.Transfer(1)
	assert.True(t, ok)
	blockID, offset = rowID.Decode()
	assert.Equal(t, createdObjs[0], blockID.Object())
	assert.Equal(t, uint32(9), offset)
}
