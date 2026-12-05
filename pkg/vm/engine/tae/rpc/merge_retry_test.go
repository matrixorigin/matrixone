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

package rpc

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

func TestDuplicateMergeRequestKeepsAcceptedOutput(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	defer h.HandleClose(ctx)
	schema := catalog.MockSchemaAll(1, 0)
	schema.Name = "duplicate_merge"
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 5
	batch := catalog.MockBatch(schema, 10)
	defer batch.Close()
	testutil.CreateRelationAndAppend(t, 0, h.db, testutil.DefaultTestDB, schema, batch, true)
	testutil.CompactBlocks(t, 0, h.db, testutil.DefaultTestDB, schema, true)

	readTxn, rel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	source := testutil.GetOneBlockMeta(rel)
	table := rel.GetMeta().(*catalog.TableEntry)
	sourceStats := source.GetObjectStats().Clone()
	require.NoError(t, readTxn.Commit(ctx))

	writer, err := ioutil.NewBlockWriterNew(h.db.Runtime.Fs, objectio.MockObjectName(), 0, nil, false)
	require.NoError(t, err)
	writer.SetPrimaryKey(uint16(schema.GetSingleSortKeyIdx()))
	_, err = writer.WriteBatch(containers.ToCNBatch(batch))
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	output := writer.GetObjectStats()
	name := output.ObjectName().String()
	booking := &api.BlkTransferBooking{Mappings: make([]api.BlkTransMap, source.BlockCnt())}
	for i := range booking.Mappings {
		booking.Mappings[i].M = make(map[int32]api.TransDestPos)
		for row := int32(0); row < 10; row++ {
			booking.Mappings[i].M[row] = api.TransDestPos{RowIdx: row}
		}
	}
	request := &api.MergeCommitEntry{
		DbId: table.GetDB().ID, TblId: table.ID, TableName: schema.Name,
		MergedObjs: [][]byte{sourceStats.Marshal()}, CreatedObjs: [][]byte{output.Marshal()}, Booking: booking,
	}
	payload, err := request.MarshalBinary()
	require.NoError(t, err)
	deliver := func(meta *txnpb.TxnMeta) error {
		var decoded api.MergeCommitEntry
		require.NoError(t, decoded.UnmarshalBinary(payload))
		return h.HandleCommitMerge(ctx, *meta, &decoded, new(api.TNStringResponse))
	}

	meta := mock1PCTxn(h.db)
	require.NoError(t, deliver(meta))
	require.Error(t, deliver(meta))
	_, err = h.db.Runtime.Fs.StatFile(ctx, name)
	require.NoError(t, err, "a duplicate request must not delete accepted output")
	firstTxn, err := h.db.GetTxnByID(meta.ID)
	require.NoError(t, err)
	require.NoError(t, firstTxn.Commit(ctx))

	otherMeta := mock1PCTxn(h.db)
	require.Error(t, deliver(otherMeta))
	otherTxn, err := h.db.GetTxnByID(otherMeta.ID)
	require.NoError(t, err)
	require.NoError(t, otherTxn.Rollback(ctx))
	_, err = h.db.Runtime.Fs.StatFile(ctx, name)
	require.NoError(t, err, "a later transaction's rollback must not delete committed output")
	checkTxn, checkRel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	testutil.CheckAllColRowsByScan(t, checkRel, 10, true)
	require.NoError(t, checkTxn.Commit(ctx))
}
