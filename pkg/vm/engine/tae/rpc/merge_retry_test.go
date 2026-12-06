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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

func newMergeRequestFixture(t *testing.T) (*mockHandle, *catalog.Schema, *api.MergeCommitEntry, *txnpb.TxnMeta, string) {
	t.Helper()
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	t.Cleanup(func() { _ = h.HandleClose(ctx) })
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
	meta := mock1PCTxn(h.db)
	request := &api.MergeCommitEntry{
		DbId: table.GetDB().ID, TblId: table.ID, TableName: schema.Name, StartTs: meta.SnapshotTS,
		MergedObjs: [][]byte{sourceStats.Marshal()}, CreatedObjs: [][]byte{output.Marshal()}, Booking: booking,
	}
	return h, schema, request, meta, name
}

func TestDuplicateMergeRequestKeepsAcceptedOutput(t *testing.T) {
	ctx := context.Background()
	h, schema, request, meta, name := newMergeRequestFixture(t)
	payload, err := request.MarshalBinary()
	require.NoError(t, err)
	deliver := func(meta *txnpb.TxnMeta) error {
		var decoded api.MergeCommitEntry
		require.NoError(t, decoded.UnmarshalBinary(payload))
		return h.HandleCommitMerge(ctx, *meta, &decoded, new(api.TNStringResponse))
	}

	require.NoError(t, deliver(meta))
	require.Error(t, deliver(meta))
	_, err = h.db.Runtime.Fs.StatFile(ctx, name)
	require.NoError(t, err, "a duplicate request must not delete accepted output")
	firstTxn, err := h.db.GetTxnByID(meta.ID)
	require.NoError(t, err)
	require.NoError(t, firstTxn.Commit(ctx))

	staleMeta := mock1PCTxn(h.db)
	require.ErrorContains(t, deliver(staleMeta), "snapshot does not match")
	_, err = h.db.GetTxnByID(staleMeta.ID)
	require.Error(t, err, "stale requests must not create a transaction")

	otherMeta := mock1PCTxn(h.db)
	otherMeta.SnapshotTS = meta.SnapshotTS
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

func TestMergeFailureAfterSourceDropRollsBackOnCommit(t *testing.T) {
	ctx := context.Background()
	h, schema, request, meta, name := newMergeRequestFixture(t)
	missingID := objectio.NewObjectid()
	missing := objectio.NewObjectStatsWithObjectID(&missingID, false, false, false)
	request.MergedObjs = append(request.MergedObjs, missing.Marshal())
	err := h.HandleCommitMerge(ctx, *meta, request, new(api.TNStringResponse))
	require.Error(t, err)
	txn, err := h.db.GetTxnByID(meta.ID)
	require.NoError(t, err)
	require.Error(t, txn.Commit(ctx), "a partially applied merge must not commit")
	_, err = h.db.Runtime.Fs.StatFile(ctx, name)
	require.NoError(t, err, "CN output must remain when physical ownership is uncertain")
	reader, rel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, 10, true)
	require.NoError(t, reader.Commit(ctx))
}

func TestMergeRejectsSnapshotOlderThanLoadedTransaction(t *testing.T) {
	ctx := context.Background()
	h, schema, request, meta, name := newMergeRequestFixture(t)
	start := types.TimestampToTS(meta.SnapshotTS)
	txn, err := h.db.GetOrCreateTxnWithMeta(nil, meta.ID, start)
	require.NoError(t, err)
	older := start.Prev().ToTimestamp()
	request.StartTs = older
	meta.SnapshotTS = older
	err = h.HandleCommitMerge(ctx, *meta, request, new(api.TNStringResponse))
	require.ErrorContains(t, err, "transaction started after merge output snapshot")
	require.NoError(t, txn.Rollback(ctx))
	_, err = h.db.Runtime.Fs.StatFile(ctx, name)
	require.NoError(t, err)
	reader, rel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, 10, true)
	require.NoError(t, reader.Commit(ctx))
}

func TestMergeAcceptsOlderLoadedTransactionStart(t *testing.T) {
	ctx := context.Background()
	h, schema, request, meta, _ := newMergeRequestFixture(t)
	start := types.TimestampToTS(meta.SnapshotTS)
	txn, err := h.db.GetOrCreateTxnWithMeta(nil, meta.ID, start.Prev())
	require.NoError(t, err)
	require.NoError(t, h.HandleCommitMerge(ctx, *meta, request, new(api.TNStringResponse)))
	require.NoError(t, txn.Commit(ctx))
	reader, rel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, 10, true)
	require.NoError(t, reader.Commit(ctx))
}

func TestMergeRejectsOutputOwnedByAnotherSource(t *testing.T) {
	ctx := context.Background()
	h, schema, first, _, name := newMergeRequestFixture(t)
	original := objectio.ObjectStats(first.MergedObjs[0])
	createTxn, rel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	var unused int8
	found := false
	for n := -128; n <= 127; n++ {
		_, _, err := rel.GetByFilter(ctx, handle.NewEQFilter(int8(n)))
		if moerr.IsMoErrCode(err, moerr.ErrNotFound) {
			unused, found = int8(n), true
			break
		}
		require.NoError(t, err)
	}
	require.True(t, found)
	newRow := catalog.MockBatch(schema, 1)
	defer newRow.Close()
	newRow.Vecs[0].Update(0, unused, false)
	require.NoError(t, rel.Append(ctx, newRow))
	require.NoError(t, createTxn.Commit(ctx))
	testutil.CompactBlocks(t, 0, h.db, testutil.DefaultTestDB, schema, false)

	readTxn, readRel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	var secondSource *objectio.ObjectStats
	for _, obj := range testutil.GetAllBlockMetas(readRel, false) {
		if !obj.IsAppendable() && *obj.ID() != *original.ObjectName().ObjectId() {
			secondSource = obj.GetObjectStats().Clone()
			break
		}
	}
	require.NotNil(t, secondSource)
	require.NoError(t, readTxn.Commit(ctx))
	firstMeta := mock1PCTxn(h.db)
	first.StartTs = firstMeta.SnapshotTS
	payload, err := first.MarshalBinary()
	require.NoError(t, err)
	var second api.MergeCommitEntry
	require.NoError(t, second.UnmarshalBinary(payload))
	second.MergedObjs = [][]byte{secondSource.Marshal()}
	secondMeta := mock1PCTxn(h.db)
	secondMeta.SnapshotTS = firstMeta.SnapshotTS

	require.NoError(t, h.HandleCommitMerge(ctx, *firstMeta, first, new(api.TNStringResponse)))
	require.Error(t, h.HandleCommitMerge(ctx, *secondMeta, &second, new(api.TNStringResponse)))
	loser, err := h.db.GetTxnByID(secondMeta.ID)
	require.NoError(t, err)
	require.Error(t, loser.Commit(ctx), "a failed merge must roll back its staged source drop")
	winner, err := h.db.GetTxnByID(firstMeta.ID)
	require.NoError(t, err)
	require.NoError(t, winner.Commit(ctx))
	_, err = h.db.Runtime.Fs.StatFile(ctx, name)
	require.NoError(t, err)
	reader, readRel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	testutil.CheckAllColRowsByScan(t, readRel, 11, true)
	require.NoError(t, reader.Commit(ctx))
}

func TestConcurrentDuplicateMergeHasOneCatalogOwner(t *testing.T) {
	ctx := context.Background()
	h, schema, request, firstMeta, name := newMergeRequestFixture(t)
	secondMeta := mock1PCTxn(h.db)
	secondMeta.SnapshotTS = firstMeta.SnapshotTS
	payload, err := request.MarshalBinary()
	require.NoError(t, err)
	var copies [2]api.MergeCommitEntry
	for i := range copies {
		require.NoError(t, copies[i].UnmarshalBinary(payload))
	}
	metas := [2]*txnpb.TxnMeta{firstMeta, secondMeta}
	type result struct {
		index int
		err   error
	}
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	results := make(chan result, 2)
	for i := range copies {
		go func(i int) {
			ready <- struct{}{}
			<-start
			results <- result{i, h.HandleCommitMerge(ctx, *metas[i], &copies[i], new(api.TNStringResponse))}
		}(i)
	}
	<-ready
	<-ready
	close(start)
	firstResult, secondResult := <-results, <-results
	if firstResult.err != nil {
		firstResult, secondResult = secondResult, firstResult
	}
	require.NoError(t, firstResult.err)
	require.Error(t, secondResult.err, "only one transaction may claim the source")
	loser, err := h.db.GetTxnByID(metas[secondResult.index].ID)
	require.NoError(t, err)
	require.NoError(t, loser.Rollback(ctx))
	winner, err := h.db.GetTxnByID(metas[firstResult.index].ID)
	require.NoError(t, err)
	require.NoError(t, winner.Commit(ctx))
	_, err = h.db.Runtime.Fs.StatFile(ctx, name)
	require.NoError(t, err)

	// The winner's catalog and data must also survive replay.
	dir, opts := h.db.Dir, h.db.Opts
	require.NoError(t, h.db.Close())
	h.db, err = db.Open(ctx, dir, opts)
	require.NoError(t, err)
	reader, rel := testutil.GetDefaultRelation(t, h.db, schema.Name)
	testutil.CheckAllColRowsByScan(t, rel, 10, true)
	require.NoError(t, reader.Commit(ctx))
}
