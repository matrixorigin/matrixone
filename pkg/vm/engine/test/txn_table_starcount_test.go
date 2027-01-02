// Copyright 2024 Matrix Origin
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

package test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	catalog2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	testutil2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/test/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type starCountTable struct {
	t      *testing.T
	p      *testutil.EnginePack
	schema *catalog2.Schema
}

func newStarCountTable(t *testing.T, pk int, options testutil.TestOptions, batches, rows int) *starCountTable {
	t.Helper()
	catalog.SetupDefines("")
	if options.Timeout == 0 {
		options.Timeout = time.Minute
	}
	p := newVisibilityTestPack(t, options)
	schema := catalog2.MockSchemaAll(3, pk)
	schema.Name = "test_table"
	table := &starCountTable{t, p, schema}
	txn, err := p.D.NewTxnOperator(p.Ctx, p.D.Now())
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, p.Ctx, txn)
	db := p.CreateDB(txn, "testdb")
	defs, err := testutil.EngineTableDefBySchema(schema)
	require.NoError(t, err)
	require.NoError(t, db.Create(p.Ctx, schema.Name, defs))
	if batches > 0 {
		rel, err := db.Relation(p.Ctx, schema.Name, nil)
		require.NoError(t, err)
		table.write(rel, batches, rows)
	}
	require.NoError(t, txn.Commit(p.Ctx))
	return table
}

func rollbackActiveEngineTxn(t *testing.T, ctx context.Context, txn client.TxnOperator) {
	t.Helper()
	if txn.Status() == pbtxn.TxnStatus_Active {
		rollbackWorkspaceTestTxn(t, context.WithoutCancel(ctx), txn.Rollback)
	}
}

func (s *starCountTable) write(rel engine.Relation, batches, rows int) {
	s.t.Helper()
	for range batches {
		bat := catalog2.MockBatch(s.schema, rows)
		err := rel.Write(s.p.Ctx, containers.ToCNBatch(bat))
		bat.Close()
		require.NoError(s.t, err)
	}
}

func (s *starCountTable) open() (client.TxnOperator, engine.Relation) {
	s.t.Helper()
	_, rel, txn, err := s.p.D.GetTable(s.p.Ctx, "testdb", s.schema.Name)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { rollbackActiveEngineTxn(s.t, s.p.Ctx, txn) })
	return txn, rel
}

func requireStarCount(t *testing.T, ctx context.Context, rel engine.Relation, want uint64) {
	t.Helper()
	got, err := rel.StarCount(ctx)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestStarCountBasic(t *testing.T) {
	s := newStarCountTable(t, 0, testutil.TestOptions{}, 0, 0)
	ctx := s.p.Ctx
	txn, rel := s.open()
	requireStarCount(t, ctx, rel, 0)
	require.NoError(t, txn.Commit(ctx))

	txn, rel = s.open()
	s.write(rel, 1, 100)
	require.NoError(t, txn.Commit(ctx))

	txn, rel = s.open()
	requireStarCount(t, ctx, rel, 100)
	require.NoError(t, txn.Commit(ctx))
}

func TestStarCountWithUncommittedInserts(t *testing.T) {
	s := newStarCountTable(t, -1, testutil.TestOptions{}, 1, 100)
	txn, rel := s.open()
	s.write(rel, 1, 50)
	requireStarCount(t, s.p.Ctx, rel, 150)
	require.NoError(t, txn.Commit(s.p.Ctx))
}

func TestStarCountReadonly(t *testing.T) {
	s := newStarCountTable(t, 0, testutil.TestOptions{}, 1, 100)
	txn, rel := s.open()
	requireStarCount(t, s.p.Ctx, rel, 100)
	require.NoError(t, txn.Commit(s.p.Ctx))
}

func TestStarCountWithPersistedInserts(t *testing.T) {
	// Bound both the workspace trigger and the per-table cutoff. A small
	// quota prevents the engine from raising the trigger instead of flushing.
	opts := testutil.TestOptions{DisttaeOptions: []testutil.TestDisttaeEngineOptions{
		testutil.WithDisttaeEngineWriteWorkspaceThreshold(1024),
		testutil.WithDisttaeEngineCommitWorkspaceThreshold(1),
		testutil.WithDisttaeEngineQuota(1),
	}}
	s := newStarCountTable(t, -1, opts, 1, 100)
	txn, rel := s.open()
	s.write(rel, 5, 20)
	_, persisted := countWorkspaceInserts(t, s.p.Ctx, txn, rel)
	require.Positive(t, persisted, "expected at least one persisted insert")
	requireStarCount(t, s.p.Ctx, rel, 200)
	require.NoError(t, txn.Commit(s.p.Ctx))
}

func TestStarCountPersistedInsertsMultipleObjectStatsInOneBatch(t *testing.T) {
	s := newStarCountTable(t, -1, testutil.TestOptions{}, 1, 100)
	ctx := s.p.Ctx
	txn, rel := s.open()
	proc := rel.GetProcess().(*process.Process)
	insertBat := colexec.AllocCNS3ResultBat(false)
	defer insertBat.Clean(proc.Mp())

	// One batch with 3 ObjectStats (10 + 20 + 30 = 60 rows total)
	rowCounts := []uint32{10, 20, 30}
	for _, cnt := range rowCounts {
		objID := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&objID, false, false, false)
		require.NoError(t, objectio.SetObjectStatsRowCnt(stats, cnt))
		require.NoError(t, vector.AppendBytes(insertBat.Vecs[1], stats.Marshal(), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(insertBat.Vecs[0], []byte{}, false, proc.Mp()))
	}
	insertBat.SetRowCount(len(rowCounts))

	dtxn := txn.GetWorkspace().(*disttae.Transaction)
	require.NoError(t, dtxn.WriteFile(
		disttae.INSERT,
		catalog.System_Account,
		rel.GetDBID(ctx),
		rel.GetTableID(ctx),
		"testdb",
		"test_table",
		"fake_multi_obj",
		insertBat,
		s.p.D.Engine.GetTNServices()[0],
	))

	// Guarantee workspace state: one persisted INSERT entry with exactly 3 ObjectStats in one batch.
	dbID, tableID := rel.GetDBID(ctx), rel.GetTableID(ctx)
	assertWorkspaceHasPersistedInsertWithMultipleObjectStats(t, txn, dbID, tableID, 3)

	requireStarCount(t, ctx, rel, 160)
	require.NoError(t, txn.Commit(ctx))
}

func TestStarCountReadonlyLarge(t *testing.T) {
	s := newStarCountTable(t, -1, testutil.TestOptions{Timeout: 2 * time.Minute}, 10, 1000)
	txn, rel := s.open()
	requireStarCount(t, s.p.Ctx, rel, 10000)
	require.NoError(t, txn.Commit(s.p.Ctx))
}

func TestStarCountInMemoryEmpty(t *testing.T) {
	s := newStarCountTable(t, -1, testutil.TestOptions{}, 0, 0)
	txn, rel := s.open()
	s.write(rel, 1, 50)
	requireStarCount(t, s.p.Ctx, rel, 50)
	require.NoError(t, txn.Commit(s.p.Ctx))
}

func TestStarCountInMemoryLarge(t *testing.T) {
	s := newStarCountTable(t, -1, testutil.TestOptions{Timeout: 2 * time.Minute}, 10, 1000)
	txn, rel := s.open()
	s.write(rel, 1, 1000)
	requireStarCount(t, s.p.Ctx, rel, 11000)
	require.NoError(t, txn.Commit(s.p.Ctx))
}

func TestStarCountMixedInMemoryAndPersisted(t *testing.T) {
	s := newStarCountTable(t, -1, testutil.TestOptions{}, 1, 100)
	ctx := s.p.Ctx
	txn, rel := s.open()
	func() {
		require.True(t, fault.Enable())
		defer fault.Disable()
		require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_CNWorkspaceForceFlush, ":::", "return", 0, "", false))
		defer func() {
			_, err := fault.RemoveFaultPoint(ctx, objectio.FJ_CNWorkspaceForceFlush)
			assert.NoError(t, err)
		}()
		s.write(rel, 3, 20)
	}()
	s.write(rel, 2, 25)
	inMemory, persisted := countWorkspaceInserts(t, ctx, txn, rel)
	require.Positive(t, inMemory)
	require.Positive(t, persisted)
	requireStarCount(t, ctx, rel, 210)
	require.NoError(t, txn.Commit(ctx))
}

func countWorkspaceInserts(t *testing.T, ctx context.Context, txn client.TxnOperator, rel engine.Relation) (inMemory, persisted int) {
	t.Helper()
	ws, ok := txn.GetWorkspace().(*disttae.Transaction)
	require.True(t, ok)
	// ForEachTableWrites clips the upper bound to the current workspace length
	// while holding its lock. Include writes from the current statement.
	ws.ForEachTableWrites(rel.GetDBID(ctx), rel.GetTableID(ctx), math.MaxInt, func(e disttae.Entry) {
		if e.Type() != disttae.INSERT {
			return
		}
		if e.FileName() != "" {
			persisted++
		} else if e.Bat() != nil && !e.Bat().IsEmpty() {
			inMemory++
		}
	})
	return
}

func assertWorkspaceHasPersistedInsertWithMultipleObjectStats(
	t *testing.T,
	txn client.TxnOperator,
	dbID, tableID uint64,
	wantObjectStatsRows int,
) {
	dtxn, ok := txn.GetWorkspace().(*disttae.Transaction)
	require.True(t, ok, "workspace must be *disttae.Transaction")

	var found bool
	dtxn.ForEachTableWrites(dbID, tableID, math.MaxInt, func(entry disttae.Entry) {
		if entry.Type() != disttae.INSERT || entry.FileName() == "" || entry.Bat() == nil {
			return
		}
		bat := entry.Bat()
		if len(bat.Attrs) < 2 || bat.Attrs[1] != catalog.ObjectMeta_ObjectStats {
			return
		}
		if bat.Vecs[1].Length() == wantObjectStatsRows {
			found = true
		}
	})
	require.True(t, found,
		"workspace must contain one persisted INSERT entry with exactly %d ObjectStats rows (Vecs[1].Length()=%d); this guarantees the bug scenario is exercised",
		wantObjectStatsRows, wantObjectStatsRows)
}

// assertWorkspaceHasPersistedTombstones verifies that the transaction workspace contains
// at least one uncommitted persisted DELETE entry (typ=DELETE, fileName!="", bat non-empty
// with ObjectStats in column 0). This guarantees StarCount will exercise
// countUncommittedPersistedTombstones for-loop.
func assertWorkspaceHasPersistedTombstones(
	t *testing.T,
	txn client.TxnOperator,
	dbID, tableID uint64,
) {
	dtxn, ok := txn.GetWorkspace().(*disttae.Transaction)
	require.True(t, ok, "workspace must be *disttae.Transaction")

	var found bool
	dtxn.ForEachTableWrites(dbID, tableID, math.MaxInt, func(entry disttae.Entry) {
		if entry.Type() != disttae.DELETE || entry.FileName() == "" || entry.Bat() == nil {
			return
		}
		bat := entry.Bat()
		if bat.IsEmpty() || bat.Vecs[0].Length() == 0 {
			return
		}
		if len(bat.Attrs) > 0 && bat.Attrs[0] == catalog.ObjectMeta_ObjectStats {
			found = true
		}
	})
	require.True(t, found,
		"workspace must contain at least one persisted DELETE entry (typ=DELETE, fileName!=empty, bat with ObjectStats in column 0); this guarantees countUncommittedPersistedTombstones path is exercised")
}

// The initial append goes through TAE so the CN workspace contains only
// the changes being counted by the test.
func newStarCountDeleteTable(t *testing.T, pk int) *starCountTable {
	t.Helper()
	p := newVisibilityTestPack(t, testutil.TestOptions{})
	schema := catalog2.MockSchemaAll(3, pk)
	schema.Name = "test_table"
	txn := p.StartCNTxn()
	defer rollbackActiveEngineTxn(t, p.Ctx, txn)
	_, rel := p.CreateDBAndTable(txn, "db", schema)
	dbID, tableID := rel.GetDBID(p.Ctx), rel.GetTableID(p.Ctx)
	require.NoError(t, txn.Commit(p.Ctx))
	require.NoError(t, p.D.SubscribeTable(p.Ctx, dbID, tableID, "db", schema.Name, false))

	bat := catalog2.MockBatch(schema, 100)
	defer bat.Close()
	withVisibilityRelation(t, p.Ctx, p.T, "db", schema.Name, func(rel handle.Relation) {
		require.NoError(t, rel.Append(p.Ctx, bat))
	})
	_, err := p.D.GetPartitionStateStats(p.Ctx, dbID, tableID)
	require.NoError(t, err)
	return &starCountTable{t, p, schema}
}

func (s *starCountTable) committedBlock() types.Blockid {
	t, p := s.t, s.p
	t.Helper()
	var id types.Blockid
	withVisibilityRelation(t, p.Ctx, p.T, "db", s.schema.Name, func(rel handle.Relation) {
		it := rel.MakeObjectIt(false)
		defer it.Close()
		require.True(t, it.Next())
		obj := it.GetObject()
		require.EqualValues(t, 1, obj.BlkCnt())
		id = objectio.NewBlockidWithObjectID(obj.GetMeta().(*catalog2.ObjectEntry).ID(), 0)
		require.False(t, it.Next(), "expected the initial 100 rows in one block")
	})
	return id
}

func (s *starCountTable) openTNTable() (client.TxnOperator, engine.Relation) {
	t, p := s.t, s.p
	t.Helper()
	txn := p.StartCNTxn()
	t.Cleanup(func() { rollbackActiveEngineTxn(t, p.Ctx, txn) })
	db, err := p.D.Engine.Database(p.Ctx, "db", txn)
	require.NoError(t, err)
	rel, err := db.Relation(p.Ctx, s.schema.Name, nil)
	require.NoError(t, err)
	return txn, rel
}

func (s *starCountTable) tombstones(block types.Blockid, first, n int, keyType types.T) *batch.Batch {
	t, p := s.t, s.p
	t.Helper()
	b := batch.NewWithSize(2)
	b.Attrs = []string{catalog.Row_ID, catalog.TableTailAttrPKVal}
	b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	b.Vecs[1] = vector.NewVec(keyType.ToType())
	t.Cleanup(func() { b.Clean(p.Mp) })
	for i := first; i < first+n; i++ {
		require.NoError(t, vector.AppendFixed(b.Vecs[0], objectio.NewRowid(&block, uint32(i)), false, p.Mp))
		switch keyType {
		case types.T_int8:
			require.NoError(t, vector.AppendFixed(b.Vecs[1], int8(i), false, p.Mp))
		case types.T_uint64:
			require.NoError(t, vector.AppendFixed(b.Vecs[1], uint64(i), false, p.Mp))
		case types.T_int64:
			// These cases identify rows by Rowid alone, with a constant payload.
			require.NoError(t, vector.AppendFixed(b.Vecs[1], int64(0), false, p.Mp))
		default:
			t.Fatalf("unexpected tombstone key type %v", keyType)
		}
	}
	b.SetRowCount(n)
	return b
}

func (s *starCountTable) deletePersisted(txn client.TxnOperator, rel engine.Relation, rows *batch.Batch) {
	t, p := s.t, s.p
	t.Helper()
	proc := rel.GetProcess().(*process.Process)
	w := colexec.NewCNS3TombstoneWriter(proc.Mp(), proc.GetFileService(), types.T_int8.ToType(), -1)
	defer func() { assert.NoError(t, w.Close()) }()
	require.NoError(t, w.Write(p.Ctx, rows))
	stats, err := w.Sync(p.Ctx)
	require.NoError(t, err)
	require.Len(t, stats, 1)
	b := batch.NewWithSize(1)
	b.Attrs = []string{catalog.ObjectMeta_ObjectStats}
	b.Vecs[0] = vector.NewVec(types.T_binary.ToType())
	defer b.Clean(p.Mp)
	require.NoError(t, vector.AppendBytes(b.Vecs[0], stats[0].Marshal(), false, p.Mp))
	b.SetRowCount(1)
	require.NoError(t, rel.Delete(p.Ctx, b, catalog.Row_ID))
	assertWorkspaceHasPersistedTombstones(t, txn, rel.GetDBID(p.Ctx), rel.GetTableID(p.Ctx))
}

func TestStarCountWithInMemoryTombstones(t *testing.T) {
	s := newStarCountDeleteTable(t, 0)
	ctx := s.p.Ctx
	block := s.committedBlock()
	txn, rel := s.openTNTable()
	requireStarCount(t, ctx, rel, 100)
	require.NoError(t, rel.Delete(ctx, s.tombstones(block, 0, 20, types.T_int8), catalog.Row_ID))
	requireStarCount(t, ctx, rel, 80)
	require.NoError(t, txn.Commit(ctx))
}

func TestStarCountWithMixedInsertsAndTombstones(t *testing.T) {
	s := newStarCountDeleteTable(t, -1)
	ctx := s.p.Ctx
	block := s.committedBlock()
	txn, rel := s.openTNTable()
	s.write(rel, 1, 50)
	require.NoError(t, rel.Delete(ctx, s.tombstones(block, 0, 20, types.T_uint64), catalog.Row_ID))
	requireStarCount(t, ctx, rel, 130)
	require.NoError(t, txn.Commit(ctx))
}

func TestStarCountWithPersistedTombstones(t *testing.T) {
	s := newStarCountDeleteTable(t, 0)
	ctx := s.p.Ctx
	block := s.committedBlock()
	txn, rel := s.openTNTable()
	requireStarCount(t, ctx, rel, 100)
	s.deletePersisted(txn, rel, s.tombstones(block, 0, 20, types.T_int8))
	requireStarCount(t, ctx, rel, 80)
	require.NoError(t, txn.Commit(ctx))
}

func TestStarCountDeleteUncommittedInserts(t *testing.T) {
	s := newStarCountDeleteTable(t, -1)
	ctx := s.p.Ctx
	txn, rel := s.openTNTable()
	s.write(rel, 1, 50)
	// The 30 deleted rows belong to the committed block. All 50 local rows remain.
	require.NoError(t, rel.Delete(ctx, s.tombstones(s.committedBlock(), 0, 30, types.T_uint64), catalog.Row_ID))
	requireStarCount(t, ctx, rel, 120)
	require.NoError(t, txn.Commit(ctx))
}

func TestStarCountMixedInMemoryAndPersistedTombstones(t *testing.T) {
	s := newStarCountDeleteTable(t, 0)
	ctx := s.p.Ctx
	block := s.committedBlock()
	txn, rel := s.openTNTable()
	require.NoError(t, rel.Delete(ctx, s.tombstones(block, 0, 10, types.T_int8), catalog.Row_ID))
	s.deletePersisted(txn, rel, s.tombstones(block, 10, 15, types.T_int8))
	requireStarCount(t, ctx, rel, 75)
	require.NoError(t, txn.Commit(ctx))
}

func TestStarCountEmptyTableWithTombstones(t *testing.T) {
	s := newStarCountDeleteTable(t, 0)
	ctx := s.p.Ctx
	block := s.committedBlock()
	txn, rel := s.openTNTable()
	require.NoError(t, rel.Delete(ctx, s.tombstones(block, 0, 30, types.T_int64), catalog.Row_ID))
	requireStarCount(t, ctx, rel, 70)
	require.NoError(t, txn.Commit(ctx))
}

func TestStarCountMultipleDeletes(t *testing.T) {
	s := newStarCountDeleteTable(t, 0)
	ctx := s.p.Ctx
	block := s.committedBlock()
	txn, rel := s.openTNTable()
	for _, step := range []struct {
		first, rows int
		want        uint64
	}{{0, 20, 80}, {20, 15, 65}, {35, 10, 55}} {
		require.NoError(t, rel.Delete(ctx, s.tombstones(block, step.first, step.rows, types.T_int64), catalog.Row_ID))
		requireStarCount(t, ctx, rel, step.want)
	}
	require.NoError(t, txn.Commit(ctx))
}

func newStarCountTransferTable(t *testing.T) *starCountTable {
	t.Helper()
	p := newVisibilityTestPack(t, testutil.TestOptions{
		TaeEngineOptions: config.WithLongScanAndCKPOpts(nil),
	})
	schema := catalog2.MockSchemaEnhanced(1, 0, 2)
	schema.Name = "test_table"
	txn := p.StartCNTxn()
	defer rollbackActiveEngineTxn(t, p.Ctx, txn)
	p.CreateDBAndTable(txn, "db", schema)
	require.NoError(t, txn.Commit(p.Ctx))

	bat := catalog2.MockBatch(schema, 10)
	defer bat.Close()
	withVisibilityRelation(t, p.Ctx, p.T, "db", schema.Name, func(rel handle.Relation) {
		require.NoError(t, rel.Append(p.Ctx, bat))
	})
	testutil2.CompactBlocks(t, 0, p.T.GetDB(), "db", schema, true)
	return &starCountTable{t, p, schema}
}

// Capture row IDs from the compacted object before the merge replaces it.
func (s *starCountTable) prepareTransfer() (client.TxnOperator, engine.Relation, *batch.Batch) {
	t, p := s.t, s.p
	t.Helper()
	_, rel, txn, err := p.D.GetTable(p.Ctx, "db", s.schema.Name)
	require.NoError(t, err)
	t.Cleanup(func() { rollbackActiveEngineTxn(t, p.Ctx, txn) })
	txn.GetWorkspace().StartStatement()
	require.NoError(t, txn.GetWorkspace().IncrStatementID(p.Ctx, false))

	_, readRel, readTxn, err := p.D.GetTable(p.Ctx, "db", s.schema.Name)
	require.NoError(t, err)
	defer rollbackActiveEngineTxn(t, p.Ctx, readTxn)
	reader, err := testutil.GetRelationReader(p.Ctx, p.D, readTxn, readRel, nil, p.Mp, t)
	require.NoError(t, err)
	closeReader := closeReaderOnce(t, reader.Close)
	defer closeReader()
	ret := testutil.EmptyBatchFromSchema(s.schema)
	defer ret.Clean(p.Mp)
	rows := batch.NewWithSize(2)
	rows.Attrs = []string{catalog.Row_ID, catalog.TableTailAttrPKVal}
	rows.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	rows.Vecs[1] = vector.NewVec(types.T_int32.ToType())
	t.Cleanup(func() { rows.Clean(p.Mp) })
	var count int
	for {
		ret.CleanOnlyData()
		done, err := reader.Read(p.Ctx, []string{s.schema.GetPrimaryKey().Name, catalog.Row_ID}, nil, p.Mp, ret)
		require.NoError(t, err)
		if done {
			break
		}
		count += ret.RowCount()
		for i := 0; i < ret.RowCount() && rows.Vecs[0].Length() < 5; i++ {
			require.NoError(t, rows.Vecs[0].UnionOne(ret.Vecs[1], int64(i), p.Mp))
			require.NoError(t, rows.Vecs[1].UnionOne(ret.Vecs[0], int64(i), p.Mp))
		}
	}
	closeReader()
	require.NoError(t, readTxn.Commit(p.Ctx))
	require.Equal(t, 10, count)
	rows.SetRowCount(rows.Vecs[0].Length())
	require.Equal(t, 5, rows.RowCount())
	return txn, rel, rows
}

func (s *starCountTable) mergeBeforeTransfer(rel engine.Relation) {
	t, p := s.t, s.p
	t.Helper()
	testutil2.MergeBlocks(t, 0, p.T.GetDB(), "db", s.schema, true)
	_, err := p.D.GetPartitionStateStats(p.Ctx, rel.GetDBID(p.Ctx), rel.GetTableID(p.Ctx))
	require.NoError(t, err)
}

func (s *starCountTable) commitTransfer(txn client.TxnOperator) {
	t, p := s.t, s.p
	t.Helper()
	require.NoError(t, txn.UpdateSnapshot(p.Ctx, p.D.Now()))
	ctx := context.WithValue(p.Ctx, disttae.UT_ForceTransCheck{}, "yes")
	require.NoError(t, txn.Commit(ctx))
	readTxn, rel := s.openTNTable()
	requireStarCount(t, p.Ctx, rel, 5)
	require.NoError(t, readTxn.Commit(p.Ctx))
}

func TestStarCountWithTransferredTombstones(t *testing.T) {
	s := newStarCountTransferTable(t)
	p := s.p
	txn, rel, rows := s.prepareTransfer()
	s.mergeBeforeTransfer(rel)

	// Write the old row IDs to a tombstone object after the merge.
	proc := rel.GetProcess().(*process.Process)
	w := colexec.NewCNS3TombstoneWriter(proc.Mp(), proc.GetFileService(), types.T_int32.ToType(), -1)
	defer func() { assert.NoError(t, w.Close()) }()
	require.NoError(t, w.Write(p.Ctx, rows))
	stats, err := w.Sync(p.Ctx)
	require.NoError(t, err)
	require.Len(t, stats, 1)

	b := batch.NewWithSize(1)
	b.Attrs = []string{catalog.ObjectMeta_ObjectStats}
	b.Vecs[0] = vector.NewVec(types.T_text.ToType())
	defer b.Clean(p.Mp)
	require.NoError(t, vector.AppendBytes(b.Vecs[0], stats[0].Marshal(), false, p.Mp))
	b.SetRowCount(1)
	ws := txn.GetWorkspace().(*disttae.Transaction)
	require.NoError(t, ws.WriteFile(
		disttae.DELETE, 0, rel.GetDBID(p.Ctx), rel.GetTableID(p.Ctx), "db", s.schema.Name,
		stats[0].ObjectLocation().String(), b, p.D.Engine.GetTNServices()[0]))
	s.commitTransfer(txn)
}

func TestStarCountWithTransferredInMemoryTombstones(t *testing.T) {
	s := newStarCountTransferTable(t)
	txn, rel, rows := s.prepareTransfer()
	require.NoError(t, rel.Delete(s.p.Ctx, rows, catalog.Row_ID))
	requireStarCount(t, s.p.Ctx, rel, 5)
	s.mergeBeforeTransfer(rel)
	s.commitTransfer(txn)
}
