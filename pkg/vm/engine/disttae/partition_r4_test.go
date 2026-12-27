// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

type r4PartitionService struct {
	partitionservice.PartitionService
	err error
}

func (*r4PartitionService) Enabled() bool { return true }
func (s *r4PartitionService) GetPartitionMetadata(_ context.Context, id uint64, _ client.TxnOperator) (partition.PartitionMetadata, error) {
	return partition.PartitionMetadata{TableID: id, Partitions: []partition.Partition{
		{PartitionID: 101, PartitionTableName: "a"},
		{PartitionID: 102, PartitionTableName: "b"},
	}}, s.err
}

func TestPartitionDDLR4Relation(t *testing.T) {
	eng := &Engine{}
	op, txn := newResetTxnForTest(t, eng)
	ps := &r4PartitionService{}
	txn.proc.Base.PartitionService = ps
	txn.proc.Base.TxnOperator = op
	txn.proc.Ctx = defines.AttachAccountId(t.Context(), 0)
	db := &txnDatabase{op: op, databaseId: 10, databaseName: "db"}
	txn.databaseOps.addCreateDatabase(genDatabaseKey(0, "db"), 1, db)
	add := func(id uint64, name string, flags uint64) *txnTable {
		obj := &txnTable{db: db, tableId: id, tableName: name, extraInfo: &api.SchemaExtra{FeatureFlag: flags}, eng: eng}
		txn.tableOps.addCreateTable(genTableKey(0, name, 10, "db"), 1, obj)
		return obj
	}
	parent := add(100, "t", features.Partitioned)
	t.Run("reset_after_alter", func(t *testing.T) {
		h := parent.NewRelationHandle().(*txnTableDelegate)
		require.NoError(t, h.Reset(op))
		require.True(t, h.combined.is)
		ps.err = moerr.NewInternalError(t.Context(), "injected layout error")
		defer func() { ps.err = nil }()
		require.ErrorIs(t, h.Reset(op), ps.err)
	})
	idx := add(200, "k", features.IndexTable)
	idx.extraInfo.ParentTableID = 100
	txn.tableOps.addCreatedInTxn(200, 2)
	first, second := add(101, "a", features.Partition), add(102, "b", features.Partition)
	parent.tableDef = &plan.TableDef{Indexes: []*plan.IndexDef{r8PartitionIndex("k", "k", false, "a")}}
	first.tableDef = &plan.TableDef{Indexes: []*plan.IndexDef{r8PartitionIndex("k", "ka", false, "a")}}
	first.extraInfo.IndexTables = []uint64{201}
	add(201, "ka", features.IndexTable).extraInfo.ParentTableID = 101
	add(202, "kb", features.IndexTable).extraInfo.ParentTableID = 102
	// Exercise each intermediate shape directly, even if an earlier stage
	// would have prevented the DDL from reaching it.
	raw := func(t *testing.T) {
		require.NotPanics(t, func() {
			r, err := openTxnTable(txn.proc.Ctx, idx, txn.proc, false, true)
			require.NoError(t, err)
			require.Same(t, idx, r)
		})
	}
	t.Run("before_parent_slot", raw)
	parent.extraInfo.IndexTables = []uint64{200}
	t.Run("before_last_child_slot", raw)
	second.tableDef = &plan.TableDef{Indexes: []*plan.IndexDef{r8PartitionIndex("k", "kb", false, "a")}}
	second.extraInfo.IndexTables = []uint64{202}
	t.Run("published", func(t *testing.T) {
		h := idx.NewRelationHandle().(*txnTableDelegate)
		require.NoError(t, h.Reset(op))
		require.True(t, h.combined.is)
		children, err := h.combined.tbl.tablesFunc()
		require.NoError(t, err)
		require.Len(t, children, 2)
		for i, r := range children {
			require.EqualValues(t, 201+i, r.GetTableID(txn.proc.Ctx))
		}
	})
	t.Run("missing_committed_mapping", func(t *testing.T) {
		txn.tableOps.rollbackLastStatement(2)
		second.extraInfo.IndexTables = nil
		var r engine.Relation
		var err error
		require.NotPanics(t, func() { r, err = openTxnTable(txn.proc.Ctx, idx, txn.proc, false, true) })
		require.Error(t, err)
		require.Nil(t, r)
	})
}

func TestPartitionDDLR5SlotReuse(t *testing.T) {
	eng := &Engine{}
	op, txn := newResetTxnForTest(t, eng)
	ps := &r4PartitionService{}
	txn.proc.Base.PartitionService = ps
	txn.proc.Base.TxnOperator = op
	txn.proc.Ctx = defines.AttachAccountId(t.Context(), 0)
	db := &txnDatabase{op: op, databaseId: 10, databaseName: "db"}
	txn.databaseOps.addCreateDatabase(genDatabaseKey(0, "db"), 1, db)
	add := func(id uint64, name string, flags uint64) *txnTable {
		obj := &txnTable{db: db, tableId: id, tableName: name, extraInfo: &api.SchemaExtra{FeatureFlag: flags}, eng: eng}
		txn.tableOps.addCreateTable(genTableKey(0, name, 10, "db"), 1, obj)
		return obj
	}
	parent := add(100, "t", features.Partitioned)
	idx := add(200, "k1", features.IndexTable)
	idx.extraInfo.ParentTableID = 100
	txn.tableOps.addCreatedInTxn(200, 2)
	// Parent already reuses slot 0 for the new index while children still hold
	// the dropped index IDs at slot 0.
	parent.extraInfo.IndexTables = []uint64{200}
	first, second := add(101, "a", features.Partition), add(102, "b", features.Partition)
	parent.tableDef = &plan.TableDef{Indexes: []*plan.IndexDef{r8PartitionIndex("k1", "k1", false, "a")}}
	first.tableDef = &plan.TableDef{Indexes: []*plan.IndexDef{r8PartitionIndex("k0", "k0a", false, "a")}}
	second.tableDef = &plan.TableDef{Indexes: []*plan.IndexDef{r8PartitionIndex("k0", "k0b", false, "a")}}
	first.extraInfo.IndexTables = []uint64{201}
	second.extraInfo.IndexTables = []uint64{202}
	add(201, "k0a", features.IndexTable).extraInfo.ParentTableID = 101
	add(202, "k0b", features.IndexTable).extraInfo.ParentTableID = 102

	const alterKey = "partitionservice.altering.100"
	const otherKey = "partitionservice.altering.999"

	t.Run("alter_in_progress_returns_raw_index", func(t *testing.T) {
		op.Set(alterKey, true)
		defer op.Delete(alterKey)
		r, err := openCreatedTable(txn.proc.Ctx, idx, txn.proc)
		require.NoError(t, err)
		require.Same(t, idx, r)

		h := idx.NewRelationHandle().(*txnTableDelegate)
		require.NoError(t, h.Reset(op))
		require.False(t, h.combined.is)

		// The parent itself stays combined so index backfill reads partition rows.
		pr, err := openCreatedTable(txn.proc.Ctx, parent, txn.proc)
		require.NoError(t, err)
		pdel, ok := pr.(*txnTableDelegate)
		require.True(t, ok)
		require.True(t, pdel.combined.is)
	})

	// The replay publishes the replacement index identity and backing IDs.
	add(211, "k1a", features.IndexTable).extraInfo.ParentTableID = 101
	add(212, "k1b", features.IndexTable).extraInfo.ParentTableID = 102
	first.tableDef.Indexes = []*plan.IndexDef{r8PartitionIndex("k1", "k1a", false, "a")}
	second.tableDef.Indexes = []*plan.IndexDef{r8PartitionIndex("k1", "k1b", false, "a")}
	first.extraInfo.IndexTables = []uint64{211}
	second.extraInfo.IndexTables = []uint64{212}
	t.Run("unrelated_parent_marker_keeps_combined", func(t *testing.T) {
		op.Set(otherKey, true)
		defer op.Delete(otherKey)
		r, err := openCreatedTable(txn.proc.Ctx, idx, txn.proc)
		require.NoError(t, err)
		del, ok := r.(*txnTableDelegate)
		require.True(t, ok)
		require.True(t, del.combined.is)
	})

	t.Run("after_alter_clears_index_is_combined", func(t *testing.T) {
		r, err := openCreatedTable(txn.proc.Ctx, idx, txn.proc)
		require.NoError(t, err)
		del, ok := r.(*txnTableDelegate)
		require.True(t, ok)
		require.True(t, del.combined.is)
	})

	t.Run("committed_index_ignores_alter_marker", func(t *testing.T) {
		txn.tableOps.rollbackLastStatement(2)
		op.Set(alterKey, true)
		defer op.Delete(alterKey)
		r, err := openCreatedTable(txn.proc.Ctx, idx, txn.proc)
		require.NoError(t, err)
		del, ok := r.(*txnTableDelegate)
		require.True(t, ok)
		require.True(t, del.combined.is)
	})
}

func r8PartitionIndex(name, hidden string, unique bool, parts ...string) *plan.IndexDef {
	return &plan.IndexDef{
		IndexName: name, IndexTableName: hidden, Unique: unique,
		TableExist: true, Parts: parts,
	}
}

func newPartitionTestEngine() *Engine {
	eng := &Engine{}
	cc := cache.NewCatalog()
	cc.UpdateDuration(types.TS{}, types.MaxTs())
	eng.catalog.Store(cc)
	return eng
}

func TestPartitionDDLR8IndexIdentity(t *testing.T) {
	eng := newPartitionTestEngine()
	op, txn := newResetTxnForTest(t, eng)
	txn.proc.Base.PartitionService = &r4PartitionService{}
	txn.proc.Base.TxnOperator = op
	txn.proc.Ctx = defines.AttachAccountId(t.Context(), 0)
	ctx := txn.proc.Ctx
	db := &txnDatabase{op: op, databaseId: 10, databaseName: "db"}
	txn.databaseOps.addCreateDatabase(genDatabaseKey(0, "db"), 1, db)
	add := func(id uint64, name string, flags uint64, parentID uint64, indexes ...*plan.IndexDef) *txnTable {
		obj := &txnTable{
			db: db, tableId: id, tableName: name, eng: eng,
			extraInfo: &api.SchemaExtra{FeatureFlag: flags, ParentTableID: parentID},
			tableDef:  &plan.TableDef{TblId: id, Name: name, Indexes: indexes},
		}
		txn.tableOps.addCreateTable(genTableKey(0, name, 10, "db"), 1, obj)
		return obj
	}
	parent := add(100, "t", features.Partitioned, 0,
		r8PartitionIndex("k-0", "k", false, "a"), r8PartitionIndex("uk", "u", true, "b", "id"))
	first := add(101, "a", features.Partition, 0,
		r8PartitionIndex("k-0", "ka", false, "a"), r8PartitionIndex("uk", "ua", true, "b", "id"))
	second := add(102, "b", features.Partition, 0,
		r8PartitionIndex("UK", "ub", true, "b", "id"), r8PartitionIndex("k-0", "kb", false, "a"))
	parent.extraInfo.IndexTables = []uint64{200, 210}
	first.extraInfo.IndexTables = []uint64{201, 211}
	second.extraInfo.IndexTables = []uint64{212, 202}
	regular := add(200, "k", features.IndexTable, 100)
	unique := add(210, "u", features.IndexTable, 100)
	add(201, "ka", features.IndexTable, 101)
	add(211, "ua", features.IndexTable, 101)
	add(202, "kb", features.IndexTable, 102)
	uniqueChild := add(212, "ub", features.IndexTable, 102)
	add(222, "other_b", features.IndexTable, 102)

	// Open both logical index handles with the same published parent. A
	// historical child may already have the reverse physical index order.
	for _, tc := range []struct {
		index *txnTable
		ids   []uint64
	}{
		{regular, []uint64{201, 202}},
		{unique, []uint64{211, 212}},
	} {
		t.Run(tc.index.tableName, func(t *testing.T) {
			rel, err := openTxnTable(ctx, tc.index, txn.proc, false, true)
			require.NoError(t, err)
			handle, ok := rel.(*txnTableDelegate)
			require.True(t, ok)
			require.True(t, handle.combined.is)
			children, err := handle.combined.tbl.tablesFunc()
			require.NoError(t, err)
			require.Len(t, children, 2)
			for i, child := range children {
				require.Equal(t, tc.ids[i], child.GetTableID(ctx))
			}
		})
	}

	// These states must reject a committed index open. Neither a partial
	// combined relation nor another index at the old ordinal is acceptable.
	badMapping := func(t *testing.T) {
		rel, err := openTxnTable(ctx, unique, txn.proc, false, true)
		require.Error(t, err)
		require.Nil(t, rel)
	}
	indexes, ids := second.tableDef.Indexes, second.extraInfo.IndexTables
	t.Run("missing_logical_index", func(t *testing.T) {
		defer func() {
			second.tableDef.Indexes = indexes
			second.extraInfo.IndexTables = ids
		}()
		second.tableDef.Indexes = []*plan.IndexDef{indexes[1], r8PartitionIndex("other", "other_b", true, "b", "id")}
		second.extraInfo.IndexTables = []uint64{202, 222}
		badMapping(t)
	})
	t.Run("wrong_parts", func(t *testing.T) {
		defer func() { second.tableDef.Indexes = indexes }()
		second.tableDef.Indexes = []*plan.IndexDef{r8PartitionIndex("uk", "ub", true, "a", "id"), indexes[1]}
		badMapping(t)
	})
	t.Run("ambiguous_identity", func(t *testing.T) {
		defer func() { second.tableDef.Indexes = indexes }()
		second.tableDef.Indexes = []*plan.IndexDef{indexes[0], indexes[1], r8PartitionIndex("uk", "other_b", true, "b", "id")}
		badMapping(t)
	})
	t.Run("missing_backing_relation", func(t *testing.T) {
		defer func() { second.tableDef.Indexes = indexes }()
		second.tableDef.Indexes = []*plan.IndexDef{r8PartitionIndex("uk", "absent", true, "b", "id"), indexes[1]}
		rel, err := openTxnTable(ctx, unique, txn.proc, false, true)
		require.ErrorContains(t, err, `missing backing index "absent" on table 102`)
		require.Nil(t, rel)
	})
	t.Run("missing_published_id", func(t *testing.T) {
		defer func() { second.extraInfo.IndexTables = ids }()
		second.extraInfo.IndexTables = []uint64{222, 202}
		badMapping(t)
	})
	t.Run("wrong_owner", func(t *testing.T) {
		defer func() { uniqueChild.extraInfo.ParentTableID = 102 }()
		uniqueChild.extraInfo.ParentTableID = 101
		badMapping(t)
	})
}

func TestPartitionDDLR6CombinedRelations(t *testing.T) {
	eng := &Engine{}
	op, txn := newResetTxnForTest(t, eng)
	ps := &r4PartitionService{}
	txn.proc.Base.PartitionService = ps
	txn.proc.Base.TxnOperator = op
	txn.proc.Ctx = defines.AttachAccountId(t.Context(), 0)
	db := &txnDatabase{op: op, databaseId: 10, databaseName: "db"}
	txn.databaseOps.addCreateDatabase(genDatabaseKey(0, "db"), 1, db)
	add := func(id uint64, name string, flags uint64) *txnTable {
		obj := &txnTable{db: db, tableId: id, tableName: name, extraInfo: &api.SchemaExtra{FeatureFlag: flags}, eng: eng}
		txn.tableOps.addCreateTable(genTableKey(0, name, 10, "db"), 1, obj)
		return obj
	}
	parent := add(100, "t", features.Partitioned)
	add(101, "a", features.Partition)
	add(102, "b", features.Partition)

	type combinedRelProvider interface {
		CombinedRelations(context.Context) ([]engine.Relation, bool, error)
	}

	r, err := openCreatedTable(txn.proc.Ctx, parent, txn.proc)
	require.NoError(t, err)
	provider, ok := r.(combinedRelProvider)
	require.True(t, ok, "combined delegate must expose CombinedRelations(ctx)")
	children, isCombined, err := provider.CombinedRelations(txn.proc.Ctx)
	require.NoError(t, err)
	require.True(t, isCombined)
	require.Len(t, children, 2)
	require.EqualValues(t, 101, children[0].GetTableID(txn.proc.Ctx))
	require.EqualValues(t, 102, children[1].GetTableID(txn.proc.Ctx))

	plain := &txnTableDelegate{origin: add(103, "plain", 0)}
	plainProvider, ok := engine.Relation(plain).(combinedRelProvider)
	require.True(t, ok)
	none, isCombined, err := plainProvider.CombinedRelations(txn.proc.Ctx)
	require.NoError(t, err)
	require.False(t, isCombined)
	require.Nil(t, none)
}

func TestPartitionDDLR7BuildBlockReadersCombined(t *testing.T) {
	const service = "r7-combined-block-readers-test"
	admission := new(remoteMembershipFilterAdmission)
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, nil)
	moruntime.SetupServiceBasedRuntime(service, rt)
	rt.SetGlobalVariables(moruntime.CNMemoryThrottler, admission)

	proc := testutil.NewProcess(t)
	e := &Engine{service: service, fs: proc.GetFileService()}
	tableDef := &plan.TableDef{
		Name: "pt_multi_cn",
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
	}
	payload := append([]byte{docfilter.TagSorted64}, make([]byte, 8)...)

	makePart := func(blocks int, seed byte) engine.RelData {
		d := readutil.NewBlockListRelationData(0)
		for i := 0; i < blocks; i++ {
			blk := objectio.BlockInfo{BlockID: objectio.Blockid{seed, byte(i + 1)}}
			d.AppendBlockInfo(&blk)
		}
		require.NoError(t, d.AttachTombstones(&mockTombstoner{}))
		return d
	}

	for _, tc := range []struct {
		name       string
		partBlocks []int
		num        int
	}{
		{"empty_combined", []int{0, 0}, 2},
		{"single_partition_many_readers", []int{3}, 2},
		{"single_partition_padded", []int{1}, 3},
		{"two_partitions_balanced", []int{3, 2}, 4},
		{"four_partitions_merged_into_two", []int{1, 2, 1, 1}, 2},
		{"four_partitions_merged_into_one", []int{2, 1, 1, 1}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			beforeAcq := admission.acquired.Load()
			beforeRel := admission.released.Load()
			combined := newCombinedRelData()
			for i, cnt := range tc.partBlocks {
				part := makePart(cnt, byte(i+1))
				combined.tables = append(combined.tables, part)
				combined.cnt += part.DataCnt()
			}
			var readers []engine.Reader
			var err error
			require.NotPanics(t, func() {
				readers, err = e.BuildBlockReaders(
					t.Context(),
					proc,
					timestamp.Timestamp{},
					nil,
					tableDef,
					combined,
					tc.num,
					engine.FilterHint{MembershipFilterBytes: payload},
				)
			})
			require.NoError(t, err)
			require.Len(t, readers, tc.num)
			for _, rd := range readers {
				require.NoError(t, rd.Close())
			}
			require.Equal(t, admission.acquired.Load()-beforeAcq, admission.released.Load()-beforeRel)
		})
	}

	// Preserve existing CombinedRelData.Split contract tested by TestCombinedRelData_Split.
	require.PanicsWithValue(t, "not implemented", func() {
		(&CombinedRelData{}).Split(0)
	})
}

func TestPartitionDDLR7CombinedRelationsCtxAndRace(t *testing.T) {
	type combinedRelProvider interface {
		CombinedRelations(context.Context) ([]engine.Relation, bool, error)
	}

	t.Run("account_switched_ctx_and_missing_child_error", func(t *testing.T) {
		eng := newPartitionTestEngine()
		op, txn := newResetTxnForTest(t, eng)
		ps := &r4PartitionService{}
		txn.proc.Base.PartitionService = ps
		txn.proc.Base.TxnOperator = op
		// Process context is bound to subscriber account 2, while publisher tables live in account 1.
		subCtx := defines.AttachAccountId(t.Context(), 2)
		pubCtx := defines.AttachAccountId(t.Context(), 1)
		txn.proc.Ctx = subCtx
		db := &txnDatabase{op: op, databaseId: 10, databaseName: "pub_db"}
		txn.databaseOps.addCreateDatabase(genDatabaseKey(1, "pub_db"), 1, db)
		addPub := func(id uint64, name string, flags uint64) *txnTable {
			obj := &txnTable{db: db, accountId: 1, tableId: id, tableName: name, extraInfo: &api.SchemaExtra{FeatureFlag: flags}, eng: eng}
			txn.tableOps.addCreateTable(genTableKey(1, name, 10, "pub_db"), 1, obj)
			return obj
		}
		parent := addPub(100, "pt", features.Partitioned)
		addPub(101, "a", features.Partition)
		addPub(102, "b", features.Partition)

		r, err := openTxnTable(pubCtx, parent, txn.proc, true, false)
		require.NoError(t, err)
		provider, ok := r.(combinedRelProvider)
		require.True(t, ok, "combined delegate must expose CombinedRelations(ctx)")

		children, isCombined, err := provider.CombinedRelations(pubCtx)
		require.NoError(t, err)
		require.True(t, isCombined)
		require.Len(t, children, 2)
		require.EqualValues(t, 101, children[0].GetTableID(pubCtx))
		require.EqualValues(t, 102, children[1].GetTableID(pubCtx))

		// Wrong tenant ctx must report an error rather than silently returning an empty list.
		_, _, err = provider.CombinedRelations(subCtx)
		require.Error(t, err)
	})

	t.Run("concurrent_first_read_race_and_complete_slice", func(t *testing.T) {
		eng := newPartitionTestEngine()
		op, txn := newResetTxnForTest(t, eng)
		ps := &r4PartitionService{}
		txn.proc.Base.PartitionService = ps
		txn.proc.Base.TxnOperator = op
		ctx := defines.AttachAccountId(t.Context(), 0)
		txn.proc.Ctx = ctx
		db := &txnDatabase{op: op, databaseId: 10, databaseName: "db"}
		txn.databaseOps.addCreateDatabase(genDatabaseKey(0, "db"), 1, db)
		add := func(id uint64, name string, flags uint64) *txnTable {
			obj := &txnTable{db: db, tableId: id, tableName: name, extraInfo: &api.SchemaExtra{FeatureFlag: flags}, eng: eng}
			txn.tableOps.addCreateTable(genTableKey(0, name, 10, "db"), 1, obj)
			return obj
		}
		parent := add(100, "pt", features.Partitioned)
		add(101, "a", features.Partition)
		add(102, "b", features.Partition)

		r, err := openTxnTable(ctx, parent, txn.proc, true, false)
		require.NoError(t, err)
		del := r.(*txnTableDelegate)

		const workers = 8
		start := make(chan struct{})
		var wg sync.WaitGroup
		var errs atomic.Int64
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				rels, err := del.combined.tbl.tablesFunc()
				if err != nil || len(rels) != 2 {
					errs.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		require.Zero(t, errs.Load())
	})

	t.Run("second_child_failure_retry_and_cancel_isolation", func(t *testing.T) {
		eng := newPartitionTestEngine()
		op, txn := newResetTxnForTest(t, eng)
		ps := &r4PartitionService{}
		txn.proc.Base.PartitionService = ps
		txn.proc.Base.TxnOperator = op
		ctx := defines.AttachAccountId(t.Context(), 0)
		txn.proc.Ctx = ctx
		db := &txnDatabase{op: op, databaseId: 10, databaseName: "db"}
		txn.databaseOps.addCreateDatabase(genDatabaseKey(0, "db"), 1, db)
		add := func(id uint64, name string, flags uint64) *txnTable {
			obj := &txnTable{db: db, tableId: id, tableName: name, extraInfo: &api.SchemaExtra{FeatureFlag: flags}, eng: eng}
			txn.tableOps.addCreateTable(genTableKey(0, name, 10, "db"), 1, obj)
			return obj
		}
		parent := add(100, "pt", features.Partitioned)
		add(101, "a", features.Partition)
		// Omit child "b" initially so the first attempt fails on the second child.
		r, err := openTxnTable(ctx, parent, txn.proc, true, false)
		require.NoError(t, err)
		provider, ok := r.(combinedRelProvider)
		require.True(t, ok)

		_, _, err = provider.CombinedRelations(ctx)
		require.Error(t, err)

		// Now install child "b", verify a cancelled caller fails without poisoning
		// the cache, and a live caller resolves and caches all children.
		add(102, "b", features.Partition)
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()
		_, _, err = provider.CombinedRelations(cancelledCtx)
		require.ErrorIs(t, err, context.Canceled)

		rels, isCombined, err := provider.CombinedRelations(ctx)
		require.NoError(t, err)
		require.True(t, isCombined)
		require.Len(t, rels, 2)
		require.EqualValues(t, 101, rels[0].GetTableID(ctx))
		require.EqualValues(t, 102, rels[1].GetTableID(ctx))
	})
}
