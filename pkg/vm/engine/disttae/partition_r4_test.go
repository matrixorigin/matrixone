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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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
		CombinedRelations() ([]engine.Relation, bool, error)
	}

	r, err := openCreatedTable(txn.proc.Ctx, parent, txn.proc)
	require.NoError(t, err)
	provider, ok := r.(combinedRelProvider)
	require.True(t, ok, "combined delegate must expose CombinedRelations")
	children, isCombined, err := provider.CombinedRelations()
	require.NoError(t, err)
	require.True(t, isCombined)
	require.Len(t, children, 2)
	require.EqualValues(t, 101, children[0].GetTableID(txn.proc.Ctx))
	require.EqualValues(t, 102, children[1].GetTableID(txn.proc.Ctx))

	plain := &txnTableDelegate{origin: add(103, "plain", 0)}
	plainProvider, ok := engine.Relation(plain).(combinedRelProvider)
	require.True(t, ok)
	none, isCombined, err := plainProvider.CombinedRelations()
	require.NoError(t, err)
	require.False(t, isCombined)
	require.Nil(t, none)
}
