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

package partitionservice_test

import (
	"reflect"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func extractInheritedLegacyBinaryPrefixIndexes(t *testing.T, opts executor.StatementOption) map[string]bool {
	t.Helper()
	field := reflect.ValueOf(opts).FieldByName("inheritedLegacyBinaryPrefixIndexes")
	require.True(t, field.IsValid(), "StatementOption must carry inheritedLegacyBinaryPrefixIndexes")
	if field.IsNil() {
		return nil
	}
	out := make(map[string]bool, field.Len())
	iter := field.MapRange()
	for iter.Next() {
		out[iter.Key().String()] = iter.Value().Bool()
	}
	return out
}

func TestVarbinaryPrefixIndexPartitionReplay(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 7)
	compiler := sqlplan.NewMockOptimizer(false).CurrentContext()
	parse := func(sql string) *tree.CreateTable {
		t.Helper()
		stmt, err := mysql.ParseOne(ctx, sql, 1)
		require.NoError(t, err, sql)
		t.Cleanup(stmt.Free)
		return stmt.(*tree.CreateTable)
	}
	const ddl = "create table src (id int, k int, b varbinary(40), primary key (id, k), unique key uq_kb (k, b(4)), key idx_b (b(4)), key idx_v1 (b(4))) partition by range(k) (partition p0 values less than (100))"
	built, err := sqlplan.BuildPlan(compiler, parse(ddl), false)
	require.NoError(t, err)
	source := built.GetDdl().GetCreateTable().TableDef
	source.DbName, source.TblId = "tpch", 91
	source.Createsql = ddl

	// Simulate pre-upgrade legacy unmarked uq_kb & idx_b alongside a newly added bytes_v1 idx_v1.
	for _, idx := range source.Indexes {
		if idx.IndexName == "uq_kb" || idx.IndexName == "idx_b" {
			idx.IndexAlgoParams = `{"prefix_lengths":"b:4"}`
		}
	}

	t.Run("Create_and_AddPartitions_inherit_root_legacy_indexes", func(t *testing.T) {
		txn := &visibilityReplayTxn{}
		tx := &visibilityReplayTxnExecutor{t: t, txn: txn, tableID: source.TblId}
		var captured []map[string]bool
		tx.onCreate = func(_ string, opts executor.StatementOption) {
			captured = append(captured, extractInheritedLegacyBinaryPrefixIndexes(t, opts))
		}
		store := partitionservice.NewStorage("test", visibilityReplayExecutor{t: t, txn: tx},
			visibilityReplayEngine{t: t, txn: txn, def: source}, sqlplan.ValidatePartitionGeneratedDeclarations, sqlplan.RestorePartitionPredicate)

		meta := partition.PartitionMetadata{
			TableID:      source.TblId,
			DatabaseName: source.DbName,
			TableName:    source.Name,
			Partitions:   []partition.Partition{{Name: "p0", PartitionTableName: "%!%p0%!%src", Expr: &plan.Expr{}}},
		}
		require.NoError(t, store.Create(ctx, source, parse(ddl), meta, txn))
		require.Len(t, captured, 1)
		require.Equal(t, map[string]bool{"uq_kb": true, "idx_b": true}, captured[0])

		tx.statements = nil
		added := []partition.Partition{{Name: "p1", PartitionTableName: "%!%p1%!%src", Expr: &plan.Expr{}}}
		require.NoError(t, store.AddPartitions(ctx, source, meta, added, txn))
		require.Len(t, captured, 2)
		require.Equal(t, map[string]bool{"uq_kb": true, "idx_b": true}, captured[1])
	})

	t.Run("Redefine_clears_legacy_indexes_to_upgrade_to_bytes_v1", func(t *testing.T) {
		txn := &visibilityReplayTxn{}
		tx := &visibilityReplayTxnExecutor{t: t, txn: txn, tableID: source.TblId}
		var captured []map[string]bool
		tx.onCreate = func(_ string, opts executor.StatementOption) {
			captured = append(captured, extractInheritedLegacyBinaryPrefixIndexes(t, opts))
		}
		store := partitionservice.NewStorage("test", visibilityReplayExecutor{t: t, txn: tx},
			visibilityReplayEngine{t: t, txn: txn, def: source}, sqlplan.ValidatePartitionGeneratedDeclarations, sqlplan.RestorePartitionPredicate)

		redefStmt := parse("create table src (id int, k int, b varbinary(40), primary key (id, k)) partition by hash(k) partitions 2")
		require.NoError(t, store.Redefine(ctx, source.TblId, redefStmt.PartitionOption, txn))
		require.Len(t, captured, 1)
		require.Empty(t, captured[0])
	})

	t.Run("Unknown_encoding_fails_closed", func(t *testing.T) {
		bad := sqlplan.DeepCopyTableDef(source, true)
		bad.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:4","binary_prefix_encoding":"bytes_v99"}`

		txn := &visibilityReplayTxn{}
		tx := &visibilityReplayTxnExecutor{t: t, txn: txn, tableID: bad.TblId}
		store := partitionservice.NewStorage("test", visibilityReplayExecutor{t: t, txn: tx},
			visibilityReplayEngine{t: t, txn: txn, def: bad}, sqlplan.ValidatePartitionGeneratedDeclarations, sqlplan.RestorePartitionPredicate)

		meta := partition.PartitionMetadata{
			TableID:      bad.TblId,
			DatabaseName: bad.DbName,
			TableName:    bad.Name,
			Partitions:   []partition.Partition{{Name: "p0", PartitionTableName: "%!%p0%!%src", Expr: &plan.Expr{}}},
		}
		require.ErrorContains(t, store.Create(ctx, bad, parse(ddl), meta, txn), "unsupported binary prefix encoding")
		require.Error(t, store.AddPartitions(ctx, bad, meta, []partition.Partition{{Name: "p1", PartitionTableName: "%!%p1%!%src", Expr: &plan.Expr{}}}, txn))
		redefStmt := parse("create table src (id int, k int, b varbinary(40), primary key (id, k)) partition by hash(k) partitions 2")
		require.Error(t, store.Redefine(ctx, bad.TblId, redefStmt.PartitionOption, txn))
	})
}
