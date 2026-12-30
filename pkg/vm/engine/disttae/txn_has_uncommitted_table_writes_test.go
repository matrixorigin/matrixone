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

package disttae

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestHasUncommittedTableWrites(t *testing.T) {
	for _, account := range []uint32{7, 8} {
		for _, database := range []uint64{11, 12} {
			for _, table := range []uint64{21, 22} {
				for _, typ := range []int{INSERT, DELETE, ALTER, SOFT_DELETE_OBJECT} {
					for _, rows := range []int{-1, 0, 1, 4} {
						for _, file := range []string{"", "file"} {
							t.Run(fmt.Sprintf("%d/%d/%d/%d/%d/%s", account, database, table, typ, rows, file), func(t *testing.T) {
								var b *batch.Batch
								if rows >= 0 {
									b = batch.NewWithSize(0)
									b.SetRowCount(rows)
								}
								txn := &Transaction{writes: []Entry{{accountId: account, databaseId: database, tableId: table, typ: typ, bat: b, fileName: file}}}
								want := account == 7 && database == 11 && table == 21 && (rows > 0 || file != "" || typ == SOFT_DELETE_OBJECT)
								require.Equal(t, want, txn.HasUncommittedTableWrites(7, 11, 21))
								// A rolled-back/remapped entry no longer in the active
								// workspace must not leave a sticky dirty-table flag.
								txn.writes = nil
								require.False(t, txn.HasUncommittedTableWrites(7, 11, 21))
							})
						}
					}
				}
			}
		}
	}
}

type workspacePhysicalMemberRel struct {
	engine.Relation
	db, table uint64
}

func (r *workspacePhysicalMemberRel) GetDBID(context.Context) uint64    { return r.db }
func (r *workspacePhysicalMemberRel) GetTableID(context.Context) uint64 { return r.table }

func TestCombinedPhysicalWriteTableIDs(t *testing.T) {
	broken := errors.New("membership resolver failed")
	member := func(db, id uint64) engine.Relation { return &workspacePhysicalMemberRel{db: db, table: id} }
	for _, tc := range []struct {
		name string
		rels []engine.Relation
		err  error
		want []uint64
	}{
		{name: "all members", rels: []engine.Relation{member(11, 22), member(11, 23)}, want: []uint64{21, 22, 23}},
		{name: "no members"},
		{name: "nil child after valid child", rels: []engine.Relation{member(11, 22), nil}},
		{name: "wrong database", rels: []engine.Relation{member(12, 22)}},
		{name: "zero child identity", rels: []engine.Relation{member(11, 0)}},
		{name: "resolver error", err: broken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := newCombinedTxnTable(nil, func() ([]engine.Relation, error) { return tc.rels, tc.err }, nil, nil)
			ids, err := table.physicalWriteTableIDs(t.Context(), 11, 21)
			if tc.want != nil {
				require.NoError(t, err)
				require.Equal(t, tc.want, ids)
			} else {
				require.Error(t, err)
				require.Nil(t, ids)
			}
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			}
		})
	}
	var missing *combinedTxnTable
	_, err := missing.physicalWriteTableIDs(t.Context(), 11, 21)
	require.Error(t, err)
	table := newCombinedTxnTable(nil, func() ([]engine.Relation, error) { return []engine.Relation{member(11, 22)}, nil }, nil, nil)
	_, err = table.physicalWriteTableIDs(t.Context(), 11, 0)
	require.Error(t, err)
	_, err = (&combinedTxnTable{}).physicalWriteTableIDs(t.Context(), 11, 21)
	require.Error(t, err)
}

func TestHasUncommittedPhysicalMemberWrites(t *testing.T) {
	for _, account := range []uint32{7, 8} {
		for _, db := range []uint64{11, 12} {
			for _, id := range []uint64{21, 22, 23, 24} {
				for _, typ := range []int{INSERT, DELETE, SOFT_DELETE_OBJECT} {
					t.Run(fmt.Sprintf("%d/%d/%d/%d", account, db, id, typ), func(t *testing.T) {
						b := batch.NewWithSize(0)
						b.SetRowCount(1)
						txn := &Transaction{writes: []Entry{{accountId: account, databaseId: db, tableId: id, typ: typ, bat: b}}}
						require.Equal(t, account == 7 && db == 11 && id != 24, txn.HasUncommittedTableWrites(7, 11, 21, 22, 23))
						require.False(t, txn.HasUncommittedTableWrites(7, 11))
						require.False(t, txn.HasUncommittedTableWrites(7, 11, 99, 100))
						txn.writes = nil
						require.False(t, txn.HasUncommittedTableWrites(7, 11, 21, 22, 23))
					})
				}
			}
		}
	}
}

func TestRawTxnTablePhysicalWriteMembership(t *testing.T) {
	ctx := t.Context()
	ordinary := &txnTable{tableId: 21}
	ids, err := ordinary.GetPhysicalWriteTableIDs(ctx)
	require.NoError(t, err)
	require.Equal(t, []uint64{21}, ids)
	raw := &txnTable{tableId: 21, extraInfo: &api.SchemaExtra{FeatureFlag: features.Partitioned}}
	ids, err = raw.GetPhysicalWriteTableIDs(ctx)
	require.ErrorContains(t, err, "cannot verify current partitioned table membership")
	require.Nil(t, ids)
	legacy := &txnTable{tableId: 21, partitioned: 1}
	_, err = legacy.GetPhysicalWriteTableIDs(ctx)
	require.Error(t, err)
	var absent *txnTable
	_, err = absent.GetPhysicalWriteTableIDs(ctx)
	require.Error(t, err)
	_, err = (&txnTable{}).GetPhysicalWriteTableIDs(ctx)
	require.Error(t, err)
	delegate := &txnTableDelegate{origin: ordinary}
	ids, err = delegate.GetPhysicalWriteTableIDs(ctx)
	require.NoError(t, err)
	require.Equal(t, []uint64{21}, ids)
	delegate.origin = raw
	_, err = delegate.GetPhysicalWriteTableIDs(ctx)
	require.Error(t, err)
	for _, tc := range []struct {
		name string
		md   partition.PartitionMetadata
		want []uint64
	}{
		{name: "complete", md: partition.PartitionMetadata{TableID: 21, Partitions: []partition.Partition{{PartitionID: 22, PrimaryTableID: 21, PartitionTableName: "p0"}, {PartitionID: 23, PrimaryTableID: 21, PartitionTableName: "p1"}}}, want: []uint64{21, 22, 23}},
		{name: "missing metadata"},
		{name: "empty members", md: partition.PartitionMetadata{TableID: 21}},
		{name: "wrong root", md: partition.PartitionMetadata{TableID: 99, Partitions: []partition.Partition{{PartitionID: 22, PrimaryTableID: 99, PartitionTableName: "p0"}}}},
		{name: "wrong owner", md: partition.PartitionMetadata{TableID: 21, Partitions: []partition.Partition{{PartitionID: 22, PrimaryTableID: 99, PartitionTableName: "p0"}}}},
		{name: "zero member id", md: partition.PartitionMetadata{TableID: 21, Partitions: []partition.Partition{{PrimaryTableID: 21, PartitionTableName: "p0"}}}},
		{name: "root used as member", md: partition.PartitionMetadata{TableID: 21, Partitions: []partition.Partition{{PartitionID: 21, PrimaryTableID: 21, PartitionTableName: "p0"}}}},
		{name: "missing child name", md: partition.PartitionMetadata{TableID: 21, Partitions: []partition.Partition{{PartitionID: 22, PrimaryTableID: 21}}}},
		{name: "duplicate member id", md: partition.PartitionMetadata{TableID: 21, Partitions: []partition.Partition{{PartitionID: 22, PrimaryTableID: 21, PartitionTableName: "p0"}, {PartitionID: 22, PrimaryTableID: 21, PartitionTableName: "p1"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := partitionPhysicalWriteTableIDs(ctx, 21, tc.md)
			if tc.want != nil {
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			} else {
				require.ErrorContains(t, err, "cannot verify current partitioned table membership")
				require.Nil(t, got)
			}
		})
	}
}
