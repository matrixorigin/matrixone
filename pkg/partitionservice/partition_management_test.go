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

package partitionservice

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR2MissingCatalogRows(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	meta := partition.PartitionMetadata{TableID: 21, Partitions: []partition.Partition{
		{PartitionID: 1, Name: "p0"}, {PartitionID: 2, Name: "p1", Position: 1}, {PartitionID: 3, Name: "p2", Position: 2},
	}}
	for _, affected := range []uint64{0, 1} {
		var writes []string
		st := &storage{exec: repartitionTestExecutor{run: func(sql string, _ executor.StatementOption) (executor.Result, error) {
			writes = append(writes, sql)
			return executor.Result{AffectedRows: affected}, nil
		}}}
		err := st.DropPartitions(ctx, &plan.TableDef{TblId: 21}, meta, []string{"p1", "p2"}, []*plan.PartitionDef{{Def: &plan.Expr{}}}, nil)
		require.Error(t, err, "writes %v", writes)
		require.Len(t, writes, 1)
		require.Contains(t, writes[0], "partition_id in (2,3)")
	}
}

// Wrap the real transaction cache and advance only the statement snapshot.
type partitionSnapshotTxn struct {
	client.TxnOperator
	ts int64
}

func (op *partitionSnapshotTxn) Txn() txn.TxnMeta {
	meta := op.TxnOperator.Txn()
	meta.SnapshotTS.PhysicalTime = op.ts
	return meta
}

func TestPartitionDDLR2SnapshotCache(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	base, closeTxn := client.NewTestTxnOperator(ctx)
	defer closeTxn()
	op := &partitionSnapshotTxn{TxnOperator: base, ts: 10}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	calls := 0
	st := &storage{exec: repartitionTestExecutor{run: func(q string, _ executor.StatementOption) (executor.Result, error) {
		calls++
		var values []any
		if strings.Contains(q, "partition_count") {
			values = []any{"t", "db", "Range", "range(id)", uint32(1)}
		} else {
			if op.ts == 12 {
				return executor.Result{}, nil
			}
			values = []any{uint64(op.ts), "physical", "p0", uint32(0), "values less than (10)", ""}
		}
		b := batch.NewWithSize(len(values))
		for i, val := range values {
			switch v := val.(type) {
			case string:
				b.Vecs[i] = vector.NewVec(types.T_varchar.ToType())
				require.NoError(t, vector.AppendBytes(b.Vecs[i], []byte(v), false, mp))
			case uint32:
				b.Vecs[i] = vector.NewVec(types.T_uint32.ToType())
				require.NoError(t, vector.AppendFixed(b.Vecs[i], v, false, mp))
			case uint64:
				b.Vecs[i] = vector.NewVec(types.T_uint64.ToType())
				require.NoError(t, vector.AppendFixed(b.Vecs[i], v, false, mp))
			}
		}
		b.SetRowCount(1)
		return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}, nil
	}}}
	for _, ts := range []int64{10, 10, 11} {
		op.ts = ts
		meta, ok, err := st.GetMetadata(ctx, 1, op)
		require.NoError(t, err)
		require.True(t, ok)
		require.EqualValues(t, ts, meta.Partitions[0].PartitionID)
	}
	require.Equal(t, 4, calls)
	op.ts = 12
	for range 2 {
		_, ok, err := st.GetMetadata(ctx, 1, op)
		require.Error(t, err)
		require.False(t, ok)
	}
	require.Equal(t, 8, calls, "inconsistent reads must not enter the cache")
}

type legacyPartitionStore struct {
	*memStorage
	truncated uint64
}

func (s *legacyPartitionStore) TruncatePartitions(ctx context.Context, _ *plan.TableDef, meta partition.PartitionMetadata, names []string, _ client.TxnOperator) error {
	mask, err := ResolvePartitionNames(ctx, meta, names)
	if err != nil {
		return err
	}
	for i, chosen := range mask {
		if chosen {
			s.truncated = meta.Partitions[i].PartitionID
		}
	}
	return nil
}

func TestPartitionDDLR2LegacyNames(t *testing.T) {
	store := &legacyPartitionStore{memStorage: newMemPartitionStorage().(*memStorage)}
	old := &partitionTable{def: &plan.TableDef{TblId: 1}, metadata: partition.PartitionMetadata{TableID: 1, Method: partition.PartitionMethod_Hash, Partitions: []partition.Partition{
		{Name: "p0", PartitionID: 42}, {Name: "p1", PartitionID: 73, Position: 1},
	}}}
	store.committed[1] = old
	svc := NewService(Config{}, store)
	for _, tc := range []struct {
		parts string
		valid bool
	}{
		{"partition p1,partition p0", true}, {"partition p1", false}, {"partition p1,partition P1", false},
	} {
		old.def.Createsql = "create table t(id int) partition by hash(id) partitions 2 (" + tc.parts + ")"
		store.truncated = 0
		err := svc.TruncatePartitions(t.Context(), 1, []string{"p1"}, nil)
		if tc.valid {
			require.NoError(t, err)
			require.EqualValues(t, 42, store.truncated)
		} else {
			require.Error(t, err)
			require.Zero(t, store.truncated)
		}
		require.Equal(t, "p0", old.metadata.Partitions[0].Name)
	}
}
