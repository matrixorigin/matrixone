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

package partitionservice

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
)

func TestHashPartitionGrowthPhysicalReplay(t *testing.T) {
	stmt := getCreateTableStatement(t, "create table t(a int, b int) partition by hash(a) partitions 2 cluster by (a, b)")
	defer stmt.Free()
	sql := getPartitionTableCreateSQL(stmt, partition.Partition{PartitionTableName: "test_p1"})
	child := getCreateTableStatement(t, sql)
	defer child.Free()
	require.Nil(t, child.PartitionOption)
	require.NotNil(t, child.ClusterByOption)
	require.Len(t, child.ClusterByOption.ColumnList, 2)
	require.Equal(t, "a", child.ClusterByOption.ColumnList[0].ColName())
	require.Equal(t, "b", child.ClusterByOption.ColumnList[1].ColName())
	require.NotNil(t, stmt.PartitionOption)
	require.Equal(t, tree.Identifier("t"), stmt.Table.ObjectName)
}

func TestHashPartitionGrowthDropError(t *testing.T) {
	runTestPartitionServiceTest(
		func(ctx context.Context, txnOp client.TxnOperator, service *Service, store PartitionStorage) {
			def := newTestTablePartitionDefine(1, []string{"a"}, []types.T{types.T_int8}, 2, partition.PartitionMethod_Hash)
			store.(*memStorage).addUncommittedTable(def)
			stmt := newTestHashOption(t, "a", 2)
			require.NoError(t, service.Create(ctx, 1, stmt, txnOp))
			require.NoError(t, txnOp.Commit(ctx))
			err := service.DropPartitions(ctx, 1, []string{"p0"}, nil)
			var mysqlErr *moerr.Error
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, uint16(1512), mysqlErr.MySQLCode())
			require.Equal(t, "HY000", mysqlErr.SqlState())
		},
	)
}
