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

package plan

import (
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR9FullGroupBy(t *testing.T) {
	setup := func(t *testing.T, columns string, count int) *MockOptimizer {
		t.Helper()
		mock := newOnlyFullGroupByTestOptimizer(t, "ONLY_FULL_GROUP_BY")
		proc := mock.ctxt.GetProcess()
		t.Cleanup(proc.Free)
		proc.Base.PartitionService = &partitionMetadataTestService{meta: partition.PartitionMetadata{
			TableID:     31320,
			TableName:   "g",
			Method:      partition.PartitionMethod_Hash,
			Description: "hash(k)",
			Columns:     []string{"k"},
			Partitions:  []partition.Partition{{Name: "p0"}, {Name: "p1"}}[:count],
		}}
		ddl := "create table g (" + columns + ") partition by hash(k) partitions " + strconv.Itoa(count)
		table := registerCreateTableWithIndexesForTest(t, mock, ddl, 31320).TableDef
		table.Createsql = ddl
		return mock
	}

	const selected = "select k, payload, count(*) from g partition(p0) group by k"
	t.Run("unique index added after creation", func(t *testing.T) {
		mock := setup(t, "k int not null, payload int", 1)
		_, err := runOneStmt(mock, t, selected)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUngroupedColumn), "got %v", err)

		alter, err := runOneStmt(mock, t, "create unique index uk on g(k)")
		require.NoError(t, err)
		actions := alter.GetDdl().GetAlterTable().GetActions()
		require.Len(t, actions, 1)
		// Publish the planner's ADD INDEX constraint in the mock catalog.
		added := actions[0].GetAddIndex().GetIndexInfo().GetTableDef().GetIndexes()
		require.Len(t, added, 1)
		table := mock.ctxt.tables["g"]
		table.Indexes = append(table.Indexes, added...)
		_, err = runOneStmt(mock, t, "select k, payload, count(*) from g group by k")
		require.NoError(t, err)
		_, err = runOneStmt(mock, t, selected)
		require.NoError(t, err)
	})

	t.Run("derived relation over multiple partitions", func(t *testing.T) {
		mock := setup(t, "k int not null, payload int, unique key uk(k) invisible", 2)
		_, err := runOneStmt(mock, t, "select k, payload, count(*) from "+
			"(select k, payload from g partition(p0,p1)) d group by k")
		require.NoError(t, err)
	})

	t.Run("primary key", func(t *testing.T) {
		mock := setup(t, "k int primary key, payload int", 1)
		_, err := runOneStmt(mock, t, selected)
		require.NoError(t, err)
	})

	t.Run("nullable unique key", func(t *testing.T) {
		mock := setup(t, "k int, payload int, unique key uk(k)", 1)
		_, err := runOneStmt(mock, t, selected)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUngroupedColumn), "got %v", err)
		_, err = runOneStmt(mock, t, "select k, payload, count(*) from g partition(p0) where k is not null group by k")
		require.NoError(t, err)
	})

	t.Run("combined covering index cannot replace selected scan", func(t *testing.T) {
		mock := setup(t, "k int not null, payload int, key ix(k)", 2)
		_, err := runOneStmt(mock, t, selected)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrUngroupedColumn), "got %v", err)
		all, err := runOneStmt(mock, t, "select k from g force index(ix) order by k")
		require.NoError(t, err)
		require.Contains(t, reachableIndexScanNames(all.GetQuery()), "ix")
		p, err := runOneStmt(mock, t, "select k from g partition(p0) force index(ix) order by k")
		require.NoError(t, err)
		require.Empty(t, reachableIndexScanNames(p.GetQuery()))
		var scans []*plan.Node
		for _, n := range reachableIndexOrderNodes(p) {
			if n.NodeType == plan.Node_TABLE_SCAN {
				scans = append(scans, n)
			}
		}
		require.Len(t, scans, 1)
		require.Equal(t, "g", scans[0].TableDef.Name)
		require.Equal(t, []string{"p0"}, scans[0].PartitionNames)
		require.True(t, scans[0].NotCacheable)
	})
}
