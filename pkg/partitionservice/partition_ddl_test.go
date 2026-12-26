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
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestPartitionDDLTruncatePreflight(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	def := &plan.TableDef{TblId: 10, Name: "t", DbName: "db"}
	meta := partition.PartitionMetadata{TableID: 10, TableName: "t", DatabaseName: "db", Partitions: []partition.Partition{
		{Name: "p0", PartitionTableName: "child", PartitionID: 21},
		{Name: "p1", PartitionTableName: "other", PartitionID: 22},
	}}
	var statements []string
	st := &storage{exec: repartitionTestExecutor{run: func(sql string, opts executor.StatementOption) (executor.Result, error) {
		statements = append(statements, sql)
		return executor.Result{}, nil
	}}}
	for _, names := range [][]string{{"p0", "bad"}, {"p0", "p0"}} {
		require.Error(t, st.TruncatePartitions(ctx, def, meta, names, nil))
		require.Empty(t, statements, "all names must resolve before the first truncate")
	}
	// The simulated catalog returns no replacement ID. Do not publish ID 0
	// or proceed to the next child after an incomplete physical replacement.
	require.Error(t, st.TruncatePartitions(ctx, def, meta, []string{"P0", "p1"}, nil))
	require.Len(t, statements, 2)
	require.Contains(t, statements[0], "child")
	require.True(t, strings.HasPrefix(statements[1], "select rel_id"))
}
