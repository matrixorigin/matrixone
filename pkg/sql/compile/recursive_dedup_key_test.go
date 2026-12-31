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

package compile

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergecte"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// runKeyedPaths plans and runs sql after setting the dedup keys of its CTE
// paths, as a lowering that generates the CTE does. It returns the rows.
func runKeyedPaths(t *testing.T, sql string, keys []int32) ([]string, error) {
	t.Helper()
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		switch name {
		case "cte_max_recursion_depth":
			// The rounds the longest shortest path, 4 hops, needs after the
			// anchor. A search that went on past the last new key would fail.
			return int64(3), nil
		case "sql_mode":
			return "STRICT_TRANS_TABLES", nil
		}
		return nil, nil
	})
	compilerCtx := plan2.NewEmptyCompilerContext(testutil.NewPlanProcess(t))
	compilerCtx.SetContext(ctx)
	stmts, err := mysql.Parse(ctx, sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	for _, cte := range stmts[0].(*tree.Select).With.CTEs {
		if cte.Name.Alias == "paths" {
			cte.DedupKeys = keys
		}
	}
	query, err := plan2.NewBaseOptimizer(compilerCtx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)

	proc.Base.TxnClient, proc.Base.TxnOperator = newTestTxnClientAndOpWithIsolation(gomock.NewController(t), txn.TxnIsolation_RC)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	rows := make([]string, 0)
	c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, stmts[0], false, nil, time.Now())
	defer c.Release()
	require.NoError(t, c.Compile(ctx, &plan.Plan{Plan: &plan.Plan_Query{Query: query}}, func(bat *batch.Batch, _ *perfcounter.CounterSet) error {
		if bat == nil {
			return nil
		}
		for row := range bat.RowCount() {
			values := make([]int64, len(bat.Vecs))
			for col, vec := range bat.Vecs {
				values[col] = vector.GetFixedAtWithTypeCheck[int64](vec, row)
			}
			rows = append(rows, fmt.Sprint(values))
		}
		return nil
	}))
	_, err = c.Run(0)
	return rows, err
}

// The shortest distances over cyclic graphs, worked out by hand. The key
// columns are not the leading ones, and paths differ in hops forever on a
// cycle, so comparing whole rows would not end.
func TestRecursiveDedupKeyFindsShortestPaths(t *testing.T) {
	const (
		// 1->2->3->1, 3->4->5->3, 1->4 and the loop 6->6.
		directed = `with recursive e(src, dst) as (
			select 1, 2 union all select 2, 3 union all select 3, 1 union all select 3, 4 union all
			select 4, 5 union all select 5, 3 union all select 1, 4 union all select 6, 6
		), paths(hops, dst, src) as (
			select 1, e.dst, e.src from e
			union
			select p.hops + 1, e.dst, p.src from paths p join e on e.src = p.dst
		) `
		// 1->2->3<-4 walked in both directions, with a member for each.
		undirected = `with recursive e(src, dst) as (
			select 1, 2 union all select 2, 3 union all select 4, 3
		), paths(hops, dst, src) as (
			select 1, b.dst, b.src from (select src, dst from e union all select dst, src from e) b
			union
			select p.hops + 1, e.dst, p.src from paths p join e on e.src = p.dst
			union
			select p.hops + 1, e.src, p.src from paths p join e on e.dst = p.dst
		) `
	)
	directedRows := []string{
		"[1 1 3]", "[1 2 1]", "[1 3 2]", "[1 4 1]", "[1 5 2]",
		"[2 1 2]", "[2 2 3]", "[2 3 1]", "[2 4 2]", "[2 5 3]",
		"[3 1 1]", "[3 2 2]", "[3 3 3]", "[3 4 1]", "[3 5 2]",
		"[4 1 3]", "[4 2 4]", "[4 3 2]", "[4 4 3]", "[4 5 1]",
		"[5 1 2]", "[5 2 3]", "[5 3 1]", "[5 4 2]", "[5 5 3]",
		"[6 6 1]",
	}
	for _, tc := range []struct {
		name, sql string
		want      []string
	}{
		{"all pairs", directed + "select src, dst, hops from paths order by src, dst", directedRows},
		{"filter outside the key", directed + "select src, dst from paths where hops = 4", []string{"[4 2]"}},
		{"key columns unread", directed + "select cast(sum(hops) as signed) from paths", []string{"[54]"}},
		{"only the row count", directed + "select count(*) from paths", []string{"[26]"}},
		{"two members", undirected + "select src, dst, hops from paths order by src, dst", []string{
			"[1 1 2]", "[1 2 1]", "[1 3 2]", "[1 4 3]",
			"[2 1 1]", "[2 2 2]", "[2 3 1]", "[2 4 2]",
			"[3 1 2]", "[3 2 1]", "[3 3 2]", "[3 4 1]",
			"[4 1 3]", "[4 2 2]", "[4 3 1]", "[4 4 2]",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := runKeyedPaths(t, tc.sql, []int32{2, 1})
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	_, err := runKeyedPaths(t, directed+"select count(*) from paths", nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCheckRecursiveLevel), "without the key: %v", err)
}

func TestDupMergeCTEKeepsDedup(t *testing.T) {
	op := mergecte.NewArgument().WithNodeCnt(2).WithDistinct(true).WithDedupKeys([]int32{1, 0}).WithWorkers(3)
	defer op.Release()
	dup := dupOperator(op, 0, 1).(*mergecte.MergeCTE)
	defer dup.Release()
	require.Equal(t, 2, dup.NodeCnt)
	require.True(t, dup.Distinct)
	require.Equal(t, []int32{1, 0}, dup.DedupKeys)
	require.Equal(t, 3, dup.Workers)

	sql := mergecte.NewArgument().WithNodeCnt(1).WithDistinct(true)
	defer sql.Release()
	sql.FirstVisitKeys, sql.FirstVisitBound = []int32{0}, 8
	copySQL := dupOperator(sql, 0, 1).(*mergecte.MergeCTE)
	defer copySQL.Release()
	require.Empty(t, copySQL.DedupKeys)
	require.Equal(t, sql.FirstVisitKeys, copySQL.FirstVisitKeys)
	require.Equal(t, sql.FirstVisitBound, copySQL.FirstVisitBound)
}
