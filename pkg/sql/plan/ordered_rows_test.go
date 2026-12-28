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

package plan

import (
	"fmt"
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestOrderedRowSelection(t *testing.T) {
	for _, tc := range []struct {
		name string
		flag planpb.OrderBySpec_OrderByFlag
	}{
		{"top_n", planpb.OrderBySpec_DESC},
		{"bottom_n", planpb.OrderBySpec_ASC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := fmt.Sprintf("select %s(n_regionkey, n_nationkey, n_name, 2 rows) from nation", tc.name)
			p := mustPlanSQL(t, sql)
			require.Equal(t, []string{"n_regionkey", "n_nationkey", "n_name"}, p.GetQuery().Headings)
			cols := GetResultColumnsFromPlan(p)
			require.Len(t, cols, 3)
			require.NotEqual(t, cols[0].Typ.Id, cols[2].Typ.Id)
			q := p.GetQuery()
			var sort *planpb.Node
			for _, n := range q.Nodes {
				require.NotEqual(t, planpb.Node_SAMPLE, n.NodeType)
				if n.NodeType == planpb.Node_SORT {
					sort = n
				}
			}
			require.NotNil(t, sort)
			require.Equal(t, uint64(2), sort.Limit.GetLit().GetU64Val())
			require.Len(t, sort.OrderBy, 3)
			for _, key := range sort.OrderBy {
				require.Equal(t, tc.flag, key.Flag)
				require.NotNil(t, key.Expr.GetCol())
			}

			grouped := fmt.Sprintf("select n_regionkey, %s(n_nationkey, n_name, 2 rows) from nation group by n_regionkey", tc.name)
			q = mustPlanSQL(t, grouped).GetQuery()
			require.Equal(t, []string{"n_regionkey", "n_nationkey", "n_name"}, q.Headings)
			win := findFilteredWindow(q)
			require.NotNil(t, win)
			spec := win.WinSpecList[0].GetW()
			require.Equal(t, "row_number", spec.Name)
			require.Len(t, spec.PartitionBy, 1)
			require.Len(t, spec.OrderBy, 2)
			for _, key := range spec.OrderBy {
				require.Equal(t, tc.flag, key.Flag)
			}
			partition := findBoundedPartition(q)
			require.NotNil(t, partition)
			require.Equal(t, uint64(2), partition.Limit.GetLit().GetU64Val())
		})
	}
	for _, sql := range []string{
		"select n_regionkey, top_n(n_name,n_name,n_nationkey+1,1 rows) from nation group by n_regionkey",
		"select bottom_n(n_nationkey,n_nationkey,n_nationkey+1,1 rows) from nation",
		"select n_name from (select top_n(*,1 rows) from nation) s",
		"select top_n(n_name,1 rows) as x from nation order by x limit 1",
	} {
		mustPlanSQL(t, sql)
	}
}

func TestOrderedRowsRejectGroupingSets(t *testing.T) {
	for _, group := range []string{"n_regionkey with rollup", "cube(n_regionkey)", "grouping sets ((n_regionkey),(n_name))"} {
		sql := "select top_n(n_nationkey,1 rows) from nation group by " + group
		_, err := buildSingleStmt(newTestOptimizer(t), t, sql)
		require.ErrorContains(t, err, "ordered row selection with grouping sets")
	}
}

func TestOrderedRowsGroupedSet(t *testing.T) {
	mock := newTestOptimizer(t)
	registerDefaultFuncTestTable(t, mock, "create table native_keys (id int primary key, k set('','z','a'), p int)")
	for _, key := range []string{"k", "cast(k as char)"} {
		mustPlan(t, mock, "select p from (select top_n(k,p,1 rows) from native_keys group by id) d order by "+key+",p limit 1")
	}
}

func TestOrderedRowsDerivedMetadata(t *testing.T) {
	mock := newTestOptimizer(t)
	registerDefaultFuncTestTable(t, mock, "create table native_keys (id int primary key, k set('z','a'), p int)")
	for _, source := range []string{"native_keys", "(select k,p from native_keys) d"} {
		p := mustPlan(t, mock, "select top_n(k,p,1 rows) from "+source)
		require.Len(t, GetResultColumnsFromPlan(p), 2)
	}
}

func TestOrderedRowsNestedKeys(t *testing.T) {
	mock := newTestOptimizer(t)
	registerDefaultFuncTestTable(t, mock, "create table native_keys (id int primary key, k set('','z','a'), p int)")
	for _, sql := range []string{
		"select (select top_n(k,1 rows) from native_keys)",
		"select top_n(k,1 rows) from native_keys union all select k from native_keys",
		"select p from (select k,p from (select top_n(k,p,1 rows) from native_keys group by id order by p limit 2) w) d order by k limit 1",
		"select p from (select k,p from (select k,p from (select top_n(k,p,1 rows) from native_keys group by id order by p limit 2) w) f) d order by k limit 1",
		"select p from (select top_n(k,p,1 rows) from native_keys group by id order by p limit 2) d order by k",
	} {
		require.Len(t, GetResultColumnsFromPlan(mustPlan(t, mock, sql)), 1)
	}
}
