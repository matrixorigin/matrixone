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
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func bindUpdateForKeyOrderTest(t *testing.T, sql string) *planpb.Query {
	mock := NewMockOptimizer(true)
	stmt, err := parsers.ParseOne(mock.CurrentContext().GetContext(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	builder := NewQueryBuilder(planpb.Query_UPDATE, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)
	_, err = builder.bindUpdate(stmt.(*tree.Update), bindCtx)
	require.NoError(t, err, sql)
	return builder.qry
}

// updateKeyOrderWindow returns the row_number window that numbers UPDATE rows.
func updateKeyOrderWindow(query *planpb.Query) *planpb.Node {
	for _, node := range query.Nodes {
		if node.NodeType != planpb.Node_WINDOW || len(node.WinSpecList) != 1 {
			continue
		}
		if w := node.WinSpecList[0].GetW(); w != nil && w.Name == "row_number" && len(w.PartitionBy) == 0 {
			return node
		}
	}
	return nil
}

// countUpdateKeyOrderAsserts counts the ordered ownership assertions, which
// test isnull(owner ordinal) and report a duplicate entry.
func countUpdateKeyOrderAsserts(query *planpb.Query) int {
	count := 0
	for _, node := range query.Nodes {
		for _, filter := range node.FilterList {
			fn := filter.GetF()
			if fn == nil || fn.Func.ObjName != "assert" || len(fn.Args) != 4 {
				continue
			}
			if first := fn.Args[0].GetF(); first != nil && first.Func.ObjName == "isnull" {
				count++
			}
		}
	}
	return count
}

func TestBindUpdateOrdersKeyClaims(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		asserts int
		// orderKeys is the number of window ORDER BY keys, including the
		// old primary-key tie breaker.
		orderKeys int
	}{
		{name: "primary key without order", sql: "UPDATE nation SET n_nationkey = n_nationkey + 1", asserts: 1, orderKeys: 1},
		{name: "primary key ascending", sql: "UPDATE nation SET n_nationkey = n_nationkey + 1 ORDER BY n_nationkey", asserts: 1, orderKeys: 2},
		{name: "primary key descending limit", sql: "UPDATE nation SET n_nationkey = n_nationkey + 1 ORDER BY n_nationkey DESC LIMIT 2", asserts: 1, orderKeys: 2},
		{name: "primary key limit without order", sql: "UPDATE nation SET n_nationkey = 3 - n_nationkey LIMIT 2", asserts: 1, orderKeys: 1},
		{name: "unique key", sql: "UPDATE dept SET dname = concat(dname, 'x') ORDER BY deptno", asserts: 1, orderKeys: 2},
		{name: "hidden sort expression", sql: "UPDATE dept SET dname = concat(dname, 'x') ORDER BY deptno * 2", asserts: 1, orderKeys: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			query := bindUpdateForKeyOrderTest(t, test.sql)
			window := updateKeyOrderWindow(query)
			require.NotNil(t, window)
			require.Len(t, window.WinSpecList[0].GetW().OrderBy, test.orderKeys)
			require.Equal(t, test.asserts, countUpdateKeyOrderAsserts(query))
			// The selected rows are fixed below the window.
			require.Nil(t, window.Limit)
			for _, node := range query.Nodes {
				if node.NodeType == planpb.Node_PROJECT && len(node.Children) == 1 && node.Children[0] == window.NodeId {
					require.Nil(t, node.Limit)
				}
			}
		})
	}
}

func TestBindUpdateSkipsKeyOrderWhenUnneeded(t *testing.T) {
	for _, sql := range []string{
		"UPDATE nation SET n_name = 'x'",
		"UPDATE nation SET n_nationkey = n_nationkey WHERE n_nationkey = 1",
		"UPDATE IGNORE nation SET n_nationkey = n_nationkey + 1",
	} {
		t.Run(sql, func(t *testing.T) {
			query := bindUpdateForKeyOrderTest(t, sql)
			require.Nil(t, updateKeyOrderWindow(query))
			require.Zero(t, countUpdateKeyOrderAsserts(query))
		})
	}
}

func TestBindUpdateSingleRowKeepsSelection(t *testing.T) {
	for _, suffix := range []string{"LIMIT 1", "ORDER BY n_nationkey DESC LIMIT 1", "LIMIT 0"} {
		t.Run(suffix, func(t *testing.T) {
			query := bindUpdateForKeyOrderTest(t, "UPDATE nation SET n_nationkey = n_nationkey + 1 "+suffix)
			require.Nil(t, updateKeyOrderWindow(query))
			require.Zero(t, countUpdateKeyOrderAsserts(query))
			for _, n := range query.Nodes {
				if n.NodeType == planpb.Node_SORT && n.Limit != nil {
					require.NotEmpty(t, n.OrderBy)
					return
				}
			}
			t.Fatal("lost the ordered row selection")
		})
	}
}

func TestBindUpdateKeyOrderKeepsLimitBelowWindow(t *testing.T) {
	query := bindUpdateForKeyOrderTest(t, "UPDATE nation SET n_nationkey = 3 - n_nationkey LIMIT 2")
	window := updateKeyOrderWindow(query)
	require.NotNil(t, window)
	child := query.Nodes[window.Children[0]]
	require.Equal(t, planpb.Node_SORT, child.NodeType)
	// LIMIT without ORDER BY takes the first rows in OLD primary-key order.
	require.Len(t, child.OrderBy, 1)
	require.NotNil(t, child.Limit)
}
