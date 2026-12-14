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

package dependent

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func TestExistenceProjectionOrderedPage(t *testing.T) {
	for _, order := range []struct {
		name string
		flag plan.OrderBySpec_OrderByFlag
	}{
		{"asc", plan.OrderBySpec_ASC},
		{"desc", plan.OrderBySpec_DESC},
	} {
		for _, tc := range []struct {
			name                                             string
			observer                                         plan.Node_NodeType
			pageOnSort, separatePage, filterOnSort, keepSort bool
		}{
			{name: "filter after page", observer: plan.Node_FILTER, pageOnSort: true, keepSort: true},
			{name: "having after page", observer: plan.Node_AGG, pageOnSort: true, keepSort: true},
			{name: "separate page above sort", observer: plan.Node_FILTER, separatePage: true, keepSort: true},
			{name: "unpaged sort below filter", observer: plan.Node_FILTER},
			{name: "terminal page with own filter", observer: plan.Node_PROJECT, pageOnSort: true, filterOnSort: true},
		} {
			t.Run(tc.name+"/"+order.name, func(t *testing.T) {
				boolType := plan.Type{Id: int32(types.T_bool)}
				keyType := plan.Type{Id: int32(types.T_int32)}
				col := plan2.GetColExpr(boolType, 0, 0)
				key := plan2.GetColExpr(keyType, 0, 1)
				input := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: []*plan.Expr{col, key}}
				spec := &plan.OrderBySpec{Expr: key, Flag: order.flag}
				sort := &plan.Node{NodeType: plan.Node_SORT, Children: []int32{1}, OrderBy: []*plan.OrderBySpec{spec},
					ProjectList: []*plan.Expr{col}}
				nodes := []*plan.Node{{NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{col, key}}, input, sort}
				one := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 1}}}}
				if tc.filterOnSort {
					sort.FilterList = []*plan.Expr{col}
				}
				if tc.pageOnSort {
					sort.Limit = one
				}
				if tc.separatePage {
					nodes = append(nodes, &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{2},
						ProjectList: []*plan.Expr{col}, Offset: one})
				}
				observer := &plan.Node{NodeType: tc.observer, Children: []int32{int32(len(nodes) - 1)}}
				switch tc.observer {
				case plan.Node_FILTER:
					observer.FilterList = []*plan.Expr{col}
				case plan.Node_AGG:
					observer.GroupBy = []*plan.Expr{col}
					observer.FilterList = []*plan.Expr{plan2.GetColExpr(boolType, -1, 0)}
				case plan.Node_PROJECT:
					observer.ProjectList = []*plan.Expr{col}
				}
				nodes = append(nodes, observer)
				specialized := existenceProjectionNodes(&plan.Query{Nodes: nodes}, int32(len(nodes)-1))
				if tc.keepSort {
					require.Equal(t, plan.Node_SORT, specialized[2].NodeType)
					require.Equal(t, []*plan.OrderBySpec{spec}, specialized[2].OrderBy)
					require.Equal(t, key, specialized[1].ProjectList[1])
				} else {
					require.Equal(t, plan.Node_FILTER, specialized[2].NodeType)
					require.Empty(t, specialized[2].OrderBy)
					require.True(t, specialized[1].ProjectList[1].GetLit().GetIsnull())
				}
				require.Equal(t, sort.Limit, specialized[2].Limit)
				require.Equal(t, sort.FilterList, specialized[2].FilterList)
				require.Equal(t, []*plan.OrderBySpec{spec}, sort.OrderBy)
				require.Equal(t, key, input.ProjectList[1])
			})
		}
	}
}

func TestExistenceProjectionSharedOrderedInput(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int32)}
	key := plan2.GetColExpr(typ, 0, 0)
	page := &plan.Node{
		NodeType: plan.Node_SORT, Children: []int32{1},
		ProjectList: []*plan.Expr{key},
		Limit:       &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 1}}}},
		OrderBy:     []*plan.OrderBySpec{{Expr: key, Flag: plan.OrderBySpec_DESC}},
	}
	q := &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{key}},
		{NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: []*plan.Expr{key}},
		page,
		{NodeType: plan.Node_JOIN, Children: []int32{2, 0}, ProjectList: []*plan.Expr{key}},
		{NodeType: plan.Node_UNION_ALL, ProjectList: []*plan.Expr{key}},
	}}
	for _, children := range [][]int32{{2, 3}, {3, 2}} {
		q.Nodes[4].Children = children
		specialized := existenceProjectionNodes(q, 4)
		require.NotContains(t, specialized, int32(2), "join must read the original page")
		require.NotContains(t, specialized, int32(1), "join must read the original sort key")
	}
}
