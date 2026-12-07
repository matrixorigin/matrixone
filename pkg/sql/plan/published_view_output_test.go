// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPublishedViewOutputCanonicalColumnName(t *testing.T) {
	compCtx := NewMockOptimizer(false).CurrentContext()
	builder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, true)
	viewCtx := NewBindContext(builder, nil)
	stmt, err := mysql.ParseOne(builder.GetContext(), "select n_nationkey as `İ` from nation where n_regionkey = 1", 1)
	require.NoError(t, err)
	defer stmt.Free()
	definition, err := builder.bindSelect(stmt.(*tree.Select), viewCtx, false)
	require.NoError(t, err)
	require.Equal(t, []string{"İ"}, viewCtx.headings)

	columns := []*ColDef{{Name: "other", Typ: viewCtx.projects[0].Typ}}
	_, err = builder.finishPublishedViewOutput(definition, viewCtx, columns)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewWrongList), "%v", err)
	require.Empty(t, builder.qry.Steps)

	// CREATE VIEW persists U+0130 as i, but the binding keeps the alias.
	columns[0].Name = "i"
	outside, err := builder.finishPublishedViewOutput(definition, viewCtx, columns)
	require.NoError(t, err)
	require.Len(t, builder.qry.Steps, 1)
	require.Equal(t, viewCtx.headings, builder.ctxByNode[outside].headings)
}

func TestPublishedViewOutputBoundary(t *testing.T) {
	for _, caller := range []string{"second column", "count rows"} {
		t.Run(caller, func(t *testing.T) {
			compCtx := NewMockOptimizer(false).CurrentContext()
			builder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, true)
			viewCtx := NewBindContext(builder, nil)
			viewCtx.cteName = "v"
			stmt, err := mysql.ParseOne(builder.GetContext(), "select n_nationkey as k, n_name as name from nation where n_regionkey = 1", 1)
			require.NoError(t, err)
			defer stmt.Free()
			definition, err := builder.bindSelect(stmt.(*tree.Select), viewCtx, false)
			require.NoError(t, err)
			visible := []*ColDef{{Name: "k", Typ: viewCtx.projects[0].Typ}, {Name: "name", Typ: viewCtx.projects[1].Typ}}
			if caller == "second column" {
				_, err = builder.finishPublishedViewOutput(definition, viewCtx, visible[:1])
				require.Error(t, err)
				_, err = builder.finishPublishedViewOutput(definition, viewCtx, []*ColDef{visible[1], visible[0]})
				require.Error(t, err)
				require.Empty(t, builder.qry.Steps, "an invalid layout cannot publish a producer")
			}
			outside, err := builder.finishPublishedViewOutput(definition, viewCtx, visible)
			require.NoError(t, err)
			callerCtx := NewBindContext(builder, nil)
			require.NoError(t, builder.addBinding(outside, tree.AliasClause{}, callerCtx))
			require.Equal(t, []string{"k", "name"}, callerCtx.bindingByTable["v"].cols)

			consumer := builder.qry.Nodes[outside].Children[0]
			outTag := builder.qry.Nodes[outside].BindingTags[0]
			name := publishedViewSlot(outTag, 1, visible[1].Typ)
			var result int32
			if caller == "second column" {
				cond, bindErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{DeepCopyExpr(name)})
				require.NoError(t, bindErr)
				filter := builder.appendNode(&Node{NodeType: planpb.Node_FILTER, Children: []int32{outside}, FilterList: []*Expr{cond}}, callerCtx)
				result = builder.appendNode(&Node{NodeType: planpb.Node_PROJECT, Children: []int32{filter}, ProjectList: []*Expr{name}, BindingTags: []int32{builder.genNewBindTag()}}, callerCtx)
			} else {
				count, bindErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "starcount", []*Expr{makePlan2Int64ConstExprWithType(1)})
				require.NoError(t, bindErr)
				tag := builder.genNewBindTag()
				result = builder.appendNode(&Node{NodeType: planpb.Node_AGG, Children: []int32{outside}, AggList: []*Expr{count}, BindingTags: []int32{builder.genNewBindTag(), tag}, ProjectList: []*Expr{publishedViewSlot(tag, 0, count.Typ)}}, callerCtx)
			}
			builder.qry.Steps = append(builder.qry.Steps, result)
			query, err := builder.createQuery()
			require.NoError(t, err)
			require.Len(t, query.Steps, 2)
			source := query.Nodes[query.Steps[0]]
			require.Equal(t, planpb.Node_SINK, source.NodeType)
			require.Equal(t, []int32{0}, query.Nodes[consumer].SourceStep)
			require.Empty(t, query.Nodes[consumer].Children)
			require.Len(t, source.Children, 1)
			require.Len(t, query.Nodes[source.Children[0]].ProjectList, 2)
			if caller == "second column" {
				require.Len(t, query.Nodes[consumer].ProjectList, 1)
				require.Equal(t, int32(1), query.Nodes[consumer].ProjectList[0].GetCol().ColPos)
			} else {
				require.NotEmpty(t, query.Nodes[consumer].ProjectList, "the consumer must still count input rows")
			}
			require.Equal(t, 1, countReachableNodeType(query, planpb.Node_TABLE_SCAN))
			for id := range cteReachablePlanNodes(query) {
				node := query.Nodes[id]
				if node.NodeType == planpb.Node_TABLE_SCAN {
					require.Len(t, node.FilterList, 1, "outer name predicate must not reach the source scan")
					require.Equal(t, "=", node.FilterList[0].GetF().GetFunc().GetObjName())
					require.Empty(t, node.RuntimeFilterProbeList)
				}
			}
		})
	}
}
