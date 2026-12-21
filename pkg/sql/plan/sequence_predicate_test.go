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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func sequenceExprForTest(fid int32) *plan.Expr {
	return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0)},
	}}}
}

func TestContainsSequenceFunctionUsesBoundFunctionID(t *testing.T) {
	require.True(t, ContainsSequenceFunction(sequenceExprForTest(function.NEXTVAL)))
	require.True(t, ContainsSequenceFunction(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.LASTVAL, 0)},
		Args: []*plan.Expr{{Expr: &plan.Expr_List{List: &plan.ExprList{
			List: []*plan.Expr{sequenceExprForTest(function.CURRVAL)},
		}}}},
	}}}))
	require.False(t, ContainsSequenceFunction(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "nextval"},
	}}}))
	require.False(t, ContainsSequenceFunction(sequenceExprForTest(function.ABS)))
}

func TestQueryContainsSequenceFunctionVisitsSupplementalExpressions(t *testing.T) {
	qry := &plan.Query{
		Steps: []int32{0},
		Nodes: []*plan.Node{{
			NodeType: plan.Node_TABLE_SCAN,
			IndexReaderParam: &plan.IndexReaderParam{
				Limit: sequenceExprForTest(function.NEXTVAL),
			},
		}},
	}
	require.True(t, QueryContainsSequenceFunction(qry))

	qry.Nodes[0].IndexReaderParam.Limit = &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.ABS, 0)},
	}}}
	require.False(t, QueryContainsSequenceFunction(qry))
}

func TestQueryContainsSequenceFunctionIgnoresUnexecutedTableDefaults(t *testing.T) {
	defaultExpr := sequenceExprForTest(function.NEXTVAL)
	qry := &plan.Query{
		Steps: []int32{0},
		Nodes: []*plan.Node{{
			NodeType: plan.Node_TABLE_SCAN,
			TableDef: &plan.TableDef{Cols: []*plan.ColDef{{
				Name:    "id",
				Default: &plan.Default{Expr: defaultExpr},
			}}},
		}},
	}
	require.False(t, QueryContainsSequenceFunction(qry))

	// INSERT planning materializes an evaluated default into the projection;
	// that executable expression must still force the sequence placement rule.
	qry.Nodes[0].ProjectList = []*plan.Expr{defaultExpr}
	require.True(t, QueryContainsSequenceFunction(qry))
}

func TestSequencePublicationPoints(t *testing.T) {
	writer := sequenceExprForTest(function.NEXTVAL)
	reader := sequenceExprForTest(function.LASTVAL)
	q := &plan.Query{Steps: []int32{0}, Nodes: []*plan.Node{
		{NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{writer, reader}},
		{NodeType: plan.Node_FILTER, Children: []int32{0}, FilterList: []*plan.Expr{reader}},
	}}
	require.Empty(t, SequencePublicationPoints(q, strings.ToLower))
	q.Steps = []int32{1}
	require.Equal(t, map[int32]bool{0: true}, SequencePublicationPoints(q, strings.ToLower))
	q.Nodes[0].ProjectList = []*plan.Expr{reader}
	require.Empty(t, SequencePublicationPoints(q, strings.ToLower))
	q.Nodes[0].ProjectList = []*plan.Expr{sequenceExprForTest(function.SETVAL)}
	q.Nodes = append(q.Nodes, &plan.Node{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}})
	q.Nodes[1].Children = []int32{2}
	q.Steps = []int32{0, 1}
	require.Equal(t, map[int32]bool{2: true}, SequencePublicationPoints(q, strings.ToLower))
}

func TestSequencePublicationUsesReaderInput(t *testing.T) {
	named := func(id int32, name string) *plan.Expr {
		expr := sequenceExprForTest(id)
		expr.GetF().Args = []*plan.Expr{makePlan2StringConstExprWithType(name)}
		return expr
	}
	q := &plan.Query{Steps: []int32{3}, Nodes: []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, FilterList: []*plan.Expr{named(function.NEXTVAL, "seq")}},
		{NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{named(function.SETVAL, "second")}},
		{NodeType: plan.Node_UNION_ALL, Children: []int32{0, 1}},
		{NodeType: plan.Node_AGG, Children: []int32{2}},
	}}
	for _, tc := range []struct {
		reader  *plan.Expr
		publish bool
	}{
		{named(function.CURRVAL, "other"), false},
		{named(function.CURRVAL, "SEQ"), true},
		{named(function.CURRVAL, "second"), true},
		{sequenceExprForTest(function.LASTVAL), true},
		{sequenceExprForTest(function.CURRVAL), false},
	} {
		q.Nodes[3].AggList = []*plan.Expr{tc.reader}
		points := SequencePublicationPoints(q, strings.ToLower)
		if tc.publish {
			require.Equal(t, map[int32]bool{2: true}, points)
		} else {
			require.Empty(t, points)
		}
	}
	q.Nodes[3].AggList = []*plan.Expr{named(function.CURRVAL, "SEQ")}
	require.Empty(t, SequencePublicationPoints(q, func(s string) string { return s }))
	q.Nodes[0].FilterList[0].GetF().Args = []*plan.Expr{GetColExpr(plan.Type{}, 1, 0)}
	require.Empty(t, SequencePublicationPoints(q, strings.ToLower))
	q.Nodes[3].AggList = []*plan.Expr{sequenceExprForTest(function.LASTVAL)}
	require.Equal(t, map[int32]bool{2: true}, SequencePublicationPoints(q, strings.ToLower))
}

func TestSequencePublicationAfterBranchLocalReaders(t *testing.T) {
	reader := sequenceExprForTest(function.LASTVAL)
	writer := sequenceExprForTest(function.NEXTVAL)
	q := &plan.Query{Steps: []int32{5}, Nodes: []*plan.Node{
		{NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{writer}},
		{NodeType: plan.Node_FILTER, Children: []int32{0}, FilterList: []*plan.Expr{reader}},
		{NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{writer}},
		{NodeType: plan.Node_FILTER, Children: []int32{2}, FilterList: []*plan.Expr{reader}},
		{NodeType: plan.Node_UNION_ALL, Children: []int32{1, 3}},
		{NodeType: plan.Node_AGG, Children: []int32{4}, AggList: []*plan.Expr{reader}},
	}}
	require.Equal(t, map[int32]bool{0: true, 2: true, 4: true}, SequencePublicationPoints(q, strings.ToLower))
}

func TestSequenceFilterDependencies(t *testing.T) {
	write := sequenceExprForTest(function.NEXTVAL)
	write.GetF().Args = []*plan.Expr{makePlan2StringConstExprWithType("sq")}
	builder := &QueryBuilder{compCtx: NewMockCompilerContext(true, newPlanTestProcess(t)), qry: &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{write}},
	}}}
	read := sequenceExprForTest(function.CURRVAL)
	read.GetF().Args = []*plan.Expr{makePlan2StringConstExprWithType("other")}
	filters := []*plan.Expr{makePlan2BoolConstExprWithType(false), read}
	require.False(t, builder.filtersObserveSequence(0, filters))
	read.GetF().Args[0] = makePlan2StringConstExprWithType("SQ")
	require.True(t, builder.filtersObserveSequence(0, filters))
	require.True(t, replaceColRefsIntroducesVolatile(GetColExpr(plan.Type{}, 7, 0), -1, []*plan.Expr{write}))
}
