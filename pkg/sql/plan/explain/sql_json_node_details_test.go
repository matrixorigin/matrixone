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

package explain

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// sqlJSONDetailDoc decodes only the parts of EXPLAIN FORMAT=JSON whose
// contract these tests own: the query_block id and the MatrixOne graph.
type sqlJSONDetailDoc struct {
	QueryBlock struct {
		SelectID int `json:"select_id"`
	} `json:"query_block"`
	MatrixOne sqlJSONMatrixOne `json:"matrixone"`
}

// sqlJSONCountdownContext reports cancellation after a fixed number of Err
// calls, which pins a cancellation point inside BuildSQLJSONPlan without any
// timing dependency.
type sqlJSONCountdownContext struct {
	context.Context
	remaining int
}

func (c *sqlJSONCountdownContext) Err() error {
	if c.remaining <= 0 {
		return context.Canceled
	}
	c.remaining--
	return nil
}

func sqlJSONDetailQuery(nodes ...*plan.Node) *plan.Query {
	return &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: nodes}
}

func sqlJSONDetailDecode(t *testing.T, data []byte) sqlJSONDetailDoc {
	t.Helper()
	var doc sqlJSONDetailDoc
	require.NoError(t, json.Unmarshal(data, &doc))
	return doc
}

func sqlJSONDetailNodes(t *testing.T, query *plan.Query) map[string]sqlJSONNode {
	t.Helper()
	data, err := BuildSQLJSONPlan(context.Background(), query)
	require.NoError(t, err)
	doc := sqlJSONDetailDecode(t, data)
	byID := make(map[string]sqlJSONNode, len(doc.MatrixOne.Nodes))
	for _, node := range doc.MatrixOne.Nodes {
		byID[node.ID] = node
	}
	return byID
}

func sqlJSONDetailRequireInvalid(t *testing.T, data []byte, err error, message string) {
	t.Helper()
	require.Nil(t, data)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
	require.Contains(t, err.Error(), message)
}

// sqlJSONDetailBadExpr has no expression body; describeExpr panics on it and
// sqlJSONExpr must turn that panic into InvalidInput.
func sqlJSONDetailBadExpr() *plan.Expr { return &plan.Expr{} }

func sqlJSONDetailCol(name string) *plan.Expr {
	return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: name}}}
}

func sqlJSONDetailEqual(left, right *plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.EQUAL, 0), ObjName: "="},
			Args: []*plan.Expr{left, right},
		}},
	}
}

func TestBuildSQLJSONPlanEntryGuards(t *testing.T) {
	leaf := func() *plan.Query { return sqlJSONDetailQuery(&plan.Node{NodeId: 1, NodeType: plan.Node_PROJECT}) }

	t.Run("nil context falls back to background", func(t *testing.T) {
		var nilCtx context.Context
		data, err := BuildSQLJSONPlan(nilCtx, leaf())
		require.NoError(t, err)
		doc := sqlJSONDetailDecode(t, data)
		require.Equal(t, 1, doc.QueryBlock.SelectID)
		require.Equal(t, 1, doc.MatrixOne.SchemaVersion)
		require.Equal(t, "SELECT", doc.MatrixOne.StatementType)
		require.Equal(t, []sqlJSONStep{{Step: 0, Root: "1"}}, doc.MatrixOne.Steps)
	})
	t.Run("canceled context is reported before reading the plan", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		data, err := BuildSQLJSONPlan(ctx, nil)
		require.Nil(t, data)
		require.True(t, errors.Is(err, context.Canceled), "%v", err)
	})
	t.Run("nil query is rejected", func(t *testing.T) {
		data, err := BuildSQLJSONPlan(context.Background(), nil)
		sqlJSONDetailRequireInvalid(t, data, err, "query plan is nil")
	})
	t.Run("cancellation while visiting nodes", func(t *testing.T) {
		data, err := BuildSQLJSONPlan(&sqlJSONCountdownContext{Context: context.Background(), remaining: 1}, leaf())
		require.Nil(t, data)
		require.True(t, errors.Is(err, context.Canceled), "%v", err)
	})
	t.Run("cancellation after the graph is populated", func(t *testing.T) {
		data, err := BuildSQLJSONPlan(&sqlJSONCountdownContext{Context: context.Background(), remaining: 2}, leaf())
		require.Nil(t, data)
		require.True(t, errors.Is(err, context.Canceled), "%v", err)
	})
	t.Run("plan without steps encodes an empty graph", func(t *testing.T) {
		data, err := BuildSQLJSONPlan(context.Background(), &plan.Query{StmtType: plan.Query_INSERT})
		require.NoError(t, err)
		doc := sqlJSONDetailDecode(t, data)
		require.Equal(t, "INSERT", doc.MatrixOne.StatementType)
		require.Empty(t, doc.MatrixOne.Steps)
		require.Empty(t, doc.MatrixOne.Nodes)
		require.Contains(t, string(data), `"edges":[]`)
	})
}

func TestBuildSQLJSONPlanRejectsMalformedGraphs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		query   *plan.Query
		message string
	}{
		{
			name:    "negative step root",
			query:   &plan.Query{Steps: []int32{-1}, Nodes: []*plan.Node{{NodeId: 1}}},
			message: "plan step 0 references node -1",
		},
		{
			name:    "step root beyond the node list",
			query:   &plan.Query{Steps: []int32{0, 1}, Nodes: []*plan.Node{{NodeId: 1}}},
			message: "plan step 1 references node 1",
		},
		{
			name:    "step root is a nil node",
			query:   &plan.Query{Steps: []int32{0}, Nodes: []*plan.Node{nil}},
			message: "plan step 0 references node 0",
		},
		{
			name:    "reachable duplicate node id",
			query:   sqlJSONDetailQuery(&plan.Node{NodeId: 5}, &plan.Node{NodeId: 5}),
			message: "duplicate reachable plan node id 5",
		},
		{
			name: "child reference to a duplicated id is ambiguous",
			query: sqlJSONDetailQuery(
				&plan.Node{NodeId: 1, NodeType: plan.Node_JOIN, Children: []int32{2}},
				&plan.Node{NodeId: 2, NodeType: plan.Node_TABLE_SCAN},
				&plan.Node{NodeId: 2, NodeType: plan.Node_FILTER},
			),
			message: "ambiguous child node id 2",
		},
		{
			name:    "missing child",
			query:   sqlJSONDetailQuery(&plan.Node{NodeId: 1, NodeType: plan.Node_PROJECT, Children: []int32{99}}),
			message: "node 1 references missing child 99",
		},
		{
			name: "cycle",
			query: sqlJSONDetailQuery(
				&plan.Node{NodeId: 1, NodeType: plan.Node_PROJECT, Children: []int32{2}},
				&plan.Node{NodeId: 2, NodeType: plan.Node_FILTER, Children: []int32{1}},
			),
			message: "cycle in plan at node 1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := BuildSQLJSONPlan(context.Background(), tc.query)
			sqlJSONDetailRequireInvalid(t, data, err, tc.message)
		})
	}

	t.Run("nil entries and unreachable duplicates are ignored", func(t *testing.T) {
		data, err := BuildSQLJSONPlan(context.Background(), sqlJSONDetailQuery(
			&plan.Node{NodeId: 1, NodeType: plan.Node_PROJECT, Children: []int32{2}},
			nil,
			&plan.Node{NodeId: 2, NodeType: plan.Node_FILTER},
			&plan.Node{NodeId: 99, NodeType: plan.Node_TABLE_SCAN},
			&plan.Node{NodeId: 99, NodeType: plan.Node_FILTER},
		))
		require.NoError(t, err)
		doc := sqlJSONDetailDecode(t, data)
		require.Len(t, doc.MatrixOne.Nodes, 2)
		require.Equal(t, "1", doc.MatrixOne.Nodes[0].ID)
		require.Equal(t, []string{"2"}, doc.MatrixOne.Nodes[0].Inputs)
		require.Equal(t, "2", doc.MatrixOne.Nodes[1].ID)
		require.Equal(t, []sqlJSONEdge{{From: "2", To: "1"}}, doc.MatrixOne.Edges)
	})
}

func TestSQLJSONPlanBuilderLookupTotality(t *testing.T) {
	query := sqlJSONDetailQuery(&plan.Node{NodeId: 2}, &plan.Node{NodeId: 2}, &plan.Node{NodeId: 3})
	builder := &sqlJSONPlanBuilder{
		ctx:        context.Background(),
		query:      query,
		byID:       map[int32]*plan.Node{2: query.Nodes[0], 3: query.Nodes[2]},
		bindings:   make(map[int32][]*plan.Node),
		state:      make(map[int32]uint8),
		duplicates: map[int32]struct{}{2: {}},
	}
	require.Nil(t, builder.resolveChild(2), "a duplicated id never resolves to either node")
	require.Same(t, query.Nodes[2], builder.resolveChild(3))
	require.Nil(t, builder.resolveChild(4))
	require.Nil(t, builder.resolveRoot(-1))
	require.Nil(t, builder.resolveRoot(3))
	require.Same(t, query.Nodes[1], builder.resolveRoot(1))
	require.NoError(t, builder.visit(nil), "visiting no node is a no-op")
	require.Empty(t, builder.nodes)
}

func TestBuildSQLJSONPlanOperatorNames(t *testing.T) {
	nodes := sqlJSONDetailNodes(t, sqlJSONDetailQuery(
		&plan.Node{NodeId: 1, NodeType: plan.Node_PROJECT, Children: []int32{2}},
		&plan.Node{NodeId: 2, NodeType: plan.Node_NodeType(999), Children: []int32{3}},
		&plan.Node{NodeId: 3, NodeType: plan.Node_TABLE_SCAN},
	))
	require.Equal(t, "Project", nodes["1"].Operator)
	require.Equal(t, "999", nodes["2"].Operator, "unnamed node types fall back to the enum text")
	require.Equal(t, "Table Scan", nodes["3"].Operator)
	require.Empty(t, nodes["3"].TableName, "a scan without table metadata has no name")
}

func TestBuildSQLJSONPlanPropagatesNodeDetailErrors(t *testing.T) {
	bad := sqlJSONDetailBadExpr
	window := func(spec *plan.WindowSpec) *plan.Expr { return &plan.Expr{Expr: &plan.Expr_W{W: spec}} }
	functionTable := &plan.TableDef{TblFunc: &plan.TableFunction{Name: "generate_series"}}
	const serializeFailure = "failed to serialize plan expression"

	for _, tc := range []struct {
		name    string
		node    *plan.Node
		message string
	}{
		{"filter", &plan.Node{NodeType: plan.Node_FILTER, FilterList: []*plan.Expr{bad()}}, serializeFailure},
		{"aggregate having", &plan.Node{NodeType: plan.Node_AGG, FilterList: []*plan.Expr{bad()}}, serializeFailure},
		{"block filter", &plan.Node{NodeType: plan.Node_TABLE_SCAN, BlockFilterList: []*plan.Expr{bad()}}, serializeFailure},
		{"projection", &plan.Node{NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{bad()}}, serializeFailure},
		{"limit", &plan.Node{NodeType: plan.Node_PROJECT, Limit: bad()}, serializeFailure},
		{"offset", &plan.Node{NodeType: plan.Node_PROJECT, Offset: bad()}, serializeFailure},
		{"order by", &plan.Node{NodeType: plan.Node_SORT, OrderBy: []*plan.OrderBySpec{{Expr: bad()}}}, serializeFailure},
		{"join condition", &plan.Node{NodeType: plan.Node_JOIN, OnList: []*plan.Expr{bad()}}, serializeFailure},
		{"aggregate group by", &plan.Node{NodeType: plan.Node_AGG, GroupBy: []*plan.Expr{bad()}}, serializeFailure},
		{"aggregate list", &plan.Node{NodeType: plan.Node_AGG, AggList: []*plan.Expr{bad()}}, serializeFailure},
		{"window specification", &plan.Node{NodeType: plan.Node_WINDOW, WinSpecList: []*plan.Expr{window(&plan.WindowSpec{WindowFunc: bad()})}}, serializeFailure},
		{"window non-window expression", &plan.Node{NodeType: plan.Node_WINDOW, WinSpecList: []*plan.Expr{bad()}}, serializeFailure},
		{"time window interval", &plan.Node{NodeType: plan.Node_TIME_WINDOW, Interval: bad()}, serializeFailure},
		{"time window partition", &plan.Node{NodeType: plan.Node_TIME_WINDOW, TimeWindowPartitionBy: []*plan.Expr{bad()}}, serializeFailure},
		{"fill target", &plan.Node{NodeType: plan.Node_FILL, AggList: []*plan.Expr{bad()}}, serializeFailure},
		{"fill value", &plan.Node{NodeType: plan.Node_FILL, FillType: plan.Node_VALUE, FillVal: []*plan.Expr{bad()}}, serializeFailure},
		{"fill unknown mode", &plan.Node{NodeType: plan.Node_FILL, FillType: plan.Node_FillType(99)}, "fill node has unknown mode 99"},
		{"sample metadata", &plan.Node{NodeType: plan.Node_SAMPLE}, "sample node metadata is missing"},
		{"sample group by", &plan.Node{NodeType: plan.Node_SAMPLE, SampleFunc: &plan.SampleFuncSpec{Rows: 1}, GroupBy: []*plan.Expr{bad()}}, serializeFailure},
		{"sample aggregate", &plan.Node{NodeType: plan.Node_SAMPLE, SampleFunc: &plan.SampleFuncSpec{Rows: 1}, AggList: []*plan.Expr{bad()}}, serializeFailure},
		{"function scan arguments", &plan.Node{NodeType: plan.Node_FUNCTION_SCAN, TableDef: functionTable, TblFuncExprList: []*plan.Expr{bad()}}, serializeFailure},
		{"external function arguments", &plan.Node{NodeType: plan.Node_EXTERNAL_FUNCTION, TableDef: functionTable, TblFuncExprList: []*plan.Expr{bad()}}, serializeFailure},
		{"function scan without table", &plan.Node{NodeType: plan.Node_FUNCTION_SCAN}, "table function metadata is missing"},
		{"function scan without function", &plan.Node{NodeType: plan.Node_FUNCTION_SCAN, TableDef: &plan.TableDef{Name: "t"}}, "table function metadata is missing"},
		{"external function without name", &plan.Node{NodeType: plan.Node_EXTERNAL_FUNCTION, TableDef: &plan.TableDef{TblFunc: &plan.TableFunction{}}}, "table function metadata is missing"},
		{"pre-insert key expression", &plan.Node{NodeType: plan.Node_PRE_INSERT, PreInsertCtx: &plan.PreInsertCtx{CompPkeyExpr: bad()}}, serializeFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.node.NodeId = 1
			data, err := BuildSQLJSONPlan(context.Background(), sqlJSONDetailQuery(tc.node))
			sqlJSONDetailRequireInvalid(t, data, err, tc.message)
		})
	}

	t.Run("child failure stops the parent", func(t *testing.T) {
		data, err := BuildSQLJSONPlan(context.Background(), sqlJSONDetailQuery(
			&plan.Node{NodeId: 1, NodeType: plan.Node_PROJECT, Children: []int32{2}},
			&plan.Node{NodeId: 2, NodeType: plan.Node_FILTER, FilterList: []*plan.Expr{{Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}}}},
		))
		sqlJSONDetailRequireInvalid(t, data, err, "unsupported literal value")
	})
}

func TestBuildSQLJSONPlanCoversOperatorDetails(t *testing.T) {
	value := sqlJSONTestInt32
	orderBy := func(flag plan.OrderBySpec_OrderByFlag) *plan.OrderBySpec {
		return &plan.OrderBySpec{Expr: value(1), Flag: flag, Collation: "utf8mb4_bin"}
	}
	window := &plan.Expr{Expr: &plan.Expr_W{W: &plan.WindowSpec{
		WindowFunc:  value(11),
		PartitionBy: []*plan.Expr{value(12)},
		OrderBy:     []*plan.OrderBySpec{orderBy(plan.OrderBySpec_DESC | plan.OrderBySpec_NULLS_LAST)},
		Frame: &plan.FrameClause{
			Type:  plan.FrameClause_ROWS,
			Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, Val: value(2)},
			End:   &plan.FrameBound{Type: plan.FrameBound_FOLLOWING, Val: value(3)},
		},
	}}}
	table := &plan.TableDef{
		DbName: "db",
		Name:   "target",
		Cols:   []*plan.ColDef{sqlJSONTestColumn("id"), sqlJSONTestColumn("v")},
	}
	ref := func() *plan.ObjectRef { return &plan.ObjectRef{SchemaName: "db", ObjName: "target"} }
	functionTable := &plan.TableDef{TblFunc: &plan.TableFunction{Name: "generate_series"}}
	byID := sqlJSONDetailNodes(t, &plan.Query{
		StmtType: plan.Query_SELECT,
		Steps:    []int32{0},
		Nodes: []*plan.Node{
			{NodeId: 1, NodeType: plan.Node_JOIN, Children: []int32{2, 20}, JoinType: plan.Node_LEFT, OnList: []*plan.Expr{value(99)}},
			{NodeId: 2, NodeType: plan.Node_AGG, Children: []int32{3}, FilterList: []*plan.Expr{value(5)}, GroupBy: []*plan.Expr{value(6)}, AggList: []*plan.Expr{value(7)}},
			{NodeId: 3, NodeType: plan.Node_SORT, Children: []int32{4}, OrderBy: []*plan.OrderBySpec{orderBy(plan.OrderBySpec_ASC | plan.OrderBySpec_NULLS_FIRST | plan.OrderBySpec_UNIQUE)}, Limit: value(8), Offset: value(9)},
			{NodeId: 4, NodeType: plan.Node_WINDOW, Children: []int32{5}, WinSpecList: []*plan.Expr{window, value(40)}},
			{NodeId: 5, NodeType: plan.Node_TIME_WINDOW, Children: []int32{6}, TimeWindowPartitionBy: []*plan.Expr{value(10)}, Interval: value(11), Sliding: value(12), Timestamp: value(13), WEnd: value(14)},
			{NodeId: 6, NodeType: plan.Node_FILL, FillType: plan.Node_VALUE, Children: []int32{7}, FillVal: []*plan.Expr{value(17)}},
			{NodeId: 7, NodeType: plan.Node_PARTITION, Children: []int32{8}, OrderBy: []*plan.OrderBySpec{orderBy(plan.OrderBySpec_DESC)}, Limit: value(18), Offset: value(19)},
			{NodeId: 8, NodeType: plan.Node_PROJECT, Children: []int32{9}, ProjectList: []*plan.Expr{value(20)}},
			{NodeId: 9, NodeType: plan.Node_VALUE_SCAN, Children: []int32{10}, ProjectList: []*plan.Expr{value(21)}},
			{NodeId: 10, NodeType: plan.Node_UNION, Children: []int32{11}, ProjectList: []*plan.Expr{value(22)}},
			{NodeId: 11, NodeType: plan.Node_UNION_ALL, Children: []int32{12}, ProjectList: []*plan.Expr{value(23)}},
			{NodeId: 12, NodeType: plan.Node_INTERSECT, Children: []int32{13}, ProjectList: []*plan.Expr{value(24)}},
			{NodeId: 13, NodeType: plan.Node_INTERSECT_ALL, Children: []int32{14}, ProjectList: []*plan.Expr{value(25)}},
			{NodeId: 14, NodeType: plan.Node_MINUS, Children: []int32{15}, ProjectList: []*plan.Expr{value(26)}},
			{NodeId: 15, NodeType: plan.Node_MINUS_ALL, Children: []int32{16}, ProjectList: []*plan.Expr{value(27)}},
			{NodeId: 16, NodeType: plan.Node_FUNCTION_SCAN, Children: []int32{17}, TableDef: functionTable, TblFuncExprList: []*plan.Expr{value(28)}},
			{NodeId: 17, NodeType: plan.Node_EXTERNAL_FUNCTION, Children: []int32{18}, TableDef: functionTable, TblFuncExprList: []*plan.Expr{value(29)}},
			{NodeId: 18, NodeType: plan.Node_TABLE_SCAN, TableDef: table},
			{NodeId: 20, NodeType: plan.Node_INSERT, Children: []int32{21}, InsertCtx: &plan.InsertCtx{Ref: ref(), TableDef: table}},
			{NodeId: 21, NodeType: plan.Node_DELETE, Children: []int32{22}, DeleteCtx: &plan.DeleteCtx{Ref: ref(), TableDef: table}},
			{NodeId: 22, NodeType: plan.Node_PRE_INSERT, Children: []int32{23}, PreInsertCtx: &plan.PreInsertCtx{Ref: ref(), TableDef: table, CompPkeyExpr: value(30), ClusterByExpr: value(31)}},
			{NodeId: 23, NodeType: plan.Node_MULTI_UPDATE, Children: []int32{24}, UpdateCtxList: []*plan.UpdateCtx{{ObjRef: ref(), TableDef: table, InsertCols: []plan.ColRef{{RelPos: 24, ColPos: 0}, {RelPos: 24, ColPos: 1}}}}},
			{NodeId: 24, NodeType: plan.Node_POSTDML, BindingTags: []int32{24}, ProjectList: []*plan.Expr{value(32), value(33)}, PostDmlCtx: &plan.PostDmlCtx{Ref: ref()}},
		},
	})

	require.Len(t, byID, 23)
	require.Equal(t, "LEFT", byID["1"].JoinType)
	require.Equal(t, "99", byID["1"].Join)
	require.Equal(t, "5", byID["2"].Having)
	require.Empty(t, byID["2"].Filter)
	require.Equal(t, "6", byID["2"].GroupBy)
	require.Equal(t, "7", byID["2"].Aggregate)
	require.Equal(t, "8", byID["3"].Limit)
	require.Equal(t, "9", byID["3"].Offset)
	require.Equal(t, []string{"8", "9"}, byID["3"].Expressions)
	require.Equal(t, []sqlJSONOrderBy{{Expression: "1", Direction: "ASC", Nulls: "FIRST", Collation: "utf8mb4_bin", Unique: true}}, byID["3"].OrderBySpecs)
	require.NotEmpty(t, byID["3"].OrderBy)
	require.Equal(t, []sqlJSONWindow{{
		Function:    "11",
		PartitionBy: []string{"12"},
		OrderBy:     []sqlJSONOrderBy{{Expression: "1", Direction: "DESC", Nulls: "LAST", Collation: "utf8mb4_bin"}},
		Frame:       &sqlJSONFrame{Unit: "ROWS", Start: "2 PRECEDING", End: "3 FOLLOWING"},
	}}, byID["4"].Windows)
	require.Equal(t, []string{"40"}, byID["4"].Expressions, "non-window expressions of a WINDOW node are kept separately")
	require.Equal(t, []string{"10", "11", "12", "13", "14"}, byID["5"].Expressions)
	require.Equal(t, []string{"fill_type=VALUE", "fill_value[0]=17"}, byID["6"].Expressions)
	require.Equal(t, "18", byID["7"].Limit)
	require.Equal(t, []string{"18", "19"}, byID["7"].Expressions)
	require.NotEmpty(t, byID["7"].OrderBy)
	for id, want := range map[string]string{"8": "20", "9": "21", "10": "22", "11": "23", "12": "24", "13": "25", "14": "26", "15": "27"} {
		require.Equal(t, []string{want}, byID[id].Expressions, "node %s", id)
		require.Equal(t, []string{want}, byID[id].Projection, "node %s", id)
	}
	require.Equal(t, []string{"28"}, byID["16"].Expressions)
	require.Equal(t, []string{"29"}, byID["17"].Expressions)
	require.Equal(t, "generate_series", byID["16"].TableName)
	require.Equal(t, "generate_series", byID["17"].TableName)
	require.Equal(t, "db.target", byID["18"].TableName)
	require.Equal(t, "db.target", byID["20"].TableName)
	require.Equal(t, "db.target", byID["21"].TableName)
	require.Equal(t, "db.target", byID["22"].TableName)
	require.Equal(t, []string{"30", "31"}, byID["22"].Expressions)
	require.Equal(t, []string{"db.target"}, byID["23"].TableNames)
	require.Equal(t, []sqlJSONAssignment{
		{Target: "db.target.id", Value: "32"},
		{Target: "db.target.v", Value: "33"},
	}, byID["23"].Assignments)
	require.Equal(t, "db.target", byID["24"].TableName)
}

func TestBuildSQLJSONPlanRecursiveUnionModeAndStatistics(t *testing.T) {
	byID := sqlJSONDetailNodes(t, sqlJSONDetailQuery(
		&plan.Node{NodeId: 1, NodeType: plan.Node_RECURSIVE_CTE, Children: []int32{2}, SourceStep: []int32{3, 4},
			Stats: &plan.Stats{Cost: 1.5, Outcnt: math.NaN(), Rowsize: 8}},
		&plan.Node{NodeId: 2, NodeType: plan.Node_RECURSIVE_CTE, RecursiveUnionDistinct: true, Children: []int32{3},
			Stats: &plan.Stats{Cost: math.Inf(1), Outcnt: math.NaN(), Rowsize: math.Inf(-1)}},
		&plan.Node{NodeId: 3, NodeType: plan.Node_PROJECT},
	))
	require.Equal(t, []string{"recursive_union_mode=ALL"}, byID["1"].Expressions)
	require.Equal(t, []string{"recursive_union_mode=DISTINCT"}, byID["2"].Expressions)
	require.Equal(t, []int32{3, 4}, byID["1"].SourceSteps)
	require.Equal(t, map[string]float64{"cost": 1.5, "row_size": 8}, byID["1"].Statistics, "non-finite statistics are dropped individually")
	require.Nil(t, byID["2"].Statistics, "a node with only non-finite statistics omits the object")
	require.Nil(t, byID["3"].Statistics, "a node without statistics omits the object")

	require.Nil(t, finiteNodeStatistics(nil))
	require.Nil(t, finiteNodeStatistics(&plan.Node{}))
	require.Equal(t, map[string]float64{"cost": 0, "estimated_rows": 0, "row_size": 0}, finiteNodeStatistics(&plan.Node{Stats: &plan.Stats{}}),
		"zero is a finite statistic, not a missing one")
}

func TestSQLJSONOrderByValues(t *testing.T) {
	ctx := context.Background()
	opts := &ExplainOptions{Format: EXPLAIN_FORMAT_TEXT, CompleteLiteralVectors: true}
	expr := sqlJSONTestInt32(1)

	for _, tc := range []struct {
		flag            plan.OrderBySpec_OrderByFlag
		direction, null string
	}{
		{plan.OrderBySpec_INTERNAL, "DEFAULT", "DEFAULT"},
		{plan.OrderBySpec_ASC, "ASC", "DEFAULT"},
		{plan.OrderBySpec_DESC, "DESC", "DEFAULT"},
		{plan.OrderBySpec_NULLS_FIRST, "DEFAULT", "FIRST"},
		{plan.OrderBySpec_ASC | plan.OrderBySpec_NULLS_LAST, "ASC", "LAST"},
		{plan.OrderBySpec_DESC | plan.OrderBySpec_NULLS_FIRST, "DESC", "FIRST"},
	} {
		t.Run(tc.direction+"/"+tc.null, func(t *testing.T) {
			values, err := sqlJSONOrderByValues(ctx, []*plan.OrderBySpec{{Expr: expr, Flag: tc.flag}}, opts)
			require.NoError(t, err)
			require.Equal(t, []sqlJSONOrderBy{{Expression: "1", Direction: tc.direction, Nulls: tc.null}}, values)
		})
	}

	values, err := sqlJSONOrderByValues(ctx, []*plan.OrderBySpec{
		{Expr: expr, Flag: plan.OrderBySpec_UNIQUE, Collation: "utf8mb4_bin"},
		{Expr: sqlJSONTestInt32(2), Flag: plan.OrderBySpec_DESC},
	}, opts)
	require.NoError(t, err)
	require.Equal(t, []sqlJSONOrderBy{
		{Expression: "1", Direction: "DEFAULT", Nulls: "DEFAULT", Collation: "utf8mb4_bin", Unique: true},
		{Expression: "2", Direction: "DESC", Nulls: "DEFAULT"},
	}, values, "order is preserved and collation/unique stay per specification")

	empty, err := sqlJSONOrderByValues(ctx, nil, opts)
	require.NoError(t, err)
	require.Empty(t, empty)

	for _, tc := range []struct {
		name    string
		spec    *plan.OrderBySpec
		message string
	}{
		{"nil specification", nil, "order by specification 0 is nil"},
		{"unknown flag bits", &plan.OrderBySpec{Expr: expr, Flag: plan.OrderBySpec_OrderByFlag(1 << 10)}, "has unknown flags 1024"},
		{"ASC and DESC", &plan.OrderBySpec{Expr: expr, Flag: plan.OrderBySpec_ASC | plan.OrderBySpec_DESC}, "has both ASC and DESC"},
		{"NULLS FIRST and LAST", &plan.OrderBySpec{Expr: expr, Flag: plan.OrderBySpec_NULLS_FIRST | plan.OrderBySpec_NULLS_LAST}, "has both NULLS FIRST and NULLS LAST"},
		{"missing expression", &plan.OrderBySpec{Flag: plan.OrderBySpec_ASC}, "order by specification 0 has no expression"},
		{"unserializable expression", &plan.OrderBySpec{Expr: sqlJSONDetailBadExpr()}, "failed to serialize plan expression"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlJSONOrderByValues(ctx, []*plan.OrderBySpec{tc.spec}, opts)
			require.Nil(t, got)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), tc.message)
		})
	}

	t.Run("ambiguous flags reject the whole plan", func(t *testing.T) {
		data, err := BuildSQLJSONPlan(ctx, sqlJSONDetailQuery(&plan.Node{
			NodeId:   1,
			NodeType: plan.Node_SORT,
			OrderBy:  []*plan.OrderBySpec{{Expr: sqlJSONDetailCol("id"), Flag: plan.OrderBySpec_ASC | plan.OrderBySpec_DESC}},
		}))
		sqlJSONDetailRequireInvalid(t, data, err, "has both ASC and DESC")
	})
}

func TestSQLJSONWindowFrameValues(t *testing.T) {
	ctx := context.Background()
	opts := &ExplainOptions{Format: EXPLAIN_FORMAT_TEXT}
	bound := func(typ plan.FrameBound_BoundType, unbounded bool, val *plan.Expr) *plan.FrameBound {
		return &plan.FrameBound{Type: typ, UnBounded: unbounded, Val: val}
	}

	for _, tc := range []struct {
		name  string
		frame *plan.FrameClause
		want  *sqlJSONFrame
	}{
		{"no frame", nil, nil},
		{"rows without bounds", &plan.FrameClause{Type: plan.FrameClause_ROWS}, &sqlJSONFrame{Unit: "ROWS"}},
		{"range unbounded to current row", &plan.FrameClause{
			Type:  plan.FrameClause_RANGE,
			Start: bound(plan.FrameBound_PRECEDING, true, nil),
			End:   bound(plan.FrameBound_CURRENT_ROW, false, nil),
		}, &sqlJSONFrame{Unit: "RANGE", Start: "UNBOUNDED PRECEDING", End: "CURRENT ROW"}},
		{"rows bounded on both sides", &plan.FrameClause{
			Type:  plan.FrameClause_ROWS,
			Start: bound(plan.FrameBound_PRECEDING, false, sqlJSONTestInt32(2)),
			End:   bound(plan.FrameBound_FOLLOWING, true, nil),
		}, &sqlJSONFrame{Unit: "ROWS", Start: "2 PRECEDING", End: "UNBOUNDED FOLLOWING"}},
		{"rows bounded following", &plan.FrameClause{
			Type:  plan.FrameClause_ROWS,
			Start: bound(plan.FrameBound_FOLLOWING, false, sqlJSONTestInt32(3)),
		}, &sqlJSONFrame{Unit: "ROWS", Start: "3 FOLLOWING"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlJSONFrameValue(ctx, tc.frame, opts)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, tc := range []struct {
		name    string
		frame   *plan.FrameClause
		message string
	}{
		{"unknown unit", &plan.FrameClause{Type: plan.FrameClause_FrameType(99)}, "unknown window frame type 99"},
		{"current row with value", &plan.FrameClause{Type: plan.FrameClause_ROWS, Start: bound(plan.FrameBound_CURRENT_ROW, false, sqlJSONTestInt32(1))}, "CURRENT ROW frame bound has a value"},
		{"unbounded current row", &plan.FrameClause{Type: plan.FrameClause_ROWS, Start: bound(plan.FrameBound_CURRENT_ROW, true, nil)}, "CURRENT ROW frame bound has a value"},
		{"bounded start without value", &plan.FrameClause{Type: plan.FrameClause_ROWS, Start: bound(plan.FrameBound_PRECEDING, false, nil)}, "bounded window frame is missing its value"},
		{"unknown bound type", &plan.FrameClause{Type: plan.FrameClause_ROWS, Start: bound(plan.FrameBound_BoundType(99), false, nil)}, "unknown window frame bound type 99"},
		{"unknown end bound type", &plan.FrameClause{Type: plan.FrameClause_RANGE, End: bound(plan.FrameBound_BoundType(42), false, nil)}, "unknown window frame bound type 42"},
		{"unserializable bound value", &plan.FrameClause{Type: plan.FrameClause_ROWS, Start: bound(plan.FrameBound_FOLLOWING, false, sqlJSONDetailBadExpr())}, "failed to serialize plan expression"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlJSONFrameValue(ctx, tc.frame, opts)
			require.Nil(t, got)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), tc.message)
		})
	}
}

func TestSQLJSONWindowValues(t *testing.T) {
	ctx := context.Background()
	opts := &ExplainOptions{Format: EXPLAIN_FORMAT_TEXT}
	w := func(spec *plan.WindowSpec) *plan.Expr { return &plan.Expr{Expr: &plan.Expr_W{W: spec}} }

	values, err := sqlJSONWindowValues(ctx, []*plan.Expr{
		nil,
		sqlJSONTestInt32(7),
		w(&plan.WindowSpec{Name: "w"}),
		w(&plan.WindowSpec{PartitionBy: []*plan.Expr{sqlJSONDetailCol("grp")}}),
	}, opts)
	require.NoError(t, err)
	require.Len(t, values, 2, "nil and non-window expressions are not window specifications")
	require.Equal(t, "w", values[0].Name, "a named window alone is serializable")
	require.Empty(t, values[0].Function)
	require.Empty(t, values[0].PartitionBy)
	require.Empty(t, values[0].OrderBy)
	require.Nil(t, values[0].Frame)
	require.Equal(t, []string{"grp"}, values[1].PartitionBy)
	require.Empty(t, values[1].Name)

	for _, tc := range []struct {
		name    string
		spec    *plan.WindowSpec
		message string
	}{
		{"no serializable field", &plan.WindowSpec{}, "window specification 0 has no serializable fields"},
		{"partition expression", &plan.WindowSpec{PartitionBy: []*plan.Expr{sqlJSONDetailBadExpr()}}, "failed to serialize plan expression"},
		{"order specification", &plan.WindowSpec{OrderBy: []*plan.OrderBySpec{nil}}, "order by specification 0 is nil"},
		{"frame", &plan.WindowSpec{Frame: &plan.FrameClause{Type: plan.FrameClause_FrameType(7)}}, "unknown window frame type 7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlJSONWindowValues(ctx, []*plan.Expr{w(tc.spec)}, opts)
			require.Nil(t, got)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), tc.message)
		})
	}

	t.Run("planner-shaped window keeps order, collation and frame", func(t *testing.T) {
		registered, err := function.GetFunctionByName(ctx, "sum", []types.Type{types.T_int32.ToType()})
		require.NoError(t, err)
		windowExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_W{W: &plan.WindowSpec{
				WindowFunc: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{Obj: registered.GetEncodedOverloadID(), ObjName: "sum"},
					Args: []*plan.Expr{sqlJSONDetailCol("id")},
				}}},
				PartitionBy: []*plan.Expr{sqlJSONDetailCol("grp")},
				OrderBy: []*plan.OrderBySpec{{
					Expr:      sqlJSONDetailCol("id"),
					Collation: "utf8mb4_bin",
					Flag:      plan.OrderBySpec_DESC | plan.OrderBySpec_NULLS_LAST,
				}},
				Frame: &plan.FrameClause{
					Type:  plan.FrameClause_RANGE,
					Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, UnBounded: true},
					End:   &plan.FrameBound{Type: plan.FrameBound_CURRENT_ROW},
				},
			}},
		}
		byID := sqlJSONDetailNodes(t, sqlJSONDetailQuery(&plan.Node{NodeId: 1, NodeType: plan.Node_WINDOW, WinSpecList: []*plan.Expr{windowExpr}}))
		require.Equal(t, []sqlJSONWindow{{
			Function:    "sum(id)",
			PartitionBy: []string{"grp"},
			OrderBy:     []sqlJSONOrderBy{{Expression: "id", Direction: "DESC", Nulls: "LAST", Collation: "utf8mb4_bin"}},
			Frame:       &sqlJSONFrame{Unit: "RANGE", Start: "UNBOUNDED PRECEDING", End: "CURRENT ROW"},
		}}, byID["1"].Windows)
		require.Empty(t, byID["1"].Expressions)
	})
}

func TestSQLJSONSampleExpressions(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		spec *plan.SampleFuncSpec
		want []string
	}{
		{"one row", &plan.SampleFuncSpec{Rows: 1, Percent: -1}, []string{"sample_rows=1", "sample_using_row=false"}},
		{"zero rows", &plan.SampleFuncSpec{Rows: 0, Percent: -1}, []string{"sample_rows=0", "sample_using_row=false"}},
		{"many rows by row", &plan.SampleFuncSpec{Rows: 100, Percent: -1, UsingRow: true}, []string{"sample_rows=100", "sample_using_row=true"}},
		{"percent", &plan.SampleFuncSpec{Rows: -1, Percent: 12.5, UsingRow: true}, []string{"sample_percent=12.5", "sample_using_row=true"}},
		{"zero percent", &plan.SampleFuncSpec{Rows: -1, Percent: 0}, []string{"sample_percent=0", "sample_using_row=false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlJSONSampleExpressions(ctx, tc.spec)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			byID := sqlJSONDetailNodes(t, sqlJSONDetailQuery(&plan.Node{
				NodeId: 1, NodeType: plan.Node_SAMPLE, SampleFunc: tc.spec,
				GroupBy: []*plan.Expr{sqlJSONDetailCol("g")}, AggList: []*plan.Expr{sqlJSONDetailCol("a"), sqlJSONDetailCol("b")},
			}))
			require.Equal(t, tc.want, byID["1"].Expressions)
			require.Equal(t, "g", byID["1"].GroupBy)
			require.Equal(t, "a, b", byID["1"].Aggregate)
		})
	}
	for _, tc := range []struct {
		name    string
		spec    *plan.SampleFuncSpec
		message string
	}{
		{"missing metadata", nil, "sample node metadata is missing"},
		{"negative rows", &plan.SampleFuncSpec{Rows: -2}, "sample node has invalid row count -2"},
		{"negative percent", &plan.SampleFuncSpec{Rows: -1, Percent: -0.5}, "sample node has invalid percent -0.5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlJSONSampleExpressions(ctx, tc.spec)
			require.Nil(t, got)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), tc.message)
		})
	}
}

func TestSQLJSONFillExpressions(t *testing.T) {
	ctx := context.Background()
	opts := &ExplainOptions{Format: EXPLAIN_FORMAT_TEXT}
	for _, mode := range []plan.Node_FillType{plan.Node_NONE, plan.Node_NULL, plan.Node_PREV, plan.Node_NEXT, plan.Node_VALUE, plan.Node_LINEAR} {
		t.Run(mode.String(), func(t *testing.T) {
			node := &plan.Node{NodeId: 1, NodeType: plan.Node_FILL, FillType: mode,
				AggList: []*plan.Expr{sqlJSONTestInt32(1), sqlJSONTestInt32(2)}, FillVal: []*plan.Expr{sqlJSONTestInt32(7)}}
			want := []string{"fill_type=" + mode.String(), "fill_target[0]=1", "fill_target[1]=2", "fill_value[0]=7"}
			got, err := sqlJSONFillExpressions(ctx, node, opts)
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Equal(t, want, sqlJSONDetailNodes(t, sqlJSONDetailQuery(node))["1"].Expressions)
		})
	}
	got, err := sqlJSONFillExpressions(ctx, &plan.Node{FillType: plan.Node_PREV}, opts)
	require.NoError(t, err)
	require.Equal(t, []string{"fill_type=PREV"}, got, "a fill without targets reports only its mode")

	for _, tc := range []struct {
		name    string
		node    *plan.Node
		message string
	}{
		{"unknown mode", &plan.Node{FillType: plan.Node_FillType(99)}, "fill node has unknown mode 99"},
		{"nil target", &plan.Node{AggList: []*plan.Expr{sqlJSONTestInt32(1), nil}}, "fill_target[1] expression is missing"},
		{"nil value", &plan.Node{FillType: plan.Node_VALUE, FillVal: []*plan.Expr{nil}}, "fill_value[0] expression is missing"},
		{"unserializable value", &plan.Node{FillType: plan.Node_VALUE, FillVal: []*plan.Expr{sqlJSONDetailBadExpr()}}, "failed to serialize plan expression"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlJSONFillExpressions(ctx, tc.node, opts)
			require.Nil(t, got)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), tc.message)
		})
	}
}

func TestSQLJSONExprTotality(t *testing.T) {
	ctx := context.Background()
	opts := &ExplainOptions{Format: EXPLAIN_FORMAT_TEXT, CompleteLiteralVectors: true}

	value, err := sqlJSONExpr(ctx, nil, opts)
	require.NoError(t, err)
	require.Empty(t, value, "a missing expression is an absent value")

	value, err = sqlJSONExpr(ctx, sqlJSONTestString("  padded  "), opts)
	require.NoError(t, err)
	require.Equal(t, "'  padded  '", value)

	for _, tc := range []struct {
		name    string
		expr    *plan.Expr
		message string
	}{
		{"describe panic is recovered", sqlJSONDetailBadExpr(), "failed to serialize plan expression: unsupported expr"},
		{"describe error is returned", &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{}}}, "unsupported literal value"},
		{"empty text is rejected", &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{}}}, "plan expression serialized to empty text"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sqlJSONExpr(ctx, tc.expr, opts)
			require.Empty(t, got)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), tc.message)
		})
	}

	values, err := sqlJSONExprValues(ctx, []*plan.Expr{nil, sqlJSONTestInt32(1), nil, sqlJSONTestInt32(2)}, opts)
	require.NoError(t, err)
	require.Equal(t, []string{"1", "2"}, values, "nil expressions are skipped")
	list, err := sqlJSONExprList(ctx, []*plan.Expr{sqlJSONTestInt32(1), sqlJSONTestInt32(2)}, opts)
	require.NoError(t, err)
	require.Equal(t, "1, 2", list)
	list, err = sqlJSONExprList(ctx, []*plan.Expr{sqlJSONTestInt32(1), sqlJSONDetailBadExpr()}, opts)
	require.Empty(t, list)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)

	require.Equal(t, []*plan.Expr{sqlJSONTestInt32(1), sqlJSONTestInt32(2)}, sqlJSONLimitExpressions(&plan.Node{Limit: sqlJSONTestInt32(1), Offset: sqlJSONTestInt32(2)}))
	require.Equal(t, []*plan.Expr{sqlJSONTestInt32(2)}, sqlJSONLimitExpressions(&plan.Node{Offset: sqlJSONTestInt32(2)}))
	require.Empty(t, sqlJSONLimitExpressions(&plan.Node{}))
	require.Nil(t, sqlJSONLimitExpressions(nil))
}

func TestBuildSQLJSONPlanTimeWindowExpressions(t *testing.T) {
	byID := sqlJSONDetailNodes(t, sqlJSONDetailQuery(&plan.Node{
		NodeId:                1,
		NodeType:              plan.Node_TIME_WINDOW,
		TimeWindowPartitionBy: []*plan.Expr{sqlJSONDetailCol("p1"), sqlJSONDetailCol("p2")},
		Interval:              sqlJSONTestInt32(5),
		Timestamp:             sqlJSONDetailCol("ts"),
	}))
	require.Equal(t, []string{"p1", "p2", "5", "ts"}, byID["1"].Expressions, "absent sliding/wend parts are omitted, order is kept")
}

func TestSQLJSONTableAndTargetNameFallbacks(t *testing.T) {
	require.Empty(t, sqlJSONTableName(nil))
	require.Empty(t, sqlJSONTableName(&plan.Node{}))
	require.Equal(t, "db.t", sqlJSONTableName(&plan.Node{TableDef: &plan.TableDef{DbName: "db", Name: "t"}}))
	require.Equal(t, "t", sqlJSONTableName(&plan.Node{TableDef: &plan.TableDef{Name: "t"}}))
	require.Empty(t, sqlJSONTableName(&plan.Node{TableDef: &plan.TableDef{DbName: "db"}}))
	require.Equal(t, "db.ref", sqlJSONTableName(&plan.Node{ObjRef: &plan.ObjectRef{DbName: "db", ObjName: "ref"}}))
	require.Equal(t, "schema.ref", sqlJSONTableName(&plan.Node{ObjRef: &plan.ObjectRef{SchemaName: "schema", DbName: "db", ObjName: "ref"}}),
		"schema name takes precedence over db name")
	require.Equal(t, "db.t", sqlJSONTableName(&plan.Node{ObjRef: &plan.ObjectRef{SchemaName: "db"}, TableDef: &plan.TableDef{DbName: "db", Name: "t"}}),
		"an object reference without a name falls back to the table definition")
	require.Equal(t, "db.t", sqlJSONTableName(&plan.Node{DeleteCtx: &plan.DeleteCtx{Ref: &plan.ObjectRef{SchemaName: "db", ObjName: "t"}}}))
	require.Equal(t, "db.t", sqlJSONTableName(&plan.Node{InsertCtx: &plan.InsertCtx{Ref: &plan.ObjectRef{SchemaName: "db", ObjName: "t"}}}))
	require.Equal(t, "alias", sqlJSONTableName(&plan.Node{
		ObjRef:      &plan.ObjectRef{SchemaName: "db", ObjName: "t"},
		TableDef:    &plan.TableDef{DbName: "db", Name: "t", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}},
		ProjectList: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: "alias.id"}}}},
	}), "a bound alias wins over the physical name")

	require.Equal(t, "db.t", sqlJSONTargetName(nil, &plan.TableDef{DbName: "db", Name: "t"}))
	require.Equal(t, "t", sqlJSONTargetName(nil, &plan.TableDef{Name: "t"}))
	require.Empty(t, sqlJSONTargetName(nil, &plan.TableDef{DbName: "db"}))
	require.Equal(t, "db.t", sqlJSONTargetName(&plan.ObjectRef{SchemaName: "db", ObjName: "t"}, nil))
	require.Equal(t, "ref", sqlJSONTargetName(&plan.ObjectRef{ObjName: "ref"}, &plan.TableDef{DbName: "db", Name: "t"}))
	require.Empty(t, sqlJSONTargetName(nil, nil))
	require.Empty(t, sqlJSONTargetName(&plan.ObjectRef{SchemaName: "db"}, nil))

	require.Empty(t, sqlJSONObjectRefName(nil))
	require.Empty(t, sqlJSONObjectRefName(&plan.ObjectRef{SchemaName: "db"}))
	require.Equal(t, "db.t", sqlJSONObjectRefName(&plan.ObjectRef{DbName: "db", ObjName: "t"}))
	require.Equal(t, "t", sqlJSONObjectRefName(&plan.ObjectRef{ObjName: "t"}))

	require.True(t, sqlJSONNameInList("DB.T", []string{"x", "db.t"}))
	require.False(t, sqlJSONNameInList("t", nil))
	require.False(t, sqlJSONNameInList("t2", []string{"t"}))
}

func TestSQLJSONBoundTableAlias(t *testing.T) {
	col := func(pos int32, name, table string) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos, Name: name, TblName: table}}}
	}
	scan := func(projection ...*plan.Expr) *plan.Node {
		return &plan.Node{
			TableDef:    &plan.TableDef{DbName: "db", Name: "t", OriginalName: "orig", Cols: []*plan.ColDef{sqlJSONTestColumn("id"), sqlJSONTestColumn("v")}},
			ProjectList: projection,
		}
	}
	for _, tc := range []struct {
		name string
		node *plan.Node
		want string
	}{
		{"nil node", nil, ""},
		{"no table definition", &plan.Node{}, ""},
		{"table without columns", &plan.Node{TableDef: &plan.TableDef{Name: "t"}}, ""},
		{"qualified column name", scan(col(0, "a.id", "")), "a"},
		{"table name of an unqualified column", scan(col(0, "id", "b")), "b"},
		{"same alias in different case", scan(col(0, "A.id", ""), col(1, "a.v", "")), "A"},
		{"conflicting aliases", scan(col(0, "a.id", ""), col(1, "b.v", "")), ""},
		{"physical name is not an alias", scan(col(0, "t.id", "")), ""},
		{"qualified physical name is not an alias", scan(col(0, "db.t.id", "")), ""},
		{"original physical name is not an alias", scan(col(0, "id", "ORIG")), ""},
		{"column outside the table layout", scan(col(2, "a.id", ""), col(-1, "b.v", "")), ""},
		{"non-column projection", scan(sqlJSONTestInt32(1), col(1, "c.v", "")), "c"},
		{"leading dot is not a qualifier", scan(col(0, ".id", "")), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sqlJSONBoundTableAlias(tc.node))
		})
	}

	t.Run("self join reports each bound alias", func(t *testing.T) {
		newScan := func(id int32, alias string) *plan.Node {
			return &plan.Node{
				NodeId:   id,
				NodeType: plan.Node_TABLE_SCAN,
				TableDef: &plan.TableDef{Name: "source", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}},
				ProjectList: []*plan.Expr{{
					Typ:  plan.Type{Id: int32(types.T_int32)},
					Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: alias + ".id"}},
				}},
			}
		}
		byID := sqlJSONDetailNodes(t, sqlJSONDetailQuery(
			&plan.Node{NodeId: 1, NodeType: plan.Node_JOIN, Children: []int32{2, 3}, JoinType: plan.Node_INNER,
				OnList: []*plan.Expr{sqlJSONDetailEqual(
					&plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
					&plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}}},
				)}},
			newScan(2, "a"),
			&plan.Node{NodeId: 3, NodeType: plan.Node_PROJECT, Children: []int32{4}, ProjectList: []*plan.Expr{sqlJSONTestInt32(1)}},
			newScan(4, "b"),
		))
		require.Equal(t, "INNER", byID["1"].JoinType)
		require.Equal(t, "(#[0,0] = #[1,0])", byID["1"].Join)
		require.Equal(t, "a", byID["2"].TableName)
		require.Equal(t, "b", byID["4"].TableName)
		require.Equal(t, []string{"1"}, byID["3"].Expressions)
	})
}

func TestBuildSQLJSONPlanDMLTargetsWithoutContext(t *testing.T) {
	byID := sqlJSONDetailNodes(t, sqlJSONDetailQuery(
		&plan.Node{NodeId: 1, NodeType: plan.Node_INSERT, Children: []int32{2}},
		&plan.Node{NodeId: 2, NodeType: plan.Node_DELETE, Children: []int32{3}},
		&plan.Node{NodeId: 3, NodeType: plan.Node_PRE_INSERT, Children: []int32{4}},
		&plan.Node{NodeId: 4, NodeType: plan.Node_POSTDML, Children: []int32{5}},
		&plan.Node{NodeId: 5, NodeType: plan.Node_MULTI_UPDATE, Children: []int32{6}, UpdateCtxList: []*plan.UpdateCtx{
			nil,
			{},
			{TableDef: &plan.TableDef{Name: "plain"}},
			{ObjRef: &plan.ObjectRef{SchemaName: "db", ObjName: "nocols"}, TableDef: &plan.TableDef{Name: "nocols", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}}},
		}},
		&plan.Node{NodeId: 6, NodeType: plan.Node_PRE_INSERT, PreInsertCtx: &plan.PreInsertCtx{TableDef: &plan.TableDef{DbName: "db", Name: "p"}}},
	))
	for _, id := range []string{"1", "2", "3", "4"} {
		require.Empty(t, byID[id].TableName, "node %s", id)
		require.Empty(t, byID[id].Expressions, "node %s", id)
	}
	require.Equal(t, []string{"plain", "db.nocols"}, byID["5"].TableNames, "updates without a target name are not listed")
	require.Empty(t, byID["5"].Assignments, "updates without row-image columns have no assignments")
	require.Equal(t, "db.p", byID["6"].TableName)
	require.Empty(t, byID["6"].Expressions, "missing key expressions are omitted")
}

func TestBuildSQLJSONPlanUpdateAssignments(t *testing.T) {
	table := func(cols ...*plan.ColDef) *plan.TableDef {
		return &plan.TableDef{DbName: "db", Name: "t", Cols: cols}
	}
	update := func(ref *plan.ObjectRef, def *plan.TableDef, cols ...plan.ColRef) *plan.Node {
		return &plan.Node{
			NodeId:        1,
			NodeType:      plan.Node_MULTI_UPDATE,
			Children:      []int32{2},
			UpdateCtxList: []*plan.UpdateCtx{{ObjRef: ref, TableDef: def, InsertCols: cols}},
		}
	}
	child := func(typ plan.Node_NodeType, tags []int32, exprs ...*plan.Expr) *plan.Node {
		return &plan.Node{NodeId: 2, NodeType: typ, BindingTags: tags, ProjectList: exprs}
	}
	ref := &plan.ObjectRef{SchemaName: "db", ObjName: "t"}

	for _, tc := range []struct {
		name  string
		query *plan.Query
		want  []sqlJSONAssignment
	}{
		{
			name: "binding tag producer",
			query: &plan.Query{StmtType: plan.Query_UPDATE, Steps: []int32{0}, Nodes: []*plan.Node{
				update(ref, table(sqlJSONTestColumn("id"), sqlJSONTestColumn("v")), plan.ColRef{RelPos: 42, ColPos: 0}, plan.ColRef{RelPos: 42, ColPos: 1}),
				child(plan.Node_PROJECT, []int32{42}, sqlJSONTestInt32(1), sqlJSONTestInt32(2)),
			}},
			want: []sqlJSONAssignment{{Target: "db.t.id", Value: "1"}, {Target: "db.t.v", Value: "2"}},
		},
		{
			name: "pruned row image read from the direct child",
			query: &plan.Query{StmtType: plan.Query_UPDATE, Steps: []int32{0}, Nodes: []*plan.Node{
				update(ref, table(sqlJSONTestColumn("id"), sqlJSONTestColumn("v"), sqlJSONTestColumn(catalog.Row_ID)),
					plan.ColRef{RelPos: 0, ColPos: 0}, plan.ColRef{RelPos: 0, ColPos: 1}),
				child(plan.Node_LOCK_OP, nil, sqlJSONTestInt32(1), sqlJSONTestInt32(2), sqlJSONTestInt32(3)),
			}},
			want: []sqlJSONAssignment{{Target: "db.t.id", Value: "1"}, {Target: "db.t.v", Value: "2"}},
		},
		{
			name: "nil and row-id columns are skipped",
			query: sqlJSONDetailQuery(
				update(ref, table(nil, sqlJSONTestColumn(catalog.Row_ID), sqlJSONTestColumn("v")), plan.ColRef{RelPos: 0, ColPos: 1}),
				child(plan.Node_PROJECT, nil, sqlJSONTestInt32(1), sqlJSONTestString("x")),
			),
			want: []sqlJSONAssignment{{Target: "db.t.v", Value: "'x'"}},
		},
		{
			name: "target falls back to the table definition",
			query: sqlJSONDetailQuery(
				update(nil, table(sqlJSONTestColumn("v")), plan.ColRef{RelPos: 0, ColPos: 0}),
				child(plan.Node_PROJECT, nil, sqlJSONTestInt32(9)),
			),
			want: []sqlJSONAssignment{{Target: "db.t.v", Value: "9"}},
		},
		{
			name: "unnamed target keeps bare column names",
			query: sqlJSONDetailQuery(
				update(nil, &plan.TableDef{Cols: []*plan.ColDef{sqlJSONTestColumn("v")}}, plan.ColRef{RelPos: 0, ColPos: 0}),
				child(plan.Node_PROJECT, nil, sqlJSONTestInt32(9)),
			),
			want: []sqlJSONAssignment{{Target: "v", Value: "9"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sqlJSONDetailNodes(t, tc.query)["1"].Assignments)
		})
	}

	for _, tc := range []struct {
		name    string
		query   *plan.Query
		message string
	}{
		{
			name: "more columns than row-image references",
			query: sqlJSONDetailQuery(
				update(ref, table(sqlJSONTestColumn("id"), sqlJSONTestColumn("v")), plan.ColRef{RelPos: 0, ColPos: 0}),
				child(plan.Node_PROJECT, nil, sqlJSONTestInt32(1)),
			),
			message: "update target db.t is missing row-image expression for column v",
		},
		{
			name: "reference beyond the child projection",
			query: sqlJSONDetailQuery(
				update(ref, table(sqlJSONTestColumn("id")), plan.ColRef{RelPos: 0, ColPos: 9}),
				child(plan.Node_PROJECT, nil, sqlJSONTestInt32(1)),
			),
			message: "update target db.t cannot resolve row-image expression for column id",
		},
		{
			name: "negative column position",
			query: sqlJSONDetailQuery(
				update(ref, table(sqlJSONTestColumn("id")), plan.ColRef{RelPos: 0, ColPos: -1}),
				child(plan.Node_PROJECT, nil, sqlJSONTestInt32(1)),
			),
			message: "update target db.t cannot resolve row-image expression for column id",
		},
		{
			name: "nil producer expression",
			query: sqlJSONDetailQuery(
				update(ref, table(sqlJSONTestColumn("id")), plan.ColRef{RelPos: 0, ColPos: 0}),
				child(plan.Node_PROJECT, nil, nil),
			),
			message: "update target db.t cannot resolve row-image expression for column id",
		},
		{
			name: "unknown binding tag",
			query: sqlJSONDetailQuery(
				update(ref, table(sqlJSONTestColumn("id")), plan.ColRef{RelPos: 77, ColPos: 0}),
				child(plan.Node_PROJECT, []int32{42}, sqlJSONTestInt32(1)),
			),
			message: "update target db.t cannot resolve row-image expression for column id",
		},
		{
			// The producer is an ancestor, so its own projection is serialized
			// only after the update; the update must surface the failure.
			name: "unserializable producer expression",
			query: sqlJSONDetailQuery(
				&plan.Node{NodeId: 3, NodeType: plan.Node_PROJECT, Children: []int32{1}, BindingTags: []int32{42}, ProjectList: []*plan.Expr{sqlJSONDetailBadExpr()}},
				update(ref, table(sqlJSONTestColumn("id")), plan.ColRef{RelPos: 42, ColPos: 0}),
				child(plan.Node_PROJECT, nil, sqlJSONTestInt32(1)),
			),
			message: "failed to serialize plan expression",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := BuildSQLJSONPlan(context.Background(), tc.query)
			sqlJSONDetailRequireInvalid(t, data, err, tc.message)
		})
	}

	t.Run("guards without row-image work", func(t *testing.T) {
		b := &sqlJSONPlanBuilder{ctx: context.Background(), bindings: map[int32][]*plan.Node{}}
		for _, upd := range []*plan.UpdateCtx{nil, {}, {TableDef: table(sqlJSONTestColumn("id"))}} {
			got, err := b.sqlJSONUpdateAssignments(&plan.Node{}, upd)
			require.NoError(t, err)
			require.Nil(t, got)
		}
	})
}
