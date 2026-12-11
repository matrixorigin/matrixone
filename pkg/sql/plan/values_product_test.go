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
	"context"
	"fmt"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func TestSingletonLiteralValuesProductPublicPlan(t *testing.T) {
	for _, tc := range []struct {
		name    string
		target  string
		control string
	}{
		{
			name:    "basic",
			target:  "select n_nationkey, s.v from nation cross join (values row(7)) as s(v)",
			control: "select n_nationkey, 7 as v from nation",
		},
		{
			name:    "multiple reordered and repeated columns",
			target:  "select s.b, n_nationkey, s.a, s.b from nation cross join (values row(7,8)) as s(a,b)",
			control: "select 8 as b, n_nationkey, 7 as a, 8 as b from nation",
		},
		{
			name:    "negative literal",
			target:  "select n_nationkey, s.v from nation cross join (values row(-7)) as s(v)",
			control: "select n_nationkey, -7 as v from nation",
		},

		{
			name:    "derived group consumer",
			target:  "select k, v, count(*) as c from (select n_regionkey as k, s.v from nation cross join (values row(7)) as s(v)) q group by k, v",
			control: "select k, v, count(*) as c from (select n_regionkey as k, 7 as v from nation) q group by k, v",
		},
		{
			name:    "hidden order consumer",
			target:  "select n_nationkey from nation cross join (values row(7)) as s(v) order by s.v, n_nationkey",
			control: "select n_nationkey from nation order by n_nationkey",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.target)
			require.NoError(t, err)
			control, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.control)
			require.NoError(t, err)

			nodes := reachableLiteralValuesNodes(target.GetQuery())
			for _, node := range nodes {
				require.NotEqual(t, plan.Node_JOIN, node.NodeType, target.GetQuery().String())
				require.NotEqual(t, plan.Node_VALUE_SCAN, node.NodeType, target.GetQuery().String())
			}
			got, want := GetResultColumnsFromPlan(target), GetResultColumnsFromPlan(control)
			require.Len(t, got, len(want))
			for i := range want {
				require.Equal(t, want[i].Name, got[i].Name)
				require.Equal(t, want[i].Typ, got[i].Typ)
			}
		})
	}
}

func TestSingletonLiteralValuesProductPublicNegativeControls(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"multiple rows", "select n_nationkey, s.v from nation cross join (values row(7), row(8)) as s(v)"},
		{"outer join", "select n_nationkey, s.v from nation left join (values row(7)) as s(v) on true"},
		{"join predicate", "select n_nationkey, s.v from nation join (values row(7)) as s(v) on n_nationkey=s.v"},
		{"null", "select n_nationkey, s.v from nation cross join (values row(null)) as s(v)"},
		{"mixed null", "select n_nationkey, s.a, s.b from nation cross join (values row(7,null)) as s(a,b)"},
		{"null first", "select n_nationkey, s.a, s.b from nation cross join (values row(null,7)) as s(a,b)"},
		{"string", "select n_nationkey, s.v from nation cross join (values row('7')) as s(v)"},
		{"unsigned", "select n_nationkey, s.v from nation cross join (values row(18446744073709551615)) as s(v)"},
		{"nonliteral", "select n_nationkey, s.v from nation cross join (values row(rand())) as s(v)"},
		{"wrapper", "select n_nationkey, q.v from nation cross join (select v from (values row(7)) as s(v) limit 1) as q"},
		{"pushed filter wrapper", "select id, v from (select n_nationkey as id, s.v from nation cross join (values row(7)) as s(v)) q where v=7"},
		{"unobserved", "select n_nationkey from nation cross join (values row(7)) as s(v)"},
		{"dml consumer", "insert into nation(n_nationkey,n_name,n_regionkey,n_comment) select n_nationkey,n_name,s.v,n_comment from nation cross join (values row(7)) as s(v)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			found := false
			for _, node := range reachableLiteralValuesNodes(p.GetQuery()) {
				found = found || node.NodeType == plan.Node_JOIN
			}
			require.True(t, found, p.GetQuery().String())
		})
	}
}

func TestSingletonLiteralValuesProductPreparedParameterFailsClosed(t *testing.T) {
	for _, value := range []any{int64(7), int64(8), nil} {
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
				"select n_nationkey, s.v from nation cross join (values row(?)) as s(v)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			integer := types.T_int64.ToType()
			bound, err := BuildPreparedExecutionPlan(&mock.ctxt, stmt,
				[]PreparedSourceBinding{{Position: 0, Type: integer}},
				[]any{ParamValue{Value: value, SourceType: integer, HasSourceType: true}})
			require.NoError(t, err)

			foundJoin := false
			foundParameter := false
			for _, node := range reachableLiteralValuesNodes(bound.Plan.GetQuery()) {
				foundJoin = foundJoin || node.NodeType == plan.Node_JOIN
				_ = plan.VisitExpressionsInOwner(node, func(expr *plan.Expr) error {
					foundParameter = foundParameter || expr.GetP() != nil
					return nil
				})
			}
			require.True(t, foundJoin, bound.Plan.GetQuery().String())
			require.True(t, foundParameter, bound.Plan.GetQuery().String())
		})
	}
}

func TestSingletonLiteralValuesProductRewriteConsumers(t *testing.T) {
	builder, source := singletonLiteralValuesProductTestBuilder()
	root, changed := builder.eliminateSingletonValuesProducts(4)
	require.True(t, changed)
	require.Equal(t, int32(4), root)
	require.Equal(t, []int32{0}, builder.qry.Nodes[4].Children)

	expressions := builder.qry.Nodes[4].ProjectList
	require.Len(t, expressions, 3)
	for _, expr := range expressions {
		require.Equal(t, int64(7), expr.GetLit().GetI64Val())
		require.Nil(t, expr.GetCol())
		require.Nil(t, expr.GetCorr())
	}
	require.NotSame(t, source, expressions[0])
	require.NotSame(t, expressions[0], expressions[1])
	require.NotSame(t, expressions[0], expressions[2])
	expressions[0].GetLit().Value = &plan.Literal_I64Val{I64Val: 99}
	require.Equal(t, int64(7), expressions[1].GetLit().GetI64Val())
	require.Equal(t, int64(7), expressions[2].GetLit().GetI64Val())
	require.Equal(t, int64(7), source.GetLit().GetI64Val())

	secondRoot, changed := builder.eliminateSingletonValuesProducts(root)
	require.False(t, changed)
	require.Equal(t, root, secondRoot)
}

func TestSingletonLiteralValuesProductPreservesPartitionTopNWithTies(t *testing.T) {
	for _, tc := range []struct {
		name     string
		function string
		withTies bool
	}{
		{name: "rank retains peers", function: "rank", withTies: true},
		{name: "row number remains bounded", function: "row_number", withTies: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := fmt.Sprintf(`select o_custkey, o_orderkey, v, rn from (
				select o_custkey, o_orderkey, s.v,
				       %s() over (partition by o_custkey order by o_orderkey) as rn
				from orders cross join (values row(7)) as s(v)
			) ranked where rn <= 1`, tc.function)
			result, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
			require.NoError(t, err)
			nodes := reachableLiteralValuesNodes(result.GetQuery())
			var partition *plan.Node
			for _, node := range nodes {
				require.NotEqual(t, plan.Node_JOIN, node.NodeType, result.GetQuery().String())
				require.NotEqual(t, plan.Node_VALUE_SCAN, node.NodeType, result.GetQuery().String())
				if node.NodeType == plan.Node_PARTITION && node.Limit != nil {
					partition = node
				}
			}
			require.NotNil(t, partition, result.GetQuery().String())
			require.Equal(t, tc.withTies, partition.PartitionTopNWithTies)
			require.Equal(t, uint64(1), partition.Limit.GetLit().GetU64Val())
		})
	}
}

func TestSingletonLiteralValuesProductPreservesResultColumnMetadata(t *testing.T) {
	// The rewrite republishes changed nodes from a DeepCopyQuery trial. The
	// expression copier must keep the bound table/database names on ordinary
	// columns, otherwise GetResultColumnsFromPlan substitutes the physical
	// table name for the user alias. The alias deliberately differs from the
	// physical table name, and the control plan keeps the same projection
	// without triggering the rewrite, so equal rows alone would not settle
	// the comparison - only the published column metadata does.
	target, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		`select z.n_nationkey, s.v from nation z cross join (values row(7)) as s(v)`)
	require.NoError(t, err)

	control, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		`select z.n_nationkey, 7 as v from nation z`)
	require.NoError(t, err)

	for _, node := range reachableLiteralValuesNodes(target.GetQuery()) {
		require.NotEqual(t, plan.Node_JOIN, node.NodeType, target.GetQuery().String())
		require.NotEqual(t, plan.Node_VALUE_SCAN, node.NodeType, target.GetQuery().String())
	}

	targetColumns := GetResultColumnsFromPlan(target)
	controlColumns := GetResultColumnsFromPlan(control)
	require.Len(t, targetColumns, len(controlColumns))
	for idx, column := range targetColumns {
		require.Equal(t, controlColumns[idx].Name, column.Name)
		require.Equal(t, controlColumns[idx].TblName, column.TblName, "column %d lost its bound alias", idx)
		require.Equal(t, controlColumns[idx].DbName, column.DbName, "column %d lost its bound database", idx)
	}
	require.Equal(t, "z", targetColumns[0].TblName)
}

func TestSingletonLiteralValuesProductPublishPreservesUntouchedExpressions(t *testing.T) {
	builder, _ := singletonLiteralValuesProductTestBuilder()
	untouched := GetColExpr(plan.Type{Id: int32(types.T_int64), NotNullable: true}, 10, 0)
	untouched.GetCol().TblName = "z"
	untouched.GetCol().DbName = "tpch"
	builder.qry.Nodes[4].ProjectList = append(builder.qry.Nodes[4].ProjectList, untouched)

	root, changed := builder.eliminateSingletonValuesProducts(4)
	require.True(t, changed)
	require.Equal(t, int32(4), root)

	published := builder.qry.Nodes[4]
	require.Len(t, published.ProjectList, 4)
	// Substituted slots republish the literal payload.
	for _, idx := range []int{0, 1, 2} {
		require.Equal(t, int64(7), published.ProjectList[idx].GetLit().GetI64Val())
		require.Nil(t, published.ProjectList[idx].GetCol())
	}
	// The untouched slot keeps the original bound names instead of the
	// lossy trial copy, so result-column metadata keeps the user alias.
	require.True(t, proto.Equal(untouched, published.ProjectList[3]))
	require.Equal(t, "z", published.ProjectList[3].GetCol().GetTblName())
	require.Equal(t, "tpch", published.ProjectList[3].GetCol().GetDbName())
}

func TestSingletonLiteralValuesProductRewriteFailsClosed(t *testing.T) {
	upperJoin := func(joinType plan.Node_JoinType) func(*plan.Query) {
		return func(query *plan.Query) {
			query.Nodes = append(query.Nodes, &plan.Node{
				NodeId: 5, NodeType: plan.Node_JOIN, JoinType: joinType, Children: []int32{4, 0},
				OnList: []*plan.Expr{GetColExpr(query.Nodes[4].ProjectList[0].Typ, 9, 0)},
			})
			query.Steps = []int32{5}
		}
	}
	for _, tc := range []struct {
		name   string
		root   int32
		mutate func(*plan.Query)
	}{
		{
			name: "positional dedup consumer",
			mutate: func(query *plan.Query) {
				query.Nodes[4].DedupJoinCtx = &plan.DedupJoinCtx{OldColList: []plan.ColRef{{RelPos: 9, ColPos: 0}}}
			},
		},
		{
			name: "dml expression consumer",
			mutate: func(query *plan.Query) {
				query.Nodes[4].InsertCtx = &plan.InsertCtx{}
			},
		},
		{name: "mark join consumer", root: 5, mutate: upperJoin(plan.Node_MARK)},
		{name: "asof join consumer", root: 5, mutate: upperJoin(plan.Node_ASOF)},
		{name: "asof left join consumer", root: 5, mutate: upperJoin(plan.Node_ASOF_LEFT)},
		{
			name: "operator expression protocol",
			mutate: func(query *plan.Query) {
				query.Nodes[4].PhysicalEqualityKeyList = []*plan.Expr{
					GetColExpr(query.Nodes[4].ProjectList[0].Typ, 9, 0),
				}
			},
		},
		{
			name: "positional lock consumer",
			mutate: func(query *plan.Query) {
				query.Nodes[4].LockTargets = []*plan.LockTarget{{PrimaryColRelPos: 9}}
			},
		},
		{
			name: "unsupported limit consumer",
			mutate: func(query *plan.Query) {
				query.Nodes[4].Limit = GetColExpr(query.Nodes[4].ProjectList[0].Typ, 9, 0)
			},
		},
		{
			name: "unknown expression protocol",
			mutate: func(query *plan.Query) {
				query.Nodes[4].ProjectList = append(query.Nodes[4].ProjectList, &plan.Expr{
					Typ: query.Nodes[4].ProjectList[0].Typ,
					Expr: &plan.Expr_Dependent{Dependent: &plan.DependentExpr{
						Inputs: []*plan.Expr{GetColExpr(query.Nodes[4].ProjectList[0].Typ, 9, 0)},
					}},
				})
			},
		},
		{
			name: "stray deleted scan binding",
			mutate: func(query *plan.Query) {
				query.Nodes[4].ProjectList = append(query.Nodes[4].ProjectList,
					GetColExpr(query.Nodes[4].ProjectList[0].Typ, 12, 0))
			},
		},
		{
			name: "consumer type mismatch",
			mutate: func(query *plan.Query) {
				query.Nodes[4].ProjectList[0].Typ.Id = int32(types.T_int32)
			},
		},
		{
			name: "prepared consumer metadata",
			mutate: func(query *plan.Query) {
				query.Nodes[4].ProjectList[0].PreparedNumeric = &plan.PreparedNumericMetadata{}
			},
		},
		{
			name: "shared candidate",
			mutate: func(query *plan.Query) {
				query.Steps = append(query.Steps, 3)
			},
		},
		{
			name: "multiple rows",
			mutate: func(query *plan.Query) {
				row := query.Nodes[1].RowsetData.Cols[0].Data[0]
				query.Nodes[1].RowsetData.Cols[0].Data = append(query.Nodes[1].RowsetData.Cols[0].Data, row)
			},
		},
		{
			name: "null",
			mutate: func(query *plan.Query) {
				literal := query.Nodes[1].RowsetData.Cols[0].Data[0].Expr.GetLit()
				literal.Isnull = true
				literal.Value = nil
			},
		},
		{
			name: "outer join",
			mutate: func(query *plan.Query) {
				query.Nodes[3].JoinType = plan.Node_LEFT
			},
		},
		{
			name: "join predicate",
			mutate: func(query *plan.Query) {
				query.Nodes[3].OnList = []*plan.Expr{GetColExpr(query.Nodes[4].ProjectList[0].Typ, 9, 0)}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, _ := singletonLiteralValuesProductTestBuilder()
			tc.mutate(builder.qry)
			before := DeepCopyQuery(builder.qry)
			rootID := tc.root
			if rootID == 0 {
				rootID = 4
			}
			root, changed := builder.eliminateSingletonValuesProducts(rootID)
			require.False(t, changed)
			require.Equal(t, rootID, root)
			require.True(t, proto.Equal(before, builder.qry), builder.qry.String())
		})
	}
}

func singletonLiteralValuesProductTestBuilder() (*QueryBuilder, *plan.Expr) {
	integer := plan.Type{Id: int32(types.T_int64), NotNullable: true}
	literal := &plan.Expr{
		Typ: integer,
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_I64Val{I64Val: 7},
		}},
	}
	column := func() *plan.Expr {
		return GetColExpr(integer, 9, 0)
	}
	query := &plan.Query{
		Steps: []int32{4},
		Nodes: []*plan.Node{
			{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{10}},
			{
				NodeId: 1, NodeType: plan.Node_VALUE_SCAN, BindingTags: []int32{12}, NotCacheable: true, Uuid: []byte{1},
				TableDef:   &plan.TableDef{Cols: []*plan.ColDef{{Typ: integer}}},
				RowsetData: &plan.RowsetData{Cols: []*plan.ColData{{Data: []*plan.RowsetExpr{{Expr: literal}}}}},
			},
			{
				NodeId: 2, NodeType: plan.Node_PROJECT, Children: []int32{1}, BindingTags: []int32{9},
				ProjectList: []*plan.Expr{GetColExpr(integer, 12, 0)},
			},
			{NodeId: 3, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 2}},
			{
				NodeId: 4, NodeType: plan.Node_PROJECT, Children: []int32{3},
				ProjectList: []*plan.Expr{column(), column(), {
					Typ:  integer,
					Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 9, ColPos: 0, Depth: 1}},
				}},
			},
		},
	}
	return &QueryBuilder{qry: query}, literal
}

func reachableLiteralValuesNodes(query *plan.Query) []*plan.Node {
	if query == nil {
		return nil
	}
	visited := make(map[int32]bool)
	var nodes []*plan.Node
	var visit func(int32)
	visit = func(id int32) {
		if id < 0 || int(id) >= len(query.Nodes) || visited[id] || query.Nodes[id] == nil {
			return
		}
		visited[id] = true
		node := query.Nodes[id]
		nodes = append(nodes, node)
		for _, child := range node.Children {
			visit(child)
		}
	}
	for _, step := range query.Steps {
		visit(step)
	}
	return nodes
}

func TestSingletonValuesProductPublishIsAtomic(t *testing.T) {
	// A later changed node can reject restoration after an earlier one was
	// already validated. Publishing must stay all-or-nothing: the caller
	// treats a rejected rewrite as not happened, so a half-published plan
	// would silently mix trial payloads into the original graph.
	typ := plan.Type{Id: int32(types.T_int64), NotNullable: true}
	originalFirst := GetColExpr(typ, 1, 0)
	original := &plan.Query{Nodes: []*plan.Node{
		{NodeId: 0, ProjectList: []*plan.Expr{originalFirst}},
		{NodeId: 1, ProjectList: []*plan.Expr{GetColExpr(typ, 2, 0)}},
	}}
	trial := &plan.Query{Nodes: []*plan.Node{
		{NodeId: 0, ProjectList: []*plan.Expr{GetColExpr(typ, 11, 0)}},
		// Two expressions against the original one make the paired walk
		// diverge, so restoring this node fails.
		{NodeId: 1, ProjectList: []*plan.Expr{GetColExpr(typ, 12, 0), GetColExpr(typ, 13, 0)}},
	}}

	require.False(t, publishSingletonValuesProductRewrite(
		original, trial, map[int32]struct{}{0: {}, 1: {}}, nil))
	require.Same(t, originalFirst, original.Nodes[0].ProjectList[0])
	require.Equal(t, int32(1), original.Nodes[0].ProjectList[0].GetCol().RelPos)
	require.Len(t, original.Nodes[1].ProjectList, 1)
}

func TestSingletonValuesProductPublishRestoresThenPublishes(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int64), NotNullable: true}
	untouched := GetColExpr(typ, 1, 0)
	untouched.GetCol().TblName = "z"
	original := &plan.Query{Nodes: []*plan.Node{
		{NodeId: 0, ProjectList: []*plan.Expr{untouched, GetColExpr(typ, 2, 0)}},
	}}
	trialPayload := GetColExpr(typ, 12, 0)
	trial := &plan.Query{Nodes: []*plan.Node{
		{NodeId: 0, ProjectList: []*plan.Expr{GetColExpr(typ, 11, 0), trialPayload}},
	}}
	replaced := map[*plan.Expr]struct{}{trialPayload: {}}

	require.True(t, publishSingletonValuesProductRewrite(
		original, trial, map[int32]struct{}{0: {}}, replaced))
	published := original.Nodes[0]
	require.Len(t, published.ProjectList, 2)
	// The untouched slot is restored from the original expression before
	// publishing, keeping the bound names the copier would have dropped.
	require.Equal(t, "z", published.ProjectList[0].GetCol().GetTblName())
	require.Equal(t, int32(1), published.ProjectList[0].GetCol().RelPos)
	// The substituted slot keeps the trial payload.
	require.Same(t, trialPayload, published.ProjectList[1])
}

func TestSingletonValuesProductRestoreRejectsSharedOrderBySpec(t *testing.T) {
	// A sort whose two entries share one OrderBySpec is visited once on
	// the original (the walk deduplicates non-expression pointers) but
	// twice on the deep-copied trial, so the paired walk diverges and the
	// restoration fails closed.
	typ := plan.Type{Id: int32(types.T_int64), NotNullable: true}
	spec := &plan.OrderBySpec{Expr: GetColExpr(typ, 1, 0)}
	original := &plan.Node{OrderBy: []*plan.OrderBySpec{spec, spec}}
	trial := &plan.Node{OrderBy: []*plan.OrderBySpec{
		{Expr: GetColExpr(typ, 11, 0)},
		{Expr: GetColExpr(typ, 12, 0)},
	}}
	require.False(t, restoreSingletonValuesProductUntouchedExpressions(original, trial, nil))
}
