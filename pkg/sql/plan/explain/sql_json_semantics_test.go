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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	planpkg "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

// sqlJSONSemanticsOptimize runs parse, bind and optimize (including constant
// folding) for one statement against the mock TPC-H catalog.
func sqlJSONSemanticsOptimize(t *testing.T, sql string) *plan.Query {
	t.Helper()
	stmt, err := mysql.ParseOne(context.Background(), sql, 1)
	require.NoError(t, err)
	compiler := planpkg.NewMockCompilerContext(true)
	compiler.GetProcess().GetSessionInfo().TimeZone = time.UTC
	query, err := planpkg.NewBaseOptimizer(compiler).Optimize(stmt, false)
	require.NoError(t, err)
	return query
}

func sqlJSONSemanticsGraph(t *testing.T, query *plan.Query) sqlJSONMatrixOne {
	t.Helper()
	data, err := BuildSQLJSONPlan(context.Background(), query)
	require.NoError(t, err)
	var doc struct {
		MatrixOne sqlJSONMatrixOne `json:"matrixone"`
	}
	require.NoError(t, json.Unmarshal(data, &doc))
	return doc.MatrixOne
}

func sqlJSONSemanticsNodes(t *testing.T, sql string) []sqlJSONNode {
	t.Helper()
	return sqlJSONSemanticsGraph(t, sqlJSONSemanticsOptimize(t, sql)).Nodes
}

func sqlJSONSemanticsFilters(nodes []sqlJSONNode) string {
	filters := make([]string, 0, len(nodes))
	for _, node := range nodes {
		filters = append(filters, node.Filter)
	}
	return strings.Join(filters, "\n")
}

func sqlJSONSemanticsCountLiteralVectors(query *plan.Query) int {
	var count int
	var visit func(*plan.Expr)
	visit = func(e *plan.Expr) {
		if e == nil {
			return
		}
		if e.GetVec() != nil {
			count++
		}
		if f := e.GetF(); f != nil {
			for _, arg := range f.Args {
				visit(arg)
			}
		}
		if l := e.GetList(); l != nil {
			for _, arg := range l.List {
				visit(arg)
			}
		}
	}
	for _, node := range query.Nodes {
		for _, e := range node.FilterList {
			visit(e)
		}
		for _, e := range node.ProjectList {
			visit(e)
		}
	}
	return count
}

func sqlJSONSemanticsNodeOfType(t *testing.T, query *plan.Query, typ plan.Node_NodeType) *plan.Node {
	t.Helper()
	var found *plan.Node
	for _, node := range query.Nodes {
		if node.NodeType == typ {
			require.Nil(t, found, "expected exactly one %s node", typ)
			found = node
		}
	}
	require.NotNil(t, found, "public SQL must reach %s", typ)
	return found
}

func sqlJSONSemanticsNodeByID(t *testing.T, graph sqlJSONMatrixOne, id int32) sqlJSONNode {
	t.Helper()
	for _, node := range graph.Nodes {
		if node.ID == fmt.Sprint(id) {
			return node
		}
	}
	t.Fatalf("node %d is missing from the JSON graph", id)
	return sqlJSONNode{}
}

func TestSQLJSONPlannerLiteralVectorDifferentials(t *testing.T) {
	// On 4.2-dev only an IN list against a bare column folds into a typed
	// LiteralVec (an IN over an expression is rewritten into ORs), so each row
	// compares a column of the type under test.
	for _, tc := range []struct {
		name, from, column, first, second, wantFirst, wantSecond string
	}{
		{"timestamp_seconds", "constraint_test.t_on_update", "updated_at",
			"'2024-01-02 03:04:05', '2024-02-01'", "'2024-01-02 03:04:06', '2024-02-01'",
			"2024-01-02 03:04:05", "2024-01-02 03:04:06"},
		{"date_days", "lineitem", "l_shipdate",
			"'2024-01-02', '2024-02-01'", "'2024-01-03', '2024-02-01'",
			"2024-01-02", "2024-01-03"},
		{"decimal_scale", "lineitem", "l_extendedprice",
			"cast(1.20 as decimal(15,2)), cast(12.00 as decimal(15,2))",
			"cast(1.21 as decimal(15,2)), cast(12.00 as decimal(15,2))", "1.20", "1.21"},
		{"string_boundaries", "nation", "n_name", "'a b', 'c'", "'a', 'b c'", `"a b"`, `"b c"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			render := func(list string) string {
				query := sqlJSONSemanticsOptimize(t, fmt.Sprintf("select %s from %s where %s in (%s)", tc.column, tc.from, tc.column, list))
				require.Positive(t, sqlJSONSemanticsCountLiteralVectors(query), "SQL must reach the folded LiteralVec path")
				return sqlJSONSemanticsFilters(sqlJSONSemanticsGraph(t, query).Nodes)
			}
			a, b := render(tc.first), render(tc.second)
			require.NotEqual(t, a, b)
			require.Contains(t, a, tc.wantFirst)
			require.Contains(t, b, tc.wantSecond)
			require.Contains(t, a, " in ([", "complete JSON rendering brackets the folded list")
		})
	}
}

func TestSQLJSONPlannerLiteralVectorBeyondDisplayLimit(t *testing.T) {
	values := make([]string, 17)
	for i := range values {
		values[i] = fmt.Sprint(i + 1)
	}
	sql := func() string {
		return "select n_name from nation where n_nationkey in (" + strings.Join(values, ",") + ")"
	}
	first := sqlJSONSemanticsOptimize(t, sql())
	require.Positive(t, sqlJSONSemanticsCountLiteralVectors(first), "SQL must reach the folded LiteralVec path")
	a := sqlJSONSemanticsFilters(sqlJSONSemanticsGraph(t, first).Nodes)
	values[16] = "18"
	b := sqlJSONSemanticsFilters(sqlJSONSemanticsNodes(t, sql()))
	require.NotEqual(t, a, b, "JSON keeps the 17th value, so changing it changes the document")
	require.Contains(t, a, "17")
	require.Contains(t, b, "18")
	require.NotContains(t, a, "values")

	buffer := NewExplainDataBuffer()
	require.NoError(t, NewExplainQueryImpl(first).ExplainPlan(context.Background(), buffer, NewExplainDefaultOptions()))
	require.Contains(t, buffer.ToString(), "... 17 values", "text EXPLAIN keeps its display limit")
}

func TestSQLJSONPlannerAggregateDistinctControls(t *testing.T) {
	agg := func(distinct string) string {
		query := sqlJSONSemanticsOptimize(t, "select sum("+distinct+" n_regionkey), sum(n_nationkey) from nation")
		node := sqlJSONSemanticsNodeOfType(t, query, plan.Node_AGG)
		return sqlJSONSemanticsNodeByID(t, sqlJSONSemanticsGraph(t, query), node.NodeId).Aggregate
	}
	a, b := agg("distinct"), agg("")
	require.Contains(t, a, "sum(DISTINCT ")
	require.NotContains(t, b, "DISTINCT")
	require.Equal(t, strings.ReplaceAll(a, "DISTINCT ", ""), b)

	grouped := agg("distinct")
	require.Contains(t, grouped, "sum(", "the non-DISTINCT control remains in the same aggregate node")
	require.Equal(t, 1, strings.Count(grouped, "DISTINCT"))
}

func TestSQLJSONPlannerSampleControls(t *testing.T) {
	sample := func(group, expr string) sqlJSONNode {
		query := sqlJSONSemanticsOptimize(t, "select "+group+", sample("+expr+", 2 rows) from nation group by "+group)
		node := sqlJSONSemanticsNodeOfType(t, query, plan.Node_SAMPLE)
		return sqlJSONSemanticsNodeByID(t, sqlJSONSemanticsGraph(t, query), node.NodeId)
	}
	first := sample("n_regionkey", "n_nationkey + 1")
	otherGroup := sample("n_name", "n_nationkey + 1")
	otherExpr := sample("n_regionkey", "n_nationkey + 2")
	require.Contains(t, first.GroupBy, "n_regionkey")
	require.NotEqual(t, first.GroupBy, otherGroup.GroupBy)
	require.NotEqual(t, first.Aggregate, otherExpr.Aggregate)
	require.Contains(t, first.Aggregate, "+ 1")
	require.Contains(t, otherExpr.Aggregate, "+ 2")
	require.Equal(t, []string{"sample_rows=2", "sample_using_row=false"}, first.Expressions)
}

func TestSQLJSONPlannerSamplePolicyDifferentials(t *testing.T) {
	for _, tc := range []struct {
		policy string
		want   []string
	}{
		{"1 rows", []string{"sample_rows=1", "sample_using_row=false"}},
		{"100 rows", []string{"sample_rows=100", "sample_using_row=false"}},
		{"1 rows, 'row'", []string{"sample_rows=1", "sample_using_row=true"}},
		{"12.5 percent", []string{"sample_percent=12.5", "sample_using_row=true"}},
	} {
		t.Run(tc.policy, func(t *testing.T) {
			query := sqlJSONSemanticsOptimize(t, "select sample(n_nationkey, "+tc.policy+") from nation")
			node := sqlJSONSemanticsNodeOfType(t, query, plan.Node_SAMPLE)
			require.Equal(t, tc.want, sqlJSONSemanticsNodeByID(t, sqlJSONSemanticsGraph(t, query), node.NodeId).Expressions)
		})
	}
}

func TestSQLJSONPlannerVectorLiteral(t *testing.T) {
	for _, value := range []string{"[1,1,1]", "[2,2,2]"} {
		t.Run(value, func(t *testing.T) {
			query := sqlJSONSemanticsOptimize(t, "select cast('"+value+"' as vecf32(3))")
			var found bool
			var rendered string
			for _, node := range query.Nodes {
				for _, expr := range node.ProjectList {
					lit := expr.GetLit()
					if lit == nil {
						continue
					}
					if v, ok := lit.Value.(*plan.Literal_VecVal); ok {
						found = true
						require.Len(t, v.VecVal, 12, "three float32 values")
						text, err := sqlJSONExpr(context.Background(), expr, &ExplainOptions{Format: EXPLAIN_FORMAT_JSON})
						require.NoError(t, err)
						require.Equal(t, fmt.Sprintf("0x%X", []byte(v.VecVal)), text)
						rendered = text
					}
				}
			}
			require.True(t, found, "optimizer must construct Literal_VecVal, not a synthetic literal")
			var projected []string
			for _, node := range sqlJSONSemanticsGraph(t, query).Nodes {
				projected = append(projected, node.Projection...)
			}
			require.Contains(t, projected, rendered)
		})
	}
}

func TestSQLJSONPlannerRecursiveUnionMode(t *testing.T) {
	for _, tc := range []struct {
		union, mode string
		distinct    bool
	}{{"union", "DISTINCT", true}, {"union all", "ALL", false}} {
		t.Run(tc.mode, func(t *testing.T) {
			query := sqlJSONSemanticsOptimize(t, "with recursive r(n) as (select 1 "+tc.union+" select n+1 from r where n<10) select * from r")
			recursive := sqlJSONSemanticsNodeOfType(t, query, plan.Node_RECURSIVE_CTE)
			require.Equal(t, tc.distinct, recursive.RecursiveUnionDistinct)
			graph := sqlJSONSemanticsGraph(t, query)
			node := sqlJSONSemanticsNodeByID(t, graph, recursive.NodeId)
			require.Contains(t, node.Expressions, "recursive_union_mode="+tc.mode)
			require.Equal(t, recursive.SourceStep, node.SourceSteps)
			ids := make(map[string]bool, len(graph.Nodes))
			for _, n := range graph.Nodes {
				ids[n.ID] = true
			}
			for _, edge := range graph.Edges {
				require.True(t, ids[edge.From] && ids[edge.To], "edge %v must connect serialized nodes", edge)
			}
			for _, step := range graph.Steps {
				require.True(t, ids[step.Root], "step %d root must be serialized", step.Step)
			}
		})
	}
	for _, node := range sqlJSONSemanticsNodes(t, "with c as (select n_name from nation) select * from c") {
		for _, expr := range node.Expressions {
			require.NotContains(t, expr, "recursive_union_mode=", "a non-recursive CTE has no union mode")
		}
	}
}

func TestSQLJSONPlannerFillRoles(t *testing.T) {
	for _, mode := range []string{"prev", "next", "linear", "value, 7", "value, 8"} {
		t.Run(mode, func(t *testing.T) {
			logicPlan, err := buildOneStmt(planpkg.NewMockOptimizer(false), t,
				"select c from (select _wstart as a, max(val) as b, min(val) as c from "+twTable+" interval(updated_at, 5, second) fill("+mode+")) x")
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			var fill *plan.Node
			for _, node := range reachablePlanNodes(query) {
				if node.NodeType == plan.Node_FILL {
					fill = node
				}
			}
			require.NotNil(t, fill, "public SQL must reach FILL")
			require.Len(t, fill.AggList, 1)
			require.Equal(t, "min", fill.AggList[0].GetF().Func.ObjName)

			node := sqlJSONSemanticsNodeByID(t, sqlJSONSemanticsGraph(t, query), fill.NodeId)
			require.Len(t, node.Expressions, 1+len(fill.AggList)+len(fill.FillVal))
			require.Equal(t, "fill_type="+strings.ToUpper(strings.Split(mode, ",")[0]), node.Expressions[0])
			require.Contains(t, node.Expressions[1], "fill_target[0]=min(")
			require.NotContains(t, strings.Join(node.Expressions, "\n"), "max(", "pruned aggregates are not fill targets")
			if mode == "linear" {
				require.Len(t, fill.FillVal, 1)
				require.Contains(t, node.Expressions[2], "fill_value[0]=")
			}
			if strings.HasPrefix(mode, "value") {
				require.Contains(t, node.Expressions[2], "fill_value[0]=")
				require.Contains(t, node.Expressions[2], strings.TrimSpace(strings.Split(mode, ",")[1]))
			}
		})
	}
}

func TestSQLJSONFillBoundaryRoles(t *testing.T) {
	for _, mode := range []plan.Node_FillType{plan.Node_NONE, plan.Node_NULL, plan.Node_PREV, plan.Node_NEXT, plan.Node_VALUE, plan.Node_LINEAR} {
		t.Run(mode.String(), func(t *testing.T) {
			node := &plan.Node{NodeType: plan.Node_FILL, FillType: mode, AggList: []*plan.Expr{sqlJSONTestInt32(1), sqlJSONTestInt32(2)}, FillVal: []*plan.Expr{sqlJSONTestInt32(7)}}
			graph := sqlJSONSemanticsGraph(t, &plan.Query{Nodes: []*plan.Node{node}, Steps: []int32{0}})
			require.Equal(t, []string{"fill_type=" + mode.String(), "fill_target[0]=1", "fill_target[1]=2", "fill_value[0]=7"}, graph.Nodes[0].Expressions)
		})
	}
	for _, node := range []*plan.Node{
		{NodeType: plan.Node_FILL, FillType: plan.Node_FillType(99)},
		{NodeType: plan.Node_FILL, AggList: []*plan.Expr{nil}},
		{NodeType: plan.Node_FILL, FillVal: []*plan.Expr{nil}},
	} {
		data, err := BuildSQLJSONPlan(context.Background(), &plan.Query{Nodes: []*plan.Node{node}, Steps: []int32{0}})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
		require.Empty(t, data)
	}
}

func TestExplainPlanOptionsBufferAndJSONErrors(t *testing.T) {
	query := sqlJSONSemanticsOptimize(t, "select n_name from nation where n_nationkey > 1")
	jsonOptions := func() *ExplainOptions {
		options := NewExplainDefaultOptions()
		options.Format = EXPLAIN_FORMAT_JSON
		return options
	}

	t.Run("nil options default to text", func(t *testing.T) {
		buffer := NewExplainDataBuffer()
		require.NoError(t, NewExplainQueryImpl(query).ExplainPlan(context.Background(), buffer, nil))
		text := buffer.ToString()
		require.Contains(t, text, "Table Scan on")
		require.False(t, json.Valid([]byte(text)), "default output is the text plan, not a JSON document")
	})
	t.Run("nil buffer is rejected", func(t *testing.T) {
		for _, options := range []*ExplainOptions{nil, jsonOptions()} {
			err := NewExplainQueryImpl(query).ExplainPlan(context.Background(), nil, options)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Contains(t, err.Error(), "explain data buffer is nil")
		}
	})
	t.Run("json serialization errors propagate and leave the buffer untouched", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			query   *plan.Query
			message string
		}{
			{"nil plan", nil, "query plan is nil"},
			{"malformed plan", &plan.Query{Steps: []int32{3}}, "plan step 0 references node 3"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				buffer := NewExplainDataBuffer()
				err := NewExplainQueryImpl(tc.query).ExplainPlan(context.Background(), buffer, jsonOptions())
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
				require.Contains(t, err.Error(), tc.message)
				require.Empty(t, buffer.Lines)
			})
		}
	})
	t.Run("json output is the planner graph", func(t *testing.T) {
		buffer := NewExplainDataBuffer()
		require.NoError(t, NewExplainQueryImpl(query).ExplainPlan(context.Background(), buffer, jsonOptions()))
		require.Len(t, buffer.Lines, 1)
		var doc struct {
			MatrixOne sqlJSONMatrixOne `json:"matrixone"`
		}
		require.NoError(t, json.Unmarshal([]byte(buffer.Lines[0]), &doc))
		scan := sqlJSONSemanticsNodeOfType(t, query, plan.Node_TABLE_SCAN)
		node := sqlJSONSemanticsNodeByID(t, doc.MatrixOne, scan.NodeId)
		require.Equal(t, "Table Scan", node.Operator)
		require.Contains(t, node.Filter, "n_nationkey > 1")
	})
}
