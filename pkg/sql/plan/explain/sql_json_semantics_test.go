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

package explain

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	planpkg "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestSQLJSONPlannerLiteralVectorDifferentials(t *testing.T) {
	// Exercise parse, bind, optimize and constant-fold before rendering. The
	// typed assertion ensures the public SQL actually reaches LiteralVec.
	for _, tc := range []struct {
		name, column, first, second, wantFirst, wantSecond string
	}{
		{"datetime_microseconds", "cast(n_name as datetime(6))",
			"cast('2024-01-02 03:04:05.123456' as datetime(6)), cast('2024-02-01' as datetime(6))",
			"cast('2024-01-02 03:04:05.123457' as datetime(6)), cast('2024-02-01' as datetime(6))",
			"03:04:05.123456", "03:04:05.123457"},
		{"timestamp_microseconds", "cast(n_name as timestamp(6))",
			"cast('2024-01-02 03:04:05.123456' as timestamp(6)), cast('2024-02-01' as timestamp(6))",
			"cast('2024-01-02 03:04:05.123457' as timestamp(6)), cast('2024-02-01' as timestamp(6))",
			"03:04:05.123456", "03:04:05.123457"},
		{"decimal_scale", "cast(n_nationkey as decimal(10,2))",
			"cast(1.20 as decimal(10,2)), cast(12.00 as decimal(10,2))",
			"cast(1.21 as decimal(10,2)), cast(12.00 as decimal(10,2))", "1.20", "1.21"},
		{"string_boundaries", "n_name", "'a b', 'c'", "'a', 'b c'", `"a b"`, `"b c"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			render := func(list string) string {
				sql := fmt.Sprintf("select n_name from nation where %s in (%s)", tc.column, list)
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				compiler := planpkg.NewMockCompilerContext(true, testutil.NewPlanProcess(t))
				compiler.GetProcess().GetSessionInfo().TimeZone = time.UTC
				query, err := planpkg.NewBaseOptimizer(compiler).Optimize(stmt, false, nil)
				require.NoError(t, err)
				var vectors int
				var visit func(*plan.Expr)
				visit = func(e *plan.Expr) {
					if e == nil {
						return
					}
					if e.GetVec() != nil {
						vectors++
					}
					if f := e.GetF(); f != nil {
						for _, a := range f.Args {
							visit(a)
						}
					}
					if l := e.GetList(); l != nil {
						for _, a := range l.List {
							visit(a)
						}
					}
				}
				for _, n := range query.Nodes {
					for _, e := range n.FilterList {
						visit(e)
					}
					for _, e := range n.ProjectList {
						visit(e)
					}
				}
				require.Positive(t, vectors, "SQL must reach the folded LiteralVec path")
				data, err := BuildSQLJSONPlan(t.Context(), query)
				require.NoError(t, err)
				var document struct {
					MatrixOne sqlJSONMatrixOne `json:"matrixone"`
				}
				require.NoError(t, json.Unmarshal(data, &document))
				filters := make([]string, 0, len(document.MatrixOne.Nodes))
				for _, n := range document.MatrixOne.Nodes {
					filters = append(filters, n.Filter)
				}
				return strings.Join(filters, "\n")
			}
			a, b := render(tc.first), render(tc.second)
			require.NotEqual(t, a, b)
			require.Contains(t, a, tc.wantFirst)
			require.Contains(t, b, tc.wantSecond)
		})
	}
}

func TestSQLJSONPlannerLiteralVectorBeyondDisplayLimit(t *testing.T) {
	values := make([]string, 17)
	for i := range values {
		values[i] = fmt.Sprint(i + 1)
	}
	render := func() string {
		nodes := buildPlannerSQLJSONNodes(t, "select n_name from nation where n_nationkey in ("+strings.Join(values, ",")+")")
		filters := make([]string, 0, len(nodes))
		for _, n := range nodes {
			filters = append(filters, n.Filter)
		}
		return strings.Join(filters, "\n")
	}
	a := render()
	values[16] = "18"
	b := render()
	require.NotEqual(t, a, b)
	require.Contains(t, a, "17")
	require.Contains(t, b, "18")
	require.NotContains(t, a, "... 17 values")
}

func TestSQLJSONPlannerAggregateDistinctControls(t *testing.T) {
	agg := func(distinct string) string {
		nodes := buildPlannerSQLJSONNodes(t, "select sum("+distinct+" n_regionkey), sum(n_nationkey) from nation")
		for _, n := range nodes {
			if n.Aggregate != "" {
				return n.Aggregate
			}
		}
		t.Fatal("aggregate node missing")
		return ""
	}
	a, b := agg("distinct"), agg("")
	require.Contains(t, a, "DISTINCT")
	require.NotContains(t, b, "DISTINCT")
	require.Equal(t, strings.ReplaceAll(a, "DISTINCT ", ""), b)
}

func TestSQLJSONPlannerSampleControls(t *testing.T) {
	sample := func(group, expr string) sqlJSONNode {
		nodes := buildPlannerSQLJSONNodes(t, "select "+group+", sample("+expr+", 2 rows) from nation group by "+group)
		for _, n := range nodes {
			if strings.Contains(strings.ToLower(n.Operator), "sample") {
				return n
			}
		}
		t.Fatal("sample node missing")
		return sqlJSONNode{}
	}
	first := sample("n_regionkey", "n_nationkey + 1")
	otherGroup := sample("n_name", "n_nationkey + 1")
	otherExpr := sample("n_regionkey", "n_nationkey + 2")
	require.NotEqual(t, first.GroupBy, otherGroup.GroupBy)
	require.NotEqual(t, first.Aggregate, otherExpr.Aggregate)
	require.Contains(t, first.Aggregate, "+ 1")
	require.Contains(t, otherExpr.Aggregate, "+ 2")
}

func TestSQLJSONPlannerSamplePolicyDifferentials(t *testing.T) {
	for _, tc := range []struct {
		policy, count, mode string
	}{
		{"1 rows", "sample_rows=1", "sample_using_row=false"},
		{"100 rows", "sample_rows=100", "sample_using_row=false"},
		{"1 rows, 'row'", "sample_rows=1", "sample_using_row=true"},
		{"12.5 percent", "sample_percent=12.5", "sample_using_row=true"},
	} {
		t.Run(tc.policy, func(t *testing.T) {
			nodes := buildPlannerSQLJSONNodes(t, "select sample(n_nationkey, "+tc.policy+") from nation")
			var found bool
			for _, node := range nodes {
				if strings.Contains(strings.ToLower(node.Operator), "sample") {
					found = true
					require.Contains(t, node.Expressions, tc.count)
					require.Contains(t, node.Expressions, tc.mode)
				}
			}
			require.True(t, found, "public SQL must reach SAMPLE")
		})
	}
}

func TestSQLJSONPlannerVectorLiteral(t *testing.T) {
	for _, value := range []string{"[1,1,1]", "[2,2,2]"} {
		t.Run(value, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "select cast('"+value+"' as vecf32(3))", 1)
			require.NoError(t, err)
			query, err := planpkg.NewBaseOptimizer(planpkg.NewMockCompilerContext(true, testutil.NewPlanProcess(t))).Optimize(stmt, false, nil)
			require.NoError(t, err)
			var found bool
			for _, node := range query.Nodes {
				for _, expr := range node.ProjectList {
					if lit := expr.GetLit(); lit != nil {
						if v, ok := lit.Value.(*plan.Literal_VecVal); ok {
							found = true
							require.Len(t, v.VecVal, 12)
							text, err := sqlJSONExpr(t.Context(), expr, &ExplainOptions{Format: EXPLAIN_FORMAT_JSON})
							require.NoError(t, err)
							require.Equal(t, fmt.Sprintf("0x%X", []byte(v.VecVal)), text)
						}
					}
				}
			}
			require.True(t, found, "optimizer must construct Literal_VecVal, not a synthetic literal")
			data, err := BuildSQLJSONPlan(t.Context(), query)
			require.NoError(t, err)
			require.True(t, json.Valid(data))
		})
	}
}

func TestSQLJSONPlannerRecursiveUnionMode(t *testing.T) {
	for _, tc := range []struct {
		union, mode string
		distinct    bool
	}{{"union", "DISTINCT", true}, {"union all", "ALL", false}} {
		t.Run(tc.mode, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "with recursive r(n) as (select 1 "+tc.union+" select n+1 from r where n<10) select * from r", 1)
			require.NoError(t, err)
			query, err := planpkg.NewBaseOptimizer(planpkg.NewMockCompilerContext(true, testutil.NewPlanProcess(t))).Optimize(stmt, false, nil)
			require.NoError(t, err)
			var recursive *plan.Node
			for _, node := range query.Nodes {
				if node.NodeType == plan.Node_RECURSIVE_CTE {
					require.Nil(t, recursive)
					recursive = node
				}
			}
			require.NotNil(t, recursive, "public SQL must reach RECURSIVE_CTE")
			require.Equal(t, tc.distinct, recursive.RecursiveUnionDistinct)
			data, err := BuildSQLJSONPlan(t.Context(), query)
			require.NoError(t, err)
			var doc struct {
				MatrixOne sqlJSONMatrixOne `json:"matrixone"`
			}
			require.NoError(t, json.Unmarshal(data, &doc))
			found := false
			ids := make(map[string]bool)
			for _, node := range doc.MatrixOne.Nodes {
				ids[node.ID] = true
				if node.ID == fmt.Sprint(recursive.NodeId) {
					found = true
					require.Contains(t, node.Expressions, "recursive_union_mode="+tc.mode)
					require.Equal(t, recursive.SourceStep, node.SourceSteps)
				}
			}
			require.True(t, found)
			for _, edge := range doc.MatrixOne.Edges {
				require.True(t, ids[edge.From] && ids[edge.To])
			}
			for _, step := range doc.MatrixOne.Steps {
				require.True(t, ids[step.Root])
			}
		})
	}
	for _, node := range buildPlannerSQLJSONNodes(t, "with c as (select n_name from nation) select * from c") {
		for _, expr := range node.Expressions {
			require.NotContains(t, expr, "recursive_union_mode=")
		}
	}
}

func TestSQLJSONPlannerFillRoles(t *testing.T) {
	for _, mode := range []string{"prev", "next", "linear", "value, 7", "value, 8"} {
		t.Run(mode, func(t *testing.T) {
			queryPlan, err := buildOneStmt(planpkg.NewMockOptimizer(testutil.NewPlanProcess(t)), t,
				"select c from (select _wstart as a, max(val) as b, min(val) as c from "+twTable+" interval(updated_at, 5, second) fill("+mode+")) x")
			require.NoError(t, err)
			query := queryPlan.GetQuery()
			var fill *plan.Node
			for _, node := range reachablePlanNodes(query) {
				if node.NodeType == plan.Node_FILL {
					fill = node
				}
			}
			require.NotNil(t, fill)
			require.Len(t, fill.AggList, 1)
			require.Equal(t, "min", fill.AggList[0].GetF().Func.ObjName)
			data, err := BuildSQLJSONPlan(t.Context(), query)
			require.NoError(t, err)
			var doc struct {
				MatrixOne sqlJSONMatrixOne `json:"matrixone"`
			}
			require.NoError(t, json.Unmarshal(data, &doc))
			found := false
			for _, node := range doc.MatrixOne.Nodes {
				if node.ID != fmt.Sprint(fill.NodeId) {
					continue
				}
				found = true
				require.Len(t, node.Expressions, 1+len(fill.AggList)+len(fill.FillVal))
				require.Equal(t, "fill_type="+strings.ToUpper(strings.Split(mode, ",")[0]), node.Expressions[0])
				require.Contains(t, node.Expressions[1], "fill_target[0]=min(")
				require.NotContains(t, strings.Join(node.Expressions, "\n"), "max(")
				if mode == "linear" {
					require.Len(t, fill.FillVal, 1)
					require.Contains(t, node.Expressions[2], "fill_value[0]=")
				}
				if strings.HasPrefix(mode, "value") {
					require.Contains(t, node.Expressions[2], strings.TrimSpace(strings.Split(mode, ",")[1]))
				}
			}
			require.True(t, found)
		})
	}
}

func TestSQLJSONFillBoundaryRoles(t *testing.T) {
	for _, mode := range []plan.Node_FillType{plan.Node_NONE, plan.Node_NULL, plan.Node_PREV, plan.Node_NEXT, plan.Node_VALUE, plan.Node_LINEAR} {
		t.Run(mode.String(), func(t *testing.T) {
			node := &plan.Node{NodeType: plan.Node_FILL, FillType: mode, AggList: []*plan.Expr{sqlJSONTestInt32(1), sqlJSONTestInt32(2)}, FillVal: []*plan.Expr{sqlJSONTestInt32(7)}}
			data, err := BuildSQLJSONPlan(t.Context(), &plan.Query{Nodes: []*plan.Node{node}, Steps: []int32{0}})
			require.NoError(t, err)
			var doc struct {
				MatrixOne sqlJSONMatrixOne `json:"matrixone"`
			}
			require.NoError(t, json.Unmarshal(data, &doc))
			require.Equal(t, []string{"fill_type=" + mode.String(), "fill_target[0]=1", "fill_target[1]=2", "fill_value[0]=7"}, doc.MatrixOne.Nodes[0].Expressions)
		})
	}
	for _, node := range []*plan.Node{
		{NodeType: plan.Node_FILL, FillType: plan.Node_FillType(99)},
		{NodeType: plan.Node_FILL, AggList: []*plan.Expr{nil}},
		{NodeType: plan.Node_FILL, FillVal: []*plan.Expr{nil}},
	} {
		data, err := BuildSQLJSONPlan(t.Context(), &plan.Query{Nodes: []*plan.Node{node}, Steps: []int32{0}})
		require.Error(t, err)
		require.Empty(t, data)
	}
}

func TestSQLJSONPlannerSerializedPredicates(t *testing.T) {
	for _, form := range []string{"n_name in (%s, serial(cast(100000 as decimal(38,0))))", "n_name = %s", "n_name between %s and serial(cast(100000 as decimal(38,0)))"} {
		t.Run(form, func(t *testing.T) {
			filters := make([]string, 0, 2)
			for _, value := range []string{"99999", "99998"} {
				sql := "select n_name from nation where " + fmt.Sprintf(form, "serial(cast("+value+" as decimal(38,0)))")
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				query, err := planpkg.NewBaseOptimizer(planpkg.NewMockCompilerContext(true, testutil.NewPlanProcess(t))).Optimize(stmt, false, nil)
				require.NoError(t, err)
				serialized := 0
				var visit func(*plan.Expr)
				visit = func(expr *plan.Expr) {
					if expr == nil {
						return
					}
					if vec := expr.GetVec(); vec != nil && vec.IsSerialized {
						serialized++
					}
					if lit := expr.GetLit(); lit != nil && lit.IsSerialized {
						serialized++
					}
					if f := expr.GetF(); f != nil {
						for _, arg := range f.Args {
							visit(arg)
						}
					}
					if l := expr.GetList(); l != nil {
						for _, arg := range l.List {
							visit(arg)
						}
					}
				}
				for _, node := range query.Nodes {
					for _, expr := range node.FilterList {
						visit(expr)
					}
				}
				require.Positive(t, serialized, "public SQL must reach serialized literals")
				data, err := BuildSQLJSONPlan(t.Context(), query)
				require.NoError(t, err)
				var doc struct {
					MatrixOne sqlJSONMatrixOne `json:"matrixone"`
				}
				require.NoError(t, json.Unmarshal(data, &doc))
				parts := make([]string, 0, len(doc.MatrixOne.Nodes))
				for _, node := range doc.MatrixOne.Nodes {
					parts = append(parts, node.Filter)
				}
				filter := strings.Join(parts, "\n")
				require.Contains(t, filter, "serialized")
				require.NotContains(t, filter, "opaque")
				expectedBytes := map[string]string{"99999": "0x458000000000000000000000000001869F", "99998": "0x458000000000000000000000000001869E"}
				require.Contains(t, filter, expectedBytes[value])
				if strings.Contains(form, " in ") {
					require.Contains(t, filter, "serialized_vec(")
				}
				filters = append(filters, filter)
			}
			require.NotEqual(t, filters[0], filters[1])
		})
	}
}

// EXPLAIN names the columns a recursive CTE compares in each format, and says
// nothing about them when it compares the whole row.
func TestExplainRecursiveDedupKey(t *testing.T) {
	for _, keys := range [][]int32{nil, {2, 0}} {
		stmt, err := mysql.ParseOne(t.Context(), "with recursive r(a, b, c) as (select 1, 2, 3 union select a, b+1, c from r) select b from r", 1)
		require.NoError(t, err)
		stmt.(*tree.Select).With.CTEs[0].DedupKeys = keys
		query, err := planpkg.NewBaseOptimizer(planpkg.NewMockCompilerContext(true, testutil.NewPlanProcess(t))).Optimize(stmt, false, nil)
		require.NoError(t, err)

		buffer := NewExplainDataBuffer()
		require.NoError(t, NewExplainQueryImpl(query).ExplainPlan(t.Context(), buffer, NewExplainDefaultOptions()))
		text := strings.Join(buffer.Lines, "\n")
		document, err := BuildSQLJSONPlan(t.Context(), query)
		require.NoError(t, err)
		var marshalled []string
		for _, node := range query.Nodes {
			if node.NodeType != plan.Node_RECURSIVE_CTE {
				continue
			}
			converted, err := ConvertNode(t.Context(), node, &MarshalPlanOptions)
			require.NoError(t, err)
			for _, label := range converted.Labels {
				if label.Name == Label_Recursive_Dedup_Key {
					marshalled = label.Value.([]string)
				}
			}
		}

		if keys == nil {
			require.NotContains(t, text, "Dedup Key")
			require.NotContains(t, string(document), "recursive_dedup_key")
			require.Nil(t, marshalled)
			continue
		}
		require.Contains(t, text, "Dedup Key: #[0,2], #[0,0]")
		require.Contains(t, string(document), "recursive_dedup_key=#[0,2], #[0,0]")
		require.Equal(t, []string{"#[0,2]", "#[0,0]"}, marshalled)
	}
}

func TestExplainRecursiveFirstVisit(t *testing.T) {
	const sql = `with recursive r(v,d) as (
        select cast(1 as bigint),0
        union select b,d+1 from r join bvt_test1.t1 on a=v where d<8
    ) select min(d) from r where v=17`
	stmt, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	query, err := planpkg.NewBaseOptimizer(planpkg.NewMockCompilerContext(true, testutil.NewPlanProcess(t))).Optimize(stmt, false, nil)
	require.NoError(t, err)
	// The same rendered target literal can come from a direct predicate or
	// from substituting a binary parameter after compilation.
	parameterized := planpkg.DeepCopyQuery(query)
	var target *plan.Expr
	for _, n := range parameterized.Nodes {
		if n.NodeType == plan.Node_FILTER && len(n.FilterList) == 1 {
			if f := n.FilterList[0].GetF(); planpkg.IsBuiltinFunction(f, function.EQUAL) {
				target = f.Args[1]
			}
		}
	}
	require.NotNil(t, target)
	require.NotNil(t, target.GetLit())
	target.Expr = &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}

	for format, key := range map[ExplainFormat]string{
		EXPLAIN_FORMAT_TEXT: "First Visit Key: #[0,0]",
		EXPLAIN_FORMAT_JSON: "recursive_first_visit_key=#[0,0]",
	} {
		opts := NewExplainDefaultOptions()
		opts.Format = format
		for _, tc := range []struct {
			execution *plan.Query
			limit     int64
			enabled   bool
		}{
			{query, 8, true},
			{query, 7, false},
			{query, 9, true},
			{parameterized, 9, false},
		} {
			display := planpkg.DeepCopyQuery(query)
			opts.SetFirstVisitKey(tc.execution, display, func(name string) (any, error) {
				require.Equal(t, "cte_max_recursion_depth", name)
				return tc.limit, nil
			})
			buffer := NewExplainDataBuffer()
			require.NoError(t, NewExplainQueryImpl(display).ExplainPlan(t.Context(), buffer, opts))
			text := strings.Join(buffer.Lines, "\n")
			require.Equal(t, tc.enabled && hashtable.Int64BatchHashExact, strings.Contains(text, key), text)
		}
	}
}

func TestExplainRecursiveMinimum(t *testing.T) {
	const sql = `with recursive r(s,v,d) as (
        select a,a,0 from bvt_test1.t1 where a in (1,3)
        union select s,e.a,d+1 from r join bvt_test1.t1 e on e.b=v where d<5
    ) select z,count(*) from (select min(d) z from r group by s,v) f group by z`
	stmt, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	query, err := planpkg.NewBaseOptimizer(planpkg.NewMockCompilerContext(true, testutil.NewPlanProcess(t))).Optimize(stmt, false, nil)
	require.NoError(t, err)
	for format, marker := range map[ExplainFormat]string{
		EXPLAIN_FORMAT_TEXT: "First Visit MIN: bypass",
		EXPLAIN_FORMAT_JSON: "recursive_min_bypass=true",
	} {
		opts := NewExplainDefaultOptions()
		opts.Format = format
		for _, limit := range []int64{5, 4, 6} {
			display := planpkg.DeepCopyQuery(query)
			opts.SetFirstVisitKey(query, display, func(string) (any, error) { return limit, nil })
			buffer := NewExplainDataBuffer()
			require.NoError(t, NewExplainQueryImpl(display).ExplainPlan(t.Context(), buffer, opts))
			text := strings.Join(buffer.Lines, "\n")
			require.Equal(t, limit >= 5, strings.Contains(text, marker), text)
		}
	}
}
