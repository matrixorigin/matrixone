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

package substrait

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gogoproto "github.com/gogo/protobuf/proto"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	planbuilder "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
	spb "github.com/substrait-io/substrait-protobuf/go/substraitpb"
	"google.golang.org/protobuf/proto"
)

const exactProfile = 31

func exactSQLQuery(t *testing.T, mock *planbuilder.MockOptimizer, sql string) *planpb.Query {
	t.Helper()
	statements, err := parsers.Parse(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	query, err := mock.Optimize(statements[0])
	require.NoError(t, err)
	for _, node := range query.Nodes {
		if node != nil && node.TableDef != nil && node.ObjRef != nil {
			node.TableDef.DbId, node.TableDef.TblId, node.ObjRef.Obj = 7, 42, 42
		}
	}
	return query
}

type exportedMeasure struct {
	name string
	out  *spb.Type
}

// exportExact exports query with the exact decimal profile and returns the
// candidate and the Substrait plan, which must not call _avg_from_sum.
func exportExact(t *testing.T, query *planpb.Query) (*Candidate, *spb.Plan) {
	t.Helper()
	candidate, err := ExportEmbeddedMO(query, NewEmbeddedExportProfile(exactProfile))
	require.NoError(t, err)
	wire, err := candidate.BuildEmbedded(testReadBindings(candidate))
	require.NoError(t, err)
	plan := new(spb.Plan)
	require.NoError(t, proto.Unmarshal(wire, plan))
	for _, declaration := range plan.Extensions {
		if function := declaration.GetExtensionFunction(); function != nil {
			require.NotContains(t, function.Name, "avg_from_sum")
		}
	}
	return candidate, plan
}

// aggregateMeasures returns the measures of the aggregates under rel, in
// depth-first order.
func aggregateMeasures(plan *spb.Plan, rel *spb.Rel) []exportedMeasure {
	var out []exportedMeasure
	var walk func(*spb.Rel)
	walk = func(rel *spb.Rel) {
		switch {
		case rel == nil:
		case rel.GetAggregate() != nil:
			for _, m := range rel.GetAggregate().Measures {
				out = append(out, exportedMeasure{scalarFunctionName(plan, m.Measure.FunctionReference), m.Measure.OutputType})
			}
			walk(rel.GetAggregate().Input)
		case rel.GetProject() != nil:
			walk(rel.GetProject().Input)
		case rel.GetFilter() != nil:
			walk(rel.GetFilter().Input)
		case rel.GetSort() != nil:
			walk(rel.GetSort().Input)
		case rel.GetFetch() != nil:
			walk(rel.GetFetch().Input)
		case rel.GetJoin() != nil:
			walk(rel.GetJoin().Left)
			walk(rel.GetJoin().Right)
		}
	}
	walk(rel)
	return out
}

func avgMeasures(measures []exportedMeasure) []exportedMeasure {
	var out []exportedMeasure
	for _, m := range measures {
		if strings.HasSuffix(m.name, "avg") {
			out = append(out, m)
		}
	}
	return out
}

// outputSource follows output column pos of node id down the first column
// each expression reads to the aggregate measure it comes from, or nil.
func outputSource(q *planpb.Query, id, pos int32) *planpb.Expr {
	n := q.Nodes[id]
	if len(n.ProjectList) == 0 {
		if (n.NodeType == planpb.Node_FILTER || n.NodeType == planpb.Node_SORT) && len(n.Children) == 1 {
			return outputSource(q, n.Children[0], pos)
		}
		return nil
	}
	col := firstColumn(n.ProjectList[pos])
	switch {
	case col == nil:
		return nil
	case n.NodeType == planpb.Node_AGG:
		if col.RelPos != -2 {
			return nil
		}
		return n.AggList[col.ColPos-int32(len(n.GroupBy))]
	case int(col.RelPos) < len(n.Children):
		return outputSource(q, n.Children[col.RelPos], col.ColPos)
	}
	return nil
}

func firstColumn(x *planpb.Expr) *planpb.ColRef {
	if col := x.GetCol(); col != nil {
		return col
	}
	for _, arg := range x.GetF().GetArgs() {
		if col := firstColumn(arg); col != nil {
			return col
		}
	}
	return nil
}

// requireSameAvgSources checks that each output column of unsplit that reads
// an AVG reads, in restored, an AVG over the same column.
func requireSameAvgSources(t *testing.T, unsplit, restored *planpb.Query) {
	t.Helper()
	unsplitRoot, restoredRoot := unsplit.Steps[len(unsplit.Steps)-1], restored.Steps[len(restored.Steps)-1]
	avgs := 0
	for pos := range unsplit.Nodes[unsplitRoot].ProjectList {
		want := outputSource(unsplit, unsplitRoot, int32(pos))
		if want.GetF().GetFunc().GetObjName() != "avg" {
			continue
		}
		avgs++
		got := outputSource(restored, restoredRoot, int32(pos))
		require.NotNil(t, got, "output %d reads no aggregate", pos)
		require.Equal(t, "avg", got.GetF().GetFunc().GetObjName(), "output %d", pos)
		require.Equal(t, want.GetF().Args[0].GetCol().GetName(), got.GetF().Args[0].GetCol().GetName(), "output %d", pos)
	}
	require.NotZero(t, avgs)
}

func rootInput(plan *spb.Plan) *spb.Rel {
	return plan.Relations[len(plan.Relations)-1].GetRoot().Input
}

// TestExportRestoresSplitAvgAsTheUnsplitAvg exports TPC-H Q1, whose AVGs the
// planner finishes from SUM and COUNT(*), and Q1 without COUNT(*), which it
// leaves alone. Both must reach Sirius as the same AVG measures and output
// types, and the export must not change the plan MO executes.
func TestExportRestoresSplitAvgAsTheUnsplitAvg(t *testing.T) {
	mock := planbuilder.NewMockOptimizer(false, newPlanTestProcess(t))
	sqlBytes, err := os.ReadFile(filepath.Join("..", "tpch", "q1.sql"))
	require.NoError(t, err)
	sql := string(sqlBytes)
	unsplitSQL := strings.Replace(sql, "avg(l_discount) as avg_disc,\n\tcount(*) as count_order", "avg(l_discount) as avg_disc", 1)
	require.NotEqual(t, sql, unsplitSQL)

	split := exactSQLQuery(t, mock, sql)
	require.True(t, queryHasSplitAvg(split, reachableNodes(split)), "the planner splits Q1's AVGs")
	before := gogoproto.Clone(split)
	splitCandidate, splitPlan := exportExact(t, split)
	require.True(t, gogoproto.Equal(before, split), "the export leaves MO's plan as it was")

	unsplit := exactSQLQuery(t, mock, unsplitSQL)
	require.False(t, queryHasSplitAvg(unsplit, reachableNodes(unsplit)), "without a count the planner keeps AVG")
	unsplitCandidate, unsplitPlan := exportExact(t, unsplit)

	got := avgMeasures(aggregateMeasures(splitPlan, rootInput(splitPlan)))
	want := avgMeasures(aggregateMeasures(unsplitPlan, rootInput(unsplitPlan)))
	require.Len(t, want, 3)
	require.Len(t, got, len(want))
	for i := range want {
		require.Equal(t, want[i].name, got[i].name)
		require.True(t, proto.Equal(want[i].out, got[i].out), "measure %d: %v != %v", i, got[i].out, want[i].out)
	}
	require.Equal(t, unsplitCandidate.OutputTypes(), splitCandidate.OutputTypes()[:len(unsplitCandidate.OutputTypes())])
	requireSameAvgSources(t, unsplit, splitCandidate.query)
}

// TestExportRestoresSplitAvgThroughPlanShapes restores a split AVG read by a
// HAVING and an ORDER BY, by a scalar aggregate's projection, and across a
// join. Each must export as the same query without the count, which the
// planner leaves unsplit: one AVG measure, the same output types.
func TestExportRestoresSplitAvgThroughPlanShapes(t *testing.T) {
	mock := planbuilder.NewMockOptimizer(false, newPlanTestProcess(t))
	for name, sql := range map[string]string{
		"having-order": "select l_returnflag, avg(l_quantity) as a%s from lineitem group by l_returnflag having avg(l_quantity) > 25 order by avg(l_quantity)",
		"nested":       "select l_returnflag, avg(l_quantity) + 1 as a%s from lineitem group by l_returnflag",
		"scalar":       "select avg(l_quantity) as a%s from lineitem",
		"join":         "select n_name, t.a from nation, (select l_suppkey as k, avg(l_quantity) as a%s from lineitem group by l_suppkey) t where n_nationkey = t.k",
	} {
		t.Run(name, func(t *testing.T) {
			split := exactSQLQuery(t, mock, fmt.Sprintf(sql, ", count(*) as c"))
			require.True(t, queryHasSplitAvg(split, reachableNodes(split)), "the planner splits the AVG")
			before := gogoproto.Clone(split)
			splitCandidate, splitPlan := exportExact(t, split)
			require.True(t, gogoproto.Equal(before, split), "the export leaves MO's plan as it was")
			require.Equal(t, split.Headings, splitPlan.Relations[len(splitPlan.Relations)-1].GetRoot().Names)

			unsplit := exactSQLQuery(t, mock, fmt.Sprintf(sql, ""))
			require.False(t, queryHasSplitAvg(unsplit, reachableNodes(unsplit)))
			unsplitCandidate, unsplitPlan := exportExact(t, unsplit)

			got := avgMeasures(aggregateMeasures(splitPlan, rootInput(splitPlan)))
			want := avgMeasures(aggregateMeasures(unsplitPlan, rootInput(unsplitPlan)))
			require.Len(t, want, 1)
			require.Len(t, got, 1)
			require.Equal(t, want[0].name, got[0].name)
			require.True(t, proto.Equal(want[0].out, got[0].out), "%v != %v", got[0].out, want[0].out)
			wantTypes := unsplitCandidate.OutputTypes()
			gotTypes := splitCandidate.OutputTypes()
			if name != "join" {
				// The count is the last column of the split query.
				gotTypes = gotTypes[:len(gotTypes)-1]
			}
			require.Equal(t, wantTypes, gotTypes)
			requireSameAvgSources(t, unsplit, splitCandidate.query)
		})
	}
}

// TestRestoreSplitAvgLeavesUntraceablePlans: without a split AVG the query is
// not copied, and a split AVG whose SUM does not reach its aggregate through
// column references is left for the export to decline.
func TestRestoreSplitAvgLeavesUntraceablePlans(t *testing.T) {
	mock := planbuilder.NewMockOptimizer(false, newPlanTestProcess(t))
	plain := exactTPCHQuery(t, mock, 3)
	require.Same(t, plain, restoreSplitAvg(plain))

	query := exactTPCHQuery(t, mock, 1)
	var broken bool
	for _, n := range query.Nodes {
		if n.NodeType != planpb.Node_SORT {
			continue
		}
		for i, x := range n.ProjectList {
			if x.GetCol() != nil && x.GetCol().ColPos == 2 {
				n.ProjectList[i] = &planpb.Expr{Typ: x.Typ, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Isnull: true}}}
				broken = true
			}
		}
	}
	require.True(t, broken)
	require.Same(t, query, restoreSplitAvg(query))
	_, err := ExportEmbeddedMO(query, NewEmbeddedExportProfile(exactProfile))
	require.True(t, IsNotEligible(err), "%v", err)
}
