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
	"google.golang.org/protobuf/reflect/protoreflect"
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

// splitAvgCalls returns the _avg_from_sum calls in q's expressions.
func splitAvgCalls(q *planpb.Query) []*planpb.Expr {
	var out []*planpb.Expr
	var walk func(*planpb.Expr)
	walk = func(x *planpb.Expr) {
		if x == nil {
			return
		}
		if f := x.GetF(); f != nil {
			if isSplitAvg(f) {
				out = append(out, x)
			}
			for _, arg := range f.Args {
				walk(arg)
			}
		}
	}
	for _, n := range q.Nodes {
		for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList, n.AggList} {
			for _, x := range list {
				walk(x)
			}
		}
		for _, order := range n.OrderBy {
			walk(order.Expr)
		}
	}
	return out
}

func rootInput(plan *spb.Plan) *spb.Rel {
	return plan.Relations[len(plan.Relations)-1].GetRoot().Input
}

var (
	exactExport  = NewEmbeddedExportProfile(exactProfile)
	legacyExport = NewEmbeddedExportProfile(0)
)

// scalarCalls returns every call of the extension function name in plan.
func scalarCalls(plan *spb.Plan, name string) []*spb.Expression_ScalarFunction {
	var out []*spb.Expression_ScalarFunction
	var walk func(protoreflect.Message)
	walk = func(m protoreflect.Message) {
		if f, ok := m.Interface().(*spb.Expression_ScalarFunction); ok && scalarFunctionName(plan, f.FunctionReference) == name {
			out = append(out, f)
		}
		m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			switch {
			case fd.IsMap() || fd.Message() == nil:
			case fd.IsList():
				for i := 0; i < v.List().Len(); i++ {
					walk(v.List().Get(i).Message())
				}
			default:
				walk(v.Message())
			}
			return true
		})
	}
	walk(plan.ProtoReflect())
	return out
}

// sameIgnoringNullability compares two Substrait types without their
// nullability: AVG's measure and a reference to it differ only there.
func sameIgnoringNullability(a, b *spb.Type) bool {
	clear := func(t *spb.Type) *spb.Type {
		t = proto.Clone(t).(*spb.Type)
		if u := t.GetUserDefined(); u != nil {
			u.Nullability = spb.Type_NULLABILITY_UNSPECIFIED
		}
		if d := t.GetDecimal(); d != nil {
			d.Nullability = spb.Type_NULLABILITY_UNSPECIFIED
		}
		return t
	}
	return proto.Equal(clear(a), clear(b))
}

type splitAvgCase struct {
	name, split, unsplit string
}

// splitAvgCases are queries whose AVG over a DECIMAL column the planner
// finishes from SUM and COUNT(*), each with the same query without
// COUNT(*), which it leaves unsplit. The split query's COUNT(*) is its last
// output column, except in the join.
func splitAvgCases(t *testing.T) []splitAvgCase {
	sqlBytes, err := os.ReadFile(filepath.Join("..", "tpch", "q1.sql"))
	require.NoError(t, err)
	q1 := string(sqlBytes)
	unsplitQ1 := strings.Replace(q1, "avg(l_discount) as avg_disc,\n\tcount(*) as count_order", "avg(l_discount) as avg_disc", 1)
	require.NotEqual(t, q1, unsplitQ1)
	shapes := map[string]string{
		"having-order": "select l_returnflag, avg(l_quantity) as a%s from lineitem group by l_returnflag having avg(l_quantity) > 25 order by avg(l_quantity)",
		"nested":       "select l_returnflag, avg(l_quantity) + 1 as a%s from lineitem group by l_returnflag",
		"scalar":       "select avg(l_quantity) as a%s from lineitem",
		"join":         "select n_name, t.a from nation, (select l_suppkey as k, avg(l_quantity) as a%s from lineitem group by l_suppkey) t where n_nationkey = t.k",
	}
	cases := make([]splitAvgCase, 0, len(shapes)+1)
	cases = append(cases, splitAvgCase{"q1", q1, unsplitQ1})
	for name, sql := range shapes {
		cases = append(cases, splitAvgCase{name, fmt.Sprintf(sql, ", count(*) as c"), fmt.Sprintf(sql, "")})
	}
	return cases
}

// TestExportLowersSplitAvgToTheExactDivision: with exact decimals the
// export sends each _avg_from_sum as mo_decimal_divide(sum, mo_decimal_cast(
// count)) typed as the AVG it replaced, which is how Sirius finishes its own
// AVG. It adds no AVG measure, copies nothing, and leaves MO's plan as it
// was. The outputs have the types of the unsplit query. Without exact
// decimals there is no division to send, and the export declines the call.
func TestExportLowersSplitAvgToTheExactDivision(t *testing.T) {
	mock := planbuilder.NewMockOptimizer(false, newPlanTestProcess(t))
	for _, c := range splitAvgCases(t) {
		t.Run(c.name, func(t *testing.T) {
			split := exactSQLQuery(t, mock, c.split)
			calls := splitAvgCalls(split)
			require.NotEmpty(t, calls, "the planner splits the AVG")
			for _, call := range calls {
				require.True(t, lowersSplitAvg(exactExport, call.GetF(), &call.Typ))
				require.False(t, lowersSplitAvg(legacyExport, call.GetF(), &call.Typ), "only exact decimals divide")
			}
			before := gogoproto.Clone(split)
			splitCandidate, splitPlan := exportExact(t, split)
			require.True(t, gogoproto.Equal(before, split), "the export leaves MO's plan as it was")
			require.Same(t, split, splitCandidate.query)
			require.Empty(t, avgMeasures(aggregateMeasures(splitPlan, rootInput(splitPlan))))

			unsplit := exactSQLQuery(t, mock, c.unsplit)
			require.Empty(t, splitAvgCalls(unsplit))
			unsplitCandidate, unsplitPlan := exportExact(t, unsplit)
			avgs := avgMeasures(aggregateMeasures(unsplitPlan, rootInput(unsplitPlan)))
			require.NotEmpty(t, avgs)

			divides := scalarCalls(splitPlan, "mo_decimal_divide")
			require.NotEmpty(t, divides)
			for _, divide := range divides {
				require.Len(t, divide.Arguments, 2)
				count := divide.Arguments[1].GetValue().GetScalarFunction()
				require.NotNil(t, count)
				require.Equal(t, "mo_decimal_cast", scalarFunctionName(splitPlan, count.FunctionReference))
				typed := false
				for _, avg := range avgs {
					typed = typed || sameIgnoringNullability(avg.out, divide.OutputType)
				}
				require.True(t, typed, "the division is typed %v, not as an AVG", divide.OutputType)
			}
			wantTypes, gotTypes := unsplitCandidate.OutputTypes(), splitCandidate.OutputTypes()
			if c.name != "join" {
				gotTypes = gotTypes[:len(gotTypes)-1]
			}
			require.Equal(t, wantTypes, gotTypes)
		})
	}
}
