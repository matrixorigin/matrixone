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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestImpliedDateBlockFilters(t *testing.T) {
	const chain = "l_shipdate < l_commitdate and l_commitdate < l_receiptdate"
	const upper = "l_receiptdate < date '1994-01-01' + interval '1' year"
	for _, tc := range []struct {
		name, predicate string
		rowFilters      int
		want            []string
	}{
		{"upper bound only travels backward", chain + " and " + upper + " and l_receiptdate >= date '1994-01-01'", 4,
			[]string{"l_receiptdate>=1994-01-01", "l_receiptdate<1995-01-01", "l_commitdate<1995-01-01", "l_shipdate<1995-01-01"}},
		{"commuted inclusive lower bound", "l_commitdate >= l_shipdate and l_shipdate >= date '1995-01-01'", 2,
			[]string{"l_shipdate>=1995-01-01", "l_commitdate>=1995-01-01"}},
		{"wrong direction", chain + " and l_shipdate < date '1995-01-01'", 3,
			[]string{"l_shipdate<1995-01-01"}},
		{"two paths", chain + " and l_shipdate < l_receiptdate and " + upper, 4,
			[]string{"l_receiptdate<1995-01-01", "l_commitdate<1995-01-01", "l_shipdate<1995-01-01"}},
		{"disjunction", "(l_shipdate < l_receiptdate or l_commitdate < l_receiptdate) and " + upper, 2,
			[]string{"l_receiptdate<1995-01-01"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := mustPlanSQL(t, "select l_orderkey from lineitem where "+tc.predicate)
			scan := rangeSelScan(t, p, "lineitem")
			require.Len(t, scan.FilterList, tc.rowFilters)
			var got []string
			for _, filter := range scan.BlockFilterList {
				fn := filter.GetF()
				require.Len(t, fn.GetArgs(), 2)
				col, bound := fn.Args[0], fn.Args[1]
				require.NotNil(t, col.GetCol())
				require.NotNil(t, bound.GetLit())
				require.Equal(t, int32(types.T_date), bound.Typ.Id)
				name := scan.TableDef.Cols[col.GetCol().ColPos].Name
				got = append(got, name+fn.Func.ObjName+types.Date(bound.GetLit().GetDateval()).String())
			}
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestImpliedDateBlockFilterAdmission(t *testing.T) {
	ctx := newTestCompiler(t, true)
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	tag := builder.genNewBindTag()
	typ := planpb.Type{Id: int32(types.T_date)}
	a, b := planpb.NewColExpr(typ, tag, 0, "a"), planpb.NewColExpr(typ, tag, 1, "b")
	edge := mustBindFunction(t, ctx.GetContext(), "<=", []*planpb.Expr{a, b})
	cycle := mustBindFunction(t, ctx.GetContext(), "<=", []*planpb.Expr{b, a})
	bound := mustBindFunction(t, ctx.GetContext(), "<=", []*planpb.Expr{b, makePlan2DateConstExprWithType(10)})
	scan := &planpb.Node{
		NodeType:        planpb.Node_TABLE_SCAN,
		BindingTags:     []int32{tag},
		FilterList:      []*planpb.Expr{edge, cycle, bound},
		BlockFilterList: []*planpb.Expr{DeepCopyExpr(bound)},
	}
	builder.qry.Nodes = []*planpb.Node{scan}
	builder.optimizerHints = &OptimizerHints{blockFilter: 2}
	builder.finalizeBlockFilters(0, true)
	require.Len(t, scan.BlockFilterList, 1)
	builder.optimizerHints = nil
	scan.BlockFilterList[0].CandidateFilter = true
	builder.finalizeBlockFilters(0, true)
	require.Len(t, scan.BlockFilterList, 1)
	scan.BlockFilterList[0].CandidateFilter = false
	builder.finalizeBlockFilters(0, true)
	builder.finalizeBlockFilters(0, true)
	require.Len(t, scan.BlockFilterList, 2)
	derived := scan.BlockFilterList[1].GetF()
	require.Equal(t, "<=", derived.Func.ObjName)
	require.Equal(t, int32(0), derived.Args[0].GetCol().ColPos)
	require.NotSame(t, a.GetCol(), derived.Args[0].GetCol())
	require.NotSame(t, scan.BlockFilterList[0].GetF().Args[1].GetLit(), derived.Args[1].GetLit())
}
