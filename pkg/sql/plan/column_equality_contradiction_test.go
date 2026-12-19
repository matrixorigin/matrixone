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
	"os"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// The undirected self-loop written as SQL (the graph benchmark's union_all
// baseline) has a reverse branch that joins a vertex to both endpoints of an
// edge and keeps only edges whose endpoints differ. Its edge scan receives
// src = dst from the join and src <> dst from the WHERE clause, so it can
// read nothing. The forward branch's scan keeps its equality.
func TestSelfLoopReverseBranchScanReadsNothing(t *testing.T) {
	sql := `select n.n_name from nation n join supplier s on n.n_nationkey = s.s_nationkey and n.n_nationkey = s.s_suppkey
		union all
		select n.n_name from nation n join supplier s on n.n_nationkey = s.s_suppkey and n.n_nationkey = s.s_nationkey
		where s.s_suppkey <> s.s_nationkey`
	q := optimizeTPCHWithStats(t, sql, nil)
	var folded, kept int
	for _, n := range q.Nodes {
		if n.NodeType != planpb.Node_TABLE_SCAN || n.TableDef.Name != "supplier" {
			continue
		}
		if len(n.FilterList) == 1 && IsFalseExpr(n.FilterList[0]) {
			folded++
			continue
		}
		require.NotEmpty(t, n.FilterList)
		for _, f := range n.FilterList {
			require.False(t, IsFalseExpr(f))
		}
		kept++
	}
	require.Equal(t, 1, folded, "the reverse branch's scan")
	require.Equal(t, 1, kept, "the forward branch's scan")

	// Without the second join equality the scan gets no src = dst.
	q = optimizeTPCHWithStats(t, `select n.n_name from nation n join supplier s on n.n_nationkey = s.s_nationkey
		where s.s_suppkey <> s.s_nationkey`, nil)
	for _, n := range q.Nodes {
		if n.NodeType == planpb.Node_TABLE_SCAN {
			for _, f := range n.FilterList {
				require.False(t, IsFalseExpr(f))
			}
		}
	}
}

func TestColumnEqualityContradicted(t *testing.T) {
	bigint := planpb.Type{Id: int32(types.T_int64)}
	compare := func(name string, id int32, left, right planpb.Type, leftPos, rightPos int32) *planpb.Expr {
		return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: getFunctionObjRef(function.EncodeOverloadID(id, 0), name),
			Args: []*planpb.Expr{GetColExpr(left, 0, leftPos), GetColExpr(right, 0, rightPos)},
		}}}
	}
	eq := func(l, r int32) *planpb.Expr { return compare("=", int32(function.EQUAL), bigint, bigint, l, r) }
	ne := func(l, r int32) *planpb.Expr { return compare("<>", int32(function.NOT_EQUAL), bigint, bigint, l, r) }
	logical := func(name string, id int32) func(a, b *planpb.Expr) *planpb.Expr {
		return func(a, b *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: getFunctionObjRef(function.EncodeOverloadID(id, 0), name), Args: []*planpb.Expr{a, b},
			}}}
		}
	}
	and, or := logical("and", int32(function.AND)), logical("or", int32(function.OR))
	scaled := func(scale int32) planpb.Type {
		return planpb.Type{Id: int32(types.T_decimal64), Width: 18, Scale: scale}
	}
	for _, tc := range []struct {
		name      string
		conjuncts []*planpb.Expr
		want      bool
	}{
		{"equal then unequal", []*planpb.Expr{eq(1, 2), ne(1, 2)}, true},
		{"unequal then equal", []*planpb.Expr{ne(1, 2), eq(1, 2)}, true},
		{"operands swapped", []*planpb.Expr{eq(2, 1), ne(1, 2)}, true},
		{"spelled !=", []*planpb.Expr{eq(1, 2), compare("!=", int32(function.NOT_EQUAL), bigint, bigint, 1, 2)}, true},
		{"other columns", []*planpb.Expr{eq(1, 2), ne(1, 3)}, false},
		{"equality alone", []*planpb.Expr{eq(1, 2)}, false},
		{"inequality alone", []*planpb.Expr{ne(1, 2)}, false},
		{"another comparison", []*planpb.Expr{eq(1, 2), compare("<", int32(function.LESS_THAN), bigint, bigint, 1, 2)}, false},
		{"different scales", []*planpb.Expr{
			compare("=", int32(function.EQUAL), scaled(2), scaled(3), 1, 2),
			compare("<>", int32(function.NOT_EQUAL), scaled(2), scaled(3), 1, 2)}, false},
		{"one scale", []*planpb.Expr{
			compare("=", int32(function.EQUAL), scaled(2), scaled(2), 1, 2),
			compare("<>", int32(function.NOT_EQUAL), scaled(2), scaled(2), 1, 2)}, true},
		{"inside one AND", []*planpb.Expr{and(eq(1, 2), and(eq(3, 4), ne(2, 1)))}, true},
		{"under OR", []*planpb.Expr{eq(1, 2), or(ne(1, 2), eq(3, 4))}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, columnEqualityContradicted(tc.conjuncts))
		})
	}
}

// BenchmarkFoldContradictedScanFilters costs the pass on plans it leaves
// alone: TPC-H Q9 (six scans, filters without a column pair), Q12 (a scan
// with two column-vs-column comparisons) and the self-loop query it folds,
// next to planning the same statement.
func BenchmarkFoldContradictedScanFilters(b *testing.B) {
	selfLoop := `select n.n_name from nation n join supplier s on n.n_nationkey = s.s_nationkey and n.n_nationkey = s.s_suppkey
		union all
		select n.n_name from nation n join supplier s on n.n_nationkey = s.s_suppkey and n.n_nationkey = s.s_nationkey
		where s.s_suppkey <> s.s_nationkey`
	for _, tc := range []struct{ name, sql string }{
		{"q9", "tpch/q9.sql"},
		{"q12", "tpch/q12.sql"},
		{"self-loop", selfLoop},
	} {
		sql := tc.sql
		if strings.HasSuffix(sql, ".sql") {
			text, err := os.ReadFile(sql)
			require.NoError(b, err)
			sql = string(text)
		}
		b.Run(tc.name+"/pass", func(b *testing.B) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(b)), b, sql)
			require.NoError(b, err)
			builder := &QueryBuilder{qry: p.GetQuery()}
			root := p.GetQuery().Steps[0]
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				builder.foldContradictedScanFilters(root)
			}
		})
		b.Run(tc.name+"/plan", func(b *testing.B) {
			opt := NewMockOptimizer(false, newPlanTestProcess(b))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := runOneStmt(opt, b, sql); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
