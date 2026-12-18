// Copyright 2022 Matrix Origin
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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestUnpivotOptimizedPlan(t *testing.T) {
	bound := buildTextDomainPlan(t, `select u.* from (
		select r_regionkey as rid, cast(nextval('unpivot_seq') as signed) as a,
			cast(2 as signed) as b, cast(3 as signed) as c
		from region
	) s unpivot (v for k in (a,b,c)) as u where u.v > 0`)
	query := bound.GetQuery()
	require.Equal(t, []string{"rid", "k", "v"}, query.Headings)
	output := rootProjection(t, bound)
	require.Equal(t, int32(types.T_varchar), output[1].Typ.Id)
	require.True(t, output[1].Typ.NotNullable)
	require.Equal(t, int32(types.T_int64), output[2].Typ.Id)

	var scans, labelScans, nextval int
	var checkExpr func(*plan.Expr)
	checkExpr = func(expr *plan.Expr) {
		if fn := expr.GetF(); fn != nil {
			id, _ := function.DecodeOverloadID(fn.Func.Obj)
			if id == function.NEXTVAL {
				nextval++
			}
			for _, arg := range fn.Args {
				checkExpr(arg)
			}
		}
	}
	seen := make(map[int32]bool)
	var visit func(int32)
	visit = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		node := query.Nodes[id]
		if node.NodeType == plan.Node_TABLE_SCAN {
			scans++
		}
		if node.RowsetData != nil {
			labelScans++
			require.Equal(t, int32(3), node.RowsetData.RowCount)
			require.Len(t, node.RowsetData.Cols, 2)
			for i, label := range []string{"a", "b", "c"} {
				require.Equal(t, int64(i), node.RowsetData.Cols[0].Data[i].Expr.GetLit().GetI64Val())
				require.Equal(t, label, node.RowsetData.Cols[1].Data[i].Expr.GetLit().GetSval())
			}
		}
		for _, expr := range node.ProjectList {
			checkExpr(expr)
		}
		for _, expr := range node.FilterList {
			checkExpr(expr)
		}
		for _, expr := range node.OnList {
			checkExpr(expr)
		}
		for _, child := range node.Children {
			visit(child)
		}
	}
	for _, step := range query.Steps {
		visit(step)
	}
	require.Equal(t, 1, scans)
	require.Equal(t, 1, labelScans)
	require.Equal(t, 1, nextval)
}

func TestUnpivotValueDomain(t *testing.T) {
	for _, tc := range []struct {
		name string
		expr string
		oid  types.T
	}{
		{"char", "cast(r_name as char(4)) collate utf8mb4_unicode_ci", types.T_char},
		{"varchar", "cast(r_name as varchar(4)) collate utf8mb4_unicode_ci", types.T_varchar},
		{"decimal", "cast(r_regionkey as decimal(10,3))", types.T_decimal64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := " from (select " + tc.expr + " as a, " + tc.expr + " as b from region) s"
			want := rootProjection(t, buildTextDomainPlan(t, "select s.a"+source))[0]
			require.Equal(t, int32(tc.oid), want.Typ.Id)
			for _, inputs := range []string{"a", "a,b"} {
				got := rootProjection(t, buildTextDomainPlan(t,
					"select u.v"+source+" unpivot (v for k in ("+inputs+")) u"))[0]
				require.Equal(t, want.Typ.Id, got.Typ.Id)
				require.Equal(t, want.Typ.Width, got.Typ.Width)
				require.Equal(t, want.Typ.Scale, got.Typ.Scale)
				require.Equal(t, want.Typ.NumericAttributes, got.Typ.NumericAttributes)
				require.Equal(t, want.Typ.PadSpace, got.Typ.PadSpace)
				wantCollation, _ := collationForExpression(want)
				gotCollation, _ := collationForExpression(got)
				require.Equal(t, wantCollation, gotCollation)
			}
		})
	}
}

func TestUnpivotVersionedCollationBranches(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_char), Width: 4,
		Charset: uint32(types.CharsetUTF8MB4UnicodeCI), CollationVersion: 1}
	implicit := GetColExpr(typ, 1, 0)
	explicit := GetColExpr(typ, 1, 1)
	explicit.Typ.CollationCoercibilitySet = true
	condition := GetColExpr(plan.Type{Id: int32(types.T_bool), NotNullable: true}, 2, 0)
	for _, tc := range []struct {
		name string
		peer *plan.Expr
		rank uint32
	}{
		{"implicit", implicit, 2},
		{"explicit", explicit, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selected, err := bindUnpivotIf(t.Context(), condition, implicit, tc.peer, "source")
			require.NoError(t, err)
			fn := selected.GetF()
			require.Same(t, implicit.GetCol(), fn.Args[1].GetCol())
			require.Same(t, tc.peer.GetCol(), fn.Args[2].GetCol())
			require.Equal(t, typ.Charset, selected.Typ.Charset)
			require.Equal(t, typ.CollationVersion, selected.Typ.CollationVersion)
			require.True(t, selected.Typ.CollationCoercibilitySet)
			require.Equal(t, tc.rank, selected.Typ.CollationCoercibility)
			require.False(t, implicit.Typ.CollationCoercibilitySet)
		})
	}
}

func TestUnpivotBindingErrors(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	for _, tc := range []struct {
		sql string
		err string
	}{
		{"select * from region unpivot (v for k in (missing)) u", "unknown UNPIVOT source column"},
		{"select * from region unpivot (v for k in (r_name,R_NAME)) u", "duplicate UNPIVOT source column"},
		{"select * from region unpivot (v for V in (r_name)) u", "duplicate UNPIVOT output column"},
		{"select * from region unpivot (r_name for k in (r_name)) u", "conflicts with source column"},
		{"select * from region unpivot (v for k in (__mo_rowid)) u", "unknown UNPIVOT source column"},
		{"select * from (select 1 a, 2 a, 3 b) s unpivot (v for k in (a)) u", "ambiguous UNPIVOT source column"},
		{"select * from (select 1 a, 2 a, 3 b) s unpivot (v for k in (b)) u", "duplicate UNPIVOT output column"},
		{"select * from (select cast(r_name as varchar(4)) a, cast(r_name as varchar(5)) b from region where false) s unpivot (v for k in (a,b)) u", "different types"},
		{"select * from (select cast(1 as decimal(10,2)) a, cast(1 as decimal(10,3)) b) s unpivot (v for k in (a,b)) u", "different types"},
		{"select * from (select cast(1 as year) a, cast(2 as year) b) s unpivot (v for k in (a)) u", "unsupported type"},
		{"select * from (select cast(1 as year) a, cast(2 as year) b) s unpivot (v for k in (a,b)) u", "unsupported type"},
		{"select s.r_regionkey from region s unpivot (v for k in (r_name)) u", "missing FROM-clause entry for table 's'"},
		{"select u.r_name from region unpivot (v for k in (r_name)) u", "u.r_name"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			_, err := buildOneQuery(t, ctx, tc.sql, false)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestUnpivotTableFunctionSourceScope(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	_, err := buildOneQuery(t, ctx, `select s.n,u.v from
		(select 1 as n union all select 2) s, generate_series(1,s.n) g
		unpivot (v for k in (result)) u`, false)
	require.ErrorContains(t, err, "missing FROM-clause entry for table 's'")

	bound, err := buildOneQuery(t, ctx, `select u.n,u.v from
		((select 1 as n union all select 2) s, generate_series(1,s.n) g)
		unpivot (v for k in (result)) u`, false)
	require.NoError(t, err)
	require.Equal(t, []string{"n", "v"}, bound.GetQuery().GetHeadings())
}

func TestUnpivotRecursiveSourceScope(t *testing.T) {
	const query = `with recursive t(n) as (
		select 1 union all
		(with %s as (select 2 as n) select v from t unpivot (v for k in (n)) u)
	) select n from t`
	t.Run("member-local name shadows recursive source", func(t *testing.T) {
		members := splitRecursiveMembersForTest(t, fmt.Sprintf(query, "t"))
		require.Empty(t, members)
	})
	t.Run("recursive self-reference is rejected", func(t *testing.T) {
		ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
		_, err := buildOneQuery(t, ctx, fmt.Sprintf(query, "local_t"), false)
		require.ErrorContains(t, err, "UNPIVOT over a recursive CTE self-reference")
	})
	t.Run("completed recursive CTE is a regular source", func(t *testing.T) {
		ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
		built, err := buildOneQuery(t, ctx, recursiveSequenceSQL("select u.v from seq unpivot (v for k in (n)) u"), false)
		require.NoError(t, err)
		require.Equal(t, []string{"v"}, built.GetQuery().GetHeadings())
	})
}
