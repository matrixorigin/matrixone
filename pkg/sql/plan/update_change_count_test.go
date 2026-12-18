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
	"maps"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/geo"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestUpdateStoredChangeWeight(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_UPDATE, NewMockCompilerContext(true), false, true)
	for _, oid := range slices.Compact(slices.Sorted(maps.Values(types.Types))) {
		if oid == types.T_interval || oid == types.T_TS || oid == types.T_Blockid {
			continue // expression-only or internal storage types
		}
		t.Run(oid.String(), func(t *testing.T) {
			typ := Type{Id: int32(oid)}
			table := &TableDef{Cols: []*ColDef{{Name: "v", Typ: typ}}}
			weight, err := builder.updateChangeWeight(table, []*Expr{{Typ: typ}, {Typ: typ}}, 0,
				func(int, string) (int32, int32, bool) { return 0, 1, true })
			require.NoError(t, err)
			require.NotNil(t, weight)
			if !isGeometryPlanType(&typ) {
				return
			}
			encode := geo.WriteWKB
			if oid == types.T_geometry32 {
				encode = geo.WriteWKBFloat32
			}
			a, err := geo.ParseWKT("POINT(1 2)")
			require.NoError(t, err)
			b, err := geo.ParseWKT("POINT(1 9)")
			require.NoError(t, err)
			old, changed := encode(a), encode(b)
			proc := testutil.NewProcess(t)
			defer proc.Free()
			input := batch.NewWithSize(2)
			defer input.Clean(proc.Mp())
			for i, values := range [][][]byte{
				{old, old, old, nil, nil},
				{old, changed, nil, old, nil},
			} {
				input.Vecs[i] = vector.NewVec(oid.ToType())
				for _, value := range values {
					require.NoError(t, vector.AppendBytes(input.Vecs[i], value, value == nil, proc.Mp()))
				}
			}
			input.SetRowCount(5)
			exec, err := colexec.NewExpressionExecutor(proc, weight)
			require.NoError(t, err)
			defer exec.Free()
			out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.False(t, out.GetNulls().Any())
			require.Equal(t, []uint64{0, 1, 1, 1, 0}, vector.MustFixedColWithTypeCheck[uint64](out))
			for _, side := range []string{"g <=> NULL", "NULL <=> g"} {
				t.Run(side, func(t *testing.T) {
					col := &Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
					args := []*Expr{col, makePlan2NullConstExprWithType()}
					if side == "NULL <=> g" {
						slices.Reverse(args)
					}
					eq, err := BindFuncExprImplByPlanExpr(t.Context(), "<=>", args)
					require.NoError(t, err)
					for _, arg := range eq.GetF().Args {
						require.Equal(t, typ.Id, arg.Typ.Id)
					}
					comparison, err := colexec.NewExpressionExecutor(proc, eq)
					require.NoError(t, err)
					defer comparison.Free()
					got, err := comparison.Eval(proc, []*batch.Batch{input}, nil)
					require.NoError(t, err)
					require.False(t, got.GetNulls().Any())
					require.Equal(t, []bool{false, false, false, true, true}, vector.MustFixedColWithTypeCheck[bool](got))
				})
			}
		})
	}
}

func TestUpdateChangeCountProjection(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	// Repeated target roles resolve each assignment through the catalog's
	// name map. The TPCH mock supplies only the ordered column definitions.
	nation := ctx.tables["nation"]
	nation.Name2ColIndex = make(map[string]int32, len(nation.Cols))
	for i, col := range nation.Cols {
		nation.Name2ColIndex[col.Name] = int32(i)
	}
	for sql, wantOwners := range map[string]int{
		"update nation n join region r on n.n_regionkey=r.r_regionkey set r.r_name=r.r_name":                             1,
		"update nation x join nation y on x.n_nationkey=y.n_nationkey set x.n_regionkey=x.n_regionkey,y.n_name=y.n_name": 1,
		"update nation set n_name='X',n_regionkey=7 where n_nationkey=1":                                                 1,
		"update nation set n_regionkey=n_regionkey":                                                                      1,
		"update nation n join region r on n.n_regionkey=r.r_regionkey set n.n_name=n.n_name,r.r_name=r.r_name":           2,
		"update nation n left join region r on n.n_regionkey=r.r_regionkey set n.n_name='X',r.r_name=r.r_name":           2,
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			owners := 0
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType != planpb.Node_LOCK_OP || node.UpdateCountCtx == nil {
					continue
				}
				owners++
				col := int(node.UpdateCountCtx.Column)
				require.Less(t, col, len(node.ProjectList))
				require.Equal(t, int32(types.T_uint64), node.ProjectList[col].Typ.Id)
				if node.TableDef != nil {
					continue // MULTI_UPDATE uses explicit column mappings.
				}
				// Positional writers must see exactly the OLD and SET slots.
				parent := slices.IndexFunc(p.GetQuery().Nodes, func(n *Node) bool {
					return slices.Contains(n.Children, node.NodeId)
				})
				require.GreaterOrEqual(t, parent, 0)
				project := p.GetQuery().Nodes[parent].ProjectList
				require.Len(t, project, col)
				for i, expr := range project {
					require.NotNil(t, expr.GetCol())
					require.Equal(t, int32(i), expr.GetCol().ColPos)
					require.Equal(t, node.ProjectList[i].Typ, expr.Typ)
				}
			}
			require.Equal(t, wantOwners, owners)
		})
	}
}

func TestImplicitOnUpdateUsesStoredChange(t *testing.T) {
	mock := NewMockOptimizer(true)
	setMockOnUpdateExpr(t, mock, "emp", "job", "automatic")
	for _, sql := range []string{"update emp set comm=comm", "update emp set comm=1"} {
		p, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		guarded := false
		for _, node := range p.GetQuery().Nodes {
			for _, expr := range node.ProjectList {
				if exprContainsStringLiteral(expr, "automatic") && exprContainsFuncName(expr, "if") && exprContainsFuncName(expr, "<=>") {
					guarded = true
				}
			}
		}
		require.True(t, guarded, sql)
	}
}

func TestDMLSourceCountBeforeDedup(t *testing.T) {
	for sql, stage := range map[string]int32{
		"insert ignore into nation select * from nation":                     CountIgnoreSourceRows,
		"replace into nation select * from nation":                           CountSourceRows,
		"replace into dept(deptno,dname,loc) values (1,'A','B'),(1,'B','C')": CountSourceRows,
	} {
		mock := NewMockOptimizer(true)
		p, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		seen := map[int32]bool{}
		owners := 0
		var visit func(int32)
		visit = func(id int32) {
			if seen[id] {
				return
			}
			seen[id] = true
			n := p.GetQuery().Nodes[id]
			if n.NodeType == planpb.Node_PROJECT && n.UpdateCountCtx != nil {
				require.Equal(t, stage, n.UpdateCountCtx.Column)
				owners++
			}
			for _, child := range n.Children {
				visit(child)
			}
		}
		for _, root := range p.GetQuery().Steps {
			visit(root)
		}
		require.Equal(t, 1, owners, sql)
	}
}

func TestReplaceIntersectingKeys(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		keys int
	}{
		{"replace into constraint_test.dept values (1,'A','X'),(2,'A','Y'),(2,'B','Z')", 2},
		{"replace into constraint_test.dept_composite_uk select deptno,dname,loc from constraint_test.dept order by deptno", 2},
		{"replace into constraint_test.dept values (1,'A','X')", 0},
		{"replace into nation select * from nation", 0},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.NoError(t, err)
			q := p.GetQuery()
			// Inspect the live input to the first conflict join. Every key
			// must see the original ordinal before a join discards a row.
			ordinals, keys := 0, 0
			var visit func(int32)
			visit = func(id int32) {
				n := q.Nodes[id]
				for _, child := range n.Children {
					visit(child)
				}
				if n.NodeType == planpb.Node_JOIN && n.JoinType == planpb.Node_DEDUP {
					require.Equal(t, tc.keys, keys)
				}
				for _, expr := range n.WinSpecList {
					spec := expr.GetW()
					switch spec.Name {
					case "row_number":
						require.Empty(t, spec.PartitionBy)
						ordinals++
					case "max":
						require.Len(t, spec.PartitionBy, 1)
						require.Equal(t, 1, ordinals)
						keys++
					}
				}
			}
			for _, root := range q.Steps {
				visit(root)
			}
			require.Equal(t, tc.keys, keys)
			require.Equal(t, min(tc.keys, 1), ordinals)
		})
	}
}

func TestReplaceRowCountsSkipHiddenIndexTargets(t *testing.T) {
	const uniqueIndex = "`__mo_index_unique_412f4fad-77ba-11ed-b347-000c29847904`"
	for _, tc := range []struct {
		sql    string
		counts []int32
	}{
		// Hidden index writers publish no affected rows (ISCP vector and
		// fulltext backfills use both forms), so no REPLACE counter exists.
		{"replace into `__mo_index_secondary_meta` values ('version','1')", nil},
		{"replace into `__mo_index_secondary_meta` select n_name, n_comment from nation", nil},
		{"replace into " + uniqueIndex + " values ('a', 1)", nil},
		// User targets keep the strict source/insert/delete reconciliation.
		{"replace into constraint_test.dept values (1,'A','X')", []int32{CountDistinctReplaceDeletes, CountSourceRows}},
		{"replace into nation select * from nation", []int32{CountSourceRows}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.NoError(t, err)
			var counts []int32
			replaceWriters := 0
			for _, n := range p.GetQuery().Nodes {
				if n.UpdateCountCtx != nil {
					counts = append(counts, n.UpdateCountCtx.Column)
				}
				if n.NodeType == planpb.Node_MULTI_UPDATE && n.UpdateCtxList[0].SkipInsertOnNullPk {
					replaceWriters++
					require.Equal(t, tc.counts != nil, ReplaceReportsRowCounts(n.UpdateCtxList[0].TableDef))
				}
			}
			slices.Sort(counts)
			require.Equal(t, tc.counts, counts)
			require.Equal(t, 1, replaceWriters)
		})
	}
}

func TestInsertIgnoreFilterCounts(t *testing.T) {
	mock := NewMockOptimizer(true)
	addPositiveCheck(t, mock, "emp", "empno")
	p, err := runOneStmt(mock, t, "insert ignore into emp(empno,deptno) values (-1,10),(2,20)")
	require.NoError(t, err)
	q := p.GetQuery()
	var stages []int32
	var visit func(int32)
	visit = func(id int32) {
		node := q.Nodes[id]
		for _, child := range node.Children {
			visit(child)
		}
		if node.UpdateCountCtx != nil {
			stages = append(stages, node.UpdateCountCtx.Column)
		}
	}
	for _, step := range q.Steps {
		visit(step)
	}
	require.Len(t, stages, 3)
	require.Equal(t, []int32{CountIgnoreSourceRows, CountOrderedChecks}, stages[:2])
	require.GreaterOrEqual(t, stages[2], int32(0))
}

func TestInsertIgnoreSelfForeignKey(t *testing.T) {
	for _, tc := range []struct {
		sql                         string
		disabled, admission, detect bool
	}{
		{"insert ignore into self_ref (id,parent_id) values (1,null),(2,99)", false, true, false},
		{"insert ignore into self_ref (id,parent_id) select deptno,deptno from dept order by deptno", false, true, false},
		{"insert ignore into self_ref (id,parent_id) values (2,99)", false, true, false},
		{"insert ignore into self_ref (id,parent_id) values (1,null),(2,99)", true, false, false},
		{"insert into self_ref (id,parent_id) values (1,null),(2,99)", false, false, true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			mock := NewMockOptimizer(true)
			if tc.disabled {
				mock.ctxt.ResolveVariableFunc = func(name string, _, _ bool) (interface{}, error) {
					if name == "foreign_key_checks" {
						return int64(0), nil
					}
					return "", nil
				}
			}
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			q := p.GetQuery()
			require.Equal(t, tc.detect, len(q.DetectSqls) > 0)
			count := 0
			for _, n := range q.Nodes {
				if n.NodeType != planpb.Node_PROJECT || n.UpdateCountCtx == nil || n.UpdateCountCtx.Column < 0 {
					continue
				}
				count++
				require.Len(t, n.TableDef.Fkeys, 1)
				require.Zero(t, n.TableDef.Fkeys[0].ForeignTbl, "self metadata must remain unchanged")
				require.Len(t, n.ProjectList, int(n.UpdateCountCtx.Column)+6, "ordinal, self parent and primary key evidence")
			}
			require.Equal(t, tc.admission, count == 1)
		})
	}
}

func TestInsertIgnoreWarningSources(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		values    bool
	}{
		{"VALUES", "insert ignore into nation values (1,'a',1,'x'),(2,'b',cast('2x' as signed),'y')", true},
		{"SELECT", "insert ignore into nation select n_nationkey,n_name,cast(n_comment as signed),n_comment from nation order by n_nationkey limit 2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.NoError(t, err)
			q := p.GetQuery()
			var found, gaps bool
			for id, node := range q.Nodes {
				switch node.GetUpdateCountCtx().GetColumn() {
				case CountIgnoreSourceRows:
					projections, values := InsertWarningSources(q.Nodes, int32(id))
					if tc.values {
						require.Len(t, values, 1)
					} else {
						require.Len(t, projections, 1)
					}
					found = true
				case CountAfterUniqueKeys:
					gaps = true
				}
			}
			require.True(t, found)
			require.True(t, gaps)
		})
	}
}
