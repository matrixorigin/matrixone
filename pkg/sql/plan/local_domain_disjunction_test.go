// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// The independent filters on brand, size and container each mention one
// column. Only a condition keeping them together rules out crossed pairs.
func checkDomainBuildDisjunction(t *testing.T, q *Query, enabled bool) {
	t.Helper()
	var build, residual int
	for _, n := range q.Nodes {
		for _, pred := range n.FilterList {
			if pred.GetF().GetFunc().GetObjName() != "or" {
				continue
			}
			var arms []*Expr
			flattenLogicalExpressions(pred, "or", &arms)
			if n.NodeType == planpb.Node_FILTER {
				require.Len(t, arms, 3)
				residual++
				continue
			}
			if n.NodeType != planpb.Node_TABLE_SCAN || n.TableDef.Name != "part" {
				continue
			}
			for _, arm := range arms {
				var names []string
				require.NoError(t, planpb.VisitExprTree(arm, func(e *Expr) error {
					if c := e.GetCol(); c != nil {
						require.Zero(t, c.RelPos)
						require.GreaterOrEqual(t, c.ColPos, int32(0))
						require.Less(t, int(c.ColPos), len(n.TableDef.Cols))
						names = append(names, n.TableDef.Cols[c.ColPos].Name)
					}
					return nil
				}))
				if len(names) > 1 {
					require.ElementsMatch(t, []string{"p_brand", "p_container", "p_size"}, names)
					build++
				}
			}
		}
	}
	require.Equal(t, 1, residual, "preserve the original filter over the join")
	if enabled {
		require.Equal(t, 3, build, "one correlated build condition for each arm")
	} else {
		require.Zero(t, build)
	}
}

func TestLocalDomainBuildDisjunction(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := planpb.Type{Id: int32(types.T_int64)}
	col := func(pos int32) *Expr { return GetColExpr(typ, 0, pos) }
	bind := func(op string, a, b *Expr) *Expr { return mustBindFunction(t, proc.Ctx, op, []*Expr{a, b}) }
	eq := func(at int32, val int64) *Expr { return bind("=", col(at), MakePlan2Int64ConstExprWithType(val)) }
	// Scan layout is a,b, scan projection b,a, join output b,probe,a.
	build := &Node{ProjectList: []*Expr{col(1), col(0)}, TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "a", Typ: typ}, {Name: "b", Typ: typ}}}}
	join := &Node{ProjectList: []*Expr{GetColExpr(typ, 1, 0), col(0), GetColExpr(typ, 1, 1)}}
	arm := func(a, b, p int64) *Expr { return bind("and", bind("and", eq(2, a), eq(1, p)), eq(0, b)) }
	first := arm(1, 3, 5)
	predicate := bind("or", bind("or", first, arm(2, 4, 7)), arm(1, 3, 9))
	before := DeepCopyExpr(predicate)
	projected := domainBuildDisjunction(predicate, join, build)
	require.NotNil(t, projected)
	require.True(t, exprStructuralEqual(before, predicate), "the join filter retains its original column positions")
	input := batch.NewWithTypes([]types.Type{types.T_int64.ToType(), types.T_int64.ToType()}, proc.Mp())
	defer input.Clean(proc.Mp())
	for i, pair := range [][2]int64{{1, 3}, {1, 4}, {2, 3}, {2, 4}, {1, 3}, {1, 3}} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], pair[0], i == 4, proc.Mp()))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], pair[1], i == 5, proc.Mp()))
	}
	input.SetRowCount(6)
	result, free, err := colexec.GetReadonlyResultFromExpression(proc, projected, []*batch.Batch{input})
	require.NoError(t, err)
	defer free()
	for i, want := range []bool{true, false, false, true} {
		require.False(t, result.IsNull(uint64(i)))
		require.Equal(t, want, vector.GetFixedAtWithTypeCheck[bool](result, i))
	}
	require.True(t, result.IsNull(4))
	require.True(t, result.IsNull(5))

	// Exercise admission separately from deriving the predicate. A simple
	// conjunction may use the exact scan program and must keep it.
	build.NodeType, build.Stats = planpb.Node_TABLE_SCAN, &planpb.Stats{TableCnt: 100, Outcnt: 5}
	probe := &Node{NodeType: planpb.Node_TABLE_SCAN, Stats: &planpb.Stats{TableCnt: 2000}}
	join.NodeType, join.JoinType, join.Children = planpb.Node_JOIN, planpb.Node_INNER, []int32{0, 1}
	join.OnList = []*Expr{makeRuntimeFilterTestEq(typ, 0, 1, 0, 0)}
	filter := &Node{NodeType: planpb.Node_FILTER, Children: []int32{2}, FilterList: []*Expr{predicate}}
	q := &Query{Steps: []int32{3}, Nodes: []*Node{probe, build, join, filter},
		LocalRuntimeFilterDomains: []*planpb.LocalRuntimeFilterDomain{{SourceScanNodeId: 1, Targets: []*planpb.LocalRuntimeFilterTarget{{ScanNodeId: 0}}}}}
	build.FilterList = []*Expr{eq(1, 3)}
	restrictDomainBuildRows(q)
	require.Len(t, build.FilterList, 1)
	build.FilterList = []*Expr{bind("or", eq(1, 3), eq(1, 4))}
	// An otherwise rejected pair can consume the join's LIMIT or OFFSET
	// before the residual sees it. Keep the original order of operations.
	for _, node := range []*Node{join, filter} {
		node.Limit = MakePlan2Int64ConstExprWithType(1)
		restrictDomainBuildRows(q)
		require.Len(t, build.FilterList, 1, "preserve LIMIT on %s", node.NodeType)
		node.Limit = nil
		node.Offset = MakePlan2Int64ConstExprWithType(1)
		restrictDomainBuildRows(q)
		require.Len(t, build.FilterList, 1, "preserve OFFSET on %s", node.NodeType)
		node.Offset = nil
	}
	restrictDomainBuildRows(q)
	restrictDomainBuildRows(q)
	require.Len(t, build.FilterList, 2, "do not add the same predicate twice")

	require.Nil(t, domainBuildDisjunction(bind("or", first, eq(1, 7)), join, build), "arm without a build term")
	require.Nil(t, domainBuildDisjunction(bind("or", first, bind("and", eq(1, 7), eq(0, 3))), join, build), "only one build column")
	join.ProjectList[2].GetCol().ColPos = 2
	require.Nil(t, domainBuildDisjunction(predicate, join, build), "invalid remapping")
	join.ProjectList[2].GetCol().ColPos = 1
	build.ProjectList[1].Typ.Charset++
	require.Nil(t, domainBuildDisjunction(predicate, join, build), "changed comparison domain")
}
