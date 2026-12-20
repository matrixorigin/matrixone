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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestFindRecursiveLookup(t *testing.T) {
	bigint := planpb.Type{Id: int32(types.T_int64)}
	col := func(typ planpb.Type, rel, pos int32) *planpb.Expr {
		return &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: rel, ColPos: pos}}}
	}
	cmp := func(op string, left, right *planpb.Expr) *planpb.Expr {
		expr, err := BindFuncExprImplByPlanExpr(context.Background(), op, []*planpb.Expr{left, right})
		require.NoError(t, err)
		return expr
	}
	for _, tc := range []struct {
		name     string
		edit     func(join, scan *planpb.Node)
		refused  bool
		notOnPk  bool
		keyName  string
		probePos int32
	}{
		{name: "primary key", keyName: "src"},
		{name: "reversed condition", keyName: "src", edit: func(join, _ *planpb.Node) {
			join.OnList[0] = cmp("=", col(bigint, 1, 1), col(bigint, 0, 0))
		}},
		{name: "second condition", keyName: "src", probePos: 2, edit: func(join, _ *planpb.Node) {
			join.OnList = []*planpb.Expr{cmp("=", col(bigint, 0, 0), col(bigint, 1, 0)), cmp("=", col(bigint, 0, 2), col(bigint, 1, 1))}
		}},
		{name: "leading column of a composite key", keyName: "src", notOnPk: true, edit: func(_, scan *planpb.Node) {
			scan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"src", "dst"}}
		}},
		{name: "cluster key", keyName: "src", notOnPk: true, edit: func(_, scan *planpb.Node) {
			scan.TableDef.Pkey = nil
			scan.TableDef.ClusterBy = &planpb.ClusterByDef{Name: "src"}
		}},
		{name: "cast recursive column", keyName: "src", edit: func(join, _ *planpb.Node) {
			cast, err := appendCastBeforeExpr(context.Background(), col(planpb.Type{Id: int32(types.T_int32)}, 0, 0), bigint)
			require.NoError(t, err)
			join.OnList[0] = cmp("=", cast, col(bigint, 1, 1))
		}},
		{name: "safe filter", keyName: "src", edit: func(_, scan *planpb.Node) {
			scan.FilterList = []*planpb.Expr{cmp(">", col(bigint, 0, 0), makePlan2Int64ConstExprWithType(3))}
		}},
		{name: "second key column", refused: true, edit: func(_, scan *planpb.Node) {
			scan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"dst", "src"}}
		}},
		{name: "no key", refused: true, edit: func(_, scan *planpb.Node) {
			scan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName, Names: []string{catalog.FakePrimaryKeyColName}}
		}},
		{name: "range condition", refused: true, edit: func(join, _ *planpb.Node) {
			join.OnList[0] = cmp(">", col(bigint, 0, 0), col(bigint, 1, 1))
		}},
		{name: "cast key column", refused: true, edit: func(join, _ *planpb.Node) {
			cast, err := appendCastBeforeExpr(context.Background(), col(planpb.Type{Id: int32(types.T_int32)}, 1, 1), bigint)
			require.NoError(t, err)
			join.OnList[0] = cmp("=", col(bigint, 0, 0), cast)
		}},
		{name: "small table", refused: true, edit: func(_, scan *planpb.Node) { scan.Stats.TableCnt = minRecursiveLookupRows - 1 }},
		{name: "left join", refused: true, edit: func(join, _ *planpb.Node) { join.JoinType = planpb.Node_LEFT }},
		{name: "right join", refused: true, edit: func(join, _ *planpb.Node) { join.IsRightJoin = true }},
		{name: "shuffled join", refused: true, edit: func(join, _ *planpb.Node) {
			join.Stats = &planpb.Stats{HashmapStats: &planpb.HashMapStats{Shuffle: true}}
		}},
		{name: "not a table scan", refused: true, edit: func(_, scan *planpb.Node) { scan.NodeType = planpb.Node_FILTER }},
		{name: "limited scan", refused: true, edit: func(_, scan *planpb.Node) { scan.Limit = makePlan2Int64ConstExprWithType(1) }},
		{name: "partitioned table", refused: true, edit: func(_, scan *planpb.Node) { scan.TableDef.FeatureFlag = features.Partitioned }},
		{name: "scan that waits for another filter", refused: true, edit: func(_, scan *planpb.Node) {
			scan.RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: 1}}
		}},
		{name: "filter that can fail", refused: true, edit: func(_, scan *planpb.Node) {
			div := cmp("/", col(planpb.Type{Id: int32(types.T_float64)}, 0, 0), col(planpb.Type{Id: int32(types.T_float64)}, 0, 1))
			scan.FilterList = []*planpb.Expr{cmp(">", div, makePlan2Float64ConstExprWithType(1))}
		}},
		{name: "projection that can fail", refused: true, edit: func(_, scan *planpb.Node) {
			scan.ProjectList[0] = cmp("/", col(bigint, 0, 0), col(bigint, 0, 1))
		}},
		{name: "key with a collation", refused: true, edit: func(_, scan *planpb.Node) { scan.TableDef.Cols[1].Typ.CollationVersion = 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scan := &planpb.Node{NodeId: 1, NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{},
				Stats: &planpb.Stats{TableCnt: minRecursiveLookupRows, BlockNum: 13},
				TableDef: &planpb.TableDef{
					Cols: []*planpb.ColDef{{Name: "dst", Typ: bigint}, {Name: "src", Typ: bigint}},
					Pkey: &planpb.PrimaryKeyDef{PkeyColName: "src", Names: []string{"src"}},
				},
				ProjectList: []*planpb.Expr{col(bigint, 0, 0), col(bigint, 0, 1)}}
			join := &planpb.Node{NodeId: 2, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER, Children: []int32{0, 1},
				OnList: []*planpb.Expr{cmp("=", col(bigint, 0, 0), col(bigint, 1, 1))}}
			if tc.edit != nil {
				tc.edit(join, scan)
			}
			lookup, ok := FindRecursiveLookup(context.Background(), "", []*planpb.Node{{NodeType: planpb.Node_RECURSIVE_SCAN}, scan, join}, join)
			require.Equal(t, !tc.refused, ok)
			if tc.refused {
				return
			}
			require.Equal(t, tc.keyName, lookup.TableKey.GetCol().Name)
			require.EqualValues(t, 1, lookup.TableKey.GetCol().ColPos)
			require.Equal(t, tc.notOnPk, lookup.NotOnPk)
			probe := lookup.ProbeKey
			if fn := probe.GetF(); fn != nil {
				require.Equal(t, int32(function.CAST), int32(fn.Func.Obj>>32))
				probe = fn.Args[0]
			}
			require.Equal(t, tc.probePos, probe.GetCol().ColPos)
		})
	}
}
