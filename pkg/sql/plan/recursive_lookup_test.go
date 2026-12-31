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
		expr := mustBindFunction(t, context.Background(), op, []*planpb.Expr{left, right})
		return expr
	}
	for _, tc := range []struct {
		name       string
		edit       func(join, scan *planpb.Node)
		refused    bool
		notOnPk    bool
		nonLeading bool
		keyName    string
		probePos   int32
	}{
		{name: "primary key", keyName: "src"},
		{name: "reversed condition", keyName: "src", edit: func(join, _ *planpb.Node) {
			join.OnList[0] = cmp("=", col(bigint, 1, 1), col(bigint, 0, 0))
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
		{name: "non-leading integer", keyName: "src", notOnPk: true, nonLeading: true, edit: func(_, scan *planpb.Node) {
			scan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "dst", Names: []string{"dst"}}
			scan.Stats = &planpb.Stats{TableCnt: 1 << 20, BlockNum: 128}
		}},
		{name: "near one match per row keeps parallel build", refused: true, edit: func(join, scan *planpb.Node) {
			scan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "dst", Names: []string{"dst"}}
			scan.Stats = &planpb.Stats{TableCnt: 1 << 20, BlockNum: 128}
			join.Stats = &planpb.Stats{Outcnt: 59}
		}},
		{name: "leading key takes precedence", keyName: "src", probePos: 2, edit: func(join, scan *planpb.Node) {
			scan.Stats = &planpb.Stats{TableCnt: 1 << 20, BlockNum: 128}
			join.OnList = []*planpb.Expr{cmp("=", col(bigint, 0, 0), col(bigint, 1, 0)), cmp("=", col(bigint, 0, 2), col(bigint, 1, 1))}
		}},
		{name: "wide non-leading scan", refused: true, edit: func(_, scan *planpb.Node) {
			scan.Stats = &planpb.Stats{TableCnt: 1 << 20, BlockNum: 128}
			scan.TableDef.Pkey.PkeyColName, scan.TableDef.Pkey.Names = "dst", []string{"dst"}
			scan.TableDef.Cols = append(scan.TableDef.Cols, &planpb.ColDef{Name: "weight", Typ: bigint})
		}},
		{name: "non-integer payload", refused: true, edit: func(_, scan *planpb.Node) {
			scan.Stats = &planpb.Stats{TableCnt: 1 << 20, BlockNum: 128}
			scan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "dst", Names: []string{"dst"}}
			scan.TableDef.Cols[0].Typ.Id = int32(types.T_varchar)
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
			join := &planpb.Node{NodeId: 2, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER, Children: []int32{0, 1}, Stats: &planpb.Stats{Outcnt: 100},
				OnList: []*planpb.Expr{cmp("=", col(bigint, 0, 0), col(bigint, 1, 1))}}
			if tc.edit != nil {
				tc.edit(join, scan)
			}
			lookup, ok := FindRecursiveLookup(context.Background(), "", []*planpb.Node{{NodeType: planpb.Node_RECURSIVE_SCAN, Stats: &planpb.Stats{Outcnt: 50}}, scan, join}, join)
			require.Equal(t, !tc.refused, ok)
			if tc.refused {
				return
			}
			require.Equal(t, tc.keyName, lookup.TableKey.GetCol().Name)
			require.EqualValues(t, 1, lookup.TableKey.GetCol().ColPos)
			require.Equal(t, tc.notOnPk, lookup.NotOnPk)
			require.Equal(t, tc.nonLeading, lookup.NonLeading)
			probe := lookup.ProbeKey
			if fn := probe.GetF(); fn != nil {
				require.Equal(t, int32(function.CAST), int32(fn.Func.Obj>>32))
				probe = fn.Args[0]
			}
			require.Equal(t, tc.probePos, probe.GetCol().ColPos)
		})
	}
}

func TestRecursiveCoveringIndex(t *testing.T) {
	ctx := newEncodedExistsPlanTestContext(t, 500)
	table := ctx.tables["cost_activity"]
	table.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "activity_id", Names: []string{"activity_id"}, Cols: []uint64{1}}
	table.Cols[0].Primary, table.Cols[0].Pkidx, table.Cols[1].Pkidx = false, 0, 1
	addCostActivityRegularIndex(t, ctx, "idx_amount", []string{"amount", catalog.CreateAlias("activity_id")}, true)
	ctx.tables["__mo_idx_amount"].Cols[1].Typ = table.Cols[1].Typ
	opt := &encodedIndexPlanTestOptimizer{ctx: ctx}
	for _, tc := range []struct {
		hint      string
		invisible bool
		prefix    bool
	}{{prefix: true}, {hint: "ignore index(idx_amount)"}, {invisible: true}} {
		catalog.SetIndexVisibility(table.Indexes[0], !tc.invisible)
		sql := "with recursive r(k) as (select cast(1 as signed) union select activity_id from r join cost_activity " + tc.hint + " on k=amount) select * from r"
		q := mustPlan(t, opt, sql).GetQuery()
		var found bool
		for id := range cteReachablePlanNodes(q) {
			n := q.Nodes[id]
			if n.NodeType != planpb.Node_JOIN || len(n.Children) != 2 || q.Nodes[n.Children[0]].NodeType != planpb.Node_RECURSIVE_SCAN {
				continue
			}
			scan := q.Nodes[n.Children[1]]
			if tc.prefix {
				_, ok := FindRecursiveLookup(t.Context(), "", q.Nodes, n)
				require.False(t, ok, "a small packed index cannot amortize prefix scans")
				scan.Stats.TableCnt = 1 << 20
			}
			lookup, ok := FindRecursiveLookup(t.Context(), "", q.Nodes, n)
			require.True(t, ok, sql)
			require.True(t, lookup.NonLeading)
			require.False(t, scan.IndexScanInfo.IsIndexScan)
			require.Equal(t, "cost_activity", scan.TableDef.Name)
			original := scan.ProjectList
			cover := lookup.CoveringScan(t.Context(), scan, ctx.tables["__mo_idx_amount"])
			require.Equal(t, tc.prefix, cover != nil)
			require.Equal(t, tc.prefix, lookup.MatchPrefix, sql)
			if tc.prefix {
				require.Equal(t, "serial", lookup.ProbeKey.GetF().Func.GetObjName())
				require.Equal(t, catalog.IndexTableIndexColName, lookup.TableKey.GetCol().Name)
				require.True(t, cover.IndexScanInfo.IsIndexScan)
				require.Len(t, cover.ProjectList, len(original))
				for i, e := range original {
					require.NotNil(t, e.GetCol())
					require.Equal(t, e.Typ.Id, cover.ProjectList[i].Typ.Id)
				}
			}
			found = true
		}
		require.True(t, found, sql)
	}
}

func TestRecursiveCoveringIndexWidth(t *testing.T) {
	// Only the indexed column is projected. A wide primary key would
	// otherwise be invisible to canFilterRecursiveScan.
	bigint := planpb.Type{Id: int32(types.T_int64)}
	binary := func(width int32) planpb.Type {
		return planpb.Type{Id: int32(types.T_varbinary), Width: width}
	}
	for _, tc := range []struct {
		name        string
		indexed, pk planpb.Type
		want        bool
	}{
		{"binary 7", bigint, binary(7), false},
		{"binary 8", bigint, binary(8), false},
		{"binary 9", bigint, binary(9), false},
		{"wide primary key", bigint, binary(512), false},
		{"unknown width", bigint, binary(0), false},
		{"integer", bigint, bigint, true},
		{"smallint", planpb.Type{Id: int32(types.T_int16)}, bigint, true},
		{"unsigned", planpb.Type{Id: int32(types.T_uint32)}, planpb.Type{Id: int32(types.T_uint64)}, true},
		{"wide index", binary(512), bigint, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, unique := range []bool{true, false} {
				info := planpb.IndexScanInfo{IndexTableName: "idx_dst", IsUnique: unique, Parts: []string{"dst"}}
				key := tc.indexed
				if !unique {
					info.Parts = append(info.Parts, catalog.CreateAlias("id"))
					key = planpb.Type{Id: int32(types.T_varchar)}
				}
				scan := &planpb.Node{
					IndexScanInfo: info,
					ObjRef:        &planpb.ObjectRef{SchemaName: "db"},
					TableDef: &planpb.TableDef{
						Pkey: &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
						Cols: []*planpb.ColDef{{Name: "dst", Typ: tc.indexed}},
					},
					ProjectList: []*planpb.Expr{GetColExpr(tc.indexed, 0, 0)},
				}
				hidden := &planpb.TableDef{Name: info.IndexTableName, Cols: []*planpb.ColDef{
					{Name: catalog.IndexTableIndexColName, Typ: key},
					{Name: catalog.IndexTablePrimaryColName, Typ: tc.pk},
				}}
				lookup := RecursiveLookup{NonLeading: true, ProbeKey: GetColExpr(tc.indexed, 0, 0), TableKey: GetColExpr(tc.indexed, 0, 0)}
				lookup.TableKey.GetCol().Name = "dst"
				cover := lookup.CoveringScan(t.Context(), scan, hidden)
				require.Equal(t, tc.want, cover != nil, "unique=%v", unique)
				require.Equal(t, tc.want && !unique, lookup.MatchPrefix)
				if !tc.want {
					require.Equal(t, "dst", lookup.TableKey.GetCol().Name)
					require.NotNil(t, lookup.ProbeKey.GetCol())
				}
			}
		})
	}
}
