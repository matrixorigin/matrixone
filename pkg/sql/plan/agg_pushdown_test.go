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
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestSumPushdownCostDecision(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		sourceNDV, otherRows, otherTotal, ndv float64
		otherMin                              float64
		otherMax                              float64
		worth, known                          bool
	}{
		{"repeated matching keys", 1000, 100000, 100000, 1000, 0, 999, true, true},
		{"a hot key among mostly unique keys", 1000, 100000, 100000, 90000, 0, 999, true, true},
		{"filter may select the hot key", 1000, 10000, 100000, 90000, 0, 999, true, true},
		{"estimated unique keys can still hide a hot value", 1000, 1000, 1000, 1000, 0, 999, true, true},
		{"near-unique keys can still have a hot value", 1000, 2000, 2000, 1980, 0, 999, true, true},
		{"near-unique source gains no compression", 1000000, 2000, 2000, 1980, 0, 999, false, true},
		{"disjoint keys", 1000, 100000, 100000, 1000, 10000, 10999, false, true},
		{"missing ndv", 1000, 100000, 100000, 0, 0, 999, false, false},
		{"invalid ndv", 1000, 100000, 100000, math.NaN(), 0, 999, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := buildHashOnPKTestBuilder(true, true)
			left, right, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
			left.TableDef.TblId, right.TableDef.TblId = 1, 2
			left.Stats, right.Stats = &pb.Stats{Outcnt: 1000000}, &pb.Stats{Outcnt: tc.otherRows}
			b.tag2Table = map[int32]*pb.TableDef{1: left.TableDef, 2: right.TableDef}
			cache := NewStatsCache()
			cache.Set(1, &statsinfo.StatsInfo{NdvMap: map[string]float64{"l_col": tc.sourceNDV}, MinValMap: map[string]float64{"l_col": 0}, MaxValMap: map[string]float64{"l_col": 999}})
			cache.Set(2, &statsinfo.StatsInfo{TableCnt: tc.otherTotal, NdvMap: map[string]float64{"r_pk": tc.ndv}, MinValMap: map[string]float64{"r_pk": tc.otherMin}, MaxValMap: map[string]float64{"r_pk": tc.otherMax}})
			b.compCtx = &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: cache}
			l, r := sumPushdownJoinColumns(join, left, right)
			worth, known := sumGroupingWorthwhile(b, left, right, l, r)
			require.Equal(t, tc.worth, worth)
			require.Equal(t, tc.known, known)
			if known && !worth {
				arg := GetColExpr(left.TableDef.Cols[0].Typ, 1, 0)
				sum, err := BindFuncExprImplByPlanExpr(context.Background(), "sum", []*pb.Expr{arg})
				require.NoError(t, err)
				agg := &pb.Node{AggList: []*pb.Expr{sum}, BindingTags: []int32{3, 4}}
				mode, _ := chooseSumPushdown(agg, join, left, right, b)
				require.Equal(t, sumPushdownNone, mode)
			}
		})
	}
	t.Run("incomplete stats retain source NDV fallback", func(t *testing.T) {
		b := buildHashOnPKTestBuilder(true, true)
		left, right, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
		left.TableDef.TblId, right.TableDef.TblId = 1, 2
		left.Stats, right.Stats, join.Stats.Outcnt = &pb.Stats{Outcnt: 20000}, DefaultStats(), 20000
		b.tag2Table = map[int32]*pb.TableDef{1: left.TableDef, 2: right.TableDef}
		cache := NewStatsCache()
		cache.Set(1, &statsinfo.StatsInfo{NdvMap: map[string]float64{"l_col": 1}})
		b.compCtx = &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: cache}
		arg := GetColExpr(left.TableDef.Cols[0].Typ, 1, 0)
		sum, err := BindFuncExprImplByPlanExpr(context.Background(), "sum", []*pb.Expr{arg})
		require.NoError(t, err)
		agg := &pb.Node{AggList: []*pb.Expr{sum}, BindingTags: []int32{3, 4}}
		mode, side := chooseSumPushdown(agg, join, left, right, b)
		require.Equal(t, sumPushdownWideGrouped, mode)
		require.Zero(t, side)
	})
}

func TestSumPushdownRequiresBoundedExactReaggregation(t *testing.T) {
	tests := []struct {
		name    string
		typ     types.Type
		bounded bool
		exact   bool
	}{
		{"bigint", types.T_int64.ToType(), true, true},
		{"decimal64", types.New(types.T_decimal64, 18, 2), true, true},
		{"decimal128 with narrow declared precision", types.New(types.T_decimal128, 18, 2), false, true},
		{"decimal128 unbounded", types.New(types.T_decimal128, 19, 2), false, true},
		{"decimal256 with narrow declared precision", types.New(types.T_decimal256, 57, 2), false, false},
		{"decimal256 unbounded", types.New(types.T_decimal256, 58, 2), false, false},
		{"int changes result type", types.T_int32.ToType(), false, true},
		{"unsigned bigint", types.T_uint64.ToType(), false, true},
		{"float", types.T_float32.ToType(), false, false},
		{"double", types.T_float64.ToType(), false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			arg := GetColExpr(makePlan2Type(&tc.typ), 1, 0)
			expr, err := BindFuncExprImplByPlanExpr(context.Background(), "sum", []*pb.Expr{arg})
			require.NoError(t, err)
			require.Equal(t, tc.bounded, sumPushdownSafe(expr))
			require.Equal(t, tc.exact, sumPushdownExact(expr))
			if tc.exact {
				expr.GetF().Func.Obj = int64(uint64(expr.GetF().Func.Obj) | function.Distinct)
				require.False(t, sumPushdownSafe(expr), "partial DISTINCT sums cannot establish global DISTINCT")
				require.False(t, sumPushdownExact(expr), "partial DISTINCT sums cannot establish global DISTINCT")
			}
		})
	}
}

func TestSumPushdownRequiresUniqueExactJoin(t *testing.T) {
	boundedKeys := func(b *QueryBuilder) {
		for i, node := range b.qry.Nodes[:2] {
			id := int64(i + 1)
			table := node.TableDef
			table.TblId, table.TableType = uint64(id), catalog.SystemOrdinaryRel
			node.ObjRef = &pb.ObjectRef{Obj: id}
			table.Cols = append(table.Cols, &pb.ColDef{Name: "id", Typ: pb.Type{Id: int32(types.T_int32)}})
			table.Name2ColIndex["id"] = 1
			table.Pkey = &pb.PrimaryKeyDef{Names: []string{"id"}}
		}
	}
	tests := []struct {
		name   string
		mutate func(*QueryBuilder)
		want   bool
	}{
		{"single integer primary key", nil, true},
		{"non-unique join bounded by both primary keys", boundedKeys, true},
		{"non-unique join with unbounded product", func(b *QueryBuilder) {
			boundedKeys(b)
			b.qry.Nodes[1].TableDef.Cols[1].Typ.Id = int32(types.T_int64)
		}, false},
		{"reversed equality", func(b *QueryBuilder) {
			args := b.qry.Nodes[2].OnList[0].GetF().Args
			args[0], args[1] = args[1], args[0]
		}, true},
		{"missing primary key", func(b *QueryBuilder) { b.qry.Nodes[1].TableDef.Pkey = nil }, false},
		{"composite primary key", func(b *QueryBuilder) {
			b.qry.Nodes[1].TableDef.Pkey.Names = []string{"r_pk", "other"}
		}, false},
		{"missing key mapping", func(b *QueryBuilder) { delete(b.qry.Nodes[1].TableDef.Name2ColIndex, "r_pk") }, false},
		{"external relation cannot prove uniqueness", func(b *QueryBuilder) {
			b.qry.Nodes[1].TableDef.TableType = catalog.SystemExternalRel
		}, false},
		{"post-join filter", func(b *QueryBuilder) { b.qry.Nodes[2].FilterList = []*pb.Expr{constTrue} }, false},
		{"different key domains", func(b *QueryBuilder) {
			b.qry.Nodes[2].OnList[0].GetF().Args[0].Typ.Id = int32(types.T_int32)
		}, false},
		{"non-equality", func(b *QueryBuilder) { b.qry.Nodes[2].OnList[0].GetF().Func.ObjName = "<" }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			builder := buildHashOnPKTestBuilder(true, true)
			for i, node := range builder.qry.Nodes[:2] {
				id := int64(i + 1)
				node.TableDef.TblId, node.TableDef.TableType = uint64(id), catalog.SystemOrdinaryRel
				node.ObjRef = &pb.ObjectRef{Obj: id}
			}
			if tc.mutate != nil {
				tc.mutate(builder)
			}
			left, right := builder.qry.Nodes[0], builder.qry.Nodes[1]
			_, rightKey := sumPushdownJoinColumns(builder.qry.Nodes[2], left, right)
			got := rightKey != nil && sumPushdownJoinBounded(left, right, rightKey)
			require.Equal(t, tc.want, got)
		})
	}
}

func sumBoundTestScan(id int64, pk types.T) *pb.Node {
	return &pb.Node{
		NodeType: pb.Node_TABLE_SCAN,
		ObjRef:   &pb.ObjectRef{Obj: id},
		TableDef: &pb.TableDef{
			TblId: uint64(id), TableType: catalog.SystemOrdinaryRel,
			Cols:          []*pb.ColDef{{Name: "id", Typ: pb.Type{Id: int32(pk)}}, {Name: "k", Typ: pb.Type{Id: int32(types.T_int32)}}},
			Pkey:          &pb.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0},
		},
	}
}

func TestSumPushdownProductBound(t *testing.T) {
	tests := []struct {
		name        string
		left, right types.T
		mutate      func(*pb.Node)
		want        bool
	}{
		{"at boundary", types.T_int32, types.T_uint32, nil, true},
		{"one key too wide", types.T_int32, types.T_int64, nil, false},
		{"non-integer key", types.T_varchar, types.T_int8, nil, false},
		{"partitioned table", types.T_int8, types.T_int8, func(n *pb.Node) { n.TableDef.FeatureFlag = features.Partitioned }, false},
		{"missing key mapping", types.T_int8, types.T_int8, func(n *pb.Node) { n.TableDef.Name2ColIndex = nil }, false},
		{"inconsistent key mapping", types.T_int8, types.T_int8, func(n *pb.Node) { n.TableDef.Cols[0].Name = "other" }, false},
		{"missing key definition", types.T_int8, types.T_int8, func(n *pb.Node) { n.TableDef.Pkey = nil }, false},
		{"composite key", types.T_int8, types.T_int8, func(n *pb.Node) { n.TableDef.Pkey.Names = append(n.TableDef.Pkey.Names, "other") }, false},
		{"different table identity", types.T_int8, types.T_int8, func(n *pb.Node) { n.ObjRef.Obj++ }, false},
		{"snapshot", types.T_int8, types.T_int8, func(n *pb.Node) { n.ScanSnapshot = &pb.Snapshot{TS: &timestamp.Timestamp{}} }, false},
		{"external table", types.T_int8, types.T_int8, func(n *pb.Node) { n.TableDef.TableType = catalog.SystemExternalRel }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			left, right := sumBoundTestScan(1, tc.left), sumBoundTestScan(2, tc.right)
			if tc.mutate != nil {
				tc.mutate(right)
			}
			require.Equal(t, tc.want, sumPushdownJoinBounded(left, right, &pb.ColRef{ColPos: 1}))
		})
	}
}

func TestSumPushdownJoinKeyEquality(t *testing.T) {
	for _, tc := range []struct {
		name        string
		left, right pb.Type
		want        bool
	}{
		{"integer", pb.Type{Id: int32(types.T_int32)}, pb.Type{Id: int32(types.T_int32)}, true},
		{"varchar", pb.Type{Id: int32(types.T_varchar)}, pb.Type{Id: int32(types.T_varchar)}, true},
		{"binary", pb.Type{Id: int32(types.T_varbinary)}, pb.Type{Id: int32(types.T_varbinary)}, true},
		{"decimal same scale", pb.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 2}, pb.Type{Id: int32(types.T_decimal128), Width: 30, Scale: 2}, true},
		{"decimal different scale", pb.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 2}, pb.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 3}, false},
		{"floating key", pb.Type{Id: int32(types.T_float64)}, pb.Type{Id: int32(types.T_float64)}, false},
		{"string with nonzero encoding", pb.Type{Id: int32(types.T_varchar), EnumEncoding: types.EnumEncodingFramed}, pb.Type{Id: int32(types.T_varchar), EnumEncoding: types.EnumEncodingFramed}, false},
		{"set domain", pb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}, pb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := buildHashOnPKTestBuilder(true, true)
			args := b.qry.Nodes[2].OnList[0].GetF().Args
			args[0].Typ, args[1].Typ = tc.left, tc.right
			left, right := sumPushdownJoinColumns(b.qry.Nodes[2], b.qry.Nodes[0], b.qry.Nodes[1])
			require.Equal(t, tc.want, left != nil && right != nil)
		})
	}
}
