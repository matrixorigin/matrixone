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

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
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

func TestSumPushdownExactEligibility(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  types.Type
		want bool
	}{
		{"bigint", types.T_int64.ToType(), true},
		{"int", types.T_int32.ToType(), true},
		{"unsigned bigint", types.T_uint64.ToType(), true},
		{"decimal64", types.New(types.T_decimal64, 16, 2), true},
		{"decimal128", types.New(types.T_decimal128, 38, 2), true},
		{"decimal256", types.New(types.T_decimal256, 57, 2), false},
		{"float", types.T_float32.ToType(), false},
		{"double", types.T_float64.ToType(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arg := GetColExpr(makePlan2Type(&tc.typ), 1, 0)
			expr, err := BindFuncExprImplByPlanExpr(context.Background(), "sum", []*pb.Expr{arg})
			require.NoError(t, err)
			require.Equal(t, tc.want, sumPushdownExact(expr))
			if tc.want {
				expr.GetF().Func.Obj = int64(uint64(expr.GetF().Func.Obj) | function.Distinct)
				require.False(t, sumPushdownExact(expr))
			}
		})
	}
}

func TestSumPushdownDecimalPublication(t *testing.T) {
	b := buildHashOnPKTestBuilder(true, true)
	b.compCtx = &MockCompilerContext{ctx: context.Background()}
	b.ctxByNode = make([]*BindContext, 4)
	b.tag2NodeID = make(map[int32]int32)
	b.nextBindTag = 4
	left, right, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
	left.Stats, right.Stats = DefaultStats(), DefaultStats()
	argType := types.New(types.T_decimal128, 18, 0)
	arg := GetColExpr(makePlan2Type(&argType), left.BindingTags[0], 1)
	sum, err := BindFuncExprImplByPlanExpr(context.Background(), "sum", []*pb.Expr{arg})
	require.NoError(t, err)
	agg := &pb.Node{NodeType: pb.Node_AGG, NodeId: 3, Children: []int32{join.NodeId},
		BindingTags: []int32{3, 4}, AggList: []*pb.Expr{sum}, Stats: DefaultStats()}
	b.qry.Nodes = append(b.qry.Nodes, agg)
	projectID := applyExactSumPushdown(agg, join, left, 0, b)
	require.NotEqual(t, agg.NodeId, projectID)

	partial := b.qry.Nodes[join.Children[0]].AggList[0]
	require.Equal(t, int32(types.T_decimal256), partial.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(65), partial.GetF().Args[0].Typ.Width)
	final := b.qry.Nodes[projectID].ProjectList[0]
	final.GetF().Args[0].GetCol().RelPos = -1 // execution remaps the aggregate output

	for _, tc := range []struct {
		value string
		valid bool
	}{
		{"9999999999999999999999999999999999999999", true},
		{"10000000000000000000000000000000000000000", false},
		{"-10000000000000000000000000000000000000000", false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			input := batch.NewWithSize(1)
			input.Vecs[0] = vector.NewVec(makeTypeByPlan2Type(agg.AggList[0].Typ), proc.Mp())
			defer input.Clean(proc.Mp())
			value, err := types.ParseDecimal256(tc.value, 65, 0)
			require.NoError(t, err)
			require.NoError(t, vector.AppendFixed(input.Vecs[0], value, false, proc.Mp()))
			input.SetRowCount(1)
			exec, err := colexec.NewExpressionExecutor(proc, final)
			require.NoError(t, err)
			defer exec.Free()
			result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
			if !tc.valid {
				require.ErrorContains(t, err, "beyond the range")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.value, vector.GetFixedAtNoTypeCheck[types.Decimal256](result, 0).Format(0))
		})
	}
}

func TestSumPushdownJoinColumns(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*QueryBuilder)
		want   bool
	}{
		{"integer equality", nil, true},
		{"reversed equality", func(b *QueryBuilder) {
			args := b.qry.Nodes[2].OnList[0].GetF().Args
			args[0], args[1] = args[1], args[0]
		}, true},
		{"post-join filter", func(b *QueryBuilder) { b.qry.Nodes[2].FilterList = []*pb.Expr{makePlan2BoolConstExprWithType(true)} }, false},
		{"different key domains", func(b *QueryBuilder) { b.qry.Nodes[2].OnList[0].GetF().Args[0].Typ.Id = int32(types.T_int32) }, false},
		{"string equality", func(b *QueryBuilder) {
			for _, a := range b.qry.Nodes[2].OnList[0].GetF().Args {
				a.Typ.Id = int32(types.T_varchar)
			}
		}, true},
		{"binary equality", func(b *QueryBuilder) {
			for _, a := range b.qry.Nodes[2].OnList[0].GetF().Args {
				a.Typ.Id = int32(types.T_varbinary)
			}
		}, true},
		{"decimal scale mismatch", func(b *QueryBuilder) {
			args := b.qry.Nodes[2].OnList[0].GetF().Args
			args[0].Typ = pb.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 2}
			args[1].Typ = pb.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 3}
		}, false},
		{"floating key", func(b *QueryBuilder) {
			for _, a := range b.qry.Nodes[2].OnList[0].GetF().Args {
				a.Typ.Id = int32(types.T_float64)
			}
		}, false},
		{"collation mismatch", func(b *QueryBuilder) {
			args := b.qry.Nodes[2].OnList[0].GetF().Args
			args[0].Typ = pb.Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8)}
			args[1].Typ = pb.Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetBinary)}
		}, false},
		{"set domain", func(b *QueryBuilder) {
			for _, a := range b.qry.Nodes[2].OnList[0].GetF().Args {
				a.Typ = pb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
			}
		}, false},
		{"non-equality", func(b *QueryBuilder) { b.qry.Nodes[2].OnList[0].GetF().Func.ObjName = "<" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := buildHashOnPKTestBuilder(true, true)
			if tc.mutate != nil {
				tc.mutate(b)
			}
			l, r := sumPushdownJoinColumns(b.qry.Nodes[2], b.qry.Nodes[0], b.qry.Nodes[1])
			require.Equal(t, tc.want, l != nil && r != nil)
		})
	}
}
