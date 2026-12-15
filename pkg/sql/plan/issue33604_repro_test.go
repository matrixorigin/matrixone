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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestUniqueIndexOrRangeWithBroadScanEstimate(t *testing.T) {
	mock := NewMockOptimizer(true)
	idx := mock.ctxt.tables["single_idx_t"].Indexes[0]
	idx.Unique = true
	idx.IndexName = "uk_val"
	builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, true)
	bindCtx := NewBindContext(builder, nil)
	objRef, tableDef, err := builder.compCtx.Resolve("tpch", "single_idx_t", nil)
	require.NoError(t, err)
	tag := builder.genNewBindTag()
	intType := planpb.Type{Id: int32(types.T_int32)}
	boolType := planpb.Type{Id: int32(types.T_bool)}
	bound := func(op string, v int32) *planpb.Expr {
		return &planpb.Expr{Typ: boolType, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: op},
			Args: []*planpb.Expr{
				{Typ: intType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: tag, ColPos: 1, Name: "val"}}},
				{Typ: intType, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I32Val{I32Val: v}}}},
			},
		}}}
	}
	join := func(name string, args ...*planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Typ: boolType, Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: name}, Args: args}}}
	}
	arms := make([]*planpb.Expr, 0, 10)
	for i := int32(1); i <= 10; i++ {
		upper := i * 10_000_000
		arms = append(arms, join("and", bound(">", upper-10), bound("<", upper)))
	}
	filter := join("or", arms...)
	filter.Selectivity = 0.5
	wide := join("or", join("and", bound(">", 0), bound("<", 20_000)), arms[1])
	wideCandidate, _, ok := builder.indexOrRangeCandidate(wide)
	require.True(t, ok)
	require.False(t, boundedUniqueOrRange(wideCandidate, InFilterCardLimitNonPK),
		"a wide range must still obey the scan cost guard")
	stats := &planpb.Stats{TableCnt: 1_000_000_000, Outcnt: 500_000_000, Selectivity: 0.5, BlockNum: 120_000}
	node := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: objRef, TableDef: tableDef,
		BindingTags: []int32{tag}, FilterList: []*planpb.Expr{filter}, Stats: stats}
	scanID := builder.appendNode(node, bindCtx)
	// Restore the broad estimate after appendNode derives scan statistics.
	node.Stats = stats
	rootID := builder.applyIndicesForFiltersRegularIndexCandidates(scanID, node,
		map[[2]int32]int{{tag, 0}: 1, {tag, 1}: 1}, nil, nil, true)
	require.NotEqual(t, scanID, rootID, "ten narrow ranges should use the unique index even with broad OR statistics")
	var uniqueScan bool
	for _, planNode := range builder.qry.Nodes {
		if planNode.IndexScanInfo.IsIndexScan && planNode.IndexScanInfo.IndexName == "uk_val" {
			uniqueScan = true
		}
	}
	require.True(t, uniqueScan)
}

func TestBoundedUniqueOrRangeBudgetAndBounds(t *testing.T) {
	boolType := planpb.Type{Id: int32(types.T_bool)}
	column := func(typ types.T) *planpb.Expr {
		return &planpb.Expr{Typ: planpb.Type{Id: int32(typ)}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1, ColPos: 1}}}
	}
	between := func(typ types.T, lower, upper *planpb.Expr, flag uint8) *planpb.Expr {
		return &planpb.Expr{Typ: boolType, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "in_range"},
			Args: []*planpb.Expr{column(typ), lower, upper, MakePlan2Uint8ConstExprWithType(flag)},
		}}}
	}
	union := func(args ...*planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Typ: boolType, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "or"}, Args: args,
		}}}
	}

	signed := between(types.T_int64, MakePlan2Int64ConstExprWithType(-2), MakePlan2Int64ConstExprWithType(2), 0)
	require.True(t, boundedUniqueOrRange(signed, 5))
	require.False(t, boundedUniqueOrRange(signed, 4))
	require.True(t, boundedUniqueOrRange(union(signed, signed), 10))
	require.False(t, boundedUniqueOrRange(union(signed, signed), 9))

	open := between(types.T_int64, MakePlan2Int64ConstExprWithType(-2), MakePlan2Int64ConstExprWithType(2), 3)
	require.True(t, boundedUniqueOrRange(open, 3), "exclusive bounds leave three candidate keys")
	require.False(t, boundedUniqueOrRange(open, 2))

	maxUnsigned := ^uint64(0)
	unsigned := between(types.T_uint64, MakePlan2Uint64ConstExprWithType(maxUnsigned-2), MakePlan2Uint64ConstExprWithType(maxUnsigned), 0)
	require.True(t, boundedUniqueOrRange(unsigned, 3))
	require.False(t, boundedUniqueOrRange(unsigned, 2))
	require.False(t, boundedUniqueOrRange(between(types.T_uint64, MakePlan2Uint64ConstExprWithType(4), MakePlan2Uint64ConstExprWithType(3), 0), 10))
	require.False(t, boundedUniqueOrRange(between(types.T_int64, MakePlan2Int64ConstExprWithType(-1<<63), MakePlan2Int64ConstExprWithType(1<<63-1), 0), 10))

	require.False(t, boundedUniqueOrRange(between(types.T_int64, column(types.T_int64), MakePlan2Int64ConstExprWithType(2), 0), 10))
	require.False(t, boundedUniqueOrRange(between(types.T_int64, MakePlan2Int64ConstExprWithType(2), column(types.T_int64), 0), 10))
	require.False(t, boundedUniqueOrRange(between(types.T_float64, MakePlan2Int64ConstExprWithType(1), MakePlan2Int64ConstExprWithType(2), 0), 10))
	require.False(t, boundedUniqueOrRange(between(types.T_int64, MakePlan2Int64ConstExprWithType(1), MakePlan2Int64ConstExprWithType(2), 4), 10))
	require.False(t, boundedUniqueOrRange(signed, 0))
	require.False(t, boundedUniqueOrRange(nil, 10))
}
