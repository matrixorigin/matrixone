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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestCorrelatedSetScanDomainRequiresRowPreservingJoins(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	scan := func(tag int32) *plan.Node {
		return &plan.Node{
			NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{tag},
			TableDef: &plan.TableDef{
				TableType:     catalog.SystemOrdinaryRel,
				Name2ColIndex: map[string]int32{catalog.Row_ID: 0},
				Cols:          []*plan.ColDef{{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid)}}},
			},
		}
	}
	join := &plan.Node{NodeType: plan.Node_JOIN, Children: []int32{0, 1}}
	builder.qry.Nodes = []*plan.Node{scan(1), scan(2), join}
	builder.tag2NodeID[1], builder.tag2NodeID[2] = 0, 1
	for _, test := range []struct {
		name         string
		kind         plan.Node_JoinType
		tag          int32
		wantScan     bool
		wantIdentity bool
	}{
		{"inner filters left", plan.Node_INNER, 1, false, true},
		{"inner filters right", plan.Node_INNER, 2, false, true},
		{"semi filters left", plan.Node_SEMI, 1, false, false},
		{"anti filters left", plan.Node_ANTI, 1, false, false},
		{"left preserves left", plan.Node_LEFT, 1, true, true},
		{"left null extends right", plan.Node_LEFT, 2, false, false},
		{"right preserves right", plan.Node_RIGHT, 2, true, true},
		{"mark preserves left", plan.Node_MARK, 1, true, true},
		{"single preserves left", plan.Node_SINGLE, 1, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			join.JoinType = test.kind
			_, key, _, scanOnly := builder.correlatedSetScanDomain(2, test.tag)
			require.Equal(t, test.wantScan, scanOnly)
			require.Equal(t, test.wantIdentity, key != nil)
		})
	}
}

func TestCorrelatedSetDomainSemiJoinRequiresOneInput(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	left := &plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}}
	right := &plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}}
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
	filter := &plan.Node{NodeType: plan.Node_FILTER, Children: []int32{2}, FilterList: []*Expr{constTrue}}
	builder.qry.Nodes = []*plan.Node{left, right, join, filter}
	column := func(tag int32) *Expr {
		return &Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: tag, Depth: 1}}}
	}
	for _, test := range []struct {
		name       string
		columns    []*Expr
		want, swap bool
	}{
		{"left", []*Expr{column(1)}, true, false},
		{"right", []*Expr{column(2)}, true, true},
		{"both", []*Expr{column(1), column(2)}, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			id, swap, filters, ok := builder.correlatedSetDomainSemiJoin(3, test.columns, nil)
			require.Equal(t, test.want, ok)
			if ok {
				require.Equal(t, int32(2), id)
				require.Equal(t, test.swap, swap)
				require.Equal(t, []*Expr{constTrue}, filters)
			}
		})
	}
	join.JoinType = plan.Node_LEFT
	_, _, _, ok := builder.correlatedSetDomainSemiJoin(3, []*Expr{column(1)}, nil)
	require.False(t, ok)
}

func TestCorrelatedSetValueDomainRejectsSharedInputs(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	scan := func(tag int32) *plan.Node {
		return &plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{tag},
			TableDef: &plan.TableDef{TableType: catalog.SystemOrdinaryRel}}
	}
	left, right := scan(1), scan(2)
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
	builder.qry.Nodes = []*plan.Node{left, right, join}
	column := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 1, Depth: 1}}}
	require.True(t, builder.correlatedSetValueDomainSafe(2, []*Expr{column}))
	join.Children[1] = 0
	require.False(t, builder.correlatedSetValueDomainSafe(2, []*Expr{column}))
	join.Children[1] = 1
	right.BindingTags[0] = 1
	require.False(t, builder.correlatedSetValueDomainSafe(2, []*Expr{column}))
	join.Children[1] = 2
	require.False(t, builder.correlatedSetValueDomainSafe(2, []*Expr{column}))
}

func TestCorrelatedSetIntegerBoundsFromFilters(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int32)}
	column := func(tag int32) *Expr { return GetColExpr(typ, tag, 0) }
	correlated := func(tag int32) *Expr {
		return &Expr{Typ: typ, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: tag, Depth: 1}}}
	}
	compare := func(op string, left, right *Expr) *Expr {
		return &Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: op}, Args: []*Expr{left, right},
		}}}
	}
	literal := func(n int64) *Expr { return makePlan2Int64ConstExprWithType(n) }
	sum := &Expr{Typ: typ, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "+", Obj: function.EncodeOverloadID(int32(function.PLUS), 0)},
		Args: []*Expr{correlated(1), correlated(2)},
	}}}
	predicate := compare("<", column(3), sum)
	require.False(t, correlatedSetExpressionSafe(predicate))

	filters := []*Expr{
		compare(">=", column(1), literal(-5)), compare("<=", column(1), literal(5)),
		compare("<", literal(-3), column(2)), compare("<", column(2), literal(3)),
	}
	ranges := integerRangesFromFilters(filters)
	require.Equal(t, int64(-5), ranges[[2]int32{1, 0}].min.Int64())
	require.Equal(t, int64(5), ranges[[2]int32{1, 0}].max.Int64())
	require.Equal(t, int64(-2), ranges[[2]int32{2, 0}].min.Int64())
	require.Equal(t, int64(2), ranges[[2]int32{2, 0}].max.Int64())
	require.True(t, correlatedSetExpressionSafeWithColumns(predicate, ranges))

	// An OR is not a bound, and a boundary value that can overflow is unsafe.
	or := compare("or", compare("=", column(1), literal(1)), compare("=", column(1), literal(2)))
	require.Empty(t, integerRangesFromFilters([]*Expr{or}))
	narrowType := plan.Type{Id: int32(types.T_int8)}
	narrow := &Expr{Typ: narrowType, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "cast", Obj: function.EncodeOverloadID(int32(function.CAST), 0)},
		Args: []*Expr{column(1), {Typ: narrowType, Expr: &plan.Expr_T{T: &plan.TargetType{}}}},
	}}}
	require.Empty(t, integerRangesFromFilters([]*Expr{compare("=", narrow, literal(1))}))
	require.Empty(t, integerRangesFromFilters([]*Expr{compare("<=>", column(1), makePlan2NullConstExprWithType())}))
	overflow := integerRangesFromFilters([]*Expr{
		compare("=", column(1), literal(2147483647)), compare("=", column(2), literal(1)),
	})
	require.False(t, correlatedSetExpressionSafeWithColumns(predicate, overflow))
	require.False(t, correlatedSetExpressionSafeWithColumns(predicate, integerRangesFromFilters(filters[:2])))
}
