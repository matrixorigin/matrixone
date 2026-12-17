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
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestAggPullupPreservesFallibleInputEvaluation(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind string
		want bool
	}{
		{name: "direct column input remains eligible", kind: "safe", want: true},
		{name: "fallible input rejects pullup", kind: "fallible"},
		{name: "nested fallible input rejects pullup", kind: "nested"},
		{name: "fallible input beside safe aggregate rejects pullup", kind: "mixed"},
		{name: "volatile input rejects pullup", kind: "volatile"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intType := pbplan.Type{Id: int32(types.T_int64), NotNullable: true}
			payload := GetColExpr(intType, 10, 2)
			bind := func(name string, args ...*pbplan.Expr) *pbplan.Expr {
				expr, err := BindFuncExprImplByPlanExpr(context.Background(), name, args)
				require.NoError(t, err)
				return expr
			}

			var aggList []*pbplan.Expr
			switch tc.kind {
			case "safe":
				aggList = []*pbplan.Expr{bind("sum", payload)}
			case "fallible":
				aggList = []*pbplan.Expr{bind("sum", bind("abs", payload))}
			case "nested":
				aggList = []*pbplan.Expr{bind("sum", bind("abs", bind("abs", payload)))}
			case "mixed":
				aggList = []*pbplan.Expr{
					bind("sum", payload),
					bind("sum", bind("abs", payload)),
				}
			case "volatile":
				randFn, err := function.GetFunctionByName(context.Background(), "rand", nil)
				require.NoError(t, err)
				random := &pbplan.Expr{
					Typ: pbplan.Type{Id: int32(types.T_float64)},
					Expr: &pbplan.Expr_F{F: &pbplan.Function{
						Func: &pbplan.ObjectRef{Obj: randFn.GetEncodedOverloadID(), ObjName: "rand"},
					}},
				}
				aggList = []*pbplan.Expr{bind("sum", random)}
			default:
				t.Fatalf("unknown test kind %q", tc.kind)
			}

			builder, join, agg, leftScan, rightScan := aggPullupInputSafetyFixture(aggList)
			before := proto.Clone(builder.qry).(*pbplan.Query)
			actual := applyAggPullup(3, join, agg, leftScan, rightScan, builder)
			require.Equal(t, tc.want, actual)
			if !tc.want {
				require.True(t, proto.Equal(before, builder.qry), "rejected candidate mutated the plan")
				return
			}
			require.Equal(t, []int32{leftScan.NodeId, rightScan.NodeId}, join.Children)
			require.Equal(t, []int32{join.NodeId}, agg.Children)
		})
	}
}

func aggPullupInputSafetyFixture(
	aggList []*pbplan.Expr,
) (*QueryBuilder, *pbplan.Node, *pbplan.Node, *pbplan.Node, *pbplan.Node) {
	intType := pbplan.Type{Id: int32(types.T_int64), NotNullable: true}
	leftTable := groupHashKeyTestTable("id", "id")
	leftTable.Cols[0].Typ = intType
	leftTable.Cols[2].Typ = intType
	leftScan := &pbplan.Node{
		NodeId: 0, NodeType: pbplan.Node_TABLE_SCAN, BindingTags: []int32{10},
		TableDef: leftTable, Stats: &pbplan.Stats{Outcnt: 1},
	}
	agg := &pbplan.Node{
		NodeId: 1, NodeType: pbplan.Node_AGG, Children: []int32{0},
		BindingTags: []int32{20, 21},
		GroupBy:     []*pbplan.Expr{GetColExpr(intType, 10, 0)},
		AggList:     aggList,
		Stats:       &pbplan.Stats{Outcnt: 1},
	}
	rightTable := groupHashKeyTestTable("id", "id")
	rightTable.Cols[0].Typ = intType
	rightScan := &pbplan.Node{
		NodeId: 2, NodeType: pbplan.Node_TABLE_SCAN, BindingTags: []int32{30},
		TableDef: rightTable, Stats: &pbplan.Stats{Outcnt: 1},
	}
	joinCondition := &pbplan.Expr{
		Typ: pbplan.Type{Id: int32(types.T_bool), NotNullable: true},
		Expr: &pbplan.Expr_F{F: &pbplan.Function{
			Func: getFunctionObjRef(
				function.EncodeOverloadID(int32(function.EQUAL), 0), "="),
			Args: []*pbplan.Expr{
				GetColExpr(intType, 20, 0),
				GetColExpr(intType, 30, 0),
			},
		}},
	}
	join := &pbplan.Node{
		NodeId: 3, NodeType: pbplan.Node_JOIN, JoinType: pbplan.Node_INNER,
		Children: []int32{1, 2}, OnList: []*pbplan.Expr{joinCondition},
		Stats: &pbplan.Stats{Outcnt: 1},
	}
	builder := &QueryBuilder{qry: &pbplan.Query{
		Nodes: []*pbplan.Node{leftScan, agg, rightScan, join},
	}}
	return builder, join, agg, leftScan, rightScan
}
