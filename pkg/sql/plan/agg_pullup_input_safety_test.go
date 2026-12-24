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

	"github.com/gogo/protobuf/proto"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestAggPullupPreservesInputEvaluation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		wantPullup bool
	}{
		{"column", true},
		{"literal", true},
		{"non-unique join", false},
		{"fallible", false},
		{"nested", false},
		{"mixed aggregates", false},
		{"volatile", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := buildHashOnPKTestBuilder(true, true)
			left, right, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
			typ := left.TableDef.Cols[0].Typ
			left.TableDef.Cols = append(left.TableDef.Cols, &pb.ColDef{Name: "minv", Typ: typ})
			left.TableDef.Name2ColIndex["minv"] = 1
			left.Stats = &pb.Stats{Outcnt: 2}
			// The grouping output is column 0, but the scan's primary key is column 1.
			right.TableDef.Cols = append([]*pb.ColDef{{Name: "v", Typ: typ}}, right.TableDef.Cols...)
			right.TableDef.Name2ColIndex = map[string]int32{"v": 0, "r_pk": 1}
			bind := func(name string, args ...*pb.Expr) *pb.Expr {
				expr, err := BindFuncExprImplByPlanExpr(t.Context(), name, args)
				require.NoError(t, err)
				return expr
			}
			payload := GetColExpr(typ, 1, 1)
			inputs := []*pb.Expr{bind("sum", payload)}
			switch tc.name {
			case "literal":
				inputs[0] = bind("sum", makePlan2Int64ConstExprWithType(1))
			case "fallible":
				inputs[0] = bind("sum", bind("abs", payload))
			case "nested":
				inputs[0] = bind("sum", bind("abs", bind("abs", payload)))
			case "mixed aggregates":
				inputs = append(inputs, bind("sum", bind("abs", payload)))
			case "volatile":
				inputs[0] = bind("sum", bind("rand"))
			}
			agg := &pb.Node{NodeId: 3, NodeType: pb.Node_AGG, BindingTags: []int32{3, 4},
				Children: []int32{left.NodeId}, GroupBy: []*pb.Expr{GetColExpr(typ, 1, 0)},
				AggList: inputs, Stats: &pb.Stats{Outcnt: 2}}
			b.qry.Nodes = append(b.qry.Nodes, agg)
			join.Children[0] = agg.NodeId
			join.Stats.Outcnt, join.Stats.Selectivity = 1, 0.5
			// A reversed equality also detects operand normalization before rejection.
			args := join.OnList[0].GetF().Args
			if tc.name == "non-unique join" {
				args[0], args[1] = GetColExpr(typ, 3, 0), GetColExpr(typ, 2, 0)
			} else {
				args[0], args[1] = GetColExpr(typ, 2, 1), GetColExpr(typ, 3, 0)
			}
			before := proto.Clone(b.qry)
			root := b.aggPullup(join.NodeId, join.NodeId)
			if tc.wantPullup {
				require.Equal(t, agg.NodeId, root)
				require.Equal(t, []int32{join.NodeId}, agg.Children)
				require.Equal(t, []int32{left.NodeId, right.NodeId}, join.Children)
				require.Equal(t, int32(1), args[0].GetCol().RelPos)
				require.Equal(t, int32(1), args[1].GetCol().ColPos)
				return
			}
			require.Equal(t, join.NodeId, root)
			require.True(t, proto.Equal(before, b.qry), "rejected candidate changed the plan")
		})
	}
}
