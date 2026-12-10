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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestThresholdMembershipRequiresExistenceAndExactBound(t *testing.T) {
	for _, tc := range []string{"direct", "no-shuffle", "not-key", "unbounded-per-x", "observable-count", "inactive-key", "second-consumer", "anti"} {
		t.Run(tc, func(t *testing.T) {
			key := pb.Type{Id: int32(types.T_int32), NotNullable: true}
			cols := []*pb.ColDef{{Name: "device", Typ: key}, {Name: "seq", Typ: key}, {Name: "day", Typ: key}}
			declared := &pb.TableDef{Cols: cols, Pkey: &pb.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"device", "seq"}}}
			ref := func(rel, col int32) *pb.Expr { return GetColExpr(key, rel, col) }
			bind := func(name string, args ...*pb.Expr) *pb.Expr {
				f, e := BindFuncExprImplByPlanExpr(context.Background(), name, args)
				require.NoError(t, e)
				return f
			}
			fact := &pb.Node{NodeType: pb.Node_TABLE_SCAN, ObjRef: &pb.ObjectRef{SchemaName: "s"}, TableDef: declared, ProjectList: []*pb.Expr{ref(0, 0), ref(0, 2)}}
			count := bind("starcount", makePlan2Int64ConstExprWithType(1))
			grp := &pb.Node{NodeType: pb.Node_AGG, NodeId: 1, Children: []int32{0}, GroupBy: []*pb.Expr{ref(0, 0), ref(0, 1)}, GroupingFlag: []bool{true, true},
				AggList: []*pb.Expr{count}, FilterList: []*pb.Expr{bind(">", GetColExpr(count.Typ, -2, 2), makePlan2Int64ConstExprWithType(4))},
				ProjectList: []*pb.Expr{ref(-1, 0)}, Stats: &pb.Stats{HashmapStats: &pb.HashMapStats{Shuffle: true, ShuffleColIdx: 0}}}
			left := &pb.Node{NodeType: pb.Node_TABLE_SCAN, NodeId: 2}
			semi := &pb.Node{NodeType: pb.Node_JOIN, NodeId: 3, JoinType: pb.Node_SEMI, Children: []int32{2, 1}, OnList: []*pb.Expr{bind("=", ref(0, 0), ref(1, 0))}, ProjectList: []*pb.Expr{ref(0, 0)}}
			q := &pb.Query{StmtType: pb.Query_SELECT, Steps: []int32{3}, Nodes: []*pb.Node{fact, grp, left, semi}}
			switch tc {
			case "no-shuffle":
				grp.Stats.HashmapStats.Shuffle = false
			case "not-key":
				declared.Pkey = nil
			case "unbounded-per-x":
				cols[1].Typ.Id = int32(types.T_int64)
			case "observable-count":
				grp.ProjectList = append(grp.ProjectList, GetColExpr(count.Typ, -2, 2))
			case "inactive-key":
				grp.GroupingFlag[1] = false
			case "second-consumer":
				q.Steps = append(q.Steps, 1)
			case "anti":
				semi.JoinType = pb.Node_ANTI
			}
			markThresholdMembershipGroups(q, thresholdMembershipCatalog(q))
			got, idx := RawGroupMembershipThreshold(grp)
			if tc == "direct" {
				require.EqualValues(t, 5, got)
				require.Zero(t, idx)
			} else {
				require.Zero(t, got)
			}
		})
	}
}
