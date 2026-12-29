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

	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestWitnessPlans(t *testing.T) {
	q := tpchSF100Plan(t, "q21")
	spec := ChooseWitness(q)
	require.NotNil(t, spec)
	require.Equal(t, "l_orderkey", q.Nodes[spec.Scan].TableDef.Cols[spec.Key].Name)
	require.Equal(t, "l_suppkey", q.Nodes[spec.Scan].TableDef.Cols[spec.Value].Name)
	for name, change := range map[string]func(*pb.Query){
		"remaining join reuses shuffle": func(q *pb.Query) {
			for _, n := range q.Nodes {
				if n.NodeType == pb.Node_JOIN && n.JoinType == pb.Node_INNER {
					n.Stats.Dop = 8
					n.Stats.HashmapStats = &pb.HashMapStats{Shuffle: true, ShuffleMethod: pb.ShuffleMethod_Reuse}
					return
				}
			}
		},
		"fallible sibling": func(q *pb.Query) {
			side := tpchSF100PlanSQL(t, "select o_orderkey from orders where o_orderkey+9223372036854775807>0")
			for _, n := range q.Nodes {
				if n.NodeType == pb.Node_TABLE_SCAN && n.TableDef.Name == "orders" {
					for _, scan := range side.Nodes {
						if scan.NodeType == pb.Node_TABLE_SCAN {
							require.NotEmpty(t, scan.FilterList)
							n.FilterList = scan.FilterList
							return
						}
					}
				}
			}
			t.Fatal("missing sibling scan")
		},
		"grouped sibling": func(q *pb.Query) {
			for _, n := range q.Nodes {
				if n.NodeType == pb.Node_JOIN && n.JoinType == pb.Node_INNER {
					id := int32(len(q.Nodes))
					q.Nodes = append(q.Nodes, &pb.Node{NodeId: id, NodeType: pb.Node_AGG, Children: []int32{n.Children[1]}})
					n.Children[1] = id
					return
				}
			}
		},
		"outer": func(q *pb.Query) {
			for _, n := range q.Nodes {
				if n.NodeType == pb.Node_JOIN && n.JoinType == pb.Node_INNER {
					n.JoinType = pb.Node_LEFT
					return
				}
			}
		},
		"limit": func(q *pb.Query) { q.Nodes[spec.Scan].Limit = &pb.Expr{} },
		"other predicate": func(q *pb.Query) {
			f := q.Nodes[spec.Scan].FilterList[0].GetF()
			f.Args[0], f.Args[1] = f.Args[1], f.Args[0]
		},
		"other table":    func(q *pb.Query) { q.Nodes[spec.Scan].TableDef.TblId++ },
		"other snapshot": func(q *pb.Query) { q.Nodes[spec.Scan].ScanSnapshot = &pb.Snapshot{} },
		"null aware":     func(q *pb.Query) { q.Nodes[spec.Anti].NullAwareList = true },
		"sparse keys": func(q *pb.Query) {
			for _, pred := range q.Nodes[spec.Semi].OnList {
				pred.Ndv = q.Nodes[spec.Scan].Stats.TableCnt / 16
			}
		},
		"missing distinct count": func(q *pb.Query) {
			for _, pred := range q.Nodes[spec.Anti].OnList {
				pred.Ndv = 0
			}
		},
		"pruned probe": func(q *pb.Query) {
			for _, n := range q.Nodes {
				if n.NodeType == pb.Node_TABLE_SCAN && n.NodeId != spec.Scan {
					n.Stats.Cost = 1
				}
			}
		},
		"payload": func(q *pb.Query) {
			n := q.Nodes[spec.Scan]
			n.ProjectList = append(n.ProjectList, n.FilterList[0].GetF().Args[0])
		},
		"barrier":        func(q *pb.Query) { q.Nodes[spec.Scan].FilterIsBarrier = true },
		"storage filter": func(q *pb.Query) { q.Nodes[spec.Scan].RuntimeFilterProbeList = []*pb.RuntimeFilterSpec{{Tag: 1000}} },
	} {
		t.Run(name, func(t *testing.T) {
			copy := tpchSF100Plan(t, "q21")
			change(copy)
			require.Nil(t, ChooseWitness(copy))
		})
	}
}
