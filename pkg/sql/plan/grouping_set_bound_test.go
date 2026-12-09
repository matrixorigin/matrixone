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

func TestSingleBindingGroupingSetCap(t *testing.T) {
	ref := func(tag, pos int32) *Expr { return groupingSetCol(pb.Type{}, tag, pos) }
	b := &QueryBuilder{qry: &pb.Query{}, tag2NodeID: map[int32]int32{7: 0, 8: 1}}
	scan := &Node{NodeType: pb.Node_TABLE_SCAN, BindingTags: []int32{7}, TableDef: &TableDef{Cols: []*ColDef{{}, {}}}, Stats: &Stats{TableCnt: 3}}
	x := &Node{NodeType: pb.Node_PROJECT, Children: []int32{0}, BindingTags: []int32{9}, ExtraOptions: "grouping_set_expand:4",
		ProjectList:  []*Expr{ref(7, 0), ref(7, 1), MakePlan2BoolConstExprWithType(false), MakePlan2Int64ConstExprWithType(0)},
		GroupingFlag: []bool{true, true, true, false, false, false, false, false}}
	a := &Node{NodeType: pb.Node_AGG, Children: []int32{2}, GroupBy: []*Expr{ref(9, 0), ref(9, 1), ref(9, 3)}}
	b.qry.Nodes = []*Node{scan, {NodeType: pb.Node_TABLE_SCAN, BindingTags: []int32{8}, TableDef: scan.TableDef, Stats: scan.Stats}, x, a}
	require.Equal(t, 10., b.capSingleBindingGroupingSets(a, 100)) // 2*(3+1) plus two empty masks
	require.Equal(t, 2., b.capSingleBindingGroupingSets(a, 2))    // cap is not a point estimate
	x.ProjectList[1] = ref(8, 1)
	require.Equal(t, 100., b.capSingleBindingGroupingSets(a, 100)) // self-join bindings are independent
	x.ProjectList[1] = ref(7, 1)
	scan.Stats = DefaultStats()
	require.Equal(t, 1e7, b.capSingleBindingGroupingSets(a, 1e7)) // a synthetic table count is not evidence
}
