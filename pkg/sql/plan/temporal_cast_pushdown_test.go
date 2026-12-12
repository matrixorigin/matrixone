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

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestExplicitTemporalCastPredicateReachesScan(t *testing.T) {
	for _, tc := range []struct {
		name, constant string
		prepare, want  bool
	}{
		{"literal", "'1994-01-01'", false, true},
		{"date", "cast('1994-01-01' as date)", false, true},
		{"datetime", "cast('1994-01-01' as datetime)", false, true},
		{"date widened to datetime", "cast(cast('1994-01-01' as date) as datetime)", false, true},
		{"shifted", "cast('1994-01-01' as datetime) + interval 4 hour", false, true},
		{"warning", "cast('bad' as datetime)", false, false},
		{"prepare", "cast('1994-01-01' as datetime)", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
			sink := &floatCastWarningSink{}
			ctx.GetProcess().WarningSink = sink
			stmt, err := mysql.ParseOne(ctx.GetContext(), `select count(*) from tpch.lineitem l
				join tpch.orders o on l.l_orderkey = o.o_orderkey where l.l_shipdate <= `+tc.constant, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, tc.prepare, nil)
			require.NoError(t, err)
			require.Empty(t, sink.codes, "planning must not publish warnings")
			var onScan, above bool
			for _, node := range reachableFlattenSubqueryNodes(p.GetQuery()) {
				for _, filter := range node.FilterList {
					if fn := filter.GetF(); fn != nil && fn.Func.ObjName == "<=" {
						onScan = onScan || node.NodeType == planpb.Node_TABLE_SCAN
						above = above || node.NodeType == planpb.Node_FILTER
					}
				}
			}
			require.Equal(t, tc.want, onScan)
			require.Equal(t, !tc.want, above)
		})
	}
}

func TestSharedDimensionJoinsFewUnionKeysFirst(t *testing.T) {
	for _, tc := range []struct {
		name             string
		nodeType         planpb.Node_NodeType
		rows             float64
		otherSelectivity float64
		want             bool
	}{
		{"few keys", planpb.Node_UNION, 34, 1, true},
		{"more keys than dimension rows", planpb.Node_UNION, 20000, 1, false},
		{"fact table reduced by another dimension", planpb.Node_UNION, 34, 0.001, false},
		{"not a union", planpb.Node_AGG, 34, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const dimension, fact, keys, other = 0, 1, 2, 3
			vertex := func(nodeType planpb.Node_NodeType, rows, cost, selectivity float64) *joinVertex {
				return &joinVertex{parent: -1, children: map[int32]bool{}, node: &planpb.Node{NodeType: nodeType,
					Stats: &planpb.Stats{Outcnt: rows, Cost: cost, Selectivity: selectivity}}}
			}
			vertices := []*joinVertex{
				vertex(planpb.Node_TABLE_SCAN, 10000, 10000, 1),
				vertex(planpb.Node_TABLE_SCAN, 2200000, 3000000, 0.72),
				vertex(tc.nodeType, tc.rows, 50, 1),
				vertex(planpb.Node_TABLE_SCAN, 8000*tc.otherSelectivity, 8000, tc.otherSelectivity),
			}
			setParent(other, fact, vertices)
			setParent(dimension, fact, vertices)
			require.Equal(t, tc.want, shouldChangeParent(dimension, fact, keys, vertices))
			setParent(dimension, keys, vertices)
			require.Equal(t, !tc.want, shouldChangeParent(dimension, keys, fact, vertices))
		})
	}
}
