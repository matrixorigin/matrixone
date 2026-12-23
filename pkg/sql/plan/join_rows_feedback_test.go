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

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// The INNER join of the two-hop product with a scan: the ordinary comparison
// builds on the product, whose 5% filter makes it look small.
func TestInnerJoinKeepsProductOffBuildSide(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rows, ndv    float64
		productProbe bool
	}{
		{"many to many", 450_000, 10_000, true}, // 20 million two-hop rows against 450 thousand
		{"unique key", 450_000, 450_000, false},
		{"unknown statistics", 450_000, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := graphPlanBuilder(t, planpb.Node_INNER, tc.rows, tc.ndv)
			builder.determineBuildAndProbeSide(5, false)
			join := builder.qry.Nodes[5]
			require.Equal(t, tc.productProbe, join.Children[0] == 3, "children %v", join.Children)
		})
	}
	t.Run("DML keeps the ordinary choice", func(t *testing.T) {
		builder := graphPlanBuilder(t, planpb.Node_INNER, 450_000, 10_000)
		builder.qry.StmtType = planpb.Query_UPDATE
		builder.determineBuildAndProbeSide(5, false)
		require.Equal(t, int32(3), builder.qry.Nodes[5].Children[1])
	})
}

// LDBC BI 11: a join's runtime filter scales the probe scan by the build
// side's selectivity, and the join then applied it again. Each probe row left
// matches the build side, which is keyed by its primary key.
func TestJoinRowsCountItsRuntimeFilterOnce(t *testing.T) {
	newPlan := func(stmt planpb.Query_StatementType) (*QueryBuilder, *planpb.Node, *planpb.Node) {
		builder := newRuntimeFilterSingleTestBuilder(t, false)
		builder.qry.StmtType = stmt
		scan, build, join := builder.qry.Nodes[0], builder.qry.Nodes[1], builder.qry.Nodes[2]
		join.JoinType = planpb.Node_INNER
		scan.Stats = &planpb.Stats{Outcnt: 215_868, Cost: 215_868, TableCnt: 3_678_708, Selectivity: 0.0587, BlockNum: 27}
		build.Stats = &planpb.Stats{Outcnt: 619, Cost: 68_673, TableCnt: 68_673, Selectivity: 619.0 / 68_673, BlockNum: 10}
		recalcStatsByRuntimeFilter(scan, join, builder)
		return builder, scan, join
	}
	builder, scan, join := newPlan(planpb.Query_SELECT)
	require.InDelta(t, 215_868*619.0/68_673, scan.Stats.Outcnt, 1)
	ReCalcNodeStats(2, builder, false, false, true)
	require.InDelta(t, scan.Stats.Outcnt, join.Stats.Outcnt, 1e-6, "every probe row the filter keeps matches")

	// A scan estimated again has lost the filter's scaling; the join applies
	// the build side's selectivity itself.
	scan.Stats.Outcnt = 215_868
	scan.Stats.Selectivity = 0.0587
	ReCalcNodeStats(2, builder, false, false, true)
	require.Less(t, join.Stats.Outcnt, scan.Stats.Outcnt)

	builder, scan, join = newPlan(planpb.Query_INSERT)
	ReCalcNodeStats(2, builder, false, false, true)
	require.Less(t, join.Stats.Outcnt, scan.Stats.Outcnt, "DML keeps its estimates")
}
