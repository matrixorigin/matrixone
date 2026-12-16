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
	"github.com/stretchr/testify/require"
)

func TestLeftJoinNullFilterRewritesToAnti(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	logicalPlan, err := runOneStmt(mock, t, `
		select n.n_nationkey
		from nation n
		left join region r on n.n_regionkey = r.r_regionkey
		where r.r_regionkey is null`)
	require.NoError(t, err)

	query := logicalPlan.GetQuery()
	require.True(t, reachableLeftAntiPlanHasJoinType(query, planpb.Node_ANTI))
	require.False(t, reachableLeftAntiPlanHasJoinType(query, planpb.Node_LEFT))
}

func TestLeftJoinNullFilterRollbackHintKeepsLeftJoin(t *testing.T) {

	setPlanTestGlobalVariable(t, "", "optimizer_hints", "outerAntiPlanning=1")

	logicalPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select n.n_nationkey
		from nation n
		left join region r on n.n_regionkey = r.r_regionkey
		where r.r_regionkey is null`)
	require.NoError(t, err)

	query := logicalPlan.GetQuery()
	require.True(t, reachableLeftAntiPlanHasJoinType(query, planpb.Node_LEFT), query.String())
	require.False(t, reachableLeftAntiPlanHasJoinType(query, planpb.Node_ANTI), query.String())
}

func TestLeftJoinNullFilterRetainedPredicateVolatility(t *testing.T) {
	for _, test := range []struct {
		name      string
		predicate string
		wantAnti  bool
	}{
		{name: "nonvolatile control", predicate: "n.n_nationkey > 0", wantAnti: true},
		{name: "volatile predicate", predicate: "rand() < 0.5"},
		{name: "nested volatile predicate", predicate: "rand() + 1 < 1.5"},
	} {
		t.Run(test.name, func(t *testing.T) {
			logicalPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
				select n.n_nationkey
				from nation n
				left join region r on n.n_regionkey = r.r_regionkey
				where `+test.predicate+` and r.r_regionkey is null`)
			require.NoError(t, err)

			query := logicalPlan.GetQuery()
			require.Equal(t, test.wantAnti, reachableLeftAntiPlanHasJoinType(query, planpb.Node_ANTI), query.String())
			require.Equal(t, !test.wantAnti, reachableLeftAntiPlanHasJoinType(query, planpb.Node_LEFT), query.String())
		})
	}
}

func TestLeftJoinNullFilterAntiRewriteFailsClosed(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "nullable right marker",
			sql: `select n.n_nationkey
				from nation n
				left join region r on n.n_regionkey = r.r_regionkey
				where r.r_comment is null`,
		},
		{
			name: "right payload remains observable",
			sql: `select r.r_name
				from nation n
				left join region r on n.n_regionkey = r.r_regionkey
				where r.r_regionkey is null`,
		},
		{
			name: "another right predicate remains observable",
			sql: `select n.n_nationkey
				from nation n
				left join region r on n.n_regionkey = r.r_regionkey
				where r.r_regionkey is null and r.r_comment is null`,
		},
		{
			name: "null marker under or",
			sql: `select n.n_nationkey
				from nation n
				left join region r on n.n_regionkey = r.r_regionkey
				where r.r_regionkey is null or n.n_nationkey = 1`,
		},
		{
			name: "computed marker can raise an error",
			sql: `select n.n_nationkey
				from nation n
				left join region r on n.n_regionkey = r.r_regionkey
				where json_object(r.r_regionkey, 1) is null`,
		},
		{
			name: "materialized computed marker can raise an error",
			sql: `select n.n_nationkey
				from nation n
				left join (
					select r_regionkey, json_object(r_regionkey, 1) as marker
					from region
				) r on n.n_regionkey = r.r_regionkey
				where r.marker is null`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			logicalPlan, err := runOneStmt(mock, t, test.sql)
			require.NoError(t, err)

			query := logicalPlan.GetQuery()
			require.True(t, reachableLeftAntiPlanHasJoinType(query, planpb.Node_LEFT), query.String())
			require.False(t, reachableLeftAntiPlanHasJoinType(query, planpb.Node_ANTI), query.String())
		})
	}
}

func reachableLeftAntiPlanHasJoinType(query *planpb.Query, joinType planpb.Node_JoinType) bool {
	visited := make(map[int32]bool)
	var visit func(int32) bool
	visit = func(nodeID int32) bool {
		if nodeID < 0 || int(nodeID) >= len(query.Nodes) || visited[nodeID] {
			return false
		}
		visited[nodeID] = true
		node := query.Nodes[nodeID]
		if node.NodeType == planpb.Node_JOIN && node.JoinType == joinType {
			return true
		}
		for _, childID := range node.Children {
			if visit(childID) {
				return true
			}
		}
		return false
	}
	for _, rootID := range query.Steps {
		if visit(rootID) {
			return true
		}
	}
	return false
}
