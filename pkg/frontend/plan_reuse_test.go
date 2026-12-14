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

package frontend

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPlanReuseSeparatesExistingOwners(t *testing.T) {
	query := func(q *plan.Query) *plan.Plan { return &plan.Plan{Plan: &plan.Plan_Query{Query: q}} }
	graphAccesses := []*plan.GraphAccess{{DatabaseName: "db", RelationName: "graph"}}
	graphDependencies := []*plan.ObjectRef{{SchemaName: "db", ObjName: "graph", Db: 1, Obj: 2}}
	publicationReferences := []*plan.QueryPublicationReference{{SubscriptionName: "sub", PublicationName: "pub"}}
	for _, tc := range []struct {
		name       string
		plan       *plan.Plan
		generation planReuseDecision
		logical    bool
		physical   bool
	}{
		{name: "nil", logical: true, physical: true},
		{name: "nonquery", plan: &plan.Plan{}, generation: planReuseDecision{true, true}, logical: true, physical: true},
		{name: "empty query", plan: query(nil), logical: true, physical: true},
		{name: "ordinary", plan: query(&plan.Query{}), generation: planReuseDecision{true, true}, logical: true, physical: true},
		{name: "graph access without scan", plan: query(&plan.Query{GraphAccesses: graphAccesses}), generation: planReuseDecision{valid: true}},
		{name: "query publication reference without scan", plan: query(&plan.Query{QueryPublicationReferences: publicationReferences}), generation: planReuseDecision{valid: true}},
		{name: "direct graph select", plan: query(&plan.Query{
			StmtType: plan.Query_SELECT, GraphAccesses: graphAccesses, CatalogDependencies: graphDependencies,
		}), generation: planReuseDecision{true, true}},
		{name: "direct graph select with query publication reference", plan: query(&plan.Query{
			StmtType: plan.Query_SELECT, GraphAccesses: graphAccesses, CatalogDependencies: graphDependencies,
			QueryPublicationReferences: publicationReferences,
		}), generation: planReuseDecision{valid: true}},
		{name: "direct graph select with query publication metadata", plan: query(&plan.Query{
			StmtType: plan.Query_SELECT, GraphAccesses: graphAccesses, CatalogDependencies: graphDependencies,
			HasQueryPublicationMetadata: true,
		}), generation: planReuseDecision{valid: true}},
		{name: "direct graph select with execution-dependent access", plan: query(&plan.Query{
			StmtType: plan.Query_SELECT, GraphAccesses: graphAccesses, CatalogDependencies: graphDependencies,
			ExecutionDependentAccess: true,
		}), generation: planReuseDecision{valid: true}},
		{name: "FK action", plan: query(&plan.Query{HasForeignKeyAction: true}), generation: planReuseDecision{true, true}},
		{name: "view UDF metadata", plan: query(&plan.Query{ViewMetadataDependsOnUdf: true}), generation: planReuseDecision{true, true}, physical: true},
		{name: "node flag is not a template rebuild policy", plan: query(&plan.Query{Nodes: []*plan.Node{{NodeType: plan.Node_VALUE_SCAN, NotCacheable: true}}}), generation: planReuseDecision{true, true}, logical: true, physical: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.generation, planReuse(false, tc.plan, ordinaryPlanGeneration))
			require.Equal(t, planReuseDecision{valid: true, reusable: tc.logical}, planReuse(false, tc.plan, preparedLogicalPlan))
			require.Equal(t, planReuseDecision{valid: true, reusable: tc.physical}, planReuse(false, tc.plan, preparedPhysicalCompile))
		})
	}
	// Invalid generations must not acquire AST ownership or invalidate a live
	// generation as though they were a valid execution-dependent replacement.
	malformed := &plan.Plan{Plan: (*plan.Plan_Query)(nil)}
	require.Equal(t, planReuseDecision{}, planReuse(false, malformed, ordinaryPlanGeneration))
	require.Equal(t, planReuseDecision{valid: true}, planReuse(true, nil, preparedLogicalPlan))
	require.Equal(t, planReuseDecision{}, planReuse(false, query(&plan.Query{}), planReuseLayer(255)))
}

func TestPreparedShowTableListRefreshesCatalogRoute(t *testing.T) {
	query := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{}}}
	for _, stmt := range []tree.Statement{&tree.ShowTables{}, &tree.ShowTableStatus{}} {
		require.False(t, preparedLogicalPlanReusable(stmt, query))
	}
	// A local database has no publication marker and may become a subscription before EXECUTE.
	require.False(t, preparedLogicalPlanReusable(&tree.ShowTableNumber{}, query))
	require.Equal(t, planReuseDecision{valid: true, reusable: true}, planReuse(false, query, ordinaryPlanGeneration))
	require.True(t, preparedLogicalPlanReusable(&tree.ShowColumns{}, query))
	require.True(t, preparedLogicalPlanReusable(&tree.Select{}, query))
}
