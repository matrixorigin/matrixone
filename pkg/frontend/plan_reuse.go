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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

type planReuseLayer uint8

const (
	ordinaryPlanGeneration planReuseLayer = iota
	preparedLogicalPlan
	preparedPhysicalCompile
)

type planReuseDecision struct {
	valid, reusable bool
}

func preparedLogicalPlanReusable(stmt tree.Statement, p *plan.Plan) bool {
	switch stmt.(type) {
	case *tree.ShowTables, *tree.ShowTableStatus, *tree.ShowTableNumber:
		// These rewrites embed the database route and publication table list.
		// Rebind against the executing transaction and current publication
		// authorization. A table version alone cannot validate these inputs.
		// Use the AST because a WHERE filter can produce a SELECT plan.
		return false
	case *tree.CreatePropertyGraph, *tree.DropPropertyGraph:
		// The plan holds what binding found: whether the declaration fits its
		// element tables, and whether a persistent graph of the name exists.
		// Another session can change either without changing anything the
		// plan depends on, so EXECUTE binds the statement again.
		return false
	default:
		return planReuse(false, p, preparedLogicalPlan).reusable
	}
}

func planDependsOnPropertyGraph(q *plan.Query) bool {
	return len(q.GetGraphAccesses()) > 0
}

// Only ordinary, directly bound graph SELECTs go through checkModify before
// every use. The binder records the graph and all declared tables, including
// those without a surviving scan. Require concrete identities for each access
// and leave prepared plans and view authorization paths on their rebind path.
func reusableGraphSelect(q *plan.Query) bool {
	if q.StmtType != plan.Query_SELECT || q.HasTableRewrite {
		return false
	}
	type relation struct{ db, name string }
	deps := make(map[relation]struct{}, len(q.CatalogDependencies))
	for _, ref := range q.CatalogDependencies {
		if ref == nil || ref.Db == 0 || ref.Obj == 0 || ref.SchemaName == "" || ref.ObjName == "" || ref.Snapshot != nil ||
			ref.PubInfo != nil || ref.SubscriptionName != "" || ref.NotLockMeta {
			return false
		}
		deps[relation{ref.SchemaName, ref.ObjName}] = struct{}{}
	}
	for _, access := range q.GraphAccesses {
		if access == nil || access.DatabaseName == "" || access.RelationName == "" || len(access.ViewPath) != 0 {
			return false
		}
		if _, found := deps[relation{access.DatabaseName, access.RelationName}]; !found {
			return false
		}
	}
	return true
}

// planReuse is the cache owner's policy for its three distinct reuse layers.
// It derives only the requested layer: physical-compile checks do not pay for
// logical metadata walks, and ordinary generation updates do not repeat the
// COM_QUERY admission checks. A fresh scalar value is not a fresh access choice.
func planReuse(schemaChanged bool, p *plan.Plan, layer planReuseLayer) planReuseDecision {
	return planReuseWithViewMode(schemaChanged, p, layer, ViewMetadataModeCompat)
}

func planReuseWithViewMode(schemaChanged bool, p *plan.Plan, layer planReuseLayer, viewMode ViewMetadataMode) planReuseDecision {
	allow := planReuseDecision{valid: true, reusable: true}
	deny := planReuseDecision{valid: true}
	var query *plan.Query
	var ddl *plan.DataDefinition
	switch envelope := p.GetPlan().(type) {
	case *plan.Plan_Query:
		if envelope == nil {
			return planReuseDecision{}
		}
		query = envelope.Query
	case *plan.Plan_Ddl:
		if envelope == nil {
			return planReuseDecision{}
		}
		ddl = envelope.Ddl
	}
	queryPublicationReuse := func(q *plan.Query) bool {
		return !q.GetHasQueryPublicationMetadata() && len(q.GetQueryPublicationReferences()) == 0
	}
	reusablePublication := queryPublicationReuse(query) && queryPublicationReuse(ddl.GetQuery())

	switch layer {
	case ordinaryPlanGeneration:
		if p == nil {
			return planReuseDecision{}
		}
		if _, ok := p.Plan.(*plan.Plan_Query); ok {
			if query == nil {
				return planReuseDecision{}
			}
			return planReuseDecision{valid: true, reusable: reusablePublication && !query.ExecutionDependentAccess &&
				(!planDependsOnPropertyGraph(query) || reusableGraphSelect(query))}
		}
		return planReuseDecision{valid: true, reusable: reusablePublication}
	case preparedLogicalPlan:
		if schemaChanged || !reusablePublication {
			return deny
		}
		if p == nil {
			return allow
		}
		if ddl != nil {
			if create := ddl.GetCreateTable(); create != nil && (create.DatabaseDefaults != nil || create.GetTemporary()) {
				return deny
			}
			if alter := ddl.GetAlterTable(); alter != nil && alter.GetTableDef().GetIsTemporary() {
				return deny
			}
			if ddl.GetAlterDatabase() != nil || ddl.GetCreateDatabase().GetDefaults() != nil {
				return deny
			}
		}
		if query != nil && (planDependsOnPropertyGraph(query) || query.GetHasForeignKeyAction() ||
			query.GetViewMetadataDependsOnUdf() || plan2.PreparedPlanDependsOnSubscriptionMetadata(p) ||
			plan2.PreparedPlanDependsOnIndexCoverage(p)) {
			return deny
		}
		return allow
	case preparedPhysicalCompile:
		if !reusablePublication {
			return deny
		}
		if p == nil {
			return allow
		}
		// These values become immutable aggregate/window configuration during
		// physical construction; a reusable logical template is insufficient.
		if plan2.PreparedPlanHasPercentileParams(p) || plan2.PreparedPlanHasEwmParams(p) {
			return deny
		}
		if query == nil {
			return allow
		}
		if viewMode == ViewMetadataModeDerived && len(query.GetViewReferences()) > 0 {
			return deny
		}
		for _, node := range query.GetNodes() {
			if node == nil {
				continue
			}
			if viewMode == ViewMetadataModeDerived {
				if tf := node.GetTableDef().GetTblFunc(); tf != nil && isLogicalViewMetadataTableFunc(tf.GetName()) {
					return deny
				}
			}
			// The external snapshot is fixed during compilation and is not
			// covered by the MatrixOne schema-change timestamp.
			if node.GetExternScan() != nil && node.GetExternScan().GetIcebergScan() != nil {
				return deny
			}
		}
		return planReuseDecision{valid: true, reusable: !query.GetHasForeignKeyAction() && !planDependsOnPropertyGraph(query)}
	default:
		return planReuseDecision{}
	}
}
