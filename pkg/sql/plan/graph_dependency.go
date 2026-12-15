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
	"github.com/gogo/protobuf/proto"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// recordGraphAccess keeps a relation that a GRAPH_TABLE needs SELECT on. A
// pattern is lowered to joins over base tables, so the plan holds no node for
// the graph, and the optimizer may remove the scan of a table the pattern
// matched. The query therefore lists the graph and each matched base table,
// with the views the GRAPH_TABLE was bound inside, so that the privilege is
// checked as a scan's is: on behalf of a view's definer where the view says
// so. This list is deliberately narrower than the catalog dependencies:
// a declared table that cannot match still participates in graph validity.
func (builder *QueryBuilder) recordGraphAccess(ctx *BindContext, database, relation string) {
	for _, access := range builder.qry.GraphAccesses {
		if access.DatabaseName == database && access.RelationName == relation && sameViewPath(access.ViewPath, ctx.viewPath) {
			return
		}
	}
	builder.qry.GraphAccesses = append(builder.qry.GraphAccesses, &plan.GraphAccess{
		DatabaseName: database, RelationName: relation, ViewPath: DeepCopyViewPath(ctx.viewPath),
	})
}

func sameViewPath(a, b []*plan.ViewStep) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// graphDependencyContext records the persistent objects used to validate
// the entire declaration, before enumeration and scan elimination. The graph
// itself is a catalog relation: replacing it changes its object ID even when
// every base table is unchanged.
type graphDependencyContext struct {
	CompilerContext
	query *plan.Query
}

func (c *graphDependencyContext) unwrapCompilerContext() CompilerContext { return c.CompilerContext }

func (c *graphDependencyContext) ResolvePersistentRelation(db, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	obj, def, err := resolvePersistentRelation(c.CompilerContext, db, name, snapshot)
	if err == nil && obj != nil && def != nil {
		c.query.CatalogDependencies = appendPrepareSchemas(c.query.CatalogDependencies,
			prepareSchemaRefWithSnapshot(obj, def, snapshot))
	}
	return obj, def, err
}

// resolvePropertyGraph binds the stored declaration of a graph at snapshot.
// A graph whose declaration no longer fits its base tables is INVALID, and a
// query over it fails with what the binder found.
func resolvePropertyGraph(compiler CompilerContext, database, name string, snapshot *Snapshot) (*PropertyGraph, error) {
	ctx := compiler.GetContext()
	_, def, err := resolvePersistentRelation(compiler, database, name, snapshot)
	if err != nil {
		return nil, err
	}
	if !IsPropertyGraph(def) {
		return nil, unknownPropertyGraph(ctx, database, name)
	}
	decl, err := ParseGraphDeclaration(ctx, def.Createsql)
	if err != nil {
		return nil, err
	}
	defer decl.Free()
	var lookupFailure error
	graph, err := bindPropertyGraphLookup(compiler, database, decl, snapshot, &lookupFailure)
	if err != nil {
		// A graph is invalid when its declaration does not fit its tables. A
		// catalog lookup that failed for another reason says nothing about
		// the graph, and the statement fails with that reason.
		if lookupFailure != nil && !graphRelationMissing(lookupFailure) {
			return nil, lookupFailure
		}
		return nil, moerr.NewInvalidInputf(ctx, "property graph %s.%s is invalid: %v", database, name, err)
	}
	return graph, nil
}
