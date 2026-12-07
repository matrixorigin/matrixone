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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// A GRAPH_TABLE is lowered to joins over base tables, so the plan holds no
// node for the graph, and the optimizer may remove the scan of a table the
// pattern matched. The query keeps both as catalog dependencies: the graph,
// so that its SELECT privilege is checked and a prepared plan is bound again
// when the graph may have changed, and each matched base table, so that its
// SELECT privilege is checked even when its scan is gone.
//
// Like DatabaseDefaultDependencyObjID, these IDs are outside the relation ID
// space. SchemaName and ObjName name the relation.
const (
	propertyGraphDependencyID       = int64(-2)
	propertyGraphSourceDependencyID = int64(-3)
)

// IsPropertyGraphDependency reports whether ref names a property graph that
// a GRAPH_TABLE was bound to.
func IsPropertyGraphDependency(ref *plan.ObjectRef) bool {
	return ref != nil && ref.Obj == propertyGraphDependencyID
}

// IsPropertyGraphSourceDependency reports whether ref names a base table that
// a GRAPH_TABLE pattern matched.
func IsPropertyGraphSourceDependency(ref *plan.ObjectRef) bool {
	return ref != nil && ref.Obj == propertyGraphSourceDependencyID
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
	graph, err := bindPropertyGraph(compiler, database, decl, snapshot)
	if err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "property graph %s.%s is invalid: %v", database, name, err)
	}
	return graph, nil
}
