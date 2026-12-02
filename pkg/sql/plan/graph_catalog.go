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
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

// The account owns the catalog tables. The database ID separates database
// incarnations and graph_id identifies one creation of a graph in that database.
const GraphCatalogVersion = 1

// Like DatabaseDefaultDependencyObjID, this ID is outside the relation ID space.
const (
	// ObjName holds the catalog UUID for a graph and the relation name for
	// a matched source. SchemaName is the database for both kinds.
	propertyGraphDependencyID       = -2
	propertyGraphSourceDependencyID = -3
)

func IsPropertyGraphDependency(ref *ObjectRef) bool {
	return ref != nil && ref.Obj == propertyGraphDependencyID
}

func IsPropertyGraphSourceDependency(ref *ObjectRef) bool {
	return ref != nil && ref.Obj == propertyGraphSourceDependencyID
}

type storedGraphColumn struct {
	Seqnum uint32
	Type   Type
}

type storedGraphRelation struct {
	ID      uint64
	Columns map[string]storedGraphColumn
}

type storedGraphDefinition struct {
	id          string // id and owner come from the catalog row, outside the JSON payload
	owner       uint32
	Declaration tree.CreatePropertyGraph
	Relations   map[string]storedGraphRelation
}

// Keep only the columns used by the declaration. Adding an unrelated base
// column must leave the graph valid. Multiple aliases can use the same relation.
func graphRelations(g *PropertyGraph) map[string]storedGraphRelation {
	relations := make(map[string]storedGraphRelation)
	record := func(table *GraphElementTable, endpoints ...GraphEndpoint) {
		r, ok := relations[table.Table]
		if !ok {
			r = storedGraphRelation{ID: table.relationID, Columns: make(map[string]storedGraphColumn)}
		}
		add := func(name string) {
			c := table.columns[name]
			r.Columns[name] = storedGraphColumn{Seqnum: c.seqnum, Type: c.typ}
		}
		for _, column := range table.Key {
			add(column)
		}
		for _, column := range table.Properties {
			add(column)
		}
		for _, endpoint := range endpoints {
			for _, column := range endpoint.Columns {
				add(column)
			}
		}
		relations[table.Table] = r
	}
	for _, v := range g.allVertices {
		record(v)
	}
	for _, edges := range g.Edges {
		for _, edge := range edges {
			record(&edge.GraphElementTable, edge.Source, edge.Destination)
		}
	}
	return relations
}

func graphCatalogPredicate(compiler CompilerContext, database, name string, snapshot *Snapshot) (uint64, string, error) {
	if database == "" {
		return 0, "", moerr.NewNoDB(compiler.GetContext())
	}
	id, err := compiler.GetDatabaseId(database, snapshot)
	if err != nil {
		return 0, "", err
	}
	return id, fmt.Sprintf("database_id = %d and graph_name = %s", id, sqlquote.String(name)), nil
}

type graphCatalogRow struct {
	id         string
	definition string
	owner      uint32
}

func readGraphRow(compiler CompilerContext, predicate string, snapshot *Snapshot) (*graphCatalogRow, error) {
	res, err := runSqlWithSnapshot(compiler, "select cast(graph_id as varchar), definition_version, definition, owner_id from mo_catalog.mo_property_graphs where "+predicate, snapshot)
	if err != nil {
		return nil, err
	}
	defer res.Close()
	for _, b := range res.Batches {
		if b.RowCount() == 0 {
			continue
		}
		version := executor.GetFixedRows[uint32](b.Vecs[1])[0]
		if version != GraphCatalogVersion {
			return nil, moerr.NewNotSupportedf(compiler.GetContext(), "property graph catalog version %d", version)
		}
		return &graphCatalogRow{
			id:         string(b.Vecs[0].GetBytesAt(0)),
			definition: string(b.Vecs[2].GetBytesAt(0)),
			owner:      executor.GetFixedRows[uint32](b.Vecs[3])[0],
		}, nil
	}
	return nil, nil
}

func graphDDLWrite(compiler CompilerContext, sql string) error {
	// An internal executor with no supplied txn would autocommit this write.
	if proc := compiler.GetProcess(); proc == nil || proc.GetTxnOperator() == nil {
		return moerr.NewInternalError(compiler.GetContext(), "property graph DDL requires the statement transaction")
	}
	result, err := runSql(compiler, sql)
	if err == nil {
		result.Close()
	}
	return err
}

func CreateGraphInCatalog(compiler CompilerContext, database string, stmt *tree.CreatePropertyGraph, owner uint32) error {
	ctx, name := compiler.GetContext(), string(stmt.Name)
	// Catalog JSON replaces malformed UTF-8 in both string values and map
	// keys. The formatted declaration includes every persisted identifier.
	if !utf8.ValidString(tree.String(stmt, dialect.MYSQL)) {
		return moerr.NewInvalidInput(ctx, "property graph identifiers must be valid UTF-8")
	}
	dbID, predicate, err := graphCatalogPredicate(compiler, database, name, nil)
	if err != nil {
		return err
	}
	g, err := BindCreatePropertyGraph(compiler, database, stmt, nil)
	if err != nil {
		return err
	}
	prior, err := readGraphRow(compiler, predicate, nil)
	if err != nil {
		return err
	}
	if prior != nil {
		return moerr.NewInvalidInputf(ctx, "property graph %s already exists", name)
	}
	relations := graphRelations(g)
	payload, err := json.Marshal(storedGraphDefinition{Declaration: *stmt, Relations: relations})
	if err != nil {
		return err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	graphID := sqlquote.String(id.String())
	err = graphDDLWrite(compiler, fmt.Sprintf("insert into mo_catalog.mo_property_graphs (database_id, graph_name, graph_id, owner_id, definition_version, definition) values (%d,%s,%s,%d,%d,%s)",
		dbID, sqlquote.String(name), graphID, owner, GraphCatalogVersion, sqlquote.String(string(payload))))
	if err != nil {
		return err
	}
	if _, _, enabled := fault.TriggerFault("property_graph_after_definition_insert"); enabled {
		return moerr.NewInternalError(ctx, "injected failure after property graph definition")
	}
	ids := make(map[uint64]bool, len(relations))
	for _, r := range relations {
		ids[r.ID] = true
	}
	values := make([]string, 0, len(ids))
	for _, id := range slices.Sorted(maps.Keys(ids)) {
		values = append(values, fmt.Sprintf("(%d,%s)", id, graphID))
	}
	return graphDDLWrite(compiler, "insert into mo_catalog.mo_property_graph_dependencies (relation_id,graph_id) values "+strings.Join(values, ","))
}

func graphDefinition(compiler CompilerContext, database, name string, snapshot *Snapshot) (*storedGraphDefinition, error) {
	_, predicate, err := graphCatalogPredicate(compiler, database, name, snapshot)
	if err != nil {
		return nil, err
	}
	row, err := readGraphRow(compiler, predicate, snapshot)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, moerr.NewInvalidInputf(compiler.GetContext(), "unknown property graph %s", name)
	}
	var def storedGraphDefinition
	if err := json.Unmarshal([]byte(row.definition), &def); err != nil {
		return nil, err
	}
	if string(def.Declaration.Name) != name || len(def.Declaration.Vertices) == 0 {
		return nil, moerr.NewInternalErrorf(compiler.GetContext(), "invalid catalog definition for property graph %s", name)
	}
	def.id = row.id
	def.owner = row.owner
	return &def, nil
}

func resolvePropertyGraph(compiler CompilerContext, database, name string, snapshot *Snapshot) (*PropertyGraph, error) {
	def, err := graphDefinition(compiler, database, name, snapshot)
	if err != nil {
		return nil, err
	}
	g, err := BindCreatePropertyGraph(compiler, database, &def.Declaration, snapshot)
	if err != nil {
		return nil, err
	}
	if !maps.EqualFunc(def.Relations, graphRelations(g), func(a, b storedGraphRelation) bool {
		return a.ID == b.ID && maps.EqualFunc(a.Columns, b.Columns, func(a, b storedGraphColumn) bool {
			return a.Seqnum == b.Seqnum && sameFunctionalValueType(a.Type, b.Type) && a.Type.NotNullable == b.Type.NotNullable
		})
	}) {
		return nil, moerr.NewInvalidInputf(compiler.GetContext(), "base table definition changed for property graph %s", name)
	}
	g.id = def.id
	return g, nil
}

// PropertyGraphDDL identifies the catalog row whose declaration SHOW will return.
type PropertyGraphDDL struct {
	ID      string
	OwnerID uint32
	SQL     string
}

func ShowCreateGraph(compiler CompilerContext, database, name string) (PropertyGraphDDL, error) {
	def, err := graphDefinition(compiler, database, name, nil)
	if err != nil {
		return PropertyGraphDDL{}, err
	}
	return PropertyGraphDDL{
		ID:      def.id,
		OwnerID: def.owner,
		SQL:     tree.StringWithOpts(&def.Declaration, dialect.MYSQL, tree.WithQuoteIdentifier()),
	}, nil
}

// DropGraphFromCatalog checks the owner of the creation visible after DDL lock admission.
func DropGraphFromCatalog(compiler CompilerContext, database string, stmt *tree.DropPropertyGraph, canDrop func(ownerID uint32) bool) error {
	name := string(stmt.Name)
	_, predicate, err := graphCatalogPredicate(compiler, database, name, nil)
	if err != nil {
		return err
	}
	row, err := readGraphRow(compiler, predicate, nil)
	if err != nil {
		return err
	}
	if row == nil {
		if stmt.IfExists {
			return nil
		}
		return moerr.NewInvalidInputf(compiler.GetContext(), "unknown property graph %s", name)
	}
	if canDrop == nil || !canDrop(row.owner) {
		return moerr.NewInternalError(compiler.GetContext(), "do not have privilege to execute the statement")
	}
	identity := "graph_id = " + sqlquote.String(row.id)
	if err = graphDDLWrite(compiler, "delete from mo_catalog.mo_property_graph_grants where "+identity); err != nil {
		return err
	}
	if err = graphDDLWrite(compiler, "delete from mo_catalog.mo_property_graph_dependencies where "+identity); err != nil {
		return err
	}
	return graphDDLWrite(compiler, "delete from mo_catalog.mo_property_graphs where "+predicate+" and "+identity)
}

// RebindGraphRelation checks that every referenced column and the ordered vertex
// or edge key survive the DDL. A COPY's map proves old-column ancestry even
// when DROP + ADD uses the same spelling and SQL type.
func RebindGraphRelation(ctx context.Context, payload, graph string, oldDef, next *TableDef, copied map[uint64]*ColDef) (string, error) {
	table := oldDef.Name
	var def storedGraphDefinition
	if err := json.Unmarshal([]byte(payload), &def); err != nil {
		return "", err
	}
	previous, ok := def.Relations[table]
	if !ok || previous.ID != oldDef.TblId {
		return "", moerr.NewInternalErrorf(ctx, "invalid dependency for property graph %s on %s", graph, table)
	}
	conflict := func(part string) error {
		return moerr.NewInvalidInputf(ctx, "property graph %s depends on %s.%s", graph, table, part)
	}
	// The graph binder accepts exactly the complete, ordered base primary key.
	if !slices.Equal(oldDef.GetPkey().GetNames(), next.GetPkey().GetNames()) {
		return "", conflict("primary key")
	}
	for name, stored := range previous.Columns {
		old, col := FindColumn(oldDef.Cols, name), FindColumn(next.Cols, name)
		if old == nil || col == nil || col.Hidden || stored.Seqnum != old.Seqnum || !sameFunctionalValueType(stored.Type, col.Typ) || stored.Type.NotNullable != col.Typ.NotNullable {
			return "", conflict(name)
		}
		if copied != nil {
			mapped := copied[old.ColId]
			if mapped == nil || mapped.Name != col.Name {
				return "", conflict(name)
			}
		} else if oldDef.TblId == next.TblId && old.Seqnum != col.Seqnum {
			return "", conflict(name)
		}
		previous.Columns[name] = storedGraphColumn{Seqnum: col.Seqnum, Type: col.Typ}
	}
	previous.ID = next.TblId
	def.Relations[table] = previous
	result, err := json.Marshal(def)
	return string(result), err
}
