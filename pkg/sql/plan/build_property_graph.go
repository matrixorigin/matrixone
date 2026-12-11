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
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// A property graph is a relation of its database with relkind 'g', as a view
// is one with relkind 'v'. It has no columns and no data. Its definition is
// the quoted CREATE PROPERTY GRAPH text kept in rel_createsql; the text names
// neither the database nor the base-table IDs, so it stays valid when the
// database is cloned or restored. Like a view, a graph shares the namespace of
// tables, takes table privileges, and does not pin its base tables: a reader
// binds the declaration again and reports what no longer fits.

// IsPropertyGraph reports whether a resolved relation is a property graph.
func IsPropertyGraph(def *TableDef) bool {
	return def != nil && def.TableType == catalog.SystemGraphRel
}

// GraphDeclarationSQL renders a declaration with every identifier quoted and
// without its database, the form that is stored, shown and replayed.
func GraphDeclarationSQL(stmt *tree.CreatePropertyGraph) string {
	plain := *stmt
	plain.IfNotExists = false
	plain.Name = tree.NewTableName(stmt.Name.ObjectName, tree.ObjectNamePrefix{}, nil)
	return tree.StringWithOpts(&plain, dialect.MYSQL, tree.WithQuoteIdentifier())
}

// ParseGraphDeclaration parses a stored declaration. The caller frees it.
//
// The stored text already has the identifiers CREATE PROPERTY GRAPH bound:
// under lower_case_table_names=1 the parser had folded them to lower case
// before the declaration was rendered, and under 0 they were kept as written.
// So the text is parsed without folding, whatever the session's setting is
// now. Folding it again would look for a table "Acct" under the name "acct".
func ParseGraphDeclaration(ctx context.Context, sql string) (*tree.CreatePropertyGraph, error) {
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 0)
	if err != nil {
		return nil, err
	}
	decl, ok := stmt.(*tree.CreatePropertyGraph)
	if !ok {
		stmt.Free()
		return nil, moerr.NewInternalErrorf(ctx, "expected CREATE PROPERTY GRAPH, got %s", stmt.GetStatementType())
	}
	return decl, nil
}

type storedGraphDeclarationKey struct{}

// WithStoredGraphDeclaration marks ctx for the replay of a declaration that
// was read from the catalog, so that it is recreated without being checked
// against the base tables. Only clone and restore set it.
func WithStoredGraphDeclaration(ctx context.Context) context.Context {
	return context.WithValue(ctx, storedGraphDeclarationKey{}, true)
}

func isStoredGraphDeclaration(ctx context.Context) bool {
	return ctx != nil && ctx.Value(storedGraphDeclarationKey{}) != nil
}

// resolvePersistentRelation resolves a name among the persistent relations of
// a database. A graph and its base tables are persistent, and the executor
// creates and drops a graph there, so a temporary table of the session that
// has the same name must not stand in for either: it would hide a graph from
// DROP and SHOW, pass for an existing graph under IF NOT EXISTS, and make a
// graph's status depend on the session that asks.
//
// A context that binds a View's metadata records every relation it resolves
// as a dependency of the View. It is asked for the persistent relation
// directly: resolving the name first would record a temporary table of the
// session that the View never reads. Elsewhere the name is resolved as any
// table reference is, and only a temporary table found that way is looked
// past.
func resolvePersistentRelation(ctx CompilerContext, database, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	if resolver, ok := ctx.(persistentRelationResolver); ok {
		return resolver.ResolvePersistentRelation(database, name, snapshot)
	}
	obj, def, err := ctx.Resolve(database, name, snapshot, nil)
	if err != nil || def == nil || !def.IsTemporary {
		return obj, def, err
	}
	return resolveWithoutTemporaryTable(ctx, database, name, snapshot)
}

// persistentRelationResolver is implemented by the contexts that bind a
// View's metadata. They refuse ResolveWithoutTemporaryAlias, which is how DDL
// names its targets, and offer this to a GRAPH_TABLE in the View instead: it
// resolves a relation the graph reads and records it among the View's
// dependencies.
type persistentRelationResolver interface {
	ResolvePersistentRelation(database, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error)
}

// resolveWithoutTemporaryTable resolves a name among persistent relations.
func resolveWithoutTemporaryTable(ctx CompilerContext, database, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	if resolver, ok := ctx.(persistentRelationResolver); ok {
		return resolver.ResolvePersistentRelation(database, name, snapshot)
	}
	return ctx.ResolveWithoutTemporaryAlias(database, name, snapshot, nil)
}

func graphDatabase(ctx CompilerContext, name *tree.TableName) (string, error) {
	database := string(name.SchemaName)
	if database == "" {
		database = ctx.DefaultDatabase()
	}
	if database == "" {
		return "", moerr.NewNoDB(ctx.GetContext())
	}
	return database, nil
}

func buildCreatePropertyGraph(stmt *tree.CreatePropertyGraph, ctx CompilerContext) (*Plan, error) {
	name := string(stmt.Name.ObjectName)
	if err := validateIdentifier(ctx.GetContext(), name); err != nil {
		return nil, err
	}
	database, err := graphDatabase(ctx, stmt.Name)
	if err != nil {
		return nil, err
	}
	if sub, err := ctx.GetSubscriptionMeta(database, nil); err != nil {
		return nil, err
	} else if sub != nil {
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot create property graph in subscription database")
	}
	// The declaration must fit the base tables when a graph is created, with
	// two exceptions. IF NOT EXISTS leaves an existing relation of that name
	// alone, whatever became of its tables. And clone and restore recreate a
	// stored declaration as it is: a graph that was INVALID in the source,
	// because a base table had been dropped, is INVALID in the copy too.
	check := !isStoredGraphDeclaration(ctx.GetContext())
	if check && stmt.IfNotExists {
		_, existing, err := resolvePersistentRelation(ctx, database, name, nil)
		if err != nil {
			return nil, err
		}
		check = existing == nil
	}
	if check {
		if _, err = bindPropertyGraph(ctx, database, stmt, nil); err != nil {
			return nil, err
		}
	}
	tableDef := &TableDef{
		Name:      name,
		TableType: catalog.SystemGraphRel,
		Defs: []*plan.TableDef_DefType{{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: []*plan.Property{
						{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemGraphRel},
						{Key: catalog.SystemRelAttr_CreateSQL, Value: GraphDeclarationSQL(stmt)},
					},
				},
			},
		}},
	}
	// A graph is created like a view: one catalog row and no storage.
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_CREATE_VIEW,
				Definition: &plan.DataDefinition_CreateView{
					CreateView: &plan.CreateView{IfNotExists: stmt.IfNotExists, Database: database, TableDef: tableDef},
				},
			},
		},
	}, nil
}

func buildDropPropertyGraph(stmt *tree.DropPropertyGraph, ctx CompilerContext) (*Plan, error) {
	database, err := graphDatabase(ctx, stmt.Name)
	if err != nil {
		return nil, err
	}
	// The executor drops a graph as it drops a view, and treats an empty name
	// as nothing to do.
	dropTable := &plan.DropTable{IfExists: stmt.IfExists, Database: database, Table: string(stmt.Name.ObjectName), IsView: true}
	obj, tableDef, err := resolvePersistentRelation(ctx, database, dropTable.Table, nil)
	if err != nil {
		return nil, err
	}
	switch {
	case !IsPropertyGraph(tableDef):
		if !stmt.IfExists {
			return nil, unknownPropertyGraph(ctx.GetContext(), database, dropTable.Table)
		}
		// DROP PROPERTY GRAPH IF EXISTS must not drop a same-named table or view.
		dropTable.Table = ""
	case obj.PubInfo != nil:
		return nil, moerr.NewInternalError(ctx.GetContext(), "cannot drop property graph in subscription database")
	}
	return &Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType:    plan.DataDefinition_DROP_TABLE,
				Definition: &plan.DataDefinition_DropTable{DropTable: dropTable},
			},
		},
	}, nil
}

func unknownPropertyGraph(ctx context.Context, database, name string) error {
	return moerr.NewInvalidInputf(ctx, "unknown property graph %s.%s", database, name)
}

// propertyGraphNotTable is the error for a statement that needs a table or a
// view and was given a property graph.
func propertyGraphNotTable(ctx context.Context, database, name string) error {
	return moerr.NewInvalidInputf(ctx, "%s.%s is a property graph", database, name)
}

func buildShowCreatePropertyGraph(stmt *tree.ShowCreatePropertyGraph, snapshot *Snapshot, ctx CompilerContext) (*Plan, error) {
	database, err := databaseIsValid(getSuitableDBName(string(stmt.Name.SchemaName), ""), ctx, snapshot)
	if err != nil {
		return nil, err
	}
	name := string(stmt.Name.ObjectName)
	obj, tableDef, err := resolvePersistentRelation(ctx, database, name, snapshot)
	if err != nil {
		return nil, err
	}
	if !IsPropertyGraph(tableDef) {
		return nil, unknownPropertyGraph(ctx.GetContext(), database, name)
	}
	if err = ValidateSnapshotScope(snapshot, database, name, tableDef.DbId, SnapshotTableID(tableDef)); err != nil {
		return nil, err
	}
	sql := fmt.Sprintf("select %s as `Property Graph`, %s as `Create Property Graph`", formatStrLit(name), formatStrLit(tableDef.Createsql))
	result, err := returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_CREATETABLE)
	if err != nil {
		return nil, err
	}
	// The declaration is a literal in the plan; keep the graph as its dependency.
	setShowMetadataDependencies(result.GetQuery(), obj, tableDef, nil, false, snapshot)
	return result, nil
}

// Graph states, as Oracle reports them. A graph is INVALID when its stored
// declaration no longer fits the base tables, for example after a table it
// names was dropped or a key column changed. Nothing is recorded: the state
// is what binding the declaration gives now, so a graph is VALID again as
// soon as its tables fit.
const (
	propertyGraphValid   = "VALID"
	propertyGraphInvalid = "INVALID"
)

func buildShowPropertyGraphs(stmt *tree.ShowPropertyGraphs, ctx CompilerContext) (*Plan, error) {
	database, err := databaseIsValid(stmt.DBName, ctx, nil)
	if err != nil {
		return nil, err
	}
	accountID, err := ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	// The status is computed when the statement runs, so a prepared SHOW
	// reports the graphs and their states as of each execution.
	sql := fmt.Sprintf("select t.relname as %s, m.status as `Status` from %s.mo_tables t cross apply %s(t.reldatabase, t.rel_createsql) m "+
		"where t.reldatabase = %s and t.relkind = '%s' and t.account_id = %d and m.row_kind = '%s' order by t.relname",
		sqlquote.Ident("Property_graphs_in_"+database), MO_CATALOG_DB_NAME, PropertyGraphMetadataFunctionName,
		sqlquote.String(database), catalog.SystemGraphRel, accountID, PropertyGraphRowGraph)
	// The metadata function is private; this statement is one of its callers.
	outer := ctx.GetContext()
	ctx.SetContext(context.WithValue(outer, propertyGraphListingKey{}, true))
	defer ctx.SetContext(outer)
	return returnByRewriteSQL(ctx, sql, plan.DataDefinition_SHOW_TABLES)
}
