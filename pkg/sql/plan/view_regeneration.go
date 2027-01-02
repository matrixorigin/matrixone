// Copyright 2021 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// RegeneratedViewDefinition is produced by exactly the same schema generator
// used for CREATE/ALTER VIEW. Callers must replace the complete column list;
// applying individual field patches would create a second inference path.
type RegeneratedViewDefinition struct {
	TableDef     *planpb.TableDef
	Dependencies []ViewDependency
}

// ReplaceRegeneratedViewDependencies replaces the dependency snapshot in an
// already regenerated definition while preserving every unrelated ViewData
// field. It is used when the catalog mutation boundary can provide a canonical
// logical identity that a same-transaction relation handle cannot yet expose.
func ReplaceRegeneratedViewDependencies(
	regenerated *RegeneratedViewDefinition,
	dependencies []ViewDependency,
) error {
	if regenerated == nil || regenerated.TableDef == nil || regenerated.TableDef.ViewSql == nil {
		return moerr.NewInternalErrorNoCtx("invalid regenerated View definition")
	}
	var data ViewData
	if err := json.Unmarshal([]byte(regenerated.TableDef.ViewSql.View), &data); err != nil {
		return err
	}
	lowerCaseTableNames := int64(0)
	if data.LowerCaseTableNames != nil {
		lowerCaseTableNames = *data.LowerCaseTableNames
	}
	updated, err := patchPersistedViewMetadata(
		regenerated.TableDef.ViewSql.View, nil, nil, nil, dependencies,
		lowerCaseTableNames, data.RequiredProtocolVersion)
	if err != nil {
		return err
	}
	regenerated.TableDef.ViewSql.View = updated
	regenerated.Dependencies = dependencies
	return nil
}

type viewRegenerationContext struct {
	CompilerContext
	defaultDatabase                 string
	rootSQL                         string
	parserSQLMode                   string
	lowerCaseTableNames             int64
	powerNullOnNonFinite            bool
	radixMagnitude                  bool
	compactDateCast                 bool
	checkDateCastReplay             bool
	publishedViewSource             PublishedViewSource
	publishedViewSubscription       *SubscriptionMeta
	publishedViewInPublisherCatalog bool
	legacyCTEScope                  bool
	restoredLegacy                  restoredViewDefinition
}

func (c *viewRegenerationContext) unwrapCompilerContext() CompilerContext { return c.CompilerContext }

// GetContext is the view-facing scoped getter: it exposes the authored
// generation's ambient - the released legacy masked-CTE scope for a
// marker-free definition and the restored released-definition metadata -
// as soon as the wrapper is constructed, before any inference dance
// publishes its own binding. The inference dance in bindViewColumnInference
// composes the same ambients into its published binding and saves/restores
// the UNDERLYING owner's exact context, so the caller-object contracts of
// power publish/restore hold unchanged alongside this one.
func (c *viewRegenerationContext) GetContext() context.Context {
	binding := c.CompilerContext.GetContext()
	if c.legacyCTEScope {
		binding = defines.WithLegacyViewCTEScope(binding)
	}
	if c.restoredLegacy.definition != "" {
		return context.WithValue(binding, restoredViewDefinitionKey{}, c.restoredLegacy)
	}
	return binding
}

// Use the error-returning catalog lookup rather than DatabaseExists: the
// latter collapses both genuine absence and storage failures into false.
func (c *viewRegenerationContext) CheckViewDatabase(name string, snapshot *Snapshot) (bool, error) {
	// Subscription View definitions are rebound in the publisher's isolated
	// context. A historical snapshot still names the subscriber as its tenant;
	// GetDatabaseId would otherwise switch back to that tenant and reject a
	// valid publisher source (or accept an unrelated same-named database).
	if sub := c.GetQueryingSubscription(); sub != nil && snapshot != nil {
		// Ordinary binding may use the subscriber alias as its default. S2
		// stored SQL already names publisher databases, even on a collision.
		if name == sub.SubName && c.GetContext().Value(viewSchemaContextKey{}) == nil {
			name = sub.DbName
		}
		snapshot = DeepCopySnapshot(snapshot)
		snapshot.Tenant = &planpb.SnapshotTenant{TenantID: uint32(sub.AccountId)}
	}
	_, err := c.CompilerContext.GetDatabaseId(name, snapshot)
	if err == nil {
		return true, nil
	}
	if moerr.IsMoErrCode(err, moerr.ErrBadDB) || moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		return false, nil
	}
	return false, err
}

// ViewUdfResolver resolves unqualified functions in the persisted View's
// definition database without changing the caller's session/default database.
// The binding context is isolated by the View description provider.
type ViewUdfResolver interface {
	ResolveViewUdf(name string, args []*Expr, database string) (*function.Udf, error)
}

func (c *viewRegenerationContext) ResolveUdf(name string, args []*Expr) (*function.Udf, error) {
	if resolver, ok := c.CompilerContext.(ViewUdfResolver); ok {
		return resolver.ResolveViewUdf(name, args, c.defaultDatabase)
	}
	return c.CompilerContext.ResolveUdf(name, args)
}

func (c *viewRegenerationContext) DefaultDatabase() string { return c.defaultDatabase }
func (c *viewRegenerationContext) GetRootSql() string      { return c.rootSQL }
func (c *viewRegenerationContext) GetLowerCaseTableNames() int64 {
	return c.lowerCaseTableNames
}

func (c *viewRegenerationContext) ResolveViewDependencyAccount(
	obj *ObjectRef,
	tableDef *TableDef,
	snapshot *Snapshot,
) (uint32, error) {
	if resolver, ok := c.CompilerContext.(ViewDependencyIdentityResolver); ok {
		return resolver.ResolveViewDependencyAccount(obj, tableDef, snapshot)
	}
	accountID, err := c.CompilerContext.GetAccountId()
	if err != nil {
		return 0, err
	}
	if obj.PubInfo != nil {
		accountID = uint32(obj.PubInfo.TenantId)
	} else if snapshot != nil && snapshot.Tenant != nil {
		accountID = snapshot.Tenant.TenantID
	}
	return accountID, nil
}

// DescribeViewColumns binds the persisted semantic definition in the caller's
// catalog context. It shares output inference with CREATE/ALTER VIEW, but does
// not assemble, stabilize, or patch a replacement catalog definition.
func DescribeViewColumns(ctx CompilerContext, persistedViewData string) ([]*planpb.ColDef, error) {
	return describePersistedViewColumns(ctx, persistedViewData, nil, nil, false)
}

// ResolveSubscriptionViewCandidate admits a metadata row through the same
// name lookup as a query root. A publisher ID alone cannot identify the alias
// or publication (a subscriber can have several for the same relation).
func ResolveSubscriptionViewCandidate(ctx CompilerContext, database, name string, publisherID uint32, relationID uint64) (*ObjectRef, *TableDef, error) {
	obj, def, err := ctx.Resolve(database, name, ctx.GetSnapshot(), nil)
	if err != nil {
		return nil, nil, err
	}
	if obj == nil || obj.SubscriptionName != database || obj.ObjName != name ||
		obj.PubInfo == nil || uint32(obj.PubInfo.TenantId) != publisherID || uint64(obj.Obj) != relationID ||
		def == nil || def.TableType != catalog.SystemViewRel || def.ViewSql == nil {
		return nil, nil, ErrViewSchemaChanged
	}
	return obj, def, nil
}

// DescribeResolvedViewColumns binds an admitted View using its actual catalog
// identity. The caller owns the isolated compiler and its snapshot.
func DescribeResolvedViewColumns(ctx CompilerContext, obj *ObjectRef, def *TableDef) ([]*ColDef, error) {
	return describePersistedViewColumns(ctx, def.ViewSql.View, obj, def, false)
}

func describePersistedViewColumns(
	ctx CompilerContext, persistedViewData string, obj *ObjectRef, def *TableDef, checkDateCastReplay bool,
) ([]*planpb.ColDef, error) {
	if len(persistedViewData) > 16<<20 {
		return nil, moerr.NewInternalError(ctx.GetContext(), "View definition exceeds metadata binding budget")
	}
	if err := ctx.GetContext().Err(); err != nil {
		return nil, err
	}
	parsed, err := parsePersistedViewDefinition(ctx, persistedViewData)
	if err != nil {
		return nil, err
	}
	defer parsed.free()
	if checkDateCastReplay {
		// Standalone CREATE binds the complete SELECT, including a WITH
		// outside a parenthesized source. Do not apply restore-only rewrites.
		parsed.ctx.restoredLegacy = restoredViewDefinition{}
		parsed.ctx.checkDateCastReplay = true
	}
	if obj.GetPubInfo() != nil {
		if err := parsed.bindPublishedRoot(obj, def, ctx.GetSnapshot()); err != nil {
			return nil, err
		}
		if parsed.ctx.publishedViewSource == nil {
			// Preserve database-wide SHOW's legacy publisher binding. Scoped
			// binding must instead retain the subscriber for system relations.
			parsed.ctx.publishedViewInPublisherCatalog = true
			ctx.SetContext(defines.AttachAccountId(ctx.GetContext(), uint32(obj.PubInfo.TenantId)))
		}
	}
	inferred, err := inferViewColumns(
		parsed.ctx, parsed.selectStmt, parsed.columnNames, parsed.database, parsed.name, false)
	if err != nil {
		return nil, err
	}
	return inferred.columns, nil
}

// parsedViewDefinition owns the parsed statements. Its select list and column
// names are borrowed from those statements and must not outlive free.
type parsedViewDefinition struct {
	ctx         *viewRegenerationContext
	data        ViewData
	statements  []tree.Statement
	selectStmt  *tree.Select
	columnNames tree.IdentifierList
	database    string
	name        string
	checkOption string
}

func (p *parsedViewDefinition) bindPublishedRoot(obj *ObjectRef, def *TableDef, snapshot *Snapshot) error {
	ctx := p.ctx
	sub, source, err := BindPublishedView(ctx, obj, def, snapshot, ctx.lowerCaseTableNames, nil)
	if err != nil {
		return err
	}
	ctx.SetQueryingSubscription(sub)
	ctx.publishedViewSubscription = sub
	if source != nil {
		ctx.publishedViewSource = source
		if ctx.defaultDatabase == "" {
			ctx.defaultDatabase = sub.DbName
		}
	}
	return nil
}

func (p *parsedViewDefinition) free() {
	for _, statement := range p.statements {
		statement.Free()
	}
	p.statements = nil
}

func (viewData *ViewData) parseSQL(ctx context.Context, lowerCaseTableNames int64) ([]tree.Statement, int64, string, error) {
	parserSQLMode := legacyViewParserSQLMode
	if viewData.SQLMode != nil {
		parserSQLMode = *viewData.SQLMode
	}
	if viewData.LowerCaseTableNames != nil {
		lowerCaseTableNames = *viewData.LowerCaseTableNames
	}
	statements, err := parsers.ParseWithSQLMode(
		ctx, dialect.MYSQL, viewData.Stmt, lowerCaseTableNames, parserSQLMode)
	return statements, lowerCaseTableNames, parserSQLMode, err
}

func parsePersistedViewDefinition(
	ctx CompilerContext,
	persistedViewData string,
) (*parsedViewDefinition, error) {
	var viewData ViewData
	if err := json.Unmarshal([]byte(persistedViewData), &viewData); err != nil {
		return nil, err
	}
	if viewData.RequiredProtocolVersion != nil {
		if *viewData.RequiredProtocolVersion < 0 {
			return nil, moerr.NewInvalidInputf(
				ctx.GetContext(),
				"persisted view protocol version must not be negative: %d",
				*viewData.RequiredProtocolVersion)
		}
		if err := RequirePersistedProtocolVersion(
			ctx.GetContext(), ctx.GetProcess(), *viewData.RequiredProtocolVersion); err != nil {
			return nil, err
		}
	}
	statements, lowerCaseTableNames, parserSQLMode, err := viewData.parseSQL(ctx.GetContext(), ctx.GetLowerCaseTableNames())
	parsed := &parsedViewDefinition{statements: statements}
	transferred := false
	defer func() {
		if !transferred {
			parsed.free()
		}
	}()
	if err != nil {
		return nil, err
	}
	if len(statements) != 1 {
		return nil, moerr.NewParseError(ctx.GetContext(), "persisted View must contain one statement")
	}

	var selectStmt *tree.Select
	var columnNames tree.IdentifierList
	var viewDatabase, viewName string
	checkOption := "NONE"
	switch statement := statements[0].(type) {
	case *tree.CreateView:
		selectStmt, columnNames = statement.AsSource, statement.ColNames
		viewDatabase, viewName = string(statement.Name.SchemaName), string(statement.Name.ObjectName)
		checkOption = statement.CheckOption
	case *tree.AlterView:
		selectStmt, columnNames = statement.AsSource, statement.ColNames
		viewDatabase, viewName = string(statement.Name.SchemaName), string(statement.Name.ObjectName)
	default:
		return nil, moerr.NewParseError(ctx.GetContext(), "persisted View statement is not CREATE/ALTER VIEW")
	}
	if viewDatabase == "" {
		viewDatabase = viewData.DefaultDatabase
	}

	regenerationCtx := &viewRegenerationContext{
		CompilerContext:      ctx,
		defaultDatabase:      viewData.DefaultDatabase,
		rootSQL:              viewData.Stmt,
		parserSQLMode:        parserSQLMode,
		lowerCaseTableNames:  lowerCaseTableNames,
		powerNullOnNonFinite: viewData.PowerNullOnNonFinite,
		radixMagnitude:       viewData.RadixMagnitude,
		compactDateCast:      viewData.CompactDateCast,
		legacyCTEScope:       viewData.CTEScopeProtocol == nil,
	}
	regenerationCtx.restoredLegacy = restoredViewDefinition{
		database:   viewDatabase,
		name:       viewName,
		definition: persistedViewData,
		createSQL:  viewData.Stmt,
	}
	parsed.ctx, parsed.data = regenerationCtx, viewData
	parsed.selectStmt, parsed.columnNames = selectStmt, columnNames
	parsed.database, parsed.name = viewDatabase, viewName
	parsed.checkOption = checkOption
	transferred = true
	return parsed, nil
}

// RegenerateViewDefinition also assembles a replacement catalog definition.
// Metadata readers use DescribeViewColumns instead; only definition owners may
// publish the regenerated SQL and direct dependency snapshot.
func RegenerateViewDefinition(
	ctx CompilerContext,
	persistedViewData string,
) (*RegeneratedViewDefinition, error) {
	parsed, err := parsePersistedViewDefinition(ctx, persistedViewData)
	if err != nil {
		return nil, err
	}
	defer parsed.free()
	tableDef, err := genViewTableDef(
		parsed.ctx, parsed.selectStmt, parsed.columnNames, parsed.database, parsed.name, parsed.checkOption, false)
	if err != nil {
		return nil, err
	}
	var generatedData ViewData
	if err = json.Unmarshal([]byte(tableDef.ViewSql.View), &generatedData); err != nil {
		return nil, err
	}

	updatedViewData, err := patchPersistedViewMetadata(
		persistedViewData, &generatedData.Stmt, &generatedData.Definition, &generatedData.CheckOption, generatedData.Dependencies,
		parsed.ctx.lowerCaseTableNames, maxPersistedProtocolVersion(
			parsed.data.RequiredProtocolVersion, generatedData.RequiredProtocolVersion))
	if err != nil {
		return nil, err
	}
	tableDef.ViewSql.View = updatedViewData
	return &RegeneratedViewDefinition{
		TableDef:     tableDef,
		Dependencies: generatedData.Dependencies,
	}, nil
}

func patchPersistedViewMetadata(
	persistedViewData string,
	stableStatement *string,
	definition *string,
	checkOption *string,
	dependencies []ViewDependency,
	lowerCaseTableNames int64,
	requiredProtocolVersion *int64,
) (string, error) {
	fields := make(map[string]json.RawMessage)
	if err := json.Unmarshal([]byte(persistedViewData), &fields); err != nil {
		return "", err
	}
	encodedDependencies, err := json.Marshal(dependencies)
	if err != nil {
		return "", err
	}
	if stableStatement != nil {
		encodedStatement, marshalErr := json.Marshal(*stableStatement)
		if marshalErr != nil {
			return "", marshalErr
		}
		fields["Stmt"] = encodedStatement
	}
	if definition != nil {
		encodedDefinition, marshalErr := json.Marshal(*definition)
		if marshalErr != nil {
			return "", marshalErr
		}
		fields["definition"] = encodedDefinition
	}
	if checkOption != nil {
		encodedCheckOption, marshalErr := json.Marshal(*checkOption)
		if marshalErr != nil {
			return "", marshalErr
		}
		fields["check_option"] = encodedCheckOption
	}
	fields["dependencies"] = encodedDependencies
	if requiredProtocolVersion != nil {
		encodedRequiredProtocolVersion, marshalErr := json.Marshal(*requiredProtocolVersion)
		if marshalErr != nil {
			return "", marshalErr
		}
		fields["required_protocol_version"] = encodedRequiredProtocolVersion
	}
	if _, ok := fields["lower_case_table_names"]; !ok {
		encodedLowerCaseTableNames, marshalErr := json.Marshal(lowerCaseTableNames)
		if marshalErr != nil {
			return "", marshalErr
		}
		fields["lower_case_table_names"] = encodedLowerCaseTableNames
	}
	updated, err := json.Marshal(fields)
	return string(updated), err
}

func maxPersistedProtocolVersion(values ...*int64) *int64 {
	var max int64
	seen := false
	for _, value := range values {
		if value == nil || *value < 0 {
			continue
		}
		if !seen || *value > max {
			max = *value
			seen = true
		}
	}
	if !seen {
		return nil
	}
	return &max
}
